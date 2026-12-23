// Shared read rounds (dissertation 6.4): one round of heartbeats confirms every read that arrived
// before it was sent, so a read arriving while a round is unanswered waits for the next one.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs } from '../src/node.ts';
import type { AppendEntries, AppendEntriesReply, Host, Message, NodeId } from '../src/types.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { InvariantViolation, Simulator } from '../sim/simulator.ts';

/** Node 0 of three, leader of term 2; its no-op is index 1. Records sends and served reads. */
function leader(shareReadRounds: boolean) {
  const sent: { to: NodeId; msg: Message }[] = [];
  const served: number[] = [];
  const host: Host = {
    now: () => 0,
    send: (to, msg) => sent.push({ to, msg }),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: (token) => served.push(token),
    readRefused: () => {},
    applyPause: () => false,
  };
  const n = new RaftNode(0, [0, 1, 2], host, { ...defaultTimings, random: () => 0.5, preVote: false, shareReadRounds }, {
    currentTerm: 1, votedFor: null, log: [], snapshot: null,
  });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  const rounds = () => sent.filter((s) => s.to === 1 && s.msg.type === 'AppendEntries').map((s) => (s.msg as AppendEntries).round);
  const ack = (round: number) => {
    const m: AppendEntriesReply = { type: 'AppendEntriesReply', term: 2, success: true, matchIndex: 1, round, prevLogIndex: 0 };
    n.onMessage(1, m);
  };
  return { n, served, rounds, ack };
}

test('reads that arrive while a round is unanswered share the next round', () => {
  const { n, served, rounds, ack } = leader(true);
  const before = rounds().length; // the election's no-op, round 0
  n.read(1);
  n.read(2);
  n.read(3);
  assert.deepEqual(rounds().slice(before), [1], 'one round for the first read; the others wait');
  ack(1); // commits the no-op and answers round 1: read 1 is served, round 2 goes out for 2 and 3
  assert.deepEqual(served, [1]);
  assert.deepEqual(rounds().slice(before), [1, 2]);
  n.read(4); // round 2 is unanswered: 4 joins round 3, not round 2
  ack(2);
  assert.deepEqual(served, [1, 2, 3]);
  assert.deepEqual(rounds().slice(before), [1, 2, 3]);
  ack(3);
  assert.deepEqual(served, [1, 2, 3, 4]);
  assert.deepEqual(rounds().slice(before), [1, 2, 3], 'no read waits, so no round 4');
});

test('a heartbeat carries a round that reads are waiting for', () => {
  const { n, rounds } = leader(true);
  const before = rounds().length;
  n.read(1);
  n.read(2);
  n.onTimer('heartbeat');
  assert.deepEqual(rounds().slice(before), [1, 2]);
});

test('with shareReadRounds off, every read sends its own round', () => {
  const { n, rounds } = leader(false);
  const before = rounds().length;
  n.read(1);
  n.read(2);
  n.read(3);
  assert.deepEqual(rounds().slice(before), [1, 2, 3]);
});

test('shared rounds send fewer messages per operation; off, seeds 1-10 of the follower profile stay safe', () => {
  const quiet = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;
  const perOp = (shareReadRounds: boolean) => {
    const sim = new Simulator({ seed: 1, ...quiet, shareReadRounds, workload: { clients: 20, minIntervalMs: 0, maxIntervalMs: 0 } });
    sim.runFor(1_000);
    return sim.messagesSent / sim.clientHistory().filter((o) => o.retMs !== undefined).length;
  };
  const on = perOp(true);
  const off = perOp(false);
  assert.ok(on < 0.85 * off, `${on.toFixed(1)} messages per answered operation shared, ${off.toFixed(1)} not`);
  for (let seed = 1; seed <= 10; seed++) {
    const r = soak(seed, { ...profiles.follower, shareReadRounds: false });
    assert.equal(r.violation, null, `seed ${seed}`);
    assert.ok(r.settled, `seed ${seed} settled`);
  }
});

/**
 * Five servers, PreVote and CheckQuorum off, no random faults, messages already in flight crossing
 * cuts. As soon as a client reads on the leader, a round is unanswered: the replies three of the
 * followers send it over the next 20 ms take `delayMs`, and then the leader and the fourth are cut
 * off from those three. Returns the violation, if any.
 */
function slowRoundAcrossCut(seed: number, delayMs: number, bugs?: PlantedBugs): string | null {
  const sim = new Simulator({
    seed,
    nemesis: false,
    preVote: false,
    checkQuorum: false,
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0, inFlightCrossesCuts: true },
    ...(bugs ? { plantedBugs: bugs } : {}),
  });
  try {
    while (sim.stableLeader() === null) sim.runFor(5);
    sim.runFor(300);
    const leader = sim.stableLeader() as NodeId;
    const node = sim.nodes[leader] as RaftNode;
    let readAt: number | null = null;
    const read = node.read.bind(node);
    node.read = (token) => {
      readAt ??= sim.now;
      return read(token);
    };
    while (readAt === null) sim.step();
    const [partner, ...rest] = sim.ids.filter((i) => i !== leader) as [NodeId, ...NodeId[]];
    const net = sim.network;
    const plan = net.plan.bind(net);
    net.plan = (from, to) => (to === leader && rest.includes(from) ? [delayMs] : plan(from, to));
    sim.runFor(20);
    net.plan = plan;
    for (const a of [leader, partner]) for (const b of rest) (net.cut(a, b), net.cut(b, a));
    sim.runFor(delayMs + 300);
    return null;
  } catch (err) {
    if (err instanceof InvariantViolation) return err.message;
    throw err;
  }
}

test('planted readJoinsSentRound: a read confirmed by a round sent before it arrived is stale', () => {
  // Traced. Leader 2 starts round 4 for a read at 510 ms; node 0 answers it, and the replies of 1,
  // 3 and 4 take 300 ms. Cut off, node 3 wins term 2 at 760 and commits index 15 at 780. Read #7
  // reaches node 2 at 805 and, under the bug, joins round 4 rather than waiting for round 5. Node
  // 4's slow round-4 reply lands at 815, a majority with 0 and 2, and the read is served at index
  // 13. Not found by random faults: 0 in 10,000 seeds each of the default, inflight and
  // PreVote-and-CheckQuorum-off mixes and 20,000 of follower. This form caught it in 44 of 240
  // seed-and-delay pairs (seeds 1-30, delays 200-900 ms), each clean without the bug.
  assert.match(slowRoundAcrossCut(2, 300, { readJoinsSentRound: true }) ?? '', /read freshness: node 2 served read #7/);
  assert.equal(slowRoundAcrossCut(2, 300), null, 'the same run is clean without the bug');
});
