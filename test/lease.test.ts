// Lease reads (dissertation 6.4.1) with clocks that drift.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import type { AppendEntries, AppendEntriesReply, Host, Message, NodeId } from '../src/types.ts';

interface Rig {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  ready: number[];
  clock: { t: number };
}

function rig(): Rig {
  const r: Rig = { sent: [], ready: [], clock: { t: 1_000 }, host: undefined as unknown as Host };
  r.host = {
    now: () => r.clock.t,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: (token) => r.ready.push(token),
    readRefused: () => {},
    applyPause: () => false,
  };
  return r;
}

const D = 0.05;
/** The lease length a correct leader uses at drift bound D: 150 x 0.95 / 1.05, about 135.7 ms. */
const LEASE = (defaultTimings.electionTimeoutMinMs * (1 - D)) / (1 + D);

const cfg = (bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftConfig => ({
  ...defaultTimings,
  random: () => 0.5,
  preVote: false,
  leaseReads: true,
  maxClockDrift: D,
  ...(bugs ? { plantedBugs: bugs } : {}),
  ...extra,
});
/** From a follower set like the leader, which refuses other candidates for 150 ms of its clock. */
const ack = (matchIndex: number, round: number, promise: number | undefined = 150 / 1.05): AppendEntriesReply =>
  ({ type: 'AppendEntriesReply', term: 1, success: true, matchIndex, round, promise });

/** Node 0 leading {0,1,2} in term 1 with its no-op committed, and round 1 answered by node 1 at time 1000. */
function leader(r: Rig, bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg(bugs, extra));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onTimer('heartbeat'); // round 1, sent at 1000
  n.onMessage(1, ack(1, 1, bugs?.leaseIgnoresDrift ? 150 : undefined)); // the bug is in every server
  assert.equal(n.view().commitIndex, 1);
  return n;
}

test('a leader answers reads on its lease until s + min x (1 - d) / (1 + d), then falls back to ReadIndex', () => {
  const r = rig();
  const n = leader(r);
  r.clock.t = 1_000 + LEASE - 0.1;
  r.sent.length = 0;
  assert.equal(n.read(1), true);
  assert.deepEqual(r.ready, [1], 'answered at once');
  assert.equal(n.stats.leaseHits, 1);
  assert.equal(r.sent.length, 0, 'no round trip');

  r.clock.t = 1_000 + LEASE;
  assert.equal(n.read(2), true);
  assert.deepEqual(r.ready, [1], 'lease over: waits for a round');
  assert.equal(n.stats.leaseHits, 1);
  assert.ok(r.sent.some((s) => s.msg.type === 'AppendEntries' && s.msg.round === 2));
  n.onMessage(2, ack(1, 2));
  assert.deepEqual(r.ready, [1, 2]);
  r.clock.t += 1;
  assert.equal(n.read(3), true);
  assert.deepEqual(r.ready, [1, 2, 3], 'round 2 renewed the lease');
});

test('the lease counts from when the round was sent, not when the replies came', () => {
  const r = rig();
  const n = leader(r);
  n.onTimer('heartbeat'); // round 2, sent at 1000
  r.clock.t = 1_000 + LEASE; // node 1's reply took the whole lease to arrive
  n.onMessage(1, ack(1, 2));
  n.read(1);
  assert.equal(n.stats.leaseHits, 0);
});

test('planted leaseFromReply: a slow reply starts a fresh lease', () => {
  const r = rig();
  const n = leader(r, { leaseFromReply: true });
  n.onTimer('heartbeat');
  r.clock.t = 1_000 + LEASE;
  n.onMessage(1, ack(1, 2));
  n.read(1);
  assert.equal(n.stats.leaseHits, 1);
});

test('planted leaseIgnoresDrift: the full election timeout', () => {
  const r = rig();
  const n = leader(r, { leaseIgnoresDrift: true });
  r.clock.t = 1_000 + LEASE + 10;
  n.read(1);
  assert.equal(n.stats.leaseHits, 1);
});

test('no lease before the leader has committed an entry of its term', () => {
  const r = rig();
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg());
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onTimer('heartbeat');
  n.onMessage(1, ack(0, 1)); // answers round 1 but does not have the no-op yet
  assert.equal(n.view().commitIndex, 0);
  n.read(1);
  assert.equal(n.stats.leaseHits, 0);
});

test('a configuration change ends the lease; rounds under the new configuration start one', () => {
  const r = rig();
  const m = new RaftNode(0, [0, 1, 2, 3], r.host, cfg(undefined, { initialVoters: [0, 1, 2] }));
  m.start();
  m.onTimer('election');
  m.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  m.onTimer('heartbeat');
  m.onMessage(1, ack(1, 1));
  assert.ok(m.changeConfig([0, 1, 2, 3]));
  m.read(1);
  assert.equal(m.stats.leaseHits, 0, 'round 1 was answered under the old configuration');
  m.onTimer('heartbeat'); // round 2, for the read too
  m.onMessage(1, ack(2, 2));
  m.onMessage(3, ack(2, 2));
  m.read(2);
  assert.equal(m.stats.leaseHits, 1, 'a majority of {0,1,2,3} answered a round sent after the change');
});

/** Local times at which the lease has run out, and just before, for a lease that should end at `end`. */
function endsAt(n: RaftNode, r: Rig, end: number, what: string): void {
  r.clock.t = end - 0.01;
  assert.equal(n.holdsLease(), true, `${what}: holds just before`);
  r.clock.t = end;
  assert.equal(n.holdsLease(), false, `${what}: over`);
}

test("a lease runs as long as a majority has promised, never longer than the leader's own promise", () => {
  // Five voters: the leader and any two others are a majority. Round 1 goes out at 1000.
  const lead = (promises: (number | undefined)[], extra: Partial<RaftConfig> = {}) => {
    const r = rig();
    const n = new RaftNode(0, [0, 1, 2, 3, 4], r.host, cfg(undefined, extra));
    n.start();
    n.onTimer('election');
    for (const p of [1, 2]) n.onMessage(p, { type: 'RequestVoteReply', term: 1, voteGranted: true });
    n.onTimer('heartbeat');
    r.clock.t = 1_010;
    promises.forEach((promise, i) => n.onMessage(i + 1, { ...ack(1, 1), promise }));
    return [n, r] as const;
  };
  const cases: [string, (number | undefined)[], number | null, Partial<RaftConfig>?][] = [
    ['the second longest of the others', [60, 100], 60],
    ['in any order', [100, 60], 60],
    ['a third that promised more', [60, 100, 120], 100],
    ['a third that promised nothing', [60, undefined, 100], 60],
    ['all with longer timeouts than the leader', [500, 500, 500, 500], 150 / 1.05],
    ['one answer is no majority', [100], null],
    ['one promise is no majority', [100, undefined, undefined, undefined], null],
    ['promises of nothing', [0, 0, 0, 0], null],
    ['a leader that bounds its clock more tightly', [60, 100], 60, { maxClockDrift: 0 }],
  ];
  for (const [what, promises, real, extra] of cases) {
    const [n, r] = lead(promises, extra);
    if (real === null) assert.equal(n.holdsLease(), false, what);
    else endsAt(n, r, 1_000 + real * (1 - (extra?.maxClockDrift ?? D)), what);
  }
  // Without a lease the read takes a round instead, and is still answered.
  const [n, r] = lead([undefined, undefined]);
  n.read(1);
  assert.deepEqual([n.stats.leaseHits, r.ready], [0, []]);
  n.onTimer('heartbeat');
  for (const p of [1, 2]) n.onMessage(p, { ...ack(1, n['round']), promise: undefined });
  assert.deepEqual([n.stats.leaseHits, r.ready], [0, [1]]);
});

test("only a server's answer to the latest round counts, whatever it promised before", () => {
  // Server 1 restarted with a shorter timeout, or with leases off, between two rounds.
  for (const [again, real] of [[40, 40], [undefined, null], [120, 120]] as const) {
    const r = rig();
    const n = leader(r); // round 1 at 1000, promised 150 / 1.05
    r.clock.t = 1_050;
    n.onTimer('heartbeat'); // round 2
    n.onMessage(1, { ...ack(1, 2), promise: again });
    n.onMessage(1, ack(1, 1)); // the first answer again, late
    n.onMessage(1, ack(1, 2)); // and round 2 answered again: the Python host may send a copy first
    if (real === null) assert.equal(n.holdsLease(), false);
    else endsAt(n, r, 1_050 + real * (1 - D), `promised ${again} for round 2`);
  }
  // A new term starts from nothing: node 1's promise was to the leader of the last one.
  const r = rig();
  const n = leader(r);
  n.onMessage(2, { type: 'RequestVoteReply', term: 2, voteGranted: false });
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 3, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  assert.equal(n['promisedUntil'].size, 0);
});

test("a follower with leases on says how long it will vote for no one else, in every answer to a leader", () => {
  const answers = (extra: Partial<RaftConfig>) => {
    const r = rig();
    const n = new RaftNode(1, [0, 1, 2], r.host, cfg(undefined, extra));
    n.start();
    const append = { type: 'AppendEntries' as const, term: 1, leaderId: 0, entries: [], leaderCommit: 0, round: 3 } satisfies Partial<AppendEntries>;
    n.onMessage(0, { ...append, prevLogIndex: 0, prevLogTerm: 0 });
    n.onMessage(0, { ...append, prevLogIndex: 0, prevLogTerm: 0, entries: [{ term: 1, command: null }] });
    n.onMessage(0, { ...append, prevLogIndex: 1, prevLogTerm: 9 }); // a conflict: refused
    n.onMessage(0, { type: 'InstallSnapshot', term: 1, leaderId: 0, lastIncludedIndex: 9, lastIncludedTerm: 1, config: [0, 1, 2], offset: 0, data: '{', done: false, round: 3 });
    return r.sent.map((s) => s.msg as AppendEntriesReply).map((m) => [m.type, m.success, 'promise' in m ? m.promise : 'none']);
  };
  const all = (promise: number | 'none') => [['AppendEntriesReply', true, promise], ['AppendEntriesReply', true, promise], ['AppendEntriesReply', false, promise], ['InstallSnapshotReply', undefined, promise]];
  assert.deepEqual(answers({}), all(150 / 1.05));
  assert.deepEqual(answers({ electionTimeoutMinMs: 60 }), all(60 / 1.05));
  assert.deepEqual(answers({ maxClockDrift: 0 }), all(150));
  assert.deepEqual(answers({ leaseReads: false }), all('none'));
});

test("a follower keeps its promise when its term rises by another message before the vote request comes", () => {
  const vote = { type: 'RequestVote', term: 2, candidateId: 2, lastLogIndex: 0, lastLogTerm: 0 } as const;
  const follower = (extra: Partial<RaftConfig> = {}) => {
    const r = rig();
    const n = new RaftNode(1, [0, 1, 2], r.host, cfg(undefined, extra));
    n.start();
    n.onTimer('contact');
    n.onMessage(0, { type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0, round: 1 });
    n.onMessage(2, { type: 'RequestVoteReply', term: 2, voteGranted: false, preVote: true }); // a late refusal
    assert.equal(n.view().term, 2);
    const asked = (m: Message) => {
      r.sent.length = 0;
      n.onMessage(2, m);
      const answer = r.sent.at(-1)?.msg;
      return answer?.type === 'RequestVoteReply' && answer.voteGranted;
    };
    return [n, asked] as const;
  };
  const [n, asked] = follower();
  assert.equal(asked(vote), false, 'promised to server 0');
  assert.equal(n.view().votedFor, null, 'and the vote is still to give');
  n.onTimer('contact');
  assert.equal(asked(vote), true, 'once the promise is over');
  assert.equal(follower()[1]({ ...vote, transfer: true }), true, 'the leader asked for this election, and has no lease');
  assert.equal(follower({ leaseReads: false })[1](vote), true, 'this server promised nothing');
});

test("no new leader is elected inside a lease when a voter learns the candidate's term first", () => {
  // Three servers, no drift, every delay chosen (found by the review). Server 0 leads. Both its
  // links lose messages for a while; server 2 starts term 2 but its vote request is slow. Server 1
  // answers server 0's next heartbeat, so the lease is renewed; then a pre-vote refusal brings it
  // term 2, and then the vote request arrives.
  let now = 0;
  let seq = 0;
  const queue: { t: number; s: number; run: () => void }[] = [];
  const at = (t: number, run: () => void) => queue.push({ t, s: seq++, run });
  const nodes: RaftNode[] = [];
  let stray = 0;
  const delay = (from: number, to: number, m: Message): number | null => {
    const between = (a: number, b: number) => (from === a && to === b) || (from === b && to === a);
    if (between(0, 1) && now > 455 && now < 700) return null;
    if (between(0, 2) && now > 455 && now < 800) return null;
    if (from === 2 && to === 1 && now > 600 && now < 700) {
      if (m.type === 'RequestVote' && !m.preVote) return 710 - now;
      if (m.type === 'RequestVoteReply' && !m.voteGranted) return 706 - now;
    }
    return 1;
  };
  for (const [id, draw] of [[0, 0], [1, 0.07], [2, 0.05]] as const) {
    const timers = new Map<string, number>();
    const host: Host = {
      ...rig().host,
      now: () => now,
      send: (to, m) => {
        const d = delay(id, to, m);
        if (d === null) return;
        at(now + d, () => {
          if (to === 1 && m.type === 'RequestVoteReply' && !m.voteGranted && m.term > nodes[1]!.view().term) stray++;
          nodes[to]!.onMessage(id, m);
        });
      },
      setTimer: (kind, ms) => {
        const set = seq;
        timers.set(kind, set);
        at(now + ms, () => {
          if (timers.get(kind) === set) nodes[id]!.onTimer(kind);
        });
      },
    };
    nodes.push(new RaftNode(id, [0, 1, 2], host, { ...cfg(), preVote: true, maxClockDrift: 0, random: () => draw }));
  }
  for (const n of nodes) n.start();
  let renewed = false;
  while (queue.length > 0) {
    queue.sort((a, b) => a.t - b.t || a.s - b.s);
    const e = queue.shift()!;
    if (e.t > 1_500) break;
    now = e.t;
    e.run();
    const holder = nodes.find((n) => n.holdsLease());
    if (holder && now > 705) renewed = true;
    const newer = holder && nodes.find((n) => n.view().role === 'leader' && n.view().term > holder.view().term);
    assert.ok(!newer, `at ${now} ms server ${newer?.view().id} leads a newer term inside server ${holder?.view().id}'s lease`);
  }
  assert.ok(stray > 0 && renewed, 'the schedule reached the point it is for');
  assert.ok(nodes.some((n) => n.view().role === 'leader' && n.view().term > 1), 'and a new leader is elected in the end');
});

test("a leader that is no longer a voter does not count its own promise", () => {
  // Leader 0 removes itself: until that commits it still leads, with voters 1 and 2 alone.
  const r = rig();
  const n = leader(r);
  assert.ok(n.changeConfig([1, 2]));
  n.onTimer('heartbeat'); // round 2
  n.onMessage(1, ack(1, 2));
  assert.equal(n.view().role, 'leader');
  assert.equal(n.holdsLease(), false, 'one of the two voters');
  n.onMessage(2, ack(1, 2));
  assert.equal(n.holdsLease(), true, 'both');
});

test('a promise made in answer to a snapshot piece counts too', () => {
  const r = rig();
  const n = leader(r);
  r.clock.t = 1_050;
  n.onTimer('heartbeat');
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 1, matchIndex: 0, lastIncludedIndex: 0, offset: 0, round: 2, promise: 80 });
  endsAt(n, r, 1_000 + LEASE, 'server 1, round 1, is the longer');
  const r2 = rig();
  const k = leader(r2);
  r2.clock.t = 1_100;
  k.onTimer('heartbeat');
  k.onMessage(2, { type: 'InstallSnapshotReply', term: 1, matchIndex: 0, lastIncludedIndex: 0, offset: 0, round: 2, promise: 80 });
  endsAt(k, r2, 1_100 + 80 * (1 - D), 'server 2, round 2');
});

test("a leader remembers only the rounds a lease could still rest on", () => {
  const r = rig();
  const n = leader(r);
  for (let i = 0; i < 1_000; i++) {
    r.clock.t += 50;
    n.onTimer('heartbeat'); // never answered: what is kept does not depend on answers
    assert.ok(n['roundSentAt'].size <= 3, `${n['roundSentAt'].size} rounds`);
  }
  // Those still kept do count: an answer to the round of 100 ms ago, and not to the one of 150.
  const now = r.clock.t;
  n.onMessage(1, ack(1, n['round'] - 3));
  assert.equal(n.holdsLease(), false);
  n.onMessage(1, ack(1, n['round'] - 2));
  endsAt(n, r, now - 100 + LEASE, 'the round of 100 ms ago');
});

test('with leases, a restarted server refuses votes for a minimum election timeout', () => {
  const vote = { type: 'RequestVote', term: 5, candidateId: 1, lastLogIndex: 9, lastLogTerm: 4 } as const;
  for (const [bugs, granted] of [[undefined, false], [{ noContactOnStart: true }, true]] as const) {
    const r = rig();
    const n = new RaftNode(2, [0, 1, 2], r.host, cfg(bugs), { currentTerm: 3, votedFor: null, log: [], snapshot: null });
    n.start();
    n.onMessage(1, vote);
    const reply = r.sent.at(-1)?.msg;
    assert.equal(reply?.type === 'RequestVoteReply' && reply.voteGranted, granted);
    if (!granted) {
      n.onTimer('contact');
      n.onMessage(1, vote);
      const again = r.sent.at(-1)?.msg;
      assert.equal(again?.type === 'RequestVoteReply' && again.voteGranted, true, 'and grants once it has passed');
    }
  }
});

// --- In the simulator ------------------------------------------------------------

import { Simulator, InvariantViolation, type SimOptions } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';

/**
 * Three servers, no random faults. Cut one follower off long enough that it is pre-voting on its
 * own timer; then isolate the leader and, in the same instant, restart the other follower, which
 * had just answered the leader's round and so is part of its lease. The cut-off follower now asks
 * the restarted one for its vote while the old leader's lease still runs. Returns the violation,
 * or null.
 */
function restartInsideLease(seed: number, extra: Partial<SimOptions> = {}): string | null {
  const sim = new Simulator({
    seed,
    nodeCount: 3,
    reads: 'lease',
    nemesis: false,
    workload: false,
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
    ...extra,
  });
  try {
    let leader: NodeId | null = null;
    while (leader === null && sim.now < 2_000) {
      sim.runFor(5);
      leader = sim.stableLeader();
    }
    assert.notEqual(leader, null);
    const [a, b] = sim.ids.filter((i) => i !== leader) as [NodeId, NodeId];
    sim.network.partition([[leader as NodeId, a], [b]]);
    sim.runFor(1_000);
    sim.network.partition([[leader as NodeId], [a, b]]);
    sim.crash(a, 'process');
    sim.restart(a);
    sim.runFor(1_000);
    return null;
  } catch (err) {
    if (err instanceof InvariantViolation) return err.message;
    throw err;
  }
}

test('planted noContactOnStart: a restarted voter elects a new leader inside the old one’s lease', () => {
  // Random faults never lined this up in 8,000 seeds of the harshest mix: the restart has to land
  // inside a lease the server helped grant, with a candidate ready to ask it. Scripted instead.
  let caught: number | null = null;
  for (let seed = 1; seed <= 20 && caught === null; seed++) {
    if (restartInsideLease(seed, { plantedBugs: { noContactOnStart: true } })) caught = seed;
  }
  assert.notEqual(caught, null, 'not caught in 20 scripted runs');
  assert.match(restartInsideLease(caught as number, { plantedBugs: { noContactOnStart: true } }) ?? '', /lease overlap/);
  for (let seed = 1; seed <= 20; seed++) assert.equal(restartInsideLease(seed), null, `seed ${seed} without the bug`);
});

test('planted leaseIgnoresDrift: a slow leader’s lease outlives fast followers’ promises', () => {
  // Lease profile seed 3778 since a gap is held only from a leader already matched (10 of seeds
  // 1-20,000). Before that, 477 (985 before snapshots in pieces, 3 of seeds 1-2,500 either way; 2068
  // before pipelining): every clock 20% fast or slow. Traced at
  // harsh seed 1670: leader 0 (clock 0.8) sends round 29 at 2,027 ms, answered by node 4 (clock 1.2), and is isolated at
  // 2,070. Node 4's 150 ms promise ends near 2,175; node 5 wins term 2 at 2,211 with its vote.
  // The correct lease (100 ms of the slow clock) ended at 2,152; the planted one runs to ~2,214.
  assert.match(soak(3778, { ...profiles.lease, plantedBugs: { leaseIgnoresDrift: true } }).violation ?? '', /lease overlap/);
  assert.equal(soak(3778, profiles.lease).violation, null);
});

test('planted leaseFromReply: a late reply restarts the lease', () => {
  // Not found in 4,000 lease-profile seeds; caught with uniform clocks and faults every 30-300 ms.
  // Traced: leader 3's confirmed round advanced on replies delivered late (slow path), the planted
  // lease restarted from their arrival, and node 0 won term 7 inside it. That was seed 2586; with
  // pipelining the first catch was 4391, with shared read rounds 6488, and 444 (5 of 15,000) since a
  // gap is held only from a leader already matched. Since each answer carries its own promise the
  // bug counts each from its arrival, and since a voter keeps its promise for a term it already has
  // it is 37853, the only one of 60,000. Only the first was traced.
  const opts = {
    reads: 'lease',
    clockDrift: 0.2,
    spares: 2,
    nemesis: { reconfigure: true, bounce: true, minIntervalMs: 30, maxIntervalMs: 300 },
  } as const;
  assert.match(soak(37853, { ...opts, plantedBugs: { leaseFromReply: true } }).violation ?? '', /lease overlap/);
  assert.equal(soak(37853, opts).violation, null);
});

test("servers with shorter timeouts, or with leases off, elect no one inside a lease", () => {
  // While a lease counted on every server's timeout being the leader's own, seeds 179, 254 and 266
  // of 1-300 elected a leader inside server 0's lease. No drift: its allowance hides the gap. With
  // leases off on some servers no seed of 1-3,000 did (the review), so that half is only a check
  // that leases still work there.
  const opts = {
    ...profiles.lease,
    clockDrift: 0,
    nemesis: { ...profiles.lease!.nemesis, minIntervalMs: 100, maxIntervalMs: 600 },
  } as const;
  const short = (id: NodeId) => (id ? { electionTimeoutMinMs: 60, electionTimeoutMaxMs: 90, heartbeatIntervalMs: 20 } : {});
  const off = (id: NodeId) => (id % 2 ? { leaseReads: false } : {});
  for (const seed of [179, 254, 266]) {
    for (const perServer of [short, off]) {
      const r = soak(seed, { ...opts, perServer });
      assert.deepEqual([r.violation, r.settled], [null, true], `seed ${seed}`);
      assert.ok(r.leaseReads > 0, 'and leases are still used');
    }
  }
});
