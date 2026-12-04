// Catching up a new server as a non-voting member before it is added (dissertation 4.2.1).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import type { AppendEntriesReply, Host, Message, NodeId, TimerKind } from '../src/types.ts';
import { InvariantViolation, Simulator } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';

interface Rig {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  timers: TimerKind[];
  clock: { t: number };
}

function rig(): Rig {
  const r: Rig = { sent: [], timers: [], clock: { t: 0 }, host: undefined as unknown as Host };
  r.host = {
    now: () => r.clock.t,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: (kind) => r.timers.push(kind),
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: () => {},
  };
  return r;
}

const cfg = (bugs?: PlantedBugs): RaftConfig => ({
  ...defaultTimings,
  random: () => 0.5,
  preVote: false,
  initialVoters: [0, 1, 2],
  ...(bugs ? { plantedBugs: bugs } : {}),
});
const ack = (matchIndex: number): AppendEntriesReply => ({ type: 'AppendEntriesReply', term: 1, success: true, matchIndex, round: 0 });
const isConfig = (m: Message): boolean =>
  m.type === 'AppendEntries' && m.entries.some((e) => typeof e.command === 'object' && e.command !== null && 'config' in e.command);

/** Node 0 leading voters {0,1,2} of servers {0,1,2,3} in term 1, its no-op committed. */
function leader(r: Rig, bugs?: PlantedBugs): RaftNode {
  const n = new RaftNode(0, [0, 1, 2, 3], r.host, cfg(bugs));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onMessage(1, ack(1));
  assert.equal(n.view().commitIndex, 1);
  return n;
}

test('addServer: refused for a voter, an unknown server, a non-leader, or while another catch-up runs', () => {
  const r = rig();
  const n = leader(r);
  assert.equal(n.addServer(1), false);
  assert.equal(n.addServer(9), false);
  assert.equal(n.addServer(3), true);
  assert.equal(n.addServer(3), false);
  const f = new RaftNode(1, [0, 1, 2, 3], rig().host, cfg());
  f.start();
  assert.equal(f.addServer(3), false);
});

test('a server being caught up gets entries and heartbeats but is not a voter', () => {
  const r = rig();
  const n = leader(r);
  r.sent.length = 0;
  n.addServer(3);
  assert.ok(r.sent.some((s) => s.to === 3 && s.msg.type === 'AppendEntries'));
  assert.deepEqual(n.view().voters, [0, 1, 2]);
  assert.deepEqual(n.view().catchUp, { id: 3, round: 1 });
  r.sent.length = 0;
  n.onTimer('heartbeat');
  assert.ok(r.sent.some((s) => s.to === 3));
});

test('a server being caught up counts toward no majority; planted countLearnerAcks counts it', () => {
  for (const [bugs, committed] of [[undefined, 1], [{ countLearnerAcks: true }, 2]] as const) {
    const r = rig();
    const n = leader(r, bugs);
    n.addServer(3);
    r.clock.t = 1_000; // round 1 runs long, so it does not end in a promotion
    n.propose('x'); // index 2
    n.onMessage(3, ack(2));
    assert.equal(n.view().commitIndex, committed);
  }
});

test('a round shorter than an election timeout ends in the configuration change', () => {
  const r = rig();
  const n = leader(r);
  n.addServer(3); // round 1: through index 1, from t=0
  r.clock.t = 200;
  n.propose('x'); // index 2 arrives during round 1
  r.sent.length = 0;
  n.onMessage(3, ack(1));
  assert.deepEqual(n.view().catchUp, { id: 3, round: 2 }, 'round 1 took 200 ms: another round');
  assert.ok(!r.sent.some((s) => isConfig(s.msg)));
  r.clock.t = 250;
  n.onMessage(3, ack(2));
  assert.equal(n.view().catchUp, null);
  assert.deepEqual(n.view().voters, [0, 1, 2, 3], 'round 2 took 50 ms: added');
  assert.equal(n.stats.catchUpPromotions, 1);
});

test('given up after 10 long rounds, or an election timeout with no progress', () => {
  const r = rig();
  const n = leader(r);
  n.addServer(3);
  for (let i = 1; i <= 10; i++) {
    r.clock.t += 200;
    n.propose(`x${i}`);
    n.onMessage(3, ack(n.view().lastLogIndex - 1));
  }
  assert.equal(n.view().catchUp, null);
  assert.equal(n.stats.catchUpAborts, 1);
  assert.deepEqual(n.view().voters, [0, 1, 2]);
  assert.notEqual(n.propose('after'), null, 'writes go on');

  const r2 = rig();
  const m = leader(r2);
  m.addServer(3);
  m.onTimer('catchUp'); // nothing yet: the first check only records the starting point
  assert.notEqual(m.view().catchUp, null);
  m.onTimer('catchUp');
  assert.equal(m.view().catchUp, null, 'still nothing: given up');
  assert.equal(m.stats.catchUpAborts, 1);
});

test('planted promoteBeforeCaughtUp places the change at once', () => {
  const r = rig();
  const n = leader(r, { promoteBeforeCaughtUp: true });
  assert.equal(n.addServer(3), true);
  assert.deepEqual(n.view().voters, [0, 1, 2, 3]);
});

// --- Availability, as in the dissertation's figure 4.4(a) -------------------------------

/**
 * Voters {0,1,2} and a spare, 3; no snapshots, so the spare must take the whole log as entries.
 * Write 2,000 entries, crash one follower (and, if `spareDown`, the spare), then add the spare,
 * directly or through addServer. Then a write every 10 ms for 3 s. Returns the longest any write
 * waited to commit, how many committed, and the voters at the end.
 */
function addDuringFailure(
  seed: number,
  how: 'direct' | 'addServer',
  spareDown: boolean,
  bugs?: PlantedBugs,
): { worstMs: number; committed: number; voters: readonly NodeId[] } {
  const sim = new Simulator({
    seed,
    nodeCount: 3,
    spares: 1,
    nemesis: false,
    workload: false,
    timings: { snapshotThreshold: 0 },
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
    ...(bugs ? { plantedBugs: bugs } : {}),
  });
  let leaderId: NodeId | null = null;
  while (leaderId === null) {
    sim.runFor(5);
    leaderId = sim.stableLeader();
  }
  const l = leaderId;
  let k = 0;
  const put = (): { index: number } | null => sim.propose(l, { id: `w${k++}`, op: 'put', key: 'k', value: String(k) });
  for (let i = 0; i < 2_000; i++) {
    put();
    if (i % 50 === 0) sim.runFor(5);
  }
  sim.runFor(300);
  sim.crash([0, 1, 2].find((i) => i !== l) as NodeId, 'process');
  if (spareDown) sim.crash(3, 'process');
  const node = sim.nodes[l] as RaftNode;
  assert.ok(how === 'direct' ? node.changeConfig([0, 1, 2, 3]) : node.addServer(3));
  const pending: { at: number; index: number }[] = [];
  let worstMs = 0;
  let committed = 0;
  for (let t = 0; t < 3_000; t += 10) {
    const p = put();
    if (p) pending.push({ at: sim.now, index: p.index });
    sim.runFor(10);
    const commit = sim.views()[l]?.commitIndex ?? 0;
    while (pending.length > 0 && (pending[0]?.index ?? Infinity) <= commit) {
      worstMs = Math.max(worstMs, sim.now - (pending.shift()?.at ?? 0));
      committed++;
    }
  }
  if (pending.length > 0) worstMs = Math.max(worstMs, sim.now - (pending[0]?.at ?? 0));
  return { worstMs, committed, voters: sim.views()[l]?.voters ?? [] };
}

test('adding an empty server while one voter is down: placed at once, commits stall; caught up first, they do not', () => {
  for (let seed = 1; seed <= 5; seed++) {
    const direct = addDuringFailure(seed, 'direct', false);
    const caught = addDuringFailure(seed, 'addServer', false);
    assert.ok(direct.worstMs > defaultTimings.electionTimeoutMinMs, `seed ${seed}: direct stalled ${direct.worstMs} ms`);
    assert.ok(caught.worstMs <= 50, `seed ${seed}: caught up first, worst ${caught.worstMs} ms`);
    assert.deepEqual(caught.voters, [0, 1, 2, 3]);
  }
});

test('adding a server that is down: placed at once, the cluster stops for good; through addServer, it is given up', () => {
  for (let seed = 1; seed <= 5; seed++) {
    const direct = addDuringFailure(seed, 'direct', true);
    assert.equal(direct.committed, 0, `seed ${seed}`);
    const caught = addDuringFailure(seed, 'addServer', true);
    assert.ok(caught.committed >= 290, `seed ${seed}: ${caught.committed} committed`);
    assert.deepEqual(caught.voters, [0, 1, 2]);
  }
});

test('planted promoteBeforeCaughtUp brings both failures back', () => {
  for (let seed = 1; seed <= 5; seed++) {
    assert.ok(addDuringFailure(seed, 'addServer', false, { promoteBeforeCaughtUp: true }).worstMs > defaultTimings.electionTimeoutMinMs);
    assert.equal(addDuringFailure(seed, 'addServer', true, { promoteBeforeCaughtUp: true }).committed, 0);
  }
});

/**
 * Voters {0,1,2} and spare 3. Cut the leader off with the spare, start catching the spare up, and
 * write on the leader. Correctly nothing commits there; the other two elect a leader of their own.
 */
function learnerSide(seed: number, bugs?: PlantedBugs): string | null {
  const sim = new Simulator({
    seed,
    nodeCount: 3,
    spares: 1,
    nemesis: false,
    workload: false,
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
    ...(bugs ? { plantedBugs: bugs } : {}),
  });
  try {
    let l: NodeId | null = null;
    while (l === null) {
      sim.runFor(5);
      l = sim.stableLeader();
    }
    let k = 0;
    const put = (at: NodeId): void => void sim.propose(at, { id: `w${k++}`, op: 'put', key: 'k', value: String(k) });
    put(l);
    sim.runFor(100);
    sim.network.partition([[l, 3], [0, 1, 2].filter((i) => i !== l)]);
    (sim.nodes[l] as RaftNode).addServer(3);
    for (let i = 0; i < 10; i++) {
      put(l);
      sim.runFor(10);
    }
    sim.runFor(1_000);
    for (let i = 0; i < 5; i++) {
      const now = sim.stableLeader();
      if (now !== null) put(now);
      sim.runFor(50);
    }
    return null;
  } catch (err) {
    if (err instanceof InvariantViolation) return err.message;
    throw err;
  }
}

test('planted countLearnerAcks: the leader and the server it is catching up commit without a majority', () => {
  // The leader has to be cut off with the newcomer, mid catch-up, while writes arrive. Random faults
  // never lined this up in 10,000 catchup-profile seeds. With in-flight messages crossing cuts
  // (as in the inflight profile) they do, twice in 10,000: seeds 5366 and 8215. Too few to say
  // the crossing is why. Scripted, 9 of 10 seeds catch it.
  let caught = 0;
  for (let seed = 1; seed <= 10; seed++) {
    if (/leader completeness/.test(learnerSide(seed, { countLearnerAcks: true }) ?? '')) caught++;
    assert.equal(learnerSide(seed), null, `seed ${seed} without the bug`);
  }
  assert.ok(caught >= 8, `caught ${caught} of 10`);
});

test('planted countLearnerAcks is found by random faults once in-flight messages cross cuts: seed 5327', () => {
  // With shared read rounds, 2 of 10,000 (5327, 7052); pipelining alone, once (3494); before it,
  // 5366 and 8215.
  const crossing = { ...profiles.catchup, network: { inFlightCrossesCuts: true } };
  assert.match(soak(5327, { ...crossing, plantedBugs: { countLearnerAcks: true } }).violation ?? '', /leader completeness/);
  assert.equal(soak(5327, crossing).violation, null);
});
