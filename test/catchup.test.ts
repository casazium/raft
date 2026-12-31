// Catching up a new server as a non-voting member before it is added (dissertation 4.2.1).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { CATCH_UP_PATIENCE, CATCH_UP_WORK, RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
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
    readRefused: () => {},
    applyPause: () => false,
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

test('setCluster: a server told of later can be added, and votes only then', () => {
  const ids = [0, 1, 2, 3, 9];
  const n = leader(rig());
  n.setCluster(ids);
  ids.push(8);
  assert.deepEqual(n.view().voters, [0, 1, 2]);
  assert.equal(n.addServer(8), false, 'the list was copied');
  assert.equal(n.addServer(9), true);
  const m = leader(rig());
  m.setCluster([0, 1, 2, 3, 9]);
  assert.notEqual(m.changeConfig([0, 1, 2, 9]), null);
});

test('addServer: refused before the term commits an entry, and while an earlier change is uncommitted', () => {
  const n = new RaftNode(0, [0, 1, 2, 3], rig().host, cfg());
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  assert.equal(n.addServer(3), false, 'the no-op is not committed');
  n.onMessage(1, ack(1));
  assert.notEqual(n.changeConfig([0, 1]), null);
  assert.equal(n.addServer(3), false, 'the removal of server 2 is not committed');
  n.onMessage(1, ack(2));
  assert.equal(n.view().commitIndex, 2);
  assert.equal(n.addServer(3), true);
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

test('given up after 10 long rounds, or CATCH_UP_PATIENCE checks in a row with no progress', () => {
  const r = rig();
  const n = leader(r);
  n.addServer(3);
  for (let i = 1; i <= 10; i++) {
    r.clock.t += 200;
    n.propose(`x${i}`);
    n.onMessage(3, ack(n.view().lastLogIndex - 1));
    if (i < 10) {
      // Each new round is to reach the log's end as it is now, not where the first round ended.
      assert.deepEqual(n.view().catchUp, { id: 3, round: i + 1 }, `round ${i}`);
      assert.equal(n['catchUp']?.end, n.view().lastLogIndex, `round ${i}`);
    }
  }
  assert.equal(n.view().catchUp, null);
  assert.equal(n.stats.catchUpAborts, 1);
  assert.deepEqual(n.view().voters, [0, 1, 2]);
  assert.notEqual(n.propose('after'), null, 'writes go on');

  // A server that never answers, on the test's clock with each timer honoured: given up on at
  // 1.65 s, eleven checks 150 ms apart (the first only records where it stands), which a server
  // whose first progress waits on two syncs of up to about 0.8 s outlasts (DECISIONS.md, "A new
  // server's first answers on a slow disk"). Fired by hand, a timer never set again would go unseen.
  const r2 = rig();
  const m = leader(r2);
  const due = new Map<TimerKind, number>();
  r2.host.setTimer = (kind, ms) => due.set(kind, r2.clock.t + ms);
  const runTo = (t: number) => {
    for (let at = due.get('catchUp'); at !== undefined && at <= t; at = due.get('catchUp')) {
      due.delete('catchUp');
      r2.clock.t = at;
      m.onTimer('catchUp');
    }
    r2.clock.t = t;
  };
  m.addServer(3);
  runTo(1649);
  assert.notEqual(m.view().catchUp, null, 'held until 1.65 s');
  runTo(1650);
  assert.equal(m.view().catchUp, null, 'still nothing at 1.65 s: given up');
  assert.equal(m.stats.catchUpAborts, 1);
  assert.deepEqual(m.view().voters, [0, 1, 2]);

  // Progress starts the count again: a server whose answers each wait out a long sync is kept.
  const r3 = rig();
  const k = leader(r3);
  for (const x of ['a', 'b', 'c']) k.propose(x);
  k.addServer(3); // the round ends at index 4
  k.onTimer('catchUp');
  for (let i = 1; i < CATCH_UP_PATIENCE; i++) k.onTimer('catchUp');
  k.onMessage(3, ack(2));
  k.onTimer('catchUp'); // the check that finds it
  for (let i = 1; i < CATCH_UP_PATIENCE; i++) k.onTimer('catchUp');
  assert.notEqual(k.view().catchUp, null, 'an answer, then one check short of the limit');
  // A copy of a held answer claims no more than before: not progress.
  k.onMessage(3, ack(2));
  k.onTimer('catchUp');
  assert.equal(k.view().catchUp, null);
  assert.equal(k.stats.catchUpAborts, 1);
  assert.deepEqual(k.view().voters, [0, 1, 2]);
});

test('more of the message it needs next is progress, where the host can tell, and only more than ever came', () => {
  const r = rig();
  const n = leader(r);
  for (const x of ['a', 'b', 'c']) n.propose(x);
  let come = 0;
  const asked: unknown[] = [];
  r.host.arrived = (...what) => {
    asked.push(what);
    return come;
  };
  const checks = (k: number): boolean => {
    for (let i = 0; i < k; i++) n.onTimer('catchUp');
    return n.view().catchUp !== null;
  };
  assert.equal(n.addServer(3), true);
  for (come = 1; come < 40; come++) assert.equal(checks(1), true, `${come}`);
  assert.deepEqual(asked[0], [3, 0, null]);
  assert.equal(checks(CATCH_UP_PATIENCE), true, 'the count began anew with the first of these');
  n.onMessage(3, ack(2));
  come = 5;
  assert.equal(checks(1), true);
  assert.deepEqual(asked.at(-1), [3, 2, null]);
  assert.equal(checks(CATCH_UP_PATIENCE - 1), true);
  come = 6; // of the next message, though less than came of the first
  assert.equal(checks(1), true);
  assert.equal(checks(CATCH_UP_PATIENCE - 2), true);
  come = 4;
  assert.equal(checks(1), true);
  assert.equal(checks(1), false, 'less than before is no progress');
  assert.equal(n.stats.catchUpAborts, 1);
});

test('a server that says that its disk is at work is waited for, where the host can tell', () => {
  const r = rig();
  const n = leader(r);
  for (const x of ['a', 'b', 'c']) n.propose(x);
  let works = true;
  const asked: unknown[] = [];
  r.host.working = (to) => {
    asked.push(to);
    return works;
  };
  const checks = (k: number): boolean => {
    for (let i = 0; i < k; i++) n.onTimer('catchUp');
    return n.view().catchUp !== null;
  };
  assert.equal(n.addServer(3), true);
  assert.equal(checks(5 * CATCH_UP_PATIENCE), true);
  assert.deepEqual(asked, Array(5 * CATCH_UP_PATIENCE).fill(3));
  works = false;
  assert.equal(checks(CATCH_UP_PATIENCE - 1), true);
  n.onMessage(3, ack(2));
  asked.length = 0;
  assert.equal(checks(1), true);
  assert.deepEqual(asked, [3], 'asked though it moved: what it said before then is over');
  assert.equal(checks(CATCH_UP_PATIENCE - 1), true);
  works = true;
  assert.equal(checks(1), true, 'the count begins anew');
  assert.equal(checks(CATCH_UP_WORK - 1), true);
  assert.equal(checks(CATCH_UP_PATIENCE - 1), true, 'not for good');
  n.onMessage(3, ack(3));
  assert.equal(checks(CATCH_UP_WORK + CATCH_UP_PATIENCE), true, 'it made progress');
  assert.equal(checks(1), false);
  assert.equal(n.stats.catchUpAborts, 1);
});

test('a piece of a snapshot that comes is progress for a server being added', () => {
  const r = rig();
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 1, config: [0, 1, 2], data: 'abcdefgh' };
  const n = new RaftNode(0, [0, 1, 2, 3], r.host, { ...cfg(), snapshotChunkSize: 4 }, { currentTerm: 0, votedFor: null, log: [], snapshot });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onMessage(1, ack(6));
  let come = 0;
  const asked: unknown[] = [];
  r.host.arrived = (...what) => {
    asked.push(what);
    return come;
  };
  const checks = (k: number): boolean => {
    for (let i = 0; i < k; i++) n.onTimer('catchUp');
    return n.view().catchUp !== null;
  };
  assert.equal(n.addServer(3), true);
  n.onMessage(3, { type: 'AppendEntriesReply', term: 1, success: false, matchIndex: 0, round: 0, prevLogIndex: 6 });
  assert.equal(r.sent.at(-1)?.msg.type, 'InstallSnapshot');
  for (come = 1; come < 30; come++) assert.equal(checks(1), true, `${come}`);
  assert.deepEqual(asked.at(-1), [3, 0, { index: 5, offset: 0 }]);
  n.onMessage(3, { type: 'InstallSnapshotReply', term: 1, matchIndex: 0, lastIncludedIndex: 5, offset: 4, round: 0 });
  come = 3;
  assert.equal(checks(1), true);
  assert.deepEqual(asked.at(-1), [3, 0, { index: 5, offset: 4 }]);
  assert.equal(checks(CATCH_UP_PATIENCE - 1), true);
  assert.equal(checks(1), false);
});

test('the first piece of a snapshot that comes is not replaced by a newer one, though its server is silent', () => {
  const r = rig();
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 1, config: [0, 1, 2], data: 'abcdefgh' };
  const n = new RaftNode(0, [0, 1, 2, 3], r.host, { ...cfg(), snapshotChunkSize: 4, snapshotThreshold: 1 }, { currentTerm: 0, votedFor: null, log: [], snapshot });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  let come = 0;
  const asked: unknown[] = [];
  r.host.arrived = (...what) => {
    asked.push(what);
    return come;
  };
  n.onMessage(2, { type: 'AppendEntriesReply', term: 1, success: false, matchIndex: 0, round: 0, prevLogIndex: 5 });
  assert.equal(r.sent.at(-1)?.msg.type, 'InstallSnapshot');
  n.onMessage(1, ack(6)); // committed, and a newer snapshot is taken
  const next = (k: number): unknown => {
    for (let i = 0; i < k; i++) {
      n.onMessage(1, ack(6));
      n.onTimer('quorum');
    }
    r.sent.length = 0;
    n.onTimer('heartbeat');
    const m = r.sent.find((s) => s.to === 2 && s.msg.type === 'InstallSnapshot')?.msg;
    return m?.type === 'InstallSnapshot' ? m.lastIncludedIndex : undefined;
  };
  for (come = 1; come < 30; come++) assert.equal(next(1), 5, `${come}`);
  assert.deepEqual(asked.at(-1), [2, 0, { index: 5, offset: 0 }]);
  come = 25; // less than ever came is no more of it
  assert.equal(next(CATCH_UP_PATIENCE - 1), 5);
  come = 29;
  assert.equal(next(1), 6);
  come = 40; // more of the newer one, and nobody is heard
  n.onTimer('quorum');
  assert.equal(n.view().role, 'follower', 'what comes to a server is no word from it');
});

test('what has come is not asked of a piece after the first, which is never replaced', () => {
  const r = rig();
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 1, config: [0, 1, 2], data: 'abcdefgh' };
  const n = new RaftNode(0, [0, 1, 2, 3], r.host, { ...cfg(), snapshotChunkSize: 4 }, { currentTerm: 0, votedFor: null, log: [], snapshot });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onMessage(2, { type: 'AppendEntriesReply', term: 1, success: false, matchIndex: 0, round: 0, prevLogIndex: 5 });
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 1, matchIndex: 0, lastIncludedIndex: 5, offset: 4, round: 0 });
  const asked: unknown[] = [];
  r.host.arrived = (...what) => asked.push(what);
  n.onTimer('quorum');
  assert.equal(n.view().role, 'leader');
  assert.deepEqual(asked, []);
});

test('pieces taken again and again do not renew how long it may be at work', () => {
  // One that is started again and again, each time before the snapshot is on its disk.
  const r = rig();
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 1, config: [0, 1, 2], data: 'abcdefgh' };
  const n = new RaftNode(0, [0, 1, 2, 3], r.host, { ...cfg(), snapshotChunkSize: 4 }, { currentTerm: 0, votedFor: null, log: [], snapshot });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onMessage(1, ack(6));
  r.host.working = () => true;
  const checks = (k: number): boolean => {
    for (let i = 0; i < k; i++) n.onTimer('catchUp');
    return n.view().catchUp !== null;
  };
  assert.equal(n.addServer(3), true);
  n.onMessage(3, { type: 'AppendEntriesReply', term: 1, success: false, matchIndex: 0, round: 0, prevLogIndex: 6 });
  assert.equal(checks(1), true);
  for (let k = 0; k < CATCH_UP_WORK / 4; k++) {
    for (const offset of [4, 0]) n.onMessage(3, { type: 'InstallSnapshotReply', term: 1, matchIndex: 0, lastIncludedIndex: 5, offset, round: 0 });
    assert.equal(checks(5), true, `${k}`);
  }
  assert.equal(checks(CATCH_UP_PATIENCE - 1), true);
  assert.equal(checks(1), false);
  assert.equal(n.stats.catchUpAborts, 1);
});

test('a catch-up ended by the leader leaving office is counted as dropped, and only then', () => {
  // A newer term: the leader adopts it and its catch-up goes with its office.
  const r = rig();
  const n = leader(r);
  assert.equal(n.addServer(3), true);
  n.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: false });
  assert.equal(n.view().role, 'follower');
  assert.equal(n.view().catchUp, null);
  assert.deepEqual([n.stats.catchUpDrops, n.stats.catchUpPromotions, n.stats.catchUpAborts], [1, 0, 0]);

  // Check-quorum: a leader that has heard from no majority steps down, its catch-up with it.
  const r2 = rig();
  const m = leader(r2);
  assert.equal(m.addServer(3), true);
  m.onTimer('quorum'); // heard from 1 since the start
  assert.notEqual(m.view().catchUp, null);
  m.onTimer('quorum'); // heard from nobody since
  assert.equal(m.view().role, 'follower');
  assert.deepEqual([m.stats.catchUpDrops, m.stats.catchUpPromotions, m.stats.catchUpAborts], [1, 0, 0]);

  // Leaving office with no catch-up running drops nothing, and neither does a promotion or an abort.
  const r3 = rig();
  const k = leader(r3);
  k.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: false });
  assert.equal(k.view().role, 'follower');
  assert.equal(k.stats.catchUpDrops, 0);
  const r4 = rig();
  const p = leader(r4);
  assert.equal(p.addServer(3), true);
  p.onMessage(3, ack(1)); // caught up within the first round: promoted
  assert.equal(p.addServer(3), false);
  p.onTimer('quorum');
  p.onTimer('quorum');
  assert.equal(p.view().role, 'follower');
  assert.deepEqual([p.stats.catchUpDrops, p.stats.catchUpPromotions, p.stats.catchUpAborts], [0, 1, 0]);
  const r5 = rig();
  const q = leader(r5);
  assert.equal(q.addServer(3), true);
  for (let i = 0; i <= CATCH_UP_PATIENCE; i++) q.onTimer('catchUp');
  assert.equal(q.view().catchUp, null);
  q.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: false });
  assert.equal(q.view().role, 'follower');
  assert.deepEqual([q.stats.catchUpDrops, q.stats.catchUpPromotions, q.stats.catchUpAborts], [0, 0, 1]);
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
 * Write 5,000 entries, crash one follower (and, if `spareDown`, the spare), then add the spare,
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
  for (let i = 0; i < 5_000; i++) {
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
  // line that up in 10 of 10,000 catchup-profile seeds (the next test). Scripted, 10 of 10 seeds
  // catch it, before CATCH_UP_PATIENCE too.
  let caught = 0;
  for (let seed = 1; seed <= 10; seed++) {
    if (/leader completeness/.test(learnerSide(seed, { countLearnerAcks: true }) ?? '')) caught++;
    assert.equal(learnerSide(seed), null, `seed ${seed} without the bug`);
  }
  assert.ok(caught >= 8, `caught ${caught} of 10`);
});

test('planted countLearnerAcks is found by random faults: catchup seed 257', () => {
  // 10 of 10,000 catchup seeds (66, 81, 257, 668, 1314, 3984, 4026, 4803, 5186, 8188) since a
  // catch-up is given up only after CATCH_UP_PATIENCE checks without progress: it lasts longer, so a
  // cut has longer to land in it. Before, 1 in 10,000 (1314), and with in-flight messages crossing
  // cuts 2 (2933, 5327; earlier 3494, and 5366 and 8215). With crossing now, 10 of 10,000 as well
  // (66, 257, 1145, 2933, 3984, 4026, 5186, 8188, 9443, 9684). Since a gap is held only from a
  // leader already matched, 5 of 10,000 without crossing (257, 286, 3984, 5186, 7833).
  assert.match(soak(257, { ...profiles.catchup, plantedBugs: { countLearnerAcks: true } }).violation ?? '', /leader completeness/);
  assert.equal(soak(257, profiles.catchup).violation, null);
});
