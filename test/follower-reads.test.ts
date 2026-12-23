// Follower reads (dissertation 6.4): a follower asks the leader for a read index, then waits to
// apply that far itself.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import { applyRecord, type AppendEntries, type Host, type LogEntry, type Message, type NodeId, type PersistentState, type ReadIndex, type ReadIndexReply, type TimerKind } from '../src/types.ts';
import { Simulator } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';

interface Rig {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  timers: TimerKind[];
  ready: number[];
  refused: number[];
  persisted: PersistentState | null;
  clock: { t: number };
}

function rig(): Rig {
  const r: Rig = { sent: [], timers: [], ready: [], refused: [], persisted: null, clock: { t: 1_000 }, host: undefined as unknown as Host };
  r.host = {
    now: () => r.clock.t,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: (kind) => r.timers.push(kind),
    persist: (rec) => void (r.persisted = applyRecord(r.persisted, structuredClone(rec))),
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: (token) => r.ready.push(token),
    readRefused: (token) => r.refused.push(token),
    applyPause: () => false,
  };
  return r;
}

const cfg = (bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftConfig => ({
  ...defaultTimings,
  random: () => 0.5,
  preVote: false,
  followerReads: true,
  ...(bugs ? { plantedBugs: bugs } : {}),
  ...extra,
});
const entries = (n: number): LogEntry[] => Array.from({ length: n }, (_, i) => ({ term: 1, command: `e${i + 1}` }));
const append = (prevLogIndex: number, es: LogEntry[], leaderCommit: number): AppendEntries => ({
  type: 'AppendEntries',
  term: 1,
  leaderId: 0,
  prevLogIndex,
  prevLogTerm: prevLogIndex === 0 ? 0 : 1,
  entries: es,
  leaderCommit,
  round: 1,
});
const asks = (r: Rig): ReadIndex[] => r.sent.map((s) => s.msg).filter((m): m is ReadIndex => m.type === 'ReadIndex');
const answers = (r: Rig): ReadIndexReply[] => r.sent.map((s) => s.msg).filter((m): m is ReadIndexReply => m.type === 'ReadIndexReply');

/** Node 1, following leader 0 in term 1, holding entries 1..3 of which `commit` are committed. */
function follower(r: Rig, commit: number, bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftNode {
  const n = new RaftNode(1, [0, 1, 2], r.host, cfg(bugs, extra));
  n.start();
  n.onMessage(0, append(0, entries(3), commit));
  assert.equal(n.view().lastApplied, commit);
  return n;
}

test('a follower takes a read only with follower reads on and a leader known', () => {
  const off = new RaftNode(1, [0, 1, 2], rig().host, cfg(undefined, { followerReads: false }));
  off.start();
  off.onMessage(0, append(0, [], 0));
  assert.equal(off.read(1), false);
  const r = rig();
  const fresh = new RaftNode(1, [0, 1, 2], r.host, cfg());
  fresh.start();
  assert.equal(fresh.read(1), false, 'no leader known yet');
  fresh.onMessage(0, append(0, [], 0));
  assert.equal(fresh.read(1), true);
  assert.deepEqual(
    r.sent.filter((s) => s.msg.type === 'ReadIndex').map((s) => [s.to, (s.msg as ReadIndex).term]),
    [[0, 1]],
  );
});

test('the follower serves only once it has applied the read index the leader sends', () => {
  const r = rig();
  const n = follower(r, 1);
  n.read(7);
  const [ask] = asks(r);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: ask?.id ?? '', index: 3 });
  assert.deepEqual(r.ready, [], 'applied 1 of 3');
  n.onMessage(0, append(3, [], 3));
  assert.deepEqual(r.ready, [7]);
});

test('planted followerSkipsApplyWait serves on the reply; planted followerOwnCommit never asks', () => {
  const r = rig();
  const n = follower(r, 1, { followerSkipsApplyWait: true });
  n.read(7);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id ?? '', index: 3 });
  assert.deepEqual(r.ready, [7]);
  assert.equal(n.view().lastApplied, 1);

  const r2 = rig();
  const m = follower(r2, 1, { followerOwnCommit: true });
  m.read(8);
  assert.deepEqual(asks(r2), []);
  assert.deepEqual(r2.ready, [8]);
});

test('a refusal drops the read, and so does a new term; answers that match nothing are ignored', () => {
  const r = rig();
  const n = follower(r, 3);
  n.read(7);
  const id = asks(r)[0]?.id ?? '';
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id, index: null });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id, index: 3 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: 'nobody', index: 3 });
  assert.deepEqual(r.ready, []);

  n.read(8);
  const id2 = asks(r)[1]?.id ?? '';
  n.onMessage(2, { type: 'AppendEntries', term: 2, leaderId: 2, prevLogIndex: 3, prevLogTerm: 1, entries: [], leaderCommit: 3, round: 1 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: id2, index: 3 });
  assert.deepEqual(r.ready, [], "term 1's answer arrives in term 2");
});

/** Node 0 leading {0,1,2} in term 1, with its no-op at index 1 not yet committed. */
function leader(r: Rig, extra: Partial<RaftConfig> = {}): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg(undefined, extra));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  return n;
}

test('the leader answers after committing an entry of its term and hearing from a majority', () => {
  const r = rig();
  const n = leader(r);
  n.onMessage(1, { type: 'ReadIndex', term: 1, id: 'a.1' });
  assert.deepEqual(answers(r), [], 'no-op not committed');
  n.onMessage(2, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round: 0 });
  assert.equal(n.view().commitIndex, 1);
  assert.deepEqual(answers(r), [], 'that reply answers an older round');
  const round = Math.max(...r.sent.map((s) => (s.msg.type === 'AppendEntries' ? s.msg.round : 0)));
  n.onMessage(2, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round });
  assert.deepEqual(answers(r), [{ type: 'ReadIndexReply', term: 1, id: 'a.1', index: 1 }]);
  assert.equal(n.stats.readIndexesGiven, 1);
});

test('a server that is not leader, or a leader asked about an older term, refuses', () => {
  const r = rig();
  const f = follower(r, 1);
  f.onMessage(2, { type: 'ReadIndex', term: 1, id: 'x' });
  assert.deepEqual(answers(r), [{ type: 'ReadIndexReply', term: 1, id: 'x', index: null }]);
  const r2 = rig();
  const n = new RaftNode(0, [0, 1, 2], r2.host, cfg(), { currentTerm: 2, votedFor: 0, log: [], snapshot: null });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 3, voteGranted: true });
  n.onMessage(1, { type: 'ReadIndex', term: 2, id: 'y' });
  assert.deepEqual(answers(r2), [{ type: 'ReadIndexReply', term: 3, id: 'y', index: null }]);
});

test('a leader holding a lease answers at once', () => {
  const r = rig();
  const n = leader(r, { leaseReads: true, maxClockDrift: 0.05 });
  n.onTimer('heartbeat');
  n.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round: 1, promise: 150 / 1.05 });
  assert.ok(n.holdsLease());
  r.sent.length = 0;
  n.onMessage(2, { type: 'ReadIndex', term: 1, id: 'z' });
  assert.deepEqual(answers(r), [{ type: 'ReadIndexReply', term: 1, id: 'z', index: 1 }]);
});

test('planted readIdsRestart: an answer sent before a restart serves a read registered after it', () => {
  // The answer must outlive the restart, and the new counter must reach its number. Random faults
  // do line it up, rarely: follower seeds 5337, 6690, 6961 and 8441 of 10,000 (none in the first
  // 2,000, which is why this was first thought out of reach). The next test checks 5337.
  for (const [bugs, served] of [[undefined, false], [{ readIdsRestart: true }, true]] as const) {
    let x = 0;
    const random = (): number => (x++ * 0.618_034) % 1;
    const r = rig();
    const before = follower(r, 0, bugs, { random });
    before.read(1);
    const old = asks(r)[0]?.id ?? '';
    // Restart in the same term. The leader has committed 3 meanwhile; this heartbeat says so but
    // does not match here (index 4 is missing), so the restarted node commits nothing yet.
    const after = new RaftNode(1, [0, 1, 2], r.host, cfg(bugs, { random }), r.persisted);
    after.start();
    after.onMessage(0, append(4, [], 3));
    after.read(2);
    assert.equal(asks(r)[1]?.id === old, served, 'same id after the restart');
    after.onMessage(0, { type: 'ReadIndexReply', term: 1, id: old, index: 0 });
    assert.equal(r.ready.includes(2), served);
    if (served) assert.equal(after.view().lastApplied, 0, 'served at index 0, though 3 was committed');
  }
});

test('a follower asks again for a read the leader has not answered within electionTimeoutMinMs', () => {
  // The request or the answer was lost: before this, nothing released the read until the term
  // changed (DECISIONS.md, "Follower reads asked again").
  const r = rig();
  const n = follower(r, 3);
  const beat = (): void => n.onMessage(0, append(3, [], 3));
  r.clock.t = 1_000;
  n.read(1);
  const first = asks(r)[0]?.id as string;
  r.clock.t = 1_149;
  beat();
  assert.equal(asks(r).length, 1, 'not yet: 149 ms');
  r.clock.t = 1_150;
  beat();
  const second = asks(r)[1]?.id as string;
  assert.equal(asks(r).length, 2, 'at 150 ms, once');
  assert.notEqual(second, first, 'under a new id');
  assert.deepEqual(asks(r)[1], { type: 'ReadIndex', term: 1, id: second });
  assert.equal(r.sent.at(-2)?.to, 0, 'to the leader');
  r.clock.t = 1_299;
  beat();
  assert.equal(asks(r).length, 2, 'counted again from the second request');
  r.clock.t = 1_300;
  beat();
  assert.equal(asks(r).length, 3);
  // The first request was only slow: its answer still serves the read, and the later ones are ignored.
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: first, index: 3 });
  assert.deepEqual(r.ready, [1], 'served by the answer to the first request');
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: second, index: 3 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[2]?.id as string, index: 3 });
  assert.deepEqual(r.ready, [1]);
  r.clock.t = 2_000;
  beat();
  assert.equal(asks(r).length, 3, 'a served read is not asked for again');
});

test('one request asks again for all reads overdue, at most once per electionTimeoutMinMs, and its answer serves every read waiting', () => {
  const r = rig();
  let readings = 0;
  const now = r.host.now;
  r.host.now = () => (readings++, now());
  const n = follower(r, 3);
  const beat = (): void => n.onMessage(0, append(3, [], 3));
  r.clock.t = 1_000;
  n.read(1); // answered with an index this node has not applied: it waits to apply, not to ask
  n.read(2);
  n.read(3);
  r.clock.t = 1_100;
  n.read(4);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id as string, index: 9 });
  r.clock.t = 1_150;
  readings = 0;
  beat();
  assert.equal(readings, 1, 'one clock reading for the check');
  assert.equal(asks(r).length, 5, 'reads 2 and 3 in one request; read 1 has its index, read 4 is 50 ms old');
  const both = asks(r)[4]?.id as string;
  r.clock.t = 1_250;
  beat();
  assert.equal(asks(r).length, 5, 'read 4 is due, but the follower asked again 100 ms ago');
  r.clock.t = 1_300;
  beat();
  assert.equal(asks(r).length, 6, 'and again at 300 ms, for read 4, though reads 2 and 3 are in it too');
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: both, index: 3 });
  assert.deepEqual(r.ready, [2, 3, 4], 'the answer to the first request asked again serves all three');
});

test('a lost read is served by an answer that comes after the next request asked again', () => {
  // Answers slower than electionTimeoutMinMs: each comes after the follower has asked again. Taking
  // only the latest request's answer, a read whose first request was lost was never served.
  const r = rig();
  const n = follower(r, 3);
  const beat = (): void => n.onMessage(0, append(3, [], 3));
  r.clock.t = 1_000;
  n.read(1);
  r.clock.t = 1_150;
  beat();
  const middle = asks(r)[1]?.id as string;
  r.clock.t = 1_300;
  beat();
  assert.equal(asks(r).length, 3);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: middle, index: 3 });
  assert.deepEqual(r.ready, [1]);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[2]?.id as string, index: 3 });
  assert.deepEqual(r.ready, [1]);
});

test('an answer serves no read first asked for after its request; nor does one from another incarnation', () => {
  const r = rig();
  const n = follower(r, 3);
  n.read(1);
  n.read(2);
  const one = asks(r)[0]?.id as string;
  const two = asks(r)[1]?.id as string;
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: one, index: 3 });
  assert.deepEqual(r.ready, [1], 'read 2 was asked for after request 1');
  const other = `x${two}`;
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: other, index: 3 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: 'nodot', index: 3 });
  assert.deepEqual(r.ready, [1], 'another nonce, or no number, serves nothing');
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: two, index: 3 });
  assert.deepEqual(r.ready, [1, 2]);
});

test('a read with its index is not asked for again, though another read waits', () => {
  const r = rig();
  const n = follower(r, 3);
  r.clock.t = 1_000;
  n.read(1);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id as string, index: 9 }); // not yet applied
  r.clock.t = 1_100;
  n.read(2);
  r.clock.t = 1_150;
  n.onMessage(0, append(3, [], 3));
  assert.equal(asks(r).length, 2, 'read 1 is due by age but has its index; read 2 is 50 ms old');
});

test('a refusal drops every read asked for up to its request, and none after', () => {
  const r = rig();
  const n = follower(r, 3);
  r.clock.t = 1_000;
  n.read(1);
  n.read(2);
  r.clock.t = 1_150;
  n.onMessage(0, append(3, [], 3));
  const again = asks(r).at(-1)?.id as string;
  n.read(3);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: again, index: null });
  // Answers to their own first requests now find nothing: both were dropped.
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id as string, index: 3 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[1]?.id as string, index: 3 });
  assert.deepEqual(r.ready, []);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[3]?.id as string, index: 3 });
  assert.deepEqual(r.ready, [3], 'read 3 was asked for after the refused request');
});

test('a message from the leader carrying a snapshot is a time to ask again too', () => {
  const r = rig();
  const n = follower(r, 3);
  r.clock.t = 1_000;
  n.read(1);
  r.clock.t = 1_150;
  // A snapshot this node already has (index 3, committed): it only answers, but it heard the leader.
  n.onMessage(0, { type: 'InstallSnapshot', term: 1, leaderId: 0, lastIncludedIndex: 3, lastIncludedTerm: 1, config: [0, 1, 2], offset: 0, data: '', done: true, round: 1 });
  assert.equal(asks(r).length, 2);
});

test('a read cancelled is not asked for again, nor served; a leader keeps the reads of its followers', () => {
  const r = rig();
  const n = follower(r, 3);
  r.clock.t = 1_000;
  n.read(1);
  n.read(2);
  n.cancelRead(1);
  r.clock.t = 1_150;
  n.onMessage(0, append(3, [], 3));
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id as string, index: 3 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[2]?.id as string, index: 3 });
  assert.deepEqual(r.ready, [2], 'read 1 neither asked for again nor served');
  // A leader: its own read cancelled is never served; a follower's request (token 0) stays.
  const lr = rig();
  const leader = new RaftNode(0, [0, 1, 2], lr.host, cfg());
  leader.start();
  leader.onTimer('election');
  leader.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  leader.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round: 0 });
  assert.equal(leader.view().commitIndex, 1);
  leader.read(7);
  leader.onMessage(2, { type: 'ReadIndex', term: 1, id: 'f.1' });
  leader.cancelRead(7);
  leader.cancelRead(0);
  // Two rounds: the follower's request joined the one after the round its own read started.
  for (let i = 0; i < 2; i++) {
    const round = Math.max(...lr.sent.map((s) => (s.msg as { round?: number }).round ?? 0));
    leader.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round });
  }
  assert.deepEqual(lr.ready, [], 'its own read was cancelled');
  assert.deepEqual(answers(lr).map((a) => [a.id, a.index]), [['f.1', 1]], 'the follower is still answered');
});

test('a leader refuses a read from a server it does not replicate to, and answers one it is catching up', () => {
  // Node 3 is in the cluster but not a voter: the leader sends it nothing, so it could never reach
  // the index it would be given.
  const r = rig();
  const n = new RaftNode(0, [0, 1, 2, 3], r.host, cfg(undefined, { initialVoters: [0, 1, 2] }));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round: 0 });
  assert.equal(n.view().commitIndex, 1);
  n.onMessage(3, { type: 'ReadIndex', term: 1, id: 'x.1' });
  n.onMessage(9, { type: 'ReadIndex', term: 1, id: 'y.1' });
  assert.deepEqual(answers(r).map((a) => [a.id, a.index]), [['x.1', null], ['y.1', null]], 'refused at once');
  assert.equal(n.addServer(3), true);
  n.onMessage(3, { type: 'ReadIndex', term: 1, id: 'x.2' });
  n.onMessage(1, { type: 'ReadIndex', term: 1, id: 'z.1' });
  for (let i = 0; i < 2; i++) {
    const round = Math.max(...r.sent.map((m) => (m.msg as { round?: number }).round ?? 0));
    n.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round });
  }
  assert.deepEqual(
    answers(r).map((a) => [a.id, a.index]),
    [['x.1', null], ['y.1', null], ['x.2', 1], ['z.1', 1]],
    'the server being caught up, and a voter, are answered',
  );
});

test('a follower tells its host of each read the leader refused, once, and of no other', () => {
  const r = rig();
  const n = follower(r, 3);
  let inside: number[] = [];
  r.host.readRefused = (token) => {
    r.refused.push(token);
    inside = n['followerReads'].map((f) => f.token);
  };
  n.read(1);
  n.read(2);
  n.read(3);
  n.cancelRead(1);
  const [one, two, three] = [0, 1, 2].map((i) => asks(r)[i]?.id as string) as [string, string, string];
  n.onMessage(0, { type: 'ReadIndexReply', term: 0, id: two, index: null });
  assert.deepEqual(r.refused, [], 'a refusal from an older term');
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: two, index: null });
  assert.deepEqual(r.refused, [2], 'read 1 was cancelled; read 3 was asked for after request 2');
  assert.deepEqual(inside, [3], 'dropped before the host hears of it');
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: two, index: null });
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: one, index: null });
  assert.deepEqual(r.refused, [2], 'told once');
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: three, index: 3 });
  assert.deepEqual([r.ready, r.refused], [[3], [2]], 'a read granted is served, not refused');
});

test('one refusal covering several reads tells the host of each', () => {
  const r = rig();
  const n = follower(r, 3);
  n.read(1);
  n.read(2);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[1]?.id as string, index: null });
  assert.deepEqual(r.refused, [1, 2]);
});

test('a follower that hears nothing from its leader for an election timeout forgets it and gives up its reads', () => {
  // A server removed from the configuration hears from no leader, and its term stands still: a read
  // granted an index it never reaches, or whose request was lost, would otherwise wait forever.
  const idle = rig();
  follower(idle, 3).onTimer('election');
  assert.deepEqual(idle.refused, [], 'no read waiting: nothing to tell');
  const r = rig();
  const m = follower(r, 3);
  m.read(1);
  m.read(2);
  m.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id as string, index: 9 });
  m.onTimer('election');
  assert.deepEqual(r.refused, [1, 2], 'one granted an index not reached, one not yet answered');
  assert.equal(m.view().leaderId, null);
  assert.deepEqual(r.ready, []);
  assert.equal(m.read(3), false, 'and takes no new read without a leader');
});

test('with pre-vote on, the host hears of reads given up before the pre-vote goes out', () => {
  // The order a replay checks.
  const r = rig();
  const order: string[] = [];
  const send = r.host.send;
  r.host.send = (to, msg) => (order.push(msg.type), send(to, msg));
  r.host.readRefused = (token) => void order.push(`refused ${token}`);
  const n = follower(r, 3, undefined, { preVote: true });
  n.read(1);
  order.length = 0;
  n.onTimer('election');
  assert.deepEqual(order, ['refused 1', 'RequestVote', 'RequestVote']);
  assert.equal(n.view().role, 'follower', 'a pre-vote, not an election');
});

test('a server outside its own configuration forgets its leader too, though it starts no election', () => {
  const r = rig();
  const n = new RaftNode(1, [0, 1, 2, 3], r.host, cfg(undefined, { initialVoters: [0, 2, 3] }));
  n.start();
  n.onMessage(0, append(0, entries(3), 3));
  assert.equal(n.view().leaderId, 0);
  n.read(1);
  r.sent.length = 0;
  n.onTimer('election');
  assert.deepEqual([r.refused, n.view().leaderId, n.view().role], [[1], null, 'follower']);
  assert.deepEqual(n['followerReads'], [], 'given up, not only told');
  assert.deepEqual(r.sent, [], 'no pre-vote, no vote request');
  assert.ok(r.timers.includes('election'), 'its timer runs on');
  // With no read waiting it forgets its leader too, and then takes no read.
  const idle = new RaftNode(1, [0, 1, 2, 3], rig().host, cfg(undefined, { initialVoters: [0, 2, 3] }));
  idle.start();
  idle.onMessage(0, append(0, entries(3), 3));
  idle.onTimer('election');
  assert.deepEqual([idle.view().leaderId, idle.read(2)], [null, false]);
});

test('a simulated client whose read is refused tries again after the retry pause, not at its timeout', () => {
  let sim!: Simulator;
  soak(1, { ...profiles.follower, traceLog: true } as typeof profiles.follower, (s) => (sim = s));
  const trace = sim.trace as string[];
  const at = (l: string): number => Number(l.split(' ')[0]);
  const owner = new Map<string, string>();
  for (const l of trace) {
    const m = / client (\S+) get .* read #(\d+)$/.exec(l);
    if (m) owner.set(m[2] as string, m[1] as string);
  }
  const gaps: number[] = [];
  trace.forEach((l, i) => {
    const m = / read \d+ #(\d+) refused$/.exec(l);
    if (!m) return;
    const c = owner.get(m[1] as string) as string;
    const next = trace.slice(i + 1).find((x) => x.includes(` client ${c} `));
    if (next) gaps.push(at(next) - at(l));
  });
  assert.ok(sim.readsRefused > 0 && gaps.length > 0, `${sim.readsRefused} refused`);
  assert.equal(gaps.length, sim.readsRefused, 'each refusal counted once');
  assert.ok(gaps.every((g) => g >= 10 && g <= 50), `retried within the retry pause: ${gaps}`);
});

test('a follower with no read waiting does not read its clock for one', () => {
  // A replay answers each clock reading from the recording, so a reading taken when nothing waits
  // would change every recording made with follower reads on.
  const r = rig();
  let readings = 0;
  const now = r.host.now;
  r.host.now = () => (readings++, now());
  const n = follower(r, 3);
  readings = 0;
  for (let i = 0; i < 5; i++) n.onMessage(0, append(3, [], 3));
  assert.equal(readings, 0, 'heartbeats with nothing waiting');
  n.read(1);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[0]?.id as string, index: 3 });
  readings = 0;
  n.onMessage(0, append(3, [], 3));
  assert.equal(readings, 0, 'after the read is served');
  n.read(2);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: asks(r)[1]?.id as string, index: 9 });
  readings = 0;
  n.onMessage(0, append(3, [], 3));
  assert.equal(readings, 0, 'with a read that has its index and waits only to apply');
});

test('asking again comes after the contact timer is set', () => {
  // The order a replay checks: the timer, then the request.
  const r = rig();
  const order: string[] = [];
  const send = r.host.send;
  r.host.send = (to, msg) => (order.push(msg.type), send(to, msg));
  r.host.setTimer = (kind) => void order.push(kind);
  const n = follower(r, 3);
  r.clock.t = 1_000;
  n.read(1);
  r.clock.t = 1_150;
  order.length = 0;
  n.onMessage(0, append(3, [], 3));
  assert.deepEqual(order.slice(0, 3), ['election', 'contact', 'ReadIndex']);
});

// --- In the simulator ------------------------------------------------------------

test('fault-free: followers serve reads, and every read passes the freshness check', () => {
  for (let seed = 1; seed <= 5; seed++) {
    const sim = new Simulator({ seed, nemesis: false, followerReads: true });
    sim.runFor(5_000);
    assert.ok(sim.followerReadsServed > 20, `seed ${seed}: ${sim.followerReadsServed} served by followers`);
    assert.ok(sim.readIndexReads > sim.followerReadsServed, `seed ${seed}: the leader serves some too`);
  }
});

test('planted readIdsRestart is found by random faults: follower seed 56', () => {
  // With pipelining, 2 of 10,000 (2068, 3954); before it, 4 (5337, 6690, 6961, 8441). With shared
  // read rounds too, none in seeds 1-30,000 and 5 in 30,001-60,000 (30594, 32680, 43143, 55861,
  // 56740). With the simulator batching by default, 1 in seeds 1-15,000 (2394); with snapshots in
  // pieces, also 1 (6388). Since a gap is held only from a leader already matched, 3 (310, 2485,
  // 14643). Since follower reads are asked for again, 3 (4362, 6518, 12434). Since an answer serves
  // every read asked for up to its request, 81, the first 214: after a restart, an answer to the old
  // incarnation's request n now serves any new read numbered n or less, not only the one whose id is
  // the same. Why the rate moved before that is not traced. Since a follower gives up its reads when
  // it loses its leader, 130, the first 56.
  assert.match(soak(56, { ...profiles.follower, plantedBugs: { readIdsRestart: true } }).violation ?? '', /read freshness/);
  assert.equal(soak(56, profiles.follower).violation, null);
});

test('planted followerSkipsApplyWait and followerOwnCommit are caught by read freshness', () => {
  // followerSkipsApplyWait was seed 1 until the simulator batched by default; now seed 2.
  assert.match(soak(2, { ...profiles.follower, plantedBugs: { followerSkipsApplyWait: true } }).violation ?? '', /read freshness/);
  assert.equal(soak(2, profiles.follower).violation, null);
  assert.match(soak(1, { ...profiles.follower, plantedBugs: { followerOwnCommit: true } }).violation ?? '', /read freshness/);
  assert.equal(soak(1, profiles.follower).violation, null);
});
