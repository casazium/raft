// Paths through the node that the other tests do not take (DECISIONS.md, "TypeScript coverage").
// Each test checks what the node does on the path: what it sends, refuses, or leaves unchanged.
// They mirror python/tests/test_node_paths.py where the paths are the same.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type RaftConfig } from '../src/node.ts';
import { Rng } from '../src/rng.ts';
import type { AppendEntriesReply, Host, InstallSnapshot, Message, NodeId, PersistentState } from '../src/types.ts';

interface Rig {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  clock: { t: number };
}

function rig(): Rig {
  const sent: { to: NodeId; msg: Message }[] = [];
  const clock = { t: 0 };
  const host: Host = {
    now: () => clock.t,
    send: (to, msg) => sent.push({ to, msg }),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: () => {},
  };
  return { host, sent, clock };
}

const empty: PersistentState = { currentTerm: 1, votedFor: null, log: [], snapshot: null };

/** Node 0, leader of term 2 with its no-op (index 1) committed by server 1. */
function leader(ids: NodeId[], extra: Partial<RaftConfig> = {}, persisted: PersistentState = empty): { n: RaftNode; r: Rig } {
  const r = rig();
  const n = new RaftNode(0, ids, r.host, { ...defaultTimings, random: () => 0.5, preVote: false, ...extra }, persisted);
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  if (persisted.snapshot === null) n.onMessage(1, ack(1));
  r.sent.length = 0;
  return { n, r };
}

const ack = (matchIndex: number, round = 0): AppendEntriesReply =>
  ({ type: 'AppendEntriesReply', term: 2, success: true, matchIndex, round, prevLogIndex: 0 });

const sentOf = (r: Rig, type: Message['type'], to?: NodeId) =>
  r.sent.filter((s) => s.msg.type === type && (to === undefined || s.to === to)).map((s) => s.msg);

test('a leader ignores AppendEntries and InstallSnapshot from another server in its own term', () => {
  const { n, r } = leader([0, 1, 2]);
  const before = n.view();
  n.onMessage(1, { type: 'AppendEntries', term: 2, leaderId: 1, prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0, round: 0 });
  const snap: InstallSnapshot = {
    type: 'InstallSnapshot', term: 2, leaderId: 1, lastIncludedIndex: 9, lastIncludedTerm: 2, config: [0, 1, 2],
    offset: 0, data: '', done: true, round: 0,
  };
  n.onMessage(1, snap);
  assert.deepEqual(n.view(), before); // still leader, same term, no snapshot taken
  assert.equal(n.snapshotInfo(), null);
  assert.deepEqual(r.sent, []); // and no reply: only a broken election could send these
});

test('a transfer whose every piece arrived but did not take starts again from the beginning', () => {
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 1, config: [0, 1, 2], data: { k: 'v'.repeat(40) } };
  const { n, r } = leader([0, 1, 2], { snapshotChunkSize: 32 }, { currentTerm: 1, votedFor: null, log: [], snapshot });
  n.onMessage(1, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 0, round: 0, prevLogIndex: 5 });
  const pieces = () => sentOf(r, 'InstallSnapshot', 1) as InstallSnapshot[];
  assert.deepEqual(pieces().map((p) => [p.offset, p.done]), [[0, false]]);
  const first = pieces()[0]!;
  const reply = { type: 'InstallSnapshotReply' as const, term: 2, lastIncludedIndex: 5, round: 0 };
  n.onMessage(1, { ...reply, offset: 32, matchIndex: 0 });
  assert.deepEqual(pieces().map((p) => [p.offset, p.done]), [[0, false], [32, true]]);
  const total = 32 + pieces()[1]!.data.length;
  // Every character arrived, yet the server still has nothing (it restarted before taking it).
  n.onMessage(1, { ...reply, offset: total, matchIndex: 0 });
  r.sent.length = 0;
  n.onTimer('heartbeat');
  const again = pieces();
  assert.equal(again.length, 1);
  assert.equal(again[0]!.offset, 0); // from the start, not past the end
  assert.equal(again[0]!.data, first.data);
});

test('answers for a round never sent grant no lease; the round that was sent does', () => {
  const { n } = leader([0, 1, 2], { leaseReads: true });
  n.onTimer('heartbeat'); // round 1, sent at time 0
  n.onMessage(1, ack(1, 6)); // both peers claim round 6, which this leader never started
  n.onMessage(2, ack(1, 6));
  assert.equal(n.holdsLease(), false);
  // The guard this pins has no public effect: without it the expiry is NaN, and now < NaN is false
  // too. The private read keeps the expiry a number, so a later use of it cannot get NaN.
  assert.equal(n['leaseExpiry'](), -Infinity);
  const { n: m, r } = leader([0, 1, 2], { leaseReads: true });
  m.onTimer('heartbeat');
  m.onMessage(1, ack(1, 1));
  assert.equal(m.holdsLease(), true);
  r.clock.t = 149.9;
  assert.equal(m.holdsLease(), true);
  r.clock.t = 150;
  assert.equal(m.holdsLease(), false);
});

test('a server caught up while a transfer runs is not promoted, and the refusal is counted', () => {
  const { n } = leader([0, 1, 2, 3], { initialVoters: [0, 1, 2] });
  assert.equal(n.addServer(3), true);
  assert.equal(n.transferLeadership(1), true);
  n.onMessage(3, ack(1)); // caught up within one round, but no change is allowed during a transfer
  assert.equal(n.view().catchUp, null);
  assert.deepEqual(n.view().voters, [0, 1, 2]);
  assert.equal(n.stats.catchUpAborts, 1);
  assert.equal(n.stats.catchUpPromotions, 0);
});

test('a term asked for inside the snapshot is an error; the snapshot index itself is known', () => {
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 3, config: [0, 1, 2], data: null };
  const n = new RaftNode(0, [0, 1, 2], rig().host, { ...defaultTimings, random: () => 0.5 }, { currentTerm: 3, votedFor: null, log: [], snapshot });
  assert.equal(n['termAt'](5), 3);
  assert.equal(n['termAt'](6), 0); // past the end of the log
  assert.throws(() => n['termAt'](4), /term of index 4 asked for, compacted into snapshot 5/);
});

test('a reply from a server the leader does not track starts it being tracked, and fed', () => {
  // Server 3 is in the cluster but not a voter and not being caught up, so the leader holds no
  // matchIndex or nextIndex for it: a late reply from a server just removed looks like this.
  const { n, r } = leader([0, 1, 2, 3], { initialVoters: [0, 1, 2] });
  n.propose('x');
  r.sent.length = 0;
  assert.equal(n['matchIndex'].has(3), false);
  n.onMessage(3, ack(0));
  assert.equal(n['matchIndex'].get(3), 0);
  // Sent everything from index 1 (the no-op and x), and, pipelining, assumed it arrives.
  const sent = sentOf(r, 'AppendEntries', 3) as { prevLogIndex: number; entries: unknown[] }[];
  assert.deepEqual(sent.map((m) => [m.prevLogIndex, m.entries.length]), [[0, 2]]);
  assert.equal(n['nextIndex'].get(3), 3);
  assert.deepEqual(n.view().voters, [0, 1, 2]); // tracked and sent to, but not counted
  assert.equal(n.view().commitIndex, 1);
  // A snapshot reply from it is handled the same way.
  const { n: m, r: mr } = leader([0, 1, 2, 3], { initialVoters: [0, 1, 2] });
  m.onMessage(3, { type: 'InstallSnapshotReply', term: 2, matchIndex: 0, lastIncludedIndex: 0, offset: 0, round: 0 });
  assert.equal(m['matchIndex'].get(3), 0);
  assert.equal(sentOf(mr, 'AppendEntries', 3).length, 1); // the no-op
  assert.equal(m['nextIndex'].get(3), 2);
});

test('pick from an empty list is an error; from one item it is that item', () => {
  const rng = new Rng(7);
  assert.throws(() => rng.pick([]), /pick from empty list/);
  for (let i = 0; i < 20; i++) assert.equal(rng.pick([3]), 3);
  const seen = new Set<string>();
  for (let i = 0; i < 200; i++) seen.add(rng.pick(['a', 'b', 'c']));
  assert.deepEqual([...seen].sort(), ['a', 'b', 'c']);
});
