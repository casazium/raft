// Paths through the node that the other tests do not take (DECISIONS.md, "TypeScript coverage").
// Each test checks what the node does on the path: what it sends, refuses, or leaves unchanged.
// They mirror python/tests/test_node_paths.py where the paths are the same.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type RaftConfig } from '../src/node.ts';
import { Rng } from '../src/rng.ts';
import { snapshotText } from '../src/types.ts';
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
    readRefused: () => {},
    applyPause: () => false,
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

// A transfer kept through compaction (DECISIONS.md), the twin of python/tests/test_snapshot_pieces.py.
const BIG = { kv: [['a', 'ünï😀'], ['b', 'x'.repeat(30)]], n: [1, 2.5, -3] };
const NEWER = { kv: [['c', 'a newer snapshot, longer than one piece']] };

/**
 * Node 0 leading {0,1,2} in term 4 from a snapshot through index 4 (term 3), its no-op (index 6)
 * committed, in pieces of 10, taking a snapshot (NEWER) every three entries applied.
 */
function compactingLeader(cluster: NodeId[] = [0, 1, 2]): { n: RaftNode; r: Rig } {
  const r = rig();
  r.host.snapshot = () => NEWER;
  const persisted: PersistentState = {
    currentTerm: 3, votedFor: null, log: [{ term: 3, command: 'e5' }],
    snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 3, config: [0, 1, 2], data: BIG },
  };
  const n = new RaftNode(0, cluster, r.host,
    { ...defaultTimings, random: () => 0.5, preVote: false, snapshotChunkSize: 10, snapshotThreshold: 3, initialVoters: [0, 1, 2] }, persisted);
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 4, voteGranted: true });
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0, prevLogIndex: 5 });
  assert.equal(n.view().commitIndex, 6);
  assert.equal(n.snapshotInfo()?.lastIncludedIndex, 4);
  return { n, r };
}

/** Commit index 7 through server 1, which makes the leader take a snapshot there. */
function compact(n: RaftNode): void {
  n.propose('e7');
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 7, round: 0, prevLogIndex: 6 });
  assert.equal(n.snapshotInfo()?.lastIncludedIndex, 7);
  assert.deepEqual(n.snapshotInfo()?.data, NEWER);
}

const pieceReply = (n: RaftNode, offset: number, matchIndex = 0) =>
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex, lastIncludedIndex: 4, offset, round: 0 });

/** Each piece to server 2, naming its snapshot by index and last term: the old (4, 3), the newer (7, 4). */
const to2 = (r: Rig) => (sentOf(r, 'InstallSnapshot', 2) as InstallSnapshot[])
  .map((p) => [p.lastIncludedIndex, p.lastIncludedTerm, p.offset, p.data]);

const behind = (n: RaftNode) =>
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 2, round: 0, prevLogIndex: 5 });

test('a transfer under way keeps its snapshot when the leader compacts', () => {
  // Restarting on every newer snapshot could keep a slow server from ever finishing.
  const { n, r } = compactingLeader();
  const old = snapshotText(BIG);
  const fresh = snapshotText(NEWER);
  behind(n);
  assert.deepEqual(to2(r), [[4, 3, 0, old.slice(0, 10)]]);
  pieceReply(n, 10);
  compact(n);
  r.sent.length = 0;
  n.onTimer('heartbeat'); // at once: the first offset past 0 is already under way
  assert.deepEqual(to2(r), [[4, 3, 10, old.slice(10, 20)]]);
  r.sent.length = 0;
  pieceReply(n, 20);
  assert.deepEqual(to2(r), [[4, 3, 20, old.slice(20, 30)]]); // the old snapshot, from where it was
  r.sent.length = 0;
  pieceReply(n, old.length - 3);
  assert.deepEqual(to2(r), [[4, 3, old.length - 3, old.slice(-3)]]);
  r.sent.length = 0;
  pieceReply(n, old.length, 4); // installed: the server now needs what comes after index 4
  assert.deepEqual(to2(r), [[7, 4, 0, fresh.slice(0, 10)]]); // inside the newer snapshot, so that one, from 0
});

/** Quorum checks that hear from server 1 and not from server 2, after one that clears what was heard. */
function silent(n: RaftNode, checks = 10): void {
  for (let i = 0; i <= checks; i++) {
    n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0, prevLogIndex: 5 });
    n.onTimer('quorum');
  }
  assert.equal(n.view().role, 'leader');
}

test('a transfer keeps its snapshot from its first piece on', () => {
  // The answer to a first piece names its snapshot, and one about a snapshot since replaced moves
  // nothing: a leader that took one more often than a round trip would never get past the first.
  const { n, r } = compactingLeader();
  const old = snapshotText(BIG);
  behind(n);
  compact(n);
  n.onTimer('quorum'); // server 2 has been heard from
  r.sent.length = 0;
  n.onTimer('heartbeat');
  assert.deepEqual(to2(r), [[4, 3, 0, old.slice(0, 10)]]);
  r.sent.length = 0;
  pieceReply(n, 10);
  assert.deepEqual(to2(r), [[4, 3, 10, old.slice(10, 20)]]);
});

test('a first piece is kept through nine silent checks, and hearing from its server starts the count again', () => {
  // The host may hold the piece for the leader's own disk, longer than one check.
  const { n, r } = compactingLeader();
  const next = () => {
    r.sent.length = 0;
    n.onTimer('heartbeat');
    return to2(r)[0]?.[0];
  };
  behind(n);
  compact(n);
  silent(n, 9);
  assert.equal(next(), 4);
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 0, offset: 0, round: 0 }); // contact only
  silent(n, 9);
  assert.equal(next(), 4);
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0, prevLogIndex: 5 });
  n.onTimer('quorum'); // the tenth
  assert.equal(next(), 7);
});

test('a server that answers a first piece with nothing held is sent the newest next', () => {
  // One piece, whole, that it could not read: it is heard from, and its answer moves nothing.
  const { n, r } = compactingLeader();
  behind(n);
  compact(n);
  r.sent.length = 0;
  pieceReply(n, 0);
  assert.deepEqual(to2(r), []); // not at once: that would be a loop
  n.onTimer('heartbeat');
  assert.deepEqual(to2(r), [[7, 4, 0, snapshotText(NEWER).slice(0, 10)]]);
});

test('a snapshot sent whole and not installed is followed by the newest', () => {
  const { n, r } = compactingLeader();
  behind(n);
  compact(n);
  r.sent.length = 0;
  pieceReply(n, snapshotText(BIG).length); // all of it held, matchIndex still 0
  assert.deepEqual(to2(r), [[7, 4, 0, snapshotText(NEWER).slice(0, 10)]]);
});

test('a transfer under way keeps its snapshot though its server goes silent', () => {
  const { n, r } = compactingLeader();
  behind(n);
  pieceReply(n, 10);
  compact(n);
  silent(n);
  r.sent.length = 0;
  n.onTimer('heartbeat');
  assert.deepEqual(to2(r), [[4, 3, 10, snapshotText(BIG).slice(10, 20)]]);
});

test('a server that starts a snapshot over is sent the newest', () => {
  // It lost what it had (a restart). Nothing is lost by switching.
  const { n, r } = compactingLeader();
  behind(n);
  pieceReply(n, 10);
  r.sent.length = 0;
  pieceReply(n, 0);
  assert.deepEqual(to2(r), [[4, 3, 0, snapshotText(BIG).slice(0, 10)]]); // no newer one: the same again
  pieceReply(n, 10);
  compact(n);
  r.sent.length = 0;
  pieceReply(n, 0);
  assert.deepEqual(to2(r), [[7, 4, 0, snapshotText(NEWER).slice(0, 10)]]);
});

test('a first piece to a server gone silent is of the newest snapshot', () => {
  // It may be down for long: nothing is lost by switching.
  const { n, r } = compactingLeader();
  behind(n);
  assert.equal(n['snapshotSent'].get(2)?.offset, 0);
  compact(n);
  silent(n);
  r.sent.length = 0;
  n.onTimer('heartbeat');
  assert.deepEqual(to2(r), [[7, 4, 0, snapshotText(NEWER).slice(0, 10)]]);
});

test('two servers on different snapshots each get their own snapshot\'s text', () => {
  // Server 2 is part way through the old snapshot when server 3, a spare being added, starts on the
  // newer one, whose text the leader then caches. Server 2's next piece is still the old text.
  const { n, r } = compactingLeader([0, 1, 2, 3]);
  const old = snapshotText(BIG);
  behind(n);
  pieceReply(n, 10);
  compact(n);
  assert.equal(n.addServer(3), true);
  n.onMessage(3, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 0, round: 0, prevLogIndex: 7 });
  const to3 = (sentOf(r, 'InstallSnapshot', 3) as InstallSnapshot[]).map((p) => [p.lastIncludedIndex, p.offset, p.data]);
  assert.deepEqual(to3, [[7, 0, snapshotText(NEWER).slice(0, 10)]]);
  r.sent.length = 0;
  pieceReply(n, 20);
  assert.deepEqual(to2(r), [[4, 3, 20, old.slice(20, 30)]]);
  // Past the newer text's end (56), the old one (96) still has pieces, none of them the last.
  r.sent.length = 0;
  pieceReply(n, 60);
  const done = (sentOf(r, 'InstallSnapshot', 2) as InstallSnapshot[]).map((p) => [p.offset, p.data, p.done]);
  assert.deepEqual(done, [[60, old.slice(60, 70), false]]);
});

/** Commit through `index` by server 1, which makes the leader take a snapshot there. */
function commitThrough(n: RaftNode, index: number): void {
  while (n.view().lastLogIndex < index) n.propose(`e${n.view().lastLogIndex + 1}`);
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: index, round: 0, prevLogIndex: index - 1 });
  assert.equal(n.snapshotInfo()?.lastIncludedIndex, index);
}

test('an installed transfer is not resumed by a late reply once the leader compacts', () => {
  // A finished transfer kept past its install holds its text, and a late answer to its first piece
  // moves its offset off 0, which keeps it when the server next needs a snapshot: it would be sent
  // the old one, from the middle, after installing it.
  const { n, r } = compactingLeader();
  const old = snapshotText(BIG);
  behind(n);
  pieceReply(n, 10);
  pieceReply(n, old.length, 4); // installed: the reply a follower sends, matchIndex exactly 4
  pieceReply(n, 10); // a late, reordered answer to the first piece
  compact(n); // server 2's answers to the entries are lost
  r.sent.length = 0;
  n.onTimer('heartbeat');
  n.onTimer('heartbeat'); // stalled: back to matchIndex + 1 = 5, inside the snapshot through 7
  assert.deepEqual(to2(r), [[7, 4, 0, snapshotText(NEWER).slice(0, 10)]]);
});

test('a transfer is dropped once entries reach exactly its snapshot, and not before', () => {
  // Server 2 is slow, not behind: its answers come late. Rewound into the snapshot through 7, it is
  // sent that snapshot; then its answers to the entries arrive.
  const { n, r } = compactingLeader();
  const fresh = snapshotText(NEWER);
  compact(n);
  n.onTimer('heartbeat');
  n.onTimer('heartbeat'); // no answer from server 2: rewound to 1, so the snapshot through 7
  assert.deepEqual(to2(r).at(-1), [7, 4, 0, fresh.slice(0, 10)]);
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 7, offset: 10, round: 0 });
  r.sent.length = 0;
  // Its answer for the no-op (index 6) is short of the snapshot: the transfer goes on from 10.
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0, prevLogIndex: 5 });
  assert.deepEqual(to2(r), [[7, 4, 10, fresh.slice(10, 20)]]);
  r.sent.length = 0;
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 7, offset: 20, round: 0 });
  assert.deepEqual(to2(r), [[7, 4, 20, fresh.slice(20, 30)]]); // and a piece's answer, with match 6, keeps it too
  // Its answer for index 7 is exactly the snapshot: the transfer is done with.
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 7, round: 0, prevLogIndex: 6 });
  commitThrough(n, 10);
  r.sent.length = 0;
  n.onTimer('heartbeat');
  n.onTimer('heartbeat'); // stalled at 7: back to 8, inside the snapshot through 10, sent from 0
  assert.deepEqual(to2(r), [[10, 4, 0, fresh.slice(0, 10)]]);
});

test('a transfer finished by entries is dropped even after the leader compacts past it', () => {
  // The transfer is measured against its own snapshot (7), not the leader's newest (10).
  const { n, r } = compactingLeader();
  const fresh = snapshotText(NEWER);
  compact(n);
  n.onTimer('heartbeat');
  n.onTimer('heartbeat'); // no answer from server 2: rewound to 1, so the snapshot through 7
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 7, offset: 10, round: 0 });
  commitThrough(n, 10);
  r.sent.length = 0;
  // Server 2's late answer for index 7 ends the transfer; it next needs index 8, inside the
  // snapshot through 10, which it is sent from 0.
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 7, round: 0, prevLogIndex: 6 });
  assert.deepEqual(to2(r), [[10, 4, 0, fresh.slice(0, 10)]]);
});

test('a late answer about an older snapshot, from a server that held it already, keeps the newer transfer', () => {
  // Server 2 had committed index 4 when the leader rewound it and sent that snapshot's first piece,
  // so it answered with matchIndex 4 at once; that answer is delayed. The transfer has meanwhile
  // switched to the snapshot through 7, and the answer must not end it: 4 is not its snapshot.
  const { n, r } = compactingLeader();
  const fresh = snapshotText(NEWER);
  n.onTimer('heartbeat');
  n.onTimer('heartbeat'); // no answer from server 2: rewound to 1, so the snapshot through 4
  assert.deepEqual(to2(r).at(-1)?.slice(0, 3), [4, 3, 0]);
  compact(n);
  silent(n);
  n.onTimer('heartbeat'); // nothing heard from server 2, so it switches to the snapshot through 7
  assert.deepEqual(to2(r).at(-1), [7, 4, 0, fresh.slice(0, 10)]);
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 7, offset: 10, round: 0 });
  r.sent.length = 0;
  pieceReply(n, 0, 4); // the delayed answer about the snapshot through 4
  assert.deepEqual(to2(r), [[7, 4, 10, fresh.slice(10, 20)]]);
});

test('a transfer installed after the leader compacts goes straight on to the newer snapshot', () => {
  // The install's answer ends the old transfer before the next is started, not after: ended after,
  // the new transfer would be the one dropped, and its next piece would wait for a heartbeat.
  const { n, r } = compactingLeader();
  const old = snapshotText(BIG);
  const fresh = snapshotText(NEWER);
  behind(n);
  pieceReply(n, 10);
  compact(n);
  r.sent.length = 0;
  pieceReply(n, old.length, 4); // installed: what comes next is inside the snapshot through 7
  assert.deepEqual(to2(r), [[7, 4, 0, fresh.slice(0, 10)]]);
  r.sent.length = 0;
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 7, offset: 10, round: 0 });
  assert.deepEqual(to2(r), [[7, 4, 10, fresh.slice(10, 20)]]); // the next piece goes at once
});

test('a piece names its own snapshot\'s configuration, not the newest one\'s', () => {
  // A snapshot through 4 whose configuration is {0,1,2,3}, of five servers. Server 2 is part way
  // through it when the leader removes server 3 (index 7) and compacts there, with {0,1,2}; then
  // server 4, a spare being added, starts on that newer snapshot, so the leader's cached text is
  // now the newer one's. Every piece of the old text still names the old configuration. Named the
  // newest, that would only put a committed configuration on server 2 early, with the wrong index;
  // named from the leader's voters, which take a change as soon as it is appended, it could put
  // one there that never commits (DECISIONS.md, "The configuration a piece names").
  const r = rig();
  r.host.snapshot = () => NEWER;
  const persisted: PersistentState = {
    currentTerm: 3, votedFor: null, log: [{ term: 3, command: 'e5' }],
    snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 3, config: [0, 1, 2, 3], data: BIG },
  };
  const n = new RaftNode(0, [0, 1, 2, 3, 4], r.host,
    { ...defaultTimings, random: () => 0.5, preVote: false, snapshotChunkSize: 10, snapshotThreshold: 3 }, persisted);
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 4, voteGranted: true });
  n.onMessage(3, { type: 'RequestVoteReply', term: 4, voteGranted: true });
  for (const p of [1, 3]) n.onMessage(p, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0, prevLogIndex: 5 });
  assert.equal(n.view().commitIndex, 6);
  const old = snapshotText(BIG);
  const pieces = (to: NodeId) => (sentOf(r, 'InstallSnapshot', to) as InstallSnapshot[]).map((p) => [p.lastIncludedIndex, p.offset, p.config]);
  behind(n);
  pieceReply(n, 10);
  assert.notEqual(n.changeConfig([0, 1, 2]), null);
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 7, round: 0, prevLogIndex: 6 });
  assert.deepEqual([n.snapshotInfo()?.lastIncludedIndex, n.snapshotInfo()?.config], [7, [0, 1, 2]]);
  assert.equal(n.addServer(4), true);
  n.onMessage(4, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 0, round: 0, prevLogIndex: 7 });
  assert.deepEqual(pieces(4), [[7, 0, [0, 1, 2]]]);
  for (let offset = 20; offset < old.length; offset += 10) {
    r.sent.length = 0;
    pieceReply(n, offset);
    assert.deepEqual(pieces(2), [[4, offset, [0, 1, 2, 3]]], `the piece at ${offset}`);
  }
  r.sent.length = 0;
  pieceReply(n, old.length, 4); // installed: the newer snapshot, with its own configuration
  assert.deepEqual(pieces(2), [[7, 0, [0, 1, 2]]]);
});

test('a late reply about the snapshot a transfer left behind moves nothing', () => {
  // The transfer switched to the newer snapshot, with server 2 silent; an answer about the old
  // one's offset 10 must not be taken as progress through the newer one's text.
  const { n, r } = compactingLeader();
  behind(n);
  compact(n);
  silent(n);
  n.onTimer('heartbeat'); // switches: the newest from 0
  r.sent.length = 0;
  pieceReply(n, 10); // lastIncludedIndex 4: the snapshot this transfer no longer sends
  assert.deepEqual(to2(r), []);
  assert.equal(n['snapshotSent'].get(2)?.offset, 0);
  n.onTimer('heartbeat');
  assert.deepEqual(to2(r), [[7, 4, 0, snapshotText(NEWER).slice(0, 10)]]);
});

test('a snapshot whose text is a whole number of pieces is done on its last piece', () => {
  const data = { k: 'v'.repeat(12) };
  assert.equal(snapshotText(data).length, 20);
  const snapshot = { lastIncludedIndex: 5, lastIncludedTerm: 1, config: [0, 1, 2], data };
  const { n, r } = leader([0, 1, 2], { snapshotChunkSize: 10 }, { currentTerm: 1, votedFor: null, log: [], snapshot });
  n.onMessage(1, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 0, round: 0, prevLogIndex: 5 });
  n.onMessage(1, { type: 'InstallSnapshotReply', term: 2, lastIncludedIndex: 5, round: 0, offset: 10, matchIndex: 0 });
  const pieces = sentOf(r, 'InstallSnapshot', 1) as InstallSnapshot[];
  assert.deepEqual(pieces.map((p) => [p.offset, p.data.length, p.done]), [[0, 10, false], [10, 10, true]]);
});

// Twins of python/tests/test_node_paths.py, ported with their mutants (DECISIONS.md, "The node
// mutants, ported").

test('drainLogChanges reports the lowest changed index once', () => {
  const n = new RaftNode(0, [0], rig().host, { ...defaultTimings, random: () => 0.5, preVote: false }, empty);
  n.start();
  n.onTimer('election');
  assert.equal(n.drainLogChanges(), 1); // the election no-op
  assert.equal(n.drainLogChanges(), null); // nothing since
  n.propose('x');
  n.propose('y'); // a later index leaves the lowest where it was
  assert.equal(n.drainLogChanges(), 2);
  assert.equal(n.drainLogChanges(), null);
});

test('TimeoutNow from an old term, or to a leader, is ignored; in its own term a voter campaigns', () => {
  const { n, r } = follower([0, 1, 2]);
  n.onMessage(0, { type: 'TimeoutNow', term: 1, leaderId: 0 });
  assert.deepEqual([n.view().role, n.view().term], ['follower', 2]);
  assert.deepEqual(sentOf(r, 'RequestVote'), []);
  const { n: ldr, r: lr } = leader([0, 1, 2]);
  ldr.onMessage(1, { type: 'TimeoutNow', term: 2, leaderId: 1 });
  assert.deepEqual([ldr.view().role, ldr.view().term], ['leader', 2]);
  assert.deepEqual(lr.sent, []);
  n.onMessage(0, { type: 'TimeoutNow', term: 2, leaderId: 0 });
  assert.deepEqual([n.view().role, n.view().term], ['candidate', 3]);
  assert.deepEqual(r.sent.filter((s) => s.msg.type === 'RequestVote').map((s) => s.to).sort(), [0, 2]);
});

test('a refused follower read is dropped, and the others wait', () => {
  const { n, r } = follower([0, 1, 2], { followerReads: true });
  const ready: number[] = [];
  r.host.readReady = (token) => ready.push(token);
  assert.equal(n.read(5), true);
  assert.equal(n.read(6), true);
  assert.equal(n.read(7), true);
  const ids = (sentOf(r, 'ReadIndex') as { id: string }[]).map((m) => m.id);
  assert.equal(ids.length, 3);
  const waiting = () => n['followerReads'].map((f) => f.token);
  // A reply from an older term, or for an id it never asked, is ignored.
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: ids[0]!, index: null });
  n.onMessage(0, { type: 'ReadIndexReply', term: 2, id: 'nobody.1', index: 0 });
  assert.deepEqual(waiting(), [5, 6, 7]);
  // Refused: that read is gone, never served; the others still wait.
  n.onMessage(0, { type: 'ReadIndexReply', term: 2, id: ids[0]!, index: null });
  assert.deepEqual(waiting(), [6, 7]);
  assert.deepEqual(ready, []);
  // A second answer for the refused id finds nothing to change.
  n.onMessage(0, { type: 'ReadIndexReply', term: 2, id: ids[0]!, index: 0 });
  assert.deepEqual(waiting(), [6, 7]);
  // Granted at index 4 for the third request, which this follower has not reached: reads 6 and 7,
  // both asked for by then, wait there (an answer serves every read asked for up to its request).
  // Later answers, naming a lower index, are not taken: only a read not yet answered is matched.
  n.onMessage(0, { type: 'ReadIndexReply', term: 2, id: ids[2]!, index: 4 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 2, id: ids[2]!, index: 0 });
  n.onMessage(0, { type: 'ReadIndexReply', term: 2, id: ids[1]!, index: 0 });
  assert.deepEqual(ready, []);
  assert.deepEqual(n['followerReads'].map((f) => [f.token, f.index]), [[6, 4], [7, 4]]);
});

test('without pipelining a follower refuses a gap instead of holding it', () => {
  const { n, r } = follower([0, 1, 2], { pipeline: false });
  n.onMessage(0, {
    type: 'AppendEntries', term: 2, leaderId: 0, prevLogIndex: 3, prevLogTerm: 2,
    entries: [{ term: 2, command: 'd' }], leaderCommit: 0, round: 0,
  });
  assert.equal(n['early'].size, 0);
  const replies = r.sent.filter((s) => s.msg.type === 'AppendEntriesReply');
  assert.deepEqual(replies.map((s) => [s.to, (s.msg as AppendEntriesReply).success, (s.msg as AppendEntriesReply).matchIndex]), [[0, false, 0]]);
  // Filled in order, it drains nothing afterwards: there is nothing held.
  n.onMessage(0, {
    type: 'AppendEntries', term: 2, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0,
    entries: [{ term: 2, command: 'a' }], leaderCommit: 0, round: 0,
  });
  assert.equal(n.view().lastLogIndex, 1);
});

test('without pipelining a refusal backs off to the follower\'s last index, or one step', () => {
  const { n, r } = leader([0, 1, 2], { pipeline: false });
  for (const c of ['a', 'b', 'c', 'd']) n.propose(c);
  n['nextIndex'].set(1, 6); // as though entries up to 5 had been sent and were in doubt
  r.sent.length = 0;
  n.onMessage(1, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 2, round: 0, prevLogIndex: 5 });
  assert.equal(n['nextIndex'].get(1), 3); // its log ends at 2, so 3 is next
  assert.deepEqual((sentOf(r, 'AppendEntries', 1) as { prevLogIndex: number }[]).map((m) => m.prevLogIndex), [2]);
  n.onMessage(1, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 9, round: 0, prevLogIndex: 2 });
  assert.equal(n['nextIndex'].get(1), 2); // one step back from 3, as it claims more than it has
});

/** Server 1 of `ids`, a follower that has heard from leader 0 in term 2, with an empty log. */
function follower(ids: NodeId[], extra: Partial<RaftConfig> = {}): { n: RaftNode; r: Rig } {
  const r = rig();
  const n = new RaftNode(1, ids, r.host, { ...defaultTimings, random: () => 0.5, preVote: false, ...extra }, empty);
  n.start();
  n.onMessage(0, { type: 'AppendEntries', term: 2, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0, round: 0 });
  assert.deepEqual([n.view().role, n.view().term], ['follower', 2]);
  r.sent.length = 0;
  return { n, r };
}

test('TimeoutNow to a server that is not a voter is ignored', () => {
  const { n, r } = follower([0, 1, 2], { initialVoters: [0, 2] });
  n.onMessage(0, { type: 'TimeoutNow', term: 2, leaderId: 0 });
  assert.deepEqual([n.view().role, n.view().term], ['follower', 2]);
  assert.deepEqual(sentOf(r, 'RequestVote'), []);
});

test('changeConfig refusals, each made by one check alone', () => {
  // Each asks for a single change, so only the check named refuses it.
  const one = new RaftNode(0, [0], rig().host, { ...defaultTimings, random: () => 0.5, preVote: false }, empty);
  one.start();
  one.onTimer('election');
  assert.equal(one.view().role, 'leader');
  assert.equal(one.changeConfig([]), null); // no voters at all: its one server removed
  const { n } = leader([0, 1, 2]);
  assert.equal(n.changeConfig([0, 1, 2, 9]), null); // one added, but 9 is not in the cluster
  assert.equal(n.changeConfig([0, 1, 2]), null); // no change
  assert.equal(n.changeConfig([0]), null); // two at once
  assert.equal(n.transferLeadership(1), true);
  assert.equal(n.changeConfig([0, 1]), null); // during a transfer
  const { n: m } = leader([0, 1, 2]);
  assert.deepEqual(m.changeConfig([1, 0, 0]), { index: 2, term: 2 }); // order and repeats ignored
  assert.equal(m.changeConfig([0]), null); // the first is not committed yet
  assert.deepEqual(m.view().voters, [0, 1]);
});

test('without pipelining a leader waits for each answer, and backs off one step, never below match + 1', () => {
  const { n, r } = leader([0, 1, 2], { pipeline: false });
  for (const c of ['a', 'b', 'c']) n.propose(c);
  // nextIndex for 1 did not move past what was sent: each send starts from the same place.
  assert.deepEqual([...new Set((sentOf(r, 'AppendEntries', 1) as { prevLogIndex: number }[]).map((m) => m.prevLogIndex))], [1]);
  assert.equal(n['nextIndex'].get(1), 2);
  r.sent.length = 0;
  // Refused at prevLogIndex 1 by a follower that says its log ends at 4: back off to
  // min(next - 1, its last + 1) = 1, but match is 1, so match + 1 = 2 is the floor.
  n.onMessage(1, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 4, round: 0, prevLogIndex: 1 });
  assert.equal(n['nextIndex'].get(1), 2);
  assert.deepEqual((sentOf(r, 'AppendEntries', 1) as { prevLogIndex: number }[]).map((m) => m.prevLogIndex), [1]);
  // A heartbeat rewinds a stalled peer without the pipeline too, and sends from there.
  n['nextIndex'].set(2, 4);
  n['matchAtHeartbeat'].set(2, 0);
  r.sent.length = 0;
  n.onTimer('heartbeat');
  assert.equal(n['nextIndex'].get(2), 1);
  assert.deepEqual((sentOf(r, 'AppendEntries', 2) as { prevLogIndex: number }[]).map((m) => m.prevLogIndex), [0]);
});

test('at most maxEntriesPerMessage early AppendEntries are held', () => {
  const { n, r } = follower([0, 1, 2], { maxEntriesPerMessage: 2 });
  for (const prev of [3, 5, 7]) {
    n.onMessage(0, {
      type: 'AppendEntries', term: 2, leaderId: 0, prevLogIndex: prev, prevLogTerm: 2,
      entries: [{ term: 2, command: `x${prev}` }], leaderCommit: 0, round: 0,
    });
  }
  assert.deepEqual([...n['early'].keys()].sort((a, b) => a - b), [3, 5]); // the third found it full
  assert.deepEqual(sentOf(r, 'AppendEntriesReply'), []); // held, not refused
});

test('a refusal that would not move nextIndex back sends nothing', () => {
  const { n, r } = leader([0, 1, 2]);
  assert.deepEqual([n['matchIndex'].get(1), n['nextIndex'].get(1)], [1, 2]);
  // Refused at 2 by a follower claiming more: backed = max(match + 1, min(2, 6)) = 2 = next.
  const refusal: AppendEntriesReply = { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 5, round: 0, prevLogIndex: 2 };
  n.onMessage(1, refusal);
  assert.equal(n['nextIndex'].get(1), 2);
  assert.deepEqual(sentOf(r, 'AppendEntries'), []);
  // With entries in flight past it, the same refusal backs nextIndex off to 2 and resends.
  for (const c of ['a', 'b', 'c']) n.propose(c);
  assert.equal(n['nextIndex'].get(1), 5);
  r.sent.length = 0;
  n.onMessage(1, refusal);
  assert.deepEqual((sentOf(r, 'AppendEntries', 1) as { prevLogIndex: number }[]).map((m) => m.prevLogIndex), [1]);
});

test('a refusal that completes a read\'s round serves the read at once, on every refusal path', () => {
  // A refusal in the leader's term still says the follower accepts it as leader, so it can be the
  // answer that completes a read's quorum. Each path a refusal takes must then serve the read.
  const reading = (extra: Partial<RaftConfig>) => {
    const { n, r } = leader([0, 1, 2], extra);
    const ready: number[] = [];
    r.host.readReady = (token) => ready.push(token);
    assert.equal(n.read(7), true);
    const round = (sentOf(r, 'AppendEntries', 1) as { round: number }[]).at(-1)!.round;
    return { n, r, ready, round };
  };
  const refusal = (prevLogIndex: number, matchIndex: number, round: number): AppendEntriesReply =>
    ({ type: 'AppendEntriesReply', term: 2, success: false, matchIndex, round, prevLogIndex });

  // Pipelined, stale: a refusal of the send at 1, which server 1 has matched (it acked the no-op).
  // Reachable only out of order: server 1 began with a different entry at 1, the read's round
  // reached it before the earlier send that repaired its log, and the two answers crossed back.
  const a = reading({});
  a.n.onMessage(1, refusal(1, 1, a.round));
  assert.deepEqual(a.ready, [7], 'stale refusal');

  // Pipelined, past the last resend: server 2 has an empty log. It refuses the send at 1, which
  // brings a resend from 0, and then the read's round at 2, which adds nothing.
  const p = leader([0, 1, 2]);
  const ready: number[] = [];
  p.r.host.readReady = (token) => ready.push(token);
  p.n.propose('x');
  assert.equal(p.n.read(7), true);
  const round = (sentOf(p.r, 'AppendEntries', 2) as { round: number }[]).at(-1)!.round;
  p.n.onMessage(2, refusal(1, 0, 0));
  const sends = sentOf(p.r, 'AppendEntries', 2).length;
  assert.deepEqual(ready, []);
  p.n.onMessage(2, refusal(2, 0, round));
  assert.deepEqual([ready, sentOf(p.r, 'AppendEntries', 2).length], [[7], sends], 'refusal past the last resend');

  // Without pipelining, every refusal backs off and resends. Server 2 has an empty log and has
  // never answered, so it does refuse the round's send at 1, naming its last index, 0.
  const c = reading({ pipeline: false });
  c.n.onMessage(2, refusal(1, 0, c.round));
  assert.deepEqual(c.ready, [7], 'unpipelined refusal');
});

test('a refusal that moves nothing still serves the read it completes, with real followers', () => {
  // Every refusal here comes from a follower's own code. Server 1 conflicts with the leader from
  // index 4; at most two entries go per message. The read's round send is on its way when two
  // heartbeats without progress rewind nextIndex to the start, below that send. So when the send is
  // refused, backing off would not move nextIndex and nothing is resent. The refusal must still
  // serve the read.
  const queue: { from: NodeId; to: NodeId; msg: Message }[] = [];
  const ready: number[] = [];
  const host = (id: NodeId): Host => ({
    ...rig().host,
    send: (to, msg) => queue.push({ from: id, to, msg }),
    readReady: (t) => ready.push(t),
    readRefused: () => {},
    applyPause: () => false,
  });
  const e = (term: number) => ({ term, command: null });
  const log = (n: number, term: number) => [e(1), e(1), e(1), ...Array.from({ length: n }, () => e(term))];
  const cfg = { ...defaultTimings, random: () => 0.5, preVote: false, maxEntriesPerMessage: 2 };
  const ps = (l: { term: number; command: null }[]): PersistentState => ({ currentTerm: 3, votedFor: null, log: l, snapshot: null });
  const leaderLog = log(7, 3); // 1..10, terms 1 then 3
  const ns = [new RaftNode(0, [0, 1, 2], host(0), cfg, ps(leaderLog)), new RaftNode(1, [0, 1, 2], host(1), cfg, ps(log(9, 2))), new RaftNode(2, [0, 1, 2], host(2), cfg, ps(leaderLog))];
  for (const x of ns) x.start();
  const take = (pred: (q: (typeof queue)[number]) => boolean) => {
    const i = queue.findIndex(pred);
    assert.notEqual(i, -1, 'a message to deliver');
    return queue.splice(i, 1)[0]!;
  };
  const deliver = (q: (typeof queue)[number]) => ns[q.to]!.onMessage(q.from, q.msg);
  const n = ns[0]!;
  n.onTimer('election');
  deliver(take((q) => q.to === 1 && q.msg.type === 'RequestVote'));
  deliver(take((q) => q.from === 1));
  assert.equal(n.view().role, 'leader');
  queue.splice(0, queue.length, ...queue.filter((q) => q.msg.type !== 'RequestVote'));
  while (queue.some((q) => q.to === 2 || q.from === 2)) deliver(take((q) => q.to === 2 || q.from === 2));
  assert.equal(n.view().commitIndex, 11); // server 2 has committed the new term's no-op
  deliver(take((q) => q.to === 1)); // the send at 10: refused
  deliver(take((q) => q.from === 1)); // backed off to 10, and A (prevLogIndex 9) sent
  assert.equal(n.read(7), true); // the read's round: B, prevLogIndex 11
  const round = (queue.filter((q) => q.to === 1).at(-1)!.msg as { round: number }).round;
  queue.splice(0, queue.length, ...queue.filter((q) => q.to !== 2)); // server 2 stays silent for it
  assert.deepEqual(queue.filter((q) => q.to === 1).map((q) => (q.msg as { prevLogIndex: number }).prevLogIndex), [9, 11]);
  deliver(take((q) => q.to === 1)); // A
  deliver(take((q) => q.from === 1)); // A refused: back to 9, a batch at 8 resent, nextIndex 11
  n.onTimer('heartbeat');
  n.onTimer('heartbeat'); // no progress since the last: nextIndex 1, and two entries sent from 0
  assert.equal((queue.filter((q) => q.to === 1).at(-1)!.msg as { prevLogIndex: number }).prevLogIndex, 0);
  assert.deepEqual(ready, []);
  deliver(take((q) => q.to === 1 && (q.msg as { round: number }).round === round)); // B
  const refusal = queue.find((q) => q.from === 1)!.msg as AppendEntriesReply;
  assert.deepEqual([refusal.success, refusal.prevLogIndex, refusal.matchIndex, refusal.round], [false, 11, 12, round]);
  const sends = queue.filter((q) => q.from === 0).length;
  deliver(take((q) => q.from === 1)); // B refused: backed = max(1, min(11, 13)) = 11, nextIndex 3
  assert.equal(queue.filter((q) => q.from === 0).length, sends, 'nothing resent');
  assert.deepEqual(ready, [7]);
});

test('answers for a round never sent grant no lease; the round that was sent does', () => {
  const { n } = leader([0, 1, 2], { leaseReads: true });
  n.onTimer('heartbeat'); // round 1, sent at time 0
  n.onMessage(1, { ...ack(1, 6), promise: 150 }); // both peers claim round 6, which this leader never started
  n.onMessage(2, { ...ack(1, 6), promise: 150 });
  assert.equal(n.holdsLease(), false);
  // The guard this pins has no public effect: without it the expiry is NaN, and now < NaN is false
  // too. The private read keeps the expiry a number, so a later use of it cannot get NaN.
  assert.equal(n['leaseExpiry'](), -Infinity);
  const { n: m, r } = leader([0, 1, 2], { leaseReads: true });
  m.onTimer('heartbeat');
  m.onMessage(1, { ...ack(1, 1), promise: 150 });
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
