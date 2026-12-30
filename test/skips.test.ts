// A leader's snapshot sent to a server that holds the entries and is slow to apply them (DECISIONS.md, "A server that is far behind takes a snapshot").
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type RaftConfig } from '../src/node.ts';
import type { Host, InstallSnapshot, InstallSnapshotReply, LogEntry, Message, NodeId, Snapshot } from '../src/types.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { SimDisk } from '../sim/disk.ts';

interface Rig {
  host: Host;
  room: number;
  applied: number[];
  restored: Snapshot[];
  sent: { to: NodeId; msg: Message }[];
  disk: SimDisk;
}

function rig(room = 1e9): Rig {
  const r: Rig = { room, applied: [], restored: [], sent: [], disk: new SimDisk(), host: undefined as unknown as Host };
  r.host = {
    now: () => 0,
    send: (to, msg) => void r.sent.push({ to, msg }),
    setTimer: () => {},
    persist: (s) => r.disk.write(s),
    sync: () => r.disk.sync(),
    apply: (index) => void r.applied.push(index),
    applyPause: () => r.room-- <= 0,
    snapshot: () => 'the state, ten and more',
    restore: (s) => void r.restored.push(s),
    readReady: () => {},
    readRefused: () => {},
  };
  return r;
}

const cfg = (extra: Partial<RaftConfig> = {}): RaftConfig => ({
  ...defaultTimings, random: () => 0.5, preVote: false, noopOnElection: false, applyPauses: true, snapshotThreshold: 0, snapshotChunkSize: 10, ...extra,
});
const entries = (n: number): LogEntry[] => Array.from({ length: n }, (_, i) => ({ term: 1, command: `e${i + 1}` }));

/** Node 1, following leader 0 in term 1: it holds 8 entries, knows 6 to be committed, and has applied 2. */
function slow(r: Rig, extra: Partial<RaftConfig> = {}): RaftNode {
  r.room = 2;
  const n = new RaftNode(1, [0, 1, 2], r.host, cfg(extra));
  n.start();
  n.onMessage(0, { type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries: entries(8), leaderCommit: 6, round: 1 });
  assert.deepEqual([n.view().commitIndex, n.view().lastApplied], [6, 2]);
  r.sent.length = 0;
  return n;
}

const whole = (index: number, skip: boolean): InstallSnapshot => ({
  type: 'InstallSnapshot', term: 1, leaderId: 0, lastIncludedIndex: index, lastIncludedTerm: 1, config: [0, 1, 2], offset: 0, data: '"s"', done: true, round: 1,
  ...(skip ? { skip: true } : {}),
});

const state = (n: RaftNode): unknown[] => [n.view().snapshotIndex, n.view().lastApplied, n.view().commitIndex, n.logEntries().map((e) => e.command)];

test('a snapshot that is offered takes a server past what it has not applied, and nothing else changes', () => {
  const r = rig();
  const n = slow(r);
  n.onMessage(0, whole(4, true));
  assert.deepEqual(state(n), [4, 4, 6, ['e5', 'e6', 'e7', 'e8']]);
  assert.deepEqual(r.restored.map((s) => s.lastIncludedIndex), [4]);
  const m = r.sent.at(-1)?.msg as InstallSnapshotReply;
  assert.deepEqual([m.type, m.matchIndex, m.lastIncludedIndex], ['InstallSnapshotReply', 4, 4]);
  r.room = 9;
  n.applyMore();
  assert.deepEqual(r.applied, [1, 2, 5, 6], 'it goes on after it, up to what is committed');
  // What it wrote is what it holds: a restart has every entry that it said it had.
  const back = new RaftNode(1, [0, 1, 2], rig().host, cfg(), r.disk.read());
  assert.deepEqual([back.view().snapshotIndex, back.view().lastLogIndex], [4, 8]);
});

test('one that is not offered does not, nor one of what it has applied', () => {
  for (const [index, skip] of [[4, false], [6, false], [2, true], [1, true]] as const) {
    const r = rig();
    const n = slow(r);
    const before = state(n);
    n.onMessage(0, whole(index, skip));
    assert.deepEqual(state(n), before, `${index} ${skip}`);
    assert.equal(r.restored.length, 0);
    const m = r.sent.at(-1)?.msg as InstallSnapshotReply;
    assert.deepEqual([m.matchIndex, m.offset], [index, 0], 'and says that it has it');
  }
});

test('one that is offered reaches past what is committed, and past the log, as any other', () => {
  for (const [index, log] of [[7, ['e8']], [9, []]] as const) {
    const n = slow(rig());
    n.onMessage(0, whole(index, true));
    assert.deepEqual(state(n), [index, index, index, log]);
  }
});

/** Node 0 leading {0,1,2} in term 1, with 8 entries that both others hold, and a snapshot of 8 in three pieces. */
function leader(extra: Partial<RaftConfig> = {}): { n: RaftNode; r: Rig } {
  const r = rig();
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg(extra));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  for (let i = 1; i <= 8; i++) n.propose(`e${i}`);
  for (const p of [1, 2]) taken(n, p, 8);
  n.takeSnapshot();
  assert.equal(n.view().snapshotIndex, 8);
  r.sent.length = 0;
  return { n, r };
}

const taken = (n: RaftNode, from: NodeId, matchIndex: number): void =>
  n.onMessage(from, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex, round: 0, prevLogIndex: matchIndex });
const says = (n: RaftNode, offset: number, matchIndex = 0, lastIncludedIndex = 8): void =>
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 1, matchIndex, lastIncludedIndex, offset, round: 0 });
const pieces = (r: Rig): unknown[] =>
  r.sent.splice(0).filter((s) => s.msg.type === 'InstallSnapshot').map((s) => [s.to, (s.msg as InstallSnapshot).offset, (s.msg as InstallSnapshot).skip]);

test('offerSnapshot: piece after piece, to a server that has every entry', () => {
  const { n, r } = leader();
  assert.equal(n.offerSnapshot(2), 8);
  assert.deepEqual(pieces(r), [[2, 0, true]]);
  taken(n, 2, 8); // what it holds says nothing of the snapshot
  says(n, 0, 8, 0); // nor does an answer sent early, that names none
  assert.deepEqual(pieces(r), []);
  says(n, 10);
  assert.deepEqual(pieces(r), [[2, 10, true]]);
  says(n, 10);
  assert.deepEqual(pieces(r), [], 'an answer that moves nothing sends nothing');
  assert.equal(n.offerSnapshot(2), 8);
  assert.deepEqual(pieces(r), [[2, 10, true]], 'asked again, it sends what is missing');
  n.propose('e9');
  n.takeSnapshot();
  says(n, 20);
  assert.deepEqual(pieces(r), [[2, 20, true]], 'and stays with the one that it began');
  says(n, 25, 8);
  assert.deepEqual(pieces(r), [], 'it is in');
  assert.equal(n.view().snapshotIndex, 8, 'e9 is not committed');
  taken(n, 1, 9);
  n.takeSnapshot();
  assert.equal(n.offerSnapshot(2), 9);
  assert.deepEqual(r.sent.map((s) => s.msg.type === 'InstallSnapshot' && [s.msg.lastIncludedIndex, s.msg.offset]).filter(Boolean), [[9, 0]], 'the next is the newest');
});

test('offerSnapshot: one that the server has no use for ends', () => {
  const { n, r } = leader();
  n.offerSnapshot(2);
  says(n, 0, 8); // it has applied all that
  pieces(r);
  assert.equal(n.offerSnapshot(2), 8);
  assert.deepEqual(pieces(r), [[2, 0, true]]);
  says(n, 10);
  says(n, 0); // it started again, and holds none of it
  pieces(r);
  assert.equal(n.offerSnapshot(2), 8);
  assert.deepEqual(pieces(r), [[2, 0, true]]);
});

test('offerSnapshot: refused where there is nothing to offer, or nobody to offer it to', () => {
  const { n, r } = leader({ trailingEntries: 8 }); // with all that there ever was kept, nobody lacks anything
  assert.equal(n.offerSnapshot(0), 0, 'itself');
  assert.equal(n.offerSnapshot(7), 0, 'a stranger');
  const f = slow(rig(), { trailingEntries: 8 });
  assert.equal(f.takeSnapshot(), 2);
  assert.equal(f.offerSnapshot(2), 0, 'a follower');
  const none = new RaftNode(0, [0], rig().host, cfg());
  none.start();
  none.onTimer('election');
  assert.equal(none.offerSnapshot(0), 0);
  const fresh = new RaftNode(0, [0, 1, 2], rig().host, cfg());
  fresh.start();
  fresh.onTimer('election');
  fresh.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  assert.deepEqual([fresh.view().role, fresh.offerSnapshot(1)], ['leader', 0], 'no snapshot');
  assert.deepEqual(pieces(r), []);
  n.setCluster([0, 1, 2, 3]);
  assert.equal(n.addServer(3), true);
  pieces(r);
  assert.equal(n.offerSnapshot(3), 0, 'one that is being caught up is sent what it lacks');
  assert.deepEqual(pieces(r), []);
});

test('offerSnapshot: a server that lacks the entries is sent the snapshot anyway, and one begun so is gone on with', () => {
  const r = rig();
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg({ trailingEntries: 3 }));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  for (let i = 1; i <= 8; i++) n.propose(`e${i}`);
  taken(n, 1, 8);
  n.takeSnapshot(); // keeps 6 to 8
  r.sent.length = 0;
  n.onMessage(2, { type: 'AppendEntriesReply', term: 1, success: false, matchIndex: 2, round: 0, prevLogIndex: 8 });
  assert.deepEqual(pieces(r), [[2, 0, undefined]]);
  assert.equal(n.offerSnapshot(2), 0);
  taken(n, 2, 6); // entries that were under way
  says(n, 10);
  assert.deepEqual(pieces(r), [], 'it is sent entries again');
  assert.equal(n.offerSnapshot(2), 8);
  assert.deepEqual(pieces(r), [[2, 10, true]]);
  says(n, 20);
  assert.deepEqual(pieces(r), [[2, 20, true]]);
});

/** Server 2 lacks what follows matchIndex. */
const lacks = (n: RaftNode, matchIndex: number, prevLogIndex: number): void =>
  n.onMessage(2, { type: 'AppendEntriesReply', term: 1, success: false, matchIndex, round: 0, prevLogIndex });

test('offerSnapshot: one that comes to be needed goes on unmarked, as a version that knows no other takes it', () => {
  const { n, r } = leader();
  n.offerSnapshot(2);
  says(n, 10);
  for (const e of ['e9', 'e10']) n.propose(e); // it is down, and put back on that version
  taken(n, 1, 10);
  n.takeSnapshot();
  pieces(r);
  lacks(n, 8, 10);
  assert.deepEqual(pieces(r), [[2, 10, undefined]]);
  assert.equal(n.offerSnapshot(2), 0);
  says(n, 20);
  assert.deepEqual(pieces(r), [[2, 0, undefined]], 'the newest from there on: it holds all of the other');
  n.withdrawOffer(2);
  says(n, 10, 0, 10);
  assert.deepEqual(pieces(r), [[2, 10, undefined]], 'one that it needs is not withdrawn');
  const edge = leader();
  edge.n.propose('e9');
  taken(edge.n, 1, 9);
  edge.n.takeSnapshot();
  lacks(edge.n, 8, 9); // the very last that the snapshot covers
  pieces(edge.r);
  assert.equal(edge.n.offerSnapshot(2), 0);
});

test('offerSnapshot: a server that comes to lack entries meanwhile is sent each piece once', () => {
  const { n, r } = leader({ pipeline: false });
  n.offerSnapshot(2);
  n.propose('e9');
  n.propose('e10');
  taken(n, 1, 10);
  assert.equal(n.takeSnapshot(), 10); // past what server 2 has answered for
  pieces(r);
  says(n, 10);
  assert.deepEqual(pieces(r), [[2, 10, undefined]]);
});

test('withdrawOffer: no more is sent of it, and the next begins with the newest', () => {
  const { n, r } = leader();
  n.withdrawOffer(2); // none
  n.offerSnapshot(1);
  n.offerSnapshot(2);
  n.withdrawOffer(2);
  pieces(r);
  says(n, 10);
  assert.deepEqual(pieces(r), []);
  n.propose('e9');
  taken(n, 1, 9);
  n.takeSnapshot();
  assert.deepEqual([n.offerSnapshot(2), n.offerSnapshot(1)], [9, 8]);
  assert.deepEqual(pieces(r), [[2, 0, true], [1, 0, true]]);
});

test('a slow server that is offered snapshots: invariants hold, and it skips much', () => {
  let skipped = 0;
  for (let seed = 1; seed <= 60; seed++) {
    const r = soak(seed, profiles.skips);
    assert.deepEqual([r.violation, r.settled], [null, true], `seed ${seed}`);
    skipped += r.snapshotsSkippedTo;
  }
  assert.ok(skipped > 60, `skipped ${skipped} times`);
  assert.equal(soak(1, profiles.kept).snapshotsSkippedTo, 0);
});
