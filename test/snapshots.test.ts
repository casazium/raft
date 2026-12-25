// Phase 4: log compaction and InstallSnapshot (section 7, figure 13).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KvStore, type KvCommand } from '../src/kv.ts';
import { CATCH_UP_PATIENCE, RaftNode, defaultTimings, type PlantedBugs } from '../src/node.ts';
import type { Host, InstallSnapshot, LogEntry, Message, NodeId, PersistentState, Snapshot } from '../src/types.ts';
import { snapshotText } from '../src/types.ts';
import { SimDisk } from '../sim/disk.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { Simulator } from '../sim/simulator.ts';

const quiet = {
  // These tests pin log indices, so leave out the empty entry a new leader appends.
  noopOnElection: false,
  nemesis: false,
  workload: false,
  network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
} as const;

let counter = 0;
const write = (i: number): KvCommand => ({ id: `s${++counter}`, op: 'append', key: `k${i % 3}`, value: `${i},` });

function electLeader(sim: Simulator): NodeId {
  for (let t = 0; t < 2_000; t += 5) {
    sim.runFor(5);
    const l = sim.stableLeader();
    if (l !== null) return l;
  }
  assert.fail(`no leader (seed ${sim.seed})`);
}

// --- The phase gate, in a scripted scenario --------------------------------------

for (const seed of [1, 2, 3, 4, 5]) {
  test(`a node that was down while the leader compacted catches up from a snapshot (seed ${seed})`, () => {
    const sim = new Simulator({ seed, ...quiet, timings: { snapshotThreshold: 10 } });
    const leader = electLeader(sim);
    const lagging = (leader + 1) % sim.ids.length;
    sim.crash(lagging, 'process');
    const ids: string[] = [];
    for (let i = 0; i < 100; i++) {
      const cmd = write(i);
      ids.push(cmd.id);
      assert.ok(sim.propose(leader, cmd));
      sim.runFor(2);
    }
    sim.runFor(500);
    const lv = sim.views()[leader];
    assert.ok(lv && lv.snapshotIndex > (sim.views()[lagging]?.lastLogIndex ?? 0), 'leader compacted past the lagging log');

    sim.restart(lagging);
    sim.runFor(1_000);
    assert.ok(sim.snapshotsInstalled >= 1, 'caught up through InstallSnapshot');
    const v = sim.views()[lagging];
    assert.equal(v?.lastApplied, lv?.lastLogIndex);
    assert.ok((sim.nodes[lagging]?.logEntries().length ?? Infinity) < 100, 'its log is compacted too');
    const kv = sim.kv[lagging] as KvStore;
    assert.equal(kv.fingerprint(), (sim.kv[leader] as KvStore).fingerprint());
    for (const id of ids) assert.ok(kv.appliedIds.has(id), `${id} reached the lagging node`);
  });
}

test('logs stay bounded: every node compacts once the threshold is reached', () => {
  const sim = new Simulator({ seed: 9, ...quiet, timings: { snapshotThreshold: 8 } });
  const leader = electLeader(sim);
  for (let i = 0; i < 200; i++) {
    sim.propose(leader, write(i));
    sim.runFor(1);
  }
  sim.runFor(500);
  for (const id of sim.ids) {
    const v = sim.views()[id];
    assert.equal(v?.lastApplied, 200, `node ${id}`);
    assert.ok((sim.nodes[id]?.logEntries().length ?? Infinity) < 8, `node ${id} log is short`);
  }
});

test('a restarted node reloads its snapshot into the state machine', () => {
  const sim = new Simulator({ seed: 4, ...quiet, timings: { snapshotThreshold: 5 } });
  const leader = electLeader(sim);
  for (let i = 0; i < 23; i++) sim.propose(leader, write(i));
  sim.runFor(300);
  const id = (leader + 2) % sim.ids.length;
  const before = (sim.kv[id] as KvStore).fingerprint();
  sim.crash(id, 'process');
  sim.restart(id);
  const v = sim.views()[id];
  assert.ok(v && v.snapshotIndex >= 20, 'snapshot survived the restart');
  assert.equal(v.commitIndex, v.snapshotIndex, 'commitIndex starts at the snapshot');
  sim.runFor(300);
  assert.equal((sim.kv[id] as KvStore).fingerprint(), before);
});

// --- Figure 13 receiver rules, one node at a time ----------------------------------

interface Recorder {
  host: Host;
  calls: string[];
  disk: SimDisk;
  restored: Snapshot[];
  sent: Message[];
}

function recorder(): Recorder {
  const r: Recorder = { calls: [], disk: new SimDisk(), restored: [], sent: [], host: undefined as unknown as Host };
  r.host = {
    now: () => 0,
    send: (to: NodeId, msg: Message) => {
      r.calls.push(`send ${msg.type}`);
      r.sent.push(msg);
    },
    setTimer: () => {},
    readReady: () => {},
    readRefused: () => {},
    applyPause: () => false,
    persist: (s) => {
      r.calls.push('persist');
      r.disk.write(s);
    },
    sync: () => {
      r.calls.push('sync');
      r.disk.sync();
    },
    apply: () => r.calls.push('apply'),
    snapshot: () => 'state',
    restore: (s) => {
      r.calls.push('restore');
      r.restored.push(s);
    },
  };
  return r;
}

const entry = (term: number, command: string): LogEntry => ({ term, command });

/** A follower in term 3 with log [1,1,2,3,3] (indices 1..5), commitIndex 0 from a fresh start. */
function follower(r: Recorder, bugs?: PlantedBugs, log = [1, 1, 2, 3, 3]): RaftNode {
  const persisted: PersistentState = {
    currentTerm: 3,
    votedFor: null,
    log: log.map((t, i) => entry(t, `e${i + 1}`)),
    snapshot: null,
  };
  r.disk = new SimDisk(persisted);
  return new RaftNode(1, [0, 1, 2], r.host, { ...defaultTimings, random: () => 0.5, preVote: false, ...(bugs ? { plantedBugs: bugs } : {}) }, persisted);
}

/** A whole snapshot in one piece. */
const install = (index: number, term: number, msgTerm = 3): InstallSnapshot => ({
  type: 'InstallSnapshot',
  round: 0,
  term: msgTerm,
  leaderId: 0,
  lastIncludedIndex: index,
  lastIncludedTerm: term,
  config: [0, 1, 2],
  offset: 0,
  data: snapshotText(`snap@${index}`),
  done: true,
});

test('rule 6: a log holding the snapshot’s last entry keeps the entries after it', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, install(3, 2));
  assert.deepEqual(n.logEntries().map((e) => e.command), ['e4', 'e5']);
  const v = n.view();
  assert.equal(v.snapshotIndex, 3);
  assert.equal(v.lastLogIndex, 5);
  assert.equal(v.commitIndex, 3);
  assert.equal(v.lastApplied, 3);
  assert.equal(r.restored.length, 1);
});

test('rule 7: a log that disagrees at the snapshot’s last entry is discarded', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, install(4, 2)); // index 4 holds term 3 here, the snapshot says term 2
  assert.equal(n.logEntries().length, 0);
  assert.equal(n.view().lastLogIndex, 4);
});

test('a snapshot no newer than commitIndex changes nothing, and still reports the match', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, {
    type: 'AppendEntries',
    term: 3,
    leaderId: 0,
    prevLogIndex: 5,
    prevLogTerm: 3,
    entries: [],
    leaderCommit: 5, round: 0,
  });
  r.restored.length = 0;
  n.onMessage(0, install(3, 2));
  assert.equal(r.restored.length, 0);
  assert.equal(n.view().snapshotIndex, 0);
  assert.equal(n.logEntries().length, 5);
  assert.deepEqual(r.sent.at(-1), { type: 'InstallSnapshotReply', term: 3, matchIndex: 3, lastIncludedIndex: 3, offset: 0, round: 0 });
});

test('a snapshot from a stale term is refused', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, install(4, 3, 2));
  assert.equal(n.view().snapshotIndex, 0);
  assert.deepEqual(r.sent.at(-1), { type: 'InstallSnapshotReply', term: 3, matchIndex: 0, lastIncludedIndex: 4, offset: 0, round: 0 });
});

test('an installed snapshot is durable before the reply leaves the node', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, install(5, 3));
  const reply = r.calls.lastIndexOf('send InstallSnapshotReply');
  assert.ok(reply > r.calls.lastIndexOf('persist') && reply > r.calls.lastIndexOf('sync'));
  assert.equal(r.disk.read()?.snapshot?.lastIncludedIndex, 5);
});

test('AppendEntries reaching back into the snapshot is trimmed, not refused', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, install(4, 3)); // rule 6 keeps e5
  // The leader still thinks this node needs indices 3..6.
  n.onMessage(0, {
    type: 'AppendEntries',
    term: 3,
    leaderId: 0,
    prevLogIndex: 2,
    prevLogTerm: 1,
    entries: [entry(2, 'e3'), entry(3, 'e4'), entry(3, 'e5'), entry(3, 'e6')],
    leaderCommit: 6, round: 0,
  });
  assert.deepEqual(n.logEntries().map((e) => e.command), ['e5', 'e6']);
  assert.equal(n.view().lastLogIndex, 6);
  assert.deepEqual(r.sent.at(-1), { type: 'AppendEntriesReply', term: 3, success: true, matchIndex: 6, round: 0, prevLogIndex: 2 });
});

test('a leader sends the snapshot when a follower needs entries it has compacted', () => {
  const r = recorder();
  // Node 0 with a snapshot through 4, becoming leader of a three-node cluster.
  const stored: PersistentState = {
    currentTerm: 3,
    votedFor: null,
    log: [entry(3, 'e5')],
    snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 3, config: [0, 1, 2], data: 'snap@4' },
  };
  r.disk = new SimDisk(stored);
  const n = new RaftNode(0, [0, 1, 2], r.host, { ...defaultTimings, random: () => 0.5, preVote: false }, stored);
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 4, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  // Node 1 reports a log of length 2: the leader no longer has indices 3 and 4.
  r.sent.length = 0;
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 2, round: 0 });
  const sent = r.sent.at(-1);
  assert.equal(sent?.type, 'InstallSnapshot');
  assert.equal((sent as InstallSnapshot).lastIncludedIndex, 4);
  // Its reply moves nextIndex past the snapshot, so ordinary replication resumes.
  n.onMessage(1, { type: 'InstallSnapshotReply', term: 4, matchIndex: 4, lastIncludedIndex: 4, offset: 8, round: 0 });
  const next = r.sent.at(-1);
  assert.equal(next?.type, 'AppendEntries');
  assert.equal(next?.type === 'AppendEntries' && next.prevLogIndex, 4);
});

// --- Figure 13: snapshots in pieces ---------------------------------------------------------

/** A snapshot's data cut into InstallSnapshot pieces of `size` characters, from the leader of `term`. */
function pieces(index: number, lastTerm: number, data: unknown, size: number, term = 3): InstallSnapshot[] {
  const text = snapshotText(data);
  const out: InstallSnapshot[] = [];
  for (let offset = 0; offset === 0 || offset < text.length; offset += size) {
    out.push({
      type: 'InstallSnapshot', term, leaderId: 0, round: 0, lastIncludedIndex: index, lastIncludedTerm: lastTerm,
      config: [0, 1, 2], offset, data: text.slice(offset, offset + size), done: offset + size >= text.length,
    });
  }
  return out;
}

const big = { kv: [['a', 'ünï😀'], ['b', 'x'.repeat(30)]], n: [1, 2.5, -3] };

function lastReply(r: Recorder) {
  const m = r.sent.at(-1);
  assert.equal(m?.type, 'InstallSnapshotReply');
  return m as Extract<Message, { type: 'InstallSnapshotReply' }>;
}

test('snapshotText is ASCII JSON, non-ASCII and DEL escaped per UTF-16 unit, as Python writes it', () => {
  const text = snapshotText({ s: 'é😀\u007f\ud800', n: [1, 0.5, 1e21], t: '"\\\n' });
  // The same string is asserted in python/tests/test_snapshot_pieces.py.
  assert.equal(text, '{"s":"\\u00e9\\ud83d\\ude00\\u007f\\ud800","n":[1,0.5,1e+21],"t":"\\"\\\\\\n"}');
  assert.match(text, /^[\x20-\x7e]*$/);
  assert.deepEqual(JSON.parse(text), { s: 'é😀\u007f\ud800', n: [1, 0.5, 1e21], t: '"\\\n' });
  assert.throws(() => snapshotText(undefined), TypeError);
});

test('a snapshot in pieces installs when the last arrives; each reply says where the next starts', () => {
  const r = recorder();
  const n = follower(r);
  const ps = pieces(4, 3, big, 7);
  assert.ok(ps.length > 5);
  let held = 0;
  for (const p of ps.slice(0, -1)) {
    n.onMessage(0, p);
    held += p.data.length;
    assert.deepEqual(lastReply(r), { type: 'InstallSnapshotReply', term: 3, matchIndex: 0, lastIncludedIndex: 4, offset: held, round: 0 });
  }
  assert.equal(r.restored.length, 0);
  assert.equal(n.view().commitIndex, 0);
  n.onMessage(0, ps.at(-1) as InstallSnapshot);
  assert.equal(r.restored.length, 1);
  assert.deepEqual(r.restored[0], { lastIncludedIndex: 4, lastIncludedTerm: 3, config: [0, 1, 2], data: big });
  assert.equal(n.view().snapshotIndex, 4);
  assert.deepEqual(lastReply(r), { type: 'InstallSnapshotReply', term: 3, matchIndex: 4, lastIncludedIndex: 4, offset: snapshotText(big).length, round: 0 });
});

test('a piece after a gap, or a repeat, changes nothing; the reply asks from what is held', () => {
  const r = recorder();
  const n = follower(r);
  const ps = pieces(4, 3, big, 7);
  n.onMessage(0, ps[0] as InstallSnapshot);
  n.onMessage(0, ps[2] as InstallSnapshot); // ps[1] lost
  assert.equal(lastReply(r).offset, 7);
  n.onMessage(0, ps[1] as InstallSnapshot);
  n.onMessage(0, ps[0] as InstallSnapshot); // a repeat of the first: not a restart
  n.onMessage(0, ps[1] as InstallSnapshot);
  assert.equal(lastReply(r).offset, 14);
  for (const p of ps.slice(2)) n.onMessage(0, p);
  assert.deepEqual(r.restored.map((s) => s.data), [big]);
});

test('pieces from another leader term do not continue the old ones', () => {
  const r = recorder();
  const n = follower(r);
  const old = pieces(4, 3, big, 7, 3);
  const fresh = pieces(4, 3, big, 7, 4);
  n.onMessage(0, old[0] as InstallSnapshot);
  n.onMessage(0, old[1] as InstallSnapshot);
  n.onMessage(0, fresh[2] as InstallSnapshot); // the new leader's offset matches, its term does not
  assert.equal(lastReply(r).offset, 0);
  for (const p of fresh) n.onMessage(0, p);
  assert.deepEqual(r.restored.map((s) => s.data), [big]);
});

test('text that does not parse is dropped and the transfer starts over; so does a restart', () => {
  const r = recorder();
  const n = follower(r);
  const ps = pieces(4, 3, big, 7);
  const last = ps.at(-1) as InstallSnapshot;
  for (const p of ps.slice(0, -1)) n.onMessage(0, p);
  n.onMessage(0, { ...last, data: last.data.slice(1) + '{' });
  assert.equal(r.restored.length, 0);
  assert.equal(lastReply(r).offset, 0);
  n.onMessage(0, ps[1] as InstallSnapshot); // nothing held now
  assert.equal(lastReply(r).offset, 0);
  // A restarted follower holds nothing either.
  const r2 = recorder();
  const n2 = follower(r2);
  n2.onMessage(0, ps[3] as InstallSnapshot);
  assert.equal(lastReply(r2).offset, 0);
  assert.equal(r2.restored.length, 0);
});

test('a leader sends one piece at a time: the next on a reply that moves, the same at a heartbeat', () => {
  const r = recorder();
  const stored: PersistentState = {
    currentTerm: 3,
    votedFor: null,
    log: [entry(3, 'e5')],
    snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 3, config: [0, 1, 2], data: big },
  };
  r.disk = new SimDisk(stored);
  const n = new RaftNode(0, [0, 1, 2], r.host, { ...defaultTimings, random: () => 0.5, preVote: false, snapshotChunkSize: 10 }, stored);
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 4, voteGranted: true });
  const text = snapshotText(big);
  const to1 = () => r.sent.filter((m): m is InstallSnapshot => m.type === 'InstallSnapshot').map((m) => [m.offset, m.data, m.done]);
  r.sent.length = 0;
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 2, round: 0 });
  assert.deepEqual(to1(), [[0, text.slice(0, 10), false]]);
  const reply = (offset: number, matchIndex = 0) =>
    n.onMessage(1, { type: 'InstallSnapshotReply', term: 4, matchIndex, lastIncludedIndex: 4, offset, round: 0 });
  r.sent.length = 0;
  reply(10);
  reply(10); // a repeat: nothing new to send
  reply(3); // a reply that moves the offset back (say, out of order): the leader follows it
  assert.deepEqual(to1(), [[10, text.slice(10, 20), false], [3, text.slice(3, 13), false]]);
  r.sent.length = 0;
  n.onTimer('heartbeat');
  assert.deepEqual(to1(), [[3, text.slice(3, 13), false]]); // the current piece again
  r.sent.length = 0;
  reply(0); // the follower restarted
  assert.deepEqual(to1(), [[0, text.slice(0, 10), false]]);
  r.sent.length = 0;
  reply(text.length - 4);
  assert.deepEqual(to1(), [[text.length - 4, text.slice(-4), true]]);
  r.sent.length = 0;
  reply(text.length, 4);
  assert.equal(to1().length, 0);
  assert.equal(r.sent.at(-1)?.type, 'AppendEntries');
});

test('a late first piece of an older snapshot does not displace the newer one arriving', () => {
  const r = recorder();
  const n = follower(r);
  const newer = pieces(5, 3, big, 7);
  const older = pieces(4, 3, { old: true }, 7);
  n.onMessage(0, newer[0] as InstallSnapshot);
  n.onMessage(0, newer[1] as InstallSnapshot);
  n.onMessage(0, older[0] as InstallSnapshot); // delayed from before the leader compacted again
  assert.deepEqual([lastReply(r).lastIncludedIndex, lastReply(r).offset], [4, 0]);
  for (const p of newer.slice(2)) n.onMessage(0, p);
  assert.deepEqual(r.restored.map((s) => [s.lastIncludedIndex, s.data]), [[5, big]]);
});

/** Node 0 leading voters {0,1,2} in term 4 from a snapshot through index 4; its no-op (index 6) committed. */
function snapshotLeader(r: Recorder, cluster = [0, 1, 2]): RaftNode {
  const stored: PersistentState = {
    currentTerm: 3,
    votedFor: null,
    log: [entry(3, 'e5')],
    snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 3, config: [0, 1, 2], data: big },
  };
  r.disk = new SimDisk(stored);
  const cfg = { ...defaultTimings, random: () => 0.5, preVote: false, snapshotChunkSize: 10, initialVoters: [0, 1, 2] };
  const n = new RaftNode(0, cluster, r.host, cfg, stored);
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 4, voteGranted: true });
  n.onMessage(1, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0 });
  assert.equal(n.view().commitIndex, 6);
  return n;
}

const held = (n: RaftNode) => (n as unknown as { snapshotSent: Map<NodeId, unknown> }).snapshotSent.size;

test('a transfer is dropped when the follower catches up by entries, or the leader loses its term', () => {
  const r = recorder();
  const n = snapshotLeader(r);
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 2, round: 0 });
  n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 4, offset: 10, round: 0 });
  assert.equal(held(n), 1);
  // Entries sent before the leader moved to the snapshot arrive after all.
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: true, matchIndex: 6, round: 0 });
  assert.equal(held(n), 0);
  const m = snapshotLeader(recorder());
  m.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 2, round: 0 });
  assert.equal(held(m), 1);
  m.onMessage(1, { type: 'AppendEntries', term: 5, leaderId: 1, prevLogIndex: 6, prevLogTerm: 4, entries: [], leaderCommit: 6, round: 1 });
  assert.equal(m.view().role, 'follower');
  assert.equal(held(m), 0);
});

test('a server being caught up by a snapshot in pieces is not given up on while pieces arrive', () => {
  const r = recorder();
  const n = snapshotLeader(r, [0, 1, 2, 3]);
  assert.equal(n.addServer(3), true);
  n.onMessage(3, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 0, round: 0 });
  const piece = (offset: number) =>
    n.onMessage(3, { type: 'InstallSnapshotReply', term: 4, matchIndex: 0, lastIncludedIndex: 4, offset, round: 0 });
  for (const offset of [10, 20, 30, 40]) {
    piece(offset);
    n.onTimer('catchUp');
    // then one check short of giving up, each time: the next piece starts the count again
    for (let i = 1; i < CATCH_UP_PATIENCE; i++) n.onTimer('catchUp');
    assert.deepEqual(n.view().catchUp, { id: 3, round: 1 }, `after the piece ending at ${offset}`);
  }
  piece(40); // a repeat is not progress
  n.onTimer('catchUp');
  assert.equal(n.view().catchUp, null);
  assert.equal(n.stats.catchUpAborts, 1);
});

test('another server\'s snapshot pieces are not progress for the server being caught up', () => {
  // Server 3, being added, never answers, while server 2, a voter behind, takes the snapshot piece
  // by piece, one between each check. Counted for server 3, they would keep a dead server held
  // (and every addServer refused) for as long as anyone else took a snapshot.
  const r = recorder();
  const n = snapshotLeader(r, [0, 1, 2, 3]);
  assert.equal(n.addServer(3), true);
  n.onMessage(2, { type: 'AppendEntriesReply', term: 4, success: false, matchIndex: 2, round: 0 });
  const length = snapshotText(big).length;
  const answers: [number, number][] = [];
  for (let offset = 10; offset < length; offset += 10) answers.push([offset, 0]);
  answers.push([length, 4]); // the last: installed
  assert.equal(answers.length, CATCH_UP_PATIENCE);
  n.onTimer('catchUp'); // the first check records where server 3 stands
  for (const [offset, matchIndex] of answers) {
    n.onMessage(2, { type: 'InstallSnapshotReply', term: 4, matchIndex, lastIncludedIndex: 4, offset, round: 0 });
    assert.notEqual(n.view().catchUp, null);
    n.onTimer('catchUp');
  }
  assert.equal(n.view().catchUp, null, 'ten checks, nothing from server 3: given up');
  assert.equal(n.stats.catchUpAborts, 1);
});

test('snapshotChunkSize must be a positive integer', () => {
  for (const bad of [0, -1, 1.5, NaN, Infinity]) {
    assert.throws(() => new RaftNode(0, [0], recorder().host, { ...defaultTimings, random: () => 0.5, snapshotChunkSize: bad }), RangeError, String(bad));
  }
});

// --- A snapshot when the host asks, for a backup ---------------------------------

test('takeSnapshot: all that is applied and no more, whatever the threshold, and nothing twice', () => {
  const sim = new Simulator({ seed: 6, ...quiet, timings: { snapshotThreshold: 0 } });
  const leader = electLeader(sim);
  const n = sim.nodes[leader] as RaftNode;
  assert.equal(n.takeSnapshot(), 0, 'nothing is applied yet');
  assert.equal(n.snapshotInfo(), null);
  for (let i = 0; i < 7; i++) sim.propose(leader, write(i));
  sim.runFor(300);
  assert.equal(n.view().snapshotIndex, 0, 'none by itself');
  for (const id of sim.ids) if (id !== leader) sim.crash(id, 'process');
  sim.propose(leader, write(7));
  assert.equal(n.takeSnapshot(), 7, 'the eighth is not committed');
  assert.equal(n.logEntries().length, 1);
  const first = n.snapshotInfo();
  assert.deepEqual([first?.lastIncludedIndex, first?.lastIncludedTerm, first?.config], [7, n.view().term, sim.ids.slice()]);
  assert.equal(n.takeSnapshot(), 7);
  assert.equal(n.snapshotInfo(), first, 'nothing was applied since');
  const kv = (sim.kv[leader] as KvStore).fingerprint();
  sim.crash(leader, 'process');
  sim.restart(leader);
  assert.equal((sim.kv[leader] as KvStore).fingerprint(), kv, 'it is what a restart reads');
});

test('a state that cannot be captured cuts nothing, and is asked for again', () => {
  const r = recorder();
  const states: unknown[] = [undefined];
  r.host.snapshot = () => states.at(-1);
  const log = [1, 1, 2, 3, 3].map((t, i) => entry(t, `e${i + 1}`));
  const n = new RaftNode(1, [0, 1, 2], r.host, { ...defaultTimings, random: () => 0.5, preVote: false, snapshotThreshold: 2 },
    { currentTerm: 3, votedFor: null, log, snapshot: null });
  const commit = (leaderCommit: number): void =>
    n.onMessage(0, { type: 'AppendEntries', term: 3, leaderId: 0, prevLogIndex: 5, prevLogTerm: 3, entries: [], leaderCommit, round: 0 });
  commit(4);
  assert.deepEqual([n.view().lastApplied, n.view().snapshotIndex, n.snapshotInfo()], [4, 0, null]);
  assert.deepEqual(n.logEntries(), log);
  assert.equal(n.takeSnapshot(), 0);
  states.push(null); // a state that is null is a state
  commit(5);
  assert.deepEqual(n.snapshotInfo(), { lastIncludedIndex: 5, lastIncludedTerm: 3, config: [0, 1, 2], data: null });
  assert.equal(n.logEntries().length, 0);
});

test('takeSnapshot: one entry more than the last one held is enough for another', () => {
  const sim = new Simulator({ seed: 6, ...quiet, timings: { snapshotThreshold: 0 } });
  const leader = electLeader(sim);
  const n = sim.nodes[leader] as RaftNode;
  for (let i = 1; i <= 3; i++) {
    sim.propose(leader, write(i));
    sim.runFor(300);
    assert.equal(n.takeSnapshot(), i);
    assert.equal(n.logEntries().length, 0);
  }
});

test('servers asked at random to snapshot: invariants hold, and the nemesis did ask', () => {
  let asked = 0;
  for (let seed = 201; seed <= 220; seed++) {
    const r = soak(seed, profiles.asked);
    assert.equal(r.violation, null);
    asked += r.snapshotsAsked;
    assert.ok(r.snapshotsAsked <= r.snapshotsTaken);
  }
  assert.ok(asked >= 20, `asked ${asked} times`);
  assert.equal(soak(201, profiles.pauses).snapshotsAsked, 0);
});
