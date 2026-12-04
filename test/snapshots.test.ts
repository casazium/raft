// Phase 4: log compaction and InstallSnapshot (section 7, figure 13).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KvStore, type KvCommand } from '../src/kv.ts';
import { RaftNode, defaultTimings, type PlantedBugs } from '../src/node.ts';
import type { Host, InstallSnapshot, LogEntry, Message, NodeId, PersistentState, Snapshot } from '../src/types.ts';
import { SimDisk } from '../sim/disk.ts';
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

const install = (index: number, term: number, msgTerm = 3): InstallSnapshot => ({
  type: 'InstallSnapshot',
  round: 0,
  term: msgTerm,
  leaderId: 0,
  snapshot: { lastIncludedIndex: index, lastIncludedTerm: term, config: [0, 1, 2], data: `snap@${index}` },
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
  assert.deepEqual(r.sent.at(-1), { type: 'InstallSnapshotReply', term: 3, matchIndex: 3, round: 0 });
});

test('a snapshot from a stale term is refused', () => {
  const r = recorder();
  const n = follower(r);
  n.onMessage(0, install(4, 3, 2));
  assert.equal(n.view().snapshotIndex, 0);
  assert.deepEqual(r.sent.at(-1), { type: 'InstallSnapshotReply', term: 3, matchIndex: 0, round: 0 });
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
  assert.equal((sent as InstallSnapshot).snapshot.lastIncludedIndex, 4);
  // Its reply moves nextIndex past the snapshot, so ordinary replication resumes.
  n.onMessage(1, { type: 'InstallSnapshotReply', term: 4, matchIndex: 4, round: 0 });
  const next = r.sent.at(-1);
  assert.equal(next?.type, 'AppendEntries');
  assert.equal(next?.type === 'AppendEntries' && next.prevLogIndex, 4);
});
