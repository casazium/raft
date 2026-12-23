// Membership changes (dissertation chapter 4): one server at a time.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { KvCommand } from '../src/kv.ts';
import { RaftNode, defaultTimings, type RaftConfig } from '../src/node.ts';
import { applyRecord, type AppendEntriesReply, type Host, type LogEntry, type Message, type NodeId, type PersistentState } from '../src/types.ts';
import { Simulator } from '../sim/simulator.ts';

interface Recorder {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  persisted: PersistentState | null;
}

function recorder(): Recorder {
  const r: Recorder = { sent: [], persisted: null, host: undefined as unknown as Host };
  r.host = {
    now: () => 0,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: () => {},
    persist: (rec) => (r.persisted = applyRecord(r.persisted, rec)),
    sync: () => {},
    apply: () => {},
    snapshot: () => 'state',
    restore: () => {},
    readReady: () => {},
    readRefused: () => {},
    applyPause: () => false,
  };
  return r;
}

/** Servers 0..3 exist; 0, 1 and 2 are the initial voters, 3 is a spare. */
const cluster = [0, 1, 2, 3];
const cfg = (extra: Partial<RaftConfig> = {}): RaftConfig => ({ ...defaultTimings, random: () => 0.5, preVote: false, initialVoters: [0, 1, 2], ...extra });
const ack = (matchIndex: number, term = 1): AppendEntriesReply => ({ type: 'AppendEntriesReply', term, success: true, matchIndex, round: 0 });

/** Node 0, leader of term 1, its no-op at index 1 not yet committed. */
function leader(r: Recorder, extra: Partial<RaftConfig> = {}): RaftNode {
  const n = new RaftNode(0, cluster, r.host, cfg(extra));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  return n;
}

test('a leader changes one server at a time, and only once its term has committed an entry', () => {
  const r = recorder();
  const n = leader(r);
  assert.equal(n.changeConfig([0, 1, 2, 3]), null, 'refused before the no-op commits');
  n.onMessage(1, ack(1));
  assert.equal(n.view().commitIndex, 1);
  assert.equal(n.changeConfig([0, 1, 3]), null, 'refused: removes 2 and adds 3');
  assert.equal(n.changeConfig([0, 1, 2]), null, 'refused: no change');
  assert.equal(n.changeConfig([0, 1, 2, 9]), null, 'refused: server 9 does not exist');
  assert.deepEqual(n.changeConfig([0, 1, 2, 3]), { index: 2, term: 1 });
  assert.deepEqual(n.view().voters, [0, 1, 2, 3], 'in effect as soon as it is in the log');
  assert.ok(r.sent.some((s) => s.to === 3 && s.msg.type === 'AppendEntries'), 'the new server is replicated to');
  assert.equal(n.changeConfig([0, 1, 3]), null, 'refused: the last change is not committed');
  n.onMessage(1, ack(2));
  assert.equal(n.view().commitIndex, 1, 'two of four is not a majority of the new configuration');
  n.onMessage(3, ack(2));
  assert.equal(n.view().commitIndex, 2);
  assert.deepEqual(n.changeConfig([0, 1, 3]), { index: 3, term: 1 });
});

test('a follower uses a configuration once appended, and reverts when the entry is overwritten', () => {
  const r = recorder();
  const f = new RaftNode(1, cluster, r.host, cfg());
  f.start();
  const entries: LogEntry[] = [{ term: 1, command: null }, { term: 1, command: { config: [0, 1, 2, 3] } }];
  f.onMessage(0, { type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries, leaderCommit: 0, round: 0 });
  assert.deepEqual([f.view().voters, f.view().configIndex], [[0, 1, 2, 3], 2]);
  f.onMessage(2, { type: 'AppendEntries', term: 2, leaderId: 2, prevLogIndex: 1, prevLogTerm: 1, entries: [{ term: 2, command: null }], leaderCommit: 0, round: 0 });
  assert.deepEqual([f.view().voters, f.view().configIndex], [[0, 1, 2], 0]);
});

test('a leader removing itself does not count itself, and steps down once the change commits', () => {
  const r = recorder();
  const n = leader(r);
  n.onMessage(1, ack(1));
  assert.deepEqual(n.changeConfig([1, 2]), { index: 2, term: 1 });
  n.onMessage(1, ack(2));
  assert.equal(n.view().commitIndex, 1, 'one of {1, 2}: the leader no longer counts');
  assert.equal(n.view().role, 'leader', 'still replicating the change');
  n.onMessage(2, ack(2));
  assert.equal(n.view().commitIndex, 2);
  assert.equal(n.view().role, 'follower');
  r.sent.length = 0;
  n.onTimer('election');
  assert.equal(r.sent.length, 0, 'a removed server never campaigns');
});

test('a server outside its configuration does not start elections', () => {
  const r = recorder();
  const spare = new RaftNode(3, cluster, r.host, cfg());
  spare.start();
  spare.onTimer('election');
  assert.equal(spare.view().term, 0);
  assert.equal(r.sent.length, 0);
});

test('while in contact with a leader, a follower ignores vote requests with a newer term (4.2.3)', () => {
  const r = recorder();
  const f = new RaftNode(1, cluster, r.host, cfg());
  f.start();
  f.onMessage(0, { type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0, round: 0 });
  const vote = { type: 'RequestVote', term: 5, candidateId: 2, lastLogIndex: 9, lastLogTerm: 4 } as const;
  f.onMessage(2, vote);
  assert.equal(f.view().term, 1);
  assert.deepEqual(r.sent.at(-1)?.msg, { type: 'RequestVoteReply', term: 1, voteGranted: false });
  f.onTimer('contact'); // the minimum election timeout passed with no word from the leader
  f.onMessage(2, vote);
  assert.equal(f.view().term, 5);
  assert.deepEqual(r.sent.at(-1)?.msg, { type: 'RequestVoteReply', term: 5, voteGranted: true });
});

test('a snapshot carries the configuration, and a restart reads it back', () => {
  const r = recorder();
  const n = leader(r, { snapshotThreshold: 3 });
  n.onMessage(1, ack(1));
  n.changeConfig([0, 1, 2, 3]);
  n.onMessage(1, ack(2));
  n.onMessage(3, ack(2));
  n.propose('x');
  n.onMessage(1, ack(3));
  n.onMessage(3, ack(3));
  assert.equal(n.view().snapshotIndex, 3, 'compacted through the change');
  assert.deepEqual(n.snapshotInfo()?.config, [0, 1, 2, 3]);
  const restarted = new RaftNode(0, cluster, recorder().host, cfg(), r.persisted);
  assert.deepEqual([restarted.view().voters, restarted.view().configIndex], [[0, 1, 2, 3], 3]);
});

// --- In the simulator --------------------------------------------------------------

const quiet = {
  nemesis: false,
  workload: false,
  network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
  timings: { snapshotThreshold: 6 },
  spares: 2,
} as const;
let counter = 0;
const write = (): KvCommand => ({ id: `m${++counter}`, op: 'append', key: 'k', value: `${counter},` });

function stable(sim: Simulator): NodeId {
  for (let t = 0; t < 3_000; t += 5) {
    sim.runFor(5);
    const l = sim.stableLeader();
    if (l !== null) return l;
  }
  assert.fail('no stable leader');
}

test('a spare joins, catches up from a snapshot, and the leader then removes itself', () => {
  const sim = new Simulator({ seed: 3, ...quiet });
  let leader = stable(sim);
  for (let i = 0; i < 20; i++) sim.propose(leader, write());
  sim.runFor(300);
  assert.ok(sim.nodes[leader]?.changeConfig([0, 1, 2, 3, 4, 5]));
  sim.runFor(500);
  const joined = sim.views()[5];
  const lv = sim.views()[leader];
  assert.deepEqual(lv?.voters, [0, 1, 2, 3, 4, 5]);
  assert.equal(joined?.lastApplied, lv?.commitIndex, 'the new server applied everything');
  assert.ok((joined?.snapshotIndex ?? 0) > 0, 'it caught up from an installed snapshot');

  const old = leader;
  const without = [0, 1, 2, 3, 4, 5].filter((x) => x !== old);
  assert.ok(sim.nodes[old]?.changeConfig(without));
  sim.runFor(100);
  leader = stable(sim);
  assert.notEqual(leader, old);
  assert.deepEqual(sim.views()[leader]?.voters, without);
  assert.equal(sim.views()[old]?.role, 'follower');
  // The cluster still commits without the old leader.
  const placed = sim.propose(leader, write());
  sim.runFor(200);
  assert.ok(placed && (sim.views()[leader]?.commitIndex ?? 0) >= placed.index);
});
