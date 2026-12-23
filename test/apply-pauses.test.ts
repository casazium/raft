// RaftConfig.applyPauses: entries applied a few at a time (DECISIONS.md, "Entries applied a slice at
// a time"). What needs an entry applied must go by lastApplied, now that commitIndex can be ahead.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type RaftConfig } from '../src/node.ts';
import type { AppendEntries, Host, LogEntry, Message, Snapshot } from '../src/types.ts';
import { Simulator } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { replay } from '../sim/recording.ts';

interface Rig {
  host: Host;
  /** How many more entries may be applied before the next pause. */
  room: number;
  asked: number;
  applied: number[];
  ready: number[];
  snapshots: number[];
  restored: Snapshot[];
  sent: Message[];
}

function rig(room: number): Rig {
  const r: Rig = { room, asked: 0, applied: [], ready: [], snapshots: [], restored: [], sent: [], host: undefined as unknown as Host };
  r.host = {
    now: () => 0,
    send: (_to, msg) => void r.sent.push(msg),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: (index) => void r.applied.push(index),
    applyPause: () => {
      r.asked++;
      return r.room-- <= 0;
    },
    snapshot: () => {
      r.snapshots.push(r.applied.length);
      return null;
    },
    restore: (s) => void r.restored.push(s),
    readReady: (token) => void r.ready.push(token),
    readRefused: () => {},
  };
  return r;
}

const cfg = (extra: Partial<RaftConfig> = {}): RaftConfig => ({ ...defaultTimings, random: () => 0.5, preVote: false, applyPauses: true, ...extra });
const entries = (n: number): LogEntry[] => Array.from({ length: n }, (_, i) => ({ term: 1, command: `e${i + 1}` }));
const append = (es: LogEntry[], leaderCommit: number): AppendEntries => ({
  type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries: es, leaderCommit, round: 1,
});

/** Node 1, following leader 0 in term 1, told that all of its n entries are committed. */
function follower(r: Rig, n: number, extra: Partial<RaftConfig> = {}): RaftNode {
  const node = new RaftNode(1, [0, 1, 2], r.host, cfg(extra));
  node.start();
  node.onMessage(0, append(entries(n), n));
  return node;
}

test('a node stops before an entry where its host says, and goes on from there', () => {
  const r = rig(2);
  const n = follower(r, 5);
  assert.deepEqual(r.applied, [1, 2]);
  assert.deepEqual([n.view().commitIndex, n.view().lastApplied, n.applyPending()], [5, 2, 3]);
  r.room = 0;
  n.applyMore();
  assert.deepEqual(r.applied, [1, 2], 'a host that lets nothing be applied gets nothing applied');
  r.room = 1;
  n.onMessage(0, append([], 5));
  assert.deepEqual(r.applied, [1, 2], 'a message that commits nothing new applies nothing');
  n.applyMore();
  assert.deepEqual(r.applied, [1, 2, 3]);
  r.room = 9;
  n.applyMore();
  assert.deepEqual([r.applied, n.applyPending()], [[1, 2, 3, 4, 5], 0]);
  const asked = r.asked;
  n.applyMore();
  assert.deepEqual([r.applied.length, r.asked], [5, asked], 'with nothing left, nothing is asked or applied');
});

test('a host is not asked unless applyPauses is on', () => {
  const r = rig(0);
  const n = follower(r, 5, { applyPauses: false });
  assert.deepEqual([r.applied, r.asked, n.applyPending()], [[1, 2, 3, 4, 5], 0, 0]);
});

test("a leader's read waits until what was committed before it is applied", () => {
  const r = rig(9);
  const n = new RaftNode(0, [0], r.host, cfg());
  n.start();
  n.onTimer('election');
  assert.equal(n.view().role, 'leader');
  const before = r.applied.length;
  r.room = 1;
  n.propose('a');
  n.propose('b');
  assert.deepEqual([n.view().commitIndex - n.view().lastApplied, r.applied.length - before], [1, 1], 'committed, not all applied, as propose() returns');
  assert.equal(n.read(7), true);
  assert.deepEqual(r.ready, []);
  r.room = 1;
  n.applyMore();
  assert.deepEqual(r.ready, [7]);
});

test("a follower's read waits until it has applied the leader's index", () => {
  const r = rig(1);
  const n = follower(r, 3, { followerReads: true });
  assert.equal(n.read(7), true);
  const ask = r.sent.find((m) => m.type === 'ReadIndex');
  assert.ok(ask);
  n.onMessage(0, { type: 'ReadIndexReply', term: 1, id: ask.id, index: 3 });
  r.room = 1;
  n.applyMore();
  assert.deepEqual([n.view().lastApplied, r.ready], [2, []]);
  r.room = 1;
  n.applyMore();
  assert.deepEqual(r.ready, [7]);
});

test('a snapshot covers what is applied, not what is committed', () => {
  const r = rig(3);
  const n = follower(r, 5, { snapshotThreshold: 2 });
  assert.deepEqual([n.snapshotInfo()?.lastIncludedIndex, r.snapshots, n.logEntries().length], [3, [3], 2]);
  r.room = 9;
  n.applyMore();
  assert.deepEqual([r.applied, n.snapshotInfo()?.lastIncludedIndex], [[1, 2, 3, 4, 5], 5]);
});

test('a snapshot from the leader covers what was still to be applied', () => {
  const r = rig(1);
  const n = follower(r, 3);
  n.onMessage(0, { type: 'InstallSnapshot', term: 1, leaderId: 0, lastIncludedIndex: 6, lastIncludedTerm: 1, config: null, offset: 0, data: 'null', done: true, round: 2 } as unknown as Message);
  assert.deepEqual([r.restored.length, n.applyPending(), n.view().lastApplied, r.applied], [1, 0, 6, [1]]);
});

test('a node looks for its configuration only where one can have changed', () => {
  const r = rig(9_999);
  const n = new RaftNode(1, [0, 1, 2, 3], r.host, cfg({ initialVoters: [0, 1, 2], snapshotThreshold: 505 }));
  n.start();
  let looked = 0;
  const entry = (term: number, command: unknown): LogEntry => ({ term, get command() { looked++; return command; } });
  const more = (prev: number, prevTerm: number, commands: unknown[], term = 1, leaderCommit = 0): void =>
    n.onMessage(0, { type: 'AppendEntries', term, leaderId: 0, prevLogIndex: prev, prevLogTerm: prevTerm, entries: commands.map((c) => entry(term, c)), leaderCommit, round: 1 });
  const config = (): unknown => [n.view().voters.length, n.view().configIndex];
  more(0, 0, Array.from({ length: 500 }, (_, i) => i));
  looked = 0;
  more(500, 1, ['x']);
  assert.ok(looked < 5, `${looked}`);
  more(501, 1, ['y', { type: 'config', config: [0, 1, 2, 3] }, 'z']);
  assert.deepEqual(config(), [4, 503]);
  more(504, 1, ['x']);
  assert.deepEqual(config(), [4, 503]);
  more(502, 1, ['other'], 2); // takes the change's place
  assert.deepEqual(config(), [3, 0]);
  more(503, 2, [{ type: 'config', config: [0, 1, 2, 3] }, 'a'], 2, 505);
  assert.deepEqual([n.view().snapshotIndex, config()], [505, [4, 504]]);
  more(505, 2, ['b'], 2, 505);
  assert.deepEqual(config(), [4, 505], "a snapshot's configuration has the snapshot's index");
});

test('leases, transfers, catch-ups, load and no batching hold up on servers that pause', () => {
  const mixes = [profiles.transfer, profiles.catchup, { ...profiles.pauses, batch: false }, { ...profiles.pauses, load: { messageMs: 1, requestMs: 1, syncMs: 2 } }];
  for (const [i, mix] of mixes.entries()) {
    for (let seed = 1; seed <= 10; seed++) {
      const r = soak(seed, { ...mix, applyPauses: true });
      assert.deepEqual([r.violation, r.settled], [null, true], `mix ${i} seed ${seed}`);
    }
  }
});

test('the simulator pauses servers, and they catch up; its reads and snapshots stay right', () => {
  let sim!: Simulator;
  const r = soak(1, { ...profiles.pauses, recordNodes: true }, (s) => (sim = s));
  assert.deepEqual([r.violation, r.settled], [null, true]);
  assert.ok(sim.applyPausesTaken > 100 && r.snapshotsTaken > 0 && r.followerReads > 0);
  const lines = sim.recordings.flatMap((rec) => rec.lines);
  for (const want of ['["pause",true]', '["pause",false]', '["call","applyMore",[]]']) assert.ok(lines.includes(want), want);
  for (const rec of sim.recordings) assert.equal(replay(rec.lines), rec.lines.length);
  // Seeds in which a server crashes with entries still to apply, and must go on once it is back.
  for (const seed of [18, 37, 38]) assert.equal(soak(seed, profiles.pauses).settled, true, `seed ${seed}`);
  const off = new Simulator({ seed: 1 });
  off.runUntil(1_000);
  assert.equal(off.applyPausesTaken, 0);
});

test('a write placed from outside an event, on a server that pauses, is applied later', () => {
  // Whatever the draws: each write may pause, and none may be left for an event that never comes.
  for (let seed = 1; seed <= 20; seed++) {
    const sim = new Simulator({ seed, nodeCount: 1, nemesis: false, workload: false, applyPauses: true });
    sim.runUntil(1_000);
    for (let i = 0; i < 5; i++) assert.ok(sim.propose(0, { id: `w${i}`, op: 'append', key: 'k', value: `${i}` }));
    sim.runFor(1_000);
    assert.equal(sim.kv[0]?.get('k'), '01234');
  }
});

test('a read must see what a server knew to be committed, though none had applied it', () => {
  const sim = new Simulator({ seed: 1, nodeCount: 1, nemesis: false, workload: false, applyPauses: true });
  sim.runUntil(1_000);
  let behind = 0;
  for (let i = 0; i < 50; i++) {
    sim.propose(0, { id: `w${i}`, op: 'append', key: 'k', value: 'x' });
    sim.step();
    const v = sim.views()[0];
    assert.ok(v);
    if (v.commitIndex > v.lastApplied) behind++;
    assert.equal((sim as unknown as { highestCommitted: number }).highestCommitted, v.commitIndex);
  }
  assert.ok(behind > 0);
});

test('the simulator sees a read served from a server that has not applied what was committed', () => {
  // followerSkipsApplyWait: a follower answers once the leader gives the index.
  const found = [1, 2, 3, 4, 5].filter((seed) => soak(seed, { ...profiles.pauses, plantedBugs: { followerSkipsApplyWait: true } }).violation?.includes('read freshness'));
  assert.ok(found.length > 0);
});
