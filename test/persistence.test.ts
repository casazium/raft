import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { KvCommand } from '../src/kv.ts';
import { RaftNode, defaultTimings, type PlantedBugs } from '../src/node.ts';
import { Rng } from '../src/rng.ts';
import type { Host, Message, NodeId, PersistentState } from '../src/types.ts';
import { SimDisk } from '../sim/disk.ts';
import { Simulator } from '../sim/simulator.ts';

// --- The disk model ----------------------------------------------------------

const state = (term: number): PersistentState => ({ currentTerm: term, votedFor: null, log: [], snapshot: null });

test('disk: synced writes survive a power failure, unsynced ones may not', () => {
  const d = new SimDisk();
  d.write(state(1));
  d.sync();
  d.write(state(2));
  d.write(state(3));
  // Power keeps a random prefix of the unsynced writes; over many seeds every prefix shows up.
  const seen = new Set<number>();
  for (let seed = 1; seed <= 200; seed++) {
    const disk = new SimDisk();
    disk.write(state(1));
    disk.sync();
    disk.write(state(2));
    disk.write(state(3));
    disk.crash('power', new Rng(seed));
    seen.add(disk.read()?.currentTerm ?? 0);
  }
  assert.deepEqual([...seen].sort(), [1, 2, 3], 'never older than the last sync, never torn');
  assert.equal(d.unsynced, 2);
});

test('disk: a process crash keeps every write, synced or not', () => {
  const d = new SimDisk();
  d.write(state(1));
  d.write(state(2));
  assert.equal(d.crash('process', new Rng(1)), 0);
  assert.equal(d.read()?.currentTerm, 2);
});

// --- Ordering inside the node ---------------------------------------------------

/** Records every host call in order. */
function recordingHost(): { host: Host; calls: string[]; disk: SimDisk } {
  const calls: string[] = [];
  const disk = new SimDisk();
  const host: Host = {
    now: () => 0,
    send: (to: NodeId, msg: Message) => calls.push(`send ${msg.type} to ${to}`),
    setTimer: () => {},
    readReady: () => {},
    persist: (s) => {
      calls.push('persist');
      disk.write(s);
    },
    sync: () => {
      calls.push('sync');
      disk.sync();
    },
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
  };
  return { host, calls, disk };
}

function makeNode(host: Host, persisted?: PersistentState | null, plantedBugs?: PlantedBugs): RaftNode {
  return new RaftNode(0, [0, 1, 2], host, { ...defaultTimings, random: () => 0.5, preVote: false, ...(plantedBugs ? { plantedBugs } : {}) }, persisted);
}

test('a vote is durable before the reply leaves the node', () => {
  const { host, calls } = recordingHost();
  makeNode(host).onMessage(1, { type: 'RequestVote', term: 1, candidateId: 1, lastLogIndex: 0, lastLogTerm: 0 });
  assert.deepEqual(calls, ['persist', 'persist', 'sync', 'send RequestVoteReply to 1']);
});

test('appended entries are durable before the success reply', () => {
  const { host, calls } = recordingHost();
  makeNode(host).onMessage(1, {
    type: 'AppendEntries',
    term: 1,
    leaderId: 1,
    prevLogIndex: 0,
    prevLogTerm: 0,
    entries: [{ term: 1, command: 'x' }],
    leaderCommit: 0, round: 0,
  });
  const reply = calls.indexOf('send AppendEntriesReply to 1');
  assert.ok(reply > calls.lastIndexOf('persist') && reply > calls.indexOf('sync'));
  assert.equal(calls.at(-2), 'sync');
});

test('a candidate\'s new term and self-vote are durable before RequestVote goes out', () => {
  const { host, calls } = recordingHost();
  makeNode(host).onTimer('election');
  assert.deepEqual(calls.slice(0, 3), ['persist', 'sync', 'send RequestVote to 1']);
});

test('nothing is synced when nothing changed', () => {
  const { host, calls } = recordingHost();
  const node = makeNode(host);
  node.onMessage(1, { type: 'RequestVote', term: 1, candidateId: 1, lastLogIndex: 0, lastLogTerm: 0 });
  calls.length = 0;
  node.onMessage(2, { type: 'RequestVote', term: 1, candidateId: 2, lastLogIndex: 0, lastLogTerm: 0 });
  assert.deepEqual(calls, ['send RequestVoteReply to 2'], 'a refused vote changes nothing on disk');
});

test('a restarted node remembers its vote and refuses a second candidate in that term', () => {
  const first = recordingHost();
  makeNode(first.host).onMessage(1, { type: 'RequestVote', term: 5, candidateId: 1, lastLogIndex: 0, lastLogTerm: 0 });
  first.disk.crash('power', new Rng(1));

  const second = recordingHost();
  const sent: Message[] = [];
  second.host.send = (_to, m) => sent.push(m);
  const restarted = makeNode(second.host, first.disk.read());
  restarted.onMessage(2, { type: 'RequestVote', term: 5, candidateId: 2, lastLogIndex: 0, lastLogTerm: 0 });
  assert.deepEqual(sent, [{ type: 'RequestVoteReply', term: 5, voteGranted: false }]);
});

test('the lazySync planted bug really does reply before syncing', () => {
  const { host, calls } = recordingHost();
  makeNode(host, null, { lazySync: true }).onMessage(1, {
    type: 'RequestVote',
    term: 1,
    candidateId: 1,
    lastLogIndex: 0,
    lastLogTerm: 0,
  });
  assert.ok(!calls.includes('sync'));
  assert.ok(calls.includes('send RequestVoteReply to 1'));
});

// --- Whole-cluster power loss ------------------------------------------------------

test('every committed write survives a blackout of the whole cluster', () => {
  const quiet = { nemesis: false, workload: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;
  for (let seed = 1; seed <= 20; seed++) {
    const sim = new Simulator({ seed, ...quiet });
    let leader: NodeId | null = null;
    while (leader === null) {
      sim.runFor(10);
      leader = sim.stableLeader();
    }
    for (let i = 0; i < 30; i++) {
      const cmd: KvCommand = { id: `w${i}`, op: 'append', key: 'k', value: `${i},` };
      sim.propose(leader, cmd);
      sim.runFor(3); // blackout lands mid-replication: some writes committed, some in flight
    }
    const committedBefore = new Set(sim.committedIds);
    sim.blackout();
    sim.runFor(3_000);
    const l = sim.stableLeader();
    assert.ok(l !== null, `seed ${seed}: cluster recovered`);
    sim.propose(l, { id: 'after', op: 'put', key: 'after', value: '1' });
    sim.runFor(1_000);
    for (const id of sim.ids) {
      for (const w of committedBefore) assert.ok(sim.kv[id]?.appliedIds.has(w), `seed ${seed}: node ${id} lost ${w}`);
    }
  }
});
