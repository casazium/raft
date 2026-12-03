import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { KvCommand } from '../src/kv.ts';
import type { NodeId, NodeView } from '../src/types.ts';
import { Simulator } from '../sim/simulator.ts';

const quiet = {
  // These tests pin log indices, so leave out the empty entry a new leader appends.
  noopOnElection: false,
  nemesis: false,
  workload: false,
  network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
  // These tests inspect whole logs, so nothing is compacted; test/snapshots.test.ts covers that.
  timings: { snapshotThreshold: 0 },
} as const;

let counter = 0;
const append = (key: string, value: string): KvCommand => ({ id: `t${++counter}`, op: 'append', key, value });

function electLeader(sim: Simulator): NodeId {
  for (let t = 0; t < 2_000; t += 5) {
    sim.runFor(5);
    const l = sim.stableLeader();
    if (l !== null) return l;
  }
  assert.fail(`no leader (seed ${sim.seed})`);
}

function view(sim: Simulator, id: NodeId): NodeView {
  return sim.views()[id] as NodeView;
}

function logTerms(sim: Simulator, id: NodeId): number[] {
  return sim.nodes[id]?.logEntries().map((e) => e.term) ?? [];
}

test('writes commit and every replica applies them in the same order', () => {
  const sim = new Simulator({ seed: 1, ...quiet });
  const leader = electLeader(sim);
  for (let i = 0; i < 20; i++) assert.ok(sim.propose(leader, append('k', `${i},`)));
  sim.runFor(500);
  const expected = Array.from({ length: 20 }, (_, i) => `${i},`).join('');
  for (const id of sim.ids) {
    assert.equal(view(sim, id).lastApplied, 20, `node ${id}`);
    assert.equal(sim.kv[id]?.get('k'), expected, `node ${id}`);
  }
});

test('only the leader accepts writes', () => {
  const sim = new Simulator({ seed: 2, ...quiet });
  const leader = electLeader(sim);
  for (const id of sim.ids) {
    const placed = sim.propose(id, append('k', 'x'));
    assert.equal(placed !== null, id === leader, `node ${id}`);
  }
});

test('a single-node cluster commits on its own', () => {
  const sim = new Simulator({ seed: 3, nodeCount: 1, ...quiet });
  electLeader(sim);
  sim.propose(0, append('k', 'solo'));
  assert.equal(view(sim, 0).commitIndex, 1);
  assert.equal(sim.kv[0]?.get('k'), 'solo');
});

test('a lagging follower catches up across several batches after a partition heals', () => {
  const sim = new Simulator({ seed: 4, ...quiet });
  const leader = electLeader(sim);
  const lagger = sim.ids.find((i) => i !== leader) as NodeId;
  sim.network.partition([[lagger], sim.ids.filter((i) => i !== lagger)]);
  for (let i = 0; i < 150; i++) sim.propose(leader, append('k', 'x')); // > 2 batches of 64
  sim.runFor(500);
  assert.equal(view(sim, leader).commitIndex, 150, 'majority commits without the lagger');
  assert.equal(view(sim, lagger).lastLogIndex, 0);

  sim.network.heal();
  sim.runFor(2_000);
  // The lagger may have bumped its term while isolated and forced a new election; any later
  // leader still holds all 150 entries, and the lagger must have them too.
  assert.ok(view(sim, lagger).lastApplied >= 150);
  assert.equal(sim.kv[lagger]?.get('k'), 'x'.repeat(150));
});

test('a deposed leader discards its uncommitted entries and takes the new leader\'s log', () => {
  const sim = new Simulator({ seed: 5, ...quiet });
  const old = electLeader(sim);
  sim.propose(old, append('k', 'committed,'));
  sim.runFor(200);
  const rest = sim.ids.filter((i) => i !== old);
  sim.network.partition([[old], rest]);
  for (let i = 0; i < 5; i++) sim.propose(old, append('k', 'orphan,'));
  sim.runFor(1_000);
  assert.equal(view(sim, old).lastLogIndex, 6);
  assert.equal(view(sim, old).commitIndex, 1, 'isolated leader cannot commit');

  const next = rest.find((i) => view(sim, i).role === 'leader');
  assert.ok(next !== undefined, 'majority elected a new leader');
  sim.propose(next, append('k', 'new,'));
  sim.runFor(300);

  sim.network.heal();
  sim.runFor(1_000);
  const reference = logTerms(sim, next);
  for (const id of sim.ids) {
    assert.deepEqual(logTerms(sim, id), reference, `node ${id} log`);
    assert.equal(sim.kv[id]?.get('k'), 'committed,new,', `node ${id} store`);
  }
});

test('a leader partitioned with a minority cannot commit', () => {
  const sim = new Simulator({ seed: 6, ...quiet });
  const leader = electLeader(sim);
  const buddy = sim.ids.find((i) => i !== leader) as NodeId;
  sim.network.partition([[leader, buddy], sim.ids.filter((i) => i !== leader && i !== buddy)]);
  sim.propose(leader, append('k', 'x'));
  sim.runFor(1_000);
  assert.equal(view(sim, leader).commitIndex, 0);
  assert.equal(view(sim, buddy).lastLogIndex, 1, 'replicated to the minority, but not committed');
  assert.equal(view(sim, buddy).commitIndex, 0);
});

test('committed writes survive the leader crashing', () => {
  const sim = new Simulator({ seed: 7, ...quiet });
  const first = electLeader(sim);
  for (let i = 0; i < 10; i++) sim.propose(first, append('k', `${i},`));
  sim.runFor(300);
  assert.equal(view(sim, first).commitIndex, 10);

  sim.crash(first);
  sim.runFor(1_000);
  const second = sim.leaders()[0];
  assert.ok(second !== undefined && second !== first, 'a survivor took over');
  sim.propose(second, append('k', 'after,'));
  sim.runFor(300);

  sim.restart(first);
  sim.runFor(1_000);
  const expected = Array.from({ length: 10 }, (_, i) => `${i},`).join('') + 'after,';
  for (const id of sim.ids) assert.equal(sim.kv[id]?.get('k'), expected, `node ${id}`);
});
