import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Simulator } from '../sim/simulator.ts';
import type { NodeId } from '../src/types.ts';

const quiet = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

function waitForStableLeader(sim: Simulator, withinMs: number): NodeId {
  const deadline = sim.now + withinMs;
  while (sim.now < deadline) {
    sim.runFor(5);
    const l = sim.stableLeader();
    if (l !== null) return l;
  }
  assert.fail(`no stable leader by t=${sim.now} (seed ${sim.seed})`);
}

test('a healthy 5-node cluster elects one leader quickly', () => {
  for (let seed = 1; seed <= 50; seed++) {
    const sim = new Simulator({ seed, ...quiet });
    waitForStableLeader(sim, 1_500);
  }
});

test('a single-node cluster elects itself', () => {
  const sim = new Simulator({ seed: 1, nodeCount: 1, ...quiet });
  assert.equal(waitForStableLeader(sim, 500), 0);
});

test('a stable leader keeps its term while the network is healthy', () => {
  const sim = new Simulator({ seed: 3, ...quiet });
  const leader = waitForStableLeader(sim, 1_500);
  const term = sim.views()[leader]?.term;
  sim.runFor(10_000);
  assert.equal(sim.stableLeader(), leader);
  assert.equal(sim.views()[leader]?.term, term, 'heartbeats should suppress new elections');
});

test('without CheckQuorum, an isolated leader leads on until the heal deposes it', () => {
  for (let seed = 1; seed <= 20; seed++) {
    const sim = new Simulator({ seed, ...quiet, checkQuorum: false });
    const old = waitForStableLeader(sim, 1_500);
    const oldTerm = sim.views()[old]?.term ?? 0;
    const rest = sim.ids.filter((i) => i !== old);
    sim.network.partition([[old], rest]);
    sim.runFor(2_000);

    const views = sim.views();
    const newLeaders = views.filter((v) => v.role === 'leader' && v.id !== old);
    assert.equal(newLeaders.length, 1, `seed ${seed}: majority side should have one leader`);
    assert.ok((newLeaders[0]?.term ?? 0) > oldTerm);
    assert.equal(views[old]?.role, 'leader', 'isolated leader does not know yet');

    sim.network.heal();
    const now = waitForStableLeader(sim, 2_000);
    assert.notEqual(now, old, `seed ${seed}: deposed leader should not lead after heal`);
  }
});

test('a minority partition cannot elect a leader', () => {
  for (let seed = 1; seed <= 20; seed++) {
    const sim = new Simulator({ seed, ...quiet });
    sim.network.partition([[0, 1], [2, 3, 4]]);
    sim.runFor(5_000);
    const views = sim.views();
    assert.ok(
      views.filter((v) => v.id <= 1).every((v) => v.role !== 'leader'),
      `seed ${seed}: minority side has a leader`,
    );
    assert.equal(views.filter((v) => v.role === 'leader').length, 1);
  }
});

test('without CheckQuorum, a leader that can send but not hear holds its term', () => {
  // The leader's outbound links work, inbound are cut. Followers keep hearing heartbeats.
  const sim = new Simulator({ seed: 11, ...quiet, checkQuorum: false });
  const leader = waitForStableLeader(sim, 1_500);
  for (const i of sim.ids) if (i !== leader) sim.network.cut(i, leader);
  sim.runFor(5_000);
  assert.equal(sim.stableLeader(), leader);
});

test('CheckQuorum: an isolated leader steps down within two election timeouts', () => {
  for (let seed = 1; seed <= 20; seed++) {
    const sim = new Simulator({ seed, ...quiet });
    const old = waitForStableLeader(sim, 1_500);
    const oldTerm = sim.views()[old]?.term ?? 0;
    sim.network.partition([[old], sim.ids.filter((i) => i !== old)]);
    sim.runFor(2 * 150 + 1);
    const views = sim.views();
    assert.notEqual(views[old]?.role, 'leader', `seed ${seed}: isolated leader should have stepped down`);
    sim.runFor(2_000);
    // PreVote: alone, it never wins a pre-vote, so its term never moves.
    assert.equal(sim.views()[old]?.term, oldTerm, `seed ${seed}: isolated node raised its term`);
    sim.network.heal();
    const now = waitForStableLeader(sim, 2_000);
    assert.notEqual(now, old);
  }
});

test('CheckQuorum: a leader that can send but not hear steps down; its term stays put', () => {
  // Followers hear its heartbeats, but it hears no replies, so it cannot know it still leads.
  const sim = new Simulator({ seed: 11, ...quiet });
  const leader = waitForStableLeader(sim, 1_500);
  const term = sim.views()[leader]?.term ?? 0;
  for (const i of sim.ids) if (i !== leader) sim.network.cut(i, leader);
  sim.runFor(5_000);
  const views = sim.views();
  const leaders = views.filter((v) => v.role === 'leader');
  assert.equal(leaders.length, 1);
  assert.notEqual(leaders[0]?.id, leader);
  // Its pre-votes reach the others, who are in contact with the new leader and refuse them.
  assert.equal(views[leader]?.role, 'follower');
  assert.equal(views[leader]?.term, term);
});
