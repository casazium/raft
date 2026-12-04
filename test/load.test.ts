// The simulator's optional load model: each server works through its messages and client
// requests one at a time, and a disk sync holds back what the handler sends.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Simulator } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';

const quiet = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

test('load off: a server costs nothing, and nothing is counted', () => {
  const sim = new Simulator({ seed: 1, ...quiet });
  sim.runFor(2_000);
  assert.deepEqual(sim.busyMs, [0, 0, 0, 0, 0]);
});

test('load on: servers are busy, a slower disk makes writes slower, and runs stay safe', () => {
  const latency = (syncMs: number): number => {
    const sim = new Simulator({ seed: 1, ...quiet, load: { messageMs: 0.05, requestMs: 0.05, syncMs } });
    sim.runFor(5_000);
    assert.ok(sim.busyMs.every((b) => b > 0));
    const w = sim.clientHistory().filter((o) => o.kind !== 'get' && o.retMs !== undefined);
    return w.reduce((a, o) => a + (o.retMs as number) - (o.callMs as number), 0) / w.length;
  };
  // Leader and follower each sync before a write can commit, so 5 ms more per sync costs a write at
  // least that much more on average.
  assert.ok(latency(5) > latency(0) + 5, `${latency(0)} ms against ${latency(5)} ms`);
  for (let seed = 1; seed <= 10; seed++) {
    const r = soak(seed, { ...profiles.default, load: { messageMs: 0.05, requestMs: 0.05, syncMs: 0.5 } });
    assert.equal(r.violation, null, `seed ${seed}`);
    assert.ok(r.settled, `seed ${seed} settled`);
  }
});
