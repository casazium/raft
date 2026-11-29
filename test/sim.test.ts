import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Rng } from '../src/rng.ts';
import { EventQueue } from '../sim/queue.ts';
import { Network } from '../sim/network.ts';
import { soak } from '../sim/scenario.ts';

test('rng: same seed gives the same stream, different seeds differ', () => {
  const a = new Rng(42);
  const b = new Rng(42);
  const c = new Rng(43);
  const sa = Array.from({ length: 100 }, () => a.nextU32());
  const sb = Array.from({ length: 100 }, () => b.nextU32());
  const sc = Array.from({ length: 100 }, () => c.nextU32());
  assert.deepEqual(sa, sb);
  assert.notDeepEqual(sa, sc);
});

test('rng: int stays in range and hits both ends', () => {
  const r = new Rng(1);
  const seen = new Set<number>();
  for (let i = 0; i < 10_000; i++) {
    const v = r.int(3, 7);
    assert.ok(v >= 3 && v <= 7, `out of range: ${v}`);
    seen.add(v);
  }
  assert.deepEqual([...seen].sort(), [3, 4, 5, 6, 7]);
});

test('queue: pops by time, ties in insertion order', () => {
  const q = new EventQueue<string>();
  q.push(5, 'c');
  q.push(1, 'a');
  q.push(5, 'd');
  q.push(1, 'b');
  q.push(3, 'x');
  const out: string[] = [];
  for (let e = q.pop(); e; e = q.pop()) out.push(e.item);
  assert.deepEqual(out, ['a', 'b', 'x', 'c', 'd']);
});

test('network: a cut is one-directional; partition cuts both ways between groups only', () => {
  const net = new Network(new Rng(1), { minDelayMs: 1, maxDelayMs: 1, dropRate: 0, duplicateRate: 0, longDelayRate: 0, longDelayMaxMs: 1 });
  net.cut(0, 1);
  assert.equal(net.linkUp(0, 1), false);
  assert.equal(net.linkUp(1, 0), true);
  assert.deepEqual(net.plan(0, 1), []);
  net.partition([[0, 1], [2, 3, 4]]);
  assert.equal(net.linkUp(0, 1), true, 'partition replaces earlier cuts');
  assert.equal(net.linkUp(1, 0), true);
  assert.equal(net.linkUp(0, 2), false);
  assert.equal(net.linkUp(4, 1), false);
  assert.equal(net.linkUp(2, 4), true);
  net.heal();
  assert.equal(net.linkUp(0, 2), true);
});

test('network: drop and duplicate rates are honoured', () => {
  const net = new Network(new Rng(9), { minDelayMs: 1, maxDelayMs: 10, dropRate: 0.25, duplicateRate: 0.5, longDelayRate: 0, longDelayMaxMs: 10 });
  let lost = 0;
  let doubled = 0;
  const n = 20_000;
  for (let i = 0; i < n; i++) {
    const p = net.plan(0, 1);
    if (p.length === 0) lost++;
    if (p.length === 2) doubled++;
  }
  assert.ok(Math.abs(lost / n - 0.25) < 0.02, `drop ${lost / n}`);
  assert.ok(Math.abs(doubled / (n - lost) - 0.5) < 0.02, `dup ${doubled / (n - lost)}`);
});

test('simulator: a run is a pure function of its seed', () => {
  const a = soak(7, { faultMs: 5_000 });
  const b = soak(7, { faultMs: 5_000 });
  const c = soak(8, { faultMs: 5_000 });
  assert.equal(a.traceHash, b.traceHash);
  assert.equal(a.steps, b.steps);
  assert.notEqual(a.traceHash, c.traceHash);
});
