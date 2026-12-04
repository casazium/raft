// The visualizer relies on two things: halting a run at event k gives the same state every time,
// and the build produces one self-contained page.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { profiles, soak } from '../sim/scenario.ts';
import { SimHalt, type Simulator } from '../sim/simulator.ts';

function haltAt(seed: number, k: number): Simulator {
  let sim: Simulator | null = null;
  assert.throws(() => soak(seed, { ...profiles.default, haltAtStep: k }, (s) => (sim = s)), SimHalt);
  return sim as unknown as Simulator;
}

test('halting at event k is exact and repeatable', () => {
  for (const k of [1, 500, 2_345]) {
    const a = haltAt(3, k);
    const b = haltAt(3, k);
    assert.equal(a.steps, k);
    assert.equal(a.traceHash, b.traceHash);
    assert.deepEqual(a.views(), b.views());
    for (const m of a.inFlight()) assert.ok(m.sentAt <= a.now && m.deliverAt >= a.now);
  }
});

test('the full run passes through every halted state', () => {
  // A violation found at event k must be what the viewer shows when it halts at k.
  const r = soak(91008, { ...profiles.sparse, plantedBugs: { commitOldTermEntries: true }, reads: 'log', noopOnElection: false });
  assert.ok(r.violationStep !== null);
  let sim: Simulator | null = null;
  const again = soak(91008, { ...profiles.sparse, plantedBugs: { commitOldTermEntries: true }, reads: 'log', noopOnElection: false, haltAtStep: r.violationStep }, (s) => (sim = s));
  assert.equal(again.violation, r.violation, 'the violation fires before the halt at the same event');
  assert.equal((sim as unknown as Simulator).steps, r.violationStep);
});

test('the visualizer builds into one self-contained page', () => {
  const out = join(mkdtempSync(join(tmpdir(), 'raft-viz-')), 'page.html');
  execFileSync(process.execPath, ['--no-warnings', new URL('../scripts/build-viz.ts', import.meta.url).pathname, '--out', out]);
  const html = readFileSync(out, 'utf8');
  assert.match(html, /<script type="importmap">/);
  assert.match(html, /"@raft\/sim\/scenario\.ts":"data:text\/javascript;base64,/);
  assert.doesNotMatch(html, /from\s*['"]\.\.?\//, 'no relative imports left to resolve');
  assert.doesNotMatch(html, /<!--(IMPORTMAP|APP)-->/);
});
