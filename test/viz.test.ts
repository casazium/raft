// The visualizer relies on two things: halting a run at event k gives the same state every time,
// and the build produces one self-contained page.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { profiles, soak, type SoakOptions } from '../sim/scenario.ts';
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
  const r = soak(38667, { ...profiles.sparse, plantedBugs: { commitOldTermEntries: true }, reads: 'log', noopOnElection: false });
  assert.ok(r.violationStep !== null);
  let sim: Simulator | null = null;
  const again = soak(38667, { ...profiles.sparse, plantedBugs: { commitOldTermEntries: true }, reads: 'log', noopOnElection: false, haltAtStep: r.violationStep }, (s) => (sim = s));
  assert.equal(again.violation, r.violation, 'the violation fires before the halt at the same event');
  assert.equal((sim as unknown as Simulator).steps, r.violationStep);
});

test('every example shows what its label says: its bug caught, or a clean run that settles', () => {
  // The page's own list and options, read from its source: its seeds move whenever runs do.
  const app = readFileSync(new URL('../viz/app.js', import.meta.url), 'utf8');
  const part = (re: RegExp) => {
    const found = app.match(re);
    assert.ok(found, `viz/app.js has ${re}`);
    return found[0];
  };
  const source = [part(/const SERVICE_BUGS = .*?;\n/s), part(/const EXAMPLES = \[.*?\n\];/s), part(/function optionsFor\(.*?\n\}/s)].join('\n');
  const { EXAMPLES, optionsFor } = new Function('profiles', `${source}\nreturn { EXAMPLES, optionsFor };`)(profiles) as {
    EXAMPLES: { label: string; seed: number; profile: string; bug: string; reads: string }[];
    optionsFor: (cfg: object) => SoakOptions;
  };
  assert.ok(EXAMPLES.length >= 20, `${EXAMPLES.length} examples`);
  const shows = (e: { seed: number }) => {
    const r = soak(e.seed, optionsFor(e));
    return r.violation !== null || !r.settled;
  };
  for (const e of EXAMPLES) {
    assert.equal(shows(e), e.bug !== '', `${e.label}, seed ${e.seed}`);
    if (e.bug) assert.equal(shows({ ...e, bug: '' } as typeof e), false, `${e.label}, seed ${e.seed}, without its bug`);
  }
  // The link the README gives as an example.
  const link = readFileSync(new URL('../README.md', import.meta.url), 'utf8').match(/#seed=(\d+)&profile=(\w+)&bug=(\w+)/);
  assert.ok(link, 'the README has an example link');
  assert.equal(shows({ seed: Number(link[1]), profile: link[2], bug: link[3], reads: 'readIndex' } as typeof EXAMPLES[number]), true, link[0]);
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
