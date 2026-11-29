// Run many seeds and report safety violations and liveness failures.
// Usage: node scripts/soak.ts [--seeds N] [--from S] [--save]
import { readFileSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { soak, type SoakResult } from '../sim/scenario.ts';

const { values } = parseArgs({
  options: {
    seeds: { type: 'string', default: '1000' },
    from: { type: 'string', default: '1' },
    save: { type: 'boolean', default: false },
  },
});
const count = Number(values.seeds);
const from = Number(values.from);

const started = performance.now();
const bad: SoakResult[] = [];
let steps = 0;
let terms = 0;
for (let seed = from; seed < from + count; seed++) {
  const r = soak(seed);
  steps += r.steps;
  terms += r.termsWithLeader;
  if (r.violation || !r.settled) {
    bad.push(r);
    console.log(`FAIL seed ${seed}: ${r.violation ?? 'no stable leader after healing'}`);
  }
}
const secs = ((performance.now() - started) / 1000).toFixed(1);
console.log(
  `${count} seeds (${from}..${from + count - 1}), ${steps.toLocaleString()} events, ` +
    `${terms.toLocaleString()} elected terms checked, ${secs}s: ` +
    `${bad.filter((r) => r.violation).length} safety violations, ` +
    `${bad.filter((r) => !r.violation && !r.settled).length} liveness failures`,
);

if (values.save && bad.length > 0) {
  const file = new URL('../test/regressions/seeds.json', import.meta.url);
  const data = JSON.parse(readFileSync(file, 'utf8')) as { seeds: { seed: number; failure: string }[] };
  const known = new Set(data.seeds.map((s) => s.seed));
  for (const r of bad) {
    if (!known.has(r.seed)) data.seeds.push({ seed: r.seed, failure: r.violation ?? 'did not settle' });
  }
  writeFileSync(file, JSON.stringify(data, null, 2) + '\n');
  console.log(`saved ${bad.length} seed(s) to test/regressions/seeds.json`);
}

process.exitCode = bad.length > 0 ? 1 : 0;
