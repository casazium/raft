// Record runs at each node's boundary (sim/recording.ts), check every recording replays, and report
// their size. With --out, write one gzipped JSON-lines file per run: its node incarnations one after
// another, each starting at its "new" line.
// Usage: node scripts/record.ts [--seeds N] [--from S] [--profile NAME|all] [--bug NAME] [--out DIR]
import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { gzipSync } from 'node:zlib';
import { replay } from '../sim/recording.ts';
import { profiles, soak, type ProfileName } from '../sim/scenario.ts';
import type { Simulator } from '../sim/simulator.ts';

const { values } = parseArgs({
  options: {
    seeds: { type: 'string', default: '10' },
    from: { type: 'string', default: '1' },
    profile: { type: 'string', default: 'all' },
    bug: { type: 'string' },
    out: { type: 'string' },
  },
});
const count = Number(values.seeds);
const from = Number(values.from);
const names = (values.profile === 'all' ? Object.keys(profiles) : [values.profile]) as ProfileName[];
for (const n of names) {
  if (!(n in profiles)) {
    console.error(`unknown profile ${n}; known: ${Object.keys(profiles).join(', ')}`);
    process.exit(2);
  }
}
const mb = (b: number) => (b / 1e6).toFixed(1);

for (const profile of names) {
  const started = performance.now();
  let incarnations = 0;
  let lines = 0;
  let raw = 0;
  let gz = 0;
  let violations = 0;
  const byKind = new Map<string, number>();
  const dir = values.out === undefined ? null : join(values.out, values.bug ? `${profile}-${values.bug}` : profile);
  if (dir) mkdirSync(dir, { recursive: true });
  for (let seed = from; seed < from + count; seed++) {
    let sim!: Simulator;
    const r = soak(seed, { ...profiles[profile], recordNodes: true, ...(values.bug ? { plantedBugs: { [values.bug]: true } } : {}) }, (s) => (sim = s));
    if (r.violation !== null) violations++;
    const all: string[] = [];
    for (const rec of sim.recordings) {
      lines += replay(rec.lines);
      incarnations++;
      for (const l of rec.lines) {
        const kind = l.slice(2, l.indexOf('"', 2));
        byKind.set(kind, (byKind.get(kind) ?? 0) + l.length + 1);
        all.push(l);
      }
    }
    const text = `${all.join('\n')}\n`;
    raw += Buffer.byteLength(text);
    const z = gzipSync(text);
    gz += z.length;
    if (dir) writeFileSync(join(dir, `${seed}.jsonl.gz`), z);
  }
  const kinds = [...byKind].sort((a, b) => b[1] - a[1]).map(([k, b]) => `${k} ${((100 * b) / raw).toFixed(0)}%`).join(', ');
  console.log(
    `${profile}${values.bug ? ` +${values.bug}` : ''}: ${count} seeds replayed, ${violations} with a violation; ` +
      `${incarnations} incarnations, ${lines} lines; ${mb(raw)} MB raw, ${mb(gz)} MB gzipped ` +
      `(${mb(raw / count)} / ${mb(gz / count)} per seed); ${((performance.now() - started) / 1000).toFixed(1)} s`,
  );
  console.log(`  bytes by kind: ${kinds}`);
}
