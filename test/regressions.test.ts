import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { soak } from '../sim/scenario.ts';

interface Regression {
  seed: number;
  /** What failed when the seed was saved, kept for the record. */
  failure: string;
}

const file = new URL('./regressions/seeds.json', import.meta.url);
const { seeds } = JSON.parse(readFileSync(file, 'utf8')) as { seeds: Regression[] };

test(`replays ${seeds.length} saved failing seed(s)`, () => {
  for (const { seed, failure } of seeds) {
    const r = soak(seed);
    assert.equal(r.violation, null, `seed ${seed} (once: ${failure})`);
    assert.ok(r.settled, `seed ${seed} did not settle (once: ${failure})`);
  }
});
