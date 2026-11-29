import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { profiles, soak, type ProfileName } from '../sim/scenario.ts';

interface Regression {
  seed: number;
  profile?: ProfileName;
  /** What failed when the seed was saved, kept for the record. */
  failure: string;
}

const file = new URL('./regressions/seeds.json', import.meta.url);
const { seeds } = JSON.parse(readFileSync(file, 'utf8')) as { seeds: Regression[] };

test(`replays ${seeds.length} saved failing seed(s)`, () => {
  for (const { seed, profile = 'default', failure } of seeds) {
    const r = soak(seed, profiles[profile]);
    assert.equal(r.violation, null, `${profile} seed ${seed} (once: ${failure})`);
    assert.ok(r.settled, `${profile} seed ${seed} did not settle (once: ${failure})`);
  }
});
