import assert from 'node:assert/strict';
import { test } from 'node:test';
import { profiles, soak, type ProfileName } from '../sim/scenario.ts';

// A short soak on every test run. The phase gate runs thousands more with `npm run soak`.
for (const profile of Object.keys(profiles) as ProfileName[]) {
  test(`all invariants hold, replicas converge and client histories are linearizable across 200 seeds (${profile} profile)`, () => {
    const failures: string[] = [];
    let writes = 0;
    let crashes = 0;
    let powerFailures = 0;
    let blackouts = 0;
    let installs = 0;
    let reads = 0;
    let retries = 0;
    let duplicates = 0;
    let inconclusive = 0;
    for (let seed = 1; seed <= 200; seed++) {
      const r = soak(seed, profiles[profile]);
      if (r.violation) failures.push(r.violation);
      else if (!r.settled) failures.push(`seed ${seed}: did not settle after healing`);
      writes += r.committedWrites;
      crashes += r.crashes;
      powerFailures += r.powerFailures;
      blackouts += r.blackouts;
      installs += r.snapshotsInstalled;
      reads += r.reads;
      retries += r.retries;
      duplicates += r.duplicatesSkipped;
      if (r.linearizabilityInconclusive) inconclusive++;
    }
    assert.equal(inconclusive, 0, 'every client history was checked to completion');
    assert.deepEqual(failures, []);
    assert.ok(
      writes > 0 && crashes > 0 && powerFailures > 0 && blackouts > 0 && installs > 0 && reads > 0 && retries > 0 && duplicates > 0,
      'the soak should exercise writes, reads, crashes, power failures, blackouts, snapshot installs, retries and dedup',
    );
  });
}
