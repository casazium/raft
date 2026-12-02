// Each planted bug must be caught by the invariant it breaks. A checker that never fires
// proves nothing; these tests show each one can.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { PlantedBugs } from '../src/node.ts';
import { profiles, soak, type ProfileName } from '../sim/scenario.ts';

function firstViolation(plantedBugs: PlantedBugs, profile: ProfileName = 'default', maxSeeds = 2_000): string {
  for (let seed = 1; seed <= maxSeeds; seed++) {
    const r = soak(seed, { ...profiles[profile], plantedBugs });
    if (r.violation) return r.violation;
  }
  assert.fail(`planted bug survived ${maxSeeds} seeds (${profile} profile)`);
}

test('voting twice in one term breaks election safety', () => {
  assert.match(firstViolation({ voteTwicePerTerm: true }), /election safety/);
});

test('counting votes from an earlier term is caught', () => {
  // Needs two split elections in a row plus a reply delayed across them: rare per seed.
  assert.match(firstViolation({ countStaleVotes: true }), /election safety|leader completeness/);
});

test('skipping the prevLogIndex check breaks log matching or state machine safety', () => {
  assert.match(firstViolation({ skipPrevLogCheck: true }), /log matching|state machine safety/);
});

test('committing an old-term entry by counting replicas (figure 8) breaks leader completeness', () => {
  // Steady traffic hides this bug, so it is hunted with sparse writes and frequent faults.
  // When found in Phase 2 (sparse seed 1031) the trace showed the textbook case: a term-31 leader
  // committed a term-26 entry, then a node holding a term-27 entry at that index won term 38 and
  // overwrote it. Seed numbers drift whenever the fault mix changes; since Phase 3 it is seed 238.
  assert.match(firstViolation({ commitOldTermEntries: true }, 'sparse', 3_000), /leader completeness/);
});

test('replying before the vote or entries are synced is caught once disks can lose writes', () => {
  assert.match(firstViolation({ lazySync: true }), /leader completeness|election safety/);
});

test('control: the same lazySync bug goes unseen when crashes never lose unsynced writes', () => {
  // Shows the lossy disk is what catches it, not some other fault.
  for (let seed = 1; seed <= 300; seed++) {
    const r = soak(seed, { nemesis: { powerFailures: false }, plantedBugs: { lazySync: true } });
    assert.equal(r.violation, null, `seed ${seed}`);
  }
});

test('forgetting votedFor across a restart breaks election safety', () => {
  // Needs a node to vote, restart, and be asked again in the same term: rare per seed.
  assert.match(firstViolation({ forgetVoteOnRestart: true }, 'sparse'), /election safety/);
});
