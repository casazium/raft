// Each planted bug must be caught by the invariant it breaks. A checker that never fires
// proves nothing; these tests show each one can.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { PlantedBugs } from '../src/node.ts';
import { profiles, soak, type ProfileName, type SoakOptions } from '../sim/scenario.ts';
import { InvariantViolation, Simulator, type ServiceBugs } from '../sim/simulator.ts';
import type { NodeId } from '../src/types.ts';

/**
 * How the cluster ran before ReadIndex: reads as log entries, and no empty entry on election.
 * Measured, the forgotten vote is not caught in 2,000 sparse seeds of the current defaults, but is
 * in this mode. The rule it breaks must hold either way.
 */
const preReadIndex = { reads: 'log', noopOnElection: false } as const;

function firstViolation(plantedBugs: PlantedBugs, profile: ProfileName = 'default', maxSeeds = 2_000, extra: SoakOptions = {}): string {
  for (let seed = 1; seed <= maxSeeds; seed++) {
    const r = soak(seed, { ...profiles[profile], ...extra, plantedBugs });
    if (r.violation) return r.violation;
  }
  assert.fail(`planted bug survived ${maxSeeds} seeds (${profile} profile)`);
}

test('voting twice in one term breaks election safety', () => {
  assert.match(firstViolation({ voteTwicePerTerm: true }), /election safety/);
});

test('counting votes from an earlier term is caught', () => {
  // Needs two split elections in a row plus a reply delayed across them: rare per seed.
  // Sparse finds it sooner: sparse seed 1045 since PreVote and CheckQuorum (353 before them), and
  // none in 2,000 default seeds. With pipelining the first catch moved to 3177, and since a gap is
  // held only from a leader already matched, to 1285 (8 of 20,000). So this checks it.
  assert.match(soak(1285, { ...profiles.sparse, plantedBugs: { countStaleVotes: true } }).violation ?? '', /election safety|leader completeness/);
  assert.equal(soak(1285, profiles.sparse).violation, null, 'the same seed is clean without the bug');
});

test('skipping the prevLogIndex check breaks log matching or state machine safety', () => {
  assert.match(firstViolation({ skipPrevLogCheck: true }), /log matching|state machine safety/);
});

test('committing an old-term entry by counting replicas (figure 8) breaks leader completeness', () => {
  // Steady traffic hides this bug, so it is hunted with sparse writes and frequent faults, and
  // without the leader's no-op, which closes the window. When found in Phase 2 (sparse seed 1031)
  // the trace showed the textbook case: a term-31 leader committed a term-26 entry, then a node
  // holding a term-27 entry at that index won term 38 and overwrote it. Since dissertation 4.2.3
  // (followers in contact with a leader ignore vote requests) there are fewer elections, and the
  // first catch moved from sparse seed 438 to 9863, and with PreVote (fewer elections still) to
  // 18018, traced: leader 1 (term 10) commits index 10, a term-1 entry, by counting replicas; node 3,
  // holding a term-4 entry there, wins term 11 without it. With pipelining (on by default since),
  // none in 120,000 seeds of that mix; with reads as log entries as well, the first catch is 91008:
  // index 29 commits in term 11 under the bug, and leader 0 of term 13 lacks it. Found by
  // searching 91,008 seeds. Since a gap is held only from a leader already matched, the first is
  // 38667 (5 of 120,000), not traced. So this checks that seed. If it moves, search from 1 again.
  const opts = { ...profiles.sparse, ...preReadIndex };
  assert.match(soak(38667, { ...opts, plantedBugs: { commitOldTermEntries: true } }).violation ?? '', /leader completeness/);
  assert.equal(soak(38667, opts).violation, null, 'the same seed is clean without the bug');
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
  // Needs a node to vote, restart, and be asked again in the same term: rare per seed. First caught
  // at sparse seed 152 under membership changes; PreVote makes real elections rarer still (a vote is
  // only asked for once a majority has said it would give one), and the first catch moved to 9638,
  // and with pipelining to 4913 (1 of 60,000). Since a gap is held only from a leader already
  // matched it is 22844 (1 of 120,000). So this checks that seed. If it moves, search from 1 again.
  const opts = { ...profiles.sparse, ...preReadIndex };
  assert.match(soak(22844, { ...opts, plantedBugs: { forgetVoteOnRestart: true } }).violation ?? '', /election safety/);
  assert.equal(soak(22844, opts).violation, null, 'the same seed is clean without the bug');
});

// --- Phase 4: snapshots ---------------------------------------------------------

test('installing a snapshot older than the commit point rolls commitIndex back', () => {
  assert.match(firstViolation({ installStaleSnapshot: true }), /commitIndex went backwards/);
});

test('labelling a snapshot with the wrong term is caught against the committed log', () => {
  assert.match(firstViolation({ snapshotWrongTerm: true }), /snapshot: .* labels its snapshot/);
});

test('discarding acknowledged entries on InstallSnapshot strands the follower', () => {
  // Figure 13 rule 6 exists for this. A late, duplicated snapshot wipes entries the follower already
  // acknowledged; the leader's matchIndex says it has them, nextIndex never goes back, and the
  // follower refuses every AppendEntries from then on. It shows as a liveness failure, not a safety
  // one. Traced at default seed 467 before client sessions: node 0 lost index 124 and the leader kept
  // sending from 125. First caught at default seed 27 after membership changes (4.2.3), and at 54
  // (never settles) since PreVote and CheckQuorum. By 5b88d29 it was rare in every profile tried
  // (0 to 3 of seeds 1-3,000), and since a gap is held only from a leader already matched it still
  // is: none in 3,000 default seeds, 3 of 3,000 inflight. So this checks the first of those.
  const r = soak(281, { ...profiles.inflight, plantedBugs: { discardLogOnInstall: true } });
  assert.deepEqual([r.violation, r.settled], [null, false], 'a follower never catches up');
  const clean = soak(281, profiles.inflight);
  assert.deepEqual([clean.violation, clean.settled], [null, true], 'the same seed settles without the bug');
});

// --- ReadIndex (dissertation section 6.4) ----------------------------------------------
// Each is caught by the simulator's read freshness check: a read served from a state machine that
// has not applied every index committed before the read arrived.

const faultFreeRaft = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

const readCases: Array<{ bug: keyof PlantedBugs; why: string }> = [
  { bug: 'readBeforeTermCommit', why: 'a new leader’s commitIndex can lag what its predecessor committed' },
  { bug: 'readWithoutQuorum', why: 'a deposed leader still answers from its old state' },
];

for (const { bug, why } of readCases) {
  test(`${bug} serves a stale read: ${why}`, () => {
    for (const profile of ['default', 'sparse'] as const) assert.match(firstViolation({ [bug]: true }, profile), /^seed \d+, .*read freshness:/);
  });

  test(`control: ${bug} is harmless with one stable leader and no faults`, () => {
    for (let seed = 1; seed <= 50; seed++) assert.equal(soak(seed, { ...faultFreeRaft, plantedBugs: { [bug]: true } }).violation, null, `seed ${seed}`);
  });
}

test('readStaleAcks serves a stale read', () => {
  // Traced at seed 852: leader 0 is cut off with node 1, the other three elect node 2, which
  // commits. The cut heals, and a reply node 3 sent before the cut, at round 5, reaches 0 before
  // anything of term 2 does. The bug counts it as answering the current round. Over 10,000 default
  // seeds with PreVote and CheckQuorum off it is caught 4 times (417, 852, 2036, 9665); PreVote
  // alone, once (5552); CheckQuorum alone and both, none. Why CheckQuorum: see the next test.
  // With pipelining, both off: once in 10,000 (5972); with shared read rounds too, once (5107);
  // since a gap is held only from a leader already matched, 5 of 50,000 (15333 first); since a
  // snapshot is kept from its first piece, 4 of 40,000 (10916 first).
  // None traced.
  const classic = { preVote: false, checkQuorum: false } as const;
  const r = soak(10916, { ...classic, plantedBugs: { readStaleAcks: true } });
  assert.match(r.violation ?? '', /read freshness:/);
  assert.equal(soak(10916, classic).violation, null, 'the same seed is clean without the bug');
});

/**
 * Five servers, PreVote and CheckQuorum on, no random faults. Cut the leader off with one
 * follower, and send the last replies two of the others make to it on the slow path (`delays`).
 * Their links into the leader stay up, so those replies arrive. Returns the violation, if any.
 */
function slowRepliesAcrossCut(seed: number, delays: readonly number[], bugs?: PlantedBugs): string | null {
  const sim = new Simulator({
    seed,
    nemesis: false,
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
    ...(bugs ? { plantedBugs: bugs } : {}),
  });
  try {
    while (sim.stableLeader() === null) sim.runFor(5);
    sim.runFor(500);
    const leader = sim.stableLeader() as NodeId;
    const [partner, ...rest] = sim.ids.filter((i) => i !== leader) as [NodeId, ...NodeId[]];
    const slow = rest.slice(0, delays.length);
    const net = sim.network;
    const plan = net.plan.bind(net);
    const arrives = new Map<NodeId, number>();
    // The next message each slow server sends the leader takes its delay; every other send is as usual.
    net.plan = (from, to) => {
      const k = slow.indexOf(from);
      if (to !== leader || k < 0 || arrives.has(from)) return plan(from, to);
      arrives.set(from, sim.now + (delays[k] as number));
      return [delays[k] as number];
    };
    while (arrives.size < slow.length) sim.step();
    for (const a of [leader, partner]) {
      for (const b of rest) {
        net.cut(a, b);
        if (!(a === leader && slow.includes(b))) net.cut(b, a);
      }
    }
    sim.runFor(Math.max(...delays) + 500);
    return null;
  } catch (err) {
    if (err instanceof InvariantViolation) return err.message;
    throw err;
  }
}

test('readStaleAcks with PreVote and CheckQuorum on: two slow replies line it up', () => {
  // Traced, with pipelining and shared read rounds. Leader 1 is cut off with node 0 at about 717 ms.
  // Node 2's slow reply arrives at 916 and, with node 0's, carries 1 through its quorum check at
  // 940, where it would otherwise step down. Meanwhile node 4 wins term 2 at 919 and commits index 19
  // at 942. A client reads on 1 at 959, and node 3's slow reply, sent before the cut, lands at 1,001
  // and confirms that read under the bug.
  // Without CheckQuorum one slow reply after a heal is enough, since the cut-off leader never steps
  // down. With it, a cut-off leader is gone within two checks, 300 ms, and by default the
  // simulator's cuts drop messages still in flight. So it takes a cut that leaves links into the
  // leader up, plus two slow replies. Searched over seeds 1-20 here, before pipelining: one slow
  // reply, 0 of 920 delays caught it; two, 1 of 3,800 (seed 13, 200/300); three, 0 of 4,380. With
  // pipelining, two: 2 of 3,740 (seed 13, 150/250 and 150/300). With shared read rounds too, two:
  // 0 of 3,740 over seeds 1-20, and 7 of 7,480 over seeds 21-60 (seeds 25, 39 and 54).
  assert.match(slowRepliesAcrossCut(25, [200, 300], { readStaleAcks: true }) ?? '', /read freshness: node 1 served read #14/);
  assert.equal(slowRepliesAcrossCut(25, [200, 300]), null, 'the same run is clean without the bug');
});

test('readStaleAcks is found by random faults once in-flight messages cross cuts: inflight seed 2717', () => {
  // inflight is the default mix with that one change. Caught at seeds 877 and 6190 of 10,000,
  // against none in 26,000 default seeds; with pipelining, 5 of 10,000 (38, 1318, 2089, 5390, 8230);
  // with shared read rounds too, 3 (223, 3634, 4529). With snapshots in pieces, none in 10,000 and 3
  // in 20,000 (11118, 17145, 19440): fewer, but too few either way to call the rate changed. Since
  // a gap is held only from a leader already matched, 5 in 20,000 (2717 first).
  assert.match(soak(2717, { ...profiles.inflight, plantedBugs: { readStaleAcks: true } }).violation ?? '', /read freshness/);
  assert.equal(soak(2717, profiles.inflight).violation, null, 'the same seed is clean without the bug');
});

// --- Membership changes (dissertation chapter 4) ------------------------------------------
// Hunted under the membership profile: two spare servers and a leader asked to add or remove one.

/** Membership changes and nothing else: no network faults, no crashes. */
const changesOnly = { spares: 2, nemesis: { reconfigure: true, reconfigureOnly: true }, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

test('changing two servers at once lets two majorities miss each other', () => {
  // The fault asks for a two-server change a quarter of the time; a correct leader refuses.
  assert.match(firstViolation({ multiServerChange: true }, 'membership'), /state machine safety|leader completeness|election safety|committed/);
});

test('control: two-server changes are harmless without faults', () => {
  for (let seed = 1; seed <= 50; seed++) assert.equal(soak(seed, { ...changesOnly, plantedBugs: { multiServerChange: true } }).violation, null, `seed ${seed}`);
});

test('changing the configuration before committing an entry of the term breaks leader completeness', () => {
  // The bug in Ongaro's 2015 raft-dev errata. Not found in 2,000 membership seeds (the no-op commits
  // within a round trip, closing the window) nor in 3,000 without the no-op; found with faults every
  // 30-300 ms and sparse writes. With pipelining, first caught at 8923, and since a gap is held only
  // from a leader already matched at 44008 (2 of 120,000; before, 2 of 60,000). Neither traced. Traced at
  // 1787, the seed before pipelining (2093 before PreVote and CheckQuorum): leader 4 (term 4), isolated, places {0,1,2,4,5} at index 13 and it never commits.
  // Leader 1 (term 5), before committing anything of its own term, places {0,1,4} at index 13 and
  // commits it; entries through 16 commit in term 6. A partition then leaves 4 with 2, 3, 5 and 6,
  // and 4 wins term 7 on its own uncommitted configuration (votes from 2 and 5), lacking index 16.
  const opts = {
    spares: 2,
    noopOnElection: false,
    nemesis: { reconfigure: true, minIntervalMs: 30, maxIntervalMs: 300 },
    workload: { minIntervalMs: 50, maxIntervalMs: 600, clients: 1 },
  } as const;
  assert.match(soak(44008, { ...opts, plantedBugs: { changeBeforeTermCommit: true } }).violation ?? '', /leader completeness/);
  assert.equal(soak(44008, opts).violation, null, 'the same seed is clean without the bug');
});

test('a snapshot without its configuration sends a restored server back to the initial one', () => {
  assert.match(firstViolation({ snapshotDropsConfig: true }, 'membership'), /leader completeness|state machine safety|election safety|committed/);
});

test('control: snapshotDropsConfig is harmless when nothing is compacted', () => {
  // It needs no fault: a snapshot after a change is enough. So the control turns off snapshots.
  for (let seed = 1; seed <= 50; seed++) {
    assert.equal(soak(seed, { ...changesOnly, timings: { snapshotThreshold: 0 }, plantedBugs: { snapshotDropsConfig: true } }).violation, null, `seed ${seed}`);
  }
});

test('counting votes from servers outside the configuration elects a leader without a real majority', () => {
  assert.match(firstViolation({ countNonVoterVotes: true }, 'membership'), /leader completeness|election safety|state machine safety|committed/);
});

test('control: countNonVoterVotes is harmless when every server is a voter', () => {
  // It needs no fault either, only a server outside the configuration, so the control has none.
  for (let seed = 1; seed <= 50; seed++) assert.equal(soak(seed, { plantedBugs: { countNonVoterVotes: true } }).violation, null, `seed ${seed}`);
});

// --- Client-facing bugs: the service layer and the state machine ---------------------
// None of these touch RaftNode, so every Raft invariant still holds; what goes wrong is what
// clients were told, or what the replicas' state machines did with a retried command.

function firstServiceViolation(serviceBugs: ServiceBugs, profile: ProfileName = 'default'): string {
  for (let seed = 1; seed <= 2_000; seed++) {
    const r = soak(seed, { ...profiles[profile], serviceBugs });
    if (r.violation) return r.violation;
  }
  assert.fail(`service bug survived 2000 seeds (${profile} profile)`);
}

const faultFree = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

const serviceCases: Array<{ bug: keyof ServiceBugs; profiles: ProfileName[]; caught: RegExp; why: string }> = [
  { bug: 'localReads', profiles: ['default', 'sparse'], caught: /^linearizability:/, why: 'a deposed leader serves a stale read' },
  { bug: 'ackOnPlacement', profiles: ['default', 'sparse'], caught: /^linearizability:/, why: 'an acknowledged write is later overwritten' },
  // Sparse runs one client, so the entry at a client's index is always one of its own attempts.
  { bug: 'ackByIndex', profiles: ['default'], caught: /^linearizability:/, why: "a client is answered for another client's entry" },
  { bug: 'noDedup', profiles: ['default', 'sparse'], caught: /^linearizability:/, why: 'a retried append is applied twice' },
  {
    bug: 'sessionsNotInSnapshot',
    profiles: ['default', 'sparse'],
    caught: /^replica divergence:|^linearizability:/,
    why: 'a replica restored from a snapshot re-applies a repeat the others skipped',
  },
];

for (const { bug, profiles: which, caught, why } of serviceCases) {
  test(`${bug} is caught under faults: ${why}`, () => {
    for (const profile of which) assert.match(firstServiceViolation({ [bug]: true }, profile), caught);
  });

  test(`control: ${bug} is harmless with one stable leader and no faults`, () => {
    // Shows the faults expose these bugs, and the checker does not flag correct histories.
    for (let seed = 1; seed <= 50; seed++) {
      assert.equal(soak(seed, { ...faultFree, serviceBugs: { [bug]: true } }).violation, null, `seed ${seed}`);
    }
  });
}

// --- PreVote and CheckQuorum (dissertation 9.6, 6.2) --------------------------------------
// preVoteBumpsTerm breaks no safety rule; test/prevote.test.ts catches it by the disruption it causes.

test('taking a majority of pre-votes as an election win breaks election safety', () => {
  // Pre-votes are not exclusive: two servers can each collect a majority for the same term.
  assert.match(firstViolation({ preVoteElects: true }), /election safety/);
});

test('a CheckQuorum that never forgets a reply leaves a cut-off leader leading', () => {
  // Caught by the simulator's own count of replies delivered, not the node's.
  assert.match(firstViolation({ checkQuorumNeverResets: true }), /stale leader/);
});

test('control: a leader cut off without CheckQuorum is not held to it', () => {
  for (let seed = 1; seed <= 50; seed++) assert.equal(soak(seed, { checkQuorum: false }).violation, null, `seed ${seed}`);
});
