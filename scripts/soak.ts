// Run many seeds and report safety violations and liveness failures.
// Usage: node scripts/soak.ts [--seeds N] [--from S] [--profile default|sparse|membership|lease|transfer|catchup|follower|inflight|pauses|asked|kept|skips|all] [--save]
import { readFileSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { profiles, soak, type ProfileName, type SoakResult } from '../sim/scenario.ts';

const { values } = parseArgs({
  options: {
    seeds: { type: 'string', default: '1000' },
    from: { type: 'string', default: '1' },
    profile: { type: 'string', default: 'all' },
    save: { type: 'boolean', default: false },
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

const bad: Array<SoakResult & { profile: ProfileName }> = [];
for (const profile of names) {
  const started = performance.now();
  let steps = 0;
  let terms = 0;
  let writes = 0;
  let crashes = 0;
  let powerFailures = 0;
  let blackouts = 0;
  let snapshots = 0;
  let installs = 0;
  let ops = 0;
  let open = 0;
  let reads = 0;
  let inconclusive = 0;
  let retries = 0;
  let duplicates = 0;
  let configChanges = 0;
  let leaseReads = 0;
  let transfers = 0;
  let timeoutNows = 0;
  let transferWins = 0;
  let catchUps = 0;
  let promotions = 0;
  let aborts = 0;
  let readIndexRequests = 0;
  let followerReads = 0;
  let reconfigured = 0;
  let failures = 0;
  for (let seed = from; seed < from + count; seed++) {
    const r = soak(seed, profiles[profile]);
    steps += r.steps;
    terms += r.termsWithLeader;
    writes += r.committedWrites;
    crashes += r.crashes;
    powerFailures += r.powerFailures;
    blackouts += r.blackouts;
    snapshots += r.snapshotsTaken;
    installs += r.snapshotsInstalled;
    ops += r.clientOps;
    open += r.openOps;
    reads += r.reads;
    retries += r.retries;
    duplicates += r.duplicatesSkipped;
    configChanges += r.configChanges;
    leaseReads += r.leaseReads;
    transfers += r.transfers;
    timeoutNows += r.timeoutNows;
    transferWins += r.transferWins;
    catchUps += r.catchUps;
    promotions += r.catchUpPromotions;
    aborts += r.catchUpAborts;
    readIndexRequests += r.readIndexRequests;
    followerReads += r.followerReads;
    // Ended with voters other than the initial ones: at least one change committed and stuck.
    const initial = r.voterCount;
    if (r.finalVoters && r.finalVoters.join(',') !== Array.from({ length: initial }, (_, i) => i).join(',')) reconfigured++;
    if (r.linearizabilityInconclusive) {
      inconclusive++;
      console.log(`INCONCLUSIVE ${profile} seed ${seed}: linearizability search ran out of budget`);
    }
    if (r.violation || !r.settled) {
      failures++;
      bad.push({ ...r, profile });
      console.log(`FAIL ${profile} seed ${seed}: ${r.violation ?? 'did not settle after healing'}`);
    }
  }
  const secs = ((performance.now() - started) / 1000).toFixed(1);
  console.log(
    `[${profile}] ${count} seeds (${from}..${from + count - 1}) in ${secs}s: ` +
      `${steps.toLocaleString()} events, ${terms.toLocaleString()} elected terms, ` +
      `${writes.toLocaleString()} committed writes, ${crashes.toLocaleString()} crashes ` +
      `(${powerFailures.toLocaleString()} power failures), ${blackouts.toLocaleString()} blackouts, ` +
      `${snapshots.toLocaleString()} snapshots taken, ${installs.toLocaleString()} installed, ` +
      `${ops.toLocaleString()} client ops (${reads.toLocaleString()} reads answered, ${open.toLocaleString()} never answered, ` +
      `${retries.toLocaleString()} retries, ${duplicates.toLocaleString()} repeats skipped), ` +
      (leaseReads > 0 ? `${leaseReads.toLocaleString()} reads on a lease, ` : '') +
      (transfers > 0
        ? `${transfers.toLocaleString()} transfers (${timeoutNows.toLocaleString()} TimeoutNow sent, ${transferWins.toLocaleString()} won), `
        : '') +
      (catchUps > 0
        ? `${catchUps.toLocaleString()} catch-ups (${promotions.toLocaleString()} promoted, ${aborts.toLocaleString()} given up), `
        : '') +
      (readIndexRequests > 0
        ? `${followerReads.toLocaleString()} reads served by followers (${readIndexRequests.toLocaleString()} ReadIndex requests), `
        : '') +
      (configChanges > 0 ? `${configChanges.toLocaleString()} config changes placed (${reconfigured.toLocaleString()} runs ended with other voters), ` : '') +
      `${inconclusive} inconclusive; ` +
      `${failures} failing seed(s)`,
  );
}

if (values.save && bad.length > 0) {
  const file = new URL('../test/regressions/seeds.json', import.meta.url);
  const data = JSON.parse(readFileSync(file, 'utf8')) as {
    seeds: { seed: number; profile?: ProfileName; failure: string }[];
  };
  const known = new Set(data.seeds.map((s) => `${s.profile ?? 'default'}:${s.seed}`));
  for (const r of bad) {
    if (!known.has(`${r.profile}:${r.seed}`)) {
      data.seeds.push({ seed: r.seed, profile: r.profile, failure: r.violation ?? 'did not settle' });
    }
  }
  writeFileSync(file, JSON.stringify(data, null, 2) + '\n');
  console.log(`saved ${bad.length} seed(s) to test/regressions/seeds.json`);
}

process.exitCode = bad.length > 0 ? 1 : 0;
