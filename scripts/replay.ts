// Replay one seed with a full event trace.
// Usage: node scripts/replay.ts <seed> [--profile default|sparse] [--bug name] [--reads readIndex|log] [--classic] [--tail N]
import { parseArgs } from 'node:util';
import type { PlantedBugs } from '../src/node.ts';
import { profiles, soak, type ProfileName } from '../sim/scenario.ts';
import { Simulator, type ServiceBugs } from '../sim/simulator.ts';

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    tail: { type: 'string', default: '40' },
    profile: { type: 'string', default: 'default' },
    bug: { type: 'string' },
    /** 'log': run as before ReadIndex, with reads as log entries and no leader no-op. */
    reads: { type: 'string', default: 'readIndex' },
    /** Elections without PreVote or CheckQuorum, as before they existed. */
    classic: { type: 'boolean', default: false },
  },
});
const seed = Number(positionals[0]);
const profile = values.profile as ProfileName;
if (!Number.isInteger(seed) || !(profile in profiles)) {
  console.error('usage: node scripts/replay.ts <seed> [--profile default|sparse] [--bug name] [--reads readIndex|log] [--classic] [--tail N]');
  process.exit(2);
}
const serviceBugNames = ['localReads', 'ackOnPlacement', 'ackByIndex', 'noDedup', 'sessionsNotInSnapshot'];
const bug = values.bug ? { [values.bug]: true } : undefined;
const isService = values.bug !== undefined && serviceBugNames.includes(values.bug);
const opts = {
  ...profiles[profile],
  ...(values.reads === 'log' ? { reads: 'log', noopOnElection: false } as const : {}),
  ...(values.classic ? { preVote: false, checkQuorum: false } : {}),
  ...(bug && !isService ? { plantedBugs: bug as PlantedBugs } : {}),
  ...(bug && isService ? { serviceBugs: bug as ServiceBugs } : {}),
};

// The soak gives the verdict; a second, traced simulator with identical options gives the
// events. Same seed and options means the same run, which the trace hashes confirm.
const result = soak(seed, opts);
const sim = new Simulator({ ...opts, seed, traceLog: true });
try {
  sim.runUntil(20_000);
  sim.quiesce();
  sim.runFor(5_000);
} catch {
  // The violation is reported from the soak result below.
}

const trace = sim.trace ?? [];
const tail = Number(values.tail);
console.log(trace.slice(-tail).join('\n'));
console.log(`\n${trace.length} events; showing last ${Math.min(tail, trace.length)}`);
console.log(result.violation ?? (result.settled ? 'no violation; settled' : 'no violation; DID NOT SETTLE'));
for (const v of sim.views()) {
  console.log(
    `  node ${v.id}: ${sim.isUp(v.id) ? 'up  ' : 'DOWN'} ${v.role.padEnd(9)} term ${v.term} ` +
      `log ${v.lastLogIndex} commit ${v.commitIndex} applied ${v.lastApplied} leader ${v.leaderId}`,
  );
}
