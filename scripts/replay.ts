// Replay one seed with a full event trace.
// Usage: node scripts/replay.ts <seed> [--tail N] [--bug voteTwicePerTerm|countStaleVotes]
import { parseArgs } from 'node:util';
import { InvariantViolation, Simulator } from '../sim/simulator.ts';

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    tail: { type: 'string', default: '40' },
    bug: { type: 'string' },
    'fault-ms': { type: 'string', default: '20000' },
  },
});
const seed = Number(positionals[0]);
if (!Number.isInteger(seed)) {
  console.error('usage: node scripts/replay.ts <seed> [--tail N] [--bug name]');
  process.exit(2);
}

const sim = new Simulator({
  seed,
  traceLog: true,
  ...(values.bug ? { plantedBugs: { [values.bug]: true } } : {}),
});
let outcome = 'no violation';
try {
  sim.runUntil(Number(values['fault-ms']));
  sim.quiesce();
  sim.runFor(5_000);
  outcome = `no violation; stable leader: ${sim.stableLeader() ?? 'none'}`;
} catch (err) {
  if (!(err instanceof InvariantViolation)) throw err;
  outcome = err.message;
}

const trace = sim.trace ?? [];
const tail = Number(values.tail);
console.log(trace.slice(-tail).join('\n'));
console.log(`\n${trace.length} events; showing last ${Math.min(tail, trace.length)}`);
console.log(outcome);
for (const v of sim.views()) {
  console.log(`  node ${v.id}: ${v.role.padEnd(9)} term ${v.term} votedFor ${v.votedFor} leader ${v.leaderId}`);
}
