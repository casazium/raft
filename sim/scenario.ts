import { InvariantViolation, Simulator, type SimOptions } from './simulator.ts';

export interface SoakOptions extends Omit<SimOptions, 'seed'> {
  /** Simulated time with faults running. */
  faultMs?: number;
  /** After faults stop, how long the cluster gets to agree on a leader. */
  settleMs?: number;
}

export interface SoakResult {
  seed: number;
  /** Safety: an invariant broke. */
  violation: string | null;
  /** Liveness: after healing, did every node agree on one leader in time? */
  settled: boolean;
  steps: number;
  messages: number;
  termsWithLeader: number;
  finalTerm: number;
  traceHash: number;
}

/** Faults for `faultMs`, then heal and require a stable leader within `settleMs`. */
export function soak(seed: number, opts: SoakOptions = {}): SoakResult {
  const { faultMs = 20_000, settleMs = 5_000, ...simOpts } = opts;
  const sim = new Simulator({ ...simOpts, seed });
  let violation: string | null = null;
  let settled = false;
  try {
    sim.runUntil(faultMs);
    sim.quiesce();
    const deadline = sim.now + settleMs;
    while (sim.now < deadline) {
      sim.runFor(10);
      if (sim.stableLeader() !== null) {
        settled = true;
        break;
      }
    }
  } catch (err) {
    if (!(err instanceof InvariantViolation)) throw err;
    violation = err.message;
  }
  return {
    seed,
    violation,
    settled,
    steps: sim.steps,
    messages: sim.messagesSent,
    termsWithLeader: sim.checker.electionSafety.termsWithLeader,
    finalTerm: Math.max(...sim.views().map((v) => v.term)),
    traceHash: sim.traceHash,
  };
}
