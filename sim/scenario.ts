import type { KvStore } from '../src/kv.ts';
import type { NodeView } from '../src/types.ts';
import { checkHistory } from './linearizability.ts';
import { InvariantViolation, Simulator, type SimOptions } from './simulator.ts';

export interface SoakOptions extends Omit<SimOptions, 'seed'> {
  /** Simulated time with faults running. */
  faultMs?: number;
  /** After faults stop, how long the cluster gets to elect a leader and catch everyone up. */
  settleMs?: number;
}

/**
 * Fault and traffic mixes the soak runs. `sparse` exists because steady traffic hides commit-rule
 * bugs: with a write in nearly every batch, a new leader's first commit almost always includes an
 * entry of its own term. Sparse writes and frequent faults open the figure 8 window.
 */
export const profiles = {
  default: {},
  sparse: {
    workload: { minIntervalMs: 50, maxIntervalMs: 600, clients: 1 },
    nemesis: { minIntervalMs: 50, maxIntervalMs: 600 },
  },
  /** Default traffic, two spare servers, and membership changes among the faults. */
  membership: {
    spares: 2,
    nemesis: { reconfigure: true },
  },
  /**
   * Lease reads against the worst clocks the bound allows: every clock 20% fast or 20% slow (each
   * node told the bound), where a slow leader's lease meets fast followers. Plus membership changes,
   * and bounces (a crash and immediate restart), so a server can come back inside a lease it granted.
   */
  lease: {
    reads: 'lease',
    clockDrift: 0.2,
    clockSpread: 'extremes',
    spares: 2,
    nemesis: { reconfigure: true, bounce: true },
  },
  /** The membership mix, with each added server caught up as a non-voting member first (4.2.1). */
  catchup: {
    spares: 2,
    catchUp: true,
    nemesis: { reconfigure: true },
  },
  /**
   * The lease mix plus leadership transfers (dissertation 3.10): a transfer's election is the one
   * that voters grant while still in contact with a leader, which is where it meets the lease.
   */
  transfer: {
    reads: 'lease',
    clockDrift: 0.2,
    clockSpread: 'extremes',
    spares: 2,
    nemesis: { reconfigure: true, bounce: true, transfer: true },
  },
  /**
   * The membership mix with follower reads (dissertation 6.4): clients send reads to any server,
   * and a follower asks the leader for a read index, then serves from its own state machine.
   */
  follower: {
    spares: 2,
    followerReads: true,
    nemesis: { reconfigure: true },
  },
  /**
   * Default traffic and faults, but a cut lets through messages already in flight when it starts,
   * so a reply sent before a partition can arrive during it. With the other profiles' cuts it
   * cannot, which kept `readStaleAcks` out of reach of random seeds once CheckQuorum was on.
   */
  inflight: {
    network: { inFlightCrossesCuts: true },
  },
  /**
   * The follower mix, with servers that apply what is committed a few entries at a time and later
   * (RaftConfig.applyPauses), so reads, snapshots, elections and membership changes all meet
   * servers whose state machines are behind what they know to be committed.
   */
  pauses: {
    spares: 2,
    followerReads: true,
    applyPauses: true,
    nemesis: { reconfigure: true },
  },
  /**
   * The pauses mix, with servers asked at random to snapshot at once (takeSnapshot), as an operator
   * does before a backup: wherever they are in applying, leading, following or catching up.
   */
  asked: {
    spares: 2,
    followerReads: true,
    applyPauses: true,
    nemesis: { reconfigure: true, snapshot: true },
  },
  /**
   * The asked mix, with servers that keep some of the entries that their snapshots cut
   * (RaftConfig.trailingEntries) and send those to a server that is only a little behind.
   */
  kept: {
    spares: 2,
    followerReads: true,
    applyPauses: true,
    trailingEntries: true,
    nemesis: { reconfigure: true, snapshot: true },
  },
  /**
   * The kept mix, with one server that applies slowly, and leaders asked to send it, or any other, their snapshot though it holds the
   * entries (offerSnapshot).
   */
  skips: {
    spares: 2,
    followerReads: true,
    applyPauses: true,
    trailingEntries: true,
    slowServer: true,
    nemesis: { reconfigure: true, snapshot: true, offer: true },
  },
} as const satisfies Record<string, SoakOptions>;

export type ProfileName = keyof typeof profiles;

export interface SoakResult {
  seed: number;
  /** Safety: an invariant broke, or replicas ended up disagreeing or missing a committed write. */
  violation: string | null;
  /** Event at which an invariant broke; null for no violation or one found after the run. */
  violationStep: number | null;
  /** Liveness: after healing, did every node agree on a leader and apply the whole log in time? */
  settled: boolean;
  steps: number;
  messages: number;
  proposals: number;
  committedWrites: number;
  crashes: number;
  powerFailures: number;
  blackouts: number;
  snapshotsTaken: number;
  /** Of those, how many an operator asked for (the asked profile). */
  snapshotsAsked: number;
  /** AppendEntries that began with entries the sender's snapshot had cut (the kept profile). */
  keptSent: number;
  snapshotsInstalled: number;
  /** Of those, how many covered only entries that the server knew to be committed (the skips profile). */
  snapshotsSkippedTo: number;
  /** Client operations in the history, those never answered, and reads answered. */
  clientOps: number;
  openOps: number;
  reads: number;
  /** The linearizability search ran out of budget on some key (not a pass, not a failure). */
  linearizabilityInconclusive: boolean;
  /** Client attempts after the first, and log entries a replica skipped as repeats. */
  retries: number;
  duplicatesSkipped: number;
  /** Configuration changes placed, and the voters at the end (null if it did not settle). */
  configChanges: number;
  /** Reads a leader answered on its lease, with no round trip. */
  leaseReads: number;
  /** Transfers accepted by a leader, TimeoutNow messages sent, and elections won after one. */
  transfers: number;
  timeoutNows: number;
  transferWins: number;
  /** Catch-ups begun, ended in a placed change, and given up. */
  catchUps: number;
  catchUpPromotions: number;
  catchUpAborts: number;
  /** Follower reads: ReadIndex requests sent to a leader, and reads served by a non-leader. */
  readIndexRequests: number;
  followerReads: number;
  /** Voters in the initial configuration. */
  voterCount: number;
  finalVoters: number[] | null;
  termsWithLeader: number;
  finalTerm: number;
  traceHash: number;
}

/**
 * Faults and client writes for `faultMs`; then heal, restart everyone, and require within
 * `settleMs` that one leader is agreed, a barrier write commits, and every replica applies
 * the whole log. Then compare replicas: identical stores, and every write that was ever
 * applied anywhere (so could have been acknowledged to a client) is present on all of them.
 */
export function soak(seed: number, opts: SoakOptions = {}, onSim?: (sim: Simulator) => void): SoakResult {
  const { faultMs = 20_000, settleMs = 5_000, ...simOpts } = opts;
  const sim = new Simulator({ ...simOpts, seed });
  onSim?.(sim);
  let violation: string | null = null;
  let violationStep: number | null = null;
  let settled = false;
  let finalVoters: number[] | null = null;
  try {
    sim.runUntil(faultMs);
    sim.quiesce();
    settled = settle(sim, settleMs);
    if (settled) {
      finalVoters = (sim.views()[sim.stableLeader() as number] as NodeView).voters.slice();
      violation = compareReplicas(sim, finalVoters);
    }
  } catch (err) {
    if (!(err instanceof InvariantViolation)) throw err;
    violation = err.message;
    violationStep = err.step;
  }
  const history = sim.clientHistory();
  const lin = checkHistory(history);
  if (violation === null && !lin.ok) {
    const n = history.filter((o) => o.key === lin.key).length;
    violation = `linearizability: no order of the ${n} operations on key ${lin.key} explains what clients saw`;
  }
  return {
    seed,
    violation,
    violationStep,
    settled,
    steps: sim.steps,
    messages: sim.messagesSent,
    proposals: sim.proposals,
    committedWrites: sim.committedIds.size,
    crashes: sim.crashes,
    powerFailures: sim.powerFailures,
    blackouts: sim.blackouts,
    snapshotsTaken: sim.snapshotsTaken,
    snapshotsAsked: sim.snapshotsAsked,
    keptSent: sim.keptSent,
    snapshotsInstalled: sim.snapshotsInstalled,
    snapshotsSkippedTo: sim.snapshotsSkippedTo,
    clientOps: lin.ops,
    openOps: lin.open,
    reads: history.filter((o) => o.kind === 'get' && o.ret !== null).length,
    linearizabilityInconclusive: lin.inconclusive,
    retries: sim.retries,
    duplicatesSkipped: sim.duplicatesSkipped,
    configChanges: sim.configChanges,
    leaseReads: sim.leaseReads,
    transfers: sim.transfers,
    timeoutNows: sim.timeoutNows,
    transferWins: sim.transferWins,
    catchUps: sim.catchUps,
    catchUpPromotions: sim.catchUpPromotions,
    catchUpAborts: sim.catchUpAborts,
    readIndexRequests: sim.readIndexRequests,
    followerReads: sim.followerReadsServed,
    voterCount: opts.nodeCount ?? 5,
    finalVoters,
    termsWithLeader: sim.checker.electionSafety.termsWithLeader,
    finalTerm: Math.max(...sim.views().map((v) => v.term)),
    traceHash: sim.traceHash,
  };
}

function settle(sim: Simulator, settleMs: number): boolean {
  const deadline = sim.now + settleMs;
  // A leader only commits entries from earlier terms once one of its own term commits
  // (section 5.4.2), so the cluster needs a fresh write before its whole log can commit.
  // Messages delayed from before the heal can still force an election that overwrites an
  // uncommitted barrier, so propose a new one whenever the leader's term changes.
  let barrierTerm = -1;
  while (sim.now < deadline) {
    sim.runFor(10);
    const leader = sim.stableLeader();
    if (leader === null) continue;
    const lv = sim.views()[leader] as NodeView;
    if (barrierTerm !== lv.term) {
      const id = `barrier.${lv.term}`;
      if (sim.propose(leader, { id, op: 'put', key: 'barrier', value: id })) barrierTerm = lv.term;
      continue;
    }
    if (lv.commitIndex !== lv.lastLogIndex) continue;
    // Servers removed from the configuration are no longer replicated to, and may lag forever.
    const views = sim.views();
    if (lv.voters.every((id) => views[id]?.lastApplied === lv.lastLogIndex)) return true;
  }
  return false;
}

/** Compares the final configuration's voters; servers outside it stop receiving entries. */
function compareReplicas(sim: Simulator, voters: readonly number[]): string | null {
  const first = voters[0] as number;
  const reference = sim.kv[first]?.fingerprint();
  for (const id of voters) {
    if (sim.kv[id]?.fingerprint() !== reference) {
      return `replica divergence: node ${id}'s store differs from node ${first}'s after settling`;
    }
    // Includes writes that reached the store through a snapshot rather than one by one.
    const applied = (sim.kv[id] as KvStore).appliedIds;
    for (const w of sim.committedIds) {
      if (!applied.has(w)) return `lost write: ${w} was applied somewhere but node ${id} never applied it`;
    }
  }
  return null;
}
