import type { NodeId } from '../src/types.ts';
import type { Rng } from '../src/rng.ts';
import type { CrashMode } from './disk.ts';
import type { Network } from './network.ts';

export interface NemesisOptions {
  minIntervalMs: number;
  maxIntervalMs: number;
  maxDropRate: number;
  /** Upper bound for a latency spike: the share of messages sent down the slow path. */
  maxLongDelayRate: number;
  /** Crash and restart nodes. */
  crashes: boolean;
  /** Let crashes be power failures, which lose unsynced writes, and allow blackouts. */
  powerFailures: boolean;
  /** Most nodes down at once; defaults to a minority. */
  maxDown?: number;
  /** Ask the leader to add or remove servers (dissertation chapter 4). */
  reconfigure?: boolean;
  /** Membership changes and nothing else: no network faults or crashes. For control runs. */
  reconfigureOnly?: boolean;
  /**
   * Also crash a node and restart it at once (a process restart), so a server can come back while
   * the lease it helped grant is still running. Needs `crashes`.
   */
  bounce?: boolean;
  /** Ask the leader to hand leadership to another voter (dissertation 3.10). */
  transfer?: boolean;
  /** Ask a server to snapshot at once, as an operator does before a backup. */
  snapshot?: boolean;
  /** Ask a leader to send another server its snapshot, whether or not that one holds the entries. */
  offer?: boolean;
}

/** What the nemesis can break. The simulator implements it. */
export interface FaultTarget {
  readonly network: Network;
  readonly ids: readonly NodeId[];
  isUp(id: NodeId): boolean;
  leaders(): NodeId[];
  crash(id: NodeId, mode: CrashMode): number;
  restart(id: NodeId): void;
  blackout(): void;
  reconfigure(rng: Rng): string;
  transfer(rng: Rng): string;
  askSnapshot(rng: Rng): string;
  offerSnapshot(rng: Rng): string;
}

export const defaultNemesis: NemesisOptions = {
  minIntervalMs: 200,
  maxIntervalMs: 2000,
  maxDropRate: 0.3,
  maxLongDelayRate: 0.5,
  crashes: true,
  powerFailures: true,
};

/** Picks a random fault and applies it to the network. Returns a description for the trace. */
export class Nemesis {
  readonly options: NemesisOptions;
  private readonly rng: Rng;

  constructor(rng: Rng, options: NemesisOptions) {
    this.rng = rng;
    this.options = options;
  }

  nextDelay(): number {
    return this.rng.int(this.options.minIntervalMs, this.options.maxIntervalMs);
  }

  act(target: FaultTarget): string {
    const { network, ids } = target;
    const base = this.options.crashes ? 15 : 10;
    if (this.options.reconfigureOnly) return target.reconfigure(this.rng);
    const extra = this.options.reconfigure ? 5 : 0;
    const bounce = this.options.bounce && this.options.crashes ? 3 : 0;
    const transfer = this.options.transfer ? 4 : 0;
    const snapshot = this.options.snapshot ? 8 : 0;
    const offer = this.options.offer ? 16 : 0;
    const roll = this.rng.int(0, base + extra + bounce + transfer + snapshot + offer);
    if (roll > base + extra + bounce + transfer + snapshot) return target.offerSnapshot(this.rng);
    if (roll > base + extra + bounce + transfer) return target.askSnapshot(this.rng);
    if (roll > base + extra + bounce) return target.transfer(this.rng);
    if (roll > base + extra) {
      const live = ids.filter((i) => target.isUp(i));
      const victim = this.rng.pick(live);
      target.crash(victim, 'process');
      target.restart(victim);
      return `bounce ${victim}`;
    }
    if (roll > base) return target.reconfigure(this.rng);
    if (roll < 3) {
      network.heal();
      return 'heal';
    }
    if (roll < 5) {
      const shuffled = this.rng.shuffle(ids);
      const k = this.rng.int(1, ids.length - 1);
      const groups = [shuffled.slice(0, k), shuffled.slice(k)];
      network.partition(groups);
      return `partition ${groups.map((g) => `{${g.join(',')}}`).join(' | ')}`;
    }
    if (roll < 7) {
      const victim = this.rng.pick(ids);
      network.partition([[victim], ids.filter((i) => i !== victim)]);
      return `isolate ${victim}`;
    }
    if (roll < 9) {
      const n = this.rng.int(1, ids.length);
      const cuts: string[] = [];
      for (let i = 0; i < n; i++) {
        const from = this.rng.pick(ids);
        const to = this.rng.pick(ids);
        if (from === to) continue;
        network.cut(from, to);
        cuts.push(`${from}>${to}`);
      }
      return `cut ${cuts.join(',') || '(none)'}`;
    }
    if (roll < 10) {
      network.options.dropRate = this.rng.float() * this.options.maxDropRate;
      return `drop ${network.options.dropRate.toFixed(2)}`;
    }
    if (roll < 11) {
      network.options.longDelayRate = this.rng.float() * this.options.maxLongDelayRate;
      return `latency ${network.options.longDelayRate.toFixed(2)}`;
    }
    const down = ids.filter((i) => !target.isUp(i));
    const maxDown = this.options.maxDown ?? Math.floor((ids.length - 1) / 2);
    if (roll < 13 && down.length < maxDown) {
      // Half the time go for the leader: leader crashes are where replication bugs hide.
      const leaders = target.leaders();
      const live = ids.filter((i) => target.isUp(i));
      const victim = leaders.length > 0 && this.rng.chance(0.5) ? this.rng.pick(leaders) : this.rng.pick(live);
      const power = this.options.powerFailures && this.rng.chance(0.5);
      const mode: CrashMode = power ? 'power' : 'process';
      const lost = target.crash(victim, mode);
      return `crash ${victim}${leaders.includes(victim) ? ' (leader)' : ''} ${mode}, lost ${lost} unsynced write(s)`;
    }
    if (roll === 15 && this.options.powerFailures) {
      // Rare, and the only fault that takes down a majority: every node loses power at once.
      // With a minority down, a node's lost writes come back from its peers; this is the one
      // fault where durability has nowhere else to come from.
      target.blackout();
      return 'blackout';
    }
    if (down.length === 0) return 'noop';
    const back = this.rng.pick(down);
    target.restart(back);
    return `restart ${back}`;
  }
}
