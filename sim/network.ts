import type { NodeId } from '../src/types.ts';
import type { Rng } from '../src/rng.ts';

export interface NetworkOptions {
  minDelayMs: number;
  maxDelayMs: number;
  /** Probability a message is lost. */
  dropRate: number;
  /** Probability a message is delivered twice (each copy with its own delay). */
  duplicateRate: number;
  /**
   * Probability a message takes the slow path instead: a delay up to longDelayMaxMs.
   * Without this tail no message outlives an election timeout, and stale replies can
   * never arrive in a later term.
   */
  longDelayRate: number;
  longDelayMaxMs: number;
  /**
   * A cut always stops messages sent while it stands. By default it also stops messages already
   * in flight when it starts, as if they were in a buffer the cut dropped. True lets those arrive,
   * as packets already on the wire would. The default stays false so existing seeds keep their runs.
   */
  inFlightCrossesCuts?: boolean;
}

export const defaultNetwork: NetworkOptions = {
  minDelayMs: 1,
  maxDelayMs: 15,
  dropRate: 0.05,
  duplicateRate: 0.02,
  longDelayRate: 0.02,
  longDelayMaxMs: 1000,
};

/**
 * Directed links between nodes. Reordering falls out of independent random delays.
 * A cut is directional, so asymmetric partitions are a cut in one direction only.
 */
export class Network {
  options: NetworkOptions;
  private readonly rng: Rng;
  private readonly cuts = new Set<string>();

  constructor(rng: Rng, options: NetworkOptions) {
    this.rng = rng;
    this.options = { ...options };
  }

  linkUp(from: NodeId, to: NodeId): boolean {
    return !this.cuts.has(`${from}>${to}`);
  }

  cut(from: NodeId, to: NodeId): void {
    if (from !== to) this.cuts.add(`${from}>${to}`);
  }

  heal(): void {
    this.cuts.clear();
  }

  /** Replace all cuts with a symmetric partition into the given groups. */
  partition(groups: readonly (readonly NodeId[])[]): void {
    this.heal();
    for (const g of groups) {
      for (const h of groups) {
        if (g === h) continue;
        for (const a of g) for (const b of h) this.cut(a, b);
      }
    }
  }

  /** Delivery delays for one send: empty if lost, two entries if duplicated. */
  plan(from: NodeId, to: NodeId): number[] {
    if (!this.linkUp(from, to)) return [];
    if (this.rng.chance(this.options.dropRate)) return [];
    const copies = this.rng.chance(this.options.duplicateRate) ? 2 : 1;
    const delays: number[] = [];
    for (let i = 0; i < copies; i++) {
      const slow = this.rng.chance(this.options.longDelayRate);
      const max = slow ? this.options.longDelayMaxMs : this.options.maxDelayMs;
      delays.push(this.rng.int(this.options.minDelayMs, max));
    }
    return delays;
  }

  describe(): string {
    const cuts = [...this.cuts].sort().join(',');
    return `drop=${this.options.dropRate.toFixed(2)} cuts=[${cuts}]`;
  }
}
