import type { NodeId } from '../src/types.ts';
import type { Rng } from '../src/rng.ts';
import type { Network } from './network.ts';

export interface NemesisOptions {
  minIntervalMs: number;
  maxIntervalMs: number;
  maxDropRate: number;
  /** Upper bound for a latency spike: the share of messages sent down the slow path. */
  maxLongDelayRate: number;
}

export const defaultNemesis: NemesisOptions = {
  minIntervalMs: 200,
  maxIntervalMs: 2000,
  maxDropRate: 0.3,
  maxLongDelayRate: 0.5,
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

  act(network: Network, ids: readonly NodeId[]): string {
    const roll = this.rng.int(0, 10);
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
    network.options.longDelayRate = this.rng.float() * this.options.maxLongDelayRate;
    return `latency ${network.options.longDelayRate.toFixed(2)}`;
  }
}
