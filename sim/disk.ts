import type { Rng } from '../src/rng.ts';
import type { PersistentState } from '../src/types.ts';

/**
 * How a node goes down.
 * - `process`: the process dies but the machine stays up, so the OS still flushes every write
 *   the node made, synced or not.
 * - `power`: the machine loses power. Synced writes survive; of the unsynced ones, only a
 *   random prefix reached the platter (writes land in order, but any number may be missing).
 */
export type CrashMode = 'process' | 'power';

/**
 * One node's stable storage. A write is buffered until sync(); only a crash decides how much
 * of the buffer survives. Each write is a whole PersistentState, so whatever survives is a
 * state the node really was in at some moment, never a torn mix of two.
 */
export class SimDisk {
  private durable: PersistentState | null = null;
  private pending: PersistentState[] = [];

  writes = 0;
  syncs = 0;
  /** Unsynced writes dropped by power failures, across the run. */
  lost = 0;

  write(state: PersistentState): void {
    this.pending.push(state);
    this.writes++;
  }

  sync(): void {
    if (this.pending.length === 0) return;
    this.durable = this.pending[this.pending.length - 1] as PersistentState;
    this.pending = [];
    this.syncs++;
  }

  get unsynced(): number {
    return this.pending.length;
  }

  /** Apply a crash to the buffer. Returns how many unsynced writes were lost. */
  crash(mode: CrashMode, rng: Rng): number {
    const kept = mode === 'process' ? this.pending.length : rng.int(0, this.pending.length);
    if (kept > 0) this.durable = this.pending[kept - 1] as PersistentState;
    const dropped = this.pending.length - kept;
    this.lost += dropped;
    this.pending = [];
    return dropped;
  }

  /** What a restarting node reads back. Only meaningful after crash(). */
  read(): PersistentState | null {
    return this.durable;
  }
}
