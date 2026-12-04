import type { Rng } from '../src/rng.ts';
import { applyRecord, type PersistentState, type PersistRecord } from '../src/types.ts';

/**
 * How a node goes down.
 * - `process`: the process dies but the machine stays up, so the OS still flushes every write
 *   the node made, synced or not.
 * - `power`: the machine loses power. Synced writes survive; of the unsynced ones, only a
 *   random prefix reached the platter (writes land in order, but any number may be missing).
 */
export type CrashMode = 'process' | 'power';

/**
 * One node's stable storage: a write-ahead log of PersistRecords. A record is buffered until
 * sync(); only a crash decides how much of the buffer survives. Records are atomic and land in
 * order, so whatever survives folds to a state the node really was in at some moment, never a
 * torn mix of two.
 */
export class SimDisk {
  private durable: PersistentState | null;
  private pending: PersistRecord[] = [];

  /** Optionally holding a state already, as a node restarted from it would find its disk. */
  constructor(initial: PersistentState | null = null) {
    this.durable = initial;
  }

  writes = 0;
  syncs = 0;
  /** Unsynced writes dropped by power failures, across the run. */
  lost = 0;

  write(record: PersistRecord): void {
    this.pending.push(record);
    this.writes++;
  }

  sync(): void {
    if (this.pending.length === 0) return;
    this.land(this.pending.length);
    this.syncs++;
  }

  get unsynced(): number {
    return this.pending.length;
  }

  /** Apply a crash to the buffer. Returns how many unsynced writes were lost. */
  crash(mode: CrashMode, rng: Rng): number {
    const kept = mode === 'process' ? this.pending.length : rng.int(0, this.pending.length);
    const dropped = this.pending.length - kept;
    this.land(kept);
    this.lost += dropped;
    return dropped;
  }

  /** The first `n` pending records reach the platter; the rest are gone. */
  private land(n: number): void {
    for (const r of this.pending.slice(0, n)) this.durable = applyRecord(this.durable, r);
    this.pending = [];
  }

  /** What a restarting node reads back. Only meaningful after crash(). */
  read(): PersistentState | null {
    return this.durable;
  }
}
