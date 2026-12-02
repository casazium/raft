/**
 * The demo state machine: a string key-value store. `append` makes ordering visible:
 * applying the same commands in a different order gives a different value. `get` goes through
 * the log like a write, so a read is ordered with every write and cannot be stale.
 */
export interface KvCommand {
  /** Unique per command, so checkers can tell commands apart. */
  id: string;
  op: 'put' | 'append' | 'get';
  key: string;
  value: string;
}

export function isKvCommand(c: unknown): c is KvCommand {
  if (typeof c !== 'object' || c === null) return false;
  const k = c as Record<string, unknown>;
  return (
    typeof k.id === 'string' &&
    (k.op === 'put' || k.op === 'append' || k.op === 'get') &&
    typeof k.key === 'string' &&
    typeof k.value === 'string'
  );
}

/** A KvStore's whole state, as plain data: what goes into a Raft snapshot. */
export interface KvState {
  data: [string, string][];
  /** Ids of every command applied, so a restored replica still knows which writes it holds. */
  applied: string[];
}

export class KvStore {
  private readonly data = new Map<string, string>();
  /** Ids of every command this store reflects, including those it got through a snapshot. */
  readonly appliedIds = new Set<string>();

  static restore(state: KvState): KvStore {
    const kv = new KvStore();
    for (const [k, v] of state.data) kv.data.set(k, v);
    for (const id of state.applied) kv.appliedIds.add(id);
    return kv;
  }

  /** Apply one command. Returns what a `get` read (null for a missing key); writes return null. */
  apply(command: unknown): string | null {
    if (!isKvCommand(command)) throw new Error(`not a KV command: ${JSON.stringify(command)}`);
    this.appliedIds.add(command.id);
    if (command.op === 'get') return this.data.get(command.key) ?? null;
    if (command.op === 'put') this.data.set(command.key, command.value);
    else this.data.set(command.key, (this.data.get(command.key) ?? '') + command.value);
    return null;
  }

  get(key: string): string | undefined {
    return this.data.get(key);
  }

  /** A copy of the whole state, independent of later applies. */
  capture(): KvState {
    return { data: [...this.data.entries()], applied: [...this.appliedIds] };
  }

  /** Stable serialization of the data (not the ids), for comparing replicas. */
  fingerprint(): string {
    return JSON.stringify([...this.data.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
  }
}
