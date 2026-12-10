/**
 * The demo state machine: a string key-value store. `append` makes ordering visible:
 * applying the same commands in a different order gives a different value. Client reads normally
 * skip the log (ReadIndex, in the simulator); `get` remains a command so reads can still be ordered
 * through the log, like a write.
 */
export interface KvCommand {
  /** Unique per command, so checkers can tell commands apart. */
  id: string;
  op: 'put' | 'append' | 'get';
  key: string;
  value: string;
  /**
   * Client session (dissertation section 6.3). A client numbers its operations and retries one
   * with the same (client, seq) until it hears back, so the log may hold it more than once.
   */
  client?: string;
  seq?: number;
}

/** What a session remembers: the client's latest operation applied, and what it returned. */
export interface Session {
  seq: number;
  result: string | null;
}

/** Deliberately broken state machine behaviour, for proving the checks catch it. */
export interface KvOptions {
  /** Apply every copy of a retried command, instead of answering repeats from the session. */
  noDedup?: boolean;
  /** Leave sessions out of snapshots, so a replica restored from one forgets what it applied. */
  sessionsNotInSnapshot?: boolean;
}

export function isKvCommand(c: unknown): c is KvCommand {
  if (typeof c !== 'object' || c === null) return false;
  const k = c as Record<string, unknown>;
  return (
    typeof k.id === 'string' &&
    (k.op === 'put' || k.op === 'append' || k.op === 'get') &&
    typeof k.key === 'string' &&
    typeof k.value === 'string' &&
    (k.client === undefined || (typeof k.client === 'string' && typeof k.seq === 'number'))
  );
}

/** A KvStore's whole state, as plain data: what goes into a Raft snapshot. */
export interface KvState {
  data: [string, string][];
  /** Ids of every command applied, so a restored replica still knows which writes it holds. */
  applied: string[];
  /** Client sessions: without them, a replica restored from a snapshot would re-apply repeats. */
  sessions: [string, Session][];
}

export class KvStore {
  private readonly data = new Map<string, string>();
  /** Ids of every command this store reflects, including those it got through a snapshot. */
  readonly appliedIds = new Set<string>();
  private readonly sessions = new Map<string, Session>();
  private readonly options: KvOptions;
  /** Repeats answered from a session instead of applied, since this store was created. */
  duplicates = 0;

  constructor(options: KvOptions = {}) {
    this.options = options;
  }

  static restore(state: KvState, options: KvOptions = {}): KvStore {
    const kv = new KvStore(options);
    for (const [k, v] of state.data) kv.data.set(k, v);
    for (const id of state.applied) kv.appliedIds.add(id);
    for (const [c, s] of state.sessions) kv.sessions.set(c, { ...s });
    return kv;
  }

  /**
   * Apply one command. Returns what a `get` read (null for a missing key); writes return null.
   * A command from a session that already applied this seq is not applied again: it returns the
   * result recorded the first time. A seq older than the session's latest belongs to an operation
   * the client has already heard back from, so nobody is waiting for its answer.
   */
  apply(command: unknown): string | null {
    if (!isKvCommand(command)) throw new Error(`not a KV command: ${JSON.stringify(command)}`);
    const { client, seq } = command;
    if (client !== undefined && seq !== undefined && !this.options.noDedup) {
      const s = this.sessions.get(client);
      if (s && seq <= s.seq) {
        this.duplicates++;
        return seq === s.seq ? s.result : null;
      }
    }
    this.appliedIds.add(command.id);
    let result: string | null = null;
    if (command.op === 'get') result = this.data.get(command.key) ?? null;
    else if (command.op === 'put') this.data.set(command.key, command.value);
    else this.data.set(command.key, (this.data.get(command.key) ?? '') + command.value);
    if (client !== undefined && seq !== undefined) this.sessions.set(client, { seq, result });
    return result;
  }

  get(key: string): string | undefined {
    return this.data.get(key);
  }

  /** A copy of the whole state, independent of later applies. */
  capture(): KvState {
    const sessions = this.options.sessionsNotInSnapshot ? [] : [...this.sessions].map(([c, s]): [string, Session] => [c, { ...s }]);
    return { data: [...this.data.entries()], applied: [...this.appliedIds], sessions };
  }

  /**
   * Stable serialization of the data (not the ids), for comparing replicas. The comparator has no
   * branches: written `a < b ? -1 : a > b ? 1 : 0`, its last arm never ran (map keys are unique),
   * and Node's merge of the test processes' coverage kept or dropped that arm by the order it read
   * them, so CI reported it in one run in eight (DECISIONS.md, "Uncovered branches by line").
   */
  fingerprint(): string {
    return JSON.stringify([...this.data.entries()].sort(([a], [b]) => Number(a > b) - Number(a < b)));
  }
}
