/**
 * The demo state machine: a string key-value store. `append` makes ordering visible:
 * applying the same commands in a different order gives a different value.
 */
export interface KvCommand {
  /** Unique per command, so checkers can tell commands apart. */
  id: string;
  op: 'put' | 'append';
  key: string;
  value: string;
}

export function isKvCommand(c: unknown): c is KvCommand {
  if (typeof c !== 'object' || c === null) return false;
  const k = c as Record<string, unknown>;
  return (
    typeof k.id === 'string' &&
    (k.op === 'put' || k.op === 'append') &&
    typeof k.key === 'string' &&
    typeof k.value === 'string'
  );
}

export class KvStore {
  private readonly data = new Map<string, string>();

  apply(command: unknown): void {
    if (!isKvCommand(command)) throw new Error(`not a KV command: ${JSON.stringify(command)}`);
    if (command.op === 'put') this.data.set(command.key, command.value);
    else this.data.set(command.key, (this.data.get(command.key) ?? '') + command.value);
  }

  get(key: string): string | undefined {
    return this.data.get(key);
  }

  /** Stable serialization, for comparing replicas. */
  snapshot(): string {
    return JSON.stringify([...this.data.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
  }
}
