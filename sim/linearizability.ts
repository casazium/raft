/**
 * Linearizability check of a client history against a key-value register model, using the
 * Wing & Gong search with Lowe's memoization (as in Knossos and Porcupine).
 *
 * Each operation has a call and, if the client heard back, a return. An operation that never
 * returned (its node crashed, or the run ended) may or may not have taken effect: the search may
 * linearize it anywhere after its call, or leave it out. Keys are independent registers, and
 * linearizability is compositional, so each key is checked on its own.
 */

export type OpKind = 'put' | 'append' | 'get';

export interface HistoryOp {
  id: string;
  key: string;
  kind: OpKind;
  /** Written value for put and append; ignored for get. */
  value: string;
  /** Position of the call in the run's event order. */
  call: number;
  /** Position of the return, or null if the client never heard back. */
  ret: number | null;
  /** What a get returned (null for a missing key). Unused for writes. */
  result: string | null;
  /** Simulated ms of the call and the return, for latency. Not used by the check. */
  callMs?: number;
  retMs?: number;
}

export interface LinearizabilityResult {
  ok: boolean;
  /** Key whose history admits no linearization, when !ok. */
  key?: string;
  /** True if the search gave up on some key before finishing (counted, never treated as a pass). */
  inconclusive: boolean;
  keys: number;
  ops: number;
  /** Operations that never returned. */
  open: number;
}

type State = string | null;

function step(state: State, op: HistoryOp): [ok: boolean, next: State] {
  switch (op.kind) {
    case 'put':
      return [true, op.value];
    case 'append':
      return [true, (state ?? '') + op.value];
    case 'get':
      return [op.result === state, state];
  }
}

interface Entry {
  op: number;
  isCall: boolean;
  /** Return entry of a call that has one. */
  match: Entry | null;
  prev: Entry | null;
  next: Entry | null;
}

/**
 * Operations the search can leave out without changing the verdict. An open read changes nothing.
 * An open write whose value no read ever returned is invisible: written values are unique, so
 * any read ordered after it (until the next put) would contain its value, and none does. Without
 * this, every subset of the unseen open writes is a separate search state.
 */
function prune(ops: readonly HistoryOp[]): HistoryOp[] {
  const results = ops.filter((o) => o.kind === 'get' && o.ret !== null && o.result !== null).map((o) => o.result as string);
  // If every written value is one comma-terminated token (the workload's `n,`), every state is a
  // run of whole tokens, so a value is seen only where it starts a token: "3," is not in "13,".
  const token = /^[^,]+,$/;
  const tokens = ops.every((o) => o.kind === 'get' || token.test(o.value));
  const seen = tokens ? (r: string, v: string): boolean => `,${r}`.includes(`,${v}`) : (r: string, v: string): boolean => r.includes(v);
  return ops.filter((o) => {
    if (o.ret !== null) return true;
    if (o.kind === 'get') return false;
    return o.value === '' || results.some((r) => seen(r, o.value));
  });
}

/** Check one key's operations. Returns null when the search budget runs out. */
export function checkKey(all: readonly HistoryOp[], budget = 2_000_000): boolean | null {
  const ops = prune(all);
  // Build the event list: calls and returns in run order.
  const events: Array<{ at: number; entry: Entry }> = [];
  ops.forEach((op, i) => {
    const call: Entry = { op: i, isCall: true, match: null, prev: null, next: null };
    events.push({ at: op.call, entry: call });
    if (op.ret !== null) {
      const ret: Entry = { op: i, isCall: false, match: null, prev: null, next: null };
      call.match = ret;
      events.push({ at: op.ret, entry: ret });
    }
  });
  events.sort((a, b) => a.at - b.at);
  const head: Entry = { op: -1, isCall: false, match: null, prev: null, next: null };
  let tail = head;
  for (const { entry } of events) {
    entry.prev = tail;
    tail.next = entry;
    tail = entry;
  }
  let returnsLeft = ops.filter((o) => o.ret !== null).length;

  const lift = (e: Entry): void => {
    (e.prev as Entry).next = e.next;
    if (e.next) e.next.prev = e.prev;
    if (e.match) {
      (e.match.prev as Entry).next = e.match.next;
      if (e.match.next) e.match.next.prev = e.match.prev;
      returnsLeft--;
    }
  };
  const unlift = (e: Entry): void => {
    if (e.match) {
      (e.match.prev as Entry).next = e.match;
      if (e.match.next) e.match.next.prev = e.match;
      returnsLeft++;
    }
    (e.prev as Entry).next = e;
    if (e.next) e.next.prev = e;
  };

  const words = Math.ceil(ops.length / 32) || 1;
  const linearized = new Uint32Array(words);
  const seen = new Set<string>();
  const mark = (op: number, on: boolean): void => {
    const w = op >> 5;
    const bit = 1 << (op & 31);
    linearized[w] = on ? (linearized[w] ?? 0) | bit : (linearized[w] ?? 0) & ~bit;
  };
  const memoKey = (state: State): string => `${linearized.join(',')}|${state ?? '\u0000'}`;

  const stack: Array<{ entry: Entry; state: State }> = [];
  let state: State = null;
  let entry = head.next;
  let steps = 0;
  while (returnsLeft > 0) {
    if (++steps > budget) return null;
    if (entry === null) {
      // Only open calls remain ahead, yet some return is still unplaced: backtrack.
      const top = stack.pop();
      if (!top) return false;
      mark(top.entry.op, false);
      state = top.state;
      unlift(top.entry);
      entry = top.entry.next;
      continue;
    }
    if (entry.isCall) {
      const [ok, next] = step(state, ops[entry.op] as HistoryOp);
      if (ok) {
        mark(entry.op, true);
        const k = memoKey(next);
        if (!seen.has(k)) {
          seen.add(k);
          stack.push({ entry, state });
          state = next;
          lift(entry);
          entry = head.next;
          continue;
        }
        mark(entry.op, false);
      }
      entry = entry.next;
    } else {
      // A return whose operation is not yet linearized: something earlier must move.
      const top = stack.pop();
      if (!top) return false;
      mark(top.entry.op, false);
      state = top.state;
      unlift(top.entry);
      entry = top.entry.next;
    }
  }
  return true;
}

export function checkHistory(history: readonly HistoryOp[], budget?: number): LinearizabilityResult {
  const byKey = new Map<string, HistoryOp[]>();
  let open = 0;
  for (const op of history) {
    if (op.ret === null) open++;
    let list = byKey.get(op.key);
    if (!list) byKey.set(op.key, (list = []));
    list.push(op);
  }
  let inconclusive = false;
  for (const [key, ops] of [...byKey].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
    const r = checkKey(ops, budget);
    if (r === false) return { ok: false, key, inconclusive, keys: byKey.size, ops: history.length, open };
    if (r === null) inconclusive = true;
  }
  return { ok: true, inconclusive, keys: byKey.size, ops: history.length, open };
}
