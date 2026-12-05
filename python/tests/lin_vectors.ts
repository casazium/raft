// Writes lin_vectors.json: node python/tests/lin_vectors.ts > python/tests/lin_vectors.json
// Random single-key histories and the TypeScript checker's verdict on each, so the Python port
// can be held to the same answers. Half come from a real sequential execution (each operation
// takes effect at a point inside its interval; some never return, some of those never take
// effect), so they are linearizable; the other half have one read's result changed, so most are not.
import { checkKey, type HistoryOp } from '../../sim/linearizability.ts';
import { Rng } from '../../src/rng.ts';

const out: { ops: HistoryOp[]; verdict: boolean | null }[] = [];
for (let seed = 1; seed <= 400; seed++) {
  const r = new Rng(seed);
  const n = r.int(2, 14);
  const tokens = r.float() < 0.7; // the workload's "n," values, or free strings
  type Plan = { op: HistoryOp; at: number; effect: boolean };
  const plans: Plan[] = [];
  for (let i = 0; i < n; i++) {
    const call = r.int(0, 40);
    const at = call + r.int(0, 6);
    const ret = at + r.int(0, 6);
    const kind = (['put', 'append', 'get', 'get'] as const)[r.int(0, 3)] as HistoryOp['kind'];
    const value = kind === 'get' ? '' : tokens ? `${seed * 100 + i},` : ['a', 'b', 'ab', 'x', ''][r.int(0, 4)] as string;
    const open = r.float() < 0.2;
    const op: HistoryOp = { id: `o${i}`, key: 'k', kind, value, call: call * 2, ret: open ? null : ret * 2 + 1, result: null };
    plans.push({ op, at, effect: !open || r.float() < 0.5 });
  }
  let state: string | null = null;
  for (const p of [...plans].sort((a, b) => a.at - b.at)) {
    if (!p.effect) continue;
    if (p.op.kind === 'put') state = p.op.value;
    else if (p.op.kind === 'append') state = (state ?? '') + p.op.value;
    else p.op.result = state;
  }
  const ops = plans.map((p) => p.op);
  if (seed % 2 === 0) {
    const gets = ops.filter((o) => o.kind === 'get' && o.ret !== null);
    const g = gets[r.int(0, Math.max(0, gets.length - 1))];
    if (g) g.result = g.result === null ? 'zz' : r.float() < 0.5 ? null : g.result.slice(0, -1);
  }
  out.push({ ops, verdict: checkKey(ops) });
}
console.log(JSON.stringify(out));
