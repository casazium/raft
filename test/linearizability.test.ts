// The linearizability checker against hand-built histories: it must reject each non-linearizable
// one and accept the linearizable ones, including those that only work with an open operation
// left out or placed late.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { checkHistory, checkKey, type HistoryOp } from '../sim/linearizability.ts';

let n = 0;
/** An operation on key k, called at `call` and returning at `ret` (null: never returned). */
function op(kind: HistoryOp['kind'], value: string, call: number, ret: number | null, result: string | null = null): HistoryOp {
  return { id: `o${++n}`, key: 'k', kind, value, call, ret, result };
}
const put = (v: string, c: number, r: number | null): HistoryOp => op('put', v, c, r);
const append = (v: string, c: number, r: number | null): HistoryOp => op('append', v, c, r);
const get = (result: string | null, c: number, r: number | null): HistoryOp => op('get', '', c, r, result);

test('sequential history that matches the model passes', () => {
  assert.equal(checkKey([put('a', 0, 1), append('b', 2, 3), get('ab', 4, 5)]), true);
});

test('a stale read after a completed write fails', () => {
  assert.equal(checkKey([put('a', 0, 1), put('b', 2, 3), get('a', 4, 5)]), false);
});

test('a read of a missing key before any write passes; after one, fails', () => {
  assert.equal(checkKey([get(null, 0, 1), put('a', 2, 3)]), true);
  assert.equal(checkKey([put('a', 0, 1), get(null, 2, 3)]), false);
});

test('concurrent writes may land in either order', () => {
  // Both appends overlap, then a read sees b before a.
  assert.equal(checkKey([append('a', 0, 3), append('b', 1, 2), get('ba', 4, 5)]), true);
  assert.equal(checkKey([append('a', 0, 3), append('b', 1, 2), get('ab', 4, 5)]), true);
});

test('real-time order is respected: a write that finished first cannot appear second', () => {
  assert.equal(checkKey([append('a', 0, 1), append('b', 2, 3), get('ba', 4, 5)]), false);
});

test('an acknowledged write that a later read does not see fails', () => {
  assert.equal(checkKey([append('a', 0, 1), append('b', 2, 3), get('a', 4, 5)]), false);
});

test('an open write may be left out, or take effect any time after its call', () => {
  assert.equal(checkKey([append('a', 0, 1), append('x', 2, null), get('a', 4, 5)]), true);
  assert.equal(checkKey([append('a', 0, 1), append('x', 2, null), get('ax', 4, 5)]), true);
  // ...and once seen, it stays seen.
  assert.equal(checkKey([append('a', 0, 1), append('x', 2, null), get('ax', 4, 5), get('a', 6, 7)]), false);
});

test('an open write cannot take effect before it was called', () => {
  assert.equal(checkKey([append('a', 0, 1), get('ax', 2, 3), append('x', 4, null)]), false);
});

test('a read that overlaps a write may see either value', () => {
  assert.equal(checkKey([put('a', 0, 1), put('b', 2, 5), get('a', 3, 4)]), true);
  assert.equal(checkKey([put('a', 0, 1), put('b', 2, 5), get('b', 3, 4)]), true);
});

test('keys are checked independently and the failing key is named', () => {
  const ok = put('1', 0, 1);
  const bad = { ...get('z', 2, 3), key: 'j' };
  const r = checkHistory([ok, bad]);
  assert.equal(r.ok, false);
  assert.equal(r.key, 'j');
  assert.equal(checkHistory([ok, { ...get('1', 2, 3) }]).ok, true);
});

test('many open writes do not blow up the search', () => {
  const ops: HistoryOp[] = [];
  let t = 0;
  let seen = '';
  for (let i = 0; i < 300; i++) {
    const v = `${i},`;
    if (i % 3 === 0) ops.push(append(v, t++, null)); // never heard back, never applied
    else {
      ops.push(append(v, t++, t++));
      seen += v;
    }
    if (i % 10 === 9) ops.push(get(seen, t++, t++));
  }
  assert.equal(checkKey(ops), true);
});

test('an open write that a read did see is kept, and still has to fit', () => {
  // x was seen, so it cannot be pruned; it was seen before it was called, so this fails.
  assert.equal(checkKey([append('a', 0, 1), get('ax', 2, 3), append('x', 4, null)]), false);
  // An open read changes nothing, whatever result it carries.
  assert.equal(checkKey([put('a', 0, 1), get('zzz', 2, null)]), true);
});

test('pruning matches whole tokens: an open "3," is not seen in "13,"', () => {
  assert.equal(checkKey([append('13,', 0, 1), append('3,', 2, null), get('13,', 4, 5)]), true);
  assert.equal(checkKey([append('13,', 0, 1), append('3,', 2, null), get('13,3,', 4, 5)]), true);
  assert.equal(checkKey([append('13,', 0, 1), get('13,3,', 2, 3), append('3,', 4, null)]), false);
});
