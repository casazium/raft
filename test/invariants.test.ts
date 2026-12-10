// Each checker against hand-built logs: it must fire on the violation and stay quiet otherwise.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KvStore } from '../src/kv.ts';
import type { LogEntry, NodeId, NodeView, Role } from '../src/types.ts';
import { InvariantChecker, type CheckedNode } from '../sim/invariants.ts';

class FakeNode implements CheckedNode {
  id: NodeId;
  role: Role = 'follower';
  term = 1;
  commitIndex = 0;
  log: LogEntry[] = [];
  private dirty: number | null = 1;

  constructor(id: NodeId) {
    this.id = id;
  }

  setLog(entries: Array<[term: number, cmd: string]>): this {
    this.log = entries.map(([term, command]) => ({ term, command }));
    this.dirty = 1;
    return this;
  }

  view(): NodeView {
    return {
      id: this.id,
      role: this.role,
      term: this.term,
      votedFor: null,
      leaderId: null,
      lastLogIndex: this.log.length,
      snapshotIndex: 0,
      voters: [],
      configIndex: 0,
      commitIndex: this.commitIndex,
      lastApplied: 0,
      preVoting: false,
    transferTarget: null,
    catchUp: null,
    };
  }

  logEntries(): readonly LogEntry[] {
    return this.log;
  }

  snapshotInfo(): null {
    return null;
  }

  drainLogChanges(): number | null {
    const d = this.dirty;
    this.dirty = null;
    return d;
  }
}

test('consistent logs pass', () => {
  const c = new InvariantChecker();
  const a = new FakeNode(0).setLog([[1, 'x'], [1, 'y'], [2, 'z']]);
  const b = new FakeNode(1).setLog([[1, 'x'], [1, 'y']]);
  a.role = 'leader';
  a.term = 2;
  a.commitIndex = 3;
  assert.equal(c.check([a, b]), null);
});

test('log matching: same index and term with a different history is caught', () => {
  const c = new InvariantChecker();
  const a = new FakeNode(0).setLog([[1, 'x'], [2, 'y']]);
  const b = new FakeNode(1).setLog([[1, 'DIFFERENT'], [2, 'y']]);
  assert.match(c.check([a, b]) ?? '', /log matching/);
});

test('log matching: caught across time, not just between logs that exist together', () => {
  const c = new InvariantChecker();
  const a = new FakeNode(0).setLog([[1, 'x'], [2, 'y']]);
  assert.equal(c.check([a]), null);
  a.setLog([[1, 'other'], [2, 'y']]);
  assert.match(c.check([a]) ?? '', /log matching/);
});

test('leader completeness: a later leader missing a committed entry is caught', () => {
  const c = new InvariantChecker();
  const a = new FakeNode(0).setLog([[1, 'x']]);
  a.role = 'leader';
  a.commitIndex = 1;
  const b = new FakeNode(1).setLog([]);
  assert.equal(c.check([a, b]), null);

  a.role = 'follower';
  b.role = 'leader';
  b.term = 2;
  assert.match(c.check([a, b]) ?? '', /leader completeness: leader 1 of term 2 lacks index 1/);
});

test('leader completeness: a stale leader of an earlier term is not held to later commits', () => {
  const c = new InvariantChecker();
  const stale = new FakeNode(0).setLog([[1, 'x']]);
  stale.role = 'leader';
  stale.term = 1;
  const current = new FakeNode(1).setLog([[1, 'x'], [3, 'y']]);
  current.term = 3;
  current.commitIndex = 2;
  assert.equal(c.check([stale, current]), null);
});

test('committed entries that disagree between nodes are caught', () => {
  const c = new InvariantChecker();
  const a = new FakeNode(0).setLog([[1, 'x']]);
  a.commitIndex = 1;
  const b = new FakeNode(1).setLog([[1, 'y']]);
  b.commitIndex = 1;
  // Log matching fires first here; either way the disagreement does not pass.
  assert.match(c.check([a, b]) ?? '', /log matching|committed entries disagree/);
});

test('state machine safety: different entries applied at one index are caught', () => {
  const c = new InvariantChecker();
  c.onApply(0, 1, { term: 1, command: 'x' });
  c.onApply(1, 1, { term: 1, command: 'x' });
  assert.equal(c.check([]), null);
  c.onApply(2, 1, { term: 2, command: 'y' });
  assert.match(c.check([]) ?? '', /state machine safety/);
});

test('commitIndex beyond the log is caught', () => {
  const c = new InvariantChecker();
  const a = new FakeNode(0).setLog([[1, 'x']]);
  a.commitIndex = 2;
  assert.match(c.check([a]) ?? '', /beyond its log/);
});

test('kv: append keeps order, put overwrites, fingerprints compare', () => {
  const a = new KvStore();
  const b = new KvStore();
  for (const s of [a, b]) {
    s.apply({ id: '1', op: 'append', key: 'k', value: 'a' });
    s.apply({ id: '2', op: 'append', key: 'k', value: 'b' });
    s.apply({ id: '3', op: 'put', key: 'j', value: 'z' });
  }
  assert.equal(a.get('k'), 'ab');
  assert.equal(a.fingerprint(), b.fingerprint());
  b.apply({ id: '4', op: 'put', key: 'k', value: 'c' });
  assert.notEqual(a.fingerprint(), b.fingerprint());
  assert.throws(() => a.apply({ nope: true }));
});

test('kv: the fingerprint orders keys by UTF-16 code unit, whatever order they were written in', () => {
  // "\uffff" is one code unit above the high surrogate that starts "\u{1f600}", so it sorts after it.
  const keys = ['b', 'a', 'B', 'ab', '', '\u00e9', 'z', '\uffff', '\u{1f600}'];
  const order = ['', 'B', 'a', 'ab', 'b', 'z', '\u00e9', '\u{1f600}', '\uffff'];
  const fwd = new KvStore();
  const back = new KvStore();
  keys.forEach((k, i) => fwd.apply({ id: `f${i}`, op: 'put', key: k, value: k }));
  [...keys].reverse().forEach((k, i) => back.apply({ id: `b${i}`, op: 'put', key: k, value: k }));
  assert.equal(fwd.fingerprint(), JSON.stringify(order.map((k) => [k, k])));
  assert.equal(back.fingerprint(), fwd.fingerprint());
});

test('kv sessions: a repeated (client, seq) is answered from the session, not applied again', () => {
  const kv = new KvStore();
  const w = { id: 'a1', op: 'append', key: 'k', value: 'x,', client: 'a', seq: 1 } as const;
  kv.apply(w);
  kv.apply(w); // the retry landed in the log too
  assert.equal(kv.get('k'), 'x,');
  assert.equal(kv.duplicates, 1);
  const r = { id: 'a2', op: 'get', key: 'k', value: '', client: 'a', seq: 2 } as const;
  assert.equal(kv.apply(r), 'x,');
  kv.apply({ id: 'b1', op: 'append', key: 'k', value: 'y,', client: 'b', seq: 1 });
  assert.equal(kv.apply(r), 'x,', 'a repeated read returns what the first copy read');
  assert.equal(kv.apply(w), null, 'an older seq is ignored');
  assert.equal(kv.get('k'), 'x,y,');
});

test('kv sessions survive a snapshot, unless the planted bug drops them', () => {
  const w = { id: 'a1', op: 'append', key: 'k', value: 'x,', client: 'a', seq: 1 } as const;
  const kv = new KvStore();
  kv.apply(w);
  const restored = KvStore.restore(kv.capture());
  restored.apply(w);
  assert.equal(restored.get('k'), 'x,');
  const buggy = new KvStore({ sessionsNotInSnapshot: true });
  buggy.apply(w);
  const forgot = KvStore.restore(buggy.capture());
  forgot.apply(w);
  assert.equal(forgot.get('k'), 'x,x,');
  const noDedup = new KvStore({ noDedup: true });
  noDedup.apply(w);
  noDedup.apply(w);
  assert.equal(noDedup.get('k'), 'x,x,');
});
