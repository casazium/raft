// Paths through the simulator, its checkers and the recorder that the other tests do not take
// (DECISIONS.md, "TypeScript coverage"). Each checks what the path does, not only that it runs.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings } from '../src/node.ts';
import type { LogEntry, NodeId, NodeView, Snapshot } from '../src/types.ts';
import { SimDisk } from '../sim/disk.ts';
import { EMPTY, InvariantChecker, entryUid, extend, type Chain, type CheckedNode } from '../sim/invariants.ts';
import { checkHistory, checkKey, type HistoryOp } from '../sim/linearizability.ts';
import { Network } from '../sim/network.ts';
import { NodeRecorder, ReplayMismatch, Replayer, replay } from '../sim/recording.ts';
import { soak } from '../sim/scenario.ts';
import { Simulator } from '../sim/simulator.ts';
import { Rng } from '../src/rng.ts';

const quiet = { nemesis: false, workload: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

function stable(sim: Simulator): NodeId {
  for (let t = 0; t < 3_000; t += 5) {
    sim.runFor(5);
    const l = sim.stableLeader();
    if (l !== null) return l;
  }
  return assert.fail('no stable leader');
}

const fails = (lines: string[], pattern: RegExp) =>
  assert.throws(() => replay(lines), (e: unknown) => e instanceof ReplayMismatch && pattern.test(e.message));

// --- the recorder and replayer -------------------------------------------------------------

const cfg = { ...defaultTimings, preVote: false };

/** A recording of a single server electing itself and placing one command. */
function smallRecording(): string[] {
  const lines: string[] = [];
  const rec = new NodeRecorder({ id: 0, cluster: [0], config: { ...cfg }, persisted: null }, (l) => lines.push(l));
  const host = rec.host({
    now: () => 0, send: () => {}, setTimer: () => {}, persist: () => {}, sync: () => {}, apply: () => {},
    snapshot: () => null, restore: () => {}, readReady: () => {}, readRefused: () => {}, applyPause: () => false,
  });
  const n = new RaftNode(0, [0], host, { ...cfg, random: rec.random(() => 0.5) });
  rec.wrap(n);
  n.start();
  n.onTimer('election');
  n.propose('x');
  return lines;
}

test('replaying a complete recording reproduces it; a run that ended normally did not end by a throw', () => {
  const lines = smallRecording();
  const r = new Replayer();
  for (const l of lines) r.push(l);
  r.finish();
  assert.equal(r.replayed, lines.length);
  assert.equal(r.endedByThrow, false);
});

test('a replay names what is wrong with a recording that is not one', () => {
  const lines = smallRecording();
  const head = lines[0] as string;
  fails([], /^line 1: the node went on past the end of the recording/);
  fails(['["call","start",[]]', '["ret",null]'], /^line 1: not a recording header/);
  fails([head, '["call","bogus",[]]', '["ret",null]'], /^line 2: unknown input bogus/);
  fails([head, '["sync"]', '["ret",null]'], /^line 2: expected an input, recording has \["sync"\], which the node did not do/);
  // Past the first input, the count carries over the lines already replayed and dropped.
  fails([...lines, '["call","bogus",[]]', '["ret",null]'], new RegExp(`^line ${lines.length + 1}: unknown input bogus`));
  fails([...lines, '["sync"]', '["ret",null]'], new RegExp(`^line ${lines.length + 1}: expected an input`));
  // A question answered with the wrong kind of answer.
  const rand = lines.findIndex((l) => l.startsWith('["rand",'));
  assert.ok(rand > 0);
  fails(lines.with(rand, '["now",0]'), new RegExp(`^line ${rand + 1}: node asked for rand, recording has \\["now",0\\]`));
  // A long line is cut to 200 characters in the message.
  const send = lines.findIndex((l) => l.startsWith('["persist",'));
  const long = `["persist",${'"x",'.repeat(100)}0]`;
  assert.throws(() => replay(lines.with(send, long)), (e: unknown) => {
    const m = (e as Error).message;
    return e instanceof ReplayMismatch && m.includes(`${long.slice(0, 200)}...`) && !m.includes(long);
  });
});

test('a host question that throws ends the recording with a throw', () => {
  const lines: string[] = [];
  const rec = new NodeRecorder({ id: 0, cluster: [0], config: { ...cfg }, persisted: null }, (l) => lines.push(l));
  const host = rec.host({ now: () => { throw new Error('clock gone'); } } as never);
  assert.throws(() => host.now(), /clock gone/); // asked while the node is being constructed
  assert.deepEqual(lines.slice(1), ['["throw"]']);
});

test('a node calling its own input passes through unrecorded; a host call calling one is refused', () => {
  const lines: string[] = [];
  const rec = new NodeRecorder({ id: 0, cluster: [0], config: { ...cfg }, persisted: null }, (l) => lines.push(l));
  const host = rec.host({ sync: () => fake.propose('from the host') } as never);
  const fake = {
    proposed: [] as unknown[],
    start(): void {
      this.propose('own');
    },
    endBatch(): void {
      host.sync();
    },
    propose(c: unknown): null {
      this.proposed.push(c);
      return null;
    },
  };
  rec.wrap(fake as never);
  fake.start();
  assert.deepEqual(fake.proposed, ['own']);
  assert.deepEqual(lines.slice(1), ['["call","start",[]]', '["ret",null]']);
  assert.throws(() => fake.endBatch(), /recording: propose called from inside a host call/);
  assert.deepEqual(fake.proposed, ['own']);
  assert.deepEqual(lines.slice(3), ['["call","endBatch",[]]', '["sync"]', '["throw"]']);
});

// --- the invariant checker, with snapshots --------------------------------------------------

class SnapNode implements CheckedNode {
  readonly id: NodeId;
  log: LogEntry[];
  snap: Snapshot | null;
  commitIndex: number;
  dirty: number | null = 1;

  constructor(id: NodeId, log: LogEntry[], snap: Snapshot | null, commitIndex: number) {
    this.id = id;
    this.log = log;
    this.snap = snap;
    this.commitIndex = commitIndex;
  }

  view(): NodeView {
    const base = this.snap?.lastIncludedIndex ?? 0;
    return {
      id: this.id, role: 'follower', term: 1, votedFor: null, leaderId: null, lastLogIndex: base + this.log.length,
      snapshotIndex: base, voters: [], configIndex: 0, commitIndex: this.commitIndex, lastApplied: 0,
      preVoting: false, transferTarget: null, catchUp: null,
    };
  }

  logEntries(): readonly LogEntry[] {
    return this.log;
  }

  snapshotInfo(): Snapshot | null {
    return this.snap;
  }

  drainLogChanges(): number | null {
    const d = this.dirty;
    this.dirty = null;
    return d;
  }
}

const a: LogEntry = { term: 1, command: 'a' };
const b: LogEntry = { term: 1, command: 'b' };
const chainAB: Chain = extend(extend(EMPTY, entryUid(a)), entryUid(b));
const snapshot = (data: Chain): Snapshot => ({ lastIncludedIndex: 2, lastIncludedTerm: 1, config: [0, 1], data });

test('a snapshot that differs from the committed log is caught; the true one passes', () => {
  for (const [data, verdict] of [[chainAB, null], [extend(EMPTY, entryUid(a)), /^snapshot: node 1's snapshot through index 2 differs from the committed log/]] as const) {
    const c = new InvariantChecker((d) => d as Chain);
    const full = new SnapNode(0, [a, b], null, 2);
    assert.equal(c.check([full]), null);
    // Node 1 has not yet seen the commit itself, so only the snapshot check looks at its snapshot.
    const err = c.check([full, new SnapNode(1, [], snapshot(data), 0)]);
    if (verdict === null) assert.equal(err, null);
    else assert.match(err ?? '', verdict);
  }
});

test('a snapshot through an index no server has committed is caught', () => {
  const c = new InvariantChecker((d) => d as Chain);
  const n = new SnapNode(0, [], snapshot(chainAB), 0);
  assert.equal(c.check([n]), 'snapshot: node 0 holds a snapshot through index 2, which was never committed');
  // The same snapshot once another server has committed through index 2: no complaint.
  const d = new InvariantChecker((x) => x as Chain);
  assert.equal(d.check([new SnapNode(1, [a, b], null, 2), new SnapNode(0, [], snapshot(chainAB), 0)]), null);
});

test('a log rewritten below the part a snapshot hid from the checker is reported as unseeable', () => {
  const c = new InvariantChecker((d) => d as Chain);
  const full = new SnapNode(1, [a, b], null, 2);
  const n = new SnapNode(0, [{ term: 1, command: 'c' }], snapshot(chainAB), 0);
  assert.equal(c.check([full, n]), null); // node 0's indices 1 and 2 are in its snapshot: unseen
  // The snapshot goes, and the node says its log changed from index 2, whose predecessor the
  // checker never saw.
  n.snap = null;
  n.log = [a, b, { term: 1, command: 'c' }];
  n.dirty = 2;
  assert.equal(c.check([full, n]), 'checker: node 0 changed its log at index 2, below anything the checker can see');
});

// --- the linearizability checker's search budget -------------------------------------------

test('a search that runs out of budget is inconclusive, not a pass or a failure', () => {
  let n = 0;
  const op = (kind: HistoryOp['kind'], value: string, call: number, ret: number | null, result: string | null = null): HistoryOp =>
    ({ id: `o${++n}`, key: 'k', kind, value, call, ret, result });
  const ops = [op('put', 'a', 0, 1), op('append', 'b', 2, 3), op('get', '', 4, 5, 'ab')];
  assert.equal(checkKey(ops), true);
  assert.equal(checkKey(ops, 2), null);
  const other = { ...op('put', 'z', 0, 1), key: 'j' };
  assert.deepEqual(checkHistory([...ops, other], 2), { ok: true, inconclusive: true, keys: 2, ops: 4, open: 0 });
  assert.deepEqual(checkHistory([...ops, other]), { ok: true, inconclusive: false, keys: 2, ops: 4, open: 0 });
  // A failure found within the budget is still a failure.
  const bad = [op('put', 'a', 0, 1), op('get', '', 2, 3, 'b')];
  assert.equal(checkHistory(bad, 100).ok, false);
});

// --- the simulator --------------------------------------------------------------------------

test('localReads: a leader answers a read from its own store at once; a follower refuses', () => {
  const sim = new Simulator({ seed: 2, ...quiet, serviceBugs: { localReads: true } });
  const leader = stable(sim);
  const follower = sim.views().find((v) => v.role === 'follower')?.id as NodeId;
  const v = sim.views()[leader] as NodeView;
  const before = sim.clientHistory().length;
  const read = { id: 'r1', op: 'get', key: 'k', value: '' } as const;
  assert.deepEqual(sim.propose(leader, read), { index: v.lastLogIndex, term: v.term });
  assert.equal(sim.views()[leader]?.lastLogIndex, v.lastLogIndex); // no entry placed
  const h = sim.clientHistory();
  assert.equal(h.length, before + 1);
  assert.equal(h.at(-1)?.result, null);
  assert.notEqual(h.at(-1)?.ret, null); // closed at once
  assert.equal(sim.propose(follower, { ...read, id: 'r2' }), null);
  assert.equal(sim.clientHistory().length, before + 1);
});

test('a snapshot that covers a deposed leader\'s waiting writes drops them: no answer, and the client tries again', () => {
  // The leader is cut off with writes of its own and a client's waiting on it. The others elect a
  // leader, commit past those writes and compact, so after the heal the old leader gets a snapshot
  // over their indices and can never see what was applied there.
  const sim = new Simulator({
    seed: 1, nodeCount: 3, nemesis: false, timings: { snapshotThreshold: 4 },
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 }, workload: { clients: 2, minIntervalMs: 1, maxIntervalMs: 5 },
  });
  const l = stable(sim);
  sim.network.partition([[l], sim.ids.filter((i) => i !== l)]);
  for (const k of ['a', 'b']) assert.ok(sim.propose(l, { id: k, op: 'put', key: k, value: k }));
  const waiting = sim['pending'][l]!;
  const client = sim['clients'][0]!;
  const op = sim.clientHistory().at(-1)!;
  // Just before the restore, three more are made to wait: a client's write inside the snapshot (its
  // timeout would usually have moved it on by then), and one at each side of the snapshot's end.
  const late = Math.max(...waiting.keys());
  const restore = sim.nodes[l]!['host'].restore;
  let before: number[] = [];
  let through = 0;
  sim.nodes[l]!['host'].restore = (snap) => {
    sim.nodes[l]!['host'].restore = restore; // the first only: a newer snapshot may follow
    waiting.set(late + 1, { op, client });
    client.waiting = { node: l, index: late + 1 };
    waiting.set(snap.lastIncludedIndex, { op, client: null });
    waiting.set(snap.lastIncludedIndex + 1, { op, client: null });
    before = [...waiting.keys()];
    through = snap.lastIncludedIndex;
    restore.call(sim.nodes[l]!['host'], snap);
    assert.deepEqual([...waiting.keys()], [through + 1], 'only the write past the snapshot still waits');
    assert.equal(client.waiting, null, 'the client is free to try again');
    waiting.clear();
  };
  // Longer than ten quorum checks: until then the new leader keeps the snapshot it first sent, which
  // ends just past those writes.
  sim.runFor(2_500);
  sim.network.heal();
  sim.runFor(1_000);
  assert.ok(before.includes(late) && through > late, `restored through ${through} over ${before}`);
  const open = sim.clientHistory().filter((o) => ['a', 'b'].includes(o.key));
  assert.deepEqual(open.map((o) => o.ret), [null, null], 'never answered');
});

test('traceLog keeps every trace line with the event count it was written at; without it, none', () => {
  const sim = new Simulator({ seed: 4, ...quiet, traceLog: true });
  stable(sim);
  const trace = sim.trace as string[];
  const steps = sim.traceSteps as number[];
  assert.ok(trace.length > 5);
  assert.equal(steps.length, trace.length);
  assert.ok(steps.every((s, i) => i === 0 || s >= (steps[i - 1] as number)));
  assert.ok((steps.at(-1) as number) <= sim.steps);
  assert.ok(trace.every((l) => /^\d+(\.\d+)? /.test(l)));
  const plain = new Simulator({ seed: 4, ...quiet });
  stable(plain);
  assert.equal(plain.trace, null);
  assert.equal(plain.traceSteps, null);
});

test('no stable leader while a server is down; one again once it is back', () => {
  const sim = new Simulator({ seed: 5, ...quiet });
  const leader = stable(sim);
  const follower = ((leader + 1) % 5) as NodeId;
  sim.crash(follower, 'process');
  assert.equal(sim.stableLeader(), null);
  sim.restart(follower);
  assert.equal(stable(sim), leader);
});

test('membership: three voters and no spares leave nothing to change; one voter has no one to transfer to', () => {
  const three = new Simulator({ seed: 6, nodeCount: 3, ...quiet });
  const l3 = stable(three);
  const before = three.views()[l3]?.lastLogIndex;
  // Nothing to add and no voter to spare: the same configuration, which the leader refuses.
  for (let seed = 1; seed <= 8; seed++) assert.equal(three.reconfigure(new Rng(seed)), `reconfigure ${l3}: {0,1,2} -> {0,1,2} refused`);
  assert.equal(three.views()[l3]?.lastLogIndex, before);
  const one = new Simulator({ seed: 6, nodeCount: 1, ...quiet });
  stable(one);
  assert.equal(one.transfer(new Rng(1)), 'transfer 0: no other voter');
});

test('a disk sync with nothing written is not counted', () => {
  const d = new SimDisk();
  d.sync();
  assert.equal(d.syncs, 0);
  d.write({ termVote: { currentTerm: 2, votedFor: null } });
  d.sync();
  d.sync();
  assert.deepEqual([d.writes, d.syncs], [1, 1]);
});

test('the network describes its drop rate and its cuts, sorted', () => {
  const net = new Network(new Rng(1), { minDelayMs: 1, maxDelayMs: 1, dropRate: 0.125, duplicateRate: 0, longDelayRate: 0, longDelayMaxMs: 1 });
  assert.equal(net.describe(), 'drop=0.13 cuts=[]');
  net.cut(2, 0);
  net.cut(0, 1);
  net.cut(1, 1); // to itself: not a cut
  assert.equal(net.describe(), 'drop=0.13 cuts=[0>1,2>0]');
  net.heal();
  assert.equal(net.describe(), 'drop=0.13 cuts=[]');
});

test('a nemesis without crashes leaves every server up; with them (the default) it crashes some', () => {
  const off = soak(3, { nemesis: { crashes: false } });
  assert.equal(off.violation, null);
  assert.deepEqual([off.crashes, off.powerFailures, off.blackouts], [0, 0, 0]);
  const on = soak(3);
  assert.ok(on.crashes > 0);
});

test('a server that is down places nothing; up again, it is asked as before', () => {
  const sim = new Simulator({ seed: 7, ...quiet });
  const leader = stable(sim);
  const put = { id: 'w1', op: 'put', key: 'k', value: 'v' } as const;
  sim.crash(leader, 'process');
  const before = sim.clientHistory().length;
  assert.equal(sim.propose(leader, put), null);
  assert.equal(sim.clientHistory().length, before); // not even an open operation
  sim.restart(leader);
  const next = stable(sim);
  assert.notEqual(sim.propose(next, put), null);
});

test('recording to sinks: each incarnation gets a sink of its own, and nothing is kept', () => {
  const sinks: { id: NodeId; lines: string[] }[] = [];
  const sim = new Simulator({
    seed: 8, ...quiet,
    recordNodes: (header) => {
      const s = { id: header.id, lines: [] as string[] };
      sinks.push(s);
      return (line) => s.lines.push(line);
    },
  });
  stable(sim);
  sim.crash(1, 'process');
  sim.restart(1);
  sim.runFor(200);
  assert.deepEqual(sinks.map((s) => s.id), [0, 1, 2, 3, 4, 1]);
  assert.deepEqual(sim.recordings, []);
  for (const s of sinks) assert.equal(replay(s.lines), s.lines.length);
});

