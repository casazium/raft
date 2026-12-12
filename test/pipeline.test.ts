// Pipelining (dissertation 10.2.2), on by default: a leader sends each entry once and assumes it
// arrives; a follower holds a request that arrives ahead of the entries it follows.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings } from '../src/node.ts';
import type { AppendEntries, AppendEntriesReply, Host, Message, NodeId } from '../src/types.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { Simulator } from '../sim/simulator.ts';

function recorder(): { host: Host; sent: { to: NodeId; msg: Message }[] } {
  const sent: { to: NodeId; msg: Message }[] = [];
  const host: Host = {
    now: () => 0,
    send: (to, msg) => sent.push({ to, msg }),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: () => {},
  };
  return { host, sent };
}

const config = (pipeline: boolean) => ({ ...defaultTimings, random: () => 0.5, preVote: false, pipeline });

/** Node 0 of three, elected leader of term 2 over one term-1 entry; its no-op is index 2. */
function leader(pipeline: boolean) {
  const r = recorder();
  const n = new RaftNode(0, [0, 1, 2], r.host, config(pipeline), {
    currentTerm: 1, votedFor: null, log: [{ term: 1, command: 'a' }], snapshot: null,
  });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  return { n, r };
}

const appendsTo = (r: ReturnType<typeof recorder>, peer: NodeId): AppendEntries[] =>
  r.sent.filter((s) => s.to === peer && s.msg.type === 'AppendEntries').map((s) => s.msg as AppendEntries);

const reply = (success: boolean, matchIndex: number, prevLogIndex: number): AppendEntriesReply =>
  ({ type: 'AppendEntriesReply', term: 2, success, matchIndex, round: 0, prevLogIndex });

test('a pipelining leader sends each entry once; without pipelining every send repeats the backlog', () => {
  const shape = (pipeline: boolean) => {
    const { n, r } = leader(pipeline);
    n.propose('x');
    n.propose('y');
    return appendsTo(r, 1).map((m) => `${m.prevLogIndex}:${m.entries.map((e) => e.command ?? '-').join('')}`);
  };
  assert.deepEqual(shape(true), ['1:-', '2:x', '3:y']);
  assert.deepEqual(shape(false), ['1:-', '1:-x', '1:-xy']);
});

test('pipelining: a follower that makes no progress for a heartbeat interval is sent everything again', () => {
  const { n, r } = leader(true);
  n.propose('x');
  n.onTimer('heartbeat'); // records matchIndex 0; nextIndex stays ahead
  assert.equal(appendsTo(r, 1).at(-1)?.prevLogIndex, 3);
  n.onTimer('heartbeat'); // still 0: rewind to matchIndex + 1
  const last = appendsTo(r, 1).at(-1) as AppendEntries;
  assert.equal(last.prevLogIndex, 0);
  assert.deepEqual(last.entries.map((e) => e.command), ['a', null, 'x']);
});

test('pipelining: a rejection backs off from the send it rejects, and a stale one is ignored', () => {
  const { n, r } = leader(true);
  n.propose('x');
  n.propose('y'); // nextIndex for 1 is now 5
  n.onMessage(1, reply(true, 2, 1));
  const before = appendsTo(r, 1).length;
  n.onMessage(1, reply(false, 1, 1)); // rejects prevLogIndex 1, but index 2 has matched since
  assert.equal(appendsTo(r, 1).length, before, 'stale rejection: nothing sent');
  // Rejects prevLogIndex 2, exactly what has matched since. A pipelining follower refuses only an
  // entry it holds, so its hint (its last index) is at least the prevLogIndex it refuses.
  n.onMessage(1, reply(false, 3, 2));
  assert.equal(appendsTo(r, 1).length, before, 'a rejection at matchIndex is stale too: nothing sent');
  // Rejects the send at 4, two past the match: one step back from it, to prevLogIndex 3.
  n.onMessage(1, reply(false, 4, 4));
  assert.deepEqual(appendsTo(r, 1).at(-1)?.prevLogIndex, 3, 'one step back from the send at 4');
  // A follower holding a different entry at 3 rejects the send whose prevLogIndex is 3.
  n.onMessage(1, reply(false, 4, 3));
  assert.deepEqual(appendsTo(r, 1).at(-1)?.prevLogIndex, 2, 'one step back from the rejected send, not from nextIndex');
});

test('pipelining: a follower holds a request that arrives early and answers it once the gap fills', () => {
  const r = recorder();
  const f = new RaftNode(1, [0, 1, 2], r.host, config(true), {
    currentTerm: 1, votedFor: null, log: [{ term: 1, command: 'a' }], snapshot: null,
  });
  f.start();
  const ae = (prevLogIndex: number, commands: string[]): AppendEntries => ({
    type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex, prevLogTerm: 1,
    entries: commands.map((command) => ({ term: 1, command })), leaderCommit: 0, round: 0,
  });
  const replies = () => r.sent.filter((s) => s.msg.type === 'AppendEntriesReply').map((s) => s.msg as AppendEntriesReply);
  f.onMessage(0, ae(2, ['c']));
  f.onMessage(0, ae(2, [])); // a heartbeat with the same prevLogIndex does not displace it
  assert.equal(replies().length, 0, 'held, not refused');
  f.onMessage(0, ae(1, ['b']));
  assert.deepEqual(f.logEntries().map((e) => e.command), ['a', 'b', 'c']);
  assert.deepEqual(replies().map((m) => [m.success, m.matchIndex]), [[true, 2], [true, 3]]);
});

test('pipelining under back-to-back clients: few messages per entry, and far more writes once servers cost time', () => {
  const quiet = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;
  const perEntry = (pipeline: boolean) => {
    const sim = new Simulator({ seed: 1, ...quiet, pipeline, workload: { clients: 3, minIntervalMs: 0, maxIntervalMs: 0 } });
    sim.runFor(1_000);
    return sim.messagesSent / Math.max(...sim.views().map((v) => v.commitIndex));
  };
  const on = perEntry(true);
  const off = perEntry(false);
  assert.ok(on < 20 && off > 50, `${on.toFixed(1)} messages per entry pipelined, ${off.toFixed(1)} not`);
  const writes = (pipeline: boolean) => {
    // Batching off: with it, pipelining wins only near saturation (DECISIONS, Batching).
    const sim = new Simulator({
      seed: 1, ...quiet, pipeline, batch: false,
      workload: { clients: 20, minIntervalMs: 0, maxIntervalMs: 0 },
      load: { messageMs: 0.1, requestMs: 0.1, syncMs: 1 },
    });
    sim.runFor(3_000);
    return sim.clientHistory().filter((o) => o.kind !== 'get' && o.retMs !== undefined).length;
  };
  const piped = writes(true);
  const unpiped = writes(false);
  assert.ok(piped > 5 * unpiped, `${piped} writes pipelined against ${unpiped}`);
});

test('with pipelining mixed, seeds 1-10 of the follower profile are safe and settled, and short refusals reach pipelining leaders', () => {
  // A server that does not pipeline refuses a request past its log, naming its last index, where a
  // pipelining one holds it. So in a mixed cluster a pipelining leader hears refusals whose hint is
  // below the prevLogIndex refused, from servers that do not pipeline: the shape of many unit
  // tests' injected refusals. (A pipelining server sends one too, rarely: a refusal for an older
  // term reaching a leader re-elected in the follower's term. Those are not counted.)
  const original = RaftNode.prototype.onMessage;
  let sim: Simulator | null = null;
  let short = 0;
  const pipelines = (id: NodeId) => (sim as Simulator)['configs'][id]!.pipeline !== false;
  RaftNode.prototype.onMessage = function (this: RaftNode, from: NodeId, m: Message) {
    const v = this.view();
    if (m.type === 'AppendEntriesReply' && !m.success && m.term === v.term && v.role === 'leader' &&
        pipelines(this.id) && !pipelines(from) && m.matchIndex < (m.prevLogIndex ?? -1)) short++;
    return original.call(this, from, m);
  };
  try {
    for (let seed = 1; seed <= 10; seed++) {
      const r = soak(seed, { ...profiles.follower, pipeline: 'mixed' }, (s) => { sim = s; });
      assert.deepEqual((sim as unknown as Simulator).ids.map(pipelines), [true, false, true, false, true, false, true], 'odd servers do not pipeline');
      assert.equal(r.violation, null, `seed ${seed}`);
      assert.ok(r.settled, `seed ${seed} settled`);
    }
  } finally {
    RaftNode.prototype.onMessage = original;
  }
  assert.ok(short > 0, 'a pipelining leader heard a short refusal from a server that does not pipeline');
});

test('with pipelining off, seeds 1-10 of the follower profile are still safe and settled', () => {
  for (let seed = 1; seed <= 10; seed++) {
    const r = soak(seed, { ...profiles.follower, pipeline: false });
    assert.equal(r.violation, null, `seed ${seed}`);
    assert.ok(r.settled, `seed ${seed} settled`);
  }
});
