// Pipelining (dissertation 10.2.2), on by default: a leader sends each entry once and assumes it
// arrives; a follower holds a request that arrives ahead of the entries it follows,
// once it has matched that leader.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings } from '../src/node.ts';
import { snapshotText } from '../src/types.ts';
import type { AppendEntries, AppendEntriesReply, Host, InstallSnapshotReply, Message, NodeId, PersistentState } from '../src/types.ts';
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
    readRefused: () => {},
    applyPause: () => false,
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
  // Rejects prevLogIndex 2, exactly what has matched since. Once a pipelining follower has matched,
  // it refuses only an entry it holds, so its hint (its last index) is at least the prevLogIndex it
  // refuses. Before that it also refuses a gap: see the tests of a new leader's first requests.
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
  f.onMessage(0, ae(1, [])); // matches, so what comes from this leader ahead of the log is held
  assert.deepEqual(replies().map((m) => [m.success, m.matchIndex]), [[true, 1]]);
  r.sent.length = 0;
  f.onMessage(0, ae(2, ['c']));
  f.onMessage(0, ae(2, [])); // a heartbeat with the same prevLogIndex does not displace it
  assert.equal(replies().length, 0, 'held, not refused');
  f.onMessage(0, ae(1, ['b']));
  assert.deepEqual(f.logEntries().map((e) => e.command), ['a', 'b', 'c']);
  assert.deepEqual(replies().map((m) => [m.success, m.matchIndex]), [[true, 2], [true, 3]]);
});

/** Server 1 of 3 with entries 1 to `last` of term 1, pipelining, hearing from leaders by hand. */
function heldOrRefused(last: number, persisted: Partial<PersistentState> = {}) {
  const r = recorder();
  const log = Array.from({ length: last }, () => ({ term: 1, command: null }));
  const f = new RaftNode(1, [0, 1, 2], r.host, config(true), { currentTerm: 1, votedFor: null, log, snapshot: null, ...persisted });
  f.start();
  /** Send an AppendEntries; what came back, as [success, matchIndex, prevLogIndex, round], or 'held'. */
  const append = (term: number, prevLogIndex: number, prevLogTerm: number, entries: number[] = []) => {
    r.sent.length = 0;
    f.onMessage(0, {
      type: 'AppendEntries', term, leaderId: 0, prevLogIndex, prevLogTerm,
      entries: entries.map((t) => ({ term: t, command: null })), leaderCommit: 0, round: 9,
    });
    const replies = r.sent.map((s) => s.msg as AppendEntriesReply);
    if (replies.length === 0) {
      assert.equal(f['early'].get(prevLogIndex)?.term, term, 'no reply, so it is held');
      return 'held';
    }
    assert.notEqual(f['early'].get(prevLogIndex)?.term, term, 'answered, so it is not held too');
    assert.equal(replies.length, 1);
    const m = replies[0]!;
    return [m.success, m.matchIndex, m.prevLogIndex, m.round];
  };
  const piece = (term: number, index: number, offset: number, data: string, done: boolean) => {
    r.sent.length = 0;
    f.onMessage(0, { type: 'InstallSnapshot', term, leaderId: 0, lastIncludedIndex: index, lastIncludedTerm: 1, config: [0, 1, 2], offset, data, done, round: 0 });
    return (r.sent[0]?.msg as InstallSnapshotReply).matchIndex;
  };
  return { f, append, piece };
}

test('pipelining: a late refusal naming a short log resends from just past the match, not from that log', () => {
  // A server with an empty log refuses a new leader's first sends, each naming index 0. The first
  // refusal's resend has matched through 3 by the time the last refusal arrives.
  const { n, r } = leader(true);
  for (const c of ['x', 'y', 'z']) n.propose(c); // sends at 1, 2, 3 and 4
  n.onMessage(1, reply(false, 0, 1));
  assert.equal(appendsTo(r, 1).at(-1)?.prevLogIndex, 0);
  n.onMessage(1, reply(true, 3, 0));
  const before = appendsTo(r, 1).length;
  n.onMessage(1, reply(false, 0, 3)); // at the match: stale
  assert.equal(appendsTo(r, 1).length, before);
  n.onMessage(1, reply(false, 0, 4)); // past the match, from a log that was still empty
  assert.equal(appendsTo(r, 1).length, before + 1);
  assert.deepEqual([appendsTo(r, 1).at(-1)?.prevLogIndex, appendsTo(r, 1).at(-1)?.entries.map((e) => e.command)], [3, ['y', 'z']]);
});

test('pipelining: however many sends are refused, the backlog is resent once, and again only after a rewind', () => {
  const { n, r } = leader(true);
  for (const c of ['x', 'y', 'z']) n.propose(c); // sends at 1, 2, 3 and 4
  const after = (act: () => void) => {
    r.sent.length = 0;
    act();
    return appendsTo(r, 1).map((m) => [m.prevLogIndex, m.entries.length]);
  };
  assert.deepEqual(after(() => n.onMessage(1, reply(false, 0, 1))), [[0, 5]]);
  for (const prev of [2, 3, 4]) assert.deepEqual(after(() => n.onMessage(1, reply(false, 0, prev))), [], `the send at ${prev}`);
  assert.deepEqual(after(() => n.propose('w')), [[5, 1]]);
  assert.deepEqual(after(() => n.onMessage(1, reply(false, 0, 5))), [], 'a send made after the resend');
  // The resend is lost: the second heartbeat sees no progress, rewinds, and refusals count again.
  after(() => n.onTimer('heartbeat'));
  assert.deepEqual(after(() => n.onTimer('heartbeat')), [[0, 6]]);
  assert.deepEqual(after(() => n.onMessage(1, reply(false, 0, 6))), [[0, 6]]);
  // A server whose log conflicts refuses the resend itself, and that one counts, once.
  const b = leader(true);
  for (const c of ['x', 'y', 'z']) b.n.propose(c);
  b.r.sent.length = 0;
  for (const prev of [4, 4, 3, 4, 3, 2]) b.n.onMessage(1, reply(false, 9, prev));
  assert.deepEqual(appendsTo(b.r, 1).map((m) => m.prevLogIndex), [3, 2, 1], 'one step back for each resend refused');
});

test('pipelining: refusals count again once the match moves, by entries or a snapshot, and in a new term of office', () => {
  // Leader of term 2 with a snapshot through 4 and its no-op at 5; then entries 6 to 9.
  const r = recorder();
  const n = new RaftNode(0, [0, 1, 2], r.host, config(true), {
    currentTerm: 1, votedFor: null, log: [],
    snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 1, config: [0, 1, 2], data: { k: 'v' } },
  });
  n.start();
  const elect = (term: number) => {
    n.onTimer('election');
    n.onMessage(1, { type: 'RequestVoteReply', term, voteGranted: true });
    assert.deepEqual([n.view().role, n.view().term], ['leader', term]);
  };
  elect(2);
  for (const c of ['x', 'y', 'z', 'w']) n.propose(c); // sends at 4, 5, 6, 7 and 8
  const refused = (prevLogIndex: number, term = 2, last = 9) => {
    r.sent.length = 0;
    n.onMessage(1, { ...reply(false, last, prevLogIndex), term });
    return r.sent.filter((s) => s.to === 1).map((s) => (s.msg.type === 'InstallSnapshot' ? 'snapshot' : (s.msg as AppendEntries).prevLogIndex));
  };
  assert.deepEqual(refused(4), ['snapshot']); // server 1 conflicts at 4, and 3 is compacted away
  assert.deepEqual(refused(7), []);
  n.onMessage(1, { type: 'InstallSnapshotReply', term: 2, matchIndex: 4, lastIncludedIndex: 4, offset: 9, round: 0 });
  assert.deepEqual(refused(6), [5], 'the snapshot moved the match to 4');
  n.onMessage(1, { type: 'InstallSnapshotReply', term: 2, matchIndex: 4, lastIncludedIndex: 4, offset: 9, round: 0 });
  assert.deepEqual(refused(7), [], 'the same answer again moves nothing');
  n.onMessage(1, reply(true, 6, 5));
  assert.deepEqual(refused(7), [6], 'entries moved it to 6');
  n.onMessage(1, reply(true, 6, 5));
  assert.deepEqual(refused(8), [], 'the same answer again moves nothing');
  // Deposed and elected again: the new term's sends start from the end of the log, 9, and server 1
  // still ends at 6.
  n.onMessage(2, { type: 'RequestVoteReply', term: 3, voteGranted: false });
  elect(4);
  assert.deepEqual(refused(9, 4, 6), [6]);
});

test('a follower refuses a gap from a leader it has not matched, and holds one from a leader it has', () => {
  const { f, append } = heldOrRefused(2);
  assert.deepEqual(append(2, 5, 1, [2]), [false, 2, 5, 9], 'a new leader: refused, naming its last index');
  assert.deepEqual(append(2, 3, 1, []), [false, 2, 3, 9], 'and again: a refusal is not a match');
  assert.deepEqual(append(2, 2, 2), [false, 2, 2, 9], 'a conflict, at the end of the log');
  assert.deepEqual(append(2, 4, 2), [false, 2, 4, 9], 'is not a match either');
  assert.deepEqual(append(2, 2, 1, [2]), [true, 3, 2, 9], 'a match');
  assert.equal(append(2, 4, 2, [2]), 'held');
  // A leader of an older term is refused, and changes nothing: the next gap is still held.
  assert.deepEqual(append(1, 9, 1), [false, 3, 9, 0]);
  assert.equal(append(2, 5, 2, [2]), 'held');
  // The next leader starts over.
  assert.deepEqual(append(3, 6, 2), [false, 3, 6, 9], 'the next term: refused');
  assert.deepEqual(append(3, 3, 2), [true, 3, 3, 9]);
  assert.equal(append(3, 6, 3), 'held');
  // One entry past the log is a gap; the end of the log is not.
  assert.equal(append(3, 4, 3), 'held');
  assert.equal(f.view().lastLogIndex, 3);
  // A restart forgets: what was held is gone, so the gap may be all of it.
  const again = heldOrRefused(0, { currentTerm: 3, log: f.logEntries().slice() });
  assert.deepEqual(again.append(3, 6, 3), [false, 3, 6, 9], 'restarted in the same term: refused');
});

test('a snapshot counts as a match once it is installed or already held, not piece by piece', () => {
  const text = snapshotText({ k: 'v' });
  const { append, piece } = heldOrRefused(0);
  assert.equal(piece(2, 5, 0, text.slice(0, 4), false), 0);
  assert.deepEqual(append(2, 7, 2), [false, 0, 7, 9], 'part of a snapshot: refused');
  assert.equal(piece(2, 5, 4, text.slice(4), true), 5);
  assert.equal(append(2, 7, 2), 'held');
  // The next leader offers the snapshot this server has: matched through it, with nothing installed.
  assert.deepEqual(append(3, 7, 2), [false, 5, 7, 9]);
  assert.equal(piece(3, 5, 0, text.slice(0, 4), false), 5);
  assert.equal(append(3, 7, 2), 'held');
  // And the one after sends entries the snapshot covers.
  assert.deepEqual(append(4, 7, 2), [false, 5, 7, 9]);
  assert.deepEqual(append(4, 2, 1, [1, 1]), [true, 4, 2, 9]);
  assert.equal(append(4, 7, 2), 'held');
});

test('a new leader whose followers all lag repairs them with no timer, and keeps its quorum', () => {
  // Three real servers. The leader's log ends at 5; server 1's at 1, server 2's is empty. Its first
  // sends start from 5. Held in silence, they left the leader hearing from no one until its second
  // heartbeat, and where CheckQuorum came first it stepped down, and so did every leader after it
  // (DECISIONS.md, "A new leader's first requests").
  const queue: { from: NodeId; to: NodeId; msg: Message }[] = [];
  const log = (n: number) => Array.from({ length: n }, () => ({ term: 1, command: null }));
  const ns = [5, 1, 0].map((n, id) => new RaftNode(id, [0, 1, 2], { ...recorder().host, send: (to, msg) => queue.push({ from: id, to, msg }) }, config(true),
    { currentTerm: 1, votedFor: null, log: log(n), snapshot: null }));
  for (const n of ns) n.start();
  const leader = ns[0]!;
  const sends: Record<number, string[]> = { 1: [], 2: [] };
  leader.onTimer('election');
  for (let q = queue.shift(); q; q = queue.shift()) {
    if (q.msg.type === 'AppendEntries') sends[q.to]!.push(`${q.msg.prevLogIndex}+${q.msg.entries.length}`);
    ns[q.to]!.onMessage(q.from, q.msg);
  }
  assert.deepEqual(sends, { 1: ['5+1', '1+5'], 2: ['5+1', '0+6'] }, 'refused once, then sent exactly what is missing');
  assert.deepEqual(ns.map((n) => n.view().lastLogIndex), [6, 6, 6]);
  assert.equal(leader.view().commitIndex, 6);
  leader.onTimer('quorum');
  assert.equal(leader.view().role, 'leader');
});

test('slow links or slow heartbeats do not leave the cluster electing for ever', () => {
  // With every gap held, seeds 3, 5, 7 and 9 did not settle on the first, and seeds 3, 4, 6, 7, 8
  // and 9 on the second.
  for (const slow of [{ network: { minDelayMs: 30, maxDelayMs: 60 } }, { timings: { heartbeatIntervalMs: 100 } }]) {
    for (let seed = 1; seed <= 10; seed++) {
      const r = soak(seed, { ...profiles.follower, ...slow });
      assert.equal(r.violation, null, `seed ${seed} ${JSON.stringify(slow)}`);
      assert.ok(r.settled, `seed ${seed} settled ${JSON.stringify(slow)}`);
    }
  }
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
  // pipelining one holds it, once it has matched that leader. So in a mixed cluster a pipelining leader hears refusals whose hint is
  // below the prevLogIndex refused, from servers that do not pipeline: the shape of many unit
  // tests' injected refusals. (A pipelining server sends them too: to a leader it has not matched,
  // and, rarely, a refusal for an older term reaching a leader re-elected in the follower's term.
  // Those are not counted.)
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
