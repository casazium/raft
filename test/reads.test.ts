// ReadIndex reads (dissertation section 6.4) and the leader's no-op entry (section 8).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs } from '../src/node.ts';
import type { AppendEntries, AppendEntriesReply, Host, Message, NodeId } from '../src/types.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { Simulator } from '../sim/simulator.ts';

interface Recorder {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  served: number[];
}

function recorder(): Recorder {
  const r: Recorder = { sent: [], served: [], host: undefined as unknown as Host };
  r.host = {
    now: () => 0,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: (token) => r.served.push(token),
    readRefused: () => {},
    applyPause: () => false,
  };
  return r;
}

/** Node 0 of three, elected leader of term 2 over a log holding one uncommitted term-1 entry. */
function leader(r: Recorder, bugs?: PlantedBugs): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, { ...defaultTimings, random: () => 0.5, preVote: false, ...(bugs ? { plantedBugs: bugs } : {}) }, {
    currentTerm: 1,
    votedFor: null,
    log: [{ term: 1, command: 'a' }],
    snapshot: null,
  });
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  return n;
}

const ack = (round: number, matchIndex = 2, term = 2): AppendEntriesReply => ({ type: 'AppendEntriesReply', term, success: true, matchIndex, round });

test('a new leader appends an empty entry, which commits the earlier term’s entries with it', () => {
  const r = recorder();
  const n = leader(r);
  assert.equal(n.view().lastLogIndex, 2);
  assert.equal(n.logEntries()[1]?.command, null);
  n.onMessage(1, ack(0));
  assert.equal(n.view().commitIndex, 2, 'no client write was needed to commit index 1');
});

test('a read waits until the leader has committed an entry of its own term', () => {
  const r = recorder();
  const n = leader(r);
  assert.equal(n.read(1), true);
  // A majority answers the read's round, but the no-op is not yet committed: commitIndex 0 might
  // be behind what an earlier leader committed.
  n.onMessage(1, { ...ack(1), success: false, matchIndex: 0 });
  assert.deepEqual(r.served, []);
  n.onMessage(1, ack(1));
  assert.deepEqual(r.served, [1]);
});

test('a read waits for a majority to answer a round sent after it arrived', () => {
  const r = recorder();
  const n = leader(r);
  n.onMessage(1, ack(0)); // the no-op commits
  n.read(7);
  // The read was announced to both followers with its round.
  const rounds = r.sent.filter((s) => s.msg.type === 'AppendEntries').map((s) => (s.msg as AppendEntries).round);
  assert.deepEqual(rounds.slice(-2), [1, 1]);
  n.onMessage(2, ack(0)); // an answer to a round from before the read: proves nothing about now
  assert.deepEqual(r.served, []);
  n.onMessage(2, ack(1));
  assert.deepEqual(r.served, [7]);
});

test('a log-mismatch rejection still confirms leadership', () => {
  const r = recorder();
  const n = leader(r);
  n.onMessage(1, ack(0));
  n.read(3);
  n.onMessage(2, { ...ack(1), success: false, matchIndex: 0 });
  assert.deepEqual(r.served, [3]);
});

test('a follower echoes the round only when it accepts the leader', () => {
  // Regression. A node that led an earlier term and now leads term 2 can receive, in term 2, a
  // rejection of its old request: the follower replies with its own term, now 2. Echoing the old
  // round there let the term-2 leader count it toward its own rounds; read freshness caught it.
  // Pipelining off: with it, a request past the end of the log is held rather than refused.
  const r = recorder();
  const f = new RaftNode(1, [0, 1, 2], r.host, { ...defaultTimings, random: () => 0.5, preVote: false, pipeline: false }, { currentTerm: 2, votedFor: null, log: [], snapshot: null });
  f.start();
  const ae = (term: number, round: number, prevLogIndex = 0): AppendEntries => ({
    type: 'AppendEntries', term, leaderId: 0, prevLogIndex, prevLogTerm: prevLogIndex ? 1 : 0, entries: [], leaderCommit: 0, round,
  });
  f.onMessage(0, ae(1, 9));
  assert.deepEqual(r.sent.at(-1)?.msg, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 0, round: 0, prevLogIndex: 0 });
  f.onMessage(0, ae(2, 4, 5)); // accepted as leader, but no entry at index 5
  assert.deepEqual(r.sent.at(-1)?.msg, { type: 'AppendEntriesReply', term: 2, success: false, matchIndex: 0, round: 4, prevLogIndex: 5 });
  f.onMessage(0, ae(2, 5));
  assert.deepEqual(r.sent.at(-1)?.msg, { type: 'AppendEntriesReply', term: 2, success: true, matchIndex: 0, round: 5, prevLogIndex: 0 });
});

test('a deposed leader drops its waiting reads and refuses new ones', () => {
  const r = recorder();
  const n = leader(r);
  n.onMessage(1, ack(0));
  n.read(4);
  // A leader ignores vote requests (dissertation 4.2.3); a newer leader's AppendEntries deposes it.
  n.onMessage(2, { type: 'AppendEntries', term: 3, leaderId: 2, prevLogIndex: 2, prevLogTerm: 2, entries: [], leaderCommit: 2, round: 1 });
  assert.equal(n.view().role, 'follower');
  n.onMessage(1, ack(1, 2, 3)); // even a late answer in the new term serves nothing
  assert.deepEqual(r.served, []);
  assert.equal(n.read(5), false);
});

test('planted readWithoutQuorum serves before any follower answers', () => {
  const r = recorder();
  const n = leader(r, { readWithoutQuorum: true });
  n.onMessage(1, ack(0));
  n.read(1);
  assert.deepEqual(r.served, [1]);
});

test('a single-node cluster serves a read at once', () => {
  const sim = new Simulator({ seed: 1, nodeCount: 1, nemesis: false, workload: { clients: 1 } });
  sim.runFor(1_000);
  assert.ok(sim.readIndexReads > 0);
});

test('client reads add no log entries', () => {
  let sim: Simulator | null = null;
  const r = soak(1, { ...profiles.default, faultMs: 5_000 }, (s) => (sim = s));
  assert.equal(r.violation, null);
  assert.ok(r.reads > 0);
  const s = sim as unknown as Simulator;
  assert.equal(s.readIndexReads, r.reads, 'every read answered went through ReadIndex');
  for (const node of s.nodes) {
    for (const e of node.logEntries()) assert.notEqual((e.command as { op?: string } | null)?.op, 'get');
  }
});

test('a leader says what each other server is known to hold, and no other server does', () => {
  const r = recorder();
  const n = leader(r);
  const term = n.view().term;
  const last = n.view().lastLogIndex;
  assert.deepEqual([...n.progress()], [[1, 0], [2, 0]]);
  assert.equal(n.committedInTerm(), false);
  n.onMessage(1, { type: 'AppendEntriesReply', term, success: true, matchIndex: last, round: 0 } as AppendEntriesReply);
  assert.deepEqual([...n.progress()], [[1, last], [2, 0]]);
  assert.equal(n.committedInTerm(), true);
  n.onMessage(2, { type: 'RequestVoteReply', term: term + 1, voteGranted: false });
  assert.equal(n.view().role, 'follower');
  assert.deepEqual([...n.progress()], []);
});
