// PreVote (dissertation 9.6) and CheckQuorum (dissertation 6.2).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import { applyRecord, type Host, type Message, type NodeId, type PersistentState, type RequestVote, type TimerKind } from '../src/types.ts';
import { Simulator, type SimOptions } from '../sim/simulator.ts';

interface Recorder {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  timers: TimerKind[];
  persisted: PersistentState | null;
}

function recorder(): Recorder {
  const r: Recorder = { sent: [], timers: [], persisted: null, host: undefined as unknown as Host };
  r.host = {
    now: () => 0,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: (kind) => r.timers.push(kind),
    persist: (rec) => (r.persisted = applyRecord(r.persisted, rec)),
    sync: () => {},
    apply: () => {},
    snapshot: () => 'state',
    restore: () => {},
    readReady: () => {},
    readRefused: () => {},
    applyPause: () => false,
  };
  return r;
}

const cfg = (extra: Partial<RaftConfig> = {}): RaftConfig => ({ ...defaultTimings, random: () => 0.5, ...extra });
const preVoteReq = (term: number, lastLogIndex = 1, lastLogTerm = 1): RequestVote => ({
  type: 'RequestVote',
  term,
  candidateId: 1,
  lastLogIndex,
  lastLogTerm,
  preVote: true,
});

/** Node 0 of three at term 2, having voted for 2, with one entry of term 1. */
function follower(r: Recorder): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg(), {
    currentTerm: 2,
    votedFor: 2,
    log: [{ term: 1, command: 'x' }],
    snapshot: null,
  });
  n.start();
  return n;
}

test('a pre-vote changes nothing on the candidate until a majority says yes', () => {
  const r = recorder();
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg());
  n.start();
  n.onTimer('election');
  assert.equal(n.view().term, 0, 'term unchanged while asking');
  assert.equal(n.view().role, 'follower');
  assert.equal(n.view().preVoting, true);
  assert.equal(r.persisted, null, 'nothing written');
  const asks = r.sent.filter((s) => s.msg.type === 'RequestVote');
  assert.deepEqual(asks.map((s) => s.to), [1, 2]);
  assert.ok(asks.every((s) => (s.msg as RequestVote).preVote === true && s.msg.term === 1), 'asks about term 1');

  // A grant for some other term (an earlier pre-vote) does not count.
  n.onMessage(1, { type: 'RequestVoteReply', term: 5, voteGranted: true, preVote: true });
  assert.equal(n.view().term, 0);
  assert.equal(n.view().preVoting, true);

  r.sent.length = 0;
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true, preVote: true });
  assert.equal(n.view().term, 1, 'the real election starts');
  assert.equal(n.view().role, 'candidate');
  assert.equal(n.view().preVoting, false);
  assert.ok(r.sent.some((s) => s.msg.type === 'RequestVote' && s.msg.preVote === undefined && s.msg.term === 1));
});

test('a pre-vote refusal with a newer term is adopted; one with an older term is not', () => {
  const r = recorder();
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg());
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 0, voteGranted: false, preVote: true });
  assert.equal(n.view().preVoting, true);
  n.onMessage(2, { type: 'RequestVoteReply', term: 4, voteGranted: false, preVote: true });
  assert.equal(n.view().term, 4);
  assert.equal(n.view().preVoting, false);
});

test('granting a pre-vote changes no state on the voter', () => {
  const r = recorder();
  const n = follower(r);
  r.timers.length = 0;
  n.onMessage(1, preVoteReq(3));
  const reply = r.sent.at(-1)?.msg;
  assert.deepEqual(reply, { type: 'RequestVoteReply', term: 3, voteGranted: true, preVote: true });
  assert.equal(n.view().term, 2, 'term not adopted');
  assert.equal(n.view().votedFor, 2, 'vote not moved');
  assert.equal(r.persisted, null, 'nothing written');
  assert.deepEqual(r.timers, [], 'election timer not reset');
});

test('a pre-vote is refused for a stale term, a stale log, or while a leader is in contact', () => {
  const refused = (prep: (n: RaftNode) => void, req: RequestVote): void => {
    const r = recorder();
    const n = follower(r);
    prep(n);
    n.onMessage(1, req);
    const reply = r.sent.at(-1)?.msg;
    assert.equal(reply?.type === 'RequestVoteReply' && reply.voteGranted, false);
    assert.equal(reply?.term, n.view().term, 'a refusal carries the voter’s own term');
  };
  refused(() => {}, preVoteReq(2)); // not newer than ours
  refused(() => {}, preVoteReq(3, 0, 0)); // log behind ours
  refused(
    (n) =>
      n.onMessage(2, { type: 'AppendEntries', term: 2, leaderId: 2, prevLogIndex: 1, prevLogTerm: 1, entries: [], leaderCommit: 0, round: 1 }),
    preVoteReq(3),
  );
});

/** Node 0 leading a three-node cluster in term 1. */
function leader(r: Recorder, bugs?: PlantedBugs): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg({ preVote: false, ...(bugs ? { plantedBugs: bugs } : {}) }));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  assert.equal(n.view().role, 'leader');
  return n;
}

test('CheckQuorum: a leader steps down at a check with no majority heard since the last', () => {
  const r = recorder();
  const n = leader(r);
  assert.ok(r.timers.includes('quorum'), 'a new leader arms the check');
  n.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round: 1 });
  n.onTimer('quorum');
  assert.equal(n.view().role, 'leader', 'itself and node 1: a majority');
  n.onTimer('quorum');
  assert.equal(n.view().role, 'follower', 'nothing heard since the last check');
  assert.equal(n.view().term, 1, 'stepping down keeps the term');
});

test('CheckQuorum: planted checkQuorumNeverResets keeps counting an old reply', () => {
  const r = recorder();
  const n = leader(r, { checkQuorumNeverResets: true });
  n.onMessage(1, { type: 'AppendEntriesReply', term: 1, success: true, matchIndex: 1, round: 1 });
  for (let i = 0; i < 5; i++) n.onTimer('quorum');
  assert.equal(n.view().role, 'leader');
});

// --- Disruption: what PreVote is for ---------------------------------------------

const quiet = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

/**
 * Isolate one follower for two seconds, then heal. Returns whether the leader kept both its
 * leadership and its term. The isolated follower's election timer runs out about ten times.
 */
function survivesFlap(seed: number, extra: Partial<SimOptions> = {}): boolean {
  const sim = new Simulator({ seed, ...quiet, ...extra });
  let leader: NodeId | null = null;
  while (leader === null && sim.now < 2_000) {
    sim.runFor(5);
    leader = sim.stableLeader();
  }
  assert.notEqual(leader, null, `seed ${seed}: no leader`);
  const term = sim.views()[leader as NodeId]?.term;
  const victim = sim.ids.find((i) => i !== leader) as NodeId;
  sim.network.partition([[victim], sim.ids.filter((i) => i !== victim)]);
  sim.runFor(2_000);
  sim.network.heal();
  sim.runFor(1_000);
  return sim.stableLeader() === leader && sim.views()[leader as NodeId]?.term === term;
}

test('PreVote: a follower cut off and reconnected does not depose the leader', () => {
  for (let seed = 1; seed <= 20; seed++) assert.ok(survivesFlap(seed), `seed ${seed}`);
});

test('control: without PreVote, the reconnected follower’s higher term deposes the leader', () => {
  // Its term rose at every timeout; the leader's next AppendEntries draws a reply with that term.
  for (let seed = 1; seed <= 20; seed++) assert.equal(survivesFlap(seed, { preVote: false }), false, `seed ${seed}`);
});

test('planted preVoteBumpsTerm brings the disruption back', () => {
  for (let seed = 1; seed <= 20; seed++) {
    assert.equal(survivesFlap(seed, { plantedBugs: { preVoteBumpsTerm: true } }), false, `seed ${seed}`);
  }
});
