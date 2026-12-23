// Leadership transfer (dissertation 3.10), and where it meets PreVote, 4.2.3 and the lease.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import type { AppendEntriesReply, Host, Message, NodeId, RequestVote, TimerKind } from '../src/types.ts';
import { Simulator, type SimOptions } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';

interface Rig {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  timers: TimerKind[];
  clock: { t: number };
}

function rig(): Rig {
  const r: Rig = { sent: [], timers: [], clock: { t: 1_000 }, host: undefined as unknown as Host };
  r.host = {
    now: () => r.clock.t,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: (kind) => r.timers.push(kind),
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: () => {},
    readRefused: () => {},
    applyPause: () => false,
  };
  return r;
}

const cfg = (bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftConfig => ({
  ...defaultTimings,
  random: () => 0.5,
  preVote: false,
  leaseReads: true,
  maxClockDrift: 0.05,
  ...(bugs ? { plantedBugs: bugs } : {}),
  ...extra,
});
/** From a follower set like the leader, which refuses other candidates for 150 ms of its clock. */
const ack = (matchIndex: number, round: number, promise: number | undefined = 150 / 1.05): AppendEntriesReply =>
  ({ type: 'AppendEntriesReply', term: 1, success: true, matchIndex, round, promise });
const timeoutNows = (r: Rig): NodeId[] => r.sent.filter((s) => s.msg.type === 'TimeoutNow').map((s) => s.to);

/** Node 0 leading {0,1,2} in term 1, its no-op (index 1) on node 1 and committed, holding a lease. */
function leader(r: Rig, bugs?: PlantedBugs): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg(bugs));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onTimer('heartbeat');
  n.onMessage(1, ack(1, 1));
  assert.ok(n.holdsLease());
  return n;
}

test('transfer: TimeoutNow waits until the target holds the whole log', () => {
  const r = rig();
  const n = leader(r);
  r.sent.length = 0;
  assert.equal(n.transferLeadership(2), true);
  assert.deepEqual(timeoutNows(r), [], 'node 2 has nothing yet');
  assert.ok(r.timers.includes('transfer'));
  assert.equal(n.view().transferTarget, 2);
  n.onMessage(2, { ...ack(1, 1) });
  assert.deepEqual(timeoutNows(r), [2], 'caught up: told to campaign');
  n.onMessage(2, { ...ack(1, 1) });
  assert.deepEqual(timeoutNows(r), [2], 'once per attempt');
});

test('transfer: refused when not leader, to itself, to a non-voter, or while one is under way', () => {
  const r = rig();
  const n = leader(r);
  assert.equal(n.transferLeadership(0), false);
  assert.equal(n.transferLeadership(7), false);
  assert.equal(n.transferLeadership(1), true);
  assert.equal(n.transferLeadership(2), false);
  const f = new RaftNode(1, [0, 1, 2], rig().host, cfg());
  f.start();
  assert.equal(f.transferLeadership(2), false);
});

test('transfer: no writes or configuration changes while it runs; both resume when it is given up', () => {
  const r = rig();
  const n = leader(r);
  n.transferLeadership(2);
  assert.equal(n.propose('x'), null);
  assert.equal(n.changeConfig([0, 1]), null);
  n.onTimer('transfer');
  assert.equal(n.view().transferTarget, null);
  assert.notEqual(n.propose('x'), null);
});

test('transfer: the lease ends with TimeoutNow and stays ended for the term, even if the transfer is given up', () => {
  const r = rig();
  const n = leader(r);
  n.transferLeadership(1); // node 1 already holds index 1: TimeoutNow goes at once
  assert.deepEqual(timeoutNows(r), [1]);
  assert.equal(n.holdsLease(), false);
  n.onTimer('transfer');
  n.onTimer('heartbeat');
  n.onMessage(1, ack(1, 2));
  assert.equal(n.holdsLease(), false, 'the TimeoutNow may still be on its way');
  assert.equal(n.read(1), true, 'reads fall back to ReadIndex');
  assert.equal(n.stats.leaseHits, 0);
});

test('planted transferKeepsLease and leaseAfterAbortedTransfer', () => {
  const keep = leader(rig(), { transferKeepsLease: true });
  keep.transferLeadership(1);
  assert.equal(keep.holdsLease(), true);
  const r = rig();
  const abort = leader(r, { leaseAfterAbortedTransfer: true });
  abort.transferLeadership(1);
  assert.equal(abort.holdsLease(), false);
  abort.onTimer('transfer');
  assert.equal(abort.holdsLease(), true);
});

test('TimeoutNow: the target campaigns at once, skipping PreVote, with the transfer flag', () => {
  for (const [bugs, flag] of [[undefined, true], [{ transferWithoutFlag: true }, undefined]] as const) {
    const r = rig();
    const n = new RaftNode(1, [0, 1, 2], r.host, cfg(bugs, { preVote: true }));
    n.start();
    n.onMessage(0, { type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0, round: 1 });
    r.sent.length = 0;
    n.onMessage(0, { type: 'TimeoutNow', term: 1, leaderId: 0 });
    assert.equal(n.view().role, 'candidate');
    assert.equal(n.view().term, 2);
    const asks = r.sent.map((s) => s.msg).filter((m): m is RequestVote => m.type === 'RequestVote');
    assert.equal(asks.length, 2);
    assert.ok(asks.every((m) => m.preVote === undefined && m.transfer === flag));
  }
});

test('TimeoutNow from an earlier term is ignored', () => {
  const r = rig();
  const n = new RaftNode(1, [0, 1, 2], r.host, cfg(), { currentTerm: 3, votedFor: null, log: [], snapshot: null });
  n.start();
  n.onMessage(0, { type: 'TimeoutNow', term: 2, leaderId: 0 });
  assert.equal(n.view().role, 'follower');
  assert.equal(n.view().term, 3);
});

test('a voter in contact with the leader grants a transfer election, and refuses an ordinary one', () => {
  for (const [transfer, granted] of [[true, true], [false, false]] as const) {
    const r = rig();
    const n = new RaftNode(2, [0, 1, 2], r.host, cfg());
    n.start(); // with leases, a restart counts as contact
    n.onMessage(1, { type: 'RequestVote', term: 2, candidateId: 1, lastLogIndex: 0, lastLogTerm: 0, ...(transfer ? { transfer } : {}) });
    const reply = r.sent.at(-1)?.msg;
    assert.equal(reply?.type === 'RequestVoteReply' && reply.voteGranted, granted);
  }
});

// --- In the simulator ------------------------------------------------------------

const quiet = { nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 } } as const;

/**
 * Five servers, clients writing, no faults. Optionally cut the target off for a second first, so it
 * falls behind, and transfer the moment it is reconnected. Returns who leads 1 s later.
 */
function transferOnce(
  seed: number,
  lagging: boolean,
  extra: Partial<SimOptions> = {},
): { from: NodeId; to: NodeId; leader: NodeId | null; wins: number } {
  const sim = new Simulator({ seed, ...quiet, ...extra });
  let from: NodeId | null = null;
  while (from === null && sim.now < 2_000) {
    sim.runFor(5);
    from = sim.stableLeader();
  }
  assert.notEqual(from, null);
  const to = sim.ids.find((i) => i !== from) as NodeId;
  if (lagging) {
    sim.network.partition([[to], sim.ids.filter((i) => i !== to)]);
    sim.runFor(1_000);
    sim.network.heal();
  }
  assert.equal(sim.nodes[from as NodeId]?.transferLeadership(to), true);
  sim.runFor(1_000);
  return { from: from as NodeId, to, leader: sim.stableLeader(), wins: sim.transferWins };
}

test('a transfer to a caught-up follower hands over leadership, in its own election', () => {
  for (let seed = 1; seed <= 20; seed++) {
    const r = transferOnce(seed, false);
    assert.equal(r.leader, r.to, `seed ${seed}`);
    assert.equal(r.wins, 1, `seed ${seed}`);
  }
});

test('a transfer to a lagging follower waits for it to catch up, then hands over', () => {
  for (let seed = 1; seed <= 20; seed++) {
    const r = transferOnce(seed, true);
    assert.equal(r.leader, r.to, `seed ${seed}`);
    assert.equal(r.wins, 1, `seed ${seed}`);
  }
});

test('planted transferBeforeCaughtUp: a lagging target loses the election TimeoutNow starts', () => {
  // Random faults barely show it (62.4% of transfers won against 66.5% over 1,000 transfer-profile
  // seeds): a target is usually caught up already. Here it is 23 to 33 entries behind, and the
  // voters holding them refuse it. It still wins 2 of 20: the catch-up already in flight got there
  // first.
  let lost = 0;
  for (let seed = 1; seed <= 20; seed++) if (transferOnce(seed, true, { plantedBugs: { transferBeforeCaughtUp: true } }).wins === 0) lost++;
  assert.ok(lost >= 15, `lost ${lost} of 20`);
});

test('planted transferWithoutFlag: voters still in contact with the leader refuse the target', () => {
  // The target's raised term then deposes the leader anyway, and an ordinary election follows.
  for (let seed = 1; seed <= 20; seed++) {
    assert.equal(transferOnce(seed, false, { plantedBugs: { transferWithoutFlag: true } }).wins, 0, `seed ${seed}`);
  }
});

test('planted transferKeepsLease: the old leader serves on its lease while the target is elected', () => {
  // Seed 7 before shared read rounds; with them, the first catch is 3. With snapshots in pieces,
  // 10 (68 of seeds 1-500 caught, as before).
  assert.match(soak(10, { ...profiles.transfer, plantedBugs: { transferKeepsLease: true } }).violation ?? '', /lease overlap/);
  assert.equal(soak(10, profiles.transfer).violation, null);
});

test('planted leaseAfterAbortedTransfer: a TimeoutNow outlives the transfer it belonged to', () => {
  // Traced: leader 3 is asked to transfer to 4 at 18,767 ms and sends TimeoutNow, which takes the
  // slow path; it gives up at 19,142 and takes its lease back; the TimeoutNow reaches 4 at 19,764,
  // and 4 wins term 8 with the flag while 3's lease runs. That was seed 775; with pipelining the
  // first catch was 1143, and with shared read rounds 137. With snapshots in pieces it was 470 (6
  // of seeds 1-2,000, against 5 before), and since a gap is held only from a leader already matched
  // it was 1057 (4 of 2,000). Since a server outside its configuration forgets its leader after an
  // election timeout, 118 (5 of 2,000: 118, 784, 1167, 1272, 1440). None of these traced.
  assert.match(soak(118, { ...profiles.transfer, plantedBugs: { leaseAfterAbortedTransfer: true } }).violation ?? '', /lease overlap/);
  assert.equal(soak(118, profiles.transfer).violation, null);
});
