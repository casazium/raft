// Lease reads (dissertation 6.4.1) with clocks that drift.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import type { AppendEntriesReply, Host, Message, NodeId } from '../src/types.ts';

interface Rig {
  host: Host;
  sent: { to: NodeId; msg: Message }[];
  ready: number[];
  clock: { t: number };
}

function rig(): Rig {
  const r: Rig = { sent: [], ready: [], clock: { t: 1_000 }, host: undefined as unknown as Host };
  r.host = {
    now: () => r.clock.t,
    send: (to, msg) => r.sent.push({ to, msg }),
    setTimer: () => {},
    persist: () => {},
    sync: () => {},
    apply: () => {},
    snapshot: () => null,
    restore: () => {},
    readReady: (token) => r.ready.push(token),
  };
  return r;
}

const D = 0.05;
/** The lease length a correct leader uses at drift bound D: 150 x 0.95 / 1.05, about 135.7 ms. */
const LEASE = (defaultTimings.electionTimeoutMinMs * (1 - D)) / (1 + D);

const cfg = (bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftConfig => ({
  ...defaultTimings,
  random: () => 0.5,
  preVote: false,
  leaseReads: true,
  maxClockDrift: D,
  ...(bugs ? { plantedBugs: bugs } : {}),
  ...extra,
});
const ack = (matchIndex: number, round: number): AppendEntriesReply => ({ type: 'AppendEntriesReply', term: 1, success: true, matchIndex, round });

/** Node 0 leading {0,1,2} in term 1 with its no-op committed, and round 1 answered by node 1 at time 1000. */
function leader(r: Rig, bugs?: PlantedBugs, extra: Partial<RaftConfig> = {}): RaftNode {
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg(bugs, extra));
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onTimer('heartbeat'); // round 1, sent at 1000
  n.onMessage(1, ack(1, 1));
  assert.equal(n.view().commitIndex, 1);
  return n;
}

test('a leader answers reads on its lease until s + min x (1 - d) / (1 + d), then falls back to ReadIndex', () => {
  const r = rig();
  const n = leader(r);
  r.clock.t = 1_000 + LEASE - 0.1;
  r.sent.length = 0;
  assert.equal(n.read(1), true);
  assert.deepEqual(r.ready, [1], 'answered at once');
  assert.equal(n.stats.leaseHits, 1);
  assert.equal(r.sent.length, 0, 'no round trip');

  r.clock.t = 1_000 + LEASE;
  assert.equal(n.read(2), true);
  assert.deepEqual(r.ready, [1], 'lease over: waits for a round');
  assert.equal(n.stats.leaseHits, 1);
  assert.ok(r.sent.some((s) => s.msg.type === 'AppendEntries' && s.msg.round === 2));
  n.onMessage(2, ack(1, 2));
  assert.deepEqual(r.ready, [1, 2]);
  r.clock.t += 1;
  assert.equal(n.read(3), true);
  assert.deepEqual(r.ready, [1, 2, 3], 'round 2 renewed the lease');
});

test('the lease counts from when the round was sent, not when the replies came', () => {
  const r = rig();
  const n = leader(r);
  n.onTimer('heartbeat'); // round 2, sent at 1000
  r.clock.t = 1_000 + LEASE; // node 1's reply took the whole lease to arrive
  n.onMessage(1, ack(1, 2));
  n.read(1);
  assert.equal(n.stats.leaseHits, 0);
});

test('planted leaseFromReply: a slow reply starts a fresh lease', () => {
  const r = rig();
  const n = leader(r, { leaseFromReply: true });
  n.onTimer('heartbeat');
  r.clock.t = 1_000 + LEASE;
  n.onMessage(1, ack(1, 2));
  n.read(1);
  assert.equal(n.stats.leaseHits, 1);
});

test('planted leaseIgnoresDrift: the full election timeout', () => {
  const r = rig();
  const n = leader(r, { leaseIgnoresDrift: true });
  r.clock.t = 1_000 + LEASE + 10;
  n.read(1);
  assert.equal(n.stats.leaseHits, 1);
});

test('no lease before the leader has committed an entry of its term', () => {
  const r = rig();
  const n = new RaftNode(0, [0, 1, 2], r.host, cfg());
  n.start();
  n.onTimer('election');
  n.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  n.onTimer('heartbeat');
  n.onMessage(1, ack(0, 1)); // answers round 1 but does not have the no-op yet
  assert.equal(n.view().commitIndex, 0);
  n.read(1);
  assert.equal(n.stats.leaseHits, 0);
});

test('a configuration change ends the lease; rounds under the new configuration start one', () => {
  const r = rig();
  const m = new RaftNode(0, [0, 1, 2, 3], r.host, cfg(undefined, { initialVoters: [0, 1, 2] }));
  m.start();
  m.onTimer('election');
  m.onMessage(1, { type: 'RequestVoteReply', term: 1, voteGranted: true });
  m.onTimer('heartbeat');
  m.onMessage(1, ack(1, 1));
  assert.ok(m.changeConfig([0, 1, 2, 3]));
  m.read(1);
  assert.equal(m.stats.leaseHits, 0, 'round 1 was answered under the old configuration');
  m.onTimer('heartbeat'); // round 3 (the read took round 2)
  m.onMessage(1, ack(2, 3));
  m.onMessage(3, ack(2, 3));
  m.read(2);
  assert.equal(m.stats.leaseHits, 1, 'a majority of {0,1,2,3} answered a round sent after the change');
});

test('with leases, a restarted server refuses votes for a minimum election timeout', () => {
  const vote = { type: 'RequestVote', term: 5, candidateId: 1, lastLogIndex: 9, lastLogTerm: 4 } as const;
  for (const [bugs, granted] of [[undefined, false], [{ noContactOnStart: true }, true]] as const) {
    const r = rig();
    const n = new RaftNode(2, [0, 1, 2], r.host, cfg(bugs), { currentTerm: 3, votedFor: null, log: [], snapshot: null });
    n.start();
    n.onMessage(1, vote);
    const reply = r.sent.at(-1)?.msg;
    assert.equal(reply?.type === 'RequestVoteReply' && reply.voteGranted, granted);
    if (!granted) {
      n.onTimer('contact');
      n.onMessage(1, vote);
      const again = r.sent.at(-1)?.msg;
      assert.equal(again?.type === 'RequestVoteReply' && again.voteGranted, true, 'and grants once it has passed');
    }
  }
});

// --- In the simulator ------------------------------------------------------------

import { Simulator, InvariantViolation, type SimOptions } from '../sim/simulator.ts';
import { profiles, soak } from '../sim/scenario.ts';

/**
 * Three servers, no random faults. Cut one follower off long enough that it is pre-voting on its
 * own timer; then isolate the leader and, in the same instant, restart the other follower, which
 * had just answered the leader's round and so is part of its lease. The cut-off follower now asks
 * the restarted one for its vote while the old leader's lease still runs. Returns the violation,
 * or null.
 */
function restartInsideLease(seed: number, extra: Partial<SimOptions> = {}): string | null {
  const sim = new Simulator({
    seed,
    nodeCount: 3,
    reads: 'lease',
    nemesis: false,
    workload: false,
    network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 },
    ...extra,
  });
  try {
    let leader: NodeId | null = null;
    while (leader === null && sim.now < 2_000) {
      sim.runFor(5);
      leader = sim.stableLeader();
    }
    assert.notEqual(leader, null);
    const [a, b] = sim.ids.filter((i) => i !== leader) as [NodeId, NodeId];
    sim.network.partition([[leader as NodeId, a], [b]]);
    sim.runFor(1_000);
    sim.network.partition([[leader as NodeId], [a, b]]);
    sim.crash(a, 'process');
    sim.restart(a);
    sim.runFor(1_000);
    return null;
  } catch (err) {
    if (err instanceof InvariantViolation) return err.message;
    throw err;
  }
}

test('planted noContactOnStart: a restarted voter elects a new leader inside the old one’s lease', () => {
  // Random faults never lined this up in 8,000 seeds of the harshest mix: the restart has to land
  // inside a lease the server helped grant, with a candidate ready to ask it. Scripted instead.
  let caught: number | null = null;
  for (let seed = 1; seed <= 20 && caught === null; seed++) {
    if (restartInsideLease(seed, { plantedBugs: { noContactOnStart: true } })) caught = seed;
  }
  assert.notEqual(caught, null, 'not caught in 20 scripted runs');
  assert.match(restartInsideLease(caught as number, { plantedBugs: { noContactOnStart: true } }) ?? '', /lease overlap/);
  for (let seed = 1; seed <= 20; seed++) assert.equal(restartInsideLease(seed), null, `seed ${seed} without the bug`);
});

test('planted leaseIgnoresDrift: a slow leader’s lease outlives fast followers’ promises', () => {
  // Lease profile seed 3778 since a gap is held only from a leader already matched (9 of seeds
  // 1-20,000). Before that, 477 (985 before snapshots in pieces, 3 of seeds 1-2,500 either way; 2068
  // before pipelining): every clock 20% fast or slow. Traced at
  // harsh seed 1670: leader 0 (clock 0.8) sends round 29 at 2,027 ms, answered by node 4 (clock 1.2), and is isolated at
  // 2,070. Node 4's 150 ms promise ends near 2,175; node 5 wins term 2 at 2,211 with its vote.
  // The correct lease (100 ms of the slow clock) ended at 2,152; the planted one runs to ~2,214.
  assert.match(soak(3778, { ...profiles.lease, plantedBugs: { leaseIgnoresDrift: true } }).violation ?? '', /lease overlap/);
  assert.equal(soak(3778, profiles.lease).violation, null);
});

test('planted leaseFromReply: a late reply restarts the lease', () => {
  // Not found in 4,000 lease-profile seeds; caught with uniform clocks and faults every 30-300 ms.
  // Traced: leader 3's confirmed round advanced on replies delivered late (slow path), the planted
  // lease restarted from their arrival, and node 0 won term 7 inside it. That was seed 2586; with
  // pipelining the first catch was 4391, and with shared read rounds 6488. Since a gap is held only
  // from a leader already matched it is 444 (5 of 15,000). Only the first was traced.
  const opts = {
    reads: 'lease',
    clockDrift: 0.2,
    spares: 2,
    nemesis: { reconfigure: true, bounce: true, minIntervalMs: 30, maxIntervalMs: 300 },
  } as const;
  assert.match(soak(444, { ...opts, plantedBugs: { leaseFromReply: true } }).violation ?? '', /lease overlap/);
  assert.equal(soak(444, opts).violation, null);
});
