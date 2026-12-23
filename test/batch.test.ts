// Batching (dissertation 10.2.2): a node holds what it would send until the host ends the batch,
// then sends one AppendEntries per peer, syncs once, and releases everything.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings, type PlantedBugs } from '../src/node.ts';
import type { AppendEntries, AppendEntriesReply, Host, Message, NodeId } from '../src/types.ts';
import { profiles, soak } from '../sim/scenario.ts';
import { Simulator } from '../sim/simulator.ts';

/** Every host call in order: 'sync', `send ${to} ${type}`, 'apply'. */
function recorder() {
  const calls: string[] = [];
  const sent: { to: NodeId; msg: Message }[] = [];
  const host: Host = {
    now: () => 0,
    send: (to, msg) => {
      calls.push(`send ${to} ${msg.type}`);
      sent.push({ to, msg });
    },
    setTimer: () => {},
    persist: () => {},
    sync: () => calls.push('sync'),
    apply: () => calls.push('apply'),
    snapshot: () => null,
    restore: () => {},
    readReady: () => {},
    readRefused: () => {},
    applyPause: () => false,
  };
  return { host, calls, sent };
}

const config = (batch: boolean, bugs?: PlantedBugs) => ({
  ...defaultTimings, random: () => 0.5, preVote: false, batch, ...(bugs ? { plantedBugs: bugs } : {}),
});

/** Node 0 of `ids`, leader of term 2 (elected by node 1's vote if there is one), its batch ended. */
function leader(ids: NodeId[], bugs?: PlantedBugs) {
  const r = recorder();
  const n = new RaftNode(0, ids, r.host, config(true, bugs), { currentTerm: 1, votedFor: null, log: [], snapshot: null });
  n.start();
  n.onTimer('election');
  n.endBatch();
  if (ids.length > 1) n.onMessage(1, { type: 'RequestVoteReply', term: 2, voteGranted: true });
  n.endBatch();
  assert.equal(n.view().role, 'leader');
  r.calls.length = 0;
  r.sent.length = 0;
  return { n, r };
}

test('batching: writes in one batch go out in one AppendEntries per peer, after one sync', () => {
  const { n, r } = leader([0, 1, 2]);
  n.propose('x');
  n.propose('y');
  n.propose('z');
  assert.deepEqual(r.calls, [], 'nothing synced or sent before the batch ends');
  n.endBatch();
  assert.deepEqual(r.calls, ['sync', 'send 1 AppendEntries', 'send 2 AppendEntries']);
  const ae = r.sent[0]?.msg as AppendEntries;
  assert.deepEqual(ae.entries.map((e) => e.command), ['x', 'y', 'z']);
  n.endBatch();
  assert.equal(r.calls.length, 3, 'an empty batch does nothing');
});

test('batching: a follower syncs once for the requests in a batch, then answers each', () => {
  const r = recorder();
  const f = new RaftNode(1, [0, 1, 2], r.host, config(true), { currentTerm: 1, votedFor: null, log: [], snapshot: null });
  f.start();
  const ae = (prevLogIndex: number, command: string): AppendEntries => ({
    type: 'AppendEntries', term: 1, leaderId: 0, prevLogIndex, prevLogTerm: prevLogIndex === 0 ? 0 : 1,
    entries: [{ term: 1, command }], leaderCommit: 0, round: 0,
  });
  f.onMessage(0, ae(0, 'a'));
  f.onMessage(0, ae(1, 'b'));
  assert.deepEqual(r.calls, []);
  f.endBatch();
  assert.deepEqual(r.calls, ['sync', 'send 0 AppendEntriesReply', 'send 0 AppendEntriesReply']);
  assert.deepEqual(r.sent.map((s) => (s.msg as AppendEntriesReply).matchIndex), [1, 2]);
});

test('batching: a leader alone a majority commits its writes only once they are synced', () => {
  const { n, r } = leader([0]);
  n.propose('x');
  assert.equal(n.view().commitIndex, 1, 'only the no-op, synced in the last batch');
  n.endBatch();
  assert.equal(n.view().commitIndex, 2);
  assert.deepEqual(r.calls, ['sync', 'apply']);
  // Planted: counted before the sync, so a power failure now would lose an applied write.
  const bug = leader([0], { batchCountsUnsynced: true });
  bug.n.propose('x');
  assert.equal(bug.n.view().commitIndex, 2);
  assert.deepEqual(bug.r.calls, ['apply']);
});

test('batching off: endBatch does nothing, and every write syncs and sends as it goes', () => {
  const r = recorder();
  const n = new RaftNode(0, [0], r.host, config(false), { currentTerm: 1, votedFor: null, log: [], snapshot: null });
  n.start();
  n.onTimer('election');
  r.calls.length = 0;
  n.propose('x');
  assert.deepEqual(r.calls, ['sync', 'apply']);
  n.endBatch();
  assert.equal(n.batchPending(), false);
  assert.deepEqual(r.calls, ['sync', 'apply']);
});

test('batching under load: far more writes; follower seeds 1-10 stay safe', () => {
  const run = (batch: boolean) => {
    const sim = new Simulator({
      seed: 1, nemesis: false, network: { dropRate: 0, duplicateRate: 0, longDelayRate: 0 }, batch,
      workload: { clients: 50, minIntervalMs: 0, maxIntervalMs: 0 },
      load: { messageMs: 0.1, requestMs: 0.1, syncMs: 1 },
    });
    sim.runFor(3_000);
    return sim.clientHistory().filter((o) => o.kind !== 'get' && o.retMs !== undefined).length;
  };
  const on = run(true);
  const off = run(false);
  assert.ok(on > 2 * off, `${on} writes batched against ${off}`);
  const load = { messageMs: 0.05, requestMs: 0.05, syncMs: 0.5 };
  for (let seed = 1; seed <= 10; seed++) {
    const r = soak(seed, { ...profiles.follower, batch: true, load });
    assert.equal(r.violation, null, `seed ${seed}`);
    assert.ok(r.settled, `seed ${seed} settled`);
  }
});

test('planted batchCountsUnsynced: a single server loses a write it applied, in a power failure', () => {
  // One server, batching, load on, ten clients back to back, the default faults. Caught at 13 of
  // seeds 1-100 (2 first), each clean without the bug; none of 1-100 with three servers, where
  // the leader's own copy never decides a majority.
  const opts = {
    ...profiles.default, nodeCount: 1, batch: true,
    load: { messageMs: 0.1, requestMs: 0.1, syncMs: 1 },
    workload: { clients: 10, minIntervalMs: 0, maxIntervalMs: 5 },
  } as const;
  assert.match(soak(2, { ...opts, plantedBugs: { batchCountsUnsynced: true } }).violation ?? '', /state machine safety/);
  assert.equal(soak(2, opts).violation, null);
});
