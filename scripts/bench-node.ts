// The node alone, with no I/O: three nodes in one process, messages handed over in memory, storage
// and syncs counted but not done. Measures what the protocol code itself costs per committed entry,
// so the TypeScript and Python nodes can be compared on the same work. python/tests/bench_node.py
// is the same benchmark, line for line; both print the messages delivered and the records persisted,
// which must match, since the Python node replays the TypeScript one exactly. Each window has one
// untimed run first, and every run of a window must make the same counts.
// Usage: node scripts/bench-node.ts [--entries N] [--window W,...] [--runs R]
import { parseArgs } from 'node:util';
import { RaftNode } from '../src/node.ts';
import type { Host, LogEntry, Message, NodeId, PersistRecord, Snapshot, TimerKind } from '../src/types.ts';

const { values } = parseArgs({
  options: {
    entries: { type: 'string', default: '20000' },
    window: { type: 'string', default: '1,10,100' },
    runs: { type: 'string', default: '3' },
  },
});

interface Counts { messages: number; records: number; syncs: number }

function run(entries: number, window: number): { seconds: number; counts: Counts } {
  const ids: NodeId[] = [1, 2, 3];
  const queue: [NodeId, NodeId, Message][] = [];
  const counts: Counts = { messages: 0, records: 0, syncs: 0 };
  const applied = new Map<NodeId, number>();
  const nodes = new Map<NodeId, RaftNode>();
  for (const id of ids) {
    let kv: Record<string, string> = {};
    applied.set(id, 0);
    const host: Host = {
      send: (to: NodeId, msg: Message) => { queue.push([id, to, msg]); },
      now: () => 0,
      setTimer: (_kind: TimerKind, _ms: number) => {},
      persist: (_r: PersistRecord) => { counts.records++; },
      sync: () => { counts.syncs++; },
      apply: (_index: number, entry: LogEntry) => {
        const c = entry.command as { op?: string; key?: string; value?: string } | null;
        if (c && c.op === 'put') kv[c.key!] = c.value!;
        applied.set(id, applied.get(id)! + 1);
      },
      snapshot: () => ({ ...kv }),
      restore: (s: Snapshot) => { kv = { ...(s.data as Record<string, string>) }; },
      readReady: (_t: number) => {},
      readRefused: () => {},
      applyPause: () => false,
    };
    const config = {
      electionTimeoutMinMs: 150, electionTimeoutMaxMs: 300, heartbeatIntervalMs: 50,
      maxEntriesPerMessage: 64, snapshotThreshold: 32, batch: true, random: () => 0.5,
    };
    nodes.set(id, new RaftNode(id, ids, host, config));
  }
  for (const n of nodes.values()) n.start();

  // One round: deliver everything queued, then end each node's batch (the host does that when its
  // inbox is empty). Messages sent while ending a batch go in the next round.
  const settle = () => {
    for (const n of nodes.values()) if (n.batchPending()) n.endBatch();
    while (queue.length > 0) {
      const round = queue.splice(0, queue.length);
      for (const [from, to, msg] of round) {
        counts.messages++;
        nodes.get(to)!.onMessage(from, msg);
      }
      for (const n of nodes.values()) if (n.batchPending()) n.endBatch();
    }
  };

  const leader = nodes.get(1)!;
  leader.onTimer('election');
  settle();
  if (leader.view().role !== 'leader') throw new Error('node 1 did not win');
  const base = applied.get(1)!;

  const start = performance.now();
  let proposed = 0;
  while (proposed < entries) {
    const n = Math.min(window, entries - proposed);
    for (let k = 0; k < n; k++) {
      const i = proposed + k;
      if (leader.propose({ op: 'put', key: `k${i % 100}`, value: `v${i}` }) === null) throw new Error('refused');
    }
    proposed += n;
    settle();
    if (applied.get(1)! - base < proposed) throw new Error(`only ${applied.get(1)! - base} of ${proposed} applied`);
  }
  const seconds = (performance.now() - start) / 1000;
  for (const id of ids) {
    if (applied.get(id)! - base < entries - window) throw new Error(`node ${id} applied ${applied.get(id)! - base}`);
  }
  return { seconds, counts };
}

const entries = Number(values.entries);
const runs = Number(values.runs);
console.log(`node ${process.version}, ${entries} entries, ${runs} runs per window`);
for (const w of values.window.split(',').map(Number)) {
  run(entries, w); // untimed: lets the JIT compile before anything is measured
  const results = [];
  for (let r = 0; r < runs; r++) results.push(run(entries, w));
  const c = results[0]!.counts;
  for (const x of results) {
    if (x.counts.messages !== c.messages || x.counts.records !== c.records || x.counts.syncs !== c.syncs) {
      throw new Error(`run counts differ: ${JSON.stringify(results.map((y) => y.counts))}`);
    }
  }
  const rates = results.map((x) => Math.round(entries / x.seconds));
  const us = results.map((x) => ((x.seconds * 1e6) / entries).toFixed(1));
  console.log(
    `window ${w}: entries/s ${rates.join(' ')}; us/entry ${us.join(' ')}; ` +
      `messages ${c.messages} records ${c.records} syncs ${c.syncs}`,
  );
}
