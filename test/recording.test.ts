// Recording a node at its boundary and replaying it into a fresh one (sim/recording.ts).
// `npm run test:replay` does this for every simulator the suite makes; these check the machinery.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, defaultTimings } from '../src/node.ts';
import { NodeRecorder, ReplayMismatch, enc, replay } from '../sim/recording.ts';
import { profiles, soak } from '../sim/scenario.ts';
import type { Simulator } from '../sim/simulator.ts';

function recorded(seed: number, opts = {}) {
  let sim!: Simulator;
  const result = soak(seed, { ...opts, recordNodes: true }, (s) => (sim = s));
  return { result, recordings: sim.recordings.map((r) => r.lines) };
}

const cfg = { ...defaultTimings, preVote: false };
const fails = (lines: string[], pattern: RegExp) => assert.throws(() => replay(lines), (e: unknown) => e instanceof ReplayMismatch && pattern.test(e.message));

test('recording leaves a run unchanged, and every incarnation replays exactly', () => {
  for (const profile of ['default', 'lease', 'membership'] as const) {
    const { result, recordings } = recorded(1, profiles[profile]);
    assert.deepEqual(result, soak(1, profiles[profile]), profile);
    assert.ok(recordings.length > 3, `${profile}: restarts make new incarnations`);
    for (const lines of recordings) assert.equal(replay(lines), lines.length);
  }
});

test('a refused read is recorded as such, and its replay checks it', () => {
  const { recordings } = recorded(1, profiles.follower);
  const all = recordings.flat();
  const refused = all.filter((l) => l.startsWith('["refused",'));
  assert.ok(refused.length > 0, 'follower seed 1 has refusals');
  for (const lines of recordings) assert.equal(replay(lines), lines.length);
  const lines = recordings.find((ls) => ls.some((l) => l.startsWith('["refused",'))) as string[];
  const i = lines.findIndex((l) => l.startsWith('["refused",'));
  const other = lines.with(i, (lines[i] as string).replace(/\d+/, (m) => String(Number(m) + 1)));
  fails(other, new RegExp(`^line ${i + 1}: expected \\["refused"`));
});

test('a replay fails at the first line the node does not reproduce', () => {
  const lines = recorded(1).recordings[0] as string[];
  const at = (kind: string) => lines.findIndex((l, i) => i > 50 && l.startsWith(`["${kind}"`));
  const bump = (i: number) => lines.with(i, (lines[i] as string).replace(/\d+/, (m) => String(Number(m) + 1)));
  for (const kind of ['send', 'timer', 'persist', 'apply']) fails(bump(at(kind)), new RegExp(`^line ${at(kind) + 1}: expected`));
  // An answer is an input: a different random number shows up in what the node does with it.
  fails(bump(at('rand')), /expected \["timer","election"/);
  const s = at('send'); // a call the recording has and the node does not make
  fails(lines.toSpliced(s, 0, '["sync"]'), new RegExp(`^line ${s + 1}: expected \\["sync"\\]`));
  fails(lines.slice(0, -1), /was never reproduced/);
  const head = JSON.parse(lines[0] as string);
  head[1].config.preVote = false;
  fails([JSON.stringify(head), ...lines.slice(1)], /expected/);
});

test('a run whose host throws (an invariant broke) replays up to the throw', () => {
  const lines: string[] = [];
  const rec = new NodeRecorder({ id: 0, cluster: [0], config: { ...cfg }, persisted: null }, (l) => lines.push(l));
  let syncs = 0;
  const host = rec.host({
    now: () => 0, send: () => {}, setTimer: () => {}, persist: () => {}, apply: () => {},
    snapshot: () => null, restore: () => {}, readReady: () => {}, readRefused: () => {}, applyPause: () => false,
    sync: () => {
      if (++syncs === 2) throw new Error('invariant');
    },
  });
  const n = new RaftNode(0, [0], host, { ...cfg, random: rec.random(() => 0.5) });
  rec.wrap(n);
  n.start();
  n.onTimer('election'); // a single server elects itself: sync 1
  assert.throws(() => n.propose('x'), /invariant/); // sync 2 throws
  assert.equal(lines.at(-1), '["throw"]');
  assert.equal(lines.at(-2), '["sync"]');
  assert.equal(replay(lines), lines.length);
  fails([...lines, '["sync"]'], /a line after the run ended/);
});

test('a recording refuses values JSON would change, and host questions outside an input', () => {
  assert.throws(() => enc({ x: Infinity }), /non-finite/);
  assert.throws(() => enc([1, undefined]), /undefined in an array/);
  const rec = new NodeRecorder({ id: 0, cluster: [0], config: {} as never, persisted: null });
  const host = rec.host({ now: () => 0 } as never);
  rec.wrap({} as never);
  assert.throws(() => host.now(), /outside a recorded input/);
});
