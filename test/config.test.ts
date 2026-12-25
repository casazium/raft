// Settings a node refuses (DECISIONS.md, "Settings that cannot work"), and the nearest ones it takes.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RaftNode, checkConfig, defaultTimings, type RaftConfig } from '../src/node.ts';
import type { Host, PersistentState } from '../src/types.ts';
import { soak } from '../sim/scenario.ts';

const cluster = [0, 1, 2, 3];
const MOST = Number.MAX_SAFE_INTEGER;
/** What JavaScript callers can pass wherever a number is asked for, and no setting takes. */
const NOT_NUMBERS = [NaN, '100', '200', null, undefined, true, 5n];

const CASES: { name: keyof RaftConfig; good: unknown[]; bad: unknown[]; says: RegExp }[] = [
  { name: 'electionTimeoutMinMs', good: [51, 150.5, 300], bad: [0, -150, Infinity, MOST + 1, ...NOT_NUMBERS], says: /positive and finite/ },
  { name: 'electionTimeoutMaxMs', good: [150, 150.5, MOST], bad: [149, 0, -300, Infinity, MOST + 1, ...NOT_NUMBERS], says: /finite and at least electionTimeoutMinMs, 150/ },
  { name: 'heartbeatIntervalMs', good: [0.5, 1, 149, 149.5], bad: [150, 300, 0, -50, Infinity, ...NOT_NUMBERS], says: /positive and less than electionTimeoutMinMs, 150/ },
  { name: 'maxEntriesPerMessage', good: [1, MOST], bad: [0, -1, 1.5, Infinity, MOST + 1, ...NOT_NUMBERS], says: /a positive integer/ },
  { name: 'snapshotThreshold', good: [0, -1, 1, 2.5, Infinity], bad: NOT_NUMBERS, says: /a number \(0: no snapshots\)/ },
  // null and undefined are the default for the last three.
  { name: 'maxClockDrift', good: [0, 0.01, 0.999, null, undefined], bad: [-0.01, -1, 1, 20, Infinity, NaN, '0.1', true], says: /a fraction from 0 up to, not including, 1/ },
  { name: 'snapshotChunkSize', good: [1, MOST, null, undefined], bad: [0, -1, 1.5, Infinity, MOST + 1, NaN, '10', true], says: /a positive integer/ },
  { name: 'trailingEntries', good: [0, 1, MOST, null, undefined], bad: [-1, 1.5, Infinity, MOST + 1, NaN, '10', true], says: /a whole number, 0 or more/ },
  { name: 'initialVoters', good: [[0], [3, 1], [0, 1, 2, 3], null, undefined], bad: [[], [0, 0], [0, 1, 2, 1], ['a', 'a']], says: /distinct servers, at least one/ },
];

const build = (extra: object) => new RaftNode(0, cluster, {} as Host, { ...defaultTimings, random: () => 0.5, ...extra } as RaftConfig);
const show = (v: unknown) => `${typeof v} ${Array.isArray(v) ? `[${v}]` : String(v)}`;

test('a node refuses each setting that cannot work, naming it and its value', () => {
  for (const { name, bad, says } of CASES) {
    for (const v of bad) {
      const value = Array.isArray(v) ? (typeof v[0] === 'string' ? '["a","a"]' : `[${v}]`) : typeof v === 'string' ? `"${v}"` : String(v);
      assert.throws(() => build({ [name]: v }), (e: unknown) => {
        assert.ok(e instanceof RangeError, `${name} ${show(v)}: ${e}`);
        assert.ok(e.message.startsWith(`${name} must be `), e.message);
        assert.match(e.message, says);
        assert.ok(e.message.endsWith(`, not ${value}`), e.message);
        return true;
      }, `${name} ${show(v)}`);
    }
  }
});

test('a node takes each setting up to its limits, and the defaults', () => {
  build({});
  for (const { name, good } of CASES) {
    for (const v of good) assert.doesNotThrow(() => build({ [name]: v }), `${name} ${show(v)}`);
  }
});

test('with no initial voters given, the cluster itself must be distinct servers, at least one', () => {
  const config = { ...defaultTimings, random: () => 0.5 };
  for (const bad of [[], [0, 1, 1]]) assert.throws(() => checkConfig(config, bad), /^RangeError: initialVoters must be distinct/, `[${bad}]`);
  checkConfig(config, [7]);
  checkConfig({ ...config, initialVoters: [1] }, [0, 1, 1]); // voters given: only they count votes
});

test('a server with no others may have any heartbeat interval: it sends none', () => {
  const config = { ...defaultTimings, random: () => 0.5, heartbeatIntervalMs: 5_000 };
  checkConfig(config, [0]);
  assert.throws(() => checkConfig(config, [0, 1]), /^RangeError: heartbeatIntervalMs must be/);
  assert.throws(() => checkConfig({ ...config, heartbeatIntervalMs: 0 }, [0]), /^RangeError: heartbeatIntervalMs must be/);
});

test('a first voter outside the cluster is refused only where this server may lead by that list', () => {
  const config = { ...defaultTimings, random: () => 0.5, initialVoters: [1, 2, 3] };
  const make = (id: number, cluster: number[], persisted?: PersistentState) => new RaftNode(id, cluster, {} as Host, config, persisted);
  assert.throws(() => make(2, [2, 3, 4]), /^RangeError: initialVoters names servers outside the cluster: 1$/);
  make(2, [1, 2, 3, 4]);
  // Server 1 has been removed since, and 4 added. Restarted from what it stored, server 2 has the
  // later configuration; a new server 4 is no voter by the first list, and learns it from a leader.
  const stored = { currentTerm: 3, votedFor: null, log: [], snapshot: { lastIncludedIndex: 9, lastIncludedTerm: 3, config: [2, 3, 4], data: {} } };
  assert.deepEqual(make(2, [2, 3, 4], stored).view().voters, [2, 3, 4]);
  make(4, [2, 3, 4]);
});

test('the simulator refuses them too, rather than running a cluster that cannot settle', () => {
  assert.throws(() => soak(1, { timings: { heartbeatIntervalMs: 150 } }), /^RangeError: heartbeatIntervalMs must be/);
});
