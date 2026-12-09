// The mutant runner's judgments (scripts/mutate.ts): what counts as caught, and what is reported
// instead of being counted either way.
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parse, parseArgs, plant, verdict, type Status } from '../scripts/mutate.ts';
import { MUTANTS, type Mutant } from './mutants.ts';

const m: Mutant = { name: 'm', path: 'f.ts', edits: [['a', 'b']], file: 't.test.ts', tests: ['one', 'two'] };
const P = 'pass', F = 'fail', S = 'skip';
const run = (results: Record<string, Status>, timedOut = false) =>
  ({ results: new Map(Object.entries(results)), duplicates: new Set<string>(), timedOut });
const clean = run({ one: P, two: P, other: P });

test('caught only when one of its own tests fails', () => {
  assert.equal(verdict(m, clean, run({ one: P, two: F, other: P })), 'caught');
  assert.equal(verdict(m, clean, run({ one: F, two: F })), 'caught');
  assert.equal(verdict(m, clean, run({ one: P, two: P, other: F })), 'SURVIVED'); // a failure elsewhere
  assert.equal(verdict(m, clean, run({ one: P, two: P })), 'SURVIVED');
});

test('a caught test wins over a timeout; a timeout without one is not a pass', () => {
  assert.equal(verdict(m, clean, run({ one: F }, true)), 'caught');
  assert.equal(verdict(m, clean, run({ one: P }, true)), 'TIMED OUT');
  assert.equal(verdict(m, clean, run({}, true)), 'TIMED OUT');
});

test('none of its tests ran is reported, not counted as caught or survived', () => {
  assert.match(verdict(m, clean, run({ other: F })), /^NOT RUN/);
  assert.match(verdict(m, clean, run({})), /^NOT RUN/);
  // One of two ran and passed: that is a survival, not "not run".
  assert.equal(verdict(m, clean, run({ one: P })), 'SURVIVED');
});

test('tests that fail, time out or are missing unmutated leave the mutant unchecked', () => {
  assert.match(verdict(m, run({ one: P, two: F }), run({ one: F })), /^NOT CHECKED, its tests fail, are skipped or do not run unmutated: \["two"\]/);
  assert.match(verdict(m, run({ one: P }), run({ one: F })), /^NOT CHECKED.*\["two"\]/);
  assert.match(verdict(m, run({ one: P, two: P }, true), run({ one: F })), /^NOT CHECKED, its tests time out unmutated/);
});

test('a test skipped unmutated leaves the mutant unchecked', () => {
  assert.match(verdict(m, run({ one: P, two: S }), run({ one: F, two: S })), /^NOT CHECKED.*\["two"\]/);
});

test("the reporter's lines: statuses by name, duplicates noted, other output ignored", () => {
  const r = parse([
    '{"name":"a","status":"pass"}', 'plain output', '{"name":"b \\" q","status":"fail"}',
    '{"name":"c","status":"skip"}', '{"name":"a","status":"fail"}', '',
  ].join('\n'), false);
  assert.deepEqual([...r.results], [['a', 'fail'], ['b " q', 'fail'], ['c', 'skip']]);
  assert.deepEqual([...r.duplicates], ['a']);
  assert.equal(r.timedOut, false);
  assert.equal(parse('', true).timedOut, true);
});

test('arguments: names, --list, --find and --timeout; a flag without its value is refused', () => {
  assert.deepEqual(parseArgs(['x', '--timeout', '30', 'y', '--find', 't.test.ts']), { names: ['x', 'y'], list: false, find: 't.test.ts', timeoutS: 30 });
  assert.deepEqual(parseArgs([]), { names: [], list: false, find: undefined, timeoutS: 600 });
  assert.equal(parseArgs(['--list']).list, true);
  assert.throws(() => parseArgs(['--timeout']), /--timeout needs a value/);
  assert.throws(() => parseArgs(['--timeout', '--list']), /--timeout needs a value/);
  assert.throws(() => parseArgs(['--find']), /--find needs a value/);
  assert.throws(() => parseArgs(['--timeout', '0']), /positive number of seconds, not 0/);
  assert.throws(() => parseArgs(['--timeout', 'abc']), /not abc/);
  assert.throws(() => parseArgs(['--runs', '2']), /unknown option --runs/);
});

test('planting replaces each text found exactly once, in order; otherwise it is stale', () => {
  const root = mkdtempSync(join(tmpdir(), 'mutate-test-'));
  try {
    mkdirSync(join(root, 'x'));
    const p = join(root, 'x/f.ts');
    const put = (s: string) => writeFileSync(p, s);
    const at = (edits: Mutant['edits']): Mutant => ({ ...m, path: 'x/f.ts', edits });
    put('alpha beta gamma');
    assert.equal(plant(root, at([['beta', 'BETA'], ['BETA gamma', 'done']])), null);
    assert.equal(readFileSync(p, 'utf8'), 'alpha done');
    put('alpha beta');
    assert.equal(plant(root, at([['delta', 'x']])), 'x/f.ts: found 0 times: "delta"');
    assert.equal(readFileSync(p, 'utf8'), 'alpha beta'); // left as it was
    put('a $& a');
    assert.equal(plant(root, at([['a $&', 'b']])), null);
    assert.equal(readFileSync(p, 'utf8'), 'b a'); // no replacement patterns in the new text
    put('x x');
    assert.equal(plant(root, at([['x', 'y']])), 'x/f.ts: found 2 times: "x"');
    put('one');
    assert.equal(plant(root, at([['one', '$&$&']])), null);
    assert.equal(readFileSync(p, 'utf8'), '$&$&');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('the list: unique names, each with edits and tests, and a test file named as one', () => {
  assert.equal(new Set(MUTANTS.map((x) => x.name)).size, MUTANTS.length);
  for (const x of MUTANTS) {
    assert.ok(x.edits.length > 0 && x.tests.length > 0, x.name);
    assert.ok(x.file.endsWith('.test.ts'), x.name);
    for (const [old, neu] of x.edits) assert.notEqual(old, neu, x.name);
  }
});
