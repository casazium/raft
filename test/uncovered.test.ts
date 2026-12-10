// The coverage report by line (scripts/uncovered.ts): what lcov it reads, what it lists, and what it refuses.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { format, parseLcov } from '../scripts/uncovered.ts';

const record = (file: string, body: string[]) => [`SF:${file}`, ...body, 'end_of_record'].join('\n');

// Functions as Node lists them, not in line order, with a name used twice (two classes' methods).
const SAMPLE = ['TN:', record('src/a.ts', [
  'FN:30,f,with,commas', 'FN:3,covered', 'FN:20,<instance_members_initializer>', 'FN:9,never', 'FN:40,get', 'FN:50,get',
  'FNDA:0,f,with,commas', 'FNDA:5,covered', 'FNDA:0,<instance_members_initializer>', 'FNDA:0,never', 'FNDA:0,get', 'FNDA:2,get',
  'FNF:6', 'FNH:2',
  'BRDA:12,0,0,7', 'BRDA:14,1,0,0', 'BRDA:4,2,0,-', 'BRDA:14,3,0,0', 'BRF:4', 'BRH:1',
  'DA:1,1', 'DA:9,0', 'DA:2,0', 'DA:3,12', 'LF:4', 'LH:2',
]), record('src/b.ts', ['FN:1,f', 'FNDA:1,f', 'BRDA:1,0,0,1', 'DA:1,1']), ''].join('\n');

test('lists the lines, branches and functions never run, per file, in line order', () => {
  assert.deepEqual(parseLcov(SAMPLE), [
    {
      file: 'src/a.ts',
      lines: [2, 9],
      branches: [4, 14, 14], // "-" (a branch on a line never run) counts; a line holding two lists both
      functions: [
        { name: 'never', line: 9 }, { name: '<instance_members_initializer>', line: 20 },
        { name: 'f,with,commas', line: 30 }, { name: 'get', line: 40 }, // the first get, not the second
      ],
    },
    { file: 'src/b.ts', lines: [], branches: [], functions: [] },
  ]);
});

test('the report gives totals, then a line per kind per file that has any', () => {
  assert.equal(format(parseLcov(SAMPLE)), [
    'uncovered: 2 lines, 3 branches, 4 functions, in 2 files',
    'src/a.ts: lines 2 9',
    'src/a.ts: branches at lines 4 14 14',
    'src/a.ts: functions never (line 9), <instance_members_initializer> (line 20), f,with,commas (line 30), get (line 40)',
  ].join('\n'));
  assert.equal(format([]), 'uncovered: 0 lines, 0 branches, 0 functions, in 0 files');
});

test('reads CRLF line endings and blank lines', () => {
  assert.deepEqual(parseLcov(`\n${record('x.ts', ['DA:4,0', 'BRDA:4,0,0,0'])}\n\n`.replace(/\n/g, '\r\n')),
    [{ file: 'x.ts', lines: [4], branches: [4], functions: [] }]);
});

test('refuses what is not lcov as Node writes it', () => {
  const bad: [string, RegExp][] = [
    ['DA:1,0', /DA outside a record/],
    ['SF:a.ts\nSF:b.ts\nend_of_record', /SF before the previous record's end_of_record/],
    ['SF:\nend_of_record', /SF names no file/],
    ['SF:a.ts\nDA:1,0', /no end_of_record/],
    ['SF:a.ts\nDA:1\nend_of_record', /DA needs a line and a count/],
    ['SF:a.ts\nDA:x,0\nend_of_record', /not a count/],
    ['SF:a.ts\nDA:1,-1\nend_of_record', /not a count/],
    ['SF:a.ts\nBRDA:1,0,0\nend_of_record', /BRDA needs a line, block, branch and taken/],
    ['SF:a.ts\nBRDA:1,0,0,1,2\nend_of_record', /BRDA needs/],
    ['SF:a.ts\nBRDA:1,0,0,x\nend_of_record', /not a count/],
    ['SF:a.ts\nFN:1\nend_of_record', /FN needs a number and a name/],
    ['SF:a.ts\nFNDA:0,\nend_of_record', /FNDA needs a number and a name/],
    ['SF:a.ts\nFNDA:0,ghost\nend_of_record', /FNDA for "ghost", beyond the record's 0 FN lines/],
    ['SF:a.ts\nFN:1,f\nFNDA:0,g\nend_of_record', /FNDA 1 names "g", FN 1 "f"/],
    ['SF:a.ts\nFN:1,f\nFN:2,g\nFNDA:0,g\nFNDA:0,f\nend_of_record', /FNDA 1 names "g", FN 1 "f"/],
    ['SF:a.ts\nFN:1,f\nFN:2,g\nFNDA:0,f\nend_of_record', /2 FN lines but 1 FNDA/],
    ['SF:a.ts\nFN:1,f\nFNDA:0,f\nFN:2,g\nFNDA:0,g\nend_of_record', /FN after this record's FNDA lines/],
    ['SF:a.ts\nXX:1\nend_of_record', /unknown tag "XX"/],
  ];
  for (const [text, msg] of bad) assert.throws(() => parseLcov(text), msg, text);
});

test('function starts belong to their own record', () => {
  // A record's FNDA lines pair with its own FN lines only, not those of the record before.
  const two = [record('a.ts', ['FN:5,f', 'FNDA:1,f']), record('b.ts', ['FN:8,f', 'FNDA:0,f'])].join('\n');
  assert.deepEqual(parseLcov(two)[1]?.functions, [{ name: 'f', line: 8 }]);
  assert.throws(() => parseLcov([record('a.ts', ['FN:5,g', 'FNDA:1,g']), record('b.ts', ['FNDA:0,g'])].join('\n')),
    /beyond the record's 0 FN lines/);
  assert.throws(() => parseLcov([record('a.ts', ['FN:5,g']), record('b.ts', [])].join('\n')), /1 FN lines but 0 FNDA/);
});

const SCRIPT = resolve(import.meta.dirname, '../scripts/uncovered.ts');
const cli = (args: string[], cwd: string) => spawnSync(process.execPath, [SCRIPT, ...args], { cwd, encoding: 'utf8' });

test('the command prints the report and exits 0; a usage error, a missing file, no records or bad lcov exit 2', () => {
  const dir = mkdtempSync(join(tmpdir(), 'uncovered-'));
  try {
    writeFileSync(join(dir, 'lcov.info'), SAMPLE);
    writeFileSync(join(dir, 'empty.info'), 'TN:\n');
    writeFileSync(join(dir, 'bad.info'), 'DA:1,0\n');
    const ok = cli([], dir); // lcov.info by default
    assert.equal(ok.status, 0, ok.stderr);
    assert.equal(ok.stdout, format(parseLcov(SAMPLE)) + '\n');
    assert.equal(cli(['lcov.info'], dir).stdout, ok.stdout);
    for (const [args, msg] of [
      [['a', 'b'], /usage/], [['--help'], /usage/], [['missing.info'], /missing\.info: ENOENT/],
      [['empty.info'], /empty\.info: no records/], [['bad.info'], /bad\.info: line 1: DA outside a record/],
    ] as [string[], RegExp][]) {
      const r = cli(args, dir);
      assert.equal(r.status, 2, args.join(' '));
      assert.match(r.stderr, msg);
      assert.equal(r.stdout, '');
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
