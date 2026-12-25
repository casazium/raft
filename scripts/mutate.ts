// Check that the tests still catch the planted bugs in test/mutants.ts; the TypeScript twin of
// python/tests/mutate.py (DECISIONS.md, "TypeScript mutants kept as a list").
//
//   npm run mutate                              # every mutant
//   npm run mutate -- pick-empty-no-throw trace-not-kept
//   npm run mutate -- --find test/sim.test.ts some-mutant   # which tests in that file fail
//   npm run mutate -- --list
//
// Each mutant is planted in a fresh copy of what the tests read (COPIED; the working tree is
// never touched) and its test file run there. It is caught only if one of the tests named for it
// fails: a failure elsewhere does not count. Its tests are first run once unmutated; if one fails,
// is skipped or does not finish there, the mutant is reported NOT CHECKED. If none of its tests
// runs with the mutant planted (an edit that stops the file loading, say), it is NOT RUN rather
// than caught or survived. A mutant whose text is not in the file, or is there more than once, is
// STALE: the code moved, and the mutant must be rewritten, not dropped. A run past --timeout
// seconds is TIMED OUT, and its whole process group is killed. The tests are seeded simulations,
// so one run of each suffices. SIGTERM or SIGINT stops the run and removes the copies.
//
// Exit status 1 if any mutant is not caught; 2 for a usage error, or a list naming a test file or
// test that does not exist, or a test name its file uses twice.
import { spawn, type ChildProcess } from 'node:child_process';
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { MUTANTS, type Mutant } from '../test/mutants.ts';

const ROOT = resolve(import.meta.dirname, '..');
const COPIED = ['src', 'sim', 'test', 'scripts', 'package.json', 'viz', 'site', // the rest is what the site is made from
  ...['README.md', 'OPERATIONS.md', 'THREAT_MODEL.md', 'CHANGELOG.md', 'raft_kv/version.py'].map((f) => `python/${f}`)];

export type Status = 'pass' | 'fail' | 'skip';

export interface Run {
  /** Top-level test name -> how it ended. */
  results: Map<string, Status>;
  /** Names reported more than once in the run. */
  duplicates: Set<string>;
  timedOut: boolean;
}

/** Thrown to stop the run on a usage error; its message is printed and the exit status is 2. */
class Usage extends Error {}

function copyTree(into: string): string {
  for (const p of COPIED) cpSync(join(ROOT, p), join(into, p), { recursive: true });
  return into;
}

/** Plant m in the copy at root; the reason it cannot be, if it cannot. */
export function plant(root: string, m: Mutant): string | null {
  const p = join(root, m.path);
  let text = readFileSync(p, 'utf8');
  for (const [old, neu] of m.edits) {
    const n = text.split(old).length - 1;
    if (n !== 1) return `${m.path}: found ${n} times: ${JSON.stringify(old.trim().slice(0, 60))}`;
    text = text.replace(old, () => neu);
  }
  writeFileSync(p, text);
  return null;
}

/** Read the reporter's lines into a Run. */
export function parse(stdout: string, timedOut: boolean): Run {
  const results = new Map<string, Status>();
  const duplicates = new Set<string>();
  for (const line of stdout.split('\n')) {
    if (!line.startsWith('{')) continue;
    const e = JSON.parse(line) as { name: string; status: Status };
    if (results.has(e.name)) duplicates.add(e.name);
    results.set(e.name, e.status);
  }
  return { results, duplicates, timedOut };
}

let current: ChildProcess | null = null;

/** Kill a test run and everything it started (node --test runs each file in a child of its own). */
function killGroup(child: ChildProcess): void {
  try {
    if (child.pid !== undefined) process.kill(-child.pid, 'SIGKILL');
  } catch {
    // Already gone.
  }
}

function run(root: string, file: string, timeoutS: number): Promise<Run> {
  return new Promise((done, fail) => {
    const child = spawn(process.execPath, ['--test', '--test-reporter=./scripts/mutate-reporter.ts', file], {
      cwd: root, detached: true, stdio: ['ignore', 'pipe', 'ignore'],
    });
    current = child;
    let out = '';
    let timedOut = false;
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (s: string) => (out += s));
    const timer = setTimeout(() => {
      timedOut = true;
      killGroup(child);
    }, timeoutS * 1000);
    child.on('error', (err) => {
      clearTimeout(timer);
      fail(err);
    });
    child.on('close', () => {
      clearTimeout(timer);
      killGroup(child); // anything the run left behind
      current = null;
      done(parse(out, timedOut));
    });
  });
}

/** The verdict for one mutant, given its unmutated and mutated runs. */
export function verdict(m: Mutant, clean: Run, planted: Run): string {
  const notPassing = m.tests.filter((t) => clean.results.get(t) !== 'pass');
  if (clean.timedOut || notPassing.length > 0) {
    const how = clean.timedOut ? 'time out' : 'fail, are skipped or do not run';
    return `NOT CHECKED, its tests ${how} unmutated: ${JSON.stringify(notPassing)}`;
  }
  if (m.tests.some((t) => planted.results.get(t) === 'fail')) return 'caught';
  if (planted.timedOut) return 'TIMED OUT';
  if (m.tests.every((t) => !planted.results.has(t))) return 'NOT RUN, none of its tests ran (does the file still load?)';
  return 'SURVIVED';
}

interface Options {
  names: string[];
  list: boolean;
  find: string | undefined;
  timeoutS: number;
}

export function parseArgs(argv: readonly string[]): Options {
  const o: Options = { names: [], list: false, find: undefined, timeoutS: 600 };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i] as string;
    if (a === '--list') o.list = true;
    else if (a === '--find' || a === '--timeout') {
      const v = argv[++i];
      if (v === undefined || v.startsWith('--')) throw new Usage(`${a} needs a value`);
      if (a === '--find') o.find = v;
      else if (!(Number(v) > 0)) throw new Usage(`--timeout must be a positive number of seconds, not ${v}`);
      else o.timeoutS = Number(v);
    } else if (a.startsWith('--')) throw new Usage(`unknown option ${a}`);
    else o.names.push(a);
  }
  return o;
}

async function main(argv: string[]): Promise<number> {
  const o = parseArgs(argv);
  if (o.list) {
    for (const m of MUTANTS) console.log(`${m.name}: ${m.path}; caught by ${m.file}: ${m.tests.join(' | ')}`);
    return 0;
  }
  const byName = new Map(MUTANTS.map((m) => [m.name, m]));
  if (byName.size !== MUTANTS.length) throw new Usage('two mutants share a name');
  const unknown = o.names.filter((a) => !byName.has(a));
  if (unknown.length > 0) throw new Usage(`no such mutant: ${unknown.join(', ')}`);
  const chosen = o.names.length > 0 ? o.names.map((a) => byName.get(a) as Mutant) : [...MUTANTS];
  const empty = chosen.filter((m) => m.tests.length === 0 || m.edits.length === 0);
  if (empty.length > 0) throw new Usage(`a mutant names no tests or no edits: ${empty.map((m) => m.name).join(', ')}`);
  for (const f of o.find ? [o.find] : [...new Set(chosen.map((m) => m.file))]) {
    if (!existsSync(join(ROOT, f))) throw new Usage(`${f}: no such test file`);
  }

  const tmp = mkdtempSync(join(tmpdir(), 'raft-mutate-'));
  const stop = (status: number) => (): void => {
    if (current) killGroup(current);
    rmSync(tmp, { recursive: true, force: true });
    process.exit(status);
  };
  process.on('SIGTERM', stop(143));
  process.on('SIGINT', stop(130));
  let bad = 0;
  try {
    const clean = copyTree(join(tmp, 'clean'));
    const baseline = new Map<string, Run>();
    const cleanRun = async (file: string): Promise<Run> => {
      let r = baseline.get(file);
      if (!r) baseline.set(file, (r = await run(clean, file, o.timeoutS)));
      return r;
    };
    if (o.find) {
      const base = await cleanRun(o.find);
      const failing = [...base.results].filter(([, s]) => s === 'fail').map(([n]) => n);
      console.log(`unmutated: ${failing.join(' | ') || 'all pass'}`);
    } else {
      // Errors in the list, not verdicts: a name its file does not have, or has twice.
      for (const m of chosen) {
        const base = await cleanRun(m.file);
        const twice = m.tests.filter((t) => base.duplicates.has(t));
        if (twice.length > 0) throw new Usage(`${m.name}: ${m.file} has more than one top-level test ${JSON.stringify(twice)}`);
        const absent = base.timedOut ? [] : m.tests.filter((t) => !base.results.has(t));
        if (absent.length > 0) throw new Usage(`${m.name}: ${m.file} has no top-level test ${JSON.stringify(absent)}`);
      }
    }
    for (const m of chosen) {
      const root = copyTree(join(tmp, m.name));
      const stale = plant(root, m);
      if (stale) {
        console.log(`${m.name}: STALE, ${stale}`);
        bad++;
        rmSync(root, { recursive: true, force: true });
        continue;
      }
      const got = await run(root, o.find ?? m.file, o.timeoutS);
      rmSync(root, { recursive: true, force: true });
      if (o.find) {
        const failed = [...got.results].filter(([, s]) => s === 'fail').map(([n]) => n);
        console.log(`${m.name}: failed ${failed.join(' | ') || 'nothing'}${got.timedOut ? ' (timed out)' : ''}`);
        continue;
      }
      const v = verdict(m, await cleanRun(m.file), got);
      if (v !== 'caught') bad++;
      console.log(`${m.name}: ${v}`);
    }
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
  if (!o.find) console.log(`${chosen.length - bad} of ${chosen.length} caught`);
  return bad > 0 ? 1 : 0;
}

// Run as a script, not when imported (by test/mutate.test.ts). import.meta.main is not used: it
// was added in Node 24.2.0, and package.json's engines field admits 24.0.
if (process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).then(
    (status) => (process.exitCode = status),
    (err: unknown) => {
      if (!(err instanceof Usage)) throw err;
      console.error(err.message);
      console.error('usage: mutate [--list] [--find TESTFILE] [--timeout SECONDS] [MUTANT...]');
      process.exitCode = 2;
    },
  );
}
