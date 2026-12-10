// Every line, branch and function the tests left uncovered, by file and line, read from the lcov
// report `npm run coverage` writes (DECISIONS.md, "Uncovered branches by line"). Node's own table
// lists uncovered lines only, so a run that reported one branch more than usual said which file
// but not which branch.
//
//   node scripts/uncovered.ts [lcov.info]
//
// A report, not a check: the coverage floors are the check. Exit status 0 once the report is
// printed, whatever it says; 2 for a usage error, or a file that is missing, holds no record, or
// is not lcov as Node writes it (its reporter, internal/test_runner/reporter/lcov in Node 24).
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export interface Uncovered {
  file: string;
  /** Lines never run (DA with count 0), in order. */
  lines: number[];
  /**
   * The line of each branch never taken (BRDA with taken 0), in order; a line holding two is listed
   * twice. Taken "-", which the lcov format allows for a branch on a line never run, counts too,
   * though Node 24 always writes a number.
   */
  branches: number[];
  /** Functions never called (FNDA with count 0), with the line each starts on (the FN in the same place), in order. */
  functions: { name: string; line: number }[];
}

function count(field: string, what: string): number {
  if (!/^\d+$/.test(field)) throw new Error(`${what}: not a count: ${JSON.stringify(field)}`);
  return Number(field);
}

/** Each file's uncovered lines, branches and functions, in the order the report gives the files. */
export function parseLcov(text: string): Uncovered[] {
  const out: Uncovered[] = [];
  let cur: Uncovered | null = null;
  // This record's functions as FN lists them; Node then gives each FNDA in the same order. Names
  // repeat within a file (two classes' `apply`), so an FNDA is matched by position, not by name.
  let fns: { name: string; line: number }[] = [];
  let calls = 0;
  for (const [i, row] of text.split('\n').entries()) {
    const raw = row.replace(/\r$/, '');
    if (raw === '') continue;
    const where = `line ${i + 1}`;
    const colon = raw.indexOf(':');
    const tag = colon < 0 ? raw : raw.slice(0, colon);
    const body = colon < 0 ? '' : raw.slice(colon + 1);
    if (tag === 'TN') continue;
    if (tag === 'SF') {
      if (cur !== null) throw new Error(`${where}: SF before the previous record's end_of_record`);
      if (body === '') throw new Error(`${where}: SF names no file`);
      cur = { file: body, lines: [], branches: [], functions: [] };
      fns = [];
      calls = 0;
      continue;
    }
    if (cur === null) throw new Error(`${where}: ${tag} outside a record`);
    if (tag === 'end_of_record') {
      if (calls !== fns.length) throw new Error(`${where}: ${fns.length} FN lines but ${calls} FNDA`);
      cur.lines.sort((a, b) => a - b);
      cur.branches.sort((a, b) => a - b);
      cur.functions.sort((a, b) => a.line - b.line || Number(a.name > b.name) - Number(a.name < b.name));
      out.push(cur);
      cur = null;
      continue;
    }
    const f = body.split(',');
    if (tag === 'DA') {
      const [line, hits] = f;
      if (line === undefined || hits === undefined) throw new Error(`${where}: DA needs a line and a count`);
      if (count(hits, where) === 0) cur.lines.push(count(line, where));
    } else if (tag === 'BRDA') {
      const [line, , , taken] = f;
      if (f.length !== 4 || line === undefined || taken === undefined) {
        throw new Error(`${where}: BRDA needs a line, block, branch and taken`);
      }
      const n = count(line, where);
      if (taken === '-' || count(taken, where) === 0) cur.branches.push(n);
    } else if (tag === 'FN' || tag === 'FNDA') {
      // The name is everything after the first comma.
      const comma = body.indexOf(',');
      if (comma < 0 || comma === body.length - 1) throw new Error(`${where}: ${tag} needs a number and a name`);
      const n = count(body.slice(0, comma), where);
      const name = body.slice(comma + 1);
      if (tag === 'FN') {
        if (calls > 0) throw new Error(`${where}: FN after this record's FNDA lines`);
        fns.push({ name, line: n });
      } else {
        const fn = fns[calls++];
        if (fn === undefined) throw new Error(`${where}: FNDA for ${JSON.stringify(name)}, beyond the record's ${fns.length} FN lines`);
        if (fn.name !== name) {
          throw new Error(`${where}: FNDA ${calls} names ${JSON.stringify(name)}, FN ${calls} ${JSON.stringify(fn.name)}`);
        }
        if (n === 0) cur.functions.push(fn);
      }
    } else if (!['FNF', 'FNH', 'BRF', 'BRH', 'LF', 'LH'].includes(tag)) {
      throw new Error(`${where}: unknown tag ${JSON.stringify(tag)}`);
    }
  }
  if (cur !== null) throw new Error(`the record for ${cur.file} has no end_of_record`);
  return out;
}

/** The report: totals, then one line per kind per file that has any. */
export function format(files: Uncovered[]): string {
  const n = (k: 'lines' | 'branches' | 'functions') => files.reduce((s, f) => s + f[k].length, 0);
  const out = [`uncovered: ${n('lines')} lines, ${n('branches')} branches, ${n('functions')} functions, in ${files.length} files`];
  for (const f of files) {
    if (f.lines.length) out.push(`${f.file}: lines ${f.lines.join(' ')}`);
    if (f.branches.length) out.push(`${f.file}: branches at lines ${f.branches.join(' ')}`);
    if (f.functions.length) out.push(`${f.file}: functions ${f.functions.map((x) => `${x.name} (line ${x.line})`).join(', ')}`);
  }
  return out.join('\n');
}

export function main(argv: string[]): number {
  if (argv.length > 1 || argv.some((a) => a.startsWith('-'))) {
    console.error('usage: node scripts/uncovered.ts [lcov.info]');
    return 2;
  }
  const path = argv[0] ?? 'lcov.info';
  let files: Uncovered[];
  try {
    files = parseLcov(readFileSync(path, 'utf8'));
  } catch (e) {
    console.error(`${path}: ${(e as Error).message}`);
    return 2;
  }
  if (files.length === 0) {
    console.error(`${path}: no records`);
    return 2;
  }
  console.log(format(files));
  return 0;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) process.exitCode = main(process.argv.slice(2));
