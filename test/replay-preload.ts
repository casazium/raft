// `npm run test:replay`: every Simulator any test makes records each node and replays it, as it
// runs, into a twin node (sim/recording.ts). A twin that does anything other than what was recorded
// throws ReplayMismatch inside the test, which fails it. So every scenario the suite runs, the
// planted bugs at their pinned seeds included, is also a check that recordings are complete.
//
// With RECORD_DIR set, every node incarnation with a planted bug switched on also has its
// recording written there, one gzipped JSON-lines file each, named after the test file, the
// simulator and the incarnation: these are the planted-bug recordings a port must reproduce. Lines
// are appended as gzip members whenever FLUSH_LINES are buffered across all files, and at exit, so
// memory stays flat (an incarnation's end is not signalled, so buffers cannot be flushed then).
import { appendFileSync, mkdirSync } from 'node:fs';
import { basename, join } from 'node:path';
import { gzipSync } from 'node:zlib';
import { Replayer, type RecordingHeader } from '../sim/recording.ts';
import { Simulator } from '../sim/simulator.ts';

const dir = process.env.RECORD_DIR;
const FLUSH_LINES = 200_000;
let buffered = 0;
const testFile = basename(process.argv[1] ?? 'unknown').replace(/\.test\.ts$/, '');
if (dir !== undefined) mkdirSync(dir, { recursive: true });
const open = new Map<string, string[]>();
const flush = (file: string, buf: string[]) => {
  if (buf.length === 0) return;
  appendFileSync(join(dir as string, file), gzipSync(`${buf.join('\n')}\n`));
  buf.length = 0;
};

let sims = 0;
let incarnations = 0;
let lines = 0;
let thrown = 0;
let saved = 0;
const proto = Simulator.prototype as unknown as { makeNode: (...a: unknown[]) => unknown };
const makeNode = proto.makeNode;
proto.makeNode = function (this: { recordNodes: unknown }, ...args: unknown[]) {
  if (!this.recordNodes) {
    const sim = sims++;
    let inc = 0;
    this.recordNodes = (header: RecordingHeader) => {
      incarnations++;
      const twin = new Replayer();
      const bugs = Object.values(header.config.plantedBugs ?? {}).some((on) => on === true);
      const file = `${testFile}-${sim}-${inc++}.jsonl.gz`;
      const buf: string[] | null = dir !== undefined && bugs ? [] : null;
      if (buf) {
        open.set(file, buf);
        saved++;
      }
      return (line: string) => {
        lines++;
        twin.push(line);
        if (line === '["throw"]' && twin.endedByThrow) thrown++;
        if (buf) {
          buf.push(line);
          if (++buffered >= FLUSH_LINES) {
            for (const [f, b] of open) flush(f, b);
            buffered = 0;
          }
        }
      };
    };
  }
  return makeNode.apply(this, args);
};
process.on('exit', () => {
  for (const [file, buf] of open) flush(file, buf);
  const kept = dir === undefined ? '' : `, ${saved} with a planted bug saved`;
  process.stderr.write(`replay: ${incarnations} node incarnations, ${lines} lines replayed, ${thrown} ending at a host call that threw${kept}\n`);
});
