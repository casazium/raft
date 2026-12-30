// Record and replay one node at its boundary (PYTHON_PORT.md, phase 3).
//
// A RaftNode's outputs are fully determined by its constructor arguments, the calls made into it,
// and what its host and config.random() answer. A recording holds exactly those, plus every call
// the node made out, as JSON lines: one recording per node incarnation (a restart starts a new
// one). Replaying feeds the inputs into a fresh node, answers its questions from the recording,
// and requires every outgoing call to match byte for byte. A port that replays every recording
// behaves the same as this node on every run recorded.
//
// Lines, each a JSON array:
//   ["new", {id, cluster, config, persisted}]      first line; config without random
//   ["call", method, args]  ...  ["ret", value]     an input and what it returned
//   ["now", ms] ["rand", x] ["snap", data]          host answers, in the order asked
//   ["send", to, msg] ["timer", kind, ms] ["persist", record] ["sync"]
//   ["apply", index, entry] ["restore", snapshot] ["ready", token]   outputs
//   ["throw"]                                       the host threw at the output before it
//                                                   (an invariant broke); the run ended there
import { RaftNode, type RaftConfig } from '../src/node.ts';
import type { Host, NodeId, PersistentState } from '../src/types.ts';

/** Every method that changes a node or asks its host anything. Others only inspect. */
export const INPUTS = [
  'start', 'onMessage', 'onTimer', 'propose', 'read', 'changeConfig', 'addServer',
  'transferLeadership', 'endBatch', 'holdsLease', 'cancelRead', 'applyMore', 'takeSnapshot', 'offerSnapshot', 'withdrawOffer',
] as const;

export interface RecordingHeader {
  id: NodeId;
  cluster: NodeId[];
  config: Omit<RaftConfig, 'random'>;
  persisted: PersistentState | null;
}

/** JSON, refusing what JSON would silently change: NaN, Infinity, undefined in an array. */
export function enc(v: unknown): string {
  return JSON.stringify(v, (_k, x: unknown) => {
    if (typeof x === 'number' && !Number.isFinite(x)) throw new Error(`recording: non-finite number ${x}`);
    if (Array.isArray(x) && x.includes(undefined)) throw new Error('recording: undefined in an array');
    return x;
  });
}

const THROW = '["throw"]';
class Ended extends Error {}

export class NodeRecorder {
  /** The recording so far, unless a sink was given. */
  readonly lines: string[] = [];
  private readonly sink: (line: string) => void;
  private depth = 0;
  private inHost = false;
  private constructing = true;

  /** `sink`, if given, receives each line instead of `lines`. */
  constructor(header: RecordingHeader, sink?: (line: string) => void) {
    this.sink = sink ?? ((line) => this.lines.push(line));
    this.sink(enc(['new', header]));
  }

  private out(event: unknown[], call: () => void): void {
    this.sink(enc(event));
    this.inHost = true;
    try {
      call();
    } catch (err) {
      // The simulator's host throws when an invariant breaks; the run ends here.
      this.sink(THROW);
      throw err;
    } finally {
      this.inHost = false;
    }
  }

  private answer<T>(kind: string, ask: () => T): T {
    if (this.depth === 0 && !this.constructing) throw new Error(`recording: ${kind} asked outside a recorded input`);
    let v: T;
    try {
      v = ask();
    } catch (err) {
      this.sink(THROW);
      throw err;
    }
    this.sink(enc([kind, v]));
    return v;
  }

  host(inner: Host): Host {
    return {
      send: (to, msg) => this.out(['send', to, msg], () => inner.send(to, msg)),
      now: () => this.answer('now', () => inner.now()),
      setTimer: (kind, ms) => this.out(['timer', kind, ms], () => inner.setTimer(kind, ms)),
      persist: (record) => this.out(['persist', record], () => inner.persist(record)),
      sync: () => this.out(['sync'], () => inner.sync()),
      apply: (index, entry) => this.out(['apply', index, entry], () => inner.apply(index, entry)),
      applyPause: () => this.answer('pause', () => inner.applyPause()),
      snapshot: () => this.answer('snap', () => inner.snapshot()),
      restore: (snapshot) => this.out(['restore', snapshot], () => inner.restore(snapshot)),
      readReady: (token) => this.out(['ready', token], () => inner.readReady(token)),
      readRefused: (token) => this.out(['refused', token], () => inner.readRefused(token)),
    };
  }

  random(inner: () => number): () => number {
    return () => this.answer('rand', inner);
  }

  /** Record the node's inputs. Its calls to its own methods pass through unrecorded. */
  wrap(node: RaftNode): void {
    this.constructing = false;
    const target = node as unknown as Record<string, (...args: unknown[]) => unknown>;
    for (const name of INPUTS) {
      const inner = target[name] as (...args: unknown[]) => unknown;
      target[name] = (...args: unknown[]): unknown => {
        if (this.depth > 0) {
          // A host callback calling back into the node would be an input nested in an output,
          // which the replayer does not model. The simulator queues instead; check it stays so.
          if (this.inHost) throw new Error(`recording: ${name} called from inside a host call`);
          return inner.apply(node, args);
        }
        this.sink(enc(['call', name, args]));
        this.depth++;
        let ret: unknown;
        try {
          ret = inner.apply(node, args);
        } finally {
          this.depth--;
        }
        this.sink(enc(['ret', ret ?? null]));
        return ret;
      };
    }
  }
}

export class ReplayMismatch extends Error {}

/**
 * Replays a recording as it arrives: a twin of the recorded node, fed one complete input at a time
 * (a call's lines are all present once its "ret" or a "throw" arrives). Consumed lines are
 * dropped, so a long run needs no more memory than one input's lines. Throws ReplayMismatch at the
 * first line the twin does not reproduce.
 */
export class Replayer {
  private buf: string[] = [];
  private i = 0;
  /** Lines replayed so far (consumed, counting the header). */
  replayed = 0;
  private node: RaftNode | null = null;
  private ended = false;
  /** The recording ended at a host call that threw. */
  get endedByThrow(): boolean {
    return this.ended;
  }

  push(line: string): void {
    if (this.ended) throw new ReplayMismatch(`line ${this.replayed + 1}: a line after the run ended`);
    this.buf.push(line);
    if (line === THROW || line.startsWith('["ret",')) this.runInput();
  }

  /** The recording is complete: everything in it must have been replayed. */
  finish(): void {
    if (!this.ended) this.ensureNode();
    this.compact();
    const left = this.buf[this.i];
    if (left !== undefined) throw new ReplayMismatch(`${this.where()}: ${clip(left)} was never reproduced`);
  }

  private where(): string {
    return `line ${this.replayed + this.i + 1}`;
  }

  /** The line take() just returned. */
  private taken(): string {
    return `line ${this.replayed + this.i}`;
  }

  private take(): unknown[] {
    const line = this.buf[this.i];
    if (line === undefined) throw new ReplayMismatch(`${this.where()}: the node went on past the end of the recording`);
    this.i++;
    return JSON.parse(line) as unknown[];
  }

  private endIfThrow(): void {
    // A throw is always the last line pushed so far: pushing it runs the input it ends.
    if (this.buf[this.i] !== THROW) return;
    this.i++;
    throw new Ended();
  }

  private expectOut(event: unknown[]): void {
    this.endIfThrow();
    const got = enc(event);
    const want = this.buf[this.i];
    if (got !== want) throw new ReplayMismatch(`${this.where()}: expected ${clip(want)}, node did ${clip(got)}`);
    this.i++;
    this.endIfThrow();
  }

  private expectAnswer(kind: string): unknown {
    this.endIfThrow();
    const want = this.buf[this.i];
    const ev = this.take();
    if (ev[0] !== kind) throw new ReplayMismatch(`${this.taken()}: node asked for ${kind}, recording has ${clip(want)}`);
    return ev[1];
  }

  private ensureNode(): RaftNode {
    if (this.node) return this.node;
    const head = this.take();
    if (head[0] !== 'new') throw new ReplayMismatch('line 1: not a recording header');
    const h = head[1] as RecordingHeader;
    const host: Host = {
      send: (to, msg) => this.expectOut(['send', to, msg]),
      now: () => this.expectAnswer('now') as number,
      setTimer: (kind, ms) => this.expectOut(['timer', kind, ms]),
      persist: (record) => this.expectOut(['persist', record]),
      sync: () => this.expectOut(['sync']),
      apply: (index, entry) => this.expectOut(['apply', index, entry]),
      applyPause: () => this.expectAnswer('pause') as boolean,
      snapshot: () => this.expectAnswer('snap'),
      restore: (snapshot) => this.expectOut(['restore', snapshot]),
      readReady: (token) => this.expectOut(['ready', token]),
      readRefused: (token) => this.expectOut(['refused', token]),
    };
    const config: RaftConfig = { ...h.config, random: () => this.expectAnswer('rand') as number };
    this.node = new RaftNode(h.id, h.cluster, host, config, h.persisted);
    return this.node;
  }

  private runInput(): void {
    try {
      const node = this.ensureNode();
      const ev = this.take();
      if (ev[0] !== 'call') throw new ReplayMismatch(`${this.taken()}: expected an input, recording has ${clip(this.buf[this.i - 1])}, which the node did not do`);
      const [, name, args] = ev as [string, string, unknown[]];
      if (!(INPUTS as readonly string[]).includes(name)) throw new ReplayMismatch(`${this.taken()}: unknown input ${name}`);
      const target = node as unknown as Record<string, (...a: unknown[]) => unknown>;
      const ret = (target[name] as (...a: unknown[]) => unknown).apply(node, args);
      this.expectOut(['ret', ret ?? null]);
    } catch (err) {
      if (!(err instanceof Ended)) throw err;
      this.ended = true;
    }
    this.compact();
  }

  private compact(): void {
    this.replayed += this.i;
    this.buf = this.buf.slice(this.i);
    this.i = 0;
  }
}

/** Replay a whole recording; returns the number of lines replayed. */
export function replay(lines: readonly string[]): number {
  const r = new Replayer();
  for (const line of lines) r.push(line);
  r.finish();
  return r.replayed;
}

function clip(s: string | undefined): string {
  if (s === undefined) return 'the end of the recording';
  return s.length > 200 ? `${s.slice(0, 200)}...` : s;
}
