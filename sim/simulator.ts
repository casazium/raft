import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import { Rng } from '../src/rng.ts';
import type { LogEntry, Message, NodeId, NodeView, PersistentState, TimerKind } from '../src/types.ts';
import { InvariantChecker } from './invariants.ts';
import { Nemesis, defaultNemesis, type NemesisOptions } from './nemesis.ts';
import { Network, defaultNetwork, type NetworkOptions } from './network.ts';
import { EventQueue } from './queue.ts';

export interface SimOptions {
  seed: number;
  nodeCount?: number;
  timings?: Partial<typeof defaultTimings>;
  network?: Partial<NetworkOptions>;
  /** Random faults on a random schedule. Off when false. */
  nemesis?: Partial<NemesisOptions> | false;
  plantedBugs?: PlantedBugs;
  /** Keep a human-readable line per event (slower; for replaying a failing seed). */
  traceLog?: boolean;
}

type SimEvent =
  | { kind: 'deliver'; from: NodeId; to: NodeId; msg: Message }
  | { kind: 'timer'; node: NodeId; timer: TimerKind; gen: number }
  | { kind: 'nemesis' };

export class InvariantViolation extends Error {
  readonly seed: number;
  readonly time: number;
  readonly step: number;

  constructor(seed: number, time: number, step: number, detail: string) {
    super(`seed ${seed}, t=${time}ms, step ${step}: ${detail}`);
    this.name = 'InvariantViolation';
    this.seed = seed;
    this.time = time;
    this.step = step;
  }
}

/**
 * Deterministic cluster simulator. A run is a pure function of its options: same seed,
 * same event order, same trace hash. Invariants are checked after every event.
 */
export class Simulator {
  readonly seed: number;
  readonly ids: readonly NodeId[];
  readonly nodes: readonly RaftNode[];
  readonly network: Network;
  readonly checker = new InvariantChecker();
  /** Last state each node persisted. Phase 3 replaces this with a lossy disk. */
  readonly disk: (PersistentState | null)[];
  readonly applied: Array<Array<{ index: number; entry: LogEntry }>>;
  readonly trace: string[] | null;

  now = 0;
  steps = 0;
  messagesSent = 0;
  traceHash = 0x811c9dc5;

  private readonly queue = new EventQueue<SimEvent>();
  private readonly timerGen: Array<Record<TimerKind, number>>;
  private readonly nemesis: Nemesis | null;
  private nemesisActive: boolean;

  constructor(opts: SimOptions) {
    this.seed = opts.seed;
    const n = opts.nodeCount ?? 5;
    this.ids = Array.from({ length: n }, (_, i) => i);
    this.trace = opts.traceLog ? [] : null;
    this.disk = this.ids.map(() => null);
    this.applied = this.ids.map(() => []);
    this.timerGen = this.ids.map(() => ({ election: 0, heartbeat: 0 }));

    const root = new Rng(opts.seed);
    this.network = new Network(root.fork(), { ...defaultNetwork, ...opts.network });
    const nemesisRng = root.fork();
    this.nemesis = opts.nemesis === false ? null : new Nemesis(nemesisRng, { ...defaultNemesis, ...opts.nemesis });
    this.nemesisActive = this.nemesis !== null;

    this.nodes = this.ids.map((id) => {
      const rng = root.fork();
      const config: RaftConfig = {
        ...defaultTimings,
        ...opts.timings,
        random: () => rng.float(),
        ...(opts.plantedBugs ? { plantedBugs: opts.plantedBugs } : {}),
      };
      return new RaftNode(id, this.ids, this.hostFor(id), config);
    });

    for (const node of this.nodes) node.start();
    if (this.nemesis) this.queue.push(this.nemesis.nextDelay(), { kind: 'nemesis' });
  }

  views(): NodeView[] {
    return this.nodes.map((n) => n.view());
  }

  /** Process one event. Returns false when nothing is left to do. */
  step(): boolean {
    const next = this.queue.pop();
    if (!next) return false;
    this.now = next.time;
    const ev = next.item;
    let line: string;

    switch (ev.kind) {
      case 'timer': {
        if (ev.gen !== this.timerGen[ev.node]?.[ev.timer]) return true; // superseded
        line = `timer ${ev.node} ${ev.timer}`;
        this.node(ev.node).onTimer(ev.timer);
        break;
      }
      case 'deliver': {
        if (!this.network.linkUp(ev.from, ev.to)) {
          line = `lost ${ev.from}>${ev.to} ${ev.msg.type}`;
          break;
        }
        line = `recv ${ev.from}>${ev.to} ${JSON.stringify(ev.msg)}`;
        this.node(ev.to).onMessage(ev.from, ev.msg);
        break;
      }
      case 'nemesis': {
        if (!this.nemesis || !this.nemesisActive) return true;
        line = `nemesis ${this.nemesis.act(this.network, this.ids)}`;
        this.queue.push(this.now + this.nemesis.nextDelay(), { kind: 'nemesis' });
        break;
      }
    }

    this.steps++;
    this.record(line);
    const violation = this.checker.check(this.views());
    if (violation) throw new InvariantViolation(this.seed, this.now, this.steps, violation);
    return true;
  }

  /** Run every event scheduled at or before `time`, then advance the clock to it. */
  runUntil(time: number): void {
    for (;;) {
      const t = this.queue.peekTime();
      if (t === undefined || t > time) break;
      this.step();
    }
    this.now = time;
  }

  runFor(ms: number): void {
    this.runUntil(this.now + ms);
  }

  /** Stop injecting faults, heal every link and stop dropping messages. */
  quiesce(): void {
    this.nemesisActive = false;
    this.network.heal();
    this.network.options.dropRate = 0;
    this.network.options.duplicateRate = 0;
    this.network.options.longDelayRate = 0;
    this.record('quiesce');
  }

  /**
   * The leader every node agrees on, or null. Agreement means one leader, everyone on its
   * term, and every follower naming it.
   */
  stableLeader(): NodeId | null {
    const views = this.views();
    const leaders = views.filter((v) => v.role === 'leader');
    if (leaders.length !== 1) return null;
    const leader = leaders[0] as NodeView;
    const agreed = views.every(
      (v) => v.term === leader.term && (v.id === leader.id || (v.role === 'follower' && v.leaderId === leader.id)),
    );
    return agreed ? leader.id : null;
  }

  private node(id: NodeId): RaftNode {
    const n = this.nodes[id];
    if (!n) throw new Error(`no node ${id}`);
    return n;
  }

  private hostFor(id: NodeId) {
    return {
      send: (to: NodeId, msg: Message): void => {
        this.messagesSent++;
        for (const delay of this.network.plan(id, to)) {
          this.queue.push(this.now + delay, { kind: 'deliver', from: id, to, msg: structuredClone(msg) });
        }
      },
      setTimer: (kind: TimerKind, ms: number): void => {
        const gens = this.timerGen[id] as Record<TimerKind, number>;
        gens[kind] += 1;
        this.queue.push(this.now + ms, { kind: 'timer', node: id, timer: kind, gen: gens[kind] });
      },
      persist: (state: PersistentState): void => {
        this.disk[id] = structuredClone(state);
      },
      apply: (index: number, entry: LogEntry): void => {
        this.applied[id]?.push({ index, entry: structuredClone(entry) });
      },
    };
  }

  private record(line: string): void {
    const full = `${this.now} ${line}`;
    let h = this.traceHash;
    for (let i = 0; i < full.length; i++) {
      h ^= full.charCodeAt(i);
      h = Math.imul(h, 0x01000193);
    }
    this.traceHash = h >>> 0;
    this.trace?.push(full);
  }
}
