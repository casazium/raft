import { KvStore, isKvCommand, type KvCommand, type KvState } from '../src/kv.ts';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import { Rng } from '../src/rng.ts';
import type { Host, LogEntry, Message, NodeId, NodeView, PersistentState, Snapshot, TimerKind } from '../src/types.ts';
import { SimDisk, type CrashMode } from './disk.ts';
import { EMPTY, InvariantChecker, entryUid, extend, type Chain } from './invariants.ts';
import { Nemesis, defaultNemesis, type FaultTarget, type NemesisOptions } from './nemesis.ts';
import { Network, defaultNetwork, type NetworkOptions } from './network.ts';
import { EventQueue } from './queue.ts';

export interface WorkloadOptions {
  minIntervalMs: number;
  maxIntervalMs: number;
  keys: number;
}

export const defaultWorkload: WorkloadOptions = { minIntervalMs: 5, maxIntervalMs: 40, keys: 5 };

export interface SimOptions {
  seed: number;
  nodeCount?: number;
  timings?: Partial<Record<keyof typeof defaultTimings, number>>;
  network?: Partial<NetworkOptions>;
  /** Random faults on a random schedule. Off when false. */
  nemesis?: Partial<NemesisOptions> | false;
  /** Random client writes sent to random nodes. Off when false. */
  workload?: Partial<WorkloadOptions> | false;
  plantedBugs?: PlantedBugs;
  /** Keep a human-readable line per event (slower; for replaying a failing seed). */
  traceLog?: boolean;
}

/**
 * What the simulator's state machine puts in a snapshot: the store, plus the prefix chain of the
 * entries it had applied, which lets the checker compare a snapshot with the committed log.
 */
export interface SimSnapshotData {
  kv: KvState;
  chain: Chain;
}

type SimEvent =
  | { kind: 'deliver'; from: NodeId; to: NodeId; msg: Message }
  | { kind: 'timer'; node: NodeId; timer: TimerKind; gen: number }
  | { kind: 'nemesis' }
  | { kind: 'client' };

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
export class Simulator implements FaultTarget {
  readonly seed: number;
  readonly ids: readonly NodeId[];
  readonly network: Network;
  readonly checker = new InvariantChecker((data) => (data as SimSnapshotData).chain);
  /** Each node's stable storage. Unsynced writes may be lost in a power failure. */
  readonly disks: SimDisk[];
  /** Each node's state machine. Volatile: rebuilt from the node's snapshot after a restart. */
  readonly kv: KvStore[];
  /** Per node, the prefix chain of every entry its state machine reflects. */
  private readonly appliedChain: Chain[];
  /** Every client command any node has applied, i.e. every write a client could be told succeeded. */
  readonly committedIds = new Set<string>();
  readonly trace: string[] | null;

  now = 0;
  steps = 0;
  messagesSent = 0;
  proposals = 0;
  crashes = 0;
  powerFailures = 0;
  blackouts = 0;
  snapshotsTaken = 0;
  snapshotsInstalled = 0;
  traceHash = 0x811c9dc5;

  private nodeList: RaftNode[];
  private readonly up: boolean[];
  private readonly queue = new EventQueue<SimEvent>();
  private readonly timerGen: Array<Record<TimerKind, number>>;
  private readonly configs: RaftConfig[];
  private readonly nemesis: Nemesis | null;
  private nemesisActive: boolean;
  private readonly workload: WorkloadOptions | null;
  private readonly workloadRng: Rng;
  private workloadActive: boolean;
  private readonly diskRng: Rng;

  constructor(opts: SimOptions) {
    this.seed = opts.seed;
    const n = opts.nodeCount ?? 5;
    this.ids = Array.from({ length: n }, (_, i) => i);
    this.trace = opts.traceLog ? [] : null;
    this.disks = this.ids.map(() => new SimDisk());
    this.kv = this.ids.map(() => new KvStore());
    this.appliedChain = this.ids.map(() => EMPTY);
    this.up = this.ids.map(() => true);
    this.timerGen = this.ids.map(() => ({ election: 0, heartbeat: 0 }));

    const root = new Rng(opts.seed);
    this.network = new Network(root.fork(), { ...defaultNetwork, ...opts.network });
    const nemesisRng = root.fork();
    this.nemesis = opts.nemesis === false ? null : new Nemesis(nemesisRng, { ...defaultNemesis, ...opts.nemesis });
    this.nemesisActive = this.nemesis !== null;

    this.configs = this.ids.map(() => {
      const rng = root.fork();
      return {
        ...defaultTimings,
        ...opts.timings,
        random: () => rng.float(),
        ...(opts.plantedBugs ? { plantedBugs: opts.plantedBugs } : {}),
      };
    });
    this.workloadRng = root.fork();
    this.workload = opts.workload === false ? null : { ...defaultWorkload, ...opts.workload };
    this.workloadActive = this.workload !== null;
    this.diskRng = root.fork();
    // Unless fixed by the caller, each seed compacts at its own threshold, from every few
    // entries (snapshots constantly in flight) to rarely.
    const thresholdRng = root.fork();
    const threshold = opts.timings?.snapshotThreshold ?? thresholdRng.int(4, 64);
    for (const c of this.configs) c.snapshotThreshold = threshold;

    this.nodeList = this.ids.map((id) => this.makeNode(id));
    for (const node of this.nodeList) node.start();
    if (this.nemesis) this.queue.push(this.nemesis.nextDelay(), { kind: 'nemesis' });
    if (this.workload) this.queue.push(this.nextClientDelay(), { kind: 'client' });
  }

  get nodes(): readonly RaftNode[] {
    return this.nodeList;
  }

  /** Views of every node, including crashed ones (frozen as they were when they crashed). */
  views(): NodeView[] {
    return this.nodeList.map((n) => n.view());
  }

  isUp(id: NodeId): boolean {
    return this.up[id] === true;
  }

  leaders(): NodeId[] {
    return this.ids.filter((id) => this.isUp(id) && this.node(id).view().role === 'leader');
  }

  /**
   * Stop a node: its timers and incoming messages are dropped until it restarts. A power
   * failure also drops some or all of its unsynced disk writes.
   */
  crash(id: NodeId, mode: CrashMode = 'power'): number {
    if (!this.isUp(id)) return 0;
    this.up[id] = false;
    this.crashes++;
    if (mode === 'power') this.powerFailures++;
    this.cancelTimers(id);
    return (this.disks[id] as SimDisk).crash(mode, this.diskRng);
  }

  /** Every node loses power at the same instant, then all restart. */
  blackout(): void {
    this.blackouts++;
    for (const id of this.ids) this.crash(id, 'power');
    for (const id of this.ids) this.restart(id);
  }

  /** Restart a crashed node from what its disk kept, with empty volatile state. */
  restart(id: NodeId): void {
    if (this.isUp(id)) return;
    this.up[id] = true;
    this.cancelTimers(id);
    this.kv[id] = new KvStore();
    this.appliedChain[id] = EMPTY;
    this.checker.onRestart(id);
    const node = this.makeNode(id, (this.disks[id] as SimDisk).read());
    this.nodeList[id] = node;
    node.start();
  }

  /** Client request to one node. Returns the placement, or null if it is down or not leader. */
  propose(id: NodeId, command: KvCommand): { index: number; term: number } | null {
    if (!this.isUp(id)) return null;
    const placed = this.node(id).propose(command);
    if (placed) {
      this.proposals++;
      this.record(`propose ${id} ${command.id} -> ${placed.index}@${placed.term}`);
    }
    return placed;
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
        if (ev.gen !== this.timerGen[ev.node]?.[ev.timer]) return true; // superseded or crashed
        line = `timer ${ev.node} ${ev.timer}`;
        this.node(ev.node).onTimer(ev.timer);
        break;
      }
      case 'deliver': {
        if (!this.isUp(ev.to)) {
          line = `lost ${ev.from}>${ev.to} ${ev.msg.type} (down)`;
          break;
        }
        if (!this.network.linkUp(ev.from, ev.to)) {
          line = `lost ${ev.from}>${ev.to} ${ev.msg.type}`;
          break;
        }
        line = `recv ${ev.from}>${ev.to} ${describe(ev.msg)}`;
        const target = this.node(ev.to);
        const before = target.snapshotInfo();
        target.onMessage(ev.from, ev.msg);
        if (target.snapshotInfo() !== before) {
          if (ev.msg.type === 'InstallSnapshot') this.snapshotsInstalled++;
        }
        break;
      }
      case 'nemesis': {
        if (!this.nemesis || !this.nemesisActive) return true;
        line = `nemesis ${this.nemesis.act(this)}`;
        this.queue.push(this.now + this.nemesis.nextDelay(), { kind: 'nemesis' });
        break;
      }
      case 'client': {
        if (!this.workload || !this.workloadActive) return true;
        const target = this.workloadRng.pick(this.ids);
        const n = this.proposals + 1;
        const command: KvCommand = {
          id: `c${this.seed}.${this.steps}`,
          op: this.workloadRng.chance(0.5) ? 'put' : 'append',
          key: `k${this.workloadRng.int(0, this.workload.keys - 1)}`,
          value: `${n},`,
        };
        const placed = this.propose(target, command);
        line = `client -> ${target} ${placed ? 'accepted' : 'rejected'}`;
        this.queue.push(this.now + this.nextClientDelay(), { kind: 'client' });
        break;
      }
    }

    this.steps++;
    this.record(line);
    const violation = this.checker.check(this.nodeList);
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

  /** Stop faults and client traffic, heal every link, restart every crashed node. */
  quiesce(): void {
    this.nemesisActive = false;
    this.workloadActive = false;
    this.network.heal();
    this.network.options.dropRate = 0;
    this.network.options.duplicateRate = 0;
    this.network.options.longDelayRate = 0;
    for (const id of this.ids) this.restart(id);
    this.record('quiesce');
  }

  /**
   * The leader every node agrees on, or null. Agreement means every node is up, there is one
   * leader, everyone is on its term, and every follower names it.
   */
  stableLeader(): NodeId | null {
    if (!this.ids.every((id) => this.isUp(id))) return null;
    const views = this.views();
    const leaders = views.filter((v) => v.role === 'leader');
    if (leaders.length !== 1) return null;
    const leader = leaders[0] as NodeView;
    const agreed = views.every(
      (v) => v.term === leader.term && (v.id === leader.id || (v.role === 'follower' && v.leaderId === leader.id)),
    );
    return agreed ? leader.id : null;
  }

  private nextClientDelay(): number {
    const w = this.workload ?? defaultWorkload;
    return this.workloadRng.int(w.minIntervalMs, w.maxIntervalMs);
  }

  private makeNode(id: NodeId, persisted?: PersistentState | null): RaftNode {
    return new RaftNode(id, this.ids, this.hostFor(id), this.configs[id] as RaftConfig, persisted);
  }

  private cancelTimers(id: NodeId): void {
    const gens = this.timerGen[id] as Record<TimerKind, number>;
    gens.election += 1;
    gens.heartbeat += 1;
  }

  private node(id: NodeId): RaftNode {
    const n = this.nodeList[id];
    if (!n) throw new Error(`no node ${id}`);
    return n;
  }

  private hostFor(id: NodeId): Host {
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
        // The node hands over a fresh log array and never mutates entries, so no deep copy.
        // Snapshots are never mutated once taken, so sharing the reference is safe too.
        (this.disks[id] as SimDisk).write({ ...state });
      },
      sync: (): void => {
        (this.disks[id] as SimDisk).sync();
      },
      apply: (index: number, entry: LogEntry): void => {
        this.checker.onApply(id, index, entry);
        this.appliedChain[id] = extend(this.appliedChain[id] as Chain, entryUid(entry));
        if (!isKvCommand(entry.command)) return;
        (this.kv[id] as KvStore).apply(entry.command);
        this.committedIds.add(entry.command.id);
      },
      snapshot: (): SimSnapshotData => {
        this.snapshotsTaken++;
        this.record(`snapshot ${id}`);
        return { kv: (this.kv[id] as KvStore).capture(), chain: this.appliedChain[id] as Chain };
      },
      restore: (snap: Snapshot): void => {
        const data = snap.data as SimSnapshotData;
        this.kv[id] = KvStore.restore(data.kv);
        this.appliedChain[id] = data.chain;
        this.record(`restore ${id} ${snap.lastIncludedIndex}@${snap.lastIncludedTerm}`);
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

/** A message as one trace line. Snapshot payloads are summarized, not dumped. */
function describe(msg: Message): string {
  if (msg.type !== 'InstallSnapshot') return JSON.stringify(msg);
  const s = msg.snapshot;
  return `{"type":"InstallSnapshot","term":${msg.term},"leaderId":${msg.leaderId},"lastIncludedIndex":${s.lastIncludedIndex},"lastIncludedTerm":${s.lastIncludedTerm}}`;
}
