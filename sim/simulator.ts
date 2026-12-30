import { KvStore, isKvCommand, type KvCommand, type KvOptions, type KvState } from '../src/kv.ts';
import { RaftNode, defaultTimings, type PlantedBugs, type RaftConfig } from '../src/node.ts';
import { Rng } from '../src/rng.ts';
import { applyRecord, type Host, type LogEntry, type Message, type NodeId, type NodeView, type PersistentState, type PersistRecord, type Snapshot, type TimerKind } from '../src/types.ts';
import { SimDisk, type CrashMode } from './disk.ts';
import type { HistoryOp } from './linearizability.ts';
import { NodeRecorder, type RecordingHeader } from './recording.ts';

/** Per node incarnation, where its recording's lines go. */
export type RecordSinks = (header: RecordingHeader) => (line: string) => void;
import { EMPTY, InvariantChecker, entryUid, extend, type Chain } from './invariants.ts';
import { Nemesis, defaultNemesis, type FaultTarget, type NemesisOptions } from './nemesis.ts';
import { Network, defaultNetwork, type NetworkOptions } from './network.ts';
import { EventQueue } from './queue.ts';

export interface WorkloadOptions {
  /** Each client's think time between one operation's answer and its next operation. */
  minIntervalMs: number;
  maxIntervalMs: number;
  keys: number;
  /** Clients, each with one operation outstanding at a time. */
  clients: number;
  /** How long a client waits for an answer before retrying the same operation elsewhere. */
  timeoutMs: number;
}

/**
 * Deliberately broken client-facing behaviour: the layer between clients and Raft. RaftNode is
 * untouched by these, so every Raft invariant still holds; only the client history shows them.
 */
export interface ServiceBugs extends KvOptions {
  /** A node that believes it is leader answers reads from its own state machine, skipping the log. */
  localReads?: boolean;
  /** Acknowledge a write as soon as the leader places it in its log, before it commits. */
  ackOnPlacement?: boolean;
  /** Acknowledge when the proposing node applies the index, without checking whose entry is there. */
  ackByIndex?: boolean;
}

export const defaultWorkload: WorkloadOptions = { minIntervalMs: 20, maxIntervalMs: 100, keys: 5, clients: 3, timeoutMs: 250 };

/** Pause before retrying after a rejection or a lost entry. */
const RETRY_MIN_MS = 10;
const RETRY_MAX_MS = 50;

/**
 * A client (dissertation section 6.3): one operation outstanding at a time, numbered by `seq`,
 * retried with the same (client, seq) until some node answers. It sends to the node it believes
 * is leader, follows the leader hint in a rejection, and on a timeout tries a random node.
 */
interface Client {
  index: number;
  name: string;
  seq: number;
  op: HistoryOp | null;
  command: KvCommand | null;
  guess: NodeId;
  /** The attempt it is waiting on: a node, and the index its entry was placed at or its read token. */
  waiting: { node: NodeId; index: number } | { node: NodeId; read: number } | null;
  /** Invalidates scheduled retries and timeouts. */
  gen: number;
}

/** Someone waiting for an index to be applied on a node: a client, or a direct propose() caller. */
interface Waiter {
  op: HistoryOp;
  client: Client | null;
}

/** A ReadIndex read registered on a node, with the highest commitIndex anywhere when it arrived. */
interface PendingRead {
  client: Client;
  floor: number;
}

export interface SimOptions {
  seed: number;
  /** Voters in the initial configuration. Default 5. */
  nodeCount?: number;
  /** Servers that exist but start outside the configuration, for membership changes to add. */
  spares?: number;
  timings?: Partial<Record<keyof typeof defaultTimings, number>>;
  network?: Partial<NetworkOptions>;
  /** Random faults on a random schedule. Off when false. */
  nemesis?: Partial<NemesisOptions> | false;
  /** Clients sending reads and writes, with retries. Off when false. */
  workload?: Partial<WorkloadOptions> | false;
  plantedBugs?: PlantedBugs;
  serviceBugs?: ServiceBugs;
  /**
   * How client reads are served: 'readIndex' (dissertation 6.4, no log entry; the default) or
   * 'log' (a `get` entry ordered with the writes, as before ReadIndex existed), or 'lease'
   * (ReadIndex, but a leader holding a lease answers without a round trip; dissertation 6.4.1).
   */
  reads?: 'readIndex' | 'log' | 'lease';
  /**
   * Clock drift: each node's clock runs at a rate drawn uniformly from [1 - d, 1 + d] of real time,
   * from an offset of its own, and its timers run on that clock. Nodes are told the bound
   * (RaftConfig.maxClockDrift). Default 0: every clock is real time.
   */
  clockDrift?: number;
  /**
   * 'extremes': every clock runs at exactly 1 - d or 1 + d, chosen per node: the worst case the
   * bound allows, where a slow leader's lease meets fast followers. 'uniform' (default): anywhere
   * in between.
   */
  clockSpread?: 'uniform' | 'extremes';
  /** Settings of each server's own, over the ones all share. */
  perServer?: (id: NodeId) => Partial<Omit<RaftConfig, 'random'>>;
  /** RaftConfig.snapshotChunkSize for every node. Default: drawn per seed, 64 to 4096. */
  snapshotChunkSize?: number;
  /**
   * Membership faults add a server through addServer, which catches it up as a non-voting member
   * first (dissertation 4.2.1), instead of placing the change at once. Default false.
   */
  catchUp?: boolean;
  /**
   * RaftConfig.followerReads (dissertation 6.4), and clients send each read to a random server
   * rather than the one they believe leads. Default false.
   */
  followerReads?: boolean;
  /**
   * RaftConfig.pipeline (dissertation 10.2.2). Default true. 'mixed': odd-numbered servers do not
   * pipeline, so a pipelining leader also hears refusals from servers whose logs are too short.
   */
  pipeline?: boolean | 'mixed';
  /** RaftConfig.shareReadRounds (dissertation 6.4). Default true. */
  shareReadRounds?: boolean;
  /**
   * RaftConfig.batch (dissertation 10.2.2). Default true here, though RaftConfig's default is
   * false: the simulator always ends batches, and this is the path a production host takes. A
   * batch ends when the server's inbox empties, or after BATCH_MAX items; without load, every
   * event is a batch of its own.
   */
  batch?: boolean;
  /**
   * RaftConfig.applyPauses. Each server stops applying after a few entries, drawn at random, and
   * goes on up to APPLY_DELAY_MAX_MS later, handling whatever comes in between. Default false.
   */
  applyPauses?: boolean;
  /**
   * With applyPauses: one server, drawn per seed, waits up to SLOW_DELAY_MAX_MS instead while faults last, and each time a
   * server is left with entries to apply, a leader may be asked to offer it a snapshot (RaftNode.offerSnapshot). Default false.
   */
  slowServer?: boolean;
  /** RaftConfig.trailingEntries: a number of its own for each server, drawn per seed, 0 to 64. Default false: none. */
  trailingEntries?: boolean;
  /**
   * Record every node at its boundary (sim/recording.ts): one recording per node incarnation, in
   * `recordings`, for replaying into a port. Off by default; it costs memory and time. Given a
   * function, it is called once per incarnation and the lines go to the sink it returns instead.
   */
  recordNodes?: boolean | RecordSinks;
  /** RaftConfig.noopOnElection. Default true. */
  noopOnElection?: boolean;
  /** RaftConfig.preVote and RaftConfig.checkQuorum. Default true. */
  preVote?: boolean;
  checkQuorum?: boolean;
  /**
   * What a server's work costs, in ms of real time. Without it (the default) a server handles
   * any number of messages and requests at once, for nothing. With it, each server works through
   * incoming messages and client requests one at a time, in arrival order, and each disk sync
   * holds back what the handler sends until the sync is done. Sending and timers cost nothing.
   */
  load?: LoadOptions;
  /** Keep a human-readable line per event (slower; for replaying a failing seed). */
  traceLog?: boolean;
  /** Stop by throwing SimHalt once this many events have run. For visualizers scrubbing a run. */
  haltAtStep?: number;
}

export interface LoadOptions {
  /** Handling one incoming message. */
  messageMs: number;
  /** Taking one client request: parsing it, and answering it later. */
  requestMs: number;
  /** One disk sync. */
  syncMs: number;
}

/** Thrown by step() when SimOptions.haltAtStep is reached. Not a failure. */
export class SimHalt extends Error {
  constructor(step: number) {
    super(`halted at step ${step}`);
    this.name = 'SimHalt';
  }
}

/** A message on the wire, for drawing. */
export interface InFlight {
  from: NodeId;
  to: NodeId;
  msg: Message;
  sentAt: number;
  deliverAt: number;
}

/**
 * What the simulator's state machine puts in a snapshot: the store, plus the prefix chain of the
 * entries it had applied, which lets the checker compare a snapshot with the committed log.
 */
export interface SimSnapshotData {
  kv: KvState;
  chain: Chain;
}

/** Batching under load: the most inbox items in one batch, so a busy server still sends. */
const BATCH_MAX = 64;

/** With applyPauses: the chance of stopping before an entry, and the longest until going on. */
const APPLY_PAUSE_CHANCE = 0.25;
const APPLY_DELAY_MAX_MS = 30;
/** With slowServer: the longest until that one goes on, and the chance of an offer to a server that stopped. */
const SLOW_DELAY_MAX_MS = 400;
const OFFER_CHANCE = 0.3;
/** That a leader asked to offer its snapshot withdraws what it offered instead. */
const WITHDRAW_CHANCE = 0.25;

/** An item in a node's inbox, with load on. */
type Work =
  | { kind: 'msg'; from: NodeId; msg: Message; sentAt: number }
  | { kind: 'req'; client: number; gen: number };

type SimEvent =
  | { kind: 'deliver'; from: NodeId; to: NodeId; msg: Message; sentAt: number }
  /** With load on: `node` finishes the item at the head of its inbox and handles it. */
  | { kind: 'work'; node: NodeId; life: number }
  | { kind: 'timer'; node: NodeId; timer: TimerKind; gen: number }
  /** With applyPauses: `node` goes on applying. */
  | { kind: 'apply'; node: NodeId; life: number }
  | { kind: 'nemesis' }
  | { kind: 'client'; client: number; gen: number };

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
  /** Every client write any node has applied, i.e. every write a client could be told succeeded. */
  readonly committedIds = new Set<string>();
  /**
   * Every client operation, with when it was called and when (if ever) the client heard back. A
   * client hears back when the node it is waiting on applies its entry; it retries until then, so
   * an operation is open only if the run ended first.
   */
  private readonly history: HistoryOp[] = [];
  /**
   * Direct propose() calls (tests, the soak's barrier) that definitely failed: their index came to
   * hold another entry and they are not retried. Clients retry instead, so never land here.
   */
  private readonly failedOps = new Set<HistoryOp>();
  /** Per node, who is waiting on which log index. Cleared when the node crashes. */
  private readonly pending: Map<number, Waiter>[];
  /** Per node, ReadIndex reads by token. Cleared when the node crashes. */
  private readonly pendingReads: Map<number, PendingRead>[];
  private readCounter = 0;
  /**
   * The highest index any node has ever applied or restored, so committed. A node applies an index
   * as soon as it learns it is committed (with applyPauses it may not, so there each node's
   * commitIndex counts too), so this is the highest commitIndex ever reached; unlike the nodes' own
   * commitIndex it survives restarts, which start a node over at its snapshot.
   */
  private highestCommitted = 0;
  private readonly readMode: 'readIndex' | 'log' | 'lease';
  /** Per node: its clock's rate against real time, and its reading at real time 0. */
  readonly clockRate: number[];
  private readonly clockOffset: number[];
  private readonly clients: Client[];
  private writeCounter = 0;
  /** Orders history calls and returns; finer than `now`, which many events share. */
  private historyClock = 0;
  private readonly serviceBugs: ServiceBugs;
  private readonly haltAtStep: number;
  readonly trace: string[] | null;
  /** With traceLog: the number of events run when each trace line was written. */
  readonly traceSteps: number[] | null;

  now = 0;
  steps = 0;
  messagesSent = 0;
  proposals = 0;
  crashes = 0;
  powerFailures = 0;
  blackouts = 0;
  snapshotsTaken = 0;
  /** Of those, how many the nemesis asked for. */
  snapshotsAsked = 0;
  /** AppendEntries that began with entries the sender's snapshot had cut (trailingEntries). */
  keptSent = 0;
  snapshotsInstalled = 0;
  /** Of those, how many covered only entries that the server knew to be committed, and had not applied (offerSnapshot). */
  snapshotsSkippedTo = 0;
  /** Client attempts after the first, and log entries a replica skipped as repeats. */
  retries = 0;
  duplicatesSkipped = 0;
  /** ReadIndex reads served, and of those, reads a leader took on its lease with no round trip. */
  readIndexReads = 0;
  leaseReads = 0;
  /** Configuration changes placed in a leader's log, and change requests a leader refused. */
  configChanges = 0;
  configRefusals = 0;
  /** Leadership transfers a leader accepted, TimeoutNow messages sent, and elections won after one. */
  transfers = 0;
  timeoutNows = 0;
  transferWins = 0;
  /** Catch-ups a leader began (addServer accepted), and how many ended placed or given up. */
  catchUps = 0;
  catchUpPromotions = 0;
  catchUpAborts = 0;
  private readonly catchUpAdds: boolean;
  /** Follower reads: ReadIndex requests sent, and reads a server served while not leader. */
  readIndexRequests = 0;
  followerReadsServed = 0;
  /** Follower reads refused by the leader or given up on a lost leader (readRefused); their clients
   * tried again after the retry pause rather than at their timeout. */
  readsRefused = 0;
  private readonly followerReads: boolean;
  traceHash = 0x811c9dc5;

  private nodeList: RaftNode[];
  private readonly recordNodes: boolean | RecordSinks;
  /** With recordNodes: every node incarnation's recording, in the order they were made. */
  readonly recordings: NodeRecorder[] = [];
  private readonly up: boolean[];
  private readonly queue = new EventQueue<SimEvent>();
  private readonly load: LoadOptions | null;
  /**
   * With load on: per node, the messages and client requests waiting for it, whether it is working
   * through them, when it last became free, and its life (bumped on crash, so a crashed node's
   * work is not finished by its next incarnation).
   */
  private readonly inbox: Work[][];
  private readonly working: boolean[];
  private readonly freeAt: number[];
  private readonly life: number[];
  /** With load on: syncs per node, and the sends of the handler now running, held until its syncs end. */
  private readonly syncs: number[];
  /** Per node, every record it has written folded together, synced or not: what it believes is stored. */
  private readonly written: (PersistentState | null)[];
  /** Batching: on, and per node the inbox items handled since the last batch ended. */
  private readonly batch: boolean;
  private readonly batchItems: number[];
  private held: { node: NodeId; sends: { to: NodeId; msg: Message; delay: number }[] } | null = null;
  /** With load on: busy time per node, for utilisation. */
  readonly busyMs: number[];
  private readonly timerGen: Array<Record<TimerKind, number>>;
  private readonly configs: RaftConfig[];
  private readonly nemesis: Nemesis | null;
  private nemesisActive: boolean;
  private readonly workload: WorkloadOptions | null;
  private readonly workloadRng: Rng;
  private workloadActive: boolean;
  private readonly diskRng: Rng;
  /**
   * With applyPauses: what draws the pauses, and per node, whether an 'apply' event is due.
   */
  private readonly applyRng: Rng | null;
  private readonly applyDue: boolean[];
  /** Times a node stopped with entries still to apply. */
  applyPausesTaken = 0;
  /** With slowServer: which. */
  private slow: NodeId | null = null;
  /**
   * CheckQuorum, observed from outside: per node, when it last took office (or its configuration
   * changed under it), and when each peer's reply in its term was last delivered to it.
   */
  private readonly checkQuorumMs: number | null;
  private readonly office: ({ key: string; since: number; heard: Map<NodeId, number> } | null)[];

  constructor(opts: SimOptions) {
    this.seed = opts.seed;
    const n = opts.nodeCount ?? 5;
    this.ids = Array.from({ length: n + (opts.spares ?? 0) }, (_, i) => i);
    const initialVoters = this.ids.slice(0, n);
    this.trace = opts.traceLog ? [] : null;
    this.traceSteps = opts.traceLog ? [] : null;
    this.haltAtStep = opts.haltAtStep ?? Infinity;
    this.disks = this.ids.map(() => new SimDisk());
    this.written = this.ids.map(() => null);
    this.serviceBugs = opts.serviceBugs ?? {};
    this.kv = this.ids.map(() => new KvStore(this.serviceBugs));
    this.appliedChain = this.ids.map(() => EMPTY);
    this.pending = this.ids.map(() => new Map());
    this.pendingReads = this.ids.map(() => new Map());
    this.readMode = opts.reads ?? 'readIndex';
    this.up = this.ids.map(() => true);
    this.timerGen = this.ids.map(() => ({ election: 0, heartbeat: 0, contact: 0, quorum: 0, transfer: 0, catchUp: 0 }));
    this.catchUpAdds = opts.catchUp === true;
    this.followerReads = opts.followerReads === true;
    this.load = opts.load ?? null;
    this.inbox = this.ids.map(() => []);
    this.batch = opts.batch !== false;
    this.batchItems = this.ids.map(() => 0);
    this.working = this.ids.map(() => false);
    this.freeAt = this.ids.map(() => 0);
    this.life = this.ids.map(() => 0);
    this.syncs = this.ids.map(() => 0);
    this.busyMs = this.ids.map(() => 0);

    this.recordNodes = opts.recordNodes ?? false;
    const root = new Rng(opts.seed);
    this.network = new Network(root.fork(), { ...defaultNetwork, ...opts.network });
    const nemesisRng = root.fork();
    this.nemesis = opts.nemesis === false ? null : new Nemesis(nemesisRng, { ...defaultNemesis, ...opts.nemesis });
    this.nemesisActive = this.nemesis !== null;

    this.configs = this.ids.map((id) => {
      const rng = root.fork();
      return {
        ...defaultTimings,
        ...opts.timings,
        random: () => rng.float(),
        ...(opts.noopOnElection === false ? { noopOnElection: false } : {}),
        ...(opts.preVote === false ? { preVote: false } : {}),
        ...(opts.checkQuorum === false ? { checkQuorum: false } : {}),
        ...(opts.reads === 'lease' ? { leaseReads: true } : {}),
        ...(opts.followerReads ? { followerReads: true } : {}),
        ...(opts.pipeline === false || (opts.pipeline === 'mixed' && id % 2 === 1) ? { pipeline: false } : {}),
        ...(opts.shareReadRounds === false ? { shareReadRounds: false } : {}),
        ...(opts.batch !== false ? { batch: true } : {}),
        ...(opts.applyPauses ? { applyPauses: true } : {}),
        ...(opts.clockDrift ? { maxClockDrift: opts.clockDrift } : {}),
        ...(opts.spares ? { initialVoters } : {}),
        ...(opts.plantedBugs ? { plantedBugs: opts.plantedBugs } : {}),
        ...opts.perServer?.(id),
      };
    });
    this.workloadRng = root.fork();
    this.workload = opts.workload === false ? null : { ...defaultWorkload, ...opts.workload };
    this.workloadActive = this.workload !== null;
    this.clients = Array.from({ length: this.workload?.clients ?? 0 }, (_, i) => ({
      index: i,
      name: `c${i}`,
      seq: 0,
      op: null,
      command: null,
      guess: this.workloadRng.pick(this.ids),
      waiting: null,
      gen: 0,
    }));
    this.diskRng = root.fork();
    this.checkQuorumMs = opts.checkQuorum === false ? null : Math.max(...this.configs.map((c) => c.electionTimeoutMinMs));
    this.office = this.ids.map(() => null);
    // Unless fixed by the caller, each seed compacts at its own threshold, from every few
    // entries (snapshots constantly in flight) to rarely.
    const thresholdRng = root.fork();
    const threshold = opts.timings?.snapshotThreshold ?? thresholdRng.int(4, 64);
    for (const c of this.configs) c.snapshotThreshold = threshold;
    // Forked after every other stream, so runs without drift are exactly what they were.
    const clockRng = root.fork();
    const drift = opts.clockDrift ?? 0;
    const extremes = opts.clockSpread === 'extremes';
    this.clockRate = this.ids.map(() => {
      if (drift === 0) return 1;
      return extremes ? (clockRng.chance(0.5) ? 1 - drift : 1 + drift) : 1 - drift + 2 * drift * clockRng.float();
    });
    this.clockOffset = this.ids.map(() => (drift > 0 ? clockRng.int(0, 100_000) : 0));
    // Unless fixed by the caller, each seed cuts snapshots into pieces of its own size. The texts
    // sent are 190 to 6,170 characters, median 2,242 (8 profiles, 10 seeds each), so 64 to 4096
    // means 1 to about 100 pieces, one per round trip; with large pieces most go whole. At 9 and 10
    // characters, two seeds of 200 could not finish in the 5 s the soak allows after healing (they
    // did in 20 s).
    const chunkRng = root.fork();
    const chunk = opts.snapshotChunkSize ?? chunkRng.int(64, 4096);
    for (const c of this.configs) c.snapshotChunkSize = chunk;

    this.applyRng = opts.applyPauses ? root.fork() : null;
    this.applyDue = this.ids.map(() => false);
    this.slow = this.applyRng && opts.slowServer ? this.applyRng.pick(this.ids) : null;
    if (opts.trailingEntries) {
      const trailingRng = root.fork();
      for (const c of this.configs) c.trailingEntries = trailingRng.int(0, 64);
    }

    this.nodeList = this.ids.map((id) => this.makeNode(id));
    for (const node of this.nodeList) node.start();
    if (this.nemesis) this.queue.push(this.nemesis.nextDelay(), { kind: 'nemesis' });
    for (const c of this.clients) this.scheduleClient(c, this.nextClientDelay());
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

  /**
   * Ask a leader to add or remove a server (dissertation 4.1). A quarter of requests change two
   * servers at once, which a correct leader refuses. Keeps at least three voters.
   */
  reconfigure(rng: Rng): string {
    const leaders = this.leaders();
    if (leaders.length === 0) return 'reconfigure: no leader';
    const id = rng.pick(leaders);
    const voters = this.node(id).view().voters;
    let next = voters.slice();
    const steps = rng.chance(0.25) ? 2 : 1;
    for (let i = 0; i < steps; i++) {
      const outside = this.ids.filter((x) => !next.includes(x));
      const canAdd = outside.length > 0;
      const canRemove = next.length > 3;
      if (!canAdd && !canRemove) break;
      if (canAdd && (!canRemove || rng.chance(0.5))) next = [...next, rng.pick(outside)];
      else {
        const gone = rng.pick(next);
        next = next.filter((x) => x !== gone);
      }
    }
    next.sort((a, b) => a - b);
    const what = `reconfigure ${id}: {${voters.join(',')}} -> {${next.join(',')}}`;
    const added = next.filter((x) => !voters.includes(x));
    if (this.catchUpAdds && added.length === 1 && next.length === voters.length + 1) {
      if (!this.node(id).addServer(added[0] as NodeId)) {
        this.configRefusals++;
        return `${what} refused`;
      }
      this.catchUps++;
      return `${what} catching up ${added[0]}`;
    }
    const placed = this.node(id).changeConfig(next);
    if (!placed) {
      this.configRefusals++;
      return `${what} refused`;
    }
    this.configChanges++;
    return `${what} placed ${placed.index}@${placed.term}`;
  }

  private tallyCatchUp(n: RaftNode, [promotions, aborts]: number[]): void {
    const p = n.stats.catchUpPromotions - (promotions as number);
    if (p > 0) {
      this.catchUpPromotions += p;
      this.configChanges += p;
    }
    this.catchUpAborts += n.stats.catchUpAborts - (aborts as number);
  }

  /** Ask a leader to hand leadership to another voter of its configuration (dissertation 3.10). */
  transfer(rng: Rng): string {
    const leaders = this.leaders();
    if (leaders.length === 0) return 'transfer: no leader';
    const id = rng.pick(leaders);
    const others = this.node(id).view().voters.filter((v) => v !== id);
    if (others.length === 0) return `transfer ${id}: no other voter`;
    const to = rng.pick(others);
    if (!this.node(id).transferLeadership(to)) return `transfer ${id} -> ${to} refused`;
    this.transfers++;
    return `transfer ${id} -> ${to}`;
  }

  /** Have a server that is up snapshot at once, as an operator does before a backup. */
  askSnapshot(rng: Rng): string {
    const id = rng.pick(this.ids.filter((i) => this.isUp(i)));
    const before = this.node(id).view().snapshotIndex;
    const index = this.node(id).takeSnapshot();
    if (index > before) this.snapshotsAsked++;
    return `snapshot ${id} asked: ${before} -> ${index}`;
  }

  /** Have a leader send another server its snapshot, as its host does for one that applies slowly. */
  offerSnapshot(rng: Rng): string {
    const leaders = this.leaders();
    if (leaders.length === 0) return 'offer: no leader';
    const id = rng.pick(leaders);
    const to = rng.pick(this.ids.filter((i) => i !== id));
    if (rng.chance(WITHDRAW_CHANCE)) {
      this.node(id).withdrawOffer(to);
      return `offer ${id} -> ${to} withdrawn`;
    }
    return `offer ${id} -> ${to}${this.node(id).offerSnapshot(to) ? '' : ' refused'}`;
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
    // Its queued messages and requests go with it.
    (this.life as number[])[id] = (this.life[id] as number) + 1;
    (this.inbox[id] as Work[]).length = 0;
    this.working[id] = false;
    this.freeAt[id] = this.now;
    this.applyDue[id] = false;
    // The node's clients lose their connection: whatever they were waiting on stays open.
    this.pending[id]?.clear();
    this.pendingReads[id]?.clear();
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
    this.kv[id] = new KvStore(this.serviceBugs);
    this.appliedChain[id] = EMPTY;
    this.checker.onRestart(id);
    this.written[id] = (this.disks[id] as SimDisk).read();
    const node = this.makeNode(id, this.written[id]);
    this.nodeList[id] = node;
    node.start();
  }

  /**
   * One request to one node, with no retry: for tests and the soak's barrier. Returns the
   * placement, or null if the node is down or not leader.
   */
  propose(id: NodeId, command: KvCommand): { index: number; term: number } | null {
    if (!this.isUp(id)) return null;
    const node = this.node(id);
    if (command.op === 'get' && this.serviceBugs.localReads) {
      const v = node.view();
      if (v.role !== 'leader') return null;
      const op = this.openOp(command);
      this.closeOp(op, (this.kv[id] as KvStore).get(command.key) ?? null);
      this.record(`local read ${id} ${command.id}`);
      return { index: v.lastLogIndex, term: v.term };
    }
    // Wait before proposing: a single-node cluster can apply the entry before propose() returns.
    const expected = node.view().lastLogIndex + 1;
    const op = this.openOp(command);
    const ack = this.serviceBugs.ackOnPlacement === true && command.op !== 'get';
    if (!ack) this.pending[id]?.set(expected, { op, client: null });
    const placed = node.propose(command);
    if (!placed) {
      this.pending[id]?.delete(expected);
      this.history.pop();
      return null;
    }
    if (placed.index !== expected) throw new Error(`node ${id} placed at ${placed.index}, expected ${expected}`);
    this.proposals++;
    this.record(`propose ${id} ${command.id} -> ${placed.index}@${placed.term}`);
    // Called from outside an event (a test), so end the batch here, as an event would.
    if (this.batch && !this.working[id]) this.endBatch(id);
    if (ack) this.closeOp(op, null);
    return placed;
  }

  /** The client history: every accepted operation except those known to have failed. */
  clientHistory(): HistoryOp[] {
    return this.history.filter((op) => !this.failedOps.has(op));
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
        const n = this.node(ev.node);
        const counts = [n.stats.catchUpPromotions, n.stats.catchUpAborts];
        this.handled(ev.node, () => n.onTimer(ev.timer));
        this.tallyCatchUp(n, counts);
        break;
      }
      case 'deliver': {
        if (!this.isUp(ev.to)) {
          line = `lost ${ev.from}>${ev.to} ${ev.msg.type} (down)`;
          break;
        }
        if (!this.network.options.inFlightCrossesCuts && !this.network.linkUp(ev.from, ev.to)) {
          line = `lost ${ev.from}>${ev.to} ${ev.msg.type}`;
          break;
        }
        if (this.load) {
          this.enqueue(ev.to, { kind: 'msg', from: ev.from, msg: ev.msg, sentAt: ev.sentAt });
          return true;
        }
        line = this.handleMessage(ev.from, ev.to, ev.msg);
        break;
      }
      case 'work': {
        if (ev.life !== this.life[ev.node] || !this.isUp(ev.node)) return true; // crashed meanwhile
        const box = this.inbox[ev.node] as Work[];
        const w = box.shift() as Work;
        if (w.kind === 'msg') line = this.handled(ev.node, () => this.handleMessage(w.from, ev.node, w.msg));
        else {
          const c = this.clients[w.client] as Client;
          // The client gave up while the request waited (its timeout ran out): drop it.
          line = w.gen === c.gen ? this.handled(ev.node, () => this.serve(c, ev.node)) : `drop ${c.name} request at ${ev.node} (client gave up)`;
        }
        if (this.batch) {
          // A batch is what piled up while the server was busy: end it once the inbox is empty.
          const n = (this.batchItems[ev.node] as number) + 1;
          this.batchItems[ev.node] = n;
          if (box.length === 0 || n >= BATCH_MAX) this.endBatch(ev.node);
        }
        this.freeAt[ev.node] = Math.max(this.freeAt[ev.node] as number, this.now);
        this.working[ev.node] = false;
        if (box.length > 0) this.startWork(ev.node);
        break;
      }
      case 'apply': {
        if (ev.life !== this.life[ev.node]) return true; // crashed meanwhile
        this.applyDue[ev.node] = false;
        const n = this.node(ev.node);
        if (n.applyPending() === 0) return true; // a snapshot from the leader covered the rest
        this.handled(ev.node, () => n.applyMore());
        line = `apply ${ev.node} to ${n.view().lastApplied}`;
        break;
      }
      case 'nemesis': {
        if (!this.nemesis || !this.nemesisActive) return true;
        line = `nemesis ${this.nemesis.act(this)}`;
        this.queue.push(this.now + this.nemesis.nextDelay(), { kind: 'nemesis' });
        break;
      }
      case 'client': {
        const c = this.clients[ev.client];
        if (!c || ev.gen !== c.gen) return true; // superseded by an answer or a newer attempt
        const acted = this.clientAct(c);
        if (acted === null) return true;
        line = acted;
        break;
      }
    }

    // Batching: a server not working through its inbox ends its batch with the event.
    if (this.batch) for (const id of this.ids) if (!this.working[id]) this.endBatch(id);
    this.paused();
    this.steps++;
    this.record(line);
    const violation = this.checker.check(this.nodeList) ?? this.checkLeadersInContact() ?? this.checkLeases();
    if (violation) throw new InvariantViolation(this.seed, this.now, this.steps, violation);
    if (this.steps >= this.haltAtStep) throw new SimHalt(this.steps);
    return true;
  }

  /** Hand a message to its node: updates CheckQuorum's outside record, and the counters. */
  private handleMessage(from: NodeId, to: NodeId, m: Message): string {
    const line = `recv ${from}>${to} ${describe(m)}`;
    const target = this.node(to);
    const before = target.snapshotInfo();
    const committed = target.view().commitIndex;
    if ((m.type === 'AppendEntriesReply' || m.type === 'InstallSnapshotReply') && m.term === target.view().term) {
      this.office[to]?.heard.set(from, this.now);
    }
    const wins = target.stats.transferWins;
    const counts = [target.stats.catchUpPromotions, target.stats.catchUpAborts];
    target.onMessage(from, m);
    if (target.stats.transferWins > wins) this.transferWins++;
    this.tallyCatchUp(target, counts);
    if (target.snapshotInfo() !== before && m.type === 'InstallSnapshot') {
      this.snapshotsInstalled++;
      if (m.lastIncludedIndex <= committed) this.snapshotsSkippedTo++;
    }
    return line;
  }

  /** The node's storage records fold to its own term, vote, log and snapshot. A bug here is ours, not Raft's. */
  private checkWritten(id: NodeId, w: PersistentState): void {
    const n = this.nodeList[id] as RaftNode;
    const v = n.view();
    const log = n.logEntries();
    const voteOk = w.votedFor === v.votedFor || this.configs[id]?.plantedBugs?.forgetVoteOnRestart === true;
    const same = w.currentTerm === v.term && voteOk && w.snapshot === n.snapshotInfo() &&
      w.log.length === log.length && w.log.every((e, i) => e === log[i]);
    if (!same) throw new Error(`storage: node ${id}'s records do not fold to its state (term ${w.currentTerm}/${v.term}, log ${w.log.length}/${log.length})`);
  }

  /** Batching: end the node's batch if it holds anything, charging its sync as a handler's. */
  private endBatch(id: NodeId): void {
    this.batchItems[id] = 0;
    if (!this.isUp(id)) return;
    const n = this.node(id);
    if (n.batchPending()) this.handled(id, () => n.endBatch());
  }

  /** With applyPauses: have each node that stopped with entries to apply go on later. */
  private paused(): void {
    if (!this.applyRng) return;
    for (const id of this.ids) {
      if (!this.isUp(id)) continue;
      const n = this.node(id);
      this.highestCommitted = Math.max(this.highestCommitted, n.view().commitIndex);
      if (this.applyDue[id] || n.applyPending() === 0) continue;
      this.applyDue[id] = true;
      this.applyPausesTaken++;
      const longest = id === this.slow && this.nemesisActive ? SLOW_DELAY_MAX_MS : APPLY_DELAY_MAX_MS;
      this.queue.push(this.now + this.applyRng.int(1, longest), { kind: 'apply', node: id, life: this.life[id] as number });
      if (this.slow !== null && this.applyRng.chance(OFFER_CHANCE)) {
        for (const leader of this.leaders()) if (leader !== id) this.handled(leader, () => this.node(leader).offerSnapshot(id));
      }
    }
  }

  // --- Load ------------------------------------------------------------------------

  /** With load on: queue a message or request at a node, and start on it if the node is idle. */
  private enqueue(id: NodeId, w: Work): void {
    (this.inbox[id] as Work[]).push(w);
    if (!this.working[id]) this.startWork(id);
  }

  /** Begin the head of the node's inbox once the node is free; it is handled when the work is done. */
  private startWork(id: NodeId): void {
    const load = this.load as LoadOptions;
    const head = (this.inbox[id] as Work[])[0] as Work;
    const cost = head.kind === 'msg' ? load.messageMs : load.requestMs;
    const start = Math.max(this.now, this.freeAt[id] as number);
    this.working[id] = true;
    (this.busyMs as number[])[id] = (this.busyMs[id] as number) + cost;
    this.queue.push(start + cost, { kind: 'work', node: id, life: this.life[id] as number });
  }

  /**
   * Run a node's handler. With load on, what it sends is held until the disk syncs it made are
   * done, and the node is busy until then: Raft persists before it replies.
   */
  private handled<T>(id: NodeId, f: () => T): T {
    if (!this.load) return f();
    const before = this.syncs[id] as number;
    const outer = this.held;
    const held = { node: id, sends: [] as { to: NodeId; msg: Message; delay: number }[] };
    this.held = held;
    try {
      return f();
    } finally {
      this.held = outer;
      const extra = ((this.syncs[id] as number) - before) * this.load.syncMs;
      if (extra > 0) {
        this.freeAt[id] = Math.max(this.freeAt[id] as number, this.now) + extra;
        (this.busyMs as number[])[id] = (this.busyMs[id] as number) + extra;
      }
      for (const s of held.sends) this.queue.push(this.now + extra + s.delay, { kind: 'deliver', from: id, to: s.to, msg: s.msg, sentAt: this.now });
    }
  }

  /**
   * CheckQuorum's promise, checked against deliveries rather than the node's own bookkeeping: a
   * node still leading 2 x electionTimeoutMinMs after taking office (or after its configuration
   * last changed) has had replies in its term from a majority within the last 2 x that. A check
   * every period passes only on replies since the previous one, so none can be older.
   */
  private checkLeadersInContact(): string | null {
    if (this.checkQuorumMs === null) return null;
    // A check period is electionTimeoutMinMs of the leader's clock: up to 1 / (1 - d) of real time,
    // rounded up to whole ms as every timer is. Two periods, rounded the same way (seed 2445 of the
    // harshest lease mix failed when the window was the unrounded 375 ms against two 188 ms periods).
    const window = 2 * Math.ceil(this.checkQuorumMs / Math.min(...this.clockRate));
    for (const id of this.ids) {
      const v = this.node(id).view();
      if (!this.isUp(id) || v.role !== 'leader') {
        this.office[id] = null;
        continue;
      }
      const key = `${v.term}:${v.configIndex}:${v.voters.join(',')}`;
      let o = this.office[id];
      if (!o || o.key.split(':')[0] !== String(v.term)) o = { key, since: this.now, heard: new Map() };
      else if (o.key !== key) o = { key, since: this.now, heard: o.heard };
      this.office[id] = o;
      if (this.now - o.since <= window) continue;
      let heard = v.voters.includes(id) ? 1 : 0;
      for (const p of v.voters) if (p !== id && this.now - (o.heard.get(p) ?? -Infinity) <= window) heard++;
      const majority = Math.floor(v.voters.length / 2) + 1;
      if (heard < majority) {
        return `stale leader: node ${id} still leads term ${v.term} with replies from ${heard} of ${v.voters.length} voters (counting itself) in the last ${window}ms`;
      }
    }
    return null;
  }

  /**
   * What a lease promises (dissertation 6.4.1): while a node holds one, no node leads a newer term.
   * Checked at every event, so it fires the moment an election overlaps a lease, whether or not a
   * read happens to land in the overlap. A crashed node holds nothing.
   */
  private checkLeases(): string | null {
    if (this.readMode !== 'lease') return null;
    for (const id of this.ids) {
      if (!this.isUp(id) || !this.node(id).holdsLease()) continue;
      const term = this.node(id).view().term;
      for (const other of this.ids) {
        const v = this.node(other).view();
        if (other !== id && this.isUp(other) && v.role === 'leader' && v.term > term) {
          return `lease overlap: node ${id} holds a lease in term ${term} while node ${other} leads term ${v.term}`;
        }
      }
    }
    return null;
  }

  /** Messages scheduled for delivery, including ones a cut link or down node will drop. */
  inFlight(): InFlight[] {
    const out: InFlight[] = [];
    for (const s of this.queue.items()) {
      const ev = s.item;
      if (ev.kind === 'deliver') out.push({ from: ev.from, to: ev.to, msg: ev.msg, sentAt: ev.sentAt, deliverAt: s.time });
    }
    return out;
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
    // Agreement is among the leader's configuration: a removed server hears from no one. A leader
    // that has removed itself is not stable either; it steps down once the change commits.
    if (!leader.voters.includes(leader.id)) return null;
    const agreed = leader.voters.every((id) => {
      const v = views[id] as NodeView;
      return v.term === leader.term && (v.id === leader.id || (v.role === 'follower' && v.leaderId === leader.id));
    });
    return agreed ? leader.id : null;
  }


  private nextClientDelay(): number {
    const w = this.workload ?? defaultWorkload;
    return this.workloadRng.int(w.minIntervalMs, w.maxIntervalMs);
  }

  // --- Clients -------------------------------------------------------------------

  private scheduleClient(c: Client, ms: number): void {
    c.gen++;
    this.queue.push(this.now + ms, { kind: 'client', client: c.index, gen: c.gen });
  }

  /** A client's turn: start its next operation, or retry the outstanding one. Null: nothing to do. */
  private clientAct(c: Client): string | null {
    const w = this.workload as WorkloadOptions;
    if (c.op === null) {
      if (!this.workloadActive) return null; // faults are over: finish what is open, start nothing
      const kind = this.workloadRng.pick(['put', 'append', 'get'] as const);
      c.seq++;
      c.command = {
        id: `c${this.seed}.${c.name}.${c.seq}`,
        op: kind,
        key: `k${this.workloadRng.int(0, w.keys - 1)}`,
        value: kind === 'get' ? '' : `${++this.writeCounter},`,
        client: c.name,
        seq: c.seq,
      };
      c.op = this.openOp(c.command);
    } else {
      this.retries++;
      // A timeout: the node may be partitioned, slow or deposed. Try somewhere else. (Or a read the
      // node refused, readRefused: waiting is null then, so the guess stays.)
      if (c.waiting) c.guess = this.workloadRng.pick(this.ids);
    }
    return this.attempt(c);
  }

  private attempt(c: Client): string {
    // A read given up on: the node forgets it, as a server does when its caller's timeout runs out.
    const w = c.waiting;
    if (w && 'read' in w && this.isUp(w.node)) this.node(w.node).cancelRead(w.read);
    this.unwait(c);
    const cmd = c.command as KvCommand;
    // With follower reads, any server may take a read: spread them over the cluster.
    const target = this.followerReads && cmd.op === 'get' ? this.workloadRng.pick(this.ids) : c.guess;
    if (!this.isUp(target)) {
      c.guess = this.workloadRng.pick(this.ids);
      this.scheduleClient(c, this.workloadRng.int(RETRY_MIN_MS, RETRY_MAX_MS));
      return `client ${c.name} ${cmd.op} ${cmd.key} #${cmd.seq} -> ${target} down`;
    }
    if (this.load) {
      // Waits its turn at the node. The timeout runs from now; if it runs out first, the client
      // retries elsewhere and the node drops the request when it gets to it.
      this.scheduleClient(c, (this.workload as WorkloadOptions).timeoutMs);
      this.enqueue(target, { kind: 'req', client: c.index, gen: c.gen });
      return `client ${c.name} ${cmd.op} ${cmd.key} #${cmd.seq} -> ${target} queued`;
    }
    return this.serve(c, target);
  }

  /** The node takes the client's request. Without load, at once; with it, at its turn. */
  private serve(c: Client, target: NodeId): string {
    const cmd = c.command as KvCommand;
    const tag = `client ${c.name} ${cmd.op} ${cmd.key} #${cmd.seq} -> ${target}`;
    const retry = (): void => this.scheduleClient(c, this.workloadRng.int(RETRY_MIN_MS, RETRY_MAX_MS));
    const node = this.node(target);
    const redirect = (): void => {
      const hint = node.view().leaderId;
      c.guess = hint !== null && hint !== target ? hint : this.workloadRng.pick(this.ids);
      retry();
    };
    if (cmd.op === 'get' && this.serviceBugs.localReads) {
      if (node.view().role !== 'leader') {
        redirect();
        return `${tag} rejected`;
      }
      this.respond(c, (this.kv[target] as KvStore).get(cmd.key) ?? null);
      return `${tag} answered locally`;
    }
    if (cmd.op === 'get' && this.readMode !== 'log') {
      const token = ++this.readCounter;
      // Registered before the node is asked, since a single-node cluster answers at once.
      this.pendingReads[target]?.set(token, { client: c, floor: this.highestCommitted });
      c.waiting = { node: target, read: token };
      const hits = node.stats.leaseHits;
      const accepted = node.read(token);
      if (node.stats.leaseHits > hits) this.leaseReads++;
      if (!accepted) {
        this.unwait(c);
        redirect();
        return `${tag} rejected`;
      }
      if (c.waiting?.node === target) this.scheduleClient(c, (this.workload as WorkloadOptions).timeoutMs);
      return `${tag} read #${token}`;
    }
    // Wait before proposing: a single-node cluster can apply the entry before propose() returns.
    const ack = this.serviceBugs.ackOnPlacement === true && cmd.op !== 'get';
    const expected = node.view().lastLogIndex + 1;
    if (!ack) {
      this.pending[target]?.set(expected, { op: c.op as HistoryOp, client: c });
      c.waiting = { node: target, index: expected };
    }
    const placed = node.propose(cmd);
    if (!placed) {
      this.unwait(c);
      redirect();
      return `${tag} rejected`;
    }
    if (placed.index !== expected) throw new Error(`node ${target} placed at ${placed.index}, expected ${expected}`);
    this.proposals++;
    if (ack) {
      this.respond(c, null);
      return `${tag} placed ${placed.index}@${placed.term}, acknowledged`;
    }
    if (c.waiting !== null) this.scheduleClient(c, (this.workload as WorkloadOptions).timeoutMs);
    return `${tag} placed ${placed.index}@${placed.term}`;
  }

  private unwait(c: Client): void {
    const w = c.waiting;
    if (!w) return;
    if ('read' in w) this.pendingReads[w.node]?.delete(w.read);
    else {
      const map = this.pending[w.node];
      if (map?.get(w.index)?.client === c) map.delete(w.index);
    }
    c.waiting = null;
  }



  private respond(c: Client, result: string | null): void {
    this.closeOp(c.op as HistoryOp, result);
    this.unwait(c);
    c.op = null;
    c.command = null;
    this.scheduleClient(c, this.nextClientDelay());
  }

  private makeNode(id: NodeId, persisted?: PersistentState | null): RaftNode {
    const config = this.configs[id] as RaftConfig;
    if (!this.recordNodes) return new RaftNode(id, this.ids, this.hostFor(id), config, persisted);
    const { random, ...rest } = config;
    const header = { id, cluster: this.ids.slice(), config: rest, persisted: persisted ?? null };
    const rec = typeof this.recordNodes === 'function' ? new NodeRecorder(header, this.recordNodes(header)) : new NodeRecorder(header);
    if (typeof this.recordNodes !== 'function') this.recordings.push(rec);
    const node = new RaftNode(id, this.ids, rec.host(this.hostFor(id)), { ...config, random: rec.random(random) }, persisted);
    rec.wrap(node);
    return node;
  }

  private cancelTimers(id: NodeId): void {
    const gens = this.timerGen[id] as Record<TimerKind, number>;
    gens.election += 1;
    gens.heartbeat += 1;
    gens.contact += 1;
    gens.quorum += 1;
    gens.transfer += 1;
    gens.catchUp += 1;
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
        if (msg.type === 'TimeoutNow') this.timeoutNows++;
        if (msg.type === 'ReadIndex') this.readIndexRequests++;
        if (msg.type === 'AppendEntries' && msg.entries.length > 0 && msg.prevLogIndex < this.node(id).view().snapshotIndex) this.keptSent++;
        for (const delay of this.network.plan(id, to)) {
          if (this.held?.node === id) this.held.sends.push({ to, msg: structuredClone(msg), delay });
          else this.queue.push(this.now + delay, { kind: 'deliver', from: id, to, msg: structuredClone(msg), sentAt: this.now });
        }
      },
      now: (): number => (this.clockOffset[id] as number) + (this.clockRate[id] as number) * this.now,
      setTimer: (kind: TimerKind, ms: number): void => {
        const gens = this.timerGen[id] as Record<TimerKind, number>;
        gens[kind] += 1;
        // ms of the node's clock. Rounded up to whole ms of real time, so never early.
        const real = Math.ceil(ms / (this.clockRate[id] as number));
        this.queue.push(this.now + real, { kind: 'timer', node: id, timer: kind, gen: gens[kind] });
      },
      persist: (record: PersistRecord): void => {
        // The node never mutates entries or snapshots once made, so no deep copy.
        (this.disks[id] as SimDisk).write(record);
        // Every record, folded onto what came before, must give exactly the node's state.
        const folded = applyRecord(this.written[id] ?? null, record);
        this.written[id] = folded;
        this.checkWritten(id, folded);
      },
      sync: (): void => {
        (this.syncs as number[])[id] = (this.syncs[id] as number) + 1;
        (this.disks[id] as SimDisk).sync();
      },
      apply: (index: number, entry: LogEntry): void => {
        this.checker.onApply(id, index, entry);
        if (index > this.highestCommitted) this.highestCommitted = index;
        this.appliedChain[id] = extend(this.appliedChain[id] as Chain, entryUid(entry));
        const cmd = isKvCommand(entry.command) ? entry.command : null;
        const kv = this.kv[id] as KvStore;
        const dupsBefore = kv.duplicates;
        const result = cmd ? kv.apply(cmd) : null;
        if (kv.duplicates > dupsBefore) this.duplicatesSkipped++;
        if (cmd && cmd.op !== 'get') this.committedIds.add(cmd.id);
        const waiting = this.pending[id];
        const w = waiting?.get(index);
        if (!w || !waiting) return;
        waiting.delete(index);
        if (w.client) w.client.waiting = null;
        const answer = cmd?.id === w.op.id ? result : this.serviceBugs.ackByIndex ? (kv.get(w.op.key) ?? null) : undefined;
        if (answer !== undefined) {
          if (w.client) this.respond(w.client, answer);
          else this.closeOp(w.op, answer);
        } else if (w.client) {
          // Another entry took the index: this attempt is lost, so try again.
          this.scheduleClient(w.client, this.workloadRng.int(RETRY_MIN_MS, RETRY_MAX_MS));
        } else {
          // A direct proposal is never retried, so it never happens.
          this.failedOps.add(w.op);
        }
      },
      applyPause: (): boolean => (this.applyRng as Rng).chance(APPLY_PAUSE_CHANCE),
      snapshot: (): SimSnapshotData => {
        this.snapshotsTaken++;
        this.record(`snapshot ${id}`);
        return { kv: (this.kv[id] as KvStore).capture(), chain: this.appliedChain[id] as Chain };
      },
      restore: (snap: Snapshot): void => {
        const data = snap.data as SimSnapshotData;
        if (snap.lastIncludedIndex > this.highestCommitted) this.highestCommitted = snap.lastIncludedIndex;
        this.kv[id] = KvStore.restore(data.kv, this.serviceBugs);
        this.appliedChain[id] = data.chain;
        // Indices inside the snapshot are never applied here one by one, so their clients get no
        // answer from this node: those operations stay open.
        // Those clients time out and retry.
        const waiting = this.pending[id] as Map<number, Waiter>;
        for (const [index, w] of [...waiting]) {
          if (index > snap.lastIncludedIndex) continue;
          waiting.delete(index);
          if (w.client) w.client.waiting = null;
        }
        this.record(`restore ${id} ${snap.lastIncludedIndex}@${snap.lastIncludedTerm}`);
      },
      readReady: (token: number): void => {
        const reads = this.pendingReads[id] as Map<number, PendingRead>;
        const r = reads.get(token);
        if (!r) return; // the client gave up on this attempt
        reads.delete(token);
        // Checked here rather than left to the linearizability search, which only notices a stale
        // read when a write it missed changed the value.
        const applied = this.node(id).view().lastApplied;
        if (applied < r.floor) {
          throw new InvariantViolation(
            this.seed,
            this.now,
            this.steps + 1,
            `read freshness: node ${id} served read #${token} at applied index ${applied}, but index ${r.floor} was committed before the read arrived`,
          );
        }
        this.readIndexReads++;
        const byFollower = this.node(id).view().role !== 'leader';
        if (byFollower) this.followerReadsServed++;
        r.client.waiting = null;
        this.record(`read ${id} #${token} at ${applied}${byFollower ? ' (follower)' : ''}`);
        this.respond(r.client, (this.kv[id] as KvStore).get(r.client.command?.key ?? '') ?? null);
      },
      readRefused: (token: number): void => {
        const r = (this.pendingReads[id] as Map<number, PendingRead>).get(token);
        if (!r) return; // the client gave up on this attempt
        // Refused by the leader, or given up when the node lost its leader: the read will never be
        // served here, so try again after the retry pause rather than at the timeout. The node has
        // already dropped it: nothing to cancel.
        this.unwait(r.client);
        this.readsRefused++;
        this.record(`read ${id} #${token} refused`);
        this.scheduleClient(r.client, this.workloadRng.int(RETRY_MIN_MS, RETRY_MAX_MS));
      },
    };
  }

  private openOp(command: KvCommand): HistoryOp {
    const op: HistoryOp = {
      id: command.id,
      key: command.key,
      kind: command.op,
      value: command.value,
      call: this.historyClock++,
      ret: null,
      result: null,
      callMs: this.now,
    };
    this.history.push(op);
    return op;
  }

  private closeOp(op: HistoryOp, result: string | null): void {
    op.ret = this.historyClock++;
    op.retMs = this.now;
    op.result = op.kind === 'get' ? result : null;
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
    this.traceSteps?.push(this.steps);
  }
}

/** A message as one trace line. Snapshot pieces are summarized, not dumped. */
function describe(msg: Message): string {
  if (msg.type !== 'InstallSnapshot') return JSON.stringify(msg);
  const m = msg;
  return `{"type":"InstallSnapshot","term":${m.term},"leaderId":${m.leaderId},"lastIncludedIndex":${m.lastIncludedIndex},"lastIncludedTerm":${m.lastIncludedTerm},"offset":${m.offset},"length":${m.data.length},"done":${m.done}}`;
}
