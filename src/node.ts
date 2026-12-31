import { isConfigCommand, snapshotText } from './types.ts';
import type {
  AppendEntries,
  AppendEntriesReply,
  Host,
  InstallSnapshot,
  InstallSnapshotReply,
  LogEntry,
  Message,
  NodeId,
  NodeView,
  PersistentState,
  PersistRecord,
  ReadIndex,
  ReadIndexReply,
  RequestVote,
  RequestVoteReply,
  Role,
  Snapshot,
  TimeoutNow,
  TimerKind,
} from './types.ts';

/** Deliberately broken behaviour, used only to prove the invariant checkers catch it. */
export interface PlantedBugs {
  /** Grant a vote even after voting for someone else this term. */
  voteTwicePerTerm?: boolean;
  /** Count vote replies from earlier terms toward the current election. */
  countStaleVotes?: boolean;
  /** Commit an entry from an earlier term by counting replicas (the figure 8 bug). */
  commitOldTermEntries?: boolean;
  /** Accept AppendEntries without checking the entry at prevLogIndex. */
  skipPrevLogCheck?: boolean;
  /** Sync to disk only on timer ticks (group commit), not before every message. */
  lazySync?: boolean;
  /** Never record votedFor on disk, so a restarted node forgets who it voted for. */
  forgetVoteOnRestart?: boolean;
  /** Install a snapshot even when it is older than what this node has already committed. */
  installStaleSnapshot?: boolean;
  /** On InstallSnapshot, discard the whole log even when it holds the snapshot's last entry. */
  discardLogOnInstall?: boolean;
  /** Label a new snapshot with the current term instead of the term of its last entry. */
  snapshotWrongTerm?: boolean;
  /** Take a read's index from commitIndex before this leader has committed an entry of its term. */
  readBeforeTermCommit?: boolean;
  /** Serve a read without confirming that a majority still accepts this node as leader. */
  readWithoutQuorum?: boolean;
  /** Count any reply in this term as confirming every read, even replies to rounds sent before it. */
  readStaleAcks?: boolean;
  /** Accept a configuration change that adds or removes more than one server at once. */
  multiServerChange?: boolean;
  /** Accept a configuration change before this leader has committed an entry of its own term. */
  changeBeforeTermCommit?: boolean;
  /** Snapshot the initial configuration instead of the one in effect at the snapshot's index. */
  snapshotDropsConfig?: boolean;
  /** Ask every server for its vote and count every grant, members of the configuration or not. */
  countNonVoterVotes?: boolean;
  /** Take a majority of pre-votes as an election win, leading in the term asked about. */
  preVoteElects?: boolean;
  /** Increment currentTerm when starting a pre-vote, as a real election does. */
  preVoteBumpsTerm?: boolean;
  /** Never clear the set of servers heard from, so one reply keeps counting at every later check. */
  checkQuorumNeverResets?: boolean;
  /** Size the lease as if clocks never drift: the full electionTimeoutMinMs. */
  leaseIgnoresDrift?: boolean;
  /** Start the lease when a majority's replies arrive, not when the round they answer was sent. */
  leaseFromReply?: boolean;
  /** On restart, grant votes at once instead of first waiting out a minimum election timeout. */
  noContactOnStart?: boolean;
  /** Keep serving reads on the lease after telling another server to campaign. */
  transferKeepsLease?: boolean;
  /** Let a read join the round already in flight, though that round was sent before it arrived. */
  readJoinsSentRound?: boolean;
  /** With batching, count the leader's own entries toward a majority before they are synced. */
  batchCountsUnsynced?: boolean;
  /** Let the lease count again once a transfer is given up, though the TimeoutNow may still arrive. */
  leaseAfterAbortedTransfer?: boolean;
  /** Send TimeoutNow at once, without first bringing the target's log up to date. */
  transferBeforeCaughtUp?: boolean;
  /** Leave the transfer flag off the election TimeoutNow starts, so voters in contact refuse it. */
  transferWithoutFlag?: boolean;
  /** addServer places the configuration change at once, with the new server's log still empty. */
  promoteBeforeCaughtUp?: boolean;
  /** Count a server being caught up toward commitment, as if it were already a voter. */
  countLearnerAcks?: boolean;
  /** Follower reads: serve when the leader's read index arrives, without first applying up to it. */
  followerSkipsApplyWait?: boolean;
  /** Follower reads: take the follower's own commitIndex as the read index, without asking the leader. */
  followerOwnCommit?: boolean;
  /** Follower reads: number requests from 1 after every restart, with no nonce to tell them apart. */
  readIdsRestart?: boolean;
}

export interface RaftConfig {
  electionTimeoutMinMs: number;
  electionTimeoutMaxMs: number;
  /** Must be less than electionTimeoutMinMs; slow links need more room than that. */
  heartbeatIntervalMs: number;
  /** Most entries carried by one AppendEntries. */
  maxEntriesPerMessage: number;
  /** Compact once this many applied entries sit in the log past the snapshot. 0: never. */
  snapshotThreshold: number;
  /**
   * Append an empty entry on winning an election (section 8), so a new leader commits an entry of
   * its own term at once. ReadIndex needs one; without it a leader serves no reads until a client
   * write arrives. Default true. Tests that pin log indices turn it off.
   */
  noopOnElection?: boolean;
  /**
   * Voting servers before any configuration entry: the bootstrap configuration, the same on every
   * server. Default: the whole cluster. Servers outside it are spares that a change can add.
   */
  initialVoters?: readonly NodeId[];
  /**
   * PreVote (dissertation 9.6): before raising its term, a server asks whether a majority would
   * vote for it, and campaigns only if so. A server that cannot win leaves terms alone. Default true.
   */
  preVote?: boolean;
  /**
   * CheckQuorum (dissertation 6.2): a leader steps down when a majority has not replied within an
   * election timeout (electionTimeoutMinMs), rather than leading a minority indefinitely. Default true.
   */
  checkQuorum?: boolean;
  /**
   * Lease reads (dissertation 6.4.1): a leader that a majority has answered recently serves reads
   * with no round trip. A server with this on waits out a minimum election timeout after restarting
   * before it grants a vote, since a lease counts on that, and says in each answer how long it will
   * grant none. Servers may differ in this, in electionTimeoutMinMs and in maxClockDrift: a leader
   * counts only on what each has said. But one restarted with this newly off, or with a shorter
   * timeout, forgets what it last said: keep it down for its old timeout first. Default false.
   */
  leaseReads?: boolean;
  /**
   * Follower reads (dissertation 6.4): a follower that knows the leader takes reads, asks the leader
   * for a read index, and serves once it has applied that far. Default false: only leaders do.
   */
  followerReads?: boolean;
  /** Most this server's clock rate may differ from real time, as a fraction from 0 (0.01: 1%). Sizes leases. */
  maxClockDrift?: number;
  /**
   * Pipelining (dissertation 10.2.2): a leader advances a follower's nextIndex as soon as it sends
   * entries, not when the follower acknowledges them, so each entry goes out once rather than again
   * with every send until a reply moves nextIndex. It rewinds to matchIndex + 1 when a heartbeat
   * interval passes with no progress, and on a rejection. A follower holds a request that arrives
   * ahead of its log until the log reaches it, once it has matched a request of that leader's;
   * before that it refuses. Default true; false keeps nextIndex until a reply.
   */
  pipeline?: boolean;
  /**
   * Shared read rounds (dissertation 6.4: "it can use a single round of heartbeats for any number of
   * read-only queries that it has accumulated"). A read that arrives while a round is unanswered
   * waits for the next one, which goes out when that round is answered or at the next heartbeat,
   * so at most one round is in flight. Default true; false sends a round for every read.
   */
  shareReadRounds?: boolean;
  /**
   * Batching (dissertation 10.2.2): the node holds everything it would send until the host calls
   * endBatch(), which sends one AppendEntries per peer with every entry the batch appended, then
   * syncs the disk once, then releases what it held. The host decides what a batch is: a
   * simulator under load ends one when the server's inbox empties. The leader counts its own
   * entries toward a majority only once they are synced. Default false: every handler syncs and
   * sends as it goes, and endBatch() does nothing.
   */
  batch?: boolean;
  /**
   * Before applying each entry, ask the host (Host.applyPause) whether to stop there for now. The
   * host then calls applyMore() until applyPending() is 0, and may handle other inputs in
   * between, so that many entries that are slow to apply do not keep a server from its heartbeats
   * (DECISIONS.md, "Entries applied a slice at a time"). Default false: an entry is applied as soon
   * as the node knows it is committed.
   */
  applyPauses?: boolean;
  /**
   * Figure 13: the most characters of snapshot text (snapshotText) one InstallSnapshot carries.
   * A leader sends the next piece when a follower answers the last, and the current piece again at
   * each heartbeat. Default 1 MiB.
   */
  snapshotChunkSize?: number;
  /**
   * Most entries kept in memory from the log that a snapshot of this server's cuts, for a server that
   * lacks only those: it is sent them, not the whole snapshot (DECISIONS.md, "Snapshots that do not
   * stop writes"). Read at each cut, so a host may change it. They are not stored: after a restart, or
   * a snapshot from a leader, there are none. Default 0.
   */
  trailingEntries?: number;
  /** Uniform in [0, 1). Seeded in the simulator. */
  random: () => number;
  plantedBugs?: PlantedBugs;
}

/** RaftConfig.snapshotChunkSize when unset. */
export const DEFAULT_SNAPSHOT_CHUNK = 1 << 20;

/**
 * Progress checks in a row, an election timeout apart, that a server being caught up may go without
 * progress before it is given up on. Progress is an answer that takes something, or more of what it
 * needs next that comes, where the host can tell. The first check only records where the server
 * stands, so it is given up on about 1.65 s in at the default 150 ms: enough for a new server's
 * first two syncs at up to about 0.8 s each.
 */
export const CATCH_UP_PATIENCE = 10;

/**
 * And how many checks without progress are not counted as it says that its disk is at work
 * (Host.working), until its log grows: 30 s at the default 150 ms.
 */
export const CATCH_UP_WORK = 200;

export const defaultTimings = {
  electionTimeoutMinMs: 150,
  electionTimeoutMaxMs: 300,
  heartbeatIntervalMs: 50,
  maxEntriesPerMessage: 64,
  snapshotThreshold: 32,
} as const;

/**
 * Refuse a configuration that cannot work or is not safe, saying which setting (DECISIONS.md,
 * "Settings that cannot work"). Settings that must agree between servers are not compared: one
 * server sees only its own. Throws a RangeError.
 */
export function checkConfig(config: RaftConfig, cluster: readonly NodeId[]): void {
  const shown = (v: unknown): string => (Array.isArray(v) ? `[${v.map(shown)}]` : typeof v === 'string' ? JSON.stringify(v) : String(v));
  const need = (ok: boolean, name: string, rule: string, value: unknown): void => {
    if (!ok) throw new RangeError(`${name} must be ${rule}, not ${shown(value)}`);
  };
  const positive = (v: unknown): boolean => typeof v === 'number' && v > 0 && v <= Number.MAX_SAFE_INTEGER;
  const { electionTimeoutMinMs: min, electionTimeoutMaxMs: max, heartbeatIntervalMs: beat } = config;
  need(positive(min), 'electionTimeoutMinMs', 'positive and finite', min);
  need(positive(max) && max >= min, 'electionTimeoutMaxMs', `finite and at least electionTimeoutMinMs, ${min}`, max);
  // Any slower, and followers stand for election, and CheckQuorum deposes the leader, between beats.
  // A server with no others sends none.
  need(positive(beat) && (beat < min || cluster.length === 1), 'heartbeatIntervalMs', `positive and less than electionTimeoutMinMs, ${min}`, beat);
  // 0 would send no entries, so nothing would ever commit.
  const most = config.maxEntriesPerMessage;
  need(positive(most) && Number.isInteger(most), 'maxEntriesPerMessage', 'a positive integer', most);
  const threshold = config.snapshotThreshold;
  need(typeof threshold === 'number' && !Number.isNaN(threshold), 'snapshotThreshold', 'a number (0: no snapshots)', threshold);
  // Below 0 a lease would outlast the promises it counts on, and two leaders could serve reads.
  const drift = config.maxClockDrift ?? 0;
  need(typeof drift === 'number' && drift >= 0 && drift < 1, 'maxClockDrift', 'a fraction from 0 up to, not including, 1', drift);
  const chunk = config.snapshotChunkSize ?? DEFAULT_SNAPSHOT_CHUNK;
  need(positive(chunk) && Number.isInteger(chunk), 'snapshotChunkSize', 'a positive integer', chunk);
  const trailing = config.trailingEntries ?? 0;
  need((positive(trailing) || trailing === 0) && Number.isInteger(trailing), 'trailingEntries', 'a whole number, 0 or more', trailing);
  // A repeated voter votes once, but what it acknowledges would count once per copy, so too few
  // servers could commit an entry, and a later leader could lack it. With none, no server leads.
  const voters = config.initialVoters ?? cluster;
  need(voters.length > 0 && new Set(voters).size === voters.length, 'initialVoters', 'distinct servers, at least one', voters);
}

/** RaftNode.stats: counts for metrics. */
export interface NodeStats {
  /** ReadIndex requests this node answered for followers. */
  readIndexesGiven: number;
  /** Reads served on a lease, with no round trip. */
  leaseHits: number;
  /** TimeoutNow messages sent, and elections won after receiving one. */
  timeoutNowsSent: number;
  transferWins: number;
  /** Catch-ups that ended in a placed configuration change, and catch-ups given up. */
  catchUpPromotions: number;
  catchUpAborts: number;
  /**
   * Catch-ups ended by the leader leaving office: a later leader does not carry them on, and the
   * caller learns of it only from the configuration not changing.
   */
  catchUpDrops: number;
}

/**
 * One Raft server as a pure state machine: no I/O, no clock, no randomness of its own.
 * Rule references are to figure 2 of the Raft paper. Log indices are 1-based, as in the paper.
 * Entries up to snapshot.lastIncludedIndex are compacted away (section 7); log[i - snapshotIndex
 * - 1] holds index i.
 *
 * The library API:
 * - Construct with the state read back from storage (folded with applyRecord), then start(). The
 *   constructor throws on a configuration that cannot work (checkConfig).
 * - Inputs: onMessage(), onTimer(), and the client and operator calls propose(), read(),
 *   changeConfig(), addServer(), transferLeadership().
 * - Outputs: calls on the Host. With config.batch, also endBatch() after each batch of inputs.
 * - Status: view(), progress(), committedInTerm(), stats.
 *
 * Inspection, for checkers and tools rather than applications: logEntries(), snapshotInfo(),
 * holdsLease(), drainLogChanges(). config.plantedBugs exists only to test the checkers; a
 * production host never sets it.
 */
export class RaftNode {
  readonly id: NodeId;
  /** Every server that exists, voting or not. */
  private cluster: readonly NodeId[];
  private readonly initialVoters: readonly NodeId[];
  private readonly host: Host;
  private readonly config: RaftConfig;
  private readonly bugs: PlantedBugs;

  // Persistent state on all servers.
  private currentTerm = 0;
  private votedFor: NodeId | null = null;
  private log: LogEntry[] = [];
  private snapshot: Snapshot | null = null;

  // Volatile state on all servers.
  /** The last entries that this server's own latest snapshot cut from the log (trailingEntries); the last is the snapshot's. */
  private kept: readonly LogEntry[] = [];
  /** The term of the entry before them, at keptBase. */
  private keptTerm = 0;
  /** snapshotText of `snapshot`, made when it is first sent. */
  private snapshotTextCache: { snapshot: Snapshot; text: string } | null = null;
  /**
   * Figure 13, receiver: the snapshot arriving in pieces, from the leader of `term`, and its text so
   * far. Kept in memory only: after a restart the leader starts it again from 0.
   */
  private incoming: { term: number; index: number; lastTerm: number; text: string } | null = null;
  private commitIndex = 0;
  private lastApplied = 0;
  private role: Role = 'follower';
  private leaderId: NodeId | null = null;
  private votes = new Set<NodeId>();
  /** The latest configuration in the log (or snapshot), and the index of the entry that set it. */
  private voters: NodeId[] = [];
  private configIndex = 0;
  /** Heard from a leader within the minimum election timeout (dissertation 4.2.3). */
  private leaderContact = false;
  /** Pre-vote grants so far, and the term asked about; null when not asking. */
  private preVotes: Set<NodeId> | null = null;
  private preVoteTerm = 0;

  // Volatile state on leaders, reinitialized after election.
  private nextIndex = new Map<NodeId, number>();
  private matchIndex = new Map<NodeId, number>();
  /** Each server's matchIndex at the previous heartbeat, to tell when it has stalled. */
  private matchAtHeartbeat = new Map<NodeId, number>();
  /** Heartbeats since this server was elected. */
  private heartbeats = 0;
  /**
   * Pipelining: the prevLogIndex of the resend a server's last refusal brought about. Refusals of
   * later sends were on the way already, or follow from the same gap: answering each with a resend
   * would send the backlog once per request in flight. Cleared when its match moves, and by a rewind.
   */
  private backedTo = new Map<NodeId, number>();
  /**
   * Figure 13: for each server being sent a snapshot, which one, its text, and where its next piece
   * starts. A transfer keeps its snapshot when a newer one is taken, from its first piece on, or a
   * server slower to receive one than the leader is to compact would start over for ever. It is
   * dropped, so that the next takes the newest, when the server starts over or has not been heard
   * from for a while (checkQuorum, which counts the checks in `silent`), nor has more of it come than ever (`arrived`).
   */
  private snapshotSent = new Map<NodeId, { snapshot: Snapshot; text: string; offset: number; silent: number; arrived: number; skip: boolean }>();
  /**
   * Pipelining: AppendEntries that arrived before the entries they follow, keyed by prevLogIndex,
   * held until the log reaches them (dissertation 10.2.2). Only from the leader of `earlyTerm`.
   */
  private early = new Map<number, AppendEntries>();
  private earlyTerm = 0;
  /**
   * The last term whose leader this server has answered with a success. Only that leader's
   * requests are held: until then the gap may be the whole difference between two logs, and a
   * silent follower does not count toward the leader's CheckQuorum.
   */
  private matchedTerm = 0;
  private draining = false;
  /** ReadIndex (dissertation 6.4): the latest leadership-check round sent, and each peer's latest echo. */
  private round = 0;
  private ackedRound = new Map<NodeId, number>();
  /**
   * Reads waiting on this leader. `index` is null until it has committed an entry of its term.
   * `remote`: a follower's ReadIndex request, answered with the index instead of served here.
   */
  private reads: { token: number; index: number | null; round: number; remote?: { to: NodeId; id: string } }[] = [];
  /** Follower reads registered here: the request's id, and the leader's read index once it answers. */
  /**
   * id and seq: the request that first asked for the read's index, and its number. An answer to that
   * request or to any later one of this node's serves the read (handleReadIndexReply). sentAt: this
   * node's clock when it asked.
   */
  private followerReads: { id: string; seq: number; token: number; index: number | null; sentAt: number }[] = [];
  /** This node's clock when it last asked again for follower reads (askAgain). */
  private askedAgainAt = -Infinity;
  /** Follower reads: request ids are `${readNonce}.${readSeq}`. The nonce is drawn at construction. */
  private readNonce = '';
  private readSeq = 0;
  /**
   * Lease reads: local clock time each recent round was sent; when the promise in each peer's answer
   * to its latest round runs out, also on this clock; and the round current when the configuration
   * last changed, rounds up to which no longer count.
   */
  private roundSentAt = new Map<number, number>();
  private promisedUntil = new Map<NodeId, number>();
  private leaseFloorRound = 0;
  /**
   * Leadership transfer (dissertation 3.10): the server being handed leadership, or null; whether
   * TimeoutNow has gone out in this attempt; and whether it has gone out at all in this term. Once
   * it has, a voter may grant the target a vote despite having heard from this leader, which is
   * what the lease counts on, so the lease is over for the rest of the term (see transferLeadership).
   */
  private transferTarget: NodeId | null = null;
  private timeoutNowSent = false;
  private leaseRevoked = false;
  /** This node's current candidacy was started by TimeoutNow. */
  private campaignByTransfer = false;
  /**
   * Catching up a new server before it votes (dissertation 4.2.1): the server; the round; the index
   * the round ends at (the leader's last index when it began) and the local time it began; and the
   * server's matchIndex at the last progress check, whether it has taken snapshot pieces since, how
   * much of what it needs next had come to it by then at most (Host.arrived), and how many checks in a row
   * have found no progress; and in how many it only said that it was at work, since its log last grew.
   */
  private catchUp: {
    id: NodeId; round: number; end: number; startedAt: number; checked: number; pieces: boolean; arrived: number; stalls: number;
    worked: number;
  } | null = null;

  /** Counts since this node object was made. Metrics only: nothing in the protocol reads them. */
  readonly stats: NodeStats = {
    readIndexesGiven: 0,
    leaseHits: 0,
    timeoutNowsSent: 0,
    transferWins: 0,
    catchUpPromotions: 0,
    catchUpAborts: 0,
    catchUpDrops: 0,
  };

  /** Leading, with a lease that has not run out on this node's clock. For checkers. */
  holdsLease(): boolean {
    return this.config.leaseReads === true && this.role === 'leader' && this.leaseValid();
  }

  /** The lease has not run out, and no TimeoutNow has gone out in this term. */
  private leaseValid(): boolean {
    if (this.leaseRevoked && !this.bugs.transferKeepsLease) return false;
    return this.host.now() < this.leaseExpiry();
  }
  /** CheckQuorum: voters that replied in this term since the last check. */
  private recentActive = new Set<NodeId>();

  /** Lowest log index changed since the last drainLogChanges(); for checkers only. */
  private logDirtyFrom = 1;
  /** State written to the host but not yet synced. */
  private unsynced = false;
  /**
   * What storage holds once every record so far lands: the term, vote and snapshot last written,
   * and the lowest log index changed since the last record. persist() writes only the difference.
   */
  private writtenTerm = 0;
  private writtenVote: NodeId | null = null;
  private writtenSnapshot: Snapshot | null = null;
  private persistFrom = Infinity;
  /** Batching: what this batch would send, the peers owed an AppendEntries, and the lowest log index written since the last sync. */
  private outbox: { to: NodeId; msg: Message }[] = [];
  private readonly appendOwed = new Set<NodeId>();
  private unsyncedFrom = Infinity;
  private endingBatch = false;
  /** termRunStart's answer, and the term it was for; null when the log has changed under it. */
  private termRun: { term: number; start: number } | null = null;

  constructor(
    id: NodeId,
    cluster: readonly NodeId[],
    host: Host,
    config: RaftConfig,
    persisted?: PersistentState | null,
  ) {
    checkConfig(config, cluster);
    this.id = id;
    this.cluster = cluster.slice();
    this.initialVoters = (config.initialVoters ?? cluster).slice();
    // Checked only where it is the configuration in use and this server may lead by it: later, or on
    // a server added since, it may name servers that have been removed and are no longer known.
    const unknown = this.initialVoters.filter((v) => !cluster.includes(v));
    if (!persisted && this.initialVoters.includes(id) && unknown.length > 0) {
      throw new RangeError(`initialVoters names servers outside the cluster: ${unknown}`);
    }
    this.host = host;
    this.config = config;
    this.bugs = config.plantedBugs ?? {};
    if (persisted) {
      this.currentTerm = persisted.currentTerm;
      this.votedFor = persisted.votedFor;
      this.log = persisted.log.slice();
      this.snapshot = persisted.snapshot;
      this.writtenTerm = persisted.currentTerm;
      this.writtenVote = persisted.votedFor;
      this.writtenSnapshot = persisted.snapshot;
    }
    // Everything in the snapshot was committed and applied before it was taken.
    this.commitIndex = this.snapIndex;
    this.lastApplied = this.snapIndex;
    this.refreshConfig();
    // Drawn only with follower reads on, so every other run draws the same random numbers as before.
    if (config.followerReads && !this.bugs.readIdsRestart) this.readNonce = Math.floor(config.random() * 2 ** 32).toString(36);
  }

  start(): void {
    if (this.snapshot) this.host.restore(this.snapshot);
    this.resetElectionTimer();
    // A server that crashes forgets when it last heard from a leader. With leases, it must assume
    // that was just now: a leader may hold a lease counting on its refusal to vote.
    if (this.config.leaseReads && !this.bugs.noContactOnStart) {
      this.leaderContact = true;
      this.host.setTimer('contact', this.config.electionTimeoutMinMs);
    }
  }

  view(): NodeView {
    return {
      id: this.id,
      role: this.role,
      term: this.currentTerm,
      votedFor: this.votedFor,
      leaderId: this.leaderId,
      lastLogIndex: this.lastLogIndex(),
      snapshotIndex: this.snapIndex,
      voters: this.voters,
      configIndex: this.configIndex,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      preVoting: this.preVotes !== null,
      transferTarget: this.transferTarget,
      catchUp: this.catchUp ? { id: this.catchUp.id, round: this.catchUp.round } : null,
    };
  }

  /** A leader's: the last entry it knows each server it sends to, itself not, to hold. Empty on any other. */
  progress(): Map<NodeId, number> {
    return new Map(this.role === 'leader' ? this.replicaTargets().map((p) => [p, this.matchIndex.get(p) ?? 0]) : []);
  }

  /** Whether an entry of the current term is committed here. Until one is, a commit index may be far behind what the cluster committed. */
  committedInTerm(): boolean {
    return this.termAt(this.commitIndex) === this.currentTerm;
  }

  /** The log after the snapshot, read-only. For invariant checkers and visualizers. */
  logEntries(): readonly LogEntry[] {
    return this.log;
  }

  /** The current snapshot, read-only, or null. For invariant checkers and visualizers. */
  snapshotInfo(): Snapshot | null {
    return this.snapshot;
  }

  /**
   * Lowest index that may differ from what the caller saw at the last drain, or null.
   * Lets a checker keep an incremental mirror of the log instead of rescanning it.
   */
  drainLogChanges(): number | null {
    const from = this.logDirtyFrom;
    this.logDirtyFrom = Infinity;
    return from === Infinity ? null : from;
  }

  /**
   * Client request. Returns where the command was placed, or null if this node is not the
   * leader. Placement is not commitment: the entry may still be overwritten by a later leader.
   */
  propose(command: unknown): { index: number; term: number } | null {
    // A leader handing over takes no new writes (dissertation 3.10): its log has to stop growing
    // for the target to catch up, and the entries would likely be lost with the handover anyway.
    if (this.role !== 'leader' || this.transferTarget !== null) return null;
    this.log.push({ term: this.currentTerm, command });
    const index = this.lastLogIndex();
    this.markDirty(index);
    this.persist();
    // The leader counts itself toward a majority, so its copy must be durable first.
    this.flush();
    this.advanceCommitIndex(); // a single-node cluster commits immediately
    for (const p of this.replicaTargets()) this.sendAppendEntries(p);
    return { index, term: this.currentTerm };
  }

  /**
   * Linearizable read without a log entry (dissertation section 6.4, ReadIndex). Returns false if
   * this node is not leader. Otherwise the read waits until (1) this leader has committed an entry
   * of its own term, and its commitIndex then becomes the read's index; (2) a majority has answered
   * a heartbeat round sent after the read arrived, so no newer leader can have committed anything
   * yet; (3) the state machine has applied the read's index. Then host.readReady(token) fires.
   *
   * With followerReads, a follower that knows the leader takes the read too: it asks the leader,
   * which does (1) and (2) and answers with the index; the follower does (3) on its own state
   * machine. Returns false on a candidate, or a follower that knows no leader.
   */
  read(token: number): boolean {
    if (this.role === 'leader') {
      this.leaderRead(token);
      return true;
    }
    if (!this.config.followerReads || this.role !== 'follower' || this.leaderId === null) return false;
    if (this.bugs.followerOwnCommit) {
      this.followerReads.push({ id: '', seq: 0, token, index: this.commitIndex, sentAt: 0 });
      this.serveReads();
      return true;
    }
    const id = `${this.readNonce}.${++this.readSeq}`;
    this.followerReads.push({ id, seq: this.readSeq, token, index: null, sentAt: this.host.now() });
    const req: ReadIndex = { type: 'ReadIndex', term: this.currentTerm, id };
    this.send(this.leaderId, req);
    return true;
  }

  /**
   * Ask the leader again, in one request under a new id, when some read has waited
   * electionTimeoutMinMs for its index: the request or its answer was lost, and nothing else would
   * release the read until the term changes. Its answer serves every read waiting, as any answer to
   * a later request does (handleReadIndexReply). At most one such request per electionTimeoutMinMs,
   * so a leader that is only slow gets one more message from each follower, not one per waiting
   * read. Checked on each AppendEntries and InstallSnapshot from the leader, reading the clock only
   * while a read waits for its index (DECISIONS.md, "Follower reads asked again").
   */
  private askAgain(): void {
    if (!this.followerReads.some((f) => f.index === null)) return;
    const now = this.host.now();
    const min = this.config.electionTimeoutMinMs;
    if (now - this.askedAgainAt < min) return;
    if (!this.followerReads.some((f) => f.index === null && now - f.sentAt >= min)) return;
    this.askedAgainAt = now;
    const id = `${this.readNonce}.${++this.readSeq}`;
    const req: ReadIndex = { type: 'ReadIndex', term: this.currentTerm, id };
    this.send(this.leaderId as NodeId, req);
  }

  /**
   * Forget the read registered under `token`: its caller gave up. A follower stops asking the leader
   * for its index; a leader stops waiting to serve it. Without this a follower would keep asking
   * for every read its clients abandoned, which under load swamps the leader (DECISIONS.md,
   * "Follower reads asked again").
   */
  cancelRead(token: number): void {
    this.followerReads = this.followerReads.filter((f) => f.token !== token);
    this.reads = this.reads.filter((r) => r.remote !== undefined || r.token !== token);
  }

  /** Register a read on this leader: its own client's (token), or a follower's request (remote). */
  private leaderRead(token: number, remote?: { to: NodeId; id: string }): void {
    const rm = remote ? { remote } : {};
    // Lease (6.4.1): no newer leader can exist yet, so commitIndex covers every committed entry.
    if (this.config.leaseReads && this.termCommitted() && this.leaseValid()) {
      this.stats.leaseHits++;
      this.reads.push({ token, index: this.commitIndex, round: 0, ...rm });
      this.serveReads();
      return;
    }
    const index = this.termCommitted() ? this.commitIndex : null;
    // A round is unanswered: the read needs one sent after it arrived, so it waits for the next.
    if (this.config.shareReadRounds !== false && this.confirmedRound() < this.round) {
      const round = this.bugs.readJoinsSentRound ? this.round : this.round + 1;
      this.reads.push({ token, index, round, ...rm });
      return this.serveReads();
    }
    this.startRound();
    this.reads.push({ token, index, round: this.round, ...rm });
    for (const p of this.peers()) this.sendAppendEntries(p);
    this.serveReads();
  }

  /** Some read waits for a round not yet sent. */
  private readsAwaitRound(): boolean {
    return this.reads.some((r) => r.round > this.round);
  }

  /** A follower asks for a read index. Not leader of its term: say so, and it drops the read. */
  private handleReadIndex(from: NodeId, m: ReadIndex): void {
    // A server this leader does not replicate to (removed, or not yet added) would wait for the
    // index forever: nothing brings its log there. Refused, its caller goes elsewhere.
    if (m.term < this.currentTerm || this.role !== 'leader' || !this.replicaTargets().includes(from)) {
      const no: ReadIndexReply = { type: 'ReadIndexReply', term: this.currentTerm, id: m.id, index: null };
      return this.send(from, no);
    }
    this.leaderRead(0, { to: from, id: m.id });
  }

  /** The leader's answer: the read waits for this node to apply that far (step 4), or is dropped. */
  private handleReadIndexReply(m: ReadIndexReply): void {
    if (m.term !== this.currentTerm) return;
    // The answer to request n serves, or refuses, every read first asked for in requests up to n: the
    // leader took its index after request n arrived, so after each of them began. So a read whose
    // own request was lost is served by the answer to a later one (askAgain), however late it comes.
    const dot = m.id.lastIndexOf('.');
    if (dot < 0 || m.id.slice(0, dot) !== this.readNonce) return;
    const n = Number(m.id.slice(dot + 1));
    const rs = this.followerReads.filter((f) => f.index === null && f.seq <= n);
    if (rs.length === 0) return;
    if (m.index === null) {
      this.followerReads = this.followerReads.filter((f) => !rs.includes(f));
      for (const r of rs) this.host.readRefused(r.token);
      return;
    }
    for (const r of rs) r.index = m.index;
    this.serveReads();
  }

  /**
   * Single-server membership change (dissertation 4.1). Returns where the configuration entry was
   * placed, or null if refused: not leader; no entry of this term committed yet (otherwise a change
   * from a deposed leader of an earlier term can overlap this one, the bug in Ongaro's 2015 errata);
   * an earlier change not yet committed; or anything but exactly one server added or removed.
   */
  changeConfig(voters: readonly NodeId[]): { index: number; term: number } | null {
    if (this.role !== 'leader' || this.transferTarget !== null) return null;
    if (!this.bugs.changeBeforeTermCommit && this.termAt(this.commitIndex) !== this.currentTerm) return null;
    if (this.configIndex > this.commitIndex) return null;
    const next = [...new Set(voters)].sort((a, b) => a - b);
    if (next.length === 0 || next.some((v) => !this.cluster.includes(v))) return null;
    const changed = next.filter((v) => !this.voters.includes(v)).length + this.voters.filter((v) => !next.includes(v)).length;
    if (changed === 0 || (changed > 1 && !this.bugs.multiServerChange)) return null;
    this.log.push({ term: this.currentTerm, command: { config: next } });
    const index = this.lastLogIndex();
    this.markDirty(index);
    this.refreshConfig();
    this.persist();
    this.flush();
    this.advanceCommitIndex();
    for (const p of this.peers()) this.sendAppendEntries(p);
    return { index, term: this.currentTerm };
  }

  /** Every server that a change may name from now on. Which of them vote is the log's to say. */
  setCluster(cluster: readonly NodeId[]): void {
    this.cluster = cluster.slice();
  }

  onTimer(kind: TimerKind): void {
    if (this.bugs.lazySync) this.flush(true);
    if (kind === 'contact') {
      this.leaderContact = false;
      return;
    }
    if (kind === 'quorum') return this.checkQuorum();
    if (kind === 'transfer') return this.abortTransfer();
    if (kind === 'catchUp') return this.checkCatchUp();
    if (kind === 'election') {
      // Followers and candidates: on election timeout, start a new election (after a pre-vote, if
      // on). A server outside its own latest configuration never does: it has been removed, or
      // not yet added.
      if (this.role !== 'leader') {
        this.loseLeader();
        if (!this.isVoter(this.id)) this.resetElectionTimer();
        else if (this.config.preVote !== false) this.startPreVote();
        else this.startElection();
      }
      return;
    }
    if (this.role === 'leader') {
      // With leases, every heartbeat is a round, so the lease is renewed continuously.
      if (this.config.leaseReads || this.readsAwaitRound()) this.startRound();
      // Rewind a peer that made no progress over a whole interval, pipelining or not: a follower
      // may hold a request past its log without answering, and a leader that does not pipeline
      // would otherwise resend the same request to it forever (DECISIONS.md, "Mixed pipelining").
      // Since a follower holds one only from a leader it has matched, this is a backstop there.
      this.rewindStalled();
      for (const p of this.replicaTargets()) this.sendAppendEntries(p);
      this.host.setTimer('heartbeat', this.config.heartbeatIntervalMs);
    }
  }

  onMessage(from: NodeId, msg: Message): void {
    // Pre-votes change no state on either side, so they skip the term rules below.
    if (msg.type === 'RequestVote' && msg.preVote) return this.handlePreVote(msg);
    if (msg.type === 'RequestVoteReply' && msg.preVote) return this.handlePreVoteReply(from, msg);
    // Dissertation 4.2.3: while a leader is known to be alive, a vote request with a newer term
    // comes from a server that cannot reach it, typically one removed from the configuration that
    // never learned so. Ignore it, term and all, so such a server cannot depose a working leader.
    // A transfer's election is the exception: the leader asked for it (dissertation 4.2.3).
    if (
      msg.type === 'RequestVote' &&
      !msg.transfer &&
      msg.term > this.currentTerm &&
      (this.leaderContact || this.role === 'leader')
    ) {
      return this.send(msg.candidateId, { type: 'RequestVoteReply', term: this.currentTerm, voteGranted: false });
    }
    // All servers: if an RPC request or response carries a higher term, adopt it and become follower.
    if (msg.term > this.currentTerm) this.adoptTerm(msg.term);

    switch (msg.type) {
      case 'RequestVote':
        return this.handleRequestVote(msg);
      case 'RequestVoteReply':
        return this.handleRequestVoteReply(from, msg);
      case 'AppendEntries':
        return this.handleAppendEntries(msg);
      case 'AppendEntriesReply':
        return this.handleAppendEntriesReply(from, msg);
      case 'InstallSnapshot':
        return this.handleInstallSnapshot(msg);
      case 'InstallSnapshotReply':
        return this.handleInstallSnapshotReply(from, msg);
      case 'TimeoutNow':
        return this.handleTimeoutNow(msg);
      case 'ReadIndex':
        return this.handleReadIndex(from, msg);
      case 'ReadIndexReply':
        return this.handleReadIndexReply(msg);
    }
  }

  // --- Elections -----------------------------------------------------------

  /**
   * No word from the leader for an election timeout: forget it, and give up the follower reads
   * waiting on it. Nothing else would end them while the term stands still, as on a server removed
   * from the configuration: the leader no longer sends it entries, nor answers it, and its
   * pre-votes fail (DECISIONS.md, "Refused reads told").
   */
  private loseLeader(): void {
    this.leaderId = null;
    const gone = this.followerReads;
    if (gone.length === 0) return;
    this.followerReads = [];
    for (const f of gone) this.host.readRefused(f.token);
  }

  /**
   * Dissertation 9.6: ask the voters whether they would vote for this node in the next term,
   * without moving to it. Only a majority of yeses starts a real election.
   */
  private startPreVote(): void {
    if (this.bugs.preVoteBumpsTerm) {
      this.currentTerm += 1;
      this.votedFor = null;
      this.persist();
    }
    this.preVoteTerm = this.bugs.preVoteBumpsTerm ? this.currentTerm : this.currentTerm + 1;
    this.preVotes = new Set([this.id]);
    this.leaderId = null;
    this.resetElectionTimer();
    if (this.countVotes(this.preVotes) >= this.majority()) return this.preVoteWon();
    const req: RequestVote = {
      type: 'RequestVote',
      term: this.preVoteTerm,
      candidateId: this.id,
      lastLogIndex: this.lastLogIndex(),
      lastLogTerm: this.lastLogTerm(),
      preVote: true,
    };
    const targets = this.bugs.countNonVoterVotes ? this.cluster.filter((p) => p !== this.id) : this.peers();
    for (const p of targets) this.send(p, req);
  }

  /**
   * Grant a pre-vote if a real vote in that term could be granted, judged by the term and log
   * alone (any vote of ours belongs to an older term), and if no leader is known to be alive.
   * Nothing changes here: not the term, not votedFor, not the election timer.
   */
  private handlePreVote(m: RequestVote): void {
    const grant =
      m.term > this.currentTerm &&
      !this.leaderContact &&
      this.role !== 'leader' &&
      this.candidateUpToDate(m.lastLogIndex, m.lastLogTerm);
    this.send(m.candidateId, {
      type: 'RequestVoteReply',
      term: grant ? m.term : this.currentTerm,
      voteGranted: grant,
      preVote: true,
    });
  }

  private handlePreVoteReply(from: NodeId, m: RequestVoteReply): void {
    if (!m.voteGranted) {
      // A refusal carries the refuser's term; a newer one is real, so adopt it as any reply's.
      if (m.term > this.currentTerm) this.adoptTerm(m.term);
      return;
    }
    // A grant carries the term it was asked about: a reply to an earlier pre-vote does not count.
    if (this.preVotes === null || m.term !== this.preVoteTerm) return;
    this.preVotes.add(from);
    if (this.countVotes(this.preVotes) >= this.majority()) this.preVoteWon();
  }

  private preVoteWon(): void {
    this.preVotes = null;
    if (this.bugs.preVoteElects) {
      this.currentTerm = this.preVoteTerm;
      this.votedFor = this.id;
      this.persist();
      return this.becomeLeader();
    }
    this.startElection();
  }

  private startElection(byTransfer = false): void {
    this.campaignByTransfer = byTransfer;
    this.preVotes = null;
    this.followerReads = [];
    this.currentTerm += 1;
    this.role = 'candidate';
    this.votedFor = this.id;
    this.leaderId = null;
    this.persist();
    this.votes = new Set([this.id]);
    this.resetElectionTimer();
    if (this.countVotes(this.votes) >= this.majority()) {
      this.becomeLeader();
      return;
    }
    const req: RequestVote = {
      type: 'RequestVote',
      term: this.currentTerm,
      candidateId: this.id,
      lastLogIndex: this.lastLogIndex(),
      lastLogTerm: this.lastLogTerm(),
      ...(byTransfer && !this.bugs.transferWithoutFlag ? { transfer: true } : {}),
    };
    const targets = this.bugs.countNonVoterVotes ? this.cluster.filter((p) => p !== this.id) : this.peers();
    for (const p of targets) this.send(p, req);
  }

  private handleRequestVote(m: RequestVote): void {
    let grant = false;
    // Leases: this server has promised a leader its vote to no one else for a while. onMessage holds
    // it to that for a newer term, but another message may have brought that term here first
    // (DECISIONS.md, "Leases sized by what each server promised").
    const promised = this.config.leaseReads === true && this.leaderContact && m.transfer !== true;
    if (m.term === this.currentTerm && !promised) {
      const free =
        this.votedFor === null || this.votedFor === m.candidateId || this.bugs.voteTwicePerTerm === true;
      if (free && this.candidateUpToDate(m.lastLogIndex, m.lastLogTerm)) {
        grant = true;
        if (this.votedFor !== m.candidateId) {
          this.votedFor = m.candidateId;
          this.persist();
        }
        this.resetElectionTimer();
      }
    }
    this.send(m.candidateId, {
      type: 'RequestVoteReply',
      term: this.currentTerm,
      voteGranted: grant,
    });
  }

  private handleRequestVoteReply(from: NodeId, m: RequestVoteReply): void {
    if (this.role !== 'candidate') return;
    if (m.term !== this.currentTerm && this.bugs.countStaleVotes !== true) return;
    if (!m.voteGranted) return;
    this.votes.add(from);
    if (this.countVotes(this.votes) >= this.majority()) this.becomeLeader();
  }

  private becomeLeader(): void {
    if (this.campaignByTransfer) this.stats.transferWins++;
    this.campaignByTransfer = false;
    this.transferTarget = null;
    this.timeoutNowSent = false;
    this.leaseRevoked = false;
    this.catchUp = null;
    this.role = 'leader';
    this.leaderId = this.id;
    this.votes.clear();
    this.preVotes = null;
    this.recentActive.clear();
    if (this.config.checkQuorum !== false) this.host.setTimer('quorum', this.config.electionTimeoutMinMs);
    this.round = 0;
    this.roundSentAt.clear();
    this.leaseFloorRound = 0;
    this.reads = [];
    this.nextIndex.clear();
    this.matchIndex.clear();
    this.matchAtHeartbeat.clear();
    this.heartbeats = 0;
    this.backedTo.clear();
    this.snapshotSent.clear();
    this.ackedRound.clear();
    this.promisedUntil.clear();
    this.trackPeers();
    if (this.config.noopOnElection !== false) {
      this.log.push({ term: this.currentTerm, command: null });
      this.markDirty(this.lastLogIndex());
      this.trackPeers();
      this.persist();
      this.flush();
      this.advanceCommitIndex(); // a single-node cluster commits immediately
    }
    for (const p of this.peers()) this.sendAppendEntries(p);
    this.host.setTimer('heartbeat', this.config.heartbeatIntervalMs);
  }

  /** Section 5.4.1: the candidate's log is at least as up to date as ours. */
  private candidateUpToDate(lastIndex: number, lastTerm: number): boolean {
    const myTerm = this.lastLogTerm();
    return lastTerm > myTerm || (lastTerm === myTerm && lastIndex >= this.lastLogIndex());
  }

  // --- Replication -----------------------------------------------------------

  /** AppendEntries from nextIndex, or the snapshot if the entries there are compacted away. */
  private sendAppendEntries(peer: NodeId): void {
    if (this.config.batch && !this.endingBatch) {
      this.appendOwed.add(peer);
      return;
    }
    const next = this.nextIndex.get(peer) ?? this.lastLogIndex() + 1;
    if (next <= this.keptBase) return this.sendSnapshotPiece(peer);
    const prevLogIndex = next - 1;
    const from = prevLogIndex - this.snapIndex;
    const msg: AppendEntries = {
      type: 'AppendEntries',
      term: this.currentTerm,
      leaderId: this.id,
      prevLogIndex,
      prevLogTerm: this.termAt(prevLogIndex),
      entries: this.entriesFrom(from, this.config.maxEntriesPerMessage),
      leaderCommit: this.commitIndex,
      round: this.round,
    };
    // Pipelining: assume these arrive, and send whatever comes next after them.
    if (this.config.pipeline !== false) this.nextIndex.set(peer, next + msg.entries.length);
    this.send(peer, msg);
  }

  /** Up to `most` entries from log[from] on; below 0, `from` counts back into those kept from before the snapshot. */
  private entriesFrom(from: number, most: number): LogEntry[] {
    if (from >= 0) return this.log.slice(from, from + most);
    const at = this.kept.length + from;
    const kept = this.kept.slice(at, at + most);
    return kept.concat(this.log.slice(0, most - kept.length));
  }

  /**
   * Figure 13, leader: the piece of the snapshot this server should get next. One piece is in
   * flight at a time; the reply says where the next starts.
   */
  private sendSnapshotPiece(peer: NodeId, skip = false): void {
    const current = this.snapshot as Snapshot;
    let sent = this.snapshotSent.get(peer);
    if (sent && sent.offset >= sent.text.length) sent = undefined;
    // Kept from its first piece on, though nothing has answered that yet: an answer about a snapshot
    // since replaced moves nothing, so a leader that took one more often than a round trip would
    // send first pieces for ever (DECISIONS.md, "A snapshot kept from its first piece").
    if (!sent) {
      if (this.snapshotTextCache?.snapshot !== current) this.snapshotTextCache = { snapshot: current, text: snapshotText(current.data) };
      sent = { snapshot: current, text: this.snapshotTextCache.text, offset: 0, silent: 0, arrived: 0, skip };
      this.snapshotSent.set(peer, sent);
    }
    sent.skip = skip; // as it is now: one that was offered may have come to be needed, by a server that a version without `skip` runs since, and the other way about
    const { snapshot: snap, text, offset } = sent;
    const size = this.config.snapshotChunkSize ?? DEFAULT_SNAPSHOT_CHUNK;
    const msg: InstallSnapshot = {
      type: 'InstallSnapshot',
      term: this.currentTerm,
      leaderId: this.id,
      lastIncludedIndex: snap.lastIncludedIndex,
      lastIncludedTerm: snap.lastIncludedTerm,
      config: snap.config,
      offset,
      data: text.slice(offset, offset + size),
      done: offset + size >= text.length,
      round: this.round,
      ...(sent.skip ? { skip: true } : {}),
    };
    this.send(peer, msg);
  }

  /**
   * A server whose matchIndex has not moved for a heartbeat interval while entries are outstanding
   * lost some of them, is slow, or holds a request past its log without answering (it pipelines;
   * this leader may not). Send again from just past what it is known to hold.
   */
  private rewindStalled(): void {
    // A server that a new leader has not heard from yet may only be busy, and not lack what was kept: sent the first of that,
    // it says so if it does. Not for longer, as one that holds requests for a gap (holdEarly) says nothing either.
    const busy = this.kept.length > 0 && this.heartbeats * this.config.heartbeatIntervalMs < 2 * this.config.electionTimeoutMaxMs;
    this.heartbeats++;
    for (const p of this.replicaTargets()) {
      const match = this.matchIndex.get(p) ?? 0;
      const next = this.nextIndex.get(p);
      if (next !== undefined && next > match + 1 && this.matchAtHeartbeat.get(p) === match) {
        this.nextIndex.set(p, busy && match === 0 ? Math.min(next, this.keptBase + 1) : match + 1);
        this.backedTo.delete(p);
      }
      this.matchAtHeartbeat.set(p, match);
    }
  }

  /** Steps shared by AppendEntries and InstallSnapshot from a leader of our term or newer. */
  private followLeader(leaderId: NodeId): void {
    // Candidates: if AppendEntries is received from the new leader, convert to follower.
    this.role = 'follower';
    this.votes.clear();
    this.preVotes = null;
    this.campaignByTransfer = false;
    this.leaderId = leaderId;
    this.resetElectionTimer();
    this.leaderContact = true;
    this.host.setTimer('contact', this.config.electionTimeoutMinMs);
    this.askAgain();
  }

  private handleAppendEntries(m: AppendEntries): void {
    // 1. Reply false if term < currentTerm. Round 0: this reply carries our newer term, which the
    //    old leader's later leadership would otherwise take as an answer to its round.
    if (m.term < this.currentTerm) return this.replyAppend({ ...m, round: 0 }, false);
    // Same term from here on. A leader can only see this if election safety is already broken;
    // leave its role alone so the invariant checker sees the violation rather than hiding it.
    if (this.role === 'leader') return;
    this.followLeader(m.leaderId);

    // Entries at or below our snapshot are committed, so they already match the leader's:
    // skip past them and check consistency at the snapshot point instead.
    let prevLogIndex = m.prevLogIndex;
    let prevLogTerm = m.prevLogTerm;
    let entries = m.entries;
    if (prevLogIndex < this.snapIndex) {
      const skip = this.snapIndex - prevLogIndex;
      if (skip >= entries.length) return this.replyAppend(m, true, prevLogIndex + entries.length);
      entries = entries.slice(skip);
      prevLogIndex = this.snapIndex;
      prevLogTerm = this.snapTerm;
    }

    // 2. Reply false if the log has no entry at prevLogIndex whose term matches prevLogTerm.
    if (!this.bugs.skipPrevLogCheck) {
      // Pipelining: a request that arrived ahead of the entries it follows waits for them rather
      // than being refused, since a leader that pipelines has most likely sent them already. No
      // reply: if they never come, the leader sees no progress and sends again. But a new leader
      // starts from the end of its own log, so until one of its requests has matched, a gap means
      // this log is short, and the refusal below tells it how short. Held instead, enough lagging
      // followers kept silent cost each new leader its quorum (DECISIONS.md, "A new leader's
      // first requests").
      if (this.config.pipeline !== false && prevLogIndex > this.lastLogIndex() && this.matchedTerm === m.term) {
        return this.holdEarly(m);
      }
      if (prevLogIndex > this.lastLogIndex() || this.termAt(prevLogIndex) !== prevLogTerm) {
        return this.replyAppend(m, false);
      }
    }

    // 3. If an existing entry conflicts with a new one (same index, different terms), delete it
    //    and all that follow. 4. Append any new entries not already in the log.
    //    Entries that already match are left alone, so a stale or reordered request can never
    //    truncate entries a newer request appended.
    const base = this.bugs.skipPrevLogCheck ? Math.min(prevLogIndex, this.lastLogIndex()) : prevLogIndex;
    let changed = false;
    let newConfig = false;
    for (let k = 0; k < entries.length; k++) {
      const index = base + 1 + k;
      const incoming = entries[k] as LogEntry;
      if (index <= this.lastLogIndex()) {
        if (this.termAt(index) === incoming.term) continue;
        this.log.length = index - this.snapIndex - 1;
      }
      this.markDirty(index);
      newConfig = this.configMoves(index, entries.slice(k));
      for (let j = k; j < entries.length; j++) this.log.push(entries[j] as LogEntry);
      this.termRun = null;
      changed = true;
      break;
    }
    if (changed) {
      if (newConfig) this.refreshConfig();
      this.persist();
    }

    // 5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry).
    const lastNew = base + entries.length;
    if (m.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.max(this.commitIndex, Math.min(m.leaderCommit, lastNew));
      this.applyCommitted();
    }
    this.replyAppend(m, true, lastNew);
    if (this.config.pipeline !== false) this.drainEarly();
  }

  /** Pipelining: hold an AppendEntries that is ahead of the log, up to a bound. */
  private holdEarly(m: AppendEntries): void {
    if (m.term !== this.earlyTerm) {
      this.early.clear();
      this.earlyTerm = m.term;
    }
    // A heartbeat and the entries sent after it share a prevLogIndex: keep whichever carries more.
    const held = this.early.get(m.prevLogIndex);
    if (held !== undefined) {
      if (m.entries.length > held.entries.length) this.early.set(m.prevLogIndex, m);
    } else if (this.early.size < this.config.maxEntriesPerMessage) this.early.set(m.prevLogIndex, m);
  }

  /** Pipelining: handle every held AppendEntries that the log has now reached, lowest first. */
  private drainEarly(): void {
    if (this.draining) return;
    this.draining = true;
    for (;;) {
      if (this.earlyTerm !== this.currentTerm || this.role !== 'follower') {
        this.early.clear();
        break;
      }
      let first: number | null = null;
      for (const k of this.early.keys()) if (k <= this.lastLogIndex() && (first === null || k < first)) first = k;
      if (first === null) break;
      const m = this.early.get(first) as AppendEntries;
      this.early.delete(first);
      this.handleAppendEntries(m);
    }
    this.draining = false;
  }

  private replyAppend(req: AppendEntries, success: boolean, matchIndex = 0): void {
    if (success) this.matchedTerm = req.term;
    const reply: AppendEntriesReply = {
      type: 'AppendEntriesReply',
      term: this.currentTerm,
      success,
      // On failure, our last index: a hint so the leader can skip straight past a short log.
      matchIndex: success ? matchIndex : this.lastLogIndex(),
      round: req.round,
      prevLogIndex: req.prevLogIndex,
      ...(this.config.leaseReads ? { promise: this.promise() } : {}),
    };
    this.send(req.leaderId, reply);
  }

  /**
   * Figure 13, receiver. A snapshot no newer than our commitIndex tells us nothing: we already
   * hold that prefix, so reply without touching the log (installing it would move commitIndex
   * and the state machine backwards). Otherwise pieces accumulate in order (2-5); one that does not
   * continue what we hold changes nothing, and the reply says how much we hold, which is where the
   * leader resumes. With the last piece: 6. if the log has an entry with the snapshot's last index
   * and term, keep the entries after it; 7. else discard the whole log; 8. reset the state machine
   * from the snapshot. Figure 13 leaves the state machine alone in case 6, but its commit point has
   * moved past lastApplied and the entries in between are gone, so this resets it in both cases.
   *
   * One that is offered (skip) is for a server that holds the entries and is slow to apply them: it is
   * news if it is past lastApplied. Entries known to be committed after it stay so, and are applied next.
   */
  private handleInstallSnapshot(m: InstallSnapshot): void {
    // 1. Reply immediately if term < currentTerm.
    if (m.term < this.currentTerm) return this.replySnapshot({ ...m, round: 0 }, 0, 0);
    if (this.role === 'leader') return;
    this.followLeader(m.leaderId);

    const index = m.lastIncludedIndex;
    if (index <= (m.skip ? this.lastApplied : this.commitIndex) && !this.bugs.installStaleSnapshot) {
      this.incoming = null;
      return this.replySnapshot(m, index, 0);
    }
    // 2-5. The same leader term, index and last term mean the same snapshot, so the same text.
    const inc = this.incoming;
    const same = inc !== null && inc.term === m.term && inc.index === index && inc.lastTerm === m.lastIncludedTerm;
    if (same && m.offset < inc.text.length) return this.replySnapshot(m, 0, inc.text.length); // a repeat
    // A first piece starts again, unless it is a late one of an older snapshot from the same leader.
    const older = inc !== null && inc.term === m.term && index < inc.index;
    if (m.offset === 0 && !older) this.incoming = { term: m.term, index, lastTerm: m.lastIncludedTerm, text: m.data };
    else if (same && m.offset === inc.text.length) inc.text += m.data;
    else return this.replySnapshot(m, 0, same ? inc.text.length : 0); // a gap: ask from what we hold
    const got = this.incoming as NonNullable<typeof this.incoming>;
    if (!m.done) return this.replySnapshot(m, 0, got.text.length);
    this.incoming = null;
    let data: unknown;
    try {
      data = JSON.parse(got.text);
    } catch {
      return this.replySnapshot(m, 0, 0); // not what the leader sent: start again
    }
    const snap: Snapshot = { lastIncludedIndex: index, lastIncludedTerm: m.lastIncludedTerm, config: m.config, data };

    const keep =
      !this.bugs.discardLogOnInstall &&
      index > this.snapIndex &&
      index <= this.lastLogIndex() &&
      this.termAt(index) === snap.lastIncludedTerm;
    // Mark from just past what we had committed: entries after it may be discarded or relabelled.
    this.markDirty(Math.min(this.commitIndex, index) + 1);
    this.log = keep ? this.log.slice(index - this.snapIndex) : [];
    this.termRun = null;
    this.kept = []; // the snapshot need not follow on from them
    this.snapshot = snap;
    this.commitIndex = m.skip ? Math.max(this.commitIndex, index) : index;
    this.lastApplied = index;
    this.refreshConfig();
    this.persist();
    this.host.restore(snap);
    this.replySnapshot(m, index, got.text.length);
    this.serveReads();
  }

  private replySnapshot(req: InstallSnapshot, matchIndex: number, offset: number): void {
    if (matchIndex > 0) this.matchedTerm = req.term;
    const reply: InstallSnapshotReply = {
      type: 'InstallSnapshotReply',
      term: this.currentTerm,
      matchIndex,
      lastIncludedIndex: req.lastIncludedIndex,
      offset,
      round: req.round,
      ...(this.config.leaseReads ? { promise: this.promise() } : {}),
    };
    this.send(req.leaderId, reply);
  }

  private handleInstallSnapshotReply(from: NodeId, m: InstallSnapshotReply): void {
    if (this.role !== 'leader' || m.term !== this.currentTerm) return;
    this.ackRound(from, m.round, m.promise);
    // Send again only on news: a reply that moves nothing (a repeat, or an answer to a heartbeat's
    // copy) would otherwise start another chain of sends, one more with every heartbeat.
    const sent = this.snapshotSent.get(from);
    const named = sent !== undefined && sent.snapshot.lastIncludedIndex === m.lastIncludedIndex;
    const moved = named && m.offset !== sent.offset;
    if (moved) {
      if (m.offset > sent.offset && this.catchUp?.id === from) this.catchUp.pieces = true;
      sent.offset = m.offset;
    }
    const before = this.matchIndex.get(from) ?? 0;
    const match = Math.max(before, m.matchIndex);
    this.matchIndex.set(from, match);
    if (match > before) this.backedTo.delete(from);
    this.nextIndex.set(from, Math.max(this.nextIndex.get(from) ?? 1, match + 1));
    // Installed, or the server has none of it: the newest next. One that is offered may be of entries that the server holds:
    // only the answer to it tells.
    const held = !sent?.skip ? match : named ? m.matchIndex : 0;
    if (sent && (held >= sent.snapshot.lastIncludedIndex || (named && m.offset === 0))) this.snapshotSent.delete(from);
    this.advanceCommitIndex();
    const next = this.nextIndex.get(from) ?? 1;
    if (moved && sent.skip && next > this.keptBase && this.snapshotSent.has(from)) this.sendSnapshotPiece(from, true);
    if (next <= this.lastLogIndex() && (next > this.keptBase || moved || match > before)) this.sendAppendEntries(from);
    this.serveReads();
    this.maybeSendTimeoutNow();
    this.catchUpProgress(from);
  }

  private handleAppendEntriesReply(from: NodeId, m: AppendEntriesReply): void {
    if (this.role !== 'leader' || m.term !== this.currentTerm) return;
    // Success or not, a reply in our term means the follower still accepts us as leader.
    this.ackRound(from, m.round, m.promise);
    const match = this.matchIndex.get(from) ?? 0;
    const next = this.nextIndex.get(from) ?? 1;
    if (m.success) {
      // Replies can arrive duplicated or out of order, so indices only ever move forward.
      const newMatch = Math.max(match, m.matchIndex);
      this.matchIndex.set(from, newMatch);
      if (newMatch > match) this.backedTo.delete(from);
      this.nextIndex.set(from, Math.max(next, newMatch + 1));
      // Caught up past a transfer under way (by entries already in flight): drop it and its text.
      const sent = this.snapshotSent.get(from);
      if (sent && !sent.skip && newMatch >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);
      this.advanceCommitIndex();
      if ((this.nextIndex.get(from) ?? 1) <= this.lastLogIndex()) this.sendAppendEntries(from);
      this.serveReads();
      this.maybeSendTimeoutNow();
      this.catchUpProgress(from);
      return;
    }
    if (this.config.pipeline !== false) {
      // nextIndex has run ahead of the rejected send, so back off from that send instead: one
      // step, or straight to just past the follower's log if that is shorter. A rejection at or
      // below matchIndex is stale: a later send has matched past it since. One past the last
      // resend (backedTo) adds nothing: that resend is the one whose answer counts.
      const prev = m.prevLogIndex ?? next - 1;
      if (prev <= match) return this.serveReads();
      if (prev > (this.backedTo.get(from) ?? Infinity)) return this.serveReads();
      const backed = Math.max(match + 1, Math.min(prev, m.matchIndex + 1));
      if (backed < next) {
        this.nextIndex.set(from, backed);
        this.backedTo.set(from, backed - 1);
        this.sendAppendEntries(from);
      }
      return this.serveReads();
    }
    // Back off: step back one, or straight to just past the follower's log if that is shorter.
    // Never below matchIndex + 1, which is already known to match.
    const backed = Math.max(match + 1, Math.min(next - 1, m.matchIndex + 1));
    this.nextIndex.set(from, Math.max(1, backed));
    this.sendAppendEntries(from);
    this.serveReads();
  }

  // --- Reads (dissertation section 6.4) ---------------------------------------

  /** A reply in this leader's term: the peer accepts this node as leader (and CheckQuorum hears it). */
  private ackRound(from: NodeId, round: number, promise?: number): void {
    this.recentActive.add(from);
    const echoed = this.bugs.readStaleAcks ? this.round : round;
    if (echoed <= (this.ackedRound.get(from) ?? 0)) return;
    this.ackedRound.set(from, echoed);
    if (this.config.leaseReads) this.promisedUntil.set(from, this.promiseEnd(echoed, promise));
  }

  /** Begin a leadership-check round; the heartbeats that follow carry it. */
  private startRound(): void {
    this.round += 1;
    if (!this.config.leaseReads) return;
    const now = this.host.now();
    this.roundSentAt.set(this.round, now);
    // No promise counts for longer than electionTimeoutMinMs, so older rounds are of no more use.
    for (const [r, sentAt] of this.roundSentAt) {
      if (now - sentAt < this.config.electionTimeoutMinMs) break;
      this.roundSentAt.delete(r);
    }
  }

  /** The highest round a majority (counting this node, if a voter) has answered. */
  private confirmedRound(): number {
    const rounds = this.peers().map((p) => this.ackedRound.get(p) ?? 0);
    if (this.isVoter(this.id)) rounds.push(this.round);
    rounds.sort((a, b) => b - a);
    return rounds[this.majority() - 1] ?? 0;
  }

  /** A bound on this server's clock: the fraction its rate may differ from real time. */
  private drift(): number {
    return this.bugs.leaseIgnoresDrift ? 0 : (this.config.maxClockDrift ?? 0);
  }

  /**
   * Real ms for which this server, having just heard from a leader, votes for no one else: the 4.2.3
   * rule holds for electionTimeoutMinMs of its clock, which may run fast, and a restart counts as
   * contact.
   */
  private promise(): number {
    return this.config.electionTimeoutMinMs / (1 + this.drift());
  }

  /**
   * Local time until which a promise made in answer to `round` surely holds. It began after the
   * round was sent, and this clock may run slow. Never counted for longer than this server's own.
   */
  private promiseEnd(round: number, promise: number | undefined): number {
    const start = this.bugs.leaseFromReply ? this.host.now() : this.roundSentAt.get(round);
    if (start === undefined || promise === undefined) return -Infinity;
    return start + Math.min(promise, this.promise()) * (1 - this.drift());
  }

  /**
   * Local time the lease runs out (dissertation 6.4.1): the last moment at which a majority still
   * holds to its promise (this server to its own, from the latest round). Any majority that elects
   * someone else includes one of those servers, so no other leader exists until then.
   */
  private leaseExpiry(): number {
    const ends = this.peers().map((p) =>
      (this.ackedRound.get(p) ?? 0) > this.leaseFloorRound ? (this.promisedUntil.get(p) ?? -Infinity) : -Infinity);
    if (this.isVoter(this.id)) ends.push(this.round > this.leaseFloorRound ? this.promiseEnd(this.round, this.promise()) : -Infinity);
    ends.sort((a, b) => b - a);
    return ends[this.majority() - 1] ?? -Infinity;
  }

  // --- Catching up a new server (dissertation 4.2.1) ------------------------------

  /**
   * Add a server as a voter once it has caught up. Returns false if refused: not leader, a transfer
   * or another catch-up under way, the server already a voter or unknown, or the configuration
   * change would be refused now anyway. Until then the server is a non-voting member: the leader
   * replicates to it, but it counts toward no majority.
   *
   * Replication is split into rounds. Each round ends when the server holds every entry the
   * leader's log had when the round began. A round that took less than an election timeout means
   * the server is close enough, and the change is placed. After 10 rounds without one, or
   * CATCH_UP_PATIENCE election timeouts in a row with no progress at all, no more of what it needs
   * coming either, the leader gives up. Either way the caller learns nothing back: it sees the
   * change placed, or not, in the log.
   */
  addServer(id: NodeId): boolean {
    if (this.role !== 'leader' || this.transferTarget !== null || this.catchUp !== null) return false;
    if (this.isVoter(id) || !this.cluster.includes(id)) return false;
    if (this.termAt(this.commitIndex) !== this.currentTerm || this.configIndex > this.commitIndex) return false;
    if (this.bugs.promoteBeforeCaughtUp) return this.promote(id);
    const now = this.host.now();
    this.catchUp = { id, round: 1, end: this.lastLogIndex(), startedAt: now, checked: -1, pieces: false, arrived: 0, stalls: 0, worked: 0 };
    if (!this.nextIndex.has(id)) {
      this.nextIndex.set(id, this.lastLogIndex() + 1);
      this.matchIndex.set(id, 0);
    }
    this.host.setTimer('catchUp', this.config.electionTimeoutMinMs);
    this.sendAppendEntries(id);
    return true;
  }

  private catchUpProgress(from: NodeId): void {
    const c = this.catchUp;
    if (this.role !== 'leader' || c === null || c.id !== from) return;
    if ((this.matchIndex.get(from) ?? 0) < c.end) return;
    const now = this.host.now();
    if (now - c.startedAt < this.config.electionTimeoutMinMs) {
      this.catchUp = null;
      if (!this.promote(from)) this.stats.catchUpAborts++;
      return;
    }
    if (c.round >= 10) return this.abortCatchUp();
    c.round += 1;
    c.end = this.lastLogIndex();
    c.startedAt = now;
  }

  /**
   * Every election timeout: a server that has taken nothing for CATCH_UP_PATIENCE checks in a row is
   * given up on. One check was too few: a server's answers wait for its disk, and a new one's first
   * progress takes two syncs (its term, then the entries), so syncs over about 150 ms had it given
   * up on before it answered (DECISIONS.md, "A new server's first answers on a slow disk"). More of
   * what it needs next that comes is progress too, where the host can tell: on a slow way one message
   * takes longer than that. Only more than ever came, as what is cut off goes again (DECISIONS.md, "A new server on a slow way is waited for").
   * Nor is one given up on that says that its disk is at work (DECISIONS.md, "A new server at work on its disk is waited for"),
   * for CATCH_UP_WORK checks at most, as one that starts again and again says so for good.
   */
  private checkCatchUp(): void {
    const c = this.catchUp;
    if (this.role !== 'leader' || c === null) return;
    const match = this.matchIndex.get(c.id) ?? 0;
    // A snapshot moves matchIndex only with its last piece, so pieces taken count as progress.
    const moved = match > c.checked || c.pieces;
    const arrived = this.arrived(c.id);
    const working = this.host.working?.(c.id) ?? false; // asked each time, as it is of the time since
    if (match > c.checked) c.worked = 0; // not for pieces alone: one that starts again takes them again
    if (moved || arrived > c.arrived) {
      c.stalls = 0;
      c.arrived = arrived;
    } else if (working && c.worked < CATCH_UP_WORK) {
      c.stalls = 0;
      c.worked++;
    } else if (++c.stalls >= CATCH_UP_PATIENCE) return this.abortCatchUp();
    c.checked = match;
    c.pieces = false;
    this.host.setTimer('catchUp', this.config.electionTimeoutMinMs);
  }

  /** How much has come to a server of what it needs next, where the host can tell (Host.arrived). */
  private arrived(id: NodeId): number {
    const sent = this.snapshotSent.get(id);
    const piece = sent ? { index: sent.snapshot.lastIncludedIndex, offset: sent.offset } : null;
    return this.host.arrived?.(id, this.matchIndex.get(id) ?? 0, piece) ?? 0;
  }

  private dropCatchUp(): void {
    if (this.catchUp === null) return;
    this.catchUp = null;
    this.stats.catchUpDrops++;
  }

  private abortCatchUp(): void {
    this.catchUp = null;
    this.stats.catchUpAborts++;
  }

  private promote(id: NodeId): boolean {
    const placed = this.changeConfig([...this.voters, id]) !== null;
    if (placed) this.stats.catchUpPromotions++;
    return placed;
  }

  // --- Leadership transfer (dissertation 3.10) -----------------------------------

  /**
   * Hand leadership to another voter. Returns false if refused: not leader, a transfer already
   * under way, or the target not another voter of the current configuration. From here until the
   * transfer ends the leader takes no writes or configuration changes; it brings the target's log
   * up to date, then sends TimeoutNow, and the target campaigns at once. If no newer term has
   * reached this leader within an election timeout, it gives up and takes writes again.
   *
   * The lease ends when TimeoutNow is sent, and does not come back in this term even if the transfer
   * is given up: the target's election carries a flag that makes voters grant it despite having
   * heard from this leader, which is the promise the lease counts on, and a TimeoutNow can arrive
   * long after the leader has stopped waiting for it.
   */
  transferLeadership(target: NodeId): boolean {
    if (this.role !== 'leader' || this.transferTarget !== null) return false;
    if (target === this.id || !this.isVoter(target)) return false;
    this.transferTarget = target;
    this.timeoutNowSent = false;
    this.host.setTimer('transfer', this.config.electionTimeoutMaxMs);
    if (this.bugs.transferBeforeCaughtUp) this.sendTimeoutNow();
    else {
      this.maybeSendTimeoutNow();
      if (!this.timeoutNowSent) this.sendAppendEntries(target);
    }
    return true;
  }

  /** Once the target holds every entry in this leader's log, tell it to campaign. */
  private maybeSendTimeoutNow(): void {
    if (this.role !== 'leader' || this.transferTarget === null || this.timeoutNowSent) return;
    if (!this.isVoter(this.transferTarget)) return this.abortTransfer();
    if ((this.matchIndex.get(this.transferTarget) ?? 0) < this.lastLogIndex()) return;
    this.sendTimeoutNow();
  }

  private sendTimeoutNow(): void {
    const target = this.transferTarget as NodeId;
    this.timeoutNowSent = true;
    this.leaseRevoked = true;
    this.stats.timeoutNowsSent++;
    const msg: TimeoutNow = { type: 'TimeoutNow', term: this.currentTerm, leaderId: this.id };
    this.send(target, msg);
  }

  /** The transfer took too long, or its target left the configuration: lead on, taking writes again. */
  private abortTransfer(): void {
    this.transferTarget = null;
    this.timeoutNowSent = false;
    if (this.bugs.leaseAfterAbortedTransfer) this.leaseRevoked = false;
  }

  /**
   * The leader of our term says campaign now. Skip PreVote: the leader is handing over, so a
   * pre-vote would only be refused by the servers it has been talking to.
   */
  private handleTimeoutNow(m: TimeoutNow): void {
    if (m.term !== this.currentTerm || this.role === 'leader' || !this.isVoter(this.id)) return;
    this.startElection(true);
  }

  /**
   * CheckQuorum (dissertation 6.2): every electionTimeoutMinMs, a leader that has not heard from a
   * majority since the last check steps down. A leader cut off with a minority otherwise leads it
   * until the partition heals, accepting writes that cannot commit.
   */
  private checkQuorum(): void {
    if (this.role !== 'leader') return;
    let heard = this.isVoter(this.id) ? 1 : 0;
    for (const p of this.peers()) if (this.recentActive.has(p)) heard++;
    // A first piece to a server not heard from for CATCH_UP_PATIENCE checks in a row: it may be down
    // for long, so the next one is of the newest snapshot. One check was too few: the host may hold
    // the piece for this server's own disk, longer than a check, and a leader that then replaced it
    // ignored the answer (DECISIONS.md, "A snapshot kept from its first piece"). Nor is one replaced
    // while more of it comes, where the host can tell: on a slow way it takes longer than that
    // (DECISIONS.md, "A snapshot on its way is not replaced").
    for (const [p, sent] of this.snapshotSent) {
      const arrived = sent.offset === 0 ? this.arrived(p) : 0;
      sent.silent = this.recentActive.has(p) || arrived > sent.arrived ? 0 : sent.silent + 1;
      sent.arrived = Math.max(arrived, sent.arrived);
      if (sent.offset === 0 && sent.silent >= CATCH_UP_PATIENCE) this.snapshotSent.delete(p);
    }
    if (!this.bugs.checkQuorumNeverResets) this.recentActive.clear();
    if (heard < this.majority()) return this.stepDown();
    this.host.setTimer('quorum', this.config.electionTimeoutMinMs);
  }

  /** This leader has committed an entry of its own term, so commitIndex covers every earlier commit. */
  private termCommitted(): boolean {
    return this.bugs.readBeforeTermCommit === true || this.termAt(this.commitIndex) === this.currentTerm;
  }

  /**
   * Serve every waiting read whose three conditions now hold (see read()). A follower's request is
   * answered once (1) and (2) hold; (3) is the follower's to wait for.
   */
  private serveReads(): void {
    if (this.followerReads.length > 0) {
      const ready = this.followerReads.filter((f) => f.index !== null && (this.lastApplied >= f.index || this.bugs.followerSkipsApplyWait === true));
      if (ready.length > 0) {
        this.followerReads = this.followerReads.filter((f) => !ready.includes(f));
        for (const f of ready) this.host.readReady(f.token);
      }
    }
    if (this.role !== 'leader' || this.reads.length === 0) return;
    if (this.termCommitted()) for (const r of this.reads) if (r.index === null) r.index = this.commitIndex;
    const confirmed = this.confirmedRound();
    const ready = this.reads.filter(
      (r) =>
        r.index !== null &&
        (r.round <= confirmed || this.bugs.readWithoutQuorum === true) &&
        (r.remote !== undefined || this.lastApplied >= r.index),
    );
    // The round in flight is answered and reads wait for the next: send it.
    if (confirmed >= this.round && this.readsAwaitRound()) {
      this.startRound();
      for (const p of this.peers()) this.sendAppendEntries(p);
    }
    if (ready.length === 0) return;
    this.reads = this.reads.filter((r) => !ready.includes(r));
    for (const r of ready) {
      if (!r.remote) {
        this.host.readReady(r.token);
        continue;
      }
      this.stats.readIndexesGiven++;
      const reply: ReadIndexReply = { type: 'ReadIndexReply', term: this.currentTerm, id: r.remote.id, index: r.index };
      this.send(r.remote.to, reply);
    }
  }

  /**
   * Leaders: if there exists N > commitIndex such that a majority of matchIndex[i] >= N and
   * log[N].term == currentTerm, set commitIndex = N. Only current-term entries are committed by
   * counting replicas; earlier entries commit indirectly with them (section 5.4.2).
   */
  private advanceCommitIndex(): void {
    if (this.role !== 'leader') return;
    const last = this.lastLogIndex();
    if (last <= this.commitIndex) return;
    // How many servers hold index n falls as n rises, so the highest n a majority holds is the
    // majority-th highest of what each counts toward: O(servers), where walking down from the
    // last index cost O(entries not yet committed) on every proposal (DECISIONS.md, "Benchmarks").
    // The leader counts itself only while it is a voter: a leader removing itself still
    // replicates the change, but no longer counts toward a majority (dissertation 4.2.2).
    // Batching: and only for entries already on its disk.
    // Kept in descending order as it is built: a handful of voters, so inserting beats sort(),
    // which cost the old walk's single step at one entry in flight.
    const held: number[] = [];
    const add = (v: number) => {
      let i = held.length;
      held.push(v);
      while (i > 0 && (held[i - 1] as number) < v) {
        held[i] = held[i - 1] as number;
        i--;
      }
      held[i] = v;
    };
    if (this.isVoter(this.id)) {
      const synced = !this.config.batch || this.bugs.batchCountsUnsynced === true;
      add(synced ? last : Math.min(last, this.unsyncedFrom - 1));
    }
    for (const p of this.peers()) add(this.matchIndex.get(p) ?? 0);
    if (this.bugs.countLearnerAcks && this.catchUp) add(this.matchIndex.get(this.catchUp.id) ?? 0);
    const k = this.majority();
    if (held.length < k) return;
    const n = Math.min(held[k - 1] as number, last);
    if (n <= this.commitIndex) return;
    // Only an entry of this term commits by counting, and only if every entry above it is of
    // this term too: the walk this replaces stopped at the first entry of another term from the top.
    if (!this.bugs.commitOldTermEntries && n < this.termRunStart()) return;
    this.commitIndex = n;
    this.applyCommitted();
    if (this.role === 'leader' && !this.isVoter(this.id) && this.commitIndex >= this.configIndex) this.stepDown();
  }

  /**
   * The lowest index from which every entry to the end of the log is of the current term (the
   * last index + 1 when the last is not). Kept between calls: a leader's log changes only by its
   * own appends, of its current term, and by compaction, which leaves the indexes above it alone.
   * AppendEntries and InstallSnapshot also clear it, though a leader ignores both and no node leads
   * twice in one term, so that cannot matter today: a safeguard against either changing.
   */
  private termRunStart(): number {
    if (this.termRun === null || this.termRun.term !== this.currentTerm) {
      let i = this.lastLogIndex();
      while (i > this.snapIndex && this.termAt(i) === this.currentTerm) i--;
      this.termRun = { term: this.currentTerm, start: i + 1 };
    }
    return this.termRun.start;
  }

  /** How many entries known to be committed are still to be applied: the host paused (RaftConfig.applyPauses). */
  applyPending(): number {
    return this.commitIndex - this.lastApplied;
  }

  /** Go on applying where the host paused. */
  applyMore(): void {
    this.applyCommitted();
  }

  /**
   * All servers: while commitIndex > lastApplied, apply log[++lastApplied] to the state machine,
   * or until the host pauses. What needs an entry applied goes by lastApplied: reads, snapshots.
   */
  private applyCommitted(): void {
    while (this.lastApplied < this.commitIndex) {
      if (this.config.applyPauses && this.host.applyPause()) break;
      this.lastApplied += 1;
      this.host.apply(this.lastApplied, this.log[this.lastApplied - this.snapIndex - 1] as LogEntry);
    }
    this.maybeCompact();
    this.serveReads();
  }

  /**
   * Section 7: each server snapshots independently, covering only applied (so committed)
   * entries. The snapshot and the shortened log are written together in one persist().
   */
  private maybeCompact(): void {
    const threshold = this.config.snapshotThreshold;
    if (threshold <= 0 || this.lastApplied - this.snapIndex < threshold) return;
    this.compact();
  }

  /**
   * Snapshot now, whatever snapshotThreshold says: the host asks, for a backup. Returns the index
   * the snapshot then reaches, that of the last entry applied; with nothing applied since the last
   * one, that one stays.
   */
  takeSnapshot(): number {
    if (this.lastApplied > this.snapIndex) this.compact();
    return this.snapIndex;
  }

  /**
   * Leader: send `peer` the latest snapshot though it may hold every entry that this covers, or the piece that it lacks if one is
   * under way. The host asks, for a server that applies more slowly than entries come: it need not apply those that the
   * snapshot covers, and can drop them. Nothing resends a piece that is lost until the host asks again. Returns the index of the snapshot sent; 0 if there is nothing
   * to offer, or the server is sent a snapshot anyway, or is being caught up (DECISIONS.md, "A server that is far behind takes a snapshot").
   */
  offerSnapshot(peer: NodeId): number {
    if (this.role !== 'leader' || this.snapshot === null || !this.replicaTargets().includes(peer) || this.catchUp?.id === peer) return 0;
    if ((this.nextIndex.get(peer) ?? 1) <= this.keptBase) return 0;
    this.sendSnapshotPiece(peer, true); // also one begun when the server lacked entries, that came to it since: nothing else would go on with it
    return this.snapshotSent.get(peer)?.snapshot.lastIncludedIndex ?? 0;
  }

  /** Leader: send `peer` no more of a snapshot that it was offered, and keep the text no longer. One that it needs goes on. */
  withdrawOffer(peer: NodeId): void {
    if (this.snapshotSent.get(peer)?.skip) this.snapshotSent.delete(peer);
  }

  private compact(): void {
    const data = this.host.snapshot();
    if (data === undefined) return; // before the log is cut, or searched for its configuration: the next check asks again
    const index = this.lastApplied;
    const term = this.bugs.snapshotWrongTerm ? this.currentTerm : this.termAt(index);
    const config = this.bugs.snapshotDropsConfig ? this.initialVoters.slice() : this.configAt(index);
    const cut = index - this.snapIndex;
    const keep = Math.min(cut, this.config.trailingEntries ?? 0);
    this.keptTerm = this.termAt(index - keep);
    this.kept = this.log.slice(cut - keep, cut);
    this.log = this.log.slice(cut);
    this.snapshot = { lastIncludedIndex: index, lastIncludedTerm: term, config, data };
    this.persist();
  }

  // --- Helpers ---------------------------------------------------------------

  private adoptTerm(term: number): void {
    const wasLeader = this.role === 'leader';
    this.currentTerm = term;
    this.votedFor = null;
    this.role = 'follower';
    this.leaderId = null;
    this.votes.clear();
    this.preVotes = null;
    this.transferTarget = null;
    this.campaignByTransfer = false;
    this.dropCatchUp();
    // Transfers belong to a leader term: a later leader starts its own.
    this.snapshotSent.clear();
    this.snapshotTextCache = null;
    this.incoming = null;
    // Reads waiting on a leadership this node no longer has are dropped; their clients retry. So
    // are follower reads: an answer from the old term's leader would be ignored.
    this.reads = [];
    this.followerReads = [];
    this.persist();
    // A leader ignores election timeouts, so it may have none pending. Arm one now.
    if (wasLeader) this.resetElectionTimer();
  }

  private resetElectionTimer(): void {
    const { electionTimeoutMinMs: lo, electionTimeoutMaxMs: hi } = this.config;
    this.host.setTimer('election', lo + Math.floor(this.config.random() * (hi - lo + 1)));
  }

  /** Write what changed since the last record: term and vote, snapshot, log from the first change. */
  private persist(): void {
    const votedFor = this.bugs.forgetVoteOnRestart ? null : this.votedFor;
    const record: PersistRecord = {};
    if (this.currentTerm !== this.writtenTerm || votedFor !== this.writtenVote) {
      record.termVote = { currentTerm: this.currentTerm, votedFor };
      this.writtenTerm = this.currentTerm;
      this.writtenVote = votedFor;
    }
    if (this.snapshot !== this.writtenSnapshot && this.snapshot !== null) {
      record.snapshot = this.snapshot;
      this.writtenSnapshot = this.snapshot;
    }
    if (this.persistFrom !== Infinity) {
      const from = Math.max(this.persistFrom, this.snapIndex + 1);
      record.log = { from, entries: this.log.slice(from - this.snapIndex - 1) };
      this.persistFrom = Infinity;
    }
    if (!record.termVote && !record.snapshot && !record.log) return;
    this.host.persist(record);
    this.unsynced = true;
  }

  /**
   * Figure 2: persistent state is updated on stable storage before responding to RPCs. Every
   * outgoing message goes through here, so nothing leaves the node ahead of the state it
   * depends on (a vote, a term, appended entries).
   */
  private send(to: NodeId, msg: Message): void {
    if (this.config.batch) {
      this.outbox.push({ to, msg });
      return;
    }
    this.flush();
    this.host.send(to, msg);
  }

  /** Batching: anything held, owed or unsynced, so the host should end the batch. */
  batchPending(): boolean {
    return this.outbox.length > 0 || this.appendOwed.size > 0 || this.unsynced;
  }

  /**
   * Batching: end the batch. Send each owed peer one AppendEntries carrying everything from its
   * nextIndex, sync once, then release every held message. Nothing leaves before the sync, so
   * figure 2's persist-before-responding holds for the whole batch.
   */
  endBatch(): void {
    if (!this.config.batch) return;
    this.endingBatch = true;
    try {
      const owed = [...this.appendOwed];
      this.appendOwed.clear();
      if (this.role === 'leader') for (const p of owed) this.sendAppendEntries(p);
      this.flush();
      // The leader's own entries are durable now, which may complete a majority.
      this.advanceCommitIndex();
      this.flush();
      const out = this.outbox;
      this.outbox = [];
      for (const o of out) this.host.send(o.to, o.msg);
    } finally {
      this.endingBatch = false;
    }
  }

  private flush(timerTick = false): void {
    if (this.config.batch && !this.endingBatch) return;
    if (!this.unsynced) return;
    if (this.bugs.lazySync && !timerTick) return;
    this.host.sync();
    this.unsynced = false;
    this.unsyncedFrom = Infinity;
  }

  private markDirty(index: number): void {
    if (index < this.logDirtyFrom) this.logDirtyFrom = index;
    if (index < this.unsyncedFrom) this.unsyncedFrom = index;
    if (index < this.persistFrom) this.persistFrom = index;
  }

  /** Majority of the current configuration's voters. */
  private majority(): number {
    return Math.floor(this.voters.length / 2) + 1;
  }

  // --- Membership (dissertation chapter 4) ------------------------------------------

  private isVoter(id: NodeId): boolean {
    return this.voters.includes(id);
  }

  /** Servers this node talks to: the other voters of its current configuration. */
  private peers(): NodeId[] {
    return this.voters.filter((p) => p !== this.id);
  }

  /** Servers a leader replicates to: its peers, and a server it is catching up. */
  private replicaTargets(): NodeId[] {
    const c = this.catchUp?.id;
    return c === undefined || this.isVoter(c) ? this.peers() : [...this.peers(), c];
  }

  /** Votes (or pre-votes) from voters of the current configuration (any server's, with countNonVoterVotes). */
  private countVotes(votes: ReadonlySet<NodeId>): number {
    if (this.bugs.countNonVoterVotes) return votes.size;
    let n = 0;
    for (const v of votes) if (this.isVoter(v)) n++;
    return n;
  }

  /** The configuration in effect at an index: the last config entry at or before it. */
  private configAt(index: number): NodeId[] {
    for (let i = index; i > this.snapIndex; i--) {
      const c = this.log[i - this.snapIndex - 1]?.command;
      if (isConfigCommand(c)) return c.config.slice();
    }
    return (this.snapshot?.config ?? this.initialVoters).slice();
  }

  /**
   * Whether refreshConfig() can find anything new once `entries` replace the log from index `from`.
   * It searches the whole log, which for each of many messages, with a long log, held a follower up
   * for longer than an election timeout. Below the snapshot the index is the snapshot's.
   */
  private configMoves(from: number, entries: readonly LogEntry[]): boolean {
    return from <= this.configIndex || this.configIndex < this.snapIndex || entries.some((e) => isConfigCommand(e.command));
  }

  /** Re-derive the current configuration after the log changed. */
  private refreshConfig(): void {
    let index = this.snapIndex;
    let voters: NodeId[] | null = null;
    for (let i = this.lastLogIndex(); i > this.snapIndex; i--) {
      const c = this.log[i - this.snapIndex - 1]?.command;
      if (isConfigCommand(c)) {
        index = i;
        voters = c.config.slice();
        break;
      }
    }
    if (voters === null) {
      voters = (this.snapshot?.config ?? this.initialVoters).slice();
      // The bootstrap configuration has no entry; one carried by a snapshot came from one.
      index = this.snapshot ? this.snapIndex : 0;
    }
    const changed = this.configIndex !== index || this.voters.join() !== voters.join();
    this.voters = voters;
    this.configIndex = index;
    // Conservative: rounds answered under another configuration no longer count toward a lease.
    // Probably unneeded (the majority is recomputed over the current voters, and any new leader's
    // configuration is within one change of this one), but it costs only a round after a change.
    if (changed) this.leaseFloorRound = this.round;
    if (this.role === 'leader') this.trackPeers();
  }

  /** Leaders: start replication state for any voter that has none yet. */
  private trackPeers(): void {
    for (const p of this.peers()) {
      if (this.nextIndex.has(p)) continue;
      this.nextIndex.set(p, this.lastLogIndex() + 1);
      this.matchIndex.set(p, 0);
      this.ackedRound.set(p, 0);
    }
  }

  /** A leader no longer in the configuration it has just committed hands over (dissertation 4.2.2). */
  private stepDown(): void {
    this.role = 'follower';
    this.transferTarget = null;
    this.dropCatchUp();
    this.snapshotSent.clear();
    this.snapshotTextCache = null;
    this.recentActive.clear();
    this.leaderId = null;
    this.reads = [];
    this.resetElectionTimer();
  }

  private get snapIndex(): number {
    return this.snapshot?.lastIncludedIndex ?? 0;
  }

  private get snapTerm(): number {
    return this.snapshot?.lastIncludedTerm ?? 0;
  }

  /** The entries above this can be sent as entries; a server that lacks this one needs the snapshot. */
  private get keptBase(): number {
    return this.snapIndex - this.kept.length;
  }

  /** Term of the entry at index; 0 past the end. A compacted index below keptBase has no term to give. */
  private termAt(index: number): number {
    const base = this.snapIndex;
    if (index === base) return this.snapTerm;
    const kept = this.keptBase;
    if (index < kept) throw new Error(`node ${this.id}: term of index ${index} asked for, compacted into snapshot ${base}`);
    if (index < base) return index === kept ? this.keptTerm : (this.kept[index - kept - 1] as LogEntry).term;
    return this.log[index - base - 1]?.term ?? 0;
  }

  private lastLogIndex(): number {
    return this.snapIndex + this.log.length;
  }

  private lastLogTerm(): number {
    return this.termAt(this.lastLogIndex());
  }
}
