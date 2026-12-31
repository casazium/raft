export type NodeId = number;

export type Role = 'follower' | 'candidate' | 'leader';

/**
 * `contact` runs out the minimum election timeout after a follower last heard from a leader;
 * until then it ignores RequestVote from servers with a newer term (dissertation 4.2.3).
 * `quorum` is a leader's CheckQuorum period (dissertation 6.2): at each, it steps down unless a
 * majority has replied since the last one. `transfer` is how long a leader waits for a leadership
 * transfer to finish before giving up on it (dissertation 3.10). `catchUp` is a leader's check, every
 * electionTimeoutMinMs, that a server it is catching up has made progress (dissertation 4.2.1).
 */
export type TimerKind = 'election' | 'heartbeat' | 'contact' | 'quorum' | 'transfer' | 'catchUp';

/**
 * A cluster configuration change (dissertation chapter 4): the full set of voting servers. A
 * server uses the latest one in its log, committed or not, from the moment it is appended.
 */
export interface ConfigCommand {
  config: NodeId[];
}

export function isConfigCommand(c: unknown): c is ConfigCommand {
  return typeof c === 'object' && c !== null && Array.isArray((c as { config?: unknown }).config);
}

export interface LogEntry {
  term: number;
  command: unknown;
}

export interface RequestVote {
  type: 'RequestVote';
  term: number;
  candidateId: NodeId;
  lastLogIndex: number;
  lastLogTerm: number;
  /**
   * A pre-vote (dissertation 9.6): would you vote for me in `term`? The receiver changes nothing:
   * not its term, not its vote. Absent on a real vote request.
   */
  preVote?: boolean;
  /**
   * Leadership transfer (dissertation 3.10, 4.2.3): the leader told this candidate to campaign, so
   * a voter that has heard from that leader recently grants anyway. Absent on any other election.
   */
  transfer?: boolean;
}

export interface RequestVoteReply {
  type: 'RequestVoteReply';
  /** On a granted pre-vote, the term asked about (the sender has not adopted it); else the sender's term. */
  term: number;
  voteGranted: boolean;
  preVote?: boolean;
}

export interface AppendEntries {
  type: 'AppendEntries';
  term: number;
  leaderId: NodeId;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
  /**
   * Leadership-check round (dissertation section 6.4), echoed in the reply. A reply to round r
   * proves the follower still accepted this leader after round r was sent. Not in figure 2.
   */
  round: number;
}

export interface AppendEntriesReply {
  type: 'AppendEntriesReply';
  term: number;
  success: boolean;
  /**
   * On success: the highest index now known to match the leader.
   * On failure: the follower's last log index, a hint for backing off nextIndex.
   */
  matchIndex: number;
  /** The request's round, echoed; 0 when the request was rejected for its stale term. */
  round: number;
  /** The request's prevLogIndex, echoed, so a pipelining leader knows which send was rejected. */
  prevLogIndex?: number;
  /**
   * Lease reads: at least this many ms of real time, from when the request arrived, the follower
   * will vote for no one else, even if it restarts. Absent from one that promises nothing. Not in
   * figure 2.
   */
  promise?: number;
}

/**
 * Figure 13: the snapshot in chunks. The snapshot's data is sent as text, snapshotText(data), cut
 * into pieces of at most RaftConfig.snapshotChunkSize characters; `offset` is where this piece
 * starts in that text, and `done` marks the last piece. The text is ASCII, so a character is a
 * byte in every language, and a message's size is bounded whatever the snapshot's size.
 */
export interface InstallSnapshot {
  type: 'InstallSnapshot';
  term: number;
  leaderId: NodeId;
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  /** The configuration in effect at lastIncludedIndex (Snapshot.config). */
  config: NodeId[];
  offset: number;
  data: string;
  done: boolean;
  /** As in AppendEntries. */
  round: number;
  /**
   * The follower may hold every entry that this covers, and be slow to apply them: it is to install it if that takes it past
   * what it has applied, not only past what it knows to be committed (RaftNode.offerSnapshot).
   */
  skip?: true;
}

export interface InstallSnapshotReply {
  type: 'InstallSnapshotReply';
  term: number;
  /**
   * lastIncludedIndex once the follower holds the whole snapshot (installed now or already
   * committed), else 0. Figure 13's reply has only the term; this lets a leader tell which
   * snapshot a reply is for when replies arrive duplicated or out of order.
   */
  matchIndex: number;
  /** The request's lastIncludedIndex, echoed: which snapshot `offset` counts. */
  lastIncludedIndex: number;
  /**
   * How much of that snapshot's text the follower now holds, in order from 0: where the leader
   * sends from next. 0 when it holds none of it (a restart, or a piece it could not place).
   */
  offset: number;
  /** The request's round, echoed; 0 when the request was rejected for its stale term. */
  round: number;
  /** As in AppendEntriesReply. */
  promise?: number;
}

/**
 * A snapshot's data as the text InstallSnapshot carries: JSON.stringify, with every character
 * outside printable ASCII (and DEL) written as a \u escape of its UTF-16 code unit, which is
 * what Python's json.dumps(ensure_ascii=True) writes too. Data must be JSON-ready.
 */
export function snapshotText(data: unknown): string {
  const text = JSON.stringify(data);
  if (text === undefined) throw new TypeError('snapshot data is not JSON');
  return text.replace(/[\u007f-\uffff]/g, (c) => '\\u' + c.charCodeAt(0).toString(16).padStart(4, '0'));
}

/**
 * Leadership transfer (dissertation 3.10): the leader of `term` tells a caught-up follower to start
 * an election at once, without waiting for its election timer or asking for pre-votes.
 */
export interface TimeoutNow {
  type: 'TimeoutNow';
  term: number;
  leaderId: NodeId;
}

/**
 * Follower reads (dissertation 6.4): a follower asks the leader for a read index. The leader runs
 * steps 1 to 3 of ReadIndex (an entry of its term committed, its commit index saved, a majority's
 * heartbeat replies) and answers; the follower then waits to apply that index itself (steps 4, 5).
 * `id` is the follower's own: a sequence number under a nonce drawn when it starts, so a reply to
 * a request sent before a restart never matches a read registered after it.
 */
export interface ReadIndex {
  type: 'ReadIndex';
  term: number;
  id: string;
}

export interface ReadIndexReply {
  type: 'ReadIndexReply';
  term: number;
  id: string;
  /** The read index, or null when the receiver is not leader of the request's term. */
  index: number | null;
}

export type Message =
  | RequestVote
  | RequestVoteReply
  | AppendEntries
  | AppendEntriesReply
  | InstallSnapshot
  | InstallSnapshotReply
  | TimeoutNow
  | ReadIndex
  | ReadIndexReply;

/** A compacted prefix of the log (section 7): the state machine as of lastIncludedIndex. */
export interface Snapshot {
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  /** The configuration in effect at lastIncludedIndex: the entry that set it is compacted away. */
  config: NodeId[];
  /** Opaque to Raft: whatever Host.snapshot() returned. Never mutated once taken. */
  data: unknown;
}

/** State that figure 2 requires to be on stable storage before responding to RPCs. */
export interface PersistentState {
  currentTerm: number;
  votedFor: NodeId | null;
  /** Entries after the snapshot: log[0] is index snapshot.lastIncludedIndex + 1. */
  log: LogEntry[];
  snapshot: Snapshot | null;
}

/**
 * One Host.persist() call: what changed since the last one, and nothing else. A real disk
 * appends it to a write-ahead log as one atomic record; any prefix of the records, folded in
 * order with applyRecord, is a state the node was in. Parts apply in field order.
 */
export interface PersistRecord {
  /** Present when the term or the vote changed: both, as they now stand. */
  termVote?: { currentTerm: number; votedFor: NodeId | null };
  /** A new snapshot. Stored entries up to its lastIncludedIndex are dropped; later ones stay. */
  snapshot?: Snapshot;
  /** From index `from` on, the log is exactly `entries`: anything stored from there is replaced. */
  log?: { from: number; entries: LogEntry[] };
}

/** Fold a record into stored state (null: nothing stored yet). Returns a new state. */
export function applyRecord(state: PersistentState | null, r: PersistRecord): PersistentState {
  let { currentTerm, votedFor, log, snapshot } = state ?? { currentTerm: 0, votedFor: null, log: [], snapshot: null };
  if (r.termVote) ({ currentTerm, votedFor } = r.termVote);
  if (r.snapshot) {
    const base = snapshot?.lastIncludedIndex ?? 0;
    log = log.slice(Math.max(0, r.snapshot.lastIncludedIndex - base));
    snapshot = r.snapshot;
  }
  if (r.log) {
    const keep = r.log.from - (snapshot?.lastIncludedIndex ?? 0) - 1;
    if (keep < 0 || keep > log.length) throw new Error(`log record from ${r.log.from} does not meet the stored log`);
    log = [...log.slice(0, keep), ...r.log.entries];
  }
  return { currentTerm, votedFor, log, snapshot };
}

/** Everything a node may do to the outside world. The node never touches a clock, socket or disk. */
export interface Host {
  send(to: NodeId, msg: Message): void;
  /**
   * This node's local clock, in ms. Its rate may differ from other nodes' by up to the drift bound
   * (RaftConfig.maxClockDrift); its value means nothing across nodes. Timers run on the same clock.
   */
  now(): number;
  /** Arm a timer; replaces any pending timer of the same kind. */
  setTimer(kind: TimerKind, ms: number): void;
  /** Append a record to stable storage (see PersistRecord). Not durable until sync(). */
  persist(record: PersistRecord): void;
  /** Make every earlier persist() durable. The node calls it before any send that depends on them. */
  sync(): void;
  /** Hand a committed entry to the state machine. Called in index order, exactly once per index. */
  apply(index: number, entry: LogEntry): void;
  /**
   * With RaftConfig.applyPauses, asked before each entry is applied: true to stop before it, for
   * now. The host must then call RaftNode.applyMore() later, and let it apply something.
   */
  applyPause(): boolean;
  /**
   * Capture the state machine as it stands: every entry applied so far, and nothing else.
   * undefined if it cannot be captured now: the node keeps its log and its last snapshot, and goes on.
   */
  snapshot(): unknown;
  /** Replace the state machine with a snapshot's contents (a restart, or InstallSnapshot). */
  restore(snapshot: Snapshot): void;
  /**
   * A read registered with RaftNode.read() may now be served from this node's state machine:
   * it reflects every write committed before the read was registered. Called at most once per
   * read; a read dropped (leadership lost, the term moved on, the leader refused) is never called
   * back here.
   */
  readReady(token: number): void;
  /**
   * A follower read registered with RaftNode.read() will never be served here: the leader refused
   * it, or this server heard nothing from its leader for an election timeout and gave it up. The
   * other ways a read is dropped show in the node's view (the term or the role changes); these do
   * not, so without them the caller would wait out its timeout, or forever on a server removed
   * from the configuration, whose term never moves (DECISIONS.md, "Refused reads told").
   */
  readRefused(token: number): void;
  /**
   * How many bytes have come to a server, since this was first asked, of all up to the end of the
   * message it needs next, and nothing past that; 0 if it is not known: the message with
   * the entry after index `after`, or, if `piece` is not null, the one with the piece at that offset
   * of the snapshot of that index. A server that is being added is not given up on while
   * more of it comes, nor is a snapshot whose first piece comes replaced by a newer one. A host that cannot tell leaves it out.
   */
  arrived?(to: NodeId, after: number, piece: { index: number; offset: number } | null): number;
  /**
   * Whether a server has said, since this was last asked, that its disk is at work on what it was
   * sent. A server that is being added is waited for longer then. A host that cannot tell
   * leaves it out.
   */
  working?(to: NodeId): boolean;
}

/** A read-only view of a node, for invariant checkers and visualizers. */
export interface NodeView {
  id: NodeId;
  role: Role;
  term: number;
  votedFor: NodeId | null;
  leaderId: NodeId | null;
  lastLogIndex: number;
  /** Highest index folded into the snapshot; entries up to here are no longer in the log. */
  snapshotIndex: number;
  /** Voting servers in this node's current configuration, and the index that set it (0: initial). */
  voters: readonly NodeId[];
  configIndex: number;
  commitIndex: number;
  lastApplied: number;
  /** Asking for pre-votes: its election timer ran out, but its term has not moved. */
  preVoting: boolean;
  /** Leaders: the server leadership is being handed to, or null. */
  transferTarget: NodeId | null;
  /** Leaders: the server being caught up before it is added as a voter, and the round, or null. */
  catchUp: { id: NodeId; round: number } | null;
}
