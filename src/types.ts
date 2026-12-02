export type NodeId = number;

export type Role = 'follower' | 'candidate' | 'leader';

export type TimerKind = 'election' | 'heartbeat';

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
}

export interface RequestVoteReply {
  type: 'RequestVoteReply';
  term: number;
  voteGranted: boolean;
}

export interface AppendEntries {
  type: 'AppendEntries';
  term: number;
  leaderId: NodeId;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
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
}

/**
 * Figure 13, sent whole: the simulator has no message size limit, so there is one chunk
 * (offset 0, done) and those two fields are left out.
 */
export interface InstallSnapshot {
  type: 'InstallSnapshot';
  term: number;
  leaderId: NodeId;
  snapshot: Snapshot;
}

export interface InstallSnapshotReply {
  type: 'InstallSnapshotReply';
  term: number;
  /**
   * The snapshot's lastIncludedIndex, echoed so a leader can tell which snapshot a reply is
   * for when replies arrive duplicated or out of order. Figure 13's reply has only the term.
   */
  matchIndex: number;
}

export type Message =
  | RequestVote
  | RequestVoteReply
  | AppendEntries
  | AppendEntriesReply
  | InstallSnapshot
  | InstallSnapshotReply;

/** A compacted prefix of the log (section 7): the state machine as of lastIncludedIndex. */
export interface Snapshot {
  lastIncludedIndex: number;
  lastIncludedTerm: number;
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

/** Everything a node may do to the outside world. The node never touches a clock, socket or disk. */
export interface Host {
  send(to: NodeId, msg: Message): void;
  /** Arm a timer; replaces any pending timer of the same kind. */
  setTimer(kind: TimerKind, ms: number): void;
  /** Write state to stable storage. Not durable until sync(). */
  persist(state: PersistentState): void;
  /** Make every earlier persist() durable. The node calls it before any send that depends on them. */
  sync(): void;
  /** Hand a committed entry to the state machine. Called in index order, exactly once per index. */
  apply(index: number, entry: LogEntry): void;
  /** Capture the state machine as it stands: every entry applied so far, and nothing else. */
  snapshot(): unknown;
  /** Replace the state machine with a snapshot's contents (a restart, or InstallSnapshot). */
  restore(snapshot: Snapshot): void;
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
  commitIndex: number;
  lastApplied: number;
}
