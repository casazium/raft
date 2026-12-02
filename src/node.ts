import type {
  AppendEntries,
  AppendEntriesReply,
  Host,
  LogEntry,
  Message,
  NodeId,
  NodeView,
  PersistentState,
  RequestVote,
  RequestVoteReply,
  Role,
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
}

export interface RaftConfig {
  electionTimeoutMinMs: number;
  electionTimeoutMaxMs: number;
  heartbeatIntervalMs: number;
  /** Most entries carried by one AppendEntries. */
  maxEntriesPerMessage: number;
  /** Uniform in [0, 1). Seeded in the simulator. */
  random: () => number;
  plantedBugs?: PlantedBugs;
}

export const defaultTimings = {
  electionTimeoutMinMs: 150,
  electionTimeoutMaxMs: 300,
  heartbeatIntervalMs: 50,
  maxEntriesPerMessage: 64,
} as const;

/**
 * One Raft server as a pure state machine. Inputs: start(), propose(), onMessage(), onTimer().
 * Outputs: calls on the Host. Rule references are to figure 2 of the Raft paper.
 * Log indices are 1-based, as in the paper; log[i - 1] holds index i.
 */
export class RaftNode {
  readonly id: NodeId;
  private readonly peers: readonly NodeId[];
  private readonly host: Host;
  private readonly config: RaftConfig;
  private readonly bugs: PlantedBugs;

  // Persistent state on all servers.
  private currentTerm = 0;
  private votedFor: NodeId | null = null;
  private log: LogEntry[] = [];

  // Volatile state on all servers.
  private commitIndex = 0;
  private lastApplied = 0;
  private role: Role = 'follower';
  private leaderId: NodeId | null = null;
  private votes = new Set<NodeId>();

  // Volatile state on leaders, reinitialized after election.
  private nextIndex = new Map<NodeId, number>();
  private matchIndex = new Map<NodeId, number>();

  /** Lowest log index changed since the last drainLogChanges(); for checkers only. */
  private logDirtyFrom = 1;
  /** State written to the host but not yet synced. */
  private unsynced = false;

  constructor(
    id: NodeId,
    cluster: readonly NodeId[],
    host: Host,
    config: RaftConfig,
    persisted?: PersistentState | null,
  ) {
    this.id = id;
    this.peers = cluster.filter((p) => p !== id);
    this.host = host;
    this.config = config;
    this.bugs = config.plantedBugs ?? {};
    if (persisted) {
      this.currentTerm = persisted.currentTerm;
      this.votedFor = persisted.votedFor;
      this.log = persisted.log.slice();
    }
  }

  start(): void {
    this.resetElectionTimer();
  }

  view(): NodeView {
    return {
      id: this.id,
      role: this.role,
      term: this.currentTerm,
      votedFor: this.votedFor,
      leaderId: this.leaderId,
      lastLogIndex: this.log.length,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
    };
  }

  /** The log, read-only. For invariant checkers and visualizers. */
  logEntries(): readonly LogEntry[] {
    return this.log;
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
    if (this.role !== 'leader') return null;
    this.log.push({ term: this.currentTerm, command });
    this.markDirty(this.log.length);
    this.persist();
    // The leader counts itself toward a majority, so its copy must be durable first.
    this.flush();
    this.advanceCommitIndex(); // a single-node cluster commits immediately
    for (const p of this.peers) this.sendAppendEntries(p);
    return { index: this.log.length, term: this.currentTerm };
  }

  onTimer(kind: TimerKind): void {
    if (this.bugs.lazySync) this.flush(true);
    if (kind === 'election') {
      // Followers and candidates: on election timeout, start a new election.
      if (this.role !== 'leader') this.startElection();
      return;
    }
    if (this.role === 'leader') {
      for (const p of this.peers) this.sendAppendEntries(p);
      this.host.setTimer('heartbeat', this.config.heartbeatIntervalMs);
    }
  }

  onMessage(from: NodeId, msg: Message): void {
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
    }
  }

  // --- Elections -----------------------------------------------------------

  private startElection(): void {
    this.currentTerm += 1;
    this.role = 'candidate';
    this.votedFor = this.id;
    this.leaderId = null;
    this.persist();
    this.votes = new Set([this.id]);
    this.resetElectionTimer();
    if (this.votes.size >= this.majority()) {
      this.becomeLeader();
      return;
    }
    const req: RequestVote = {
      type: 'RequestVote',
      term: this.currentTerm,
      candidateId: this.id,
      lastLogIndex: this.lastLogIndex(),
      lastLogTerm: this.lastLogTerm(),
    };
    for (const p of this.peers) this.send(p, req);
  }

  private handleRequestVote(m: RequestVote): void {
    let grant = false;
    if (m.term === this.currentTerm) {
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
    if (this.votes.size >= this.majority()) this.becomeLeader();
  }

  private becomeLeader(): void {
    this.role = 'leader';
    this.leaderId = this.id;
    this.votes.clear();
    for (const p of this.peers) {
      this.nextIndex.set(p, this.lastLogIndex() + 1);
      this.matchIndex.set(p, 0);
    }
    for (const p of this.peers) this.sendAppendEntries(p);
    this.host.setTimer('heartbeat', this.config.heartbeatIntervalMs);
  }

  /** Section 5.4.1: the candidate's log is at least as up to date as ours. */
  private candidateUpToDate(lastIndex: number, lastTerm: number): boolean {
    const myTerm = this.lastLogTerm();
    return lastTerm > myTerm || (lastTerm === myTerm && lastIndex >= this.lastLogIndex());
  }

  // --- Replication -----------------------------------------------------------

  private sendAppendEntries(peer: NodeId): void {
    const next = this.nextIndex.get(peer) ?? this.lastLogIndex() + 1;
    const prevLogIndex = next - 1;
    const msg: AppendEntries = {
      type: 'AppendEntries',
      term: this.currentTerm,
      leaderId: this.id,
      prevLogIndex,
      prevLogTerm: this.termAt(prevLogIndex),
      entries: this.log.slice(prevLogIndex, prevLogIndex + this.config.maxEntriesPerMessage),
      leaderCommit: this.commitIndex,
    };
    this.send(peer, msg);
  }

  private handleAppendEntries(m: AppendEntries): void {
    // 1. Reply false if term < currentTerm.
    if (m.term < this.currentTerm) return this.replyAppend(m.leaderId, false);
    // Same term from here on. A leader can only see this if election safety is already broken;
    // leave its role alone so the invariant checker sees the violation rather than hiding it.
    if (this.role === 'leader') return;
    // Candidates: if AppendEntries is received from the new leader, convert to follower.
    this.role = 'follower';
    this.votes.clear();
    this.leaderId = m.leaderId;
    this.resetElectionTimer();

    // 2. Reply false if the log has no entry at prevLogIndex whose term matches prevLogTerm.
    if (!this.bugs.skipPrevLogCheck) {
      if (m.prevLogIndex > this.log.length || this.termAt(m.prevLogIndex) !== m.prevLogTerm) {
        return this.replyAppend(m.leaderId, false);
      }
    }

    // 3. If an existing entry conflicts with a new one (same index, different terms), delete it
    //    and all that follow. 4. Append any new entries not already in the log.
    //    Entries that already match are left alone, so a stale or reordered request can never
    //    truncate entries a newer request appended.
    const base = this.bugs.skipPrevLogCheck ? Math.min(m.prevLogIndex, this.log.length) : m.prevLogIndex;
    let changed = false;
    for (let k = 0; k < m.entries.length; k++) {
      const index = base + 1 + k;
      const incoming = m.entries[k] as LogEntry;
      if (index <= this.log.length) {
        if (this.termAt(index) === incoming.term) continue;
        this.log.length = index - 1;
      }
      this.markDirty(index);
      for (let j = k; j < m.entries.length; j++) this.log.push(m.entries[j] as LogEntry);
      changed = true;
      break;
    }
    if (changed) this.persist();

    // 5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry).
    const lastNew = base + m.entries.length;
    if (m.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.max(this.commitIndex, Math.min(m.leaderCommit, lastNew));
      this.applyCommitted();
    }
    this.replyAppend(m.leaderId, true, lastNew);
  }

  private replyAppend(to: NodeId, success: boolean, matchIndex = 0): void {
    const reply: AppendEntriesReply = {
      type: 'AppendEntriesReply',
      term: this.currentTerm,
      success,
      // On failure, our last index: a hint so the leader can skip straight past a short log.
      matchIndex: success ? matchIndex : this.log.length,
    };
    this.send(to, reply);
  }

  private handleAppendEntriesReply(from: NodeId, m: AppendEntriesReply): void {
    if (this.role !== 'leader' || m.term !== this.currentTerm) return;
    const match = this.matchIndex.get(from) ?? 0;
    const next = this.nextIndex.get(from) ?? 1;
    if (m.success) {
      // Replies can arrive duplicated or out of order, so indices only ever move forward.
      const newMatch = Math.max(match, m.matchIndex);
      this.matchIndex.set(from, newMatch);
      this.nextIndex.set(from, Math.max(next, newMatch + 1));
      this.advanceCommitIndex();
      if ((this.nextIndex.get(from) ?? 1) <= this.lastLogIndex()) this.sendAppendEntries(from);
      return;
    }
    // Back off: step back one, or straight to just past the follower's log if that is shorter.
    // Never below matchIndex + 1, which is already known to match.
    const backed = Math.max(match + 1, Math.min(next - 1, m.matchIndex + 1));
    this.nextIndex.set(from, Math.max(1, backed));
    this.sendAppendEntries(from);
  }

  /**
   * Leaders: if there exists N > commitIndex such that a majority of matchIndex[i] >= N and
   * log[N].term == currentTerm, set commitIndex = N. Only current-term entries are committed by
   * counting replicas; earlier entries commit indirectly with them (section 5.4.2).
   */
  private advanceCommitIndex(): void {
    if (this.role !== 'leader') return;
    for (let n = this.lastLogIndex(); n > this.commitIndex; n--) {
      if (this.termAt(n) !== this.currentTerm && !this.bugs.commitOldTermEntries) break;
      let count = 1;
      for (const p of this.peers) if ((this.matchIndex.get(p) ?? 0) >= n) count++;
      if (count >= this.majority()) {
        this.commitIndex = n;
        this.applyCommitted();
        return;
      }
    }
  }

  /** All servers: while commitIndex > lastApplied, apply log[++lastApplied] to the state machine. */
  private applyCommitted(): void {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      this.host.apply(this.lastApplied, this.log[this.lastApplied - 1] as LogEntry);
    }
  }

  // --- Helpers ---------------------------------------------------------------

  private adoptTerm(term: number): void {
    const wasLeader = this.role === 'leader';
    this.currentTerm = term;
    this.votedFor = null;
    this.role = 'follower';
    this.leaderId = null;
    this.votes.clear();
    this.persist();
    // A leader ignores election timeouts, so it may have none pending. Arm one now.
    if (wasLeader) this.resetElectionTimer();
  }

  private resetElectionTimer(): void {
    const { electionTimeoutMinMs: lo, electionTimeoutMaxMs: hi } = this.config;
    this.host.setTimer('election', lo + Math.floor(this.config.random() * (hi - lo + 1)));
  }

  private persist(): void {
    const votedFor = this.bugs.forgetVoteOnRestart ? null : this.votedFor;
    this.host.persist({ currentTerm: this.currentTerm, votedFor, log: this.log.slice() });
    this.unsynced = true;
  }

  /**
   * Figure 2: persistent state is updated on stable storage before responding to RPCs. Every
   * outgoing message goes through here, so nothing leaves the node ahead of the state it
   * depends on (a vote, a term, appended entries).
   */
  private send(to: NodeId, msg: Message): void {
    this.flush();
    this.host.send(to, msg);
  }

  private flush(timerTick = false): void {
    if (!this.unsynced) return;
    if (this.bugs.lazySync && !timerTick) return;
    this.host.sync();
    this.unsynced = false;
  }

  private markDirty(index: number): void {
    if (index < this.logDirtyFrom) this.logDirtyFrom = index;
  }

  private majority(): number {
    return Math.floor((this.peers.length + 1) / 2) + 1;
  }

  private termAt(index: number): number {
    return index === 0 ? 0 : (this.log[index - 1]?.term ?? 0);
  }

  private lastLogIndex(): number {
    return this.log.length;
  }

  private lastLogTerm(): number {
    return this.termAt(this.log.length);
  }
}
