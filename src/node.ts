import type {
  AppendEntries,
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
}

export interface RaftConfig {
  electionTimeoutMinMs: number;
  electionTimeoutMaxMs: number;
  heartbeatIntervalMs: number;
  /** Uniform in [0, 1). Seeded in the simulator. */
  random: () => number;
  plantedBugs?: PlantedBugs;
}

export const defaultTimings = {
  electionTimeoutMinMs: 150,
  electionTimeoutMaxMs: 300,
  heartbeatIntervalMs: 50,
} as const;

/**
 * One Raft server as a pure state machine. Inputs: start(), onMessage(), onTimer().
 * Outputs: calls on the Host. Rule references are to figure 2 of the Raft paper.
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

  // Volatile state.
  private role: Role = 'follower';
  private leaderId: NodeId | null = null;
  private votes = new Set<NodeId>();

  constructor(
    id: NodeId,
    cluster: readonly NodeId[],
    host: Host,
    config: RaftConfig,
    persisted?: PersistentState,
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
    };
  }

  onTimer(kind: TimerKind): void {
    if (kind === 'election') {
      // Followers and candidates: on election timeout, start a new election.
      if (this.role !== 'leader') this.startElection();
      return;
    }
    if (this.role === 'leader') {
      this.broadcastHeartbeat();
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
        // Term handling above is all Phase 1 needs; replication lands in Phase 2.
        return;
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
    for (const p of this.peers) this.host.send(p, req);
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
    this.host.send(m.candidateId, {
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
    this.broadcastHeartbeat();
    this.host.setTimer('heartbeat', this.config.heartbeatIntervalMs);
  }

  /** Section 5.4.1: the candidate's log is at least as up to date as ours. */
  private candidateUpToDate(lastIndex: number, lastTerm: number): boolean {
    const myTerm = this.lastLogTerm();
    return lastTerm > myTerm || (lastTerm === myTerm && lastIndex >= this.lastLogIndex());
  }

  // --- AppendEntries (heartbeats only until Phase 2) -----------------------

  private broadcastHeartbeat(): void {
    const msg: AppendEntries = {
      type: 'AppendEntries',
      term: this.currentTerm,
      leaderId: this.id,
      prevLogIndex: this.lastLogIndex(),
      prevLogTerm: this.lastLogTerm(),
      entries: [],
      leaderCommit: 0,
    };
    for (const p of this.peers) this.host.send(p, msg);
  }

  private handleAppendEntries(m: AppendEntries): void {
    if (m.term < this.currentTerm) {
      this.host.send(m.leaderId, {
        type: 'AppendEntriesReply',
        term: this.currentTerm,
        success: false,
        matchIndex: 0,
      });
      return;
    }
    // Same term from here on. A leader can only see this if election safety is already broken;
    // leave its role alone so the invariant checker sees the violation rather than hiding it.
    if (this.role === 'leader') return;
    // Candidates: if AppendEntries is received from the new leader, convert to follower.
    this.role = 'follower';
    this.votes.clear();
    this.leaderId = m.leaderId;
    this.resetElectionTimer();
    this.host.send(m.leaderId, {
      type: 'AppendEntriesReply',
      term: this.currentTerm,
      success: true,
      matchIndex: m.prevLogIndex + m.entries.length,
    });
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
    this.host.persist({ currentTerm: this.currentTerm, votedFor: this.votedFor, log: this.log.slice() });
  }

  private majority(): number {
    return Math.floor((this.peers.length + 1) / 2) + 1;
  }

  private lastLogIndex(): number {
    return this.log.length;
  }

  private lastLogTerm(): number {
    return this.log.at(-1)?.term ?? 0;
  }
}
