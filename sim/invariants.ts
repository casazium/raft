import type { LogEntry, NodeId, NodeView } from '../src/types.ts';

/** What the checker needs from a node. RaftNode satisfies it. */
export interface CheckedNode {
  view(): NodeView;
  logEntries(): readonly LogEntry[];
  drainLogChanges(): number | null;
}

/** Identity of an entry: its term plus its command. Client commands carry unique ids. */
export function entryUid(e: LogEntry): string {
  return `${e.term}|${JSON.stringify(e.command)}`;
}

/** Prefix hash of a log through some index: two independent 32-bit FNV-style lanes. */
type Chain = readonly [number, number];
const EMPTY: Chain = [0x811c9dc5, 0x9747b28c];

function extend(prev: Chain, uid: string): Chain {
  let a = prev[0];
  let b = prev[1];
  const s = uid + '\u0000';
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    a = Math.imul(a ^ c, 0x01000193);
    b = Math.imul(b ^ c, 0x5bd1e995);
    b ^= b >>> 15;
  }
  return [a >>> 0, b >>> 0];
}

const key = (c: Chain): string => `${c[0].toString(36)}.${c[1].toString(36)}`;

/**
 * Election safety (figure 3): at most one leader can be elected in a given term.
 * Remembers every leader ever seen, so a violation is caught even if the first leader
 * stepped down long before the second appeared.
 */
export class ElectionSafety {
  private readonly leaders = new Map<number, NodeId>();

  check(views: readonly NodeView[]): string | null {
    for (const v of views) {
      if (v.role !== 'leader') continue;
      const prior = this.leaders.get(v.term);
      if (prior === undefined) {
        this.leaders.set(v.term, v.id);
      } else if (prior !== v.id) {
        return `election safety: nodes ${prior} and ${v.id} were both leader in term ${v.term}`;
      }
    }
    return null;
  }

  /** Number of distinct terms that have had a leader. */
  get termsWithLeader(): number {
    return this.leaders.size;
  }
}

interface Committed {
  chain: string;
  /** Lowest term in which any node was seen to have committed this index. */
  term: number;
}

/**
 * All four safety properties of figure 3, checked after every simulator event:
 *
 * - Election safety: at most one leader per term.
 * - Log matching: if two logs (at any times) contain an entry with the same index and term,
 *   the logs are identical up to that index. Checked with a prefix hash per (index, term).
 * - Leader completeness: an entry committed in term C is in the log of every leader of a
 *   term >= C. Checked against the highest such committed index; prefix hashing covers the rest.
 * - State machine safety: no two servers ever apply different entries at the same index,
 *   including a server re-applying after a restart.
 *
 * Commitment is taken from each node's own commitIndex, and every node's view of a committed
 * index must agree with every other's.
 */
export class InvariantChecker {
  readonly electionSafety = new ElectionSafety();
  /** Per node, the chain through each index of its current log (index i at position i - 1). */
  private readonly mirrors = new Map<NodeId, Chain[]>();
  private readonly chainAt = new Map<string, string>();
  private readonly committed: Committed[] = [];
  /** Highest committed index recorded under each term, for the leader completeness query. */
  private readonly maxCommittedByTerm = new Map<number, number>();
  private readonly commitSeen = new Map<NodeId, number>();
  private readonly appliedAt: string[] = [];
  private pending: string | null = null;

  get committedCount(): number {
    return this.committed.length;
  }

  /** A node lost its volatile state (crash and restart). */
  onRestart(id: NodeId): void {
    this.mirrors.delete(id);
    this.commitSeen.set(id, 0);
  }

  /** Called from the host's apply(). Violations surface on the next check(). */
  onApply(id: NodeId, index: number, entry: LogEntry): void {
    const uid = entryUid(entry);
    const prior = this.appliedAt[index - 1];
    if (prior === undefined) {
      this.appliedAt[index - 1] = uid;
    } else if (prior !== uid && this.pending === null) {
      this.pending = `state machine safety: node ${id} applied ${uid} at index ${index}, another node applied ${prior}`;
    }
  }

  check(nodes: readonly CheckedNode[]): string | null {
    if (this.pending) return this.pending;
    const views = nodes.map((n) => n.view());
    const election = this.electionSafety.check(views);
    if (election) return election;

    for (let i = 0; i < nodes.length; i++) {
      const err = this.syncMirror(nodes[i] as CheckedNode, views[i] as NodeView);
      if (err) return err;
    }
    for (const v of views) {
      const err = this.recordCommits(v);
      if (err) return err;
    }
    for (const v of views) {
      if (v.role !== 'leader') continue;
      const err = this.leaderCompleteness(v);
      if (err) return err;
    }
    return null;
  }

  private syncMirror(node: CheckedNode, v: NodeView): string | null {
    const log = node.logEntries();
    let mirror = this.mirrors.get(v.id);
    let from = node.drainLogChanges();
    if (!mirror) {
      mirror = [];
      this.mirrors.set(v.id, mirror);
      from = 1;
    }
    if (from === null && mirror.length === log.length) return null;
    const start = Math.min(from ?? Infinity, mirror.length + 1, log.length + 1);
    mirror.length = start - 1;
    let prev = start === 1 ? EMPTY : (mirror[start - 2] as Chain);
    for (let index = start; index <= log.length; index++) {
      const entry = log[index - 1] as LogEntry;
      prev = extend(prev, entryUid(entry));
      mirror.push(prev);
      const at = `${index}:${entry.term}`;
      const seen = this.chainAt.get(at);
      if (seen === undefined) this.chainAt.set(at, key(prev));
      else if (seen !== key(prev)) {
        return `log matching: node ${v.id} has index ${index} term ${entry.term} with a different prefix than another log had`;
      }
    }
    return null;
  }

  private recordCommits(v: NodeView): string | null {
    const seen = this.commitSeen.get(v.id) ?? 0;
    if (v.commitIndex < seen) return `node ${v.id} commitIndex went backwards: ${seen} -> ${v.commitIndex}`;
    if (v.commitIndex === seen) return null;
    const mirror = this.mirrors.get(v.id) ?? [];
    if (v.commitIndex > mirror.length) {
      return `node ${v.id} commitIndex ${v.commitIndex} is beyond its log (${mirror.length} entries)`;
    }
    for (let index = seen + 1; index <= v.commitIndex; index++) {
      const chain = key(mirror[index - 1] as Chain);
      const rec = this.committed[index - 1];
      if (rec === undefined) {
        this.committed[index - 1] = { chain, term: v.term };
        this.noteCommitTerm(v.term, index);
      } else if (rec.chain !== chain) {
        return `committed entries disagree: node ${v.id} committed a different log through index ${index}`;
      } else if (v.term < rec.term) {
        rec.term = v.term;
        this.noteCommitTerm(v.term, index);
      }
    }
    this.commitSeen.set(v.id, v.commitIndex);
    return null;
  }

  private noteCommitTerm(term: number, index: number): void {
    if ((this.maxCommittedByTerm.get(term) ?? 0) < index) this.maxCommittedByTerm.set(term, index);
  }

  private leaderCompleteness(v: NodeView): string | null {
    let index = 0;
    let commitTerm = 0;
    for (const [term, max] of this.maxCommittedByTerm) {
      if (term <= v.term && max > index) {
        index = max;
        commitTerm = term;
      }
    }
    if (index === 0) return null;
    const mirror = this.mirrors.get(v.id) ?? [];
    const rec = this.committed[index - 1] as Committed;
    const have = mirror[index - 1];
    if (have === undefined || key(have) !== rec.chain) {
      return `leader completeness: leader ${v.id} of term ${v.term} lacks index ${index}, committed by term ${commitTerm}`;
    }
    return null;
  }
}
