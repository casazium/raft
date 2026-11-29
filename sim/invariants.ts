import type { NodeId, NodeView } from '../src/types.ts';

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

export class InvariantChecker {
  readonly electionSafety = new ElectionSafety();

  check(views: readonly NodeView[]): string | null {
    return this.electionSafety.check(views);
  }
}
