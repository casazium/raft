# Decisions

Settled with the owner on 2026-11-28, before any code was written.

| Question | Decision |
| --- | --- |
| Language | TypeScript on Node |
| Visualizer | Browser, replaying a seed's event trace |
| Scope of Phase 4 | Stop at snapshots; membership changes are out |
| Location | Standalone repository at `/Volumes/sidecar/raft` |

## Implementation choices

- **No build step.** Node (24+) runs `.ts` files directly by stripping types, so the
  code is limited to erasable syntax (`erasableSyntaxOnly`: no enums, namespaces or
  parameter properties). `tsc` is used only to type-check (`npm run typecheck`).
- **Test runner is `node:test`.** It needs no dependencies; TypeScript and `@types/node`
  are the only dev dependencies.
- **Randomness comes from the configuration, not the host.** The handoff's host interface
  is `send`, `setTimer`, `persist` and `apply`. Election timeouts also need randomness, so
  `RaftConfig` carries a `random()` function. In the simulator that is a seeded stream
  per node; in the demo it can be `Math.random`.
- **`apply(index, entry)`** rather than `apply(entry)`, so the state machine sees the log
  index it is applying without the entry type having to carry it.
- **`setTimer(kind, ms)` replaces any pending timer of the same kind.** There is no
  cancel: a node ignores a timer that no longer applies to its role (an election timeout
  fired at a leader, a heartbeat fired at a follower).
- **PRNG is sfc32 seeded through splitmix32.** Each node, the network and the nemesis
  draw from their own stream forked from the run's seed, so adding a draw in one place
  does not reshuffle the others.
- **Ties in the event queue break by insertion order**, which makes a run a pure function
  of its seed and options.
- **Planted bugs live behind `RaftConfig.plantedBugs`**, off by default, so the test suite
  can prove each invariant checker catches the bug it exists for.
