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
  is `send`, `setTimer`, `persist` and `apply` (Phase 3 adds `sync`). Election timeouts also need randomness, so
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

## Phase 2

- **No no-op entry on election.** Figure 2 does not have one (it appears in section 8, for
  reads). So a leader cannot commit earlier-term entries until a write of its own term
  commits; the soak's settle step proposes a barrier write for exactly that reason.
- **Crash and restart arrive in Phase 2, on a perfect disk.** The gate is "consistent through
  leader crashes", and a crashed node that never returns caps a run at two crashes. A crashed
  node loses its timers, messages and volatile state, and restarts from its last `persist`,
  which in Phase 2 is always complete. Phase 3 makes the disk lose unsynced writes.
- **At most a minority is down at once** (`maxDown`, default 2 of 5), so the cluster can
  always make progress once the network heals.
- **`AppendEntriesReply.matchIndex` doubles as a back-off hint on failure** (the follower's
  last index), so a leader skips straight past a short log instead of stepping back one entry
  per round trip. `nextIndex` never drops below `matchIndex + 1`.
- **`RaftNode.drainLogChanges()` is an observability hook**, not protocol: it reports the
  lowest log index changed since the last call, so the checker can maintain prefix hashes
  incrementally and still check log matching after every event.
- **Two soak profiles.** `default` is steady writes; `sparse` is infrequent writes with
  frequent faults. Steady writes hide the figure 8 commit bug (a new leader's first commit
  nearly always includes an entry of its own term); `sparse` exposes it.
- **A write counts as acknowledged once any node applies it.** That is the earliest moment a
  client could be told it succeeded, so the no-lost-writes check is as strict as possible.

## Phase 3

- **`Host` gains `sync()`**, a fifth call beyond the handoff's four. `persist()` is a buffered
  write and `sync()` makes it durable; without the split there is nothing for a lossy disk to
  lose and no way to plant the "replied before flushing" bug.
- **The node syncs before every send**, through one private `send()`. Figure 2 asks for
  persistent state to be on stable storage before responding to RPCs; routing every message
  through one function means a new message type cannot forget to. A leader also syncs a new
  entry before counting itself toward a majority.
- **Two crash modes.** `process`: the OS still flushes everything, synced or not. `power`: the
  disk keeps a random prefix of the unsynced writes. Writes land in order and each is a whole
  state, so a restart always reads back a state the node really was in; torn writes are not
  modelled.
- **Blackouts**: rarely, every node loses power at once and restarts. It is the only fault that
  takes down a majority. With a minority down, a node's lost writes come back from its peers,
  so durability is only really tested when there are no peers to recover from.
- **Phase 2's perfect disk is now the `process` mode**, and `nemesis.powerFailures: false`
  restores it. The planted-bug tests use that as a control: `lazySync` is caught with power
  failures and never without them, which shows the disk model is what catches it.
