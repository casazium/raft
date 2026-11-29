# raft

Raft consensus in TypeScript, tested under a deterministic simulator that drops, delays,
duplicates and reorders messages, partitions the network (including one-way cuts) and
replays any run exactly from its seed. Choices are recorded in `DECISIONS.md`.

Requires Node 24+ (runs `.ts` directly; no build step).

```bash
npm install
npm run check                          # type-check + tests
npm run soak -- --seeds 10000          # both fault profiles; --save records failures as regressions
npm run replay -- 1031 --profile sparse --bug commitOldTermEntries   # trace one seed
```

## Layout

- `src/` — the consensus core. `RaftNode` is a pure state machine; it talks to the world
  only through `Host` (`send`, `setTimer`, `persist`, `apply`). `KvStore` is the demo state machine.
- `sim/` — event queue, network, nemesis (random faults and crashes), client workload,
  invariant checkers, simulator, and the soak scenario with its fault profiles.
- `test/` — `node:test` suites; `test/regressions/seeds.json` holds seeds that once failed.
- `scripts/` — soak runner and replay.

## Status

| Phase | State |
| --- | --- |
| 1. Election | Done: election safety checked after every event |
| 2. Replication | Done: log matching, leader completeness, state machine safety, replica convergence, no lost writes |
| 3. Persistence | Not started |
| 4. Snapshots | Not started |
