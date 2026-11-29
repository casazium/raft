# raft

Raft consensus in TypeScript, tested under a deterministic simulator that drops, delays,
duplicates and reorders messages, partitions the network (including one-way cuts) and
replays any run exactly from its seed. Choices are recorded in `DECISIONS.md`.

Requires Node 24+ (runs `.ts` directly; no build step).

```bash
npm install
npm run check                          # type-check + tests
npm run soak -- --seeds 10000          # many seeds; --save records failures as regressions
npm run replay -- 20 --bug countStaleVotes   # full event trace for one seed
```

## Layout

- `src/` — the consensus core. `RaftNode` is a pure state machine; it talks to the world
  only through `Host` (`send`, `setTimer`, `persist`, `apply`).
- `sim/` — event queue, network, nemesis (random faults), invariant checkers, simulator.
- `test/` — `node:test` suites; `test/regressions/seeds.json` holds seeds that once failed.
- `scripts/` — soak runner and replay.

## Status

| Phase | State |
| --- | --- |
| 1. Election | Done: election safety checked after every event |
| 2. Replication | Not started |
| 3. Persistence | Not started |
| 4. Snapshots | Not started |
