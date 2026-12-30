# raft

[![CI](https://github.com/casazium/raft/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/casazium/raft/actions/workflows/ci.yml?query=branch%3Amain)

Raft consensus in TypeScript, tested under a deterministic simulator that drops, delays,
duplicates and reorders messages, partitions the network (including one-way cuts) and
replays any run exactly from its seed. Choices are recorded in `DECISIONS.md`.

Requires Node 24+ (runs `.ts` directly; no build step). `npm run check` also checks the Python
port, so it needs Python 3.11+ and macOS or Linux. CI (`.github/workflows/ci.yml`) runs the
TypeScript checks on Linux and the Python checks on macOS and Linux, Python 3.11 and 3.15, real
processes included, then tests the built wheel.

```bash
npm install
npm run setup:python                   # once: python/.venv with pinned mypy
npm run check                          # type-check + tests, TypeScript and Python
npm run soak -- --seeds 10000          # every fault profile; --save records failures as regressions
npm run replay -- 329 --profile membership --bug multiServerChange   # trace one seed
npm run test:replay                    # the tests, every node recorded and replayed into a twin
npm run record -- --seeds 20 --out recordings # record runs at the node boundary, for a port to replay
npm run test:python                    # the Python port's tests (python/README.md)
npm run coverage                       # the tests, failing below the coverage floors CI enforces
npm run coverage:uncovered             # then every uncovered line, branch and function, by file and line
npm run mutate                         # the planted bugs in test/mutants.ts are still caught (also CI)
npm run viz                            # build viz/dist/raft-viz.html; open it in a browser
npm run viz:serve                      # or build and serve it at http://localhost:4180/
npm run site                           # build the project's site, guides and visualizer, in site/dist
npm run site:serve                     # or build and serve it at http://localhost:4181/
```

The visualizer runs the real simulator in the page. Pick a seed, profile and planted bug (or
one of the example buttons), then scrub, step or play through the run: node roles and terms,
messages in flight on each directed link, cut links, every node's log with its snapshot and
commit point, and the event trace. Faults and any violation are marked on the timeline. Links
carry the run in the hash, e.g. `#seed=1060&profile=membership&bug=multiServerChange`.
`reads=log` (`--reads log` for replay) runs as before ReadIndex: reads as log entries and no
leader no-op. The forgotten-vote bug is found in that mode. PreVote and CheckQuorum are on everywhere; replay's
`--classic` turns both off, which is where random seeds still find `readStaleAcks` (seed 10916; with both on, the `inflight` profile does, first at seed 2717). Profiles: `default`, `sparse` (few
writes, frequent faults) and `membership` (two spare servers, and the leader asked to add or remove
one among the faults), `lease` (lease reads, drifting clocks, restarts), `catchup` (new servers caught up before they vote),
`transfer` (leadership transfers on the lease mix), `follower` (clients read from any server),
`inflight` (the default mix, but messages already in flight when a cut starts still arrive) and
`pauses` (the follower mix, with servers that apply what is committed later, a few entries at a time); `asked` (the pauses mix, with servers asked at random to snapshot at once);
`kept` (the asked mix, with servers that keep some of the entries their snapshots cut); `skips` (the kept mix, with one server that applies slowly and is offered its leader's snapshots);
servers outside the configuration are drawn dashed.

## Layout

- `src/` — the consensus core. `RaftNode` is a pure state machine; it talks to the world
  only through `Host` (`send`, `setTimer`, `persist`, `sync`, `apply`, `applyPause`, `snapshot`, `restore`, `readReady`, `readRefused`). `persist` takes a `PersistRecord` of what changed (term and vote, snapshot, log from an index), one write-ahead-log record; `applyRecord` folds records back into the state a restarting node reads. `KvStore` is the demo state machine.
- `sim/` — event queue, network, lossy disk, nemesis (random faults and crashes), client workload,
  invariant checkers, linearizability checker, simulator, and the soak scenario with its fault profiles.
  `recording.ts` records a node's inputs, its host's answers and its outputs as JSON lines, and
  replays them into a fresh node that must reproduce every output (for the Python port).
- `test/` — `node:test` suites; `test/regressions/seeds.json` holds seeds that once failed.
- `scripts/` — soak runner, replay, recorder, and the visualizer's build and server.
- `python/` — the core ported to Python (`raft` package), tested by replaying recordings of this one,
  and a server for it: TCP transport, log on disk, timers (`python/README.md`).
- `viz/` — the visualizer page (`index.html`, `app.js`); `npm run viz` inlines the simulator into it.
- `site/` — the site for raft.casazium.com: `scripts/build-site.ts` makes it from the guides in `python/` and the visualizer, and
  `site/Dockerfile` serves it over HTTP on port 80 (in Coolify: base directory `/`, Dockerfile location `/site/Dockerfile`; DECISIONS.md, "A site"). Its look and its fonts
  (IBM Plex, OFL 1.1, `site/fonts/`) are casazium.com's.

## Status

| Phase | State |
| --- | --- |
| 1. Election | Done: election safety checked after every event |
| 2. Replication | Done: log matching, leader completeness, state machine safety, replica convergence, no lost writes |
| 3. Persistence | Done: state synced before every send; disks lose unsynced writes on power failure; whole-cluster blackouts |
| 4. Snapshots | Done: log compaction and InstallSnapshot, sent in pieces (figure 13); every snapshot checked against the committed log; lagging nodes catch up from snapshots |

| Extra | State |
| --- | --- |
| Soak runs that save failing seeds | Done: `npm run soak -- --save` |
| Planted bugs | Done: each invariant has a bug it catches, plus controls |
| Linearizability check | Done: every soak's client history of reads and writes is checked per key |
| Client sessions | Done: clients retry until answered; the state machine drops repeats by (client, seq) |
| ReadIndex reads | Done: reads skip the log; a new leader commits a no-op first; every read checked for freshness |
| Membership changes | Done: one server at a time (dissertation chapter 4); `membership` soak profile with spares |
| PreVote and CheckQuorum | Done, on by default: a server that cannot win leaves terms alone; a leader that has lost its majority steps down, checked against message deliveries |
| Lease reads | Done: `lease` profile, clocks 20% fast or slow; a leader serves reads with no round trip while a majority's promise not to vote holds, each server saying how long that is; every lease checked against every newer leader |
| Catching up new servers | Done: `catchup` profile; `addServer` replicates to the newcomer as a non-voter in rounds and adds it after a round shorter than an election timeout, or gives up |
| Leadership transfer | Done: `transfer` profile; TimeoutNow after the target catches up, flagged votes past the 4.2.3 rule, and the lease ended for the rest of the term once TimeoutNow is sent |
| Follower reads | Done: `follower` profile; a follower asks the leader for a read index (ReadIndex steps 1–3 on the leader), then waits to apply that far and serves from its own state machine |
| In-flight messages across cuts | Done: `inflight` profile; a cut stops what is sent while it stands, but not what was already on the way. Random seeds then find `readStaleAcks` with PreVote and CheckQuorum on |
| Load model | Done: `SimOptions.load` gives messages, client requests and disk syncs a cost, so a server can saturate; off by default |
| Pipelining | Done, on by default: the leader sends each entry once and followers hold requests that arrive early (dissertation 10.2.2), once they have matched that leader; `pipeline: false` sends from `nextIndex` until a reply moves it, as before |
| Shared read rounds | Done, on by default: a read that arrives while a leadership-check round is unanswered waits for the next round, so at most one is in flight (dissertation 6.4); `shareReadRounds: false` sends a round per read |
| Batching | Done; off by default in `RaftConfig`, on by default in the simulator: `batch: true` holds a server's sends until the host ends the batch, then sends one AppendEntries per peer, syncs once and releases everything (dissertation 10.2.2); the simulator ends a batch when a busy server's inbox empties |
| Recorder | Done, for the Python port (`PYTHON_PORT.md` phase 3): `recordNodes` records every node incarnation at its boundary, and a replayer reproduces each one exactly; `npm run test:replay` replays every simulator the tests make |
| Python core | Done (`PYTHON_PORT.md` phase 4): `python/raft_kv` ports `types`, `rng` and `node`, planted bugs included, and replays every recording tried of the TypeScript node byte for byte (20 seeds of each profile, every planted-bug run in the test suite) |
| Python host | Done (`PYTHON_PORT.md` phase 5): `raft_kv.server.Server` runs the node over TCP with a log and checkpoints on disk, tested with clusters on localhost |
| Python application API | Done (`PYTHON_PORT.md` phase 6): any state machine behind replicated client sessions; `raft_kv.client.Client` finds the leader, retries, and gets each command applied once |
| Python real-process tests | Done (`PYTHON_PORT.md` phase 7): three server processes killed, paused, power-cut and partitioned through a proxy, with client histories checked for linearizability |
| Python package | Done (`PYTHON_PORT.md` phase 8): `raft-kv` (import `raft_kv`), MIT, Python 3.11+, `mypy --strict` clean; sdist and wheel built and tested, not uploaded |
| Browser visualizer | Done: `npm run viz` |
