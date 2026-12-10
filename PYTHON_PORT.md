# Python port: scope

Status: done. Phases 2-8 are done (phase 8 in the commit that changed this line): the core is ported to `python/` and replays every recording tried, runs as a server over TCP with a log on disk, serves remote clients with sessions, is tested as real processes under faults, and builds as the typed package `raft-kv` (not uploaded). Written 2026-12-04 against commit f0438a8.

## What exists to port

| Part | Files | Lines | Port? |
| --- | --- | --- | --- |
| Core: the Raft node, its types, the seeded RNG | `src/node.ts`, `src/types.ts`, `src/rng.ts` | 1,768 | Yes: this is the library |
| Demo state machine with client sessions (6.3) | `src/kv.ts` | 116 | Yes, generalized |
| Simulator: network, disk, queue, faults, invariants, linearizability, profiles | `sim/*.ts` | 2,219 | Not at first (see Testing) |
| Tests | `test/*.ts` | 3,393 | Unit tests yes; simulator tests stay in TypeScript |
| Visualizer, scripts | `viz/app.js`, `scripts/*.ts` | 630 | No |

Facts that shape the port, checked in the source:

- `node.ts` imports only `types.ts`. It does no I/O and reads no clock; everything goes through
  the `Host` interface (`send`, `now`, `setTimer`, `persist`, `sync`, `apply`, `snapshot`,
  `restore`, `readReady`).
- Its only randomness is `config.random()` (election timeouts, one read nonce). No
  `Math.random`, no `Date`. So given the same inputs and the same host answers, a node's outputs
  are fully determined.
- `persist()` takes a `PersistRecord` of what changed (term and vote, snapshot, log from an
  index), one write-ahead-log record, and `applyRecord()` folds records into the state a node
  restarts from. Until "Before the port" (DECISIONS.md) it was handed the whole log each time.
- The library API is written down at the top of `RaftNode`; counters are in `stats`, and the
  inspection methods and planted bugs are marked as being for checkers.

## Existing Python options

Checked on GitHub and PyPI today, not from memory:

- **PySyncObj** (`bakwc/PySyncObj`, MIT, 764 stars) is maintained: v0.3.17 released 2026-08-30.
  Its README lists Raft leader election and log replication, log compaction, dynamic membership
  changes, zero-downtime deploys, encryption, and an embeddable event loop. It does **not**
  list PreVote, CheckQuorum, linearizable reads (ReadIndex or leases), leadership transfer,
  catch-up before voting, or client sessions. Its README example reads state with an
  undecorated local method, which would not be a linearizable read. I read its README and file
  list only, not its source, so "not listed" is not "absent".
- **rraft-py** (`lablup/rraft-py`, Apache-2.0) binds tikv's `raft-rs`. Last push and PyPI
  release 0.2.27: 2023-11-24.
- **consensual** (`lycantropos/consensual`): last push 2022-03-18.

So the port is worth doing only if you want what this code has and PySyncObj does not list:
linearizable reads, the dissertation's liveness and availability extensions, and the simulator
evidence behind them. If the need is "replicate a Python object across three servers", try
PySyncObj first.

## Testing: record in TypeScript, replay in Python

The risk in any port is losing what makes this code trustworthy, which is the gated seeds and
the planted bugs. Re-porting the 2,219-line simulator would cost the most and still prove only
that a second simulator agrees with itself. The determinism above allows something stronger and
cheaper:

1. In the TypeScript simulator, record every call into each node (`start`, `onMessage`,
   `onTimer`, `propose`, `read`, `changeConfig`, `addServer`, `transferLeadership`, `endBatch`,
   and `holdsLease`, which reads the clock) together with what the host answered (`now()`,
   `random()`, `snapshot()`), and every call the node made out.
2. Replay each node's inputs into the Python node, answering from the recording, and require
   **exactly** the same outgoing calls in the same order.

Every recorded seed then becomes an exact equivalence test, including the seeds that catch
planted bugs (the planted-bug switches get ported too, so the bugs must reproduce identically).
It needs a recorder in the simulator (small, TypeScript side) and a replayer in Python, and no
socket or subprocess per event.

Built (phase 3): `sim/recording.ts`, format and measurements in DECISIONS.md, "Recorder".
Measured over seeds 1-20 of each profile: 0.9-7.7 MB of JSON lines per seed, 0.05-0.3 MB
gzipped. A 10,000-seed profile would be 9-77 GB raw and 0.5-3 GB gzipped, extrapolated, not
recorded. `npm run record -- --seeds N --out DIR` writes them.

Hazards for exact equivalence, all visible in the source: JavaScript numbers are doubles
(Python `int` is exact, so index arithmetic matches but anything mixing floats must stay
float); `Math.floor`, `%` and integer division on negatives; `rng.ts` uses 32-bit integer
arithmetic that Python must mask by hand; `toString(36)` for the read nonce; sort comparators;
`Map`/`Set` iteration order (Python `dict` keeps insertion order too, but deleting during
iteration differs).

## Phases

1. **Decide** against PySyncObj (above). Everything below assumes the port goes ahead.
2. **Done: storage records, the API split, and batching on in the simulator** (DECISIONS.md,
   "Before the port"). Recordings will capture batched runs with incremental storage, the shape
   the Python host will use. Moving to records changed few runs; two pinned seeds moved.
3. **Done: recorder** in the simulator (`sim/recording.ts`), a TypeScript replayer that proves
   recordings complete, `npm run record` for profile recordings and `RECORD_DIR=...
   npm run test:replay` for the planted-bug runs (DECISIONS.md, "Recorder").
4. **Done: port the core**: `types`, `rng`, `node`, planted bugs included, as a pure Python
   package with no I/O (`python/raft_kv`). Every recording made so far replays exactly: 20 seeds of each
   profile and all 28,962 planted-bug incarnations from the test suite (DECISIONS.md, "Python
   core").
5. **Done: production host** for Python (`python/raft_kv/storage.py`, `wire.py`, `transport.py`,
   `server.py`; DECISIONS.md, "Python host"): asyncio TCP with a checked wire format; a log file
   synced with `F_FULLFSYNC`/`fsync`, with sync marks, and checkpoints by atomic replace; timers on
   the loop's monotonic clock; the batch loop. Server ids mapped to addresses. Client calls are
   in-process only (phase 6 added remote clients). Left for later: chunked InstallSnapshot for
   snapshots over the frame limit (done 2026-12-05, in both nodes: DECISIONS.md, "Snapshots in
   pieces").
6. **Done: application API** (`python/raft_kv/session.py`, `errors.py`, `client.py`; DECISIONS.md,
   "Application API"): any state machine behind a replicated session table (from `kv.ts`), with
   ids handed out by the log; a client protocol on the servers' port; a client that finds the
   leader, retries, and gets each command applied once. Snapshot resends are limited in the
   transport rather than chunked, so the node and replay are unchanged. (Chunked since 2026-12-05.)
7. **Done: real-process tests** (`python/tests/test_processes.py`, `cluster.py`, `kv_server.py`;
   `python/raft_kv/linearizability.py`; DECISIONS.md, "Real-process tests"): three server processes
   on one machine, killed, paused, restarted, partitioned through a proxy, and power-cut (a sync
   journal says what survives), with the linearizability checker, ported, run on the client
   history.
8. **Done: package** (`python/pyproject.toml`; DECISIONS.md, "Packaging"): `raft-kv` on PyPI,
   imported as `raft_kv` (`raft` was taken), MIT; `mypy --strict` clean over the package and tests;
   Python 3.11 or newer. The sdist and wheel are built and tested; uploading is left to the owner.

Coverage of the package is measured (`npm run coverage:python`; DECISIONS.md, "Measured
coverage"): 99.4% of statements and branches together, from 94.9% before; 99.83% since
DECISIONS.md, "Race paths, reached directly".

## What stays out at first

The simulator, visualizer and soak scripts stay in TypeScript and keep being the place a protocol
change is tested. Lease reads ship off by default, as now: they rely on a bound on clock drift
that the operator has to state.

## Open questions for you

- Is PySyncObj enough for the application you have in mind?
- Python version floor, and asyncio or threads? Phase 5 chose asyncio, and uses
  `asyncio.timeout()`, which is new in 3.11, because 3.11's `wait_for` can drop a cancellation
  (DECISIONS.md, "Python host"). So 3.11 is now a real floor for the server; tested on 3.11 and
  3.15, the two installed here.
- Does a protocol change land in TypeScript first and get ported, or does Python become the
  main copy? Recording and replay only work while TypeScript stays the reference.

## Not estimated

How long phases 6-7 take: not measured. How fast the Python node runs relative to the TypeScript
one, and what three real server processes sustain, were measured on 2026-12-07 (DECISIONS.md,
"Benchmarks", and "The commit index without the walk", "Cheaper checkpoints", "When to snapshot",
"Fewer copies per write" and "Disk I/O off the event loop" for the figures since). The Python node
costs about 13-18 times as much per entry. On one Mac, three processes on localhost committed at
most about 21,000 writes a second with `fsync` (23,000 with the disk I/O on the event loop), and at
most about 6,000 with `F_FULLFSYNC`, both at 256 clients. Leadership changed when both followers'
syncs outlasted the leader's check-quorum window; a held reply now sends a copy promising only what
the disk has, and no point of 12 changed leader since ("A leader that heard from no one"). A held
answer to a snapshot sends one too, and since the leader repeats the piece without its text with
every heartbeat, a copy as often, so followers taking snapshots on slow disks no longer do it ("A
snapshot repeated without its text"; before, a leader depending on one stepped down 3 of 3).
Copies stop once a sync has run past `copy_limit` (5 s), so a follower whose disk hung keeps a
leader in office no longer than that after its first sync since ("A follower whose disk hung"),
and a leader whose own disk hung stops sending past the same limit, so another is elected ("A
leader whose disk hung"). Phase 5's commit rates (DECISIONS.md) are for three servers sharing one
process and one disk, so they say little about a deployment.
