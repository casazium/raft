# Decisions

Settled with the owner on 2026-11-28, before any code was written.

| Question | Decision |
| --- | --- |
| Language | TypeScript on Node |
| Visualizer | Browser, replaying a seed's event trace |
| Scope of Phase 4 | Stop at snapshots; membership changes are out |
| Location | https://github.com/casazium/raft (public since 2026-12-05) |

## Implementation choices

- **No build step.** Node (24+) runs `.ts` files directly by stripping types, so the
  code is limited to erasable syntax (`erasableSyntaxOnly`: no enums, namespaces or
  parameter properties). `tsc` is used only to type-check (`npm run typecheck`).
- **Test runner is `node:test`.** It needs no dependencies; TypeScript and `@types/node`
  are the only dev dependencies.
- **Randomness comes from the configuration, not the host.** The handoff's host interface
  is `send`, `setTimer`, `persist` and `apply` (Phase 3 adds `sync`, Phase 4 `snapshot` and `restore`). Election timeouts also need randomness, so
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

## Phase 4

- **`Host` gains `snapshot()` and `restore(snapshot)`.** The node decides when to compact and
  what the snapshot covers; the state machine supplies and reloads the contents, which stay opaque
  to Raft. A restarted node with a snapshot restores it in `start()` and begins with
  `commitIndex = lastApplied = lastIncludedIndex`.
- **Each node compacts on its own** once `snapshotThreshold` applied entries sit in its log past
  the snapshot (section 7). The soak picks a threshold per seed between 4 and 64, so some runs have
  snapshots constantly in flight and others rarely; `snapshotThreshold: 0` turns compaction off.
- **The snapshot and the shortened log are one `persist()`.** The disk model already writes whole
  states atomically, so a power failure leaves either the old log or the new snapshot, never a
  snapshot without its log or the reverse. (Since "Before the port", `persist()` writes a record
  of what changed rather than a whole state; the snapshot and any log change are still one
  record, landing or lost together.)
- **InstallSnapshot is sent whole**: no `offset`/`done` chunking, as the simulator has no message
  size limit. The reply echoes `lastIncludedIndex` as `matchIndex`, so duplicated and reordered
  replies are safe; figure 13's reply carries only the term. (Since 2026-12-05 it is sent in
  pieces, as figure 13 has it: "Snapshots in pieces" at the end.)
- **A snapshot no newer than the receiver's `commitIndex` is acknowledged and ignored.** Installing
  it would move the state machine and `commitIndex` backwards.
- **Rule 6 resets the state machine too.** Figure 13 replies straight after keeping the log's tail,
  but the entries between `lastApplied` and the snapshot are gone by then, so the state machine is
  reloaded from the snapshot in both cases.
- **AppendEntries that reaches back into a follower's snapshot is trimmed**, not refused: those
  entries are committed, so they already match, and consistency is checked at the snapshot point.
- **The checker validates every snapshot against the committed log.** The simulator's state
  machine stores, in each snapshot, the prefix hash of the entries it had applied. A snapshot must
  sit at a committed index, hash the same as the committed log there, and carry that entry's term.
  The checker's mirror of each log keeps the hashes of compacted entries, so log matching and
  commit agreement still see indices a node has since compacted.
- **Three planted bugs.** `installStaleSnapshot` (caught as commitIndex going backwards),
  `snapshotWrongTerm` (caught by the snapshot check) and `discardLogOnInstall`, which ignores rule 6.
  The last is caught as a **liveness** failure, not a safety one: a late duplicate snapshot wipes
  entries the follower had acknowledged, the leader never moves `nextIndex` back below
  `matchIndex + 1`, and the follower refuses every AppendEntries from then on.

## Linearizability check (first extra)

- **Reads go through the log.** A `get` is a log entry like a write, so it is ordered with every
  write. Figure 2 has no read path; section 8's read-index and lease reads came later (see
  ReadIndex reads and Lease reads), and `reads: 'log'` still runs this way.
- **A client hears back when the node it asked applies the entry it was given**, at that index,
  with that command's id. That is the earliest moment a real server could answer. Responses are
  not delayed by the network: a later response would only widen the window and weaken the check.
- **Three outcomes per operation.** Answered: it has a call and a return. Failed: its index came to
  hold a different entry, and since commands are never re-proposed it can never happen, so it is
  left out. Open: the node crashed, or installed a snapshot past the index, before answering, so
  it may or may not have taken effect. The search may place an open operation anywhere after its
  call, or leave it out.
- **Order is the simulator's event order**, not simulated milliseconds: many events share a
  millisecond, and treating those as concurrent would weaken the check.
- **The algorithm** is Wing & Gong's search with Lowe's memoization of (linearized set, state), as
  in Knossos and Porcupine, run per key, since linearizability is compositional. Before searching,
  open reads and open writes whose value no read ever returned are dropped. Written values are
  unique tokens (`n,`), so such a write is invisible wherever it falls. Without this, every subset
  of unseen open writes is a separate search state, and a 300-operation history timed out.
- **A search that runs out of budget is reported as inconclusive**, never as a pass. The soak test
  requires zero inconclusive histories.
- **Three planted bugs in the service layer**, not in `RaftNode`, so every Raft invariant still holds
  and only the client history can catch them: `localReads` (a node that believes it is leader
  answers reads from its own state machine), `ackOnPlacement` (a write is acknowledged when placed,
  not when committed) and `ackByIndex` (a client is answered when its index is applied, without
  checking whose entry is there). Each is caught under faults, and each is harmless in a
  fault-free control run, which also shows the checker does not flag correct histories.

## Browser visualizer (second extra)

- **The page runs the simulator itself**, not a recorded trace. Showing event k means re-running
  the seed from the start and halting after event k (`SimOptions.haltAtStep`). A run is a pure
  function of its seed, so this is exact, and it takes about 11 ms at event 3,000. Nothing is
  recorded, so any seed, profile or bug can be explored, not just ones exported ahead of time.
- **One self-contained HTML file, no bundler.** `scripts/build-viz.ts` strips types with Node's
  built-in `stripTypeScriptTypes`, rewrites relative imports to bare specifiers, and inlines each
  module as a `data:` URL under an import map. The page works from `file://`; `npm run viz:serve`
  serves the same file for browsers that restrict local pages. Only the viewer itself (`viz/app.js`)
  is plain JavaScript; it uses no dependencies.
- **Hooks added to the simulator for it**, all inert unless used: `haltAtStep` and `SimHalt`,
  `inFlight()` (each queued message with its send and delivery times), `traceSteps` (the event
  number of each trace line, for timeline markers), `soak()`'s `onSim` callback, and
  `SoakResult.violationStep` (the "jump to violation" target).
- **Each direction of a link is its own lane**, so a one-way cut shows as one red lane beside a
  live one, and a message's dot moves along the lane in proportion to its delivery delay.

## Client sessions, retries and dedup (dissertation section 6.3)

- **Clients replace the open-loop workload.** Each client has one operation outstanding, numbered
  by a per-client `seq`, and retries it with the same (client, seq) until a node answers. Default:
  3 clients, 20–100 ms of think time, a 250 ms timeout. Sparse: 1 client, 50–600 ms.
- **Routing.** A client sends to the node it believes is leader. On a rejection it follows the
  rejecting node's `leaderId` hint, or picks a random node if there is none. On a timeout it picks a
  random node, because the one it asked may be partitioned, deposed or down. Retries after a
  rejection or a lost entry wait 10–50 ms. If another entry takes a client's index, that attempt is
  lost and retried at once.
- **Dedup lives in the state machine.** `KvStore` keeps a session per client: the latest seq
  applied and its result. A repeat of that seq returns the stored result without applying. An older
  seq returns nothing, because that client has already moved on. Reads are deduplicated the same
  way: the stored read happened between the operation's call and its answer, so it stays
  linearizable.
- **Sessions are part of the snapshot.** Without them, a replica restored from a snapshot would
  apply a repeat that every other replica skipped.
- **Sessions never expire.** The dissertation discusses expiry; with a few clients per run it is not
  needed, and it would bring its own subtle bugs.
- **Operations are rarely left open now.** A client keeps retrying after faults stop, so an
  operation is open only if the run ends first: 918 of 5.7 million over 10,000 default seeds,
  against 102,962 of 1.5 million under the old fire-and-forget workload. `propose()` remains as a single,
  unretried request for tests and the soak's barrier.
- **Two planted state-machine bugs.** `noDedup` applies every copy of a retried command; it is
  caught by linearizability, because a retried append shows up twice. `sessionsNotInSnapshot`
  leaves sessions out of snapshots; it is caught as replica divergence. Both are harmless in
  fault-free runs, where nothing is retried.
- **Seeds moved.** The client model changes every run, so first-catch seeds changed: figure 8 is
  sparse 438, stale votes sparse 36 (default 423), forgotten vote sparse 43, discardLogOnInstall
  default 23. `ackByIndex` is caught only under default, because sparse has one client, so the
  entry at a client's index is always one of its own attempts.

## ReadIndex reads (dissertation section 6.4)

- **Client reads skip the log.** `RaftNode.read(token)` registers a read on the leader. It is
  served when three things hold, and then `Host.readReady(token)` fires and the simulator answers
  from that node's store:
  1. The leader has committed an entry of its own term. Its commitIndex then becomes the read's
     index.
  2. A majority has answered a heartbeat round sent after the read arrived.
  3. The state machine has applied the read's index.

  A read on a non-leader is refused, and the client follows the leader hint. A leader that steps
  down drops its waiting reads, and their clients time out and retry. Reads are not given
  sessions: a repeated read is just a new read.
- **Rounds, not timing.** `AppendEntries` and `InstallSnapshot` carry a `round`, and the replies
  echo it. A read registered in round r needs replies to round r or later from a majority,
  counting the leader. Each read starts a round and sends it at once. No clock or lease is
  involved, so clock drift cannot break it.
- **A follower echoes the round only when it accepts the sender as leader.** A rejection for a
  stale term echoes 0. This was a real bug in the first version, found by the read freshness check
  on default seed 23 (a `lazySync` control run, with no power failures):
  - Node 0 had led an earlier term (below 7) and was leader again in term 8.
  - A follower rejected a delayed request from that earlier leadership. The rejection carried the
    follower's term, 8, and echoed the old round, 139.
  - Node 0 was only at round 95 in term 8, so it counted that reply as confirming its rounds.
  - Node 0 was then cut off with one follower, and it served a read 31 indices stale.

  A unit test pins the fix. `readStaleAcks` plants a broader version on the leader's side: it
  ignores the echoed round altogether, so any reply in the term counts.
- **A new leader appends an empty entry (section 8).** Without it, a leader serves no reads until a
  client write commits in its term. Nothing else changes, but the no-op all but closes the window
  the figure 8 bug needs. Measured: with the no-op, `commitOldTermEntries` survives 3,000 sparse
  seeds, and `forgetVoteOnRestart` survives 2,000.
- **The old mode is still runnable, and still tested.** The rules those two bugs break must hold
  without the no-op. `RaftConfig.noopOnElection` and `SimOptions.reads` (`'readIndex'` or `'log'`)
  bring back the pre-ReadIndex behaviour. With both set to the old values, the figure 8 and
  forgotten-vote tests run and catch their bugs at the same seeds as before: sparse 438 and sparse
  43. (Both moved again with membership changes; see that section.) The visualizer has a Reads control and `reads=log` in the hash; replay takes `--reads log`.
  The replication and snapshot unit tests pin log indices, so they turn the no-op off.
- **A read freshness check, in the simulator.** When a read is registered, the simulator records
  the highest index any node has ever applied or restored, which is the highest index ever
  committed. When the read is served, the serving node must have applied at least that far, or the
  run fails with `read freshness`.
  - The check is sound: a write a client heard back about before reading was committed before the
    read arrived.
  - The check is stricter than linearizability, which only notices a stale read when a missed write
    changed the value.
  - The floor deliberately does not use the nodes' own commitIndex. A restart resets that to the
    snapshot. The first version used it, and let `readBeforeTermCommit` at default seed 15 reach the
    linearizability check instead.
- **Three planted ReadIndex bugs, all caught by read freshness, all clean in 50 fault-free seeds.**
  - `readBeforeTermCommit` skips condition 1: caught at default 15 and sparse 5.
  - `readWithoutQuorum` skips condition 2: caught at default 26 and sparse 1.
  - `readStaleAcks` counts any reply in the term as confirming every round: caught at default 852,
    and not in 2,000 sparse seeds. Its test checks that one seed rather than searching.

  Condition 3 has no planted bug here: on a leader, lastApplied always equals commitIndex, so
  skipping the wait changes nothing. It matters only for follower reads, added later, where
  `followerSkipsApplyWait` plants it (see Follower reads).
- **A pre-existing simulator bug, fixed.** In a one-node cluster, `propose()` commits and applies
  before it returns, but the simulator registered the client's waiter afterwards. The write was
  never answered, and the client retried it forever. Waiters are now registered at the index the
  leader is about to use. Multi-node runs never apply inside `propose()`, and the 1,000-seed soak
  counts were identical before and after the fix.
- **Seeds moved again**, because reads no longer add entries:
  - Stale votes: sparse 7, default 59.
  - `discardLogOnInstall`: default 122.
  - `noDedup`: sparse 12, still default 1.
  - `sessionsNotInSnapshot`: default 16, sparse 82.
  - `ackByIndex`: default 195.
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Default: 5,689,051 client operations, 1,893,739 reads answered, 1,892 never answered, 248 s
    (was 312 s).
  - Sparse: 321,294 operations, 102,940 reads, 1,594 never answered, 50 s.

## Membership changes (dissertation chapter 4)

- **One server at a time (section 4.1), not joint consensus.** Any two configurations that differ
  by one server have overlapping majorities, so no intermediate configuration is needed.
  `RaftNode.changeConfig(voters)` places a configuration entry, `{config: [...]}`, holding the full
  set of voters.
- **A server uses the latest configuration in its log, committed or not,** from the moment it
  appends it. If the entry is overwritten, the server goes back to the previous one. Snapshots carry
  the configuration in effect at their last index (`Snapshot.config`), so it survives compaction and
  restarts. The bootstrap configuration is `RaftConfig.initialVoters`, the same on every server.
  There is no new persistent field: the configuration is derived from the log and the snapshot.
- **A leader refuses a change unless all of these hold:**
  - it has committed an entry of its own term;
  - no earlier change is still uncommitted;
  - the request adds or removes exactly one server, and that server exists.

  The first rule is the fix from Ongaro's 2015 raft-dev errata. The planted bug that drops it
  (`changeBeforeTermCommit`) reproduces the errata failure, traced at seed 2093 (the seed before
  PreVote; it is 1787 now, the same scenario, traced in the PreVote section):
  1. Leader 1 (term 1), cut off with a minority, places {0,1,2,3,5} at index 6, removing 4. That
     entry never commits.
  2. Leader 5 (term 3) places {1,2,3,4,5} at index 6, removing 0, before committing anything of its
     own term, and commits it.
  3. Leader 1 wins term 9 on its own uncommitted configuration and lacks index 6.
- **Removing the leader (section 4.2.2).** A leader not in its own latest configuration keeps
  replicating, but no longer counts itself toward a majority. It steps down once the change commits.
- **Who takes part.** Votes are counted from, and RequestVote and AppendEntries sent to, voters of
  the sender's current configuration only. A server outside its own configuration never starts an
  election: it is either a spare not yet added or a server that knows it was removed.
- **Removed servers that do not know they were removed (section 4.2.3).** Such a server stops
  hearing from the leader and starts elections with ever higher terms. While a follower has heard
  from a leader within the minimum election timeout, and while a node is leader, it ignores a
  RequestVote with a newer term: it does not adopt the term or grant the vote. The node has no
  clock, so this is a third timer kind, `contact`.
- **That rule changes every profile, not only membership.** There are about 10% fewer elected terms
  (6,962 to 6,290 over 1,000 default seeds), which closes windows some planted bugs need:
  - The figure 8 bug moved from sparse 438 to sparse 9863, and the forgotten vote from 43 to 152
    (both with the no-op off). The figure 8 test checks that single seed, plus a control on the
    same seed, because a search would take about 50 seconds.
  - Stale votes moved to sparse 353 (default 1000), and `discardLogOnInstall` to default 27.
  - PreVote and CheckQuorum moved all of these again; the current seeds are in that section.
- **New servers catch up from the snapshot or the log, with no separate learner phase.** The
  dissertation recommends catching a new server up before it votes, to protect availability, not
  safety. Over 100 membership seeds, 133 newly added servers caught up by InstallSnapshot.
- **The `membership` soak profile.** Default traffic, plus two spare servers, plus a fault that asks
  the leader to add or remove a server, keeping at least three voters. A quarter of those requests
  change two servers at once, which a correct leader refuses. Default and sparse keep a fixed
  configuration. Settling and the replica comparison use the final configuration's voters: a
  removed server is no longer replicated to and can stay behind forever. In 100 seeds:
  - 294 changes were placed, 32 of them a leader removing itself.
  - 79 two-server requests were refused.
- **Four planted bugs.** The first three are found by searching the membership profile from seed 1.
  Seeds below are as measured before PreVote and CheckQuorum, which moved all of them (see that
  section).
  Each has a control matched to it, because the last two need no fault at all:

  | Bug | Caught | Control |
  | --- | --- | --- |
  | `multiServerChange`: two-server changes | seed 224, state machine safety | clean in 50 runs where membership changes are the only fault |
  | `snapshotDropsConfig`: snapshots carry the initial configuration | seed 6, leader completeness | clean in 50 runs with snapshots off |
  | `countNonVoterVotes`: votes from any server count | seed 1, leader completeness | clean in 50 default runs, where every server votes |
  | `changeBeforeTermCommit` | see below | same seed without the bug is clean |

  `changeBeforeTermCommit` was not caught in 2,000 membership seeds, nor in 3,000 with the no-op off.
  It was caught at seed 2093 with faults every 30–300 ms, sparse writes and the no-op off; that
  seed was its test until PreVote moved it to 1787.
- **Visualizer:**
  - Servers outside the current configuration are dashed and labelled "not a voter".
  - Configuration entries are outlined in the log.
  - The stats show the voters, and the timeline marks each change placed.
  - New examples: Membership changes (seed 32 then: seven changes, ending with voters {0,1,4,5,6};
    since PreVote it is seed 15, six changes ending with {1,2,3,5,6}), Two
    servers at once, and Votes from non-voters.
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Membership: 27,304 configuration changes placed. 9,041 runs ended with voters other than the
    initial five. 5,684,603 client operations; 266 s.
  - Default: 243 s. Sparse: 49 s.

## PreVote and CheckQuorum (dissertation sections 9.6 and 6.2)

- **Both are on by default** (`RaftConfig.preVote`, `RaftConfig.checkQuorum`; `SimOptions` passes
  them through). Turning both off reproduces the earlier behaviour exactly: 6,290 elected terms over
  1,000 default seeds, the figure recorded when the 4.2.3 rule went in.
- **PreVote.** When its election timer runs out, a voter first sends `RequestVote` with
  `preVote: true` for the next term, without moving to it: no term change, no vote, nothing written
  to disk. A voter grants a pre-vote when the term is newer than its own, the candidate's log is at
  least as up to date, it is not leader, and it has not heard from a leader within the minimum
  election timeout. Granting changes nothing on the voter either, not even its election timer.
  Only a majority of grants starts the real election. Details:
  - A grant carries the term it was asked about, so a grant left over from an earlier pre-vote does
    not count. A refusal carries the refuser's term, which the candidate adopts if newer, as with
    any reply.
  - The node keeps its role while asking, so a candidate whose election split stays a candidate.
    `NodeView.preVoting` shows it; the visualizer labels the node and draws pre-votes as hollow
    dots.
  - The 4.2.3 rule stays as it is. PreVote stops a server that cannot win from raising its term,
    but a real `RequestVote` with a newer term still reaches a server in contact with a leader
    after a successful pre-vote on the other side of a partition.
- **CheckQuorum.** A leader arms a fourth timer kind, `quorum`, every `electionTimeoutMinMs`. At
  each, it steps down (keeping its term) unless a majority of its current configuration, itself
  included if a voter, has replied in its term since the previous check. Any `AppendEntriesReply`
  or `InstallSnapshotReply` in its term counts, success or not.
- **Checked from outside.** A new invariant, "stale leader", is computed from message deliveries
  rather than the node's own record. A node that has led for more than 2 x `electionTimeoutMinMs`,
  since taking office or since its configuration last changed, must have had replies delivered in
  its term from a majority within the last 2 x `electionTimeoutMinMs`. A check that passes counts
  only replies since the previous one, so none can be older. Off when `checkQuorum` is off.
- **Measured over 1,000 seeds per profile:**

  | Profile | Mode | Elected terms | Mean final term | Committed writes |
  | --- | --- | --- | --- | --- |
  | default | neither | 6,290 | 47.8 | 370,783 |
  | default | PreVote only | 4,073 | 6.0 | 389,701 |
  | default | CheckQuorum only | 6,870 | 52.0 | 371,419 |
  | default | both | 4,702 | 7.2 | 388,178 |
  | sparse | neither | 13,747 | 72.9 | 20,649 |
  | sparse | both | 10,497 | 19.4 | 21,136 |

  PreVote removes about a third of elections and nearly all of the term inflation. CheckQuorum adds
  some back, since a cut-off leader now steps down instead of waiting for the heal.
- **Three planted bugs:**

  | Bug | Caught | Control |
  | --- | --- | --- |
  | `preVoteElects`: a majority of pre-votes taken as an election win | default seed 3, election safety: pre-votes are not exclusive, so two servers can both collect a majority for term 1 | same seed clean without the bug |
  | `checkQuorumNeverResets`: replies never forgotten | default seed 1, stale leader | same seed clean; with `checkQuorum` off, 50 default seeds are clean (the invariant is not applied) |
  | `preVoteBumpsTerm`: the term raised when the pre-vote starts | breaks no safety rule (300 default seeds clean); caught by the disruption test below | — |

- **The disruption test.** Isolate one follower for two seconds, then heal. With PreVote the leader
  keeps its leadership and term in 20 of 20 seeds. Without PreVote, and with `preVoteBumpsTerm`, it
  is deposed in 20 of 20: the reconnected follower's raised term comes back in its reply to the
  next `AppendEntries`. The 4.2.3 rule does not help there, since that is a reply, not a vote
  request.
- **Two older tests now assert the opposite and stay as controls with `checkQuorum: false`:** an
  isolated leader leads on until the heal, and a leader that can send but not hear holds its term.
  With CheckQuorum, the first steps down within 2 x `electionTimeoutMinMs` and its term never moves
  while alone. The second steps down while the others elect a new leader, and its pre-votes,
  refused by servers in contact with that leader, leave its term where it was.
- **Planted bugs move again, because there are fewer elections.** Re-measured every one:
  - Figure 8: sparse seed 18018 (from 9863), traced. Leader 1 (term 10) commits index 10, a term-1
    entry, by counting replicas. Node 3 holds a term-4 entry at index 10 and wins term 11 without
    it. About 90 seconds of searching, so the test checks that seed and a control. The
    visualizer's example runs in `reads=log` mode, where the first catch is seed 833: leader 0
    (term 8) commits a term-6 entry at index 9, and node 4, holding a term-7 entry there, wins
    term 9.
  - Forgotten vote: sparse seed 9638 in the pre-ReadIndex mode (from 152), about a minute of
    searching, so also a fixed seed with a control.
  - `changeBeforeTermCommit`: seed 1787 (from 2093), traced, and the same errata scenario.
    1. Leader 4 (term 4), isolated, places {0,1,2,4,5} at index 13. That entry never commits.
    2. Leader 1 (term 5), before committing anything of its own term, places {0,1,4} at index 13
       and commits it. Entries through 16 commit in term 6.
    3. A partition leaves 4 with 2, 3, 5 and 6. Node 4 wins term 7 on its uncommitted
       configuration (votes from 2 and 5) and lacks index 16.
  - Stale votes: sparse 1045 (from 353), none in 2,000 default seeds. `discardLogOnInstall`:
    default 54, which never settles (from 27). `multiServerChange`: membership 575 (from 224).
    `snapshotDropsConfig` 11 (from 6). `countNonVoterVotes` 4 (from 1). `readWithoutQuorum`:
    default 374, sparse 457. Each is still found by searching from seed 1, as before.
  - `readStaleAcks` is no longer found by random seeds with both features on: none in 16,000
    default seeds, 30,000 sparse, 6,000 with faults every 30–300 ms, or 8,000 membership. With
    both off, seed 852 still catches it, so its test runs there in that mode, with a control on the
    same seed. `npm run replay -- 852 --bug readStaleAcks --classic` shows it. **Explained later,
    and CheckQuorum is the cause:**
    - Measured over 10,000 default seeds per mode:

      | PreVote | CheckQuorum | Caught |
      | --- | --- | --- |
      | off | off | 4 (seeds 417, 852, 2036, 9665) |
      | on | off | 1 (5552) |
      | off | on | 0 |
      | on | on | 0 |

      One against four is too few to say PreVote matters. Zero against four is unlikely by chance
      (about 2% under Poisson), and both on adds 16,000 more empty seeds. The earlier line here
      said "with either feature alone, none in 3,000 default"; at four in 10,000 that was expected
      either way and showed nothing.
    - Every one of the five catches has the same shape: a leader is cut off with a minority, the
      other side elects and commits, then the cut heals or changes, and a reply sent before the cut
      reaches the old leader before anything of the new term does. The bug counts it as answering
      the current round. At 852: the cut is at 993 ms, the heal at 1,247, and node 3's round-5
      reply arrives at 1,272. The cut lasted 254 to 740 ms in the five.
    - **Why CheckQuorum stops it.** The simulator checks a cut when a message is delivered, so a
      cut drops replies still in flight. Without CheckQuorum a cut-off leader stays leader until it
      hears the new term, so after any heal one slow reply is enough. With CheckQuorum it steps
      down at the first check whose interval lies entirely after the cut, within 300 ms, and
      nothing can reach it across the cut to keep it in office. By then the other side has only
      just elected: an election timeout of 150–300 ms, then PreVote, the vote and the no-op.
    - **Still reachable, scripted.** A cut that leaves two servers' links into the leader up, and
      their last replies before it on the slow path, 200 and 300 ms. The first arrives in time for
      the leader's next check and keeps it in office for another 150 ms. A new leader commits in
      that time, a client reads on the old one, and the second reply confirms the read. Seed 13,
      a test, with a control on the same run. Over seeds 1–20: one slow reply, 0 of 920 delays;
      two, 1 of 3,800; three, 0 of 4,380. So the gap was in what the random faults produce, not
      a fix. Closed later: see In-flight messages across cuts.
  - The visualizer's examples were re-pointed at these seeds and each one checked to show its bug.
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Default: 47,345 elected terms (62,952 before), 3,875,766 committed writes; 282 s.
  - Sparse: 105,420 elected terms (138,499 before); 56 s.
  - Membership: 26,301 configuration changes placed, 9,036 runs ended with other voters; 300 s.

## Lease reads and clock drift (dissertation section 6.4.1)

- **Clocks.** `Host.now()` is a node's local clock, and its timers run on the same clock. In the
  simulator, `clockDrift: d` gives each node a rate in [1 - d, 1 + d] of real time and an offset of
  its own. Timer delays are rounded up to whole ms of real time, so a timer is never early.
  `clockSpread: 'extremes'` puts every clock at exactly 1 - d or 1 + d, the worst case the bound
  allows. The clock stream is forked after every other random stream, so runs without drift are
  exactly what they were (300 default seeds: identical counts).
- **The lease.** With `reads: 'lease'` (`RaftConfig.leaseReads`), every heartbeat starts a
  leadership-check round, and the leader records the local time it sent each one. Say a majority
  has answered round r, sent at local time s. The lease runs to s + min x (1 - d) / (1 + d), where
  min is `electionTimeoutMinMs` and d is `RaftConfig.maxClockDrift`. (Each follower's own, since
  "Leases sized by what each server promised".)
  - **Why that bound.** Each server that answered got the round after s. It then refuses any newer
    vote request for min of its own clock (the 4.2.3 rule), which is at least min / (1 + d) of real
    time. (Not quite: it could grant one of a term it had already moved to. Fixed in "Leases sized
    by what each server promised".) The leader's clock may run up to (1 + d) / (1 - d) faster relative to that.
  - **Why it is safe.** Any majority that elects someone else includes one of those servers, so no
    newer leader exists before the lease ends.
  - **Serving.** A read that arrives during the lease, once this leader has committed an entry of
    its term, takes commitIndex with no round trip. Otherwise it falls back to ReadIndex.
- **A correction to what I said when proposing this:** the lease does not rest on CheckQuorum. It
  rests on the 4.2.3 rule, which already existed, and on one new rule.
- **The new rule: a restart counts as contact.** With leases on, a server that starts up refuses
  newer vote requests for a minimum election timeout, as if it had just heard from a leader. A
  crash otherwise erases the promise a lease counts on. This delays nothing measurable in healthy
  runs: median first election 210 ms without leases and 215 ms with them, worst case 430 ms both,
  over 200 seeds.
- **A configuration change ends the lease** until a round sent after it is answered. This is
  conservative and probably unneeded:
  - The lease majority is recomputed over the current voters at every read.
  - A new leader holds every committed entry, so its configuration is within one change of this
    one, and the majorities overlap.

  That argument is mine and unchecked beyond measurement. A planted bug that dropped the rule went
  uncaught in 14,000 seeds, so it was removed rather than kept as a bug that cannot fail.
- **A new invariant, "lease overlap."** While a node holds a lease, no node may lead a newer term.
  It is checked at every event against `RaftNode.holdsLease()`. The read freshness check alone
  caught none of the lease bugs in 3,000 seeds: it needs a new leader, a write committed and
  applied, and a read on the old leader, all inside the window. The overlap check needs only the
  election.
- **A new fault, `bounce`:** a crash and immediate restart, so a server can come back inside a
  lease it helped grant.
- **The `lease` profile.** Lease reads, every clock 20% fast or slow, membership changes and
  bounces.
- **Three planted bugs:**

  | Bug | Caught | Control |
  | --- | --- | --- |
  | `leaseIgnoresDrift`: lease = the full min | lease profile seed 2068, lease overlap | same seed clean |
  | `leaseFromReply`: lease counted from reply arrival | seed 2586 with uniform clocks and faults every 30–300 ms; none in 4,000 lease-profile seeds | same seed clean |
  | `noContactOnStart`: a restarted server votes at once | scripted: 6 of 20 seeds | the same 20 runs clean without it |

  - **`leaseIgnoresDrift`,** traced at seed 1670 of a harsher mix:
    1. Leader 0 (clock 0.8) sends round 29 at 2,027 ms. Node 4 (clock 1.2) answers it, and leader
       0 is isolated at 2,070.
    2. Node 4's promise ends near 2,175.
    3. Node 5 wins term 2 at 2,211 with node 4's vote.

    The correct lease ended at 2,152; the planted one runs to about 2,214. With uniform rather than
    extreme clocks it was not found in 3,000 seeds, because the slow leader and fast followers it
    needs are rare.
  - **`leaseFromReply`,** traced: leader 3's confirmed round advanced on replies delivered late. The
    planted lease restarted from their arrival, and node 0 won term 7 inside it.
  - **`noContactOnStart`.** Random faults never lined it up, in 8,000 seeds of the harshest mix. The
    script runs three servers:
    1. Cut one follower off until it is pre-voting on its own timer.
    2. Isolate the leader, and restart the other follower in the same instant.
    3. The cut-off follower asks the restarted one for its vote inside the lease.
  - **Unit tests** cover the lease bound, the fallback, the term-commit rule, the configuration
    rule and the restart rule.
- **A bug in my own invariant, found by the bug-free control.** With extreme clocks, CheckQuorum's
  stale-leader window used the unrounded 2 x 150 / 0.8 = 375 ms. A leader's check period is
  `ceil(150 / 0.8)` = 188 ms of real time, so a reply counted at one check can be 376 ms old just
  before the next one. Seed 2445 failed on that. The window is now two rounded periods. The node
  was right; the check was 1 ms too strict.
- **Default, sparse and membership are untouched.** No drift, no leases, no bounce, so their runs
  and pinned seeds are the same as before.
- **Visualizer:**
  - Each node shows its clock rate when drift is on, and a leader shows "lease" while it holds one.
  - The bug list adds the three lease bugs.
  - The new example is "Lease ignores drift" (seed 2068).
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Lease: 2,042,063 of the 2,146,016 reads answered were taken on a lease (95%). 23,420
    configuration changes; 84,860 crashes, bounces included; 312 s.
  - Default, sparse and membership: identical counts to the previous gate (default 87,238,658
    events, 47,345 elected terms), confirming those runs are unchanged.

## Leadership transfer (dissertation section 3.10)

- **What the dissertation says,** checked against the PDF (`ongardie/dissertation`, `stanford.pdf`,
  text extracted with pdftotext):
  - §3.10 lists three steps, quoted whole: "1. The prior leader stops accepting new client
    requests. 2. The prior leader fully updates the target server's log to match its own, using the
    normal log replication mechanism described in Section 3.5. 3. The prior leader sends a
    TimeoutNow request to the target server." On failure: "If leadership transfer does not complete
    after about an election timeout, the prior leader aborts the transfer and resumes accepting
    client requests."
  - §4.2.3 says its rule against disruptive servers conflicts with this, and that a transfer's
    RequestVote "can include a special flag to indicate this behavior".
  - §3.10 also says "we have not currently implemented or evaluated this leadership transfer
    approach", and argues safety by noting that TimeoutNow "is equivalent to the target server's
    clock jumping forwards quickly, which is safe". That holds for the log. It does not hold for a
    lease, which is only sound because clocks do not jump. The lease rules below are mine.
- **How it works here:**
  - `transferLeadership(target)` is refused unless this node leads, no transfer is under way, and
    the target is another voter of the current configuration.
  - While it runs, `propose` and `changeConfig` return null. Reads still work.
  - Once the target's `matchIndex` reaches the end of the leader's log, the leader sends one
    `TimeoutNow`. The target, if the message is from its current term, starts a real election at
    once: no PreVote (the servers in contact with the leader would refuse a pre-vote), and with
    `transfer: true` on its RequestVotes.
  - A voter, and the old leader itself, skips the 4.2.3 rule for a flagged request.
  - The leader gives up after `electionTimeoutMaxMs` (a `transfer` timer), or when the target
    leaves the configuration, and takes writes again.
- **Where it meets the lease (my reasoning, then tested).** The lease rests on a majority refusing
  to vote while in contact with the leader. A flagged request is exactly the vote they no longer
  refuse. So:
  - The lease ends when TimeoutNow is sent.
  - It stays ended for the rest of the term, even if the transfer is given up. A TimeoutNow can
    still be in flight then (the slow path delays up to 1 s, against a 300 ms abort), and the
    target acts on it whenever it lands. Reads fall back to ReadIndex until the next term.
- **New `transfer` profile:** the lease mix plus transfer requests among the faults (4 more roll
  slots). Default, sparse, membership and lease are unchanged, event for event (see the gate).
- **Planted bugs:**

  | Bug | Caught | Control |
  | --- | --- | --- |
  | `transferKeepsLease`: lease reads go on after TimeoutNow | transfer seed 19, lease overlap | same seed clean |
  | `leaseAfterAbortedTransfer`: the lease comes back when a transfer is given up | transfer seed 775, lease overlap | same seed clean |
  | `transferBeforeCaughtUp`: TimeoutNow sent without catching the target up | liveness only: scripted, a target 23–33 entries behind loses 18 of 20 | caught up first, it wins 20 of 20 |
  | `transferWithoutFlag`: the transfer's RequestVote carries no flag | liveness only: scripted, 0 of 20 won | 20 of 20 won with the flag |

  - **`leaseAfterAbortedTransfer`,** traced at seed 775: leader 3 is asked to transfer to 4 at
    18,767 ms; 4 is already caught up, so TimeoutNow goes at once and takes the slow path. Leader 3
    gives up at 19,142 and its lease counts again. TimeoutNow reaches 4 at 19,764 and 4 wins term 8
    with flagged votes while 3's lease runs.
  - **The two liveness bugs** break no safety rule (0 failing in 1,000 transfer seeds each), so
    they are measured, not caught. Over those 1,000 seeds, transfers won the election TimeoutNow
    started: 66.5% correct, 62.4% with `transferBeforeCaughtUp` (a target is usually caught up
    already), 0.4% with `transferWithoutFlag`.
  - **Without the flag the transfer still disrupts.** The target's raised term reaches the leader
    in its next reply, the leader steps down, and an ordinary election follows (the term rises by
    2 in every scripted run).
- **Visualizer:** TimeoutNow drawn in its own color, a "Transfer started" mark, a leader mid-transfer
  labelled "→ target", and the example "Lease back after a transfer" (seed 775).
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Transfer: 21,894 transfers accepted, 18,593 TimeoutNow sent, 14,548 won by the target (66% of
    transfers; the rest were given up, lost to faults, or overtaken by another election). 2,041,913
    of the 2,185,820 reads answered were taken on a lease (93.4%, against 95.2% in the lease
    profile): the price of ending the lease for the rest of a term once TimeoutNow is sent. 316 s.
  - Default, sparse, membership and lease: identical counts to the previous gate (default
    87,238,658 events, 47,345 elected terms; lease 88,665,443 events), so their runs and pinned
    seeds are unchanged.

## Catching up new servers (dissertation section 4.2.1)

- **What the dissertation says,** checked against the PDF:
  - The problem, its own example: a three-server cluster with a fourth, empty server added "will be
    temporarily unable to commit new entries" if one of the original three fails.
  - The fix: the new server first "joins the cluster as a non-voting member. The leader replicates
    log entries to it, but it is not yet counted towards majorities for voting or commitment
    purposes."
  - The rule, quoted whole: "The replication of entries to the new server is split into rounds ...
    Each round replicates all the log entries present in the leader's log at the start of the round
    to the new server's log. ... The algorithm waits a fixed number of rounds (such as 10). If the
    last round lasts less than an election timeout, then the leader adds the new server to the
    cluster ... Otherwise, the leader aborts the configuration change with an error."
  - It also says the leader "should also abort the change if the new server is unavailable".
- **How it works here (`addServer(id)`):**
  - Refused unless this node leads, no transfer or other catch-up is under way, the server exists
    and is not a voter, and `changeConfig` would accept a change right now.
  - The leader replicates to the server alongside its peers (heartbeats included) but counts it in
    no majority: not for commitment, ReadIndex, the lease or CheckQuorum.
  - Rounds as quoted, measured on the leader's clock against `electionTimeoutMinMs`. The change is
    placed after the **first** round shorter than that, with up to 10 rounds. **That is my reading:**
    "waits a fixed number of rounds" could also mean always running 10. Stopping at the first short
    round adds the server sooner and still keeps the gap under an election timeout.
  - Given up after 10 long rounds, or when the server's `matchIndex` has not moved between two
    checks an election timeout apart. **That progress check is mine;** the dissertation says to
    abort an unavailable server but not how to tell. (Since "A new server's first answers on a
    slow disk": not moved for `CATCH_UP_PATIENCE`, 10, checks in a row.)
  - Catch-up state is the leader's alone, nothing in the log. A leader that loses office drops it;
    the caller sees the change placed, or not.
- **Only the new `catchup` profile uses it.** Its nemesis adds a server through `addServer`; every
  other profile still places changes at once, so their runs and pinned seeds are unchanged.
  `changeConfig` stays as the primitive underneath.
- **Availability, scripted after the dissertation's figure 4.4(a).** Voters {0,1,2}, a spare, no
  snapshots and 2,000 entries in the log; crash one follower, add the spare, then a write every
  10 ms for 3 s. Longest any write waited, seeds 1–5 (as measured then; "A new leader's first
  requests" has later figures, and the test now uses 5,000 entries):

  | Spare | Placed at once | Through addServer |
  | --- | --- | --- |
  | up, empty | 310–370 ms (more than two election timeouts) | 30 ms |
  | down | 0 writes commit: the add never commits, and no further change (such as removing the spare again) is accepted until it does | given up; every write commits, cluster stays {0,1,2} |

- **Planted bugs:**

  | Bug | Caught | Control |
  | --- | --- | --- |
  | `promoteBeforeCaughtUp`: the change placed at once | liveness only: both failures above come back | addServer, same seeds |
  | `countLearnerAcks`: the newcomer counts toward commitment | scripted: 9 of 10 seeds, leader completeness; none in 10,000 catchup-profile seeds, but 2 in 10,000 once in-flight messages cross cuts (5366, 8215; see that section). Measured at `15f05bc`: scripted 10 of 10, catchup 1 in 10,000 (1314), crossing 2 (2933, 5327); since "A new server's first answers on a slow disk", catchup 10 in 10,000 | the same 10 runs clean |

  - **`countLearnerAcks`,** scripted: cut the leader off with the spare, start catching the spare up,
    write on the leader. Leader and newcomer make 2 of 3 and "commit"; the other two elect a leader
    that lacks those entries. The leader has to be cut off with the newcomer, mid catch-up, while
    writes arrive. Random faults never lined that up in 10,000 catchup seeds; with in-flight
    messages crossing cuts they did twice in 10,000. (At `15f05bc` they lined it up in 1
    catchup seed of 10,000; since catch-ups last longer, "A new server's first answers on a slow
    disk", in 10.)
  - **Dropped: `promoteAfterAnyRound`** (place the change after round 1 however long it took). In
    the probe above it gave the same 30 ms worst case as the correct rule, and it never failed
    1,000 catchup seeds, so no test here could tell the two apart.
- **Visualizer:** a server being caught up reads "catching up · round n", a "Catch-up started"
  mark, and the example "Catching up new servers" (catchup seed 2: three catch-ups).
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Catchup: 13,492 catch-ups begun, 10,984 ended in a placed change, 2,446 given up (the other 62
    ended with their leader's office or the run). 300 s.
  - Default, sparse, membership, lease and transfer: identical counts to the previous gate (default
    87,238,658 events; transfer 89,414,627 events, 21,894 transfers), so their runs and pinned
    seeds are unchanged.

## Follower reads (dissertation section 6.4)

- **What the dissertation says,** checked against the PDF. The hazard: "a partitioned follower
  might not receive any new log entries from the leader for long periods of time, or even if a
  follower received a heartbeat from a leader, that leader might itself be deposed and not yet know
  it." The method: "the follower could issue a request to the leader that just asked for a current
  readIndex (the leader would execute steps 1–3 above); the follower could then execute steps 4 and
  5 on its own state machine". It also notes LogCabin's followers do not serve reads.
- **How it works here (`followerReads` in `RaftConfig`):**
  - `read(token)` on a follower that knows a leader sends `ReadIndex {term, id}` and returns true.
    A candidate, or a follower that knows no leader, returns false and the client goes elsewhere.
  - The leader treats the request as one of its own reads (an entry of its term committed, then a
    majority's replies to a heartbeat round sent after the request arrived, or a valid lease) and
    answers `ReadIndexReply {term, id, index}`. It does not wait for its own state machine; that
    step is the follower's. A server that is not leader of the request's term answers `index: null`.
  - The follower serves once `lastApplied >= index`. It drops the read on a refusal, or when its
    term moves on (an answer from the old term is ignored).
  - **Request ids are mine:** a counter under a nonce drawn when the node is constructed, so an
    answer still in flight across a restart never matches a read registered after it. The nonce is
    drawn only with `followerReads` on, so every other profile draws the same random numbers.
  - Nothing is resent: a lost request or answer costs the client its 250 ms timeout and a retry.
    (Since "Follower reads asked again", a follower asks again after `electionTimeoutMinMs`.)
- **The `follower` profile:** the membership mix with `followerReads`, and clients send each read
  to a random server, voter or not; one that knows no leader refuses. Writes still go to the leader they believe
  in. The other profiles are unchanged.
- **What it costs here.** A follower read takes two extra hops, and the follower then waits for the
  leader's next message to bring its commit index up to the read index. Fault-free, 10 seeds of
  10 s: median 31 ms and p90 41 ms on a follower, against 14 ms and 19 ms on the leader. Each client
  has one operation outstanding, so slower reads mean fewer operations: 100 seeds of the follower
  profile committed 26,238 writes against 40,026 for membership. Measured later with the load
  model (see Load model and pipelining), follower reads take no load off the leader at all here:
  each read, its own client's or a follower's request, starts a round of AppendEntries to every
  peer, so the leader does the same work either way.
  - I tried having a follower refuse a read when it had not heard from its leader within an
    election timeout, so the client would not wait out a request into the void. Over 100 seeds it
    raised reads answered by 2.8% (13,054 to 13,425) and retries by 11% (52,231 to 57,835), so I took it back out.
- **Planted bugs.** The three ReadIndex bugs on the leader apply to followers' requests as well and
  are still caught in this profile (`readBeforeTermCommit` at follower seed 5, `readWithoutQuorum`
  at 16; `readStaleAcks` not in 1,000, as everywhere with PreVote and CheckQuorum on). New:

  | Bug | Caught | Control |
  | --- | --- | --- |
  | `followerSkipsApplyWait`: serve on the answer, before applying that far | read freshness, follower seeds 1, 3, 4, 5 and 7 | seed 1 clean |
  | `followerOwnCommit`: take the follower's own commitIndex, never asking | read freshness, follower seed 1, at 278 ms | seed 1 clean |
  | `readIdsRestart`: ids restart at 1 with no nonce | unit test: an answer sent before a restart serves a read registered after it, at index 0 while 3 is committed. Random seeds too, but rarely: follower seeds 5337, 6690, 6961, 8441 of 10,000 (none in the first 2,000, which is why this said "unit test only") | the same script, ids differ |

  - `followerSkipsApplyWait` is the first planted bug for ReadIndex's step 4, which a leader can't
    get wrong here (see ReadIndex reads above).
  - `readIdsRestart` needs the answer to outlive the restart and the new counter to reach the same
    number before it arrives, so random faults rarely line it up (4 in 10,000). I kept it because the scripted
    run shows a stale read actually being served, unlike `promoteAfterAnyRound`, which I dropped
    because nothing could tell it from the correct rule.
- **Visualizer:** ReadIndex messages in their own colour, reads served by a follower marked
  "(follower)" in the trace, and two examples: "Follower reads" (follower seed 1) and "Follower
  serves before applying" (the same seed with `followerSkipsApplyWait`).
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Follower: 1,376,735 ReadIndex requests sent, 920,524 reads served by followers, out of
    1,291,812 reads answered. 9,041 operations never answered, against 2,943 in membership: reads
    still in flight when the run settles (77 of 91 in a 100-seed probe were reads). 231 s.
  - Default, sparse, membership, lease, catchup and transfer: identical counts to the previous gate
    (default 87,238,658 events; catchup 94,971,357), so their runs and pinned seeds are unchanged.

## In-flight messages across cuts

- **The gap.** A cut is checked twice: when a message is sent (`Network.plan` drops it) and again
  when it is delivered. The second check drops messages already in flight when the cut started, as
  if a buffer had been emptied. Packets already on the wire would arrive. Tracing `readStaleAcks`
  (see PreVote and CheckQuorum) showed what that hides: with CheckQuorum, a cut-off leader can stay
  in office only on replies sent before the cut, and the delivery check drops every one.
- **The change.** `NetworkOptions.inFlightCrossesCuts` skips the delivery check, so a cut stops what
  is sent while it stands and nothing else. It is off by default, so every existing profile, pinned
  seed and gate figure stays as it was. The `inflight` profile is the default mix with it on.
- **What random seeds now find**, 10,000 seeds each, the same seeds with the option off and on:

  | Bug | Profile | Cuts drop in-flight messages | They cross |
  | --- | --- | --- | --- |
  | `readStaleAcks` | default / inflight | 0 (and 0 in 16,000 more, earlier) | 2: seeds 877, 6190 |
  | `countLearnerAcks` | catchup | 0 | 2: seeds 5366, 8215 |
  | `readIdsRestart` | follower | 4: seeds 5337, 6690, 6961, 8441 | 5 |

  - `readStaleAcks` is the clear result. Inflight seed 6190, traced: leader 2 is cut off with node 4
    at 1,614 ms. A reply node 0 sent before the cut arrives at 1,817, so 2 passes its quorum check at
    1,851. Node 3 wins term 2 at about 1,836 and commits. A client reads on 2 at 1,901, and at 1,968
    a reply node 3 sent at 1,160 confirms it under the bug. It is the scripted test's shape, found
    by random faults.
  - `countLearnerAcks`: 2 against 0 is too few to say the crossing is the cause.
  - `readIdsRestart` corrects an earlier claim. Follower reads recorded it as unit-test only, from
    none in 2,000 seeds; it is 4 in 10,000 without this change. The crossing makes no difference
    to it.
- **Tests:** inflight 6190 for `readStaleAcks`, catchup 8215 with crossing for `countLearnerAcks`,
  and follower 5337 for `readIdsRestart`, each with the same seed clean without the bug. The
  visualizer has "Stale reply across a cut" (inflight 6190). Since pipelining became the default
  these are 38, 3494 and 2068: see Load model and pipelining, Made the default.
- **Not made the default.** Turning it on everywhere would move every pinned seed and gate figure,
  for a gain shown so far on one planted bug. The `inflight` profile carries it in the gate instead.
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**
  - Inflight: 86,797,681 events, 46,571 elected terms, 3,849,327 committed writes, 1,521 operations
    never answered; 411 s. 156,394 log entries were skipped as repeats, against default's 135,850:
    presumably more retried writes whose first attempt also landed, not traced.
  - Default, sparse, membership, lease, catchup, transfer and follower: identical counts to the
    previous gate, so their runs and pinned seeds are unchanged.
  - The other six profiles with the option on and no planted bug, 10,000 seeds each: no safety
    violation. That run checked safety only, not settling.

## Load model and pipelining (dissertation section 10.2.2)

- **The load model.** `SimOptions.load` gives each server a cost per incoming message, per client
  request and per disk sync, in ms. A server works through its inbox one item at a time; a sync
  holds back whatever the handler sends until it finishes; a crash empties the inbox. Off by
  default, and runs without it are unchanged. Client operations record call and return times, so
  latency can be measured.
- **What it found.** Under clients sending back to back, AppendEntries traffic grew without bound.
  Every `propose` sent each follower everything from its `nextIndex`, every success reply sent again
  if the follower was still behind, and `nextIndex` moved only on replies, so the number in flight
  per follower never fell while writes kept coming. Fault-free, seed 1, messages per committed entry
  over successive 250 ms windows:

  | Clients | Windows | In flight at 1 s |
  | --- | --- | --- |
  | 1 | 43, 30, 29, 31 | 11 |
  | 3 | 21, 72, 119, 148 | 406 |
  | 20 | 28, 106, 241, 415 | 16,803 |

  Soak clients pause 20-100 ms between operations and faults keep replacing the leader, so the
  gates never showed it. It costs messages, not safety. With no load model it also cost no
  simulated time, and it made writes look fast: with 20 clients, median write latency was 3 ms,
  under the 8 ms a single message takes on average, because the fastest of many copies won.
- **Pipelining** (`RaftConfig.pipeline`; off by default at first, now on, see Made the default
  below): 10.2.2's optimistic `nextIndex`. The
  leader advances it as soon as it sends entries, so each entry goes out once. It rewinds to
  `matchIndex + 1` when a heartbeat interval passes with no progress (10.2.2's timeout), and on a
  rejection steps back from the rejected send, not from `nextIndex`, which has run ahead of it.
  Replies echo the request's `prevLogIndex` so the leader knows which send was rejected; a
  rejection at or below `matchIndex` is stale and ignored.
- **Reordering.** 10.2.2 says this "works best if messages are expected to be delivered in order",
  as they are over LogCabin's single TCP connection per follower. This simulator draws each
  message's delay independently, 1-15 ms, so back-to-back sends usually arrive out of order. With
  the leader changes alone, 20 clients committed about a third as many entries as before. The same
  section names the remedy: "the application could benefit from buffering out-of-order requests
  temporarily until they could be appended to the log in order." So with `pipeline` on, a follower
  holds an AppendEntries whose `prevLogIndex` is past the end of its log (up to
  `maxEntriesPerMessage` of them, from the current term), sends no reply, and handles it once the
  log reaches it. If the missing entries never come, the leader's no-progress rewind resends them.
  (That rewind was then made only when the leader pipelines, so a leader that did not, with a
  follower that did, could stall it for good; it now rewinds either way. See "Mixed pipelining".
  And a follower now holds a request only from a leader it has matched: see "A new leader's first
  requests".)
  - One bug on the way: a heartbeat and the entries sent after it share a `prevLogIndex`, and a held
    heartbeat replaced the held entries, stalling the follower until the rewind. The held request
    with more entries now wins; the follower unit test fails with the old rule.
  - Also tried: 10.2.2's other option, the leader waiting for the prior entry instead of rewinding.
    Without the follower holding anything, the rejected entries then waited for the next heartbeat;
    20 clients committed 179 entries in 1 s, worse than rewinding at once.
- **Result, fault-free, seed 1, 1 s, back-to-back clients** (committed entries; median write):

  | Clients | Before | Pipelined | Pipelined, fixed 8 ms delay (no reordering) |
  | --- | --- | --- | --- |
  | 3 | 223; 7 ms; 112 messages per entry | 105; 14 ms; 14 per entry | 101; 16 ms; 13 per entry |
  | 20 | 2,924; 3 ms; 262 per entry | 680; 15 ms; 12 per entry | 635; 16 ms; 12 per entry |

  Pipelined matches the network that never reorders. The figures before are the flood's.
- **With load on** (`messageMs` 0.1, `requestMs` 0.1, `syncMs` 1; fault-free, seed 1, 5 s after
  1 s of warm-up; writes and reads per second, median and p99 write latency, leader busy fraction):

  | Clients | Before | Pipelined, leader reads | Pipelined, follower reads |
  | --- | --- | --- | --- |
  | 1 | 51 w, 23 r; 13 / 21 ms; 0.14 | 44 w, 20 r; 16 / 25 ms; 0.08 | 35 w, 16 r; 16 / 24 ms; 0.07 |
  | 5 | 122 w, 60 r; 26 / 57 ms; 1.00 | 207 w, 91 r; 17 / 24 ms; 0.36 | 167 w, 78 r; 17 / 24 ms; 0.29 |
  | 20 | 40 w, 19 r; 312 / 475 ms; 1.00 | 584 w, 268 r; 24 / 31 ms; 0.98 | 516 w, 257 r; 21 / 28 ms; 0.88 |
  | 50 | | 591 w, 290 r; 57 / 71 ms; 1.00 | 590 w, 278 r; 52 / 64 ms; 1.00 |
  | 200 | | 573 w, 278 r; 225 / 248 ms; 1.00 | 565 w, 289 r; 217 / 239 ms; 1.00 |

  - Before, the leader saturates at 5 clients and collapses at 20. Pipelined, it saturates at 850-880
    operations a second from 20 clients on, and latency then grows with the queue. No elections
    in any of these runs.
  - At one client the old code is faster and keeps the leader nearly twice as busy (0.14 against
    0.08): the flood again.
  - The leader saturates on the rest of its work. Inferred from the costs, not profiled: a write
    costs it a request, a 1 ms sync and four replies (about 1.5 ms); a read a request and a round
    of four replies (about 0.5 ms). 584 writes and 268 reads a second come to about 1.0 s per s.
  - **Follower reads do not raise throughput** (590 against 591 writes a second at 50 clients), and
    their reads are slower. Every read starts a round of AppendEntries to every peer, whichever
    server the client asked, so a follower's ReadIndex request costs the leader what serving the
    read itself would. What would change that: batching (one sync for many writes; 10.2.2) and
    reads sharing a round (6.4 lets a leader confirm many reads with one round). Both are now
    done (the next two sections), and neither changes this: see the measurements there.
- **Profile `pipeline`** (removed once pipelining became the default): the follower-reads mix (two spares, membership changes, follower reads)
  with new servers caught up first and pipelining on, so the replication paths that use `nextIndex`
  (catch-up, snapshots, membership) all run pipelined. Every other profile is unchanged: 300 seeds
  of each of the eight give identical counts with the change.
- **Planted bugs, 300 seeds each, follower profile against pipeline:** detection rates are similar
  (for example `skipPrevLogCheck` 287 against 300, `installStaleSnapshot` 187 against 266,
  `voteTwicePerTerm` 71 against 69). `readWithoutQuorum` was 2 against 0, too few to read anything
  into. The follower-profile run stopped after 15 of 21 bugs.
- **Not the default at first.** Pipelining changes every run, so every pinned seed and visualizer
  example would move. The data above said it should become the default, which was the next change.
- **Gate: 10,000 seeds, 0 failing.**
  - Pipeline profile: 0 failing, 0 inconclusive; 68,391,801 events, 43,429 elected terms, 2,483,262
    committed writes, 5,742 operations never answered, 877,332 reads served by followers.
  - Pipeline profile with load on (`messageMs` 0.05, `requestMs` 0.05, `syncMs` 0.5): 0 failing,
    every run settled, 2,463,613 committed writes.
  - The other eight profiles: unchanged, by the 300-seed comparison above.

### Made the default

- **The change.** `RaftConfig.pipeline` and `SimOptions.pipeline` now default to true; `false`
  keeps the old replication. The `pipeline` profile went, since every profile now pipelines. The
  old path keeps three tests: the unit test that contrasts the two send patterns, the follower
  profile's seeds 1-10 with pipelining off, and the round-echo test, which needs a follower to
  refuse a request past the end of its log (pipelining holds it instead, though since "A new
  leader's first requests" only from a leader it has matched).
- **Every run moved**, so every pinned seed was searched for again: from seed 1, in the same mix,
  the first seed whose violation matches and whose control run is clean.

  | Bug | Mix | Before | With pipelining |
  | --- | --- | --- | --- |
  | `countStaleVotes` | sparse | 1045 | 3177 |
  | `commitOldTermEntries` | sparse, no no-op | 18018 | none in 120,000 |
  | `commitOldTermEntries` | sparse, reads as log entries | 833 | 91008, the first |
  | `forgetVoteOnRestart` | sparse, reads as log entries | 9638 | 4913 |
  | `readStaleAcks` | default, PreVote and CheckQuorum off | 4 in 10,000 (852 first pinned) | 1 in 10,000: 5972 |
  | `readStaleAcks` | inflight | 2 in 10,000: 877, 6190 | 5 in 10,000: 38, 1318, 2089, 5390, 8230 |
  | `readStaleAcks` | scripted, two slow replies, seeds 1-20 | 1 of 3,800 (13, 200/300) | 2 of 3,740 (13, 150/250 and 150/300) |
  | `changeBeforeTermCommit` | sparse membership, no no-op | 1787 | 8923 |
  | `countLearnerAcks` | catchup, crossing cuts | 2 in 10,000: 5366, 8215 | 1 in 10,000: 3494 |
  | `readIdsRestart` | follower | 4 in 10,000 | 2 in 10,000: 2068, 3954 |
  | `leaseIgnoresDrift` | lease | 2068 | 985 |
  | `leaseFromReply` | lease mix, faults every 30-300 ms | 2586 | 4391 |
  | `transferKeepsLease` | transfer | 19 | 7 |
  | `leaseAfterAbortedTransfer` | transfer | 775 | 1143 |

  Visualizer examples only (first catch, any violation): `discardLogOnInstall` default 54 to 152,
  `readWithoutQuorum` sparse 457 to 200, `noDedup` sparse 2 to 8, `multiServerChange` membership
  575 to 733 (also the README's replay example, which was 224). The other ten examples still
  reproduce at their old seeds.
  - The counts in 10,000 are single runs of one seed range and too small to say pipelining made
    any of these bugs commoner or rarer. The figure-8 bug is the exception: none in 120,000 seeds
    of the mix that found it at 18018, and none below 91008 with reads as log entries, against 833
    before, so it is much rarer. Why is not traced.
  - The new seeds' violations are not traced, except the scripted `readStaleAcks` run, whose test
    comment has the new timeline. The test comments keep the old traces, marked as the old seeds'.
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**

  | Profile | Events | Committed writes | Never answered |
  | --- | --- | --- | --- |
  | default | 67,545,111 | 3,394,317 | 90 |
  | sparse | 29,496,138 | 202,872 | 359 |
  | membership | 74,763,066 | 3,475,447 | 525 |
  | lease | 69,360,242 | 3,856,424 | 434 |
  | catchup | 74,192,723 | 3,523,231 | 672 |
  | transfer | 70,589,944 | 3,975,275 | 507 |
  | follower | 68,896,642 | 2,454,999 | 5,550 |
  | inflight | 67,377,217 | 3,387,808 | 92 |

  Against inflight's gate before pipelining: 22% fewer events (86,797,681), 12% fewer committed
  writes (3,849,327) and 92 operations never answered against 1,521. Fewer events is the flood
  gone. Fewer writes and far fewer unanswered operations are not traced.

## Shared read rounds (dissertation section 6.4)

- **What the dissertation says.** After the ReadIndex steps: "To improve efficiency further, the
  leader can amortize the cost of confirming its leadership: it can use a single round of
  heartbeats for any number of read-only queries that it has accumulated." Step 3 is what a shared
  round must keep: the leader "issues a new round of heartbeats" for the query, so a round only
  confirms reads that arrived before it was sent.
- **Design.** Before this, every read started a round and sent AppendEntries to every peer. Now a
  read that arrives while a round is unanswered (the leader's confirmed round is behind its latest)
  is marked for the next round, which is not yet sent. That round goes out as soon as the one in
  flight is answered, or with the next heartbeat, whichever comes first. So at most one round is in
  flight, and a burst of reads during one costs one more round between them. A read that arrives
  with no round in flight starts one at once, as before. Lease reads are unchanged: there every
  heartbeat already starts a round. On by default; `RaftConfig.shareReadRounds` and
  `SimOptions.shareReadRounds` set to `false` send a round per read.
- **Planted bug `readJoinsSentRound`:** a read joins the round already in flight, which was sent
  before it arrived. **Random seeds did not find it:** 0 in 10,000 seeds each of default, inflight
  and PreVote-and-CheckQuorum-off, and 0 in 20,000 of follower; nor did 4,080 runs of `readStaleAcks`'s
  scripted cut with one or two slow replies, seeds 1-20. It needs a round to stay unanswered
  across a whole election and a commit, which those faults rarely arrange. A scripted form does:
  five servers, PreVote and CheckQuorum off, messages in flight crossing cuts; the moment a client
  reads on the leader, the replies of three followers over the next 20 ms are delayed, and the
  leader and the fourth are cut off from them. 44 of 240 seed-and-delay pairs (seeds 1-30, delays
  200-900 ms) catch it, each clean without the bug. The test (seed 2, 300 ms) is traced in its
  comment.
- **Unit tests:** reads during an unanswered round share the next; a later read does not join a
  round sent before it; a heartbeat carries a waiting round; with the option off every read sends
  a round. With 20 back-to-back clients and no load, seed 1, the simulator sends fewer than 0.85
  times the messages per answered operation with sharing than without.
- **Throughput, load model on** (`messageMs` 0.1, `requestMs` 0.1, `syncMs` 1; seed 1, 5 s after a
  1 s warm-up, the same harness as the pipelining tables). Writes and reads a second; read p50 / p99:

  | Clients | Leader reads, a round each | Leader reads, shared | Follower reads, a round each | Follower reads, shared |
  | --- | --- | --- | --- | --- |
  | 1 | 44 w, 20 r; 14 / 21 ms | 44 w, 20 r; 14 / 21 ms | 35 w, 16 r; 29 / 52 ms | 35 w, 16 r; 29 / 52 ms |
  | 5 | 207 w, 91 r; 16 / 24 ms | 181 w, 85 r; 21 / 37 ms | 167 w, 78 r; 29 / 46 ms | 160 w, 67 r; 33 / 56 ms |
  | 20 | 584 w, 268 r; 23 / 30 ms | 541 w, 260 r; 30 / 42 ms | 516 w, 257 r; 36 / 55 ms | 490 w, 231 r; 42 / 66 ms |
  | 50 | 591 w, 290 r; 55 / 69 ms | 631 w, 299 r; 61 / 89 ms | 590 w, 278 r; 67 / 89 ms | 632 w, 303 r; 72 / 106 ms |
  | 200 | 573 w, 278 r; 224 / 244 ms | 616 w, 309 r; 225 / 265 ms | 565 w, 289 r; 231 / 486 ms | 614 w, 311 r; 225 / 709 ms |

  - **At saturation, 6-9% more operations** (925-930 a second against 851-881 from 50 clients
    on), and write latency falls (50 clients, write p50 57 to 49 ms) since the leader spends less
    on reads.
  - **Below saturation, reads are slower**: a read that arrives during a round waits for that
    round and the next (20 clients, leader reads, p50 23 to 30 ms). Fewer operations complete at 5
    and 20 clients for the same reason, since each client waits for its read before sending again.
  - **Follower reads still do not raise throughput.** Shared, 632 writes a second against 631 for
    leader reads at 50 clients. A follower's ReadIndex request still costs the leader a request
    and a share of a round; the leader's remaining cost is mostly writes. Inferred from the costs,
    as in the pipelining section, not profiled.
  - The gain is small because reads were a small part of the leader's work. By the costs in the
    pipelining section (inferred, not profiled), a read cost it about 0.5 ms and a write about
    1.5 ms, 1 ms of it the sync; at 50 clients, 290 reads a second come to about 0.15 s per s.
    Sharing rounds saves part of that. The sync is the larger cost; batching (below) shares
    it.
- **Every run moved again**, so pinned seeds were searched for again the same way: from seed 1,
  the first seed whose violation matches and whose control is clean.

  | Bug | Mix | Pipelining | With shared read rounds |
  | --- | --- | --- | --- |
  | `readStaleAcks` | default, PreVote and CheckQuorum off | 1 in 10,000: 5972 | 1 in 10,000: 5107 |
  | `readStaleAcks` | inflight | 5 in 10,000: 38 first | 3 in 10,000: 223, 3634, 4529 |
  | `readStaleAcks` | scripted, two slow replies | 2 of 3,740 over seeds 1-20 | 0 of 3,740 over seeds 1-20; 7 of 7,480 over 21-60 (25, 39, 54); pinned 25, 200/300 |
  | `countLearnerAcks` | catchup, crossing cuts | 1 in 10,000: 3494 | 2 in 10,000: 5327, 7052 |
  | `readIdsRestart` | follower | 2 in 10,000: 2068, 3954 | 0 in 30,000; 5 in 30,001-60,000, 30594 first |
  | `leaseFromReply` | lease mix, faults every 30-300 ms | 4391 | 6488 |
  | `transferKeepsLease` | transfer | 7 | 3 |
  | `leaseAfterAbortedTransfer` | transfer | 1143 | 137 |

  Visualizer examples: `discardLogOnInstall` default 152 to 591, `multiServerChange` membership
  733 to 329 (also the README's replay example), `leaseAfterAbortedTransfer` 1143 to 137,
  `readStaleAcks` inflight 38 to 223. The other sixteen still reproduce at their seeds, and every
  bug example's seed was checked clean without its bug.
  - `readIdsRestart` went from 2 in 10,000 to none in 30,000. Not traced; the other counts are
    single runs, too small to read.
  - None of the new random seeds is traced. The scripted `readStaleAcks` run is, in its test
    comment.
- **Gate: 10,000 seeds per profile, 0 failing, 0 inconclusive.**

  | Profile | Events | Committed writes | Never answered |
  | --- | --- | --- | --- |
  | default | 66,382,982 | 3,342,354 | 110 |
  | sparse | 29,495,936 | 202,948 | 361 |
  | membership | 73,613,112 | 3,424,911 | 621 |
  | lease | 68,879,319 | 3,824,320 | 502 |
  | catchup | 73,083,152 | 3,477,685 | 692 |
  | transfer | 69,933,865 | 3,935,779 | 518 |
  | follower | 68,099,905 | 2,436,133 | 5,392 |
  | inflight | 66,241,715 | 3,339,220 | 146 |

  Against the pipelining gate, events are within 2% everywhere, and operations never answered are
  up in the other seven (inflight 92 to 146, membership 525 to 621, default 90 to 110) and down in
  follower (5,550 to 5,392). Not traced.

## Batching (dissertation section 10.2.2)

- **What the dissertation says.** "Many of the costs of request processing are amortized when
  multiple requests are collected into a batch", for example "to write two entries to disk at
  once". LogCabin's leader sends "as many entries as are available between the follower's next
  index and the end of the log", and "the follower then writes all the new entries from a single
  AppendEntries request to its disk at once". On scheduling it gives a goal, "to minimize the
  average delay for requests under dynamic workloads", and no policy: "we are still investigating
  the best policy". It describes LogCabin's earlier double-buffering, where entries
  that accumulate while an RPC is out go in the next one, as "appealing because it dynamically
  adjusts to load".
- **Design.** With `RaftConfig.batch`, a node sends nothing and syncs nothing as it handles
  inputs. Its messages wait in an outbox, and a leader only notes which peers are owed an
  AppendEntries. The host calls `endBatch()`, which sends each owed peer one AppendEntries from its
  `nextIndex` (so every entry the batch appended, in one message), syncs once, and then releases
  the outbox. Nothing leaves before the sync, so figure 2's persist-before-responding holds for the
  whole batch, and a crash mid-batch loses only state nobody has heard about.
- **The one new rule:** the leader counts its own entries toward a majority only once they are
  synced. Unbatched, `propose` syncs before anything else happens, so this was implicit. Batched, a
  leader that is a majority on its own (a single voter) would otherwise commit, apply and answer a
  write that a power failure then loses. The planted bug `batchCountsUnsynced` drops the rule: one
  server, load on, ten back-to-back clients, the default faults, and it is caught at 13 of seeds
  1-100, each clean without it. With three servers, 0 of 1-100: there a follower's copy always
  decides the majority, and followers only hear of entries after the leader's sync.
- **Who decides what a batch is: the host.** The simulator, under load, ends a server's batch when
  its inbox empties, or after 64 items so a saturated server still sends. That is the
  double-buffering behaviour: what piled up while the server was busy goes out together, and an
  idle server's batch is the single event in front of it. Without load every event is its own
  batch, so only the coalescing of AppendEntries within one handler changes. Off by default, so no
  pinned seed moved.
- **Throughput, load model on** (`messageMs` 0.1, `requestMs` 0.1, `syncMs` 1; seed 1, 5 s after a
  1 s warm-up; pipelining and shared read rounds on). Writes and reads a second; write p50; leader
  busy fraction:

  | Clients | Unbatched, leader reads | Batched, leader reads | Batched, follower reads |
  | --- | --- | --- | --- |
  | 1 | 44 w, 20 r; 16 ms; 0.08 | 44 w, 20 r; 16 ms; 0.08 | 33 w, 16 r; 17 ms; 0.07 |
  | 5 | 181 w, 85 r; 17 ms; 0.31 | 183 w, 91 r; 17 ms; 0.21 | 151 w, 73 r; 17 ms; 0.23 |
  | 20 | 541 w, 260 r; 22 ms; 0.86 | 694 w, 319 r; 17 ms; 0.37 | 552 w, 271 r; 17 ms; 0.57 |
  | 50 | 631 w, 299 r; 49 ms; 1.00 | 1,542 w, 788 r; 19 ms; 0.47 | 1,280 w, 663 r; 18 ms; 0.80 |
  | 200 | 616 w, 309 r; 199 ms; 1.00 | 4,661 w, 2,337 r; 25 ms; 0.93 | 4,328 w, 2,139 r; 22 ms; 0.96 |

  - At 200 clients, 7.6 times the writes, and write p50 from 199 ms to 25 ms. The leader is not
    yet saturated there (0.93 busy), so this is not the ceiling.
  - The leader's syncs per committed write (6 s runs, seed 1): 1.02 unbatched at 1 client, 1.03
    batched; at 20 clients 1.01 against 0.27; at 200, 1.02 against 0.04. Messages per write
    at 200 clients: 8.3 against 0.3.
  - At one client nothing changes: there is never more than one thing to batch.
  - **Follower reads still do not raise throughput**: 4,328 writes a second against 4,661 for
    leader reads at 200 clients. Not traced.
- **Unit tests:** writes in one batch go out as one AppendEntries per peer after one sync; a
  follower syncs once for the requests in a batch and then answers each; a single leader commits
  only after the sync (and, with the planted bug, before it); with batching off `endBatch` does
  nothing. In the simulator, 50 back-to-back clients under load: more than twice the writes.
- **Gate, batching on: 10,000 seeds per profile, all eight, 0 failing.**
  - Without load: 0 failing, 0 unsettled, 0 inconclusive in every profile. Events and committed
    writes are within 0.2% of the unbatched gate in every profile. Operations never answered
    are down in seven profiles, by up to 7.5% (inflight 146 to 135), and up in follower (5,392 to
    5,424). Not traced.
  - With load (`messageMs` 0.05, `requestMs` 0.05, `syncMs` 0.5): 0 failing, 0 unsettled, 0
    inconclusive in every profile.
  - **Those two gates barely exercise batches.** With the profiles' light workload (three
    clients, 20-100 ms apart), 1.0% of batches that held inbox items held more than one, the
    largest 4 (default, seeds 1-50; follower 1.1%). With 20 clients 0-20 ms apart, 22.1%, the
    largest 14. So a third gate runs each profile with that workload and load on:

  | Profile | Events | Committed writes | Never answered | Inconclusive |
  | --- | --- | --- | --- | --- |
  | default | 334,656,980 | 28,668,946 | 97 | 7 |
  | sparse | 271,442,200 | 13,922,731 | 127 | 1 |
  | membership | 359,704,908 | 29,762,439 | 1,623 | 7 |
  | lease | 446,706,390 | 40,784,110 | 799 | 455 |
  | catchup | 358,760,327 | 30,273,592 | 1,720 | 12 |
  | transfer | 453,768,550 | 41,624,304 | 1,000 | 476 |
  | follower | 331,578,144 | 20,400,594 | 35,685 | 15 |
  | inflight | 331,826,725 | 28,381,501 | 171 | 7 |

  0 failing and 0 unsettled in every profile. **Inconclusive** means the linearizability search
  ran out of its budget on some key, so that seed's history was not fully checked; the other
  invariants still ran on it. Lease and transfer have 455 and 476 (4.5% and 4.8%), the profiles
  that serve reads on leases and complete the most operations; the rest have 1 to 15. There is
  no unbatched run with this workload to compare, so whether batching or the heavier workload
  causes them is not known.

## Before the port: API, storage records, batching in the simulator

The three changes `PYTHON_PORT.md` asked for before a port, so that the port copies the final
shape.

- **API.** The library surface is now written down at the top of `RaftNode`. The changes:
  - The six counters (`readIndexesGiven`, `leaseHits`, `timeoutNowsSent`, `transferWins`,
    `catchUpPromotions`, `catchUpAborts`) moved into one `stats: NodeStats` object. They are
    metrics, which a library may expose; nothing in the protocol reads them.
  - `logEntries()`, `snapshotInfo()`, `holdsLease()` and `drainLogChanges()` stay, documented as
    inspection for checkers and tools. `config.plantedBugs` stays, documented as test-only: replay
    of planted-bug runs needs the port to carry them too.
- **Storage records.** `Host.persist()` took the whole state each time (a copy of the log),
  which no real disk can afford. It now takes a `PersistRecord` of what changed since the last
  call: the term and vote if either changed, a new snapshot, and the log from the first changed
  index (`{ from, entries }`, replacing whatever was stored from there). A real disk appends it to
  a write-ahead log as one atomic record. `applyRecord()` folds records into the
  `PersistentState` a restarting node is built from.
  - The node tracks what it last wrote and the lowest log index changed since (from the same
    `markDirty` calls the checker uses), and writes nothing when nothing changed, which also saves
    a sync.
  - The simulator's disk keeps unsynced records and, on a power failure, folds a random prefix of
    them, as it did with whole states. A snapshot and a log change in the same `persist()` are one
    record, so they still land or vanish together.
  - **The simulator checks every record:** it folds each one onto everything the node wrote
    before and requires the result to equal the node's own term, vote, snapshot and log, entry by
    entry, and throws otherwise. Logs are compacted at 4-64 entries, so this costs about what the
    old whole-log copy did, and it runs in every gate. Replayed against a node made to drop the
    last entry of each log record, seed 1 of the default profile threw on node 0's first log record.
  - One snapshot test, and a helper several others use, built a node from stored state while
    giving it an empty disk. That only worked while writes were whole states; `SimDisk` now takes an initial state.
- **Batching defaults.** `RaftConfig.batch` stays off by default: a host that does not know about
  batches would otherwise send nothing at all. The simulator now turns it on unless told not to,
  since it always ends batches and this is the path a production host would take, so every
  profile, gate and future recording runs it. Unit tests that drive a node directly keep testing
  the unbatched path. `Simulator.propose()`, called by tests from outside any event, now ends the
  node's batch itself; without that a single-node cluster's write waited for the next event to be
  committed, which is the batched rule working, but not what the caller meant.
- **Pipelining with batching on** (load model 0.1/0.1/1, seed 1, 5 s after 1 s, leader reads),
  found because the pipelining test's throughput comparison failed once the simulator batched:

  | Clients | Pipelined: writes/s, write p50 | Not pipelined: writes/s, write p50 |
  | --- | --- | --- |
  | 1 | 44, 16 ms | 50, 14 ms |
  | 5 | 183, 17 ms | 243, 12 ms |
  | 20 | 694, 17 ms | 843, 13 ms |
  | 50 | 1,542, 19 ms | 1,766, 16 ms |
  | 100 | 2,815, 21 ms | 2,869, 21 ms |
  | 200 | 4,661, 25 ms | 3,446, 42 ms |

  With batching, not pipelining is faster up to about 100 clients, and pipelining wins only near
  saturation. The dissertation expects some of this: "Pipelining also works against batching to
  some degree." Pipelining stays the default, since it wins where throughput matters most; the
  pipelining test now compares with batching off, so it still measures pipelining alone. Why
  unpipelined replication is faster at low load is not traced.
- **Moved seeds: few.** Event counts in the gate are within 0.01% of the batching gate without
  load, and the `readStaleAcks` seeds 223, 3634, 4529 and 5107 still catch at the same steps.
  Which runs changed, and why so few, is not traced. Re-found:
  - `followerSkipsApplyWait`, follower: seed 1 to 2 (test and visualizer example).
    `followerOwnCommit` still catches at 1.
  - `readIdsRestart`, follower: 30594 to 2394, the one catch in seeds 1-15,000.

  The other 19 visualizer examples still reproduce at their seeds, each clean without its bug.
- **Gates: 10,000 seeds per profile, all eight, 0 failing, 0 unsettled, 0 inconclusive**, with
  every storage record checked:
  - simulator defaults (batching on, no load): default 66,380,960 events and 3,342,664 committed
    writes; follower 68,004,731 and 2,431,268; the other six within 0.01% of the batching gate's
    events;
  - batching with load (`messageMs` 0.05, `requestMs` 0.05, `syncMs` 0.5).

  The 20-client gate with load was not re-run for this change; its 931 inconclusive seeds (see
  Batching) are still open.

## Recorder

Phase 3 of `PYTHON_PORT.md`: record each node at its boundary in the simulator, and prove the
recordings complete by replaying them into a fresh TypeScript node before any Python exists.

- **What is recorded** (`sim/recording.ts`), one stream of JSON lines per node incarnation (a
  restart starts a new one):
  - a header: id, cluster, config without `random`, and the stored state it was built from;
  - every input, as `call` and `ret` lines: `start`, `onMessage`, `onTimer`, `propose`, `read`,
    `changeConfig`, `addServer`, `transferLeadership`, `endBatch`, and `holdsLease`, which is
    inspection but reads the clock, so its answers must be in the recording;
  - every answer the node got, in order: `now`, `rand` (including the read nonce drawn in the
    constructor), `snap`;
  - every output: `send`, `timer`, `persist`, `sync`, `apply`, `restore`, `ready`;
  - `throw` when the simulator's host threw at the output before it (an invariant broke), which
    ends the run there.
- **How it attaches.** `SimOptions.recordNodes` wraps the host and `config.random`, and replaces
  the node's input methods on the instance, not with a Proxy, so a test that patches
  `node.read` (read-rounds.test.ts does) still goes through one recorded call. A node's calls to
  its own methods (`addServer` calls `changeConfig`) are not recorded. The recorder throws if the
  node asks its host anything outside a recorded input, if a host callback calls back into the
  node, or if a value would not survive JSON (NaN, Infinity, `undefined` in an array). None of
  these fired anywhere in the suite.
- **The replayer** builds a node from the header, feeds it each input, answers its questions from
  the recording, and requires each output to match the recorded line byte for byte, then the
  return value. It runs streaming, one input at a time, as a twin of the live node, so memory does
  not grow with the run. A recording that ends in `throw` replays up to that output.
- **Checked against tampering**, seed 1 of the default profile, node 0's first incarnation: a
  number changed in a `send`, `timer`, `persist`, `apply` or `rand` line, an inserted `sync`, a
  dropped last line, and `preVote` flipped in the header each fail the replay (in the test).
  Flipping `preVote` made 14 of the run's 15 incarnations diverge; the one that did not is not
  traced. Recording leaves a run unchanged: seed 1's soak result is identical with and without
  it, in the default, lease and membership profiles.
- **The whole suite as a replay check.** `npm run test:replay` loads `test/replay-preload.ts`,
  which gives every Simulator the tests make (one that did not ask for recording) a twin replayer
  per node incarnation. Result: 213 of 213 tests pass; 66,650 incarnations and 248,827,506 lines
  replayed, 11 of them ending at a host call that threw. Since the planted-bug tests still assert
  their violations under it, every planted bug at its pinned seed and in its scripted scenario
  replays exactly. One run took 4 min 16 s of wall time on this machine; `npm test` alone was not
  timed for comparison.
- **Planted-bug recordings for the port.** With `RECORD_DIR` set, the preload also writes each
  incarnation that has a planted bug on to its own gzipped file. The full suite wrote 28,962
  files, 567 MB on disk (28,450 of them from `planted-bugs.test.ts`, which scans seeds), and all of
  them replay from disk: 102,736,875 lines. Files are appended as several gzip members (2,739 of
  them have more than one), which Python's `gzip` module reads as one stream. A first version held
  everything in memory and ran out of heap in `planted-bugs.test.ts`; it also wrote a simulator's
  concurrent incarnations into one file interleaved, which no replayer could read. Both fixed
  before this run.
- **Profile recordings.** `npm run record -- --seeds N [--profile P] [--bug B] [--out DIR]` runs
  soak seeds with recording on, replays every incarnation, and writes one gzipped file per seed,
  its incarnations one after another. A reader splits a file at its `new` lines. Seeds 1-20 of
  each profile, every incarnation replayed:

  | Profile | Lines per seed | Raw per seed | Gzipped per seed |
  | --- | --- | --- | --- |
  | default | 38,888 | 4.5 MB | 0.20 MB |
  | sparse | 14,395 | 0.9 MB | 0.05 MB |
  | membership | 45,497 | 5.3 MB | 0.25 MB |
  | lease | 148,918 | 7.3 MB | 0.31 MB |
  | catchup | 45,897 | 5.3 MB | 0.25 MB |
  | transfer | 145,691 | 7.7 MB | 0.31 MB |
  | follower | 40,259 | 3.9 MB | 0.19 MB |
  | inflight | 39,005 | 4.6 MB | 0.21 MB |

  `send` lines are 31-49% of the bytes, and `call` lines 25-35%. In lease and transfer, `call`
  and `ret` lines are 43-45% together, because the simulator asks `holdsLease()` constantly and
  each ask is recorded. `PYTHON_PORT.md` had estimated "about 66 million events" for a
  10,000-seed profile; that was the simulator's event count (the default gate's 66,380,960), not
  boundary lines, which extrapolate to about 389 million for the default profile.
- **Not done.** The recordings carry `config.plantedBugs` by name, so a port needs the same names.
  Recorded runs use the simulator's `KvStore` snapshot data (`{kv, chain}`) as opaque JSON; a port
  only passes it back.

## Python core

Phase 4 of `PYTHON_PORT.md`: `python/raft_kv` ports `src/types.ts`, `src/rng.ts` and `src/node.ts`,
standard library only, tested on Python 3.11 and 3.15.

- **Shape.** `RaftNode` keeps the TypeScript methods in the same order, renamed to snake_case
  (`on_message`, `end_batch`, `holds_lease`); `RaftConfig` is a dataclass with the same defaults
  and `from_json` for the TypeScript form; `view()` returns a frozen `NodeView`. Messages, log
  entries, snapshots and storage records stay dicts in the TypeScript wire format, camelCase keys
  and all: they are data that crosses the boundary, and keeping them identical is what lets a
  recording be compared byte for byte. Planted bugs keep their TypeScript names for the same
  reason.
- **Where JavaScript and Python differ, and what the port does:**
  - `Set` iteration order is insertion order; the one set whose order reaches an output, the
    peers owed an AppendEntries in a batch, is an insertion-ordered dict. The others are only
    tested for membership or counted.
  - Reading past the end of an array gives `undefined`; Python raises or, for negative indices,
    wraps. Every log access past the snapshot goes through one bounds-checked helper, and
    `apply` passes `None` where TypeScript passes `undefined`, which a recording writes as `null`.
  - `toString(36)` for the follower-read nonce is a small function; the 32-bit arithmetic in
    `rng.py` masks after each step, checked against vectors from `rng.ts` for seven seeds
    including negative and above 2^32.
  - Numbers: `raft_kv/jsjson.py` writes them as JavaScript does (`150`, not `150.0`; exponents from
    1e21 and below 1e-6). The replayer compares with `json.dumps` first and, on a difference,
    re-encodes exactly before calling it a mismatch.
- **Replayed exactly** (`python3 -m raft_kv.replay`, all cores):
  - 20 seeds of each of the eight profiles from `npm run record`: 160 files, 2,397 incarnations,
    10,370,985 lines, the same line count the TypeScript replayer reported for them.
  - Every incarnation with a planted bug that `npm run test:replay` ran (`RECORD_DIR`): 28,962
    files, 102,736,875 lines, 11 ending at a host call that threw; again the TypeScript counts.
  - Every recording replayed on the first full run; nothing in the port needed fixing after it
    was written. That is unusual enough to check, hence the next point.
- **The comparison bites.** Removing a planted bug from the header must change what the node
  does in some recording of it, or the port's version of the bug was never run. All 33 bugs pass:
  in a sample of up to 40 files per bug, 30 bugs diverged in 1-40 of them; the other three
  diverged once all their files were tried (`discardLogOnInstall` in 215 of 7,198,
  `readBeforeTermCommit` in 8 of 715, `snapshotWrongTerm` in 1 of 292). The tests also break
  the core on purpose (majority off by one, a hex nonce, a lease that never runs out) and alter
  recordings (a changed term in a send, an extra line, a throw before the end), and each fails.
- **Fixtures.** `python/tests/fixtures` holds 2.0 MB: seed 1 of each profile, and for each
  planted bug the smallest recording that diverges without it (five end at a throw). So
  `npm run test:python` needs no Node; it took about 6 s. Its README says how they were made and
  that a behaviour change in `src/node.ts` makes them stale.
- **Not done:** no type checker has run over the Python (none installed; done in phase 8, "Packaging"). Nothing
  measures the Python node's speed: replay time is mostly JSON. No host, transport, storage or
  state machine (phases 5 and 6).

## Python host

Phase 5 of `PYTHON_PORT.md`: `python/raft_kv/storage.py`, `wire.py`, `transport.py` and `server.py`
put the Python node behind a real host. Standard library only, asyncio, tested on 3.11 and 3.15.

- **Storage.** A data directory holds `checkpoint-N` (the whole stored state, one frame, written to
  a temporary file, synced, renamed, directory synced) and `log-N` (one frame per `PersistRecord`
  after it). (The order and the sync count changed since: "Cheaper checkpoints".) Frames carry a length, a CRC-32 of the payload and a CRC-32 of the header. `persist()`
  is a `write(2)`; `sync()` is one `F_FULLFSYNC` on macOS, whose `fsync(2)` man page says plain
  `fsync` can leave data in the drive's cache, else `fsync`. Measured here on the internal SSD,
  100-byte appends: 4.7 ms per `F_FULLFSYNC`, 0.02 ms per `fsync`; `sync_mode="fsync"` is offered
  and the tests use it. A record carrying a snapshot starts the next generation instead of being
  appended, so the log never grows past what follows the latest snapshot. That makes the snapshot
  durable early, which the Host contract allows: it lands every record before it, so what
  survives is still an in-order prefix of the records.
- **Sync marks.** After each sync returns, the log gets a frame `{"synced": n}`: its first n bytes
  are on disk. Reading back stops at the first invalid frame; the rest of the file is searched byte
  by byte for an intact mark. If one covers the invalid frame, synced data is damaged and opening
  refuses rather than forget a vote. Otherwise the log is truncated there, whatever follows, since
  unsynced writes can land out of order. The first version had no marks and guessed from what
  followed a bad frame ("data after it" meant damage); the review showed that refuses to open after
  an ordinary power loss that leaves a hole in unsynced writes, and silently drops a damaged synced
  record when it is the last. What marks cannot tell apart: damage inside the last sync whose mark
  never reached the disk still reads as a torn write.
- **Wire.** One TCP connection per direction per pair of servers, opened with a hello naming the
  sender, then length-prefixed JSON. Every incoming message is checked against the nine shapes in
  `src/types.ts` (`raft_kv/wire.py`), including that `leaderId`/`candidateId` is the sender, before
  the node sees it: the node trusts its inputs, and in the first version one `{"type":
  "AppendEntries"}` from anything that could reach the port stopped the server. Every message the
  TypeScript node sent in the fixtures passes (`test_wire`). Delivery is best effort: a per-peer
  queue bounded in messages and bytes, oldest dropped, reconnect with backoff; a message over
  `max_frame` is dropped at the sender. No authentication or encryption. (Fixed since, if given certificates: "TLS and who is who".)
- **The loop.** Every input goes through one inbox. The server drains up to 64 inputs, then calls
  `end_batch()` if the node holds anything, so the node syncs once and then sends. Past 1,024
  waiting inputs the connections stop reading, so a server that is behind leaves messages in the
  sockets. Timers use the loop's monotonic clock, which is also `now()`; a timer re-armed after it
  fired but before the inbox reached it is dropped.
- **Client calls, in process.** `propose()` resolves when its index applies: with the state
  machine's result if the entry there has the proposal's term, `ProposalLost` if another term's
  does. The first version also failed a proposal as soon as this leader placed a second entry at
  its index; the review gave a five-server sequence in which the first entry survives on another
  server and commits, so the client would retry a command that took effect. Now several proposals
  may wait on one index and only the applied entry decides them. `OutcomeUnknown` on timeout or
  when the index arrives inside a snapshot. `read(query)` runs the query on `read_ready`, and fails
  with `ReadAborted` when the term or role changes, since the node drops such reads silently. A
  call given up before the inbox reaches it does nothing (in the first version, setting a result
  on the cancelled future stopped the server). Commands are copied through JSON at `propose()`.
  A node or storage exception stops the server (fail-stop).
- **Python 3.11's `wait_for` drops a cancellation** that arrives as the awaited call completes
  (its source: `except exceptions.CancelledError: if fut.done(): return fut.result()`). A dialer
  cancelled just as it connected kept running and `stop()` waited on it forever; one test hung on
  it every time. `asyncio.timeout()` replaces every `wait_for`.
- **Found while testing:** a server that comes back under its old id with an empty directory is
  never caught up: the leader still holds the match index it had, and ignores the rejections. That
  is the node being right: Raft assumes persisted state survives, and such a server could vote
  twice in a term. A replacement joins under a new id.
- **Tests** (`npm run test:python`, 46 in about 18 s with the node's; no failures in 20 repeats of
  the network tests across both versions): storage reads back every record sequence in the
  profile fixtures equal to `apply_record` (with reopens across generations), every cut of a torn
  tail, every flipped byte under a sync mark, a hole in unsynced writes, a crash inside a
  checkpoint; transport ordering, reconnection, bounds, bad hellos; clusters of three and four on
  localhost: replication, redirects, leader loss, a restart caught up from a snapshot, a whole
  cluster restart, a leader without a majority, membership, malformed peers, given-up calls,
  stale timers, aborted reads, back-pressure. Ten mutations of the host (each fix above removed,
  the stale-timer check, the term check, the read aborts) each fail a named test. Not testable
  here: removing the directory syncs, since nothing simulates power loss. (Testable since: the
  power cut of "Torn tails after a power cut", and "Cheaper checkpoints".)
- **Measured**, three servers in one process and one event loop on this Mac, so their syncs
  serialize: with `F_FULLFSYNC`, 44-53 commits/s one at a time and 434-987 per second with 100 in
  flight (five runs, one of them before the review's fixes); with plain `fsync`, about 2,000 and 10,000-11,700. Not a deployment figure.
- **Not done:** the leader resends the whole snapshot to a lagging peer every heartbeat, bounded
  only by the queue's byte limit, and a snapshot over `max_frame` never reaches anyone (chunked
  InstallSnapshot, figure 13, is not implemented; done since 2026-12-05, "Snapshots in pieces"). `OutcomeUnknown` from a snapshot covering a
  proposal is untested. A read with `timeout=None` whose ReadIndex message is lost waits until the
  term changes (done since 2026-12-13, "Follower reads asked again"). No client protocol, sessions or leader-finding client (phase 6), and no
  multi-process or partition tests (phase 7). (Phase 6 limited the snapshot resend and tested the
  snapshot case: "Application API" below.)

## Application API

Phase 6 of `PYTHON_PORT.md`: `python/raft_kv/session.py`, `errors.py` and `client.py`, and a client
protocol in `server.py`. Any state machine with `apply`, `snapshot` and `restore` (and optionally
`query`) runs behind a replicated session table, and a client in another process finds the leader,
retries, and gets each command applied once.

- **Sessions in the log, around the application.** Entries are envelopes: `{"command": c}` for
  in-process `propose()`, `{"register": {"max": m}}`, and `{"session": {"client": id, "seq": n},
  "command": c}`. The table (dissertation 6.3) holds per session the latest seq and its outcome; a
  repeat of the latest gets the recorded outcome, an older one `StaleCommand`, an unknown session
  `SessionExpired`. Outcomes include failures: `apply()` raising is `CommandFailed` for the command
  and every repeat, never a second attempt. A result that is not JSON-ready is `BadResult`: applied,
  result lost. `src/kv.ts` does the same inside the simulator's store; here it wraps any state
  machine, and the snapshot is `{"app", "issued", "sessions"}`.
- **Ids are handed out by the log**, from a replicated counter, and never reused. The first version
  let a client pick its id; the review showed an evicted client re-registering the same id, getting
  seq 0 back, and having a retried command apply a second time. A registration whose answer is lost
  opens a spare session that is later evicted.
- **The eviction limit travels in the register entry.** The first version read each server's own
  `max_sessions` while applying; the review showed two servers configured differently evicting
  different sessions, so replicas diverged. Now the entry carries the limit, and every replica
  evicts by the one in the newest register entry. Least recently used, by count; the dissertation
  expires by time using leader timestamps in the log, which counting does not need. (Since
  2026-12-06 the entry also carries an idle time and the leader's clock, and a session used within
  it is not evicted: "Sessions in use are not evicted".)
- **Protocol.** Clients connect to the servers' port with a hello `{"raft": 1, "client": true}`,
  then send `register`, `command` and `query` requests with ids and get one response each, in any
  order; a `NotLeader` error carries the leader's id and address when known. At most 128 requests per connection are worked
  on at once, then the server stops reading from it. A request's `timeout` is capped at 60 s.
- **Input limits.** A command or query nested deeper than 64 levels is `BadRequest`. The review
  sent about 980 levels: the request parsed, then encoding it deep in the node overflowed the stack
  on 3.11 and fail-stopped the leader and a follower. A frame too deep to parse at all closes only
  its connection. A command over `max_command_bytes` (`max_frame` / (2 x
  `max_entries_per_message`), 512 KiB by default) is `BadRequest`, so a full AppendEntries always
  fits a frame; before, an oversized batch was dropped at the sender every round and the follower
  timed out into repeated elections.
- **The client.** `Client.call` registers a session the first time and reuses one only after a
  final answer (a result, `CommandFailed` or `BadResult`); a session left with an unknown command is
  dropped. It retries `NotLeader`, `ProposalLost`, `OutcomeUnknown`, `ReadAborted` and
  `ServerStopped`, follows the address a `NotLeader` names, and pauses after a second redirect in
  one call, since two servers naming each other means stale views (the first version could spin).
  Queries need no session and are just retried. (Phase 7 added: after a server answers
  `OutcomeUnknown` the client tries the next address; see "Real-process tests".)
- **Snapshot resend, in the transport.** The same InstallSnapshot (term, last included index and
  term) to the same peer on the same connection is dropped if one went less than
  `snapshot_resend` (1 s) ago. Dropping is always allowed in Raft, and a lost copy is replaced
  after the interval or on a new connection. (Since 2026-12-09 it goes without its text instead
  of being dropped: "A snapshot repeated without its text".) This is in the transport, not the node, so replay
  against the TypeScript recordings is unchanged; chunking (figure 13) would have changed the node.
  (Since 2026-12-05 it did, and the key is the piece: term, index, term of index, and offset.)
- **Found while testing on 3.15:** `Transport.stop()` hung when a peer's connection was accepted
  just before it: the handler task had not run yet, so it was not among the tasks cancelled, then
  started reading, and `Server.wait_closed()` waits for every accepted connection. A stopping
  flag makes such a handler close at once. With the flag disabled the new restore test hung 3 of 3
  times on 3.15.
- **Results are copied through JSON** at `apply`, so the recorded outcome, a repeat's answer and
  the answer after a snapshot all agree, and the session table never aliases the application's
  objects. A query result is copied too; one that is not JSON is `QueryFailed`.
- **Tests** (62 Python tests in about 25 s; no failures in 10 repeats on 3.11 and 10 on 3.15):
  the session table (repeats, stale and evicted sessions, ids never reissued, the limit from the
  log, failures and BadResult recorded, snapshots); clients against three servers on localhost
  (redirects from a follower, 40 commands each answered late once and applied once, four writers
  through three leader failures with no token applied twice, eviction, malformed, deep and
  oversized requests, BadResult keeping its session, snapshot resends to a lagging follower); the
  resend interval in the transport; proposals inside a restored snapshot. Seven mutations (resends
  suppressed forever, a session dropped after a final answer, proposals kept across a restore,
  repeats applied again, no depth check, no size check, client-chosen ids) each fail a test. One
  run of ten on 3.11 failed the deep-request test while the mutation script was editing
  `wire.py` and `server.py` underneath it; that test then passed 20 of 20 alone and the suite 10 of
  10 with the files untouched.
- **Not done:** no migration from phase 5's log and snapshot format. Clients are unauthenticated,
  and any of them can register sessions until it has evicted everyone else's. (Since 2026-12-06 a
  session in use is not evicted while the leaders' clocks agree: see "Sessions in use are not
  evicted".)

## Real-process tests

Phase 7 of `PYTHON_PORT.md`: `python/tests/test_processes.py`, `cluster.py` and `kv_server.py`,
and `python/raft_kv/linearizability.py`. Three servers run as separate processes on localhost; the
test process runs the clients, a proxy in front of each server, and the faults, and checks the
client history.

- **The checker** is a port of `sim/linearizability.ts` (Wing & Gong with Lowe's memoization;
  open operations may be placed after their call or left out). It agrees with the TypeScript on
  400 random histories whose verdicts the TypeScript produced (`lin_vectors.ts`, 238
  linearizable and 162 not), and on its hand-built cases. A review mutated it 25 ways. One mutant
  the tests missed gives wrong verdicts: checking only the first key (every vector has one key).
  It now has a test, and so does the order of events at one position. The review also reported
  that dropping the clause that keeps an open write of `""` changes a verdict. Checked: it does
  not, on the review's own example or on 200,000 random small histories, because `""` is in every
  read's result, so the clause is redundant. The other mutants missed (no memo, the budget off by
  one) change only how long a search runs. One deliberate difference: the TypeScript's memo key
  writes a missing value as `"\u0000"`, so it cannot tell that from the string `"\u0000"`.
- **The proxy** stands in front of each server and reads each connection's hello to learn the
  sender, so it can cut any ordered pair of servers. A cut connection is accepted and its bytes
  are discarded rather than refused, so the sender finds out only by timing out, as across a real
  partition. Cutting or healing a pair closes its open connections, so no stream is left
  half-forwarded. Clients are never cut.
- **Power cuts.** SIGKILL leaves the operating system's page cache intact, so data that was written
  but never synced survives it. The review showed it: with every sync turned into a no-op, the
  whole-cluster kill test still passed. So the test server wraps `os.fsync` and `F_FULLFSYNC` (and,
  since 2026-12-05, deletions: "macOS and Linux" below). After each real sync returns, it appends to
  a journal what that sync made durable: the file's identity (inode and birth time) and size, or a
  directory's name→identity listing. A power cut is a SIGKILL, then every file in the data directory
  is cut back to what the journal shows: files absent from the last directory listing are deleted,
  and the rest are truncated to their last synced size. This is the most a real cut may lose. It
  models whole-write loss, not torn or reordered writes of unsynced data, and unlinked files
  can't be brought back, so an unlink that a real cut would undo stays done. (Since 2026-12-06
  the kept files' unsynced tails are by default left torn, holed or garbled instead of cut
  cleanly: "Torn tails after a power cut".) The journal line is
  written before the sync returns to storage, so it covers everything that was acknowledged.
- **macOS and Linux** (2026-12-05). The journal needs a directory's path from its descriptor and
  each file's identity. `tests/fileid.py` has both: `F_GETPATH` and (inode, `st_birthtime`) on
  macOS; on Linux `/proc/self/fd/N` and (inode, birth time) from `statx(2)` through ctypes (Python
  3.11 does not wrap it; offsets from `<linux/stat.h>`). A file system that reports no birth time
  raises. **Identities are not unique over time on Linux**, and the cut does not need them to be: in
  a container (Debian 12, Python 3.11.2, kernel 7.0, overlayfs) 20,000 delete-and-`os.open` cycles
  reused the inode every time and gave 19,814 identities equal to the deleted file's: across 3,000
  creates the birth time only ever moved in steps of exactly 1 ms. (An earlier measurement here, "no
  two equal, at least 9.4 µs apart", used Python's `open()`, which `fstat`s the new file; the review
  found the difference. That an `fstat` makes the kernel take a fine-grained time next is the
  review's inference, not checked against kernel source.) So the journal also wraps `os.unlink`,
  `os.remove`, `os.replace` and `os.rename`, and writes `{"gone": identity}` for the file each
  deletes, before deleting it; `cut_to_journal` (cluster.py) then drops that identity's listing and
  synced size, and a new file with the same identity is treated as never synced. With every deletion
  journaled the inode alone would do; the birth time is kept as a second check (`test_power_cut.py`,
  `test_fileid.py`; mutants caught on Linux: the cut ignoring "gone", `unlink` not journaled, the
  birth time read from atime's offset; an inode-only identity is not caught, and needs no catching).
- **Faults.** One every 0.2-0.8 s, in rounds that hold every kind once:
  - kill a server, or the leader;
  - cut the power to a server, the leader, or all three;
  - pause (SIGSTOP) a server, or the leader;
  - a random partition, or the leader isolated;
  - restart a dead server without healing anything first; with none dead, kill one (counted as
    a kill) and restart it at the next step.

  Faults pile up: each step adds one, or, with probability 0.3 (and always after three), ends
  them all. A kind with nothing to act on is retried later, and kinds are counted only when they
  act. The run goes on until every kind has acted, for at most three times its length. The first
  version healed everything after each fault, so nothing ever overlapped.

  Until 2026-12-06 a restart with nothing dead was only retried. Ending every fault is common,
  so the run sometimes reached its cap without a restart, and the test failed on
  `set(kinds) == set(FAULTS)` without printing the seed. This was measured by running `nemesis`
  against a fake cluster on a fake clock, 2,000 seeds at 12 s. The fake's draws match real runs
  exactly for 4 of 7 recorded seeds and over-count by 1-2 faults on the other 3, since it starts
  a server in no time.
  - Before the fix, 11-32 of 2,000 seeds missed `restart`: 18 with a leader always present, 11
    with none 30% of the time, and 32 when starting a server costs 0.2 s.
  - After the fix, 0 of 2,000 seeds missed, in each of those settings.
  - Much shorter runs can still miss a leader kind: 196 of 2,000 at 4 s with the leader missing
    30% of the time. Before the fix that figure was 749.

  The review rejected a first version, which killed and restarted a server in the same step and
  counted both. That version passed the assertion, but in about half of runs every restart was
  one of those instant bounces, so no server came back after being down under other faults.
  Trying the missing kinds first in overtime was also left out. It barely helped, and without
  the restart change it made misses worse: 611 of 2,000 at 12 s, because a pending restart that
  cannot act holds up every other fault. A failure in the fault run now names its seed.
- **Clients.** Six, each doing appends and puts of unique `n,` tokens and reads on three keys.
  Most reads are ReadIndex queries; some go through the log. 30% of calls give up after 0.3 s,
  so faults leave operations whose outcome is unknown. Three clients find the leader; three are
  pinned to one server each. In-flight calls and timeouts are recorded as open, and any other
  error fails the test.
- **Client change, found here.** An isolated leader that keeps answering `OutcomeUnknown` held
  every client: `Client` resent to the same server after that answer. Now it tries the next
  address, which the session makes safe. A test writes through a client that starts at a cut-off
  leader that never steps down: it gets through, and with the change reverted it does not.
- **What the harness can catch, measured.** The fault run is not a protocol-bug finder. The
  simulator is, over thousands of seeds. Run for 15 s against the node's planted bugs, 2 seeds
  each (32 runs):
  - `lazySync` (acknowledge before syncing) was caught by the checker on both seeds;
  - `readWithoutQuorum` together with `checkQuorumNeverResets` was caught on 1 of 2;
  - none of `readWithoutQuorum` alone, `batchCountsUnsynced`, `voteTwicePerTerm`,
    `forgetVoteOnRestart`, `skipPrevLogCheck`, `commitOldTermEntries`, `followerOwnCommit`,
    `readBeforeTermCommit`, `readStaleAcks`, `installStaleSnapshot`, `discardLogOnInstall`,
    `snapshotWrongTerm`, `noContactOnStart` or `preVoteElects` was caught.

  Before power cuts, pinned clients, overlapping faults and the client change, the review's
  runs caught none of 7.

  So two targeted tests carry the proof that the harness can fail:
  - Every server's power is cut. With real syncs nothing acknowledged is lost; with sync()
    planted as a no-op, acknowledged writes are lost and the checker rejects the history.
  - The leader is isolated and a write is acknowledged through the majority. With the two read
    bugs planted, the old leader serves the old value and the checker rejects the history. On a
    correct node, the same steps get no read at all from the old leader, then the new value once
    the partition heals.
- **Found while testing:** 100 fully concurrent appends make a history too wide for the checker
  to decide: it reports inconclusive, which counts as a failure, not a pass. Durability tests
  write one at a time per key.
- **Tests** (3 process tests in `npm run test:python`; the whole Python suite, 75 tests, took
  46-66 s). The suite passed 5 of 5 repeats on 3.11 and 5 of 5 on 3.15. Each fault run did 11-28
  faults, every kind at least once, over 6,400-23,500 operations, with nothing left running or
  on disk afterwards. Three 60-second runs passed before the review: 144 faults, about 182,000
  operations. That was the earlier, non-overlapping schedule. Mutations, each caught by a named
  test:
  - a power cut that drops nothing;
  - the client staying on a server that answers `OutcomeUnknown`;
  - the checker checking only its first key.
- **Not tested:** torn or reordered writes inside a sync (tested since 2026-12-06: "Torn tails
  after a power cut"); a drive that ignores `F_FULLFSYNC`; more than one machine; clock skew
  (tested since 2026-12-06: "Clock skew in the fault run"); clients cut off from servers.

## Packaging

Phase 8 of `PYTHON_PORT.md`: `python/pyproject.toml`, `MANIFEST.in`, `LICENSE`, `raft_kv/py.typed`.

- **Name.** `raft` was taken on PyPI, and so were `pyraft` and `asyncraft` (checked 2026-12-05).
  The distribution is `raft-kv` and the package is renamed to match (`python/raft` became
  `python/raft_kv`), since a wheel named `raft-kv` that installs `raft` would collide with the
  existing project. `raft-kv` was free that day; nothing reserves it until the first upload.
  The wire hello keeps its `"raft"` key: that is protocol, not the package name.
- **License:** MIT, in `LICENSE` at the root and a copy in `python/LICENSE` (the sdist is built from
  `python/`, so the package needs its own).
- **Floor: Python 3.11.** `asyncio.timeout()` is new in 3.11, and the client, server and transport
  use it at seven places. `mypy --python-version 3.10 raft_kv` fails at exactly those seven (18
  errors with the tests, which use it too), and 3.11 to 3.15 pass. A Python 3.9 venv refuses the wheel (`requires-python = ">=3.11"`). No 3.10 interpreter
  is installed, so the floor is shown by the type checker, not by running 3.10.
- **Types:** `mypy --strict` (2.4.1) passes over the package and the tests, for macOS and for
  `--platform linux`. Settings are in `pyproject.toml`; `npm run typecheck:python` runs it from `python/.venv`
  (git-ignored), which `npm run setup:python` creates from `python/requirements-dev.txt`: mypy
  2.4.1, `build` 1.6.1 and setuptools 79.0.1 with their dependencies, all pinned, so a release
  changes nothing until that file does. `npm run build:python` builds with `--no-isolation`, so
  it uses that setuptools rather than fetching the latest. Without the venv the script fails (exit 127). `npm run check` runs it, and the Python
  tests, after the TypeScript checks. Turning it on found 39 errors. Most were missing annotations. The ones that mattered:
  - `Rng.chance(p: float)` was annotated with the method `Rng.float`, not the builtin
    (`builtins.float` now).
  - `Host.apply` was declared to take a `LogEntry`, but the node passes None when it commits
    past the end of its log, which only a broken node does (planted bugs; `src/node.ts` passes
    undefined there). It is `Optional` now. That made mypy point at `Server._apply`, which would
    have raised TypeError on such an index with a proposal waiting. It now fails the proposal with
    `ProposalLost`.
  - `is_config_command` is a `TypeGuard`.
- **Found by the review, fixed:**
  - `wire.check_message` raised TypeError, not ValueError, for an unhashable `type`
    (`{"type": []}`). The transport's inbound handler catches only `OSError`/`ValueError`/
    `TimeoutError`, so such a frame skipped `on_error`. Test added; it fails without the fix.
  - The rename missed five references in the docs, and a sixth (`raft.Host`) the review missed
    too, found by a wider grep.
  - The `pyproject.toml` comment gave the floor's reason as 3.10's `wait_for`; it is
    `asyncio.timeout`.
- **Behaviour change:** the client now ignores a response whose `id` is not an int. Before, an
  unhashable id raised out of the read loop and failed every pending call, and `true` matched
  request 1. Servers echo the client's int, so normal traffic is unchanged.
- **What ships.** The wheel holds `raft_kv/*.py`, `py.typed` and the license. The sdist adds the
  README and `tests/` with all 41 fixtures (the `.ts` vector generators are left out: they import
  `../src`).
- **Tests.** All 75 pass on every path, run once each: the installed wheel on 3.11 (45 s) and 3.15
  (48 s), with `tests/` copied outside the source tree so `raft_kv` comes from site-packages; the
  unpacked sdist on 3.11 (47 s); the source tree on 3.11 (49 s) and 3.15 (46 s).
  `python -m raft_kv.replay` from the wheel replays all 41 fixtures exactly. No temp directories
  were left.
- **Not done:** uploading (`twine upload`, by the owner); `[project.urls]` was added once the
  repository went public (casazium/raft). Since 2026-12-05, CI runs mypy, every test and the built
  wheel on Linux as well as macOS, 3.11 and 3.15 (`.github/workflows/ci.yml`), the real-process
  tests included ("Real-process tests", "macOS and Linux"); on Linux the sync is `fsync` where
  macOS uses `F_FULLFSYNC`.

## Snapshots in pieces

Figure 13's `offset`/`done` InstallSnapshot, in both nodes (2026-12-05). Before, a snapshot went
whole: the simulator has no size limit, but the Python host's frames do (`max_frame`), so a
snapshot over it never reached anyone.

- **What is cut.** `snapshotText` (`snapshot_text`): the snapshot data as JSON, with every
  character from DEL up escaped as `\uXXXX` per UTF-16 unit, so the text is printable ASCII and a
  character is a byte in both languages. Pieces are slices of it, `snapshotChunkSize` characters
  (default 1 MiB), at absolute offsets. Both functions are fixed to one test vector, and fuzzed
  against each other (20,000 values from the review's generator: control characters, DEL, lone
  surrogates, characters above U+FFFF, U+2028/2029, exponents, large integers, -0; no difference).
- **Leader.** One piece in flight per follower; the reply's `offset` says where the next starts,
  and the heartbeat sends the current piece again. A transfer keeps the snapshot it started with
  until it finishes or the follower asks from offset 0, so compaction during a long transfer does
  not restart it forever. A reply that moves nothing sends nothing: otherwise every heartbeat's
  copy started another reply-send chain, one more each heartbeat.
- **Follower.** Pieces are joined only under one key: leader term, last included index and its
  term. Within a term a leader has one snapshot per index, and one text per snapshot, so the same
  key means the same text. A gap or a repeat replies with what is held. A first piece starts
  again, unless it is a late one of an older snapshot from the same leader. Text that does not
  parse is dropped and the reply asks from 0. Pieces are held in memory only: a restart starts
  over.
- **Replies** carry `lastIncludedIndex` and `offset` as well as `matchIndex`, so a reply to an
  old snapshot or an old piece cannot move a newer transfer.
- **Python host.** `Server` refuses a piece size whose message could exceed `max_frame`:
  2 × size + 64 KiB, since JSON escaping at most doubles printable ASCII. The transport's resend
  suppression is keyed by the piece (term, index, term of index, offset).
- **Simulator.** Each seed draws a piece size from 64 to 4,096 characters. The texts sent are 190
  to 6,170 characters, median 2,242 (8 profiles, 10 seeds each), so a transfer is 1 to about 100
  pieces, and at the larger sizes most go whole. At 9 and 10 characters, 2 of 200
  seeds did not settle in 5 s (both did in 20 s).
- **Found by the review, fixed** (each fix has a test that fails without it, in both languages):
  - **Catch-up gave up during a transfer.** `checkCatchUp` measured progress by `matchIndex`,
    which a snapshot moves only with its last piece, so adding a server aborted whenever a
    transfer outlasted an election timeout. Pieces taken now count. `catchup` profile, 30 seeds,
    aborts out of catch-ups started (the review's script; the "before" column is the review's run):

    | piece size | before | after |
    |---|---|---|
    | 64 | 34 of 41 | 15 of 37 |
    | 256 | 21 of 39 | 12 of 38 |
    | 1,024 | 10 of 39 | 9 of 38 |
    | 4,096 | 8 of 42 | 8 of 42 |
    | 2^30 (one piece) | 8 of 42 | 8 of 42 |
  - **Old transfers held their text.** A follower caught up by entries already in flight left
    the leader's transfer, and its full text, for the rest of the term; a deposed leader kept
    them too. Dropped now on such a reply and on losing leadership, along with the text cache and
    a follower's partial.
  - **A late first piece of an older snapshot** displaced a newer one arriving. Now ignored.
  - **`snapshotChunkSize` was not checked.** NaN made every piece empty and never done. It must
    be a positive integer; the constructor throws otherwise.
- **Cost.** Making the text: about 19 ms per MB in Python and 2 ms in TypeScript (best of 5, a
  1 MB snapshot of 12,000 pairs, this Mac), once per snapshot sent,
  on the event loop.
- **Limits.**
  - One piece per round trip, so a transfer takes about size ÷ piece size round trips. Under
    the simulator's message faults that is long enough for catch-up to give up more often at
    small pieces (above). With message faults and crashes off, 30 seeds at 64 characters: no catch-up
    given up by the timer, and 1 of 132 given up otherwise.
  - A Python follower parses with the recursion limit: state nested deeper than about 990
    levels is refused by storage on the leader first (`json.dumps` and `json.loads` fail at the
    same depth, 989 in a bare interpreter), but within a few levels of that the two run at
    different stack depths, and a follower that cannot parse would make the leader resend
    forever. Not tested.
- **Hunts.** Five planted-bug tests are pinned to seeds, and the seeds moved with the
  trajectories. Each new seed is clean without its bug. Catches, before and after:
  - `transferKeepsLease`, transfer: 68 of seeds 1-500 both times; the first catch moved from 3 to 10.
  - `leaseAfterAbortedTransfer`, transfer: 5 of 2,000, now 6; the first catch moved from 137 to 470.
  - `leaseIgnoresDrift`, lease: 3 of 2,500 both times; the first catch moved from 985 to 477.
  - `readIdsRestart`, follower: 1 of 15,000 both times; the seed moved from 2394 to 6388.
  - `readStaleAcks`, inflight: 3 in the first 6,000 before (223, 3634, 4529). Now none in the
    first 10,000 and 3 in 20,000 (11118, 17145, 19440). That is fewer, but too few either way to
    say the rate changed.
- **Replay.** The fixtures were regenerated (`python/tests/fixtures/README.md`; 29,808
  planted-bug recordings to pick from). The Python node replays all 41 exactly: 148 incarnations,
  515,343 lines. The wire check now refuses an empty `config`, since a configuration is never
  empty; the old whole-snapshot check accepted one.
- **Checked.** In TypeScript, 200 seeds in each of the 8 profiles soaked with no violation and
  none unsettled. In Python, a 128 KiB frame carries a snapshot more than four frames long to a
  lagging server. A mutant that sends the snapshot whole fails that test in 3 runs out of 3, and
  the real node passes it in 3 out of 3.

## Sessions in use are not evicted

Dated 2026-12-06. Before this, the session table evicted least recently used sessions by count
alone, and clients are unauthenticated, so any client could register sessions until it had
evicted everyone else's. Each of those clients' next command then got `SessionExpired`, an
unknown outcome. `python/raft_kv/session.py` has the full rules.

- **Rule.** A full table evicts least recently used sessions, but only ones idle for at least
  `idle`. If the next in line was used more recently, the registration is refused with the new
  error `SessionLimit` and no id is handed out. A flood of registrations can now fill the table
  and keep new registrations out. It cannot take away a session in use. Without
  authentication, that is the remaining limit. (Fixed since, with TLS: "Sessions, quotas and rights by name".)
- **Time comes from the log.** Register entries carry `idle` (ms) and `max`. Register and
  session entries carry `at`, the proposing server's wall clock in ms. The table keeps its own
  clock:
  - the first `at` sets it;
  - after that it takes each entry's `at`, never goes back, and moves at most an hour per entry.

  A session's last use is that clock when its register, command or repeat was applied. Every
  replica decides from the log alone. `Server(session_idle=60.0)` is the default, and must be 0
  or from 1 ms up.
- **What a clock can do.** The guarantee assumes the leaders' clocks agree to well within
  `idle`:
  - A leader ahead by `idle` or more makes sessions in use look idle.
  - After any jump, ahead or behind, sessions stop ageing until the clocks agree, and a full
    table refuses for that long.
  - The hour-per-entry step came from the review. It found that one register stamped in 2100
    would have stopped sessions ageing, and so refused registrations, until 2100. Now one such
    entry costs at most an hour.
  - A cluster quiet for more than an hour lags real time afterwards, which only delays
    evictions.
- **Compatibility.** Entries and snapshots without `at` or `idle` apply exactly as before. The
  review compared the old and new code over 300 random runs of 400 old-format entries, with an
  old snapshot restored midway, and found no difference; a separate script of the same shape,
  with retries and stale seqs, found none either. An older server rejects the new entries
  as `BadEntry`, so a cluster must upgrade every server together. Sessions from before the
  upgrade have last use 0 until their next command.
- **Client.** `call` raises `SessionLimit` only from registering, before any command is sent, so
  nothing was applied. A registration whose answer was lost holds its place until idle, and can
  cause a retry's `SessionLimit`.
- **Tests.** 15 new tests, 110 in the Python suite, which passed 3 of 3 runs. The new session
  tests cover:
  - refusal instead of eviction;
  - least recently used among idle sessions;
  - a flood of 6,000 registrations over ten minutes, against a session used every 30 s;
  - the clock never going back, and its hour-per-entry step;
  - repeats keeping a session in use;
  - new sessions stamped with the table's clock;
  - a smaller `max` evicting several sessions, then refusing;
  - replicas, and restored snapshots, agreeing;
  - old snapshots;
  - bad entries.

  Through the client, against three servers: a session in use survives another client's
  registration, which gets `SessionLimit`; it is evicted only after `session_idle` on the
  leader's clock (moved by test); and `session_idle` is validated and sent in ms.
- **Mutants.** 17, each failing at least one test:
  - no idle check;
  - commands, or only repeats, not refreshing last use;
  - the clock going back;
  - no step limit;
  - no first jump;
  - a refusal consuming an id;
  - the snapshot dropping the clock, or a session's last use;
  - a new session stamped with the entry's own `at`;
  - evicting at most one;
  - the server not stamping registers, or commands;
  - `idle` sent in seconds;
  - no validation;
  - no clamp on `at`.

  The review found five of these surviving my first tests: dropped last use, repeats,
  raw-`at` stamping, evicting one, and seconds. It also found the missing step limit, the
  mixed-version divergence, and gaps in validation (`10**400` raised OverflowError; under
  0.5 ms rounded to 0).

## Torn tails after a power cut

Dated 2026-12-06. Storage (`raft_kv/storage.py`) says it survives a power cut that leaves
unsynced log bytes torn, out of order or garbled: it cuts the log at the first bad frame, unless
an intact sync mark says those bytes were synced. Until now only hand-made cases in
`test_storage.py` tested that. The process harness's power cut cut every file cleanly at its
last synced size.

- **The model** (`tests/cluster.py`, `damage_tail`). Past each kept file's last synced size,
  a cut now leaves one of:
  - nothing (clean);
  - a prefix cut anywhere, mid-frame included (torn);
  - everything, with a zeroed stretch of 1 to 4,096 bytes (hole: a later write landed and an
    earlier one did not);
  - both (torn_hole);
  - everything, with a stretch of random bytes (garbage).

  Damage is byte-granular, finer than sectors. It never touches a synced byte, and a file never
  grows. `ProcCluster` does this by default (`torn=False` restores the clean cut), seeded by
  `cut_seed`. The fault run asserts every power cut went through it and prints what was left and
  how many tails servers cut on restart.
- **The test** (`tests/test_power_cut.py`, `TornTailTest`). 400 trials over the record
  sequences of the profile fixtures:
  - persist records with random syncs, snapshots included (they start a new checkpoint, so
    checkpoint renames and unlinks go through the sync journal);
  - cut with random damage and reopen;
  - require the state to be a prefix of the records that holds every synced one;
  - write and sync one more record, reopen, and require it after that prefix.

  Measured over the 400 trials:
  - 239 trials had at least one checkpoint, and 495 checkpoints were written in all (the
    reviewer's count, and mine);
  - 391 files had unsynced tails;
  - storage cut 310 tails, for all five reasons it can give.
- **Real processes.** Eight fault runs at 12 s passed, with linearizable histories. Their power
  cuts left every kind of tail, and servers cut 4 to 7 tails each run on restart. With storage
  planted to refuse any damaged tail, the fault run fails: a server does not restart.
- **What it does not reach.** Sync-mark refusal. By construction, no sync mark ever claims a
  damaged byte: the last sync's mark sits at its synced size and claims exactly that, and damage
  starts there. Instrumented, the 400 trials scanned for marks 310 times, and the largest claim
  found was 0. So the mutants "no mark scan" and "trust a mark found after a bad frame for more"
  pass the new tests. `test_storage.py`'s `test_damage_to_synced_records_refuses_to_open`
  catches them.

  Also not modelled:
  - stale contents: old, intact frames of a deleted file showing through. By `_open_locked`'s
    code, an old sync mark claiming more than the cut left would make a correct server refuse
    to open, a loss of availability rather than data. Marks carry no generation. Whether a
    file system here can expose stale blocks was not checked;
  - cuts in the middle of a checkpoint;
  - directory entries other than all-or-nothing at the last directory sync.

  A tail labelled damaged may change nothing (zeros over zeros, a torn cut on a frame
  boundary): 4 of the 400 trials, by the reviewer's count. The labels say what was done, not
  what it changed.
- **Mutants.** Each is caught by the new tests:
  - storage refusing any damaged tail;
  - storage not truncating;
  - storage skipping a bad frame and reading on;
  - the harness always cutting clean;
  - the harness hitting the byte before the synced size;
  - the process cut not seeded with a Random (fault-run assertion).

  The reviewer's additional mutants:
  - dropping the last good frame from the state, caught;
  - keeping it in the state but cutting it from the file, caught only by the write-after-cut
    check;
  - torn cuts only at frame boundaries, caught only by the requirement of at least four
    distinct truncation reasons.

  "No mark scan" is caught only by `test_storage.py`, as above. The `skip_sync` negative test
  is unchanged in meaning: with no sync journalled, the cut deletes every file before any tail
  is damaged.

## Clock skew in the fault run

Dated 2026-12-06. Since "Sessions in use are not evicted", eviction runs on the leaders' wall
clocks: each register and command entry carries the proposing server's `at`. Only unit tests
with a hand-set clock exercised that. The real-process run gave every server the true time and
a table of 10,000 sessions, which it never filled.

- **The setup** (`tests/test_processes.py`, `tests/cluster.py`, `tests/kv_server.py`). Each
  server's `wall_clock` is the real one plus an offset drawn from ±0.2 s and a drift from
  ±1 ms per second (`kv_server.skewed_clock`). The epoch is fixed per cluster, so a restarted
  server's clock carries on where it was. The table holds 16 sessions, idle after 1.5 s. On top
  of the existing clients:
  - three slow clients that wait up to 0.6 s between operations, so their sessions are in use
    but idle long enough for a wrong clock to matter;
  - a flood that every 1-2.5 s registers 16 sessions at once and never uses them.

  The run asserts that floods were refused and that more got through than the table holds, so
  it evicted. The first push asserted that straight after the faults, and CI failed it once
  (macOS, 3.15): a flood sent while no leader could commit came back all unknown, and only 9
  got through. Now, once the faults are over, the run tops up: it waits until the last flood
  is idle on every clock and floods again, until both have happened. That seed needed one
  top-up locally. With the in-run floods disabled, 3 top-ups did all of it.

  A call refused with `SessionLimit` is dropped from the history, since that comes only from
  registering, before the command is sent. The review checked this in `client.py` and
  `server.py`.
- **The check** (`cluster.eviction_violations`). Each client records, per session, when it
  began sending the latest call that came back answered. When `SessionExpired` comes back, the
  rule allows it only if the table's clock was `idle` past the session's last use. The
  table's clock is some server's clock no later than that answer. The last use is at least some
  server's clock at the recorded time. So an expiry sooner than
  (idle − spread − 1 ms) / (1 + drift) after it is one the rule forbids. Here spread is the
  most any two clocks disagreed over the run, drift the fastest gain, and the 1 ms is for
  rounding down to whole milliseconds. The review found the first version left out the drift
  term (about 1 ms, never seen to matter) and nothing else wrong in the bound.
- **The negative test** (`test_a_leader_clock_ahead_lets_a_flood_evict_sessions_in_use_and_is_caught`).
  Rewritten 2026-12-06 (see "Two more CI flakes"). Server 3's clock is 10 s ahead and the idle
  time 5 s. Clients use their sessions under another leader. They are then held between calls,
  server 3 is made leader by partitioning leaders off (at most two cuts), 8 registrations are
  sent, and the clients go on 3.5 s after they were held. The table's clock jumps to server 3's time, every session
  looks idle, and the flood evicts them. The check, given no spread (as if the clocks agreed),
  then finds expiries it forbids. In the control, with every clock right, the same flood is
  refused, and a second one after the idle time evicts the clients' sessions, which the check
  must allow.
  - **The hold is there because of the second review.** Without it, the forbidden expiries came
    0.5-1.6 s after use, and a check at half strength (2.5 s, not 5) still passed. With it, they
    come 3.6-4.5 s after use, and that mutant fails 2 of 2.
  - **Runs with the hold:** 13 of 13 passed, each finding all 3 clients' expiries: 3 alone, 8 at
    once under CPU load, and 2 full-suite runs. The control's allowed expiries came 5.8-7.4 s
    after use.
  - **Mutants caught:**
    - the skewed clock not applied;
    - the check never reporting;
    - register entries not moving the table's clock;
    - eviction ignoring the idle time.
  - **The leader change:** in the review's 80 stress runs, half of them under load, `make_leader`
    got server 3 to lead every time.
  - It is the only test that sees whether the skew reaches the log at all.
- **Measured.** In 16 fault runs at 12 s:
  - clocks were 28-354 ms apart;
  - floods got 23-59 registrations through and 11-65 refused;
  - the soonest expiry in each of the last 10 runs came 1.69-2.79 s after use, against bounds
    of 1.14-1.47 s.

  The suite took about 75-90 s on this Mac, up from about 50 s, mostly the negative test as
  first written. The rewrite takes about 12 s, and the suite about 65 s.
- **Mutants.**
  - Caught by the fault run:
    - eviction ignoring `idle`;
    - commands not refreshing last use;
    - `session_idle` not reaching the server.
  - Caught by the negative test, as first written and again after the rewrite:
    - the skewed clock not applied;
    - the check never reporting.
  - The review's own mutants, against the test as first written:
    - `idle` halved, caught;
    - `idle` short by 0.4 s, caught (2 of 2);
    - `_at` reading `time.time()`, caught only by the negative test;
    - the negative test without its flood, which finds nothing.
  - Not caught: dropping the least-recently-used reorder. That causes only extra refusals, and
    nothing asserts against over-refusal.
- **Not tested:** a clock stepped during a run (the check assumes `time.time()` is not);
  offsets beyond `idle`, other than the one negative case; clients cut off from servers.

## Two CI flakes

Dated 2026-12-06. Two tests failed in CI on work that did not touch them. Neither failure has
been reproduced here. Each fix guards against every cause found that fits the failure.

- **`test_server.py`, `test_a_failing_command_reaches_its_proposer_and_the_server_goes_on`**
  (run 47671712177, Ubuntu 3.11). It raised `NotLeader`: leadership moved between finding the
  leader and proposing. It now proposes through `Cluster.propose`, which finds the leader again
  and retries. `NotLeader` means nothing was appended (`Server._propose_entry`), so a retry
  cannot apply a command twice. `Cluster.propose` also retries `ServerStopped`, which can
  follow an append, but no server stops in this test. Each attempt keeps the 5 s a direct
  `propose()` had. `Cluster.propose` takes a `timeout` for this.
- **`test_processes.py`, `test_a_stale_read_from_an_isolated_leader_is_caught`** (run
  47672702440, Ubuntu 3.15, the installed-wheel step). In the half with planted bugs, all five
  reads from the cut-off leader returned the new value. Not reproduced in 80 local runs, 8 at
  a time. Three ways the setup can fail to take, all needing the old leader to take a newer
  term:
  - **Leadership moves before the first read.** The reader, given only the old leader's
    address, follows "not the leader, try X" (`Client.redirects`) and stays on the new leader.
    Forcing that one redirect reproduces the CI message exactly.
  - **Leadership moves between the first read and the cut** (the review). The old server names
    the new leader until its election timer runs pre-vote, 150-300 ms later, and the reads come
    sooner. Pausing the old leader reproduced the CI message, 6 of 6.
  - **The old server takes a newer term from a vote request and names no one** (the review).
    The bugged half then reads `None` five times. Seen 2 of 20 times in its pause model.

  The CI log cannot say which one it was. The test now lets the cut settle for 0.3 s and starts
  again on a new cluster (up to 3) if the reader was redirected or the old server's term moved.
  After that, its term and the reader's redirects must not change, or the test fails saying a
  message crossed the cut. Pre-vote keeps an isolated correct server's term, and the bugged one
  never steps down.

  My first fix guarded on redirects alone, and claimed that a redirect after the cut meant a
  leak. The review showed both cases above without any leak. Checked against the new guard:
  - pausing the old leader before the cut starts again and passes;
  - a redirect forced before the cut starts again and passes;
  - opening the cut after it settled fails both halves.
- **Not fixed: the same pattern elsewhere.** The review listed other places that take a
  leader and then use it:
  - `test_server.py`: the 300-proposal test, the restart read, the no-majority test, the
    membership test, the stop-the-others tests, the inbox-backlog test and the index/term test;
  - the clock-ahead test, whose `wait_leader` relies on role lines polled every 20 ms.

  None of these failed in the CI runs seen during this work. The next run failed in two of
  them, the 300-proposal test and the clock-ahead test (see "Two more CI flakes").

## Two more CI flakes

Dated 2026-12-06. The push of the fixes above (run 47710037839) failed on both macOS jobs, each
in a test that had passed every earlier run.

- **`test_server.py`, `test_elects_replicates_reads_and_redirects`** (macOS 3.15). It raised
  `ProposalLost: index 258 went to an entry of term 2`: an election happened during its 300
  proposals. This test runs its servers in-process on one event loop. A slow machine holds up
  heartbeats past the 150-300 ms election timeout. The 3.15 log shows the loop stalling.
  - **Reproduced** by planting blocking stalls in the loop during the proposals. Twenty 0.3 s
    stalls failed it 10 of 10 times, and so did twenty 0.6 s stalls.
  - **The fix:** this test now runs with 1000-2000 ms election timeouts. The same planted
    stalls failed it 0 of 10 times. Stalls of 1.5 s still fail it.
  - **What it costs:** the test still elects once, but not at the default timings, and no
    other assertion depends on them. The review found fresh clusters elected in 1.03-1.69 s
    (25 of 25 in term 1), inside `leader()`'s 5 s.
- **`test_processes.py`, the clock-ahead negative test** (macOS 3.11). The ahead half found no
  forbidden eviction in 6 takeovers. The cause is not known: the test printed nothing when it
  failed. The old test killed leaders until server 3 took over and then flooded at once, so it
  had several timing dependencies:
  - the flood had to beat the clients' next calls to server 3;
  - an expiry had to come within the idle time of the client's last use;
  - calls that gave up during the leader change dropped their sessions, and evicting a dropped
    session is no expiry;
  - after server 3 had led, the table's clock stayed ahead and sessions did not age, so a later
    takeover could find nothing idle (the review, from `session.py`).

  **The first fix was wrong.** It raised the idle time to 4 s and the takeover cap to 10, on a
  diagnosis that the time to use was too short. The review showed that diagnosis was a guess.
  The review could not reproduce the delay experiment I offered as evidence. The fix still
  failed 1 of 6 times under load: 10 takeovers, a single expiry. Most forbidden expiries came
  within 1.5 s anyway.

  **The rewrite** removes the races rather than widening the windows (see "The negative test"
  above). Clients are held between calls. Server 3 takes over by partitions, once per cluster.
  The flood lands before anyone moves, and the hold puts the forbidden expiries late in the idle
  time. It prints before asserting. A second review found that the hold was needed. It also
  found that `make_leader`'s second cut can race if the first winner's entries have not reached
  server 3, which is why it now waits 0.3 s first; that race was not seen in 80 runs. A mutant that held the
  clients inside a call instead lost the control's expiries in 1 of 2 runs.
- **Still not fixed:** the other places listed in "Two CI flakes" that take a leader and then
  use it. (Fixed since: see "Tests that take a leader and use it".)

## Tests that take a leader and use it

Dated 2026-12-06. Two CI flakes in a row came from tests that find the leader and go on using it
after leadership has moved ("Two CI flakes", "Two more CI flakes"). This covers the rest of them,
in `test_server.py` and `test_client.py`, with a way to make the race certain.

- **`RAFT_TEST_MOVE_LEADER`**, in both files. With "n", the nth time a test finds the leader
  itself, leadership is handed to another server, and the old leader is returned once the new
  one leads. With "n,ms", the leader is returned at once and the hand-over starts ms later, in
  the background. `Cluster.propose` and `Cluster.read` find the leader too, but they retry, so
  their lookups are not counted. Off by default; for finding these tests, not run in CI.
- **Before:** with n=1, 6 tests in `test_server.py` failed, and 2 in `test_client.py`.
  - In `test_client.py`, one was the malformed-request test, with an error reply on its
    register. That fits its one CI failure (GitHub Linux, 3.15), which recorded only that it got
    an error reply.
  - The second review's variant of the hook, which moves leadership ms after the leader is
    returned, broke 4 tests that the fixes up to then had not covered. The first review had
    shown that the longer election timeouts alone left every one of these spots open.
- **The fixes:**
  - **One leader throughout** (the 300-proposal test, the no-majority test, stop-fails-pending,
    the index/term test, read-aborted): the test runs in `ServerTest.attempt` and starts again on
    a new cluster when leadership moves. It starts again only if the server it took for the
    leader no longer leads (`stale`). A `NotLeader` or `ProposalLost` from a server that still
    leads fails the test as a server bug.
  - **Any leader** (the restart read, the inbox-backlog test, membership): the test finds the
    leader again (`Cluster.read`, retries in the membership steps), or checks every replica
    rather than the server it found.
  - **Leader loss and the snapshot test:** leader loss now stops a server that leads when it is
    stopped, not one found earlier. The snapshot test sums its counters over every server.
  - **`test_client.py`:**
    - the redirect test starts a second client if leadership moved to the server the first one
      started at;
    - the malformed-request test goes on at whichever server leads, and still requires a
      well-formed answer on the original connection;
    - three tests read every replica's state, not the leader's;
    - the snapshot-resend test sets and sums its counters on every server.
- **`Cluster.propose` now retries `ProposalLost` too.** Another entry took the index, so the
  command was not applied. The review's mutant showed that a blind retry hides a server that
  reports applied commands as lost: 5 tests caught it before, 2 after. So the retry first reads
  the key, and fails if it already holds the command's value. Every command sent this way sets a
  value the key has not had before, and none are concurrent. The mutant is caught by 5 tests
  again.
- **Election timeouts in `test_server.py` are 1-2 s, not 150-300 ms.** The servers share one
  event loop. The CI failure in the 300-proposal test was an election mid-test.
  - `RAFT_TEST_STALL="seconds,every"` blocks the loop. With the old timeouts, a loop blocked
    about 75% of the time failed 11 of 17 tests (all "condition not met in time"); with the new
    ones, none.
  - The review found that one stall, of 0.5-3 s, never moved leadership with either timeout,
    because it freezes every server at once. So how the CI election happened is not known; the
    longer timeouts are a margin, and the hook above is the fix.
  - Server 1 starts the first election at once, so the longer timeouts cost about 2-4 s on the
    module (8-10.5 s, against 6 s before) rather than 16 s. Three tests that act on one server,
    and used server 1, now use server 3, which is a follower as a rule; before, server 1 was
    leader about a third of the time.
- **Checked:**
  - n = 0-3, and "1,ms" and "2,ms" at 0, 30 and 150 ms (and "1,500"), pass in both files;
  - stalls of 0.3 s every 0.1 s, 0.6 s every 1 s and 1.5 s every 2.5 s pass.
    - One run in 7 at 0.6/1.0 failed the leader-loss test with "condition not met in time", a
      liveness timeout with the loop blocked 60% of the time. Not seen in 10 runs since.
  - Mutants caught:
    - ProposalLost for applied commands, by 5 tests;
    - NotLeader naming no leader, by 2;
    - check-quorum never stepping down, by 2;
    - never suppressing snapshot resends, by the resend test.
- **Not covered:** a leadership move at points other than right after a lookup, other than the
  "n,ms" delays tried. `test_processes.py` runs separate processes, and its leader lookups
  either only wait or are guarded already.

## Benchmarks

Dated 2026-12-07. `PYTHON_PORT.md` left two things unmeasured: how fast the Python node runs
against the TypeScript one, and what a cluster of real processes sustains. Two benchmarks now
measure both on this machine, an Apple Silicon Mac with 14 cores, with the load average at 3-5 from
other work. Neither runs in CI. Every figure below is from a rerun after the review's fixes, made
with the scripts as committed, except the profile and the sync probe, which say so.

- **`scripts/bench-node.ts` and `python/tests/bench_node.py`: the node alone.** Three nodes in
  one process with batching on and the default timings; messages are handed over in memory,
  storage and syncs are counted but not done. Node 1 wins an election, then proposes a window of
  W puts at a time and delivers rounds until all W are applied, for 20,000 entries. Each window
  gets one untimed run, then five timed ones. The two scripts are the same program: both print
  the messages delivered and the records persisted and synced, fail if any run's counts differ
  from the first's, and the two languages' counts were equal at every window (at window 10:
  8,012 messages, 25,506 records, 6,506 syncs). Per entry, for all three nodes together:

  | Window | TypeScript (Node 26.14) | Python 3.11.14 | Python 3.15.2 |
  | --- | --- | --- | --- |
  | 1 | 1.3-1.6 us | 26.2-27.4 us | 26.3-26.7 us |
  | 10 | 0.6 us | 9.8-9.9 us | 9.9-10.0 us |
  | 100 | 1.3 us | 33.9-35.2 us | 33.5-33.9 us |

  From the median entries a second, the Python node costs 19 times the TypeScript one at window 1,
  18 at window 10 and 26 at window 100. Python 3.15 is no faster than 3.11.
- **Per entry, the cost grows with the window, in both nodes.** Three timed runs each:

  | Window | TypeScript | Python 3.11 (10,000 entries) |
  | --- | --- | --- |
  | 30 | 0.7-0.8 us | 14.0-17.2 us |
  | 300 | 3.2-3.4 us | 92.0-92.4 us |

  `advanceCommitIndex` (`_advance_commit_index`) walks down from the last log index and stops at
  the first index a majority holds. A proposal appends an entry no follower has yet, so the walk
  goes down through every uncommitted entry to the commit index: O(W) per proposal. An
  acknowledgement covering the newest entries stops at once. It is called on every proposal,
  every successful AppendEntries reply, every end of a batch, a new leader's no-op, a
  configuration change and an InstallSnapshot reply. (Fixed since, in both nodes: "The commit
  index without the walk" below.)
- **`python/tests/bench_cluster.py`: three `tests.kv_server` processes on localhost**, talking to
  each other directly (no proxy). Each has its own directory under the system temporary
  directory, on the internal SSD, and kv_server's configuration: the default timings
  (elections after 150-300 ms) and `snapshot_threshold` 32 (since then, snapshots by size by
  default: "When to snapshot"). Clients run in 4 worker processes,
  each one `Client` with its share of the calls outstanding, 5 s measured after 1 s of warm-up
  per point.
  - A call counts if it finishes inside the window, with its whole latency, wherever it started.
    The script also reports the calls still open when the window closes and the oldest of them,
    and how many new terms began.
  - CPU is per server, from `ps`, as a percentage of one core.

  Puts, two runs (Python 3.11.14):

  | Sync | Clients | Writes/s | p50 ms | p99 ms | Leader CPU | New terms |
  | --- | --- | --- | --- | --- | --- | --- |
  | `F_FULLFSYNC` | 1 | 63, 63 | 13.7, 13.6 | 50.8, 48.9 | 6-7% | 0, 0 |
  | `F_FULLFSYNC` | 8 | 116, 106 | 70.7, 74.8 | 121, 119 | 7-8% | 0, 0 |
  | `F_FULLFSYNC` | 64 | 326, 526 | 138, 117 | 1,832, 208 | 10-15% | 3, 0 |
  | `F_FULLFSYNC` | 256 | 898, 601 | 270, 229 | 470, 2,793 | 7-24% | 0, 2 |
  | `fsync` | 1 | 1,958, 1,783 | 0.47, 0.52 | 0.9, 1.1 | 40% | 0, 0 |
  | `fsync` | 8 | 6,531, 6,014 | 1.2, 1.2 | 1.9, 3.4 | 82-84% | 0, 0 |
  | `fsync` | 64 | 10,520, 9,218 | 6.0, 6.3 | 7.9, 14.2 | 93-97% | 0, 0 |
  | `fsync` | 256 | 6,586, 5,756 | 38.9, 41.8 | 52, 87 | 95-99% | 0, 0 |
  | none | 1 | 1,998, 2,049 | 0.45, 0.45 | 1.1, 1.0 | 41% | 0, 0 |
  | none | 8 | 7,074, 7,126 | 0.93, 0.96 | 2.3, 2.2 | 83-86% | 0, 0 |
  | none | 64 | 10,695, 10,804 | 5.8, 5.8 | 10.7, 7.9 | 97-98% | 0, 0 |
  | none | 256 | 6,559, 6,420 | 38.3, 39.1 | 62, 68 | 98-99% | 0, 0 |

  - "None" is kv_server's `skip_sync`, which makes no sync at all. It is not a safe setting; it
    is the floor for what the disk costs.
  - Python 3.15.2 with no sync: 2,106, 7,910, 12,610 and 7,440 writes a second at 1, 8, 64 and
    256 clients, 11-18% more than 3.11 from 8 clients on, in one run.
  - Reads (`query`, ReadIndex), one run: 2,480, 10,396, 29,588 and 34,207 a second at 1, 8, 64
    and 256 clients with `F_FULLFSYNC`, and within about 4% of those with the other two modes. A read
    writes nothing, so the sync mode should not matter. The leader is at 96-99% CPU from 64
    clients on.
  - Client workers used 0-24% of a core each (1% or less under `F_FULLFSYNC`), so the clients
    were not the limit.
- **What limits it:**
  - **With `fsync` or none, the leader's CPU.** It is at 93-99% from 64 clients on. Throughput
    falls from 64 clients to 256: 9,218-10,804 against 5,756-6,586.
    - A profile of the leader at 256 clients with `fsync` (`--profile`, run before the review's
      fixes; it slows the servers to about 2,000 writes a second) shows where the time goes. Of
      7.8 s, 1.6 s were idle in `kqueue`. 4.8 s were in `_advance_commit_index` and what it
      calls, including 0.8 s applying entries. So the walk itself was about 4.0 s. 13,048 of its
      14,129 calls, and 3.8 s of the 4.8 s, came from `propose`. cProfile charges every call,
      and the walk makes about 1.7 million small calls, so its share unprofiled is smaller.
    - That the walk is why 256 clients get less than 64 is an inference from this profile and
      the window table above. It was not tested by removing the walk.
      (Tested since, by removing it: "The commit index without the walk".)
  - **With `F_FULLFSYNC`, the disk.** Every sync blocks the server's event loop: `_Host.sync`
    calls `storage.sync()` directly (`server.py`), and the module says so. There are two kinds:
    - one log sync per batch;
    - a checkpoint about every 32 applied entries (`snapshot_threshold`; by size since: "When to
      snapshot"), which makes four more,
      one after another, inside `persist()`: the checkpoint file, then the directory after the
      rename, after the new log is created, and after the old files are removed (`storage.py`,
      `_checkpoint`). (Two since: "Cheaper checkpoints".)
    - Run with kv_server's sync journal at 256 clients (3 s measured, plus warm-up and setup),
      the leader made 143 file syncs and 149 directory syncs: about 50 checkpoints, so about
      200 of its 292 syncs, two thirds, were for checkpoints. At 8 clients the leader made 252
      file and 38 directory syncs, so about a sixth. The review found this; the figures are from a rerun of its
      harness.
    - A probe (`fullsync_probe.py`, not committed) of 3 processes, each writing 100 bytes and
      calling `F_FULLFSYNC`, ran three 10 s runs before the review. The median sync took 14.0-14.4 ms. In one run, 17 syncs took over 150 ms and the
      longest took 431 ms. That is longer than the 300 ms longest election timeout.
- **New terms began under `F_FULLFSYNC` at one point in each write run** (3 terms at 64 clients,
  then 2 at 256), and at none of the 16 points with the other two modes. Both points have a p99
  of about 2 s (1,832 and 2,793 ms), which matches the client's `attempt_timeout` of 2 s: a call
  sent to a deposed leader waits that long before trying another server.
  - That a blocked loop let an election timeout pass is an inference. It fits: a leader cannot
    send heartbeats while it syncs, one checkpoint was four syncs (two now), and single syncs reached
    431 ms in the probe. The servers' logs were not kept. (Traced since: "Cheaper checkpoints".)
  - Before the review's fixes, a run at 8 clients finished about 40 writes in 5 s while
    leadership moved. That script counted only calls that started and finished inside the
    window, so it dropped calls stalled across it, and what the clients saw then is not known.
    The script now counts calls by when they finish, and reports the calls still open at the
    end.
- **Not measured:**
  - more than one machine, so no network latency;
  - a disk other than this Mac's SSD;
  - Linux;
  - a large state machine (the node benchmark writes 100 keys, the cluster one at most about
    2,600, all short);
  - a `snapshot_threshold` other than 32 (since: 1,024, in "Cheaper checkpoints");
  - the TypeScript node on a real host, which does not exist: the simulator is its only host.

## The commit index without the walk

Dated 2026-12-07. The benchmarks above found that a leader's `advanceCommitIndex` walked down
through every uncommitted entry on each proposal, so its cost per entry grew with the number in
flight. Both nodes now compute the same answer without the walk.

- **The highest index a majority holds is the majority-th highest of what each server counts
  toward.** The number of servers holding index n can only fall as n rises, so that value, clamped
  to the last index, is the n the walk found. Each server counts toward:
  - the leader itself, only while it is a voter: its last index, or with batching the last index
    below what is not yet synced (all of it under `batchCountsUnsynced`);
  - each peer: its match index;
  - under `countLearnerAcks`, the server being caught up: its match index.
  So the cost is a sort of one value per voter, not one count per entry.
- **The term rule is kept exactly.** The walk committed only entries of the current term, and
  stopped at the first entry from the top that was not, so it committed n only if every entry from
  n to the end was of this term. The node keeps the lowest such index (`termRunStart`), keyed by
  term and computed only while leading, when it walks down through the current term's entries
  once.
  - A leader's log changes only by its own appends, all of its term, and by compaction, which
    leaves the indexes above it alone. A leader ignores AppendEntries in its own term (`node.ts`,
    `handleAppendEntries`), and a node can only lead again in a later term, which recomputes the
    value.
  - AppendEntries and InstallSnapshot also clear it, as a safeguard, though that cannot matter
    today. A leader returns from both handlers before touching its log, and no node leads twice
    in one term: `becomeLeader` is reached only from a candidate, which `startElection` makes in
    a new term, or under `preVoteElects` from a won pre-vote, in the term it asked about. So
    removing either reset changes nothing (the two mutants that survive, below).
- **The leader's list is kept sorted as it is built** in the TypeScript, by insertion: a handful
  of voters. With `sort()`, the node at one entry in flight made about 18% fewer entries a second than
  the walk, which stopped after one index there. The Python sorts; behaviour is the same.
- **Checked:**
  - **The TypeScript node behaves exactly as before.** Every simulator in the test suite was
    recorded with `RECORD_DIR` (29,808 planted-bug recordings), and 50 seeds of each of the 8
    profiles with `record.ts` (400 runs), with the committed code and with the change. The
    recordings, decompressed, are identical. The suite passes, 223 tests.
  - **The Python node replays all 30,208 recordings exactly** (36,005 incarnations), and passes
    its suite (113 tests).
  - **Mutants**, each run against the replays. Five fail replay: dropping the term rule (41
    recordings fail), counting the leader's unsynced entries (932), taking one past the
    majority, starting the run one index low, and counting the caught-up server without its
    planted bug. Two survive: removing either reset, as above.
  - **Few recordings exercise the bugs this touches**: `batchCountsUnsynced` 2,
    `commitOldTermEntries` 51, `countLearnerAcks` 48, `preVoteElects` 20, none with two bugs at
    once. So the review also fuzzed the committed walk against the new code on 200,000 random
    leader states (voter lists with duplicates or without the leader, match indexes past the
    end, every combination of the three bugs): no difference, rerun here with the same result.
    A second fuzz kept the cache across 230,539 steps of appends, acknowledgements, compaction
    and new terms, with no difference (the review's run).
- **Measured**, with the scripts from "Benchmarks", the load average about 5-21 from other work.
  - Per entry, the node alone (five runs; before, from "Benchmarks"):

    | Window | TypeScript before | TypeScript now | Python 3.11 before | Python 3.11 now |
    | --- | --- | --- | --- | --- |
    | 1 | 1.3-1.6 us | 1.5-1.7 us | 26.2-27.4 us | 26.1-27.3 us |
    | 10 | 0.6 us | 0.5 us | 9.8-9.9 us | 6.5-6.6 us |
    | 30 | 0.7-0.8 us | 0.3-0.4 us | 14.0-17.2 us | 5.0-5.1 us |
    | 100 | 1.3 us | 0.3-0.4 us | 33.9-35.2 us | 4.6-4.7 us |
    | 300 | 3.2-3.4 us | 0.3-0.4 us | 92.0-92.4 us | 4.6 us |

    "Before" at windows 30 and 300 is from three runs (Python: 10,000 entries). The cost per
    entry no longer grows with the window. The message, record and sync counts are
    the same as before at every window. The Python node now costs about 13-18 times the
    TypeScript one (from the median runs). The TypeScript column is the final code, with the
    load average at 21; at one entry in flight, measured back to back with the committed code,
    it makes 2-6% fewer entries a second (medians 669,439-693,823 against 709,007-712,001).
  - The three-process cluster, puts, Python 3.11 (`fsync` and none in two runs, `F_FULLFSYNC`
    in one):

    | Sync | Clients | Writes/s before | Writes/s now | p50 ms now |
    | --- | --- | --- | --- | --- |
    | `fsync` | 64 | 9,218-10,520 | 14,581-15,774 | 4.0-4.2 |
    | `fsync` | 256 | 5,756-6,586 | 12,749-13,063 | 19.3-19.8 |
    | none | 64 | 10,695-10,804 | 15,345-16,109 | 3.8-4.0 |
    | none | 256 | 6,420-6,559 | 12,557-13,222 | 19.0-19.6 |
    | `F_FULLFSYNC` | 64 | 326-526 | 569 | 110 |
    | `F_FULLFSYNC` | 256 | 601-898 | 1,023 | 234 |

    The leader is still at 94-98% CPU from 64 clients on, and 256 clients still get 13-18% less
    than 64, so something else in the leader grows with the load. Not profiled yet. (Profiled
    since: "When to snapshot".) No new terms
    began at any point in these runs. Under `F_FULLFSYNC` the disk still limits it, as before;
    one run is not enough to say the leadership changes have gone. (They have not: "Cheaper
    checkpoints".)

## Cheaper checkpoints

Dated 2026-12-07. "Benchmarks" left the leadership changes under `F_FULLFSYNC` as an inference:
that a sync blocking the event loop let an election timeout pass. This section tests that, then
halves what a checkpoint costs. It does not remove the leadership changes.

- **Tracing (`kv_server` and `bench_cluster --trace DIR`).** Each server appends JSON lines to
  `DIR/trace-SYNC-ID.jsonl`:
  - every `Storage.sync` ("sync") and `Storage._checkpoint` ("ckpt"), with its duration;
  - every time the event loop wakes 50 ms or more late ("lag", checked every 10 ms);
  - every change of role or term ("role").
  `--election MIN,MAX` and `--snapshot-threshold N` set the matching `RaftConfig` fields, so a
  run can test one cause at a time. `--trace` and `--profile` now create their directory.
- **What the traces showed** (six runs, 64 then 256 clients, `F_FULLFSYNC`, before this change):
  - The event loop stalled for up to 2.0 s. Checkpoints took up to 1.6 s, against a median of
    29-47 ms per server, and were inside most of the long stalls. Some long stalls were only
    partly covered by a sync or a checkpoint.
  - New terms began in 4 of the 6 runs. With election timeouts of 1-2 s (instead of 150-300 ms),
    in 2 of 6, and those elections followed the leader stalling 1.1-1.8 s in a checkpoint: Raft
    working as designed, on a leader that could not send heartbeats.
  - With `snapshot_threshold` 1,024 (instead of 32), new terms began in 3 of 6 runs. At 256
    clients the runs got 1,473-3,371 writes a second against 385-952, and 2,573-3,371 in the five
    in which no new term began at that point.
  - A probe of `F_FULLFSYNC` alone (not committed) found single syncs of up to about 163 ms
    with one writer and about 761 ms with three. The three servers share one SSD, which
    makes the stalls longer than three machines would see.
  - A second hypothesis, that the host handled a late election timer before an AppendEntries
    already queued on its socket, was tested by freezing all three servers at once (`SIGSTOP`)
    for 1 s, ten times: no new term began. It was not pursued.
- **The change (`raft_kv/storage.py`).** A checkpoint made four syncs, one after another, on the
  event loop: the checkpoint file, then the directory after the rename, after creating the new
  log, and after deleting the old generation. It now makes two:
  1. it creates `log-N`;
  2. it writes, syncs and renames `checkpoint-N`;
  3. one directory sync makes both names durable.
  Deleting the old generation is not synced: a file that comes back after a crash belongs to an
  older generation, and the next open deletes it.
  - Creating the log first leaves one new state after a crash: a `log-N` with no `checkpoint-N`.
    Nothing is written to the new log until `persist()` returns, which is after the directory
    sync, so such a log is empty. Opening deletes an empty one and refuses one that holds
    anything, as before for a log with no checkpoint at all.
  - Opening now ends with one directory sync. A crash between the rename and the directory sync
    can leave both new names in place, readable, and not durable. A restarted server would then
    sync records into that log, and a power cut could take the names, and those records, with
    it. The old order synced the directory after creating the log, so it did not have this hole.
    The review found it; the first version synced the directory only when opening had to create a
    missing log. The same sync makes opening's deletions durable.
- **Tests (`tests/test_power_cut.py`, `CheckpointCrashTest`).**
  - A checkpoint is made to fail at each of its file-system calls in turn, then the power cut
    (`cut_to_journal`) runs: once losing everything unsynced, and twice with the unsynced tails
    damaged at random (seeds 0 and 1). Each time, opening must
    give an in-order prefix of the records holding every synced one, and the storage must take a
    further checkpoint and a synced record that survives reopening.
  - A checkpoint makes exactly two syncs.
  - The same at every call, but the server restarts before the power cut and syncs one more
    record, which must survive; and a crash inside the very first open, then the same. Both failed
    before the directory sync at the end of open (6 of the crash points, and the first open).
  - An empty orphan log is deleted and a written one refused.
  - A log recreated by open keeps what was synced to it through a power cut.
  - An old generation brought back after a crash (the deletions are not synced) is ignored and
    deleted again. The power cut (`cut_to_journal`) cannot produce this, because it treats every
    unsynced deletion as having landed, so the test builds it by hand.
  - Eight mutations each fail a test:
    - no directory sync after the rename;
    - the directory sync replaced by a second sync of the new log (still two syncs, so the count
      alone does not catch it);
    - the log created after the directory sync;
    - no sync of the checkpoint file;
    - a non-empty orphan deleted;
    - an empty orphan kept;
    - the orphan test with `>=`;
    - no directory sync at the end of open.
  - The count test counts every `fsync` and `F_FULLFSYNC` call inside `persist()`, not which
    file each one synced.
  - 120 tests pass; mypy is clean for macOS and Linux.
- **Measured** (six runs each, back to back, load average 3-6, `F_FULLFSYNC`):

  | | Before | Now |
  | --- | --- | --- |
  | Checkpoint, median per server | 29-47 ms | 17-24 ms |
  | Writes/s at 64 clients, median of 6 (range) | 447 (257-499) | 618 (213-687) |
  | Writes/s at 256 clients, median of 6 (range) | 881 (385-952) | 1,305 (910-1,512) |
  | Runs in which a new term began | 4 of 6 | 4 of 6 |

  - Each median is the mean of the middle two runs (618.5 and 1,305.5), rounded down. The load
    average was about 3.5 for the runs before and about 5.5 for these.
  - The elections remain: six in the four runs. Before five of them, the leader's event loop had
    stalled for 0.36-2.2 s, in a stall that ended within the second before a server first became
    a candidate in the new term. Inside each stall was a checkpoint of 0.6-1.0 s or a sync of
    0.12-0.44 s. Before the sixth, the leader's trace shows no stall of 50 ms or more in that
    second. In the run with the most new terms, all three servers' log syncs had a p99 of
    434-451 ms: the shared disk, not the checkpoint.
  - What would remove them is a sync that does not block the event loop, for instance on a
    thread. Not done: it changes when `persist()` and `sync()` return relative to the node's
    other work, which the Host contract and the power-cut tests would have to cover.

## When to snapshot (dissertation section 5.1.2)

Dated 2026-12-07. "The commit index without the walk" left the leader at 94-98% CPU from 64
clients on, with 256 clients getting 13-18% fewer writes than 64. This finds why, and changes when
the Python server snapshots.

- **Why.** Both cores snapshot every `snapshot_threshold` applied entries, 32 by default.
  A snapshot holds the session table, one entry per client, so it grows with the clients. The
  Python host serializes it three times each time: a copy in `Server._snapshot`, `persist()`'s
  encode, and the checkpoint. So the work per write grew with the client count.
  - cProfile of the leader (`bench_cluster --profile`, `fsync`), per write, from 64 to 256
    clients: the snapshot copy rose from 5.0 to 12.6 us, the checkpoint's encode from 2.9 to 6.5,
    and all JSON encoding from 17 to 30 us with the same number of calls.
  - Unprofiled, `fsync`, two runs each: with `snapshot_threshold` 32, 13,365-14,296 writes a
    second at 64 clients and 11,469-11,520 at 256; with 1,024, 15,933-16,543 and 18,977-19,927.
    With fewer snapshots, 256 clients got more than 64.
- **The rule.** The dissertation's section 5.1.2, "When to snapshot", calls a fixed size the
  simple strategy, one that "can result in needlessly large logs for small state machines", and
  gives the better one: snapshot "once the size of the log exceeds the size of the previous
  snapshot times a configurable expansion factor". Its example is a factor of 4: about 20% of the
  disk's bandwidth goes to snapshots, and the disk holds about 6 times the state. The same
  chapter recommends snapshotting after every entry during development and adding such a policy
  afterwards. A fixed 32 is the development setting.
- **The change (`raft_kv/server.py`, `raft_kv/storage.py`).**
  - `Server(snapshot_expansion=4.0)`. After every entry applied, the server compares the log
    file's bytes since the newest checkpoint (`Storage.log_bytes`) with that checkpoint's bytes
    (`Storage.checkpoint_bytes`, as written, or as read back on open).
  - The node counts entries, not bytes, and reads `config.snapshot_threshold` at each check.
    Short of the limit, the server sets the threshold to `sys.maxsize`. Past it, the server sets
    the threshold to the entries applied since the last snapshot, so the node takes one at the
    end of that apply round, but never below the configured threshold. The node is built with
    the server's config, which is a copy of the caller's.
  - `snapshot_expansion=None` keeps the fixed threshold, and a threshold of 0 still turns
    snapshots off. Before the first snapshot, the checkpoint is the empty first one, so the
    first snapshot comes at the configured threshold, as before.
  - The cores, the simulator and every recording are unchanged: only the Python host decides.
- **The review** found the first version's flaws:
  - That version estimated the log's bytes as entries times a lifetime average entry size.
    After a shift from small entries to large ones, the reviewer's reproduction let the log
    reach about 6,000 times the snapshot.
  - `snapshot_expansion=1e308` crashed inside `host.snapshot()`, after the node had already cut
    its log.
  - The estimate also left out the log's framing, terms and sync marks, about 3.7 times the
    counted bytes for small entries.
  - No test pinned the threshold after a restart.
  - The new test class sat below `unittest.main()`.

  Measuring the files instead removes the first three; the rest are fixed. The second
  version's own mutants found one more gap: no test crossed the limit twice, so not restarting
  the count at a snapshot survived. Without that restart, the node would never snapshot again
  after its first.
- **Tests (`tests/test_server.py`, `SnapshotExpansionTest`).** The test reads the files' sizes
  from the directory, not from `Storage`:
  - The threshold stays at `sys.maxsize` until the log reaches 4 times the checkpoint, then
    opens at the entries applied. The same holds again after a snapshot, and after a snapshot
    restored with 40 entries applied before it.
  - The caller's expansion is used.
  - The configured threshold is a floor.
  - A restart reads the checkpoint's size back.
  - `None` keeps the threshold fixed, and the caller's config is not changed.
  - A threshold of 0 stays 0.
  - The expansion must be positive and finite: 0, -1, NaN, infinity, "4" and `True` are
    refused, and 1e308 means no more snapshots, not a crash.
  - In a three-server cluster, there are fewer snapshots than with a fixed 32, and snapshots
    go on after a whole-cluster restart.
  - Ten mutations each fail a test:
    - no floor;
    - the expansion ignored;
    - the count not restarted at a snapshot;
    - the count not restarted at a restore;
    - the config not copied;
    - a threshold of 0 not kept;
    - no wait for the bytes;
    - an expansion of 0 accepted;
    - the checkpoint's size not read on open;
    - the checkpoint's size not kept on write.
  - 128 tests pass, and mypy is clean for macOS and Linux.
- **Measured** (three runs each, back to back, load average 4-6, writes a second, median and
  range):

  | Sync | Clients | Fixed 32 | Expansion 4 |
  | --- | --- | --- | --- |
  | `fsync` | 64 | 14,373 (14,137-14,435) | 16,864 (14,043-16,908) |
  | `fsync` | 256 | 12,172 (12,075-12,391) | 20,527 (20,448-20,768) |
  | `F_FULLFSYNC` | 64 | 621 (617-633) | 873 (529-880) |
  | `F_FULLFSYNC` | 256 | 1,342 (1,275-1,406) | 2,974 (2,816-2,987) |

  - Each leader took 227-313 checkpoints a run instead of 1,644-2,589 under `fsync`. A snapshot
    is the same size either way, because it depends on the state, not on how often it is taken.
    Checkpoints took a median of 0.6-0.7 ms under `fsync` and 17-26 ms under `F_FULLFSYNC`, and
    the fixed runs' medians were 0.5-0.6 and 15-23 ms.
  - New terms began at one point in 2 of the 3 expansion runs, and in none of the 3 fixed ones.
    - Under `fsync`, the leader alone stalled 309 ms, longer than the shortest election
      timeout (150 ms), inside one checkpoint that took 299 ms against its usual 0.6 ms. The trace
      does not say why that checkpoint was slow. 1.75 s later, a stall of about 540 ms hit all
      three servers at once.
    - Under `F_FULLFSYNC`, the leader's log syncs took 120-374 ms in the second before, with a
      737 ms stall, as in "Cheaper checkpoints".
    - Three runs cannot tell this from the fixed runs; "Cheaper checkpoints" saw new terms in 4
      of 6 fixed runs.
  - Under `fsync` with expansion 4, the leader was at 94-98% CPU at every point where
    leadership did not move, so the CPU still limits it there.
- **Not done:** `persist()` still encodes a snapshot record only to check it can be encoded, then
  the checkpoint encodes the state again. That is now once per snapshot, not every 32 entries.
  (Done since "One encoding per snapshot".)

## Fewer copies per write

Dated 2026-12-07. After "When to snapshot", the leader under `fsync` was still at 94-98% CPU.
The profile showed no single large cost left, so this removes the ones that bought nothing.

- **The profile** (cProfile, leader, `fsync`, 256 clients; busy time per write, excluding the
  wait in `kqueue`, 126 us under the profiler):
  - asyncio 26%;
  - JSON 23%;
  - the server's own code 14%;
  - other built-ins 11%;
  - the node 9%;
  - system calls 6%;
  - session, storage and transport 3-4% each.

  JSON was 6 encodes and 5 decodes per write. Three pairs were I/O: the client's request, the
  log record and the answer. Four were copies:
  - `_command_copy` when a write is proposed;
  - in `_apply`, the command before the state machine sees it, so the log's entry cannot change;
  - in `_apply`, the result before the caller gets it, so it is not the session table's record;
  - in `session._run`, the result again, so a first answer and a repeat's agree after a
    snapshot.

  Each `_wait` also went through `asyncio.shield`.
- **The ceiling first.** A scratch copy with all four copies and the shield removed, three runs
  interleaved with the committed code (writes a second, `fsync`):

  | Clients | Committed | Ceiling copy |
  | --- | --- | --- |
  | 64 | 16,827-17,402 | 19,503-20,031 |
  | 256 | 19,630-20,651 | 25,177-25,901 |

  The shield alone gave 17,829-18,136 and 21,686-21,979, and the copies alone gave
  17,878-18,774 and 21,721-23,547, against 16,904-17,236 and 20,592-20,775 interleaved with
  them. Both parts count.
- **What is safe to remove.**
  - **The shield.** Git history gives no reason for it; it came with the first version of the
    server. Without it, a timeout or a cancellation cancels the call's future itself.
    `drop()` cancelled it anyway right after, and every place that completes one skips it once
    it is done: `_apply`, `_read_ready`, `_fail_all`, `_restore` and `_after_batch`.
    One thing changes: `Task.cancel()` cancels the future at once, and `drop()` runs only when
    the task resumes. In between, an entry can apply or a read can come ready, so the `done()`
    checks in `_apply` and `_read_ready` are now needed, not just defensive.
  - **A remote client's command** is not copied: it was just decoded from the wire and nothing
    else holds it. It is still checked for depth and size (`_command_text`). The request goes
    through a new `_propose_remote` instead of the public `propose_in_session`.
  - **A remote client's result** is not copied: the response only encodes it. The session
    table's record is already detached from the application (`session._run`) and is replaced,
    never changed in place.
  - **In-process callers** of `propose` and `propose_in_session` still get their own copies,
    both of their command and of the result.
  - The copy before the state machine and the one in `session._run` stay: the state machine is
    the application's code.
- **Tests** (`tests/test_server.py`):
  - an in-process caller changing a result it got does not change what a repeat of the same
    command returns, or the state;
  - a call that times out, or whose caller is cancelled, leaves nothing in `_proposals`,
    `_reads` or `_waiting`;
  - an entry applied after its caller was cancelled is skipped, and others at its index are
    answered;
  - so is a read that comes ready after its caller was cancelled, and `_fail_all` skips a
    cancelled future.
  - `tests/test_client.py`'s retry test delayed answers by patching `propose_in_session`; it now
    patches `_propose_remote`, which remote commands go through.
  - Eight mutations each fail a test:
    - the result never copied;
    - copying off by default;
    - a remote command not checked;
    - no `drop()` on a timeout;
    - no `drop()` on a cancellation;
    - `_apply` answering done futures;
    - `_read_ready` answering them;
    - `_fail_all` failing them.
  - 132 tests pass; mypy is clean for macOS and Linux.
- **The review** found no fault, and found the last two checks untested. It compared the old
  and the new `_wait` on 3.11 and 3.15 in five orderings of result, timeout and cancellation: a
  caller sees the same outcome in each.
  - It also found a bug from before this change: a command holding a lone surrogate (`"\ud800"`)
    stops the leader. `_command_text` checks with `json.dumps`'s default ASCII escaping, which
    accepts it, while storage and the transport encode UTF-8, which cannot hold one. Reproduced
    in-process; fixed separately.
- **Measured** (three runs, interleaved with `c42af70`, load average 3-9, writes a second):

  | Sync | Clients | Before | Now |
  | --- | --- | --- | --- |
  | `fsync` | 64 | 16,947 (16,642-18,039) | 18,649 (18,344-19,117) |
  | `fsync` | 256 | 20,621 (19,870-21,424) | 22,875 (22,683-22,989) |
  | none | 64 | 18,556 (17,900-19,119) | 20,289 (19,903-20,647) |
  | none | 256 | 21,215 (21,136-21,230) | 24,229 (23,256-24,457) |

  Medians, with ranges. 9-14% more at every point. The ceiling copy also dropped the two copies
  that stay; it was measured at another time, so the gap to it is not a measure of them.
- **Not done:** asyncio's own cost per write. That is a task per client request, a future, a
  timeout handle, and the inbox's scheduling. It is the largest share left, and lowering it
  means restructuring how client requests are served.

## A lone surrogate stopped the leader

Dated 2026-12-07. Found by the review of "Fewer copies per write". JSON can carry a lone surrogate
(`"\ud800"`), and Python decodes it to a `str` that UTF-8 cannot encode. `_command_text` checked
commands with `json.dumps`'s default ASCII escaping, which accepts one; storage and the transport
write UTF-8, which raised `UnicodeEncodeError` on the append and fail-stopped the leader.

- **Reproduced from a remote client, before the fix:** one request stopped the leader with a
  surrogate in the command, and another with one in the client id. Nothing reached disk or a
  peer: `node.propose` persists before sending, and storage encodes before it writes.
- **Refused at the edge:** `_command_text` now encodes as the log does, UTF-8 with
  `ensure_ascii=False`, and a command that cannot be encoded is `ValueError` in process and
  `BadRequest` remotely. `valid_client_id` refuses an id that cannot be encoded, both on a
  request and in `is_envelope` at apply. No old log can hold such an id, since writing one
  crashed.
- **What the server records:** a session's recorded outcome goes into snapshots. A result with
  a lone surrogate is now `BadResult`, which includes in-process `propose()` without a session,
  where the result was returned before. A `CommandFailed` message with one is escaped
  (`backslashreplace`), so the recorded text is the same on every replica.
- **Responses:** a query's result can echo the query, so it can hold one. Such a response goes
  as ASCII-escaped JSON (`transport.encode(ascii=True)`), which decodes to the same string.
  Before, encoding raised in the answering task and the client never heard back. A `QueryFailed`
  message is escaped too.
- **The size limit is now UTF-8 bytes.** Before, it counted the ASCII-escaped text, 6 bytes for
  `é` and 12 for a character above U+FFFF, against 2 and 4 stored. The review computed a full
  AppendEntries of 64 maximum-size commands for each character class: about 33.6 MB against
  the 67.1 MB `max_frame`, so it still fits. "Under half" was already slightly off for ASCII
  commands, by the envelope (33,578,472 bytes against 33,554,432).
- **Tests:**
  - remote requests with a surrogate in a command's value, a command's key and the client id
    get `BadRequest` and every server keeps running, while a query echoing one is answered with
    the same string and a failing one with an escaped message (`tests/test_client.py`);
  - a command of `é`s over a third of the limit as escapes, but under it in UTF-8, is taken,
    and one over it in UTF-8 is refused;
  - in process, `propose` and `propose_in_session` refuse one in a command or a client id
    (`tests/test_server.py`);
  - a result with one is `BadResult` and is still applied, a failure message with one is
    escaped, and the session table's snapshot encodes as UTF-8 (`tests/test_session.py`).
  - Eight mutations each fail a test:
    - the size measured with ASCII escapes;
    - the client id not checked;
    - the result not checked;
    - `message()` not escaping;
    - no ASCII fallback for responses;
    - the query message not escaped;
    - the `ascii` flag ignored;
    - the failure message not escaped.
  - 135 tests pass, and mypy is clean for macOS and Linux.
- **The review** found no entry point left open. It also sent a surrogate as raw UTF-8 bytes
  with no escape (`\xed\xa0\x80`), which `json.loads` decodes with `surrogatepass`; that is
  refused too. It confirmed that all the new tests fail against the previous code. It found the
  `message()` on `BadResult` unreachable, so that was removed, and found two gaps that stay
  open:
  - **A state machine's own snapshot data.** An application that makes a lone surrogate from a
    valid command (`chr(0xD800)`) puts it in `snapshot()`, and every replica stops at its next
    snapshot. That is the application breaking its contract, as a snapshot holding a set would.
    The `StateMachine` docstring now says JSON-ready includes UTF-8.
  - **Response size.** The ASCII fallback can triple a response: the review got a 72 MB answer
    to a 24 MB query, over the client's 64 MB frame limit, which closes that connection. The
    server stays up, and responses were never bounded: a large query result had the same
    exposure before.

## Disk I/O off the event loop

Dated 2026-12-07. "Cheaper checkpoints" left leadership changes under `F_FULLFSYNC` unexplained in
part: some long event-loop stalls were only partly covered by a sync or a checkpoint. This finds
why, and moves every disk operation off the event loop.

- **A sync on a thread alone was not enough** (built first, measured, not kept as it was).
  - `F_FULLFSYNC` on a thread releases the GIL: during 200 of them, the main thread's longest
    gap was 0.46 ms (a probe, not committed).
  - With syncs on a thread and everything else as before, new terms still began: 2 of 6 points
    against 1 of 6 inline, 3 interleaved runs each. Traced: single syncs took up to 613 ms on the
    leader and 100-300 ms on followers, finishing in steps of about 119 ms.
  - **Why the loop still stalled:** a probe (not committed) wrote 200 bytes every millisecond
    while another thread ran `F_FULLFSYNC` in a loop. Each write took 3.3 ms at the median and up
    to 18 ms, to the same file or another one. So a plain `write(2)` waits while the drive
    flushes, and the event loop did the writes. That it waits for the flush in progress is an
    inference from those figures and the 119 ms steps.
- **The change.**
  - **`Storage.run_on(submit)`:** `persist()` and `sync()` do their bookkeeping at once (the
    record encoded, the state folded, the log's size and generation, the sync mark's size). Their
    disk I/O goes to one thread in order: appends, syncs with their marks, checkpoints and
    deletions. The files end up as if each call had written in turn. After an operation fails,
    every later one fails rather than write past a gap.
  - **`Server(disk_thread=True)`, the default, holds effects.** The node calls `sync()` and then
    acts as if the disk had the data. So what anyone outside the process could see is held until
    every sync it may rest on is done:
    - the messages it sends, and the answers to clients' commands and reads (`add_server` and
      `transfer_leadership` answer at once: they tell of no committed state);
    - an effect after a `persist()` in the same batch, which waits for the sync the batch has not
      asked for yet.

    From outside, that is the same as the node having waited. Applying to the state machine is
    not held, since `snapshot()` must see every applied entry; what was applied is seen only
    through an answer or a snapshot sent, and both wait for the syncs they rest on. Only one
    sync is in flight; the next covers every request made meanwhile.
  - **A leader's AppendEntries, InstallSnapshot and TimeoutNow go at once,** once their term is
    on the disk: a leader may send entries before its own disk has them (dissertation section
    10.2.1). An AppendEntries' `leaderCommit` is cut to the commit index that every finished
    sync covers. An InstallSnapshot cannot be cut, so one reaching past that index waits for
    the syncs (added after a second review; see below). Without this, heartbeats waited behind
    the leader's own slow syncs.
  - **`stop()`** fails callers at once, then waits for the disk thread to finish what it was
    handed (as the OS would write what it holds after a crash) and to close the files.
    `disk_thread=False` does all of it inline, as before.
- **The review** derived the safety argument from `node.py` and found two violations in the first
  version, both reproduced (3 of 3) and both fixed:
  - **A single-voter leader sent AppendEntries before its term was synced.** It wins at once in
    `_start_election`, before any sync. A learner sent entries of that term would keep them
    after a power cut, while the restarted leader wrote others at the same indexes in the same
    term: two logs, one term. Fixed: a message goes at once only if its term is durable.
  - **An answer settled in the middle of a batch went out before the sync it rested on was
    asked for.** A follower installing a snapshot answers waiting follower reads before the batch
    ends; the snapshot's checkpoint was still queued. Fixed with the "persisted since the last
    sync request" rule above.
  - It found the test harness's power cuts did not catch effects released early: with `fsync`
    at about 0.02 ms the window is nearly zero. `test_processes`' power-cut test now runs with
    30 ms added to each sync (kv_server's `sync_delay_ms`). Against a host that never holds
    effects, the cut then lost 6, 22 and 38 acknowledged writes in three runs; the change kept
    every write in three.
  - It found that recording a file's size before its sync in the sync journal, which the first
    version did "because the loop goes on appending during a sync", changed nothing. Every write
    and sync of a data directory runs on one thread, so nothing appends during a sync: 16,053
    journaled syncs, 0 differences. That change was reverted.
  - Smaller findings, fixed:
    - a failed `start()` now shuts the disk thread down, which closes the files;
    - three comments still described the old design.

    Not changed: `stop()` waits on the disk with no timeout, so a hung disk hangs it, and the
    disk queue has no bound of its own. (Measured later, 2026-12-08: a follower whose every sync
    took 50 or 300 ms longer, under 128 clients and about 18,000 committed writes a second, had
    at most 5 and 26 operations queued for its disk, sampled each second for 8 s; it kept within
    about 400 entries of the leader. One sync runs at a time and covers every write queued before
    it, so a slow sync lets writes gather but not grow without bound, as long as the writes
    themselves keep up.)
- **Tests:**
  - `tests/test_storage.py`: with a queue run by hand, nothing is written until it runs, the files
    then hold the calls in order with marks that claim only what came before them, a checkpoint
    takes effect when it runs, and nothing is written after a failure;
  - `tests/test_server.py`, `BackgroundSyncTest`, with syncs held at a gate per server:
    - answers wait for their sync, and 20 sync requests made while one is held share the next;
    - a follower replies only after its own sync;
    - a leader announces no commit that counted its unsynced log, even when a second sync is
      asked for while the first is out;
    - a leader with its sync held for 2.5 s keeps sending heartbeats, and keeps its term;
    - a single voter sends a learner nothing until its term is synced, and after a power cut
      the two agree (the review's reproduction);
    - a follower read answered by a snapshot install waits for its checkpoint (the review's
      reproduction; by 2026-12-08 its read found an earlier sync still out, so it no longer
      fails without the mid-batch rule, "The rest of the named mutants");
    - stopping fails callers at once, then waits for the disk;
    - a failing sync stops the server;
    - `disk_thread=False` still works.
  - Ten mutations each fail a test, among them (of these, effects in mid-batch not held failed
    no test by 2026-12-08, when the list in "Mutants kept as a list" took them in; a direct test
    covers it since, "The rest of the named mutants"):
    - effects never held;
    - effects in mid-batch not held;
    - leader messages sent whatever their term;
    - every message held;
    - no `leaderCommit` cap;
    - the safe commit taken with a sync outstanding;
    - no next sync;
    - no stop after a failed operation;
    - a mark counting itself;
    - `stop()` not waiting.
  - 145 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Measured** (three runs, interleaved with `--inline-io`, load average 2.6-6.3, writes a
  second; 150-300 ms election timeouts):

  | Sync | Clients | Inline | Disk thread |
  | --- | --- | --- | --- |
  | `fsync` | 64 | 18,207 (15,715-18,341) | 16,605 (16,438-16,780) |
  | `fsync` | 256 | 22,712 (21,103-22,996) | 20,397 (19,600-20,812) |
  | `full` | 64 | 673 (607-843) | 1,688 (1,597-1,791) |
  | `full` | 256 | 2,869 (2,777-3,085) | 5,939 (5,504-6,093) |

  Medians, with ranges. Under `F_FULLFSYNC` the disk thread gives 2-2.5 times the writes at
  half the median latency (34-44 ms against 67-84 ms). It also lets one sync cover more, since
  the leader goes on batching while the disk flushes. Under `fsync` it costs about 9-10%: a
  thread handoff per operation, against syncs of about 0.02 ms here.
  - **Event-loop stalls over 100 ms** (`full`): none in any of the three disk-thread runs, against
    3-9 a run inline, the longest 1,034 ms. Earlier traces of the disk thread showed stalls of
    about 230 ms while the trace writer wrote from the event loop; they went away when it got a
    thread of its own, so the trace most likely caused them.
  - **New terms**: none at any disk-thread point; inline, 2 of 6 (later runs under heavier load
    had them with the disk thread too: "A learner lost to a dead connection", below). In an earlier set, on this
    change before the review's fixes, a leader still stepped down (the quorum check, after 150 ms without a reply).
    Its followers' replies were waiting on their own syncs of 125-255 ms, and a follower cannot
    truthfully reply sooner than its disk. (It can, with less: a copy promising only what its
    disk has, "A leader that heard from no one", below.) With 500-1000 ms election timeouts, three runs of that
    version had no new terms and no stalls (inline: new terms in one, stalls up to 767 ms).
    Elections can still begin whenever one disk sync outlasts the election timeout. Three servers
    sharing one SSD make that likelier than separate machines would.
- **A second review, after the change was pushed,** found a safety violation the first missed,
  reproduced it, and found two mutations no test caught:
  - **A leader sent a snapshot of state its disk did not have.** The node counts its own log
    once it has asked for the sync, so a leader can commit, apply and snapshot past what its
    disk holds. AppendEntries' `leaderCommit` was cut to what finished syncs cover, but an
    InstallSnapshot went at once, and its receiver takes it as committed. A voter receiving it
    is harmless (it then holds the entries itself); a learner is not. One voter committed x
    with its sync held and sent learner 2 a snapshot holding x; after a power cut it restarted
    without x and wrote y, and 2 kept x with a commit index ahead of the leader's (reproduced
    twice against the pushed commit). Inline, the commit is counted only after the sync
    returns, so this came in with the disk thread. Fixed: an InstallSnapshot whose
    `lastIncludedIndex` is past the safe commit while a sync is out is held until the syncs
    are done. This section's earlier claim that everything outside the process could see was
    held was false until then.
  - **No test checked that followers hear what each finished sync covers.** With
    `_after_batch` never recording a commit, every test passed: the cap is lifted once syncs
    are idle. Under steady load a sync is always out and followers' commit index would stall.
  - **No test checked when a new term counts as durable.** Tagging a term written during a
    sync with that sync, rather than the next, passed every test.
  - **A review of that fix found it could stall a learner's catch-up, and reproduced it.** Until
    a server answers a snapshot's first piece, the node sends it the newest snapshot. Held for a
    sync, the first piece's answer came back after the leader had taken a newer snapshot, so the
    learner stayed at the first piece and the catch-up was abandoned: 3 of 3 runs with the
    leader's syncs slowed by 50 ms, 128 clients, `snapshot_threshold=4` and 100-byte pieces,
    against promotion in 0.10-0.15 s without the hold. It needs a snapshot of several pieces and a
    compaction in every wait. Fixed in the server, since `node.py` replays recordings of the
    TypeScript node: while a snapshot is held, the leader takes no new one
    (`config.snapshot_threshold` is set past reach, and restored when the last held snapshot
    goes). The same runs then promoted the learner in 0.20-0.25 s, 3 of 3. (Replaced since: the
    node keeps a snapshot from its first piece, and the server no longer stops taking new ones;
    "A snapshot kept from its first piece".)
  - The same review found a mutation that sent a snapshot exactly one entry past the safe commit
    at once and passed every test, and four comments that overstated what is held.
  - Five tests, together failing against six mutations:
    - a leader sends a learner no snapshot past what its disk has, and after a power cut the
      two agree (fix reverted);
    - a snapshot one entry past the synced commit waits too (`>` taken as `>=`);
    - a learner catches up while the leader compacts during slow syncs, and the leader compacts
      again after (no pause; a pause never lifted; and no commit record, which stalls it too);
    - followers hear each commit once the sync it rests on is done, while the next sync is out
      (no commit record);
    - a term written during a sync is durable only after the next (tagged with the sync then
      running).
  - 150 tests pass (1 skipped); mypy is clean for macOS and Linux.
  - Holding the snapshot regardless of whether a sync is out passes every test, and is
    equivalent: the node sends an InstallSnapshot only after the batch's sync has been asked
    for, so with none out nothing is pending and a held effect runs at once.
  - **Found, not fixed here: a learner whose log ends at the leader's snapshot index after a
    leader restart may never catch up.** (Fixed in the transport; see "A learner lost to a dead
    connection" below.) In one test arrangement (a single voter restarted after a
    power cut, its new snapshot at index 8 and its log to 9, the learner holding that snapshot),
    the learner received two snapshots in 60 s and never the entry after it, and its catch-up
    was abandoned. With the snapshot hold reverted it stalled the same way, so it is not from
    this fix; whether it predates the disk thread was not checked.

## A learner lost to a dead connection

- **Found** while fixing the snapshot hold above: after a single voter restarted from a power
  cut, learner 2, which held its snapshot, never received the entry after it, even after 60 s.
  Reproduced at `cee97de`, and the same with the snapshot hold reverted.
- **The cause was in the transport, not the node.**
  - Each connection carries messages one way, and the dialer only wrote. Learner 2's connection
    to the old leader process stayed open on its side after that process stopped, and it learned
    otherwise only when a write failed.
  - So its first two answers to the restarted leader went into the dead connection; the trace
    showed both sent and none received (the leader's transport counted 0 messages in), then a
    `ConnectionResetError` and a reconnect, with nothing left to send.
  - The leader, hearing nothing within the check period, abandoned the catch-up, and then sent 2
    nothing more: it was no longer a member or being caught up. `add_server` had already returned
    True, since it answers when catch-up starts, and nothing retries it.
  - The dialer has written without reading since the Python host began (`1d6b6fc`, phase 5),
    long before the disk thread; whether restart timing made this likelier since was not checked.
- **The fix:** the dialer reads from its connection, which the listener never writes to, so the
  read returns only when the peer closes it (or resets it). A callback on that read wakes the
  dialer, which then leaves the queue as it is and dials again after the backoff. Messages sent
  in a quiet spell after a peer restarted now go on a new connection.
  - The backoff returns to its shortest only after a connection that lasted `backoff_max`, not
    on every connect. The review found that with the reset on connect, a listener that accepts
    and closes at once (one refusing this server's hello, say, when address lists disagree) was
    dialed in a tight loop once the dialer woke on closes: 83 and 89 connects in 2 s in two
    runs, against 1 with the old dialer, which sat on the dead connection while idle.
  - A first version waited on the wake event and the read with `asyncio.wait`, creating a task
    per wake: under `fsync` it cost 13% at 256 clients (medians 16,544 against 18,964 writes a
    second, three runs each). Setting the same wake event from the read's callback made it free.
- **Not covered:** a peer that loses power closes nothing, so its connections are found dead
  only once a write is answered with a reset. That reset now completes the read, so the dialer
  redials before its next write, where before it lost that write too (reasoning, not run). (Now covered when it restarts: "A peer that lost power", below.)
- **No test** checks that the queue is kept when the close is seen, or that the close is checked
  before writing: both bugs need a message queued just as the close lands, and mutations of
  either passed every test.
- **Tests:**
  - `test_transport`: a peer that restarted while this one was idle gets every message. Against
    the old dialer, none of the five sent after the restart arrived (5 of 5 runs).
  - `test_transport`: a listener that closes every connection at once is dialed ever less
    often (between 4 and 12 times in 2 s with `backoff_max` 0.32 s). It fails with the backoff
    reset on connect, and with no wake on close (the dialer then never redials while idle).
  - A mutation whose loop does not end on a close spins without yielding and hangs the tests.
  - `test_server`, `BackgroundSyncTest`: a learner catches up with a leader restarted after a
    power cut, and the two agree. It failed 3 of 3 against the old dialer and passed 3 of 3.
  - 153 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Measured** (interleaved, writes a second, three runs under `fsync`, four under `full`; load
  average 3.7-7.2; before the backoff change above, which touches only reconnecting):

  | Sync | Clients | Old dialer | New dialer |
  | --- | --- | --- | --- |
  | `fsync` | 64 | 16,180 (15,881-16,193) | 15,643 (15,458-16,529) |
  | `fsync` | 256 | 19,843 (18,832-20,008) | 20,336 (20,123-20,594) |
  | `full` | 64 | 1,371 (910-1,730) | 1,700 (1,167-1,737) |
  | `full` | 256 | 5,485 (5,056-6,042) | 5,726 (3,584-6,093) |

  Medians, with ranges (`full`: the mean of the middle two). Every slow `full` run had new terms:
  4 of 8 points with the old dialer, 2 of 8 with the new. This contradicts "New terms: none at
  any disk-thread point" in "Disk I/O off the event loop", which was measured on a quieter
  machine: with three servers sharing one SSD under this load, a sync still outlasts the
  election timeout often enough to start elections, with either dialer. (Traced afterwards: what
  it outlasted was the leader's check-quorum window, on both followers at once. "A leader that
  heard from no one", below.)

## A leader that heard from no one

Under `full`, leadership changed at some benchmark points with the disk thread
("A learner lost to a dead connection"). Traced (`bench_cluster --trace`, eight runs at 64 and
256 clients, one with new terms):

- The leader became a follower in its own term, before anyone stood: its check-quorum timer
  (`election_timeout_min`, 150 ms) had found no reply from either follower. Both were in syncs
  for the whole window, 2.732-3.300 s and 2.731-3.119 s, and a follower's AppendEntriesReply is
  held until the syncs it rests on are done. The three servers' syncs ran one after another on
  the shared SSD, 185-570 ms each.
- The election that followed took 1.2 s and three terms: vote requests and votes wait on syncs
  too, and two rounds split.

**The fix, in the host (node.py replays the TypeScript recordings and is unchanged):** while a
follower's AppendEntriesReply is held, a copy goes at once that promises only what its disk has:
success, its term, which must be durable, and the highest matchIndex already told that term's
leader in a reply that went out after its syncs (0 if none). The leader keeps the higher
matchIndex, so the copy moves nothing, but it is contact for the quorum check and acknowledges
the read round. etcd answers heartbeats apart from appends for the same reason. One copy at most
each half heartbeat interval: at a whole interval, 10-12 of 12 heartbeats got one in a test,
against 12 of 12 at half (three runs each).

- **Why the matchIndex is safe.** Within a term, only its leader changes the follower's log, and
  its entries and snapshots agree with what the follower acknowledged to it, so nothing takes
  that index back. Keyed by term: what the last term's leader heard may since have been truncated
  and overwritten, and if a follower's first answer in a new term is a rejection, nothing is
  acknowledged in it yet. The acknowledged index is recorded when the reply is released, not
  when the node makes it.
- **Why the term must be durable.** A read round's acknowledgement needs only that the follower
  had seen no higher term (the review), so this is caution: a copy then rests on nothing a power
  cut could take back.
- **Review** (an independent agent, its own mutants): no safety bug. It found that nothing
  tested the term key (a mutant reading the index whatever its term passed every test), nor the
  throttle; both now fail a test. The test's comment had claimed reads needed the durable term;
  corrected. It also reasoned that at a whole interval alternate heartbeats would go without a copy;
  measured, it was 0-2 of 12, and the throttle is now half that.
- **Not covered.** InstallSnapshotReply is still held whole, so a leader sending a snapshot to
  slow disks can still step down. (Since "A snapshot on a slow disk" it sends a copy too, one per
  piece it is sent, which does not change that. Since "A snapshot repeated without its text" a
  repeat goes every heartbeat, and it no longer steps down in the reproduction.) A follower whose disk has hung now counts as reachable for as
  long as it hangs (its votes wait on the same disk). (Since "A follower whose disk hung": until its
  first sync after the hang has run `copy_limit`, 5 s by default.) With `pipeline=False` (not the server's
  default), each copy makes the leader resend its unacknowledged entries, at most once each half
  heartbeat (reasoned by the review, not run). A long sync still stalls clients: two of the 12
  points below had p99 over 500 ms with no new terms.
- **Tests** (`BackgroundSyncTest`):
  - a leader stays while both followers' disks stall for 0.6 s, four windows, and commits
    nothing they lack; it fails with no copy, with a copy claiming the held reply's matchIndex
    (the commit advances, 3 against 2), and with the index recorded when the reply is made (the
    review's run);
  - a follower sends no copy in a term not on its disk (five servers, the leader stopped, the
    follower's syncs held): fails without the check, and with it loosened to the next term (the
    review's run);
  - a copy claims nothing acknowledged in an earlier term, and three held answers in a row get
    one copy: fails with the index read whatever its term (it claimed 4), and with no throttle
    (three copies). It failed once in CI (run 48120191865, ubuntu, 3.11), timing out
    while waiting for the follower's first acknowledgement in the term read before the wait; a
    term change meanwhile would explain it (not confirmed: 30 of 30 runs passed here). It now
    reads the term once the acknowledgement is seen, uses 1-2 s election timeouts, and reports
    the follower's state if it times out; both mutants still fail it.
  - 156 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Measured** (`full`, interleaved with the previous commit, six rounds, writes a second,
  medians; load average 3.3-5.9; with the throttle at a whole interval):

  | Clients | Before | After | Points with new terms, before | After |
  | --- | --- | --- | --- | --- |
  | 64 | 1,704 (676-1,809) | 1,626 (1,116-1,782) | 2 of 6 | 0 of 6 |
  | 256 | 5,306 (2,995-5,972) | 5,626 (3,814-5,747) | 2 of 6 | 0 of 6 |

## A peer that lost power

A machine that loses power closes no connection, so its peers' connections to it stay open.
Connections carry messages one way, and the dialer's read side, watched since "A learner lost to a
dead connection", sees nothing either. When the machine restarts, its peers keep writing into the
old connection until TCP finds it broken: a retransmission refused with a reset by the restarted
machine, after a backoff that has grown while it was down, or TCP giving up (reasoned from TCP,
not measured here).

- **Reproduced** with a new harness fault, `ProcCluster.lose_power`: a power cut whose proxy keeps
  its peers' connections open and discards what comes on them. Unlike a dead machine the proxy
  acknowledges what it reads, so TCP never finds the connection broken; it stands for the worst
  case of that backoff (the review's point). A follower lost power and restarted, then the other
  follower was stopped: the leader, left with the restarted one, could not commit a write in
  3 s (3 of 3 runs). With `power_cut` in place of `lose_power` it could (the review, 2 of 2).
- **The fix:** every hello carries a number drawn when the transport is made (`boot`, 48 random
  bits). A listener that hears a different one from a peer it has heard before tells its own
  dialer to that peer to drop the connection and dial again. A restarted server dials every peer
  as it starts, so its peers redial it at once. Hellos without the field are accepted as before.
  - No loop: only a hello can cause a redial, and a redial's hello carries the same number, so
    the other side does nothing; a transport's first hello from a peer causes none.
  - A redial cuts off a write that is waiting for the socket's buffer to drain (`abort`, losing
    what the buffer holds): a dead machine acknowledges nothing, and the review found a redial
    otherwise waited with the write for TCP to give up.
  - The review found a needless redial when this server reconnects to the restarted one before
    its hello arrives: a third connection (3 of 3 runs, with the restarted server's dialing
    delayed to force it), and of 100 messages sent across it none lost or reordered.
- **Not covered:** a peer that never restarts but whose packets are dropped (only TCP's own
  timeouts end that connection; now redialed after a silence, "A path that drops packets",
  below); a peer this server had never heard a hello from before it lost
  power; and the inbound connections a dead peer leaves, which nothing closes (as before; now
  closed when it restarts, "Connections a dead peer left", below).
- **Tests:**
  - `test_processes`: the follower that lost power hears the leader once it restarts (above).
  - `test_transport`: a peer restarted behind a connection that never closes (a proxy that keeps
    it open) gets every message, and is redialed while there is nothing to send; peers that did
    not restart dial each other once; a redial cuts off a write that cannot drain (a listener
    that never reads, 40 MB queued).
  - Mutants: no redial; a redial on a first hello; on every hello; `stale` never reset; no wake
    on a redial; no abort: each fails a test. A dialer loop that ignores `stale` hangs the tests.
    Three survive: not checking `stale` after a write, which delays a redial asked for during the
    write until the next message, within a heartbeat in Raft; clearing `stale` after the connect
    rather than before, which is as safe (the review); and recording a peer's boot number only
    the first time, which after its second restart would redial on each of its reconnects, an
    extra connection each and no message lost (reasoned).
  - 160 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Not measured:** throughput. The change adds a field to the hello and a check per connection,
  nothing per message.

## Connections a dead peer left

A machine that loses power never closes the connections it dialed, so the listener's handler for
each waited on it for good: one connection and task per power loss per peer. Each listener now
remembers, per peer, the inbound connections that came with a boot number, and a hello with
another number closes those (it cancels their handlers, whose cleanup closes the socket and
forgets them). Hellos without the number close nothing and are not closed.

- **Review** (an independent agent): cancelling is safe wherever a handler can be, in
  `read_frame` or the `flow()` backpressure wait, since one is entered only once its hello is
  read; nothing is logged, and nothing is left behind. It read asyncio's handler bookkeeping in
  3.11.14 and 3.15.2 (a cancelled handler's transport is closed and nothing reported), and ran
  `stop()` and the transport tests on both; 3.12-3.14 were not run. What it found, all run:
  - **Two live servers with one id now cut each other's connections in turn** (7 connects each
    in 3 s, against 1 before), losing messages. Sharing an id is unsafe for Raft anyway; each
    such close now goes to `on_error`, logged at debug level by the server.
  - **A hello from the dead incarnation read after the new one's** closes the live connection
    instead; its dialer redials at once, and that hello closes the old one. Needs the old hello
    to be read late despite the 1 s hello deadline; not fixed.
  - **Messages the old connection still held unread are dropped** (2 of 4 with `flow` blocked),
    where before they were delivered. Raft allows it; the docstring now says so.
  - The test did not check that a hello without a number leaves numbered connections alone (a
    mutant cancelling on every hello passed); it now does.
- **Test** (`test_transport`): hand-made connections from peer 2 with boot 111, none, 222 and
  222 again: only the first is closed, a hello without a number closes nothing, a connection its
  peer closes is forgotten, and one error is reported. It fails against the previous transport,
  and with no cancel, a cancel of every earlier connection, no forgetting in the cleanup, and a
  cancel on hellos without a number. 161 tests pass (1 skipped); mypy is clean for macOS and
  Linux.

## A path that drops packets

A path that drops packets closes nothing, so a connection across it is kept by TCP, which
resumes it only at its next retransmission and gives it up only much later. From the sources:
Linux caps the retransmission timeout at 120 s (`TCP_RTO_MAX_SEC 120`, `include/net/tcp.h`),
and `tcp_retries2`'s default of 15 "yields a hypothetical timeout of 924.6 seconds and is a lower
bound for the effective timeout" (`Documentation/networking/ip-sysctl.rst`). macOS caps it at
`64*TCP_RETRANSHZ` (`bsd/netinet/tcp_timer.h`, which does not define the unit). Linux's
`TCP_USER_TIMEOUT` would bound it there, but not on macOS. So after such a path comes back, a
peer could go unheard for up to two minutes, with no restart and no new hello to say so.

- **The fix, in the transport:** each peer's dialer records when it first wrote a message the
  peer answers (AppendEntries, InstallSnapshot, RequestVote, ReadIndex) since it last heard
  anything from it, on this connection. A watch, every quarter `silence`, takes a peer unheard
  for `silence` to be cut off: it reports it (`on_error`), closes that peer's connections here,
  which tells the peer to dial again if what was lost was its way here, and dials it again.
  `Server` sets `silence` to twice the longest election timeout, at least 1 s.
- **Review** (an independent agent, its own runs and mutants). The first version started the
  clock on any write, on the premise that Raft peers answer what they are sent. False: nothing
  answers a reply. A follower's last reply to a leader that had just handed over went
  unanswered, and it redialed the old leader after every transfer (3 of 3 runs); with heartbeats
  of 1.2 s, each follower redialed the leader 4 times in 6 s. Fixed: only messages that are
  answered start the clock, and `silence` follows the election timeout instead of a fixed 1 s.
  It also found the clock surviving a connection that ended, so a peer that went down after an
  unanswered request was reported silent once; the clock now ends with its connection. And two
  mutants that passed every test (the clock started when a message is queued, not written; the
  watch never stopped): both now fail one. (The first did not by 2026-12-08, and a test was added
  for it then: "The rest of the named mutants".) The fixes were not reviewed again.
- **Where a live peer can still look silent:** a stalled process, and answers held behind syncs
  longer than `silence` (an InstallSnapshotReply waits whole for its sync; it sends a copy since
  "A snapshot on a slow disk"). Measured in-process
  with the first version (1 s, every write counted): no redials with normal syncs or with a
  follower's syncs 300 ms slower; with 1.5 s slower, a follower being sent a snapshot was redialed
  about once a second, and ended within 192 and 512 entries of the leader in two runs, against
  192 and 384 with the watch off. Each redial lifts the transport's resend suppression for the
  snapshot piece (reasoned by the review). A redial loses what the old connections still held.
- **Tests** (`test_transport`, with `DropProxy`, which drops what an open connection carries
  without closing it while new connections pass, and acknowledges what it drops, so the
  dialer's writes never back up):
  - a peer cut off by such a path is dialed again, and gets messages (2's own watch off, so
    1's redial is what is tested); one whose way back went silent is told to, by 1 closing its
    connections; one that answers is not; one that never answers is dialed once a silence (1 or
    2 times in 2.5 s), and the watch ends with `stop()`;
  - replies and TimeoutNow start no silence, and neither does a peer that refuses connections;
    a peer that answered, then was sent only replies, then stopped after an unanswered request,
    is not reported silent;
  - `test_server`: a leadership transfer leaves no server redialing (0 in 2.5 s), and `silence`
    is 1 s with 150-300 ms election timeouts and 4 s with 1-2 s.
  - Mutants, each failing a test: no watch; no redial; no closing of inbound connections; never
    marking a peer heard; the watch not resetting after it fires (7 redials in 2.5 s; since the
    clock ends with its connection this alone is caught by nothing, "Mutants kept as a list"); a clock
    started on every write, or when a message is queued; the request flag never cleared; the
    clock surviving a connection's end; the watch not stopped; `silence` not derived. Not
    covered by a test: a redial that has to abort a blocked write (the proxy never lets one
    block; the earlier test of that path does not involve the watch).
  - 169 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Not measured:** throughput. A benchmark was run, but the machine's load average was 13-18
  (from other work) and the figures were meaningless. The change adds a flag check per batch
  of writes and one timer every quarter `silence`.

## A learner test that needed a promotion

`test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs` ("Disk I/O off the event
loop") failed in CI (run 48144922657, attempt 3, macOS, 3.15): its catch-up was neither promoted
nor abandoned within 10 s. Here it failed 3 of 15 runs at the commit before this one with the
load average at 29, and 0 of 6 with it at 14. Traced under load (28 busy loops), it was not stuck:

- Each snapshot, 195 pieces of 100 bytes, took about 1.5 s to send, while 128 clients had the
  leader write about 1,000 entries. A round promotes only if it ends within
  `election_timeout_min`, so every round overran, but each made progress, so none was abandoned:
  round 6 at 10 s. It would be abandoned after ten rounds, about 15 s at that pace (inferred).
- The test was written against a learner stuck at the first piece, whose matchIndex stayed 0
  until its catch-up was abandoned. It now waits for a promotion or for the learner to take a
  whole snapshot (matchIndex above 0), and checks nothing was abandoned, instead of requiring
  the promotion. All three mutants it was credited with (no pause; a pause never lifted; no
  commit record) still fail it, 2 of 2 or 3 of 3 runs each. It passed 10 of 10 under the same
  load.
- (Since "A catch-up test paced by the machine", the fixed 10 s it was given to take the
  snapshot is gone too: it waits while the pieces move.)

## A snapshot on a slow disk

A server being sent a snapshot answers nothing but the snapshot, and its answer to the last
piece waits for the sync that writes it, so "A leader that heard from no one"'s copy did not
reach it: with its syncs 1.3 s long, the leader heard nothing from it for longer than the
transport's `silence` (1 s with 150-300 ms election timeouts) and redialed it mid-snapshot, 3 of
3 runs (three voters, one restarted after the leader compacted, 20 KB of state in 8 KB pieces).

- **The fix, in the host:** a held InstallSnapshotReply sends a copy too. It names no snapshot
  (`lastIncludedIndex` 0, offset 0; a real snapshot starts at 1), so the leader moves no piece on
  it, and claims the same matchIndex as an AppendEntriesReply's copy, which the leader keeps only
  if higher. A released InstallSnapshotReply now counts as acknowledged too.
- **Not throttled.** The leader sends the last piece as soon as the one before is answered, and
  repeats it only after the transport's `snapshot_resend` (1 s), which suppresses the heartbeat's
  repeats meanwhile. Under the half-heartbeat throttle the copy of the last answer was dropped (a
  real answer had just gone), and the next one came with the repeat, at 1.09 s, just past the
  silence deadline at 1.08 s: 5 of 5 runs had no redial, by where the watch's quarter-second
  checks happened to fall. Unthrottled, the copy goes with the last piece (0.08 s): 6 of 6 runs
  with 1.3 s syncs and 2 of 2 with 3.5 s had no redial. A server sends one answer per piece, so
  this adds at most one message per piece sent, the repeats (one a second) included. (Since "A
  snapshot repeated without its text", repeats without their text, one a heartbeat, are answered
  too, each with a copy while the answer is held.)
- **Found, not fixed:**
  - A server whose answer to the last piece is held hears nothing more for `snapshot_resend`,
    longer than its election timeout (fixed since, "A snapshot repeated without its text"), so
    it stood for pre-votes: five to each peer in one run, all held behind the same sync and sent
    together when it was done. Its peers had heard from the leader and refused them (observed in
    that run; not counted elsewhere).
  - A newly added server's first answers wait for the sync that writes its term, so they send no
    copy (by design: a copy needs a durable term), and its catch-up was abandoned with 1.3 s syncs
    (1 run). (Since "A new server's first answers on a slow disk": the leader waits ten checks
    after the first, about 1.65 s, which covers syncs up to about 0.8 s; at 1.0 and 1.3 s it is
    still given up on, until "A new server at work on its disk is waited for".) The leader sent it nothing from 0.28 s until its held answers arrived; that the
    catch-up was abandoned then is inferred (it is counted once in the run's stats, and an
    abandoned server is no longer sent heartbeats).
  - **It does not keep a leader from stepping down** (fixed since, "A snapshot repeated without
    its text"). The copy is contact once per piece the
    server is sent: the last piece, then a repeat about once a second, against a check-quorum
    window of 150 ms. With server 2 stopped once 3 had begun answering, so the leader depended on
    3 alone, the leader stepped down after 0.16-0.29 s with and without the change, 3 of 3 each
    (the review's runs; 0.19-0.20 s, 3 of 3, here), and not in 0.5 s with no sync delay. It needs
    a majority of followers taking snapshots during long syncs.
- **Review** (an independent agent, its own runs and mutants): the change is sound; no copy moves
  a piece or claims an index whose syncs are not done. It found:
  - the new test flaky, 2 of 109 runs: it stopped server 3 before 3 had synced its term, so the
    restarted 3 synced it again and sent no copy, the case above. It now waits for 3's term to be
    durable first (15 of 15 since);
  - the step-down above, which the first version of these notes implied was fixed (here,
    PYTHON_PORT.md and the earlier section's "Not covered");
  - three lines no test covered (a released answer recorded as acknowledged; the durable-term
    check; the copy carrying the read round), each surviving every test, and two mutants (the
    copy naming the real snapshot) caught only by the test recognising copies by
    `lastIncludedIndex` 0, while their harm is the leader starting the transfer again;
  - the transport's docstring saying a held answer's copy goes at once, which is true of none
    but these (an AppendEntriesReply's waits up to half a heartbeat; vote and read answers get
    none).
- **Tests** (`BackgroundSyncTest`):
  - a server taking a snapshot on a slow disk does not look silent: no redial, a copy within
    0.5 s, copies claiming less than the snapshot, and no piece sent again from the start;
  - a snapshot answer's copy is kept to its disk: sent once with the round and claiming the last
    acknowledged index, none in a term not on the disk, and the released answer is acknowledged.
  - Mutants, each failing one: the change reverted; the throttle kept; the copy claiming the
    answer's matchIndex; naming the snapshot; every copy unthrottled (the earlier-term test);
    the released answer not recorded; no durable-term check; the round dropped.
  - 171 tests pass (1 skipped); mypy is clean for macOS and Linux.

## Mutants kept as a list, and a flake runner

Each change since "Disk I/O off the event loop" lists the planted bugs its tests catch, built by
hand at the time and re-run only by hand, when someone thought to. And three timing tests failed
only sometimes: the learner test, traced to load ("A learner test that needed a promotion"); the
new test in "A snapshot on a slow disk" (2 of 109), traced to a race in its setup; and the CI
flake in "A leader that heard from no one", not explained. Two tools, both in `python/tests`
and run from `python/`:

- **`tests/mutants.py` and `python3 -m tests.mutate`.** The mutants as data: exact text found once,
  its replacement, and the tests that fail with it. Each is planted in a fresh copy of `python/`,
  so the working tree is never changed, and is caught only if one of its own tests fails. Its
  tests are first run unmutated, and a mutant whose text is gone or repeated is reported stale
  rather than skipped. `--runs` repeats each, since most of these tests are timing tests;
  `--find` lists which tests fail with a mutant, for adding one.
  - 26 mutants, some of those named in four sections: "Disk I/O off the event loop" (6; not the
    term tagged with the running sync), "A leader that heard from no one" (3; not the copy
    claiming the held reply's matchIndex, the index recorded when the reply is made, or the
    durable-term check removed), "A path that drops packets" (9; not a clock started when queued,
    or the request flag never cleared) and "A snapshot on a slow disk" (8, all). Every other
    section's mutants, before and between these, are not in it yet. (Superseded: 54 since, "The
    rest of the named mutants".) The catching tests were found
    by running each against all of `test_server` and `test_transport`.
  - **What a catch shows.** One of the mutant's own tests failed, and those tests passed once
    unmutated. A named test that fails only sometimes could still fail by chance in a mutated
    run and look like a catch; `--runs` and `tests/flake.py` on that test are the check. A run
    that times out is reported as such, not as a catch or a survival.
  - **It found one claim no longer true.** "The watch not resetting after it fires" survived 3 of
    3 runs: the watch's reset is a backstop since the clock ends with its connection, which a
    redial ends. With both taken out it is caught; the list keeps that pair instead
    (`clock_never_reset`). That it was caught when written (7 redials) is inferred to predate the
    connection's reset, which the same commit added after review.
- **Nothing runs them yet** (superseded: a workflow does, "The mutants in a workflow"): not CI, not `npm run check`. They are for a change's author, and
  `python3 -m tests.mutate --runs 2` took 4 min 46 s for the 26 (the review's run, load
  average 3-5); 11 min 54 s for the 54 of "The rest of the named mutants".
- **`python3 -m tests.flake <ids> -n 20`.** Runs each test in its own process `-n` times while
  `--load` processes (default one per CPU) spin, and reports how many runs failed. A misspelled
  id is refused, since unittest would load it as a test that always fails. On the commit before
  the learner test's fix it failed that test 4 of 10 runs at the default load and 15 of 15 with
  28 spinning, and the fixed test passed 10 of 10 with 28. The machine's own load moves these
  numbers (load averages of 72-117 here, from other work), so they compare runs made together.

### The rest of the named mutants

The list then held the 54 mutants named by "Disk I/O off the event loop" (17, one of them a
dirty-flag mutant added here) and every section after it: "A learner lost to a dead connection"
(2), "A leader that heard from no one" (6), "A peer that lost power" (6), "Connections a dead
peer left" (4), "A path that drops packets" (11) and "A snapshot on a slow disk" (8). Mutants a
section records as surviving stay out of it, and sections before "Disk I/O off the event loop"
are not in it.

- **Finding their tests.** The 27 named mutants not yet listed were each run against every test
  in `test_server`, `test_transport`, `test_storage` and `test_power_cut` (78 s unmutated). A
  mutant lists the failing tests of its section's own class where any fail (some also list
  `StorageTest` or `BackgroundSyncTest` tests, since several fail), and a few of them where many
  do. Also left out: the two mutants recorded as hanging the tests (a dialer loop not ending on
  a close; one ignoring `stale`). The leader section's "no throttle" is in the list once, as the
  slow-disk section's `every_copy_unthrottled`.
- **Two claims were no longer true:**
  - The clock started when a message is queued ("A path that drops packets") failed no test.
    The test meant for it dials a peer that is down with `backoff_max` 0.05 s, and each failed
    connect resets the clock, so a clock started early never reaches `silence`. A new test, a
    peer that is down between slow redials is not silent, uses the default 1 s and a 0.3 s
    `silence`; it fails 3 of 3 with the mutant and passes without it.
  - Effects in mid-batch not held ("Disk I/O off the event loop") failed no test, nor did a
    hold ignoring the dirty flag (added here). The node hands its messages over only after
    asking for its sync, but answers to clients are held mid-batch, and can find the disk dirty:
    in `BackgroundSyncTest` and `test_power_cut`, once in 13,600 holds over four runs, but
    under mixed load (8 writers, 8 readers, half on a follower; the review's probe) 61-74 of
    about 4,700 holds per run, and 80 of 4,704 here, every one a read answer. The tests that
    reach the rule find a sync already out: the follower read answered by a snapshot install,
    the first review's reproduction, found an earlier sync outstanding in 4 of 4 runs of this
    review's probe, and the mutant passes it. Whether answering those reads early could be seen by a client was not established (inferred
    not for reads of committed state; the snapshot install is the case that could). A direct
    test, an effect asked for after a write waits for the sync not yet asked for, fails with
    both.
- **`mutate` reports a mutant that does not compile** once planted as stale, with the reason.
  Without that no test runs and it is reported as surviving, which reads as a weak test. Two
  candidates did not compile as first written. An edit that compiles but fails on import is
  still reported as surviving (the review's finding).
- **Result:** 54 of 54 caught, 2 of 2 runs each (load average 2.5-5.7 at the end).
- 173 tests pass (1 skipped); mypy is clean for macOS and Linux.

## The mutants in a workflow

`python3 -m tests.mutate` ran only when someone ran it, and the last change found two mutants its
sections called caught that no test caught any more. `.github/workflows/mutants.yml` runs it on
GitHub's hosted Ubuntu runner, Python 3.11, one run of each mutant:

- (Since 2026-12-23 in four jobs, `--part K/4`; see "An admin CLI".)
- **When:** a push to main that changes `python/raft_kv`, `python/tests` or the workflow; weekly
  (Mondays, 06:17 UTC); and by hand. Not in CI: it took 11 min 54 s for two runs of each here,
  and one run of each took the review 7 min 12 s (real time; 47 s of CPU, since the tests mostly wait on timers), and not on pull requests: this repository has had none (`gh pr list --state all`, 2026-12-08).
- **It fails** on a mutant that survives, is stale, times out, or cannot be checked because its
  tests fail unmutated, and exits 2 on a mutant naming no test or a missing one. Checked in a
  copy of `python/` with one mutant's test swapped for one that does not catch it, another's
  text changed, and `no_drain_abort` given a 0.3 s timeout: SURVIVED, STALE and NOT CHECKED,
  each exit 1 (the review repeated these and the exit-2 cases).
- **What one run per mutant cannot tell:** a mutant caught only sometimes passes or fails by
  chance; a test that flakes unmutated fails the run as NOT CHECKED; and one that flakes in a
  mutated run counts as a catch, which can hide a survivor, and nothing in the run shows it. A red
  line names the mutant; `--runs` and `tests/flake.py` tell these apart. (Five mutants name the
  earlier-term copy test, which failed unmutated once in CI on ubuntu 3.11, before it was made
  robust to a term change.)
- **The weekly run stops** if the repository has no activity for 60 days: GitHub disables
  scheduled workflows in public repositories then.

## A snapshot repeated without its text

The leader repeats the piece a server has not yet answered with every heartbeat, and the
transport dropped a repeat sent less than `snapshot_resend` (1 s) after the whole piece ("Snapshot
resend, in the transport"). So a server taking a snapshot on a slow disk heard nothing from the
leader for up to a second, and two findings of "A snapshot on a slow disk" followed: it asked for
votes, and its answers, once a piece, were too seldom for the leader's check-quorum.

- **The change, in the transport:** a repeat inside `snapshot_resend` goes with `data` "" and
  `done` false instead of not at all. The whole piece still goes once per interval, and the
  repeats between do not put it off. A follower answers a repeat from its offset alone; one that
  never got the piece takes the empty text as nothing new and asks for the same offset again, and
  `done` false keeps it from installing what it has. `snapshots_suppressed` now counts these.
- **Reproduced** (three voters, 20 KB of state in 8 KB pieces, server 3 restarted after the
  leader compacted, its syncs delayed; 150-300 ms election timeouts), before and after:
  - Server 2 stopped once 3 was answering, so the leader depended on 3: the leader stepped down
    after 0.26-0.28 s with 1.3 s syncs and 0.20 s with 3.5 s, 3 of 3 each, timed from when the
    stop returned (the review's runs: 0.19-0.20 s, 3 of 3 each); after, it stayed and 3 took the
    whole snapshot, 3 of 3 each (the review's too).
  - Nothing stopped: server 3 sent 10 vote requests with 1.3 s syncs (2 of 2 runs) and 24-34 with
    3.5 s (7 of 7); after, none (2 of 2 and 19 of 19).
  - Once in those 19 runs with 3.5 s syncs, after the change, the leader lost its term 1.85 s in
    with every server up. Not explained: it did not recur in the 17 runs after it, nor in the 7
    before the change, nor in the review's 24 (inferred, not verified: a process stall under
    load, with 150 ms election timeouts at load averages of 20-40).
- **A hung disk:** a follower whose disk hangs now keeps a leader that depends on it in office
  for as long as it hangs (since "A follower whose disk hung", until its first sync after the hang has run `copy_limit`), as "A leader that heard from no one" records for AppendEntries; with
  the repeats it does so while taking a snapshot too. The review measured the held answers: 70
  copies and 70 held answers released together with 3.5 s syncs, against about 4 before, and no
  more AppendEntries sent to the server afterwards.
- **Not throttled, still:** the snapshot answer's copy went unthrottled because the next one came
  only with the whole repeat, a second later. With text-less repeats a heartbeat apart that
  reason is gone; it is left as it is (the throttle mutant still fails its test). (Measured
  since, 2026-12-09: throttled at half a heartbeat, server 3 sent 25 copies instead of 26 in each
  of this section's two slow-disk snapshot tests, 2 runs each. A server whose answers are held
  is sent about one message a heartbeat, so a second copy within half of one is rare. Not
  throttled: it would save about 4% of these copies. With text-less repeats the silence test
  passes throttled; only the test that calls `_send_reply` directly and expects a copy at once
  fails.)
- **Cost:** a repeat is the piece's fields without its text, 156-175 bytes framed with three
  voters (the review's range; 164 and 171 here), once a heartbeat to each server taking a
  snapshot, and each is answered (with a copy, while the answer is held).
- **Tests:**
  - `SnapshotResendTest`: repeats inside the interval go without their text and with `done`
    false, repeats do not put off the whole piece, and a new piece, snapshot, term or connection
    goes whole at once.
  - `BackgroundSyncTest`: a leader keeps a server taking a snapshot on a slow disk in touch: no
    vote requests from it, and the leader keeps its term once 2 stops. It failed 2 of 2 against
    the old transport (the leader stepped down).
  - Mutants, in `tests/mutants.py`: repeats dropped (both tests); the text kept; `done` kept; the
    interval restarted by each repeat (the resend test).
  - 174 tests pass (1 skipped); mypy is clean for macOS and Linux. Both new tests passed 10 of
    10 with 4 processes spinning (load average 46.6, from other work).

## A new server's first answers on a slow disk

A leader gave up a catch-up when the server's matchIndex had not moved, and it had taken no
snapshot piece, between two checks `election_timeout_min` apart ("Catching up new servers").
On a disk, a server's answers wait for the syncs they rest on, and a new server's first progress
takes two: the answer to the first AppendEntries waits for the sync of its term (so it sends no
copy, "A snapshot on a slow disk"), and the entries it is then sent wait for the next. With
150-300 ms election timeouts, a server added to three voters with no writes going on was given
up on at 0.30-0.31 s with syncs of 0.2, 0.5 and 1.3 s (1 run each), and promoted at 0.10 s with
none.

- **The change, in both nodes:** given up only after `CATCH_UP_PATIENCE` (10) checks in a row
  without progress. The first check only records where the server stands, so a server that never
  answers is given up on about 1.65 s in at the default 150 ms (1.657-1.675 s, the review's 4
  runs), against 0.30-0.32 s before. Progress (matchIndex moved, or a snapshot piece
  taken) starts the count again. A copy of a held answer claims no more than before, so it is not
  progress. The 10 rounds and the round rule are unchanged.
- **Measured, the same probe after** (2 runs each, load average 13-20 from other work): promoted
  with syncs of 0.2, 0.5 and 0.7 s, at 0.51, 1.09-1.11 and 1.48 s; given up on at 1.68-1.69 s
  with 1.0 s and 1.69-1.70 s with 1.3 s. With the progress check switched off, the same: 0.46-0.51,
  1.07-1.09 and 1.48 s, and 1.0 and 1.3 s promoted at 2.10-2.11 and 2.67-2.71 s, two syncs each.
  (A first run of this probe gave 0.58, 1.16 and 1.54 s with the change; the review measured 0.41,
  1.01 and 1.42 s with and without it. Inferred: load.)
- **What it does not change:** with writes going on, every round ends with a sync of what was
  written meanwhile, so a server whose syncs take longer than an election timeout never has a
  short round, and the round rule gives it up, as the dissertation intends. In the probe, with
  four clients writing: promoted with 0.05 s syncs; with 0.2 s syncs given up after ten rounds at
  3.3-4.6 s, with the progress check on or off, and with 0.5 s at 10.2-11.3 s (1 run each here
  and in the review; the old check gave 0.2 s up at 0.30 s).
- **The cost:** a server that is down is given up on after about 1.65 s instead of 0.3 s, and
  until then the leader refuses another `addServer`. A direct `changeConfig` and a leadership
  transfer are still accepted (neither checks for a catch-up; the review's run, the same before and
  after). Writes do not wait: the server counts toward no majority.
- **Simulator, catchup profile, 10,000 seeds:** 0 failing, 0 inconclusive, before and after.

  | | Catch-ups | Promoted | Given up | Config changes placed |
  | --- | --- | --- | --- | --- |
  | Before (`15f05bc`) | 13,054 | 10,288 | 2,558 | 22,723 |
  | After | 12,801 | 10,783 | 1,335 | 23,263 |

  Given up roughly halves, and promotions rise by 495. Catch-ups ending neither way (the leader
  lost office, or the run ended) rose from 208 to 683; inferred, not traced, because they now
  last longer. Also inferred, not traced: the simulator has
  no disk delays, so the difference is servers that were cut off, crashed or slowed by message
  delays for a while, which the old check gave up on at once.
  - The planted `countLearnerAcks` is now found by random faults: 10 of 10,000 catchup seeds
    (66, 81, 257, 668, 1314, 3984, 4026, 4803, 5186, 8188), against 1 (1314) at `15f05bc`; with
    in-flight messages crossing cuts, 10 of 10,000 too (66, 257, 1145, 2933, 3984, 4026, 5186,
    8188, 9443, 9684), against 2 (2933, 5327). Each seed is clean without the bug. Both "before"
    figures were measured at `15f05bc` (here and by the review): the recorded ones, none and 2
    (5327, 7052), were from earlier changes and had moved unrecorded. Inferred, not traced: a
    catch-up lasts longer, so a cut has longer to land in one. The pinned test is catchup 66,
    without crossing. The scripted test catches it with 10 of 10 seeds, before and after (the
    9 of 10 recorded under "Catching up new servers" had also moved).
  - Catchup seed 2, the visualizer's example, keeps its counts (3 catch-ups, 2 promoted, 1 given
    up), but not its run: 11,542 steps against 11,533, and a different trace hash.
- **Recordings:** catchup seed 1 never reaches the changed path; re-recorded, it was identical
  byte for byte, as were all the fixtures' replays. Seed 45, the first in which a catch-up is
  kept through a check that found nothing and then promoted, is a new fixture
  (`profile-catchup-seed45`); with the old rule its replay diverges at the first such check.
  Seed 20, which gives a catch-up up through the count, is another (`profile-catchup-seed20`):
  with a patience of 9 or 11 its replay diverges, so it pins the number in both languages, which
  nothing else did (the review: 9 and 11 passed every test in both).
- **Tests:**
  - TypeScript: the patience and the restart of the count (`catchup.test.ts`), and pieces
    counting as progress through nine empty checks each (`snapshots.test.ts`). 223 pass.
  - Python: the same two in `test_snapshot_pieces.py`, and `BackgroundSyncTest`: a server that
    never answers is given up on, not before 1.4 s, and one with 0.4 s syncs is promoted. It
    fails with a patience of 1, which is the old rule (2 of 2 runs, as a mutant), and passed 20 of
    20 with 14 processes spinning (load average 36.5).
  - Mutants, in `tests/mutants.py`: patience 1 (the server test and the replay; the unit tests
    count to `CATCH_UP_PATIENCE`, whatever it is, so they cannot catch it) (since "The catch-up limit, on the clock",
    the unit test runs a silent server on its own clock and catches 1, 9 and 11); the count never
    restarted; pieces not progress; an unmoved matchIndex counted as progress; never given up;
    patience 9 and 11 (the replay of seed 20). 7 of 7 caught.
  - 176 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Found, not fixed:** with 1.3 s syncs the leader redialed the new server once (1 run, the
  progress check off so the catch-up ran on): its first answer waits for its term's sync and sends
  no copy, longer than the transport's `silence` (1 s); none with 0.7 s. Not pursued: with the
  check on, a catch-up at syncs that long is given up at about 1.7 s anyway.
- **Review** (an independent agent, its own runs and mutants): the node change is correct and the
  two languages agree line for line; the motivation reproduced. It found:
  - the "before" seed figures copied from earlier sections rather than measured (corrected above,
    re-measured here: 10,000 seeds of each, the code at `15f05bc`);
  - 1.5 s, where the first check only records the starting point, so about 1.65 s (corrected in
    both nodes' comments, the test and here);
  - a claim that the leader accepts no other configuration change meanwhile: only `addServer` is
    refused;
  - nothing pinning the number 10 (now the seed-20 fixture);
  - probe figures it could not reproduce (re-run, above), and seed 2 called unchanged when only
    its counts are.

## A follower whose disk hung

While a follower's answer waits for a sync, a copy goes at once ("A leader that heard from no
one"), so the leader keeps hearing from it however long the sync takes. A disk that has hung
looks the same as a slow one, forever. Earlier sections recorded this as not covered. It has a
cost: with a partial partition it keeps a leader in office that can commit nothing while a
majority without it could elect another.

- **Reproduced** (five voters on one machine, 150-300 ms election timeouts; the test's sends
  dropped between 1 and 3 and between 1 and 5; server 4's syncs held for good; one write at a
  time, each given 0.5 s, 0.1 s apart): server 1 stayed leader in term 1 and 0 of 9 writes committed in 5 s.
  Server 2 heard from 1, so it refused 3's and 5's pre-votes, and 4's vote would wait on its
  disk. Without the hang, 48 of 48 committed. With the copies switched off, 1 stepped down, 2 was
  elected in term 2 by 0.61 s, and 42 of 43 committed.
- **The change, in the server:** `copy_limit` (seconds, 5.0 by default; None for no limit). A
  held answer sends no copy once the sync it waits for has run longer than that, and
  `copies_withheld` counts the copies not sent. Past the limit the disk is taken to have hung: the
  leader hears nothing from that follower, and check-quorum does the rest.
- **Why 5 s:** the copies are there for slow disks that work. With three servers flushing one SSD
  with `F_FULLFSYNC`, single syncs took up to about 761 ms in a probe and 613 ms traced in the
  server ("Cheaper checkpoints"; "Disk I/O off the event loop"), and checkpoints, which a sync can queue
  behind on the disk thread, up to 1.6 s. The tests delay syncs by up to 1.3 s, and reproductions
  in this file used up to 3.5 s. Below the limit nothing changes: the age is the running sync's,
  measured from when it was handed to the disk thread, so back-to-back syncs each under the limit
  keep the copies going (the review: syncs of 3.0 and 4.5 s for 20 s each, the leader kept, 100
  of 100 writes, 0 copies withheld).
- **The cost above the limit,** a slow disk that works: the review's run, three servers with
  the leader depending on one whose syncs took 6.0 s, 30 s: with no limit, 150 of 150 writes
  committed and the leader stayed; with 5 s, it lost office at 5.42 s, there was no leader until
  24.12 s, and 26 of 150 committed. The same happened to every slow disk before the copies. And a
  follower past the limit is redialed again by the leader's transport (5 times in 12 s against
  none, a hung follower that was not needed for a majority; 60 of 60 writes either way).
- **Measured after,** the same probe with the default 5 s (2 runs): 1 stepped down, 2 was elected
  in term 2, and writes committed again from 5.58-5.59 s; 4 withheld 108-109 copies.
- **Only with a sync waiting:** a follower with nothing to sync answers heartbeats at once, hung
  disk or not, and the leader rightly stays. Once any sync is pending (a write, a new term, a
  vote), every later answer is held behind it, and the limit applies.
- **Not covered: a leader whose own disk hangs.** It keeps sending heartbeats and keeps its term
  ("Disk I/O off the event loop" tests this for 2.5 s), and nothing it waits on is answered: the
  review held leader 1's syncs for 10 s with three servers and 0 of 50 writes were answered, the
  leader still in term 1. `copy_limit` does not touch it. (Covered since "A leader whose disk
  hung": past `copy_limit` the leader sends nothing at once, and another is elected.)
- **Tests:** `BackgroundSyncTest`, with `copy_limit` 1 s: at 0.5 s the leader is still in office
  (copies still go), and later a leader among 2, 3 and 5 commits a write, with copies withheld.
  `copy_limit` takes a positive number or None. Mutants: the limit ignored; the sync's start not
  recorded (so every running sync looks old, which also fails five earlier slow-disk tests); a
  withheld copy sent anyway. Each fails the new test. The new test passed 20 of 20 with 14
  processes spinning (load average 31.0).
  - A second test, from the review: a follower whose syncs take 0.6 s, one after another for 3 s,
    with `copy_limit` 1 s, keeps the leader that depends on it, and withholds nothing. Mutant: the
    age never reset between syncs (caught 2 of 2). And the default is checked to be 5 s (mutant:
    no limit by default, caught 2 of 2; before, it failed nothing). The second test passed 20 of
    20 with 14 processes spinning (load average up to 51.5).
  - 179 tests pass (1 skipped); mypy is clean for macOS and Linux.
- **Review** (an independent agent, its own runs and mutants): the failure is real, the fix works
  and only removes messages. It found nothing testing the default or the reset between syncs (both
  now tested), the cost above the limit and the redials (above), the leader's own hung disk (not
  covered, above; since covered, "A leader whose disk hung"), and three wrong statements here: that earlier sections called this harmless,
  the probe's write pacing, and 613 ms as the slowest sync measured.

## Measured coverage

Coverage of the Python package was never measured. It is now, with coverage.py 7.18.0, pinned in
`python/requirements-dev.txt` and set in `python/pyproject.toml` (branch coverage, `raft_kv`
only): `npm run coverage:python`. It measures the test process only: the servers of the
real-process tests (`tests/kv_server.py`) all end with SIGKILL, so none would save its data.

- **Before**, the suite at 240ff9c (179 tests), measured by the review on a clean copy: 94.9%
  combined; 96.1% of statements (119 of 3,045 missed) and 91.4% of branches (90 of 1,042 missed).
  The lowest were `replay.py` (72%: its command line had no test) and `rng.py` (89%: `chance` and
  `pick` never called from Python). Most of `node.py`'s misses were paths the recorded fixtures
  never take, reached in Python only through replay.
- **After** (239 tests, 1 skipped): 99.4% combined; 99.6% of statements (11 missed) and 98.8% of
  branches (12 missed). Ten modules are at 100%. TypeScript, measured with Node's built-in
  coverage over `src/` and `sim/` before this change, was 99.2% of lines and 96.0% of branches;
  no TypeScript changed.
- **The new tests** check what happens on each path, not only that it runs: positive cases and the
  refusals beside them. `tests/test_node_paths.py` drives the node directly: misdirected messages,
  ReadIndex refusals, the refusals of `change_config`, `add_server` and `transfer_leadership` (each
  case one that only its own check refuses), `pipeline=False`, the cap on held messages, a snapshot
  whose every piece arrived but did not take, the ten-round catch-up limit, and a lease claimed for
  a round never sent. `tests/test_server_paths.py` covers constructor and start-up refusals, a start
  that cannot listen (the directory is released, with and without the disk thread), the
  torn-tail warning, timeouts, a change whose caller gave up before the inbox reached it, and an
  error inside a batch stopping the server. Also: the replay command line, storage's checkpoint and
  sync-mark checks and its fsync fallback, the client's connection loss, the linearizability
  checker's unknown kind and inconclusive verdict, and the transport's two refusals.
  `tests/rng_vectors.json` gains `chance` and `pick` from the TypeScript; the existing fields are
  unchanged.
- **Mutants:** 58, listed in `tests/mutants.py` under this section, each caught by the tests named
  for it (58 of 58). Not every new test has one: 14 of the 60 new tests are named by none. Writing
  them found two tests that could not fail: the `change_config` refusals of an empty and an unknown
  voter list were also refused as two changes at once, and the "caller gave up" test asked for a
  change that was no change. Both were rewritten.
- **Two things learned:** a `change_config` with `timeout=0` is still made (the inbox runs before
  the timer) while the caller is told `OutcomeUnknown`, which allows either outcome; now a test. And
  the checker with too small a budget reports a failing history as ok and inconclusive: "ok" with
  "inconclusive" means no failure was found, not that none exists.
- **What is not covered, and why:**
  - Unreachable, kept as guards (five places): `node.py` 1082 (a transfer whose target stopped
    being a voter: membership cannot change during a transfer), 1182 (fewer counts than a
    majority: there is one per voter), 1324 (a second log change before the first is persisted:
    every path persists after one); `linearizability.py` 94 and 110 (the search reaches the last
    entry only after every operation has returned, and then it has already answered); and
    `server.py` 815 and 822, `_drop_proposal` and `_drop_read` cancelling a future not yet done
    (through `_wait`, the timeout or cancellation has already cancelled it). (Since "Coverage that
    varied by timing", a direct test of `_drop_proposal` runs the first; still not through
    `_wait`. Since "Race paths, reached directly", one of `_drop_read` runs the second.)
  - `replay.py` 223, `sys.exit(main())`: run only as a program, which a test does, in another
    process. (Since "Race paths, reached directly", also run in the test process.)
  - `server.py`, paths that need a race: a storage close that fails during stop (299), a read
    aborted or restored after its caller gave up (489, 491, 564), the loop closed before a sync
    finished (658), an answer settled after its caller gave up (699), a client gone while its
    answer is written (726). Which of these a run reaches
    varies, so the missed counts above move by about one between runs. (Since "Coverage that
    varied by timing", the answer settled after its caller gave up has a direct test, and so do
    the two other paths CI's runs were seen to vary on. Since "Race paths, reached directly",
    every path in this list has one.)
- **Review** (an independent agent, its own coverage runs and mutants). It found:
  - `client.py` 78, filed here first as unreachable, is a race the guard is needed for: a request
    cancelled in the same step as the connection's end is still pending, already cancelled, when
    the reader fails the rest. Without the guard the reader dies on it and the other requests
    hang until their timeouts (run, both ways). Now a test, and a mutant.
  - Two `server.py` paths filed as races are cheap to test: a full inbox making the transport
    wait, and a read that times out leaving another read in place. Both now tested.
  - Four of its mutants survived the new tests: a `{"synced": true}` mark counted as 1, the
    catch-up's end not moved each round, a lease from time 0 instead of none, and (not this
    change's case) the lease floor removed. The first three are now caught; mutants added.
  - Overclaims, fixed: "one or more mutants per new test" (14 have none), a test named for gzip
    that read only plain files, an `assertRaises(Exception)` now `ServerStopped`, and the "before"
    counts, which mixed partial-branch lines (73) with the "after" figure's missed branches.

## Coverage floors

Coverage measured once can slip unnoticed. CI now fails below a floor on each side.

- **TypeScript:** `npm run coverage`, which CI's typescript job runs in place of `npm test`: the
  same tests under Node's built-in coverage, over `src/` and `sim/`, failing below 100% of lines,
  98% of branches and 99% of functions (raised from 99/96/98 when the gaps were closed: "TypeScript
  coverage", below). Measured: 100.00%, 98.43% and 99.72% on Node 24.21.0, the same in every run
  here and the reviewer's: the tests are seeded simulations, and `src/` and `sim/` read no clock,
  `Math.random` or `process`.
- **Node reads a floor as a whole number:** in Node 24's `src/node_options-inl.h` the value is parsed
  with `strtoull`, into a `uint64_t` (found by the review). Checked here on 24.21.0 and 26.14.0:
  with 99.21% of lines, `--test-coverage-lines=99.5` passes; one test file alone, at 94.43% of
  lines, is told "does not meet threshold of 99%" for a floor of 99.9. And a value that is not a
  number, `--test-coverage-lines=abc`, becomes 0: no floor and no warning (the review), so a typo
  in the script switches a floor off silently. So the floors are whole numbers, and the line
  floor is the figure itself: a new line in `src/` or `sim/` that no test runs fails CI. (At the
  earlier floors the review added one untaken `if` to `src/rng.ts`: 95.96% of branches, exit 1.)
  That is the point of it; lower the floor only with a reason written here. CI pins Node 24.21.0, the version
  measured, since another minor version could count branches differently.
- **Python:** `fail_under = 99` in `python/pyproject.toml`, of combined statement and branch
  coverage, with `precision = 2`. Without the precision, coverage.py rounds the total to as many
  places as a whole-number floor has, none, so 98.51% passed a floor of 99 (found by the review:
  38 untested statements added to `storage.py` gave 98.52% and exit 0). With it, 98.95% fails and
  99.44% passes (`coverage.results.should_fail_under`, called directly). One CI cell,
  Ubuntu with 3.11, runs the suite under coverage.py and reports; the other three run it as before.
  The floor is under the 99.4% measured on macOS ("Measured coverage") because CI measures on Linux,
  where macOS-only paths such as `F_FULLFSYNC` are not taken, and a few server paths depend on
  timing. The review simulated Linux by removing `fcntl.F_FULLFSYNC`: one statement more missed
  (`storage.py` 87), about 99.41%; `raft_kv` has no other platform branch. `npm run coverage:python`
  fails below the floor too. (Since "Race paths, reached directly", the floor is 99.5.)
- **Each floor shown to fail:** at the first floors, without `test/pipeline.test.ts`, TypeScript
  branch coverage fell to 95.88% and `npm run coverage` exited 1 ("95.88% branch coverage does not
  meet threshold of 96%"). At the present ones, without `test/sim-paths.test.ts`, all three fail:
  99.45% of lines, 96.82% of branches, 98.87% of functions, exit 1. With only `tests.test_rng` and `tests.test_node`, `coverage report` exits 2. The full
  suites pass: exit 0 for both.
- **Nothing else changes in the build:** the sdist built with a `.coverage` file beside it does not
  contain it (103 files, none of them coverage data).
- **Review** (an independent agent, its own runs and source changes): the Python floor bound at
  98.5, not 99 (now `precision = 2`, above); the Node source for whole-number floors, and that a
  non-numeric floor is silently none; an example here that could not happen as written (the
  "threshold of 99%" message came from a single test file, now said so); and CI's Node resolving to
  the newest 24.x rather than the version measured (now pinned). It found the `if:` conditions
  exact complements, a failing test under coverage still failing the step, the sdist unchanged, and
  TypeScript coverage identical over four runs.

## TypeScript coverage

The TypeScript twin of "Measured coverage": the gaps Node's coverage showed in `src/` and `sim/`,
closed or accounted for. From 99.21% of lines, 96.02% of branches and 98.59% of functions (223
tests) to 100.00%, 98.43% and 99.72% (247 tests), on Node 24.21.0; the floors went up with it
("Coverage floors").

- **New tests:** `test/paths.test.ts` (the node: a leader ignoring AppendEntries and
  InstallSnapshot in its own term, a snapshot transfer that arrived whole but did not take starting
  again, a lease from answers to a round never sent, a catch-up refused during a transfer and
  counted, a term asked for inside the snapshot, replies from a server the leader did not track,
  `Rng.pick` on an empty list) and `test/sim-paths.test.ts` (the replayer's errors, the recorder's
  throws and re-entry check, the invariant checker's snapshot verdicts, the linearizability
  search budget, `localReads`, `traceLog`, recording to sinks, and smaller simulator paths). They
  mirror `python/tests/test_node_paths.py` where the paths are the same.
- **A bug they found:** the replayer's "unknown input" and "expected an input" errors named the line
  after the one at fault, since they were written after `take()` had moved past it. They now name
  that line, as `python/raft_kv/replay.py` does, at the first input and at later ones.
- **Removed:** `InvariantChecker.committedCount` and `EventQueue.size`, which nothing called
  (`viz/` included). And `checkKey`'s separate branch for reaching the end of the list, whose body
  was the same, statement for statement, as the branch for meeting a return; it is merged into it,
  as in Python, so no verdict or step count can change. It was never taken either: every entry
  behind the walk is a call, and while returns are left one of them is ahead. A counter in it saw
  0 visits in 200,000 random histories, and old and new gave the same verdict on 200,000 more.
- **26 mutants, one per newly tested path, all caught** by the new tests (each in a copy of the
  tree, running only the file meant to catch it). Kept since in `test/mutants.ts` and checked by
  `npm run mutate` in CI ("TypeScript mutants kept as a list").
- **Left uncovered, 26 branches:** defaults on maps that always hold the key at that point
  (`node.ts` 809, 865, 1088, 1110, 1158, 1161, 1215, 1237, 1289, 1407; `invariants.ts` 181, 216,
  269; `linearizability.ts` 133; `simulator.ts` 882, 1144); the simulator's checks on itself,
  which fire only if it is wrong (`simulator.ts` 597, 614, 717, 985, 1040, 1109); two guards in
  the node held unreachable by other rules, a transfer target that stopped being a voter (1288:
  no change is placed during a transfer) and fewer held indices than a quorum (1410); `clip` of no
  line (`recording.ts` 261: an input runs only once its last line is in); and the lost-write
  verdict (`scenario.ts` 236), which no correct run gives. One function: the checker's default
  snapshot chain, used only by runs that take no snapshot.
- **Review** (an independent agent, its own baseline, runs and 13 mutants of its own, all caught):
  confirmed the figures, the replayer fix, the merge, and the removals; found the never-committed
  snapshot verdict untested though easily testable (now tested), a lease assertion that reads a
  private method for a guard with no public effect (kept, and the test now says so), a wrong
  reason in a comment, and this section and the floor figures missing or stale (fixed).

## TypeScript mutants kept as a list

The 26 mutants that proved the tests of "TypeScript coverage" lived in a scratch file, so nothing
would notice a later change that left one uncaught. They are now `test/mutants.ts`, run by
`scripts/mutate.ts` (`npm run mutate`), the TypeScript twin of Python's `tests/mutate.py` ("Mutants
kept as a list, and a flake runner"), with the same rules where they carry over:

- **Caught only by its own tests:** each mutant names its test file and the top-level tests, by
  exact name, of which one must fail. A failure elsewhere in the file does not count. Results come
  from a reporter (`scripts/mutate-reporter.ts`) that prints one JSON line per top-level test, so
  nothing is read from human output.
- **Judged only when it can be:** its tests are run once unmutated first; if one fails, is skipped
  or does not finish there, the mutant is NOT CHECKED. If none of its tests runs once it is
  planted (an edit that stops the file loading), it is NOT RUN, never caught or survived: stricter
  than Python, which sees only syntax errors. Text found 0 or 2+ times is STALE. A run past
  `--timeout` is TIMED OUT. A list naming a test its file lacks, or has twice, is an error (exit 2):
  with two tests of one name, either failing would have counted as a catch.
- **One run each:** Python's `--runs` exists for timing tests; these tests are seeded simulations
  that read no clock, so one run decides.
- **The tree is never touched:** each mutant is planted in a fresh copy. Each test run is its own
  process group, killed whole on a timeout or on SIGTERM or SIGINT (exit 143 or 130), and the
  copies are removed.
- **In CI, not a separate workflow:** the 26 take about 6 seconds, so CI's typescript job runs
  them after coverage, with a 60-second limit per run so a hanging mutant cannot take the job's 15
  minutes. Python's take about 7 minutes and keep their own workflow.
- **Shown to work:** all 26 caught; and in a copy with a list of deliberately bad mutants, each
  verdict appears as it should: SURVIVED, STALE (0 and 8 matches), NOT RUN (a syntax error), NOT
  CHECKED (a test failing unmutated, and a skipped one), TIMED OUT (an infinite loop, 10 s), plus
  exit 2 for a duplicated test name, a bare `--timeout`, an unknown mutant or option and a missing
  test file. `test/mutate.test.ts` pins the verdicts, argument parsing, the reporter's lines and
  planting (including replacement text holding `$&`).
- **One mutant is equivalent in behavior:** `lease-unsent-round-zero`. Without the guard the
  lease expiry is NaN, and `holdsLease()` is false either way; only the test's read of the private
  `leaseExpiry()` sees it. Kept, and labeled in the list, since the guard keeps the expiry a number
  for any later use of it.
- **Review** (an independent agent, its own probes): confirmed the verdict rules, that each
  mutant fails only its own test and on an assertion about the behavior named, the reporter's
  round trip of awkward names, and determinism. Found: SIGTERM ignored until the run ended, since
  the first runner was synchronous (now asynchronous, and the handler kills the running group);
  a duplicated test name counted as caught; a skipped named test reported as missing; a bare
  `--timeout` accepted; CI's 600-second default against a 15-minute job; `import.meta.main`, which
  Node's documentation gives as "Added in: v24.2.0, v22.18.0" (checked here: undefined on 22.17.0),
  so on 24.0 and 24.1, which `engines` admits, the script would have been a silent no-op (now a
  path comparison); a test title promising a check it did not make; and this section cited before it
  existed. All fixed.

## Local CI runs

GitHub's hosted macOS runners are sometimes never acquired ("The job was not acquired by Runner of
type hosted even after multiple attempts"): on three of the four pushes from 408e23d to b0dfa1b one
macOS cell did not run, leaving CI red with nothing wrong. Each time the python job was run here by
hand and its result posted as a commit status, `local / macOS (3.11, 3.15)`. `python3 -m
tests.local_ci` is that procedure, so it is the same each time and cannot post what it did not see.

- **What it runs:** on a clean `git archive` export of the commit, never the working tree, the
  suite under each Python, a wheel built with the pinned setuptools, the suite again from that
  wheel installed into a fresh venv per Python and run from outside the source tree (`-I`), and
  mypy. Each step runs in a process group of its own, killed whole on a timeout (600 s a step).
- **How it differs from CI, said in the status it posts** ("the same from one wheel, mypy on
  3.11"): mypy runs once, under `.venv`'s 3.11, as in CI's 3.11 cells; CI's 3.15 cells run the same
  check (pyproject.toml targets 3.11) under 3.15, which would need the tools installed under 3.15,
  so downloaded. The wheel is built once, not per cell, and the 3.11 suite runs under `.venv`, which
  has the dev tools installed. The wheel goes in with `--no-index --no-deps`, the same as CI's pip
  since `raft_kv` has no dependencies.
- **It posts only a pass:** with `--post`, a status goes up only if every step passed. A suite
  counts as passed only if unittest printed OK, exited 0 and ran at least one test; a crash, a
  missing verdict or a timeout fails it. The commit is checked to be on GitHub before the run, not
  found out by a refused post ten minutes later. A failed run posts nothing and keeps each step's
  output; a passing one removes it. The description is kept within GitHub's 140 characters
  without ever cutting the verdict.
- **Shown:** a full run on b0dfa1b passed every step in 9 min 55 s, as the hand runs had. With one
  interpreter replaced by a wrapper whose unittest fails, and `--post`: the step was named FAILED,
  exit 1, nothing posted (the commit's statuses stayed at one), the logs kept. And on a scratch commit
  that contains it, so its own tests ran in the export and from the wheel: 268 tests each, all four
  suites OK, 9 min 43 s, nothing left behind.
- **Its tests,** `tests/test_local_ci.py`, replace `.venv`, git and GitHub rather than rely on them,
  because CI's wheel step runs the suite from a copy of `tests/` alone; they pass there under both
  Pythons. They cover the verdict reading, the description, posting and refusing to post, each
  step of the pipeline failing in turn, that every step runs in the export of the commit asked
  for and never in the checkout, the usage errors, the logs kept or removed, and a timeout
  killing a test's own child.
- **Its mutants,** 30, are kept in `tests/mutants.py` (section "Local CI runs"), so the Mutants
  workflow checks them with the rest; each fails its named test on an assertion, not a crash.
  A second review of the first 17 found three caught only by a crash (an IndexError, a
  FileNotFoundError, and a mock whose missing return code raised the wrong error), and eleven
  more faults no test caught. The worst were three ways of testing something other than the
  commit the status is posted to: exporting HEAD, or running the suites or mypy in the working
  tree. Others were a build's exit status or a second wheel ignored, an empty archive or a failed
  `tar` accepted, a failed `pip install` ignored, and `on_github` taking any commit GitHub
  returned. The tests now check each of these, and each is a mutant; the two crash-caught
  mutants were replaced by ones a test asserts on. The last two of the eleven are left
  uncovered, as the review rated them low: removing the `.venv` existence check (`version_of`
  refuses the missing interpreter anyway, with a less helpful message), and removing the `^`/`$`
  anchors from the verdict pattern (it would then match "OK" inside a line of test output, but
  the last match still decides, and unittest's verdict line is normally the last thing it prints).
- **Review** (an independent agent, its own runs on scratch commits): found that four of the
  first tests passed only inside a checkout, so any commit containing them would have failed its
  own local run, and CI's wheel step (fixed as above); that the status did not say how it differs
  from CI, though the docstring said it did, and that the mypy difference was misdescribed (CI
  checks the 3.11 target in both cells); the pipeline itself untested (seven of its mutants
  survived); `--timeout nan` and a non-Python accepted; a local-only commit found out only by the
  post; 1200 s a step against CI's 20 minutes a job; a timed-out step's stderr lost; and this
  section cited before it existed. All fixed. It also noticed a `python3.15 -m unittest discover`
  left running in `python/` for 4 days 20 hours, parent PID 1: an orphan of an earlier run, not
  of this tool.


## Catch-ups dropped by a leader leaving office

`local_ci` on ad75f61 failed one run in four: under Python 3.15, inside the full suite,
`test_a_new_server_on_a_slow_disk_is_caught_up_not_given_up_on` waited 10 s for its second
catch-up to be promoted or given up on, and saw neither. It did not happen again: not in 30 runs
of the test alone at a load average of 57, nor 100 at up to 120 with every change of leadership
logged, nor 6 runs of the whole `test_server` module. Forcing a campaign mid catch-up did not
unseat the leader (the others' leader contact refused it), and nor did stalling the shared event
loop for a second (every server stalls with it).

- **What reading the code found,** in both ports and confirmed by an independent review: every
  way a catch-up ends is counted as a promotion or an abort, except one. A leader that leaves
  office, by adopting a newer term or stepping down (a failed quorum check, or leaving its own
  committed configuration), cleared its catch-up and counted nothing. Clearing it is right: a
  later leader does not carry a predecessor's catch-up on, and the caller of `add_server` learns
  of it from the configuration not changing. But the test waited on the two counters, so it would
  wait out its 10 s for an ending it could not see. That fits the failure; it is not shown to be
  its cause, since it never recurred.
- **The change:** a third counter, `catch_up_drops` / `catchUpDrops`, counted where a catch-up is
  cleared on leaving office, and only if there was one. Becoming leader also clears it, but no
  catch-up can exist there (one exists only while leading, and a leader reaches neither election
  path), so it counts nothing. Recordings and the simulator read no node stats, so neither changes;
  the simulator's summaries do not tally drops.
- **The test** now waits for any of the three endings and, failing, names them with s1's role,
  term, catch-up and whether its server failed. With s1 made to step down it fails in under 2 s
  with `(0, 1, 1) != (1, 1, 0)` and "s1 follower in term 1"; with no ending at all, after 10 s
  with "no ending after 10 s". The review found two other ways to see no ending that the counter
  cannot show: s1's server failing (stopping cancels its timers, leaving the catch-up set), which
  the message now names, and an event loop so starved that ten checks take over 10 s.
- **Tests,** in both ports: a newer term, and a failed quorum check, each end a catch-up as one
  drop and no promotion or abort; leaving office with no catch-up, or after a promotion or an
  abort, counts no drop (each asserting the node did leave office). Mutants, three in each port,
  all caught on an assertion: the drop uncounted at either site, and a drop counted with no
  catch-up.

## A leader whose disk hung

"A follower whose disk hung" recorded the leader's own hung disk as not covered. A leader's
AppendEntries, InstallSnapshot and TimeoutNow go at once, before its own sync (they need only
its term on the disk), so its heartbeats kept its followers for as long as its disk hung, while
nothing it waited on was answered and no other server could be elected.

- **Reproduced** (three voters on one machine, 150-300 ms election timeouts, the default
  `copy_limit` of 5 s; leader 1's syncs held for 12 s; one write at a time against whichever
  server leads, each given 0.5 s, 0.1 s apart; 2 runs): 0 of 20 writes answered in time, and 1 was
  still leader in term 1 at the end. They were committed: the review found 1's commit index at 22
  when the hang ended (the no-op and every write), the followers' at 2 (their leaderCommit is
  capped to what 1's finished syncs cover), and all three at 22 after. What failed is the answers.
- **The change, in the server:** past `copy_limit`, the same limit a follower's copies stop at, a
  server sends none of the messages that go at once; `sends_withheld` counts them. Its followers
  hear nothing, time out and elect another; the old leader steps down by check-quorum or on the
  new term. Only messages are removed, which Raft allows. Everything else a server sends already
  waits for its sync. `Server._disk_hung()` is the test both paths now share: a sync running, and
  running longer than `copy_limit`.
- **Measured after,** the same probe (2 runs): server 3 was elected in term 2 at 5.42 s and
  5.44 s; 64 of 73 and 63 of 72 writes answered in time; 1 ended as a follower in term 2, having
  withheld 8 and 6 messages.
- **The cost:** a leader whose disk works but whose syncs run past 5 s loses office, the trade
  "A follower whose disk hung" made for followers. So does one whose sync waits more than 5 s
  behind a checkpoint, since the age counts whatever was queued ahead of the sync on the disk
  thread (checkpoints of up to 1.6 s are recorded there). A leader with nothing to sync is never
  taken to have hung: the age is the running sync's.
- **TimeoutNow is withheld too,** which the review noted would be safe to send (its target already
  holds the leader's log) and would hand over sooner. Left in: one rule for every message that
  goes at once, and the followers elect another 150-300 ms later anyway.
- **Python only.** The TypeScript node's only host is the simulator, which has no disk thread.
- **Tests** (`BackgroundSyncTest`, `copy_limit` 1 s or 0.3 s):
  - a leader whose syncs are held keeps its term at 0.5 s, sending, and is replaced by 2 or 3
    later, which commits a write; once its disk is back it catches up as a follower;
  - a leader whose syncs each take 0.6 s, one after another for 3 s, keeps its term and withholds
    nothing;
  - a leader idle for over three limits after its last sync keeps its term and withholds nothing;
  - `_Host.send` with a fake clock: AppendEntries, InstallSnapshot and TimeoutNow all go at
    exactly the limit and are all withheld 1 ms past it; they go again once the sync is done, and
    with `copy_limit` None.
  - Mutants (`tests/mutants.py`, section "A leader whose disk hung"), each caught by its listed
    test: the leader's check removed; a withheld message sent anyway; withheld and not counted;
    the age ignored (fails 15 of `BackgroundSyncTest`'s 32 tests); a hang without a running sync
    (caught by the idle test, and with `disk_thread=False` by `test_inline_syncs_still_work`);
    every message withheld, not only those sent at once (caught by the follower's hung-disk test,
    on its `copies_withheld` count: what the mutant does, dropping held replies and votes rather
    than holding them, is safe and untested); only AppendEntries withheld; the limit at three
    times its value; and at `>=` rather than `>`. The last three, from the review, survived every
    earlier test and are caught by the fake-clock test. The follower's `copy_limit_ignored` was
    rewritten for the shared check. One near-equivalent the review found survives: the check
    also requiring the message's term on the disk.
  - 276 tests pass (1 skipped); mypy is clean; coverage 99.44%, with every new line run.
  - One full run under coverage, at a load average of 76 (another project's processes), failed
    `test_a_leader_keeps_a_server_taking_a_snapshot_on_a_slow_disk_in_touch`: its leader stepped
    down in term 1. The cause is not known; that run did not record `sends_withheld`, and the
    change acts only once the leader's own sync, which that test does not delay, has run 5 s.
    Rerun 8 times (load average 76 before, 52 after), with `sends_withheld` printed: 8 passed, 0
    withheld each time.
- **Review** (an independent agent, its own probe and mutants): safe, and it works: the old
  leader steps down, cannot raise its term while hung (its pre-votes are held), and ended a
  follower in term 2, caught up, in 6 of 6 runs including a 25 s hang. It found "committed" where
  the probe measured answers, the TimeoutNow and checkpoint points, the two surviving mutants
  above, and 13 for 14 failing tests (15 since the fake-clock test).

## One encoding per snapshot

"When to snapshot" left this as not done: `Storage.persist()` encoded every record with `_dumps`
before changing anything, so a record that cannot be written changes nothing. For a snapshot
record that encoding was thrown away; the checkpoint then encoded the whole state, which holds
the record's snapshot, again. Both run on the event loop (the server hands only the disk's
writes and syncs to its disk thread).

- **The change:** a snapshot record is folded into a copy of the state (a new dict and a new
  log list; `_fold` changes the log in place), the checkpoint is encoded from that copy, and
  only then is the copy kept and the write counted. The rest of the record (its term and vote,
  its log, any other key), which is small, is still encoded alone first: the fold drops what it
  does not know, so without that a record with an unencodable key the fold drops was written.
  `RaftNode._persist` never builds one, but the promise stays whole. Other records are encoded as
  before.
- **Also fixed:** a record that does not meet the stored log raised after `writes` was counted,
  on both paths. It is now counted only once `_fold` has accepted it. Nothing outside
  `storage.py` and its tests reads `writes`.
- **Measured** (`persist()` of a snapshot record, the disk's work handed to a no-op through
  `run_on`, so what is timed is the event loop's share: the fold, the encoding and the frame's
  CRC; 5 snapshots a run, 7 runs, medians):

  | keys of 50 characters | checkpoint | before | after |
  | --- | --- | --- | --- |
  | 1,000 | 62 KB | 0.32 ms | 0.17 ms |
  | 10,000 | 629 KB | 4.08 ms | 1.89 ms |
  | 100,000 | 6.4 MB | 45.75 ms | 19.85 ms |

  The review's own benchmark, old and new alternating: 0.34 to 0.19, 3.69 to 1.73 and 40.05 to
  20.05 ms; with the disk's writes done inline under `fsync`, 0.66 to 0.51, 4.29 to 2.43 and
  41.0 to 21.9 ms. Not counted: the server's `_json_copy` of the snapshot before `persist()`.
  Not measured: a running server's throughput or latency. Snapshots are rare, so what this
  removes is a stall of the event loop once per snapshot, not a cost per write.
- **Tests** (`StorageTest`):
  - a snapshot record whose data holds a NaN, a lone surrogate or an object raises and changes
    nothing: counts, the log a later record meets, and the term and vote a later checkpoint
    writes out;
  - one with an unencodable term and vote, log `from` or other key raises and changes nothing;
  - a snapshot record with a term and log of its own is read back as the folded state;
  - a second checkpoint, without reopening in between, is made from the state the first left;
  - a log record that cannot be encoded or does not meet the log is not counted, adds nothing
    to `log_bytes`, and is not in the state a later checkpoint writes out.
  - Mutants (`tests/mutants.py`, this section), 9 of 9 caught by their listed tests: folded in
    place; the log list shared with the stored state; counted before the encoding; the folded
    state not kept; the checkpoint written from the record rather than the state (caught as a
    crash on reopening, not on the comparison); the rest of the record unchecked; and on the log
    path, counted before the fold, folded before the encoding, and its size added before the
    fold. The last two, from the review, survived the first version's tests. Not caught, by
    design: encoding the snapshot twice again, which only costs time.
  - A first version also had a mutant sharing the state's dict but not its log. The review
    showed it cut the stored log in place all the same, a duplicate of "folded in place", and
    that no mutant needs the test's check of the term and vote a later checkpoint writes out. The
    mutant was removed; the check stays, as a guard no planted bug has been found to need.
- **Not covered, and older than this:** a log record with a float `from` and a term and vote
  applies the term and vote in place before the `TypeError` from slicing; the node always gives
  an `int`. (Fixed since, with more like it: "A record checked before it is folded".)
- **Review** (an independent agent: a side-by-side fuzz of old and new, 1,000 trials of 30
  records, comparing exceptions, counters, state and file bytes; its own mutants and benchmark):
  identical for every valid record, down to the bytes on disk. It found the parts of a record
  the fold drops no longer checked (fixed above), the two surviving log-path mutants, the
  duplicate mutant, and that the snapshot path's counting changed too.
  - 280 tests pass (1 skipped); mypy is clean; coverage 99.44%, `storage.py` 100%.

## Uncovered branches by line

CI's TypeScript coverage changed with no TypeScript changed: on 1d3514e, `src/kv.ts` reported
98.04% of branches and the total 98.37%. The other 7 runs since the floors ("Coverage floors")
reported `kv.ts` at 100%: 02e22a7 before it, 7ff8067 after, and five earlier, of which all but
the first (da2f315, before "TypeScript coverage", 96.02%) reported the total at 98.43%. Node's
table names uncovered lines, never branches, and its line column was empty, so the log could
not say where.

- **What it was** (found by the review, then checked here against Node's source and rerun):
  - Node's test runner merges the coverage of each test process in the order it reads them from
    a directory (`opendirSync`, unsorted; `internal/test_runner/coverage` in Node 24.21.0). Its
    `mergeCoverageRanges` keeps a range with count 0 from the files merged so far only when the
    next file has a count-0 range containing it or inside it. So how many never-run ranges
    survive, and so how many branches are counted, can depend on that order.
  - `KvStore.fingerprint()` sorted with `(a < b ? -1 : a > b ? 1 : 0)`. Its last arm never runs,
    since map keys are unique, and the processes that call it report that never-run range in
    different shapes.
  - Reproduced: the 36 per-process coverage files of one local run (kept with
    `NODE_V8_COVERAGE`), merged by Node's own `TestCoverage` in shuffled orders. In 5 of 400
    orders, `kv.ts` had 50 of 51 branches and the total 1,633 of 1,660, which Node prints as
    98.04% and 98.37%, CI's figures; in the other 395, 50 of 50 and 1,633 of 1,659. The one
    branch beyond the 26 always uncovered was `src/kv.ts:114`, the comparator. (The review's own
    runs: 2 of 300 and 9 of 1,000.) So the run that said 51 was the accurate one.
  - Inference, not observed: that CI's run went this way (the figures match exactly, but its
    order cannot be seen), and that a Linux runner's directory order varies from run to run.
  - Not reproduced by whole runs: 3 runs of `npm run coverage` and 16 of a loop on this Mac gave
    98.43% each (the loop's later runs on part-changed code, so it says little), and the order
    there evidently held.
- **The risk:** the line floor is 100%. A never-run range in the shapes that make one line
  count, merged the same way, would fail CI at random. None was seen, but the mechanism allows
  it.
- **The fix, at the cause:** the comparator is `Number(a > b) - Number(a < b)`: the same order
  (UTF-16 code units), 0 for equal keys, and no branch. After it, the same experiment on a fresh
  run gave one answer in 400 of 400 orders: `kv.ts` 48 of 48, total 1,631 of 1,657 (98.43%),
  the same 26 branches uncovered in every order. Lines are unaffected: 4,702 of 4,702 in every
  order. Nothing else in `src/` or `sim/` varied across those orders.
  - Nothing had tested the sort at all: both stores in the fingerprint test wrote their keys in
    the same order. A test now writes keys in two orders, including an empty key, upper and lower
    case, a prefix, an accented letter, an astral character and U+FFFF (which sorts after the
    astral character's high surrogate), and checks the exact output; it passes on the old
    comparator too. Mutants, all caught: the sort removed, reversed, and by `localeCompare`.
- **And a report, for whatever comes next:** `npm run coverage` also writes `lcov.info` (Node's
  lcov reporter beside its spec reporter; checked that a missed floor still exits 1 with its
  message, and that a failing test still exits 1). `scripts/uncovered.ts` reads it and prints
  every line, branch and function never run, by file and line: `npm run coverage:uncovered`, a
  CI step after the floors, run even when they fail but skipped when there is no `lcov.info`. A
  report, not a check: it exits 0 once printed, 2 on a usage error or a file that is missing,
  holds no record, or is not lcov as Node writes it. Today it shows 0 lines, 26 branches (the
  ones "TypeScript coverage" left uncovered on purpose) and 1 function, `snapshotChain` in
  `sim/invariants.ts` at line 120.
  - Node writes each record's FN lines, then the FNDA lines in the same order, and names repeat
    within a file (`sim/recording.ts` has 11 names used more than once, such as two classes'
    `apply`). The script pairs them by position; a first version paired by name and gave the wrong line when the first of
    two same-named functions was the one never called (the review's reproduction).
  - It accepts taken "-" in BRDA, which the lcov format allows; Node 24 always writes a number.
- **Tests** (`test/uncovered.test.ts`, 6): lines, branches and functions never run, per file and
  in line order, with functions listed out of line order, a name used twice and names holding
  commas; the report's totals and lines; CRLF and blank lines; 19 malformed inputs refused,
  each with its message; FNDA lines paired with their own record's FN lines; the command's
  output and exit status for a report, its default file, and five failures.
  - Mutants (`test/mutants.ts`, 13 for the script, all caught): "-" refused; a line never run
    ignored; a function never called ignored; lines, or functions, left unsorted; FN lines
    shared between records; FNDA paired by the last FN of its name; an FNDA's name, or the FNDA
    count, unchecked; FN after FNDA accepted; a record without its end accepted; an unknown tag
    accepted; no records reported as a report. With the three for the sort, 45 TypeScript
    mutants, all caught.
  - 264 TypeScript tests pass; tsc is clean; coverage 100.00% lines, 98.43% branches, 99.72%
    functions (`scripts/` is not measured).
- **Review** (an independent agent; it read Node's coverage and lcov reporter source and
  reproduced the merge): found the cause above, which the first version of this section called
  unknown; the parser's pairing by name; a mutant that survived (functions unsorted); that Node
  never writes "-"; that 98.04% alone also fits 100 of 102 (the total rules that out: 1,683 of
  1,711 prints as 98.36%); and a CI step that would fail a second time when the tests never ran.

## Coverage that varied by timing

The Python coverage that CI's Linux 3.11 job measures moved between 11 and 12 statements missed
without the code moving it: b0dfa1b, c8fad5f and ad75f61 changed nothing in `raft_kv` and read
12, 11 and 12 (99.41%, 99.46%, 99.41%); 7ff8067 to c25c590, also with no change there, 12 then
11. The tables of the nine runs since the floors (da2f315 to c25c590) differ in three places,
once line numbers are mapped across the commits that did change `raft_kv` (02e22a7, 1d3514e,
7ff8067), each a path that only a race reaches:

- `server.py`, an answer held for a sync whose caller gave up while it waited (`_after_sync`'s
  `settle` finding the future done): missed in 5 of the 9 (da2f315, 3cd55e0, b0dfa1b, 1d3514e,
  7ff8067; line 699 in the first three, 709 since), run in the other 4.
- `server.py`, a caller giving up on a proposal while another proposal at the same index still
  waits (`_drop_proposal` keeping the rest): missed once, in ad75f61 (line 811 there).
- `client.py`, a retryable answer that names no other server (`ProposalLost` or `ReadAborted`):
  the client tries the same server again rather than moving on. Missed once, in c25c590, the
  branch 226 to 230.

The floor is 99% with about half a point to spare (99.5 since "Race paths, reached directly"), so this failed nothing; but a coverage figure
that moves by itself hides a real change of the same size, and "TypeScript coverage" and
"Uncovered branches by line" found the same kind of thing on the TypeScript side.

- **The change:** a direct test for each, so no timing decides whether they run:
  - three answers held for one sync, one of whose callers gives up before it is done: that one
    stays cancelled, the others get their result or exception, and nothing is left held. (Without
    the check, settling it raises `InvalidStateError`, which `_synced` takes as a failure: the
    server stops.)
  - two callers' proposals at one index: dropping one caller's leaves the other's waiting and
    cancels the dropped future, and dropping the other's then removes the index. (A first version
    also put one caller's future at a second index; the review showed that cannot happen, since
    each future is tracked once.)
  - a fake server answering `ProposalLost`, then `ReadAborted`, then a result, with a second
    address where nothing listens: the client asks the same server three times, is never
    redirected and never moves on.
- **Checked:** the three tests alone, under coverage, run `server.py` 709 and 821 and take
  `client.py` 226 to 230. They also run 825, `_drop_proposal` cancelling a future not yet done,
  recorded in "Measured coverage" as unreachable through `_wait` (still true there).
- **Mutants** (`tests/mutants.py`, this section), 5 of 5 caught by their listed tests: the
  done-check in `settle` removed (it then raises `InvalidStateError`); every retryable answer
  moving the client on; `ProposalLost` not retried; a drop taking the whole index; a drop keeping
  its own proposal.
- 283 tests pass (1 skipped); mypy is clean; coverage 99.54% (9 statements and 10 branches
  missed, from 11 and 12), `client.py` 100%.
- **Review** (an independent agent, from the nine CI logs itself, its own coverage runs and
  mutants): the three paths are all that varied, the run lists and counts hold, the tests passed
  60 of 60 in a row, and each mutant fails for the reason intended. It found the opening's first
  version citing runs that did change `raft_kv`, the unreachable shared future above, and that
  the client test's `every_retry_moves_on` is caught only by the attempt count (the client moves
  to the dead address, comes back and still gets its answer). It also found, outside this
  change, that `OutcomeUnknown` dropped from the answers that move the client on is caught only
  by a real-process test (`test_a_stale_read_from_an_isolated_leader_is_caught`). (Since "Answers
  that move the client on", a direct test catches it too.)
- **Not done:** the other race-only paths "Measured coverage" lists (a storage close failing
  during stop, a read aborted or restored after its caller gave up, the loop closed before a
  sync finished, a client gone while its answer is written) were missed in every one of the nine
  runs, so they do not move the figure; they stay uncovered. (Since "Race paths, reached
  directly", each has a direct test.)

## Answers that move the client on

The client moves to the next address on a server it cannot reach, and on `NotLeader` naming no
leader, the server itself or a malformed address, `ServerStopped` and `OutcomeUnknown`; it
follows `NotLeader` naming another server as a redirect; when the server it fails at was reached
by redirect, it skips that server if the turn comes to it; and when several calls fail at one
server at once, only the first moves it on. The review of "Coverage that varied by timing" found
that `OutcomeUnknown` dropped from that list survived every test in `tests.test_client` and was
caught only by `test_a_stale_read_from_an_isolated_leader_is_caught`, a real-process test
(checked: in a copy, `tests.test_client` 16 of 16 pass with it, and the process test fails).
`ServerStopped` and `NotLeader` moving the client on had no direct test either (the redirect
did: `test_calls_and_queries_reach_the_leader_from_any_first_address`).

- **The change:** three tests against fake servers, the client's attempts, redirects, turn and
  target checked after each:
  - each answer that moves it on (to the second address, 2 attempts, no redirect); `NotLeader`
    naming another server (straight there, 1 redirect, its turn unchanged); and a server reached
    by redirect that then answers `ServerStopped` (skipped in turn, so the client goes on to the
    third, 3 attempts);
  - a first address where nothing listens: the client goes to the second (2 attempts);
  - two calls at once failing at a first address where nothing listens: the client moves on
    once, to the second, and the third is never asked (the retry pause is 0.5 s, so both fail
    before either retries; 40 of 40 runs of the test class passed).
- **Mutants** (`tests/mutants.py`, this section), 9 of 9 caught by the new tests: each of
  `OutcomeUnknown`, `ServerStopped` and `NotLeader` dropped from the list; a redirect taken to the
  server itself; a malformed address followed; a named leader ignored; the failed server not
  skipped; a client staying on a server it cannot reach; two failures moving it on twice. Of
  these, the review reports that two survived the whole suite before: a client staying on a dead
  server (it built one that kept trying the dead address until it timed out), and two failures
  moving it on twice (that only costs a skipped server, since the turn wraps). The
  failed server not skipped survived until the redirect-then-stop case was added.
- 286 tests pass (1 skipped); mypy is clean; coverage unchanged at 99.54%, `client.py` 100%
  (every line was already run; what was missing was a test that would fail).
- **Review** (an independent agent, its own runs at the base and with the change, and mutants):
  the expected values, worked by hand from the code, hold; it reports the first test passing 100
  of 100 in a row and 200 of 200 across 8 parallel workers. It found the two surviving mutants above, a
  malformed address untested, the fake servers leaving connections unclosed (26 warnings under
  `PYTHONDEVMODE`, now 0), and that the first version said `NotLeader` had no direct test when
  its redirect had one.
- **Not done:** mutants that change only when the client pauses survive `tests.test_client`:
  the pause before a second redirect moved to the first, or dropped; the pause after a move-on or
  a connection error dropped. They change how fast a client retries, not where it
  goes. (Since "Retry pauses, counted", tests catch them.)

## A catch-up test paced by the machine

`test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs` failed in `local_ci` on
d095b6b (Python 3.11, the Mac's load average 20 to 28 when the run started), and 2 of 5 runs
when rerun alone with the load at 36 to 98 from other work; the next `local_ci`, started with
the load at 7.6, passed it in all four of its runs (3.11 and 3.15, from source and the wheel).
The failure was the same as in "A learner test that needed a promotion": its wait for the
learner to take a whole snapshot, 10 s, ran out.

Traced in a copy under 160 busy loops (14 cores), the learner was slow, not stuck. In four traces
the leader's offset into the snapshot (about 19,470 bytes) first left 0 at 1.6, 2.2, 4.3 and 4.4 s
(before that, in the slowest two, the leader took a newer snapshot each time before the first
piece was answered: the race "A learner test that needed a promotion" describes, here passing),
then kept rising, to 8,700, 11,400, 14,600 and 15,500 by 9 to 10 s; and the leader never gave the
catch-up up. With the limit raised to 120 s it took 10.4, 11.1 and
12.1 s, all passing; with 10 s it failed 6 of the 7 runs that reached it. At 28 and 80 busy loops
it took 1.2 to 2.2 s and 5.0 to 5.8 s. That the `local_ci` failure was this, and not something
else, is inferred: its log shows only the timeout, and the load then was other processes'.

- **The change, in the test only:** `until_moving` (in `tests/test_transport.py`) waits for a
  condition while a progress value keeps changing; it fails if the value stays the same for
  `stall` seconds, or at `timeout` even while moving. The test waits with stall 15 s and timeout
  120 s, and progress the furthest offset the leader has reached into a snapshot for the
  learner. A learner stuck at one piece is caught as before: the node gives the catch-up up after
  ten checks with no progress, one per `election_timeout_min` (1 s here; the first check only
  records where it is, so about 11 s), and the test then fails on `catch_up_aborts`. On a busy
  machine those checks stretch, so the stall may fire first; either way the test fails.
- **Furthest, not current:** the review found that the first version, which watched the current
  offset (and matchIndex), counted any change as progress, and the offset can fall back (the
  learner names where it is, lower or higher) or restart at 0 on a newer snapshot. A transfer
  going round in circles then looked like progress to the test and, since every rise counts as
  pieces taken, to the node too: two such mutants in `node.py` were caught only by the 120 s
  timeout (122.6 s against 12.6 s with the fixed 10 s, the review's run). With the furthest
  offset, a circle stops counting once it has gone round once: with each of those two mutants
  the test now fails with "no progress in 15.0 s", after 37.9 and 17.8 s in all. (Not every
  time: on CI at a3a03da the test passed in about 31 s under the first of them, and the mutant
  survived. It is now named for direct tests too; see "A transfer kept through compaction".)
- **Checked:** under 160 busy loops the test passed 5 of 5, in 14.6 to 16.7 s (its whole run,
  including the 1 s of writes before the catch-up and the wait for another compaction after).
  All five mutants that list it still fail it: the three it was written with (no compaction
  pause; a pause never lifted; no commit record), and `every_message_held` and
  `boot_redial_on_every_hello` (the review's runs, 2 of 2 each, 18 to 82 s for each mutant's two
  runs and a clean one, so no slower than before).
- **`until_moving`'s own tests:** it returns at once when the condition holds, and waits past
  three stall windows while progress moves; it fails when progress never moves, naming the value
  it stuck at; it fails when progress moves and then stops (0.3 s moving, a 0.2 s stall window:
  failing after 0.3 s and before 1.5 s; a first bound of 0.5 s failed once in the full suite, at
  0.491 s, since the last change seen can be a look before 0.3 s); and it fails at its timeout while progress still moves
  (0.2 s, failing before 0.6 s).
- **Mutants** (`tests/mutants.py`, this section), 7 of 7 caught. In `until_moving`: the stall
  check removed; a change of progress not restarting the stall window; the stall window
  restarted but the value not kept, so after the first change it never stalls (this survived
  until the moves-then-stops test); the timeout removed (this first hung its test, which the
  mutant runner counts as not caught, so that test is now bounded from outside); the condition
  ignored. In `node.py`, the two circles: a transfer that restarts on every newer snapshot, and a
  learner that never installs what it was sent. (The first is now named for other tests
  instead; see "A transfer kept through compaction".)
- 290 tests pass (1 skipped); mypy is clean; coverage 99.54% (`raft_kv` only, so the helper is
  not counted).
- **Review** (an independent agent, its own load runs, traces and mutants): the timings and run
  counts above hold against the scratch traces; the test passed 5 of 5 and `until_moving`'s own
  tests 20 of 20 under 160 busy loops. It found the circles above, the surviving
  moves-then-stops mutant, that the node's patience is eleven checks rather than ten, that the
  first version cited two traces of four and three mutants of five, and the loose bound on the
  timeout test.
- **Not done:** other tests with fixed deadlines. The review ran `BackgroundSyncTest` twice under
  160 busy loops with the load average at 215 to 268, partly from other work, and five failed
  waiting for a condition: `test_a_follower_sends_no_copy_in_a_term_not_on_its_disk`,
  `test_a_follower_whose_disk_hung_keeps_no_leader_in_office` (2 of 2),
  `test_a_leader_idle_past_the_limit_after_a_sync_keeps_its_term`,
  `test_a_leader_whose_disk_hung_gives_way_to_another` and
  `test_a_new_server_on_a_slow_disk_is_caught_up_not_given_up_on`. That load is far beyond any
  seen in CI or `local_ci`, and none was traced, so they are candidates, not cases of this.
- **The five again, alone** (2026-12-10, on 91fdd81): ten runs of only these five, not the whole
  class, under 28 busy loops (twice this machine's 14 cores) while an unrelated emulator took
  most of the rest. The 1-minute load read after each run rose from 18 to 98. All ten passed,
  each run taking 7.1 to 7.9 s. No heavier run was made, because the machine was already busy
  with that other work. So they hold to a load of about 7 per core, and failed only at 15 to 19
  per core. Their timers are short: elections at 150 to 300 ms, and one test asserts that no
  election happens for 1 s. A loop starved that hard is expected to miss them as the protocol
  should, which a longer deadline would not cure, so they are left as they are. That
  expectation is untested, since none was traced. (Fixed since, for the first of them: its setup
  assumed server 1 won the first election; see "Server 1 leads, whoever wins first".)

## Race paths, reached directly

"Measured coverage" left `server.py` paths to races that the cluster tests reach only by chance,
and "Coverage that varied by timing" left four of them uncovered. Each is now reached by a
test that sets up the state the race would leave, and checks what the path does there:

- **A storage close that fails during stop:** closing the log fails with EIO on the disk thread.
  `stop()` still finishes, the disk thread is still shut down, a second `stop()` returns, and
  calls fail with `ServerStopped`. A new server then opens the same directory, which needed a
  fix, below.
- **Reads after a change of term or role:** with nothing changed since the last batch, no read is
  looked at. After a change, a read from an older term is aborted with `ReadAborted`, and one whose
  caller already gave up is removed and left as it was. A read in the current term is kept, and so
  is a leader's read while the server still leads.
- **A snapshot restored past a proposal whose caller gave up:** that proposal is left as it was.
  The one beside it at the same index gets `OutcomeUnknown`, and so does one at the snapshot's
  last index. One past the snapshot waits on.
- **`_drop_read`:** it cancels the dropped read and removes only it; a read already answered is
  left with its answer. This path was filed as unreachable through `_wait`, which is still so.
- **The loop closed before a sync finished:** the callback drops the result and logs nothing
  where an exception would go, and releases nothing. With the loop open, the same callback hands
  the result over, and what waited on the syncs it covers is released.
- **A client gone while its answers are written:** `CLIENT_IN_FLIGHT + 2` answers each fail in
  `drain()`, where asyncio reports a closed connection. Each one frees its slot, so one more answer after them is written, and no task leaves an
  exception that nobody retrieved.
- **`replay.py`'s last line** is run in the test process too, on an empty directory: status 0 and
  "0 files". As `__main__`, `replay_file` cannot be pickled for the worker processes, so files are
  replayed only by the test that runs it in another process.

**A fix it found.** `Storage._close_now` closed the log and then the lock, with nothing between
them to catch a failure. When closing the log failed, the lock stayed open with its `flock`
held, and the directory stayed locked until the process exited. A server stopped that way could
not be started again in the same process ("is in use by another process"). The review showed
this, and the first version of the test hid it: its fake close closed the real files and then
reported the failure. The lock is now closed in a `finally`. Each fd is forgotten before its
close, because after a failed close Linux and macOS have already released it, and closing it
again could close a reused one. `tests.test_storage` gains a test that a failed log close still
releases the lock and closes nothing twice, and the server's test fails the real close.

Results:

- 299 tests pass (1 skipped). mypy is clean. `tests/mutants.py` holds 217 mutants.
- Coverage on macOS is 99.83%, up from 99.54%: 2 statements and 5 branches missed. What is left
  is the five guards "Measured coverage" lists as unreachable: `node.py` 1090, 1190 and the
  1332 branch, and the two `linearizability.py` branches.
- The floor in `python/pyproject.toml` rises from 99 to 99.5. It is not at the figure because CI
  measures on Linux, where `storage.py` 87 (`F_FULLFSYNC`) is not taken.
- **Mutants** (`tests/mutants.py`, this section): 17, all caught. They cover each guard
  removed, each path made to do too much (every read aborted, a stale read kept, a read dropped
  with every other one) and the slot never freed. Four came from the review: the lock not
  released after a failed log close, the log fd closed again, a restore that misses its last
  index, and a sync handed over for none.
- One mutant first timed out instead of failing: a stop that raises left teardown waiting on a
  second stop forever. That test now stops its server itself, under a bound.
- **Review** (an independent agent, its own coverage runs, a simulated Linux run and 17 mutants
  of its own). Coverage and the floor held: 99.83% on macOS, and 99.81% with `F_FULLFSYNC`
  removed, where the only new miss is `storage.py` 87. It found the lock above and these test
  gaps, all fixed: no proposal at the snapshot's last index, the handed-over sync checked only
  by a flag, the client-gone test failing in `write()` rather than `drain()`, and an assertion
  that could not fail. Two of its survivors are caught by older tests: the role clause of the
  read check, by `test_a_read_is_aborted_when_its_leader_steps_down`, and replay ignoring
  `main()`'s status, by the test that runs it in another process. It found no flakiness in 20
  runs, and no warnings under `PYTHONDEVMODE`.

## A transfer kept through compaction

The Mutants run on a3a03da failed: 216 of 217 caught. The survivor,
`snapshot_transfer_restarts_on_every_newer_snapshot`, makes a leader that takes a newer snapshot
restart every transfer in progress from the newest. It was caught on 91fdd81's run after about
34 s, and survived on a3a03da's, where its test passed in about 31 s. Its one test,
`test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs`, catches it only if the
leader compacts again before each transfer finishes. On a fast enough runner the learner
finishes first, so the catch depends on timing. That a faster run let it through is my
inference, not reproduced.

It did not need to survive. `tests.test_replay.ReplayTest.test_every_fixture_replays_exactly`
already fails under it, every time, because the replay fixtures recorded from the TypeScript
take this path (the review found it, and `--find` confirms it). `tests/mutants.py` named only the
cluster test, and a mutant is caught only if a test named for it fails. It is now named for the
replay test and for a direct test.

The behaviour now has two direct tests in `tests/test_snapshot_pieces.py`, which drive a leader
node by hand with a 10-character chunk size and a snapshot every three entries:

- **A transfer under way keeps its snapshot:** server 2 has taken the first 10 characters of
  the snapshot at index 4 (last term 3), and the leader commits index 7 and takes a newer
  snapshot there (last term 4). A heartbeat at once still sends the old snapshot's piece from
  offset 10, and the pieces after it, at offset 20 and the last, are the old snapshot's too,
  under its own index and term. Once server 2 has installed the old
  snapshot (`matchIndex` 4), the next transfer takes the newest, index 7, from offset 0.
- **A transfer not yet under way takes the newest:** with only the first piece sent and no
  reply that moved it, a newer snapshot replaces the old one, and the heartbeat sends the newest
  from offset 0. (Changed since: only once the server has been silent for ten quorum checks, or has none of it; "A snapshot
  kept from its first piece".)

Mutants (`tests/mutants.py`, this section), each caught 5 of 5 (`--runs 5`):

- `snapshot_transfer_restarts_on_every_newer_snapshot`, now named for the first test instead of
  the cluster test.
- A transfer that never switches to the newest, even before it starts.
- A transfer that resends from offset 0 every time.
- From the review: a piece that names the newest snapshot's term over the old snapshot's text
  (it would install index 4's state labelled term 4), and a transfer that still switches at the
  first offset past 0. Both survived every test before.

The review also ran mutants of its own on the transfer code. It reports that most are caught
here or by older tests, and three are not (not rerun here):
- The offset reset made strict (`>` for `>=`). Rerun since, it is caught in both ports, by the
  resend test ("The TypeScript twin", below).
- The finished transfer never deleted, or deleted with `>` for `>=`. That one changes nothing
  anyone sees: the leftover entry resets to 0 and switches to the newest anyway.
- The piece naming the newest config. That one is equivalent in this setup, where the config
  does not change. (Caught since: "The configuration a piece names".)

The TypeScript node has the same condition (`src/node.ts`) and no direct test of it. The replay
fixtures, recorded from it, check the Python against it. (It has the two tests now: "The
TypeScript twin", below.)

Results: 301 tests pass (1 skipped), mypy is clean, coverage is unchanged at 99.83%, and
`tests/mutants.py` holds 221 mutants.

### The TypeScript twin

The two tests now exist in `test/paths.test.ts` too, driving the TypeScript leader the same way:
term 4, a snapshot through index 4 (last term 3), pieces of 10 characters, and a host whose
snapshot is the newer state, taken when index 7 commits. They check the same pieces, by
snapshot index, last term, offset and text.

`test/mutants.ts` gains the five mutants of this section, written against `src/node.ts`, each
caught by the first test or (the one that never switches) the second. It also gains
`snapshot-reset-strict`, the reset made strict.

The earlier review's "not caught" for that one did not hold up. Planted here, it is caught in both
ports: in TypeScript by `a transfer whose every piece arrived but did not take starts again from
the beginning`, and in Python by `SnapshotResendTest`'s twin of it, now listed as
`snapshot_offset_reset_strict`. With every character acknowledged, the offset equals the text's
length; kept there, the next piece is empty at that offset rather than the first piece again.
Which tests the review ran it against is not recorded, so why it saw it survive is unknown.

The review of this change planted 15 mutants of its own on the transfer code and ran them against
all of `test/paths.test.ts` and `test/snapshots.test.ts`. Two changed behaviour, survived, and
survived in Python's `tests.test_snapshot_pieces` too (the Python runs were not against the full
suite). Both now have a test in each port, and a mutant in each list:

- **A late reply about the old snapshot moving the newer transfer**
  (`late-reply-moves-the-newer-transfer`, `late_reply_moves_the_newer_transfer`). The `moved`
  check, without its comparison of `lastIncludedIndex`, lets a reply about the snapshot at
  index 4 move the offset of a transfer that has already switched to index 7. That is this
  section's own case. Test: the transfer switches before any reply comes; a reply about index
  4's offset 10 sends nothing and leaves the offset at 0; the next heartbeat sends index 7 from 0.
- **The last piece not marked done when the text is a whole number of pieces**
  (`piece-done-strict`, `piece_done_strict`): `>` for `>=`. By reading the code, the follower
  would then acknowledge every character, the leader would reset to 0, and the transfer would
  never finish. Test: a 20-character text in pieces of 10 sends (0, 10, not done), then
  (10, 10, done).

Also from the review: the "not yet" twin now checks that the offset is still 0 before
compacting, and `compact()` checks the newer snapshot's data, as the Python does.

Still surviving in TypeScript, by the review's runs (not rerun here), and left:

- The deletion of a finished transfer made strict, on either reply path, or removed from the
  InstallSnapshot reply path. In these tests the leftover entry resets to 0 and switches anyway.
  (Caught since, in both ports: "Finished transfers, and two servers on different snapshots".)
- A piece naming the newest config. Equivalent while the config does not change. (A test
  changes it since, and catches it: "The configuration a piece names".)
- A piece's text read from the leader's cached text of the newest snapshot rather than the
  transfer's own. No test has two servers on different snapshots at once. (One does since, and
  catches it: the same section.)
- Three the review judged equivalent: switching on `!sent || sent.offset === 0`, switching
  compared by `lastIncludedIndex`, and dropping the entry instead of resetting its offset.

Results: TypeScript, 268 tests pass, coverage 100% lines and 98.43% branches, and
`test/mutants.ts` holds 53 mutants (45 before). Python, 303 tests pass (1 skipped), mypy is
clean, coverage is 99.83%, and `tests/mutants.py` holds 224 (221 before; the 221 above is
that section's result).

### Finished transfers, and two servers on different snapshots

Three of the survivors above change what a leader sends, and now have tests in both ports
(`test/paths.test.ts`, `tests/test_snapshot_pieces.py`), each checking the pieces on the wire:

- **Two servers on different snapshots each get their own snapshot's text.** Server 2 is part
  way through the snapshot at index 4 when the leader compacts to 7 and server 3, a spare being
  added, is sent the newer one, so the leader's cached text is now the newer snapshot's. Server
  2's pieces at offsets 20 and 60 are still the old text, and the one at 60 is not the last. The
  newer text is 56 characters and the old 96, so at 60 a piece measured against the cache would
  be marked done, or reset to 0.
- **An installed transfer is not resumed by a late reply.** Server 2 installs the snapshot at 4
  (`matchIndex` exactly 4), and then a late answer to its first piece arrives. That answer moves
  the offset of a transfer kept past its install off 0. When the leader compacts to 7 and server
  2 stalls, a kept transfer would send it the old snapshot again, from offset 10. A dropped one
  sends the snapshot at 7 from 0.
- **A transfer is dropped once entries reach exactly its snapshot, and not before.** A slow
  server 2 is rewound into the snapshot at 7 and has taken 10 characters of it when its late
  answers to the entries arrive. The answer for index 6 leaves the transfer going on from 10.
  The answer for 7 ends it, so when the leader compacts to 10 and server 2 stalls, it is sent
  the snapshot at 10 from 0.

The first draft checked the count of transfers the leader holds instead, and the review of it
found that the wrong observable. Dropping a transfer one index early leaves the count at 1,
because the leader at once starts a fresh one from 0. Two of the draft's messages were also ones
no follower sends: an InstallSnapshotReply's `matchIndex` is 0 or the snapshot's index
(`replySnapshot`'s callers in `src/node.ts`), never 3. The tests above use only answers a slow
or reordering network could deliver.

Mutants, in both lists, each caught: the piece's text, its `done` and the offset reset each
measured against the cache; the finished transfer kept, or dropped strictly, after an install;
and the transfer dropped strictly, or one index early, on the entries path.

Results: TypeScript, 271 tests pass, coverage 100% lines and 98.43% branches, and
`test/mutants.ts` holds 60 mutants. Python, 306 tests pass (1 skipped), mypy is clean, coverage
is 99.83%, and `tests/mutants.py` holds 231.

### Which snapshot a finished transfer is measured against

A transfer ends when the server's match reaches the index of the transfer's own snapshot. That
is not the leader's newest snapshot, and not the one a reply names. Four mutants that measured
it some other way survived the tests above. Each changes what a server is sent, and each now has
a test in both ports:

- **One index early, on a piece's answer:** `a transfer is dropped once entries reach exactly
  its snapshot` gains a step. After the late answer for index 6, a piece's answer (match 6,
  offset 20) must send the piece at 20. Ended early, the transfer restarts from 0.
- **Against the leader's newest snapshot, on the entries path:** in `a transfer finished by
  entries is dropped even after the leader compacts past it`, server 2 is part way through the
  snapshot at 7 when the leader compacts to 10. Then its late answer for index 7 arrives. That
  ends the transfer, and server 2 is sent the snapshot at 10 from 0. Measured against 10, the
  transfer would be kept, and the old snapshot resumed from 10.
- **Against the snapshot the reply names (from the review):** in `a late answer about an older
  snapshot, from a server that held it already, keeps the newer transfer`, server 2 had
  committed index 4. So its answer to the first piece of the snapshot at 4 is `matchIndex` 4,
  from the follower's `index <= commitIndex` branch, and that answer is delayed. By the time it
  arrives, the transfer has switched to the snapshot at 7 and moved to offset 10. It must go on
  from 10, not restart.
- **Dropped after the next send, not before (from the review):** in `a transfer installed after
  the leader compacts goes straight on to the newer snapshot`, the install's answer, coming
  after a compaction, starts the snapshot at 7. Ended after that send, the new transfer is the
  one deleted, and server 2's answer to its first piece sends nothing until a heartbeat.

The review traced each test's messages to requests the leader had sent, delivered late, lost or
out of order. The review also found six variants it judged to change nothing: the install path
measured against the leader's newest snapshot, against the reply's own `matchIndex`, against the
match before the reply, or with `===`; and the entries path measured against the reply's
`matchIndex` or against the smaller of the two snapshots. Its reasoning, not checked here: once a match reaches a
transfer's snapshot, every path that raised it has already dropped the transfer. And a transfer measured
against a later snapshot switches to the newest anyway once its offset is back at 0. These are
not in the lists.

Results: TypeScript, 274 tests pass, coverage 100% lines and 98.43% branches, and
`test/mutants.ts` holds 64 mutants. Python, 309 tests pass (1 skipped), mypy is clean, coverage
is 99.83%, and `tests/mutants.py` holds 235.

### The configuration a piece names

Each InstallSnapshot piece carries a configuration, and it must be the configuration of the
snapshot whose text it carries. A new test in both ports, `a piece names its own snapshot's
configuration, not the newest one's`, sets this up as follows:

- Five servers, with a snapshot through 4 whose configuration is {0,1,2,3}.
- Server 2 is part way through that snapshot when the leader removes server 3 (index 7) and
  compacts there, with {0,1,2}.
- Server 4, a spare being added, then starts on the newer snapshot. So the leader's cached text
  is the newer one's.

Every piece server 2 is sent from there to the end of the old text names {0,1,2,3}. Its next
snapshot, once it has installed the old one, names {0,1,2}. Three mutants, in both lists, are
caught by it:

- **The newest snapshot's configuration.** The review read the follower's install code in both
  ports for what server 2 would do with it. It would take voters {0,1,2} and a configuration
  index of 4, where index 7 brings them. The newest snapshot covers only applied entries, so its
  configuration is committed, and the configuration index is read only on a leader's paths. By
  the review's reading, this is a wrong value until index 7 or a later snapshot arrives, not a
  safety problem. That is not checked here beyond the code it cites.
- **The leader's voters.** This one is the hazard. `changeConfig` takes a change into the
  leader's voters as soon as it is appended (`src/node.ts`, `changeConfig`, checked here). A
  piece naming them could put on server 2, as committed state, a configuration that never
  commits. By the review's runs, in TypeScript only this test catches it, and in Python the replay fixtures do too.
- **The cached snapshot's configuration (from the review).** This one survived both full suites
  against the first draft, which had no second transfer. The cache changes only when a transfer
  starts, so it held the old snapshot. Server 4's catch-up is in the test for this mutant.

The review also found that the first draft skipped from the piece at offset 20 to the install's
answer, so the pieces between were never checked. The test now walks every piece. A real server
answers the end of the text only after the piece at 90.

Results: TypeScript, 275 tests pass, coverage 100% lines and 98.43% branches, and
`test/mutants.ts` holds 67 mutants. Python, 310 tests pass (1 skipped), mypy is clean, coverage
is 99.83%, and `tests/mutants.py` holds 238.

## The catch-up limit, on the clock

The Python node had ten mutants on catching up a new server ("A new server's first answers on a
slow disk", "Catch-ups dropped by a leader leaving office"). TypeScript listed only the three
about drops. The other seven are now in `test/mutants.ts` too. One of them, a limit of 1,
survived there. The given-up test counted its checks with `CATCH_UP_PATIENCE` itself, so a
changed limit moved the test along with it. The Python unit test did the same; only the server
test and the replay fixtures caught a changed limit there.

The first fix wrote the count out as 10. The review called that a pin on the constant, not on
what the number is for: a server that never answers is given up on about 1.65 s in, at the
default 150 ms. It also found that neither unit test would see a check timer never set again,
because both fired the timer by hand. By the review's runs, in TypeScript that survived every
test, and Python's replay and server test caught it.

So the silent server in each port's given-up test now runs on the test's clock, with each timer
firing when due. It is still held at 1,649 ms and given up on at 1,650 ms, eleven checks 150 ms
apart. Limits of 1, 9 and 11 and a timer never re-armed all fail it in both ports. A refactor
that keeps 1.65 s, by another interval and count, would pass.

The review also found, in both ports:

- **Another server's snapshot pieces counted as progress.** If the guard naming the server being
  caught up is dropped, a dead new server is held, and every `addServer` refused, for as long as
  a lagging voter is taking a snapshot. This survived every test in both ports. Test, `another
  server's snapshot pieces are not progress for the server being caught up`: server 3 never
  answers, while server 2 answers one piece between each check, the last its install. Server 3
  is given up on at the same check as with no pieces at all.
- **A copy of a held answer counted as progress.** Python's given-up test checks this, and
  TypeScript's did not. It does now, together with the voters after a give-up. TypeScript's
  mutant once named for copies (`>=` for `>` on the match) is renamed
  `catch-up-unmoved-match-is-progress`, which is what it plants: it is caught by silence, not
  by copies. The new `catch-up-answer-is-progress` marks progress on any answer from the server,
  and is caught by the copy.

Left: a piece answer whose offset goes backwards, counted as progress, survives both ports.
Only a follower's offset moving back would show it, and no test makes one.

Mutants: TypeScript gains ten (the seven twins, the timer, other servers' pieces, any answer as
progress). Python gains three (the same last three), and its patience mutants now name the unit
test. All are caught, each by the test named for it.

Results: TypeScript, 276 tests pass, coverage 100% lines and 98.43% branches, and
`test/mutants.ts` holds 77 mutants. Python, 311 tests pass (1 skipped), mypy is clean, coverage
is 99.83%, and `tests/mutants.py` holds 241.

## The node mutants, ported

`tests/mutants.py` held 24 mutants on the Python node under "Measured coverage". Eight had a
TypeScript twin. Of the other 16, two have no TypeScript counterpart: `base36_zero_empty` (the
TypeScript uses the built-in `toString(36)`) and, as first thought, `drain_never_clears`. The
review found that one does exist, in `drainLogChanges()`. All 15 portable mutants are now in
`test/mutants.ts`. Each edit is the same change on the same guard in `src/node.ts` as its twin
makes in `raft_kv/node.py`; the review compared them line by line.

Eight were already caught by TypeScript tests (`--find` over nine test files). Six survived
every one of those files:

- TimeoutNow to a server that is not a voter
- an empty configuration
- a back-off below match + 1
- an unbounded early buffer
- a refusal that resends without backing off
- a catch-up whose round end never moves

Their Python tests are ported into `test/paths.test.ts`, which mirrors `test_node_paths.py`. The
catch-up's end is checked in the given-up test in `catchup.test.ts`.

The review found more Python node tests with no TypeScript twin, and seven more survivors.
Five of those survivors now have tests in both ports:

- **TimeoutNow to a leader:** survived every TypeScript test. Ported
  `test_timeout_now_from_an_old_term_or_to_a_leader_is_ignored`, which also checks that a voter
  in its own term campaigns.
- **A ReadIndexReply from an older term taken:** survived every TypeScript test. Ported
  `test_a_refused_follower_read_is_dropped_and_others_wait`.
- **A second answer to an answered read taken:** survived every TypeScript test, and Python's
  test had no step for it either (not run as a mutant against the old one). Both tests now grant a
  read at index 4, then send a second answer naming 0. The read must not be served. No
  mechanism that sends such a second answer is claimed here; the test pins the guard.
- **The unpipelined back-off ignoring the follower's last index, or starting from `next`:**
  survived every TypeScript test. Ported `test_a_refusal_backs_off_to_the_followers_last_index`.
- **A gap held without pipelining:** this was caught only by a test that exists for another
  reason (the round a follower echoes). Ported `test_a_follower_refuses_a_gap_instead_of_holding_it`
  as its direct test.

The other two:

- **`drain_never_clears`:** it slowed the full TypeScript suite past 9 minutes without failing
  it (the review killed the run). It is now ported with a direct test.
- **A pipelined refusal at exactly matchIndex rewinding needlessly** (`prev <= match` made
  `<`): survived. Left; it costs one resend. (Since caught in both ports: see "The stale
  refusal, at its boundary".)

The review judged two more equivalent, and they are not listed: `drainEarly` run without
pipelining, and `holdEarly`'s `>` made `>=`.

Several of these tests read private state (`nextIndex`, `early`, `followerReads`, the
catch-up's `end`), as their Python twins do. The review named a public observable for some:
the resent `prevLogIndex`; an early buffer filled and then drained, measured by
`lastLogIndex`; and the round a catch-up is in after an answer below the new end. Not done
here: the ports are at parity, not stronger.

Mutants: TypeScript gains 20, and the gap mutant now names its direct test. Python gains 5
(the twins of the review's survivors). All are caught, each by the test named for it.

Results: TypeScript, 286 tests pass, coverage 100% lines and 98.44% branches, and
`test/mutants.ts` holds 97 mutants. Python, 311 tests pass (1 skipped), mypy is clean, coverage
is 99.83%, and `tests/mutants.py` holds 246.

## The stale refusal, at its boundary

With pipelining, a leader ignores a refusal of a send at or below the follower's matchIndex:
a later send has matched past it already. Neither port had a mutant on that check, and
making `<=` into `<` (a refusal exactly at matchIndex rewinds nextIndex and resends) survived
the full suite in both. Each port's test now sends a refusal at exactly matchIndex and checks
that nothing is sent: TypeScript in the pipeline test, Python in the new
`test_a_refusal_at_or_below_match_is_stale`.

The review found two more things, both now fixed:

- **The refusals could not happen.** A pipelining follower holds a request whose prevLogIndex
  is past its log rather than refusing it, so it refuses only an entry it holds, and its
  refusal carries its last index (`src/node.ts`, the hold before the refusal, and
  `replyAppend`). Its matchIndex is therefore at least the prevLogIndex refused. The first
  drafts sent prevLogIndex - 1. That did not weaken them, because below or at the match the
  hint is clamped away, but the tests now send possible values. (This holds once the follower
  has matched the leader. Before that it now refuses a gap too, with a hint below the
  prevLogIndex: see "A new leader's first requests".)
- **"One step back" was not pinned.** Every refusal past the match was at match + 1, where the
  `match + 1` floor gives the same answer whatever the step. Backing off two steps survived
  both suites. Each test now refuses a send two or more past the match and checks the resend
  is one step back from it.

Removing the check altogether was already caught in TypeScript, by the test's earlier
below-match step. In Python only a fixture-replay test caught it, so the new test is the first
aimed at it. The review also reported, as its own reading of the code, that every mutant of
this check costs resends or liveness rather than safety.

Left, as the review found them, and not proved equivalent:

- the `match + 1` floor dropped (its inference: with every server pipelining, a refusal's hint
  never puts the floor in play). (It does since "A new leader's first requests", which tests it.)
- the stale branch returning without serving reads. (Since caught in both ports: see "A refusal
  can complete a read".)

Mutants: TypeScript gains 3, Python 3: the boundary, the check removed, and the two-step
back-off. All are caught.

Results: TypeScript, 286 tests pass, coverage 100% lines and 98.44% branches, and
`test/mutants.ts` holds 100 mutants. Python, 312 tests pass (1 skipped), mypy is clean,
coverage is 99.83%, and `tests/mutants.py` holds 249.

## A refusal can complete a read

A refusal in the leader's term still says the follower accepts it as leader: the reply is
sent only in that term, and it echoes the round of the send it refuses. So a refusal can be
the answer that completes a read's quorum, and the leader records the round before it looks at
success. The review's argument that this is linearizable: a majority answered in the leader's
term after the read arrived, so no later leader can have been elected before the read. Each of
the three refusal paths serves reads afterwards. Removing that serve from each:

| Path | TypeScript, old suite | Python, old suite |
|---|---|---|
| pipelined, stale (prevLogIndex at or below the match) | survived | survived |
| pipelined, backing off would not move nextIndex | caught by one test | survived |
| unpipelined | survived | survived |

Each port now has a test for each path, and a mutant for each.

The review found the first drafts' refusals were not ones a follower could send in the test's
state, and that one path was wrongly thought unreachable:

- **Backing off that moves nothing is reachable.** The draft treated it as possibly
  unreachable, since a pipelined send moves nextIndex past every send in flight, and reused an
  existing test's impossible shape (a refusal at 2 from a leader whose log ends at 1). The review
  traced it with three real nodes in order. A refusal backs nextIndex off and resends a full
  batch, and that batch ends exactly at the read's round send. When that send is refused in
  turn, backing off lands on nextIndex. The test is now that trace, in both ports, with every
  refusal produced by a follower's own code.
- **The unpipelined refusal** came from server 1, which had already accepted the send it
  refused. It now comes from server 2, which has an empty log and does refuse.
- **The stale refusal** needs reordering, and the test injects its end state. Server 1 began
  with a different entry at 1, and the read's round reached it before the earlier send that
  repaired its log. The two answers then crossed on the way back. The match came from an older
  round, so the refusal confirms a round nothing else has. The comment now says so.

The review also found that recording rounds only on success was caught in Python by nothing
before these tests. It is now a mutant in both ports.

Results: TypeScript, 288 tests pass, coverage 100% lines and 98.44% branches, and
`test/mutants.ts` holds 104 mutants. Python, 315 tests pass (1 skipped), mypy is clean,
coverage is 99.83%, and `tests/mutants.py` holds 253.

## Mixed pipelining

`RaftConfig.pipeline` belongs to each server, but the simulator gave every server the same
value, so a cluster mixing the two never ran. Many unit tests inject a refusal whose hint (the
follower's last index) is below the `prevLogIndex` it refuses. A pipelining follower almost
never sends one: it holds a request past its log instead of refusing it (`src/node.ts`, the
hold before the refusal; it does now, to a leader it has not matched: see "A new leader's first
requests"). A server that does not pipeline does send one. So those tests
describe a mixed cluster, or rarely a refusal for an older term (below).

The simulator now takes `pipeline: 'mixed'`, where odd-numbered servers do not pipeline. On the
node as it was, mixed seeds 1-50 of the follower and default profiles left 12 of 100 runs
unsettled, with no safety violation. Seed 1 of the follower profile, at the end:

- Leader 3 did not pipeline. Its nextIndex for servers 0 and 6 was 308, and its matchIndex for
  them was 0.
- Both of those servers pipeline, and their logs ended at 305 and 0. Each held the request at 307
  and never answered.
- The leader rewound a stalled peer only when it pipelined itself, so it resent the same request
  forever. (The review counted 40 sends to each over a further 2 s, with no replies.)

**Fix:** the leader rewinds a peer whose match has not moved over a heartbeat interval,
pipelining or not. A follower that holds a request already counted on this ("if they never
come, the leader sees no progress and sends again"). With it, the same 100 runs all settle. The
review ran, with no unsettled run and no violation:

- every profile, seeds 1-200;
- the default, sparse and follower profiles, seeds 201-600;
- every profile with even-numbered servers not pipelining instead, seeds 1-200.

**What it costs**, from the review's measurements:

- **Clusters that pipeline:** nothing. Their soak output is byte-identical, old and new, for the
  default and follower profiles, seeds 1-50.
- **Clusters with pipelining off:** with nothing outstanding, a peer that has answered has
  nextIndex at match + 1, so the rewind fires only before a peer's first success in a term. Such
  a peer is down or cut off. There the rewind jumps nextIndex to 1, which below a snapshot means
  sending one.
  - Over seeds 1-200, snapshot pieces sent rose 12-19% on four profiles, and 131% on sparse.
  - Snapshots installed rose 0.4-8%.
  - Total messages changed by under 0.5%, and messages per committed write did not change.
  - A follower that has matched is not rewound, and a transfer under way keeps its offset.

**Alternatives the review weighed:**

- **A follower that refuses a request repeating one it holds.** It also settled every mixed run,
  but it changed clusters that pipeline: 2.6% more messages by default.
- **Forbidding mixed clusters.** A leader cannot see its peers' settings without a new message
  field, and changing the setting server by server is mixed by nature.

So the fix is on the leader, and the snapshot cost with pipelining off is recorded here. (The next
section changes the follower too, after which this rewind is a backstop.)

**The seed test** (`test/pipeline.test.ts`) runs mixed seeds 1-10 of the follower profile and
checks three things:

- the odd-numbered servers are the ones not pipelining;
- every run is safe and settles;
- a pipelining leader hears short refusals from servers that do not pipeline.

The first draft counted every short refusal. The review found that with every server
pipelining, seeds 5 and 9 each produce one, from a pipelining server: a refusal for an older
term, with round 0, reaching a leader re-elected in the follower's term. That count also passed
with `'mixed'` made to do nothing. It now counts only refusals from servers whose own config
does not pipeline.

The new mutants:

- the old rewind rule, in both ports: caught by the unit test, and in TypeScript also by the
  seed test;
- `'mixed'` made to do nothing, in TypeScript.

Python has no simulator, so its fix is covered only by the unit test.

Results: TypeScript, 289 tests pass, coverage 100% lines and 98.44% branches, and
`test/mutants.ts` holds 106 mutants. Python, 315 tests pass (1 skipped), mypy is clean,
coverage is 99.83%, and `tests/mutants.py` holds 254.

## A new leader's first requests

**The bug.** With pipelining on (the default), some clusters elected leaders forever. It was there
before this change. It needs no planted bug, only slow links or slow heartbeats:

1. A new leader starts every peer's nextIndex from the end of its own log.
2. A pipelining follower whose log is shorter held that first request and sent no reply.
3. If enough followers were short, the leader heard from too few servers. CheckQuorum deposed it
   after `electionTimeoutMinMs` (150 ms).
4. The leader repairs a silent peer only at its second heartbeat without progress. With slow
   heartbeats that comes after it has been deposed, and with slow links the repair is answered
   too late. The next leader started the same way.

Every server setting was mixed across servers to look for this kind of fault, and only mixed
heartbeat intervals left runs unsettled. The same thing then turned up with one interval
everywhere. Runs that did not settle, of seeds 1-60 in each of the default, follower, transfer and
catchup profiles:

| Setting | Before | Now |
| --- | --- | --- |
| as the profiles are | 0 of 240 | 0 |
| heartbeat 100 ms (profiles: 50) | 74 of 240 | 0 |
| one-way delay 30-60 ms | 59 of 240 | 0 |
| mixed pipelining | 0 of 240 | 0 |

None of these runs broke a safety rule.

**The follower.** It now holds a gap only from a leader it has already answered with a success in
this term (`matchedTerm`). An installed snapshot, or one already covered, counts as well. Until
then it refuses, and the refusal carries its last index, so the leader hears from it and resends
from the right place in one round trip.

**The leader.** On its own, that made catching up costly. Each request in flight was refused, and
each refusal brought a resend of the whole backlog. The review found this. Reproduced with a
follower 100 entries behind, a write every 1 ms and a 20 ms delay: 602 entries were sent before,
5,585 with the follower's change alone, and 442 now, with the same catch-up time. The leader
remembers where its last resend to a peer started (`backedTo`). A refusal of a later send still
counts as an answer and can complete a read's round, but brings no resend. The record is cleared
when the peer's match moves, when a heartbeat rewinds the peer, and at election.

**The alternative** was to leave the follower alone and have the leader rewind at its first
heartbeat. It also cleared the 100 ms setting, but left a run unsettled at 140 ms. The review
measured at least 36 of 300 unsettled with it at 20-50 ms delays and a 100 ms heartbeat.

**What it costs:**

- At the profiles' own timings, messages per committed write changed by under 2%, and entries sent
  per write fell 2-4%.
- With pipelining off everywhere, nothing: the review got identical trace hashes, old and new, in
  all 8 profiles and 5 slow settings.
- The unconditional rewind of "Mixed pipelining" is now a backstop. It is kept, since during a
  rolling upgrade the followers may be older.

**Limits:**

- Slow settings still cost extra elections. The change stops them repeating forever; it does not
  remove them. After the follower's change the review counted final terms over 300 seeds of 3,218,
  against 2,405 with pipelining off, at a 100 ms heartbeat (3,895 against 2,709 at 140 ms).
- Under heavy simulated load one default run of 15 had not settled when its time ran out, before
  and now.

**Seeds and recordings.** Every run with pipelining moved, so the pinned seeds were searched for
again, and the tests' comments give the new counts. Rates stayed low where they were low:
`forgetVoteOnRestart` is found once in 120,000 seeds, and `changeBeforeTermCommit` twice.
`discardLogOnInstall` was rare in every mix tried (0 to 3 of 3,000), so its test now checks one
seed of the `inflight` profile instead of searching the default one. The Python fixtures were
recorded again, and Python replays all 32,613 recordings the TypeScript tests make, exactly.

**The visualizer's examples had gone stale.** They are seeds too, and nothing ran them. The review
found that four of the bug examples caught nothing before this change, and that this change broke
more, with the link in the README. All now show their bug, and `test/viz.test.ts` runs each one
with its bug and without it.

**Reviews.** An independent review of the follower's change found no counterexample, and found the
resend cost, the stale examples and the extra elections above. A second pass over `backedTo`
watched about 18,000 ignored refusals over 7 chaotic mixes of 120 seeds and found no peer left
stuck. It found two gaps in the tests, now closed: a step that could not happen, and nothing
checking that only a match that *moves* clears the record. The fixes for those two, and the
simulator test below, came after it and were not reviewed.

**A coverage line that depended on luck.** Moving the seeds left four lines of the simulator
unrun: a snapshot restored over writes still waiting for an answer. `test/sim-paths.test.ts` now
reaches them directly.

Results: TypeScript, 299 tests pass, coverage 100% lines and 98.45% branches, and
`test/mutants.ts` holds 130 mutants, all caught. Python, 323 tests pass (1 skipped), mypy is
clean, coverage is 99.83%, and `tests/mutants.py` holds 274, all caught.

## Settings that cannot work

The election bug of the last section came from how the timers relate, and the node checked only
one of its settings, `snapshotChunkSize`. Each bad value below was given to the node as it was:

| Setting | What happened |
| --- | --- |
| `maxClockDrift` below 0 | Unsafe. A lease outlasts the promises it counts on: with -0.2 where clocks really drift 20%, 7 of 200 `lease` runs had a lease held while another server led (-0.5: 10). |
| a server repeated in `initialVoters` | Unsafe. It votes once, but what it acknowledges counted once per copy. See below. |
| `maxEntriesPerMessage` 0 | Nothing ever commits: 30 of 30 runs, no writes. |
| `heartbeatIntervalMs` too long | Idle cluster, no faults, 150 ms minimum timeout: at most 0.45 new terms per 10 s up to 151 ms, 2.95 at 160 and 23.5 at 200. With faults and writes, 300 ms left 24 of 30 runs unsettled. |
| `initialVoters` empty | No server ever leads. |
| a first voter outside the cluster | The simulator threw on the first message to it. |

**The change.** `checkConfig` (Python: `check_config`) runs in the node's constructor, and throws
naming the setting, the rule and the value. The Python `Server` calls it before touching its
directory. The rules:

- timeouts positive and finite, the maximum at least the minimum;
- the heartbeat positive and shorter than the minimum timeout, unless the server is the whole
  cluster, when it sends none;
- `maxEntriesPerMessage` and `snapshotChunkSize` positive integers;
- `snapshotThreshold` a number (0 or less: no snapshots);
- `maxClockDrift` from 0 up to, not including, 1;
- `initialVoters` distinct and not empty. They must be in the cluster too, but only on a server
  that has stored nothing and is one of them. Later, or on a server added since, the list may name
  servers already removed.

The Python `Server` also refuses a `max_entries_per_message` so large that its frames hold no
command, which it would otherwise refuse one by one. `RaftConfig` copies `initial_voters` into a
list, so a generator still works now that it is read twice.

**The repeated voter.** It was first taken for a cost only: a larger majority. The review found it
loses committed writes, and its schedule was re-run here on the old node. Servers 0 to 4, first
voters 0, 1, 2, 3, 3:

1. Leader 0 places the change that adds server 4, and is cut off before anyone has it.
2. Servers 1, 2 and 3 elect server 2. It commits a write that only 2 and 3 hold, since 3 counts
   twice.
3. Servers 0, 1 and 4 elect server 0 under the new configuration. It commits other entries at the
   same indexes.

With voters 0, 1, 2, 3 the same schedule does not commit the write. Random runs did not find
this: 600 here, and 2,400 by the review, had no violation.

**What the heartbeat rule does not promise.** It refuses what cannot work, not what works badly.
The review measured 2.4 new terms per 10 s at 149 ms on links of 1-120 ms. Slow links need a longer
election timeout.

**What the first version got wrong**, from the review. It refused:

- a single server with a long heartbeat;
- a cluster restarted without the address of a server it had removed;
- `bench_cluster --election` with a minimum of 50 or less. The benchmark now sets a heartbeat of a
  third of it, and its servers take one.

**Not checked:**

- settings that must agree between servers (`leaseReads`, `electionTimeoutMinMs` with leases, the
  first voters): a server sees only its own (the first two need not agree since the next section);
- on/off settings: the string `'false'` counts as on;
- very long timeouts, which only make elections slow;
- a snapshot stored by an older version that already holds a repeated voter.

The two ports differ where the languages do. TypeScript takes `null` as "use the default" for the
settings that have one in the node. Python refuses subclasses of `int` and `float`.

The fixes for the review's findings came after it and were not reviewed.

Results: TypeScript, 305 tests pass, coverage 100% lines and 98.47% branches, and
`test/mutants.ts` holds 155 mutants, all caught. Python, 331 tests pass (1 skipped), mypy is
clean, coverage is 99.83%, and `tests/mutants.py` holds 301, all caught. No valid configuration
behaves differently, so no seed moved and the recordings stand.

## Leases sized by what each server promised

This began as the gap left by "Settings that cannot work": nothing compared the settings that must
match between servers. It ended in two ways to serve a stale read, one of which needed no mismatch.

**A mismatch.** A lease lasts while a majority will vote for no one else. The leader took that time
from its own `electionTimeoutMinMs` and `maxClockDrift`, as if every server had the same. Server 0
on the defaults, the others with timeouts of 60-90 ms and no clock drift: 3 of 300 `lease` runs
elected a leader inside server 0's lease. With leases off on some servers no run failed, but such a
server does not wait after a restart, as a lease needs.

**The fix.** Each answer to a leader now says how long the server will vote for no one else
(`promise`): its own minimum timeout, less its own clock's drift. A server without leases leaves it
out. The leader counts each promise from when it sent the round, allows for its own clock, and
never counts more than its own timeout. The lease ends when fewer than a majority still hold. With
too few promises there is no lease, and reads take a round as before. With equal settings a lease is
as long as it was (a last-digit rounding aside), and every profile's message and write counts over
60 seeds are unchanged.

**A broken promise, with equal settings.** The review found this, and that it was there before.
While a server hears from a leader it refuses vote requests of a *newer* term (4.2.3). But another
message can bring it that term first:

1. Server 2 cannot reach leader 0 and starts term 2. Its vote request to server 1 is slow.
2. Server 1 answers leader 0's heartbeat, which renews the lease.
3. Server 2's late refusal of a pre-vote arrives at server 1, which moves to term 2.
4. The vote request arrives. It is no longer newer, so server 1 grants it.
5. Server 2 commits a write, and leader 0 serves a read without it.

It takes only loss and delay. The review also reached it with every link in order, so TCP does not
prevent it. With leases on, a server now refuses its vote for as long as it promised, whatever term
it has by then. A transfer's vote request is the exception, since the leader's lease ended first.
Random runs do not find this (the review: none in 20,000 seeds without the fix), so
`test/lease.test.ts` runs the schedule itself.

**A leak, found on the way.** A leader with leases on remembered when it sent every round of its
term: 72,000 after an hour of 50 ms heartbeats. It now drops those older than the timeout, and
keeps 3.

**Limits:**

- **Restarts.** A server restarted with a shorter minimum timeout, or with leases newly off, has
  forgotten what it promised. It must stay down for its old timeout first. (The Python server now
  does that itself: next section.)
- **`maxClockDrift` must be true of each server's own clock.** With it set to 0 on servers whose
  clocks drifted 20%, 1 of 300 runs had a lease overlap (measured before this change). No message
  can reveal that.
- **Upgrades with leases on.** An older Python server closes the connection at an answer with the
  new field. The review ran one old and one new server of three: in one run the old one led six
  terms in 12 s and committed nothing. Safety is not affected. Turn leases off first, or stop every
  server.

**Seeds.** `leaseFromReply` now counts each answer from its arrival. It is caught at seed 37853, the
only one of 60,000. Two other mixes caught none in 15,000. Only the lease and transfer recordings
changed, and Python replays all 32,586 exactly.

**Review.** Besides the broken promise, it found no counterexample in 15,000 seeds with random
timeouts, drift and leases off; a missing test, that a leader no longer a voter does not count its
own promise (6 overlaps in 4,000 of its seeds without that check); and a stale line in
`python/README.md`. Its fix for the vote was its own suggestion and it ran 5,000 seeds with it. The
tests and wording written since were not reviewed.

## A promise kept across a change of settings

"Leases sized by what each server promised" left a limit: a server restarted with a shorter minimum
timeout, or with leases newly off, forgets what it told a leader, and the operator had to keep it
down long enough. Nothing enforced that.

**Measured with real servers.** Three servers with leases and a 1,000 ms minimum timeout. The leader
is cut off and both followers restart at 60-90 ms, with leases off or still on. Traced once, the new
leader took a write within 0.1 s of the restart. The old leader, still inside its lease, then served
the value from before it. Both cases failed in 3 of 3 runs.

**The fix.** With leases on, a Python `Server` writes its minimum timeout to `PROMISE` in its data
directory, synced, before it starts. A start that would wait less than the last run promised sleeps
that long first, neither listening nor voting, and only then records its own. Equal or longer
settings do not wait, since the node already waits its own timeout before voting. A server that has
never had leases on writes nothing. The whole timeout is recorded, not the shorter figure sent to
leaders, because the same clock measures it again.

It is in the server and not the node because the node has no disk of its own. A program that hosts
the TypeScript or Python node directly must still do this itself (`leaseReads`, `src/node.ts`).

**Limits:**

- **The last run was an older version with leases on.** There is no record, or a stale one, so the
  server does not wait. Keep it down for that run's timeout.
- **A damaged `PROMISE` refuses to open**, rather than read as nothing promised. The error says what
  to do.

**Review.** It found no safety fault in the new logic: 3,000 random restart sequences, with crashes
in the wait and in the write, gave no early start, and 1,129 did once it cut the wait by 10%. It
found the older-version limit, and these, since fixed:

- `stop()` during the wait left `start()` pending until the wait ended.
- A `Server` whose first start failed, tried again and cancelled in the wait, kept its directory
  locked. Storage still held the disk thread of the failed start.
- Two tests too tight for a slow machine, and two lines no test covered.

The fixes were not reviewed again.

An error not seen again: in the full run before that commit,
`BackgroundSyncTest.test_a_follower_read_waits_for_the_snapshot_it_was_answered_from` reported one
error, and its traceback was not kept. It has not recurred: 12 runs of the class under 14 busy
loops (load average up to 125), and 3 full runs of the suite under coverage, all passed. Alone, it
takes 0.47 s and its read 0.31 s, against timeouts of 5 and 10 s, so a slow machine alone is an
unlikely cause. It stays unexplained.

## Retry pauses, counted

"Answers that move the client on" left mutants surviving `tests.test_client` that change only when
the client pauses. `Client._send` follows a first redirect at once, waits `retry_pause` before a
second or later redirect in the same call, and waits it before every other retry: after a
connection error, an attempt timed out, or an error answer.

**Measured:** 12 mutants, each failing nothing in `tests.test_client` at the base:

- a pause on the first redirect;
- no pause on later redirects;
- no pause after a connection error;
- no pause after an error answer, or a pause of 0 there;
- redirects counted over the client's life instead of per call;
- the count reset by a move-on;
- a move-on `NotLeader` counted as a redirect;
- no pause after an attempt times out, or after a hang-up (each with the exception clause split);
- the pause doubled on a redirect, or after a connection error.

**The change:** two tests against fake servers, in `tests.test_client.ConnTest`, that count the
pauses rather than time them. `retry_pause` is 0.0123, a value nothing else sleeps for, and
`asyncio.sleep` is patched for the call to record it. Each case checks attempts, redirects and the
list of pauses.

- The first test: one, two and three redirects (pauses `[]`, one, two); a server that cannot be
  reached; each move-on (`ServerStopped`, `OutcomeUnknown`, `NotLeader` naming no leader or the
  server itself); answers retried in place; and an answer at once.
- The second test: two calls on one client with a redirect each (neither waits); a move-on
  between two redirects; a move-on then a redirect; an attempt that times out; a server that hangs
  up mid-request.

**Results:** all 12 mutants caught in 3 of 3 runs each, and 30 of 30 runs of each test under 14
busy loops. 351 tests pass (1 skipped); `client.py` stays at 100% coverage; mypy is clean.

**Review.** The first version had the first test and five mutants. An independent agent confirmed
the five survived the base, were caught, and that the expected values hold by hand from the code.
It planted the mutants of the second test, which survived the first, and found a comment that did
not match its cases. The second test and those mutants come from that review, with the two doubled
pauses added. They were not reviewed again.

## Follower reads asked again

A follower serving a read sent the leader one ReadIndex request and never another. If the request
or its answer was lost, the read waited until the term changed. A server's `read(timeout=None)`
waited that long too, and a read whose caller gave up stayed in the node all the while.

**Measured** in the follower profile, seeds 1-40, after each run settles under a stable leader:
31 runs ended with follower reads still waiting, 150 in all. Nothing would have released them in
that term.

**The change**, in both ports:

- A follower notes its clock, and the request's number, when it asks for a read's index.
- On each AppendEntries or InstallSnapshot from the leader, if some read has waited
  `electionTimeoutMinMs` for its index, the follower sends one new request, at most once per
  `electionTimeoutMinMs`.
- The answer to request n serves, or refuses, every read first asked for in requests up to n. The
  leader takes its index after request n arrives, so after each of those reads began. An id from
  another incarnation (another nonce) serves nothing.
- The clock is read only while a read waits for its index. A replay answers every clock reading
  from the recording, so a reading taken with nothing waiting would change every follower-read
  recording.
- `cancelRead(token)` / `cancel_read` forgets a read whose caller gave up. The simulator's client
  calls it on every read timeout, and `Server._drop_read` calls it. On a leader it drops the
  leader's own pending read. So it changes what a leader does in every profile, with follower reads
  on or off.

**Results:**

- Seeds 1-40 again: 9 runs end with reads waiting, 11 in all. The oldest has waited 210 ms since
  its first request. Every read over 150 ms had been asked for again, within the bound below.
- No violation in 5,000 seeds of the follower profile, or in 500 of each of the seven others with
  follower reads on.
- Overload, 1,600 clients with the load model (`messageMs` 0.1) for 5 s, seeds 1-8, operations
  completed:

  | Seed | Before | After |
  |---|---|---|
  | 1 | 36,204 | 36,576 |
  | 2 | 36,163 | 36,603 |
  | 3 | 35,896 | 36,425 |
  | 4 | 35,986 | 34,721 |
  | 5 | 36,149 | 36,606 |
  | 6 | 34,140 | 34,423 |
  | 7 | 30,949 | 31,147 |
  | 8 | 35,649 | 36,919 |

  0.8% more in all; seed 4 alone is worse, by 3.5%. There were 120 re-asks a run, near the ceiling
  of about 133: four followers, at most one each per 150 ms for 5 s. At 800 clients, seed 1: 38,534 against 38,502.
- `readIdsRestart` is now caught at 81 follower seeds of 1-15,000, against 3 before; the test uses
  the first, 214. After a restart that reuses ids, an answer to the old incarnation's request n now
  serves any new read numbered n or less, not only one with the same id.
- Fixtures written again: every profile but membership, catchup seed 20, and the bugs
  `followerSkipsApplyWait`, `readIdsRestart`, `checkQuorumNeverResets` and `readJoinsSentRound`.
  Catchup seed 20 still pins `CATCH_UP_PATIENCE`: with 9 or 11 it diverges. Python replays all
  32,579 recordings exactly.

**Two versions were wrong first.**

1. **Ask again per read, under the same id.** The first review measured 4,644 operations against
   36,204 at 1,600 clients: a leader that was only slow looked like a lost request. On the way to
   the next version (seed 1):
   - with the cancel added, 12,476;
   - with the leader also ignoring a copy it already held, 11,699, because the cost is the
     messages themselves;
   - with one re-ask under a new id that replaced each read's id, 32,178. That was 12% fewer on
     each of 5 seeds. The answer to the first request, slow but not lost, no longer matched.
2. **Keep the first id and the latest re-ask's.** That fixed the load figures, but the second review
   found the read could starve. If the first request is lost and each answer takes longer than
   `electionTimeoutMinMs`, every answer comes after the next re-ask has replaced the id it
   matches. Driven that way (first request dropped, heartbeats every 50 ms, every later request
   answered after a fixed delay), a read answered after 160, 200 or 400 ms was never served in
   10 s, though all 67 requests were answered. Under the seq rule it is served after 310, 550 and,
   with 2 s answers, 2,150 ms.

**Tests:**

- Ten node tests in TypeScript and eleven in Python, where the leader's cancel is a test of its own.
  They cover:
  - the threshold at 149 and 150 ms;
  - the rate limit, and one request whose answer serves every read waiting;
  - a lost read served by an answer that comes after the next re-ask;
  - no read served by an answer to an earlier request, or by another incarnation's;
  - a refusal dropping every read asked for up to its request, and none after;
  - a read with its index left out;
  - InstallSnapshot as a trigger;
  - a cancelled read on a follower and on a leader;
  - no clock reading with nothing waiting, nor with a read that waits only to apply;
  - the contact timer set before the re-ask is sent, the order a replay checks.
- Two real-server tests in Python: a lost request answered after the re-ask, with
  `timeout=None`, where the old code waits past 10 s; and a read whose caller timed out, forgotten
  by the node.
- 21 mutants in each port, plus one in the server, all caught.

**Limits:**

- A lost read waits up to about twice `electionTimeoutMinMs`, plus a heartbeat interval and a round
  trip, and longer if a re-ask is lost too. The rate limit is the reason: a re-ask for another read
  can delay this one's by up to `electionTimeoutMinMs`.
- The rate limit is not reset when the term changes, so the first re-ask of a new term can wait up
  to `electionTimeoutMinMs` longer. This is harmless.
- A follower removed from the configuration hears from no leader, so it never asks again. It is
  never replicated to either, so its reads cannot be served at all. This was so before this change:
  the first review found it, and it is not fixed here. (Fixed since, in "Refused reads told": the
  leader refuses such a server's requests, and a follower that hears nothing from its leader for an
  election timeout gives up its reads; either way its caller is told.)

**Reviews.** Two independent agents checked this.

- The first checked the first version. It confirmed its measurements, seeds and tests. It found:
  - the collapse under load;
  - three untested behaviours (InstallSnapshot as a trigger, the clock read once per check, two
    reads due at once);
  - the stale claim in "Follower reads";
  - the removed follower.
- The second checked the second version. It confirmed the load figures, the seeds, the lockstep
  of the two ports, and no safety fault in 20,000 follower seeds and 2,000 of each other profile.
  It found:
  - the starvation;
  - eight fixtures stale that this section had not listed;
  - an oldest-waiting figure measured from the latest request rather than the first;
  - two orderings that only Python's fixture replay pinned (now tested in both ports);
  - a comment naming every message from the leader as a trigger.
- The figures for the first version above were measured in this session and not kept, so the
  repository cannot reproduce them.

## Refused reads told

Two gaps left over from "Follower reads asked again".

**A server removed from the configuration could hold a read forever.**
- The leader stops replicating to a removed server as soon as it appends the change. So the server
  usually never receives the change: it still counts itself a voter and keeps its leader, until its
  first election timeout. Its pre-votes then fail, since its peers hear from the leader, so its term
  never moves.
- It went on taking follower reads. The leader answered them with an index the server would never
  reach.
- Reproduced on three real servers: server 3 removed, its voters still (1, 2, 3), and a read with
  `timeout=None` unanswered after 5 s.

**A dropped read the term did not end never reached the caller.**
- `readReady` was the only callback. A drop that changes the term or the role shows in the node's
  view, and the server fails those reads at once. Two kinds of drop did not show:
  - a refusal from the leader;
  - a read left behind when its leader went quiet.
- So the caller waited out its timeout: 250 ms for a simulated client, any length on a server.
- Counted in 200 seeds of the follower profile, before the change: the leader answered 773 requests
  from servers it does not replicate to, and 494 refusals in the reader's own term dropped 553
  reads.

**The change**, in both ports:
- A leader refuses a ReadIndex from a server outside its replica targets: its peers, plus a server
  it is catching up.
- On an election timeout, a follower or candidate gives up its follower reads, whether it then
  starts an election or not. A voter already forgot its leader there (its pre-vote or election does
  so); a server outside its own configuration now forgets it too, where before it kept it for good.
  - In Python, a voter's follower reads used to fail with `ReadAborted` once the role changed; they
    now fail first with `NotLeader`, naming no leader, so the client moves on instead of retrying
    the same server.
- A new `Host` method, `readRefused(token)` / `read_refused(token)`, is called once for each read
  dropped those two ways, after the node has dropped it. It is required. In TypeScript a host
  written against the old interface no longer type-checks; Python's `Protocol` is not checked at
  run time, so (inference) an old Python host would raise `AttributeError` at its first call.
- The simulator's client tries again after the usual retry pause (10-50 ms), rather than at its
  timeout. Recordings write the call as `["refused", token]`, and both replays check it.
- The server fails the read with `NotLeader`, naming the server's leader (none once it has gone
  quiet), and not `ReadAborted`. The client retries `ReadAborted` on the same server, which a
  removed server would refuse forever. On `NotLeader` it goes to the leader named, or to the next
  server.

**Results on real servers:**
- A read on a removed server fails with `NotLeader` naming server 1 in under 1 s (0.0 s measured),
  and server 1 serves it.
- The review found two more ways to hang, and both now end in `NotLeader` with no leader after an
  election timeout, where before they hit `TimeoutError` at 10 s:
  - the read was granted an index, and then the server was removed: 1.93 s;
  - the read's one request was lost: 1.18 s in my run, and 1.04-1.92 s over 5 runs of the second
    review, as 1-2 s election timeouts would give.
- A server whose catch-up ended, after the leader died: the client now gets the value in 0.06 s.
  Before, it gave up after 8 s and 8 attempts at the same server.

**Results in the simulator:**
- No violation in 5,000 seeds of the follower profile, or in 500 of each of the seven others with
  follower reads on (six distinct: membership with follower reads on is the follower profile).
- 300 seeds of each of three profiles with follower reads on:

  | Profile | Reads refused or given up | Gets issued, before / after | Completed, before / after | p50 before / after | p99 before / after |
  |---|---|---|---|---|---|
  | follower | 2,268 | 39,353 / 40,143 | 99.66% / 99.73% | 53 / 52 ms | 1,487 / 1,496 ms |
  | catchup | 2,186 | 39,758 / 41,016 | 99.62% / 99.74% | 53 / 53 ms | 1,438 / 1,432 ms |
  | default | 2,502 | 41,384 / 41,585 | 99.73% / 99.79% | 40 / 41 ms | 1,625 / 1,628 ms |

  Faults dominate these latencies, so thousands of reads freed 200 ms early barely show. Client
  retries rose with the refusals: in the follower profile, 158,082 before and 172,265 after (9%).
- In 200 follower seeds after the change, 590 refusals in the reader's own term drop 650 reads. 207
  requests came from servers the leader does not replicate to, and all were refused.
- Seeds moved:
  - `readIdsRestart` is caught at 130 follower seeds of 1-15,000, and the test uses the first, 56.
  - `leaseAfterAbortedTransfer` is caught at 5 transfer seeds of 2,000 (118, 784, 1167, 1272,
    1440). The test and the visualizer's example use 118. The transfer profile has follower
    reads off; non-voters forgetting their leader moved it.
- Fixtures written again: the follower and lease profiles, and the bugs `followerSkipsApplyWait`,
  `leaseAfterAbortedTransfer`, `multiServerChange`, `readIdsRestart` and `snapshotDropsConfig`.
  The planted-bug recordings are now 30,647 files, and Python replays all of them exactly.

**Tests:**
- Node tests, in each port:
  - a leader refuses a server it does not replicate to, and one outside the cluster, and answers
    one it is catching up, and a voter;
  - a follower tells its host of each refused read once, after dropping it, and of no other: not
    one cancelled, not one asked for after the refused request, not one granted, and not on a
    refusal from an older term;
  - one refusal covering two reads tells of both;
  - an election timeout gives up a read granted an index and one not yet answered, forgets the
    leader, and takes no new read; with no read waiting, it tells nothing;
  - with pre-vote on, the host hears of the reads given up before the pre-vote goes out, the order
    a replay checks;
  - a server outside its own configuration does the same, without starting an election, and
    forgets its leader with no read waiting too.
- One recording test: follower seed 1's refusals are recorded, every incarnation replays, and a
  changed refusal token fails the replay. Before it, nothing in `npm test` ran the recorder's or the
  replayer's `readRefused`.
- One simulator test: in follower seed 1, each refused read's client tries again within 10-50 ms,
  and each refusal is counted once.
- Three server tests:
  - a removed server's read fails at once, naming the leader;
  - a removed server whose request is lost gives the read up within three election timeouts;
  - a refusal for a read whose caller gave up, or that was never made, is skipped.
- Mutants: 16 in TypeScript and 15 in Python, all caught. Six older mutants (four TypeScript, two
  Python) named code this change moved, and were re-anchored. The lists hold 210 and 390, all
  caught.
- Coverage: simulator branches fell from 98.03% to 97.83%. The branch never taken is
  `readRefused`'s guard for a client that already gave up. That seems unreachable, since a client
  giving up cancels its read first. It is kept to match `readReady`'s identical guard, which no run
  takes either.

**Limits:**
- A removed server that has not yet hit an election timeout still takes a read, and it costs the
  client one round trip to the leader to be refused. After the timeout it has no leader, and
  `read()` refuses at once.
- A read that loses its leader waits up to one election timeout before it is given up.
- A host that calls `cancelRead` inside `readRefused`, for another read of the same batch, is still
  told of that one. This is harmless for the server and the simulator.
- Writes on a removed server were never stuck: it is not the leader, so `propose()` refuses them,
  and the server answers `NotLeader` at once. After its first election timeout that answer names no
  leader, where it used to name the real one: the client tries the next server rather than going
  straight to the leader, and the simulator's client picks one at random.
- A follower that misses an election timeout's worth of heartbeats gives up reads it might soon
  have served. The second review measured it over 300 seeds per profile: 3 to 32 reads given up
  with an index, of which at most 15 would have been served by the same leader within the client's
  timeout. None could already be served when given up.

**Review.** An independent agent checked the first version. It found the scheme safe in every
membership case it tried (a change appended but not committed, a catch-up ended, an uncommitted
configuration, a transfer, leases, snapshots, a server re-added). Every number it re-derived
matched. It found:
- the two hangs above, so the first version's claim to have fixed the removed server was too
  broad;
- the client loop on a server whose catch-up had ended (it predates this change);
- two untested behaviours: telling only the first of several refused reads, and the recording of
  the call;
- the function-coverage drop that untested recording caused;
- a table that read "a few hundred" against its own column of thousands, and counted completions
  without the number issued;
- four small inaccuracies in the text and one in a simulator comment.

A second independent agent checked the version with `loseLeader`. It found no bug: giving up a read
is never wrong, a follower's timer never fires within `electionTimeoutMinMs` of the leader's last
message (about 39,000 timeouts per profile), clearing a non-voter's leader breaks nothing that reads
it, and both ports stay in lockstep. It found two untested behaviours (a non-voter with no read
waiting forgetting its leader, and the order of the refusals against the pre-vote in TypeScript),
now tested, plus a doc comment on the wrong method, stale comments in the simulator, and the
wording fixed above.

## A process-test flake on macOS

Dated 2026-12-13. The CI run for `dc7a556` ("Refused reads told"), run 49161914153, failed in one
job, `python (macos-latest, 3.15)`, at the step that tests the installed wheel. The other four
Python jobs and the TypeScript job passed, as did the Mutants run (390 of 390). Rerunning only the
failed job passed.

**What failed:** `tests.test_processes.ProcessTest.test_a_follower_that_lost_power_hears_the_leader_once_it_restarts`
(from "A peer that lost power"), with `('leader', 3) != ('follower', 2)` at its last line.
- The test finds the leader, puts a write through, cuts one follower's power, restarts it, waits
  1 s, and notes the leader's role line. Then it stops the other follower, puts a second write
  through, and asserts the leader's role line is unchanged.
- The line it noted was already `('follower', 2)`. So the leader had stepped down within term 2
  before the other follower was stopped. By the end it led again, in term 3.
- A step-down that keeps the term is what check-quorum does when a leader hears from no majority
  for an election timeout (inference: the log does not show why). With one follower powered off,
  that means the leader heard nothing from the other one for that long.

**Why it is not "Refused reads told":**
- The process tests do not turn follower reads on (`follower_reads` appears nowhere in
  `test_processes.py` or `cluster.py`), so no ReadIndex reaches the leader to be refused, and
  `readRefused` never fires.
- For a voter, `loseLeader` only clears a leader that its pre-vote or election clears anyway, and
  it has no follower reads to give up. That covers every server in this test.
- Run locally on the new code, it passed 6 of 6 runs one at a time and 8 of 8 run in parallel.

**Not explained:** why the leader heard nothing from a live follower for an election timeout on
that runner. A stall of the runner, or the restarted follower's redial, would fit, but neither was
seen.

**Not done:** the test takes a leader and assumes it stays leader for about 2 s of faults, the
pattern "Tests that take a leader and use it" removed from `test_server.py` and `test_client.py`.
That section (`9c74868`, 2026-12-06) did not cover `test_processes.py`, and this test came two days
later (`25d1d52`, 2026-12-08). What it means to check, that the leader can still commit with only
the restarted follower, does not need the same leader throughout, so a fix would assert on the
second write and on who leads after it, not on an unchanged role line. It is left as it is, and
recorded here so a second failure is recognised. (Fixed since another way: it starts again on a new
cluster when leadership moves before the follower is stopped; "Tests that outlast a slow runner".)

**The next run, for `f66913a` (this section alone), failed three ways** (run 49171300622). None of
the code under test had changed since `dc7a556`, whose rerun had passed.
- **A race in a test of "Refused reads told", now fixed.** On GitHub Linux 3.15,
  `test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader` found
  server 3 had heard of its removal (`(1, 2) != (1, 2, 3)`): the change can reach it in a heartbeat
  already on its way. The test now holds back the leader's AppendEntries and InstallSnapshot to
  server 3 before the change, so the case it means to test is certain. 8 parallel runs pass.
- **Another leader that moved, on macOS 3.15:** `BackgroundSyncTest.test_a_slow_disk_that_works_keeps_sending_copies_past_the_limit`
  found its leader a follower in term 2 (`('follower', 2) != ('leader', 1)`). It asserts the leader
  keeps its term through 3 s of 0.6 s syncs with 150-300 ms election timeouts. Three voters and no
  follower reads, so "Refused reads told" changes nothing it does (`_lose_leader` clears a leader
  the pre-vote clears in the same call). 8 parallel local runs pass. Not explained. (Its timings
  are doubled since; "Tests that outlast a slow runner".)
- **The TypeScript job hit its 15-minute limit** in the mutant step and was cancelled. The runner
  was about twice as slow: `npm run coverage` took 538 s against 263 s in the run for `dc7a556`,
  on the same code, and the job took 917 s against 507 s. The last six runs of that job took 507 to
  598 s, so the limit leaves room for a runner about 1.5 times slower, not twice. (Now 25 minutes;
  "Tests that outlast a slow runner".)

## Tests that outlast a slow runner

Dated 2026-12-13. Two of the failures in "A process-test flake on macOS" were tests that need a
leader to keep its term, and lost it for reasons outside the code under test. The third was the
TypeScript job running out of time. This makes all three hold up better; it does not explain the
two leader moves.

**What CI showed, and what it did not.** Both Python failures were on GitHub macOS 3.15, and each
showed only that leadership had moved. The runner was not measurably slow either time: those jobs'
test steps took 216 s and 201 s, against 201 to 214 s in passing runs. So what follows reproduces
the failures under a model of a contended machine; it does not show that this is what happened on
CI. The TypeScript job's runner was slow: `npm run coverage` took 538 s against 263 s.

**The models** (scripts kept outside the repository, not run in CI):
- an event loop blocked for a random 0.5-1.5 times STALL ms, every 50-150 ms, for the in-process
  tests in `test_server.py`, where all three servers share one loop;
- one server process at a time frozen with SIGSTOP for a random 0.5-1.5 times STALL ms, about every
  100 ms, for `test_processes.py`.

**The slow-disk tests** in `BackgroundSyncTest`. Both assert that a leader keeps its term through 3 s
of syncs that each take 0.6 s, under a 1 s `copy_limit`, at 150-300 ms election timeouts:
- `test_a_slow_disk_that_works_keeps_sending_copies_past_the_limit` (the follower's disk; this is
  the one that failed on CI) and its twin `test_a_leader_on_a_slow_disk_that_works_keeps_its_term`
  (the leader's disk), found by the review.
- Under 60 ms stalls the leader stepped down at check-quorum, having heard nothing from server 3
  for a whole 150 ms window, with no copy withheld; server 3 ran pre-votes as well.
- **The fix:** the timeouts, the syncs and the limit are doubled (300-600 ms, 1.2 s, 2 s), and the
  run is 5 s. The ratios the tests depend on are unchanged: each sync is four times the shorter
  timeout, so without early copies (or heartbeats, for the twin) the term is lost, and the limit
  is 1.67 times a sync.
- **Measured** at 60 ms stalls, 12 runs each against `a9e7ead`: the follower's-disk test failed 2
  before and 0 after; the twin failed 6 before and 0 after. At 80 ms the follower's-disk test still
  failed 2 of 8 (the review: 2 of 8, against 6 of 8 on the older tree), so this widens the margin
  rather than removing the failure.
- **Still caught:** `sync_age_never_reset` and `hang_without_age`. The review ran 30 mutants of the
  sync code against both versions of the follower's-disk test, and each caught the same four. With
  early copies turned off it fails; the twin fails alone when any running sync counts as hung.
- **One thing lost:** an early-copy throttle widened from 25 ms to 200-250 ms was caught by the old
  test and not by the new one (the review, 3 of 3 each). Two other tests in the class still catch
  it. No mutant in the list covers the throttle.

**The power-loss process test.** `test_a_follower_that_lost_power_hears_the_leader_once_it_restarts`
notes the leader's role line after the follower restarts, stops the other follower, and asserts the
line is unchanged after a write.
- On CI the line was `('follower', 2)` when noted: leadership had moved before the step under test.
  A move then also made the old test vacuous, since it compared a follower's line with itself; it
  failed only because the old leader came back in term 3.
- **The fix:** it starts again on a new cluster, up to three times, if the leader's line has changed
  before the other follower is stopped. The pattern is the stale-read test's.
- **Why the retry cannot hide the fault it is for** (the restarted follower's boot-number redial):
  until the other follower is stopped, it keeps the leader in office. The restarted follower's
  pre-votes are refused by a follower with leader contact, and a leader refuses a RequestVote of
  a higher term without taking that term (`node.py`, `on_message`). With
  `no_boot_redial` planted it still failed 3 of 3 here and 4 of 4 in the review, each on the first
  cluster with no retry.
- **Measured**, one process frozen at a time: at 150 ms, `a9e7ead` failed 1 of 6 and the new test 0
  of 6, retrying in 5 of them (the review). At 200-300 ms, longer than the cluster's own 150 ms
  timeout, both fail about half the time, the new one by moving leadership on three clusters in a
  row. Stalls that long move leadership during the step under test too, and there a move is what
  the fault itself looks like, so no retry can tell them apart.

**The TypeScript job's limit** is 25 minutes, not 15: about 2.5 times its usual 503-598 s, as the
Python jobs' 20 minutes is of their 352-472 s. At 15 it allowed a runner 1.5 times slower; the one
in run 49171300622 was about 2 times slower. (Fixed since: the Python jobs' limit is 50 minutes; see "Backup and restore".) (Now 40 minutes, since 2026-12-29:
the job has grown to 18, and on `e283081` a slow runner reached 25 with every step passed.)

**Not done** (from the review): seven more places in `test_server.py` set 150-300 ms timeouts, for
tests that by the review's reading assert a leader keeps its term. Under 60 ms stalls, 8 runs each, two failed once
(`test_a_leader_stays_while_its_followers_disks_stall`,
`test_a_follower_whose_disk_hung_keeps_no_leader_in_office`) and one never; the rest were not
measured. None has failed on CI. (Three of them changed since; "The rest of the slow-runner
tests".)

## The rest of the slow-runner tests

Dated 2026-12-14. "Tests that outlast a slow runner" left eleven tests in `BackgroundSyncTest` at
150-300 ms election timeouts. Each was run 8 times under the same model, the event loop blocked for
about 60 ms at a time. Three failed, and now run at doubled timings like the first two. None has
failed on CI; this is a margin against the next slow runner, not a fix for a seen failure.

- **`test_a_leader_keeps_a_server_taking_a_snapshot_on_a_slow_disk_in_touch`** failed 8 of 8
  (server 3 asking for votes, or the leader stepping down). Now 300-600 ms timeouts and a 1.2 s
  wait; the syncs stay 1.3 s. The longest timeout is still under snapshot_resend's 1 s and each
  sync, so a dropped repeat still means a silence the server notices: `repeat_dropped` fails it
  alone, 3 of 3. It now fails only on the vote check; the leader no longer steps down as well.
- **`test_a_new_server_on_a_slow_disk_is_caught_up_not_given_up_on`** failed 4 of 24. Now checks
  300 ms apart, 0.8 s syncs, and the given-up server's deadline 2.8 s (was 1.4 s; ten checks after
  the first make about 3.3 s). Its three mutants each fail it alone (the review).
- **`test_a_follower_whose_disk_hung_keeps_no_leader_in_office`** failed 7 of 72. Now a 2 s
  `copy_limit`, a 1 s wait under it, and the deadlines doubled. Its four mutants each fail it alone.
  - Its rarest failure has the stuck write finished within the wait. Of those seen, both by the
    review, both on the old timings, it had failed with NotLeader. It could also succeed: the
    server's own rule is that a write is decided only when its index applies, and server 2, which
    holds it, can be elected by 2, 3 and 5 and commit it. The review made that happen 3 of 3 by
    cutting the leader off once server 2 had the entry. It cannot succeed through server 1, since
    server 4's early copies carry only what is on its disk.

**Measured** (60 ms stalls; before is `a9e7ead`):

| Test | Here, one at a time | The review, 3 at a time under other load |
|---|---|---|
| in touch | 8/8 -> 0/24 | 11/16 -> 1/32 |
| new server | 4/24 -> 0/24 | 16/32 -> 2/32 |
| hung follower | 7/72 -> 2/96 | 19/96 -> 1/96 |

So the margin is wider, and the failures are not gone. The class takes about 9 s longer than at
`a9e7ead` with both rounds: 53 s against 62-69 s here, 58-60 s against 67-69 s in the review.

**Not done:** of the eight still at 150-300 ms, all passed 8 of 8 here; in the review, under its
heavier load, four failed 7 of 64 between them: `test_a_leader_stays_while_its_followers_disks_stall`
3/8, `test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent` 2/8,
`test_a_leader_whose_disk_hung_gives_way_to_another` 1/8 and
`test_a_leader_idle_past_the_limit_after_a_sync_keeps_its_term` 1/8. Left at their timings: none has
failed on CI, and doubling all of them would cost more time on every run than they have cost so far.
(Since 2026-12-26 `test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent` has the 1 to 2 s of the others: on `4b6dace` it failed on CI, Ubuntu, as
server 1 lost its office while the test still set up. With the event loop held for 0.16 to 0.3 s again and again meanwhile, 6 of 72 runs failed before and 0 of 72 now. Its eight mutants are caught, 3 of 3 each.)
(Since 2026-12-27 `test_a_leader_idle_past_the_limit_after_a_sync_keeps_its_term` has them too: on `a51b14d` it failed on CI, Ubuntu, on 3.15. With 0.02 to 0.25 s added to each sync, 24 of 36 runs failed
before and 0 of 36 now. It is idle for 2.5 s in place of 1 s, still longer than an election waits, and counts only what is withheld in that time. Its mutant is caught, 5 of 5.)

**Review** (an independent agent, its own runs): confirmed the mutants and ratio arguments. Found
that the stuck write could succeed, where a draft said it could not; that the untouched tests are
not clean under load, where a draft said all passed; that two comments gave one cause for failures
that were mixed; and two write timeouts in the hung-follower test not doubled. All fixed.

## A record checked before it is folded

Dated 2026-12-14. `storage._fold` promised that a record that does not meet the stored log
"raises ValueError and changes nothing". For a record not of the shape the node gives, neither held.
"One encoding per snapshot" recorded one case; there were many more.

- **Before**, on the log path (`persist()` of a record without a snapshot):
  - raised after applying the term and vote, or after cutting the log, so the state in memory no
    longer matched the file until the next checkpoint wrote it out: a float `from` with a term
    and vote, entries that were `None` or missing, a term and vote without `votedFor`;
  - taken and written, to be read back on reopening: a `from` of `True` (as 1); entries given as a
    dict or a string, whose keys or characters became entries; an entry that was not a dict, or
    whose term was a float, a bool or missing; a term that was a bool or a float, or a vote that
    was a string or a bool (the review found all but the first three);
  - on the snapshot path, which folds into a copy, nothing changed when it raised, but a snapshot
    with entries of `"xy"` or an entry without a term was taken and written into the checkpoint;
  - when opening, a checkpoint's state was read whole and never checked: a log of `"xy"` opened as
    two characters, and the next `persist()` failed.
- **The fix:** `_check_record` runs first in `_fold`, so on `persist()` and on every record read
  back. It raises ValueError, naming the field, for anything but a term and vote of
  `{currentTerm: int, votedFor: int or null}`, a snapshot with an integer `lastIncludedIndex`, and a
  log of `{from: int, entries: [{term: int, ...}]}`. A bool is not taken for an int. `_check_state`
  checks a checkpoint's state the same way when opening; a null state is still a checkpoint with
  nothing stored. The node's records always pass (the review traced `node._persist`; terms and
  indexes are integers, `from` passes through `int()`, and the wire's own checks require integers).
- **Cost:** the check is 0.3 µs for a one-entry record, against 5.4 µs for the whole `persist()`,
  and 42 µs against 560 µs for 1,000 entries: 5 to 8% of `persist()`'s own time, which the disk's
  work then dwarfs (the review's figures; mine, against the encoding alone, agree).
- **Tests** (`StorageTest`):
  - 26 records not of the node's shape, on both paths: each raises ValueError, is not counted or
    written, and leaves the state a later checkpoint writes out unchanged. Against the old code, 15
    were taken and 4 raised after changing the state; 7 raised without changing anything, though
    not with ValueError. The review's cases (a bad entry before a good one, a bool snapshot index,
    a snapshot with bad entries or a bad vote) are among the 15;
  - valid records at the edges (term 0, vote 0 and null, an empty log record, extra keys in an
    entry, configuration entries, a snapshot with a term, vote and log) are taken and read back;
  - a stored record or a checkpoint state not of that shape is refused on opening; a good state,
    one without a snapshot, and a null state open.
- **Mutants:** 16 (`tests/mutants.py`, this section), all caught: the check skipped, or run after
  the term and vote are applied; a bool taken as an int; each part unchecked (term and vote, the
  vote's presence, the snapshot, the log's shape, `from`, the entries' type, the entries, an
  entry's term); only the last entry checked; and on opening, the state unchecked, a null state
  refused, its log or snapshot unchecked. The review's two survivors of the first version (the
  snapshot index checked with `isinstance`; the check skipped for snapshot records, then caught
  only by the exception's type) now fail the test on its assertions.
- **Limits:**
  - Refusal when opening is a ValueError, as for a record that does not meet the log or is not
    JSON; a damaged directory is a StorageError. Both stop a server from starting.
  - A log payload that is not an object (a list, a number) still fails on opening with a
    TypeError or AttributeError, before the check. (Fixed since: a ValueError naming the file,
    "Every stored payload checked".)
  - `raft_kv.types.apply_record`, the copying fold, has the same gaps, but cannot change its input,
    and nothing applies it to stored or received data; only tests call it. (Fixed since: it runs
    the same check, "Every stored payload checked".)

**Review** (an independent agent, its own copies, cases and mutants): confirmed the bug and that no
valid record is refused. It found the bug larger than first stated (eight more shapes taken, and
the snapshot path); checkpoint states unchecked on opening; two mutants that survived and one caught
only by the exception's type; a message that named `from` for bad entries; and this section cited
before it existed. All fixed.

## Every stored payload checked

Dated 2026-12-14. "A record checked before it is folded" left two gaps in its limits, and the review
of this change found five more of the same kind. Each is a payload of the wrong shape that ended in
an exception that was not ValueError or StorageError, or opened when it should not have.

- **Before:**
  - opening a log holding a payload that was not an object (a list, a number, a string, null, a
    bool) raised TypeError or AttributeError; a string containing `synced` was indexed as a sync
    mark, a TypeError;
  - a sync mark of `{synced: 1.5}` or `{synced: true}` was taken as a count, and a record holding a
    `synced` key beside a log was dropped as a mark; `{synced: "x"}` was a TypeError. `_marks_from`,
    which reads marks past a damaged frame, already took only `{synced: int}`;
  - a checkpoint document that was not an object raised AttributeError, and one without `state` a
    KeyError; one whose `node` was `true` or `1.0` opened as node 1 (the review found this);
  - a checkpoint state without a `snapshot` key passed the earlier check and raised KeyError after
    the log's tail was truncated and older files removed (the review);
  - `persist()` of a record that was not an object raised TypeError or AttributeError, and took a
    record holding a `synced` key, which was written and then read back as a damaged mark: the
    directory would not open (the review);
  - `apply_record` took 14 of 37 malformed records (the earlier section's 26, this one's two
    `synced` records, and nine that are not objects) and raised TypeError, AttributeError or
    KeyError for the rest (the review counted 12 of 35 before the two were added);
  - Python's `json` reads NaN and Infinity, which `_dumps` never writes: a log entry holding one
    opened, and the next checkpoint could not be written; a PROMISE of NaN read as a number that
    waited out nothing, where a damaged PROMISE must stop the server (the review). Nesting too deep
    to read was a RecursionError (the review), and a PROMISE that was not JSON a JSONDecodeError
    rather than the StorageError that says what to do.
- **The fix:**
  - The record check moved from `storage.py` to `raft_kv/types.py`. It now refuses a record that is
    not an object or holds a `synced` key, and `apply_record` runs it first. `persist()` checks for an
    object before anything else.
  - When opening, each log payload must be an object, and a sync mark exactly `{synced: int}`, as
    `_marks_from` reads one. A checkpoint must be an object holding `state`, its `node` an int (not a
    bool), and its state must hold `snapshot`, null for none.
  - Every stored payload is read by `_loads`, which refuses NaN and Infinity and turns a
    RecursionError into a ValueError. A PROMISE that fails it is damaged, a StorageError, as before.
    A first version also checked the promise with `math.isfinite`; no mutant could reach it after
    `_loads`, so it was removed.
  - A sync mark claiming more bytes than the file holds was refused, rightly, but the message said
    `None at byte …` for want of a damaged frame to name. It now says `the end of the file`.
- **What the node writes is unchanged:** `node._persist` writes only `termVote`, `snapshot` and
  `log`; `sync()` writes `{synced: int}`; checkpoints are `{node, state}`; and nothing writes a
  `synced` key in a record (the review traced each). The full suite passes, the power-cut test
  included.
- **Cost:** `persist()` gains one type check. Opening gains one per payload and a key comparison
  per mark; `parse_constant` runs only for a constant, which nothing valid holds. Not measured: it is
  small beside decoding the JSON. `apply_record` now walks the entries it is given; only tests call
  it.
- **Tests:**
  - `StorageTest`: nine payloads that are not objects, given to `persist()` and found in a log;
    five sync marks not of their shape, and zero and real marks read back; eleven checkpoints not of
    their shape, a good one, and nodes 2, null, `true` and `1.0` refused; NaN, Infinity and
    -Infinity in a log entry and a checkpoint, and deep nesting in both, refused, while 1e308, -0.0
    and the string "NaN" are taken; the PROMISE cases NaN, Infinity, -Infinity and `{`; and two
    `synced` records added to the earlier section's malformed set and one state missing its
    snapshot. (Fixed since: the deep-nesting case assumed 100,000 levels fail in `json`, true on
    3.11 only, and it failed CI on 3.15, "Nesting that depends on the version".)
  - `ApplyRecordTest`: all of those malformed records raise ValueError and leave the state alone,
    and records at the edges (empty, term 0, vote 0, extra keys, snapshot index 0) fold.
  Against the old code every negative case fails or errors and the positive ones pass, apart from
  the mark test, whose too-large mark now has a message to match.
- **Mutants:** 18 (`tests/mutants.py`, this section), all caught: each check dropped or loosened
  (the record's type, its `synced` key, `apply_record`'s call, `persist()`'s type check, the log
  payload's type, a mark's keys, its int, a bool taken, a checkpoint's type, its `state`, its
  node's type, its state's `snapshot`, NaN and Infinity taken, deep nesting uncaught, a PROMISE
  not JSON uncaught, the end-of-file message), and two that refuse what is valid (every mark, every
  checkpoint). Ten of the earlier section's mutants now point at `types.py`, and two older ones
  were re-anchored to the changed lines.
- **Limits:** a payload that is not UTF-8 or not JSON is still a ValueError from `json` that does
  not name the file. (Fixed since: every refusal on opening names the file, and in a log
  the frame's byte, "What opening reads, and where it fails".) Refusal when opening is still a ValueError for a payload's shape and a
  StorageError for damage or the wrong node; both stop a server from starting.

**Review** (an independent agent, its own copies, probes and mutants): confirmed the bug, that
every new negative test fails on the old code, and that what the node writes passes. It found
`persist()` taking a `synced` record that then would not open; a checkpoint state without
`snapshot`; a checkpoint node of `true`; NaN in a log entry and in PROMISE; deep nesting; an
overstated count in a test comment ("most" for 12 of 35, now 14 of 37); a message naming a `node` field that is
not required; and this section cited before it existed. All fixed. Two of its own mutants survived
and are equivalent in effect (`doc.get("state", 0) is not 0`, and taking the last mark rather than
the largest, which agree on what `sync()` writes, since marks only grow).

## Nesting that depends on the version

Dated 2026-12-14. CI for fa498fe ("Every stored payload checked") failed on Python 3.15, Ubuntu
and macOS, in the one test that fed 100,000 levels of nesting to the opening path. Mutants, the
TypeScript job and both 3.11 jobs passed.

- **Why:** the test assumed `json` fails at that depth. That holds on 3.11, which stops near 1,000
  levels. The review measured, at top level on this Mac's main thread: 3.11.14 reads and writes
  993 levels and repr() shows 995; 3.15.2 reads 130,740, writes 104,592 and repr() shows 74,710.
  So on 3.15 the payload got past `json` and was refused as "not an object", which is right. Then:
  - on Ubuntu, the message did not match the test's "nested too deeply";
  - on macOS, building the message failed. `_short` called repr(), which overflowed the stack
    ("Stack overflow (used 16352 kB) while getting the repr of an object"). That is a bug in the
    change, not only in the test: on 3.15 a deeply nested payload's refusal was a RecursionError.
- **The same fault elsewhere,** found by building such payloads without `json`:
  - storage, from fa498fe and before: on 3.11 `persist()` encodes the record before checking it,
    and encoding a deeply nested one raised RecursionError rather than ValueError;
  - the wire (the review; there before fa498fe): a peer message whose `type` is nested 100,000
    deep passes `json` on 3.15, and `check_message`'s repr() of it raised RecursionError, which
    the transport's accept loop does not catch;
  - the client protocol (the review; there before): a request whose `id` is not an integer was
    answered with that id echoed. Nested deep enough, 3.15 reads it but cannot write the answer
    (about 120,000 levels, reproduced by calling `_encode_response`), so the client got no answer
    and the request's task died on a RecursionError.
- **The fix:**
  - `_short` (in `raft_kv/types.py`) uses `reprlib`, which stops at a depth: six levels, six items
    a level (at most 6**6 pieces built), strings and other objects cut to 60 characters, keys in
    their order rather than sorted (reprlib sorts them; `repr_dict` is overridden). It is set by
    attributes because `Repr`'s keywords are not in 3.11. A short payload reads as repr() gives
    it, with three changes: a string longer than 60 characters is cut in the middle rather than
    the end; a container of more than six items shows six and `...`; and anything deeper than six
    levels shows `...`.
  - `_dumps` turns a RecursionError into a ValueError, as `_loads` does.
  - `check_message` shows an unknown type with `_short`.
  - A request id that is not an integer is echoed only if it is within `MAX_DEPTH`; otherwise the
    BadRequest carries a null id.
- **Tests:** each fails on fa498fe under 3.11 and under 3.15, and passes now under both.
  - A 100,000-level list, built without `json`, given to `persist()`, is refused with a bounded
    message. `_short` shows short payloads whole and in order, and cuts long and deep ones.
  - `json.dumps` raising RecursionError on both `persist()` paths gives ValueError and changes
    nothing; `json.loads` raising it on opening gives ValueError. Mocked, so the same on every
    version.
  - `check_message` with a deep `type` raises ValueError with a short message.
  - `_client_request` with a deep id answers BadRequest with a null id that encodes; shallow ids
    that are not integers (a list, a string, a float) are still echoed.
  - The opening test now uses 1,000,000 levels and accepts either refusal. On this Mac it fails
    inside `json` on both versions, so it no longer reaches `_short`; the test before covers that.
    Whether any platform reads 1,000,000 levels is not known.
- **Mutants:** 7 new, all caught: `dumps_recursion_uncaught`, `short_unbounded_depth`,
  `short_dict_sorted`, `short_dict_whole_level`, `wire_type_unbounded`, `deep_request_id_echoed`,
  `request_id_never_echoed`. `deep_nesting_uncaught` now runs against the mocked test. The mutants
  job runs on 3.11 only.
- **Limits:** how deep a stored payload can go is the running Python's. A record nested deeper
  than about 1,000 levels is written by 3.15 and cannot be read back by 3.11 (the review wrote
  2,000 levels on 3.15 and 3.11 refused it on opening). Nothing the node writes comes near that:
  a command and a query are refused past `MAX_DEPTH`, 64 levels (`wire.py`, checked in
  `server.py`), and log entries on the wire past 68. (Fixed since: storage refuses past 512
  levels both ways, on every version; and that cap missed a command proposed in process nested
  through tuples, which counted as scalars. "A depth every version reads".)

**Review** (an independent agent, its own copies, measurements and probes, on 3.11 and 3.15):
confirmed the cause, that the new tests fail on fa498fe and pass now, and that the mock reaches
storage's own code. It found that "short payloads read as before", in this section's first draft,
was false (reprlib sorted keys and cut at four items and four levels); the wire and client-protocol
faults above; that the 1,000,000-level test no longer reaches `_short`; and that the limit to cite
was `MAX_DEPTH`. All fixed. It also noted that the snapshot case of the mocked test fails at the
encoding of the record's other parts, so the checkpoint's own encoding is not reached under a mock;
its unmocked run showed that one gives ValueError too.

## What opening reads, and where it fails

Dated 2026-12-14. The open item from "Every stored payload checked": a payload that was not JSON
gave `json`'s own message ("Expecting value: line 1 column 1 (char 0)"), naming no file. Measuring
that turned up two worse things: opening read payloads the writer never writes, and took two
values that it then could not write back.

- **What opening took that the writer does not write** (reproduced on fa7afad, 3.11 and 3.15):
  - `json.loads` given bytes guesses their encoding. A log record or checkpoint in UTF-16 or
    UTF-32 with a byte-order mark, or UTF-8 with one, opened; so did UTF-8 bytes for a lone
    surrogate (`\xed\xa0\x80`, decoded with `surrogatepass`). The writer writes UTF-8 only.
  - A string holding an escaped lone surrogate (`"\ud800"`) and a number beyond a float's range
    (`1e400`, read as infinity) are JSON. Either opened, and then every checkpoint raised
    (`UnicodeEncodeError`, or "Out of range float values are not JSON compliant") for as long as
    the state held it: the node could not compact its log again. A snapshot that drops the entry
    clears it; the review showed that, so "every checkpoint after it", in the first draft, was too
    strong.
- **The fix**, all in `raft_kv/storage.py`:
  - `_loads` decodes strict UTF-8 first ("a payload that is not UTF-8: invalid start byte at
    byte 6"). A byte-order mark is then refused by `json` ("Unexpected UTF-8 BOM").
  - Floats are parsed through a check that refuses infinity ("'1e400' is out of range"). Numbers
    at a float's edges still open (`1e308`, `5e-324`, and `1e-400`, which reads as 0.0), as does
    an int of 4,300 digits; `json` itself refuses a longer one.
  - Where the text holds a `\ud` or `\uD` escape, the value must encode as the writer would
    ("a payload that cannot be written back: ... surrogates not allowed"). The writer escapes
    nothing above `\u001f`: checked over every code point, as strings and as keys, on 3.11 and
    3.15 (27 escapes). So the check costs nothing on what the writer wrote, and a backslash
    written before "ud" only makes it run.
  - Every refusal on opening names the file by its path, and in a log the byte where the
    refused frame starts: `<dir>/log-<gen>, the frame at byte 55: <why>`, or `<dir>/checkpoint-<gen>:
    <why>`. That covers a payload not read, a record not of the node's shape or not meeting the
    log, a sync mark not of its shape, a checkpoint state, the "known synced" damage and "not one
    valid frame". The cause is kept as `__cause__`. The types stay as "A record checked before
    it is folded" recorded: ValueError for what a payload holds, StorageError for damage.
  - The wrong-node error names the checkpoint and shows the node with `_short`. It was the
    node's whole repr: about 40,000 characters at 20,000 levels (with the directory's path), and on 3.15 at 100,000 levels a
    RecursionError (the review).
  - PROMISE and the sync marks read past a damaged log's end go through `_loads` too: a PROMISE
    in UTF-16 is damaged, and a mark in UTF-16 is not read.
- **Cost of opening**, median of five opens on this Mac, 3.11, the same 50,000-record log, before
  and after: 0.189 s and 0.184 s for 7.3 MB of strings; 0.302 s and 0.310 s for 10.6 MB holding
  ten floats a record. The first draft encoded every value again to check it, 0.178 s to 0.28 s;
  the review proposed checking only what can fail, and that is what is here.
- **Tests:** four new, each failing on fa7afad.
  - Not UTF-8: six encodings, for a log and a checkpoint, each refused with its reason; five
    byte sequences that are not UTF-8 (an invalid byte, an overlong `/`, a surrogate, a cut
    character, a cut end) with the byte named; PROMISE in UTF-16 is damaged; two-, three- and
    four-byte UTF-8 opens.
  - Not written back: eight surrogate escapes (high, low, unpaired, reversed, upper case) and
    five numbers out of range, in a log and a checkpoint, and a surrogate in a key; the edges of
    a float, a 4,300-digit int, and escapes the writer could write back (a pair, `\u00e9`,
    `\n`, `\"`, `\\`, `\/`, and a backslash before "ud") open, and the snapshot checkpoint
    the bug broke is written and reopens.
  - Names the file and the frame: four refusals (not JSON, not meeting the log, a bad term, not
    an object) between good frames give the exact byte, and at the front give byte 0; two
    checkpoint refusals name the checkpoint; both keep the cause.
  - A sync mark in UTF-16 past a damaged frame is not read and the log opens, cut; the same mark
    in UTF-8 still refuses.
  - Changed: seven assertions in existing tests now match the named messages from their start,
    and one regex no longer expects a prefix. The wrong-node test also checks a deep and a long
    node are shown short.
- **Mutants:** 22 new, all caught (UTF-8 decoded with `surrogatepass`, the guessed encoding,
  the BOM taken, the byte's end for its start; the float check dropped or off; the surrogate
  check skipped, or only for one case of `D`, or its error uncaught; each of the six places
  that names a file, the cause dropped, the frame byte not advanced or without its header; the
  node shown whole; marks past the end read with `json`). Three earlier ones were re-anchored to
  the changed lines.
- **Limits:**
  - That the surrogate check costs nothing on the writer's data rests on `json`, with
    `ensure_ascii=False`, escaping nothing above `\u001f`: behaviour, not a documented promise.
    (Corrected since: an earlier wording said the check itself rested on it. It does not. Strict
    UTF-8 leaves an escape the only way to a surrogate, so a change would make the check run
    more often and miss nothing. A test now pins the behaviour on every version CI runs; "The
    premise of the surrogate check, pinned".)
  - How deep a stored payload can go is still the running Python's ("Nesting that depends on
    the version"). On 3.15 opening reads deeper objects than the writer can write back: 85,000
    levels opened and the next checkpoint failed (found since, "The premise of the surrogate
    check, pinned"). (Fixed since: 512 levels, writing and opening, "A depth every version
    reads".)
  - Opening still takes payloads the writer would have written differently (whitespace, key
    order, duplicate keys, escapes it does not use). They write back, so they are not refused.

**Review** (an independent agent, its own copies, fuzzing through the real writer on 3.11 and
3.15): no data the writer produces is refused on opening (1,900 runs on each version: every code
point but surrogates, random floats, -0.0, the float edges, ints to 4,300 digits, nesting, sync
marks, PROMISE, snapshots); byte offsets right among records of mixed size; 4,000 mutated
shapes, each a ValueError naming the file or a StorageError. It confirmed the four tests fail on
fa7afad, the 37 mutants of the first draft and its cost. It found `1e400`, untested, with a
surviving mutant; the cost of encoding everything again, and the narrower check; that the full
check also took recursion margin on 3.11 (gone with it); the wrong-node message; this section
cited before it existed; and a test comment naming a sync-mark case it did not test. All fixed.
Its surviving mutant that skips the write-back check for marks past the end is equivalent: the
mark's shape check refuses anything it would catch.

## The premise of the surrogate check, pinned

Dated 2026-12-14. "What opening reads, and where it fails" listed as a limit that its surrogate
check "rests on the writer escaping nothing above `\u001f`". That overstated it. Opening decodes
strict UTF-8, which refuses surrogates, so a `\uD...` escape is the only way one reaches a
string, and the check runs wherever the text holds `\ud` or `\uD`. What rests on the writer is
only the cost: it never writes such an escape, so the check runs on its data only where a string
holds a backslash before "ud" or "uD" (written `\\ud`), and then passes it.

- **The correction:** the limit now says that, with a note.
- **The test:** `test_the_writer_escapes_nothing_the_surrogate_check_looks_for` encodes every code
  point but the surrogates, as one string and as keys, and checks the writer's escapes are exactly
  the 27 below `\u0020` that JSON requires and has no short form for, that neither `\ud` nor
  `\uD` appears, and that the string reads back. About 0.45 s on 3.11, 0.25-0.28 s on 3.15. It is what
  the earlier section measured by hand, now run by CI on both versions.
- **Mutant:** `writer_escapes_non_ascii` (`ensure_ascii=True` in `_dumps`), caught.

**Review** (an independent agent, on 3.11 and 3.15): found no JSON that reaches a lone surrogate
without the check running (upper- and mixed-case escapes, escaped backslashes, raw and CESU-8
surrogate bytes, keys). The test caught every realistic change to the writer it simulated
(escaping U+2028/2029, DEL, the BOM or astral pairs; upper-case hex) and passed `\/` for `/`,
which adds no `\u` escape. It found that "the check never runs on its data", in this section's
first draft, was false for a backslash before "ud", and the test's comment the same; both fixed.
It also found an older gap of another kind, reproduced here on 3.15.2: an object nested 85,000
or 120,000 levels opens, and the next checkpoint fails ("a payload nested too deeply to write");
60,000 opens and checkpoints. 3.11 refuses to read it (from about 990 levels). Not fixed here:
`_loads`' docstring promises to refuse what cannot be written back, and does not for depth on
3.15. (Fixed since, "A depth every version reads".)

## A depth every version reads

Dated 2026-12-14. Two open items, one cause: how deep a stored payload could nest was the running
Python's. 3.11 stops near 990 levels. 3.15 read deeper than it wrote: an object of 85,000 levels in
a log record opened, and every checkpoint after it failed ("a payload nested too deeply to write";
60,000 read and wrote). And 3.15 wrote depths 3.11 cannot read (3,000, by the first review). Both
reproduced on `ffc3a2b`.

- **The bound:** `storage.MAX_STORED_DEPTH`, 512. `_dumps` and `_loads` refuse a payload nested
  deeper ("a payload nested deeper than 512 levels"), on every version, so what one writes the other
  reads, and what opens can be written back. 512 is under where 3.11 stops from where a server
  opens its storage: 3.11 reads and writes about 992 levels less the stack's depth, and across
  `test_server` the deepest call was 30 frames (the first review), so there are about 450 to spare.
  It is far over what the node writes: a command is capped at 64 levels and an entry from the wire
  at 68, which a log record or checkpoint holds 4 deeper.
- **The walk:** skipped when the text has no more than 512 opening brackets, since a level takes one.
  Otherwise storage walks the value a level at a time, keeping only containers. Every structural
  bracket is a literal, so the count is never under the depth (the first review checked escapes,
  non-ASCII and bytes against text). Storage's walk keeps every reference: the value has just been
  written or read as text by `json`, which writes a shared reference out in full, so it visits no
  more containers than the text has brackets.
- **What `json` writes as an array or object counts as one.** `wire.within_depth` counted only exact
  dicts and lists, so a tuple was a scalar to it. Found by the first review:
  - a command proposed in process nested through tuples passed the cap of 64, and with this bound
    the leader stopped when storage refused its log record. On the old code it was accepted, and a
    follower refused the entry on the wire;
  - storage wrote 600 levels of tuples, or of a list or dict subclass, and refused to open them.
  - Both walks now count dict, list and tuple and their subclasses, and read a dict subclass's
    children through `items()`, as `json` does, unless it is empty (`json` writes `{}` without
    asking). The second review found the `items()` case: a subclass that overrides it passed the cap.
- **`within_depth` is rewritten** to go a level at a time, keeping each object once a level (by id),
  so shared or cyclic input costs what a tree does. The first rewrite kept every reference, and two
  references to one list took 0.55 s at limit 22, doubling each level (the first review). On
  `json`-decoded input, which is all the wire gives it, it answers as before: the second review found
  0 differences over 3,000 random trees at limits 0-90, and it is 0.52-0.75 times the time on large
  frames.
- **Results and snapshots** (`raft_kv/session.py`). The session table keeps an application's result
  7 levels down in the stored checkpoint (checkpoint, state, snapshot, data, sessions, row, record),
  and its `snapshot()` 4 (under "app"). Both reviews checked those counts against the code.
  - A result deeper than `RESULT_DEPTH`, 505, is BadResult: applied, its result lost. Before, it was
    taken, and every replica stopped at its next snapshot (the first review: 506 levels; on 3.11 the
    old limit was about 960, past which a server stopped writing its checkpoint, and from about
    970 results were BadResult; measured by the third review, "The limits, where users read them").
  - The depth is checked before `json`, whose own limit depends on the version: 3.11 recorded "not
    JSON: maximum recursion depth exceeded" for 2,000 levels and 3.15 "nests deeper than 505", and
    the table every replica holds differed (the second review).
  - `SNAPSHOT_DEPTH`, 508, is the `StateMachine` contract, stated in its docstring and not
    enforced: a deeper snapshot stops the server at every replica, as one holding a lone surrogate
    does. (Fixed since: no snapshot is taken, and the server goes on; see "A threat model".)
- **Cost** (best of 7, this Mac, before and after). Writing and reading each take about 30 ms more
  per 3 MB when the data is mostly small objects and lists; strings cost the count alone:

| Payload | 3.11 write | 3.11 read | 3.15 write | 3.15 read |
|---|---|---|---|---|
| 100k keys, values `{a: [1, 2, {b: x}]}`, 3.1 MB | 46.5 -> 78.6 ms | 38.2 -> 70.5 | 27.7 -> 59.9 | 32.9 -> 65.8 |
| 100k keys, string values, 3.2 MB | 10.1 -> 11.5 | 16.7 -> 17.8 | 4.8 -> 6.5 | 13.7 -> 15.2 |
| 20k sessions, 0.6 MB | 6.0 -> 12.2 | 5.4 -> 11.4 | 3.8 -> 9.7 | 4.8 -> 10.6 |

  A snapshot is written once the log has grown to four times the last checkpoint
  (`snapshot_expansion`), and read once a restart. A draft said opening was within noise; that held
  for the string-heavy log it measured, not for these (the second review). A regex scan of the
  text was slower than the walk (90 ms on the first payload), and so was calling a function per
  container in the walk (storage's walk a quarter slower, `within_depth` half).
- **Upgrading** (the second review):
  - a directory holding anything deeper than 512 does not open, and the only way back is the old
    code: a result of 506 to about 960 levels recorded on 3.11, a state machine's snapshot of 509 or more,
    or anything 3.15 wrote deeper;
  - with replicas on old and new code at once, an entry whose result nests past 505 is recorded
    as the result on the old and as BadResult on the new, so their tables differ;
  - a new follower stops on an InstallSnapshot deeper than 512 from an old leader.
  None of these can happen with the KV state machine shipped here, whose snapshots nest about 70
  deep (the first review).
- **Tests**, each failing on `ffc3a2b` (given the new constants):
  - the bound, writing and opening: 512 levels of lists, objects and both taken and 513 refused;
    tuples, a list subclass, an OrderedDict and a dict subclass overriding `items()` counted as
    `json` writes them; wide payloads with many brackets, and brackets in strings, taken; through
    `persist()`, snapshot data of 509 taken and 510 refused, a command of 508 and 509 likewise;
    a log record and a checkpoint one level over refused on opening, naming the file;
  - `within_depth` against the old stack walk on what `json` makes of each value: 400 random
    values with tuples, list subclasses and OrderedDicts, at limits -1 to 65; chains to 100,000;
    shared and cyclic input fast (a walk that keeps every reference fails it within about a
    second, before it could use much memory);
  - a result of 505 levels taken and 506 and 2,000 BadResult, for lists, tuples and objects; with
    the limit patched to 506, the snapshot made cannot be stored, so 505 is exact;
  - in process, commands of 64 levels through tuples, a list subclass and an OrderedDict taken,
    and 65 and 600 refused, with every server still running.
  - Changed: the wrong-node test's deep node is 500 levels, from 900, under the bound.
- **Mutants:** 26 in this section, all caught (the bound skipped either way, the count skipping the
  walk or counting one bracket, one level more, each walk ending true or counting dict keys or
  ignoring tuples, subclasses or `items()`, keeping every reference, asking an empty subclass
  (since "An empty subclass, asked", that is the code, and not asking it is the mutant);
  the result check skipped, one over, after `json`, or its constant moved).

**Reviews** (two independent agents, their own copies and probes, on 3.11 and 3.15). The first
confirmed the cause, the soundness of the count, the margin on 3.11 and the snapshot arithmetic. It
found the wrong-node test broken by the bound; tuple-nested commands and tuple-nested storage; deep
results stopping every replica; the exponential first rewrite; the missing upgrade notes; and this
section cited before it existed. The second confirmed each fixed and found the `items()` subclass,
the version-dependent result error, the cost of opening misstated, and the upgrade notes still
missing. All fixed.

## The limits, where users read them

Dated 2026-12-14. After "A depth every version reads", the package's README still said `BadResult`
meant only "not JSON-ready", said nothing of the depths a result and a snapshot may reach, nor of
the data that no longer opens; and neither it nor `Server.propose`'s docstring said that `propose`
raises `BadResult`, which it has since `9191a58`, or `ValueError` for a malformed command
(`_command_text`): for depth since then, for a lone surrogate since `40cc102`.

- **The README** (`python/README.md`): `BadResult` names its three causes; the in-process list adds
  what `apply()` raised, `BadResult` and `ValueError`; "Things to know" gives the stored bound (512),
  the result's (505) and the snapshot's (508), what a deeper snapshot does, and the upgrade notes.
- **`Server.propose`'s docstring** names `BadResult` and the `ValueError`s.
- **The README and docstrings** also give the causes the review found missing: NaN or an infinity
  is `BadRequest` remotely and `ValueError` in process, and a command that is not JSON (a set) is
  `TypeError` in process. `Client.call`'s docstring names all three causes of `BadResult`.
- **A test through a running cluster** (`test_a_result_too_deep_to_store_is_bad_result_and_snapshots_go_on`):
  a 505-level result comes back whole to a client whose session makes no other call, so the table
  keeps it; 506 in another session and 2,000 in process are `BadResult`, and so is a result that
  is not JSON in process; then every server takes a snapshot, its table still holding the
  505-level result (checked), and keeps running. The session-level test stored the checkpoint by
  hand, as it believed the server and node shape it; this goes through `Server._snapshot`, the
  node's snapshot record and `persist()`. In-process proposals retry on `NotLeader`, so it passes
  with `RAFT_TEST_MOVE_LEADER=1`. 0 failures in 20 runs on each Python, half with the hook on. It
  fails on `ffc3a2b` (`BadResult not raised`).
- **Mutant** `stored_bound_one_short_of_a_result` (storage refuses 512, so the 505-level result
  cannot be stored): caught by this test alone, by its servers stopping.

**Review** (one independent agent, its own copies and probes, on 3.11 and 3.15). It confirmed the
limits through a running cluster (505 and 508 stored by every server, 509 stopping each that
reached its snapshot), that `propose` raises what `apply()` raised rather than `CommandFailed`, and
that the test fails on `ffc3a2b`. It found:
- the test's first version snapshotted nothing deep: the table keeps a session's latest outcome
  only, and the same session's 506 call and 40 adds replaced the 505-level result, so every
  checkpoint was 7 levels deep. The mutant above passed it;
- it failed whenever leadership moved (10 of 10 with `RAFT_TEST_MOVE_LEADER=1`, `NotLeader`);
- NaN, infinities and `TypeError` missing from the docstring, and the surrogate from it and from
  `Client.call`'s;
- "about 980" too high. On `ffc3a2b` and 3.11, results of up to 960 levels reached every
  checkpoint, at 965 two of three servers stopped writing theirs, and from 970 results were
  `BadResult` (rerun here with its probe: 950 and 960 stored by all three, 965 stopped two);
- the README's mixed-version note missing the deep snapshot from an old leader;
- "which it always has" wrong for the surrogate check, which came later.
All fixed. Not fixed, and older (fixed since: "Two tests that held on to a leader"):
`test_deep_or_oversized_commands_are_refused_and_stop_nothing`
and `test_a_lone_surrogate_is_refused_and_stops_nothing` also fail with `RAFT_TEST_MOVE_LEADER=1`
(checked): each assumes the leader it found once still leads, the first calling `propose` on it
(`NotLeader`), the second sending it a raw frame that expects an answer.

## Two tests that held on to a leader

Dated 2026-12-14. `test_deep_or_oversized_commands_are_refused_and_stop_nothing` and
`test_a_lone_surrogate_is_refused_and_stops_nothing` found the leader once and kept using it, so
they failed whenever leadership moved: with `RAFT_TEST_MOVE_LEADER=1`, 3 of 3 runs each (the first
`NotLeader` from `propose`, the second a `NotLeader` or `ReadAborted` reply to a query).

- **`ClientTest.propose`**, shared with `test_a_result_too_deep_to_store_is_bad_result_and_snapshots_go_on`:
  `Server.propose` on whichever server leads, retried on `NotLeader`, which applies nothing.
- **The deep test** sends its raw frames and its `_client_request` checks to the leader found
  just before them, and its accepted 64-level proposals through `propose`. Refused proposals stay
  on the first server found: `propose` refuses a malformed command before any leader check, on any
  server.
- **The surrogate test** sends its five raw requests to the leader found, and all five again
  while a query is answered `NotLeader` or `ReadAborted`; after 10 tries it fails saying so.
  Commands 1-3 are refused by every server and queries change nothing, so sending again is safe.
- **Measured:** 0 failures in 42 runs of the three tests across no hook and the hook at 1, 2, and
  1 with 0, 5, 20 and 100 ms, on each Python.

**Review** (one independent agent, its own copies, both Pythons). It confirmed the old tests
failing under the hook, 0 failures in 2,700 runs of the new ones across 18 hook settings, that the
retries fire, that requests 1-3 are refused by any server and a resend cannot apply anything, that
`ValueError` comes before the leader check, and that mutants removing the surrogate refusal for
commands or client ids, stripping the surrogate from query answers, or moving the 64-level cap
either way are each caught with and without the hook. It found that with the hook at 1 the deep
test's raw frames reached only a follower, since the leader it held had already handed over, so a
mutant skipping the depth check on the leader alone passed; now caught with the hook at 1 and
without it. Also: a confusing failure when the surrogate test's tries ran out, now explicit; and
this record's predecessor left saying these tests were unfixed. One dependency it noted stands: the
deep test relies on `propose` refusing a malformed command before checking leadership, which the
comment at that line states.

## A server that lost its directory

Dated 2026-12-14; phase 1 of `PRODUCTION_PLAN.md`. A server restarted under its id with an empty
data directory voted again in a term it had voted in, and its peers took the vote: reproduced on
`cc2a130` with three servers, where server 1 voted for 2 in term 1, was restarted with its
directory deleted, and granted 3 a vote in term 1, with no peer refusing anything. The README
warned against it; nothing stopped it.

- **The server cannot tell, so its peers do.** An empty directory looks the same as a first start.
  (Fixed since, in "A directory is made, not found": the server now refuses an empty directory
  unless an operator initialized it, and this check is the second layer.)
  But a vote, like every message, travels only on the sender's own connection, after its hello
  (`transport.py`), so a server that counted a peer's vote has heard that peer's hello first.
- **`IDENTITY`**: 16 random bytes in hex, drawn the first time a directory is opened, older
  directories included, and made durable before `open()` returns, so before any hello carries it.
  (Since "A directory is made, not found": drawn by `init`, after the first checkpoint; only a
  directory from before `IDENTITY` gets one on opening.)
  Read after the state, so an error in the state is reported as that.
- **The hello carries it** (`"dir"`), and **`PEERS`** keeps the first id each peer sent, written
  durably (sync, rename, directory sync) before any message from that connection is taken. The
  write runs off the event loop; a lock makes one write per peer
  however many connections race. A peer that sends another id is refused on every connection,
  counted in `transport.rejected` and `Server.refused_peers`, and logged once per new id at ERROR,
  naming both ids and the remedy (remove the id, add the machine under a new one). The record is
  never overwritten: `remember_peer` keeps an id on record and returns it. PEERS writes run on a
  thread of the server's own, and `stop()` waits for any in flight, so a record taken before the
  stop is on the disk before the directory is unlocked; a write whose connection was cancelled
  still finishes, and a second connection is held to the id it recorded. A `StorageError` from
  the write (storage closed meanwhile) refuses the connection.
- **Older servers** send no `"dir"` and are taken unchecked, so a mixed cluster still runs; so is
  a peer on record that sends none, as after going back to older code. A `"dir"` that is not a
  string refuses the connection. A string that is not 32 hex digits, from a peer not yet on
  record, fails the check (a `ValueError`) and is not recorded; from one on record it is refused
  as a changed id. A check that fails (the disk; since "A full disk", said once at ERROR) refuses that connection only; the next is checked
  afresh. `PEERS` keys are ASCII digits with no leading zero.
- **What it does not cover, which matters most:** the server that must refuse the second vote is
  the candidate collecting it, not the one that counted the first. A peer that never heard the
  old id takes the new one as its first record and counts the vote. The review reproduced it
  (`probe_late_peer.py`, rerun here on this change): servers 1 and 2 up and 3 down; 2 leads term
  1 with 1's vote and commits `a=1`; 2 and 1 stop, 1's directory is deleted, 1 and then 3 start;
  3 becomes leader of term 1 with 1's vote, reads `a` as missing and commits `a=2`. Two leaders in
  one term and a committed write lost, the same as on `cc2a130`. With 3 having heard 1's old id
  before going down, 3 refuses 1 and does not lead. So this protects only once every pair of
  servers has been connected since each directory was made. Closing the gap needs the server
  itself to refuse an empty directory unless the operator says it is new: no peer that is up may
  know the old id. (Done since, in "A directory is made, not found". Still open: a directory
  initialized again under an id that ran before.)
- **Also not covered:** an older copy of the same directory (a restored backup) keeps its id (caught since by
  a peer that heard it hold more: "An older copy of a directory"). Two
  machines given one id: each peer records whichever reached it first, so peers can disagree.
  `PEERS` damaged refuses to open; deleting it forgets every peer's id. There is no way to let a
  refused id back in short of that.
- **Found while building, fixed:** `IDENTITY` holding JSON `null` read as no file at all, and a new
  id was drawn (the first test run caught it); absent and damaged are now told apart.
- **Found in passing, not fixed:** `Storage.persist` takes a record with unknown keys, such as
  `{"term": 3, "votedFor": 2}`, writes it, and folds it as nothing.
- **Tests**:
  - storage: an id drawn once and kept, a new one for a deleted directory and for a directory from
    before `IDENTITY` (whose state opens intact); `IDENTITY`'s own sync, rename and directory sync,
    on a directory with state, and a crash at its rename leaving no id; `IDENTITY` damaged in 18
    ways, or another node's, refused naming the file; `PEERS` kept durably, never replaced,
    unchanged by a failed write, damaged in 17 ways refused;
  - transport: the hello with and without `"dir"`; `check_peer` awaited before any message (none
    taken while it is held), a reason refusing every redial, a failing check refusing that
    connection only; a non-string `"dir"` refused;
  - server: every server records every peer; restarted with its directory, a follower is taken
    back and makes a majority; with its directory deleted, it is refused by every peer, nothing
    from it is taken, it is logged once, the record stands, and it cannot make a majority, while
    the cluster goes on once another server returns; `_check_peer` writing once under five racing
    connections, taking the first of two racing ids and refusing the other, holding a connection
    to the id a cancelled one recorded, taking an older server or one on record that sends no id,
    refusing a bad id, recovering from a failed write, refusing when storage is closed, and
    keeping a record written during `stop()` on the disk.
- **Mutants:** 28 in this section, all caught (`IDENTITY` not written, written in place without
  syncs, drawn every time, `null` taken as absent, its hex not checked, another node's taken, read
  before the state; `PEERS` damage ignored, not written, a bad id taken, kept before the write, a
  record replaced, a key with a leading zero; the hello without `"dir"`; the check skipped, not
  awaited, its refusal ignored; a non-string `"dir"` taken; the check or the id not wired into the
  server; an older server recorded; one on record with no id checked; a changed id taken; the
  refusal logged every time; a write per connection; a racing connection taking its own id; `stop()`
  not waiting for a write; a closed storage not refused).

**Review** (one independent agent, its own copies and probes, both Pythons). It confirmed that
votes and every message are taken only on the sender's connection after its hello, that the check
is awaited before anything is read, that writes are serialized and memory changes only after the
durable write, the counts in this section, the 21 mutants then present, and that the new tests
fail on `cc2a130`. It found: the safety argument wrong (above), with the double vote and lost
write reproduced; `IDENTITY`'s durability not pinned (a mutant writing it in place survived,
since the steps watched were the first checkpoint's); a race between two ids, a recorded peer
sending no id, and storage closed during a write all untested; `stop()` not waiting for a write;
`PEERS` keys read with `str.isdigit()`, which took `"007"` and a non-ASCII digit; the thread
note in `Storage`'s docstring out of date; and the "not 32 hex digits" sentence true only for a
peer not yet on record. All fixed except the safety gap, which this change cannot close. One
left: the check comes before the boot handling, so a refused peer cannot make this server redial
it, but no test pins that order (a mutant swapping them survived).

## A directory is made, not found

Dated 2026-12-14; phase 1 of `PRODUCTION_PLAN.md`, closing the gap "A server that lost its
directory" left. There, a server whose directory was deleted started on an empty one and voted
again in a term it had voted in; peers refused it only if they had heard its old id, and the
review reproduced two leaders in term 1 and a committed `a=1` lost when one had not. Rerun on this
change (`late2.py`, the same scenario): server 1 refuses to start, "is not initialized … If it ran
before and lost this directory, do not: remove 1 from the cluster". Only if it is initialized
again anyway does the old result return: 3 leads term 1 with 1's vote and commits `a=2`.

- **An empty directory cannot be told from a lost one, so the operator says which.** `python -m
  raft_kv init DIR ID` (`Storage.init`, `init_directory`) makes a data directory for a server that
  has never run: its first checkpoint, then `IDENTITY`, each durable before the next, and the
  directories it creates synced into their parents. Run once when the server is provisioned,
  like a database's `initdb`, never on every start.
- **What `open()` refuses** (`Storage._refusal`). A directory holds data when it has a checkpoint:
  every open and `init` makes one before anything else, so a log alone is not data.
  - A missing directory (no longer created by `open`), and a path that is a file.
  - Neither `IDENTITY` nor a checkpoint: "not initialized", naming the `init` command for a server
    that never ran and the remedy for one that did.
  - `IDENTITY` without a checkpoint: its data is gone. Since `init` writes `IDENTITY` after the
    checkpoint, no crash leaves this.
  - `PEERS` without `IDENTITY`: it ran with an id and lost it, and its peers would take a fresh one
    for a new directory.
  - Data with neither `IDENTITY` nor `PEERS` is a directory from before `IDENTITY`, and opens as
    it did, drawing an id.
- **What `init` refuses, changing nothing:** a directory with `IDENTITY` ("initialized already"),
  and one holding anything but what an interrupted `init` leaves (`_leftover`: the lock, `.tmp`
  files, an empty log made before its checkpoint landed), naming up to three of the files. Two
  inits at once: one takes the lock, and the other is refused.
- **The command line** exits 0 and prints the directory id; 1 with the reason on a refusal or an
  `OSError`; 2 on bad arguments (a negative id included, since ids go on the wire as natural
  numbers). `--sync-mode` is passed on, `full` by default.
- **Harnesses:** `tests/dirs.py`'s `ready()` initializes where an operator would, before a first
  start, and passes over a directory that is initialized already. `tests/kv_server.py` does the same,
  after the sync journal starts, so a power cut keeps what `init` synced, and before any planted
  sync bug. Tests that delete a directory and start again so model an operator initializing it
  again, which only peers catch.
- **A planted bug now caught earlier:** in the process test that cuts power to every server with
  syncs planted away, a cut after a checkpoint used to leave a server that started empty, and the
  test caught the lost writes. Now it leaves `IDENTITY` and no checkpoint, and the server refuses
  to start, naming the loss. The test takes either, requiring one (first seen failing on both
  Pythons in the full run, then 3 of 3 passing).
- **Not covered:**
  - a directory initialized again under an id that ran before, seen by a peer that never heard
    the old id (the reproduced result above);
  - an older copy of the same directory (a restored backup keeps its id; caught since by a peer that heard
    it hold more, "An older copy of a directory");
  - a copy of an initialized directory that never ran, such as an image built after `init`:
    every copy is the same server, and nothing local can tell.
- **Tests:**
  - storage: refused, making nothing but the lock and releasing it, for:
    - a missing directory, an empty one, and a file;
    - only a lock, `PROMISE`, a leftover, or a log;
    - near-miss names: a short or long number, a non-ASCII digit, a trailing newline;
    - `IDENTITY` alone or with `PEERS`, a log or `PROMISE`; `PEERS` alone;
    - a real directory with its checkpoints deleted, and one with `PEERS` and its `IDENTITY`
      deleted.
  - storage, continued:
    - an older directory opens with its state;
    - `init` makes the checkpoint, then `IDENTITY`, and creates parents;
    - `init` refuses a directory in use, an initialized one, one with data, someone else's files
      (deleting no `.tmp` among them), a full log, an empty checkpoint, or a subdirectory;
    - `init` clears leftovers, syncs new parents top down, and makes `checkpoint-0` durable
      before `IDENTITY`;
    - a crash at every sync, rename and directory sync of `init` leaves a directory that either
      opens or takes `init` again.
  - command line: success and its output, node 0; twice, under another id, into a full directory;
    an `OSError` reported; nine bad argument lists refused before anything is made; the sync mode
    passed on; and `python -m raft_kv` run as a process;
  - server: the lost-directory test now first checks that the server refuses to start on the
    empty directory and makes nothing, then re-initializes it to show the peer check.
- **Found while building, fixed:** a crash while `init` made its checkpoint left an empty log, and
  `init` refused that directory forever. Found by a test of the crash before the checkpoint
  landed, not by reasoning; the crash-at-every-step test was added for that reason.
- **Mutants:** 34 in this section, all caught:
  - the refusal skipped; a missing directory made; any data file taken as data;
  - `IDENTITY` without data, `PEERS` alone, or data and `PEERS` without `IDENTITY` taken;
  - old data refused; names matched before a newline or with other digits; a file called
    uninitialized; the "do not" dropped from the message;
  - `init` run twice, into a full directory, counting its lock or `.tmp` files or an empty log,
    taking a full log or any name, naming every file, sweeping before refusing;
  - `init` without a checkpoint, without `IDENTITY`, or with `IDENTITY` first, written in place, keeping the lock,
    without or bottom-up parent syncs, not making the directory;
  - the command line taking a negative id, refusing node 0, raising `OSError`, exiting 0 on
    failure, dropping the sync mode or the exit code.

  `identity_written_in_place` and `identity_not_written` in the previous section were re-anchored, since `init` writes
  `IDENTITY` the same way.

**Review** (one independent agent, its own copy and probes, both Pythons). It confirmed:
- every missing, empty and data-less state it tried is refused, and the refusal makes nothing;
- no crash at any step of `init` or of the first open locks out an initialized server;
- one success in each of 50 rounds of four concurrent inits;
- `ready()` hides no failure (with it re-raising, only the intended case fails);
- the 20 mutants then present all caught, and 7 of its own 9;
- the suites green on both Pythons, `storage.py` 100% covered.

It found, all fixed:
- this section did not exist yet, while the previous one still said the gap was open;
- a directory that kept `IDENTITY` and lost its data opened as a new server under its old id,
  which no peer can catch;
- `init` deleted every `.tmp` in a directory it then refused, such as a mistyped path into
  someone's documents;
- a directory that had `PEERS` and lost `IDENTITY` was given a fresh id;
- `init` did not sync the parent directories it created;
- an empty log alone opened as a new server, and its test asserted nothing when it opened;
- the name pattern matched before a trailing newline;
- the README overstated what `init` refuses;
- a test comment described what the server now refuses.

The fixes moved the checkpoint into `init` and replaced the "IDENTITY or any data file" rule
with the rules above.

## Initial voters, compared

Dated 2026-12-15; phase 1 of `PRODUCTION_PLAN.md` ("Compare `initial_voters` in the peer hello").
`RaftConfig.initial_voters` decides who may vote until the first snapshot or membership change,
and nothing compared it between servers. Reproduced on the parent commit (`voters5.py`): servers
1-3 list `[1,2,3]`, servers 4 and 5 list all five, and the network is cut `{1,2} | {3,4,5}`.
`{1,2}` is a majority of the first list and `{3,4,5}` of the second, so each side elected a leader
and committed, in 10 of 10 runs. With no cut at all, a server listing only itself beside four
listing all five, or two listing `[1,2]` beside three listing all five, had two servers commit in
5 of 8 runs (the review counted 8 of 16).

- **The hello carries the list** (`"voters"`, sorted; `transport.voters`), set before the transport
  starts, so no hello goes out without it. `check_peer` now receives the whole hello. A `voters`
  that is not a list of natural numbers is refused like any bad hello; a hello without one, from an
  older server, is taken.
- **Compared only while it matters** (`RaftNode.on_initial_voters`): a server with no snapshot and
  no configuration entry. After either, it never reads `initial_voters` again
  (`_refresh_config`), so a difference is harmless and is not compared.
- **Only lists that can win apart stop anything** (`disjoint_majorities`): if a majority of one
  list and a majority of the other can be found with no server in common, both could lead in the
  same term. Taking the smallest majorities, each first from its own list's servers the other lacks,
  they are disjoint exactly when what remains for them fits in the servers both have; checked
  against trying every pair of majorities for all 3,969 pairs of lists drawn from six servers.
  Lists that always overlap, such as `[1,2,3]` and `[1,2,3,4]` (the overlap Raft's one-at-a-time
  membership changes rest on), are taken with a warning, once per peer and list.
- **A server that sees lists that can win apart stops** (`VotersMismatch` in `Server.failure`,
  logged once at ERROR with both lists and the remedy, no traceback) and refuses the peer, taking
  nothing from it and recording nothing of it. Stopping, not just refusing, matters: a refusal is a
  permanent partition, so two groups that can each win alone and refuse each other become two
  clusters on the same addresses every time.
- **Why stopping replaced refusing.** The first version refused any differing peer and kept
  running. The review showed it made things worse in three ways, each reproduced:
  - the two groups above split in every run instead of some (8 of 8 here, 16 of 16 in the review,
    against 5 of 8 before);
  - with `initial_voters` left out (every address), replacing a machine under a new id means adding
    an address, which changed the list: a restarted survivor was refused and the cluster stopped
    committing (`replace.py`), where before it committed;
  - lists that differ by one server, safe under Raft, were refused.

  Choosing to stop was the operator's call (2026-12-15), over logging only, refusing only on the
  first configuration, or dropping the check: it gives up a misconfigured cluster's availability
  for not having two leaders.
- **Measured on this change:**
  - the cut above: 0 of 10 runs with two leaders at once;
  - eight configurations with no cut, twice each (`groups.py`): at most one server committed in
    every run; the five-server one above commits nothing, since every server sees the other list
    and stops;
  - replacing a machine with `initial_voters` left out (`replace.py`): commits, as before the check,
    with a snapshot taken and without one;
  - a cluster whose ids include 0 elects and commits.
- **Not covered:**
  - writes committed before the servers meet: server 1 listing `[1]` started alone and committed;
    when 2-5 (listing all five) started, 1 stopped and they ran without its write (`late.py`);
  - two sides that have both taken a snapshot by the time they meet;
  - servers from before this change, whose hello carries no list.
- **The hello limit** rose from 1,024 bytes to `HELLO_MAX`, 64 KiB, since a list of long ids does
  not fit 1,024. Older servers still take 1,024 and drop a longer hello, logging it only at debug
  level: measured, 1,024 bytes fits ids 1 to 258 or 53 sixteen-digit ids with a 32-hex directory id
  and the largest boot number.
- **Tests:**
  - transport: eight bad `voters` forms refused, and good voters followed by a bad message; the
    hello carries `dir` and `voters` only when set, ids from 0; a hello past 1,024 bytes taken and
    one past `HELLO_MAX` refused;
  - server, five processes in one loop: the configuration above, started 3-5 first, then 1-2, then
    cut. One leader a term, at most one commit, 4 and 5 never lead, every stopped server stopped
    for this and said so without a traceback (20 of 20 passing; with the comparison off, 4 of 4
    failing with two commits);
  - server: lists differing by one run, warned once per server and peer;
  - `disjoint_majorities` against brute force over every pair of lists from six servers;
  - `_check_hello` directly: same lists in any order and none taken and the directory still
    checked; overlapping lists warned once; nothing compared past the first configuration; a
    disjoint list refused with the exact message, nothing recorded, the server stopped once;
  - `on_initial_voters` true until a snapshot alone, and until a configuration entry alone.

  The cluster test builds its own `Cluster`, so `RAFT_TEST_MOVE_LEADER` does not reach it.
- **Found while building, fixed:** two of these tests build a second cluster, and the harness
  stopped only the last one, leaving the first's listening sockets open (5 more `ResourceWarning`s
  in the suite). `make()` now keeps every cluster it builds and teardown stops them all; the
  suite's warnings are back to the parent commit's count.
- **Mutants:** 32 in this section, all caught: the list not sent, its form unchecked or loosened
  (not a list, booleans, negatives, 0 refused); the old or no hello limit; `check_peer` given only
  the directory; the list not set, taken from the addresses, unsorted, compared unsorted, or not
  compared; compared past the first configuration, or never; a snapshot or a configuration entry
  ignored; any difference stopping, or none; the majority off by one, the other's servers not taken
  first, no room to spare, an empty list overlapping; the server not stopped, stopped twice, the
  peer taken or recorded; the warning every time or nothing recorded; a traceback; the directory
  not checked after. `check_peer_not_awaited`, `check_peer_not_wired` and `hello_without_dir` in
  earlier sections were re-anchored.

**Review** (one independent agent, its own copy and probes, both Pythons), of the first version.
It confirmed the refusal is complete between two new servers (the listener never writes, and
`check_peer` is awaited before any message), that malformed and deeply nested 64 KiB hellos crash
nothing on either Python, the 1,024-byte figures, the suites and 100% coverage of the two files.

It found, all fixed:
- a renamed test still named by an older mutant, which made the full mutant run exit 2;
- refusing broke replacing a machine under the default list, and refused safe differences;
- the uncovered case was stated as "a server listing only itself", where it is any two groups that
  can each win, and refusing made that split certain;
- a planted `v > 0` for `v >= 0` survived: no test sent id 0;
- `mismatched_voters` is never cleared (now documented; a stopped server needs none);
- the cluster test ignores `RAFT_TEST_MOVE_LEADER` (now said above);
- an older server drops a long hello at debug level only (now in the README).

The first two findings changed the design, from refusing to stopping on lists that can win apart.

## A format version

Dated 2026-12-15; phase 1 of `PRODUCTION_PLAN.md` ("A format version in every log and checkpoint
file; refuse a newer one with a clear error; a migration path from the current format"). The
on-disk format has changed three times with nothing in a directory to say which it was in, so a
server could only misread a directory from another version, never refuse it.

- **The number lives in the checkpoint** (`"format"` in the checkpoint frame's object;
  `storage.FORMAT`, now 2; 3 since "Sessions, quotas and rights by name", and 4 since "Backup and restore"), not in every file as the plan put it. Log-N is only ever read with
  checkpoint-N, and `PROMISE`, `IDENTITY` and `PEERS` only beside the newest checkpoint, so one
  number per generation says what all of them are. A header frame in each log would have added a
  new torn-write case to the one place crashes are hardest (a log holding only a header would no
  longer be "empty", which opening and `init` both rely on) for no information the checkpoint
  lacks. Every future format must keep the number where this one reads it: in the newest
  checkpoint, named `checkpoint-` and 20 digits, one frame of a JSON object.
- **Format 1 is no number:** what d7285c7 and every commit since wrote. Format 2 differs only in
  carrying the number, so the migration is nothing: a format-1 directory opens as it is, and its
  next checkpoint (the next snapshot) is written in format 2. Opening does not rewrite the
  checkpoint; it still does what it did before to a format-1 directory (truncates a torn log tail,
  deletes older generations, draws an `IDENTITY` for one from before `IDENTITY`).
  Directories from before d7285c7's own format changes are not covered by this (the README's
  notes on phase 6, session clocks and the 512-level bound still hold).
- **A newer format is refused first, changing nothing** (`Storage._check_format`). Before the
  lock is taken (which would create `LOCK` in a directory without one) and before anything else
  is read or judged: the checks for a lost directory (`_refusal`, whose verdicts tell an operator
  to retire the server), `PROMISE`, the checkpoint's node and state, the `.tmp` files and empty
  later logs opening deletes. What is safe to delete, and what a missing file means, is the newer
  format's to say. The check only reads, and a checkpoint is replaced atomically, so it needs no
  lock; the full read under the lock checks the format again. A checkpoint it cannot read as an
  object is left to the locked path, which reports it as before. The message names the file, its
  format, the formats this server opens, and that nothing in the directory was changed. A format
  that is not a whole number from 1 (`0`, `-1`, `"2"`, `2.0`, `true`, `null`, a list, an object) is
  refused as damage, also first.
- **Precedence moved with it.** A checkpoint is now read before an empty later log, `.tmp` files
  or `PROMISE` are looked at, so a directory with two faults reports another one first: a damaged
  checkpoint before a non-empty later log, another node's checkpoint before a damaged `PROMISE`,
  and a malformed format before a missing state. Each still reports a real fault; `.tmp` files are
  no longer deleted beside a damaged checkpoint.
- **What it cannot do:** servers from before this change do not read the number. Measured: the
  previous commit's code opens a format-2 directory, which is correct today, since format 2 is
  format 1 plus the number, but it would open a later format the same way. Only servers from this
  change on refuse.
- **The plan's "done when"** asks that a directory written by d7285c7 opens. `tests/fixtures/
  dir-d7285c7` holds a whole three-server cluster written by that commit
  (`gen_dir_d7285c7.py`, run from `git archive d7285c7 python`): a snapshot at 16, entries to 21,
  `PROMISE`, no `IDENTITY`.
- **Tests:**
  - storage: init's checkpoint and a snapshot's carry `format: 2`, first; each of the fixture's
    three directories opens with its term, snapshot, last entry and promise, draws an id, rewrites
    none of its files, takes format 2 at the next snapshot and reopens; formats 3 and 10^30 are
    refused with the exact message, a `.tmp` and an empty later log left in place, every byte
    unchanged, and refused again on a second open; format 3 refused first, every byte unchanged,
    in the fixture's shape (no `IDENTITY`, no `LOCK`), with `PEERS` but no `IDENTITY`, with a
    damaged `PROMISE` and with no state, while an older checkpoint in format 3 beside a newest in
    2 is not looked at; formats 1, 2 and absent open; nine malformed
    formats are refused with the exact message and every byte unchanged; a checkpoint that is not
    an object, or has no state, is refused as before;
  - server: the fixture's cluster starts with this code, commits a new entry on top of the old
    data on all three, answers a read from it, and every server reaches a checkpoint in format 2.
- **Mutants:** 15 in this section, all caught: the number not written at init or at a snapshot,
  `FORMAT` left at 1; a newer format taken, or one more than `FORMAT`, or the current one refused;
  the form unchecked, `true` or `0` taken; an absent number refused; the format checked under the
  lock or after the lost-directory checks, of the oldest checkpoint, or not at all before the
  lock; damage raised by the first check instead of left to the locked path. Eleven mutants of
  earlier sections ("One encoding per snapshot", "A record checked before it is folded", "Every
  stored payload checked", "What opening reads, and where it fails") were re-anchored on the moved
  checkpoint code, each keeping its tests; all caught.

**Review** (one independent agent, its own copy and probes, both Pythons). It confirmed:
- the fixture is d7285c7's output: regenerated from that commit, all nine files byte for byte;
- no deletion or rewrite before a newer-format refusal across a dozen directory shapes, and
  `init` refuses such a directory changing nothing;
- a crash at every sync, rename and unlink of the first snapshot on each fixture directory (24
  runs) reopens: before the rename in format 1 at snapshot 16, after it in format 2 at 21;
- the previous commit's and d7285c7's code open format 2, and format 3 too;
- the log-header argument (both emptiness checks test a zero size);
- the 11 re-anchored mutants keep their intent and tests, and 4 of its own were caught;
- both suites, mypy, and `storage.py` 100% covered.

It found, all fixed:
- the format was checked after the lock (creating `LOCK` in a directory without one) and after
  the lost-directory checks, so a newer directory with `PEERS` and no `IDENTITY` was told to
  retire its server; the check now comes first (`_check_format`);
- nothing tested a newer format in a directory without `IDENTITY`, so drawing one before the
  refusal survived as a mutant, as did reading `PROMISE` or the state first; each now meets the
  refusal before it runs, and the shapes are tested;
- the precedence of other faults changed without a word (now said above);
- "opening rewrites nothing it found" was too strong, and the plan still asked for a version in
  every log;
- a test segment asserted nothing about the format.

## Server 1 leads, whoever wins first

Dated 2026-12-15. CI's Linux 3.15 job failed on `3682101`, a commit that changed only `CLAUDE.md`
and `.gitignore`: `test_a_follower_sends_no_copy_in_a_term_not_on_its_disk` timed out in its
setup, `BackgroundSyncTest.quick()`, waiting for server 1 to lead. It was the first of the five
tests "A catch-up test paced by the machine" listed as failing under heavy load, untraced.

- **The cause, inferred, not traced.** `quick()` starts its servers at 150-300 ms election
  timeouts, then fires server 1's election, and waited for server 1 alone to lead. If another
  server leads first, server 1 never does. Two ways, both reproduced:
  - **A slow start** (the review's finding, and the likelier one in CI, whose log shows asyncio's
    slow-callback warning, 0.101 s, inside `quick(5)` 5 s before the timeout): starting the servers
    outlasts a timeout, and another server has won term 1 before server 1's election is fired,
    which then changes nothing. The event loop blocked 0.12 s after each start: the old `quick()`
    passed 0 of 6 (the review) and 1 of 4 (here); this one 4 of 4, server 1 leading term 2 each
    time.
  - **A slow election:** server 1's messages held for 0.5 s from its start, so another's timeout
    fires during its election: the old `quick()` timed out 5 of 5.
  
  Plain CPU load did not reproduce it: the review ran the five callers 15 times each under 28
  busy loops on the old code, with no failure.
- **The fix, in the test harness only.** `quick()` takes whichever server leads and, if it is not
  server 1, hands leadership to it (`transfer_leadership`), waiting up to 1 s (a transfer gives up
  after `election_timeout_max_ms`), or 0.1 s after a refusal, up to five times, then asserts that
  server 1 leads, naming every server's role and term if not. The tests using it assume server 1
  leads; the transfer leaves a higher term and a no-op entry, which none of them depends on (the
  review read each). The server is unchanged.
- **Tests,** each forcing its case rather than waiting for a race:
  - server 2 elected once every server is up, before `quick()` fires server 1's election: server
    2 hands over first time, server 1 leads term 2 alone and commits a write;
  - the same, with the first two transfers refused: three calls, the third accepted;
  - every transfer refused: five calls, then a failure naming every server's role and term. Its
    first version also required server 2 in term 1, and failed 1 time in 60: elections during the
    refused tries had reached term 3. It now requires only that server 1 is not leading.
  
  (Since found to time out when another server than 2 led first: "Server 2 leads first, whoever is ready".)

  In its final form, the three passed 40 runs of 40 on 3.11 and 30 of 30 on 3.15. Before that,
  with the callers: one batch of 8 runs (seven of the eight tests, one caller missed) failed once,
  not captured, likely that assertion; all eight then passed 56 runs of 56 on 3.11.
- **Mutants:** 6 in this section, each caught 3 of 3 runs, and caught again after the last test
  change: `quick()` waiting for server 1 alone, as
  before (so the startup test fails on the old code); never transferring; giving up after one try
  or after four; failing without naming the roles; not checking at the end. They mutate the test
  harness (`tests/test_server.py`), as earlier sections' do `tests/local_ci.py` and
  `tests/test_transport.py`.

**Review** (one independent agent, its own copy and probes, both Pythons), of the first version,
which waited 2 s per try and was tested only by holding server 1's messages. It confirmed the fix
held under load (0 of 15 failures on each Python, 28 busy loops), that exactly five tests call
`quick()` and still test what they say, and that its own mutants (no wait, a transfer to server 2,
a short wait) were caught.

It found, all fixed:
- the stated cause was a guess, and the CI log pointed to a slow start instead; both are now
  forced by tests, and the cause is marked inferred;
- the first test did not always need a second transfer, so a mutant giving up after one try
  survived 2 of 3 runs, while this section claimed every run needed two and every mutant was caught
  3 of 3; the refusal is now forced;
- the 2 s wait outlasted a transfer's own 300 ms limit, and a refused transfer was retried at once.

## An empty subclass, asked

Dated 2026-12-21. Python 3.15.3 (installed here 2026-12-17) failed
`test_within_depth_counts_levels_as_json_writes_them` on `c1121a2`, with nothing in the repository
changed. Its `json.dumps` writes an empty dict subclass through `items()`, as it does a full one;
3.11.14 writes `{}` without asking. Measured with a subclass whose `items()` gives
`[("a", [1])]`: empty, it is `{}` on 3.11.14 and `{"a": [1]}` on 3.15.3.

- **What it broke:** `within_depth`, and storage's own walk `_within`, counted an empty subclass as
  one level, as 3.11 writes it. On 3.15.3 a command holding one whose `items()` nests deep would
  pass the cap of 64 and be written deeper. Only code in the server's own process can pass such an
  object: what comes off the wire is exact dicts and lists.
- **The fix:** both walks ask every dict subclass its `items()`, empty or not, on every version. On
  3.11 that can count levels json does not write, for such an object alone, and refuse it: too
  strict, never too lax.
- **Tests:** an empty subclass, alone and inside a list, a dict and a tuple, is counted as its
  `items()` nest by both walks, and never as less than what the running json wrote.
- **Mutants:** 2 in this section, both caught: each walk not asking an empty one. The mutant
  `within_depth_empty_subclass_asked` ("A depth every version reads"), which planted what is now the
  code, is gone; three others of that section were re-anchored and are caught.
- 431 tests pass on 3.11.14 and on 3.15.3 (1 skipped on each).

## A full disk

Dated 2026-12-21; phase 1 of `PRODUCTION_PLAN.md` ("a test that fills the disk; the server stops
writing cleanly and says why, rather than corrupting a frame"). Measured first, on `c1121a2`, with
20 MB HFS+ and APFS volumes filled for real:

- **What already held.** Storage written until `ENOSPC`, with 100- and 9,000-byte commands, in
  both sync modes, on both file systems (8 runs): every synced record opened again, on the volume
  still full and with room made, and it wrote again. HFS+ cut the last write short, leaving part
  of a frame for opening to truncate; APFS refused it whole. Three servers with one's volume filling
  under load (6 runs, leader and follower): that server stopped, and the other two took 4,000
  writes, the longest wait 0.61 s.
- **What did not:**
  1. **A failed flush reported as done.** `_full_sync` took any error from `F_FULLFSYNC` to mean
     the file system does not support it, and asked `fsync` instead. With `EIO` or `ENOSPC` from
     the one and success from the other, `sync()` returned, and a vote or an entry was answered for
     that the disk had just said it did not have. Shown by injecting the error; no real volume
     gave one.
  2. **A server deaf without a word.** With no room to record a peer's directory id (`PEERS`), the
     check raised an `OSError`, which the transport reported at debug level. On a full HFS+ volume a
     server ran 3 s with `running` true, `failure` None and nothing logged, having taken nothing
     from either peer.
  3. **Written past a torn frame.** Without `run_on()`, a write that failed did not stop the next.
     With room made in between, the later record was synced with a mark covering the torn bytes, and
     the directory never opened again. A `Server` stops at the first failure, so this needed a caller
     of `Storage` itself.
  4. **It did not say why.** The server's error was a traceback ending in "an earlier disk operation
     failed: OSError(28, 'No space left on device')", naming no directory.
  5. **What was read back was taken as on the disk** (the review's finding, and the worst). Opening
     returned every whole record it could read, and the node takes all it is given as durable: it
     answers for it with nothing left to sync. A record past the last sync mark may be in the OS's
     cache alone, because its flush failed, or the disk filled, or the process was killed before
     it. On a real full APFS volume, a follower that had stopped without answering for entry 18
     acknowledged it after a restart, with no sync of the log (the review, 3 of 3). A power cut
     then loses an entry or a vote that was answered for (reasoned; no power was cut).

- **The change:**
  - `F_FULLFSYNC` falls back to `fsync` only on `ENOTSUP`, `EOPNOTSUPP`, `ENOTTY` and `EINVAL`. A
    file system that says "not supported" some other way now fails at `init`, loudly, and
    `sync_mode="fsync"` is the way round it.
  - `DiskFull`, a `StorageError`, for `ENOSPC` and `EDQUOT` from any of storage's writes, naming the
    data directory. The server stops with it as `failure` and one line at ERROR, no traceback.
  - **What opening gives back, it makes durable first** (`Storage._settle`): the log from the last
    sync mark on, if any record is there, is written again in place and flushed before `open()`
    returns. Written again, because after a flush that failed the next may skip those bytes and say
    yes, which is what point 1 was about; in place, not cut off first, because the last sync's
    mark may be all that is missing, and its records answered for. The bytes are the same, so a
    crash part way changes nothing. The last mark is always written again with it, flushed at once
    only if a record or a cut tail is: nobody waits for a mark, so a failed flush can leave it off
    the disk, and a later mark would then claim the hole. An ordinary open costs one small write
    more, and no flush.
    On a disk still full, a file system that writes every byte somewhere new could refuse this,
    and the open is then a `DiskFull`; on real full HFS+ and APFS volumes a 9 KB record was settled.
  - After any failed operation, inline as on the disk's thread, `Storage` writes nothing until an
    `open()` has taken the lock again; each later call fails with the first one's reason.
  - A peer whose id cannot be recorded is refused as before, and the next connection tries again,
    so the server recovers by itself once there is room. It is now said at ERROR, once per peer
    until it works. Stopping instead was considered: the log's next write stops the server anyway,
    and "A server that lost its directory" had settled that a failed check refuses one connection.
- **What it does not cover:** room is not watched, so nothing warns before the disk fills (phase 3's
  metrics). (Fixed since: "A disk that fills is told of".) A checkpoint is written beside the one it replaces, so a server can stop for want of room
  for it with the log still able to grow. A failed one leaves its `.tmp`, holding the room it took,
  until the next open. `init` that runs out of room after its first checkpoint refuses to run again
  ("is not empty"), as after a crash there: the directory opens as it is. A directory sync or a
  rename that failed is only synced again by the next open. Which errors SMB, NFS or FUSE give for an
  `F_FULLFSYNC` they do not support was not checked.
- **Tests** (`tests/test_full_disk.py`; `SmallDisk` stands in for `os` in `raft_kv.storage`, with a
  number of bytes of room):
  - storage: the room swept over every byte a run of entries, syncs and a snapshot writes, inline,
    and every seventh on a thread and with no room for names: always a `DiskFull` naming the
    directory, on a thread one failed write and none after it, everything synced opening on the
    full disk (or, where overwriting needs room, a `DiskFull` until there is some), and the run
    finished with room. `init` the same: run again it makes the directory, unless its first
    checkpoint had landed, and then the directory opens as it is. The inline case above; `EDQUOT`
    and `EIO`; ten errors from `F_FULLFSYNC` and four from `fsync`; `PROMISE`, `PEERS`, a directory from before
    `IDENTITY`, and the command line;
  - `ForgetfulDisk`, which knows which bytes a flush took and, as Linux does, does not try again
    those of one that failed: each of five flushes failed, or none, every record opening gives back
    is on it. An open with nothing unsynced flushes nothing but the directory, one that cuts
    a torn tail flushes the log too, and a flush
    that fails while opening fails the open. After a failed flush, in an open that cut a torn tail
    or in a sync with nothing new, no later mark covers bytes the disk does not have. A refused `open()` does not let a failed `Storage` write on;
  - servers: a leader's disk, a follower's, and a leader's written inline fill under load; the
    others take every write, the one line is as it should be, and with room the server catches up.
    Peers that cannot be recorded are each said once, and heard with no restart once there is room.
    With no room for its promise a server does not start, and then does;
  - on macOS, real HFS+ and APFS volumes made with `hdiutil` and filled (skipped if it cannot).
  - The first 14 all fail on `c1121a2` (with a `DiskFull` added there so that they load), and the
    review's cases failed before their fixes.
- **Mutants:** 34 in this section, all caught. Five of earlier sections were re-anchored, each keeping
  its intent and tests; all caught.

**Review** (one independent agent, its own copies and probes, both Pythons, real volumes of seven
file systems). It confirmed the first four points, that no running server answers for a write that
failed, that the 14 tests fail on the parent, and that `F_FULLFSYNC` works on ExFAT, FAT, UDF, HFS+
and APFS. It found, all fixed unless said:
- point 5, older than this change, which made "nothing it answered for is lost" false after a restart.
  The sweep had even accepted the unsynced record on reopening without asking where it was;
- `open()` forgot a failure before it had the lock, so a refused open let a failed `Storage` write on;
- `tests/kv_server.py` took a `DiskFull` from `init` for "initialized already";
- an `fsync` error swallowed was caught by no test, nor was a flush error outside those listed;
- the wrapper on storage's methods took no keyword arguments (reasoned);
- one count wrong in "An empty subclass, asked";
- not fixed, older: `init` on ExFAT refuses its own directory, for the `._LOCK` macOS makes there.

Asked again about the fix for point 5, it confirmed that on real volumes, and found by a model of
random writes, failed flushes, kills, power cuts and reopenings that the last mark could be left off
the disk: an open that cut a torn tail after it, whose flush failed, and an open after that which
found nothing to settle. The next mark then claimed the hole, and a power cut lost an answered
record or left a directory that did not open (at most 6 of 5,000 trials, none with 4 KB pages). Its
fix, writing the mark again at every open, is the one here.

## A cluster's name

Dated 2026-12-21; phase 1 of `PRODUCTION_PLAN.md` ("Stamp a cluster id … refuse to start with … a
directory from another cluster"). Measured first, on `360b281`: cluster A has servers 1, 2 and 3, with 3
not yet started; server 3 of cluster B is started at A's address for 3, by a wrong path or a wrong
address; then A's server 1 is stopped.

- **B's servers are 3, 4 and 5** (only id 3 in common): B's server is taken, in every run, and
  neither server fails. In 6 runs of 12, A's server 2 led on its vote and committed a write on its
  acknowledgement, though it held none of A's three keys. In the other 6, B's server led, and put 17 of
  B's keys in A's server 2 beside its own three. The servers logged nothing (the review, 2 runs).
- **B's servers are 1, 2 and 3 too:** B's 3 had B's 1 and 2 on record in `PEERS` and refused A's,
  so nothing was merged, and no write committed (3 of 3).

The design:

- **A name the operator gives,** 1 to 64 of `A-Z a-z 0-9 . _ -`, a letter or digit first, the same for each
  server of a cluster. Not a random id: every server's `init` runs apart, so an id drawn by the
  first would have to be carried to the others by hand, and a name is easier to carry and to read
  in an error. Two clusters given one name are not told apart.
- **Where it lives:** `"cluster"` in `IDENTITY`, beside the node and the directory's id, absent when
  none was given. Servers from before this read `IDENTITY` without looking at it, so the directory's
  format stays 2.
- **How it is given:** at `init DIR ID --cluster NAME`, or later, to a stopped server's directory, by
  `python -m raft_kv name DIR ID NAME`, durably and keeping the directory's id. A directory that has
  another name is renamed only with `--from` and that name: it is more likely the wrong directory.
- **`Server(cluster=NAME)` only checks:** a directory with another name is refused, and so is one with
  none, which could be another cluster's; the error gives the command that names it. A server told
  nothing uses what its directory says.
- **Between servers:** the hello carries it, and a peer with another name is refused before its
  initial voters are compared, or a stray server's list could stop a healthy one
  (`VotersMismatch`), and before its directory's id is recorded, or the server that belongs at that
  id would be refused after it. Neither stops: unlike differing initial voters, nothing here can go
  wrong once it is refused, and a stray must not be able to halt a cluster. Each side logs why at
  ERROR, once while it lasts, and for one peer at most once a minute (`CLUSTER_LOG_EVERY`, since renamed `PEER_LOG_EVERY`) however its
  name changes; of the name it keeps at most 65 characters.
- **A name is optional,** and a peer without one is taken, so that a running cluster can be named one
  server at a time. A named server logs a warning of each such peer.
- **What it does not cover:** two servers of which one has no name, or is from before this, which
  take each other as they did, merge included; clients, whose hello carries no name; and a hostile
  peer, which can claim any (phase 2b).
- **The review** (one fresh agent, its own copy) found no way for a message to pass between two named
  clusters, and changed the design. As first built, `Server(cluster=NAME)` gave its name to a
  directory that had none. So a stray directory without a name took this cluster's and was let in,
  the failure above again, and a mistyped name was permanent: nothing could change it, and the
  server's id was lost with it. It also counted 8,366 ERROR lines in 2 s from one client that changed
  its name at each connection, and found that the measurement above gave only the milder of its two
  outcomes. It rolled three servers from `360b281` to this, back, and forward again, with writes in
  every round. The command, the limit on the log and their tests came after it and were not reviewed.
- **Tests** (`tests/test_cluster_name.py`, two in `test_cli`, one and two more bad hellos in
  `test_transport`):
  - storage: the name written, read back, refused when another or missing, with nothing changed; a
    directory named once, keeping its id, after a full disk that changed nothing, and one from
    before `IDENTITY`; a name changed only by saying what it was; a running server's directory, another
    server's, a missing one, one that holds nothing and one in a newer format not named; bad names
    refused before anything is made, and on disk as damage;
  - servers: the reproduced case, refused on both sides and logged once each, no write committed with
    its help, and the server that belongs there then taken; a stray whose voters could win apart stops
    nobody; a running cluster named one server at a time with writes between; a peer without a name
    warned of once; one that keeps changing its name logged once a while; a server without one takes any.
- **Mutants:** 38 in this section. Twelve of earlier sections were re-anchored, each keeping its
  intent and tests.

## The protocol's version

Dated 2026-12-21; phase 1 of `PRODUCTION_PLAN.md` ("Bump the protocol version in the hello on any
incompatible change, and refuse a peer whose version cannot interoperate, with a log line naming
both"). The hello has carried `"raft": 1` from the start, and a hello with another number was already
refused. What was missing, measured on `800b3e5`:

- **Nobody is told.** Of three servers, one was made to send version 2 (only the number was changed, so it
  still took what the others sent, where a real one would not). The other two refused each of its
  connections and committed without it, in silence at the default log level (3 of 3 runs): the
  refusal was logged at debug. A client sending version 2 saw its connections closed until its timeout.
- **The number was never raised.** At least five changes had old and new servers refuse, or read
  otherwise, some of what the other sends: snapshots in pieces (2026-12-05), `at` and `idle` in session
  entries (2026-12-06), `promise` in answers with leases on (2026-12-12), results nested past 505
  levels (2026-12-14) and a hello over 1,024 bytes (2026-12-15). Run here, servers of `fe8ad53~1`
  beside today's, 12 s each: with leases off, one old and two new, or two old and one new, committed
  as usual; with leases on, the old closed the new's connections at `unknown field promise`, 8 or 9 times a peer, saying so at debug.

The design:

- **The version stays 1.** (Since: 2 with TLS, "Sessions, quotas and rights by name".) Raising it now would refuse servers that do work with today's (leases off,
  shallow results, a short hello), and every client from before it.
- **When it is raised:** with any change after which the old and the new, servers or clients, would
  refuse what the other sends or read it otherwise, in either direction: in the hellos, the messages,
  the log entries they carry, or the client's requests and their answers. So a check made stricter
  counts. A field in a server's hello that older servers ignore (`dir`, `voters`, `cluster`) does not; a
  client's hello is taken whole, so any field added there does. A server takes its own version only,
  and servers and clients share the number, so raising it for the servers cuts off old clients too.
  A change that must roll out one server at a time needs a release that takes both versions first,
  and one that sends the new after it; nothing here does that yet.
- **What raising it does not solve:** entries already in the log. Upgraded together, one server may have
  applied an entry with the old code and another apply it with the new, so old entries must go on being
  applied as they were (as those without `at` are), whatever the version.
- **A test asks for the decision:** it holds every message's fields as written in version 1, each with
  the name of its check, so a change to them fails until someone writes them down again, beside the
  rule. It does not see a change inside a check, a field whose meaning changed, nor the hellos, log
  entries, snapshots or client requests.
- **The version is looked at first,** before the hello's form, cluster, voters or directory, which
  another version may define otherwise. It must be an integer: `true` and `1.0` equal 1 in Python, and were
  taken, from servers and clients.
- **What is said:** at ERROR, both versions, once while it lasts and at most once a minute for one peer
  (`PEER_LOG_EVERY`, shared with the cluster's name). Both servers dial, so each says so.
  `Server.other_versions` holds such peers. Neither stops: nothing can go wrong between servers that take
  nothing from each other. A client is refused with a warning that
  gives its address, at most one a minute for all of them.
- **What it does not cover:** servers from before this log nothing above debug level, though a newer one
  beside them does; the five changes above, whose mixtures still meet as version 1; an upgrade
  one server at a time across a raise, during which neither side may have a majority; a refused
  client, which is not told why (phase 2 rebuilds that path); and a stray that names a peer's id
  and keeps changing its version, which can hold back that peer's own line for a minute.
- **The review** (one fresh agent, its own copy) found no way for a message to be taken from a server
  of another version. It found that a client's version was still compared by `==`, that the warning
  about a client gave no address, that the rule looked in one direction only, and that this section
  counted three past changes and called every one since 2026-12-12 compatible. All are fixed here.
  It ran this code beside `d7285c7` and `800b3e5`, servers and clients, and they worked together.
- **Tests** (`tests/test_protocol_version.py`, and four more bad hellos in `test_transport`): a server of
  another version refused by both others and refusing both, logged once each, taken again once its
  version is right; nothing else in its hello judged; a version that keeps changing, one of 401
  digits, versions that are not integers and ids that are not peers; a client refused, said once a
  minute, and giving up in its time; a client's hello that only
  equals the right one; a transport used without `on_version`; the messages of version 1.
- **Mutants:** 23 in this section. Five of "A cluster's name" were re-anchored, since the limit on the
  log is now shared, each keeping its intent and tests.

## Applied before it was placed

Dated 2026-12-21. Found by the review of "The protocol's version"; older than it. Measured on `7ebef0f`,
with `RaftConfig.batch` off, which is what a `RaftConfig` that does not say has (`Server`'s own
default, given no config, turns it on):

- **One server:** every `propose()` was applied, then raised `OutcomeUnknown` at its timeout, with either
  sync mode. A command that failed did the same, in place of its error. Every `Client.call` raised it
  too, its command never sent: the client registers a session first, got no answer, and tried
  again, each try applied as another session (5 in a call of 9 s).
- **Two servers changed to one:** `change_config` itself timed out though it took effect, and every
  proposal after it.
- **At a snapshot, reads too:** the first read after one raised `ReadAborted` at its timeout, unless a
  proposal came first. Other reads answered: their token is on record before the node is asked.
- With three servers, or batching on, all answered.

**The causes** are two. A server that is a majority alone commits an entry as soon as it has appended it, and
with batching off does so, and applies it, inside `node.propose()` or `node.change_config()`. The server
recorded whom to answer after that call returned the entry's index, so `_apply` found nobody. With
batching on, the commit waits for `end_batch()`, after the record.

The second: an answer is held until the disk has all it may rest on, which is the next sync if
anything was written since the last was asked for. With batching off the node takes a snapshot, and
writes it, after its last sync. A server with others to send to soon asks for another; one alone
asked for none until the next proposal.

**The fix**, for the first (`Server._place`): while the node places an entry, the server keeps what is applied, by index;
when the call returns, an entry already applied is answered from that, and any other is recorded
as before. The answer still goes through `_after_sync`, so it waits for the disk like every other. The
index is looked up, not taken to be the only one: a change to a sole voter commits the entries that
waited before it in the same call. For the second (`Server._pump`): when the inbox has been worked through
and something is held for a sync nobody has asked for, the server asks. With batching on that does not
come up, since `end_batch()` syncs last. Rejected:

- **Recording first, at the index the entry will get:** the server would have to work out the node's
  next index, a second copy of the node's own rule.
- **Turning batching on in `Server` whatever the config says:** the option would then do nothing, and a
  caller who set it off would not know.

The node is unchanged but for a docstring, so the TypeScript node is too; it has no server.

**The review** (one fresh agent, its own copy) found the second cause: with only the first fixed, each
proposal that took a snapshot still timed out, 46 of 1,500 with small values and 5 of 200 with 4,000-byte
ones, and so did a read after it. Now 0 of each, with either sync mode and with the disk thread off. It
corrected what this section said of clients and reads, cut the power of one server 12 times a mode
with nothing answered lost, and found the fault below.

**What it does not cover:**

- **A server added to one voter with batching off, under load,** when its snapshot takes several
  pieces, is not caught up: with snapshots every 4 entries in pieces of 100 characters and 8, 32 or 128
  writers, the catch-up was aborted after 11 s, with the second fix and without it, and with batching
  on it took under half a second. With the default settings it was caught up at once. Not traced yet.
  (Fixed since: "A snapshot kept from its first piece".)
- **The cost of batching off:** a sync for every proposal, and now one more at each snapshot.

**Tests** (`tests/test_placing.py`): one server with batching off and on, each sync mode, and the disk
thread off: results, the application's own exception, and 50 proposals at once, each with its own
answer; the result a copy; a remote client answered, with one session registered; an answer held
while the disk is busy; a refused change and a node that raises, with nothing left behind; a
cluster changed from two servers to one, answering the change and the two entries that waited
before it; proposals and reads across snapshots, with batching off and on and the disk thread on and
off, and by four proposals at once; reads asking for no sync of their own; and an entry that cannot commit, still timing out. On
`7ebef0f` the first four, the change to one server and the snapshots fail, with batching off only.

**Mutants:** 13 in this section, and one re-anchored (`change_after_caller_gave_up`).

## A snapshot kept from its first piece

Dated 2026-12-21. Found by the review of "Applied before it was placed", which saw it with batching off
and one voter. Neither is needed. Measured on `8f645d3`, with a snapshot every 4 entries in pieces of
100 characters, election timeouts from 1 s, and a server added while clients write:

| voters | batching | writers | a piece's answer | before | now |
|---|---|---|---|---|---|
| 1 | off | 8 | at once | given up after 11 s | caught up in under 0.1 s |
| 1 | off | 32, syncs of 50 ms | at once | given up after 11 s | 0.1 s |
| 1 | on | 32 | at once | 0.1 s | under 0.1 s |
| 1 | on | 32 | 5 ms late | given up after 11 s | 0.5 s |
| 1 | on | 32 | 20 ms late | given up after 11 s | 1.9 s |
| 3 | on | 32, syncs of 5 ms | 20 ms late | given up after 11 s | 1.9 s |

"Caught up" here is a whole snapshot installed. It is a race, so not every setup lost it every time. At
the default election timeouts, from 150 ms, a server is given up after 1.65 s instead: with answers 20 ms
late, 3 of 3 runs before and 0 of 3 now, with one voter and with three. With the default snapshot
settings, whose snapshots were one piece here, it was caught up at once, before and after.

**The cause.** Until a server had answered a snapshot's first piece, the leader replaced that
snapshot with each newer one. The answer names the snapshot it is about, and one about a snapshot since
replaced moves nothing. So a leader that took snapshots more often than a round trip ignored
nearly every answer: in one run, 74,936 pieces sent and 74,924 answers to a snapshot already replaced.
With batching off a round trip in one process is long enough, since each proposal is a turn of its own.

**The fix**, in both languages: a transfer keeps its snapshot from its first piece on, not from the first
answer. Replacing it was worth something only for a server that is down, which would otherwise come back
to an old snapshot and then need another. So the leader drops a transfer still at its first piece once
`CATCH_UP_PATIENCE` (10) quorum checks in a row have not heard from that server, and any transfer whose
server answers that it holds none of it; the next piece is then of the newest. Rejected:

- **Never replacing it:** simpler, but a server down for a day would be sent a day-old snapshot first.
- **Taking an answer about a replaced snapshot:** the leader would have to keep every snapshot it had
  begun to send, whole.
- **Taking no new snapshot while a first piece is out:** the log would grow for as long as a server was down.

**The server's own answer to this is gone.** It took no new snapshot while one was held for a sync ("Disk
I/O off the event loop"), which hid the same fault for one cause of delay.

**The review** (one fresh agent, its own copy) found that this was not safe as first written, when a
single silent check dropped the transfer. A snapshot newer than the last finished sync is held for the
leader's own disk; with syncs longer than a check, the server had been sent nothing, and the leader took that
for silence. With 128 writers, the default timeouts and syncs of 0.3 or 0.5 s, the new server was given up in
10 of 10 runs, where the parent caught it up in 10 of 10. With ten checks, 3 of 3 at each, in the parent's
times (0.97 and 1.6 s). It also found a snapshot of one piece that its receiver cannot read sent again for
ever (its answer moves nothing, and it is not silent), hence "holds none of it"; a branch no test covered;
and three wrong statements here and in the fixtures' README.

**The simulator:** seeds 1 to 1,500 of each of the eight profiles, before and after: no violation, every
run settled. In the catchup profile 1,646 servers were promoted and 207 given up on before, 1,648 and 205
now. The first default seed that catches `readStaleAcks` with PreVote and CheckQuorum off moved from 15333 to
10916 (4 of 40,000), not traced. Ten recordings were stale and were made again.

**What it does not cover:**

- **Its cost:** a server cut off for less than ten checks can come back to an older snapshot, then need
  another: at worst about twice the pieces. In a test's cluster made to do so, server 3 took 200 to 980 pieces
  of an older snapshot before the 1,450 of the newest, and 0 to 30% longer. The simulator installed 4 to 8% more snapshots in seven profiles (none more in sparse), and sent
  at most 0.2% more messages.
- **CheckQuorum off:** there are no quorum checks, so a first piece's snapshot is kept, in memory too, until
  its server answers, however long it is down.
- **Syncs of 1 s or more at the default timeouts:** a new server is given up on after 1.65 s, as before. (Fixed since: "A new server at work on its disk is waited for".)
- **Long round trips are only slow.** At the default timeouts, with answers 0.4 s late the snapshot (90 pieces) took
  23 s; 1 s late, it was still coming after 25 s and had not been given up on. Before, both were.
- **A server slower than the writes:** it installs a snapshot, and each round after that must still end
  within an election timeout for it to be promoted ("Catching up new servers").

**Tests.** In both languages (`test/paths.test.ts`, `tests/test_snapshot_pieces.py`): a snapshot kept from
its first piece; kept through nine silent checks, and hearing from its server starting the count again;
the newest at the tenth; a transfer past its first piece kept through silence; the newest to a server
that starts over (the same again if there is no newer one), to one that answers a first piece with
nothing held, and after a snapshot sent whole and not installed. `tests/test_first_piece.py` adds a server
to real clusters under load: three ways in which answers come too late, and a leader whose syncs outlast
two quorum checks. On `8f645d3` the first of the three fails every time and the others most times; the
last fails there because the leader takes no newer snapshot, and with a single silent check because the
server is given up. Two older tests now let the server go silent before the switch they are about,
and a simulator test cuts its leader off for longer and watches the first restore only.

**Mutants:** 11 in each language in this section. Those of older sections whose code moved were re-anchored,
with their intent and tests. `no_compaction_pause` and `compaction_pause_never_lifted` went with the
code they changed.

## Server 2 leads first, whoever is ready

Dated 2026-12-21. CI's Linux 3.15 job failed on `4070590`: `test_quick_tries_again_when_a_transfer_is_refused`
timed out in its setup, waiting for server 2 to lead. That setup (`another_leads_first`, from "Server 1
leads, whoever wins first") exists to have server 2 elected before `quick()` asks server 1 to stand.

- **The cause, traced.** Once every server was up it ran out server 2's election timer, once, and waited 5 s for it
  to lead. Another server's own timer (150-300 ms) could run out first. That server then led on, and server 2
  had no reason to stand again. With 20 copies of the test running at once here, all 81 timeouts had another server
  leading and the other four following it: server 1 in 43, one of 3, 4 and 5 in 38.
- **Not caused by `4070590`.** With 16 copies at once, 26 of about 1,230 runs failed on its parent, `8f645d3`,
  and 3 of about 1,460 on it, at the same line.
- **The fix, in the test harness only.** While that setup is in force, no other server's election timer runs, but
  for one run out at once after server 2 has led: `quick()`'s own push of server 1, which must change nothing
  because server 2 leads and the rest follow it. Rejected: waiting longer, which would not help, since the other leads on.
- **Test:** every other server's timer run out again and again before server 2 is waited for; server 2 still leads
  first.
- **Also changed:** the test that server 2 hands over required server 1 to lead term 2 exactly. On a loaded machine
  the term could be 3 (the review: 22 of 748 runs before, 1 of 1,635 with the fix). It now requires term 2 or later,
  and server 1 the only leader of its term.
- **Review** (one fresh agent, its own copy). It reproduced the cause: 41 of 1,304 runs on `4070590`, another server
  leading in all 40 it could see. It found that the first version dropped `quick()`'s push of server 1 too, so
  three older tests no longer tested that it changes nothing; the exact term; and a test that only pushed server 3.
- **Mutants:** 4 in this section: the other servers' timers left running, as before; server 3 let stand in
  place of 2; server 4 let stand too; and a push let through before server 2 leads.
- **After,** each version by turns with 18 copies at once, on a machine also busy with other work: 66 of 827 runs of
  two of these tests failed on `4070590`, 3 of 1,194 with the reviewed version, and 1 of 1,183 with this one.
- **Also fixed:** `test_a_follower_read_waits_for_the_snapshot_it_was_answered_from` failed once here on 3.15, its
  read out of time at 10 s. Not reproduced in about 190 runs of each version. A read that must wait for the
  whole snapshot took 1.4 s, and 3 to 4 s with 16 copies running, so its limits are now 60 s. The likely cause, not traced.
- **Not covered:** on a loaded machine a server's contact with its leader can lapse at any point in 150 ms, so server 2
  can lose the lead before it hands over, or server 1 win by its own push, or lose the lead before the write that
  follows (`NotLeader`). Seen 11 times in 2,973 runs in the busiest batch. Not looked for: the same single push of a
  timer in other tests, some of which wait for the server they push.

## An older copy of a directory

Dated 2026-12-21; phase 1 of `PRODUCTION_PLAN.md`. A server started on a backup of its own directory has
the right id, so every check so far took it, and it has forgotten votes and entries it gave its word for.

**Measured on `4070590`** (three servers, 3 down, 2 leading; 1's directory copied while it ran; `a=1` confirmed by
1 and 2; 1 stopped and started on the copy):

- with 2 down and 3 up, 3 led with 1's vote, read `a` as missing and went on committing; when 2 came back it
  dropped its `a=1` too. A confirmed write lost on every server, and nothing logged;
- with 2, still leading, up: 2 took 1 to hold `a=1`, so never sent it again. 1 stayed one entry short
  and applied nothing, writes needing it timed out, and nothing was logged. When 2 then stopped and 3 started, `a=1` was
  gone as above.

**The change.** A server sends nothing that says what it holds before that is on its disk, and what the
disk holds never goes back: its term only grows; in one term it votes once; and in one term its log only
grows past what it confirmed, since all it takes comes from that term's one leader. So each message is a floor
under its sender's directory: a term, and in it a last index and a vote (`raft_kv/heard.py`).

- **Heard:** the term of every message but a pre-vote and its answer (they name a term nobody is in yet); the
  match index of an answer that accepted; the commit index a leader announces, or its snapshot's index (its
  entries may not be on its own disk yet); a vote granted, and a candidate's or leader's vote for itself.
- **Told in the hello.** A server dialing a peer says the most it heard that peer's earlier runs hold, and of which
  directory, by its id (`"heard"`). What the peer says in the run it is in now is kept apart: as soon as a copy that
  leads is heard from, its own messages, of a later term, would replace what it is to be told (the review's second round).
  A run is known by the boot number in its hello. The hello comes before any message on its connection.
  (Fixed since: a copy dialed before its own hello had come was told too little, or nothing, and answered; see
  "An older copy, told before its own hello".)
- **Judged by what was said.** The peer keeps what its directory held when it opened it, and the most it has told each
  other server since, by term. A server that has heard more heard it from a later copy, so the peer stops
  (`OldDirectory`), logging why once at ERROR. So since a copy was started, **no server gets a vote or an answer
  from it after telling it of something it lost**, whatever term it has reached meanwhile. A leader waiting on such a server no
  longer waits in silence. What was told is kept for 1,000 terms.
- **The peer stops itself**, rather than being refused: refused by one, it could still make a majority with
  another that knows nothing.
- **It stays stopped.** It marks its directory (`OLD`), which then does not open, so that it does not start again once
  those that know are down.
- **Dialed at once.** A server that failed to reach a peer waited up to 1 s (`backoff_max`) to try again, though the peer had
  come up and dialed it meanwhile. It now dials as soon as it hears that the peer started.
- **What was heard is kept** in a file of its own, `HEARD`, with the directory id it was heard of. It is written when the server stops,
  and once a minute if it changed, on the thread that writes `PEERS`. So a cluster that went down whole still catches one
  server restored. After a crash up to the last minute can be missing. A write that fails is warned of once and tried
  again; `stop()` waits 2 s at most for the last one.
- **Older releases:** one ignores `"heard"`, and one that sends none is taken as before. No format or protocol version
  changes. An older release also ignores `OLD`, and opens a marked directory. The hello is about 90 bytes longer, so a
  server from before 2026-12-15, which takes 1,024, hears one with ids 1 to 233 (47 sixteen-digit ids), or 214 (42) with
  the longest cluster name. (Since: up to twice that; see "An older copy, told before its own hello".)
- **Cost:** about 1.6 µs for a message received and 0.8 µs for one sent, and a small file replaced once a minute (two
  syncs) while anything changes.

**Rejected:** counting starts, since a copy made while the server runs, as a filesystem snapshot is, belongs to the same start
as what came after it; and recording the directory's inode, which catches a copied file with nobody up, but not a
volume's snapshot, and refuses a directory honestly moved to another disk.

**Not covered:**

- every peer that heard it hold more is down or cut off, as in the first measurement: `a=1` is still lost. Nothing in the
  copy itself says it is old. Once such a peer is back, the copy stops and says so, but the write may be gone;
- a server that never heard a run of the copy's start, because it was itself down then and has started since: it
  tells what it has heard of that run alone, which that run has said;
- the process exit on a hung disk: `stop()` returns, but the last write of `HEARD`, on its thread, is waited for when the
  process exits;
- a copy that reached a later term and was then restarted: it opens in that term, and cannot judge what was heard before;
- a peer that knows and is up, but whose hello comes after another's request for a vote: both dial at once when the copy
  starts, and a server votes at once unless it has `lease_reads`. Not seen in the 48 runs below, on one machine; a slow link to
  that peer would make it likelier;
- a peer that crashed within a minute of hearing it, and a copy made in that minute;
- a leader's own last commit, until its next message announces it;
- a peer from before this change, which says nothing;
- a whole cluster restored: each server is checked only against the others' equally old `HEARD`. Copies made at
  different moments can stop some servers, rightly, since writes between those moments may be lost;
- a copy that voted before it was caught: the original directory is then behind what the peers heard, and is
  stopped too. Rightly, but then only a new id is left.

**Tests** (`tests/test_old_directory.py`): what each kind of message shows, and does not; two things heard
combined in either order; what counts as lost; `HEARD` and `OLD` durable, and damaged; the hello with and without `"heard"`, and
12 bad forms refused; the wait to dial ended by the peer's start and by nothing else. On real servers: the
confirmed write above, kept; the same with every dialer in a 30 s wait; a copy from an earlier term, found by a leader and
by a follower alone; one that had reached a later term; a vote alone forgotten; the cluster down whole; the same directory
moved, taken back with nothing logged; another directory's or cluster's word ignored; a new run told what the runs before it said, not what it says itself; a leader's commit its own disk lacks
not announced; `HEARD` written only on change, and not waited for on a hung disk; and 25 stops and starts under writes with nobody
taken for a copy. The process tests now write `HEARD` every 0.2 s, so their power cuts, which take what was not synced, would stop a
server that had said more than its disk held.
(Fixed since: one of these failed on a GitHub Ubuntu runner on 2026-12-23. It stopped server 1 once the last write was committed, which two of three do: with server 1's disk slow, server 2
had not yet heard that 1 held it, and had nothing to know the copy by. With each sync of server 1 slowed by 0.2 s it failed 5 of 5 times, on that commit and on the one before; now 0 of 5.
The tests wait until the leader has heard from each.)

**Mutants:** 61 in this section. Those of older sections whose code moved were re-anchored, with their intent and tests.

**Review** (one independent agent, its own copy and probes). It found the first version's central claim false, twice.

- **The peer that knew came too late.** With the defaults and server 2 up throughout, `a=1` was lost in 17 of 30 runs: 2 was
  waiting out its 1 s, and the copy voted within 0.3 s. These tests had not shown it, since their clusters wait 0.05 s at
  most. With the dial at once, 0 of 48, and the copy stopped in all 48.
- **A later term hid the copy.** It was compared with what it held at that moment, so once it had voted in a later term nobody could
  tell. Hence the comparison with what it held when opened and has said since.

It also found `HEARD` not tied to a directory, so that a new directory could be stopped for good (after an operator deleted a
`PEERS`); `stop()` waiting on a hung disk for `HEARD`; the random stop test unable to show what its comment claimed; six planted bugs
not caught, of which the mark not waited for and the timer not cancelled are now mutants; the process harness failing when `HEARD.tmp`
was renamed under it; and four of the gaps above.

Its second round, on the redesign: both fixed (0 of 48 lost, and the copy that reached a later term caught), no healthy server
stopped in six more power-cut runs (about 960 cuts, 3 and 5 servers, varied settings), and no dialing storms (a peer refused is dialed
9 times in 5 s). But a copy that led was caught after a partition healed in only 9 of 24 runs: its own messages replaced what it was to be
told, hence the claim kept per run. With it, 16 of 16 copies that led were caught in its script. It also found the process exit still
held by a hung disk, now under Not covered. A test now shows what a new run is told. It found no healthy server stopped: by reading every send, and in 10 process runs with about
860 power cuts, over batching, leases, transfers and membership changes.

(Since 2026-12-27 `test_a_backup_from_an_earlier_term_is_found_by_either_peer` waits until the leader has heard the server in the newest term. It failed once on CI, and in 6 of 32 runs with 0.1 to 0.15 s added to each sync: stopped before
that, the server's copy was still refused, but for the term before, which was all that the leader had heard. Now 0 of 32.)

## A port for clients

Dated 2026-12-21; phase 2a of `PRODUCTION_PLAN.md`, its first item. Peers and clients shared one port, told
apart only by their hello, so whoever could reach a server as a client could reach it as a peer, and claim
any peer's id.

**Measured on `40c1316`:** three servers, 1 leading term 1. A stranger dialed 1's port, sent the hello
`{"raft": 1, "from": 2, "boot": 1}` and one AppendEntries of term 6 from "leader 2": 1 stepped down and took 2
for its leader in term 6, 3 times of 3.

- **`Server(client_addresses={id: address})`**, the same on every server, each a port apart from every peer
  address. Refused otherwise, and so is a map that names other servers than `addresses`, gives two servers one
  address, or gives one a wildcard host (`0.0.0.0`, `::`, empty) or a port that is not 1 to 65535. The server listens there too. The client
  port takes a client's hello and nothing else. The peer port then refuses a client's hello. Anything refused
  is closed and counted (`Transport.rejected`), and logged at debug level.
- **A server that does not lead names the leader's client address**, or none if the map has none for it, so
  clients find the leader without ever learning a peer address. `Client` is unchanged: it is given the client addresses.
- **Another protocol version on the client port** is said as a client's, never as a peer's, whatever id
  its hello names.
- **Optional.** Without it, a server is as it was: clients on the peer port. Its value is in the network: the peer
  ports on one only the servers reach (or, with phase 2b, behind mutual TLS).
- **Found in passing, fixed:** `stop()` after a `start()` that failed to listen (a port in use) raised
  `RuntimeError: cannot schedule new futures after shutdown` (reproduced on `40c1316` with the peer port taken): it
  handed the storage's close to the disk thread the failed start had shut down. A taken client port fails the
  start the same way, and lets go of the peer port and the directory.

**Review.** One independent review, in its own copy, confirmed the first claims (nothing on the client port
reaches peer handling; a client on the peer port refused; redirects to client addresses; no change without them)
and found, each checked here before fixing:
- **A failed start could hang.** The peer port took connections before the client port was bound. A peer that
  dialed in that gap, with the client port then failing to bind, kept the failed `start()` waiting on its
  connection: on 3.15 the reviewer's probe, rerun here, gave `start raised TimeoutError after 20.00s`. Both
  listeners are now bound before either serves (`start_serving=False`); a test makes the peer dial in the gap.
- **Addresses that are no address.** `0.0.0.0` next to a peer address on `127.0.0.1` bound the same port on macOS,
  and named a wildcard to clients; port 0 bound a random port and named port 0. Both are refused now, with ids
  that differ from `addresses` and one address for two servers.
- The server's module docstring still said clients use the servers' port; a failed start left the PEERS
  thread's pool to `stop()`; both fixed.

**Not covered:** that the map is the same on every server: one that differs sends clients to the wrong place, and
nothing says so. A host given in two spellings of one interface (`localhost` and `127.0.0.1`) is not compared, but
fails to bind. The command line (`python -m raft_kv`) and the process harness (`tests/kv_server.py`) have no client
port. The peer port itself is as open as before to whoever reaches it, the forged peer included:
that is for the network, and for phase 2b's mutual TLS. (Fixed since, with `tls`: "TLS and who is who".) Nothing limits clients yet (connections, buffers, frame
sizes, deadlines: the rest of 2a). (Fixed since: "Limits on clients".) The process tests' clients still use the peer port.

**Tests** (`tests/test_client_port.py`, 9): the forged peer refused on the client port, the leader still in its term, and
taken on the peer port; the same without client ports, taken as before; a client sent from a follower's client port to the
leader's; a client on the peer port refused while the peers replicate; another version on the client port said as a
client's, and peer and malformed hellos refused there; where the client ports must be; a taken client port failing the
start and letting everything go (the peer port, the directory, every thread), a peer that dials between the two
listens taken by neither, then a start, and the port closed by the stop; a leader with no client address named without one.

**Mutants:** 18 in this section, all caught. Two of "The protocol's version" (`client_version_equal_to_one_taken`,
`float_id_known`) were re-anchored to the moved lines. `stale_disk_thread_after_reopening` (in an older section) survived:
the server now forgets the disk thread itself after a failed start, which hid what the storage does on opening again.
It now also names a storage test that gives a Storage a thread, shuts the thread down and opens the Storage again
(`test_opened_again_it_forgets_the_thread_it_was_given`), and is caught. All 797 Python mutants caught.

## An older copy, told before its own hello

Dated 2026-12-21. A test of "An older copy of a directory" failed once on CI (macOS, 3.15, on `33788a4`): the copy did
stop, but for a log index in term 3, not for never having reached term 3. The test was right. To be judged on that index, the
copy must have spoken to server 2 in term 3, which it had only learned from 2, whose hello should have stopped it first.

**The bug.** What a server is told is what its runs before the one it is in said, and a run is known by the hello it sends. A server that
dialed a restarted peer before that peer's own hello had come still took it to be in its last run, so told it only what the runs before
*that* one had said: nothing, if that was the first. The hello was taken, and the copy answered whatever followed,
until its own hello came and it was dialed again.

**Measured on `33788a4`:** a copy from term 1, the cluster in term 3, server 2 leading, and the copy's own dials held back.

| held back | 2's first hello claimed | the copy told 2 | stopped after |
| --- | --- | --- | --- |
| 0 s | term 3 | nothing | 0.01 s |
| 0.3 s | nothing, and was taken | an answer in term 3 | 0.31 s |
| 2 s | nothing, and was taken | an answer in term 3 | 2.01 s |

The wait is as long as the copy cannot reach 2 while 2 can reach it, so without bound on a path that is cut one way. Meanwhile it could
vote again in a term it had voted in, or help elect a leader without entries it had confirmed. With the fix: 0.02 s in the last two, nothing told.

**The change.** The hello carries both: `"heard"`, what the runs before the known one said, and `"since"`, all that has been heard, when that is
more. Neither will do alone: the first misses a run not heard to start, and the second may hold only a copy's own words, of a later
term, which replaced what it had lost. A peer still in the run it is known by finds nothing lost in `"since"`: what it said then is among
what it has told. The first hello to a peer in its first known run now also carries what it said, as `"heard"`.

- **Older releases:** `40c1316` and `33788a4` ignore `"since"`, so a copy running one is caught as before, except after a first run, now
  covered; and they send none, so a copy of this release can still answer one of them first. The bug is gone once all are upgraded. No
  protocol version changes.
- **The hello** is about 90 bytes longer again when it has both: a server from before 2026-12-15 (1,024 bytes) hears one with ids
  1 to 212 (41 sixteen-digit ids), or 193 (36) with the longest cluster name.

**Not covered:** a last message of the peer's earlier run still unread in this server's socket when it dials the copy: it is not told until
the copy's own hello has come.

**Rejected:** accepting either reason in the test, as was first proposed: it would have hidden this.

**Tests** (`tests/test_old_directory.py`): a copy that cannot dial at all is stopped by the first hello to it, having sent nothing, where
the known run was its first and where it was not (0 of 10 runs passed before, 48 of 48 after, on 3.11 and 3.15 under load); a running
server dialed again five times as it says more is not stopped; either of the two finds a copy when the other does not; what is told is
asked for once connected; what is told of a run, and of the next; bad forms of `"since"` refused.

**Review** (one independent agent, its own copy and probes). It found no bug in the change, and reproduced the one it fixes. The healthy
server's test had never sent `"since"`: a planted bug that stopped healthy servers for good passed every test. It now does,
and that bug, a `"heard"` ignored beside `"since"`, and asking before the dial are mutants. No healthy server stopped in its 8 stress runs
(141 power cuts, partitions, one-way cuts, snapshots; `"since"` judged 548 times), nor in 2 runs mixed with `33788a4` (29 cuts);
membership changes it checked by reading only.

**Mutants:** 10 in this section; four of "An older copy of a directory" were re-anchored to the moved lines, with their tests.

## Two snapshots in a row: a flaky test of the slow disk

Dated 2026-12-21. `test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent` failed on CI (macOS, 3.15, on `a3dcb97`):
the leader sent piece 0 after a later piece, which the test takes for a transfer gone back to its start.

**The cause** is the test, not the server. Since "A snapshot kept from its first piece", a leader keeps the snapshot it began to send, here
while server 3 was down and writes were still coming. If that began before the last snapshot, server 3 can take the first whole (up to
index 16, in the runs read) and then the newest (20), from its own piece 0. The test kept only the offsets, so could not tell the two apart.

**Measured** under load (seven copies of each version at once, one Mac): failed 8 of 157 runs on `33788a4` and 7 of 154 on `a3dcb97`, so
not from the latter's change. 14 of the 15 were this one, and the other a wait that ran out.

**The change.** The test keeps which snapshot each piece is of, and lets a transfer past its first piece be followed by a piece 0 only of a newer
snapshot, and only once the one before was sent to its last piece. A first version asked only that no snapshot go back to its own start: 0 of 130
runs failed so, against 4 of 135 of the old test beside it. One of the 130 failed otherwise: the leader lost its office under that load, as "**Not done**"
of the slow-disk timings above allows for.

**Review** (one independent agent, its own copy): no server bug; in 102 runs of its own, 2 sent two snapshots, each the first to its end. It
found that the first version passed a planted bug the old test had caught, a transfer dropped midway for a newer snapshot (8 of 8), hence
the second condition; and that `snap_copy_names_snapshot` fails this test before this check, so shows nothing of it. It also saw the
test's `matchIndex < snap` fail once in 33 runs under load; not traced, and left.

**Mutants:** none new. `nothing_held_of_any_snapshot`, which has an answer that names no snapshot start the transfer again, now names this
test too, and this check catches it (3 of 3). With the second condition, 84 of 84 runs passed.

## Limits on clients

Dated 2026-12-21; the rest of phase 2a of `PRODUCTION_PLAN.md`. A client had 128 requests in flight at most, and no
other limit: not on connections, on what the server held for it, on how long it took, or on a frame under 64 MiB.

**Measured on `7b248e5`** and with the change; one server with a client port, on one Mac, the attackers and a good client that
writes one at a time (about 4,000 writes a second when alone) in other processes.

| attack | before | now |
| --- | --- | --- |
| 16 connections, 60 MiB of a 64 MiB frame each | server 992 MiB | 30 MiB |
| 600 connections, 900 KiB of a 1 MiB frame each | 606 MiB, all open after 13 s | 132 MiB, none |
| 8 connections, 128 answers of 1 MiB each, none read | 1,089 MiB | 157 MiB |
| 30 connections, 1 MB requests of `[]`, which grow when parsed | 845 MiB | 172 MiB |
| 400 idle connections, 256 files allowed | the good client unanswered for 5 s | not slowed |
| 20 connections, 128 queries in flight each | the good client 14 writes/s | 215 |
| 60 of those | 4 | 64 |

**The change** (`raft_kv/clients.py`; `Server(client_limits=ClientLimits(...))`), with its defaults:

- **Connections**, 1,024, or half the files the process may open if that is less. One is closed for a new one: first those that never
  asked anything, oldest first; then one over a second in a frame; then the one idle longest. If each has a request being worked on, the
  new one is refused. On a client port a connection counts from when it is accepted. On a port shared with peers it counts from its
  hello; before that there may be a quarter as many (at least 16), and past that the oldest is closed.
- **Bytes held**, 64 MiB for all: requests, with what they take parsed, and answers. Past it the connection held most for is closed. One
  connection cannot reach it alone, since each of these has a third: its requests, past which it is not read from; the results of
  its queries; and the answer being written. A result that does not fit beside the others is let go, and its query run again when there is
  room, which is safe, as a query changes nothing. An answer over a third is an error.
- **Requests**, 512 at once for all, 128 for one connection, first come first served with one waiting for each connection. A turn ends
  when the answer is there, not when it is read. This is what helps in the flood: with no such limit the good client had 12 writes/s.
- **A request** of three times `max_command_bytes` and 64 KiB (1.6 MiB), which fits any command in JSON, however escaped. A larger one is
  read past, not held, and answered with `"id": null` and the limit; `Client` raises `BadRequest` for its requests over it.
- **Time**: 10 s to send a frame begun, or with nothing read of an answer; 300 s with nothing asked.
- Each is counted (`server.clients.refused`), and logged at most once a minute.

**What it costs:** 8 good clients with 64 writers each, five runs alternated: 22,200 writes/s before, 19,900 now, 10% less. One
client writing one at a time: no difference beyond the noise. A default of 128 requests at once cost 22% (an early version), as batches were
smaller, and helped no more against 20 connections.

**Memory that was not counted.** Twice the count was right and the process was not. A task that ends cancelled is in a cycle with its
exception, whose traceback holds every frame and what is in them, until Python collects cycles, which it does by how many objects there
are, not how large: 300 connections closed at a limit left 120 MiB, and repeated, 830 MiB. A closed connection's task now
ends as if done, and eight such waves stay at 130 MiB. In the same way the exception of a result that did not fit held the
result: 667 MiB for 128 answers of 5 MB, now 77. Both have a test with the collector off.

**Review.** One independent review, in its own copy, found the first version not ready, and changed the design. Each was reproduced here first,
except where noted, and its script run again after:

- **Four connections that read nothing took every turn**, held until the answer was read: 5 good queries failed in 30 s. Now none of 187,000.
- **Half-sent frames pushed out the good client**, the only idle one: 2 of 8 queries answered. Now those that never asked go first: 50 of 50.
- **A client that ended its side and read nothing** left its answers in memory, counted nowhere (20 connections, 154 MB), and on 3.15 held up
  `stop()` for over 20 s (the reviewer's figure). The connection is now aborted, not closed.
- **32 queries of 5 MB from one good client**, answered before the change, closed its connection again and again: 4 answered here, none in the
  review. Now 32, in 32 attempts.
- **Results were in memory before any was counted**, 426 MiB for 128 of 5 MB.
- **On a port shared with peers, connections that say nothing** took all 256 files, and the server stopped as its disk failed; so
  did it before the change. Now 44 were open at most.
- Answers just under the limit were retried until the timeout; text with one character past U+FFFF was counted at a quarter of
  what it takes; a client reading steadily could be taken for one that is not; an escaped command of 500 KB was refused. All fixed.

**Not covered:**
- A hostile client still slows others: the flood above, and a `query()` that is slow in itself. Limits per client, not per connection,
  need to know who it is (phases 2b and 2c). (Fixed since, with `tls`: "Sessions, quotas and rights by name".) Connections that each ask something valid first are as good as any other.
- **Being held most for:** with 1,000 connections holding just under the total, a good client's 100 KB command made it the largest, and
  failed (1 of 4 calls, `OutcomeUnknown`); the next ones went through.
- What asyncio reads ahead for each connection is not counted, nor is what `query()` builds before its result is text.
- **Refused now, allowed before:** a query over 1.6 MiB, and an answer over 21 MiB, unless `client_limits` allows them. An older `Client`
  does not know the `null` id: a command over the frame limit is then `OutcomeUnknown` at its timeout, not `BadRequest`.
- The command line and `tests/kv_server.py` have no option for the limits. The new design was tested against the review's scripts, not reviewed again.

**Tests** (`tests/test_client_limits.py`, 36): each limit and what is closed at it, on both kinds of port; one good client's large requests and
answers never closing it; the accounts balancing under random clients, drops and errors; what is closed let go at once; a cluster of three
under all the attacks at once, still replicating, with the same leader in the same term. `test_a_client_gone_while_its_answers_are_written_frees_their_slots`
now drives `Clients.serve`. Clients no longer read through
`read_frame`, so a peer's frame nested too deeply has a test of its own in `tests/test_transport.py`.

**Mutants:** 73 in this section, all caught. Two older ones (`answer_keeps_its_slot`, `answer_raises_when_the_client_is_gone`) moved
with their code to `clients.py`. All 880 Python mutants caught, on a Mac. (Fixed since: on CI's Linux `slow_reader_closed` survived; "Two tests that misread
the server, and one that missed a client".)

(Since 2026-12-27 `test_a_client_that_reads_no_answers_is_closed_and_a_slow_reader_is_not` asks for 20 MB and not 12. On one Mac it had begun to fail, 19 of 32 runs alone, with the package of that day and of the day before: the client that
stopped had read 4 MB, and the system's own buffers, which grow to 4 MB at each end, had taken the rest, so nothing was left unread at the server. Now 0 of 40. Its five mutants are caught, 3 of 3 each.)

## Two tests that misread the server, and one that missed a client

Dated 2026-12-22. CI failed twice on `77db225` (macOS, 3.15), each time in one test, and each time the test was wrong and the server right.

**Holding the inbox.** `test_a_change_whose_caller_gave_up_before_it_ran_is_not_made` failed on CI (macOS, 3.15, on `77db225`): the inbox
it holds was empty (`0 != 1`) where the change should have been waiting.

**The cause** is the test, not the server. It holds the inbox by setting `_pump_scheduled`, so that nothing schedules a pump. A pump
scheduled just before (by a timer, most likely: the log cannot say) still ran and cleared the flag, so the change scheduled a pump of its own, which took it.

**Measured** by queueing a pump just before the test takes hold: 10 of 10 failed with CI's message, on `77db225` and on its parent alike, so not from
the limits on clients. Left alone, neither failed in 100 runs. `test_a_full_inbox_holds_the_transport_until_it_has_room` holds the
inbox the same way, and failed 20 of 20 so.

**The change.** Both tests wait until no pump is scheduled and the inbox is empty, then hold it. The first also counted everything in the
inbox, and so failed 20 of 20 when something else joined it while held, as a heartbeat's timer can; it now looks for the change itself. After:
0 of 20 for each test, in each case.

**Review** (one independent agent, its own copy): a test bug, and neither test weaker: old and new caught the same seven planted bugs, 3 of 3 each.
It corrected the cause above, which had the first pump taking the change, and found that a wait polling every 10 ms could time out
when every pass of the loop takes 30 ms (3 of 12 runs), so the wait now looks at each pass, for up to 5 s.

**A close that came as an error.** `test_a_frame_begun_and_not_finished_in_time_is_dropped_and_an_idle_client_is_not` failed on the rerun: the client was
to be dropped within 3 s, and was not seen to be (3.03 s). The log shows its writes failing every 52 ms for the last 2.3 s, and asyncio says so
only from the fifth, so the connection was lost about 0.4 s after the frame began, when it was due. The test waited for `StreamReader.at_eof()`. When a connection ends in an error (a reset, or a write that meets the close before the
reader does) asyncio gives the reader the exception and never an end, so that stays false for good. The test writes every 50 ms, so it
can meet the close. With the server's close made a reset, it failed 5 of 5 with CI's message; left alone, 0 of 100. `Conn.gone()` in the tests now counts
either as closed: 0 of 20 on each Python, reset or not. The five other uses of `at_eof()` in that file checked that a client was still
connected, and would have passed for one that had been reset; four use `gone()` too. The fifth client never reads its answers, and with some unread
neither shows a close, so that test asks the server instead.

**Review** (the same agent): the cause is right and nothing is hidden. It found that fifth check, the account of the log above corrected, and
one more test that a reset could fail: `test_a_hello_past_the_old_limit_is_taken_and_one_past_hello_max_is_not`, not seen failing, failed 10 of 10
with the server's reads held to 16 KiB. It takes a reset now.

**A client that reads some and stops.** The Mutants workflow on `77db225` caught 879 of 880: `slow_reader_closed` survived. As written it did not close a slow
reader: it kept for good a client that had read anything at all, and no test had a client that read some and stopped. The test caught it only by the
client that reads nothing, when the system's buffers took more of its answer after the first write, as they do on a Mac. With those buffers
counted full from the start, the old test missed it 6 of 6. The server was right, and untested. The test now has a third
client, which reads 4 MiB of its 12 and stops: 6 of 6 caught so, on each Python, and 0 of 6 failed without the mutant. It needs the system to hold
less than about 8 MiB for a connection, or the server has nothing left unread to see. The review found the account right with a model of the test on
Linux (not the test itself, for want of a Python there): 3 MiB or more stayed with the server in 12 of 12 runs, with receive buffers of up to 6 and up to 32 MiB.

**Mutants:** one new. `reader_that_stopped_kept` is what `slow_reader_closed` was, and that one now does what its name says. `change_after_caller_gave_up`
and `full_inbox_never_waits` name the tests of the inbox, and are caught (3 of 3). All 881 Python mutants caught, on a Mac.

## TLS and who is who

Dated 2026-12-22; phase 2b of `PRODUCTION_PLAN.md`. A peer was whoever its hello said, a client was anybody, and all of it
could be read on the way.

**Measured on `3a5670e`**, three servers with client ports, and with the change, where the stranger has no certificate:

| | before | now, with `tls` |
| --- | --- | --- |
| a client nobody knows | wrote, and read | refused, nothing it asked was read |
| a value written, seen by whoever passes the bytes on | readable | not found |
| a stranger's one message as server 2, 50 terms ahead | leader's term 1 to 51 | refused, term unchanged |

**The change** (`raft_kv/tls.py`; `tls=TLS(cert, key, ca, client_ca, revoked)` for `Server` and `Client`; standard library only):

- **TLS 1.3, and a certificate from both ends**, on both ports and between all. Optional: without it, only the text of a `Client`'s timeout changes, which now says what went wrong last.
- **A certificate names its holder** by one URI, `raft://server/2` or `raft://client/billing`. More than one, or one malformed, is nobody.
  Host names are not checked, so the CA must be the cluster's own.
- **Names are bound to what is said.** A hello from server 2 is taken only with server 2's certificate, a client's only with a client's.
  A server that dials 2 sends nothing until it has seen 2's certificate, and `Client` nothing until it has seen a server's.
- **`client_ca`**: another CA for clients, so whoever issues those cannot make a server. It needs a client port, as on a shared
  one the same CAs would do for both.
- **New files without a restart** (`reload_tls()`), checked first: if they would not work it raises and the old ones stay. Open connections go on, but
  for whoever the new files refuse: a revoked name or serial number, or a connection made under another CA file. A handshake
  begun before a reload is judged by what holds when it ends.
- **A server checks its own certificate** by a handshake with itself, since otherwise a wrong one shows only as a server nobody hears.
- **`Client.reload_tls()`** does the same for a client, and leaves a server the new files refuse.
- **Refusals** are counted in `Transport.rejected`, and logged with the reason at most once a minute for each server dialed and once for all
  that come in. With TLS 1.3 the end that dials is done before the other has judged it, so why it was refused comes with the
  first read, if TLS has a word for it (another CA, expired). A revoked or wrong name is told only by the close, and logged at the server.
- **Certificates, not tokens:** one mechanism for servers and clients, and no secret crosses the connection.

**Not asyncio's own TLS**, from its source in 3.11 and 3.15. It hands a connection over only when the handshake is done, so one that never
finishes would be counted by no limit; and its `get_write_buffer_size()` leaves out what waits in the socket's transport, so the limits on
unread answers and on bytes held ("Limits on clients") would not see them. `Secure` runs `ssl.SSLObject` over the plain streams, so
those limits see the socket as before, and a connection counts from when it is accepted. Doing this by hand has its own dangers, which the review found:
- **One TLS record at a time** is taken in, and others have the event loop after 64. Those without data are counted: 16, and one more for each 1,024, or it is closed.
- **Answers are encrypted 64 KiB at a time**, as a memory BIO keeps the room of the most it ever held.
- **What is closed is closed**: bytes the socket does not take at once are dropped, not kept until the other end reads them.

**What it costs**, on one Mac with 14 cores, `bench_cluster.py --tls`, no syncs, medians of five runs alternated:

| clients | writes/s | with TLS | leader's CPU for a write | with TLS |
| --- | --- | --- | --- | --- |
| 1 | 1,617 | 1,631 | 328 us | 313 us |
| 64 | 14,006 | 12,181 | 69 us | 83 us |
| 512 | 16,574 | 15,295 | 60 us | 66 us |

So 13% fewer writes at 64 clients and 8% at 512, and no difference seen at one, where the runs varied fourfold. An idle connection takes 47 KiB of the server's
memory, not 9 (500 of them), and opening one and asking once 0.52 ms of its CPU, not 0.14.

**Handshakes take turns.** 24 connections at a time, each refused for its certificate and made again, took a good client from 303-1,317 writes/s alone
to 36-104: a step of a handshake is 0.3 ms or so of computing, and the loop ran all that were ready before anyone else. Now one step runs in
each pass of the loop, on each port: 278-322 in three runs alternated with the old code. The last records of a handshake, which are encrypted, go first (4 for
each), as whoever replays another's cannot make them; then the oldest, and in a line of over 128, the oldest and the newest by turns. The server
offers only X25519 on 3.11, and on 3.15 that, with ML-KEM or without, and P-256, as the caller chooses among what is offered: ffdhe3072 cost it 0.82 ms, X25519 0.13 (the reviewer's figures).

**Found while testing:** on a port shared with peers, a client revoked after its handshake and before its hello was still taken and answered, as it was not
yet among the clients the reload closes. Closed now.

**Review.** One independent review, in its own copy, found the first version not ready. Nothing got past the checks of who is who, revoking or
reloading (60 reloads under 25 clients reconnecting); the hand-made TLS layer was the trouble. Each was reproduced here before fixing, and its script run
again after:

| found | first version | now |
| --- | --- | --- |
| 5 connections with a client's certificate each send 130 KB of requests for new keys, 4 times: the leader deposed | 4 of 4 (3.11), 3 of 4 (3.15) | 0 of 4, 0 of 4 |
| 20 connections that send such requests and read nothing: sockets open after the server closed them | 20, revoked or not; `stop()` hung on 3.15 | 0; 0.0 s |
| 12 idle connections that each read one 20 MiB answer: memory, counted nowhere | 297 MiB | 7 MiB |
| someone without a certificate opens 4,000 connections a second on the peers' port: a peer gets in | 0 of 53 | 8 of 9 |
| 6,000 a second | 0 of 61 | 8 of 8 |
| 1,500 a second, asking for ffdhe3072 | 0 of 27 | 8 of 8 |
| 6,000 a second on the clients' port: a client gets in | 0 of 28 | 6 of 30 |
| a client of another CA, on a client port, is told why | 0 of 20 | 20 of 20 |

Also fixed: a client went on with a server it had revoked; a certificate with a name that is not UTF-8 ended the task that dials that peer for good; a server took its
own certificate though its own file revoked it; keys made by the README's commands with LibreSSL could be read by everyone.

The fixes changed the design, so the same reviewer had a second round on them. All eight were closed, but for a variant of the first, and one fix had made a fault of its own:

- **Records of one byte each**, which do hold data: 20 connections with 130 KB of them deposed the leader in 4 of 4 tries on 3.11 and 3 of 4 on 3.15. Now the loop goes
  to others after each 64 records: 0 of 4 on each.
- **Turns for the newest first** failed honest clients that were only many: 100 of them, connecting again and again, had 155 of 5,099 tries fail (none in the
  first version). With turns as above, none of 5,099, and none of 5,299 with 300 clients.
- **What counted as nearly done** could be reached by a replay, through a request to retry; hence encrypted records only.

It found 3.11 and 3.15 working together both ways, and no way to make the turns stick. These last three changes were checked with its scripts, not reviewed again.

**Not covered:**
- **What a client may do.** Any client with a certificate may send any command, fill the session table, or use another's session id if it
  learns it: phase 2c. The state machine is not told who asked. (Fixed since:
  "Sessions, quotas and rights by name".)
- **Moving a running cluster to TLS**: every server must be stopped, as one with it and one without cannot talk.
- **A certificate that expires** ends no open connection, and nothing warns before it. New ones then fail. (Fixed since: "A certificate that ends is told of" warns; the rest is as it was.)
- **One CA for two clusters:** server 2 of one can be server 2 of the other. Names of clusters ("A cluster's name") catch the mistake, not an attack.
- **A flood of new connections** needs no certificate, and still slows others: connections already open go on (the reviewer had 2,219 writes/s, not 4,057, with
  5,000 a second on the leader's peer port, in the same term), but a new one may take several tries, above all on the clients' port. The peer ports
  belong on a network only the servers reach, with TLS too. No limit is by address.
- On 3.11 the key exchange is X25519 alone, without ML-KEM: it can be given one group only.
- No revocation lists or OCSP, only the `revoked` file on each server. No key from a hardware module, or with a password.
- The command line, and the process tests under faults, do not use TLS; `kv_server.py` takes it for the benchmark.

**Tests** (`tests/test_tls.py`, 45; certificates made by `openssl` as they run, none committed): who is refused, on each port and as whom; the dialer's side
of each; the limits on clients with TLS on (handshakes never finished, answers never read); reloads, revoking and a change of CA on a running
cluster; and `Secure` alone. They pass with OpenSSL and with macOS's LibreSSL. (Fixed since: on CI's macOS
3.11 one failed. It cut a client's first message at bytes 300 and 400, and without ML-KEM that has fewer: 217 here with X25519 alone, where this
Mac's sends 1,451. Done so here, it failed in 3 of 3; cut in thirds, in none.)

**Mutants:** 77 in this section, all caught. Six older ones, whose code moved, were re-anchored. All 958 Python mutants caught, on a Mac. (Fixed since: `closed_for_a_newer_one_still_waits`
was caught by luck: it survived on CI, and in 12 of 20 runs on the Mac. After a second the server's limit on a hello ended the connections the
mutant leaves waiting, and the count passed through what the test waits for. With a longer limit there, caught in 20 of 20.)

## Sessions, quotas and rights by name

Dated 2026-12-22; phase 2c of `PRODUCTION_PLAN.md`. With TLS each client has a name, which the server did nothing with. Measured on `dcf6504`, one server, one client
("evil") with a certificate of its own against another ("good"):

| | before | now |
| --- | --- | --- |
| evil sends good's last command again: ids are a counter, so easily guessed | is given its result | `WrongSession` |
| evil sends good's next command first | applied; good is told its own was done, and it was not | `WrongSession` |
| evil opens sessions | 9,999 in 0.7 s; then a third client can open none | 5,000; the third client works |
| evil opens 1,100 connections, asking once on each | good's open connection is closed | it stays open |
| evil asks on 60 connections, 128 queries at once on each: good's writes/s, one at a time | 2,318 alone, 56 beside it | 3,173 and 66; with a rate of 500, 700 and 700 |

The design:

- **The owner is in the log.** A register entry carries the client's name (`owner`) and how many sessions it may have (`each`); a command's entry carries the
  name too, and `apply` compares. A check by the leader alone would rest on a table that may be behind; and the limit goes in the entry, as `max` and `idle` do,
  so that replicas with other settings decide alike. A refusal changes nothing, not even when the session was last used.
- **A client over its share gives up its own** least recently used session, if idle for `session_idle`, and is refused if not. A
  full table still evicts whoever's is oldest and idle.
- **`WrongSession` is a kind of `Forbidden`**, apart from it on the wire: after `Forbidden` a `Client` keeps its session, as each refused command would otherwise
  use up another of its share.
- **On each server, by name** (`clients.py`): connections, requests at once, and a rate. A request takes a turn of its client's own before one of everybody's, so only
  few of a client's requests are ever in the line of all. What a client has spent of its rate is remembered after it hangs up, until the rate has made up for it. At
  `buffered_bytes` the client held most for loses a connection, not the connection held most for.
- **Over the rate, a request waits in line up to a second, then is answered `OverRate`,** undone. Less than the 2 s a `Client` gives an attempt, or it would send again what is still
  to be done and counted. One refused is told no sooner than after the second, or it could be asked as fast as the server can refuse. It waits apart from
  where its connection is read, so that a client that goes away is seen, and counts only as it is let go. Next is the connection that has gone longest without; and a
  `Client` whose caller was refused sends the others behind it, one at a time.
- **What is left out:** a client has half the sessions and connections. The rate is off, as no number is right for clients one does not know; the table shows what that
  costs. Requests at once are as many as for all: with a quarter or a half of them, 512 connections with one certificate did 6,600 writes/s, not 16,000. (So does the parent when
  its limit for all is reached: the leader's batches are then small.) It bought the good client of the table 114 writes/s instead of 52.
- **`authorize(name, op, what)`** on the `Server`, not on the state machine: it decides on one server before the log, where the state machine must
  decide alike on all. Only `True` allows, so a rule that forgets to return refuses. It may go by the state machine, so it is asked only where that holds all
  that was answered before: by a leader that has applied an entry of its own term, or inside a linearizable read. A query is judged in its own read; a refused
  command is judged again in one, which costs a round trip only then, so that a leader cut off refuses nobody for good.
- **A refusal is not always the whole answer.** If an earlier attempt at the same command may have been applied, and its answer was lost, the client raises `OutcomeUnknown`, as
  the rules may have changed in between.
- **Versions.** Without TLS every byte is as it was, on the wire, in the log and in the directory. With it the protocol's version is 2, as a server from before
  takes these entries for no entries at all and would diverge. For the same reason a directory goes to format 3, by its
  checkpoint written again, just before the first entry or snapshot that names an owner; until then it stays in 2.

**What it costs:** with TLS, in-memory syncs, medians of three runs, writes/s against `dcf6504`: 1 client 1,685 and 1,708; 64, 12,665 and 13,451 (6% fewer); 512, 14,496 and 15,958
(9%). Without TLS the entries are the same as before.

**Review.** One independent review, in its own copy, found the first version not ready. Ownership and the table's limits held, and so did the accounts (55,000 requests cut
off in every way it could think of); the rate, `authorize` and the format did not. The fixes changed the design, so it had a second round, which found two more faults, in the
new rate. Each was reproduced with its scripts, and they were run again after:

| found | then | now |
| --- | --- | --- |
| rate 50, 8 `Client`s of one name, 16 callers each: calls a second. What waited over 2.5 s was sent again, and both were done and counted | 4 | 44 |
| the same, second round: callers of 128 that were never answered in 20 s, as whoever had just been answered went first | 52 | 0 |
| a client far over its rate gives its requests a timeout of 1 us, second round: another's writes/s | 7, 11 | 619 |
| one connection of the same name asks as fast as it can: calls of a modest one in 8 s, second round | 2, 0 | 67 |
| a client's connections cut off as they waited for the rate: until its next is answered | 8 s | 0.1 s |
| an answered command takes bob's rights, the leader stops, and bob's own command is applied after it: the new leader asked `authorize` with 5 of 7 entries applied | 15 of 16 | 0 of 8 |
| back to the version before, before any checkpoint: a write by a named client | lost, in silence | the directory is refused |
| a cluster that never had TLS, back to the version before | refused | opens |

Also fixed: a timeout of 10^400 got no answer; the limits' log lines named the wrong setting; comments. Its missing test, that nothing holds a turn while it waits for the rate, is
there. The last changes (the line, the format marked by what is written, the defaults) were checked with its scripts, not reviewed again.

**Not covered:**
- **Without a rate** one client still slows others a great deal (the table).
- **Clients sharing a certificate** are one client, and can use each other's sessions.
- **Far over its rate** a client's calls still time out: 320 callers at 50 a second got 30 a second and 133 `OutcomeUnknown`, though nothing had been done for most. Each
  such call gives up its session, as it cannot be sure. (Fixed since: "A call that gives up keeps its session".)
- **Quotas are not reserved:** two clients at their default half fill the table, and many names with one owner behind them are many clients. Whoever issues certificates decides that.
- **The rate and the counts are each server's own**: a client has them once on each.
- **A slow `query()`** still holds the event loop; `authorize` can refuse it, and nothing can stop it.
  (Many at once no longer hold it together: "Fuzzing the client protocol".)
- **What `authorize` read** may have changed when the command is applied. It is asked on each attempt, so a repeat of a command already applied can be refused.
- **TLS turned off with a server from before in the cluster:** the version is 1 again, the named entries are still in the log, and that server skips them in silence
  (the reviewer's server 3 lost a write, 2 of 2). The README says to upgrade first.
- **A client from before** does not know `Forbidden`, and gives up a session for each: 49 in 60 calls, where today's used one. Only where `authorize` is set.
- **A service with one certificate** has 5,000 sessions by default, not 10,000: short-lived processes that open over 83 a second are refused. Raise `sessions`.
- **A client given another name** by `reload_tls()` gets `WrongSession` once for each session it had open.

**Tests** (`tests/test_quota.py`, 34; `OwnerTest` in `tests/test_session.py`, 6; 2 in `tests/test_storage.py`): sessions taken and refused on three servers; each quota reached, with another
client going on; the rate's line, by itself and over connections; accounts after cuts at each wait; `authorize` allowing, refusing, raising, on a follower, a new leader and one cut off; what a
client says when an answer was lost; both versions. A random run holds a replica and one restored from snapshots to the same decisions.

(Fixed since: one of these, of the line and its turns, failed on a GitHub macOS runner. It looked 5 ms after filling the line for what goes after 20 ms, and the
runner was slower than that. Stalled 5 ms at each `asyncio.sleep` it failed on a Mac too. It has a clock of its own now, and passes with stalls of 5, 12 and 30 ms.
And `followers_ask_authorize` got away in 1 of 32 runs: the test asked a follower that had not yet applied an entry of the term, which does not ask `authorize` in any case. It
waits for that now: 0 of 128.)

(Fixed since: the test of a client that asks much and another of its name was wrong twice, found on 2026-12-23 when it ran for 353 s in CI and the job for its 20 minutes.
- **It could go on for minutes.** The test's reader waited with `asyncio.wait_for`, which on Python 3.11 drops a cancellation that comes as the result does, and read on for as long as answers came. 27 of 617 runs under load did, before and after
  "Entries applied a slice at a time" alike; now none of 308. The server does not use `wait_for` for this reason.
- **It tested nothing on an idle machine.** The client that asks much wrote 103,360 requests without once letting go of the loop it shares with the server: 1.3 s, by when the server had given up the hello of that connection. The other had the
  server to itself. It now lets go, must still be connected at the end, and the other must have a tenth of what both are given: it has 79 of 200, and with 28 of these tests at once 44 of 201 at the least. It asked for 40 answers in 3 s
  before, which says more about the machine.)

**Mutants:** 100 in this section, all caught. Nine older ones, whose code moved, were re-anchored. All 1,058 Python mutants caught, on a Mac.

## Fuzzing the client protocol

Dated 2026-12-23; phase 2d of `PRODUCTION_PLAN.md`. `tests/fuzz.py` sends what hostile clients may to live servers and checks what must hold. It found five faults, four in the server and
one in the client. Measured on `5611d10`, three servers in processes of their own and one hostile connection to each unless said:

| found | before | now |
| --- | --- | --- |
| an id of `NaN`, `Infinity` or `1e999`, which Python's JSON reads and does not write | no answer, and a task's exception in the log | `BadRequest`, id null |
| an `op` nested 100,000 deep, on 3.15, whose JSON reads that: `str()` of it takes a second | 1,900 writes/s alone, 0 beside it | 1,900 and 51 |
| the same in a hello that is refused, for which a client needs no certificate without TLS | 1,900 and 0 to 3 | 1,880 and 230 |
| one client reads a value of 500 KB, 128 times at once on each of four connections to each server | worst write 1.8 to 4.2 s, and the leader deposed, 3 of 3 | 0.1 s, 0 of 3 |
| the client library: a write fails after the reader has failed the same request | asyncio logs an exception nobody retrieved | nothing logged |

The fixes:

- **What a client sent is named in short** (`_short`), never written out to be cut.
- **An id that is no integer is sent back only if it is small:** 64 values and 1,000 characters. It need not be encoded to find out whether it can be.
- **Queries have 5 ms at a time** (`READ_SLICE`). A round of heartbeats makes every waiting read ready at once, and all were worked out in one go, inside the node's batch. They go into a line now, worked
  through by a callback that lets the loop go on after 5 ms. Later is as good for a linearizable read: the state only goes forward, and its caller is still waiting.
  One query is still one piece: 10 ms or so for that value.
- **The first version of that fix was slow in a case the tests did not show.** The batch asks for a sync for what is held; an answer held after it waited for the next batch, up to 52 ms, on
  a server with something unsynced. `_sync_for_held` is called from both now: under 1 ms. A server that has failed works out no more queries.
- **What the turn costs:** the reviewer measured one remote reader at 5,200 reads/s, not 5,700, and 64 or more within 5% of before; one caller in the same process, 18,700 and not 25,000.

**The fuzzer.** Each round takes its settings (servers, TLS, limits, quota) and all it sends from its seed; timing is the machine's. In a round there are:
- *speakers:* hellos and frames, whole, cut, spoiled and nested;
- *pressers:* too many connections, bytes or seconds;
- *talkers:* one request after another, compared with a model;
- *an honest client,* which must be served throughout.

What must hold: each request gets one answer that fits it; an unreadable frame ends the connection; no limit is passed; nothing is held, counted or left running once all have gone; nothing is logged as an error; the honest client waits under 1.8 s; the loop is
never held for over 0.12 s of computing; the servers agree; and started again they have the same state. A generator and not Atheris, which would be the first dependency of the tests.

**Does it find things?** Against the 154 existing mutants of the client's side, 25 s each, it caught 49. Most of the rest change a log line, a number, or who goes first, which it does not judge. With one fault above put back
at a time, on 3.15, the rounds that found it: the id, 4 of 5; the `op`, 25 of 53; the hello, 6 of 56; the queries, 5 of 55; the client's, 0 of 56. That last one had shown itself once, with 14 fuzzers on one
Mac, so its test is what guards it.

**The long run:** 25 minutes, three processes on each Python: 2,033 rounds, nothing found, the loop held 50 ms at most. A run as long on the code before the review found nothing in the server
in 1,993 rounds, and three mistakes of the fuzzer's.

**Two things that are not the server's:**
- **macOS does not always tell a client that its connection was closed.** With bytes unread and an answer not yet acknowledged, the server's socket was closed and gone, and the client's stayed `ESTABLISHED`: 11 of 480 closes of one
  recorded conversation, on both Pythons. Its next send ended it. Bare sockets did not show it in 1,350 tries, so the exact trigger is not known. The fuzzer asks whether the server let go. A `Client` waits
  out its attempt and tries again.
- **asyncio in 3.11** leaves a socket for the garbage collector, with two `ResourceWarning`s, if its listener closes in the turn that accepted it. Shown with asyncio alone; 3.15 does not warn.

**Not covered:**
- **Peers' messages:** only clients are fuzzed.
- **It is not guided by coverage,** and a seed does not repeat the order in which connections were served: a finding may take several runs of its seed.
- **Every fault of fairness and of pace:** see the mutants it misses.
- **One slow query** still holds the loop for as long as it takes.
- **Commands with large results do what large reads did:** 128 at once, each with a result of 500 KB, still depose the leader (5 of 5, before and now; the reviewer's). Each result is encoded and parsed as its
  entry is applied, inside the batch.
  (Fixed since: "Entries applied a slice at a time".)
- **One frame of 1.6 MB made of small lists** holds the loop for about 0.1 s as it is parsed.
- **A waiting that is not computing,** a `time.sleep()` say, and a wrong leader's address: planted by the reviewer, not noticed.
- **On 3.11 a query in the same process that raises `StopIteration`** stops the server, as before. (Fixed since: "What the program raises reaches who asked".)

**Review.** One independent review, in its own copy. Reads stayed linearizable, and none was seen before its sync, in some 36 runs with restarts, transfers, snapshots, failures and cuts. It found:

| found | then | now |
| --- | --- | --- |
| a query that ends in a `CancelledError`, which is no `Exception`: later reads | all time out | answered |
| an id of 1.6 MB of long numbers, encoded once to check it and once to send it: the loop held (parent: 88 to 96 ms) | 147 to 157 ms | 35 ms |
| every 200th read lost, planted: rounds in which the fuzzer noticed. It printed the honest client's longest wait and did not judge it | 0 of 6 | 6 of 6 |
| the fuzzer took its own pairing of answers with requests for a stall | 1 round in 279 | left out of the count |

And an older test that looked at a read's answer in the same turn, and two mutants whose code had moved. The fuzzer now also has batching off in a fifth of its rounds.

**Tests** (`tests/test_fuzz.py`, 17): each fault found; what the fuzzer holds a server to; a short run on three kinds of settings; faults planted in the server, which it must find.

(Fixed since: the test of what is planted in the server expected one report of a wrong id, "nothing asked for this answer". The fuzzer also says "got {'id': 12345678901", if whoever is given it asked for one thing at a time:
3 of 48 runs, under load, now none of 48. One of its runs failed in CI on 2026-12-23, probably so: the job was cut off before it said why.)

**Mutants:** 23 in this section, all caught. Five older ones, whose code moved, were re-anchored. All 1,081 Python mutants caught, on a Mac.

## Entries applied a slice at a time

Dated 2026-12-23. "Fuzzing the client protocol" left one fault open: one client sending commands with large results deposed the leader. Measured on `7d641f7` and now, three server processes, four connections to each with 128
commands in flight, each with a result of 500 KB, beside a client writing one at a time:

| | before | now |
| --- | --- | --- |
| worst write beside it, 3 runs | 5.7, 15.0 and 20.0 s | 0.53, 0.46 and 0.58 s |
| the leader is the same afterwards | 0 of 3 | 3 of 3 |
| the loop held, at worst | 1.0 to 1.7 s | 71 ms |

**Where the time went,** by samples of the stack: about half in encoding and parsing each result as its entry is applied, on every server, inside the node's batch; and half in writing the answers, all let go by one sync.
The brief for this change had named only the first.

**The design:**
- **The host may stop the node before any committed entry** (`RaftConfig.applyPauses`, `Host.applyPause`), and has it go on later (`applyMore`), in both languages. Everything in the node that needs an entry applied already went by
  `lastApplied`: reads, snapshots. So `lastApplied` may trail `commitIndex` for a while, where before the two differed only inside one call. Off by default, and then a node does what it did, to the byte: 60 seeds of each of the 8 profiles,
  recorded on both commits, are the same.
- **The server applies for 5 ms in a turn of the loop** (`APPLY_SLICE`), then lets the loop go on.
- **Answers are encoded and written for 5 ms in a turn** (`WRITE_SLICE`), first come, first written. The first version let each connection try again in the next turn: the one that had just written was always first, and
  the honest client's answer waited 20 s.
- **A leader that is behind places no more commands** (`_behind`): with over 64 committed entries to apply, or over 1,024 in its log. They wait in the order they came; one that times out first is never placed.
  And a server over 64 behind, leader or not, applies for 20 ms at a time.

**Rejected:** a limit on the size of a result, which must be the same on every replica and does nothing for commands that are slow rather than large; and a queue in the server, with the node told that all is applied, which `snapshot()` would have
to work through in one go.

**Found on the way:** a follower searched its whole log for a configuration change for every message with new entries. With a long log and many messages in a batch that held its loop for 0.37 to 0.73 s, and a leader was deposed in 2 of 4
runs. It now searches only if one can have changed. The recordings above are the same with it.

**What it costs:** small commands, four pairs of runs: 14,842/s before and 14,858/s now with 64 at once, 17,968/s and 17,619/s (2% fewer) with 256.

**The simulator** has a profile `pauses`: the follower mix, with servers that stop after a few entries, drawn at random, and go on up to 30 ms later. 10,000 seeds and none failed; nor did 400 each of transfer (with leases), catch-up and
sparse with pauses. A read must now see what any server knew to be committed, though none had applied it, or the check would have been weaker with pauses on.

**Not covered:**
- **A follower slower than its leader** still falls behind without limit: it acknowledges what it has stored. With commands that cost it twice what they cost the leader, up to 2,983 entries in 30 s, and with the leader then killed the
  next write took 1.1 to 1.3 s (0.6 to 0.9 s before, when such a load kept deposing leaders instead). (Fixed since, in part: it does not stay the leader if it is elected so; "A server that is far behind does not lead for long". And since: "A server that is far behind takes a snapshot".)
- **One command** still holds the loop for as long as it takes.
- **A snapshot** copies every session's recorded results in one go: 300 of 500 KB hold the loop for 0.39 s, as before. (Since "Snapshots that do not stop writes" the state is encoded once, and a leader has another lead first.)
- **Fairness:** the client writing one at a time gets about 9 writes a second beside that load, not 1,150. Quotas are for that.

**Review.** One independent review, in its own copy. It found no violation in 2,250 seeds of eight mixes with pauses, and nothing left behind in 79 runs of clients that hang up, time out or are cut off. It changed the design:

| found | then | now |
| --- | --- | --- |
| a request that times out gives its place to another while its entry waits, so with short timeouts nothing limited how far a leader fell behind: 20 s of 500 KB results at 50 ms, then the next write | 16.1 s, 16,037 entries behind (parent: 2.6 s) | 0.2 to 0.3 s, 226 to 520 behind, no change of leader |
| the same with commands of 1 ms | 12.3 s (parent: 0.6 s) | 0.2 s |
| followers fall behind | without limit | catch up faster; still without limit, above (since "A server that is far behind does not lead for long", such a one does not go on leading; and since "A server that is far behind takes a snapshot" there is a limit) |
| a test of the loop's gaps passed 2 times in 10 without the change: it counted on all in one go, and a batch is 64 | luck | 0.26 s at the least without, under 0.1 s asked |
| the slices' own lengths, a result kept until its bytes are read, and a backlog under constant input: mutants that lived | 5 | each has a test |

And the simulator's mixes with leases, transfers, catch-up, load and no batching, which it had run by hand, are now in a test.

**Tests:** `python/tests/test_apply_slices.py` (23), `test/apply-pauses.test.ts` (12), and one more recording for the port to replay.

(Fixed since: the test of slow commands, which timed the loop's gaps, failed on a GitHub macOS runner on 2026-12-23: a command had no answer in 5 s. It asked for 0.8 s of sleep in all, and took 3.5 s there when it
passed; with each sleep of 4 ms made 30 ms it failed here the same way, 3 of 3. It now counts the commands applied in a turn of the loop, and has no such limit. The server lost no answer in 900 runs with its timers off.)

**Mutants:** 38 in Python and 15 in TypeScript, all caught; and so are all 1,119 and 236 there are.

**The fuzzer** ran 398 rounds, five minutes of three processes on each Python, and found nothing.

## What a server reports

Phase 3's first half: numbers and health. Logs of what happened come next. (Since 2026-12-23 they are here: "What a server logs".)

**Before,** a cluster in trouble said almost nothing. Three processes with four writers, one fault for 5 s, and every logger of `raft_kv` at DEBUG:

| fault | what the logs said |
| --- | --- |
| leader killed; no majority, 8 writes failing; one slow disk; all disks slow, no leader for 10 s | nothing of it |
| a follower paused, or cut off | the same four lines on the leader for both |
| the leader paused, or cut off | "nothing from 1 for 1.0 s: dialing it again" |

**Now** each of them shows, from the numbers alone: a server that is down (its page does not answer, `raft_peer_connected` 0), one that hangs (no answer, but connected and silent), one that is cut off (its own page answers, and knows no
leader), a slow disk (`raft_sync_seconds` 601 ms on that server, 1,604 entries behind), and disks too slow for any election (term 22, 10 s leaderless).

**The design:**
- **`Server.metrics()`, `metrics_text()` and `health()`** read what the server holds at that moment; nothing is kept for them but counters. The names and meanings are in `raft_kv/metrics.py`, each with its HELP text.
- **`metrics_address`** (off unless given) serves them over HTTP: `/metrics`, `/healthz`, `/readyz`. It is a port of its own, so that the port clients reach shows nothing. It has no TLS and no password, and nothing a client sent is on
  it: no name, session or key, and an unknown operation counts as "other", so no client can add a series. 16 connections at once, 5 s and 8 KB each. (Since "The metrics page is asked no more often than it can bear" the oldest makes room for a new one.)
- **Ready** is: it knows a leader, has applied all but `ready_lag` (1,000) of what it has heard to be committed, and its disk answers. What it has heard is the leader's commit index in this term, or the snapshot it is being sent. Until an
  entry of the term is committed nobody knows how much of the log is, so all of it is taken to be.
- **Live** is only that it runs. A server that is alone or whose disk hangs is live: a restart helps neither.
- **`progress()` and `committedInTerm()`** are new on the node, in both languages. They only read, and the recordings are the same.

**What it costs:** 0.45 to 0.5 µs a request, of about 57. Five pairs of runs each: 11,548 writes a second before and 11,693 now with 64 clients, 15,125 and 15,099 with 256, which is no difference that can be seen. A page takes 0.2 ms.

**Rejected:** a metrics library, as the package has no dependencies; and the pages on the clients' port, for the reason above.

**Not covered:**
- **A server that stopped or failed** closes the port, so `raft_failed` is seen only by the program it is in. No answer means not live.
- **Nothing limits how often** a page is asked for. 16 that ask without pause took a commit from 4 to 33 ms, with all servers and askers in one process. (Fixed since: "The metrics page is asked no more often than it can bear".)
- **Ready with `copy_limit=None`** does not look at the disk, and with `check_quorum=False` a leader that lost its majority goes on being ready.
- **A server far behind** can be ready for a moment (2 of 247 looks, some 5 ms) while its leader offers it an older snapshot than its newest, or before the leader itself has committed in its term if the server's own log is short.
- `propose()` and `read()` in the server's own process are not among the answers counted.

**Review.** One independent review, in its own copy. It found no way for a request to change what a server does or to stop it, in 60 rounds of 40 hostile connections and 3,981 pages read under load. Many numbers did not say what their text did:

| found | then | now |
| --- | --- | --- |
| a follower being sent a snapshot was ready: the leader sends no commit index meanwhile | 387 of 387 looks | 2 of 247 |
| after a restart a server was ready with nothing applied | 0 of 302, ready | "302 entries behind" |
| "reads confirmed" counted only followers', and "of those" the lease's counted both | 0 and 10 for ten reads | each says what it counts |
| a removed server stayed in the leader's lag, ever further behind | 51 and rising | gone |
| `stop()` during `start()` left the new port open, and the peers' port as it did before | open for good | closed, and `start()` raises ServerStopped |
| a `stop()` that is cancelled could leave the peers' port and its tasks, as the new port was closed first | open | closed last |
| an election timer set again while it waited counted as a timeout, so a held loop would show more of them | 10 for none | 0 |
| a slow reader's unfinished answer logged an AttributeError on 3.11 | 10 of 20 with 700 KB | none |

It also wrote 43 mutants of its own, of which 28 that matter lived: most lines were tested only for being there. One test now compares every number with a stand-in in which no two are the same. One of the listed mutants had survived 13 of 13
runs of its test, and one test failed when its process was held for 0.35 s; both tests are rewritten.

**Tests:** `python/tests/test_metrics.py` (38), and one in `test/reads.test.ts`.

**Mutants:** 76 in Python and 3 in TypeScript, all caught; and so are all 1,195 and 239 there are.

## What a server logs

Phase 3's second half, and its test: can a fault be named from the metrics and logs alone?

**Before,** the logs said nothing of elections, of no majority with writes failing, or of slow disks, and the same of a follower paused and one cut off (the table in "What a
server reports"). What they did say was noise: with the leader killed under load, another server logged asyncio's `socket.send() raised exception` 11,917, 11,945 and 12,011
times in three runs of 5 s.

**The design:**
- **Events** (`raft_kv/events.py`), each a standard `logging` record: a sentence, and the same as fields (`record.raft`). `JsonLines` writes both as a line of JSON. The
  warnings there were already have fields now too, and their text, level and logger are as before.
- **They come from looking, not from the node.** After each batch the server compares the node's view with the last one, and every 0.1 s it looks at what lasts: no leader, a sync that
  runs, peers. The node is unchanged, in both languages, and so are the recordings.
- **A limit on each subject** (one peer, the leader, the disk): 20 at once, then one each 10 s, and the last is always logged, with how many were left out. Each is one line of
  500 characters at most, escapes aside, whoever's text is in it. So neither a fault that lasts nor a client fills a disk with these, or writes a line of its own.
- **A server that was itself held blames nobody.** After a pause, its disk, its leader and its peers all seem to have been silent for as long. What it timed counts only from when it ran again,
  and it says `loop_held`.
- **A fault in the watching** is logged once, and stops nothing.
- **Nothing is written to a connection that has broken.** asyncio tells of a break only once the writer waits, and until then each queued message was written, lost, and logged. They now wait for the next connection.

**The soak** (`python -m tests.soak`) puts ten kinds of fault, one after another, into three real servers under load: a follower or leader killed, stopped or cut off, two
killed, a slow disk on either, a hung disk. Two functions that are not told name the fault and the server: one from the logs, once it is over, and one from the metrics
pages while it lasts, with the logs so far. A fault is right only if both name it and nothing else. The first version got 19 of 30: 5 events at once was too few, so
that `peer_silent` and `disk_hung` were left out for a later event of the same subject, and the soak itself took a counter for a state and a late event for a new one. With 20 at once, a
subject of its own for a disk that hangs, and both mistakes mended: 40 of 40.

After the review: 28 of 30, and the reviewer had 30 of 30 with seeds of its own. In the other two, a slow disk was named as well. It was there: the two clusters, side by side on
one SSD, had syncs of 0.27 to 0.28 s within 5 ms of each other.

**What it costs:** nothing that can be seen. The medians of five pairs: 13,026 writes a second before and 12,978 now with 64 clients, 14,618 and 15,036 with 256.

**Rejected:**
- **Events from inside the node.** Its host interface is what the recordings are of, in both languages, and all that is logged can be seen from outside.
- **A log of each request or refusal.** `raft_client_answers_total` counts them. Only what an operator can act on is logged: `Forbidden`, a full session table, and the limits.

**Not covered:**
- **Two changes within one batch** are logged as one: a leader lost and found again in the same term, or a term that began and ended.
- **Paused or cut off** look alike from the other servers (`peer_silent`). It is the server's own log, or its page, that says which.
- **The program's handler runs on the event loop.** One that blocks holds the server (README). One that raises on an event does nothing to it. On a warning of `raft_kv.server` what it
  raises still goes to whatever was logging, as it did before; but a server that fails now stops all the same.
- **A server that a peer refuses** says only that the connection was closed (`peer_gone`). The peer's log says why. (Fixed since: "A refused server is told why".)
- **With `disk_thread=False`** a slow disk is `loop_held`, as the loop does wait for it.
- **Only one fault at a time** is named by the soak, on one machine, for minutes.

**Review.** One independent review, in its own copy. It found no harm to the Raft node or to the connections: no spin and no lost message in the new write loop, with TLS too. In the logs it found:

| found | then | now |
| --- | --- | --- |
| a stranger could write a line of its own into the log, of 4 MB, through the name of a field (`wire.py`), which was logged only at DEBUG before | "INFO server 1: leads term 99" | escaped, and cut |
| a peer that names another directory, or other voters, each time was logged each time, as before this change | 299 and 300 lines for 300 hellos | 1 |
| a server that was held blamed its leader | WARNING, "nothing from it for 3.0 s" | INFO, "this server was itself held" |
| a peer that refuses this server, and still sends to it, went and came back for ever | 10 and 12 times in 25 s | gone, once |
| an exception in the watching would have ended the 0.1 s timer, or stopped the server; none was found that happens | | caught |
| a filter of the program's that raises kept a failed server going, as before this change | "running True" | it stops |
| without `pre_vote` a leader that died was "term 2 began" | INFO | WARNING, silent |
| a transfer refused for its target spoke of a change of voters; a snapshot to a server since removed was "sent" once it was back, an hour later; a version was logged whole | | mended |

Of its 23 mutants 18 lived, most of them in why a connection ended, which only a stand-in had tested. Three tests failed with 24 busy processes on 14 cores; with 20, all four runs now pass.

**Tests:** `python/tests/test_events.py` (52), one in `test_wire.py`, and two in `test_server.py` that count log lines, changed for the limit of one a minute.

**Mutants:** 101, all caught. Twelve older ones whose code moved were re-anchored, with the same intent and tests.

**Two tests that timed the disk** (2026-12-24). On `98c80d5` CI's Ubuntu 3.15 job failed in two tests, and the other four jobs passed. In each the test was wrong, and the server right.

- `test_commands_go_on_through_leader_failures_and_none_applies_twice` wanted more than 50 commands in about 2 s, and had 32. How many there are is the disk's to say: about 850 on an idle Mac, 100 with
  20 ms added to each sync, and the same on the parent, so it is not from the logs. With 60 ms it failed 9 of 9, with 25 to 48. It now waits for 8 more commands after each leader stops, before
  it is back, and after: 0 of 9 failed, and 0 of 12 on an idle disk. Of the 48 mutants of the client it catches the one it caught, and `stays_on_a_dead_server` too.
- The soak in `test_events.py` lets a machine have a slow disk of its own beside the fault, but not when the fault was a slow disk; there, server 3 had one as well. Now it does. A fault not found, or a server
  blamed for more, still fails it.

With 30 and 60 ms added to each sync, the client's tests and the event tests on real servers passed on both Pythons.


## An admin CLI

Dated 2026-12-23. Phase 4, first part. A server could be added or removed, or another made to lead, only by code in the leader's own process.

**Measured.** With one of three servers down, `change_config` that takes out the healthy follower leaves two voters that must both agree, one of them down. The change never committed,
the leader stepped down, and no write was possible after. An operator at a shell can do that with one wrong number.

**The design.**
- **One more request on the clients' port,** `admin`: `status` of any server, and `add`, `remove` and `transfer` of the leader. `raft_kv.admin.Admin` asks, and `python -m raft_kv status|add|remove|transfer`
  is a thin layer over it. The node is unchanged, and so is the version of the protocol: an older server answers BadRequest, which the client explains.
- **`admins`, and nobody by default.** Names from certificates; `"anyone"` must be spelt out. `authorize` is not asked: one that returns True for what it does not know would
  have let every client remove servers the day it was upgraded.
- **`remove` is refused unless a majority of those that stay can commit.** The leader first places an entry that does nothing, as a new leader's first, and they must have it on their disks within
  half the time given. That adds a round of syncs to a removal. `change_config`, in process, still does as it is told.
- **A change is asked for once.** Asked again blindly, a removal could undo what somebody else did in between. If its answer never comes, whether it was made is read from the leader.
- **"Refused" and "lost" are said only of what can no longer happen:** by the leader that was asked, once the request has run out of its time; or by a later one that has committed an entry of its own
  term (`settled`), since until then it does not know what those before it committed. A leader of an earlier term is not believed.
- **Done means committed.** `add` waits for the promotion, and `transfer` for the other to lead. Unknown is an outcome of its own (exit 3).

**Not covered.**
- **Snapshot now:** it needs the node to take one when asked, in both languages, and comes with backup. (Fixed since: "Backup and restore".)
- **A new server's address** must be known to every server already. That is the next part of the phase.
- **The check before a removal is of a moment.** A server that goes down between the entry and the change is not seen.
- **A transfer not taken up in time** may be yet, if the message is only late: exit 3.
- **Admins share the limits on clients:** one can be kept waiting by a flood, as any client.

**The Mutants workflow** took 55 of its 60 minutes on `ebef7b4`, so it runs in four jobs now (`tests.mutate --part K/N`; `tests/test_mutate.py` checks that they hold each mutant once).

**Review.** One independent review, in its own copy, which changed the design. It found access right in all it tried, and nothing that stops a server. But:

| found | then | now |
| --- | --- | --- |
| `remove` counted a server that is *heard*. One whose disk has hung still sends, and so does one that hears nothing of the leader | no leader until the disk answered (2 of 2); with a one-way cut, none for 5 s (3 of 5) | refused; writes go on |
| after the change was asked for, a server of an older version, or one that refuses, ended the wait whenever no leader was seen | exit 1, "it runs a version that cannot be administered", with the change made | waits; exit 0 or 3 |
| a new leader that had committed nothing was believed that the change was lost, and so was a deposed one | exit 1, and the change was committed later | exit 3 |
| a transfer whose message was late | exit 1, and it led later | exit 3 |
| a status with a part missing, or of another kind, ended the command, and hid the others' | a traceback | an error of that server's own |
| one admin's requests hid another's in the log; `--timeout 0.5` took 4.5 s; the second `remove` of one not committed yet said "not a voter"; `OverRate` ended a change; Ctrl-C gave a traceback; a leader under two spellings of its address was shown twice | | mended |

Of the 24 bugs it planted 19 lived. Each has a test now, but for those in code that is gone.

**Tests:** `python/tests/test_admin.py` (43) and `test_mutate.py` (3). The first passed 17 of 17 runs, on both Pythons: 6 with 20 other busy processes, and 3 with 60 ms added to each sync.

`test_events.py`'s test of why a connection ended failed once in the full run (3.15): it closed a connection whose hello may not have been read yet, which is a reset. With the hello left unread it
failed 20 of 20; it ends its side alone now, 0 of 20.

**Mutants:** 87, all caught. Three older ones whose code moved were re-anchored, with the same intent and tests.

(Since 2026-12-27 three tests in `test_admin.py` that hand over give the cluster election timeouts of 1 to 4 s, and one of them waits for the new leader's first commit before it asks for a change. A server has the longest election timeout to take over,
which was 0.3 or 0.6 s, and if it does not the command says so and exits with 1 or 3. `test_only_the_admins_named_and_whatever_authorize_says` failed so once on CI, and in 3 of 24 runs with 0.2 to 0.3 s added to each sync, now 0 of 12;
`test_a_server_is_added_leads_and_the_old_one_removed` in 8 of 8 with 0.3 s, now 0 of 8. `test_an_admin_finds_the_leader_on_the_clients_port` waited for all to
follow the first leader, which can lose its office meanwhile: 1 of 20 with 0.3 s, and once in a full run. It takes whom they agree on. `test_new_certificates_are_used_and_open_connections_go_on` failed once in a full run for another reason:
it signs a certificate in the loop that its three servers share, which held it for 0.19 s, and their shortest election is 0.15 s. Such a pause moved the
leadership in 24 of 1,016; with elections of 1 to 4 s in 0 of 252, and it has those now. `test_a_quick_one_is_taken_by_the_leader` failed so too, once: with such pauses
all through its writes in 19 of 25. So the class that nine files' tests take their servers from, `WithServers`, has elections of 500 to 1,000 ms and not 150 to 300,
0 of 29.)

## Addresses in the log

Dated 2026-12-23; phase 4 of `PRODUCTION_PLAN.md` ("Addresses in the replicated configuration, so a new server can be added without restarting the others"). Each server was given
the address of every server there may ever be when it was made.

**Measured** on `86855f0`, three servers and a fourth that they were not told of:

- `add 4`: refused, "was given no address for server 4", and the three reject each of its connections. Only a restart of all three with a longer list would let it in.
- **A server that lacks a voter's address stops.** With the address given to the leader alone, `change_config([1, 2, 3, 4])` commits. When that leader stopped, both others stopped too
  (3 of 3 runs): the first message that they had for server 4, on standing for election, raised `ValueError: no address for server 4`.

**The design:**

- **`add 4 --at HOST:PORT`** (`Server.add_server(4, address)`, `Admin.add`), with `--clients-at` where clients have a port of their own. The leader first places an entry that says where the server is,
  `{"address": {"server": 4, "peer": [host, port], "client": [host, port] or null}}`. Once that is committed and the new server has been heard, it is caught up and made a voter as before.
- **In an entry of its own, not in the configuration's.** The node, in both languages, the messages and the recordings go on as they were: the node only learns that there is one more server
  a change may name (`set_cluster`, `setCluster`). A log that holds a configuration made this way holds the address too, as it comes before it.
- **An address counts from when it is in the log,** as voters do, not from when it is applied. After a power cut nobody knows what was committed until somebody is elected, and that may take the
  vote of the server whose address it is. Snapshots hold the addresses applied.
- **The log's word goes over what a server was given,** as it is the same everywhere; where they differ a warning says so (`address_differs`). To move a server that was added this way: remove it, and
  add it at the new address. A server listens where it was itself told to. An entry that was never committed gives way to what the server was given.
- **If they all moved while stopped,** nobody can elect the leader it takes to correct the log. `Server(..., prefer_given_addresses=True)` has a server's own list go over the log, for the servers in it.
  Keep it, with full lists, until each server in the log has been removed and added again at its new address.
- **The protocol's version stays 1.** Older servers would take such an entry for a bad one, and lose the addresses at their next snapshot. So nobody sends them any: a server says in its hello that it
  takes them (`"takes": ["addresses"]`, which older ones ignore), and the leader refuses to place one until every voter has said so. Once the log holds any, no server is made a voter that has not said so, by `add_server`, with an address or without, or `change_config`.
- **An address is refused** if it is a voter's or the leader's own (one that was removed leaves its place to others), if it cannot be looked up or is a wildcard, if it is the same for peers and for clients, or if clients have a port of their own and the new server's is not given.
- **A new server whose `initial_voters` could elect a leader of their own** is refused, and stops nobody else. A server that is in this one's own list still stops it (`VotersMismatch`), as before.
- **A message to a server whose address is not known is dropped,** and said once (`no_address`, at ERROR), where it stopped the sender.

**Not covered:**

- **A voter put back to an older version** after an address was placed: it loses the addresses at its next snapshot, and hands such snapshots on if it leads. Before that,
  it stops as soon as it stands for election, if it was not itself given the addresses of all voters.
  (Fixed since: it does not open a directory that holds one, and is refused by the others if its own does not yet. "A rolling upgrade".)
- **An add that is refused, or not known to be done, can leave the address in the log.** It does no harm, and stays until another is given for that server.
- **An entry that was never committed,** of a server this one was not given, leaves its address known, and dialled, until this one is started again.
- **The new server is given the others' addresses** when it is made, as ever, with the `initial_voters` they have. `status --json` lists them. One that lacks a voter's address
  is added all the same, says `no_address` once it has something for that voter, and does not get its vote.
- **The first servers' addresses** are still each server's own list. To move one of them, start all with the new list, or remove it and add it again. Once it has been
  added by address, it is in the log like the others.

**Review.** One independent review, in its own copy, which changed the design. The log's side held: 12 seeds of 70 s with kills, over 1,400 adds, and no voter with a wrong or missing address at the end; replicas'
snapshots the same for each index; an upgrade one server at a time; TLS. An operator's mistakes did not (each made to happen again here before it was fixed):

| found | then | now |
| --- | --- | --- |
| a new server with its own `initial_voters`, added at a wrong address: the others now took its hello, and stopped for the mismatch | all three stopped, 5 of 5; at the right address, 3 of 25 | refused, 0 of 5 and 0 of 25 |
| a host that cannot be looked up (`a..b`) ended the task that dials, on every server | the right address did not help until all were restarted | refused; and such an error ends nothing |
| the address of a server that was removed counted as taken | a replaced machine could not take its place under a new id | only a voter's does |
| all servers moved while stopped | no leader, 3 of 3, whatever lists they were given | `prefer_given_addresses` |
| `add` without an address, and `change_config`, took a server of an older version | it lost the addresses, stopped when it was to lead, or handed on a snapshot without them | refused |
| an entry cut from the log left its address, over a right one that was given | that voter not reached until a restart | what was given holds again |
| a leader deposed while it waited for the new server | blamed the new server, after the whole wait | `NotLeader` at once |

18 of the 24 bugs it planted lived. What was missing has tests now. Three that take away a check the node makes again still live.

**Tests:** `python/tests/test_addresses.py` (29), and one more in `test_node_paths.py` and in `test/catchup.test.ts`.
The first passed 14 of 14 runs, on both Pythons, 6 of them with 20 other busy processes, and 3 of 3 with 60 ms added to each sync.

**Mutants:** 92 in Python and 2 in TypeScript, all caught. Older ones whose code moved were re-anchored, with the same intent and tests.

## Backup and restore

Dated 2026-12-24; phase 4 of `PRODUCTION_PLAN.md` ("a consistent checkpoint copy, and a documented, tested restore into a new cluster under new ids").

**Measured** on `ed87625`:

- Of 100 copies (`cp -R`) of the directory of a running server that snapshots often, 32 did not open: 25 had an `IDENTITY` and no checkpoint, 7 a log without its checkpoint. In 48 `cp` itself failed.
- A good copy, of a stopped server, is refused under a new id ("belongs to node 1, not 11"), and under its own the server never leads: its voters are still 1, 2 and 3.

So there was no way to back up a running server, and none to restore.

**The design:**

- **A snapshot when asked** (`RaftNode.takeSnapshot`, `take_snapshot`), in both languages: of what is applied, unless the last one holds that already. The simulator asks for them at random (profile `asked`).
- **`snapshot ID`** has the leader confirm with a majority how far it has applied, and server ID apply that far, snapshot, and answer once that is on its disk. So everything answered to anyone before the
  command is in it, though that server follows. `--stale` leaves out the first step, for when there is no leader.
- **`backup DIR FILE`** copies the snapshot of the newest checkpoint. A checkpoint gets its name when it is whole, so this needs no lock, and works while the server runs. The log is left out, as an entry in it
  may never have been committed. The file is one checksummed frame, readable by its owner only, synced before it has its name, and never put over another.
- **`restore FILE DIR ID --cluster NAME`** makes the directory of the one voter of a new cluster. The name must differ from the old one, and the id from each that the backup shows. The other servers begin empty and are
  added, so there is one way for a server to get its state. The old addresses are dropped.
- **Session ids go on far from the old ones** (2^62 and a random number added). Counted on from the backup, the next id given out would be one that the old cluster gave out after it. Whoever held that would
  have been told that a command was done which never was.
- **`IDENTITY` is written before the checkpoint,** unlike in `init`. Cut off between the two, the directory does not open, and says to delete it and restore again. The other way round it would pass for a directory from before there was an `IDENTITY`.
- **It starts only with `initial_voters=[ID]`** (kept in `IDENTITY` as `"first"`).
- **The new cluster has a random id, its origin,** in its state and so in each server's snapshots. A hello says whose entries a server holds: that id, `""` for any other cluster, or nothing while it holds none. A
  server refuses one that holds another's where either was made from a backup. A hello goes stale when a server gets its first entry, so it then connects again before it sends anything else, and judges again
  the hellos that it took while empty. Directories with an origin are in format 4, as an older server would drop it at its next snapshot.

**Not covered:**

- **Entries after the last checkpoint,** if the cluster can no longer commit. On a server that still runs, `snapshot --stale` gets what it has applied.
- **`backup` runs on the server's machine,** and the file is not encrypted.
- **Ids that the old cluster removed** before the backup are not in it, and an old cluster without a name cannot be told from the new one by name. The origin still keeps their entries out.
- **Whether the state machine takes the data** is known only when the restored server starts.
- **A leader that snapshots by itself** (`snapshot_threshold`) stops for as long as one that is asked to, and then has no log left for those that are behind. It did so before this change. (Fixed since: "Snapshots that do not stop writes".)
- **Every new cluster connects once more** than before, at its first entry.

**Review.** One independent review, in its own copy, which changed the design. What `backup` copies held (3,481 backups in 45 s of snapshots and kills, none bad), and so did what `snapshot` promises (175 of 175), sessions, and the old
cluster beside the new one. That the restored state cannot be lost did not hold:

| found | then | now |
| --- | --- | --- |
| 12 and 13 started with all three as `initial_voters` led on their own and wrote, were corrected as the message says, and were added: their entry at the backup's index and term passed for the backup's | voters, `status` well, and they led with their own data, 6 of 6 | refused, 0 of 4 |
| the same after they had made a snapshot, which says that all three vote | one led and sent 11 its state, over the restored one, 4 of 5 | refused, 0 of 4 |
| `snapshot` of a leader with 98 MB | no writes for 33 and 14 s (7 s here), as each next leader had to send a whole snapshot | refused without `--leading`; of a follower, 0.0 s |
| the file restored on all three machines | three leaders, and `status` exits 0 | `restore` says not to; each refuses the others; `status` names them and exits 1 |
| a restore cut off, or out of space | "the data of server 11 is gone", add it under a new id | delete it, and restore again |
| `backup` without `snapshot` | dated the day it was copied | dated when the snapshot was made, and says that what came after is not in it |
| malformed session rows in a well-framed file | restored, and the server did not start | refused |

The first fix it tried, a random term for the restored state, cured the first and not the second. Writing the tests for these found one more: a restored server that had run and lost its checkpoint was told to delete its
directory. Only one on which no server ever ran is, now.

7 of the 33 bugs it planted in Python lived, and 1 of 3 in TypeScript. The tests now cover those that change what a server does.

**Tests:** `python/tests/test_backup.py` (42), and more in `test_node_paths.py`, `test_admin.py` and `test/snapshots.test.ts`; a recording of the `asked` profile, replayed in Python.
4,000 seeds of that profile, with 13,130 snapshots asked for, broke no rule. The first passed 14 of 14 runs, on both Pythons, 6 of them with 20 other busy processes, and 3 of 3 with 60 ms added to each sync.

**Mutants:** 113 in Python and 5 in TypeScript, all caught. Older ones whose code moved were re-anchored, with the same intent and tests.

**In CI,** after the push (run 51622233734), two things that this change did not cause but its tests made likelier:

- A Python job runs the suite twice, and by now that takes 17 to 20 minutes of its 20. One ran out with all 910 tests passed twice. The limit is 50.
- `test_one_ca_replaces_another` failed as its cluster started: a disk took 0.18 s for a sync, a leader lost its office 0.05 s after it was asked for the first write, and the test waited out its 5 s with that one. The
  parent does the same with syncs of 0 to 200 ms: 1 of 550 starts, and 1 of about 630 with this change. The helpers that
  start a cluster (`led`) now ask the next leader: with syncs of 100 to 250 ms, 3 of 125 starts failed before and 0 of 125 after.
- Found while that was tested: the mutant `reload_keeps_what_it_dialed` lived in 9 of 125 runs on a busy machine (0 of 125 on the parent), as a connection made again at the first entry passed for one that was dropped.
  Its test now has that behind it, and waits at the end for the server to be dialed again: 0 of 75, and 0 of 75 for `dialed_server_may_be_revoked`, which lived once the test was quicker.
- On `f1e6443` (run 51634856483) a test of `status` failed: asyncio's line about a callback of 0.121 s came into the stderr that the test had caught from the command, as the servers run in the same process. While a command runs, what is
  logged now goes to the real stderr. With every callback over 0.5 ms reported, 11 checks in three files failed before, and none after.

## A rolling upgrade

Dated 2026-12-24; phase 4 of `PRODUCTION_PLAN.md` ("a rolling-upgrade procedure, tested from the previous release"). There are no releases: "older versions" are commits.

**Measured** on `fed3025`: three real processes, four clients writing without pause, each server in turn replaced by `fed3025` and then all put back, with a snapshot every 200 entries.

- From `d7285c7`, `9549842`, `7ebef0f`, `33788a4`, `a63a248`, `9ab52d4`, `86855f0` and `ed87625`, without TLS or leases, 24 runs: no write lost, no error at a client, and the replicas' states the same each time. So too with SIGKILL for SIGTERM,
  with 100 MB of state, with a server that was down long enough to need a snapshot from the other version, and in a hurry (the next stopped as soon as the last was started).
- The longest time without a write was 0.21 to 0.46 s where the leader was just stopped (0.92 s in a hurry with 100 MB), and 0.01 to 0.06 s where it handed over first.
- **Going back lost an address.** With server 4 added by `add 4 --at`, a server was put on `86855f0` and then on `fed3025` again. It had written a snapshot without the address, and lacked server 4's for good, while
  `status` said that all were ready and exited 0, during and after. All three put back stopped, one after the other: `no address for server 4`. "Addresses in the log" had this as not covered. An operator whose
  upgrade goes wrong does just this.
- `status` did not say which version a server runs.

**The design:**

- **The procedure** is in `python/README.md`, "Upgrading": followers first, each stopped only when `status` exits 0, and the leader last, once it has handed over. `status` was already the check it takes. No command does it all, since raft_kv neither installs nor starts servers.
- **A directory that holds an address is in format 4,** which versions from before addresses do not open. As with format 3, that is said before the first such entry is written.
  It is 4 and not a number of its own because `86855f0` opens up to 3, and 4 is out already, in `7d58768`.
- **One written by a version that did not say so** (`ed87625` to `fed3025`) says it once it is opened.
- **A peer that does not take addresses is refused while the log holds some:** one put back while its own directory holds none yet. `status` then exits 1.
- **And it is sent nothing.** While the log holds addresses, what there is to send to a peer waits until that peer's present run has said that it takes them, that is, until a connection from it is open and its hello
  taken (`Transport.holds`). Refusing its hello was not enough: messages wait in a queue while a server is down, and go out as soon as it can be reached. Nothing is lost by waiting: every answer comes by the peer's own connection.
- **Only the number is changed** in the checkpoint, not decoded and encoded again: all voters do it at the same moment, and writes wait.
- **`status` has each server's `version`,** from `raft_kv.version`, which `pyproject.toml` reads too. The table shows them only if they differ, and that is not a fault: `status` must exit 0 in the middle of an upgrade.
  A server that says none is an older one.

**Not covered:**

- **`ed87625` does not open such a directory either,** though it could have read it. It was the newest for 11 hours, and nothing was released.
- **`add --at` raises the format even if the add is then refused,** as the address may stay in the log.
- **With a large state, writes still wait for the checkpoint to be written again** the first time: 0.04 s with 56 MB, 0.12 to 0.14 s with 104 MB.
- **A server that lost its power, and is then put back:** its old connection may still look open, so what waited for it can reach it before its hello does.
- **The procedure's own commands** need servers from `86855f0` on, and the measurements from older ones went by each server's `view()`.
- **Versions from before 2026-12-15** do not look at the format.
- **All commits so far say `0.1.0`.** Versions that mean something are phase 6. (Fixed since: "Versions and support".)
- **Upgrades with TLS or leases on** are not in the test. What is known of them is in the README's notes. (Fixed since: "Upgrades with TLS and leases".)

**Tests:** `python/tests/test_upgrade.py` rolls a cluster of processes from `86855f0` and from `fed3025` to this version and back, as the procedure says, through the command itself, with a load whose history is checked for
linearizability. The older versions are zips in `tests/fixtures`, and each release is to add its own. Also there: `86855f0` refuses a directory with an address and changes nothing in it, and `fed3025` opens it; and one put back while an address comes is refused, and has it once on this version again. Five more in `test_storage.py`, one in `test_admin.py` and one in `test_transport.py`.

**Review.** One independent review, in its own copy, which changed the design. The procedure held in all of its drills: with TLS, leases and a client port, about 1,550 writes a run and none lost; and with an operator's mistakes.
So did the format's mark: 674 simulated cuts and 358 full disks, and no directory with an address in an older format. What did not hold, each seen or read at its source here before it was fixed:

| found | then | now |
| --- | --- | --- |
| a server put back while an address came: its directory held none, so it opened, was sent the address, and dropped it | gone for good, `status` 0; 5 of 5 runs, and in the parent | refused, `status` 1, and sent nothing; 0 of 3 |
| marking a directory decoded and encoded its whole state, on every voter at once | no write for 0.57 s with 56 MB, 1.08 s with 104 MB (parent: 0.01 to 0.03 s) | 0.04 s, and 0.12 to 0.14 s |
| a directory from `fed3025` was marked at its first write, which an idle cluster may not make | an older version could still open it | marked when opened |
| the README: no versions named for its commands, and "none is part of an upgrade" | untrue for older servers, and for `ed87625` | said |
| a re-anchored mutant failed with a `TypeError`, whatever the test looked at | proved nothing | mended |

The first answer to the first of these was itself wrong. It dropped what was sent to such a peer once its hello was refused, and this text said that anything before that was a matter of milliseconds, and had not happened. The full run failed the
new test, on both Pythons: `status` had exited 0 for a moment. Counted, the older server was given the entry in 15 of 15 runs, from the queue. Held at the connection instead: 0 of 15, and never ready in 120 looks. In a cluster with an address, a server
killed and started again ten times was ready in as long as before (0.12 to 0.26 s; parent 0.15 to 0.24 s), and writes waited as long for the next leader (0.21 to 0.32 s, both).

3 of the 14 bugs it planted lived, all of a directory with named clients that then takes an address. There are tests of that now.

**Mutants:** 35 in Python, all caught. Eleven older ones whose code moved were re-anchored, with the same intent. Three lived in the full run, as what they break is now put right on opening, or their test
asked it of a peer that is now refused: two have another test, and the third has its own asking before the directory is opened.

**In CI,** on `fcd25bc` (run 51672283587), two older tests failed once each, both on Python 3.15. Both went by the machine's speed, and both were made to fail here in the same way before they were mended:

- The soak did not name a cut-off leader from the pages. `from_pages` said "slow disk" of a server *or* "cut off", so a slow disk, which a slow machine may have at any time, hid the cut: missed in 3 of 4 runs with a slow disk at the
  server that was cut off, and in 0 of 4 now that it says both. That the disk was slow in CI's run is not in its output.
- `test_answers_slow_to_encode_leave_the_loop_to_others` allowed no turn of the loop over 0.1 s, and one took 0.116 s. It counts the answers written in a turn now, 4 at most, which a stall does not change. With one of 0.12 s put in, it failed before and passes now.

3 mutants more, under the sections of what they test.

On `b87b8c0` (Mutants run 51676580585) `old_peer_still_sent_to` lived, once: its only test was a race of real processes, which a slow machine can miss, though here it was caught in 15 of 15 runs. It has a test now that asks what the
connection asks (`transport.holds`), with no race in it, and `held_and_sent` has the transport's own. Both: 10 of 10.

## Versions and support

Dated 2026-12-24; the first piece of phase 6 of `PRODUCTION_PLAN.md`. Nothing is released by it: no tag, no upload.

**Measured on `671fa38`.** `86855f0`, `fed3025` and `671fa38` all call themselves `0.1.0`, and so would the release: nothing told a commit from it. `python -m raft_kv --version` was an error (exit 2), so whoever was to
put an older version back could learn which formats it opens only from its source, or by trying. What the README said of formats and protocols was checked by nothing. Directories written by older versions were opened in the tests in format 1, and by the rolls of "A rolling upgrade" in format 2 alone; no backup of theirs was.

**The design:**

- **A commit is not a release.** `raft_kv/version.py` ends in `.dev0` in every commit but a release's own.
- **`--version`** says the formats and kind of backup that it opens, and the protocol, from the constants themselves. It needs no server, so it can be asked of a version before that is put back. `status` says the other half, the format each server's directory is in.
- **`python/CHANGELOG.md`** is in the sdist. Each version begins with those same words, and a test compares them, so raising `FORMAT`, `HELLO_VERSION`, `TLS_VERSION` or the backup's `VERSION` fails until the changelog says so.
- **The support statement** is in `python/README.md`, "Versions and support". It promises little: directories and backups of every earlier release open; an upgrade in place from the minor release before, not across two; fixes in the next release only.
- **Earlier files:** each package in `tests/fixtures` writes directories, with a vote, a promise, sessions with and without owners, and addresses in the log and in the snapshot, and backups of them, and says what it reads back. This version must read the
  same, and leave the format as it was.
- **A release keeps itself tested.** The tests take whatever packages are in `tests/fixtures` (`tests/earlier.py`), so there is no list to forget. They fail if a release has none, or if one is not the release it is named after. After a release the next
  version begins as a patch, and a patch may open and speak only what the version before it does: whoever raises a format has to make it a minor.

**What it does not cover:**

- Whether a change breaks a caller is for whoever makes it to see: no tool compares the calls of two versions.
- Rolls between versions with TLS or leases on, and `PEERS`, `HEARD` and `OLD` files written by older versions, are not tested. (Fixed since, for TLS and leases: "Upgrades with TLS and leases".)
- `fcd25bc`, `b87b8c0` and `671fa38` say `0.1.0` in `status`, as the release will. The README says so.
- Every package kept adds a roll of about 3 s to the tests, and 150 kB.
- The TypeScript package is private and has no releases. It stays `0.1.0`.

**Tests:** `test_version.py` (6), and one in `test_admin.py`. A release was rehearsed in a scratch clone by the README's steps: 0.1.0, then 0.1.1 with its package, which rolls from 0.1.0 and back. With the package forgotten or empty, or with a patch that raises the
format, the tests fail.

**Review.** One, independent. It walked through the release steps as first written, and they did not work, which changed the design:

- The roll expected every older version to say no version in `status`, so it would have failed at the first release. It now expects what the package says.
- An empty package passed, and the documented command, run from `python/`, writes one. Two lists in the tests had to be extended by hand, and nothing told whoever forgot. There are no lists now, and the packages are read.
- There was no way to make a patch, a patch that raised the format passed, and the release would have been tagged before its own CI had run.
- The README would have said in the release that there are no releases.
- `--version` answered half of whether a version can be put back: `status` says the format since.
- The notes on upgrades did not send anyone with TLS on to the one that needs every server stopped.
- Of 14 bugs that it planted, 5 lived. A backup with owned sessions refused, the changelog left out of the sdist, a version of its own in `pyproject.toml`, and a changelog without "Upgrading" each fail a test now. The last, the kind of backup written as a number, is no fault while it is 1.

**Mutants:** 24 in Python, all caught.

**In CI,** on `991e2db` (run 51695750925, macOS 3.15), the roll of "A rolling upgrade" failed once: it asked for more than 100 operations of the clients while it lasted, and a slow machine did 84. With clients that wait 0.05 or 0.1 s between operations it failed here every
time (19 to 41). It now waits for 35 around the replacement of each server, and for every server's snapshot, however long they take.

## An operations guide

Dated 2026-12-24; the second piece of phase 6 of `PRODUCTION_PLAN.md`.

**Measured on `c782b20`.** The README says what each part does; nothing said what to do, in order. It had no whole server program (the example stops at `start()`: no signals, no log, no exit codes), no service file and no alerts. The first draft of the guide, written from the README and the code by
someone who knew both, was wrong wherever it had not been run: the review of it alone has sixteen findings. A guide that nobody runs would have been worth little.

**The design:**

- **`python/OPERATIONS.md`** follows one example, three servers with TLS, from the CA to a restored cluster, and is in the sdist. It holds the files in full.
- **The test takes the files and the commands from the page** and runs them against real server processes. A command that the test does not run fails it. Each "machine" is a directory and a port range, and the administrator has one of their own, so a command typed where its files are not fails.
- **Exit codes.** A server that did not start exits 1 and systemd tries it again every 5 s: whatever kept it from it (a file it cannot read, a clock, a port, a mount) it comes up once that is put right. One that ran and stopped for a fault exits 3 and stays down until somebody has looked.
- **Longer election timeouts** than the library's, 500 to 1000 ms. With 150 to 300, on a loaded machine, leaders changed in the middle of the steps.
- **`tests.mutate` plants errors in the page too,** which is no program to compile.

**What running it showed, before the review:**

- An alert on `raft_peer_silent_seconds` alone fires on a healthy cluster once the leader has changed, as servers that follow do not talk to each other, and for ever for a removed server.
- `add` and `remove` pasted together removed the old server though the new one had been refused.

**Review.** One, independent, with real processes. It found that two pieces of advice lost confirmed writes, and that the test had hidden what does not work on a real machine. It changed the design:

- **`VotersMismatch`:** "correct it, and start again what stopped" brought back a server that had led by itself, and its writes replaced a confirmed one, in silence. It is to be replaced now, and the test does that and finds the confirmed write. The README said the same as the draft, and is corrected.
- **Restoring:** what a survivor has is *not* always newer than a backup. One restarted without a majority knows only its last snapshot to be confirmed: here entry 32, of 62 confirmed, with a backup at 42. The guide says to compare, and not to restart it first.
- On the old machines `restore` and `init` refuse a directory in use. The test moved it away by itself; the guide does now.
- The commands gave no users, owners or modes, and one waited for ever on a machine without the administrator's certificate. The test had put that on every machine.
- `ServerNotHeard` missed a server that this leader had never heard, and the alert on a nearly full table of sessions fires for ever on a healthy cluster, as a full one makes room. It goes by refused sessions now.
- A new machine let in the clients that had been shut out, as it had an empty `revoked`.
- A reload in the first 0.1 s of a start killed the server, and systemd takes that for a clean end (by its manual).
- A mistake in the settings gave a traceback, and a certificate not valid yet kept the server down though the clock was put right.
- The backup moved the leader for any failure, not only when it had to.
- Of the 12 errors that it planted, 10 lived. Of its kinds, those in the service file, the owners, the exit codes, the alerts and the backup's failure are caught now. Those in the prose are not.

**Then the test, made stricter, found one more:** with a server down and the others restarted since, `add` with an address is refused, as the leader has not heard the dead voter say that it takes addresses. The guide says to `remove` a dead server first now, which needs no more servers up than before; one that still runs is
removed after the `add`. Both ways are tested.

**What it does not cover:**

- systemd, `sudo`, real users, the installing of Python, Linux itself by hand, and the rules inside Prometheus. The page says so at its top. The stand-ins check what they are asked for, not what it does.
- The prose and most of the table of symptoms. Four rows were tried by the reviewer or are in the test (`DiskFull`, `OldDirectory`, `VotersMismatch`, `not started`); a hung disk, `SessionLimit`, `OverRate` and leaders that change often were not.
- Clusters of five, and old servers that come back after a restore.

**Tests:** `test_operations.py` (3, about 60 s together), and one in `test_mutate.py`. 16 of 16 runs passed with four at a time on both Pythons.

**Mutants:** 21 in Python, 20 of them errors in the page, all caught.

## A threat model

Dated 2026-12-25; the third piece of phase 6 of `PRODUCTION_PLAN.md`.

**Measured on `b84f1eb`.** What a hostile client, a stranger on the network or another user of the machine can do was spread over a dozen sections here, and nothing said it to whoever runs a cluster. Three things were found by trying what the page was to claim, the last by the review of the fix for the first:

- **Any client could stop a cluster for good,** if the application did not check what it was sent. `{"add": 1e308}` twice, to the counter that the operations guide has people copy, makes its sum infinite: JSON has no word for it. `9 * 10**4299` twice makes a number that
  Python does not write as text. Three servers with TLS and an ordinary certificate: at the first snapshot, 31 commands on, two of three stopped with a `ValueError`, and again within 4 s of each restart, as the log has the commands in it. 4 of 4 runs, on 3.11 and 3.15. The docstring of
  `StateMachine` had said that such data "stops the server, at every replica's next snapshot", as a rule for whoever writes one, and nobody had asked who could bring it about.
- **So could a client of an application that did check.** An `apply()` that refuses as it is told to, by raising before it changes anything, may put the number in the exception: `raise ValueError("too much", n)`, or a `KeyError` of a dict. If `n` has more than 4,300 digits, `str()` of the exception raises
  too, and that ended the server. One command, two of three servers stopped, and again after a restart (3.11). It is as old as sessions.
- **Every user of the machine could read the data,** and hold the lock that a server needs to start: directories were made 0755 and files 0644.

**The design:**

- **`python/THREAT_MODEL.md`** has who is trusted with what, what is defended against, what is only slowed, and what is not defended against. Each defence names the test that tries it, and a test checks that they exist. It is in the sdist.
- **A server that cannot take a snapshot goes on without it.** What would have stopped it stops the same on every server and after every restart, so stopping protects nothing: the state in memory is as good as it was, and so is the log. The price is a log that is not cut.
  - `Host.snapshot()` may give nothing (`undefined`; `NO_SNAPSHOT` in Python, as `None` is a state). The node asks before it cuts anything, and then changes nothing. This is in both languages. The recordings replay as before.
  - The server looks at what it is given as the storage will: `storage.snapshot_copy` writes it and reads it back, to the depth that a checkpoint leaves it. After the node has cut its log would be too late. (Since "Snapshots that do not stop writes" it is `encode_snapshot`, which keeps what it wrote rather than read it back.) It also refuses more than 1 GiB, as a checkpoint past 2 GiB would be written and never read back (known from the code, not tried).
  - It says so: `snapshot_failed` at ERROR, `raft_snapshot_failing`, and an alert and a row in the guide. It tries again after 60 s, whether or not anything is applied, as trying holds the event loop; one that is asked for is tried at once, and refused with the reason.
  - An `apply()` that raises after it changed something, or whose result cannot be written, is as before: the change stays, on every server.
- **An exception's text is made in one place,** `session.error_text`, which cannot raise: for a refused command, a failed query and a failed snapshot.
- **The example programs check a command** before they change anything, in the guide and in the README.
- **Files are 0600 and directories 0700.** A directory that is there keeps the rights that it has, as an operator may have chosen them.

**Cost:** a snapshot of 300,000 keys takes 0.56 s to copy, from 0.48, on 3.11, and 0.29 from 0.21 on 3.15.

**The review of the page,** independent, with some hundred attacks, found the first of the two above, by trying "to crash a server with what it sends". It found no way to pass as a server, to use another's session or to get the servers' own entries into the log. And it found the page wrong in these, all corrected:

- The metrics' port, without a certificate, took a cluster from 1,816 writes a second to 256 (64 connections). (Fixed since: "The metrics page is asked no more often than it can bear".)
- A share of the turns for each name is not the default.
- A clock ends no session by itself; a full table does.
- `authorize` is not asked about sessions, so a client that may do nothing can still open its share and learn who leads. An administrator can stop the service.
- Rights on files do not reach directories made before.
- Not on the page at all: a backup that somebody changed, metrics in the clear, open connections that outlive their certificate, swap and core dumps, keys that others can read.
- Of the errors that it planted, six lived in the test that the page named, and were caught by others. An expired certificate from a client's side has its own test now, and the removed server's entry is seen to be applied.

**The review of the fix,** also independent, found that the class was not closed. Every finding was reproduced or read at its source, and is fixed:

- The second hole above, and the same fault in the new code: a `snapshot()` that raises with such a number in the exception stopped the server inside the handler that was to keep it going.
- `admin snapshot` of a server that cannot asked again every 0.2 s until its timeout, 45 times in 15 s, each one holding the event loop. The refusal has a class of its own now, `SnapshotFailed`, and is passed on at once.
- "Tries again after 60 s" was true only if another entry was applied. On a quiet cluster the alert went on after the state was right.
- On 3.11 an `apply()` that raised `StopIteration` for a `propose()` in the same process stopped that server, as a future does not take one. It is `CommandFailed` now.
- Not on the page: a client can fill the state and the disk, and what a `snapshot()` raises goes to the log. The limit of 1 GiB was not in the README.

**What it does not cover:**

- A log that grows for as long as nobody puts the state right: it ends as a full disk does.
- A state between 1 and 2 GiB, which was snapshotted before, is not any more.
- On 3.11 a `read()` in the same process that raises `StopIteration` stops the server, as before. (Fixed since: "What the program raises reaches who asked".)
- How often the metrics are asked for. It is on the page, not limited. (Fixed since: "The metrics page is asked no more often than it can bear".)
- Nobody outside the project has looked at it (phase 7), and there is no address for reports (decision 3).

**Tests:** `test_threats.py` (18), and one each in `test_node_paths.py`, `test_storage.py` and `test/snapshots.test.ts`; `test_operations.py` sends the example what it must refuse. **Mutants:** 38 in Python and 2 in TypeScript, all caught.

**An older test, seen to fail once in the full run:** `test_apply_slices.py` makes a server that is alone a follower by hand, and its election timer made it the leader again before the last check. With a second's wait there the parent fails 3 of 3 times, and 0 of 3 with the timers stopped, as the test does now.

## A site

Dated 2026-12-25. The operator asked for `raft.casazium.com`, with the guides and the visualizer, deployed by Coolify from this repository.

**The design:**

- **One copy of each guide.** `scripts/build-site.ts` renders `python/README.md`, `OPERATIONS.md`, `THREAT_MODEL.md` and `CHANGELOG.md`; the program on the first page is the README's, the version is `raft_kv/version.py`'s, and the seeds that it links to are
  those of `viz/app.js`. So an edit of any of them is an edit of the site at its next build.
- **A renderer of our own** (`scripts/markdown.ts`), of what the guides use and no more. A package would be the first dependency outside the types and the compiler. All text is escaped, and only `http`, `https`, `mailto` and relative addresses become links.
- **The names of files are links:** `README.md` with a section's name after it goes to that section. A test follows every link inside the site, so a section that is renamed is found there.
- **The picture on the first page is a run of the simulator,** seed 28 of the default profile: the leader crashes, another is elected, the first returns. The build stops if that seed no longer shows it.
- **Nothing is asked of another host:** no fonts, scripts or counters, and the visualizer runs in the page. (Since then it has fonts, its own copies: "The site in casazium.com's look".)
- **`site/Dockerfile`** builds it with Node and serves it with Caddy, as `nobody`, over plain HTTP on port 80: the certificate is the proxy's in front of it. The builder is given only what the site is made from (`Dockerfile.dockerignore`). A content policy, on error pages too, forbids all but the pages' own.

**What it does not cover:** the container is not built in CI, and was tried on one machine, not in Coolify. The site shows `main`, not a release. The policy allows inline scripts, which the pages are made of. A guide that uses Markdown the renderer does not know shows it as text, which a test looks for in part.

**Review.** One independent review, in its own copy. It compared the four guides with what pandoc makes of them and found no difference but the newline at a fence's end; 400,000 made-up inputs gave no markup that should not be there; and nothing outside the site could be fetched. But:

| found | now |
| --- | --- |
| the first page said that every planted bug stops the replay where it is caught, that a leader had answered with old data, and that a listing with a server and a client in it was the whole program | one is found at the end, from the clients' history; the leader had not asked whether it still leads, and only a no-op was newer; the page links to the program in the operations guide |
| error pages had none of the headers | the same as the others |
| of 19 errors that it planted, 15 lived: rows, columns and lines of the guides lost, links to the demo without their bug, a script that does not parse | each word and each line of code is compared with the source, and each link with the visualizer's list |
| a link with a control character before `javascript:` was made | none is |
| on a phone three of the bar's seven links were out of sight, with no sign of it | the bar wraps |

**Tests:** `test/site.test.ts` (14). **Mutants:** 32 in TypeScript, all caught; the copies that `scripts/mutate.ts` makes now have the site's sources too.

## Snapshots that do not stop writes

*2026-12-25, on top of `5ddcd2e`. Both languages for the node, Python for the server.*

**The problem.** "Backup and restore" left this open: a leader that snapshots a large state by itself stops for as long as that takes, and then has no log left for those that are behind. Three server processes, 16 clients that write without a
pause, 3.11, election timeouts of 300 to 600 ms, snapshots made frequent by a small `snapshot_expansion` (0.1 and 0.04). "Stopped" is the sum of the gaps over 0.1 s between answers. Three runs each, of 15 s before and 12 s now:

| state | | stopped | longest gap | elections | whole snapshots sent | writes a second |
| --- | --- | --- | --- | --- | --- | --- |
| 400,000 keys (38 MB) | before | 4.3, 4.5, 5.3 s | 0.59, 0.57, 1.63 s | 8, 6, 9 | 1, 3, 5 | 5.0, 4.3, 3.7 thousand |
| | now | 0.4, 0.5, 0.5 s | 0.15, 0.21, 0.16 s | the first, and one for each of 8, 9, 7 hand-overs | 0 | 7.7, 7.7, 7.6 thousand |
| 1,000,000 keys (96 MB) | before | 22, 38, 20 s, past the end of the 15 | 4.5, 8.0, 6.1 s | 13, 16, 13 | 20, 38, 19 | 0.1, 1.6, 1.7 thousand |
| | now | 1.2, 1.8, 1.6 s | 0.41, 0.66, 0.46 s | the first, for 8, 6, 6 hand-overs, and 0, 2, 1 others | 0 | 7.1, 6.8, 6.8 thousand |

At a million keys one snapshot takes longer than the shortest election timeout, so a hand-over cannot always spare an election: in 10 more runs there were 0 to 2 besides, and never a whole snapshot sent.

**Two causes, and each makes the other worse.**

- *A snapshot cut the whole log.* A server that lacked one entry was then sent the whole state, which it had. So was one that a new leader had not heard from: silent for a heartbeat, it was sent what follows the last entry it was known to have, which was none.
- *A snapshot held the event loop.* The state was encoded, read back (to see that it can be), and encoded again for the disk: 0.81 and 0.36 s of a million keys on 3.11. The leader lost its office, the next had to send the state, and then took a snapshot of its own, as all servers come to theirs at about the same entry.

**What changed in the node:**

- `trailingEntries` (`trailing_entries`): that many of the last entries that a server's own snapshot cuts are kept in memory, and sent to a server that lacks no more. 0 by default, and then a node does what it did, to the byte: 60 seeds of each of the 10 older profiles, and all recordings.
  - Only from the log that this snapshot cuts, so what is kept is never more than the log just was. They are not stored, and gone after a snapshot from a leader, which need not follow on from them.
- A new leader that has not heard from a server sends it the first of what was kept, not the snapshot, for two election timeouts. The server may only be busy, with its own snapshot, for which it has just handed over. If it lacks more it says so, and gets the snapshot.
  - *Not for ever.* A first version had no limit, and 403 of 4,000 simulated runs never settled: a server that has matched its leader holds a request that comes before its turn and says nothing, until what goes before it comes ("A new leader's first requests"). If the leader has not heard that it matched, both wait. With the limit, and only for a server never heard from, 0 of 4,000.

**What changed in the server:**

- **The state is encoded once.** `encode_snapshot` gives the text (`types.Encoded`), and the checkpoint and what a leader sends are made of it. A checkpoint is the same to the byte. It is not read back: what `_dumps` takes can be read, which the depth and size limits see to.
- **A leader has another lead first.** When a snapshot is due that would take over half of what a leader can be silent for (the shortest election timeout less a heartbeat), it asks the server that holds the most, of those last heard at about the same time, and takes the snapshot once that one leads. So writes wait for a hand-over, mostly under 0.1 s, not for the snapshot.
  - It asks once, and waits for two election timeouts, in which a transfer that someone else began may end first. If nobody took over it takes the snapshot all the same. At once if there is nobody to ask, if a new server is being caught up (which a hand-over would end), after one that failed, or if it was asked for.
  - A new leader waits before it does the same, for an election timeout or twice what a snapshot takes: the last leader is likely to be at its own just then.
  - How long one takes is what the last one took. Before the first since a start it is taken to be 100 MB/s of the checkpoint. (That was the time on the event loop alone. Since "A leader whose disk is slow has another lead before a snapshot" the disk's counts too.)
- **Not all at once.** Where snapshots are slow each is due at 75 to 100% of `snapshot_expansion`, at random, as two of three servers at it at the same time commit nothing. (Since "Slow snapshots take turns" the leader says when.)
- **It keeps about as many bytes of entries as the snapshot has:** past that the snapshot is the less to send.
- `handing_over` in the log says when, and to whom.

**Rejected:**

- *Encoding in a thread or a forked process.* A thread holds the interpreter's lock while it encodes. A fork of a process with threads (syncs run in them) is not safe, and doubles the memory as it is written to.
- *Encoding a slice at a time.* The state machine may change what it gave with the next entry.
- *Keeping entries over several snapshots.* Then what a server holds has no bound but a setting.
- *A fixed share for each server,* rather than a random one: they drift, and meet again after a snapshot is sent.

**Not covered:**

- **The hand-over itself, and followers that stall.** Writes still paused for up to 0.86 s with a million keys at 300 ms: two servers at a snapshot at the same time, or a leader's first after a start, which is only guessed at.
- **A state that has grown a lot since the last snapshot,** up to 5 times with `snapshot_expansion=4`. Slow is what the last one was, so the first that is slow is taken by the leader, and by all servers at about the same entry: up to 0.23 s for
  56 MB after one of 11 MB, 2 of 4 runs, and one lost office. Once for each such step. To count the log as growth would have a state that is only overwritten change its leader for snapshots that take 0.03 s.
- **A server that is heard but cannot take over** costs up to one election timeout without writes, and then the snapshot's.
- **One server alone, or with no other that answers,** stops for as long as a snapshot takes, as before. So does a leader that is asked for one (0.43 to 0.45 s with a million keys, from 1.17 to 1.22 s before, 3 runs of each), and a server that is sent one, which reads, writes and restores it in one go. (Fixed since, in part: the last of these stops for about a third as long, "A snapshot received is read once".)
- **`snapshot_expansion=None`** keeps its threshold exactly, so servers come to theirs at the same entry.
- **`propose()` on the leader** ends in `NotLeader` more often with a large state. The client goes on by itself.

**Review.** One independent review, in its own copy. In the node it found no fault: 20,000 simulated runs of its own in 10 configurations broke no rule and all settled, and 120 recordings of them replayed in Python to the byte. In the server and the tests it did:

| found | then | now |
| --- | --- | --- |
| commands of 0.12 s hold the event loop, so that no server had been heard "just now", and the leader took the snapshot itself | 3 of 3 runs; with processes 6 of 12 and 7 of 15 snapshots | 0 of 3; 0 of 12 |
| a snapshot due during someone's transfer to a dead server: nobody was asked after that failed | the leader took it, 3 of 3 | a follower did, 3 of 3 |
| at least 64 entries were kept, however large | 16 MB beside a checkpoint of 0.5 MB | as many bytes as the snapshot |
| entries kept past a snapshot that leaves the end of the log go out under wrong indexes: the code was right, and no test would have noticed otherwise | the mutant lived, in both languages | caught |
| `test_a_lagging_follower_gets_one_snapshot_per_interval_not_one_per_heartbeat` failed, as a new leader now asks first | 20 of 24 | it lets that time pass: 0 of 60 |

11 of the 41 bugs it planted lived; those that change what a server does have tests now. It also saw that `encode_snapshot` tells the format from plain dicts and lists only, which is what the server gives it; its docstring says so.

*Tried and dropped:* not to ask a server that is silent until half the time is gone, as it may be at its own snapshot. Five runs each at a million keys were no better, and with slow commands the leader took 2 of 12 snapshots again.

**Tests:** `test_big_snapshots.py` (30), 10 in `test/snapshots.test.ts`, a row in each `config` test, and a simulator profile, `kept`, with a recording replayed in Python. 4,000 seeds of it broke no rule and all settled.

**Mutants:** 65 in Python and 20 in TypeScript, all caught. Older ones whose code moved were re-anchored, with the same intent and tests.

## The site in casazium.com's look

Dated 2026-12-25. The operator asked, through their casazium.com session, that `raft.casazium.com` match casazium.com and say "by Casazium" in its bar.

**The design:**

- **`site/shell.css` is what every page has, the demo too:** the fonts, the colors, the bar and the footer. The bar's styles were in two places before. The values are those of casazium.com's `shared/styles/shell.css`, copied: the two repositories share no build, so a change there is made here by hand.
- **One theme, light,** as casazium.com has. `site/style.css` has the first page and the guides: ink on paper, one full-strength rule under each section's name, code on ink.
- **The demo** takes the site's ground, type and corners from `site/demo.css`, laid over the visualizer's own styles, and its light theme. The colors of states and messages stay, as they mean something. `npm run viz` is as it was, dark theme included.
- **In the picture on the first page** green is still the leader and red a crash. A server that is down is no longer yellow.
- **The fonts are IBM Plex, served from here** (`site/fonts`, casazium.com's own files, with their licence, OFL 1.1), so still nothing is asked of another host. The content policy allows fonts from the site alone. They may be kept for a week, all else is asked for again each time.
- **The icon in the browser's tab is casazium.com's,** its own three files (`favicon.svg`, `favicon.ico`, `apple-touch-icon.png`), as the operator asked after the first version had one of its own.

**What differs from casazium.com:** the first page has the picture beside its title; the bar has six links and wraps under the name below 780 px, not 600; there is no logo in the bar; a narrow screen has a guide's list of contents above its title; and the small print of the footer is lighter, to be read more easily.

**What it does not cover:** nothing notices when casazium.com changes its look or its icon. How it looks was seen by eye, at 375 and 1,280 px in one browser.

The demo keeps the amber of a candidate, which is a state's color.

**Review.** One independent review, in its own copy. The measures, the links, the fonts under the content policy, the headers, 17 widths from 320 to 1,600 px and a system in dark mode were as they should be, and `npm run viz` makes the same page to the byte. But:

| found | now |
| --- | --- |
| the demo's bar stays in place now, and what had the focus could be under it | what gets the focus is kept clear of the bar on every page |
| of 14 errors that it planted, 13 lived: another ground or column, a stylesheet not linked, a dark theme, a weight with another's file, no outline, fonts not kept | the values, the links between pages and stylesheets, and the caching are tested; what it looks like is still for the eye |
| 56 px above the title on a phone, not 96, and a bar that nothing shows through | both as casazium.com has them |
| the corners of a button changed as it got the focus; the outline was cut off in the list of contents (as before); the demo's green verdict had a contrast of 3.3 to 1 (as before) | they do not; it is whole; a darker green |

The icon came later, with a short review of its own: it worked, but a blank or cut icon, or a link with the wrong type, would have passed. The files are now compared by their hashes, and the links whole.

**Tests:** 1 new in `test/site.test.ts` (15), and the others know the new links and files. **Mutants:** 24 in TypeScript, all caught; three of "A site" were re-anchored.

## A certificate that ends is told of

Dated 2026-12-25. "TLS and who is who" left it open: a certificate that expires ends no connection that is open, no new one can be made, and nothing warned. The guide had the operator run `openssl` every day on each machine instead.

**Measured** on the parent commit: three servers whose certificates ended 14 s after they were made, with a client. After the end `health()` was well, no metric and no line of the log had said a word, before or after, and the open client was served; a new client was
not, by any server. The first trace was a `refused a connection` at the servers, once somebody had failed. With the change, each server warned as it started, and said so again as an ERROR in the second it ended.

**The design:**

- **`Keys.endings`** has, for each file of a server (`cert`, `ca`, `client_ca`), the certificate in it that ends first, read with the files: at the start and by `reload_tls()`. In `cert` that is its own or one of the chain sent with it. A CA already over
  as the files were read does not count while another in that file is not: it may be left from a change of CA, and nothing would end the warning but taking it out.
- **To look can refuse no file.** OpenSSL takes certificates that Python cannot read. Each is read by itself, and `certificate_untold` says once that there is one whose end is not known: one that cannot be read, or one in a CA file that is no CA.
- **It is due** 30 days before, or in the last third of its life if that is less, so that certificates that live for a day and are renewed by a program do not warn all day.
- **The log:** `certificate_ends` (WARNING) once it is due, again each day, and as the files are read again; `certificate_ended` (ERROR) from the second it is over. Looked for on the tick of 0.1 s that the events have anyway.
- **`raft_certificate_left_seconds{file=...}`** is there with TLS, unless it cannot be told, and less than 0 after the end. Seconds left, not a date, as it is this server's clock that OpenSSL goes by.
- **`status`** has `certificates`, and the command prints a line for each that is due. It does not change the exit code: the procedures wait for a 0, and must not wait for 30 days. A server from before it says none; what makes no sense is refused as for the other fields.
- **Health is as it was.** Open connections go on, so a server whose certificate is over is of use, and as all of them tend to end on the same day, to be not ready would take the whole cluster from its clients.
- **The guide** has two alerts, 30 days and 3 days before, in place of the daily command on the servers.

**What it does not cover:** the certificates of clients and administrators, which a server sees but does not tell of; the guide keeps the daily command for those. (Fixed since: "A client's certificate that ends is told of".) Another server's: each tells of its own. A CA is given 30 days as well, though to change it takes longer. Of two CAs in a file that both
end soon, the second is told of only once the files are read again. A CA renewed with the same name and key makes the old one in its file no loss, and the warning says so but comes. The alerts' numbers are for certificates of a year.

**Review.** One independent review, in its own copy. The dates, the daily rhythm, old and new servers and administrators together, and hostile answers were as they should be. But:

| found | then | now |
| --- | --- | --- |
| a CA in a file with a byte that is no UTF-8, or a date that Python cannot read, stopped a server from starting and from `reload_tls()`, though nothing else needed it | 20 of the 59 odd files that the parent commit took were refused | each is read by itself; the server starts, and says what it cannot tell |
| a fault in the new code would have held back other events for good, as it ran before they are flushed | planted, 1 of 1 | it is caught by itself |
| a client's certificate that is its own CA, and a chain followed by a block that cannot be read, were passed over in silence | no metric and no word | `certificate_untold` |
| "replace the file", said of a CA | would shut out whoever has a certificate of the old one | the new one goes in beside it first |
| the guide's alerts were seen not to fire, and never to fire | | a certificate of 20 days sets off one, one of 2 days both, and one of a year neither |

11 of the 23 errors that it planted lived. Two were trivial, one was no error, and for one the limit on how often each file is told of is simply not tested; the others have tests now.

**Tests:** `test_certificate_ends.py` (20), the guide's alerts in `test_operations.py`, and the two lists of all metrics. **Mutants:** 57, all caught. Two older ones, whose code moved, were re-anchored.

## A disk that fills is told of

Dated 2026-12-26. "A full disk" left it open: a server whose disk fills stops, and nothing warned before. The guide had the operator watch the free space instead.

**Measured** on the parent commit: three servers, one with its directory on a real APFS volume of 60 MB, and writes of 20 kB. It stopped after 18 s and 2,453 writes, with `health()` well to the last, and no metric or line of the log about the disk. 11.7 MB were still
free shortly before: what did not fit was the next snapshot, which is written beside the last one and the log. With the change, in a run of 14.5 s, it warned after 6.2 s, and again after 12.2 s with half of the rest gone.

**The design:**

- **What is enough** goes by what the server holds, not by a share of the disk: room for two snapshots as large as the last one and the log together, when the log is at its longest, and until then for what it has yet to grow by. For the two snapshots it is at the least 1 GiB, or a tenth of a disk on
  which that is less. How long the log gets is taken from the time before the last snapshot, or from now if that is more. (`Room` in `raft_kv.storage`)
- **A thread of its own asks,** once a second, that nothing waits for: `statvfs` on a disk that hangs does not return. It is not asked again until it has answered, nor while a snapshot is being written, whose files stand beside those about to go. The answer and what is wanted are kept together.
- **The log:** `disk_filling` (WARNING) once there is less, again when half of what was left is gone, and once a day. It is over only when there is twice as much as wanted, or whatever else writes to that disk would have it said again and again. `disk_untold` (WARNING), once, where it cannot be told (an
  error, or a file system that says 0 of all): then there are no metrics, and the server writes on.
- **Metrics:** `raft_disk_free_bytes`, `raft_disk_wanted_bytes` and `raft_disk_size_bytes`, so that the guide's alert, `DiskFilling`, is one comparison with no number of its own.
- **`status`** has `disk`, and the command prints a line when there is too little. Neither its exit code nor health changes, for the reasons in "A certificate that ends is told of": the servers hold the same, so all would leave their clients at once, days before anything is wrong.

**What it does not cover:** how fast it fills: something else that writes 1 GiB within a second is told of too late. A follower sent a snapshot far larger than what it holds, such as a new server on a small disk: it knows of it as it comes. (Measured since: one empty, with 79 MB free, was sent 91 MB. From the first piece until it stopped, saying that its disk is full, was 0.7 s, too short for a warning to be of use.) A user's quota, where the file system does not count it as space, and
a disk with no more names to give (inodes). A state that is overwritten and not added to makes snapshots smaller than allowed for, so that a disk of under some sixteen times the state is told of though it would do. While a disk does not answer, what it said last stands. On macOS Python 3.11 counts the blocks in 32 bits, so a disk over 16 TiB seems smaller than
it is. The disk of a backup. The server does nothing about it but tell.

**Review.** One independent review, in its own copy, with real volumes. It confirmed the warning before a real full disk, and that old and new servers and administrators go together. It changed the design:

| found | then | now |
| --- | --- | --- |
| the disk's thread asked, and `stop()` waits for that thread: with a disk that hangs, an idle server did not stop. Without that thread the event loop was held | not back in 4 s; held 12 s (parent: 0 s, both) | 0 s, both |
| each snapshot gives the log's room back, so on a disk of 12 or 14 times the state the alert came and went with each | 21 times in 11 snapshots | once, or not at all |
| the guide's "four times its size": the directory alone comes to five times the state | would fill | sixteen, or 20 GB, for what `raft_checkpoint_bytes` says |
| the line in the log named the log as it is, not as it was counted | "the log, of 24 bytes" | what it comes to |
| where the room cannot be told nothing said so | silence | `disk_untold` |
| a larger snapshot from the leader, quotas and disks over 16 TiB | not said | said above |

5 of the 20 errors that it planted lived. One was trivial and one made no difference; the other three have tests now.

**Tests:** `test_disk_filling.py` (21), the guide's alert in `test_operations.py`, and the two lists of all metrics. **Mutants:** 78, all caught. An older one, whose code moved, was re-anchored.

## The guide, for who has not read it before

Dated 2026-12-26. The operator asked whether `pip install dist/raft_kv-*.whl` installs anything, and then whether the guide is clear and accurate. The command needs a wheel that nothing before it made. The rest was read whole, and its defaults and limits compared with the code.

- **One thing was not so:** that a `snapshot()` nested deeper than 508 levels stops every replica. Tried with 509: the server goes on, takes none and says so, as since "A threat model", and as the guide said elsewhere.
- **The example** compared a number before it looked whether it was one. That changed nothing in the state, but it is what others copy.
- **It begins with what it is,** how to install it, and a program to try on one machine. What `Server` does was one list of 23 points and is under nine headings. What matters only to clusters from commits before the first release has a section of its own, and the node without a server, and the commands to work on it, come last.
- **What it does not cover:** the figures in it that were measured were not measured again. Of the examples only the one to try is run by a test.

**Tests:** `test_guide.py` takes that program out of the guide and runs it twice, the second time on the data of the first. It is skipped where the guide is not beside the tests, as when CI tries the installed wheel: its first push failed there. No mutants, as no code changed, and no independent review. The site's own tests hold for the page.

## A client's certificate that ends is told of

Dated 2026-12-26. "A certificate that ends is told of" left out those of clients and administrators. A server has them on every connection, and looked at the name and the number alone.

**Measured** on the parent commit: three servers, a client and an administrator whose certificates ended 14 s after they were made. Until then no line of the log, no metric and nothing in `status` said so. After it the open client was served, a new connection was refused by all three, and what their logs
had was "certificate has expired" and an address, as TLS does not say whose. With the change the log had both names within 10 s, `status` at once, and the metric the seconds left.

**The design:**

- **A server remembers what it was shown** (`tls.Certificates`), by name and serial: when it ends, how many connections it has, and when the last ended. Only of clients that were taken.
- **It forgets one** 25 hours after its last connection, so that a program that runs daily stays known, or after as long as the certificate lives, if that is less. And once `reload_tls()` finds it revoked, by name or serial. That the client came with a newer one does not count: several programs may share a name, and a client that
  renewed may from then on talk to another server alone, so a server can never know that one is out of use. So a renewed one is told of for another day, unless the old one is revoked by its serial, which the log says. That also closes a connection made with it, and the client makes another.
- **1,000 at most,** those that end first. Only the CA makes new names, but it may make many.
- **The log:** `client_certificate_ends` once it is due by the same rule as a server's (30 days, or the last third of its life), each day, and `client_certificate_ended`. Both are warnings: nothing is wrong with the servers, and the client may be gone for good. They are looked for every 10 s, ten at most each time and the
  rest the next, those that end first before others. `say()` would have dropped some, as it does with what repeats, and each here is another client's.
- **`raft_client_certificate_left_seconds`** is one number, of the first to end. Clients' names stay out of the metrics, which anybody on that network can read.
- **`status`** names the 20 of each server that end first, if due, and the command shows each once with the servers that saw it. An administrator who asks has just connected, and so sees their own there, unless 20 others end sooner. The exit code is as it was.
- **The guide** has an alert, and keeps the daily `openssl` for certificates that are seldom used.

**What it does not cover:** one that connects less than daily is told of only around its connections, if they fall in its last 30 days. A server that restarted knows nobody until they connect. Which client it was that came with one that is over: TLS refuses it without a name. The client itself says nothing of its own.
Where each job has a certificate and a name of its own that lives for an hour, those that end first are nearly always theirs, in the metric, among the 20 and among the 1,000. A certificate whose dates Python cannot read, such as one that began before the year 1, is let in and not told of.

**Review.** One independent review, in its own copy. Connections were counted as they should be on real servers, at the limits, on revoking and at a stop, and with 1,000 remembered a connection costs 40 µs more and a look 0.4 ms. It changed the design:

| found | then | now |
| --- | --- | --- |
| a newer certificate had the older one of that name forgotten, unless it was in use at that moment. Two programs of one name, one renewed, in turn | told 60 times in an hour | once a day |
| the same, the old one daily and the new one busy | never told of, and shut out without a word | told each day |
| the guide said that the alert ends as the client connects with its new certificate; the other servers that had seen the old one went on for a day | false | the guide says a day, and how to end it at once |
| the same serial from two CAs was one certificate, with the dates of the first | 5 days hidden behind 400 | two |
| 1,000 certificates that lived for an hour, over and not in use, kept a client with 5 days left from being remembered | for 25 h | for an hour |
| the count of connections could drift once there were 1,000 | 0 with 2 open | each connection holds what it counts for |

12 of the 20 errors that it planted lived; those that change what is said have tests now.

**Tests:** `test_client_certificates.py` (18), the guide's alert in `test_operations.py`, and the lists of all metrics. **Mutants:** 67, all caught. Seven older ones, whose code moved or was there twice, were re-anchored.

## The metrics page is asked no more often than it can bear

Dated 2026-12-26. The metrics' port has no certificate, and "What a server reports" and the threat model left open that nothing limited how often it was asked.

**Measured,** three servers on this Mac, 16 clients writing, and one program with 64 connections at the leader's port. Writes a second without it and with it, over 4 s:

| it | before (three runs) | now (two runs) |
| --- | --- | --- |
| asks for `/metrics` | 8,834–9,159 to 1,472–1,512 | 8,605 and 8,825 to 8,491 and 8,680 |
| asks for `/healthz` | 8,864–9,040 to 5,068–5,228 | 8,416 and 8,811 to 8,252 and 8,627 |
| connects and goes away | 8,999–9,081 to 4,202–4,922 | 8,672 and 8,811 to 8,402 and 8,500 |

One that asked for a page meanwhile, as a monitoring does, had it 11 times of 24 before in the first two, and else was cut off at once; now 16 of 16, in 0.65 s at most. In the third it had none, before or now.

Before, such a flood used up this Mac's 16,384 ports in seconds, which spoils whatever is measured in the next half minute: each run waited for them.

**The design:**

- **100 connections are taken in a second, after 16 at once,** and the rest are left where they are, in the system's queue. To take one and refuse it would cost nearly as much as an answer: the third row is what that costs. asyncio's own listener takes all that wait, 100 at a time, and cannot be told to stop for a while, so `Status` has it bind the addresses and
  accepts from them itself.
- **The queue is of 100,** so that one that finds it full waits a second and not longer: that is what an orchestrator's probe has by default.
- **Not by address.** The limit is for all together, as one who floods can have many addresses, and the address is known only once a connection is taken.
- **The oldest of the 16 open ones makes room for a new one.** Before, 16 that said nothing kept every other out for 5 s, again and again. What is ended is one that says nothing, does not read, or has not finished its request: a slow one can be cut in a flood, and one that asks at once is answered at once.
- **The addresses take turns,** where the name has several, so that a flood at one does not shut out the other.
- **One that cannot be taken counts too,** as when the process has no more files, or it would be tried without a pause. That shortage is a warning in the log, once a minute.

**What it does not cover:** the monitoring behind one that connects without a pause mostly gets no answer, as before: the queue is full and the system turns the others away. Only a network that lets nobody but the monitoring in helps there, which the threat model says. The limit is for the whole port, and is not an option.
All of it was measured on macOS, which refuses one that finds the queue full. Linux is said to let it wait and try again instead; that was not run.

**Review.** One independent review, in its own copy. It found no leak, busy loop or listener that stays silent, in 300 starts and stops and some 17,000 connections a run that broke off at any moment. It changed the numbers, which were 20 a second:

| found | then | now |
| --- | --- | --- |
| 30 connections a second, which is no flood, filled the queue; six probes with 1 s each | 1 of 6 answered (6 of 6 before the change) | 6 of 6, in 0.08 s |
| 64 connections that each connect 20 times a second at most | 0 of 6 (6 of 6 before) | 6 of 6, in 0.99 s |
| 64 that connect and say nothing | 0 of 6, and 0 of 6 before | 6 of 6, in 0.5 s |
| a process without more files said nothing, where asyncio had said it | not in the log | a warning |
| the test of the rate failed where the processor was busy | 10 of 20 passed on 3.11, 5 of 20 on 3.15 | 20 of 20 on both; the rate is tested by a clock of its own |

12 of the 23 errors that it planted lived, most as the tests put in numbers of their own, or one address. Those that matter have tests now.

**Tests:** 11 new ones in `test_metrics.py`, and three there that say more than before. **Mutants:** 29, all caught. Two older ones were re-anchored.

## A server that is far behind does not lead for long

Dated 2026-12-26. "Entries applied a slice at a time" left open that a follower that applies more slowly than its leader falls behind without limit: it confirms what it has stored, not what it has applied.

**Measured,** three servers on this Mac, 64 clients writing 1 KB values to 20,000 keys, a command that costs the leader 0.5 ms and one follower ten times that. The follower falls behind by some 900 entries a second, without end: 22,662 after 26 s. Then the leader is killed, after 10 s, with about 9,700 to apply:

| who is elected | first write answered, before | now |
| --- | --- | --- |
| whoever it is, as it comes | 0.79 to 1.46 s in 5 of 6; **in the sixth the slow one led, and none in the 45 s waited** | 0.62 to 1.59 s, 12 of 12, in two of which the slow one was elected |
| the slow one, as the other is kept from standing first | none in 45 s, 4 of 4 | 0.97 to 1.20 s, 12 of 12 |

An election asks who holds the most, and by that the two are alike. But a leader answers a command only when it has applied all before it, so such a one answers nothing for as long as its backlog takes, 50 s here, and longer the longer the cluster had run. `transfer` to it did the same.

**The design,** in the server alone; the node, the recordings and the TypeScript are as they were:

- **Each server knows how long it has to apply:** what is committed and not applied, times what an entry took of late (an average over about 32). It is on its page as `raft_apply_behind_seconds`. In seconds, as a thousand entries are nothing for one state machine and a minute for another.
- **A follower says so in each answer to its leader** (`behind`, in ms). An older server ends the connection at a field that it does not know, so it is sent only to one that said in its hello that it takes it, as with addresses, and whose connection is open. The protocol's version stays.
- **A leader that was elected far behind has another lead:** one that has at least 3 s less to apply (`FAR_BEHIND`; two elections, if they can take longer), and at most half as much. It waits two heartbeats first, to hear from the others in its own term, and says `gives_way` in the log, a warning. If nobody took over it asks again after two election timeouts, then after four, and so on, as
  it places nothing while it asks. A server that is being caught up is given up for it: it could not be made a voter before all that is applied either.
- **Only for what it held when it was elected.** Once that is applied it answers, and places no more than it can apply, so the cluster goes at its pace.
- **None is asked to lead that is far behind,** by `transfer`, which says why, or before a slow snapshot, if it has over 3 s more to apply than the leader, by its last word, and is connected.

**Rejected:**

- *Giving way whenever a leader is behind,* also by what came since it was elected. That was the first design: with three servers alike, 256 clients and commands of 5 ms, there were 3 changes of leader in 15 s where there had been 1.
- *A limit on what one server has to apply,* rather than on the difference between two. That was the second: see the review.
- *A follower that confirms no more than it can apply.* It would bound what it keeps. But then an entry is on fewer disks, and if the quick follower stops, so do writes.
- *Not standing for election while behind.* The one that is behind may hold an entry that the other lacks, and then only it can be elected.

**What it does not cover:**

- **The slow server still falls behind,** and its log grows on its disk and in its memory for as long as the load lasts. The guide has an alert for it, `AppliesTooSlowly`. (Fixed since: "A server that is far behind takes a snapshot".)
- **If the others stop, or are as far behind,** the slow one leads, and writes wait until it has caught up.
- **One that has applied nothing since it started** does not know what an entry costs, and says 0 until it has applied one.
- **One command that takes seconds** among quick ones makes the estimate too high for some 250 entries. All servers apply the same commands, so it is mostly too high on each alike.
- **A slow server less than 3 s behind** may be elected and lead, and writes wait for that long.
- **Among servers of older versions** nobody says how far behind it is, and all is as before.
- `node.transfer_leadership()`, below the server, does as it is told.

**Review.** One independent review, in its own copy. It saw both rows of the table for itself, ran old and new servers together, replaced one by the other under load 21 times, and found clusters of 2 and 5, leases and `batch=False` to give way as they should; throughput was within 1%. It changed the limit, which was one election, 0.3 s, for what a server had to apply. Three servers alike have more than that under load. With 256 clients and commands of 5 ms:

| found | before the change | then | now |
| --- | --- | --- | --- |
| an operator's transfers that were refused | 0 of 7 | 15 of 16 | 0 of 7; 0 of 8 with 1,000 clients |
| the guide's backup script, which asks one server and then the other: both refused, and no backup | 0 of 9 | 9 of 9 | 0 of 8 |
| elections after the leader was killed, as they handed it to and fro | 1, in each of 4 | 3 to 5 | 1, in each of 3; and in both with 1,000 clients |

And: the refusal said "about 0 s"; a leader asked one that never took over every 0.6 s, for ever; and what a server had said was held against it after it had gone. Of the 28 errors that it planted 12 lived; the five that matter have tests now.

**Tests:** `test_slow_follower.py` (10), and the guide's alert in `test_operations.py`. **Mutants:** 47, all caught. Five older ones, whose code moved, were re-anchored.

## A snapshot received is read once

Dated 2026-12-27. "Snapshots that do not stop writes" left open that a server which is sent a snapshot reads, writes and restores it in one go, and does nothing else meanwhile.

**Measured,** three processes on this Mac. Two hold the state, and the third starts empty and is sent it. How long it stops, three runs of each (two of the small objects before):

| state | Python | before | now | most memory before | now |
| --- | --- | --- | --- | --- | --- |
| a million keys of 80 characters, 96 MB | 3.11 | 1.24 to 1.26 s | 0.44 to 0.45 s | 1,165 MB | 880 MB |
| the same | 3.15 | 0.81 to 0.82 s | 0.40 to 0.41 s | 1,027 MB | 866 MB |
| a million objects of two fields, 40 MB | 3.11 | 3.43 to 3.47 s | 1.18 to 1.19 s | 1,184 MB | 767 MB |

It read the text and encoded what it had read for its disk; then encoded it again and read that, so that the state machine had a copy of its own, as the node kept what it had read.

The review found the same in a server that has started on a large snapshot of its own, and then leads: to send it, it encoded it as JavaScript would, in Python. On 3.11, two or three runs of each:

| state | from start() to a state machine that has it, before | now | leader stops as it begins to send, before | now | most memory before | now |
| --- | --- | --- | --- | --- | --- | --- |
| 96 MB of strings | 1.43 to 1.44 s | 1.24 s | 1.25 to 1.32 s | under 0.01 s | 1,266 MB | 776 MB |
| 40 MB of objects | 3.96 to 3.98 s | 3.27 s | 2.94 to 3.09 s | under 0.01 s | 1,604 MB | 758 MB |

That is longer than an election timeout, in which the others may elect another.

**Now the node keeps text, and the state machine alone what was read of it.** The node keeps the text that came, as it keeps the text of its own snapshots (`Encoded`), and storage writes that. The host reads it, if the host has a `received(text)`: without one, as in the recordings, the node does what it did, so the TypeScript, whose hosts have none, stays as it is. A server that starts encodes what it read from its disk, once and before it takes part, in place of a copy later.

- **What cannot be written is not kept.** json reads half a character (`\ud800`), `NaN`, and a number out of a float's range (`1e999`), and storage refuses to open a file with any of them. So text with an escape in it, or in which a number came out as none, is encoded again, which says so, and the server stops with nothing changed, as before. (The first version looked for the words `NaN` and `Infinity`, and wrote `1e999`: the review's directory did not open again.) So a state with text that is not ASCII gains only the second half.
- **On the disk are the same values,** to the byte where the leader is of this version. A leader of an older version that had restarted writes 0.0000001 as `1e-7`, and that is kept.
- **A leader looks for characters to escape only where there are any.** That held it for 0.22 s with 96 MB; now for 5 ms.

**What it does not cover:**

- **It still stops for as long as reading takes,** in one call to `json.loads`, and `restore()`. A thread would hold the interpreter's lock for it, and a snapshot in parts that can be read one by one is another format, on the wire and on disk.
- **Text with two members of one name,** of which json keeps the last. If the first is nested between about 990 levels and what json can read, it is written, and on 3.11 does not open. No leader writes such text.

**Tests:** `test_received_snapshot.py` (14). **Mutants:** 24, all caught. Seven older ones, whose code moved or was there twice, were re-anchored.

**Review** (an independent agent, its own runs), of the first version. It sent 2,500 texts, many of them hostile, to the old code and the new, on both Pythons: 32 directories did not open again, all for a number out of range. After the change its texts gave none, and the same answers, states and files' values as before. It also found the restarted leader, a claim of "to the byte" that was too wide, that a snapshot over 1 GiB from an older leader was refused where it had been taken, and errors the tests did not catch: that the node is unchanged when one is refused, that entries after it stay, that it is on the disk before the state machine has it, and depth counted in objects. All fixed, with tests, but for the two members of one name above. What starts and what is refused were rebuilt after it, and were not reviewed again.

## Upgrades with TLS and leases

Dated 2026-12-27. Two sections had left it open: the tests upgraded a cluster one server at a time only without TLS and without `lease_reads`, which is not how one that faces clients is run. A reviewer had tried both once, by hand, on `fed3025`. A lease is where two
versions have most to agree on: a leader answers reads alone for as long as the others have promised to elect nobody else, and how long that is they tell it.

**Measured first,** with real processes, from `86855f0` and from `fed3025` to this version and back, under load: with leases, with TLS, and with both, nothing was lost and every history was linearizable. Then clusters left half way, one or two of three servers old, with
leases, under kills, power cuts, pauses, partitions and hand-overs: 38 runs of 9 s, and no stale read found. (Of two histories the checker could not tell within its limit. One was kept, and is linearizable; the other was not kept.)

**But those runs show nothing about leases.** With three bugs planted, one at a time, that should make reads stale (`noContactOnStart`, `transferKeepsLease`, `readWithoutQuorum`), 18 more runs showed none either. A leader that is cut off gives up by itself after about as long as the
others need to elect another, so there is hardly a moment in which a stale answer could be given.

**So the test makes one** (`LeaseTest`). Server 1 has election timeouts of 1.5 s and more, the others shorter ones, which servers may differ in. It leads, and is cut off while a client goes on reading from it. The others elect another and take writes, while server 1 still
thinks that it leads, for a second and more. What keeps it from a stale answer is only what the others promised. Each case is tried with both older versions, as the leader's and as the others':

- **with short promises:** the leader is to count on no more than it was told;
- **with one long promise,** which its server is to keep, though the third asks it for its vote at once;
- **the same, and that server is replaced by the other version meanwhile,** with the same timeouts and with shorter ones: the new version reads from the directory what the old one promised, and the other way round;
- **as it hands over,** hearing nobody: the others then vote at once, and it is to answer no more.

Each counts only if server 1 answered a read that began after the cut, which it can do by a lease alone. If a slow machine let none through, it is tried again.

**`RollTest`** goes each way without and with TLS and leases, and then looks at the servers' logs: no message may have been refused.

**No fault was found,** and no code of the package changed. The rules for leases are the same in the three versions; what the tests hold to is that they stay able to work together.

**What it does not cover:**

- **Partitions with TLS.** The tests' proxies read who connects, which TLS hides. The leases are tested without it, and the upgrade with both.
- **Leases on in some servers only,** clocks that drift, and a promise that is counted from the answer to it. The reviewer tried the first two by hand, and found nothing.
- **Certificates read again or revoked, and servers added or removed,** in a cluster of two versions.
- **Versions from before `86855f0`.** The README says which of them do not mix with leases on.
- **`PEERS` and `HEARD` files** are written and read across versions in these upgrades, but nothing is asked of them, and `OLD` is not written.

**Tests:** in `test_upgrade.py`, 3 more, and `RollTest` as above. They take a minute and a quarter of the suite's time. They pass too with 100 ms added to each sync, and with every core busy (2 of 2). Before that, their writer gave each attempt 60 ms, and with such a disk no write was ever done. **Mutants:** 9, all caught, 3 of 3 each.

**Review.** One independent review, in its own copy, of a first version that had one case and looked at no log. It found no fault in the package either, but that the tests showed less than this section said:

| found | then | now |
| --- | --- | --- |
| with leases that never hold, `LeaseTest` passed: it asked only whether reads were answered before the cut | passed | fails |
| a promise twice as long as is kept, or of the longest timeout: the first write came 0.35 s after the cut, though another led after 0.14 to 0.26 s | passed, 4 of 4 | caught, 3 of 3 |
| with messages that the other version refuses, `RollTest` passed, as the next connection hid it | passed | caught, 3 of 3 |
| nothing asked whether a server of the other version keeps its promise, also over a restart, or whether a hand-over ends the lease | not tested | 3 tests |
| a test left its directory behind | one each run | none |

Its own versions of the new cases are what the tests here are made from.

## A refused server is told why

**Measured first.** Two servers were up, and a third came that they refuse, for one of four reasons: its data directory had been made again, it was of a cluster of another name, it spoke another version of the protocol, or it was one that they do not know. In none of the four did
its own log say in 6 s that it was refused. It said `has no connection to server 1: it closed the connection`, and that it knew no leader. (Of another name or version, it refuses them too, and says that.) The first even said `follows server 2 in term 1`: it takes what the leader
sends, as only its own connections are refused. The reason was in the logs of the others, on other machines.

**The design.** Connections between servers carry messages one way, and whoever dialed waited for one byte from the other end, only to see it close. So a server that refuses a hello writes one frame there, `{"refused": why}`, and the dialer logs it, as `refused_by`.

- **What is told is written for it** (`Refusal.told`), apart from what the refuser logs, and has no id of a directory and no path. A refusal without such a text is only a close, as before: a fault of the refuser's own, such as a full disk or an older copy of its directory.
- **A server from before takes it for a close,** which it is: any byte was that. So no version is raised, and an older one that refuses is as silent as it was.
- **It waits for the other to hang up,** for no longer than `connect_timeout`. The dialer sends its messages right behind its hello. Closed with those unread, a connection is reset, and what was on its way back is lost.
- **Those it waits for are counted** with the connections that have said no hello, of which there may be 256. The oldest goes first.
- **It is told to a server, not to a client,** nor on the clients' port, and with TLS only to one whose certificate is that server's.
- **What comes is text from elsewhere:** at most 1,000 characters are sent and logged, on one line, and no frame over 16 KiB is read. A frame that is not whole within `connect_timeout`, or is anything else, is a close.
- **It is logged when it is another than the last** from that peer, at most once a minute, though it is told on each dial; and again if a connection had lasted in between, however that ended.

A new server that starts before it is added is refused until then, and says so, at WARNING. The guide has it.

**Also fixed:** a filter of the program's own on `raft_kv.server` that raises, on the line that TLS refused a peer, ended the dialing of that peer for good. It was so before this change.

**What it does not cover:**

- **What TLS refuses** (`tls_refused`): there the alert says what it can. And a server that dials the port of the clients.
- **`status` and the metrics** of the refused server do not have it.
- **A client of another version** is only closed, as before.
- **Without TLS** whoever reaches the port is told the cluster's name and its initial voters. Neither lets it do what it could not: a hello without them is taken.
- **A flood of hellos that are refused** costs more than it did, though no more than a bound: at the reviewer's 450 connections that sent without end, 181 MB and not 84, and the loop up to 24 ms late and not 5. No leader was lost.

**Tests:** `test_refused.py`, 19, and six older ones that took any refusal for silence. **Mutants:** 30, all caught, 3 of 3 each. (One, that hangs up at once, was caught on macOS only, and was
missed in CI on Ubuntu: its test looked for a reason that was lost. Another now looks for the wait itself.)

**Review.** One independent review, in its own copy, of a first version that sent the refuser's own line from its log. It changed the design:

| found | then | now |
| --- | --- | --- |
| **without TLS, the line named the id that a server's directory had.** With it a stranger could tell that server that it had been heard to hold more, and it stopped, as an older copy, and did not start again: all three servers, with two frames each | 3 of 3 stopped for good | told no id, and none stops |
| a hello `"from"` a list raised in the server, with a traceback in the log each time | 500 of 500 | none |
| told of the refuser's full disk, or that "this server stops", the refused one's log blamed the wrong machine | told | not told, or in words of its own |
| a filter that raises on `refused_by` ended the dialing of that peer | dialed once | dialed on |
| the same reason was not logged again if the good connection between was reset or dialed anew | 2 of 3 ways | logged |
| five older tests failed, which the author had not run | failed | mended |

It also found the package sound with both older ones, in both directions, and that a server is refused by nobody as one is added, restarted or upgraded. The new text for each refusal was not reviewed again.

## What waits for a slow server is within the limit

Dated 2026-12-27. A server keeps at most 64 MB of messages for each peer that takes them slowly (`queue_bytes`), and drops the oldest beyond that. This was looked at for another reason, the log of a slow server, which grows ("A server that is far behind does not lead for long").

**Measured** on the parent commit: three servers on this Mac, Python 3.11, 64 clients writing 20 KB values to 1,000 keys (20 MB in all), one follower whose commands take 5 ms and the others' 0.2. The most memory that a quick server had in 84 s, as macOS counts what is in use (the "physical footprint"), in three runs of each, side by side:

| | MB |
| --- | --- |
| before | 846, 950, 838 |
| now | 402, 393, 442 |

The task that writes to a peer put all of its queue in the connection's own buffer in one go, up to 64 MB, and only then waited for the socket. Meanwhile the queue filled again. So twice the limit waited, and the large buffers came and went: with the transport alone and a slow reader, the reviewer had
134 to 197 MB before on 3.11 and 126 on 3.15, and a level 70 now on both. The rest of the difference above is what the allocator makes of such buffers; that was not taken further.

**The design:** no more is written to a connection once over 64 KB wait in it (`BUFFERED`), and `drain()` waits from the same mark. The rest stays in the queue. So:

- **`queue_bytes` holds for all that waits,** but for 64 KB and one message, which can itself be large (`max_frame`).
- **`raft_peer_queue_bytes` says nearly all that waits:** not those, nor what the system holds. Before, it showed none of what was in the buffer.
- **What is in the queue is not lost with the connection,** but goes out on the next one. What was in the buffer was lost, and still is.
- **With TLS** what waits is encrypted a little at a time. Before, up to 64 MB were in one step: 60 MB held the event loop for 23 to 44 ms, and now 3.

**What it does not cover:**

- **The log of a server that applies too slowly** still grows. With 1 KB values it fell behind by some 120 entries a second here. A bound would have it confirm less, so that an entry is on fewer disks, which the section named above rejected.
- **A peer that goes mute while a write to it waits** is not told of as silent, nor dialed again: its last answer ended the count, and a new one starts only with the next write. In 10 s nothing was said, before this change and after it. (Fixed since: "One that goes mute while a write to it waits".)
- **A client that reads slowly** has limits of its own ("Limits on clients").

**Review.** One independent review, in its own copy. The order, `stop()`, slow peers that live and followers that come back were as before or better (one stopped for 8 s had caught up after 1.0 to 1.3 s, and 1.0 to 3.4 before), and it passed on Linux too, 10 of 10 in a container. A healthy cluster was as quick, but for
bursts of 1,000 messages of 20 KB on 3.15, 4 to 5% slower. It changed this:

| found | then | now |
| --- | --- | --- |
| the first version of this section gave 2,050 MB, from one run, and called it growth without an end | the reviewer had 528 to 567, by another count | three runs of each, above |
| the loop was safe only as `BUFFERED` is what asyncio has by itself: with a lower one it went round for good, and held all of the server | hung at 32 KB and 1 KB | the connection is given the same mark; both run |
| the peer that goes mute, above | | said above |

**Tests:** `test_waiting.py` (5), three with TLS too. Of the four that the parent can run three fail there. **Mutants:** 4, all caught, 3 of 3 each, and an older one re-anchored.

## One that goes mute while a write to it waits

Dated 2026-12-28. A server that sent a peer something that peer answers, and hears nothing for `silence` (two election timeouts, at least 1 s), says so (`peer_silent`) and dials it again, as a path that drops packets closes nothing. The review of the section above found a case where it did not.

**Measured:** three servers on this Mac, 64 clients, a follower whose commands take 5 ms, frozen (`SIGSTOP`) under load, again and again, for 30 s at most:

| values of | noticed, before | now |
| --- | --- | --- |
| 20 KB | 3 of 6 | 9 of 9, after 1.2 to 15.5 s |
| 200 KB | 0 of 5 | 5 of 5, after 1.2 to 1.4 s (the version before the last small change: 6 of 6, after 1.1 to 16.0 s) |

Each time that it was not, a write to the peer was waiting for the socket, and no silence was being timed. An answer ends the count, and it starts again as the next message that will be answered is written. That one was still in the queue, behind the write.

**The design:** the watch, which looks four times in each `silence`, now looks at such writes too. If one waits, with a message behind it that will be answered, and the socket has taken nothing for five times `silence` (`MUTE`), the peer is said to be silent and dialed again. An answer ends this count as well.

- **While bytes are taken the peer is there,** however slow the way to it. It cannot answer a message that it has not got whole.
- **Five times, as the system takes bytes in lumps.** Over a way of 0.3 MB/s there were up to 2.6 s between two on macOS and 3.2 s on Linux (0.95 MB each), and the system's own count of what is not yet acknowledged was no smoother.
- **So one is noticed after 1 to 1.5 times `silence` if a count was running, and else after some 5.3 to 5.8 times.** A process that is frozen on a machine that is not takes longer, as above: its system goes on taking a lump now and then, here every 5 s or so.
- **Whether a message that will be answered is queued** is now known by its place in the queue. The flag before was cleared as the first were written, with others still waiting. The ordinary count begins as such a message itself is written.

**What it does not cover:**

- **A way so slow that over five times `silence` pass between two lumps** is dialed again before a large message is through: with the default timeouts, one of less than some 0.19 MB/s to or from Linux. This is worse than before where an earlier answer had ended the count: over 0.15 MB/s 6 MB arrived after 40 s, and now not in 60. Where nothing had been answered since that message was begun, one `silence` was and is enough.
- **A starved follower's own watch** can find its leader silent on such a way, and close the connection that the data comes by. The reviewer saw it at 2 MB/s, before this change and after it. (Fixed since: "A server on a slow way hears a large message as it comes".)

**Review.** One independent review, in its own copy, of a first version that began the ordinary count as soon as a write was found waiting. It changed the design:

| found | then | now |
| --- | --- | --- |
| a large message over a slow way was cut off after one `silence`, and begun again. 3 MB at 1 MB/s, and 8 MB at 4 | never arrived in 15 s, 12 connections (before the change: after 3.3 and 2.3 s, one connection) | after 3.3 and 2.3 s, one connection |
| a new server added over 1.2 MB/s was dialed again | 13 and 14 times (before: none) | none |
| answered messages that were left in the queue were forgotten, since the section above | not noticed if nothing more was sent | noticed |
| of 12 errors that it planted 8 lived: among them only the first connection, not under TLS, and `draining` left set | | those three have tests now |

It then looked at the second version. Adding a server over 1.2 MB/s went as before the change (44.1 s, no silence, one connection), and a frozen one was noticed 12 of 12 times. It found that a new test failed on Linux each time, where a connection that nothing reads takes 4.6 MB, not 1: it now sends enough for both. It found that the count could begin with messages that nothing answers while one that will be answered waited behind them, which cut off a slow way: it no longer does. And it measured the case on Linux above, which is left as it is: a longer wait would notice a mute peer later for everyone.

**Tests:** 8 in `test_waiting.py` (`MuteTest`). One of the section above failed on Linux in 1 of 40 runs, with the transport of then as well: what the first connection still had can come among what the second brings, and it took that for a gap. It now looks at the later messages alone. **Mutants:** 12, and seven older ones re-anchored.

## A server on a slow way hears a large message as it comes

Dated 2026-12-28. A server that asks a peer something, and hears nothing for `silence`, closes that peer's connections to it and dials it again. It heard from a peer only once a message was whole. A follower that is far behind is sent up to 64 entries in one message. While that is on its way it hears no leader, asks for votes, and the answers wait behind the message. So after one `silence` it closed the connection that brought it what it lacked, and the leader began the message again.

**Measured:** three servers on this Mac with the default timeouts (`silence` is 1 s). One was down while 400 values of 50 KB were written, and came back over a way of so many MB/s:

| way | before | now |
| --- | --- | --- |
| 1 MB/s | not in 55 s, and none of the entries: 43 silences at the follower | after 44.7 s, no silence |
| 2 MB/s, 3 runs each | not in 45 s, 64 entries of 417: 32 silences each time | after 19.5, 23.5 and 25.6 s, no silence |
| 4 MB/s, 5 runs each | after 9.5 to 18.0 s | after 10.5 to 17.0 s |
| 8 MB/s, 5 runs each | after 7.5 to 11.0 s | after 7.5 to 10.0 s |

Between two transports alone, a message of 3 MB over 1 MB/s never arrived in 15 s (11 silences), and now does after 3.3 s.

**The design:** a peer is heard from with each part of a message. `read_frame` reads what a peer sends in the parts that come, and says so at each; a message that is whole counts as before, being its own last part. One that stops inside a message is silent as before, from the next thing that it is asked.

- **It costs nothing that was measured:** 100 B, 100 KB and 8 MB a message took 9, 260 and 20,000 µs before and after. For 8 MB the peak memory of both ends was some 400 MB, not 770: asyncio had gathered the whole message in its own buffer first.
- **Clients' connections are read as before.** Nothing is timed there by what comes.

**What it does not cover:**

- **The leader's own count.** It ends only as the follower says something, and a new server that is being added asks for no votes. So the leader still cuts it off where a message takes longer than `silence`. Over 1 MB/s, with values of 50 KB and the default timeouts, that was 7 times (11 before), and it was added after 30.0 s (25.0 before; one run each). Over 0.5 MB/s, with 150 ms for each answer and election timeouts of 500 ms, it was not added in 60 s, before or now (2 runs each, 3 to 19 silences at the leader). (Fixed since: "A new server on a slow way is not cut off while a message arrives".)
- **A cut in one direction is noticed later.** If what a server writes to a peer is lost, while a large message from that peer goes on coming, the server finds out only once that is through: after 9.8 s and not 1.0, for 10 MB at 1 MB/s. Its answers and votes are lost until then. What comes says that the peer is there, and not that it hears.
- **Memory for a message in very small parts,** without TLS: a message of 4 MB that comes 2 bytes at a time takes 83 MB until it is whole, and 5 MB at 100 bytes. With TLS it was so before. A `bytearray` takes no more than it holds, but at 8 MB a message had the peak of before again (some 750 MB).
- **The follower still hears no leader meanwhile,** and asks for votes. With `preVote`, the default, it gets none and raises no term.
- **Catching up took about twice as long as the bytes need** (21 MB over 2 MB/s). Why was not looked into. (Fixed since, in the same section: each heartbeat sent the entries again.)

**Review.** One independent review, in its own copy, found no fault in how messages are read, and measured the same with real servers. It found the last two of the limits above, that the first was understated, and that no test noticed if a part ended only one of the two counts: one does now. A leader frozen while it sent a large message was found silent after 1.9 s, and after 1.2 to 1.5 before, as what the system still held came first. The next leader was there after 0.4 s, and 0.3 before.

**Tests:** 6 in `test_starved.py`. On the commit before each fails, the two of `read_frame` alone for want of the argument. **Mutants:** 9, and two older ones re-anchored.

## Ports that the system gives to no one

Dated 2026-12-28. On the commit before, one part of the Mutants workflow failed twice, each time as a test failed with no error planted: first `test_the_client_pauses_before_each_retry_but_not_a_first_redirect`, then `test_from_older_versions_to_this_one_and_back`. Each had passed in the other try.

`free_ports`, by which 28 files of tests pick the ports of their servers, asked the system for any port and let it go again. Until a server took it, the system could give it to something else: an outgoing connection, or a listener that asked for any port. A server that was down for a while, as in an upgrade, could lose its own.

**Measured:** 9 ports picked, as for a cluster of three, then 30 listeners and 30 outgoing connections made:

| | rounds in which one of the 9 was given away, before | now |
| --- | --- | --- |
| Linux | 33 of 2,000 | 0 of 2,000 |
| macOS | 0 of 100 | 0 of 100 |

The upgrade test in a Linux container under load, 168 times each way, failed 8 times before and 3 now. In the 8 are a server that could not start (`address in use`) and one that got a hello of its own. All 3, and 4 of the 8, fell in one moment in which every server of both containers stood still for 7 to 10 s: that says nothing of ports. With the package of `480f108` it failed as often as with that of `868fb3e` (3 of 168 each), so the failures were not that commit's.

**The design:** ports from 10000 to 29999, which neither system gives to anyone that does not ask for them by number (Linux begins at 32768, macOS at 49152). Each is tried, and passed over if something has it. One comes again only after all the others. Where a process begins depends on its pid: those less than 200 pids apart begin 99 ports or more apart, and any two others seldom at one place.

**What it does not cover:**

- **That the two failures on GitHub were this.** The log names the tests and not their errors. The first fails in the same way if a server of its own is given the port on which nothing is to listen, but 500 runs in the container never showed it.
- **Two processes that pick one port at the same moment** (fixed since: "A port stays with the test that picked it"). One full suite picks some 2,300 ports, and so passes where others began. macOS gives its ports out in turn, and there the old way was not seen to fail at all: this is what it costs there. Two processes that did nothing but pick 9 ports, wait up to 4 ms, serve them and restart one, beginning anew each round with any two pids:

  | rounds in which a server did not get its port | before | now |
  | --- | --- | --- |
  | Linux | 27 of 12,000 | 12 of 24,000 |
  | macOS | 0 of 12,000 | 7 of 24,000 |

  Two that go on from where they began, as two suites do, had none in 12,000 on either.
- **A listener on IPv6 alone** is not seen, as before.
- **Something else on the machine that takes a port below 30000 by its number** just then.

**Review.** One independent review, in its own copy, found that the change had cost macOS something, as above. In the version that it saw processes began at one of 200 places only, and 31 of 12,000 rounds failed on macOS and 20 on Linux. It found that no test noticed if the pid was not used, that a search which ended with the very last port failed, and one test in `test_server_paths.py` that still picked its port the old way. All are fixed.

**Tests:** 7 in `test_transport.py` (`PortsTest`). **Mutants:** 9.

## A disk that was slow before the hold

Dated 2026-12-28. `test_a_loop_that_was_held_is_said_and_no_peer_is_blamed` holds three servers for 1.5 s and wants none of them to say that a peer was silent or a disk slow. On `ded2793` it failed on GitHub's Ubuntu 3.11, in the step with the installed package, after passing in the step before: two servers had said that a sync took 0.213 and 0.206 s.

**Measured:** no server syncs between the hold and the end of the test (9 runs), so those syncs were from before it, when servers write down their votes. The events were right, and the test counted them. With two of the first syncs made 0.2 s slower it failed 10 of 12 times, and now 0 of 12.

**The change** is to the test alone. It forgets what was said before the hold, and takes a slow disk for blame only if it is said to have been slow for a second or more, as a sync can really be slow on such a machine. It also had nothing to find: with no sync under way as the servers were held, one that blames its disk for the hold passed (5 of 5 runs). A command is now proposed just before, so that one is.

**Tests:** the one. **Mutants:** 1; 0 of 5 runs caught it before, 5 of 5 now.

## A new server on a slow way is not cut off while a message arrives

Dated 2026-12-28. A leader that sends a peer something, and gets no answer for `silence`, dials it again. A server that is far behind is sent up to 64 entries in one message, and can answer only once it has all of it. A server that comes back asks for votes meanwhile, so the leader hears it; a new one that is being added does not. Where the message took longer than `silence`, the leader cut it off and began again.

**Measured:** real servers on this Mac, values of 50 KB, two clusters at a time. A new server was added to a leader with 217 entries (10.9 MB), 3 runs each:

| way, and `silence` | before | now |
| --- | --- | --- |
| 4 MB/s, 1 s | after 6.0 to 8.0 s, no silence | after 3.0 s, none |
| 1 MB/s, 1 s | after 36.0 and 44.0 s, and not in 60 s; 12 to 43 silences | after 11.0 s, none |
| 0.5 MB/s and 150 ms for each answer, 2 s | not in 80 s, 24 to 29 | after 21.0 s, none |
| the same, 1 s | after 35.0 to 55.1 s, 7 to 16 | after 32.0 to 38.1 s, 5 or 6 |

A server that was down while 400 values (21 MB) were written, and came back, 4 runs each:

| way | before | now, each time |
| --- | --- | --- |
| 1 MB/s | after 41.6 to 54.8 s | after 20.1 s |
| 2 MB/s | after 20.5 to 26.6 s | after 10.0 s |
| 4 MB/s | after 12.0 to 19.0 s | after 5.0 s |
| 8 MB/s | after 7.0 to 10.0 s | after 2.5 s |

**The design,** all of it in the transport; the node is as it was:

- **A peer is not silent while what it is to answer still arrives.** The system says how many bytes of a connection the other end has not acknowledged (`TIOCOUTQ` on Linux, `SO_NWRITE` on macOS). While the message that began the count is not all there, and more of it arrived since the last look, the count begins anew. Once it is there, or if nothing more arrives, the count runs as before. What is sent after it changes nothing.
- **Entries that are on their way are not sent again.** The leader sends what is not answered again with each heartbeat, and on a slow way each copy took as long as the first. The cuts had thrown the copies away: with the first rule alone the third row was worse than before, as the server had all entries after some 50 s and was not added in 65 s. Now a message begins after what is on its way already, and if that is all of it, it goes without entries, as a heartbeat. They go again on a new connection, if they were dropped from the queue, and if they are there and stay unanswered for as long as they took, at most `silence`. Entries that were there at the first look go again at once, so on a fast way nothing waits.
- **On its way is what the peer will be able to take,** in the order in which it comes. Entries that come before those that they follow on do not count: a server that started again refuses them, and one that this leader leads already keeps up to 64 such messages for later. Those of them that are still in the queue are taken out of it, and sent again in their turn.

**What it costs:** a message of 100 B took 10.7 to 11.0 µs, and 9.6 to 10.1 before. For 100 KB and 8 MB there was no difference to see.

**What it does not cover:**

- **A relay, proxy or tunnel on the way** acknowledges for the peer. What it holds counts as there, and the count runs while it passes that on. That is what is left in the fourth row, where the relay of the test held about a second's worth.
- **A way so slow that little arrives in a `silence`.** The other end acknowledged some 260 KB at a time on this Mac. Between two transports with a `silence` of 1 s, 3 MB over 0.3 MB/s arrived after 10.3 s with 1 silence (17.9 s and 8 before), 1.5 MB over 0.2 MB/s after 12.4 s with 4 (15.4 and 8), and 1 MB over 0.1 MB/s after 11.6 s with 5 (10.3 and 4). A longer election timeout makes `silence` longer.
- **An addition can still be given up.** A new server that takes nothing for 10 election timeouts is given up on, and one message can take longer than that. What it has got it keeps, and adding it again goes on from there: it took 1 try in the first row, 3 or 4 in the next two, and 17 to 20 in the last. (Fixed since for all but the last: "A new server on a slow way is waited for".)
- **Other systems.** Where the system does not say what was acknowledged, only what waits in the process counts, and the last part of a message, which the system holds, is timed as before.
- **A peer that takes a little now and then is not silent** while a message is on its way to it.
- **Entries that arrived and were not taken** are taken to be there for as long as they took to come, at most `silence`. Until then what is sent again begins after them, and is refused.

**A server that is frozen** is found as soon as before: one that was sent values of 200 KB over a way with 5 ms of delay after 7.6 s on average (28 times, 1.1 to 16.0 s), and 8.7 s before (27 times, 1.0 to 15.9 s).

**Review.** One independent review, in its own copy, with a simulator of its own around the real node and transport, found no fault of safety and nothing that stopped for good. It changed the design. A message that went one entry past what was on its way went whole again, which each write during a server's absence brought about: the queue for it came to 21, 43 and 53 MB, for a log of 21, and it caught up in 13.5 to 29.1 s over 2 MB/s. The tables then had two runs a row, and did not show it. It also found that what was taken out of the queue still counted there, that some of the tables' "before" was not typical, that the fourth row was missing, and seven mutants that no test caught. Three have a test now; one showed that a line was not needed; the other three change nothing that can be seen.

The same reviewer then checked what that had changed, with some 1,000 runs of the simulator and the real writing loop over a slow way, and found nothing unsafe and nothing that stopped for good. It found the last of the limits above, and one line without a test, which has one now.

**Tests:** 21 in `test_starved.py`. One plays 200 random runs of a leader that goes back and sends again, and the server gets each entry once and in order. Eight of them need Linux or macOS, and are skipped elsewhere. **Mutants:** 36.

**The test on GitHub.** On `563c15a`, `test_it_is_not_silent_while_a_large_message_is_on_its_way` failed on macOS 3.15: one silence, near the limit of 1 s. The relay of the test holds half a second's worth when all is acknowledged, so a hold of the test's process of 0.5 s at the right moment was enough. Why the runner was late is not known; holds of 0.5 to 1.5 s gave the same failure here, 8 of 12. `silence` is 2 s in that test and the next now, with larger messages, and holds of up to 1.1 s at five moments fail none of 15.

## A new server on a slow way is waited for

Dated 2026-12-28. A leader gives up on a server that is being added once it has taken nothing in 10 checks in a row, an election timeout apart (`CATCH_UP_PATIENCE`). Taken is what the server has answered for. Over a slow way one message can take longer than that to arrive, and the operator had to add the server again, though each time it went on from what it had.

**Measured:** real servers on this Mac, values of 50 KB, up to 12 clusters at a time, 150 ms for each answer, and a new server that is added again whenever it was given up on. 3 runs each or more, 2 in the last row:

| what it lacks, way, election timeout | before | now |
| --- | --- | --- |
| 10.9 MB of entries, 0.5 MB/s, 500 ms | 23.0 s, 3 tries each time | 23.0 s, 1 try each time |
| 3 MB, most of it a snapshot, 0.25 MB/s, 500 ms | 33.0 and 35.1 s, and not in 60 s; 5, 6 and 10 tries | 18.0 to 23.0 s; 1 try, and once 2 |
| 10.9 MB of entries, 0.5 MB/s, 150 ms | 27.0 to 48.1 s, 14 to 26 tries | 27.0 to 45.1 s, 2 to 7 tries |
| 3 MB of entries, 0.25 MB/s, 500 ms | 13.0 s, 2 tries each time | 21.0 to 22.0 s, 1 try each time |
| a snapshot of 8 MB, 0.25 MB/s, 500 ms, and no connection for 1.5 s after the first | not in 48 s, 8 tries | 58.6 to 60.0 s, 1 to 5 tries |

**The design:**

- **What comes of what it needs next is progress.** The node asks its host how much has come (`Host.arrived`, in both languages) of all up to the end of the message that the server needs next: the one with the entry after what it has answered for, or with the piece of the snapshot that it is being sent. More than at any check since it last answered begins the count anew. A host may leave `arrived` out, as the simulator does; then all is as it was, and the recordings are as they were.
- **Nothing after the end of that message counts until it is answered.** The end is noted once, for the first message that has what is needed. One that takes in what it is sent and never takes anything, as with a disk that hangs, is sent the same again and again, and more each time as entries are added.
- **Nothing that comes to a server that fell silent counts, until it is heard.** The system of a process that is frozen takes in what is sent to it. Each new connection took a little more than the last: without this rule a frozen server was given up on after up to 14.0 s, where it had been 5.7.
- **A piece of a snapshot is not sent again while it is queued or on its way.** It went again whole every second, so that over 0.25 MB/s each piece of 1 MiB was sent several times. Now that second is counted from when the piece was last seen to be queued or on its way.

**A server that is gone** is given up on as soon as before. With election timeouts of 500 ms, 3 times in a row: one that was killed after 5.6 to 5.7 s, before and now; one that was frozen after 5.6 to 5.7 s before, and 5.6 to 6.7 s now, the most on the first try over a slow way, as some of the message still came. With 150 ms, and entries written meanwhile: one whose disk hung, and one that answers and takes nothing, after 1.7 s before, and 1.7 to 1.8 s now.

**What it does not cover:**

- **A relay on the way.** The one in these runs holds some 0.6 MB, which counts as there. The leader dials the server again while the relay passes the rest on ("A new server on a slow way is not cut off while a message arrives", its limits), and sends what it has not answered again. That is why the third row takes more than one try and is no faster, and why the fourth is slower than before: there the 2.3 MB that were sent again are in the way of the last 0.6. Before, giving up and adding the server again happened to send those first.
- **A slow server keeps its place for as long as more comes,** and no other can be added meanwhile. If the leader leaves office, as after a transfer, that ends, as before.
- **A message that is cut off and sent again** counts only from where it had come to. If that takes longer than 10 checks, the server is given up on.
- **A leader that cuts its log while entries are on their way** sends a snapshot next, of which more must come than had come of the entries. One of 8 MB over 1 MB/s was given up on for that, and added on the second try, after 8.5 s; before it took three, and 9.5 s.
- **A server that ends its connection each time it was sent a message** is sent it again, longer as entries are added, and that counts: such a one was given up on after 2.7 to 4.2 s, where it had been 1.7. That ends at the most entries that a message has.
- **A snapshot replaced by a newer one before its first piece was answered** begins again, as before ("A snapshot kept from its first piece"). (Fixed since: "A snapshot on its way is not replaced".)
- **The ten rounds.** A server that has all it lacked in ten rounds, each longer than an election timeout, is given up on as before.

**Review.** One independent review, in its own copy, found nothing that touches safety. It changed the design. At first only the message that the server needs next counted, and as much of it as came. But that message goes again with every entry written since, longer each time: a server that answered and took nothing was given up on after 63.4 s with one write a second, and one whose disk hung after 7.4 s, where both had been 1.7. And what came before that message did not count, so that the fourth row took two tries. It also found that a piece still in the queue went again each second, for which the last row was not added at all, that the leader's own loop, held for 0.8 s, brought about the same in a test (15 of 15 runs; 0 of 4 now), and a test that had lost the mark that it needs Linux or macOS.

The same reviewer then checked that, and found nothing unsafe. As the leader sends the same again with each heartbeat, and forgets what was there, it could miss that the message had come: with acknowledgements that took 30 to 45 ms, a server that took nothing was kept for up to 9.7 s. Since then the end of the message is noted when it is first seen, and the same runs end after 1.7 to 1.8 s. It also found that the times of the third row, from three runs, were too good, two of the limits above, four mutants that no test caught, of which three have a test now and one changes nothing that can be seen, and an older test that emptied the queue by hand, and failed.

**Tests:** 23 in Python and 2 in TypeScript. Two add a real server over a slow way, one by entries and one by a snapshot; without the change in the node both fail. **Mutants:** 39 in Python and 6 in TypeScript; eight older ones were anchored anew.

**The test on GitHub.** On `e283081`, `test_while_a_snapshot_comes` failed on Ubuntu 3.15: the server was given up on. A server that has a snapshot, or entries, answers once they are on its disk, and the test left it some 1.3 s for that. With each sync 0.06 s slower, and 0.2 s or more for each MB of the file, both tests of an added server failed here in the same way, 6 of 6. That the runner's disk was that slow is likely, and not shown. They have election timeouts of 400 ms now, and a way of 1 MB/s, which leaves some 3.8 s: with the two slowest of those disks, 0 of 4 fail. The time that a server has for its disk is as it was ("A new server's first answers on a slow disk"). (Fixed since: "A new server at work on its disk is waited for".)

## A server that was held blames nobody

2026-12-29. A server dials a peer again that has not answered for a `silence`: twice the longest election timeout, at least 1 s. It counted by the clock. So when its own process was stopped, or something held its event loop, for about that long while an answer was due, it took its own pause for the peer's silence, closed the connections, and what was on its way was lost. What it logs and tells its operators leaves such time out already ("What a server logs"); the count that closes connections did not.

**Measured** on this Mac: three server processes and one that is added over a slow way (the relay of the sections above), the leader alone stopped with SIGSTOP again and again. Three runs each: added after, tries, silences at the leader.

| way, shortest election timeout, pauses | before | now |
| --- | --- | --- |
| 0.5 MB/s, 500 ms, 2.5 s every 1.7 s | not in 55 s, 4, 6; 13 s, 1, 0; 19 s, 1, 1 | 13 s, 1, 0, all three |
| 2 MB/s, 150 ms, 1.2 s every 1.1 s | 13 s, 2, 2; 13 s, 2, 2; 31 s, 6, 9 | 14, 15 and 15 s, 1, 0 |

Without pauses the two take 11 and 6 s, 1 try, before and now (one run each).

**The change** is in `Transport._watch`, which looks at each peer four times in a `silence`. It knows when each look was due, and what a look is late by is left out of both counts: that of a peer that owes an answer, and that of a write that does not move. What was counted before stays, so a peer that is gone is still found, however often this server is held. A question asked since the pause is counted from when it was asked. An answer that came during the pause is read before the look, as asyncio takes what has come before the timers that are due.

The TypeScript node has no transport, and nothing changes there.

**What it does not cover:**

- **Time before the look was due.** Of each hold, up to a quarter of the `silence` still counts, and a hold that is over before the look is due counts whole. Many short ones can still make a silence.
- **A peer that is gone is found later by the clock** if this server is held meanwhile: with a `silence` of 1 s, held 0.3 s after each 0.24 s, after 2.2 s and not 1.1.
- **The other end.** A peer that is owed an answer by the server that was stopped counts that as silence, which it is, and dials it again.
- **Other times that go by the clock,** as before: that of a dial (`connect_timeout`), the second after which a piece of a snapshot goes again, and how long entries that arrived are taken to be being answered.

**Review.** One independent review, in its own copy, found nothing unsafe, and changed the design. At first a look that was late by a quarter of the `silence` dialed nobody, in case an answer was here and not read yet. With holds in step with the looks, each was late, and a peer that was gone was not found in 12 s, 3 of 3 runs. In none of the reviewer's 72 runs without that rule, plain and with TLS, did an answer that was here come too late, so it went. The review also found that two older tests failed with the change, always: they compared the count for equality. It found a test that failed 11 of 56 times under pauses, and that the text said more was left out than is.

**Tests:** 6 in Python; without the change 2 fail, and the others show that a peer that is gone or mute is still found, and that an answer is read first. Two older tests of the count were changed. **Mutants:** 7 in Python. An older one, `never_silent_once_a_part_came`, set the count in the future, which the change takes back to now. It is made in another way.

## Calls that wait for one dial

2026-12-29. A `Client` has one connection to each server, which its calls share. While one call dialed, the others waited for a lock. If the dial failed, each of them then dialed the same address itself, one after the other. That is quick where a server refuses. Where nothing answers, as when its machine is gone, each took the `connect_timeout` of 1 s, while the call's own 10 s ran.

**Measured** on this Mac, on Python 3.11 and 3.15: a new client whose first address answers no dial, and whose second leads. The dial was held by the script, not by a network.

| calls at once | before | now |
| --- | --- | --- |
| 1 | 1.1 s | 1.1 s |
| 4 | the last after 4.1 s, 4 dials | all after 1.1 s, 1 dial |
| 16 | 7 raised `OutcomeUnknown` after 10 s; median 9.1 s; 10 dials | all after 1.1 s, 1 dial |

With a timeout per call below 1 s, no call ever got past that first address: 6 of 6 failed, one after the other, with 0.4, 0.5 and 0.9 s. Now the first fails and the rest are answered.

**The change** is in `Client._conn`:

- **One dial is one task,** and its end, good or bad, is that of every call that waits for it. After one that failed they all go on to the next address together.
- **A call that gives up** disturbs neither the dial nor the others, whether it began the dial or not. With the last one the dial ends, and the client goes on to the next address.
- **`close()`** ends the dials in progress. Before, one that ended later left its connection open.

The TypeScript side has no client, and nothing changes there.

**What it does not cover:**

- **A server that goes mute with the connection open.** A call leaves it after `attempt_timeout` and 0.5 s, 2.5 s by default. Calls with less time than that never do: with 1 s each, 5 of 5 failed, before this change and after it, though another server would have answered. (Fixed since: "A server that goes mute is left by short calls too".)
- **A call made when the client is closed,** or going on then, still opens a connection, which stays until `close()` is called again. (Fixed since: "A closed client is closed for good".)
- **Errors that are not the network's,** as for a port that cannot be: all calls that waited raise one and the same exception object, not one each.
- **A network that loses the packets** was not tried, only a dial that is held, and with TLS a server that takes the connection and says nothing.

**Review.** One independent review, in its own copy, confirmed the first table and changed the design. At first a dial went on after its last call had given up, and later calls waited for it: with the server back meanwhile, a call with 0.6 s failed that had been answered at once before. And `close()` waited for the dials before it took the connections, so one that a call began just then could stay open for good. Both are changed. The first correction had a fault of its own, which the reviewer's scripts found when they were run again: a call in the same step of the loop was given the half-open connection of the dial that was given up, and failed with an `AssertionError`. In the reviewer's 1,500 rounds of calls cancelled, begun and closed at random, some 350 left a connection open before this change, and none does now. The corrected design was run against those scripts, not reviewed again.

**Tests:** 14 in Python, of which 10 fail without the change, some of them because they look at the dial itself. **Mutants:** 18 in Python.

## A server that goes mute is left by short calls too

2026-12-30. A `Client` leaves a server that has not answered an attempt for `attempt_timeout` and half a second, 2.5 s by default. A call with less time than that gave up first, and the next one asked the same server again. So where a leader froze with its connections open, as a stopped process does, a program whose calls had 2 s or less went on asking it for as long as it stayed so, though another server led within a second.

**Measured** on this Mac, with three server processes, the leader stopped with SIGSTOP for the 8 s that the script ran. The first call answered after it, on Python 3.11 (two runs each now, one before):

| time of each call | before | now |
| --- | --- | --- |
| 0.3 s, one at a time or four | none was | 2.8 s |
| 1 s, one at a time or eight | none was | 3.1 s |
| 2 s | none was | 4.1 s |
| 3 s | 2.6 s | 2.6 s (one run) |

Throughput is within a few percent, up and down from run to run: some 11,600 calls a second one at a time, and 54,000 with 64.

**The change** is in the client's `_Conn`. It knows since when its server has said nothing though asked, whether or not those who asked still wait. Once that is as long as an attempt has, the next request is not sent to it, and its call goes on to the next address.

- **What counts as said** is any part of a frame, so a large answer on a slow way counts as it comes, and so does an answer that nobody waits for any more. After it the count begins anew, if something is still asked.
- **A call that waits already** has all the time of its attempt, as before.
- **Before a server is left so,** the client waits 10 ms and reads. If this process itself was held, the answer is here and not read yet.
- **The connection stays open.** A server that is come back to is asked, and has as long again.
- **`Admin`** asks each server once, with a time of its own, and does not count.

The TypeScript side has no client, and nothing changes there.

**What it does not cover:**

- **It takes as long as an attempt, and then the end of the call that waits:** just under twice 2.5 s for calls of just under 2.5 s. A smaller `attempt_timeout` makes it shorter.
- **A request that takes longer than an attempt to reach the server** looks like silence, as nothing tells how much of it has gone. If its caller gave up, a call that begins after 2.5 s asks another server, is sent back, and loses some 60 ms, or fails if it had less.
- **A server that says something and answers nothing of use** is not mute.

**Review.** One independent review, in its own copy, confirmed that short calls are answered, and changed the design. At first those who waited were told too, by a timer, as soon as the server had been silent for 2.5 s, which made it 2.6 s in each row. Over 150 kB/s a query of 130 kB that began behind one of 480 kB, whose caller had given up, then failed in 4 of 4 runs on 3.11, where before it was answered after 2.4 s: it was sent twice. So the timer went, and with it a race. The review also found that what could not be encoded, and the answer to a request over the frame limit, left the server owing an answer that it did not owe, and that a client whose own loop had been held left a server whose answer had come. In the reviewer's scripts for these the client now makes the attempts it made before, and no more. The simpler design was run against those scripts, not reviewed again.

**Tests:** 17 in Python, one with a real server that is frozen. Without the change 7 fail, 3 of them because they give the connection a time that it did not take. **Mutants:** 17 in Python. An older one, `client_fails_every_request`, has its code in another line, and was moved with it.

## A call that gives up keeps its session

2026-12-30. A `Client` numbers its commands in sessions, which the servers keep in a table of 10,000. A call that gave up let go of its session, and the next one registered another. That was safe, but a session makes room only once idle for 60 s, so a program whose calls gave up soon filled the table, and then no other client could open one. Calls shorter than a registration never had a session at all.

**Measured** on this Mac, Python 3.11, three server processes, for 10 s; then another client makes one call (one run each):

| calls | before: applied | another client | now: applied | another client |
| --- | --- | --- | --- | --- |
| 16 at a time, 4 ms each | 1 of 35,829 | `SessionLimit` | 25,426 of 35,857 | 1.3 s |
| 16 at a time, 10 ms each | 1 of 14,752 | `SessionLimit` | 13,429 of 14,608 | 0.08 s |
| 4 clients with 16 each, 20 ms | 1 of 30,656 | `SessionLimit` | 30,402 of 30,528 | 0.04 s |

Each client now takes 16 sessions. Nearly all of these calls still give up, as the answer takes longer than they have. With 1 s each the rate is the same, 6,700 to 8,700 calls in 6 s before and 7,100 to 8,500 now, where nothing stalled. In 3 of 8 runs before and 2 of 8 now everything stood still for a second or more, and what waited gave up; why is not known.

**The change** is in `Client`:

- **A session goes on to the next call** however the last one ended, unless the servers said that it is gone, another's, or ahead. The next command has the next number, so one that was given up on is applied before it, or is refused as older. Before, it could also come after it.
- **A registration outlives its call** if a server has been asked: the answer is taken, and the session is there for the next call. It is not tried again for a call that is gone, nor does it wait at a dial or in line for the client's rate, and it ends when the client is closed.
- **A call takes a session that is registered,** and only without one a session that is being registered.

The TypeScript side has no client, and nothing changes there.

**What it does not cover:**

- **`SessionExpired` can reach a call after one that gave up,** if the session was evicted in between, as it could after one that was answered. Before, that call began anew.
- **After `reload_tls()` to another name** the calls that find a session of the old name fail with `WrongSession`, once for each such session, now also for those whose call gave up.
- **A registration answered later than an attempt has,** 2.5 s, leaves its session unused in the table, as before.
- **A client that is closed** leaves its sessions there until they have been idle, so a program that makes a `Client` for each call still fills it.

**Review.** One independent review, in its own copy, confirmed that commands are applied once with leaders frozen and killed, and changed the design. At first a session that had not been registered went back among the ready ones, and a registration went on for up to 10 s by itself:

| | before the change | first design | now |
| --- | --- | --- | --- |
| a table of 4, 16 calls at once, then 160 one by one | 160 answered | 40 | 160 |
| one session ready and 15 registrations that hang, 64 calls of 0.1 s | 64 answered | 4 | 64 |
| a rate of 2, 16 calls of 0.2 s that give up, then 5 queries of 3 s | 5 answered | 3 | 5 |
| answers to registrations take 3 s, 2 calls of 1 s: sessions in the table | 2 | 8 | 2 |

The new design was run against its scripts, not reviewed again. In three runs of 40 s with leaders frozen and killed, on 3.11 and 3.15, 9,853 commands were acknowledged, none was lost, applied twice or answered with another's, and the clients had 16 sessions.

**Tests:** 18 in Python, one with real servers. Without the change 15 fail, 7 of them because they look at what it added. **Mutants:** 25 in Python. Three older ones, `session_lost_with_each_refusal`, `another_s_session_kept` and `refused_callers_not_in_line`, were anchored anew.

## A server that is far behind takes a snapshot

2026-12-30. "A server that is far behind does not lead for long" left open that a follower that applies more slowly than entries come keeps them all: it has said that it holds them, and its log grows, on its disk and in its memory, for as long as the load lasts.

**Measured** on this Mac, Python 3.11, three server processes, 64 clients writing 1 KB values, one follower that takes 5 ms for a command, ten times what the leader takes. What that one has to apply, every 10 s or so, one run each:

| keys | | to apply, by the entry | most on its disk | its memory at the end | writes/s |
| --- | --- | --- | --- | --- | --- |
| 2,000, for 60 s | before | 7,056, 13,880, 19,705, 26,921, 33,335, and rising | 46 MB | 289 MB | 758 |
| | now | 5,216, 7,017, 8,500, 10,170, 10,490 | 16 MB | 128 MB | 783 |
| 10,000, for 100 s | before | 7,688 to 60,059, and rising | 81 MB | 239 MB | 748 |
| | now | 4,393 to 19,808, then 4,415, then up to 26,417 | 45 MB | 227 MB | 747 |

**The design:** it need not apply what the leader's snapshot covers, nor keep it.

- **The node** (`offerSnapshot`, `offer_snapshot`): a leader sends its latest snapshot to a server that may hold every entry, marked `skip`. A follower installs a marked one if it is past what it has *applied*; any other, as before, only if it is past what it knows to be committed. It keeps the log after the snapshot, and its commit index. Nothing that it has said changes: a snapshot holds committed entries alone. Without the mark nothing is different, so all older recordings replay as they were.
- **An offer ends** only with an answer that names that snapshot, as the server holds the entries all along. Nothing sends a lost piece again until the host asks again.
- **One that comes to be needed,** as the leader has cut what that server lacks, goes on without the mark. `withdrawOffer` drops one that is not.
- **The server** says how far it has applied (`applied`, in its answers) once it has over 10 s to apply, and over 4 times what its state machine last took to restore one. As with `behind`, only to one that said in its hello that it takes it, so no older server is sent the field or the mark, and the protocol's version stays.
- **The leader** offers its snapshot if that covers half of what the server has to apply. A piece again is sent after 10 s. It takes no snapshot for this. So each is sent once, unless another leads meanwhile, and since a leader takes one when its log has grown to 4 times its size (`snapshot_expansion`), this adds a part to what is sent anyway.
- **Not to one that it needs:** if, of the voters heard from within an election timeout, the others are no majority, it offers nothing and withdraws what it offered.
- **In the log:** `snapshot_offered`, once for each.

**Rejected,** also in "A server that is far behind does not lead for long": a follower that confirms less, as an entry is then on fewer disks; and a cluster that goes at its slowest server's pace.

**What it does not cover:**

- **With another of three servers down** the log of the slow one grows as before, until that one is back.
- **The bound is what makes the leader take a snapshot,** so it grows with the state.
- **A transfer that takes longer than a leader leads** begins again with the next. With 100 MB, and snapshots every 22 s, before each of which the leader has another lead, 6 offers came to nothing. That was with `snapshot_expansion` at 0.15; at 4 it would take several MB/s of writes, which was not run.
- **The time to take one in** counts what the state machine takes, not the reading of the text, 0.9 s for 143 MB.
- **It is still slow,** and falls behind again.

**Found with real servers alone:** a follower answers a snapshot's last piece twice, first with what it holds, before its disk is done. That names no snapshot, and the leader took it for the end, so the slow server never got one. The simulator's disks do not do that.

**Review.** One independent review, in its own copy: no violation in 14,000 seeds with slow servers and leases, transfers, new servers, load and no batching, nor in some 60,500 operations over 7 runs of real servers with kills, power cuts, pauses and partitions; a healthy cluster is as fast. It found two serious faults:

| found | then | now |
| --- | --- | --- |
| one of three down, 8 MB of state: an offer to the slow one, whose answers to heartbeats wait behind a piece of 1 MB | the leader is deposed, 1.4 to 1.6 s without a write each time, and the next leader does the same | no offer, and no gap over 0.3 s, in 3 runs of 75 s |
| the slow one is put back on the version before, with an offer under way | refuses the marked piece for as long as that leader leads: still at entry 70 of 243,000 | catches up, 1.6 s behind |

Of the rest: the text of an offer that nobody asks for any more was kept for the term; the log named the newest snapshot and not the one sent, every 10 s; and 6 of its 23 planted bugs were missed, all caught now. Without the two faults' fixes their tests fail. The new design was run against its scripts, not reviewed again: 2 runs of 60 s with kills and power cuts, 16,787 operations and 160 snapshots taken so, and 4,000 seeds, without a violation.

**Tests:** 11 in TypeScript, one of 60 seeds of a new fault mix, `skips`, with one server that is slow; 17 in Python, 10 of them with servers, and a recording of that mix. **Mutants:** 28 in TypeScript, 57 in Python. Fourteen older ones in Python and 12 in TypeScript were anchored anew.

## A port stays with the test that picked it

2026-12-30. "Ports that the system gives to no one" left open that two processes pick one port. With three suites side by side on one Mac, three tests failed in one run: two as `address already in use`, and one of the operations guide that waited 60 s for the cluster that it had set up, which a server without its port would explain. With a range of ports for each suite they passed.

`free_ports` tried each port, and let it go again for the server. Until that had it, or while it was down, another process could pick it.

**Measured** on this Mac: 8 processes that begin as suites do, each picking 9 ports 255 times, some 2,300 in all as a suite does. It serves them, stops one and starts it again. Three runs each way:

| | rounds in which a server did not get its port |
| --- | --- |
| before | 150 of 6,120 (274 in the reviewer's three runs) |
| now | 0 of 6,120 |

**The design:** a process holds each port that it has picked for as long as it runs, by a lock on one byte of a file in the temporary directory, the byte with the port's number. Others pass over it. The system lets go of the locks of a process that ends, also if it is killed. In the tests alone.

**What it does not cover:**

- **Only processes of one user with one temporary directory** see each other's locks.
- **Some 8 suites at once** pick all 20,000 ports between them. One that begins then is told that there are not so many free; those that run go round among their own. A long run of the fuzzer uses them up too, at 2 to 6 a round.
- **The file deleted while tests run:** those that begin later do not see what the others hold.
- **Anything else that takes a port by its number,** as before.
- **That the test of the guide failed for this,** then and once before: its message does not say why the cluster was not up. (It does since: "Tests that gave a client too little time".)

**Review.** One independent review, in its own copy: no claim was lost in a whole suite in four processes, and the new tests did not fail in 360 runs, up to four at once. (With six at once, two tests of the next version failed once each in 48 runs, as they counted on ports that another copy could have: rewritten, none in 200 with eight at once.) It found that the first version opened its file with the first port, so the fuzzer's first round found a file left behind, 4 of 4 times, and that two older tests, which look at the first ports, failed beside a suite that had been there, 10 of 10. Now the file is opened at the import, and those two tests look only at ports that are their process's own. A test did not notice if a process let go of its ports with the next ones that it picked, and any failure of a lock was called a port that is taken: both are fixed.

**Tests:** 3 in `test_transport.py` (`PortsTest`), 2 with real processes; two older ones were rewritten. **Mutants:** 7.

## A catch-up is told of when it begins

2026-12-30. On `97e42b6` one part of the Mutants workflow failed: `test_members_and_leaders_changed_and_refused`, a test of what a server logs, failed with no error planted. Its log does not say how.

**Measured** on this Mac, 14 of that test at once beside 40 busy loops: 8 of 196 runs failed, all in the same way. The leader logged that `catching up server None ended: promoted`, and never that it began. It failed in the same step on `9cf7940`, 1 of 77, so the commit was not the cause.

What a server logs of its members it finds by comparing the node before and after each batch. A server that was just taken out may hold the very entry that took it out. If it is added again, and an answer of its waits behind the request, it is caught up in the batch in which that began, and of the catch-up nothing is left to see. A busy machine does that at times.

**The change:** `catch_up_started` is logged when the node takes the request, not after the batch, and `catch_up_ended` names the server that was then begun with. Nothing else changes, in the node nor in what is done.

The test also counted on one leader throughout, with elections of 150 to 300 ms: with the change made, 2 of 588 runs still failed, one as the members were changed. It has elections of 1 to 2 s now, as its neighbour had.

| | runs that failed |
| --- | --- |
| before | 8 of 196 |
| the log corrected | 2 of 588 |
| and longer elections | 0 of 588 |
| longer elections alone (the reviewer's runs) | 1 of 980, by the log |

So that test hardly shows the fault any more. A new one does each time: in it the answer always waits behind the request.

**What it does not cover:** the other events are still found by comparing, `transfer_started` among them. A handover that succeeds or times out ends in a later batch than it began in. But if a message of a newer term waits behind the request, the leader steps down for that, and the handover is not told of; so it was before.

**Review.** One independent review, in its own copy, found no event lost, doubled or misnamed by the change, also with a newer term in the same batch, a catch-up given up and begun again in one, and a log handler that raises. It found that two of the three ways to add a server, by an administrator and with an address, had no test of what is logged, and that a sentence here about handovers was false. Both are corrected.

**Tests:** 2 in Python, one with real servers, and three older ones look at more. **Mutants:** 7; `not_begun_unsaid` was anchored anew, and `catch_up_said_each_round` rewritten.

## A server told why it is refused is no finding

2026-12-30. `python -m tests.fuzz --seed 1 --rounds 1` reported "answered a hello alone" twice. The fuzzer took any answer to a connection that says no more than a bad hello for a fault. Since "A refused server is told why", a server answers one that names the server it is from, so the fuzzer was wrong and not the server.

**Measured:** 80 rounds, in six runs of a minute from seeds 1, 41, 81, 121, 161 and 201: 5 such reports in 4 rounds, all of a hello from a server without an address there, and no other finding. The short run in the tests did not meet one.

**The change** is in the fuzzer alone. It reads the hello it sent. If that names a server, on a port that takes servers and without TLS, one answer is right: `{"refused": "refused server N: ..."}`, with that number, a reason and nothing else. Any other answer is a finding, as before, and so is a second one within 50 ms of it, or one that is not JSON, which it did not look for before. With TLS the fuzzer has only clients' certificates, and on a client port no server is expected, so there nobody may be told anything.

After it: 81 rounds from the same seeds, no finding. The count `told why` shows that the case still occurs.

**What it does not cover:** that such a server *is* told is not asked for here, as on a busy machine the answer can come after the fuzzer has gone; `test_refused` and `test_transport` test that. Nor is the reason itself checked.

**Review.** One independent review, in its own copy, compared what the fuzzer reads in a hello with what the server does for 12,000 of them, and ran 44 rounds from other seeds: no false alarm. It found that a second answer was missed if it came only 10 ms later, and one that is not JSON at all; both are looked for now.

**Tests:** 3 in Python: what may be answered, that such rounds find nothing, and that ten wrong answers are found. **Mutants:** 14.

## An upgrade asks again for a handover

2026-12-30. On `74fb529`, which changes only the fuzzer, one job of nine failed: Python 3.11 on Linux, in `test_from_older_versions_to_this_one_and_back`, with "server 1 did not take over in time. It still may, if the word to do so is only late".

The test upgrades a cluster as `README.md`, "Upgrading", says. It asked the leader once to hand over, and took it that whoever led a moment before still did. A leader gives a handover up after its longest election timeout, here 300 ms, so that it does not refuse writes for long, and `transfer` says so. On a busy machine that happens, and so does an election between two looks. Neither is a fault of the servers.

**Measured** on this Mac, 14 of that test at once beside 40 busy loops: 12 of 28 runs failed, 6 as nobody led at that moment and 6 as the server to hand over to led already. The message of the job on GitHub did not come up in them; a test plants it, and see the review.

**The change** is in the test, and one sentence in the guide. The test looks at who leads, asks, and if it is refused or too late, looks again. The third time it fails, with the reason: one that often does not hand over is a fault. `README.md` tells the operator to do the same. After it: 0 of 28.

**What it does not cover:** `transfer` itself still asks once, and leaves it to the operator to ask again. That a roll does hand over is not asked for, as an election may come first. A fault in a small part of the handovers can go unseen, as it could before.

**Review.** One independent review, in its own copy, looked for a fault behind it and found none. Of 1,579 handovers between this version and the older ones, each way, with TLS and leases and without, on a quiet and on a slowed machine, none was too late, and 4 were refused as the other led already; of 212 more under the load above, 2. With the other server stopped for 0.3 to 1.2 s just after the request, the message of GitHub came 4 times, and a later request always worked. The review found that the first fix, which asked for up to 60 s, hid a handover that failed 7 times in 10, and that its own test, with real servers, failed under load (29 of 112). Hence the limit, and a test without servers.

**Tests:** 2 in Python, and the one that failed. **Mutants:** 7.

## A closed client is closed for good

2026-12-31. `Client.close()` closed the connections, and the calls under way took that for a server that had gone: they dialed again and went on until their own time was up. The connection they opened then stayed open, as nobody closes a client twice. A call made after `close()` did the same.

**Measured** on this Mac against one server of the script's, with a call of 1.5 s and an `attempt_timeout` of 0.3 s, closed after 0.1 s:

| the server | call | before | now |
| --- | --- | --- | --- |
| does not answer | under way | `OutcomeUnknown` 1.4 s later, the command sent 3 times, a connection left open | `OutcomeUnknown` at once, sent once, none |
| says it does not lead | under way | the same, sent 29 times | at once, sent twice, none |
| answers | made after | answered, a connection left open | `RuntimeError`, nothing sent |

Two more ways to leave one open came up. With 18 MB of a command not read by the server, the socket was still open a second after `close()`, and would be until the server read it. And a `close()` that was itself cancelled, as by a timeout around it, left 2 of 3 connections open for good.

**The change** is in `raft_kv/client.py`:

- **`close()` ends the calls under way** as if their time were up at that moment, wherever they wait: `call` raises `OutcomeUnknown` and `query` `ReadAborted`, with "the client was closed".
- **A later call** raises `RuntimeError`, before anything is sent. It is a fault of the program, so it is none of the errors after which one tries again.
- **All is cut before `close()` first waits,** so whoever is cancelled there leaves nothing.
- **What the server has not read** is dropped with the connection, as it was with TLS already.
- **`Admin.close()`** had the last two faults too, and has the same two changes.

The TypeScript side has no client, and nothing changes there.

**What it does not cover:**

- **A program that used a client again after `close()`,** which worked by accident, now gets the `RuntimeError`.
- **An answer that comes in the same moment** as the `close()` can be lost, as one that comes with the timeout can. `close()` does not wait for answers; a program that needs them waits for its calls first.
- **Its sessions** stay in the servers' table until they have been idle, as before.
- **A server that is not told.** On this Mac, a connection closed with megabytes on their way was at times still open for the server 20 s later, with nothing more to read, though the client's socket was gone. The old client did the same. A server closes such a one when it has been idle for long enough, as any other.

**Review.** One independent review, in its own copy, ran over 20,000 rounds of calls, cancels and closes at random against servers that answer, refuse, hang and never read, plain and with TLS: nothing was left, and no command that may have been applied was said not to be. In 460 rounds before the change, 280 left a connection open. It found that with three or more `close()` in overlap a query could raise a bare `CancelledError`, as each put the end of the calls off by a step and the dial ended first; now only the first ends them. It also found that `Admin.close()` still left connections when it was cancelled, and that the table did not name its `attempt_timeout`. The corrections were tested, not reviewed again.

**Tests:** 16 new in Python, and 4 older ones that described what was before were changed. **Mutants:** 15 new. Of the older ones 10 were changed, as their code moved.

## A new server at work on its disk is waited for

2026-12-31. A leader gives up on a server that is being added once it has taken nothing in 10 checks in a row, an election timeout apart: after 1.65 s at the default timeouts. What a server takes it answers for once it is on its disk. So a server was given up on though its disk was at work all the while, and the operator had to add it again, each time going on from what it had.

**Measured** on this Mac, with real servers, 10 MB of entries for the new one to take, and its syncs made slower by the script; it is added again whenever it was given up on. One run each, 14 clusters side by side:

| the new server's disk | before | now |
| --- | --- | --- |
| each sync takes 0.5 s | 2.0 s, 1 try | 2.0 s, 1 try |
| 1.0 s | 4.1 s, 2 tries | 4.1 s, 1 try |
| 2.0 s | 8.0 s, 5 tries | 8.0 s, 1 try |
| 3.0 s | 9.0 s, 4 tries | 12.1 s, 1 try |
| takes 2 MB/s | 5.2 s, 2 tries | 5.2 s, 1 try |
| takes 1 MB/s | 10.2 s, 5 tries | 10.2 s, 1 try |
| is well, but for one sync of 2.5 s | 2.6 s, 2 tries | 2.6 s, 1 try |
| the same, of 4 s | 4.1 s, 3 tries | 4.1 s, 1 try |
| hangs from the third sync on | given up on after 1.7 s | after 6.5 s |

In these, only the log's syncs were slow. With every sync slow, 1 run each: a server that is added with `add --at`, so that it first takes the others on (below), 7.0 s and 5 tries before, 7.1 s and 1 try now with syncs of 1 s; one that takes a snapshot, with syncs of 2 s, 14.1 s and 9 tries before, 16.1 s and 1 try now.

**The change:**

- **A server says that its disk is at work** when an answer to its leader waits for a sync that has taken an election timeout: a message `AtWork`, with nothing else in it, at most twice in an election timeout. The leader's node asks its host (`Host.working`, in both languages) at each check whether it was said since the last, and if so the count of checks begins anew.
- **Also while it takes a peer on.** The id of a peer's directory goes to the disk before anything from it is read, one peer after the other, so there is no answer yet that could wait. A server that was not told of before (`add --at`) is dialed first as it is added.
- **For 200 checks at most** (`CATCH_UP_WORK`), 30 s at the default timeouts, until its log grows. A server that is started again and again, each time before its snapshot is on its disk, says so for good, and takes the same pieces each time.
- **It promises nothing.** A copy of a held answer cannot go before the server's term is on its disk, as it names it, and that is the first sync of a new server. This can. It goes to no node, counts for no majority, no read and no lease, and a leader does not stay in office for it.
- **Not from a disk that has hung:** once it has finished nothing for `copy_limit` of the new server, 5 s by default, and also where that is None, it is said no more, and the leader gives up ten checks later.
- **Older versions are not told.** They would end the connection at a message that they do not know. A server says in its hello that it takes this (`takes`, `"work"`), so the version of the protocol stays. With either of the two older, all is as it was.

A host may leave `working` out, as the simulator does; the recordings are as they were.

**What it does not cover:**

- **The ten rounds.** While others write, a server whose syncs take longer than an election timeout never has a short round, and is given up on after ten, as the dissertation intends: with syncs of 1 s and 5 writes a second, not added in 30 s, before and now. It takes longer until it is given up on: 12.1 s with syncs of 1 s, and 48.1 s with syncs of 4 s, where that was 1.7 s.
- **A write that takes over 5 s.** What goes to the disk as one, such as a snapshot with the syncs that belong to it, counts as one: a snapshot of 40 MB on a disk that takes 4 MB/s was given up on after 6.8 s, and added at the 3rd try, where it was the 6th (the review's run). A larger `copy_limit` on the new server covers it. (Fixed since: "A snapshot is written in parts".)
- **Another cannot be added meanwhile,** as before, and that can now last longer: 5 s more for a server whose disk hangs, and 36 s in all for one that was started again every 2.5 s, where it was 1.7 s.
- **It can take longer in all:** with syncs of 3 s, 12.1 s instead of 9.0 s. Why was not found out.
- **A server held otherwise,** as by a state machine that takes long to restore, or with `disk_thread=False`, where the loop itself waits for the disk, says nothing meanwhile.

**Review.** One independent review, in its own copy, found nothing that touches safety, and that older versions of either side are never sent this. It changed the design. At first a server at work was waited for without end: one that was started again every 2.5 s held up all other additions for the 60 s that the review watched. At first, too, nothing was said while a peer is taken on (3 tries with `add --at` and syncs of 1 s); all that is on its way to the disk counted as one sync, so a snapshot with syncs of 2 s was given up on after 8.6 s; and only a server that is no voter by its own log said it, so not one that was removed while it was down, and is added again. And word of it could lower what had come at most, so that the same bytes counted twice. All was run again after the changes, with the review's scripts.

**Tests:** 15 in Python and 2 in TypeScript. **Mutants:** 38 in Python and 6 in TypeScript.

**The test on GitHub.** On `acead65`, `test_it_goes_only_while_an_answer_waits` failed on Ubuntu 3.15, against the installed wheel: it held that nothing is said once the held syncs are let go, though a sync of the machine's own may take longer than an election timeout too. With every ninth sync 0.5 s longer it failed in 4 of 4 runs, and in 0 of 4 now: it holds that each word goes while a sync has run for as long as that. `test_how_long_it_says_so_while_it_takes_others_on`, which waited by the real clock, has one of its own.

## What the program raises reaches who asked

2026-12-31. A server calls functions of the program's: queries, `apply()`, `authorize`, `snapshot()` and `restore()`. What they raise is an answer to who asked. Two kinds were not: `StopIteration`, which a future of asyncio does not take, and what is no `Exception`, such as `CancelledError`, `GeneratorExit` or a class of a library's own. A bare `next()` on something empty raises the first; to ask a cancelled future for its result raises the second.

**Measured** on this Mac with real servers, on 3.11 and 3.15:

| raised | by | before | now |
| --- | --- | --- | --- |
| `StopIteration` | a query in process, 3.11 | the server stops, and others that wait get `ServerStopped` | `QueryFailed` |
| | the same, 3.15 | a `RuntimeError` of asyncio's | `QueryFailed` |
| a subclass of it | a query in process, 3.11 | **returned as the result:** its text | `QueryFailed` |
| | the same, 3.15 | the `RuntimeError` | `QueryFailed` |
| `TimeoutError` | a query in process | `ReadAborted`, "no answer within" a time that was not up | as it is |
| | `apply()`, for a `propose()` in process | `OutcomeUnknown`, though it changed nothing | as it is |
| no `Exception` | a query, in process or a client's | `ReadAborted` once its time is up | `QueryFailed` at once |
| | `apply()` | `OutcomeUnknown` once its time is up, though it changed nothing | `CommandFailed` at once |
| | `authorize` | the client's call times out | `Forbidden`, and the log says that it raised |
| | `snapshot()` | `take_snapshot()` waits out its time; only asyncio logs it | `SnapshotFailed`, and the log and a metric say so |
| | `restore()` of a snapshot that came | **the server goes on without that state,** and applies what comes next to the one that it had | it stops, as for any other fault there |
| | the same at its own start | it goes on with an empty state | it does not |

**The change:** all five take whatever is raised, but `KeyboardInterrupt` and `SystemExit`, which are to end the program and go on up, as before. In process, an `Exception` still reaches the caller as it is, the very object. `StopIteration` and what is no `Exception` come as `QueryFailed` or `CommandFailed`, with the name and the text, and what was raised as the cause: a caller given a `CancelledError` would take itself for cancelled.

**In no session's record.** What an `apply()` raises that is no `Exception` is answered and not recorded, so that a repeat of the command is applied, as before. Older versions have it in no record. If this one had, a repeat that succeeds, as the state may have changed since, would be applied by the servers of the older version, and by one that starts from a snapshot of theirs, and by no other: they would come to different states, for good.

**Around these,** what is no `Exception` is caught too where it would now stop a server that went on before: from a handler or filter of the program's log as the server tells of an event, from the text of what was raised, and from a result that raises as it is written, a lazy dict say, which is `BadResult`.

The TypeScript side has no server, and nothing changes there. Its node, as the one in Python, lets what the host raises go up.

**What it does not cover:**

- **A command said to have failed can be applied after all,** if what was raised is no `Exception`, and a copy of the command that was sent before and given up on comes to the log later. Before, its outcome was said to be unknown.
- **An `apply()` that raises after it has changed something** leaves that, as before, whatever it raises.
- **A program that catches a `SystemExit` of its `apply()` and runs the loop on:** the server has skipped that entry, as before.
- **A handler that raises while the server starts,** what `wall_clock` raises, and what a handler raises on a warning, are as they were ("What a server logs").

**Review.** One independent review, in its own copy, changed the design. At first these errors went into the session's record: it showed with the sessions of both versions that a repeat then brings servers to different states, even once all are new. It found that a handler of the log that raises a `CancelledError` stopped all three servers at the next change of leader, which had gone on before, and that `stop()` did not return then; that a program's own `TimeoutError` was taken for the end of the call's time; and the two ways around `apply()` that are named above, of which one kept a cluster from starting again. It also asked for the cause, and corrected the table.

**Tests:** 11 new in Python, and an older one changed. **Mutants:** 33 new, and 5 older ones changed.

## A snapshot on its way is not replaced

Dated 2026-12-31. A test that adds a server over a slow way (`test_while_a_snapshot_comes`) failed once in a full run. Under load it was given up on in 8 of 392 runs, on the last two commits alike. Three faults in the leader did that, and none of them needs load.

**Measured:** real servers on this Mac, one that leads and one that is added over 1 MB/s, election timeouts from 400 ms, heartbeats of 40 ms, values of 0.5 MB, the whole snapshot in one piece. Time until it votes, and tries.

| case | runs | before | now |
| --- | --- | --- | --- |
| a snapshot of 13 MB, and a newer one taken 2 s after it began to come | 2 | 25.5 s, 2 tries | 13.2 to 13.3 s, 1 try |
| the same, 8 MB | 1 | 15.4 s, 2 tries | 8.2 s, 1 try |
| 13 MB, none taken, and the server added within 2 ms of a quorum check | 2 | 13.3 s, 2 tries | 13.2 to 13.3 s, 1 try |
| 8 MB, each answer 100 ms late, a piece sent again after 5 s, not 1 | 8 | 12.1 to 12.3 s, 1 try; 4 of the 8: 18.2 to 18.3 s, 2 tries | 12.1 to 12.4 s, 1 try |
| nothing of the kind | 1 | 13.2 s, 1 try | 13.3 s, 1 try |

**The causes:**

- **The leader replaced a snapshot that was still coming.** It drops a transfer still at its first piece once 10 quorum checks have not heard from the server, as that may be down for long ("A snapshot kept from its first piece"). A server that a large piece comes to over a slow way is silent for longer. If a newer snapshot had been taken, that went after the first, whole.
- **The count of what had come was lost.** Where there was no newer one, the leader sent the same piece anew at its next heartbeat, and the transport knew that it was on its way. But if the leader looked at the server between the two, it asked how much had come of entries, and not of a piece. The count began again from there, and had to pass all that came before.
- **Entries that were refused were held back.** A new leader that has no answer for a heartbeat goes back to the entries that it kept from before its snapshot, and sends those. A server that lacks what they follow on refuses them. Entries that were sent and have come are taken to be being answered for as long as they took to come. The leader looked at these again only once the snapshot was installed, seconds later, so it took them to have come only then, and held back the entries after the snapshot for up to a `silence`.

**The change:**

- **More of a first piece that comes is as good as an answer** for that count, in both languages, where the host can tell (`Host.arrived`): only more than ever came. A server that is down takes nothing, and the next piece to it is of the newest snapshot, as before. So the count of what has come is not lost either while more comes.
- **A refusal ends the wait for its answer,** in the Python transport: entries that follow on the entry that the peer says it lacks, and that have come, may go again. Those on their way, or queued, stay: the refusal may be of something sent before them.

A host without `arrived`, as the simulator is, sees no change, and the recordings are as they were.

**What it does not cover:**

- **Snapshots taken faster than one can come.** With a write of a few bytes every 0.3 s, a snapshot every 12 or 20 entries, and 13 MB to send over 1 MB/s, the server was not added in 40 s, before or now: when it has one, the entries after that are gone. As it is given up on less, it now also keeps the one place there is for a server being added. By default the log has to outgrow the snapshot first (`snapshot_expansion`), so the entries that are kept cost as much to send as it does.
- **Entries that nobody needs.** Those sent to a new server that has yet to answer still go before the snapshot: 3.5 MB in the fourth row.
- **A piece that has come and is not answered within a second** goes again, as before. With a relay that holds 0.6 MB, answers 100 ms late, and that second as it is by default, the fourth case takes 12 or 19 s, by the phase, in one try now (9 runs; before, 6 of 9 took two).
- **A snapshot that has come whole, and is not answered for 10 more checks,** can still be replaced by a newer one, and goes again. No more of it can come then, and a server whose process is gone looks the same. With 8 MB over 2 MB/s and answers held for 6 s, that took 11.9 s and two tries, and 11.8 s and one before.
- **Servers of older versions,** which do not say what they refuse: entries are held back from them as before.
- **Pieces after the first** were never replaced, and are not asked about here.

**Review.** One independent review, in its own copy, found nothing that touches safety, and the causes and the table as they are here. It planted a bug that no test caught: what comes to a server counted as a word from it, so that a leader that hears from nobody stayed. There is a test for that now, in both languages. It added three of the limits above, corrected the 19 s, and found that false refusals, sent on purpose every 10 ms, cost one repeat and no more.

**Tests:** 7 new in Python and 2 in TypeScript. That entries are let go after a refusal is tested in the transport alone, not with real servers. One adds a real server while a newer snapshot is taken: without the change it fails 3 of 3. Under the load of the first paragraph the older test and that one now fail in 0 of 364 runs. **Mutants:** 16 in Python and 6 in TypeScript; one older one in each was anchored anew.

## A leader whose disk is slow has another lead before a snapshot

Dated 2026-12-31. A leader answers a write once its own disk has it, and while the disk writes a snapshot, nothing after it gets there. A leader whose snapshot takes long has another lead first ("Snapshots that do not stop writes"), but "long" was only how long it holds the event loop. So with a small state on a slow disk the leader took each snapshot itself, at the same entry as all the others, and writes stopped for as long as the disk took.

**Measured** on this Mac: real servers in one process, three where not said otherwise, four writers of 10 KB values, `snapshot_expansion=2`, runs of 45 s. The disks are made slower by the script: so many MB/s, or so long for each sync. "Stopped" is the sum of the gaps over 0.15 s between answers.

| state, disk, shortest election timeout | runs | stopped before | now | leaders changed, now |
| --- | --- | --- | --- | --- |
| 4 MB, 4 MB/s, 150 ms | 3 | 6.3 s | 3.1 to 4.8 s | 5 or 6 times |
| 4 MB, 4 MB/s, 1000 ms | 2 | 6.3 s | 3.5 and 4.1 s | 5 and 6 times |
| 2 MB, 2 MB/s, 150 ms | 3 | 9.6 to 10.7 s | 3.5 to 4.6 s | 10 to 12 times |
| the first, five servers | 1 | 5.3 s | 3.1 s | 6 times |
| the first, two servers, or one of three down | 1 each | 6.3 s | 7.3 and 7.4 s | 0 |
| 4 MB, as fast as it is | 1 | 0 | 0 | 0 |

Before, no leader changed in any of them. The longest gap is some 1.1 s in all of the slow ones, before and now: that of the first snapshot (below), which with that of the followers after it is some 2.1 s of what is left.

**The change,** in the Python server; the TypeScript side has none:

- **The disk's time counts.** The storage keeps how long the last checkpoint took (`checkpoint_took`). If that is over the shortest election timeout, the next is slow: the leader asks another to lead first, and each server takes its own at 75 to 100% of `snapshot_expansion`.
- **Not where a change of leader takes as long.** That waits for syncs too, some four one after the other. With 0.1 s for each sync and a state of 0.2 MB, a snapshot stopped writes for 0.44 s and a change of leader for 0.42 s, so at first leaders changed for nothing. A checkpoint is slow only if it took more than four syncs of the log (`HAND_OVER_SYNCS`), by the average of the last 16 or so (`sync_usual`).
- **Not where the others cannot do without this server.** If those that are there are no majority without it, as with two servers or with one of three down, writes wait for its disk whoever leads, so it takes the snapshot as it is. A server is taken for gone if this leader has heard nothing from it for as long as it leaves the last one time (the last point here). If the snapshot holds the event loop for long too, another leads first all the same, as before.
- **The moment of the next is drawn once the disk is done.** It was drawn as the state is encoded, when nobody knows yet how long the disk will take, so the second snapshots came at the same entry too.
- **A new leader leaves the last one time for its own** by both times, not that of the loop alone. For the disk's only until its log is twice as long as makes a snapshot due: the disk may be well again.

**What it does not cover:**

- **Two servers, or one of three down.** Nothing is gained there, and as snapshots come at 75 to 100% of `snapshot_expansion` there are a few more of them: 7 in 45 s where there were 6, each with its stop. (Since "Slow snapshots take turns" they come at 100% there.)
- **The first snapshot since a start,** of which nothing is known but its size: writes stop once for the leader's, and once for those of the others, which come at the same entry.
- **Two servers at it at once.** Three servers commit nothing while two of them write a snapshot. The moments are drawn at random, and the leader does not wait for another that is at its own as it hands over. That is most of what is left after the first. It is more likely the more of its time the disk spends on snapshots, in these runs a good part. (Fixed since, where the disks have the time: "Slow snapshots take turns".)
- **One stall is taken for a slow disk** until that server's next snapshot: a leader that did not need to may have another lead once. With 5% of the syncs taking 0.3 s, leaders changed 3 and 8 times in two runs, and never before; writes stopped for 17.2 and 20.1 s, and 19.7 and 20.2 s before.
- **A longer log.** While a new leader waits, its log can grow to about twice what makes a snapshot due: after a stall of 8 s, with a state of 0.2 MB, to 4.0 times the checkpoint, where it was 2.1 (`snapshot_expansion=2`). The warning of a full disk reckons with a log that is cut when it is due.
- **A follower that is much slower than the others** is heard, so leaders change though a majority may need the one that hands over.
- **Pauses shorter than the shortest election timeout,** which may be long if that was set to be.
- **A server alone.** With `snapshot_expansion=None` all come to theirs at the same entry; there leaders changed 36 times in 45 s of nothing but snapshots, for 16.8 writes a second and not 9.0 (one run).
- **`propose()` in process** ends in `NotLeader` at a change of leader, now also where only the disk is slow.
- **A checkpoint that takes longer than `copy_limit`** (5 s) is still taken for a disk that hangs. (Since "A snapshot is written in parts" a follower's is not called hung, in the log and where readiness is asked. Who leads goes by the 5 s as before.)

**Review.** One independent review, in its own copy, found nothing that touches safety, and the table and the explanation of what is left as they were. It showed three cases that had become worse, which changed the design. After a stall of 8 s a new leader waited for twice that, and its log grew to 62 times the checkpoint, not 2. With `disk_thread=False` the disk's time was added to that of the loop, so on a disk with syncs of 20 to 30 ms leaders changed two to seven times as often, and a quarter fewer writes were answered. And the usual sync was the average since the start, so that a disk that was quick for long and is slow now had leaders change 36 to 42 times for nothing. It also showed that they changed for nothing where the others need the leader. All four were run again with its script: 4.0 times the checkpoint; no more changes than before; and none in the last two. Three of the 15 bugs that it planted lived, and are caught now.

**After the review,** a full run failed in `test_no_leader_takes_a_slow_one_and_every_write_is_answered`, for what the last of those four had led to. The leader at first took a server for gone if it was heard an election timeout before the others. But one whose disk is at work as a leader is elected says nothing to that one until its new term is on the disk, and with slow disks that is common, so the leader took snapshots itself that another could have led through. With 1% of the syncs 0.1 to 0.9 s longer that test failed in 14 of 21 runs, and in none of 21 on the parent commit; with the rule as it is above, in none of 21.

**Tests:** 8 new in Python and one that has more cases. One runs three real servers with slow checkpoints: before, the leader took all three of its snapshots as leader (3 of 3 runs), and now none is taken by a leader but the first. **Mutants:** 31 new, and 4 older ones anchored anew.

## Three tests that a machine held for a moment failed

Dated 2026-12-31. In a full run on this Mac three tests failed once each in the first half of the suite: on 3.15 those of a client's rate and of a follower whose disk hung, and with the installed wheel the first again and that of what a leader and its followers report. All passed when the half was run again. The server is as it was; only the tests change.

**Measured** on 3.15, old and new side by side, 21 runs of each, with the process of the tests stopped (SIGSTOP) at random: "held" is for 0.1 to 0.5 s, after 0.05 to 0.8 s each, and "held more" for 0.1 to 0.7 s, after 0.02 to 0.5 s.

| test | held: failed before | now | held more: failed before | now |
| --- | --- | --- | --- | --- |
| `test_a_client_over_its_rate_waits_and_another_does_not` | 6 | 0 | 10 | 0 |
| `test_a_follower_whose_disk_hung_keeps_no_leader_in_office` | 0 | 0 | 2 | 0 |
| `test_a_leader_and_its_followers_say_where_each_stands` | 0 | 0 | 1 | 0 |

On 3.11 the new ones failed in none of 14 runs of each kind. In other runs of the old ones the second failed up to 10 times in 72 when held, and the third 11 times in 96 when held more. Load alone, 28 busy loops beside 16 runs at once, failed none of them in 24 runs.

**The changes:**

- **The rate.** The test took it that no more than 41 of 60 requests are let go, and that another client has its answers after 0.6 s. But a rate allows more the longer it takes, so it now reckons with the time that went by. That alone would no longer see that a request waits longer than it should, so the test also looks at how long each is told to wait. If the other client took longer than 0.6 s, or the requests that wait were not seen to wait without a turn, all is done again with a new server, 5 times at most.
- **The hung disk.** Server 1 is to lead, and to stay in office for a second. If another was elected first, if 1 lost its office in that second or before the hung server withheld a copy, or if the second took over 1.5, the test begins again with a new cluster, 3 times at most, and then fails with the reason. An error from a server that still leads is not taken for that.
- **The reports** are of one election. The cluster has election timeouts of 1 to 2 s, not 0.15 to 0.3, and if the first leader no longer leads in the first term, by what the nodes say and not by the numbers under test, it begins again, 5 times at most. To begin again alone was not enough: with the old timeouts 2 of 24 runs, held more, had a second election in all 5 clusters.

**What it does not cover:** a fault that is there each time fails each attempt, but one that comes and goes is seen less often where a test begins again. In the review a server that wrongly sent no copies, half of the time, failed the old test in 7 of 12 runs and the new one in 2 of 12. Other tests have limits by the clock too.

**Review.** One independent review, in its own copy. The first version of the rate's test no longer saw requests wait 1.2 or 1.5 s where they may wait 1, which the old one did, and no other test there does. The one of the hung disk still failed in 6 of 108 runs, mostly as no copy was withheld before server 1 lost its office, and took any error of a proposal for a lost office. The one of the rate failed in 7 of 48 when held more. And that of the reports hid the error of a proposal that fails. All are changed as above.

**Mutants:** 1 new, a longer wait for the rate. It and the 15 older ones that name these tests are caught.

## A test that gave its client 50 ms to connect and ask

Dated 2026-12-31. `test_nor_does_it_wait_in_line_for_the_rate` failed once, with the installed wheel, in the full run for the change above ("0 != 1": the server had been asked for no session). Only the test changes.

**Measured.** Its call gave up after 50 ms, and the test took it that the client had connected and asked by then. A call that gives up before that asks nothing, as it should. With the process stopped at random for 50 to 150 ms it failed in 1 of 48 runs, and now in none of 48. With a connection that takes 60 ms more to make it failed in 10 of 10, with the same words, and now in none, nor at 500 ms.

**The change.** No step rests on a short time. The test waits until the server has been asked, or until the request is in line for the rate, and then moves the call's own deadline to now, so that it gives up as by its timeout. The server refuses when the test tells it to. That a registration leaves the line at once is counted in steps of the loop.

**What it does not cover.** At least four others in the same file fail now and then if the process is stopped like that, in 48 runs of the file on the code before: `test_a_registration_that_is_refused_is_told_and_tried_again` 11 times, `test_a_registration_is_not_sent_again_for_a_call_that_is_gone` 3, `test_close_ends_a_registration_and_cancels_no_call` 2, and `test_a_registration_done_with_no_call_waiting_is_ready_for_any` once. They are as they were. (Fixed since: "Tests that gave a client too little time".)

**Review.** One independent review, in its own copy. The first version waited up to 5 s for a registration to be gone, and so no longer saw one that took a second to leave the line, which the old test did and no other in the file does. And it found two of the four tests above.

**Mutants:** 1 new, a registration that is slow to leave the line. It and the 2 older ones that name the test are caught, 3 of 3 times each.

## A test that a sync held for a moment failed

Dated 2026-12-31. On GitHub's macOS with 3.15, with the installed wheel, `test_how_long_a_sync_takes_is_known_of_late` failed once in CI on `02f6c15`: after 200 quick syncs and one of 20 ms the usual time was 10.2 ms, where the test allows less than 10. Only the test changes.

**Measured.** One sync counts for a 16th, so that one took 0.09 to 0.16 s and not 0.02: most likely the machine was held as the test slept. With that sync held for 0.16 s, or for 0.5, the old test fails in 5 of 5 runs each, and the new one in none.

**The change.** The test has a clock of its own, which each sync moves on by what it is to take. So it knows the average exactly, where it had only bounds. It also sees now that a slow time is forgotten.

**What it does not cover.** In a server at work a sync that is held does count, for a 16th: that is meant, as the disk may be why.

**Review.** One independent review, in its own copy: the new test catches all that the old one did, of 22 faults tried. An average that only rises was seen by neither, and is now.

**Mutants:** 1 new, that average. It and the 4 older ones that name the test are caught, 2 of 2 times each.

## A snapshot is written in parts

Dated 2026-12-31. A server whose disk took longer than `copy_limit`, 5 s, to write one snapshot was taken to have a disk that hangs, though it worked: an ERROR in the log, the alert `DiskHangs`, "not ready", and a new server given up on. A snapshot went to the disk as one, so nothing could tell the two apart.

**Measured** on this Mac, with election timeouts of 300 to 600 ms, 1 run each of old and new side by side. First 40 MB on a disk slowed to 4 MB/s, so 10 s:

| | before | now |
| --- | --- | --- |
| a new server is sent the snapshot | added after 10.2 s at the 2nd try; called hung, 4.9 s not ready | after 10.4 s at the 1st; neither |
| two servers of three are up, the follower writes it | writes stop for 10.0 s; called hung, 4.9 s not ready | 10.6 s; neither |
| five servers, 1 leads and is cut off from 3 and 5, 4 writes it | writes go on after 6.0 s | the same |

Then a disk of 200 MB/s where each sync takes long by itself, two servers of three up, the follower writes its first snapshot since the start:

| | before | now |
| --- | --- | --- |
| 40 MB, 0.3 s a sync | writes stop for 0.8 s | 1.4 s |
| 10 MB, 1.5 s a sync | 4.6 s, the leader stays | 6.1 s, the leader stays |

If the log's syncs are as slow, or from the second snapshot on, there is no difference: three in a row at 1.5 and 2 s a sync took 4.6 and 6.1 s each, before and now.

Nothing goes on sooner: writes that need that disk wait for it. What goes is an alarm for nothing.

**The change:**

- **A follower's snapshot that is likely to take over 2.5 s is written in parts** of about a second each, every one synced before the next. How long it is likely to take is known from the last one, and how much longer this one is. If none was written since the start, it is taken to be long.
- **Not on a disk where a sync of next to nothing takes 0.25 s or more.** There each part would only make it longer, and it is written as one. The last sync of a snapshot, of its directory, shows that the next time; before any, the log's usual sync does. And a first part of 64 KB is tried: if that took as long, the rest is one.
- **32 parts at most** of the length it starts with, none under 1 MB but the last. After a part that took no longer than 0.5 s, the next has twice as much.
- **The last part is synced as before,** in the storage's own mode, and only then has the file its name: what a crash leaves is as it was.
- **A disk is taken to hang if it has done nothing for `copy_limit`** while a sync waits. Each part counts, as does each write before the sync. This is for the log, readiness, and a new server's word that it is at work.
- **Who leads goes by the whole sync, as before.** Past 5 s a follower's copies stop, and a leader sends nothing: others may go on without that disk. So a leader also writes its own as one, as all its writes wait for it, and it is said of a leader that its disk hangs by the same rule by which it gives way.
- **`raft_disk_silent_seconds`,** new, is what the alert `DiskHangs` looks at now. `raft_sync_running_seconds` is as it was.

**What it does not cover:**

- **A leader's snapshot of over 5 s** is still called a disk that hangs. Mostly another leads before it is taken ("A leader whose disk is slow has another lead before a snapshot").
- **A disk both slow and with slow syncs,** of 0.25 s or more, writes as one, so a snapshot of over 5 s is called a hang there as before.
- **The part that is tried costs one sync more,** once after a start, if the log did not show before that syncs are slow.
- **A part that takes over 5 s** is still taken for a hang, as on a disk that becomes far slower in the middle.
- **Older servers do not have the new metric,** so the alert says nothing of them: `OPERATIONS.md` has what to do meanwhile.

**Tests:** `python/tests/test_parts.py`, and one more case in `test_events.py`.

**Review.** One independent reviewer, in its own copy, twice, and both times it changed the design:

- **The first version** had parts for every file of over 1 MB, smaller ones after a slow part, and counted them for who leads too. With a second a sync, a snapshot of 4 MB took 40 s instead of 2. And with five servers, as in the first table's last row, writes stopped for 10.5 s where it was 5.9, and for 20.8 s with 80 MB.
- **The second** chose the parts by the last snapshot's time alone, which the parts themselves made longer. With 1.5 s a sync each snapshot of 10 MB took 13 to 23 s instead of 4.6, and each cost the leader its office. Hence the look at what a sync takes by itself. It also left a leader that gave way with nothing said of it, and a part had no upper limit where the log's syncs were slow.
- It also found three planted faults that no test saw: the rest of a short write lost, an error swallowed, and the last sync in the lesser mode.

**Mutants:** 33 new, those three among them, all caught; 7 older ones were anchored anew.

## Slow snapshots take turns

Dated 2027-01-01. While two servers of three write a snapshot, no write is answered. Each took its own at a random moment ("A leader whose disk is slow has another lead before a snapshot"), so it happened again and again. And it is not over with the snapshot: a server at one then has to write what came meanwhile, and until it has, it is no help either. That was the larger part of what was lost.

**Measured** on this Mac: real servers in one process, a state of 4 MB, disks slowed to 4 MB/s, so 1 s for a snapshot, writes of 10 KB, runs of 45 s, election timeouts from 150 ms where not said otherwise. "Stopped" is the sum of the gaps over 0.15 s between answers. In all of them 2.0 s is that of the first snapshots after the disks become slow, before and now.

| | runs | stopped before | now |
| --- | --- | --- | --- |
| three servers, 1 MB/s written, `snapshot_expansion=2` | 9 and 9 | 2.5 to 5.9 s, 4.2 on average | 2.5 to 2.7 s |
| the same, election timeouts from 1000 ms | 2 | 3.8 and 4.1 s | 2.5 to 3.2 s |
| the same, five servers | 5 | 3.4 to 4.9 s | 2.5 to 2.7 s |
| the same, one of the three down | 3 | 10.8 s | 9.8 s |
| three, as much written as they take, `snapshot_expansion=4` | 4 | 5.8 to 7.6 s | 5.2 to 7.0 s |
| three, as much written as they take, `snapshot_expansion=2` | 2 | 12.6 and 14.3 s | 12.3 to 14.2 s |
| the first, on quick disks | 1 | 0 | 0 |

Runs are of each version; some are the review's, and some of before what it changed.

**The change,** in the Python server; the TypeScript side has none:

- **A server asks its leader for a turn,** once its log has 75% of what `snapshot_expansion` allows, and again as entries are applied, once a heartbeat at most. Only where its snapshots are slow, as before. The leader alone knows how far each of the others is.
- **The leader says yes if the others can do without it:** it and those that hold all that was committed a heartbeat or two ago are a majority without the one that asks. Each must have been heard within the shortest election timeout. One that was given a turn is not counted until it has acknowledged something newer, or for 5 s, and for four heartbeats at least: until then its lag may not show. With five servers two may be at it.
- **A leader looks in the same way** before it has another lead for its own snapshot, and while its own is due it gives no turns (since the next section: once it could go itself).
- **A new leader waits for one election before it has another lead,** not for twice as long as a snapshot takes, which was to leave the last leader time for its own: now it can see who is at one. With a full log, or a server of an older version among the voters, it waits as before.
- **At 100% a server goes without,** so no log grows longer than it did, and nothing waits for a leader that does not answer.
- **Older servers are not asked.** They would end the connection at a message that they do not know. A server says in its hello that it takes this (`takes`, `"turns"`); under a leader that does not, each goes at a random moment, as before. And nothing is sent to a server that is not connected, as it would wait for the next connection, and that may be to an older version.

**What it does not cover:**

- **Disks without the time for it.** Above, with all that they take and `snapshot_expansion=2`, a server is at its snapshot and behind for longer than a third of the time between two, so no order helps.
- **The first snapshot since the disk is slow,** or since a start: it is not known to be slow.
- **More snapshots,** as a turn may come at 75% already, where it was at 87% on average: 20 in 45 s where there were 16 or 17. With five servers the leader changed 15 or 16 times, where it was 9 to 11.
- **One of three down, or two servers.** Nobody can be spared, so each goes at 100%, with its stop.
- **The change of leader** before a leader's own, of some 0.1 s.
- **Snapshots that a leader does not know of:** one taken under the leader before it (and, until the next section, one at 100%) shows only by its server's lag, a heartbeat or two after the next entry is committed.
- **Few and large writes.** With 5 a second of 60 KB and a state of 1 MB nothing is gained or lost. And where `snapshot_threshold` entries have more bytes than `snapshot_expansion` allows, a log is full before a snapshot is due, so nobody asks.
- **`snapshot_expansion=None`:** all still come to theirs at the same entry.

**Review.** One independent review, in its own copy, found nothing worse than on the parent commit, and changed four things. A server could be sent the new message though it is older: where a leader stopped and came back as an older version, what was queued for it went to that one, which ended the connection. So nobody is asked who is not connected. With few writes a second server was given a turn while the first was at its snapshot, 3 times in 193 turns, as four heartbeats were taken to be enough for its lag to show. In a cluster with nothing to do a server that was down counted as there. And five of the 20 bugs that it planted lived; they are caught now. The first numbers of the table were too good for the old version's spread, and have its runs in them.

**After the review** the test with three servers failed once in a full run, and then in 5 of 28 with many at once: two snapshots together, as before the change. A new leader whose own was due waited for twice as long as one takes, and gave the others turns meanwhile, until its log was full and it took its own without, on top of theirs. Hence that a due leader goes first, and does not wait for longer than it has to. Since then it failed in none of 42.

**Tests:** `python/tests/test_turns.py`. One runs three real servers whose snapshots take 0.4 s, until each has had five. On the parent commit two or more pairs were at it together in 4 of 4 runs, and in 10 of 13 of the review's; now it passes in 42 of 42, 14 at a time.

**Mutants:** 50 new, all caught; 8 older ones were anchored anew.

## A leader that is due gives turns until it can go itself

Dated 2027-01-01. CI on "Slow snapshots take turns" failed in two of its jobs. On Ubuntu with 3.15 two pairs of slow snapshots were at it together in the test with three servers, where one pair is let pass.

**Cause.** The servers came due at about the same time. The leader had another lead and asked that one for its turn, but that one was due too. So it gave none, and waited for one election before it had another lead, mostly the first again. In one traced run they handed over to and fro in this way from 75% of the log to 100%, where all go without a turn, one on top of the other. That rule, that a due leader goes first, came after the review. My runs of the test had not shown it: they wrote a little faster.

**Measured:** the test, at four paces of its writes and with the loop held for 20 to 120 ms at one write in 20, 7 runs of each. It failed in 4 of 28 before and in none of 28 now, and of the 15 snapshots in a run 5 to 14 were taken with a full log, now 4 to 7 (three of them are each server's first). At full load (`snapshot_expansion=4`, 6 or 7 runs of each, the review's among them) writes stopped for 5.5 to 6.2 s, for 5.7 to 7.1 before, and for 6.3 to 7.4 without turns. The other rows of that table that were run again are as they were: 2.6 and 2.7 s.

**The change:**

- **A due leader gives turns in its first election timeout,** in which it has no other lead anyway. So the one that made way for its own gets it.
- **A server that goes without a turn says so to the leader,** which counts it as one that has one. It is the same message, `SnapshotTurn` with `given`, the other way round; so a server takes a turn from its own leader alone. Before, a leader knew of it only once the server could be seen to lag, and could give another a turn meanwhile.

**What it does not cover:** a snapshot that began under the leader before is still not known to the next one. And if all come due at once with little time between 75% and 100%, some go at 100%. Nor does a due leader that the others need give a turn to one that could be spared, as where a third is always behind: that one goes at 100%, at the latest.

**Review.** One independent review, in its own copy. The test with three servers failed in none of 50 runs, under load, with the process held, and on both Pythons. It found that a server's word that it goes without could be taken for a turn, by one that had led until then and had just asked for its own. A server now takes one from its own leader alone.

**Tests:** five more in `test_turns.py`, and the one with three servers writes more slowly, as CI did. **Mutants:** 9 new, all caught; 8 older ones were anchored anew.

## A look at the disk that a snapshot overtook

Dated 2027-01-01. In the same run of CI, on macOS with 3.11, `test_a_disk_is_as_full_before_a_snapshot_as_after` failed: a server said for a moment that its disk had room enough, where it had not.

**Cause.** There were two. A server asks for the free room on a thread of its own, and reckons with the log and the checkpoint of when it asked. If a whole snapshot was written before the answer came, the log was cut meanwhile, and so the free room was that of after it, and what it is measured by that of before. The answer was dropped only if a snapshot was still being written. And the test changed the size of its disk without waiting for a look that was under way, so the next answer could be of the size before.

**Measured** with one look in five held up for up to 60 ms: 6 of 6 runs failed. With the test alone mended 5 of 6 did, and with the server too, none of 6.

**The change:** an answer is kept only if no snapshot was begun since it was asked for. The test waits for a look of the new size.

**Mutants:** 1 new, caught; 4 older ones were anchored anew. **Review:** the same as of the section above, which found nothing here.

## A test that missed its bug if the first election was split

Dated 2027-01-01. CI on `ed4f4b0` passed but for one mutant, `server_at_its_disk_taken_for_gone`, which lived.

**Cause.** The mutant counts a server as gone that a new leader has not heard from, and the test is caught out by it only if that leader never heard from the third server at all. Followers say nothing to each other, so it mostly has not. But if the first election is split, as on a machine that is slow for a moment, one of them has asked the other for its vote, and then the mutant changes nothing that the test can see. That it was a split election on CI is not seen in its log: it is the one way found.

**Measured** with that earlier word put in by hand: the mutant lived in 4 of 4 runs, and with the change in none of 4. Without the mutant the test passed in all 8 of each.

**The change,** to the test alone: the new leader forgets what it heard from the third before it is elected. No new mutant: the old one shows it. No independent review.

## A test of a slow sync that a held process failed

Dated 2027-01-01. On GitHub's macOS with 3.15, with the installed wheel, `test_a_slow_sync_is_said` failed once in CI on `2776d6c`: no slow sync was said in 5 s. Only the test changes.

**Cause.** A server that was itself held for an election timeout, 150 ms here, does not put that time on its disk: it says that it was held, and counts the sync from then on. That is meant. So if the process is held during the one slow sync of the test, less is said of it or nothing, and no other sync comes. That the process was held on CI is not shown by its log: it is the one way found to the same failure.

**Measured** with the event loop held for 0.25 to 1 s during that sync, at five moments, 4 runs each: the old test failed in 19 of 20, and the new one in none. Undisturbed both pass.

**The change.** If the server says that it was held, the test makes another slow write, ten at most. With no word of that, the first must be said, with at least 0.4 s of its 0.5: a hold too short to be said may take a little of it. And the test waits for the sync of the election first, which is not to be said if it was quick.

**Review.** One independent review, in its own copy, with the process stopped at random in 38 runs and none failed. It found that the first version, as the old test, failed if the disk took 0.2 s for the sync of the election (4 of 5), and that it no longer saw a server that calls every sync slow. Both are mended. A process that is stopped for over 5 s still fails it.

**Mutants:** none new; the one that names the test, `slow_sync_unsaid`, is caught, with the loop held too.

## Tests that gave a client too little time

Dated 2027-01-01. "A test that gave its client 50 ms to connect and ask" left at least four more like it in `test_kept.py`. And the long test of the operations guide, `test_the_cluster_is_set_up_kept_and_restored`, had failed twice with nothing to say why. Only tests change.

**Measured**, the whole of `test_kept.py` each time:

| | runs that failed before | now |
| --- | --- | --- |
| the process stopped at random for 50 to 150 ms | 12 of 64 | 0 of 64 |
| for 150 to 500 ms | 28 of 30 | 0 of 30 |
| a connection takes 60 ms, 150 ms or 500 ms more to make, one run each | 3 of 3, in 3, 4 and 6 tests | 0 of 3 |

Eight tests failed in one way or another: the four, and four that were not known.

**The change.** No step of eleven tests rests on a short time. The server of the test holds its answer until the test lets it go. A call gives up when its time is moved to now, once the server was asked, or once the call waits for what it is to wait for. One test needs the client to be in its pause before it tries again, and ends that pause itself.

**The test of the guide.** With a port of one server taken by another program it fails as it did those two times: 60 s, and an empty message. Ten at once on this Mac passed, so a busy machine alone is not why. That fits the cause supposed then, two suites that picked one port, which no longer happens ("A port stays with the test that picked it"). It is not proven. Should it fail again, it now says what it was told last, and what each server said last.

**Review.** One independent review, in its own copy, which changed the tests. It planted 40 faults in the client. The first version no longer saw 8 that the old tests did, and 3 of those no other client test did either: as nothing in it took long any more, a registration sent again after 0.25 s, or 0.2 s after no call wanted it, passed, and so did a ready session that waits 0.7 s. And with one fault it hung. Now a registration is held for 0.5 s, the tests look again 0.3 s later for what should not come, and measure the quickest of several calls and closes, which a held process does not change. They see all that the old ones did, and one more: a command that is sent again after its call gave up. Five of the 40 are seen by neither. Of the guide's message the review found that it was blank in about half of the cases, as the file was emptied for each try, and that the other waits of that test still said nothing. Both are mended.

**What it does not cover.** A process held for several seconds, or a connection that takes over 1 s, `connect_timeout`, was not tried.

**Mutants:** 9 new, 5 in the client and 4 in the message. They and the 26 older ones that name `test_kept.py` are caught.
