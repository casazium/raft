# Toward production: plan for the Python server

Status: phases 1 to 4 done, 6 begun, 5 and 7 not (2026-12-25). Written 2026-12-14 against commit d7285c7, which "Where it stands" describes. Target decided the same
day: **a service exposed to untrusted clients** (decision 1). The other decisions are open.

## Where it stands

`raft_kv` 0.1.0 is an alpha ("Development Status :: 3 - Alpha" in `python/pyproject.toml`), not
on PyPI, and has never run outside tests. What it has, checked in the source and `DECISIONS.md`:

- The node replays the TypeScript simulator's recordings byte for byte, and the simulator's
  soaks check safety after every event under partitions, crashes, power cuts and clock drift.
- Real-process tests: three servers killed, paused, power-cut and partitioned through a proxy,
  client histories checked for linearizability.
- Storage with checksummed frames, torn-tail recovery, a `LOCK` file held with `flock`, and a
  bound on nesting; disk I/O on its own thread, with hung-disk handling.
- Measured on one Mac, localhost, three processes (`DECISIONS.md`, "Benchmarks", 2026-12-07,
  before later speedups): about 10,000 writes a second with `fsync`, limited by the leader's CPU;
  63-900 with `F_FULLFSYNC`, limited by the disk; ReadIndex reads up to about 34,000 a second.
  The node alone costs 18-26 times the TypeScript one.

What it lacks, from the README's own "Things to know" and the code:

- No authentication or encryption (no `ssl` anywhere in `raft_kv`). Any client that can reach
  the port can fill the session table so nobody else can open a session. (Since 2026-12-22 there is TLS, optional; see
  phase 2b, and with it no one client can fill the table; see phase 2c.)
- Clients and peers share one port (`transport.py` `_accept` tells them apart by the hello), so
  the port clients reach is the port the cluster runs on; a peer is identified only by the id it
  claims in its hello. (Since 2026-12-21 clients can be given a port of their own, which takes no
  peer; see phase 2a.)
- Client resources are bounded per connection, not per server: a client frame may be up to
  `max_frame`, 64 MiB by default (`transport.py:69`), with 128 requests in flight per connection
  (`CLIENT_IN_FLIGHT`, `server.py:79`), and nothing limits the number of connections. The hello
  must arrive within `connect_timeout`, but after it a read has no deadline, so a client that
  sends part of a frame holds its connection and buffer indefinitely. (Since 2026-12-21 there are
  limits for all clients together and for each; see phase 2a.)
- Nothing stops a server restarted under its id with an empty or older data directory, which can
  vote twice in a term. `initial_voters` "is not compared" across servers. (Since 2026-12-14
  and 2026-12-15: an empty directory is refused, and servers whose initial voters could each
  elect a leader stop when they meet; see phase 1.)
- No version in the on-disk format; it has changed three times without migration (phase 6,
  session clocks, the 512-level bound). (Since 2026-12-15 there is one: a checkpoint carries a
  format number, and a newer one is refused; see phase 1.) The peer hello carries `"raft": 1` and is never bumped. (Since: another version is refused and logged, and a test asks for the decision; see phase 1.)
- No metrics, health endpoint, admin CLI, backup or restore. (Since 2026-12-23 there are metrics, health and event logs, and an admin CLI; since 2026-12-24 backup and restore; see phases 3 and 4.) `add_server` refuses an id whose
  address the server was not given at construction. (Since 2026-12-23 it can be given one; see phase 4.)
- Full-disk (ENOSPC) behaviour is untested; only EIO on close is (`DECISIONS.md`, "Race paths,
  reached directly"). (Since 2026-12-21 it is tested; see phase 1.)

## Decisions first (the operator's)

1. **Target. Decided: untrusted clients.** Every client is assumed hostile: it may send anything,
   open any number of connections, and hold them open. Peers are trusted only once they prove
   membership. Phase 2 is therefore all required, and comes before anything that adds features.
2. **Workload.** Metadata and configuration (hundreds to low thousands of writes a second) fits
   what is measured. Anything heavier needs a performance phase not planned here.
3. **Publishing.** Uploading to PyPI, and a security contact, are outward-facing and need a yes.
4. **Outside review.** Whether to seek one (phase 7), and from whom.

## Phases

Ordered so that what loses data comes first, and what is needed to diagnose a soak comes before
the soak. Each phase follows this repository's usual process: measured first, positive, negative
and edge-case tests, mutants, an independent review, a `DECISIONS.md` section.

### Phase 1: rails against operator error

Progress: a server does not start on an empty directory unless `python -m raft_kv init` made it
(`DECISIONS.md`, "A directory is made, not found"), and peers refuse a server whose directory id
changed ("A server that lost its directory"), which catches some re-initializations. Servers
whose initial voters could each elect a leader apart stop when they meet ("Initial voters,
compared"). A directory carries a format number, a newer one is refused before anything is
changed, and the directories of a d7285c7 cluster open and move to it ("A format version"). A
server whose disk fills stops, says why, and loses nothing it answered for ("A full disk"). A
cluster can be given a name, and servers and directories of one with another name are refused
("A cluster's name"). A server of another protocol version is refused, and both versions logged
("The protocol's version"). A server on an older copy of its directory stops when it meets a peer
that has heard it hold more ("An older copy of a directory").
Still open: a directory initialized again under an id that ran before, seen by a
peer that never heard the old id; writes such servers commit before they meet, and servers that
predate the check; clusters not given names; an older directory
(restored backup) while every peer that knows is down. None of these can be caught by the servers alone:
where nothing that is up holds the evidence, only the operator can. Phase 1's done criteria are met.

- Stamp a **cluster id** and **node id** into the data directory at first start; refuse to start
  with a missing directory under an id that is already a member, or a directory from another
  cluster. Compare `initial_voters` in the peer hello. (Done, the cluster id being a name the
  operator gives, and optional; `DECISIONS.md`, "A cluster's name".)
- A **format version** in every log and checkpoint file (done in the checkpoint alone, which
  says what its generation's log is; `DECISIONS.md`, "A format version"); refuse a newer one with a clear error;
  a migration path from the current format, so existing directories keep opening.
- Bump the **protocol version** in the hello on any incompatible change, and refuse a peer whose
  version cannot interoperate, with a log line naming both. (Done; `DECISIONS.md`, "The
  protocol's version".)
- **Full disk** (done; `DECISIONS.md`, "A full disk"): a test that fills the disk; the server
  stops writing cleanly and says why, rather than corrupting a frame.

Done when each refusal has a test that fails without it, and a directory written by d7285c7
opens.

### Phase 2: a client path built for hostile clients

The largest phase, in four parts, each landing on its own.

**2a. Separate the client listener and bound its resources.**
- A **client port** apart from the peer port, so peers can sit on a private network or behind
  mutual TLS while clients reach only the client port. The peer port refuses the client hello.
  (Done, optional: `client_addresses`; `DECISIONS.md`, "A port for clients".)
- Limits per server: open client connections, total bytes buffered for clients, requests in
  flight. Limits per connection: a client frame size far below the peer `max_frame` (commands
  are already capped at `max_command_bytes`, 512 KiB), a deadline for each frame once begun, and
  an idle timeout.
- What happens at a limit is defined and tested: new connections refused, or the oldest idle
  one closed, never the server's memory exhausted or a peer starved.
  (Done, both: `client_limits`; `DECISIONS.md`, "Limits on clients".)

Done when tests show each limit holding (many connections, half-sent frames, large frames, a
flood of requests) while a well-behaved client and the cluster's own replication carry on, and
the slowdown from the checks is measured.

**2b. TLS and authentication.**
- **TLS** on both ports (`ssl.SSLContext` passed to the transport). **Mutual TLS between
  servers**, with the peer's certificate bound to its node id, so a peer can no longer claim any
  id in its hello.
- **Client authentication** by certificate or token, checked before any request is read; an
  unauthenticated client gets nothing but a refusal.
- Certificate rotation without a restart, and a documented way to revoke a client.
  (Done, all three, optional: `tls`; certificates, not tokens; `DECISIONS.md`, "TLS and who is who".)

Done when a peer or client without valid credentials is refused (tested), a peer with a valid
certificate cannot claim another id, and the cost of TLS is measured with `bench_cluster.py`.

**2c. Quotas and authorization.**
- **Sessions per client identity** and a request rate per identity, so one client cannot fill
  the table or the leader's CPU; sessions owned by an identity, so one client cannot use
  another's session id.
- An **authorization hook** for the state machine: which identity may run which commands and
  queries. Queries run the application's `query()`, whose cost the server cannot bound; the hook
  is where an application refuses expensive ones.
  (Done, both, with TLS: `client_quota`, whose rate is off unless given, and `authorize`; `DECISIONS.md`, "Sessions, quotas and rights by name".)

Done when one client at its quota leaves room for others (tested), and a session id taken from
another client is refused.

**2d. Fuzzing the client protocol.**
- A fuzzer (coverage-guided, e.g. Atheris, or a generator in the tests) over the client hello,
  frames and requests, run against a live server, with the invariant that the server keeps
  running, answers well-formed requests, and stays within its limits.
  (Done: `python -m tests.fuzz`, a generator; it is not guided by coverage. `DECISIONS.md`, "Fuzzing the client protocol". The one fault it left open, large
  results deposing the leader, is fixed: "Entries applied a slice at a time".)

Done when a long fuzz run finds nothing new, and every crash found on the way is a test.

### Phase 3: observability

- **Metrics**: role, term, commit and applied index, log and checkpoint size, sync latency,
  per-follower lag, sessions, refusals by kind; a Prometheus text endpoint or a callback.
- **Health and readiness**: running, has a leader, caught up within a bound.
- **Structured logs** for elections, membership changes, snapshots and refusals.

Done when a soak's failure can be diagnosed from metrics and logs alone.

Done (2026-12-23): metrics, health and readiness (`DECISIONS.md`, "What a server reports"), and the logs, with a soak whose faults are
named from the logs and from the metrics pages by code that is not told them ("What a server logs"). The soak is of minutes, on one machine; the long one is phase 5.

### Phase 4: operations

- An **admin CLI**: status, add and remove a server, transfer leadership, snapshot now.
  (Done: `DECISIONS.md`, "An admin CLI"; "snapshot now" with "Backup and restore".)
- **Addresses in the replicated configuration**, so a new server can be added without
  restarting the others. (Done: `DECISIONS.md`, "Addresses in the log".)
- **Backup and restore**: a consistent checkpoint copy, and a documented, tested restore into a
  new cluster under new ids. (Done: `DECISIONS.md`, "Backup and restore".)
- A **rolling-upgrade procedure**, tested from the previous release. (Done: `DECISIONS.md`, "A rolling upgrade". Before there were releases: from earlier commits.)

Done (2026-12-24).

### Phase 5: evidence at scale

- **Load test on real machines** over a real network, 3 and 5 servers, against the localhost
  figures above.
- **Long soak**, at least two weeks, with faults on a real network (packet loss and delay with
  `tc netem`, kills, power cuts, clock skew, full disks), every client history checked for
  linearizability.
- **Hostile clients during the soak**: connection floods, half-sent frames, quota-exhausting
  clients and the fuzzer running alongside well-behaved clients, whose histories must still
  check.

Done when the soak runs its length with no invariant or linearizability failure, and every
failure found on the way has a test and a fix.

### Phase 6: release

- Semantic versioning, a changelog, a support statement for the data format and protocol. (Done: `DECISIONS.md`, "Versions and support".)
- An operations guide (deploy, monitor, back up, upgrade, replace a machine). (Done: `python/OPERATIONS.md`; `DECISIONS.md`, "An operations guide".)
- A threat model: what the server defends against (hostile clients, an attacker on the network)
  and what it does not (a compromised server or its disk). (Done: `python/THREAT_MODEL.md`; `DECISIONS.md`, "A threat model".)
- PyPI upload and a security policy with a contact for reports, on the operator's yes
  (decision 3).

### Phase 7: outside review

- A review of the design and code by someone experienced with Raft in production, and ideally an
  independent fault-injection test against the released version.
- A security review of the client path and TLS setup, which for a service facing untrusted
  clients matters as much as the Raft review.

## Not in this plan

- Raising throughput (the leader is CPU-bound in Python; see decision 2).
- Multi-Raft, sharding, or a general-purpose database API.
