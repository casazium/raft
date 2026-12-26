# Changelog

What changes for whoever runs or calls `raft_kv`, newest first. What the numbers mean, and what is supported, is in `README.md`, "Versions and
support". Each version begins with what `python -m raft_kv --version` says of it, and says under **Upgrading** what an upgrade to it needs
beyond the procedure in `README.md`, "Upgrading". Why things are as they are is in `DECISIONS.md` in the repository.

## 0.1.0 (not released)

Opens data directories in formats 1 to 4 and backups of kind 1; speaks protocol 1, or 2 with TLS.

The first version. What it has:

- **Consensus:** elections with a pre-vote, replication, snapshots in pieces, one-at-a-time membership changes with catch-up, leadership
  transfer, and linearizable reads, from followers too, with leases if asked.
- **A server** (`raft_kv.server`): a log on disk with checksums, which stops rather than go on from a disk that failed; directories that know
  their server, cluster and format; and refusal of peers that lost theirs or run on an older copy.
- **A client** (`raft_kv.client`) with sessions, so a retried call applies once.
- **For clients that are not trusted:** a port of their own, limits on what they hold, TLS with a certificate at both ends, and quotas and
  rights by name.
- **To run it:** `python -m raft_kv` (`init`, `name`, `status`, `add`, `remove`, `transfer`, `snapshot`, `backup`, `restore`), metrics,
  health and readiness over HTTP, logs as JSON, and a warning before a server's disk is full, and before its certificate, its CA or a client's certificate ends; and `OPERATIONS.md`, which says what to do with them, in order.
- **What it defends against, and what it does not:** `THREAT_MODEL.md`.

**Upgrading** from a commit before the first release: `README.md`, "Versions from before the first release", "TLS" and "Upgrading", name the few that need every server stopped.
Before 2026-12-25 a state that `snapshot()` could not give as JSON stopped every server for good, and a client could bring that about if `apply()` did not check
its commands, or refused one with an exception that held a number of over 4,300 digits: upgrade, and have it check them. A state of over 1 GiB is not snapshotted any more. Data files are their owner's alone from then on, so `backup` has to run as that user; `chmod -R go= DIR` does it for
those that are there already.
