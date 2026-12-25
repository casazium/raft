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
  health and readiness over HTTP, and logs as JSON; and `OPERATIONS.md`, which says what to do with them, in order.

**Upgrading** from a commit before the first release: `README.md`, "Server", "TLS" and "Upgrading", name the few that need every server stopped.
