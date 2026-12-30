# Recording fixtures

Recordings of the TypeScript node (`sim/recording.ts`), gzipped JSON lines, replayed by
`test_replay.py`. All were written on 2026-12-12 from the working tree of the change that holds a
gap only from a leader already matched (DECISIONS.md, "A new leader's first requests"; on top of
`5b88d29`), before it was committed. The lease and transfer profiles and the bugs
`leaseIgnoresDrift`, `leaseFromReply`, `leaseAfterAbortedTransfer` and `transferKeepsLease` were
written again the same day, for "Leases sized by what each server promised" (on top of `ae45a46`).
On 2026-12-13, for "Follower reads asked again" (on top of `2dfd620`), every profile but membership,
catchup seed 20 and the bugs `followerSkipsApplyWait`, `readIdsRestart`, `checkQuorumNeverResets`
and `readJoinsSentRound` were written again: the simulator's clients now cancel a read they give up
on, which changes what a leader does in every profile. Catchup seed 20 still pins
`CATCH_UP_PATIENCE`. For "Refused reads told" (on top of `c998920`), the follower and lease profiles
and the bugs `followerSkipsApplyWait`, `leaseAfterAbortedTransfer`, `multiServerChange`,
`readIdsRestart` and `snapshotDropsConfig` were written again the same day. On 2026-12-21, for "A
snapshot kept from its first piece" (on top of `8f645d3`), every profile but sparse, and the bug
`leaseAfterAbortedTransfer`. The pauses profile was added on 2026-12-23, for "Entries applied a slice at
a time" (on top of `7d641f7`); the others, whose nodes do not pause, still replay as they were. So do all of them
with the asked profile, added on 2026-12-24 for "Backup and restore" (on top of `ed87625`), whose servers are asked for snapshots, and with the
kept profile, added on 2026-12-25 for "Snapshots that do not stop writes" (on top of `5ddcd2e`), whose servers keep entries that their snapshots cut, and
with the skips profile, added on 2026-12-30 for "A server that is far behind takes a snapshot" (on top of `9cf7940`), whose leaders offer their snapshots.

- `profile-<name>-seed1.jsonl.gz`: seed 1 of each fault profile, from
  `npm run record -- --seeds 20 --out DIR` (the file `DIR/<name>/1.jsonl.gz`). Every node
  incarnation of the run, one after another.
- `profile-catchup-seed20.jsonl.gz`: seed 20 of the catchup profile, which gives a catch-up up
  after `CATCH_UP_PATIENCE` checks without progress, so it pins that number: with 9 or 11 its
  replay diverges (written the same way as seed 45, below, with `--from 20`).
- `profile-catchup-seed45.jsonl.gz`: seed 45 of the catchup profile, in which a catch-up is kept
  through a progress check that found nothing and then ends in a promotion (written with
  `npm run record -- --from 45 --seeds 1 --profile catchup --out DIR`). It is the first such seed, of
  1-200; seed 1 never reaches that path.
- `bug-<name>.jsonl.gz`: one node incarnation per planted bug, from
  `RECORD_DIR=DIR npm run test:replay` (30,647 files). For each bug, the smallest of its files that
  stops replaying when the bug is removed from the header, so the fixture exercises the bug. Five
  of them end in `["throw"]`, where the simulator's host threw because the bug broke an invariant.

`../rng_vectors.json` is written by `../rng_vectors.ts`.

Any change to `src/node.ts` that changes what a node does makes these stale: regenerate them from
the TypeScript side and replay them here before merging the change.

# Older versions

`raft_kv-<commit>.zip`: the package as it was, which `test_upgrade.py` runs servers of, from the zip. Written with
`git archive --format=zip -9 -o python/tests/fixtures/raft_kv-C.zip C:python raft_kv`, from the repository's root (elsewhere git leaves an empty file):

- `86855f0` (2026-12-23), before addresses in the log and backups: it opens directories up to format 3.
- `fed3025` (2026-12-24), the last before the procedure for upgrades (DECISIONS.md, "A rolling upgrade").

After each release its package is added, as `raft_kv-X.Y.Z.zip`, from its tag. The tests take whatever is here (`tests/earlier.py`): `test_version.py` fails if a release is missing or is not what its name says.

# Data directory fixtures

- `dir-d7285c7/1`, `/2`, `/3`: the data directories of a three-server cluster written by commit
  `d7285c7` (format 1: no format number, no `IDENTITY`), with leases on (`PROMISE`), a snapshot at
  index 16 (generation 2) and entries to 21, setting `k0` to `k5`. Written on 2026-12-15 by
  `gen_dir_d7285c7.py`, run from `git archive d7285c7 python`; its `LOCK` files removed.
  `test_storage.py` and `test_server.py` open them with the current code (DECISIONS.md, "A
  format version").
