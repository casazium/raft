# Recording fixtures

Recordings of the TypeScript node (`sim/recording.ts`), gzipped JSON lines, replayed by
`test_replay.py`. All were written on 2026-12-05 from the working tree of the change that sends snapshots in pieces
(on top of `7f5d163`), before it was committed.

- `profile-<name>-seed1.jsonl.gz`: seed 1 of each fault profile, from
  `npm run record -- --seeds 20 --out DIR` (the file `DIR/<name>/1.jsonl.gz`). Every node
  incarnation of the run, one after another.
- `profile-catchup-seed20.jsonl.gz`: seed 20 of the catchup profile, which gives a catch-up up
  after `CATCH_UP_PATIENCE` checks without progress, so it pins that number: with 9 or 11 its
  replay diverges (written the same way as seed 45, below, with `--from 20`).
- `profile-catchup-seed45.jsonl.gz`: seed 45 of the catchup profile, the first in which a catch-up
  is kept through a progress check that found nothing and then ends in a promotion (written
  2026-12-09 from the working tree of the change that added `CATCH_UP_PATIENCE`, on top of
  `15f05bc`, with `npm run record -- --from 45 --seeds 1 --profile catchup --out DIR`). Seed 1
  never reaches that path, and its recording was unchanged by it (compared byte for byte).
- `bug-<name>.jsonl.gz`: one node incarnation per planted bug, from
  `RECORD_DIR=DIR npm run test:replay` (29,808 files). For each bug, the smallest of its files that
  stops replaying when the bug is removed from the header, so the fixture exercises the bug. Five
  of them end in `["throw"]`, where the simulator's host threw because the bug broke an invariant.

`../rng_vectors.json` is written by `../rng_vectors.ts`.

Any change to `src/node.ts` that changes what a node does makes these stale: regenerate them from
the TypeScript side and replay them here before merging the change.
