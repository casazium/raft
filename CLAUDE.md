# CLAUDE.md

Instructions for Claude Code in this repository. Setup and commands are in `README.md` and
`python/README.md`, and every choice is recorded in `DECISIONS.md`; this file holds what those do not:
how work is done here. Machine-specific paths are in `CLAUDE.local.md` (not committed).

## What is where

- `src/`: the Raft node in TypeScript, the reference. `sim/`: the deterministic simulator, which
  drops, delays, duplicates and reorders messages and partitions the network, and replays any run
  from its seed. `viz/app.js`: the visualizer, plain JavaScript.
- `python/` (package `raft_kv`): the port and the deployable server, with storage, transport,
  sessions and a client. It replays the TypeScript node's recordings (`python/tests/fixtures/`)
  byte for byte, so a change to the node's behaviour lands in both languages.
- `DECISIONS.md`: one section per change, each with what was measured, the design, what it does not
  cover, its tests, its mutants and the review. `PRODUCTION_PLAN.md`: the phased plan toward
  production. Phase 1, rails against operator error, is in progress.

## How a change is made

1. **Measure or reproduce first.** For a fix, show the failure on the parent commit before writing
   the fix, and state the numbers (for example "10 of 10 runs before, 0 of 10 after").
2. **Build it with positive, negative and edge-case tests**, and with measured coverage.
   - Python: `npm run coverage:python` fails below 99.5%.
   - TypeScript: `npm run coverage` enforces its own floors.
3. **Mutants for every change.**
   - Python mutants go in `python/tests/mutants.py`, under a section named exactly as the
     `DECISIONS.md` heading. TypeScript mutants go in `test/mutants.ts`.
   - Each mutant names the tests that must catch it.
   - Its anchor text must occur exactly once in the file. A mutant whose code moved is reported
     STALE and must be re-anchored, keeping its intent and tests, not dropped.
   - Renaming a test breaks every mutant that names it (`tests.mutate` exits 2), so grep
     `mutants.py` for the old name.
4. **One independent review** by a fresh agent, working in its own copy outside the repository.
   - Tell it the author's claims are under test, and that it should derive its own evidence.
   - Verify each finding at its source before fixing it.
   - A review that changes the design gets its own paragraph in `DECISIONS.md`.
5. **Write the `DECISIONS.md` section.**
   - Fix every other copy of a claim the change makes stale, in code comments, the READMEs and
     the plan.
   - Add "(Fixed since: …)" notes to older sections rather than rewriting them.
6. **Run everything before committing:**
   - both Python suites (3.11 and 3.15);
   - mypy (strict; it checks `tests/` too, fixture scripts included);
   - coverage;
   - all mutants, Python (`python -m tests.mutate`) and TypeScript (`npm run mutate`);
   - for TypeScript changes, `npm run check`.
7. **Commit locally**, with the results in the message.

## Git and the operator's words

- **"next":** pick the next improvement (the open items in `PRODUCTION_PLAN.md`) and do it.
- **"Push it":** push local commits to `origin main`, then watch the CI and Mutants workflows and
  report every job. **Never push without it.**
- **"check":** verify `origin/main` matches local, the tree is clean, and CI's state.
- Commit messages end with the `Co-Authored-By` line the session gives.

## Evidence

- State only what a tool result just showed. Take hashes from `git rev-parse`, not memory.
- A truncating pipe (`head`, `tail`) cannot prove absence: count instead. For test output, grep
  `^Ran |^OK|^FAILED|^(FAIL|ERROR):` rather than reading the tail.
- Quote sources whole. When a reviewer or subagent corrects a claim, check the correction at the
  source too.
- When a check is replaced with one that should catch more, confirm it fails without the change:
  disable it and watch the test fail.

## Known traps

- **Timing tests.** Many server tests are timing-sensitive.
  - Rerun a new cluster test many times (10 to 20) with the change, and a few times without it,
    to show it fails then.
  - `python/tests/flake.py` and `tests.mutate --runs N` measure how often a test fails.
- **CI on macOS 3.15.** GitHub's hosted macOS 3.15 runner sometimes:
  - never gets assigned: the job is cancelled with no steps run;
  - fails a timing test the change did not touch.
  
  Read the log before rerunning (`gh run rerun ID --failed`), and say which of these happened.
- **Leaks.** Compare `ResourceWarning` counts in the suite output with the parent commit's. A rise
  means a new test leaked a file, socket or cluster: `ServerTest.make()` keeps every cluster it
  builds for teardown, but a hand-built one must be stopped by its test.
- **Shared machine.** Leave no processes running, and stop only the ones you started.
