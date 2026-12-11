// Planted bugs the tests must catch, checked by scripts/mutate.ts (DECISIONS.md, "TypeScript
// mutants kept as a list"); the TypeScript twin of python/tests/mutants.py. Each is one or more
// exact text replacements in one file, and the top-level tests (by exact name, in one test file)
// of which at least one must fail with it planted. A mutant whose text has moved is reported
// stale: rewrite it, do not drop it.

export interface Mutant {
  name: string;
  /** File to plant it in, from the repository root. */
  path: string;
  /** [old, new] replacements, applied in order; each old text must occur exactly once. */
  edits: readonly (readonly [string, string])[];
  /** The test file to run, from the repository root. */
  file: string;
  /** Top-level test names in that file; the mutant is caught if any of them fails. */
  tests: readonly string[];
}

/** Each newly tested path of DECISIONS.md "TypeScript coverage". */
const COVERAGE: Mutant[] = [
  {
    name: "ae-leader-own-term",
    path: "src/node.ts",
    edits: [["rather than hiding it.\n    if (this.role === 'leader') return;", "rather than hiding it."]],
    file: "test/paths.test.ts",
    tests: ["a leader ignores AppendEntries and InstallSnapshot from another server in its own term"],
  },
  {
    name: "is-leader-own-term",
    path: "src/node.ts",
    edits: [["    if (m.term < this.currentTerm) return this.replySnapshot({ ...m, round: 0 }, 0, 0);\n    if (this.role === 'leader') return;", "    if (m.term < this.currentTerm) return this.replySnapshot({ ...m, round: 0 }, 0, 0);"]],
    file: "test/paths.test.ts",
    tests: ["a leader ignores AppendEntries and InstallSnapshot from another server in its own term"],
  },
  {
    name: "snapshot-restart-offset",
    path: "src/node.ts",
    edits: [["    if (sent && sent.offset >= sent.text.length) sent.offset = 0;", ""]],
    file: "test/paths.test.ts",
    tests: ["a transfer whose every piece arrived but did not take starts again from the beginning"],
  },
  {
    name: "snapshot-reset-strict",
    path: "src/node.ts",
    edits: [["    if (sent && sent.offset >= sent.text.length) sent.offset = 0;", "    if (sent && sent.offset > sent.text.length) sent.offset = 0;"]],
    file: "test/paths.test.ts",
    tests: ["a transfer whose every piece arrived but did not take starts again from the beginning"],
  },
  {
    // DECISIONS.md, "A transfer kept through compaction": the twins of python/tests/mutants.py's.
    name: "transfer-restarts-on-every-newer-snapshot",
    path: "src/node.ts",
    edits: [["    if (!sent || (sent.snapshot !== current && sent.offset === 0)) {", "    if (!sent || sent.snapshot !== current) {"]],
    file: "test/paths.test.ts",
    tests: ["a transfer under way keeps its snapshot when the leader compacts"],
  },
  {
    name: "transfer-never-takes-the-newest",
    path: "src/node.ts",
    edits: [["    if (!sent || (sent.snapshot !== current && sent.offset === 0)) {", "    if (!sent) {"]],
    file: "test/paths.test.ts",
    tests: ["a transfer not yet under way takes the newest snapshot"],
  },
  {
    name: "transfer-resumes-from-the-start",
    path: "src/node.ts",
    edits: [["    const { snapshot: snap, text, offset } = sent;", "    const { snapshot: snap, text } = sent;\n    const offset = 0;"]],
    file: "test/paths.test.ts",
    tests: ["a transfer under way keeps its snapshot when the leader compacts"],
  },
  {
    name: "piece-names-the-newest-term",
    path: "src/node.ts",
    edits: [["      lastIncludedTerm: snap.lastIncludedTerm,", "      lastIncludedTerm: current.lastIncludedTerm,"]],
    file: "test/paths.test.ts",
    tests: ["a transfer under way keeps its snapshot when the leader compacts"],
  },
  {
    name: "transfer-switches-just-after-starting",
    path: "src/node.ts",
    edits: [["sent.offset === 0)) {", "sent.offset <= 10)) {"]],
    file: "test/paths.test.ts",
    tests: ["a transfer under way keeps its snapshot when the leader compacts"],
  },
  {
    name: "late-reply-moves-the-newer-transfer",
    path: "src/node.ts",
    edits: [["sent !== undefined && sent.snapshot.lastIncludedIndex === m.lastIncludedIndex && m.offset !== sent.offset", "sent !== undefined && m.offset !== sent.offset"]],
    file: "test/paths.test.ts",
    tests: ["a late reply about the snapshot a transfer left behind moves nothing"],
  },
  {
    name: "piece-done-strict",
    path: "src/node.ts",
    edits: [["      done: offset + size >= text.length,", "      done: offset + size > text.length,"]],
    file: "test/paths.test.ts",
    tests: ["a snapshot whose text is a whole number of pieces is done on its last piece"],
  },
  {
    name: "piece-text-from-the-cache",
    path: "src/node.ts",
    edits: [["      data: text.slice(offset, offset + size),", "      data: this.snapshotTextCache!.text.slice(offset, offset + size),"]],
    file: "test/paths.test.ts",
    tests: ["two servers on different snapshots each get their own snapshot's text"],
  },
  {
    name: "installed-transfer-kept",
    path: "src/node.ts",
    edits: [["    if (sent && match >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);", ""]],
    file: "test/paths.test.ts",
    tests: ["an installed transfer is not resumed by a late reply once the leader compacts"],
  },
  {
    name: "installed-transfer-dropped-strictly",
    path: "src/node.ts",
    edits: [["    if (sent && match >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);", "    if (sent && match > sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);"]],
    file: "test/paths.test.ts",
    tests: ["an installed transfer is not resumed by a late reply once the leader compacts"],
  },
  {
    name: "caught-up-transfer-dropped-strictly",
    path: "src/node.ts",
    edits: [["      if (sent && newMatch >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);", "      if (sent && newMatch > sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);"]],
    file: "test/paths.test.ts",
    tests: ["a transfer is dropped once entries reach exactly its snapshot, and not before"],
  },
  {
    name: "caught-up-transfer-dropped-early",
    path: "src/node.ts",
    edits: [["      if (sent && newMatch >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);", "      if (sent && newMatch >= sent.snapshot.lastIncludedIndex - 1) this.snapshotSent.delete(from);"]],
    file: "test/paths.test.ts",
    tests: ["a transfer is dropped once entries reach exactly its snapshot, and not before"],
  },
  {
    name: "piece-done-from-the-cache",
    path: "src/node.ts",
    edits: [["      done: offset + size >= text.length,", "      done: offset + size >= this.snapshotTextCache!.text.length,"]],
    file: "test/paths.test.ts",
    tests: ["two servers on different snapshots each get their own snapshot's text"],
  },
  {
    name: "piece-reset-from-the-cache",
    path: "src/node.ts",
    edits: [["    if (sent && sent.offset >= sent.text.length) sent.offset = 0;", "    if (sent && sent.offset >= this.snapshotTextCache!.text.length) sent.offset = 0;"]],
    file: "test/paths.test.ts",
    tests: ["two servers on different snapshots each get their own snapshot's text"],
  },
  {
    name: "installed-transfer-dropped-early",
    path: "src/node.ts",
    edits: [["    if (sent && match >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);", "    if (sent && match >= sent.snapshot.lastIncludedIndex - 1) this.snapshotSent.delete(from);"]],
    file: "test/paths.test.ts",
    tests: ["a transfer is dropped once entries reach exactly its snapshot, and not before"],
  },
  {
    name: "caught-up-transfer-measured-by-the-newest",
    path: "src/node.ts",
    edits: [["      if (sent && newMatch >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);", "      if (sent && newMatch >= this.snapIndex) this.snapshotSent.delete(from);"]],
    file: "test/paths.test.ts",
    tests: ["a transfer finished by entries is dropped even after the leader compacts past it"],
  },
  {
    name: "installed-transfer-measured-by-the-reply",
    path: "src/node.ts",
    edits: [["    if (sent && match >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);\n", "    if (sent && match >= m.lastIncludedIndex) this.snapshotSent.delete(from);\n"]],
    file: "test/paths.test.ts",
    tests: ["a late answer about an older snapshot, from a server that held it already, keeps the newer transfer"],
  },
  {
    name: "installed-transfer-dropped-after-the-send",
    path: "src/node.ts",
    edits: [["    if (sent && match >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);\n    this.advanceCommitIndex();\n    const next = this.nextIndex.get(from) ?? 1;\n    if (next <= this.lastLogIndex() && (next > this.snapIndex || moved || match > before)) this.sendAppendEntries(from);\n", "    this.advanceCommitIndex();\n    const next = this.nextIndex.get(from) ?? 1;\n    if (next <= this.lastLogIndex() && (next > this.snapIndex || moved || match > before)) this.sendAppendEntries(from);\n    if (sent && match >= sent.snapshot.lastIncludedIndex) this.snapshotSent.delete(from);\n"]],
    file: "test/paths.test.ts",
    tests: ["a transfer installed after the leader compacts goes straight on to the newer snapshot"],
  },
  {
    // Equivalent in behavior: without the guard the expiry is NaN, and holdsLease() is false
    // either way. Caught only by the test's read of the private leaseExpiry(), which keeps the
    // expiry a number (DECISIONS.md, "TypeScript coverage", the review).
    name: "lease-unsent-round-zero",
    path: "src/node.ts",
    edits: [["    if (start === undefined) return -Infinity;", "    if (start === undefined) return 0;"]],
    file: "test/paths.test.ts",
    tests: ["answers for a round never sent grant no lease; the round that was sent does"],
  },
  {
    name: "catch-up-abort-uncounted",
    path: "src/node.ts",
    edits: [["      if (!this.promote(from)) this.stats.catchUpAborts++;", "      this.promote(from);"]],
    file: "test/paths.test.ts",
    tests: ["a server caught up while a transfer runs is not promoted, and the refusal is counted"],
  },
  {
    name: "termat-compacted-no-throw",
    path: "src/node.ts",
    edits: [["    if (index < base) throw new Error(`node ${this.id}: term of index ${index} asked for, compacted into snapshot ${base}`);", ""]],
    file: "test/paths.test.ts",
    tests: ["a term asked for inside the snapshot is an error; the snapshot index itself is known"],
  },
  {
    name: "untracked-reply-match",
    path: "src/node.ts",
    edits: [["    const before = this.matchIndex.get(from) ?? 0;", "    const before = this.matchIndex.get(from) ?? 1;"]],
    file: "test/paths.test.ts",
    tests: ["a reply from a server the leader does not track starts it being tracked, and fed"],
  },
  {
    name: "pick-empty-no-throw",
    path: "src/rng.ts",
    edits: [["    if (items.length === 0) throw new Error('pick from empty list');", ""]],
    file: "test/paths.test.ts",
    tests: ["pick from an empty list is an error; from one item it is that item"],
  },
  {
    name: "replay-line-off-by-one",
    path: "sim/recording.ts",
    edits: [["    return `line ${this.replayed + this.i}`;", "    return `line ${this.replayed + this.i + 1}`;"]],
    file: "test/sim-paths.test.ts",
    tests: ["a replay names what is wrong with a recording that is not one"],
  },
  {
    name: "replay-nested-input-allowed",
    path: "sim/recording.ts",
    edits: [["          if (this.inHost) throw new Error(`recording: ${name} called from inside a host call`);", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["a node calling its own input passes through unrecorded; a host call calling one is refused"],
  },
  {
    name: "recorder-answer-throw-unmarked",
    path: "sim/recording.ts",
    edits: [["      v = ask();\n    } catch (err) {\n      this.sink(THROW);", "      v = ask();\n    } catch (err) {"]],
    file: "test/sim-paths.test.ts",
    tests: ["a host question that throws ends the recording with a throw"],
  },
  {
    name: "checker-snapshot-differs",
    path: "sim/invariants.ts",
    edits: [["    if (rec.chain !== key(this.snapshotChain(snap.data))) {", "    if (false) {"]],
    file: "test/sim-paths.test.ts",
    tests: ["a snapshot that differs from the committed log is caught; the true one passes"],
  },
  {
    name: "checker-unseeable",
    path: "sim/invariants.ts",
    edits: [["      if (start > 1 && before === undefined) {", "      if (false) {"]],
    file: "test/sim-paths.test.ts",
    tests: ["a log rewritten below the part a snapshot hid from the checker is reported as unseeable"],
  },
  {
    name: "lin-budget-passes",
    path: "sim/linearizability.ts",
    edits: [["    if (++steps > budget) return null;", "    if (++steps > budget) return true;"]],
    file: "test/sim-paths.test.ts",
    tests: ["a search that runs out of budget is inconclusive, not a pass or a failure"],
  },
  {
    name: "lin-inconclusive-dropped",
    path: "sim/linearizability.ts",
    edits: [["    if (r === null) inconclusive = true;", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["a search that runs out of budget is inconclusive, not a pass or a failure"],
  },
  {
    name: "local-read-by-follower",
    path: "sim/simulator.ts",
    edits: [["      const v = node.view();\n      if (v.role !== 'leader') return null;", "      const v = node.view();"]],
    file: "test/sim-paths.test.ts",
    tests: ["localReads: a leader answers a read from its own store at once; a follower refuses"],
  },
  {
    name: "trace-not-kept",
    path: "sim/simulator.ts",
    edits: [["    this.trace?.push(full);", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["traceLog keeps every trace line with the event count it was written at; without it, none"],
  },
  {
    name: "stable-leader-ignores-down",
    path: "sim/simulator.ts",
    edits: [["    if (!this.ids.every((id) => this.isUp(id))) return null;", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["no stable leader while a server is down; one again once it is back"],
  },
  {
    name: "reconfigure-no-break",
    path: "sim/simulator.ts",
    edits: [["      if (!canAdd && !canRemove) break;", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["membership: three voters and no spares leave nothing to change; one voter has no one to transfer to"],
  },
  {
    name: "transfer-no-voter-guard",
    path: "sim/simulator.ts",
    edits: [["    if (others.length === 0) return `transfer ${id}: no other voter`;", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["membership: three voters and no spares leave nothing to change; one voter has no one to transfer to"],
  },
  {
    name: "disk-empty-sync-counted",
    path: "sim/disk.ts",
    edits: [["    if (this.pending.length === 0) return;", ""]],
    file: "test/sim-paths.test.ts",
    tests: ["a disk sync with nothing written is not counted"],
  },
  {
    name: "network-describe-unsorted",
    path: "sim/network.ts",
    edits: [["    const cuts = [...this.cuts].sort().join(',');", "    const cuts = [...this.cuts].join(',');"]],
    file: "test/sim-paths.test.ts",
    tests: ["the network describes its drop rate and its cuts, sorted"],
  },
  {
    name: "nemesis-crashes-always",
    path: "sim/nemesis.ts",
    edits: [["    const base = this.options.crashes ? 15 : 10;", "    const base = 15;"]],
    file: "test/sim-paths.test.ts",
    tests: ["a nemesis without crashes leaves every server up; with them (the default) it crashes some"],
  },
  {
    name: "propose-down-server",
    path: "sim/simulator.ts",
    edits: [["    if (!this.isUp(id)) return null;\n    const node = this.node(id);\n    if (command.op === 'get'", "    const node = this.node(id);\n    if (command.op === 'get'"]],
    file: "test/sim-paths.test.ts",
    tests: ["a server that is down places nothing; up again, it is asked as before"],
  },
  {
    name: "sink-recordings-kept",
    path: "sim/simulator.ts",
    edits: [["    if (typeof this.recordNodes !== 'function') this.recordings.push(rec);", "    this.recordings.push(rec);"]],
    file: "test/sim-paths.test.ts",
    tests: ["recording to sinks: each incarnation gets a sink of its own, and nothing is kept"],
  },
  {
    name: "checker-never-committed",
    path: "sim/invariants.ts",
    edits: [["    if (rec === undefined) return `snapshot: node ${id} holds a snapshot through index ${index}, which was never committed`;", "    if (rec === undefined) return null;"]],
    file: "test/sim-paths.test.ts",
    tests: ["a snapshot through an index no server has committed is caught"],
  },
  {
    name: "drop-uncounted-new-term",
    path: "src/node.ts",
    edits: [["    this.campaignByTransfer = false;\n    this.dropCatchUp();", "    this.campaignByTransfer = false;\n    this.catchUp = null;"]],
    file: "test/catchup.test.ts",
    tests: ["a catch-up ended by the leader leaving office is counted as dropped, and only then"],
  },
  {
    name: "drop-uncounted-step-down",
    path: "src/node.ts",
    edits: [["    this.transferTarget = null;\n    this.dropCatchUp();\n    this.snapshotSent.clear();", "    this.transferTarget = null;\n    this.catchUp = null;\n    this.snapshotSent.clear();"]],
    file: "test/catchup.test.ts",
    tests: ["a catch-up ended by the leader leaving office is counted as dropped, and only then"],
  },
  {
    name: "drop-counted-without-a-catch-up",
    path: "src/node.ts",
    edits: [["    if (this.catchUp === null) return;\n    this.catchUp = null;\n    this.stats.catchUpDrops++;", "    this.catchUp = null;\n    this.stats.catchUpDrops++;"]],
    file: "test/catchup.test.ts",
    tests: ["a catch-up ended by the leader leaving office is counted as dropped, and only then"],
  },
];

/** DECISIONS.md "Uncovered branches by line": the lcov report's reader. */
const UNCOVERED: Mutant[] = [
  {
    name: "lcov-functions-unsorted",
    path: "scripts/uncovered.ts",
    edits: [["      cur.functions.sort((a, b) => a.line - b.line || Number(a.name > b.name) - Number(a.name < b.name));\n", ""]],
    file: "test/uncovered.test.ts",
    tests: ["lists the lines, branches and functions never run, per file, in line order"],
  },
  {
    name: "lcov-fnda-matched-by-last-name",
    path: "scripts/uncovered.ts",
    edits: [["        const fn = fns[calls++];", "        const fn = fns.findLast((x) => x.name === name); calls++;"]],
    file: "test/uncovered.test.ts",
    tests: ["lists the lines, branches and functions never run, per file, in line order"],
  },
  {
    name: "lcov-fnda-name-unchecked",
    path: "scripts/uncovered.ts",
    edits: [["        if (fn.name !== name) {", "        if (false) {"]],
    file: "test/uncovered.test.ts",
    tests: ["refuses what is not lcov as Node writes it"],
  },
  {
    name: "lcov-fnda-count-unchecked",
    path: "scripts/uncovered.ts",
    edits: [["      if (calls !== fns.length) throw", "      if (false) throw"]],
    file: "test/uncovered.test.ts",
    tests: ["refuses what is not lcov as Node writes it"],
  },
  {
    name: "lcov-fn-after-fnda-accepted",
    path: "scripts/uncovered.ts",
    edits: [["        if (calls > 0) throw new Error", "        if (false) throw new Error"]],
    file: "test/uncovered.test.ts",
    tests: ["refuses what is not lcov as Node writes it"],
  },
  {
    name: "fingerprint-unsorted",
    path: "src/kv.ts",
    edits: [["sort(([a], [b]) => Number(a > b) - Number(a < b))", "sort(() => 0)"]],
    file: "test/invariants.test.ts",
    tests: ["kv: the fingerprint orders keys by UTF-16 code unit, whatever order they were written in"],
  },
  {
    name: "fingerprint-reversed",
    path: "src/kv.ts",
    edits: [["sort(([a], [b]) => Number(a > b) - Number(a < b))", "sort(([a], [b]) => Number(a < b) - Number(a > b))"]],
    file: "test/invariants.test.ts",
    tests: ["kv: the fingerprint orders keys by UTF-16 code unit, whatever order they were written in"],
  },
  {
    name: "fingerprint-locale-order",
    path: "src/kv.ts",
    edits: [["sort(([a], [b]) => Number(a > b) - Number(a < b))", "sort(([a], [b]) => a.localeCompare(b))"]],
    file: "test/invariants.test.ts",
    tests: ["kv: the fingerprint orders keys by UTF-16 code unit, whatever order they were written in"],
  },
  {
    name: "lcov-dash-refused",
    path: "scripts/uncovered.ts",
    edits: [["if (taken === '-' || count(taken, where) === 0)", "if (count(taken, where) === 0)"]],
    file: "test/uncovered.test.ts",
    tests: ["lists the lines, branches and functions never run, per file, in line order"],
  },
  {
    name: "lcov-line-never-run-ignored",
    path: "scripts/uncovered.ts",
    edits: [["if (count(hits, where) === 0) cur.lines.push", "if (false) cur.lines.push"]],
    file: "test/uncovered.test.ts",
    tests: ["lists the lines, branches and functions never run, per file, in line order"],
  },
  {
    name: "lcov-function-never-called-ignored",
    path: "scripts/uncovered.ts",
    edits: [["        if (n === 0) cur.functions.push(fn);", "        if (false) cur.functions.push(fn);"]],
    file: "test/uncovered.test.ts",
    tests: ["lists the lines, branches and functions never run, per file, in line order"],
  },
  {
    name: "lcov-lines-unsorted",
    path: "scripts/uncovered.ts",
    edits: [["      cur.lines.sort((a, b) => a - b);\n", ""]],
    file: "test/uncovered.test.ts",
    tests: ["lists the lines, branches and functions never run, per file, in line order"],
  },
  {
    name: "lcov-starts-shared-between-records",
    path: "scripts/uncovered.ts",
    edits: [["      fns = [];\n      calls = 0;\n", ""]],
    file: "test/uncovered.test.ts",
    tests: ["function starts belong to their own record"],
  },
  {
    name: "lcov-unended-record-accepted",
    path: "scripts/uncovered.ts",
    edits: [["  if (cur !== null) throw new Error(`the record for", "  if (false) throw new Error(`the record for"]],
    file: "test/uncovered.test.ts",
    tests: ["refuses what is not lcov as Node writes it"],
  },
  {
    name: "lcov-unknown-tag-accepted",
    path: "scripts/uncovered.ts",
    edits: [["      throw new Error(`${where}: unknown tag", "      void (`${where}: unknown tag"]],
    file: "test/uncovered.test.ts",
    tests: ["refuses what is not lcov as Node writes it"],
  },
  {
    name: "lcov-no-records-reported",
    path: "scripts/uncovered.ts",
    edits: [["  if (files.length === 0) {", "  if (false) {"]],
    file: "test/uncovered.test.ts",
    tests: ["the command prints the report and exits 0; a usage error, a missing file, no records or bad lcov exit 2"],
  },
];

export const MUTANTS: readonly Mutant[] = [...COVERAGE, ...UNCOVERED];
