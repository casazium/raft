"""Recordings of the TypeScript node, replayed into this one (tests/fixtures/README.md)."""

import contextlib
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from raft_kv import PLANTED_BUGS, node
from raft_kv.replay import THROW, ReplayMismatch, _Replay, find, incarnations, replay, replay_file
from raft_kv.replay import main as replay_main

FIX = os.path.join(os.path.dirname(__file__), "fixtures")
PROFILES = ["default", "sparse", "membership", "lease", "catchup", "transfer", "follower", "inflight", "pauses", "asked", "kept", "skips"]
# Further seeds, for paths seed 1 does not reach: catchup 45 keeps a catch-up through a check that
# found no progress, and catchup 20 gives one up after CATCH_UP_PATIENCE such checks, so a patience
# of 9 or 11 diverges from it (node.CATCH_UP_PATIENCE).
EXTRA = ["profile-catchup-seed20", "profile-catchup-seed45"]


def fixture(name: str) -> str:
    return os.path.join(FIX, f"{name}.jsonl.gz")


def replays(name: str) -> bool:
    try:
        for inc in incarnations(fixture(name)):
            replay(inc)
    except ReplayMismatch:
        return False
    return True


def without_bug(inc: list[str], bug: str) -> list[str]:
    h = json.loads(inc[0])
    h[1]["config"]["plantedBugs"].pop(bug)
    return [json.dumps(h, separators=(",", ":"))] + inc[1:]


class ReplayTest(unittest.TestCase):
    def test_every_fixture_replays_exactly(self) -> None:
        names = sorted(f for f in os.listdir(FIX) if f.endswith(".jsonl.gz"))
        self.assertEqual(len(names), len(PROFILES) + len(EXTRA) + len(PLANTED_BUGS))
        thrown = 0
        for f in names:
            path, n, lines, t, err = replay_file(os.path.join(FIX, f))
            self.assertIsNone(err, f)
            self.assertGreater(lines, 0, f)
            thrown += t
        self.assertGreaterEqual(thrown, 5, "fixtures that end at a host call that threw")

    def test_each_planted_bug_changes_its_recording(self) -> None:
        # Its fixture replays with the bug on (above) and diverges with it off: the port's bug is
        # what made the TypeScript node do what it did.
        for bug in PLANTED_BUGS:
            diverged = False
            for inc in incarnations(fixture(f"bug-{bug}")):
                if bug not in json.loads(inc[0])[1]["config"].get("plantedBugs", {}):
                    continue
                try:
                    replay(without_bug(inc, bug))
                except ReplayMismatch:
                    diverged = True
            self.assertTrue(diverged, bug)

    def test_a_changed_core_fails_replay(self) -> None:
        with mock.patch.object(node.RaftNode, "_majority", lambda self: len(self._voters) // 2 + 2):
            self.assertFalse(replays("profile-default-seed1"))
        with mock.patch.object(node, "_base36", lambda n: format(n, "x")):
            self.assertTrue(replays("profile-default-seed1"), "the default profile draws no read nonce")
            self.assertFalse(replays("profile-follower-seed1"))
        with mock.patch.object(node.RaftNode, "_lease_expiry", lambda self: float("inf")):
            self.assertFalse(replays("profile-lease-seed1"))

    def test_a_changed_recording_fails_replay(self) -> None:
        inc = next(incarnations(fixture("profile-default-seed1")))
        i = next(k for k, line in enumerate(inc) if k > 50 and line.startswith('["send"'))
        bad = inc[:i] + [inc[i].replace('"term":1', '"term":9', 1)] + inc[i + 1 :]
        self.assertNotEqual(bad[i], inc[i])
        with self.assertRaisesRegex(ReplayMismatch, f"^line {i + 1}: expected"):
            replay(bad)
        with self.assertRaisesRegex(ReplayMismatch, "past the end|never|expected an input|node did"):
            replay(inc[:-1] + ['["sync"]'])
        with self.assertRaisesRegex(ReplayMismatch, "a throw that is not the last line"):
            j = next(k for k, line in enumerate(inc) if k > 50 and line.startswith('["send"'))
            replay(inc[: j + 1] + [THROW] + inc[j + 1 :])



class ReplayToolTest(unittest.TestCase):
    """What replay says about recordings it cannot reproduce, and the command line over them."""

    def setUp(self) -> None:
        self.inc = next(incarnations(fixture("profile-default-seed1")))
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_each_kind_of_bad_recording_is_named(self) -> None:
        inc = self.inc
        self.assertEqual(inc[1], '["call","start",[]]')
        cases = [
            (["[\"call\",\"start\",[]]"] + inc[1:], "^line 1: not a recording header$"),
            ([inc[0], '["call","noSuchInput",[]]'] + inc[2:], "^line 2: unknown input noSuchInput$"),
            ([inc[0], inc[2]] + inc[1:], "^line 2: expected an input, recording has .*rand"),
            (inc[:2], "^line 3: node asked for rand past the end of the recording$"),
        ]
        for lines, message in cases:
            with self.subTest(message), self.assertRaisesRegex(ReplayMismatch, message):
                replay(lines)
        # A recording that stops after its input, where the node has more to say, says so.
        k = next(i for i, line in enumerate(inc) if i > 2 and line.startswith('["call"'))
        with self.assertRaisesRegex(ReplayMismatch, "expected the end of the recording, node did"):
            replay(inc[: k + 1])  # cut right after an input
        # A header alone is a node made and given nothing: one line, replayed.
        self.assertEqual(replay(inc[:1]), 1)

    def test_a_throw_ends_an_incarnation_even_inside_its_constructor(self) -> None:
        # This planted-bug node draws a random number while it is made; a host that threw there
        # ends the recording at once.
        inc = next(incarnations(fixture("bug-followerOwnCommit")))
        self.assertTrue(inc[1].startswith('["rand"'))
        self.assertEqual(replay([inc[0], THROW]), 2)

    def test_a_float_the_fast_encoder_writes_differently_still_matches(self) -> None:
        # json.dumps writes 150.0 where JSON.stringify writes 150: the exact encoder decides.
        r = _Replay(["[\"new\",{}]", '["timer","election",150]', '["timer","election",151]'])
        r.i = 1
        r.out(["timer", "election", 150.0])
        self.assertEqual(r.i, 2)
        with self.assertRaisesRegex(ReplayMismatch, "^line 3: expected .*151.*node did .*152"):
            r.out(["timer", "election", 152.0])

    def test_replay_file_reads_plain_and_gzipped_and_reports_the_first_mismatch(self) -> None:
        plain = os.path.join(self.tmp, "one.jsonl")
        with open(plain, "w") as f:
            f.write("\n".join(self.inc) + "\n\n")  # a blank line is skipped
        self.assertEqual(replay_file(plain), (plain, 1, len(self.inc), 0, None))
        packed = os.path.join(self.tmp, "one.jsonl.gz")
        with gzip.open(packed, "wt", encoding="utf-8") as g:
            g.write("\n".join(self.inc) + "\n")
        self.assertEqual(replay_file(packed), (packed, 1, len(self.inc), 0, None))
        bad = os.path.join(self.tmp, "bad.jsonl")
        with open(bad, "w") as f:
            f.write("\n".join(self.inc + self.inc[:1] + ['["call","noSuchInput",[]]']) + "\n")
        path, n, lines, thrown, err = replay_file(bad)
        self.assertEqual((n, lines, thrown), (1, len(self.inc), 0))
        self.assertEqual(err, "incarnation 2: line 2: unknown input noSuchInput")

    def test_an_empty_file_has_no_incarnations(self) -> None:
        empty = os.path.join(self.tmp, "empty.jsonl")
        with open(empty, "w") as f:
            f.write("\n")
        self.assertEqual(list(incarnations(empty)), [])
        self.assertEqual(replay_file(empty), (empty, 0, 0, 0, None))

    def test_run_as_a_program_its_exit_status_says_whether_all_replayed(self) -> None:
        good = os.path.join(self.tmp, "good.jsonl")
        with open(good, "w") as f:
            f.write("\n".join(self.inc) + "\n")
        bad = os.path.join(self.tmp, "bad.jsonl")
        with open(bad, "w") as f:
            f.write("[\"call\",\"start\",[]]\n")
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        for path, status in ((good, 0), (bad, 1)):
            p = subprocess.run([sys.executable, "-m", "raft_kv.replay", path, "-j", "1"], cwd=here,
                               capture_output=True, text=True, timeout=60)
            self.assertEqual(p.returncode, status, p.stderr)

    def test_run_as_a_program_in_this_process_it_exits_with_main_s_status(self) -> None:
        # Run here so coverage sees the module's last line. Run as __main__, replay_file cannot be
        # pickled for the worker processes, so this replays no files: an empty directory, status 0,
        # and the file count said. The test above checks both statuses in another process.
        import runpy
        import warnings

        empty = os.path.join(self.tmp, "none")
        os.mkdir(empty)
        out = io.StringIO()
        with mock.patch.object(sys, "argv", ["replay", empty, "-j", "1"]), warnings.catch_warnings(), \
                contextlib.redirect_stdout(out):
            warnings.simplefilter("ignore", RuntimeWarning)  # runpy: the module is already imported
            with self.assertRaises(SystemExit) as e:
                runpy.run_module("raft_kv.replay", run_name="__main__")
        self.assertEqual(e.exception.code, 0)
        self.assertTrue(out.getvalue().startswith("0 files, 0 replayed exactly"), out.getvalue())

    def test_find_walks_directories_and_keeps_files_named(self) -> None:
        os.makedirs(os.path.join(self.tmp, "d", "e"))
        for name in ("d/b.jsonl", "d/a.jsonl.gz", "d/e/c.jsonl", "d/notes.txt"):
            open(os.path.join(self.tmp, name), "w").close()
        named = os.path.join(self.tmp, "named.any")
        got = find([os.path.join(self.tmp, "d"), named])
        self.assertEqual([os.path.relpath(p, self.tmp) for p in got],
                         sorted(["d/a.jsonl.gz", "d/b.jsonl", os.path.join("d", "e", "c.jsonl"), "named.any"]))

    def test_the_command_line_totals_and_fails_on_a_mismatch(self) -> None:
        good = os.path.join(self.tmp, "good.jsonl")
        with open(good, "w") as f:
            f.write("\n".join(self.inc) + "\n")
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(replay_main([good, "-j", "1"]), 0)
        self.assertEqual(out.getvalue(), f"1 files, 1 replayed exactly; 1 incarnations, {len(self.inc)} lines, "
                                         "0 ending at a host call that threw\n")
        self.assertEqual(err.getvalue(), "")
        for i in range(2):
            with open(os.path.join(self.tmp, f"bad{i}.jsonl"), "w") as f:
                f.write("[\"call\",\"start\",[]]\n")
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(replay_main([self.tmp, "-j", "1", "--max-failures", "1"]), 1)
        self.assertIn("3 files, 1 replayed exactly", out.getvalue())
        self.assertEqual(err.getvalue().count("MISMATCH"), 1)  # the second is past --max-failures
        self.assertIn("not a recording header", err.getvalue())


if __name__ == "__main__":
    unittest.main()
