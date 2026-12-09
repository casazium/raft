"""Recordings of the TypeScript node, replayed into this one (tests/fixtures/README.md)."""

import json
import os
import unittest
from unittest import mock

from raft_kv import PLANTED_BUGS, node
from raft_kv.replay import THROW, ReplayMismatch, incarnations, replay, replay_file

FIX = os.path.join(os.path.dirname(__file__), "fixtures")
PROFILES = ["default", "sparse", "membership", "lease", "catchup", "transfer", "follower", "inflight"]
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


if __name__ == "__main__":
    unittest.main()
