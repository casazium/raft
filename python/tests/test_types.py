import unittest
from typing import Any

from raft_kv import apply_record, is_config_command


def entry(term: int, c: str) -> dict[str, Any]:
    return {"term": term, "command": c}


class ApplyRecordTest(unittest.TestCase):
    def test_folds_term_vote_snapshot_and_log(self) -> None:
        s = apply_record(None, {"termVote": {"currentTerm": 2, "votedFor": 1}})
        self.assertEqual(s, {"currentTerm": 2, "votedFor": 1, "log": [], "snapshot": None})
        s = apply_record(s, {"log": {"from": 1, "entries": [entry(1, "a"), entry(2, "b"), entry(2, "c")]}})
        self.assertEqual([e["command"] for e in s["log"]], ["a", "b", "c"])
        # A log record replaces everything stored from its index.
        s = apply_record(s, {"log": {"from": 2, "entries": [entry(3, "x")]}})
        self.assertEqual([e["command"] for e in s["log"]], ["a", "x"])
        # A snapshot drops the entries it covers and keeps later ones.
        snap = {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [0, 1, 2], "data": None}
        s = apply_record(s, {"snapshot": snap})
        self.assertIs(s["snapshot"], snap)
        self.assertEqual([e["command"] for e in s["log"]], ["x"])
        s = apply_record(s, {"log": {"from": 3, "entries": [entry(3, "y")]}})
        self.assertEqual([e["command"] for e in s["log"]], ["x", "y"])

    def test_a_log_record_must_meet_the_stored_log(self) -> None:
        with self.assertRaisesRegex(ValueError, "log record from 3 does not meet the stored log"):
            apply_record(None, {"log": {"from": 3, "entries": [entry(1, "a")]}})

    def test_config_command(self) -> None:
        self.assertTrue(is_config_command({"config": [0, 1]}))
        for c in (None, "config", {"config": 1}, {"id": "x"}):
            self.assertFalse(is_config_command(c))


if __name__ == "__main__":
    unittest.main()
