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

    def test_a_record_not_of_the_nodes_shape_raises_and_leaves_the_state_alone(self) -> None:
        # The same check as storage's fold (StorageTest.MALFORMED), so a caller folding stored or
        # received records is told rather than handed a log of keys or characters. Before, 14 of
        # these 37 were folded into a state holding them, and the rest raised TypeError,
        # AttributeError or KeyError.
        import copy
        from tests.test_storage import StorageTest
        state = apply_record(None, {"termVote": {"currentTerm": 1, "votedFor": 1},
                                    "log": {"from": 1, "entries": [entry(1, "a"), entry(1, "b")]}})
        before = copy.deepcopy(state)
        cases: list[Any] = [*StorageTest.MALFORMED.values(), *StorageTest.NOT_OBJECTS]
        for bad in cases:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                apply_record(state, bad)
            with self.subTest(bad=bad, state=None), self.assertRaises(ValueError):
                apply_record(None, bad)
        self.assertEqual(state, before)

    def test_records_at_the_edges_of_the_nodes_shape_are_folded(self) -> None:
        s = apply_record(None, {})
        self.assertEqual(s, {"currentTerm": 0, "votedFor": None, "log": [], "snapshot": None})
        s = apply_record(s, {"termVote": {"currentTerm": 0, "votedFor": 0}, "log": {"from": 1, "entries": []}})
        self.assertEqual(s, {"currentTerm": 0, "votedFor": 0, "log": [], "snapshot": None})
        s = apply_record(s, {"log": {"from": 1, "entries": [{"term": 0, "command": None, "extra": 1}]}, "other": [1]})
        self.assertEqual(s["log"], [{"term": 0, "command": None, "extra": 1}])
        s = apply_record(s, {"snapshot": {"lastIncludedIndex": 0}})
        self.assertEqual((s["snapshot"], len(s["log"])), ({"lastIncludedIndex": 0}, 1))

    def test_a_log_record_must_meet_the_stored_log(self) -> None:
        with self.assertRaisesRegex(ValueError, "log record from 3 does not meet the stored log"):
            apply_record(None, {"log": {"from": 3, "entries": [entry(1, "a")]}})

    def test_config_command(self) -> None:
        self.assertTrue(is_config_command({"config": [0, 1]}))
        for c in (None, "config", {"config": 1}, {"id": "x"}):
            self.assertFalse(is_config_command(c))


if __name__ == "__main__":
    unittest.main()
