"""raft_kv.wire: every message the node sends passes; anything else is refused."""

import copy
import json
import os
import unittest
from typing import Any

from raft_kv.replay import incarnations
from raft_kv.wire import SHAPES, check_message

from .test_storage import FIX, PROFILES


def sent() -> list[tuple[int, dict[str, Any]]]:
    """(sender, message) for every send in the profile fixtures and a sample of the bug fixtures."""
    out = []
    names = [f"profile-{p}-seed1" for p in PROFILES] + [f[:-9] for f in sorted(os.listdir(FIX)) if f.startswith("bug-")]
    for name in names:
        for inc in incarnations(os.path.join(FIX, f"{name}.jsonl.gz")):
            me = json.loads(inc[0])[1]["id"]
            out += [(me, json.loads(l)[2]) for l in inc[1:] if l.startswith('["send"')]
    return out


class WireTest(unittest.TestCase):
    def test_an_unknown_type_nested_deeply_is_refused_with_a_short_message(self) -> None:
        # Python 3.15's json reads 100,000 levels; the message's repr() of such a type then
        # overflowed the stack, a RecursionError the transport does not catch (the review of
        # "Nesting that depends on the version"). Built without json, so every version meets it.
        deep: list[Any] = []
        for _ in range(100_000):
            deep = [deep]
        for t in (deep, {"x": deep}):
            with self.assertRaisesRegex(ValueError, r"^unknown message type [\[{].{0,60}$"):
                check_message(1, {"type": t})
        with self.assertRaisesRegex(ValueError, r"^unknown message type 'nope'$"):
            check_message(1, {"type": "nope"})

    def test_every_recorded_message_passes(self) -> None:
        msgs = sent()
        self.assertEqual({m["type"] for _, m in msgs}, set(SHAPES) - {"AtWork", "SnapshotTurn"})  # every type of a node's seen at least once
        for frm, m in msgs:
            check_message(frm, m)
        self.assertGreater(len(msgs), 10000)

    def test_a_promise_is_a_duration_and_may_be_left_out(self) -> None:
        msgs = sent()
        for t in ("AppendEntriesReply", "InstallSnapshotReply"):
            frm, m = next((f, m) for f, m in msgs if m["type"] == t)
            bare = {k: v for k, v in m.items() if k != "promise"}
            check_message(frm, bare)
            for good in (0, 150, 142.85714285714286, 2**53 - 1):
                check_message(frm, {**bare, "promise": good})
            for bad in (-1, -0.5, float("nan"), float("inf"), 2**53, 10**400, True, None, "150", [150]):
                with self.assertRaises(ValueError, msg=repr(bad)[:20]):
                    check_message(frm, {**bare, "promise": bad})

    def test_malformed_messages_are_refused(self) -> None:
        msgs = sent()
        one = {t: next((f, m) for f, m in msgs if m["type"] == t) for t in SHAPES if t not in ("AtWork", "SnapshotTurn")}
        refused = 0
        for t, (frm, m) in one.items():
            for k in list(m):
                if k == "type":
                    continue
                bad: Any
                for bad in ("x", -1, None, 1.5, True, [], {}):
                    mm = copy.deepcopy(m)
                    mm[k] = bad
                    try:
                        check_message(frm, mm)
                    except ValueError:
                        refused += 1
                        continue
                    # Accepted: only where the field really may hold it.
                    ok = {("index", "None"), ("entries", "[]"), ("id", "'x'"), ("data", "'x'")} | {
                        (f, "True") for f in ("success", "voteGranted", "preVote", "transfer", "done")
                    }
                    self.assertIn((k, repr(bad)), ok, (t, k, bad))
                mm = copy.deepcopy(m)
                del mm[k]
                if k not in ("preVote", "transfer", "prevLogIndex", "promise"):
                    with self.assertRaises(ValueError, msg=(t, k)):
                        check_message(frm, mm)
            with self.assertRaises(ValueError):
                check_message(frm, {**m, "extra": 1})
            if "leaderId" in m or "candidateId" in m:
                with self.assertRaises(ValueError):
                    check_message(frm + 100, m)  # names someone else as its sender
        self.assertGreater(refused, 200)
        for bad in ([], "x", {"type": "Nope", "term": 1}, {"term": 1}, {"type": []}, {"type": {}}, {"type": None}):
            with self.assertRaises(ValueError):
                check_message(1, bad)
        entries = one["AppendEntries"]
        e: Any
        for e in ([{"term": 1}], [{"term": "1", "command": None}], [{"term": 1, "command": None, "x": 1}], {}):
            with self.assertRaises(ValueError):
                check_message(entries[0], {**entries[1], "entries": e})


class FieldNameTest(unittest.TestCase):
    def test_an_unknown_field_is_named_in_short(self) -> None:
        with self.assertRaises(ValueError) as e:
            check_message(2, {"type": "RequestVote", "a\nb" + "x" * 10_000: 1})
        self.assertLess(len(str(e.exception)), 120)
        self.assertNotIn("\n", str(e.exception))
        self.assertIn("unknown field", str(e.exception))


if __name__ == "__main__":
    unittest.main()
