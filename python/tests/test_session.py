"""raft_kv.session: repeats answered from the table, unknown sessions refused, eviction identical everywhere."""

import json
import random
import unittest
from typing import Any, cast

from raft_kv.session import Sessions, is_envelope


class Log:
    """A state machine that records what it applied; "boom" raises without changing anything."""

    def __init__(self) -> None:
        self.applied: list[Any] = []

    def apply(self, c: Any) -> Any:
        if c == "boom":
            raise RuntimeError("boom")
        self.applied.append(c)
        if c == "set":
            return {1, 2}  # applied, but the result is not JSON
        return len(self.applied)

    def snapshot(self) -> Any:
        return list(self.applied)

    def restore(self, data: Any) -> None:
        self.applied = list(data)


def cmd(client: str, seq: int, c: Any) -> dict[str, Any]:
    return {"session": {"client": client, "seq": seq}, "command": c}


def reg(s: Sessions, max_sessions: int = 10_000) -> str:
    return cast(str, s.apply({"register": {"max": max_sessions}}).result)


class SessionTest(unittest.TestCase):
    def test_a_repeat_returns_the_first_outcome_and_applies_nothing(self) -> None:
        s = Sessions(Log())
        a = reg(s)
        self.assertEqual(s.apply(cmd(a, 1, "x")).result, 1)
        self.assertEqual(s.apply(cmd(a, 1, "x")).result, 1)  # a retry
        self.assertEqual(s.apply(cmd(a, 2, "y")).result, 2)
        self.assertEqual(s.apply(cmd(a, 1, "x")).error[0], "StaleCommand")  # type: ignore[index]
        self.assertEqual(s.app.applied, ["x", "y"])  # type: ignore[attr-defined]
        self.assertEqual(s.duplicates, 2)
        self.assertNotEqual(reg(s), a)  # registering again opens another session
        self.assertEqual(s.apply(cmd(a, 2, "y")).result, 2)

    def test_an_evicted_id_never_comes_back(self) -> None:
        # The review's sequence: a client that could re-register its own id after eviction got a
        # fresh session at seq 0, and its retried seq 1 applied a second time.
        s = Sessions(Log())
        a = reg(s, 1)
        s.apply(cmd(a, 1, "x"))
        b = reg(s, 1)  # evicts a
        self.assertEqual(s.apply(cmd(a, 1, "x")).error[0], "SessionExpired")  # type: ignore[index]
        ids = {a, b} | {reg(s, 1) for _ in range(50)}
        self.assertEqual(len(ids), 52)  # every registration a new id
        self.assertEqual(s.apply(cmd(a, 1, "x")).error[0], "SessionExpired")  # type: ignore[index]
        self.assertEqual(s.app.applied, ["x"])  # type: ignore[attr-defined]
        r = Sessions(Log())
        r.restore(json.loads(json.dumps(s.snapshot())))
        self.assertNotIn(reg(r), ids)  # the counter survives a snapshot

    def test_the_limit_comes_from_the_log_not_the_replica(self) -> None:
        # Replicas built with nothing in common but the log evict the same sessions.
        log = [{"register": {"max": 2}}, {"register": {"max": 2}}, cmd("1", 1, "x"), {"register": {"max": 2}}, cmd("2", 1, "y"), cmd("1", 2, "z")]
        outs = [[(o.result, o.error) for o in map(Sessions(Log()).apply, log)] for _ in range(2)]
        self.assertEqual(outs[0], outs[1])
        self.assertEqual(outs[0][4][1][0], "SessionExpired")  # type: ignore[index]  # 2 was least recently used

    def test_failures_are_outcomes_too(self) -> None:
        s = Sessions(Log())
        a = reg(s)
        first = s.apply(cmd(a, 1, "boom"))
        self.assertEqual(first.error, ("CommandFailed", "RuntimeError: boom"))
        self.assertIsInstance(first.exc, RuntimeError)
        again = s.apply(cmd(a, 1, "boom"))
        self.assertEqual((again.error, again.exc), (first.error, None))  # recorded, not re-run
        self.assertEqual(s.app.applied, [])  # type: ignore[attr-defined]
        bad = s.apply(cmd(a, 2, "set"))  # applied, but its result is not JSON
        self.assertEqual(bad.error[0], "BadResult")  # type: ignore[index]
        self.assertEqual(s.app.applied, ["set"])  # type: ignore[attr-defined]
        no_session = s.apply({"command": "boom"})
        self.assertIsInstance(no_session.exc, RuntimeError)

    def test_unknown_sessions_and_bad_entries_are_refused(self) -> None:
        s = Sessions(Log())
        self.assertEqual(s.apply(cmd("nobody", 1, "x")).error[0], "SessionExpired")  # type: ignore[index]
        bad: Any
        for bad in ({"session": {"client": "a", "seq": 0}, "command": 1}, {"session": {"client": "", "seq": 1}, "command": 1},
                    {"register": "a"}, {"register": {"max": 0}}, {"register": {}}, {"command": 1, "x": 2}, [1], None):
            self.assertFalse(is_envelope(bad), bad)
            self.assertEqual(s.apply(bad).error[0], "BadEntry")  # type: ignore[index]
        self.assertEqual(s.app.applied, [])  # type: ignore[attr-defined]

    def test_eviction_is_least_recently_used_and_survives_a_snapshot(self) -> None:
        rng = random.Random(3)
        a, b = Sessions(Log()), Sessions(Log())
        seqs: dict[str, int] = {}
        outs_a, outs_b = [], []
        for i in range(2000):
            if not seqs or rng.random() < 0.05:
                op: Any = {"register": {"max": 8}}
            else:
                c = rng.choice(sorted(seqs))
                seqs[c] += 1
                op = cmd(c, seqs[c], c)
            o = a.apply(op)
            if "register" in op:
                seqs[o.result] = 0
            outs_a.append((o.result, o.error))
            if i == 1000:
                b.restore(json.loads(json.dumps(a.snapshot())))
            if i > 1000:
                o = b.apply(op)
                outs_b.append((o.result, o.error))
        self.assertEqual(outs_a[1001:], outs_b)
        self.assertLessEqual(len(a), 8)
        self.assertGreater(a.evicted, 0)
        self.assertTrue(any(e and e[0] == "SessionExpired" for _, e in outs_a))
        # Least recently used goes first: a command touches its session.
        s = Sessions(Log())
        x, y = reg(s, 2), reg(s, 2)
        s.apply(cmd(x, 1, "x"))
        reg(s, 2)  # evicts y, not x
        self.assertIsNone(s.apply(cmd(x, 2, "x2")).error)
        self.assertEqual(s.apply(cmd(y, 1, "y")).error[0], "SessionExpired")  # type: ignore[index]


if __name__ == "__main__":
    unittest.main()
