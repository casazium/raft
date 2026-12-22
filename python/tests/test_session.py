"""raft_kv.session: repeats answered from the table, unknown sessions refused, eviction identical everywhere."""

import json
import random
import unittest
import unittest.mock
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
        if c == "lone":
            return ["\ud800"]  # applied, but UTF-8 cannot hold the result
        if c == "lone boom":
            raise RuntimeError("\udfff")
        if type(c) is list and c[0] == "wide":  # ["wide", n]: n empty lists, two levels
            return [[] for _ in range(c[1])]
        if type(c) is list and c[0] == "deep":  # ["deep", levels, "list" | "tuple" | "dict"]
            v: Any = 1
            for _ in range(c[1]):
                v = (v,) if c[2] == "tuple" else {"k": v} if c[2] == "dict" else [v]
            return v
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

    def test_what_is_recorded_can_be_written_as_utf8(self) -> None:
        # The session table goes into the snapshot, which storage writes as UTF-8: a result or a
        # message holding a lone surrogate would stop the server at its next checkpoint.
        s = Sessions(Log())
        a = reg(s)
        lone = s.apply(cmd(a, 1, "lone"))
        self.assertEqual(lone.error[0], "BadResult")  # type: ignore[index]
        self.assertEqual(s.app.applied, ["lone"])  # type: ignore[attr-defined]  # it did take effect
        boom = s.apply(cmd(a, 2, "lone boom"))
        self.assertEqual(boom.error, ("CommandFailed", "RuntimeError: \\udfff"))
        self.assertEqual(s.apply(cmd(a, 2, "lone boom")).error, boom.error)
        json.dumps(s.snapshot(), ensure_ascii=False).encode("utf-8")  # raises if it cannot be stored

    def test_a_result_too_deep_to_store_is_bad_result(self) -> None:
        # The table keeps a result 7 levels down in the checkpoint storage writes. Deeper than
        # storage's 512, it was taken, and every replica stopped at its next snapshot (the review:
        # 506 levels; before storage had its bound, 3.11 took about 980).
        from raft_kv import session, storage
        self.assertEqual((session.RESULT_DEPTH, session.SNAPSHOT_DEPTH), (505, 508))

        def stored(s: Sessions) -> bytes:  # as the server and the node hold it, then the checkpoint
            snap = {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": json.loads(json.dumps(s.snapshot()))}
            return storage._dumps({"node": 1, "state": {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snap}})

        for how in ("list", "tuple", "dict"):
            with self.subTest(how=how):
                s = Sessions(Log())
                a = reg(s)
                ok = s.apply(cmd(a, 1, ["deep", 505, how]))
                self.assertIsNone(ok.error)
                stored(s)  # writes
                bad = s.apply(cmd(a, 2, ["deep", 506, how]))
                self.assertEqual(bad.error, ("BadResult", "applied, but the result nests deeper than 505 levels"))
                self.assertEqual(len(s.app.applied), 2)  # type: ignore[attr-defined]  # it did take effect
                self.assertEqual(s.apply(cmd(a, 2, ["deep", 506, how])).error, bad.error)  # recorded
                # Far deeper, the same error on every version: json's own limit gave 3.11 "not
                # JSON: maximum recursion depth exceeded" and 3.15 this, and the table, which every
                # replica holds, differed (the second review).
                self.assertEqual(s.apply(cmd(a, 3, ["deep", 2_000, how])).error, bad.error)
                stored(s)
                # One level more allowed, and the snapshot it makes cannot be stored: the bound is
                # exactly what the table can hold.
                with unittest.mock.patch.object(session, "RESULT_DEPTH", 506):
                    t = Sessions(Log())
                    b = reg(t)
                    self.assertIsNone(t.apply(cmd(b, 1, ["deep", 506, how])).error)
                    with self.assertRaisesRegex(ValueError, "nested deeper than 512"):
                        stored(t)
        # Wide but shallow: more brackets than the bound, so walked, and taken.
        s = Sessions(Log())
        a = reg(s)
        wide = s.apply(cmd(a, 1, ["wide", 2_000]))
        self.assertEqual(wide.result, [[]] * 2_000)
        stored(s)

    def test_unknown_sessions_and_bad_entries_are_refused(self) -> None:
        s = Sessions(Log())
        self.assertEqual(s.apply(cmd("nobody", 1, "x")).error[0], "SessionExpired")  # type: ignore[index]
        bad: Any
        for bad in ({"session": {"client": "a", "seq": 0}, "command": 1}, {"session": {"client": "", "seq": 1}, "command": 1},
                    {"session": {"client": "\ud800", "seq": 1}, "command": 1}, {"register": "a"}, {"register": {"max": 0}}, {"register": {}}, {"command": 1, "x": 2}, [1], None):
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


def treg(s: Sessions, at: int, max_sessions: int = 2, idle: int = 1000) -> Any:
    o = s.apply({"register": {"max": max_sessions, "idle": idle}, "at": at})
    return o.result if o.error is None else o.error[0]


def tcmd(client: str, seq: int, c: Any, at: int) -> dict[str, Any]:
    return {**cmd(client, seq, c), "at": at}


class IdleEvictionTest(unittest.TestCase):
    """A session used within `idle` is never evicted: a full table refuses the registration."""

    def test_a_full_table_of_sessions_in_use_refuses_rather_than_evicts(self) -> None:
        s = Sessions(Log())
        a, b = treg(s, 0), treg(s, 0)
        self.assertEqual(treg(s, 999), "SessionLimit")
        self.assertEqual((s.refused, s.evicted, len(s)), (1, 0, 2))
        self.assertIsNone(s.apply(tcmd(a, 1, "a", 999)).error)
        self.assertIsNone(s.apply(tcmd(b, 1, "b", 999)).error)
        # At 1999 both have been idle 1000 ms; a was used first, so a goes. The refused
        # registration handed out no id: this one gets "3".
        self.assertEqual(treg(s, 1999), "3")
        self.assertEqual(s.evicted, 1)
        self.assertEqual(s.apply(tcmd(a, 2, "a2", 1999)).error[0], "SessionExpired")  # type: ignore[index]
        self.assertIsNone(s.apply(tcmd(b, 2, "b2", 1999)).error)

    def test_the_least_recently_used_idle_session_goes_and_a_used_one_stays(self) -> None:
        s = Sessions(Log())
        a, b = treg(s, 0), treg(s, 0)
        s.apply(tcmd(a, 1, "a", 500))  # a used at 500, b last at 0
        self.assertEqual(treg(s, 1000), "3")  # b idle 1000 ms: evicted
        self.assertEqual(s.apply(tcmd(b, 1, "b", 1000)).error[0], "SessionExpired")  # type: ignore[index]
        self.assertIsNone(s.apply(tcmd(a, 2, "a2", 1000)).error)
        self.assertEqual(treg(s, 1499), "SessionLimit")  # 3 registered at 1000, a used at 1000
        # A command refreshes its session's time, not only its place in line: x used at 900 is
        # first in line at 1500 but has been idle only 600 ms.
        s = Sessions(Log())
        x, y = treg(s, 0), treg(s, 0)
        s.apply(tcmd(x, 1, "x", 900))
        self.assertEqual(treg(s, 1000), "3")  # y goes
        self.assertEqual(treg(s, 1500), "SessionLimit")
        self.assertIsNone(s.apply(tcmd(x, 2, "x2", 1500)).error)

    def test_a_flood_of_registrations_never_evicts_a_session_in_use(self) -> None:
        # The attack this guards against: one client registering until everyone else is evicted.
        s = Sessions(Log())
        victim = treg(s, 0, max_sessions=10, idle=60_000)
        seq = 0
        outcomes: dict[Any, int] = {}
        for t in range(0, 600_000, 100):  # ten minutes, a registration every 100 ms
            r = treg(s, t, max_sessions=10, idle=60_000)
            key = "SessionLimit" if r == "SessionLimit" else "ok"
            outcomes[key] = outcomes.get(key, 0) + 1
            if t % 30_000 == 0:  # the victim calls every 30 s
                seq += 1
                self.assertIsNone(s.apply(tcmd(victim, seq, seq, t)).error, t)
        self.assertGreater(outcomes["SessionLimit"], 5000)
        self.assertGreater(s.evicted, 0)  # the flood's own idle sessions are recycled
        self.assertEqual(s.app.applied, list(range(1, seq + 1)))  # type: ignore[attr-defined]

    def test_the_clock_is_the_log_s_and_never_goes_back(self) -> None:
        s = Sessions(Log())
        a, b = treg(s, 10_000), treg(s, 10_000)
        # A leader whose clock is behind: time stays at 10,000, so nothing has been idle.
        self.assertEqual(treg(s, 0), "SessionLimit")
        s.apply(tcmd(a, 1, "a", 5))  # touches a at the table's 10,000, not at 5
        self.assertEqual(treg(s, 11_000), "3")  # b (10,000) is the one idle 1000 ms
        self.assertIsNone(s.apply(tcmd(a, 2, "a2", 11_000)).error)
        # A command stamped behind the table's clock touches its session at the table's time:
        # c used "at 0" was used at 10,000, so at 10,500 it has been idle only 500 ms.
        s2 = Sessions(Log())
        c, d = treg(s2, 10_000), treg(s2, 10_000)
        s2.apply(tcmd(c, 1, "c", 0))
        s2.apply(tcmd(d, 1, "d", 10_200))  # c is first in line
        self.assertEqual(treg(s2, 10_500), "SessionLimit")
        # Entries without "at" (written before it existed) leave the clock alone.
        self.assertEqual(s.apply({"register": {"max": 2, "idle": 1000}}).error, ("SessionLimit", "2 sessions, all used in the last 1000 ms"))

    def test_replicas_and_a_restored_snapshot_agree(self) -> None:
        rng = random.Random(5)
        ops: list[Any] = []
        ids: list[str] = []
        t = 0
        a, b, c = Sessions(Log()), Sessions(Log()), Sessions(Log())
        seqs: dict[str, int] = {}
        outs: list[list[Any]] = [[], [], []]
        for i in range(3000):
            t += rng.choice([0, 0, 10, 100, 2000]) - (50 if rng.random() < 0.1 else 0)  # some clocks behind
            t = max(t, 0)
            if not seqs or rng.random() < 0.2:
                op: Any = {"register": {"max": 6, "idle": 3000}, "at": t}
            else:
                cid = rng.choice(sorted(seqs))
                seqs[cid] += 1
                op = tcmd(cid, seqs[cid], cid, t)
            o = a.apply(op)
            if "register" in op and o.error is None:
                seqs[o.result] = 0
            outs[0].append((o.result, o.error))
            o = b.apply(json.loads(json.dumps(op)))
            outs[1].append((o.result, o.error))
            if i == 1500:
                c.restore(json.loads(json.dumps(a.snapshot())))
            if i > 1500:
                o = c.apply(op)
                outs[2].append((o.result, o.error))
        self.assertEqual(outs[0], outs[1])
        self.assertEqual(outs[0][1501:], outs[2])
        self.assertEqual(a.snapshot(), c.snapshot())
        self.assertGreater(a.refused, 0)
        self.assertGreater(a.evicted, 0)

    def test_a_restored_replica_keeps_the_clock(self) -> None:
        # Restored at 10,000, then a leader whose clock is far behind: the copy must decide as the
        # original does, so the clock has to travel in the snapshot.
        s = Sessions(Log())
        a, b = treg(s, 10_000), treg(s, 10_000)
        r = Sessions(Log())
        r.restore(json.loads(json.dumps(s.snapshot())))
        for t in (s, r):
            t.apply(tcmd(a, 1, "a", 5))
            t.apply(tcmd(b, 1, "b", 5))
        self.assertEqual([treg(t, 1010) for t in (s, r)], ["SessionLimit", "SessionLimit"])
        self.assertEqual(s.snapshot(), r.snapshot())

    def test_a_restored_replica_keeps_each_session_s_last_use(self) -> None:
        # Restored, then asked to register with nothing touched in between: a (used at 600) must
        # still count as in use at 1500, on the copy as on the original.
        s = Sessions(Log())
        a, b = treg(s, 0), treg(s, 500)
        s.apply(tcmd(a, 1, "a", 600))
        r = Sessions(Log())
        r.restore(json.loads(json.dumps(s.snapshot())))
        self.assertEqual([treg(t, 1500) for t in (s, r)], ["3", "3"])  # b, idle 1000, goes
        self.assertEqual([treg(t, 1550) for t in (s, r)], ["SessionLimit", "SessionLimit"])
        self.assertEqual(s.snapshot(), r.snapshot())

    def test_a_retry_of_the_latest_command_keeps_the_session_in_use(self) -> None:
        # A client whose reply keeps getting lost sends the same seq again and again: that is use.
        s = Sessions(Log())
        a, b = treg(s, 0), treg(s, 0)
        self.assertEqual(s.apply(tcmd(a, 1, "a", 2)).result, 1)
        for t in (1400, 1800):
            self.assertEqual(s.apply(tcmd(a, 1, "a", t)).result, 1)  # repeats of a's latest
        s.apply(tcmd(b, 1, "b", 1900))  # a is first in line
        self.assertEqual(treg(s, 2002), "SessionLimit")  # a last used at 1800, not 2
        self.assertEqual(treg(s, 2800), "3")  # now a, idle 1000, goes
        self.assertEqual(s.apply(tcmd(a, 2, "a2", 2800)).error[0], "SessionExpired")  # type: ignore[index]

    def test_a_new_session_is_stamped_with_the_table_s_clock(self) -> None:
        s = Sessions(Log())
        a = treg(s, 10_000)
        b = treg(s, 0)  # from a leader behind: registered at the table's 10,000, not at 0
        self.assertEqual(s.apply(tcmd(a, 1, "a", 10_500)).result, 1)
        self.assertEqual(treg(s, 10_999), "SessionLimit")  # b, first in line, idle 999
        self.assertEqual(treg(s, 11_000), "3")
        self.assertEqual(s.apply(tcmd(b, 1, "b", 11_000)).error[0], "SessionExpired")  # type: ignore[index]
        # A register without "at" is stamped with the clock as it stands, too.
        u = Sessions(Log())
        x, y = treg(u, 5000), cast(str, u.apply({"register": {"max": 2, "idle": 1000}}).result)
        u.apply(tcmd(x, 1, "x", 5100))
        self.assertEqual(treg(u, 5999), "SessionLimit")  # y, registered at 5000, idle 999
        self.assertEqual(treg(u, 6000), "3")

    def test_a_smaller_max_evicts_every_idle_session_it_must_then_may_refuse(self) -> None:
        s = Sessions(Log())
        ids = [treg(s, t, max_sessions=5) for t in (0, 0, 0, 2000, 2000)]
        self.assertEqual(treg(s, 2500, max_sessions=2), "SessionLimit")  # evicts 3 idle, then 2 in use
        self.assertEqual((s.evicted, s.refused, len(s)), (3, 1, 2))
        for i in ids[:3]:
            self.assertEqual(s.apply(tcmd(i, 1, "x", 2500)).error[0], "SessionExpired")  # type: ignore[index]
        self.assertEqual(treg(s, 3000, max_sessions=3), "6")  # room for one more
        self.assertEqual(len(s), 3)

    def test_one_wrong_clock_costs_at_most_an_hour(self) -> None:
        hour = 3_600_000
        s = Sessions(Log())
        t0 = 1_800_000_000_000  # 2027
        a, b = treg(s, t0), treg(s, t0)  # the first stamp sets the clock, however far from 0
        self.assertEqual(s.snapshot()["now"], t0)
        s.apply(tcmd(a, 1, "a", t0 + 100 * 365 * 24 * hour))  # one leader thinks it is 2127
        self.assertEqual(s.snapshot()["now"], t0 + hour)
        # Correct clocks again: a was used "at t0 + 1 h", so it ages from there.
        self.assertEqual(treg(s, t0 + hour), "3")  # b, idle an hour, goes
        self.assertEqual(treg(s, t0 + hour + 999), "SessionLimit")
        self.assertEqual(treg(s, t0 + hour + 1000), "4")  # a, and the refusal lasted under a second
        # A quiet cluster catches up an hour per entry.
        r = Sessions(Log())
        treg(r, t0)
        treg(r, t0 + 5 * hour)
        self.assertEqual(r.snapshot()["now"], t0 + hour)
        for _ in range(4):
            treg(r, t0 + 5 * hour, max_sessions=100)
        self.assertEqual(r.snapshot()["now"], t0 + 5 * hour)

    def test_a_snapshot_from_before_the_clock_restores_at_time_zero(self) -> None:
        s = Sessions(Log())
        s.restore({"app": [], "issued": 2, "sessions": [["1", 0, None], ["2", 3, {"ok": 1}]]})
        self.assertEqual(s.apply(tcmd("2", 3, "x", 50)).result, 1)  # a repeat, as recorded
        self.assertEqual(treg(s, 999), "SessionLimit")  # 1 last used at 0, 999 ms ago
        self.assertEqual(treg(s, 1000), "3")
        self.assertEqual(s.snapshot()["now"], 1000)

    def test_bad_times_are_refused(self) -> None:
        for bad in ({"register": {"max": 2, "idle": -1}}, {"register": {"max": 2, "idle": 1.5}},
                    {"register": {"max": 2, "idle": True}}, {"register": {"max": 2, "idle": 1 << 54}},
                    {"register": {"max": 2, "x": 1}}, {"register": {"max": 2}, "at": -1},
                    {"register": {"max": 2}, "at": "1"}, {"register": {"max": 2}, "at": False},
                    {**cmd("1", 1, "x"), "at": 1.0}, {"command": 1, "at": 5}):
            self.assertFalse(is_envelope(bad), bad)
        for good in ({"register": {"max": 2}}, {"register": {"max": 2, "idle": 0}, "at": 0},
                     {"register": {"max": 2, "idle": 1 << 53}, "at": 1 << 53}, {**cmd("1", 1, "x"), "at": 7}):
            self.assertTrue(is_envelope(good), good)


def oreg(s: Sessions, owner: Any, at: int, each: int = 2, most: int = 100) -> Any:
    r = s.apply({"register": {"max": most, "idle": 1000, "owner": owner, "each": each}, "at": at})
    return r.result if r.error is None else r.error[0]


def ocmd(client: str, seq: int, c: Any, at: int, owner: Any) -> dict[str, Any]:
    return {"session": {"client": client, "seq": seq, "owner": owner}, "command": c, "at": at}


class OwnerTest(unittest.TestCase):
    def owned(self, s: Sessions) -> dict[str, list[str]]:
        """What is kept by owner, once it is seen to be what the table says."""
        want: dict[str, list[str]] = {}
        for cid, row in s._table.items():
            if row[3] is not None:
                want.setdefault(row[3], []).append(cid)
        self.assertEqual({o: list(c) for o, c in s._owned.items()}, want)
        return want

    def test_envelopes_with_an_owner(self) -> None:
        good: list[Any] = ["a", "a" * 64, "billing.eu-1"]
        bad: list[Any] = ["", "a" * 65, None, 1, True, ["a"], "\ud800"]
        for o in good + bad:
            with self.subTest(owner=o):
                self.assertEqual(is_envelope({"register": {"max": 1, "idle": 0, "owner": o, "each": 1}, "at": 0}), o in good)
                self.assertEqual(is_envelope({"session": {"client": "1", "seq": 1, "owner": o}, "command": 0, "at": 0}), o in good)
        for r in ({"owner": "a"}, {"each": 1}, {"owner": "a", "each": 0}, {"owner": "a", "each": 1.0}, {"owner": "a", "each": True}, {"owner": "a", "each": None}):
            self.assertFalse(is_envelope({"register": {"max": 1, **r}}), r)
        for x in ({"client": "1", "owner": "a"}, {"seq": 1, "owner": "a"}, {"client": "1", "seq": 1, "owner": "a", "x": 1}, {"client": "1", "seq": 1, "x": 1}):
            self.assertFalse(is_envelope({"session": x, "command": 0}), x)

    def test_a_session_is_its_owners_alone(self) -> None:
        log = Log()
        s = Sessions(log)
        a, b, nobodys = oreg(s, "a", 0), oreg(s, "b", 0), treg(s, 0, 100)
        self.assertEqual(s.apply(ocmd(a, 1, "x", 10, "a")).result, 1)
        before = json.dumps(s.snapshot()["sessions"])
        for e in (ocmd(a, 1, "x", 500, "b"), ocmd(a, 2, "y", 500, "b"), ocmd(a, 1, "x", 500, "A"), tcmd(a, 1, "x", 500), tcmd(a, 2, "y", 500),
                  ocmd(nobodys, 1, "y", 500, "a")):
            with self.subTest(e):
                self.assertEqual(s.apply(e).error, ("WrongSession", f"session {e['session']['client']} is another client's"))
        # Nothing applied, no outcome, use or place in the order changed.
        self.assertEqual((log.applied, json.dumps(s.snapshot()["sessions"])), (["x"], before))
        self.assertEqual(s.apply(ocmd("99", 1, "y", 500, "a")).error, ("SessionExpired", s.apply(tcmd("99", 1, "y", 500)).error[1]))  # type: ignore[index]
        self.assertEqual(s.apply(ocmd(a, 1, "x", 500, "a")).result, 1)  # its owner's repeat
        self.assertEqual((s.apply(ocmd(a, 2, "y", 500, "a")).result, s.apply(ocmd(b, 1, "z", 500, "b")).result, s.apply(tcmd(nobodys, 1, "w", 500)).result), (2, 3, 4))

    def test_one_more_than_its_share_takes_the_place_of_the_owners_own(self) -> None:
        s = Sessions(Log())
        old = oreg(s, "b", 0)
        a1, a2 = oreg(s, "a", 10), oreg(s, "a", 20)
        self.assertEqual(s.apply(ocmd(a1, 1, "x", 30, "a")).result, 1)  # so a2 is the one used least recently
        self.assertEqual((oreg(s, "a", 1019), s.refused, len(s)), ("SessionLimit", 1, 3))  # a2 idle 999 ms, room for 97 more
        self.assertEqual(s.apply({"register": {"max": 100, "idle": 1000, "owner": "a", "each": 2}, "at": 1019}).error,
                         ("SessionLimit", "a has 2 sessions, all used in the last 1000 ms"))
        self.assertEqual(oreg(s, "b", 1019), "4")  # another has room
        a3 = oreg(s, "a", 1020)
        self.assertEqual((self.owned(s), s.evicted), ({"b": [old, "4"], "a": [a1, a3]}, 1))
        # A smaller share takes effect at the next registration; none is a share of the ownerless.
        self.assertEqual(oreg(s, "a", 5000, each=1), "6")
        self.assertEqual(self.owned(s), {"b": [old, "4"], "a": ["6"]})
        for _ in range(5):
            treg(s, 5000, 100)
        self.assertEqual(len(s), 8)

    def test_a_full_table_evicts_whoevers_is_oldest_and_forgets_owners_without_any(self) -> None:
        s = Sessions(Log())
        a, b = oreg(s, "a", 0, most=2), oreg(s, "b", 1, most=2)
        self.assertEqual(oreg(s, "c", 999, most=2), "SessionLimit")
        c = oreg(s, "c", 1000, most=2)
        self.assertEqual(self.owned(s), {"b": [b], "c": [c]})
        self.assertEqual(s.apply(ocmd(a, 1, "x", 1000, "a")).error[0], "SessionExpired")  # type: ignore[index]

    def test_snapshots_keep_owners_and_are_as_before_without(self) -> None:
        s = Sessions(Log())
        plain, a = treg(s, 5, 100), oreg(s, "a", 6)
        s.apply(ocmd(a, 1, "x", 7, "a"))
        snap = json.loads(json.dumps(s.snapshot()))
        self.assertEqual(snap["sessions"], [[plain, 0, None, 5], [a, 1, s._table[a][1], 7, "a"]])
        r = Sessions(Log())
        oreg(r, "gone", 0)
        r.restore(snap)
        self.assertEqual(self.owned(r), {"a": [a]})
        self.assertEqual(r.apply(ocmd(a, 2, "y", 8, "b")).error[0], "WrongSession")  # type: ignore[index]
        self.assertEqual((r.apply(ocmd(a, 1, "x", 8, "a")).result, r.apply(tcmd(plain, 1, "y", 8)).result), (1, 2))
        r.restore({"app": [], "issued": 3, "sessions": [["1", 0, None]]})  # from before sessions had a time
        self.assertEqual((self.owned(r), r.apply(cmd("1", 1, "x")).result), ({}, 1))

    def test_a_copy_restored_at_any_point_decides_the_same(self) -> None:
        rnd = random.Random(5)
        for run in range(40):
            s, r, at = Sessions(Log()), Sessions(Log()), 0
            for _ in range(150):
                at += rnd.randrange(300)
                who = rnd.choice("abc")
                cid = str(rnd.randrange(1, s._issued + 2))
                e = rnd.choice([
                    {"register": {"max": 6, "idle": 1000, "owner": who, "each": rnd.randrange(1, 4)}, "at": at}, {"register": {"max": 6, "idle": 1000}, "at": at},
                    ocmd(cid, rnd.randrange(1, 4), "x", at, who), tcmd(cid, 1, "x", at)])
                x, y = s.apply(e), r.apply(e)
                self.assertEqual((x.result, x.error), (y.result, y.error))
                if rnd.random() < 0.1:
                    r = Sessions(Log())
                    r.restore(json.loads(json.dumps(s.snapshot())))
                self.owned(s)
                self.owned(r)
            self.assertEqual(s.snapshot(), r.snapshot())
            self.assertGreater(s.evicted, 0)


if __name__ == "__main__":
    unittest.main()
