"""What a server logs of what happens to it (raft_kv.events), and whether that is enough to say what did (tests.soak)."""

import asyncio
import contextlib
import dataclasses
import io
import json
import logging
import ssl
import time
import types
import unittest
from typing import Any, Optional, cast
from unittest import mock

from raft_kv.errors import Forbidden, NotLeader, SessionLimit
from raft_kv.events import BURST, EVERY, HUNG, LASTED, LONG, MISSING, NO_LEADER, NO_LEADER_MAX, TICK, Events, JsonLines, fields
from raft_kv.node import NodeStats, NodeView
from raft_kv.storage import Room
from raft_kv.tls import Certificates
from raft_kv.transport import Transport, encode

from . import soak
from .test_metrics import _Servers
from .test_transport import until

Record = dict[str, Any]


class Kept(logging.Handler):
    """Every record of raft_kv from INFO up, as its fields, level and text."""

    def __init__(self) -> None:
        super().__init__(logging.INFO)
        self.all: list[Record] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.all.append({**getattr(record, "raft", {}), "level": record.levelname, "text": record.getMessage(), "logger": record.name})

    def of(self, *events: str, server: Optional[int] = None) -> list[Record]:
        return [r for r in self.all if r.get("event") in events and server in (None, r["server"])]

    def names(self) -> list[str]:
        return [r["event"] for r in self.all]


def keep(test: unittest.TestCase) -> Kept:
    log, kept = logging.getLogger("raft_kv"), Kept()
    for x in (log, logging.getLogger("raft_kv.server")):  # which other tests silence
        test.addCleanup(x.setLevel, x.level)
        x.setLevel(logging.INFO)
    log.addHandler(kept)
    test.addCleanup(log.removeHandler, kept)
    return kept


VIEW = NodeView(id=1, role="follower", term=3, voted_for=None, leader_id=2, last_log_index=50, snapshot_index=10, voters=(1, 2, 3), config_index=0,
                commit_index=50, last_applied=50, pre_voting=False, transfer_target=None, catch_up=None)


class Stand:
    """As much of a server as Events looks at, with a clock that moves when told to."""

    def __init__(self, test: unittest.TestCase, **view: Any) -> None:
        self.log = keep(test)
        self.id, self.addresses, self.t = 1, [1, 2, 3], 100.0
        self.v = dataclasses.replace(VIEW, **view)
        self.stats = NodeStats()
        self.in_term = True
        self.heard_at = {2: 99.5, 3: 99.0}
        self.election_timeouts = 0
        self.lost: Optional[float] = None
        self.sync: Optional[float] = None  # since when one runs
        self.did = 0.0  # when the disk last did something
        self.copy_limit: Optional[float] = 5.0
        self.failure: Optional[BaseException] = None
        self.config = types.SimpleNamespace(election_timeout_min_ms=150)
        self.storage = types.SimpleNamespace(checkpoint_bytes=777, dir_id="d", cluster="c", path="p", room=Room(9, 9, 1, 1, 1))
        self.conns = {i: types.SimpleNamespace(connected=True, opened=0.0) for i in (2, 3)}
        self.transport = types.SimpleNamespace(peer=self.conns.__getitem__, tls=None)
        self.clients = types.SimpleNamespace(certificates=Certificates())
        self.wall = 1e9
        self.e = Events(cast(Any, self))
        self.e.started()
        self.v = dataclasses.replace(self.v, voted_for=3)
        self.e.seen(self.v)
        self.log.all.clear()

    def now(self) -> float:
        return self.t

    def wall_clock(self) -> float:
        return self.wall

    def view(self) -> NodeView:
        return self.v

    def _node(self) -> Any:
        return types.SimpleNamespace(stats=self.stats, committed_in_term=lambda: self.in_term)

    def leaderless(self, now: float) -> float:
        return 0.0 if self.lost is None else now - self.lost

    def sync_running(self, now: float) -> float:
        return 0.0 if self.sync is None else now - self.sync

    def disk_silent(self, now: float) -> float:
        return 0.0 if self.sync is None else now - max(self.sync, self.did)

    def seen(self, **view: Any) -> list[Record]:
        """The events of a batch that left the node so."""
        self.log.all.clear()
        self.v = dataclasses.replace(self.v, **view)
        self.e.seen(self.v)
        return self.log.all

    def tick(self, seconds: float = TICK, late: float = 0.0) -> list[Record]:
        self.log.all.clear()
        self.t += seconds
        self.e.tick(self.t, late)
        return self.log.all

    def run(self, seconds: float) -> list[Record]:
        out: list[Record] = []
        for _ in range(round(seconds / TICK)):
            out += self.tick()
        return out


class RulesTest(unittest.TestCase):
    def one(self, got: list[Record], event: str, level: str, **want: Any) -> Record:
        """The only event there is, with these fields."""
        self.assertEqual([r["event"] for r in got], [event])
        self.assertEqual((got[0]["level"], got[0]["server"], got[0]["logger"]), (level, 1, "raft_kv.events"))
        self.assertEqual({k: got[0].get(k) for k in want}, want)
        self.assertTrue(got[0]["text"].startswith("server 1: "))
        return got[0]

    def test_what_changes_nothing_is_not_logged(self) -> None:
        s = Stand(self)
        self.assertEqual(s.seen(), [])
        self.assertEqual(s.seen(last_log_index=60, commit_index=60, last_applied=60, voted_for=2), [])
        self.assertEqual(s.run(30), [])

    def test_a_leader_lost_and_another_found(self) -> None:
        s = Stand(self)
        self.assertEqual(s.seen(term=4), [])  # it leads on
        s.election_timeouts += 1
        self.one(s.seen(leader_id=None), "leader_lost", "WARNING", peer=2, term=4, why="silent", silent={2: 0.5, 3: 1.0})
        self.assertEqual(s.seen(role="candidate", term=5), [])  # one that seeks election is said to by no_leader, if it lasts
        s.election_timeouts += 2
        self.one(s.seen(role="follower", leader_id=3, term=6), "leader_known", "INFO", peer=3, term=6, timeouts=3)
        self.assertEqual(s.seen(term=7), [])
        self.one(s.seen(term=8, leader_id=None), "leader_lost", "INFO", peer=3, why="newer term")
        s.election_timeouts += 1
        self.one(s.seen(leader_id=2), "leader_known", "INFO", timeouts=1)  # since the last leader, not since the start

    def test_a_leader_that_changes_within_a_batch(self) -> None:
        s = Stand(self)
        self.one(s.seen(term=4, leader_id=3), "leader_known", "INFO", peer=3, term=4)

    def test_elected_and_why_it_leads_no_more(self) -> None:
        for change, why, level in (({"term": 4, "leader_id": None}, "newer term", "INFO"), ({"leader_id": None}, "no majority", "WARNING"),
                                   ({"leader_id": None, "voters": (2, 3)}, "removed", "INFO"), ({"term": 4, "leader_id": None, "transfer_target": None}, "handed over", "INFO")):
            with self.subTest(why=why):
                s = Stand(self, leader_id=None)
                s.election_timeouts = 2
                self.one(s.seen(role="leader", leader_id=1), "elected", "INFO", term=3, last=50, timeouts=2)
                if why == "handed over":
                    s.seen(transfer_target=2)
                got = [r for r in s.seen(role="follower", **change) if r["event"] != "voters_changed" and r["event"] != "voters_committed"]
                self.one(got, "stepped_down", level, term=3, why=why, silent={2: 0.5, 3: 1.0})

    def test_one_that_leads_two_terms_running_says_both(self) -> None:
        s = Stand(self, leader_id=None)
        s.seen(role="leader", leader_id=1)
        self.assertEqual([(r["event"], r["term"]) for r in s.seen(term=5)], [("stepped_down", 3), ("elected", 5)])

    def test_voters_changed_committed_and_taken_back(self) -> None:
        s = Stand(self)
        self.one(s.seen(voters=(1, 2, 3, 4), config_index=51, last_log_index=51), "voters_changed", "INFO", voters=[1, 2, 3, 4], added=[4], removed=[], index=51)
        self.assertEqual(s.seen(last_log_index=52), [])
        self.one(s.seen(commit_index=51), "voters_committed", "INFO", voters=[1, 2, 3, 4], index=51)
        self.assertEqual(s.seen(commit_index=52), [])
        self.one(s.seen(voters=(2, 3, 4), config_index=53, last_log_index=53), "voters_changed", "INFO", added=[], removed=[1], index=53)
        got = s.seen(voters=(1, 2, 3, 4), config_index=51, last_log_index=52)  # a new leader's log took its place
        self.assertEqual([(r["event"], r["index"]) for r in got], [("voters_changed", 51), ("voters_committed", 51)])

    def test_a_server_caught_up_and_how_it_ended(self) -> None:
        for name, end, level in (("catch_up_promotions", "promoted", "INFO"), ("catch_up_aborts", "given up", "WARNING"), ("catch_up_drops", "left office", "WARNING")):
            with self.subTest(end=end):
                s = Stand(self)
                s.v = dataclasses.replace(s.v, last_log_index=60)  # entries of this batch, not seen yet
                s.e.catches(4)
                self.one(s.log.all, "catch_up_started", "INFO", peer=4, last=60)
                self.assertEqual(s.seen(catch_up=(4, 1)), [])
                self.assertEqual(s.seen(catch_up=(4, 2)), [])
                setattr(s.stats, name, 1)
                self.one(s.seen(catch_up=None), "catch_up_ended", level, peer=4, end=end)
                self.assertEqual(s.seen(last_log_index=52), [])

    def test_a_catch_up_that_begins_and_ends_in_one_batch(self) -> None:
        s = Stand(self)
        s.e.catches(4)
        s.stats.catch_up_promotions = 1
        s.e.catches(5)  # before anything is seen of the one before
        s.stats.catch_up_aborts = 1
        s.e.seen(dataclasses.replace(s.v, last_log_index=51))
        self.assertEqual([(r["event"], r["peer"], r.get("end")) for r in s.log.all],
                         [("catch_up_started", 4, None), ("catch_up_ended", 4, "promoted"), ("catch_up_started", 5, None), ("catch_up_ended", 5, "given up")])

    def test_a_handover_that_fails(self) -> None:
        s = Stand(self, leader_id=None)
        s.seen(role="leader", leader_id=1)
        self.one(s.seen(transfer_target=3), "transfer_started", "INFO", peer=3)
        self.one(s.seen(transfer_target=None), "transfer_failed", "WARNING", peer=3)

    def test_a_snapshot_taken_and_one_received(self) -> None:
        s = Stand(self)
        self.one(s.seen(snapshot_index=30), "snapshot_taken", "INFO", index=30, entries=20, bytes=777)
        s.e.restored = 90
        self.one(s.seen(snapshot_index=90, last_log_index=90), "snapshot_received", "INFO", index=90, bytes=777, peer=2)
        self.one(s.seen(snapshot_index=95), "snapshot_taken", "INFO", index=95, entries=5)

    def test_a_snapshot_sent_is_said_when_it_begins_and_when_it_is_there(self) -> None:
        s = Stand(self)
        s.e.snapshot_to(2, 40)
        self.one(s.log.all, "snapshot_sending", "INFO", peer=2, index=40)
        s.t += 2
        s.e.snapshot_to(2, 40)
        s.e.snapshot_to(2, 60)  # a newer one in its place
        self.assertEqual(len(s.log.all), 1)
        s.log.all.clear()
        s.e.entries_to(2)
        self.one(s.log.all, "snapshot_sent", "INFO", peer=2, index=60, seconds=2.0)
        self.assertEqual(s.e.sending, {})
        s.e.snapshot_to(3, 60)
        s.v = dataclasses.replace(s.v, role="leader", leader_id=1)
        s.e.seen(s.v)
        s.seen(role="follower", term=9)
        self.assertEqual(s.e.sending, {})  # another leader's now

    def test_no_leader_is_said_after_two_seconds_then_ever_more_seldom(self) -> None:
        s = Stand(self)
        s.lost, s.election_timeouts, s.sync = s.t, 4, s.t
        s.copy_limit = 1e9
        got = s.run(200)
        self.assertEqual([round(r["seconds"]) for r in got], [2, 4, 8, 16, 32, 64, 124, 184])
        self.assertEqual({r["event"] for r in got}, {"no_leader"})
        self.assertEqual({k: got[0][k] for k in ("level", "term", "timeouts", "silent", "voter")}, {"level": "WARNING", "term": 3, "timeouts": 4, "silent": {2: 2.6, 3: 3.1}, "voter": True})
        self.assertAlmostEqual(got[0]["sync_running"], 2.0, delta=0.15)
        self.assertEqual((NO_LEADER, NO_LEADER_MAX), (2.0, 60.0))
        s.lost = None
        s.tick()
        s.lost, s.v = s.t, dataclasses.replace(s.v, voters=(2, 3))
        got = s.run(3)
        self.assertEqual([(r["event"], r["level"], r["voter"]) for r in got], [("no_leader", "INFO", False)])  # no fault in one that was removed

    def test_no_leader_after_a_long_hold_is_said_once(self) -> None:
        s = Stand(self)
        s.lost = s.t
        self.assertEqual([r["event"] for r in s.tick(70, 0)], ["no_leader"])
        self.assertEqual(s.run(50), [])

    def test_a_slow_disk_and_one_that_hangs(self) -> None:
        s = Stand(self)
        s.tick()
        s.e.synced(s.t - 0.14)
        self.assertEqual(s.log.all, [])
        s.e.synced(s.t - 0.16)
        self.one(s.log.all, "disk_slow", "WARNING", seconds=0.16)
        for limit, after in ((5.0, 5.0), (2.0, 2.0), (None, HUNG)):
            with self.subTest(limit=limit):
                s.copy_limit, s.sync = limit, s.t
                got = s.run(after + 1)
                r = self.one(got, "disk_hung", "ERROR")
                self.assertAlmostEqual(r["seconds"], after + TICK, 1)
                s.log.all.clear()
                s.e.synced(s.sync)
                self.one(s.log.all, "disk_answers", "WARNING", seconds=round(after + 1, 3))
                s.sync = None
        # One that does something now and then does not hang, however long the sync takes.
        s.copy_limit, s.sync = 5.0, s.t
        for _ in range(4):
            s.did = s.t
            self.assertEqual(s.run(4), [])
        self.one(s.run(2), "disk_hung", "ERROR")

    def test_what_seemed_slow_while_this_server_was_held_is_not_said_of_another(self) -> None:
        for first in (True, False):  # whether the tick is the first to run after it, or the disk's answer and the transport's watch
            with self.subTest(tick_first=first):
                s = Stand(self)
                s.tick()
                began = s.sync = s.t
                if first:
                    self.one(s.tick(20, 19.9), "loop_held", "WARNING", seconds=19.9)
                    s.log.all.clear()
                else:
                    s.t += 20
                s.e.synced(began)
                s.e.peer_silent(2, 1.0)
                self.assertEqual(s.log.all, [])
                if not first:
                    s.tick(0, 19.9)
                got = s.run(4.9)  # and the hung disk's time runs from there
                self.assertEqual(got, [])
                self.one(s.run(0.3), "disk_hung", "ERROR")
                s.log.all.clear()
                s.e.peer_silent(2, 1.0)
                self.one(s.log.all, "peer_silent", "WARNING", peer=2, seconds=1.0)

    def test_the_loop_is_held_from_an_election_timeout_up(self) -> None:
        s = Stand(self)
        self.assertEqual(s.tick(late=0.149), [])
        self.one(s.tick(late=0.15), "loop_held", "WARNING", seconds=0.15)

    def test_a_peer_gone_silent_and_back(self) -> None:
        s = Stand(self)
        s.heard_at[2] = s.t + 0.01
        s.run(0.3)
        s.log.all.clear()
        s.e.peer_gone(2, "it restarted")
        self.one(s.log.all, "peer_gone", "WARNING", peer=2, why="it restarted")
        s.e.peer_gone(2, "refused")  # each dial after
        s.e.peer_silent(2, 1.0)
        self.assertEqual(len(s.log.all), 1)
        s.conns[2].connected, s.conns[2].opened = False, 0.0
        s.heard_at[2] = s.t + 5
        self.assertEqual(s.run(10), [])  # it sends, and takes no connection: that is not back
        s.heard_at[2] = 0
        s.conns[2].connected, s.conns[2].opened = True, s.t
        self.assertEqual(s.run(LASTED - 0.1), [])
        self.one(s.run(0.3), "peer_back", "INFO", peer=2, heard=False)
        s.log.all.clear()
        s.e.peer_silent(2, 1.5)
        self.one(s.log.all, "peer_silent", "WARNING", peer=2, seconds=1.5)
        self.assertEqual(s.run(5), [])  # connected all along: that is not hearing it
        s.e.peer_silent(2, 1.5)
        self.assertEqual(s.log.all, [])
        s.heard_at[2] = s.t + 0.01
        self.one(s.run(0.2), "peer_back", "INFO", peer=2, heard=True, seconds=5.1)
        s.e.peer_silent(2, 1.5)
        s.log.all.clear()
        s.e.peer_gone(2, "refused")
        self.one(s.log.all, "peer_gone", "WARNING", why="refused")
        s.e.peer_gone(9, "no such peer")
        s.e.peer_silent(9, 1.0)
        self.assertEqual(len(s.log.all), 1)

    def test_a_peer_silent_from_the_first(self) -> None:
        s = Stand(self)
        s.heard_at.clear()
        s.conns[2].opened = s.t
        s.tick()
        s.t += 1
        s.e._ticked = s.t
        s.e.peer_silent(2, 1.0)
        self.one(s.log.all, "peer_silent", "WARNING", peer=2)

    def test_a_leader_lost_as_this_server_was_held(self) -> None:
        for role, want in (("follower", "leader_lost"), ("leader", "stepped_down")):
            for ticked in (True, False):
                with self.subTest(role=role, ticked=ticked):
                    s = Stand(self, role=role, leader_id=2 if role == "follower" else 1)
                    s.tick()
                    s.t += 3
                    if ticked:
                        s.e.tick(s.t, 2.9)
                    self.one(s.seen(role="follower", leader_id=None), want, "INFO", why="held")
                    s.seen(role=role, leader_id=2 if role == "follower" else 1)
                    s.run(1)
                    self.one(s.seen(role="follower", leader_id=None), want, "WARNING", why="silent" if role == "follower" else "no majority")

    def test_a_leader_lost_without_pre_vote_was_silent_though_a_term_begins(self) -> None:
        s = Stand(self)
        self.one(s.seen(role="candidate", term=4, voted_for=1, leader_id=None), "leader_lost", "WARNING", why="silent")
        s = Stand(self)
        s.heard_at[2] = s.t  # told to take over
        s.tick(0)
        self.one(s.seen(role="candidate", term=4, voted_for=1, leader_id=None), "leader_lost", "INFO", why="newer term")

    def test_a_removal_not_yet_committed_is_not_why(self) -> None:
        s = Stand(self, role="leader", leader_id=1, voters=(2, 3), config_index=51, last_log_index=51)
        self.one(s.seen(role="follower", leader_id=None), "stepped_down", "WARNING", why="no majority")

    def test_a_snapshot_for_one_that_was_removed_is_forgotten(self) -> None:
        s = Stand(self, role="leader", leader_id=1, catch_up=(4, 1))
        s.e.snapshot_to(3, 40)
        s.e.snapshot_to(4, 40)
        s.seen(last_log_index=51)
        self.assertEqual(set(s.e.sending), {3, 4})
        s.seen(voters=(1, 2), config_index=52)
        self.assertEqual(set(s.e.sending), {4})
        s.seen(catch_up=None)
        self.assertEqual(s.e.sending, {})

    def test_what_comes_from_others_is_cut_and_kept_on_its_line(self) -> None:
        s = Stand(self)
        s.e.connection_refused(None, "a\n2026 server 1: leads\x1b[2J" + "\u2028y" * 1_000_000, ("10.0.0.9", 1))
        r = self.one(s.log.all, "connection_refused", "WARNING", address="10.0.0.9")
        for text in (r["text"], r["why"]):
            self.assertTrue(text.isprintable())
            self.assertIn("a\\n2026 server 1: leads\\x1b[2J", text)
            self.assertLess(len(text), 4 * LONG)

    def test_a_fault_in_the_watching_is_said_once_and_stops_nothing(self) -> None:
        s = Stand(self)
        with mock.patch.object(s, "leaderless", side_effect=ZeroDivisionError):
            got = s.run(1)
        self.assertEqual([(r["level"], "tick" in r["text"]) for r in got], [("ERROR", True)])
        s = Stand(self)
        with mock.patch.object(s, "leaderless", side_effect=ZeroDivisionError), mock.patch.object(s.log, "emit", side_effect=RuntimeError):
            s.run(1)

    def test_a_peer_that_was_never_there(self) -> None:
        s = Stand(self)
        s.heard_at.clear()
        s.conns[3].connected = False
        s.e.peer_gone(3, "refused")
        self.assertEqual(s.log.all, [])  # servers start one after another
        self.assertEqual(s.run(MISSING - 0.5), [])
        self.one(s.run(1), "peer_gone", "WARNING", peer=3, why="refused")

    def test_what_repeats_is_limited_and_its_last_is_said(self) -> None:
        s = Stand(self)
        for n in range(BURST + 7):
            s.e.say(logging.INFO, "x", f"n {n}", "one thing", n=n)
        s.e.say(logging.INFO, "x", "another", "another thing", n=-1)
        self.assertEqual([r["n"] for r in s.log.all], [*range(BURST), -1])
        self.assertEqual(s.run(EVERY - 0.2), [])
        got = s.run(0.4)
        self.assertEqual([(r["n"], r["unlogged"]) for r in got], [(BURST + 6, 6)])
        self.assertAlmostEqual(got[0]["ago"], EVERY, 0)
        self.assertEqual(s.run(3 * EVERY), [])
        s.log.all.clear()
        for n in range(BURST):
            s.e.say(logging.INFO, "x", "", "one thing", n=n)
        self.assertEqual([r["n"] for r in s.log.all], [0, 1, 2])  # as many as had been let in since, no more

    def test_a_long_quiet_gives_no_more_than_a_burst(self) -> None:
        s = Stand(self)
        s.e.say(logging.INFO, "x", "")
        s.t += 1e6
        for _ in range(2 * BURST):
            s.e.say(logging.INFO, "x", "")
        self.assertEqual(len(s.log.all), 1 + BURST)

    def test_stopping_says_what_still_waited_and_why(self) -> None:
        s = Stand(self)
        for n in range(BURST + 1):
            s.e.say(logging.INFO, "x", "", n=n)
        s.failure = OSError("x")
        s.log.all.clear()
        s.e.stopped()
        s.e.stopped()
        self.assertEqual([(r["event"], r.get("n"), r.get("why")) for r in s.log.all], [("x", BURST, None), ("stopped", None, "OSError")])
        self.assertEqual(s.seen(term=99), [])

    def test_why_a_change_was_refused(self) -> None:
        for view, in_term, what, why in (
                ({}, True, "add_server", "it does not lead"),
                ({"role": "leader", "transfer_target": 2}, True, "add_server", "it is handing over to server 2"),
                ({"role": "leader", "catch_up": (4, 1)}, True, "add_server", "it is catching up server 4"),
                ({"role": "leader", "config_index": 51}, True, "change_config", "the last change, or its first entry as leader, is not committed yet"),
                ({"role": "leader"}, False, "add_server", "the last change, or its first entry as leader, is not committed yet"),
                ({"role": "leader"}, False, "transfer_leadership", "server 4 is not another voter"),
                ({"role": "leader", "catch_up": (4, 1)}, True, "change_config", "with voters [1, 2, 3] it is no change of one server")):
            with self.subTest(view=view, what=what):
                s = Stand(self, **view)
                s.in_term = in_term
                s.e.change_refused(what, 4)
                self.one(s.log.all, "change_refused", "WARNING", what=what, asked=4, why=why)

    def test_a_client_refused_is_logged_only_when_the_operator_can_do_something(self) -> None:
        s = Stand(self)
        s.e.client_refused(NotLeader(2, None), "command", "bob")
        self.assertEqual(s.log.all, [])
        s.e.client_refused(Forbidden("no\nserver 1: elected"), "command", "bob")
        r = self.one(s.log.all, "client_refused", "WARNING", kind="Forbidden", client="bob")
        self.assertNotIn("\n", r["text"])
        s.log.all.clear()
        s.e.client_refused(SessionLimit("full"), {"x": "\n"}, None)
        r = self.one(s.log.all, "client_refused", "WARNING", kind="SessionLimit", client=None)
        self.assertIn("a client a request", r["text"])

    def test_a_handler_that_raises_stops_nothing(self) -> None:
        s = Stand(self)
        with mock.patch.object(s.log, "emit", side_effect=RuntimeError("the program's")):
            s.e.say(logging.INFO, "x", "")
            s.seen(leader_id=None)
        self.one(s.seen(leader_id=3, term=8), "leader_known", "INFO")


class JsonLinesTest(unittest.TestCase):
    def line(self, log: str, level: int, text: str, *args: Any, **kw: Any) -> tuple[str, Record]:
        out = io.StringIO()
        h = logging.StreamHandler(out)
        h.setFormatter(JsonLines())
        logger = logging.getLogger(log)
        logger.addHandler(h)
        with mock.patch.object(logger, "propagate", False):
            logger.log(level, text, *args, **kw)
        logger.removeHandler(h)
        return out.getvalue(), json.loads(out.getvalue())

    def test_an_event_is_one_object_a_line(self) -> None:
        text, r = self.line("raft_kv.events", logging.WARNING, "server %s: %s", 1, "a\nb\u2028\x1b[2J\ud800", extra=fields("x", 1, peer=2, silent={3: None}, odd={4}))
        self.assertEqual(text.count("\n"), 1)
        self.assertTrue(text.isascii())
        self.assertRegex(r.pop("time"), r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
        self.assertEqual(r, {"level": "WARNING", "logger": "raft_kv.events", "event": "x", "server": 1, "peer": 2, "silent": {"3": None}, "odd": "{4}",
                             "message": "server 1: a\nb\u2028\x1b[2J\ud800"})

    def test_any_other_record_too_and_its_traceback(self) -> None:
        try:
            raise ValueError("bad")
        except ValueError:
            _, r = self.line("another", logging.ERROR, "failed", exc_info=True)
        self.assertEqual((r["message"], r["logger"], "event" in r), ("failed", "another", False))
        self.assertIn("ValueError: bad", r["error"])
        self.assertNotIn("error", self.line("another", logging.ERROR, "x")[1])

    def test_the_time_is_the_records_own(self) -> None:
        record = logging.LogRecord("x", logging.INFO, "", 0, "m", (), None)
        record.created = 1_700_000_000.0625
        self.assertEqual(json.loads(JsonLines().format(record))["time"], "2023-11-14T22:13:20.062Z")


#: For a test in which one server leads throughout: with the elections of 150 ms that the others have, a busy machine makes another lead.
CALM = {"election_timeout_min_ms": 1000, "election_timeout_max_ms": 2000}


class ServersTest(_Servers):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.log = keep(self)

    async def said(self, event: str, server: Optional[int] = None, timeout: float = 5.0, **want: Any) -> Record:
        """The first such event, once there is one."""
        def those() -> list[Record]:
            return [r for r in self.log.of(event, server=server) if all(r.get(k) == v for k, v in want.items())]

        await until(those, timeout)
        return those()[0]

    async def test_a_cluster_starts_elects_and_loses_a_leader(self) -> None:
        lead, (one, two) = await self.three()
        for s in (lead, one, two):
            r = await self.said("started", s.id)
            self.assertEqual((r["voters"], r["term"], r["last"], r["dir"]), ([1, 2, 3], 0, 0, s.storage.dir_id))
        self.assertEqual((await self.said("elected", lead.id))["term"], lead.view().term)
        for s in (one, two):
            self.assertEqual((await self.said("leader_known", s.id, peer=lead.id))["term"], lead.view().term)
        term = lead.view().term
        await until(lambda: all(p.connected for s in (one, two) for p in [s.transport.peer(lead.id)]))
        await asyncio.sleep(0.15)  # a tick, which finds the peers there
        await lead.stop()
        self.assertIsNone((await self.said("stopped", lead.id))["why"])
        for s in (one, two):
            r = await self.said("leader_lost", s.id, peer=lead.id)
            self.assertEqual(r["term"], term)
            self.assertRegex((await self.said("peer_gone", s.id, peer=lead.id))["why"], "it closed the connection|reset|lost")
        await until(lambda: any(r["term"] > term for r in self.log.of("elected")))
        self.assertFalse([r for r in self.log.all if r["level"] == "ERROR"])

    async def test_one_left_alone_says_why_it_leads_no_more_and_that_nobody_does(self) -> None:
        lead, others = await self.three()
        for s in others:
            await s.stop()
        r = await self.said("stepped_down", lead.id)
        self.assertEqual((r["why"], sorted(r["silent"])), ("no majority", sorted(s.id for s in others)))
        r = await self.said("no_leader", lead.id)
        self.assertGreaterEqual(r["seconds"], 2)
        self.assertGreater(r["timeouts"], 1)

    async def test_members_and_leaders_changed_and_refused(self) -> None:
        lead, (one, two) = await self.three(config=CALM)
        await lead.propose({"k": "a", "v": 0})
        with self.assertRaises(NotLeader):
            await one.change_config([1, 2])
        self.assertEqual((await self.said("change_refused", one.id))["what"], "change_config")
        self.assertFalse(await lead.add_server(two.id))
        self.assertEqual((await self.said("change_refused", lead.id))["asked"], two.id)
        self.assertEqual(self.log.of("catch_up_started"), [])
        await lead.change_config([lead.id, one.id])
        r = await self.said("voters_changed", lead.id)
        self.assertEqual((r["removed"], r["added"]), ([two.id], []))
        await self.said("voters_committed", lead.id, index=r["index"])
        self.assertTrue(await lead.add_server(two.id))
        await self.said("catch_up_started", lead.id, peer=two.id)
        await self.said("catch_up_ended", lead.id, end="promoted")
        await until(lambda: len(self.log.of("voters_committed", server=lead.id)) == 2)
        self.assertFalse(await lead.transfer_leadership(lead.id))
        await self.said("change_refused", lead.id, what="transfer_leadership")
        self.assertTrue(await lead.transfer_leadership(one.id))
        self.assertEqual((await self.said("stepped_down", lead.id))["why"], "handed over")
        await self.said("transfer_started", lead.id, peer=one.id)

    async def test_one_that_holds_everything_is_caught_up_at_once_and_both_are_said(self) -> None:
        # On a busy machine an answer of its can wait beside the request, and is taken in the same batch.
        lead, (one, two) = await self.three(config=CALM)
        await lead.propose({"k": "a", "v": 0})
        await lead.change_config([lead.id, one.id])
        await self.said("voters_committed", lead.id)
        # The entry that takes it out comes to it too, as it does at times.
        v, log = lead.view(), lead._node().log_entries()
        await until(lambda: two.view().last_log_index >= v.last_log_index - 1)
        two._enqueue(lambda: two._node().on_message(lead.id, {"type": "AppendEntries", "term": v.term, "leaderId": lead.id, "prevLogIndex": v.last_log_index - 1,
                                                             "prevLogTerm": log[-2]["term"], "entries": log[-1:], "leaderCommit": v.commit_index, "round": 0}))
        await until(lambda: two.view().last_log_index == v.last_log_index)
        node = lead._node()

        def add(id: int, real: Any = node.add_server) -> bool:
            begun: bool = real(id)
            lead._enqueue(lambda: node.on_message(id, {"type": "AppendEntriesReply", "term": v.term, "success": True, "matchIndex": v.last_log_index, "round": 0}))
            return begun

        with mock.patch.object(node, "add_server", add):
            self.assertTrue(await lead.add_server(two.id))
        await self.said("catch_up_ended", lead.id)
        self.assertEqual([(r["event"], r["peer"], r.get("end")) for r in self.log.all if r["event"].startswith("catch_up")],
                         [("catch_up_started", two.id, None), ("catch_up_ended", two.id, "promoted")])

    async def test_a_snapshot_goes_to_one_that_was_away(self) -> None:
        calm = {"snapshot_threshold": 5, **CALM}
        lead, (one, two) = await self.three(snapshot_expansion=None, config=calm)
        await one.stop()
        for i in range(30):
            await lead.propose({"k": "a", "v": i})
        r = await self.said("snapshot_taken", lead.id)
        self.assertGreaterEqual(r["entries"], 5)
        self.assertGreater(r["bytes"], 0)
        await self.said("snapshot_sending", lead.id, peer=one.id)
        while lead.transport.peer(one.id).queue:  # the entries, which would reach it first
            lead.transport.peer(one.id).pop()
        self.log.all.clear()
        again = self.server(3, one.id, snapshot_expansion=None, config=calm)
        await again.start()
        sent = await self.said("snapshot_sent", lead.id, peer=one.id)
        got = await self.said("snapshot_received", one.id, peer=lead.id)
        self.assertGreaterEqual(sent["index"], got["index"])
        self.assertEqual(lead._events.sending, {})

    async def test_what_came_wrong_on_a_connection_is_said_and_one_cut_off_is_not(self) -> None:
        s = await self.alone()

        async def send(data: bytes) -> None:
            _, w = await asyncio.open_connection(*self.addrs[1])
            w.write(data)
            await w.drain()
            w.close()

        rejected = s.transport.rejected
        await send(encode({"raft": 1, "from": 1, "x": "a\nb"})[:-3])  # its other end died
        await send(encode({"hello": "a\nserver 1: elected"}))
        r = await self.said("connection_refused")
        self.assertEqual((r["address"], r["peer"]), ("127.0.0.1", None))
        self.assertNotIn("\n", r["text"])
        self.assertEqual(s.transport.rejected, rejected + 1)
        self.log.all.clear()
        await send(b"\xff\xff\xff\xffGET / HTTP/1.1\r\n\r\n")
        r = await self.said("connection_refused")
        self.assertIn("limit", r["why"])
        self.assertIn(r["why"], r["text"])
        self.assertEqual(len(self.log.of("connection_refused")), 1)

    async def test_a_peer_that_sends_what_no_peer_does_is_named(self) -> None:
        s = self.server(2, 1)
        await s.start()
        _, w = await asyncio.open_connection(*self.addrs[1])
        w.write(encode({"raft": 1, "from": 2}) + encode({"type": "Nonsense"}))
        await self.said("connection_refused", 1, peer=2)
        w.close()

    async def test_a_client_that_may_not_is_said(self) -> None:
        await self.alone(authorize=lambda who, op, what: op != "command")
        with self.assertRaises(Forbidden):
            await self.client().call({"k": "a", "v": 1}, timeout=3)
        r = await self.said("client_refused")
        self.assertEqual((r["kind"], r["client"]), ("Forbidden", None))
        self.assertIn("a client a command", r["text"])

    async def test_a_slow_sync_is_said(self) -> None:
        s = await self.alone()
        await until(lambda: not s._sync_running)  # the election's own, which the disk may be slow at
        self.assertEqual([r for r in self.log.of("disk_slow") if r["seconds"] < s.config.election_timeout_min_ms / 1000], [])
        real = s.storage.sync_fd

        def slow(fd: int, mode: str) -> None:
            time.sleep(0.5)
            real(fd, mode)

        with mock.patch.object(type(s.storage), "sync_fd", staticmethod(slow)):
            for i in range(10):
                self.log.all.clear()
                await s.propose({"k": "a", "v": i})
                await until(lambda: self.log.of("disk_slow", "loop_held"))
                if not self.log.of("loop_held"):  # then the time it was held is not the disk's, and there may be none to say: once more
                    break
        self.assertGreaterEqual(self.log.of("disk_slow")[0]["seconds"], 0.4)

    async def test_a_loop_that_was_held_is_said_and_no_peer_is_blamed(self) -> None:
        lead, others = await self.three()
        await asyncio.sleep(0.2)
        self.log.all.clear()
        told = asyncio.ensure_future(lead.propose({"k": "a", "v": 1}))
        while not (lead._sync_running or told.done()):
            await asyncio.sleep(0)  # not until(), which looks every 10 ms: a sync can take less
        self.assertTrue(lead._sync_running)
        time.sleep(1.5)  # all three, and one with a sync under way
        await asyncio.sleep(0.3)
        self.assertEqual({r["server"] for r in self.log.of("loop_held")}, {1, 2, 3})
        # A disk can really be slow here, and is then rightly said to be; but not for as long as they were held.
        self.assertEqual([r for r in self.log.of("peer_silent", "disk_slow") if r["event"] == "peer_silent" or r["seconds"] >= 1], [])
        await asyncio.gather(told, return_exceptions=True)

    async def test_a_fault_is_said_with_its_name(self) -> None:
        s = await self.alone()
        with mock.patch.object(s.storage, "persist", side_effect=OSError("gone")):
            with self.assertRaises(Exception):
                await s.propose({"k": "a", "v": 1})
            r = await self.said("stopped")
        self.assertEqual(r["why"], "OSError")
        self.assertEqual([(r["why"], r["logger"]) for r in self.log.of("failed")], [("OSError", "raft_kv.server")])

    async def test_a_server_at_work_logs_nothing(self) -> None:
        s = await self.alone()  # which no slow machine can depose
        self.log.all.clear()
        for i in range(100):
            await s.propose({"k": "a", "v": i}, timeout=30)
        self.assertEqual({r["event"] for r in self.log.all} - {"snapshot_taken", "disk_slow", "loop_held"}, set())


class WhyTest(_Servers):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.log = keep(self)
        self.s = self.server(2, 1)
        self.gone: list[tuple[int, str]] = []
        self.s.transport.on_gone = lambda i, why: self.gone.append((i, why))

    async def test_no_connection_and_why(self) -> None:
        for e, why in ((TimeoutError(), "it did not answer within 1 s"), (TimeoutError(60, "Operation timed out"), "[Errno 60] Operation timed out"),
                       (OSError(61, "refused"), "[Errno 61] refused"), (OSError(), "OSError"), (ssl.SSLError("bad"), "bad")):
            with self.subTest(why=why):
                self.gone.clear()
                t = Transport(1, self.addrs, lambda *_: None, silence=None)
                t.on_gone = self.s.transport.on_gone
                with mock.patch("asyncio.open_connection", side_effect=e):
                    task = asyncio.ensure_future(t.peer(2).run())
                    await until(lambda: self.gone)
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                self.assertIn(why, self.gone[0][1])

    async def test_a_connection_that_ends_and_why(self) -> None:
        ends: list[asyncio.StreamWriter] = []

        async def listen(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            ends.append(w)
            with contextlib.suppress(OSError):
                await r.read()
            w.close()

        listener = await asyncio.start_server(listen, *self.addrs[2])
        await self.s.start()
        p = self.s.transport.peer(2)

        async def up(n: int) -> None:
            await until(lambda: p.connects == n and p.connected and len(ends) == n)

        await up(1)
        self.assertLess(abs(self.s.now() - p.opened), 1)
        p.redial()  # as one that was silent: said by itself
        await up(2)
        self.assertEqual(self.gone, [])
        ends[1].write_eof()  # not close(): with something of its peer's unread, that is a reset
        await up(3)
        self.assertEqual(self.gone, [(2, "it closed the connection")])
        # A new run of the peer says hello; then another.
        for boot in (5, 6):
            _, w = await asyncio.open_connection(*self.addrs[1])
            w.write(encode({"raft": 1, "from": 2, "boot": boot}))
            await until(lambda: p.boot == boot)
            w.close()
        await up(4)
        self.assertEqual(self.gone[1:], [(2, "it restarted")])
        p.secure = cast(Any, object())
        self.s.transport.rekey(cast(Any, types.SimpleNamespace(refusal=lambda _: "revoked")))
        self.s.transport.tls = None
        await up(5)
        self.assertEqual(self.gone[2:], [(2, "its certificate is no longer taken")])
        listener.close()

    async def test_the_older_warnings_have_fields_too(self) -> None:
        s = self.s
        await s.start()
        s.transport.cluster = "mine"
        s._limited("rate", "too fast")
        s._tls_refused(2, "bad", ("h", 1))
        s._check_cluster(2, "theirs")
        s._other_version(2, 10**4000, ("h", 1))
        s._other_version(None, 10**4000, ("h", 1))
        await s._check_peer(2, "a" * 32)
        await s._check_peer(2, "b" * 32)
        got = [{k: v for k, v in r.items() if k not in ("text", "level", "logger", "server")} for r in self.log.all if r["logger"] == "raft_kv.server"]
        long = got[3]["version"]
        self.assertLess(len(long), 100)
        self.assertEqual(got, [
            {"event": "client_limited", "limit": "rate"}, {"event": "tls_refused", "peer": 2, "why": "bad", "address": "h"},
            {"event": "peer_refused", "peer": 2, "why": "cluster", "theirs": "theirs"}, {"event": "peer_refused", "peer": 2, "why": "version", "version": long},
            {"event": "client_refused", "kind": "version", "version": long, "address": "h"}, {"event": "peer_refused", "peer": 2, "why": "directory", "dir": "b" * 32}])

    async def test_a_tick_is_told_how_late_it_is(self) -> None:
        await self.s.start()
        with mock.patch.object(self.s._events, "tick") as tick:
            now = self.s.now()
            self.s._look_late(now - 7)
        self.assertAlmostEqual(tick.call_args.args[1], 7, delta=0.05)
        self.assertGreaterEqual(tick.call_args.args[0], now)

    async def test_a_filter_that_raises_does_not_keep_a_failed_server_going(self) -> None:
        s = self.s
        await s.start()

        def refuse(_: logging.LogRecord) -> bool:
            raise RuntimeError("the program's")

        log = logging.getLogger("raft_kv.server")
        log.addFilter(refuse)
        self.addCleanup(log.removeFilter, refuse)
        with self.assertRaises(RuntimeError):
            s._fail(OSError("gone"))
        self.assertFalse(s.running)
        self.assertIsInstance(s.failure, OSError)
        await until(lambda: s._stopped is not None and s._stopped.done())


class BrokenConnectionTest(_Servers):
    async def test_messages_for_a_connection_that_broke_wait_for_the_next(self) -> None:
        """Each was written to it and lost, and past the fifth asyncio logged a line for each."""
        s = self.server(2, 1)

        async def listen(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            await r.read()
            w.close()

        listener = await asyncio.start_server(listen, *self.addrs[2])
        with self.assertLogs("asyncio", logging.WARNING) as logs:
            logging.getLogger("asyncio").warning("so that there is one")
            await s.start()
            p = s.transport.peer(2)
            await until(lambda: p.connected)
            # Broken as asyncio finds it in the middle of the writes: closing, and the reader not told yet.
            for _ in range(50):
                p.push(encode({"type": "x"}))
            real = asyncio.StreamWriter.write

            def write(self: asyncio.StreamWriter, data: bytes) -> None:
                real(self, data)
                self.transport.abort()

            with mock.patch.object(asyncio.StreamWriter, "write", write):
                await asyncio.sleep(0.3)
            self.assertGreater(len(p.queue), 40)
        self.assertEqual([x for x in logs.output if "socket.send()" in x], [])
        listener.close()
        await listener.wait_closed()


class SoakTest(unittest.IsolatedAsyncioTestCase):
    async def test_each_fault_is_named_from_the_logs_and_from_the_pages(self) -> None:
        kinds = ("leader killed", "follower stopped", "leader cut off", "slow disk")
        for kind, was, pages, logs in await soak.soak(kinds, 1):
            with self.subTest(kind=kind):
                # A slow machine may add a slow disk that it had; what was done must be found, and no server blamed for more.
                self.assertEqual(was, {f for f in pages if f[0] != "slow disk" or f in was})
                self.assertEqual(was, {f for f in logs if f[0] != "slow disk" or f in was})

    def test_nothing_is_found_where_nothing_was(self) -> None:
        page = {"raft_leader_known": 1.0, "raft_leaderless_seconds": 0.0, "raft_disk_silent_seconds": 0.0, "raft_disk_hung_withheld_total": 4.0}
        quiet: dict[int, list[Record]] = {1: [], 2: [], 3: []}
        pages: dict[int, soak.Page] = {1: page, 2: page, 3: page}
        self.assertEqual(soak.from_logs(quiet), set())
        self.assertEqual(soak.from_pages(pages, pages, quiet), set())
        alone: soak.Page = {**page, "raft_leader_known": 0.0, "raft_leaderless_seconds": 9.0}
        self.assertEqual(soak.from_pages({1: alone, 2: page, 3: page}, pages, quiet), {("cut off", 1)})
        self.assertEqual(soak.from_pages({1: alone, 2: "refused", 3: "refused"}, pages, quiet), {("down", 2), ("down", 3)})
        # A slow disk hides nothing, as a slow machine has one at any time; a hung one is why its server follows nobody.
        self.assertEqual(soak.from_pages({1: alone, 2: page, 3: page}, pages, {**quiet, 1: [{"event": "disk_slow"}]}), {("slow disk", 1), ("cut off", 1)})
        hung: soak.Page = {**page, "raft_leader_known": 0.0, "raft_leaderless_seconds": 9.0, "raft_disk_silent_seconds": 6.0}
        self.assertEqual(soak.from_pages({1: hung, 2: page, 3: page}, pages, quiet), {("hung disk", 1)})
