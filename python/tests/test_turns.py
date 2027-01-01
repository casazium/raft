"""Slow snapshots one after the other: a server asks its leader for a turn (DECISIONS.md, "Slow snapshots take turns")."""
import asyncio
import math
import os
import random
import shutil
import sys
import tempfile
import threading
import time
import unittest
from typing import Any, Callable, Optional
from unittest import mock

from raft_kv.node import RaftConfig
from raft_kv.server import SNAPSHOT_SPREAD, Server
from raft_kv.storage import Storage
from raft_kv.transport import Transport
from raft_kv.types import NO_SNAPSHOT
from raft_kv.wire import check_message
from .dirs import ready
from .test_server import KV, Cluster
from .test_transport import until

ASK = {"type": "SnapshotTurn", "given": False}
GIVEN = {"type": "SnapshotTurn", "given": True}


class RulesTest(unittest.TestCase):
    """What one server decides, without a cluster: its log and checkpoint have the bytes it is told, and its node says what it is told."""

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.sent: list[tuple[int, Any]] = []
        self.time = 1000.0
        self.connected, self.queued = {2, 3, 4, 5}, 0

    def enqueue(self, f: Callable[[], None]) -> None:
        self.queued += 1
        f()

    def server(self, role: str = "follower", leader: Optional[int] = 2, voters: int = 3, log: float = 0.8, slow: bool = True, **kw: Any) -> Server:
        cfg = RaftConfig(random=random.random, election_timeout_min_ms=300, election_timeout_max_ms=600, heartbeat_interval_ms=50)
        ids = range(1, voters + 1)
        s = Server(1, {i: ("127.0.0.1", i) for i in ids}, ready(os.path.join(self.root, str(len(os.listdir(self.root)))), 1), KV(), cfg,
                   **{"snapshot_expansion": 2.0, **kw})
        s.storage.checkpoint_bytes, s.storage._size = 1000, int(2000 * log)
        s._takes_turns = {2, 3}
        s.node = self.node = mock.Mock()
        v = self.node.view.return_value
        v.role, v.leader_id, v.voters = role, leader, list(ids)
        v.last_log_index = 130
        s.heard_at = {i: self.time - 0.1 for i in range(1, 6)}
        self.node.progress.return_value = {}
        for p in (mock.patch.object(s, "now", lambda: self.time), mock.patch.object(s, "_snapshot_slow", lambda: slow),
                  mock.patch.object(s, "_foreign", lambda i: False), mock.patch.object(s, "_enqueue", self.enqueue), mock.patch.object(s.transport, "hears", lambda i: i in self.connected),
                  mock.patch.object(s.transport, "send", lambda to, m: self.sent.append((to, m)))):
            p.start()
            self.addCleanup(p.stop)
        return s

    def test_the_log_is_full_at_all_that_it_may_have(self) -> None:
        for log, share, full in ((0.999, 1.0, False), (1.0, 1.0, True), (0.749, 0.75, False), (0.75, 0.75, True)):
            with self.subTest(log=log, share=share):
                self.assertEqual(self.server(log=log)._log_full(share), full)
        self.assertTrue(self.server(log=0.1, snapshot_expansion=None)._log_full())

    def test_who_waits(self) -> None:
        for waits, kw in ((True, {}), (False, {"log": 1.0}), (False, {"slow": False}), (False, {"leader": None}), (False, {"leader": 4}),  # an older one
                          (False, {"snapshot_expansion": None}), (True, {"log": 0.999})):
            with self.subTest(kw):
                self.sent.clear()
                self.assertEqual(self.server(**kw)._not_its_turn(), waits)
                self.assertEqual(self.sent, [(2, ASK)] if waits else [])

    def test_it_asks_once_a_heartbeat(self) -> None:
        s = self.server()
        for at, asked in ((0.0, 1), (0.049, 1), (0.051, 2), (0.1, 2), (0.102, 3)):
            self.time = 1000.0 + at
            self.assertTrue(s._not_its_turn())
            self.assertEqual(len(self.sent), asked, at)

    def test_a_leader_looks_for_itself_until_it_has_asked_another_to_lead(self) -> None:
        s = self.server("leader", 1)
        for spare, handing, waits in ((True, None, False), (False, None, True), (False, 1001.0, False)):
            s._handing_over = handing
            with mock.patch.object(s, "_can_spare", return_value=spare) as can:
                self.assertEqual(s._not_its_turn(), waits)
            self.assertIn(can.call_args_list, ([], [mock.call(1)]))  # without itself
        self.assertEqual(self.sent, [])

    def test_whom_a_leader_can_spare(self) -> None:
        #   voters, what each holds, seconds since it was given a turn and the last entry then: can spare 2
        for voters, held, given, can in (
            (3, {2: 100, 3: 100}, {}, True),
            (3, {2: 0, 3: 100}, {}, True),  # how far it is itself is no matter
            (3, {2: 100, 3: 99}, {}, False),
            (3, {2: 100}, {}, False),
            (3, {2: 100, 3: 110}, {3: (0.19, 105)}, False),
            (3, {2: 100, 3: 110}, {3: (0.21, 105)}, True),  # it has written something since
            (3, {2: 100, 3: 110}, {3: (0.21, 110)}, False),  # it has not
            (3, {2: 100, 3: 110}, {3: (4.9, 110)}, False),
            (3, {2: 100, 3: 110}, {3: (5.1, 110)}, True),
            (3, {2: 100, 3: 100}, {2: (0.0, 100)}, True),  # again: the answer may have been lost
            (5, {2: 100, 3: 100, 4: 100, 5: 0}, {}, True),
            (5, {2: 100, 3: 100, 4: 100, 5: 0}, {3: (0.0, 100)}, False),
            (5, {2: 100, 3: 100, 4: 100, 5: 100}, {3: (0.0, 100)}, True),  # two of five may
            (4, {2: 100, 3: 100, 4: 0}, {}, False),
            (3, {2: 100, 3: 0, 4: 100, 5: 100}, {}, False),  # 4 and 5 are no voters
            (2, {2: 100}, {}, False),
        ):
            with self.subTest(voters=voters, held=held, given=given):
                s = self.server("leader", 1, voters)
                self.node.progress.return_value = held
                s._committed_at = (999.9, 100), (999.95, 120)
                s._turns = {i: (self.time - ago, last) for i, (ago, last) in given.items()}
                self.assertEqual(s._can_spare(2), can)

    def test_one_that_is_not_heard_is_not_counted(self) -> None:
        s = self.server("leader", 1)  # nothing is written, so a server that is down holds all too
        for ago, can in ((0.29, True), (0.31, False), (None, False)):
            s.heard_at = {} if ago is None else {3: self.time - ago}
            self.assertEqual(s._can_spare(2), can, ago)

    def test_nobody_is_sent_it_who_is_not_connected(self) -> None:
        """What is sent then waits for the next connection, and that may be to an older version."""
        self.connected = {3}
        s = self.server(leader=2)
        self.assertFalse(s._not_its_turn() or s._turns_given())
        lead = self.server("leader", 1)
        with mock.patch.object(lead, "_can_spare", lambda i: True), mock.patch.object(lead, "_own_is_due", lambda: False):
            lead._on_message(2, ASK)
        self.assertEqual((self.sent, lead._turns), ([], {}))

    def test_a_leader_whose_own_is_due_gives_no_turn(self) -> None:
        for due, kw, since, failure in (
            (True, {"log": 0.75}, 32, None), (False, {"log": 0.749}, 32, None), (False, {"slow": False}, 32, None), (False, {}, 31, None),
            (False, {}, 32, "planted"),
        ):
            with self.subTest(kw, since=since, failure=failure):
                s = self.server("leader", 1, **kw)
                s._since_snapshot, s.snapshot_failure, s._leads_since = since, failure, self.time - 0.61
                self.sent.clear()
                with mock.patch.object(s, "_can_spare", lambda i: True):
                    s._on_message(3, ASK)
                self.assertEqual(self.sent, [] if due else [(3, GIVEN)])
        s = self.server("leader", 1)
        s._since_snapshot = 32
        for led, is_due in ((None, False), (0.59, False), (0.61, True)):  # before, it would have no other lead, and the last one has made way for its own
            s._leads_since = None if led is None else self.time - led
            self.assertEqual(s._own_is_due(), is_due, led)
        s.min_snapshot_threshold = 0  # takes none at all
        self.assertFalse(s._own_is_due())

    def test_a_new_leader_waits_no_longer_than_it_has_to(self) -> None:
        """For twice as long as a snapshot takes, as the one before it may be at its own, or for one election if it can see who is."""
        for log, takes, connected, led, waits in (
            (0.8, {2, 3}, {2, 3}, 0.59, True), (0.8, {2, 3}, {2, 3}, 0.61, False),
            (1.0, {2, 3}, {2, 3}, 0.61, True), (0.8, {2}, {2, 3}, 0.61, True), (0.8, {2, 3}, {2}, 0.61, True),
            (1.0, {2, 3}, {2, 3}, 2.01, False), (0.8, {2}, {2, 3}, 2.01, False),
        ):
            with self.subTest(log=log, takes=takes, connected=connected, led=led):
                self.connected = connected
                s = self.server("leader", 1, log=log)
                s._takes_turns, s._leads_since, s._snapshot_took, s.storage.checkpoint_took = takes, self.time - led, 0.0, 1.0
                v = self.node.view.return_value
                v.transfer_target = v.catch_up = None
                with mock.patch.object(s, "_successor", lambda: 2), mock.patch.object(s, "_needed", lambda wait: False):
                    self.assertTrue(s._another_first())
                self.assertEqual(s._handing_over is None, waits)

    def test_a_leader_asks_nobody_to_lead_while_it_is_needed(self) -> None:
        s = self.server("leader", 1)
        for spare, asks in ((False, 0), (True, 1)):
            with mock.patch.object(s, "_can_spare", lambda i: spare), mock.patch.object(s, "_another_first", return_value=True) as another:
                self.assertIs(s._snapshot(), NO_SNAPSHOT)
            self.assertEqual(another.call_count, asks)

    def test_a_snapshot_from_the_leader_ends_the_asking(self) -> None:
        s = self.server()
        s._turn_asked = self.time
        with mock.patch.object(s.sessions, "restore"), mock.patch.object(s, "_addresses_restored"):
            s._restore({"data": {}, "lastIncludedIndex": 5, "lastIncludedTerm": 1, "config": [1, 2, 3]})
        self.assertEqual(s._turn_asked, -math.inf)

    def test_an_answer_only_if_it_may(self) -> None:
        for role, spare, answers in (("leader", True, 1), ("leader", False, 0), ("follower", True, 0), ("candidate", True, 0)):
            with self.subTest(role=role, spare=spare):
                s = self.server(role)
                self.sent.clear()
                with mock.patch.object(s, "_can_spare", lambda i: spare), mock.patch.object(s, "_own_is_due", lambda: False):
                    s._on_message(3, ASK)
                self.assertEqual((self.sent, s._turns), ([(3, GIVEN)], {3: (1000.0, 130)}) if answers else ([], {}))
                self.assertEqual(s.heard_at[3], 999.9)  # it says nothing of what a node wants to know

    def test_a_turn_is_taken_if_it_was_asked_for_of_late(self) -> None:
        for role, ago, takes in (("follower", 0.0, 1), ("follower", 0.3, 1), ("follower", 0.31, 0), ("follower", math.inf, 0), ("leader", 0.0, 0)):
            with self.subTest(role=role, ago=ago):
                s = self.server(role)
                s._turn_asked = self.time - ago
                waited: list[bool] = []
                self.node.take_snapshot.side_effect = lambda: waited.append(s._not_its_turn())
                s._take_turn()  # it may have come to lead since this was queued
                self.assertEqual(waited, [False] * takes)
                self.assertFalse(s._has_turn)

    def test_it_is_taken_in_the_queue(self) -> None:
        """Where an error stops the server, and not the connection."""
        s = self.server()
        s._turn_asked = self.time
        s._on_message(2, GIVEN)
        self.assertEqual(self.queued, 1)
        self.node.take_snapshot.assert_called_once()

    def test_it_is_taken_from_the_leader_alone(self) -> None:
        """Another says by the same message that it goes without, to one that it takes for the leader still."""
        for frm, leader, takes in ((2, 2, 1), (3, 2, 0), (2, 3, 0), (3, None, 0)):
            with self.subTest(frm=frm, leader=leader):
                s = self.server(leader=leader)
                s._turn_asked = self.time
                s._on_message(frm, GIVEN)
                self.assertEqual(self.node.take_snapshot.call_count, takes)

    def test_one_that_could_not_be_taken_leaves_no_turn(self) -> None:
        s = self.server()
        s._turn_asked = self.time
        self.node.take_snapshot.side_effect = RuntimeError("planted")
        with self.assertRaisesRegex(RuntimeError, "planted"):
            s._take_turn()
        self.assertFalse(s._has_turn)

    def test_a_snapshot_waits_for_it_but_not_one_that_is_asked_for(self) -> None:
        s = self.server()
        self.assertIs(s._snapshot(), NO_SNAPSHOT)
        self.assertEqual((self.sent, s._turn_asked), ([(2, ASK)], self.time))
        s._snapshot_asked = True
        self.assertIsNot(s._snapshot(), NO_SNAPSHOT)
        self.assertEqual(s._turn_asked, -math.inf)  # so that an answer on its way makes no second one
        s._on_message(2, GIVEN)
        self.node.take_snapshot.assert_not_called()

    def test_one_that_goes_without_a_turn_says_so(self) -> None:
        for says, turn, kw in ((True, False, {}), (False, True, {}), (False, False, {"slow": False}), (False, False, {"leader": None}), (False, False, {"leader": 4}),
                               (False, False, {"role": "leader", "leader": 1})):
            with self.subTest(kw, turn=turn):
                s = self.server(log=1.0, **kw)
                s._has_turn = turn
                self.sent.clear()
                with mock.patch.object(s, "_another_first", return_value=False):
                    self.assertIsNot(s._snapshot(), NO_SNAPSHOT)
                self.assertEqual(self.sent, [(2, GIVEN)] if says else [])

    def test_so_does_one_that_an_administrator_asked_for(self) -> None:
        s = self.server(log=0.1)
        s._snapshot_asked = True
        self.assertIsNot(s._snapshot(), NO_SNAPSHOT)
        self.assertEqual(self.sent, [(2, GIVEN)])

    def test_a_leader_that_is_told_so_counts_it(self) -> None:
        s = self.server("leader", 1)
        with mock.patch.object(s, "_can_spare", lambda i: False):
            s._on_message(3, GIVEN)
        self.assertEqual((s._turns, self.sent), ({3: (1000.0, 130)}, []))
        self.node.take_snapshot.assert_not_called()
        self.assertEqual(self.queued, 0)

    def test_when_one_is_due(self) -> None:
        for log, share, role, leader, due in (
            (0.76, 0.9, "follower", 2, True), (0.74, 0.9, "follower", 2, False), (0.76, 0.9, "leader", 1, True),
            (0.76, 0.9, "follower", 4, False), (0.91, 0.9, "follower", 4, True), (0.76, 0.9, "candidate", None, False),  # at random, as before
            (0.99, 1.0, "follower", 2, False), (1.0, 1.0, "follower", 2, True),  # one that is not slow
        ):
            with self.subTest(log=log, share=share, role=role, leader=leader):
                s = self.server(role, leader, log=log, slow=share < 1)
                s._snapshot_share, s._since_snapshot = share, 50
                s._set_snapshot_threshold()
                self.assertEqual(s.config.snapshot_threshold, 50 if due else sys.maxsize)
        self.assertEqual(SNAPSHOT_SPREAD, 0.75)

    def test_what_was_committed_a_heartbeat_ago(self) -> None:
        s = self.server("leader", 1)
        v = self.node.view.return_value
        with mock.patch.object(s, "_give_way"), mock.patch.object(s, "_offer_snapshots"), mock.patch.object(s, "_events"):
            for at, commit, then in ((0.0, 10, 0), (0.049, 20, 0), (0.051, 30, 10), (0.099, 40, 10), (0.102, 50, 30)):
                self.time, v.commit_index, v.term = 1000.0 + at, commit, 1
                s._after_batch()
                self.assertEqual(s._committed_at[0][1], then, at)

    def test_the_message(self) -> None:
        check_message(1, ASK)
        check_message(1, GIVEN)
        for bad in ({"type": "SnapshotTurn"}, {**ASK, "given": 1}, {**ASK, "given": None}, {**ASK, "term": 1}):
            with self.assertRaises(ValueError):
                check_message(1, bad)


class ClusterTest(unittest.IsolatedAsyncioTestCase):
    TOOK = 0.4

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.shots: list[tuple[int, float, float]] = []
        real = Storage._new_generation

        def slow(st: Storage, gen: int, frame: bytes, part: Optional[int] = None) -> int:
            name, t = threading.current_thread().name, time.monotonic()
            if name.startswith("raft-disk-"):
                time.sleep(self.TOOK)
                self.shots.append((int(name[10:].split("_")[0]), t, time.monotonic()))
            return real(st, gen, frame, part)

        p = mock.patch.object(Storage, "_new_generation", slow)
        p.start()
        self.addCleanup(p.stop)
        self.c = Cluster([1, 2, 3], self.root, snapshot_threshold=8, election_timeout_min_ms=250, election_timeout_max_ms=500, server={"snapshot_expansion": 3.0})

    async def asyncTearDown(self) -> None:
        for i in list(self.c.servers):
            await self.c.stop(i)

    async def test_they_come_one_after_the_other(self) -> None:
        for i in self.c.ids:
            await self.c.start(i)
        await self.c.leader()
        for s in self.c.servers.values():  # their first is as slow: as after one that was
            await until(lambda: s._takes_turns == {1, 2, 3} - {s.id}, 5)
        v, k, began = "x" * 4000, 0, time.monotonic()
        # The state has 20 keys, 80 KB, so there is one in 240 KB or less for each server: in some 2.5 s.
        while min(sum(i == j for i, _, _ in self.shots) for j in self.c.ids) < 5:
            self.assertLess(time.monotonic() - began, 60)
            try:
                await (await self.c.leader()).propose({"k": f"k{k % 20}", "v": v}, timeout=5)
            except Exception:  # noqa: BLE001: a change of leader
                pass
            k += 1
            await asyncio.sleep(0.04)
        # The first of each tells how slow they are; the second may come as soon.
        later = [x for j in self.c.ids for x in [x for x in self.shots if x[0] == j][2:]]
        together = [(a, b) for a in later for b in later if a[0] < b[0] and min(a[2], b[2]) - max(a[1], b[1]) > 0.05]
        self.assertLessEqual(len(together), 1, self.shots)

    async def test_one_that_comes_back_as_an_older_version_is_not_asked(self) -> None:
        for i in (1, 2):
            await self.c.start(i)
        one, two = self.c.servers[1], self.c.servers[2]
        await until(lambda: one._takes_turns == {2}, 5)
        await self.c.stop(2)
        await until(lambda: not one._gives_turns(2), 5)  # as soon as it sees the connection closed
        self.assertEqual(one._takes_turns, {2})
        real = Transport.start

        async def older(t: Transport) -> None:
            t.takes = [x for x in t.takes if x != "turns"]
            await real(t)

        with mock.patch.object(Transport, "start", older):
            two = await self.c.start(2)
        await until(lambda: one.transport.hears(2) and two.transport.hears(1), 5)
        await until(lambda: one._takes_turns == set() and two._takes_turns == {1}, 5)


if __name__ == "__main__":
    unittest.main()
