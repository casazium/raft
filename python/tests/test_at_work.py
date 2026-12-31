"""A server that is being added says that its disk is at work, and is waited for (DECISIONS.md, "A new server at work on its disk is waited for")."""

from __future__ import annotations

import asyncio
import contextlib
import math
import shutil
import tempfile
import time
import unittest
from typing import Any
from unittest import mock

from raft_kv.events import HUNG
from raft_kv.server import Server
from raft_kv.storage import Storage
from raft_kv.wire import check_message

from .test_server import Cluster, Gate
from .test_transport import until

AT_WORK = {"type": "AtWork"}
#: Election timeouts (ms): without word from it a server is given up on after eleven of the shorter, 2.2 s.
TIMES: dict[str, Any] = {"election_timeout_min_ms": 200, "election_timeout_max_ms": 400}


class WireTest(unittest.TestCase):
    def test_it_says_nothing_else(self) -> None:
        check_message(4, AT_WORK)
        for more in ({"term": 1}, {"matchIndex": 0}, {"x": None}):
            with self.subTest(more=more), self.assertRaises(ValueError):
                check_message(4, {**AT_WORK, **more})


class AtWorkTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.gate = Gate(Storage.sync_fd)
        patch = mock.patch.object(Storage, "sync_fd", staticmethod(self.gate.sync_fd))
        patch.start()
        self.addCleanup(patch.stop)

    async def asyncTearDown(self) -> None:
        self.gate.set(set())
        for i in list(self.c.servers):
            await self.c.stop(i)

    async def lead(self, new: int = 1, **kw: Any) -> Server:
        """Server 1 leads, alone, and `new` more servers run that are not voters."""
        kw = {**TIMES, **kw}
        self.c = Cluster(list(range(1, new + 2)), self.root, initial_voters=[1], **kw)
        for i in self.c.ids:
            await self.c.start(i)
        lead = await self.c.leader()
        for i in range(6):
            await lead.propose({"k": f"k{i}", "v": "x" * 100})
        await until(lambda: all(1 in s._takes_work and s.transport.hears(1) for i, s in self.c.servers.items() if i > 1))
        return lead

    def ends(self, lead: Server) -> tuple[int, int, int]:
        assert lead.node is not None
        st = lead.node.stats
        return st.catch_up_promotions, st.catch_up_aborts, st.catch_up_drops

    async def test_one_whose_disk_stalls_for_longer_than_ten_checks_is_added_at_the_first_try(self) -> None:
        kinds: list[tuple[str, dict[str, Any]]] = [("entries", {}), ("a snapshot", {"snapshot_threshold": 4, "server": {"snapshot_expansion": None}})]
        for kind, kw in kinds:
            for passes in (0, 1):  # as it is told its term, for which no copy goes either, and later
                with self.subTest(kind=kind, passes=passes):
                    lead = await self.lead(**kw)
                    self.assertEqual(lead.view().snapshot_index > 0, kind == "a snapshot")
                    self.gate.passes[2] = passes
                    self.gate.set({2})
                    self.assertTrue(await lead.add_server(2))
                    await asyncio.sleep(3.2)
                    self.assertEqual(self.ends(lead), (0, 0, 0))
                    self.gate.set(set())
                    await until(lambda: self.ends(lead) != (0, 0, 0))
                    self.assertEqual(self.ends(lead), (1, 0, 0))
                    await until(lambda: lead.view().voters == (1, 2))
                    for i in list(self.c.servers):
                        await self.c.stop(i)
                    shutil.rmtree(self.root)

    async def test_one_whose_disk_hangs_is_given_up_on_and_the_next_can_be_added(self) -> None:
        lead = await self.lead(new=2, server={"copy_limit": 1.0})
        self.gate.set({2})
        began = asyncio.get_running_loop().time()
        self.assertTrue(await lead.add_server(2))
        await until(lambda: self.ends(lead) == (0, 1, 0), 15)
        self.assertGreater(asyncio.get_running_loop().time() - began, 1.0 + 2.0)  # ten checks after it last said so
        self.assertTrue(await lead.add_server(3))
        await until(lambda: self.ends(lead) == (1, 1, 0))

    async def test_who_says_it_to_whom_and_when(self) -> None:
        await self.lead()
        two = self.c.servers[2]
        assert two._loop is not None
        sent: list[Any] = []
        now = two._loop.time() + 1000
        clock = mock.Mock(wraps=two._loop, time=lambda: now)

        def says(**but: Any) -> bool:
            is_ = {"_loop": clock, "_sync_running": True, "_sync_started": now - 1, "_said_work": -math.inf, "_disk_did": -math.inf, **but}
            sent.clear()
            with mock.patch.multiple(two, **is_):
                two._say_work(1)
                self.assertEqual(two._said_work == now, bool(sent))
            return bool(sent)

        with mock.patch.object(two.transport, "send", side_effect=lambda to, m: sent.append((to, m))):
            self.assertTrue(says())
            self.assertEqual(sent, [(1, AT_WORK)])
            self.assertFalse(says(_sync_running=False))
            self.assertFalse(says(_sync_started=now - 0.19))  # shorter than an election timeout
            self.assertTrue(says(_sync_started=now - 0.21))
            self.assertFalse(says(_said_work=now - 0.09))
            self.assertTrue(says(_said_work=now - 0.11))
            for limit, most in ((None, HUNG), (2.0, 2.0)):
                self.assertTrue(says(copy_limit=limit, _sync_started=now - most + 0.1), limit)
                self.assertFalse(says(copy_limit=limit, _sync_started=now - most - 0.1), limit)
                # What goes to the disk before the sync, as a snapshot does, was finished meanwhile.
                self.assertTrue(says(copy_limit=limit, _sync_started=now - 2 * most, _disk_did=now - most + 0.1), limit)
                self.assertFalse(says(copy_limit=limit, _sync_started=now - 2 * most, _disk_did=now - most - 0.1), limit)
            with mock.patch.object(two.transport, "hears", return_value=False):  # what runs there now has not said that it takes it
                self.assertFalse(says())
            with mock.patch.object(two, "view", return_value=mock.Mock(voters=(1, 2))):  # it may have been removed since, and be added again
                self.assertTrue(says())
            for takes in (["addresses", "origin", "behind", "applied"], None):  # one of an older version, which would end the connection
                two._takes_work.add(1)
                self.assertIsNone(await two._check_hello(1, {"raft": 1, "from": 1, "takes": takes}))
                self.assertFalse(says())
            self.assertIsNone(await two._check_hello(1, {"raft": 1, "from": 1, "takes": two.transport.takes}))
            self.assertTrue(says())

    async def test_it_is_told_of_once_and_is_no_answer(self) -> None:
        lead = await self.lead()
        node, host = lead.node, lead.node._host if lead.node is not None else None
        assert node is not None and isinstance(host, object)
        with mock.patch.object(node, "on_message") as taken:
            self.assertFalse(host.working(2))  # type: ignore[union-attr]
            lead._on_message(2, AT_WORK)
            lead._on_message(2, AT_WORK)
            await asyncio.sleep(0.05)
        self.assertNotIn(mock.call(2, AT_WORK), taken.mock_calls)
        self.assertFalse(host.working(3))  # type: ignore[union-attr]
        self.assertTrue(host.working(2))  # type: ignore[union-attr]
        self.assertFalse(host.working(2))  # type: ignore[union-attr]

    async def test_it_goes_only_while_an_answer_waits(self) -> None:
        lead = await self.lead()
        two = self.c.servers[2]
        said: list[Any] = []
        real = two.transport.send

        def send(to: int, m: Any) -> None:
            if m == AT_WORK:
                assert two._loop is not None
                said.append((to, two._sync_running, two._loop.time() - two._sync_started >= 0.2))
            real(to, m)

        with mock.patch.object(two.transport, "send", send):
            self.gate.set({2})
            self.assertTrue(await lead.add_server(2))
            await until(lambda: len(said) > 3)
            self.gate.set(set())
            await until(lambda: lead.view().voters == (1, 2) and 2 in two.view().voters)
            for i in range(20):  # syncs that are quick, or not: that is up to the machine
                await lead.propose({"k": "a", "v": i})
        self.assertEqual(set(said), {(1, True, True)})

    async def test_what_it_said_is_not_heard_from_it_by_anything_else(self) -> None:
        lead = await self.lead()
        lead.heard_at.pop(2, None)
        lead._on_message(2, AT_WORK)
        self.assertNotIn(2, lead.heard_at)

    async def test_one_told_of_as_it_is_added_takes_the_others_on_first(self) -> None:
        # Nobody dialed it before (add --at), and the id of each that does goes to its disk before anything from it is read.
        self.c = Cluster([1, 2], self.root, initial_voters=[1], **TIMES)
        lead = await self.c.start(1)
        await self.c.leader()
        real = Storage.remember_peer
        slow: list[int] = []

        def remember(storage: Storage, peer: int, dir_id: str) -> str:
            if "1" == str(peer):
                slow.append(peer)
                time.sleep(3.2)
            return real(storage, peer, dir_id)

        at = self.c.addrs[2]
        self.c.addrs[2] = ("127.0.0.1", 1)  # so that the leader does not reach it before
        with mock.patch.object(Storage, "remember_peer", remember):
            lead.transport.learn(2, ("127.0.0.1", 1))
            self.c.addrs[2] = at
            two = await self.c.start(2)
            self.assertNotIn(1, two.storage.peers)
            lead.transport.learn(2, at)
            await until(lambda: bool(slow))
            self.assertTrue(await lead.add_server(2))
            await until(lambda: self.ends(lead) != (0, 0, 0))
        self.assertEqual(self.ends(lead), (1, 0, 0))

    async def test_how_long_it_says_so_while_it_takes_others_on(self) -> None:
        await self.lead(server={"copy_limit": 0.6})
        two = self.c.servers[2]
        now = 100.0
        due: list[tuple[float, Any]] = []

        def call_later(after: float, what: Any) -> Any:
            due.append((now + after, what))
            return mock.Mock(cancel=due.clear)

        def until_(t: float) -> int:
            """The clock goes on to t; how often it was said on the way."""
            nonlocal now
            sent.clear()
            while due and due[0][0] <= t:
                now, what = due.pop(0)
                what()
            now = t
            self.assertEqual(set(map(str, sent)), {str((1, AT_WORK))} if sent else set())
            return len(sent)

        sent: list[Any] = []
        clock = mock.Mock(time=lambda: now, call_later=call_later)
        with mock.patch.object(two.transport, "send", side_effect=lambda to, m: sent.append((to, m))):
            with mock.patch.object(two, "_loop", clock), two._saying_work(1):
                self.assertEqual(until_(100.19), 0)
                self.assertEqual(until_(100.21), 1)
                self.assertEqual(until_(100.55), 3)  # twice in an election timeout
                self.assertLessEqual(until_(100.75), 1)
                self.assertEqual(until_(102.05), 0)  # its disk is taken to have hung
                with mock.patch.dict(two.storage.peers, {77: "x"}):  # one of those before it is done
                    self.assertEqual(until_(102.35), 3)
                    with mock.patch.object(two, "_running", False):
                        self.assertEqual(until_(102.55), 0)
            self.assertEqual(until_(110.0), 0)

    async def test_only_one_that_takes_it_and_is_new_is_told_so_meanwhile(self) -> None:
        await self.lead()
        two = self.c.servers[2]
        hello = {"raft": 1, "from": 1, "takes": two.transport.takes}
        for known, takes, says in ((False, ["work"], True), (True, ["work"], False), (False, ["behind"], False)):
            with self.subTest(known=known, takes=takes), mock.patch.object(two, "_saying_work", return_value=contextlib.nullcontext()) as saying, \
                    mock.patch.object(two.storage, "peers", {1: "x"} if known else {}):
                self.assertIsNone(await two._check_hello(1, {**hello, "takes": takes}))
                self.assertEqual(saying.call_count, says)

    async def test_what_the_storage_has_done_goes_by_the_same_way(self) -> None:
        lead = await self.lead()
        did = lead._disk_did
        await lead.propose({"k": "a", "v": 1})
        self.assertGreater(lead._disk_did, did)

    async def test_what_the_disk_finished_is_noted(self) -> None:
        await self.lead()
        two = self.c.servers[2]
        assert two._loop is not None
        before = two._loop.time()
        self.assertLess(two._disk_did, before)
        two._on_disk(lambda: None).result(5)
        self.assertGreaterEqual(two._disk_did, before)


if __name__ == "__main__":
    unittest.main()
