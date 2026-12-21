"""A sole voter with batching off applies an entry inside the call that places it, and still answers
(DECISIONS.md, "Applied before it was placed")."""

import asyncio
import os
import random
import shutil
import tempfile
import threading
import unittest
from typing import Any, Optional

from raft_kv.client import Client
from raft_kv.errors import CommandFailed, NotLeader, OutcomeUnknown
from raft_kv.node import RaftConfig, RaftNode
from raft_kv.server import Server

from .dirs import ready
from .test_server import Cluster
from .test_transport import free_ports, until


class Log:
    """A state machine that keeps every command, answers with its own list, and can refuse one."""

    def __init__(self) -> None:
        self.seen: list[Any] = []

    def apply(self, cmd: Any) -> Any:
        if cmd == "bad":
            raise LookupError("no such command")
        self.seen.append(cmd)
        return self.seen

    def query(self, q: Any) -> Any:
        return len(self.seen)

    def snapshot(self) -> Any:
        return list(self.seen)

    def restore(self, data: Any) -> None:
        self.seen = list(data)


class PlacingTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.stops: list[Any] = []

    async def asyncTearDown(self) -> None:
        for stop in reversed(self.stops):
            await stop()
        shutil.rmtree(self.root, True)

    async def one(self, name: str, config: Optional[RaftConfig] = None, **options: Any) -> Server:
        """One server, leading."""
        config = config or RaftConfig(random=random.random)  # what a caller who sets nothing gets: batch off
        s = Server(1, {1: ("127.0.0.1", free_ports(1)[0])}, ready(os.path.join(self.root, name), 1), Log(), config,
                   **{"sync_mode": "fsync", **options})
        await s.start()
        self.stops.append(s.stop)
        s._set_timer("election", 0)
        await until(lambda: s.view().role == "leader")
        return s

    def left(self, s: Server) -> tuple[Any, Any]:
        """What the server still holds for proposals: nothing, once each is answered."""
        return s._proposals, getattr(s, "_applied_placing", None)  # absent before this change

    async def test_one_server_answers_with_batching_on_or_off(self) -> None:
        # Before, with it off: each was applied, and OutcomeUnknown came at the timeout.
        self.assertFalse(RaftConfig(random=random.random).batch)
        for batch in (False, True):
            for mode, thread in (("fsync", True), ("full", True), ("fsync", False)):
                with self.subTest(batch=batch, mode=mode, thread=thread):
                    s = await self.one(f"{batch}{mode}{thread}", RaftConfig(random=random.random, batch=batch), sync_mode=mode,
                                       disk_thread=thread)
                    self.assertEqual(await s.propose("a"), ["a"])
                    with self.assertRaisesRegex(LookupError, "no such command"):  # the application's own
                        await s.propose("bad")
                    got = await asyncio.gather(*(s.propose(i) for i in range(50)))
                    self.assertEqual(got, [["a", *range(i + 1)] for i in range(50)])  # each its own, in order
                    self.assertEqual(await s.read(lambda m: len(m.seen)), 51)
                    self.assertEqual(self.left(s), ({}, None))

    async def test_its_answer_is_a_copy_of_the_result(self) -> None:
        s = await self.one("copy")
        sid = await s.register()
        got = await s.propose_in_session(sid, 1, "a")
        got.append("mine")
        self.assertEqual(await s.propose_in_session(sid, 1, "a"), ["a"])  # what the session table keeps is as it was

    async def test_a_remote_client_is_answered(self) -> None:
        s = await self.one("remote")
        async with Client([s.addresses[1]]) as k:
            self.assertEqual(await k.call("a"), ["a"])
            with self.assertRaisesRegex(CommandFailed, "LookupError"):
                await k.call("bad")
            self.assertEqual(await k.query(None), 1)
        self.assertEqual(len(s.sessions.snapshot()["sessions"]), 1)  # one registered, not one for each try
        self.assertEqual(self.left(s), ({}, None))

    async def test_an_answer_still_waits_for_the_disk(self) -> None:
        s = await self.one("disk")
        await s.propose("a")
        gate = threading.Event()
        try:
            assert s._disk is not None
            s._disk.submit(gate.wait)  # the disk thread is busy: no sync is done
            t = asyncio.ensure_future(s.propose("b"))
            await until(lambda: s.state_machine.seen == ["a", "b"])  # type: ignore[attr-defined]
            await asyncio.sleep(0.1)
            self.assertFalse(t.done())  # applied, and not answered: a power cut could still take it
        finally:
            gate.set()
        self.assertEqual(await t, ["a", "b"])

    async def test_a_server_that_does_not_lead_or_fails_leaves_nothing_behind(self) -> None:
        s = await self.one("refused")
        with self.assertRaises(NotLeader):
            await s.change_config([1])  # changes nothing: the node refuses it
        self.assertEqual(self.left(s), ({}, None))
        real = RaftNode.propose

        def broken(node: RaftNode, command: Any) -> Any:
            real(node, command)
            raise RuntimeError("broken")

        s.node.propose = broken.__get__(s.node)  # type: ignore[method-assign, union-attr]
        with self.assertLogs("raft_kv.server", "ERROR"):
            with self.assertRaises(Exception) as e:
                await s.propose("a", timeout=5)
            self.assertNotIsInstance(e.exception, asyncio.TimeoutError)
            await until(lambda: not s.running)
        self.assertIsNone(self.left(s)[1])

    async def test_a_cluster_shrunk_to_one_answers_the_change_and_what_waited_before_it(self) -> None:
        # The change commits itself, and with it every entry before it that waited for the other server.
        for batch in (False, True):
            with self.subTest(batch=batch):
                c = Cluster([1, 2], os.path.join(self.root, f"two{batch}"), batch=batch)
                for i in (1, 2):
                    await c.start(i)
                    self.stops.append(c.servers[i].stop)
                s = await c.leader()
                await c.propose({"k": "a", "v": 1})
                await c.servers[3 - s.id].stop()
                bad = asyncio.ensure_future(s.propose({"no": "key"}))
                good = asyncio.ensure_future(s.propose({"k": "b", "v": 2}))
                await until(lambda: len(s._proposals) == 2)
                await s.change_config([s.id])  # its own answer, not that of the first entry it committed
                await good
                with self.assertRaises(KeyError):  # its own failure, not the change's
                    await bad
                await s.propose({"k": "c", "v": 3})
                self.assertEqual(s.state_machine.d, {"a": 1, "b": 2, "c": 3})  # type: ignore[attr-defined]
                self.assertEqual(self.left(s), ({}, None))

    async def test_an_answer_at_a_snapshot_waits_for_no_later_proposal(self) -> None:
        # A snapshot is written after the entry's sync. What was answered after it waited for a sync
        # that only the next proposal would ask for: so did a read on its own.
        for batch in (False, True):
            for thread in (True, False):
                with self.subTest(batch=batch, thread=thread):
                    s = await self.one(f"snap{batch}{thread}", RaftConfig(random=random.random, batch=batch, snapshot_threshold=4),
                                       disk_thread=thread, snapshot_expansion=None)
                    for i in range(20):
                        self.assertEqual(await s.propose(i, timeout=2), list(range(i + 1)))
                        self.assertEqual(await s.read(lambda m: len(m.seen), timeout=2), i + 1)
                    assert s.node is not None
                    snap = s.node.snapshot_info()
                    assert snap is not None
                    self.assertGreaterEqual(snap["lastIncludedIndex"], 16)
                    self.assertEqual((len(s._held), self.left(s)), (0, ({}, None)))

    async def test_the_last_of_several_held_is_asked_for_too(self) -> None:
        # Of four proposals at once, the fourth takes a snapshot: its answer needs a sync not asked
        # for, behind three that wait for one that was. A leader's timers, any of which would come to
        # its aid once those are answered, are made slow once it leads.
        s = await self.one("several", RaftConfig(random=random.random, snapshot_threshold=4), snapshot_expansion=None)
        s.config.heartbeat_interval_ms, s.config.election_timeout_min_ms = 20000, 30000
        await asyncio.sleep(0.5)  # those already set go off
        for i in range(3):  # after the leader's own entry, so the snapshots are at 4, 8, ...
            await s.propose(i)
        assert s.node is not None
        for k in range(5):
            await asyncio.gather(*(s.propose(i, timeout=3) for i in range(4)))
            snap = s.node.snapshot_info()
            assert snap is not None
            self.assertEqual((snap["lastIncludedIndex"], s.view().commit_index), (8 + 4 * k, 8 + 4 * k))

    async def test_nothing_held_asks_for_no_sync(self) -> None:
        s = await self.one("quiet", RaftConfig(random=random.random, snapshot_threshold=4), snapshot_expansion=None)
        for i in range(20):
            await s.propose(i)
        asked = s._sync_asked
        for _ in range(10):
            await s.read(lambda m: None)
        await until(lambda: s._sync_done == s._sync_asked)
        self.assertLessEqual(s._sync_asked, asked + 1)  # reads write nothing

    async def test_an_entry_not_yet_committed_still_waits(self) -> None:
        c = Cluster([1, 2], os.path.join(self.root, "wait"), batch=False)
        for i in (1, 2):
            await c.start(i)
            self.stops.append(c.servers[i].stop)
        s = await c.leader()
        await c.propose({"k": "a", "v": 1})
        await c.servers[3 - s.id].stop()
        with self.assertRaises(OutcomeUnknown):
            await s.propose({"k": "b", "v": 2}, timeout=0.2)
        self.assertEqual((s.state_machine.d, self.left(s)), ({"a": 1}, ({}, None)))  # type: ignore[attr-defined]


if __name__ == "__main__":
    unittest.main()
