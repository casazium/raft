"""Server paths the cluster tests do not reach: refusals, start-up failure, timeouts, and failing safe."""

import asyncio
import logging
import os
import random
import shutil
import socket
import tempfile
import unittest
from typing import Any

from raft_kv import RaftConfig
from raft_kv.errors import QueryFailed
from raft_kv.server import INBOX_MAX, NotLeader, OutcomeUnknown, ReadAborted, Server, ServerStopped, _query

from .test_server import KV, Cluster
from .test_transport import free_ports, until


class ServerPathsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.servers: list[Server] = []

    async def asyncTearDown(self) -> None:
        for s in self.servers:
            await s.stop()
        shutil.rmtree(self.root, True)

    def server(self, i: int = 1, addrs: Any = None, **kw: Any) -> Server:
        addrs = addrs or {1: ("127.0.0.1", free_ports(1)[0])}
        cfg = kw.pop("config", None) or RaftConfig(random=random.random, batch=True, election_timeout_min_ms=50, election_timeout_max_ms=100)
        s = Server(i, addrs, os.path.join(self.root, f"{i}-{len(self.servers)}" if kw.pop("fresh", False) else str(i)),
                   KV(), cfg, sync_mode="fsync", **kw)
        self.servers.append(s)
        return s

    async def single(self) -> Server:
        s = self.server()
        await s.start()
        await until(lambda: s.view().role == "leader")
        return s

    def test_constructor_refusals(self) -> None:
        with self.assertRaisesRegex(ValueError, "max_sessions must be at least 1"):
            self.server(max_sessions=0)
        ok = self.server(max_sessions=1)
        self.servers.remove(ok)  # never started, so not stopped
        self.assertEqual(ok.max_sessions, 1)
        bugged = RaftConfig(random=random.random, planted_bugs={"lazySync": True})
        with self.assertRaisesRegex(ValueError, "planted bugs are for the simulator's checkers, not a server"):
            self.server(config=bugged)

    async def test_a_server_starts_once(self) -> None:
        s = await self.single()
        with self.assertRaisesRegex(RuntimeError, "a Server starts once"):
            await s.start()
        self.assertEqual(s.view().role, "leader")  # the refused start changed nothing

    async def test_a_start_that_cannot_listen_releases_the_directory(self) -> None:
        for disk_thread in (True, False):
            with self.subTest(disk_thread=disk_thread):
                busy = socket.socket()
                busy.bind(("127.0.0.1", 0))
                busy.listen()
                port = busy.getsockname()[1]
                where = os.path.join(self.root, f"d-{disk_thread}")
                s = Server(1, {1: ("127.0.0.1", port)}, where, KV(), RaftConfig(random=random.random, batch=True),
                           sync_mode="fsync", disk_thread=disk_thread)
                with self.assertRaises(OSError):
                    await s.start()
                self.assertFalse(s.running)
                busy.close()
                # The directory's lock was let go: another server can open it now.
                again = Server(1, {1: ("127.0.0.1", port)}, where, KV(), RaftConfig(random=random.random, batch=True),
                               sync_mode="fsync", disk_thread=disk_thread)
                self.servers.append(again)
                await again.start()
                self.assertTrue(again.running)

    async def test_a_message_that_arrives_after_stop_is_dropped(self) -> None:
        s = await self.single()
        await s.stop()
        s._on_message(2, {"type": "AppendEntries", "term": 9})  # the transport's last delivery
        self.assertEqual(len(s._inbox), 0)
        self.assertFalse(s.running)

    async def test_a_torn_log_tail_is_cut_and_said_so_at_start(self) -> None:
        s = await self.single()
        await s.propose({"k": "a", "v": 1})
        addrs = s.addresses
        await s.stop()
        self.servers.remove(s)
        logs = sorted(n for n in os.listdir(os.path.join(self.root, "1")) if n.startswith("log-"))
        with open(os.path.join(self.root, "1", logs[-1]), "ab") as f:
            f.write(b"\x07\x00\x00")  # a frame header cut short
        again = self.server(addrs=addrs)
        with self.assertLogs("raft_kv.server", logging.WARNING) as cm:
            await again.start()
        self.assertEqual(len(cm.output), 1)
        self.assertRegex(cm.output[0], r"server 1: cut 3 bytes off the log's tail")
        await until(lambda: again.view().role == "leader")
        self.assertEqual(await again.read(lambda sm: sm.d.get("a")), 1)  # what was synced survived

    async def test_membership_calls_name_known_servers(self) -> None:
        s = await self.single()
        with self.assertRaisesRegex(ValueError, r"no address for \[9\]"):
            await s.change_config([1, 9])
        with self.assertRaisesRegex(ValueError, "no address for 9"):
            await s.add_server(9)
        self.assertEqual(s.view().voters, (1,))

    async def test_change_config_where_this_server_does_not_lead_is_not_leader(self) -> None:
        ports = free_ports(3)
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2, 3), ports)}
        s = self.server(addrs=addrs, config=RaftConfig(random=random.random, batch=True))
        await s.start()  # alone of three: it cannot win
        with self.assertRaises(NotLeader):
            await s.change_config([1, 2])
        self.assertEqual(s.view().voters, (1, 2, 3))

    async def two_addresses_one_voter(self) -> Server:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        s = self.server(addrs=addrs, fresh=True, config=RaftConfig(random=random.random, batch=True, initial_voters=[1],
                                                                   election_timeout_min_ms=50, election_timeout_max_ms=100))
        await s.start()
        await until(lambda: s.view().role == "leader")
        return s

    async def change_with_inbox_held(self, s: Server, give_up: bool) -> None:
        """Ask to add server 2 while the inbox is held, give up or not, then let the inbox run."""
        s._pump_scheduled = True  # _enqueue queues without scheduling a pump
        task = asyncio.ensure_future(s.change_config([1, 2], timeout=None))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        self.assertEqual(len(s._inbox), 1)  # its go() waits in the inbox
        if give_up:
            task.cancel()
        s._pump_scheduled = False
        s._pump()
        if give_up:
            with self.assertRaises(asyncio.CancelledError):
                await task
        else:
            task.cancel()  # it would wait for the commit; what was placed is what is checked
            await asyncio.gather(task, return_exceptions=True)

    async def test_a_change_whose_caller_gave_up_before_it_ran_is_not_made(self) -> None:
        s = await self.two_addresses_one_voter()
        await self.change_with_inbox_held(s, give_up=True)
        self.assertEqual((s.view().voters, s.view().config_index), ((1,), 0))  # nothing placed
        self.assertTrue(s.running)
        # The same, not given up: placed (so the case above is a real refusal, not a change it could not make).
        t = await self.two_addresses_one_voter()
        await self.change_with_inbox_held(t, give_up=False)
        self.assertEqual(t.view().voters, (1, 2))

    async def test_a_zero_timeout_change_may_still_be_made(self) -> None:
        # OutcomeUnknown means what it says: the inbox ran before the timer, and the change was placed.
        s = await self.two_addresses_one_voter()
        with self.assertRaises(OutcomeUnknown):
            await s.change_config([1, 2], timeout=0)
        self.assertEqual(s.view().voters, (1, 2))

    async def test_timeouts_drop_what_was_waiting(self) -> None:
        c = Cluster([1, 2, 3], self.root, election_timeout_min_ms=2000, election_timeout_max_ms=3000, check_quorum=False)
        for i in c.ids:
            await c.start(i)
        leader = await c.leader()
        for i in [i for i in c.ids if c.servers[i] is not leader]:
            await c.stop(i)
        with self.assertRaisesRegex(OutcomeUnknown, "no answer within 0.3 s"):
            await leader.propose({"k": "x", "v": 1}, timeout=0.3)
        self.assertEqual(leader._proposals, {})
        # Two reads wait; the one that times out is dropped, the other is still there.
        patient = asyncio.ensure_future(leader.read(lambda sm: sm.d, timeout=30))
        await until(lambda: len(leader._reads) == 1)
        with self.assertRaisesRegex(ReadAborted, "no answer within 0.3 s"):
            await leader.read(lambda sm: sm.d, timeout=0.3)
        self.assertEqual(len(leader._reads), 1)
        self.assertFalse(patient.done())
        patient.cancel()
        await asyncio.gather(patient, return_exceptions=True)
        self.assertEqual(leader._reads, {})
        self.assertEqual(leader.view().role, "leader")  # still leading: nothing else gave up
        self.servers.append(leader)

    async def test_a_full_inbox_holds_the_transport_until_it_has_room(self) -> None:
        s = await self.single()
        s._pump_scheduled = True  # hold the pump, as a busy loop would
        for _ in range(INBOX_MAX - 1):
            s._enqueue(lambda: None)
        await asyncio.wait_for(s._flow(), 1.0)  # one short of full: no wait
        s._enqueue(lambda: None)
        flow = asyncio.ensure_future(s._flow())
        await asyncio.sleep(0.05)
        self.assertFalse(flow.done())  # full: whoever delivers waits
        s._pump_scheduled = False
        s._pump()  # runs BATCH_MAX of them, leaving room
        await asyncio.wait_for(flow, 1.0)
        await until(lambda: len(s._inbox) == 0)
        self.assertTrue(s.running)

    async def test_an_error_inside_a_batch_stops_the_server(self) -> None:
        s = await self.single()

        def broken() -> None:
            raise ZeroDivisionError("a bug in the server")

        with self.assertLogs("raft_kv.server", logging.ERROR):
            s._enqueue(broken)
            await until(lambda: not s.running)
        self.assertIsInstance(s.failure, ZeroDivisionError)
        with self.assertRaisesRegex(ServerStopped, "server 1 is not running"):
            await s.propose({"k": "a", "v": 1}, timeout=1)


class QueryTest(unittest.TestCase):
    def test_a_state_machine_without_query_refuses_queries(self) -> None:
        with self.assertRaisesRegex(QueryFailed, "this state machine has no query"):
            _query(object(), {"get": "k"})

        class SM:
            def query(self, q: Any) -> Any:
                return ["answer", q]

        self.assertEqual(_query(SM(), 7), ["answer", 7])


if __name__ == "__main__":
    unittest.main()
