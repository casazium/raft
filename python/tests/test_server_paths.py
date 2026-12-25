"""Server paths the cluster tests do not reach: refusals, start-up failure, timeouts, and failing safe."""

import asyncio
import json
import concurrent.futures
import errno
import gc
import logging
import os
import random
import shutil
import socket
import tempfile
import unittest
from typing import Any
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.errors import QueryFailed
from raft_kv.transport import encode
from raft_kv.server import INBOX_MAX, NotLeader, OutcomeUnknown, ReadAborted, Server, ServerStopped, _query

from .test_server import KV, Cluster
from .dirs import ready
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
        cfg = kw.pop("config", None) or RaftConfig(random=random.random, batch=True, election_timeout_min_ms=50, election_timeout_max_ms=100, heartbeat_interval_ms=20)
        s = Server(i, addrs, ready(os.path.join(self.root, f"{i}-{len(self.servers)}" if kw.pop("fresh", False) else str(i)), i),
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
                where = ready(os.path.join(self.root, f"d-{disk_thread}"), 1)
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
        s._on_message(2, {"type": "AppendEntries", "term": 9, "leaderId": 2, "prevLogIndex": 0, "prevLogTerm": 0, "entries": [], "leaderCommit": 0, "round": 0})  # the transport's last delivery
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
                                                                   election_timeout_min_ms=50, election_timeout_max_ms=100, heartbeat_interval_ms=20))
        await s.start()
        await until(lambda: s.view().role == "leader")
        return s

    async def hold_inbox(self, s: Server) -> None:
        """Have _enqueue queue without scheduling a pump, as while the loop is busy. A pump that a timer or
        a message scheduled just before would still run, and clear the flag: let it run first."""
        async with asyncio.timeout(5):
            while s._pump_scheduled or s._inbox:
                await asyncio.sleep(0)  # each pass of the loop: a poll could keep meeting a heartbeat's pump
        s._pump_scheduled = True

    async def change_with_inbox_held(self, s: Server, give_up: bool) -> None:
        """Ask to add server 2 while the inbox is held, give up or not, then let the inbox run."""
        await self.hold_inbox(s)
        task = asyncio.ensure_future(s.change_config([1, 2], timeout=None))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        # Its go() waits in the inbox, where a heartbeat's timer may have joined it.
        waiting = [getattr(f, "__qualname__", "") for f in s._inbox]
        self.assertEqual(waiting.count("Server.change_config.<locals>.go"), 1, waiting)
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
        await self.hold_inbox(s)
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

    # --- Paths the cluster tests reach only by a race (DECISIONS.md, "Race paths, reached directly")

    async def test_a_storage_close_that_fails_during_stop_still_stops(self) -> None:
        # Closing the log fails (EIO), on the disk thread, as a real close can.
        s = await self.single()
        log_fd, real_close = s.storage._log_fd, os.close
        failed: list[int] = []

        def close(fd: int) -> None:
            real_close(fd)  # released, as Linux and macOS do even when close reports an error
            if fd == log_fd:
                failed.append(fd)
                raise OSError(errno.EIO, "close failed")

        self.servers.remove(s)  # stopped here, each time with a bound: a stop that failed would hang teardown
        with mock.patch("os.close", close):
            await asyncio.wait_for(s.stop(), 5)
        self.assertEqual(failed, [log_fd])
        await asyncio.wait_for(s.stop(), 1)  # a second stop returns too
        with self.assertRaises(ServerStopped):
            await s.propose({"k": "a", "v": 1}, timeout=1)
        assert s._disk is not None
        self.assertTrue(s._disk._shutdown)  # the step after the close still ran
        again = self.server()  # same id, same directory: its lock went with the failed close
        await again.start()
        await until(lambda: again.view().role == "leader")

    async def test_a_change_of_term_or_role_aborts_only_the_reads_it_strands(self) -> None:
        from raft_kv.server import _PendingRead

        s = await self.single()
        v = s.view()
        loop = asyncio.get_running_loop()
        futs = {name: loop.create_future() for name in ("led", "followed", "old", "old_gone")}
        futs["old_gone"].cancel()  # its caller gave up while the read waited
        s._reads = {1: _PendingRead(len, futs["led"], True, v.term),
                    2: _PendingRead(len, futs["followed"], False, v.term),
                    3: _PendingRead(len, futs["old"], False, v.term - 1),
                    4: _PendingRead(len, futs["old_gone"], False, v.term - 1)}
        s._after_batch()  # nothing changed since the last batch: nothing is looked at
        self.assertEqual(sorted(s._reads), [1, 2, 3, 4])
        self.assertFalse(futs["old"].done())
        s._seen = (v.term - 1, "follower")  # as if the term or role had just changed
        s._after_batch()
        self.assertEqual(sorted(s._reads), [1, 2])  # same term, and a leader's read with a leader
        with self.assertRaisesRegex(ReadAborted, f"term or role changed \\(now term {v.term}, leader\\)"):
            futs["old"].result()
        self.assertTrue(futs["old_gone"].cancelled())
        self.assertFalse(futs["led"].done() or futs["followed"].done())
        s._reads.clear()
        for f in futs.values():
            f.cancel()

    async def test_a_snapshot_restored_past_a_proposal_whose_caller_gave_up_leaves_it(self) -> None:
        from raft_kv.server import _Proposal

        s = await self.single()
        loop = asyncio.get_running_loop()
        gone, waiting, last, later = (loop.create_future() for _ in range(4))
        gone.cancel()
        s._proposals = {5: [_Proposal(1, gone, True), _Proposal(1, waiting, True)], 7: [_Proposal(1, last, True)],
                        9: [_Proposal(1, later, True)]}
        s._restore({"lastIncludedIndex": 7, "lastIncludedTerm": 1, "config": [1], "data": json.loads(s._snapshot().json)})
        self.assertTrue(gone.cancelled())
        with self.assertRaisesRegex(OutcomeUnknown, "index 5 arrived inside a snapshot"):
            waiting.result()
        with self.assertRaisesRegex(OutcomeUnknown, "index 7 arrived inside a snapshot"):
            last.result()  # the snapshot's own last index is inside it
        self.assertFalse(later.done())
        self.assertEqual(list(s._proposals), [9])
        s._proposals.clear()
        later.cancel()

    async def test_a_read_dropped_by_its_caller_is_cancelled_and_only_it(self) -> None:
        # Through _wait the timeout or cancellation has already cancelled the future; this is the
        # guard for a caller that drops one still waiting.
        from raft_kv.server import _PendingRead

        s = Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "unit"), 1), KV())
        loop = asyncio.get_running_loop()
        mine, theirs, done = loop.create_future(), loop.create_future(), loop.create_future()
        done.set_result("answered")
        s._reads = {1: _PendingRead(len, mine, True, 1), 2: _PendingRead(len, theirs, True, 1),
                    3: _PendingRead(len, done, True, 1)}
        s._drop_read(mine)
        self.assertTrue(mine.cancelled())
        self.assertEqual(sorted(s._reads), [2, 3])
        s._drop_read(done)
        self.assertEqual(done.result(), "answered")  # a done one is left as it is
        self.assertEqual(sorted(s._reads), [2])
        self.assertFalse(theirs.done())
        theirs.cancel()

    async def test_a_client_gone_while_its_answers_are_written_frees_their_slots(self) -> None:
        # Every answer fails as the client goes (in drain, where asyncio reports a closed
        # connection); each frees its slot and raises nothing.
        # More failing answers than CLIENT_IN_FLIGHT, then one that is written, shows the slots came back.
        from raft_kv.clients import CLIENT_IN_FLIGHT

        s = await self.single()
        loop = asyncio.get_running_loop()
        problems: list[dict[str, Any]] = []
        loop.set_exception_handler(lambda _, ctx: problems.append(ctx))
        fails = CLIENT_IN_FLIGHT + 2

        class Writer:
            def __init__(self) -> None:
                self.tried = 0
                self.last = b""
                self.transport = self
                self.written: list[bytes] = []

            def write(self, data: bytes) -> None:
                self.last = data

            def get_write_buffer_size(self) -> int:
                return 0

            async def drain(self) -> None:
                self.tried += 1
                if self.tried <= fails:
                    raise ConnectionResetError("the client went away")
                self.written.append(self.last)

        reader = asyncio.StreamReader()
        for i in range(fails + 1):
            reader.feed_data(encode({"id": i, "op": "nope"}))
        w = Writer()
        self.assertTrue(s.clients.enter(w))  # type: ignore[arg-type]
        serving = asyncio.ensure_future(s.clients.serve(reader, w))  # type: ignore[arg-type]
        try:
            await until(lambda: len(w.written) == 1, timeout=5)
        finally:
            reader.feed_eof()
            await asyncio.wait_for(serving, 5)
        self.assertEqual(w.tried, fails + 1)
        self.assertIn(b'"id":%d' % fails, w.written[0])
        gc.collect()  # a task whose exception nobody retrieved reports it when collected
        self.assertEqual(problems, [])


class LoopClosedTest(unittest.TestCase):
    """A sync that finishes after the server's loop has closed: the server is long stopped."""

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def started_sync(self) -> tuple[Server, asyncio.AbstractEventLoop, "concurrent.futures.Future[None]"]:
        s = Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "unit"), 1), KV())
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        f: "concurrent.futures.Future[None]" = concurrent.futures.Future()
        s._loop = loop
        s._running = True  # so a sync handed over is released, not ignored as after a stop
        s._sync_asked = 3  # the sync covers the first three asked for
        s.storage.sync = lambda: f  # type: ignore[method-assign]
        s._start_sync()
        self.assertTrue(s._sync_running)
        return s, loop, f

    def test_a_sync_done_while_the_loop_runs_is_handed_to_it(self) -> None:
        s, loop, f = self.started_sync()
        f.set_result(None)
        loop.run_until_complete(asyncio.sleep(0))
        self.assertFalse(s._sync_running)
        self.assertEqual(s._sync_done, 3)  # released up to the syncs it covers

    def test_a_sync_done_after_the_loop_closed_is_dropped_quietly(self) -> None:
        s, loop, f = self.started_sync()
        loop.close()
        with self.assertNoLogs("concurrent.futures"):  # where a callback's exception would go
            f.set_result(None)
        self.assertTrue(s._sync_running)  # nothing ran it
        self.assertEqual(s._sync_done, 0)


class QueryTest(unittest.TestCase):
    def test_a_state_machine_without_query_refuses_queries(self) -> None:
        with self.assertRaisesRegex(QueryFailed, "this state machine has no query"):
            _query(object(), {"get": "k"})

        class SM:
            def query(self, q: Any) -> Any:
                return ["answer", q]

        self.assertEqual(_query(SM(), 7), b'["answer",7]')


if __name__ == "__main__":
    unittest.main()
