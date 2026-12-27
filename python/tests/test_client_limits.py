"""Limits on clients (DECISIONS.md, "Limits on clients"): what one client, or many, may take of a server."""

import asyncio
import gc
import json
import logging
import os
import random
import resource
import shutil
import struct
import tempfile
import tracemalloc
import unittest
from typing import Any
from unittest import mock

from raft_kv import clients
from raft_kv.client import Client
from raft_kv.clients import CLIENT_IN_FLIGHT, ClientLimits, Clients
from raft_kv.errors import BadRequest, BadResult, QueryFailed
from raft_kv.server import Server
from raft_kv.transport import HELLO_VERSION, encode, read_frame

from .dirs import ready
from .test_server import KV, Cluster
from .test_transport import free_ports, until

HELLO = encode({"raft": HELLO_VERSION, "client": True})


class Big(KV):
    """Answers a query of n with n characters, and a command {"big": n} too."""

    def query(self, q: Any) -> Any:
        return "x" * q if type(q) is int else self.d.get(q)

    def apply(self, command: Any) -> Any:
        return "x" * command["big"] if "big" in command else super().apply(command)


class Conn:
    def __init__(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        self.r, self.w = r, w

    async def ask(self, id: Any = 1, query: Any = "a", **more: Any) -> Any:
        self.w.write(encode({"id": id, "op": "query", "query": query, **more}))
        async with asyncio.timeout(10):
            return await read_frame(self.r, 64 << 20)

    async def answer(self) -> Any:
        # Not wait_for: on 3.11 it drops a cancellation that arrives as the answer does, and a task that reads one after another
        # went on for as long as answers came: 353 s in CI.
        async with asyncio.timeout(5):
            return await read_frame(self.r, 1000)

    def gone(self) -> bool:
        """Whether the server has closed it. at_eof() alone misses a close that came as a reset, or that a write
        met first: the reader is then given the exception, and never an end. A plain close is not seen while answers are unread."""
        return self.r.at_eof() or self.r.exception() is not None

    async def closed(self, timeout: float = 5) -> bool:
        try:
            while await asyncio.wait_for(self.r.read(65536), timeout):
                pass
            return True
        except ConnectionError:
            return True
        except TimeoutError:
            return False


class LimitsTest(unittest.TestCase):
    def test_what_is_left_out_is_filled_in(self) -> None:
        for files, want in ((256, 128), (100_000, 1024), (1, 1), (resource.RLIM_INFINITY, 1024)):
            with self.subTest(files=files), mock.patch("resource.getrlimit", return_value=(files, files)):
                self.assertEqual(ClientLimits().resolved(512 << 10), (want, (3 * 512 + 64) << 10, 64 << 20))
        self.assertEqual(ClientLimits(connections=7, frame_bytes=9).resolved(512 << 10), (7, 9, 64 << 20))
        self.assertEqual(ClientLimits(buffered_bytes=1000).resolved(512 << 10)[1:], (333, 1000))
        self.assertEqual(ClientLimits().resolved(32 << 20)[1:], ((96 << 20) + (64 << 10), 3 * ((96 << 20) + (64 << 10))))  # large commands
        self.assertEqual(ClientLimits(frame_bytes=30 << 20).resolved(10)[1:], (30 << 20, 90 << 20))
        self.assertEqual(ClientLimits(frame_bytes=11, buffered_bytes=33).resolved(10)[1:], (11, 33))

    def test_limits_that_cannot_work_are_refused(self) -> None:
        for name in ("connections", "buffered_bytes", "requests", "frame_bytes"):
            for v in (0, -1, 1.5, True, "9"):
                with self.subTest(name=name, v=v), self.assertRaisesRegex(ValueError, f"client_limits: {name} must be a whole number from 1"):
                    ClientLimits(**{name: v}).resolved(10)  # type: ignore[arg-type]
        for name in ("frame_timeout", "idle_timeout"):
            for s in (0, -1, float("inf"), float("nan"), True, "9"):
                with self.subTest(name=name, v=s), self.assertRaisesRegex(ValueError, f"client_limits: {name} must be a positive number"):
                    ClientLimits(**{name: s}).resolved(10)  # type: ignore[arg-type]
        with self.assertRaisesRegex(ValueError, "a frame of frame_bytes, 11, does not fit a third of buffered_bytes, 32"):
            ClientLimits(frame_bytes=11, buffered_bytes=32).resolved(10)


class ClientLimitsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.conns: list[Conn] = []

        async def close() -> None:
            for c in self.conns:
                c.w.transport.abort()

        self.addAsyncCleanup(close)

    async def server(self, own_port: bool = True, **limits: Any) -> Server:
        a, b = free_ports(2)
        self.port = b if own_port else a
        s = Server(1, {1: ("127.0.0.1", a)}, ready(os.path.join(self.root, "1"), 1), Big(), sync_mode="fsync",
                   client_addresses={1: ("127.0.0.1", b)} if own_port else None, client_limits=ClientLimits(**limits))
        await s.start()
        self.addAsyncCleanup(s.stop)
        s._set_timer("election", 0)
        await until(lambda: s.view().role == "leader")
        await s.propose({"k": "a", "v": 7})
        return s

    async def conn(self, hello: bytes = HELLO) -> Conn:
        c = Conn(*await asyncio.open_connection("127.0.0.1", self.port))
        self.conns.append(c)
        c.w.write(hello)
        return c

    def held(self, s: Server) -> tuple[int, int, int]:
        """What is counted, by the whole and by its parts, and the turns left."""
        return s.clients.held, sum(c.held for c in s.clients._open.values()), s.clients._turns._value

    async def test_a_full_server_closes_the_client_idle_longest_for_a_new_one(self) -> None:
        for own_port in (True, False):  # on a port shared with the peers a client counts from its hello
            with self.subTest(own_port=own_port):
                self.root = os.path.join(self.root, str(own_port))
                s = await self.server(own_port, connections=3)
                cs = [await self.conn() for _ in range(3)]
                for c in cs:
                    self.assertEqual((await c.ask())["ok"], 7)
                await cs[0].ask()  # so the second has been idle longest
                new = await self.conn()
                self.assertEqual((await new.ask())["ok"], 7)
                self.assertTrue(await cs[1].closed())
                for c in (cs[0], cs[2]):
                    self.assertEqual((await c.ask())["ok"], 7)
                self.assertEqual((len(s.clients), dict(s.clients.refused)), (3, {"connections": 1}))
                await s.stop()

    async def test_with_a_request_of_each_being_worked_on_the_new_one_is_refused(self) -> None:
        for own_port in (True, False):
            with self.subTest(own_port=own_port):
                self.root = os.path.join(self.root, str(own_port))
                s = await self.server(own_port, connections=2)
                gate = asyncio.Event()

                async def wait(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
                    await gate.wait()
                    return {"id": req["id"], "ok": "late"}

                s.clients.answer = wait
                asked = [await self.conn(HELLO + encode({"id": 5})) for _ in range(2)]
                await until(lambda: [c.working for c in s.clients._open.values()] == [1, 1])
                self.assertTrue(await (await self.conn()).closed())
                gate.set()
                for c in asked:
                    self.assertEqual(await c.answer(), {"id": 5, "ok": "late"})
                self.assertEqual((len(s.clients), dict(s.clients.refused)), (2, {"connections": 1}))
                await s.stop()

    async def test_which_client_is_closed_for_a_new_one(self) -> None:
        # Those that never asked, however new, before any that did; then one long in a frame, the idle, and one just in a frame.
        now, w = 100.0, mock.Mock()
        conns = {}
        for name, last, asked, began in (("just begun", 10, True, 99.5), ("newer idle", 60, True, None), ("half a frame", 90, False, 90.0),
                                         ("idle", 50, True, None), ("slow", 95, True, 98.5), ("slower", 96, True, 97.0), ("silent", 80, False, None)):
            c = conns[name] = clients._Conn(w, last)
            c.asked, c.began = asked, began
        self.assertEqual(sorted(conns, key=lambda n: Clients._worth(conns[n], now)),
                         ["silent", "half a frame", "slower", "slow", "idle", "newer idle", "just begun"])

    async def test_half_sent_frames_from_everywhere_do_not_push_out_a_client_that_asks(self) -> None:
        s = await self.server(connections=20)
        good = await self.conn()
        self.assertEqual((await good.ask())["ok"], 7)
        for _ in range(5):
            for _ in range(20):
                await self.conn(HELLO + struct.pack(">I", 100) + b"{")
            self.assertEqual((await good.ask())["ok"], 7)
            self.assertEqual((await (await self.conn()).ask())["ok"], 7)
        self.assertGreater(s.clients.refused["connections"], 50)

    async def test_on_the_peers_port_the_oldest_connections_that_say_nothing_are_closed(self) -> None:
        s = await self.server(own_port=False, connections=64)
        self.assertEqual(s.transport.max_unsaid, 16)
        s.transport.connect_timeout = 30
        silent = [await self.conn(b"") for _ in range(20)]
        for c in silent[:4]:
            self.assertTrue(await c.closed())
        self.assertFalse(any(c.gone() for c in silent[4:]))
        self.assertEqual((await (await self.conn()).ask())["ok"], 7)  # one more, that speaks
        self.assertTrue(await silent[4].closed())
        self.assertEqual(len(s.transport._unsaid), 15)
        for c in silent:
            c.w.transport.abort()
        await until(lambda: s.transport._unsaid == {})

    async def test_on_a_client_port_one_that_says_nothing_counts(self) -> None:
        s = await self.server(connections=2)
        s.transport.connect_timeout = 30
        silent = [await self.conn(b"") for _ in range(2)]
        await until(lambda: len(s.clients) == 2)
        self.assertEqual((await (await self.conn()).ask())["ok"], 7)
        self.assertTrue(await silent[0].closed())
        self.assertFalse(silent[1].gone())

    async def test_a_closed_connection_leaves_nothing_behind(self) -> None:
        s = await self.server()
        for hello in (HELLO, HELLO + b"\0\0", HELLO + b"\0\0\0\x09{", HELLO + b"\0\0\0\0", encode({"raft": HELLO_VERSION, "from": 1}),
                      HELLO + encode({"id": 1, "op": "query", "query": 9, "timeout": 5}), HELLO + struct.pack(">I", 1 << 30) + b"x"):
            c = await self.conn(hello)
            await asyncio.sleep(0.05)
            c.w.close()
        await until(lambda: len(s.clients) == 0)
        await until(lambda: self.held(s) == (0, 0, s.clients.limits.requests))
        self.assertIsNone(s.clients._timer)
        self.assertEqual(s.clients._going, {})

    async def test_past_the_bytes_held_the_client_held_most_for_is_closed(self) -> None:
        s = await self.server(buffered_bytes=300_000, frame_bytes=100_000)
        big = await self.conn(HELLO + struct.pack(">I", 100_000) + b" " * 99_000)
        small = await self.conn(HELLO + struct.pack(">I", 100_000) + b" " * 50_000)
        another = await self.conn(HELLO + struct.pack(">I", 100_000) + b" " * 90_000)
        await until(lambda: s.clients.held == 239_000)
        good = await self.conn()
        self.assertEqual((await good.ask())["ok"], 7)
        other = await self.conn(HELLO + struct.pack(">I", 100_000) + b" " * 90_000)
        self.assertTrue(await big.closed())
        await until(lambda: self.held(s)[:2] == (230_000, 230_000))
        self.assertEqual((await good.ask())["ok"], 7)
        self.assertFalse(small.gone() or other.gone() or another.gone())
        self.assertEqual(dict(s.clients.refused), {"buffered_bytes": 1})

    async def test_the_one_closed_for_its_bytes_can_be_the_one_that_sent_them(self) -> None:
        s = await self.server(buffered_bytes=300_000, frame_bytes=100_000)
        for _ in range(3):
            await self.conn(HELLO + struct.pack(">I", 100_000) + b" " * 70_000)
        await until(lambda: s.clients.held == 210_000)
        c = await self.conn(HELLO + struct.pack(">I", 100_000) + b" " * 99_000)
        self.assertTrue(await c.closed())
        await until(lambda: self.held(s)[:2] == (210_000, 210_000))
        self.assertEqual(s.clients._going, {})

    async def test_what_a_closed_client_sent_or_was_owed_is_let_go_at_once(self) -> None:
        # Not when Python next collects cycles: a cancelled task is in one with its frames, so with all they hold.
        n = 400_000
        frame = struct.pack(">I", n) + b" " * (n - 50) + encode({"id": 1, "op": "x", "pad": "y" * 18})[4:].rjust(50)
        self.assertEqual(len(frame), n + 4)
        text = encode({"id": 1, "query": "z" * n})

        async def waits(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            await asyncio.sleep(60)
            raise AssertionError

        async def large(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            return {"id": 1, "ok": "z" * (30 * n)}

        for what, sent, answer in (("half a frame", frame[:-9], waits), ("a request being answered", text, waits),
                                   ("requests waiting for their turn", text * 2, waits), ("an answer", encode({"id": 1}), large)):
            with self.subTest(what=what):
                self.root = os.path.join(self.root, "x")
                s = await self.server(buffered_bytes=100 * n, frame_bytes=2 * n, requests=30)
                s.clients.answer = answer
                gc.collect()
                gc.disable()
                tracemalloc.start()
                try:
                    for _ in range(3):
                        for _ in range(10):
                            c = await self.conn(HELLO + sent)
                            c.r._transport.pause_reading()  # type: ignore[attr-defined]
                        await until(lambda: s.clients.held > 9 * n or bool(s.clients.refused))
                        await asyncio.sleep(0.1)
                        for x in list(s.clients._open.values()):
                            s.clients._drop(x, "x", "x")
                        await until(lambda: not s.clients._going)
                        await asyncio.sleep(0.05)
                    left = tracemalloc.get_traced_memory()[0]
                finally:
                    tracemalloc.stop()
                    gc.enable()
                self.assertLess(left, 5 * n)
                await s.stop()

    async def test_a_request_counts_for_what_it_takes_parsed(self) -> None:
        self.assertEqual([clients._grows(t) for t in (b'"abc"', b"[]", b"[1,2]", b'{"a":{}}')], [0, 64, 128, 480])
        self.assertEqual([clients._grows(t.encode()) for t in ('"é"', '"漢"', '"😀"', '"\\ud83d\\ude00"')], [4, 5, 18, 42])
        s = await self.server(buffered_bytes=3 << 20, frame_bytes=100_000)
        gate = asyncio.Event()

        async def wait(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            await gate.wait()
            return {"id": req["id"], "ok": None}

        s.clients.answer = wait
        c = await self.conn()
        frame = encode({"id": 1, "query": [[]] * 1000})
        c.w.write(frame)
        n = len(frame) - 4
        await until(lambda: s.clients.held == n + clients._grows(frame[4:]) > 128_000)
        many = encode({"id": 2, "query": [[]] * 20_000})  # over a third of all by itself: counted as a third
        d = await self.conn(HELLO + many)
        await until(lambda: s.clients.held > 500_000)
        self.assertEqual(s.clients.held, n + clients._grows(frame[4:]) + (1 << 20))
        gate.set()
        self.assertEqual(await d.answer(), {"id": 2, "ok": None})
        await until(lambda: self.held(s) == (0, 0, s.clients.limits.requests))

    async def test_a_large_request_is_parsed_once_those_closed_for_it_have_let_go(self) -> None:
        s = await self.server(buffered_bytes=1 << 20, frame_bytes=100_000)
        parsed: list[int] = []
        real = json.loads

        def loads(text: Any) -> Any:
            if len(text) > 50_000:
                parsed.append(len(s.clients._going))
            return real(text)

        async def wait(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            await asyncio.sleep(0.2)
            return {"id": req["id"], "ok": None}

        s.clients.answer = wait
        many = encode({"id": 2, "query": [[]] * 20_000})
        cs = [await self.conn() for _ in range(6)]
        await until(lambda: len(s.clients) == 6)
        with mock.patch("json.loads", loads):
            for c in cs:
                c.w.write(many)
            await until(lambda: s.clients.refused["buffered_bytes"] >= 3 and len(parsed) > 0)
            await until(lambda: self.held(s)[0] == 0)
        self.assertEqual(set(parsed), {0})

    async def test_a_request_over_the_frame_limit_is_read_past_and_refused_by_name(self) -> None:
        s = await self.server(frame_bytes=1000)
        c = await self.conn()
        most: list[int] = []
        hold = s.clients._hold

        def held(x: Any, n: int) -> None:
            hold(x, n)
            most.append(s.clients.held)

        with mock.patch.object(s.clients, "_hold", held):
            c.w.write(struct.pack(">I", 3_000_000) + b" " * 3_000_000)
            self.assertEqual(await c.answer(), {
                "id": None, "error": "BadRequest", "limit": 1000, "message": "a request of 3000000 bytes; this server takes 1000"})
        self.assertLess(max(most), 1000)
        self.assertEqual((await c.ask())["ok"], 7)  # and the connection goes on
        exact = encode({"id": 3, "op": "query", "query": "a", "timeout": 5})
        pad = b" " * (1000 - (len(exact) - 4))
        c.w.write(struct.pack(">I", 1000) + exact[4:] + pad)
        self.assertEqual((await c.answer())["id"], 3)
        c.w.write(struct.pack(">I", 1001) + exact[4:] + pad + b" ")
        self.assertIsNone((await c.answer())["id"])
        self.assertEqual(s.clients.refused["frame_bytes"], 2)

    async def test_the_client_raises_for_its_request_over_the_limit_alone(self) -> None:
        s = await self.server(frame_bytes=2000)
        async with Client([("127.0.0.1", self.port)]) as cl:
            await cl.call({"k": "a", "v": 7})  # so its session is open
            before = cl.attempts
            real, gate = s.clients.answer, asyncio.Event()

            async def later(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
                await gate.wait()
                return await real(req, room, who)

            s.clients.answer = later
            small = [asyncio.create_task(cl.query("a")) for _ in range(5)]
            await until(lambda: [c.working for c in s.clients._open.values()] == [5])
            with self.assertRaisesRegex(BadRequest, "this server takes 2000"):
                await cl.call({"k": "b", "v": "x" * 5000}, timeout=5)
            self.assertFalse(any(t.done() for t in small))
            gate.set()
            self.assertEqual(await asyncio.gather(*small), [7] * 5)
            self.assertEqual(cl.attempts - before, 6)  # none was sent again
            self.assertEqual(await cl.call({"k": "b", "v": 1}), None)
            [c] = cl._conns.values()
            self.assertEqual((c.pending, c.sizes), ({}, {}))
        self.assertEqual(s.clients.refused["frame_bytes"], 1)
        self.assertIsNone(await s.propose({"k": "z", "v": 1}))

    async def test_a_frame_begun_and_not_finished_in_time_is_dropped_and_an_idle_client_is_not(self) -> None:
        s = await self.server(frame_timeout=0.4)
        idle, late = await self.conn(), await self.conn()
        skipped = await self.conn(HELLO + struct.pack(">I", 1 << 30) + b"x")  # one too large to hold has no longer
        self.assertEqual((await idle.ask())["ok"], 7)
        late.w.write(struct.pack(">I", 1000) + b"{")
        t = asyncio.get_running_loop().time()
        while not late.gone():  # a byte now and then does not help
            self.assertLess(asyncio.get_running_loop().time() - t, 3)
            late.w.write(b" ")
            await asyncio.sleep(0.05)
        self.assertTrue(await skipped.closed())
        self.assertTrue(0.3 < asyncio.get_running_loop().time() - t < 3)
        self.assertEqual((await idle.ask())["ok"], 7)
        self.assertEqual(dict(s.clients.refused), {"frame_timeout": 2})

    async def test_an_idle_client_is_closed_and_one_waiting_for_its_answer_is_not(self) -> None:
        s = await self.server(idle_timeout=0.4)
        real = s.clients.answer

        async def slow(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            await asyncio.sleep(1.2)
            return await real(req, room, who)

        s.clients.answer = slow
        idle, waits = await self.conn(), await self.conn()
        half = await self.conn(HELLO + b"\0\0")  # a header begun says nothing yet
        self.assertEqual((await waits.ask())["ok"], 7)
        await asyncio.sleep(0.25)  # idle from its answer, not from its question
        self.assertFalse(waits.gone())
        self.assertTrue(await idle.closed())
        self.assertTrue(await half.closed())
        self.assertEqual(dict(s.clients.refused), {"idle_timeout": 2})

    async def test_a_client_that_reads_no_answers_is_closed_and_a_slow_reader_is_not(self) -> None:
        s = await self.server(frame_timeout=0.6)
        # Three are less than buffered_bytes. And of what the one that stops leaves, macOS itself takes up to 8 MB: if that is all, the server waits for nothing.
        n = 20 << 20
        none, slow, stops = await self.conn(), await self.conn(), await self.conn()
        for c in (none, slow, stops):
            c.w.write(encode({"id": 1, "op": "query", "query": n, "timeout": 5}))
        none.r._transport.pause_reading()  # type: ignore[attr-defined]
        await until(lambda: s.clients.held >= 3 * n)
        writers = list(s.clients._open)
        self.assertEqual(len(writers), 3)
        await stops.r.readexactly(4 << 20)  # the system takes as much again, so the server saw it read
        stops.r._transport.pause_reading()  # type: ignore[attr-defined]
        got = 0
        t = asyncio.get_running_loop().time()
        while got < n:
            piece = await asyncio.wait_for(slow.r.read(1 << 20), 5)
            self.assertTrue(piece)
            got += len(piece)
            await asyncio.sleep(0.05)
        self.assertGreater(asyncio.get_running_loop().time() - t, 0.7)  # longer than the limit, but always moving
        await until(lambda: len(s.clients) == 1)
        self.assertEqual(dict(s.clients.refused), {"unread": 2})  # one that read some and stopped is closed too
        self.assertEqual([w.transport.get_write_buffer_size() for w in writers], [0, 0, 0])  # what it was owed is let go
        await until(lambda: self.held(s) == (0, 0, s.clients.limits.requests))

    async def test_a_client_reading_is_not_taken_for_one_that_is_not_whatever_it_is_sent(self) -> None:
        # An error is written after an answer still being read: what is left is still going down.
        s = await self.server(frame_timeout=0.6, frame_bytes=1000)
        n = 8 << 20
        c = await self.conn(HELLO + encode({"id": 1, "op": "query", "query": n, "timeout": 5}))
        await until(lambda: s.clients.held >= n)
        c.w.write(struct.pack(">I", 2000) + b" " * 2000)
        await until(lambda: s.clients.refused["frame_bytes"] == 1)
        got = 0
        while got < n:
            got += len(await asyncio.wait_for(c.r.readexactly(min(n - got, 1 << 18)), 5))
            await asyncio.sleep(0.05)
        self.assertEqual(dict(s.clients.refused), {"frame_bytes": 1})

    async def test_what_is_written_after_more_is_timed_from_all_that_is_left(self) -> None:
        s = await self.server(frame_timeout=30)

        class Writer:
            left = 5000

            def __init__(self) -> None:
                self.transport = self

            def write(self, data: bytes) -> None:
                self.left += len(data)

            def get_write_buffer_size(self) -> int:
                return self.left

            def abort(self) -> None:
                pass

            async def drain(self) -> None:
                await asyncio.sleep(60)

        w: Any = Writer()
        self.assertTrue(s.clients.enter(w))
        c = s.clients._open[w]
        writing = asyncio.create_task(s.clients._write(c, b"x" * 100))
        await until(lambda: c.stuck is not None)
        assert c.stuck is not None
        self.assertEqual(c.stuck[1], 5100)
        began = c.stuck[0]
        w.left = 5050  # still more than the new one
        s.clients._sweep()
        self.assertEqual(c.stuck[1], 5050)
        self.assertGreater(c.stuck[0], began)
        writing.cancel()
        await asyncio.gather(writing, return_exceptions=True)
        s.clients.leave(w)

    async def test_a_client_that_ends_its_side_and_reads_nothing_leaves_nothing(self) -> None:
        s = await self.server()
        c = await self.conn(HELLO + encode({"id": 1, "op": "query", "query": 12 << 20, "timeout": 5}))
        c.r._transport.pause_reading()  # type: ignore[attr-defined]
        await until(lambda: s.clients.held > 1 << 20)
        [w] = s.clients._open
        c.w.write_eof()
        await until(lambda: len(s.clients) == 0)
        await until(lambda: w.transport.get_write_buffer_size() == 0, timeout=2)
        self.assertEqual(self.held(s), (0, 0, s.clients.limits.requests))

    async def test_a_client_that_reads_nothing_does_not_hold_up_a_stop(self) -> None:
        s = await self.server()
        c = await self.conn(HELLO + encode({"id": 1, "op": "query", "query": 12 << 20, "timeout": 5}))
        c.r._transport.pause_reading()  # type: ignore[attr-defined]
        await until(lambda: s.clients.held > 1 << 20)
        await asyncio.wait_for(s.stop(), 5)

    async def test_answers_nobody_reads_take_no_turns_from_others(self) -> None:
        s = await self.server(requests=4)
        for _ in range(2):
            c = await self.conn(HELLO + b"".join(encode({"id": i, "op": "query", "query": 4 << 20, "timeout": 5}) for i in range(20)))
            c.r._transport.pause_reading()  # type: ignore[attr-defined]
        await until(lambda: len(s.clients) == 2 and all(x.stuck for x in s.clients._open.values()))
        good = await self.conn()
        t = asyncio.get_running_loop().time()
        for _ in range(20):
            self.assertEqual((await good.ask())["ok"], 7)
        self.assertLess(asyncio.get_running_loop().time() - t, 2)
        self.assertEqual(len(s.clients), 3)  # and they are still there

    async def test_one_client_has_many_large_answers_and_is_never_closed_for_them(self) -> None:
        s = await self.server(buffered_bytes=6_000_000)
        ran = [0]
        most = [0]
        sm: Any = s.state_machine
        real = sm.query

        def query(q: Any) -> Any:
            ran[0] += 1
            most[0] = max(most[0], s.clients.held)
            return real(q)

        sm.query = query
        async with Client([("127.0.0.1", self.port)], attempt_timeout=20) as cl:
            got = await asyncio.gather(*[cl.query(900_000, timeout=20) for _ in range(30)])
            self.assertEqual([len(x) for x in got], [900_000] * 30)
            self.assertEqual(cl.attempts, 30)
        self.assertEqual(dict(s.clients.refused), {})
        self.assertLessEqual(most[0], 2_100_000)  # a third, and the little the requests take
        self.assertTrue(30 < ran[0] <= 60, ran[0])  # those that did not fit were worked out again, once each
        await until(lambda: self.held(s) == (0, 0, s.clients.limits.requests))

    async def test_results_that_do_not_fit_are_let_go_at_once(self) -> None:
        s = await self.server(buffered_bytes=6_000_000)
        c = await self.conn()
        c.r._transport.pause_reading()  # type: ignore[attr-defined]
        gc.collect()
        gc.disable()
        tracemalloc.start()
        try:
            c.w.write(b"".join(encode({"id": i, "op": "query", "query": 1_500_000, "timeout": 5}) for i in range(60)))
            await until(lambda: s.clients.held > 1_000_000)
            await asyncio.sleep(0.3)
            self.assertLess(tracemalloc.get_traced_memory()[1], 15_000_000)  # of 90 MB
        finally:
            tracemalloc.stop()
            gc.enable()

    async def test_one_client_s_large_requests_wait_for_each_other(self) -> None:
        s = await self.server(buffered_bytes=300_000, frame_bytes=90_000)
        most = [0]

        async def answer(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            most[0] = max(most[0], s.clients.held)
            await asyncio.sleep(0.01)
            return {"id": req["id"], "ok": None}

        s.clients.answer = answer
        c = await self.conn()
        plain = [encode({"id": i, "q": "x" * 60_000}) for i in range(10)]
        grown = [encode({"id": i, "q": [[]] * 700}) for i in range(10, 20)]  # 2 KB each, 90 KB with what they take parsed
        c.w.write(b"".join(plain + grown))
        self.assertEqual([(await c.answer())["id"] for _ in range(20)], list(range(20)))
        self.assertLessEqual(most[0], 100_000)
        self.assertEqual(dict(s.clients.refused), {})

    async def test_accounts_balance_whatever_clients_do(self) -> None:
        rnd = random.Random(7)
        s = await self.server(connections=8, buffered_bytes=600_000, frame_bytes=150_000, requests=5, frame_timeout=0.3, idle_timeout=0.4)
        real, loop = s.clients.answer, asyncio.get_running_loop()
        loop.set_exception_handler(lambda *_: None)  # those raised below

        async def answer(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            x = rnd.random()
            if x < 0.1:
                raise RuntimeError("x")
            if x < 0.2:
                return {"id": 1, "ok": {1, 2}}  # not JSON
            if x < 0.3:
                await asyncio.sleep(rnd.random() * 0.1)
            return await real(req, room, who)

        s.clients.answer = answer
        end = loop.time() + 3
        kinds = [encode({"id": 1, "op": "query", "query": q, "timeout": 5}) for q in ("a", 50_000, 150_000, 300_000)]
        kinds += [encode({"id": 1, "q": [[]] * 4000}), struct.pack(">I", 200_000) + b" " * 200_000, b"\0\0\0\x05{", b"\0\0\0\0"]

        async def one() -> None:
            while loop.time() < end:
                c = await self.conn(HELLO + b"".join(rnd.choice(kinds) for _ in range(rnd.randrange(20))))
                if rnd.random() < 0.4:
                    c.r._transport.pause_reading()  # type: ignore[attr-defined]
                await asyncio.sleep(rnd.random() * 0.3)
                c.w.transport.abort() if rnd.random() < 0.7 else c.w.close()

        async def watch() -> None:
            while loop.time() < end:
                open_ = list(s.clients._open.values())
                self.assertEqual(s.clients.held, sum(c.held for c in open_))
                self.assertGreaterEqual(min([0, *[min(c.held, c.asks, c.owes, c.working) for c in open_]]), 0)
                if open_ and rnd.random() < 0.02:
                    s.clients._drop(rnd.choice(open_), "x", "x")
                await asyncio.sleep(0.001)

        await asyncio.gather(watch(), *[one() for _ in range(15)])
        await until(lambda: len(s.clients) == 0)
        self.assertEqual(self.held(s), (0, 0, 5))
        self.assertEqual(s.clients._going, {})
        self.assertGreater(s.clients.refused["x"], 0)

    async def test_an_answer_too_large_to_hold_is_an_error(self) -> None:
        await self.server(buffered_bytes=300_000, frame_bytes=1000)
        async with Client([("127.0.0.1", self.port)]) as cl:
            self.assertEqual(len(await cl.query(90_000)), 90_000)
            with self.assertRaisesRegex(QueryFailed, "an answer of 100.* bytes; this server sends a client 100000 at most"):
                await cl.query(100_000)
            with self.assertRaisesRegex(BadResult, "an answer of 100"):  # it was applied
                await cl.call({"big": 100_000})
            self.assertEqual(await cl.query("a"), 7)

    async def test_each_connection_has_its_turn_however_many_requests_another_sent(self) -> None:
        s = await self.server(requests=4)
        order: list[int] = []
        most = [0]
        now = [0]

        async def answer(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            now[0] += 1
            most[0] = max(most[0], now[0])
            await asyncio.sleep(0.01)
            now[0] -= 1
            order.append(req["id"])
            return {"id": req["id"], "ok": None}

        s.clients.answer = answer
        flood = await self.conn(HELLO + b"".join(encode({"id": 0}) for _ in range(200)))
        await until(lambda: len(order) >= 4)
        good = await self.conn()
        begun = len(order)
        good.w.write(encode({"id": 9}))
        self.assertEqual((await good.answer())["id"], 9)
        self.assertLess(order.index(9) - begun, 30)
        self.assertLess(len(order), 100)
        await until(lambda: len(order) == 201)
        self.assertEqual(most[0], 4)
        self.assertEqual((len(s.clients), dict(s.clients.refused)), (2, {}))  # asked of the server: flood's answers are unread
        await until(lambda: self.held(s) == (0, 0, 4))

    async def test_one_connection_has_no_more_than_its_own_share_at_once(self) -> None:
        s = await self.server(requests=1000)
        gate, begun = asyncio.Event(), [0]

        async def answer(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            begun[0] += 1
            await gate.wait()
            return {"id": req["id"], "ok": None}

        s.clients.answer = answer
        await self.conn(HELLO + b"".join(encode({"id": i}) for i in range(CLIENT_IN_FLIGHT + 50)))
        await until(lambda: begun[0] == CLIENT_IN_FLIGHT)
        await asyncio.sleep(0.1)
        self.assertEqual(begun[0], CLIENT_IN_FLIGHT)
        gate.set()
        await until(lambda: begun[0] == CLIENT_IN_FLIGHT + 50)

    async def test_requests_cut_off_before_they_begin_give_back_their_turns(self) -> None:
        # A task cancelled before it first runs never reaches its own finally.
        s = await self.server(requests=4)
        for _ in range(5):
            c = await self.conn(HELLO + b"".join(encode({"id": i, "op": "query", "query": "a"}) for i in range(300)))
            await until(lambda: any(x.working for x in s.clients._open.values()))
            for x in list(s.clients._open.values()):
                s.clients._drop(x, "x", "x")
            self.assertTrue(await c.closed())
        await until(lambda: self.held(s) == (0, 0, 4))
        self.assertEqual((await (await self.conn()).ask())["ok"], 7)

    async def test_a_closed_client_holds_nothing_more_and_waits_for_no_turn(self) -> None:
        s = await self.server(requests=1)
        gate = asyncio.Event()

        async def answer(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
            await gate.wait()
            return {"id": req["id"], "ok": None}

        s.clients.answer = answer
        first = await self.conn(HELLO + encode({"id": 1}))
        await until(lambda: s.clients._turns.locked())
        await self.conn(HELLO + encode({"id": 2}))
        await until(lambda: [c.working for c in s.clients._open.values()] == [1, 1])
        waits = list(s.clients._open.values())[1]
        s.clients._drop(waits, "x", "x")
        before = s.clients.held
        with self.assertRaises(clients.Dropped):  # an answer of its own, ready as it is closed
            s.clients._hold(waits, 5)
        self.assertEqual((s.clients.held, waits.held), (before, 0))
        await until(lambda: s.clients._going == {}, timeout=2)
        gate.set()
        self.assertEqual((await first.answer())["id"], 1)
        await until(lambda: self.held(s) == (0, 0, 1))

    async def test_an_id_that_utf_8_cannot_hold_is_sent_back_escaped(self) -> None:
        await self.server()
        c = await self.conn(HELLO + encode({"id": "\ud800", "op": "register"}, ascii=True))
        self.assertEqual(await c.answer(), {"id": "\ud800", "error": "BadRequest", "message": "a request is an object with an integer id"})

    async def test_each_limit_is_logged_once_in_a_while(self) -> None:
        with self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            s = await self.server(connections=1, frame_bytes=100)
            for _ in range(4):
                c = await self.conn()
                c.w.write(struct.pack(">I", 200) + b" " * 200)
                self.assertIsNone((await c.answer())["id"])
        said = [r.getMessage() for r in logs.records if "client_limits" in r.getMessage()]
        self.assertEqual(said, ["server 1: refused a client's request of 200 bytes: over 100 (client_limits: frame_bytes)",
                                "server 1: closed a client for a new one: 1 are connected (client_limits: connections)"])
        self.assertEqual(dict(s.clients.refused), {"frame_bytes": 4, "connections": 3})

    async def test_a_cluster_under_every_attack_at_once_goes_on_replicating_and_answering(self) -> None:
        c = Cluster([1, 2, 3], os.path.join(self.root, "c"))
        front = {i: ("127.0.0.1", p) for i, p in zip(c.ids, free_ports(3))}
        lim = ClientLimits(connections=20, buffered_bytes=3 << 20, frame_bytes=1 << 20, requests=16, frame_timeout=1, idle_timeout=5)
        c.server_options = {"client_addresses": front, "client_limits": lim}
        for i in c.ids:
            await c.start(i)

        async def stop() -> None:
            for i in list(c.servers):
                await c.stop(i)

        self.addAsyncCleanup(stop)
        one = c.servers[1]
        while one.view().role != "leader":
            one._set_timer("election", 0)
            await asyncio.sleep(0.1)
        term = one.view().term
        self.port = front[1][1]
        stopping = False

        async def attack(k: int) -> None:
            while not stopping:
                try:
                    a = await self.conn()
                    if k % 3 == 0:
                        a.w.write(struct.pack(">I", 1 << 20) + b" " * 900_000)
                    elif k % 3 == 1:
                        a.w.write(b"".join(encode({"id": i, "op": "query", "query": "a"}) for i in range(100)))
                    await asyncio.sleep(0.2)
                    a.w.transport.abort()
                except OSError:
                    await asyncio.sleep(0.01)

        attacks = [asyncio.create_task(attack(k)) for k in range(30)]
        try:
            async with Client(list(front.values())) as cl:
                for v in range(40):
                    await cl.call({"k": "g", "v": v}, timeout=10)
        finally:
            stopping = True
            await asyncio.gather(*attacks)
        self.assertEqual((one.view().role, one.view().term), ("leader", term))
        await until(lambda: all(s.state_machine.d == {"g": 39} for s in c.servers.values()))  # type: ignore[attr-defined]
        self.assertGreater(one.clients.refused["connections"], 0)
        self.assertGreater(one.clients.refused["buffered_bytes"], 0)
        await until(lambda: one.clients.held == 0 and one.clients._turns._value == 16)


if __name__ == "__main__":
    unittest.main()
