"""A server on a slow way, whose peer's answers wait behind a large message: the peer is there as long as parts of it come."""

import asyncio
import unittest
from typing import Any
from unittest import mock

from raft_kv.tls import Keys
from raft_kv.transport import Transport, encode, read_frame

from .test_tls import WithCerts
from .test_transport import ask, free_ports, until

MB = 1 << 20


class SlowWay:
    """Forwards connections to `upstream`, no more than `rate` bytes a second, and nothing while `open` is not set. The way back is as it is."""

    def __init__(self, upstream: tuple[str, int], rate: int) -> None:
        self.upstream, self.rate = upstream, rate
        self.open = asyncio.Event()
        self.open.set()
        self.tasks: set[asyncio.Task[Any]] = set()

    async def start(self, port: int) -> None:
        self.server = await asyncio.start_server(self._forward, "127.0.0.1", port, limit=1 << 16)

    async def _forward(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)
        try:
            r2, w2 = await asyncio.open_connection(*self.upstream)
        except OSError:
            w.close()
            return
        try:
            await asyncio.gather(self._copy(r, w2, True), self._copy(r2, w, False))
        finally:
            w.close()
            w2.close()

    async def _copy(self, r: asyncio.StreamReader, w: asyncio.StreamWriter, slow: bool) -> None:
        try:
            while data := await r.read(self.rate // 50):
                if slow:
                    await asyncio.sleep(len(data) / self.rate)
                    await self.open.wait()
                w.write(data)
                await w.drain()
        except OSError:
            pass
        finally:
            w.close()

    async def stop(self) -> None:
        self.server.close()
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


class PartsTest(unittest.IsolatedAsyncioTestCase):
    async def test_each_part_is_told_of_as_it_comes(self) -> None:
        r = asyncio.StreamReader()
        frame = encode({"a": "x" * 1000})
        told = 0

        def some() -> None:
            nonlocal told
            told += 1

        got = asyncio.ensure_future(read_frame(r, MB, some))
        for n, (start, end) in enumerate(((0, 4), (4, 5), (5, 700), (700, len(frame)))):
            self.assertEqual(told, max(0, n - 1))  # the length alone is none
            r.feed_data(frame[start:end])
            await asyncio.sleep(0.01)
        self.assertEqual((await got, told), ({"a": "x" * 1000}, 3))

    async def test_no_more_is_read_than_the_frame(self) -> None:
        r = asyncio.StreamReader()
        r.feed_data(encode([1]) + encode([2]) + encode([3])[:-1])
        r.feed_eof()
        some = mock.Mock()
        self.assertEqual([await read_frame(r, MB, some), await read_frame(r, MB, some)], [[1], [2]])
        with self.assertRaisesRegex(ValueError, "^connection ended inside a frame$"):
            await read_frame(r, MB, some)


class StarvedTest(WithCerts):
    async def asyncSetUp(self) -> None:
        self.got: list[int] = []  # by server 2
        self.answers = 0

    async def start(self, tls: bool, rate: int, silence: float | None = 1.0) -> None:
        """Server 1, which answers at once what server 2 asks, and has a slow way there."""
        a1, a2, slow = free_ports(3)
        h = "127.0.0.1"
        self.way = SlowWay((h, a2), rate)
        await self.way.start(slow)
        self.addAsyncCleanup(self.way.stop)

        def at_one(_: int, m: dict[str, Any]) -> None:
            self.one.send(2, {"type": "RequestVoteReply", "term": m["term"], "voteGranted": False})

        def at_two(_: int, m: dict[str, Any]) -> None:
            if m["type"] == "RequestVoteReply":
                self.answers += 1
            else:
                self.got.append(m["term"])

        self.one = Transport(1, {1: (h, a1), 2: (h, slow)}, at_one, on_error=lambda _: None, silence=None, backoff_max=0.05)
        self.two = Transport(2, {1: (h, a1), 2: (h, a2)}, at_two, on_error=lambda _: None, silence=silence, backoff_max=0.05)
        for t, name in ((self.one, "server/1"), (self.two, "server/2")):
            t.tls = Keys(self.certs.tls(name), None) if tls else None
            await t.start()
            self.addAsyncCleanup(t.stop)
        await until(lambda: self.one.hears(2) and self.two.hears(1))

    async def asks(self, until_: Any, timeout: float = 10) -> None:
        """Server 2 asks again and again, as one that hears no leader does."""
        end = asyncio.get_running_loop().time() + timeout
        while not until_():
            self.assertLess(asyncio.get_running_loop().time(), end)
            self.two.send(1, ask(5, 2))
            await asyncio.sleep(0.02)

    def large(self, n: int, size: int) -> None:
        self.one.send(2, {"type": "AppendEntries", "term": n, "leaderId": 1, "prevLogIndex": 0, "prevLogTerm": 0, "leaderCommit": 0, "round": 0,
                          "entries": [{"term": 1, "command": "y" * size}]})

    async def test_a_large_message_that_comes_slowly_is_no_silence(self) -> None:
        for tls in (False, True):
            with self.subTest(tls=tls):
                self.got.clear()
                await self.start(tls, MB)
                before = self.answers
                began = asyncio.get_running_loop().time()
                self.large(1, 3 * MB)
                await self.asks(lambda: self.got)
                self.assertGreater(asyncio.get_running_loop().time() - began, 2 * 1.0)
                self.assertEqual((self.two.silences, self.one.peer(2).connects), (0, 1))
                await until(lambda: self.answers > before)

    async def test_one_that_stops_inside_a_message_is_silent(self) -> None:
        await self.start(False, MB)
        self.large(1, 3 * MB)
        began = asyncio.get_running_loop().time()
        await self.asks(lambda: asyncio.get_running_loop().time() - began > 1.3)
        self.assertEqual((self.two.silences, self.two.received), (0, 0))
        self.way.open.clear()
        began = asyncio.get_running_loop().time()
        await self.asks(lambda: self.two.silences == 1, 5)
        self.assertGreater(asyncio.get_running_loop().time() - began, 0.5)
        self.way.open.set()
        await until(lambda: self.one.peer(2).connects == 2)  # its connection was closed, which has it dial again
        self.large(2, 1)
        await until(lambda: 2 in self.got)
        self.assertNotIn(1, self.got)

    async def test_a_part_ends_both_counts(self) -> None:
        await self.start(False, 2 * MB, silence=None)  # no watch, which would end one of them itself
        one = self.two.peer(1)
        one.unanswered = one.stuck = 1.0
        self.large(1, 3 * MB)
        await until(lambda: one.unanswered is None)
        self.assertEqual((one.stuck, self.two.received), (None, 0))

    async def test_what_one_peer_sends_says_nothing_of_another(self) -> None:
        await self.start(False, 2 * MB)
        self.two.learn(3, self.two.addresses[1])  # where it is taken in, and nothing is said to it
        await until(lambda: self.two.peer(3).connected)
        began = self.two.peer(3).unanswered = asyncio.get_running_loop().time() + 60
        self.large(1, MB)
        await self.asks(lambda: self.got)
        self.assertEqual(self.two.peer(3).unanswered, began)


if __name__ == "__main__":
    unittest.main()
