"""What waits for a server that reads slowly or not at all: within the queue's limits, in order, and not lost with the connection."""

import asyncio
import unittest
from typing import Any
from unittest import mock

from raft_kv import transport
from raft_kv.tls import Keys, Reader, Secure
from raft_kv.transport import BUFFERED, Transport, encode, read_frame

from .test_tls import WithCerts
from .test_transport import free_ports, msg, until

MB = 1 << 20


class WaitingTest(WithCerts):
    async def asyncSetUp(self) -> None:
        self.addrs = {i + 1: ("127.0.0.1", p) for i, p in enumerate(free_ports(2))}
        self.got: list[int] = []
        self.reads = asyncio.Event()  # until it is set the other end takes nothing after the hello
        self.connections: list[asyncio.StreamWriter] = []

    async def start(self, tls: bool = False, **kw: Any) -> Transport:
        """Server 1, connected to one in server 2's place that reads when it is told to."""
        two = Keys(self.certs.tls("server/2"), None) if tls else None

        async def accept(plain: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            r: Reader = plain
            self.connections.append(w)
            try:
                if two is not None:
                    r = s = Secure(plain, w, two.peers)
                    await s.handshake()
                await read_frame(r, MB)
                await self.reads.wait()
                while (m := await read_frame(r, 8 * MB)) is not None:
                    self.got.append(m["term"])
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                w.close()

        listener = await asyncio.start_server(accept, *self.addrs[2])
        self.addCleanup(listener.close)
        one = Transport(1, self.addrs, lambda *_: None, on_error=lambda _: None, silence=None, backoff_max=0.05, **kw)
        one.tls = Keys(self.certs.tls("server/1"), None) if tls else None
        await one.start()
        self.addAsyncCleanup(one.stop)
        self.addCleanup(self.reads.set)
        await until(lambda: one.peer(2).connected)
        return one

    def send(self, t: Transport, n: int, size: int) -> int:
        """Sends this one, and says how large it was."""
        m = {**msg(n, 1), "x": "y" * size}
        t.send(2, m)
        return len(encode(m))

    def buffered(self, t: Transport) -> int:
        w = t.peer(2).draining
        return 0 if w is None else w.transport.get_write_buffer_size()

    async def test_all_that_waits_is_within_the_limit(self) -> None:
        for tls in (False, True):
            with self.subTest(tls=tls):
                one = await self.start(tls, queue_bytes=8 * MB)
                for n in range(3):  # each time more than the queue may hold
                    for i in range(12):
                        size = self.send(one, i, MB)
                    await asyncio.sleep(0.1)
                peer = one.peer(2)
                self.assertGreater(peer.queued_bytes, 6 * MB)
                self.assertLessEqual(peer.queued_bytes, 8 * MB)
                self.assertTrue(0 < self.buffered(one) <= 65_536 + size * 1.01, self.buffered(one))  # TLS adds a little to each record
                await one.stop()
                await self.asyncSetUp()

    async def test_none_is_lost_and_the_order_stays(self) -> None:
        for tls in (False, True):
            with self.subTest(tls=tls):
                one = await self.start(tls)
                sizes = [0, 10, BUFFERED - 100, BUFFERED, BUFFERED + 1, 3 * MB, 1, 0] * 6
                for n, size in enumerate(sizes):
                    self.send(one, n, size)
                await asyncio.sleep(0.1)
                self.assertGreater(one.peer(2).queued_bytes, 10 * MB)
                self.reads.set()
                await until(lambda: len(self.got) == len(sizes), 20)
                for n in range(len(sizes), len(sizes) + 2000):  # and on, to one that keeps up
                    self.send(one, n, 0)
                await until(lambda: len(self.got) == len(sizes) + 2000, 20)
                self.assertEqual(self.got, list(range(len(sizes) + 2000)))
                self.assertEqual((one.peer(2).queued_bytes, one.peer(2).dropped, one.peer(2).connects), (0, 0, 1))
                await one.stop()
                await self.asyncSetUp()

    async def test_what_waited_goes_on_the_next_connection(self) -> None:
        one = await self.start()
        for n in range(20):
            self.send(one, n, MB)
        await asyncio.sleep(0.1)
        self.assertGreater(one.peer(2).queued_bytes, 15 * MB)
        one.peer(2).redial("it restarted")
        await until(lambda: len(self.connections) == 2)
        self.reads.set()
        await until(lambda: 19 in self.got, 20)
        first = next(n for n in range(20) if self.got[-(20 - n):] == list(range(n, 20)))
        self.assertLessEqual(first, 8)  # those before it were with the system, or read and not looked at
        self.assertEqual((one.peer(2).dropped, one.peer(2).queued_bytes), (0, 0))

    async def test_the_connection_waits_at_the_same_mark(self) -> None:
        """If drain() returned with more there than is written at, the loop would go round for good and hold everything."""
        for tls in (False, True):
            with self.subTest(tls=tls), mock.patch.object(transport, "BUFFERED", 200_000):  # not what asyncio has by itself
                one = await self.start(tls)
                for n in range(8):
                    self.send(one, n, MB)
                await until(lambda: one.peer(2).draining is not None)
                w = one.peer(2).draining
                assert w is not None
                self.assertEqual(w.transport.get_write_buffer_limits(), (50_000, 200_000))
                await one.stop()
                await self.asyncSetUp()

    async def test_little_waits_for_nobody(self) -> None:
        """What the socket takes at once goes at once, however many messages it is."""
        one = await self.start()
        for n in range(200):
            self.send(one, n, 10)
        await until(lambda: one.peer(2).queued_bytes == 0, 2)
        self.assertEqual((self.buffered(one), len(one.peer(2).queue)), (0, 0))


if __name__ == "__main__":
    unittest.main()
