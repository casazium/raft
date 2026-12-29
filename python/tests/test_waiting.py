"""What waits for a server that reads slowly or not at all: within the queue's limits, in order, and not lost with the connection."""

import asyncio
import time
import unittest
from typing import Any
from unittest import mock

from raft_kv import transport
from raft_kv.tls import Keys, Reader, Secure
from raft_kv.transport import BUFFERED, Transport, encode, read_frame

from .test_tls import WithCerts
from .test_transport import ask, free_ports, msg, until

MB = 1 << 20


class WithSlowPeer(WithCerts):
    async def asyncSetUp(self) -> None:
        self.addrs = {i + 1: ("127.0.0.1", p) for i, p in enumerate(free_ports(2))}
        self.got: list[int] = []
        self.reads = asyncio.Event()  # until it is set the other end takes nothing after the hello
        self.connections: list[asyncio.StreamWriter] = []
        self.rate = 0  # bytes a second that it takes all the same, and does not look at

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
                while self.rate:
                    if not await r.read(self.rate // 50):
                        return
                    await asyncio.sleep(0.02)
                await self.reads.wait()
                while (m := await read_frame(r, 8 * MB)) is not None:
                    self.got.append(m["term"])
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                w.close()

        listener = await asyncio.start_server(accept, *self.addrs[2])
        self.addCleanup(listener.close)
        one = Transport(1, self.addrs, lambda *_: None, on_error=lambda _: None, **{"silence": None, "backoff_max": 0.05, **kw})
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


class WaitingTest(WithSlowPeer):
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
        # The first were with the system, or read and not looked at: those that did come may do so among the later ones.
        self.assertEqual([n for n in self.got if n > 8], list(range(9, 20)))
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


class MuteTest(WithSlowPeer):
    """One that stops taking what it is sent, just after an answer: that ended the count of its silence, and the next message that starts one waits."""

    async def stuck(self, first: int = MB, **kw: Any) -> tuple[Transport, asyncio.StreamWriter]:
        """Server 1, a write of it waiting for server 2, and server 2's own connection to it."""
        one = await self.start(**kw)
        _, w = await asyncio.open_connection(*self.addrs[1])
        self.addCleanup(w.close)
        w.write(encode({"raft": 1, "from": 2}))
        for n in range(12):
            self.send(one, n, MB if n else first)  # which nothing answers
        await until(lambda: one.peer(2).draining is not None and one.hears(2))
        return one, w

    def answer(self, w: asyncio.StreamWriter) -> None:
        w.write(encode({"type": "RequestVoteReply", "term": 1, "voteGranted": True}))

    def answered(self, t: Transport) -> bool:
        """Ends the count that a write began, as an answer to what came before it does."""
        t.peer(2).unanswered = None
        return True

    async def test_it_is_noticed_and_dialed_again_and_what_waited_comes(self) -> None:
        for tls in (False, True):
            with self.subTest(tls=tls):
                one = await self.start(tls, silence=0.2)
                for n in range(30):  # each connection takes some with it: 1 MB on macOS, 4.6 on Linux
                    self.send(one, n, MB)
                await until(lambda: one.peer(2).draining is not None)
                silent: list[Any] = []
                one.on_silent = lambda *a: silent.append(a)
                one.send(2, ask(100, 1))
                self.assertIsNone(one.peer(2).unanswered)  # it was not written
                for n in (1, 2):  # the next connection is as mute
                    await until(lambda: self.answered(one) and len(silent) == n, 5)
                    await until(lambda: len(self.connections) == n + 1 and one.peer(2).draining is not None)
                self.assertEqual(silent, [(2, 1.0)] * 2)
                self.assertTrue(one.peer(2).silent)
                self.reads.set()
                await until(lambda: 100 in self.got, 10)
                self.assertEqual(self.got[-3:], [28, 29, 100])
                await one.stop()
                await self.asyncSetUp()

    async def test_it_is_noticed_if_nothing_more_is_sent(self) -> None:
        one = await self.start(silence=0.2)
        for n in range(12):
            one.send(2, {**ask(n, 1), "x": "y" * MB})
        await until(lambda: one.peer(2).draining is not None)
        await until(lambda: self.answered(one) and one.silences == 1, 5)

    async def test_one_that_takes_a_large_message_slowly_is_not_silent(self) -> None:
        """It cannot answer what it has not got yet, and dialed again it would have to be sent all of it from the start."""
        self.rate = 2 * MB  # a second
        one, w = await self.stuck(first=30 * MB, silence=0.4)
        one.send(2, ask(100, 1))
        for _ in range(20):
            self.answer(w)
            await asyncio.sleep(0.01)
        await asyncio.sleep(3.5)  # over MUTE times that
        self.assertIsNotNone(one.peer(2).draining)
        self.assertEqual((one.silences, len(self.connections)), (0, 1))

    async def test_no_count_begins_with_what_nothing_answers(self) -> None:
        """Though a message that will be answered waits behind it."""
        self.rate = 16 * MB  # a second
        one = await self.start(silence=5)
        for n in range(16):
            self.send(one, n, MB)
        one.send(2, ask(100, 1))
        looks = 0
        while one.peer(2).asks:
            self.assertIsNone(one.peer(2).unanswered)
            looks += one.peer(2).draining is not None
            await asyncio.sleep(0.01)
        self.assertGreater(looks, 5)
        self.assertIsNotNone(one.peer(2).unanswered)

    async def test_what_is_held_back_is_no_write_that_waits(self) -> None:
        one = await self.start(silence=0.2)
        self.reads.set()
        self.send(one, 1, 3 * MB)
        await until(lambda: self.got == [1], 5)
        one.holds = lambda _: True
        one.send(2, ask(2, 1))
        await asyncio.sleep(1.8)
        self.assertEqual((one.silences, len(self.connections), self.got), (0, 1, [1]))

    async def test_one_that_owes_no_answer_is_not_silent(self) -> None:
        one, _ = await self.stuck(silence=0.2)
        await asyncio.sleep(1.8)
        self.assertEqual((one.silences, len(self.connections)), (0, 1))

    async def test_one_that_is_slow_and_answers_is_not_silent(self) -> None:
        one, w = await self.stuck(silence=0.3)
        for n in range(20):  # for longer than MUTE times that, with a write waiting all the time
            one.send(2, ask(100 + n, 1))
            self.answer(w)
            await asyncio.sleep(0.1)
            self.assertIsNotNone(one.peer(2).draining)
        self.assertEqual((one.silences, len(self.connections)), (0, 1))

    async def test_it_is_dialed_once_a_silence(self) -> None:
        one, w = await self.stuck(silence=0.2)
        began = asyncio.get_running_loop().time()
        self.answer(w)
        for n in range(80):  # MUTE times that for each, while what nothing answers goes first
            one.send(2, ask(100 + n, 1))
            await asyncio.sleep(0.05)
        silences, passed = one.silences, asyncio.get_running_loop().time() - began
        self.assertGreaterEqual(silences, 2)
        self.assertLessEqual(silences, passed / 0.2)


class HeldTest(WithSlowPeer):
    """While this server's own process is stopped, or its loop held, nobody is silent."""

    async def asked(self, silence: float) -> tuple[Transport, asyncio.StreamWriter]:
        """Server 1, that has asked server 2, which reads all, and server 2's own connection to it."""
        self.reads.set()
        one = await self.start(silence=silence)
        _, w = await asyncio.open_connection(*self.addrs[1])
        self.addCleanup(w.close)
        w.write(encode({"raft": 1, "from": 2}))
        await until(lambda: one.hears(2))
        one.send(2, ask(1, 1))
        await until(lambda: one.peer(2).unanswered is not None)
        return one, w

    def answer(self, w: asyncio.StreamWriter) -> None:
        w.write(encode({"type": "RequestVoteReply", "term": 1, "voteGranted": True}))

    async def again(self, silence: float) -> tuple[Transport, asyncio.StreamWriter]:
        await self.asyncSetUp()
        return await self.asked(silence)

    async def test_a_hold_is_not_the_others_silence(self) -> None:
        one, w = await self.asked(2)
        time.sleep(2.2)
        await asyncio.sleep(0.8)  # more than one look
        self.assertEqual(one.silences, 0)
        self.answer(w)
        await until(lambda: one.peer(2).unanswered is None)
        self.assertEqual((one.silences, len(self.connections)), (0, 1))

    async def test_an_answer_that_came_meanwhile_is_read_first(self) -> None:
        one, w = await self.asked(2)
        one.peer(2).unanswered = asyncio.get_running_loop().time() - 1.98
        self.answer(w)
        time.sleep(1.1)  # the look was due within 0.5 s
        await until(lambda: one.peer(2).unanswered is None)
        self.assertEqual((one.silences, len(self.connections)), (0, 1))

    async def held_often(self, one: Transport, run: float, hold: float) -> None:
        """Until it finds a silence. That takes some time that it runs, and not many times the silence."""
        loop = asyncio.get_running_loop()
        began, held = loop.time(), 0.0
        while not one.silences:
            self.assertLess(loop.time() - began - held, 8)
            time.sleep(hold)
            held += hold
            await asyncio.sleep(run)

    async def test_one_silent_through_many_holds_is_noticed(self) -> None:
        """What was counted before a hold stays."""
        one, _ = await self.asked(0.8)
        await self.held_often(one, 0.45, 0.45)
        one, _ = await self.again(1)
        await self.held_often(one, 0.24, 0.3)  # each look comes late

    async def test_one_mute_through_many_holds_is_noticed(self) -> None:
        one = await self.start(silence=0.2)
        for n in range(12):
            self.send(one, n, MB)
        await until(lambda: one.peer(2).draining is not None)
        one.send(2, ask(100, 1))
        await self.held_often(one, 0.2, 0.2)

    async def test_what_is_asked_after_a_hold_is_counted_from_then(self) -> None:
        one, w = await self.asked(0.4)
        self.answer(w)
        await until(lambda: one.peer(2).unanswered is None)
        time.sleep(4)
        one.send(2, ask(2, 1))
        await until(lambda: one.silences == 1, 3)

    async def test_a_write_that_waits_is_not_stuck_meanwhile(self) -> None:
        one = await self.start(silence=0.4)
        for n in range(12):
            self.send(one, n, MB)
        await until(lambda: one.peer(2).draining is not None)
        one.send(2, ask(100, 1))
        await until(lambda: one.peer(2).stuck is not None)
        time.sleep(2.2)  # over MUTE times that
        await asyncio.sleep(0.5)
        self.assertEqual(one.silences, 0)
        await until(lambda: one.silences == 1, 15)  # the count begins anew when the system takes a little more


if __name__ == "__main__":
    unittest.main()
