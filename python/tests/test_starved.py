"""A server on a slow way, whose peer's answers wait behind a large message: the peer is there as long as parts of it come."""

import asyncio
import json
import random
import socket
import sys
import unittest
from typing import Any
from unittest import mock

from raft_kv.tls import Keys
from raft_kv import transport
from raft_kv.transport import Transport, encode, read_frame, unacknowledged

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
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)  # or Linux takes megabytes for it, and the sender sees them arrive at once
        s.bind(("127.0.0.1", port))
        self.server = await asyncio.start_server(self._forward, sock=s, limit=1 << 15)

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


class QueuedTest(unittest.IsolatedAsyncioTestCase):
    """Entries that wait in the queue, for a server that is not there."""

    def made(self, **kw: Any) -> Transport:
        return Transport(1, {1: ("127.0.0.1", 1), 2: ("127.0.0.1", 2)}, lambda *_: None, on_error=lambda _: None, **kw)

    def sent(self, t: Transport, prev: int, n: int, term: int = 1) -> int:
        """Sends n entries after prev, the one at index i of term i, and returns how many went: the last of them."""
        t.send(2, {"type": "AppendEntries", "term": term, "leaderId": 1, "prevLogIndex": prev, "prevLogTerm": prev, "leaderCommit": 3, "round": 7,
                   "entries": [{"term": i, "command": f"x{i}"} for i in range(prev + 1, prev + n + 1)]})
        m = json.loads(t.peer(2).queue[-1][4:])
        self.assertEqual((m["type"], m["term"], m["leaderCommit"], m["round"]), ("AppendEntries", term, 3, 7))  # the rest goes in any case
        first = m["prevLogIndex"]
        self.assertEqual(m["prevLogTerm"], first)
        self.assertEqual([(e["term"], e["command"]) for e in m["entries"]], [(i, f"x{i}") for i in range(first + 1, first + 1 + len(m["entries"]))])
        self.assertEqual(first if not m["entries"] else first + len(m["entries"]), prev if not m["entries"] else prev + n)
        return len(m["entries"])

    def queued(self, t: Transport) -> list[tuple[int, int]]:
        """The entries that wait, after which index and how many."""
        ms = [json.loads(f[4:]) for f in t.peer(2).queue]
        return [(m["prevLogIndex"], len(m["entries"])) for m in ms if m.get("entries")]

    async def test_only_what_it_will_have_already_goes_without_text(self) -> None:
        t = self.made()
        self.assertEqual([self.sent(t, 10, 5), self.sent(t, 15, 5)], [5, 5])
        self.assertEqual([self.sent(t, 10, 5), self.sent(t, 15, 5)], [0, 0])
        self.assertEqual([self.sent(t, 11, 2), self.sent(t, 14, 2), self.sent(t, 12, 8), self.sent(t, 15, 0)], [0, 0, 0, 0])  # in one or in two
        self.assertEqual(t.entries_suppressed, 5)
        self.assertEqual([self.sent(t, 15, 6), self.sent(t, 15, 6), self.sent(t, 12, 11)], [1, 0, 2])  # only what more there is
        self.assertEqual(t.entries_suppressed, 8)
        self.assertEqual(self.queued(t), [(10, 5), (15, 5), (20, 1), (21, 2)])

    async def test_what_an_older_term_sent_is_not_there(self) -> None:
        t = self.made()
        self.assertEqual([self.sent(t, 10, 10), self.sent(t, 10, 5, term=2)], [10, 5])
        self.assertEqual([self.sent(t, 20, 1, term=2), self.sent(t, 16, 2, term=2)], [1, 2])
        self.assertEqual({n: c.prev for n, c in t.peer(2).copies.items()}, {1: 10, 2: 16})  # by their places in the queue
        self.assertEqual(self.sent(t, 10, 5, term=2), 0)
        self.assertEqual(self.queued(t), [(10, 5)])  # nor is it of use, and entry 16 is missing for the rest

    async def test_what_would_come_before_what_it_follows_on_is_left_out(self) -> None:
        t = self.made()
        for prev in (10, 11, 12):
            self.sent(t, prev, 1)
        t.send(2, {"type": "TimeoutNow", "term": 1, "leaderId": 1})
        self.assertEqual(self.sent(t, 5, 5), 5)  # it lacks those: the three would be refused
        self.assertEqual(self.queued(t), [(5, 5)])
        p = t.peer(2)
        self.assertEqual({n: c.prev for n, c in p.copies.items()}, {p.taken + 2: 5})  # its place in the queue
        self.assertEqual(p.queued_bytes, sum(len(f) for f in p.queue))
        self.assertEqual(self.sent(t, 6, 2), 0)
        self.assertEqual([self.sent(t, 10, 3), self.sent(t, 5, 5), self.sent(t, 10, 3)], [3, 0, 0])  # and go again, once what they follow on did
        self.assertEqual(self.queued(t), [(5, 5), (10, 3)])
        asked = []
        while p.queue:
            asked.append(bool(p.asking and p.asking[0] == p.taken + 1))
            p.pop()
        self.assertEqual(asked, [False] + [True] * 5)
        self.assertEqual((p.queued_bytes, p.asks, p.pushed, t.dropped), (0, False, p.taken, 0))
        self.assertEqual(self.sent(t, 5, 5), 5)  # none is on its way any more

    async def test_what_follows_on_each_other_is_taken_from_where_it_began(self) -> None:
        t = self.made()
        self.assertEqual([self.sent(t, 20, 5), self.sent(t, 0, 5), self.sent(t, 5, 5)], [5, 5, 5])
        self.assertEqual([self.sent(t, 0, 5), self.sent(t, 5, 5), self.sent(t, 10, 10), self.sent(t, 20, 5)], [0, 0, 10, 5])
        self.assertEqual(self.queued(t), [(0, 5), (5, 5), (10, 10), (20, 5)])

    async def test_what_is_written_and_comes_too_early_goes_again(self) -> None:
        t = self.made()
        p = t.peer(2)
        self.sent(t, 20, 5)
        next(iter(p.copies.values())).end = 100
        with mock.patch.object(transport, "unacknowledged", return_value=100):
            p.writer, p.written = mock.Mock(), 100
            self.assertEqual([self.sent(t, 10, 5), self.sent(t, 15, 5)], [5, 5])
            self.assertEqual([self.sent(t, 10, 5), self.sent(t, 15, 5)], [0, 0])
            self.assertEqual(self.sent(t, 20, 5), 5)
            self.assertEqual(self.sent(t, 20, 5), 0)

    async def test_what_follows_on_what_came_is_not_sent_again(self) -> None:
        t = self.made(silence=5.0)
        p = t.peer(2)
        p.writer = mock.Mock()  # a connection on which the first has ended after 100 bytes, and the second after 200
        self.assertEqual([self.sent(t, 0, 5), self.sent(t, 5, 5)], [5, 5])
        now = asyncio.get_running_loop().time()
        for c, end in zip(p.copies.values(), (100, 200)):
            c.end, c.at = end, now - 0.2
        with mock.patch.object(transport, "unacknowledged", return_value=100):
            p.written = 100
            self.assertEqual(self.sent(t, 0, 5), 0)  # on its way
            p.written = 200
            self.assertEqual([self.sent(t, 0, 5), self.sent(t, 5, 5), self.sent(t, 0, 5)], [0, 0, 0])  # the first is there, and may be being answered
            await asyncio.sleep(0.4)
            self.assertEqual(self.sent(t, 5, 5), 0)
            self.assertEqual([c.prev for c in p.copies.values()], [5])
            self.assertEqual(self.sent(t, 0, 5), 5)  # it was not answered

    async def test_what_is_there_has_no_longer_than_silence_to_be_answered(self) -> None:
        t = self.made(silence=0.2)
        p = t.peer(2)
        p.writer = mock.Mock()
        self.sent(t, 0, 5)
        c, = p.copies.values()
        c.end, c.at, c.looked, p.written = 100, c.at - 60, True, 100
        with mock.patch.object(transport, "unacknowledged", return_value=0):
            self.assertEqual(self.sent(t, 0, 5), 0)
            await asyncio.sleep(0.3)
            self.assertEqual(self.sent(t, 0, 5), 5)

    async def test_what_was_dropped_from_the_queue_goes_again(self) -> None:
        t = self.made(queue_limit=2)
        self.assertEqual([self.sent(t, 0, 1), self.sent(t, 1, 1), self.sent(t, 2, 1)], [1, 1, 1])
        self.assertEqual(t.dropped, 1)
        self.assertEqual(self.sent(t, 2, 1), 0)
        self.assertEqual(self.sent(t, 0, 1), 1)

    async def test_without_silence_it_has_a_second_to_be_answered(self) -> None:
        t = self.made(silence=None)
        p = t.peer(2)
        p.writer = mock.Mock()
        self.sent(t, 0, 5)
        c, = p.copies.values()
        c.end, c.at, c.looked, p.written = 100, c.at - 60, True, 100
        with mock.patch.object(transport, "unacknowledged", return_value=0):
            self.assertEqual(self.sent(t, 0, 5), 0)
            assert c.there is not None
            c.there -= 0.8
            self.assertEqual(self.sent(t, 0, 5), 0)
            c.there -= 0.3
            self.assertEqual(self.sent(t, 0, 5), 5)

    async def test_a_server_gets_each_entry_once_and_in_order(self) -> None:
        """A leader that goes back and sends again as it likes, and a server that takes what comes as one does."""
        for seed in range(200):
            r = random.Random(seed)
            t = self.made(queue_limit=10**6)
            p = t.peer(2)
            log = came = high = 0
            for _ in range(60):
                prev = r.randint(log, max(log, min(high, log + 12)))  # it goes back to what was answered, or to any it has sent
                n = r.randint(1, 9)
                self.sent(t, prev, n)
                high = max(high, prev + n)
                for _ in range(r.choice((0, 0, 1, 2))):
                    if p.queue:
                        m = json.loads(p.pop()[4:])
                        if m["prevLogIndex"] <= log:
                            came += len(m["entries"])
                            log = max(log, m["prevLogIndex"] + len(m["entries"]))
            self.sent(t, log, high - log + 1)
            while p.queue:
                m = json.loads(p.pop()[4:])
                self.assertLessEqual(m["prevLogIndex"], log, seed)
                came += len(m["entries"])
                log = max(log, m["prevLogIndex"] + len(m["entries"]))
            self.assertEqual((log, came), (high + 1, high + 1), seed)

    async def test_a_message_that_was_cut_stands_only_for_what_it_holds(self) -> None:
        t = self.made(queue_limit=2)
        self.assertEqual([self.sent(t, 0, 5), self.sent(t, 0, 6)], [5, 1])
        t.send(2, {"type": "TimeoutNow", "term": 1, "leaderId": 1})
        self.assertEqual(t.dropped, 1)  # the first five
        self.assertEqual(self.sent(t, 0, 6), 6)

    async def test_no_more_than_so_many_are_kept_in_mind(self) -> None:
        t = self.made()
        with mock.patch.object(transport, "COPIES", 3):
            for i in range(5):
                self.assertEqual(self.sent(t, i, 1), 1)
            self.assertEqual(len(t.peer(2).copies), 3)
            self.assertEqual(self.sent(t, 2, 1), 0)
            self.assertEqual(self.sent(t, 1, 1), 1)

    async def test_one_that_is_too_large_to_send_is_not_on_its_way(self) -> None:
        t = self.made(max_frame=300)
        self.sent(t, 0, 1)
        for _ in range(2):
            t.send(2, {"type": "AppendEntries", "term": 1, "leaderId": 1, "prevLogIndex": 1, "prevLogTerm": 1, "leaderCommit": 0, "round": 0,
                       "entries": [{"term": 1, "command": "x" * 300}]})
        self.assertEqual((t.too_large, t.entries_suppressed), (2, 0))


@unittest.skipUnless(sys.platform in ("darwin", "linux"), "elsewhere the system does not say what has been acknowledged")
class NewServerTest(WithCerts):
    """Server 1 sends to one that asks it nothing, as a new server that is being added does not."""

    async def start(self, tls: bool = False, rate: int = MB, silence: float = 1.0, answers: bool = True) -> None:
        a1, a2, slow = free_ports(3)
        h = "127.0.0.1"
        self.way = SlowWay((h, a2), rate)
        await self.way.start(slow)
        self.addAsyncCleanup(self.way.stop)
        got: list[int] = []
        had: list[int] = []  # and how many entries each had
        self.got, self.had = got, had  # a test may start two pairs, and the first goes on

        def at_two(_: int, m: dict[str, Any]) -> None:
            got.append(m["term"])
            had.append(len(m["entries"]))
            if answers:
                two.send(1, {"type": "AppendEntriesReply", "term": m["term"], "success": True, "matchIndex": 1, "round": 1})

        self.one = Transport(1, {1: (h, a1), 2: (h, slow)}, lambda *_: None, on_error=lambda _: None, silence=silence, backoff_max=0.05)
        self.two = two = Transport(2, {1: (h, a1), 2: (h, a2)}, at_two, on_error=lambda _: None, silence=None, backoff_max=0.05)
        for t, name in ((self.one, "server/1"), (self.two, "server/2")):
            t.tls = Keys(self.certs.tls(name), None) if tls else None
            await t.start()
            self.addAsyncCleanup(t.stop)
        await until(lambda: self.one.hears(2) and self.two.hears(1))

    def entries(self, n: int, size: int, prev: int = 0) -> None:
        self.one.send(2, {"type": "AppendEntries", "term": n, "leaderId": 1, "prevLogIndex": prev, "prevLogTerm": 0, "leaderCommit": 0, "round": 0,
                          "entries": [{"term": 1, "command": "y" * size}]})

    async def test_it_is_not_silent_while_a_large_message_is_on_its_way(self) -> None:
        for tls in (False, True):
            with self.subTest(tls=tls):
                await self.start(tls, silence=2.0)  # the way holds up to half a second's worth, which counts as there
                self.entries(0, 3 * MB)  # and one before it, as what counts is what was written since
                await until(lambda: self.got == [0] and self.one.peer(2).unanswered is None, 12)
                self.got.clear()
                began = asyncio.get_running_loop().time()
                self.entries(1, 4 * MB)
                while not self.got:
                    self.assertLess(asyncio.get_running_loop().time() - began, 20)
                    self.entries(2, 1)
                    await asyncio.sleep(0.05)
                self.assertGreater(asyncio.get_running_loop().time() - began, 3)
                self.assertEqual((self.one.silences, self.one.peer(2).connects, self.got[0]), (0, 1, 1))
                await until(lambda: self.one.peer(2).unanswered is None)

    async def test_it_is_silent_if_nothing_more_of_it_arrives(self) -> None:
        await self.start(silence=2.0)
        self.entries(1, 6 * MB)
        await asyncio.sleep(3)
        self.assertEqual((self.one.silences, self.got), (0, []))
        self.way.open.clear()
        began = asyncio.get_running_loop().time()
        await until(lambda: self.one.silences == 1, 8)
        self.assertGreater(asyncio.get_running_loop().time() - began, 1.2)
        await until(lambda: self.one.peer(2).connects == 2)

    async def test_one_that_has_it_all_and_does_not_answer_is_silent(self) -> None:
        await self.start(rate=4 * MB, answers=False)
        self.entries(1, 1)
        await until(lambda: self.got == [1])
        self.two.send(1, {"type": "AppendEntriesReply", "term": 1, "success": True, "matchIndex": 1, "round": 1})
        await until(lambda: self.one.peer(2).unanswered is None)
        self.entries(1, 6 * MB, 1)
        began = asyncio.get_running_loop().time()
        while not self.one.silences:
            self.assertLess(asyncio.get_running_loop().time() - began, 8)
            self.entries(2, 1)  # these arrive as well, and change nothing
            await asyncio.sleep(0.05)
        self.assertEqual(self.got[0], 1)

    async def test_the_count_of_a_small_message_begins_once(self) -> None:
        await self.start(silence=2.0, answers=False)
        self.entries(1, 1)
        await until(lambda: self.one.peer(2).there is not None)
        self.two.send(1, {"type": "AppendEntriesReply", "term": 1, "success": True, "matchIndex": 1, "round": 1})
        await until(lambda: self.one.peer(2).unanswered is None)
        self.entries(1, 1)  # what was there for the first is not taken for what is there for this one
        await until(lambda: self.one.peer(2).unanswered is not None)
        began = self.one.peer(2).unanswered
        for _ in range(28):
            self.entries(2, 1)
            await asyncio.sleep(0.05)
        self.assertEqual((self.one.peer(2).unanswered, self.one.silences), (began, 0))

    async def test_entries_on_their_way_are_not_sent_again(self) -> None:
        for tls in (False, True):
            with self.subTest(tls=tls):
                await self.start(tls, rate=2 * MB, silence=6.0, answers=False)  # or it is dialed again, and sent the whole for that
                loop = asyncio.get_running_loop()
                began = loop.time()
                while not self.got:
                    self.assertLess(loop.time() - began, 10)
                    self.entries(1, 3 * MB)
                    await asyncio.sleep(0.05)
                took = loop.time() - began
                self.assertGreater(took, 1)
                there = loop.time()
                for _ in range(8):  # it is there, and may be being answered
                    self.entries(1, 3 * MB)
                    await asyncio.sleep(0.05)
                self.assertLess(self.one.peer(2).written, 4 * MB)
                self.assertEqual((self.had[0], sum(self.had)), (1, 1))
                self.assertEqual(self.one.peer(2).dropped, 0)
                while self.had.count(1) < 2:  # it was not: the whole again
                    self.assertLess(loop.time() - there, 8)
                    self.entries(1, 3 * MB)
                    await asyncio.sleep(0.05)
                self.assertEqual(self.one.silences, 0)
                self.assertGreater(self.one.entries_suppressed, 20)

    async def test_entries_go_whole_again_on_another_connection(self) -> None:
        await self.start(rate=MB, answers=False)
        self.entries(1, 3 * MB)
        await asyncio.sleep(0.3)
        self.entries(1, 3 * MB)
        self.assertEqual(self.one.entries_suppressed, 1)
        self.one.peer(2).redial("a test")
        await until(lambda: self.one.peer(2).connects == 2)
        self.way.rate = 50 * MB
        self.entries(1, 3 * MB)
        await until(lambda: 1 in self.had, 5)
        self.assertEqual(self.one.entries_suppressed, 1)

    async def test_entries_that_are_there_at_once_go_whole_again_at_once(self) -> None:
        await self.start(rate=50 * MB, answers=False)
        for n in range(1, 4):
            self.entries(1, 100)
            await until(lambda: len(self.had) == n)
            await asyncio.sleep(0.05)
        self.assertEqual((self.had, self.one.entries_suppressed), ([1, 1, 1], 0))

    async def test_what_is_not_acknowledged(self) -> None:
        there: asyncio.Future[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = asyncio.get_running_loop().create_future()
        server = await asyncio.start_server(lambda r, w: there.set_result((r, w)), "127.0.0.1", 0)
        self.addCleanup(server.close)
        _, w = await asyncio.open_connection(*server.sockets[0].getsockname())
        r2, w2 = await there
        self.assertEqual(unacknowledged(w), 0)
        w2.transport.pause_reading()  # type: ignore[attr-defined]
        w.write(b"x" * (30 * MB))
        await asyncio.sleep(0.1)
        waits = w.transport.get_write_buffer_size()
        self.assertGreater(waits, 0)
        self.assertGreater(unacknowledged(w), waits)  # the system holds some
        self.assertLessEqual(unacknowledged(w), 30 * MB)
        with mock.patch("sys.platform", "win32"):
            self.assertEqual(unacknowledged(w), waits)
        w2.transport.resume_reading()  # type: ignore[attr-defined]
        await r2.readexactly(30 * MB)
        await until(lambda: unacknowledged(w) == 0)
        w.transport.abort()
        await asyncio.sleep(0.01)
        self.assertEqual(unacknowledged(w), 0)
        w2.close()


if __name__ == "__main__":
    unittest.main()
