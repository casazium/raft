"""A server that is refused by another is told why, on the connection that is closed."""

import asyncio
import contextlib
import logging
import os
import random
import shutil
import ssl
import tempfile
import unittest
from typing import Any, Awaitable, Callable, Optional
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.server import Server
from raft_kv.storage import init_directory
from raft_kv.transport import _LEN, REASON, REASON_MAX, Refusal, Transport, encode, read_frame, read_refusal

from .test_events import keep
from .test_tls import Store, WithServers
from .test_transport import free_ports, msg, until

Check = Callable[[int, dict[str, Any]], Awaitable[Optional[str]]]


def saying(told: Optional[str]) -> Check:
    """One that refuses, and tells the peer this, or nothing."""
    async def check(frm: int, hello: dict[str, Any]) -> Optional[str]:
        return "for this server's own log" if told is None else Refusal("for this server's own log", told)
    return check


class TellTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.addrs = {i + 1: ("127.0.0.1", p) for i, p in enumerate(free_ports(2))}
        self.errors: list[str] = []
        self.told: list[Optional[str]] = []
        self.gone: list[str] = []

    async def transport(self, i: int, check: Optional[Check] = None, **kw: Any) -> Transport:
        t = Transport(i, self.addrs, lambda *_: None, on_error=self.errors.append, **{"backoff_max": 0.05, "silence": None, **kw})
        t.check_peer = check
        if i == 1:
            t.on_told = lambda _, why: self.told.append(why)
            t.on_gone = lambda _, why: self.gone.append(why)
        await t.start()
        self.addAsyncCleanup(t.stop)
        return t

    async def listen(self, answer: Callable[[asyncio.StreamWriter], None]) -> None:
        """In server 2's place, one that answers each hello with this."""
        async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            await read_frame(r, 1 << 20)
            answer(w)
            await r.read()
            w.close()
        s = await asyncio.start_server(accept, *self.addrs[2])
        self.addCleanup(s.close)

    async def dial(self, hello: Any, more: bytes = b"") -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        r, w = await asyncio.open_connection(*self.addrs[2])
        self.addCleanup(w.close)
        w.write(encode(hello) + more)
        return r, w

    async def test_the_reason_comes_though_much_was_sent_that_nobody_read(self) -> None:
        two = await self.transport(2, saying("it is a stranger"))
        one = await self.transport(1)
        for _ in range(20):
            del self.told[:]
            for n in range(200):
                one.send(2, {**msg(n, 1), "x": "y" * 10_000})
            await until(lambda: self.told)
            self.assertEqual(set(self.told), {"refused server 1: it is a stranger"})
        self.assertEqual(set(self.gone), {"it refused this server"})
        self.assertEqual(two.received, 0)

    async def test_it_waits_for_the_other_to_hang_up(self) -> None:
        """Whether a reason is lost if it does not is the system's to say: macOS throws away what was not read when the connection is reset, and Linux may not."""
        await self.transport(2, saying("no"), connect_timeout=5.0)
        r, w = await self.dial({"raft": 1, "from": 1}, b"x" * 100_000)
        self.assertEqual(await asyncio.wait_for(read_frame(r, REASON_MAX), 2), {"refused": "refused server 1: no"})
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(r.read(1), 0.3)
        w.write_eof()
        self.assertEqual(await asyncio.wait_for(r.read(1), 2), b"")

    async def test_who_is_told_what(self) -> None:
        two = await self.transport(2, saying("no"), connect_timeout=5.0)
        unhandled: list[Any] = []
        asyncio.get_running_loop().set_exception_handler(lambda _, c: unhandled.append(c))
        cases: tuple[tuple[Any, Optional[str]], ...] = (({"raft": 1, "from": 1}, "no"), ({"raft": 7, "from": 1}, "it speaks protocol version 7, and this server version 1"),
                           ({"raft": 1, "from": 9}, "this server was given no address for it, so does not know it. If it is new, it is let in once it is added with its address"),
                           ({"raft": 1, "from": 1, "dir": 5}, "this server cannot read its hello"),
                           ({"raft": 1, "from": 2}, "this is server 2 itself. An address is wrong, or two servers have one number"),
                           ({"raft": 1, "from": "1"}, None), ({"raft": 1, "from": [1]}, None), ({"raft": 1, "from": {}}, None), ({"raft": 7, "from": [1]}, None), ({"raft": 1}, None), ([1], None), ({"raft": 1, "client": True}, None), ({"raft": 7, "client": True}, None))
        for hello, why in cases:
            with self.subTest(hello=hello):
                r, w = await self.dial(hello)
                async with asyncio.timeout(2):
                    if why is not None:
                        self.assertEqual(await read_frame(r, REASON_MAX), {"refused": f"refused server {hello['from']}: {why}"})
                        w.write_eof()  # it waits for that no longer
                    self.assertEqual(await r.read(), b"")
        self.assertEqual(unhandled, [])  # a fault of the server's own closes a connection too
        two.check_peer = saying(None)  # nor is anything told that was not meant to be
        r, _ = await self.dial({"raft": 1, "from": 1})
        self.assertEqual(await asyncio.wait_for(r.read(), 2), b"")

    async def test_nothing_is_told_on_the_clients_port(self) -> None:
        await self.transport(2, client_address=(client := ("127.0.0.1", free_ports(1)[0])))
        for hello in ({"raft": 7, "from": 1}, {"raft": 1, "from": 1}, {"raft": 1, "from": 9}, {"raft": 7, "client": True}):
            r, w = await asyncio.open_connection(*client)
            w.write(encode(hello))
            self.assertEqual(await asyncio.wait_for(r.read(), 2), b"", hello)
            w.close()

    async def test_a_reason_is_cut_and_any_text_goes(self) -> None:
        for text in ("x" * 5000, "\U0001f600" * 5000, "\ud800 \x1b[2J\n"):
            with self.subTest(text=text[:3]):
                two = await self.transport(2, saying(text))
                one = await self.transport(1)
                await until(lambda: self.told)
                self.assertEqual(self.told[0], ("refused server 1: " + text)[:REASON])
                await one.stop()
                await two.stop()
                del self.told[:]

    async def test_what_is_no_reason_is_only_a_close(self) -> None:
        whole = encode({"refused": "x"})
        for sent in (b"", b"x", whole[:3], whole[:-1], _LEN.pack(3) + b"{x}", _LEN.pack(2) + b"\xff\xff", encode({"refused": 7}), encode({}), encode(["refused"]),
                     _LEN.pack(REASON_MAX + 1) + b" " * (REASON_MAX + 1 - 15) + b'{"refused":"x"}', _LEN.pack(8000) + b"[" * 8000):
            with self.subTest(sent=sent[:20]):
                r = asyncio.StreamReader()
                r.feed_data(sent)
                r.feed_eof()
                self.assertIsNone(await read_refusal(r, 1))

    async def test_one_that_says_half_a_reason_is_dialed_again(self) -> None:
        await self.listen(lambda w: w.write(encode({"refused": "x"})[:-1]))
        one = await self.transport(1, connect_timeout=0.2)
        await until(lambda: one.peer(2).connects >= 3)
        self.assertEqual((set(self.told) - {None}, set(self.gone)), (set(), {"it closed the connection"}))

    async def test_one_that_says_it_and_does_not_hang_up_is_dialed_ever_less_often(self) -> None:
        await self.listen(lambda w: w.write(encode({"refused": "x"})))
        one = await self.transport(1, backoff_max=0.32)
        await asyncio.sleep(2)
        self.assertTrue(4 <= one.peer(2).connects <= 12, one.peer(2).connects)  # as one that only closes (test_transport)
        self.assertEqual(set(self.told), {"x"})

    async def test_a_connection_that_lasted_ends_what_was_wrong_however_it_ends(self) -> None:
        ends: list[asyncio.StreamWriter] = []
        await self.listen(ends.append)
        one = await self.transport(1, backoff_max=1.0)
        ways: tuple[Callable[[], None], ...] = (lambda: ends[-1].write_eof(), lambda: ends[-1].transport.abort(), lambda: one.peer(2).redial(), lambda: one.peer(2).redial("it restarted"))
        for n, end in enumerate(ways, 1):
            await until(lambda: len(ends) == 2 * n - 1)
            await asyncio.sleep(0.1)
            end()  # at once: nobody knows yet whether it was taken
            await until(lambda: len(ends) == 2 * n)
            self.assertEqual(self.told, [None] * (n - 1))
            await asyncio.sleep(1.1)
            end()
            await until(lambda: len(self.told) == n)
        self.assertEqual(self.told, [None] * 4)

    async def test_one_that_does_not_hang_up_is_not_waited_for_long(self) -> None:
        two = await self.transport(2, saying("no"), connect_timeout=0.5)
        r, w = await self.dial({"raft": 1, "from": 1})
        at = asyncio.get_running_loop().time()
        self.assertEqual(await read_frame(r, REASON_MAX), {"refused": "refused server 1: no"})

        async def flood() -> None:
            with self.assertRaises(OSError):
                while True:
                    w.write(b"x" * 65536)
                    await w.drain()
                    await asyncio.sleep(0)
        await asyncio.wait_for(flood(), 5)
        self.assertTrue(0.3 < asyncio.get_running_loop().time() - at < 2)
        await until(lambda: not two._inbound)

    async def test_those_that_do_not_hang_up_are_no_more_than_may_be(self) -> None:
        two = await self.transport(2, saying("no"), connect_timeout=30)
        two.max_unsaid = 3
        conns = []
        for _ in range(6):
            conns.append(await self.dial({"raft": 1, "from": 1}))
            await asyncio.wait_for(read_frame(conns[-1][0], REASON_MAX), 5)
        await until(lambda: len(two._inbound) == 3)
        self.assertEqual(len(two._unsaid), 3)
        for r, _ in conns[:3]:  # the oldest
            with self.assertRaises(ConnectionError):
                if not await asyncio.wait_for(r.read(), 5):
                    raise ConnectionError
        await asyncio.wait_for(two.stop(), 5)  # which does not wait for them either
        self.assertEqual((two._unsaid, two._inbound), ({}, set()))

    async def test_an_older_server_takes_it_for_a_close(self) -> None:
        """It waited for one byte, whatever that is, and hung up."""
        two = await self.transport(2, saying("no"), connect_timeout=30)
        r, w = await self.dial({"raft": 1, "from": 1})
        self.assertEqual(len(await asyncio.wait_for(r.read(1), 5)), 1)
        w.close()
        await until(lambda: not two._inbound)


class LogTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.addrs = {i + 1: ("127.0.0.1", p) for i, p in enumerate(free_ports(3))}
        self.log = keep(self)

    async def server(self, i: int, knows: tuple[int, ...] = (1, 2), cluster: Optional[str] = None, version: int = 1, start: bool = True) -> Server:
        path = os.path.join(self.root, f"{i}-{random.random()}")
        init_directory(path, i, "fsync", cluster)
        s = Server(i, {k: self.addrs[k] for k in knows}, path, Store(), RaftConfig(random=random.random, batch=True, initial_voters=[1, 2]), sync_mode="fsync", cluster=cluster)
        s.transport.version = version
        self.addAsyncCleanup(s.stop)
        if start:
            await s.start()
        return s

    def said(self, server: int) -> list[tuple[int, str]]:
        return [(r["peer"], r["why"]) for r in self.log.of("refused_by", server=server)]

    async def test_the_log_of_the_refused_server_says_why_once(self) -> None:
        for kw, why in (({"cluster": "billing"}, "refused server 2: it is in cluster 'billing', and this server is in orders. One of them has"),
                        ({"cluster": "orders", "version": 9}, "refused server 2: it speaks protocol version 9, and this server version 1")):
            with self.subTest(why=why):
                one, two = await self.server(1, cluster="orders"), await self.server(2, **kw)
                await until(lambda: self.said(2))
                n = two.transport.peer(1).connects
                await until(lambda: two.transport.peer(1).connects >= n + 3)
                self.assertEqual([(p, w[:len(why)]) for p, w in self.said(2)], [(1, why)])
                r = self.log.of("refused_by", server=2)[0]
                self.assertEqual((r["level"], r["logger"]), ("WARNING", "raft_kv.server"))
                self.assertIn(f"server 2: server 1 takes no connection from it, and says: {why}", r["text"])
                await one.stop()
                await two.stop()
                self.log.all.clear()

    async def test_one_that_lost_its_directory_and_one_that_is_not_known(self) -> None:
        one, two = await self.server(1), await self.server(2)
        await until(lambda: 2 in one.storage.peers)
        await two.stop()
        await self.server(2)
        await self.server(3, knows=(1, 2, 3))
        await until(lambda: self.said(2) and any(p == 1 for p, _ in self.said(3)))
        self.assertRegex(self.said(2)[0][1], r"^refused server 2: its data directory is not the one it had\. .* add the machine under a new id$")
        self.assertRegex(self.said(3)[0][1], "^refused server 3: this server was given no address for it, .* once it is added with its address$")
        self.assertEqual(self.said(1), [])

    async def test_no_directory_is_named_to_whoever_asks(self) -> None:
        """With its id, a stranger could say to a server that it is on an older copy, which stops that one for good."""
        one, two = await self.server(1), await self.server(2)
        await until(lambda: 2 in one.storage.peers)
        told: list[str] = []
        for x in range(2):  # one that claims to be the other
            r, w = await asyncio.open_connection(*self.addrs[1])
            w.write(encode({"raft": 1, "from": 2, "dir": "x" * 32}))
            told.append((await read_frame(r, REASON_MAX))["refused"])  # type: ignore[index]
            w.close()
        self.assertRegex(told[0], "^refused server 2: its data directory is not the one it had")
        for s in (one, two):
            assert s.storage.dir_id is not None
            self.assertNotIn(s.storage.dir_id, "".join(told))
            self.assertNotIn(self.root, "".join(told))
        self.assertIn(f"was {two.storage.dir_id}", self.log.of("peer_refused", server=1)[0]["text"])  # its own log has it

    async def test_what_is_told_of_each_and_what_is_not(self) -> None:
        s = await self.server(1, knows=(1, 2, 3))
        for hello, told in (({"voters": [3, 4]}, "its initial voters are [3, 4], and this server's are [1, 2]. initial_voters must be the same on every server"),
                            ({"origin": "o"}, None)):
            with mock.patch.object(s, "_fail") as fail:
                why = await s._check_hello(2, hello)
            self.assertEqual((getattr(why, "told", None), fail.called), (told, told is not None))
        s._origin = "mine"
        for hello, told in (({"origin": "other"}, "holds entries of another, made from one too"), ({"origin": ""}, "it holds entries of another. Whichever"), ({}, "it runs an older version")):
            why = await s._check_hello(2, hello)
            assert isinstance(why, Refusal)
            self.assertIn(told or "", why.told)
            self.assertEqual(why, f"refused server 2: {why.told}")
        s._origin = None
        with mock.patch.object(s, "_addressed", return_value=True):
            why = await s._check_hello(2, {})
        assert isinstance(why, Refusal)
        self.assertEqual(why.told, "it runs an older version, which would lose the addresses that the log holds. Start it with this server's version, or a later one")
        s.storage.first_voters = [1]
        with mock.patch.object(type(s._node()), "on_initial_voters", return_value=False):
            why = await s._check_hello(2, {"voters": [2, 3]})
        assert isinstance(why, Refusal)
        self.assertIn("start it with initial_voters=[1], on a directory made afresh", why.told)
        s.storage.first_voters = None
        # Of its own, which the other can do nothing about: its disk, and its older copy.
        with mock.patch.object(s.storage, "remember_peer", side_effect=OSError(28, "No space left")):
            why = await s._check_hello(2, {"dir": "x" * 32})
        self.assertIn("could not be recorded", why or "")
        self.assertNotIsInstance(why, Refusal)
        with mock.patch.object(s, "_fail"):
            why = await s._check_hello(2, {"heard": {"dir": s.storage.dir_id, "term": 99, "last": 99, "vote": None}})
        self.assertIn("is an older copy", why or "")
        self.assertNotIsInstance(why, Refusal)

    async def test_a_filter_that_raises_does_not_end_the_dialing(self) -> None:
        s = await self.server(1, start=False)

        def refuse(r: logging.LogRecord) -> bool:
            raise RuntimeError("the program's")
        log = logging.getLogger("raft_kv.server")
        log.addFilter(refuse)
        self.addCleanup(log.removeFilter, refuse)
        for e in (None, ssl.SSLError("bad")):
            with self.subTest(e=e):
                dials = 0

                async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
                    nonlocal dials
                    dials += 1
                    w.write(encode({"refused": f"for the {dials}th time"}))
                    w.close()

                async def fail(*_: Any) -> Any:
                    nonlocal dials
                    dials += 1
                    raise ssl.SSLError(f"bad {dials}")
                other = await asyncio.start_server(accept, *self.addrs[2])
                s._loop = asyncio.get_running_loop()
                with mock.patch("raft_kv.server.PEER_LOG_EVERY", 0), contextlib.nullcontext() if e is None else mock.patch("asyncio.open_connection", fail):
                    task = asyncio.ensure_future(s.transport.peer(2).run())
                    await until(lambda: dials >= 3)
                    self.assertFalse(task.done())
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                other.close()

    async def test_it_is_said_again_once_it_had_been_right(self) -> None:
        s = await self.server(1, start=False)
        s._loop = asyncio.get_running_loop()
        now = 1000.0
        with mock.patch.object(s, "_loop", mock.Mock(time=lambda: now)):
            for at, why, n in ((0, "a", 1), (100, "a", 1), (110, "b", 2), (120, "a", 2), (180, "a", 3), (300, None, 3), (301, "a", 4), (302, None, 4), (303, "a", 4)):
                now = 1000.0 + at
                s._refused_by(2, why)
                self.assertEqual(len(self.said(1)), n, at)
        s._refused_by(3, "\x1b[2J\n" + "x" * 5000)
        r = self.log.of("refused_by", server=1)[-1]
        self.assertTrue(r["text"].isprintable() and r["why"].isprintable())
        self.assertLess(len(r["text"]), REASON + 100)
        s._refused_by(4, "x" * 900 + " remedy")  # longer than other texts in the log may be: what to do comes last
        self.assertIn(" remedy", self.log.of("refused_by", server=1)[-1]["why"])


class TlsTest(WithServers):
    async def test_with_tls_too(self) -> None:
        self.log = keep(self)
        await self.cluster(2)
        two = self.servers[2]
        await two.stop()
        shutil.rmtree(os.path.join(self.root, "2"))
        await self.make(2).start()  # made again, as it should not be
        await until(lambda: self.log.of("refused_by", server=2))
        self.assertIn("its data directory is not the one it had", self.log.of("refused_by", server=2)[0]["why"])
