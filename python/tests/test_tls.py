"""TLS between servers and for clients (DECISIONS.md, "TLS and who is who"): who is taken, as whom, and what a connection
that is not costs."""

import asyncio
import logging
import os
import random
import shutil
import ssl
import struct
import subprocess
import tempfile
import time
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.client import Client
from raft_kv.clients import ClientLimits
from raft_kv.errors import NotLeader, OutcomeUnknown, ReadAborted
from raft_kv.server import Server
from raft_kv.tls import TLS, Keys, Refused, Secure, Side, Turns, _groups, name_of
from raft_kv.transport import TLS_VERSION, encode, read_frame

from .certs import Certs
from .dirs import ready
from .test_client_limits import Conn
from .test_server import KV
from .test_transport import free_ports, until

HELLO = encode({"raft": TLS_VERSION, "client": True})


class Store(KV):
    def query(self, q: Any) -> Any:
        return "x" * q if type(q) is int else self.d.get(q)


class Gate(Turns):
    """Turns that nobody gets until it opens, and who asked: whether each was at the end of its handshake."""

    def __init__(self) -> None:
        super().__init__()
        self.open, self.asked = asyncio.Event(), list[bool]()

    async def wait(self, late: bool) -> None:
        self.asked.append(late)
        await self.open.wait()


class WithCerts(unittest.IsolatedAsyncioTestCase):
    certs: Certs
    made: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.made = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.made, True)
        cls.certs = Certs(cls.made)
        cls.certs.ca("other")

    def file(self, name: str, text: str) -> str:
        path = os.path.join(self.made, name)
        with open(path, "w") as f:
            f.write(text)
        return path


class KeysTest(WithCerts):
    def test_the_names_a_certificate_may_have(self) -> None:
        for uri, want in (("raft://server/2", ("server", 2)), ("raft://server/0", ("server", 0)), ("raft://client/a.B-c_9", ("client", "a.B-c_9")),
                          ("raft://client/" + "a" * 64, ("client", "a" * 64))):
            self.assertEqual(name_of(uri), want)
        for uri in ("raft://server/02", "raft://server/-1", "raft://server/", "raft://server/2/", "raft://server/2\n", "raft://server/\u0662",
                    "RAFT://server/2", "raft://client/", "raft://client/a b", "raft://client/" + "a" * 65, "raft://peer/2", "https://server/2", ""):
            self.assertIsNone(name_of(uri), uri)

    def test_a_server_does_not_start_with_a_certificate_its_peers_would_refuse(self) -> None:
        c = self.certs
        self.assertEqual(Keys(c.tls("server/1"), 1).peers.kind, "peers")
        ca = c.path("ca.pem")
        for name, want, files in (
                ("another server's", "is of raft://server/2: server 1 needs the one name raft://server/1", c.tls("server/2")),
                ("a client's", "is of raft://client/a: server 1 needs", c.tls("client/a")),
                ("no name", "is of nobody", TLS(*c.sign("bare"), ca)),
                ("two names", "is of nobody", TLS(*c.sign("both", "raft://server/1", "raft://server/2"), ca)),
                ("another CA's", "does not work with its own CA", c.tls("server/1", ca="other")),
                ("over", "certificate has expired", TLS(*c.sign("over", "raft://server/1", over=True), ca)),
                ("one end only", "unsuitable certificate purpose", TLS(*c.sign("oneend", "raft://server/1", extra=("extendedKeyUsage=serverAuth",)), ca)),
                ("another's key", "KEY_VALUES_MISMATCH", TLS(c.path("server-1.pem"), c.path("server-2.key"), ca))):
            with self.subTest(name), self.assertRaisesRegex((ValueError, ssl.SSLError), want):
                Keys(files, 1)
        both = TLS(*c.sign("twoends", "raft://server/1", "https://a.example/", extra=("extendedKeyUsage=serverAuth,clientAuth",)), ca)
        Keys(both, 1)  # other names, and uses, are no matter
        for path in ("cert", "key", "ca"):
            with self.subTest(missing=path), self.assertRaises(FileNotFoundError):
                Keys(TLS(**{"cert": both.cert, "key": both.key, "ca": ca, path: c.path("nothing")}), 1)

    def test_a_server_does_not_start_with_a_certificate_it_has_as_revoked(self) -> None:
        for line in ("raft://server/1", None):
            files = self.certs.tls("server/1")
            Keys(files, 1)
            serial = subprocess.run(["openssl", "x509", "-noout", "-serial", "-in", files.cert], check=True, capture_output=True, text=True)
            line = line or serial.stdout.strip().replace("serial=", "serial ")
            with self.subTest(line), self.assertRaisesRegex(ValueError, "of raft://server/1, is revoked"):
                Keys(self.certs.tls("server/1", revoked=self.file("revoked", line)), 1)

    def test_the_key_exchanges_are_those_this_openssl_has(self) -> None:
        def no(names: str) -> None:
            raise ValueError(names)

        for new in (True, False):
            c = mock.Mock(spec=["set_groups", "set_ecdh_curve"] if new else ["set_ecdh_curve"])
            way = c.set_groups if new else c.set_ecdh_curve
            way.side_effect = [ValueError, None]
            _groups(c)
            self.assertEqual(way.call_args.args, ("X25519:prime256v1" if new else "prime256v1",))
            way.side_effect = no
            with self.assertRaisesRegex(ValueError, "neither X25519 nor P-256"):
                _groups(c)

    def test_an_encrypted_key_is_refused_not_asked_for(self) -> None:
        c = self.certs
        c.tls("server/1")
        subprocess.run(["openssl", "ec", "-in", "server-1.key", "-aes256", "-passout", "pass:word", "-out", "locked.key"], cwd=c.root, check=True, capture_output=True)
        with self.assertRaisesRegex(ValueError, "the key is encrypted"):
            Keys(TLS(c.path("server-1.pem"), c.path("locked.key"), c.path("ca.pem")), 1)

    def test_a_ca_for_clients_needs_a_client_port_and_a_server(self) -> None:
        c = self.certs
        with self.assertRaisesRegex(ValueError, "client_ca is a server's"):
            Client([("127.0.0.1", 1)], tls=c.tls("client/a", client_ca=c.path("other.pem")))
        with self.assertRaisesRegex(ValueError, "client_ca needs a client port"):
            Server(1, {1: ("127.0.0.1", 1)}, c.path("d"), Store(), tls=c.tls("server/1", client_ca=c.path("other.pem")))

    def test_a_list_of_the_revoked_is_read_whole_or_not_at_all(self) -> None:
        c = self.certs
        good = self.file("revoked", "# left in May\nraft://client/a\n\n  raft://server/3  \nserial 0A1b\nserial 0A:1C\n")
        k = Keys(c.tls("client/b", revoked=good), None)
        self.assertEqual((k.names, k.serials), ({("client", "a"), ("server", 3)}, {0xA1B, 0xA1C}))
        for line in ("client/a", "raft://client/a # why", "serial", "serial xyz", "0A1B"):
            with self.subTest(line), self.assertRaisesRegex(ValueError, "revoked, line 2: neither a raft:// name nor"):
                Keys(c.tls("client/b", revoked=self.file("revoked", f"raft://client/a\n{line}\n")), None)
        with self.assertRaises(FileNotFoundError):
            Keys(c.tls("client/b", revoked=c.path("nothing")), None)


class SecureTest(WithCerts):
    async def pair(self, tickets: int = 0) -> tuple[Secure, Secure]:
        """Both ends of one connection, the dialer's first, before their handshake."""
        ends: list[Secure] = []
        dialer, listener = (Keys(self.certs.tls(f"server/{i}"), i) for i in (1, 2))
        listener.peers.context.num_tickets = tickets
        srv = await asyncio.start_server(lambda r, w: ends.append(Secure(r, w, listener.peers)), "127.0.0.1", 0)
        a = Secure(*await asyncio.open_connection(*srv.sockets[0].getsockname()), dialer.dial)
        await until(lambda: ends)
        srv.close()
        for e in (a, ends[0]):
            self.addCleanup(e.close)
        return a, ends[0]

    async def shaken(self) -> tuple[Secure, Secure]:
        a, b = await self.pair()
        await asyncio.wait_for(asyncio.gather(a.handshake(), b.handshake()), 5)
        return a, b

    async def test_what_is_written_at_one_end_is_read_at_the_other(self) -> None:
        a, b = await self.shaken()
        self.assertEqual((a.name, b.name), (("server", 2), ("server", 1)))
        self.assertGreater(a.serial, 0)
        data = os.urandom(3_000_000)
        for x, y in ((a, b), (b, a)):
            async def send() -> None:
                x.write(data)
                x.write(b"")
                x.write(b"end")
                await x.drain()

            sent = asyncio.create_task(send())
            self.assertEqual(await asyncio.wait_for(y.readexactly(len(data) + 1), 10), data + b"e")
            self.assertEqual(await asyncio.wait_for(y.read(100), 5), b"nd")
            await sent

    async def test_the_end_said_or_not(self) -> None:
        for bare in (False, True):
            with self.subTest(bare=bare):
                a, b = await self.shaken()
                a.write(b"abc")
                a.close() if not bare else a._writer.close()
                with self.assertRaises(asyncio.IncompleteReadError) as e:
                    await asyncio.wait_for(b.readexactly(5), 5)
                self.assertEqual((e.exception.partial, e.exception.expected), (b"abc", 5))
                self.assertEqual(await b.read(5), b"")

    async def test_what_is_no_tls_ends_it(self) -> None:
        a, b = await self.shaken()
        a._writer.write(b"\x17\x03\x03\x00\x20" + b"?" * 32)  # a record nobody encrypted
        with self.assertRaises(ssl.SSLError):
            await asyncio.wait_for(b.read(5), 5)

    async def test_an_end_during_the_handshake_is_an_error(self) -> None:
        a, b = await self.pair()
        a._writer.close()
        with self.assertRaisesRegex(Refused, "closed during the TLS handshake"):
            await asyncio.wait_for(b.handshake(), 5)

    async def test_records_without_data_are_few(self) -> None:
        # Tickets to resume by, which a server may send of itself; a request for new keys is another, and costs more.
        for tickets, ok in ((10, True), (40, False)):
            with self.subTest(tickets=tickets):
                a, b = await self.pair(tickets)
                await asyncio.wait_for(asyncio.gather(a.handshake(), b.handshake()), 5)
                b.write(b"data")
                if ok:
                    self.assertEqual(await asyncio.wait_for(a.read(9), 5), b"data")
                    a._empty, a._records = 16, 5_000  # and more in time, for one that is open for long
                    a._unread = True
                    b.write(b"more")
                    self.assertEqual(await asyncio.wait_for(a.read(9), 5), b"more")
                else:
                    with self.assertRaisesRegex(Refused, "raft://server/2 sent 17 TLS records without data"):
                        await asyncio.wait_for(a.read(9), 5)

    async def test_no_more_is_held_than_a_record_read_and_a_piece_written(self) -> None:
        a, b = await self.shaken()
        sizes: list[int] = []
        real = a._writer.write

        def write(data: bytes) -> None:
            sizes.append(len(data))
            real(data)

        with mock.patch.object(a._writer, "write", write):
            a.write(b"." * 1_000_000)
        self.assertLess(max(sizes), 70_000)
        self.assertEqual(await asyncio.wait_for(b.read(1), 5), b".")
        self.assertEqual(b._in.pending, 0)

    async def test_what_is_closed_is_closed_whatever_is_unsent(self) -> None:
        a, b = await self.shaken()
        b._reader._transport.pause_reading()  # type: ignore[attr-defined]
        a.write(b"." * 8_000_000)
        self.assertGreater(a.transport.get_write_buffer_size(), 0)
        a.close()
        self.assertEqual(a.transport.get_write_buffer_size(), 0)
        a.close()  # again is no matter

    async def test_turns_come_one_in_each_pass_the_late_first_then_the_oldest(self) -> None:
        turns, took, passes = Turns(), [], 0

        async def count() -> None:
            nonlocal passes
            while True:
                passes += 1
                await asyncio.sleep(0)

        async def take(name: str, late: bool) -> None:
            await turns.wait(late)
            took.append((name, passes))

        for _ in range(2):  # and again once all were done
            counting = asyncio.create_task(count())
            tasks = {n: asyncio.create_task(take(n, n.startswith("late"))) for n in ("now", "old", "late, gone", "late", "gone", "new", "late too")}
            await asyncio.sleep(0)
            tasks["gone"].cancel()
            tasks["late, gone"].cancel()  # its turn is the next, and comes before it is out of the line
            await asyncio.wait(tasks.values(), timeout=2)
            counting.cancel()
            self.assertEqual([n for n, _ in took], ["now", "late", "late too", "old", "new"])
            self.assertEqual(len({p for _, p in took}), 5)
            self.assertEqual((turns._first, turns._later), ([], []))
            took.clear()
            await asyncio.sleep(0.01)

    async def test_in_a_long_line_every_other_turn_is_the_newest_s(self) -> None:
        turns, took = Turns(), list[int]()

        async def take(n: int) -> None:
            await turns.wait(False)
            took.append(n)

        await asyncio.wait_for(asyncio.gather(*(take(n) for n in range(135))), 5)
        self.assertEqual(took[:7], [0, 134, 1, 133, 2, 132, 3])  # the first at once, and 134 in line
        self.assertEqual(took[7:], list(range(4, 132)))  # 128 are not many

    async def test_records_of_a_byte_leave_the_loop_to_others(self) -> None:
        a, b = await self.shaken()
        for _ in range(1_000):
            a.write(b".")
        await asyncio.sleep(0.2)  # all are there
        passes = 0

        async def count() -> None:
            nonlocal passes
            while True:
                passes += 1
                await asyncio.sleep(0)

        counting = asyncio.create_task(count())
        await asyncio.wait_for(b.readexactly(1_000), 5)
        counting.cancel()
        self.assertGreaterEqual(passes, 15)

    async def test_what_tls_itself_says_waits_for_whoever_does_not_read(self) -> None:
        # As someone asking for new keys for ever does: each asks for an answer, which would be kept here.
        a, b = await self.shaken()
        a._reader._transport.pause_reading()  # type: ignore[attr-defined]
        real = b._tls

        class Talks:
            """Has 16 KiB of its own to say at each read."""
            reads = 0

            def read(self, n: int) -> bytes:
                Talks.reads += 1
                b._out.write(b"?" * (16 << 10))
                return real.read(n)

        b._tls = Talks()  # type: ignore[assignment]
        a.write(b"." * 10_000)

        async def read() -> None:
            while True:
                await b.read(1)

        t = asyncio.create_task(read())
        await asyncio.sleep(0.5)
        self.assertLess(b.transport.get_write_buffer_size(), 200_000)
        self.assertLess(Talks.reads, 5_000)
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)
        b._tls = real


async def led(servers: dict[int, Server], command: Any) -> Server:
    """Who leads, once it has answered `command`, which may be done more than once. One whose disk is slow as it is elected can lose its office at once,
    and whether the command it took is done is then not known: the next one is asked."""
    end = time.monotonic() + 20
    while True:
        await until(lambda: any(s.running and s.view().role == "leader" for s in servers.values()), 20)
        lead = next(s for s in servers.values() if s.running and s.view().role == "leader")
        try:
            await lead.propose(command, timeout=2)
            return lead
        except (NotLeader, OutcomeUnknown):
            if time.monotonic() > end:
                raise


class WithServers(WithCerts):
    elections = (500, 1000)  # ms: the servers share one loop, and a busy machine holds it for 0.2 s

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.servers: dict[int, Server] = {}

    def make(self, i: int, tls: Optional[TLS] = None, client_port: bool = True, **kw: Any) -> Server:
        s = Server(i, self.peers, ready(os.path.join(self.root, str(i)), i), Store(),
                   RaftConfig(random=random.random, batch=True, election_timeout_min_ms=self.elections[0], election_timeout_max_ms=self.elections[1]),
                   sync_mode="fsync", client_addresses=self.front if client_port else None, tls=tls or self.certs.tls(f"server/{i}"), **kw)
        self.servers[i] = s
        self.addAsyncCleanup(s.stop)
        return s

    async def cluster(self, n: int = 3, client_port: bool = True, **kw: Any) -> Server:
        ports = free_ports(2 * n)
        ids = range(1, n + 1)
        self.peers = {i: ("127.0.0.1", ports[i - 1]) for i in ids}
        self.front = {i: ("127.0.0.1", ports[n + i - 1]) for i in ids}
        for i in ids:
            await self.make(i, client_port=client_port, **kw).start()
        return await led(self.servers, {"k": "a", "v": 7})

    async def dial(self, address: tuple[str, int], tls: Optional[TLS], hello: bytes = HELLO) -> Conn:
        """Connect as whoever tls says, and say hello, whatever that is."""
        plain = await asyncio.open_connection(*address)
        self.addCleanup(plain[1].close)
        if tls is None:
            c = Conn(*plain)
        else:
            s = Secure(*plain, Keys(tls, None).dial)
            await asyncio.wait_for(s.handshake(), 5)
            c = Conn(s, s)  # type: ignore[arg-type]
        c.w.write(hello)
        return c

    async def refused(self, address: tuple[str, int], tls: Optional[TLS], hello: bytes = HELLO, then: Any = None) -> bytes:
        """Say hello and `then`; what came back before the close."""
        c = await self.dial(address, tls, hello + encode(then or {"id": 1, "op": "query", "query": "a", "timeout": 5}))
        try:
            return await asyncio.wait_for(c.r.read(1000), 3)
        except ConnectionError:
            return b""
        except ssl.SSLError:
            return b""

    def client(self, who: str = "client/billing", **kw: Any) -> Client:
        c = Client(list(self.front.values()), tls=self.certs.tls(who, **kw))
        self.addAsyncCleanup(c.close)
        return c


class ServersTest(WithServers):
    # --- Who is taken --------------------------------------------------------------

    async def test_a_cluster_and_its_clients_under_tls(self) -> None:
        for client_port in (True, False):
            with self.subTest(client_port=client_port):
                self.root = os.path.join(self.root, str(client_port))
                lead = await self.cluster(client_port=client_port)
                if not client_port:
                    self.front = self.peers
                c = self.client()
                self.assertIsNone(await c.call({"k": "b", "v": "é" * 100_000}))
                self.assertEqual(await c.query("b"), "é" * 100_000)
                await until(lambda: all(s.view().commit_index == lead.view().commit_index for s in self.servers.values()))
                self.assertEqual([s.transport.rejected for s in self.servers.values()], [0, 0, 0])
                self.assertIsNone(c.last_error)
                for s in self.servers.values():
                    await s.stop()

    async def test_nobody_is_taken_without_a_certificate_of_the_ca(self) -> None:
        lead = await self.cluster()
        i = lead.id
        read = mock.Mock(side_effect=lead.clients.answer)
        lead.clients.answer = read
        other = self.certs.tls("client/billing", ca="other")
        with self.assertLogs("raft_kv.server", logging.WARNING) as said:
            for address in (self.front[i], self.peers[i]):
                self.assertNotIn(b"ok", await self.refused(address, None))
                self.assertEqual(await self.refused(address, other), b"")
        self.assertEqual(len(said.output), 1)  # and once a minute at most
        self.assertRegex(said.output[0], rf"server {i}: refused a connection: .*WRONG_VERSION|refused a connection: .*\(TLS, 127.0.0.1\)")
        keys = lead.transport.tls
        assert keys is not None
        self.assertEqual({x.context.minimum_version for x in (keys.dial, keys.peers, keys.clients)}, {ssl.TLSVersion.TLSv1_3})
        # No certificate at all, and a version of TLS before 1.3.
        for old in (False, True):
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.check_hostname = False
            ctx.load_verify_locations(self.certs.path("ca.pem"))
            if old:
                ctx.maximum_version = ssl.TLSVersion.TLSv1_2
                ctx.load_cert_chain(self.certs.tls("client/billing").cert, self.certs.tls("client/billing").key)
            with self.assertRaises((ssl.SSLError, ConnectionError, asyncio.IncompleteReadError)):
                r, w = await asyncio.open_connection(*self.front[i], ssl=ctx)
                self.addCleanup(w.close)
                w.write(HELLO)
                await asyncio.wait_for(r.readexactly(1), 5)
        await until(lambda: lead.transport.rejected == 6)  # each was refused, and none ended in some other way
        self.assertEqual(read.call_count, 0)
        self.assertEqual(lead.view().role, "leader")

    async def test_a_server_is_the_one_its_certificate_names_and_no_other(self) -> None:
        lead = await self.cluster()
        one, two, three = lead.id, *(i for i in self.peers if i != lead.id)
        term = lead.view().term
        await self.servers[two].stop()
        await self.servers[three].stop()

        def forged(frm: int) -> tuple[bytes, Any]:
            return encode({"raft": TLS_VERSION, "from": frm}), {"type": "RequestVoteReply", "term": term + 9, "from": frm, "voteGranted": False}

        for who, frm in ((f"server/{three}", two), ("client/billing", two), ("server/9", two), (f"server/{one}", two)):
            with self.subTest(who=who):
                before = lead.transport.rejected
                self.assertEqual(await self.refused(self.peers[one], self.certs.tls(who), *forged(frm)), b"")
                self.assertEqual(lead.transport.rejected, before + 1)
        for who, hello in ((f"server/{two}", {"raft": TLS_VERSION, "from": two, "client": True}), (f"server/{two}", {"raft": TLS_VERSION, "client": True}),
                           ("client/billing", {"raft": TLS_VERSION, "client": True, "from": two}), ("client/billing", ["raft"]), (f"server/{two}", {"raft": TLS_VERSION + 1, "from": three})):
            with self.subTest(who=who, hello=hello):
                before = lead.transport.rejected
                self.assertEqual(await self.refused(self.peers[one], self.certs.tls(who), encode(hello)), b"")
                self.assertEqual(lead.transport.rejected, before + 1)
        self.assertEqual((lead.other_versions, lead.transport._peers[two].boot is not None), ({}, True))
        self.assertLess(lead.view().term, term + 9)

    async def test_a_server_is_no_client_and_a_certificate_without_a_name_is_nobody(self) -> None:
        lead = await self.cluster(1)
        ca = self.certs.path("ca.pem")
        said: list[str] = []
        lead.transport.on_error = said.append
        for tls, why in ((self.certs.tls("server/2"), "sent the hello of another"), (TLS(*self.certs.sign("none"), ca), "no raft:// name"),
                         (TLS(*self.certs.sign("two", "raft://client/a", "raft://client/b"), ca), "no raft:// name, or more than one"),
                         (TLS(*self.certs.sign("bad", "raft://client/a", "raft:client/b"), ca), "no raft:// name, or more than one")):
            self.assertEqual(await self.refused(self.front[1], tls), b"")
            self.assertIn(why, said[-1])
        self.assertEqual((len(lead.clients), lead.transport.rejected), (0, 4))

    async def test_a_ca_for_clients_makes_clients_and_no_server(self) -> None:
        both = {"client_ca": self.certs.path("other.pem")}
        ports = free_ports(2)
        self.peers, self.front = {1: ("127.0.0.1", ports[0]), 2: ("127.0.0.1", 1)}, {1: ("127.0.0.1", ports[1]), 2: ("127.0.0.1", 2)}
        s = self.make(1, self.certs.tls("server/1", **both))
        s.config.initial_voters = [1]
        await s.start()
        await until(lambda: s.view().role == "leader")
        theirs = self.client(ca="other")
        await theirs.call({"k": "a", "v": 1})
        self.assertEqual(await theirs.query("a"), 1)
        term = s.view().term
        # The clients' CA signs itself a server, and the servers' CA no longer makes clients.
        self.assertEqual(await self.refused(self.peers[1], self.certs.tls("server/2", ca="other"), encode({"raft": TLS_VERSION, "from": 2})), b"")
        self.assertEqual(await self.refused(self.front[1], self.certs.tls("client/a")), b"")
        self.assertEqual((s.view().term, s.transport.rejected), (term, 2))

    async def test_a_client_asks_only_a_server_and_a_server_only_the_one_it_dials(self) -> None:
        # Someone with a client's certificate, or another server's, takes the address and listens there.
        for who, dialer in (("client/evil", "client"), ("server/3", "server"), ("server/2", None)):
            with self.subTest(who=who):
                got: list[Any] = []
                keys = Keys(self.certs.tls(who), None)
                side = Side("peers", ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), keys.dial.trust)
                side.context.load_cert_chain(self.certs.tls(who).cert, self.certs.tls(who).key)
                side.context.verify_mode = ssl.CERT_REQUIRED
                side.context.load_verify_locations(self.certs.path("ca.pem"))

                async def take(r: asyncio.StreamReader, w: asyncio.StreamWriter, side: Side = side, got: list[Any] = got) -> None:
                    try:
                        c = Secure(r, w, side)
                        await c.handshake()
                        got.append(await read_frame(c, 1 << 20))
                    except (OSError, ValueError) as e:
                        got.append(repr(e))
                    finally:
                        w.close()

                srv = await asyncio.start_server(take, "127.0.0.1", 0)
                self.addCleanup(srv.close)
                there = srv.sockets[0].getsockname()
                if dialer == "client":
                    self.front = {1: there}
                    c = self.client()
                    with self.assertRaisesRegex(ReadAborted, "it has the certificate of raft://client/evil, which is no server"):
                        await c.query("a", timeout=0.5)
                    self.assertEqual({g for g in got if type(g) is dict}, set())  # nothing said to it
                    continue
                self.peers = {1: ("127.0.0.1", free_ports(1)[0]), 2: there}
                self.front = {}
                s = self.make(1, client_port=False)
                if dialer is None:
                    await s.start()
                    await until(lambda: any(type(g) is dict and g["from"] == 1 for g in got))
                else:
                    with self.assertLogs("raft_kv.server", logging.WARNING) as said:
                        await s.start()
                        await until(lambda: len(got) > 2)
                    self.assertEqual(set(got), {None})
                    self.assertEqual(len(said.output), 1)
                    self.assertIn("no connection to server 2: it has the certificate of raft://server/3", said.output[0])
                await s.stop()
                shutil.rmtree(self.root)

    async def test_a_server_its_peers_refuse_says_so(self) -> None:
        # With TLS 1.3 the dialer's handshake is done before the listener has judged its certificate.
        ports = free_ports(4)
        self.peers, self.front = {i: ("127.0.0.1", ports[i - 1]) for i in (1, 2)}, {i: ("127.0.0.1", ports[i + 1]) for i in (1, 2)}
        no = self.file("revoked", "raft://server/1\n")
        with self.assertLogs("raft_kv.server", logging.WARNING) as said:
            await self.make(1, self.certs.tls("server/1", ca="other", trust=self.both())).start()
            await self.make(2).start()
            await until(lambda: any("no connection to server 2: " in x and "unknown ca" in x.lower().replace("_", " ") for x in said.output))
        await self.servers.pop(1).stop()
        await self.servers.pop(2).stop()
        with self.assertLogs("raft_kv.server", logging.WARNING) as said:
            await self.make(2, self.certs.tls("server/2", revoked=no)).start()
            await self.make(1).start()
            await until(lambda: any("raft://server/1 is revoked" in x for x in said.output))
        self.assertEqual([s.view().role for s in self.servers.values() if s.view().role == "leader"], [])

    def both(self) -> str:
        with open(self.certs.path("ca.pem")) as a, open(self.certs.path("other.pem")) as b:
            return self.file("both.pem", a.read() + b.read())

    async def test_tls_at_one_end_only_is_no_connection(self) -> None:
        ports = free_ports(1)
        self.peers, self.front = {1: ("127.0.0.1", ports[0])}, {}
        s = Server(1, self.peers, ready(os.path.join(self.root, "1"), 1), Store(), sync_mode="fsync")
        self.addAsyncCleanup(s.stop)
        await s.start()
        self.front = self.peers
        with self.assertRaisesRegex(OutcomeUnknown, r"no answer within 0.5 s \(last: 127.0.0.1:\d+: closed during the TLS handshake\)"):
            await self.client().call({"k": "a"}, timeout=0.5)

    # --- What the limits on clients still hold ----------------------------------------

    async def test_connections_that_never_finish_the_handshake_are_counted_and_closed(self) -> None:
        for client_port in (True, False):
            with self.subTest(client_port=client_port):
                self.root = os.path.join(self.root, str(client_port))
                s = await self.cluster(1, client_port, client_limits=ClientLimits(connections=20), transport_options={"connect_timeout": 1.0})
                at = self.front[1] if client_port else self.peers[1]
                self.front = {1: at}
                c = self.client()
                self.assertEqual(await c.query("a"), 7)
                hung = []
                for k in range(60):
                    r, w = await asyncio.open_connection(*at)
                    self.addCleanup(w.close)
                    w.write(b"\x16\x03\x01" if k % 2 else b"")  # a ClientHello begun, or nothing
                    hung.append(Conn(r, w))
                await asyncio.sleep(0.1)
                t = time.monotonic()
                self.assertLessEqual(len(s.clients) + len(s.transport._unsaid), 21)
                self.assertGreaterEqual(sum(h.gone() for h in hung), 39)
                self.assertEqual(await c.query("a"), 7)  # it asked before: not closed for those that never did
                self.assertEqual(c.attempts, 2)
                for h in hung:
                    self.assertTrue(await h.closed(3))
                self.assertLess(time.monotonic() - t, 2.5)
                await s.stop()

    async def test_an_answer_nobody_reads_is_seen_and_closed(self) -> None:
        # asyncio's own TLS would say none of it is waiting: it is in the socket's transport.
        s = await self.cluster(1, client_limits=ClientLimits(frame_timeout=0.5))
        c = await self.dial(self.front[1], self.certs.tls("client/a"))
        c.r._reader._transport.pause_reading()  # type: ignore[attr-defined]
        c.w.write(encode({"id": 1, "op": "query", "query": 12 << 20, "timeout": 5}))
        await until(lambda: s.clients.held >= 12 << 20)
        [w] = s.clients._open
        self.assertGreater(w.transport.get_write_buffer_size(), 4 << 20)
        await until(lambda: len(s.clients) == 0)
        self.assertEqual((dict(s.clients.refused), s.clients.held), ({"unread": 1}, 0))

    # --- New certificates, without a restart ---------------------------------------------

    async def test_an_error_is_told_only_until_an_answer(self) -> None:
        await self.cluster(1)
        dead = ("127.0.0.1", free_ports(1)[0])
        c = Client([dead], tls=self.certs.tls("client/a"))
        self.addAsyncCleanup(c.close)
        with self.assertRaisesRegex(ReadAborted, f"last: 127.0.0.1:{dead[1]}: "):
            await c.query("a", timeout=0.3)
        c.addresses.append(self.front[1])
        self.assertEqual(await c.query("a"), 7)
        self.assertIsNone(c.last_error)

    async def test_new_certificates_are_used_and_open_connections_go_on(self) -> None:
        self.elections = (1000, 4000)  # signing holds the one loop of all three servers, and 0.19 s of that can cost the leader its office
        lead = await self.cluster()
        c = self.client()
        self.assertEqual(await c.query("a"), 7)
        i, term, attempts = lead.id, lead.view().term, c.attempts
        connects = {p.id: p.connects for p in lead.transport._peers.values()}
        new = TLS(*self.certs.sign("newer", f"raft://server/{i}"), self.certs.path("ca.pem"))
        serial = self.certs.serial
        lead.reload_tls(new)
        self.assertEqual(lead.tls, new)
        self.assertEqual(await c.query("a"), 7)
        self.assertEqual((c.attempts, lead.view().term, {p.id: p.connects for p in lead.transport._peers.values()}), (attempts + 1, term, connects))
        fresh = await self.dial(self.front[i], self.certs.tls("client/a"))
        self.assertEqual(fresh.r.serial, serial)  # type: ignore[attr-defined]
        # The same files, written again in place.
        shutil.copy(self.certs.path(f"server-{i}.pem"), new.cert)
        shutil.copy(self.certs.path(f"server-{i}.key"), new.key)
        lead.reload_tls()
        fresh = await self.dial(self.front[i], self.certs.tls("client/a"))
        self.assertNotEqual(fresh.r.serial, serial)  # type: ignore[attr-defined]

    async def test_new_files_that_would_not_work_change_nothing(self) -> None:
        s = await self.cluster(1)
        keys, files = s.transport.tls, s.tls
        c = self.client()
        self.assertEqual(await c.query("a"), 7)
        for bad in (self.certs.tls("server/2"), self.certs.tls("server/1", ca="other"), self.certs.tls("server/1", revoked=self.file("bad", "billing\n")),
                    TLS(self.certs.path("nothing"), "", "")):
            with self.assertRaises((ValueError, OSError)):
                s.reload_tls(bad)
            self.assertEqual((s.transport.tls, s.tls), (keys, files))
        with self.assertRaises((ValueError, OSError)):
            c.reload_tls(self.certs.tls("client/billing", revoked=self.certs.path("nothing")))
        self.assertEqual((await c.query("a"), c.attempts), (7, 2))

    async def test_a_revoked_client_is_closed_with_what_it_asked_and_not_taken_again(self) -> None:
        for kind in ("name", "serial"):
            with self.subTest(kind):
                self.root = os.path.join(self.root, kind)
                s = await self.cluster(1)
                real, gate = s.clients.answer, asyncio.Event()

                async def later(req: Any, room: Any, who: Any = None) -> dict[str, Any]:
                    if req["op"] == "command":
                        await gate.wait()
                    return await real(req, room, who)

                s.clients.answer = later
                sign = TLS(*self.certs.sign(f"bad-{kind}", "raft://client/bad"), self.certs.path("ca.pem"))
                bad, good = await self.dial(self.front[1], sign), self.client()
                self.assertEqual(await good.query("a"), 7)
                self.assertEqual((await bad.ask())["ok"], 7)
                bad.w.write(encode({"id": 2, "op": "command", "client": "x", "seq": 1, "command": {"k": "a", "v": 666}}))
                await until(lambda: sum(c.working for c in s.clients._open.values()) == 1)
                line = "raft://client/bad" if kind == "name" else f"serial {self.certs.serial:x}"
                with self.assertLogs("raft_kv.server", logging.WARNING) as said:
                    s.reload_tls(self.certs.tls("server/1", revoked=self.file("revoked", line + "\n")))
                self.assertIn("closed a client", "".join(said.output))
                self.assertTrue(await bad.closed())
                gate.set()
                self.assertEqual(await self.refused(self.front[1], sign), b"")
                self.assertEqual((await good.query("a"), good.attempts), (7, 2))
                self.assertEqual((s.clients.refused["revoked"], len(s.clients)), (1, 1))
                s.clients.close(bad.w, "closed already")  # one no longer there is no matter
                self.assertEqual(s.clients.refused["revoked"], 1)
                # Another certificate in the same name: refused by the name, not by the serial number.
                again = TLS(*self.certs.sign(f"again-{kind}", "raft://client/bad"), self.certs.path("ca.pem"))
                self.assertEqual(b"ok" in await self.refused(self.front[1], again), kind == "serial")
                await s.stop()

    async def test_a_client_revoked_between_its_handshake_and_its_hello_is_not_taken(self) -> None:
        for client_port in (True, False):
            with self.subTest(client_port=client_port):
                self.root = os.path.join(self.root, str(client_port))
                s = await self.cluster(1, client_port)
                bad = await self.dial((self.front if client_port else self.peers)[1], self.certs.tls("client/bad"), b"")
                await until(lambda: len(s.transport._secured) == 1)
                s.reload_tls(self.certs.tls("server/1", revoked=self.file("revoked", "raft://client/bad\n")))
                bad.w.write(HELLO + encode({"id": 1, "op": "query", "query": "a", "timeout": 5}))
                try:
                    self.assertEqual(await asyncio.wait_for(bad.r.read(100), 3), b"")
                except ConnectionError:
                    pass
                await s.stop()

    async def test_handshakes_on_a_port_take_turns_and_leave_the_other_port_alone(self) -> None:
        s = await self.cluster(1)
        gate = Gate()
        s.transport._turns = (s.transport._turns[0], gate)
        waiting = asyncio.create_task(self.dial(self.front[1], self.certs.tls("client/a")))
        await until(lambda: gate.asked)
        await self.dial(self.peers[1], self.certs.tls("server/1"), b"")
        self.assertFalse(waiting.done())
        gate.open.set()
        c = await waiting
        self.assertEqual((await c.ask())["ok"], 7)
        self.assertEqual(gate.asked, [False] + [True] * (len(gate.asked) - 1))  # the end of a handshake goes before a start
        self.assertGreater(len(gate.asked), 1)

    async def test_a_connection_closed_for_a_newer_one_waits_for_no_turn(self) -> None:
        s = await self.cluster(1)
        s.transport.max_unsaid, s.transport._turns = 3, (Gate(), Gate())
        s.transport.connect_timeout = 60  # or the server ends those left waiting itself, in a second
        for _ in range(12):
            r, w = await asyncio.open_connection(*self.peers[1])
            self.addCleanup(w.close)
            w.write(self.hello())
        await until(lambda: len(s.transport._turns[0].asked) >= 12)
        await until(lambda: len(s.transport._inbound) == 3)
        self.assertEqual(len(s.transport._unsaid), 3)

    def hello(self) -> bytes:
        """A client's first record."""
        out = ssl.MemoryBIO()
        tls = Keys(self.certs.tls("client/a"), None).dial.context.wrap_bio(ssl.MemoryBIO(), out)
        with self.assertRaises(ssl.SSLWantReadError):
            tls.do_handshake()
        return out.read()

    async def test_a_handshake_of_too_many_records_or_none_is_refused(self) -> None:
        s = await self.cluster(1)
        said: list[str] = []
        s.transport.on_error = said.append
        crumbs = b"".join(b"\x16\x03\x01\x00\x01" + bytes([x]) for x in self.hello()[5:105])
        for what, why in ((crumbs, "not done after 32 records"), (HELLO, "what it sent is not TLS"), (b"\x16\x03\x01\x41\x01" + b"." * 20_000, "not TLS")):
            r, w = await asyncio.open_connection(*self.front[1])
            self.addCleanup(w.close)
            w.write(what)
            await until(lambda: said)
            self.assertIn(why, said.pop())

    async def test_nobody_goes_before_others_but_for_a_few_records_at_the_end(self) -> None:
        await self.cluster(1)
        s = self.servers[1]
        # A start in pieces, which the server takes for one: none of it is encrypted.
        hello = self.hello()[5:]
        n = len(hello) // 3  # 217 bytes in all from an OpenSSL without ML-KEM, 1,451 from one with it
        crumbs = b"".join(b"\x16\x03\x01" + len(p).to_bytes(2, "big") + p for p in (hello[:n], hello[n:2 * n], hello[2 * n:]))
        kinds = [22, 22, 22, 23, 23, 23, 23, 23]
        for what in (crumbs, None):
            gate = Gate()
            gate.open.set()
            if what is not None:
                s.transport._turns = (Turns(), gate)
                r, w = await asyncio.open_connection(*self.front[1])
                self.addCleanup(w.close)
                w.write(what)
                await until(lambda: len(gate.asked) == 3)
                self.assertEqual(gate.asked, [False] * 3)
            else:
                c = Secure(mock.Mock(), mock.Mock(), Keys(self.certs.tls("server/1"), 1).peers)
                c._tls = mock.Mock(do_handshake=mock.Mock(side_effect=ssl.SSLWantReadError))
                with mock.patch.object(c, "_record", mock.AsyncMock(side_effect=[*kinds, 0])), self.assertRaises(Refused):
                    await c.handshake(gate)
                self.assertEqual(gate.asked, [False] * 3 + [True] * 4 + [False])

    async def test_only_quick_key_exchanges_are_offered(self) -> None:
        await self.cluster(1)
        for curve, ok in (("X25519", True), ("secp384r1", False)):
            keys = Keys(self.certs.tls("client/a"), None)
            keys.dial.context.set_ecdh_curve(curve)
            r, w = await asyncio.open_connection(*self.front[1])
            self.addCleanup(w.close)
            c = Secure(r, w, keys.dial)
            if ok:
                await c.handshake()
            else:
                with self.assertRaisesRegex(ssl.SSLError, "(?i)handshake.failure"):
                    await c.handshake()

    async def test_a_client_is_told_what_tls_refused(self) -> None:
        await self.cluster(1)
        c = self.client(ca="other", trust=self.both())
        asking = asyncio.create_task(c.query("a", timeout=2))
        await until(lambda: "UNKNOWN_CA" in (c.last_error or ""))
        asking.cancel()
        await asyncio.gather(asking, return_exceptions=True)

    async def test_a_client_leaves_a_server_it_now_refuses(self) -> None:
        s = await self.cluster(1)
        no = self.certs.tls("client/billing", revoked=self.file("revoked", "raft://server/1\n"))
        open_, dialing = self.client(), self.client()
        self.assertEqual(await open_.query("a"), 7)
        gate = Gate()
        s.transport._turns = (Turns(), gate)
        asking = asyncio.create_task(dialing.query("a", timeout=1))
        await until(lambda: gate.asked)
        for c in (open_, dialing):
            c.reload_tls(no)
        gate.open.set()
        for wait in (open_.query("a", timeout=0.5), asking):
            with self.assertRaisesRegex(ReadAborted, "raft://server/1 is revoked"):
                await wait

    async def test_a_certificate_whose_name_cannot_be_read_is_refused(self) -> None:
        await self.cluster(1)
        odd = TLS(*self.certs.sign("odd", "raft://client/\udcff"), self.certs.path("ca.pem"))
        s = self.servers[1]
        before = s.transport.rejected
        self.assertEqual(await self.refused(self.front[1], odd), b"")
        self.assertEqual(s.transport.rejected, before + 1)

    async def test_a_revoked_server_is_heard_no_more(self) -> None:
        lead = await self.cluster()
        two, three = (i for i in self.peers if i != lead.id)
        # A connection made before there were entries is made again once something is sent on it. That is to be over, or it would pass for being dropped.
        await until(lambda: all(self.servers[i].view().last_applied > 0 for i in self.peers))
        for i in (lead.id, three):
            p = self.servers[i].transport._peers[two]
            p.wake.set()  # as a message to send does
            await asyncio.sleep(0.05)
            await until(lambda: p.secure is not None)
        no = self.file("revoked", f"raft://server/{two}\n")
        self.assertIn(("server", two), [c.name for c in lead.transport._secured.values()])
        for i in (lead.id, three):
            self.servers[i].reload_tls(self.certs.tls(f"server/{i}", revoked=no))
        await until(lambda: all(("server", two) not in [c.name for c in self.servers[i].transport._secured.values()] for i in (lead.id, three)))
        await until(lambda: all(self.servers[i].transport._peers[two].secure is None for i in (lead.id, three)))
        connects = {i: self.servers[i].transport._peers[two].connects for i in (lead.id, three)}
        received = {i: self.servers[i].transport._peers[two].boot for i in (lead.id, three)}
        await until(lambda: any(self.servers[i].view().role == "leader" for i in (lead.id, three)), 10)
        now = next(self.servers[i] for i in (lead.id, three) if self.servers[i].view().role == "leader")
        await now.propose({"k": "b", "v": 1})
        await asyncio.sleep(0.5)  # time to dial it again, more than once
        self.assertNotIn("b", self.servers[two].state_machine.d)  # type: ignore[attr-defined]
        self.assertEqual(connects, {i: self.servers[i].transport._peers[two].connects for i in (lead.id, three)})  # nor dialed
        self.assertEqual(received, {i: self.servers[i].transport._peers[two].boot for i in (lead.id, three)})

    async def test_one_ca_replaces_another(self) -> None:
        lead = await self.cluster()
        c = self.client()
        self.assertEqual(await c.query("a"), 7)
        both = self.both()
        for ca, trust in (("ca", both), ("other", both), ("other", self.certs.path("other.pem"))):  # trust both, change certificates, trust the new
            for i, s in self.servers.items():
                s.reload_tls(self.certs.tls(f"server/{i}", ca=ca, trust=trust))
            c.reload_tls(self.certs.tls("client/billing", ca="other" if trust != both or ca == "other" else "ca", trust=trust))
            await c.call({"k": "a", "v": 7})
        old = self.certs.tls("client/billing")
        at = self.front[lead.id]
        self.assertEqual(await self.refused(at, TLS(old.cert, old.key, both)), b"")
        for s in self.servers.values():
            self.assertEqual({x.side.trust for x in s.transport._secured.values()}, {s.transport.tls.peers.trust})  # type: ignore[union-attr]
        await until(lambda: all(s.view().commit_index == max(x.view().commit_index for x in self.servers.values()) for s in self.servers.values()))

    async def test_a_handshake_begun_with_the_old_keys_is_judged_by_the_new(self) -> None:
        s = await self.cluster(1)
        for line, trust in (("raft://client/a\n", None), ("", self.both())):
            with self.subTest(line=line):
                s.reload_tls(self.certs.tls("server/1"))
                plain = await asyncio.open_connection(*self.front[1])
                self.addCleanup(plain[1].close)
                await until(lambda: len(s.clients) == 1)
                s.reload_tls(self.certs.tls("server/1", revoked=self.file("revoked", line), trust=trust))
                a = Secure(*plain, Keys(self.certs.tls("client/a"), None).dial)
                await a.handshake()
                a.write(HELLO + encode({"id": 1, "op": "query", "query": "a"}))
                try:
                    self.assertEqual(await asyncio.wait_for(a.read(100), 5), b"")
                except ConnectionError:
                    pass
                await until(lambda: len(s.clients) == 0)

    async def test_only_what_was_given_tls_reads_its_files_again(self) -> None:
        s = Server(1, {1: ("127.0.0.1", 1)}, self.certs.path("d"), Store())
        with self.assertRaisesRegex(ValueError, "this server was not given tls"):
            s.reload_tls()
        with self.assertRaisesRegex(ValueError, "this client was not given tls"):
            Client([("127.0.0.1", 1)]).reload_tls(self.certs.tls("client/a"))


if __name__ == "__main__":
    unittest.main()
