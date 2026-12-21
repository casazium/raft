"""A port for clients (DECISIONS.md, "A port for clients"): clients apart from peers, so that peers can sit on a
network clients cannot reach, and nobody on the client port can claim to be a peer."""

import asyncio
import logging
import os
import shutil
import socket
import tempfile
import threading
import unittest
import unittest.mock
from typing import Any, Optional

from raft_kv.client import Client
from raft_kv.errors import OutcomeUnknown
from raft_kv.server import Server
from raft_kv.transport import HELLO_VERSION, Transport, encode

from .dirs import ready
from .test_server import KV, Cluster
from .test_transport import free_ports, until


class ClientPortTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.clusters: list[Cluster] = []

        async def stop() -> None:
            for c in self.clusters:
                for i in list(c.servers):
                    await c.stop(i)

        self.addAsyncCleanup(stop)

    async def cluster(self, client_ports: bool = True) -> Cluster:
        c = Cluster([1, 2, 3], os.path.join(self.root, str(len(self.clusters))))
        self.clusters.append(c)
        if client_ports:
            self.front = {i: ("127.0.0.1", p) for i, p in zip(c.ids, free_ports(3))}
            c.server_options = {"client_addresses": self.front}
        for i in c.ids:
            await c.start(i)
        one = c.servers[1]
        while one.view().role != "leader":
            one._set_timer("election", 0)
            await asyncio.sleep(0.1)
        await until(lambda: all(s.view().leader_id == 1 for s in c.servers.values()))
        await one.propose({"k": "a", "v": 1})
        return c

    async def forge(self, address: tuple[str, int], term: int) -> bytes:
        """Claim to be server 2 and send one AppendEntries of a later term; what came back before the close."""
        r, w = await asyncio.open_connection(*address)
        w.write(encode({"raft": HELLO_VERSION, "from": 2, "boot": 1}))
        w.write(encode({"type": "AppendEntries", "term": term + 5, "leaderId": 2, "prevLogIndex": 0, "prevLogTerm": 0,
                        "entries": [], "leaderCommit": 0, "round": 1}))
        await w.drain()
        try:
            return await asyncio.wait_for(r.read(), 1)
        except TimeoutError:
            return b"still open"
        finally:
            w.close()

    async def test_nobody_on_the_client_port_can_claim_to_be_a_peer(self) -> None:
        c = await self.cluster()
        one = c.servers[1]
        t, refused = one.view().term, one.transport.rejected
        self.assertEqual(await self.forge(self.front[1], t), b"")
        await asyncio.sleep(0.3)
        self.assertEqual((one.view().role, one.view().term, one.transport.rejected), ("leader", t, refused + 1))
        # The same on the peer port, which a client cannot reach once the network keeps it private: taken, as before.
        await self.forge(c.addrs[1], t)
        await until(lambda: one.view().term == t + 5)

    async def test_with_no_client_port_anyone_who_reaches_the_port_can(self) -> None:
        c = await self.cluster(client_ports=False)
        one = c.servers[1]
        t = one.view().term
        await self.forge(c.addrs[1], t)
        await until(lambda: one.view().term == t + 5 and one.view().role == "follower")

    async def test_clients_use_the_client_ports_and_are_sent_to_the_leaders(self) -> None:
        c = await self.cluster()
        async with Client([self.front[3], self.front[2]], attempt_timeout=1) as cl:
            self.assertEqual(await cl.call({"k": "b", "v": 2}), None)
            self.assertEqual(cl.redirects, 1)  # 3 named 1, by its client address
            self.assertEqual(cl._target, self.front[1])
            self.assertEqual(await cl.call({"k": "b", "v": 3}), 2)
        self.assertEqual(c.servers[3]._not_leader().leader_address, self.front[1])

    async def test_a_client_on_the_peer_port_is_refused_and_the_peers_carry_on(self) -> None:
        c = await self.cluster()
        one = c.servers[1]
        before = one.transport.rejected
        async with Client([c.addrs[1]], attempt_timeout=0.5) as cl:
            with self.assertRaises(OutcomeUnknown):
                await cl.call({"k": "a", "v": 9}, timeout=1)
        self.assertGreater(one.transport.rejected, before)
        await one.propose({"k": "a", "v": 2})
        await until(lambda: all(s.state_machine.d == {"a": 2} for s in c.servers.values()))  # type: ignore[attr-defined]

    async def test_another_version_on_the_client_port_is_said_as_a_client_never_as_a_peer(self) -> None:
        c = await self.cluster()
        one = c.servers[1]
        heard: list[Any] = []
        real = one.transport.on_version
        one.transport.on_version = lambda *a: heard.append(a[:2])
        try:
            for hello in ({"raft": HELLO_VERSION + 1, "client": True}, {"raft": HELLO_VERSION + 1, "from": 2},
                          {"raft": HELLO_VERSION, "from": 2, "client": True}, {"raft": HELLO_VERSION}, [1]):
                r, w = await asyncio.open_connection(*self.front[1])
                w.write(encode(hello))
                await w.drain()
                self.assertEqual(await asyncio.wait_for(r.read(), 2), b"")
                w.close()
        finally:
            one.transport.on_version = real
        self.assertEqual(heard, [(None, HELLO_VERSION + 1)])
        self.assertEqual(one.other_versions, {})

    async def test_where_the_client_ports_must_be(self) -> None:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        d = ready(os.path.join(self.root, "x"), 1)
        ok = ("127.0.0.1", 9)
        for bad, why in (({2: ok}, "no address for this server, 1"),
                         ({1: ok}, r"must name the same servers as addresses, \[1, 2\]"),
                         ({1: ok, 2: ("127.0.0.1", 10), 3: ("127.0.0.1", 11)}, "must name the same servers"),
                         ({1: addrs[1], 2: ok}, r"client_addresses of \[1\] are peer addresses"),
                         ({1: ok, 2: list(addrs[1])}, r"client_addresses of \[2\] are peer addresses"),
                         ({1: ok, 2: ok}, "two servers given one client address"),
                         ({1: ok, 2: ("127.0.0.1", 0)}, r"client address of 2, \('127.0.0.1', 0\), is not one"),
                         ({1: ok, 2: ("127.0.0.1", 65536)}, "client address of 2"),
                         ({1: ok, 2: ("127.0.0.1", "9")}, "client address of 2"),
                         ({1: ("0.0.0.0", 9), 2: ok}, "client address of 1"),
                         ({1: ("::", 9), 2: ok}, "client address of 1"),
                         ({1: ("", 9), 2: ok}, "client address of 1")):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, why):
                Server(1, addrs, d, KV(), client_addresses=bad)  # type: ignore[arg-type]
        s = Server(1, addrs, d, KV(), client_addresses={1: ["127.0.0.1", 9], 2: ("::1", 65535)})  # type: ignore[dict-item]
        self.assertEqual(s.client_addresses, {1: ("127.0.0.1", 9), 2: ("::1", 65535)})
        self.assertIsNone(Server(1, addrs, d, KV()).client_addresses)

    async def test_a_client_port_taken_fails_the_start_and_lets_everything_go(self) -> None:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        threads = set(threading.enumerate())
        taken = socket.socket()
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        self.addCleanup(taken.close)
        d = ready(os.path.join(self.root, "x"), 1)
        s = Server(1, addrs, d, KV(), client_addresses={1: taken.getsockname(), 2: ("127.0.0.1", 9)})
        try:
            with self.assertRaises(OSError):
                await s.start()
            with socket.socket() as again:
                again.bind(addrs[1])  # the peer port was let go by the failed start itself
            self.assertIsNone(s._peer_pool)
            await until(lambda: set(threading.enumerate()) <= threads)
        finally:
            await asyncio.wait_for(s.stop(), 10)
        taken.close()
        s = Server(1, addrs, d, KV(), client_addresses={1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", 9)})
        await s.start()  # and the directory
        assert s.client_addresses is not None
        r, w = await asyncio.open_connection(*s.client_addresses[1])
        w.close()
        await asyncio.wait_for(s.stop(), 10)
        with self.assertRaises(OSError):
            await asyncio.open_connection(*s.client_addresses[1])  # closed by the stop

    async def test_no_peer_is_taken_while_the_client_port_may_yet_fail(self) -> None:
        """A peer that dialed between the two listens kept a failed start waiting on it: on 3.12+ for as
        long as it stayed connected, and on 3.11 its connection was left reading after the start failed."""
        p = free_ports(3)
        addrs = {1: ("127.0.0.1", p[0]), 2: ("127.0.0.1", p[1])}
        got: list[Any] = []
        a = Transport(1, addrs, lambda f, m: got.append(m), client_address=("127.0.0.1", p[2]))
        b = Transport(2, addrs, lambda f, m: None)
        real = asyncio.start_server
        dialed: list[bool] = []

        async def second_fails(cb: Any, host: str, port: int, **kw: Any) -> asyncio.Server:
            if port != p[2]:
                return await real(cb, host, port, **kw)
            await b.start()  # the peer dials 1 now
            await asyncio.sleep(0.3)
            dialed.append(bool(a._inbound_from.get(2)))
            raise OSError("the client port is taken")

        with unittest.mock.patch("asyncio.start_server", second_fails):
            with self.assertRaisesRegex(OSError, "client port is taken"):
                await asyncio.wait_for(a.start(), 5)
        try:
            self.assertEqual((dialed, a._inbound_from, a._server), ([False], {}, None))
            await asyncio.sleep(0.3)
            self.assertEqual(got, [])
        finally:
            await a.stop()
            await b.stop()

    async def test_a_leader_with_no_client_address_is_named_without_one(self) -> None:
        c = await self.cluster()
        three = c.servers[3]
        assert three.client_addresses is not None
        del three.client_addresses[1]
        e = three._not_leader()
        self.assertEqual((e.leader_id, e.leader_address), (1, None))


if __name__ == "__main__":
    unittest.main()
