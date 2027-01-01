"""The protocol's version (DECISIONS.md, "The protocol's version"): another one is refused, and said."""

import asyncio
import logging
import os
import shutil
import tempfile
import unittest
from typing import Any
from unittest import mock

from raft_kv import server
from raft_kv.client import Client
from raft_kv.errors import OutcomeUnknown
from raft_kv.transport import HELLO_VERSION, Transport, encode
from raft_kv.wire import SHAPES

from .test_server import Cluster
from .test_transport import free_ports, until

#: Every message of version 1: its fields and the name of each one's check in raft_kv.wire, the optional ones after "|".
VERSION_1 = {
    "RequestVote": "candidateId:nat lastLogIndex:nat lastLogTerm:nat term:nat | preVote:bool transfer:bool",
    "RequestVoteReply": "term:nat voteGranted:bool | preVote:bool",
    "AppendEntries": "entries:entries leaderCommit:nat leaderId:nat prevLogIndex:nat prevLogTerm:nat round:nat "
        "term:nat |",
    "AppendEntriesReply": "matchIndex:nat round:nat success:bool term:nat | applied:nat behind:ms prevLogIndex:nat promise:ms",  # behind, applied: to those that say they take it
    "InstallSnapshot": "config:voters data:str done:bool lastIncludedIndex:nat lastIncludedTerm:nat leaderId:nat "
        "offset:nat round:nat term:nat | skip:bool",  # skip: to those that said applied
    "InstallSnapshotReply": "lastIncludedIndex:nat matchIndex:nat offset:nat round:nat term:nat | promise:ms",
    "TimeoutNow": "leaderId:nat term:nat |",
    "ReadIndex": "id:str term:nat |",
    "ReadIndexReply": "id:str index:index_or_null term:nat |",
    "AtWork": "|",  # sent only to those whose hello says that they take "work"
    "SnapshotTurn": "given:bool |",  # the same with "turns"
}


class ProtocolVersionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.c = Cluster([1, 2, 3], os.path.join(self.root, "c"))

    async def asyncTearDown(self) -> None:
        for i in list(self.c.servers):
            await self.c.stop(i)
        shutil.rmtree(self.root, True)

    async def start(self, i: int, version: int = HELLO_VERSION) -> server.Server:
        """Server i, speaking `version` from its first hello."""
        real = Transport.start

        async def start(t: Transport) -> None:
            t.version = version
            await real(t)

        with mock.patch.object(Transport, "start", start):
            return await self.c.start(i)

    async def hello(self, i: int, *frames: Any) -> bytes:
        """What server i answers a connection that sends these, until it closes it."""
        r, w = await asyncio.open_connection(*self.c.addrs[i])
        try:
            w.write(b"".join(encode(f) for f in frames))
            w.write_eof()
            async with asyncio.timeout(5):
                return await r.read()
        finally:
            w.close()

    async def answer(self, *frames: Any) -> bytes:
        """The first bytes server 1 answers these with, or none if it closes the connection."""
        r, w = await asyncio.open_connection(*self.c.addrs[1])
        try:
            w.write(b"".join(encode(f) for f in frames))
            async with asyncio.timeout(5):
                return await r.read(65536)
        finally:
            w.close()

    def test_a_change_to_the_messages_is_a_decision_about_the_version(self) -> None:
        # Servers refuse a field or a type they do not know. If this fails, a message changed: one that
        # servers already out would refuse, or read otherwise, needs another HELLO_VERSION. Then
        # write down here what the messages are.
        self.assertEqual(HELLO_VERSION, 1)
        def fields(shape: dict[str, Any]) -> str:
            return " ".join(f"{k}:{check.__name__[1:]}" for k, check in sorted(shape.items()))

        self.assertEqual({t: f"{fields(need)} | {fields(may)}".strip() for t, (need, may) in SHAPES.items()}, VERSION_1)

    async def test_a_server_of_another_version_is_refused_by_all_and_every_side_says_so(self) -> None:
        # Before, only at debug level: the cluster ran on two of its three servers, and said nothing.
        with self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            for i in (1, 2):
                await self.start(i)
            self.c.servers[1]._set_timer("election", 0)
            await self.c.leader()
            newer = await self.start(3, 2)
            await until(lambda: all(s.transport.rejected >= 3 for s in self.c.servers.values()))
            await self.c.propose({"k": "a", "v": 1})  # by the two that speak one version
        end = "Neither takes part with the other until both run releases that speak the same one"
        by_level = {n: sorted(r.getMessage() for r in logs.records if r.levelno == n) for n in {r.levelno for r in logs.records}}
        self.assertEqual(by_level.pop(logging.ERROR), [  # each once, however often it dialed
            f"server 1: refused server 3: it speaks protocol version 2, and this server version 1. {end}",
            f"server 2: refused server 3: it speaks protocol version 2, and this server version 1. {end}",
            f"server 3: refused server 1: it speaks protocol version 1, and this server version 2. {end}",
            f"server 3: refused server 2: it speaks protocol version 1, and this server version 2. {end}"])
        told = {a: [f"server {a}: server {b} takes no connection from it, and says: refused server {a}: it speaks protocol version {v}, and this server version {3 - v}"
                    for b in bs] for a, bs, v in ((1, (3,), 1), (2, (3,), 1), (3, (1, 2), 2))}
        self.assertEqual(by_level, {logging.WARNING: told[1] + told[2] + told[3]})
        self.assertEqual([self.c.servers[i].other_versions for i in (1, 2, 3)], [{3: 2}, {3: 2}, {1: 1, 2: 1}])
        self.assertEqual((newer.transport.received, newer.running, newer.failure), (0, True, None))
        self.assertEqual(newer.storage.peers, {})  # nor is anything else in such a hello looked at
        # Upgraded, or put back, it is taken.
        await self.c.stop(3)
        await self.start(3)
        await until(lambda: all(d == {"a": 1} for d in self.c.states().values()) and len(self.c.states()) == 3)
        await until(lambda: all(s.other_versions == {} for s in self.c.servers.values()))

    async def test_another_version_is_refused_before_the_rest_of_its_hello_is_read(self) -> None:
        s = await self.start(1)
        at = 1000.0
        assert s._loop is not None
        with (mock.patch.object(s, "_loop", mock.Mock(wraps=s._loop, time=lambda: at)),
              self.assertLogs("raft_kv.server", logging.WARNING) as logs):

            def said() -> list[str]:
                return [r.getMessage().split(", and")[0] for r in logs.records]

            # Its other fields are another version's to define: form, cluster and voters are not judged.
            odd = {"dir": 7, "cluster": ["x"], "voters": [7, 8, 9]}
            self.assertEqual(await self.hello(1, {"raft": 2, "from": 2, **odd}, {"type": "TimeoutNow", "term": 9, "leaderId": 2}),
                             encode({"refused": "refused server 2: it speaks protocol version 2, and this server version 1"}))
            self.assertEqual(said(), ["server 1: refused server 2: it speaks protocol version 2"])
            self.assertEqual((s.running, s.other_versions, s.mismatched_voters, s.transport.received), (True, {2: 2}, {}, 0))
            # A version that keeps changing: one line a minute, and what a stray sends is cut short.
            for v in (3, 0, -1, 10**400):
                await self.hello(1, {"raft": v, "from": 2})
            self.assertEqual((len(logs.records), s.other_versions), (1, {2: 10**400}))
            at += server.PEER_LOG_EVERY
            await self.hello(1, {"raft": 10**400, "from": 2})
            self.assertEqual(len(logs.records), 2)
            self.assertLess(len(logs.records[1].getMessage()), 300)
            # Another peer is another line, and so is this one's cluster.
            await self.hello(1, {"raft": 2, "from": 3})
            self.assertEqual(said()[2:], ["server 1: refused server 3: it speaks protocol version 2"])
            s.transport.cluster = "orders"
            self.assertIsNotNone(await s._check_hello(2, {"cluster": "billing"}))
            self.assertEqual(len(logs.records), 4)
            # Right once and wrong again: another line, once the time has passed.
            self.assertEqual(s.other_versions, {3: 2})
            at += server.PEER_LOG_EVERY
            await self.hello(1, {"raft": 10**400, "from": 2})
            self.assertEqual(len(logs.records), 5)
            # Not a peer, or not a version: refused, and not worth a line.
            at += server.PEER_LOG_EVERY  # so that a line would be written if it were
            rejected = s.transport.rejected
            for h in ({"raft": 2, "from": 7}, {"raft": 2, "from": "2"}, {"raft": 2, "from": 2.0}, {"raft": 2, "from": [2]}, {"raft": 2}, {"raft": "2", "from": 2},
                      {"raft": 2.5, "from": 2}, {"raft": None, "client": True}, {"raft": 2, "client": 1}):
                await self.hello(1, h)
            self.assertEqual((len(logs.records), s.transport.rejected), (5, rejected + 9))

    async def test_a_client_of_another_version_is_refused_and_said_once_a_while(self) -> None:
        s = await self.start(1)
        at = 1000.0
        with (mock.patch.object(s, "_loop", mock.Mock(wraps=s._loop, time=lambda: at)),
              self.assertLogs("raft_kv.server", logging.WARNING) as logs):
            for v in (2, 2, 3):
                self.assertEqual(await self.hello(1, {"raft": v, "client": True}, {"id": 1, "op": "register"}), b"")
            self.assertEqual([(r.levelno, r.getMessage()) for r in logs.records], [
                (logging.WARNING, "server 1: refused a client at 127.0.0.1: it speaks protocol version 2, and this server version 1. "
                                  "The older of the two must be upgraded")])
            at += server.PEER_LOG_EVERY - 0.1
            await self.hello(1, {"raft": 2, "client": True})
            self.assertEqual(len(logs.records), 1)
            at += 0.1
            await self.hello(1, {"raft": 2, "client": True})  # it may be another client: said again
            self.assertEqual(len(logs.records), 2)
            at += server.PEER_LOG_EVERY
            await self.hello(1, {"raft": 10**400, "client": True})
            self.assertEqual(len(logs.records), 3)
            self.assertLess(len(logs.records[2].getMessage()), 300)
        self.assertEqual(s.other_versions, {})
        s._other_version(None, 2, None)  # gone before its address was asked for: said, or not, without an error

    async def test_a_clients_hello_is_exactly_that(self) -> None:
        await self.start(1)
        bad = {"id": 1, "op": "nothing"}
        self.assertIn(b"BadRequest", await self.answer({"raft": 1, "client": True}, bad))
        # Equal to it in Python: 1 == 1.0 == True. These were served.
        for h in ({"raft": True, "client": True}, {"raft": 1.0, "client": True}, {"raft": 1, "client": 1}, {"raft": 1, "client": 1.0},
                  {"raft": 1, "client": True, "more": 1}, {"raft": 1, "client": False}):
            with self.subTest(hello=h):
                self.assertEqual(await self.answer(h, bad), b"")

    async def test_a_client_refused_for_its_version_gives_up_in_its_time(self) -> None:
        self.c = Cluster([1], os.path.join(self.root, "one"))
        await self.start(1, 2)
        await self.c.leader()
        with self.assertLogs("raft_kv.server", logging.WARNING):
            async with Client([self.c.addrs[1]]) as k:
                async with asyncio.timeout(3):
                    with self.assertRaises(OutcomeUnknown):
                        await k.call({"k": "a", "v": 1}, timeout=0.5)
        self.assertEqual(self.c.states(), {1: {}})

    async def test_a_transport_without_on_version_still_refuses(self) -> None:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        got: list[Any] = []
        t = Transport(1, addrs, lambda frm, m: got.append(m))
        await t.start()
        try:
            r, w = await asyncio.open_connection(*addrs[1])
            w.write(encode({"raft": 2, "from": 2}) + encode({"type": "TimeoutNow", "term": 1, "leaderId": 2}))
            w.write_eof()
            async with asyncio.timeout(5):
                self.assertIn(b"it speaks protocol version 2", await r.read())
            w.close()
            self.assertEqual((t.rejected, got), (1, []))
        finally:
            await t.stop()


if __name__ == "__main__":
    unittest.main()
