"""raft_kv.client against clusters on localhost: redirects, failover, and each command applied once."""

import asyncio
import logging
import os
import random
import shutil
import tempfile
import time
import unittest
from collections import OrderedDict
from typing import Any, Callable, Optional, cast
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.client import Client
from raft_kv.errors import BadRequest, BadResult, CommandFailed, NotLeader, OutcomeUnknown, QueryFailed, SessionExpired, SessionLimit
from raft_kv.server import Server, _encode_response
from raft_kv.transport import encode, read_frame

from .dirs import ready
from .test_server import MOVE_LEADER, move_leader
from .test_transport import free_ports, until

logging.getLogger("raft_kv.server").setLevel(logging.CRITICAL)


class Tokens:
    """Applies {"add": token}, keeping every token in order; a token applied twice is visible."""

    def __init__(self) -> None:
        self.tokens: list[str] = []

    def apply(self, c: Any) -> Any:
        if c == "fail":
            raise ValueError("asked to fail")
        if c == "set":
            self.tokens.append("set")
            return {1}  # applied, but not JSON
        if type(c) is dict and "deep" in c:  # a result nested c["deep"] levels
            self.tokens.append("deep")
            v: Any = "x"
            for _ in range(c["deep"]):
                v = [v]
            return v
        self.tokens.append(c["add"])
        return len(self.tokens)

    def snapshot(self) -> Any:
        return list(self.tokens)

    def restore(self, data: Any) -> None:
        self.tokens = list(data)

    def query(self, q: Any) -> Any:
        if q == "count":
            return len(self.tokens)
        if q == "tokens":
            return list(self.tokens)
        if type(q) is dict and "echo" in q:
            return q["echo"]
        if type(q) is dict and "fail" in q:
            raise ValueError(q["fail"])
        raise KeyError(q)


class ConnTest(unittest.IsolatedAsyncioTestCase):
    """One connection, against a server that hangs up instead of answering."""

    async def test_a_request_in_flight_fails_when_the_server_hangs_up_and_later_ones_fail_at_once(self) -> None:
        from raft_kv.client import _Conn

        got: list[Any] = []

        async def hang_up(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            got.append(await read_frame(reader, 1 << 20))  # the hello
            got.append(await read_frame(reader, 1 << 20))  # the request, never answered
            writer.close()

        server = await asyncio.start_server(hang_up, "127.0.0.1", 0)
        self.addCleanup(server.close)
        addr = server.sockets[0].getsockname()[:2]
        c = _Conn(addr, 1 << 20)
        await c.open(1.0)
        self.addAsyncCleanup(c.close)
        with self.assertRaisesRegex(ConnectionError, "closed"):
            await c.request({"op": "get", "key": "k"}, 5.0)
        self.assertEqual(got[1], {"op": "get", "key": "k", "id": 1})
        self.assertTrue(c.closed)
        self.assertEqual(c.pending, {})
        with self.assertRaisesRegex(ConnectionError, "connection to .* closed"):
            await c.request({"op": "get", "key": "k"}, 5.0)
        self.assertEqual(c.next_id, 1)  # refused before an id was spent

    async def test_a_request_cancelled_as_the_connection_closes_does_not_strand_the_others(self) -> None:
        from raft_kv.client import _Conn

        async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await asyncio.sleep(10)

        server = await asyncio.start_server(hold, "127.0.0.1", 0)
        self.addCleanup(server.close)
        c = _Conn(server.sockets[0].getsockname()[:2], 1 << 20)
        await c.open(1.0)
        self.addAsyncCleanup(c.close)
        t1 = asyncio.ensure_future(c.request({"op": "get"}, 5.0))
        t2 = asyncio.ensure_future(c.request({"op": "get"}, 5.0))
        await until(lambda: len(c.pending) == 2)
        # In one step: the connection ends and t1's caller gives up, so t1's future is already
        # cancelled, and still pending, when the reader fails what is left.
        assert isinstance(c.reader, asyncio.StreamReader)
        c.reader.feed_eof()
        t1.cancel()
        with self.assertRaisesRegex(ConnectionError, "closed"):
            await asyncio.wait_for(t2, 1.0)  # failed at once, not left to its 5 s timeout
        with self.assertRaises(asyncio.CancelledError):
            await t1
        assert c.task is not None
        await c.task
        self.assertIsNone(c.task.exception())  # the reader ended cleanly

    async def test_a_retry_that_names_no_other_server_stays_on_the_same_one(self) -> None:
        # ProposalLost and ReadAborted are retried where they came from: only NotLeader,
        # ServerStopped and OutcomeUnknown move the client on. In the full suite this path was
        # reached only by timing, so CI's coverage of it varied (DECISIONS.md, "Coverage that
        # varied by timing").
        got: list[Any] = []
        answers: list[dict[str, Any]] = [{"error": "ProposalLost", "message": "x"},
                                         {"error": "ReadAborted", "message": "y"}, {"ok": 7}]

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await read_frame(reader, 1 << 20)  # the hello
            for a in answers:
                req = await read_frame(reader, 1 << 20)
                assert isinstance(req, dict)
                got.append(req)
                writer.write(encode({**a, "id": req["id"]}))
            await asyncio.sleep(10)

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        self.addCleanup(server.close)
        addr = server.sockets[0].getsockname()[:2]
        (unused,) = free_ports(1)  # where the client would go next; nothing listens there
        c = Client([addr, ("127.0.0.1", unused)], retry_pause=0.01)
        self.addAsyncCleanup(c.close)
        self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 7)
        self.assertEqual([r["op"] for r in got], ["query"] * 3)
        self.assertEqual((c.attempts, c.redirects, c._turn, c._target), (3, 0, 0, tuple(addr)))

    async def _fake(self, answer: Callable[[tuple[str, int]], dict[str, Any]]) -> tuple[tuple[str, int], list[Any]]:
        """A server answering every request with answer(its own address); returns that and the requests."""
        got: list[Any] = []

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await read_frame(reader, 1 << 20)  # the hello
                while True:
                    req = await read_frame(reader, 1 << 20)
                    if not isinstance(req, dict):
                        return
                    got.append(req)
                    writer.write(encode({**answer(addr), "id": req["id"]}))
            finally:
                writer.close()

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        self.addCleanup(server.close)
        addr = cast(tuple[str, int], tuple(server.sockets[0].getsockname()[:2]))
        return addr, got


    async def test_an_answer_that_may_mean_a_lost_leader_moves_the_client_to_the_next_server(self) -> None:
        # NotLeader (naming no leader, the server itself or a malformed address), ServerStopped
        # and OutcomeUnknown each send the client to the next address; NotLeader naming another
        # server sends it there, as a redirect. Before this test, OutcomeUnknown moving the
        # client on was caught only by a real-process test (DECISIONS.md, "Answers that move
        # the client on").
        fake = self._fake
        cases: list[tuple[str, Callable[[tuple[str, int]], dict[str, Any]], int]] = [
            ("NotLeader naming no leader", lambda me: {"error": "NotLeader", "message": "x"}, 0),
            ("NotLeader naming itself", lambda me: {"error": "NotLeader", "message": "x", "address": list(me)}, 0),
            ("NotLeader naming a malformed address",
             lambda me: {"error": "NotLeader", "message": "x", "address": [me[0], me[1], 0]}, 0),
            ("ServerStopped", lambda me: {"error": "ServerStopped", "message": "x"}, 0),
            ("OutcomeUnknown", lambda me: {"error": "OutcomeUnknown", "message": "x"}, 0),
        ]
        for name, answer, redirects in cases:
            with self.subTest(name):
                first, got1 = await fake(answer)
                second, got2 = await fake(lambda me: {"ok": 7})
                c = Client([first, second], retry_pause=0.01)
                self.addAsyncCleanup(c.close)
                self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 7)
                self.assertEqual((len(got1), len(got2)), (1, 1))
                self.assertEqual((c.attempts, c.redirects, c._turn, c._target), (2, redirects, 1, second))
        with self.subTest("NotLeader naming another server"):
            second, got2 = await fake(lambda me: {"ok": 7})
            first, got1 = await fake(lambda me: {"error": "NotLeader", "message": "x", "address": list(second)})
            third, got3 = await fake(lambda me: {"ok": 8})
            c = Client([first, third, second], retry_pause=0.01)
            self.addAsyncCleanup(c.close)
            self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 7)
            self.assertEqual((len(got1), len(got2), len(got3)), (1, 1, 0))
            self.assertEqual((c.attempts, c.redirects, c._turn, c._target), (2, 1, 0, second))
        with self.subTest("a server redirected to that then stops"):
            # The client was at the first address in turn and went to the second by redirect: when
            # the second fails, the next in turn is the second itself, so it is skipped.
            second, got2 = await fake(lambda me: {"error": "ServerStopped", "message": "x"})
            first, got1 = await fake(lambda me: {"error": "NotLeader", "message": "x", "address": list(second)})
            third, got3 = await fake(lambda me: {"ok": 9})
            c = Client([first, second, third], retry_pause=0.01)
            self.addAsyncCleanup(c.close)
            self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 9)
            self.assertEqual((len(got1), len(got2), len(got3)), (1, 1, 1))
            self.assertEqual((c.attempts, c.redirects, c._turn, c._target), (3, 1, 2, third))

    async def test_a_server_that_cannot_be_reached_moves_the_client_on(self) -> None:
        # A connection refused is a failure like ServerStopped: the client goes to the next
        # address. Without this test, a client that stayed on a dead address went unnoticed by
        # the whole suite (DECISIONS.md, "Answers that move the client on").
        (dead,) = free_ports(1)
        live, got = await self._fake(lambda me: {"ok": 7})
        c = Client([("127.0.0.1", dead), live], retry_pause=0.01)
        self.addAsyncCleanup(c.close)
        self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 7)
        self.assertEqual(len(got), 1)
        self.assertEqual((c.attempts, c.redirects, c._turn, c._target), (2, 0, 1, live))

    async def test_two_calls_failing_at_one_server_move_the_client_on_once(self) -> None:
        # Concurrent calls that fail at the same server each report it; only the first moves the
        # client on, so the second does not skip the next server (it would go straight to the
        # third). The retry pause is long so that both have failed before either tries again.
        (dead,) = free_ports(1)
        second, got2 = await self._fake(lambda me: {"ok": 2})
        third, got3 = await self._fake(lambda me: {"ok": 3})
        c = Client([("127.0.0.1", dead), second, third], retry_pause=0.5)
        self.addAsyncCleanup(c.close)
        a = await asyncio.wait_for(asyncio.gather(c._send({"op": "query"}), c._send({"op": "query"})), 5.0)
        self.assertEqual(a, [2, 2])
        self.assertEqual((len(got2), len(got3)), (2, 0))
        self.assertEqual((c.attempts, c._turn, c._target), (4, 1, second))

    async def test_the_client_pauses_before_each_retry_but_not_a_first_redirect(self) -> None:
        # A redirect is followed at once; a second one in the same call means the servers' views are
        # stale, so the client waits retry_pause first. Every other retry (a server it cannot reach,
        # an answer that moves it on, one retried where it came from) waits retry_pause too. The
        # pauses are counted, not timed: the pause is a value nothing else sleeps for. Before this
        # test, a pause dropped or moved changed no test's result (DECISIONS.md, "Retry pauses,
        # counted").
        pause = 0.0123
        real_sleep = asyncio.sleep
        pauses: list[float] = []

        async def sleep(delay: float, *a: Any, **k: Any) -> Any:
            if delay == pause:
                pauses.append(delay)
            return await real_sleep(delay, *a, **k)

        def script(*answers: Callable[[], dict[str, Any]]) -> Callable[[tuple[str, int]], dict[str, Any]]:
            it = iter(answers)
            return lambda me: next(it)()

        def to(addr: tuple[str, int]) -> Callable[[], dict[str, Any]]:
            return lambda: {"error": "NotLeader", "message": "x", "address": list(addr)}

        def give(answer: dict[str, Any]) -> Callable[[], dict[str, Any]]:
            return lambda: answer

        ok = give({"ok": 7})
        (dead,) = free_ports(1)

        async def run(name: str, addresses: list[tuple[str, int]], redirects: int, attempts: int,
                      want: list[float]) -> None:
            with self.subTest(name):
                pauses.clear()
                c = Client(addresses, retry_pause=pause)
                self.addAsyncCleanup(c.close)
                with mock.patch("asyncio.sleep", sleep):
                    self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 7)
                self.assertEqual((c.attempts, c.redirects), (attempts, redirects))
                self.assertEqual(pauses, want)

        # One redirect: no pause.
        b, _ = await self._fake(lambda me: {"ok": 7})
        a, _ = await self._fake(lambda me: to(b)())
        await run("one redirect", [a, b], 1, 2, [])
        # Two servers naming each other: the second redirect waits, the first does not.
        holder: dict[str, tuple[str, int]] = {}
        a2, _ = await self._fake(script(lambda: to(holder["b"])(), ok))
        b2, _ = await self._fake(lambda me: to(a2)())
        holder["b"] = b2
        await run("a second redirect", [a2, b2], 2, 3, [pause])
        # Three redirects: the second and the third wait.
        a3, _ = await self._fake(script(lambda: to(holder["b3"])(), lambda: to(holder["b3"])()))
        b3, _ = await self._fake(script(lambda: to(a3)(), ok))
        holder["b3"] = b3
        await run("a third redirect", [a3, b3], 3, 4, [pause, pause])
        # A server that cannot be reached: one pause, then the next address.
        live, _ = await self._fake(lambda me: {"ok": 7})
        await run("a server that cannot be reached", [("127.0.0.1", dead), live], 0, 2, [pause])
        # An answer that moves the client on, including NotLeader naming no leader or the server
        # itself (a move-on, not a redirect): one pause each.
        for name, answer in [("ServerStopped", {"error": "ServerStopped", "message": "x"}),
                             ("OutcomeUnknown", {"error": "OutcomeUnknown", "message": "x"}),
                             ("NotLeader naming no leader", {"error": "NotLeader", "message": "x"})]:
            second, _ = await self._fake(lambda me: {"ok": 7})
            first, _ = await self._fake(script(give(answer)))
            await run(name, [first, second], 0, 2, [pause])
        second, _ = await self._fake(lambda me: {"ok": 7})
        first, _ = await self._fake(lambda me: to(me)())
        await run("NotLeader naming itself", [first, second], 0, 2, [pause])
        # Answers retried where they came from: one pause each.
        one, _ = await self._fake(script(lambda: {"error": "ProposalLost", "message": "x"},
                                         lambda: {"error": "ReadAborted", "message": "y"}, ok))
        await run("answers retried in place", [one], 0, 3, [pause, pause])
        # A final answer at once: no pause at all.
        one, _ = await self._fake(lambda me: {"ok": 7})
        await run("an answer at once", [one], 0, 1, [])

    async def test_redirects_are_counted_per_call_and_every_failed_attempt_pauses(self) -> None:
        # The first test's scenarios each make one call with one kind of retry. Here: redirects are
        # counted per call, not over the client's life; a move-on between two redirects neither
        # resets the count nor adds to it; and an attempt that times out or whose server hangs up
        # pauses like one refused. Each of these survived the first test (DECISIONS.md, "Retry
        # pauses, counted").
        pause = 0.0123
        real_sleep = asyncio.sleep
        pauses: list[float] = []

        async def sleep(delay: float, *a: Any, **k: Any) -> Any:
            if delay == pause:
                pauses.append(delay)
            return await real_sleep(delay, *a, **k)

        def to(addr: tuple[str, int]) -> dict[str, Any]:
            return {"error": "NotLeader", "message": "x", "address": list(addr)}

        async def call(name: str, c: Client, attempts: int, redirects: int, want: list[float]) -> None:
            with self.subTest(name):
                pauses.clear()
                with mock.patch("asyncio.sleep", sleep):
                    self.assertEqual(await asyncio.wait_for(c._send({"op": "query"}), 5.0), 7)
                self.assertEqual((c.attempts, c.redirects), (attempts, redirects))
                self.assertEqual(pauses, want)

        def client(addresses: list[tuple[str, int]], **kw: Any) -> Client:
            c = Client(addresses, retry_pause=pause, **kw)
            self.addAsyncCleanup(c.close)
            return c

        # Two calls, one redirect each: neither waits, though the client has now been redirected twice.
        b, _ = await self._fake(lambda me: {"ok": 7})
        a, _ = await self._fake(lambda me: to(b))
        c = client([a, b])
        await call("a first call's redirect", c, 2, 1, [])
        c._target = a
        await call("a second call's redirect", c, 4, 2, [])
        # A redirect, a move-on, a redirect: the move-on pauses, and the second redirect waits too.
        d, _ = await self._fake(lambda me: {"ok": 7})
        z, _ = await self._fake(lambda me: to(d))
        y, _ = await self._fake(lambda me: {"error": "ServerStopped", "message": "x"})
        x, _ = await self._fake(lambda me: to(y))
        await call("a move-on between two redirects", client([x, y, z]), 4, 2, [pause, pause])
        # NotLeader naming no leader is a move-on, not a redirect: the redirect after it is the
        # call's first, and does not wait.
        d, _ = await self._fake(lambda me: {"ok": 7})
        y, _ = await self._fake(lambda me: to(d))
        x, _ = await self._fake(lambda me: {"error": "NotLeader", "message": "x"})
        await call("a move-on, then a redirect", client([x, y]), 3, 1, [pause])

        # An attempt that times out, and a server that hangs up mid-request: one pause each.
        async def silent(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            try:
                await r.read()
            finally:
                w.close()

        async def hang_up(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            await read_frame(r, 1 << 20)  # the hello
            await read_frame(r, 1 << 20)  # the request
            w.close()

        for name, handler in [("an attempt that times out", silent), ("a server that hangs up", hang_up)]:
            server = await asyncio.start_server(handler, "127.0.0.1", 0)
            self.addCleanup(server.close)
            bad = cast(tuple[str, int], tuple(server.sockets[0].getsockname()[:2]))
            live, _ = await self._fake(lambda me: {"ok": 7})
            await call(name, client([bad, live], attempt_timeout=0.1), 2, 0, [pause])

    def test_a_client_needs_at_least_one_address(self) -> None:
        with self.assertRaisesRegex(ValueError, "no server addresses"):
            Client([])


class ClientTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2, 3), free_ports(3))}
        self.servers: dict[int, Server] = {}
        self.clients: list[Client] = []
        self.leaders_found = 0
        self.background: list["asyncio.Future[Any]"] = []

    async def asyncTearDown(self) -> None:
        for t in self.background:
            t.cancel()
        for c in self.clients:
            await c.close()
        for s in list(self.servers.values()):
            await s.stop()
        shutil.rmtree(self.root, True)

    async def start(self, i: int, **kw: Any) -> Server:
        s = Server(i, self.addrs, ready(os.path.join(self.root, str(i)), i), Tokens(), RaftConfig(random=random.random, batch=True),
                   sync_mode="fsync", transport_options={"backoff_max": 0.05}, **kw)
        await s.start()
        self.servers[i] = s
        return s

    async def cluster(self, **kw: Any) -> None:
        for i in self.addrs:
            await self.start(i, **kw)

    def client(self, **kw: Any) -> Client:
        c = Client(list(self.addrs.values()), **kw)
        self.clients.append(c)
        return c

    async def leader(self) -> Server:
        found: list[Server] = []

        def one() -> bool:
            found[:] = [s for s in self.servers.values() if s.running and s.view().role == "leader"]
            return bool(found)

        await until(one)
        leader = max(found, key=lambda s: s.view().term)
        self.leaders_found += 1
        if self.leaders_found == MOVE_LEADER:  # RAFT_TEST_MOVE_LEADER, as in test_server
            await move_leader(self.servers, leader, self.background)
        return leader

    def tokens(self, i: int) -> list[str]:
        return cast(list[str], self.servers[i].state_machine.tokens)  # type: ignore[attr-defined]

    async def propose(self, command: Any) -> Any:
        """Server.propose on whichever server leads. NotLeader applies nothing, so it is retried on
        the next leader: leadership may move after a test has found it (RAFT_TEST_MOVE_LEADER)."""
        for _ in range(20):
            try:
                return await (await self.leader()).propose(command)
            except NotLeader:
                await asyncio.sleep(0.05)
        self.fail("no leader took the proposal")

    async def test_calls_and_queries_reach_the_leader_from_any_first_address(self) -> None:
        await self.cluster()
        leader = await self.leader()
        follower = next(a for i, a in self.addrs.items() if i != leader.id)
        c = Client([follower] + [a for a in self.addrs.values() if a != follower])
        self.clients.append(c)
        results = await asyncio.gather(*[c.call({"add": f"t{n}"}) for n in range(100)])
        self.assertEqual(sorted(results), list(range(1, 101)))
        self.assertEqual(await c.query("count"), 100)
        self.assertEqual(sorted(await c.query("tokens")), sorted(f"t{n}" for n in range(100)))
        with self.assertRaises(QueryFailed):
            await c.query("nothing")
        with self.assertRaises(CommandFailed):
            await c.call("fail")
        self.assertEqual(await c.call({"add": "after"}), 101)  # a failed command leaves the session usable
        if c.redirects == 0:
            # Leadership moved to the server the client started at before its first call: start
            # another client at a server that does not lead now.
            leader = await self.leader()
            follower = next(a for i, a in self.addrs.items() if i != leader.id)
            again = Client([follower] + [a for a in self.addrs.values() if a != follower])
            self.clients.append(again)
            self.assertEqual(await again.call({"add": "again"}), 102)
            c = again
        self.assertGreaterEqual(c.redirects, 1)  # the follower named the leader

    async def test_a_retry_after_a_lost_answer_is_not_applied_again(self) -> None:
        # Servers answer each odd-numbered command late the first time, after the client's attempt
        # timeout: so the client sends those twice, and the log holds the repeats.
        await self.cluster()
        delayed: set[tuple[str, int]] = set()
        for s in self.servers.values():
            real = s._propose_remote  # what a remote client's command goes through

            async def slow(client: str, seq: int, command: Any, timeout: float, owner: Any = None, real: Any = real) -> Any:
                r = await real(client, seq, command, timeout, owner)
                if seq % 2 and (client, seq) not in delayed:
                    # Odd commands: the first answer arrives after the client gave up on it.
                    delayed.add((client, seq))
                    await asyncio.sleep(1.0)
                return r

            s._propose_remote = slow  # type: ignore[method-assign]
        c = self.client(attempt_timeout=0.2)  # waits 0.7 s per attempt in all (the server's 0.2 + 0.5)
        results = await asyncio.gather(*[c.call({"add": f"t{n}"}) for n in range(40)])
        await until(lambda: all(len(self.tokens(i)) == 40 for i in self.servers))
        for i in self.servers:
            self.assertEqual(sorted(self.tokens(i)), sorted(f"t{n}" for n in range(40)))  # each once
            # Repeats reached the log, and were skipped: every replica applies them.
            self.assertGreater(self.servers[i].sessions.duplicates, 0)
        self.assertEqual(sorted(results), list(range(1, 41)))
        self.assertGreaterEqual(len(delayed), 16)
        self.assertGreater(c.attempts, 40 + 16)

    async def test_commands_go_on_through_leader_failures_and_none_applies_twice(self) -> None:
        await self.cluster()
        c = self.client(attempt_timeout=0.5)
        done: list[str] = []
        unknown: list[str] = []
        stop = False

        async def writer(w: int) -> None:
            n = 0
            while not stop:
                t = f"w{w}-{n}"
                n += 1
                try:
                    await c.call({"add": t}, timeout=5)
                    done.append(t)
                except OutcomeUnknown:
                    unknown.append(t)

        async def more() -> None:
            """Commands go on: counted, not timed, since how many a second is the disk's to say."""
            n = len(done)
            await until(lambda: len(done) >= n + 8, 30)

        tasks = [asyncio.create_task(writer(w)) for w in range(4)]
        for _ in range(3):
            await more()
            old = await self.leader()
            await old.stop()
            del self.servers[old.id]
            await more()  # without it
            await self.start(old.id)
        await more()
        stop = True
        await asyncio.gather(*tasks)
        await until(lambda: len({len(self.tokens(i)) for i in self.servers}) == 1, 10)
        applied = self.tokens(next(iter(self.servers)))
        self.assertEqual(len(applied), len(set(applied)), "a token applied twice")
        self.assertTrue(set(done) <= set(applied), "an acknowledged command is missing")
        self.assertTrue(set(applied) <= set(done) | set(unknown), "a command nobody sent")
        for i in self.servers:
            self.assertEqual(self.tokens(i), applied)

    async def test_an_evicted_session_is_reported_not_reapplied(self) -> None:
        await self.cluster(max_sessions=1, session_idle=0)
        a, b = self.client(sessions=1), self.client(sessions=1)
        await a.call({"add": "a1"})
        await b.call({"add": "b1"})  # registering b evicts a
        with self.assertRaises(SessionExpired):
            await a.call({"add": "a2"})
        self.assertIsInstance(SessionExpired("x"), OutcomeUnknown)
        self.assertEqual(await a.call({"add": "a3"}), 3)  # a fresh session
        await until(lambda: all(self.tokens(i) == ["a1", "b1", "a3"] for i in self.servers))

    async def test_a_session_in_use_is_not_evicted_a_new_one_is_refused(self) -> None:
        await self.cluster(max_sessions=1, session_idle=30)
        a, b = self.client(sessions=1), self.client(sessions=1)
        await a.call({"add": "a1"})
        with self.assertRaises(SessionLimit):
            await b.call({"add": "b1"})
        self.assertEqual(await a.call({"add": "a2"}), 2)  # a's session survived b's attempt

        def skew(seconds: float) -> None:
            for s in self.servers.values():
                s.wall_clock = lambda: time.time() + seconds

        # Thirty-one seconds on, a calls again, which keeps its session: b is still refused.
        skew(31)
        self.assertEqual(await a.call({"add": "a3"}), 3)
        with self.assertRaises(SessionLimit):
            await b.call({"add": "b1"})
        # Another thirty-one seconds without a call, and a has been idle long enough to go.
        skew(62)
        self.assertEqual(await b.call({"add": "b2"}), 4)
        with self.assertRaises(SessionExpired):
            await a.call({"add": "a4"})
        done = ["a1", "a2", "a3", "b2"]
        await until(lambda: all(self.tokens(i) == done for i in self.servers), 10)
        await until(lambda: all(s.sessions.refused == 2 and s.sessions.evicted == 1 for s in self.servers.values()), 10)

    async def test_session_idle_is_checked_and_sent_in_milliseconds(self) -> None:
        for bad in (-1, -0.001, 0.0004, float("nan"), float("inf"), True, "60", 10**400, (1 << 53) // 1000 + 1):
            with self.assertRaises(ValueError, msg=repr(bad)):
                await self.start(1, session_idle=bad)
        sent: list[Any] = []

        async def capture(entry: dict[str, Any], timeout: Optional[float], local: bool = False, copy: bool = True) -> Any:
            sent.append(entry)
            return "1"

        for idle, ms in ((0, 0), (0.001, 1), (0.03, 30), (30, 30_000), (2.5, 2500)):
            srv = Server(1, self.addrs, os.path.join(self.root, f"v{ms}"), Tokens(), session_idle=idle)
            srv._propose_entry = capture  # type: ignore[method-assign]
            srv.wall_clock = lambda: 1234.5678
            await srv.register()
            self.assertEqual(sent[-1], {"register": {"max": 10_000, "idle": ms}, "at": 1234567})
        for clock, at in ((-5.0, 0), (1e300, 1 << 53)):
            srv.wall_clock = lambda: clock
            await srv.propose_in_session("1", 1, "x")
            self.assertEqual(sent[-1]["at"], at)

    async def test_malformed_requests_get_bad_request_and_the_connection_survives(self) -> None:
        await self.cluster()
        leader = await self.leader()
        r, w = await asyncio.open_connection(*self.addrs[leader.id])
        w.write(encode({"raft": 1, "client": True}))
        reqs = [
            {"id": 1, "op": "nope"},
            {"id": 2, "op": "command", "client": "c", "seq": 0, "command": 1},
            {"id": 3, "op": "command", "client": "c", "seq": 1},
            {"id": 4, "op": "register", "client": "mine"},  # ids are handed out, not chosen
            {"id": 5, "op": "query", "query": "count", "timeout": 1e9},
            {"op": "query", "query": "count"},
            [1, 2],
        ]
        for q in reqs:
            w.write(encode(q))
        await w.drain()
        got: list[Any] = []
        async with asyncio.timeout(5):
            while len(got) < len(reqs):
                got.append(await read_frame(r, 1 << 20))
        self.assertEqual(sorted((str(x["id"]), x["error"]) for x in got),
                         sorted([(str(i), "BadRequest") for i in (1, 2, 3, 4, 5)] + [("None", "BadRequest")] * 2))
        # The connection still works.
        async with asyncio.timeout(5):
            w.write(encode({"id": 6, "op": "register"}))
            reg = await read_frame(r, 1 << 20)
            assert reg is not None
            # Any well-formed answer to 6 shows the connection survived. It is NotLeader if
            # leadership has moved since this test found the leader (a failure on a GitHub Linux
            # runner, 3.15, was an error reply of unrecorded kind; RAFT_TEST_MOVE_LEADER=1 gives
            # this one): then the register and command go to whichever server leads.
            self.assertEqual(reg["id"], 6, reg)
            self.assertTrue("ok" in reg or reg.get("error") == "NotLeader", reg)
            for _ in range(5):
                if "ok" in reg:
                    w.write(encode({"id": 7, "op": "command", "client": reg["ok"], "seq": 1, "command": {"add": "ok"}}))
                    ans = await read_frame(r, 1 << 20)
                    if ans is not None and ans.get("error") != "NotLeader":
                        self.assertEqual(ans, {"id": 7, "ok": 1})  # NotLeader: nothing was applied
                        break
                w.close()
                now = await self.leader()
                r, w = await asyncio.open_connection(*self.addrs[now.id])
                w.write(encode({"raft": 1, "client": True}) + encode({"id": 6, "op": "register"}))
                reg = await read_frame(r, 1 << 20)
                assert reg is not None
            else:
                self.fail(f"no leader took the register and command; last answer {reg!r}")
        w.close()
        self.assertTrue(leader.running)
        with self.assertRaises(ValueError):  # refused by the client before it is sent
            await self.client().call({"x": float("nan")})

    async def test_deep_or_oversized_commands_are_refused_and_stop_nothing(self) -> None:
        # The review's reproduction: ~980 levels parsed fine at the protocol boundary and then
        # overflowed the stack when the node persisted it, stopping the leader and a follower.
        await self.cluster()
        c = self.client()
        leader = await self.leader()
        for depth in (65, 980, 100_000):
            # The leader found now: with RAFT_TEST_MOVE_LEADER=1 the first one found has already
            # handed over, and these frames must reach the server that would persist them.
            leader = await self.leader()
            r, w = await asyncio.open_connection(*self.addrs[leader.id])
            w.write(encode({"raft": 1, "client": True}))
            text = '{"id":1,"op":"command","client":"1","seq":1,"command":' + "[" * depth + "]" * depth + "}"
            w.write(len(text).to_bytes(4, "big") + text.encode())
            await w.drain()
            async with asyncio.timeout(5):
                resp = await read_frame(r, 1 << 20)
            w.close()
            if resp is not None:  # 100,000 levels does not parse on 3.11 (the connection closes); on 3.15 it does
                self.assertEqual(resp["error"], "BadRequest", depth)
        # A request whose id is not an integer is refused, the id echoed if it can be written. A deep
        # one could not (3.15 reads 100,000 levels and writes fewer): the answer failed to encode, the
        # client got none, and the task died (the review). Built without json, so every version meets it.
        deep: list[Any] = []
        for _ in range(100_000):
            deep = [deep]
        leader = await self.leader()
        for rid, echoed in ((deep, None), ([[[[1]]]], [[[[1]]]]), ("x", "x"), (1.5, 1.5)):
            resp = await leader._client_request({"id": rid, "op": "register"}, lambda n: None)
            self.assertEqual((resp["id"], resp["error"]), (echoed, "BadRequest"))
            _encode_response(resp)
        with self.assertRaises(BadRequest):
            await c.call({"add": "x" * (leader.max_command_bytes + 1)})
        with self.assertRaises(BadRequest):
            await c.query([[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[["deep"]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]])
        self.assertEqual(await c.call({"add": "y" * (leader.max_command_bytes - 100)}), 1)
        # In process, a command nested through tuples or subclasses is refused at the cap too: it
        # passed it, json wrote it 600 deep, and the leader stopped when storage refused it (the
        # review).
        class L(list):  # type: ignore[type-arg]
            pass
        for wrap in (lambda v: (v,), lambda v: L([v]), lambda v: OrderedDict(k=v)):
            for depth, refused in ((64, False), (65, True), (600, True)):
                cmd: Any = "x"
                for _ in range(depth - 1):
                    cmd = wrap(cmd)
                cmd = {"add": cmd}  # the KV takes {"add": ...}; the outer object is a level
                if refused:  # refused on any server, before anything is sent
                    with self.assertRaisesRegex(ValueError, "^a command nested deeper than 64$"):
                        await leader.propose(cmd)
                else:
                    await self.propose(cmd)
        self.assertTrue(all(s.running for s in self.servers.values()), [s.failure for s in self.servers.values()])
        # A full AppendEntries of the largest commands fits a frame.
        self.assertLessEqual(leader.max_command_bytes * leader.config.max_entries_per_message * 2, leader.transport.max_frame)

    async def test_a_lone_surrogate_is_refused_and_stops_nothing(self) -> None:
        # A string with a lone surrogate parses from JSON ("\\ud800") but UTF-8, which the log
        # writes, cannot hold it: one such command, or client id, stopped the leader.
        await self.cluster()
        reqs = [
            '{"id":1,"op":"command","client":"c","seq":1,"command":{"add":"\\ud800"}}',
            '{"id":2,"op":"command","client":"c","seq":1,"command":{"\\udfff":"a"}}',
            '{"id":3,"op":"command","client":"\\ud800","seq":1,"command":{"add":"a"}}',
            '{"id":4,"op":"query","query":{"echo":["x\\ud800y"]}}',
            '{"id":5,"op":"query","query":{"fail":"\\ud800"}}',
        ]
        # Commands 1-3 are refused by any server; queries 4 and 5 are answered by the leader, and
        # NotLeader from a server that has stopped leading, or ReadAborted from one that stopped
        # while a query waited (RAFT_TEST_MOVE_LEADER), sends all five again to whichever leads
        # now. None changes anything, so sending again is safe.
        for _ in range(10):
            leader = await self.leader()
            r, w = await asyncio.open_connection(*self.addrs[leader.id])
            w.write(encode({"raft": 1, "client": True}))
            for text in reqs:
                w.write(len(text).to_bytes(4, "big") + text.encode())
            await w.drain()
            got: dict[int, Any] = {}
            async with asyncio.timeout(5):
                while len(got) < len(reqs):
                    resp = await read_frame(r, 1 << 20)
                    assert resp is not None
                    got[resp["id"]] = resp
            w.close()
            if not any(g.get("error") in ("NotLeader", "ReadAborted") for g in got.values()):
                break
        else:
            self.fail(f"no leader answered the queries in 10 tries: {got}")
        for i in (1, 2, 3):
            self.assertEqual(got[i]["error"], "BadRequest", got[i])
        self.assertEqual(got[4], {"id": 4, "ok": ["x\ud800y"]})  # answered as sent, not dropped
        self.assertEqual(got[5]["error"], "QueryFailed")
        self.assertIn("\\ud800", got[5]["message"])  # escaped, so it can be sent
        self.assertTrue(all(s.running for s in self.servers.values()), [s.failure for s in self.servers.values()])
        c = self.client()
        with self.assertRaises(ValueError):  # refused by the client before it is sent
            await c.call({"add": "\ud800"})
        self.assertEqual(await c.call({"add": "a"}), 1)  # 1: none of the above was applied

    async def test_a_command_is_measured_in_utf8_bytes_as_the_log_stores_it(self) -> None:
        # Two bytes each in UTF-8, six as a \\u escape: a command over a third of the limit in
        # escapes, but under it in UTF-8, is taken, and one over it in UTF-8 is not.
        await self.cluster()
        c = self.client()
        leader = await self.leader()
        n = (leader.max_command_bytes - 100) // 2
        self.assertEqual(await c.call({"add": "\u00e9" * n}), 1)
        with self.assertRaises(BadRequest):
            await c.call({"add": "\u00e9" * (leader.max_command_bytes // 2 + 1)})
        with self.assertRaises(ValueError):
            await leader.propose({"add": "\u00e9" * (leader.max_command_bytes // 2 + 1)})

    async def test_a_result_that_is_not_json_is_reported_as_applied(self) -> None:
        await self.cluster()
        c = self.client(sessions=1)
        with self.assertRaises(BadResult):
            await c.call("set")
        with self.assertRaises(CommandFailed):
            await c.call("fail")
        self.assertEqual(await c.call({"add": "a"}), 2)
        # One session throughout: final answers keep it. On every replica, once each has applied.
        await until(lambda: all(len(s.sessions) == 1 and self.tokens(i) == ["set", "a"] for i, s in self.servers.items()))

    async def test_a_result_too_deep_to_store_is_bad_result_and_snapshots_go_on(self) -> None:
        # The session table keeps a session's latest result 7 levels down in the stored
        # checkpoint, so 505 levels is the deepest that can be stored: one of 505 comes back whole
        # and every server snapshots it, and one deeper is BadResult, in a session or in process.
        await self.cluster(snapshot_expansion=None)  # a snapshot every 32 entries
        kept = self.client(sessions=1)  # makes one call, so its result stays in the table
        deep: Any = "x"
        for _ in range(505):
            deep = [deep]
        self.assertEqual(await kept.call({"deep": 505}), deep)
        c = self.client(sessions=1)
        with self.assertRaisesRegex(BadResult, "^applied, but the result nests deeper than 505 levels$"):
            await c.call({"deep": 506})
        with self.assertRaisesRegex(BadResult, "nests deeper than 505"):
            await self.propose({"deep": 2_000})
        with self.assertRaises(BadResult):
            await self.propose("set")  # in process too
        before = {i: s.storage.checkpoints for i, s in self.servers.items()}
        for n in range(40):
            await c.call({"add": str(n)})
        # Every server snapshotted a table holding the 505-level result, and kept running.
        await until(lambda: all(s.storage.checkpoints > before[i] for i, s in self.servers.items()))
        self.assertTrue(all(s.running for s in self.servers.values()), [s.failure for s in self.servers.values()])
        for i, s in self.servers.items():
            self.assertIn({"ok": deep}, [row[1] for row in s.sessions._table.values()], i)
        await until(lambda: all(self.tokens(i)[:4] == ["deep", "deep", "deep", "set"] for i in self.servers))

    async def test_a_lagging_follower_gets_one_snapshot_per_interval_not_one_per_heartbeat(self) -> None:
        await self.cluster()
        c = self.client()
        leader = await self.leader()
        lagging = next(i for i in self.servers if i != leader.id)
        await self.servers.pop(lagging).stop()
        for n in range(100):  # compaction (threshold 32) moves the leader's log past the follower
            await c.call({"add": f"t{n}"})
        # On every server, so it holds for whichever leads by now.
        for s in self.servers.values():
            s.transport.snapshot_resend = 60.0
        # By then whoever leads sends it the snapshot at each heartbeat; a new leader first asks what it lacks.
        await asyncio.sleep(2.2 * leader.config.election_timeout_max_ms / 1000)
        # Its address is unreachable while it is down, so nothing is "sent on this connection"
        # yet; bring it back and let it catch up.
        await self.start(lagging)
        await until(lambda: len(self.tokens(lagging)) == 100, 10)
        self.assertGreater(sum(s.transport.snapshots_suppressed for s in self.servers.values()), 0)


if __name__ == "__main__":
    unittest.main()
