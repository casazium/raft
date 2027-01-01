"""What a client may do and how much, by the name in its certificate (DECISIONS.md, "Sessions, quotas and rights by name")."""

import asyncio
import contextlib
import logging
import math
import os
import time
import unittest
from collections import Counter
from typing import Any, Iterator, Optional
from unittest import mock

from raft_kv.client import Client
from raft_kv.clients import ClientLimits, ClientQuota, _Line
from raft_kv.errors import Forbidden, NotLeader, OutcomeUnknown, ReadAborted, SessionLimit, WrongSession
from raft_kv.server import Server
from raft_kv.session import message
from raft_kv.transport import HELLO_VERSION, TLS_VERSION, encode, read_frame

from .test_client_limits import Conn
from .test_tls import WithServers
from .test_transport import until


def note(asked: list[Any], what: Any) -> bool:
    """An authorize that refuses, and keeps what it was asked."""
    asked.append(what)
    return False


async def say(c: Conn, **req: Any) -> Any:
    """Send one request, and its answer."""
    c.w.write(encode({"id": 1, **req}))
    return await asyncio.wait_for(read_frame(c.r, 1 << 20), 10)


class QuotaValuesTest(unittest.IsolatedAsyncioTestCase):
    def test_what_is_left_out_is_half_or_all(self) -> None:
        self.assertEqual(ClientQuota().resolved(10_000, 1024, 512), (5000, 512, 512))
        self.assertEqual(ClientQuota().resolved(1, 3, 1), (1, 1, 1))
        self.assertEqual(ClientQuota(sessions=9, connections=1, requests=700, rate=0.5).resolved(4, 4, 4), (9, 1, 700))

    def test_quotas_that_cannot_work_are_refused(self) -> None:
        for name in ("sessions", "connections", "requests"):
            for v in (0, -1, 1.5, True, "9"):
                with self.subTest(name=name, v=v), self.assertRaisesRegex(ValueError, f"client_quota: {name} must be a whole number from 1"):
                    ClientQuota(**{name: v}).resolved(4, 4, 4)  # type: ignore[arg-type]
        for r in (0, -1, math.inf, math.nan, True, "9"):
            with self.subTest(rate=r), self.assertRaisesRegex(ValueError, "client_quota: rate must be a positive number"):
                ClientQuota(rate=r).resolved(4, 4, 4)  # type: ignore[arg-type]

    async def test_the_rate_lets_a_second_s_worth_go_at_once(self) -> None:
        now = [100.0]
        with mock.patch.object(asyncio.get_running_loop(), "time", lambda: now[0]):
            line = _Line(4, 100.0)
            self.assertEqual([line.at_once() for _ in range(6)], [True] * 4 + [False] * 2)
            self.assertEqual((line.spent, line.left(100.5), line._short()), (4, 2, 0.25))  # those not let go do not count
            now[0] = 100.5
            self.assertEqual([line.at_once() for _ in range(3)], [True, True, False])
            now[0] = 900  # and no more is saved up than a second's worth
            self.assertEqual([line.at_once() for _ in range(5)], [True] * 4 + [False])
            slow = _Line(0.5, 900)
            self.assertEqual([slow.at_once(), slow.at_once(), slow._short()], [True, False, 2])  # under one a second: one at once

    async def test_connections_take_turns_in_the_line_and_those_who_leave_cost_nothing(self) -> None:
        now = [100.0]  # the loop's clock, or a slow machine lets some go before the test has looked

        async def after(seconds: float) -> None:
            now[0] += seconds
            for _ in range(5):
                await asyncio.sleep(0)

        async def go(conn: str, n: int, most: float = 5) -> None:
            if await line.go(conns[conn], most):
                went.append(f"{conn}{n}")

        with mock.patch.object(asyncio.get_running_loop(), "time", lambda: now[0]):
            line, went = _Line(50, 100.0), list[str]()
            line.spent = 50.0
            conns = {c: mock.Mock(went=None) for c in "abcde"}
            many = [asyncio.create_task(go("a", n)) for n in range(6)]
            await asyncio.sleep(0)
            few = [asyncio.create_task(go("b", n)) for n in range(2)]
            gone = [asyncio.create_task(go("c", 0)), asyncio.create_task(go("d", 0, 0.0))]
            await asyncio.sleep(0)
            was, line.spent = line.spent, 0.0
            self.assertFalse(line.at_once())  # nobody goes before those who wait
            line.spent = was
            gone[0].cancel()
            await after(0.019)
            self.assertEqual([(c, len(line._line.get(conns[c], ()))) for c in "abcd"], [("a", 6), ("b", 2), ("c", 0), ("d", 0)])
            order = ["a0", "b0", "a1", "b1", "a2", "a3", "a4", "a5"]
            for k in range(8):  # one each 20 ms
                await after(0.0011 if k == 0 else 0.0201)
                self.assertEqual(went, order[:k + 1])
            self.assertEqual(len(line._line), 0)
            self.assertGreater(line.spent, 49)
            await asyncio.gather(*many, *few, *gone, return_exceptions=True)
            # One cut off just as it was let go gives it back.
            line.spent, line.at = 50.0, now[0]
            t = asyncio.create_task(go("e", 0))
            await asyncio.sleep(0)
            line._line[conns["e"]][0].set_result(None)
            del line._line[conns["e"]]
            line.spent += 1
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)
            self.assertEqual(line.spent, 50)


class QuotaTest(WithServers):
    async def one(self, **kw: Any) -> Server:
        return await self.cluster(1, **kw)

    async def conn(self, who: str) -> Conn:
        return await self.dial(self.front[1], self.certs.tls(f"client/{who}"))

    @contextlib.contextmanager
    def held(self, s: Server, *names: str) -> Iterator[asyncio.Event]:
        """The requests of these clients are not answered until the event is set."""
        real, gate = s.clients.answer, asyncio.Event()

        async def later(req: Any, room: Any, who: Optional[str]) -> Any:
            if who in names:
                self.working.append(who)
                await gate.wait()
            return await real(req, room, who)

        self.working: list[Optional[str]] = []
        with mock.patch.object(s.clients, "answer", later):
            yield gate

    # --- Whose session ---------------------------------------------------------------

    async def test_a_session_taken_from_another_client_is_refused(self) -> None:
        s = await self.cluster()
        good = self.client("client/good")
        await good.call({"k": "a", "v": "secret"})
        cid, seq = good._free[0].id, good._free[0].seq
        front = next(i for i, x in self.servers.items() if x is s)
        evil = await self.dial(self.front[front], self.certs.tls("client/evil"))
        for n in (seq, seq + 1, seq + 9):
            got = await say(evil, op="command", client=cid, seq=n, command={"k": "a", "v": "evil"})
            self.assertEqual((got["error"], got["message"]), ("WrongSession", f"session {cid} is another client's"))
        self.assertEqual(await good.query("a"), "secret")
        self.assertEqual(await good.call({"k": "a", "v": 2}), "secret")
        self.assertEqual((good._free[0].id, len(s.sessions)), (cid, 1))
        # Every server says so, also one that restarts from a snapshot.
        await until(lambda: len({x.view().last_applied for x in self.servers.values()}) == 1)
        self.assertEqual([x.sessions._table[str(cid)][3] for x in self.servers.values()], ["good"] * 3)
        # Nor may it use one that a program in the server's own process opened, or that program its own.
        mine = await s.register()
        self.assertEqual((await say(evil, op="command", client=mine, seq=1, command={"k": "a", "v": 3}))["error"], "WrongSession")
        with self.assertRaises(WrongSession):
            await s.propose_in_session(str(cid), 9, {"k": "a", "v": 3})
        self.assertEqual(await good.query("a"), 2)

    async def test_a_client_lets_go_of_a_session_that_is_not_its_own(self) -> None:
        await self.one()
        c = self.client("client/a")
        await c.call({"k": "a", "v": 1})
        c.reload_tls(self.certs.tls("client/b"))  # another name: what it opened as a is a's
        self.assertEqual(await c.call({"k": "a", "v": 1}), 1)  # its open connection is still a's
        for conn in c._conns.values():
            await conn.close()
        with self.assertRaises(WrongSession):
            await c.call({"k": "a", "v": 2})
        self.assertEqual(len(c._free), 0)
        self.assertEqual(await c.call({"k": "a", "v": 3}), 1)

    async def test_without_tls_there_are_no_names(self) -> None:
        entry: list[Any] = []
        seen: list[Any] = []
        from .test_server import Cluster
        c = Cluster([1], os.path.join(self.root, "plain"))
        s = await c.start(1)
        self.addAsyncCleanup(c.stop, 1)


        def may(*a: Any) -> bool:
            seen.append(a)
            return True

        s.authorize = may
        await until(lambda: s.view().role == "leader")
        real = s._propose_entry


        async def propose(e: Any, *a: Any, **kw: Any) -> Any:
            entry.append(e)
            return await real(e, *a, **kw)

        with mock.patch.object(s, "_propose_entry", propose):
            async with Client([c.addrs[1]]) as x, Client([c.addrs[1]]) as y:
                await x.call({"k": "a", "v": 1})
                await y.call({"k": "a", "v": 2})
        self.assertEqual([sorted(e) for e in entry], [["at", "register"], ["at", "command", "session"]] * 2)
        self.assertEqual((sorted(entry[0]["register"]), sorted(entry[1]["session"])), (["idle", "max"], ["client", "seq"]))
        self.assertEqual(seen[0], (None, "command", {"k": "a", "v": 1}))
        self.assertEqual((s.transport.version, s.clients._who), (HELLO_VERSION, {}))

    async def test_a_quota_needs_names(self) -> None:
        with self.assertRaisesRegex(ValueError, "client_quota needs tls"):
            Server(1, {1: ("127.0.0.1", 1)}, os.path.join(self.root, "x"), mock.Mock(), client_quota=ClientQuota())

    async def test_with_tls_the_version_is_another(self) -> None:
        self.assertNotEqual(HELLO_VERSION, TLS_VERSION)
        s = await self.one()
        self.assertEqual(s.transport.version, TLS_VERSION)
        self.assertEqual(s.storage._format, 2)
        await self.client("client/a").call({"k": "a", "v": 1})
        self.assertEqual(s.storage._format, 3)  # an older server refuses the directory too
        with self.assertLogs("raft_kv.server", logging.WARNING) as said:
            self.assertEqual(await self.refused(self.front[1], self.certs.tls("client/a"), encode({"raft": HELLO_VERSION, "client": True})), b"")
        self.assertIn("version", said.output[0])

    # --- How much --------------------------------------------------------------------

    async def test_one_client_s_sessions_leave_room_for_another_s(self) -> None:
        s = await self.one(max_sessions=4, session_idle=0.5)
        self.assertEqual(s.clients.each_sessions, 2)
        evil = await self.conn("evil")
        got = [await say(evil, op="register") for _ in range(9)]
        self.assertEqual([x.get("error") for x in got], [None] * 2 + ["SessionLimit"] * 7)
        good = self.client("client/good")
        self.assertIsNone(await good.call({"k": "g", "v": 1}))
        await asyncio.sleep(0.6)
        self.assertEqual([("ok" in await say(evil, op="register")) for _ in range(3)], [True, True, False])
        self.assertEqual((await good.call({"k": "g", "v": 2}), len(s.sessions)), (1, 3))  # its own went, not the other's

    async def test_the_quota_given_is_the_one_in_the_entry(self) -> None:
        s = await self.one(client_quota=ClientQuota(sessions=1))
        self.assertEqual([await s.register(owner="a"), await s.register(owner="b")], ["1", "2"])
        with self.assertRaisesRegex(SessionLimit, "a has 1 sessions"):
            await s.register(owner="a")
        self.assertEqual(await s.register(), "3")

    async def test_one_client_s_connections_push_out_its_own(self) -> None:
        s = await self.one(client_quota=ClientQuota(connections=2))
        good = await self.conn("good")
        await good.ask()
        first, second = await self.conn("evil"), await self.conn("evil")
        await second.ask()
        await first.ask()  # so the second has been idle longer
        third = await self.conn("evil")
        self.assertEqual((await third.ask())["ok"], 7)
        self.assertTrue(await second.closed())
        self.assertEqual(((await first.ask())["ok"], (await good.ask())["ok"]), (7, 7))
        self.assertEqual((s.clients.refused, len(s.clients)), ({"each_connections": 1}, 3))
        # With a request being worked on in each, a new one is refused.
        with self.held(s, "evil") as gate:
            for i, c in enumerate((first, third)):
                c.w.write(encode({"id": 2, "op": "query", "query": "a"}))
            await until(lambda: len(self.working) == 2)
            fourth = await self.conn("evil")
            self.assertTrue(await fourth.closed())
            self.assertEqual((await (await self.conn("good")).ask())["ok"], 7)
            gate.set()
            self.assertEqual([(await c.answer())["ok"] for c in (first, third)], [7, 7])
        self.assertEqual(s.clients.refused, {"each_connections": 2})
        first.w.close()
        await until(lambda: len(s.clients._who["evil"].conns) == 1)
        self.assertEqual((await (await self.conn("evil")).ask())["ok"], 7)  # one that ends leaves room
        self.assertEqual(s.clients.refused, {"each_connections": 2})

    async def test_one_client_s_requests_leave_turns_for_another_s(self) -> None:
        s = await self.one(client_limits=ClientLimits(requests=3), client_quota=ClientQuota(requests=2))
        with self.held(s, "evil") as gate:
            evil = [await self.conn("evil") for _ in range(3)]
            for c in evil:
                for i in range(4):
                    c.w.write(encode({"id": i, "op": "query", "query": "a"}))
            await until(lambda: sum(c.working for c in s.clients._open.values()) == 2 + 3)  # and one read on each connection waits
            await asyncio.sleep(0.1)
            self.assertEqual(self.working, ["evil"] * 2)
            good = await self.conn("good")
            for _ in range(5):
                self.assertEqual((await good.ask())["ok"], 7)
            # Those closed while they wait, or are worked on, give their turns back.
            conns = sorted(s.clients._who["evil"].conns, key=lambda c: c.last)
            for x in conns[:2]:
                s.clients._drop(x, "test", "test")
            await until(lambda: len(s.clients) == 2)
            gate.set()
            left = next(c for c in evil if c.w.get_extra_info("sockname") == conns[2].writer.get_extra_info("peername"))
            self.assertEqual([(await left.answer())["ok"] for _ in range(4)], [7] * 4)
        who = s.clients._who["evil"]
        await until(lambda: who.turns._value == 2 and s.clients._turns._value == 3)

    async def test_a_turn_is_given_back_when_the_wait_for_everyone_s_is_cut(self) -> None:
        s = await self.one(client_limits=ClientLimits(requests=1), client_quota=ClientQuota(requests=1))
        with self.held(s, "good") as gate:
            good, evil = await self.conn("good"), await self.conn("evil")
            good.w.write(encode({"id": 1, "op": "query", "query": "a"}))
            await until(lambda: self.working == ["good"])
            evil.w.write(encode({"id": 1, "op": "query", "query": "a"}))
            await until(lambda: "evil" in s.clients._who and s.clients._who["evil"].turns.locked())
            s.clients._drop(next(iter(s.clients._who["evil"].conns)), "test", "test")
            await until(lambda: not s.clients._who["evil"].turns.locked())
            gate.set()
            self.assertEqual((await good.answer())["ok"], 7)
        self.assertEqual((await (await self.conn("evil")).ask())["ok"], 7)

    async def test_a_large_query_waits_for_a_turn_again(self) -> None:
        # Its answer has to wait for room: both turns are given up meanwhile, and both are taken again.
        s = await self.one(client_limits=ClientLimits(requests=1, buffered_bytes=600_000, frame_bytes=20_000))
        c = await self.conn("a")
        for i in range(4):
            c.w.write(encode({"id": i, "op": "query", "query": 150_000}))
        got: list[Any] = [await asyncio.wait_for(read_frame(c.r, 1 << 20), 10) for _ in range(4)]
        self.assertEqual([len(x["ok"]) for x in got], [150_000] * 4)
        await until(lambda: s.clients._who["a"].turns._value == 1 and s.clients._turns._value == 1)

    async def test_a_client_over_its_rate_waits_and_another_does_not(self) -> None:
        root = self.root
        for n in range(5):  # again if the machine was held meanwhile: then it does not show who waited for what
            self.root = os.path.join(root, str(n))
            asked: list[float] = []
            real = _Line.go

            async def go(line: _Line, conn: Any, most: float, asked: list[float] = asked) -> bool:
                asked.append(most)
                return await real(line, conn, most)

            with mock.patch.object(_Line, "go", go):
                quick = await self.over_its_rate()
            self.assertEqual(set(asked), {1.0})  # how long each may wait: what was answered below cannot tell, if the machine was held
            if quick < 0.6:
                return
        self.fail(f"not 40 waited, or those had a turn, or another client waited too, in 5 of 5 runs, the last time for {quick:.2f} s")

    async def over_its_rate(self) -> float:
        """One client asks for more than its rate; how long until another has its answers, or for ever if not 40 waited, or those had a turn."""
        s = await self.one(client_quota=ClientQuota(rate=20, requests=1), client_limits=ClientLimits(requests=2))
        evil = [await self.conn("evil") for _ in range(3)]
        t = time.monotonic()
        with self.assertLogs("raft_kv.server", logging.WARNING) as said:
            for c in evil:
                for i in range(20):
                    c.w.write(encode({"id": i, "op": "query", "query": "a"}))
            try:
                await until(lambda: s.clients.paced == 40, 2)  # fewer if the machine was held as they came
                # Those that wait have no turn, their client's or everybody's.
                await until(lambda: (s.clients._who["evil"].turns._value, s.clients._turns._value) == (1, 2), 0.5)
            except AssertionError:
                return math.inf
            good = await self.conn("good")
            for _ in range(10):
                self.assertEqual((await good.ask())["ok"], 7)
            quick = time.monotonic() - t
            got: list[Any] = [await c.answer() for c in evil for _ in range(20)]
        took = time.monotonic() - t
        self.assertTrue(0.8 < took < 5, took)
        # 20 at once, 20 in the second they may wait, and as many more as the rate allows while that goes by; each of the rest is told.
        done = sum("ok" in x for x in got)
        self.assertTrue(38 <= done <= 21 + 20 * took, (done, took))
        self.assertEqual({x["message"] for x in got if x.get("error") == "OverRate"}, {"evil asks more than 20 requests a second"})
        self.assertEqual(sorted(x["id"] for x in got), sorted([*range(20)] * 3))
        rate = [x for x in said.output if "client_quota" in x]
        self.assertEqual(len(rate), 1)
        self.assertIn("evil asks more than 20 requests a second: they wait (client_quota: rate)", rate[0])
        self.assertEqual(s.clients._who["evil"].waits._value, 1024)
        return quick

    async def test_a_request_with_little_time_is_in_line_for_half_of_it_and_refused_no_sooner_for_that(self) -> None:
        # Refused as soon as it had waited, one with a timeout of a microsecond could be asked as fast as the server could refuse.
        s = await self.one(client_quota=ClientQuota(rate=2))
        real, given = s.clients.answer, list[Any]()

        async def answer(req: Any, room: Any, who: Any = None) -> Any:
            given.append(req.get("timeout") if type(req) is dict else None)
            return await real(req, room, who)

        with mock.patch.object(s.clients, "answer", answer):
            for timeout, want, least, most in ((1e-6, "OverRate", 0.95, 1.6), (0.2, "OverRate", 0.95, 1.6), (1.6, None, 0.3, 0.8), (5, None, 0.3, 0.8),
                                               (True, "BadRequest", 0.3, 0.8), (10 ** 400, "BadRequest", 0.3, 0.8), (-1, "BadRequest", 0.3, 0.8)):
                c = await self.conn("a")
                await until(lambda: "a" in s.clients._who)
                line = s.clients._who["a"].rate
                assert line is not None
                line.spent, line.at = 2.0, asyncio.get_running_loop().time()
                t = time.monotonic()
                got = await say(c, op="query", query="a", timeout=timeout)
                self.assertEqual(got.get("error"), want, timeout)
                self.assertTrue(least < time.monotonic() - t < most, (timeout, time.monotonic() - t))
            self.assertTrue(0.8 < given[0] < 1.3, given)  # less what it waited: after that nobody listens
            self.assertEqual(given[1:], [5, True, 10 ** 400, -1])
            c.w.write(encode([1]))
            self.assertEqual((await c.answer())["id"], None)

    async def test_a_client_that_asks_much_leaves_another_of_its_name_its_share(self) -> None:
        await self.one(client_quota=ClientQuota(rate=50))
        greedy = await self.conn("a")
        modest, done, its, end = self.client("client/a"), 0, 0, time.monotonic() + 3

        async def flood() -> None:
            for i in range(10 ** 6):
                greedy.w.write(encode({"id": i, "op": "query", "query": "a"}))
                await greedy.w.drain()
                await asyncio.sleep(0)  # drain() alone need not wait: this held the loop for over a second, and the server had given up its hello by then

        async def drain() -> None:
            nonlocal its
            while True:
                its += "ok" in await greedy.answer()  # and not those refused

        others = [asyncio.create_task(flood()), asyncio.create_task(drain())]
        while time.monotonic() < end:
            await modest.query("a")
            done += 1
        self.assertEqual([o.done() for o in others], [False, False])  # it asked all the while
        for o in others:
            o.cancel()
        await asyncio.gather(*others, return_exceptions=True)
        # Half, asking one at a time, but for the 50 that may go at once. Of both, not in 3 s, as a slow machine does less of both: 79 and 121 here, and 44 and 157
        # at the least with 28 of these at once.
        # It had 0 to 5 in 8 s when who asked at the right moment went.
        self.assertGreater(done, (done + its) / 10, (done, its))
        self.assertGreater(its, 20)

    async def test_many_clients_of_one_name_get_what_the_rate_allows(self) -> None:
        # Those that waited longer than Client does for an answer were given up and sent again, and each copy worked on and paid for: of 50 a second
        # that a rate allowed, 128 calls at once got 4.
        s = await self.one(client_quota=ClientQuota(rate=100))
        clients = [self.client("client/a") for _ in range(8)]
        done, end = [0], time.monotonic() + 4

        async def ask(c: Client) -> None:
            while time.monotonic() < end:
                with contextlib.suppress(ReadAborted):
                    await c.query("a", timeout=max(0.01, end - time.monotonic()))
                    done[0] += 1

        await asyncio.gather(*[ask(c) for c in clients for _ in range(40)])
        self.assertGreater(done[0], 0.75 * 100 * 5)  # 4 s, and the second's worth at once
        self.assertLess(done[0], 1.1 * 100 * 5)
        self.assertGreater(s.clients.paced, 0)

    async def test_every_caller_of_a_client_over_its_rate_is_answered_in_turn(self) -> None:
        # Whoever was just answered asked again at once, and went before those refused: of 128 callers 52 got nothing in 20 s.
        await self.one(client_quota=ClientQuota(rate=40))
        clients, end = [self.client("client/a") for _ in range(4)], time.monotonic() + 5
        served: Counter[tuple[int, int]] = Counter()

        async def ask(k: int, n: int) -> None:
            while time.monotonic() < end:
                await clients[k].query("a")
                served[k, n] += 1

        await asyncio.gather(*[ask(k, n) for k in range(4) for n in range(16)])
        got = [served[k, n] for k in range(4) for n in range(16)]
        self.assertGreaterEqual(min(got), 2, got)  # 240 and more for 64

    async def test_the_connection_that_waited_longest_goes_next(self) -> None:
        # Those refused come back behind one just let go, so the order they came in would leave them out.
        line = _Line(20, asyncio.get_running_loop().time())
        line.spent = 20.0
        a, b = mock.Mock(went=7), mock.Mock(went=3)
        went: list[str] = []

        async def go(conn: Any, name: str) -> None:
            await line.go(conn, 5)
            went.append(name)

        line._gone, new = 7, mock.Mock(went=None)
        ts = [asyncio.create_task(go(c, n)) for c, n in ((new, "new"), (a, "a"), (b, "b"))]
        await asyncio.gather(*ts)
        self.assertEqual((went, b.went, new.went, a.went), (["b", "new", "a"], 8, 9, 10))  # a new one is as if it went last

    async def test_a_client_s_callers_wait_behind_the_one_that_was_refused(self) -> None:
        self.front = {1: ("127.0.0.1", 1)}
        c = self.client("client/a")
        asked: list[Any] = []

        async def request(req: Any, timeout: float) -> Any:
            asked.append(req["query"])
            return {"error": "OverRate", "message": "too much"} if asked.count(1) in (1, 2) and req["query"] == 1 else {"ok": req["query"]}

        with mock.patch.object(c, "_conn", mock.AsyncMock(return_value=mock.Mock(request=request))):
            first = asyncio.create_task(c.query(1))
            await until(lambda: asked == [1])
            gone = asyncio.create_task(c.query(9))
            rest = [asyncio.create_task(c.query(n)) for n in (2, 3)]
            await asyncio.sleep(0)
            gone.cancel()
            self.assertEqual([await first, *(await asyncio.gather(*rest))], [1, 2, 3])
        self.assertEqual((asked, c._over.locked()), ([1, 1, 1, 2, 3], False))

    async def test_a_client_that_goes_away_while_it_waits_is_seen_and_does_not_pay(self) -> None:
        s = await self.one(client_quota=ClientQuota(rate=8, connections=3))
        await (await self.conn("a")).ask()
        for _ in range(3):  # each time all the connections it may have, and more than its rate
            cs = [await self.conn("a") for _ in range(2)]
            for c in cs:
                for i in range(6):
                    c.w.write(encode({"id": i, "op": "query", "query": "a"}))
            await until(lambda: sum(x.working for x in s.clients._open.values()) >= 4)
            for c in cs:
                c.w.close()
            await until(lambda: len(s.clients) == 1, 0.5)
        who = s.clients._who["a"]
        assert who.rate is not None
        self.assertLessEqual(who.rate.spent, 8)
        self.assertEqual((who.waits._value, who.held), (1024, 0))

    async def test_only_so_many_wait_for_the_rate(self) -> None:
        with mock.patch("raft_kv.clients.WAITING", 3):
            s = await self.one(client_quota=ClientQuota(rate=1))
            c = await self.conn("a")
            for i in range(9):
                c.w.write(encode({"id": i, "op": "query", "query": "a"}))
            await until(lambda: s.clients.paced == 3)
            await asyncio.sleep(0.1)
            self.assertEqual((s.clients.paced, [x.working for x in s.clients._open.values()]), (3, [4]))
            self.assertEqual(len([await c.answer() for _ in range(9)]), 9)

    async def test_a_client_that_dials_again_has_not_got_its_rate_back(self) -> None:
        s = await self.one(client_quota=ClientQuota(rate=0.01))  # one, and the next in 100 s
        c = await self.conn("evil")
        self.assertEqual((await say(c, op="query", query="a"))["ok"], 7)
        c.w.close()
        await until(lambda: not s.clients._open)
        await self.conn("other")  # as another comes, those gone are looked over
        await until(lambda: "other" in s.clients._who)
        self.assertEqual((await say(await self.conn("evil"), op="query", query="a", timeout=0.2))["error"], "OverRate")
        for x in list(s.clients._open.values()):
            s.clients._drop(x, "test", "test")
        with mock.patch.object(asyncio.get_running_loop(), "time", lambda real=time.monotonic: real() + 600):
            await self.conn("good")
            await until(lambda: "good" in s.clients._who, 60)
            self.assertEqual(list(s.clients._who), ["good"])  # with nothing left to pay it is forgotten

    async def test_one_with_no_rate_is_forgotten_when_gone(self) -> None:
        s = await self.one()
        c, stays = await self.conn("a"), await self.conn("stays")
        await c.ask()
        await stays.ask()
        c.w.close()
        await until(lambda: len(s.clients) == 1)
        await (await self.conn("b")).ask()
        self.assertEqual((sorted(s.clients._who), s.clients.paced), (["b", "stays"], 0))

    async def test_the_client_held_most_for_loses_a_connection_not_the_connection_held_most_for(self) -> None:
        s = await self.one(client_limits=ClientLimits(buffered_bytes=30_000, frame_bytes=10_000))
        with self.held(s, "evil", "good") as gate:
            good = await self.conn("good")
            good.w.write(encode({"id": 1, "op": "query", "query": "a", "pad": "x" * 8000}))
            await until(lambda: self.working == ["good"])
            evil = []
            for _ in range(6):
                evil.append(await self.conn("evil"))
                evil[-1].w.write(encode({"id": 1, "op": "query", "query": "a", "pad": "x" * 5000}))
            await until(lambda: s.clients.refused["buffered_bytes"] > 0)
            await asyncio.sleep(0.1)
            self.assertEqual(len(s.clients._who["good"].conns), 1)
            held = {w.name: (w.held, sum(c.held for c in w.conns)) for w in s.clients._who.values()}
            self.assertEqual([a for a, _ in held.values()], [b for _, b in held.values()])
            gate.set()
            self.assertEqual((await good.answer())["error"], "BadRequest")  # "pad" is no field: but it was answered
        await until(lambda: all(w.held == 0 for w in s.clients._who.values()))

    # --- What it may do --------------------------------------------------------------

    async def test_what_authorize_allows(self) -> None:
        asked: list[Any] = []
        def may(who: Optional[str], op: str, what: Any) -> Any:
            asked.append((who, op, what))
            if what == "raise" or what == {"k": "raise"}:
                raise KeyError("no such rule")
            if what == "why" or what == {"k": "why"}:
                raise Forbidden("only on \ud800Sundays")
            if what == "truthy":
                return 1
            return who == "admin" or op == "query"

        s = await self.one(authorize=may)
        admin, user = self.client("client/admin"), self.client("client/user")
        await admin.call({"k": "a", "v": 1})
        self.assertEqual(await user.query("a"), 1)
        self.assertEqual(asked, [("admin", "command", {"k": "a", "v": 1}), ("user", "query", "a")])
        applied, issued = s.view().last_applied, s.sessions._issued
        for _ in range(5):
            with self.assertRaisesRegex(Forbidden, "^not allowed: this command$"):
                await user.call({"k": "a", "v": 2})
        # Only its session's registration reached the log, once: it is kept, and used when it may.
        self.assertEqual((s.view().last_applied - applied, s.sessions._issued - issued, user.attempts), (1, 1, 7))
        with self.assertRaisesRegex(Forbidden, "not allowed: this query"):
            await admin.query("truthy")
        with self.assertRaises(Forbidden) as e:
            await admin.query("why")
        self.assertEqual(str(e.exception), message("only on \ud800Sundays"))
        self.assertNotIn("\ud800", str(e.exception))
        with self.assertLogs("raft_kv.server", logging.ERROR) as said:
            for ask in (admin.query("raise"), admin.call({"k": "raise"}), admin.query("raise")):
                with self.assertRaisesRegex(Forbidden, "not allowed: this"):  # and not why: that is the application's
                    await ask
        self.assertEqual(len(said.output), 1)
        self.assertIn("no such rule", said.output[0])
        self.assertEqual(await admin.query("a"), 1)
        with mock.patch.object(s, "authorize", None):
            self.assertEqual(await user.call({"k": "a", "v": 3}), 1)
        self.assertEqual(s.sessions._issued - issued, 1)
        self.assertEqual(await s.propose({"k": "a", "v": 4}), 3)  # this process's own calls are not asked about

    async def test_only_the_leader_asks_authorize(self) -> None:
        asked: list[int] = []
        lead = await self.cluster()
        for i, s in self.servers.items():
            s.authorize = lambda *a, i=i: note(asked, i)
        me = next(i for i, s in self.servers.items() if s is lead)
        other = next(i for i in self.servers if i != me)
        # Until it has applied an entry of this term it would not ask in any case, and the test would show nothing.
        await until(lambda: self.servers[other].view().leader_id == me and self.servers[other]._applied_term == lead.view().term)
        c = await self.dial(self.front[other], self.certs.tls("client/a"))
        got = await say(c, op="command", client="1", seq=1, command=1)
        self.assertEqual((got["error"], got["leader"]), ("NotLeader", me))
        c = await self.dial(self.front[me], self.certs.tls("client/a"))
        self.assertEqual((await say(c, op="command", client="1", seq=1, command=1))["error"], "Forbidden")
        self.assertEqual(set(asked), {me})

    async def test_authorize_goes_by_all_that_was_answered(self) -> None:
        # A new leader asked it before it had applied what the one before had answered: a client whose rights an answered command had
        # taken away had its own applied after it, in 15 of 16 changes of leader.
        s = await self.one()
        term, seen = s.view().term, list[bool]()
        reading = [False]
        real = s.read

        async def read(q: Any, timeout: Any = 5.0) -> Any:
            def run(sm: Any) -> Any:
                reading[0] = True
                try:
                    return q(sm)
                finally:
                    reading[0] = False
            return await real(run, timeout)

        def may(who: Optional[str], op: str, what: Any) -> bool:
            seen.append(reading[0])
            return self.allowed

        self.allowed = True
        s.authorize = may
        with mock.patch.object(s, "read", read):
            c = self.client("client/a")
            await c.call({"k": "a", "v": 1})
            self.assertEqual((s._applied_term, seen), (term, [False]))
            s._applied_term = term - 1  # as when it has just won
            await c.call({"k": "a", "v": 2})
            self.assertEqual((s._applied_term, seen), (term, [False, True]))
            await c.query("a")
            self.assertEqual(seen, [False, True, True])
            # A refusal is final, so only one from a leader that still is one counts.
            self.allowed = False
            with self.assertRaises(Forbidden):
                await c.call({"k": "a", "v": 3})
            self.assertEqual(seen, [False, True, True, False, True])
        for e, kind in ((NotLeader(2, ("h", 1)), "NotLeader"), (ReadAborted("cut off"), "ProposalLost")):
            with mock.patch.object(s, "read", mock.AsyncMock(side_effect=e)):
                got = await say(await self.conn("a"), op="command", client="1", seq=9, command=1)
                self.assertEqual(got["error"], kind)
        self.assertIn("not proposed", got["message"])

    async def test_a_leader_restored_from_a_snapshot_knows_the_term_it_has_applied(self) -> None:
        s = await self.one()
        s._restore({"lastIncludedIndex": 1, "lastIncludedTerm": 77, "config": [1], "data": s.sessions.snapshot()})
        self.assertEqual(s._applied_term, 77)

    async def test_what_is_malformed_is_not_put_to_authorize(self) -> None:
        asked: list[Any] = []
        await self.one(authorize=lambda *a: note(asked, a))
        c = await self.conn("a")
        deep: Any = 1
        for _ in range(600):
            deep = [deep]
        for req in ({"op": "query"}, {"op": "query", "query": deep}, {"op": "command", "client": "1", "seq": 0, "command": 1},
                    {"op": "command", "client": "1", "seq": 1, "command": deep}, {"op": "command", "client": "1", "seq": 1, "command": 1, "owner": "b"}):
            self.assertEqual((await say(c, **req))["error"], "BadRequest")
        self.assertEqual(asked, [])

    async def test_a_refusal_after_an_attempt_whose_answer_was_lost_is_no_answer_for_that_one(self) -> None:
        s = await self.one()
        c = self.client("client/a")
        await c.call({"k": "a", "v": 1})
        real = s._propose_remote

        async def lost(*a: Any) -> Any:  # applied, its answer lost, and then no longer allowed
            await real(*a)
            s.authorize = lambda *a: False
            raise OutcomeUnknown("lost")

        with mock.patch.object(s, "_propose_remote", lost):
            t = asyncio.create_task(c.call({"k": "a", "v": 2}))
            await until(lambda: s.authorize is not None)
        with self.assertRaisesRegex(OutcomeUnknown, "refused, but an earlier attempt may have been applied: not allowed"):
            await t
        self.assertEqual((s.state_machine.d["a"], [x.id for x in c._free]), (2, ["1"]))  # type: ignore[attr-defined]
        with self.assertRaises(Forbidden):  # the next is refused at once, and that is an answer
            await c.call({"k": "a", "v": 3})

    async def test_a_refusal_after_a_lost_connection_is_no_answer_either_but_after_a_redirect_it_is(self) -> None:
        self.front = {1: ("127.0.0.1", 1)}
        c = self.client("client/a")
        for first, want in ((ConnectionResetError(), OutcomeUnknown), ({"error": "NotLeader"}, Forbidden), ({"error": "ProposalLost"}, Forbidden), ({"error": "OverRate"}, Forbidden),
                            ({"error": "ServerStopped"}, OutcomeUnknown)):
            c._free.clear()
            answers: list[Any] = [{"ok": "77"}, first, {"error": "Forbidden", "message": "no"}]
            conn = mock.Mock()
            conn.request = mock.AsyncMock(side_effect=answers)
            with self.subTest(first=first), mock.patch.object(c, "_conn", mock.AsyncMock(return_value=conn)):
                with self.assertRaises(want) as e:
                    await c.call(1)
                self.assertIs(type(e.exception), want)


if __name__ == "__main__":
    unittest.main()
