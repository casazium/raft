"""What a client that is closed leaves behind: nothing (DECISIONS.md, "A closed client is closed for good")."""

from __future__ import annotations

import asyncio
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv.admin import Admin
from raft_kv.client import Client
from raft_kv.errors import OutcomeUnknown, ReadAborted
from raft_kv.transport import encode, read_frame

from .test_tls import WithServers
from .test_transport import until

SOON = 1.0  # far less than the time of any call here, and than an attempt's


class CloseTest(unittest.IsolatedAsyncioTestCase):
    """Against a server that answers each request with `says` of it, or not at all."""

    async def asyncSetUp(self) -> None:
        self.came = 0
        self.open = 0
        self.asked: list[dict[str, Any]] = []
        self.reads = asyncio.Event()  # while it is not set, nothing is read after the first request
        self.reads.set()
        self.logged: list[dict[str, Any]] = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, what: self.logged.append(what))
        server = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.addCleanup(server.close)
        self.at = server.sockets[0].getsockname()[:2]

    def says(self, req: dict[str, Any]) -> Optional[dict[str, Any]]:
        return {"ok": "s"} if req["op"] == "register" else None

    async def serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.came += 1
        self.open += 1
        try:
            await read_frame(reader, 1 << 20)  # the hello
            while (req := await read_frame(reader, 1 << 26)) is not None:
                assert isinstance(req, dict)
                self.asked.append(req)
                said = self.says(req)
                if said is not None:
                    writer.write(encode({"id": req["id"], **said}))
                await self.reads.wait()
        except (ConnectionError, ValueError):
            pass  # cut off
        finally:
            self.open -= 1
            writer.close()

    def client(self, **kw: Any) -> Client:
        kw.setdefault("attempt_timeout", 20)
        return Client([self.at], connect_timeout=20, **kw)

    async def closes(self, c: Client, *calls: "asyncio.Task[Any]") -> list[Any]:
        """Close it: what became of the calls, which end at once, and nothing goes on after."""
        async with asyncio.timeout(SOON):
            await c.close()
            got = await asyncio.gather(*calls, return_exceptions=True)
            await until(lambda: self.open == 0)
        await asyncio.sleep(0.05)  # one that was cut as it was dialed is accepted only now
        self.assertEqual(self.open, 0)
        came, asked = self.came, len(self.asked)
        await asyncio.sleep(3 * c.retry_pause)
        self.assertEqual((self.came, len(self.asked), self.open), (came, asked, 0))
        self.assertEqual((c._conns, c._dialing, c._openings, c._calls), ({}, {}, set(), set()))
        self.assertEqual(self.logged, [])
        return got

    def ended(self, got: list[Any], *kinds: type[Exception]) -> None:
        self.assertEqual([(type(e), str(e)) for e in got], [(k, "the client was closed") for k in kinds])

    async def test_calls_that_wait_for_an_answer_end(self) -> None:
        c = self.client()
        calls = [asyncio.create_task(c.call({"n": 1}, 60)), asyncio.create_task(c.query("q", 60))]
        await until(lambda: {r["op"] for r in self.asked} >= {"command", "query"})
        self.ended(await self.closes(c, *calls), OutcomeUnknown, ReadAborted)
        self.assertEqual(sum(r["op"] == "command" for r in self.asked), 1)

    async def test_so_do_those_that_wait_to_ask_again(self) -> None:
        c = self.client(retry_pause=0.3)
        self.says = lambda req: {"error": "NotLeader"}  # type: ignore[method-assign]
        calls = [asyncio.create_task(c.call({"n": 1}, 60)), asyncio.create_task(c.query("q", 60))]
        await until(lambda: len(self.asked) == 2)
        await asyncio.sleep(0.05)
        self.ended(await self.closes(c, *calls), OutcomeUnknown, ReadAborted)

    async def test_and_those_in_line_for_the_rate(self) -> None:
        c = self.client()
        self.says = lambda req: {"error": "OverRate", "message": "slow down"} if len(self.asked) == 1 else None  # type: ignore[method-assign]
        first = asyncio.create_task(c.query("q", 60))
        await until(lambda: len(self.asked) == 2)
        calls = [first, *(asyncio.create_task(c.query("q", 60)) for _ in range(3))]
        await asyncio.sleep(0.02)
        self.assertEqual(len(self.asked), 2)
        self.ended(await self.closes(c, *calls), *[ReadAborted] * 4)
        self.assertFalse(c._over.locked())

    async def test_and_those_that_wait_for_a_session_or_for_their_turn(self) -> None:
        c = self.client(sessions=1)
        self.says = lambda req: None  # type: ignore[method-assign]
        calls = [asyncio.create_task(c.call({"n": n}, 60)) for n in range(3)]
        await until(lambda: len(self.asked) == 1)
        self.ended(await self.closes(c, *calls), *[OutcomeUnknown] * 3)
        self.assertEqual([r["op"] for r in self.asked], ["register"])

    async def test_a_call_closed_at_any_step_leaves_nothing(self) -> None:
        self.says = lambda req: {"ok": "s"}  # type: ignore[method-assign]
        ends = set()
        for steps in range(40):
            with self.subTest(steps=steps):
                c = self.client(retry_pause=0.001)
                calls = [asyncio.create_task(c.call({"n": 1}, 60)), asyncio.create_task(c.query("q", 60))]
                for _ in range(steps):
                    await asyncio.sleep(0)
                for got in await self.closes(c, *calls):
                    self.assertTrue(got == "s" or type(got) in (OutcomeUnknown, ReadAborted, RuntimeError), got)
                    ends.add(type(got))
        self.assertLessEqual({RuntimeError, OutcomeUnknown, ReadAborted}, ends)

    async def test_no_dial_is_begun_by_a_call_that_takes_another_step(self) -> None:
        c = self.client()
        await c.close()
        with self.assertRaisesRegex(ConnectionError, "the client was closed"):
            await c._conn(self.at)
        self.assertEqual((self.came, c._dialing), (0, {}))

    async def test_a_call_made_later_is_refused_and_nothing_is_dialed(self) -> None:
        self.says = lambda req: {"ok": 7}  # type: ignore[method-assign]
        async with self.client() as c:
            self.assertEqual(await c.query("q"), 7)
        for call in (c.call({"n": 1}), c.query("q")):
            with self.assertRaisesRegex(RuntimeError, "the client is closed"):
                await call
        self.assertEqual((self.came, len(self.asked)), (1, 1))
        await self.closes(c)  # once more does no harm

    async def test_one_never_used_is_closed_too(self) -> None:
        c = self.client()
        await self.closes(c)
        with self.assertRaises(RuntimeError):
            await c.query("q")

    async def test_a_call_whose_time_is_up_as_it_is_closed(self) -> None:
        c = self.client()
        call = asyncio.create_task(c.query("q", 0))
        await asyncio.sleep(0)
        self.assertEqual([t.expired() for t in c._calls], [False])
        await asyncio.sleep(0)
        self.assertEqual([t.expired() for t in c._calls], [True])
        self.ended(await self.closes(c, call), ReadAborted)

    async def test_a_call_that_is_cancelled_as_it_is_closed_is_cancelled(self) -> None:
        c = self.client()
        call = asyncio.create_task(c.query("q", 60))
        await until(lambda: len(self.asked) == 1)
        call.cancel()
        [got] = await self.closes(c, call)
        self.assertIsInstance(got, asyncio.CancelledError)

    async def test_what_the_server_does_not_read_holds_no_connection_open(self) -> None:
        c = self.client(max_frame=1 << 26)
        self.reads.clear()
        first = asyncio.create_task(c.query("q", 60))
        await until(lambda: len(self.asked) == 1)
        large = asyncio.create_task(c.query("x" * 20_000_000, 60))
        [conn] = c._conns.values()
        assert conn.writer is not None
        transport = conn.writer.transport
        await until(lambda: transport.get_write_buffer_size() > 0)
        async with asyncio.timeout(SOON):
            await c.close()
            got = list(await asyncio.gather(first, large, return_exceptions=True))
            await asyncio.sleep(0.05)
        self.ended(got, ReadAborted, ReadAborted)
        # The client's end, as macOS does not always tell the other one when so much is dropped.
        self.assertEqual((transport.get_write_buffer_size(), transport.get_extra_info("socket").fileno()), (0, -1))
        self.assertEqual(self.logged, [])
        self.reads.set()

    async def test_a_close_that_is_cancelled_has_closed_all(self) -> None:
        self.says = lambda req: {"ok": 1}  # type: ignore[method-assign]
        other = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.addCleanup(other.close)
        c = self.client()
        await c.query("q")
        c._target = other.sockets[0].getsockname()[:2]
        await c.query("q")
        self.assertEqual((len(c._conns), self.open), (2, 2))
        closing = asyncio.create_task(c.close())
        await asyncio.sleep(0)
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        await until(lambda: self.open == 0)
        with self.assertRaises(RuntimeError):
            await c.query("q")

    async def test_nor_does_closing_it_many_times_at_once_cancel_a_call(self) -> None:
        async def dial(*at: Any) -> Any:
            await asyncio.sleep(60)

        async def closes(c: Client, steps: int) -> None:
            for _ in range(steps):
                await asyncio.sleep(0)
            await c.close()

        self.says = lambda req: {"ok": "s"}  # type: ignore[method-assign]
        for kind in ("query", "call", "call in a session"):
            for lead in range(6):
                with self.subTest(kind=kind, lead=lead):
                    c = self.client()
                    if kind == "call in a session":
                        self.assertEqual(await c.call(1), "s")
                        [conn] = c._conns.values()
                        await conn.close()
                    with mock.patch("asyncio.open_connection", dial):
                        call = asyncio.create_task(c.query("q", 60) if kind == "query" else c.call(2, 60))
                        await until(lambda: len(c._dialing) == 1)
                        for _ in range(lead):
                            await asyncio.sleep(0)
                        # Each a step after the last, and ahead of it in the loop.
                        many = [asyncio.create_task(closes(c, i)) for i in reversed(range(6))]
                        self.ended(await self.closes_all(many, call), ReadAborted if kind == "query" else OutcomeUnknown)

    async def closes_all(self, many: "list[asyncio.Task[None]]", call: "asyncio.Task[Any]") -> list[Any]:
        async with asyncio.timeout(SOON):
            await asyncio.gather(*many)
            return list(await asyncio.gather(call, return_exceptions=True))

    async def test_an_admin_whose_close_is_cancelled_has_closed_all(self) -> None:
        self.says = lambda req: {"ok": 1}  # type: ignore[method-assign]
        other = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.addCleanup(other.close)
        at = [self.at, other.sockets[0].getsockname()[:2]]
        a = Admin(at)
        for one in at:
            await a._ask(one, {"do": "status"}, 5)
        self.assertEqual(self.open, 2)
        closing = asyncio.create_task(a.close())
        await asyncio.sleep(0)
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        await until(lambda: self.open == 0)


class ClusterTest(WithServers):
    async def test_with_tls_too_the_calls_end_and_the_servers_have_no_client_left(self) -> None:
        lead = await self.cluster(3)
        c = Client(list(self.front.values()), tls=self.certs.tls("client/billing"))
        self.addAsyncCleanup(c.close)
        await c.call({"k": "a", "v": 1})
        held = [asyncio.create_task(c.call({"k": "a", "v": n}, 60)) for n in range(2, 30)]
        await asyncio.sleep(0)
        async with asyncio.timeout(SOON):
            await c.close()
            got = await asyncio.gather(*held, return_exceptions=True)
        self.assertEqual({type(e) for e in got}, {OutcomeUnknown})
        await until(lambda: not any(s.clients._open for s in self.servers.values()))
        async with Client(list(self.front.values()), tls=self.certs.tls("client/billing")) as d:
            self.assertIsNotNone(await d.query("a"))
        self.assertTrue(lead.running)


if __name__ == "__main__":
    unittest.main()
