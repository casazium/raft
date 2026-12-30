"""Calls of one client that wait for the same dial (DECISIONS.md, "Calls that wait for one dial")."""

from __future__ import annotations

import asyncio
import gc
import unittest
from typing import Any
from unittest import mock

from raft_kv.client import Client
from raft_kv.errors import ReadAborted
from raft_kv.transport import encode, read_frame

from .test_tls import WithServers
from .test_transport import free_ports, until

Address = tuple[str, int]


class OneDialTest(unittest.IsolatedAsyncioTestCase):
    """Against servers that answer every query with their port, where a dial to an address in `held` goes on until `let` is set."""

    async def asyncSetUp(self) -> None:
        self.held: set[Address] = set()
        self.let = asyncio.Event()
        self.dials: list[Address] = []
        self.logged: list[dict[str, Any]] = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, what: self.logged.append(what))
        real = asyncio.open_connection

        async def dial(host: str, port: int) -> Any:
            self.dials.append((host, port))
            if (host, port) in self.held:
                try:
                    await self.let.wait()
                except asyncio.CancelledError:
                    for _ in range(3):  # a dial may take a few steps to end
                        await asyncio.sleep(0)
                    raise
            return await real(host, port)

        patch = mock.patch("asyncio.open_connection", dial)
        patch.start()
        self.addCleanup(patch.stop)

    async def serve(self, port: int = 0) -> Address:
        async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await read_frame(reader, 1 << 20)  # the hello
                while (req := await read_frame(reader, 1 << 20)) is not None:
                    assert isinstance(req, dict)
                    writer.write(encode({"id": req["id"], "ok": at[1]}))
            finally:
                writer.close()

        server = await asyncio.start_server(answer, "127.0.0.1", port)
        self.addCleanup(server.close)
        at: Address = server.sockets[0].getsockname()[:2]
        return at

    def client(self, *addresses: Address, connect_timeout: float = 5.0) -> Client:
        c = Client(addresses, connect_timeout=connect_timeout)
        self.addAsyncCleanup(c.close)
        return c

    async def dialing(self, n: int) -> None:
        await until(lambda: len(self.dials) == n)

    async def test_all_calls_go_on_when_the_one_dial_to_a_machine_that_is_gone_ends(self) -> None:
        gone, live = ("127.0.0.1", free_ports(1)[0]), await self.serve()
        self.held.add(gone)
        c = self.client(gone, live, connect_timeout=0.4)
        # One after the other the 16 dials take 6.4 s.
        self.assertEqual(await asyncio.gather(*(c.query("q", timeout=3) for _ in range(16))), [live[1]] * 16)
        self.assertEqual(self.dials, [gone, live])

    async def test_calls_at_once_share_the_connection(self) -> None:
        live = await self.serve()
        c = self.client(live)
        self.assertEqual(await asyncio.gather(*(c.query("q") for _ in range(16))), [live[1]] * 16)
        self.assertEqual(await c.query("q"), live[1])
        self.assertEqual(self.dials, [live])

    async def test_the_call_that_began_the_dial_gives_up_and_the_others_are_answered_by_it(self) -> None:
        live = await self.serve()
        self.held.add(live)
        c = self.client(live)
        first = asyncio.create_task(c.query("q", timeout=0.1))
        await self.dialing(1)
        rest = [asyncio.create_task(c.query("q")) for _ in range(3)]
        with self.assertRaises(ReadAborted):
            await first
        self.let.set()
        self.assertEqual(await asyncio.gather(*rest), [live[1]] * 3)
        self.assertEqual(self.dials, [live])

    async def test_a_call_that_waits_gives_up_and_the_one_that_began_is_answered(self) -> None:
        live = await self.serve()
        self.held.add(live)
        c = self.client(live)
        first = asyncio.create_task(c.query("q"))
        await self.dialing(1)
        with self.assertRaises(ReadAborted):
            await c.query("q", timeout=0.1)
        self.let.set()
        self.assertEqual(await first, live[1])
        self.assertEqual(self.dials, [live])

    async def test_a_dial_that_fails_just_as_its_last_call_gives_up_is_not_logged(self) -> None:
        gone = ("127.0.0.1", free_ports(1)[0])
        self.held.add(gone)
        c = self.client(gone)
        call = asyncio.create_task(c.query("q"))
        await self.dialing(1)
        c._dialing[gone].task.add_done_callback(lambda t: call.cancel())
        self.let.set()  # and is refused, as nothing listens there
        with self.assertRaises(asyncio.CancelledError):
            await call
        await asyncio.sleep(0)
        gc.collect()
        self.assertEqual(self.logged, [])
        self.assertEqual((c._conns, c._dialing), ({}, {}))

    async def test_a_dial_ends_with_the_last_call_that_waits_for_it(self) -> None:
        live = await self.serve()
        self.held.add(live)
        c = self.client(live)
        calls = [asyncio.create_task(c.query("q")) for _ in range(2)]
        await self.dialing(1)
        dial = c._dialing[live].task
        calls[0].cancel()
        await asyncio.wait(calls[:1])
        self.assertEqual((dial.cancelling(), c._dialing[live].task), (0, dial))
        calls[1].cancel()
        await asyncio.wait(calls)
        self.assertTrue(dial.cancelling())
        self.assertEqual((c._conns, c._dialing), ({}, {}))

    async def test_a_call_right_after_one_that_gave_up_dials_anew(self) -> None:
        live = await self.serve()
        self.held.add(live)
        c = self.client(live)
        with self.assertRaises(ReadAborted):
            await c.query("q", timeout=0.1)
        # The server answers again. No step of the loop has passed, so the dial that was given up has not ended yet: the call is not made
        # to wait for it, nor given its connection, nor is that of the new dial taken down with it.
        [old] = [t for t in asyncio.all_tasks() if t.cancelling()]
        self.held.clear()
        self.assertEqual(await c.query("q", timeout=2), live[1])
        self.assertEqual(c.attempts, 2)
        self.assertTrue(old.cancelled())
        self.assertEqual(await c.query("q"), live[1])
        self.assertEqual(self.dials, [live] * 2)
        self.assertEqual(list(c._conns), [live])

    async def test_calls_that_give_up_sooner_than_a_dial_go_to_the_next_server(self) -> None:
        gone, live = ("127.0.0.1", free_ports(1)[0]), await self.serve()
        self.held.add(gone)
        c = self.client(gone, live)
        with self.assertRaises(ReadAborted):
            await c.query("q", timeout=0.1)
        self.assertEqual(await c.query("q", timeout=2), live[1])
        self.assertEqual(self.dials, [gone, live])

    async def test_an_error_that_is_not_the_network_s_reaches_every_call(self) -> None:
        c = self.client(("127.0.0.1", 99999))
        got = await asyncio.gather(*(c.query("q", timeout=2) for _ in range(3)), return_exceptions=True)
        self.assertEqual([type(e) for e in got], [OverflowError] * 3)
        self.assertEqual(self.dials, [("127.0.0.1", 99999)])

    async def test_a_dial_that_failed_is_not_the_answer_to_a_later_call(self) -> None:
        port = free_ports(1)[0]
        c = self.client(("127.0.0.1", port))
        with self.assertRaises(ReadAborted):
            await c.query("q", timeout=0.2)
        await self.serve(port)
        self.assertEqual(await c.query("q"), port)

    async def test_a_dial_that_hangs_holds_no_call_to_another_server(self) -> None:
        gone, live = ("127.0.0.1", free_ports(1)[0]), await self.serve()
        self.held.add(gone)
        c = self.client(gone, live)
        first = asyncio.create_task(c.query("q"))
        await self.dialing(1)
        c._target = live  # as when another call is told who leads
        self.assertEqual(await c.query("q", timeout=2), live[1])
        self.assertFalse(first.done())
        self.let.set()
        self.assertEqual(await first, live[1])

    async def test_close_ends_every_dial_and_cancels_no_call(self) -> None:
        one, two = (("127.0.0.1", p) for p in free_ports(2))
        self.held |= {one, two}
        c = self.client(one, two)
        calls = [asyncio.create_task(c.query("q", timeout=1))]
        await self.dialing(1)
        c._target = two
        calls.append(asyncio.create_task(c.query("q", timeout=1)))
        await self.dialing(2)
        dials = [d.task for d in c._dialing.values()]
        await c.close()
        self.assertEqual([t.done() for t in calls], [False] * 2)  # it did not wait until they gave up
        self.assertEqual([t.cancelled() for t in dials], [True] * 2)
        self.assertEqual((c._conns, c._dialing), ({}, {}))
        got = await asyncio.gather(*calls, return_exceptions=True)
        # They go on trying until their time is up, as one that was sent does.
        self.assertEqual([type(e) for e in got], [ReadAborted] * 2)

    async def test_a_call_begun_during_close_has_a_connection_that_the_next_close_ends(self) -> None:
        gone, live = ("127.0.0.1", free_ports(1)[0]), await self.serve()
        for steps in range(4):
            with self.subTest(steps=steps):
                self.dials.clear()
                self.held.add(gone)
                c = self.client(gone, live)
                first = asyncio.create_task(c.query("q", timeout=5))
                await self.dialing(1)
                closing = asyncio.create_task(c.close())
                for _ in range(steps):
                    await asyncio.sleep(0)
                c._target = live
                self.assertEqual(await c.query("q", timeout=2), live[1])
                await closing
                self.assertEqual(await first, live[1])
                self.assertEqual(self.dials, [gone, live])  # one that both use, or the second would be left open
                [conn] = c._conns.values()
                await c.close()
                assert conn.task is not None
                self.assertTrue(conn.task.done())


class SilentTest(WithServers):
    async def test_all_calls_go_on_from_a_server_that_does_not_answer_a_handshake(self) -> None:
        await self.cluster(1)
        came: list[asyncio.StreamWriter] = []
        silent = await asyncio.start_server(lambda r, w: came.append(w), "127.0.0.1", 0)
        self.addCleanup(silent.close)

        def hang_up() -> None:
            for w in came:
                w.close()

        self.addCleanup(hang_up)
        at: Address = silent.sockets[0].getsockname()[:2]
        c = Client([at, self.front[1]], tls=self.certs.tls("client/billing"), connect_timeout=0.5)
        self.addAsyncCleanup(c.close)
        # One after the other the 12 handshakes take 6 s.
        got = await asyncio.gather(*(c.call({"k": f"k{n}", "v": n}, timeout=4) for n in range(12)), return_exceptions=True)
        self.assertEqual([e for e in got if isinstance(e, BaseException)], [])
        self.assertEqual(len(came), 1)


if __name__ == "__main__":
    unittest.main()
