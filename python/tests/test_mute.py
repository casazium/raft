"""A server that says nothing on a connection that stays open, and calls with less time than an attempt has (DECISIONS.md, "A server that goes
mute is left by short calls too")."""

from __future__ import annotations

import asyncio
import time
import unittest
from typing import Any, Callable, Coroutine

from raft_kv.client import Client, _Conn
from raft_kv.errors import BadRequest, ReadAborted
from raft_kv.transport import encode, read_frame

from .cluster import History
from .test_processes import Processes

Address = tuple[str, int]
Answer = Callable[[dict[str, Any], asyncio.StreamWriter], Coroutine[Any, Any, None]]


async def at_once(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
    w.write(encode({"id": req["id"], "ok": "live"}))


async def never(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
    pass


class MuteTest(unittest.IsolatedAsyncioTestCase):
    """The client's patience is 1 s here: its attempt_timeout of 0.5 s, and half a second more."""

    async def asyncSetUp(self) -> None:
        self.asked: list[tuple[str, Any]] = []  # by whom, and what
        self.faults: list[Any] = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, what: self.faults.append(what))
        self.addCleanup(lambda: self.assertEqual(self.faults, []))

    async def serve(self, name: str, answer: Answer) -> Address:
        tasks: set["asyncio.Task[None]"] = set()

        async def take(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await read_frame(reader, 1 << 24)  # the hello
                while (req := await read_frame(reader, 1 << 24)) is not None:
                    assert isinstance(req, dict)
                    self.asked.append((name, req.get("query")))
                    t = asyncio.create_task(answer(req, writer))
                    tasks.add(t)
                    t.add_done_callback(tasks.discard)
            except (OSError, ValueError):
                pass
            finally:
                writer.close()

        server = await asyncio.start_server(take, "127.0.0.1", 0)
        self.addCleanup(server.close)
        at: Address = server.sockets[0].getsockname()[:2]
        return at

    def client(self, *addresses: Address) -> Client:
        c = Client(addresses, attempt_timeout=0.5)
        self.addAsyncCleanup(c.close)
        return c

    async def ask(self, c: Client, q: Any, timeout: float) -> Any:
        try:
            return await c.query(q, timeout=timeout)
        except ReadAborted:
            return "gave up"

    async def test_calls_one_after_the_other_leave_it_once_it_was_silent_for_an_attempt(self) -> None:
        c = self.client(await self.serve("mute", never), await self.serve("live", at_once))
        self.assertEqual([await self.ask(c, n, 0.4) for n in range(6)], ["gave up"] * 3 + ["live"] * 3)
        self.assertEqual(self.asked, [("mute", n) for n in range(3)] + [("live", n) for n in range(3, 6)])

    async def test_a_call_long_after_goes_elsewhere_without_asking_it(self) -> None:
        c = self.client(await self.serve("mute", never), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, 1, 0.1), "gave up")
        await asyncio.sleep(1.1)
        self.assertEqual(await self.ask(c, 2, 0.5), "live")
        self.assertEqual(self.asked, [("mute", 1), ("live", 2)])

    async def test_calls_at_once_go_elsewhere_together(self) -> None:
        c = self.client(await self.serve("mute", never), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, 0, 0.1), "gave up")
        await asyncio.sleep(1.1)
        self.assertEqual(await asyncio.gather(*(self.ask(c, n, 0.8) for n in range(1, 9))), ["live"] * 8)
        self.assertEqual([who for who, _ in self.asked], ["mute"] + ["live"] * 8)

    async def test_a_call_that_waits_has_all_its_time(self) -> None:
        open_ = asyncio.Event()

        async def after(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            await open_.wait()
            w.write(encode({"id": req["id"], "ok": "after"}))

        c = self.client(await self.serve("after", after), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, 0, 0.1), "gave up")
        await asyncio.sleep(0.5)
        call = asyncio.create_task(self.ask(c, 1, 5))
        await asyncio.sleep(0.7)  # so silent for 1.3 s, of which this call has waited 0.7
        open_.set()
        self.assertEqual(await call, "after")

    async def test_one_that_answers_late_is_not_left(self) -> None:
        async def late(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            await asyncio.sleep(0.6)
            w.write(encode({"id": req["id"], "ok": "late"}))

        c = self.client(await self.serve("late", late), await self.serve("live", at_once))
        # Ten in a row that nobody waits for to the end, and what is said to them shows each time that the server is there.
        self.assertEqual([await self.ask(c, n, 0.3) for n in range(10)], ["gave up"] * 10)
        self.assertEqual({who for who, _ in self.asked}, {"late"})
        self.assertEqual(await self.ask(c, 10, 2), "late")

    async def test_one_that_answers_others_is_given_as_long_for_each(self) -> None:
        async def some(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            if req["query"] == "slow":
                await asyncio.sleep(0.8)
            w.write(encode({"id": req["id"], "ok": "some"}))

        c = self.client(await self.serve("some", some), await self.serve("live", at_once))
        for _ in range(3):
            slow = asyncio.create_task(self.ask(c, "slow", 5))
            await asyncio.sleep(0.4)
            self.assertEqual(await self.ask(c, "quick", 5), "some")
            self.assertEqual(await slow, "some")
        self.assertEqual({who for who, _ in self.asked}, {"some"})

    async def test_silence_after_an_answer_is_counted_from_it(self) -> None:
        async def one(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            if req["query"] == "first":
                await asyncio.sleep(0.5)
                await at_once(req, w)

        c = _Conn(await self.serve("one", one), 1 << 20, patience=1.0)
        await c.open(1.0)
        self.addAsyncCleanup(c.close)

        async def give_up(q: str, after: float) -> None:
            call = asyncio.create_task(c.request({"op": "query", "query": q}, 9))
            await asyncio.sleep(after)
            call.cancel()
            await asyncio.wait([call])

        second = asyncio.create_task(give_up("second", 0.6))
        self.assertEqual((await c.request({"op": "query", "query": "first"}, 9))["ok"], "live")
        await second
        await asyncio.sleep(0.6)
        await give_up("third", 0.1)  # 1.2 s after they were asked, and 0.7 after the answer: it is asked
        await asyncio.sleep(0.4)
        with self.assertRaisesRegex(TimeoutError, "said nothing for 1 s, though asked"):
            await c.request({"op": "query", "query": "fourth"}, 9)
        self.assertEqual([q for _, q in self.asked], ["first", "second", "third"])

    async def test_one_whose_answer_is_on_its_way_is_not_mute(self) -> None:
        way = asyncio.Lock()

        async def slowly(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            async with way:  # one answer after the other
                if req["query"] != "large":
                    w.write(encode({"id": req["id"], "ok": "slowly"}))
                    return
                frame = encode({"id": req["id"], "ok": "x" * 1500})
                for i in range(0, len(frame), 100):  # some 1.5 s
                    w.write(frame[i:i + 100])
                    await asyncio.sleep(0.1)

        c = self.client(await self.serve("slowly", slowly), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, "large", 0.3), "gave up")
        await asyncio.sleep(0.9)
        self.assertEqual(await self.ask(c, "after it", 5), "slowly")  # asked after 1.2 s, and answered after 1.6
        self.assertEqual({who for who, _ in self.asked}, {"slowly"})

    async def test_one_that_was_asked_nothing_for_long_is_not_mute(self) -> None:
        c = self.client(await self.serve("first", at_once), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, 1, 5), "live")
        await asyncio.sleep(1.2)
        self.assertEqual(await self.ask(c, 2, 5), "live")
        self.assertEqual(self.asked, [("first", 1), ("first", 2)])

    async def test_the_only_server_is_asked_again_when_it_is_back(self) -> None:
        back = asyncio.Event()

        async def until_back(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            if back.is_set():
                await at_once(req, w)

        c = self.client(await self.serve("only", until_back))
        self.assertEqual([await self.ask(c, n, 0.4) for n in range(4)], ["gave up"] * 4)
        back.set()
        self.assertEqual(await self.ask(c, 4, 0.4), "live")
        back.clear()
        self.assertEqual(await self.ask(c, 5, 0.1), "gave up")
        await asyncio.sleep(1.1)  # so that the next call finds it mute, with none that waited to be told
        back.set()
        self.assertEqual(await self.ask(c, 6, 0.4), "live")

    async def test_a_server_that_had_an_attempt_s_time_is_asked_when_it_is_come_back_to(self) -> None:
        c = _Conn(await self.serve("mute", never), 1 << 20, patience=0.1)
        await c.open(1.0)
        self.addAsyncCleanup(c.close)
        for n in range(2):
            with self.assertRaises(TimeoutError):
                await c.request({"op": "query", "query": n}, 0.2)
        self.assertEqual(self.asked, [("mute", 0), ("mute", 1)])

    async def test_what_was_not_sent_is_not_owed(self) -> None:
        c = self.client(await self.serve("first", at_once), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, 1, 5), "live")
        with self.assertRaises(TypeError):
            await c.query({1, 2})  # no JSON
        await asyncio.sleep(1.2)
        self.assertEqual(await self.ask(c, 2, 5), "live")
        self.assertEqual(self.asked, [("first", 1), ("first", 2)])

    async def test_nothing_is_owed_after_an_answer_that_names_no_request(self) -> None:
        async def small(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            if req["query"] == "large":
                w.write(encode({"id": None, "limit": 1, "error": "BadRequest", "message": "too large"}))
            else:
                await at_once(req, w)

        c = self.client(await self.serve("small", small), await self.serve("live", at_once))
        with self.assertRaisesRegex(BadRequest, "too large"):
            await c.query("large")
        await asyncio.sleep(1.2)
        self.assertEqual(await self.ask(c, 2, 5), "live")
        self.assertEqual(self.asked, [("small", "large"), ("small", 2)])

    async def test_an_answer_that_is_here_and_not_read_yet_counts(self) -> None:
        held = asyncio.Event()

        async def then_held(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            await at_once(req, w)
            if req["query"] == 2:
                time.sleep(1.1)  # this process is
                held.set()

        c = self.client(await self.serve("first", then_held), await self.serve("live", at_once))
        self.assertEqual(await self.ask(c, 1, 5), "live")
        call = asyncio.create_task(self.ask(c, 2, 5))
        while not held.is_set():
            await asyncio.sleep(0)
        call.cancel()  # its own time is up too
        self.assertEqual(await self.ask(c, 3, 5), "live")
        self.assertEqual({who for who, _ in self.asked}, {"first"})

    async def test_a_connection_that_ends_as_the_server_is_judged_is_said_to_have_ended(self) -> None:
        c = _Conn(await self.serve("mute", never), 1 << 20, patience=0.0)
        await c.open(1.0)
        self.addAsyncCleanup(c.close)
        c.owing = 0.0
        call = asyncio.create_task(c.request({"op": "query", "query": 1}, 5))
        await asyncio.sleep(0)
        await c.close()
        with self.assertRaisesRegex(ConnectionError, "closed"):
            await call
        self.assertEqual(c.next_id, 0)

    async def test_without_patience_silence_is_not_counted(self) -> None:
        async def late(req: dict[str, Any], w: asyncio.StreamWriter) -> None:
            await asyncio.sleep(0.2)
            await at_once(req, w)

        c = _Conn(await self.serve("late", late), 1 << 20)  # as Admin has them
        await c.open(1.0)
        self.addAsyncCleanup(c.close)
        call = asyncio.create_task(c.request({"op": "query", "query": 1}, 5))
        await asyncio.sleep(0.05)
        call.cancel()
        self.assertEqual((await c.request({"op": "query", "query": 2}, 5))["ok"], "live")


class FrozenTest(Processes):
    async def test_short_calls_are_answered_while_the_old_leader_is_frozen(self) -> None:
        c = await self.cluster()
        old = await c.wait_leader()
        h = History()
        client = self.client(c.addresses(old), attempt_timeout=0.5)
        await h.write(client, "put", "k", timeout=10)
        c.pause(old)
        try:
            # It stays so. Of the calls with 0.7 s each, the first two ask it.
            got = [await h.read(client, "k", timeout=0.7) for _ in range(8)]
        finally:
            c.resume(old)
        self.assertEqual(got[-3:], [h.ops[0]["value"]] * 3, got)


if __name__ == "__main__":
    unittest.main()
