"""What becomes of a session whose call gives up (DECISIONS.md, "A call that gives up keeps its session")."""

from __future__ import annotations

import asyncio
import gc
import unittest
from typing import Any, Callable, Coroutine, Optional
from unittest import mock

from raft_kv.client import Client
from raft_kv.errors import BadRequest, CommandFailed, OutcomeUnknown, SessionExpired, SessionLimit, StaleCommand
from raft_kv.session import Sessions
from raft_kv.transport import encode, read_frame

from .test_tls import WithServers
from .test_transport import until

Address = tuple[str, int]


class Said:
    """A state machine that keeps what was applied."""

    def __init__(self) -> None:
        self.done: list[Any] = []

    def apply(self, command: Any) -> Any:
        if command == "fail":
            raise ValueError("no")
        self.done.append(command)
        return command

    def snapshot(self) -> Any:
        return self.done

    def restore(self, data: Any) -> None:
        self.done = data


class KeptTest(unittest.IsolatedAsyncioTestCase):
    """Against one server with a real table of sessions, whose requests first go through `before`, and whose answers through `after`."""

    async def asyncSetUp(self) -> None:
        self.app = Said()
        self.table = Sessions(self.app)
        self.max = 100
        self.registered = 0
        self.asked: list[tuple[str, int, Any]] = []
        self.before: Callable[[Any], Coroutine[Any, Any, Optional[dict[str, Any]]]] = self.at_once
        self.after: Callable[[Any], Coroutine[Any, Any, Optional[dict[str, Any]]]] = self.at_once
        self.logged: list[Any] = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, what: self.logged.append(what))
        self.addCleanup(lambda: self.assertEqual(self.logged, []))
        self.addCleanup(gc.collect)
        self.tasks: set["asyncio.Task[None]"] = set()
        server = await asyncio.start_server(self.take, "127.0.0.1", 0)
        self.addCleanup(server.close)
        self.at: Address = server.sockets[0].getsockname()[:2]

    @staticmethod
    async def at_once(what: Any) -> Optional[dict[str, Any]]:
        return None

    async def take(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await read_frame(reader, 1 << 24)  # the hello
            while (req := await read_frame(reader, 1 << 24)) is not None:
                t = asyncio.create_task(self.answer(req, writer))
                self.tasks.add(t)
                t.add_done_callback(self.tasks.discard)
        except (OSError, ValueError):
            pass
        finally:
            writer.close()

    async def answer(self, req: Any, writer: asyncio.StreamWriter) -> None:
        what = req.get("command", "register")
        if what == "register":
            self.registered += 1
        else:
            self.asked.append((req["client"], req["seq"], what))
        said = await self.before(what)
        if said is None:
            out = self.table.apply({"register": {"max": self.max, "idle": 60_000}} if what == "register" else
                                   {"session": {"client": req["client"], "seq": req["seq"]}, "command": what})
            said = {"ok": out.result} if out.error is None else {"error": out.error[0], "message": out.error[1]}
            said = await self.after(what) or said
        writer.write(encode({"id": req["id"], **said}))

    def client(self, **kw: Any) -> Client:
        c = Client([self.at], **kw)
        self.addAsyncCleanup(c.close)
        return c

    async def gives_up(self, c: Client, command: Any, timeout: float = 0.1) -> None:
        with self.assertRaises(OutcomeUnknown) as e:
            await c.call(command, timeout=timeout)
        self.assertIs(type(e.exception), OutcomeUnknown)

    @staticmethod
    def slow(*which: Any, by: float = 0.3) -> Callable[[Any], Coroutine[Any, Any, Optional[dict[str, Any]]]]:
        async def wait(what: Any) -> Optional[dict[str, Any]]:
            if what in which:
                await asyncio.sleep(by)
            return None

        return wait

    async def test_the_next_call_has_the_session_of_the_one_that_gave_up(self) -> None:
        c = self.client()
        self.assertEqual(await c.call("a"), "a")
        self.after = self.slow("b")
        await self.gives_up(c, "b")
        self.assertEqual(await c.call("c"), "c")
        self.assertEqual(self.asked, [("1", 1, "a"), ("1", 2, "b"), ("1", 3, "c")])
        self.assertEqual((self.app.done, self.registered), (["a", "b", "c"], 1))

    async def test_so_has_the_one_after_a_call_that_was_cancelled(self) -> None:
        c = self.client()
        self.after = self.slow("a")
        call = asyncio.create_task(c.call("a"))
        while not self.asked:
            await asyncio.sleep(0.01)
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertEqual(await c.call("b"), "b")
        self.assertEqual((self.asked, self.registered), ([("1", 1, "a"), ("1", 2, "b")], 1))

    async def test_a_command_given_up_that_comes_after_the_next_is_not_applied(self) -> None:
        c = self.client()
        await c.call("a")
        self.before = self.slow("late")
        await self.gives_up(c, "late")
        self.assertEqual(await c.call("next"), "next")
        await asyncio.sleep(0.4)
        self.assertEqual(self.app.done, ["a", "next"])
        self.assertEqual(self.table.duplicates, 1)  # it came, and was too old
        self.assertEqual(await c.call("d"), "d")

    async def test_calls_shorter_than_a_registration_have_a_session_in_the_end(self) -> None:
        self.before = self.slow("register", by=0.6)
        c = self.client()
        for n in range(3):
            await self.gives_up(c, n)
        await asyncio.sleep(0.5)
        self.assertEqual(await c.call("a", timeout=1), "a")
        self.assertEqual((self.registered, self.app.done), (1, ["a"]))

    async def test_a_client_has_no_more_sessions_than_calls_at_once(self) -> None:
        self.after = self.slow(*range(200), by=0.05)
        c = self.client(sessions=4)
        got = await asyncio.gather(*(c.call(n, timeout=0.02) for n in range(200)), return_exceptions=True)
        self.assertEqual({type(e) for e in got}, {OutcomeUnknown})
        self.assertLessEqual(self.registered, 4)
        self.assertLessEqual(len(c._free) + len(c._half), 4)
        self.assertEqual(len({s.id for s in c._free}), len(c._free))

    async def test_a_session_that_is_gone_is_let_go_of(self) -> None:
        c = self.client()
        await c.call("a")
        self.after = self.slow("b")
        await self.gives_up(c, "b")
        self.table.apply({"register": {"max": 1}})  # another client's, in the place of this one's
        with self.assertRaises(SessionExpired):
            await c.call("c")
        self.assertEqual(await c.call("d"), "d")
        self.assertEqual(self.asked[-1], ("3", 1, "d"))

    async def test_a_session_that_is_ahead_is_let_go_of(self) -> None:
        c = self.client()
        await c.call("a")
        c._free[0].seq = 0  # as if another had gone on with it
        self.table.apply({"session": {"client": "1", "seq": 5}, "command": "x"})
        with self.assertRaises(StaleCommand):
            await c.call("b")
        self.assertEqual(await c.call("c"), "c")
        self.assertEqual(self.asked[-1], ("2", 1, "c"))

    async def test_another_s_session_is_let_go_of_though_the_call_s_outcome_is_not_known(self) -> None:
        c = self.client(retry_pause=0.01)
        await c.call("a")
        answers: list[dict[str, Any]] = [{"error": "OutcomeUnknown"}, {"error": "WrongSession", "message": "another's"}]

        async def refuse(what: Any) -> Optional[dict[str, Any]]:
            return answers.pop(0) if answers else None

        self.before = refuse
        with self.assertRaisesRegex(OutcomeUnknown, "refused, but an earlier attempt may have been applied: another's"):
            await c.call("b")
        self.assertEqual(await c.call("c"), "c")
        self.assertEqual(self.asked[-1], ("2", 1, "c"))

    async def test_what_is_refused_or_fails_costs_no_session(self) -> None:
        c = self.client()

        async def refuse(what: Any) -> Optional[dict[str, Any]]:
            return {"error": "BadRequest", "message": "bad"} if what == "bad" else None

        self.before = refuse
        for command, error in (("bad", BadRequest), ({1, 2}, TypeError), ("fail", CommandFailed), ("bad", BadRequest)):
            with self.assertRaises(error):
                await c.call(command)
        self.assertEqual(await c.call("a"), "a")
        self.assertEqual(self.registered, 1)

    async def test_a_registration_that_is_refused_is_told_and_tried_again(self) -> None:
        c = self.client()

        async def full(what: Any) -> Optional[dict[str, Any]]:
            await asyncio.sleep(0.1)
            return {"error": "SessionLimit", "message": "full"}

        self.before = full
        with self.assertRaisesRegex(SessionLimit, "full"):
            await c.call("a")
        self.assertEqual((len(c._half), len(c._free)), (0, 0))
        await self.gives_up(c, "b", 0.05)  # nobody waits when it is refused
        await asyncio.sleep(0.1)
        self.assertEqual((self.registered, c._openings, len(c._half), len(c._free)), (2, set(), 0, 0))
        self.before = self.at_once
        self.assertEqual(await c.call("c"), "c")

    async def test_a_call_has_a_ready_session_before_one_that_is_not(self) -> None:
        self.max = 2
        c = self.client()
        got = await asyncio.gather(*(c.call(n) for n in range(6)), return_exceptions=True)
        self.assertEqual(sum(type(e) is SessionLimit for e in got), 4)
        for n in range(12):  # one after another, and none has one refused before
            self.assertEqual(await c.call(n), n)
        self.assertEqual(self.registered, 6)
        self.before = self.slow("register", by=9)
        both = [asyncio.create_task(self.gives_up(c, n, 0.3)) for n in range(5)]  # two have the sessions, for a moment
        await asyncio.sleep(0.1)
        for n in range(12):
            self.assertEqual(await c.call(n, timeout=0.5), n)
        for t in both:
            t.cancel()
        await asyncio.gather(*both, return_exceptions=True)
        self.assertEqual((len(c._free), len(c._half)), (2, 3))
        for n in range(12):
            self.assertEqual(await c.call(n, timeout=0.5), n)

    async def test_a_registration_done_with_no_call_waiting_is_ready_for_any(self) -> None:
        self.before = self.slow("register", by=0.2)
        c = self.client()
        await asyncio.gather(self.gives_up(c, 1, 0.05), self.gives_up(c, 2, 0.05))
        self.assertEqual((len(c._free), len(c._half)), (0, 2))
        await asyncio.sleep(0.4)
        self.assertEqual(([s.id for s in c._free], len(c._half)), (["1", "2"], 0))

    async def test_a_registration_is_not_sent_again_for_a_call_that_is_gone(self) -> None:
        async def late(what: Any) -> Optional[dict[str, Any]]:
            await asyncio.sleep(0.2)
            return {"error": "NotLeader"}

        self.before = late
        c = self.client(retry_pause=0.01)
        await self.gives_up(c, "a", 0.1)
        await asyncio.sleep(0.5)
        self.assertEqual((self.registered, c._openings, len(c._half)), (1, set(), 0))
        await self.gives_up(c, "b", 0.1)
        call = asyncio.create_task(self.gives_up(c, "c", 0.5))  # one that waits has it sent again
        await call
        self.assertGreaterEqual(self.registered, 4)

    async def test_nor_does_it_wait_in_line_for_the_rate(self) -> None:
        refuse = asyncio.Event()

        async def over(what: Any) -> Optional[dict[str, Any]]:
            await refuse.wait()
            return {"error": "OverRate", "message": "wait"}

        async def time_is_up(call: "asyncio.Task[None]") -> None:  # each at its moment, and not by the clock: that may be before it has asked
            (t,) = c._calls
            t.reschedule(asyncio.get_running_loop().time())
            await call

        async def gone() -> None:  # at once: counted in steps of the loop, which a machine that is held does not make more
            for _ in range(10):
                await asyncio.sleep(0)
            self.assertEqual((c._openings, len(c._half)), (set(), 0))

        self.before = over
        c = self.client(retry_pause=0.01)
        call = asyncio.create_task(self.gives_up(c, "a", 60))
        await until(lambda: self.registered == 1)
        await time_is_up(call)
        self.assertEqual((len(c._openings), len(c._half)), (1, 1))  # its answer is still taken
        async with c._over:  # another call's
            refuse.set()
            await until(lambda: not c._openings)
            self.assertEqual(len(c._half), 0)
            call = asyncio.create_task(self.gives_up(c, "b", 60))
            await until(lambda: bool(c._over._waiters))
            await time_is_up(call)
            await gone()
        self.assertEqual(self.registered, 1)
        refuse.clear()
        call = asyncio.create_task(self.gives_up(c, "d", 60))
        await until(lambda: self.registered == 2)
        async with c._over:  # it is asked, and is in line when it gives up
            refuse.set()
            await until(lambda: bool(c._over._waiters))
            await time_is_up(call)
            await gone()
        self.assertEqual(self.registered, 2)

    async def test_nor_does_it_keep_the_others_at_a_dial(self) -> None:
        c = Client([("127.0.0.1", 1), self.at])
        self.addAsyncCleanup(c.close)
        real = c._dial

        async def dial(address: Address) -> Any:
            if address != self.at:
                await asyncio.sleep(9)
            return await real(address)

        with mock.patch.object(c, "_dial", dial):
            await self.gives_up(c, "a", 0.1)
            self.assertEqual(await c.call("b", timeout=0.5), "b")

    async def test_a_call_that_finds_a_registration_about_to_end_begins_another(self) -> None:
        async def late(what: Any) -> Optional[dict[str, Any]]:
            if self.registered > 1:
                return None
            await asyncio.sleep(0.1)
            return {"error": "ProposalLost"}

        self.before = late
        c = self.client(retry_pause=0.3)
        await self.gives_up(c, "a", 0.05)
        await until(lambda: not any(k.pending for k in c._conns.values()))
        self.assertEqual(len(c._half), 1)
        self.assertEqual(await c.call("b", timeout=5), "b")
        self.assertEqual(self.registered, 2)

    async def test_close_ends_a_registration_and_cancels_no_call(self) -> None:
        self.before = self.slow("register", by=9)
        for waited_for in (True, False):
            with self.subTest(waited_for=waited_for):
                c = self.client(retry_pause=5)  # so none ends by itself
                await self.gives_up(c, "a", 0.05)
                calls = [asyncio.create_task(self.gives_up(c, "b", 5))] if waited_for else []
                await asyncio.sleep(0.05)
                [opening] = c._openings
                async with asyncio.timeout(1):
                    await c.close()
                    self.assertTrue(opening.cancelled())
                    await asyncio.gather(*calls)  # each gives up, now
                await asyncio.sleep(0.01)
                self.assertEqual((c._openings, len(c._half)), (set(), 0))


class ClusterTest(WithServers):
    async def test_calls_that_give_up_leave_room_in_the_servers_table(self) -> None:
        lead = await self.cluster(3, max_sessions=8)
        c = self.client(sessions=2)
        await asyncio.gather(*(c.call({"k": "a", "v": n}, timeout=0.002) for n in range(40)), return_exceptions=True)
        self.assertIsNotNone(await c.call({"k": "a", "v": "end"}))
        self.assertEqual(await c.query("a"), "end")
        self.assertLessEqual(len(lead.sessions), 2)

    def client(self, who: str = "client/billing", **kw: Any) -> Client:
        c = Client(list(self.front.values()), tls=self.certs.tls(who), **kw)
        self.addAsyncCleanup(c.close)
        return c


if __name__ == "__main__":
    unittest.main()
