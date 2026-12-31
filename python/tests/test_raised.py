"""What the program's own functions raise reaches who asked, and nobody else (DECISIONS.md, "What the program raises reaches who asked")."""

from __future__ import annotations

import asyncio
import logging
import shutil
import tempfile
import time
import unittest
from typing import Any, Callable
from unittest import mock

from raft_kv.client import Client
from raft_kv.errors import CommandFailed, Forbidden, QueryFailed, SnapshotFailed
from raft_kv.server import Server, _PendingRead
from raft_kv.session import Sessions, error_text

from .test_server import KV, Cluster
from .test_transport import until


class Own(BaseException):
    """What a library may have, to pass through every `except Exception`."""


class Ended(StopIteration):
    pass


#: What a future does not take, or takes for something else, by name.
ODD: dict[str, Callable[[], BaseException]] = {
    "StopIteration": lambda: StopIteration("x"), "Ended": lambda: Ended("x"), "CancelledError": lambda: asyncio.CancelledError("x"),
    "GeneratorExit": lambda: GeneratorExit("x"), "Own": lambda: Own("x"),
}


class App:
    """Applies what is not a name of ODD; raises what is."""

    def __init__(self) -> None:
        self.done: list[Any] = []

    def apply(self, c: Any) -> Any:
        if c in ODD:
            raise ODD[c]()
        if c == "KeyError":
            raise KeyError("k")
        if c == "TimeoutError":
            raise TimeoutError("its own")
        self.done.append(c)
        return len(self.done)

    def query(self, q: Any) -> Any:
        if q in ODD:
            raise ODD[q]()
        return self.done

    def snapshot(self) -> Any:
        return self.done[-1:]

    def restore(self, data: Any) -> None:
        self.done = list(data)


def raises(e: BaseException) -> Callable[..., Any]:
    def f(*a: Any, **kw: Any) -> Any:
        raise e
    return f


class Unsaid(Exception):
    def __str__(self) -> str:
        raise Own("s")


class Lazy(dict[str, Any]):
    """A result that is worked out as it is written, and raises then."""

    def __init__(self, e: BaseException) -> None:
        super().__init__(a=1)
        self.e = e

    def items(self) -> Any:
        raise self.e

    values = items


class SessionTest(unittest.TestCase):
    def test_a_command_that_failed_is_recorded_as_older_versions_do(self) -> None:
        # Those let what is no Exception through, so it is in no record of theirs, and a repeat is applied. Were it in this one's,
        # servers of the two, or one that has a snapshot of theirs, would come to different states.
        for name in (*ODD, "KeyError"):
            with self.subTest(name):
                s = Sessions(app := App())
                cid = s.apply({"register": {"max": 5}}).result
                before = s.snapshot()
                e = ODD[name]() if name in ODD else KeyError("k")
                with mock.patch.object(app, "apply", side_effect=[e, "sold"]) as applied:
                    first, again = (s.apply({"session": {"client": cid, "seq": 1}, "command": 1}) for _ in range(2))
                    first_ = (first.error and first.error[0], type(first.exc))
                    self.assertEqual(first_, ("CommandFailed", type(e)))
                    if isinstance(e, Exception):
                        self.assertEqual((applied.call_count, again.error, s.duplicates), (1, first.error, 1))
                    else:
                        self.assertEqual((applied.call_count, again.result, s.duplicates), (2, "sold", 0))
                s = Sessions(app)
                s.restore(before)
                with mock.patch.object(app, "apply", side_effect=e):
                    s.apply({"session": {"client": cid, "seq": 1}, "command": 1})
                self.assertEqual(s.snapshot() == before, not isinstance(e, Exception))

    def test_a_result_that_raises_as_it_is_written(self) -> None:
        for e in (KeyError("k"), asyncio.CancelledError("x")):
            with self.subTest(repr(e)):
                s = Sessions(app := App())
                cid = s.apply({"register": {"max": 5}}).result
                with mock.patch.object(app, "apply", return_value=Lazy(e)) as applied:
                    outs = [s.apply({"session": {"client": cid, "seq": 1}, "command": 1}) for _ in range(2)]
                for out in outs:
                    self.assertEqual(out.error, ("BadResult", f"applied, but the result is not JSON: {type(e).__name__}: {e}"))
                self.assertEqual(applied.call_count, 1 if isinstance(e, Exception) else 2)
        with mock.patch.object(app, "apply", return_value=Lazy(SystemExit(3))), self.assertRaises(SystemExit):
            s.apply({"command": 1})

    def test_a_text_that_raises(self) -> None:
        self.assertEqual(error_text(Unsaid()), "Unsaid, whose text cannot be made")
        with mock.patch.object(Unsaid, "__str__", raises(KeyboardInterrupt())), self.assertRaises(KeyboardInterrupt):
            error_text(Unsaid())


class RaisedTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    async def asyncTearDown(self) -> None:
        for i in list(self.c.servers):
            await self.c.stop(i)

    async def lead(self, n: int = 1, **kw: Any) -> Server:
        self.c = Cluster(list(range(1, n + 1)), self.root, **kw)
        for i in self.c.ids:
            await self.c.start(i)
        lead = await self.c.leader()
        for s in self.c.servers.values():
            self.give(s)
        await lead.propose("first")
        return lead

    def give(self, s: Server) -> App:
        s.state_machine = s.sessions.app = app = App()
        return app

    def client(self) -> Client:
        c = Client([self.c.addrs[i] for i in self.c.ids])
        self.addAsyncCleanup(c.close)
        return c

    async def test_a_read_in_process(self) -> None:
        lead = await self.lead()
        for name, make in ODD.items():
            with self.subTest(name):
                began = time.monotonic()
                got = await asyncio.gather(lead.read(lambda sm: 1), lead.read(raises(make()), 30), lead.read(lambda sm: 2), return_exceptions=True)
                self.assertEqual((got[0], got[2]), (1, 2))
                self.assertIs(type(got[1]), QueryFailed)
                self.assertEqual(str(got[1]), f"{name}: x")
                assert isinstance(got[1], QueryFailed)
                self.assertEqual(type(got[1].__cause__), type(make()))  # and where it was raised
                self.assertLess(time.monotonic() - began, 10)  # and not once its time is up
        for e in (KeyError("k"), StopAsyncIteration("a"), Forbidden("f"), TimeoutError("its own")):  # any other as it is: the very one
            with self.subTest(repr(e)):
                with self.assertRaises(type(e)) as raised:
                    await lead.read(raises(e))
                self.assertIs(raised.exception, e)
        self.assertIsNone(lead.failure)
        self.assertEqual(await lead.read(lambda sm: sm.done), ["first"])

    async def test_a_query_of_a_client(self) -> None:
        lead = await self.lead()
        c = self.client()
        for name in ODD:
            with self.subTest(name):
                with self.assertRaisesRegex(QueryFailed, f"^{name}: x$"):
                    await c.query(name, timeout=10)
        self.assertEqual(await c.query("all"), ["first"])
        self.assertIsNone(lead.failure)

    async def test_a_command(self) -> None:
        lead = await self.lead(3)
        c = self.client()
        for name in ODD:
            with self.subTest(name):
                with self.assertRaisesRegex(CommandFailed, f"^{name}: x$"):
                    await lead.propose(name, timeout=30)
                with self.assertRaisesRegex(CommandFailed, f"^{name}: x$"):
                    await c.call(name, timeout=10)
        with self.assertRaises(KeyError):  # in process as it is
            await lead.propose("KeyError")
        with self.assertRaisesRegex(TimeoutError, "its own"):  # which is no time that is up
            await lead.propose("TimeoutError")
        with self.assertRaisesRegex(CommandFailed, "^KeyError: 'k'$"):
            await c.call("KeyError")
        self.assertEqual(await lead.propose("last"), 2)
        apps: list[Any] = [s.state_machine for s in self.c.servers.values()]
        await until(lambda: all(a.done == ["first", "last"] for a in apps))
        self.assertEqual([s.failure for s in self.c.servers.values()], [None] * 3)

    async def test_authorize_refuses(self) -> None:
        def authorize(client: Any, op: str, what: Any) -> bool:
            if what in ODD:
                raise ODD[what]()
            return True

        lead = await self.lead(server={"authorize": authorize})
        c = self.client()
        for name in ODD:
            with self.subTest(name):
                with mock.patch.object(lead, "_say", return_value=True), self.assertLogs("raft_kv.server", "ERROR") as logs:
                    with self.assertRaisesRegex(Forbidden, "not allowed: this query"):
                        await c.query(name, timeout=10)
                self.assertIn("authorize raised", logs.output[0])
                with self.assertRaisesRegex(Forbidden, "not allowed: this command"):
                    await c.call(name, timeout=10)
        self.assertEqual((await c.query("all"), await c.call("second")), (["first"], 2))

    async def test_a_snapshot(self) -> None:
        lead = await self.lead()
        for name, make in ODD.items():
            with self.subTest(name), mock.patch.object(lead.state_machine, "snapshot", raises(make())):
                with self.assertRaisesRegex(SnapshotFailed, f"{name}: x"):
                    await lead.take_snapshot()
        self.assertIsNone(lead.failure)
        self.assertGreater(await lead.take_snapshot(), 0)

    async def test_a_server_that_could_not_restore_stops(self) -> None:
        # It went on without the state that it was sent, and applied what came next to the one that it had.
        self.c = Cluster([1, 2, 3], self.root, snapshot_threshold=10)
        await self.c.start(1)
        await self.c.start(2)
        lead = await self.c.leader()
        for i in range(60):
            await lead.propose({"k": f"k{i}", "v": "x" * 100})
        for k in (1, 2):  # what waits in them for server 3 is gone, and the log is cut
            await self.c.stop(k)
        for k in (1, 2):
            await self.c.start(k)
        lead = await self.c.leader()
        restored: list[int] = []

        def restore(app: KV, data: Any) -> None:
            restored.append(len(data["d"]))
            raise asyncio.CancelledError("x")

        with mock.patch.object(KV, "restore", restore):
            broken = await self.c.start(3)
            await until(lambda: bool(restored))
            await lead.propose({"k": "after", "v": 1})
            await until(lambda: broken.failure is not None or broken.view().last_applied >= lead.view().last_applied)
        self.assertIsInstance(broken.failure, asyncio.CancelledError)
        self.assertFalse(broken._running)
        self.assertEqual(broken.state_machine.d, {})  # type: ignore[attr-defined]

    async def test_a_log_handler_that_raises(self) -> None:
        # What it raised as a server told of something ended that turn of its loop, and with this change would have stopped the server.
        lead = await self.lead(3)
        log = logging.getLogger("raft_kv.server")
        handler, level = logging.Handler(), log.level
        self.addCleanup(log.setLevel, level)
        for name, make in ODD.items():
            with self.subTest(name), mock.patch.object(handler, "handle", raises(make())):
                log.addHandler(handler)
                log.setLevel(logging.INFO)
                try:
                    lead = await self.c.leader()
                    to = next(i for i in self.c.ids if i != lead.id)
                    self.assertTrue(await lead.transfer_leadership(to))
                    await until(lambda: self.c.servers[to].view().role == "leader")
                    self.c.servers[to]._events.broken = False
                    with mock.patch.object(self.c.servers[to]._events, "say", raises(make())):  # and the watching itself
                        self.c.servers[to]._events.started()
                    self.assertTrue(self.c.servers[to]._events.broken)
                finally:
                    log.removeHandler(handler)
        self.assertEqual([(s.failure, s._running) for s in self.c.servers.values()], [(None, True)] * 3)
        ev = lead._events
        ev.broken = False
        with mock.patch("raft_kv.events.log.log", raises(ODD["Own"]())):
            ev._log(20, "x", "x", {})
            ev.snapshot_failed("x")
        self.assertFalse(ev.broken)  # it is the handler's fault, and not the watching's
        with mock.patch.object(ev, "say", raises(ValueError())), mock.patch("raft_kv.events.log.exception", raises(ODD["Own"]())):
            ev.started()
        self.assertTrue(ev.broken)
        with mock.patch.object(handler, "handle", raises(ODD["Own"]())):
            log.addHandler(handler)
            try:
                await asyncio.wait_for(self.c.stop(1), 10)  # it did not come back
            finally:
                log.removeHandler(handler)

    async def test_what_ends_the_program_goes_on_up(self) -> None:
        lead = await self.lead()
        assert lead._loop is not None
        for e in (SystemExit(3), KeyboardInterrupt()):
            with self.subTest(repr(e)):
                fut, other = lead._future(), lead._future()
                lead._ready.extend(_PendingRead(q, f, True, 1) for q, f in ((raises(e), fut), (lambda sm: 5, other)))
                with self.assertRaises(type(e)):
                    lead._answer_reads()
                self.assertEqual(await asyncio.wait_for(other, 5), 5)  # if it goes on all the same, that read alone is lost
                self.assertFalse(fut.done())
                fut.cancel()
                app = lead.state_machine
                with mock.patch.object(app, "apply", raises(e)), self.assertRaises(type(e)):
                    lead.sessions._run("x")
                with mock.patch.object(lead, "authorize", raises(e)), self.assertRaises(type(e)):
                    lead._may("a", "query", 1)
                lead.snapshot_failure = None
                with mock.patch.object(app, "snapshot", raises(e)), self.assertRaises(type(e)):
                    lead._snapshot()
                self.assertIsNone(lead.snapshot_failure)
                with mock.patch("raft_kv.events.log.log", raises(e)), self.assertRaises(type(e)):
                    lead._events._log(20, "x", "x", {})
                with mock.patch.object(lead._events, "say", raises(e)), self.assertRaises(type(e)):
                    lead._events.started()
                lead._events.broken = False
                with mock.patch.object(lead._events, "say", raises(ValueError())), mock.patch("raft_kv.events.log.exception", raises(e)), \
                        self.assertRaises(type(e)):
                    lead._events.started()
                lead._inbox.append(raises(e))
                with self.assertRaises(type(e)):
                    lead._pump()
                self.assertIsNone(lead.failure)
        self.assertEqual(await lead.propose("second"), 2)


if __name__ == "__main__":
    unittest.main()
