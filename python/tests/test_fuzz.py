"""The client protocol's fuzzer (tests/fuzz.py; DECISIONS.md, "Fuzzing the client protocol"): what it found, a short run of it, and that it finds."""

import asyncio
import contextlib
import gc
import io
import os
import random
import shutil
import struct
import tempfile
import time
import unittest
from typing import Any, Callable, Optional
from unittest import mock

from raft_kv import client
from raft_kv.clients import Clients
from raft_kv.node import RaftConfig
from raft_kv.errors import ReadAborted, ServerStopped
from raft_kv.server import Server, _PendingRead
from raft_kv.session import Sessions
from raft_kv.tls import Keys
from raft_kv.transport import HELLO_MAX, Transport, encode, read_frame

from . import fuzz
from .certs import Certs
from .dirs import ready
from .test_client_limits import HELLO, Conn
from .test_transport import free_ports, until


def nested(n: int, v: Any = 0) -> Any:
    for _ in range(n):
        v = [v]
    return v


class FoundTest(unittest.IsolatedAsyncioTestCase):
    """Each fault the fuzzer found in the server."""

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        port = free_ports(1)[0]
        self.address = ("127.0.0.1", port)
        self.s = Server(1, {1: self.address}, ready(os.path.join(self.root, "1"), 1), fuzz.Machine(), RaftConfig(random=random.random, batch=True), sync_mode="fsync")
        self.addAsyncCleanup(self.s.stop)
        await self.s.start()
        await until(lambda: self.s.view().role == "leader")

    async def test_an_id_that_no_json_can_carry_is_answered_with_none(self) -> None:
        # json.loads reads these and json.dumps does not write them: the answer's task ended in a ValueError, and the client heard nothing.
        r, w = await asyncio.open_connection(*self.address)
        self.addCleanup(w.close)
        c = Conn(r, w)
        w.write(HELLO)
        for text, want in (("NaN", None), ("Infinity", None), ("-1e999", None), ("[1,[NaN]]", None), ('{"a":1e999}', None),
                           ("1.5", 1.5), ('["a",null]', ["a", None]), ('"\\ud800"', "\ud800"), ("null", None), ("true", True),
                           ('"' + "x" * 1000 + '"', "x" * 1000), ('"' + "x" * 1001 + '"', None), ('{"a":"' + "x" * 1000 + '"}', None), ("[[-" + "9" * 302 + "]]", None),
                           (str([0] * 63), [0] * 63), (str([0] * 64), None), ("[" * 64 + "]" * 64, nested(63, [])), ("[" * 65 + "]" * 65, None)):
            body = b'{"id":%s,"op":"query","query":1}' % text.encode()
            w.write(struct.pack(">I", len(body)) + body)
            self.assertEqual(await asyncio.wait_for(read_frame(r, 2000), 5), {"id": want, "error": "BadRequest", "message": "a request is an object with an integer id"}, text)
        self.assertEqual((await c.ask(7, 5))["ok"], 5)

    async def test_an_op_nested_deep_is_named_in_short(self) -> None:
        # str() of one 100,000 deep, which 3.15's json reads in 5 ms, took a second in which the server did nothing else: one connection to each
        # server stopped a cluster. Here on 3.11 too, where it is the RecursionError that tells.
        for op in (nested(100_000), "x" * 100_000, {"a": nested(2000)}, list(range(100_000))):
            a = await self.s._client_request({"id": 3, "op": op}, lambda n: None)
            self.assertEqual((a["id"], a["error"]), (3, "BadRequest"))
            self.assertTrue(a["message"].startswith("unknown or malformed request "), a["message"])
            self.assertLess(len(a["message"]), 100)

    async def test_a_hello_nested_deep_is_named_in_short(self) -> None:
        said: list[str] = []
        for hello in ({"raft": 1, "from": 99, "voters": nested(30_000)}, {"raft": 1, "client": True, "x": "y" * 60_000}, [0] * 30_000):
            with mock.patch.object(self.s.transport, "on_error", said.append), \
                    mock.patch("raft_kv.transport.read_frame", mock.AsyncMock(return_value=hello)):
                r, w = await asyncio.open_connection(*self.address)
                w.write_eof()
                got = await asyncio.wait_for(r.read(), 5)
                self.assertEqual(b"was given no address" in got, type(hello) is dict and "from" in hello)
                w.close()
        self.assertEqual(len(said), 3)
        for s in said:
            self.assertTrue(s.startswith("rejected a connection with hello "), s)
            self.assertLess(len(s), 120)

    async def test_many_queries_at_once_leave_the_loop_to_others(self) -> None:
        # All that were ready were worked out in one go: 512 reads of a 500 KB value took over half a second, and the leader was deposed.
        turn, seen = [0], list[tuple[int, int]]()

        async def turns() -> None:
            while True:
                turn[0] += 1
                await asyncio.sleep(0)

        def ask(n: int) -> Any:
            def query(sm: Any) -> int:
                seen.append((n, turn[0]))
                if n == 3:
                    raise KeyError(n)
                if n == 5:
                    asks[7].cancel()
                return n
            return asyncio.create_task(self.s.read(query))

        ticks = asyncio.create_task(turns())
        for slice_ in (0.0, 60.0):
            seen.clear()
            with mock.patch("raft_kv.server.READ_SLICE", slice_):
                asks = [ask(n) for n in range(20)]
                got = await asyncio.wait_for(asyncio.gather(*asks, return_exceptions=True), 10)
                self.assertEqual((await self.s.read(lambda sm: "after"), len(self.s._ready)), ("after", 0))
            self.assertEqual([n for n, _ in seen], [n for n in range(20) if n != 7])  # in order, and none that nobody waits for
            self.assertEqual([type(got.pop(k)) for k in (7, 3)], [asyncio.CancelledError, KeyError])
            self.assertEqual(got, [n for n in range(20) if n not in (3, 7)])
            self.assertEqual(len({t for _, t in seen}), 19 if slice_ == 0 else 1, seen)
        ticks.cancel()
        await asyncio.gather(ticks, return_exceptions=True)

    async def test_a_query_that_ends_in_no_exception_loses_only_its_own_read(self) -> None:
        # CancelledError is none: the line was never worked through again, and every later read timed out.
        logged: list[Any] = []
        asyncio.get_running_loop().set_exception_handler(lambda _, c: logged.append(c["exception"]))

        def bad(sm: Any) -> None:
            raise asyncio.CancelledError

        got = await asyncio.gather(self.s.read(bad, 0.3), self.s.read(lambda sm: 1), self.s.read(lambda sm: 2), return_exceptions=True)
        self.assertEqual((type(got[0]), got[1:]), (ReadAborted, [1, 2]))
        self.assertEqual(await self.s.read(lambda sm: 3), 3)
        self.assertEqual([type(e) for e in logged], [asyncio.CancelledError])

    async def test_a_query_asks_for_the_sync_it_rests_on(self) -> None:
        # Worked out after the batch, which had asked for what was held in it, the answer waited for the next batch: up to 50 ms, a heartbeat.
        # Here nothing else comes, so for ever.
        with mock.patch.object(self.s, "_pump"):
            for unsynced in (True, False):
                self.s._dirty = unsynced
                asked, fut = self.s._sync_asked, self.s._future()
                self.s._reads[-1] = _PendingRead(lambda sm: "here", fut, True, 1)
                self.s._read_ready(-1)
                self.assertEqual(await asyncio.wait_for(fut, 5), "here")
                self.assertEqual(self.s._sync_asked, asked + unsynced)

    async def test_no_query_sees_the_state_of_a_server_that_failed(self) -> None:
        seen: list[Any] = []
        with self.assertLogs("raft_kv.server", "ERROR") as logs:
            fut = self.s._future()
            self.s._reads[-1] = _PendingRead(seen.append, fut, True, 1)
            self.s._read_ready(-1)
            self.s._fail(OSError("the disk"))
            with self.assertRaises(ServerStopped):
                await asyncio.wait_for(fut, 5)
        self.assertEqual((seen, len(logs.records)), ([], 1))

    async def test_a_sync_that_fails_for_a_query_stops_the_server(self) -> None:
        fut = self.s._future()
        with self.assertLogs("raft_kv.server", "ERROR"), mock.patch.object(self.s, "_request_sync", side_effect=OSError("the disk")), \
                mock.patch.object(self.s, "_pump"):  # or the next batch would ask, and stop it
            self.s._dirty = True
            self.s._reads[-1] = _PendingRead(lambda sm: 1, fut, True, 1)
            self.s._read_ready(-1)
            with self.assertRaises(ServerStopped):
                await asyncio.wait_for(fut, 5)
        self.assertEqual(str(self.s.failure), "the disk")

    async def test_a_request_whose_write_and_answer_both_fail_says_so_once(self) -> None:
        # The write's error went to the caller. The reader's, for the same request, went to nobody: asyncio logged it in the client's
        # program as an exception never retrieved.
        logged: list[Any] = []
        asyncio.get_running_loop().set_exception_handler(lambda _, c: logged.append(c))
        c = client._Conn(self.address, 1 << 20)
        await c.open(5)
        assert c.writer is not None

        async def fails() -> None:
            next(iter(c.pending.values())).set_exception(ConnectionError("the reader's"))
            raise ConnectionError("the writer's")

        with mock.patch.object(c.writer, "drain", fails), self.assertRaisesRegex(ConnectionError, "the writer's"):
            await c.request({"op": "register"}, 5)
        gc.collect()
        await asyncio.sleep(0)
        self.assertEqual((logged, c.pending), ([], {}))
        await c.close()


class OracleTest(unittest.TestCase):
    """What the fuzzer holds the server to."""

    def test_the_kinds_of_answer_a_request_may_get(self) -> None:
        bad = {"BadRequest", "OverRate"}
        cmd = {"id": 1, "op": "command", "client": "1", "seq": 1, "command": 0}
        wrong: list[Any] = [None, [], {}, {"id": True, "op": "register"}, {"id": 1.0, "op": "register"}, {"id": 1}, {"id": 1, "op": "register", "x": 1},
                  {"id": 1, "op": "register", "timeout": 0}, {"id": 1, "op": "register", "timeout": 61}, {"id": 1, "op": "register", "timeout": True},
                  {"id": 1, "op": "query"}, {"id": 1, "op": "query", "query": nested(65)}, {**cmd, "client": ""}, {**cmd, "client": "x" * 65}, {**cmd, "client": "\ud800"},
                  {**cmd, "client": 1}, {**cmd, "seq": 0}, {**cmd, "seq": True}, {**cmd, "command": nested(65)}, {**cmd, "command": float("nan")},
                  {**cmd, "command": {"\udfff": 1}}, {**cmd, "command": "x" * (fuzz.MAX_COMMAND - 1)}, {**cmd, "owner": "a"}]
        for v in wrong:
            self.assertEqual(fuzz.kinds(v), bad, str(v)[:80])
        for v, kind in ((cmd, "CommandFailed"), ({**cmd, "command": nested(64), "timeout": 60}, "ok"), ({**cmd, "command": "x" * (fuzz.MAX_COMMAND - 2)}, "ok"),
                        ({"id": -1, "op": "query", "query": nested(64)}, "QueryFailed"), ({"id": 1, "op": "query", "query": float("nan")}, "ok"),
                        ({"id": 1, "op": "register", "timeout": 1e-9}, "SessionLimit")):
            self.assertIn(kind, fuzz.kinds(v), str(v)[:80])
            self.assertNotIn("BadRequest", fuzz.kinds(v), str(v)[:80])

    def test_what_a_stream_asks_for(self) -> None:
        def f(b: bytes) -> bytes:
            return struct.pack(">I", len(b)) + b

        good = f(b'{"id":1,"op":"register"}')
        ok = fuzz.kinds({"id": 1, "op": "register"})
        self.assertEqual(fuzz.judge(good + good, 100), ([(1, ok)] * 2, False))
        self.assertEqual(fuzz.judge(good + good[:-1], 100), ([(1, ok)], False))  # the rest may come
        self.assertEqual(fuzz.judge(good + f(b" " * 101) + good, 100), ([(1, ok), (None, {"BadRequest"}), (1, ok)], False))
        for broken in (struct.pack(">I", 0), f(b"{"), f(b"\xff\xff"), f(b"9" * 4301)):
            self.assertEqual(fuzz.judge(good + broken + good, 5000), ([(1, ok)], True), broken[:9])

    def test_who_is_told_why_it_is_refused(self) -> None:
        def f(text: str) -> bytes:
            return struct.pack(">I", len(text)) + text.encode()

        for text, server in (('{"raft":1,"from":99,"voters":[1]}', 99), ('{"raft":3,"from":0}', 0), ('{"from":-5}', -5)):
            self.assertEqual(fuzz.refused(f(text)), server)
            self.assertEqual(fuzz.refused(f(text) + b"more"), server)
        hello = f('{"raft":1,"from":99}')
        for sent in (b"", hello[:3], hello[:-1], struct.pack(">I", len(hello) - 5) + hello[4:], struct.pack(">I", len(hello)) + hello[4:], f('{"raft":1,"client":true}'), f("[99]"), f("99"), f("{"),
                     f('{"from":true}'), f('{"from":99.0}'), f('{"from":"99"}'), f('{"from":1e400}'), f('{"from":' + "9" * 4301 + "}"),
                     f('{"from":' + "[" * 200_000 + "}"), b"\x00\x00\x00\x02\xff\xff", f('{"from":99,"x":"' + "x" * HELLO_MAX + '"}')):
            self.assertIsNone(fuzz.refused(sent), sent[:40])
        self.assertTrue(fuzz.is_refusal({"refused": "refused server 99: why"}, 99))
        wrongs: list[Any] = [None, [], {}, "refused server 99: why", {"refused": None}, {"refused": "refused server 99: "}, {"refused": "refused server 9: why"}, {"refused": "so refused server 99: why"},
                      {"refused": "refused server 99: why", "id": 1}, {"id": 1, "error": "BadRequest"}]
        for wrong in wrongs:
            self.assertFalse(fuzz.is_refusal(wrong, 99), str(wrong))

    def test_answers_are_paired_with_requests(self) -> None:
        a, b, any_ = (1, {"ok"}), (1, {"BadRequest"}), (1, {"ok", "BadRequest"})
        yes, no = {"id": 1, "ok": None}, {"id": 1, "error": "BadRequest"}
        self.assertEqual(fuzz.unasked([any_, a], [yes, no]), [])  # though the first would take either
        self.assertEqual(fuzz.unasked([a, b], []), [])
        self.assertEqual(fuzz.unasked([a, b], [no, yes, yes]), [yes])
        self.assertEqual(fuzz.unasked([a], [no]), [no])
        for asked, got, fits in ((float("nan"), None, True), ([1], None, False), ([1], [1], True), (nested(65), None, True), (1, None, False), (1, True, False),
                                 ("\ud800", "\ud800", True), ("\ud800", None, False)):
            answer = {"id": got, "error": "BadRequest"}
            self.assertEqual(fuzz.unasked([(asked, {"BadRequest"})], [answer]), [] if fits else [answer], (str(asked)[:9], got))
        for strange in (None, 5, {"error": "BadRequest"}, {"id": 1}):
            self.assertEqual(fuzz.unasked([any_, b, a], [strange]), [strange])


class FuzzTest(unittest.TestCase):
    certs: Certs
    patient = True  # with the honest client's waits: a slow machine's are not the server's

    @classmethod
    def setUpClass(cls) -> None:
        made = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, made, True)
        cls.certs = Certs(made)

    def round(self, want: Callable[[fuzz.Round], bool], workers: int = 3, each: int = 4) -> fuzz.Round:
        """A round of the first seed whose settings are as wanted. The loop may be held for longer than when fuzzing: CI's machines are slow."""
        seed = next(s for s in range(1000) if want(fuzz.Round(s, "", self.certs)))
        with mock.patch.object(fuzz, "STALL", 1.0), mock.patch.object(fuzz, "SLOW", 10.0 if self.patient else 1.8):
            return fuzz.one(seed, self.certs, workers, each)

    def test_a_short_run_finds_nothing(self) -> None:
        kinds: set[str] = set()
        for want in (lambda r: r.n == 3 and r.tls, lambda r: r.n == 1 and r.small and not r.tls, lambda r: r.n == 1 and r.tls and "client_quota" in r.kw):
            r = self.round(want)
            self.assertEqual(r.findings, [], str(r))
            self.assertGreater(r.counts["honest"], 5)
            self.assertGreater(r.counts["conversation"], 10)
            kinds |= {k for k, n in r.counts.items() if n}
        self.assertLessEqual({"-> ok", "-> BadRequest", "bad hello", "wait"}, kinds)

    def hellos(self, tls: bool, port: bool, n: int = 40) -> fuzz.Round:
        """Connections that say each no more than a hello of a server that nobody knows."""
        r = next(r for r in (fuzz.Round(s, "", self.certs) for s in range(1000)) if r.n == 1 and not r.small and (r.tls, r.port) == (tls, port))
        r.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, r.root, True)
        r.keys = {who: Keys(self.certs.tls(who), None) for who in fuzz.WHO} if tls else {}
        text = b'{"raft":1,"from":99,"voters":[1]}'

        def only_hello(key: str) -> bool:
            """Whether that is what the connection of this key says: speak() draws a user first, then this."""
            g = random.Random(key)
            g.randrange(2)
            return 0.08 <= g.random() < 0.25

        async def go() -> None:
            await r._start()
            try:
                for k in [k for k in map(str, range(1000)) if only_hello(k)][:n]:
                    await r.speak(k, [])
            finally:
                for s in r.servers.values():
                    await s.stop()

        with mock.patch.object(fuzz.Gen, "hello", lambda *a: struct.pack(">I", len(text)) + text):
            asyncio.run(go())
        self.assertEqual(r.counts["bad hello"], n)
        return r

    def test_a_server_told_why_it_is_refused_is_no_finding(self) -> None:
        r = self.hellos(tls=False, port=False)
        self.assertEqual(r.findings, [])
        self.assertGreater(r.counts["told why"], 30)  # a slow machine may tell one too late to be heard
        for tls, port in ((False, True), (True, False)):  # where nobody is told
            r = self.hellos(tls, port, 10)
            self.assertEqual((r.findings, r.counts["told why"]), ([], 0), (tls, port))

    def test_any_other_answer_to_a_hello_is_found(self) -> None:
        reject = Transport._reject

        def tells(change: Callable[[dict[str, Any]], list[Any]]) -> Any:
            async def told(self: Transport, task: Any, reader: Any, writer: Any, hello: dict[str, Any], why: str) -> None:
                for m in change({"refused": f"refused server {hello['from']}: {why}"}):
                    writer.write(m if type(m) is bytes else encode(m))
                    await writer.drain()
                    await asyncio.sleep(0.01)
            return mock.patch.object(Transport, "_tell", told)

        def rejects(self: Transport, frm: Any, why: str, writer: Any) -> None:
            writer.write(encode({"refused": "refused server 99: planted"}))
            reject(self, frm, why, writer)

        for what, change in (("another server's", lambda m: [{"refused": m["refused"].replace("99", "98", 1)}]), ("more", lambda m: [{**m, "id": 1}]),
                             ("two at once", lambda m: [encode(m) * 2]), ("a second one, later", lambda m: [m, m]),
                             ("no JSON", lambda m: [b"\0\0\0\3{x}"]),
                             ("no JSON after it", lambda m: [m, b"\0\0\0\3{x}"]), ("an answer to a request", lambda m: [{"id": 1, "ok": None}]), ("no reason", lambda m: [{"refused": "refused server 99: "}])):
            with tells(change):
                self.assertIn("answered a hello alone", " ".join(self.hellos(False, False, 10).findings), what)
        with mock.patch.object(Transport, "_reject", rejects):
            self.assertIn("answered a hello alone", " ".join(self.hellos(False, True, 10).findings), "on the client port")
        with mock.patch("raft_kv.transport._says", return_value=True):
            self.assertIn("answered a hello alone", " ".join(self.hellos(True, False, 10).findings), "to a client that says it is a server")

    @staticmethod
    def alone(r: fuzz.Round) -> bool:
        return r.n == 1 and not r.small and not r.tls

    def found(self, what: str, *patches: Any, or_else: str = "\0") -> None:
        with contextlib.ExitStack() as s:
            s.enter_context(mock.patch.object(fuzz, "PATIENCE", 1.0))
            for p in patches:
                s.enter_context(p)
            r = self.round(self.alone, 2, 4)
        self.assertTrue(any(what in f or or_else in f for f in r.findings), f"{what!r} is not in {r.findings}")

    def test_it_finds_what_is_planted_in_the_server(self) -> None:
        request, apply = Server._client_request, Sessions.apply
        n = [0]

        def answers(change: Callable[[Any, dict[str, Any]], Any]) -> Any:
            """The server's answers, one in five of them changed."""
            async def ask(self: Server, req: Any, room: Any, client: Optional[str] = None) -> Any:
                a = await request(self, req, room, client)
                n[0] += 1
                return change(req, a) if n[0] % 5 == 0 else a
            return mock.patch.object(Server, "_client_request", ask)

        def raises(req: Any, a: Any) -> Any:
            raise KeyError("planted")

        def twice(self: Sessions, e: Any) -> Any:
            """A command sent again is applied again."""
            out = apply(self, e)
            if "session" in e and out.error is None:
                self._table[e["session"]["client"]][0] = 0
            return out

        def held(self: Clients, c: Any, r: Any) -> None:
            real(self, c, r)
            self.held += 1

        def kept(self: Clients, c: Any, r: Any) -> None:
            n[0] += r.turn and n[0] < 10 ** 6
            real(self, c, r)
            if n[0] == 20:
                n[0] = 10 ** 6
                self._turns._value -= 1

        def lost(self: Server, token: int) -> None:
            n[0] += 1
            if n[0] % 10 == 0:
                self._reads.pop(token)
            else:
                read_ready(self, token)

        real, read_ready = Clients._answered, Server._read_ready
        # Which of the two it says depends on who is given the answer: one that asked for many at once, or for one at a time.
        self.found("nothing asked for this answer", answers(lambda req, a: {**a, "id": 12345678901}), or_else="got {'id': 12345678901")
        self.found("got {'id'", answers(lambda req, a: {"id": a["id"], "error": "StaleCommand"}))
        self.found("Task exception was never retrieved", answers(raises))
        self.found("should get", mock.patch.object(Sessions, "apply", twice))
        self.found("bytes held for clients, and of each", mock.patch.object(Clients, "_answered", held))
        n[0] = 0
        self.found("still holds, with no client left: {'turns': 1}", mock.patch.object(Clients, "_answered", kept))
        self.patient = False
        self.found("the honest client waited", mock.patch.object(Server, "_read_ready", lost))

    def test_it_finds_a_stop_a_stall_and_a_lost_state(self) -> None:
        apply, restore = Sessions.apply, Sessions.restore
        n = [0]

        def dies(self: Sessions, e: Any) -> Any:
            n[0] += 1
            if n[0] == 40:
                raise SystemError("planted")
            return apply(self, e)

        def slow(self: Sessions, e: Any) -> Any:
            n[0] += 1
            end = time.thread_time() + (1.2 if n[0] == 40 else 0)
            while time.thread_time() < end:
                pass
            return apply(self, e)

        def differs(self: Sessions, e: Any) -> Any:
            n[0] += 1
            self._now += n[0]  # which is more when it is read back
            return apply(self, e)

        def loses(self: Sessions, data: Any) -> None:
            restore(self, {**data, "issued": data["issued"] + 1})

        self.found("failed", mock.patch.object(Sessions, "apply", dies))
        n[0] = 0
        self.found("the event loop was held for", mock.patch.object(Sessions, "apply", slow))
        self.found("started again, it has another state", mock.patch.object(Sessions, "apply", differs), mock.patch.object(Sessions, "restore", loses))

    def test_the_same_seed_sends_the_same(self) -> None:
        def said(seed: int) -> list[bytes]:
            g = fuzz.Gen(random.Random(seed))
            return [g.frame("a", ["1"], 100_000) for _ in range(200)] + [g.hello(1) for _ in range(50)]

        self.assertEqual(said(5), said(5))
        self.assertNotEqual(said(5), said(6))
        self.assertEqual(str(fuzz.Round(3, "", self.certs)), str(fuzz.Round(3, "", self.certs)))

    def test_the_command(self) -> None:
        for findings, status in (([], 0), (["planted"], 1)):
            def one(seed: int, certs: Certs, findings: list[str] = findings) -> fuzz.Round:
                r = fuzz.Round(seed, "", certs)
                r.findings = list(findings)
                r.counts["frames"] = 3
                return r

            for more, rounds in (([], 1 if findings else 2), (["--keep-going"], 2)):
                out = io.StringIO()
                with mock.patch.object(fuzz, "one", one), contextlib.redirect_stdout(out):
                    self.assertEqual(fuzz.main(["--seed", "17", "--rounds", "2", *more]), status)
                self.assertIn(f"{rounds} rounds from seed 17, {rounds if findings else 0} with findings", out.getvalue())
                self.assertIn(f"frames {3 * rounds}", out.getvalue())
                self.assertEqual("planted" in out.getvalue(), bool(findings))
