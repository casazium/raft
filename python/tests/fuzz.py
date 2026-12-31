"""A fuzzer for what clients send: hellos, frames and requests, against live servers (DECISIONS.md, "Fuzzing the client protocol").

    python -m tests.fuzz --seconds 60             rounds from a random seed on, each on servers of its own
    python -m tests.fuzz --seed 17 --rounds 1     one round again: the same settings, and the same bytes on each connection

A round starts one server or three, with settings its seed picks (TLS, a port for clients, small limits, quotas, a rate), and then does
four things at once: speakers send what a hostile client may; pressers go for the limits, with too many connections, bytes or seconds; talkers hold whole conversations, each answer compared with a
model's; and one honest Client writes and reads. What must hold is in Round.check and where each of them reports; in short:

- no server fails, logs an error or has a task end in an exception nobody expected;
- each request that can be read is answered once, with its id and a kind that fits; what cannot be is refused by closing the connection;
- the honest client is served, and correctly;
- the bytes counted stay in their limit, cover what the requests take, and are all given back, as are turns, places, tasks and files;
- the servers agree, and one started again on the directory has the same state.

The answers are judged by the protocol as raft_kv.server's docstring gives it, not by the server's code. Same bytes is not same order: the
speakers run at once, so a finding that needs two of them may take a few runs of its round to show again.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import errno
import gc
import json
import logging
import math
import os
import random
import shutil
import struct
import sys
import tempfile
import time
from collections import Counter
from typing import Any, Callable, Iterator, Optional, TypeVar
from unittest import mock

from raft_kv import clients
from raft_kv.client import Client
from raft_kv.clients import ClientLimits, ClientQuota
from raft_kv.node import RaftConfig
from raft_kv.server import Server
from raft_kv.tls import Keys, Secure
from raft_kv.transport import HELLO_MAX

from .certs import Certs
from .dirs import ready
from .test_transport import free_ports, until

MAX_COMMAND = 16 << 10
#: The most the event loop may compute between two turns of a task that only sleeps, in seconds: of this thread's own time, as another program
#: may take the machine. Generous, since the fuzzer's own work is on the same loop.
STALL = 0.12
#: What asyncio lets a connection hold unsent before a writer waits, and some for TLS: this much is let go of as sent.
UNCOUNTED = 80 << 10
WHO = ("client/evil0", "client/evil1", "client/t0", "client/t1", "client/honest")
#: Seconds the honest client may wait: less than a Client gives an attempt, 2 s, or an answer that never comes would pass.
SLOW = 1.8
#: Seconds to wait for what should have come long before.
PATIENCE = 12.0
T = TypeVar("T")
ODD: list[Any] = [float("nan"), float("inf"), {1, 2}, "\ud800", b"x", {"a": object()}, {(1, 2): 3}]


def deep(n: int, close: bool = True) -> str:
    return "[" * n + "]" * n * close


# --- The application, and what its answers should be ---------------------------------


class Machine:
    """Does what it is told, well and badly: used by the servers, and as the talkers' model of them."""

    def __init__(self) -> None:
        self.d: dict[str, Any] = {}

    def _do(self, c: Any) -> Any:
        if type(c) is dict:
            if "fail" in c:
                raise ValueError(c["fail"])
            if type(c.get("odd")) is int:
                return ODD[c["odd"] % len(ODD)]
            if type(c.get("big")) is int:
                return "x" * min(max(c["big"], 0), 1 << 20)
            if type(c.get("nest")) is int:
                return json.loads(deep(min(max(c["nest"], 1), 900)))
        return c

    def apply(self, c: Any) -> Any:
        if type(c) is dict and type(c.get("put")) is str:
            old = self.d.get(c["put"])
            self.d[c["put"]] = c.get("v")
            return old
        return self._do(c)

    def query(self, q: Any) -> Any:
        if type(q) is dict and type(q.get("get")) is str:
            return self.d.get(q["get"])
        return self._do(q)

    def snapshot(self) -> Any:
        return self.d

    def restore(self, data: Any) -> None:
        self.d = dict(data)


# --- What to say -----------------------------------------------------------------------


class Gen:
    """Values, requests and frames, good and bad."""

    def __init__(self, rng: random.Random) -> None:
        self.r = rng

    def pick(self, ways: "list[Callable[[], T]]") -> T:
        return self.r.choice(ways)()

    def string(self) -> str:
        r = self.r
        return self.pick([
            lambda: "", lambda: "a", lambda: "\x00", lambda: "é" * r.randrange(40), lambda: "\ud800", lambda: "x\udfff" * 3, lambda: "😀" * r.randrange(20),
            lambda: "\ufeff", lambda: "x" * r.choice([63, 64, 65, 300, 5000]), lambda: "\\\"\n\u2028", lambda: str(r.randrange(1 << 70)),
            lambda: "".join(chr(r.randrange(1, 0x250)) for _ in range(r.randrange(12)))])

    def number(self) -> str:
        r = self.r
        return r.choice(["0", "-0", "-1", "1", "1.0", "0.5", "-0.0", "1e-400", "1e400", "-1e400", "NaN", "Infinity", "-Infinity", "9007199254740993",
                         "1e308", str(1 << 63), str(1 << 64), "9" * 400, "9" * 4300, "-" + "9" * 4300, "9" * 4301, str(r.randrange(-99, 99))])

    def value(self, depth: int = 0) -> str:
        """JSON text, or nearly."""
        r = self.r
        k = r.random()
        if depth > 3 or k < 0.35:
            return self.number()
        if k < 0.65:
            return json.dumps(self.string(), ensure_ascii=r.random() < 0.6)
        if k < 0.75:
            return r.choice(["null", "true", "false"])
        if k < 0.85:
            return "[" + ",".join(self.value(depth + 1) for _ in range(r.randrange(4))) + "]"
        if k < 0.95:
            return "{" + ",".join(f"{json.dumps(self.string())}:{self.value(depth + 1)}" for _ in range(r.randrange(4))) + "}"
        return self.nested()

    def nested(self) -> str:
        r = self.r
        n = r.choice([62, 63, 64, 65, 66, 68, 69, 100, 500, 900, 3000, 30_000])
        return r.choice([deep(n), '{"a":' * n + "1" + "}" * n, deep(n, close=False)])

    def command(self, prefix: str) -> str:
        r = self.r
        key = json.dumps(prefix + str(r.randrange(6)))
        return self.pick([
            lambda: f'{{"put":{key},"v":{self.value()}}}', lambda: f'{{"put":{key},"v":{r.randrange(1000)}}}', lambda: f'{{"put":{key},"v":"{"v" * r.randrange(9000)}"}}',
            lambda: f'{{"fail":{self.value()}}}', lambda: f'{{"odd":{r.randrange(9)}}}', lambda: f'{{"nest":{r.choice([1, 504, 505, 506, 900])}}}',
            lambda: f'{{"big":{r.choice([0, 10, 3000, 30_000, 200_000, 1 << 20])}}}', self.value, self.nested,
            lambda: json.dumps("y" * (MAX_COMMAND + r.randrange(-4, 3)))])

    def query(self, prefix: str) -> str:
        return f'{{"get":{json.dumps(prefix + str(self.r.randrange(6)))}}}' if self.r.random() < 0.4 else self.command(prefix)

    def request(self, prefix: str, ids: list[str]) -> dict[str, str]:
        """A good request, as field -> JSON text."""
        r = self.r
        req = {"id": str(r.randrange(1 << r.choice([3, 20, 70]))), "op": r.choice(['"command"', '"command"', '"query"', '"query"', '"query"', '"register"'])}
        if req["op"] == '"command"':
            req.update(client=json.dumps(r.choice(ids) if ids and r.random() < 0.8 else str(r.randrange(10 ** 6, 10 ** 7))), seq=str(r.randrange(1, 9)),
                       command=self.command(prefix))
        elif req["op"] == '"query"':
            req["query"] = self.query(prefix)
        if r.random() < 0.3:
            req["timeout"] = r.choice(["5", "1e-6", "0.01", "60", "2.5"])
        return req

    def large(self) -> str:
        """As much of something as a frame may hold: what costs the server more than its bytes would show here."""
        r = self.r
        n = r.choice([40_000, 55_000])
        return self.pick([lambda: deep(n), lambda: deep(n), lambda: '{"a":' * (n // 3) + "1" + "}" * (n // 3), lambda: "[" + "0," * n + "0]", lambda: "[" + "[]," * (n // 2) + "0]",
                          lambda: '"' + "\\ud83d" * (n // 4) + '"', lambda: '"' + "\u0000" * (n // 4) + '"', lambda: '"' + "é" * n + '"', lambda: '"😀' + "a" * n + '"',
                          lambda: '"\\ud83d\\ude00' + "a" * n + '"', lambda: '"Ā' + "a" * n + '"',
                          lambda: "{" + ",".join(f'"{i}":0' for i in range(n // 6)) + "}", lambda: "[" + ("9" * 4300 + ",") * (n // 2200) + "0]"])

    def spoil(self, req: dict[str, str]) -> list[tuple[str, str]]:
        r = self.r
        items = list(req.items())
        if r.random() < 0.1:
            i = r.randrange(len(items))
            items[i] = (items[i][0], self.large())
            return items
        for _ in range(r.choice([1, 1, 2])):
            i = r.randrange(len(items)) if items else 0
            how = r.randrange(5)
            if how == 0 and items:
                del items[i]
            elif how == 1:
                items.insert(i, (r.choice(["id", "op", "client", "seq", "command", "query", "timeout", "raft", "owner", self.string()]), self.value()))
            elif items:
                items[i] = (items[i][0], self.value())
        return items

    def text(self, prefix: str, ids: list[str]) -> bytes:
        """What is in one frame."""
        r = self.r
        k = r.random()
        if k < 0.08:
            s = self.value() if r.random() < 0.7 else self.nested()
        else:
            req = self.request(prefix, ids)
            items = self.spoil(req) if k < 0.4 else list(req.items())
            s = "{" + ",".join(f"{json.dumps(a)}:{b}" for a, b in items) + "}"
        data = s.encode("utf-8", "surrogatepass")
        if r.random() < 0.02:
            data = s.encode(r.choice(["utf-16", "utf-16-le", "utf-32", "utf-8-sig"]), "surrogatepass")
        return data

    def frame(self, prefix: str, ids: list[str], limit: int) -> bytes:
        r = self.r
        data = self.text(prefix, ids)
        k = r.random()
        if k > 0.06:
            return struct.pack(">I", len(data)) + data
        return self.pick([
            lambda: struct.pack(">I", 0), lambda: struct.pack(">I", max(1, len(data) - r.randrange(1, 9))) + data, lambda: struct.pack(">I", len(data) + r.randrange(1, 9)) + data,
            lambda: struct.pack(">I", limit + 1) + b" " * (limit + 1), lambda: struct.pack(">I", limit) + data.ljust(limit), lambda: struct.pack(">I", 0xFFFFFFFF) + data,
            lambda: struct.pack(">I", len(data)) + self.flip(data), lambda: r.randbytes(r.randrange(1, 60)), lambda: b"GET / HTTP/1.1\r\n\r\n"])

    def flip(self, data: bytes) -> bytes:
        b = bytearray(data)
        for _ in range(self.r.randrange(1, 4)):
            b[self.r.randrange(len(b))] = self.r.randrange(256)
        return bytes(b)

    def hello(self, version: int) -> bytes:
        """One that must be refused, or is not certain not to be."""
        r = self.r
        good = {"raft": str(version), "client": "true"}
        k = r.randrange(6)
        if k == 0:
            text = self.value()
        elif k == 1:
            text = r.choice([deep(32_000), '{"raft":%d,"client":true,"x":%s}' % (version, deep(32_000)), '{"raft":%d,"client":%s}' % (version, deep(30_000)), '{"raft":%d,"from":99,"voters":%s}' % (version, deep(30_000))])
        elif k == 2:
            text = '{"raft":%s,"client":true}' % r.choice(["0", "3", "-1", "9" * 4300, "1.0", "2.0", "true", "null", '"1"'])
        elif k == 3:
            text = '{"raft":%d,"from":%s,"dir":%s,"voters":[1]}' % (version, r.choice(["99", "0", "-5", "true", "1e400", deep(2000)]), self.value())
        else:
            text = "{" + ",".join(f"{json.dumps(a)}:{b}" for a, b in self.spoil(good)) + "}"
        data = text.encode("utf-8", "surrogatepass")
        frame = struct.pack(">I", len(data)) + data
        return r.choice([frame, frame, frame, self.flip(frame), frame[:r.randrange(len(frame))], struct.pack(">I", 65537) + data, r.randbytes(40), b""])


# --- What should come of it --------------------------------------------------------------


def plain(v: Any, depth: int, finite: bool = True, surrogates: bool = False) -> bool:
    """Whether a parsed value nests at most `depth` deep, and has nothing JSON has no word for (`finite`), or UTF-8 (unless `surrogates`)."""
    level = [v]
    for d in range(depth + 1):
        below: list[Any] = []
        for x in level:
            if isinstance(x, (dict, list)):
                if d == depth:
                    return False
                below += [*x, *x.values()] if isinstance(x, dict) else x
            elif isinstance(x, float) and finite and not math.isfinite(x):
                return False
            elif isinstance(x, str) and finite and not surrogates and any(0xD800 <= ord(ch) < 0xE000 for ch in x):
                return False
        level = below
    return not level


OFTEN = {"OutcomeUnknown", "ProposalLost", "ReadAborted", "NotLeader", "OverRate"}


def kinds(v: Any) -> set[str]:
    """The kinds of answer a request may get: "ok" or an error's."""
    bad = {"BadRequest", "OverRate"}
    if type(v) is not dict or type(v.get("id")) is not int:
        return bad
    t, op, keys = v.get("timeout", 5.0), v.get("op"), set(v) - {"id", "op", "timeout"}
    if type(t) not in (int, float) or not 0 < t <= 60:
        return bad
    if op == "register" and not keys:
        return {"ok", "SessionLimit"} | OFTEN
    if op == "query" and keys == {"query"}:
        return {"ok", "QueryFailed"} | OFTEN if plain(v["query"], 64, finite=False) else bad
    if op == "command" and keys == {"client", "seq", "command"}:
        c, seq = v["client"], v["seq"]
        if type(c) is str and 0 < len(c) <= 64 and plain(c, 0) and type(seq) is int and seq >= 1 and plain(v["command"], 64):
            size = len(json.dumps(v["command"], ensure_ascii=False).encode())
            if size <= MAX_COMMAND:
                return {"ok", "SessionExpired", "StaleCommand", "CommandFailed", "BadResult", "WrongSession"} | OFTEN
    return bad


def same(a: Any, b: Any) -> bool:
    return json.dumps(a) == json.dumps(b)


def judge(stream: bytes, limit: int) -> tuple[list[tuple[Any, set[str]]], bool]:
    """What a stream of frames asks for: each request's id and the kinds of answer it may get; and whether it ends the connection."""
    asked: list[tuple[Any, set[str]]] = []
    at = 0
    while at + 4 <= len(stream):
        (n,) = struct.unpack_from(">I", stream, at)
        if n == 0:
            return asked, True
        at += 4
        if at + n > len(stream):
            break
        if n > limit:
            asked.append((None, {"BadRequest"}))
        else:
            try:
                v = json.loads(stream[at:at + n])
            except (ValueError, RecursionError):
                return asked, True
            asked.append((v.get("id") if type(v) is dict else None, kinds(v)))
        at += n
    return asked, False


def _kind(a: Any) -> Any:
    return None if type(a) is not dict else "ok" if "ok" in a else a.get("error")


def _fits(asked: tuple[Any, set[str]], a: Any) -> bool:
    kind = _kind(a)
    if kind not in asked[1] or "id" not in a:
        return False
    # An id that is no integer comes back too, unless it is long, or no JSON can carry it, or the rate was in the way.
    return same(asked[0], a["id"]) or a["id"] is None and type(asked[0]) is not int and (
        kind == "OverRate" or not plain(asked[0], 64, surrogates=True) or len(json.dumps(asked[0])) > 60)


def unasked(asked: list[tuple[Any, set[str]]], got: list[Any]) -> list[Any]:
    """The answers left over when as many as can be are paired, each with a request it fits. Paired, as ids may repeat."""
    of: dict[int, int] = {}  # request -> its answer

    def place(k: int, tried: set[int]) -> bool:
        for i, x in enumerate(asked):
            if i not in tried and _fits(x, got[k]):
                tried.add(i)
                if i not in of or place(of[i], tried):
                    of[i] = k
                    return True
        return False

    return [got[k] for k in range(len(got)) if not place(k, set())]


def weight(v: Any) -> int:
    """About the memory a parsed value takes."""
    n, level = 0, [v]
    while level:
        x = level.pop()
        n += sys.getsizeof(x)
        if isinstance(x, dict):
            level += [*x, *x.values()]
        elif isinstance(x, list):
            level += x
    return n


# --- A round ------------------------------------------------------------------------------


def refused(sent: bytes) -> Optional[int]:
    """The server that a hello says it is from, if it can be read. Refused by another server, it is told why (DECISIONS.md, "A refused server is
    told why"); of anyone else a server says nothing."""
    try:
        (n,) = struct.unpack_from(">I", sent)
        hello = json.loads(sent[4:4 + n]) if len(sent) >= 4 + n else None
    except (struct.error, ValueError, RecursionError):
        return None
    if n > HELLO_MAX:
        return None
    frm = hello.get("from") if type(hello) is dict else None
    return frm if type(frm) is int else None


def is_refusal(answer: Any, server: int) -> bool:
    """Whether an answer is what that server is told, and nothing more. (A number of some 980 digits would leave no room for a reason; Gen.hello
    makes none.)"""
    start = f"refused server {server}: "
    return type(answer) is dict and list(answer) == ["refused"] and type(answer["refused"]) is str and answer["refused"].startswith(start) and answer["refused"] != start


class Wire:
    """One connection to a server, read as it goes."""

    def __init__(self, reader: Any, writer: Any, raw: Any) -> None:
        self.r, self.w, self.raw = reader, writer, raw
        self.got: list[Any] = []
        self.new = asyncio.Event()
        self.ended = False
        self.bad: Optional[str] = None
        self.reading: Optional[asyncio.Task[None]] = None

    def listen(self) -> None:
        self.reading = asyncio.create_task(self._listen())

    async def _listen(self) -> None:
        try:
            while True:
                (n,) = struct.unpack(">I", await self.r.readexactly(4))
                data = await self.r.readexactly(n)
                try:
                    self.got.append(json.loads(data, parse_constant=_no_constant))
                except ValueError as e:
                    self.bad = f"an answer that is not JSON, {e}: {data[:80]!r}"
                self.new.set()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            self.ended = True
            self.new.set()

    async def until(self, cond: Any, timeout: float) -> bool:
        end = time.monotonic() + timeout
        while not cond():
            self.new.clear()
            try:
                async with asyncio.timeout(end - time.monotonic()):
                    await self.new.wait()
            except TimeoutError:
                return bool(cond())
        return True

    async def close(self) -> None:
        if self.reading is not None:
            self.reading.cancel()
            await asyncio.gather(self.reading, return_exceptions=True)
        self.raw.transport.abort()


def _no_constant(s: str) -> Any:
    raise ValueError(f"{s} is not JSON")


class Round:
    """One seed's servers, and all that is done to them."""

    def __init__(self, seed: int, root: str, certs: Certs, verbose: bool = False) -> None:
        self.seed = seed
        self.root = root
        self.certs = certs
        self.findings: list[str] = []
        self.counts: Counter[str] = Counter()
        self.servers: dict[int, Server] = {}
        self.worst = 0.0  # the most the loop computed in one go, in seconds
        self.own = 0.0  # what was computed here and not by a server, where it is much
        self.slowest = 0.0  # the honest client's longest write and read
        self.ready = asyncio.Event()  # it has a session, before the others can fill the table
        r = self.r = random.Random(seed)
        self.n = 3 if r.random() < 0.2 else 1
        self.tls = r.random() < 0.5
        self.port = r.random() < 0.6
        kw: dict[str, Any] = {}
        self.small = r.random() < 0.5
        if self.small:
            kw["client_limits"] = ClientLimits(connections=r.choice([4, 10, 40]), buffered_bytes=r.choice([250_000, 1 << 20]), requests=r.choice([1, 4, 32]),
                                               frame_timeout=0.6, idle_timeout=r.choice([0.8, 5.0]))
        if self.tls and r.random() < 0.8:
            kw["client_quota"] = ClientQuota(sessions=r.choice([None, 3]), connections=r.choice([None, 2]), requests=r.choice([None, 1]),
                                             rate=r.choice([None, 30, 30, 1000]))
        kw["max_sessions"] = r.choice([20, 1000])
        self.kw = kw
        self.batch = r.random() < 0.8
        # Made before it starts: it takes computing.
        self.keys = {who: Keys(certs.tls(who), None) for who in WHO} if self.tls and root else {}

    def __str__(self) -> str:
        return f"seed {self.seed}: {self.n} server(s), tls={self.tls}, client port={self.port}, batch={self.batch}, {self.kw}"

    def found(self, what: str) -> None:
        if len(self.findings) < 20:
            self.findings.append(what)

    # --- Servers ---

    def _make(self, i: int) -> Server:
        config = RaftConfig(random=random.random, batch=self.batch, election_timeout_min_ms=1000 if self.n > 1 else 100,
                            election_timeout_max_ms=2000 if self.n > 1 else 200, snapshot_threshold=100, snapshot_chunk_size=64 << 10)
        return Server(i, self.peers, ready(os.path.join(self.root, str(i)), i), Machine(),
                      config, sync_mode="fsync", transport_options={"max_frame": MAX_COMMAND * 2 * config.max_entries_per_message}, client_addresses=self.front if self.port else None,
                      tls=self.certs.tls(f"server/{i}") if self.tls else None, **self.kw)

    async def _start(self) -> None:
        ports = free_ports(2 * self.n)
        self.peers = {i: ("127.0.0.1", ports[i - 1]) for i in range(1, self.n + 1)}
        self.front = {i: ("127.0.0.1", ports[self.n + i - 1]) for i in self.peers}
        self.doors = self.front if self.port else self.peers
        for i in self.peers:
            self.servers[i] = self._make(i)
            self._count(self.servers[i])
            await self.servers[i].start()
        await until(lambda: any(s.view().role == "leader" for s in self.servers.values()), 15)

    def _refused(self) -> int:
        """How often a limit closed something. Then an answer may be missing."""
        return sum(n for s in self.servers.values() for k, n in s.clients.refused.items() if k != "frame_bytes")

    # --- Clients ---

    async def dial(self, r: random.Random, who: str, door: Optional[int] = None) -> Wire:
        reader, writer = await asyncio.open_connection(*self.doors[door or r.choice(list(self.doors))])
        if not self.tls:
            return Wire(reader, writer, writer)
        s = Secure(reader, writer, self.keys[who].dial)
        try:
            async with asyncio.timeout(10):
                await s.handshake()
        except BaseException:
            writer.transport.abort()
            raise
        return Wire(s, s, writer)

    def _version(self) -> int:
        return next(iter(self.servers.values())).transport.version

    def _has(self, w: Wire) -> bool:
        """Whether a server still has this connection. macOS does not always tell the other end that one was closed: with bytes
        unread and an answer on its way, the client's stayed open, and only its next send ended it (DECISIONS.md)."""
        me = w.raw.get_extra_info("sockname")
        return any(c.writer.get_extra_info("peername") == me for s in self.servers.values() for c in s.clients._open.values())

    async def _send(self, w: Wire, data: bytes, r: random.Random) -> None:
        """In pieces, as a network may give them; or none of them."""
        at = 0
        cut = r.random() < 0.3
        while at < len(data):
            n = r.choice([1, 3, 4, 5, 100, 5000]) if cut and at < 200_000 else 1 << 20
            w.w.write(data[at:at + n])
            at += n
            await w.w.drain()
            if cut and r.random() < 0.3:
                await asyncio.sleep(r.choice([0, 0, 0.001]))

    async def speak(self, key: str, ids: list[str]) -> None:
        """One connection of a hostile client."""
        r = random.Random(key)
        g = Gen(r)
        who = f"client/evil{r.randrange(2)}"
        limit = self.servers[1].clients.frame_bytes
        k = r.random()
        if self.tls and k < 0.08:  # not even TLS
            reader, writer = await asyncio.open_connection(*r.choice(list(self.doors.values())))
            writer.write(r.choice([r.randbytes(80), b"\x16\x03\x01\x02\x00" + r.randbytes(512), b"\x16\x03\x01\xff\xff", b"", g.hello(2)]))
            await asyncio.sleep(r.random() * 0.05)
            writer.transport.abort()
            self.counts["not TLS"] += 1
            return
        before = self._refused()
        w = await self.dial(r, who)
        try:
            if k < 0.25:
                self.counts["bad hello"] += 1
                hello = g.hello(self._version())
                w.listen()
                await self._send(w, hello, r)
                await w.until(lambda: w.ended or w.got or w.bad, 0.05)
                frm = None if self.tls or self.port else refused(hello)  # a client's port, or a client's certificate: no server is there to be told
                if frm is not None and w.got and is_refusal(w.got[0], frm):
                    self.counts["told why"] += 1
                    del w.got[0]
                    await w.until(lambda: w.ended or w.got or w.bad, 0.05)  # nothing is to follow it
                if w.got or w.bad:
                    self.found(f"{key}: answered a hello alone: {hello[:80]!r} with {w.got[0] if w.got else w.bad}")
                return
            stream = b"".join(g.frame(f"{key[-1]}b", ids, limit) for _ in range(r.randrange(1, 25)))
            asked, fatal = judge(stream, limit)
            self.counts["frames"] += len(asked)
            hello = json.dumps({"raft": self._version(), "client": True}).encode()
            end = r.choice(["wait", "wait", "wait", "wait", "abort", "eof", "mute"])
            if end != "mute":
                w.listen()
            await self._send(w, struct.pack(">I", len(hello)) + hello + stream, r)
            self.counts[end] += 1
            if end == "eof" and not self.tls:
                w.w.write_eof()
            if end != "wait":
                await asyncio.sleep(r.random() * 0.1)
            elif fatal:
                if not await w.until(lambda: w.ended, PATIENCE):
                    if self._has(w):
                        self.found(f"{key}: a frame that cannot be read did not end the connection")
                    self.counts["not told"] += 1
            elif not await w.until(lambda: w.ended or len(w.got) >= len(asked), 60 + PATIENCE) or len(w.got) < len(asked):
                if self._refused() == before:
                    self.found(f"{key}: {len(w.got)} answers to {len(asked)} requests, ended={w.ended}; {self._missing(w, asked)}")
            self._compare(key, w, asked)
        finally:
            await w.close()

    @staticmethod
    def _missing(w: Wire, asked: list[tuple[Any, set[str]]]) -> str:
        left = [json.dumps(i) for i, _ in asked]
        for a in w.got:
            if json.dumps(a.get("id")) in left:
                left.remove(json.dumps(a.get("id")))
        return f"none for ids {[x[:40] for x in left[:4]]}"

    def _compare(self, key: str, w: Wire, asked: list[tuple[Any, set[str]]]) -> None:
        if w.bad is not None:
            self.found(f"{key}: {w.bad}")
        for a in w.got:
            self.counts[f"-> {_kind(a)}"] += 1
        t = time.thread_time()
        for a in unasked(asked, w.got)[:1]:
            self.found(f"{key}: nothing asked for this answer: {str(a)[:200]}")
        self.own += time.thread_time() - t

    async def talk(self, key: str) -> None:
        """One request after another in sessions of its own, each answer compared with a model's."""
        r = random.Random(key)
        g, model, prefix = Gen(r), Machine(), f"{key}/"
        sessions: dict[str, list[Any]] = {}  # id -> [seq, answer]
        w: Optional[Wire] = None
        n = 0
        share = self.servers[1].clients.share

        async def ask(fields: dict[str, str]) -> Any:
            nonlocal w, n
            n += 1
            body = ("{" + ",".join(f'"{a}":{b}' for a, b in {"id": str(n), **fields}.items()) + "}").encode("utf-8", "surrogatepass")
            if len(body) > self.servers[1].clients.frame_bytes:
                return {}  # answered without an id: a speaker's to send
            v = json.loads(body)
            end = time.monotonic() + 30
            while time.monotonic() < end:
                if not all(s.running for s in self.servers.values()):
                    return None  # which check() says
                try:
                    if w is None or w.ended:
                        if w is not None:
                            await w.close()
                        lead = next((i for i, s in self.servers.items() if s.view().role == "leader"), None)
                        w = await self.dial(r, f"client/{key.split('/')[1]}", lead)
                        w.listen()
                        hello = json.dumps({"raft": self._version(), "client": True}).encode()
                        w.w.write(struct.pack(">I", len(hello)) + hello)
                    w.got.clear()
                    w.w.write(struct.pack(">I", len(body)) + body)
                    await w.w.drain()
                    if not await w.until(lambda: w.got or w.ended or w.bad, PATIENCE) and not self._has(w):
                        self.counts["not told"] += 1
                        w.ended = True
                    if not (w.got or w.ended or w.bad):
                        self.found(f"{key}: no answer in {PATIENCE:g} s to {body[:200]!r}")
                        return None
                    if w.bad:
                        self.found(f"{key}: {w.bad}")
                        return None
                    if w.got:
                        a = w.got[0]
                        kind = "ok" if "ok" in a else a["error"]
                        if a["id"] != n or kind not in kinds(v):
                            self.found(f"{key}: {body[:200]!r} got {str(a)[:200]}")
                            return None
                        self.counts["conversation"] += 1
                        if kind not in OFTEN:
                            return a
                except OSError:
                    pass
                await asyncio.sleep(0.02)  # closed at a limit, or not now: the same again, which its session makes safe
            self.found(f"{key}: nothing but refusals for 30 s to {body[:200]!r}; last {str(w.got[:1])[:200] if w else None}")
            return None

        for _ in range(r.randrange(20, 60)):
            if len(self.findings) >= 20:
                break
            if not sessions or r.random() < 0.04:
                a = await ask({"op": '"register"'})
                if a is None:
                    break
                if "ok" in a:
                    sessions[a["ok"]] = [0, None]
                elif not sessions:
                    break  # the table is full, and stays so
                continue
            if r.random() < 0.3:
                q = g.query(prefix)
                try:
                    v = json.loads(q)
                except (ValueError, RecursionError):
                    continue
                a = await ask({"op": '"query"', "query": q})
                if a is None:
                    break
                if not a or not plain(v, 64, finite=False):
                    continue  # looked at in ask()
                self._fits(key, q, a, *self._told(model.query, v, "QueryFailed", share), command=False)
                continue
            cid = r.choice(list(sessions))
            s = sessions[cid]
            seq = max(1, s[0] + r.choice([1, 1, 1, 1, 2, 0, -1]))
            c = g.command(prefix)
            try:
                v = json.loads(c)
            except (ValueError, RecursionError):
                continue
            a = await ask({"op": '"command"', "client": json.dumps(cid), "seq": str(seq), "command": c})
            if a is None:
                break
            if not a or kinds({"id": 1, "op": "command", "client": cid, "seq": seq, "command": v}) == {"BadRequest", "OverRate"}:
                continue  # looked at in ask()
            if seq < s[0]:
                want: tuple[str, Any] = ("StaleCommand", None)
            elif seq == s[0]:
                want = s[1]
            else:
                want = self._told(model.apply, v, "CommandFailed", share)
                sessions[cid] = [seq, want]
            self._fits(key, c, a, *want, command=True)
        if w is not None:
            await w.close()

    @staticmethod
    def _told(f: Any, v: Any, failed: str, share: int) -> tuple[str, Any]:
        """What the model answers, as (kind, value)."""
        try:
            out = f(v)
        except Exception:
            return failed, None
        try:
            if f.__name__ == "apply" and not plain(out, 505):
                return "BadResult", None
            text = json.dumps(out, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
            if f.__name__ == "apply":
                text.encode()
        except (TypeError, ValueError, RecursionError):
            return ("BadResult" if f.__name__ == "apply" else failed), None
        # Near the most an answer may take, by a few bytes of its frame or how it is escaped, either is right.
        size = len(text.encode("utf-8", "surrogatepass"))
        return ("either" if size * 3 > share else "ok"), out

    def _fits(self, key: str, sent: str, a: Any, kind: str, value: Any, command: bool) -> None:
        got = "ok" if "ok" in a else a["error"]
        if kind == "either":
            ok = got in ("BadResult", "QueryFailed") or got == "ok" and same(a["ok"], value)
        else:
            ok = got == kind and (kind != "ok" or same(a["ok"], value))
        if not ok:
            self.found(f"{key}: {'command' if command else 'query'} {sent[:120]!r} should get {kind} {str(value)[:80]}, got {str(a)[:200]}")

    # --- Those who press on a limit ---

    async def _greet(self, r: random.Random, who: str = "client/evil0") -> Wire:
        w = await self.dial(r, who, 1)
        hello = json.dumps({"raft": self._version(), "client": True}).encode()
        w.w.write(struct.pack(">I", len(hello)) + hello)
        return w

    async def crowd(self, key: str) -> None:
        """More connections than there may be, which say nothing, half a frame, or ask once."""
        r = random.Random(key)
        most = min(self.servers[1].clients.connections, 60)
        ws: list[Wire] = []
        try:
            for i in range(most + r.randrange(1, 9)):
                with contextlib.suppress(OSError):
                    ws.append(await self._greet(r, f"client/evil{i % 2}"))
                    ws[-1].w.write(r.choice([b"", b"\0\0", b"\0\0\1\0{", b'\0\0\0"{"id":1,"op":"query","query":123456}']))
            self.counts["crowd"] += len(ws)
            await asyncio.sleep(0.1)
        finally:
            for w in ws:
                await w.close()

    async def press(self, key: str) -> None:
        """Large queries and answers, on a few connections at once, read late or never."""
        r = random.Random(key)
        share = self.servers[1].clients.share
        ws: list[Wire] = []
        try:
            for i in range(r.randrange(2, 7)):
                with contextlib.suppress(OSError):
                    w = await self._greet(r, f"client/evil{i % 2}")
                    ws.append(w)
                    big = r.random() < 0.5
                    for n in range(r.randrange(4, 40)):
                        q = f'{{"big":{min(share // 4, 1 << 20)}}}' if big else '"' + "y" * (MAX_COMMAND * 2) + '"'
                        body = b'{"id":%d,"op":"query","query":%s}' % (n, q.encode())
                        w.w.write(struct.pack(">I", len(body)) + body)
                    self.counts["press"] += 1
            await asyncio.sleep(r.random() * 0.4)
            for w in ws:
                if r.random() < 0.6:
                    w.listen()
            await asyncio.sleep(r.random() * 0.4)
        finally:
            for w in ws:
                await w.close()

    async def linger(self, key: str) -> None:
        """One connection that runs out of time, in each way there is: the server closes it."""
        r = random.Random(key)
        s = self.servers[1]
        lim = s.clients.limits
        how = r.choice(["idle", "asked", "frame", "drip", "unread"])
        if not self.small:
            return
        try:
            w = await self._greet(r)
        except OSError:
            return
        drip: Optional[asyncio.Task[None]] = None

        async def drips() -> None:
            with contextlib.suppress(OSError):
                while True:
                    w.w.write(b" ")
                    await w.w.drain()
                    await asyncio.sleep(0.1)

        try:
            w.w.write({"asked": b'\0\0\0"{"id":1,"op":"query","query":123456}', "frame": b"\0\0\1\0{", "drip": b"\0\1\0\0", "idle": b""}.get(how, b""))
            if how == "drip":
                drip = asyncio.create_task(drips())
            if how == "unread":
                body = b'{"id":1,"op":"query","query":{"big":%d}}' % (s.clients.share // 4)
                for _ in range(100):
                    w.w.write(struct.pack(">I", len(body)) + body)
            me = w.raw.get_extra_info("sockname")
            most = lim.idle_timeout if how in ("idle", "asked") else lim.frame_timeout
            await asyncio.sleep(min(0.2, most / 2))
            self.counts[f"linger {how}"] += 1
            try:
                await until(lambda: all(c.writer.get_extra_info("peername") != me for c in s.clients._open.values()), most * 1.5 + 3)
            except AssertionError:
                if how != "unread" or w.raw.transport.is_closing() or any(c.stuck for c in s.clients._open.values() if c.writer.get_extra_info("peername") == me):
                    self.found(f"{key}: a connection ({how}) was not closed {most * 1.5 + 3:.1f} s on, over {most} s")
        finally:
            if drip is not None:
                drip.cancel()
                await asyncio.gather(drip, return_exceptions=True)
            await w.close()

    def _count(self, s: Server) -> None:
        """Have the requests worked on at once counted, for all and by name."""
        real = s.clients.answer
        going: Counter[Optional[str]] = Counter()
        again = [0]

        done: Counter[Optional[str]] = Counter()
        began = time.monotonic()
        rate = s.clients.quota.rate

        async def answer(req: Any, room: Any, who: Optional[str]) -> Any:
            going[who] += 1
            done[who] += 1
            if rate is not None and type(req) is dict and done[who] > (time.monotonic() - began + 1) * rate + 1 + again[0]:
                self.found(f"{done[who]} requests of {who} worked on in {time.monotonic() - began:.1f} s, at a rate of {rate}")
            try:
                if going.total() > s.clients.limits.requests:
                    self.found(f"{going.total()} requests worked on at once, over {s.clients.limits.requests}")
                if who is not None and going[who] > s.clients.each_requests:
                    self.found(f"{going[who]} requests of {who} worked on at once, over {s.clients.each_requests}")
                return await real(req, room, who)
            except clients.Later:
                again[0] += 1  # the same request: worked out again
                raise
            finally:
                going[who] -= 1

        s.clients.answer = answer

    async def honest(self, stop: asyncio.Event) -> None:
        """A client as it should be, among them."""
        c = Client(list(self.doors.values()), tls=self.certs.tls("client/honest") if self.tls else None)
        try:
            n = 0
            await c.call({"put": "honest", "v": n}, timeout=PATIENCE + 8)
            self.ready.set()
            while not stop.is_set():
                began = time.monotonic()
                old = await c.call({"put": "honest", "v": n + 1}, timeout=PATIENCE + 8)
                n += 1
                now = await c.query({"get": "honest"}, timeout=PATIENCE + 8)
                self.counts["honest"] += 1
                if (old, now) != (n - 1, n):
                    self.found(f"the honest client wrote {n} over {n - 1}, was told {old!r} was there, and read {now!r}")
                    return
                self.slowest = max(self.slowest, time.monotonic() - began)
                await asyncio.sleep(0.005)
        except Exception as e:
            self.found(f"the honest client got {type(e).__name__}: {e}")
        finally:
            self.ready.set()
            await c.close()

    # --- The round ---

    async def _watch(self) -> None:
        over: set[Any] = set()
        while True:
            t = time.thread_time() - self.own
            await asyncio.sleep(0.005)
            self.worst = max(self.worst, time.thread_time() - self.own - t)
            for s in self.servers.values():
                if s.clients.held > s.clients.buffered_bytes:
                    self.found(f"{s.clients.held} bytes held for clients, over {s.clients.buffered_bytes}")
                if len(s.clients) > s.clients.connections:
                    self.found(f"{len(s.clients)} clients, over {s.clients.connections}")
                each = [c.held for c in s.clients._open.values()]
                if s.clients.held != sum(each) or min(each, default=0) < 0:
                    self.found(f"{s.clients.held} bytes held for clients, and of each {each}")
                for c in s.clients._open.values():
                    waits = c.writer.transport.get_write_buffer_size()
                    if waits <= c.held + UNCOUNTED:
                        over.discard(c)
                    elif c in over:  # twice: one that has ended lets go of what it held a turn or two before it is closed
                        self.found(f"{waits} bytes wait to be sent to one client, and {c.held} are counted for it")
                    else:
                        over.add(c)
                for who in s.clients._who.values():
                    if len(who.conns) > s.clients.each_connections:
                        self.found(f"{len(who.conns)} connections of {who.name}, over {s.clients.each_connections}")

    async def run(self, workers: int = 6, each: int = 12) -> list[str]:
        loop = asyncio.get_running_loop()

        def unhandled(_: Any, c: dict[str, Any]) -> None:
            e = c.get("exception")
            if not (isinstance(e, OSError) and e.errno == errno.ENOTCONN):  # write_eof(), which only speak() calls, on one just closed
                self.found(f"unhandled: {c.get('message')}: {e!r}"[:400])

        loop.set_exception_handler(unhandled)
        stop = asyncio.Event()
        with self._listening():
            tasks0, files0 = len(asyncio.all_tasks()), _files()
            watch: Optional[asyncio.Task[None]] = None
            try:
                await self._start()
                watch = asyncio.create_task(self._watch())
                honest = asyncio.create_task(self.honest(stop))
                await self.ready.wait()
                idle = {i: self._tasks(s) for i, s in self.servers.items()}

                async def speaker(k: int) -> None:
                    # Under TLS those of others too, which only their owners may use: the honest client's is the first.
                    ids = ["1", "2", "3", "4", str(1000 + k)] if self.tls else [str(1000 + k)]
                    for j in range(each):
                        try:
                            async with asyncio.timeout(90):
                                await self.speak(f"{self.seed}/{j}/{k}", ids)
                        except TimeoutError:
                            self.found(f"{self.seed}/{j}/{k}: hung")
                        except OSError:
                            self.counts["cut off"] += 1  # by a limit, or for what it said

                async def presser(k: int) -> None:
                    for j in range(max(1, each // 4)):
                        for f in (self.crowd, self.press, self.linger):
                            await f(f"{self.seed}/{j}/p{k}")

                await asyncio.gather(*[speaker(k) for k in range(workers)], *[self.talk(f"{self.seed}/t{k}") for k in range(2)], presser(0), presser(1))
                stop.set()
                await honest
                await self.check(idle)
            except Exception as e:
                self.found(f"the round ended with {type(e).__name__}: {e}")
            finally:
                if watch is not None:
                    watch.cancel()
                    await asyncio.gather(watch, return_exceptions=True)
                for s in self.servers.values():
                    await s.stop()
            if not self.findings:
                await self.again()
            for _ in range(100):
                if len(asyncio.all_tasks()) <= tasks0 and _files() <= files0:
                    break
                await asyncio.sleep(0.02)
            else:
                self.found(f"left behind: {len(asyncio.all_tasks()) - tasks0} tasks, {_files() - files0} files")
            gc.collect()  # a task's exception that nobody took is told of when it is collected
            await asyncio.sleep(0)
        if self.slowest > SLOW:
            self.found(f"the honest client waited {self.slowest:.1f} s for a write and a read")
        if self.worst > STALL:
            self.found(f"the event loop was held for {self.worst:.1f} s of computing")
        return self.findings

    @contextlib.contextmanager
    def _listening(self) -> Iterator[None]:
        """Errors logged are findings, and so is a request that takes more than is counted for it."""
        outer = self

        class Log(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                outer.found(f"logged: {record.getMessage()}"[:400])

        class Weighed(clients._Request):
            __slots__ = ()

            def __init__(self, value: Any, size: int) -> None:
                super().__init__(value, size)
                took = weight(value)
                # Counted, not measured (clients._grows), so up to twice as much passes.
                if took > 2 * size + 2000 and size < outer.servers[1].clients.share:
                    outer.found(f"a request that takes {took} bytes was counted as {size}: {str(value)[:100]!r}")

        h = Log(logging.ERROR)
        quiet = logging.NullHandler()
        log = logging.getLogger("raft_kv")
        log.addHandler(h)
        log.addHandler(quiet)
        was, log.propagate = log.propagate, False
        try:
            with mock.patch.object(clients, "_Request", Weighed):
                yield
        finally:
            log.propagate = was
            log.removeHandler(h)
            log.removeHandler(quiet)

    @staticmethod
    def _tasks(s: Server) -> int:
        return len(s.transport._inbound)

    def _accounts(self, s: Server) -> dict[str, Any]:
        """All that is held for clients: nothing, once they are gone."""
        c = s.clients
        left = {"connections": len(c), "held": c.held, "going": len(c._going), "turns": c.limits.requests - c._turns._value,
                "unsaid": len(s.transport._unsaid), "proposals": len(s._proposals), "reads": len(s._reads) + len(s._ready), "waiting": len(s._waiting)}
        for who in c._who.values():
            left[f"of {who.name}"] = (who.held + len(who.conns) + c.each_requests - who.turns._value + clients.WAITING - who.waits._value
                                      + (len(who.rate._line) if who.rate is not None else 0))
        return {k: v for k, v in left.items() if v}

    async def check(self, idle: dict[int, int]) -> None:
        """What must hold once everybody has gone."""
        for i, s in self.servers.items():
            if not s.running or s.failure is not None:
                self.found(f"server {i} failed: {s.failure!r}")
                return
        end = time.monotonic() + PATIENCE
        while any(self._accounts(s) for s in self.servers.values()) and time.monotonic() < end:
            await asyncio.sleep(0.02)
        for i, s in self.servers.items():
            if left := self._accounts(s):
                self.found(f"server {i} still holds, with no client left: {left}")
        try:
            await until(lambda: len({s.view().commit_index for s in self.servers.values()}) == 1
                        and all(s.view().last_applied == s.view().commit_index for s in self.servers.values()), 10)
        except AssertionError:
            self.found(f"the servers did not catch up: {[(s.view().commit_index, s.view().last_applied) for s in self.servers.values()]}")
        states = {json.dumps(s.sessions.snapshot(), sort_keys=True) for s in self.servers.values()}
        if len(states) != 1:
            self.found("the servers' states differ")
        self.state = states.pop()
        owners = Counter(row[4] for row in json.loads(self.state)["sessions"] if len(row) > 4)
        if self.tls != bool(owners) or max(owners.values(), default=0) > self.servers[1].clients.each_sessions:
            self.found(f"sessions by owner {dict(owners)}, with tls={self.tls} and {self.servers[1].clients.each_sessions} for each")
        self.counts["entries"] = self.servers[1].view().commit_index

    async def again(self) -> None:
        """What was written can be read back: every server on its directory, with the state it had."""
        self.servers = {i: self._make(i) for i in self.servers}
        try:
            for s in self.servers.values():
                await s.start()
            await until(lambda: any(s.view().role == "leader" for s in self.servers.values()), 15)
            leader = next(s for s in self.servers.values() if s.view().role == "leader")
            await leader.read(lambda _: None, 10)
            if json.dumps(leader.sessions.snapshot(), sort_keys=True) != self.state:
                self.found("started again, it has another state")
        except Exception as e:
            self.found(f"started again: {type(e).__name__}: {e}")
        finally:
            for s in self.servers.values():
                await s.stop()


def _files() -> int:
    return len(os.listdir("/dev/fd"))


def one(seed: int, certs: Certs, workers: int = 6, each: int = 12) -> Round:
    """Run one round."""
    root = tempfile.mkdtemp()
    try:
        r = Round(seed, root, certs)
        asyncio.run(r.run(workers, each))
        return r
    finally:
        shutil.rmtree(root, ignore_errors=True)


def main(argv: Optional[list[str]] = None) -> int:
    p = argparse.ArgumentParser(prog="python -m tests.fuzz", description="Fuzz the client protocol against live servers.")
    p.add_argument("--seed", type=int, default=None, help="the first round's; the next has the next (default: random)")
    p.add_argument("--rounds", type=int, default=None, help="stop after this many")
    p.add_argument("--seconds", type=float, default=60, help="start no round after this long")
    p.add_argument("--keep-going", action="store_true", help="do not stop at the first round that finds something")
    a = p.parse_args(argv)
    seed = random.randrange(1 << 32) if a.seed is None else a.seed
    total: Counter[str] = Counter()
    failed = rounds = 0
    worst = slowest = 0.0
    made = tempfile.mkdtemp()
    end = time.monotonic() + a.seconds
    try:
        certs = Certs(made)
        while rounds != a.rounds and (time.monotonic() < end or rounds == 0):
            r = one(seed + rounds, certs)
            rounds += 1
            total += r.counts
            worst, slowest = max(worst, r.worst), max(slowest, r.slowest)
            if r.findings:
                failed += 1
                print(r, *r.findings, sep="\n    ", flush=True)
                if not a.keep_going:
                    break
    finally:
        shutil.rmtree(made, ignore_errors=True)
    print(f"{rounds} rounds from seed {seed}, {failed} with findings; the loop held at most {worst * 1000:.0f} ms, "
          f"the honest client's slowest turn {slowest * 1000:.0f} ms")
    print(", ".join(f"{k} {v}" for k, v in sorted(total.items())))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
