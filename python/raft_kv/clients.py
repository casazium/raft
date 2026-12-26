"""What remote clients may take of a server: connections, bytes held, requests in flight, and time.

Every client is taken to be hostile: it may open connections and say nothing, send half a frame, read none of
its answers, or send requests as fast as it can. Without limits one such client had a server hold 1 GiB, or
take every file it may open, or cut another client from 4,000 writes a second to 14 (DECISIONS.md, "Limits on clients").

Clients holds each connection from when it is accepted (enter) to when it is closed (leave), and serves it
(serve): reads requests, has each answered, and writes the answers. At a limit (ClientLimits):

- connections: one is closed for the new one: the oldest that never asked anything, or else the one longest in a frame
  (past a second), or else the one idle longest. With a request of each being worked on, the new one is refused.
- buffered_bytes: the connection held most for is closed, until the rest fit. Alone, no connection
  can reach it, as each of these has a third: its requests, past which it is not read from; the results of its queries, past which
  one is worked out again once others are sent; and the answer being written, which no other kind of answer is encoded before.
- requests: no more are begun, and each connection waits with one request read, first come first served. So
  each gets its turn, however many requests another has sent. A turn ends when the answer is there, not when it is read.
- frame_bytes: the frame is read past, not held, and answered with an error that names the limit and no id.
- frame_timeout: a connection that takes longer to send a frame it began, or reads nothing of an answer, is closed.
- idle_timeout: a connection with nothing asked and nothing owed is closed.

With TLS a client has a name, and a quota (ClientQuota) of the connections and the requests at once, for all its connections together, and of the
table of sessions; and a rate, if given. Past the second and the last its requests wait. And at buffered_bytes the client held
most for loses a connection, not the connection held most for.

A closed connection says nothing to its client, which dials again: a retry in its session is safe.
"""

from __future__ import annotations

import asyncio
import json
import math
import re
import resource
import struct
import time
from collections import Counter, deque
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, cast

from .errors import BadRequest, OverRate, QueryFailed
from .metrics import Histogram
from .tls import Certificates, Reader, Secure, Shown, Writer

_LEN = struct.Struct(">I")
_WIDE = re.compile(rb"[\xf0-\xf7]")
#: Requests worked on at once for one connection; past that the server stops reading from it.
CLIENT_IN_FLIGHT = 128
#: The most connections by default, where the process may open twice as many files.
CONNECTIONS = 1024
#: The bytes held for clients by default.
BUFFERED = 64 << 20
#: Seconds a frame may have been arriving before its connection is closed for a new one, ahead of an idle one.
SLOW_FRAME = 1.0
#: The most read at once of a frame, so of what is not yet counted.
_PIECE = 64 << 10
#: Seconds of answers encoded and written in one go, before everything else has a turn of the event loop.
WRITE_SLICE = 0.005


@dataclass(frozen=True)
class ClientQuota:
    """The most each client may take of one server, by the name in its certificate (raft_kv.tls), however many connections it
    makes. None: for sessions and connections half of what there is for all; for the others no limit of its own."""

    #: Sessions in the table, the cluster's. One more takes the place of the client's own least recently used, if that is
    #: idle (Server's session_idle), and is refused if not. The leader's setting is the one that counts.
    sessions: Optional[int] = None
    #: Open connections. One of its own is closed for a new one, chosen as at ClientLimits.connections.
    connections: Optional[int] = None
    #: Requests being worked on. Not limited by default: at any such limit the leader's batches are small, and a service with one certificate
    #: and 512 connections did 6,600 writes a second, not 16,000; a flood of another's is held off better by a rate.
    requests: Optional[int] = None
    #: Requests a second, over time; a second's worth may come at once. More wait, up to a second (or half the request's timeout, if
    #: that is less), and if that is not enough are answered OverRate, undone; Client asks again by itself. None: no limit, since only you
    #: know what your clients need; without one, a client that asks as fast as it can still slows the others.
    rate: Optional[float] = None

    def resolved(self, sessions: int, connections: int, requests: int) -> tuple[int, int, int]:
        """(sessions, connections, requests) with None filled in from what all have. Raises ValueError for quotas that cannot work."""
        for name, n in (("sessions", self.sessions), ("connections", self.connections), ("requests", self.requests)):
            if n is not None and (type(n) is not int or n < 1):
                raise ValueError(f"client_quota: {name} must be a whole number from 1")
        r = self.rate
        if r is not None and (type(r) not in (int, float) or not math.isfinite(r) or r <= 0):
            raise ValueError("client_quota: rate must be a positive number of requests a second")

        def half(n: Optional[int], all_: int) -> int:
            return max(1, all_ // 2) if n is None else n

        return half(self.sessions, sessions), half(self.connections, connections), requests if self.requests is None else self.requests


@dataclass(frozen=True)
class ClientLimits:
    """Limits on one server's remote clients together, and on each (raft_kv.clients)."""

    #: Open connections. None: 1,024, or half the files the process may open if that is less, so that
    #: peers and the disk always find one.
    connections: Optional[int] = None
    #: Bytes held for clients: requests being read or worked on, and encoded answers not yet taken. A third is the most
    #: one connection's requests may take, and the most an answer may. None: 64 MiB, or three times frame_bytes if that is more.
    buffered_bytes: Optional[int] = None
    #: Requests being worked on. At most CLIENT_IN_FLIGHT of them for one connection.
    requests: int = 512
    #: The largest request frame. None: three times the server's max_command_bytes, which is one in JSON with every
    #: character escaped, and 64 KiB; or a third of buffered_bytes, if that is given and less.
    frame_bytes: Optional[int] = None
    #: Seconds a frame may take to arrive once begun, and an answer may wait with nothing of it read.
    frame_timeout: float = 10.0
    #: Seconds a connection may stay open with nothing asked.
    idle_timeout: float = 300.0

    def resolved(self, max_command_bytes: int) -> tuple[int, int, int]:
        """(connections, frame_bytes, buffered_bytes) with None filled in. Raises ValueError for limits that cannot work."""
        connections, frame, held = self.connections, self.frame_bytes, self.buffered_bytes
        if connections is None:
            files = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
            connections = CONNECTIONS if files == resource.RLIM_INFINITY else max(1, min(CONNECTIONS, files // 2))
        for name, n in (("connections", connections), ("buffered_bytes", held), ("requests", self.requests),
                        ("frame_bytes", frame)):
            if n is not None and (type(n) is not int or n < 1):
                raise ValueError(f"client_limits: {name} must be a whole number from 1")
        for name, s in (("frame_timeout", self.frame_timeout), ("idle_timeout", self.idle_timeout)):
            if type(s) not in (int, float) or not math.isfinite(s) or s <= 0:
                raise ValueError(f"client_limits: {name} must be a positive number of seconds")
        if frame is None:
            frame = 3 * max_command_bytes + (64 << 10)
            if held is not None:
                frame = min(frame, max(1, held // 3))
        if held is None:
            held = max(BUFFERED, 3 * frame)
        if frame > held // 3:
            raise ValueError(f"client_limits: a frame of frame_bytes, {frame}, does not fit a third of buffered_bytes, {held}")
        return connections, frame, held


def _grows(text: bytes) -> int:
    """About how many bytes more JSON text takes parsed: "[]," is 3 bytes as text and 64 as a list in one, so 1 MiB
    could take 25. Counted, not measured, since measuring costs more than parsing: too much for commas in strings.
    And a string takes 4 bytes for each character if one of them is past U+FFFF, or 2 if past U+00FF."""
    n = 64 * (text.count(b",") + text.count(b"[")) + 240 * text.count(b"{")
    if b"\\u" in text or not text.isascii() and _WIDE.search(text):
        return n + 3 * len(text)
    return n if text.isascii() else n + len(text)


#: What a request may ask (Server._client_request).
OPS = ("register", "command", "query", "admin")


class Later(Exception):
    """A query's result does not fit beside its connection's others."""


class Dropped(ConnectionError):
    """This connection was closed at a limit."""


#: The longest a request waits for its client's rate, in seconds: less than Client's attempt_timeout, or it would be given up and sent
#: again while the first was still to be worked on, and counted.
PACED = 1.0
#: How many of one client's requests may wait for its rate; past that its connections are not read.
WAITING = 1024


class _Line:
    """One client's requests in line for its rate. Next is the connection that has gone longest without one: or one with many requests
    would leave the client's others, which may be other processes, nothing, and so would one that asks again as it is answered. A request counts as it is let go, so one that leaves the line costs nothing."""

    def __init__(self, rate: float, now: float) -> None:
        self.rate = rate
        self.spent = 0.0  # requests let go, less what the rate has allowed since: past a second's worth, more wait
        self.at = now  # when that was so
        self._line: dict[_Conn, deque[asyncio.Future[None]]] = {}
        self._gone = 0  # how many went from the line
        self._timer: Optional[asyncio.TimerHandle] = None

    def left(self, now: float) -> float:
        """What is still spent now."""
        return max(0.0, self.spent - (now - self.at) * self.rate)

    def _short(self) -> float:
        """How long until one more may go, or 0 now."""
        now = asyncio.get_running_loop().time()
        self.spent, self.at = self.left(now), now
        return max(0.0, (self.spent + 1 - max(1.0, self.rate)) / self.rate)

    def at_once(self) -> bool:
        """Let one go now, if nobody waits and the rate allows it."""
        if self._line or self._short() > 0:
            return False
        self.spent += 1
        return True

    async def go(self, conn: _Conn, most: float) -> bool:
        """Wait to be let go, up to `most` seconds; whether it was."""
        f = asyncio.get_running_loop().create_future()
        if conn.went is None:
            conn.went = self._gone
        self._line.setdefault(conn, deque()).append(f)
        if self._timer is None:
            self._next()
        try:
            await asyncio.wait((f,), timeout=most)
            return f.done()
        except asyncio.CancelledError:
            if f.done():
                self.spent -= 1  # let go, and never worked on
            raise
        finally:
            if not f.done():
                mine = self._line[conn]
                mine.remove(f)
                if not mine:
                    del self._line[conn]

    def _next(self) -> None:
        self._timer = None
        while self._line:
            wait = self._short()
            if wait > 0:
                self._timer = asyncio.get_running_loop().call_later(wait, self._next)
                return
            conn = min(self._line, key=lambda c: c.went or 0)
            line = self._line[conn]
            line.popleft().set_result(None)
            self.spent += 1
            self._gone += 1
            conn.went = self._gone
            if not line:
                del self._line[conn]


class _Who:
    """One client by name: its connections, and what they take together."""

    def __init__(self, name: str, requests: int, rate: Optional[_Line]) -> None:
        self.name = name
        self.conns: set[_Conn] = set()
        self.held = 0
        self.turns = asyncio.Semaphore(requests)
        self.waits = asyncio.Semaphore(WAITING)
        self.rate = rate


class _Conn:
    """One client's connection."""

    def __init__(self, writer: Writer, now: float) -> None:
        self.writer = writer
        self.task = asyncio.current_task()
        self.held = 0  # bytes counted for it
        self.asks = 0  # those of them for its requests
        self.answered = asyncio.Event()  # set as a request's bytes are let go
        self.owes = 0  # those of them for results of queries
        self.paid = asyncio.Event()  # set as a result's bytes are let go
        self.again = asyncio.Lock()  # held by the one query worked out again
        self.lock = asyncio.Lock()  # held to write
        self.asked = False  # whether it has had a request finished
        self.working = 0  # requests begun and not finished
        self.last = now  # when it last asked or was answered
        self.began: Optional[float] = None  # when the frame now arriving did
        self.stuck: Optional[tuple[float, int]] = None  # an answer waits to be read: since when no less was left, and how much
        self.dropped = False
        self.went: Optional[int] = None  # when a request of its last went from its client's _Line, by that line's count
        self.line = asyncio.Lock()  # one of its requests at a time in the line for a turn
        self.who: Optional[_Who] = None  # with TLS, once its hello has come
        self.shown: Optional[Shown] = None  # its certificate, once it is taken


class _Request:
    """One request, parsed, and the bytes held for it."""

    __slots__ = ("value", "size", "turn", "result", "waits", "op", "read")

    def __init__(self, value: Any, size: int) -> None:
        self.value = value
        self.size = size
        self.turn = False  # whether it has one of the turns
        self.result = 0  # bytes held for its result
        self.waits = False  # whether it has one of its client's places to wait for the rate
        op = value.get("op") if type(value) is dict else None
        self.op = op if type(op) is str and op in OPS else "other"  # what it asks, for the counts: never a client's own word
        self.read = time.monotonic()  # when it had been read


class Clients:
    """One server's remote clients. answer(request, room, the client's name or None) gives the response, having
    called room(bytes) for a query's result as it has it, and raised what that raises; encode(response) its frame; say(kind, why)
    is called each time a limit closes or refuses something."""

    #: The kinds in `refused`.
    LIMITS = ("connections", "each_connections", "buffered_bytes", "frame_bytes", "frame_timeout", "unread", "idle_timeout", "revoked")

    def __init__(self, limits: ClientLimits, max_command_bytes: int,
                 answer: Callable[[Any, Callable[[int], None], Optional[str]], Awaitable[dict[str, Any]]],
                 encode: Callable[[dict[str, Any]], bytes], say: Callable[[str, str], None],
                 quota: ClientQuota = ClientQuota(), max_sessions: int = 4) -> None:
        self.limits = limits
        self.connections, self.frame_bytes, self.buffered_bytes = limits.resolved(max_command_bytes)
        #: What one client may have by name, and those that have a connection, or spent some of their rate not long ago.
        self.quota = quota
        self.each_sessions, self.each_connections, self.each_requests = quota.resolved(max_sessions, self.connections, limits.requests)
        self._who: dict[str, _Who] = {}
        self.certificates = Certificates()
        #: How many requests waited for their client's rate.
        self.paced = 0
        #: The most of them one connection's requests may take, or its queries' results, or one answer.
        self.share = self.buffered_bytes // 3
        self.answer = answer
        self.encode = encode
        self.say = say
        self.held = 0
        # What connections dropped but not yet ended still hold: their tasks see it only in the loop's next turn.
        self._going: dict[Writer, int] = {}
        self._gone = asyncio.Event()
        #: How often each limit closed or refused something: "connections", "buffered_bytes", "frame_bytes", "frame_timeout",
        #: "unread" (an answer nobody reads) and "idle_timeout"; "each_connections", a client's own; and "revoked", its certificate no longer taken.
        self.refused: Counter[str] = Counter()
        #: Answers handed over to be sent, by what was asked (OPS, or "other") and what came of it ("ok", or the error's kind); and how long each took.
        self.answers: Counter[tuple[str, str]] = Counter()
        self.answer_seconds = {op: Histogram() for op in (*OPS, "other")}
        self._open: dict[Writer, _Conn] = {}
        self._turns = asyncio.Semaphore(limits.requests)
        self._write_until: Optional[float] = None  # when this turn of the loop has written enough; None: nothing yet
        self._writes: deque[tuple[asyncio.Future[int], Callable[[], int]]] = deque()  # answers for later turns
        self._timer: Optional[asyncio.TimerHandle] = None

    def __len__(self) -> int:
        return len(self._open)

    # --- Connections --------------------------------------------------------------

    def enter(self, writer: Writer) -> bool:
        """Take a connection, from the task that will serve it, or refuse it."""
        loop = asyncio.get_running_loop()
        if len(self._open) >= self.connections:
            free = [c for c in self._open.values() if not c.working]
            if not free:
                self._refuse("connections", f"refused a client: {self.connections} are connected, each with a request being worked on")
                return False
            now = loop.time()
            self._drop(min(free, key=lambda c: self._worth(c, now)), "connections", f"closed a client for a new one: {self.connections} are connected")
        self._open[writer] = _Conn(writer, loop.time())
        if self._timer is None:
            self._timer = loop.call_later(self._every(), self._sweep)
        return True

    @staticmethod
    def _worth(c: _Conn, now: float) -> tuple[int, float]:
        """The least is closed first for a new one. Those that never asked, oldest first, before any that did: or whoever opens
        connections and says nothing, or half a frame, pushes out the clients that are between two requests."""
        if not c.asked:
            return 0, c.last
        if c.began is None:
            return 2, c.last
        return 1 if now - c.began > SLOW_FRAME else 3, c.began

    def leave(self, writer: Writer) -> None:
        """The connection is closed; one never taken, or dropped already, is ignored."""
        c = self._open.pop(writer, None)
        if c is not None:
            self._forget(c)
            # Not closed, which waits for the client to read what is left: one that ended its side and read nothing kept that
            # for ever, counted nowhere, and on 3.12+ held up stop().
            writer.transport.abort()
        if self._going.pop(writer, None) is not None and not self._going:
            self._gone.set()
        if not self._open and self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def close(self, writer: Writer, why: str) -> None:
        """Close a client whose certificate is no longer taken, with what it asked; one not taken yet is ignored."""
        c = self._open.get(writer)
        if c is not None:
            self._drop(c, "revoked", f"closed a client: {why}")

    def _join(self, c: _Conn, name: str) -> bool:
        """Count a connection as this client's, or refuse it."""
        now = asyncio.get_running_loop().time()
        who = self._who.get(name)
        if who is None:
            # Those gone, whose rate has nothing left to tell. Looked for only as one is added: there are as many as certificates.
            for w in [w for w in self._who.values() if not w.conns and (w.rate is None or not w.rate.left(now))]:
                del self._who[w.name]
            who = self._who[name] = _Who(name, self.each_requests, None if self.quota.rate is None else _Line(self.quota.rate, now))
        if len(who.conns) >= self.each_connections:
            free = [x for x in who.conns if not x.working]
            if not free:
                self._refuse("each_connections", f"refused {name}: it has {len(who.conns)} connections, each with a request being worked on")
                return False
            self._drop(min(free, key=lambda x: self._worth(x, now)), "each_connections", f"closed a connection of {name} for its new one: it has {len(who.conns)}")
        c.who = who
        who.conns.add(c)
        if isinstance(c.writer, Secure) and c.writer.ending is not None:
            c.shown = self.certificates.came(name, c.writer.serial, c.writer.ending)
        return True

    def _forget(self, c: _Conn) -> None:
        c.dropped = True  # what it still gives back was given back here
        if c.who is not None:
            c.who.held -= c.held
            c.who.conns.discard(c)
            if c.shown is not None:
                c.shown.went(asyncio.get_running_loop().time())
        self.held -= c.held
        c.held = 0

    def _drop(self, c: _Conn, kind: str, why: str) -> None:
        del self._open[c.writer]
        self._going[c.writer] = c.held
        self._gone.clear()
        self._forget(c)
        self._refuse(kind, why)
        c.writer.transport.abort()  # not closed, which waits for the client to read what it is owed
        assert c.task is not None
        c.task.cancel()

    def _refuse(self, kind: str, why: str) -> None:
        self.refused[kind] += 1
        self.say(kind, why)

    def _every(self) -> float:
        return min(self.limits.frame_timeout, self.limits.idle_timeout) / 4

    def _sweep(self) -> None:
        """Close what has run out of time. One timer for all, rather than one for each frame, which every request would pay for."""
        loop = asyncio.get_running_loop()
        now, lim = loop.time(), self.limits
        self._timer = loop.call_later(self._every(), self._sweep)
        for c in list(self._open.values()):
            if c.stuck is not None:
                left = c.writer.transport.get_write_buffer_size()
                if left < c.stuck[1]:
                    c.stuck = (now, left)
                elif now - c.stuck[0] >= lim.frame_timeout:
                    self._drop(c, "unread", f"closed a client that read nothing of its answers for {lim.frame_timeout:g} s")
                    continue
            if c.began is not None:
                if now - c.began >= lim.frame_timeout:
                    self._drop(c, "frame_timeout", f"closed a client that took over {lim.frame_timeout:g} s to send a request")
            elif not c.working and now - c.last >= lim.idle_timeout:
                self._drop(c, "idle_timeout", f"closed a client that asked nothing for {lim.idle_timeout:g} s")

    # --- Bytes --------------------------------------------------------------------

    def _hold(self, c: _Conn, n: int) -> None:
        if c.dropped:
            raise Dropped("closed at a limit")
        c.held += n
        self.held += n
        if c.who is not None:
            c.who.held += n
        while self.held > self.buffered_bytes:
            # Of the client held most for, by name if it has one, or many connections of one would be safe behind another's large request.
            most = max(self._open.values(), key=lambda x: (x.held if x.who is None else x.who.held, x.held))
            self._drop(most, "buffered_bytes", f"closed the client held most for, {most.held} bytes: {self.buffered_bytes} are held for clients together")

    def _release(self, c: _Conn, n: int) -> None:
        if not c.dropped:
            c.held -= n
            self.held -= n
            if c.who is not None:
                c.who.held -= n

    # --- Serving ------------------------------------------------------------------

    async def _room(self, c: _Conn, n: int, own: int) -> None:
        """Wait until n more bytes of requests, own of them held already, fit this connection's share, or it has no others."""
        while c.asks - own + n > self.share and c.asks > own:
            c.answered.clear()
            await c.answered.wait()

    async def _read(self, c: _Conn, reader: Reader) -> Optional[_Request]:
        """The next request, held for and counted as working, or None at a clean end."""
        loop = asyncio.get_running_loop()
        while True:
            try:
                head = await reader.readexactly(_LEN.size)
            except asyncio.IncompleteReadError as e:
                if e.partial:
                    raise ValueError("connection ended inside a frame header") from None
                return None
            (n,) = _LEN.unpack(head)
            if n == 0:
                raise ValueError("a frame of 0 bytes")
            keep = n <= self.frame_bytes
            if keep and c.asks + n > self.share:
                await self._room(c, n, 0)
            c.began = loop.time()
            parts: list[bytes] = []
            left = n
            while left:
                piece = await reader.read(min(left, _PIECE))
                if not piece:
                    raise ValueError("connection ended inside a frame")
                left -= len(piece)
                if keep:
                    c.asks += len(piece)
                    self._hold(c, len(piece))
                    parts.append(piece)
            c.began = None
            c.last = loop.time()
            if keep:
                c.working += 1  # so not idle while it waits below, or for its turn
                text = b"".join(parts)
                del parts
                more = min(_grows(text), self.share - n)
                if more:
                    await self._room(c, n + more, n)
                    c.asks += more
                    self._hold(c, more)
                if more > _PIECE:
                    # Many can have a large frame whole in one turn of the loop. Parsed at once, each pushing out the
                    # one before, all were in memory together: 30 took 800 MiB.
                    while self._going:
                        await self._gone.wait()
                try:
                    return _Request(json.loads(text), n + more)
                except RecursionError:
                    raise ValueError("a frame nested too deeply to parse") from None
            self._refuse("frame_bytes", f"refused a client's request of {n} bytes: over {self.frame_bytes}")
            async with c.lock:
                await self._write(c, self.encode({"id": None, "error": BadRequest.kind, "limit": self.frame_bytes,
                                                  "message": f"a request of {n} bytes; this server takes {self.frame_bytes}"}))

    async def _write(self, c: _Conn, data: bytes, held: int = 0) -> None:
        """Write one answer, holding c.lock, with held bytes of it held already."""
        await self._written(c, self._put(c, data, held))

    def _put(self, c: _Conn, data: bytes, held: int) -> int:
        """_write's first half: hand data over to be sent. Returns the bytes more held for it, which _written gives back."""
        more = max(0, len(data) - held)
        self._hold(c, more)
        try:
            c.writer.write(data)
        except BaseException:
            self._release(c, more)
            raise
        c.stuck = (asyncio.get_running_loop().time(), c.writer.transport.get_write_buffer_size())
        return more

    async def _written(self, c: _Conn, more: int) -> None:
        """Wait until what _put handed over has gone, but for what the transport buffers."""
        try:
            try:
                await c.writer.drain()
            finally:
                c.stuck = None
        finally:
            self._release(c, more)

    async def _sliced(self, write: Callable[[], int]) -> int:
        """write(), which encodes and writes an answer, now or in a later turn of the loop: each does so for WRITE_SLICE. One
        sync can let go of all that was applied during it, and written in one go that kept the loop from everything else
        (DECISIONS.md, "Entries applied a slice at a time"). First come, first written, or one connection's could hold up
        all others'. Called holding c.lock, so there is one of each connection at most."""
        if self._write_until is None or time.monotonic() < self._write_until:  # so none are waiting: _next_slice stops only when it is over
            self._begin_slice()
            return write()
        fut = asyncio.get_running_loop().create_future()
        self._writes.append((fut, write))
        return cast(int, await fut)

    def _begin_slice(self) -> None:
        if self._write_until is None:
            self._write_until = time.monotonic() + WRITE_SLICE
            asyncio.get_running_loop().call_soon(self._next_slice)

    def _next_slice(self) -> None:
        self._write_until = None
        while self._writes and (self._write_until is None or time.monotonic() < self._write_until):
            self._begin_slice()
            fut, write = self._writes.popleft()
            if fut.done():
                continue  # its connection has ended
            try:
                fut.set_result(write())
            except Exception as e:
                fut.set_exception(e)

    async def _turn(self, c: _Conn, r: _Request) -> None:
        """Wait for a turn: of the client's own first, so that however many it has waiting, few of them are in the line of all."""
        if c.who is not None:
            await c.who.turns.acquire()
        try:
            await self._turns.acquire()
        except asyncio.CancelledError:
            if c.who is not None:
                c.who.turns.release()
            raise
        r.turn = True

    def _turn_over(self, c: _Conn, r: _Request) -> None:
        if r.turn:
            r.turn = False
            self._turns.release()
            if c.who is not None:
                c.who.turns.release()

    async def _pace(self, c: _Conn, who: _Who, line: _Line, r: _Request) -> bool:
        """Wait until the client's rate allows this request; False if that would be too long."""
        if line.at_once():
            self._wait_over(who, r)
            return True
        self.paced += 1
        self.say("rate", f"{who.name} asks more than {line.rate:g} requests a second: they wait")
        loop = asyncio.get_running_loop()
        began = loop.time()
        t = r.value.get("timeout") if type(r.value) is dict else None
        timed = type(t) in (int, float) and 0 < t < 2 * PACED  # type: ignore[operator]
        going = await line.go(c, t / 2 if timed else PACED)  # type: ignore[operator]
        waited = loop.time() - began
        if going and timed:
            r.value["timeout"] = max(0.001, t - waited)  # type: ignore[operator]  # or the client has given up before the server does
        if not going:
            # The whole second, whatever its timeout, or a client that asked again at once would be refused as fast as it could ask.
            await asyncio.sleep(max(0.0, PACED - waited))
        self._wait_over(who, r)
        return going

    @staticmethod
    def _wait_over(who: _Who, r: _Request) -> None:
        if r.waits:
            r.waits = False
            who.waits.release()

    async def _paced(self, c: _Conn, who: _Who, line: _Line, r: _Request) -> None:
        """Work on a request once the rate allows it. Not waited for where the connection is read: what waited unread in the socket was
        given up by a client that nobody could tell, and a connection's end was not seen."""
        if await self._pace(c, who, line, r):
            async with c.line:
                await self._turn(c, r)
            await self._work(c, r)
            return
        rid = r.value.get("id") if type(r.value) is dict else None
        self._answered(c, r)
        try:
            async with c.lock:
                more = self._put(c, self.encode({"id": rid if type(rid) is int else None, "error": OverRate.kind,
                                                 "message": f"{who.name} asks more than {line.rate:g} requests a second"}), 0)
                self._count(r, {"error": OverRate.kind})
                await self._written(c, more)
        except OSError:
            pass  # as in _work

    def _answered(self, c: _Conn, r: _Request) -> None:
        """The request is done with, once: its turn is another's, before its answer waits to be read, and its bytes are let go."""
        self._turn_over(c, r)
        r.value = None
        c.asks -= r.size
        self._release(c, r.size)
        r.size = 0
        c.answered.set()

    def _paid(self, c: _Conn, r: _Request) -> None:
        """Its result is sent, or will not be."""
        c.owes -= r.result
        self._release(c, r.result)
        r.result = 0
        c.paid.set()

    async def _answer(self, c: _Conn, r: _Request) -> dict[str, Any]:
        wanted = 0

        def room(n: int) -> None:
            nonlocal wanted
            if n > self.share:
                raise QueryFailed(f"an answer of {n} bytes; this server sends a client {self.share} at most")
            if c.owes + n > self.share:
                wanted = n
                raise Later
            c.owes += n
            r.result = n
            self._hold(c, n)

        name = None if c.who is None else c.who.name
        try:
            return await self.answer(r.value, room, name)
        except Later:
            self._turn_over(c, r)
        # One at a time, or all would be worked out again for each that is sent. A query changes nothing, so it may be.
        async with c.again:
            while True:
                while c.owes + wanted > self.share:
                    c.paid.clear()
                    await c.paid.wait()
                await self._turn(c, r)
                try:
                    return await self.answer(r.value, room, name)
                except Later:
                    self._turn_over(c, r)

    async def _work(self, c: _Conn, r: _Request) -> None:
        try:
            resp = await self._answer(c, r)
            self._answered(c, r)
            async with c.lock:
                box = [resp]  # emptied as it is encoded, so that it is not kept while its bytes wait to be read
                del resp
                await self._written(c, await self._sliced(lambda: self._put_answer(c, r, box.pop())))
        except OSError:
            pass  # the client went away, or was dropped; its request's fate is what it would have been

    def _put_answer(self, c: _Conn, r: _Request, resp: dict[str, Any]) -> int:
        data = self.encode(resp)
        if not r.result and len(data) > self.share:  # a command's
            data = self.encode({"id": resp["id"], "error": "BadResult",
                                "message": f"an answer of {len(data)} bytes; this server sends a client {self.share} at most"})
            resp = {"error": "BadResult"}
        more = self._put(c, data, r.result)
        self._count(r, resp)
        return more

    def _count(self, r: _Request, resp: dict[str, Any]) -> None:
        self.answers[r.op, str(resp.get("error", "ok"))] += 1
        self.answer_seconds[r.op].add(time.monotonic() - r.read)

    async def serve(self, reader: Reader, writer: Writer) -> None:
        """Serve one connection, taken with enter(), until it ends. Runs in the transport's connection
        task, so stop() cancels it."""
        c = self._open[writer]
        if isinstance(writer, Secure) and writer.name is not None and not self._join(c, str(writer.name[1])):
            return
        slots = asyncio.Semaphore(CLIENT_IN_FLIGHT)
        tasks: set[asyncio.Task[None]] = set()

        def finished(t: asyncio.Task[None], r: _Request) -> None:
            # Here, not at the end of _work: a task cancelled before it first ran never gets there.
            self._answered(c, r)
            if r.result:
                self._paid(c, r)
            if c.who is not None:
                self._wait_over(c.who, r)
            tasks.discard(t)
            c.working -= 1
            c.asked = True
            c.last = asyncio.get_running_loop().time()
            slots.release()

        try:
            while True:
                r = await self._read(c, reader)
                if r is None:
                    return
                await slots.acquire()
                if c.who is not None and c.who.rate is not None:
                    await c.who.waits.acquire()
                    r.waits = True
                    t = asyncio.create_task(self._paced(c, c.who, c.who.rate, r))
                else:
                    await self._turn(c, r)
                    t = asyncio.create_task(self._work(c, r))
                tasks.add(t)
                t.add_done_callback(lambda t, r=r: finished(t, r))  # type: ignore[misc]
        except asyncio.CancelledError:
            # Dropped: end as if done. A task that ends cancelled is in a cycle with its exception, whose traceback
            # holds every frame and the requests in them, until Python next collects cycles, which it does by how
            # many objects there are, not how large: 300 connections dropped at a limit of 64 MiB left 120 MiB more.
            if not c.dropped:
                raise
        finally:
            for t in list(tasks):
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
