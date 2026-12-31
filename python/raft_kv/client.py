"""A client for a cluster of raft_kv.server.Server: finds the leader, retries, and uses sessions.

    async with Client([("10.0.0.1", 7001), ("10.0.0.2", 7001), ("10.0.0.3", 7001)]) as c:
        await c.call({"add": 2})        # applied once, whatever the retries; returns apply()'s result
        await c.query("n")              # linearizable; answered by the state machine's query()

A command goes out in a session (raft_kv.session): the client registers a session, numbers
its commands, and retries one with the same number, at whichever server it now believes leads,
until some server answers it. Retrying is therefore safe however the earlier attempts went, and
`call` either returns the result, raises the command's own failure (CommandFailed), or raises
OutcomeUnknown when it gives up: when its timeout runs out, when the client is closed meanwhile, or when the session was evicted
(SessionExpired). If the cluster's session table is full of sessions in use, or this client has all it may
(raft_kv.clients.ClientQuota), it raises SessionLimit, and nothing was applied. Each session holds one command at a time, so the client opens up to `sessions`
of them and that many calls can be outstanding at once.

Queries need no session: a read changes nothing, so it is simply retried.

Where to send: the server that last answered, or that a NotLeader answer named; otherwise the next
address in turn, also after a server let an attempt time out (it may be a leader cut off from its
majority, still answering but unable to commit), or had said nothing for that long, while calls with less time gave up, when
the next one began, or all calls that waited to be connected to it gave up. The addresses are where the servers take clients: their
client_addresses if they were given them, otherwise their own, as in Server(addresses=...).
"""

from __future__ import annotations

import asyncio
import math
from collections import deque
from contextlib import asynccontextmanager
from functools import partial
from typing import Any, AsyncIterator, Optional, Sequence

from .errors import (
    BY_KIND, BadRequest, BadResult, CommandFailed, OutcomeUnknown, QueryFailed, RaftError, ReadAborted, SessionExpired,
    Forbidden, SessionLimit,
    StaleCommand, WrongSession,
)
from .tls import TLS, Keys, Reader, Refused, Secure, Writer, shown
from .transport import HELLO_VERSION, MAX_FRAME, TLS_VERSION, encode, read_frame

Address = tuple[str, int]

#: Answers after which the same request is simply sent again (to the leader, if one was named).
_RETRY = {"NotLeader", "ProposalLost", "OutcomeUnknown", "ReadAborted", "ServerStopped", "OverRate"}

#: How long what a server said may wait to be read, in seconds, before the server is taken to be mute: where this process itself was held, its
#: answer is here already.
UNREAD = 0.01


class _Conn:
    """One connection to one server, with requests matched to responses by id."""

    def __init__(self, address: Address, max_frame: int, keys: Optional[Keys] = None, patience: float = math.inf) -> None:
        self.address = address
        #: Once the server has said nothing for this long after it was asked, whether or not the one who asked still waits, the next request is
        #: not sent to it. One that works answers sooner, if only that it could not do what was asked, unless the way to it is slow.
        self.patience = patience
        self.owing: Optional[float] = None  # since when it has said nothing, though asked
        self.said = 0  # how often a frame, or a part of one, has come
        self.keys = keys
        self.max_frame = max_frame
        self.reader: Optional[Reader] = None
        self.writer: Optional[Writer] = None
        self.pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self.sizes: dict[int, int] = {}  # of the pending requests' frames
        self.next_id = 0
        self.task: Optional[asyncio.Task[None]] = None
        self.closed = False

    async def open(self, timeout: float) -> None:
        async with asyncio.timeout(timeout):
            self.reader, self.writer = plain = await asyncio.open_connection(*self.address)
            if self.keys is not None:
                self.reader = self.writer = secure = Secure(*plain, self.keys.dial)
                await secure.handshake()
                why = self.keys.refusal(secure)
                if why is None and (secure.name is None or secure.name[0] != "server"):
                    why = f"it has the certificate of {shown(secure.name)}, which is no server"
                if why is not None:
                    raise Refused(why)
        self.writer.write(encode({"raft": HELLO_VERSION if self.keys is None else TLS_VERSION, "client": True}))
        self.task = asyncio.create_task(self._read())

    async def _read(self) -> None:
        assert self.reader is not None
        err: BaseException = ConnectionError(f"connection to {self.address} closed")
        try:
            while True:
                resp = await read_frame(self.reader, self.max_frame, self._heard)  # with each part, as a large answer may take long
                if resp is None:
                    break
                rid = resp.get("id") if type(resp) is dict else None
                limit = resp.get("limit") if type(resp) is dict and rid is None else None
                if type(limit) is int:  # one was over the server's frame limit, which did not read whose it was
                    for i in [i for i in self.pending if self.sizes[i] > limit]:
                        f = self.pending.pop(i)
                        if not f.done():
                            f.set_result(resp)
                fut = self.pending.pop(rid, None) if type(rid) is int else None
                if fut is not None and not fut.done():
                    fut.set_result(resp)
                self._heard()
        except (OSError, ValueError) as e:
            err = ConnectionError(f"connection to {self.address}: {e}")
        finally:
            self.closed = True
            for fut in self.pending.values():
                if not fut.done():
                    fut.set_exception(err)
            self.pending.clear()

    def _heard(self) -> None:
        self.said += 1
        self.owing = asyncio.get_running_loop().time() if self.pending else None

    async def request(self, req: dict[str, Any], timeout: float) -> dict[str, Any]:
        assert self.writer is not None
        if self.closed:
            raise ConnectionError(f"connection to {self.address} closed")
        loop = asyncio.get_running_loop()
        if self.owing is not None and loop.time() >= self.owing + self.patience:
            said = self.said
            await asyncio.sleep(UNREAD)
            if self.closed:
                raise ConnectionError(f"connection to {self.address} closed")
            if self.said == said:
                self.owing = None  # asked again later, it has as long again
                raise TimeoutError(f"it has said nothing for {self.patience:g} s, though asked")
        self.next_id += 1
        rid = self.next_id
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self.pending[rid] = fut
        try:
            frame = encode({**req, "id": rid})
            self.sizes[rid] = len(frame) - 4  # without its length
            self.writer.write(frame)
            if self.owing is None:
                self.owing = loop.time()
            async with asyncio.timeout(timeout):
                await self.writer.drain()
                return await fut
        except TimeoutError:
            self.owing = None  # its caller goes elsewhere now, and one that comes back later asks it
            raise
        finally:
            if fut.done() and not fut.cancelled():
                fut.exception()  # taken: if the write failed too, the caller hears of that, and asyncio would log this
            self.pending.pop(rid, None)
            self.sizes.pop(rid, None)

    def cut(self) -> None:
        self.closed = True
        if self.writer is not None:
            self.writer.close()
            if self.writer.transport.get_write_buffer_size():
                self.writer.transport.abort()  # else it stays open until the server reads that, or for good

    async def close(self) -> None:
        self.cut()
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)


class _Dial:
    """A dial in progress, and how many calls wait for it."""

    def __init__(self, task: "asyncio.Task[_Conn]") -> None:
        self.task = task
        self.waiting = 0


class _Opening:
    """A session's registration, under way."""

    def __init__(self) -> None:
        self.task: asyncio.Task[Any]
        self.wanted = True  # whether the call that began it still waits. If not, it ends with the attempt it is at, and another call begins anew.
        self.asked = False  # whether a server has been asked, and has not answered


class _Session:
    def __init__(self) -> None:
        self.id: Optional[str] = None  # handed out by the cluster at registration
        self.seq = 0
        self.opening: Optional[_Opening] = None


class Client:
    """Talks to a cluster. Use it from one event loop; close() (or `async with`) when done, which ends the calls under way."""

    def __init__(
        self,
        addresses: Sequence[Address],
        *,
        sessions: int = 16,
        attempt_timeout: float = 2.0,
        connect_timeout: float = 1.0,
        retry_pause: float = 0.05,
        max_frame: int = MAX_FRAME,
        tls: Optional[TLS] = None,
    ) -> None:
        if not addresses:
            raise ValueError("no server addresses")
        self.addresses = [tuple(a) for a in addresses]
        self.attempt_timeout = attempt_timeout
        self.connect_timeout = connect_timeout
        self.retry_pause = retry_pause
        self.max_frame = max_frame
        self._target: Address = self.addresses[0]  # type: ignore[assignment]
        self._turn = 0
        self._conns: dict[Address, _Conn] = {}
        self._dialing: dict[Address, _Dial] = {}
        self._free: deque[_Session] = deque()  # registered, and no call has them
        self._half: deque[_Session] = deque()  # being registered, and no call waits for them
        self._openings: set[asyncio.Task[Any]] = set()
        self._calls: set[asyncio.Timeout] = set()  # those of the calls under way
        self._closed = False
        self._slots = asyncio.Semaphore(sessions)
        self._over = asyncio.Lock()  # held by the one that asks again after OverRate: the rest wait in line behind it
        #: The files of its certificate and its servers' CA (raft_kv.tls), if the servers have TLS.
        self.tls = tls
        self._keys = Keys(tls, None) if tls is not None else None
        #: Why the last attempt that got no answer got none, or that it was over the client's rate; None since one was answered.
        self.last_error: Optional[str] = None
        self.attempts = 0
        self.redirects = 0

    async def __aenter__(self) -> "Client":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """For good. The calls under way end now, as if their time were up: `call` raises OutcomeUnknown and `query` ReadAborted."""
        # All of this before the first wait, as whoever closes it may be cancelled there.
        if not self._closed:  # once: each time puts the end off by a step, and the dials end meanwhile
            for t in self._calls:
                if not t.expired():
                    t.reschedule(0)  # long past
        self._closed = True
        tasks = [d.task for d in self._dialing.values()] + list(self._openings)
        for task in tasks:
            task.cancel()
        conns, self._conns = list(self._conns.values()), {}
        for c in conns:
            c.cut()
        await asyncio.gather(*tasks, *(c.close() for c in conns), return_exceptions=True)

    @asynccontextmanager
    async def _within(self, timeout: float) -> AsyncIterator[None]:
        """The time a call has, which close() ends."""
        async with asyncio.timeout(timeout) as t:
            if self._closed:  # while it waited for its turn
                raise TimeoutError
            self._calls.add(t)
            try:
                yield
            finally:
                self._calls.discard(t)

    def _usable(self) -> None:
        if self._closed:
            raise RuntimeError("the client is closed")

    def reload_tls(self, tls: Optional[TLS] = None) -> None:
        """Read the certificate files again, or those of `tls` from now on. Connections already open go on, but for those to servers
        the new files refuse. The servers may warn of the old one for a day after its last use, unless it is revoked."""
        if self.tls is None:
            raise ValueError("this client was not given tls")
        new = tls if tls is not None else self.tls
        self._keys = keys = Keys(new, None)
        self.tls = new
        for c in self._conns.values():
            c.keys = keys  # one being dialed is judged by these when its handshake is done
            if isinstance(c.reader, Secure) and c.reader.name is not None and keys.refusal(c.reader) is not None:
                c.reader.transport.abort()

    def _gave_up(self, timeout: float) -> str:
        if self._closed:
            return "the client was closed"
        return f"no answer within {timeout} s" + (f" (last: {self.last_error})" if self.last_error is not None else "")

    # --- Calls -------------------------------------------------------------------

    async def call(self, command: Any, timeout: float = 10.0) -> Any:
        """Apply a command once; return the state machine's result.

        Raises CommandFailed (the state machine raised), BadResult (applied, but the result was
        not JSON, held a lone surrogate or nested deeper than 505 levels), OutcomeUnknown (gave up, or SessionExpired), SessionLimit (no session could be
        opened; nothing applied), Forbidden (the servers do not let this client; nothing applied), StaleCommand or BadRequest (a client or server bug),
        and RuntimeError if the client is closed already (nothing applied).
        """
        self._usable()
        async with self._slots:
            s = self._free.popleft() if self._free else self._half.popleft() if self._half else _Session()
            try:
                async with self._within(timeout):
                    await self._open(s)
                    s.seq += 1
                    return await self._send({"op": "command", "client": s.id, "seq": s.seq, "command": command})
            except TimeoutError:
                raise OutcomeUnknown(self._gave_up(timeout)) from None
            except (SessionExpired, WrongSession, StaleCommand):
                s.id = None
                raise
            except OutcomeUnknown as e:
                if isinstance(e.__cause__, WrongSession):
                    s.id = None
                raise
            finally:
                # The session goes on to the next call, also when this one gave up: its command, if it still comes, is applied before the
                # next one, or is refused as older, never after it. A new session for each call that gives up would fill the
                # servers' table as fast as calls can give up, and then nobody can open one
                # (DECISIONS.md, "A call that gives up keeps its session"). One that is not registered yet is for calls that find no other.
                if s.id is not None:
                    self._free.append(s)
                elif s.opening is not None:
                    self._half.append(s)

    async def _open(self, s: _Session) -> None:
        """Have the session registered. If the call gives up while a server is asked, its answer is still taken, for the next call that needs a
        session: with timeouts shorter than a registration takes, none would ever have one, and each would leave another in the servers' table.
        But nothing is tried for a call that is gone: that would hold up the others, at a dial or in line for the client's rate."""
        while s.id is None:
            o = s.opening
            if o is None:
                o = s.opening = _Opening()
                o.task = asyncio.create_task(self._send({"op": "register"}, o))
                self._openings.add(o.task)
                o.task.add_done_callback(partial(self._opened, s, o))
            try:
                await asyncio.wait([o.task])
            finally:
                o.wanted = False
                if not o.task.done() and not o.asked:
                    s.opening = None
                    o.task.cancel()
            if not o.task.cancelled():  # else it ended as this call came, with none to wait for it
                o.task.result()  # raises, if it was refused

    def _opened(self, s: _Session, o: _Opening, t: "asyncio.Task[Any]") -> None:
        self._openings.discard(t)
        if not t.cancelled() and t.exception() is None:
            s.id, s.seq = t.result(), 0
        if s.opening is o:
            s.opening = None
        if s in self._half:
            self._half.remove(s)
            if s.id is not None:
                self._free.append(s)

    async def query(self, query: Any, timeout: float = 10.0) -> Any:
        """A linearizable read, answered by the state machine's query(query). Raises QueryFailed, Forbidden or
        ReadAborted (gave up), and RuntimeError if the client is closed already."""
        self._usable()
        try:
            async with self._within(timeout):
                return await self._send({"op": "query", "query": query})
        except TimeoutError:
            raise ReadAborted(self._gave_up(timeout)) from None

    # --- Sending, with retries ----------------------------------------------------

    async def _send(self, req: dict[str, Any], opening: Optional[_Opening] = None) -> Any:
        """Send until a final answer; the caller's timeout bounds it. Over this client's rate, one at a time and in order, or those
        who were just answered would ask again before those who were refused, who might never be."""
        mine = [False]  # whether this one holds _over
        try:
            return await self._sending(req, mine, opening)
        finally:
            if mine[0]:
                self._over.release()

    async def _in_line(self, mine: list[bool]) -> None:
        if not mine[0]:
            await self._over.acquire()
            mine[0] = True

    async def _sending(self, req: dict[str, Any], mine: list[bool], opening: Optional[_Opening]) -> Any:
        if self._over.locked():
            await self._in_line(mine)
        redirects = 0
        unsure = False  # whether an earlier attempt may have been taken, or still be
        while True:
            if opening is not None and not opening.wanted:
                raise asyncio.CancelledError  # no call waits for it any more
            target = self._target
            self.attempts += 1
            try:
                conn = await self._conn(target)
                if opening is not None:
                    opening.asked = True
                try:
                    resp = await conn.request({**req, "timeout": self.attempt_timeout}, self.attempt_timeout + 0.5)
                finally:
                    if opening is not None:
                        opening.asked = False
            except (OSError, ConnectionError, TimeoutError) as e:
                self.last_error = f"{target[0]}:{target[1]}: {e or type(e).__name__}"
                unsure = True
                self._next_target(target)
                await asyncio.sleep(self.retry_pause)
                continue
            self.last_error = None
            if "error" not in resp:
                return resp.get("ok")
            kind = resp["error"]
            if kind == "SessionExpired":
                raise SessionExpired(resp.get("message", ""))
            if kind in ("Forbidden", "WrongSession") and unsure and req["op"] == "command":
                # Of this attempt only: the rules may have changed since the one before, whose answer never came.
                raise OutcomeUnknown(f"refused, but an earlier attempt may have been applied: {resp.get('message', '')}") from BY_KIND[kind]()
            if kind not in _RETRY:
                raise BY_KIND.get(kind, RaftError)(resp.get("message", ""))
            unsure = unsure or kind not in ("NotLeader", "ProposalLost", "OverRate")
            if kind == "OverRate":
                self.last_error = resp.get("message")
                if opening is None or opening.wanted:
                    await self._in_line(mine)
            addr = resp.get("address")
            if kind == "NotLeader" and isinstance(addr, list) and len(addr) == 2 and tuple(addr) != target:
                self._target = (str(addr[0]), int(addr[1]))
                self.redirects += 1
                redirects += 1
                if redirects > 1:  # servers naming each other: their views are stale, so wait a little
                    await asyncio.sleep(self.retry_pause)
                continue
            if kind in ("NotLeader", "ServerStopped", "OutcomeUnknown"):
                # OutcomeUnknown: this server could not commit within the attempt, so it may be a
                # leader cut off from its majority; the session makes trying elsewhere safe.
                self._next_target(target)
            await asyncio.sleep(self.retry_pause)

    def _next_target(self, failed: Address) -> None:
        if self._target != failed:
            return  # someone already moved on
        self._turn = (self._turn + 1) % len(self.addresses)
        nxt = self.addresses[self._turn]
        if nxt == failed:
            self._turn = (self._turn + 1) % len(self.addresses)
            nxt = self.addresses[self._turn]
        self._target = nxt  # type: ignore[assignment]

    async def _conn(self, address: Address) -> _Conn:
        if self._closed:  # a call may take a step more before it ends
            raise ConnectionError("the client was closed")
        # One dial at a time per address, whose end is that of all the calls that wait for it. If each dialed for itself after one that
        # failed, those to a machine that is gone would wait in line, connect_timeout each, past the timeouts of their callers
        # (DECISIONS.md, "Calls that wait for one dial"). It is a task of its own: the call that began it may give up before the others.
        d = self._dialing.get(address)
        if d is None:
            c = self._conns.get(address)
            if c is not None and not c.closed:
                return c
            d = self._dialing[address] = _Dial(asyncio.create_task(self._dial(address)))
            d.task.add_done_callback(lambda t: self._dialed(address, t))
        d.waiting += 1
        try:
            await asyncio.wait([d.task])
        finally:
            d.waiting -= 1
            if d.waiting == 0 and not d.task.done():
                # The last one gave up. The next call dials anew, and elsewhere first: with timeouts shorter than a dial takes
                # to fail, all would end here.
                self._forget(address, d.task)
                self._conns.pop(address, None)  # half open: the task ends a step from now, and a call may come before
                d.task.cancel()
                self._next_target(address)
        return d.task.result()  # not cancelled, as close() ends the call first

    def _forget(self, address: Address, t: "asyncio.Task[_Conn]") -> None:
        d = self._dialing.get(address)
        if d is not None and d.task is t:  # not one begun since
            del self._dialing[address]

    def _dialed(self, address: Address, t: "asyncio.Task[_Conn]") -> None:
        self._forget(address, t)
        if not t.cancelled():
            t.exception()  # taken: if the last call gives up just as it fails, asyncio would log it

    async def _dial(self, address: Address) -> _Conn:
        c = self._conns.get(address)
        if c is not None:
            await c.close()
        c = _Conn(address, self.max_frame, self._keys, self.attempt_timeout + 0.5)
        self._conns[address] = c
        try:
            await c.open(self.connect_timeout)
        except BaseException:
            if self._conns.get(address) is c:  # not that of a dial begun since this one was given up
                del self._conns[address]
            await c.close()
            raise
        return c


__all__ = [
    "Client", "BadResult", "CommandFailed", "OutcomeUnknown", "SessionExpired", "SessionLimit", "StaleCommand", "ReadAborted", "QueryFailed",
    "BadRequest", "Forbidden", "WrongSession",
]
