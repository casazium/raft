"""A small HTTP listener for a server's own numbers: GET /metrics (Prometheus text), /healthz and /readyz (200, or 503 with why not).

It has a port of its own, for the operator's network: no TLS, and whoever reaches it can read all of it, though nothing of any client's or
of the state machine's is there. It only answers these three, from what the program holds, and changes nothing. So that a stranger who does
reach it costs little, there are CONNECTIONS at most at once, each of which has WAIT seconds in all and HEAD_MAX bytes for its request, and the
oldest makes room for a new one; and EACH_SECOND are taken in a second, after BURST at once. The next BACKLOG wait their turn in the system's queue,
where they cost this process nothing, and the system turns away what is over that. To take a connection and refuse it costs the event loop
nearly as much as an answer.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import logging
import socket
from typing import Callable, Optional

from .metrics import Health

log = logging.getLogger("raft_kv.status")

CONNECTIONS = 16
EACH_SECOND = 100.0  # so that one that finds the queue full waits a second, which is what an orchestrator's probe has
BURST = 16
BACKLOG = 100
WAIT = 5.0
HEAD_MAX = 8192
TELL_EVERY = 60.0
_SHORT = (errno.EMFILE, errno.ENFILE, errno.ENOBUFS, errno.ENOMEM)
TEXT = "text/plain; version=0.0.4; charset=utf-8"
_REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed", 500: "Internal Server Error", 503: "Service Unavailable"}


class Status:
    def __init__(self, address: tuple[str, int], metrics: Callable[[], str], health: Callable[[], Health]) -> None:
        self.address = address
        self.metrics = metrics
        self.health = health
        self._sockets: list[socket.socket] = []
        self._again: Optional[asyncio.TimerHandle] = None  # while none are taken: when they are next
        self._free = float("-inf")  # up to when the connections taken so far use up EACH_SECOND
        self._told = float("-inf")
        self._tasks: dict[asyncio.Task[None], None] = {}  # the oldest first

    async def start(self) -> None:
        # asyncio finds the addresses and binds them. It is not to accept, as it cannot be told to wait.
        server = await asyncio.start_server(lambda r, w: None, *self.address, start_serving=False)
        try:
            for s in server.sockets:
                self._sockets.append(s.dup())
                self._sockets[-1].setblocking(False)
                self._sockets[-1].listen(BACKLOG)
        except BaseException:
            self._close()
            raise
        finally:
            server.close()
        self._listen()

    async def stop(self) -> None:
        self._close()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _close(self) -> None:
        self._pause()
        if self._again is not None:
            self._again.cancel()
            self._again = None
        for s in self._sockets:
            s.close()
        self._sockets = []

    def _listen(self) -> None:
        self._again = None
        for s in self._sockets:
            asyncio.get_running_loop().add_reader(s, self._take)

    def _pause(self) -> None:
        for s in self._sockets:
            asyncio.get_running_loop().remove_reader(s)

    def _take(self) -> None:
        """One connection of those that wait, and no more until the next is due."""
        if self._again is not None:
            return  # one of another address came first in this turn of the loop
        loop = asyncio.get_running_loop()
        now = loop.time()
        for s in list(self._sockets):
            try:
                sock, _ = s.accept()
            except BlockingIOError:
                continue  # none waits here, or it went away
            except OSError as e:  # the process has no more files, say: that counts too, or it would be tried without a pause
                if e.errno in _SHORT and now - self._told >= TELL_EVERY:
                    self._told = now
                    log.warning("could not take a connection for the metrics or the health: %s", e)
                else:
                    log.debug("could not take a connection: %s", e)
            else:
                self._begin(sock)
            self._sockets.remove(s)  # the other addresses are first the next time, or one that is asked without pause would shut them out
            self._sockets.append(s)
            break
        else:
            return
        self._free = max(self._free, now - (BURST - 1) / EACH_SECOND) + 1 / EACH_SECOND
        if self._free > now:
            self._pause()
            self._again = loop.call_at(self._free, self._listen)

    def _begin(self, sock: socket.socket) -> None:
        if len(self._tasks) >= CONNECTIONS:
            for t in self._tasks:
                if not t.cancelling():
                    t.cancel()
                    break

        def done(t: asyncio.Task[None]) -> None:
            del self._tasks[t]
            sock.close()  # here, as one that is cancelled before its first step runs none of its own code

        task = asyncio.get_running_loop().create_task(self._serve(sock))
        self._tasks[task] = None
        task.add_done_callback(done)

    async def _serve(self, sock: socket.socket) -> None:
        writer: Optional[asyncio.StreamWriter] = None
        try:
            async with asyncio.timeout(WAIT):
                reader, writer = await asyncio.open_connection(sock=sock, limit=HEAD_MAX)
                try:
                    head = await reader.readuntil(b"\r\n\r\n")
                except asyncio.LimitOverrunError:
                    head = b""
                writer.write(self._answer(head))
                await writer.drain()
                writer.close()
                await writer.wait_closed()
        except (OSError, TimeoutError, asyncio.IncompleteReadError):
            pass  # it went away, or was too slow
        except asyncio.CancelledError:
            pass  # stop(), or a newer one
        finally:
            if writer is not None:
                with contextlib.suppress(AttributeError):  # Python 3.11's, of a connection that is gone already
                    writer.transport.abort()

    def _answer(self, head: bytes) -> bytes:
        parts = head.split(b"\r\n", 1)[0].split(b" ")
        if len(parts) != 3 or not parts[2].startswith(b"HTTP/1."):
            return self._response(400, "not an HTTP/1 request\n")
        method, path = parts[0], parts[1].split(b"?", 1)[0]
        try:
            code, body, kind = self._page(path)
        except Exception:
            log.exception("could not answer %r", path[:100])
            code, body, kind = 500, "failed; see the log\n", "text/plain; charset=utf-8"
        if code != 404 and method not in (b"GET", b"HEAD"):
            return self._response(405, "GET only\n", more="Allow: GET, HEAD\r\n")
        return self._response(code, body, kind, bare=method == b"HEAD")

    def _page(self, path: bytes) -> tuple[int, str, str]:
        if path == b"/metrics":
            return 200, self.metrics(), TEXT
        if path in (b"/healthz", b"/readyz"):
            h = self.health()
            body = json.dumps({"live": h.live, "ready": h.ready, "why": list(h.why)}) + "\n"
            return 200 if (h.live if path == b"/healthz" else h.ready) else 503, body, "application/json"
        return 404, "/metrics, /healthz or /readyz\n", "text/plain; charset=utf-8"

    @staticmethod
    def _response(code: int, body: str, kind: str = "text/plain; charset=utf-8", *, bare: bool = False, more: str = "") -> bytes:
        data = body.encode()
        head = (f"HTTP/1.1 {code} {_REASONS[code]}\r\nContent-Type: {kind}\r\nContent-Length: {len(data)}\r\n"
                f"Cache-Control: no-store\r\n{more}Connection: close\r\n\r\n").encode()
        return head if bare else head + data
