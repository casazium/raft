"""A small HTTP listener for a server's own numbers: GET /metrics (Prometheus text), /healthz and /readyz (200, or 503 with why not).

It has a port of its own, for the operator's network: no TLS, and whoever reaches it can read all of it, though nothing of any client's or
of the state machine's is there. It only answers these three, from what the program holds, and changes nothing. So that a stranger who does
reach it costs little, there are CONNECTIONS at most at once, each of which has WAIT seconds in all and HEAD_MAX bytes for its request.
Nothing limits how often one may ask, and a page takes the event loop some 0.2 ms.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from typing import Callable, Optional

from .metrics import Health

log = logging.getLogger("raft_kv.status")

CONNECTIONS = 16
WAIT = 5.0
HEAD_MAX = 8192
TEXT = "text/plain; version=0.0.4; charset=utf-8"
_REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed", 500: "Internal Server Error", 503: "Service Unavailable"}


class Status:
    def __init__(self, address: tuple[str, int], metrics: Callable[[], str], health: Callable[[], Health]) -> None:
        self.address = address
        self.metrics = metrics
        self.health = health
        self._server: Optional[asyncio.base_events.Server] = None
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve, *self.address, limit=HEAD_MAX)

    async def stop(self) -> None:
        if self._server is None:
            return
        server, self._server = self._server, None
        server.close()
        for t in list(self._tasks):
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await server.wait_closed()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        if self._server is None or len(self._tasks) >= CONNECTIONS:
            writer.transport.abort()
            return
        self._tasks.add(task)
        try:
            async with asyncio.timeout(WAIT):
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
            pass  # stop()
        finally:
            self._tasks.discard(task)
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
