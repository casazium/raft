"""A Raft server: a RaftNode with a real host, on asyncio.

The host behind the node:
- storage: raft.storage, a log file synced with fsync and checkpoints written by atomic replace;
- transport: raft.transport, TCP between servers, the address of each server given up front;
- timers: the event loop's monotonic clock, which is also what now() reads;
- the state machine: an object with apply(command), snapshot() and restore(data) (StateMachine).

Every input reaches the node through one inbox, drained in order. With RaftConfig.batch on (the
default here), the server ends a batch with node.end_batch() once the inbox is empty, or after
BATCH_MAX inputs so a busy server still sends: the node then syncs the disk once for the whole batch
and releases what it held (dissertation 10.2.2). The sync blocks the event loop, so what arrives
meanwhile waits in the sockets and becomes the next batch. Once INBOX_MAX inputs are waiting, the
connections stop reading until the inbox drains below it, so a server that is behind leaves
messages in the sockets rather than in memory, and its timers are not stuck behind a long queue.

Client calls (propose, read, and the membership calls) are for code in the same process; a client
protocol, sessions that make retried commands exactly-once, and a client that finds the leader are
PYTHON_PORT.md phase 6.

If the node or the storage raises, the server stops itself (fail-stop) and `failure` holds the
error: a node whose state is half-updated must not keep talking.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random as _random
from collections import deque
from typing import Any, Callable, Optional, Protocol, Sequence

from .node import NodeView, RaftConfig, RaftNode
from .storage import Storage
from .transport import Address, Transport
from .types import LogEntry, Message, NodeId, PersistRecord, Snapshot, TimerKind, is_config_command

log = logging.getLogger("raft.server")

#: Batching: the most inputs in one batch, so a server under load still ends batches and sends.
BATCH_MAX = 64
#: Inputs waiting past which the server stops reading from its peers.
INBOX_MAX = 1024


class StateMachine(Protocol):
    """The replicated application. Every server applies the same commands in the same order.

    apply() must be deterministic and must not mutate its argument. If it raises, the exception is
    what the proposer gets back and the server carries on, so it must leave the state as it was.
    snapshot() returns JSON-ready data for everything applied so far; restore() replaces the state
    with such data.
    """

    def apply(self, command: Any) -> Any: ...

    def snapshot(self) -> Any: ...

    def restore(self, data: Any) -> None: ...


class RaftError(Exception):
    """Base of the errors a client call can raise."""


class NotLeader(RaftError):
    """This server cannot take the request. leader_id and leader_address: who can, if known."""

    def __init__(self, leader_id: Optional[NodeId], leader_address: Optional[Address]) -> None:
        super().__init__(f"not the leader; leader is {leader_id}")
        self.leader_id = leader_id
        self.leader_address = leader_address


class ProposalLost(RaftError):
    """An entry of another term committed at the proposal's index, so the command never takes effect."""


class OutcomeUnknown(RaftError):
    """The command may or may not take effect: a timeout, or the index arrived inside a snapshot."""


class ReadAborted(RaftError):
    """The read cannot complete here (leadership or term changed). Retrying it is safe."""


class ServerStopped(RaftError):
    """The server stopped, or had failed, before the call completed."""


class _Proposal:
    def __init__(self, term: int, fut: "asyncio.Future[Any]") -> None:
        self.term = term
        self.fut = fut


class _PendingRead:
    def __init__(self, query: Callable[[Any], Any], fut: "asyncio.Future[Any]", as_leader: bool, term: int) -> None:
        self.query = query
        self.fut = fut
        self.as_leader = as_leader
        self.term = term


class Server:
    """One server of a cluster. `addresses` maps every server id that may ever be in the cluster to
    its (host, port); the initial voters are all of them unless config.initial_voters says otherwise.
    """

    def __init__(
        self,
        id: NodeId,
        addresses: dict[NodeId, Address],
        data_dir: str,
        state_machine: StateMachine,
        config: Optional[RaftConfig] = None,
        *,
        sync_mode: str = "full",
        transport_options: Optional[dict[str, Any]] = None,
    ) -> None:
        self.id = id
        self.addresses = dict(addresses)
        self.state_machine = state_machine
        cfg = config if config is not None else RaftConfig(random=_random.random, batch=True)
        if cfg.planted_bugs:
            raise ValueError("planted bugs are for the simulator's checkers, not a server")
        self.config = cfg
        self.storage = Storage(data_dir, id, sync_mode)
        self.transport = Transport(
            id, self.addresses, self._on_message, on_error=self._transport_error, flow=self._flow, **(transport_options or {})
        )
        self.node: Optional[RaftNode] = None
        self.failure: Optional[BaseException] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._inbox: deque[Callable[[], None]] = deque()
        self._pump_scheduled = False
        self._timers: dict[str, asyncio.TimerHandle] = {}
        self._timer_gen: dict[str, int] = {}
        # Per log index, every proposal placed there still waiting: a leader that lost its entry and
        # later led again can place a second one at the same index, and either may commit.
        self._proposals: dict[int, list[_Proposal]] = {}
        self._reads: dict[int, _PendingRead] = {}
        # Every future a client call is waiting on, so stop() can fail them all.
        self._waiting: set[asyncio.Future[Any]] = set()
        self._next_token = 0
        self._seen = (0, "follower")
        self._running = False
        self._stopped: Optional[asyncio.Future[None]] = None
        self._room: Optional[asyncio.Event] = None
        self.batches = 0

    # --- Life cycle ------------------------------------------------------------

    async def start(self) -> None:
        """Read back storage, listen, dial peers, and start the node."""
        if self._running or self.failure is not None:
            raise RuntimeError("a Server starts once")
        self._loop = asyncio.get_running_loop()
        self._room = asyncio.Event()
        self._room.set()
        persisted = self.storage.open()
        try:
            self.node = RaftNode(self.id, sorted(self.addresses), _Host(self), self.config, persisted)
            await self.transport.start()
        except BaseException:
            self.storage.close()
            raise
        self._running = True
        if self.storage.truncated[0]:
            log.warning("server %s: cut %d bytes off the log's tail (%s)", self.id, *self.storage.truncated)
        self._enqueue(self.node.start)

    async def stop(self) -> None:
        """Stop: no more inputs, sockets and storage closed, pending calls fail with ServerStopped.

        Storage is closed without a final sync, so what the node had not synced is in the OS's hands,
        as after a process crash.
        """
        if self._stopped is not None:
            return await asyncio.shield(self._stopped)
        assert self._loop is not None
        self._stopped = self._loop.create_future()
        self._running = False
        for h in self._timers.values():
            h.cancel()
        self._timers.clear()
        self._inbox.clear()
        try:
            await self.transport.stop()
        finally:
            self.storage.close()
            self._fail_all(ServerStopped(f"server {self.id} stopped"))
            self._stopped.set_result(None)

    @property
    def running(self) -> bool:
        return self._running

    def view(self) -> NodeView:
        assert self.node is not None
        return self.node.view()

    # --- Client calls ------------------------------------------------------------

    async def propose(self, command: Any, timeout: Optional[float] = 5.0) -> Any:
        """Replicate a command; returns what the state machine's apply() returned for it.

        Raises NotLeader, ProposalLost, OutcomeUnknown (including on timeout) or ServerStopped.
        """
        if command is None or is_config_command(command):
            raise ValueError("None and {'config': [...]} commands are reserved for the protocol")
        command = _json_copy(command)  # also refuses what storage or the wire could not carry
        fut = self._future()

        def go() -> None:
            if fut.done():  # the caller gave up before the inbox reached this: propose nothing
                return
            node = self._node()
            placed = node.propose(command)
            if placed is None:
                fut.set_exception(self._not_leader())
                return
            self._track(placed, fut)

        self._enqueue(go)
        return await self._wait(fut, timeout, OutcomeUnknown, lambda: self._drop_proposal(fut))

    async def read(self, query: Callable[[Any], Any], timeout: Optional[float] = 5.0) -> Any:
        """Linearizable read: query(state_machine), run once every write committed before the call is
        applied here. Raises NotLeader, ReadAborted (including on timeout) or ServerStopped.
        """
        fut = self._future()

        def go() -> None:
            if fut.done():
                return
            node = self._node()
            self._next_token += 1
            token = self._next_token
            v = node.view()
            self._reads[token] = _PendingRead(query, fut, v.role == "leader", v.term)
            if not node.read(token):
                del self._reads[token]
                fut.set_exception(self._not_leader())

        self._enqueue(go)
        return await self._wait(fut, timeout, ReadAborted, lambda: self._drop_read(fut))

    async def change_config(self, voters: Sequence[NodeId], timeout: Optional[float] = 5.0) -> None:
        """Make `voters` the voting members (one server added or removed at a time), and wait until the
        change commits. Raises NotLeader if this server cannot start it now.
        """
        unknown = [v for v in voters if v not in self.addresses]
        if unknown:
            raise ValueError(f"no address for {unknown}")
        fut = self._future()

        def go() -> None:
            if fut.done():
                return
            placed = self._node().change_config(list(voters))
            if placed is None:
                fut.set_exception(self._not_leader())
                return
            self._track(placed, fut)

        self._enqueue(go)
        await self._wait(fut, timeout, OutcomeUnknown, lambda: self._drop_proposal(fut))

    async def add_server(self, id: NodeId) -> bool:
        """Start catching a new server up; it is promoted to voter when caught up (node.add_server)."""
        if id not in self.addresses:
            raise ValueError(f"no address for {id}")
        return await self._call(lambda n: n.add_server(id))

    async def transfer_leadership(self, target: NodeId) -> bool:
        return await self._call(lambda n: n.transfer_leadership(target))

    # --- The inbox ---------------------------------------------------------------

    def _enqueue(self, fn: Callable[[], None]) -> None:
        if not self._running:
            return
        self._inbox.append(fn)
        if len(self._inbox) >= INBOX_MAX:
            assert self._room is not None
            self._room.clear()
        if not self._pump_scheduled:
            self._pump_scheduled = True
            assert self._loop is not None
            self._loop.call_soon(self._pump)

    def _pump(self) -> None:
        self._pump_scheduled = False
        if not self._running:
            return
        node = self._node()
        try:
            n = 0
            while self._inbox and n < BATCH_MAX:
                self._inbox.popleft()()
                n += 1
            if self.config.batch and node.batch_pending():
                node.end_batch()
            self.batches += 1
            self._after_batch()
        except Exception as e:
            self._fail(e)
            return
        if len(self._inbox) < INBOX_MAX:
            assert self._room is not None
            self._room.set()
        if self._inbox and not self._pump_scheduled:
            self._pump_scheduled = True
            assert self._loop is not None
            self._loop.call_soon(self._pump)  # after the loop has polled for I/O

    def _after_batch(self) -> None:
        """Reads that can no longer complete here fail now rather than at their timeout."""
        v = self._node().view()
        seen = (v.term, v.role)
        if seen == self._seen:
            return
        self._seen = seen
        for token, r in list(self._reads.items()):
            if r.term != v.term or (r.as_leader and v.role != "leader"):
                del self._reads[token]
                if not r.fut.done():
                    r.fut.set_exception(ReadAborted(f"term or role changed (now term {v.term}, {v.role})"))

    def _track(self, placed: dict[str, int], fut: "asyncio.Future[Any]") -> None:
        # Decided only when the index applies: an entry this server no longer holds may still be
        # on another server that wins an election and commits it.
        self._proposals.setdefault(placed["index"], []).append(_Proposal(placed["term"], fut))

    async def _flow(self) -> None:
        assert self._room is not None
        if not self._room.is_set():
            await self._room.wait()

    def _fail(self, e: BaseException) -> None:
        log.error("server %s failed; stopping", self.id, exc_info=e)
        self.failure = e
        self._running = False
        assert self._loop is not None
        self._loop.create_task(self.stop())

    def _call(self, f: Callable[[RaftNode], bool]) -> "asyncio.Future[bool]":
        fut = self._future()
        self._enqueue(lambda: fut.set_result(f(self._node())) if not fut.done() else None)
        return fut

    # --- What the host does -----------------------------------------------------

    def _on_message(self, frm: NodeId, msg: Message) -> None:
        self._enqueue(lambda: self._node().on_message(frm, msg))

    def _set_timer(self, kind: TimerKind, ms: int) -> None:
        old = self._timers.pop(kind, None)
        if old is not None:
            old.cancel()
        gen = self._timer_gen.get(kind, 0) + 1
        self._timer_gen[kind] = gen
        assert self._loop is not None

        def fire() -> None:
            self._timers.pop(kind, None)
            # A timer re-armed after this fired but before the inbox reached it is stale.
            self._enqueue(lambda: self._node().on_timer(kind) if self._timer_gen.get(kind) == gen else None)

        self._timers[kind] = self._loop.call_later(ms / 1000, fire)

    def _apply(self, index: int, entry: LogEntry) -> None:
        cmd = entry["command"] if entry is not None else None
        result: Any = None
        error: Optional[BaseException] = None
        if cmd is not None and not is_config_command(cmd):
            try:
                result = self.state_machine.apply(_json_copy(cmd))
            except Exception as e:
                error = e
        for p in self._proposals.pop(index, []):
            if p.fut.done():
                continue
            if entry["term"] != p.term:
                p.fut.set_exception(ProposalLost(f"index {index} went to an entry of term {entry['term']}"))
            elif error is not None:
                p.fut.set_exception(error)
            else:
                p.fut.set_result(result)

    def _snapshot(self) -> Any:
        return _json_copy(self.state_machine.snapshot())

    def _restore(self, snap: Snapshot) -> None:
        self.state_machine.restore(_json_copy(snap["data"]))
        for index in [i for i in self._proposals if i <= snap["lastIncludedIndex"]]:
            for p in self._proposals.pop(index):
                if not p.fut.done():
                    p.fut.set_exception(OutcomeUnknown(f"index {index} arrived inside a snapshot"))

    def _read_ready(self, token: int) -> None:
        r = self._reads.pop(token, None)
        if r is None or r.fut.done():
            return
        try:
            r.fut.set_result(r.query(self.state_machine))
        except Exception as e:
            r.fut.set_exception(e)

    def _transport_error(self, what: str) -> None:
        log.debug("server %s: %s", self.id, what)

    # --- Helpers -------------------------------------------------------------------

    def _node(self) -> RaftNode:
        assert self.node is not None
        return self.node

    def _future(self) -> "asyncio.Future[Any]":
        if not self._running:
            raise ServerStopped(f"server {self.id} is not running")
        assert self._loop is not None
        fut = self._loop.create_future()
        self._waiting.add(fut)
        fut.add_done_callback(self._waiting.discard)
        return fut

    def _not_leader(self) -> NotLeader:
        leader = self._node().view().leader_id
        return NotLeader(leader, self.addresses.get(leader) if leader is not None else None)

    async def _wait(self, fut: "asyncio.Future[Any]", timeout: Optional[float], on_timeout: type, drop: Callable[[], None]) -> Any:
        try:
            async with asyncio.timeout(timeout):  # not wait_for, which can drop a cancellation on 3.11
                return await asyncio.shield(fut)
        except asyncio.TimeoutError:
            drop()
            raise on_timeout(f"no answer within {timeout} s") from None
        except asyncio.CancelledError:
            drop()
            raise

    def _drop_proposal(self, fut: "asyncio.Future[Any]") -> None:
        for i, ps in list(self._proposals.items()):
            kept = [p for p in ps if p.fut is not fut]
            if kept:
                self._proposals[i] = kept
            else:
                del self._proposals[i]
        if not fut.done():
            fut.cancel()

    def _drop_read(self, fut: "asyncio.Future[Any]") -> None:
        for t, r in list(self._reads.items()):
            if r.fut is fut:
                del self._reads[t]
        if not fut.done():
            fut.cancel()

    def _fail_all(self, e: RaftError) -> None:
        self._proposals.clear()
        self._reads.clear()
        for fut in list(self._waiting):
            if not fut.done():
                fut.set_exception(e)


class _Host:
    """raft.Host for a Server."""

    def __init__(self, s: Server) -> None:
        self._s = s

    def send(self, to: NodeId, msg: Message) -> None:
        self._s.transport.send(to, msg)

    def now(self) -> float:
        assert self._s._loop is not None
        return self._s._loop.time() * 1000

    def set_timer(self, kind: TimerKind, ms: int) -> None:
        self._s._set_timer(kind, ms)

    def persist(self, record: PersistRecord) -> None:
        self._s.storage.persist(record)

    def sync(self) -> None:
        self._s.storage.sync()

    def apply(self, index: int, entry: LogEntry) -> None:
        self._s._apply(index, entry)

    def snapshot(self) -> Any:
        return self._s._snapshot()

    def restore(self, snapshot: Snapshot) -> None:
        self._s._restore(snapshot)

    def read_ready(self, token: int) -> None:
        self._s._read_ready(token)


def _json_copy(v: Any) -> Any:
    return json.loads(json.dumps(v, allow_nan=False))
