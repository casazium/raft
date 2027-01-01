"""A Raft server: a RaftNode with a real host, on asyncio.

The host behind the node:
- storage: raft_kv.storage, a log file synced with fsync and checkpoints written by atomic replace;
- transport: raft_kv.transport, TCP between servers, the address of each server given up front;
- timers: the event loop's monotonic clock, which is also what now() reads;
- the state machine: an object with apply(command), snapshot() and restore(data) (StateMachine),
  behind a replicated table of client sessions (raft_kv.session), so a retried command applies once.

Every input reaches the node through one inbox, drained in order. With RaftConfig.batch on (the
default here), the server ends a batch with node.end_batch() once the inbox is empty, or after
BATCH_MAX inputs so a busy server still sends: the node then syncs the disk once for the whole batch
and releases what it held (dissertation 10.2.2). The disk's writes and syncs run in order on a
thread of their own, and what the node did after asking for a sync that others could see (messages,
answers) is held until the sync is done, but for a leader's messages that need not wait ("Syncs off
the event loop" below); the event loop goes on
meanwhile, and what arrives becomes the next batch. Once INBOX_MAX inputs are waiting, the
connections stop reading until the inbox drains below it, so a server that is behind leaves
messages in the sockets rather than in memory, and its timers are not stuck behind a long queue.
Committed entries are applied for APPLY_SLICE in a turn of the loop, and the rest in the next ones,
so that commands slow to apply, or with large results, do not keep it from its heartbeats.

Client calls: propose, read and the membership calls, for code in the same process; and remote
clients (raft_kv.client), on the servers' own port or on their client_addresses, which say so in their hello and then send
requests with ids and get one response each, in any order:

    {"id": n, "op": "register"}                            -> ok: the new session's id, handed out by the log,
                                                              or SessionLimit if the table is full of sessions in use
    {"id": n, "op": "command", "client": c, "seq": s, "command": ...}
    {"id": n, "op": "query", "query": ...}                 answered by state_machine.query(q)
    {"id": n, "op": "admin", "do": "status"}               this server's own status(), from any of them; only for `admins`,
    {"id": n, "op": "admin", "do": "add" | "remove" | "transfer", "server": i}    as are these, of the leader (raft_kv.admin)
    -> {"id": n, "ok": result}  or  {"id": n, "error": kind, "message": ...}, NotLeader adding "leader" and "address"

A request may carry "timeout" in seconds (at most MAX_REQUEST_TIMEOUT). At most CLIENT_IN_FLIGHT
requests per connection are worked on at once; past that the server stops reading from it. What clients may take of the
server is limited (raft_kv.clients, ClientLimits). A request over the frame limit gets an error with "id": null and "limit".

What it does shows in metrics() and health() (raft_kv.metrics), and over HTTP with metrics_address (raft_kv.status).

If the node or the storage raises, the server stops itself (fail-stop) and `failure` holds the
error: a node whose state is half-updated must not keep talking.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import functools
import json
import logging
import contextlib
import math
import random as _random
import sys
import struct
import time
from collections import deque
from typing import Any, Callable, Collection, Iterator, Optional, Protocol, Sequence, Union, cast

from .clients import ClientLimits, ClientQuota, Clients
from .errors import (
    BY_KIND, BadRequest, BadResult, ChangeRefused, CommandFailed, SnapshotFailed, Forbidden, NotLeader, OutcomeUnknown, ProposalLost, QueryFailed, RaftError,
    ReadAborted, ServerStopped, SessionExpired, SessionLimit, StaleCommand, WrongSession,
)
from .events import HUNG, TICK, Events, _plain, fields
from .heard import Heard, heard_in, lost, most
from .metrics import Health, Histogram, Metric, collect, health, render
from .node import NodeView, RaftConfig, RaftNode, check_config
from .session import ENDS_PROGRAM, MAX_MS, Outcome, Sessions, StateMachine, error_text, message, valid_client_id
from .wire import MAX_DEPTH, within_depth
from .status import Status
from .storage import OLD_REMEDY, DiskFull, Storage, StorageError, encode_snapshot, received_snapshot
from .tls import TLS, Keys, name_of
from .transport import MAX_FRAME, REASON, TLS_VERSION, Address, Refusal, Transport, encode
from .types import NO_SNAPSHOT, Encoded, LogEntry, Message, NodeId, PersistRecord, Snapshot, TimerKind, _short, is_address_entry, is_config_command
from .version import __version__

#: Room for an InstallSnapshot's fields besides its piece of text (term, indices, the configuration).
SNAPSHOT_PIECE_SLACK = 64 << 10

__all__ = [
    "ClientLimits", "ClientQuota", "Health", "Metric", "TLS", "ChangeRefused", "SnapshotFailed", "Forbidden", "WrongSession", "Server", "StateMachine", "RaftError", "NotLeader", "ProposalLost", "OutcomeUnknown", "SessionExpired",
    "SessionLimit", "StaleCommand", "CommandFailed", "BadResult", "ReadAborted", "ServerStopped", "BadRequest", "QueryFailed",
]

log = logging.getLogger("raft_kv.server")

#: Batching: the most inputs in one batch, so a server under load still ends batches and sends.
BATCH_MAX = 64
#: Inputs waiting past which the server stops reading from its peers.
INBOX_MAX = 1024
#: Seconds of queries worked out in one go, before everything else has a turn of the event loop.
READ_SLICE = 0.005
#: Seconds of committed entries applied in one go, before everything else has a turn.
APPLY_SLICE = 0.005
#: Of so many clients whose certificates are to be renewed status() tells, the first to end.
STATUS_CLIENTS = 20
#: Seconds until a snapshot that could not be taken is tried again.
SNAPSHOT_AGAIN = 60.0
#: Bytes a second at which a server that has taken no snapshot since it started expects to take one.
SNAPSHOT_RATE = 100e6
#: Syncs of the log that a change of leader takes about as long as: no leader hands over for a checkpoint that its disk writes in less.
HAND_OVER_SYNCS = 4
#: Where snapshots are slow each server takes its next one after this much to all of the log that snapshot_expansion allows: from there on
#: when the leader gives it a turn, or if that is of an older version, at random.
SNAPSHOT_SPREAD = 0.75
#: Heartbeats for which a server that was given a turn counts as at its snapshot at least, and seconds for which it does at most, if it has
#: acknowledged nothing newer: from then on it can be seen to lag, or nothing is written that would wait.
TURN_HEARTBEATS = 4
TURN_MOST = 5.0
#: With more than this many committed entries still to apply, a leader places no more commands, and
#: APPLY_LONG is the slice: well under an election timeout, as the loop is held for all of it.
APPLY_BEHIND = 64
APPLY_LONG = 0.02
#: And with more than this many entries, committed or not, that it has not applied. Twice the requests worked on at once by default.
PLACED_MAX = 1024
#: What an entry takes to apply is reckoned from about so many of the last.
APPLY_COSTS = 32
#: Seconds more than another has to apply, from which a server is too far behind it to lead; or two elections, if that is longer. Servers
#: that are alike differ by up to half a second under a load of slow commands, and have over one to apply.
FAR_BEHIND = 3.0
#: Seconds that a server has to apply, from which it takes the leader's snapshot instead, if that covers at least half of it (_offer_snapshots).
SKIP_FROM = 10.0
#: And so many times what its last restore took, as it does nothing else meanwhile.
SKIP_RESTORES = 4
#: Seconds until a snapshot is offered to the same server again: a piece may be lost with a connection.
OFFER_EVERY = 10.0
#: Remote clients: the longest timeout a request may ask for.
MAX_REQUEST_TIMEOUT = 60.0
#: Seconds between two log lines about one peer's cluster name, or its protocol version, however
#: often it changes; and between two about clients of another version.
PEER_LOG_EVERY = 60.0
#: Seconds between writes of what the peers have said they hold (HEARD), when it has changed.
HEARD_EVERY = 60.0
#: The longest stop() waits for the last of those writes: a hung disk must not hold it up for them.
HEARD_WAIT = 2.0
#: Seconds between looks at how late the event loop runs a timer.
LATE_EVERY = TICK
#: How often, in seconds, it asks how much room its disk has.
ROOM_EVERY = 1.0
#: In how many terms what each peer was told is remembered.
TOLD_TERMS = 1000


def disjoint_majorities(a: Sequence[NodeId], b: Sequence[NodeId]) -> bool:
    """Whether a majority of voters `a` and a majority of voters `b` can be found with no server in
    common: then each can elect a leader in the same term. Take the smallest majorities, each
    from its own list's servers that the other lacks first; they are disjoint when what is left
    for them to take from the servers both have fits. An empty list has no majority: true."""
    sa, sb = set(a), set(b)
    if not sa or not sb:
        return True
    both = sa & sb
    need_a = max(0, len(sa) // 2 + 1 - len(sa - sb))
    need_b = max(0, len(sb) // 2 + 1 - len(sb - sa))
    return need_a + need_b <= len(both)


class VotersMismatch(Exception):
    """A peer's initial voters differ from this server's while it is still using them: it stops
    (Server.failure), since one of the two is misconfigured and both could lead."""

class OldDirectory(Exception):
    """This server's data directory is an older copy of itself, a restored backup say: a peer has heard
    it hold more. It has forgotten votes or entries it gave its word for, and stops
    (Server.failure); the directory does not open again."""


class _Proposal:
    def __init__(self, term: int, fut: "asyncio.Future[Any]", local: bool, copy: bool = True) -> None:
        self.term = term
        self.fut = fut
        self.local = local  # an in-process propose(): gets the application's own exception
        # Its caller gets a copy of the result, not the object the session table keeps. A remote
        # client's request (_client_request) only encodes it into the response, so needs none.
        self.copy = copy


class _PendingRead:
    def __init__(self, query: Callable[[Any], Any], fut: "asyncio.Future[Any]", as_leader: bool, term: int) -> None:
        self.query = query
        self.fut = fut
        self.as_leader = as_leader
        self.term = term


def _valid_idle(v: Any) -> bool:
    """0 (protection off), or a whole number of ms from 1 to MAX_MS once rounded."""
    if type(v) not in (int, float):
        return False
    try:
        if not math.isfinite(v):
            return False
    except OverflowError:  # an int too large for a float
        return False
    return bool(v == 0 or 0.001 <= v <= MAX_MS // 1000)


def _takes_addresses(hello: dict[str, Any]) -> bool:
    """Whether a peer's hello says that it takes addresses in the log."""
    return _takes(hello, "addresses")


def _takes(hello: dict[str, Any], what: str) -> bool:
    takes = hello.get("takes")
    return type(takes) is list and what in takes


class Server:
    """One server of a cluster. `addresses` maps the id of every server now in the cluster, this one too, to
    its (host, port), and of any that may be added without an address (add_server); the initial voters are all of them unless config.initial_voters says otherwise.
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
        max_sessions: int = 10_000,
        session_idle: float = 60.0,
        transport_options: Optional[dict[str, Any]] = None,
        snapshot_expansion: Optional[float] = 4.0,
        disk_thread: bool = True,
        copy_limit: Optional[float] = 5.0,
        cluster: Optional[str] = None,
        client_addresses: Optional[dict[NodeId, Address]] = None,
        prefer_given_addresses: bool = False,
        client_limits: Optional[ClientLimits] = None,
        tls: Optional[TLS] = None,
        client_quota: Optional[ClientQuota] = None,
        authorize: Optional[Callable[[Optional[str], str, Any], bool]] = None,
        metrics_address: Optional[Address] = None,
        ready_lag: int = 1000,
        admins: Union[Collection[str], str] = (),
    ) -> None:
        self.id = id
        #: Where each server is: as given, and for those whose address is in the log, as it says there (learn_addresses).
        self.addresses = {i: (a[0], a[1]) for i, a in addresses.items()}
        if client_addresses is not None:
            if id not in client_addresses:
                raise ValueError(f"client_addresses has no address for this server, {id}")
            if set(client_addresses) != set(self.addresses):
                raise ValueError(f"client_addresses must name the same servers as addresses, {sorted(self.addresses)}")
            for i, a in client_addresses.items():
                # Named to clients by a server that does not lead: a wildcard or a port the system picks is no address.
                if not (type(a[1]) is int and 0 < a[1] < 65536) or str(a[0]) in ("", "0.0.0.0", "::"):
                    raise ValueError(f"client address of {i}, {tuple(a)}, is not one a client can be sent to")
            if len({tuple(a) for a in client_addresses.values()}) < len(client_addresses):
                raise ValueError("two servers given one client address")
            shared = {i for i, a in client_addresses.items() if tuple(a) in {tuple(x) for x in self.addresses.values()}}
            if shared:
                raise ValueError(f"client_addresses of {sorted(shared)} are peer addresses: a client port is a port of its own")
        #: Where each server takes clients, apart from its peers (DECISIONS.md, "A port for clients"); a
        #: NotLeader names the leader's. None: clients use the peer addresses.
        self.client_addresses = None if client_addresses is None else {i: (str(a[0]), int(a[1])) for i, a in client_addresses.items()}
        self.state_machine = state_machine
        self.sessions = Sessions(state_machine)
        if max_sessions < 1:
            raise ValueError("max_sessions must be at least 1")
        self.max_sessions = max_sessions
        if not _valid_idle(session_idle):
            raise ValueError(f"session_idle must be 0, or from 0.001 to {MAX_MS // 1000} seconds")
        #: A session used within this many seconds is never evicted (raft_kv.session).
        self.session_idle = session_idle
        #: The wall clock stamped into register and session entries, in seconds (tests replace it).
        self.wall_clock: Callable[[], float] = time.time
        # A copy: with snapshot_expansion the server changes its snapshot_threshold as it runs.
        cfg = dataclasses.replace(config) if config is not None else RaftConfig(random=_random.random, batch=True)
        if cfg.planted_bugs:
            raise ValueError("planted bugs are for the simulator's checkers, not a server")
        check_config(cfg, list(self.addresses))  # before anything is read from the disk or sized by it
        cfg.apply_pauses = True  # _pump goes on with it
        self.config = cfg
        if snapshot_expansion is not None and not (type(snapshot_expansion) in (int, float)
                                                   and math.isfinite(snapshot_expansion) and snapshot_expansion > 0):
            raise ValueError("snapshot_expansion must be a positive number, or None")
        #: When to snapshot (dissertation section 5.1.2): once the log since the last snapshot is
        #: this many times the size of that snapshot, both in bytes on disk (Storage.log_bytes and
        #: checkpoint_bytes). The node counts entries, not bytes, so the server sets
        #: config.snapshot_threshold after every entry applied: past the bytes, to the entries
        #: applied since the snapshot, so the node takes one now, but never below the
        #: snapshot_threshold it started with; short of them, to no limit. None keeps that fixed
        #: threshold, and so does a threshold of 0 or less (no snapshots).
        self.snapshot_expansion = snapshot_expansion
        if copy_limit is not None and not (type(copy_limit) in (int, float)
                                           and math.isfinite(copy_limit) and copy_limit > 0):
            raise ValueError("copy_limit must be a positive number of seconds, or None")
        #: A held answer sends a copy (_Host._send_reply) only while the sync now running (with
        #: whatever was queued ahead of it on the disk thread) has run less than this many
        #: seconds; past it the disk may have hung. Otherwise a
        #: follower whose disk hung kept its leader in office for as long as it hung, even when a
        #: majority without that leader could elect another (DECISIONS.md, "A follower whose disk
        #: hung"). A leader sends nothing at once (_Host.send) past it either: its heartbeats kept
        #: its followers for as long as its own disk hung, while nothing it waited on was answered
        #: (DECISIONS.md, "A leader whose disk hung"). None: no limit.
        self.copy_limit = copy_limit
        #: Copies not sent because the sync had run past copy_limit.
        self.copies_withheld = 0
        #: A leader's messages not sent at once because its own sync had run past copy_limit.
        self.sends_withheld = 0
        self.min_snapshot_threshold = cfg.snapshot_threshold
        self._applied_term = 0  # of the last entry applied
        self._since_snapshot = 0  # entries applied since the last snapshot taken or restored
        #: Why the last snapshot tried could not be taken; None if it could. The log then grows until one can.
        self.snapshot_failure: Optional[str] = None
        self._snapshot_again = 0.0  # after a failure, not tried before then unless asked for
        self._snapshot_asked = False
        self._snapshot_took: Optional[float] = None  # seconds for which the last one held the event loop
        self._snapshot_share = 1.0  # of snapshot_expansion, at which the next one is due (SNAPSHOT_SPREAD)
        self._started_with: Any = None  # what the stored snapshot says, for the state machine to have
        self._handing_over: Optional[float] = None  # a leader whose snapshot is due has asked another to lead, and waits until then
        self._asked_to_lead = False  # whether it has asked: not while a transfer that someone else began is under way
        self._leads_since: Optional[float] = None
        self._apply_cost: Optional[float] = None  # seconds that an entry takes to apply, of late
        self._peers_behind: dict[NodeId, float] = {}  # what each last said of its behind_seconds(), of those that say it
        self._elected_at: Optional[tuple[int, float]] = None  # a leader: where its log ended as it was elected, and when
        self._asks_again = 0.0  # when it may ask another to lead once more, as it still has too much to apply,
        self._asks_after = 0.0  # and how long that was after it asked last: twice as long each time
        max_frame = (transport_options or {}).get("max_frame", MAX_FRAME)
        # A snapshot piece is ASCII JSON text, which JSON-encodes to at most 2 bytes a character
        # (a quote or backslash gains a backslash), plus the message's other fields.
        if 2 * cfg.snapshot_chunk_size + SNAPSHOT_PIECE_SLACK > max_frame:
            raise ValueError(
                f"snapshot_chunk_size {cfg.snapshot_chunk_size} does not fit max_frame {max_frame}: "
                f"2 x size + {SNAPSHOT_PIECE_SLACK} must"
            )
        #: The largest command, encoded. A full AppendEntries (max_entries_per_message of them) then
        #: stays under half the transport's frame limit, so it is never dropped as too large.
        self.max_command_bytes = max_frame // (2 * cfg.max_entries_per_message)
        if self.max_command_bytes < 1:
            raise ValueError(f"max_entries_per_message {cfg.max_entries_per_message} leaves no room for a "
                             f"command in max_frame {max_frame}: 2 x it must fit")
        if client_quota is not None and tls is None:
            raise ValueError("client_quota needs tls: without it no client has a name")
        #: Whether a remote client may do something: authorize(its name, or None without TLS; "command" or "query"; which). It may
        #: only if this returns True: anything else refuses it, as does an exception (Forbidden's message is sent to the
        #: client, any other is logged). Called on the event loop, before the command is in the log or the query is run, and more than once
        #: for some. It must not change what it is given. The state machine then holds all that was answered before it was asked (_allow).
        self.authorize = authorize
        if isinstance(admins, str):
            if admins != "anyone":
                raise ValueError(f"admins must be a list of clients' names, or 'anyone', not {admins!r}")
        else:
            admins = frozenset(admins)
            if admins and tls is None:
                raise ValueError("admins needs tls: without it no client has a name")
            for name in admins:
                if not isinstance(name, str) or name_of(f"raft://client/{name}") is None:
                    raise ValueError(f"{name!r} in admins is not a client's name")
        #: Who may administer this server from outside (raft_kv.admin): the names of clients, or "anyone" who can connect as one. Nobody
        #: unless it says so, and `authorize` is not asked: a rule made for commands and queries must not let anybody remove a server.
        self.admins = admins
        #: Remote clients, and the limits on them.
        self.clients = Clients(client_limits or ClientLimits(), self.max_command_bytes, self._client_request, _encode_response, self._limited,
                               client_quota or ClientQuota(), max_sessions)
        # cluster: the name this directory's cluster must have; one with another name, or none, is
        # refused. None: whatever the directory says.
        self.storage = Storage(data_dir, id, sync_mode, cluster)
        # A peer that answers nothing for twice the longest election timeout (at least 1 s) is
        # dialed again (Transport._watch), well past a live one's usual wait to answer.
        silence = max(1.0, 2 * cfg.election_timeout_max_ms / 1000)
        self.transport = Transport(
            id, self.addresses, self._on_message, on_error=self._transport_error, flow=self._flow,
            on_client=self.clients.serve,
            client_address=None if self.client_addresses is None else self.client_addresses[id],
            **{"silence": silence, **(transport_options or {})}
        )
        self.transport.max_unsaid = max(16, self.clients.connections // 4)
        self.transport.client_enter, self.transport.client_leave = self.clients.enter, self.clients.leave
        self.transport.client_drop = self.clients.close
        self.transport.on_refused = self._tls_refused
        #: The files of its certificate and of whose it takes (raft_kv.tls), for its peers and its clients alike. None: no TLS.
        self.tls = tls
        if tls is not None:
            self.transport.tls = self._keys(tls)
            self.transport.version = TLS_VERSION
        if type(ready_lag) is not int or ready_lag < 0:
            raise ValueError("ready_lag must be a whole number of entries, 0 or more")
        #: How far each server has applied that asked for a snapshot with its last answer, and when it may be offered one again.
        self._skippers: dict[NodeId, int] = {}
        self._offer_again: dict[NodeId, float] = {}
        self._offered: dict[NodeId, int] = {}  # the last snapshot offered to each, which is logged once
        self._restore_took = 0.0  # seconds, the last one
        #: How many entries this server may be behind what it has heard to be committed, and be ready (health).
        self.ready_lag = ready_lag
        self._events = Events(self)
        self.transport.on_gone = self._events.peer_gone
        self.transport.on_told = self._refused_by
        self.transport.on_silent = self._events.peer_silent
        self.transport.on_rejected = self._events.connection_refused
        self._status: Optional[Status] = None
        if metrics_address is not None:
            at = (str(metrics_address[0]), metrics_address[1])
            if type(at[1]) is not int or not 0 < at[1] < 65536:
                raise ValueError(f"metrics_address {tuple(metrics_address)} has no port from 1 to 65535")
            if at in [(str(a[0]), a[1]) for m in (self.addresses, self.client_addresses or {}) for a in m.values()]:
                raise ValueError("metrics_address is where peers or clients connect: it is a port of its own")
            #: Serves metrics_text() and health() over HTTP (raft_kv.status), in the clear: for a network of the operator's. None: nobody does.
            self._status = Status(at, self.metrics_text, self.health)
        # The addresses the log gives: as applied, by server, which a snapshot holds; and in entries not applied yet, by index. They
        # count from when they are in the log, as voters do: after a restart nobody knows what was committed, and the vote of a
        # server whose address is there may be needed to elect whoever would find out.
        self._placed_at: dict[NodeId, dict[str, Any]] = {}
        self._placing_at: list[tuple[int, dict[str, Any]]] = []
        self._given = dict(self.addresses)
        self._given_clients = dict(self.client_addresses or {})
        #: Whether the addresses given to this server go over those in the log: for a cluster that moved while it was stopped, which
        #: cannot elect the leader it takes to say so in the log.
        self.prefer_given_addresses = prefer_given_addresses
        #: Peers known from the log alone, no voters, whose initial voters could elect a leader of their own: id -> why each is refused.
        self._strangers: dict[NodeId, str] = {}
        #: The peers whose last hello said that they take addresses in the log. An older server would lose them.
        self.takes_addresses: set[NodeId] = set()
        #: And those that take "behind" in an answer. An older server ends the connection at a field that it does not know.
        self._takes_behind: set[NodeId] = set()
        #: And those that take "applied" there, and a snapshot of entries that they hold.
        self._takes_applied: set[NodeId] = set()
        self.transport.takes = ["addresses", "origin", "behind", "applied", "work", "turns"]
        #: And those that take "AtWork", those that have said it since the node last asked (_Host.working), and when this server last did.
        self._takes_work: set[NodeId] = set()
        self._at_work: set[NodeId] = set()
        self._said_work = -math.inf
        #: And those that take "SnapshotTurn"; when this server last asked for a turn, if it has not had it, and whether it is taking it; and as
        #: a leader, when it last gave each server one, and its own last entry then, and its commit index a heartbeat or two ago and since (loop time, index).
        self._takes_turns: set[NodeId] = set()
        self._turn_asked = -math.inf
        self._has_turn = False
        self._turns: dict[NodeId, tuple[float, int]] = {}
        self._committed_at = ((-math.inf, 0), (-math.inf, 0))
        self._disk_did = -math.inf  # when its thread last finished anything
        self.transport.holds = self._held_from
        # The id of the backup's restore that this server's cluster began with, as its snapshots say, or None: any other cluster.
        self._origin: Optional[str] = None
        self.transport.origin_of = self._holds_of
        # Each peer's last hello, until it is judged by what this server holds: it may have come while that was nothing.
        self._unjudged: dict[NodeId, dict[str, Any]] = {}
        # For metrics() and health() alone. When each peer was last heard (loop time); the last (term, commit index) a leader sent;
        # the last leader known, and since when none is (loop time; None: one is).
        self.heard_at: dict[NodeId, float] = {}
        self._leader_said: Optional[tuple[int, int]] = None
        self._led_by: Optional[NodeId] = None
        self._leaderless: Optional[float] = None
        self.leader_changes = 0
        self.elections_won = 0
        self.election_timeouts = 0
        self.loop_late = Histogram()
        self._room_due = 0.0  # when to ask the disk for its room next, in loop time
        self._late_timer: Optional[asyncio.TimerHandle] = None
        self.node: Optional[RaftNode] = None
        self.failure: Optional[BaseException] = None
        #: Peers refused because they came back with another data directory: id -> the id it sent.
        self.refused_peers: dict[NodeId, str] = {}
        #: Peers whose hello named another cluster, or (None) none though this server has a name: id
        #: -> what it named last. The first are refused.
        self.other_clusters: dict[NodeId, Optional[str]] = {}
        #: Peers refused because they speak another version of the protocol: id -> the last it named.
        self.other_versions: dict[NodeId, int] = {}
        # What was last logged about each such peer (None: any client), and when: ("cluster" or
        # "version", id) -> ((what it named,), or () once it has been right since; loop time).
        self._said: dict[tuple[str, Optional[NodeId]], tuple[tuple[Any, ...], float]] = {}
        #: Peers whose initial voters differ from this server's: id -> theirs, sorted. Kept, not
        #: cleared when a peer is corrected; one whose list can win apart from this one's stopped it.
        self.mismatched_voters: dict[NodeId, list[NodeId]] = {}
        # The most each peer has said its directory holds, with that directory's id (raft_kv.heard); the
        # last write of it to HEARD; and whether writing it is failing: said once.
        self._heard: dict[NodeId, tuple[str, Heard]] = {}
        # Each peer's boot number, as its last hello taken gave it, and what had been heard of it then.
        self._boots: dict[NodeId, int] = {}
        self._claims: dict[NodeId, Optional[tuple[str, Heard]]] = {}
        self._heard_write: Optional[concurrent.futures.Future[None]] = None
        self._heard_failing = False
        self._heard_timer: Optional[asyncio.TimerHandle] = None
        # What this server's directory held when it was opened, and the most it has told each peer since,
        # by term: more than these, heard by a peer, is from a later copy (_check_heard). Terms up to
        # _opened's are not compared once dropped.
        self._opened = Heard(0)
        self._told: dict[NodeId, dict[int, Heard]] = {}
        # Peers whose directory id could not be written to PEERS, until it is: each logged once.
        self._unrecorded: set[NodeId] = set()
        self._peer_lock = asyncio.Lock()
        # PEERS writes run on a thread of their own, off the event loop; stop() waits for them, so
        # a record taken before the stop is on the disk before the directory is unlocked.
        self._peer_pool: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._peer_writes: set[concurrent.futures.Future[Any]] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._inbox: deque[Callable[[], None]] = deque()
        self._pump_scheduled = False
        self._timers: dict[str, asyncio.TimerHandle] = {}
        self._timer_gen: dict[str, int] = {}
        # Per log index, every proposal placed there still waiting: a leader that lost its entry and
        # later led again can place a second one at the same index, and either may commit.
        self._proposals: dict[int, list[_Proposal]] = {}
        # While an entry is being placed (_place): what was applied meanwhile, by index.
        self._applied_placing: Optional[dict[int, tuple[Optional[LogEntry], Outcome]]] = None
        self._reads: dict[int, _PendingRead] = {}
        self._ready: deque[_PendingRead] = deque()  # their state is here (_answer_reads)
        self._answering = False  # _answer_reads is due
        self._late: deque[Callable[[], None]] = deque()  # commands to place once not _behind
        self._apply_until: Optional[float] = None  # when this turn has applied enough; None: nothing yet
        # Every future a client call is waiting on, so stop() can fail them all.
        self._waiting: set[asyncio.Future[Any]] = set()
        self._next_token = 0
        self._seen = (0, "follower")
        self._running = False
        self._starting = False
        self._waiting_out: Optional[asyncio.Event] = None  # set by stop() to end _keep_promise's wait
        self._stopped: Optional[asyncio.Future[None]] = None
        self._room: Optional[asyncio.Event] = None
        self.batches = 0
        #: Do the disk's writes and syncs on a thread of their own, in order, not on the event loop
        #: ("Syncs off the event loop" below). False does them inline.
        self.disk_thread = disk_thread
        self._disk: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._sync_asked = 0  # syncs the node asked for
        self._sync_done = 0  # of those, how many are known to be on the disk
        self._sync_running = False
        self._sync_started = 0.0  # loop time the running sync was handed to the disk
        # What the node did after asking for a sync, held until that sync is done: (sync, effect).
        self._held: deque[tuple[int, Callable[[], None]]] = deque()
        self.held_max = 0
        # The commit index once each sync asked for is done: (sync, commit index), and the latest
        # one every finished sync covers, which is all a leader's AppendEntries may announce.
        self._commits: deque[tuple[int, int]] = deque()
        self._safe_commit = 0
        # Persisted since the last sync was asked for: an effect now rests on the next sync, which
        # the node asks for when it ends the batch, not only on those asked for already.
        self._dirty = False
        # The term of each term/vote record, with the sync that covers it, and the latest term known
        # to be on the disk: a leader's message goes at once only if its term is.
        self._terms: deque[tuple[int, int]] = deque()
        self._durable_term = 0
        # The highest matchIndex this server has told the leader of a term, in a reply sent once
        # the syncs it rested on were done: (term, matchIndex). And when a reply to the leader last
        # went out (loop time), so a held one's copy (_Host._send_reply) goes at most once each
        # half heartbeat.
        self._acked = (0, 0)
        self._reply_out = float("-inf")
        self.early_acks = 0

    def _keys(self, tls: TLS) -> Keys:
        if tls.client_ca is not None and self.client_addresses is None:
            raise ValueError("client_ca needs a client port (client_addresses): on the peers' port it would let a client's CA make a server")
        return Keys(tls, self.id)

    def reload_tls(self, tls: Optional[TLS] = None) -> None:
        """Read the certificate files again, or those of `tls` from now on, without a restart: on the server's event loop. New
        connections use them. Those open go on, but for whoever they now refuse: the revoked, and all that a CA file was
        for if it changed, who connect again. If they cannot be read or would not work it raises, and nothing changes."""
        if self.tls is None:
            raise ValueError("this server was not given tls, and its peers and clients would not use it")
        new = tls if tls is not None else self.tls
        keys = self._keys(new)
        self.transport.rekey(keys)
        self.clients.certificates.forget(keys)
        self.tls = new

    def _tls_refused(self, dialed: Optional[NodeId], why: str, address: Any) -> None:
        """The transport's on_refused: logged at most once in PEER_LOG_EVERY for each server dialed, and for all that come in."""
        self._unsay("tls", dialed)
        if self._say("tls", dialed, why):
            log.warning("server %s: %s (TLS, %s)", self.id, why, address[0] if address else "an unknown address",
                        extra=fields("tls_refused", self.id, peer=dialed, why=why, address=address[0] if address else None))

    # --- Life cycle ------------------------------------------------------------

    async def start(self) -> None:
        """Read back storage, listen, dial peers, and start the node.

        If the last run had lease_reads on and this one has it off, or a shorter
        election_timeout_min_ms, this first waits that run's election_timeout_min_ms (_keep_promise)."""
        if self._running or self._starting or self._stopped is not None or self.failure is not None:
            raise RuntimeError("a Server starts once")
        self._starting = True
        try:
            await self._start()
        finally:
            self._starting = False

    async def _keep_promise(self) -> None:
        """A server with lease_reads tells a leader for how long it will vote for no one else, and
        after a restart still owes the last of that. The node waits out its own
        election_timeout_min_ms before it votes, which covers it unless the settings have changed:
        with a shorter one, or leases off, it could help elect a leader while the old one, cut off,
        still served reads. So the longest this server may promise is on its disk before it
        promises anything, and a start that would not cover the last run's waits it out, taking
        part in nothing (DECISIONS.md, "A promise kept across a change of settings")."""
        now = self.config.election_timeout_min_ms if self.config.lease_reads else 0
        before = self.storage.promised
        if now < before:
            log.warning("server %s: starting in %g ms, once what it promised a leader under its last settings is over",
                        self.id, before, extra=fields("start_waits", self.id, seconds=before / 1000))
            await self._wait_out(before / 1000)
            if self._stopped is not None:
                raise ServerStopped(f"server {self.id} stopped")
        if now != before:
            self.storage.promise(now)

    async def _wait_out(self, seconds: float) -> None:
        """Sleep, or return early once stop() is called."""
        self._waiting_out = asyncio.Event()
        try:
            async with asyncio.timeout(seconds):
                await self._waiting_out.wait()
        except TimeoutError:
            pass

    async def _start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._leaderless = self._loop.time()
        self._room = asyncio.Event()
        self._room.set()
        persisted = self.storage.open()
        self._durable_term = persisted["currentTerm"] if persisted else 0
        self.transport.identity = self.storage.dir_id
        self.transport.cluster = self.storage.cluster
        self.transport.voters = sorted(self.config.initial_voters if self.config.initial_voters is not None else self.addresses)
        self.transport.check_peer = self._check_hello
        self.transport.on_version = self._other_version
        self._heard = dict(self.storage.heard)
        self.transport.heard_of = self._heard_of
        if self.storage.first_voters is not None and self.transport.voters != self.storage.first_voters:
            self.storage.close()
            raise ValueError(f"{self.storage.path} was made from a backup, for a cluster whose first voter is {self.storage.first_voters}: start it, and every "
                             f"server added to it, with RaftConfig(initial_voters={self.storage.first_voters}), not {self.transport.voters}")
        self._peer_pool = concurrent.futures.ThreadPoolExecutor(1, thread_name_prefix=f"raft-peers-{self.id}")
        try:
            await self._keep_promise()
        except BaseException:
            self.storage.close()
            self._drop_peer_pool()
            raise
        if self.disk_thread:
            self._disk = concurrent.futures.ThreadPoolExecutor(1, thread_name_prefix=f"raft-disk-{self.id}")
            self.storage.part_done = self._did_work
            self.storage.in_parts = lambda: self.node is None or self.node.view().role != "leader"  # whose writes all wait for it, and each part takes a sync
            self.storage.run_on(self._on_disk)
        try:
            snap = persisted["snapshot"] if persisted is not None else None
            if snap is not None:
                self._started_with, about = snap["data"], {**snap}
                snap["data"] = encode_snapshot(self._started_with, any_size=True)  # in the storage's state too
            self.node = RaftNode(self.id, sorted(self._given), _Host(self), self.config, persisted)
            if persisted is not None:
                self._addresses_restored(None if snap is None else about)
                self._addresses_logged(snap["lastIncludedIndex"] + 1 if snap is not None else 1, persisted["log"])
            v = self.node.view()
            self._opened = Heard(v.term, v.last_log_index, v.voted_for)
            await self.transport.start()
            if self._status is not None:
                try:
                    await self._status.start()
                except BaseException:
                    await self.transport.stop()
                    raise
        except BaseException:
            self.storage.close()
            if self._disk is not None:
                self._disk.shutdown(wait=True)  # runs the close, so the directory can be opened again
                self._disk = None
                self.storage.run_on(None)  # a stop() after this closes nothing more, and must not submit to it
            self._drop_peer_pool()
            raise
        if self._stopped is not None:  # stop() came during the start, perhaps before there was a listener for it to close
            await self.transport.stop()
            if self._status is not None:
                await self._status.stop()
            await asyncio.shield(self._stopped)
            raise ServerStopped(f"server {self.id} stopped")
        self._running = True
        self._events.started()
        if self.storage.truncated[0]:
            log.warning("server %s: cut %d bytes off the log's tail (%s)", self.id, *self.storage.truncated,
                        extra=fields("log_cut", self.id, bytes=self.storage.truncated[0]))
        self._heard_timer = self._loop.call_later(HEARD_EVERY, self._keep_heard)
        self._late_timer = self._loop.call_later(LATE_EVERY, self._look_late, self._loop.time() + LATE_EVERY)
        self._enqueue(self.node.start)

    def _drop_peer_pool(self) -> None:
        """Let the PEERS thread go: after a failed start, or at stop (which may run first, during the start)."""
        if self._peer_pool is not None:
            self._peer_pool.shutdown(wait=False)
            self._peer_pool = None

    async def stop(self) -> None:
        """Stop: no more inputs, sockets and storage closed, pending calls fail with ServerStopped.

        Storage is closed without a final sync, so what the node had not synced is in the OS's hands,
        as after a process crash.
        """
        if self._stopped is not None:
            return await asyncio.shield(self._stopped)
        assert self._loop is not None
        self._stopped = self._loop.create_future()
        if self._waiting_out is not None:
            self._waiting_out.set()
        self._running = False
        for h in self._timers.values():
            h.cancel()
        self._timers.clear()
        if self._heard_timer is not None:
            self._heard_timer.cancel()
        if self._late_timer is not None:
            self._late_timer.cancel()
        self._inbox.clear()
        self._held.clear()  # a crash would lose them too; their callers fail below
        try:
            try:
                await self.transport.stop()
            finally:
                if self._status is not None:
                    await self._status.stop()
        finally:
            self._fail_all(ServerStopped(f"server {self.id} stopped"))
            self._write_heard(last=True)
            for w in list(self._peer_writes):  # their connections are gone; their records are not
                try:
                    await asyncio.wrap_future(w)
                except Exception:
                    pass
            if self._heard_write is not None:  # worth a short wait only: without it, what was heard is older
                try:
                    async with asyncio.timeout(HEARD_WAIT):
                        await _finished(self._heard_write)
                except TimeoutError:
                    pass
            self._drop_peer_pool()
            # The disk thread finishes what it was handed, as the OS would write what it holds
            # after a crash, and then closes the files, so the directory can be opened again.
            closed = self.storage.close()
            if closed is not None:
                try:
                    await asyncio.wrap_future(closed)
                except Exception:
                    pass  # it failed and stopped the server already, or the disk did
            if self._disk is not None:
                self._disk.shutdown(wait=False)
            self._events.stopped()
            self._stopped.set_result(None)

    @property
    def running(self) -> bool:
        return self._running

    def view(self) -> NodeView:
        assert self.node is not None
        return self.node.view()

    # --- What it reports (raft_kv.metrics) -----------------------------------------

    def metrics(self) -> list[Metric]:
        """Its numbers, as they are now. On the server's event loop, as are metrics_text() and health()."""
        return collect(self)

    def metrics_text(self) -> str:
        """Its numbers, in Prometheus's text format."""
        return render(collect(self))

    def health(self) -> Health:
        """Whether it runs, and whether it is of use to clients now; and why not."""
        return health(self, self.ready_lag)

    def now(self) -> float:
        assert self._loop is not None
        return self._loop.time()

    def leaderless(self, now: float) -> float:
        return 0.0 if self._leaderless is None else now - self._leaderless

    def leader_commit(self) -> Optional[int]:
        """How far the leader of this term last said that entries are committed; None on a leader, or until one is heard."""
        v = self.view()
        return self._leader_said[1] if self._leader_said is not None and self._leader_said[0] == v.term and v.role != "leader" else None

    def sync_running(self, now: float) -> float:
        return now - self._sync_started if self._sync_running else 0.0

    @property
    def held(self) -> int:
        return len(self._held)

    @property
    def inbox(self) -> int:
        return len(self._inbox)

    @property
    def unplaced(self) -> int:
        return len(self._late)

    @property
    def calls(self) -> int:
        return len(self._waiting)

    def _look_late(self, due: float) -> None:
        assert self._loop is not None
        now = self._loop.time()
        self.loop_late.add(max(0.0, now - due))
        self._late_timer = self._loop.call_later(LATE_EVERY, self._look_late, now + LATE_EVERY)
        if now >= self._room_due:
            self._room_due = now + ROOM_EVERY
            self.storage.look_at_room()
        self._events.tick(now, now - due)
        if self.snapshot_failure is not None and self.min_snapshot_threshold > 0 and self.now() >= self._snapshot_again:
            self._enqueue(self._snapshot_once_more)  # though nothing be applied: the state may be right by now

    def _note_leader(self, leader: Optional[NodeId]) -> None:
        if leader is None:
            if self._leaderless is None:
                self._leaderless = self.now()
            return
        self._leaderless = None
        if leader != self._led_by:
            self._led_by = leader
            self.leader_changes += 1

    # --- Client calls ------------------------------------------------------------

    async def propose(self, command: Any, timeout: Optional[float] = 5.0) -> Any:
        """Replicate a command; returns what the state machine's apply() returned for it, or raises
        what it raised. Not deduplicated: a retry after OutcomeUnknown may apply it twice (remote
        clients use sessions instead).

        Raises NotLeader, ProposalLost, OutcomeUnknown (including on timeout) or ServerStopped;
        what apply() raised; BadResult if it was applied but its result cannot be kept (not JSON, a
        string with a lone surrogate, or nested deeper than raft_kv.session.RESULT_DEPTH); and,
        before anything is sent, ValueError for a command a remote call would get BadRequest for
        (nested deeper than MAX_DEPTH, over max_command_bytes, NaN or an infinity, or a lone
        surrogate) and TypeError for one that is not JSON (a set, say).
        """
        return await self._propose_entry({"command": self._command_copy(command)}, timeout, local=True)

    async def register(self, timeout: Optional[float] = 5.0, owner: Optional[str] = None) -> str:
        """Open a session (raft_kv.session); returns its id. The entry carries this server's
        max_sessions and session_idle, and its wall clock, which is what eviction then uses on every
        replica. Raises SessionLimit if the table is full of sessions used within session_idle. With an owner, a
        client's name, only it can use the session, and it may have as many as client_quota says."""
        reg: dict[str, Any] = {"max": self.max_sessions, "idle": round(self.session_idle * 1000)}
        if owner is not None:
            reg.update(owner=owner, each=self.clients.each_sessions)
        return cast(str, await self._propose_entry({"register": reg, "at": self._at()}, timeout))

    async def propose_in_session(self, client: str, seq: int, command: Any, timeout: Optional[float] = 5.0) -> Any:
        """Apply command number `seq` of `client`'s session, once however often it is sent.

        Raises SessionExpired, StaleCommand or CommandFailed besides what propose() raises.
        """
        if not valid_client_id(client) or type(seq) is not int or seq < 1:
            raise ValueError("a session command needs a valid client id and a seq from 1")
        entry = {"session": {"client": client, "seq": seq}, "command": self._command_copy(command), "at": self._at()}
        return await self._propose_entry(entry, timeout)

    async def _propose_remote(self, client: str, seq: int, command: Any, timeout: float, owner: Optional[str]) -> Any:
        """propose_in_session for a remote client's request. The command was just decoded from the
        wire and nothing else holds it, so it is checked but not copied, and so is the result."""
        self._command_text(command)
        end = time.monotonic() + timeout
        await self._allow(owner, command, timeout)
        timeout = max(0.001, end - time.monotonic())
        session = {"client": client, "seq": seq} if owner is None else {"client": client, "seq": seq, "owner": owner}
        return await self._propose_entry({"session": session, "command": command, "at": self._at()}, timeout, copy=False)

    async def _allow(self, client: Optional[str], command: Any, timeout: float) -> None:
        """Raise Forbidden unless `authorize` lets this client send this command. It may go by the state machine, so a server behind
        must not ask it. A leader that has applied an entry of its own term has applied all that any leader answered. And a
        refusal, which is final, counts only from a leader that still is one: a read makes sure."""
        if self.authorize is None or not self._running:
            return
        v = self._node().view()
        if v.role != "leader":
            raise self._not_leader()
        if self._applied_term == v.term:
            try:
                return self._may(client, "command", command)
            except Forbidden:
                pass
        try:
            await self.read(lambda _: self._may(client, "command", command), timeout)
        except ReadAborted as e:
            raise ProposalLost(f"not proposed: {e}") from None  # which says that nothing was applied

    def _may(self, client: Optional[str], op: str, what: Any) -> None:
        if self.authorize is None:
            return
        try:
            if self.authorize(client, op, what) is True:
                return
        except Forbidden as e:
            raise Forbidden(message(str(e))) from None
        except ENDS_PROGRAM:
            raise
        except BaseException:
            self._unsay("authorize", None)
            if self._say("authorize", None, "raised"):
                log.exception("server %s: authorize raised, which refuses the client", self.id, extra=fields("authorize_failed", self.id, op=op))
        raise Forbidden(f"not allowed: this {op}")

    def _at(self) -> int:
        """This server's wall clock in ms, for the session table's clock (raft_kv.session)."""
        return min(MAX_MS, max(0, int(self.wall_clock() * 1000)))

    def _command_copy(self, command: Any) -> Any:
        """A copy through JSON, refusing what the log, the wire or the node's stack could not carry."""
        return json.loads(self._command_text(command))

    def _command_text(self, command: Any) -> str:
        """The command as JSON, refusing what the log, the wire or the node's stack could not carry."""
        if not within_depth(command):
            raise ValueError(f"a command nested deeper than {MAX_DEPTH}")
        # In UTF-8 as the log and the wire write it, not ASCII escapes, so the size is the size
        # stored (a little over, with these separators), and a lone surrogate, which UTF-8 cannot
        # hold, is refused here rather than by storage, where it stopped the server.
        text = json.dumps(command, ensure_ascii=False, allow_nan=False)
        try:
            size = len(text.encode("utf-8"))
        except UnicodeEncodeError:
            raise ValueError("a command with a lone surrogate in a string, which UTF-8 cannot hold") from None
        if size > self.max_command_bytes:
            raise ValueError(f"a command over {self.max_command_bytes} bytes")
        return text

    async def _propose_entry(self, entry: dict[str, Any], timeout: Optional[float], local: bool = False,
                             copy: bool = True) -> Any:
        fut = self._future()

        def go() -> None:
            if fut.done():  # the caller gave up before the inbox reached this: propose nothing
                return
            self._place(lambda node: node.propose(entry), fut, local, copy)

        def taken() -> None:
            if self._late or self._behind():
                self._late.append(go)
            else:
                go()

        self._enqueue(taken)
        return await self._wait(fut, timeout, OutcomeUnknown, lambda: self._drop_proposal(fut))

    async def read(self, query: Callable[[Any], Any], timeout: Optional[float] = 5.0) -> Any:
        """Linearizable read: query(state_machine), run once every write committed before the call is
        applied here. Raises NotLeader, ReadAborted (including on timeout) or ServerStopped, and what query raises: as
        QueryFailed if that is a StopIteration, or no Exception.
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
        change commits. Raises NotLeader if this server cannot start it now, and ChangeRefused if one added
        would lose the addresses that are in the log.
        """
        unknown = [v for v in voters if v not in self.addresses]
        if unknown:
            raise ValueError(f"no address for {unknown}")
        fut = self._future()

        def go() -> None:
            if fut.done():
                return
            lost = [why for i in voters if i not in self._node().view().voters and (why := self._loses_addresses(i)) is not None]
            if lost and self._node().view().role == "leader":
                self._events.change_refused("change_config", list(voters), lost[0])
                fut.set_exception(ChangeRefused(lost[0]))
                return
            self._place(lambda node: node.change_config(list(voters)), fut)
            if fut.done() and isinstance(fut.exception(), NotLeader):
                self._events.change_refused("change_config", list(voters))

        self._enqueue(go)
        await self._wait(fut, timeout, OutcomeUnknown, lambda: self._drop_proposal(fut))

    async def add_server(self, id: NodeId, address: Optional[Address] = None, client_address: Optional[Address] = None, timeout: float = 5.0) -> bool:
        """Start catching a new server up; it is promoted to voter when caught up (node.add_server). With an address, every server is told
        it first, in the log, so none need have been given it: raises ChangeRefused where that cannot be, NotLeader, or OutcomeUnknown
        (including on timeout). After any of them the address may be in the log, with the server not added: it stays until another is given.
        Without one, ChangeRefused is raised if there are addresses in the log, and the new server would lose them."""
        if address is not None:
            await self._add_at(id, address, client_address, timeout)
            return True
        if client_address is not None:
            raise ValueError("client_address needs address")
        if id not in self.addresses:
            raise ValueError(f"no address for {id}")

        def go(n: RaftNode) -> Union[bool, ChangeRefused]:
            why = self._loses_addresses(id) if n.view().role == "leader" else None
            if why is None:
                return self._catch_up(n, id)
            self._events.change_refused("add_server", id, why)
            return ChangeRefused(why)

        begun = await self._call(go)
        if isinstance(begun, ChangeRefused):
            raise begun
        if not begun:
            self._events.change_refused("add_server", id)
        return cast(bool, begun)

    def _catch_up(self, node: RaftNode, id: NodeId) -> bool:
        begun = node.add_server(id)
        if begun:
            self._events.catches(id)
        return begun

    def _loses_addresses(self, id: NodeId) -> Optional[str]:
        """Why server `id` is not to be a voter, if the log holds addresses and it has not said that it takes them."""
        if not self._addressed() or id == self.id or id in self.takes_addresses:
            return None
        return self._strangers.get(id) or (f"server {id} has not said that it takes addresses from the log, which holds some. It is not up, is not where it is looked for "
                                           f"({self.addresses[id][0]}:{self.addresses[id][1]}), does not know this server's address, or runs an older version")

    async def _add_at(self, id: NodeId, address: Address, client_address: Optional[Address], timeout: float) -> None:
        end = self.now() + timeout
        where: dict[str, Any] = {"server": id, "peer": list(address), "client": None if client_address is None else list(client_address)}
        entry = {"address": where}
        if not is_address_entry(entry) or {address[0], (client_address or address)[0]} & {"0.0.0.0", "::"}:
            raise ValueError(f"not where a server can be: {_short(where)}")

        def refuse(why: str) -> ChangeRefused:
            self._events.change_refused("add_server", id, why)
            return ChangeRefused(why)

        def check(node: RaftNode) -> Optional[RaftError]:
            """Why it cannot be added now."""
            v = node.view()
            if v.role != "leader":
                return self._not_leader()
            if id in v.voters:
                return refuse(f"server {id} is a voter already")
            if v.transfer_target is not None or v.catch_up is not None or v.config_index > v.commit_index or not node.committed_in_term():
                return refuse(self._events.why_not("add_server", id))
            return None

        def place(node: RaftNode) -> Union[RaftError, dict[str, int], None]:
            bad = check(node)
            if bad is not None:
                return bad
            if (client_address is None) != (self.client_addresses is None):
                return refuse("this cluster's clients connect to a port of their own: the new server's is needed too" if client_address is None else
                              "this cluster's clients connect to the peers' ports, so a new server has no other address for them")
            mine = {tuple(where["peer"]), tuple(where["client"] or where["peer"])}
            here = {*node.view().voters, self.id}  # one that was taken out has left its place to others
            taken = {i for m in (self.addresses, self.client_addresses or {}) for i, a in m.items() if i in here and tuple(a) in mine}
            if taken or client_address is not None and len(mine) == 1:
                return refuse(f"{address[0]}:{address[1]} is no address for server {id} alone" + (f": server {min(taken)} has it, or the one for clients" if taken else ""))
            old = [i for i in node.view().voters if i != self.id and i not in self.takes_addresses]
            if old:
                return refuse(f"servers {old} have not said that they take addresses from the log. They run an older version, or have not been up since "
                              f"server {self.id} started: upgrade them, or bring them up")
            try:
                check_config(self.config, sorted({*self.addresses, id}))
            except ValueError as e:  # what a server alone may have, and two may not
                return refuse(f"this server's settings are not for more than one server: {e}")
            if self._addressed().get(id) == where:
                return None  # asked again: it is in the log, before whatever comes now
            return node.propose(entry)

        def go() -> None:
            if fut.done():
                return
            said: Union[RaftError, dict[str, int], None] = None

            def propose(node: RaftNode) -> Optional[dict[str, int]]:
                nonlocal said
                said = place(node)
                if said is None:
                    raise _Nothing
                if isinstance(said, RaftError):
                    raise said
                return said

            try:
                self._place(propose, fut)
            except _Nothing:
                fut.set_result(None)
            except (ChangeRefused, NotLeader) as e:
                fut.set_exception(e)

        fut = self._future()
        self._enqueue(go)
        await self._wait(fut, timeout, OutcomeUnknown, lambda: self._drop_proposal(fut))
        self._strangers.pop(id, None)  # it may have been put right since; if not, it says so again
        # From one that would lose what the log says of addresses, once it leads or has a snapshot, nothing is wanted.
        while self._running and id not in self.takes_addresses:
            if self._node().view().role != "leader":
                raise self._not_leader()
            why = self._strangers.get(id)
            if why is not None or self.now() >= end:
                raise refuse(f"{why or self._loses_addresses(id)}. Its address stays in the log until another is given")
            await asyncio.sleep(0.02)

        def begin(node: RaftNode) -> Optional[RaftError]:
            bad = check(node)
            if bad is None and self._addressed().get(id) != where:
                bad = refuse(f"server {id} was given another address meanwhile")
            if bad is None and not self._catch_up(node, id):
                bad = refuse(self._events.why_not("add_server", id))
            return bad

        bad = await self._wait(self._call(begin), max(0.001, end - self.now()), OutcomeUnknown, lambda: None)
        if bad is not None:
            raise bad

    # --- Addresses in the log ---

    def _addressed(self) -> dict[NodeId, dict[str, Any]]:
        """Where the log says that servers are, in all of its entries."""
        return {**self._placed_at, **{a["server"]: a for _, a in self._placing_at}}

    def _addresses_restored(self, snap: Optional[Snapshot]) -> None:
        if snap is not None:
            self._origin = snap["data"].get("origin")
            self._placed_at = {a["server"]: a for a in snap["data"].get("addresses", [])}
            self._placing_at = [(i, a) for i, a in self._placing_at if i > snap["lastIncludedIndex"]]
        self._learn_addresses()

    def _addresses_logged(self, first: int, entries: Sequence[LogEntry]) -> None:
        """The log is `entries` from index `first` on."""
        kept = [(i, a) for i, a in self._placing_at if i < first]
        new = [(first + n, e["command"]["address"]) for n, e in enumerate(entries) if is_address_entry(e["command"])]
        if new or len(kept) < len(self._placing_at):
            self._placing_at = kept + new
            self._learn_addresses()

    def _learn_addresses(self) -> None:
        """Take up what the log says. Where it no longer says anything, as an entry was never committed, what this server was given holds
        again; if that is nothing, the address stays known until this server is started again: somebody may still have to be answered there."""
        said = self._addressed()
        for i in sorted({*said, *self._given} - {self.id}):  # this server listens where it was told to
            a = said.get(i)
            given = self._given.get(i)
            if a is None or given is not None and self.prefer_given_addresses:
                assert given is not None
                peer, client = given, self._given_clients.get(i)
            else:
                peer = (a["peer"][0], a["peer"][1])
                client = None if a["client"] is None else (a["client"][0], a["client"][1])
            if self.addresses.get(i) != peer:
                if given is not None and given != peer:
                    log.warning("server %s: server %s is at %s:%s, as the log says, not at %s:%s, as this server was given (unless it is made with "
                                "prefer_given_addresses)", self.id, i, *peer, *given,
                                extra=fields("address_differs", self.id, peer=i, address=list(peer), given=list(given)))
                self.addresses[i] = peer
                self.transport.learn(i, peer)
                self._events.learned(i, peer)
            if self.client_addresses is not None and client is not None:
                self.client_addresses[i] = client
        if self.node is not None:
            self.node.set_cluster(sorted(self.addresses))

    async def transfer_leadership(self, target: NodeId) -> bool:
        return await self._change("transfer_leadership", target, lambda n: self._lags(target) is None and n.transfer_leadership(target))

    async def remove_server(self, id: NodeId, timeout: float = 5.0) -> None:
        """Take a voter out, and wait until that commits. Unlike change_config, which does as it is told, it is refused (ChangeRefused)
        unless a majority of those that stay can commit it: such a change stops the cluster until a server that is down is back. That
        they were heard does not show it, as one whose disk hangs, or that hears nothing, still sends. So an entry that does nothing, as a
        new leader's first, goes before it, and they must have that on their disks within half the timeout. Raises NotLeader,
        OutcomeUnknown (including on timeout) or ServerStopped too."""
        half = self.now() + timeout / 2
        why = f"no majority could commit it, nor anything after it, without server {id}"

        def refuse(why: str) -> ChangeRefused:
            self._events.change_refused("remove_server", id, why)
            return ChangeRefused(why)

        def place(what: Callable[[RaftNode, list[NodeId]], Optional[dict[str, int]]]) -> "asyncio.Future[Any]":
            fut = self._future()

            def go() -> None:
                if fut.done():
                    return
                v = self._node().view()
                stay = [i for i in v.voters if i != id]
                if v.role != "leader":
                    fut.set_exception(self._not_leader())
                elif v.transfer_target is not None or v.config_index > v.commit_index or not self._node().committed_in_term():
                    fut.set_exception(refuse(self._events.why_not("remove_server", id)))
                elif id not in v.voters:
                    fut.set_exception(refuse(f"server {id} is not a voter: they are {list(v.voters)}"))
                elif not stay:
                    fut.set_exception(refuse(f"server {id} is the only voter"))
                else:
                    try:
                        self._place(lambda node: what(node, stay), fut)
                    except ChangeRefused as e:
                        fut.set_exception(e)

            self._enqueue(go)
            return fut

        probe = 0

        def nothing(node: RaftNode, stay: list[NodeId]) -> Optional[dict[str, int]]:
            nonlocal probe
            placed = node.propose(None)
            probe = placed["index"] if placed is not None else 0
            return placed

        def lacking(stay: Sequence[NodeId]) -> list[NodeId]:
            held = self._node().progress()  # of itself, that the probe was answered shows it
            return [i for i in stay if i != self.id and held.get(i, 0) < probe]

        def change(node: RaftNode, stay: list[NodeId]) -> Optional[dict[str, int]]:
            lack = lacking(stay)
            if len(stay) - len(lack) < len(stay) // 2 + 1:
                raise refuse(f"{why}: the voters would be {stay}, and {lack} did not take what was written. Bring them back, or remove them first")
            return node.change_config(stay)

        fut = place(nothing)
        try:
            await self._wait(fut, timeout / 2, OutcomeUnknown, lambda: self._drop_proposal(fut))
        except OutcomeUnknown:
            raise refuse(f"nothing could be committed within {timeout / 2:g} s, with server {id} or without") from None
        while self._running and self.now() < half:
            stay = [i for i in self._node().view().voters if i != id]
            if len(stay) - len(lacking(stay)) >= len(stay) // 2 + 1:
                break
            await asyncio.sleep(0.01)
        fut = place(change)
        await self._wait(fut, timeout / 2, OutcomeUnknown, lambda: self._drop_proposal(fut))

    async def confirmed_index(self, timeout: Optional[float] = 5.0) -> int:
        """An index that holds every command answered before the call, for take_snapshot() on another server. On the leader. Raises as read() does."""
        return cast(int, await self.read(lambda _: self._node().view().last_applied, timeout))

    async def take_snapshot(self, upto: int = 0, timeout: float = 5.0) -> int:
        """Snapshot now, once this server has applied the entry at `upto`, and return the last index in it when it is on the disk:
        raft_kv.backup can copy it from there. With nothing applied since the last one, that one stays. Any server will do, and one that
        does not lead is better: the event loop is held while the state machine's snapshot() runs. Raises ChangeRefused if it
        took none (SnapshotFailed: for what the state machine holds, or what its snapshot() raised), or OutcomeUnknown (on timeout) or ServerStopped."""
        end = self.now() + timeout
        while self._running and self._node().view().last_applied < max(1, upto):
            if self.now() >= end:
                raise ChangeRefused(f"server {self.id} took no snapshot: within {timeout:g} s it applied {self._node().view().last_applied} entries of the {max(1, upto)} to be in it")
            await asyncio.sleep(0.01)
        fut = self._future()

        def go() -> None:
            if fut.done():
                return
            self._snapshot_asked = True
            applied = self._node().view().last_applied
            try:
                index = self._node().take_snapshot()
            finally:
                self._snapshot_asked = False
            if index < applied:
                fut.set_exception(SnapshotFailed(f"server {self.id} took no snapshot: {self.snapshot_failure}"))
            else:
                self._after_sync(fut, index)

        self._enqueue(go)
        return cast(int, await self._wait(fut, max(0.001, end - self.now()), OutcomeUnknown, lambda: None))

    def _snapshot_once_more(self) -> None:
        if self.snapshot_failure is not None and self.now() >= self._snapshot_again:
            self._node().take_snapshot()

    def status(self) -> dict[str, Any]:
        """What an administrator wants to know of this server, ready for JSON (raft_kv.admin shows it)."""
        v, now, h = self._node().view(), self.now(), self.health()
        where = self.addresses if self.client_addresses is None else self.client_addresses
        room = self.storage.room
        endings, wall = self.transport.tls.endings if self.transport.tls is not None else {}, self.wall_clock()
        return {
            "id": self.id, "version": __version__, "cluster": self.storage.cluster, "protocol": self.transport.version, "format": self.storage.format, "role": v.role, "term": v.term, "leader": v.leader_id,
            "leader_address": list(where[v.leader_id]) if v.leader_id in where else None,
            "addresses": {str(i): list(a) for i, a in sorted(self.addresses.items())},
            "voters": list(v.voters), "voters_committed": v.config_index <= v.commit_index,
            "settled": self._node().committed_in_term(),  # until then, a leader does not know what the ones before it committed
            "catching_up": v.catch_up[0] if v.catch_up is not None else None, "transferring_to": v.transfer_target,
            "last_log": v.last_log_index, "commit": v.commit_index, "applied": v.last_applied, "snapshot": v.snapshot_index,
            "ready": h.ready, "why": list(h.why), "silent": {str(i): s for i, s in self._events.silent(now).items()},
            "match": {str(i): n for i, n in self._node().progress().items()},
            "certificates": {f: {"ends": e.ends, "left": math.floor(e.left(wall)), "due": e.due(wall)} for f, e in endings.items()},
            "client_certificates": [{"client": c.client, "ends": c.ending.ends, "left": math.floor(c.ending.left(wall))}
                                    for c in self.clients.certificates.seen(now) if c.ending.due(wall)][:STATUS_CLIENTS],
            "disk": None if room is None else {"free": room.free, "size": room.size, "wanted": room.wanted},
        }

    async def _admin(self, client: Optional[str], do: Any, id: Any, timeout: float, address: Any = None, upto: Any = None) -> Any:
        """A remote administrator's request. Raises ChangeRefused, saying why, where the calls above return False."""
        if self.admins != "anyone" and (client is None or client not in self.admins):
            raise Forbidden("not one of this server's admins")
        if address is not None and (do != "add" or type(address) is not dict or address.keys() != {"peer", "client"}):
            raise BadRequest("an address is for a server to add: {\"peer\": [host, port], \"client\": [host, port] or null}")
        if do == "status" and id is None:
            if self.node is None or not self._running:
                raise ServerStopped(f"server {self.id} is not running")
            return self.status()
        if do == "commit" and id is None:
            return await self.confirmed_index(timeout)
        if do == "snapshot" and id == self.id and type(id) is int and (upto is None or type(upto) is int):
            self._events.admin(client, do, id)
            return await self.take_snapshot(upto or 0, timeout)
        if do not in ("add", "remove", "transfer") or type(id) is not int:
            raise BadRequest(f"unknown or malformed admin request {_short(do)}")
        self._events.admin(client, do, id)
        if do == "remove":
            return await self.remove_server(id, timeout)
        if address is not None:
            return await self._add_at(id, address["peer"], address["client"], timeout)
        if id not in self.addresses:
            raise ChangeRefused(f"server {self.id}, the leader, was given no address for server {id}" + (": say where it is (--at)" if do == "add" else ""))
        what = "add_server" if do == "add" else "transfer_leadership"
        if do == "add" and self._node().view().role == "leader" and id not in self._node().view().voters and (lost := self._loses_addresses(id)) is not None:
            self._events.change_refused(what, id, lost)
            raise ChangeRefused(lost)

        def go(n: RaftNode) -> Optional[RaftError]:
            v = n.view()
            if v.role != "leader":
                return self._not_leader()
            if do == "add" and id in v.voters:
                return ChangeRefused(f"server {id} is a voter already")
            if self._catch_up(n, id) if do == "add" else self._lags(id) is None and n.transfer_leadership(id):
                return None
            why = self._events.why_not(what, id)
            self._events.change_refused(what, id)
            return ChangeRefused(why)

        refused = await self._wait(self._call(go), timeout, OutcomeUnknown, lambda: None)  # cancelled with the wait, so not begun later
        if refused is not None:
            raise refused

    async def _change(self, what: str, id: NodeId, f: Callable[[RaftNode], bool]) -> bool:
        def go(n: RaftNode) -> bool:
            begun = f(n)
            if not begun:
                self._events.change_refused(what, id)
            return begun

        return cast(bool, await self._call(go))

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
            self._apply_until = None
            n = 0
            while self._inbox and n < BATCH_MAX:
                self._inbox.popleft()()
                n += 1
            if node.apply_pending():
                node.apply_more()
            n = 0
            while self._late and n < BATCH_MAX and not self._behind():
                self._late.popleft()()
                n += 1
            if self.config.batch and node.batch_pending():
                node.end_batch()
            self._sync_for_held()
            self.batches += 1
            self._after_batch()
        except ENDS_PROGRAM:
            raise
        except BaseException as e:  # of a restore(), say: the state may be half of one and half of another
            self._fail(e)
            return
        if len(self._inbox) < INBOX_MAX:
            assert self._room is not None
            self._room.set()
        if (self._inbox or self._late or node.apply_pending()) and not self._pump_scheduled:
            self._pump_scheduled = True
            assert self._loop is not None
            self._loop.call_soon(self._pump)  # after the loop has polled for I/O

    def _sync_for_held(self) -> None:
        """Ask for a sync if something is held for one nobody has asked for. With batching off the
        node takes a snapshot after its last sync, and one that is a majority alone then has nothing
        to send that would need another: the answers waited for the next proposal, or their
        timeouts."""
        if self._held and self._held[-1][0] > self._sync_asked:
            self._request_sync()

    def _after_batch(self) -> None:
        """Reads that can no longer complete here fail now rather than at their timeout."""
        v = self._node().view()
        if self._sync_asked > self._sync_done and (not self._commits or self._commits[-1][1] != v.commit_index):
            self._commits.append((self._sync_asked, v.commit_index))
        self._note_leader(v.leader_id)
        self._events.seen(v)
        self._give_way()
        self._offer_snapshots()
        if self.now() - self._committed_at[1][0] >= self.config.heartbeat_interval_ms / 1000:
            self._committed_at = self._committed_at[1], (self.now(), v.commit_index)
        if v.role != "leader":
            self._leads_since = None
            if self._handing_over is not None and v.leader_id is not None:
                self._enqueue(self._handed_over)
        elif self._leads_since is None:
            self._leads_since = self.now()
        seen = (v.term, v.role)
        if seen == self._seen:
            return
        self.elections_won += v.role == "leader"
        self._seen = seen
        for token, r in list(self._reads.items()):
            if r.term != v.term or (r.as_leader and v.role != "leader"):
                del self._reads[token]
                if not r.fut.done():
                    r.fut.set_exception(ReadAborted(f"term or role changed (now term {v.term}, {v.role})"))

    def _place(self, propose: Callable[[RaftNode], Optional[dict[str, int]]], fut: "asyncio.Future[Any]",
               local: bool = False, copy: bool = True) -> None:
        """Have the node place an entry, and answer `fut` when its index applies. That can be before
        the node returns: with RaftConfig.batch off, a server that is a majority alone commits and
        can apply the entry inside the call that places it. So what applies during the call is kept
        until the entry's index is known (DECISIONS.md, "Applied before it was placed")."""
        applied: dict[int, tuple[Optional[LogEntry], Outcome]] = {}
        self._applied_placing = applied
        try:
            placed = propose(self._node())
        finally:
            self._applied_placing = None
        if placed is None:
            fut.set_exception(self._not_leader())
            return
        if placed["index"] in applied:
            self._answer(_Proposal(placed["term"], fut, local, copy), placed["index"], *applied[placed["index"]])
        else:
            self._track(placed, fut, local, copy)

    def _track(self, placed: dict[str, int], fut: "asyncio.Future[Any]", local: bool = False, copy: bool = True) -> None:
        # Decided only when the index applies: an entry this server no longer holds may still be
        # on another server that wins an election and commits it.
        self._proposals.setdefault(placed["index"], []).append(_Proposal(placed["term"], fut, local, copy))

    async def _flow(self) -> None:
        assert self._room is not None
        if not self._room.is_set():
            await self._room.wait()

    def _fail(self, e: BaseException) -> None:
        # First, so that a filter or handler of the program's that raises cannot keep it going.
        self.failure = e
        self._running = False
        assert self._loop is not None
        self._loop.create_task(self.stop())
        more = fields("failed", self.id, why=type(e).__name__)
        if isinstance(e, (VotersMismatch, OldDirectory)):  # an operator's error, not this code's: no traceback
            log.error("server %s: %s", self.id, e, extra=more)
        elif isinstance(e, DiskFull):  # nor is this
            log.error("server %s: %s. This server stops; make room on that disk and start it again", self.id, e, extra=more)
        else:
            log.error("server %s failed; stopping", self.id, exc_info=e, extra=more)

    def _call(self, f: Callable[[RaftNode], Any]) -> "asyncio.Future[Any]":
        fut = self._future()
        self._enqueue(lambda: fut.set_result(f(self._node())) if not fut.done() else None)
        return fut

    # --- What the host does -----------------------------------------------------

    def _on_message(self, frm: NodeId, msg: Message) -> None:
        if self._foreign(frm):
            return
        if msg["type"] == "AtWork":
            self._at_work.add(frm)
            return
        if msg["type"] == "SnapshotTurn":
            v = self._node().view()
            if v.role != "leader":
                if msg["given"] and frm == v.leader_id:  # not one that goes without, and takes this server for the leader still
                    self._enqueue(self._take_turn)
            elif msg["given"]:  # it took one without
                self._turns[frm] = self.now(), v.last_log_index
            elif self.transport.hears(frm) and not self._own_is_due() and self._can_spare(frm):
                self._turns[frm] = self.now(), v.last_log_index
                self.transport.send(frm, {"type": "SnapshotTurn", "given": True})
            return
        self.heard_at[frm] = self.now()
        if "behind" in msg:
            self._peers_behind[frm] = msg["behind"] / 1000
        if "applied" in msg:
            self._skippers[frm] = msg["applied"]
        elif msg["type"] == "AppendEntriesReply":
            self._asks_no_more(frm)
        said = self._leader_said
        if msg["type"] == "AppendEntries" and (said is None or msg["term"] >= said[0]):
            self._leader_said = (msg["term"], msg["leaderCommit"])
        elif msg["type"] == "InstallSnapshot" and (said is None or (msg["term"], msg["lastIncludedIndex"]) > said):
            self._leader_said = (msg["term"], msg["lastIncludedIndex"])  # committed, and all that it says until the snapshot is in
        d = self.storage.peers.get(frm)
        h = heard_in(self.id, frm, msg) if d is not None else None
        if h is not None and d is not None:
            had = self._heard.get(frm)
            if had is None or had[0] != d:
                self._heard[frm] = (d, h)
            elif h != had[1]:
                self._heard[frm] = (d, most(had[1], h))
        self._enqueue(lambda: None if self._foreign(frm) else self._node().on_message(frm, msg))  # again: what is queued before it may be a snapshot

    def _tell(self, to: NodeId, msg: Message) -> None:
        """Send msg, keeping the most this server has told `to` it holds."""
        h = heard_in(to, self.id, msg)
        if h is not None:
            told = self._told.setdefault(to, {})
            told[h.term] = most(told.get(h.term), h)
            if len(told) > TOLD_TERMS:
                first = min(told)
                del told[first]
                if first >= self._opened.term:  # what was heard up to that term can no longer be judged
                    self._opened = Heard(first + 1)
        if msg["type"] == "AppendEntriesReply" and to in self._takes_behind and self.transport.hears(to):
            msg = {**msg, "behind": round(self.behind_seconds() * 1000)}
            if to in self._takes_applied and self._would_skip():
                msg["applied"] = self.view().last_applied
        if to in self.addresses:
            self.transport.send(to, msg)
        elif self._say("address", to, None):  # a voter by change_config on a server that was told where it is; not a reason to stop
            log.error("server %s: server %s is in the cluster, and this server was not given its address: nothing is sent to it", self.id, to,
                      extra=fields("no_address", self.id, peer=to))

    def _set_timer(self, kind: TimerKind, ms: int) -> None:
        old = self._timers.pop(kind, None)
        if old is not None:
            old.cancel()
        gen = self._timer_gen.get(kind, 0) + 1
        self._timer_gen[kind] = gen
        assert self._loop is not None

        def fire() -> None:
            self._timers.pop(kind, None)
            self._enqueue(due)

        def due() -> None:
            if self._timer_gen.get(kind) != gen:
                return  # re-armed after it fired but before the inbox reached it: stale
            self.election_timeouts += kind == "election" and self._node().view().role != "leader"
            self._node().on_timer(kind)

        self._timers[kind] = self._loop.call_later(ms / 1000, fire)

    def _apply(self, index: int, entry: Optional[LogEntry]) -> None:
        if entry is not None:
            self._applied_term = entry["term"]
        cmd = entry["command"] if entry is not None else None
        out = Outcome()
        if cmd is not None and is_address_entry(cmd):
            where = cmd["address"]
            self._placed_at[where["server"]] = where
            self._placing_at = [(i, a) for i, a in self._placing_at if i > index]
        elif cmd is not None and not is_config_command(cmd):
            began = time.perf_counter()
            out = self.sessions.apply(_json_copy(cmd))  # a copy: the log's entry must not change
            took = time.perf_counter() - began
            self._apply_cost = took if self._apply_cost is None else self._apply_cost + (took - self._apply_cost) / APPLY_COSTS
        self._since_snapshot += 1
        self._set_snapshot_threshold()
        if self._applied_placing is not None:
            self._applied_placing[index] = (entry, out)
        for p in self._proposals.pop(index, []):
            if not p.fut.done():
                self._answer(p, index, entry, out)

    def _behind(self) -> bool:
        """Whether commands must wait to be placed, as this leader applies more slowly than it commits.
        A request's place among those in flight is free again once it times out, so nothing else
        would limit how far behind it falls. One that times out before it is placed never is."""
        node = self._node()
        if node.apply_pending() <= APPLY_BEHIND and node.unapplied() <= PLACED_MAX:
            return False
        return node.view().role == "leader"

    def behind_seconds(self) -> float:
        """About how long it will take this server to apply what it knows to be committed, at what entries took it of late."""
        return self.node.apply_pending() * (self._apply_cost or 0.0) if self.node is not None else 0.0

    def _far(self) -> float:
        """How many seconds more than another a server may have to apply without being too far behind it to lead."""
        return max(FAR_BEHIND, 2 * self.config.election_timeout_max_ms / 1000)

    def _lags(self, id: NodeId) -> Optional[float]:
        """For how long server `id` says it has to apply, if it is too far behind this server to lead. None: not so, or not known, as of
        one that is not connected."""
        behind = self._peers_behind.get(id, 0.0)
        return behind if behind > self.behind_seconds() + self._far() and self.transport.hears(id) else None

    def _give_way(self) -> None:
        """A leader answers no command until it has applied all that came before, and what a server holds says nothing of what it has
        applied: so one that is far behind can be elected, and nothing is answered for as long as it takes to catch up. So it asks
        another to lead, that has at most half as much to apply, and far less (_far). Not once it has applied what it held when it was
        elected: from then on it answers, and places no more than it can apply (_behind). And not in its first two heartbeats, as the
        others' last word may be of before. A server that it is catching up is given up for it, as it could not be made a voter before
        all that either."""
        v, now = self._node().view(), self.now()
        if v.role != "leader":
            self._elected_at = None
            return
        if self._elected_at is None:
            self._elected_at = v.last_log_index, now
            self._peers_behind.clear()  # said when it last led
            self._asks_again, self._asks_after = 0.0, 2 * self.config.election_timeout_max_ms / 1000
        behind, (last, at) = self.behind_seconds(), self._elected_at
        if (v.last_applied >= last or v.transfer_target is not None
                or now < max(at + 2 * self.config.heartbeat_interval_ms / 1000, self._asks_again)):
            return
        most = min(behind / 2, behind - self._far())
        to = self._successor({i for i, b in self._peers_behind.items() if b <= most})
        if to is not None and self._node().transfer_leadership(to):
            self._asks_again = now + self._asks_after
            self._asks_after *= 2
            self._events.gives_way(to, behind)

    def _would_skip(self) -> bool:
        """Whether this server has so much to apply that it is better off with the leader's snapshot. In seconds, and against what the
        state machine takes to restore one here: with a state that is large and commands that are cheap it is the restore that is slow."""
        return self.behind_seconds() > max(SKIP_FROM, SKIP_RESTORES * self._restore_took)

    def _offer_snapshots(self) -> None:
        """Send a server that is far behind the leader's snapshot, though it holds the entries: one that applies more slowly than they
        come would keep them all, for as long as they come. Only one that covers half of what it has to apply; so each of the leader's
        snapshots goes to it once, unless another leads meanwhile, and the leader takes one when its log has grown to several times that
        size (snapshot_expansion): what is sent for this is a part of what is sent anyway. And only while the leader could do without
        that server: a piece is long, and what it answers to a heartbeat waits behind it, for longer than a leader that hears of no
        majority goes on. With a server down, that one would have to take the snapshot and keep the leader both."""
        if not self._skippers:
            return
        node, now = self._node(), self.now()
        v = node.view()
        if v.role != "leader":
            self._skippers.clear()
            return
        window = self.config.election_timeout_min_ms / 1000
        heard = {i for i in v.voters if i == self.id or now - self.heard_at.get(i, float("-inf")) < window}
        for peer, applied in self._skippers.items():
            if 2 * len(heard - {peer}) <= len(v.voters):
                node.withdraw_offer(peer)
            elif (now >= self._offer_again.get(peer, 0.0) and 2 * (v.snapshot_index - applied) >= v.commit_index - applied and self.transport.hears(peer)):
                index = node.offer_snapshot(peer)
                if index:
                    self._offer_again[peer] = now + OFFER_EVERY
                    if self._offered.get(peer) != index:  # else a piece again
                        self._offered[peer] = index
                        self._events.offers(peer, index, applied)

    def _asks_no_more(self, peer: NodeId) -> None:
        if self._skippers.pop(peer, None) is not None:
            self._node().withdraw_offer(peer)

    def _apply_pause(self) -> bool:
        """Whether the node is to stop before the next committed entry: once this turn of the loop
        has applied for APPLY_SLICE. _pump has it go on in the next."""
        now = time.monotonic()
        if self._apply_until is None:
            self._apply_until = now + (APPLY_LONG if self._node().apply_pending() > APPLY_BEHIND else APPLY_SLICE)
            return False
        return now >= self._apply_until

    def _answer(self, p: _Proposal, index: int, entry: Optional[LogEntry], out: Outcome) -> None:
        """Answer a proposal placed at `index`, where `entry` was applied with outcome `out`."""
        if entry is None or entry["term"] != p.term:
            self._after_sync(p.fut, exc=ProposalLost(f"index {index} went to {'no entry' if entry is None else 'an entry of term ' + str(entry['term'])}"))
        elif out.error is None:
            self._after_sync(p.fut, _json_copy(out.result) if p.copy else out.result)
        elif p.local and out.exc is not None:
            self._after_sync(p.fut, exc=_for_caller(out.exc, CommandFailed))
        else:
            self._after_sync(p.fut, exc=BY_KIND.get(out.error[0], CommandFailed)(out.error[1]))

    def _snapshot(self) -> Any:
        """The state for a snapshot, or NO_SNAPSHOT if the state machine cannot give it, or gives what cannot be written. That stops
        nobody: every server would find the same, and again after a restart, so one bad command would end the cluster. What is lost is
        that the log is not cut. Tried again only after a while, as it holds the event loop."""
        if self.snapshot_failure is not None and not self._snapshot_asked and self.now() < self._snapshot_again:
            return NO_SNAPSHOT
        if not self._snapshot_asked and self.snapshot_failure is None and (self._not_its_turn() or self._another_first()):
            return NO_SNAPSHOT
        self._handing_over, self._turn_asked = None, -math.inf
        self._say_it_goes()
        began = time.monotonic()
        try:
            snap = self.sessions.snapshot()
            if self._placed_at:
                snap["addresses"] = [a for _, a in sorted(self._placed_at.items())]
            if self._origin is not None:
                snap["origin"] = self._origin
            data = encode_snapshot(snap)
        except ENDS_PROGRAM:
            raise
        except BaseException as e:
            self.snapshot_failure = error_text(e)[:300]
            self._snapshot_again = self.now() + SNAPSHOT_AGAIN
            self._events.snapshot_failed(self.snapshot_failure)
            return NO_SNAPSHOT
        # The node keeps the end of the log that it is about to cut, for a server that lacks only that: about as many bytes as
        # the snapshot has, past which the snapshot is the less to send, and no more than the log had in memory until now.
        share = min(1.0, len(data.json) / max(1, self.storage.log_bytes))
        self.config.trailing_entries = math.ceil(self._since_snapshot * share)
        self._since_snapshot = 0
        self.snapshot_failure = None
        self._snapshot_took = time.monotonic() - began
        self._snapshot_share = _random.uniform(SNAPSHOT_SPREAD, 1.0) if self._snapshot_slow() else 1.0
        return data

    def _snapshot_slow(self) -> bool:
        """Whether a snapshot is likely to hold the event loop for long enough that a leader could lose its office, or the disk for longer
        than an election timeout: no write is answered until the leader's own disk has it, so writes would wait for as long. Not if a
        change of leader, which waits for syncs too, would have them wait no less."""
        disk = self.storage.checkpoint_took or 0.0
        return self._snapshot_holds() or disk > max(self.config.election_timeout_min_ms / 1000, HAND_OVER_SYNCS * self.storage.sync_usual)

    def _snapshot_holds(self) -> bool:
        """The first of the two."""
        took = self._snapshot_took if self._snapshot_took is not None else self.storage.checkpoint_bytes / SNAPSHOT_RATE
        return took > (self.config.election_timeout_min_ms - self.config.heartbeat_interval_ms) / 2000

    def _log_overlong(self) -> bool:
        """Whether twice as much was logged since the last snapshot as makes one due."""
        return self._since_snapshot >= 2 * self.min_snapshot_threshold and (
            self.snapshot_expansion is None or self.storage.log_bytes >= 2 * self.snapshot_expansion * self.storage.checkpoint_bytes)

    def _needed(self, wait: float) -> bool:
        """Whether the others are no majority without this leader: those heard from in the last `wait` seconds, or all if it has led for no
        longer. One whose disk is at work as a leader is elected says nothing to it, not even a copy, until its new term is on that disk."""
        voters, now, since = self._node().view().voters, self.now(), self._leads_since or 0.0
        return 2 * sum(now - max(self.heard_at.get(i, 0.0), since) < wait for i in voters if i != self.id) <= len(voters)

    def _log_full(self, share: float = 1.0) -> bool:
        """Whether the log has all the bytes that snapshot_expansion allows, or this share of them."""
        return self.snapshot_expansion is None or self.storage.log_bytes >= share * self.snapshot_expansion * self.storage.checkpoint_bytes

    def _can_spare(self, id: NodeId) -> bool:
        """Whether writes go on if server `id` takes a snapshot now: this leader and those that hold all that was committed a heartbeat or two
        ago are a majority without it. Not one that was not heard of late, nor one that was given a turn and may still be at its snapshot."""
        node, now, config = self._node(), self.now(), self.config
        held, (_, committed) = node.progress(), self._committed_at[0]

        def there(i: NodeId) -> bool:
            at, last = self._turns.get(i, (-math.inf, 0))
            return (held.get(i, 0) >= committed and now - self.heard_at.get(i, -math.inf) < config.election_timeout_min_ms / 1000
                    and now - at >= (TURN_HEARTBEATS * config.heartbeat_interval_ms / 1000 if held.get(i, 0) > last else TURN_MOST))

        voters = node.view().voters
        return 2 * sum(i != id and (i == self.id or there(i)) for i in voters) > len(voters)

    def _own_is_due(self) -> bool:
        """Whether this leader's own snapshot is due and it could have another lead first, if it can be spared: then it gives no turn, even to one
        that could be spared, or its log would be full before it has had one itself. Not in its first election timeout, in which it has no other lead (_another_first): the one that led before has just
        made way for its own."""
        led = self.now() - self._leads_since if self._leads_since is not None else 0.0
        return led >= self.config.election_timeout_max_ms / 1000 and self.snapshot_failure is None and self._snapshot_slow() and self._log_full(SNAPSHOT_SPREAD) and self._since_snapshot >= self.min_snapshot_threshold > 0

    def _sees_who_is_at_it(self) -> bool:
        """Whether this leader put off its snapshot for as long as it could not be spared, and the others ask it for theirs. Not with a full log,
        which is not put off for that."""
        return not self._log_full() and all(i == self.id or self._gives_turns(i) for i in self._node().view().voters)

    def _not_its_turn(self) -> bool:
        """Whether to put off a slow snapshot that is due, as writes would wait for it: two servers of three at theirs, or still writing what came
        meanwhile, commit nothing. A leader sees that for itself, and any other asks it, as entries are applied and once a heartbeat at most. No
        longer than until the log is full."""
        if self._has_turn or self._log_full() or not self._snapshot_slow():
            return False
        v, now = self._node().view(), self.now()
        if v.role == "leader":
            return self._handing_over is None and not self._can_spare(self.id)
        if v.leader_id is None or not self._gives_turns(v.leader_id):
            return False
        if now - self._turn_asked >= self.config.heartbeat_interval_ms / 1000:
            self._turn_asked = now
            self.transport.send(v.leader_id, {"type": "SnapshotTurn", "given": False})
        return True

    def _say_it_goes(self) -> None:
        """Tell the leader of a slow snapshot that is taken without a turn, as with a full log: or it might give another one meanwhile."""
        leader = self._node().view().leader_id if self._snapshot_slow() and not self._has_turn else None
        if leader is not None and leader != self.id and self._gives_turns(leader):
            self.transport.send(leader, {"type": "SnapshotTurn", "given": True})

    def _take_turn(self) -> None:
        """The leader gave this server a turn: unless it leads itself by now, or took its snapshot without, or the answer is an old one."""
        if self._node().view().role == "leader" or self.now() - self._turn_asked > self.config.election_timeout_min_ms / 1000:
            return
        self._has_turn = True
        try:
            self._node().take_snapshot()
        finally:
            self._has_turn = False

    def _another_first(self) -> bool:
        """Whether to put off a snapshot that is due, as this server leads and it would be slow: no write is answered while a leader
        takes one, and with a follower that does, they go on. So another server is asked to lead first, once; if none does in time, or
        there is none to ask, the snapshot is taken as it is; so it is if only the disk is slow and writes would wait for this server's all the
        same, with another leading. The one that led before is likely to be taking its own just now, so a new leader leaves it the time to; but
        for a slow disk, which may be well again, only until the log is overlong; and not if it can see that nobody is at one."""
        if not self._snapshot_slow() or self._node().view().role != "leader":
            return False
        v, now, patience = self._node().view(), self.now(), self.config.election_timeout_max_ms / 1000
        if self._handing_over is None:
            if v.transfer_target is None and (v.catch_up is not None or self._successor() is None):
                return False
            if self._leads_since is None:
                self._leads_since = now
            disk = 0.0 if self._log_overlong() else self.storage.checkpoint_took or 0.0
            wait = max(patience, 2 * ((self._snapshot_took or 0) + disk))
            if not self._snapshot_holds() and self._needed(wait):
                return False
            if now - self._leads_since < (patience if self._sees_who_is_at_it() else wait):
                return True
            self._handing_over, self._asked_to_lead = now + 2 * patience, False
        if now >= self._handing_over:
            return False
        if not self._asked_to_lead and v.transfer_target is None:
            self._enqueue(self._hand_over)  # not from here: the node is applying entries
        return True

    def _successor(self, among: Optional[set[NodeId]] = None) -> Optional[NodeId]:
        """The voter that is likely to lead soonest, if this leader hands over: the one that holds the most, of those heard from at about
        the time of the last that was heard. Not of now: while a slow command holds the event loop nobody is heard. And none that has far
        more to apply than this server, or that is not `among` those given."""
        node = self._node()
        held, recent = node.progress(), 2 * self.config.heartbeat_interval_ms / 1000
        heard = {i: self.heard_at[i] for i in node.view().voters if i != self.id and i in self.heard_at}
        near = [i for i, at in heard.items() if max(heard.values()) - at <= recent and (self._lags(i) is None if among is None else i in among)]
        return max(near, key=lambda i: held.get(i, 0), default=None)

    def _hand_over(self) -> None:
        to = self._successor()
        if to is not None and self._handing_over is not None and not self._asked_to_lead and self._node().transfer_leadership(to):
            self._asked_to_lead = True
            self._events.handing_over(to)

    def _handed_over(self) -> None:
        """Another leads: the snapshot that waited for that is taken now, once that one gives this server a turn, or this server might lead again before it is."""
        if self._handing_over is not None and self._node().view().role != "leader":
            self._handing_over = None
            self._node().take_snapshot()

    def _restore(self, snap: Snapshot) -> None:
        if type(snap["data"]) is Encoded:  # the one it was started with
            snap, self._started_with = {**snap, "data": self._started_with}, None
        began = time.perf_counter()
        self.sessions.restore(snap["data"])  # its own from here on: the node and the storage keep the text alone
        self._restore_took = time.perf_counter() - began
        self._addresses_restored(snap)
        self._since_snapshot, self._turn_asked = 0, -math.inf
        self.snapshot_failure = None
        self._applied_term = snap["lastIncludedTerm"]
        self._events.restored = snap["lastIncludedIndex"]
        for index in [i for i in self._proposals if i <= snap["lastIncludedIndex"]]:
            for p in self._proposals.pop(index):
                if not p.fut.done():
                    p.fut.set_exception(OutcomeUnknown(f"index {index} arrived inside a snapshot"))

    def _set_snapshot_threshold(self) -> None:
        """After an entry is applied: snapshot (at the node's next check) once the log's bytes reach
        snapshot_expansion times the checkpoint's, and not before."""
        if self.snapshot_expansion is None or self.min_snapshot_threshold <= 0:
            return
        if self._snapshot_share == 1.0 and self._snapshot_slow():  # the disk had not done the last one when that was taken
            self._snapshot_share = _random.uniform(SNAPSHOT_SPREAD, 1.0)
        if self._log_full(self._snapshot_share) or self._snapshot_share < 1.0 and self._log_full(SNAPSHOT_SPREAD) and self._turns_given():
            self.config.snapshot_threshold = max(self.min_snapshot_threshold, self._since_snapshot)
        else:
            self.config.snapshot_threshold = sys.maxsize

    def _turns_given(self) -> bool:
        v = self._node().view()
        return v.role == "leader" or v.leader_id is not None and self._gives_turns(v.leader_id)

    def _gives_turns(self, id: NodeId) -> bool:
        """Whether server `id` knows of turns. Not if it is not connected: what is sent would wait for the next connection, and that may be to an older version on its directory."""
        return id in self._takes_turns and self.transport.hears(id)

    def _read_ready(self, token: int) -> None:
        r = self._reads.pop(token, None)
        if r is None or r.fut.done():
            return
        assert self._loop is not None
        self._ready.append(r)
        if not self._answering:  # not at once: many are made ready in one go, one after another
            self._answering = True
            self._loop.call_soon(self._answer_reads)

    def _answer_reads(self) -> None:
        """Work out the queries whose state is here: for READ_SLICE at most, and the rest in the
        loop's next turns. All at once, those one client can have in flight kept the loop from
        everything else long enough to depose the leader, with values of 500 KB. Later is as good:
        the state only goes forward, and the caller is still waiting (DECISIONS.md, "Fuzzing the
        client protocol")."""
        if not self._running:
            return  # failed: the state may be half changed. stop() tells those who wait
        assert self._loop is not None
        end = time.monotonic() + READ_SLICE
        try:
            while self._ready:
                r = self._ready.popleft()
                if not r.fut.done():
                    try:
                        # On the state as it is now, answered once every sync it may rest on is done.
                        self._after_sync(r.fut, r.query(self.state_machine))
                    except ENDS_PROGRAM:
                        raise
                    except BaseException as e:
                        self._after_sync(r.fut, exc=_for_caller(e, QueryFailed))
                if time.monotonic() >= end:
                    break
            self._sync_for_held()
        except Exception as e:
            self._fail(e)
        finally:  # a query can end this with a SystemExit: if the program goes on all the same, its own read alone is lost
            self._answering = bool(self._ready)
            if self._answering:
                self._loop.call_soon(self._answer_reads)

    def _read_refused(self, token: int) -> None:
        # NotLeader rather than ReadAborted: a client retries ReadAborted on the same server, which a
        # server removed from the configuration would refuse forever; NotLeader names the leader.
        r = self._reads.pop(token, None)
        if r is not None and not r.fut.done():
            r.fut.set_exception(self._not_leader())

    # --- Syncs off the event loop ---------------------------------------------------
    #
    # The node calls sync() and then acts as if the disk had it: it sends messages that promise
    # it (a vote, an AppendEntries reply, a leader's commit index) and applies entries it counted
    # itself in committing. A sync waits for the disk, 5 ms or so with F_FULLFSYNC and much longer
    # under load, and on the event loop nothing else moves meanwhile, not even heartbeats. So the
    # wait runs on a thread, and the node's effects that anyone outside this process could see
    # (messages sent, answers to clients) are held until every sync asked for before them is done.
    # From outside, that is the same as the node having waited. Applying to the state machine is
    # not held, since snapshot() must see every entry applied; what was applied is seen only
    # through an answer or a snapshot sent, and both wait for the syncs they rest on. One sync runs
    # at a time; the next covers every request made meanwhile.
    #
    # Except a leader's AppendEntries, InstallSnapshot and TimeoutNow, which go at once once their
    # term is on the disk: a leader may send entries before its own disk has them (dissertation
    # section 10.2.1). Its term usually is: with other voters it cannot win before its vote
    # requests, which are held, went out. A single voter wins at once, before the sync of its
    # term: a learner sent entries of a term the leader could forget would keep them when a
    # restarted leader writes others in the same term. A single F_FULLFSYNC took up to 613 ms here with
    # three servers flushing one SSD, and heartbeats held behind it started elections. What an
    # AppendEntries must not do early is announce a commit that counted the leader's unsynced log:
    # its leaderCommit is cut to the latest commit index every finished sync covers. A snapshot
    # cannot be cut: its receiver takes all of it as committed, so one reaching past that index is
    # held until the syncs are done. Sent at once, a learner kept a write that a power cut took
    # from the leader, and the two applied different histories.
    #
    # A follower's AppendEntriesReply held this way sends a copy at once that promises only what
    # its disk has (_Host._send_reply): otherwise a leader whose followers were both syncing heard
    # from neither for its check-quorum window, and stepped down.

    def _persisted(self, record: PersistRecord) -> None:
        self._dirty = True
        if "termVote" in record:
            self._terms.append((self._sync_asked + 1, record["termVote"]["currentTerm"]))
        if "log" in record and self.node is not None:
            self._addresses_logged(record["log"]["from"], record["log"]["entries"])

    def _request_sync(self) -> None:
        if self._sync_asked == self._sync_done:
            # Every sync asked for is done, so the commit index as it stands rests on none pending.
            # (A leader's node asks before it counts anything this sync covers. A follower's commit
            # index came from a capped leaderCommit or a held snapshot: on a majority's disks.)
            self._safe_commit = self._node().view().commit_index
        self._sync_asked += 1
        self._dirty = False
        if self._disk is None:
            self.storage.sync()
            self._release(self._sync_asked)
            return
        if not self._sync_running:
            self._start_sync()

    def _disk_hung(self) -> bool:
        """The sync now running has run past copy_limit: this server no longer keeps a leader in office, itself or another, whether the disk has
        hung or is slow: others may go on without it."""
        assert self._loop is not None
        return (self.copy_limit is not None and self._sync_running
                and self._loop.time() - self._sync_started > self.copy_limit)

    def disk_silent(self, now: float) -> float:
        """For how long the sync now running has waited with nothing done by the disk: a snapshot that takes long is written a
        part at a time, but for a leader's. Past copy_limit, or 5 s without one, it is taken to have hung. On a leader, for how long the sync has
        run: past copy_limit it gives way, whatever the disk does."""
        if not self._sync_running:
            return 0.0
        leads = self.node is not None and self.node.view().role == "leader"
        return now - (self._sync_started if leads else max(self._sync_started, self._disk_did))

    def _say_work(self, to: NodeId) -> None:
        """Tell a leader that this server's disk is at work, as the answer waits for that: if it is adding this server, it gives it up after ten
        election timeouts, though all is well. It promises nothing, so it may go before the term is on the disk, when no copy can. Said also by
        voters, which cannot tell that they are none any more. Not for a sync shorter than an election timeout, which costs nothing, nor once the
        disk is taken to have hung: when it has finished nothing for copy_limit."""
        assert self._loop is not None
        now, often = self._loop.time(), self.config.election_timeout_min_ms / 1000
        if (to in self._takes_work and self._sync_running and now - self._sync_started >= often and now - max(self._sync_started, self._disk_did) <= self._hung_after()
                and now - self._said_work >= often / 2 and self.transport.hears(to)):
            self._said_work = now
            self.transport.send(to, {"type": "AtWork"})

    def _hung_after(self) -> float:
        return HUNG if self.copy_limit is None else self.copy_limit

    @contextlib.contextmanager
    def _saying_work(self, to: NodeId) -> Iterator[None]:
        """The same, while a peer is taken on: its id, and those of others before it, go to the disk before anything from it is read, so there is no answer
        that would wait. A leader that was just told where this server is (add_server) is one of them."""
        loop = self._loop
        assert loop is not None
        often = self.config.election_timeout_min_ms / 1000
        had, since = len(self.storage.peers), loop.time()
        timer: asyncio.TimerHandle

        def say() -> None:
            nonlocal had, since, timer
            if len(self.storage.peers) != had:
                had, since = len(self.storage.peers), loop.time()
            if self._running and loop.time() - since <= self._hung_after():
                self.transport.send(to, {"type": "AtWork"})
            timer = loop.call_later(often / 2, say)

        timer = loop.call_later(often, say)
        try:
            yield
        finally:
            timer.cancel()

    def _on_disk(self, op: Callable[[], None]) -> "concurrent.futures.Future[None]":
        """Have the disk's thread do this, and note when it has."""
        disk, did = self._disk, self._did_work
        assert disk is not None

        def do() -> None:
            op()
            did()

        return disk.submit(do)

    def _did_work(self) -> None:
        """The disk has done something: called on its thread."""
        assert self._loop is not None
        self._disk_did = self._loop.time()

    def _start_sync(self) -> None:
        assert self._loop is not None
        loop = self._loop
        upto = self._sync_asked
        f = self.storage.sync()  # queued behind every write handed over before it

        def done(f: "concurrent.futures.Future[None]") -> None:
            try:
                loop.call_soon_threadsafe(self._synced, f, upto)
            except RuntimeError:
                pass  # the loop has closed: the server is long stopped

        self._sync_running = True
        self._sync_started = loop.time()
        f.add_done_callback(done)

    def _synced(self, f: "concurrent.futures.Future[None]", upto: int) -> None:
        self._sync_running = False
        if not self._running:
            return
        try:
            f.result()
            self._events.synced(self._sync_started)
            self._release(upto)
            if self._sync_asked > self._sync_done:
                self._start_sync()
        except Exception as e:
            self._fail(e)

    def _release(self, upto: int) -> None:
        """Syncs up to number upto are done: what rested on them may happen now, in order."""
        self._sync_done = upto
        while self._commits and self._commits[0][0] <= upto:
            self._safe_commit = self._commits.popleft()[1]
        while self._terms and self._terms[0][0] <= upto:
            self._durable_term = self._terms.popleft()[1]
        while self._held and self._held[0][0] <= upto:
            self._held.popleft()[1]()

    def _hold(self, effect: Callable[[], None]) -> None:
        """Do effect now if nothing it may rest on is still to reach the disk, else once it has, in order."""
        upto = self._sync_asked + 1 if self._dirty else self._sync_asked
        if not self._held and upto <= self._sync_done:
            effect()
            return
        self._held.append((upto, effect))
        self.held_max = max(self.held_max, len(self._held))

    def _after_sync(self, fut: "asyncio.Future[Any]", result: Any = None, exc: Optional[BaseException] = None) -> None:
        def settle() -> None:
            if fut.done():
                return
            if exc is not None:
                fut.set_exception(exc)
            else:
                fut.set_result(result)

        self._hold(settle)

    def _transport_error(self, what: str) -> None:
        log.debug("server %s: %s", self.id, what)

    async def _check_hello(self, peer: NodeId, hello: dict[str, Any]) -> Optional[str]:
        """The transport's check_peer. First, a peer of another cluster is refused: before its voters
        are compared, or a stray server could stop this one, and before its directory's id is
        recorded, or the server that belongs at that id could not come after it. Then, while this
        server is on its initial voters, a peer whose initial voters differ is refused and stops it
        (VotersMismatch); then this server stops if the peer has heard it hold more than it does
        (OldDirectory); then a peer whose data directory changed is refused (_check_peer)."""
        self.other_versions.pop(peer, None)  # the transport refuses another version before this
        self._unsay("version", peer)
        why = self._check_cluster(peer, hello.get("cluster"))
        if why is not None:
            return why
        voters = hello.get("voters")
        mine = self.transport.voters
        if (voters is not None and mine is not None and sorted(voters) != mine and self.node is not None
                and self.node.on_initial_voters()):
            theirs = sorted(voters)
            if disjoint_majorities(theirs, mine) and peer in self.addresses and peer not in {*self._given, *self.node.view().voters}:
                # Nobody told this server of it but an administrator's add: a mistake there is not to stop this cluster.
                why = (f"refused server {peer}: its initial voters are {theirs}, and this server's are {mine}, so it could elect a leader of its own. "
                       "initial_voters must be the same on every server: start it again, on a directory made afresh, with this cluster's")
                self._strangers[peer] = why
                self.mismatched_voters[peer] = theirs
                if self._say("voters", peer, theirs):
                    log.error("server %s: %s", self.id, why, extra=fields("peer_refused", self.id, peer=peer, why="voters", theirs=theirs))
                return Refusal(why, f"its initial voters are {theirs}, not {mine}, so it could elect a leader of its own. Start it again with those, on a directory made afresh")
            if disjoint_majorities(theirs, mine):
                why = (f"refused server {peer}: its initial voters are {theirs}, and this server's are {mine}, so a "
                       "majority of each can be found with no server in common, and each could elect a leader in "
                       "the same term. initial_voters must be the same on every server. This server stops; correct "
                       "the misconfigured servers and start them again, on directories made afresh if they had taken any entries")
                self.mismatched_voters[peer] = theirs
                if self.failure is None and self._running:
                    self._fail(VotersMismatch(why))
                return Refusal(why, f"its initial voters are {theirs}, and this server's are {mine}. initial_voters must be the same on every server")
            self.mismatched_voters[peer] = theirs
            if self._say("voters", peer, theirs):  # every majority of the two overlaps: taken
                log.warning("server %s: server %s's initial voters are %s, and this server's are %s. Every majority "
                            "of the one shares a server with every majority of the other, so this is taken, but "
                            "initial_voters must be the same on every server", self.id, peer, theirs, mine,
                            extra=fields("voters_differ", self.id, peer=peer, theirs=theirs, mine=mine))
        self._unjudged[peer] = hello
        why = self._check_origin(peer, hello) or self._check_addressed(peer, hello)
        if why is not None:
            return why
        if voters is not None and self.storage.first_voters is not None and disjoint_majorities(voters, self.storage.first_voters):
            # This server's cluster began from a backup, so it is not on its initial voters. One that could elect a leader of
            # its own, on an empty log, is not to have a word with it.
            why = (f"refused server {peer}: its initial voters are {sorted(voters)}, and it could elect a leader of its own. This cluster was made from a backup: "
                   f"start that server with RaftConfig(initial_voters={self.storage.first_voters}), on a directory made afresh")
            if self._say("voters", peer, sorted(voters)):
                log.error("server %s: %s", self.id, why, extra=fields("peer_refused", self.id, peer=peer, why="voters", theirs=sorted(voters)))
            return Refusal(why, f"it could elect a leader of its own. This cluster was made from a backup: start it with initial_voters={self.storage.first_voters}, on a directory made afresh")
        why = self._check_heard(peer, hello.get("heard")) or self._check_heard(peer, hello.get("since"))
        if why is not None:
            return why
        with self._saying_work(peer) if _takes(hello, "work") and peer not in self.storage.peers else contextlib.nullcontext():
            why = await self._check_peer(peer, hello.get("dir"))
        if why is None:
            self._strangers.pop(peer, None)
            if _takes_addresses(hello):
                self.takes_addresses.add(peer)
            if _takes(hello, "behind"):
                self._takes_behind.add(peer)
            else:
                self._takes_behind.discard(peer)
                self._peers_behind.pop(peer, None)
            (self._takes_turns.add if _takes(hello, "turns") else self._takes_turns.discard)(peer)
            if _takes(hello, "work"):
                self._takes_work.add(peer)
            else:
                self._takes_work.discard(peer)
            if _takes(hello, "applied"):
                self._takes_applied.add(peer)
            else:
                self._takes_applied.discard(peer)
                self._asks_no_more(peer)
        boot = hello.get("boot")
        if why is None and type(boot) is int and self._boots.get(peer) != boot:
            # A new run of the peer, maybe on a copy: what was heard of the runs before is what it is
            # told first, until it starts again. Its own messages, of a later term, would otherwise
            # replace that before this server's hello to it is made (_heard_of).
            self._boots[peer] = boot
            self._claims[peer] = self._heard.get(peer)
        return why

    def _holds_of(self) -> Optional[str]:
        """The transport's origin_of."""
        if self._origin is not None:
            return self._origin
        return "" if self.node is not None and self.node.view().last_log_index > 0 else None

    def _foreign(self, peer: NodeId) -> bool:
        """Whether a peer that was taken holds another cluster's entries, as is found once this server holds some itself."""
        hello = self._unjudged.get(peer)
        if hello is None or self._holds_of() is None:
            return False
        if self._check_origin(peer, hello) is not None:
            return True
        del self._unjudged[peer]
        return False

    def _check_origin(self, peer: NodeId, hello: dict[str, Any]) -> Optional[str]:
        """Refuse a peer that holds another cluster's entries, where either cluster was made from a backup (raft_kv.backup). Two logs of
        one cluster agree up to where an index and term agree; of two clusters they need not, and a restored one's begin where any
        other's may have come: a server's own entries were taken for the backup's, silently, and it led with them. One that holds nothing yet may join."""
        mine, theirs = self._origin, hello.get("origin")
        takes = hello.get("takes")
        if mine is None:
            if not theirs or self._holds_of() is None:
                return None
            why = "it is of a cluster made from a backup, and this server holds entries of another"
        elif theirs == mine:
            return None
        elif theirs is None:
            if type(takes) is list and "origin" in takes:
                return None
            why = "this cluster was made from a backup, and it runs an older version, which cannot be in one"
        else:
            why = ("this cluster was made from a backup, and it holds entries of another, made from one too. A backup is restored for one server alone"
                   if theirs else "this cluster was made from a backup, and it holds entries of another")
        if theirs is not None:
            why += ". Whichever of the two is to join the other starts on a directory made afresh (python -m raft_kv init), and is then added"
        told, why = why, f"refused server {peer}: {why}"
        self._strangers[peer] = why
        if self._say("origin", peer, why):
            log.error("server %s: %s", self.id, why, extra=fields("peer_refused", self.id, peer=peer, why="origin"))
        return Refusal(why, told)

    def _check_addressed(self, peer: NodeId, hello: dict[str, Any]) -> Optional[str]:
        """Refuse a peer that does not take addresses while the log holds some: one put back to an older version, after they came or
        while it was down. It would take the entries, and lack the addresses from its next snapshot on, for good. Nor is it sent any (_held_from)."""
        if _takes_addresses(hello):
            return None
        self.takes_addresses.discard(peer)
        if not self._addressed():
            return None
        why = (f"refused server {peer}: it runs an older version, which would lose the addresses that the log holds (add --at). "
               "Start it with this server's version, or a later one")
        self._strangers[peer] = why
        if self._say("addressed", peer, why):
            log.error("server %s: %s", self.id, why, extra=fields("peer_refused", self.id, peer=peer, why="addresses"))
        return Refusal(why, "it runs an older version, which would lose the addresses that the log holds. Start it with this server's version, or a later one")

    def _held_from(self, peer: NodeId) -> bool:
        """The transport's holds: whether what there is to send to a peer waits. Once the log holds addresses, until the peer's run of now has
        said that it takes them: what was meant for the run before, waiting, would else reach an older version before its hello is here."""
        return bool(self._placed_at or self._placing_at) and not (peer in self.takes_addresses and self.transport.hears(peer))

    def _check_heard(self, peer: NodeId, heard: Optional[dict[str, Any]]) -> Optional[str]:
        """Stop this server if `peer` has heard its directory hold more than it did when it was opened, or
        has said since: it is an older copy (raft_kv.heard), and could vote again in a term it voted
        in, or help elect a leader without entries it confirmed. What a peer heard counts only from this directory, by its id. The
        hello comes before anything else on its connection, so nothing `peer` asks of an older copy
        is answered."""
        if heard is None or heard["dir"] != self.storage.dir_id:
            return None
        less = lost(Heard(heard["term"], heard["last"], heard.get("vote")), self._opened, self._told.get(peer, {}).get(heard["term"]))
        if less is None:
            return None
        why = (f"this data directory ({self.storage.path}) is an older copy of server {self.id}'s, a restored backup say. "
               f"Server {peer} heard from it since: {less}. It has forgotten votes or entries it gave its word for, and "
               "with it a majority could lose a confirmed write")
        if self.failure is None and self._running:
            self._fail(OldDirectory(f"{why}. This server stops, and does not start on this directory again. {OLD_REMEDY}"))
            assert self._peer_pool is not None
            w = self._peer_pool.submit(self.storage.mark_old, f"server {peer} heard from it since: {less}")
            self._peer_writes.add(w)  # stop() waits for it
            w.add_done_callback(self._marked)
        return why

    def _marked(self, w: "concurrent.futures.Future[None]") -> None:
        self._peer_writes.discard(w)
        if w.exception() is not None:
            log.error("server %s: could not mark %s as an older copy, so it would start again: %s", self.id, self.storage.path, w.exception(),
                      extra=fields("directory_unmarked", self.id, why=str(w.exception())))

    def _heard_of(self, peer: NodeId) -> list[dict[str, Any]]:
        """The transport's heard_of: what this server heard `peer` hold, and of which directory. First what
        the runs before the one it knows of said, which that run's own words, of a later term, would
        replace; then all it has heard, if that is more. The run it dials may be one it has not heard start
        yet: told only the first, a copy whose own hello was late was taken, and answered."""
        had = [h for h in (self._claims.get(peer), self._heard.get(peer)) if h is not None]
        return [{"dir": d, **h._asdict()} for d, h in had[:1] + [h for h in had[1:] if h != had[0]]]

    def _keep_heard(self) -> None:
        """Every HEARD_EVERY seconds, what was heard goes to the disk if it has changed: a peer can come
        back on an older copy after this server too has restarted."""
        assert self._loop is not None
        self._heard_timer = self._loop.call_later(HEARD_EVERY, self._keep_heard)
        self._write_heard()

    def _write_heard(self, last: bool = False) -> None:
        if self._heard == self.storage.heard or self._peer_pool is None:
            return
        if self._heard_write is not None and not self._heard_write.done() and not last:
            return  # still at the one before, on a slow disk
        self._heard_write = w = self._peer_pool.submit(self.storage.remember_heard, dict(self._heard))
        w.add_done_callback(self._wrote_heard)

    def _wrote_heard(self, w: "concurrent.futures.Future[None]") -> None:
        e = w.exception()
        if e is not None and not self._heard_failing:
            log.warning("server %s: could not record what its peers hold, so after a restart it could not tell one that it is on "
                        "an older copy of its directory: %s. Tried again every %g s", self.id, e, HEARD_EVERY,
                        extra=fields("heard_unrecorded", self.id, why=str(e)))
        self._heard_failing = e is not None

    def _say(self, about: str, peer: Optional[NodeId], what: Any) -> bool:
        """Whether to log now that `peer` named `what`: not what was logged last, unless it has been
        right since (_unsay), and no sooner than PEER_LOG_EVERY after that."""
        last, at = self._said.get((about, peer), ((), float("-inf")))
        assert self._loop is not None
        now = self._loop.time()
        if last == (what,) or now - at < PEER_LOG_EVERY:
            return False
        self._said[about, peer] = ((what,), now)
        return True

    def _unsay(self, about: str, peer: Optional[NodeId]) -> None:
        last, at = self._said.get((about, peer), ((), 0.0))
        if last:
            self._said[about, peer] = ((), at)

    def _other_version(self, peer: Optional[NodeId], version: int, address: Any) -> None:
        """The transport's on_version: say why a peer or a client was refused. This server hears
        nothing from such a peer, and refused in silence it would only look like a quiet one."""
        if peer is None:
            self._unsay("version", None)  # each may be another client: only the time counts
            if self._say("version", None, version):
                log.warning("server %s: refused a client at %s: it speaks protocol version %s, and this server version "
                            "%s. The older of the two must be upgraded", self.id, address[0] if address else "an unknown address",
                            _short(version), self.transport.version,
                            extra=fields("client_refused", self.id, kind="version", version=_short(version), address=address[0] if address else None))
            return
        self.other_versions[peer] = version
        if self._say("version", peer, version):
            log.error("server %s: refused server %s: it speaks protocol version %s, and this server version %s. Neither "
                      "takes part with the other until both run releases that speak the same one", self.id, peer,
                      _short(version), self.transport.version, extra=fields("peer_refused", self.id, peer=peer, why="version", version=_short(version)))

    def _refused_by(self, peer: NodeId, why: Optional[str]) -> None:
        """The transport's on_told: a peer refuses this server, and said why. The operator may be looking at the log of this one."""
        if why is None:
            self._unsay("refused by", peer)
        elif self._say("refused by", peer, why):
            why = _plain(why, REASON)
            log.warning("server %s: server %s takes no connection from it, and says: %s", self.id, peer, why, extra=fields("refused_by", self.id, peer=peer, why=why))

    def _check_cluster(self, peer: NodeId, theirs: Optional[str]) -> Optional[str]:
        """Refuse a peer whose cluster has another name than this server's. One of the two without a
        name is taken, so a running cluster can be named a server at a time; this logs a warning of
        it. Each is logged once while it lasts, and a peer that keeps changing its name at most once
        in PEER_LOG_EVERY seconds: each redial after is at debug level."""
        mine = self.transport.cluster
        if mine is None or theirs == mine:
            self.other_clusters.pop(peer, None)
            self._unsay("cluster", peer)
            return None
        if theirs is not None:
            theirs = theirs[:65]  # one longer than any name is still another, and is not kept whole
        self.other_clusters[peer] = theirs
        say = self._say("cluster", peer, theirs)
        if theirs is None:
            if say:
                log.warning("server %s: server %s names no cluster, and this server is in %s. It is taken, unchecked: "
                            "name its directory (python -m raft_kv name)", self.id, peer, mine,
                            extra=fields("cluster_unnamed", self.id, peer=peer))
            return None
        why = (f"refused server {peer}: it is in cluster {_short(theirs)}, and this server is in {mine}. One of them has "
               "the wrong data directory or was given the wrong name, or an address is wrong")
        if say:
            log.error("server %s: %s", self.id, why, extra=fields("peer_refused", self.id, peer=peer, why="cluster", theirs=theirs))
        return Refusal(why, f"it is in cluster {_short(theirs)}, and this server is in {mine}. One of them has the wrong data directory or was given the wrong name, or an address is wrong")

    async def _check_peer(self, peer: NodeId, dir_id: Optional[str]) -> Optional[str]:
        """The transport's check_peer: take a peer's connection only if its data directory is the
        one it first came with. The first id a peer sends is recorded durably (PEERS) before any
        message from it is taken, so a vote counted here is always from a directory on record. If it
        cannot be (a full disk), the connection is refused, and the peer's next one tries again, so
        this server hears it once the disk has room."""
        if dir_id is None:
            return None  # an older server's hello: nothing to compare
        known = self.storage.peers.get(peer)
        if known is None:
            async with self._peer_lock:  # one write per peer, however many connections race
                known = self.storage.peers.get(peer)
                if known is None:
                    assert self._peer_pool is not None
                    w = self._peer_pool.submit(self.storage.remember_peer, peer, dir_id)
                    self._peer_writes.add(w)
                    w.add_done_callback(self._peer_writes.discard)
                    try:
                        # Shielded: a connection cancelled meanwhile (stop) leaves the write to finish.
                        # The write keeps the id on record if one got there first, and returns it.
                        known = await asyncio.shield(asyncio.wrap_future(w))
                    except (StorageError, OSError) as e:  # closed meanwhile, or the disk
                        why = f"refused server {peer}: its directory id could not be recorded: {e}"
                        # Said once: until this works, this server hears nothing from that peer,
                        # and refused by all of them it would only look like a quiet one.
                        if self._running and peer not in self._unrecorded:
                            self._unrecorded.add(peer)
                            log.error("server %s: %s. Tried again each time it connects", self.id, why,
                                      extra=fields("peer_refused", self.id, peer=peer, why="unrecorded"))
                        return why
                    self._unrecorded.discard(peer)
        if known == dir_id:
            return None
        why = (f"refused server {peer}: its data directory is not the one it had (id {dir_id}, was {known}). It has "
               f"lost what it persisted, its votes included, and could vote twice in a term. Remove {peer} from the "
               "configuration and add the machine under a new id")
        self.refused_peers[peer] = dir_id
        if self._say("directory", peer, dir_id):  # logged once; each redial after is debug
            log.error("server %s: %s", self.id, why, extra=fields("peer_refused", self.id, peer=peer, why="directory", dir=dir_id))
        return Refusal(why, f"its data directory is not the one it had. It has lost what it persisted, its votes included, and could vote twice in a term. Remove {peer} "
                            "from the configuration and add the machine under a new id")

    # --- Remote clients -----------------------------------------------------------

    def _limited(self, kind: str, why: str) -> None:
        """A limit on clients closed or refused something (raft_kv.clients): logged at most once in PEER_LOG_EVERY for each limit."""
        about = f"client {kind}"
        what = "client_quota" if kind in ("rate", "each_connections") else "client_limits"
        self._unsay(about, None)
        if self._say(about, None, kind):
            log.warning("server %s: %s (%s: %s)", self.id, why, what, kind.removeprefix("each_"),
                        extra=fields("client_limited", self.id, limit=kind))

    async def _client_request(self, req: Any, room: Callable[[int], None], client: Optional[str] = None) -> dict[str, Any]:
        """The response to one request of the client of this name (None: without TLS). A query's result is in it as JSON text, once room(its bytes) has let it be held:
        what room raises is raised here."""
        rid = req.get("id") if type(req) is dict else None
        try:
            if type(rid) is not int:
                if not _echoable(rid):
                    rid = None
                raise BadRequest("a request is an object with an integer id")
            timeout = req.get("timeout", 5.0)
            if type(timeout) not in (int, float) or not 0 < timeout <= MAX_REQUEST_TIMEOUT:
                raise BadRequest(f"timeout must be in (0, {MAX_REQUEST_TIMEOUT}]")
            op = req.get("op")
            if op == "register" and req.keys() <= {"id", "op", "timeout"}:
                return {"id": rid, "ok": await self.register(timeout, client)}
            if op == "command" and req.keys() <= {"id", "op", "client", "seq", "command", "timeout"} and "command" in req:
                c, seq = req.get("client"), req.get("seq")
                if not valid_client_id(c) or type(seq) is not int or seq < 1:
                    raise BadRequest("a command needs a client id and a seq from 1")
                return {"id": rid, "ok": await self._propose_remote(c, seq, req["command"], timeout, client)}
            if op == "query" and req.keys() <= {"id", "op", "query", "timeout"} and "query" in req:
                if not within_depth(req["query"]):
                    raise BadRequest(f"a query nested deeper than {MAX_DEPTH}")
                def query(sm: Any) -> bytes:
                    self._may(client, "query", req["query"])  # here, where the state is as new as the query needs it
                    text = _query(sm, req["query"])
                    try:
                        room(len(text))
                    except Exception:
                        del text  # or the exception's traceback holds it, as every other in the batch, until it is answered
                        raise
                    return text

                return {"id": rid, "ok": await self.read(query, timeout)}
            if op == "admin" and req.keys() <= {"id", "op", "do", "server", "address", "upto", "timeout"}:
                return {"id": rid, "ok": await self._admin(client, req.get("do"), req.get("server"), timeout, req.get("address"), req.get("upto"))}
            # Not str(op): of one nested 100,000 deep, which 3.15 reads, it holds the loop for a second.
            raise BadRequest(f"unknown or malformed request {_short(op)}")
        except RaftError as e:
            self._events.client_refused(e, req.get("op") if type(req) is dict else None, client)
            resp: dict[str, Any] = {"id": rid, "error": e.kind, "message": str(e)}
            if isinstance(e, NotLeader) and e.leader_id is not None:
                resp["leader"] = e.leader_id
                resp["address"] = list(e.leader_address) if e.leader_address else None
            return resp
        except (TypeError, ValueError, RecursionError) as e:  # a command that is not JSON, and the like
            return {"id": rid, "error": BadRequest.kind, "message": str(e)[:200]}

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
        where = self.addresses if self.client_addresses is None else self.client_addresses
        return NotLeader(leader, where.get(leader) if leader is not None else None)

    async def _wait(self, fut: "asyncio.Future[Any]", timeout: Optional[float], on_timeout: type, drop: Callable[[], None]) -> Any:
        try:
            # Not wait_for, which can drop a cancellation on 3.11. Not shielded either: a timeout or
            # a cancellation cancels fut too, which drop() would do anyway, and everything that
            # completes one (_apply, _read_ready, _fail_all) skips it once it is done.
            async with asyncio.timeout(timeout):
                return await fut
        except asyncio.TimeoutError as e:
            if fut.done() and not fut.cancelled() and fut.exception() is e:
                raise  # the program's own, of a query or a command: an answer, and in time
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
                # The node forgets it too: a follower would otherwise keep asking the leader for it.
                self._enqueue(functools.partial(self._cancel_read, t))
        if not fut.done():
            fut.cancel()

    def _cancel_read(self, token: int) -> None:
        self._node().cancel_read(token)

    def _fail_all(self, e: RaftError) -> None:
        self._proposals.clear()
        self._reads.clear()
        self._ready.clear()
        self._late.clear()
        for fut in list(self._waiting):
            if not fut.done():
                fut.set_exception(e)


#: A leader's messages, which need not wait for its syncs (Server, "Syncs off the event loop").
_SENT_AT_ONCE = frozenset(("AppendEntries", "InstallSnapshot", "TimeoutNow"))


class _Host:
    """raft.Host for a Server."""

    def __init__(self, s: Server) -> None:
        self._s = s

    def send(self, to: NodeId, msg: Message) -> None:
        s = self._s
        kind = msg.get("type")
        if kind == "InstallSnapshot" and "skip" not in msg:  # else it has the entries, and more are sent meanwhile
            s._events.snapshot_to(to, msg["lastIncludedIndex"])
        elif kind == "AppendEntries" and to in s._events.sending:
            s._events.entries_to(to)
        if kind in _SENT_AT_ONCE and s._disk_hung():
            # A leader whose disk has hung sends nothing, so its followers elect another; at
            # once, its heartbeats kept them for as long as it hung while nothing it waited on was
            # answered (DECISIONS.md, "A leader whose disk hung"). Dropping a message is safe.
            s.sends_withheld += 1
            return
        if kind in _SENT_AT_ONCE and msg["term"] <= s._durable_term:
            pending = s._sync_asked > s._sync_done
            if kind == "AppendEntries" and pending and msg["leaderCommit"] > s._safe_commit:
                msg = {**msg, "leaderCommit": s._safe_commit}
            if not (kind == "InstallSnapshot" and pending and msg["lastIncludedIndex"] > s._safe_commit):
                s._tell(to, msg)
                return
            # A snapshot is committed state: its receiver takes it as such, so one past what
            # finished syncs cover waits for them, as an answer would.
            s._hold(lambda: s._tell(to, msg))
            return
        if kind in ("AppendEntriesReply", "InstallSnapshotReply"):
            return self._send_reply(to, msg)
        s._hold(lambda: s._tell(to, msg))

    def _send_reply(self, to: NodeId, msg: Message) -> None:
        """A follower's answer waits for the syncs it rests on, and a sync can outlast a leader's
        check-quorum window (election_timeout_min): with both followers syncing, it heard from
        neither and stepped down. So while one is held, a copy goes at once that promises only what
        is on the disk already: this term (it must be durable) and the matchIndex last told this
        leader, which its entries cannot have taken back. The leader keeps the higher matchIndex, so
        the copy moves nothing; it is contact, and acknowledges the read round. At most one each
        half heartbeat interval (heartbeats arrive a little early or late: at a whole interval, 1 or 2
        of 12 went without, against none at half), so a busy follower does not double its replies.

        An InstallSnapshotReply gets a copy too: a server taking a snapshot answers nothing else,
        so held whole, a sync past the transport's silence had the leader redial it mid-snapshot.
        Its copy names no snapshot (lastIncludedIndex 0; real ones start at 1), so the leader moves
        no piece on it, and claims the same matchIndex. It is not throttled: the leader sends the
        last piece right after the answer to the one before, and repeated it only after the
        transport's snapshot_resend (1 s), so a copy held back then came after the silence had run
        out. (Since repeats go without their text every heartbeat, that reason is gone; it is left
        unthrottled: throttled, it sent 25 copies instead of 26 in the slow-disk snapshot tests,
        since a server whose answers are held is sent about one message a heartbeat.) It adds at most one message per piece or repeat it is sent. The repeats in between,
        one a heartbeat, go without their text and are answered too, so the copies are contact
        often enough for check-quorum (DECISIONS.md, "A snapshot repeated without its text");
        before, a leader whose majority was taking snapshots on slow disks stepped down.
        No copy goes once the sync now running has run past copy_limit (5 s by default): a
        follower whose disk had hung counted as reachable for as long as it hung, and kept a leader
        that could commit nothing in office while a majority without it could have elected another
        (DECISIONS.md, "A follower whose disk hung")."""
        s = self._s
        loop = s._loop
        assert loop is not None

        snapshot = msg["type"] == "InstallSnapshotReply"

        def send() -> None:
            if (snapshot or msg["success"]) and msg["term"] >= s._acked[0]:
                s._acked = (msg["term"], max(msg["matchIndex"], s._acked[1] if s._acked[0] == msg["term"] else 0))
            s._reply_out = loop.time()
            s._tell(to, msg)

        held = bool(s._held) or s._dirty or s._sync_asked > s._sync_done
        if held:
            s._say_work(to)
        if held and s._disk_hung():
            s.copies_withheld += 1
        elif (held and msg["term"] == s._durable_term
                and (snapshot or loop.time() - s._reply_out >= s.config.heartbeat_interval_ms / 2000)):
            match = s._acked[1] if s._acked[0] == msg["term"] else 0
            s._reply_out = loop.time()
            s.early_acks += 1
            if snapshot:
                s._tell(to, {**msg, "matchIndex": match, "lastIncludedIndex": 0, "offset": 0})
            else:
                s._tell(to, {**msg, "success": True, "matchIndex": match, "prevLogIndex": match})
        s._hold(send)

    def now(self) -> float:
        assert self._s._loop is not None
        return self._s._loop.time() * 1000

    def set_timer(self, kind: TimerKind, ms: int) -> None:
        self._s._set_timer(kind, ms)

    def persist(self, record: PersistRecord) -> None:
        self._s.storage.persist(record)
        self._s._persisted(record)

    def sync(self) -> None:
        self._s._request_sync()

    def apply(self, index: int, entry: Optional[LogEntry]) -> None:
        self._s._apply(index, entry)

    def apply_pause(self) -> bool:
        return self._s._apply_pause()

    def snapshot(self) -> Any:
        return self._s._snapshot()

    def received(self, text: str) -> tuple[Any, Encoded]:
        return received_snapshot(text)

    def arrived(self, to: NodeId, after: int, piece: Optional[tuple[int, int]]) -> int:
        return self._s.transport.arrived(to, after, piece)

    def working(self, to: NodeId) -> bool:
        said = to in self._s._at_work
        self._s._at_work.discard(to)
        return said

    def restore(self, snapshot: Snapshot) -> None:
        self._s._restore(snapshot)

    def read_ready(self, token: int) -> None:
        self._s._read_ready(token)

    def read_refused(self, token: int) -> None:
        self._s._read_refused(token)


class _Nothing(Exception):
    """There is nothing to place: the log has it."""


async def _finished(w: "concurrent.futures.Future[Any]") -> None:
    """Return once w is done, however it ended. Cancelling this leaves w to finish."""
    try:
        await asyncio.shield(asyncio.wrap_future(w))
    except Exception:
        pass


def _for_caller(e: BaseException, kind: type[RaftError]) -> Exception:
    """What the program raised, for the caller in this process: as it is, or as the cause of one of this kind. A future does not take a
    StopIteration, and one of a subclass ends the coroutine that waits for it, as if it had returned; and what is no Exception is not the
    caller's: a CancelledError looks as if it was cancelled itself."""
    if isinstance(e, Exception) and not isinstance(e, StopIteration):
        return e
    failed = kind(error_text(e))
    failed.__cause__ = e
    return failed


def _query(sm: Any, q: Any) -> bytes:
    """The result as JSON text. Text, not a copy: what it takes is known, and it is sent as it is."""
    if not hasattr(sm, "query"):
        raise QueryFailed("this state machine has no query()")
    try:
        v = sm.query(q)
        text = json.dumps(v, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        json.loads(text)  # refused here if nested deeper than can be read, not at the client
        try:
            return text.encode("utf-8")
        except UnicodeEncodeError:  # a lone surrogate: see _encode_response
            return json.dumps(v, separators=(",", ":"), allow_nan=False).encode("ascii")
    except Exception as e:
        raise QueryFailed(error_text(e)) from None


def _encode_response(resp: dict[str, Any]) -> bytes:
    """A response frame. A query's result can hold a lone surrogate (one that echoes the query, say),
    which UTF-8 cannot: that response goes as ASCII with \\u escapes, which decode to the same string,
    rather than not at all. A query's result is JSON text already, and goes in as it is."""
    text = resp.get("ok")
    if type(text) is bytes:
        body = b'{"id":%d,"ok":%b}' % (resp["id"], text)
        return struct.pack(">I", len(body)) + body
    try:
        return encode(resp)
    except UnicodeEncodeError:
        return encode(resp, ascii=True)


def _echoable(v: Any) -> bool:
    """Whether a request's id that is no integer is sent back: if it is small, and JSON can write it.
    It can be as large as a frame, and writing 1.6 MB of long numbers held the loop for 50 ms; it can
    nest 100,000 deep, which 3.15's json reads and does not write; and NaN is read, not written."""
    level, room = [v], 1000
    for x in level:  # which grows
        if type(x) in (list, dict):
            if len(level) + len(x) > 64:
                return False
            level += [*x, *x.values()] if type(x) is dict else x
        elif type(x) is str:
            room -= len(x)
        elif type(x) is int:
            room -= x.bit_length()
        elif type(x) is float and not math.isfinite(x):
            return False
    return room >= 0


def _json_copy(v: Any) -> Any:
    return json.loads(json.dumps(v, allow_nan=False))
