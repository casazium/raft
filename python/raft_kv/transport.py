"""Messages between servers over TCP, with asyncio.

Each server listens on its own address and dials every peer; a connection carries messages one way
only, from the dialer to the listener, so two servers never have to agree on which of two
simultaneous connections to keep. A connection opens with a hello frame, {"raft": 1, "from": id},
then carries one message per frame. A frame is a 4-byte big-endian length and compact UTF-8 JSON;
TCP's checksum covers the bytes.

Delivery is best effort, which is all Raft asks: a message sent while a peer is unreachable waits in
a queue bounded in messages and in bytes (the oldest dropped past either bound), is lost with a
connection that breaks if it was written to it already, and the dialer reconnects with a growing backoff. The dialer also watches
its connection's read side, which the listener writes to only to refuse it: a peer that closed it (stopped, or
restarted) is dialed again after the shortest backoff rather than found gone only when a write
fails, so messages sent after a quiet spell are not written into a dead connection. The backoff
returns to its shortest only after a connection that lasted backoff_max, so a listener that closes
every connection at once is dialed less and less often. A machine that loses power closes nothing,
so its peers' connections to it stay open, and what they write is lost without an error. When it
restarts, it dials them: its hello carries a number drawn when its transport was made ("boot"), and
a peer that has heard another from it before drops its own connection to it and dials again, at
once, even if a write to it is waiting for the socket's buffer to drain. Without this, that
connection lasts until TCP itself finds it broken: a retransmission refused with a reset by the
restarted machine, after a backoff that grows while the machine is down, or TCP giving up (reasoned
from TCP, not measured here). It also closes the connections that came from the peer with another
number, which a dead machine never closes, dropping whatever they still held unread. A path that
drops packets closes nothing either: a peer sent something it answers that stays silent for
`silence` seconds is dialed again, and its connections here closed (_watch). Not covered: a peer
whose first hello since this server started comes only after it restarted. A message larger than max_frame is dropped at the
sender, since the receiver would refuse it.

The hello also carries the id of the server's data directory ("dir", `identity`), and `check_peer`
is awaited with it before the connection's first message is taken: a server refuses a peer that
has sent it another id before, since that peer has lost what it persisted, its votes included, and
could vote twice in a term (DECISIONS.md, "A server that lost its directory"). Votes and every other
message travel only on the sender's own connection, after its hello, so a server that counted a
peer's vote has always heard that peer's id. That protects only against servers that heard the old
id: one that first hears from the peer after its directory was lost takes the new id, and its vote.
The main guard is that a server does not start on an empty directory unless an operator
initialized it (DECISIONS.md, "A directory is made, not found"); this one catches some of the
times an operator initializes one again.
A hello without "dir", from an older server, is taken unchecked; one whose "dir" is not a string is
refused.

The hello carries the server's initial voters too ("voters", sorted), for check_peer to compare:
initial_voters must be the same on every server, and with two whose majorities can be disjoint,
each side could lead in the same term (Server._check_hello; DECISIONS.md, "Initial voters,
compared"). A hello without "voters" is taken unchecked; one whose "voters" is not a list of
natural numbers is refused. A hello may be up to HELLO_MAX bytes; servers before 2026-12-15 take
1024, so a mixed cluster needs voters short enough to fit (ids 1 to about 210, or about 40
sixteen-digit ones; with the longest cluster name, below, 1 to about 190, or 35), and an older server drops a longer hello saying so only at debug level.

And the name of the server's cluster ("cluster"), if it has one, which check_peer compares before
the rest: a server of another cluster is refused (DECISIONS.md, "A cluster's name"). A hello
without it is taken; one whose "cluster" is not a string is refused.

And what the sender has heard the server it dials hold ("heard": {"dir", "term", "last", "vote"},
raft_kv.heard), so that one started on an older copy of its directory finds out from the first peer
that knows, before that peer asks it for anything (Server._check_hello). If the sender has heard the run
it knows of say more, that goes too ("since", of the same form): the server it dials may have started
again unheard. A hello without them is taken; one where either has another form is refused.

A leader sends a snapshot in pieces (figure 13, RaftConfig.snapshot_chunk_size), the next when the
follower answers the last, and the current piece again with every heartbeat until it does. Here an
InstallSnapshot carrying the same piece (term, snapshot and offset) as one sent to the same peer on
the same connection less than snapshot_resend seconds ago goes without its text (data "", done
false). A follower answers a repeat from its offset alone, and one missing the piece takes the empty
text as nothing new and asks for the same offset again; the whole piece goes again after at most
snapshot_resend, counted from when it was last seen to be queued or on its way still. Dropped instead, as it was, a server taking a snapshot heard nothing from the leader
for snapshot_resend, longer than an election timeout, and its answers were the leader's only contact
with it: with its syncs slow and a majority depending on it, the leader stepped down within 0.3 s.

Entries too go again with every heartbeat until the follower answers. Those that are on their way to it already go without their text ("entries"
[]), as a heartbeat does, and if there are more the message begins after them (_Peer.under_way): on a slow way each copy kept it, and its answers, waiting as long as the first. They go again on
another connection, if they were dropped from the queue, and once they are there and it has had time to answer (DECISIONS.md, "A new server on a
slow way is not cut off while a message arrives") or has refused them.

"raft" is the version of the protocol the sender speaks (HELLO_VERSION), and it is looked at first,
since a hello of another version may mean something else by the rest. A peer or client that speaks
another is refused and given to on_version, so that the server says so (DECISIONS.md, "The
protocol's version").

Remote clients (raft_kv.client) connect with the hello {"raft": 1, "client": true}; such a connection
is handed to on_client, which reads requests and writes responses on it. They connect to the peer
port, unless the server is given a client port of its own (client_address): then they connect there
alone, the peer port refuses a client's hello, and the client port refuses anything but a client's.
Peers can then sit on a network clients cannot reach. On a shared port, anyone who can reach it can
claim to be a peer: one message of a later term, claiming to be from server 2, deposed a leader
(DECISIONS.md, "A port for clients").

Incoming messages are checked against the message shapes (raft_kv.wire) before they are handed on; a
connection that sends anything else is closed. When `flow` is given, the reader awaits it after
each message, so a receiver that is behind leaves later messages in the socket.

A server that refuses a peer's hello says why on that connection, in one frame, {"refused": why}, and closes it (_tell), so that the log of the
server that is refused has the reason too, and not only that its connections are closed (on_told). Servers from before that take whatever comes
back for a close, which it is. A refusal by TLS, or on the clients' port, is not told, nor is a client's.

With `tls` (raft_kv.tls) every connection is TLS, both ends show a certificate, and a hello is taken only from who its
certificate names. Without it there is no authentication or encryption: run it on a network only the cluster can reach.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import ssl
import struct
import sys
from collections import deque
from typing import Any, Awaitable, Callable, Optional

if sys.platform != "win32":
    import fcntl
    import termios

from .tls import Keys, Reader, Refused, Secure, Turns, Writer, shown
from .types import Message, NodeId, _short
from .wire import check_message

_LEN = struct.Struct(">I")
_INT = struct.Struct("i")
#: The messages a Raft peer answers. Only these start the silence clock (Transport._watch): a reply
#: or a TimeoutNow is answered by nothing, and a follower's last reply to a leader that has since
#: stepped down, or a vote for a candidate that lost, would otherwise look like a dead path.
_ANSWERED = frozenset(("AppendEntries", "InstallSnapshot", "RequestVote", "ReadIndex"))
#: The version of the protocol: the hellos, the messages (raft_kv.wire), the log entries they carry,
#: and the client's requests and their answers. Raise it with any change after which the old and the
#: new, servers or clients, would refuse what the other sends or read it otherwise, in either
#: direction. A server takes its own version only, so raising it cuts off old clients too. It says
#: nothing of entries already in a log: those must go on being applied as they were. Changes older than
#: 2026-12-21 did not raise it (DECISIONS.md, "The protocol's version").
HELLO_VERSION = 1
#: And with TLS, whose clients' names are in the log's entries: servers from before that read those as no entries at all.
TLS_VERSION = 2
# The largest hello taken. Servers before 2026-12-15 take 1024 bytes, which a hello with many
# voters, or voters with long ids, can pass: see the module docstring.
HELLO_MAX = 65536
#: The most characters of a reason told to a peer that is refused, and the largest frame taken for one.
REASON = 1000
REASON_MAX = 16 << 10
#: Default bound on one frame. An InstallSnapshot carries one piece of a snapshot (Server checks
#: that a piece fits), so a snapshot's size is not bounded by this.
MAX_FRAME = 64 << 20

Address = tuple[str, int]


def encode(v: Any, ascii: bool = False) -> bytes:
    """A frame: UTF-8 JSON, or with ascii, JSON whose non-ASCII characters are \\u escapes (which can
    carry a lone surrogate, as UTF-8 cannot)."""
    payload = json.dumps(v, separators=(",", ":"), ensure_ascii=ascii, allow_nan=False).encode("utf-8")
    return _LEN.pack(len(payload)) + payload


async def _payload(reader: Reader, n: int, some: Callable[[], None]) -> bytes:
    """As reader.readexactly(n), calling `some` as each part comes."""
    parts: list[bytes] = []  # a bytearray that grows took twice the memory at its peak, for 8 MB
    left = n
    while left:
        part = await reader.read(left)
        if not part:
            raise asyncio.IncompleteReadError(b"".join(parts), n)
        some()
        parts.append(part)
        left -= len(part)
    return b"".join(parts)


async def read_frame(reader: Reader, max_frame: int, some: Optional[Callable[[], None]] = None) -> Optional[Any]:
    """The next frame's value, or None at a clean end of stream. Raises ValueError on a bad frame. `some` is called as each part of its payload comes."""
    try:
        head = await reader.readexactly(_LEN.size)
    except asyncio.IncompleteReadError as e:
        if e.partial:
            raise EndedInside("connection ended inside a frame header") from None
        return None
    (n,) = _LEN.unpack(head)
    if n == 0 or n > max_frame:
        raise ValueError(f"frame of {n} bytes (limit {max_frame})")
    try:
        payload = await reader.readexactly(n) if some is None else await _payload(reader, n, some)
    except asyncio.IncompleteReadError:
        raise EndedInside("connection ended inside a frame") from None
    try:
        return json.loads(payload)
    except RecursionError:
        raise ValueError("a frame nested too deeply to parse") from None


#: What asyncio reads ahead from a client on a client port, which no limit on clients counts, is a few times this.
CLIENT_READ_AHEAD = 16 << 10


class EndedInside(ValueError):
    """The connection ended inside a frame: its other end stopped, which is no fault in what it sent."""


class Refusal(str):
    """Why a peer is refused, for this server's own log, and `told`, for the peer: without what only this server is to know, as whoever can
    reach the port may be asking. The id of a directory, above all: who knows it can say that its server is on an older copy, and that one stops for good."""

    told: str

    def __new__(cls, why: str, told: str) -> "Refusal":
        r = super().__new__(cls, why)
        r.told = told
        return r


async def read_refusal(reader: Reader, timeout: float) -> Optional[str]:
    """What the listener said as it closed a connection, or None: it said nothing, or nothing that is a reason. Returns once the connection
    is over: at its end, or within `timeout` of the first byte."""
    first = await reader.read(1)
    if not first:
        return None
    try:
        async with asyncio.timeout(timeout):
            (n,) = _LEN.unpack(first + await reader.readexactly(_LEN.size - 1))
            said = json.loads(await reader.readexactly(n)) if n <= REASON_MAX else None
    except (OSError, EOFError, ValueError, RecursionError):  # TimeoutError is the first, IncompleteReadError the second
        return None
    why = said.get("refused") if type(said) is dict else None
    return why if type(why) is str else None


#: Bytes that may wait in a connection's own buffer: past it no more is written there, and drain() waits (run() sets the same mark there).
BUFFERED = 64 << 10

#: How many times `silence` a write may wait for the socket without a byte taken, before the peer is held for silent. More than once: the system
#: takes bytes in lumps, of up to 0.8 MB on macOS and 0.95 on Linux, and on a slow way there are seconds between two.
MUTE = 5


#: How many messages with entries are kept in mind for each peer, not to send them again while they are on their way.
COPIES = 1024


def unacknowledged(writer: Writer) -> int:
    """Bytes written to a connection that its other end's system has not acknowledged: those that wait here, and those that this system holds until
    then. Where it does not say how many (it does on Linux and macOS), only the first."""
    held = 0
    sock = writer.get_extra_info("socket")
    try:
        if sys.platform == "darwin":
            held = sock.getsockopt(socket.SOL_SOCKET, 0x1024)  # SO_NWRITE
        elif sys.platform == "linux":
            held = _INT.unpack(fcntl.ioctl(sock.fileno(), termios.TIOCOUTQ, bytes(_INT.size)))[0]
    except (OSError, ValueError):  # it is closed
        pass
    waits: int = writer.transport.get_write_buffer_size()
    return waits + held


class _Copy:
    """Entries sent to a peer, after index `prev` and up to `last`: when they were queued, where they ended in what was written to the connection
    (None: they are queued still), and when they were found to be there after they had been found on their way."""
    __slots__ = ("term", "prev", "last", "at", "end", "there", "looked")

    def __init__(self, term: int, prev: int, last: int, at: float) -> None:
        self.term, self.prev, self.last, self.at = term, prev, last, at
        self.end: Optional[int] = None
        self.there: Optional[float] = None
        self.looked = False


class _Piece:
    """The last piece of a snapshot that was sent to a peer with its text: of which snapshot (its index), from where in it, the message while it is
    queued, and where it ended in what was written to the connection (None: it is queued still, or was dropped)."""
    __slots__ = ("of", "frame", "end")

    def __init__(self, index: int, offset: int, frame: bytes) -> None:
        self.of = index, offset
        self.frame: Optional[bytes] = frame
        self.end: Optional[int] = None


class _Needs:
    """The message that a peer needs next, as _Peer.arrived was asked for it on this connection: which, how much of all that was written had come
    when that was first asked, and where the first message with it ended, once it was written."""
    __slots__ = ("what", "since", "end")

    def __init__(self, what: tuple[int, Optional[tuple[int, int]]], since: int) -> None:
        self.what, self.since = what, since
        self.end: Optional[int] = None


class _Peer:
    """Outgoing messages to one peer: a queue and the task that dials and writes."""

    def __init__(self, t: "Transport", id: NodeId, address: Address) -> None:
        self.t = t
        self.id = id
        self.address = address
        self.queue: deque[bytes] = deque()
        self.wake = asyncio.Event()
        self.task: Optional[asyncio.Task[None]] = None
        self.queued_bytes = 0
        self.dropped = 0
        self.connects = 0
        # The boot number in this peer's last hello (Transport.boot), and whether the connection
        # to it is to be dropped and dialed again: the peer restarted since it was made.
        self.boot: Optional[int] = None
        self.stale = False
        #: Whether the connection to it is up, its hello sent.
        self.connected = False
        self.opened = 0.0  # when it last came up (loop time)
        #: Why it was last dropped on purpose (redial); None: the peer had gone silent, which is reported by itself.
        self.why: Optional[str] = None
        #: Heard to have started, since the last dial of it began.
        self.up = False
        # When this server first wrote to the peer since it last heard from it (loop time), or None:
        # Transport._watch redials a peer that has not answered for `silence` seconds.
        self.unanswered: Optional[float] = None
        #: Dialed again for its silence, and not heard since: what comes to it then may be what the system of a process that is frozen takes in.
        self.silent = False
        # The writer of the connection that stands; and of all bytes written, on this connection and those before: how many, how many must be with the
        # peer's system for the message that began the count to be there, and how many were at _watch's last look, if that found it on its way.
        self.writer: Optional[Writer] = None
        self.written = self.due = 0
        self.there: Optional[int] = None
        # Numbers of messages: the last queued, the last taken from the queue (written or dropped), and those in it that will be answered.
        self.pushed = self.taken = 0
        self.asking: deque[int] = deque()
        # The last COPIES messages with entries, by their numbers, while they may be on their way (under_way); and the term and the index up to
        # which entries were last sent.
        self.copies: dict[int, _Copy] = {}
        self.sent_to = (0, 0)
        # What waited for the socket at _watch's last look, with an answer to come once it is through, and since when it has not moved.
        self.left: Optional[tuple[int, int]] = None
        self.stuck: Optional[float] = None
        # The connection's writer while a write waits for the socket's buffer to drain, which a
        # dead host's never does: redial() cuts it off rather than wait for TCP to give up.
        self.draining: Optional[Writer] = None
        self.secure: Optional[Secure] = None  # the connection to it, under TLS, once taken
        self.piece: Optional[_Piece] = None
        self.needs: Optional[_Needs] = None
        # The last InstallSnapshot sent: (term, index, term of index, offset), when (or when it was last found on its way), on which connection.
        self.snap_sent: Optional[tuple[tuple[int, int, int, int], float, int]] = None

    @property
    def asks(self) -> bool:
        """Whether a message that will be answered is queued and not yet written."""
        return bool(self.asking)

    def push(self, frame: bytes, asks: bool = False) -> None:
        self.queue.append(frame)
        self.pushed += 1
        if asks:
            self.asking.append(self.pushed)
        self.queued_bytes += len(frame)
        while len(self.queue) > self.t.queue_limit or (self.queued_bytes > self.t.queue_bytes and len(self.queue) > 1):
            self.pop()
            self.dropped += 1
        self.wake.set()

    def come(self) -> int:
        """How much of all that was written has come to the peer's system."""
        return self.written - unacknowledged(self.writer) if self.writer is not None else 0

    def arrived(self, after: int, piece: Optional[tuple[int, int]]) -> int:
        """How much has come, since this was first asked, of what ends with the message with the entry after index `after`, or with that piece of a
        snapshot (Host.arrived). Nothing after that, whatever is sent: one that does not answer is sent the same again and again, and more each time as
        entries are added."""
        if self.silent or self.writer is None:
            return 0
        there = self.come()
        if self.needs is None or self.needs.what != (after, piece):
            self.needs = _Needs((after, piece), there)
        if self.needs.end is None:
            if piece is None:
                sent = [c.end for n, c in self.copies.items() if c.prev <= after < c.last and (c.end is not None or n > self.taken)]
            else:
                p = self.piece
                sent = [p.end] if p is not None and p.of == piece and (p.end is not None or p.frame is not None) else []
            if not sent:
                return 0
            self.needs.end = min((end for end in sent if end is not None), default=None)  # None: it is queued still, behind what comes until then
        if self.needs.end is not None:
            there = min(there, self.needs.end)
        return max(0, there - self.needs.since)

    def under_way(self, term: int, prev: int, now: float) -> int:
        """Up to which index the peer will have the entries after `prev` without another message: to send them again would only keep it waiting.
        It is taken to have what these follow on, and to take those on their way to it in turn, each of which must follow on what it has by then.
        What follows on the last that were sent was not sent since, and what was sent before would come too early, so it is not on its way: that
        is most messages, and spares them a look at each copy.

        Entries found on their way, and there at a later look, count for as long again as they took, up to `silence`, after which the peer is
        dialed again in any case: they are being answered, or a router or tunnel has them still. Those there at the first look do not, so on a
        fast way nothing waits."""
        if (term, prev) >= self.sent_to:
            return prev
        there = self.come() if self.copies else 0
        has = prev
        useless = set()
        for n, c in list(self.copies.items()):
            if c.end is None:
                over = n <= self.taken  # dropped from the queue
            elif c.end > there:
                over = False
            else:
                if c.looked and c.there is None:
                    c.there = now
                over = c.there is None or now - c.there >= min(c.there - c.at, self.t.silence or 1.0)
            if over:
                del self.copies[n]
            else:
                c.looked = True
                if c.term == term and c.prev <= has:
                    has = max(has, c.last)
                elif c.end is None:
                    useless.add(n)
        if useless:
            self.leave_out(useless)
        return has

    def refused(self, prev: int) -> None:
        """The peer does not have the entry at `prev`. What came to it of the entries that follow on that is lost: they may go again at once, once it
        has that entry. Those that are on their way still may be refused too, or not, if this answers one sent before them."""
        there = self.come() if self.copies else 0
        for n, c in list(self.copies.items()):
            if c.prev == prev and c.end is not None and c.end <= there:
                del self.copies[n]

    def leave_out(self, numbers: set[int]) -> None:
        """Takes entries out of the queue that would come before what they follow on: the peer would refuse them, or keep them until that came, and
        all that waits behind them would come that much later. They are sent again after what they follow on."""
        kept = [n for n in range(self.taken + 1, self.pushed + 1) if n not in numbers]
        now = {n: self.taken + k for k, n in enumerate(kept, 1)}  # their numbers from here on
        self.queue = deque(frame for n, frame in enumerate(self.queue, self.taken + 1) if n not in numbers)
        self.queued_bytes = sum(map(len, self.queue))
        self.asking = deque(now[n] for n in self.asking if n in now)
        self.copies = {now.get(n, n): c for n, c in self.copies.items() if n not in numbers}
        self.pushed = self.taken + len(kept)

    def redial(self, why: Optional[str] = None) -> None:
        self.stale = True
        self.why = why
        self.wake.set()
        if self.draining is not None:
            self.draining.transport.abort()  # what it still holds is lost, as with any broken connection

    def pop(self) -> bytes:
        frame = self.queue.popleft()
        self.taken += 1
        if self.asking and self.asking[0] == self.taken:
            self.asking.popleft()
        self.queued_bytes -= len(frame)
        if self.piece is not None and self.piece.frame is frame:
            self.piece.frame = None
        return frame

    def write(self) -> None:
        """Writes the next message to the connection."""
        assert self.writer is not None
        if self.unanswered is None and self.asking and self.asking[0] == self.taken + 1:
            self.unanswered = asyncio.get_running_loop().time()
            self.due, self.there = self.written + len(self.queue[0]), None
        piece = self.piece if self.piece is not None and self.piece.frame is self.queue[0] else None
        frame = self.pop()
        self.written += len(frame)
        if piece is not None:
            piece.end = self.written
        if self.taken in self.copies:
            self.copies[self.taken].end = self.written
        self.writer.write(frame)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        backoff = self.t.backoff_min
        while True:
            writer: Optional[Writer] = None
            closed: Optional[asyncio.Task[Optional[str]]] = None
            opened = 0.0
            why: Optional[str] = None  # what ended this connection, or kept it from being made
            said: Optional[str] = None  # why the peer refuses this server
            again = False  # to dial at once: the hello sent is out of date
            try:
                # asyncio.timeout, not wait_for: 3.11's wait_for drops a cancellation that arrives as
                # the connection completes, and stop() then waits on this task forever.
                self.up = False
                self.stale = False
                async with asyncio.timeout(self.t.connect_timeout):
                    reader: Reader
                    reader, writer = plain = await asyncio.open_connection(*self.address)
                    if self.t.tls is not None:
                        reader = writer = secure = Secure(*plain, self.t.tls.dial)
                        await secure.handshake()
                        bad = self.t.tls.refusal(secure)
                        if bad is None and secure.name != ("server", self.id):
                            bad = f"it has the certificate of {shown(secure.name)}"
                        if bad is not None:
                            raise Refused(bad)
                        self.secure = secure
                hello: dict[str, Any] = {"raft": self.t.version, "from": self.t.id, "boot": self.t.boot}
                if self.t.identity is not None:
                    hello["dir"] = self.t.identity
                if self.t.voters is not None:
                    hello["voters"] = self.t.voters
                if self.t.cluster is not None:
                    hello["cluster"] = self.t.cluster
                if self.t.takes:
                    hello["takes"] = self.t.takes
                origin = self.t.origin_of() if self.t.origin_of is not None else None
                if origin is not None:
                    hello["origin"] = origin
                # Asked now, not before the dial: more may have been heard while it connected.
                heard = self.t.heard_of(self.id) if self.t.heard_of is not None else []
                hello.update(zip(("heard", "since"), heard))
                # Else drain() could return at once with more than BUFFERED there, and the loop below would go round without ever waiting.
                writer.transport.set_write_buffer_limits(high=BUFFERED)
                writer.write(encode(hello))
                self.connects += 1
                self.connected = True
                self.opened = opened = loop.time()
                # The listener writes only to refuse, so this returns only when it is over. Without this
                # watch a peer that restarted while this one was idle was found gone only when a write
                # failed, and the writes before that were lost: a learner's first answers to a
                # restarted leader went nowhere, and the leader gave up catching it up.
                closed = asyncio.ensure_future(read_refusal(reader, self.t.connect_timeout))
                closed.add_done_callback(lambda _: self.wake.set())
                self.writer = writer
                # What is still queued waits for the next connection.
                while not closed.done() and not self.stale:
                    held = self.t.holds is not None and self.t.holds(self.id)
                    if origin is None and self.t.origin_of is not None and self.t.origin_of() is not None:
                        # It held nothing when it said so, and now does: nothing it sends from here on is to go out under that hello.
                        again = True
                        break
                    # Not to one that has broken, which asyncio tells only once this waits: it logged a line for each message, and lost them.
                    # And no more at once than the socket takes: what waits stays in the queue, whose limits hold there, and is not lost with this
                    # connection. drain() waits once more than BUFFERED is there.
                    while self.queue and not held and not writer.transport.is_closing() and writer.transport.get_write_buffer_size() <= BUFFERED:
                        self.write()
                    self.draining = writer
                    try:
                        await writer.drain()
                    finally:
                        self.draining = None
                    if self.queue and not held or closed.done() or self.stale:
                        continue
                    self.wake.clear()
                    await self.wake.wait()
                if closed.done():
                    why = "it closed the connection"
                    said = await closed  # raises what it ended with: with TLS 1.3 a refusal of this server's certificate comes only now
                    if said is not None:
                        why = "it refused this server"
                else:
                    why = self.why
            except asyncio.CancelledError:
                raise
            except (ssl.SSLError, Refused) as e:
                why = str(e)
                self.t.hand(self.t.refuse, self.id, f"no connection to server {self.id}: {e}", self.address)
            except asyncio.TimeoutError as e:
                why = str(e) or f"it did not answer within {self.t.connect_timeout:g} s"  # the system can time out too, and says so
            except (OSError, UnicodeError) as e:  # the second: a host that is no name
                why = self.why if self.stale else str(e) or type(e).__name__
            finally:
                self.secure = None
                self.connected = False
                # A silence is timed on one connection: one that ended is not silent, it is gone,
                # and a peer that refuses the next is not written to, so not reported.
                self.unanswered = None
                self.writer = None
                self.copies = {n: c for n, c in self.copies.items() if c.end is None}  # the others may be lost
                if self.piece is not None:
                    self.piece.end = None
                self.needs = None
                if closed is not None:
                    closed.cancel()  # which also marks a reset as seen, so it is not logged
                if writer is not None:
                    writer.close()
            lasted = opened > 0 and loop.time() - opened >= self.t.backoff_max
            if self.t.on_told is not None and (said is not None or lasted):
                self.t.hand(self.t.on_told, self.id, said)
            if again:
                continue
            if why is not None and self.t.on_gone is not None:
                self.t.hand(self.t.on_gone, self.id, why)
            # Back to the shortest wait only after a connection that lasted: a listener that accepts
            # and closes at once (one that refuses this server's hello) is not dialed 45 times a
            # second, as it was when every connect reset the wait.
            if lasted:
                backoff = self.t.backoff_min
            await self.pause(backoff)
            backoff = self.t.backoff_min if self.up else min(backoff * 2, self.t.backoff_max)

    async def pause(self, seconds: float) -> None:
        """Wait to dial again, but no longer once this peer is heard to have started: it is up, and
        may be on an older copy of its directory, which this server's hello tells it. Slept
        out, up to backoff_max, the hello came after such a copy had voted."""
        try:
            async with asyncio.timeout(seconds):
                while not self.up:
                    self.wake.clear()
                    await self.wake.wait()
        except TimeoutError:
            pass


def _heard_ok(v: Any) -> bool:
    return (type(v) is dict and type(v.get("dir")) is str and all(type(v.get(k)) is int and v[k] >= 0 for k in ("term", "last"))
            and (v.get("vote") is None or type(v["vote"]) is int and v["vote"] >= 0))


def _says(hello: Any, c: Secure) -> bool:
    """Whether a hello is one that the holder of this connection's certificate may send."""
    if type(hello) is not dict or c.name is None:
        return False
    if c.name[0] == "client":
        return hello.get("client") is True and "from" not in hello
    return type(hello.get("from")) is int and hello["from"] == c.name[1] and "client" not in hello


class Transport:
    """Sends to and receives from the other servers. Call start() inside a running event loop."""

    def __init__(
        self,
        id: NodeId,
        addresses: dict[NodeId, Address],
        on_message: Callable[[NodeId, Message], None],
        *,
        max_frame: int = MAX_FRAME,
        queue_limit: int = 4096,
        queue_bytes: int = 64 << 20,
        connect_timeout: float = 1.0,
        backoff_min: float = 0.02,
        backoff_max: float = 1.0,
        on_error: Optional[Callable[[str], None]] = None,
        flow: Optional[Callable[[], Awaitable[None]]] = None,
        on_client: Optional[Callable[[Reader, Writer], Awaitable[None]]] = None,
        snapshot_resend: float = 1.0,
        silence: Optional[float] = 1.0,
        client_address: Optional[Address] = None,
    ) -> None:
        if id not in addresses:
            raise ValueError(f"no address for this server, {id}")
        #: Where clients connect, apart from peers (None: to the peer port).
        self.client_address = client_address
        self._client_server: Optional[asyncio.base_events.Server] = None
        self.id = id
        self.addresses = dict(addresses)
        self.on_message = on_message
        self.max_frame = max_frame
        self.queue_limit = queue_limit
        self.queue_bytes = queue_bytes
        self.flow = flow
        self.on_client = on_client
        self.snapshot_resend = snapshot_resend
        self.connect_timeout = connect_timeout
        self.backoff_min = backoff_min
        self.backoff_max = backoff_max
        self.silence = silence
        self.silences = 0
        self._watcher: Optional[asyncio.Task[None]] = None
        self.on_error = on_error or (lambda _: None)
        self._peers = {p: _Peer(self, p, a) for p, a in self.addresses.items() if p != id}
        #: Sent in every hello, drawn afresh each time a Transport is made: a peer that hears a new
        #: one from this server knows it restarted, and drops its own connection to it.
        self.boot = int.from_bytes(os.urandom(6), "big")
        self._server: Optional[asyncio.base_events.Server] = None
        self._inbound: set[asyncio.Task[None]] = set()
        # Each peer's inbound connections, with the boot number each came with (None: none). When
        # one comes with another number, the peer restarted, and those from before were left by a
        # machine that may have closed nothing: they are closed rather than kept for good. All of
        # a peer's are closed when it has gone silent (_watch).
        self._inbound_from: dict[NodeId, dict[asyncio.Task[None], Optional[int]]] = {}
        self._stopping = False
        self.received = 0
        self.rejected = 0
        self.too_large = 0
        self.snapshots_suppressed = 0  # repeats of a piece sent without its text
        self.entries_suppressed = 0  # and messages from which entries were left out, being on their way already
        #: This server's data-directory id, sent in every hello as "dir" (None: not sent).
        self.identity: Optional[str] = None
        #: This server's initial voters, sorted, sent in every hello as "voters" (None: not sent).
        self.voters: Optional[list[NodeId]] = None
        #: The name of this server's cluster, sent in every hello as "cluster" (None: not sent).
        self.cluster: Optional[str] = None
        #: What this server takes that those of the same protocol version from before it do not, sent in every hello as
        #: "takes" (older servers ignore it), so that nobody sends it to one that does not.
        self.takes: list[str] = []
        #: Which cluster what this server holds is of, asked for each hello, as "origin": the id a cluster made from a backup has (raft_kv.backup), "" if it
        #: holds entries of any other, and None (not sent) while it holds none. Once it holds some, a connection whose hello said none is made afresh.
        self.origin_of: Optional[Callable[[], Optional[str]]] = None
        #: Whether what there is to send to a peer waits, connected or not. Asked again when the peer's hello has come.
        self.holds: Optional[Callable[[NodeId], bool]] = None
        #: What this server has heard a peer hold, at most two, for the hello that dials it as "heard" and "since".
        self.heard_of: Optional[Callable[[NodeId], list[dict[str, Any]]]] = None
        #: Called with a client's connection as it is accepted (on a shared port, once its hello says it is one): False
        #: refuses it. And with every connection as it closes (None: every one is taken).
        self.client_enter: Optional[Callable[[Writer], bool]] = None
        self.client_leave: Optional[Callable[[Writer], None]] = None
        #: Called with a client's connection, and why, when its certificate is no longer taken: closes it.
        self.client_drop: Optional[Callable[[Writer, str], None]] = None
        #: The keys for TLS (None: none, on any connection), and who has come in with them.
        self.tls: Optional[Keys] = None
        self._secured: dict[asyncio.Task[Any], Secure] = {}
        self._turns = (Turns(), Turns())  # for the handshakes on the peers' port, and on the clients'
        #: Called when TLS refuses a connection, or is refused: the server dialed, or None for one that came in; why; its address.
        self.on_refused: Optional[Callable[[Optional[NodeId], str, Any], None]] = None
        #: Called when the connection to a peer ended or could not be made, with why; when a peer that was sent, or was to be sent, what it answers has
        #: been silent for so many seconds; and when what came on a connection is refused: from which peer, if known, why, and its address.
        self.on_gone: Optional[Callable[[NodeId, str], None]] = None
        self.on_silent: Optional[Callable[[NodeId, float], None]] = None
        #: Called with a peer that refused this server, and the reason it gave: on each dial. And with None as a connection that had lasted
        #: ends without one, however it ends: whatever was wrong before was so no more.
        self.on_told: Optional[Callable[[NodeId, Optional[str]], None]] = None
        self.on_rejected: Optional[Callable[[Optional[NodeId], str, Any], None]] = None
        #: Connections on the port peers use whose hello has not come, oldest first, and the most there may be.
        self._unsaid: dict[asyncio.Task[Any], Writer] = {}
        self.max_unsaid = 256
        #: The version of the protocol this server speaks, and the only one it takes.
        self.version = HELLO_VERSION
        #: Called with a peer's id, or None for a client, the protocol version its hello named, when
        #: that is not this server's, and the address it came from. The connection is refused
        #: whatever it does.
        self.on_version: Optional[Callable[[Optional[NodeId], int, Any], None]] = None
        #: Awaited with a peer's id and its hello (checked for form: "dir" and "cluster" strings,
        #: "voters" a list of natural numbers, "heard" and "since" as _heard_ok says, when present) before any message from that connection is taken; a
        #: string it returns refuses the connection, as the reason, and the peer is told if it is a Refusal.
        self.check_peer: Optional[Callable[[NodeId, dict[str, Any]], Awaitable[Optional[str]]]] = None

    async def start(self) -> None:
        host, port = self.addresses[self.id]
        # Both bound before either takes a connection: a peer taken while the client port then failed
        # to bind kept the failed start waiting on it, on 3.12+ for as long as it stayed connected.
        self._server = await asyncio.start_server(self._accept, host, port, start_serving=False)
        if self.client_address is not None:
            try:
                self._client_server = await asyncio.start_server(self._accept_client, *self.client_address,
                                                                 start_serving=False, limit=CLIENT_READ_AHEAD)
            except BaseException:
                self._server.close()
                await self._server.wait_closed()
                self._server = None
                raise
            await self._client_server.start_serving()
        await self._server.start_serving()
        for p in self._peers.values():
            p.task = asyncio.create_task(p.run(), name=f"raft-dial-{self.id}-{p.id}")
        if self.silence is not None:
            self._watcher = asyncio.create_task(self._watch(), name=f"raft-watch-{self.id}")

    @staticmethod
    def hand(call: Callable[..., None], *a: Any) -> None:
        """For the dialing of a peer, which is to go on whatever comes of a call: they log, and a filter of the program's own can raise."""
        try:
            call(*a)
        except Exception:
            pass

    def refuse(self, dialed: Optional[NodeId], why: str, address: Any) -> None:
        self.on_error(why)
        if self.on_refused is not None:
            self.on_refused(dialed, why, address)

    def _reject(self, frm: Optional[NodeId], why: str, writer: Writer) -> None:
        self.rejected += 1
        self.on_error(why)
        if self.on_rejected is not None:
            self.on_rejected(frm, why, writer.get_extra_info("peername"))

    def rekey(self, keys: Keys) -> None:
        """Use these keys from now on, and close every connection whose other end they would refuse. Others go on."""
        self.tls = keys
        for p in self._peers.values():
            if p.secure is not None and keys.refusal(p.secure) is not None:
                p.redial("its certificate is no longer taken")
        for task, c in list(self._secured.items()):
            why = keys.refusal(c)
            if why is not None:
                self.refuse(None, f"closed a connection: {why}", c.get_extra_info("peername"))
                # One whose hello has not come is not among the clients yet, so nothing there would close it.
                if c.name is not None and c.name[0] == "client" and self.client_drop is not None and task not in self._unsaid:
                    self.client_drop(c, why)
                else:
                    task.cancel()

    async def _watch(self) -> None:
        """A peer sent a message it answers (_ANSWERED) that has sent nothing back for `silence`
        seconds is taken to be cut off by a path that drops packets, which closes nothing: its connections are kept by TCP,
        which resumes a connection only at its next retransmission, up to 120 s apart on Linux
        (TCP_RTO_MAX_SEC), and gives one up after 924.6 s or more by default (tcp_retries2). So
        the connection to it is dialed again, and its connections here are closed, which tells it
        to dial again too if what was lost was its way here. Raft peers answer what they are sent,
        so a live one is silent this long only if it is stalled or its answers wait on a disk that
        slow (Server sends a copy of a held answer to a leader's AppendEntries or InstallSnapshot,
        but only in a term on its disk, so a server that has just learned a term is silent for its
        sync, but for the word that its disk is at work, AtWork, once that has taken an election timeout). One cut off is redialed once a silence
        when connecting still works; when it does not, the connect timeout and backoff set the pace.
        One that stops taking what it is sent, just after an answer, is timed from the second look that finds as much waiting for it, and has MUTE times as long.
        What a look is late by is nobody's silence: this server itself did not run, and that time is left out of the counts.
        Server sets `silence` from its election timeout."""
        assert self.silence is not None
        loop = asyncio.get_running_loop()
        while True:
            due = loop.time() + self.silence / 4
            await asyncio.sleep(self.silence / 4)
            now = loop.time()
            late = max(0.0, now - due)
            for p in self._peers.values():
                if p.unanswered is not None:
                    p.unanswered = min(now, p.unanswered + late)  # it may have begun since
                if p.stuck is not None:
                    p.stuck += late
                # Its last answer may have ended the count, and the next message that starts one waits behind a write. While that write moves the
                # peer is there, however slow the way to it: a large message would never be through if it were dialed again.
                left = (p.connects, p.draining.transport.get_write_buffer_size()) if p.draining is not None and p.asks else None
                if left is None or left != p.left:
                    p.stuck = None
                elif p.stuck is None:
                    p.stuck = now
                p.left = left
                if p.unanswered is not None and p.writer is not None and (p.there is None or p.there < p.due):
                    # It cannot answer what it has not got: the count begins anew while more of that arrives.
                    there = p.written - unacknowledged(p.writer)
                    if p.there is not None and there > p.there:
                        p.unanswered = now
                    p.there = there
                mute = p.stuck is not None and now - p.stuck >= MUTE * self.silence
                if mute or p.unanswered is not None and now - p.unanswered >= self.silence:
                    seconds = MUTE * self.silence if mute else self.silence
                    p.unanswered = p.stuck = None
                    p.silent = True
                    self.silences += 1
                    self.on_error(f"nothing from {p.id} for {seconds} s: dialing it again")
                    for task in list(self._inbound_from.get(p.id, {})):
                        task.cancel()
                    p.redial()
                    if self.on_silent is not None:
                        self.on_silent(p.id, seconds)

    def arrived(self, to: NodeId, after: int, piece: Optional[tuple[int, int]]) -> int:
        """How much has come to a peer of what it needs next (Host.arrived)."""
        peer = self._peers.get(to)
        return 0 if peer is None else peer.arrived(after, piece)

    def peer(self, id: NodeId) -> _Peer:
        """The connection to a peer, to read its counts."""
        return self._peers[id]

    def hears(self, id: NodeId) -> bool:
        """Whether a connection from a peer is open, its hello taken. A process that ended closes its own."""
        return bool(self._inbound_from.get(id))

    def learn(self, id: NodeId, address: Address) -> None:
        """Where a peer is, from now on: one more, or one that moved."""
        self.addresses[id] = address
        p = self._peers.get(id)
        if p is None:
            p = self._peers[id] = _Peer(self, id, address)
            if self._server is not None and not self._stopping:
                p.task = asyncio.create_task(p.run(), name=f"raft-dial-{self.id}-{id}")
        elif p.address != address:
            p.address = address
            p.redial("its address changed")

    def send(self, to: NodeId, msg: Message) -> None:
        peer = self._peers.get(to)
        if peer is None:
            raise ValueError(f"no address for server {to}")
        if msg.get("type") == "InstallSnapshot":
            key = (msg["term"], msg["lastIncludedIndex"], msg["lastIncludedTerm"], msg["offset"])
            now = asyncio.get_running_loop().time()
            last, piece = peer.snap_sent, peer.piece
            if last is not None and last[0] == key and piece is not None and (piece.frame is not None or piece.end is not None and peer.come() < piece.end):
                peer.snap_sent = last = (key, now, peer.connects)  # it is queued, or on its way still: again, it would only keep the peer waiting
            if last is not None and last[0] == key and last[2] == peer.connects and now - last[1] < self.snapshot_resend:
                self.snapshots_suppressed += 1
                msg = {**msg, "data": "", "done": False}  # the piece, without its text
            else:
                peer.snap_sent = (key, now, peer.connects)
        copy: Optional[_Copy] = None
        if msg.get("type") == "AppendEntries" and msg.get("entries"):
            now = asyncio.get_running_loop().time()
            prev, entries = msg["prevLogIndex"], msg["entries"]
            has = peer.under_way(msg["term"], prev, now)
            if has > prev:
                self.entries_suppressed += 1
            if has >= prev + len(entries):
                msg = {**msg, "entries": []}
            else:
                copy = _Copy(msg["term"], has, prev + len(entries), now)
                if has > prev:
                    msg = {**msg, "prevLogIndex": has, "prevLogTerm": entries[has - prev - 1]["term"], "entries": entries[has - prev:]}
        frame = encode(msg)
        if len(frame) - _LEN.size > self.max_frame:
            self.too_large += 1
            self.on_error(f"dropped a {msg.get('type')} of {len(frame)} bytes to {to}: over max_frame")
            return
        peer.push(frame, msg.get("type") in _ANSWERED)
        if msg.get("type") == "InstallSnapshot" and msg["data"]:
            peer.piece = _Piece(msg["lastIncludedIndex"], msg["offset"], frame)
        if copy is not None:
            peer.copies[peer.pushed] = copy
            peer.sent_to = copy.term, copy.last
            if len(peer.copies) > COPIES:
                del peer.copies[next(iter(peer.copies))]

    async def stop(self) -> None:
        # A connection accepted just before this has a handler task that has not run yet, so is not
        # in _inbound to be cancelled; _stopping makes it close as soon as it runs. Without that it
        # reads on, and on 3.12+ wait_closed() waits for every accepted connection: stop() hangs.
        self._stopping = True
        for listener in (self._server, self._client_server):
            if listener is not None:
                listener.close()
        tasks = [p.task for p in self._peers.values() if p.task is not None] + list(self._inbound)
        if self._watcher is not None:
            tasks.append(self._watcher)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for listener in (self._server, self._client_server):
            if listener is not None:
                await listener.wait_closed()
        self._server = self._client_server = None

    @property
    def dropped(self) -> int:
        return sum(p.dropped for p in self._peers.values())

    def _keep_unsaid(self, task: asyncio.Task[Any], writer: Writer) -> None:
        """Count a connection on the peers' port that is not a peer's, or not yet."""
        self._unsaid[task] = writer
        if len(self._unsaid) > self.max_unsaid:
            # Each has a file: without a bound, connections that say nothing took all the process may open, and
            # the server stopped as its disk failed. A peer says hello at once, so it is not the oldest for long.
            oldest = next(iter(self._unsaid))
            self._unsaid.pop(oldest).transport.abort()
            if self.tls is not None:
                oldest.cancel()  # it may be waiting for its turn, and would still take it

    async def _tell(self, task: asyncio.Task[Any], reader: Reader, writer: Writer, hello: dict[str, Any], why: str) -> None:
        """Say to the server that sent this hello why it is refused, and wait, within connect_timeout, until it has hung up. Closed at once, with
        messages of its own still unread here, the connection would be reset, and the reason lost on its way."""
        if type(hello.get("from")) is not int:
            return
        self._keep_unsaid(task, writer)
        try:
            async with asyncio.timeout(self.connect_timeout):
                writer.write(encode({"refused": f"refused server {hello['from']}: {why}"[:REASON]}, ascii=True))
                await writer.drain()
                while await reader.read(1 << 16):
                    pass
        except OSError:  # TimeoutError too
            pass
        finally:
            self._unsaid.pop(task, None)

    async def _accept_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self._accept(reader, writer, client_port=True)

    async def _accept(self, plain: asyncio.StreamReader, sock: asyncio.StreamWriter, client_port: bool = False) -> None:
        task = asyncio.current_task()
        assert task is not None
        if self._stopping:
            sock.close()
            return
        reader: Reader = plain
        writer: Writer = sock
        secure: Optional[Secure] = None
        if self.tls is not None:
            reader = writer = secure = Secure(plain, sock, self.tls.clients if client_port else self.tls.peers)
        self._inbound.add(task)
        frm: Optional[NodeId] = None
        try:
            if client_port and self.client_enter is not None and not self.client_enter(writer):
                writer.transport.abort()
                return
            if not client_port:
                self._keep_unsaid(task, writer)
            try:
                async with asyncio.timeout(self.connect_timeout):
                    if secure is not None:
                        await secure.handshake(self._turns[client_port])
                        assert self.tls is not None
                        why = self.tls.refusal(secure)
                        if why is not None:
                            raise Refused(why)
                        self._secured[task] = secure
                    hello = await read_frame(reader, HELLO_MAX)
            finally:
                self._unsaid.pop(task, None)
            if secure is not None and not _says(hello, secure):
                raise Refused(f"{shown(secure.name)} sent the hello of another: {_short(hello)}")
            version = hello.get("raft") if isinstance(hello, dict) else None
            if isinstance(hello, dict) and type(version) is int and version != self.version:
                known = not client_port and type(hello.get("from")) is int and hello["from"] in self._peers
                if self.on_version is not None and (known or hello.get("client") is True):
                    self.on_version(hello["from"] if known else None, version, writer.get_extra_info("peername"))
                self.rejected += 1
                self.on_error(f"rejected a connection of protocol version {_short(version)}: {_short(hello)}")
                if not client_port:
                    await self._tell(task, reader, writer, hello, f"it speaks protocol version {_short(version)}, and this server version {self.version}")
                return
            client = type(version) is int and hello == {"raft": version, "client": True} and hello["client"] is True
            if client and self.on_client is not None and (client_port or self.client_address is None):
                if client_port or self.client_enter is None or self.client_enter(writer):
                    await self.on_client(reader, writer)
                return
            if client_port or client:
                self._reject(None, f"refused on the {'client' if client_port else 'peer'} port a hello of "
                             f"{'another kind' if client_port else 'a client'}: {_short(hello)}", writer)
                return
            if (
                not isinstance(hello, dict)
                or type(version) is not int
                or type(hello.get("from")) is not int
                or hello["from"] not in self._peers
                or ("dir" in hello and type(hello["dir"]) is not str)
                or ("cluster" in hello and type(hello["cluster"]) is not str)
                or ("voters" in hello and not (type(hello["voters"]) is list
                                               and all(type(v) is int and v >= 0 for v in hello["voters"])))
                or any(k in hello and not _heard_ok(hello[k]) for k in ("heard", "since"))
            ):
                self._reject(None, f"rejected a connection with hello {_short(hello)}", writer)
                if isinstance(hello, dict) and type(hello.get("from")) is int:
                    await self._tell(task, reader, writer, hello,
                                     "this server cannot read its hello" if hello["from"] in self._peers else
                                     f"this is server {self.id} itself. An address is wrong, or two servers have one number" if hello["from"] == self.id else
                                     "this server was given no address for it, so does not know it. If it is new, it is let in once it is added with its address")
                return
            sender: NodeId = hello["from"]
            frm = sender
            if self.check_peer is not None:
                why = await self.check_peer(frm, hello)
                if why is not None:
                    self.rejected += 1
                    self.on_error(why)
                    if isinstance(why, Refusal):
                        await self._tell(task, reader, writer, hello, why.told)
                    return
            boot = hello.get("boot")
            if type(boot) is int:
                peer = self._peers[frm]
                if boot != peer.boot:
                    peer.up = True  # dialed again without waiting (pause)
                if peer.boot is not None and boot != peer.boot:
                    peer.redial("it restarted")
                else:
                    peer.wake.set()
                peer.boot = boot
            mine = self._inbound_from.setdefault(frm, {})
            if type(boot) is int:
                for other, b in list(mine.items()):
                    if b is not None and b != boot:
                        # Reported, since two live servers given one id would cut each other's
                        # connections in turn, and nothing else would show it.
                        self.on_error(f"closed a connection from {frm} left from before it restarted")
                        other.cancel()  # its finally closes it and forgets it
            mine[task] = boot if type(boot) is int else None
            peer = self._peers[frm]

            def heard() -> None:
                peer.unanswered = peer.stuck = None
                peer.silent = False

            while True:
                # Heard from with each part of a message, and not once it is whole: on a slow way a large one takes longer than `silence`, with what
                # the peer answers behind it. Closed for that, the connection would never bring it.
                msg = await read_frame(reader, self.max_frame, heard)
                if msg is None:
                    return
                check_message(frm, msg)
                self.received += 1
                if msg["type"] == "AppendEntriesReply" and not msg["success"] and "prevLogIndex" in msg:
                    peer.refused(msg["prevLogIndex"])
                self.on_message(frm, msg)
                if self.flow is not None:
                    await self.flow()
        except asyncio.CancelledError:
            raise
        except (ssl.SSLError, Refused) as e:
            self.rejected += 1
            self.refuse(None, f"refused a connection: {e}", writer.get_extra_info("peername"))
            writer.close()  # before client_leave, which aborts it: this says why, if TLS has a word for it
        except (OSError, ValueError, asyncio.TimeoutError) as e:
            self.on_error(f"inbound connection: {e}")
            if self.on_rejected is not None and isinstance(e, ValueError) and not isinstance(e, EndedInside):
                self.on_rejected(frm, str(e), writer.get_extra_info("peername"))
        finally:
            self._inbound.discard(task)
            self._secured.pop(task, None)
            if self.client_leave is not None:
                self.client_leave(writer)
            for mine in self._inbound_from.values():
                mine.pop(task, None)
            writer.close()
