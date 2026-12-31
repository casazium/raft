"""Types shared by the node and its host, ported from src/types.ts.

Messages, log entries, snapshots, stored state and storage records are plain dicts in the wire
and storage format (camelCase keys, JSON-ready), exactly as src/types.ts defines them, so the
same bytes cross the boundary in TypeScript and in Python. The aliases below name them.
"""

from __future__ import annotations

import re
import reprlib
from itertools import islice
from typing import Any, Literal, Optional, Protocol, TypeGuard

from . import jsjson

NodeId = int
Role = Literal["follower", "candidate", "leader"]
TimerKind = Literal["election", "heartbeat", "contact", "quorum", "transfer", "catchUp"]

# {"term": int, "command": Any}
LogEntry = dict[str, Any]
# One of RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply, InstallSnapshot,
# InstallSnapshotReply, TimeoutNow, ReadIndex, ReadIndexReply: a dict with "type" (src/types.ts).
Message = dict[str, Any]
# {"lastIncludedIndex": int, "lastIncludedTerm": int, "config": [NodeId], "data": Any}
Snapshot = dict[str, Any]
# {"currentTerm": int, "votedFor": NodeId | None, "log": [LogEntry], "snapshot": Snapshot | None}
PersistentState = dict[str, Any]
# Any of {"termVote": {...}, "snapshot": Snapshot, "log": {"from": int, "entries": [...]}}, in that order.
PersistRecord = dict[str, Any]


def _escape(m: "re.Match[str]") -> str:
    c = ord(m.group())
    if c > 0xFFFF:  # two UTF-16 code units, as JavaScript holds it
        c -= 0x10000
        return "\\u%04x\\u%04x" % (0xD800 + (c >> 10), 0xDC00 + (c & 0x3FF))
    return "\\u%04x" % c


_NOT_PRINTABLE_ASCII = re.compile("[\x7f-\U0010ffff]")


class Encoded:
    """A snapshot's data as the JSON that a checkpoint holds, encoded once (raft_kv.storage.encode_snapshot): the node keeps it, storage
    writes it and a leader sends it without going through the data again, each of which held the event loop."""

    __slots__ = ("json", "format")

    def __init__(self, json: bytes, format: int) -> None:
        self.json = json
        #: The first format of a data directory whose servers read all that is in it.
        self.format = format


def snapshot_text(data: Any) -> str:
    """src/types.ts snapshotText: a snapshot's data as the ASCII text InstallSnapshot carries in
    pieces. JSON.stringify's text (jsjson), with every character outside printable ASCII (and DEL)
    written as a \\u escape of its UTF-16 code unit. Of data already Encoded, its own text, whose
    numbers may be written otherwise than JavaScript writes them."""
    text = data.json.decode("utf-8") if type(data) is Encoded else jsjson.dumps(data)
    # JSON has the control characters escaped already, DEL apart. To look for them one by one took 0.2 s for 100 MB.
    return text if text.isascii() and "\x7f" not in text else _NOT_PRINTABLE_ASCII.sub(_escape, text)


def is_config_command(c: Any) -> TypeGuard[dict[str, Any]]:
    """A cluster configuration change: {"config": [NodeId, ...]}."""
    return isinstance(c, dict) and isinstance(c.get("config"), list)


def _is_address(a: Any) -> bool:
    return (type(a) is list and len(a) == 2 and type(a[0]) is str and len(a[0]) <= 255 and a[0].isascii() and a[0].isprintable()
            and all(0 < len(part) < 64 for part in a[0].removesuffix(".").split("."))  # or it cannot be looked up
            and type(a[1]) is int and 0 < a[1] < 65536)


def is_address_entry(c: Any) -> bool:
    """Where a server is: {"address": {"server": NodeId, "peer": [host, port], "client": [host, port] or null}}. What passes here is in logs,
    so it must go on passing, and what does not must go on not doing so."""
    a = c["address"] if type(c) is dict and c.keys() == {"address"} else None
    return (type(a) is dict and a.keys() == {"server", "peer", "client"} and type(a["server"]) is int and a["server"] >= 0
            and _is_address(a["peer"]) and (a["client"] is None or _is_address(a["client"])))


def _is_int(v: Any) -> bool:
    return type(v) is int  # not bool, a subclass: True would stand for 1


class _ShortRepr(reprlib.Repr):
    """reprlib, which stops at a depth rather than recursing, but showing a dict's keys in the order
    they came, as repr() does, rather than sorted."""

    def repr_dict(self, x: dict[Any, Any], level: int) -> str:
        if not x:
            return "{}"
        if level <= 0:
            return "{...}"
        pieces = [f"{self.repr1(k, level - 1)}: {self.repr1(x[k], level - 1)}" for k in islice(x, self.maxdict)]
        if len(x) > self.maxdict:
            pieces.append("...")
        return "{" + ", ".join(pieces) + "}"


# Attributes, not keywords, which came in 3.12. Six levels and six items a level: a record's shape
# shows whole, and at most 6**6 pieces are built for a payload of any size.
_SHORT = _ShortRepr()
_SHORT.maxlevel = 6
_SHORT.maxlist = _SHORT.maxtuple = _SHORT.maxdict = _SHORT.maxset = _SHORT.maxfrozenset = 6
_SHORT.maxstring = _SHORT.maxother = 60


def _short(v: Any) -> str:
    """A payload shown in an error: bounded in depth and length, so a deeply nested one (which
    Python 3.15's json reads and repr() cannot show) still gives the error, not a RecursionError."""
    t = _SHORT.repr(v)
    return t if len(t) <= 60 else t[:57] + "..."


def _check_term_vote(tv: Any, what: str) -> None:
    if not (type(tv) is dict and _is_int(tv.get("currentTerm")) and "votedFor" in tv
            and (tv["votedFor"] is None or _is_int(tv["votedFor"]))):
        raise ValueError(f"{what} is not {{currentTerm: int, votedFor: int or null}}: {_short(tv)}")


def _check_snapshot(snap: Any) -> None:
    if not (type(snap) is dict and _is_int(snap.get("lastIncludedIndex"))):
        raise ValueError(f"snapshot has no integer lastIncludedIndex: {_short(snap)}")


def _check_entries(entries: Any, what: str) -> None:
    if type(entries) is not list:
        raise ValueError(f"{what} is not a list: {_short(entries)}")
    for e in entries:
        if not (type(e) is dict and _is_int(e.get("term"))):
            raise ValueError(f"log entry is not {{term: int, ...}}: {_short(e)}")


def _check_record(r: PersistRecord) -> None:
    """Raise ValueError for a record not of the shape the node gives (PersistRecord above).

    Checked before the fold changes anything. Before, the fold applied the term and vote, or cut the
    log, and then failed on a float `from`, entries that were None or a missing key; and it took,
    and wrote, a `from` of True as 1, entries given as a dict or a string (adding its keys or
    characters to the log as entries), entries that were not dicts or had no integer term, and a
    term or vote that was a bool, a float or a string (DECISIONS.md, "A record checked before it is
    folded").
    A record that is not an object raises the same way, rather than a TypeError or AttributeError
    (DECISIONS.md, "Every stored payload checked").
    """
    if type(r) is not dict:
        raise ValueError(f"record is not an object: {_short(r)}")
    if "synced" in r:
        # Storage reads a payload with this key as a sync mark: taken here, it would be written as
        # one and refuse to open.
        raise ValueError(f"record holds a synced key: {_short(r)}")
    tv = r.get("termVote")
    if tv is not None:
        _check_term_vote(tv, "termVote")
    snap = r.get("snapshot")
    if snap is not None:
        _check_snapshot(snap)
    rl = r.get("log")
    if rl is not None:
        if type(rl) is not dict:
            raise ValueError(f"log is not {{from: int, entries: [...]}}: {_short(rl)}")
        if not _is_int(rl.get("from")):
            raise ValueError(f"log from is not an integer: {_short(rl.get('from'))}")
        _check_entries(rl.get("entries"), "log entries")


def apply_record(state: Optional[PersistentState], r: PersistRecord) -> PersistentState:
    """Fold a record into stored state (None: nothing stored yet). Returns a new state.

    A record not of the node's shape (_check_record), or that does not meet the state's log,
    raises ValueError. The state is not checked: it is the caller's, as a fold's result or None.
    """
    _check_record(r)
    if state is None:
        state = {"currentTerm": 0, "votedFor": None, "log": [], "snapshot": None}
    current_term = state["currentTerm"]
    voted_for = state["votedFor"]
    log = state["log"]
    snapshot = state["snapshot"]
    tv = r.get("termVote")
    if tv is not None:
        current_term = tv["currentTerm"]
        voted_for = tv["votedFor"]
    snap = r.get("snapshot")
    if snap is not None:
        base = snapshot["lastIncludedIndex"] if snapshot else 0
        log = log[max(0, snap["lastIncludedIndex"] - base) :]
        snapshot = snap
    rl = r.get("log")
    if rl is not None:
        keep = rl["from"] - (snapshot["lastIncludedIndex"] if snapshot else 0) - 1
        if keep < 0 or keep > len(log):
            raise ValueError(f"log record from {rl['from']} does not meet the stored log")
        log = log[:keep] + rl["entries"]
    return {"currentTerm": current_term, "votedFor": voted_for, "log": log, "snapshot": snapshot}


#: What Host.snapshot() returns if the state machine cannot be captured now (undefined in src/types.ts).
NO_SNAPSHOT: Any = object()


class Host(Protocol):
    """Everything a node may do to the outside world. The node never touches a clock, socket or disk.

    A host may also have received(text), which reads the JSON text of a snapshot that a leader sent: the data, which then goes to
    restore(), and what the node is to keep and persist in its place. A ValueError or RecursionError says that it cannot be read.

    And it may have arrived(to, after, piece): how many bytes have come to that server, since this was first asked, of all up to the end of
    the message it needs next, and nothing past that; 0 if it is not known. That is the message with the entry after index
    `after`, or, if `piece` is not None, the one with the piece of the snapshot of index piece[0] that starts at piece[1]. A server that is
    being added is not given up on while more of it comes, nor is a snapshot whose first piece comes replaced by a newer one.

    And it may say if a server is working(to): whether that one has said, since this was last asked, that its disk is at work on what
    it was sent. A server that is being added is waited for longer then."""

    def send(self, to: NodeId, msg: Message) -> None: ...

    def now(self) -> float:
        """This node's local clock, in ms. Timers run on the same clock."""
        ...

    def set_timer(self, kind: TimerKind, ms: int) -> None:
        """Arm a timer; replaces any pending timer of the same kind."""
        ...

    def persist(self, record: PersistRecord) -> None:
        """Append a record to stable storage. Not durable until sync()."""
        ...

    def sync(self) -> None:
        """Make every earlier persist() durable."""
        ...

    def apply(self, index: int, entry: Optional[LogEntry]) -> None:
        """Hand a committed entry to the state machine, in index order, exactly once per index.

        None only from a broken node: one that commits past the end of its log (some planted bugs
        do). src/node.ts passes undefined there, so recordings carry it."""
        ...

    def apply_pause(self) -> bool:
        """Asked before each entry is applied, with RaftConfig.apply_pauses: True to stop before it.
        The host must then call RaftNode.apply_more() later, and let it apply something."""
        ...

    def snapshot(self) -> Any:
        """Capture the state machine as it stands: every entry applied so far, and nothing else.
        NO_SNAPSHOT if it cannot be captured now: the node keeps its log and its last snapshot, and goes on."""
        ...

    def restore(self, snapshot: Snapshot) -> None:
        """Replace the state machine with a snapshot's contents."""
        ...

    def read_ready(self, token: int) -> None:
        """A read registered with RaftNode.read() may now be served from this node's state machine."""
        ...

    def read_refused(self, token: int) -> None:
        """A follower read registered with RaftNode.read() will never be served here: the leader
        refused it, or this server heard nothing from its leader for an election timeout and gave it
        up. Other drops show in the node's view (the term or the role changes); these do not
        (DECISIONS.md, "Refused reads told")."""
        ...
