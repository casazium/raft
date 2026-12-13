"""Types shared by the node and its host, ported from src/types.ts.

Messages, log entries, snapshots, stored state and storage records are plain dicts in the wire
and storage format (camelCase keys, JSON-ready), exactly as src/types.ts defines them, so the
same bytes cross the boundary in TypeScript and in Python. The aliases below name them.
"""

from __future__ import annotations

import re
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


def snapshot_text(data: Any) -> str:
    """src/types.ts snapshotText: a snapshot's data as the ASCII text InstallSnapshot carries in
    pieces. JSON.stringify's text (jsjson), with every character outside printable ASCII (and DEL)
    written as a \\u escape of its UTF-16 code unit."""
    return _NOT_PRINTABLE_ASCII.sub(_escape, jsjson.dumps(data))


def is_config_command(c: Any) -> TypeGuard[dict[str, Any]]:
    """A cluster configuration change: {"config": [NodeId, ...]}."""
    return isinstance(c, dict) and isinstance(c.get("config"), list)


def apply_record(state: Optional[PersistentState], r: PersistRecord) -> PersistentState:
    """Fold a record into stored state (None: nothing stored yet). Returns a new state."""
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


class Host(Protocol):
    """Everything a node may do to the outside world. The node never touches a clock, socket or disk."""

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

    def snapshot(self) -> Any:
        """Capture the state machine as it stands: every entry applied so far, and nothing else."""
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
