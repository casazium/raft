"""Checks a message from the network against the shapes in src/types.ts before the node sees it.

The node trusts its inputs: a message missing a field, or with a string where a term should be,
raises inside it partway through an update, and the server then stops (fail-stop). So the transport
drops anything that is not exactly one of the nine message types, with every field of the right
type, and whose leaderId or candidateId is not the connection's sender.
"""

from __future__ import annotations

from typing import Any, Callable

from .types import NodeId


def _nat(v: Any) -> bool:
    return type(v) is int and v >= 0


def _bool(v: Any) -> bool:
    return type(v) is bool


def _str(v: Any) -> bool:
    return type(v) is str


def _entries(v: Any) -> bool:
    return type(v) is list and all(type(e) is dict and e.keys() == {"term", "command"} and _nat(e["term"]) for e in v)


def _snapshot(v: Any) -> bool:
    return (
        type(v) is dict
        and v.keys() == {"lastIncludedIndex", "lastIncludedTerm", "config", "data"}
        and _nat(v["lastIncludedIndex"])
        and _nat(v["lastIncludedTerm"])
        and type(v["config"]) is list
        and all(_nat(x) for x in v["config"])
    )


def _index_or_null(v: Any) -> bool:
    return v is None or _nat(v)


_Check = Callable[[Any], bool]
# type -> (required fields, optional fields)
SHAPES: dict[str, tuple[dict[str, _Check], dict[str, _Check]]] = {
    "RequestVote": (
        {"term": _nat, "candidateId": _nat, "lastLogIndex": _nat, "lastLogTerm": _nat},
        {"preVote": _bool, "transfer": _bool},
    ),
    "RequestVoteReply": ({"term": _nat, "voteGranted": _bool}, {"preVote": _bool}),
    "AppendEntries": (
        {"term": _nat, "leaderId": _nat, "prevLogIndex": _nat, "prevLogTerm": _nat, "entries": _entries, "leaderCommit": _nat, "round": _nat},
        {},
    ),
    "AppendEntriesReply": ({"term": _nat, "success": _bool, "matchIndex": _nat, "round": _nat}, {"prevLogIndex": _nat}),
    "InstallSnapshot": ({"term": _nat, "leaderId": _nat, "snapshot": _snapshot, "round": _nat}, {}),
    "InstallSnapshotReply": ({"term": _nat, "matchIndex": _nat, "round": _nat}, {}),
    "TimeoutNow": ({"term": _nat, "leaderId": _nat}, {}),
    "ReadIndex": ({"term": _nat, "id": _str}, {}),
    "ReadIndexReply": ({"term": _nat, "id": _str, "index": _index_or_null}, {}),
}


def check_message(frm: NodeId, msg: Any) -> None:
    """Raise ValueError unless msg is a well-formed message from `frm`."""
    if type(msg) is not dict:
        raise ValueError("a message that is not an object")
    shape = SHAPES.get(msg.get("type"))  # type: ignore[arg-type]
    if shape is None:
        raise ValueError(f"unknown message type {msg.get('type')!r}")
    required, optional = shape
    for k, v in msg.items():
        if k == "type":
            continue
        check = required.get(k) or optional.get(k)
        if check is None:
            raise ValueError(f"{msg['type']}: unknown field {k}")
        if not check(v):
            raise ValueError(f"{msg['type']}: bad {k}")
    missing = [k for k in required if k not in msg]
    if missing:
        raise ValueError(f"{msg['type']}: missing {missing}")
    sender = msg.get("leaderId", msg.get("candidateId", frm))
    if sender != frm:
        raise ValueError(f"{msg['type']} from {frm} names {sender} as its sender")
