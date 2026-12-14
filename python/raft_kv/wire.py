"""Checks a message from the network against the shapes in src/types.ts before the node sees it.

The node trusts its inputs: a message missing a field, or with a string where a term should be,
raises inside it partway through an update, and the server then stops (fail-stop). So the transport
drops anything that is not exactly one of the nine message types, with every field of the right
type, and whose leaderId or candidateId is not the connection's sender.
"""

from __future__ import annotations

from typing import Any, Callable

from .types import NodeId, _short


def _nat(v: Any) -> bool:
    return type(v) is int and v >= 0


def _ms(v: Any) -> bool:
    """A duration: not negative, finite, and no NaN (json.loads takes it)."""
    return type(v) in (int, float) and 0 <= v <= 2**53 - 1


def _bool(v: Any) -> bool:
    return type(v) is bool


def _str(v: Any) -> bool:
    return type(v) is str


def _entries(v: Any) -> bool:
    return type(v) is list and all(
        type(e) is dict and e.keys() == {"term", "command"} and _nat(e["term"]) and within_depth(e["command"], MAX_DEPTH + 4) for e in v
    )


def _voters(v: Any) -> bool:
    """A configuration: never empty."""
    return type(v) is list and len(v) > 0 and all(_nat(x) for x in v)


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
    "AppendEntriesReply": ({"term": _nat, "success": _bool, "matchIndex": _nat, "round": _nat},
                           {"prevLogIndex": _nat, "promise": _ms}),
    "InstallSnapshot": (
        {
            "term": _nat, "leaderId": _nat, "lastIncludedIndex": _nat, "lastIncludedTerm": _nat, "config": _voters,
            "offset": _nat, "data": _str, "done": _bool, "round": _nat,
        },
        {},
    ),
    "InstallSnapshotReply": ({"term": _nat, "matchIndex": _nat, "lastIncludedIndex": _nat, "offset": _nat, "round": _nat},
                             {"promise": _ms}),
    "TimeoutNow": ({"term": _nat, "leaderId": _nat}, {}),
    "ReadIndex": ({"term": _nat, "id": _str}, {}),
    "ReadIndexReply": ({"term": _nat, "id": _str, "index": _index_or_null}, {}),
}


#: Deepest nesting accepted in a command or query: a deeply nested value parses at the top of the
#: stack but overflows it when encoded deep inside the node (RecursionError on 3.11, ~1,000 levels).
MAX_DEPTH = 64


def within_depth(v: Any, limit: int = MAX_DEPTH) -> bool:
    """Whether v nests lists and objects no deeper than limit. Iterative, so any depth is safe to ask."""
    stack = [(v, 1)]
    while stack:
        x, d = stack.pop()
        if type(x) is dict:
            items: Any = x.values()
        elif type(x) is list:
            items = x
        else:
            continue
        if d > limit:
            return False
        stack.extend((y, d + 1) for y in items)
    return True


def check_message(frm: NodeId, msg: Any) -> None:
    """Raise ValueError unless msg is a well-formed message from `frm`."""
    if type(msg) is not dict:
        raise ValueError("a message that is not an object")
    t = msg.get("type")
    shape = SHAPES.get(t) if type(t) is str else None  # an unhashable type would raise TypeError
    if shape is None:
        raise ValueError(f"unknown message type {_short(msg.get('type'))}")  # bounded: repr() of a deep one overflows on 3.15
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
