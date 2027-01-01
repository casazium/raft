"""Checks a message from the network against the shapes in src/types.ts before the node sees it.

The node trusts its inputs: a message missing a field, or with a string where a term should be,
raises inside it partway through an update, and the server then stops (fail-stop). So the transport
drops anything that is not exactly one of the ten message types, with every field of the right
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
                           {"prevLogIndex": _nat, "promise": _ms, "behind": _ms, "applied": _nat}),
    "InstallSnapshot": (
        {
            "term": _nat, "leaderId": _nat, "lastIncludedIndex": _nat, "lastIncludedTerm": _nat, "config": _voters,
            "offset": _nat, "data": _str, "done": _bool, "round": _nat,
        },
        {"skip": _bool},
    ),
    "InstallSnapshotReply": ({"term": _nat, "matchIndex": _nat, "lastIncludedIndex": _nat, "offset": _nat, "round": _nat},
                             {"promise": _ms}),
    "TimeoutNow": ({"term": _nat, "leaderId": _nat}, {}),
    "ReadIndex": ({"term": _nat, "id": _str}, {}),
    "ReadIndexReply": ({"term": _nat, "id": _str, "index": _index_or_null}, {}),
    # Between servers, and never seen by a node: one is at work on its disk, which its answers wait for; and one asks its leader whether
    # it may take a snapshot now, or is told that it may.
    "AtWork": ({}, {}),
    "SnapshotTurn": ({"given": _bool}, {}),
}


#: Deepest nesting accepted in a command or query: a deeply nested value parses at the top of the
#: stack but overflows it when encoded deep inside the node (RecursionError on 3.11, ~1,000 levels).
MAX_DEPTH = 64


_CONTAINERS = (dict, list, tuple)


def within_depth(v: Any, limit: int = MAX_DEPTH) -> bool:
    """Whether v nests arrays and objects no deeper than limit (v itself, if one, is level 1).

    Counts what json writes as one: a dict, list or tuple, or a subclass of one, whose children it
    reads as json does (a dict subclass's through items()). Before, only
    exact dicts and lists counted, so a command nested through tuples passed the cap, and storage
    wrote what it then would not open. Iterative, so any depth is safe to ask; a level at a time,
    keeping only the containers, each once a level, so shared or cyclic input costs what a tree
    does (DECISIONS.md, "A depth every version reads").
    """
    level = [v] if isinstance(v, _CONTAINERS) else []
    for _ in range(limit):
        if not level:
            return True
        # A container's children as json reads them: a dict subclass's through items(), which it
        # may override. An empty one's too: 3.15.3's json asks it, where 3.11's writes {} without
        # asking (DECISIONS.md, "An empty subclass, asked"). Written out, not called: a call per
        # container cost a quarter to a half more.
        level = list({id(y): y for x in level for y in (x.values() if type(x) is dict else [v for _, v in x.items()] if isinstance(x, dict)
                      else x)
                      if isinstance(y, _CONTAINERS)}.values())
    return not level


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
            raise ValueError(f"{msg['type']}: unknown field {_short(k)}")
        if not check(v):
            raise ValueError(f"{msg['type']}: bad {k}")
    missing = [k for k in required if k not in msg]
    if missing:
        raise ValueError(f"{msg['type']}: missing {missing}")
    sender = msg.get("leaderId", msg.get("candidateId", frm))
    if sender != frm:
        raise ValueError(f"{msg['type']} from {frm} names {sender} as its sender")
