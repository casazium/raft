"""Linearizability check of a client history against a key-value register model.

A port of sim/linearizability.ts: the Wing & Gong search with Lowe's memoization (as in Knossos
and Porcupine). Each operation has a call and, if the client heard back, a return. An operation
that never returned may or may not have taken effect: the search may linearize it anywhere after
its call, or leave it out. Keys are independent registers, and linearizability is compositional,
so each key is checked on its own.

Operations are dicts: {"id", "key", "kind": "put" | "append" | "get", "value", "call", "ret",
"result"}. `call` and `ret` are positions in one order of events (`ret` is None if the client never
heard back); `result` is what a get returned (None for a missing key).
"""

from __future__ import annotations

import re
from typing import Any, Optional

Op = dict[str, Any]
State = Optional[str]

_TOKEN = re.compile(r"^[^,]+,$")


def _step(state: State, op: Op) -> tuple[bool, State]:
    kind = op["kind"]
    if kind == "put":
        return True, op["value"]
    if kind == "append":
        return True, (state or "") + op["value"]
    if kind == "get":
        return op["result"] == state, state
    raise ValueError(f"unknown kind {kind!r}")


def _prune(ops: list[Op]) -> list[Op]:
    """Operations the search can leave out without changing the verdict: an open read, and an open
    write whose value no read returned (written values are unique, so a read ordered after it would
    contain it). Without this, every subset of the unseen open writes is a separate search state."""
    results = [o["result"] for o in ops if o["kind"] == "get" and o["ret"] is not None and o["result"] is not None]
    # If every written value is one comma-terminated token, every state is a run of whole tokens,
    # so a value is seen only where it starts a token: "3," is not in "13,".
    tokens = all(o["kind"] == "get" or _TOKEN.match(o["value"]) for o in ops)

    def seen(r: str, v: str) -> bool:
        return ("," + v) in ("," + r) if tokens else v in r

    out = []
    for o in ops:
        if o["ret"] is not None:
            out.append(o)
        elif o["kind"] == "get":
            continue
        elif o["value"] == "" or any(seen(r, o["value"]) for r in results):
            out.append(o)
    return out


class _Entry:
    __slots__ = ("op", "is_call", "match", "prev", "next")

    def __init__(self, op: int, is_call: bool) -> None:
        self.op = op
        self.is_call = is_call
        self.match: Optional[_Entry] = None
        self.prev: Optional[_Entry] = None
        self.next: Optional[_Entry] = None


def check_key(all_ops: list[Op], budget: int = 2_000_000) -> Optional[bool]:
    """Check one key's operations. None when the search budget runs out."""
    ops = _prune(all_ops)
    events: list[tuple[int, int, _Entry]] = []
    for i, op in enumerate(ops):
        call = _Entry(i, True)
        events.append((op["call"], len(events), call))
        if op["ret"] is not None:
            ret = _Entry(i, False)
            call.match = ret
            events.append((op["ret"], len(events), ret))
    # Stable by position, as Array.prototype.sort is in the TypeScript.
    events.sort(key=lambda e: (e[0], e[1]))
    head = _Entry(-1, False)
    tail = head
    for _, _, ev in events:
        ev.prev = tail
        tail.next = ev
        tail = ev
    returns_left = sum(1 for o in ops if o["ret"] is not None)

    def lift(e: _Entry) -> None:
        nonlocal returns_left
        e.prev.next = e.next  # type: ignore[union-attr]
        if e.next:
            e.next.prev = e.prev
        if e.match:
            e.match.prev.next = e.match.next  # type: ignore[union-attr]
            if e.match.next:
                e.match.next.prev = e.match.prev
            returns_left -= 1

    def unlift(e: _Entry) -> None:
        nonlocal returns_left
        if e.match:
            e.match.prev.next = e.match  # type: ignore[union-attr]
            if e.match.next:
                e.match.next.prev = e.match
            returns_left += 1
        e.prev.next = e  # type: ignore[union-attr]
        if e.next:
            e.next.prev = e

    linearized = 0  # bit i: ops[i] is linearized
    memo: set[tuple[int, State, bool]] = set()
    stack: list[tuple[_Entry, State]] = []
    state: State = None
    entry: Optional[_Entry] = head.next
    steps = 0
    while returns_left > 0:
        steps += 1
        if steps > budget:
            return None
        if entry is None or not entry.is_call:
            # Only open calls remain ahead, or a return whose operation is not yet linearized:
            # something earlier must move.
            if not stack:
                return False
            top, state = stack.pop()
            linearized &= ~(1 << top.op)
            unlift(top)
            entry = top.next
            continue
        ok, nxt = _step(state, ops[entry.op])
        if ok:
            lin = linearized | (1 << entry.op)
            k = (lin, nxt, nxt is None)
            if k not in memo:
                memo.add(k)
                stack.append((entry, state))
                state = nxt
                linearized = lin
                lift(entry)
                entry = head.next
                continue
        entry = entry.next
    return True


def check_history(history: list[Op], budget: int = 2_000_000) -> dict[str, Any]:
    """{"ok", "key" (the failing key, when not ok), "inconclusive", "keys", "ops", "open"}."""
    by_key: dict[str, list[Op]] = {}
    open_ = 0
    for op in history:
        if op["ret"] is None:
            open_ += 1
        by_key.setdefault(op["key"], []).append(op)
    inconclusive = False
    for key in sorted(by_key):
        r = check_key(by_key[key], budget)
        if r is False:
            return {"ok": False, "key": key, "inconclusive": inconclusive, "keys": len(by_key), "ops": len(history), "open": open_}
        if r is None:
            inconclusive = True
    return {"ok": True, "inconclusive": inconclusive, "keys": len(by_key), "ops": len(history), "open": open_}
