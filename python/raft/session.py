"""Client sessions (dissertation section 6.3): a retried command takes effect once.

A client registers a session, gets its id back, then numbers its commands 1, 2, 3, ... and retries each one with the
same number until it hears back. The log may then hold a command more than once; the replicated
session table makes every copy after the first return the first one's result instead of applying
again. (src/kv.ts does the same for the simulator's store, inside the store; here it wraps any
state machine.)

What goes in the log is an envelope, so sessions and the application never confuse each other:

    {"command": c}                                  in-process propose(): no session
    {"register": {"max": m}}                        open a session; its result is the new id
    {"session": {"client": id, "seq": n}, "command": c}

Ids are handed out by the table itself, from a counter that is part of the replicated state ("1",
"2", ...), so an id is never handed out twice. (A client that picked its own id could register it
again after it was evicted, get a fresh session at seq 0, and have a retried command apply a second
time.) A registration whose answer is lost and is retried opens a second session; the unused one
is evicted in time.

A command from a session the table does not hold fails with SessionExpired and is not applied:
either the client never registered, or its session was evicted, and in either case the table can
no longer tell whether an earlier copy of this command was applied. Sessions are evicted least
recently used first once there are more than `max`, the limit carried in the register entry that
opened the newest one. The limit is in the log, not in each server's configuration, so every
replica evicts the same ones even if their settings differ. (The dissertation expires sessions by time, using leader timestamps
in the log; counting needs no clock.)

Each session holds one command at a time: its latest seq and the outcome. A seq at or below it is
a repeat: the latest gets the recorded outcome, an older one fails with StaleCommand, since the
client already heard back about it and nobody is waiting. Outcomes include failures: if the
application raised, every repeat gets the same error rather than a second attempt. A result that
is not JSON-ready is recorded as BadResult: the command did take effect, but its result is lost.
"""

from __future__ import annotations

import json
from collections import OrderedDict
from typing import Any, Optional, Protocol

#: Longest client id accepted.
MAX_CLIENT_ID = 64


class StateMachine(Protocol):
    """The replicated application. Every server applies the same commands in the same order.

    apply() must be deterministic and must not mutate its argument; if it raises, it must leave the
    state as it was, and the error is the command's outcome. Its result must be JSON-ready.
    snapshot() returns JSON-ready data for everything applied so far; restore() replaces the state
    with such data. query(q), optional, answers a read sent by a remote client (q is JSON data).
    """

    def apply(self, command: Any) -> Any: ...

    def snapshot(self) -> Any: ...

    def restore(self, data: Any) -> None: ...


class Outcome:
    """What applying an entry came to: a result, or an error (kind, message), and the exception
    itself when it was raised just now rather than recorded earlier."""

    __slots__ = ("result", "error", "exc")

    def __init__(self, result: Any = None, error: Optional[tuple[str, str]] = None, exc: Optional[BaseException] = None) -> None:
        self.result = result
        self.error = error
        self.exc = exc


def valid_client_id(c: Any) -> bool:
    return type(c) is str and 0 < len(c) <= MAX_CLIENT_ID


def is_envelope(e: Any) -> bool:
    if type(e) is not dict:
        return False
    if e.keys() == {"command"}:
        return True
    if e.keys() == {"register"}:
        r = e["register"]
        return type(r) is dict and r.keys() == {"max"} and type(r["max"]) is int and r["max"] >= 1
    if e.keys() == {"session", "command"}:
        s = e["session"]
        return type(s) is dict and s.keys() == {"client", "seq"} and valid_client_id(s["client"]) and type(s["seq"]) is int and s["seq"] > 0
    return False


class Sessions:
    """A state machine with a session table in front of it."""

    def __init__(self, app: StateMachine) -> None:
        self.app = app
        # client id -> [seq, outcome as JSON]; order is least recently used first.
        self._table: OrderedDict[str, list[Any]] = OrderedDict()
        self._issued = 0  # ids handed out so far
        self.duplicates = 0
        self.evicted = 0

    def apply(self, entry: Any) -> Outcome:
        if not is_envelope(entry):
            return Outcome(error=("BadEntry", f"not a command envelope: {_clip(entry)}"))
        if "register" in entry:
            self._issued += 1
            cid = str(self._issued)
            self._table[cid] = [0, None]
            while len(self._table) > entry["register"]["max"]:
                self._table.popitem(last=False)
                self.evicted += 1
            return Outcome(result=cid)
        if "session" not in entry:
            return self._run(entry["command"])
        cid, seq = entry["session"]["client"], entry["session"]["seq"]
        s = self._table.get(cid)
        if s is None:
            return Outcome(error=("SessionExpired", f"no session {cid}: never registered, or evicted"))
        self._table.move_to_end(cid)
        if seq <= s[0]:
            self.duplicates += 1
            if seq < s[0]:
                return Outcome(error=("StaleCommand", f"seq {seq} is older than {s[0]}, already answered"))
            rec = s[1]
            return Outcome(error=tuple(rec["error"])) if "error" in rec else Outcome(result=rec["ok"])  # type: ignore[arg-type]
        out = self._run(entry["command"])
        s[0] = seq
        s[1] = {"error": list(out.error)} if out.error else {"ok": out.result}
        return out

    def _run(self, command: Any) -> Outcome:
        try:
            result = self.app.apply(command)
        except Exception as e:
            return Outcome(error=("CommandFailed", f"{type(e).__name__}: {e}"), exc=e)
        try:
            # Recorded results must survive a snapshot, so the first answer and a repeat's agree.
            return Outcome(result=json.loads(json.dumps(result, allow_nan=False)))
        except (TypeError, ValueError, RecursionError) as e:
            return Outcome(error=("BadResult", f"applied, but the result is not JSON: {e}"))

    def snapshot(self) -> Any:
        return {"app": self.app.snapshot(), "issued": self._issued, "sessions": [[c, s[0], s[1]] for c, s in self._table.items()]}

    def restore(self, data: Any) -> None:
        self.app.restore(data["app"])
        self._issued = data["issued"]
        self._table = OrderedDict((c, [seq, rec]) for c, seq, rec in data["sessions"])

    def __len__(self) -> int:
        return len(self._table)


def _clip(v: Any) -> str:
    s = repr(v)
    return s if len(s) <= 100 else s[:100] + "..."
