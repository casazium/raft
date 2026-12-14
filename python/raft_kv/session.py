"""Client sessions (dissertation section 6.3): a retried command takes effect once.

A client registers a session, gets its id back, then numbers its commands 1, 2, 3, ... and retries each one with the
same number until it hears back. The log may then hold a command more than once; the replicated
session table makes every copy after the first return the first one's result instead of applying
again. (src/kv.ts does the same for the simulator's store, inside the store; here it wraps any
state machine.)

What goes in the log is an envelope, so sessions and the application never confuse each other:

    {"command": c}                                  in-process propose(): no session
    {"register": {"max": m, "idle": i, "at": t}}    open a session; its result is the new id
    {"session": {"client": id, "seq": n}, "command": c, "at": t}

`at` is the proposing server's wall clock in milliseconds and `idle` a time in milliseconds; both
are optional, for entries written before they existed (an entry without `at` leaves the clock
where it was, and a register without `idle` evicts as it used to).

Ids are handed out by the table itself, from a counter that is part of the replicated state ("1",
"2", ...), so an id is never handed out twice. (A client that picked its own id could register it
again after it was evicted, get a fresh session at seq 0, and have a retried command apply a second
time.) A registration whose answer is lost and is retried opens a second session; the unused one
is evicted in time.

A command from a session the table does not hold fails with SessionExpired and is not applied:
either the client never registered, or its session was evicted, and in either case the table can
no longer tell whether an earlier copy of this command was applied.

The table holds at most `max` sessions, the limit carried in the register entry. A register entry
that finds it full evicts least recently used sessions until there is room, but only sessions idle
for at least `idle`; if the next in line was used more recently, the registration is refused with
SessionLimit and no id is handed out (sessions it already evicted stay evicted: a register whose
`max` is below the table's size can do both). So a client cannot evict a session that is in use, however
many it registers: the most a flood of registrations can do is fill the table and have further
registrations refused. (Before, eviction was by count alone, and any client could register
sessions until it had evicted everyone else's.)

Time here is the table's own clock, moved only by the log, so every replica evicts the same
sessions even if their own clocks and settings differ; `max` and `idle` are in the entry for the
same reason. The clock takes each entry's `at` but never goes back, and after the first `at` it
moves at most MAX_STEP_MS (an hour) per entry. A session's last use is the clock when its
register or latest command, repeats included, was applied.

So the guarantee assumes the leaders' clocks agree to well within `idle`:
- a leader whose clock is ahead by `idle` or more makes every session look idle, including ones in
  use, and a flood of registrations can then evict them;
- the clock then stays ahead of the next leaders' until they catch up, and meanwhile sessions do
  not age, so a full table refuses registrations for that long. Without the step limit one entry
  stamped years ahead would make that permanent; with it, each such entry adds at most an hour;
- a leader whose clock is behind does the same: sessions do not age until it catches up.
A cluster quiet for more than an hour lags real time afterwards, by the quiet time less an hour
per entry, which only delays evictions.

Sessions last used before the clock existed (an old log or snapshot) have last use 0, so the first
stamped entry finds them idle; one command from a session sets it.

Each session holds one command at a time: its latest seq and the outcome. A seq at or below it is
a repeat: the latest gets the recorded outcome, an older one fails with StaleCommand, since the
client already heard back about it and nobody is waiting. Outcomes include failures: if the
application raised, every repeat gets the same error rather than a second attempt. A result that
is not JSON-ready (including a string with a lone surrogate, which UTF-8 cannot hold) is recorded
as BadResult: the command did take effect, but its result is lost.
"""

from __future__ import annotations

import json
from collections import OrderedDict
from typing import Any, Optional, Protocol

from .storage import MAX_STORED_DEPTH
from .wire import within_depth

#: Largest timestamp or idle time accepted, in ms (about 285,000 years): bounds the arithmetic.
MAX_MS = 1 << 53
#: Most the table's clock moves for one entry, after its first: one wrong clock costs at most this.
MAX_STEP_MS = 3_600_000

#: Longest client id accepted.
MAX_CLIENT_ID = 64
#: The deepest a result or snapshot() may nest: storage's bound, less the levels that hold each in a
#: stored checkpoint (checkpoint, state, snapshot, data; then sessions, row and record for a result,
#: or "app" for the state machine's snapshot).
RESULT_DEPTH = MAX_STORED_DEPTH - 7
SNAPSHOT_DEPTH = MAX_STORED_DEPTH - 4


class StateMachine(Protocol):
    """The replicated application. Every server applies the same commands in the same order.

    apply() must be deterministic and must not mutate its argument; if it raises, it must leave the
    state as it was, and the error is the command's outcome. Its result must be JSON-ready.
    snapshot() returns JSON-ready data for everything applied so far; restore() replaces the state
    with such data. JSON-ready includes UTF-8: no string with a lone surrogate (chr(0xD800), say),
    which commands cannot carry in but an application can make. A result with one is BadResult;
    snapshot data with one stops the server, at every replica's next snapshot. JSON-ready includes
    depth: a result nests at most RESULT_DEPTH (505) levels, or is BadResult, and snapshot() at most
    SNAPSHOT_DEPTH (508), or the server stops the same way (storage.MAX_STORED_DEPTH, less what
    holds them). query(q), optional, answers a read sent by a remote client (q is JSON data).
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
    return type(c) is str and 0 < len(c) <= MAX_CLIENT_ID and utf8_ready(c)


def utf8_ready(s: str) -> bool:
    """Whether s can be written as UTF-8, which the log and the wire use: no lone surrogates."""
    try:
        s.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def message(s: str) -> str:
    """An error message as text the log and the wire can carry: a lone surrogate becomes an escape."""
    return s if utf8_ready(s) else s.encode("utf-8", "backslashreplace").decode("utf-8")


def _ms(v: Any) -> bool:
    return type(v) is int and 0 <= v <= MAX_MS


def is_envelope(e: Any) -> bool:
    if type(e) is not dict:
        return False
    if "at" in e and not _ms(e["at"]):
        return False
    keys = e.keys() - {"at"}
    if e.keys() == {"command"}:
        return True
    if keys == {"register"}:
        r = e["register"]
        return (type(r) is dict and r.keys() <= {"max", "idle"} and "max" in r and type(r["max"]) is int
                and r["max"] >= 1 and ("idle" not in r or _ms(r["idle"])))
    if keys == {"session", "command"}:
        s = e["session"]
        return type(s) is dict and s.keys() == {"client", "seq"} and valid_client_id(s["client"]) and type(s["seq"]) is int and s["seq"] > 0
    return False


class Sessions:
    """A state machine with a session table in front of it."""

    def __init__(self, app: StateMachine) -> None:
        self.app = app
        # client id -> [seq, outcome as JSON, last used (ms)]; order is least recently used first.
        self._table: OrderedDict[str, list[Any]] = OrderedDict()
        self._issued = 0  # ids handed out so far
        self._now = 0  # the largest `at` applied (ms)
        self.duplicates = 0
        self.evicted = 0
        self.refused = 0

    def apply(self, entry: Any) -> Outcome:
        if not is_envelope(entry):
            return Outcome(error=("BadEntry", f"not a command envelope: {_clip(entry)}"))
        if "session" not in entry and "register" not in entry:
            return self._run(entry["command"])
        if "at" in entry:
            at = entry["at"]
            self._now = at if self._now == 0 else max(self._now, min(at, self._now + MAX_STEP_MS))
        if "register" in entry:
            r = entry["register"]
            idle = r.get("idle", 0)
            while len(self._table) >= r["max"]:
                oldest = next(iter(self._table.values()))
                if self._now - oldest[2] < idle:
                    self.refused += 1
                    return Outcome(error=("SessionLimit", f"{len(self._table)} sessions, all used in the last {idle} ms"))
                self._table.popitem(last=False)
                self.evicted += 1
            self._issued += 1
            cid = str(self._issued)
            self._table[cid] = [0, None, self._now]
            return Outcome(result=cid)
        cid, seq = entry["session"]["client"], entry["session"]["seq"]
        s = self._table.get(cid)
        if s is None:
            return Outcome(error=("SessionExpired", f"no session {cid}: never registered, or evicted"))
        self._table.move_to_end(cid)
        s[2] = self._now
        if seq <= s[0]:
            self.duplicates += 1
            if seq < s[0]:
                return Outcome(error=("StaleCommand", f"seq {seq} is older than {s[0]}, already answered"))
            rec = s[1]
            return Outcome(error=tuple(rec["error"])) if "error" in rec else Outcome(result=rec["ok"])
        out = self._run(entry["command"])
        s[0] = seq
        s[1] = {"error": list(out.error)} if out.error else {"ok": out.result}
        return out

    def _run(self, command: Any) -> Outcome:
        try:
            result = self.app.apply(command)
        except Exception as e:
            return Outcome(error=("CommandFailed", message(f"{type(e).__name__}: {e}")), exc=e)
        try:
            # The table keeps it 7 levels down in the stored checkpoint (checkpoint, state, snapshot,
            # data, sessions, row, record): deeper, and storage refuses the snapshot, at every
            # replica. Checked before json, which fails at a depth that depends on the version, so
            # every replica records the same error.
            if not within_depth(result, RESULT_DEPTH):
                return Outcome(error=("BadResult", f"applied, but the result nests deeper than {RESULT_DEPTH} levels"))
            # Recorded results must survive a snapshot, so the first answer and a repeat's agree, and
            # a snapshot is UTF-8: a lone surrogate (UnicodeEncodeError, a ValueError) is refused too.
            text = json.dumps(result, ensure_ascii=False, allow_nan=False)
            text.encode("utf-8")
            return Outcome(result=json.loads(text))
        except (TypeError, ValueError, RecursionError) as e:
            return Outcome(error=("BadResult", f"applied, but the result is not JSON: {e}"))

    def snapshot(self) -> Any:
        return {"app": self.app.snapshot(), "issued": self._issued, "now": self._now,
                "sessions": [[c, s[0], s[1], s[2]] for c, s in self._table.items()]}

    def restore(self, data: Any) -> None:
        # A snapshot from before the clock has no "now" and three fields a session: time 0.
        self.app.restore(data["app"])
        self._issued = data["issued"]
        self._now = data.get("now", 0)
        self._table = OrderedDict((row[0], [row[1], row[2], row[3] if len(row) > 3 else 0]) for row in data["sessions"])

    def __len__(self) -> int:
        return len(self._table)


def _clip(v: Any) -> str:
    s = repr(v)
    return s if len(s) <= 100 else s[:100] + "..."
