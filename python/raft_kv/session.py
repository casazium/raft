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

With TLS a client has a name (raft_kv.tls), and its entries carry it as the session's owner:

    {"register": {"max": m, "idle": i, "owner": name, "each": e}, "at": t}
    {"session": {"client": id, "seq": n, "owner": name}, "command": c, "at": t}

A command is taken only from the session's owner, and from nobody for a session without one, or the other way round: it fails
with WrongSession, and neither the session nor its last use changes. Ids are a counter, so anyone can guess another's. Without this, whoever did
could read its last result, or send its next command first, and the client was told that its own had been done.
A client has at most `each` sessions. One more takes the place of its own least recently used, if that is idle, and
is refused with SessionLimit if not, whatever room the table has.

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
client already heard back about it, or gave up on it, and nobody is waiting. Outcomes include failures: if the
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
#: Longest name of a session's owner accepted.
MAX_OWNER = 64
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
    with snapshot data that has one no snapshot is taken. JSON-ready includes
    depth: a result nests at most RESULT_DEPTH (505) levels, or is BadResult, and snapshot() at most
    SNAPSHOT_DEPTH (508), or no snapshot is taken (storage.MAX_STORED_DEPTH, less what
    holds them). Without one a server goes on, says so (event snapshot_failed), and keeps its whole
    log, which grows. So check a command from a client before the state takes anything from it: a
    number too large for JSON, once it is in the state, may stay there. query(q), optional, answers a read sent by a remote client (q is JSON data).
    """

    def apply(self, command: Any) -> Any: ...

    def snapshot(self) -> Any: ...

    def restore(self, data: Any) -> None: ...


class Outcome:
    """What applying an entry came to: a result, or an error (kind, message), and the exception
    itself when it was raised just now rather than recorded earlier. One that is not `recorded` is for who asked alone."""

    __slots__ = ("result", "error", "exc", "recorded")

    def __init__(self, result: Any = None, error: Optional[tuple[str, str]] = None, exc: Optional[BaseException] = None, recorded: bool = True) -> None:
        self.recorded = recorded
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


#: What the program's own functions raise to end the program, which goes on up. All else that they raise is an answer, CancelledError and
#: GeneratorExit too, which are no Exception (DECISIONS.md, "What the program raises reaches who asked").
ENDS_PROGRAM = (KeyboardInterrupt, SystemExit)


def error_text(e: BaseException) -> str:
    """What an exception of the program's says, as message(). Never raises, though str(e) can: for one that holds an integer of over 4,300
    digits, say, which a client can have an apply() that refuses it put there."""
    try:
        return message(f"{type(e).__name__}: {e}")
    except ENDS_PROGRAM:
        raise
    except BaseException:
        return f"{type(e).__name__}, whose text cannot be made"


def _ms(v: Any) -> bool:
    return type(v) is int and 0 <= v <= MAX_MS


def _owner(o: Any) -> bool:
    return type(o) is str and 0 < len(o) <= MAX_OWNER and utf8_ready(o)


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
        return (type(r) is dict and r.keys() <= {"max", "idle", "owner", "each"} and "max" in r and type(r["max"]) is int
                and r["max"] >= 1 and ("idle" not in r or _ms(r["idle"]))
                and (_owner(r["owner"]) and type(r.get("each")) is int and r["each"] >= 1 if "owner" in r else "each" not in r))
    if keys == {"session", "command"}:
        s = e["session"]
        if type(s) is not dict or "owner" in s and not _owner(s["owner"]):
            return False
        return s.keys() - {"owner"} == {"client", "seq"} and valid_client_id(s["client"]) and type(s["seq"]) is int and s["seq"] > 0
    return False


class Sessions:
    """A state machine with a session table in front of it."""

    def __init__(self, app: StateMachine) -> None:
        self.app = app
        # client id -> [seq, outcome as JSON, last used (ms), owner or None]; order is least recently used first.
        self._table: OrderedDict[str, list[Any]] = OrderedDict()
        # owner -> the ids of its sessions, in the same order
        self._owned: dict[str, OrderedDict[str, None]] = {}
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
            owner = r.get("owner")
            while owner is not None and len(mine := self._owned.get(owner, ())) >= r["each"]:
                if not self._evict(next(iter(mine)), idle):
                    return Outcome(error=("SessionLimit", f"{owner} has {len(mine)} sessions, all used in the last {idle} ms"))
            while len(self._table) >= r["max"]:
                if not self._evict(next(iter(self._table)), idle):
                    return Outcome(error=("SessionLimit", f"{len(self._table)} sessions, all used in the last {idle} ms"))
            self._issued += 1
            cid = str(self._issued)
            self._add(cid, [0, None, self._now, owner])
            return Outcome(result=cid)
        cid, seq = entry["session"]["client"], entry["session"]["seq"]
        s = self._table.get(cid)
        if s is None:
            return Outcome(error=("SessionExpired", f"no session {cid}: never registered, or evicted"))
        if s[3] != entry["session"].get("owner"):
            return Outcome(error=("WrongSession", f"session {cid} is another client's"))
        self._table.move_to_end(cid)
        if s[3] is not None:
            self._owned[s[3]].move_to_end(cid)
        s[2] = self._now
        if seq <= s[0]:
            self.duplicates += 1
            if seq < s[0]:
                return Outcome(error=("StaleCommand", f"seq {seq} is older than {s[0]}, already answered"))
            rec = s[1]
            return Outcome(error=tuple(rec["error"])) if "error" in rec else Outcome(result=rec["ok"])
        out = self._run(entry["command"])
        if not out.recorded:
            return out
        s[0] = seq
        s[1] = {"error": list(out.error)} if out.error else {"ok": out.result}
        return out

    def _add(self, cid: str, session: list[Any]) -> None:
        self._table[cid] = session
        if session[3] is not None:
            self._owned.setdefault(session[3], OrderedDict())[cid] = None

    def _evict(self, cid: str, idle: int) -> bool:
        """Forget a session, unless it was used within `idle`, which refuses a registration."""
        used, owner = self._table[cid][2:]
        if self._now - used < idle:
            self.refused += 1
            return False
        del self._table[cid]
        if owner is not None:
            mine = self._owned[owner]
            del mine[cid]
            if not mine:
                del self._owned[owner]
        self.evicted += 1
        return True

    def _run(self, command: Any) -> Outcome:
        """What is raised that is no Exception is not recorded. Older versions let it through before they came to that, and what a snapshot of
        theirs lacks, or a server of theirs, may be in no other's: a repeat of the command would be applied by some of the servers only."""
        try:
            result = self.app.apply(command)
        except ENDS_PROGRAM:
            raise
        except BaseException as e:
            return Outcome(error=("CommandFailed", error_text(e)), exc=e, recorded=isinstance(e, Exception))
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
        except ENDS_PROGRAM:
            raise
        except BaseException as e:  # a result with code of its own, a lazy dict say
            return Outcome(error=("BadResult", f"applied, but the result is not JSON: {error_text(e)}"), recorded=isinstance(e, Exception))

    def snapshot(self) -> Any:
        # A session without an owner is written as before there were any.
        return {"app": self.app.snapshot(), "issued": self._issued, "now": self._now,
                "sessions": [[c, *(s if s[3] is not None else s[:3])] for c, s in self._table.items()]}

    def restore(self, data: Any) -> None:
        # A snapshot from before the clock has no "now" and three fields a session: time 0.
        self.app.restore(data["app"])
        self._issued = data["issued"]
        self._now = data.get("now", 0)
        self._table, self._owned = OrderedDict(), {}
        for cid, seq, outcome, *more in data["sessions"]:
            self._add(cid, [seq, outcome, more[0] if more else 0, more[1] if len(more) > 1 else None])

    def __len__(self) -> int:
        return len(self._table)


def _clip(v: Any) -> str:
    s = repr(v)
    return s if len(s) <= 100 else s[:100] + "..."
