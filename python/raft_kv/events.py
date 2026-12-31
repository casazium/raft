"""What happens to a server, as it happens: elections, changes of membership, snapshots, peers that go and come, a disk or an event
loop that is slow, and who is refused. Each is one record of the standard library's logging, with a sentence for people and the
same as fields for programs: record.raft is {"event": its name, "server": this server's id, ...}. JsonLines writes both as one
line of JSON.

These go to the logger "raft_kv.events"; what the operator must act on goes to "raft_kv.server", as before, with fields too.
Nothing is logged for a request, an entry or a message that went well, and of these events about one thing (_Room) at most BURST at once and one
each EVERY seconds after, each no longer than LONG: so neither a fault that lasts nor a hostile client fills a disk. The last of what repeats is always logged, if late.
"""

from __future__ import annotations

import json
import logging
import time
from typing import TYPE_CHECKING, Any, Callable, Concatenate, Optional, ParamSpec

from .errors import Forbidden, RaftError, SessionLimit
from .session import ENDS_PROGRAM
from .tls import Ending, Keys, Shown
from .types import NodeId, _short

if TYPE_CHECKING:
    from .node import NodeView
    from .server import Server

log = logging.getLogger("raft_kv.events")

#: Of events about one thing: so many at once, and then one each EVERY seconds.
BURST = 20
EVERY = 10.0
#: The most characters of an event's sentence, or of a text in its fields. Some come from whoever sent them.
LONG = 500
#: A server without a leader says so after so many seconds, then after twice as many, and at last each NO_LEADER_MAX.
NO_LEADER = 2.0
NO_LEADER_MAX = 60.0
#: Seconds between ticks (raft_kv.server.LATE_EVERY).
TICK = 0.1
#: A sync that has run this long, in seconds, hangs, when the server's copy_limit does not say.
HUNG = 5.0
#: A connection to a peer that has lasted so many seconds is one, though nothing was heard on it: followers have nothing to say to each other.
LASTED = 1.0
#: And a peer that there was no connection to for so long after the start is gone.
MISSING = 3.0
#: Seconds after which it is said again of a certificate that it ends soon, or has ended, and of a disk that it fills.
AGAIN = 86400.0
#: Clients' certificates are looked at each CLIENTS_EVERY seconds, and at most CLIENTS_AT_ONCE told of: the rest the next time.
CLIENTS_EVERY = 10.0
CLIENTS_AT_ONCE = 10


def fields(event: str, server: NodeId, **more: Any) -> dict[str, Any]:
    """logging's `extra` for one event."""
    return {"raft": {"event": event, "server": server, **more}}


def when(at: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(at))


def about(seconds: float) -> str:
    """A time in days, or if it is under two, in hours or minutes."""
    return f"{seconds / 86400:.0f} days" if seconds >= 2 * 86400 else f"{seconds / 3600:.0f} hours" if seconds >= 7200 else f"{seconds / 60:.0f} minutes"


def amount(n: float) -> str:
    """So many bytes, in words."""
    for unit in ("bytes", "kB", "MB", "GB"):
        if n < 999.5:
            break
        n /= 1000
    else:
        unit = "TB"
    return f"{n:.0f} {unit}" if n >= 99.5 or unit == "bytes" else f"{n:.1f} {unit}"


def _plain(text: str, long: int = LONG) -> str:
    """At most `long` characters, and all on one line: what cannot be printed is escaped, as repr() does."""
    text = text if len(text) <= long else text[:long - 3] + "..."
    return text if text.isprintable() else "".join(c if c.isprintable() else repr(c)[1:-1] for c in text)


P = ParamSpec("P")


def _harmless(f: Callable[Concatenate["Events", P], None]) -> Callable[Concatenate["Events", P], None]:
    """A fault in the watching is logged, once, and is no fault of the server's: these are called from its loop, its timers and its connections."""
    def g(self: "Events", /, *a: P.args, **k: P.kwargs) -> None:
        try:
            f(self, *a, **k)
        except ENDS_PROGRAM:
            raise
        except BaseException:
            if not self.broken:
                self.broken = True
                try:
                    log.exception("server %s: could not tell what happened (%s)", self.id, f.__name__)
                except ENDS_PROGRAM:
                    raise
                except BaseException:
                    pass  # as in _log
    return g


class JsonLines(logging.Formatter):
    """One line of JSON for each record, any logger's: time (UTC), level, logger, the event's fields if it has them, message, and
    error, the traceback, if there is one. In ASCII, so that nothing in it can end the line or move a terminal's cursor."""

    def format(self, record: logging.LogRecord) -> str:
        at = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))
        out: dict[str, Any] = {"time": f"{at}.{int(record.created * 1000) % 1000:03d}Z", "level": record.levelname, "logger": record.name}
        more = getattr(record, "raft", None)
        if type(more) is dict:
            out.update(more)
        out["message"] = record.getMessage()
        if record.exc_info:
            out["error"] = self.formatException(record.exc_info)
        return json.dumps(out, default=repr)


class _Room:
    """How many more events about one thing may be logged now, and the last of those that may not yet."""

    def __init__(self, now: float) -> None:
        self.left = float(BURST)
        self.at = now
        self.waits: Optional[tuple[float, int, str, str, dict[str, Any]]] = None
        self.unlogged = 0

    def take(self, now: float) -> bool:
        self.left = min(float(BURST), self.left + (now - self.at) / EVERY)
        self.at = now
        if self.left < 1:
            return False
        self.left -= 1
        return True


class _Peer:
    """What was last said of a peer: "up", "silent" or "gone"; None: nothing yet. Since when, and why it was last without a connection."""

    def __init__(self, now: float) -> None:
        self.state: Optional[str] = None
        self.since = now
        self.why = "no connection was tried"


class Events:
    """Watches one server, on its event loop: started() first, seen() after every batch, tick() every TICK seconds or so."""

    def __init__(self, s: "Server") -> None:
        self._s = s
        self.id = s.id
        self.broken = False
        self._rooms: dict[str, _Room] = {}
        self._v: Optional["NodeView"] = None  # as of the last batch
        self._led_by: Optional[NodeId] = None  # the leader last said
        self._timeouts = 0  # the server's election_timeouts when it last had a leader
        self._no_leader = NO_LEADER
        self._voters_at: Optional[int] = None  # the index of a change of voters said and not yet committed
        self._ends = (0, 0, 0)  # catch-ups ended, by how
        self._catches: Optional[NodeId] = None  # the last server that was to be caught up
        self._hung = False
        # The last tick, and the last time the loop was found to have been held: what seemed slow or silent until then may have been this server.
        self._ticked = float("-inf")
        self._held_at = float("-inf")
        #: The index of the last snapshot put in place of this server's state.
        self.restored: Optional[int] = None
        #: The snapshots being sent: to whom, the index of the last, since when.
        self.sending: dict[NodeId, tuple[int, float]] = {}
        self._peers: dict[NodeId, _Peer] = {}
        #: The keys looked at last, and of each file of theirs that was told of, whether it had ended, and when it was told.
        self._keys: Optional[Keys] = None
        self._told: dict[str, tuple[bool, float]] = {}
        #: The same of clients' certificates, by name, serial and end; and when to look at them next.
        self._told_of: dict[tuple[str, int, int], tuple[bool, float]] = {}
        self._clients_due = float("-inf")
        #: Once told that the disk fills: the free bytes there were, and when.
        self._filling: Optional[tuple[int, float]] = None
        #: Whether it was said that the disk's room cannot be told.
        self._untold = False

    # --- Saying it

    def say(self, level: int, event: str, text: str, about: Optional[str] = None, **more: Any) -> None:
        """Log an event, now or, if there were too many `about` the same (its name, if not given), once there is room, unless another came since."""
        now = self._s.now()
        room = self._rooms.setdefault(about or event, _Room(now))
        if room.waits is None and room.take(now):
            return self._log(level, event, text, more)
        room.unlogged += room.waits is not None
        room.waits = (now, level, event, text, more)

    def _flush(self, now: float, all: bool = False) -> None:
        for room in self._rooms.values():
            if room.waits is not None and (room.take(now) or all):
                at, level, event, text, more = room.waits
                n, room.waits, room.unlogged = room.unlogged, None, 0
                self._log(level, event, f"{text} ({now - at:.1f} s ago; {n} before it not logged)", {**more, "ago": round(now - at, 1), "unlogged": n})

    def _log(self, level: int, event: str, text: str, more: dict[str, Any]) -> None:
        try:
            more = {k: _plain(v) if isinstance(v, str) else v for k, v in more.items()}
            log.log(level, "server %s: %s", self.id, _plain(text), extra=fields(event, self.id, **more))
        except ENDS_PROGRAM:
            raise
        except BaseException:
            pass  # the program's own handler or filter: this server does not stop for its log

    # --- Its life

    @_harmless
    def started(self) -> None:
        s = self._s
        self._ticked = now = s.now()
        self._v = v = s.view()
        self.restored = None
        self._peers = {i: _Peer(now) for i in sorted(s.addresses) if i != s.id}
        self.say(logging.INFO, "started", f"started in term {v.term}, with entries to {v.last_log_index} and a snapshot to {v.snapshot_index}; voters {list(v.voters)}",
                 term=v.term, last=v.last_log_index, snapshot=v.snapshot_index, voters=list(v.voters), dir=s.storage.dir_id, cluster=s.storage.cluster)

    @_harmless
    def learned(self, i: NodeId, address: Any) -> None:
        if self._v is not None and i not in self._peers:
            self._peers[i] = _Peer(self._s.now())
        self.say(logging.INFO, "address", f"server {i} is looked for at {address[0]}:{address[1]} from now on", peer=i, address=list(address))

    @_harmless
    def stopped(self) -> None:
        if self._v is None:
            return  # it never started
        s = self._s
        why = None if s.failure is None else type(s.failure).__name__
        self._flush(s.now(), all=True)
        self.say(logging.INFO, "stopped", "stopped" if why is None else f"stopped for a fault: {why}", why=why)
        self._v = None

    # --- After each batch: roles, voters, snapshots

    @_harmless
    def seen(self, v: "NodeView") -> None:
        old = self._v
        if old is None or v == old:
            return
        self._v = v
        self._leaders(old, v)
        self._members(old, v)
        if v.snapshot_index > old.snapshot_index:
            size = self._s.storage.checkpoint_bytes
            if self.restored == v.snapshot_index:
                self.say(logging.INFO, "snapshot_received", f"took the leader's snapshot to {v.snapshot_index}, {size} bytes, in place of what it held",
                         index=v.snapshot_index, bytes=size, peer=v.leader_id)
            else:
                n = v.snapshot_index - old.snapshot_index
                self.say(logging.INFO, "snapshot_taken", f"took a snapshot to {v.snapshot_index}, of {n} more entries, {size} bytes",
                         index=v.snapshot_index, entries=n, bytes=size)

    def _leaders(self, old: "NodeView", v: "NodeView") -> None:
        s = self._s
        now = s.now()
        led, leads = old.role == "leader", v.role == "leader"
        if led and (not leads or v.term != old.term):
            self.sending.clear()
            level = logging.INFO
            if v.term == old.term and (s.id in v.voters or v.config_index > v.commit_index):
                if not self._waited(now - self.slow(), now):
                    why, text = "held", "this server was itself held, and heard no majority meanwhile"
                else:
                    level, why, text = logging.WARNING, "no majority", "no majority answered it for an election timeout"
            elif v.term == old.term:
                why, text = "removed", "it is no longer a voter"
            elif old.transfer_target is not None:
                why, text = "handed over", f"term {v.term} began while it handed over to server {old.transfer_target}"
            else:
                why, text = "newer term", f"it heard of term {v.term}"
            self.say(level, "stepped_down", f"leads term {old.term} no more: {text}", "leader", term=old.term, why=why, silent=self.silent(now))
            self._led_by = None
        elif self._led_by is not None and v.leader_id is None:
            peer, silent = self._led_by, self.silent(now)
            level, why, text = logging.WARNING, "silent", f"nothing from it for {silent.get(peer)} s"
            waited = self._waited(s.heard_at.get(peer, float("-inf")), now)
            if v.term > old.term and not (waited and v.voted_for == s.id):  # without pre_vote it begins the term itself once it has waited
                level, why, text = logging.INFO, "newer term", f"term {v.term} began"
            elif not waited:
                level, why, text = logging.INFO, "held", "this server was itself held, and heard nothing meanwhile"
            self.say(level, "leader_lost", f"follows server {peer} no more: {text}", "leader", peer=peer, term=old.term, why=why, silent=silent)
            self._led_by = None
        if v.leader_id is not None and v.leader_id != self._led_by:
            self._led_by = v.leader_id
            n = s.election_timeouts - self._timeouts
            if leads:
                self.say(logging.INFO, "elected", f"leads term {v.term}", "leader", term=v.term, last=v.last_log_index, timeouts=n)
            else:
                self.say(logging.INFO, "leader_known", f"follows server {v.leader_id} in term {v.term}", "leader", peer=v.leader_id, term=v.term, timeouts=n)
        if v.leader_id is not None:
            self._timeouts = s.election_timeouts

    def _members(self, old: "NodeView", v: "NodeView") -> None:
        if v.voters != old.voters:
            added, removed = sorted(set(v.voters) - set(old.voters)), sorted(set(old.voters) - set(v.voters))
            self._voters_at = v.config_index
            self.say(logging.INFO, "voters_changed", f"the voters are {list(v.voters)}, by entry {v.config_index}, not {list(old.voters)}", "voters",
                     voters=list(v.voters), added=added, removed=removed, index=v.config_index, term=v.term)
        if self._voters_at is not None and v.commit_index >= self._voters_at:
            self.say(logging.INFO, "voters_committed", f"entry {self._voters_at} is committed: the voters are {list(v.voters)}", "voters",
                     voters=list(v.voters), index=self._voters_at)
            self._voters_at = None
        self._catch_up_ended()
        for p in [p for p in self.sending if p not in v.voters and (v.catch_up is None or v.catch_up[0] != p)]:
            del self.sending[p]  # it is sent nothing more
        if v.transfer_target != old.transfer_target and v.role == old.role == "leader":
            if v.transfer_target is not None:
                self.say(logging.INFO, "transfer_started", f"hands over to server {v.transfer_target}", "transfer", peer=v.transfer_target, term=v.term)
            else:
                self.say(logging.WARNING, "transfer_failed", f"server {old.transfer_target} did not take over in time: this server leads on", "transfer",
                         peer=old.transfer_target, term=v.term)

    @_harmless
    def catches(self, peer: NodeId) -> None:
        """The node begins to catch a server up. Said now, not after the batch: if that one holds all already, an answer of its that
        waited can end it in the same batch, and then nothing would show that there had been one."""
        self._catch_up_ended()  # the one before
        self._catches = peer
        self.say(logging.INFO, "catch_up_started", f"catches server {peer} up, to make it a voter", "catch_up", peer=peer, last=self._s.view().last_log_index)

    def _catch_up_ended(self) -> None:
        st = self._s._node().stats
        ends = (st.catch_up_promotions, st.catch_up_aborts, st.catch_up_drops)
        if ends != self._ends:
            how = next(h for h, a, b in zip(("promoted", "given up", "left office"), ends, self._ends) if a != b)
            self.say(logging.INFO if how == "promoted" else logging.WARNING, "catch_up_ended", f"catching up server {self._catches} ended: {how}", "catch_up",
                     peer=self._catches, end=how)
            self._ends = ends

    @_harmless
    def change_refused(self, what: str, asked: Any, why: Optional[str] = None) -> None:
        """A change of members or leader that this server was asked for and did not begin."""
        why = why or self.why_not(what, asked)
        self.say(logging.WARNING, "change_refused", f"refused {what} {asked}: {why}", what=what, asked=asked, why=why)

    def why_not(self, what: str, asked: Any) -> str:
        """Why the node did not begin a change, as it stands now."""
        v = self._s.view()
        if v.role != "leader":
            why = "it does not lead"
        elif v.transfer_target is not None:
            why = f"it is handing over to server {v.transfer_target}"
        elif what == "transfer_leadership":
            behind = self._s._lags(asked) if asked in v.voters else None
            why = (f"server {asked} is not another voter" if behind is None else
                   f"server {asked} is behind: it has commands to apply for about {behind:.1f} s, and as the leader it would answer none before that")
        elif v.catch_up is not None and what == "add_server":
            why = f"it is catching up server {v.catch_up[0]}"
        elif v.config_index > v.commit_index or not self._s._node().committed_in_term():
            why = "the last change, or its first entry as leader, is not committed yet"
        else:
            why = f"with voters {list(v.voters)} it is no change of one server"
        return why

    @_harmless
    def admin(self, client: Optional[str], do: str, id: NodeId) -> None:
        """A remote administrator asks for a change, whatever comes of it."""
        who = "a client" if client is None else f"client {client}"
        about = "admin" if self._s.admins == "anyone" else f"admin {client}"  # so that none of those named hides another; "anyone" may be any number
        self.say(logging.INFO, "admin", f"{who} asks to {do} server {id}", about, client=client, do=do, peer=id)

    @_harmless
    def snapshot_failed(self, why: str) -> None:
        self.say(logging.ERROR, "snapshot_failed", f"took no snapshot, and keeps its whole log, which grows until it can: {why}", why=why)

    @_harmless
    def handing_over(self, to: NodeId) -> None:
        self.say(logging.INFO, "handing_over", f"asks server {to} to lead, as its own snapshot is due and may take too long for a leader", peer=to)

    @_harmless
    def gives_way(self, to: NodeId, behind: float) -> None:
        self.say(logging.WARNING, "gives_way", f"asks server {to} to lead, as this server is behind: it has commands to apply for about {behind:.1f} s, "
                 "and answers none before that. If it is so again, it applies more slowly than the others", peer=to, seconds=round(behind, 1))

    @_harmless
    def snapshot_to(self, peer: NodeId, index: int) -> None:
        since = self.sending.get(peer)
        if since is not None:  # said: a newer one, or a piece more
            self.sending[peer] = (index, since[1])
        else:
            self.sending[peer] = (index, self._s.now())
            self.say(logging.INFO, "snapshot_sending", f"sends server {peer} its snapshot to {index}: the log no longer has what it lacks", f"snapshot {peer}",
                     peer=peer, index=index)

    @_harmless
    def offers(self, peer: NodeId, index: int, applied: int) -> None:
        self.say(logging.INFO, "snapshot_offered", f"offers server {peer} its snapshot to {index}: that one has applied up to {applied}, and is slow to apply the rest",
                 f"offer {peer}", peer=peer, index=index, applied=applied)

    @_harmless
    def entries_to(self, peer: NodeId) -> None:
        """Entries go to a peer that a snapshot was being sent to: it has it."""
        index, since = self.sending.pop(peer)
        took = self._s.now() - since
        self.say(logging.INFO, "snapshot_sent", f"server {peer} has all that its snapshot to {index} holds, after {took:.1f} s", f"snapshot {peer}", peer=peer, index=index, seconds=round(took, 3))

    # --- Every 0.1 s: what lasts

    def silent(self, now: float) -> dict[NodeId, Optional[float]]:
        """For how long each peer has sent no message; None: it never has."""
        heard = self._s.heard_at
        return {i: round(now - heard[i], 1) if i in heard else None for i in self._peers}

    def slow(self) -> float:
        """Seconds for which a disk or loop may hold a server up before it can cost an election."""
        return self._s.config.election_timeout_min_ms / 1000

    def _since(self, then: float, now: float) -> float:
        """Seconds since `then` in which this server itself ran: none before it was last held, and none if it is held as this is asked."""
        return 0.0 if now - self._ticked >= TICK + self.slow() else now - max(then, self._held_at)

    def _waited(self, then: float, now: float) -> bool:
        """Whether this server itself has run for an election timeout since `then`: only so is a silence another's."""
        return self._since(then, now) >= self.slow() - 0.001  # for the rounding

    @_harmless
    def tick(self, now: float, late: float) -> None:
        s = self._s
        self._ticked = now
        if late >= self.slow():
            self._held_at = now
            self.say(logging.WARNING, "loop_held", f"did nothing for {late:.1f} s: its process was stopped or had no processor, or something held its event loop",
                     seconds=round(late, 3))
        running = self._since(now - s.sync_running(now), now)
        if not self._hung and running > (HUNG if s.copy_limit is None else s.copy_limit):
            self._hung = True
            self.say(logging.ERROR, "disk_hung", f"its disk has not answered a sync for {running:.1f} s: it neither votes, confirms nor leads until it does", "disk hung",
                     seconds=round(running, 3))
        self._look_for_leader(now)
        for i, p in self._peers.items():
            self._look_at(i, p, now)
        self._look_at_certificates(now)
        if now >= self._clients_due:
            self._clients_due = now + CLIENTS_EVERY
            self._look_at_clients(now)
        self._look_at_room(now)
        self._flush(now)

    @_harmless
    def _look_at_certificates(self, now: float) -> None:
        keys, wall = self._s.transport.tls, self._s.wall_clock()
        if keys is not self._keys:  # at the start, and read again
            self._keys, self._told = keys, {}
            for file, path in keys.untold.items() if keys is not None else ():
                self.say(logging.WARNING, "certificate_untold", f"cannot tell when a certificate in {path} ends, and will not warn of it: see to it yourself",
                         f"certificate {file}", file=file, path=path)
        for file, e in keys.endings.items() if keys is not None else ():
            ended = e.left(wall) < 0
            if not e.due(wall):
                self._told.pop(file, None)
            elif file not in self._told or self._told[file][0] != ended or now - self._told[file][1] >= AGAIN:
                self._told[file] = ended, now
                self._certificate(file, e, ended, wall)

    def _certificate(self, file: str, e: Ending, ended: bool, wall: float) -> None:
        what, then = (("its certificate", "no new connection can be made with it") if file == "cert" else
                      ("the CA of its clients" if file == "client_ca" else "its CA", "whoever has a certificate of it can make no new connection, unless its file has a newer one with the same name and key"))
        at, how = when(e.ends), about(abs(e.left(wall)))
        self.say(logging.ERROR if ended else logging.WARNING, "certificate_ended" if ended else "certificate_ends",
                 (f"{what} ended on {at}, {how} ago: {then}. Those open go on" if ended else f"{what} ends on {at}, in {how}: from then on {then}")
                 + (f". Replace {e.path}, and call reload_tls()" if file == "cert" else f'. To change it, see "TLS" in README.md: the new one goes into {e.path} beside it first'), f"certificate {file}", file=file, path=e.path, ends=e.ends, days=round(e.left(wall) / 86400, 1))

    @_harmless
    def _look_at_clients(self, now: float) -> None:
        wall = self._s.wall_clock()
        due = {(c.client, c.serial, c.ending.ends): c for c in self._s.clients.certificates.seen(now) if c.ending.due(wall)}
        self._told_of = {k: v for k, v in self._told_of.items() if k in due}
        left = CLIENTS_AT_ONCE
        for k, c in due.items():
            ended, told = c.ending.left(wall) < 0, self._told_of.get(k)
            if left and (told is None or told[0] != ended or now - told[1] >= AGAIN):
                left -= 1
                self._told_of[k] = ended, now
                self._client_certificate(c, ended, wall)

    def _client_certificate(self, c: Shown, ended: bool, wall: float) -> None:
        at, how, open = when(c.ending.ends), about(abs(c.ending.left(wall))), " Its open connections go on." if c.open else ""
        # Not through say(): it is paced as it is, and of many clients none may be left out.
        self._log(logging.WARNING, "client_certificate_ended" if ended else "client_certificate_ends",
                  f"the certificate that client {c.client} connected with " + (f"ended on {at}, {how} ago: no new connection can be made with it.{open}" if ended else
                                                                               f"ends on {at}, in {how}: from then on no new connection can be made with it.")
                  + f" Renew it. If that is done, revoke this one (its serial is {c.serial:X}), or it is told of until a day after its last use",
                  {"client": c.client, "serial": f"{c.serial:X}", "ends": c.ending.ends, "days": round(c.ending.left(wall) / 86400, 1), "open": c.open})

    @_harmless
    def _look_at_room(self, now: float) -> None:
        room, path = self._s.storage.room, self._s.storage.path
        if room is None:
            if not self._untold:
                self._untold = True
                self.say(logging.WARNING, "disk_untold", f"cannot tell how much room the disk holding {path} has, and will not warn before it is full: see to it yourself", path=path)
        elif room.free >= 2 * room.wanted:  # not as soon as there is enough, or what else comes and goes on that disk would have it said again and again
            self._filling = None
        elif room.free < room.wanted and (self._filling is None or room.free < self._filling[0] and 2 * room.free <= self._filling[0] or now - self._filling[1] >= AGAIN):
            self._filling = room.free, now
            self.say(logging.WARNING, "disk_filling", f"the disk holding {path} has {amount(room.free)} free, less than the {amount(room.wanted)} it should: a new snapshot is written beside the last one, of "
                     f"{amount(room.checkpoint)}, and the log, which comes to {amount(room.log)}, and can be as large as both. Without room for it, or for the log, this server stops: make room",
                     path=path, free=room.free, size=room.size, wanted=room.wanted)

    @_harmless
    def synced(self, began: float) -> None:
        """A sync is done that began then (loop time), with what it waited for."""
        now = self._s.now()
        seconds = self._since(began, now)
        if self._hung:
            self._hung = False
            self.say(logging.WARNING, "disk_answers", f"its disk answers again, after {now - began:.1f} s", "disk hung", seconds=round(now - began, 3))
        elif seconds >= self.slow():
            self.say(logging.WARNING, "disk_slow", f"its disk took {seconds:.3f} s for a sync, as long as an election timeout", "disk", seconds=round(seconds, 3))

    def _look_for_leader(self, now: float) -> None:
        s = self._s
        for_ = s.leaderless(now)
        if for_ < NO_LEADER:
            self._no_leader = NO_LEADER
            return
        if for_ < self._no_leader:
            return
        while self._no_leader <= for_:
            self._no_leader += min(self._no_leader, NO_LEADER_MAX)
        v = s.view()
        n = s.election_timeouts - self._timeouts
        silent = self.silent(now)
        voter = s.id in v.voters
        # Not through say(): it paces itself, and what it says must not wait.
        self._log(logging.WARNING if voter else logging.INFO, "no_leader",
                  f"has known no leader for {for_:.1f} s, now in term {v.term} after {n} election timeouts; seconds since each peer was heard: {silent}"
                  + ("" if voter else "; it is not a voter"),
                  {"seconds": round(for_, 1), "term": v.term, "timeouts": n, "silent": silent, "voter": voter, "sync_running": round(s.sync_running(now), 1)})

    def _look_at(self, i: NodeId, p: _Peer, now: float) -> None:
        if p.state == "up":
            return
        conn = self._s.transport.peer(i)
        heard = self._s.heard_at.get(i, float("-inf")) > p.since
        # One that is gone may still send: it takes no connection from this server, say, and that has not ended.
        if heard and p.state != "gone" or p.state != "silent" and conn.connected and now - conn.opened >= LASTED:
            if p.state is not None:
                how = f"hears server {i} again" if heard else f"is connected to server {i} again, and has not heard it yet"
                self.say(logging.INFO, "peer_back", f"{how}, after {now - p.since:.1f} s", f"peer {i}", peer=i, heard=heard, seconds=round(now - p.since, 1))
            p.state = "up"
        elif p.state is None and now - p.since >= MISSING:
            self._gone(i, p, now)

    def _gone(self, i: NodeId, p: _Peer, now: float) -> None:
        p.state, p.since = "gone", now
        self.say(logging.WARNING, "peer_gone", f"has no connection to server {i}: {p.why}", f"peer {i}", peer=i, why=p.why)

    @_harmless
    def peer_gone(self, i: NodeId, why: str) -> None:
        """The connection to a peer ended, or none could be made."""
        p = self._peers.get(i)
        if p is None:
            return
        p.why = why
        if p.state in ("up", "silent"):
            self._gone(i, p, self._s.now())

    @_harmless
    def peer_silent(self, i: NodeId, seconds: float) -> None:
        """A peer that was sent, or was to be sent, what it answers has sent nothing for so long, though its connection stands."""
        p = self._peers.get(i)
        now = self._s.now()
        if p is None or p.state in ("silent", "gone") or self._since(now - seconds, now) < seconds:
            return
        p.state, p.since = "silent", now
        self.say(logging.WARNING, "peer_silent", f"has heard nothing from server {i} for {seconds:g} s, though connected: it is stopped, or the network drops what is sent",
                 f"peer {i}", peer=i, seconds=seconds)

    # --- Who is refused

    @_harmless
    def client_refused(self, e: RaftError, op: object, client: Optional[str]) -> None:
        """Of the errors clients get, those that are the operator's to know: metrics count them all."""
        if isinstance(e, (Forbidden, SessionLimit)):
            who = "a client" if client is None else f"client {_short(client)}"
            self.say(logging.WARNING, "client_refused", f"refused {who} a {op if op in ('register', 'command', 'query') else 'request'}: {_short(str(e))}", f"client {e.kind}",
                     kind=e.kind, client=client)

    @_harmless
    def connection_refused(self, peer: Optional[NodeId], why: str, address: Any) -> None:
        """What came on a connection was not what may."""
        host = address[0] if address else None
        self.say(logging.WARNING, "connection_refused", f"closed a connection from {host or 'an unknown address'}: {why}", peer=peer, address=host, why=why)
