"""What a server reports of itself: its numbers (collect), as text for Prometheus (render), and whether it is well (Health).

Server.metrics(), metrics_text() and health() give these to the program a server runs in; Server(metrics_address=...)
serves them over HTTP (raft_kv.status). Reading them changes nothing, and costs the server nothing while nobody does, but for the
counts and times it takes as it runs. No name, key or word of a client is in them: a label is one of a set fixed here or by the
cluster's configuration, or whoever may send requests could make them grow without end.
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable, Mapping, Optional, Sequence, Union

if TYPE_CHECKING:
    from .server import Server

Number = Union[int, float]
#: Upper bounds of a histogram's buckets, in seconds: from a write to an SSD's cache to a disk that has hung.
SECONDS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class Histogram:
    """How often something took how long. One thread adds to it; another may read it meanwhile, and what it reads may lack the last."""

    __slots__ = ("bounds", "counts", "sum")

    def __init__(self, bounds: Sequence[float] = SECONDS) -> None:
        self.bounds = tuple(bounds)
        self.counts = [0] * (len(self.bounds) + 1)
        self.sum = 0.0

    def add(self, v: float) -> None:
        self.counts[bisect_left(self.bounds, v)] += 1
        self.sum += v


@dataclass(frozen=True)
class Metric:
    """One metric. `kind` is "gauge" (what is so now), "counter" (how often since this Server was made) or "histogram"."""

    name: str
    kind: str
    help: str
    samples: list[tuple[Mapping[str, str], Union[Number, Histogram]]] = field(default_factory=list)


@dataclass(frozen=True)
class Health:
    """live: it runs, and has not stopped for a fault. ready: it is of use to clients: it knows a leader, has applied nearly all it
    has heard to be committed, and its disk answers. why: what it is not live or ready for, in words."""

    live: bool
    ready: bool
    why: tuple[str, ...] = ()


def _escaped(s: str) -> str:
    return s.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(labels: Mapping[str, str]) -> str:
    return "{" + ",".join(f'{k}="{_escaped(v)}"' for k, v in labels.items()) + "}" if labels else ""


def render(metrics: Iterable[Metric]) -> str:
    """The metrics in Prometheus's text format, version 0.0.4."""
    out: list[str] = []
    for m in metrics:
        if not m.samples:
            continue
        out.append(f"# HELP {m.name} " + m.help.replace("\\", "\\\\").replace("\n", "\\n"))
        out.append(f"# TYPE {m.name} {m.kind}")
        for labels, v in m.samples:
            if isinstance(v, Histogram):
                n = 0
                for bound, count in zip((*map(repr, v.bounds), "+Inf"), list(v.counts)):
                    n += count
                    out.append(f"{m.name}_bucket{_labels({**labels, 'le': bound})} {n}")
                out.append(f"{m.name}_sum{_labels(labels)} {v.sum!r}")
                out.append(f"{m.name}_count{_labels(labels)} {n}")
            else:
                out.append(f"{m.name}{_labels(labels)} {v!r}")
    return "\n".join(out) + "\n"


def collect(s: "Server") -> list[Metric]:
    """Every metric of a server, on its event loop. One that never started has few; one that stopped or failed, those it had."""
    out: list[Metric] = []

    def one(name: str, kind: str, help: str, v: Union[bool, Number, Histogram, None], **labels: str) -> None:
        out.append(Metric(name, kind, help, [] if v is None else [(labels, int(v) if isinstance(v, bool) else v)]))

    def many(name: str, kind: str, help: str, label: str, of: Mapping[object, Union[bool, Number, None]]) -> None:
        out.append(Metric(name, kind, help, [({label: str(k)}, int(v) if isinstance(v, bool) else v) for k, v in of.items() if v is not None]))

    one("raft_info", "gauge", "1; the labels say which server this is.", 1, server=str(s.id), cluster=s.storage.cluster or "")
    one("raft_running", "gauge", "Whether the server runs. While it does not, the rest are as it left them.", s.running)
    one("raft_failed", "gauge", "Whether it stopped for a fault, which its log names.", s.failure is not None)
    if s.node is None:
        return out
    now = s.now()
    v = s.node.view()

    # --- Raft
    many("raft_role", "gauge", "1 for the role the server has, 0 for the others.", "role",
         {r: v.role == r for r in ("follower", "candidate", "leader")})
    one("raft_term", "gauge", "The current term.", v.term)
    one("raft_leader_known", "gauge", "Whether it knows who leads.", v.leader_id is not None)
    many("raft_leader", "gauge", "1 for the server it takes to lead, 0 for the others.", "peer", {i: v.leader_id == i for i in sorted(s.addresses)})
    one("raft_leaderless_seconds", "gauge", "For how long it has known no leader; 0 while it does.", s.leaderless(now))
    one("raft_voter", "gauge", "Whether it is a voter in its current configuration.", s.id in v.voters)
    one("raft_voters", "gauge", "Voters in its current configuration.", len(v.voters))
    one("raft_pre_voting", "gauge", "Whether it asks if it could win an election.", v.pre_voting)
    one("raft_last_log_index", "gauge", "The last entry in its log.", v.last_log_index)
    one("raft_commit_index", "gauge", "The last entry it knows to be committed.", v.commit_index)
    one("raft_applied_index", "gauge", "The last entry applied to the state machine.", v.last_applied)
    one("raft_snapshot_index", "gauge", "The last entry in its snapshot.", v.snapshot_index)
    one("raft_snapshot_failing", "gauge", "Whether the last snapshot tried could not be taken, for what the state machine holds; its log then grows.", s.snapshot_failure is not None)
    one("raft_leader_commit_index", "gauge", "How far the leader of this term last said that entries are committed; none on a leader, or until one is heard.", s.leader_commit())
    one("raft_election_timeouts_total", "counter", "Times it heard no leader for its election timeout.", s.election_timeouts)
    one("raft_leader_changes_total", "counter", "Times it came to know another leader than the last.", s.leader_changes)
    one("raft_elections_won_total", "counter", "Times it became leader.", s.elections_won)
    st = s.node.stats
    one("raft_read_index_total", "counter", "Commit indexes it gave as leader to followers that asked, for reads of theirs.", st.read_indexes_given)
    one("raft_lease_reads_total", "counter", "Reads its lease answered as leader: its own, and followers' that asked.", st.lease_hits)
    one("raft_leader_transfers_sent_total", "counter", "Times it told another server to take over.", st.timeout_nows_sent)
    many("raft_catch_ups_total", "counter", "Catch-ups of a new server it led, by how they ended.", "end",
         {"promoted": st.catch_up_promotions, "given_up": st.catch_up_aborts, "left_office": st.catch_up_drops})

    # --- Peers
    peers = {i: s.transport.peer(i) for i in sorted(s.addresses) if i != s.id}
    progress = s.node.progress()
    many("raft_peer_connected", "gauge", "Whether its own connection to the peer is up.", "peer", {i: p.connected for i, p in peers.items()})
    many("raft_peer_silent_seconds", "gauge", "How long ago the peer last sent it a message; none if it never has.", "peer",
         {i: now - s.heard_at[i] if i in s.heard_at else None for i in peers})
    many("raft_peer_match_index", "gauge", "On a leader: the last entry it knows the peer to hold.", "peer", {i: progress.get(i) for i in peers})
    many("raft_peer_lag_entries", "gauge", "On a leader: how many entries of its log it does not know the peer to hold.", "peer",
         {i: v.last_log_index - progress[i] if i in progress else None for i in peers})
    many("raft_peer_connects_total", "counter", "Connections made to the peer.", "peer", {i: p.connects for i, p in peers.items()})
    many("raft_peer_queue_bytes", "gauge", "Bytes of messages waiting for the connection to the peer.", "peer", {i: p.queued_bytes for i, p in peers.items()})
    many("raft_peer_dropped_total", "counter", "Messages to the peer dropped as too many waited.", "peer", {i: p.dropped for i, p in peers.items()})
    t = s.transport
    one("raft_peer_silences_total", "counter", "Times a peer that was sent, or was to be sent, what it answers sent nothing for so long that it was dialed again.", t.silences)
    one("raft_messages_received_total", "counter", "Messages taken from peers.", t.received)
    one("raft_messages_too_large_total", "counter", "Messages not sent, over max_frame.", t.too_large)
    one("raft_connections_rejected_total", "counter", "Connections refused for their hello or their certificate.", t.rejected)
    many("raft_certificate_left_seconds", "gauge", "Until the first certificate in the file ends, by this server's clock; less than 0 once it has. None without TLS, or if that cannot be told.", "file",
         {f: e.left(s.wall_clock()) for f, e in (t.tls.endings if t.tls is not None else {}).items()})
    shown = s.clients.certificates.seen(now)
    one("raft_client_certificate_left_seconds", "gauge", "Until the first certificate ends of those that clients connect with, or did not long ago, by this server's clock; less than 0 once it has. The log and `status` say whose. None if no client did, as without TLS.",
        shown[0].ending.left(s.wall_clock()) if shown else None)

    # --- The disk
    d = s.storage
    one("raft_log_bytes", "gauge", "Size of the log since the last checkpoint.", d.log_bytes)
    one("raft_checkpoint_bytes", "gauge", "Size of the newest checkpoint.", d.checkpoint_bytes)
    room = d.room
    one("raft_disk_free_bytes", "gauge", "Free to this server on the disk that holds its directory. This and the next two: none if it cannot be told.", None if room is None else room.free)
    one("raft_disk_wanted_bytes", "gauge", "The free bytes below which that disk is taken to be filling: room for the log to grow as long as it was, and then for two snapshots of all that it and the last one hold; for those 1 GiB, or a tenth of the disk, at the least.", None if room is None else room.wanted)
    one("raft_disk_size_bytes", "gauge", "Size of that disk.", None if room is None else room.size)
    one("raft_checkpoints_total", "counter", "Checkpoints handed to the disk; raft_checkpoint_seconds counts those it has written.", d.checkpoints)
    one("raft_checkpoint_seconds", "histogram", "How long the disk took to write a checkpoint.", d.checkpoint_seconds)
    one("raft_sync_seconds", "histogram", "How long the disk took to sync the log.", d.sync_seconds)
    one("raft_sync_running_seconds", "gauge", "How long the sync now running has run, with what it waits for; 0 if none does.", s.sync_running(now))
    one("raft_disk_silent_seconds", "gauge", "How long the sync now running has waited with nothing done by the disk, or on a leader has run; 0 if none does.", s.disk_silent(now))
    one("raft_held_effects", "gauge", "Messages and answers held until a sync is done.", s.held)
    one("raft_disk_hung_withheld_total", "counter", "Messages not sent as a sync had run past copy_limit.", s.copies_withheld + s.sends_withheld)

    # --- The event loop and what waits for it
    one("raft_loop_late_seconds", "histogram", "How late a timer due every 0.1 s ran: how long something held the event loop.", s.loop_late)
    one("raft_inbox", "gauge", "Messages and calls not looked at yet.", s.inbox)
    one("raft_apply_behind_seconds", "gauge", "About how long it will take to apply what is known to be committed, at what entries took of late.",
        s.behind_seconds())
    one("raft_commands_unplaced", "gauge", "Commands that wait, as it applies more slowly than it commits.", s.unplaced)
    one("raft_calls_waiting", "gauge", "Commands and reads begun and not finished.", s.calls)

    # --- Sessions and clients
    one("raft_sessions", "gauge", "Sessions in the table.", len(s.sessions))
    one("raft_sessions_max", "gauge", "The most there may be, as this server is configured.", s.max_sessions)
    one("raft_sessions_evicted_total", "counter", "Sessions evicted for a new one, as this server applied it.", s.sessions.evicted)
    one("raft_sessions_refused_total", "counter", "Sessions refused as none could be evicted, as this server applied it.", s.sessions.refused)
    c = s.clients
    one("raft_clients", "gauge", "Clients connected.", len(c))
    one("raft_clients_max", "gauge", "The most there may be.", c.connections)
    one("raft_client_bytes", "gauge", "Bytes held for clients.", c.held)
    one("raft_client_bytes_max", "gauge", "The most there may be.", c.buffered_bytes)
    many("raft_client_limits_total", "counter", "Clients closed or refused, by the limit they met.", "limit", {k: c.refused[k] for k in c.LIMITS})
    one("raft_client_paced_total", "counter", "Requests that waited for their client's rate.", c.paced)
    out.append(Metric("raft_client_answers_total", "counter", "Answers sent to clients, by what was asked and what came of it: ok, or the error's kind. A request over the frame limit is in raft_client_limits_total alone.",
                      [({"op": op, "outcome": o}, n) for (op, o), n in sorted(c.answers.items())]))
    out.append(Metric("raft_client_answer_seconds", "histogram", "From a request read whole to its answer handed over to be sent.",
                      [({"op": op}, h) for op, h in c.answer_seconds.items()]))
    return out


def health(s: "Server", ready_lag: int) -> Health:
    if not s.running or s.node is None:
        return Health(False, False, (f"failed: {type(s.failure).__name__}" if s.failure is not None else "not running",))
    v = s.node.view()
    why: list[str] = []
    if v.leader_id is None:
        why.append("knows no leader")
    heard = s.leader_commit()
    if heard is None and v.role != "leader" and v.leader_id is not None:
        why.append("has not heard how far the leader is")
    committed = max(heard or 0, v.commit_index)
    if not s.node.committed_in_term():  # after a restart no server knows yet how much of its log is committed, a new leader included
        committed = max(committed, v.last_log_index)
    behind = committed - v.last_applied
    if behind > ready_lag:
        why.append(f"{behind} entries behind")
    if s.copy_limit is not None and s.disk_silent(s.now()) > s.copy_limit:
        why.append("its disk does not answer")
    return Health(True, not why, tuple(why))
