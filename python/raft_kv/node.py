"""One Raft server as a pure state machine, ported from src/node.ts.

No I/O, no clock, no randomness of its own: given the same constructor arguments, the same calls
and the same host answers, it makes exactly the calls on its host that the TypeScript node makes.
Recordings of the TypeScript node (sim/recording.ts) check that (see raft_kv.replay). Comments on the
protocol are in src/node.ts; this file keeps its structure and method order so the two can be
read side by side, and keeps only the comments that explain something Python-specific.

Messages, entries, snapshots and storage records are dicts in the wire format (raft_kv.types).
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Sequence, cast

from .types import (
    NO_SNAPSHOT,
    Host,
    LogEntry,
    Message,
    NodeId,
    PersistentState,
    PersistRecord,
    Role,
    Snapshot,
    TimerKind,
    is_config_command,
    snapshot_text,
)

INF = math.inf

#: Planted bugs (src/node.ts, PlantedBugs): deliberately broken behaviour, used only to prove the
#: checkers catch it. Keyed by the TypeScript names so recordings carry them unchanged.
PLANTED_BUGS = (
    "voteTwicePerTerm", "countStaleVotes", "commitOldTermEntries", "skipPrevLogCheck", "lazySync",
    "forgetVoteOnRestart", "installStaleSnapshot", "discardLogOnInstall", "snapshotWrongTerm",
    "readBeforeTermCommit", "readWithoutQuorum", "readStaleAcks", "multiServerChange",
    "changeBeforeTermCommit", "snapshotDropsConfig", "countNonVoterVotes", "preVoteElects",
    "preVoteBumpsTerm", "checkQuorumNeverResets", "leaseIgnoresDrift", "leaseFromReply",
    "noContactOnStart", "transferKeepsLease", "readJoinsSentRound", "batchCountsUnsynced",
    "leaseAfterAbortedTransfer", "transferBeforeCaughtUp", "transferWithoutFlag",
    "promoteBeforeCaughtUp", "countLearnerAcks", "followerSkipsApplyWait", "followerOwnCommit",
    "readIdsRestart",
)

#: RaftConfig.snapshot_chunk_size when unset (src/node.ts DEFAULT_SNAPSHOT_CHUNK).
DEFAULT_SNAPSHOT_CHUNK = 1 << 20

#: Progress checks in a row, an election timeout apart, that a server being caught up may go
#: without progress before it is given up on (src/node.ts CATCH_UP_PATIENCE). Progress is an answer that
#: takes something, or more of what it needs next that comes, where the host can tell. The first check
#: only records where the server stands, so it is given up on about 1.65 s in at the default 150 ms:
#: enough for a new server's first two syncs at up to about 0.8 s each.
CATCH_UP_PATIENCE = 10

#: And how many checks without progress are not counted as it says that its disk is at work (Host.working), until its log grows: 30 s
#: at the default 150 ms (src/node.ts CATCH_UP_WORK).
CATCH_UP_WORK = 200

DEFAULT_TIMINGS = {
    "election_timeout_min_ms": 150,
    "election_timeout_max_ms": 300,
    "heartbeat_interval_ms": 50,
    "max_entries_per_message": 64,
    "snapshot_threshold": 32,
}


@dataclass
class RaftConfig:
    """src/node.ts RaftConfig, in snake_case. Defaults are the TypeScript ones."""

    random: Callable[[], float]
    election_timeout_min_ms: int = 150
    election_timeout_max_ms: int = 300
    #: Must be less than election_timeout_min_ms; slow links need more room than that.
    heartbeat_interval_ms: int = 50
    max_entries_per_message: int = 64
    snapshot_threshold: int = 32
    noop_on_election: bool = True
    initial_voters: Optional[Sequence[NodeId]] = None
    pre_vote: bool = True
    check_quorum: bool = True
    #: With this on, each answer says how long this server will vote for no one else, and a leader
    #: sizes its lease by what a majority has said. Servers may differ in this, in
    #: election_timeout_min_ms and in max_clock_drift. But one restarted with this newly off, or with a
    #: shorter timeout, forgets what it last said: keep it down for its old timeout first (a Server
    #: does that itself).
    lease_reads: bool = False
    follower_reads: bool = False
    #: Most this server's clock rate may differ from real time, as a fraction from 0 (0.01: 1%).
    max_clock_drift: float = 0
    pipeline: bool = True
    share_read_rounds: bool = True
    batch: bool = False
    #: Before applying each entry, ask the host (Host.apply_pause) whether to stop there for now. The
    #: host then calls apply_more() until apply_pending() is 0 (DECISIONS.md, "Entries applied
    #: a slice at a time"). Off: an entry is applied as soon as this server knows it is committed.
    apply_pauses: bool = False
    #: Figure 13: the most characters of snapshot text (snapshot_text) one InstallSnapshot carries.
    snapshot_chunk_size: int = DEFAULT_SNAPSHOT_CHUNK
    #: Most entries kept in memory from the log that a snapshot of this server's cuts, for a server
    #: that lacks only those: it is sent them, not the whole snapshot (DECISIONS.md, "Snapshots that do
    #: not stop writes"). Read at each cut, so a host may change it, as Server does. They are not
    #: stored: after a restart, or a snapshot from a leader, there are none.
    trailing_entries: int = 0
    planted_bugs: dict[str, bool] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # Read more than once, so a generator would be empty the second time.
        if self.initial_voters is not None:
            self.initial_voters = list(self.initial_voters)

    @classmethod
    def from_json(cls, d: dict[str, Any], random: Callable[[], float]) -> "RaftConfig":
        """From the TypeScript form (camelCase keys, as in a recording's header)."""
        kw: dict[str, Any] = {}
        names = {f for f in cls.__dataclass_fields__}
        for k, v in d.items():
            name = re.sub(r"([A-Z])", lambda m: "_" + m.group(1).lower(), k)
            if name not in names or name == "random":
                raise ValueError(f"unknown config key {k}")
            kw[name] = v
        for b in kw.get("planted_bugs", {}):
            if b not in PLANTED_BUGS:
                raise ValueError(f"unknown planted bug {b}")
        return cls(random=random, **kw)


def check_config(config: RaftConfig, cluster: Sequence[NodeId]) -> None:
    """Refuse a configuration that cannot work or is not safe, saying which setting (src/node.ts
    checkConfig; DECISIONS.md, "Settings that cannot work"). Settings that must agree between
    servers are not compared here: one server sees only its own. (The Python server compares
    initial_voters in the peer hello while it uses them: DECISIONS.md, "Initial voters, compared".)"""

    def need(ok: bool, name: str, rule: str, value: Any) -> None:
        if not ok:
            raise ValueError(f"{name} must be {rule}, not {value!r}")

    def positive(v: Any) -> bool:
        return type(v) in (int, float) and 0 < v <= 2**53 - 1

    lo, hi, beat = config.election_timeout_min_ms, config.election_timeout_max_ms, config.heartbeat_interval_ms
    need(positive(lo), "election_timeout_min_ms", "positive and finite", lo)
    need(positive(hi) and hi >= lo, "election_timeout_max_ms", f"finite and at least election_timeout_min_ms, {lo}", hi)
    # Any slower, and followers stand for election, and CheckQuorum deposes the leader, between beats.
    # A server with no others sends none.
    need(positive(beat) and (beat < lo or len(cluster) == 1), "heartbeat_interval_ms", f"positive and less than election_timeout_min_ms, {lo}", beat)
    # 0 would send no entries, so nothing would ever commit.
    most = config.max_entries_per_message
    need(positive(most) and type(most) is int, "max_entries_per_message", "a positive integer", most)
    threshold = config.snapshot_threshold
    need(type(threshold) in (int, float) and threshold == threshold, "snapshot_threshold", "a number (0: no snapshots)", threshold)
    # Below 0 a lease would outlast the promises it counts on, and two leaders could serve reads.
    drift = config.max_clock_drift
    need(type(drift) in (int, float) and 0 <= drift < 1, "max_clock_drift", "a fraction from 0 up to, not including, 1", drift)
    chunk = config.snapshot_chunk_size
    need(positive(chunk) and type(chunk) is int, "snapshot_chunk_size", "a positive integer", chunk)
    trailing = config.trailing_entries
    need(type(trailing) is int and trailing >= 0, "trailing_entries", "a whole number, 0 or more", trailing)
    # A repeated voter votes once, but what it acknowledges would count once per copy, so too few
    # servers could commit an entry, and a later leader could lack it. With none, no server leads.
    voters = list(config.initial_voters if config.initial_voters is not None else cluster)
    need(len(voters) > 0 and all(v not in voters[:i] for i, v in enumerate(voters)), "initial_voters",
         "distinct servers, at least one", voters)


@dataclass
class NodeStats:
    """Counts for metrics. Nothing in the protocol reads them."""

    read_indexes_given: int = 0
    lease_hits: int = 0
    timeout_nows_sent: int = 0
    transfer_wins: int = 0
    catch_up_promotions: int = 0
    catch_up_aborts: int = 0
    # Catch-ups ended by the leader leaving office: a later leader does not carry them on, and the
    # caller learns of it only from the configuration not changing.
    catch_up_drops: int = 0


@dataclass(frozen=True)
class NodeView:
    """A read-only view of a node, for checkers and tools."""

    id: NodeId
    role: Role
    term: int
    voted_for: Optional[NodeId]
    leader_id: Optional[NodeId]
    last_log_index: int
    snapshot_index: int
    voters: tuple[NodeId, ...]
    config_index: int
    commit_index: int
    last_applied: int
    pre_voting: bool
    transfer_target: Optional[NodeId]
    catch_up: Optional[tuple[NodeId, int]]


def _base36(n: int) -> str:
    """Number.prototype.toString(36) for a non-negative integer."""
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"
    if n == 0:
        return "0"
    out = []
    while n:
        n, r = divmod(n, 36)
        out.append(digits[r])
    return "".join(reversed(out))


class _Read:
    """A read waiting on this leader. remote: a follower's request, (to, id)."""

    __slots__ = ("token", "index", "round", "remote")

    def __init__(self, token: int, index: Optional[int], round: int, remote: Optional[tuple[NodeId, str]]) -> None:
        self.token = token
        self.index = index
        self.round = round
        self.remote = remote


class _FollowerRead:
    __slots__ = ("id", "seq", "token", "index", "sent_at")

    def __init__(self, id: str, seq: int, token: int, index: Optional[int], sent_at: float) -> None:
        self.id = id  # the request that first asked for the index
        self.seq = seq  # its number: an answer to it or to any later request serves the read
        self.token = token
        self.index = index
        self.sent_at = sent_at  # this node's clock when it asked the leader for the index


class _CatchUp:
    __slots__ = ("id", "round", "end", "started_at", "checked", "pieces", "arrived", "stalls", "worked")

    def __init__(self, id: NodeId, round: int, end: int, started_at: float, checked: int) -> None:
        self.id = id
        self.round = round
        self.end = end
        self.started_at = started_at
        # match_index at the last check, whether the server has taken snapshot pieces since, how much
        # of what it needs next had come to it by then at most (Host.arrived), and how many checks in a row
        # have found no progress.
        self.checked = checked
        self.pieces = False
        self.arrived = 0
        self.stalls = 0
        self.worked = 0  # and in how many it only said that it was at work, since its log last grew


class RaftNode:
    """One Raft server (src/node.ts RaftNode).

    The library API:
    - Construct with the state read back from storage (folded with apply_record), then start(). The
      constructor raises ValueError on a configuration that cannot work (check_config).
    - Inputs: on_message(), on_timer(), and the client and operator calls propose(), read(),
      change_config(), add_server(), transfer_leadership().
    - Outputs: calls on the Host. With config.batch, also end_batch() after each batch of inputs.
    - Status: view(), progress(), committed_in_term(), stats.

    Inspection, for checkers and tools: log_entries(), snapshot_info(), holds_lease(),
    drain_log_changes(), batch_pending(). config.planted_bugs is test-only.
    """

    def __init__(
        self,
        id: NodeId,
        cluster: Sequence[NodeId],
        host: Host,
        config: RaftConfig,
        persisted: Optional[PersistentState] = None,
    ) -> None:
        check_config(config, cluster)
        self.id = id
        self._cluster = list(cluster)
        self._initial_voters = list(config.initial_voters if config.initial_voters is not None else cluster)
        # Checked only where it is the configuration in use and this server may lead by it: later, or
        # on a server added since, it may name servers that have been removed and are no longer known.
        unknown = [v for v in self._initial_voters if v not in cluster]
        if persisted is None and id in self._initial_voters and unknown:
            raise ValueError(f"initial_voters names servers outside the cluster: {unknown}")
        self._host = host
        self._config = config
        self._bugs = config.planted_bugs or {}

        self._current_term = 0
        self._voted_for: Optional[NodeId] = None
        self._log: list[LogEntry] = []
        self._snapshot: Optional[Snapshot] = None
        # The last entries that this server's own latest snapshot cut from the log (trailing_entries),
        # the last of them the snapshot's, and the term of the entry before them, at _kept_base.
        self._kept: list[LogEntry] = []
        self._kept_term = 0

        # snapshot_text of _snapshot, made when it is first sent.
        self._snapshot_text_cache: Optional[tuple[Snapshot, str]] = None
        # Figure 13, receiver: the snapshot arriving in pieces, from the leader of "term": its pieces
        # so far and their total length. In memory only: after a restart the leader starts again.
        self._incoming: Optional[dict[str, Any]] = None

        self._commit_index = 0
        self._last_applied = 0
        self._role: Role = "follower"
        self._leader_id: Optional[NodeId] = None
        self._votes: set[NodeId] = set()
        self._voters: list[NodeId] = []
        self._config_index = 0
        self._leader_contact = False
        self._pre_votes: Optional[set[NodeId]] = None
        self._pre_vote_term = 0

        self._next_index: dict[NodeId, int] = {}
        self._match_index: dict[NodeId, int] = {}
        self._match_at_heartbeat: dict[NodeId, int] = {}
        self._heartbeats = 0  # since this server was elected
        # Pipelining: the prevLogIndex of the resend a server's last refusal brought about; refusals
        # of later sends add nothing, and a resend for each would repeat the backlog.
        self._backed_to: dict[NodeId, int] = {}
        # Figure 13: for each server being sent a snapshot, which one, its text, and where its next
        # piece starts. A transfer keeps its snapshot when a newer one is taken, from its first piece
        # on; it is dropped, so that the next takes the newest, when the server starts over or has
        # not been heard from for a while (_check_quorum, which counts the checks in "silent"), nor has more of it come
        # than ever ("arrived").
        self._snapshot_sent: dict[NodeId, dict[str, Any]] = {}
        self._early: dict[int, Message] = {}
        self._early_term = 0
        # The last term whose leader this server has answered with a success: only its requests are
        # held (DECISIONS.md, "A new leader's first requests").
        self._matched_term = 0
        self._draining = False
        self._round = 0
        self._acked_round: dict[NodeId, int] = {}
        self._reads: list[_Read] = []
        self._follower_reads: list[_FollowerRead] = []
        self._read_nonce = ""
        self._read_seq = 0
        self._asked_again_at = float("-inf")  # this node's clock when it last asked again (_ask_again)
        self._round_sent_at: dict[int, float] = {}
        # When the promise in each peer's answer to its latest round runs out, on this clock.
        self._promised_until: dict[NodeId, float] = {}
        self._lease_floor_round = 0
        self._transfer_target: Optional[NodeId] = None
        self._timeout_now_sent = False
        self._lease_revoked = False
        self._campaign_by_transfer = False
        self._catch_up: Optional[_CatchUp] = None

        self.stats = NodeStats()

        self._recent_active: set[NodeId] = set()
        self._log_dirty_from: float = 1
        self._unsynced = False
        self._written_term = 0
        self._written_vote: Optional[NodeId] = None
        self._written_snapshot: Optional[Snapshot] = None
        self._persist_from: float = INF
        self._outbox: list[tuple[NodeId, Message]] = []
        # Insertion-ordered, as a JavaScript Set is: the order owed AppendEntries go out in.
        self._append_owed: dict[NodeId, None] = {}
        self._unsynced_from: float = INF
        self._ending_batch = False
        # _term_run_start's answer, and the term it was for; None when the log has changed under it.
        self._term_run: Optional[tuple[int, int]] = None

        if persisted is not None:
            self._current_term = persisted["currentTerm"]
            self._voted_for = persisted["votedFor"]
            self._log = list(persisted["log"])
            self._snapshot = persisted["snapshot"]
            self._written_term = persisted["currentTerm"]
            self._written_vote = persisted["votedFor"]
            self._written_snapshot = persisted["snapshot"]
        self._commit_index = self._snap_index
        self._last_applied = self._snap_index
        self._refresh_config()
        if config.follower_reads and not self._bugs.get("readIdsRestart"):
            self._read_nonce = _base36(math.floor(config.random() * 2**32))

    # --- Inspection ------------------------------------------------------------

    def holds_lease(self) -> bool:
        """Leading, with a lease that has not run out on this node's clock. Reads the clock."""
        return self._config.lease_reads is True and self._role == "leader" and self._lease_valid()

    def _lease_valid(self) -> bool:
        if self._lease_revoked and not self._bugs.get("transferKeepsLease"):
            return False
        return self._host.now() < self._lease_expiry()

    def on_initial_voters(self) -> bool:
        """True while the configuration in use is initial_voters: no snapshot, and no
        configuration entry in the log (Python only: the server compares it with its peers')."""
        return self._snapshot is None and self._config_index == 0

    def view(self) -> NodeView:
        c = self._catch_up
        return NodeView(
            id=self.id,
            role=self._role,
            term=self._current_term,
            voted_for=self._voted_for,
            leader_id=self._leader_id,
            last_log_index=self._last_log_index(),
            snapshot_index=self._snap_index,
            voters=tuple(self._voters),
            config_index=self._config_index,
            commit_index=self._commit_index,
            last_applied=self._last_applied,
            pre_voting=self._pre_votes is not None,
            transfer_target=self._transfer_target,
            catch_up=(c.id, c.round) if c else None,
        )

    def progress(self) -> dict[NodeId, int]:
        """A leader's: the last entry it knows each server it sends to, itself not, to hold. Empty on any other."""
        return {p: self._match_index.get(p, 0) for p in self._replica_targets()} if self._role == "leader" else {}

    def committed_in_term(self) -> bool:
        """Whether an entry of the current term is committed here. Until one is, a commit index may be far behind what the cluster committed."""
        return self._term_at(self._commit_index) == self._current_term

    def log_entries(self) -> Sequence[LogEntry]:
        """The log after the snapshot. Do not modify."""
        return self._log

    def snapshot_info(self) -> Optional[Snapshot]:
        return self._snapshot

    def drain_log_changes(self) -> Optional[int]:
        """Lowest log index that may differ from what the caller saw at the last drain, or None."""
        f = self._log_dirty_from
        self._log_dirty_from = INF
        return None if f == INF else int(f)

    # --- Inputs ----------------------------------------------------------------

    def start(self) -> None:
        if self._snapshot:
            self._host.restore(self._snapshot)
        self._reset_election_timer()
        if self._config.lease_reads and not self._bugs.get("noContactOnStart"):
            self._leader_contact = True
            self._host.set_timer("contact", self._config.election_timeout_min_ms)

    def propose(self, command: Any) -> Optional[dict[str, int]]:
        """Client request: where the command was placed, {"index", "term"}, or None if not leader. A
        sole voter with config.batch off commits it before this returns, and applies it too unless the
        host pauses (apply_pauses)."""
        if self._role != "leader" or self._transfer_target is not None:
            return None
        self._log.append({"term": self._current_term, "command": command})
        index = self._last_log_index()
        self._mark_dirty(index)
        self._persist()
        self._flush()
        self._advance_commit_index()
        for p in self._replica_targets():
            self._send_append_entries(p)
        return {"index": index, "term": self._current_term}

    def read(self, token: int) -> bool:
        """Linearizable read (ReadIndex); host.read_ready(token) fires when it may be served."""
        if self._role == "leader":
            self._leader_read(token)
            return True
        if not self._config.follower_reads or self._role != "follower" or self._leader_id is None:
            return False
        if self._bugs.get("followerOwnCommit"):
            self._follower_reads.append(_FollowerRead("", 0, token, self._commit_index, 0))
            self._serve_reads()
            return True
        self._read_seq += 1
        rid = f"{self._read_nonce}.{self._read_seq}"
        self._follower_reads.append(_FollowerRead(rid, self._read_seq, token, None, self._host.now()))
        self._send(self._leader_id, {"type": "ReadIndex", "term": self._current_term, "id": rid})
        return True

    def _ask_again(self) -> None:
        """Ask the leader again, in one request under a new id, when some read has waited
        election_timeout_min_ms for its index, at most once per election_timeout_min_ms. Its answer
        serves every read waiting, as any answer to a later request does (DECISIONS.md, "Follower
        reads asked again")."""
        if not any(f.index is None for f in self._follower_reads):
            return
        now = self._host.now()
        min_ms = self._config.election_timeout_min_ms
        if now - self._asked_again_at < min_ms:
            return
        if not any(f.index is None and now - f.sent_at >= min_ms for f in self._follower_reads):
            return
        self._asked_again_at = now
        self._read_seq += 1
        rid = f"{self._read_nonce}.{self._read_seq}"
        self._send(cast(NodeId, self._leader_id), {"type": "ReadIndex", "term": self._current_term, "id": rid})

    def cancel_read(self, token: int) -> None:
        """Forget the read registered under `token`: its caller gave up. A follower stops asking the
        leader for its index; a leader stops waiting to serve it."""
        self._follower_reads = [f for f in self._follower_reads if f.token != token]
        self._reads = [r for r in self._reads if r.remote is not None or r.token != token]

    def _leader_read(self, token: int, remote: Optional[tuple[NodeId, str]] = None) -> None:
        if self._config.lease_reads and self._term_committed() and self._lease_valid():
            self.stats.lease_hits += 1
            self._reads.append(_Read(token, self._commit_index, 0, remote))
            self._serve_reads()
            return
        index = self._commit_index if self._term_committed() else None
        if self._config.share_read_rounds is not False and self._confirmed_round() < self._round:
            rnd = self._round if self._bugs.get("readJoinsSentRound") else self._round + 1
            self._reads.append(_Read(token, index, rnd, remote))
            self._serve_reads()
            return
        self._start_round()
        self._reads.append(_Read(token, index, self._round, remote))
        for p in self._peers():
            self._send_append_entries(p)
        self._serve_reads()

    def _reads_await_round(self) -> bool:
        return any(r.round > self._round for r in self._reads)

    def _handle_read_index(self, frm: NodeId, m: Message) -> None:
        # A server this leader does not replicate to (removed, or not yet added) would wait for the
        # index forever: nothing brings its log there. Refused, its caller goes elsewhere.
        if m["term"] < self._current_term or self._role != "leader" or frm not in self._replica_targets():
            self._send(frm, {"type": "ReadIndexReply", "term": self._current_term, "id": m["id"], "index": None})
            return
        self._leader_read(0, (frm, m["id"]))

    def _handle_read_index_reply(self, m: Message) -> None:
        if m["term"] != self._current_term:
            return
        # The answer to request n serves, or refuses, every read first asked for in requests up to n.
        nonce, dot, num = m["id"].rpartition(".")
        if not dot or nonce != self._read_nonce or not num.isdigit():
            return
        n = int(num)
        rs = [f for f in self._follower_reads if f.index is None and f.seq <= n]
        if not rs:
            return
        if m["index"] is None:
            self._follower_reads = [f for f in self._follower_reads if f not in rs]
            for r in rs:
                self._host.read_refused(r.token)
            return
        for r in rs:
            r.index = m["index"]
        self._serve_reads()

    def change_config(self, voters: Sequence[NodeId]) -> Optional[dict[str, int]]:
        """Single-server membership change (dissertation 4.1): where it was placed, or None if refused."""
        if self._role != "leader" or self._transfer_target is not None:
            return None
        if not self._bugs.get("changeBeforeTermCommit") and self._term_at(self._commit_index) != self._current_term:
            return None
        if self._config_index > self._commit_index:
            return None
        nxt = sorted(dict.fromkeys(voters))
        if len(nxt) == 0 or any(v not in self._cluster for v in nxt):
            return None
        changed = sum(1 for v in nxt if v not in self._voters) + sum(1 for v in self._voters if v not in nxt)
        if changed == 0 or (changed > 1 and not self._bugs.get("multiServerChange")):
            return None
        self._log.append({"term": self._current_term, "command": {"config": nxt}})
        index = self._last_log_index()
        self._mark_dirty(index)
        self._refresh_config()
        self._persist()
        self._flush()
        self._advance_commit_index()
        for p in self._peers():
            self._send_append_entries(p)
        return {"index": index, "term": self._current_term}

    def set_cluster(self, cluster: Sequence[NodeId]) -> None:
        """Every server that a change may name from now on. Which of them vote is the log's to say."""
        self._cluster = list(cluster)

    def on_timer(self, kind: TimerKind) -> None:
        if self._bugs.get("lazySync"):
            self._flush(True)
        if kind == "contact":
            self._leader_contact = False
            return
        if kind == "quorum":
            return self._check_quorum()
        if kind == "transfer":
            return self._abort_transfer()
        if kind == "catchUp":
            return self._check_catch_up()
        if kind == "election":
            if self._role != "leader":
                self._lose_leader()
                if not self._is_voter(self.id):
                    self._reset_election_timer()
                elif self._config.pre_vote is not False:
                    self._start_pre_vote()
                else:
                    self._start_election()
            return
        if self._role == "leader":
            if self._config.lease_reads or self._reads_await_round():
                self._start_round()
            # Rewind a peer that made no progress over a whole interval, pipelining or not: a
            # follower that pipelines holds a request past its log without answering, so a leader
            # that does not pipeline would otherwise resend the same request to it forever
            # (DECISIONS.md, "Mixed pipelining"). Since a follower holds one only from a leader it
            # has matched, this is a backstop there.
            self._rewind_stalled()
            for p in self._replica_targets():
                self._send_append_entries(p)
            self._host.set_timer("heartbeat", self._config.heartbeat_interval_ms)

    def on_message(self, frm: NodeId, msg: Message) -> None:
        t = msg["type"]
        if t == "RequestVote" and msg.get("preVote"):
            return self._handle_pre_vote(msg)
        if t == "RequestVoteReply" and msg.get("preVote"):
            return self._handle_pre_vote_reply(frm, msg)
        if (
            t == "RequestVote"
            and not msg.get("transfer")
            and msg["term"] > self._current_term
            and (self._leader_contact or self._role == "leader")
        ):
            self._send(msg["candidateId"], {"type": "RequestVoteReply", "term": self._current_term, "voteGranted": False})
            return
        if msg["term"] > self._current_term:
            self._adopt_term(msg["term"])
        if t == "RequestVote":
            self._handle_request_vote(msg)
        elif t == "RequestVoteReply":
            self._handle_request_vote_reply(frm, msg)
        elif t == "AppendEntries":
            self._handle_append_entries(msg)
        elif t == "AppendEntriesReply":
            self._handle_append_entries_reply(frm, msg)
        elif t == "InstallSnapshot":
            self._handle_install_snapshot(msg)
        elif t == "InstallSnapshotReply":
            self._handle_install_snapshot_reply(frm, msg)
        elif t == "TimeoutNow":
            self._handle_timeout_now(msg)
        elif t == "ReadIndex":
            self._handle_read_index(frm, msg)
        elif t == "ReadIndexReply":
            self._handle_read_index_reply(msg)

    # --- Elections -------------------------------------------------------------

    def _lose_leader(self) -> None:
        """No word from the leader for an election timeout: forget it, and give up the follower reads
        waiting on it, which nothing else would end while the term stands still (DECISIONS.md,
        "Refused reads told")."""
        self._leader_id = None
        gone = self._follower_reads
        if not gone:
            return
        self._follower_reads = []
        for f in gone:
            self._host.read_refused(f.token)

    def _start_pre_vote(self) -> None:
        if self._bugs.get("preVoteBumpsTerm"):
            self._current_term += 1
            self._voted_for = None
            self._persist()
        self._pre_vote_term = self._current_term if self._bugs.get("preVoteBumpsTerm") else self._current_term + 1
        self._pre_votes = {self.id}
        self._leader_id = None
        self._reset_election_timer()
        if self._count_votes(self._pre_votes) >= self._majority():
            return self._pre_vote_won()
        req = {
            "type": "RequestVote",
            "term": self._pre_vote_term,
            "candidateId": self.id,
            "lastLogIndex": self._last_log_index(),
            "lastLogTerm": self._last_log_term(),
            "preVote": True,
        }
        targets = [p for p in self._cluster if p != self.id] if self._bugs.get("countNonVoterVotes") else self._peers()
        for p in targets:
            self._send(p, req)

    def _handle_pre_vote(self, m: Message) -> None:
        grant = (
            m["term"] > self._current_term
            and not self._leader_contact
            and self._role != "leader"
            and self._candidate_up_to_date(m["lastLogIndex"], m["lastLogTerm"])
        )
        self._send(
            m["candidateId"],
            {"type": "RequestVoteReply", "term": m["term"] if grant else self._current_term, "voteGranted": grant, "preVote": True},
        )

    def _handle_pre_vote_reply(self, frm: NodeId, m: Message) -> None:
        if not m["voteGranted"]:
            if m["term"] > self._current_term:
                self._adopt_term(m["term"])
            return
        if self._pre_votes is None or m["term"] != self._pre_vote_term:
            return
        self._pre_votes.add(frm)
        if self._count_votes(self._pre_votes) >= self._majority():
            self._pre_vote_won()

    def _pre_vote_won(self) -> None:
        self._pre_votes = None
        if self._bugs.get("preVoteElects"):
            self._current_term = self._pre_vote_term
            self._voted_for = self.id
            self._persist()
            return self._become_leader()
        self._start_election()

    def _start_election(self, by_transfer: bool = False) -> None:
        self._campaign_by_transfer = by_transfer
        self._pre_votes = None
        self._follower_reads = []
        self._current_term += 1
        self._role = "candidate"
        self._voted_for = self.id
        self._leader_id = None
        self._persist()
        self._votes = {self.id}
        self._reset_election_timer()
        if self._count_votes(self._votes) >= self._majority():
            self._become_leader()
            return
        req: Message = {
            "type": "RequestVote",
            "term": self._current_term,
            "candidateId": self.id,
            "lastLogIndex": self._last_log_index(),
            "lastLogTerm": self._last_log_term(),
        }
        if by_transfer and not self._bugs.get("transferWithoutFlag"):
            req["transfer"] = True
        targets = [p for p in self._cluster if p != self.id] if self._bugs.get("countNonVoterVotes") else self._peers()
        for p in targets:
            self._send(p, req)

    def _handle_request_vote(self, m: Message) -> None:
        grant = False
        # Leases: this server has promised a leader its vote to no one else for a while. on_message
        # holds it to that for a newer term, but another message may have brought that term here first
        # (DECISIONS.md, "Leases sized by what each server promised").
        promised = self._config.lease_reads and self._leader_contact and m.get("transfer") is not True
        if m["term"] == self._current_term and not promised:
            free = self._voted_for is None or self._voted_for == m["candidateId"] or self._bugs.get("voteTwicePerTerm") is True
            if free and self._candidate_up_to_date(m["lastLogIndex"], m["lastLogTerm"]):
                grant = True
                if self._voted_for != m["candidateId"]:
                    self._voted_for = m["candidateId"]
                    self._persist()
                self._reset_election_timer()
        self._send(m["candidateId"], {"type": "RequestVoteReply", "term": self._current_term, "voteGranted": grant})

    def _handle_request_vote_reply(self, frm: NodeId, m: Message) -> None:
        if self._role != "candidate":
            return
        if m["term"] != self._current_term and self._bugs.get("countStaleVotes") is not True:
            return
        if not m["voteGranted"]:
            return
        self._votes.add(frm)
        if self._count_votes(self._votes) >= self._majority():
            self._become_leader()

    def _become_leader(self) -> None:
        if self._campaign_by_transfer:
            self.stats.transfer_wins += 1
        self._campaign_by_transfer = False
        self._transfer_target = None
        self._timeout_now_sent = False
        self._lease_revoked = False
        self._catch_up = None
        self._role = "leader"
        self._leader_id = self.id
        self._votes.clear()
        self._pre_votes = None
        self._recent_active.clear()
        if self._config.check_quorum is not False:
            self._host.set_timer("quorum", self._config.election_timeout_min_ms)
        self._round = 0
        self._round_sent_at.clear()
        self._lease_floor_round = 0
        self._reads = []
        self._next_index.clear()
        self._match_index.clear()
        self._match_at_heartbeat.clear()
        self._heartbeats = 0
        self._backed_to.clear()
        self._snapshot_sent.clear()
        self._acked_round.clear()
        self._promised_until.clear()
        self._track_peers()
        if self._config.noop_on_election is not False:
            self._log.append({"term": self._current_term, "command": None})
            self._mark_dirty(self._last_log_index())
            self._track_peers()
            self._persist()
            self._flush()
            self._advance_commit_index()
        for p in self._peers():
            self._send_append_entries(p)
        self._host.set_timer("heartbeat", self._config.heartbeat_interval_ms)

    def _candidate_up_to_date(self, last_index: int, last_term: int) -> bool:
        my_term = self._last_log_term()
        return last_term > my_term or (last_term == my_term and last_index >= self._last_log_index())

    # --- Replication -----------------------------------------------------------

    def _send_append_entries(self, peer: NodeId) -> None:
        if self._config.batch and not self._ending_batch:
            self._append_owed[peer] = None
            return
        nxt = self._next_index.get(peer, self._last_log_index() + 1)
        if nxt <= self._kept_base:
            return self._send_snapshot_piece(peer)
        prev_log_index = nxt - 1
        frm = prev_log_index - self._snap_index
        msg: dict[str, Any] = {
            "type": "AppendEntries",
            "term": self._current_term,
            "leaderId": self.id,
            "prevLogIndex": prev_log_index,
            "prevLogTerm": self._term_at(prev_log_index),
            "entries": self._entries_from(frm, self._config.max_entries_per_message),
            "leaderCommit": self._commit_index,
            "round": self._round,
        }
        if self._config.pipeline is not False:
            self._next_index[peer] = nxt + len(msg["entries"])
        self._send(peer, msg)

    def _rewind_stalled(self) -> None:
        # A server that a new leader has not heard from yet may only be busy, and not lack what was kept: sent the first of that,
        # it says so if it does. Not for longer, as one that holds requests for a gap (_hold_early) says nothing either.
        c = self._config
        busy = len(self._kept) > 0 and self._heartbeats * c.heartbeat_interval_ms < 2 * c.election_timeout_max_ms
        self._heartbeats += 1
        for p in self._replica_targets():
            match = self._match_index.get(p, 0)
            nxt = self._next_index.get(p)
            if nxt is not None and nxt > match + 1 and self._match_at_heartbeat.get(p) == match:
                self._next_index[p] = min(nxt, self._kept_base + 1) if busy and match == 0 else match + 1
                self._backed_to.pop(p, None)
            self._match_at_heartbeat[p] = match

    def _follow_leader(self, leader_id: NodeId) -> None:
        self._role = "follower"
        self._votes.clear()
        self._pre_votes = None
        self._campaign_by_transfer = False
        self._leader_id = leader_id
        self._reset_election_timer()
        self._leader_contact = True
        self._host.set_timer("contact", self._config.election_timeout_min_ms)
        self._ask_again()

    def _handle_append_entries(self, m: Message) -> None:
        if m["term"] < self._current_term:
            return self._reply_append({**m, "round": 0}, False)
        if self._role == "leader":
            return
        self._follow_leader(m["leaderId"])

        prev_log_index = m["prevLogIndex"]
        prev_log_term = m["prevLogTerm"]
        entries = m["entries"]
        if prev_log_index < self._snap_index:
            skip = self._snap_index - prev_log_index
            if skip >= len(entries):
                return self._reply_append(m, True, prev_log_index + len(entries))
            entries = entries[skip:]
            prev_log_index = self._snap_index
            prev_log_term = self._snap_term

        if not self._bugs.get("skipPrevLogCheck"):
            if (
                self._config.pipeline is not False
                and prev_log_index > self._last_log_index()
                and self._matched_term == m["term"]
            ):
                return self._hold_early(m)
            if prev_log_index > self._last_log_index() or self._term_at(prev_log_index) != prev_log_term:
                return self._reply_append(m, False)

        base = min(prev_log_index, self._last_log_index()) if self._bugs.get("skipPrevLogCheck") else prev_log_index
        changed = False
        new_config = False
        for k, incoming in enumerate(entries):
            index = base + 1 + k
            if index <= self._last_log_index():
                if self._term_at(index) == incoming["term"]:
                    continue
                del self._log[index - self._snap_index - 1 :]
            self._mark_dirty(index)
            new_config = self._config_moves(index, entries[k:])
            self._log.extend(entries[k:])
            self._term_run = None
            changed = True
            break
        if changed:
            if new_config:
                self._refresh_config()
            self._persist()

        last_new = base + len(entries)
        if m["leaderCommit"] > self._commit_index:
            self._commit_index = max(self._commit_index, min(m["leaderCommit"], last_new))
            self._apply_committed()
        self._reply_append(m, True, last_new)
        if self._config.pipeline is not False:
            self._drain_early()

    def _hold_early(self, m: Message) -> None:
        if m["term"] != self._early_term:
            self._early.clear()
            self._early_term = m["term"]
        held = self._early.get(m["prevLogIndex"])
        if held is not None:
            if len(m["entries"]) > len(held["entries"]):
                self._early[m["prevLogIndex"]] = m
        elif len(self._early) < self._config.max_entries_per_message:
            self._early[m["prevLogIndex"]] = m

    def _drain_early(self) -> None:
        if self._draining:
            return
        self._draining = True
        while True:
            if self._early_term != self._current_term or self._role != "follower":
                self._early.clear()
                break
            first: Optional[int] = None
            for k in self._early:
                if k <= self._last_log_index() and (first is None or k < first):
                    first = k
            if first is None:
                break
            m = self._early.pop(first)
            self._handle_append_entries(m)
        self._draining = False

    def _reply_append(self, req: Message, success: bool, match_index: int = 0) -> None:
        if success:
            self._matched_term = req["term"]
        self._send(
            req["leaderId"],
            {
                "type": "AppendEntriesReply",
                "term": self._current_term,
                "success": success,
                "matchIndex": match_index if success else self._last_log_index(),
                "round": req["round"],
                "prevLogIndex": req["prevLogIndex"],
                **({"promise": self._promise()} if self._config.lease_reads else {}),
            },
        )

    def _entries_from(self, frm: int, most: int) -> list[LogEntry]:
        """Up to `most` entries from _log[frm] on; below 0, `frm` counts back into those kept from before the snapshot."""
        if frm >= 0:
            return self._log[frm : frm + most]
        at = len(self._kept) + frm
        kept = self._kept[at : at + most]
        return kept + self._log[: most - len(kept)]

    def _send_snapshot_piece(self, peer: NodeId, skip: bool = False) -> None:
        """Figure 13, leader: the piece of the snapshot this server should get next. One piece is in
        flight at a time; the reply says where the next starts."""
        current = self._snapshot
        assert current is not None
        sent = self._snapshot_sent.get(peer)
        if sent is not None and sent["offset"] >= len(sent["text"]):
            sent = None
        # Kept from its first piece on, though nothing has answered that yet: an answer about a
        # snapshot since replaced moves nothing, so a leader that took one more often than a round
        # trip would send first pieces for ever (DECISIONS.md, "A snapshot kept from its first piece").
        if sent is None:
            if self._snapshot_text_cache is None or self._snapshot_text_cache[0] is not current:
                self._snapshot_text_cache = (current, snapshot_text(current["data"]))
            sent = {"snapshot": current, "text": self._snapshot_text_cache[1], "offset": 0, "silent": 0, "arrived": 0, "skip": skip}
            self._snapshot_sent[peer] = sent
        # As it is now: one that was offered may have come to be needed, by a server that a version
        # without "skip" runs since, and the other way about.
        sent["skip"] = skip
        snap, text, offset = sent["snapshot"], sent["text"], sent["offset"]
        size = self._config.snapshot_chunk_size
        self._send(
            peer,
            {
                "type": "InstallSnapshot",
                "term": self._current_term,
                "leaderId": self.id,
                "lastIncludedIndex": snap["lastIncludedIndex"],
                "lastIncludedTerm": snap["lastIncludedTerm"],
                "config": snap["config"],
                "offset": offset,
                "data": text[offset : offset + size],
                "done": offset + size >= len(text),
                "round": self._round,
                **({"skip": True} if sent["skip"] else {}),
            },
        )

    def _handle_install_snapshot(self, m: Message) -> None:
        """Figure 13, receiver (src/node.ts handleInstallSnapshot). One that is offered ("skip") is for a server that holds the
        entries and is slow to apply them: it is news if it is past last_applied. Entries known to be committed after it stay so, and
        are applied next."""
        if m["term"] < self._current_term:
            return self._reply_snapshot({**m, "round": 0}, 0, 0)
        if self._role == "leader":
            return
        self._follow_leader(m["leaderId"])
        index = m["lastIncludedIndex"]
        if index <= (self._last_applied if m.get("skip") else self._commit_index) and not self._bugs.get("installStaleSnapshot"):
            self._incoming = None
            return self._reply_snapshot(m, index, 0)
        # 2-5. The same leader term, index and last term mean the same snapshot, so the same text.
        inc = self._incoming
        if inc is not None and not (inc["term"] == m["term"] and inc["index"] == index and inc["lastTerm"] == m["lastIncludedTerm"]):
            inc = None  # another snapshot's pieces: nothing here continues them
        held = inc["length"] if inc is not None else 0
        if inc is not None and m["offset"] < held:
            return self._reply_snapshot(m, 0, held)  # a repeat
        # A first piece starts again, unless it is a late one of an older snapshot from the same leader.
        cur = self._incoming
        older = cur is not None and cur["term"] == m["term"] and index < cur["index"]
        if m["offset"] == 0 and not older:
            self._incoming = {"term": m["term"], "index": index, "lastTerm": m["lastIncludedTerm"], "parts": [m["data"]], "length": len(m["data"])}
        elif inc is not None and m["offset"] == held:
            inc["parts"].append(m["data"])
            inc["length"] += len(m["data"])
        else:
            return self._reply_snapshot(m, 0, held)  # a gap: ask from what we hold
        got = self._incoming
        assert got is not None
        if not m["done"]:
            return self._reply_snapshot(m, 0, got["length"])
        self._incoming = None
        text = "".join(got["parts"])
        received = getattr(self._host, "received", None)
        try:
            data, kept = received(text) if received is not None else (json.loads(text), None)
        except (ValueError, RecursionError):
            return self._reply_snapshot(m, 0, 0)  # not what the leader sent: start again
        snap: Snapshot = {"lastIncludedIndex": index, "lastIncludedTerm": m["lastIncludedTerm"], "config": m["config"],
                          "data": data if received is None else kept}
        keep = (
            not self._bugs.get("discardLogOnInstall")
            and index > self._snap_index
            and index <= self._last_log_index()
            and self._term_at(index) == snap["lastIncludedTerm"]
        )
        self._mark_dirty(min(self._commit_index, index) + 1)
        self._log = self._log[index - self._snap_index :] if keep else []
        self._term_run = None
        self._kept = []  # the snapshot need not follow on from them
        self._snapshot = snap
        self._commit_index = max(self._commit_index, index) if m.get("skip") else index
        self._last_applied = index
        self._refresh_config()
        self._persist()
        self._host.restore(snap if received is None else {**snap, "data": data})
        self._reply_snapshot(m, index, got["length"])
        self._serve_reads()

    def _reply_snapshot(self, req: Message, match_index: int, offset: int) -> None:
        if match_index > 0:
            self._matched_term = req["term"]
        self._send(
            req["leaderId"],
            {
                "type": "InstallSnapshotReply",
                "term": self._current_term,
                "matchIndex": match_index,
                "lastIncludedIndex": req["lastIncludedIndex"],
                "offset": offset,
                "round": req["round"],
                **({"promise": self._promise()} if self._config.lease_reads else {}),
            },
        )

    def _handle_install_snapshot_reply(self, frm: NodeId, m: Message) -> None:
        if self._role != "leader" or m["term"] != self._current_term:
            return
        self._ack_round(frm, m["round"], m.get("promise"))
        # Send again only on news: a reply that moves nothing (a repeat, or an answer to a
        # heartbeat's copy) would otherwise start another chain of sends, one more per heartbeat.
        sent = self._snapshot_sent.get(frm)
        named = sent is not None and sent["snapshot"]["lastIncludedIndex"] == m["lastIncludedIndex"]
        moved = sent is not None and named and m["offset"] != sent["offset"]
        if sent is not None and moved:
            if m["offset"] > sent["offset"] and self._catch_up is not None and self._catch_up.id == frm:
                self._catch_up.pieces = True
            sent["offset"] = m["offset"]
        before = self._match_index.get(frm, 0)
        match = max(before, m["matchIndex"])
        self._match_index[frm] = match
        if match > before:
            self._backed_to.pop(frm, None)
        self._next_index[frm] = max(self._next_index.get(frm, 1), match + 1)
        # One that is offered may be of entries that the server holds: only the answer to it tells.
        held = match if sent is None or not sent["skip"] else m["matchIndex"] if named else 0
        if sent is not None and (held >= sent["snapshot"]["lastIncludedIndex"] or (named and m["offset"] == 0)):
            del self._snapshot_sent[frm]  # installed, or the server has none of it: the newest next
        self._advance_commit_index()
        nxt = self._next_index.get(frm, 1)
        if sent is not None and moved and sent["skip"] and nxt > self._kept_base and frm in self._snapshot_sent:
            self._send_snapshot_piece(frm, True)
        if nxt <= self._last_log_index() and (nxt > self._kept_base or moved or match > before):
            self._send_append_entries(frm)
        self._serve_reads()
        self._maybe_send_timeout_now()
        self._catch_up_progress(frm)

    def _handle_append_entries_reply(self, frm: NodeId, m: Message) -> None:
        if self._role != "leader" or m["term"] != self._current_term:
            return
        self._ack_round(frm, m["round"], m.get("promise"))
        match = self._match_index.get(frm, 0)
        nxt = self._next_index.get(frm, 1)
        if m["success"]:
            new_match = max(match, m["matchIndex"])
            self._match_index[frm] = new_match
            if new_match > match:
                self._backed_to.pop(frm, None)
            self._next_index[frm] = max(nxt, new_match + 1)
            # Caught up past a transfer under way (by entries already in flight): drop it and its text.
            sent = self._snapshot_sent.get(frm)
            if sent is not None and not sent["skip"] and new_match >= sent["snapshot"]["lastIncludedIndex"]:
                del self._snapshot_sent[frm]
            self._advance_commit_index()
            if self._next_index.get(frm, 1) <= self._last_log_index():
                self._send_append_entries(frm)
            self._serve_reads()
            self._maybe_send_timeout_now()
            self._catch_up_progress(frm)
            return
        if self._config.pipeline is not False:
            prev = m.get("prevLogIndex")
            if prev is None:
                prev = nxt - 1
            if prev <= match:
                return self._serve_reads()
            if prev > self._backed_to.get(frm, prev):
                return self._serve_reads()
            backed = max(match + 1, min(prev, m["matchIndex"] + 1))
            if backed < nxt:
                self._next_index[frm] = backed
                self._backed_to[frm] = backed - 1
                self._send_append_entries(frm)
            return self._serve_reads()
        backed = max(match + 1, min(nxt - 1, m["matchIndex"] + 1))
        self._next_index[frm] = max(1, backed)
        self._send_append_entries(frm)
        self._serve_reads()

    # --- Reads (dissertation section 6.4) ----------------------------------------

    def _ack_round(self, frm: NodeId, round: int, promise: Optional[float] = None) -> None:
        self._recent_active.add(frm)
        echoed = self._round if self._bugs.get("readStaleAcks") else round
        if echoed <= self._acked_round.get(frm, 0):
            return
        self._acked_round[frm] = echoed
        if self._config.lease_reads:
            self._promised_until[frm] = self._promise_end(echoed, promise)

    def _start_round(self) -> None:
        self._round += 1
        if not self._config.lease_reads:
            return
        now = self._host.now()
        self._round_sent_at[self._round] = now
        # No promise counts for longer than election_timeout_min_ms, so older rounds are of no more use.
        for r, sent_at in list(self._round_sent_at.items()):
            if now - sent_at < self._config.election_timeout_min_ms:
                break
            del self._round_sent_at[r]

    def _confirmed_round(self) -> int:
        rounds = [self._acked_round.get(p, 0) for p in self._peers()]
        if self._is_voter(self.id):
            rounds.append(self._round)
        rounds.sort(reverse=True)
        k = self._majority() - 1
        return rounds[k] if k < len(rounds) else 0

    def _drift(self) -> float:
        """A bound on this server's clock: the fraction its rate may differ from real time."""
        return 0 if self._bugs.get("leaseIgnoresDrift") else (self._config.max_clock_drift or 0)

    def _promise(self) -> float:
        """Real ms for which this server, having just heard from a leader, votes for no one else: the
        4.2.3 rule holds for election_timeout_min_ms of its clock, which may run fast, and a restart
        counts as contact."""
        return self._config.election_timeout_min_ms / (1 + self._drift())

    def _promise_end(self, round: int, promise: Optional[float]) -> float:
        """Local time until which a promise made in answer to `round` surely holds. It began after the
        round was sent, and this clock may run slow. Never counted for longer than this server's own."""
        start = self._host.now() if self._bugs.get("leaseFromReply") else self._round_sent_at.get(round)
        if start is None or promise is None:
            return -INF
        return start + min(promise, self._promise()) * (1 - self._drift())

    def _lease_expiry(self) -> float:
        """Local time the lease runs out (dissertation 6.4.1): the last moment at which a majority still
        holds to its promise (this server to its own, from the latest round)."""
        floor = self._lease_floor_round
        ends = [self._promised_until.get(p, -INF) if self._acked_round.get(p, 0) > floor else -INF for p in self._peers()]
        if self._is_voter(self.id):
            ends.append(self._promise_end(self._round, self._promise()) if self._round > floor else -INF)
        ends.sort(reverse=True)
        k = self._majority() - 1
        return ends[k] if k < len(ends) else -INF

    # --- Catching up a new server (dissertation 4.2.1) ---------------------------

    def add_server(self, id: NodeId) -> bool:
        """Add a server as a voter once it has caught up. False if refused."""
        if self._role != "leader" or self._transfer_target is not None or self._catch_up is not None:
            return False
        if self._is_voter(id) or id not in self._cluster:
            return False
        if self._term_at(self._commit_index) != self._current_term or self._config_index > self._commit_index:
            return False
        if self._bugs.get("promoteBeforeCaughtUp"):
            return self._promote(id)
        now = self._host.now()
        self._catch_up = _CatchUp(id, 1, self._last_log_index(), now, -1)
        if id not in self._next_index:
            self._next_index[id] = self._last_log_index() + 1
            self._match_index[id] = 0
        self._host.set_timer("catchUp", self._config.election_timeout_min_ms)
        self._send_append_entries(id)
        return True

    def _catch_up_progress(self, frm: NodeId) -> None:
        c = self._catch_up
        if self._role != "leader" or c is None or c.id != frm:
            return
        if self._match_index.get(frm, 0) < c.end:
            return
        now = self._host.now()
        if now - c.started_at < self._config.election_timeout_min_ms:
            self._catch_up = None
            if not self._promote(frm):
                self.stats.catch_up_aborts += 1
            return
        if c.round >= 10:
            return self._abort_catch_up()
        c.round += 1
        c.end = self._last_log_index()
        c.started_at = now

    def _arrived(self, id: NodeId) -> int:
        """How much has come to a server of what it needs next, where the host can tell (Host.arrived)."""
        sent = self._snapshot_sent.get(id)
        piece = None if sent is None else (sent["snapshot"]["lastIncludedIndex"], sent["offset"])
        tells = getattr(self._host, "arrived", None)
        return 0 if tells is None else tells(id, self._match_index.get(id, 0), piece)

    def _check_catch_up(self) -> None:
        """Every election timeout: a server that has taken nothing for CATCH_UP_PATIENCE checks in
        a row is given up on. One check was too few: a server's answers wait for its disk, and a
        new one's first progress takes two syncs (its term, then the entries), so syncs over about
        150 ms had it given up on before it answered (DECISIONS.md, "A new server's first answers
        on a slow disk"). More of what it needs next that comes is progress too, where the host can tell:
        on a slow way one message takes longer than that. Only more than ever came, as what is cut off
        goes again (DECISIONS.md, "A new server on a slow way
        is waited for"). Nor is one given up on that says that its disk is at work (DECISIONS.md, "A new server
        at work on its disk is waited for"), for CATCH_UP_WORK checks at most, as one that starts again and again
        says so for good."""
        c = self._catch_up
        if self._role != "leader" or c is None:
            return
        match = self._match_index.get(c.id, 0)
        # A snapshot moves match_index only with its last piece, so pieces taken count as progress.
        moved = match > c.checked or c.pieces
        arrived = self._arrived(c.id)
        asks = getattr(self._host, "working", None)
        working = asks is not None and asks(c.id)  # asked each time, as it is of the time since
        if match > c.checked:
            c.worked = 0  # not for pieces alone: one that starts again takes them again
        if moved or arrived > c.arrived:
            c.stalls = 0
            c.arrived = arrived
        elif working and c.worked < CATCH_UP_WORK:
            c.stalls = 0
            c.worked += 1
        else:
            c.stalls += 1
            if c.stalls >= CATCH_UP_PATIENCE:
                return self._abort_catch_up()
        c.checked = match
        c.pieces = False
        self._host.set_timer("catchUp", self._config.election_timeout_min_ms)

    def _drop_catch_up(self) -> None:
        if self._catch_up is not None:
            self._catch_up = None
            self.stats.catch_up_drops += 1

    def _abort_catch_up(self) -> None:
        self._catch_up = None
        self.stats.catch_up_aborts += 1

    def _promote(self, id: NodeId) -> bool:
        placed = self.change_config([*self._voters, id]) is not None
        if placed:
            self.stats.catch_up_promotions += 1
        return placed

    # --- Leadership transfer (dissertation 3.10) ---------------------------------

    def transfer_leadership(self, target: NodeId) -> bool:
        """Hand leadership to another voter. False if refused."""
        if self._role != "leader" or self._transfer_target is not None:
            return False
        if target == self.id or not self._is_voter(target):
            return False
        self._transfer_target = target
        self._timeout_now_sent = False
        self._host.set_timer("transfer", self._config.election_timeout_max_ms)
        if self._bugs.get("transferBeforeCaughtUp"):
            self._send_timeout_now()
        else:
            self._maybe_send_timeout_now()
            if not self._timeout_now_sent:
                self._send_append_entries(target)
        return True

    def _maybe_send_timeout_now(self) -> None:
        if self._role != "leader" or self._transfer_target is None or self._timeout_now_sent:
            return
        if not self._is_voter(self._transfer_target):
            return self._abort_transfer()
        if self._match_index.get(self._transfer_target, 0) < self._last_log_index():
            return
        self._send_timeout_now()

    def _send_timeout_now(self) -> None:
        target = self._transfer_target
        self._timeout_now_sent = True
        self._lease_revoked = True
        self.stats.timeout_nows_sent += 1
        self._send(target, {"type": "TimeoutNow", "term": self._current_term, "leaderId": self.id})  # type: ignore[arg-type]

    def _abort_transfer(self) -> None:
        self._transfer_target = None
        self._timeout_now_sent = False
        if self._bugs.get("leaseAfterAbortedTransfer"):
            self._lease_revoked = False

    def _handle_timeout_now(self, m: Message) -> None:
        if m["term"] != self._current_term or self._role == "leader" or not self._is_voter(self.id):
            return
        self._start_election(True)

    def _check_quorum(self) -> None:
        if self._role != "leader":
            return
        heard = 1 if self._is_voter(self.id) else 0
        for p in self._peers():
            if p in self._recent_active:
                heard += 1
        # A first piece to a server not heard from for CATCH_UP_PATIENCE checks in a row: it may be
        # down for long, so the next one is of the newest snapshot. One check was too few: the host
        # may hold the piece for this server's own disk, longer than a check, and a leader that then
        # replaced it ignored the answer (DECISIONS.md, "A snapshot kept from its first piece"). Nor
        # is one replaced while more of it comes, where the host can tell: on a slow way it takes
        # longer than that (DECISIONS.md, "A snapshot on its way is not replaced").
        for p, sent in list(self._snapshot_sent.items()):
            arrived = self._arrived(p) if sent["offset"] == 0 else 0
            sent["silent"] = 0 if p in self._recent_active or arrived > sent["arrived"] else sent["silent"] + 1
            sent["arrived"] = max(arrived, sent["arrived"])
            if sent["offset"] == 0 and sent["silent"] >= CATCH_UP_PATIENCE:
                del self._snapshot_sent[p]
        if not self._bugs.get("checkQuorumNeverResets"):
            self._recent_active.clear()
        if heard < self._majority():
            return self._step_down()
        self._host.set_timer("quorum", self._config.election_timeout_min_ms)

    def _term_committed(self) -> bool:
        return self._bugs.get("readBeforeTermCommit") is True or self._term_at(self._commit_index) == self._current_term

    def _serve_reads(self) -> None:
        if self._follower_reads:
            ready_f = [
                f
                for f in self._follower_reads
                if f.index is not None and (self._last_applied >= f.index or self._bugs.get("followerSkipsApplyWait") is True)
            ]
            if ready_f:
                done = {id(f) for f in ready_f}
                self._follower_reads = [f for f in self._follower_reads if id(f) not in done]
                for f in ready_f:
                    self._host.read_ready(f.token)
        if self._role != "leader" or not self._reads:
            return
        if self._term_committed():
            for r in self._reads:
                if r.index is None:
                    r.index = self._commit_index
        confirmed = self._confirmed_round()
        ready = [
            r
            for r in self._reads
            if r.index is not None
            and (r.round <= confirmed or self._bugs.get("readWithoutQuorum") is True)
            and (r.remote is not None or self._last_applied >= r.index)
        ]
        if confirmed >= self._round and self._reads_await_round():
            self._start_round()
            for p in self._peers():
                self._send_append_entries(p)
        if not ready:
            return
        done = {id(r) for r in ready}
        self._reads = [r for r in self._reads if id(r) not in done]
        for r in ready:
            if r.remote is None:
                self._host.read_ready(r.token)
                continue
            self.stats.read_indexes_given += 1
            to, rid = r.remote
            self._send(to, {"type": "ReadIndexReply", "term": self._current_term, "id": rid, "index": r.index})

    def _advance_commit_index(self) -> None:
        if self._role != "leader":
            return
        last = self._last_log_index()
        if last <= self._commit_index:
            return
        # How many servers hold index n falls as n rises, so the highest n a majority holds is the
        # majority-th highest of what each counts toward: O(servers), where walking down from the
        # last index cost O(entries not yet committed) on every proposal (DECISIONS.md, "Benchmarks").
        held: list[int] = []
        if self._is_voter(self.id):
            synced = not self._config.batch or self._bugs.get("batchCountsUnsynced") is True
            held.append(last if synced else int(min(last, self._unsynced_from - 1)))
        for p in self._peers():
            held.append(self._match_index.get(p, 0))
        if self._bugs.get("countLearnerAcks") and self._catch_up is not None:
            held.append(self._match_index.get(self._catch_up.id, 0))
        k = self._majority()
        if len(held) < k:
            return
        held.sort(reverse=True)
        n = min(held[k - 1], last)
        if n <= self._commit_index:
            return
        # Only an entry of this term commits by counting, and only if every entry above it is of
        # this term too: the walk this replaces stopped at the first entry of another term from the top.
        if not self._bugs.get("commitOldTermEntries") and n < self._term_run_start():
            return
        self._commit_index = n
        self._apply_committed()
        if self._role == "leader" and not self._is_voter(self.id) and self._commit_index >= self._config_index:
            self._step_down()

    def _term_run_start(self) -> int:
        """The lowest index from which every entry to the end of the log is of the current term (the
        last index + 1 when the last is not). Kept between calls: a leader's log changes only by its
        own appends, of its current term, and by compaction, which leaves the indexes above it alone.
        AppendEntries and InstallSnapshot also clear it, though a leader ignores both and no node leads
        twice in one term, so that cannot matter today: a safeguard against either changing."""
        if self._term_run is None or self._term_run[0] != self._current_term:
            i = self._last_log_index()
            while i > self._snap_index and self._term_at(i) == self._current_term:
                i -= 1
            self._term_run = (self._current_term, i + 1)
        return self._term_run[1]

    def _apply_committed(self) -> None:
        while self._last_applied < self._commit_index:
            if self._config.apply_pauses and self._host.apply_pause():
                break
            self._last_applied += 1
            i = self._last_applied - self._snap_index - 1
            # src/node.ts indexes past the end as undefined, which a recording writes as null.
            self._host.apply(self._last_applied, self._log[i] if 0 <= i < len(self._log) else None)
        self._maybe_compact()
        self._serve_reads()

    def _maybe_compact(self) -> None:
        threshold = self._config.snapshot_threshold
        if threshold <= 0 or self._last_applied - self._snap_index < threshold:
            return
        self._compact()

    def take_snapshot(self) -> int:
        """Snapshot now, whatever snapshot_threshold says: the host asks, for a backup. Returns the
        index the snapshot then reaches, that of the last entry applied; with nothing applied since
        the last one, that one stays."""
        if self._last_applied > self._snap_index:
            self._compact()
        return self._snap_index

    def offer_snapshot(self, peer: NodeId) -> int:
        """Leader: send `peer` the latest snapshot though it may hold every entry that this covers, or the piece that it lacks if
        one is under way. The host asks, for a server that applies more slowly than entries come: it need not apply those that the
        snapshot covers, and can drop them. Nothing resends a piece that is lost until the host asks again. Returns the index of the snapshot sent; 0 if there is
        nothing to offer, or the server is sent a snapshot anyway, or is being caught up (DECISIONS.md, "A server that is far behind takes a snapshot")."""
        if self._role != "leader" or self._snapshot is None or peer not in self._replica_targets():
            return 0
        if (self._catch_up is not None and self._catch_up.id == peer) or self._next_index.get(peer, 1) <= self._kept_base:
            return 0
        self._send_snapshot_piece(peer, True)  # also one begun when the server lacked entries, that came to it since: nothing else would go on with it
        index: int = self._snapshot_sent[peer]["snapshot"]["lastIncludedIndex"]
        return index

    def withdraw_offer(self, peer: NodeId) -> None:
        """Leader: send `peer` no more of a snapshot that it was offered, and keep the text no longer. One that it needs goes on."""
        if peer in self._snapshot_sent and self._snapshot_sent[peer]["skip"]:
            del self._snapshot_sent[peer]

    def _compact(self) -> None:
        data = self._host.snapshot()
        if data is NO_SNAPSHOT:
            return  # before the log is cut, or searched for its configuration: the next check asks again
        index = self._last_applied
        term = self._current_term if self._bugs.get("snapshotWrongTerm") else self._term_at(index)
        config = list(self._initial_voters) if self._bugs.get("snapshotDropsConfig") else self._config_at(index)
        cut = index - self._snap_index
        keep = min(cut, self._config.trailing_entries)
        self._kept_term = self._term_at(index - keep)
        self._kept = self._log[cut - keep : cut]
        self._log = self._log[cut:]
        self._snapshot = {"lastIncludedIndex": index, "lastIncludedTerm": term, "config": config, "data": data}
        self._persist()

    # --- Helpers ---------------------------------------------------------------

    def _adopt_term(self, term: int) -> None:
        was_leader = self._role == "leader"
        self._current_term = term
        self._voted_for = None
        self._role = "follower"
        self._leader_id = None
        self._votes.clear()
        self._pre_votes = None
        self._transfer_target = None
        self._campaign_by_transfer = False
        self._drop_catch_up()
        # Transfers belong to a leader term: a later leader starts its own.
        self._snapshot_sent.clear()
        self._snapshot_text_cache = None
        self._incoming = None
        self._reads = []
        self._follower_reads = []
        self._persist()
        if was_leader:
            self._reset_election_timer()

    def _reset_election_timer(self) -> None:
        lo = self._config.election_timeout_min_ms
        hi = self._config.election_timeout_max_ms
        self._host.set_timer("election", lo + math.floor(self._config.random() * (hi - lo + 1)))

    def _persist(self) -> None:
        voted_for = None if self._bugs.get("forgetVoteOnRestart") else self._voted_for
        record: PersistRecord = {}
        if self._current_term != self._written_term or voted_for != self._written_vote:
            record["termVote"] = {"currentTerm": self._current_term, "votedFor": voted_for}
            self._written_term = self._current_term
            self._written_vote = voted_for
        if self._snapshot is not self._written_snapshot and self._snapshot is not None:
            record["snapshot"] = self._snapshot
            self._written_snapshot = self._snapshot
        if self._persist_from != INF:
            frm = int(max(self._persist_from, self._snap_index + 1))
            record["log"] = {"from": frm, "entries": self._log[frm - self._snap_index - 1 :]}
            self._persist_from = INF
        if not record:
            return
        self._host.persist(record)
        self._unsynced = True

    def _send(self, to: NodeId, msg: Message) -> None:
        if self._config.batch:
            self._outbox.append((to, msg))
            return
        self._flush()
        self._host.send(to, msg)

    def apply_pending(self) -> int:
        """How many entries known to be committed are still to be applied: the host paused (apply_pauses)."""
        return self._commit_index - self._last_applied

    def unapplied(self) -> int:
        """How many entries of the log are still to be applied, committed or not."""
        return self._last_log_index() - self._last_applied

    def apply_more(self) -> None:
        """Go on applying where the host paused."""
        self._apply_committed()

    def batch_pending(self) -> bool:
        """Batching: anything held, owed or unsynced, so the host should end the batch."""
        return len(self._outbox) > 0 or len(self._append_owed) > 0 or self._unsynced

    def end_batch(self) -> None:
        """Batching: send owed AppendEntries, sync once, then release every held message."""
        if not self._config.batch:
            return
        self._ending_batch = True
        try:
            owed = list(self._append_owed)
            self._append_owed.clear()
            if self._role == "leader":
                for p in owed:
                    self._send_append_entries(p)
            self._flush()
            self._advance_commit_index()
            self._flush()
            out = self._outbox
            self._outbox = []
            for to, msg in out:
                self._host.send(to, msg)
        finally:
            self._ending_batch = False

    def _flush(self, timer_tick: bool = False) -> None:
        if self._config.batch and not self._ending_batch:
            return
        if not self._unsynced:
            return
        if self._bugs.get("lazySync") and not timer_tick:
            return
        self._host.sync()
        self._unsynced = False
        self._unsynced_from = INF

    def _mark_dirty(self, index: int) -> None:
        if index < self._log_dirty_from:
            self._log_dirty_from = index
        if index < self._unsynced_from:
            self._unsynced_from = index
        if index < self._persist_from:
            self._persist_from = index

    def _majority(self) -> int:
        return len(self._voters) // 2 + 1

    # --- Membership (dissertation chapter 4) ---------------------------------------

    def _is_voter(self, id: NodeId) -> bool:
        return id in self._voters

    def _peers(self) -> list[NodeId]:
        return [p for p in self._voters if p != self.id]

    def _replica_targets(self) -> list[NodeId]:
        c = self._catch_up.id if self._catch_up is not None else None
        return self._peers() if c is None or self._is_voter(c) else [*self._peers(), c]

    def _count_votes(self, votes: set[NodeId]) -> int:
        if self._bugs.get("countNonVoterVotes"):
            return len(votes)
        return sum(1 for v in votes if self._is_voter(v))

    def _entry(self, index: int) -> Optional[LogEntry]:
        """log[index] for index past the snapshot, or None past the end (undefined in src/node.ts)."""
        i = index - self._snap_index - 1
        return self._log[i] if 0 <= i < len(self._log) else None

    def _config_at(self, index: int) -> list[NodeId]:
        i = index
        while i > self._snap_index:
            e = self._entry(i)
            c = e["command"] if e is not None else None
            if is_config_command(c):
                return list(c["config"])
            i -= 1
        return list(self._snapshot["config"] if self._snapshot else self._initial_voters)

    def _config_moves(self, frm: int, entries: Sequence[LogEntry]) -> bool:
        """Whether _refresh_config() can find anything new once `entries` replace the log from index
        `frm`. It searches the whole log, which for each of many messages, with a long log, held a
        follower up for longer than an election timeout. Below the snapshot the index is the snapshot's."""
        return frm <= self._config_index or self._config_index < self._snap_index or any(is_config_command(e["command"]) for e in entries)

    def _refresh_config(self) -> None:
        index = self._snap_index
        voters: Optional[list[NodeId]] = None
        i = self._last_log_index()
        while i > self._snap_index:
            e = self._entry(i)
            c = e["command"] if e is not None else None
            if is_config_command(c):
                index = i
                voters = list(c["config"])
                break
            i -= 1
        if voters is None:
            voters = list(self._snapshot["config"] if self._snapshot else self._initial_voters)
            index = self._snap_index if self._snapshot else 0
        changed = self._config_index != index or self._voters != voters
        self._voters = voters
        self._config_index = index
        if changed:
            self._lease_floor_round = self._round
        if self._role == "leader":
            self._track_peers()

    def _track_peers(self) -> None:
        for p in self._peers():
            if p in self._next_index:
                continue
            self._next_index[p] = self._last_log_index() + 1
            self._match_index[p] = 0
            self._acked_round[p] = 0

    def _step_down(self) -> None:
        self._role = "follower"
        self._transfer_target = None
        self._drop_catch_up()
        self._snapshot_sent.clear()
        self._snapshot_text_cache = None
        self._recent_active.clear()
        self._leader_id = None
        self._reads = []
        self._reset_election_timer()

    @property
    def _snap_index(self) -> int:
        return self._snapshot["lastIncludedIndex"] if self._snapshot else 0

    @property
    def _snap_term(self) -> int:
        return self._snapshot["lastIncludedTerm"] if self._snapshot else 0

    @property
    def _kept_base(self) -> int:
        """The entries above this can be sent as entries; a server that lacks this one needs the snapshot."""
        return self._snap_index - len(self._kept)

    def _term_at(self, index: int) -> int:
        base = self._snap_index
        if index == base:
            return self._snap_term
        if index < base:
            kept = self._kept_base
            if index >= kept:
                return self._kept[index - kept - 1]["term"] if index > kept else self._kept_term
            raise RuntimeError(f"node {self.id}: term of index {index} asked for, compacted into snapshot {base}")
        e = self._entry(index)
        return e["term"] if e is not None else 0

    def _last_log_index(self) -> int:
        return self._snap_index + len(self._log)

    def _last_log_term(self) -> int:
        return self._term_at(self._last_log_index())
