"""What a server reports of itself (raft_kv.metrics), and the listener that serves it (raft_kv.status)."""

import asyncio
import contextlib
import dataclasses
import errno
import json
import logging
import socket
import random
import re
import shutil
import tempfile
import time
import types
import unittest
from pathlib import Path
from typing import Any, Optional, cast
from unittest import mock

from raft_kv import RaftConfig
from raft_kv import status as status_module
from raft_kv.client import Client
from raft_kv.clients import OPS, ClientLimits, Clients, _Request
from raft_kv.errors import RaftError
from raft_kv.metrics import SECONDS, Health, Histogram, Metric, collect, render
from raft_kv.server import LATE_EVERY, CommandFailed, Server, ServerStopped
from raft_kv.status import Status
from raft_kv.storage import Storage
from raft_kv.tls import Ending
from raft_kv.transport import encode, read_frame

from .dirs import ready
from .test_node import leader
from .test_server import KV
from .test_transport import free_ports, until

Values = dict[str, float]
_LINE = re.compile(r'([a-z_]+)(?:\{((?:[a-z_]+="(?:[^"\\\n]|\\["\\n])*",?)*)\})? (-?[0-9.e+-]+)')


def parse(text: str) -> tuple[Values, dict[str, str]]:
    """The samples of a page in Prometheus's text format, and each metric's type. It must be one: each metric said once, its samples
    together after its HELP and TYPE, none twice, and a histogram's buckets counting up to its count."""
    assert text.endswith("\n") and "\n\n" not in text
    out: Values = {}
    kinds: dict[str, str] = {}
    name = ""
    for line in text.splitlines():
        if line.startswith("# HELP "):
            name = line.split(" ")[2]
            assert name not in kinds, f"{name} twice"
        elif line.startswith("# TYPE "):
            assert line.split(" ")[2] == name
            kinds[name] = line.split(" ")[3]
        else:
            m = _LINE.fullmatch(line)
            assert m is not None, line
            assert m[1] == name or kinds[name] == "histogram" and m[1] in (f"{name}_bucket", f"{name}_sum", f"{name}_count"), line
            key = line.rsplit(" ", 1)[0]
            assert key not in out, f"{key} twice"
            out[key] = float(m[3])
    for name, kind in kinds.items():
        assert kind in ("gauge", "counter", "histogram")
        assert (kind == "counter") == name.endswith("_total"), name
        if kind == "histogram":
            of: dict[str, list[float]] = {}
            for key, v in out.items():
                if key.startswith(f"{name}_bucket{{"):
                    of.setdefault(re.sub(r',?le="[^"]*"', "", key[len(name) + 7:]).replace("{}", ""), []).append(v)
            for labels, counts in of.items():
                assert counts == sorted(counts) and counts[-1] == out[f"{name}_count{labels}"], name
    return out, kinds


class FormatTest(unittest.TestCase):
    def test_a_histogram_counts_each_time_in_the_first_bucket_that_holds_it(self) -> None:
        h = Histogram((0.1, 1.0))
        for v in (0.0, 0.1, 0.1001, 1.0, 7.0):
            h.add(v)
        self.assertEqual(h.counts, [2, 2, 1])
        self.assertAlmostEqual(h.sum, 8.2001)
        self.assertEqual(list(SECONDS), sorted(set(SECONDS)))

    def test_the_text_is_what_prometheus_reads(self) -> None:
        h = Histogram((0.5, 1.0))
        for v in (0.25, 0.5, 2.0):
            h.add(v)
        text = render([
            Metric("a", "gauge", "One\nline, a \\ in it.", [({}, 3)]),
            Metric("none", "gauge", "Has no samples.", []),
            Metric("b_total", "counter", "Two.", [({"x": 'say "hi"\\\n'}, 1), ({"x": "é", "y": ""}, 0.5)]),
            Metric("t", "histogram", "Times.", [({"op": "q"}, h)]),
        ])
        self.assertEqual(text, r"""# HELP a One\nline, a \\ in it.
# TYPE a gauge
a 3
# HELP b_total Two.
# TYPE b_total counter
b_total{x="say \"hi\"\\\n"} 1
b_total{x="é",y=""} 0.5
# HELP t Times.
# TYPE t histogram
t_bucket{op="q",le="0.5"} 2
t_bucket{op="q",le="1.0"} 2
t_bucket{op="q",le="+Inf"} 3
t_sum{op="q"} 2.75
t_count{op="q"} 3
""")
        parse(text)

    def test_a_leader_says_what_each_server_holds_and_no_other_does(self) -> None:
        n, _ = leader([0, 1, 2])
        last = n.view().last_log_index
        self.assertEqual(n.progress(), {1: 0, 2: 0})
        n.on_message(1, {"type": "AppendEntriesReply", "term": n.view().term, "success": True, "matchIndex": last, "round": 0})
        self.assertEqual(n.progress(), {1: last, 2: 0})
        self.assertFalse(leader([0, 1, 2], noop_on_election=False)[0].committed_in_term())
        n.end_batch()
        self.assertTrue(n.committed_in_term())
        n._voters = [0, 2]  # as once server 1 is removed
        self.assertEqual(n.progress(), {2: 0})
        n.on_message(2, {"type": "RequestVoteReply", "term": n.view().term + 1, "voteGranted": False})
        self.assertEqual((n.view().role, n.progress()), ("follower", {}))


class EachTest(unittest.TestCase):
    def test_each_number_is_the_one_its_name_says(self) -> None:
        """From a stand-in for a server in which no two numbers are the same."""
        N = types.SimpleNamespace
        a, b, late, one = Histogram(), Histogram(), Histogram(), Histogram()
        for h, v in ((a, 101.0), (b, 102.0), (late, 103.0), (one, 104.0)):
            h.add(v)
        view = N(role="candidate", term=1, leader_id=3, voters=[2, 3, 4, 5], pre_voting=True, last_log_index=50, commit_index=6, last_applied=7, snapshot_index=8)
        stats = N(read_indexes_given=9, lease_hits=10, timeout_nows_sent=11, catch_up_promotions=12, catch_up_aborts=13, catch_up_drops=14)
        peers = {2: N(connected=True, connects=15, queued_bytes=16, dropped=17), 3: N(connected=False, connects=18, queued_bytes=19, dropped=20)}

        class Clients_:
            LIMITS = ("x", "y")
            connections, held, buffered_bytes, paced = 21, 22, 23, 24
            refused = {"x": 25, "y": 26}
            answers = {("q", "ok"): 27}
            answer_seconds = {"q": one}
            certificates = N(seen=lambda now: [N(ending=Ending("", 0, 2056)), N(ending=Ending("", 0, 2057))] if now == 1000.0 else [])

            def __len__(self) -> int:
                return 28

        class Table:
            evicted, refused = 29, 30

            def __len__(self) -> int:
                return 31

        s = N(id=1, running=True, failure=None, addresses=[1, 2, 3], node=N(view=lambda: view, stats=stats, progress=lambda: {2: 40}), now=lambda: 1000.0,
              leaderless=lambda now: now + 1, leader_commit=lambda: 32, election_timeouts=33, leader_changes=34, elections_won=35, heard_at={2: 900.0},
              transport=N(peer=peers.__getitem__, silences=36, received=37, too_large=38, rejected=39, tls=N(endings={"cert": Ending("p", 0, 2051), "ca": Ending("q", 0, 1947)})), wall_clock=lambda: 2000.0,
              storage=N(cluster="c", log_bytes=41, checkpoint_bytes=42, checkpoints=43, checkpoint_seconds=a, sync_seconds=b, room=N(free=52, size=54, wanted=55)),
              sync_running=lambda now: now + 2, disk_silent=lambda now: now + 3, held=44, copies_withheld=45, sends_withheld=100, loop_late=late, inbox=46, unplaced=47, calls=48,
              sessions=Table(), max_sessions=49, behind_seconds=lambda: 58, clients=Clients_(), snapshot_failure="for a reason")
        got, _ = parse(render(collect(cast(Any, s))))
        self.assertEqual({k[5:]: v for k, v in got.items() if "_bucket{" not in k and not k.endswith("_count")}, {
            'info{server="1",cluster="c"}': 1, "running": 1, "failed": 0, 'role{role="follower"}': 0, 'role{role="candidate"}': 1, 'role{role="leader"}': 0,
            "term": 1, "leader_known": 1, 'leader{peer="1"}': 0, 'leader{peer="2"}': 0, 'leader{peer="3"}': 1, "leaderless_seconds": 1001, "voter": 0, "voters": 4,
            "pre_voting": 1, "last_log_index": 50, "commit_index": 6, "applied_index": 7, "snapshot_index": 8, "snapshot_failing": 1, "leader_commit_index": 32,
            "election_timeouts_total": 33, "leader_changes_total": 34, "elections_won_total": 35, "read_index_total": 9, "lease_reads_total": 10,
            "leader_transfers_sent_total": 11, 'catch_ups_total{end="promoted"}': 12, 'catch_ups_total{end="given_up"}': 13, 'catch_ups_total{end="left_office"}': 14,
            'peer_connected{peer="2"}': 1, 'peer_connected{peer="3"}': 0, 'peer_silent_seconds{peer="2"}': 100, 'peer_match_index{peer="2"}': 40,
            'peer_lag_entries{peer="2"}': 10, 'peer_connects_total{peer="2"}': 15, 'peer_connects_total{peer="3"}': 18, 'peer_queue_bytes{peer="2"}': 16,
            'peer_queue_bytes{peer="3"}': 19, 'peer_dropped_total{peer="2"}': 17, 'peer_dropped_total{peer="3"}': 20, "peer_silences_total": 36,
            "messages_received_total": 37, "messages_too_large_total": 38, "connections_rejected_total": 39,
            'certificate_left_seconds{file="cert"}': 51, "client_certificate_left_seconds": 56, 'certificate_left_seconds{file="ca"}': -53, "log_bytes": 41, "checkpoint_bytes": 42,
            "disk_free_bytes": 52, "disk_wanted_bytes": 55, "disk_size_bytes": 54, "checkpoints_total": 43, "checkpoint_seconds_sum": 101, "sync_seconds_sum": 102, "sync_running_seconds": 1002, "disk_silent_seconds": 1003, "held_effects": 44,
            "disk_hung_withheld_total": 145, "loop_late_seconds_sum": 103, "inbox": 46, "apply_behind_seconds": 58, "commands_unplaced": 47, "calls_waiting": 48, "sessions": 31,
            "sessions_max": 49, "sessions_evicted_total": 29, "sessions_refused_total": 30, "clients": 28, "clients_max": 21, "client_bytes": 22,
            "client_bytes_max": 23, 'client_limits_total{limit="x"}': 25, 'client_limits_total{limit="y"}': 26, "client_paced_total": 24,
            'client_answers_total{op="q",outcome="ok"}': 27, 'client_answer_seconds_sum{op="q"}': 104, 'client_answer_seconds_count{op="q"}': 1})


class _Kv(KV):
    def query(self, q: Any) -> Any:
        return self.d.get(q)


class _Servers(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.servers: list[Server] = []
        self.clients: list[Client] = []

    async def asyncTearDown(self) -> None:
        for c in self.clients:
            await c.close()
        for s in self.servers:
            if s._loop is not None:
                await s.stop()

    def server(self, n: int = 1, i: int = 1, **kw: Any) -> Server:
        if not hasattr(self, "addrs"):
            self.addrs = {k + 1: ("127.0.0.1", p) for k, p in enumerate(free_ports(n))}
        cfg = RaftConfig(random=random.random, batch=True, **kw.pop("config", {}))
        s = Server(i, self.addrs, ready(f"{self.root}/{i}", i), _Kv(), cfg, sync_mode="fsync", **kw)
        self.servers.append(s)
        return s

    async def alone(self, **kw: Any) -> Server:
        s = self.server(**kw)
        await s.start()
        await until(lambda: s.view().role == "leader")
        return s

    async def three(self, **kw: Any) -> tuple[Server, list[Server]]:
        ss = [self.server(3, i, **kw) for i in (1, 2, 3)]
        for s in ss:
            await s.start()
        await until(lambda: any(s.view().role == "leader" for s in ss) and all(s.view().leader_id is not None for s in ss), 20)
        lead = next(s for s in ss if s.view().role == "leader")
        return lead, [s for s in ss if s is not lead]

    def client(self) -> Client:
        c = Client(list(self.addrs.values()))
        self.clients.append(c)
        return c

    @staticmethod
    def of(s: Server) -> Values:
        return parse(s.metrics_text())[0]


class ReportsTest(_Servers):
    async def test_one_that_never_started_says_so_and_little_else(self) -> None:
        s = self.server(cluster=None)
        self.assertEqual(self.of(s), {'raft_info{server="1",cluster=""}': 1, "raft_running": 0, "raft_failed": 0})
        self.assertEqual(s.health(), Health(False, False, ("not running",)))

    async def test_a_leader_and_its_followers_say_where_each_stands(self) -> None:
        for _ in range(5):  # again if a second election came, as one does if the machine is held: the counts are those of one
            lead, others = await self.three(config={"election_timeout_min_ms": 1000, "election_timeout_max_ms": 2000})
            try:
                for i in range(20):
                    await lead.propose({"k": "a", "v": i})
                n = lead.view().last_log_index
                await until(lambda: lead.view().role != "leader" or (all(s.view().last_applied == n for s in others) and all(m == n for m in lead.node.progress().values())))  # type: ignore[union-attr]
            except RaftError:
                if lead.view().role == "leader":
                    raise
            if lead.view().role == "leader" and all(s.view().term == 1 for s in (lead, *others)):
                break
            for s in (lead, *others):
                await s.stop()
                shutil.rmtree(f"{self.root}/{s.id}")
        else:
            self.fail("a second election in 5 of 5 clusters")
        m = self.of(lead)
        self.assertEqual({r: m[f'raft_role{{role="{r}"}}'] for r in ("leader", "follower", "candidate")}, {"leader": 1, "follower": 0, "candidate": 0})
        self.assertEqual((m["raft_running"], m["raft_term"], m["raft_voters"], m["raft_voter"], m["raft_leader_known"], m["raft_leaderless_seconds"]),
                         (1, lead.view().term, 3, 1, 1, 0))
        self.assertEqual((m["raft_last_log_index"], m["raft_commit_index"], m["raft_applied_index"]), (n, n, n))
        self.assertEqual((m["raft_elections_won_total"], m["raft_leader_changes_total"]), (1, 1))
        self.assertGreaterEqual(m["raft_election_timeouts_total"], 1)
        self.assertNotIn("raft_leader_commit_index", m)
        self.assertNotIn(f'raft_peer_connected{{peer="{lead.id}"}}', m)
        for s in others:
            for k, v in {"connected": 1, "match_index": n, "lag_entries": 0, "queue_bytes": 0, "dropped_total": 0}.items():
                self.assertEqual(m[f'raft_peer_{k}{{peer="{s.id}"}}'], v, k)
            self.assertIn(m[f'raft_peer_connects_total{{peer="{s.id}"}}'], (1, 2))  # again if the first was while it held nothing
            self.assertLess(m[f'raft_peer_silent_seconds{{peer="{s.id}"}}'], 2)
            f = self.of(s)
            self.assertEqual((f['raft_role{role="follower"}'], f[f'raft_leader{{peer="{lead.id}"}}'], f[f'raft_leader{{peer="{s.id}"}}']), (1, 1, 0))
            self.assertEqual((f["raft_leader_commit_index"], f["raft_elections_won_total"], f["raft_leader_changes_total"]), (n, 0, 1))
            self.assertFalse([k for k in f if k.startswith(("raft_peer_match", "raft_peer_lag"))])
            self.assertEqual(s.health(), Health(True, True))
        self.assertEqual(lead.health(), Health(True, True))

    async def test_a_follower_that_is_gone_shows_on_the_leader(self) -> None:
        lead, (one, two) = await self.three()
        await lead.propose({"k": "a", "v": 0})
        await until(lambda: all(m == lead.view().last_log_index for m in lead.node.progress().values()))  # type: ignore[union-attr]
        held = lead.view().last_log_index
        await one.stop()
        self.assertEqual((self.of(one)["raft_running"], self.of(one)["raft_failed"], one.health().live), (0, 0, False))
        for i in range(5):
            await lead.propose({"k": "a", "v": i})
        await until(lambda: not lead.transport.peer(one.id).connected)
        m = self.of(lead)
        self.assertEqual((m[f'raft_peer_lag_entries{{peer="{one.id}"}}'], m[f'raft_peer_match_index{{peer="{one.id}"}}']), (5, held))
        a = m[f'raft_peer_silent_seconds{{peer="{one.id}"}}']
        await asyncio.sleep(0.05)
        self.assertGreaterEqual(self.of(lead)[f'raft_peer_silent_seconds{{peer="{one.id}"}}'], a + 0.05)
        self.assertTrue(lead.health().ready)

    async def test_without_a_majority_a_server_is_live_and_not_ready_and_says_for_how_long(self) -> None:
        lead, others = await self.three()
        for s in others:
            await s.stop()
        await until(lambda: lead.view().leader_id is None)
        await until(lambda: self.of(lead)["raft_election_timeouts_total"] >= 3)
        a = self.of(lead)
        self.assertEqual((a["raft_leader_known"], a['raft_role{role="leader"}']), (0, 0))
        self.assertGreater(a["raft_leaderless_seconds"], 0)
        t = lead.now()
        await until(lambda: self.of(lead)["raft_election_timeouts_total"] >= a["raft_election_timeouts_total"] + 2)
        t = lead.now() - t
        self.assertGreaterEqual(self.of(lead)["raft_leaderless_seconds"], a["raft_leaderless_seconds"] + t)
        self.assertEqual(lead.health(), Health(True, False, ("knows no leader",)))
        self.assertEqual(a["raft_leader_changes_total"], 1)

    async def test_elections_won_and_changes_of_leader_are_counted(self) -> None:
        # Room for a machine that is held or a disk that is slow: one more election would be counted, and might leave another in the lead.
        lead, (one, two) = await self.three(config={"election_timeout_min_ms": 1000, "election_timeout_max_ms": 2000})
        self.assertTrue(await lead.transfer_leadership(one.id))
        await until(lambda: one.view().role == "leader" and all(s.view().leader_id == one.id for s in (lead, two)))
        m, f = self.of(one), self.of(two)
        self.assertEqual((m["raft_elections_won_total"], m["raft_leader_changes_total"]), (1, 2))
        self.assertEqual((f["raft_elections_won_total"], f["raft_leader_changes_total"]), (0, 2))
        self.assertEqual(self.of(lead)["raft_leader_transfers_sent_total"], 1)
        s = two
        s._note_leader(None)
        s._note_leader(one.id)  # the same again is no change
        self.assertEqual((s.leader_changes, s.leaderless(s.now())), (2, 0.0))

    async def test_a_server_is_ready_when_it_has_applied_nearly_all_that_is_committed(self) -> None:
        lead, (one, _) = await self.three(ready_lag=3)
        await lead.propose({"k": "a", "v": 0})
        n = lead.view().last_log_index
        await until(lambda: one.view().last_applied == n and one.leader_commit() == n)
        t = one.view().term
        for said, why in (((t, n + 3), ()), ((t, n + 4), ("4 entries behind",)), ((t - 1, n), ("has not heard how far the leader is",)),
                          (None, ("has not heard how far the leader is",))):
            with self.subTest(said=said), mock.patch.object(one, "_leader_said", said):
                self.assertEqual(one.health(), Health(True, not why, why))
        view = lead.node.view()  # type: ignore[union-attr]
        with mock.patch.object(lead.node, "view", lambda: dataclasses.replace(view, last_applied=view.commit_index - 4)):
            self.assertEqual(lead.health(), Health(True, False, ("4 entries behind",)))
        with mock.patch.object(one, "disk_silent", lambda now: 5.1), mock.patch.object(one, "_leader_said", (t, n + 9)):
            self.assertEqual(one.health(), Health(True, False, ("9 entries behind", "its disk does not answer")))

    async def test_what_an_old_leader_says_is_not_taken_for_how_far_the_cluster_is(self) -> None:
        lead, (one, _) = await self.three()
        await until(lambda: one.leader_commit() is not None)
        t, base = one.view().term, {"type": "AppendEntries", "leaderId": lead.id, "prevLogIndex": 0, "prevLogTerm": 0, "entries": [], "round": 0}
        with mock.patch.object(one, "_enqueue"):
            for term, commit, want in ((t, 70, (t, 70)), (t - 1, 99, (t, 70)), (t, 60, (t, 60)), (t + 1, 5, (t + 1, 5))):
                one._on_message(lead.id, {**base, "term": term, "leaderCommit": commit})
                self.assertEqual(one._leader_said, want)

    async def test_a_leader_has_no_leader_s_commit_index(self) -> None:
        s = await self.alone()
        s._leader_said = (s.view().term, 7)  # as if it had been a follower in this term, which cannot be
        self.assertIsNone(s.leader_commit())
        self.assertTrue(s.health().ready)

    async def test_a_peer_heard_again_is_silent_no_longer(self) -> None:
        lead, (one, _) = await self.three()
        await until(lambda: one.id in lead.heard_at)
        first = lead.heard_at[one.id]
        await until(lambda: lead.heard_at[one.id] > first + 0.1)

    async def test_one_that_is_sent_a_snapshot_is_not_ready_until_it_is_in(self) -> None:
        lead, (one, _) = await self.three(ready_lag=10)
        await until(lambda: one.leader_commit() is not None)
        t, said = one.view().term, one.leader_commit()
        snap = {"type": "InstallSnapshot", "leaderId": lead.id, "lastIncludedTerm": t}
        with mock.patch.object(one, "_enqueue"):
            for term, index, want in ((t - 1, 900, said), (t, 0, said), (t, 500, 500), (t, 400, 500)):
                one._on_message(lead.id, {**snap, "term": term, "lastIncludedIndex": index})
                self.assertEqual(one.leader_commit(), want)
            h = one.health()
            one._on_message(lead.id, {**snap, "term": t + 1, "lastIncludedIndex": 7})
            self.assertEqual(one._leader_said, (t + 1, 7))
        self.assertEqual((h.ready, h.why), (False, (f"{500 - one.view().last_applied} entries behind",)))
        one._leader_said = None

    async def test_after_a_restart_what_the_log_holds_is_taken_for_committed_until_it_is_known(self) -> None:
        s = await self.alone(ready_lag=3)
        n, v = s.node, s.view()
        assert n is not None
        for term_done, role, applied, why in ((False, "leader", v.last_log_index, ()), (False, "leader", 0, (f"{v.last_log_index + 9} entries behind",)),
                                              (True, "leader", 0, ()), (False, "follower", 0, (f"{v.last_log_index + 9} entries behind",))):
            got = dataclasses.replace(v, role=cast(Any, role), leader_id=1, last_applied=applied, commit_index=0 if applied == 0 else applied,
                                      last_log_index=v.last_log_index + (9 if applied == 0 else 0))
            with self.subTest(term_done=term_done, role=role, applied=applied), mock.patch.object(n, "view", lambda: got), \
                    mock.patch.object(n, "committed_in_term", lambda: term_done), mock.patch.object(s, "_leader_said", (v.term, 0)):
                self.assertEqual(s.health().why, why)

    async def test_an_election_timer_that_was_set_again_is_no_timeout(self) -> None:
        s = self.server(3, 1)
        await s.start()
        await until(lambda: s.election_timeouts >= 1)
        loop = s._loop
        assert loop is not None
        n = s.election_timeouts
        for kept, want in ((False, n), (True, n + 1)):
            with mock.patch.object(loop, "call_later") as later:
                s._set_timer("election", 60000)
            fire = later.call_args.args[1]
            fire()
            if not kept:
                s._set_timer("election", 60000)
            s._pump()
            self.assertEqual(s.election_timeouts, want)
        s._timer_gen["election"] += 1

    async def test_a_server_stopped_during_its_start_leaves_nothing(self) -> None:
        for steps, served in ((k, m) for k in range(10) for m in (True, False)):
            self.addrs = {1: ("127.0.0.1", free_ports(1)[0])}
            at = ("127.0.0.1", free_ports(1)[0])
            s = Server(1, self.addrs, ready(f"{self.root}/{steps}{served}-1", 1), KV(), RaftConfig(random=random.random, batch=True),
                       metrics_address=at if served else None)
            t = asyncio.ensure_future(s.start())
            for _ in range(steps):
                await asyncio.sleep(0)
            if s._loop is None:
                await t
                await s.stop()
                continue
            done = t.done()
            await s.stop()
            if done:
                await t
            else:
                with self.assertRaises(ServerStopped):
                    await t
            self.assertFalse(s.running)
            self.assertTrue(s._late_timer is None or s._late_timer.cancelled())
            for port in (self.addrs[1], at):
                with self.subTest(steps=steps, port=port), self.assertRaises(OSError):
                    await asyncio.open_connection(*port)

    async def test_a_stop_that_is_cancelled_still_closes_both_listeners(self) -> None:
        for steps in range(1, 5):
            self.addrs = {1: ("127.0.0.1", free_ports(1)[0])}
            at = ("127.0.0.1", free_ports(1)[0])
            s = Server(1, self.addrs, ready(f"{self.root}/{steps}-1", 1), KV(), RaftConfig(random=random.random, batch=True), metrics_address=at)
            await s.start()
            _, w = await asyncio.open_connection(*at)
            await until(lambda: s._status is not None and len(s._status._tasks) == 1)
            t = asyncio.ensure_future(s.stop())
            for _ in range(steps):
                await asyncio.sleep(0)
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)
            w.close()
            for port in (self.addrs[1], at):
                with self.subTest(steps=steps, port=port), self.assertRaises(OSError):
                    await asyncio.open_connection(*port)

    async def test_a_failed_server_says_so(self) -> None:
        s = await self.alone()
        with self.assertLogs("raft_kv.server", logging.ERROR):
            s._fail(OSError("planted"))
        await until(lambda: s._stopped is not None and s._stopped.done())
        m = self.of(s)
        self.assertEqual((m["raft_running"], m["raft_failed"]), (0, 1))
        self.assertEqual(s.health(), Health(False, False, ("failed: OSError",)))

    async def test_the_disk_s_times_and_sizes(self) -> None:
        s = await self.alone(config={"snapshot_threshold": 5}, snapshot_expansion=None)
        for i in range(8):
            await s.propose({"k": "a", "v": i})
        await until(lambda: s.storage.checkpoints > 0 and sum(s.storage.checkpoint_seconds.counts) == s.storage.checkpoints)
        m = self.of(s)
        self.assertGreater(m["raft_snapshot_index"], 0)
        self.assertGreater(m["raft_checkpoint_bytes"], 0)
        self.assertEqual(m["raft_log_bytes"], s.storage.log_bytes)
        self.assertEqual(m["raft_checkpoints_total"], m["raft_checkpoint_seconds_count"])
        real, before = Storage.sync_fd, s.storage.sync_seconds.sum

        def slow(fd: int, mode: str) -> None:
            time.sleep(0.2)
            real(fd, mode)

        with mock.patch.object(Storage, "sync_fd", staticmethod(slow)):
            work = asyncio.ensure_future(s.propose({"k": "a", "v": 9}))
            await until(lambda: s._sync_running)
            await asyncio.sleep(0.05)
            m = self.of(s)
            self.assertGreaterEqual(m["raft_sync_running_seconds"], 0.05)
            self.assertGreaterEqual(m["raft_held_effects"], 1)
            self.assertEqual(m["raft_calls_waiting"], 1)
            await work
        await until(lambda: not s._sync_running)
        self.assertGreaterEqual(s.storage.sync_seconds.sum - before, 0.2)
        self.assertEqual(self.of(s)["raft_sync_running_seconds"], 0)

    async def test_what_holds_the_event_loop_shows(self) -> None:
        s = await self.alone()
        await until(lambda: sum(s.loop_late.counts) >= 2)
        assert s._late_timer is not None and s._loop is not None
        s._late_timer.cancel()
        due = s.now() + 5
        with mock.patch.object(s._loop, "call_later") as later:
            s._look_late(due)  # early, which counts as on time
        wait, look, next_due = later.call_args.args
        self.assertEqual((wait, look), (LATE_EVERY, s._look_late))
        self.assertAlmostEqual(next_due, s.now() + LATE_EVERY, delta=0.05)
        s._late_timer = s._loop.call_later(wait, look, next_due)
        n = sum(s.loop_late.counts)
        time.sleep(0.4)  # noqa: ASYNC251: it is what the test is of
        await until(lambda: sum(s.loop_late.counts) > n)
        self.assertGreaterEqual(s.loop_late.sum, 0.3)
        self.assertGreaterEqual(sum(s.loop_late.counts[SECONDS.index(0.25) + 1:]), 1)
        await s.stop()
        n = sum(s.loop_late.counts)
        await asyncio.sleep(0.25)
        self.assertEqual(sum(s.loop_late.counts), n)

    async def test_what_waits_shows(self) -> None:
        s = await self.alone()
        s._pump_scheduled = True  # held
        s._enqueue(lambda: None)
        s._late.append(lambda: None)
        m = self.of(s)
        self.assertEqual((m["raft_inbox"], m["raft_commands_unplaced"]), (1, 1))
        s._pump()
        self.assertEqual((s.inbox, s.unplaced), (0, 0))

    async def test_answers_are_counted_by_what_was_asked_and_what_came_of_it_and_no_client_chooses_a_label(self) -> None:
        s = await self.alone()
        c = self.client()
        for i in range(3):
            await c.call({"k": "a", "v": i})
        with self.assertRaises(CommandFailed):
            await c.call({"op": "fail"})
        await c.query("a")
        before = set(self.of(s))
        r, w = await asyncio.open_connection(*self.addrs[1])
        w.write(encode({"raft": 1, "client": True}))
        odd: list[Any] = [{"id": 1, "op": 'x"} 1\nraft_running 7'}, {"id": 2, "op": ["command"]}, {"id": 3}, [], {"id": 4, "op": None}, {"id": 5, "op": "command"}]
        for x in odd:
            w.write(encode(x))
            got = await read_frame(r, 1 << 20)
            assert got is not None
            self.assertEqual(got["error"], "BadRequest")
        w.close()
        m, _ = parse(s.metrics_text())
        answers = {k[25:]: v for k, v in m.items() if k.startswith("raft_client_answers_total")}
        self.assertEqual(answers, {'{op="register",outcome="ok"}': 1, '{op="command",outcome="ok"}': 3, '{op="command",outcome="CommandFailed"}': 1,
                                   '{op="query",outcome="ok"}': 1, '{op="other",outcome="BadRequest"}': 5, '{op="command",outcome="BadRequest"}': 1})
        self.assertEqual({k for k in set(m) - before}, {'raft_client_answers_total{op="other",outcome="BadRequest"}', 'raft_client_answers_total{op="command",outcome="BadRequest"}'})
        self.assertEqual({op: m[f'raft_client_answer_seconds_count{{op="{op}"}}'] for op in (*OPS, "other")}, {"register": 1, "command": 5, "query": 1, "admin": 0, "other": 5})
        self.assertEqual((m["raft_sessions"], m["raft_clients"]), (1, len(s.clients)))

    async def test_the_time_of_an_answer_is_from_when_its_request_was_read(self) -> None:
        s = await self.alone()
        c = self.client()
        await c.call({"k": "a", "v": 0})
        real = s.clients.answer

        async def slow(*a: Any) -> Any:
            await asyncio.sleep(0.15)
            return await real(*a)

        before = s.clients.answer_seconds["query"].sum
        with mock.patch.object(s.clients, "answer", slow):
            await c.query("a")
        self.assertGreaterEqual(s.clients.answer_seconds["query"].sum - before, 0.15)

    async def test_an_answer_too_large_and_a_request_over_the_rate_are_counted_as_what_was_sent(self) -> None:
        c = Clients(ClientLimits(buffered_bytes=300, frame_bytes=50), 10, mock.AsyncMock(), lambda r: json.dumps(r).encode() * (1 if "error" in r else 20), lambda k, w: None)
        r = _Request({"id": 1, "op": "command"}, 1)
        with mock.patch.object(c, "_put", return_value=0) as put:
            c._put_answer(mock.Mock(), r, {"id": 1, "ok": "x" * 90})
        self.assertIn(b"BadResult", put.call_args.args[1])
        self.assertEqual(c.answers, {("command", "BadResult"): 1})
        with mock.patch.object(c, "_put", side_effect=OSError):
            with self.assertRaises(OSError):
                c._put_answer(mock.Mock(), r, {"id": 1, "error": "NotLeader"})
        self.assertEqual(sum(c.answers.values()), 1)  # never sent
        paced = mock.Mock(spec=["name", "rate"])
        paced.name = "a"
        conn = mock.Mock(lock=contextlib.nullcontext())
        with mock.patch.object(c, "_pace", mock.AsyncMock(return_value=False)), mock.patch.object(c, "_put", return_value=0), mock.patch.object(c, "_written", mock.AsyncMock(side_effect=OSError)), \
                mock.patch.object(c, "_answered"), mock.patch.object(conn, "lock", asyncio.Lock()):
            await c._paced(conn, paced, mock.Mock(rate=1.0), _Request({"id": 1, "op": "query"}, 1))
        self.assertEqual(c.answers["query", "OverRate"], 1)

    async def test_every_limit_that_can_close_a_client_has_its_count(self) -> None:
        s = await self.alone()
        said = set(re.findall(r'_(?:refuse|drop)\([^"\n]*"([a-z_]+)"', Path(Clients.__init__.__code__.co_filename).read_text()))
        self.assertEqual(said, set(Clients.LIMITS))
        s.clients.refused["unread"] += 2
        self.assertIn("raft_client_limits_total", [m.name for m in s.metrics()])
        self.assertEqual(self.of(s)['raft_client_limits_total{limit="unread"}'], 2)

    async def test_no_metric_is_missing_from_a_server_that_runs(self) -> None:
        lead, (one, _) = await self.three()
        await until(lambda: one.leader_commit() is not None and all(i in lead.heard_at for i in lead.node.progress()))  # type: ignore[union-attr]
        empty = {m.name for m in collect(lead)} - {m.name for m in collect(lead) if m.samples}
        self.assertEqual(empty, {"raft_leader_commit_index", "raft_client_answers_total", "raft_certificate_left_seconds", "raft_client_certificate_left_seconds"})  # it has no TLS
        empty = {m.name for m in collect(one) if not m.samples}
        self.assertEqual(empty, {"raft_peer_match_index", "raft_peer_lag_entries", "raft_client_answers_total", "raft_certificate_left_seconds", "raft_client_certificate_left_seconds"})

    async def test_a_bound_that_cannot_be_is_refused(self) -> None:
        for bad in (-1, 1.5, True, None):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.server(ready_lag=bad)


class StatusTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.at = ("127.0.0.1", free_ports(1)[0])
        self.well = Health(True, True)
        self.status = Status(self.at, lambda: "a 1\n", lambda: self.well)
        await self.status.start()

    async def asyncTearDown(self) -> None:
        await self.status.stop()

    async def ask(self, request: bytes, at: Optional[tuple[str, int]] = None) -> tuple[int, dict[str, str], str]:
        r, w = await asyncio.open_connection(*(at or self.at))
        try:
            w.write(request)
            async with asyncio.timeout(5):
                got = await r.read()
        finally:
            w.close()
        head, _, body = got.partition(b"\r\n\r\n")
        lines = head.decode().split("\r\n")
        return int(lines[0].split(" ")[1]), dict(x.split(": ", 1) for x in lines[1:]), body.decode()

    async def get(self, path: str, method: str = "GET") -> tuple[int, dict[str, str], str]:
        return await self.ask(f"{method} {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())

    async def test_the_three_pages_and_no_other(self) -> None:
        code, head, body = await self.get("/metrics")
        self.assertEqual((code, body, head["Content-Type"], head["Content-Length"], head["Connection"]),
                         (200, "a 1\n", "text/plain; version=0.0.4; charset=utf-8", "4", "close"))
        self.assertEqual((await self.get("/metrics?x=1"))[0], 200)
        code, head, body = await self.get("/metrics", "HEAD")
        self.assertEqual((code, body, head["Content-Length"]), (200, "", "4"))
        for path in ("/", "/metric", "/metrics/", "/healthz/x", "//metrics", "http://x/metrics"):
            self.assertEqual((await self.get(path))[0], 404, path)
        code, head, _ = await self.get("/metrics", "POST")
        self.assertEqual((code, head["Allow"]), (405, "GET, HEAD"))

    async def test_health_and_readiness_each_have_their_own_answer(self) -> None:
        for well, codes in ((Health(True, True), (200, 200)), (Health(True, False, ("knows no leader",)), (200, 503)), (Health(False, False, ("failed: X",)), (503, 503))):
            self.well = well
            got = [await self.get(p) for p in ("/healthz", "/readyz")]
            self.assertEqual(tuple(g[0] for g in got), codes)
            for g in got:
                self.assertEqual(json.loads(g[2]), {"live": well.live, "ready": well.ready, "why": list(well.why)})

    async def test_what_is_not_http_is_told_so_and_what_is_too_long_ends(self) -> None:
        for bad in (b"\r\n\r\n", b"GET /metrics\r\n\r\n", b"GET  /metrics HTTP/1.1\r\n\r\n", b"GET /metrics SMTP/1.1\r\n\r\n", b"\xff\x00 \xfe HTTP/2\r\n\r\n"):
            self.assertEqual((await self.ask(bad))[0], 400, bad)
        with contextlib.suppress(ConnectionError):  # closed with some of it unread, it may be a reset
            self.assertEqual((await self.ask(b"GET /metrics HTTP/1.1\r\nX: " + b"a" * 3 * status_module.HEAD_MAX + b"\r\n\r\n"))[0], 400)
        self.assertEqual((await self.get("/metrics"))[0], 200)

    async def test_a_page_that_fails_is_a_500_and_logged(self) -> None:
        self.status.metrics = mock.Mock(side_effect=KeyError("planted"))
        with self.assertLogs("raft_kv.status", logging.ERROR):
            self.assertEqual((await self.get("/metrics"))[0], 500)
        self.assertEqual((await self.get("/healthz"))[0], 200)

    async def test_those_who_say_nothing_hold_few_places_and_not_for_long(self) -> None:
        with mock.patch.object(status_module, "WAIT", 60), mock.patch.object(status_module, "CONNECTIONS", 3):
            idle = [await asyncio.open_connection(*self.at) for _ in range(3)]
            idle[0][1].write(b"GET /met")
            await until(lambda: len(self.status._tasks) == 3)
            self.assertEqual((await self.get("/metrics"))[0], 200)  # in the place of the oldest, and of no other
            with contextlib.suppress(ConnectionError):
                self.assertEqual(await asyncio.wait_for(idle[0][0].read(), 10), b"")
            await until(lambda: len(self.status._tasks) == 2)
            self.assertFalse(idle[1][0].at_eof() or idle[2][0].at_eof())
            idle[1][1].write(b"GET /metrics HTTP/1.1\r\n\r\n")
            self.assertIn(b" 200 ", await asyncio.wait_for(idle[1][0].read(), 10))
            for _, w in idle:
                w.close()
            await until(lambda: not self.status._tasks)
            status_module.WAIT = 0.5
            idle = [await asyncio.open_connection(*self.at)]
            await until(lambda: len(self.status._tasks) == 1)
            await until(lambda: not self.status._tasks)
            self.assertEqual((await self.get("/metrics"))[0], 200)
            for _, w in idle:
                w.close()

    async def test_one_that_does_not_read_its_answer_is_let_go(self) -> None:
        self.status.metrics = lambda: "a" * (32 << 20)
        opened, made = asyncio.open_connection, []

        async def noted(*args: Any, **kw: Any) -> Any:
            made.append(await opened(*args, **kw))
            return made[-1]

        with mock.patch.object(status_module, "WAIT", 0.3), mock.patch.object(asyncio, "open_connection", noted):
            r, w = await opened(*self.at, limit=1000)
            w.write(b"GET /metrics HTTP/1.1\r\n\r\n")
            await until(lambda: len(self.status._tasks) == 1)
            await until(lambda: not self.status._tasks)
            self.assertTrue(made[0][1].transport.is_closing())  # not only its socket is closed
            w.close()

    async def test_so_many_are_taken_in_a_second_and_the_others_wait_and_are_answered(self) -> None:
        took: list[float] = []
        begin = self.status._begin

        def noted(s: socket.socket) -> None:
            took.append(asyncio.get_running_loop().time())
            begin(s)

        with mock.patch.object(status_module, "EACH_SECOND", 10.0), mock.patch.object(status_module, "BURST", 4), \
                mock.patch.object(self.status, "_begin", side_effect=noted):
            got = await asyncio.gather(*(self.get("/metrics") for _ in range(12)))
        self.assertEqual([g[0] for g in got], [200] * 12)
        self.assertGreater(took[-1] - took[0], 0.79)  # four at once, and 0.1 s for each of the last eight

    async def test_sixteen_are_taken_at_once_and_then_one_each_hundredth_of_a_second(self) -> None:
        """By a clock of the test's own, with the numbers as they are."""
        loop, real, took = asyncio.get_running_loop(), self.status._sockets[0], []
        start = clock = 1000.0
        full = mock.Mock()
        full.fileno.return_value = real.fileno()
        full.accept.return_value = (None, None)
        self.status._sockets = [full]
        due: list[float] = []

        def call_at(when: float, f: Any) -> mock.Mock:
            self.assertEqual(f, self.status._listen)
            due.append(when)
            return mock.Mock()

        try:
            with mock.patch.object(loop, "time", lambda: clock), mock.patch.object(loop, "call_at", call_at), \
                    mock.patch.object(self.status, "_begin", lambda s: took.append(round(clock - start, 6))):
                for start, n in ((1000.0, 40), (1010.0, 20)):  # and as many at once again after a pause
                    clock = start
                    for _ in range(n):
                        if self.status._again is not None:
                            clock = max(clock, due[-1])
                            self.status._listen()
                        self.status._take()
        finally:
            self.status._sockets, self.status._again, self.status._free = [real], None, float("-inf")
        self.assertEqual(took, [round(max(0, i - 15) / 100, 6) for n in (40, 20) for i in range(n)])

    async def test_the_seventeenth_that_is_open_ends_the_first(self) -> None:
        pairs = [socket.socketpair() for _ in range(17)]
        for a, _ in pairs:
            self.status._begin(a)
        self.assertEqual([t.cancelling() for t in self.status._tasks], [1] + [0] * 16)
        await self.status.stop()
        for _, b in pairs:
            b.close()

    async def test_a_name_with_two_addresses_is_served_at_both_and_waits_at_both(self) -> None:
        try:
            with socket.create_server(("::1", 0), family=socket.AF_INET6):
                pass
        except OSError:
            self.skipTest("no IPv6 here")
        port = free_ports(1)[0]
        both = Status(cast(Any, (["127.0.0.1", "::1"], port)), lambda: "a 1\n", lambda: self.well)
        made: list[asyncio.Server] = []
        start_server = asyncio.start_server

        async def noted(*args: Any, **kw: Any) -> asyncio.Server:
            made.append(await start_server(*args, **kw))
            return made[-1]

        with mock.patch.object(status_module, "EACH_SECOND", 2.0), mock.patch.object(status_module, "BURST", 1), \
                mock.patch.object(both, "_take", wraps=both._take) as take:
            with mock.patch.object(asyncio, "start_server", noted):
                await both.start()
            try:
                self.assertEqual((len(both._sockets), made[0].is_serving(), list(made[0].sockets)), (2, False, []))
                for host in ("::1", "127.0.0.1"):  # with nobody at the other, who would have both looked at
                    code, _, body = await self.ask(b"GET /metrics HTTP/1.1\r\n\r\n", (host, port))
                    self.assertEqual((code, body), (200, "a 1\n"))
                for _ in range(2):
                    await self.ask(b"GET /metrics HTTP/1.1\r\n\r\n", ("127.0.0.1", port))
                    self.assertIsNotNone(both._again)
                    before = take.call_count
                    waiting = [await asyncio.open_connection(h, port) for h in ("127.0.0.1", "::1")]
                    await asyncio.sleep(0.2)
                    self.assertLessEqual(take.call_count - before, 1)
                    for _, w in waiting:
                        w.close()
            finally:
                await both.stop()

    async def test_those_that_wait_cost_nothing_and_are_not_taken_before_their_turn(self) -> None:
        with mock.patch.object(status_module, "EACH_SECOND", 0.5), mock.patch.object(status_module, "BURST", 1), \
                mock.patch.object(self.status, "_take", wraps=self.status._take) as take:
            self.status._pause()
            self.status._listen()
            self.assertEqual((await self.get("/metrics"))[0], 200)
            waiting = [await asyncio.open_connection(*self.at) for _ in range(5)]
            before = take.call_count
            await asyncio.sleep(0.5)
            self.assertEqual((take.call_count, len(self.status._tasks)), (before, 0))
            await asyncio.wait_for(self.status.stop(), 2)  # which leaves no timer that would listen again
            self.assertEqual((self.status._again, self.status._sockets), (None, []))
            for r, w in waiting:
                with contextlib.suppress(ConnectionError):
                    self.assertEqual(await asyncio.wait_for(r.read(), 2), b"")
                w.close()

    async def test_an_address_that_is_asked_without_pause_does_not_shut_out_another(self) -> None:
        a, b = socket.create_server(("127.0.0.1", 0)), socket.create_server(("127.0.0.1", 0))
        for s in (a, b):
            s.setblocking(False)
            self.status._sockets.append(s)
        opened = [socket.create_connection(a.getsockname()) for _ in range(4)] + [socket.create_connection(b.getsockname())]
        took: list[int] = []

        def begin(s: socket.socket) -> None:
            took.append(s.getsockname()[1])
            s.close()

        with mock.patch.object(self.status, "_begin", side_effect=begin):
            for _ in range(3):
                self.status._again = None
                self.status._free = float("-inf")
                self.status._take()
        self.assertEqual(sorted(took[:2]), sorted(s.getsockname()[1] for s in (a, b)))
        self.assertEqual(took[2], a.getsockname()[1])
        for s in opened:
            s.close()

    async def test_a_connection_that_cannot_be_taken_counts_as_one_and_ends_nothing(self) -> None:
        real, bad = self.status._sockets[0], mock.Mock()
        bad.fileno.return_value = real.fileno()
        bad.accept.side_effect = OSError(errno.ECONNABORTED, "planted")
        self.status._sockets = [bad]
        with mock.patch.object(status_module, "BURST", 1):
            with self.assertLogs("raft_kv.status", logging.DEBUG) as logs:
                with mock.patch.object(self.status, "_pause", wraps=self.status._pause) as pause:
                    self.status._take()
                self.status._take()
            pause.assert_called_once()
        self.assertEqual((bad.accept.call_count, len(logs.output)), (1, 1))
        self.assertIsNotNone(self.status._again)
        self.status._sockets = [real]
        bad.accept.side_effect = BlockingIOError
        self.assertEqual((await self.get("/metrics"))[0], 200)
        self.status._sockets.insert(0, bad)
        await until(lambda: self.status._again is None)
        free = self.status._free
        self.status._take()
        self.assertEqual((self.status._free, self.status._tasks), (free, {}))  # none waited: it does not count
        self.status._sockets.remove(bad)

    async def test_a_process_that_has_no_more_files_says_so_once_a_minute(self) -> None:
        real, bad, loop, clock = self.status._sockets[0], mock.Mock(), asyncio.get_running_loop(), 0.0
        bad.fileno.return_value = real.fileno()
        self.status._sockets = [bad]
        with self.assertLogs("raft_kv.status", logging.DEBUG) as logs, mock.patch.object(loop, "time", lambda: clock), mock.patch.object(loop, "call_at"):
            for clock, no in ((1000.0, errno.EMFILE), (1059.0, errno.ENFILE), (1060.0, errno.ENOBUFS), (1200.0, errno.ECONNABORTED), (1201.0, errno.ENOMEM)):
                bad.accept.side_effect = OSError(no, "planted")
                self.status._again = None
                self.status._take()
        self.status._sockets, self.status._again, self.status._free = [real], None, float("-inf")
        self.assertEqual([r.levelname for r in logs.records], ["WARNING", "DEBUG", "WARNING", "DEBUG", "WARNING"])

    async def test_one_that_ends_before_it_began_is_closed(self) -> None:
        a, b = socket.socketpair()
        with a, b:
            b.settimeout(2)
            self.status._begin(a)
            await self.status.stop()
            self.assertEqual((a.fileno(), b.recv(1), self.status._tasks), (-1, b"", {}))

    async def test_when_every_place_is_about_to_end_a_new_one_is_taken_all_the_same(self) -> None:
        pairs = [socket.socketpair() for _ in range(3)]
        with mock.patch.object(status_module, "CONNECTIONS", 1):
            for a, _ in pairs:
                self.status._begin(a)
            self.assertEqual([t.cancelling() for t in self.status._tasks], [1, 1, 0])
            pairs[2][1].setblocking(False)
            loop = asyncio.get_running_loop()
            await loop.sock_sendall(pairs[2][1], b"GET /metrics HTTP/1.1\r\n\r\n")
            self.assertIn(b" 200 ", await asyncio.wait_for(loop.sock_recv(pairs[2][1], 1000), 5))
        for _, b in pairs:
            b.close()

    async def test_a_start_that_fails_half_way_leaves_no_listener(self) -> None:
        other = Status(("127.0.0.1", free_ports(1)[0]), str, lambda: self.well)
        with mock.patch.object(status_module, "BACKLOG", "x"), self.assertRaises(TypeError):
            await other.start()
        self.assertEqual(other._sockets, [])
        await other.start()  # the port is free again
        await other.stop()

    async def test_stop_ends_those_that_are_open_and_may_come_first_or_twice(self) -> None:
        r, w = await asyncio.open_connection(*self.at)
        await until(lambda: len(self.status._tasks) == 1)
        listeners = list(self.status._sockets)
        await asyncio.wait_for(self.status.stop(), 2)
        self.assertEqual([s.fileno() for s in listeners], [-1])
        with contextlib.suppress(ConnectionError):
            self.assertEqual(await asyncio.wait_for(r.read(), 2), b"")
        w.close()
        with self.assertRaises(OSError):
            await asyncio.open_connection(*self.at)
        await self.status.stop()
        await Status(self.at, str, lambda: self.well).stop()


class ServedTest(_Servers):
    """With metrics_address."""

    async def test_a_server_serves_its_own_until_it_stops(self) -> None:
        self.addrs = {1: ("127.0.0.1", free_ports(1)[0])}
        at = ("127.0.0.1", free_ports(1)[0])
        s = await self.alone(metrics_address=at)
        web = StatusTest()
        await s.propose({"k": "a", "v": 1})
        m = parse((await web.ask(b"GET /metrics HTTP/1.1\r\n\r\n", at))[2])[0]
        self.assertEqual((m["raft_running"], m['raft_role{role="leader"}']), (1, 1))
        self.assertEqual((await web.ask(b"GET /readyz HTTP/1.1\r\n\r\n", at))[0], 200)
        await s.stop()
        with self.assertRaises(OSError):
            await asyncio.open_connection(*at)

    async def test_a_port_that_is_taken_fails_the_start_and_leaves_nothing_behind(self) -> None:
        self.addrs = {1: ("127.0.0.1", free_ports(1)[0])}
        at = ("127.0.0.1", free_ports(1)[0])
        other = await asyncio.start_server(lambda r, w: None, *at)
        s = self.server(metrics_address=at)
        with self.assertRaises(OSError):
            await s.start()
        self.servers.remove(s)
        with self.assertRaises(OSError):
            await asyncio.open_connection(*self.addrs[1])
        other.close()
        await other.wait_closed()
        s = await self.alone(metrics_address=at)  # on the same directory
        self.assertTrue(s.health().live)

    async def test_an_address_that_is_another_s_or_none_is_refused(self) -> None:
        self.addrs = {1: ("127.0.0.1", 7001), 2: ("127.0.0.1", 7002)}
        clients = {1: ("127.0.0.1", 7003), 2: ("127.0.0.1", 7004)}
        for bad in (("127.0.0.1", 7001), ("127.0.0.1", 7002), ("127.0.0.1", 7004), ("127.0.0.1", 0), ("127.0.0.1", 65536), ("127.0.0.1", "7009")):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "metrics_address"):
                self.server(metrics_address=bad, client_addresses=clients)
        self.server(metrics_address=("127.0.0.1", 7009), client_addresses=clients)
