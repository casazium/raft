"""Snapshots of large states (DECISIONS.md, "Snapshots that do not stop writes"): the entries kept from before one, as in
test/snapshots.test.ts; the state encoded once; and a leader that hands over before one that is slow."""

import asyncio
import json
import os
import random
import shutil
import tempfile
import time
import unittest
from typing import Any, Callable, Optional
from unittest import mock

from raft_kv import RaftConfig, RaftNode
from raft_kv.server import SNAPSHOT_RATE, SNAPSHOT_SPREAD, Server
from raft_kv.storage import Storage, encode_snapshot
from raft_kv.types import NO_SNAPSHOT, Encoded, snapshot_text

from .dirs import ready
from .test_events import keep
from .test_node import Host, config
from .test_server import KV
from .test_tls import Store, WithServers
from .test_transport import until


def taken(frm: int, match: int) -> tuple[int, dict[str, Any]]:
    return frm, {"type": "AppendEntriesReply", "term": 3, "success": True, "matchIndex": match, "round": 0, "prevLogIndex": match}


def keeper(trailing: int = 0, **kw: Any) -> tuple[RaftNode, Host]:
    """Node 0 leading {0,1,2} in term 3 with entries 1 to 8 (terms 1, 1, 2, then 3) committed by server 1."""
    h = Host()
    log = [{"term": t, "command": f"e{i + 1}"} for i, t in enumerate((1, 1, 2))]
    n = RaftNode(0, [0, 1, 2], h, config(noop_on_election=False, snapshot_threshold=0, trailing_entries=trailing, **kw),
                 {"currentTerm": 2, "votedFor": None, "log": log, "snapshot": None})
    n.start()
    n.on_timer("election")
    n.on_message(1, {"type": "RequestVoteReply", "term": 3, "voteGranted": True})
    for i in range(4, 9):
        n.propose(f"e{i}")
    n.on_message(*taken(1, 8))
    assert n.view().commit_index == 8
    return n, h


def following(n: RaftNode, h: Host, at: int, prev: Optional[int] = None) -> dict[str, Any]:
    """Server 2 says that its log ends at `at`: what it is sent next."""
    h.sent.clear()
    n.on_message(2, {"type": "AppendEntriesReply", "term": 3, "success": False, "matchIndex": at, "round": 0, "prevLogIndex": at + 1 if prev is None else prev})
    (_, m), = h.sent
    return m


def names(m: dict[str, Any]) -> list[Any]:
    assert m["type"] == "AppendEntries", m
    return [m["prevLogIndex"], m["prevLogTerm"], *(e["command"] for e in m["entries"])]


class KeptTest(unittest.TestCase):
    def test_a_server_that_lacks_only_what_was_kept_is_sent_entries(self) -> None:
        def upto8(first: int) -> list[str]:
            return [f"e{i}" for i in range(first, 9)]

        for at, keep_, want in ((5, 3, [5, 3, *upto8(6)]), (6, 3, [6, 3, *upto8(7)]), (4, 3, None), (2, 6, [2, 1, *upto8(3)]),
                                (3, 6, [3, 2, *upto8(4)]), (0, 8, [0, 0, *upto8(1)]), (0, 100, [0, 0, *upto8(1)]), (0, 7, None), (7, 0, None)):
            with self.subTest(at=at, keep=keep_):
                n, h = keeper(keep_)
                self.assertEqual(n.take_snapshot(), 8)
                self.assertEqual(n.log_entries(), [])
                m = following(n, h, at)
                if want is None:
                    self.assertEqual(m["type"], "InstallSnapshot")
                else:
                    self.assertEqual(names(m), want)

    def test_a_message_goes_on_into_the_log_and_is_no_longer_than_any_other(self) -> None:
        for most, want in ((64, ["e7", "e8", "e9", "e10"]), (3, ["e7", "e8", "e9"]), (2, ["e7", "e8"]), (1, ["e7"])):
            n, h = keeper(4, max_entries_per_message=most)
            n.take_snapshot()
            n.propose("e9")
            n.propose("e10")
            self.assertEqual(names(following(n, h, 6)), [6, 3, *want])

    def test_only_what_the_last_snapshot_cut_is_kept(self) -> None:
        n, h = keeper(5)
        n.take_snapshot()
        n.propose("e9")
        n.propose("e10")
        n.on_message(*taken(1, 10))
        self.assertEqual(n.take_snapshot(), 10)
        self.assertEqual(names(following(n, h, 8)), [8, 3, "e9", "e10"])
        self.assertEqual(following(n, h, 7, 8)["type"], "InstallSnapshot")

    def test_a_snapshot_from_another_leader_leaves_nothing_kept(self) -> None:
        n, h = keeper(5)
        n.take_snapshot()
        n.on_message(1, {"type": "InstallSnapshot", "term": 4, "leaderId": 1, "lastIncludedIndex": 20, "lastIncludedTerm": 4, "config": [0, 1, 2],
                         "offset": 0, "data": "null", "done": True, "round": 0})
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 5, "voteGranted": True})
        h.sent.clear()
        n.on_message(2, {"type": "AppendEntriesReply", "term": 5, "success": False, "matchIndex": 17, "round": 0, "prevLogIndex": 20})
        self.assertEqual([m["type"] for _, m in h.sent], ["InstallSnapshot"])

    def test_a_snapshot_that_keeps_the_end_of_the_log_leaves_nothing_kept_either(self) -> None:
        n, h = keeper(5)
        n.take_snapshot()
        n.on_message(1, {"type": "AppendEntries", "term": 4, "leaderId": 1, "prevLogIndex": 8, "prevLogTerm": 3,
                         "entries": [{"term": 4, "command": f"f{i}"} for i in range(9, 13)], "leaderCommit": 8, "round": 0})
        n.on_message(1, {"type": "InstallSnapshot", "term": 4, "leaderId": 1, "lastIncludedIndex": 10, "lastIncludedTerm": 4, "config": [0, 1, 2],
                         "offset": 0, "data": "null", "done": True, "round": 0})
        self.assertEqual([e["command"] for e in n.log_entries()], ["f11", "f12"])
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 5, "voteGranted": True})
        h.sent.clear()
        n.on_message(2, {"type": "AppendEntriesReply", "term": 5, "success": False, "matchIndex": 6, "round": 0, "prevLogIndex": 12})
        self.assertEqual([m["type"] for _, m in h.sent], ["InstallSnapshot"])

    def test_an_answer_about_another_snapshot_has_nothing_sent(self) -> None:
        n, h = keeper(3)
        n.take_snapshot()
        self.assertEqual(following(n, h, 4)["type"], "InstallSnapshot")  # what it lacks begins with entry 5, the last that is not kept
        h.sent.clear()
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 3, "matchIndex": 0, "lastIncludedIndex": 7, "offset": 0, "round": 0})
        self.assertEqual(h.sent, [])

    def test_a_snapshot_sent_whole_goes_on_with_entries_cut_since(self) -> None:
        first, _ = keeper(8)
        first.take_snapshot()
        h = Host()
        n = RaftNode(0, [0, 1, 2], h, config(noop_on_election=False, snapshot_threshold=0, trailing_entries=8),
                     {"currentTerm": 2, "votedFor": None, "log": [], "snapshot": first.snapshot_info()})
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 3, "voteGranted": True})
        self.assertEqual(following(n, h, 0, 8)["type"], "InstallSnapshot")
        n.propose("e9")
        n.propose("e10")
        n.on_message(*taken(1, 10))
        self.assertEqual(n.take_snapshot(), 10)
        h.sent.clear()
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 3, "matchIndex": 8, "lastIncludedIndex": 8, "offset": 4, "round": 0})
        self.assertEqual([names(m) for _, m in h.sent], [[8, 3, "e9", "e10"]])

    def test_without_pipelining_a_repeated_answer_has_entries_that_were_cut_sent_again(self) -> None:
        n, h = keeper(4, pipeline=False)
        n.take_snapshot()
        for _ in range(2):
            h.sent.clear()
            n.on_message(2, {"type": "InstallSnapshotReply", "term": 3, "matchIndex": 6, "lastIncludedIndex": 6, "offset": 4, "round": 0})
            self.assertEqual([names(m) for _, m in h.sent], [[6, 3, "e7", "e8"]])

    def test_a_server_not_heard_from_yet_is_sent_the_first_of_what_was_kept_for_a_while(self) -> None:
        kept = [3, 2, "e4", "e5", "e6", "e7", "e8"]
        for pipeline in (True, False):
            def made() -> tuple[RaftNode, Callable[[], list[dict[str, Any]]]]:
                n, h = keeper(5, pipeline=pipeline)  # server 2 has not answered it at all
                n.take_snapshot()

                def beat() -> list[dict[str, Any]]:
                    h.sent.clear()
                    n.on_timer("heartbeat")
                    return [m for to, m in h.sent if to == 2]

                return n, beat

            silent, beat = made()
            c = config()
            beat()
            for _ in range(1, int(2 * c.election_timeout_max_ms / c.heartbeat_interval_ms)):
                self.assertEqual([names(m) for m in beat()], [kept], pipeline)
            self.assertEqual([m["type"] for m in beat()], ["InstallSnapshot"])  # it may be holding all that, and wait for what is before it

            says, beat2 = made()
            beat2()
            self.assertEqual([names(m) for m in beat2()], [kept])
            says.on_message(2, {"type": "AppendEntriesReply", "term": 3, "success": False, "matchIndex": 2, "round": 0, "prevLogIndex": 3})
            self.assertEqual([m["type"] for m in beat2()], ["InstallSnapshot"])

            known, beat3 = made()
            beat3()
            known.on_message(*taken(2, 1))
            beat3()
            self.assertEqual([m["type"] for m in beat3()], ["InstallSnapshot"])  # where it is known to be, it goes on from there

            # Elected again, it has heard from nobody again.
            silent.on_message(1, {"type": "AppendEntries", "term": 4, "leaderId": 1, "prevLogIndex": 8, "prevLogTerm": 3, "entries": [], "leaderCommit": 8, "round": 0})
            silent.on_timer("election")
            silent.on_message(1, {"type": "RequestVoteReply", "term": 5, "voteGranted": True})
            silent.propose("e9")
            beat()
            if pipeline:
                self.assertEqual([names(m) for m in beat()], [[*kept, "e9"]])


class EncodedTest(unittest.TestCase):
    STATE: dict[Any, Any] = {"s": "é😀\x7f\n\"", "f": [1.0, 1e300, 0.1, 2**60 + 1], "n": None, "t": (1, 2), 3: {"deep": [[]]}}

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def open(self, name: str) -> tuple[Storage, Any]:
        path = ready(os.path.join(self.root, name), 1) if not os.path.exists(os.path.join(self.root, name)) else os.path.join(self.root, name)
        s = Storage(path, 1, "fsync")
        self.addCleanup(s.close)
        return s, s.open()

    def files(self, s: Storage) -> dict[str, bytes]:
        out = {}
        for name in os.listdir(s.path):
            if name.startswith("checkpoint-"):
                with open(os.path.join(s.path, name), "rb") as f:
                    out[name] = f.read()
        return out

    def test_a_checkpoint_is_the_same_to_the_byte_as_of_the_data_itself(self) -> None:
        entries = [{"term": 1, "command": {"command": "é"}} for _ in range(3)]
        states: list[Any] = [self.STATE, None, {}, [], "x", {"addresses": [{"server": 4}]}, {"origin": "o"}, {"sessions": [["c", 1, None, 0, "owner"]]}]
        for data in states:
            with self.subTest(data=data):
                made = []
                for how in (lambda d: d, encode_snapshot):
                    s, _ = self.open(str(len(os.listdir(self.root))))
                    s.persist({"termVote": {"currentTerm": 7, "votedFor": 2}, "log": {"from": 1, "entries": entries}})
                    s.persist({"snapshot": {"lastIncludedIndex": 2, "lastIncludedTerm": 1, "config": [1, 2], "data": how(data)}})
                    made.append((self.files(s), s.format, s.checkpoint_bytes))
                    s.close()
                    _, state = self.open(os.path.basename(s.path))
                    self.assertEqual(state, {"currentTerm": 7, "votedFor": 2, "log": entries[2:],
                                             "snapshot": {"lastIncludedIndex": 2, "lastIncludedTerm": 1, "config": [1, 2], "data": json.loads(json.dumps(data))}})
                self.assertEqual(made[0], made[1])

    def test_the_format_is_that_of_the_whole_record(self) -> None:
        owned = {"term": 1, "command": {"register": {"owner": "a"}}}
        s, _ = self.open("s")
        plain = s.format
        s.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": encode_snapshot({})}, "log": {"from": 1, "entries": [owned]}})
        self.assertEqual(s.format, plain + 1)
        s.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": encode_snapshot({"origin": "o"})}, "log": {"from": 1, "entries": [owned]}})
        self.assertEqual(s.format, plain + 2)

    def test_the_text_that_a_leader_sends_says_the_same(self) -> None:
        e = encode_snapshot(self.STATE)
        text = snapshot_text(e)
        self.assertTrue(text.isascii() and text.isprintable())
        self.assertIn("\\u00e9\\ud83d\\ude00\\u007f", text)
        self.assertEqual(json.loads(text), json.loads(json.dumps(self.STATE)))

    def test_nothing_that_is_done_to_the_state_afterwards_is_in_it(self) -> None:
        state = {"a": [1]}
        e = encode_snapshot(state)
        state["a"].append(2)
        self.assertEqual(e.json, b'{"a":[1]}')


class DueTest(unittest.IsolatedAsyncioTestCase):
    """What one server decides, without a cluster."""

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def server(self, **kw: Any) -> Server:
        cfg = RaftConfig(random=random.random, election_timeout_min_ms=300, election_timeout_max_ms=600, heartbeat_interval_ms=60)
        s = Server(1, {i: ("127.0.0.1", i) for i in (1, 2, 3)}, ready(os.path.join(self.root, str(len(os.listdir(self.root)))), 1), KV(), cfg, **kw)
        s.storage.open()
        self.addCleanup(s.storage.close)
        return s

    def test_a_snapshot_is_slow_past_half_of_what_a_leader_has(self) -> None:
        s = self.server()
        for took, slow in ((0.0, False), (0.119, False), (0.121, True), (5.0, True)):
            s._snapshot_took = took
            self.assertEqual(s._snapshot_slow(), slow, took)
        # Until it has taken one, by the size of what it read when it started.
        s._snapshot_took = None
        for size, slow in ((0, False), (0.119 * SNAPSHOT_RATE, False), (0.121 * SNAPSHOT_RATE, True)):
            s.storage.checkpoint_bytes = int(size)
            self.assertEqual(s._snapshot_slow(), slow, size)

    def test_how_long_one_took_is_measured(self) -> None:
        s = self.server()
        with mock.patch.object(s, "_another_first", return_value=False), mock.patch.object(s.state_machine, "snapshot", side_effect=lambda: time.sleep(0.15)):
            self.assertIsInstance(s._snapshot(), Encoded)
        assert s._snapshot_took is not None
        self.assertGreaterEqual(s._snapshot_took, 0.15)
        self.assertTrue(s._snapshot_slow())
        self.assertLess(s._snapshot_share, 1.0)  # by this one, not by the one before

        def encode(data: Any) -> Encoded:
            time.sleep(0.15)
            return encode_snapshot(data)

        s._snapshot_took = None
        with mock.patch.object(s, "_another_first", return_value=False), mock.patch("raft_kv.server.encode_snapshot", side_effect=encode):
            s._snapshot()
        self.assertGreaterEqual(s._snapshot_took or 0, 0.15)

    def test_where_they_are_slow_each_is_due_at_a_moment_of_its_own(self) -> None:
        s = self.server()
        with mock.patch.object(s, "_another_first", return_value=False):
            s._snapshot()
            self.assertEqual(s._snapshot_share, 1.0)
            shares = set()
            with mock.patch.object(s, "_snapshot_slow", return_value=True):
                for _ in range(200):
                    s._snapshot()
                    shares.add(s._snapshot_share)
        self.assertGreater(len(shares), 100)
        self.assertTrue(SNAPSHOT_SPREAD <= min(shares) < SNAPSHOT_SPREAD + 0.05 and 0.95 < max(shares) <= 1.0, (min(shares), max(shares)))
        s._snapshot_share = 0.5
        s.storage.checkpoint_bytes = 1000
        s._since_snapshot = 40
        for size, due in ((1999, False), (2000, True)):  # half of 4 times the checkpoint
            s.storage._size = size
            s._set_snapshot_threshold()
            self.assertEqual(s.config.snapshot_threshold == 40, due, size)

    def test_what_is_kept_weighs_as_much_as_the_snapshot(self) -> None:
        s = self.server()
        weight = len(encode_snapshot(s.sessions.snapshot()).json)
        for since, log, want in ((1000, 4 * weight, 250), (1000, weight, 1000), (1000, weight // 2, 1000), (1000, 1000 * weight, 1),
                                 (1001, 4 * weight, 251), (3, 0, 3), (0, 0, 0)):
            s._since_snapshot, s.storage._size = since, log
            self.assertIsNot(s._snapshot(), NO_SNAPSHOT)
            self.assertEqual(s.config.trailing_entries, want, (since, log))
            self.assertEqual(s._since_snapshot, 0)


class HandOverTest(WithServers):
    """Three servers whose snapshots are all taken for slow."""

    class Watched(Store):
        """Notes what the server is as each snapshot is taken."""

        def __init__(self) -> None:
            super().__init__()
            self.server: Optional[Server] = None
            self.taken_as: list[str] = []

        def snapshot(self) -> Any:
            assert self.server is not None
            self.taken_as.append(self.server.view().role)
            return super().snapshot()

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.log = keep(self)

    def make(self, *a: Any, **kw: Any) -> Server:
        s = super().make(*a, **{"snapshot_expansion": None, **kw})  # a snapshot every 32 entries
        app = self.Watched()
        s.sessions.app = s.state_machine = app
        app.server = s
        return s

    def roles(self) -> dict[int, list[str]]:
        return {i: s.state_machine.taken_as for i, s in self.servers.items()}  # type: ignore[attr-defined]

    def slow(self) -> Any:
        return mock.patch.object(Server, "_snapshot_slow", return_value=True)

    def leads_for(self, s: Server) -> float:
        return -1 if s._leads_since is None else s.now() - s._leads_since

    async def write(self, lead: Server, n: int) -> None:
        for i in range(n):
            await lead.propose({"k": "a", "v": i})

    async def test_no_leader_takes_a_slow_one_and_every_write_is_answered(self) -> None:
        with self.slow():
            await self.cluster(3)
            c = self.client()
            i = 0
            while len(self.log.of("handing_over")) < 3 or min(map(len, self.roles().values())) < 2:
                await c.call({"k": "a", "v": i}, timeout=10)
                i += 1
                self.assertNotIn("leader", sum(self.roles().values(), []))
                self.assertLess(i, 20_000)
            self.assertEqual(await c.query("a", timeout=10), i - 1)
        self.assertNotIn("leader", sum(self.roles().values(), []))
        asked = self.log.of("handing_over")
        for r in asked:
            self.assertNotEqual(r["peer"], r["server"])
        self.assertTrue(all(s.failure is None for s in self.servers.values()))

    async def test_a_quick_one_is_taken_by_the_leader(self) -> None:
        lead = await self.cluster(3)
        await self.write(lead, 40)
        self.assertEqual(self.roles()[lead.id], ["leader"])
        self.assertEqual(self.log.of("handing_over"), [])

    async def test_if_the_other_does_not_take_over_it_is_taken_as_it_is(self) -> None:
        lead = await self.cluster(3)
        with self.slow(), mock.patch.object(RaftNode, "_handle_timeout_now"):
            await until(lambda: self.leads_for(lead) > lead.config.election_timeout_max_ms / 1000)
            await self.write(lead, 28)
            started = time.monotonic()
            while not self.roles()[lead.id]:
                try:
                    await lead.propose({"k": "a", "v": 0}, timeout=0.2)
                except Exception:  # while it hands over it places none
                    await asyncio.sleep(0.01)
                self.assertLess(time.monotonic() - started, 10)
            self.assertGreaterEqual(time.monotonic() - started, 1.5 * lead.config.election_timeout_max_ms / 1000)
            self.assertLess(time.monotonic() - started, 6 * lead.config.election_timeout_max_ms / 1000)
        self.assertEqual(self.roles()[lead.id], ["leader"])
        self.assertEqual(len(self.log.of("handing_over", server=lead.id)), 1)  # asked once
        self.assertEqual(lead.view().role, "leader")
        self.assertIsNone(lead._handing_over)

    async def test_a_server_alone_takes_it(self) -> None:
        with self.slow():
            lead = await self.cluster(1)
            await self.write(lead, 40)
        self.assertEqual(self.roles(), {1: ["leader"]})
        self.assertEqual(self.log.of("handing_over"), [])

    async def test_one_asked_for_is_taken_at_once(self) -> None:
        with self.slow():
            lead = await self.cluster(3)
            await self.write(lead, 5)
            self.assertEqual(await lead.take_snapshot(), lead.view().last_applied)
        self.assertEqual(self.roles()[lead.id], ["leader"])
        self.assertEqual(self.log.of("handing_over"), [])

    async def test_it_is_not_put_off_while_a_server_is_caught_up_or_after_one_failed(self) -> None:
        lead = await self.cluster(3)
        lead._leads_since = -1e9
        with self.slow():
            self.assertTrue(lead._another_first())
            lead._handing_over = None
            v = lead.view()
            for change in ({"catch_up": (4, 1, 9)}, {"role": "follower"}):
                with mock.patch.object(lead._node(), "view", return_value=mock.Mock(wraps=v, **{**vars(v), **change})):
                    self.assertFalse(lead._another_first())
            # One already under way, whoever asked for it, is waited for.
            with mock.patch.object(lead._node(), "view", return_value=mock.Mock(wraps=v, **{**vars(v), "transfer_target": 2, "catch_up": (4, 1, 9)})):
                self.assertTrue(lead._another_first())
            with mock.patch.object(lead, "_another_first") as put_off:
                lead.snapshot_failure = "x"
                lead._snapshot()
                put_off.assert_not_called()

    async def test_a_new_leader_leaves_the_last_one_time_for_its_own(self) -> None:
        lead = await self.cluster(3)
        now, most = lead.now(), lead.config.election_timeout_max_ms / 1000
        with self.slow(), mock.patch.object(lead, "now", return_value=now):
            for took, leads_for, asks in ((None, 0.99 * most, False), (None, 1.01 * most, True), (most, 1.99 * most, False), (most, 2.01 * most, True), (0.1 * most, 0.99 * most, False)):
                lead._snapshot_took, lead._leads_since, lead._handing_over = took, now - leads_for, None
                self.assertTrue(lead._another_first())  # put off either way
                self.assertEqual(lead._handing_over is not None, asks, (took, leads_for))
            # Due in the batch in which it was elected, before anything has noted that.
            lead._leads_since = lead._handing_over = None
            self.assertTrue(lead._another_first())
            self.assertEqual((lead._leads_since, lead._handing_over), (now, None))

    async def test_a_snapshot_put_off_is_taken_when_another_leads_though_nothing_more_is_applied(self) -> None:
        lead = await self.cluster(3)
        await self.write(lead, 5)
        other = next(i for i in self.servers if i != lead.id)
        lead._handing_over = lead.now() + 60
        self.assertTrue(await lead.transfer_leadership(other))
        await until(lambda: self.roles()[lead.id])
        self.assertEqual(self.roles(), {i: ["follower"] if i == lead.id else [] for i in self.servers})
        self.assertIsNone(lead._handing_over)
        self.assertIsNone(lead._leads_since)

    async def test_a_leader_whose_commands_are_slow_hands_over_too(self) -> None:
        lead = await self.cluster(3)
        app = lead.state_machine
        apply = app.apply

        def slow(c: Any) -> Any:
            time.sleep(3 * lead.config.heartbeat_interval_ms / 1000)  # nobody is heard in the meantime
            return apply(c)

        with self.slow(), mock.patch.object(app, "apply", side_effect=slow):
            for i in range(80):
                if self.roles()[lead.id]:
                    break
                try:
                    await lead.propose({"k": "a", "v": i})
                except Exception:  # it hands over, or no longer leads
                    await asyncio.sleep(0.02)
        self.assertEqual(self.roles()[lead.id][:1], ["follower"])
        self.assertGreaterEqual(len(self.log.of("handing_over", server=lead.id)), 1)

    async def test_another_is_asked_once_a_transfer_that_someone_else_began_has_failed(self) -> None:
        lead = await self.cluster(3)
        lead._leads_since = -1e9
        with self.slow(), mock.patch.object(lead._node(), "transfer_leadership", return_value=True) as ask:
            v = lead.view()
            with mock.patch.object(lead._node(), "view", return_value=mock.Mock(wraps=v, **{**vars(v), "transfer_target": 2})):
                self.assertTrue(lead._another_first())
                await asyncio.sleep(0.02)
                ask.assert_not_called()
            deadline = lead._handing_over
            for _ in range(3):
                self.assertTrue(lead._another_first())
                self.assertTrue(lead._another_first())
                await asyncio.sleep(0.02)
                ask.assert_called_once()
            self.assertEqual(lead._handing_over, deadline)

    async def test_one_that_was_refused_is_asked_again(self) -> None:
        lead = await self.cluster(3)
        lead._leads_since = -1e9
        with self.slow(), mock.patch.object(lead._node(), "transfer_leadership", side_effect=[False, True]) as ask:
            for n in (1, 2, 2):
                self.assertTrue(lead._another_first())
                await asyncio.sleep(0.02)
                self.assertEqual(ask.call_count, n)
        self.assertEqual(len(self.log.of("handing_over")), 1)

    async def test_a_snapshot_put_off_waits_until_another_is_known_to_lead(self) -> None:
        lead = await self.cluster(3)
        await self.write(lead, 5)
        for i, s in self.servers.items():
            if i != lead.id:
                await s.stop()
        lead._handing_over = lead.now() + 60
        await until(lambda: lead.view().role != "leader", 10)
        await asyncio.sleep(0.2)
        self.assertEqual(self.roles()[lead.id], [])
        self.assertIsNotNone(lead._handing_over)

    async def test_the_one_asked_holds_the_most_of_those_heard_just_now(self) -> None:
        lead = await self.cluster(3)
        two, three = (i for i in self.servers if i != lead.id)
        now = lead.now()
        recent = 2 * lead.config.heartbeat_interval_ms / 1000
        with mock.patch.object(lead, "now", return_value=now + 5):  # however long ago
            for heard, held, want in (({two: now, three: now}, {two: 5, three: 6}, three), ({two: now, three: now}, {two: 7, three: 6}, two),
                                      ({two: now, three: now - 1.01 * recent}, {two: 5, three: 6}, two), ({two: now, three: now - 0.99 * recent}, {two: 1, three: 9}, three), ({three: now}, {two: 9, three: 1}, three),
                                      ({two: now - 9, three: now - 9}, {two: 5, three: 6}, three), ({two: now - 9, three: now - 9 - 1.01 * recent}, {two: 5, three: 6}, two), ({}, {two: 5, three: 6}, None),
                                      ({lead.id: now, 9: now}, {9: 10}, None)):
                with mock.patch.object(lead, "heard_at", heard), mock.patch.object(lead._node(), "progress", return_value=held):
                    self.assertEqual(lead._successor(), want, (heard, held))


if __name__ == "__main__":
    unittest.main()
