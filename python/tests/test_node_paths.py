"""Paths through the node that the recorded fixtures do not reach, driven through the Python API.

Each test checks what the node does on the path, not only that it gets there: what it sends,
what it refuses, and what it leaves unchanged.
"""

import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import RaftNode, node
from raft_kv.types import NO_SNAPSHOT
from tests.test_node import Host, config, leader


def follower(ids: list[int], me: int = 1, leader_id: int = 0, term: int = 2, **kw: Any) -> tuple[RaftNode, Host]:
    """A follower that has heard from leader_id in `term`, with an empty log."""
    h = Host()
    n = RaftNode(me, ids, h, config(**kw), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": None})
    n.start()
    n.on_message(leader_id, append(term, leader_id))
    n.end_batch()
    assert n.view().role == "follower" and n.view().term == term
    h.calls.clear()
    h.sent.clear()
    return n, h


def append(term: int, frm: int, prev: int = 0, prev_term: int = 0, entries: list[Any] = [], commit: int = 0) -> dict[str, Any]:
    return {"type": "AppendEntries", "term": term, "leaderId": frm, "prevLogIndex": prev, "prevLogTerm": prev_term,
            "entries": list(entries), "leaderCommit": commit, "round": 0}


def ack(term: int, match: int, round: int = 0, prev: int = 0, **kw: Any) -> dict[str, Any]:
    return {**kw, "type": "AppendEntriesReply", "term": term, "success": True, "matchIndex": match, "round": round, "prevLogIndex": prev}


def committed_leader(ids: list[int], **kw: Any) -> tuple[RaftNode, Host]:
    """A leader whose election no-op (index 1, term 2) is committed by peer 1."""
    n, h = leader(ids, **kw)
    if len(ids) > 1:
        n.on_message(1, ack(2, 1))
        n.end_batch()
    assert n.view().commit_index == 1
    h.calls.clear()
    h.sent.clear()
    return n, h


def sent(h: Host, kind: str) -> list[tuple[int, dict[str, Any]]]:
    return [(to, m) for to, m in h.sent if m["type"] == kind]


class AccessorTest(unittest.TestCase):
    def test_base36_at_zero_and_across_a_digit(self) -> None:
        self.assertEqual([node._base36(x) for x in (0, 1, 35, 36, 1295, 1296)], ["0", "1", "z", "10", "zz", "100"])

    def test_log_entries_and_no_snapshot(self) -> None:
        n, _ = leader([0])
        n.propose("x")
        self.assertEqual([e["command"] for e in n.log_entries()], [None, "x"])
        self.assertEqual([e["term"] for e in n.log_entries()], [2, 2])
        self.assertIsNone(n.snapshot_info())

    def test_drain_log_changes_reports_the_lowest_index_once(self) -> None:
        n, _ = leader([0])
        self.assertEqual(n.drain_log_changes(), 1)  # the election no-op
        self.assertIsNone(n.drain_log_changes())  # nothing since
        n.propose("x")
        n.propose("y")  # a later index leaves the lowest where it was
        self.assertEqual(n.drain_log_changes(), 2)
        self.assertIsNone(n.drain_log_changes())

    def test_a_term_asked_for_inside_the_snapshot_is_an_error(self) -> None:
        snap = {"lastIncludedIndex": 5, "lastIncludedTerm": 3, "config": [0, 1, 2], "data": None}
        n = RaftNode(0, [0, 1, 2], Host(), config(), {"currentTerm": 3, "votedFor": None, "log": [], "snapshot": snap})
        self.assertEqual(n._term_at(5), 3)  # the snapshot's own last index is known
        with self.assertRaisesRegex(RuntimeError, "term of index 4 asked for, compacted into snapshot 5"):
            n._term_at(4)


class MisdirectedMessageTest(unittest.TestCase):
    def test_a_leader_ignores_append_entries_and_snapshots_from_its_own_term(self) -> None:
        n, h = leader([0, 1, 2])
        n.on_message(1, append(2, 1))
        snap = {"type": "InstallSnapshot", "term": 2, "leaderId": 1, "lastIncludedIndex": 9, "lastIncludedTerm": 2,
                "config": [0, 1, 2], "offset": 0, "data": "", "done": True, "round": 0}
        n.on_message(1, snap)
        n.end_batch()
        self.assertEqual((n.view().role, n.view().term), ("leader", 2))
        self.assertEqual(h.sent, [])
        self.assertIsNone(n.snapshot_info())

    def test_an_unknown_message_type_changes_nothing(self) -> None:
        n, h = leader([0, 1, 2])
        before = n.view()
        n.on_message(1, {"type": "NoSuchMessage", "term": 2})
        n.end_batch()
        self.assertEqual(n.view(), before)
        self.assertEqual(h.sent, [])

    def test_timeout_now_from_an_old_term_or_to_a_leader_is_ignored(self) -> None:
        n, h = follower([0, 1, 2])
        n.on_message(0, {"type": "TimeoutNow", "term": 1, "leaderId": 0})
        self.assertEqual((n.view().role, n.view().term), ("follower", 2))
        self.assertEqual(sent(h, "RequestVote"), [])
        ldr, lh = leader([0, 1, 2])
        ldr.on_message(1, {"type": "TimeoutNow", "term": 2, "leaderId": 1})
        self.assertEqual((ldr.view().role, ldr.view().term), ("leader", 2))
        self.assertEqual(lh.sent, [])
        # In its own term, a follower that is a voter campaigns at once: the positive case.
        n.on_message(0, {"type": "TimeoutNow", "term": 2, "leaderId": 0})
        n.end_batch()
        self.assertEqual((n.view().role, n.view().term), ("candidate", 3))
        self.assertEqual(sorted(to for to, _ in sent(h, "RequestVote")), [0, 2])

    def test_timeout_now_to_a_server_that_is_not_a_voter_is_ignored(self) -> None:
        n, h = follower([0, 1, 2], initial_voters=[0, 2])
        n.on_message(0, {"type": "TimeoutNow", "term": 2, "leaderId": 0})
        n.end_batch()
        self.assertEqual((n.view().role, n.view().term), ("follower", 2))
        self.assertEqual(sent(h, "RequestVote"), [])


class ReadIndexTest(unittest.TestCase):
    def test_a_read_index_from_an_old_term_or_to_a_follower_is_refused(self) -> None:
        n, h = leader([0, 1, 2])
        n.on_message(1, {"type": "ReadIndex", "term": 1, "id": "a.1"})
        self.assertEqual(sent(h, "ReadIndexReply"), [(1, {"type": "ReadIndexReply", "term": 2, "id": "a.1", "index": None})])
        f, fh = follower([0, 1, 2])
        f.on_message(2, {"type": "ReadIndex", "term": 2, "id": "b.7"})
        self.assertEqual(sent(fh, "ReadIndexReply"), [(2, {"type": "ReadIndexReply", "term": 2, "id": "b.7", "index": None})])

    def test_a_refused_follower_read_is_dropped_and_others_wait(self) -> None:
        n, h = follower([0, 1, 2], follower_reads=True)
        self.assertTrue(n.read(5))
        self.assertTrue(n.read(6))
        self.assertTrue(n.read(7))
        ids = [m["id"] for _, m in sent(h, "ReadIndex")]
        self.assertEqual(len(ids), 3)
        # A reply from an older term, or for an id it never asked, is ignored.
        n.on_message(0, {"type": "ReadIndexReply", "term": 1, "id": ids[0], "index": None})
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": "nobody.1", "index": 0})
        self.assertEqual(len(n._follower_reads), 3)
        # Refused: that read is gone, never served; the others still wait.
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[0], "index": None})
        self.assertEqual([r.token for r in n._follower_reads], [6, 7])
        self.assertEqual(h.ready, [])
        # A second answer for the refused id finds nothing to change.
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[0], "index": 0})
        self.assertEqual([r.token for r in n._follower_reads], [6, 7])
        # Granted at index 4 for the third request, which this follower has not reached: reads 6 and
        # 7, both asked for by then, wait there. Later answers naming a lower index are not taken.
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[2], "index": 4})
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[2], "index": 0})
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[1], "index": 0})
        self.assertEqual(h.ready, [])
        self.assertEqual([(r.token, r.index) for r in n._follower_reads], [(6, 4), (7, 4)])

    def test_a_newer_term_in_a_reply_drops_the_waiting_reads(self) -> None:
        n, h = follower([0, 1, 2], follower_reads=True)
        n.read(5)
        rid = sent(h, "ReadIndex")[0][1]["id"]
        n.on_message(0, {"type": "ReadIndexReply", "term": 3, "id": rid, "index": 0})
        self.assertEqual(n.view().term, 3)
        self.assertEqual(n._follower_reads, [])
        self.assertEqual(h.ready, [])

    def test_the_planted_follower_own_commit_bug_serves_without_asking(self) -> None:
        n, h = follower([0, 1, 2], follower_reads=True, planted_bugs={"followerOwnCommit": True})
        self.assertTrue(n.read(9))
        self.assertEqual(sent(h, "ReadIndex"), [])
        self.assertEqual(h.ready, [9])


class AskAgainTest(unittest.TestCase):
    """A read index not given within election_timeout_min_ms is asked for again (DECISIONS.md,
    "Follower reads asked again"); the TypeScript tests in test/follower-reads.test.ts, ported."""

    def setUp(self) -> None:
        self.n, self.h = follower([0, 1, 2], follower_reads=True)
        self.t = 1000.0
        self.readings = 0

        def now() -> float:
            self.readings += 1
            return self.t

        self.h.now = now  # type: ignore[method-assign]
        self.min = self.n._config.election_timeout_min_ms

    def beat(self) -> None:
        self.n.on_message(0, append(2, 0))

    def asks(self) -> list[dict[str, Any]]:
        return [m for _, m in sent(self.h, "ReadIndex")]

    def reply(self, rid: str, index: Optional[int]) -> None:
        self.n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": rid, "index": index})

    def test_it_asks_again_from_the_threshold_on_under_a_new_id(self) -> None:
        n, h = self.n, self.h
        n.read(1)
        first = self.asks()[0]["id"]
        self.t = 1000 + self.min - 1
        self.beat()
        self.assertEqual(len(self.asks()), 1, "not yet")
        self.t = 1000 + self.min
        self.beat()
        self.assertEqual(len(self.asks()), 2)
        second = self.asks()[1]["id"]
        self.assertNotEqual(second, first)
        self.assertEqual(self.asks()[1], {"type": "ReadIndex", "term": 2, "id": second})
        self.assertEqual(sent(h, "ReadIndex")[1][0], 0, "to the leader")
        self.t = 1000 + 2 * self.min - 1
        self.beat()
        self.assertEqual(len(self.asks()), 2, "counted again from the second request")
        self.t = 1000 + 2 * self.min
        self.beat()
        self.assertEqual(len(self.asks()), 3)
        # The first request was only slow: its answer still serves the read.
        self.reply(first, 0)
        self.assertEqual(h.ready, [1])
        self.reply(second, 0)
        self.reply(self.asks()[2]["id"], 0)
        self.assertEqual(h.ready, [1])
        self.t = 5000
        self.beat()
        self.assertEqual(len(self.asks()), 3, "a served read is not asked for again")

    def test_one_request_asks_again_for_all_reads_overdue_and_its_answer_serves_every_read_waiting(self) -> None:
        n = self.n
        n.read(1)  # answered with an index not yet applied: it waits to apply, not to ask
        n.read(2)
        n.read(3)
        self.t = 1000 + self.min / 2
        n.read(4)
        self.reply(self.asks()[0]["id"], 9)
        self.t = 1000 + self.min
        self.readings = 0
        self.beat()
        self.assertEqual(self.readings, 1, "one clock reading for the check")
        self.assertEqual(len(self.asks()), 5, "reads 2 and 3 in one request")
        both = self.asks()[4]["id"]
        self.t = 1000 + self.min * 1.6
        self.beat()
        self.assertEqual(len(self.asks()), 5, "read 4 is due, but the follower asked again too recently")
        self.t = 1000 + self.min * 2
        self.beat()
        self.assertEqual(len(self.asks()), 6)
        self.reply(both, 0)
        self.assertEqual(self.h.ready, [2, 3, 4], "the first request asked again serves all three")

    def test_a_lost_read_is_served_by_an_answer_that_comes_after_the_next_request_asked_again(self) -> None:
        self.n.read(1)
        self.t = 1000 + self.min
        self.beat()
        middle = self.asks()[1]["id"]
        self.t = 1000 + 2 * self.min
        self.beat()
        self.assertEqual(len(self.asks()), 3)
        self.reply(middle, 0)
        self.assertEqual(self.h.ready, [1])
        self.reply(self.asks()[2]["id"], 0)
        self.assertEqual(self.h.ready, [1])

    def test_an_answer_serves_no_read_asked_for_after_its_request_nor_one_from_another_incarnation(self) -> None:
        self.n.read(1)
        self.n.read(2)
        one, two = self.asks()[0]["id"], self.asks()[1]["id"]
        self.reply(one, 0)
        self.assertEqual(self.h.ready, [1])
        self.reply("x" + two, 0)
        self.reply("nodot", 0)
        self.reply(two.rpartition(".")[0] + ".x", 0)
        self.assertEqual(self.h.ready, [1])
        self.reply(two, 0)
        self.assertEqual(self.h.ready, [1, 2])

    def test_a_read_with_its_index_is_not_asked_for_again_though_another_read_waits(self) -> None:
        self.n.read(1)
        self.reply(self.asks()[0]["id"], 9)  # not yet applied
        self.t = 1000 + self.min / 2
        self.n.read(2)
        self.t = 1000 + self.min
        self.beat()
        self.assertEqual(len(self.asks()), 2)

    def test_a_refusal_drops_every_read_asked_for_up_to_its_request_and_none_after(self) -> None:
        n = self.n
        n.read(1)
        n.read(2)
        self.t = 1000 + self.min
        self.beat()
        again = self.asks()[-1]["id"]
        n.read(3)
        self.reply(again, None)
        for a in self.asks()[:2]:  # answers to their own first requests: reads 1 and 2 are gone
            self.reply(a["id"], 0)
        self.assertEqual(self.h.ready, [])
        self.reply(self.asks()[3]["id"], 0)
        self.assertEqual(self.h.ready, [3])

    def test_a_snapshot_from_the_leader_is_a_time_to_ask_again_too(self) -> None:
        self.n.read(1)
        self.t = 1000 + self.min
        self.n.on_message(0, {"type": "InstallSnapshot", "term": 2, "leaderId": 0, "lastIncludedIndex": 0, "lastIncludedTerm": 0,
                              "config": [0, 1, 2], "offset": 0, "data": "", "done": True, "round": 1})
        self.assertEqual(len(self.asks()), 2)

    def test_a_read_cancelled_is_not_asked_for_again_nor_served(self) -> None:
        n = self.n
        n.read(1)
        n.read(2)
        n.cancel_read(1)
        self.t = 1000 + self.min
        self.beat()
        self.reply(self.asks()[0]["id"], 0)
        self.reply(self.asks()[2]["id"], 0)
        self.assertEqual(self.h.ready, [2])

    def test_a_leader_forgets_its_own_cancelled_read_and_keeps_its_followers(self) -> None:
        n, h = committed_leader([0, 1, 2], follower_reads=True)
        n.read(7)
        n.on_message(2, {"type": "ReadIndex", "term": 2, "id": "f.1"})
        n.cancel_read(7)
        n.cancel_read(0)
        for _ in range(2):  # the follower's request joined the round after its own read's
            rnd = max(m.get("round", 0) for _, m in h.sent)
            n.on_message(1, ack(2, 1, round=rnd))
        self.assertEqual(h.ready, [])
        self.assertEqual([(m["id"], m["index"]) for _, m in sent(h, "ReadIndexReply")], [("f.1", 1)])

    def test_with_no_read_waiting_it_does_not_read_its_clock_for_one(self) -> None:
        # A replay answers each clock reading from the recording.
        for _ in range(5):
            self.beat()
        self.assertEqual(self.readings, 0)
        self.n.read(1)
        self.n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": self.asks()[0]["id"], "index": 0})
        self.readings = 0
        self.beat()
        self.assertEqual(self.readings, 0, "after the read is served")
        self.assertEqual(self.h.ready, [1])
        self.n.read(2)
        self.reply(self.asks()[1]["id"], 9)
        self.readings = 0
        self.beat()
        self.assertEqual(self.readings, 0, "with a read that has its index and waits only to apply")

    def test_asking_again_comes_after_the_contact_timer_is_set(self) -> None:
        self.n.read(1)
        self.t = 1000 + self.min
        self.h.calls.clear()
        self.h.set_timer = lambda kind, ms: self.h.calls.append(f"timer {kind}")  # type: ignore[method-assign]
        self.beat()
        calls = [c for c in self.h.calls if c.startswith("timer") or c.startswith("send")]
        self.assertEqual(calls[:3], ["timer election", "timer contact", "send 0 ReadIndex"])


class RefusedReadTest(unittest.TestCase):
    """A refused follower read is told to the host (DECISIONS.md, "Refused reads told")."""

    def test_a_leader_refuses_a_read_from_a_server_it_does_not_replicate_to_and_answers_one_it_is_catching_up(self) -> None:
        n, h = committed_leader([0, 1, 2, 3], follower_reads=True, initial_voters=[0, 1, 2])
        n.on_message(3, {"type": "ReadIndex", "term": 2, "id": "x.1"})
        n.on_message(9, {"type": "ReadIndex", "term": 2, "id": "y.1"})

        def answers() -> list[tuple[str, Optional[int]]]:
            return [(m["id"], m["index"]) for _, m in sent(h, "ReadIndexReply")]

        self.assertEqual(answers(), [("x.1", None), ("y.1", None)], "refused at once")
        self.assertTrue(n.add_server(3))
        n.on_message(3, {"type": "ReadIndex", "term": 2, "id": "x.2"})
        n.on_message(1, {"type": "ReadIndex", "term": 2, "id": "z.1"})
        for _ in range(2):
            rnd = max(m.get("round", 0) for _, m in h.sent)
            n.on_message(1, ack(2, 1, round=rnd))
        self.assertEqual(answers(), [("x.1", None), ("y.1", None), ("x.2", 1), ("z.1", 1)])

    def test_a_follower_tells_its_host_of_each_read_the_leader_refused_once_and_of_no_other(self) -> None:
        n, h = follower([0, 1, 2], follower_reads=True)
        inside: list[int] = []

        def refused(token: int) -> None:
            h.refused.append(token)
            inside[:] = [f.token for f in n._follower_reads]

        h.read_refused = refused  # type: ignore[method-assign]
        n.read(1)
        n.read(2)
        n.read(3)
        n.cancel_read(1)
        one, two, three = (m["id"] for _, m in sent(h, "ReadIndex"))

        def reply(term: int, rid: str, index: Optional[int]) -> None:
            n.on_message(0, {"type": "ReadIndexReply", "term": term, "id": rid, "index": index})

        reply(1, two, None)
        self.assertEqual(h.refused, [], "a refusal from an older term")
        reply(2, two, None)
        self.assertEqual(h.refused, [2], "read 1 was cancelled; read 3 was asked for after request 2")
        self.assertEqual(inside, [3], "dropped before the host hears of it")
        reply(2, two, None)
        reply(2, one, None)
        self.assertEqual(h.refused, [2], "told once")
        reply(2, three, 0)
        self.assertEqual((h.ready, h.refused), ([3], [2]), "a read granted is served, not refused")

    def test_one_refusal_covering_several_reads_tells_the_host_of_each(self) -> None:
        n, h = follower([0, 1, 2], follower_reads=True)
        n.read(1)
        n.read(2)
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": sent(h, "ReadIndex")[1][1]["id"], "index": None})
        self.assertEqual(h.refused, [1, 2])

    def test_a_follower_that_hears_nothing_from_its_leader_for_an_election_timeout_gives_up_its_reads(self) -> None:
        idle, ih = follower([0, 1, 2], follower_reads=True)
        idle.on_timer("election")
        self.assertEqual(ih.refused, [], "no read waiting: nothing to tell")
        n, h = follower([0, 1, 2], follower_reads=True)
        n.read(1)
        n.read(2)
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": sent(h, "ReadIndex")[0][1]["id"], "index": 9})
        n.on_timer("election")
        self.assertEqual(h.refused, [1, 2], "one granted an index not reached, one not yet answered")
        self.assertIsNone(n.view().leader_id)
        self.assertEqual(h.ready, [])
        self.assertFalse(n.read(3), "and takes no new read without a leader")

    def test_a_server_outside_its_own_configuration_forgets_its_leader_too_though_it_starts_no_election(self) -> None:
        n, h = follower([0, 1, 2, 3], follower_reads=True, initial_voters=[0, 2, 3])
        n.read(1)
        h.sent.clear()
        n.on_timer("election")
        self.assertEqual((h.refused, n.view().leader_id, n.view().role), ([1], None, "follower"))
        self.assertEqual(n._follower_reads, [], "given up, not only told")
        self.assertEqual(h.sent, [], "no pre-vote, no vote request")
        idle, _ = follower([0, 1, 2, 3], follower_reads=True, initial_voters=[0, 2, 3])
        idle.on_timer("election")
        self.assertEqual((idle.view().leader_id, idle.read(2)), (None, False), "with no read waiting too")

    def test_with_pre_vote_on_the_host_hears_of_reads_given_up_before_the_pre_vote_goes_out(self) -> None:
        h = Host()
        n = RaftNode(1, [0, 1, 2], h, node.RaftConfig(random=lambda: 0.5, follower_reads=True),
                     {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": None})
        n.start()
        n.on_message(0, append(2, 0))
        order: list[str] = []
        send = h.send

        def sends(to: int, msg: dict[str, Any]) -> None:
            order.append(msg["type"])
            send(to, msg)

        def refused(token: int) -> None:
            order.append(f"refused {token}")

        h.send = sends  # type: ignore[method-assign]
        h.read_refused = refused  # type: ignore[method-assign]
        n.read(1)
        order.clear()
        n.on_timer("election")
        self.assertEqual(order, ["refused 1", "RequestVote", "RequestVote"])
        self.assertEqual(n.view().role, "follower", "a pre-vote, not an election")


class RefusalTest(unittest.TestCase):
    def test_change_config_refusals(self) -> None:
        # Each refusal below is one only that check makes: each asks for a single change.
        one, _ = leader([0])
        self.assertIsNone(one.change_config([]))  # no voters at all: one server removed
        n, _ = committed_leader([0, 1, 2])
        self.assertIsNone(n.change_config([0, 1, 2, 9]))  # one added, but 9 is not in the cluster
        self.assertIsNone(n.change_config([0, 1, 2]))  # no change
        self.assertIsNone(n.change_config([0]))  # two at once
        self.assertTrue(n.transfer_leadership(1))
        self.assertIsNone(n.change_config([0, 1]))  # during a transfer
        m, _ = committed_leader([0, 1, 2])
        self.assertEqual(m.change_config([1, 0, 0]), {"index": 2, "term": 2})  # order and repeats ignored
        self.assertIsNone(m.change_config([0]))  # the first is not committed yet
        self.assertEqual(m.view().voters, (0, 1))

    def test_servers_it_is_told_of_later(self) -> None:
        ids = [0, 1, 2, 9]
        n, _ = committed_leader([0, 1, 2])
        n.set_cluster(ids)
        ids.append(8)
        self.assertEqual(n.view().voters, (0, 1, 2))
        self.assertFalse(n.add_server(8))  # the list was copied
        self.assertTrue(n.add_server(9))
        m, _ = committed_leader([0, 1, 2])
        m.set_cluster([0, 1, 2, 9])
        self.assertIsNotNone(m.change_config([0, 1, 2, 9]))

    def test_a_state_that_cannot_be_captured_cuts_nothing(self) -> None:
        n, h = committed_leader([0, 1, 2], snapshot_threshold=2)
        given: list[Any] = [NO_SNAPSHOT]
        h.snapshot = lambda: given[-1]  # type: ignore[method-assign]
        for i in (2, 3):
            n.propose(f"c{i}")
            n.end_batch()
            n.on_message(1, ack(2, i))
            n.end_batch()
        self.assertEqual((n.view().last_applied, n.view().snapshot_index, n.snapshot_info()), (3, 0, None))
        self.assertEqual([e["command"] for e in n.log_entries()], [None, "c2", "c3"])
        self.assertEqual(n.take_snapshot(), 0)
        self.assertFalse([c for c in h.calls if c[0] == "persist" and "snapshot" in c[1]])
        given.append(None)  # a state that is null is a state
        self.assertEqual(n.take_snapshot(), 3)
        self.assertEqual(n.log_entries(), [])

    def test_a_snapshot_when_asked(self) -> None:
        n, h = committed_leader([0, 1, 2], snapshot_threshold=0)  # none by itself
        self.assertEqual((n.view().last_applied, n.view().snapshot_index), (1, 0))
        n.propose("not committed")
        self.assertEqual(n.take_snapshot(), 1)
        self.assertEqual(n.snapshot_info(), {"lastIncludedIndex": 1, "lastIncludedTerm": 2, "config": [0, 1, 2], "data": None})
        self.assertEqual([e["command"] for e in n.log_entries()], ["not committed"])
        first = n.snapshot_info()
        self.assertEqual(n.take_snapshot(), 1)  # nothing applied since
        self.assertIs(n.snapshot_info(), first)
        f, _ = follower([0, 1, 2])
        self.assertEqual(f.take_snapshot(), 0)  # nothing applied at all
        self.assertIsNone(f.snapshot_info())

    def test_add_server_refusals(self) -> None:
        f, _ = follower([0, 1, 2, 3], initial_voters=[0, 1, 2])
        self.assertFalse(f.add_server(3))  # not the leader
        n, _ = leader([0, 1, 2, 3], initial_voters=[0, 1, 2])
        self.assertFalse(n.add_server(3))  # its term's first entry is not committed
        n.on_message(1, ack(2, 1))
        self.assertFalse(n.add_server(2))  # already a voter
        self.assertFalse(n.add_server(9))  # not in the cluster
        self.assertTrue(n.transfer_leadership(1))
        self.assertFalse(n.add_server(3))  # during a transfer
        m, _ = committed_leader([0, 1, 2, 3], initial_voters=[0, 1, 2])
        self.assertTrue(m.add_server(3))
        self.assertFalse(m.add_server(3))  # one catch-up at a time
        k, _ = committed_leader([0, 1, 2, 3], initial_voters=[0, 1, 2])
        self.assertIsNotNone(k.change_config([0, 1]))
        self.assertFalse(k.add_server(3))  # the removal of server 2 is not committed
        k.on_message(1, ack(2, 2))
        self.assertTrue(k.add_server(3))

    def test_transfer_leadership_refusals(self) -> None:
        f, _ = follower([0, 1, 2])
        self.assertFalse(f.transfer_leadership(2))  # not the leader
        n, _ = leader([0, 1, 2, 3], initial_voters=[0, 1, 2])
        self.assertFalse(n.transfer_leadership(0))  # itself
        self.assertFalse(n.transfer_leadership(3))  # not a voter
        self.assertFalse(n.transfer_leadership(9))  # not in the cluster
        self.assertTrue(n.transfer_leadership(1))
        self.assertFalse(n.transfer_leadership(2))  # one at a time



class ReadOnRefusalTest(unittest.TestCase):
    """A refusal in the leader's term still says the follower accepts it as leader, so it can be the
    answer that completes a read's quorum. Each path a refusal takes must then serve the read."""

    def reading(self, **kw: Any) -> tuple[RaftNode, Host, int]:
        n, h = committed_leader([0, 1, 2], **kw)
        self.assertTrue(n.read(7))
        return n, h, [m for to, m in sent(h, "AppendEntries") if to == 1][-1]["round"]

    @staticmethod
    def refusal(prev: int, match: int, round: int) -> dict[str, Any]:
        return {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": match, "round": round, "prevLogIndex": prev}

    def test_a_stale_refusal_serves_the_read(self) -> None:
        # Pipelined, a refusal of the send at 1, which server 1 has matched (it acked the no-op).
        # Reachable only out of order: server 1 began with a different entry at 1, the read's round
        # reached it before the earlier send that repaired its log, and the two answers crossed back.
        n, h, round = self.reading()
        n.on_message(1, self.refusal(1, 1, round))
        self.assertEqual(h.ready, [7])

    def test_a_refusal_past_the_last_resend_serves_the_read(self) -> None:
        # Server 2 has an empty log. It refuses the send at 1, which brings a resend from 0, and then
        # the read's round at 2, which adds nothing.
        n, h = committed_leader([0, 1, 2])
        n.propose("x")
        self.assertTrue(n.read(7))
        round = [m for to, m in sent(h, "AppendEntries") if to == 2][-1]["round"]
        n.on_message(2, self.refusal(1, 0, 0))
        self.assertEqual(h.ready, [])
        h.sent.clear()
        n.on_message(2, self.refusal(2, 0, round))
        self.assertEqual((h.ready, h.sent), ([7], []))

    def test_a_refusal_that_moves_nothing_serves_the_read_with_real_followers(self) -> None:
        # Every refusal here comes from a follower's own code. Server 1 conflicts with the leader
        # from index 4; at most two entries go per message. The read's round send is on its way when
        # two heartbeats without progress rewind next_index to the start, below that send. So when
        # the send is refused, backing off would not move next_index and nothing is resent. The
        # refusal must still serve the read.
        queue: list[tuple[int, int, dict[str, Any]]] = []

        class Routed(Host):
            def __init__(self, me: int) -> None:
                super().__init__()
                self.me = me

            def send(self, to: int, msg: dict[str, Any]) -> None:
                queue.append((self.me, to, msg))

        def log(n: int, term: int) -> list[dict[str, Any]]:
            return [{"term": 1, "command": None}] * 3 + [{"term": term, "command": None}] * n

        def ps(entries: list[dict[str, Any]]) -> dict[str, Any]:
            return {"currentTerm": 3, "votedFor": None, "log": list(entries), "snapshot": None}

        hosts = [Routed(i) for i in range(3)]
        ns = [RaftNode(i, [0, 1, 2], hosts[i], config(max_entries_per_message=2), ps(log(9, 2) if i == 1 else log(7, 3)))
              for i in range(3)]
        for x in ns:
            x.start()

        def take(pred: Any) -> tuple[int, int, dict[str, Any]]:
            i = next(i for i, q in enumerate(queue) if pred(q))
            return queue.pop(i)

        def deliver(q: tuple[int, int, dict[str, Any]]) -> None:
            ns[q[1]].on_message(q[0], q[2])
            for x in ns:
                x.end_batch()

        n = ns[0]
        n.on_timer("election")
        n.end_batch()
        deliver(take(lambda q: q[1] == 1 and q[2]["type"] == "RequestVote"))
        deliver(take(lambda q: q[0] == 1))
        self.assertEqual(n.view().role, "leader")
        queue[:] = [q for q in queue if q[2]["type"] != "RequestVote"]
        while any(2 in q[:2] for q in queue):
            deliver(take(lambda q: 2 in q[:2]))
        self.assertEqual(n.view().commit_index, 11)  # server 2 has committed the new term's no-op
        deliver(take(lambda q: q[1] == 1))  # the send at 10: refused
        deliver(take(lambda q: q[0] == 1))  # backed off to 10, and A (prevLogIndex 9) sent
        self.assertTrue(n.read(7))  # the read's round: B, prevLogIndex 11
        n.end_batch()
        rnd = [q for q in queue if q[1] == 1][-1][2]["round"]
        queue[:] = [q for q in queue if q[1] != 2]  # server 2 stays silent for it
        self.assertEqual([q[2]["prevLogIndex"] for q in queue if q[1] == 1], [9, 11])
        deliver(take(lambda q: q[1] == 1))  # A
        deliver(take(lambda q: q[0] == 1))  # A refused: back to 9, a batch at 8 resent, next 11
        n.on_timer("heartbeat")
        n.on_timer("heartbeat")  # no progress since the last: next_index 1, and two entries sent from 0
        n.end_batch()
        self.assertEqual([q for q in queue if q[1] == 1][-1][2]["prevLogIndex"], 0)
        self.assertEqual(hosts[0].ready, [])
        deliver(take(lambda q: q[1] == 1 and q[2]["round"] == rnd))  # B
        r = next(q[2] for q in queue if q[0] == 1)
        self.assertEqual((r["success"], r["prevLogIndex"], r["matchIndex"], r["round"]), (False, 11, 12, rnd))
        sends = sum(1 for q in queue if q[0] == 0)
        deliver(take(lambda q: q[0] == 1))  # B refused: backed = max(1, min(11, 13)) = 11, next 3
        self.assertEqual(sum(1 for q in queue if q[0] == 0), sends)  # nothing resent
        self.assertEqual(hosts[0].ready, [7])

    def test_an_unpipelined_refusal_serves_the_read(self) -> None:
        # Server 2 has an empty log and has never answered, so it does refuse the round's send at
        # 1, naming its last index, 0.
        n, h, round = self.reading(pipeline=False)
        n.on_message(2, self.refusal(1, 0, round))
        self.assertEqual(h.ready, [7])


class ClockHost(Host):
    def __init__(self) -> None:
        super().__init__()
        self.t = 0.0

    def now(self) -> float:
        return self.t


def entries(term: int, *commands: Any) -> list[dict[str, Any]]:
    return [{"term": term, "command": c} for c in commands]


class PipelineOffTest(unittest.TestCase):
    """pipeline=False: one AppendEntries in flight per peer, and a refusal backs off one step."""

    def test_a_leader_waits_for_each_answer_and_backs_off_one_step(self) -> None:
        n, h = committed_leader([0, 1, 2], pipeline=False)
        for c in "abc":
            n.propose(c)
        n.end_batch()
        # next_index for 1 did not move past what was sent: each send starts from the same place.
        to1 = [m for to, m in sent(h, "AppendEntries") if to == 1]
        self.assertEqual({m["prevLogIndex"] for m in to1}, {1})
        self.assertEqual(n._next_index[1], 2)
        h.sent.clear()
        # Refused at prevLogIndex 1 by a follower that says its log ends at 4: back off to
        # min(next - 1, its last + 1) = 1, never below match + 1.
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 4, "round": 0, "prevLogIndex": 1})
        self.assertEqual(n._next_index[1], 2)  # match is 1, so match + 1 = 2 is the floor
        self.assertEqual([m["prevLogIndex"] for to, m in sent(h, "AppendEntries") if to == 1], [1])
        # A heartbeat rewinds a stalled peer without the pipeline too, and sends from there.
        n._next_index[2] = 4
        n._match_at_heartbeat[2] = 0
        h.sent.clear()
        n.on_timer("heartbeat")
        self.assertEqual(n._next_index[2], 1)
        self.assertEqual([m["prevLogIndex"] for to, m in sent(h, "AppendEntries") if to == 2], [0])

    def test_a_refusal_backs_off_to_the_followers_last_index(self) -> None:
        n, h = leader([0, 1, 2], pipeline=False)
        for c in "abcd":
            n.propose(c)
        n._next_index[1] = 6  # as though entries up to 5 had been sent and were in doubt
        h.sent.clear()
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 2, "round": 0, "prevLogIndex": 5})
        self.assertEqual(n._next_index[1], 3)  # its log ends at 2, so 3 is next
        self.assertEqual([m["prevLogIndex"] for to, m in sent(h, "AppendEntries") if to == 1], [2])
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 9, "round": 0, "prevLogIndex": 2})
        self.assertEqual(n._next_index[1], 2)  # one step back from 3, as it claims more than it has

    def test_a_follower_refuses_a_gap_instead_of_holding_it(self) -> None:
        n, h = follower([0, 1, 2], pipeline=False)
        n.on_message(0, append(2, 0, prev=3, prev_term=2, entries=entries(2, "d")))
        self.assertEqual(n._early, {})
        [(to, r)] = sent(h, "AppendEntriesReply")
        self.assertEqual((to, r["success"], r["matchIndex"]), (0, False, 0))
        # Filled in order, it does not drain anything afterwards; there is nothing held.
        n.on_message(0, append(2, 0, prev=0, entries=entries(2, "a")))
        self.assertEqual(n.view().last_log_index, 1)


class EarlyMessageTest(unittest.TestCase):
    def test_at_most_max_entries_per_message_are_held(self) -> None:
        n, h = follower([0, 1, 2], max_entries_per_message=2)
        for prev in (3, 5, 7):
            n.on_message(0, append(2, 0, prev=prev, prev_term=2, entries=entries(2, f"x{prev}")))
        self.assertEqual(sorted(n._early), [3, 5])  # the third found the buffer full
        self.assertEqual(sent(h, "AppendEntriesReply"), [])  # held, not refused

    def test_a_held_message_drains_once_the_gap_fills(self) -> None:
        n, h = follower([0, 1, 2])
        n.on_message(0, append(2, 0, prev=2, prev_term=2, entries=entries(2, "c")))
        n.end_batch()
        h.records.clear()
        n.on_message(0, append(2, 0, prev=0, entries=entries(2, "a", "b")))
        n.end_batch()
        self.assertEqual([e["command"] for e in n.log_entries()], ["a", "b", "c"])
        logs = [r["log"] for r in h.records if "log" in r]
        # One record per message handled: the gap's, then the held one's.
        self.assertEqual(logs, [{"from": 1, "entries": entries(2, "a", "b")}, {"from": 3, "entries": entries(2, "c")}])


class CatchUpTest(unittest.TestCase):
    def new(self) -> tuple[RaftNode, ClockHost]:
        h = ClockHost()
        n = RaftNode(0, [0, 1, 2, 3], h, config(initial_voters=[0, 1, 2]), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": None})
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 2, "voteGranted": True})
        n.on_message(1, ack(2, 1))
        assert n.view().role == "leader" and n.view().commit_index == 1
        return n, h

    def test_a_server_caught_up_while_a_transfer_runs_is_not_promoted(self) -> None:
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        self.assertTrue(n.transfer_leadership(1))
        n.on_message(3, ack(2, 1))  # caught up within one round, but the change is refused
        self.assertIsNone(n.view().catch_up)
        self.assertEqual(n.view().voters, (0, 1, 2))
        self.assertEqual((n.stats.catch_up_aborts, n.stats.catch_up_promotions), (1, 0))

    def test_a_fast_round_promotes(self) -> None:
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        h.t = 149  # under election_timeout_min_ms
        n.on_message(3, ack(2, 1))
        self.assertEqual(n.view().voters, (0, 1, 2, 3))
        self.assertEqual((n.stats.catch_up_aborts, n.stats.catch_up_promotions), (0, 1))

    def test_ten_slow_rounds_give_up(self) -> None:
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        for r in range(1, 11):
            n.propose(f"w{r}")  # every round has a new end to reach
            h.t += 150  # each round as long as the election timeout: too slow to promote
            n.on_message(3, ack(2, n.view().last_log_index))
            self.assertEqual(n.view().catch_up, (3, r + 1) if r < 10 else None, r)
            if r < 10:  # each new round is to reach the log's end as it is now
                assert n._catch_up is not None
                self.assertEqual(n._catch_up.end, n.view().last_log_index, r)
        self.assertEqual(n.view().voters, (0, 1, 2))
        self.assertEqual((n.stats.catch_up_aborts, n.stats.catch_up_promotions), (1, 0))

    def checks(self, n: RaftNode, k: int) -> bool:
        """k checks; whether it is caught up still."""
        for _ in range(k):
            n.on_timer("catchUp")
        return n.view().catch_up is not None

    def test_more_of_the_message_it_needs_next_is_progress(self) -> None:
        n, h = self.new()
        for x in "abc":
            n.propose(x)
        asked: list[Any] = []
        come = 0

        def arrived(*what: Any) -> int:
            asked.append(what)
            return come

        h.arrived = arrived  # type: ignore[attr-defined]
        self.assertTrue(n.add_server(3))
        for come in range(1, 40):  # a little with each check: far longer than it would have without
            self.assertTrue(self.checks(n, 1), come)
        self.assertEqual(set(asked), {(3, 0, None)})
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        come = 40
        self.assertTrue(self.checks(n, 1))  # and the count begins anew
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        come = 39  # sent again, and not as much came as before
        self.assertFalse(self.checks(n, 1))
        self.assertEqual(n.stats.catch_up_aborts, 1)

    def test_one_that_says_that_it_is_at_work_is_waited_for(self) -> None:
        n, h = self.new()
        for x in "abc":
            n.propose(x)
        asked: list[Any] = []
        works = True

        def working(to: Any) -> bool:
            asked.append(to)
            return works

        h.working = working  # type: ignore[attr-defined]
        self.assertTrue(n.add_server(3))
        self.assertTrue(self.checks(n, 5 * node.CATCH_UP_PATIENCE))
        self.assertEqual(asked, [3] * 5 * node.CATCH_UP_PATIENCE)
        works = False
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        n.on_message(3, ack(2, 2))
        asked.clear()
        self.assertTrue(self.checks(n, 1))
        self.assertEqual(asked, [3])  # though it moved: what it said before then is over
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        works = True
        self.assertTrue(self.checks(n, 1))  # and the count begins anew
        self.assertTrue(self.checks(n, node.CATCH_UP_WORK - 1))
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))  # not for good
        n.on_message(3, ack(2, 3))
        self.assertTrue(self.checks(n, node.CATCH_UP_WORK + node.CATCH_UP_PATIENCE))  # it made progress
        self.assertFalse(self.checks(n, 1))
        self.assertEqual(n.stats.catch_up_aborts, 1)

    def test_pieces_taken_again_and_again_do_not_renew_how_long_it_may_be_at_work(self) -> None:
        # One that is started again and again, each time before the snapshot is on its disk.
        snapshot = {"lastIncludedIndex": 5, "lastIncludedTerm": 1, "config": [0, 1, 2], "data": "abcdefgh"}
        h = ClockHost()
        n = RaftNode(0, [0, 1, 2, 3], h, config(snapshot_chunk_size=4), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snapshot})
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 2, "voteGranted": True})
        n.on_message(1, ack(2, 6))
        h.working = lambda to: True  # type: ignore[attr-defined]
        self.assertTrue(n.add_server(3))
        n.on_message(3, {**ack(2, 0), "success": False, "prevLogIndex": 6})
        self.assertTrue(self.checks(n, 1))
        for k in range(node.CATCH_UP_WORK // 4):
            for offset in (4, 0):
                n.on_message(3, {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 0, "lastIncludedIndex": 5, "offset": offset, "round": 0})
            assert n._catch_up is not None
            self.assertTrue(n._catch_up.pieces)
            self.assertTrue(self.checks(n, 5), k)
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        self.assertFalse(self.checks(n, 1))
        self.assertEqual(n.stats.catch_up_aborts, 1)

    def test_what_came_before_is_no_progress_again_though_it_was_at_work_meanwhile(self) -> None:
        n, h = self.new()
        n.propose("a")
        come, works = 50, False
        h.arrived = lambda *what: come  # type: ignore[attr-defined]
        h.working = lambda to: works  # type: ignore[attr-defined]
        self.assertTrue(n.add_server(3))
        self.assertTrue(self.checks(n, 1))
        come, works = 5, True
        self.assertTrue(self.checks(n, 1))
        come, works = 50, False
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        self.assertFalse(self.checks(n, 1))
        self.assertEqual(n.stats.catch_up_aborts, 1)

    def test_what_came_again_is_no_progress_until_it_answers(self) -> None:
        n, h = self.new()
        for x in "abc":
            n.propose(x)
        come = 0
        asked: list[Any] = []

        def arrived(*what: Any) -> int:
            asked.append(what)
            return come

        h.arrived = arrived  # type: ignore[attr-defined]
        self.assertTrue(n.add_server(3))
        self.assertTrue(self.checks(n, 1))
        come = 100
        self.assertTrue(self.checks(n, 1))
        for come in [0, 50, 100] * 3:  # the same message on new connections
            self.assertTrue(self.checks(n, 1))
        n.on_message(3, ack(2, 2))
        come = 5
        self.assertTrue(self.checks(n, 1))
        self.assertEqual(asked[-1], (3, 2, None))
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        come = 6  # of the next message, though less than came of the first
        self.assertTrue(self.checks(n, 1))
        for k in range(node.CATCH_UP_PATIENCE):  # and again and again, on new connections
            come = 6 * (k % 2)
            self.assertEqual(self.checks(n, 1), k < node.CATCH_UP_PATIENCE - 1, k)

    def test_a_piece_of_a_snapshot_that_comes_is_progress(self) -> None:
        h = ClockHost()
        snap = {"lastIncludedIndex": 5, "lastIncludedTerm": 1, "config": [0, 1, 2], "data": "abcdefgh"}
        n = RaftNode(0, [0, 1, 2, 3], h, config(initial_voters=[0, 1, 2], snapshot_chunk_size=4), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snap})
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 2, "voteGranted": True})
        n.on_message(1, ack(2, 6))
        come = 0
        asked: list[Any] = []

        def arrived(*what: Any) -> int:
            asked.append(what)
            return come

        h.arrived = arrived  # type: ignore[attr-defined]
        self.assertTrue(n.add_server(3))
        n.on_message(3, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 0, "round": 0, "prevLogIndex": 6})
        self.assertEqual(h.sent[-1][1]["type"], "InstallSnapshot")
        for come in range(1, 30):
            self.assertTrue(self.checks(n, 1), come)
        self.assertEqual(set(asked), {(3, 0, (5, 0))})
        n.on_message(3, {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 0, "lastIncludedIndex": 5, "offset": 4, "round": 0})
        come = 3
        self.assertTrue(self.checks(n, 1))
        self.assertEqual(asked[-1], (3, 0, (5, 4)))
        self.assertTrue(self.checks(n, node.CATCH_UP_PATIENCE - 1))
        self.assertFalse(self.checks(n, 1))

    def test_a_catch_up_ended_by_the_leader_leaving_office_is_counted_as_dropped_and_only_then(self) -> None:
        def counts(n: RaftNode) -> tuple[int, int, int]:
            return (n.stats.catch_up_drops, n.stats.catch_up_promotions, n.stats.catch_up_aborts)

        # A newer term: the leader adopts it and its catch-up goes with its office.
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        n.on_message(1, {"type": "RequestVoteReply", "term": 3, "voteGranted": False})
        self.assertEqual((n.view().role, n.view().catch_up, counts(n)), ("follower", None, (1, 0, 0)))
        # Check-quorum: a leader that has heard from no majority steps down, its catch-up with it.
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        n.on_timer("quorum")  # heard from 1 since the start
        self.assertIsNotNone(n.view().catch_up)
        n.on_timer("quorum")  # heard from nobody since
        self.assertEqual((n.view().role, counts(n)), ("follower", (1, 0, 0)))
        # Leaving office with no catch-up running drops nothing, nor does a promotion or an abort.
        n, h = self.new()
        n.on_message(1, {"type": "RequestVoteReply", "term": 3, "voteGranted": False})
        self.assertEqual((n.view().role, counts(n)), ("follower", (0, 0, 0)))
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        n.on_message(3, ack(2, 1))  # caught up within the first round: promoted
        n.on_timer("quorum")
        n.on_timer("quorum")
        self.assertEqual((n.view().role, counts(n)), ("follower", (0, 1, 0)))
        n, h = self.new()
        self.assertTrue(n.add_server(3))
        for _ in range(node.CATCH_UP_PATIENCE + 1):
            n.on_timer("catchUp")
        self.assertIsNone(n.view().catch_up)
        n.on_message(1, {"type": "RequestVoteReply", "term": 3, "voteGranted": False})
        self.assertEqual((n.view().role, counts(n)), ("follower", (0, 0, 1)))


class FirstRequestsTest(unittest.TestCase):
    """A gap from a leader this server has not matched is refused; from one it has, held."""

    def start(self, last: int, term: int = 1) -> None:
        self.h = Host()
        log = [{"term": 1, "command": None}] * last
        self.f = RaftNode(1, [0, 1, 2], self.h, config(), {"currentTerm": term, "votedFor": None, "log": log, "snapshot": None})
        self.f.start()

    def append(self, term: int, prev: int, prev_term: int, *terms: int) -> Any:
        """Send an AppendEntries; what came back: (success, matchIndex, prevLogIndex, round), or "held"."""
        self.h.sent.clear()
        m = append(term, 0, prev=prev, prev_term=prev_term, entries=[{"term": t, "command": None} for t in terms])
        self.f.on_message(0, {**m, "round": 9})
        self.f.end_batch()
        replies = sent(self.h, "AppendEntriesReply")
        held = self.f._early.get(prev)
        if not replies:
            assert held is not None and held["term"] == term, "no reply, so it is held"
            return "held"
        assert held is None or held["term"] != term, "answered, so it is not held too"
        [(_, r)] = replies
        return r["success"], r["matchIndex"], r["prevLogIndex"], r["round"]

    def piece(self, term: int, offset: int, data: str, done: bool) -> int:
        self.h.sent.clear()
        self.f.on_message(0, {"type": "InstallSnapshot", "term": term, "leaderId": 0, "lastIncludedIndex": 5, "lastIncludedTerm": 1,
                              "config": [0, 1, 2], "offset": offset, "data": data, "done": done, "round": 0})
        self.f.end_batch()
        [(_, r)] = sent(self.h, "InstallSnapshotReply")
        match: int = r["matchIndex"]
        return match

    def test_a_gap_is_refused_until_the_leader_has_matched(self) -> None:
        self.start(2)
        self.assertEqual(self.append(2, 5, 1, 2), (False, 2, 5, 9))  # a new leader: our last index
        self.assertEqual(self.append(2, 3, 1), (False, 2, 3, 9))  # a refusal is not a match
        self.assertEqual(self.append(2, 2, 2), (False, 2, 2, 9))  # a conflict at the end of the log
        self.assertEqual(self.append(2, 4, 2), (False, 2, 4, 9))  # is not a match either
        self.assertEqual(self.append(2, 2, 1, 2), (True, 3, 2, 9))  # a match
        self.assertEqual(self.append(2, 4, 2, 2), "held")
        # A leader of an older term is refused, and changes nothing: the next gap is still held.
        self.assertEqual(self.append(1, 9, 1), (False, 3, 9, 0))
        self.assertEqual(self.append(2, 5, 2, 2), "held")
        # The next leader starts over.
        self.assertEqual(self.append(3, 6, 2), (False, 3, 6, 9))
        self.assertEqual(self.append(3, 3, 2), (True, 3, 3, 9))
        self.assertEqual(self.append(3, 6, 3), "held")
        # One entry past the log is a gap; the end of the log is not.
        self.assertEqual(self.append(3, 4, 3), "held")
        # A restart forgets: what was held is gone, so the gap may be all of it.
        self.start(3, term=3)
        self.assertEqual(self.append(3, 6, 3), (False, 3, 6, 9))

    def test_a_snapshot_counts_once_installed_or_already_held(self) -> None:
        self.start(0)
        self.assertEqual(self.piece(2, 0, '{"k"', False), 0)
        self.assertEqual(self.append(2, 7, 2), (False, 0, 7, 9))  # part of a snapshot: refused
        self.assertEqual(self.piece(2, 4, ':"v"}', True), 5)
        self.assertEqual(self.append(2, 7, 2), "held")
        # The next leader offers the snapshot this server has: matched, with nothing installed.
        self.assertEqual(self.append(3, 7, 2), (False, 5, 7, 9))
        self.assertEqual(self.piece(3, 0, '{"k"', False), 5)
        self.assertEqual(self.append(3, 7, 2), "held")
        # And the one after sends entries the snapshot covers.
        self.assertEqual(self.append(4, 7, 2), (False, 5, 7, 9))
        self.assertEqual(self.append(4, 2, 1, 1, 1), (True, 4, 2, 9))
        self.assertEqual(self.append(4, 7, 2), "held")

    def test_a_new_leader_whose_followers_all_lag_repairs_them_with_no_timer(self) -> None:
        # Three real servers. The leader's log ends at 5; server 1's at 1, server 2's is empty. Its
        # first sends start from 5. Held in silence, they left it hearing from no one until its
        # second heartbeat, and where CheckQuorum came first it stepped down, and so did every
        # leader after it (DECISIONS.md, "A new leader's first requests").
        queue: list[tuple[int, int, dict[str, Any]]] = []

        class Routed(Host):
            def __init__(self, me: int) -> None:
                super().__init__()
                self.me = me

            def send(self, to: int, msg: dict[str, Any]) -> None:
                queue.append((self.me, to, msg))

        ns = [RaftNode(i, [0, 1, 2], Routed(i), config(),
                       {"currentTerm": 1, "votedFor": None, "log": [{"term": 1, "command": None}] * last, "snapshot": None})
              for i, last in enumerate((5, 1, 0))]
        for x in ns:
            x.start()
        sends: dict[int, list[tuple[int, int]]] = {1: [], 2: []}
        ns[0].on_timer("election")
        ns[0].end_batch()
        while queue:
            frm, to, m = queue.pop(0)
            if m["type"] == "AppendEntries":
                sends[to].append((m["prevLogIndex"], len(m["entries"])))
            ns[to].on_message(frm, m)
            ns[to].end_batch()
        self.assertEqual(sends, {1: [(5, 1), (1, 5)], 2: [(5, 1), (0, 6)]})  # refused once, then what is missing
        self.assertEqual([x.view().last_log_index for x in ns], [6, 6, 6])
        self.assertEqual(ns[0].view().commit_index, 6)
        ns[0].on_timer("quorum")
        self.assertEqual(ns[0].view().role, "leader")


class PipelineRefusalTest(unittest.TestCase):
    def test_a_refusal_that_would_not_move_next_index_back_sends_nothing(self) -> None:
        n, h = committed_leader([0, 1, 2])
        self.assertEqual((n._match_index[1], n._next_index[1]), (1, 2))
        # Refused at 2 by a follower claiming more: backed = max(match + 1, min(2, 6)) = 2 = next.
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 5, "round": 0, "prevLogIndex": 2})
        self.assertEqual(n._next_index[1], 2)
        self.assertEqual(sent(h, "AppendEntries"), [])
        # With entries in flight past it, the same refusal backs next_index off to 2 and resends.
        for c in "abc":
            n.propose(c)
        self.assertEqual(n._next_index[1], 5)
        h.sent.clear()
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 5, "round": 0, "prevLogIndex": 2})
        self.assertEqual([m["prevLogIndex"] for to, m in sent(h, "AppendEntries") if to == 1], [1])

    def test_a_refusal_at_or_below_match_is_stale(self) -> None:
        n, h = committed_leader([0, 1, 2])
        for c in "abcd":
            n.propose(c)
        n.on_message(1, ack(2, 3))
        self.assertEqual((n._match_index[1], n._next_index[1]), (3, 6))
        h.sent.clear()
        # Once a pipelining follower has matched, it refuses only an entry it holds, so its hint
        # (its last index) is at least the prevLogIndex it refuses. Refusals of sends at 2, and at 3 (exactly what has
        # matched since), are both stale, each on its own.
        for prev in (2, 3):
            n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": prev + 1, "round": 0, "prevLogIndex": prev})
            self.assertEqual(sent(h, "AppendEntries"), [], prev)
        # Refusals of sends past the match: one step back from each, and resent.
        for prev in (5, 4):
            n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 9, "round": 0, "prevLogIndex": prev})
        self.assertEqual([m["prevLogIndex"] for to, m in sent(h, "AppendEntries") if to == 1], [4, 3])


class OneResendTest(unittest.TestCase):
    """Pipelined: refusals of sends past the last resend bring no resend of their own."""

    def act(self, f: Any, *a: Any) -> list[Any]:
        self.h.sent.clear()
        f(*a)
        self.n.end_batch()
        return ["snapshot" if m["type"] == "InstallSnapshot" else (m["prevLogIndex"], len(m["entries"])) for to, m in self.h.sent if to == 1]

    def refuse(self, prev: int, last: int, term: int = 2) -> list[Any]:
        return self.act(self.n.on_message, 1, {"type": "AppendEntriesReply", "term": term, "success": False, "matchIndex": last, "round": 0, "prevLogIndex": prev})

    def propose(self, commands: str) -> None:
        for c in commands:
            self.n.propose(c)
            self.n.end_batch()

    def test_the_backlog_is_resent_once_and_again_only_after_a_rewind(self) -> None:
        self.n, self.h = leader([0, 1, 2])
        self.propose("wxyz")  # sends at 0 (the no-op), 1, 2, 3 and 4
        self.assertEqual(self.refuse(1, 0), [(0, 5)])
        for prev in (2, 3, 4):
            self.assertEqual(self.refuse(prev, 0), [], prev)
        self.assertEqual(self.act(self.n.propose, "v"), [(5, 1)])
        self.assertEqual(self.refuse(5, 0), [])  # a send made after the resend
        # The resend is lost: the second heartbeat sees no progress, rewinds, and refusals count again.
        self.act(self.n.on_timer, "heartbeat")
        self.assertEqual(self.act(self.n.on_timer, "heartbeat"), [(0, 6)])
        self.assertEqual(self.refuse(6, 0), [(0, 6)])

    def test_a_refusal_of_the_resend_itself_counts(self) -> None:
        self.n, self.h = leader([0, 1, 2])
        self.propose("wxyz")
        self.assertEqual([self.refuse(prev, 9) for prev in (4, 4, 3, 4, 3, 2)], [[(3, 2)], [], [(2, 3)], [], [], [(1, 4)]])

    def test_refusals_count_again_once_the_match_moves_and_in_a_new_term_of_office(self) -> None:
        # Leader of term 2 with a snapshot through 4 and its no-op at 5; then entries 6 to 9.
        self.h = Host()
        snap = {"lastIncludedIndex": 4, "lastIncludedTerm": 1, "config": [0, 1, 2], "data": {"k": "v"}}
        self.n = RaftNode(0, [0, 1, 2], self.h, config(), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snap})
        self.n.start()

        def elect(term: int) -> None:
            self.n.on_timer("election")
            self.n.on_message(1, {"type": "RequestVoteReply", "term": term, "voteGranted": True})
            self.n.end_batch()
            self.assertEqual((self.n.view().role, self.n.view().term), ("leader", term))

        elect(2)
        self.propose("wxyz")  # sends at 4, 5, 6, 7 and 8
        self.assertEqual(self.refuse(4, 9), ["snapshot"])  # it conflicts at 4, and 3 is compacted away
        self.assertEqual(self.refuse(7, 9), [])
        self.n.on_message(1, {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 4, "lastIncludedIndex": 4, "offset": 9, "round": 0})
        self.assertEqual(self.refuse(6, 9), [(5, 4)])  # the snapshot moved the match to 4
        self.n.on_message(1, {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 4, "lastIncludedIndex": 4, "offset": 9, "round": 0})
        self.assertEqual(self.refuse(7, 9), [])  # the same answer again moves nothing
        self.n.on_message(1, ack(2, 6))
        self.assertEqual(self.refuse(7, 9), [(6, 3)])  # entries moved it to 6
        self.n.on_message(1, ack(2, 6))
        self.assertEqual(self.refuse(8, 9), [])  # the same answer again moves nothing
        # Deposed and elected again: the new term's sends start from the end of the log, 9, and
        # server 1 still ends at 6.
        self.n.on_message(2, {"type": "RequestVoteReply", "term": 3, "voteGranted": False})
        elect(4)
        self.assertEqual(self.refuse(9, 6, term=4), [(6, 4)])


class LateShortRefusalTest(unittest.TestCase):
    def test_a_late_refusal_naming_a_short_log_resends_from_just_past_the_match(self) -> None:
        # A server with an empty log refuses a new leader's first sends, each naming index 0. The
        # first refusal's resend has matched through 3 by the time the last refusal arrives.
        n, h = leader([0, 1, 2])
        for c in "abcd":
            n.propose(c)
            n.end_batch()

        def refuse(prev: int) -> list[tuple[int, int]]:
            h.sent.clear()
            n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 0, "round": 0, "prevLogIndex": prev})
            n.end_batch()
            return [(m["prevLogIndex"], len(m["entries"])) for to, m in sent(h, "AppendEntries") if to == 1]

        self.assertEqual(refuse(1), [(0, 5)])
        n.on_message(1, ack(2, 3))
        self.assertEqual(refuse(3), [])  # at the match: stale
        self.assertEqual(refuse(4), [(3, 2)])  # past it, from a log that was still empty


class SnapshotResendTest(unittest.TestCase):
    def test_a_transfer_whose_every_piece_arrived_but_did_not_take_starts_again(self) -> None:
        h = Host()
        snap = {"lastIncludedIndex": 5, "lastIncludedTerm": 1, "config": [0, 1, 2], "data": {"k": "v" * 40}}
        n = RaftNode(0, [0, 1, 2], h, config(snapshot_chunk_size=32), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snap})
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 2, "voteGranted": True})
        n.end_batch()
        h.sent.clear()
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 0, "round": 0, "prevLogIndex": 5})
        [(_, first)] = sent(h, "InstallSnapshot")
        total = len(n._snapshot_sent[1]["text"])
        self.assertEqual((first["offset"], first["done"], total), (0, False, 48))
        reply = {"type": "InstallSnapshotReply", "term": 2, "lastIncludedIndex": 5, "round": 0}
        n.on_message(1, {**reply, "offset": 32, "matchIndex": 0})
        self.assertEqual([(m["offset"], m["done"]) for _, m in sent(h, "InstallSnapshot")][-1], (32, True))
        # Every character arrived, yet the server still has nothing (it restarted before taking it):
        n.on_message(1, {**reply, "offset": total, "matchIndex": 0})
        h.sent.clear()
        n.on_timer("heartbeat")
        [(_, again)] = [(to, m) for to, m in sent(h, "InstallSnapshot") if to == 1]
        self.assertEqual((again["offset"], again["data"]), (0, first["data"]))  # from the start, not past the end
        self.assertEqual(n._snapshot_sent[1]["offset"], 0)


class SkipTest(unittest.TestCase):
    """offer_snapshot, and what comes of it (test/skips.test.ts has the rest)."""

    def lead(self, **kw: Any) -> tuple[RaftNode, Host]:
        """Leading {0, 1, 2} in term 2, with 8 commands that server 1 holds, and a snapshot of 9 in pieces."""
        n, h = committed_leader([0, 1, 2], snapshot_threshold=0, snapshot_chunk_size=2, **kw)
        for i in range(8):
            n.propose(f"c{i}")
        n.on_message(1, ack(2, 9))
        n.end_batch()
        self.assertEqual(n.take_snapshot(), 9)
        h.sent.clear()
        return n, h

    def pieces(self, n: RaftNode, h: Host) -> list[tuple[int, int, bool]]:
        n.end_batch()
        got = [(to, m["offset"], "skip" in m) for to, m in sent(h, "InstallSnapshot")]
        h.sent.clear()
        return got

    def test_only_what_is_offered_goes_past_what_is_applied(self) -> None:
        for skip, want in ((False, 0), (True, 3)):
            n, h = follower([0, 1, 2], apply_pauses=True)
            with mock.patch.object(h, "apply_pause", return_value=True):
                n.on_message(0, append(2, 0, entries=entries(2, "a", "b", "c", "d", "e"), commit=4))
                self.assertEqual((n.view().commit_index, n.view().last_applied), (4, 0))
                piece: dict[str, Any] = {"type": "InstallSnapshot", "term": 2, "leaderId": 0, "lastIncludedIndex": 3, "lastIncludedTerm": 2, "config": [0, 1, 2],
                                         "offset": 0, "data": "null", "done": True, "round": 0}
                n.on_message(0, {**piece, "skip": True} if skip else piece)
            with self.subTest(skip=skip):
                self.assertEqual((n.view().commit_index, n.view().last_applied, n.view().snapshot_index, n.view().last_log_index), (4, want, want, 5))

    def test_who_is_offered_none(self) -> None:
        n, h = self.lead(trailing_entries=20)  # all that there ever was is kept, so nobody lacks anything
        self.assertEqual([n.offer_snapshot(i) for i in (0, 7)], [0, 0])
        n.set_cluster([0, 1, 2, 3])
        self.assertTrue(n.add_server(3))
        self.assertEqual(n.offer_snapshot(3), 0)
        self.assertEqual(self.pieces(n, h), [])
        self.assertEqual(n.offer_snapshot(2), 9)
        none, h = committed_leader([0, 1, 2], snapshot_threshold=0)
        self.assertFalse(none.offer_snapshot(1))
        f, h = follower([0, 1, 2], snapshot_threshold=0, trailing_entries=20)
        f.on_message(0, append(2, 0, entries=entries(2, "a"), commit=1))
        self.assertEqual(f.take_snapshot(), 1)
        self.assertFalse(f.offer_snapshot(2))

    def test_one_begun_as_entries_were_lacked_is_gone_on_with(self) -> None:
        n, h = self.lead(trailing_entries=3)  # 7 to 9
        n.on_message(2, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 2, "round": 0, "prevLogIndex": 9})
        self.assertEqual(self.pieces(n, h), [(2, 0, False)])
        self.assertFalse(n.offer_snapshot(2))
        n.on_message(2, ack(2, 7, prev=2))  # entries that were under way
        reply = {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 0, "lastIncludedIndex": 9, "round": 0}
        n.on_message(2, {**reply, "offset": 2})
        self.assertEqual(self.pieces(n, h), [])
        self.assertTrue(n.offer_snapshot(2))
        n.on_message(2, {**reply, "offset": 3})
        self.assertEqual(self.pieces(n, h), [(2, 2, True), (2, 3, True)])

    def test_one_that_comes_to_be_needed_goes_on_unmarked(self) -> None:
        n, h = self.lead()
        n.on_message(2, ack(2, 9))
        reply = {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 0, "lastIncludedIndex": 9, "round": 0}
        self.assertEqual(n.offer_snapshot(2), 9)
        n.on_message(2, {**reply, "offset": 2})
        n.propose("more")  # server 2 is down, and is put back on a version that knows no "skip"
        n.on_message(1, ack(2, 10))
        n.end_batch()
        self.assertEqual(n.take_snapshot(), 10)
        self.pieces(n, h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 9, "round": 0, "prevLogIndex": 10})
        self.assertEqual(self.pieces(n, h), [(2, 2, False)])
        self.assertEqual(n.offer_snapshot(2), 0)  # at the very edge of what is kept
        n.on_message(2, {**reply, "offset": 3})
        self.assertEqual(self.pieces(n, h), [(2, 0, False)])  # the newest from there on: it holds all of the other
        n.withdraw_offer(2)  # not one that it needs
        n.on_message(2, {**reply, "lastIncludedIndex": 10, "offset": 2})
        self.assertEqual(self.pieces(n, h), [(2, 2, False)])

    def test_one_that_comes_to_lack_entries_meanwhile_is_sent_each_piece_once(self) -> None:
        n, h = self.lead(pipeline=False)
        n.on_message(2, ack(2, 9))
        self.assertEqual(n.offer_snapshot(2), 9)
        n.propose("more")
        n.propose("and more")
        n.on_message(1, ack(2, 11))
        n.end_batch()
        self.assertEqual(n.take_snapshot(), 11)
        self.pieces(n, h)
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 0, "lastIncludedIndex": 9, "round": 0, "offset": 2})
        self.assertEqual(self.pieces(n, h), [(2, 2, False)])

    def test_one_that_is_withdrawn_is_gone_and_the_next_is_the_newest(self) -> None:
        n, h = self.lead()
        n.on_message(2, ack(2, 9))
        n.withdraw_offer(2)  # none
        self.assertEqual((n.offer_snapshot(1), n.offer_snapshot(2)), (9, 9))
        n.withdraw_offer(2)
        self.assertEqual(list(n._snapshot_sent), [1])
        self.pieces(n, h)
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 2, "matchIndex": 0, "lastIncludedIndex": 9, "round": 0, "offset": 2})
        self.assertEqual(self.pieces(n, h), [])
        n.propose("more")
        n.on_message(1, ack(2, 10))
        n.end_batch()
        self.assertEqual(n.take_snapshot(), 10)
        self.assertEqual((n.offer_snapshot(1), n.offer_snapshot(2)), (9, 10))


class LeaseTest(unittest.TestCase):
    def test_answers_for_a_round_never_sent_grant_no_lease(self) -> None:
        n, h = committed_leader([0, 1, 2], lease_reads=True)
        n.on_timer("heartbeat")  # starts round 1, sent at time 0
        self.assertEqual(n._round, 1)
        # Both peers claim round 6, so a majority "confirms" a round with no send time: no lease.
        n.on_message(1, ack(2, 1, round=6, promise=150))
        n.on_message(2, ack(2, 1, round=6, promise=150))
        self.assertEqual(n._confirmed_round(), 6)
        self.assertFalse(n.holds_lease())
        self.assertEqual(n._lease_expiry(), float("-inf"))  # no lease at any time, not one that ran out
        # The round it did send: a lease, which runs out election_timeout_min_ms after sending.
        m, mh = committed_leader([0, 1, 2], lease_reads=True)
        mh_clock = ClockHost()
        m._host = mh_clock
        m.on_timer("heartbeat")
        m.on_message(1, ack(2, 1, round=m._round, promise=150))
        self.assertTrue(m.holds_lease())
        mh_clock.t = 149.9
        self.assertTrue(m.holds_lease())
        mh_clock.t = 150
        self.assertFalse(m.holds_lease())

    def lead(self, promises: list[Optional[float]], **kw: Any) -> tuple[RaftNode, ClockHost]:
        """Leading {0..4}, having sent round 1 at 1000 and had answers from 1, 2, ... with these promises."""
        h = ClockHost()
        h.t = 1000
        n = RaftNode(0, [0, 1, 2, 3, 4], h, config(lease_reads=True, **{"max_clock_drift": 0.05, **kw}))
        n.start()
        n.on_timer("election")
        for p in (1, 2):
            n.on_message(p, {"type": "RequestVoteReply", "term": 1, "voteGranted": True})
        n.on_timer("heartbeat")
        h.t = 1010
        for i, promise in enumerate(promises):
            self.answer(n, i + 1, 1, promise)
        return n, h

    @staticmethod
    def answer(n: RaftNode, frm: int, round: int, promise: Optional[float], **kw: Any) -> None:
        m = {**ack(1, 1, round=round), **kw}
        n.on_message(frm, m if promise is None else {**m, "promise": promise})

    def ends_at(self, n: RaftNode, h: ClockHost, end: float) -> None:
        h.t = end - 0.01
        self.assertTrue(n.holds_lease())
        h.t = end
        self.assertFalse(n.holds_lease())

    def test_a_lease_runs_as_long_as_a_majority_has_promised(self) -> None:
        cases: list[tuple[list[Optional[float]], Optional[float], float]] = [
            ([60, 100], 60, 0.05), ([100, 60], 60, 0.05), ([60, 100, 120], 100, 0.05), ([60, None, 100], 60, 0.05),
            ([500, 500, 500, 500], 150 / 1.05, 0.05),  # never longer than the leader's own promise
            ([100], None, 0.05), ([100, None, None, None], None, 0.05), ([0, 0, 0, 0], None, 0.05), ([60, 100], 60, 0),
        ]
        for promises, real, drift in cases:
            with self.subTest(promises=promises, drift=drift):
                n, h = self.lead(promises, max_clock_drift=drift)
                if real is None:
                    self.assertFalse(n.holds_lease())
                else:
                    self.ends_at(n, h, 1000 + real * (1 - drift))

    def test_only_the_answer_to_the_latest_round_counts(self) -> None:
        for again, real in ((40, 40), (None, None), (120, 120)):  # a server restarted with other settings
            with self.subTest(again=again):
                n, h = self.lead([150, 150])
                h.t = 1050
                n.on_timer("heartbeat")  # round 2
                for p in (1, 2):
                    self.answer(n, p, 2, again)
                    self.answer(n, p, 1, 150)  # the first answer again, late
                    self.answer(n, p, 2, 150)
                if real is None:
                    self.assertFalse(n.holds_lease())
                else:
                    self.ends_at(n, h, 1050 + real * 0.95)
        n, h = self.lead([150, 150])
        n.on_message(2, {"type": "RequestVoteReply", "term": 2, "voteGranted": False})
        n.on_timer("election")
        for p in (1, 2):
            n.on_message(p, {"type": "RequestVoteReply", "term": 3, "voteGranted": True})
        self.assertEqual((n.view().role, n._promised_until), ("leader", {}))  # promises to the old term's leader

    def test_a_follower_keeps_its_promise_when_its_term_rises_before_the_vote_request_comes(self) -> None:
        vote = {"type": "RequestVote", "term": 2, "candidateId": 2, "lastLogIndex": 0, "lastLogTerm": 0}

        def asked(n: RaftNode, h: Host, m: dict[str, Any]) -> bool:
            h.sent.clear()
            n.on_message(2, m)
            n.end_batch()
            return h.sent[-1][1]["voteGranted"] is True

        def follower(**kw: Any) -> tuple[RaftNode, Host]:
            h = Host()
            n = RaftNode(1, [0, 1, 2], h, config(**{"lease_reads": True, **kw}))
            n.start()
            n.on_timer("contact")
            n.on_message(0, {"type": "AppendEntries", "term": 1, "leaderId": 0, "prevLogIndex": 0, "prevLogTerm": 0,
                             "entries": [], "leaderCommit": 0, "round": 1})
            # A late refusal brings the candidate's term first.
            n.on_message(2, {"type": "RequestVoteReply", "term": 2, "voteGranted": False, "preVote": True})
            self.assertEqual(n.view().term, 2)
            return n, h

        n, h = follower()
        self.assertFalse(asked(n, h, vote))  # promised to server 0
        n.on_timer("contact")
        self.assertTrue(asked(n, h, vote))  # once the promise is over
        self.assertTrue(asked(*follower(), {**vote, "transfer": True}))  # the leader asked for it, and has no lease
        self.assertTrue(asked(*follower(lease_reads=False), vote))  # this server promised nothing

    def test_a_leader_that_is_no_longer_a_voter_does_not_count_its_own_promise(self) -> None:
        h = ClockHost()
        n = RaftNode(0, [0, 1, 2], h, config(lease_reads=True))
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 1, "voteGranted": True})
        n.on_message(1, ack(1, 1))
        self.assertIsNotNone(n.change_config([1, 2]))  # until this commits it leads, with voters 1 and 2 alone
        n.on_timer("heartbeat")
        self.answer(n, 1, n._round, 150)
        self.assertEqual((n.view().role, n.holds_lease()), ("leader", False))
        self.answer(n, 2, n._round, 150)
        self.assertTrue(n.holds_lease())

    def test_a_promise_in_answer_to_a_snapshot_piece_counts(self) -> None:
        n, h = self.lead([])
        for p in (1, 2):
            n.on_message(p, {"type": "InstallSnapshotReply", "term": 1, "matchIndex": 0, "lastIncludedIndex": 0, "offset": 0,
                             "round": 1, "promise": 80})
        self.ends_at(n, h, 1000 + 80 * 0.95)

    def test_a_follower_says_how_long_it_will_vote_for_no_one_else(self) -> None:
        for kw, promise in (({}, 150 / 1.05), ({"election_timeout_min_ms": 60}, 60 / 1.05), ({"max_clock_drift": 0}, 150),
                            ({"lease_reads": False}, "none")):
            with self.subTest(**kw):
                h = Host()
                n = RaftNode(1, [0, 1, 2], h, config(**{"lease_reads": True, "max_clock_drift": 0.05, **kw}))
                n.start()
                m = {"type": "AppendEntries", "term": 1, "leaderId": 0, "prevLogIndex": 0, "prevLogTerm": 0, "entries": [],
                     "leaderCommit": 0, "round": 3}
                n.on_message(0, m)
                n.on_message(0, {**m, "entries": entries(1, None)})
                n.on_message(0, {**m, "prevLogIndex": 1, "prevLogTerm": 9})  # a conflict: refused
                n.on_message(0, {"type": "InstallSnapshot", "term": 1, "leaderId": 0, "lastIncludedIndex": 9, "lastIncludedTerm": 1,
                                 "config": [0, 1, 2], "offset": 0, "data": "{", "done": False, "round": 3})
                n.end_batch()
                said = [(r["type"], r.get("success"), r.get("promise", "none")) for _, r in h.sent]
                self.assertEqual(said, [("AppendEntriesReply", True, promise), ("AppendEntriesReply", True, promise),
                                        ("AppendEntriesReply", False, promise), ("InstallSnapshotReply", None, promise)])

    def test_only_rounds_a_lease_could_rest_on_are_remembered(self) -> None:
        n, h = self.lead([])
        for _ in range(1000):
            h.t += 50
            n.on_timer("heartbeat")  # never answered
            self.assertLessEqual(len(n._round_sent_at), 3)
        now = h.t
        for p in (1, 2):
            self.answer(n, p, n._round - 3, 150)  # sent 150 ms ago
        self.assertFalse(n.holds_lease())
        for p in (1, 2):
            self.answer(n, p, n._round - 2, 150)  # 100 ms ago
        self.ends_at(n, h, now - 100 + 150 / 1.05 * 0.95)


if __name__ == "__main__":
    unittest.main()
