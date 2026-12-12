"""Paths through the node that the recorded fixtures do not reach, driven through the Python API.

Each test checks what the node does on the path, not only that it gets there: what it sends,
what it refuses, and what it leaves unchanged.
"""

import unittest
from typing import Any

from raft_kv import RaftNode, node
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


def ack(term: int, match: int, round: int = 0, prev: int = 0) -> dict[str, Any]:
    return {"type": "AppendEntriesReply", "term": term, "success": True, "matchIndex": match, "round": round, "prevLogIndex": prev}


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
        # Granted at index 4, which this follower has not reached: it waits there. A second answer
        # for it, naming a lower index, is not taken: only a read not yet answered is matched.
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[2], "index": 4})
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[2], "index": 0})
        self.assertEqual(h.ready, [])
        # Granted at index 0, which this follower has applied: served.
        n.on_message(0, {"type": "ReadIndexReply", "term": 2, "id": ids[1], "index": 0})
        self.assertEqual(h.ready, [6])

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

    def test_a_refusal_that_moves_nothing_serves_the_read_with_real_followers(self) -> None:
        # Every refusal here comes from a follower's own code. Server 1 conflicts with the leader
        # from index 4; at most two entries go per message. A refusal backs next_index off and
        # resends a batch that ends exactly at the read's round send, so when that send is refused
        # in turn, backing off would not move next_index and nothing is resent. The refusal must
        # still serve the read.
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
        self.assertEqual(hosts[0].ready, [])
        deliver(take(lambda q: q[1] == 1 and q[2]["round"] == rnd))  # B
        r = next(q[2] for q in queue if q[0] == 1)
        self.assertEqual((r["success"], r["prevLogIndex"], r["matchIndex"], r["round"]), (False, 11, 12, rnd))
        sends = sum(1 for q in queue if q[0] == 0)
        deliver(take(lambda q: q[0] == 1))  # B refused: backed = max(1, min(11, 13)) = 11 = next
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
        # A pipelining follower refuses only an entry it holds, so its hint (its last index) is at
        # least the prevLogIndex it refuses. Refusals of sends at 2, and at 3 (exactly what has
        # matched since), are both stale, each on its own.
        for prev in (2, 3):
            n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": prev + 1, "round": 0, "prevLogIndex": prev})
            self.assertEqual(sent(h, "AppendEntries"), [], prev)
        # Refusals of sends past the match: one step back from each, and resent.
        for prev in (5, 4):
            n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 9, "round": 0, "prevLogIndex": prev})
        self.assertEqual([m["prevLogIndex"] for to, m in sent(h, "AppendEntries") if to == 1], [4, 3])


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


class LeaseTest(unittest.TestCase):
    def test_answers_for_a_round_never_sent_grant_no_lease(self) -> None:
        n, h = committed_leader([0, 1, 2], lease_reads=True)
        n.on_timer("heartbeat")  # starts round 1, sent at time 0
        self.assertEqual(n._round, 1)
        # Both peers claim round 6, so a majority "confirms" a round with no send time: no lease.
        n.on_message(1, ack(2, 1, round=6))
        n.on_message(2, ack(2, 1, round=6))
        self.assertEqual(n._confirmed_round(), 6)
        self.assertFalse(n.holds_lease())
        self.assertEqual(n._lease_expiry(), float("-inf"))  # no lease at any time, not one that ran out
        # The round it did send: a lease, which runs out election_timeout_min_ms after sending.
        m, mh = committed_leader([0, 1, 2], lease_reads=True)
        mh_clock = ClockHost()
        m._host = mh_clock
        m.on_timer("heartbeat")
        m.on_message(1, ack(2, 1, round=m._round))
        self.assertTrue(m.holds_lease())
        mh_clock.t = 149.9
        self.assertTrue(m.holds_lease())
        mh_clock.t = 150
        self.assertFalse(m.holds_lease())

if __name__ == "__main__":
    unittest.main()
