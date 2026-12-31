"""Figure 13: snapshots in pieces. The same cases as test/snapshots.test.ts; the replay fixtures check
the rest against the TypeScript node byte for byte."""

import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import RaftNode
from raft_kv.node import CATCH_UP_PATIENCE
from raft_kv.types import snapshot_text

from .test_node import Host, config

BIG = {"kv": [["a", "ünï😀"], ["b", "x" * 30]], "n": [1, 2.5, -3]}


class Recorder(Host):
    def __init__(self) -> None:
        super().__init__()
        self.restored: list[dict[str, Any]] = []

    def restore(self, snapshot: dict[str, Any]) -> None:
        self.restored.append(snapshot)

    def last_reply(self) -> dict[str, Any]:
        to, m = self.sent[-1]
        assert m["type"] == "InstallSnapshotReply", m
        return m


def follower(h: Recorder) -> RaftNode:
    """In term 3 with log [1,1,2,3,3] (indices 1..5), commit index 0, as in the TypeScript tests."""
    log = [{"term": t, "command": f"e{i + 1}"} for i, t in enumerate([1, 1, 2, 3, 3])]
    return RaftNode(1, [0, 1, 2], h, config(), {"currentTerm": 3, "votedFor": None, "log": log, "snapshot": None})


def pieces(index: int, last_term: int, data: Any, size: int, term: int = 3) -> list[dict[str, Any]]:
    text = snapshot_text(data)
    out = []
    offset = 0
    while offset == 0 or offset < len(text):
        out.append({
            "type": "InstallSnapshot", "term": term, "leaderId": 0, "lastIncludedIndex": index, "lastIncludedTerm": last_term,
            "config": [0, 1, 2], "offset": offset, "data": text[offset : offset + size], "done": offset + size >= len(text),
            "round": 0,
        })
        offset += size
    return out


class PiecesTest(unittest.TestCase):
    def test_snapshot_text_is_what_typescript_writes(self) -> None:
        text = snapshot_text({"s": "é😀\x7f\ud800", "n": [1, 0.5, 1e21], "t": '"\\\n'})
        # The same string is asserted in test/snapshots.test.ts.
        self.assertEqual(text, '{"s":"\\u00e9\\ud83d\\ude00\\u007f\\ud800","n":[1,0.5,1e+21],"t":"\\"\\\\\\n"}')
        self.assertTrue(text.isascii() and text.isprintable())

    def test_pieces_install_when_the_last_arrives_and_each_reply_says_where_next(self) -> None:
        h = Recorder()
        n = follower(h)
        ps = pieces(4, 3, BIG, 7)
        self.assertGreater(len(ps), 5)
        held = 0
        for p in ps[:-1]:
            n.on_message(0, p)
            held += len(p["data"])
            self.assertEqual(h.last_reply(), {"type": "InstallSnapshotReply", "term": 3, "matchIndex": 0, "lastIncludedIndex": 4, "offset": held, "round": 0})
        self.assertEqual(h.restored, [])
        n.on_message(0, ps[-1])
        self.assertEqual(h.restored, [{"lastIncludedIndex": 4, "lastIncludedTerm": 3, "config": [0, 1, 2], "data": BIG}])
        self.assertEqual(n.view().snapshot_index, 4)
        self.assertEqual(h.last_reply()["matchIndex"], 4)
        self.assertEqual(h.last_reply()["offset"], len(snapshot_text(BIG)))

    def test_a_gap_or_a_repeat_changes_nothing(self) -> None:
        h = Recorder()
        n = follower(h)
        ps = pieces(4, 3, BIG, 7)
        n.on_message(0, ps[0])
        n.on_message(0, ps[2])  # ps[1] lost
        self.assertEqual(h.last_reply()["offset"], 7)
        n.on_message(0, ps[1])
        n.on_message(0, ps[0])  # a repeat of the first: not a restart
        n.on_message(0, ps[1])
        self.assertEqual(h.last_reply()["offset"], 14)
        for p in ps[2:]:
            n.on_message(0, p)
        self.assertEqual([s["data"] for s in h.restored], [BIG])

    def test_another_leader_terms_pieces_do_not_continue_the_old_ones(self) -> None:
        h = Recorder()
        n = follower(h)
        old, fresh = pieces(4, 3, BIG, 7, 3), pieces(4, 3, BIG, 7, 4)
        n.on_message(0, old[0])
        n.on_message(0, old[1])
        n.on_message(0, fresh[2])
        self.assertEqual(h.last_reply()["offset"], 0)
        for p in fresh:
            n.on_message(0, p)
        self.assertEqual([s["data"] for s in h.restored], [BIG])

    def test_text_that_does_not_parse_is_dropped_and_so_is_everything_after_a_restart(self) -> None:
        h = Recorder()
        n = follower(h)
        ps = pieces(4, 3, BIG, 7)
        for p in ps[:-1]:
            n.on_message(0, p)
        n.on_message(0, {**ps[-1], "data": ps[-1]["data"][1:] + "{"})
        self.assertEqual(h.restored, [])
        self.assertEqual(h.last_reply()["offset"], 0)
        n.on_message(0, ps[1])
        self.assertEqual(h.last_reply()["offset"], 0)
        h2 = Recorder()
        follower(h2).on_message(0, ps[3])
        self.assertEqual(h2.last_reply()["offset"], 0)

    def test_a_leader_sends_one_piece_at_a_time(self) -> None:
        h = Recorder()
        stored = {
            "currentTerm": 3, "votedFor": None, "log": [{"term": 3, "command": "e5"}],
            "snapshot": {"lastIncludedIndex": 4, "lastIncludedTerm": 3, "config": [0, 1, 2], "data": BIG},
        }
        n = RaftNode(0, [0, 1, 2], h, config(snapshot_chunk_size=10), stored)
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 4, "voteGranted": True})
        text = snapshot_text(BIG)

        def to1() -> list[tuple[int, str, bool]]:
            return [(m["offset"], m["data"], m["done"]) for to, m in h.sent if m["type"] == "InstallSnapshot"]

        def reply(offset: int, match: int = 0) -> None:
            n.on_message(1, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": match, "lastIncludedIndex": 4, "offset": offset, "round": 0})

        h.sent.clear()
        n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        self.assertEqual(to1(), [(0, text[:10], False)])
        h.sent.clear()
        reply(10)
        reply(10)  # a repeat: nothing new to send
        reply(3)
        self.assertEqual(to1(), [(10, text[10:20], False), (3, text[3:13], False)])
        h.sent.clear()
        n.on_timer("heartbeat")
        self.assertEqual(to1(), [(3, text[3:13], False)])
        h.sent.clear()
        reply(0)  # the follower restarted
        self.assertEqual(to1(), [(0, text[:10], False)])
        h.sent.clear()
        reply(len(text) - 4)
        self.assertEqual(to1(), [(len(text) - 4, text[-4:], True)])
        h.sent.clear()
        reply(len(text), 4)
        self.assertEqual(to1(), [])
        self.assertEqual(h.sent[-1][1]["type"], "AppendEntries")

    def test_a_late_first_piece_of_an_older_snapshot_does_not_displace_the_newer_one(self) -> None:
        h = Recorder()
        n = follower(h)
        newer, older = pieces(5, 3, BIG, 7), pieces(4, 3, {"old": True}, 7)
        n.on_message(0, newer[0])
        n.on_message(0, newer[1])
        n.on_message(0, older[0])  # delayed from before the leader compacted again
        self.assertEqual((h.last_reply()["lastIncludedIndex"], h.last_reply()["offset"]), (4, 0))
        for p in newer[2:]:
            n.on_message(0, p)
        self.assertEqual([(s["lastIncludedIndex"], s["data"]) for s in h.restored], [(5, BIG)])

    def test_a_transfer_is_dropped_when_the_follower_catches_up_by_entries_or_the_leader_loses_its_term(self) -> None:
        n = snapshot_leader(Recorder())
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 4, "offset": 10, "round": 0})
        self.assertEqual(len(n._snapshot_sent), 1)
        # Entries sent before the leader moved to the snapshot arrive after all.
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0})
        self.assertEqual(len(n._snapshot_sent), 0)
        m = snapshot_leader(Recorder())
        m.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        self.assertEqual(len(m._snapshot_sent), 1)
        m.on_message(1, {"type": "AppendEntries", "term": 5, "leaderId": 1, "prevLogIndex": 6, "prevLogTerm": 4, "entries": [], "leaderCommit": 6, "round": 1})
        self.assertEqual(m.view().role, "follower")
        self.assertEqual(len(m._snapshot_sent), 0)

    def test_a_server_caught_up_by_a_snapshot_in_pieces_is_not_given_up_on_while_pieces_arrive(self) -> None:
        n = snapshot_leader(Recorder(), [0, 1, 2, 3])
        self.assertTrue(n.add_server(3))
        n.on_message(3, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 0, "round": 0})

        def piece(offset: int) -> None:
            n.on_message(3, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 4, "offset": offset, "round": 0})

        for offset in (10, 20, 30, 40):
            piece(offset)
            n.on_timer("catchUp")
            # then one check short of giving up, each time: the next piece starts the count again
            for _ in range(1, CATCH_UP_PATIENCE):
                n.on_timer("catchUp")
            self.assertIsNotNone(n.view().catch_up, f"after the piece ending at {offset}")
        piece(40)  # a repeat is not progress
        n.on_timer("catchUp")
        self.assertIsNone(n.view().catch_up)
        self.assertEqual(n.stats.catch_up_aborts, 1)

    def test_a_server_being_caught_up_is_given_up_on_after_patience_checks_without_progress(self) -> None:
        # One check without progress was enough before, and a new server's first answers wait for
        # two syncs: with syncs over about 150 ms it was given up on before it answered.
        # A server that never answers, on the test's clock with each timer honoured: given up on at
        # 1.65 s, eleven checks 150 ms apart (the first only records where it stands), which a server
        # whose first progress waits on two syncs of up to about 0.8 s outlasts (DECISIONS.md, "A new
        # server's first answers on a slow disk"). Fired by hand, a timer never set again would go unseen.
        h = Clocked()
        m = snapshot_leader(h, [0, 1, 2, 3])
        self.assertTrue(m.add_server(3))
        h.run_to(m, 1649)
        self.assertIsNotNone(m.view().catch_up, "held until 1.65 s")
        h.run_to(m, 1650)
        self.assertIsNone(m.view().catch_up, "still nothing at 1.65 s: given up")
        self.assertEqual(m.stats.catch_up_aborts, 1)
        self.assertEqual(m.view().voters, (0, 1, 2))

        n = snapshot_leader(Recorder(), [0, 1, 2, 3])
        self.assertTrue(n.add_server(3))  # the round ends at index 6
        n.on_timer("catchUp")  # the first check records the starting point
        for i in range(1, CATCH_UP_PATIENCE):
            n.on_timer("catchUp")
            self.assertIsNotNone(n.view().catch_up, f"{i} checks with nothing taken")
        # An answer moving its matchIndex, short of the round's end, starts the count again.
        n.on_message(3, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 5, "round": 0})
        n.on_timer("catchUp")  # the check that finds it
        for _ in range(1, CATCH_UP_PATIENCE):
            n.on_timer("catchUp")
        self.assertIsNotNone(n.view().catch_up, "an answer, then one check short of the limit")
        # A copy of a held answer claims no more than before: not progress.
        n.on_message(3, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 5, "round": 0})
        n.on_timer("catchUp")
        self.assertIsNone(n.view().catch_up)
        self.assertEqual(n.stats.catch_up_aborts, 1)
        self.assertEqual(n.view().voters, (0, 1, 2))

    def test_another_server_s_snapshot_pieces_are_not_progress_for_the_server_being_caught_up(self) -> None:
        # Server 3, being added, never answers, while server 2, a voter behind, takes the snapshot
        # piece by piece, one between each check. Counted for server 3, they would keep a dead server
        # held (and every add_server refused) for as long as anyone else took a snapshot.
        n = snapshot_leader(Recorder(), [0, 1, 2, 3])
        self.assertTrue(n.add_server(3))
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        length = len(snapshot_text(BIG))
        answers = [(offset, 0) for offset in range(10, length, 10)] + [(length, 4)]  # the last: installed
        self.assertEqual(len(answers), CATCH_UP_PATIENCE)
        n.on_timer("catchUp")  # the first check records where server 3 stands
        for offset, match in answers:
            n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": match, "lastIncludedIndex": 4,
                             "offset": offset, "round": 0})
            self.assertIsNotNone(n.view().catch_up)
            n.on_timer("catchUp")
        self.assertIsNone(n.view().catch_up, "ten checks, nothing from server 3: given up")
        self.assertEqual(n.stats.catch_up_aborts, 1)

    def test_a_transfer_under_way_keeps_its_snapshot_when_the_leader_compacts(self) -> None:
        # The leader takes a newer snapshot while server 2 is part way through the old one. The
        # transfer goes on with the old one's text from where it was; only once it is done does
        # the next transfer take the newest. Restarting on every newer snapshot could keep a slow
        # server from ever finishing (DECISIONS.md, "A transfer kept through compaction").
        h = Compacting()
        n = compacting_leader(h)
        old, new = snapshot_text(BIG), snapshot_text(NEWER)

        # Each piece names its snapshot by index and last term: the old one is (4, 3), the newer (7, 4).
        def to2() -> list[tuple[int, int, int, str]]:
            return [(m["lastIncludedIndex"], m["lastIncludedTerm"], m["offset"], m["data"]) for to, m in h.sent
                    if to == 2 and m["type"] == "InstallSnapshot"]

        h.sent.clear()
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        self.assertEqual(to2(), [(4, 3, 0, old[:10])])
        reply(n, 2, 10)
        compact(n)
        h.sent.clear()
        n.on_timer("heartbeat")  # at once: the first offset past 0 is already under way
        self.assertEqual(to2(), [(4, 3, 10, old[10:20])])
        h.sent.clear()
        reply(n, 2, 20)
        self.assertEqual(to2(), [(4, 3, 20, old[20:30])])  # the old snapshot, from where it was
        h.sent.clear()
        reply(n, 2, len(old) - 3)
        self.assertEqual(to2(), [(4, 3, len(old) - 3, old[-3:])])
        h.sent.clear()
        reply(n, 2, len(old), match=4)  # installed: the server now needs what comes after index 4
        self.assertEqual(to2(), [(7, 4, 0, new[:10])])  # inside the newer snapshot, so that one, from 0

    def test_a_transfer_keeps_its_snapshot_from_its_first_piece_on(self) -> None:
        # The answer to a first piece names its snapshot, and one about a snapshot since replaced
        # moves nothing: a leader that took one more often than a round trip would never get past the first.
        h = Compacting()
        n = compacting_leader(h)
        old = snapshot_text(BIG)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        compact(n)
        n.on_timer("quorum")  # server 2 has been heard from
        h.sent.clear()
        n.on_timer("heartbeat")
        self.assertEqual(to2(h), [(4, 3, 0, old[:10])])
        h.sent.clear()
        reply(n, 2, 10)
        self.assertEqual(to2(h), [(4, 3, 10, old[10:20])])

    def test_a_first_piece_is_kept_through_nine_silent_checks_and_hearing_from_its_server_starts_the_count_again(self) -> None:
        # The host may hold the piece for the leader's own disk, longer than one check.
        h = Compacting()
        n = compacting_leader(h)

        def following() -> int:
            h.sent.clear()
            n.on_timer("heartbeat")
            return to2(h)[0][0]

        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        compact(n)
        silent(n, 9)
        self.assertEqual(following(), 4)
        # A held answer's copy: contact, about no snapshot.
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 0, "offset": 0, "round": 0})
        silent(n, 9)
        self.assertEqual(following(), 4)
        n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0})
        n.on_timer("quorum")  # the tenth
        self.assertEqual(following(), 7)

    def test_a_server_that_answers_a_first_piece_with_nothing_held_is_sent_the_newest_next(self) -> None:
        # One piece, whole, that it could not read: it is heard from, and its answer moves nothing.
        h = Compacting()
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        compact(n)
        h.sent.clear()
        reply(n, 2, 0)
        self.assertEqual(to2(h), [])  # not at once: that would be a loop
        n.on_timer("heartbeat")
        self.assertEqual(to2(h), [(7, 4, 0, snapshot_text(NEWER)[:10])])

    def test_a_snapshot_sent_whole_and_not_installed_is_followed_by_the_newest(self) -> None:
        h = Compacting()
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        compact(n)
        h.sent.clear()
        reply(n, 2, len(snapshot_text(BIG)))  # all of it held, matchIndex still 0
        self.assertEqual(to2(h), [(7, 4, 0, snapshot_text(NEWER)[:10])])

    def test_a_transfer_under_way_keeps_its_snapshot_though_its_server_goes_silent(self) -> None:
        h = Compacting()
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        reply(n, 2, 10)
        compact(n)
        silent(n)
        h.sent.clear()
        n.on_timer("heartbeat")
        self.assertEqual(to2(h), [(4, 3, 10, snapshot_text(BIG)[10:20])])

    def test_a_server_that_starts_a_snapshot_over_is_sent_the_newest(self) -> None:
        # It lost what it had (a restart). Nothing is lost by switching.
        h = Compacting()
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        reply(n, 2, 10)
        h.sent.clear()
        reply(n, 2, 0)
        self.assertEqual(to2(h), [(4, 3, 0, snapshot_text(BIG)[:10])])  # no newer one: the same again
        reply(n, 2, 10)
        compact(n)
        h.sent.clear()
        reply(n, 2, 0)
        self.assertEqual(to2(h), [(7, 4, 0, snapshot_text(NEWER)[:10])])

    def test_a_first_piece_to_a_server_gone_silent_is_of_the_newest_snapshot(self) -> None:
        # It may be down for long: nothing is lost by switching.
        h = Compacting()
        n = compacting_leader(h)
        new = snapshot_text(NEWER)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        self.assertEqual(n._snapshot_sent[2]["offset"], 0)
        compact(n)
        silent(n)
        h.sent.clear()
        n.on_timer("heartbeat")
        self.assertEqual([(m["lastIncludedIndex"], m["lastIncludedTerm"], m["offset"], m["data"]) for to, m in h.sent
                          if to == 2 and m["type"] == "InstallSnapshot"], [(7, 4, 0, new[:10])])

    def test_a_first_piece_that_comes_is_kept_though_its_server_is_silent(self) -> None:
        # On a slow way it takes longer to come than a server that is up is silent for.
        h = Compacting()
        h.arrived = mock.Mock(return_value=0)  # type: ignore[attr-defined]
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        compact(n)
        for come in range(1, 3 * CATCH_UP_PATIENCE):
            h.arrived.return_value = come  # type: ignore[attr-defined]
            silent(n, 0)
        h.arrived.assert_called_with(2, 0, (4, 0))  # type: ignore[attr-defined]
        silent(n, CATCH_UP_PATIENCE - 2)
        self.assertIn(2, n._snapshot_sent)
        silent(n, 0)
        self.assertNotIn(2, n._snapshot_sent)
        n.on_timer("heartbeat")
        self.assertEqual(n._snapshot_sent[2]["snapshot"]["lastIncludedIndex"], 7)

    def test_less_than_ever_came_is_no_more_of_a_piece(self) -> None:
        h = Compacting()
        h.arrived = mock.Mock(return_value=50)  # type: ignore[attr-defined]
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        silent(n, 1)
        for come in (*range(1, CATCH_UP_PATIENCE - 1), 50):  # sent again after it was cut off, say
            self.assertIn(2, n._snapshot_sent, come)
            h.arrived.return_value = come  # type: ignore[attr-defined]
            silent(n, 0)
        self.assertNotIn(2, n._snapshot_sent)

    def test_what_comes_to_a_server_is_no_word_from_it(self) -> None:
        h = Compacting()
        h.arrived = mock.Mock(return_value=0)  # type: ignore[attr-defined]
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        silent(n, 1)
        h.arrived.return_value = 50  # type: ignore[attr-defined]
        n.on_timer("quorum")  # nobody is heard, though more has come
        self.assertEqual(n.view().role, "follower")

    def test_what_comes_is_not_asked_of_a_later_piece(self) -> None:
        h = Compacting()
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        reply(n, 2, 10)
        h.arrived = mock.Mock(return_value=0)  # type: ignore[attr-defined]
        silent(n)
        self.assertEqual((n._snapshot_sent[2]["offset"], h.arrived.call_count), (10, 0))  # type: ignore[attr-defined]

    def test_two_servers_on_different_snapshots_each_get_their_own_snapshot_s_text(self) -> None:
        # Server 2 is part way through the old snapshot when server 3, a spare being added, starts on
        # the newer one, whose text the leader then caches. Server 2's next piece is still the old text.
        h = Compacting()
        n = compacting_leader(h, [0, 1, 2, 3])
        old = snapshot_text(BIG)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        reply(n, 2, 10)
        compact(n)
        self.assertTrue(n.add_server(3))
        n.on_message(3, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 0, "round": 0})
        self.assertEqual([(m["lastIncludedIndex"], m["offset"], m["data"]) for to, m in h.sent
                          if to == 3 and m["type"] == "InstallSnapshot"], [(7, 0, snapshot_text(NEWER)[:10])])
        h.sent.clear()
        reply(n, 2, 20)
        self.assertEqual([(m["lastIncludedIndex"], m["lastIncludedTerm"], m["offset"], m["data"]) for to, m in h.sent
                          if to == 2 and m["type"] == "InstallSnapshot"], [(4, 3, 20, old[20:30])])
        # Past the newer text's end (56), the old one (96) still has pieces, none of them the last.
        h.sent.clear()
        reply(n, 2, 60)
        self.assertEqual([(m["offset"], m["data"], m["done"]) for to, m in h.sent
                          if to == 2 and m["type"] == "InstallSnapshot"], [(60, old[60:70], False)])

    def test_an_installed_transfer_is_not_resumed_by_a_late_reply_once_the_leader_compacts(self) -> None:
        # A finished transfer kept past its install holds its text, and a late answer to its first
        # piece moves its offset off 0, which keeps it when the server next needs a snapshot: it
        # would be sent the old one, from the middle, after installing it.
        h = Compacting()
        n = compacting_leader(h)
        old = snapshot_text(BIG)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        reply(n, 2, 10)
        reply(n, 2, len(old), match=4)  # installed: the reply a follower sends, matchIndex exactly 4
        reply(n, 2, 10)  # a late, reordered answer to the first piece
        compact(n)  # server 2's answers to the entries are lost
        h.sent.clear()
        n.on_timer("heartbeat")
        n.on_timer("heartbeat")  # stalled: back to matchIndex + 1 = 5, inside the snapshot through 7
        self.assertEqual(to2(h), [(7, 4, 0, snapshot_text(NEWER)[:10])])

    def test_a_transfer_is_dropped_once_entries_reach_exactly_its_snapshot_and_not_before(self) -> None:
        # Server 2 is slow, not behind: its answers come late. Rewound into the snapshot through 7, it
        # is sent that snapshot; then its answers to the entries arrive.
        h = Compacting()
        n = compacting_leader(h)
        fresh = snapshot_text(NEWER)
        compact(n)
        n.on_timer("heartbeat")
        n.on_timer("heartbeat")  # no answer from server 2: rewound to 1, so the snapshot through 7
        self.assertEqual(to2(h)[-1], (7, 4, 0, fresh[:10]))
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 7, "offset": 10, "round": 0})
        h.sent.clear()
        # Its answer for the no-op (index 6) is short of the snapshot: the transfer goes on from 10.
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0, "prevLogIndex": 5})
        self.assertEqual(to2(h), [(7, 4, 10, fresh[10:20])])
        h.sent.clear()
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 7, "offset": 20, "round": 0})
        self.assertEqual(to2(h), [(7, 4, 20, fresh[20:30])])  # and a piece's answer, with match 6, keeps it too
        # Its answer for index 7 is exactly the snapshot: the transfer is done with.
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 7, "round": 0, "prevLogIndex": 6})
        commit_through(n, 10)
        h.sent.clear()
        n.on_timer("heartbeat")
        n.on_timer("heartbeat")  # stalled at 7: back to 8, inside the snapshot through 10, sent from 0
        self.assertEqual(to2(h), [(10, 4, 0, fresh[:10])])

    def test_a_transfer_finished_by_entries_is_dropped_even_after_the_leader_compacts_past_it(self) -> None:
        # The transfer is measured against its own snapshot (7), not the leader's newest (10).
        h = Compacting()
        n = compacting_leader(h)
        fresh = snapshot_text(NEWER)
        compact(n)
        n.on_timer("heartbeat")
        n.on_timer("heartbeat")  # no answer from server 2: rewound to 1, so the snapshot through 7
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 7, "offset": 10, "round": 0})
        commit_through(n, 10)
        h.sent.clear()
        # Server 2's late answer for index 7 ends the transfer; it next needs index 8, inside the
        # snapshot through 10, which it is sent from 0.
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 7, "round": 0, "prevLogIndex": 6})
        self.assertEqual(to2(h), [(10, 4, 0, fresh[:10])])

    def test_a_late_answer_about_an_older_snapshot_from_a_server_that_held_it_already_keeps_the_newer_transfer(self) -> None:
        # Server 2 had committed index 4 when the leader rewound it and sent that snapshot's first
        # piece, so it answered with matchIndex 4 at once; that answer is delayed. The transfer has
        # meanwhile switched to the snapshot through 7, and the answer must not end it: 4 is not its snapshot.
        h = Compacting()
        n = compacting_leader(h)
        fresh = snapshot_text(NEWER)
        n.on_timer("heartbeat")
        n.on_timer("heartbeat")  # no answer from server 2: rewound to 1, so the snapshot through 4
        self.assertEqual(to2(h)[-1][:3], (4, 3, 0))
        compact(n)
        silent(n)
        n.on_timer("heartbeat")  # nothing heard from server 2, so it switches to the snapshot through 7
        self.assertEqual(to2(h)[-1], (7, 4, 0, fresh[:10]))
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 7, "offset": 10, "round": 0})
        h.sent.clear()
        reply(n, 2, 0, match=4)  # the delayed answer about the snapshot through 4
        self.assertEqual(to2(h), [(7, 4, 10, fresh[10:20])])

    def test_a_transfer_installed_after_the_leader_compacts_goes_straight_on_to_the_newer_snapshot(self) -> None:
        # The install's answer ends the old transfer before the next is started, not after: ended
        # after, the new transfer would be the one dropped, and its next piece would wait for a heartbeat.
        h = Compacting()
        n = compacting_leader(h)
        old, fresh = snapshot_text(BIG), snapshot_text(NEWER)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        reply(n, 2, 10)
        compact(n)
        h.sent.clear()
        reply(n, 2, len(old), match=4)  # installed: what comes next is inside the snapshot through 7
        self.assertEqual(to2(h), [(7, 4, 0, fresh[:10])])
        h.sent.clear()
        n.on_message(2, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": 0, "lastIncludedIndex": 7, "offset": 10, "round": 0})
        self.assertEqual(to2(h), [(7, 4, 10, fresh[10:20])])  # the next piece goes at once

    def test_a_piece_names_its_own_snapshot_s_configuration_not_the_newest_one_s(self) -> None:
        # A snapshot through 4 whose configuration is {0,1,2,3}, of five servers. Server 2 is part way
        # through it when the leader removes server 3 (index 7) and compacts there, with {0,1,2}; then
        # server 4, a spare being added, starts on that newer snapshot, so the leader's cached text is
        # now the newer one's. Every piece of the old text still names the old configuration. Named
        # the newest, that would only put a committed configuration on server 2 early, with the wrong
        # index; named from the leader's voters, which take a change as soon as it is appended, it
        # could put one there that never commits (DECISIONS.md, "The configuration a piece names").
        h = Compacting()
        stored = {
            "currentTerm": 3, "votedFor": None, "log": [{"term": 3, "command": "e5"}],
            "snapshot": {"lastIncludedIndex": 4, "lastIncludedTerm": 3, "config": [0, 1, 2, 3], "data": BIG},
        }
        n = RaftNode(0, [0, 1, 2, 3, 4], h, config(snapshot_chunk_size=10, snapshot_threshold=3), stored)
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 4, "voteGranted": True})
        n.on_message(3, {"type": "RequestVoteReply", "term": 4, "voteGranted": True})
        for p in (1, 3):
            n.on_message(p, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0, "prevLogIndex": 5})
        self.assertEqual(n.view().commit_index, 6)
        old = snapshot_text(BIG)

        def pieces(to_: int) -> list[tuple[int, int, list[int]]]:
            return [(m["lastIncludedIndex"], m["offset"], list(m["config"])) for to, m in h.sent
                    if to == to_ and m["type"] == "InstallSnapshot"]

        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0, "prevLogIndex": 5})
        reply(n, 2, 10)
        self.assertIsNotNone(n.change_config([0, 1, 2]))
        n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 7, "round": 0, "prevLogIndex": 6})
        snap = n.snapshot_info()
        assert snap is not None
        self.assertEqual((snap["lastIncludedIndex"], list(snap["config"])), (7, [0, 1, 2]))
        self.assertTrue(n.add_server(4))
        n.on_message(4, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 0, "round": 0, "prevLogIndex": 7})
        self.assertEqual(pieces(4), [(7, 0, [0, 1, 2])])
        for offset in range(20, len(old), 10):
            h.sent.clear()
            reply(n, 2, offset)
            self.assertEqual(pieces(2), [(4, offset, [0, 1, 2, 3])], f"the piece at {offset}")
        h.sent.clear()
        reply(n, 2, len(old), match=4)  # installed: the newer snapshot, with its own configuration
        self.assertEqual(pieces(2), [(7, 0, [0, 1, 2])])

    def test_a_late_reply_about_the_snapshot_a_transfer_left_behind_moves_nothing(self) -> None:
        # The transfer switched to the newer snapshot, with server 2 silent; an answer about the old
        # one's offset 10 must not be taken as progress through the newer one's text.
        h = Compacting()
        n = compacting_leader(h)
        n.on_message(2, {"type": "AppendEntriesReply", "term": 4, "success": False, "matchIndex": 2, "round": 0})
        compact(n)
        silent(n)
        n.on_timer("heartbeat")  # switches: the newest from 0
        h.sent.clear()
        reply(n, 2, 10)  # lastIncludedIndex 4: the snapshot this transfer no longer sends

        def to2() -> list[tuple[int, int, int, str]]:
            return [(m["lastIncludedIndex"], m["lastIncludedTerm"], m["offset"], m["data"]) for to, m in h.sent
                    if to == 2 and m["type"] == "InstallSnapshot"]

        self.assertEqual(to2(), [])
        self.assertEqual(n._snapshot_sent[2]["offset"], 0)
        n.on_timer("heartbeat")
        self.assertEqual(to2(), [(7, 4, 0, snapshot_text(NEWER)[:10])])

    def test_a_snapshot_whose_text_is_a_whole_number_of_pieces_is_done_on_its_last_piece(self) -> None:
        data = {"k": "v" * 12}
        self.assertEqual(len(snapshot_text(data)), 20)
        h = Recorder()
        snap = {"lastIncludedIndex": 5, "lastIncludedTerm": 1, "config": [0, 1, 2], "data": data}
        n = RaftNode(0, [0, 1, 2], h, config(snapshot_chunk_size=10), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snap})
        n.start()
        n.on_timer("election")
        n.on_message(1, {"type": "RequestVoteReply", "term": 2, "voteGranted": True})
        h.sent.clear()
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": False, "matchIndex": 0, "round": 0, "prevLogIndex": 5})
        n.on_message(1, {"type": "InstallSnapshotReply", "term": 2, "lastIncludedIndex": 5, "round": 0, "offset": 10, "matchIndex": 0})
        self.assertEqual([(m["offset"], len(m["data"]), m["done"]) for to, m in h.sent
                          if to == 1 and m["type"] == "InstallSnapshot"], [(0, 10, False), (10, 10, True)])

    def test_snapshot_chunk_size_must_be_a_positive_integer(self) -> None:
        for bad in (0, -1, 1.5, float("nan"), True, 2**53):
            with self.assertRaises(ValueError, msg=repr(bad)):
                RaftNode(0, [0], Recorder(), config(snapshot_chunk_size=bad))


class Clocked(Recorder):
    """A host with a clock, in milliseconds, whose timers fire when due (run_to)."""

    def __init__(self) -> None:
        super().__init__()
        self.t = 0.0
        self.due: dict[str, float] = {}

    def now(self) -> float:
        return self.t

    def set_timer(self, kind: str, ms: int) -> None:
        super().set_timer(kind, ms)
        self.due[kind] = self.t + ms

    def run_to(self, n: RaftNode, t: float) -> None:
        """Fire the catch-up timer each time it falls due, up to time t."""
        while self.due.get("catchUp", float("inf")) <= t:
            self.t = self.due.pop("catchUp")
            n.on_timer("catchUp")
        self.t = t


def snapshot_leader(h: Recorder, cluster: Optional[list[int]] = None) -> RaftNode:
    """Node 0 leading voters {0,1,2} in term 4 from a snapshot through index 4; its no-op (index 6) committed."""
    stored = {
        "currentTerm": 3, "votedFor": None, "log": [{"term": 3, "command": "e5"}],
        "snapshot": {"lastIncludedIndex": 4, "lastIncludedTerm": 3, "config": [0, 1, 2], "data": BIG},
    }
    n = RaftNode(0, cluster or [0, 1, 2], h, config(snapshot_chunk_size=10, initial_voters=[0, 1, 2]), stored)
    n.start()
    n.on_timer("election")
    n.on_message(1, {"type": "RequestVoteReply", "term": 4, "voteGranted": True})
    n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0})
    assert n.view().commit_index == 6
    return n


NEWER = {"kv": [["c", "a newer snapshot, longer than one piece"]]}


class Compacting(Recorder):
    """A host whose state machine, snapshotted, is NEWER."""

    def snapshot(self) -> Any:
        return NEWER


def compacting_leader(h: Recorder, cluster: Optional[list[int]] = None) -> RaftNode:
    """As snapshot_leader, but taking a snapshot every three entries applied: the next commit (index 7) takes one."""
    stored = {
        "currentTerm": 3, "votedFor": None, "log": [{"term": 3, "command": "e5"}],
        "snapshot": {"lastIncludedIndex": 4, "lastIncludedTerm": 3, "config": [0, 1, 2], "data": BIG},
    }
    n = RaftNode(0, cluster or [0, 1, 2], h, config(snapshot_chunk_size=10, snapshot_threshold=3, initial_voters=[0, 1, 2]), stored)
    n.start()
    n.on_timer("election")
    n.on_message(1, {"type": "RequestVoteReply", "term": 4, "voteGranted": True})
    n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0})
    snap = n.snapshot_info()
    assert n.view().commit_index == 6 and snap is not None and snap["lastIncludedIndex"] == 4
    return n


def silent(n: RaftNode, checks: int = CATCH_UP_PATIENCE) -> None:
    """Quorum checks that hear from server 1 and not from server 2, after one that clears what was heard."""
    for _ in range(checks + 1):
        n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 6, "round": 0})
        n.on_timer("quorum")
    assert n.view().role == "leader"


def compact(n: RaftNode) -> None:
    """Commit one more entry (index 7) through server 1, which makes the leader take a snapshot there."""
    n.propose("e7")
    n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": 7, "round": 0})
    snap = n.snapshot_info()
    assert snap is not None and snap["lastIncludedIndex"] == 7 and snap["data"] == NEWER


def commit_through(n: RaftNode, index: int) -> None:
    """Commit through `index` by server 1, which makes the leader take a snapshot there."""
    while n.view().last_log_index < index:
        n.propose(f"e{n.view().last_log_index + 1}")
    n.on_message(1, {"type": "AppendEntriesReply", "term": 4, "success": True, "matchIndex": index, "round": 0,
                     "prevLogIndex": index - 1})
    snap = n.snapshot_info()
    assert snap is not None and snap["lastIncludedIndex"] == index


def to2(h: Recorder) -> list[tuple[int, int, int, str]]:
    """Each piece to server 2, naming its snapshot by index and last term."""
    return [(m["lastIncludedIndex"], m["lastIncludedTerm"], m["offset"], m["data"]) for to, m in h.sent
            if to == 2 and m["type"] == "InstallSnapshot"]


def reply(n: RaftNode, frm: int, offset: int, match: int = 0) -> None:
    n.on_message(frm, {"type": "InstallSnapshotReply", "term": 4, "matchIndex": match, "lastIncludedIndex": 4,
                       "offset": offset, "round": 0})


if __name__ == "__main__":
    unittest.main()
