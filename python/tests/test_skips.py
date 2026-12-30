"""A server that is far behind takes the leader's snapshot, though it holds the entries (DECISIONS.md, "A server that is far behind takes a
snapshot"). What the node does is in test/skips.test.ts and its recording; here is when a server asks, and when a leader offers."""

import asyncio
import dataclasses
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv.server import OFFER_EVERY, SKIP_FROM, SKIP_RESTORES, Server
from raft_kv.wire import check_message

from .test_slow_follower import REPLY, SlowTest as Slow
from .test_transport import until

PIECE = {"type": "InstallSnapshot", "term": 1, "leaderId": 2, "lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1, 2], "offset": 0, "data": "", "done": True, "round": 0}


class WireTest(unittest.TestCase):
    def test_an_answer_may_say_how_far_its_sender_has_applied_and_a_piece_that_it_is_offered(self) -> None:
        check_message(2, {**REPLY, "applied": 0})
        check_message(2, {**PIECE, "skip": True})
        for bad in (-1, 1.5, "1", None, True):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "bad applied"):
                check_message(2, {**REPLY, "applied": bad})
        for bad in (1, None, "yes"):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "bad skip"):
                check_message(2, {**PIECE, "skip": bad})


class SkipTest(Slow):
    async def behind(self, n: int = 20, cost: float = 1.0) -> tuple[Server, Server]:
        """A leader, and a server that holds n entries more than it has applied, and applies none."""
        lead = await self.cluster(3)
        slow = self.others(lead)[0]
        self.stick(slow, cost)
        for i in range(n):
            await lead.propose({"k": "a", "v": i})
        await until(lambda: slow._node().apply_pending() >= n)
        return lead, slow

    def snap(self, s: Server) -> None:
        def take() -> None:
            s._node().take_snapshot()

        s._enqueue(take)

    async def test_it_goes_on_from_the_leader_s_snapshot_and_drops_what_that_covers(self) -> None:
        lead, slow = await self.behind()
        node = slow._node()
        first = node.view().last_applied
        for s in self.servers.values():
            s._node()._config.snapshot_chunk_size = 20  # many pieces
        await asyncio.sleep(0.3)
        self.assertEqual((node.view().last_applied, len(node.log_entries())), (first, node.view().last_log_index))
        self.snap(lead)
        await until(lambda: node.view().last_applied > first)
        index = lead.view().snapshot_index
        self.assertEqual((node.view().snapshot_index, node.view().last_applied), (index, index))
        self.assertLessEqual(len(node.log_entries()), 1)
        self.assertEqual(self.holds(slow), 19)
        offer = self.log.of("snapshot_offered")[0]
        self.assertEqual((offer["server"], offer["peer"], offer["index"], offer["applied"], offer["level"]), (lead.id, slow.id, index, first, "INFO"))
        self.assertEqual([m["server"] for m in self.log.of("snapshot_received")], [slow.id])
        self.assertEqual(self.log.of("snapshot_sending"), [])  # that is of one that lacks entries
        # It is one of the cluster as before, and is offered nothing more.
        self.free(slow)
        await lead.propose({"k": "a", "v": 99})
        await until(lambda: self.holds(slow) == 99)
        await until(lambda: lead._skippers == {})
        self.assertEqual(lead._node()._snapshot_sent, {})

    async def test_an_answer_sent_before_the_disk_is_done_does_not_end_an_offer(self) -> None:
        lead, slow = await self.behind()
        with mock.patch.object(lead, "_offer_snapshots"):
            self.snap(lead)
            await until(lambda: lead.view().snapshot_index > 0)
            node = lead._node()
            node._config.snapshot_chunk_size = 20
            with mock.patch.object(lead.transport, "send"):
                self.assertEqual(node.offer_snapshot(slow.id), lead.view().snapshot_index)
                # Such an answer names no snapshot, and says what its sender holds: all that the snapshot covers, here.
                lead._on_message(slow.id, {"type": "InstallSnapshotReply", "term": lead.view().term, "matchIndex": lead.view().last_log_index,
                                           "lastIncludedIndex": 0, "offset": 0, "round": 0})
                await asyncio.sleep(0.05)
            self.assertIn(slow.id, node._snapshot_sent)

    async def test_when_it_would_rather_have_a_snapshot(self) -> None:
        s = await self.cluster(1)
        self.assertEqual((SKIP_FROM, SKIP_RESTORES), (10.0, 4))
        for behind, took, want in ((10.0, 0.0, False), (10.1, 0.0, True), (10.1, 2.5, True), (10.1, 2.6, False), (40.0, 10.0, False), (40.1, 10.0, True), (0.0, 0.0, False)):
            with self.subTest(behind=behind, took=took), mock.patch.object(s, "behind_seconds", return_value=behind), mock.patch.object(s, "_restore_took", took):
                self.assertEqual(s._would_skip(), want)

    async def test_what_a_restore_takes_is_noted(self) -> None:
        s = await self.cluster(1)
        self.snap(s)
        await until(lambda: s.view().snapshot_index > 0)
        snap: Any = {**s._node()._snapshot, "data": s.sessions.snapshot()}  # type: ignore[dict-item]
        self.assertEqual(s._restore_took, 0.0)
        with mock.patch("raft_kv.server.time.perf_counter", side_effect=[5.0, 8.5]):
            s._restore(snap)
        self.assertEqual(s._restore_took, 3.5)

    async def test_it_asks_its_leader_and_nobody_who_does_not_take_it(self) -> None:
        lead, slow = await self.behind(4, 5.0)
        await until(lambda: lead._skippers == {slow.id: slow.view().last_applied})
        sent: list[Any] = []
        with mock.patch.object(slow.transport, "send", side_effect=lambda to, m: sent.append(m)), \
                mock.patch.object(slow, "view", return_value=dataclasses.replace(slow.view(), last_applied=3, snapshot_index=2)):
            slow._tell(lead.id, REPLY)
            with mock.patch.object(slow, "_would_skip", return_value=False):
                slow._tell(lead.id, REPLY)
            at = 3
            for takes in (["addresses", "origin", "behind"], ["applied", "behind"]):
                slow._skippers[lead.id] = 1
                self.assertIsNone(await slow._check_hello(lead.id, {"raft": 1, "from": lead.id, "takes": takes}))
                self.assertEqual(lead.id in slow._skippers, "applied" in takes)
                slow._tell(lead.id, REPLY)
        self.assertEqual([m.get("applied") for m in sent], [at, None, None, at])
        self.assertTrue(all("behind" in m for m in sent))
        self.assertNotIn("applied", REPLY)
        self.assertIn("applied", slow.transport.takes)
        # Once it is not so far behind it no longer asks, and that is heard. An answer about something else says nothing of it.
        lead._on_message(slow.id, {"type": "RequestVoteReply", "term": 0, "voteGranted": False})
        self.assertIn(slow.id, lead._skippers)
        lead._on_message(slow.id, {**REPLY, "term": 0})
        self.assertNotIn(slow.id, lead._skippers)

    async def test_when_a_leader_offers_its_snapshot(self) -> None:
        lead = await self.cluster(3)
        real, node = lead._node().view(), lead._node()
        to, other = (s.id for s in self.others(lead))

        def asked(applied: Optional[int] = 100, snapshot: int = 160, commit: int = 200, now: float = 50.0, again: Optional[float] = None,
                  hears: bool = True, takes: int = 160, role: Any = "leader", ago: Optional[float] = 0.0) -> tuple[list[int], list[int], dict[int, float]]:
            """Whom it offers one, from whom it withdraws one, and when they are offered one again."""
            lead._skippers = {} if applied is None else {to: applied}
            lead._offer_again = {} if again is None else {to: again}
            heard = {to: now} if ago is None else {to: now, other: now - ago}
            view: Any = dataclasses.replace(real, snapshot_index=snapshot, commit_index=commit, role=role)
            with mock.patch.object(node, "view", return_value=view), mock.patch.object(lead, "now", return_value=now), mock.patch.object(lead, "heard_at", heard), \
                    mock.patch.object(lead.transport, "hears", return_value=hears), mock.patch.object(node, "offer_snapshot", return_value=takes) as offer, \
                    mock.patch.object(node, "withdraw_offer") as withdraw:
                lead._offer_snapshots()
            return [c.args[0] for c in offer.mock_calls], [c.args[0] for c in withdraw.mock_calls], lead._offer_again

        yes: Any = ([to], [], {to: 50.0 + OFFER_EVERY})
        no: Any = ([], [], {})
        self.assertEqual(OFFER_EVERY, 10.0)
        self.assertEqual(asked(), yes)
        self.assertEqual(asked(snapshot=150), yes)  # half of it
        self.assertEqual(asked(snapshot=149), no)
        self.assertEqual(asked(snapshot=0), no)
        self.assertEqual(asked(applied=None), no)
        self.assertEqual(asked(hears=False), no)
        self.assertEqual(asked(again=50.1), ([], [], {to: 50.1}))
        self.assertEqual(asked(again=50.0), yes)
        self.assertEqual(asked(takes=0), ([to], [], {}))  # the node knows better, and is asked again at once
        # A leader that needs this one for its majority sends it no piece, nor any more of one.
        window = lead.config.election_timeout_min_ms / 1000
        self.assertEqual(asked(ago=window / 2), yes)
        self.assertEqual(asked(ago=window), ([], [to], {}))
        self.assertEqual(asked(ago=None), ([], [to], {}))
        self.assertEqual(asked(role="follower"), no)
        self.assertEqual(lead._skippers, {})  # said to the leader that it was

    async def test_a_majority_without_the_one_that_is_offered(self) -> None:
        lead = await self.cluster(3)
        node, real = lead._node(), lead._node().view()
        for voters, heard, want in (([1, 2, 3, 4, 5], [2, 3, 4], [2, 3, 4]), ([1, 2, 3, 4, 5], [2, 3], []), ([1, 2, 3, 4], [2, 3], []), ([1, 2, 3, 4], [2, 3, 4], [2, 3, 4]),
                                    ([1, 3], [2, 3], [2]), ([2, 3], [2, 3, 4], [4]), ([1], [2], [2])):  # one that is no voter is none that a leader needs
            view: Any = dataclasses.replace(real, snapshot_index=160, commit_index=200, voters=tuple(voters))
            lead._skippers, lead._offer_again = {i: 100 for i in heard}, {}
            with self.subTest(voters=voters, heard=heard), mock.patch.object(node, "view", return_value=view), mock.patch.object(lead, "id", 1), \
                    mock.patch.object(lead, "heard_at", {i: 50.0 for i in heard}), mock.patch.object(lead, "now", return_value=50.0), \
                    mock.patch.object(lead.transport, "hears", return_value=True), mock.patch.object(node, "offer_snapshot", return_value=160) as offer:
                lead._offer_snapshots()
                self.assertEqual([c.args[0] for c in offer.mock_calls], want)

    async def test_each_that_is_offered_one_is_logged_and_each_snapshot_once(self) -> None:
        lead = await self.cluster(3)
        node, real = lead._node(), lead._node().view()
        two, three = (s.id for s in self.others(lead))
        view: Any = dataclasses.replace(real, snapshot_index=160, commit_index=200)
        with mock.patch.object(node, "view", return_value=view), mock.patch.object(lead.transport, "hears", return_value=True), \
                mock.patch.object(node, "offer_snapshot", return_value=155), mock.patch.object(lead, "heard_at", {two: lead.now() + 60, three: lead.now() + 60}):
            for _ in range(2):  # the second is a piece again
                lead._skippers, lead._offer_again = {two: 100, three: 101}, {}
                lead._offer_snapshots()
            lead._skippers = {}
        self.assertLessEqual({f"offer {two}", f"offer {three}"}, set(lead._events._rooms))  # each has its own room for lines of the kind
        self.assertEqual([(m["peer"], m["index"], m["applied"]) for m in self.log.of("snapshot_offered")], [(two, 155, 100), (three, 155, 101)])

    async def test_an_offer_ends_when_it_is_asked_for_no_more(self) -> None:
        lead, slow = await self.behind()
        lead._node()._config.snapshot_chunk_size = 20
        with mock.patch.object(slow.transport, "send", side_effect=lambda to, m, real=slow.transport.send: None if m["type"] == "InstallSnapshotReply" else real(to, m)):
            self.snap(lead)
            await until(lambda: slow.id in lead._node()._snapshot_sent)
            await asyncio.sleep(0.2)
            self.assertIn(slow.id, lead._node()._snapshot_sent)
            self.free(slow)
            slow._enqueue(lambda: None)
            await until(lambda: slow.id not in lead._node()._snapshot_sent)
        self.assertNotIn(slow.id, lead._skippers)

    async def test_with_a_server_down_the_slow_one_is_sent_none(self) -> None:
        lead, slow = await self.behind()
        other = next(s for s in self.others(lead) if s is not slow)
        await other.stop()
        await lead.propose({"k": "a", "v": 20})
        term = lead.view().term
        await asyncio.sleep(lead.config.election_timeout_min_ms / 1000 + 0.05)  # until then it may be there
        self.snap(lead)
        await until(lambda: lead.view().snapshot_index > 0)
        await until(lambda: lead._skippers != {})
        await asyncio.sleep(0.5)
        self.assertEqual((self.log.of("snapshot_offered"), slow.view().snapshot_index, lead.view().term), ([], 0, term))


for name in [n for n in dir(Slow) if n.startswith("test_")]:
    setattr(SkipTest, name, None)  # they run where they are
del Slow, name


if __name__ == "__main__":
    unittest.main()
