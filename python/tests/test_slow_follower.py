"""A server that applies more slowly than the others (DECISIONS.md, "A server that is far behind does not lead for long"): each says how
long it has to apply, one that is elected far behind has another lead, and none that is far behind is asked to."""

import asyncio
import dataclasses
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv.errors import ChangeRefused
from raft_kv.metrics import collect
from raft_kv.server import APPLY_COSTS, FAR_BEHIND, Server
from raft_kv.wire import check_message

from .test_events import keep
from .test_tls import WithServers
from .test_transport import until

REPLY = {"type": "AppendEntriesReply", "term": 1, "success": True, "matchIndex": 1, "round": 0}


class WireTest(unittest.TestCase):
    def test_an_answer_may_say_how_far_behind_its_sender_is(self) -> None:
        for good in (0, 1, 2.5, 2**53 - 1):
            check_message(2, {**REPLY, "behind": good})
        for bad in (-1, float("nan"), float("inf"), "1", None, True, [1]):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "bad behind"):
                check_message(2, {**REPLY, "behind": bad})
        with self.assertRaisesRegex(ValueError, "unknown field"):
            check_message(2, {"type": "RequestVoteReply", "term": 1, "voteGranted": True, "behind": 1})


class SlowTest(WithServers):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.log = keep(self)

    def others(self, lead: Server) -> list[Server]:
        return [s for s in self.servers.values() if s is not lead]

    def stick(self, s: Server, cost: float = 1.0) -> None:
        """From now on it applies nothing, and reckons with `cost` seconds for each entry."""
        s._apply_pause = lambda: True  # type: ignore[method-assign]
        s._apply_cost = cost

    def free(self, s: Server) -> None:
        del s._apply_pause

    def holds(self, s: Server) -> Any:
        return s.sessions.app.query("a")  # type: ignore[attr-defined]

    async def elect(self, s: Server, but: Server) -> None:
        """The leader stops, and s is elected in its place, as `but` does not stand."""
        real = but._set_timer
        but._set_timer = lambda kind, ms: real(kind, 60_000 if kind == "election" else ms)  # type: ignore[method-assign]
        but._set_timer("election", 1)
        old = next(x for x in self.servers.values() if x is not s and x is not but)
        await old.stop()
        await until(lambda: s.elections_won == 1, 10)

    async def test_one_that_is_elected_far_behind_has_the_other_lead_and_writes_go_on(self) -> None:
        lead = await self.cluster(3)
        slow, other = self.others(lead)
        self.stick(slow)
        for i in range(20):
            await lead.propose({"k": "a", "v": i})
        await until(lambda: slow._node().apply_pending() >= 20 and other._node().apply_pending() == 0)
        await self.elect(slow, other)
        await until(lambda: other.view().role == "leader", 5)
        self.assertGreaterEqual(slow._node().apply_pending(), 20)
        await asyncio.wait_for(other.propose({"k": "a", "v": 99}), 5)
        said, = self.log.of("gives_way")
        self.assertEqual((said["server"], said["peer"], said["level"]), (slow.id, other.id, "WARNING"))
        self.assertGreaterEqual(said["seconds"], 19)
        self.free(slow)
        slow._enqueue(lambda: None)
        await until(lambda: self.holds(slow) == 99)

    async def test_one_that_leads_with_nobody_better_goes_on(self) -> None:
        lead = await self.cluster(3)
        slow, other = self.others(lead)
        self.stick(slow)
        self.stick(other)
        for i in range(5):
            await lead.propose({"k": "a", "v": i})
        await until(lambda: all(s._node().apply_pending() >= 5 for s in (slow, other)))
        await self.elect(slow, other)
        await asyncio.sleep(0.5)
        self.assertEqual((slow.view().role, self.log.of("gives_way")), ("leader", []))
        self.free(slow)
        self.free(other)
        await asyncio.wait_for(slow.propose({"k": "a", "v": 9}), 5)
        self.assertEqual(self.holds(slow), 9)

    async def test_when_it_gives_way(self) -> None:
        lead = await self.cluster(3)
        two, three = (s.id for s in self.others(lead))
        node, view = lead._node(), dataclasses.replace(lead.view(), transfer_target=None, last_log_index=50, last_applied=10)
        beat, retry = lead.config.heartbeat_interval_ms / 1000, 2 * lead.config.election_timeout_max_ms / 1000
        self.assertLess(retry, 3.0)
        ripe = 2 * beat + 0.001

        def asked(after: float = ripe, behind: float = 10.0, peers: Optional[dict[int, float]] = None, again: float = 0.0, elected: int = 50, **v: Any) -> Optional[int]:
            now = 1000.0
            lead._elected_at, lead._asks_again, lead._asks_after = (elected, now - after), now + again, retry
            with mock.patch.object(lead, "now", return_value=now), mock.patch.object(node, "view", return_value=dataclasses.replace(view, **v)), \
                    mock.patch.object(lead, "behind_seconds", return_value=behind), mock.patch.object(lead, "_peers_behind", {two: 0.0} if peers is None else peers), \
                    mock.patch.object(lead, "heard_at", {two: now, three: now}), mock.patch.object(node, "progress", return_value={two: 5, three: 6}), \
                    mock.patch.object(node, "transfer_leadership", return_value=True) as transfer:
                lead._give_way()
            if not transfer.called:
                return None
            self.assertEqual((lead._asks_again, lead._asks_after), (now + retry, 2 * retry))
            to: int = transfer.call_args.args[0]
            return to

        self.assertEqual(asked(), two)
        self.assertEqual(asked(peers={two: 0.0, three: 0.0}), three)  # it holds more
        self.assertEqual(asked(peers={two: 5.0, three: 5.1}), two)  # half as much, and not more
        refused: tuple[dict[str, Any], ...] = (dict(after=2 * beat - 0.001), dict(behind=2.99), dict(peers={}), dict(peers={two: 5.1}), dict(again=0.01), dict(last_applied=50), dict(elected=10),
                   dict(transfer_target=two), dict(role="follower"), dict(behind=5.0, peers={two: 2.01}),
                                               dict(behind=1.3, peers={two: 0.2}), dict(behind=2.9, peers={two: 2.0}))  # alike servers under load
        for no in refused:
            with self.subTest(no=no):
                self.assertIsNone(asked(**no))
        self.assertEqual(asked(behind=3.0), two)
        self.assertEqual(asked(behind=5.0, peers={two: 2.0}), two)  # far less, too
        with mock.patch.object(lead, "heard_at", {two: 1000.0, three: 990.0}), mock.patch.object(lead._node(), "progress", return_value={two: 5, three: 6}):
            self.assertEqual(lead._successor({two, three}), two)  # though the other said that it has little
        with mock.patch.object(lead.config, "election_timeout_max_ms", 2000):  # two elections, if longer
            self.assertIsNone(asked(behind=3.9))
            self.assertEqual(asked(behind=4.0), two)
        self.assertEqual(asked(last_applied=49), two)

    async def test_when_it_was_elected_is_noted_afresh_each_time(self) -> None:
        lead = await self.cluster(3)
        await until(lambda: lead._elected_at is not None)
        noted = lead._elected_at
        assert noted is not None
        self.assertEqual(lead._asks_after, (2 * lead.config.election_timeout_max_ms / 1000))
        await lead.propose({"k": "a", "v": 1})
        self.assertEqual(lead._elected_at, noted)
        for s in self.others(lead):
            self.assertIsNone(s._elected_at)
        new = self.others(lead)[0]
        new._peers_behind[99] = 50.0  # said when it led before
        new._asks_again = new._asks_after = 1e9
        last = lead.view().last_log_index
        lead._node().transfer_leadership(new.id)
        await until(lambda: lead.view().role != "leader" and lead._elected_at is None)
        await until(lambda: new._elected_at is not None)
        self.assertEqual((new._elected_at or (0, 0))[0], last + 1)  # and its own first
        self.assertNotIn(99, new._peers_behind)
        self.assertEqual((new._asks_again, new._asks_after), (0.0, 2 * new.config.election_timeout_max_ms / 1000))
        self.assertEqual(self.log.of("gives_way"), [])

    async def test_one_that_could_not_be_asked_is_asked_again_at_once(self) -> None:
        lead = await self.cluster(3)
        two, _ = (s.id for s in self.others(lead))
        lead._elected_at = (10**6, 0.0)
        lead._asks_again, after = 0.0, lead._asks_after
        with mock.patch.object(lead, "behind_seconds", return_value=10.0), mock.patch.object(lead, "_successor", return_value=two) as who, \
                mock.patch.object(lead._node(), "transfer_leadership", return_value=False):
            lead._give_way()
            lead._give_way()
            self.assertGreaterEqual(who.call_count, 2)
        self.assertEqual((lead._asks_again, lead._asks_after, self.log.of("gives_way")), (0.0, after, []))

    async def test_how_long_it_has_to_apply_is_reckoned_from_the_last_entries(self) -> None:
        self.assertEqual((APPLY_COSTS, FAR_BEHIND), (32, 3.0))
        lead = await self.cluster(1)
        self.assertGreater(lead._apply_cost or 0, 0)
        node = lead._node()
        entry = {"term": lead.view().term, "command": {"k": "a", "v": 1}}
        clock = 0.0

        def apply(cmd: Any) -> Any:
            nonlocal clock
            clock += took
            return mock.Mock(error=None, result=None)

        lead._apply_cost = None
        with mock.patch.object(lead.sessions, "apply", side_effect=apply), mock.patch("raft_kv.server.time.perf_counter", side_effect=lambda: clock):
            for took, want in ((0.5, 0.5), (0.5 + APPLY_COSTS * 0.1, 0.6), (0.6, 0.6), (0.6 - APPLY_COSTS * 0.01, 0.59)):
                lead._apply(10**6, entry)
                self.assertAlmostEqual(lead._apply_cost or 0, want)
        with mock.patch.object(node, "apply_pending", return_value=7):
            lead._apply_cost = 0.5
            self.assertEqual(lead.behind_seconds(), 3.5)
            self.assertEqual({m.name: m.samples[0][1] for m in collect(lead) if m.name == "raft_apply_behind_seconds"}, {"raft_apply_behind_seconds": 3.5})
            lead._apply_cost = None
            self.assertEqual(lead.behind_seconds(), 0.0)
        with mock.patch.object(lead, "node", None):
            self.assertEqual(lead.behind_seconds(), 0.0)

    async def test_each_says_it_to_the_leader_and_to_nobody_who_does_not_take_it(self) -> None:
        lead = await self.cluster(3)
        two, three = self.others(lead)
        self.stick(two, 0.25)
        for i in range(4):
            await lead.propose({"k": "a", "v": i})
        await until(lambda: lead._peers_behind.get(two.id) == two.behind_seconds() >= 1.0 and lead._peers_behind.get(three.id) == 0.0)
        sent: list[Any] = []
        with mock.patch.object(two.transport, "send", side_effect=lambda to, m: sent.append(m)):
            two._tell(lead.id, REPLY)
            two._tell(lead.id, {"type": "RequestVoteReply", "term": 1, "voteGranted": False})
            two._tell(lead.id, {**REPLY, "success": False})
            self.assertIn("behind", sent.pop())
            with mock.patch.object(two.transport, "hears", return_value=False):  # what runs there now has not said that it takes it
                two._tell(lead.id, REPLY)
            for takes in (["addresses", "origin"], None, "behind", 5):
                two._takes_behind.add(lead.id)
                two._peers_behind[lead.id] = 1.0
                self.assertIsNone(await two._check_hello(lead.id, {"raft": 1, "from": lead.id, "takes": takes}))
                self.assertNotIn(lead.id, two._peers_behind)
                two._tell(lead.id, REPLY)
            self.assertIsNone(await two._check_hello(lead.id, {"raft": 1, "from": lead.id, "takes": ["behind"]}))
            two._tell(lead.id, REPLY)
        self.assertEqual([m.get("behind") for m in sent], [round(two.behind_seconds() * 1000), None, None, None, None, None, None, round(two.behind_seconds() * 1000)])
        self.assertNotIn("behind", REPLY)
        self.assertIn("behind", two.transport.takes)

    async def test_nobody_is_asked_to_lead_who_is_far_behind(self) -> None:
        lead = await self.cluster(3)
        two, three = (s.id for s in self.others(lead))
        now = lead.now()
        with mock.patch.object(lead, "heard_at", {two: now, three: now}), mock.patch.object(lead._node(), "progress", return_value={two: 9, three: 6}), \
                mock.patch.object(lead.transport, "hears", return_value=True):
            for peers, mine, want in (({two: 9.0}, 0.0, three), ({two: 9.0, three: 9.0}, 0.0, None), ({two: 3.0}, 0.0, two), ({two: 3.01}, 0.0, three), ({two: 9.0}, 6.0, two), ({two: 9.0}, 5.9, three), ({two: 1.3}, 0.2, two), ({}, 0.0, two)):
                with self.subTest(peers=peers, mine=mine), mock.patch.object(lead, "_peers_behind", peers), mock.patch.object(lead, "behind_seconds", return_value=mine):
                    self.assertEqual(lead._successor(), want)
            with mock.patch.object(lead, "_peers_behind", {two: 50.0}), mock.patch.object(lead.transport, "hears", return_value=False):
                self.assertIsNone(lead._lags(two))  # it is gone, and what it said is of before
        with mock.patch.object(lead.config, "election_timeout_max_ms", 2000), mock.patch.object(lead, "_peers_behind", {two: 4.0, three: 4.01}), \
                mock.patch.object(lead.transport, "hears", return_value=True):
            self.assertEqual((lead._lags(two), lead._lags(three)), (None, 4.01))

    async def test_a_transfer_to_one_that_is_far_behind_is_refused_and_says_why(self) -> None:
        lead = await self.cluster(3, admins="anyone")
        slow, other = self.others(lead)
        self.stick(slow, 10.04)
        for i in range(4):
            await lead.propose({"k": "a", "v": i})
        await until(lambda: lead._peers_behind.get(slow.id, 0) >= 40)
        self.assertFalse(await lead.transfer_leadership(slow.id))
        with self.assertRaisesRegex(ChangeRefused, f"server {slow.id} is behind: it has commands to apply for about 50.2 s, and as the leader it would answer none before that"):
            await lead._admin(None, "transfer", slow.id, 5.0)
        self.assertEqual(lead.view().role, "leader")
        self.free(slow)
        slow._enqueue(lambda: None)
        await until(lambda: lead._peers_behind.get(slow.id) == 0.0)
        self.assertTrue(await lead.transfer_leadership(slow.id))
        await until(lambda: slow.view().role == "leader")


if __name__ == "__main__":
    unittest.main()
