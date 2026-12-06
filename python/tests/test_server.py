"""raft_kv.server: clusters of real servers on localhost, in one process, over TCP and real files."""

import asyncio
from collections import deque
import logging
import os
import random
import shutil
import tempfile
import unittest
from typing import Any, Optional

from raft_kv import RaftConfig
from raft_kv.server import INBOX_MAX, NotLeader, OutcomeUnknown, ProposalLost, ReadAborted, Server, ServerStopped
from raft_kv.transport import Transport, encode
from raft_kv.types import snapshot_text

from .test_transport import free_ports, until

logging.getLogger("raft_kv.server").setLevel(logging.CRITICAL)


class KV:
    """A test state machine: set returns the previous value; "fail" raises without changing anything."""

    def __init__(self) -> None:
        self.d: dict[str, Any] = {}
        self.applied = 0

    def apply(self, c: Any) -> Any:
        if c.get("op") == "fail":
            raise KeyError("asked to fail")
        self.applied += 1
        old = self.d.get(c["k"])
        self.d[c["k"]] = c["v"]
        return old

    def snapshot(self) -> Any:
        return {"d": self.d, "applied": self.applied}

    def restore(self, data: Any) -> None:
        self.d = dict(data["d"])
        self.applied = data["applied"]


class Cluster:
    def __init__(self, ids: list[int], root: str, transport: Optional[dict[str, Any]] = None, **config: Any) -> None:
        self.ids = ids
        self.root = root
        self.transport = {"backoff_max": 0.05, **(transport or {})}
        self.config = config
        self.addrs = {i: ("127.0.0.1", p) for i, p in zip(ids, free_ports(len(ids)))}
        self.servers: dict[int, Server] = {}

    async def start(self, i: int) -> Server:
        cfg = RaftConfig(random=random.random, batch=True, **self.config)
        s = Server(i, self.addrs, os.path.join(self.root, str(i)), KV(), cfg, sync_mode="fsync", transport_options=self.transport)
        await s.start()
        self.servers[i] = s
        return s

    async def stop(self, i: int) -> None:
        await self.servers.pop(i).stop()

    async def leader(self, timeout: float = 5.0) -> Server:
        found: list[Server] = []

        def one() -> bool:
            ls = [s for s in self.servers.values() if s.running and s.view().role == "leader"]
            # The leader of the highest term, so a deposed leader that has not heard yet is skipped.
            if ls:
                found[:] = [max(ls, key=lambda s: s.view().term)]
            return bool(ls)

        await until(one, timeout)
        return found[0]

    async def propose(self, cmd: Any, attempts: int = 50, timeout: float = 1.0) -> Any:
        """Through whichever server leads, retrying while there is none."""
        for _ in range(attempts):
            try:
                return await (await self.leader()).propose(cmd, timeout=timeout)
            except (NotLeader, ServerStopped):
                await asyncio.sleep(0.05)
        raise AssertionError("no leader took the command")

    def states(self) -> dict[int, dict[str, Any]]:
        return {i: s.state_machine.d for i, s in self.servers.items()}  # type: ignore[attr-defined]


class ServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.cluster: Optional[Cluster] = None

    async def asyncTearDown(self) -> None:
        if self.cluster is not None:
            for i in list(self.cluster.servers):
                await self.cluster.stop(i)
        shutil.rmtree(self.root, True)

    async def make(self, n: int = 3, transport: Optional[dict[str, Any]] = None, **config: Any) -> Cluster:
        self.cluster = Cluster(list(range(1, n + 1)), self.root, transport, **config)
        for i in self.cluster.ids:
            await self.cluster.start(i)
        return self.cluster

    async def converged(self, c: Cluster, want: dict[str, Any]) -> None:
        await until(lambda: all(d == want for d in c.states().values()))

    async def test_elects_replicates_reads_and_redirects(self) -> None:
        # Elections are not what this test checks, and a leader change part way through breaks
        # it: the proposals' results and the redirects all assume one leader. Its 300 proposals
        # are in-process, on one event loop, so a slow machine can hold up heartbeats past the
        # default 150-300 ms and start an election (CI, macOS: ProposalLost at index 258).
        # Planted 0.3 s and 0.6 s stalls, 20 of each, failed it 10 of 10 times with the defaults
        # and 0 of 10 with these; 1.5 s stalls still fail it.
        c = await self.make(election_timeout_min_ms=1000, election_timeout_max_ms=2000)
        leader = await c.leader()
        results = await asyncio.gather(*[leader.propose({"k": str(i % 7), "v": i}) for i in range(300)])
        # Each set returns the value before it: the previous i with the same key, in proposal order.
        self.assertEqual(results, [None if i < 7 else i - 7 for i in range(300)])
        want = {str(k): max(i for i in range(300) if i % 7 == k) for k in range(7)}
        self.assertEqual(await leader.read(lambda sm: dict(sm.d)), want)
        await self.converged(c, want)
        self.assertLess(leader.batches, 300)  # proposals shared batches
        self.assertLess(leader.storage.syncs, 300)
        self.assertGreater(leader.storage.checkpoints, 0)  # snapshot_threshold 32: compaction ran
        follower = next(s for s in c.servers.values() if s is not leader)
        for call in (follower.propose({"k": "x", "v": 1}), follower.read(lambda sm: 0)):
            with self.assertRaises(NotLeader) as e:
                await call
            self.assertEqual(e.exception.leader_id, leader.id)
            self.assertEqual(e.exception.leader_address, c.addrs[leader.id])

    async def test_survives_leader_loss_and_a_restarted_server_catches_up(self) -> None:
        c = await self.make()
        for i in range(100):
            await c.propose({"k": "a", "v": i})
        old = await c.leader()
        await c.stop(old.id)
        for i in range(100, 200):
            await c.propose({"k": "a", "v": i})
        new = await c.leader()
        self.assertNotEqual(new.id, old.id)
        # The old leader comes back from its own directory, far behind: the leader's log was
        # compacted past where it stopped, so it catches up from a snapshot.
        back = await c.start(old.id)
        await self.converged(c, {"a": 199})
        self.assertGreaterEqual(back.view().snapshot_index, 100)
        self.assertEqual(back.state_machine.applied, 200)  # type: ignore[attr-defined]

    async def test_a_snapshot_larger_than_a_frame_reaches_a_lagging_server_in_pieces(self) -> None:
        # Frames of at most 128 KiB, pieces of 16 KiB, and about 600 KiB of state: before figure 13's
        # pieces, the whole snapshot went in one InstallSnapshot, over max_frame, and was dropped.
        frame, piece = 128 << 10, 16 << 10
        # Four entries a message, so a 10 KB command fits: max_command_bytes is max_frame / (2 x 4).
        c = await self.make(transport={"max_frame": frame}, snapshot_chunk_size=piece, max_entries_per_message=4)
        old = await c.leader()
        lagging = next(i for i in c.ids if i != old.id)
        await c.stop(lagging)
        want = {str(i): "x" * 10_000 + str(i) for i in range(60)}
        for k, v in want.items():
            await c.propose({"k": k, "v": v})
        leader = await c.leader()
        size = len(snapshot_text(leader._snapshot()))
        self.assertGreater(size, 4 * frame)
        back = await c.start(lagging)
        await self.converged(c, want)
        self.assertGreater(back.view().snapshot_index, 0)  # it came in a snapshot, not as entries
        self.assertEqual(leader.transport.too_large, 0)

    def test_a_piece_that_cannot_fit_a_frame_is_refused_at_construction(self) -> None:
        with self.assertRaisesRegex(ValueError, "does not fit max_frame"):
            Server(1, {1: ("127.0.0.1", 1)}, os.path.join(self.root, "x"), KV(),
                   RaftConfig(random=random.random, snapshot_chunk_size=64 << 10), transport_options={"max_frame": 128 << 10})

    async def test_a_whole_cluster_restart_keeps_every_acknowledged_write(self) -> None:
        c = await self.make()
        acked = {}
        for i in range(150):
            acked[str(i % 13)] = i
            await c.propose({"k": str(i % 13), "v": i})
        for i in list(c.servers):
            await c.stop(i)
        for i in c.ids:
            await c.start(i)
        leader = await c.leader()
        self.assertEqual(await leader.read(lambda sm: dict(sm.d)), acked)
        await self.converged(c, acked)

    async def test_a_leader_without_a_majority_answers_nothing(self) -> None:
        c = await self.make()
        leader = await c.leader()
        await leader.propose({"k": "a", "v": 1})
        for i in [i for i in c.ids if i != leader.id]:
            await c.stop(i)
        with self.assertRaises(OutcomeUnknown):
            await leader.propose({"k": "a", "v": 2}, timeout=0.5)
        with self.assertRaises((ReadAborted, NotLeader)):
            await leader.read(lambda sm: sm.d["a"], timeout=0.5)
        # check_quorum: it steps down once it has heard from no majority for an election timeout.
        await until(lambda: leader.view().role != "leader")

    async def test_a_failing_command_reaches_its_proposer_and_the_server_goes_on(self) -> None:
        # Through c.propose, which finds whichever server leads now: leadership can move between
        # finding the leader and proposing (CI, run 47671712177: NotLeader). NotLeader means
        # nothing was appended (Server._propose_entry), and no server stops here, so c.propose's
        # other retry (ServerStopped, which can follow an append) never comes up. Each attempt
        # gets the 5 s a direct propose() had, not c.propose's default 1 s.
        c = await self.make()
        with self.assertRaises(KeyError):
            await c.propose({"op": "fail"}, timeout=5.0)
        self.assertEqual(await c.propose({"k": "a", "v": 1}, timeout=5.0), None)
        self.assertTrue(all(s.running for s in c.servers.values()))
        with self.assertRaises(ValueError):
            await c.propose({"k": "a", "v": float("nan")}, timeout=5.0)

    async def test_membership_add_a_new_server_then_remove_an_old_one(self) -> None:
        # Server 4 has an address from the start but is not an initial voter. A server that lost its
        # disk must not come back under its old id (it could vote twice in a term, and the leader
        # trusts the match index it had): a replacement joins under a new id, like this.
        c = await self.make(4, initial_voters=[1, 2, 3])
        for i in range(80):
            await c.propose({"k": "a", "v": i})
        leader = await c.leader()
        self.assertEqual(leader.view().voters, (1, 2, 3))
        self.assertTrue(await leader.add_server(4))
        await until(lambda: 4 in leader.view().voters and leader.view().commit_index >= leader.view().config_index)
        self.assertGreater(c.servers[4].view().snapshot_index, 0)  # caught up from a snapshot
        gone = next(i for i in (1, 2, 3) if i != leader.id)
        await leader.change_config([i for i in c.ids if i != gone])
        await c.stop(gone)
        await c.propose({"k": "a", "v": 80})
        await self.converged(c, {"a": 80})
        self.assertEqual(len(c.servers), 3)

    async def test_stop_fails_pending_calls(self) -> None:
        c = await self.make()
        leader = await c.leader()
        for i in [i for i in c.ids if i != leader.id]:
            await c.stop(i)
        pending = asyncio.ensure_future(leader.propose({"k": "a", "v": 1}, timeout=None))
        await asyncio.sleep(0.05)
        await c.stop(leader.id)
        with self.assertRaises(ServerStopped):
            await pending
        with self.assertRaises(ServerStopped):
            await leader.propose({"k": "a", "v": 2})

    async def test_a_malformed_peer_message_closes_its_connection_not_the_server(self) -> None:
        c = await self.make()
        leader = await c.leader()
        victim = next(s for s in c.servers.values() if s is not leader)
        other = next(i for i in c.ids if i not in (leader.id, victim.id))
        for msg in ({"type": "AppendEntries"}, {"type": "AppendEntries", "term": "x"}, {"type": "RequestVote", "term": 1, "candidateId": leader.id, "lastLogIndex": 0, "lastLogTerm": 0}):
            r, w = await asyncio.open_connection(*c.addrs[victim.id])
            w.write(encode({"raft": 1, "from": other}) + encode(msg))
            await w.drain()
            async with asyncio.timeout(5):
                self.assertEqual(await r.read(), b"")  # refused: the connection is closed
            w.close()
        self.assertTrue(victim.running, victim.failure)
        await c.propose({"k": "a", "v": 1})
        await self.converged(c, {"a": 1})

    async def test_a_call_given_up_while_queued_proposes_nothing_and_breaks_nothing(self) -> None:
        c = await self.make()
        leader = await c.leader()
        follower = next(s for s in c.servers.values() if s is not leader)
        for s in (leader, follower):
            for _ in range(3000):  # a backlog, so the calls below wait in the inbox
                s._enqueue(lambda: None)
            calls = [asyncio.ensure_future(s.propose({"k": "x", "v": 1})), asyncio.ensure_future(s.read(lambda sm: 0))]
            await asyncio.sleep(0)
            for t in calls:
                t.cancel()
            timed_out = [s.propose({"k": "x", "v": 2}, timeout=0.0001), s.read(lambda sm: 0, timeout=0.0001)]
            for co, exc in zip(timed_out, (OutcomeUnknown, ReadAborted)):
                with self.assertRaises(exc):
                    await co
        await until(lambda: not leader._inbox and not follower._inbox)
        self.assertTrue(leader.running and follower.running, (leader.failure, follower.failure))
        self.assertEqual(await leader.propose({"k": "a", "v": 1}), None)
        self.assertNotIn("x", leader.state_machine.d)  # type: ignore[attr-defined]

    async def test_a_proposal_is_decided_when_its_index_applies(self) -> None:
        # Two proposals placed at one index in different terms (a leader that lost its entry and
        # led again): whichever term's entry applies decides both, and nothing earlier does.
        c = await self.make()
        leader = await c.leader()
        v = leader.view()
        index, term = v.last_log_index + 1, v.term
        loop = asyncio.get_running_loop()
        older, newer = loop.create_future(), loop.create_future()
        leader._track({"index": index, "term": term - 1}, older)
        leader._track({"index": index, "term": term}, newer)
        self.assertFalse(older.done())
        self.assertEqual(await leader.propose({"k": "a", "v": 1}), None)  # takes that index, this term
        self.assertEqual(newer.result(), None)
        with self.assertRaises(ProposalLost):
            older.result()

    async def test_proposals_inside_a_restored_snapshot_are_unknown(self) -> None:
        c = await self.make()
        s = next(iter(c.servers.values()))
        loop = asyncio.get_running_loop()
        inside, after = loop.create_future(), loop.create_future()
        s._track({"index": 5, "term": 1}, inside)
        s._track({"index": 9, "term": 1}, after)
        s._restore({"lastIncludedIndex": 7, "lastIncludedTerm": 1, "config": c.ids, "data": s._snapshot()})
        with self.assertRaises(OutcomeUnknown):
            inside.result()
        self.assertFalse(after.done())
        after.cancel()

    async def test_a_timer_re_armed_before_its_firing_is_handled_is_dropped(self) -> None:
        c = await self.make()
        s = next(iter(c.servers.values()))
        fired: list[str] = []
        assert s.node is not None
        s.node.on_timer = fired.append  # type: ignore[assignment, method-assign]
        s._set_timer("transfer", 60_000)
        handle = s._timers["transfer"]
        fire = handle._callback  # type: ignore[attr-defined]
        handle.cancel()
        fire()  # it fires: the timer input waits in the inbox
        s._set_timer("transfer", 60_000)  # and is re-armed before the inbox reaches it
        await until(lambda: not s._inbox)
        self.assertEqual([k for k in fired if k == "transfer"], [])
        s._set_timer("transfer", 0)
        await until(lambda: "transfer" in fired)

    async def test_a_read_is_aborted_when_its_leader_steps_down(self) -> None:
        c = await self.make()
        leader = await c.leader()
        for i in [i for i in c.ids if i != leader.id]:
            await c.stop(i)
        t0 = asyncio.get_running_loop().time()
        with self.assertRaises(ReadAborted):
            await leader.read(lambda sm: 0, timeout=10)
        # Aborted when check_quorum stepped it down, well before the timeout.
        self.assertLess(asyncio.get_running_loop().time() - t0, 3)
        self.assertNotEqual(leader.view().role, "leader")

    async def test_a_backlog_stops_reading_from_peers(self) -> None:
        c = await self.make()
        s = next(iter(c.servers.values()))
        for _ in range(INBOX_MAX + 10):
            s._enqueue(lambda: None)
        self.assertFalse(s._room.is_set())  # type: ignore[union-attr]
        await until(lambda: len(s._inbox) < INBOX_MAX)
        await until(lambda: s._room.is_set())  # type: ignore[union-attr]
        self.assertTrue(s.running)

    async def test_a_message_over_max_frame_is_dropped_at_the_sender(self) -> None:
        addrs = dict(zip((1, 2), [("127.0.0.1", p) for p in free_ports(2)]))
        errors: list[str] = []
        t = Transport(1, addrs, lambda f, m: None, max_frame=100, on_error=errors.append)
        t.send(2, {"type": "AppendEntries", "pad": "x" * 200})
        self.assertEqual((t.too_large, t._peers[2].queue), (1, deque()))
        self.assertEqual(len(errors), 1)
        t.queue_bytes = 300
        for _ in range(10):
            t.send(2, {"type": "X", "pad": "y" * 60})
        self.assertLessEqual(t._peers[2].queued_bytes, 300)
        self.assertEqual(t._peers[2].queued_bytes, sum(len(f) for f in t._peers[2].queue))


if __name__ == "__main__":
    unittest.main()
