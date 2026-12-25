"""Committed entries applied, and answers written, a slice at a time (DECISIONS.md, "Entries applied a slice at a time")."""

import asyncio
import gc
import os
import random
import shutil
import tempfile
import time
import unittest
import weakref
from typing import Any, Callable, Optional
from unittest import mock

from raft_kv import RaftNode
from raft_kv.clients import ClientLimits, Clients
from raft_kv.errors import NotLeader, OutcomeUnknown, ServerStopped
from raft_kv.node import RaftConfig
from raft_kv.server import Server
from raft_kv.types import is_config_command

from .dirs import ready
from .test_node import Host, config
from .test_transport import free_ports, until


async def each_turn(cond: Callable[[], bool]) -> None:
    """Return in the first turn of the loop in which cond() holds."""
    end = time.monotonic() + 10
    while not cond():
        if time.monotonic() > end:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0)


class Pausing(Host):
    def __init__(self, room: int) -> None:
        super().__init__()
        self.room = room  # how many more entries may be applied
        self.asked = 0
        self.taken: list[int] = []

    def apply_pause(self) -> bool:
        self.asked += 1
        self.room -= 1
        return self.room < 0

    def snapshot(self) -> Any:
        self.taken.append(len(self.applied))
        return None


def append(n: int, commit: int) -> dict[str, Any]:
    return {"type": "AppendEntries", "term": 1, "leaderId": 0, "prevLogIndex": 0, "prevLogTerm": 0,
            "entries": [{"term": 1, "command": i + 1} for i in range(n)], "leaderCommit": commit, "round": 1}


class NodeTest(unittest.TestCase):
    """The cases of test/apply-pauses.test.ts."""

    def follower(self, h: Pausing, n: int, **kw: Any) -> RaftNode:
        node = RaftNode(1, [0, 1, 2], h, config(**{"apply_pauses": True, **kw}))
        node.start()
        node.on_message(0, append(n, n))
        return node

    def test_a_node_stops_where_its_host_says_and_goes_on_from_there(self) -> None:
        h = Pausing(2)
        n = self.follower(h, 5)
        self.assertEqual(([i for i, _ in h.applied], n.view().commit_index, n.view().last_applied, n.apply_pending()), ([1, 2], 5, 2, 3))
        h.room = 0
        n.apply_more()
        self.assertEqual(len(h.applied), 2)
        h.room = 9
        n.apply_more()
        self.assertEqual((h.applied, n.apply_pending()), ([(i, i) for i in range(1, 6)], 0))
        asked = h.asked
        n.apply_more()
        self.assertEqual((len(h.applied), h.asked), (5, asked))

    def test_a_host_is_not_asked_unless_it_is_configured(self) -> None:
        h = Pausing(0)
        n = self.follower(h, 5, apply_pauses=False)
        self.assertEqual((len(h.applied), h.asked, n.apply_pending()), (5, 0, 0))

    def test_a_leader_s_read_waits_for_what_was_committed_before_it(self) -> None:
        h = Pausing(9)
        n = RaftNode(0, [0], h, config(apply_pauses=True))
        n.start()
        n.on_timer("election")
        h.room = 1
        n.propose("a")
        n.propose("b")
        self.assertEqual(n.view().commit_index - n.view().last_applied, 1)
        self.assertTrue(n.read(7))
        self.assertEqual(h.ready, [])
        h.room = 1
        n.apply_more()
        self.assertEqual(h.ready, [7])

    def test_a_snapshot_covers_what_is_applied(self) -> None:
        h = Pausing(3)
        n = self.follower(h, 5, snapshot_threshold=2)
        self.assertEqual((n.view().snapshot_index, h.taken, len(n.log_entries())), (3, [3], 2))
        h.room = 9
        n.apply_more()
        self.assertEqual((len(h.applied), n.view().snapshot_index), (5, 5))


class ConfigTest(unittest.TestCase):
    """The case of test/membership.test.ts: a node looks for its configuration only where one can have changed."""

    def test_entries_are_not_searched_again_for_each_message(self) -> None:
        def more(prev: int, prev_term: int, commands: list[Any], term: int = 1) -> dict[str, Any]:
            return {"type": "AppendEntries", "term": term, "leaderId": 0, "prevLogIndex": prev, "prevLogTerm": prev_term,
                    "entries": [{"term": term, "command": c} for c in commands], "leaderCommit": 0, "round": 1}

        def voters() -> tuple[list[int], int]:
            return sorted(n.view().voters), n.view().config_index

        n = RaftNode(1, [0, 1, 2, 3], Pausing(9), config(initial_voters=[0, 1, 2]))
        n.start()
        n.on_message(0, more(0, 0, list(range(500))))
        looked = 0
        real = is_config_command

        def counted(c: Any) -> bool:
            nonlocal looked
            looked += 1
            return real(c)

        with mock.patch("raft_kv.node.is_config_command", counted):
            n.on_message(0, more(500, 1, ["x"]))
        self.assertLess(looked, 5)
        self.assertEqual(voters(), ([0, 1, 2], 0))
        n.on_message(0, more(501, 1, ["y", {"type": "config", "config": [0, 1, 2, 3]}, "z"]))
        self.assertEqual(voters(), ([0, 1, 2, 3], 503))
        n.on_message(0, more(504, 1, ["x"]))
        self.assertEqual(voters(), ([0, 1, 2, 3], 503))
        n.on_message(0, more(502, 1, ["other"], term=2))  # takes the change's place
        self.assertEqual(voters(), ([0, 1, 2], 0))

    def test_the_configuration_of_a_snapshot_has_the_snapshot_s_index(self) -> None:
        n = RaftNode(1, [0, 1, 2, 3], Pausing(9), config(initial_voters=[0, 1, 2], snapshot_threshold=3))
        n.start()
        n.on_message(0, {**append(3, 3), "entries": [{"term": 1, "command": c} for c in ({"type": "config", "config": [0, 1, 2, 3]}, 2, 3)]})
        self.assertEqual((n.view().snapshot_index, n.view().config_index), (3, 1))
        n.on_message(0, {**append(1, 3), "prevLogIndex": 3, "prevLogTerm": 1})
        self.assertEqual((n.view().config_index, len(n.view().voters)), (3, 4))


class Slow:
    """Notes in which turn of the loop each command is applied."""

    def __init__(self) -> None:
        self.turn = 0
        self.turns: list[int] = []
        self.state: list[Any] = []
        self.cost = 0.0

    def apply(self, command: Any) -> Any:
        if self.cost:
            time.sleep(self.cost)
        self.turns.append(self.turn)
        self.state.append(command)
        return command

    def query(self, q: Any) -> Any:
        return len(self.state)

    def snapshot(self) -> Any:
        return self.state

    def restore(self, data: Any) -> None:
        self.state = list(data)


class ServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.servers: list[Server] = []
        self.counting: Optional[asyncio.Task[None]] = None

    async def asyncTearDown(self) -> None:
        if self.counting is not None:
            self.counting.cancel()
        for s in self.servers:
            await s.stop()

    async def start(self, sm: Slow, **kw: Any) -> Server:
        self.peers = {1: ("127.0.0.1", free_ports(1)[0])}
        s = Server(1, self.peers, ready(os.path.join(self.root, "1"), 1), sm, RaftConfig(random=random.random, batch=kw.pop("batch", True)),
                   sync_mode="fsync", snapshot_expansion=None, **kw)
        self.servers.append(s)
        await s.start()
        await until(lambda: s.view().role == "leader")
        return s

    def count(self, sm: Slow) -> None:
        async def turns() -> None:
            while True:
                sm.turn += 1
                await asyncio.sleep(0)

        self.counting = asyncio.ensure_future(turns())

    async def test_entries_committed_together_are_applied_over_turns_of_the_loop(self) -> None:
        for batch in (True, False):
            with self.subTest(batch=batch), mock.patch("raft_kv.server.APPLY_SLICE", 0):
                sm = Slow()
                s = await self.start(sm, batch=batch)
                for t in s._timers.values():  # so that nothing else has it go on
                    t.cancel()
                self.count(sm)
                await asyncio.sleep(0)
                got = await asyncio.wait_for(asyncio.gather(*(s.propose(i) for i in range(40))), 10)
                self.assertEqual((got, sm.state), (list(range(40)), list(range(40))))
                self.assertEqual(len(set(sm.turns)), 40)  # one in each, as no slice has time for two
                await until(lambda: not s._pump_scheduled)  # and then it rests
                batches = s.batches
                await asyncio.sleep(0.02)
                self.assertLess(s.batches - batches, 5)
                await self.asyncTearDown()
                self.servers.clear()
                shutil.rmtree(os.path.join(self.root, "1"))

    async def test_what_a_slice_has_time_for_is_applied_in_one_turn(self) -> None:
        with mock.patch("raft_kv.server.APPLY_SLICE", 60):
            sm = Slow()
            s = await self.start(sm)
            self.count(sm)
            await asyncio.sleep(0)
            await asyncio.wait_for(asyncio.gather(*(s.propose(i) for i in range(40))), 10)
            self.assertEqual(len(set(sm.turns)), 1)

    async def test_slow_commands_leave_the_loop_to_others(self) -> None:
        sm = Slow()
        s = await self.start(sm)
        sm.cost = 0.004
        self.count(sm)
        await asyncio.sleep(0)
        # Counted, not timed: a sleep may last far longer than asked (on GitHub's macOS runners it did), never less.
        await asyncio.wait_for(asyncio.gather(*(s.propose(i, timeout=None) for i in range(200))), 60)
        most = max(sm.turns.count(t) for t in set(sm.turns))
        self.assertLess(most, 8)  # 20 ms of 4 ms each at the most, and not the 64 of one batch

    async def test_a_backlog_goes_on_while_other_input_never_ends(self) -> None:
        with mock.patch("raft_kv.server.APPLY_SLICE", 0):
            sm = Slow()
            s = await self.start(sm)
            work = asyncio.gather(*(s.propose(i) for i in range(40)))

            async def busy() -> None:
                while not work.done():
                    for _ in range(3):
                        s._enqueue(lambda: None)
                    await asyncio.sleep(0)

            asyncio.ensure_future(busy())
            self.assertEqual(await asyncio.wait_for(work, 5), list(range(40)))

    async def test_a_leader_places_no_more_than_it_can_soon_apply(self) -> None:
        for behind, placed in ((5, 10 ** 9), (10 ** 9, 8)):
            with self.subTest(behind=behind), mock.patch.multiple("raft_kv.server", APPLY_SLICE=0, APPLY_LONG=0, APPLY_BEHIND=behind, PLACED_MAX=placed, BATCH_MAX=4):
                sm = Slow()
                s = await self.start(sm)
                work = asyncio.gather(*(s.propose(i) for i in range(100)))
                most = waited = 0
                while not work.done():
                    v = s.view()
                    most = max(most, v.last_log_index - v.last_applied)
                    waited = max(waited, len(s._late))
                    await asyncio.sleep(0)
                self.assertEqual((await work, sm.state), (list(range(100)), list(range(100))))  # and in the order they came
                self.assertLess(most, 20)
                self.assertGreater(waited, 50)
                await self.asyncTearDown()
                self.servers.clear()
                shutil.rmtree(os.path.join(self.root, "1"))

    async def test_a_command_given_up_before_it_is_placed_never_is_and_one_waiting_learns_the_leader_is_gone(self) -> None:
        with mock.patch.multiple("raft_kv.server", APPLY_SLICE=0, APPLY_LONG=0, APPLY_BEHIND=2, BATCH_MAX=4):
            sm = Slow()
            s = await self.start(sm)
            tasks = [asyncio.ensure_future(s.propose(i)) for i in range(100)]
            await each_turn(lambda: len(s._late) > 60)
            tasks[70].cancel()
            await each_turn(lambda: len(s._late) < 20)
            assert s.node is not None
            s.node._role = "follower"
            for t in s._timers.values():  # or, alone as it is, it leads again within an election timeout
                t.cancel()
            out = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 5)
            self.assertIsInstance(out[70], asyncio.CancelledError)
            self.assertIsInstance(out[99], NotLeader)
            self.assertIn(71, sm.state)
            self.assertFalse({70, 99} & set(sm.state))
            with mock.patch.object(s.node, "apply_pending", lambda: 100):
                self.assertFalse(s._behind())  # it says at once that it does not lead

    async def test_commands_that_waited_go_first_and_need_no_other_input_to_go(self) -> None:
        with mock.patch("raft_kv.server.BATCH_MAX", 4):
            s = await self.start(Slow())
            for t in s._timers.values():
                t.cancel()
            before = s.view().last_log_index
            seen: list[int] = []
            s._late.extend([lambda: seen.append(s.view().last_log_index)] * 10)
            await asyncio.wait_for(s.propose("x"), 5)
            self.assertEqual(seen, [before] * 10)

    async def test_a_server_far_behind_applies_for_longer_at_a_time(self) -> None:
        with mock.patch.multiple("raft_kv.server", APPLY_SLICE=0, APPLY_LONG=60, APPLY_BEHIND=5):
            sm = Slow()
            s = await self.start(sm)
            self.count(sm)
            await asyncio.sleep(0)
            await asyncio.wait_for(asyncio.gather(*(s.propose(i) for i in range(40))), 10)
            self.assertLess(len(set(sm.turns)), 20)

    async def test_a_read_waits_for_every_write_answered_before_it_and_sees_what_was_committed(self) -> None:
        with mock.patch("raft_kv.server.APPLY_SLICE", 0):
            sm = Slow()
            s = await self.start(sm)
            writes = [asyncio.ensure_future(s.propose(i)) for i in range(20)]
            await each_turn(lambda: s.view().commit_index > s.view().last_applied)
            committed = s.view().commit_index
            done = len(sm.state)
            self.assertLess(done, 20)
            self.assertEqual(await s.read(lambda m: len(m.state)), 20)
            self.assertGreaterEqual(s.view().last_applied, committed)
            await asyncio.gather(*writes)

    async def test_a_server_stopped_with_entries_to_apply_applies_them_when_it_starts_again(self) -> None:
        with mock.patch("raft_kv.server.APPLY_SLICE", 0):
            sm = Slow()
            s = await self.start(sm)
            writes = [asyncio.ensure_future(s.propose(i)) for i in range(20)]
            await each_turn(lambda: s.view().commit_index > s.view().last_applied)
            await s.stop()
            out = await asyncio.gather(*writes, return_exceptions=True)
            self.assertLess(len(sm.state), 20)
            for i, o in enumerate(out):
                self.assertTrue(o == i or isinstance(o, (OutcomeUnknown, ServerStopped)), o)
            again = Slow()
            s = Server(1, self.peers, os.path.join(self.root, "1"), again, RaftConfig(random=random.random, batch=True),
                       sync_mode="fsync", snapshot_expansion=None)
            self.servers.append(s)
            await s.start()
            await until(lambda: s.view().role == "leader")
            await s.propose("last")
            self.assertEqual(again.state, [*range(20), "last"])

    async def test_a_state_machine_s_snapshot_holds_what_was_applied_by_then(self) -> None:
        with mock.patch("raft_kv.server.APPLY_SLICE", 0):
            sm = Slow()
            taken: list[tuple[int, int]] = []
            s = await self.start(sm)
            s.config.snapshot_threshold = 5
            real = s._snapshot

            def snapshot() -> Any:
                taken.append((s.view().last_applied, len(sm.state)))
                return real()

            with mock.patch.object(s, "_snapshot", snapshot):
                await asyncio.gather(*(s.propose(i) for i in range(30)))
            self.assertGreater(len(taken), 3)
            self.assertEqual({applied - n for applied, n in taken}, {1})  # the entry its election placed
            self.assertEqual(s.view().last_applied, s.view().commit_index)


class Conn:
    """A connection's writer that keeps what it is given."""

    def __init__(self, log: list[Any], name: str) -> None:
        self.transport = self
        self.log, self.name = log, name

    def write(self, data: bytes) -> None:
        if data == b"broken":
            raise RuntimeError("broken")
        self.log.append((self.name, data))

    def get_write_buffer_size(self) -> int:
        return 0

    def abort(self) -> None:
        pass

    async def drain(self) -> None:
        pass


class WriteTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.log: list[Any] = []

        async def answer(request: Any, room: Callable[[int], None], name: Optional[str]) -> dict[str, Any]:
            return {"id": 1, "ok": request}

        def encode(resp: dict[str, Any]) -> bytes:
            return str(resp.get("ok", resp.get("error"))).encode()

        self.clients = Clients(ClientLimits(buffered_bytes=1 << 20, frame_bytes=1 << 10), 1 << 10, answer, encode, lambda kind, why: None)

    def conn(self, name: str) -> Any:
        w: Any = Conn(self.log, name)
        self.assertTrue(self.clients.enter(w))
        self.addCleanup(self.clients.leave, w)
        return self.clients._open[w]

    def work(self, c: Any, value: Any) -> "asyncio.Task[None]":
        from raft_kv.clients import _Request
        return asyncio.ensure_future(self.clients._work(c, _Request(value, 0)))

    async def turns(self, *tasks: "asyncio.Task[None]") -> list[int]:
        """How many answers had been written after each turn of the loop, until all the tasks are done."""
        seen = [len(self.log)]
        while not all(t.done() for t in tasks):
            await asyncio.sleep(0)
            seen.append(len(self.log))
        return seen

    async def test_answers_are_written_over_turns_of_the_loop_first_come_first_written(self) -> None:
        with mock.patch("raft_kv.clients.WRITE_SLICE", 0):
            a, b, c = self.conn("a"), self.conn("b"), self.conn("c")
            tasks = [self.work(x, f"{x.writer.name}{i}") for x in (a, b, c) for i in range(4)]
            seen = await self.turns(*tasks)
        self.assertEqual(max(y - x for x, y in zip(seen, seen[1:])), 1)
        # Each connection has its turn, though a's next answer is ready as soon as its last is written.
        names = [n for n, _ in self.log]
        for k in range(1, 8):  # while all have more
            sent = [names[:k].count(n) for n in "abc"]
            self.assertLessEqual(max(sent) - min(sent), 2, names)
        for n in "abc":
            self.assertEqual([d.decode() for m, d in self.log if m == n], [f"{n}{i}" for i in range(4)])
        self.assertEqual((self.clients.held, len(self.clients._writes)), (0, 0))

    async def test_all_that_a_slice_has_time_for_are_written_in_one_turn(self) -> None:
        with mock.patch("raft_kv.clients.WRITE_SLICE", 60):
            seen = await self.turns(*(self.work(self.conn(str(i)), i) for i in range(20)))
        self.assertIn(20, [y - x for x, y in zip(seen, seen[1:])])

    async def test_those_that_wait_are_written_together_once_there_is_time(self) -> None:
        with mock.patch("raft_kv.clients.WRITE_SLICE", 0):
            tasks = [self.work(self.conn(str(i)), i) for i in range(20)]
            await each_turn(lambda: len(self.clients._writes) > 5)
        with mock.patch("raft_kv.clients.WRITE_SLICE", 60):
            seen = await self.turns(*tasks)
        self.assertGreater(max(y - x for x, y in zip(seen, seen[1:])), 5)
        self.assertEqual([d for _, d in self.log], [str(i).encode() for i in range(20)])

    async def test_answers_slow_to_encode_leave_the_loop_to_others(self) -> None:
        real = self.clients.encode

        def encode(resp: dict[str, Any]) -> bytes:
            time.sleep(0.004)
            return real(resp)

        self.clients.encode = encode
        seen = await self.turns(*(self.work(self.conn(str(i)), i) for i in range(50)))
        # Counted, not timed: a machine that stalls writes no more in a turn. Two fit in a slice of 5 ms, and a turn may see the end of one and all of the next.
        self.assertLessEqual(max(y - x for x, y in zip(seen, seen[1:])), 4)
        self.assertEqual(seen[-1], 50)

    async def test_a_result_is_not_kept_while_its_bytes_wait_to_be_read(self) -> None:
        class Result:
            pass

        result = Result()
        ref = weakref.ref(result)
        c = self.conn("a")
        go = asyncio.Event()
        c.writer.drain = go.wait
        task = self.work(c, result)
        del result
        await each_turn(lambda: len(self.log) == 1)
        gc.collect()
        self.assertIsNone(ref())
        go.set()
        await task

    async def test_an_answer_whose_connection_ended_is_not_written_and_one_that_fails_fails_alone(self) -> None:
        with mock.patch("raft_kv.clients.WRITE_SLICE", 0):
            first, gone, bad, big, last = (self.work(self.conn(n), v) for n, v in (
                ("first", 1), ("gone", 2), ("bad", "broken"), ("big", "x" * (1 << 19)), ("last", 3)))
            await each_turn(lambda: len(self.clients._writes) == 4)
            gone.cancel()
            out = await asyncio.wait_for(asyncio.gather(first, gone, bad, big, last, return_exceptions=True), 5)
        self.assertIsInstance(out[1], asyncio.CancelledError)
        self.assertEqual((type(out[2]), str(out[2])), (RuntimeError, "broken"))
        self.assertEqual((out[0], out[3], out[4]), (None, None, None))
        self.assertEqual(self.log, [("first", b"1"), ("big", b"BadResult"), ("last", b"3")])
        self.assertEqual(self.clients.held, 0)
