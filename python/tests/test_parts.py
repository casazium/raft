"""A large snapshot is written in parts, each of which shows that the disk works (DECISIONS.md, "A snapshot is written in parts")."""

import asyncio
import math
import os
import shutil
import stat
import tempfile
import threading
import time
import unittest
from typing import Any, Callable, Optional
from unittest import mock

from raft_kv import storage as storage_module
from raft_kv.metrics import health
from raft_kv.server import Server
from raft_kv.storage import Storage, _write_parts

from .dirs import ready
from .test_server import KV, Cluster
from .test_transport import until

MB = 1 << 20
TRIED = 1 << 16


class WriteTest(unittest.TestCase):
    """_write_parts by itself, on a disk that takes as long as it is told to."""

    def setUp(self) -> None:
        self.now = 100.0
        self.file = tempfile.NamedTemporaryFile()
        self.addCleanup(self.file.close)

    def write(self, size: int, part: int, took: Callable[[int], float] = lambda n: 0.0) -> list[int]:
        """Write so much; how long each part was that was synced, and that done() came after each sync, not before."""
        at, done, data = [0], list[int](), os.urandom(size)

        def sync(fd: int, mode: str) -> None:
            self.assertEqual((fd, mode, len(done)), (self.file.fileno(), "fsync", len(at) - 1))
            n = os.fstat(fd).st_size
            self.now += took(n - at[-1])
            at.append(n)

        with mock.patch.object(storage_module, "_full_sync", sync), mock.patch.object(time, "monotonic", lambda: self.now):
            _write_parts(self.file.fileno(), data, part, lambda: done.append(len(at)))
        self.assertEqual(len(done), len(at) - 1)
        with open(self.file.name, "rb") as f:
            self.assertEqual(f.read(), data)
        return [b - a for a, b in zip(at, at[1:])]

    def test_what_fits_in_one_part_is_written_as_one(self) -> None:
        for n in (0, 1, MB):  # its one sync is the caller's
            with self.subTest(n=n):
                self.setUp()
                self.assertEqual(self.write(n, MB), [])

    def test_more_is_tried_first(self) -> None:
        self.assertEqual(self.write(MB + 1, MB), [TRIED])  # and the rest is less than a part
        self.setUp()
        self.assertEqual(self.write(MB + TRIED, MB), [TRIED])
        self.setUp()
        self.assertEqual(self.write(MB + TRIED + 1, MB), [TRIED, MB])

    def test_where_a_sync_of_next_to_nothing_is_slow_the_rest_is_one(self) -> None:
        self.assertEqual(self.write(8 * MB, MB, lambda n: 0.25), [TRIED])
        self.setUp()
        self.assertEqual(self.write(8 * MB, MB, lambda n: 0.24), [TRIED, MB, 2 * MB, 4 * MB])

    def test_after_a_quick_part_the_next_has_twice_as_much(self) -> None:
        for took, parts in ((0.5, [MB, 2 * MB, 4 * MB]), (0.51, [MB] * 7)):
            with self.subTest(took=took):
                self.setUp()
                self.assertEqual(self.write(8 * MB, MB, lambda n: took if n > TRIED else 0.0), [TRIED, *parts])

    def test_what_a_sync_or_a_write_raises_ends_it(self) -> None:
        done: list[int] = []
        with mock.patch.object(storage_module, "_full_sync", side_effect=OSError(5, "planted")), self.assertRaisesRegex(OSError, "planted"):
            _write_parts(self.file.fileno(), os.urandom(3 * MB), MB, lambda: done.append(1))
        self.assertEqual((done, os.fstat(self.file.fileno()).st_size), ([], TRIED))
        with mock.patch.object(os, "write", side_effect=OSError(28, "planted")), self.assertRaisesRegex(OSError, "planted"):
            _write_parts(self.file.fileno(), os.urandom(3 * MB), MB, lambda: done.append(1))
        self.assertEqual(done, [])


class StorageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def storage(self) -> Storage:
        st = Storage(ready(os.path.join(self.root, "a"), 1), 1)  # sync_mode "full"
        st.open()
        self.addCleanup(st.close)
        return st

    @staticmethod
    def snapshot(st: Storage, index: int, size: int) -> None:
        st.persist({"snapshot": {"lastIncludedIndex": index, "lastIncludedTerm": 0, "config": [1, 2, 3], "data": {"v": "x" * size}}})

    def test_a_checkpoint_in_parts_is_whole_and_synced_before_it_has_its_name(self) -> None:
        st = self.storage()
        parts: list[int] = []
        st.in_parts, st.part_done = lambda: True, lambda: parts.append(1)
        real, last, renamed = storage_module._full_sync, [(0, "")], []

        def sync(fd: int, mode: str = "full") -> None:
            last[0] = (os.fstat(fd).st_size, mode)
            real(fd, mode)

        def write(fd: int, data: Any, real: Any = os.write) -> int:
            return int(real(fd, data[:700_001]))  # as it may: not all of it

        def replace(a: str, b: str, real: Any = os.replace) -> None:
            renamed.append((os.path.getsize(a), *last[0]))
            real(a, b)

        with mock.patch.object(storage_module, "_full_sync", sync), mock.patch.object(os, "replace", replace), mock.patch.object(os, "write", write):
            self.snapshot(st, 3, 5 * MB)
        self.assertEqual(renamed, [(st.checkpoint_bytes, st.checkpoint_bytes, "full")])  # not only as far as the drive's cache
        self.assertGreaterEqual(len(parts), 1)
        st.close()
        again = Storage(os.path.join(self.root, "a"), 1)
        self.addCleanup(again.close)
        state = again.open()
        assert state is not None and state["snapshot"] is not None
        self.assertEqual(state["snapshot"]["data"], {"v": "x" * (5 * MB)})

    def test_the_first_part_goes_by_how_long_the_last_one_took(self) -> None:
        st = self.storage()
        #   the last one took, and was; this one is: its first part
        for took, was, size, part in (
            (None, 0, 100, MB),
            (None, 0, 32 * MB, MB),
            (None, 0, 320 * MB, 10 * MB),  # 32 at most, if none is quick
            (2.5, 40 * MB, 40 * MB, 40 * MB),  # whole: no sync more than before
            (2.6, 40 * MB, 40 * MB, math.ceil(40 * MB / 2.6)),
            (2.0, 40 * MB, 80 * MB, 20 * MB),  # it has grown
            (2.0, 40 * MB, 4 * MB, 4 * MB),
            (10.0, 40 * MB, 4 * MB, MB),  # it has shrunk: if that was the sync's own time, it is as long
            (0.001, 40 * MB, 4000 * MB, 4000 * MB),
            (32.0, 320 * MB, 320 * MB, 10 * MB),
            (900.0, 320 * MB, 320 * MB, 10 * MB),  # no more than 32: each sync may take long, and the next time would be longer still
        ):
            with self.subTest(took=took, was=was, size=size):
                st.checkpoint_took, st._checkpoint_was = took, was
                self.assertEqual(st._first_part(size), part)
        # Where a sync of next to nothing is slow, always whole: that of the last one, or before any, the log's.
        for usual, last, took, whole in ((0.25, 0.0, None, True), (0.24, 9.0, None, False), (0.0, 0.25, 9.0, True), (9.0, 0.24, 9.0, False)):
            with self.subTest(usual=usual, last=last, took=took):
                st.sync_usual, st._dir_sync_took, st.checkpoint_took, st._checkpoint_was = usual, last, took, 40 * MB
                self.assertEqual(st._first_part(40 * MB) == 40 * MB, whole)

    def test_how_long_the_last_sync_took_is_known(self) -> None:
        st = self.storage()
        now = [100.0]

        def takes(seconds: float) -> Any:
            def sync(*a: Any) -> None:
                now[0] += seconds
            return sync

        with (mock.patch.object(storage_module, "_full_sync", takes(5.0)), mock.patch.object(storage_module, "_sync_dir", takes(0.3)),
              mock.patch.object(time, "monotonic", lambda: now[0])):
            self.snapshot(st, 1, 10)
        self.assertAlmostEqual(st._dir_sync_took, 0.3)

    def test_it_is_in_parts_only_where_asked_for_and_as_it_is_handed_over(self) -> None:
        st = self.storage()
        seen: list[tuple[int, int]] = []

        def parts(fd: int, data: bytes, part: int, done: Any) -> None:
            seen.append((len(data), part))
            os.write(fd, data)

        later: list[Callable[[], None]] = []
        with mock.patch.object(storage_module, "_write_parts", parts):
            self.snapshot(st, 1, 2 * MB)  # by itself, a storage writes it whole
            self.assertEqual(seen[-1][0], seen[-1][1])
            st.checkpoint_took = None
            st.in_parts = lambda: True
            self.snapshot(st, 2, 2 * MB)
            self.assertEqual(seen[-1][1], MB)
            st.checkpoint_took = None
            st.run_on(later.append)
            self.snapshot(st, 3, 2 * MB)
            st.in_parts = lambda: False  # a leader since
            later.pop()()
            self.assertEqual(seen[-1][1], MB)
            self.assertEqual(st._checkpoint_was, st.checkpoint_bytes)
            st.run_on(None)
            st.remember_heard({})
            self.assertEqual(seen[-1][0], seen[-1][1])


class SilentTest(unittest.TestCase):
    """For how long a server's disk is taken to have done nothing."""

    def test_since_when(self) -> None:
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root, True)
        s = Server(1, {1: ("127.0.0.1", 1)}, ready(root + "/1", 1), KV(), copy_limit=5.0)
        s._loop = mock.Mock()
        s._loop.time.return_value = 110.0
        #   role, runs, began, last did something: silent for, past copy_limit
        for role, runs, began, did, silent, past in (
            ("follower", True, 100.0, -math.inf, 10.0, True),
            ("follower", True, 100.0, 99.0, 10.0, True),  # before it: that says nothing of this one
            ("follower", True, 100.0, 104.0, 6.0, True),
            ("candidate", True, 100.0, 109.0, 1.0, True),  # it works, and still keeps no leader in office: others may go on without it
            ("leader", True, 100.0, 109.0, 10.0, True),  # it gives way, and says why
            ("follower", True, 106.0, -math.inf, 4.0, False),
            ("leader", False, 100.0, -math.inf, 0.0, False),
            (None, True, 100.0, 104.0, 6.0, True),  # no node yet
        ):
            with self.subTest(role=role, runs=runs, began=began, did=did):
                s.node = None if role is None else mock.Mock()
                if s.node is not None:
                    s.node.view.return_value.role = role
                s._sync_running, s._sync_started, s._disk_did = runs, began, did
                self.assertEqual((s.disk_silent(110.0), s._disk_hung()), (silent, past))


class FollowerTest(unittest.IsolatedAsyncioTestCase):
    """Two servers of three are up, and the follower writes a snapshot of 3 MB, which takes longer than copy_limit."""

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.stuck_at: Optional[int] = None
        self.parts = self.whose = 0
        self.slow = False
        real = storage_module._full_sync

        def sync(fd: int, mode: str = "full") -> None:
            if self.slow and threading.current_thread().name.startswith(f"raft-disk-{self.whose}_") and stat.S_ISREG(os.fstat(fd).st_mode) and os.fstat(fd).st_size >= MB // 4:
                self.parts += 1
                time.sleep(0.4)
                while self.parts == self.stuck_at and self.slow:
                    time.sleep(0.02)
            real(fd, "fsync")

        patcher = mock.patch.object(storage_module, "_full_sync", sync)
        patcher.start()
        self.addCleanup(patcher.stop)
        part = mock.patch.object(storage_module, "PART", MB // 4)
        part.start()
        self.addCleanup(part.stop)
        quick = mock.patch.object(storage_module, "PART_QUICK", 0.1)  # so they stay as short
        quick.start()
        self.addCleanup(quick.stop)

    async def run_one(self) -> tuple[Server, Server, int]:
        self.c = c = Cluster([1, 2, 3], self.root, election_timeout_min_ms=500, election_timeout_max_ms=1000, server={"copy_limit": 1.5})

        async def stop() -> None:
            self.slow = False
            for i in list(c.servers):
                await c.stop(i)

        self.addAsyncCleanup(stop)
        for i in (1, 2):
            await c.start(i)
        lead = await c.leader()
        other = c.servers[3 - lead.id]
        for i in range(12):
            await lead.propose({"k": f"k{i}", "v": "x" * (MB // 4)}, timeout=20)
        await until(lambda: other.view().last_applied == lead.view().last_applied)
        term = lead.view().term
        self.whose, self.slow = other.id, True
        return lead, other, term

    async def test_while_its_disk_works_nobody_calls_it_hung(self) -> None:
        _, other, _ = await self.run_one()
        shot = asyncio.ensure_future(other.take_snapshot(timeout=30))
        with self.assertNoLogs("raft_kv", "ERROR"):
            await until(lambda: other._sync_running)
            t, why, silent = time.monotonic(), list[str](), 0.0
            while not shot.done():
                why += health(other, 10).why
                silent = max(silent, other.disk_silent(other.now()))
                await asyncio.sleep(0.05)
            took = time.monotonic() - t
        self.assertGreater(took, 2.5)  # well over copy_limit
        self.assertGreater(self.parts, 4)
        self.assertLess(silent, 1.5)
        self.assertNotIn("its disk does not answer", why)

    async def test_one_that_stops_in_the_middle_is(self) -> None:
        self.stuck_at = 3
        _, other, _ = await self.run_one()
        shot = asyncio.ensure_future(other.take_snapshot(timeout=30))
        with self.assertLogs("raft_kv", "ERROR") as said:
            await until(lambda: self.parts == 3, 10)
            await until(lambda: "its disk does not answer" in health(other, 10).why, 10)
            await until(lambda: any("has not answered a sync" in x for x in said.output), 10)
        self.slow = False
        await asyncio.gather(shot, return_exceptions=True)

    async def test_a_leader_writes_its_own_as_one(self) -> None:
        lead, _, _ = await self.run_one()
        self.whose = lead.id
        await lead.take_snapshot(timeout=30)
        self.assertEqual(self.parts, 1)


if __name__ == "__main__":
    unittest.main()
