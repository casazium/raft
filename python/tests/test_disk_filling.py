"""A disk that fills is told of before it is full (DECISIONS.md, "A disk that fills is told of"): in the log, the metrics and the status."""

import asyncio
import contextlib
import errno
import os
import shutil
import tempfile
import threading
import time
import types
import unittest
from typing import Any, Callable, Optional
from unittest import mock

from raft_kv import storage
from raft_kv.__main__ import _show
from raft_kv.admin import MOST, Admin, _sound
from raft_kv.errors import RaftError
from raft_kv.events import AGAIN, BURST, EVERY, amount
from raft_kv.server import ROOM_EVERY
from raft_kv.storage import ROOM_LOW, Room, Storage

from .dirs import ready
from .test_admin import LED
from .test_events import Record, Stand, keep
from .test_full_disk import entry
from .test_metrics import _Servers, parse
from .test_operations import ALERTS
from .test_transport import until

GB = 10**9


class Says:
    """`os`, as raft_kv.storage sees it, whose file system says what it is told to: so many blocks of 1,000 bytes free to this user, of so many."""

    def __init__(self, free: int, blocks: int) -> None:
        self.free, self.blocks, self.fails, self.asked = free, blocks, False, 0

    def __getattr__(self, name: str) -> Any:
        return getattr(os, name)

    def statvfs(self, path: str) -> Any:
        self.asked += 1
        if self.fails:
            raise OSError(errno.EIO, "Input/output error")
        # f_bfree has what only root may use, and f_bsize is what it likes to be read in.
        return types.SimpleNamespace(f_bavail=self.free, f_bfree=self.free + 7, f_blocks=self.blocks, f_frsize=1000, f_bsize=4096)

    def on(self) -> Any:
        return mock.patch.object(storage, "os", self)


class RoomTest(unittest.TestCase):
    """What a directory's storage knows of the room it has, and how much it wants."""

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.dir = ready(os.path.join(self.root, "d"), 1)

    def opened(self) -> Storage:
        s = Storage(self.dir, 1, "fsync")
        s.open()
        self.addCleanup(s.close)
        return s

    def reopened(self, s: Storage) -> Storage:
        s.close()
        s.open()
        return s

    def look(self, s: Storage) -> Optional[Room]:
        """What it knows once a look is done."""
        s.look_at_room()
        end = time.monotonic() + 5
        while s._looking:
            self.assertLess(time.monotonic(), end)
            time.sleep(0.001)
        return s.room

    def both(self, room: Optional[Room]) -> Optional[tuple[int, int]]:
        return None if room is None else (room.free, room.size)

    def test_it_knows_the_room_once_open_and_what_it_is_then_with_each_look(self) -> None:
        disk = Says(5, 90)
        with disk.on():
            s = Storage(self.dir, 1, "fsync")
            self.assertEqual((self.look(s), disk.asked), (None, 0))  # not open yet: nothing is asked
            s.open()
            self.assertEqual(self.both(s.room), (5000, 90_000))
            disk.free = 4
            self.assertEqual(self.both(s.room), (5000, 90_000))
            self.assertEqual(self.both(self.look(s)), (4000, 90_000))
            s.close()
            asked = disk.asked
            self.look(s)
            self.assertEqual(disk.asked, asked)

    def test_the_real_one_is_what_the_system_says(self) -> None:
        room, d = self.opened().room, shutil.disk_usage(self.dir)
        assert room is not None
        self.assertEqual(room.size, d.total)
        self.assertAlmostEqual(room.free, d.free, delta=GB)  # others write there too

    def test_what_cannot_be_told_is_not_known_and_is_no_fault(self) -> None:
        disk = Says(5, 90)
        with disk.on():
            s = self.opened()
            disk.fails = True
            self.assertIsNone(self.look(s))
            s.persist(entry(1))  # it writes on
            s.sync()
            disk.fails = False
            self.assertEqual(self.both(self.look(s)), (5000, 90_000))
            for free, blocks, want in ((0, 0, None), (0, 90, (0, 90_000)), (90, 90, (90_000, 90_000)), (91, 90, None), (-1, 90, None)):  # 0 of all is what some file systems say
                with self.subTest(free=free, blocks=blocks):
                    disk.free, disk.blocks = free, blocks
                    self.assertEqual(self.both(self.look(s)), want)
            disk.fails = True
            self.assertIsNone(self.reopened(s).room)

    def test_nothing_waits_for_a_disk_that_does_not_answer_and_it_is_not_asked_again(self) -> None:
        disk, go, there = Says(5, 90), threading.Event(), threading.Event()
        real = disk.statvfs

        def hangs(path: str) -> Any:
            there.set()
            self.assertTrue(go.wait(10))
            return real(path)

        self.addCleanup(go.set)
        with disk.on():
            s = self.opened()
            setattr(disk, "statvfs", hangs)
            before = threading.active_count()
            for _ in range(3):
                s.look_at_room()
            self.assertTrue(there.wait(5))
            self.assertEqual(threading.active_count(), before + 1)
            self.assertTrue(next(t for t in threading.enumerate() if t.name == "raft-room-1").daemon)  # so the program can end
            s.persist(entry(1))
            s.sync()
            self.assertEqual((self.both(s.room), go.is_set()), ((5000, 90_000), False))  # what it said last
            disk.free = 3
            go.set()
            self.assertEqual(self.both(self.look_done(s)), (3000, 90_000))
            disk.free = 2
            self.assertEqual(self.both(self.look(s)), (2000, 90_000))

    def look_done(self, s: Storage) -> Optional[Room]:
        with mock.patch.object(s, "look_at_room"):
            return self.look(s)

    def test_with_no_thread_to_be_had_it_asks_another_time(self) -> None:
        disk = Says(5, 90)
        with disk.on():
            s = self.opened()
            disk.free = 4
            with mock.patch("threading.Thread.start", side_effect=RuntimeError("can't start new thread")):
                self.assertEqual(self.both(self.look(s)), (5000, 90_000))
            self.assertEqual(self.both(self.look(s)), (4000, 90_000))

    def test_a_snapshot_that_is_being_written_is_not_looked_at(self) -> None:
        disk = Says(5, 90)
        snapshot: Any = {"snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": "d"}}
        with disk.on():
            s = self.opened()
            s.persist(entry(1))
            queue: list[Callable[[], None]] = []
            s.run_on(queue.append)
            s.persist(snapshot)
            disk.free, asked = 1, disk.asked
            self.assertEqual((self.both(self.look(s)), disk.asked), ((5000, 90_000), asked))  # it could be written before the answer is there
            queue.pop()()
            disk.free = 4
            self.assertEqual(self.both(self.look(s)), (4000, 90_000))
            real = disk.statvfs

            def meanwhile(path: str) -> Any:
                s.persist({"snapshot": {**snapshot["snapshot"], "lastIncludedIndex": 2}})
                return real(path)

            s.persist(entry(2))
            disk.free = 1
            with mock.patch.object(disk, "statvfs", meanwhile):
                self.assertEqual(self.both(self.look(s)), (4000, 90_000))  # one begun as it was asked
            s.run_on(None)

            def whole(path: str) -> Any:
                """One begun and done before the answer: the log that was reckoned with is gone."""
                s.persist({"snapshot": {**snapshot["snapshot"], "lastIncludedIndex": 3}})
                return real(path)

            s = self.reopened(s)
            disk.free = 3
            with mock.patch.object(disk, "statvfs", whole):
                self.assertEqual(self.both(self.look(s)), (1000, 90_000))
            self.assertEqual(self.both(self.look(s)), (3000, 90_000))
            disk.free = 1
            self.assertEqual(self.both(self.look(self.reopened(s))), (1000, 90_000))  # and one never written, of the last time it was open, keeps it from nothing

    def wants(self, s: Storage) -> int:
        room = self.look(s)
        assert room is not None
        return room.wanted

    def test_it_wants_room_for_two_snapshots_of_all_there_is(self) -> None:
        def log(i: int, n: int) -> Any:
            return {"log": {"from": i, "entries": [{"term": 1, "command": "x" * n}]}}

        def snapshot(i: int, n: int) -> Any:
            return {"snapshot": {"lastIncludedIndex": i, "lastIncludedTerm": 1, "config": [1], "data": "d" * n}}

        with Says(9, 10).on():  # of so small a disk a tenth is less than what there is
            s = self.opened()
            s.persist(log(1, 5000))
            full = s.log_bytes
            self.assertGreater(full, 5000)
            self.assertEqual(self.wants(s), 2 * (s.checkpoint_bytes + full))
            assert s.room is not None
            self.assertEqual((s.room.checkpoint, s.room.log), (s.checkpoint_bytes, full))
            s.persist(snapshot(1, 3000))
            self.assertGreater(s.checkpoint_bytes, 3000)
            two = 2 * (s.checkpoint_bytes + full)
            self.assertEqual((s.log_bytes, self.wants(s)), (0, two + full))  # the log will be as long again, and takes that room first
            self.assertEqual((s.room.checkpoint, s.room.log), (s.checkpoint_bytes, full))
            s.persist(log(2, 100))
            self.assertEqual(self.wants(s), two + full - s.log_bytes)  # as much less as there is free
            s.persist(log(3, 9000))
            self.assertEqual(self.wants(s), 2 * (s.checkpoint_bytes + s.log_bytes))
            full = s.log_bytes
            self.assertEqual(self.wants(self.reopened(s)), 2 * (s.checkpoint_bytes + full))
            s.persist(snapshot(3, 3000))
            s.persist(log(4, 700))
            full = s.log_bytes
            s.persist(snapshot(4, 3000))
            self.assertEqual(self.wants(s), 2 * (s.checkpoint_bytes + full) + full)  # the last, not the longest there ever was
            self.assertEqual(self.wants(self.reopened(s)), 2 * s.checkpoint_bytes)  # what that came to is not on the disk

    def test_and_at_the_least_a_gibibyte_or_a_tenth_of_a_small_disk(self) -> None:
        disk = Says(5, 100_000)
        with disk.on():
            s = self.opened()
            self.assertEqual(self.wants(s), 10_000_000)
            disk.blocks = 20_000_000
            self.assertEqual((self.wants(s), ROOM_LOW), (1 << 30, 1 << 30))


class ToldTest(unittest.TestCase):
    """What the log says, and when."""

    def stand(self) -> Stand:
        s = Stand(self)
        s.storage.path = "/data"
        return s

    def at(self, s: Stand, free: Optional[int], seconds: float = 1.0) -> list[Record]:
        s.storage.room = None if free is None else Room(free, 50_000, 1000, 777, 23_400)
        return [r for r in s.tick(seconds) if r["event"].startswith("disk_")]

    def test_it_is_said_below_what_is_wanted_with_the_numbers(self) -> None:
        s = self.stand()
        self.assertEqual(self.at(s, 1000), [])
        (r,) = self.at(s, 999)
        self.assertEqual({k: r[k] for k in ("event", "level", "path", "free", "size", "wanted")},
                         {"event": "disk_filling", "level": "WARNING", "path": "/data", "free": 999, "size": 50_000, "wanted": 1000})
        self.assertEqual(r["text"], "server 1: the disk holding /data has 999 bytes free, less than the 1.0 kB it should: a new snapshot is written beside the last one, of 777 bytes, "
                                    "and the log, which comes to 23.4 kB, and can be as large as both. Without room for it, or for the log, this server stops: make room")

    def test_again_with_half_of_it_gone_and_each_day(self) -> None:
        s = self.stand()
        self.assertEqual(len(self.at(s, 800)), 1)
        self.assertEqual(self.at(s, 401), [])
        self.assertEqual([r["free"] for r in self.at(s, 400)], [400])
        self.assertEqual(self.at(s, 201) + self.at(s, 900), [])
        self.assertEqual(self.at(s, 900, AGAIN - 3), [])
        self.assertEqual([r["free"] for r in self.at(s, 900, 1)], [900])  # a day after it was last said
        self.assertEqual(self.at(s, 451), [])
        self.assertEqual([r["free"] for r in self.at(s, 450)], [450])  # half of what it was then
        self.assertEqual([len(self.at(s, 0)) for _ in range(5)], [1, 0, 0, 0, 0])  # half of nothing is not less

    def test_what_comes_and_goes_there_does_not_have_it_said_again(self) -> None:
        s = self.stand()
        self.assertEqual(sum(len(self.at(s, free)) for _ in range(50) for free in (900, 1999)), 1)
        self.assertEqual(self.at(s, 1500, AGAIN), [])  # nor each day while there is enough

    def test_room_made_ends_it_and_the_next_time_is_told_of_at_once(self) -> None:
        s = self.stand()
        self.assertEqual(len(self.at(s, 900)), 1)
        self.assertEqual(self.at(s, 2000), [])
        self.assertEqual(len(self.at(s, 900)), 1)

    def test_that_it_cannot_be_told_is_said_once(self) -> None:
        s = self.stand()
        self.assertEqual(len(self.at(s, 900)), 1)
        (r,) = self.at(s, None)
        self.assertEqual((r["event"], r["level"], r["path"]), ("disk_untold", "WARNING", "/data"))
        self.assertEqual(r["text"], "server 1: cannot tell how much room the disk holding /data has, and will not warn before it is full: see to it yourself")
        self.assertEqual(self.at(s, None, AGAIN / 2) + self.at(s, 900) + self.at(s, None), [])  # and it takes nothing back

    def test_a_fault_in_it_holds_back_no_other_event(self) -> None:
        s = self.stand()
        del s.storage.room
        for _ in range(BURST + 1):
            s.e.say(20, "x", "y")
        s.log.all.clear()
        self.assertEqual([r["event"] for r in s.tick(EVERY) if r.get("event") == "x"], ["x"])

    def test_bytes_in_words(self) -> None:
        self.assertEqual([amount(n) for n in (0, 999, 1000, 1240, 99_400, 99_600, 999_400, 999_600, 42_000_000, 5 * GB, 2.5e12, 9e18)],
                         ["0 bytes", "999 bytes", "1.0 kB", "1.2 kB", "99.4 kB", "100 kB", "999 kB", "1.0 MB", "42.0 MB", "5.0 GB", "2.5 TB", "9000000 TB"])


class ServerTest(_Servers):
    """On servers that run."""

    async def test_a_server_tells_of_it_everywhere_and_room_ends_it(self) -> None:
        await self.tells(disk_thread=True)

    async def test_so_does_one_without_a_thread_for_its_disk(self) -> None:
        await self.tells(disk_thread=False)

    async def tells(self, disk_thread: bool) -> None:
        disk, log = Says(50 * 10**6, 100 * 10**6), keep(self)
        with disk.on():
            s = await self.alone(admins="anyone", disk_thread=disk_thread)
            await self.told(s, disk, lambda: [r for r in log.all if r["event"] == "disk_filling"])
            await s.stop()

    async def told(self, s: Any, disk: Says, said: Callable[[], list[Record]]) -> None:
        fires = ALERTS["DiskFilling"][2]
        assert fires is not None

        def page() -> dict[str, float]:
            return parse(s.metrics_text())[0]

        got = {k: v for k, v in page().items() if k.startswith("raft_disk") and k.endswith("_bytes")}
        self.assertEqual(got, {"raft_disk_free_bytes": 50 * GB, "raft_disk_size_bytes": 100 * GB, "raft_disk_wanted_bytes": 1 << 30})
        self.assertEqual((said(), fires([page()])), ([], False))
        async with Admin([s.addresses[s.id]]) as a:
            self.assertNotIn("make room", "\n".join(_show(await a.status())[0]))
            asked = disk.asked
            await asyncio.sleep(1.5)
            self.assertLessEqual(disk.asked - asked, 3)  # it is asked now and then, not on every tick, of which there were 15
            disk.free = 10**6
            await until(lambda: bool(said()))
            self.assertEqual([(r["server"], r["free"], r["path"]) for r in said()], [(s.id, GB, s.storage.path)])
            self.assertEqual((page()["raft_disk_free_bytes"], fires([page()])), (GB, True))
            self.assertEqual(s.status()["disk"], {"free": GB, "size": 100 * GB, "wanted": 1 << 30})
            with mock.patch.object(s.storage, "room", Room(1, 2, 3, 4, 5)):
                self.assertEqual((s.status()["disk"], page()["raft_disk_wanted_bytes"]), ({"free": 1, "size": 2, "wanted": 3}, 3))
            lines, well = _show(await a.status())
            self.assertIn(f"server {s.id}: its disk has 1.0 GB free of 100 GB, and should have 1.1 GB: make room", lines)
            self.assertTrue(well and s.health().ready)  # it is of use until it is full, and may be so for days
            disk.free = 60 * 10**6
            await until(lambda: page()["raft_disk_free_bytes"] == 60 * GB)
            self.assertNotIn("make room", "\n".join(_show(await a.status())[0]))
            disk.fails = True
            await until(lambda: "raft_disk_free_bytes" not in page())
            self.assertFalse([k for k in page() if k.startswith("raft_disk") and k.endswith("_bytes")])
            self.assertIsNone(s.status()["disk"])
            self.assertEqual(await s.propose({"op": "set", "k": "a", "v": 1}), None)
        self.assertEqual(ROOM_EVERY, 1.0)

    async def test_a_disk_that_does_not_answer_holds_up_neither_the_loop_nor_stop(self) -> None:
        for disk_thread in (True, False):
            with self.subTest(disk_thread=disk_thread):
                go = threading.Event()
                self.addCleanup(go.set)
                s = self.server(i=1, disk_thread=disk_thread)
                await s.start()
                await until(lambda: s.view().role == "leader")
                there = threading.Event()

                def hangs(path: str) -> Any:
                    there.set()
                    go.wait(20)
                    raise OSError(errno.EIO, "Input/output error")

                disk = Says(5, 90)
                setattr(disk, "statvfs", hangs)
                with disk.on():
                    await until(there.is_set)
                    self.assertIsNone(await asyncio.wait_for(s.propose({"op": "set", "k": f"{disk_thread}", "v": 1}), 5))
                    await asyncio.wait_for(s.stop(), 5)
                    self.assertFalse(go.is_set())
                    go.set()

    async def test_a_disk_is_as_full_before_a_snapshot_as_after(self) -> None:
        size, seen = 3_000_000, list[bool]()

        def held(path: str) -> int:
            n = 0
            for name in os.listdir(path):
                with contextlib.suppress(OSError):
                    n += os.path.getsize(os.path.join(path, name))
            return n

        disk = Says(0, 0)
        setattr(disk, "statvfs", lambda path: types.SimpleNamespace(f_bavail=size - held(path), f_blocks=size, f_frsize=1))
        with disk.on():
            s = await self.alone()

            async def overwrite(writes: int) -> None:
                """100 kB, over and over, with a log of up to four times that."""
                for i in range(writes):
                    await s.propose({"op": "set", "k": f"k{i % 10}", "v": "x" * 10_000})
                    s.storage.look_at_room()
                    await asyncio.sleep(0.002)
                    room = s.storage.room
                    assert room is not None
                    seen.append(room.free < room.wanted)

            await overwrite(200)
            for size, want in ((1_300_000, True), (1_900_000, False)):  # between the two, too little by the log's length at one time and enough at another
                await until(lambda: not s.storage._looking, 5)  # one that was begun before may yet say what the size was
                s.storage.look_at_room()
                await until(lambda: not s.storage._looking, 5)
                seen.clear()
                before = s.storage.checkpoints
                await overwrite(200)
                self.assertGreater(s.storage.checkpoints, before + 2)
                self.assertEqual(set(seen), {want}, size)


class ShownTest(unittest.TestCase):
    """What `status` prints of it."""

    def lines(self, **more: Any) -> tuple[list[str], bool]:
        return _show([(("h", 1), _sound({**LED, "voters": [1], **more}))])

    def test_a_disk_with_too_little_and_no_other(self) -> None:
        plain = self.lines()
        ok = {"free": 1000, "size": 9000, "wanted": 1000}
        self.assertEqual(self.lines(disk=None), plain)
        self.assertEqual(self.lines(disk=ok), plain)
        more, well = self.lines(disk={**ok, "free": 999})
        self.assertTrue(well)
        self.assertEqual([x for x in more if x not in plain[0]], ["server 1: its disk has 999 bytes free of 9.0 kB, and should have 1.0 kB: make room"])
        more, _ = self.lines(disk={**ok, "free": 0}, role="follower")
        self.assertTrue(any("its disk has 0 bytes free" in x for x in more))  # with no leader too

    def test_one_that_makes_no_sense_is_no_status(self) -> None:
        ok = {"free": 0, "size": MOST, "wanted": MOST}
        self.lines(disk=ok)
        bad: list[Any] = [3, [], {}, *({k: v for k, v in ok.items() if k != gone} for gone in ok),
                          *({**ok, k: v} for k in ok for v in (-1, MOST + 1, 1.5, None, True, "x"))]
        for b in bad:
            with self.subTest(b), self.assertRaisesRegex(RaftError, "cannot be read: disk"):
                self.lines(disk=b)


if __name__ == "__main__":
    unittest.main()
