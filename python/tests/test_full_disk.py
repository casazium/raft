"""A full disk (DECISIONS.md, "A full disk"): the server stops, says why, and loses nothing it answered for."""

import asyncio
import concurrent.futures
import contextlib
import errno
import fcntl
import io
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from typing import Any, Iterator, Optional
from unittest import mock

from raft_kv import storage
from raft_kv.__main__ import main
from raft_kv.storage import DiskFull, Storage, StorageError, init_directory, read_frames

from .test_server import Cluster
from .test_transport import until

SAFE = "is full \\(.*\\); what was synced there is safe"


class SmallDisk:
    """`os`, as raft_kv.storage sees it, with room for `room` more bytes in files under `root`: a
    write past it is cut short, as a real one is, and the next fails. With no room, making a file or
    a directory fails too if `names` is set (APFS; HFS+ still had room for a name)."""

    def __init__(self, root: str, room: float = float("inf"), names: bool = False, err: int = errno.ENOSPC) -> None:
        self.root, self.room, self.names, self.err = os.path.abspath(root), room, names, err
        self.fds: set[int] = set()
        self.failures = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(os, name)

    def _mine(self, path: str) -> bool:
        return os.path.abspath(path).startswith(self.root)

    def _fail(self, *a: Any) -> OSError:
        self.failures += 1
        return OSError(self.err, os.strerror(self.err), *a)

    def open(self, path: str, flags: int, mode: int = 0o777) -> int:
        if self._mine(path) and self.names and self.room <= 0 and flags & os.O_CREAT and not os.path.exists(path):
            raise self._fail(path)
        fd = os.open(path, flags, mode)
        if self._mine(path):
            self.fds.add(fd)
        return fd

    def makedirs(self, path: str, mode: int = 0o777, exist_ok: bool = False) -> None:
        if self._mine(path) and self.names and self.room <= 0 and not os.path.exists(path):
            raise self._fail(path)
        os.makedirs(path, mode, exist_ok=exist_ok)

    def close(self, fd: int) -> None:
        self.fds.discard(fd)
        os.close(fd)

    def write(self, fd: int, data: Any) -> int:
        if fd not in self.fds:
            return os.write(fd, data)
        if self.grows(fd, len(data)) == 0:
            return os.write(fd, data)
        if self.room <= 0:
            raise self._fail()
        n = os.write(fd, data[: int(min(self.room, len(data)))])
        self.room -= n
        return n

    def grows(self, fd: int, n: int) -> int:
        """How many of n bytes written now need room: on HFS+ those past the end of the file, on APFS,
        which writes every byte somewhere new, all of them."""
        if self.names or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_APPEND:
            return n
        return max(0, os.lseek(fd, 0, os.SEEK_CUR) + n - os.fstat(fd).st_size)

    def on(self) -> Any:
        return mock.patch.object(storage, "os", self)


class ForgetfulDisk(SmallDisk):
    """A disk that remembers which bytes of each file a flush took. A flush that fails (the
    `fail`th, from 1) takes nothing, and the next does not try those bytes again unless they are
    written again: what Linux does with a page whose write-back failed."""

    def __init__(self, root: str, fail: int = 0) -> None:
        super().__init__(root)
        self.fail, self.flushes = fail, 0
        self.paths: dict[int, str] = {}
        self.dirty: dict[str, set[int]] = {}
        self.taken: dict[str, set[int]] = {}

    def open(self, path: str, flags: int, mode: int = 0o777) -> int:
        fd = super().open(path, flags, mode)
        self.paths[fd] = os.path.abspath(path)
        return fd

    def write(self, fd: int, data: Any) -> int:
        at = os.fstat(fd).st_size if fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_APPEND else os.lseek(fd, 0, os.SEEK_CUR)
        n = super().write(fd, data)
        for seen in (self.dirty, self.taken):
            seen.setdefault(self.paths[fd], set())
        self.dirty[self.paths[fd]] |= set(range(at, at + n))
        self.taken[self.paths[fd]] -= set(range(at, at + n))
        return n

    def fsync(self, fd: int) -> None:
        self.flushes += 1
        dirty = self.dirty.pop(self.paths[fd], set())
        if self.flushes == self.fail:
            raise OSError(errno.EIO, "Input/output error")
        self.taken.setdefault(self.paths[fd], set()).update(dirty)


def entry(i: int) -> dict[str, Any]:
    return {"log": {"from": i, "entries": [{"term": 1, "command": i}]}}


#: A run of a server's storage: two entries, a snapshot, and two entries after it, synced one by one.
STEPS: list[dict[str, Any]] = [
    {"termVote": {"currentTerm": 1, "votedFor": 1}}, entry(1), entry(2),
    {"snapshot": {"lastIncludedIndex": 2, "lastIncludedTerm": 1, "config": [1], "data": "d"}}, entry(3), entry(4)]


def after(n: int) -> Optional[dict[str, Any]]:
    s = None
    for r in STEPS[:n]:
        s = storage._fold(s, json.loads(json.dumps(r)))
    return json.loads(json.dumps(s)) if s is not None else None


class FullDiskStorageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def dir(self, name: str) -> str:
        return os.path.join(self.root, name)

    def run_steps(self, d: str, disk: SmallDisk, threaded: bool) -> tuple[int, Optional[BaseException]]:
        """How many STEPS were synced before the disk filled, and what the caller was told."""
        s = Storage(d, 1, "fsync")
        pool = concurrent.futures.ThreadPoolExecutor(1) if threaded else None
        done = 0
        try:
            s.open()
            if pool is not None:
                s.run_on(pool.submit)
            for r in STEPS:
                s.persist(json.loads(json.dumps(r)))
                f = s.sync()
                if f is not None:
                    f.result()
                done += 1
            return done, None
        except BaseException as e:
            return done, e
        finally:
            s.close()
            if pool is not None:
                pool.shutdown()

    def test_wherever_the_disk_fills_what_was_synced_opens_and_more_can_be_written(self) -> None:
        # The room swept over every byte the run writes: a disk that fills in a frame's header, in
        # its payload, in a sync mark, in the checkpoint's .tmp and between them all.
        states = [after(n) for n in range(len(STEPS) + 1)]
        whole = SmallDisk(self.root)
        init_directory(self.dir("whole"), 1, "fsync")
        whole.room = 1 << 20
        with whole.on():
            self.assertEqual(self.run_steps(self.dir("whole"), whole, False), (len(STEPS), None))
        used = int((1 << 20) - whole.room)
        self.assertGreater(used, 500)
        seen: set[int] = set()
        refused = 0
        for threaded in (False, True):
            for names in (False, True):
                for room in range(0, used, 1 if not threaded and not names else 7):
                    with self.subTest(threaded=threaded, names=names, room=room):
                        d = self.dir(f"{threaded}-{names}-{room}")
                        init_directory(d, 1, "fsync")
                        disk = SmallDisk(d, room, names)
                        with disk.on():
                            done, e = self.run_steps(d, disk, threaded)
                            self.assertIsInstance(e, DiskFull)
                            self.assertRegex(str(e), f"^the disk holding {d} {SAFE}$")
                            self.assertLess(done, len(STEPS))
                            self.assertEqual(disk.failures, 1)  # nothing is written after the first
                            seen.add(done)
                            # Still full, it opens, with everything synced, and at most the one more
                            # record that was written whole and not yet answered for. That one is
                            # written again first, so with no room even for that it does not open.
                            disk.room = 0
                            s = Storage(d, 1, "fsync")
                            try:
                                self.assertIn(s.open(), states[done:done + 2])
                            except DiskFull:
                                self.assertTrue(names)
                                refused += 1
                            s.close()
                        # With room again it goes on from there.
                        s = Storage(d, 1, "fsync")
                        got = states.index(s.open())
                        self.assertIn(got, (done, done + 1))
                        for r in STEPS[got:]:
                            s.persist(json.loads(json.dumps(r)))
                            s.sync()
                        s.close()
                        s = Storage(d, 1, "fsync")
                        self.assertEqual(s.open(), states[-1])
                        s.close()
                        shutil.rmtree(d)
        self.assertEqual(seen, set(range(len(STEPS))))  # it filled during every step
        self.assertGreater(refused, 0)

    def test_after_a_write_fails_inline_nothing_more_is_written_until_it_is_opened_again(self) -> None:
        # Written past the torn frame and synced, the later record's mark said the torn bytes were
        # on the disk, and the directory never opened again.
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        disk = SmallDisk(d)
        with disk.on():
            s = Storage(d, 1, "fsync")
            s.open()
            s.persist(entry(1))
            s.sync()
            disk.room = 10
            with self.assertRaises(DiskFull) as first:
                s.persist(entry(2))
            self.assertIsInstance(first.exception.__cause__, OSError)
            disk.room = 1 << 20  # room again
            size = os.path.getsize(s._file("log", 0))
            for again in (lambda: s.persist(entry(3)), s.sync):
                with self.assertRaisesRegex(DiskFull, f"^the disk holding {d} {SAFE}$"):
                    again()
            self.assertEqual(os.path.getsize(s._file("log", 0)), size)
            s.close()
            state = s.open()  # the same Storage, opened again, writes again
            assert state is not None
            self.assertEqual([e["command"] for e in state["log"]], [1])
            self.assertEqual(s.truncated, (10, "a partial frame header"))
            s.persist(entry(2))
            s.sync()
            s.close()

    def test_what_opening_gives_back_is_on_the_disk_whatever_was_not_flushed(self) -> None:
        # Before, opening took every whole frame it could read for durable. One whose flush had
        # failed, or that no flush had reached, came back from the OS's cache, and the server
        # answered for it with nothing left to sync: a power cut then lost an entry or a vote.
        for fail in range(6):  # 0: no flush fails, but the last records are never flushed
            with self.subTest(fail=fail):
                d = self.dir(str(fail))
                init_directory(d, 1, "fsync")
                disk = ForgetfulDisk(d)
                with disk.on():
                    s = Storage(d, 1, "fsync")
                    s.open()
                    disk.flushes, disk.fail = 0, fail
                    wrote = 0
                    with contextlib.suppress(OSError):
                        for i in range(1, 11):
                            s.persist(entry(i))
                            wrote = i
                            if i % 2 == 0 and i < 10:
                                s.sync()
                    s.close()
                    disk.fail = 0
                    s = Storage(d, 1, "fsync")
                    state = s.open()
                    assert state is not None
                    self.assertEqual([e["command"] for e in state["log"]], list(range(1, wrote + 1)))
                    path = os.path.abspath(s._file("log", 0))
                    s.close()
                with open(path, "rb") as f:
                    data = f.read()
                at = 0
                for p in read_frames(data)[0]:
                    end = at + 12 + len(p)
                    if b"synced" not in p:
                        self.assertLessEqual(set(range(at, end)), disk.taken[path], f"{p!r} is not on the disk")
                    at = end

    def test_no_mark_covers_bytes_that_a_failed_flush_left_off_the_disk(self) -> None:
        # The last mark is waited for by no one, so it may be off the disk when an open cuts a torn
        # tail after it and the flush fails. The next open found every record synced and no tail,
        # and left it so: the mark after it then claimed a hole, and a power cut lost what followed.
        for torn in (True, False):  # False: the flush of a sync with nothing new fails instead
            with self.subTest(torn=torn):
                d = self.dir(str(torn))
                init_directory(d, 1, "fsync")
                disk = ForgetfulDisk(d)
                with disk.on():
                    s = Storage(d, 1, "fsync")
                    s.open()
                    s.persist(entry(1))
                    s.sync()
                    if torn:
                        disk.room = 10
                        with self.assertRaises(DiskFull):
                            s.persist(entry(2))
                        disk.room = 1 << 20
                    disk.fail = disk.flushes + 1
                    with self.assertRaisesRegex(OSError, "Input/output error"):
                        if torn:
                            s.close()
                            s.open()
                        else:
                            s.sync()
                    s.close()
                    s.open()
                    s.persist(entry(2))
                    s.sync()
                    path = os.path.abspath(s._file("log", 0))
                    s.close()
                with open(path, "rb") as f:
                    marks = [json.loads(p) for p in read_frames(f.read())[0] if b"synced" in p]
                self.assertEqual(set(range(marks[-1]["synced"])) - disk.taken[path], set())

    def test_a_directory_whose_records_were_all_synced_is_not_flushed_by_opening(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        disk = ForgetfulDisk(d)
        with disk.on():
            for k in range(2):
                s = Storage(d, 1, "fsync")
                s.open()
                if k == 0:
                    s.persist(entry(1))
                    s.sync()
                    disk.flushes = 0
                s.close()
            self.assertEqual(disk.flushes, 1)  # the directory's alone

    def test_a_torn_tail_is_cut_durably_even_when_every_record_was_synced(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        disk = ForgetfulDisk(d)
        with disk.on():
            s = Storage(d, 1, "fsync")
            s.open()
            s.persist(entry(1))
            s.sync()
            disk.room = 10
            with self.assertRaises(DiskFull):
                s.persist(entry(2))
            s.close()
            disk.flushes = 0
            s.open()
            self.assertEqual((s.truncated, disk.flushes), ((10, "a partial frame header"), 2))  # the log, the directory
            s.close()

    def test_a_flush_that_fails_while_opening_fails_the_open(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        s = Storage(d, 1, "fsync")
        s.open()
        s.persist(entry(1))  # never synced
        s.close()
        with ForgetfulDisk(d, fail=1).on():
            with self.assertRaisesRegex(OSError, "Input/output error"):
                s.open()
        state = s.open()  # and let the directory go
        assert state is not None
        self.assertEqual(len(state["log"]), 1)
        s.close()

    def test_an_open_that_is_refused_does_not_let_a_failed_storage_write_on(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        disk = SmallDisk(d)
        with disk.on():
            s = Storage(d, 1, "fsync")
            s.open()
            disk.room = 10
            with self.assertRaises(DiskFull):
                s.persist(entry(1))
            disk.room = 1 << 20
            with self.assertRaisesRegex(StorageError, "in use by another process"):
                s.open()
            with self.assertRaises(DiskFull):
                s.persist(entry(1))
            s.close()

    def test_another_error_is_not_called_a_full_disk(self) -> None:
        for err, full in ((errno.EDQUOT, True), (errno.EIO, False)):
            with self.subTest(err=errno.errorcode[err]):
                d = self.dir(str(err))
                init_directory(d, 1, "fsync")
                disk = SmallDisk(d, err=err)
                with disk.on():
                    s = Storage(d, 1, "fsync")
                    s.open()
                    disk.room = 0
                    with self.assertRaises(Exception) as got:
                        s.persist(entry(1))
                    self.assertEqual(type(got.exception), DiskFull if full else OSError)
                    with self.assertRaises(StorageError) as later:
                        s.sync()
                    self.assertEqual(type(later.exception), DiskFull if full else StorageError)
                    if not full:
                        self.assertEqual(str(later.exception), f"{d}: an earlier disk operation failed: {got.exception!r}")
                    self.assertIs(later.exception.__cause__, got.exception)
                    s.close()

    def test_a_flush_that_fails_is_not_asked_again_of_fsync(self) -> None:
        # fsync may say yes to what F_FULLFSYNC just said no to: a sync that failed was reported
        # done, and a vote or an entry answered for that the disk did not have.
        for err in (errno.EIO, errno.ENOSPC, errno.EDQUOT, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOTTY, errno.EINVAL, errno.ENXIO, errno.ENODEV,
                    errno.EBADF):
            unsupported = err in (errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOTTY, errno.EINVAL)
            with self.subTest(err=errno.errorcode[err]):
                fsyncs: list[int] = []
                with mock.patch.object(fcntl, "F_FULLFSYNC", 51, create=True), \
                        mock.patch.object(fcntl, "fcntl", side_effect=OSError(err, os.strerror(err))), \
                        mock.patch.object(os, "fsync", fsyncs.append):
                    if unsupported:
                        storage._full_sync(7, "full")
                    else:
                        with self.assertRaises(OSError) as got:
                            storage._full_sync(7, "full")
                        self.assertEqual(got.exception.errno, err)
                self.assertEqual(fsyncs, [7] if unsupported else [])

    def test_an_fsync_that_fails_is_a_flush_that_failed(self) -> None:
        for mode in ("fsync", "full"):  # full: where F_FULLFSYNC is not supported
            for err in (errno.EIO, errno.ENOSPC, errno.EDQUOT, errno.EINVAL):
                with self.subTest(mode=mode, err=errno.errorcode[err]), \
                        mock.patch.object(fcntl, "F_FULLFSYNC", 51, create=True), \
                        mock.patch.object(fcntl, "fcntl", side_effect=OSError(errno.ENOTSUP, "")), \
                        mock.patch.object(os, "fsync", side_effect=OSError(err, os.strerror(err))):
                    with self.assertRaises(OSError) as got:
                        storage._full_sync(7, mode)
                    self.assertEqual(got.exception.errno, err)

    def test_a_flush_with_no_room_fails_the_sync_and_writes_no_mark(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        s = Storage(d, 1, "full")
        s.open()
        s.persist(entry(1))
        with mock.patch.object(fcntl, "F_FULLFSYNC", 51, create=True), \
                mock.patch.object(fcntl, "fcntl", side_effect=OSError(errno.ENOSPC, "No space left on device")):
            with self.assertRaisesRegex(DiskFull, SAFE):
                s.sync()
        with open(s._file("log", 0), "rb") as f:
            self.assertEqual([json.loads(p) for p in read_frames(f.read())[0]], [entry(1)])
        s.close()

    def test_init_on_a_full_disk_says_so_and_can_be_run_again(self) -> None:
        whole = SmallDisk(self.root, 1 << 20)
        with whole.on():
            init_directory(self.dir("whole"), 1, "fsync")
        used = int((1 << 20) - whole.room)
        again = opened = 0
        for names in (False, True):
            for room in range(used):
                with self.subTest(names=names, room=room):
                    d = self.dir(f"{names}-{room}")
                    with SmallDisk(d, room, names).on():
                        with self.assertRaisesRegex(DiskFull, f"^the disk holding {d} {SAFE}$"):
                            init_directory(d, 1, "fsync")
                    # With room, either init makes it, or it holds a checkpoint and opens as it is.
                    if os.path.exists(os.path.join(d, f"checkpoint-{0:020d}")):
                        opened += 1
                    else:
                        init_directory(d, 1, "fsync")
                        again += 1
                    s = Storage(d, 1, "fsync")
                    self.assertIsNone(s.open())
                    s.close()
        self.assertGreater(again, 0)
        self.assertGreater(opened, 0)
        d = self.dir("cli")
        out, err = io.StringIO(), io.StringIO()
        with SmallDisk(d, 0, True).on(), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(main(["init", d, "1", "--sync-mode", "fsync"]), 1)
        self.assertEqual(out.getvalue(), "")
        self.assertRegex(err.getvalue(), f"^python -m raft_kv: the disk holding {d} {SAFE}\n$")

    def test_a_promise_or_a_peer_with_no_room_changes_nothing(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        disk = SmallDisk(d)
        with disk.on():
            s = Storage(d, 1, "fsync")
            s.open()
            disk.room = 5
            with self.assertRaisesRegex(DiskFull, SAFE):
                s.promise(300)
            with self.assertRaisesRegex(DiskFull, SAFE):
                s.remember_peer(2, "a" * 32)
            self.assertEqual((s.promised, s.peers), (0, {}))
            disk.room = 1 << 20  # neither stops the log, nor a later try
            s.persist(entry(1))
            s.sync()
            self.assertEqual(s.remember_peer(2, "b" * 32), "b" * 32)
            s.close()

    def test_a_directory_from_before_identity_opened_on_a_full_disk_says_so(self) -> None:
        d = self.dir("n")
        init_directory(d, 1, "fsync")
        os.unlink(os.path.join(d, "IDENTITY"))
        with SmallDisk(d, 0).on():
            with self.assertRaisesRegex(DiskFull, SAFE):
                Storage(d, 1, "fsync").open()
        s = Storage(d, 1, "fsync")  # let go, and none the worse
        s.open()
        self.assertEqual(len(s.dir_id), 32)
        s.close()


class FullDiskServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.c = Cluster([1, 2, 3], self.root)

    async def asyncTearDown(self) -> None:
        for i in list(self.c.servers):
            await self.c.stop(i)
        shutil.rmtree(self.root, True)

    @contextlib.contextmanager
    def errors(self) -> Iterator[list[logging.LogRecord]]:
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            yield logs.records

    async def fill(self, leads: bool, disk_thread: bool) -> None:
        """One server's disk fills under load: it stops and says why, the others go on, every
        write answered is kept, and with room it comes back."""
        c = self.c
        c.server_options = {"disk_thread": disk_thread}
        disk = SmallDisk(os.path.join(c.root, "1"))
        with disk.on(), self.errors() as errors:
            for i in c.ids:
                await c.start(i)
            c.servers[1 if leads else 2]._set_timer("election", 0)
            leader = await c.leader()
            s1 = c.servers[1]
            await until(lambda: len(s1.storage.peers) == 2)  # so that it is the log that fills
            for k in range(3):
                await c.propose({"k": f"a{k}", "v": k})
            if (leader.id == 1) != leads:  # another won first: this run tests the other role's words only
                await leader.transfer_leadership(1 if leads else 2)
                await until(lambda: (s1.view().role == "leader") == leads)
            disk.room = 300
            want = {f"a{k}": k for k in range(3)}
            for k in range(20):
                await c.propose({"k": f"b{k}", "v": k})
                want[f"b{k}"] = k
            await until(lambda: not s1.running)
            self.assertIsInstance(s1.failure, DiskFull)
            await s1.stop()
            self.assertEqual(await c.read(lambda sm: dict(sm.d)), want)
            self.assertEqual(len(errors), 1)
            self.assertRegex(errors[0].getMessage(),
                             f"^server 1: the disk holding {c.root}/1 {SAFE}\\. This server stops; make room on that "
                             "disk and start it again$")
            self.assertIsNone(errors[0].exc_info)
            # Room made, it starts again and catches up.
            disk.room = 1 << 20
            c.servers.pop(1)
            await c.start(1)
            await until(lambda: c.states()[1] == want)

    async def test_a_leader_whose_disk_fills_stops_and_comes_back_with_room(self) -> None:
        await self.fill(True, True)

    async def test_a_follower_whose_disk_fills_stops_and_comes_back_with_room(self) -> None:
        await self.fill(False, True)

    async def test_a_leader_whose_disk_fills_inline_stops_and_comes_back_with_room(self) -> None:
        await self.fill(True, False)

    async def test_peers_that_cannot_be_recorded_are_said_once_and_heard_once_there_is_room(self) -> None:
        # Before, this server ran on hearing neither of its peers, with nothing above debug level to
        # say so.
        c = self.c
        disk = SmallDisk(os.path.join(c.root, "1"))
        with disk.on(), self.errors() as errors:
            s1 = await c.start(1)
            disk.room = 0
            for i in (2, 3):
                await c.start(i)
            c.servers[2]._set_timer("election", 0)
            await until(lambda: s1.transport.rejected >= 6)  # each tried, and refused, more than once
            await c.propose({"k": "a", "v": 1})
            self.assertTrue(s1.running)
            self.assertIsNone(s1.failure)
            self.assertEqual((s1.storage.peers, s1.transport.received), ({}, 0))
            self.assertEqual(len(errors), 2)
            for i, line in zip((2, 3), sorted(r.getMessage() for r in errors)):
                self.assertRegex(line, f"^server 1: refused server {i}: its directory id could not be recorded: the disk "
                                       f"holding {c.root}/1 {SAFE}\\. Tried again each time it connects$")
            disk.room = 1 << 20
            await until(lambda: c.states()[1] == {"a": 1})  # with no restart
            await until(lambda: set(s1.storage.peers) == {2, 3})  # the other's next try may come later
            await until(lambda: s1._unrecorded == set())  # forgotten just after PEERS is written
            self.assertEqual(len(errors), 2)

    async def test_a_server_with_no_room_for_its_promise_does_not_start(self) -> None:
        c = self.c
        c.config["lease_reads"] = True
        disk = SmallDisk(os.path.join(c.root, "1"))
        init_directory(os.path.join(c.root, "1"), 1, "fsync")
        disk.room = 0
        with disk.on():
            with self.assertRaisesRegex(DiskFull, SAFE):
                await c.start(1)
            disk.room = 1 << 20
            s = await c.start(1)  # the directory was let go
            self.assertEqual(s.storage.promised, 1000)


@unittest.skipUnless(sys.platform == "darwin", "makes a small volume with hdiutil")
class RealFullDiskTest(unittest.TestCase):
    """The same on real volumes, filled for real: SmallDisk is only what these were seen to do."""

    def test_what_was_synced_on_a_real_full_volume_opens(self) -> None:
        for fs in ("HFS+", "APFS"):
            with self.subTest(fs=fs):
                self.fill_volume(fs)

    def fill_volume(self, fs: str) -> None:
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root, True)
        image, mnt = os.path.join(root, "v.dmg"), os.path.join(root, "m")
        os.mkdir(mnt)
        for cmd in (["create", "-quiet", "-size", "20m", "-fs", fs, "-volname", "raftfull", image],
                    ["attach", "-quiet", "-nobrowse", "-mountpoint", mnt, image]):
            made = subprocess.run(["hdiutil", *cmd], capture_output=True, text=True, timeout=60)
            if made.returncode != 0:
                self.skipTest(f"hdiutil {cmd[0]} failed: {made.stderr.strip()}")
        try:
            d, filler = os.path.join(mnt, "d"), os.path.join(mnt, "filler")
            init_directory(d, 1, "fsync")
            s = Storage(d, 1, "fsync")
            s.open()
            with open(filler, "wb", buffering=0) as f, contextlib.suppress(OSError):
                while os.statvfs(mnt).f_bavail * os.statvfs(mnt).f_frsize > 3 << 20:
                    f.write(b"x" * 65536)
                    os.fsync(f.fileno())
            pad, synced = "y" * 20000, 0
            with self.assertRaisesRegex(DiskFull, SAFE):
                while synced < 2000:
                    s.persist({"log": {"from": synced + 1, "entries": [{"term": 1, "command": pad}]}})
                    s.sync()
                    synced += 1
            s.close()
            self.assertGreater(synced, 0)
            for full in (True, False):
                if not full:
                    os.unlink(filler)
                state = s.open()
                assert state is not None
                self.assertIn(len(state["log"]) - synced, (0, 1))
                if not full:
                    s.persist({"log": {"from": len(state["log"]) + 1, "entries": [{"term": 1, "command": pad}]}})
                    s.sync()
                s.close()
        finally:
            for _ in range(5):  # "Resource busy", while something else on the machine looks at it
                if subprocess.run(["hdiutil", "detach", "-quiet", "-force", mnt], timeout=60).returncode == 0:
                    break


if __name__ == "__main__":
    unittest.main()
