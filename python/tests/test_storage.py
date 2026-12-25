"""raft_kv.storage: what is synced comes back, a torn tail is cut, corruption refuses to open."""

import concurrent.futures
import errno
import fcntl
import json
import os
import random
import re
import shutil
import tempfile
import time
import unittest
from collections import OrderedDict
from typing import Any, Optional
from unittest import mock

from raft_kv import apply_record, storage, wire
from raft_kv.replay import incarnations
from raft_kv.storage import Storage, StorageError, encode_frame, read_frames
from raft_kv.types import _short

# Plain fsync: what is synced is the same, without waiting on the drive's cache (raft_kv.storage.SYNC_MODES).
SYNC = "fsync"
FIX = os.path.join(os.path.dirname(__file__), "fixtures")
PROFILES = ["default", "sparse", "membership", "lease", "catchup", "transfer", "follower", "inflight", "pauses"]


def record_runs() -> list[tuple[Optional[dict[str, Any]], list[dict[str, Any]]]]:
    """(stored state at start, persist records in order) for every incarnation in the profile fixtures."""
    runs = []
    for p in PROFILES:
        for inc in incarnations(os.path.join(FIX, f"profile-{p}-seed1.jsonl.gz")):
            head = json.loads(inc[0])[1]
            recs = [json.loads(l)[1] for l in inc[1:] if l.startswith('["persist"')]
            runs.append((head["persisted"], recs))
    return runs


def seed_record(state: dict[str, Any]) -> dict[str, Any]:
    """One record that folds, from nothing, to `state`."""
    r: dict[str, Any] = {"termVote": {"currentTerm": state["currentTerm"], "votedFor": state["votedFor"]}}
    base = 0
    if state["snapshot"] is not None:
        r["snapshot"] = state["snapshot"]
        base = state["snapshot"]["lastIncludedIndex"]
    r["log"] = {"from": base + 1, "entries": state["log"]}
    return r


def fold(records: list[dict[str, Any]]) -> Optional[dict[str, Any]]:
    s = None
    for r in records:
        s = apply_record(s, r)
    return s


class StorageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)

    def path(self, name: str = "n") -> str:
        return os.path.join(self.dir, name)

    def open(self, name: str = "n", node: int = 1) -> tuple[Storage, Optional[dict[str, Any]]]:
        if not os.path.exists(self.path(name)):  # made as an operator would, the first time
            storage.init_directory(self.path(name), node, SYNC)
        s = Storage(self.path(name), node, sync_mode=SYNC)
        self.addCleanup(s.close)
        return s, s.open()

    def log_file(self, name: str = "n") -> str:
        logs = sorted(f for f in os.listdir(self.path(name)) if f.startswith("log-"))
        self.assertEqual(len(logs), 1)
        return os.path.join(self.path(name), logs[0])

    def test_opened_again_it_forgets_the_thread_it_was_given(self) -> None:
        """A thread given with run_on may be gone when the Storage is opened again (DECISIONS.md, "A
        port for clients": a Server now forgets it itself after a failed start, which hid this)."""
        s, _ = self.open()
        pool = concurrent.futures.ThreadPoolExecutor(1)
        s.run_on(pool.submit)
        s.close().result()
        pool.shutdown(wait=True)
        s.open()
        s.promise(7)  # on this thread: given to the dead pool it would raise
        s.close()
        self.assertEqual(self.open()[0].promised, 7)

    def test_empty_directory_reads_back_nothing(self) -> None:
        s, state = self.open()
        self.assertIsNone(state)
        s.close()
        _, state = self.open()
        self.assertIsNone(state)

    def test_recorded_record_sequences_read_back_exactly(self) -> None:
        # Every incarnation in the profile fixtures: its records, written with a reopen every so
        # often (which also crosses generations, since snapshot records start new ones), read back
        # equal to apply_record folding the same records.
        runs = record_runs()
        self.assertGreater(len(runs), 50)
        rng = random.Random(7)
        records_written = checkpoints = 0
        for k, (persisted, recs) in enumerate(runs):
            name = f"run{k}"
            seq = ([seed_record(persisted)] if persisted is not None else []) + recs
            s, state = self.open(name)
            for i, r in enumerate(seq):
                s.persist(r)
                if rng.random() < 0.3:
                    s.sync()
                if rng.random() < 0.02:
                    checkpoints += s.checkpoints
                    s.close()
                    s, state = self.open(name)
                    self.assertEqual(state, fold(seq[: i + 1]), f"{name} after record {i}")
            records_written += len(seq)
            checkpoints += s.checkpoints
            s.close()
            _, state = self.open(name)
            self.assertEqual(state, fold(seq), name)
        self.assertGreater(records_written, 1000)
        self.assertGreater(checkpoints, 20)

    def test_a_torn_tail_is_cut_to_a_prefix_that_includes_every_synced_record(self) -> None:
        recs = [{"termVote": {"currentTerm": 1, "votedFor": 1}}] + [
            {"log": {"from": i, "entries": [{"term": 1, "command": {"k": i, "pad": "x" * (i * 7 % 50)}}]}} for i in range(1, 40)
        ]
        s, _ = self.open("base")
        for r in recs[:20]:
            s.persist(r)
        s.sync()
        synced_size = os.path.getsize(self.log_file("base"))
        for r in recs[20:]:
            s.persist(r)
        s.close()
        with open(self.log_file("base"), "rb") as f:
            full = f.read()
        seen_prefixes = set()
        for cut in range(synced_size, len(full) + 1):
            for tail in (b"", b"\0" * 100):
                name = f"cut{cut}-{len(tail)}"
                shutil.copytree(self.path("base"), self.path(name))
                with open(self.log_file(name), "wb") as f:
                    f.write(full[:cut] + tail)
                s, state = self.open(name)
                n = next(n for n in range(len(recs) + 1) if fold(recs[:n]) == state)
                self.assertGreaterEqual(n, 20, name)
                seen_prefixes.add(n)
                with open(self.log_file(name), "rb") as f:
                    self.assertIsNone(read_frames(f.read())[2], name)  # cut back to a frame boundary
                # The log is usable after the cut: a new record lands after the surviving prefix.
                s.persist({"termVote": {"currentTerm": 9, "votedFor": None}})
                s.close()
                _, again = self.open(name)
                self.assertEqual(again, apply_record(state, {"termVote": {"currentTerm": 9, "votedFor": None}}))
        self.assertEqual(seen_prefixes, set(range(20, 41)))

    def term_records(self, terms: range) -> list[dict[str, Any]]:
        return [{"termVote": {"currentTerm": t, "votedFor": None}} for t in terms]

    def test_damage_to_synced_records_refuses_to_open(self) -> None:
        s, _ = self.open()
        for r in self.term_records(range(1, 6)):
            s.persist(r)
            s.sync()
        s.close()
        with open(self.log_file(), "rb") as f:
            data = f.read()
        frames, _, _ = read_frames(data)
        last_mark_at = len(data) - 12 - len(frames[-1])
        # Every byte before the last sync mark is covered by it, the last record included: a flipped
        # bit anywhere there is damage, not a torn write, even though it hides the marks after it.
        for at in range(0, last_mark_at):
            bad = bytearray(data)
            bad[at] ^= 0x40
            with open(self.log_file(), "wb") as f:
                f.write(bad)
            with self.assertRaises(StorageError, msg=f"byte {at}"):
                Storage(self.path(), 1, sync_mode=SYNC).open()
        # Damage to the last mark itself loses only the mark: the records before it read back intact.
        bad = bytearray(data)
        bad[-1] ^= 0x40
        with open(self.log_file(), "wb") as f:
            f.write(bad)
        _, state = self.open()
        assert state is not None
        self.assertEqual(state["currentTerm"], 5)

    def test_a_hole_in_unsynced_writes_is_a_torn_write_not_damage(self) -> None:
        # Unsynced writes can reach the disk out of order: the second record lost, the third intact.
        s, _ = self.open()
        recs = self.term_records(range(1, 4))
        s.persist(recs[0])
        s.sync()
        with open(self.log_file(), "rb") as f:
            synced = len(f.read())
        s.persist(recs[1])
        s.persist(recs[2])
        s.close()
        with open(self.log_file(), "rb") as f:
            data = bytearray(f.read())
        second = len(encode_frame(json.dumps(recs[1], separators=(",", ":")).encode()))
        data[synced : synced + second] = b"\0" * second
        with open(self.log_file(), "wb") as f:
            f.write(data)
        s, state = self.open()
        self.assertEqual(state, fold(recs[:1]))
        self.assertEqual(s.truncated, (len(data) - synced, "a frame header that fails its checksum"))

    def test_read_frames(self) -> None:
        d = encode_frame(b'{"a":1}') + encode_frame(b"[2]")
        self.assertEqual(read_frames(d), ([b'{"a":1}', b"[2]"], len(d), None))
        self.assertEqual(read_frames(d[:-1])[1:], (19, "a frame cut short"))
        self.assertEqual(read_frames(d[:32])[1:], (19, "a frame cut short"))
        self.assertEqual(read_frames(d[:23])[1:], (19, "a partial frame header"))
        self.assertEqual(read_frames(d[:5])[1:], (0, "a partial frame header"))
        self.assertEqual(read_frames(d + b"\0" * 9)[1:], (len(d), "zeros"))
        self.assertEqual(read_frames(b"\0" * 12 + d)[1:], (0, "a frame header that fails its checksum"))
        bad = bytearray(d)
        bad[13] ^= 1
        self.assertEqual(read_frames(bytes(bad))[1:], (0, "a frame that fails its checksum"))

    def test_another_nodes_directory_and_a_second_opener_are_refused(self) -> None:
        s, _ = self.open(node=1)
        with self.assertRaises(StorageError):
            Storage(self.path(), 1).open()  # locked
        s.close()
        with self.assertRaises(StorageError):
            Storage(self.path(), 2).open()

    def test_a_log_whose_close_fails_still_releases_the_lock_and_closes_nothing_twice(self) -> None:
        s, _ = self.open()
        log_fd, real_close = s._log_fd, os.close
        closed: list[int] = []

        def close(fd: int) -> None:
            closed.append(fd)
            real_close(fd)  # released, as Linux and macOS do even when close reports an error
            if fd == log_fd:
                raise OSError(errno.EIO, "close failed")

        with mock.patch("os.close", close):
            with self.assertRaisesRegex(OSError, "close failed"):
                s.close()
            s.close()  # a second close has nothing left to close
        self.assertEqual(len(closed), 2)
        self.assertEqual(closed[0], log_fd)
        again = Storage(self.path(), 1, sync_mode=SYNC)
        self.addCleanup(again.close)
        again.open()  # not refused as in use: the lock went with the failed close

    def test_on_another_thread_the_disk_sees_the_calls_in_order(self) -> None:
        # run_on with a queue run by hand: the calls do their bookkeeping at once and their I/O
        # later, and the files end up as if each call had written in turn.
        queued: list[tuple[Any, concurrent.futures.Future[None]]] = []

        def submit(op: Any) -> concurrent.futures.Future[None]:
            f: concurrent.futures.Future[None] = concurrent.futures.Future()
            queued.append((op, f))
            return f

        def run() -> None:
            for op, f in queued:
                try:
                    op()
                    f.set_result(None)
                except BaseException as e:
                    f.set_exception(e)
            queued.clear()

        s, _ = self.open()
        s.run_on(submit)
        log0 = s._file("log", 0)
        a = {"termVote": {"currentTerm": 1, "votedFor": None}}
        b = {"log": {"from": 1, "entries": [{"term": 1, "command": "b"}]}}
        s.persist(a)
        a_bytes = s.log_bytes
        synced = s.sync()
        s.persist(b)
        self.assertEqual(os.path.getsize(log0), 0)  # nothing written yet
        self.assertFalse(synced.done())
        run()
        self.assertIsNone(synced.result())
        with open(log0, "rb") as f:
            data = f.read()
        self.assertEqual(len(data), s.log_bytes)
        payloads, _, why = read_frames(data)
        self.assertIsNone(why)
        self.assertEqual([json.loads(p) for p in payloads], [a, {"synced": a_bytes}, b])
        # A checkpoint: the new generation is the current one at once, its files once it runs.
        s.persist({"snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None}})
        self.assertEqual((s.log_bytes, s.checkpoints), (0, 1))
        self.assertTrue(os.path.exists(log0))
        s.sync()
        run()
        self.assertFalse(os.path.exists(log0))
        self.assertEqual(os.path.getsize(s._file("checkpoint", 1)), s.checkpoint_bytes)
        # After an operation fails, later ones fail without writing; closing still happens.
        before = os.path.getsize(s._file("log", 1))
        real = Storage.sync_fd
        Storage.sync_fd = staticmethod(lambda fd, mode: (_ for _ in ()).throw(OSError(5, "planted EIO")))  # type: ignore[method-assign]
        try:
            failed = s.sync()
            s.persist({"log": {"from": 2, "entries": [{"term": 1, "command": "c"}]}})
            later = s.sync()
            closed = s.close()
            run()
        finally:
            Storage.sync_fd = real  # type: ignore[method-assign]
        self.assertIsInstance(failed.exception(), OSError)
        self.assertIsInstance(later.exception(), StorageError)
        self.assertIsNone(closed.result())
        self.assertEqual(os.path.getsize(s._file("log", 1)), before)  # nothing after the failure
        with self.assertRaises(StorageError):
            s.persist(b)  # closed
        again, state = self.open()
        self.assertEqual(state["snapshot"]["lastIncludedIndex"], 1)  # type: ignore[index]

    def test_a_crash_inside_a_checkpoint_leaves_a_readable_directory(self) -> None:
        snap = {"lastIncludedIndex": 3, "lastIncludedTerm": 1, "config": [1, 2, 3], "data": {"x": 1}}
        recs: list[dict[str, Any]] = [
            {"termVote": {"currentTerm": 1, "votedFor": 2}, "log": {"from": 1, "entries": [{"term": 1, "command": None}] * 5}},
            {"snapshot": snap},
            {"log": {"from": 6, "entries": [{"term": 1, "command": 6}]}},
        ]
        s, _ = self.open()
        for r in recs:
            s.persist(r)
        s.close()
        names = sorted(os.listdir(self.path()))
        self.assertEqual(names, ["IDENTITY", "LOCK", "checkpoint-00000000000000000001", "log-00000000000000000001"])
        # Crashed after the rename, before the new log existed, with a temporary file and an older
        # generation left over.
        os.unlink(os.path.join(self.path(), "log-00000000000000000001"))
        for leftover in ("checkpoint-00000000000000000002.tmp", "checkpoint-00000000000000000000", "log-00000000000000000000"):
            with open(os.path.join(self.path(), leftover), "wb") as f:
                f.write(b"junk")
        _, state = self.open()
        self.assertEqual(state, fold(recs[:2]))
        self.assertEqual(sorted(os.listdir(self.path())), names)

    def test_a_record_that_is_not_json_changes_nothing(self) -> None:
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}})
        size = s.log_bytes
        with self.assertRaises(ValueError):
            s.persist({"log": {"from": 1, "entries": [{"term": 1, "command": float("nan")}]}})
        with self.assertRaises(ValueError):  # does not meet the log, and is checked before anything changes
            s.persist({"termVote": {"currentTerm": 5, "votedFor": 2}, "log": {"from": 3, "entries": []}})
        self.assertEqual((s.writes, s.log_bytes), (1, size))  # neither is counted or written
        # Nor folded into the state in memory, which a checkpoint writes out whole.
        snap = {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": None}
        s.persist({"snapshot": snap})
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": snap})

    # Records the node never gives. Before, the first four raised after applying the term and vote
    # or cutting the log; "from missing" to "snapshot a list" raised and changed nothing, though not
    # with ValueError; the rest were taken and written, "entries dict" and "entries str" adding keys
    # or characters to the log as entries (DECISIONS.md, "A record checked before it is folded").
    MALFORMED: dict[str, dict[str, Any]] = {
        # Read back as a sync mark, so the directory would not open (and a bare count, as a mark).
        "synced key with a log": {"synced": 5, "log": {"from": 3, "entries": [{"term": 1, "command": "x"}]}},
        "synced key alone": {"synced": 0},
        "from float": {"termVote": {"currentTerm": 5, "votedFor": 2}, "log": {"from": 2.0, "entries": []}},
        "entries None": {"termVote": {"currentTerm": 5, "votedFor": 2}, "log": {"from": 2, "entries": None}},
        "entries missing": {"termVote": {"currentTerm": 5, "votedFor": 2}, "log": {"from": 2}},
        "votedFor missing": {"termVote": {"currentTerm": 5}},
        "from missing": {"termVote": {"currentTerm": 5, "votedFor": 2}, "log": {"entries": []}},
        "from bool": {"log": {"from": True, "entries": [{"term": 1, "command": "x"}]}},
        "entries dict": {"log": {"from": 2, "entries": {"term": 1, "command": "x"}}},
        "entries str": {"log": {"from": 2, "entries": "xy"}},
        "from str": {"log": {"from": "2", "entries": []}},
        "log a list": {"log": [2, []]},
        "entry not a dict": {"log": {"from": 2, "entries": [{"term": 1, "command": "x"}, "y"]}},
        "entry term float": {"log": {"from": 2, "entries": [{"term": 1.0, "command": "x"}]}},
        "entry term bool": {"log": {"from": 2, "entries": [{"term": True, "command": "x"}]}},
        "entry term missing": {"log": {"from": 2, "entries": [{"command": "x"}]}},
        "currentTerm bool": {"termVote": {"currentTerm": True, "votedFor": 2}},
        "currentTerm float": {"termVote": {"currentTerm": 5.0, "votedFor": 2}},
        "votedFor str": {"termVote": {"currentTerm": 5, "votedFor": "2"}},
        "votedFor bool": {"termVote": {"currentTerm": 5, "votedFor": False}},
        "termVote a list": {"termVote": [5, 2]},
        "snapshot index float": {"termVote": {"currentTerm": 5, "votedFor": 2},
                                 "snapshot": {"lastIncludedIndex": 1.0, "lastIncludedTerm": 1, "config": [1], "data": None}},
        "snapshot index missing": {"snapshot": {"lastIncludedTerm": 1, "config": [1], "data": None}},
        "snapshot a list": {"snapshot": [1, 1]},
        "snapshot index bool": {"snapshot": {"lastIncludedIndex": True, "lastIncludedTerm": 1, "config": [1], "data": None}},
        # The snapshot path folds into a copy, so it never changed the state; but it took these.
        "snapshot with entries str": {"snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None},
                                      "log": {"from": 2, "entries": "xy"}},
        "snapshot with a bad termVote": {"termVote": {"currentTerm": 5, "votedFor": "2"},
                                         "snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None}},
        "bad entry before a good one": {"log": {"from": 2, "entries": [{"command": "x"}, {"term": 1, "command": "y"}]}},
    }

    def test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing(self) -> None:
        base: list[dict[str, Any]] = [
            {"termVote": {"currentTerm": 1, "votedFor": 1}},
            {"log": {"from": 1, "entries": [{"term": 1, "command": "a"}, {"term": 1, "command": "b"}]}},
        ]
        snap = {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": None}
        for name, rec in self.MALFORMED.items():
            with self.subTest(name):
                shutil.rmtree(self.path(name), True)
                s, _ = self.open(name)
                for r in base:
                    s.persist(r)
                counts = (s.writes, s.log_bytes, s.checkpoints)
                with self.assertRaisesRegex(ValueError, "is not|has no|holds"):
                    s.persist(rec)
                self.assertEqual((s.writes, s.log_bytes, s.checkpoints), counts)  # not counted or written
                # Nor folded into the state in memory, which a checkpoint writes out whole.
                s.persist({"snapshot": snap})
                s.close()
                _, state = self.open(name)
                self.assertEqual(state, fold(base + [{"snapshot": snap}]))

    def test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening(self) -> None:
        # A checkpoint's state is read whole, not folded: it is checked the same way. Before, one
        # with a log of "xy" opened as a log of two characters, and the next persist() failed.
        bad: dict[str, Any] = {
            "state a list": [],
            # Before, a KeyError after the log was truncated and older files removed.
            "snapshot missing": {"currentTerm": 1, "votedFor": None, "log": []},
            "currentTerm bool": {"currentTerm": True, "votedFor": None, "log": [], "snapshot": None},
            "votedFor str": {"currentTerm": 1, "votedFor": "x", "log": [], "snapshot": None},
            "log str": {"currentTerm": 1, "votedFor": None, "log": "xy", "snapshot": None},
            "entry without a term": {"currentTerm": 1, "votedFor": None, "log": [{"command": 1}], "snapshot": None},
            "snapshot index float": {"currentTerm": 1, "votedFor": None, "log": [],
                                     "snapshot": {"lastIncludedIndex": 1.5, "lastIncludedTerm": 1, "config": [1], "data": None}},
        }
        good = {"currentTerm": 0, "votedFor": 0, "log": [{"term": 0, "command": None, "x": 1}],
                "snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": None}}
        no_snapshot = {"currentTerm": 2, "votedFor": None, "log": [{"term": 2, "command": "a"}], "snapshot": None}
        for name, state in [*bad.items(), ("good", good), ("no snapshot", no_snapshot), ("null", None)]:
            with self.subTest(name):
                shutil.rmtree(self.path(name), True)
                s, _ = self.open(name)
                s.close()
                ckpt = [f for f in os.listdir(self.path(name)) if f.startswith("checkpoint-")]
                self.assertEqual(len(ckpt), 1)
                with open(os.path.join(self.path(name), ckpt[0]), "wb") as f:
                    f.write(encode_frame(json.dumps({"node": 1, "state": state}).encode()))
                if name in bad:
                    with self.assertRaisesRegex(ValueError, "is not|has no"):
                        self.open(name)
                else:
                    _, read = self.open(name)
                    self.assertEqual(read, state)

    def test_records_of_the_nodes_shape_at_its_edges_are_taken(self) -> None:
        recs: list[dict[str, Any]] = [
            {"termVote": {"currentTerm": 0, "votedFor": None}},
            {"log": {"from": 1, "entries": []}},
            {"termVote": {"currentTerm": 2, "votedFor": 0},
             "log": {"from": 1, "entries": [{"term": 2, "command": None, "extra": [1.5]}, {"term": 2, "command": {"config": [1, 2]}}]}},
            {"termVote": {"currentTerm": 3, "votedFor": 3},
             "snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 2, "config": [1], "data": {"k": 1.5}},
             "log": {"from": 2, "entries": [{"term": 3, "command": "c"}]}},
            {"log": {"from": 3, "entries": [{"term": 3, "command": "d"}]}},
        ]
        s, _ = self.open()
        for r in recs:
            s.persist(r)
        s.close()
        _, state = self.open()
        self.assertEqual(state, fold(recs))
        self.assertEqual([e["command"] for e in state["log"]], ["c", "d"])  # type: ignore[index]

    def test_a_stored_record_not_of_the_nodes_shape_is_refused_on_opening(self) -> None:
        # Nothing written by persist() can be one now, but an older version's file could hold one:
        # it is refused rather than read back as a log holding keys or characters.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}})
        s.close()
        with open(self.log_file(), "ab") as f:
            f.write(encode_frame(json.dumps({"log": {"from": 1, "entries": "xy"}}).encode()))
        with self.assertRaisesRegex(ValueError, "log entries is not a list"):
            self.open()

    NOT_OBJECTS: tuple[Any, ...] = ([], [1], 3, 0, "x", "synced", None, True, 1.5)

    def stored(self, kind: str, payload: Any, replace: bool = False) -> str:
        """A directory holding one term and vote, with `payload` added to its log or written over its
        checkpoint. Returns the start of the message that names where it is: the file, and in a log
        the frame's byte."""
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}})
        s.close()
        name = [f for f in os.listdir(self.path()) if f.startswith(kind + "-")]
        self.assertEqual(len(name), 1)
        file = os.path.join(self.path(), name[0])
        at = 0 if replace else os.path.getsize(file)
        with open(file, "wb" if replace else "ab") as f:
            f.write(encode_frame(payload if isinstance(payload, bytes) else json.dumps(payload).encode()))
        return "^" + re.escape(file + (f", the frame at byte {at}: " if kind == "log" else ": "))

    def test_a_record_that_is_not_an_object_raises_and_changes_nothing(self) -> None:
        # Before, a TypeError or AttributeError from wherever the fold first touched it.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}, "log": {"from": 1, "entries": [{"term": 1, "command": "a"}]}})
        for bad in self.NOT_OBJECTS:
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "^record is not an object: "):
                s.persist(bad)
        self.assertEqual((s.writes, s.checkpoints), (1, 0))
        s.persist({"log": {"from": 2, "entries": [{"term": 1, "command": "b"}]}})  # still usable
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": 1, "snapshot": None,
                                 "log": [{"term": 1, "command": "a"}, {"term": 1, "command": "b"}]})

    def test_a_stored_payload_that_is_not_an_object_is_refused_on_opening(self) -> None:
        # Before: an AttributeError, a TypeError, or for a string holding "synced", a TypeError
        # from indexing it as a sync mark.
        for bad in self.NOT_OBJECTS:
            with self.subTest(bad=bad):
                shutil.rmtree(self.path(), ignore_errors=True)
                where = self.stored("log", bad)
                with self.assertRaisesRegex(ValueError, where + "a record that is not an object: "):
                    self.open()

    def test_a_sync_mark_not_of_its_shape_is_refused_on_opening(self) -> None:
        # Before, a string count failed comparing it with an int, and the rest opened: a float or
        # True was taken as a count, and a record holding a "synced" key was dropped as a mark.
        for bad in ({"synced": "x"}, {"synced": 1.5}, {"synced": True}, {"synced": None},
                    {"synced": 5, "log": {"from": 2, "entries": [{"term": 1, "command": "x"}]}}):
            with self.subTest(bad=bad):
                shutil.rmtree(self.path(), ignore_errors=True)
                where = self.stored("log", bad)
                with self.assertRaisesRegex(ValueError, where + r"a sync mark that is not \{synced: int\}: "):
                    self.open()

    def test_sync_marks_of_their_shape_are_read(self) -> None:
        # Zero opens, and the marks sync() writes are read back. One claiming more than the file
        # holds is the file cut short inside what was synced: refused, as before, but the message
        # said "None at byte" for want of a damaged frame to name.
        self.stored("log", {"synced": 0})
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": 1, "log": [], "snapshot": None})
        shutil.rmtree(self.path())
        self.stored("log", {"synced": 10 ** 6})
        log = re.escape(os.path.join(self.path(), "log-" + "0" * 20))
        with self.assertRaisesRegex(StorageError, "^" + log + r": the end of the file at byte \d+, inside the 1000000 bytes known synced$"):
            self.open()
        shutil.rmtree(self.path())
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 2, "votedFor": None}})
        s.sync()
        s.persist({"log": {"from": 1, "entries": [{"term": 2, "command": "a"}]}})
        s.sync()
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 2, "votedFor": None, "log": [{"term": 2, "command": "a"}], "snapshot": None})

    def test_a_checkpoint_not_of_its_shape_is_refused_on_opening(self) -> None:
        # Before, an AttributeError, or a KeyError for a missing state.
        for bad in self.NOT_OBJECTS + ({"node": 1}, {}):
            with self.subTest(bad=bad):
                shutil.rmtree(self.path(), ignore_errors=True)
                where = self.stored("checkpoint", bad, replace=True)
                with self.assertRaisesRegex(ValueError, where + "not an object holding a state: "):
                    self.open()

    def test_a_checkpoint_of_its_shape_opens_and_another_nodes_is_refused(self) -> None:
        self.stored("checkpoint", {"node": 1, "state": None}, replace=True)
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": 1, "log": [], "snapshot": None})  # the log's record
        for node in (2, None, True, 1.0):  # True and 1.0 were taken for node 1
            with self.subTest(node=node):
                shutil.rmtree(self.path())
                where = self.stored("checkpoint", {"node": node, "state": None}, replace=True)
                with self.assertRaisesRegex(StorageError, where + re.escape(self.path()) + f" belongs to node {node}, not 1$"):
                    self.open()
        # A node nested deeply, or long, is shown short: the message was its whole repr (about 40,000
        # characters at 20,000 levels; on 3.15, at 100,000, a RecursionError building it).
        for raw in (b"[" * 500 + b"1" + b"]" * 500, json.dumps("x" * 10_000).encode()):
            with self.subTest(node=raw[:3]):
                shutil.rmtree(self.path())
                where = self.stored("checkpoint", b'{"node": %s, "state": null}' % raw, replace=True)
                with self.assertRaisesRegex(StorageError, where + ".* belongs to node .{1,60}, not 1$"):
                    self.open()

    def test_a_payload_that_json_does_not_allow_is_refused_on_opening(self) -> None:
        # NaN and Infinity, which Python's json reads and the writer refuses: a log entry holding
        # one was taken, and the next checkpoint could not be written. Nesting too deep to read was
        # a RecursionError. How deep json reads depends on the version and the stack (3.11 stops
        # near 1,000 levels; 3.15 on macOS read 100,000 and not 1,000,000): read or not, it is a
        # ValueError.
        deep = b"[" * 1_000_000 + b"]" * 1_000_000
        nan = b'{"log": {"from": 1, "entries": [{"term": 1, "command": %s}]}}'
        cases = [("log", nan % c, "is not JSON") for c in (b"NaN", b"Infinity", b"-Infinity")]
        cases += [("checkpoint", b'{"node": 1, "state": {"currentTerm": NaN, "votedFor": null, "log": [], "snapshot": null}}', "is not JSON"),
                  ("log", deep, "nested too deeply|is not an object"),
                  ("checkpoint", deep, "nested too deeply|not an object holding")]
        for kind, payload, why in cases:
            with self.subTest(kind=kind, payload=payload[:40]):
                shutil.rmtree(self.path(), ignore_errors=True)
                self.stored(kind, payload, replace=kind == "checkpoint")
                with self.assertRaisesRegex(ValueError, why):
                    self.open()
        shutil.rmtree(self.path())
        self.stored("log", b'{"log": {"from": 1, "entries": [{"term": 1, "command": [[[1e308, -0.0, "NaN"]]]}]}}')
        _, state = self.open()
        self.assertEqual(state["log"], [{"term": 1, "command": [[[1e308, -0.0, "NaN"]]]}])  # type: ignore[index]

    def test_a_payload_not_in_utf8_is_refused_on_opening(self) -> None:
        # json.loads on bytes guesses the encoding: UTF-16 and UTF-32, with or without a byte-order
        # mark, and UTF-8 with one, all opened, and UTF-8 bytes for a lone surrogate were taken
        # (its "surrogatepass"). The writer writes none of them.
        rec = {"termVote": {"currentTerm": 7, "votedFor": 2}}
        ckpt = {"node": 1, "state": {"currentTerm": 7, "votedFor": 2, "log": [], "snapshot": None}}
        # With a byte-order mark, the mark is not UTF-8; without one, ASCII in UTF-16 or UTF-32 is
        # ASCII and NULs, which are UTF-8, and JSON does not allow.
        for enc, why in (("utf-16", "a payload that is not UTF-8: invalid start byte at byte 0$"),
                         ("utf-32", "a payload that is not UTF-8: invalid start byte at byte 0$"),
                         ("utf-16-le", "Expecting property name"), ("utf-32-le", "Expecting property name"),
                         ("utf-16-be", "Expecting value: line 1 column 1"), ("utf-8-sig", "Unexpected UTF-8 BOM")):
            for kind, doc in (("log", rec), ("checkpoint", ckpt)):
                with self.subTest(enc=enc, kind=kind):
                    shutil.rmtree(self.path(), ignore_errors=True)
                    where = self.stored(kind, json.dumps(doc).encode(enc), replace=kind == "checkpoint")
                    with self.assertRaisesRegex(ValueError, where + why):
                        self.open()
        for raw, why in ((b'{"a":"\xff"}', "invalid start byte at byte 6$"),
                         (b'{"a":"\xc0\xaf"}', "invalid start byte at byte 6$"),  # an overlong "/"
                         (b'{"a":"\xed\xa0\x80"}', "invalid continuation byte at byte 6$"),  # a lone surrogate
                         (b'{"a":"\xe2\x82"}', "invalid continuation byte at byte 6$"),  # cut short
                         (b'{"a":"x"}\xe2', "unexpected end of data at byte 9$")):
            with self.subTest(raw=raw):
                shutil.rmtree(self.path(), ignore_errors=True)
                where = self.stored("log", raw)
                with self.assertRaisesRegex(ValueError, where + "a payload that is not UTF-8: " + why):
                    self.open()
        # PROMISE reads through the same function: damaged, as for any other payload it cannot read.
        shutil.rmtree(self.path())
        s, _ = self.open()
        s.promise(150)
        s.close()
        with open(os.path.join(self.path(), "PROMISE"), "wb") as f:
            f.write(encode_frame(json.dumps({"promised": 150}).encode("utf-16")))
        with self.assertRaisesRegex(StorageError, "PROMISE is damaged"):
            self.open()
        # UTF-8 beyond ASCII, as the writer writes it, still opens: two, three and four bytes.
        shutil.rmtree(self.path())
        self.stored("log", {"log": {"from": 1, "entries": [{"term": 1, "command": "é€😀"}]}})
        _, state = self.open()
        self.assertEqual(state["log"], [{"term": 1, "command": "é€😀"}])  # type: ignore[index]

    def test_a_payload_that_cannot_be_written_back_is_refused_on_opening(self) -> None:
        # An escaped lone surrogate is JSON, and json reads it into a string the writer cannot
        # encode: it opened, and every checkpoint raised UnicodeEncodeError while the state held it.
        for text in (r"\ud800", r"\udc00", r"\udbff", r"\ud800a", r"\ud800\ud800", r"\ude00\ud83d", r"\uD800", r"\uDfFf"):
            for kind in ("log", "checkpoint"):
                with self.subTest(text=text, kind=kind):
                    shutil.rmtree(self.path(), ignore_errors=True)
                    if kind == "log":
                        payload = b'{"log": {"from": 1, "entries": [{"term": 1, "command": "%s"}]}}' % text.encode()
                    else:
                        payload = b'{"node": 1, "state": {"currentTerm": 1, "votedFor": null, "snapshot": null, "log": [{"term": 1, "command": "%s"}]}}' % text.encode()
                    where = self.stored(kind, payload, replace=kind == "checkpoint")
                    with self.assertRaisesRegex(ValueError, where + "a payload that cannot be written back: .*surrogates not allowed"):
                        self.open()
        # A number beyond a float's range is JSON, read as infinity, which the writer refuses: the
        # same failure (the review's, reproduced on the old code).
        for num in (b"1e400", b"-1e400", b"1E400", b"1" * 400 + b".0", b"1e99999"):
            for kind in ("log", "checkpoint"):
                with self.subTest(num=num[:10], kind=kind):
                    shutil.rmtree(self.path(), ignore_errors=True)
                    if kind == "log":
                        payload = b'{"log": {"from": 1, "entries": [{"term": 1, "command": [%s]}]}}' % num
                    else:
                        payload = b'{"node": 1, "state": {"currentTerm": 1, "votedFor": null, "snapshot": null, "log": [{"term": 1, "command": %s}]}}' % num
                    where = self.stored(kind, payload, replace=kind == "checkpoint")
                    with self.assertRaisesRegex(ValueError, where + "'-?1.{0,60}' is out of range$"):
                        self.open()
        # Numbers at a float's edges, and an int as long as json reads, open as before.
        shutil.rmtree(self.path())
        self.stored("log", b'{"log": {"from": 1, "entries": [{"term": 1, "command": [1e308, -1.7976931348623157e308, 5e-324, 1e-400, -0.0, %s]}]}}' % (b"9" * 4300))
        _, state = self.open()
        self.assertEqual(state["log"][0]["command"], [1e308, -1.7976931348623157e308, 5e-324, 0.0, -0.0, int("9" * 4300)])  # type: ignore[index]
        # In a key too.
        shutil.rmtree(self.path())
        where = self.stored("log", b'{"termVote": {"currentTerm": 1, "votedFor": 1}, "\\ud800": 1}')
        with self.assertRaisesRegex(ValueError, where + "a payload that cannot be written back: "):
            self.open()
        # Escapes the writer could write back open, and the checkpoint the bug broke is written.
        shutil.rmtree(self.path())
        # A backslash before "ud" is not an escape: checked, and taken.
        self.stored("log", b'{"log": {"from": 1, "entries": [{"term": 1, "command": "\\ud83d\\ude00\\u00e9\\n\\"\\\\\\/\\\\ud800\\\\uD800"}]}}')
        s, state = self.open()
        self.assertEqual(state["log"], [{"term": 1, "command": "😀é\n\"\\/\\ud800\\uD800"}])  # type: ignore[index]
        s.persist({"snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None}})
        self.assertEqual(s.checkpoints, 1)
        s.close()
        self.assertEqual(self.open()[1]["snapshot"]["lastIncludedIndex"], 1)  # type: ignore[index]

    def test_the_writer_escapes_nothing_the_surrogate_check_looks_for(self) -> None:
        # Opening encodes a value again only where its text holds a \ud or \uD escape. On the
        # writer's own data that is only a backslash before "ud" in a string, because json, with
        # ensure_ascii=False, escapes nothing above \u001f: behaviour, not a documented promise,
        # so checked here on every version CI runs. Were it to change, the check would run more
        # often and miss nothing (strict UTF-8 leaves an escape the only way to a surrogate).
        cps = [c for c in range(0x110000) if not 0xD800 <= c <= 0xDFFF]
        text = "".join(map(chr, cps))
        for out in (storage._dumps(text), storage._dumps({chr(c): 0 for c in cps})):
            escapes = set(re.findall(rb"\\u([0-9a-fA-F]{4})", out))
            self.assertEqual(escapes, {b"%04x" % c for c in range(0x20)} - {b"0008", b"0009", b"000a", b"000c", b"000d"})
            self.assertNotIn(b"\\ud", out)
            self.assertNotIn(b"\\uD", out)
        self.assertEqual(storage._loads(storage._dumps(text)), text)

    def test_an_error_on_opening_names_the_file_and_the_frame(self) -> None:
        # Before, it named neither ("Expecting value: line 1 column 1"), or only "log-0".
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}})
        s.persist({"log": {"from": 1, "entries": [{"term": 1, "command": "a"}]}})
        s.close()
        log = os.path.join(self.path(), "log-" + "0" * 20)
        ckpt = os.path.join(self.path(), "checkpoint-" + "0" * 20)
        with open(log, "rb") as f:
            good = f.read()
        frames, end, _ = read_frames(good)
        self.assertEqual((len(frames), end), (2, len(good)))
        cases = [(b"{", "Expecting property name"),  # not JSON
                 (b'{"log": {"from": 9, "entries": []}}', "log record from 9 does not meet the stored log$"),  # a fold that refuses it
                 (b'{"termVote": {"currentTerm": "1", "votedFor": 1}}', "termVote is not"),
                 (b"[]", "a record that is not an object")]
        for payload, why in cases:
            with self.subTest(payload=payload):
                with open(log, "wb") as f:  # good frames before and after it: the byte is the frame's
                    f.write(good + encode_frame(payload) + good)
                with self.assertRaisesRegex(ValueError, "^" + re.escape(f"{log}, the frame at byte {len(good)}: ") + why) as cm:
                    self.open()
                self.assertIsInstance(cm.exception.__cause__, ValueError)  # what was refused, kept
                with open(log, "wb") as f:
                    f.write(encode_frame(payload) + good)
                with self.assertRaisesRegex(ValueError, "^" + re.escape(f"{log}, the frame at byte 0: ")):
                    self.open()
        with open(log, "wb") as f:
            f.write(good)
        with open(ckpt, "rb") as f:
            cgood = f.read()
        for payload, why in ((b"{", "Expecting property name"),
                             (b'{"node": 1, "state": {"currentTerm": 1, "votedFor": 1, "log": [], "snapshot": 3}}', "snapshot")):
            with self.subTest(payload=payload):
                with open(ckpt, "wb") as f:
                    f.write(encode_frame(payload))
                with self.assertRaisesRegex(ValueError, "^" + re.escape(ckpt + ": ") + why) as cm:
                    self.open()
                self.assertIsInstance(cm.exception.__cause__, ValueError)
        with open(ckpt, "wb") as f:
            f.write(cgood)
        _, state = self.open()
        self.assertEqual(state["log"], [{"term": 1, "command": "a"}])  # type: ignore[index]

    def test_a_sync_mark_past_the_end_not_in_utf8_is_not_read(self) -> None:
        # Past a damaged frame, the marks that can still be read say what was synced. One in UTF-16
        # was read, and refused to open a log whose damage lay past what was synced.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}})
        s.close()
        log = os.path.join(self.path(), "log-" + "0" * 20)
        size = os.path.getsize(log)
        for mark, opens in ((json.dumps({"synced": 10 ** 6}).encode("utf-16"), True),
                            (b'{"synced":1000000}', False)):
            with self.subTest(mark=mark):
                with open(log, "r+b") as f:
                    f.truncate(size)
                    f.seek(size)
                    f.write(b"\x01" * 12 + encode_frame(mark))  # a header that fails its checksum, then the mark
                if opens:
                    st, state = self.open()
                    self.assertEqual(state, {"currentTerm": 1, "votedFor": 1, "log": [], "snapshot": None})
                    self.assertEqual(st.truncated[1], "a frame header that fails its checksum")
                    st.close()
                else:
                    with self.assertRaisesRegex(StorageError, "inside the 1000000 bytes known synced"):
                        self.open()

    def test_an_error_shows_a_deeply_nested_payload_without_a_recursion_error(self) -> None:
        # On Python 3.15, json reads 100,000 levels and repr() cannot show them: the error for such
        # a payload was a RecursionError on macOS (CI, fa498fe). Built here without json, so every
        # version meets it.
        deep: list[Any] = []
        for _ in range(100_000):
            deep = [deep]
        s, _ = self.open()
        with self.assertRaisesRegex(ValueError, r"^record is not an object: \[\[\[\[\[\[\[\.\.\.\]\]\]\]\]\]\]$"):
            s.persist(deep)  # type: ignore[arg-type]
        self.assertEqual(_short({"log": deep}), "{'log': [[[[[[...]]]]]]}")
        self.assertEqual(s.writes, 0)
        # Still bounded in length (strings now cut in the middle), and a short payload shows as
        # repr() shows it: whole to six levels, its keys in their order, not sorted.
        self.assertEqual(_short({"log": {"from": "x", "entries": [1, 2, 3]}, "a": [[[[1]]]]}),
                         "{'log': {'from': 'x', 'entries': [1, 2, 3]}, 'a': [[[[1]]]]}")
        self.assertEqual(_short({"b": 1, "a": 2, "c": {}}), "{'b': 1, 'a': 2, 'c': {}}")
        self.assertEqual(_short({1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 6: 6, 7: 7}), "{1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 6: 6, ...}")
        self.assertEqual(_short([{"a": {"b": {"c": {"d": {"e": {"f": 1}}}}}}]), "[{'a': {'b': {'c': {'d': {'e': {...}}}}}}]")
        self.assertEqual(_short("x" * 100), "'" + "x" * 27 + "..." + "x" * 28 + "'")
        self.assertEqual(_short(list(range(1000))), "[0, 1, 2, 3, 4, 5, ...]")
        self.assertEqual(_short({"synced": 1.5}), "{'synced': 1.5}")

    @staticmethod
    def nest(levels: int, how: str = "mixed") -> Any:
        """A value nested `levels` deep: lists, objects, or the two in turn."""
        v: Any = 1
        for i in range(levels):
            v = [v] if how == "list" or (how == "mixed" and i % 2) else {"k": v}
        return v

    def test_a_payload_deeper_than_the_bound_is_refused_writing_and_opening(self) -> None:
        # How deep json goes was the running Python's: 3.11 stops near 990 levels, and 3.15 read
        # objects it could not write (85,000 levels opened, then every checkpoint failed), and
        # wrote what 3.11 cannot read. Now one bound, 512, both ways, on both.
        bound = storage.MAX_STORED_DEPTH
        self.assertEqual(bound, 512)
        why = "^a payload nested deeper than 512 levels$"
        for how in ("list", "dict", "mixed"):
            with self.subTest(how=how):
                ok, over = self.nest(bound, how), self.nest(bound + 1, how)
                self.assertEqual(storage._loads(storage._dumps(ok)), ok)
                with self.assertRaisesRegex(ValueError, why):
                    storage._dumps(over)
                text = json.dumps(over).encode()  # json writes 513 levels on every version
                with self.assertRaisesRegex(ValueError, why):
                    storage._loads(text)
        # What json writes as arrays and objects counts as they do: before, a tuple or a subclass
        # was a scalar to the walk, so 600 levels were written, and refused on opening.
        class L(list):  # type: ignore[type-arg]
            pass
        deep_value = self.nest(bound)

        class D(dict):  # type: ignore[type-arg]
            def items(self) -> Any:  # what json writes; values() says 1
                return [("k", deep_value)]
        with self.assertRaisesRegex(ValueError, why):
            storage._dumps(D(k=1))  # 513 levels: written before, and then refused on opening
        for wrap in (lambda v: (v,), lambda v: L([v]), lambda v: OrderedDict(k=v)):
            at: Any = 1
            for _ in range(bound):
                at = wrap(at)
            self.assertEqual(storage._loads(storage._dumps(at)), json.loads(json.dumps(at)))
            with self.assertRaisesRegex(ValueError, why):
                storage._dumps(wrap(at))
        # Many brackets, few levels: counted, walked, taken. Brackets in strings count only
        # toward the walk.
        wide: Any
        for wide in ([[] for _ in range(10_000)], {str(i): {"a": [1]} for i in range(1_000)}, "[{" * 5_000,
                     [self.nest(bound - 1)] * 3, {"[" * 600: "{" * 600}):
            with self.subTest(wide=str(wide)[:20]):
                self.assertEqual(storage._loads(storage._dumps(wide)), wide)
        # persist(): a snapshot record is written as the checkpoint {node, state: {snapshot: {data}}},
        # three levels over its data. A command is capped far lower, at the edge.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}})
        snap = {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1]}
        with self.assertRaisesRegex(ValueError, why):
            s.persist({"snapshot": {**snap, "data": self.nest(bound - 2)}})
        with self.assertRaisesRegex(ValueError, why):
            s.persist({"log": {"from": 1, "entries": [{"term": 1, "command": self.nest(bound - 3)}]}})
        self.assertEqual((s.writes, s.checkpoints), (1, 0))
        s.persist({"snapshot": {**snap, "data": self.nest(bound - 3)}})
        s.persist({"log": {"from": 1, "entries": [{"term": 1, "command": self.nest(bound - 4)}]}})
        s.close()
        _, state = self.open()
        self.assertEqual(state["snapshot"]["data"], self.nest(bound - 3))  # type: ignore[index]
        self.assertEqual(state["log"], [{"term": 1, "command": self.nest(bound - 4)}])  # type: ignore[index]
        # Opening: a log record and a checkpoint one level over, refused naming where; at the
        # bound, opened.
        for kind, doc, opens in (("log", {"log": {"from": 1, "entries": [{"term": 1, "command": self.nest(bound - 4)}]}}, True),
                                 ("log", {"log": {"from": 1, "entries": [{"term": 1, "command": self.nest(bound - 3)}]}}, False),
                                 ("checkpoint", {"node": 1, "state": {"currentTerm": 1, "votedFor": None, "log": [],
                                                 "snapshot": {**snap, "data": self.nest(bound - 3)}}}, True),
                                 ("checkpoint", {"node": 1, "state": {"currentTerm": 1, "votedFor": None, "log": [],
                                                 "snapshot": {**snap, "data": self.nest(bound - 2)}}}, False)):
            with self.subTest(kind=kind, opens=opens):
                shutil.rmtree(self.path())
                where = self.stored(kind, doc, replace=kind == "checkpoint")
                if opens:
                    self.open()[0].close()
                else:
                    with self.assertRaisesRegex(ValueError, where + why[1:]):
                        self.open()

    def test_within_depth_counts_levels_as_json_writes_them(self) -> None:
        # Rewritten to go a level at a time (about three times as fast), for the stored bound. It
        # answers as the stack walk it replaces did on what json reads back (exact dicts and
        # lists), and now counts what json writes as an array or object: tuples, and subclasses
        # of dict and list, which the old walk took for scalars (the review: a command nested
        # through tuples passed the cap of 64 and then stopped the leader).
        def before(v: Any, limit: int) -> bool:
            stack = [(v, 1)]
            while stack:
                x, d = stack.pop()
                if type(x) is dict:
                    items: Any = x.values()
                elif type(x) is list:
                    items = x
                else:
                    continue
                if d > limit:
                    return False
                stack.extend((y, d + 1) for y in items)
            return True
        rng = random.Random(7)

        class L(list):  # type: ignore[type-arg]
            pass

        def rand(d: int) -> Any:
            r = rng.random()
            if d == 0 or r < 0.3:
                return rng.choice([1, "s", None, True, 1.5, [], {}, (), L()])
            if r < 0.5:
                return [rand(d - 1) for _ in range(rng.randrange(4))]
            if r < 0.6:
                return tuple(rand(d - 1) for _ in range(rng.randrange(4)))
            if r < 0.7:
                return L(rand(d - 1) for _ in range(rng.randrange(4)))
            if r < 0.8:
                return OrderedDict((str(i), rand(d - 1)) for i in range(rng.randrange(4)))
            return {str(i): rand(d - 1) for i in range(rng.randrange(4))}
        values: list[Any] = [1, None, "x", [], {}, (), [[]], {"a": {}}, (1, 2), [(1, [2])], ((),), {"a": [1, {"b": [[]]}]}]
        values += [self.nest(d, how) for d in (1, 2, 5, 64, 65) for how in ("list", "dict", "mixed")]
        values += [rand(8) for _ in range(400)]

        class D(dict):  # type: ignore[type-arg]
            """json writes a dict subclass through items(), which this one overrides (the second review)."""
            def items(self) -> Any:
                return [("k", [[[1]]])]
        values += [D(k=1), [D(k=[[[[1]]]])]]
        for v in values:
            as_json = json.loads(json.dumps(v))
            for limit in (-1, 0, 1, 2, 3, 4, 5, 8, 64, 65):
                self.assertEqual(wire.within_depth(v, limit), before(as_json, limit), (v if len(str(v)) < 80 else "...", limit))
        # An empty one: 3.15.3's json asks its items() too, and 3.11's writes {}. Counted as asked on
        # every version, so never under what any of them writes.
        for v, levels in ((D(), 4), ([D()], 5), ({"a": (D(),)}, 6)):
            self.assertTrue(before(json.loads(json.dumps(v)), levels))
            for walk in (wire.within_depth, storage._within):
                self.assertEqual((walk(v, levels), walk(v, levels - 1)), (True, False), (v, walk))
        self.assertEqual((wire.within_depth(b"[[", 0), wire.within_depth({1, 2}, 0)), (True, True))  # not json's containers
        self.assertTrue(wire.within_depth(self.nest(100_000), 100_000))  # still iterative
        self.assertFalse(wire.within_depth(self.nest(100_000), 99_999))
        t: Any = 1
        for _ in range(600):
            t = (t,)
        self.assertEqual((wire.within_depth(t, 600), wire.within_depth(t, 599)), (True, False))
        # Shared and cyclic input: each object once a level, so it costs what a tree does. The
        # first version kept every reference, and took 0.55 s at limit 22 on two references to
        # one list, doubling with each level (the review); the old walk was quick on these.
        cyc: list[Any] = []
        cyc.append(cyc)
        cyc.append(cyc)
        # First, a size that every reference kept would take about a second and 8M entries for,
        # so a walk that does that fails here rather than running out of memory below.
        loop = time.monotonic()
        self.assertFalse(wire.within_depth(cyc, 23))
        self.assertLess(time.monotonic() - loop, 0.2)
        shared: Any = 1
        for _ in range(70):
            shared = [shared, shared, {"a": shared}]  # 140 levels through the objects
        loop = time.monotonic()
        self.assertEqual((wire.within_depth(shared, 140), wire.within_depth(shared, 139)), (True, False))
        self.assertFalse(wire.within_depth(shared, 64))
        self.assertFalse(wire.within_depth(cyc, 64))
        self.assertFalse(wire.within_depth(cyc, 100_000))
        self.assertLess(time.monotonic() - loop, 2.0)


    def test_nesting_too_deep_for_json_is_a_value_error_both_ways(self) -> None:
        # How deep json goes depends on the version and the stack (3.11 stops near 1,000 levels;
        # 3.15 on macOS encoded and read 100,000), so the RecursionError is made here: before, it
        # escaped persist() and opening as it was.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": 1}})
        snap = {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": None}
        with mock.patch("json.dumps", side_effect=RecursionError):
            for rec in ({"log": {"from": 1, "entries": []}}, {"snapshot": snap}):
                with self.subTest(rec=rec), self.assertRaisesRegex(ValueError, "^a payload nested too deeply to write$"):
                    s.persist(rec)
        self.assertEqual((s.writes, s.checkpoints), (1, 0))
        s.close()
        with mock.patch("json.loads", side_effect=RecursionError), \
                self.assertRaisesRegex(ValueError, "^" + re.escape(os.path.join(self.path(), "checkpoint-" + "0" * 20)) + ": a payload nested too deeply to read$"):
            self.open()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": 1, "log": [], "snapshot": None})

    def test_a_snapshot_record_with_parts_that_are_not_json_changes_nothing(self) -> None:
        # Parts outside the snapshot, including any the fold would drop, are checked as before.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}})
        snap = {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None}
        for bad in ({"termVote": {"currentTerm": 2, "votedFor": 1, "x": float("nan")}},
                    {"log": {"from": float("nan"), "entries": []}},
                    {"x": object()}):
            with self.assertRaises((ValueError, TypeError), msg=repr(bad)):
                s.persist({"snapshot": snap, **bad})
        self.assertEqual((s.writes, s.checkpoints), (1, 0))
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": None})


    def test_what_encode_snapshot_gives_can_be_written_and_read_back(self) -> None:
        def nested(n: int) -> Any:
            v: Any = 1
            for _ in range(n):
                v = [v]
            return v

        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}, "log": {"from": 1, "entries": [{"term": 1, "command": 1}]}})
        deepest = storage.MAX_STORED_DEPTH - 3
        for bad in (float("inf"), 10**4300, "\ud800", object(), nested(deepest + 1), nested(5000)):
            with self.assertRaises((ValueError, TypeError)):
                storage.encode_snapshot(bad)
        with mock.patch.object(storage, "SNAPSHOT_MAX", 10):
            self.assertEqual(storage.encode_snapshot("8" * 8).json, b'"88888888"')
            with self.assertRaisesRegex(ValueError, "^a snapshot of 11 bytes, over the most that is written \\(10\\)$"):
                storage.encode_snapshot("9" * 9)
        data = {"t": (1, 2), "deep": nested(deepest - 1)}
        got = storage.encode_snapshot(data)
        self.assertEqual(json.loads(got.json), {**data, "t": [1, 2]})
        s.persist({"snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": got}})
        s.close()
        _, state = self.open()
        assert state is not None and state["snapshot"] is not None
        self.assertEqual(state["snapshot"]["data"], {**data, "t": [1, 2]})

    def test_a_snapshot_record_that_is_not_json_changes_nothing(self) -> None:
        # Checked by encoding the checkpoint it makes, from a copy of the state: the stored log,
        # which the snapshot would cut, is left as it was.
        s, _ = self.open()
        entries = [{"term": 1, "command": i} for i in range(1, 6)]
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}, "log": {"from": 1, "entries": entries}})
        counts = (s.writes, s.checkpoints, s.checkpoint_bytes)
        for bad in (float("nan"), "\ud800", object()):
            with self.assertRaises((ValueError, TypeError), msg=repr(bad)):
                s.persist({"snapshot": {"lastIncludedIndex": 3, "lastIncludedTerm": 1, "config": [1], "data": {"x": bad}},
                           "termVote": {"currentTerm": 2, "votedFor": 1},
                           "log": {"from": 4, "entries": [{"term": 2, "command": "y"}]}})
        self.assertEqual((s.writes, s.checkpoints, s.checkpoint_bytes), counts)
        s.persist({"log": {"from": 6, "entries": [{"term": 1, "command": 6}]}})  # meets the log as it was
        # A checkpoint writes the whole state: none of the failed records' terms or votes are in it.
        snap = {"lastIncludedIndex": 2, "lastIncludedTerm": 1, "config": [1], "data": None}
        s.persist({"snapshot": snap})
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 1, "votedFor": None, "snapshot": snap,
                                 "log": entries[2:] + [{"term": 1, "command": 6}]})

    def test_a_snapshot_record_is_written_as_the_checkpoint_of_the_folded_state(self) -> None:
        s, _ = self.open()
        entries = [{"term": 1, "command": i} for i in range(1, 6)]
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}, "log": {"from": 1, "entries": entries}})
        snap = {"lastIncludedIndex": 3, "lastIncludedTerm": 1, "config": [1], "data": {"x": "é"}}
        s.persist({"snapshot": snap, "termVote": {"currentTerm": 2, "votedFor": 1},
                   "log": {"from": 5, "entries": [{"term": 2, "command": "y"}]}})
        self.assertEqual(s.checkpoints, 1)
        s.persist({"log": {"from": 6, "entries": [{"term": 2, "command": "z"}]}})  # after the checkpoint
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 2, "votedFor": 1, "snapshot": snap,
                                 "log": [entries[3], {"term": 2, "command": "y"}, {"term": 2, "command": "z"}]})

    def test_the_next_checkpoint_is_made_from_the_state_a_snapshot_record_left(self) -> None:
        # Not reopened in between: the state in memory, not the one read back, makes the second.
        s, _ = self.open()
        entries = [{"term": 1, "command": i} for i in range(1, 6)]
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}, "log": {"from": 1, "entries": entries}})
        s.persist({"snapshot": {"lastIncludedIndex": 3, "lastIncludedTerm": 1, "config": [1], "data": None},
                   "termVote": {"currentTerm": 2, "votedFor": 1},
                   "log": {"from": 5, "entries": [{"term": 2, "command": "y"}]}})
        s.persist({"log": {"from": 6, "entries": [{"term": 2, "command": "z"}, {"term": 2, "command": "w"}]}})
        snap2 = {"lastIncludedIndex": 5, "lastIncludedTerm": 2, "config": [1], "data": None}
        s.persist({"snapshot": snap2})
        s.close()
        _, state = self.open()
        self.assertEqual(state, {"currentTerm": 2, "votedFor": 1, "snapshot": snap2,
                                 "log": [{"term": 2, "command": "z"}, {"term": 2, "command": "w"}]})

    def test_what_was_promised_is_read_back_and_outlives_checkpoints(self) -> None:
        s, _ = self.open()
        self.assertEqual(s.promised, 0)
        for ms in (150, 142.5, 0, 2**31 - 1):
            s.promise(ms)
            self.assertEqual(s.promised, ms)
            s.persist({"termVote": {"currentTerm": 1, "votedFor": None},
                       "snapshot": {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None}})
            s.close()
            s, state = self.open()
            self.assertEqual(s.promised, ms)
            assert state is not None
            self.assertEqual(state["currentTerm"], 1)
        s.close()
        with self.assertRaises(StorageError):
            s.promise(1)

    def test_a_damaged_promise_refuses_to_open(self) -> None:
        s, _ = self.open()
        s.promise(150)
        s.close()
        file = os.path.join(self.path(), "PROMISE")
        with open(file, "rb") as f:
            good = f.read()
        for bad in (b"", good[:-1], good[:5], good + good, good + b"x", good[:-2] + b"9}",
                    *(encode_frame(p) for p in (b"{}", b"150", b"null", b'{"promised":"150"}', b'{"promised":null}',
                                                   # Read as a number before, and NaN waited out nothing; not JSON, an exception
                                                   # that was not StorageError.
                                                   b'{"promised":NaN}', b'{"promised":Infinity}', b'{"promised":-Infinity}', b"{"))):
            with self.subTest(bad=bad):
                with open(file, "wb") as f:
                    f.write(bad)
                with self.assertRaisesRegex(StorageError, "PROMISE"):
                    self.open()
        with open(file, "wb") as f:
            f.write(good)
        self.assertEqual(self.open()[0].promised, 150)

    def test_a_promise_is_durable_before_it_counts_and_a_crash_leaves_the_last_one(self) -> None:
        s, _ = self.open()
        s.promise(150)
        done: list[str] = []
        real = (storage._full_sync, os.replace, storage._sync_dir)

        def step(name: str, fn: Any) -> Any:
            def run(*a: Any) -> None:
                done.append(name)
                fn(*a)
            return run

        with mock.patch.object(storage, "_full_sync", step("sync", real[0])), mock.patch.object(os, "replace", step("replace", real[1])), \
                mock.patch.object(storage, "_sync_dir", step("directory", lambda *a: None)):
            s.promise(200)
        self.assertEqual(done, ["sync", "replace", "directory"])
        with mock.patch.object(os, "replace", side_effect=OSError("crash")):
            with self.assertRaises(OSError):
                s.promise(60)
        self.assertEqual(s.promised, 200)
        s.close()
        s, _ = self.open()
        self.assertEqual(s.promised, 200)
        self.assertEqual([f for f in os.listdir(self.path()) if f.endswith(".tmp")], [])

    def test_a_directory_gets_an_id_once_and_keeps_it(self) -> None:
        s, _ = self.open()
        first = s.dir_id
        self.assertRegex(first, "^[0-9a-f]{32}$")
        self.assertTrue(os.path.exists(os.path.join(self.path(), "IDENTITY")))
        s.persist({"termVote": {"currentTerm": 3, "votedFor": 2}})
        s.close()
        s, state = self.open()
        self.assertEqual(s.dir_id, first)  # the same directory, the same id
        assert state is not None
        self.assertEqual((state["currentTerm"], state["votedFor"]), (3, 2))
        s.close()
        other, _ = self.open("m")
        self.assertNotEqual(other.dir_id, first)
        # A directory from before IDENTITY: it opens as it did, its state intact, and gets an id.
        os.unlink(os.path.join(self.path(), "IDENTITY"))
        s, state = self.open()
        assert state is not None
        self.assertEqual((state["currentTerm"], state["votedFor"]), (3, 2))
        self.assertRegex(s.dir_id, "^[0-9a-f]{32}$")
        self.assertNotEqual(s.dir_id, first)
        s.close()
        # Gone with the rest of the directory and initialized again (the helper does what an operator
        # must not): a new id, which is what its peers will notice.
        shutil.rmtree(self.path())
        s, state = self.open()
        self.assertIsNone(state)
        self.assertNotIn(s.dir_id, (first, other.dir_id))
        self.assertEqual(s.peers, {})

    def test_an_id_is_durable_before_open_returns(self) -> None:
        # On a directory with state and no IDENTITY yet (one from before it), so the steps watched
        # are IDENTITY's own, not a first checkpoint's.
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 4, "votedFor": 1}})
        s.close()
        os.unlink(os.path.join(self.path(), "IDENTITY"))
        done: list[str] = []
        real = (storage._full_sync, os.replace)

        def sync(fd: int, mode: str) -> None:
            done.append("sync")
            real[0](fd, mode)

        def replace(a: str, b: str) -> None:
            done.append(f"replace {os.path.basename(a)} {os.path.basename(b)}")
            real[1](a, b)

        with mock.patch.object(storage, "_full_sync", side_effect=sync), \
                mock.patch.object(os, "replace", side_effect=replace), \
                mock.patch.object(storage, "_sync_dir", side_effect=lambda *a: done.append("directory")):
            s, state = self.open()
        assert state is not None
        self.assertEqual(state["currentTerm"], 4)
        at = done.index("replace IDENTITY.tmp IDENTITY")
        self.assertEqual(done[at - 1:at + 2], ["sync", "replace IDENTITY.tmp IDENTITY", "directory"])
        s.close()
        # A crash at IDENTITY's rename: opening fails, no id is on disk, and the next open draws one.
        os.unlink(os.path.join(self.path(), "IDENTITY"))

        def crash_identity(a: str, b: str) -> None:
            if b.endswith("IDENTITY"):
                raise OSError("crash")
            real[1](a, b)

        with mock.patch.object(os, "replace", side_effect=crash_identity):
            with self.assertRaisesRegex(OSError, "crash"):
                self.open()
        self.assertFalse(os.path.exists(os.path.join(self.path(), "IDENTITY")))
        s, state = self.open()  # the leftover .tmp is cleared, and an id drawn
        assert state is not None
        self.assertEqual(state["currentTerm"], 4)
        self.assertRegex(s.dir_id, "^[0-9a-f]{32}$")
        self.assertEqual([f for f in os.listdir(self.path()) if f.endswith(".tmp")], [])

    def test_a_directory_that_was_not_initialized_or_lost_its_data_does_not_open(self) -> None:
        def refused(path: str, says: str, node: int = 1) -> str:
            before = sorted(os.listdir(path)) if os.path.isdir(path) else None
            st = Storage(path, node, sync_mode=SYNC)
            with self.assertRaises(StorageError) as e:
                st.open()
            st.close()  # nothing held: closing again is harmless
            if before is not None:  # nothing made but the lock, and the lock let go
                self.assertEqual(sorted(set(os.listdir(path)) - {"LOCK"}), [n for n in before if n != "LOCK"])
                fd = os.open(os.path.join(path, "LOCK"), os.O_RDWR)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    os.close(fd)
            msg = str(e.exception)
            self.assertTrue(msg.startswith(f"{path} {says}"), msg)
            return msg

        def holding(name: str, *files: str) -> str:
            d = self.path(name)
            os.makedirs(d)
            for f in files:
                with open(os.path.join(d, f), "wb") as fh:
                    fh.write(b"{}")
            return d

        LOG = "log-" + "0" * 20
        not_init = "is not initialized: it has no IDENTITY and no data."
        # Missing: refused, and not made (an open no longer creates the directory).
        missing = os.path.join(self.path("gone"), "deeper")
        msg = refused(missing, not_init)
        self.assertIn(f"python -m raft_kv init {missing} 1)", msg)
        self.assertIn("do not: remove 1 from the cluster", msg)
        self.assertFalse(os.path.exists(self.path("gone")))
        # Empty, or holding only what is not data: a lock, a leftover, near-miss names, a log alone.
        msg = refused(holding("e"), not_init, 7)
        self.assertIn("python -m raft_kv init", msg)
        self.assertIn("remove 7 from the cluster", msg)
        empty: list[tuple[str, ...]] = [("LOCK",), ("PROMISE",), ("IDENTITY.tmp",), ("checkpoint-1",), ("checkpoint-000000000000000000001",),
                      ("checkpoint-0000000000000000000\u0661",), ("checkpoint-00000000000000000000\n",), (LOG,),
                                         ("log-00000000000000000007",)]
        for files in empty:
            with self.subTest(files=files):
                refused(holding(f"n{len(os.listdir(self.dir))}", *files), not_init)
        # A file is not a directory.
        plain = self.path("file")
        with open(plain, "w") as fh:
            fh.write("x")
        refused(plain, "is not a directory")
        # Lost: IDENTITY without a checkpoint (init writes it after one), or PEERS without IDENTITY.
        lost: list[tuple[str, ...]] = [("IDENTITY",), ("IDENTITY", "PEERS"), ("IDENTITY", LOG), ("IDENTITY", "PROMISE")]
        for files in lost:
            with self.subTest(files=files):
                msg = refused(holding(f"n{len(os.listdir(self.dir))}", *files), "has an IDENTITY but no checkpoint: the data of server 1 is gone. ")
                self.assertTrue(msg.endswith("remove 1 from the cluster and add the machine under a new id"), msg)
        refused(holding("p", "PEERS"), "has PEERS but no IDENTITY and no checkpoint: its data is gone. Do not initialize")
        # A real directory that lost files.
        s, _ = self.open("ran")
        s.persist({"termVote": {"currentTerm": 4, "votedFor": 2}})
        s.close()
        for n in os.listdir(self.path("ran")):
            if n.startswith("checkpoint-"):
                os.unlink(os.path.join(self.path("ran"), n))
        refused(self.path("ran"), "has an IDENTITY but no checkpoint")
        s, _ = self.open("ran2")
        s.remember_peer(2, "a" * 32)
        s.close()
        os.unlink(os.path.join(self.path("ran2"), "IDENTITY"))
        refused(self.path("ran2"), "has data and PEERS but no IDENTITY, so it ran with one and lost it")
        # Data from before IDENTITY (a checkpoint, no PEERS) opens as it did, and gets an id.
        s, _ = self.open("old")
        s.persist({"termVote": {"currentTerm": 2, "votedFor": None}})
        s.close()
        os.unlink(os.path.join(self.path("old"), "IDENTITY"))
        st = Storage(self.path("old"), 1, sync_mode=SYNC)
        state = st.open()
        assert state is not None
        self.assertEqual(state["currentTerm"], 2)
        self.assertRegex(st.dir_id, "^[0-9a-f]{32}$")
        st.close()

    def test_init_makes_a_checkpoint_then_an_id_once_and_only_in_an_empty_directory(self) -> None:
        d = os.path.join(self.path("a"), "nested")  # made, parents included
        made = storage.init_directory(d, 3, SYNC)
        self.assertRegex(made, "^[0-9a-f]{32}$")
        self.assertEqual(sorted(os.listdir(d)), ["IDENTITY", "LOCK", "checkpoint-00000000000000000000", "log-00000000000000000000"])
        with open(os.path.join(d, "IDENTITY"), "rb") as f:
            self.assertEqual(json.loads(read_frames(f.read())[0][0]), {"node": 3, "dir": made})
        st = Storage(d, 3, sync_mode=SYNC)
        self.assertIsNone(st.open())  # nothing stored yet
        self.assertEqual(st.dir_id, made)
        with self.assertRaisesRegex(StorageError, f"^{re.escape(d)} is in use by another process$"):
            storage.init_directory(d, 3, SYNC)
        st.persist({"termVote": {"currentTerm": 1, "votedFor": 3}})
        st.close()
        # Never again: initialized, then holding data, the id unchanged either way.
        with self.assertRaisesRegex(StorageError, f"^{re.escape(d)} is initialized already: not initializing it again$"):
            storage.init_directory(d, 3, SYNC)
        os.unlink(os.path.join(d, "IDENTITY"))
        with self.assertRaisesRegex(StorageError, f"^{re.escape(d)} is not empty \\(checkpoint-0+, log-0+\\): not initializing it$"):
            storage.init_directory(d, 3, SYNC)
        self.assertFalse(os.path.exists(os.path.join(d, "IDENTITY")))
        # Someone else's files: named, three at most, and nothing deleted, .tmp files included.
        e = self.path("b")
        os.makedirs(e)
        for n in ("photos", "a.txt", "draft.tmp", "a.txt.tmp"):
            open(os.path.join(e, n), "w").close()
        with self.assertRaisesRegex(StorageError, r" is not empty \(a\.txt, photos\): not initializing it$"):
            storage.init_directory(e, 1, SYNC)
        self.assertEqual(sorted(os.listdir(e)), ["LOCK", "a.txt", "a.txt.tmp", "draft.tmp", "photos"])
        for n in ("b", "c"):
            open(os.path.join(e, n), "w").close()
        with self.assertRaisesRegex(StorageError, r" is not empty \(a\.txt, b, c, …\): not initializing it$"):
            storage.init_directory(e, 1, SYNC)
        fd = os.open(os.path.join(e, "LOCK"), os.O_RDWR)  # a refused init lets the lock go
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)
        g = self.path("g")
        os.makedirs(g)
        with open(os.path.join(g, "log-00000000000000000000"), "wb") as fh:
            fh.write(b"x")
        with self.assertRaisesRegex(StorageError, r" is not empty \(log-0{20}\)"):
            storage.init_directory(g, 1, SYNC)
        h = self.path("h")  # an empty checkpoint is not a leftover: checkpoints land by rename
        os.makedirs(h)
        open(os.path.join(h, "checkpoint-00000000000000000000"), "w").close()
        with self.assertRaisesRegex(StorageError, r" is not empty \(checkpoint-0{20}\)"):
            storage.init_directory(h, 1, SYNC)
        os.makedirs(os.path.join(g, "log-00000000000000000001"))  # a directory under a log's name
        with self.assertRaisesRegex(StorageError, r" is not empty \(log-0{20}, log-0{19}1\)"):
            storage.init_directory(g, 1, SYNC)
        os.makedirs(os.path.join(self.path("c"), "sub"))  # a directory inside counts too
        with self.assertRaisesRegex(StorageError, r" is not empty \(sub\)"):
            storage.init_directory(self.path("c"), 1, SYNC)
        # LOCK and leftover .tmp files alone are not content: the .tmp files are cleared.
        left = self.path("f")
        os.makedirs(left)
        for n in ("LOCK", "IDENTITY.tmp", "x.tmp"):
            open(os.path.join(left, n), "w").close()
        storage.init_directory(left, 1, SYNC)
        self.assertEqual(sorted(os.listdir(left)), ["IDENTITY", "LOCK", "checkpoint-00000000000000000000", "log-00000000000000000000"])
        with self.assertRaises(FileExistsError):  # a file in the way: the command line reports it
            storage.init_directory(os.path.join(left, "IDENTITY"), 1, SYNC)

    def test_init_is_durable_before_it_returns_and_a_crash_leaves_a_directory_that_opens_or_is_refused(self) -> None:
        d = os.path.join(self.path("top"), "mid", "n")
        done: list[str] = []
        real = (storage._full_sync, os.replace)

        def sync(fd: int, mode: str) -> None:
            done.append("sync")
            real[0](fd, mode)

        def replace(a: str, b: str) -> None:
            done.append(f"replace {os.path.basename(a)} {os.path.basename(b)}")
            real[1](a, b)

        def sync_dir(path: str, mode: str) -> None:
            done.append(f"directory {os.path.relpath(path, self.dir)}")

        with mock.patch.object(storage, "_full_sync", side_effect=sync), \
                mock.patch.object(os, "replace", side_effect=replace), \
                mock.patch.object(storage, "_sync_dir", side_effect=sync_dir):
            storage.init_directory(d, 1, SYNC)
        # The new directories' entries first, top down; then checkpoint-0; IDENTITY last.
        self.assertEqual(done[:3], ["directory .", "directory top", "directory top/mid"])
        at = done.index("replace IDENTITY.tmp IDENTITY")
        self.assertEqual(done[at - 1:], ["sync", "replace IDENTITY.tmp IDENTITY", "directory top/mid/n"])
        self.assertLess(done.index("replace checkpoint-00000000000000000000.tmp checkpoint-00000000000000000000"), at)
        self.assertIn("directory top/mid/n", done[3:at])  # checkpoint-0 durable before IDENTITY is written
        # An existing parent is not synced again for nothing.
        done.clear()
        with mock.patch.object(storage, "_sync_dir", side_effect=sync_dir):
            storage.init_directory(self.path("solo"), 1, SYNC)
        self.assertEqual(done[0], "directory .")
        self.assertNotIn("directory top", done)

        # A crash at IDENTITY's rename: a checkpoint and no IDENTITY, a server that never ran. It
        # opens as one from before IDENTITY would, with an id of its own; init again is refused.
        e = self.path("crash")

        def crash_identity(a: str, b: str) -> None:
            if b.endswith("IDENTITY"):
                raise OSError("crash")
            real[1](a, b)

        with mock.patch.object(os, "replace", side_effect=crash_identity):
            with self.assertRaisesRegex(OSError, "crash"):
                storage.init_directory(e, 1, SYNC)
        self.assertNotIn("IDENTITY", os.listdir(e))
        with self.assertRaisesRegex(StorageError, "is not empty"):
            storage.init_directory(e, 1, SYNC)
        st = Storage(e, 1, sync_mode=SYNC)
        self.assertIsNone(st.open())
        self.assertRegex(st.dir_id, "^[0-9a-f]{32}$")
        st.close()
        # A crash before checkpoint-0 lands (its log made, empty): still not initialized, and init
        # again clears the log and works. A log with anything in it is not a leftover.
        f = self.path("early")

        def crash_checkpoint(a: str, b: str) -> None:
            raise OSError("crash")

        with mock.patch.object(os, "replace", side_effect=crash_checkpoint):
            with self.assertRaisesRegex(OSError, "crash"):
                storage.init_directory(f, 1, SYNC)
        with self.assertRaisesRegex(StorageError, "is not initialized"):
            Storage(f, 1, sync_mode=SYNC).open()
        self.assertIn("log-00000000000000000000", os.listdir(f))
        made = storage.init_directory(f, 1, SYNC)  # the leftovers cleared
        st = Storage(f, 1, sync_mode=SYNC)
        st.open()
        self.assertEqual(st.dir_id, made)
        self.assertEqual([n for n in os.listdir(f) if n.endswith(".tmp")], [])
        st.close()

    def test_a_crash_at_any_step_of_init_leaves_a_directory_that_opens_or_takes_init_again(self) -> None:
        # Never a directory locked out: each sync, rename and directory sync of init in turn.
        real = (storage._full_sync, storage._sync_dir, os.replace)
        outcomes: set[str] = set()
        k = 0
        while True:
            d = os.path.join(self.path(f"c{k}"), "n")
            calls = [0]

            def step(fn: Any) -> Any:
                def wrapped(*a: Any) -> Any:
                    calls[0] += 1
                    if calls[0] == k + 1:
                        raise OSError("crash")
                    return fn(*a)
                return wrapped

            with mock.patch.object(storage, "_full_sync", side_effect=step(real[0])), \
                    mock.patch.object(storage, "_sync_dir", side_effect=step(real[1])), \
                    mock.patch.object(os, "replace", side_effect=step(real[2])):
                try:
                    storage.init_directory(d, 1, SYNC)
                except OSError:
                    crashed = True
                else:
                    crashed = False
            if not crashed:
                break
            st = Storage(d, 1, sync_mode=SYNC)
            try:
                st.open()
                outcomes.add("opens")
                self.assertRegex(st.dir_id, "^[0-9a-f]{32}$")
            except StorageError as e:
                self.assertIn("is not initialized", str(e), f"crash at step {k}")
                made = storage.init_directory(d, 1, SYNC)
                st = Storage(d, 1, sync_mode=SYNC)
                st.open()
                self.assertEqual(st.dir_id, made)
                outcomes.add("init again")
            finally:
                st.close()
            k += 1
        self.assertGreaterEqual(k, 7)  # 2 parents, checkpoint-0's sync, rename and directory, IDENTITY's
        self.assertEqual(outcomes, {"opens", "init again"})

    def test_a_damaged_or_foreign_identity_refuses_to_open(self) -> None:
        s, _ = self.open()
        s.close()
        file = os.path.join(self.path(), "IDENTITY")
        with open(file, "rb") as f:
            good = f.read()
        hexid = "0" * 32
        for bad in (b"", good[:-1], good + good, good + b"x",
                    *(encode_frame(p.encode()) for p in ("{}", "null", "[]", '"x"', '{"node":1}', '{"dir":"' + hexid + '"}',
                                                         '{"node":1,"dir":null}', '{"node":1,"dir":7}',
                                                         '{"node":1,"dir":"' + "0" * 31 + '"}', '{"node":1,"dir":"' + "0" * 33 + '"}',
                                                         '{"node":1,"dir":"' + "A" * 32 + '"}', '{"node":"1","dir":"' + hexid + '"}',
                                                         '{"node":true,"dir":"' + hexid + '"}', "{"))):
            with self.subTest(bad=bad):
                with open(file, "wb") as f:
                    f.write(bad)
                with self.assertRaisesRegex(StorageError, "^" + re.escape(self.path()) + ": IDENTITY is damaged"):
                    self.open()
        with open(file, "wb") as f:
            f.write(encode_frame(('{"node":2,"dir":"' + hexid + '"}').encode()))
        with self.assertRaisesRegex(StorageError, "IDENTITY belongs to node 2, not 1$"):
            self.open()
        with open(file, "wb") as f:
            f.write(good)
        self.assertEqual(self.open()[0].dir_id, json.loads(read_frames(good)[0][0])["dir"])

    def test_the_ids_peers_sent_are_kept_durably_and_damage_refuses_to_open(self) -> None:
        s, _ = self.open()
        a, b = "a" * 32, "b" * 32
        self.assertEqual(s.peers, {})
        done: list[str] = []
        real = (storage._full_sync, os.replace)

        def step(name: str, fn: Any) -> Any:
            def run(*x: Any) -> None:
                done.append(name)
                fn(*x)
            return run

        with mock.patch.object(storage, "_full_sync", step("sync", real[0])), mock.patch.object(os, "replace", step("replace", real[1])), \
                mock.patch.object(storage, "_sync_dir", step("directory", lambda *x: None)):
            s.remember_peer(3, a)
        self.assertEqual(done, ["sync", "replace", "directory"])
        self.assertEqual(s.remember_peer(12, b), b)
        self.assertEqual(s.remember_peer(3, b), a)  # the first stands, and is returned
        self.assertEqual(s.remember_peer(3, a), a)
        for bad in (b.upper(), "b" * 31, "", "x" * 32):
            with self.assertRaisesRegex(ValueError, "^not a directory id"):
                s.remember_peer(4, bad)
        with mock.patch.object(os, "replace", side_effect=OSError("crash")):
            with self.assertRaises(OSError):
                s.remember_peer(5, a)
        self.assertEqual(s.peers, {3: a, 12: b})  # unchanged by what failed
        s.close()
        with self.assertRaisesRegex(StorageError, "not open"):
            s.remember_peer(6, a)
        s, _ = self.open()
        self.assertEqual(s.peers, {3: a, 12: b})
        s.close()
        file = os.path.join(self.path(), "PEERS")
        with open(file, "rb") as r:
            good = r.read()
        self.assertEqual(json.loads(read_frames(good)[0][0]), {"peers": {"12": b, "3": a}})
        for damaged in (b"", good[:-1], good + b"x",
                    *(encode_frame(p.encode()) for p in ("{}", "null", "[]", '{"peers":[]}', '{"peers":{"x":"' + a + '"}}',
                                                         '{"peers":{"-1":"' + a + '"}}', '{"peers":{"3":7}}', '{"peers":{"3":"x"}}',
                                                         '{"peers":{"3":"' + a.upper() + '"}}', '{"peers":{"03":"' + a + '"}}',
                                                         '{"peers":{"\u00b2":"' + a + '"}}', '{"peers":{"\u0661":"' + a + '"}}',
                                                         '{"peers":{" 3":"' + a + '"}}', "{"))):
            with self.subTest(damaged=damaged):
                with open(file, "wb") as w:
                    w.write(damaged)
                with self.assertRaisesRegex(StorageError, "^" + re.escape(self.path()) + ": PEERS is damaged"):
                    self.open()
        with open(file, "wb") as w:
            w.write(encode_frame(b'{"peers":{}}'))
        self.assertEqual(self.open()[0].peers, {})

    def test_sync_mode_must_be_known(self) -> None:
        for mode in ("full", "fsync"):
            Storage(self.path(mode), 1, sync_mode=mode)
        for bad in ("", "FULL", "none"):
            with self.assertRaisesRegex(ValueError, "sync_mode is one of"):
                Storage(self.path("bad"), 1, sync_mode=bad)

    def test_full_sync_falls_back_to_fsync_where_the_file_system_refuses(self) -> None:
        import fcntl
        from unittest import mock

        from raft_kv import storage

        calls: list[str] = []

        def refuse(fd: int, op: int, *a: Any) -> int:
            calls.append("fcntl")
            raise OSError(errno.ENOTSUP, "Operation not supported")

        with mock.patch.object(fcntl, "F_FULLFSYNC", 51, create=True), \
                mock.patch.object(fcntl, "fcntl", refuse), \
                mock.patch.object(os, "fsync", lambda fd: calls.append("fsync")):  # the modules storage uses
            storage._full_sync(7, "full")
            self.assertEqual(calls, ["fcntl", "fsync"])
            calls.clear()
            storage._full_sync(7, "fsync")  # fsync mode never asks for F_FULLFSYNC
            self.assertEqual(calls, ["fsync"])

    def test_a_sync_mark_counts_only_when_it_is_one_synced_integer(self) -> None:
        from raft_kv.storage import _marks_from

        frames = [b"not json", b'{"synced": 7}', b'{"synced": "99"}', b'{"synced": 99, "x": 1}', b"[99]",
                  b'{"synced": true}', b'{"synced": 5}']
        data = b"".join(encode_frame(f) for f in frames)
        self.assertEqual(_marks_from(data, 0), 7)  # the most any valid mark says; the rest are ignored
        self.assertEqual(_marks_from(data[: len(encode_frame(frames[0]))], 0), 0)  # no mark at all
        self.assertEqual(_marks_from(encode_frame(b'{"synced": true}'), 0), 0)  # true is not 1 here

    def test_a_damaged_checkpoint_refuses_to_open(self) -> None:
        snap = {"lastIncludedIndex": 1, "lastIncludedTerm": 1, "config": [1], "data": None}
        s, _ = self.open()
        s.persist({"termVote": {"currentTerm": 1, "votedFor": None}, "log": {"from": 1, "entries": [{"term": 1, "command": None}]}})
        s.persist({"snapshot": snap})
        s.close()
        cp = os.path.join(self.path(), "checkpoint-00000000000000000001")
        with open(cp, "rb") as f:
            good = f.read()
        for name, bad in (("two frames", good + good), ("torn", good[:-1]), ("empty", b"")):
            with self.subTest(name):
                with open(cp, "wb") as f:
                    f.write(bad)
                with self.assertRaisesRegex(StorageError, "^" + re.escape(cp) + " is not one valid frame$"):
                    self.open()
        with open(cp, "wb") as f:
            f.write(good)
        _, state = self.open()
        self.assertEqual(state["snapshot"], snap)  # type: ignore[index]

    def test_sync_and_persist_on_storage_that_is_not_open_are_refused(self) -> None:
        storage.init_directory(self.path(), 1, SYNC)
        s = Storage(self.path(), 1, sync_mode=SYNC)
        with self.assertRaisesRegex(StorageError, "storage is not open"):
            s.sync()
        s.open()
        s.sync()
        s.close()
        with self.assertRaisesRegex(StorageError, "storage is not open"):
            s.sync()


    # --- The format (DECISIONS.md, "A format version") ---------------------------

    def snapshot_dir(self, name: str = "n") -> None:
        """A directory at generation 1: a snapshot at 2, entries 3 and 4, closed."""
        s, _ = self.open(name)
        s.persist({"termVote": {"currentTerm": 2, "votedFor": 1},
                   "snapshot": {"lastIncludedIndex": 2, "lastIncludedTerm": 1, "config": [1, 2, 3], "data": {"a": 1}},
                   "log": {"from": 3, "entries": [{"term": 2, "command": "x"}, {"term": 2, "command": "y"}]}})
        s.sync()
        s.close()

    def checkpoint(self, name: str = "n") -> tuple[str, dict[str, Any]]:
        """The newest checkpoint's path and its object."""
        d = self.path(name)
        path = os.path.join(d, max(f for f in os.listdir(d) if f.startswith("checkpoint-")))
        with open(path, "rb") as f:
            payloads, _, why = read_frames(f.read())
        self.assertEqual((len(payloads), why), (1, None))
        doc = json.loads(payloads[0])
        self.assertIsInstance(doc, dict)
        return path, doc

    def files(self, name: str = "n") -> dict[str, bytes]:
        d = self.path(name)
        out = {}
        for f in sorted(os.listdir(d)):
            with open(os.path.join(d, f), "rb") as h:
                out[f] = h.read()
        return out

    def test_checkpoints_are_written_with_the_format(self) -> None:
        self.assertEqual(storage.FORMAT, 4)
        self.open()
        _, doc = self.checkpoint()  # init's checkpoint-0
        self.assertEqual(list(doc), ["format", "node", "state"])
        self.assertEqual(doc["format"], 2)
        self.snapshot_dir("m")
        path, doc = self.checkpoint("m")
        self.assertTrue(path.endswith("checkpoint-00000000000000000001"))
        self.assertEqual((list(doc), doc["format"]), (["format", "node", "state"], 2))

    def test_a_directory_written_by_d7285c7_opens_and_takes_the_format_at_its_next_checkpoint(self) -> None:
        # Written by tests/fixtures/gen_dir_d7285c7.py with that commit's code: format 1, no
        # "format", no IDENTITY, a later generation, a log of records and sync marks, PROMISE.
        for node in (1, 2, 3):
            name = f"old{node}"
            shutil.copytree(os.path.join(FIX, "dir-d7285c7", str(node)), self.path(name))
            before = self.files(name)
            path, doc = self.checkpoint(name)
            self.assertNotIn("format", doc)
            s = Storage(self.path(name), node, sync_mode=SYNC)
            self.addCleanup(s.close)
            state = s.open()
            assert state is not None and state["snapshot"] is not None
            self.assertEqual(state["currentTerm"], 1)
            self.assertEqual(state["snapshot"]["lastIncludedIndex"], 16)
            self.assertEqual(state["snapshot"]["config"], [1, 2, 3])
            self.assertEqual(state["snapshot"]["lastIncludedIndex"] + len(state["log"]), 21)
            self.assertEqual(state["log"][-1]["command"], {"command": {"k": "k1", "v": 19}})
            self.assertGreater(s.promised, 0)
            self.assertRegex(s.dir_id, r"\A[0-9a-f]{32}\Z")  # drawn: a directory from before IDENTITY
            # Opening rewrote nothing it had: the checkpoint stays format 1 until the next one.
            after = self.files(name)
            self.assertEqual(sorted(after), sorted([*before, "IDENTITY", "LOCK"]))
            self.assertEqual({f: after[f] for f in before}, before)
            s.persist({"snapshot": {"lastIncludedIndex": 21, "lastIncludedTerm": 1, "config": [1, 2, 3],
                                    "data": {"d": {}, "applied": 21}}})
            s.sync()
            s.close()
            path, doc = self.checkpoint(name)
            self.assertTrue(path.endswith("checkpoint-00000000000000000003"))
            self.assertEqual(doc["format"], 2)
            s = Storage(self.path(name), node, sync_mode=SYNC)
            self.addCleanup(s.close)
            again = s.open()
            assert again is not None and again["snapshot"] is not None
            self.assertEqual((again["currentTerm"], again["snapshot"]["lastIncludedIndex"], again["log"]), (1, 21, []))
            s.close()

    def test_a_directory_says_so_before_it_holds_a_session_with_an_owner(self) -> None:
        # Otherwise an older server opened it, took the entries with owners for none, and lost what they wrote.
        def log(at: int, *commands: Any) -> dict[str, Any]:
            return {"log": {"from": at, "entries": [{"term": 1, "command": c} for c in commands]}}

        plain = [None, "x", {"config": [1]}, {"command": {"session": {"owner": "a"}}}, {"session": {"client": "1", "seq": 1}, "command": {"owner": 1}},
                 {"register": {"max": 1}}, {"session": "owner"}]
        for k, owned in enumerate(({"session": {"client": "1", "seq": 1, "owner": "a"}, "command": 1}, {"register": {"max": 1, "owner": "a", "each": 1}})):
            for old in (False, True):
                name = f"m{k}{old}"
                if old:
                    shutil.copytree(os.path.join(FIX, "dir-d7285c7", "1"), self.path(name))
                else:
                    self.snapshot_dir(name)
                s = Storage(self.path(name), 1, sync_mode=SYNC)
                self.addCleanup(s.close)
                state = s.open()
                assert state is not None and state["snapshot"] is not None
                at = state["snapshot"]["lastIncludedIndex"] + len(state["log"]) + 1
                path, was = self.checkpoint(name)
                s.persist({"termVote": {"currentTerm": 9, "votedFor": None}, **log(at, *plain)})
                self.assertEqual(self.checkpoint(name), (path, was))
                writes: list[Any] = []
                real = storage._write_all

                def write(fd: int, data: bytes) -> None:
                    with open(path, "rb") as f:
                        writes.append(json.loads(read_frames(f.read())[0][0]).get("format", 1))
                    real(fd, data)

                with mock.patch.object(storage, "_write_all", write):
                    s.persist(log(at + len(plain), "y", owned))
                    s.persist(log(at + len(plain) + 2, owned))
                before = 1 if old else 2
                self.assertEqual(writes, [before, 3, 3])  # the new checkpoint, and then the two records
                self.assertEqual(self.checkpoint(name), (path, {**was, "format": 3}))
                s.sync()
                s.close()
                s = Storage(self.path(name), 1, sync_mode=SYNC)
                self.addCleanup(s.close)
                again = s.open()
                assert again is not None
                self.assertEqual([e["command"] for e in again["log"]][-10:], [*plain, "y", owned, owned])
                # What is in it may still have owners, so its next checkpoint says so too.
                s.persist({"snapshot": {"lastIncludedIndex": at, "lastIncludedTerm": 1, "config": [1, 2, 3], "data": {}}})
                s.sync()
                s.close()
                self.assertEqual(self.checkpoint(name)[1]["format"], 3)

    def test_a_snapshot_with_an_owner_says_so_and_one_without_does_not(self) -> None:
        cases: list[tuple[Any, int]] = [(None, 2), ([1], 2), ({"sessions": 5}, 2), ({"sessions": [["1", 0, None, 5], 7]}, 2),
                                          ({"sessions": [["1", 0, None, 5], ["2", 0, None, 5, "a"]]}, 3), ({"addresses": []}, 2),
                                          ({"addresses": [{"server": 4, "peer": ["h", 1], "client": None}]}, 4)]
        for k, (data, want) in enumerate(cases):
            self.snapshot_dir(f"s{k}")
            s = Storage(self.path(f"s{k}"), 1, sync_mode=SYNC)
            self.addCleanup(s.close)
            s.open()
            s.persist({"snapshot": {"lastIncludedIndex": 9, "lastIncludedTerm": 9, "config": [1], "data": data}})
            s.sync()
            s.close()
            self.assertEqual(self.checkpoint(f"s{k}")[1]["format"], want, data)

    def test_a_directory_says_so_before_it_holds_an_address(self) -> None:
        """As with owners above: older servers would drop the address at their next snapshot, and open the directory after that."""
        placed: Any = {"address": {"server": 4, "peer": ["h", 1], "client": None}}

        def log(at: int, *commands: Any) -> Any:
            return {"log": {"from": at, "entries": [{"term": 9, "command": c} for c in commands]}}

        self.snapshot_dir("d")
        s = Storage(self.path("d"), 1, sync_mode=SYNC)
        self.addCleanup(s.close)
        state = s.open()
        assert state is not None and state["snapshot"] is not None
        at = state["snapshot"]["lastIncludedIndex"] + len(state["log"]) + 1
        path, was = self.checkpoint("d")
        s.persist(log(at, {"command": placed}, {"address": 5}))  # a client's own command is none, whatever it holds
        self.assertEqual(self.checkpoint("d"), (path, was))
        writes: list[Any] = []
        real = storage._write_all

        def write(fd: int, data: bytes) -> None:
            with open(path, "rb") as f:
                writes.append(json.loads(read_frames(f.read())[0][0])["format"])
            real(fd, data)

        with mock.patch.object(storage, "_write_all", write):
            s.persist(log(at + 2, "x", placed))
            s.persist(log(at + 4, placed))
        self.assertEqual(writes, [2, 4, 4])
        self.assertEqual(self.checkpoint("d"), (path, {**was, "format": 4}))
        s.sync()
        s.close()

    def test_a_directory_that_held_an_address_before_it_would_say_so_does_once_opened(self) -> None:
        """As versions of 2026-12-24 left them, in the log or in the snapshot. One in format 3, with owners in it too, goes to 4 as well."""
        placed: Any = {"address": {"server": 4, "peer": ["h", 1], "client": None}}
        owned = {"session": {"client": "2", "seq": 1, "at": 5, "idle": 9, "command": "x", "owner": "ann"}}
        snap = {"lastIncludedIndex": 9, "lastIncludedTerm": 9, "config": [1], "data": {"addresses": [placed["address"]]}}
        for name, fmt, state, want in (("log", 2, {"log": [{"term": 1, "command": placed}], "snapshot": None}, 4), ("snap", 2, {"log": [], "snapshot": snap}, 4),
                                       ("both", 3, {"log": [{"term": 1, "command": c} for c in (owned, placed)], "snapshot": None}, 4),
                                       ("owner", 3, {"log": [{"term": 1, "command": owned}], "snapshot": None}, 3),
                                       ("once", 3, {"log": [{"term": 1, "command": "x"}], "snapshot": None}, 3),  # never back
                                       ("none", 2, {"log": [{"term": 1, "command": "x"}], "snapshot": {**snap, "data": {"addresses": []}}}, 2)):
            with self.subTest(name):
                self.snapshot_dir(name)
                path, doc = self.checkpoint(name)
                doc = {**doc, "format": fmt, "state": {"currentTerm": 9, "votedFor": None, **state}}
                with open(path, "wb") as f:
                    f.write(encode_frame(json.dumps(doc, separators=(",", ":")).encode()))
                for x in os.listdir(self.path(name)):
                    if x.startswith("log-"):
                        os.truncate(os.path.join(self.path(name), x), 0)
                s = Storage(self.path(name), 1, sync_mode=SYNC)
                self.addCleanup(s.close)
                self.assertEqual(s.open(), doc["state"])
                self.assertEqual(self.checkpoint(name), (path, {**doc, "format": want}))
                s.persist({"snapshot": {**snap, "lastIncludedIndex": 20, "data": {}}})  # and so does its next checkpoint
                s.sync()
                s.close()
                self.assertEqual(self.checkpoint(name)[1]["format"], want)

    def test_a_directory_with_owners_says_so_before_it_holds_an_address(self) -> None:
        placed: Any = {"address": {"server": 4, "peer": ["h", 1], "client": None}}
        owned = {"session": {"client": "2", "seq": 1, "at": 5, "idle": 9, "command": "x", "owner": "ann"}}
        self.snapshot_dir("o")
        s = Storage(self.path("o"), 1, sync_mode=SYNC)
        self.addCleanup(s.close)
        state = s.open()
        assert state is not None and state["snapshot"] is not None
        at = state["snapshot"]["lastIncludedIndex"] + len(state["log"]) + 1
        for commands, want in (([owned], 3), ([owned, placed], 4), ([owned], 4)):
            s.persist({"log": {"from": at, "entries": [{"term": 9, "command": c} for c in commands]}})
            self.assertEqual(self.checkpoint("o")[1]["format"], want)

    def test_the_format_is_said_without_reading_the_rest(self) -> None:
        """What a large state took to decode and encode again stopped writes, on every voter at once."""
        placed: Any = {"address": {"server": 4, "peer": ["h", 1], "client": None}}
        self.snapshot_dir("q")
        s = Storage(self.path("q"), 1, sync_mode=SYNC)
        self.addCleanup(s.close)
        state = s.open()
        assert state is not None and state["snapshot"] is not None
        path, was = self.checkpoint("q")
        with mock.patch.object(storage, "_loads", side_effect=AssertionError("decoded")):
            s.persist({"log": {"from": state["snapshot"]["lastIncludedIndex"] + len(state["log"]) + 1, "entries": [{"term": 9, "command": placed}]}})
        self.assertEqual(self.checkpoint("q"), (path, {**was, "format": 4}))

    def test_a_newer_format_is_refused_before_anything_is_deleted_or_written(self) -> None:
        for fmt in (5, 10 ** 30):
            name = f"f{fmt % 1000}"
            self.snapshot_dir(name)
            path, doc = self.checkpoint(name)
            doc["format"] = fmt
            doc["node"] = 7  # another node's, in that format: the format is what is reported
            with open(path, "wb") as f:
                f.write(encode_frame(json.dumps(doc).encode()))
            # What an older format's opening would delete: a .tmp, and an empty log past the
            # newest checkpoint. A newer format may mean something else by them.
            for extra in ("checkpoint-00000000000000000002.tmp", "log-00000000000000000002"):
                open(os.path.join(self.path(name), extra), "wb").close()
            before = self.files(name)
            s = Storage(self.path(name), 1, sync_mode=SYNC)
            self.addCleanup(s.close)
            with self.assertRaises(StorageError) as e:
                s.open()
            self.assertEqual(str(e.exception), f"{path} is in format {fmt}, and this server opens formats 1 to 4: a newer "
                                               f"raft_kv wrote it. Run that version or a later one; nothing in "
                                               f"{self.path(name)} was changed")
            self.assertEqual(self.files(name), before)
            self.assertFalse(s._open)
            # And again: refused the same way.
            with self.assertRaises(StorageError):
                Storage(self.path(name), 1, sync_mode=SYNC).open()

    def test_a_newer_format_is_refused_first_whatever_else_the_directory_holds(self) -> None:
        # What else opening reads, and would act on or report, comes after the format: a newer
        # format may keep it elsewhere or mean something else by it.
        def newer(name: str, change: Any) -> None:
            path, doc = self.checkpoint(name)
            doc["format"] = 5
            change(doc)
            with open(path, "wb") as f:
                f.write(encode_frame(json.dumps(doc).encode()))

        def refused(name: str) -> None:
            before = self.files(name)
            with self.assertRaisesRegex(StorageError, r"is in format 5, and this server opens formats 1 to 4") as e:
                Storage(self.path(name), 1, sync_mode=SYNC).open()
            self.assertTrue(str(e.exception).endswith(f"nothing in {self.path(name)} was changed"))
            self.assertEqual(self.files(name), before, name)

        # The fixture's shape, in format 5: no IDENTITY to draw, no LOCK to create.
        shutil.copytree(os.path.join(FIX, "dir-d7285c7", "1"), self.path("nolock"))
        newer("nolock", lambda d: None)
        self.assertNotIn("LOCK", self.files("nolock"))
        refused("nolock")
        # PEERS without IDENTITY: otherwise "it ran with one and lost it: remove it from the cluster".
        self.snapshot_dir("peers")
        os.rename(os.path.join(self.path("peers"), "IDENTITY"), os.path.join(self.path("peers"), "PEERS"))
        newer("peers", lambda d: None)
        refused("peers")
        # A damaged PROMISE: otherwise its own refusal, which says to delete it.
        self.snapshot_dir("promise")
        with open(os.path.join(self.path("promise"), "PROMISE"), "wb") as f:
            f.write(b"garbage")
        newer("promise", lambda d: None)
        refused("promise")
        # No state: otherwise "not an object holding a state".
        self.snapshot_dir("nostate")
        newer("nostate", lambda d: d.pop("state"))
        refused("nostate")
        # An older checkpoint in format 5 beside a newest in 2 is not looked at: only the newest says.
        self.snapshot_dir("older")
        path, doc = self.checkpoint("older")
        with open(path.replace("-00000000000000000001", "-00000000000000000000"), "wb") as f:
            f.write(encode_frame(json.dumps({**doc, "format": 5}).encode()))
        s = Storage(self.path("older"), 1, sync_mode=SYNC)
        self.addCleanup(s.close)
        self.assertIsNotNone(s.open())

    def test_the_format_must_be_a_whole_number_from_1(self) -> None:
        for k, fmt in enumerate([1, 2, 3, 4, "absent"]):
            name = f"ok{k}"
            self.snapshot_dir(name)
            path, doc = self.checkpoint(name)
            if fmt == "absent":
                del doc["format"]
            else:
                doc["format"] = fmt
            with open(path, "wb") as f:
                f.write(encode_frame(json.dumps(doc).encode()))
            s = Storage(self.path(name), 1, sync_mode=SYNC)
            self.addCleanup(s.close)
            state = s.open()
            assert state is not None
            self.assertEqual([e["command"] for e in state["log"]], ["x", "y"])
            s.close()
        bads: list[Any] = [0, -1, "2", 2.0, 1.0, True, None, [2], {}]
        for k, bad in enumerate(bads):
            name = f"bad{k}"
            self.snapshot_dir(name)
            path, doc = self.checkpoint(name)
            doc["format"] = bad
            with open(path, "wb") as f:
                f.write(encode_frame(json.dumps(doc).encode()))
            open(os.path.join(self.path(name), "x.tmp"), "wb").close()
            before = self.files(name)
            s = Storage(self.path(name), 1, sync_mode=SYNC)
            self.addCleanup(s.close)
            with self.assertRaises(StorageError) as e:
                s.open()
            self.assertEqual(str(e.exception), f"{path}: the format is {_short(bad)}, not a whole number from 1", bad)
            self.assertEqual(self.files(name), before, bad)
        # A checkpoint that is not an object is reported as such, as before.
        self.snapshot_dir("list")
        path, _ = self.checkpoint("list")
        with open(path, "wb") as f:
            f.write(encode_frame(b"[2]"))
        with self.assertRaisesRegex(ValueError, "not an object holding a state: \\[2\\]"):
            Storage(self.path("list"), 1, sync_mode=SYNC).open()
        # An object in format 2 with no state: as before.
        with open(path, "wb") as f:
            f.write(encode_frame(b'{"format":2,"node":1}'))
        with self.assertRaisesRegex(ValueError, "not an object holding a state"):
            Storage(self.path("list"), 1, sync_mode=SYNC).open()


if __name__ == "__main__":
    unittest.main()
