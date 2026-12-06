"""The power cut's bookkeeping (cluster.cut_to_journal) and the journal it reads (kv_server.journal_syncs)."""

import json
import os
import random
import shutil
import tempfile
import unittest
from collections import Counter
from typing import Any, Callable, Optional

from raft_kv.storage import Storage, StorageError

from .cluster import TAIL_KINDS, cut_to_journal, damage_tail
from .fileid import ident_path
from .kv_server import journal_syncs
from .test_storage import fold, record_runs, seed_record

#: Trials of the torn-tail test (RAFT_TORN_TRIALS to change).
TORN_TRIALS = int(os.environ.get("RAFT_TORN_TRIALS", "400"))


class PowerCutTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = os.path.realpath(tempfile.mkdtemp())
        self.data = os.path.join(self.root, "data")
        os.mkdir(self.data)
        self.journal = os.path.join(self.root, "journal.jsonl")

    def tearDown(self) -> None:
        shutil.rmtree(self.root, True)

    def write(self, name: str, data: bytes, sync: bool) -> None:
        fd = os.open(os.path.join(self.data, name), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            os.write(fd, data)
            if sync:
                os.fsync(fd)
        finally:
            os.close(fd)

    def sync_dir(self) -> None:
        fd = os.open(self.data, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def lines(self) -> list[dict[str, object]]:
        with open(self.journal) as f:
            return [json.loads(line) for line in f]

    def test_synced_files_keep_their_synced_size_and_unlisted_files_go(self) -> None:
        restore = journal_syncs(self.journal)
        try:
            self.write("a", b"x" * 10, sync=True)
            self.sync_dir()
            self.write("a", b"y" * 5, sync=False)  # written, never synced
            self.write("b", b"z" * 7, sync=True)  # synced, but no directory sync lists it
        finally:
            restore()
        cut_to_journal(self.data, self.journal)
        self.assertEqual(sorted(os.listdir(self.data)), ["a"])
        with open(os.path.join(self.data, "a"), "rb") as f:
            self.assertEqual(f.read(), b"x" * 10)

    def test_unlink_and_replace_journal_the_file_they_delete(self) -> None:
        self.write("a", b"1", sync=False)
        self.write("b", b"2", sync=False)
        self.write("c", b"3", sync=False)
        a, b = ident_path(os.path.join(self.data, "a")), ident_path(os.path.join(self.data, "b"))
        restore = journal_syncs(self.journal)
        try:
            os.unlink(os.path.join(self.data, "a"))
            os.replace(os.path.join(self.data, "c"), os.path.join(self.data, "b"))  # deletes the old b
            os.replace(os.path.join(self.data, "b"), os.path.join(self.data, "new"))  # deletes nothing
        finally:
            restore()
        self.assertEqual(self.lines(), [{"gone": a}, {"gone": b}])
        os.unlink(os.path.join(self.data, "new"))  # after restore(): not journaled
        self.assertEqual(len(self.lines()), 2)

    def test_a_deleted_files_identity_on_a_new_file_does_not_inherit_its_entry(self) -> None:
        # The collision itself depends on the kernel (Linux: the inode comes back at once, and
        # the birth time is as coarse as a 1 ms tick unless something asked for the ctime), so it
        # is written into the journal by hand: the file listed and synced at 10 bytes is deleted,
        # and the new one, never listed, has exactly its identity.
        self.write("f", b"new data that no directory sync ever listed", sync=False)
        ident = ident_path(os.path.join(self.data, "f"))
        with open(self.journal, "w") as j:
            for line in ({"file": ident, "size": 10}, {"dir": self.data, "names": {"f": ident}}, {"gone": ident}):
                j.write(json.dumps(line) + "\n")
        cut_to_journal(self.data, self.journal)
        self.assertEqual(os.listdir(self.data), [])

    def test_without_the_gone_line_the_same_journal_keeps_the_file(self) -> None:
        # The control for the test above: the identity really matches, so only "gone" deletes it.
        self.write("f", b"new data", sync=False)
        ident = ident_path(os.path.join(self.data, "f"))
        with open(self.journal, "w") as j:
            for line in ({"file": ident, "size": 3}, {"dir": self.data, "names": {"f": ident}}):
                j.write(json.dumps(line) + "\n")
        cut_to_journal(self.data, self.journal)
        with open(os.path.join(self.data, "f"), "rb") as f:
            self.assertEqual(f.read(), b"new")


class TornTailTest(unittest.TestCase):
    """Storage against what a real power cut leaves: unsynced tails cut mid-frame, holed or garbled
    (cluster.damage_tail), over the record sequences of the profile fixtures, snapshots included.
    Whatever is left, opening must give back a prefix of the records that holds every synced one."""

    def setUp(self) -> None:
        self.root = os.path.realpath(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.runs = [r for r in record_runs() if len(r[1]) >= 5]

    def test_damage_tail_never_touches_synced_bytes_and_never_grows(self) -> None:
        path = os.path.join(self.root, "f")
        body = bytes(range(256)) * 40
        seen: Counter[str] = Counter()
        for i in range(2000):
            with open(path, "wb") as f:
                f.write(body)
            synced = i % len(body)
            kind = damage_tail(path, synced, random.Random(i))
            seen[kind] += 1
            with open(path, "rb") as f:
                got = f.read()
            self.assertEqual(got[:synced], body[:synced])
            self.assertLessEqual(len(got), len(body))
            self.assertGreaterEqual(len(got), synced)
            if kind == "clean":
                self.assertEqual(len(got), synced)
            elif kind == "torn":
                self.assertEqual(got, body[: len(got)])
                self.assertGreater(len(got), synced)
            elif kind in ("hole", "garbage"):
                self.assertEqual(len(got), len(body))
            if kind in ("hole", "torn_hole"):
                diff = [k for k in range(len(got)) if got[k] != body[k]]
                self.assertTrue(all(got[k] == 0 for k in diff), kind)
        self.assertEqual(set(seen) - {"synced"}, set(TAIL_KINDS))

    def trial(self, n: int, open_: Callable[[str], tuple[Optional[dict[str, Any]], str]]) -> list[str]:
        """One run: persist records with random syncs, cut the power, open with open_ (the state and
        why a tail was cut). Returns the tails left and the reason; fails unless the state is a
        prefix of the records holding every synced one."""
        rnd = random.Random(n)
        state0, recs = rnd.choice(self.runs)
        records = ([seed_record(state0)] if state0 is not None else []) + recs[: rnd.randint(1, len(recs))]
        data, journal = os.path.join(self.root, f"d{n}"), os.path.join(self.root, f"j{n}.jsonl")
        restore = journal_syncs(journal)
        try:
            st = Storage(data, 1, "fsync")
            st.open()
            durable = 0
            for k, r in enumerate(records):
                st.persist(r)
                if "snapshot" in r:
                    durable = k + 1  # a snapshot starts a new checkpoint, synced before persist returns
                elif rnd.random() < 0.25:
                    st.sync()
                    durable = k + 1
            st.close()
        finally:
            restore()
        kinds = cut_to_journal(data, journal, rnd)
        state, why = open_(data)
        prefixes = [k for k in range(durable, len(records) + 1) if fold(records[:k]) == state]
        self.assertTrue(prefixes, f"trial {n}: not a prefix holding the {durable} synced records; tails {kinds}")
        # The log is usable after the cut: a record written and synced now comes back after it.
        extra = {"termVote": {"currentTerm": 10_000 + n, "votedFor": None}}
        st = Storage(data, 1, "fsync")
        st.open()
        st.persist(extra)
        st.sync()
        st.close()
        again, _ = open_storage(data)
        self.assertEqual(again, fold(records[: prefixes[0]] + [extra]), f"trial {n}: a record written after the cut")
        shutil.rmtree(data, True)
        return kinds + [f"why:{why}"]

    def test_whatever_the_cut_leaves_opens_to_a_prefix_holding_every_synced_record(self) -> None:
        tails: Counter[str] = Counter()
        reasons: Counter[str] = Counter()
        for n in range(TORN_TRIALS):
            for k in self.trial(n, open_storage):
                if k.startswith("why:"):
                    reasons[k[4:]] += 1
                else:
                    tails[k] += 1
        # Every kind of tail came up, and storage recovered from damaged ones of each sort.
        self.assertLessEqual(set(TAIL_KINDS), set(tails), tails)
        self.assertGreaterEqual(len({r for r in reasons if r}), 4, reasons)
        print(f"\n  {TORN_TRIALS} cuts: files {dict(tails)}; tails cut on opening {dict(reasons)}", end=" ")


def open_storage(d: str) -> tuple[Optional[dict[str, Any]], str]:
    st = Storage(d, 1, "fsync")
    try:
        return st.open(), st.truncated[1] if st.truncated[0] else ""
    finally:
        st.close()
