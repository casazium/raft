"""The power cut's bookkeeping (cluster.cut_to_journal) and the journal it reads (kv_server.journal_syncs)."""

import json
import os
import shutil
import tempfile
import unittest

from .cluster import cut_to_journal
from .fileid import ident_path
from .kv_server import journal_syncs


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
