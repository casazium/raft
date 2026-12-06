"""tests/fileid.py, which the power cut (cluster.py) uses to tell files apart. Identities need not
be unique over time: a deleted file's can come back (test_power_cut.py covers that)."""

import os
import shutil
import sys
import tempfile
import time
import unittest
from typing import Any
from unittest import mock

from . import fileid


class FileIdTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = os.path.realpath(tempfile.mkdtemp())

    def tearDown(self) -> None:
        shutil.rmtree(self.dir, True)

    def test_a_file_keeps_its_identity_through_writes_and_renames(self) -> None:
        a = os.path.join(self.dir, "a")
        fd = os.open(a, os.O_CREAT | os.O_WRONLY, 0o644)
        try:
            first = fileid.ident_fd(fd)
            self.assertEqual(fileid.ident_path(a), first)
            os.write(fd, b"x" * 4096)
            os.fsync(fd)
            os.rename(a, os.path.join(self.dir, "b"))
            # Access and modification times are not it. Later ones: macOS moves the birth time back
            # to an earlier modification time.
            later = time.time_ns() + 3600 * 10**9
            os.utime(os.path.join(self.dir, "b"), ns=(later, later + 1))
            self.assertEqual(fileid.ident_fd(fd), first)
            self.assertEqual(fileid.ident_path(os.path.join(self.dir, "b")), first)
        finally:
            os.close(fd)

    def test_dir_path_is_the_directory_open_on_the_fd(self) -> None:
        sub = os.path.join(self.dir, "sub")
        os.mkdir(sub)
        fd = os.open(sub, os.O_RDONLY)
        try:
            self.assertEqual(os.path.realpath(fileid.dir_path(fd)), sub)
        finally:
            os.close(fd)

    def test_a_missing_file_raises(self) -> None:
        with self.assertRaises(OSError):
            fileid.ident_path(os.path.join(self.dir, "missing"))

    @unittest.skipUnless(sys.platform == "linux", "statx is Linux's")
    def test_no_birth_time_raises_rather_than_falling_back_to_the_inode(self) -> None:
        real = fileid._statx  # type: ignore[attr-defined, unused-ignore]

        def without_btime(dirfd: int, path: bytes, flags: int, mask: int, buf: Any) -> int:
            r: int = real(dirfd, path, flags, mask, buf)
            buf[0:4] = (int.from_bytes(buf[0:4], sys.byteorder) & ~0x800).to_bytes(4, sys.byteorder)
            return r

        with mock.patch.object(fileid, "_statx", without_btime):
            with self.assertRaisesRegex(OSError, "no birth time"):
                fileid.ident_path(self.dir)
