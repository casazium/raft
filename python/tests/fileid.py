"""What the sync journal (kv_server.py) and the power cut (cluster.py) need from the OS, on macOS
and Linux.

A file's identity is its inode number and its birth time, so a file created after another was
deleted is not mistaken for it when the inode number is reused. macOS has `st_birthtime`; Linux
has the birth time only through statx(2) (Linux 4.11, glibc 2.28), which Python 3.11 does not
wrap, so it is called through ctypes. Offsets are from <linux/stat.h>: stx_mask at 0x00, stx_ino
at 0x20, stx_btime {s64 tv_sec; u32 tv_nsec} at 0x50; the struct is 0x100 bytes. A file system
that does not report a birth time clears STATX_BTIME in stx_mask: that raises rather than
falling back to the inode alone, which would let a recycled inode keep a deleted file's size.
"""

import os
import sys
from typing import Union

Ident = list[Union[int, float]]

if sys.platform == "darwin":
    import fcntl

    def ident_fd(fd: int) -> Ident:
        st = os.fstat(fd)
        return [st.st_ino, st.st_birthtime]  # type: ignore[attr-defined, unused-ignore]

    def ident_path(path: str) -> Ident:
        st = os.stat(path)
        return [st.st_ino, st.st_birthtime]  # type: ignore[attr-defined, unused-ignore]

    def dir_path(fd: int) -> str:
        """The path of the directory open as fd."""
        return fcntl.fcntl(fd, fcntl.F_GETPATH, bytes(1024)).rstrip(b"\0").decode()  # type: ignore[attr-defined, unused-ignore]

elif sys.platform == "linux":
    import ctypes
    import struct

    _AT_FDCWD = -100
    _AT_EMPTY_PATH = 0x1000
    _STATX_INO = 0x100
    _STATX_BTIME = 0x800
    _libc = ctypes.CDLL(None, use_errno=True)
    _statx = _libc.statx
    _statx.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_uint, ctypes.c_void_p]
    _statx.restype = ctypes.c_int

    def _ident(dirfd: int, path: bytes, flags: int, what: str) -> Ident:
        buf = ctypes.create_string_buffer(0x100)
        if _statx(dirfd, path, flags, _STATX_INO | _STATX_BTIME, buf) != 0:
            e = ctypes.get_errno()
            raise OSError(e, os.strerror(e), what)
        (mask,) = struct.unpack_from("=I", buf, 0x00)
        if not mask & _STATX_BTIME or not mask & _STATX_INO:
            raise OSError(f"{what}: this file system reports no birth time (statx mask {mask:#x})")
        (ino,) = struct.unpack_from("=Q", buf, 0x20)
        sec, nsec = struct.unpack_from("=qI", buf, 0x50)
        return [ino, sec * 1_000_000_000 + nsec]

    def ident_fd(fd: int) -> Ident:
        return _ident(fd, b"", _AT_EMPTY_PATH, f"fd {fd}")

    def ident_path(path: str) -> Ident:
        return _ident(_AT_FDCWD, os.fsencode(path), 0, path)

    def dir_path(fd: int) -> str:
        """The path of the directory open as fd."""
        return os.readlink(f"/proc/self/fd/{fd}")

else:
    raise ImportError(f"tests.fileid supports macOS and Linux, not {sys.platform}")
