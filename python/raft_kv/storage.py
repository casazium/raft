"""A node's stable storage on disk: the Host's persist() and sync(), and the state read back at start.

Layout of a data directory, for generation N:

    LOCK            held with flock while a Storage is open, so two servers cannot share a directory
    checkpoint-N    one frame: {"format": 2 to 4, "node": id, "state": PersistentState or null}, written by
                    atomic replace. "format" is the directory's format (FORMAT, below)
    log-N           frames appended after checkpoint-N was taken: a PersistRecord each, and sync marks
    PROMISE         one frame: {"promised": ms}, how long this server may have told a leader it will
                    vote for no one else (lease reads); absent until a server runs with leases on
    IDENTITY        one frame: {"node": id, "dir": hex, "cluster": name}, a random id drawn by
                    init_directory() after the first checkpoint, and the name of the cluster this
                    directory belongs to (absent if it was given none), which the server sends its
                    peers in its hello (DECISIONS.md, "A cluster's name"). One made from a backup has "first"
                    too, [id]: the initial voters its server must be started with (raft_kv.backup). A
                    directory with neither IDENTITY nor a checkpoint does not open, nor one with
                    only one of them (DECISIONS.md, "A directory is made, not found")
    PEERS           one frame: {"peers": {id: hex}}, the directory id each peer has sent; a peer
                    that sends another has lost its directory, and is refused (DECISIONS.md, "A
                    server that lost its directory")
    HEARD           one frame: {"heard": {id: [dir, term, last, vote]}}, the most each peer has said
                    its directory dir holds
                    (raft_kv.heard), up to a minute old; absent until a peer is heard from
    OLD             one frame: {"why": text}: a peer showed this directory to be an older copy of
                    itself, and it does not open again (DECISIONS.md, "An older copy of a directory")

The format. Every checkpoint says which format the directory it is in was written in: "format", a
whole number, in the checkpoint frame's object, read before anything else is (and so is every
future format's, wherever else it changes). A checkpoint without one is format 1, what d7285c7
and every commit after it until format 2 wrote; format 2 differs only in carrying the number; in format 3 the log's
session entries and the snapshot's session table may name a session's owner (raft_kv.session), which an older server takes for
no entries at all, or does not look at. A directory is put in it before the first such
entry is written, so an older server refuses it rather than lose what it cannot read; until then, as without TLS, it stays in format 2. In
format 4 the snapshot says which backup its cluster began from ("origin", raft_kv.backup), or the log or the snapshot says where a server is
(raft_kv.types.is_address_entry): an older server would drop either at its next snapshot. It too is said before the first such entry is written. Log-N
is read only with checkpoint-N, so the checkpoint's format is the log's too, and so are the other
files'. Opening refuses a format newer than FORMAT first, before it takes the lock or reads
anything else, so it creates, deletes and writes nothing; an older one opens, and its next
checkpoint is written in 2 or later (DECISIONS.md, "A format version").

A frame is a 4-byte big-endian payload length, a 4-byte CRC-32 of the payload, a 4-byte CRC-32 of
those eight bytes, then the payload, which is compact UTF-8 JSON. The state at start is checkpoint-N
folded with every record in log-N (raft_kv.types.apply_record).

persist() appends a record with write(2) and does not wait for the disk. A server hands these writes,
and syncs, checkpoints and deletions, to a thread of its own, in order (run_on()); the files then end up
as if each call had done its own I/O in turn. sync() is one F_FULLFSYNC
on macOS, whose fsync(2) page says plain fsync may leave data in the drive's cache, or one fsync
elsewhere. Once it returns, sync() appends a sync mark, {"synced": n}: the log's first n bytes are on
the disk. The mark itself is not waited for; it reaches the disk with the next sync, or whenever the
OS writes it, and it only ever states something already true.

A record carrying a snapshot is not appended: it starts generation N+1. Its empty log-N+1 is
created, then a checkpoint of the whole state with that record folded in is written to a temporary
file, synced, and renamed into place, and one directory sync makes both names durable. Generation
N's files are then deleted without a sync of their own: if a crash brings them back, opening reads
the newest checkpoint and deletes them again. A log-N+1 found without checkpoint-N+1 is from a
crash before that directory sync, so it is empty (records go into it only after persist() returns),
and opening deletes it; one that is not empty did not come from a crash, and opening refuses. A crash
between the rename and the directory sync can also leave both new names in place but not durable,
so opening syncs the directory once before anything is written. A checkpoint costs two syncs, one more for each part but the last of one that takes long, and
a snapshot is durable when its checkpoint is done (when persist() returns, inline), which can be earlier
than the Host contract requires, which is allowed: it lands every record before it too, so what
survives a crash is still a prefix of the records, in order.

Reading back stops at the first frame that is cut short or fails a checksum. The rest of the file
is then searched, byte by byte, for any intact sync mark (frames are self-checking, so one can be
recognised without the frames before it). If a mark says the bad frame's bytes were synced, synced
data is damaged and opening fails rather than forget a vote or an entry. Otherwise it is a write a
crash cut off, and the log is truncated there, whatever follows: unsynced writes can land out of
order, leaving a hole with later data intact. What the bytes cannot tell apart: damage to the
records of the last sync, when its mark never reached the disk, looks like a torn write, and those
records are dropped.

What is read back is made durable before open() returns: records past the last sync mark are
written again in place and synced (_settle), since they may be in the OS's cache alone, and the node
answers for all it is given (DECISIONS.md, "A full disk").
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import functools
import json
import math
import os
import re
import struct
import threading
import time
import zlib
from dataclasses import dataclass
from typing import Any, Callable, Iterator, Optional, TypeVar, Union, cast

from .heard import Heard
from .metrics import Histogram
from .types import Encoded, NodeId, PersistentState, PersistRecord, _check_entries, _check_record, _check_snapshot, _check_term_vote, _short, is_address_entry

_LEN = struct.Struct(">II")  # payload length, payload CRC-32
_LEN_CRC = struct.Struct(">I")  # CRC-32 of the eight bytes before it
_HEADER_SIZE = _LEN.size + _LEN_CRC.size
_NAME = re.compile(r"(checkpoint|log)-([0-9]{20})\Z")
_HEX_ID = re.compile(r"[0-9a-f]{32}")  # a directory id: 16 random bytes in hex
_CLUSTER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")  # a cluster's name
_NODE_KEY = re.compile(r"0|[1-9][0-9]*")  # a node id as PEERS writes it: ASCII digits, no leading zero
_DAMAGED = object()  # _read_one: a file that is not one valid frame of JSON
_ABSENT = object()  # _read_one: no such file (a file holding null is damaged, not absent)
#: The largest frame read back: a sanity bound on a length field, not a limit the node knows about.
MAX_FRAME = 1 << 31
#: The largest snapshot data written, in bytes: a checkpoint holds the entries after it too, and one over MAX_FRAME would never be read back.
SNAPSHOT_MAX = MAX_FRAME // 2
#: The newest format this code opens, and writes in a cluster made from a backup or with addresses in its log; _OWNED once a session has an owner, and until then _PLAIN (module docstring). Raise it with any change
#: to what a directory holds that an older server would misread, and say there what changed.
FORMAT = 4
#: Its files are for its owner alone: they hold all that the state machine does, and whoever may open LOCK can hold it.
_MODE = 0o600
_FORMAT_FIRST = re.compile(rb'\{"format":[0-9]+,')
_OWNED = 3
_PLAIN = 2
#: The least free space a server wants, whatever it holds, in bytes; or a tenth of a disk on which that is less.
ROOM_LOW = 1 << 30


@dataclass(frozen=True)
class Room:
    """What the file system that holds the directory said last, and what this server needs of it, in bytes.

    wanted: with less free than this the disk is taken to be filling. A checkpoint is written beside the one it replaces and the log, and can be as
    large as both. So when the log is at its longest there is to be room for two such, as what they hold may grow meanwhile, and ROOM_LOW at the
    least; and until then for what the log has yet to grow by. So the two do not cross and cross back with each checkpoint, though each gives room back."""

    free: int  # to this user
    size: int
    wanted: int
    checkpoint: int  # the last one's size
    log: int  # what the log comes to before the next one, as far as is known


class StorageError(Exception):
    """The data directory cannot be used: corrupt, locked, or another node's."""


class DiskFull(StorageError):
    """A write failed because the disk, or this user's quota on it, has no room. What was synced
    before it is safe, and the directory opens again (DECISIONS.md, "A full disk")."""


@contextlib.contextmanager
def _writing(path: str) -> Iterator[None]:
    """Raise a write's no-room error as a DiskFull naming the data directory: the OSError of a
    write(2) says neither which file nor which directory."""
    try:
        yield
    except OSError as e:
        if e.errno not in (errno.ENOSPC, errno.EDQUOT):
            raise
        raise DiskFull(f"the disk holding {path} is full ({e.strerror}); what was synced there is safe") from e


_F = TypeVar("_F", bound=Callable[..., Any])


def _says_full(f: _F) -> _F:
    """A Storage method, run under _writing."""
    @functools.wraps(f)
    def g(self: "Storage", *a: Any, **k: Any) -> Any:
        with _writing(self.path):
            return f(self, *a, **k)

    return cast(_F, g)


def encode_frame(payload: bytes) -> bytes:
    head = _LEN.pack(len(payload), zlib.crc32(payload))
    return head + _LEN_CRC.pack(zlib.crc32(head)) + payload


#: The deepest a stored payload may nest, writing and opening alike. How deep json goes is the
#: running Python's: 3.11 stops near 990 levels, and 3.15 reads deeper than it writes (an object of
#: 85,000 levels opened, and every checkpoint after it failed). One bound, under both, makes what
#: one version writes readable by the other, and what opens writable. A command is capped at 64
#: levels (wire.MAX_DEPTH) and an entry from the wire at 68, which a log record or checkpoint holds
#: 4 deeper; only a state machine's snapshot or results can go further, and session.py bounds those
#: (DECISIONS.md, "A depth every version reads").
MAX_STORED_DEPTH = 512


_CONTAINERS = (dict, list, tuple)  # what json writes as an array or object, subclasses too


def _within(v: Any, limit: int) -> bool:
    """wire.within_depth without its once-a-level dedup, which cost half again on a large snapshot.
    Here it is not needed: v has just been written or read as text by json, which writes a shared
    reference out in full, so the walk visits no more containers than the text has brackets."""
    level = [v] if isinstance(v, _CONTAINERS) else []
    for _ in range(limit):
        if not level:
            return True
        level = [y for x in level for y in (x.values() if type(x) is dict else [v for _, v in x.items()] if isinstance(x, dict)
                 else x)
                 if isinstance(y, _CONTAINERS)]  # as wire.within_depth reads children
    return not level


def _check_depth(v: Any, brackets: int, limit: int = MAX_STORED_DEPTH) -> None:
    # Nesting takes an opening bracket a level, so text with no more of them than the bound is
    # within it, and is not walked: a log record of a few dozen small commands.
    if brackets > limit and not _within(v, limit):
        raise ValueError(f"a payload nested deeper than {limit} levels")


def _dumps(v: Any, limit: int = MAX_STORED_DEPTH) -> bytes:
    """Raises ValueError for what cannot be written: NaN or Infinity, a string that is not UTF-8, or
    nesting deeper than limit (or too deep for json to encode, a RecursionError before)."""
    try:
        out = json.dumps(v, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    except RecursionError:
        raise ValueError("a payload nested too deeply to write") from None
    _check_depth(v, out.count(b"[") + out.count(b"{"), limit)
    return out


def encode_snapshot(data: Any, any_size: bool = False) -> Encoded:
    """A snapshot's data as it will be written, for the node to keep. Raises ValueError or TypeError for what could not be written, which persist() would
    find too late: the node has cut its log by then. A checkpoint holds it 3 levels down (checkpoint, state, snapshot).
    What the server itself puts in it must be plain dicts and lists, as the format is told from those. With any_size, however large: one that is
    stored already, or that a leader of a version without the limit sent."""
    out = _dumps(data, MAX_STORED_DEPTH - 3)
    if len(out) > SNAPSHOT_MAX and not any_size:
        raise ValueError(f"a snapshot of {len(out)} bytes, over the most that is written ({SNAPSHOT_MAX})")
    return Encoded(out, _format_for({"snapshot": {"data": data}}))


def received_snapshot(text: str) -> tuple[Any, Encoded]:
    """What a snapshot's text says, and encode_snapshot() of that, without encoding it again where the text can be written as it is. Not where it
    has an escape for a character, which may be half of one and takes more room than the character, or a number that is none: NaN, or one out of
    a float's range. json reads all of these. Raises ValueError or RecursionError for what cannot be read, StorageError for what could not be written."""
    finite = True

    def number(s: str) -> float:
        nonlocal finite
        v = float(s)
        if not math.isfinite(v):
            finite = False
        return v

    data = json.loads(text, parse_float=number, parse_constant=number)
    try:
        if not finite or not text.isascii() or "\\u" in text:
            return data, encode_snapshot(data, any_size=True)
        _check_depth(data, text.count("[") + text.count("{"), MAX_STORED_DEPTH - 3)
    except ValueError as e:
        raise StorageError(f"a snapshot from the leader that cannot be written: {e}") from e
    return data, Encoded(text.encode("ascii"), _format_for({"snapshot": {"data": data}}))


#: How sync() reaches the disk. "full": F_FULLFSYNC where the OS has it (macOS), else fsync. "fsync":
#: fsync(2) alone, which on macOS may leave data in the drive's cache. Measured here, 2026-12-04,
#: 100-byte appends on the internal SSD: 4.7 ms per F_FULLFSYNC, 0.02 ms per fsync.
SYNC_MODES = ("full", "fsync")

#: Syncs that the usual time of one is an average of, more or less.
SYNCS_OF_LATE = 16

#: What to do with a directory found to be an older copy of itself.
OLD_REMEDY = ("If the directory it was copied from is still there, start the server on that one. If not, remove the server from "
              "the cluster and add the machine under a new id, on a new directory")


#: What F_FULLFSYNC fails with where it is not supported, and fsync is used instead. Any other error
#: (EIO, ENOSPC) is a flush that failed, and must not be asked again of fsync, which may then say yes
#: of data that never reached the disk: a vote or an entry would be answered for and not be there.
_NO_FULLFSYNC = frozenset((errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOTTY, errno.EINVAL))


def _full_sync(fd: int, mode: str = "full") -> None:
    if mode == "full" and hasattr(fcntl, "F_FULLFSYNC"):
        try:
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            return
        except OSError as e:
            if e.errno not in _NO_FULLFSYNC:
                raise
    os.fsync(fd)


def _sync_dir(path: str, mode: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        _full_sync(fd, mode)
    finally:
        os.close(fd)


def _write_all(fd: int, data: Union[bytes, memoryview]) -> None:
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        view = view[n:]


#: A checkpoint that is likely to take no longer than WHOLE seconds is written as one, and so is one on a disk where a sync of next to
#: nothing takes SYNC_SLOW: each part costs a sync, and would only make it longer.
WHOLE = 2.5
SYNC_SLOW = 0.25
#: Otherwise it is in this many parts at most, none shorter than PART bytes but the last, and a first one of PART_TRIED, which shows what
#: a sync takes. After a part that took no longer than PART_QUICK seconds the next has twice as much.
PARTS = 32
PART = 1 << 20
PART_TRIED = 1 << 16
PART_QUICK = 0.5


def _write_parts(fd: int, data: bytes, part: int, done: Callable[[], None]) -> None:
    """Write data about `part` bytes at a time, calling done() as each part is on the disk: written as one, a disk that is slow could not be
    told from one that hangs (DECISIONS.md, "A snapshot is written in parts"). The last one is left to the caller's sync."""
    view = memoryview(data)

    def synced(n: int) -> float:
        nonlocal view
        began = time.monotonic()
        _write_all(fd, view[:n])
        _full_sync(fd, "fsync")
        done()
        view = view[n:]
        return time.monotonic() - began

    if len(view) > part and synced(PART_TRIED) < SYNC_SLOW:
        while len(view) > part:
            if synced(part) <= PART_QUICK:
                part *= 2
    _write_all(fd, view)


def read_frames(data: bytes) -> tuple[list[bytes], int, Optional[str]]:
    """Frames in a log's bytes, up to the first invalid one: (payloads, where it starts, why it is invalid)."""
    out: list[bytes] = []
    pos = 0
    while pos < len(data):
        if len(data) - pos < _HEADER_SIZE:
            return out, pos, _why(data, pos, "a partial frame header")
        length, crc = _LEN.unpack_from(data, pos)
        (head_crc,) = _LEN_CRC.unpack_from(data, pos + _LEN.size)
        start = pos + _HEADER_SIZE
        if zlib.crc32(data[pos : pos + _LEN.size]) != head_crc or length == 0 or length > MAX_FRAME:
            return out, pos, _why(data, pos, "a frame header that fails its checksum")
        end = start + length
        if end > len(data):
            return out, pos, _why(data, pos, "a frame cut short")
        payload = data[start:end]
        if zlib.crc32(payload) != crc:
            return out, pos, _why(data, pos, "a frame that fails its checksum")
        out.append(payload)
        pos = end
    return out, pos, None


def _marks_from(data: bytes, pos: int) -> int:
    """The most bytes any intact sync mark at or after `pos` says are synced (0 if none)."""
    best = 0
    end = len(data) - _HEADER_SIZE
    while pos <= end:
        length, crc = _LEN.unpack_from(data, pos)
        if 0 < length <= 64 and zlib.crc32(data[pos : pos + _LEN.size]) == _LEN_CRC.unpack_from(data, pos + _LEN.size)[0]:
            payload = data[pos + _HEADER_SIZE : pos + _HEADER_SIZE + length]
            if len(payload) == length and zlib.crc32(payload) == crc:
                try:
                    v = _loads(payload)
                except ValueError:
                    v = None
                if type(v) is dict and v.keys() == {"synced"} and type(v["synced"]) is int:
                    best = max(best, v["synced"])
        pos += 1
    return best


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def _finite(text: str) -> float:
    v = float(text)
    if not math.isfinite(v):
        raise ValueError(f"{_short(text)} is out of range")
    return v


def _loads(payload: bytes) -> Any:
    """A stored payload, as _dumps wrote it, or a ValueError: one that is not UTF-8 (json.loads on
    bytes would also take UTF-16 and UTF-32, a byte-order mark and lone surrogates, none of which
    _dumps writes), not JSON, NaN or Infinity, nesting too deep to read, or a value _dumps cannot
    write back. Two such values are JSON: a number out of a float's range (1e400, read as
    infinity) and a string holding an escaped lone surrogate ("\\ud800"). Either opened, and then
    every checkpoint failed while the state held it (DECISIONS.md, "What opening reads, and where
    it fails"). An int too long to convert is refused by json itself.
    """
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ValueError(f"a payload that is not UTF-8: {e.reason} at byte {e.start}") from None
    try:
        v = json.loads(text, parse_constant=_reject_constant, parse_float=_finite)
    except RecursionError:
        raise ValueError("a payload nested too deeply to read") from None
    _check_depth(v, text.count("[") + text.count("{"))
    # A surrogate comes only from a \u escape, and _dumps writes none above \u001f: the full check
    # runs only where one could be, and costs no time on what the writer wrote (+60% on every open).
    if "\\ud" in text or "\\uD" in text:
        try:
            _dumps(v)
        except ValueError as e:
            raise ValueError(f"a payload that cannot be written back: {e}") from None
    return v


def _why(data: bytes, pos: int, why: str) -> str:
    return "zeros" if not data[pos:].strip(b"\0") else why


class Storage:
    """One node's data directory. Not thread-safe; a server calls it from its event loop, and after
    run_on() its disk operations run, in order, on one other thread. remember_peer(), remember_heard()
    and mark_old() run on a third, one call at a time; they touch only PEERS, HEARD, OLD, self.peers
    and self.heard, which nothing else writes."""

    def __init__(self, path: str, node_id: NodeId, sync_mode: str = "full", cluster: Optional[str] = None) -> None:
        if sync_mode not in SYNC_MODES:
            raise ValueError(f"sync_mode is one of {SYNC_MODES}")
        if cluster is not None and not (type(cluster) is str and _CLUSTER.fullmatch(cluster)):
            raise ValueError(f"a cluster's name is 1 to 64 of A-Z a-z 0-9 . _ -, a letter or digit first, not {_short(cluster)}")
        self._format = _PLAIN  # what checkpoints are written in: a later one from the first record that needs it
        self._cluster = cluster  # the cluster the caller says this is, or None: whatever the directory says
        self.path = path
        self.node_id = node_id
        self.sync_mode = sync_mode
        self._gen = -1
        self._log_fd = -1
        self._lock_fd = -1
        self._open = False
        # After run_on(): the disk operations go to another thread, which alone touches _log_fd.
        self._submit: Optional[Callable[[Callable[[], None]], Any]] = None
        self._broken: Optional[BaseException] = None
        self._size = 0  # of the current log, as it will be once every operation handed over is done
        self._log_before = 0  # what the log before it had come to when the checkpoint replaced it
        #: The room on the disk, as of the last look_at_room(); None: not known. open() looks too.
        self.room: Optional[Room] = None
        self._looking = False
        self._landed = 0  # how many of `checkpoints` the disk has done
        # Everything written so far, synced or not, folded: the base of the next checkpoint.
        self._state: Optional[PersistentState] = None
        #: Set by open(): bytes cut from the log's tail, and why ("" when none).
        self.truncated = (0, "")
        self.writes = 0
        self.syncs = 0
        self.checkpoints = 0
        #: The most this server may have promised a leader before this start, in ms (0: nothing).
        self.promised: float = 0
        #: The newest checkpoint's size in bytes, as written or read back (0 before open).
        self.checkpoint_bytes = 0
        #: How long the disk took for each sync of the log, and each checkpoint.
        self.sync_seconds = Histogram()
        self.checkpoint_seconds = Histogram()
        #: How long the last checkpoint took, or None before the first; a disk operation sets it, and it may be read meanwhile.
        self.checkpoint_took: Optional[float] = None
        self._checkpoint_was = 0  # how long that one was, in bytes
        self._dir_sync_took = 0.0  # its last sync, which has next to nothing to write
        #: Whether a checkpoint that is likely to take long is written in parts: asked as it is handed over.
        self.in_parts: Callable[[], bool] = lambda: False
        #: Called as each part is on the disk, on the thread that writes it.
        self.part_done: Callable[[], None] = lambda: None
        #: How long a sync of the log takes, of late: the average of the last SYNCS_OF_LATE or so. The disk's too.
        self.sync_usual = 0.0
        #: This directory's id (IDENTITY), and the directory id each peer has sent (PEERS); set by open().
        self.dir_id = ""
        #: The name of the cluster this directory belongs to (IDENTITY), or None; set by open().
        self.cluster: Optional[str] = None
        #: The initial voters a directory made from a backup is for (IDENTITY), or None; set by open().
        self.first_voters: Optional[list[NodeId]] = None
        self.peers: dict[NodeId, str] = {}
        #: The directory each peer spoke of, and the most it has said that holds, as in HEARD; set by open().
        self.heard: dict[NodeId, tuple[str, Heard]] = {}

    @property
    def log_bytes(self) -> int:
        """The current log's size in bytes, as written: every record and sync mark since the newest checkpoint."""
        return self._size

    def look_at_room(self) -> None:
        """Ask the file system how much room there is, for `room`. On a thread of its own each time, which nothing waits for: on a disk that hangs
        the answer never comes, and neither the caller, nor the writes, nor close() may wait for that. Not again before it has come. Nor while a
        checkpoint is being written: it stands beside the old one and its log then, which are about to go."""
        if not self._open or self._looking or self._landed != self.checkpoints:
            return
        self._looking = True
        try:
            threading.Thread(target=self._look, args=(*self._held(), self.checkpoints), name=f"raft-room-{self.node_id}", daemon=True).start()
        except RuntimeError:  # no thread to be had: another time
            self._looking = False

    def _held(self) -> tuple[int, int, int]:
        """What the last checkpoint takes, the log, and what that comes to before the next one: as much as before the last, or what it has now."""
        return self.checkpoint_bytes, self._size, max(self._size, self._log_before)

    def _look(self, checkpoint: int, log: int, full_log: int, checkpoints: int) -> None:
        """What was held is of when this was asked for, after so many checkpoints: one written since took its place, and its log's.
        A failure is not kept for the operations after it: that it cannot be told is no fault of the disk's."""
        room = None
        try:
            f = os.statvfs(self.path)
            free, size = f.f_bavail * f.f_frsize, f.f_blocks * f.f_frsize
            if 0 <= free <= size > 0:  # some file systems say 0 of all
                room = Room(free, size, max(2 * (checkpoint + full_log), min(ROOM_LOW, size // 10)) + full_log - log, checkpoint, full_log)
        except OSError:
            pass
        if self.checkpoints == checkpoints:  # as it was asked: none was begun since
            self.room = room
        self._looking = False

    # --- Opening ---------------------------------------------------------------

    @_says_full
    def open(self) -> Optional[PersistentState]:
        """Lock the directory and read back the stored state (None: nothing stored yet). Refuses a
        directory that init_directory() did not make and that holds no data, since it cannot be
        told from one whose data was lost, and one that has lost its data or its IDENTITY
        (_refusal)."""
        if not os.path.isdir(self.path):
            raise StorageError(self._not_initialized())
        self._check_format()
        self._lock()
        # Under the lock, so not while an earlier open of this Storage still holds the directory.
        self._submit = None  # a thread that open was given (run_on) may be gone
        self._broken = None  # what it could not write, this one reads back without
        self._log_before = 0
        self._landed = self.checkpoints
        try:
            why = self._refusal()
            if why is not None:
                raise StorageError(why)
            state = self._open_locked()
            # After the state, so an error in it is reported as that; before the server sends anyone
            # its hello, which carries dir_id.
            self.dir_id = self._read_identity()
            self.peers = self._read_peers()
            self.heard = self._read_heard()
            self._look(*self._held(), self.checkpoints)
            return state
        except BaseException:
            self.close()
            raise

    def _open_locked(self) -> Optional[PersistentState]:
        gens: dict[str, list[int]] = {"checkpoint": [], "log": []}
        names = os.listdir(self.path)
        for name in names:
            m = _NAME.match(name)
            if m:
                gens[m.group(1)].append(int(m.group(2)))
        newest = max(gens["checkpoint"], default=-1)
        # The newest checkpoint first: a directory in a newer format is refused before anything in
        # it is deleted or written, since what is safe to delete is that format's to say.
        doc = self._read_checkpoint(newest) if newest >= 0 else None
        self._format = _PLAIN if doc is None else doc.get("format", 1)
        for name in names:
            if name.endswith(".tmp"):
                os.unlink(os.path.join(self.path, name))
        self.promised = self._read_promise()
        for g in gens["log"]:
            if g > newest:
                # Created by a checkpoint whose directory sync never landed, before anything could be
                # written to it (module docstring). One holding anything did not come from that.
                if os.path.getsize(self._file("log", g)) > 0:
                    what = f"checkpoint-{g}" if newest < 0 else f"checkpoint-{g} (the newest is checkpoint-{newest})"
                    raise StorageError(f"{self.path} has log-{g}, not empty, but no {what}")
                os.unlink(self._file("log", g))
        if doc is None:
            frame = encode_frame(_dumps({"format": _PLAIN, "node": self.node_id, "state": None}))
            self._gen = 0
            self._log_fd = self._new_generation(0, frame)
            self.checkpoint_bytes = len(frame)
            self._size = 0
            self._state = None
            self._open = True
            return None
        gen = newest
        state: Optional[PersistentState] = doc["state"]
        log_path = self._file("log", gen)
        if os.path.exists(log_path):
            with open(log_path, "rb") as f:
                data = f.read()
            payloads, valid, why = read_frames(data)
            synced = 0
            at = 0  # where the frame holding p starts
            records = 0  # where the last record ends
            for p in payloads:
                try:
                    v = _loads(p)
                    if type(v) is not dict:
                        raise ValueError(f"a record that is not an object: {_short(v)}")
                    if "synced" in v:
                        # A sync mark is {synced: int} alone, as _marks_from reads one past the end.
                        if v.keys() != {"synced"} or type(v["synced"]) is not int:
                            raise ValueError(f"a sync mark that is not {{synced: int}}: {_short(v)}")
                        synced = max(synced, v["synced"])
                    else:
                        state = _fold(state, v)
                except ValueError as e:
                    raise ValueError(f"{log_path}, the frame at byte {at}: {e}") from e
                at += _HEADER_SIZE + len(p)
                if "synced" not in v:
                    records = at
            if valid < len(data):
                synced = max(synced, _marks_from(data, valid + 1))
            if valid < synced:
                raise StorageError(f"{log_path}: {why or 'the end of the file'} at byte {valid}, inside the {synced} bytes known synced")
            if valid < len(data):
                self.truncated = (len(data) - valid, why or "")
            if synced < len(data):
                self._settle(log_path, data[:valid], synced, valid < len(data) or synced < records)
            self._log_fd = self._open_log(gen, create=False)
            self._size = valid
        else:
            # The rename reached the disk and the log's creation did not, or the log was lost.
            self._log_fd = self._open_log(gen, create=True)
            self._size = 0
        self._gen = gen
        self._state = state
        self._remove_older(gen)
        # A checkpoint interrupted between its rename and its directory sync leaves both names in
        # place but not durable; a record synced to this log from now on would go with them. One
        # directory sync per open makes them, and the deletions above, durable first.
        _sync_dir(self.path, self.sync_mode)
        if state is not None:
            fmt = _format_for({"log": {"from": 1, "entries": state["log"]}, "snapshot": state["snapshot"]})
            if fmt > max(self._format, _PLAIN):  # a version wrote it that did not say so
                self._say_format(gen, fmt)
                self._format = fmt
        self._open = True
        return _copy_state(state)

    def _settle(self, log_path: str, data: bytes, synced: int, flush: bool) -> None:
        """Cut the log to `data`, what was read of it, and make that durable from byte `synced` on.
        The records past the last sync mark may be in the OS's cache alone, and the node takes all it
        is given as on the disk: it answers for them without another sync. They are written again,
        in place, not only flushed: after a flush that failed, the next may not try the same bytes,
        and say yes. The bytes are the same, so a crash part way changes nothing. With `flush` false,
        nothing was cut and only a sync mark is written again: it can wait for the next sync, but
        must go with it, or a mark after it would claim bytes the disk does not have."""
        fd = os.open(log_path, os.O_WRONLY)
        try:
            os.ftruncate(fd, len(data))
            os.lseek(fd, synced, os.SEEK_SET)
            _write_all(fd, data[synced:])
            if flush:
                _full_sync(fd, self.sync_mode)
        finally:
            os.close(fd)

    @property
    def format(self) -> int:
        """The format that the directory is in: a version that opens no format as new cannot have it back."""
        return self._format

    def _check_format(self) -> None:
        """Refuse a directory whose newest checkpoint is in a format this server does not open, or
        names none it can read. Run first, before the lock is taken (whose file it may not have) or
        anything else is read: a newer format may keep the rest elsewhere, or mean something else
        by it. It only reads, and a checkpoint is replaced atomically, so no lock is needed. A
        checkpoint it cannot read as an object is left for opening to report, as before."""
        gens = [int(m.group(2)) for n in os.listdir(self.path) if (m := _NAME.match(n)) and m.group(1) == "checkpoint"]
        if not gens:
            return
        path = self._file("checkpoint", max(gens))
        try:
            with open(path, "rb") as f:
                payloads, _, why = read_frames(f.read())
            doc = _loads(payloads[0]) if len(payloads) == 1 and why is None else None
        except (OSError, ValueError):
            return
        if type(doc) is dict:
            self._format_ok(path, doc)

    def _format_ok(self, path: str, doc: dict[str, Any]) -> None:
        fmt = doc.get("format", 1)
        if type(fmt) is not int or fmt < 1:
            raise StorageError(f"{path}: the format is {_short(fmt)}, not a whole number from 1")
        if fmt > FORMAT:
            raise StorageError(f"{path} is in format {fmt}, and this server opens formats 1 to {FORMAT}: a newer "
                               f"raft_kv wrote it. Run that version or a later one; nothing in {self.path} was changed")

    def _read_checkpoint(self, gen: int) -> dict[str, Any]:
        """checkpoint-gen's object, its format checked first, then its node and state."""
        path = self._file("checkpoint", gen)
        with open(path, "rb") as f:
            raw = f.read()
        self.checkpoint_bytes = len(raw)
        payloads, _, why = read_frames(raw)
        if len(payloads) != 1 or why is not None:
            raise StorageError(f"{path} is not one valid frame")
        try:
            doc = _loads(payloads[0])
            if type(doc) is not dict:
                raise ValueError(f"not an object holding a state: {_short(doc)}")
        except ValueError as e:
            raise ValueError(f"{path}: {e}") from e
        self._format_ok(path, doc)
        if "state" not in doc:
            raise ValueError(f"{path}: not an object holding a state: {_short(doc)}")
        if type(doc.get("node")) is not int or doc["node"] != self.node_id:  # not True for node 1
            raise StorageError(f"{path}: {self.path} belongs to node {_short(doc.get('node'))}, not {self.node_id}")
        if doc["state"] is not None:
            try:
                _check_state(doc["state"])
            except ValueError as e:
                raise ValueError(f"{path}: {e}") from e
        return doc

    # --- What was promised to a leader (lease reads) ---------------------------

    def _read_promise(self) -> float:
        try:
            with open(os.path.join(self.path, "PROMISE"), "rb") as f:
                payloads, _, why = read_frames(f.read())
        except FileNotFoundError:
            return 0
        # Damaged, it must not read as "nothing promised".
        try:
            doc = _loads(payloads[0]) if len(payloads) == 1 and why is None else None
        except ValueError:
            doc = None
        if not isinstance(doc, dict) or type(doc.get("promised")) not in (int, float):  # NaN and Infinity: refused by _loads
            raise StorageError(f"{self.path}: PROMISE is damaged. It says how long this server may still have to vote for no "
                               "one else; keep it down for its last election_timeout_min_ms, then delete the file")
        promised: float = doc["promised"]
        return promised

    # --- This directory's id, and the ids peers have sent ----------------------

    def _read_one(self, name: str) -> Any:
        """The one frame in the file `name`, decoded; _ABSENT if there is no such file, _DAMAGED if
        it is not one valid frame of JSON."""
        try:
            with open(os.path.join(self.path, name), "rb") as f:
                payloads, _, why = read_frames(f.read())
        except FileNotFoundError:
            return _ABSENT
        try:
            if len(payloads) == 1 and why is None:
                return _loads(payloads[0])
        except ValueError:
            pass
        return _DAMAGED

    def _lock(self) -> None:
        self._lock_fd = os.open(os.path.join(self.path, "LOCK"), os.O_RDWR | os.O_CREAT, _MODE)
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(self._lock_fd)
            self._lock_fd = -1
            raise StorageError(f"{self.path} is in use by another process")

    def _refusal(self) -> Optional[str]:
        """Why this directory must not open, or None. A directory holds data if it has a
        checkpoint (every open and init makes one before anything else); IDENTITY is written by
        init_directory() after its checkpoint, so each without the other means something was lost,
        except data with neither IDENTITY nor PEERS, which is a directory from before IDENTITY."""
        names = os.listdir(self.path)
        if "OLD" in names:
            doc = self._read_one("OLD")
            why = f": {doc['why']}" if type(doc) is dict and type(doc.get("why")) is str else ""
            return f"{self.path} was found to be an older copy of server {self.node_id}'s directory{why}. {OLD_REMEDY}"
        data = any((m := _NAME.match(n)) and m.group(1) == "checkpoint" for n in names)
        if "IDENTITY" in names:
            if data:
                return None
            if self._half_restored():
                return self._restore_again()
            return (f"{self.path} has an IDENTITY but no checkpoint: the data of server {self.node_id} is gone. "
                    f"{self._remedy()}")
        if not data:
            if "PEERS" in names:
                return f"{self.path} has PEERS but no IDENTITY and no checkpoint: its data is gone. {self._remedy()}"
            return self._not_initialized()
        if "PEERS" in names:
            return (f"{self.path} has data and PEERS but no IDENTITY, so it ran with one and lost it: its peers "
                    f"would take it for a new directory. Restore IDENTITY, or {self._remedy()[0].lower()}{self._remedy()[1:]}")
        return None

    def _leftover(self, name: str) -> bool:
        """What an init that crashed leaves, and the open it runs clears: the lock, .tmp files,
        and an empty log made before its checkpoint landed (module docstring)."""
        if name == "LOCK" or name.endswith(".tmp"):
            return True
        m, p = _NAME.match(name), os.path.join(self.path, name)
        return bool(m and m.group(1) == "log" and os.path.isfile(p) and os.path.getsize(p) == 0)

    def _half_restored(self) -> bool:
        """Whether a restore was cut off here before its checkpoint, so that no server ever ran on it: one that did left a log, or a promise."""
        names = os.listdir(self.path)
        doc = self._read_one("IDENTITY")
        return type(doc) is dict and "first" in doc and not {"PEERS", "PROMISE"} & set(names) and not any(
            (m := _NAME.match(n)) and (m.group(1) == "checkpoint" or os.path.getsize(os.path.join(self.path, n)) > 0) for n in names)

    def _restore_again(self) -> str:
        return f"{self.path} is what a restore that was cut off left, and holds nothing: delete it, and restore again"

    def _remedy(self) -> str:
        return (f"Do not initialize it again under this id: remove {self.node_id} from the cluster and add the "
                f"machine under a new id")

    def _not_initialized(self) -> str:
        if os.path.exists(self.path) and not os.path.isdir(self.path):
            return f"{self.path} is not a directory"
        return (f"{self.path} is not initialized: it has no IDENTITY and no data. If server {self.node_id} has never run, "
                f"initialize it once (python -m raft_kv init {self.path} {self.node_id}). If it ran before and lost this "
                f"directory, do not: remove {self.node_id} from the cluster and add the machine under a new id")

    @_says_full
    def init(self, state: Optional[PersistentState] = None) -> str:
        """Make this a data directory for a server that has never run: its first checkpoint, then
        its id in IDENTITY, each durable before the next. Refuses, changing nothing, a directory
        holding anything but what an interrupted init leaves (_leftover): an initialized one, a
        server's data, or someone else's files. Returns the id.

        With `state`, that of a backup (raft_kv.backup), it is the first checkpoint's, and IDENTITY goes first: cut off between
        the two, the directory does not open, where the other way round a server would take it for one from before IDENTITY."""
        made: list[str] = []
        d = os.path.abspath(self.path)
        while not os.path.exists(d):
            made.append(d)
            d = os.path.dirname(d)
        os.makedirs(self.path, 0o700, exist_ok=True)
        for m in reversed(made):  # each new directory's entry, in the directory above it
            _sync_dir(os.path.dirname(m), self.sync_mode)
        self._lock()
        try:
            names = os.listdir(self.path)
            if "IDENTITY" in names:
                if self._half_restored():
                    raise StorageError(self._restore_again())
                raise StorageError(f"{self.path} is initialized already: not initializing it again")
            held = sorted(n for n in names if not self._leftover(n))
            if held:
                raise StorageError(f"{self.path} is not empty ({', '.join(held[:3])}{', …' if len(held) > 3 else ''}): "
                                   "not initializing it")
            if state is not None:
                for n in names:
                    if n != "LOCK":
                        os.unlink(os.path.join(self.path, n))
                frame = encode_frame(_dumps({"format": FORMAT, "node": self.node_id, "state": state}))
                self.first_voters = [self.node_id]
                dir_id = self._write_identity(os.urandom(16).hex())
                self._log_fd = self._new_generation(0, frame)
                return dir_id
            self._open_locked()  # clears the .tmp files and makes checkpoint-0, durably
            return self._write_identity(os.urandom(16).hex())
        finally:
            self.close()

    def _write_identity(self, dir_id: str) -> str:
        """Make IDENTITY durable: this node, dir_id, and the caller's cluster if it named one."""
        doc: dict[str, Any] = {"node": self.node_id, "dir": dir_id}
        if self._cluster is not None:
            doc["cluster"] = self._cluster
        if self.first_voters is not None:
            doc["first"] = self.first_voters
        self._replace(os.path.join(self.path, "IDENTITY"), encode_frame(_dumps(doc)))
        self.cluster = self._cluster
        return dir_id

    def _read_identity(self) -> str:
        """This directory's id: from IDENTITY, or for a directory from before IDENTITY existed (one
        open() let through only because it holds data), drawn and made durable now, before the
        server sends it to anyone. Its cluster's name too: a directory of another cluster than the
        caller named is refused, and so is one with no name, which could be another's; name() gives
        it one."""
        doc = self._identity()
        if self._cluster is not None and (doc is None or doc.get("cluster") != self._cluster):
            if doc is not None and "cluster" in doc:
                raise StorageError(f"{self.path} belongs to cluster {doc['cluster']}, not {self._cluster}")
            raise StorageError(f"{self.path} names no cluster, so it cannot be told from another cluster's. If it is "
                               f"server {self.node_id} of {self._cluster}, name it once, with the server stopped: "
                               f"python -m raft_kv name {self.path} {self.node_id} {self._cluster}")
        if doc is None:
            return self._write_identity(os.urandom(16).hex())
        self.cluster = doc.get("cluster")
        self.first_voters = doc.get("first")
        dir_id: str = doc["dir"]
        return dir_id

    def _identity(self) -> Optional[dict[str, Any]]:
        """IDENTITY's object, checked, or None if there is no such file."""
        doc = self._read_one("IDENTITY")
        if doc is _ABSENT:
            return None
        if not (type(doc) is dict and type(doc.get("dir")) is str and _HEX_ID.fullmatch(doc["dir"])
                and type(doc.get("node")) is int
                and ("cluster" not in doc or type(doc["cluster"]) is str and _CLUSTER.fullmatch(doc["cluster"]))
                and ("first" not in doc or type(doc["first"]) is list and all(type(i) is int for i in doc["first"]))):
            raise StorageError(f"{self.path}: IDENTITY is damaged. Its peers know this directory by the id in it: "
                               "the directory cannot be used again under this server's id")
        if doc["node"] != self.node_id:
            raise StorageError(f"{self.path}: IDENTITY belongs to node {doc['node']}, not {self.node_id}")
        return doc

    @_says_full
    def name(self, old: Optional[str] = None) -> None:
        """Give this directory, whose server is stopped, the name of the cluster it belongs to,
        durably; it keeps its id, and nothing else in it changes. One that has another name is
        refused unless `old` says which: it is more likely the wrong directory than the wrong name."""
        if self._cluster is None:
            raise ValueError("no name given")
        if not os.path.isdir(self.path):
            raise StorageError(self._not_initialized())
        self._check_format()
        self._lock()
        try:
            why = self._refusal()
            if why is not None:
                raise StorageError(why)
            # Read for its node: a directory from before IDENTITY says whose it is only there.
            self._read_checkpoint(max(int(m.group(2)) for n in os.listdir(self.path)
                                      if (m := _NAME.match(n)) and m.group(1) == "checkpoint"))
            doc = self._identity()
            has = None if doc is None else doc.get("cluster")
            if old is not None and has != old:
                raise StorageError(f"{self.path} {'names no cluster' if has is None else f'belongs to cluster {has}'}, not {old}")
            if has == self._cluster:
                return
            if has is not None and old is None:
                raise StorageError(f"{self.path} belongs to cluster {has}. If that name is wrong, and the directory is not, "
                                   f"say so with --from {has}")
            self.first_voters = None if doc is None else doc.get("first")
            self._write_identity(os.urandom(16).hex() if doc is None else doc["dir"])
        finally:
            self.close()

    def _read_peers(self) -> dict[NodeId, str]:
        doc = self._read_one("PEERS")
        if doc is _ABSENT:
            return {}
        peers = doc.get("peers") if type(doc) is dict else None  # _DAMAGED is not a dict
        if not (type(peers) is dict and all(_NODE_KEY.fullmatch(k) and type(v) is str and _HEX_ID.fullmatch(v) for k, v in peers.items())):
            raise StorageError(f"{self.path}: PEERS is damaged. It holds the directory id each peer has sent, so a peer "
                               "that lost its directory can be refused; deleting it forgets them")
        return {int(k): v for k, v in peers.items()}

    @_says_full
    def remember_peer(self, peer: NodeId, dir_id: str) -> str:
        """Record, durably, the directory id `peer` sent, unless one is on record already; return
        the one on record. Never replaced: the first id a peer sent is the one it is held to. Not
        through run_on(): PEERS is a file of its own, and the caller waits for it before taking any
        message from that peer."""
        if not self._open:
            raise StorageError("storage is not open")
        if not _HEX_ID.fullmatch(dir_id):
            raise ValueError(f"not a directory id: {_short(dir_id)}")
        if peer in self.peers:
            return self.peers[peer]
        peers = {**self.peers, peer: dir_id}
        self._replace(os.path.join(self.path, "PEERS"),
                      encode_frame(_dumps({"peers": {str(k): v for k, v in sorted(peers.items())}})))
        self.peers = peers
        return dir_id

    def _read_heard(self) -> dict[NodeId, tuple[str, Heard]]:
        doc = self._read_one("HEARD")
        if doc is _ABSENT:
            return {}
        heard = doc.get("heard") if type(doc) is dict else None

        def nat(v: Any) -> bool:
            return type(v) is int and v >= 0

        if not (type(heard) is dict and all(_NODE_KEY.fullmatch(k) and type(v) is list and len(v) == 4 and type(v[0]) is str
                                            and _HEX_ID.fullmatch(v[0]) and nat(v[1]) and nat(v[2]) and (v[3] is None or nat(v[3])) for k, v in heard.items())):
            raise StorageError(f"{self.path}: HEARD is damaged. It holds what each peer has said it holds, so a peer started "
                               "on an older copy of its directory can be told; deleting it forgets that")
        return {int(k): (v[0], Heard(*v[1:])) for k, v in heard.items()}

    @_says_full
    def remember_heard(self, heard: dict[NodeId, tuple[str, Heard]]) -> None:
        """Record, durably, the most each peer has said it holds, in place of what was on record.
        Not through run_on(): HEARD is a file of its own."""
        if not self._open:
            raise StorageError("storage is not open")
        self._replace(os.path.join(self.path, "HEARD"),
                      encode_frame(_dumps({"heard": {str(k): [d, *h] for k, (d, h) in sorted(heard.items())}})))
        self.heard = heard

    @_says_full
    def mark_old(self, why: str) -> None:
        """Mark this directory, durably, as an older copy of itself: it does not open again."""
        if not self._open:
            raise StorageError("storage is not open")
        self._replace(os.path.join(self.path, "OLD"), encode_frame(_dumps({"why": why})))

    @_says_full
    def promise(self, ms: float) -> None:
        """Record what this server may promise from now on, durably, before it promises any of it.
        Inline: a server calls it while starting, before run_on()."""
        if not self._open:
            raise StorageError("storage is not open")
        self._replace(os.path.join(self.path, "PROMISE"), encode_frame(_dumps({"promised": ms})))
        self.promised = ms

    # --- The Host's persist() and sync() ---------------------------------------
    #
    # Each call does its bookkeeping at once (the record encoded, the state folded, the sizes, the
    # generation) and its disk I/O through _io: inline, or after run_on(), as one operation in a
    # queue that one thread works through in order. The file then ends up as if every call had
    # written in turn, while the caller does not wait for the disk.

    def run_on(self, submit: Optional[Callable[[Callable[[], None]], Any]]) -> None:
        """From now on, hand every disk operation to submit, which must run them one at a time in
        the order given (a one-thread executor's submit). sync() and close() then return what
        submit returned for their operation; it finishes once the disk has done it. None: inline again."""
        self._submit = submit

    def _io(self, op: Callable[[], None]) -> Any:
        """Do op, inline or through submit. After one fails, every later one fails too, writing
        nothing, until the directory is opened again: a write cut short leaves part of a frame, and
        frames synced after it could not be read back."""
        def guarded() -> None:
            if self._broken is not None:
                if isinstance(self._broken, DiskFull):
                    raise DiskFull(str(self._broken)) from self._broken
                raise StorageError(f"{self.path}: an earlier disk operation failed: {self._broken!r}") from self._broken
            try:
                with _writing(self.path):
                    op()
            except BaseException as e:
                self._broken = e
                raise

        if self._submit is None:
            guarded()
            return None
        return self._submit(guarded)

    def persist(self, record: PersistRecord) -> None:
        if not self._open:
            raise StorageError("storage is not open")
        if type(record) is not dict:
            raise ValueError(f"record is not an object: {_short(record)}")
        # Encoded before anything changes: a record that cannot be written changes nothing. A
        # snapshot record is written as the checkpoint of the state it makes, which holds its
        # snapshot whole, so that is the snapshot's one encoding: folded into a copy, the stored
        # log (which it would cut) left as it is until the encoding has worked. The rest of the
        # record, small, is still encoded alone, since the fold drops what it does not know.
        # (Before, the whole record was encoded alone as that check: about half of persist()'s
        # time on a snapshot, DECISIONS.md "One encoding per snapshot".)
        if "snapshot" in record:
            _dumps({k: v for k, v in record.items() if k != "snapshot"})
            state = _fold(None if self._state is None else {**self._state, "log": list(self._state["log"])}, record)
            fmt = max(self._format, _format_for(record))
            frame = encode_frame(_checkpoint_json(fmt, self.node_id, state))
            self.writes += 1
            self._format = fmt
            self._state = state
            gen = self._gen + 1
            self._gen = gen
            self._log_before, self._size = self._size, 0
            self.checkpoint_bytes = len(frame)
            self.checkpoints += 1
            in_parts = self.in_parts()
            self._io(lambda: self._checkpoint(gen, frame, in_parts))
        else:
            frame = encode_frame(_dumps(record))
            self._state = _fold(self._state, record)  # a ValueError, changing nothing, if it does not meet the log
            self.writes += 1
            self._size += len(frame)
            if self._format < FORMAT and (fmt := _format_for(record)) > max(self._format, _PLAIN):
                self._format = fmt
                gen = self._gen
                self._io(lambda: self._say_format(gen, fmt))  # first, or an older server would open the directory and take the record for none
            self._io(lambda: _write_all(self._log_fd, frame))

    def _say_format(self, gen: int, fmt: int) -> None:
        """checkpoint-gen, the newest, again in format fmt: its log is about to hold what an older server cannot read. Only the
        number is changed where it stands first, as every version since format 2 writes it: a large one takes long to decode, and everything waits."""
        path = self._file("checkpoint", gen)
        with open(path, "rb") as f:
            payload = read_frames(f.read())[0][0]
        m = _FORMAT_FIRST.match(payload)
        self._replace(path, encode_frame(b'{"format":%d,' % fmt + payload[m.end():] if m else _dumps({**_loads(payload), "format": fmt})))

    def sync(self) -> Any:
        """Make every earlier persist() durable, then append a sync mark saying so."""
        if not self._open:
            raise StorageError("storage is not open")
        mark = encode_frame(_dumps({"synced": self._size}))
        self._size += len(mark)
        self.syncs += 1

        def op() -> None:
            began = time.monotonic()
            Storage.sync_fd(self._log_fd, self.sync_mode)
            took = time.monotonic() - began
            self.sync_seconds.add(took)
            self.sync_usual += (took - self.sync_usual) / min(SYNCS_OF_LATE, sum(self.sync_seconds.counts))
            _write_all(self._log_fd, mark)

        return self._io(op)

    @staticmethod
    def sync_fd(fd: int, mode: str) -> None:
        """The wait for the disk (a hook for tests)."""
        _full_sync(fd, mode)

    def close(self) -> Any:
        """Close without syncing, as a crashed process would leave it: the OS still writes what it
        holds. After run_on(), the operations already handed over are done first."""
        self._open = False
        if self._submit is None:
            self._close_now()
            return None
        return self._submit(self._close_now)

    def _close_now(self) -> None:
        # The lock is released even if closing the log fails (EIO, say), or the directory would
        # stay locked until the process exits. Each fd is forgotten before its close: after a
        # failed close it may already be released and reused, so it is never closed twice.
        log_fd, self._log_fd = self._log_fd, -1
        lock_fd, self._lock_fd = self._lock_fd, -1
        try:
            if log_fd >= 0:
                os.close(log_fd)
        finally:
            if lock_fd >= 0:
                os.close(lock_fd)

    # --- Generations -----------------------------------------------------------

    def _checkpoint(self, gen: int, frame: bytes, in_parts: bool) -> None:
        part = self._first_part(len(frame)) if in_parts else len(frame)
        began = time.monotonic()
        new_fd = self._new_generation(gen, frame, part)
        os.close(self._log_fd)
        self._log_fd = new_fd
        self._remove_older(gen)
        self._landed += 1
        self.checkpoint_took, self._checkpoint_was = time.monotonic() - began, len(frame)
        self.checkpoint_seconds.add(self.checkpoint_took)

    def _first_part(self, size: int) -> int:
        """How much of a checkpoint of this size to write first, by what the last one took: about a second's worth, or all. Before
        any, a sync of the log tells what one takes."""
        if (self.sync_usual if self.checkpoint_took is None else self._dir_sync_took) >= SYNC_SLOW:
            return size
        likely = math.inf if self.checkpoint_took is None else self.checkpoint_took * max(1.0, size / self._checkpoint_was)
        return size if likely <= WHOLE else max(PART, math.ceil(size / min(likely, PARTS)))

    def _new_generation(self, gen: int, frame: bytes, part: Optional[int] = None) -> int:
        """Create log-gen, write checkpoint-gen (frame) by atomic replace, and make both durable with
        one directory sync: two syncs in all, but for the parts of a large one. Returns the new log's descriptor."""
        log_fd = self._open_log(gen, create=True)
        try:
            self._replace(self._file("checkpoint", gen), frame, part)
        except BaseException:
            os.close(log_fd)
            raise
        return log_fd

    def _replace(self, final: str, frame: bytes, part: Optional[int] = None) -> None:
        """Write a file holding one frame by atomic replace, and make it durable: two syncs, and one for each part but the last, if it is to be written in parts."""
        tmp = final + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, _MODE)
        try:
            _write_parts(fd, frame, part or len(frame), self.part_done)
            _full_sync(fd, self.sync_mode)
        finally:
            os.close(fd)
        os.replace(tmp, final)
        began = time.monotonic()
        _sync_dir(self.path, self.sync_mode)
        self._dir_sync_took = time.monotonic() - began

    def _open_log(self, gen: int, create: bool) -> int:
        """Open log-gen for appending; with create, a new file, made durable by the caller's directory sync."""
        flags = os.O_WRONLY | os.O_APPEND | (os.O_CREAT | os.O_EXCL if create else 0)
        return os.open(self._file("log", gen), flags, _MODE)

    def _remove_older(self, gen: int) -> None:
        """Delete every file of an older generation. Not synced: one that comes back after a crash is
        deleted again by the next open, which reads the newest checkpoint."""
        for name in os.listdir(self.path):
            m = _NAME.match(name)
            if m and int(m.group(2)) < gen:
                os.unlink(os.path.join(self.path, name))

    def _file(self, kind: str, gen: int) -> str:
        return os.path.join(self.path, f"{kind}-{gen:020d}")


def _checkpoint_json(fmt: int, node_id: NodeId, state: PersistentState) -> bytes:
    snap = state["snapshot"]
    if snap is None or type(snap["data"]) is not Encoded:
        return _dumps({"format": fmt, "node": node_id, "state": state})
    # The data, by far the most of it, goes in as it is, last in the snapshot, and that last in the state.
    rest = _dumps({"format": fmt, "node": node_id, "state": {k: v for k, v in state.items() if k != "snapshot"}})
    about = _dumps({k: v for k, v in snap.items() if k != "data"})
    return b"".join((rest[:-2], b',"snapshot":', about[:-1], b',"data":', snap["data"].json, b"}}}"))


def _format_for(record: PersistRecord) -> int:
    """The first format whose servers read all that a record holds."""
    data = record["snapshot"].get("data") if record.get("snapshot") else None
    if type(data) is Encoded:
        return max(data.format, _format_for({k: v for k, v in record.items() if k != "snapshot"}))
    return FORMAT if _names_an_origin(record) or _names_an_address(record) else _OWNED if _names_an_owner(record) else _PLAIN


def _names_an_address(record: PersistRecord) -> bool:
    """Whether a record says where a server is (raft_kv.types.is_address_entry), in an entry or in its snapshot."""
    data = record["snapshot"].get("data") if record.get("snapshot") else None
    return (type(data) is dict and bool(data.get("addresses"))
            or any(is_address_entry(e.get("command")) for e in (record["log"]["entries"] if record.get("log") else ())))


def _names_an_origin(record: PersistRecord) -> bool:
    """Whether a record's snapshot is of a cluster made from a backup (raft_kv.backup)."""
    data = record["snapshot"].get("data") if record.get("snapshot") else None
    return type(data) is dict and "origin" in data


def _names_an_owner(record: PersistRecord) -> bool:
    """Whether a record names a session's owner (raft_kv.session), which servers from before that cannot read."""
    for e in record["log"]["entries"] if record.get("log") else ():
        c = e.get("command")
        if type(c) is dict and any(type(c.get(k)) is dict and "owner" in c[k] for k in ("session", "register")):
            return True
    data = record["snapshot"].get("data") if record.get("snapshot") else None
    rows = data.get("sessions") if type(data) is dict else None
    return type(rows) is list and any(type(row) is list and len(row) > 4 for row in rows)


def _copy_state(state: Optional[PersistentState]) -> Optional[PersistentState]:
    if state is None:
        return None
    return {"currentTerm": state["currentTerm"], "votedFor": state["votedFor"], "log": list(state["log"]), "snapshot": state["snapshot"]}


def _check_state(state: Any) -> None:
    """The same check for a checkpoint's stored state, read whole on opening rather than folded."""
    if type(state) is not dict:
        raise ValueError(f"checkpoint state is not an object: {_short(state)}")
    _check_term_vote(state, "checkpoint state")
    _check_entries(state.get("log"), "checkpoint log")
    if "snapshot" not in state:
        raise ValueError(f"checkpoint state has no snapshot (null for none): {_short(state)}")
    if state["snapshot"] is not None:
        _check_snapshot(state["snapshot"])


def _fold(state: Optional[PersistentState], r: PersistRecord) -> PersistentState:
    """raft_kv.types.apply_record, changing the log in place so a long log is not copied per record.

    A record not of the node's shape, or that does not meet the stored log, raises ValueError and
    changes nothing.
    """
    _check_record(r)
    if state is None:
        state = {"currentTerm": 0, "votedFor": None, "log": [], "snapshot": None}
    log: list[Any] = state["log"]
    old_base = state["snapshot"]["lastIncludedIndex"] if state["snapshot"] else 0
    snap = r.get("snapshot")
    base = snap["lastIncludedIndex"] if snap is not None else old_base
    drop = max(0, base - old_base) if snap is not None else 0
    rl = r.get("log")
    if rl is not None:
        keep = rl["from"] - base - 1
        if keep < 0 or keep > max(0, len(log) - drop):
            raise ValueError(f"log record from {rl['from']} does not meet the stored log")
    tv = r.get("termVote")
    if tv is not None:
        state["currentTerm"] = tv["currentTerm"]
        state["votedFor"] = tv["votedFor"]
    if snap is not None:
        del log[:drop]
        state["snapshot"] = snap
    if rl is not None:
        del log[keep:]
        log.extend(rl["entries"])
    return state


def init_directory(path: str, node_id: NodeId, sync_mode: str = "full", cluster: Optional[str] = None) -> str:
    """Make `path` the data directory of server `node_id`, which must never have run: once, when
    the server is provisioned, never on every start. `cluster` is the name of its cluster, the same
    for every server in it. Returns the directory's id. See Storage.init()."""
    return Storage(path, node_id, sync_mode, cluster).init()


def name_directory(path: str, node_id: NodeId, cluster: str, old: Optional[str] = None, sync_mode: str = "full") -> None:
    """Give the data directory of server `node_id`, which must be stopped, its cluster's name; `old`
    is the name it has, to change one given by mistake. See Storage.name()."""
    Storage(path, node_id, sync_mode, cluster).name(old)
