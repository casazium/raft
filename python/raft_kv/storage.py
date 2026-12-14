"""A node's stable storage on disk: the Host's persist() and sync(), and the state read back at start.

Layout of a data directory, for generation N:

    LOCK            held with flock while a Storage is open, so two servers cannot share a directory
    checkpoint-N    one frame: {"node": id, "state": PersistentState or null}, written by atomic replace
    log-N           frames appended after checkpoint-N was taken: a PersistRecord each, and sync marks
    PROMISE         one frame: {"promised": ms}, how long this server may have told a leader it will
                    vote for no one else (lease reads); absent until a server runs with leases on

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
so opening syncs the directory once before anything is written. A checkpoint costs two syncs, and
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
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import struct
import zlib
from typing import Any, Callable, Optional

from .types import NodeId, PersistentState, PersistRecord

_LEN = struct.Struct(">II")  # payload length, payload CRC-32
_LEN_CRC = struct.Struct(">I")  # CRC-32 of the eight bytes before it
_HEADER_SIZE = _LEN.size + _LEN_CRC.size
_NAME = re.compile(r"^(checkpoint|log)-(\d{20})$")
#: The largest frame read back: a sanity bound on a length field, not a limit the node knows about.
MAX_FRAME = 1 << 31


class StorageError(Exception):
    """The data directory cannot be used: corrupt, locked, or another node's."""


def encode_frame(payload: bytes) -> bytes:
    head = _LEN.pack(len(payload), zlib.crc32(payload))
    return head + _LEN_CRC.pack(zlib.crc32(head)) + payload


def _dumps(v: Any) -> bytes:
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


#: How sync() reaches the disk. "full": F_FULLFSYNC where the OS has it (macOS), else fsync. "fsync":
#: fsync(2) alone, which on macOS may leave data in the drive's cache. Measured here, 2026-12-04,
#: 100-byte appends on the internal SSD: 4.7 ms per F_FULLFSYNC, 0.02 ms per fsync.
SYNC_MODES = ("full", "fsync")


def _full_sync(fd: int, mode: str = "full") -> None:
    if mode == "full" and hasattr(fcntl, "F_FULLFSYNC"):
        try:
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            return
        except OSError:
            pass  # not supported by this file system: fall back to fsync
    os.fsync(fd)


def _sync_dir(path: str, mode: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        _full_sync(fd, mode)
    finally:
        os.close(fd)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        view = view[n:]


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
                    v = json.loads(payload)
                except ValueError:
                    v = None
                if type(v) is dict and v.keys() == {"synced"} and type(v["synced"]) is int:
                    best = max(best, v["synced"])
        pos += 1
    return best


def _why(data: bytes, pos: int, why: str) -> str:
    return "zeros" if not data[pos:].strip(b"\0") else why


class Storage:
    """One node's data directory. Not thread-safe; a server calls it from its event loop, and after
    run_on() its disk operations run, in order, on one other thread."""

    def __init__(self, path: str, node_id: NodeId, sync_mode: str = "full") -> None:
        if sync_mode not in SYNC_MODES:
            raise ValueError(f"sync_mode is one of {SYNC_MODES}")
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

    @property
    def log_bytes(self) -> int:
        """The current log's size in bytes, as written: every record and sync mark since the newest checkpoint."""
        return self._size

    # --- Opening ---------------------------------------------------------------

    def open(self) -> Optional[PersistentState]:
        """Lock the directory and read back the stored state (None: nothing stored yet)."""
        self._submit = None  # a thread an earlier open was given (run_on) may be gone
        os.makedirs(self.path, exist_ok=True)
        self._lock_fd = os.open(os.path.join(self.path, "LOCK"), os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(self._lock_fd)
            self._lock_fd = -1
            raise StorageError(f"{self.path} is in use by another process")
        try:
            return self._open_locked()
        except BaseException:
            self.close()
            raise

    def _open_locked(self) -> Optional[PersistentState]:
        gens: dict[str, list[int]] = {"checkpoint": [], "log": []}
        for name in os.listdir(self.path):
            if name.endswith(".tmp"):
                os.unlink(os.path.join(self.path, name))
                continue
            m = _NAME.match(name)
            if m:
                gens[m.group(1)].append(int(m.group(2)))
        self.promised = self._read_promise()
        newest = max(gens["checkpoint"], default=-1)
        for g in gens["log"]:
            if g > newest:
                # Created by a checkpoint whose directory sync never landed, before anything could be
                # written to it (module docstring). One holding anything did not come from that.
                if os.path.getsize(self._file("log", g)) > 0:
                    what = f"checkpoint-{g}" if newest < 0 else f"checkpoint-{g} (the newest is checkpoint-{newest})"
                    raise StorageError(f"{self.path} has log-{g}, not empty, but no {what}")
                os.unlink(self._file("log", g))
        if newest < 0:
            frame = encode_frame(_dumps({"node": self.node_id, "state": None}))
            self._gen = 0
            self._log_fd = self._new_generation(0, frame)
            self.checkpoint_bytes = len(frame)
            self._size = 0
            self._state = None
            self._open = True
            return None
        gen = newest
        with open(self._file("checkpoint", gen), "rb") as f:
            raw = f.read()
        self.checkpoint_bytes = len(raw)
        payloads, _, why = read_frames(raw)
        if len(payloads) != 1 or why is not None:
            raise StorageError(f"checkpoint-{gen} is not one valid frame")
        doc = json.loads(payloads[0])
        if doc.get("node") != self.node_id:
            raise StorageError(f"{self.path} belongs to node {doc.get('node')}, not {self.node_id}")
        state: Optional[PersistentState] = doc["state"]
        if state is not None:
            _check_state(state)
        log_path = self._file("log", gen)
        if os.path.exists(log_path):
            with open(log_path, "rb") as f:
                data = f.read()
            payloads, valid, why = read_frames(data)
            synced = 0
            for p in payloads:
                v = json.loads(p)
                if "synced" in v:
                    synced = max(synced, v["synced"])
                else:
                    state = _fold(state, v)
            if valid < len(data):
                synced = max(synced, _marks_from(data, valid + 1))
            if valid < synced:
                raise StorageError(f"log-{gen}: {why} at byte {valid}, inside the {synced} bytes known synced")
            if valid < len(data):
                self.truncated = (len(data) - valid, why or "")
                with open(log_path, "r+b") as f:
                    f.truncate(valid)
                    _full_sync(f.fileno(), self.sync_mode)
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
        self._open = True
        return _copy_state(state)

    # --- What was promised to a leader (lease reads) ---------------------------

    def _read_promise(self) -> float:
        try:
            with open(os.path.join(self.path, "PROMISE"), "rb") as f:
                payloads, _, why = read_frames(f.read())
        except FileNotFoundError:
            return 0
        # Damaged, it must not read as "nothing promised".
        doc = json.loads(payloads[0]) if len(payloads) == 1 and why is None else None
        if not isinstance(doc, dict) or type(doc.get("promised")) not in (int, float):
            raise StorageError(f"{self.path}: PROMISE is damaged. It says how long this server may still have to vote for no "
                               "one else; keep it down for its last election_timeout_min_ms, then delete the file")
        promised: float = doc["promised"]
        return promised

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

    def run_on(self, submit: Callable[[Callable[[], None]], Any]) -> None:
        """From now on, hand every disk operation to submit, which must run them one at a time in
        the order given (a one-thread executor's submit). sync() and close() then return what
        submit returned for their operation; it finishes once the disk has done it. After an
        operation fails, every later one fails too, rather than write past a gap."""
        self._submit = submit

    def _io(self, op: Callable[[], None]) -> Any:
        if self._submit is None:
            op()
            return None

        def guarded() -> None:
            if self._broken is not None:
                raise StorageError(f"an earlier disk operation failed: {self._broken!r}")
            try:
                op()
            except BaseException as e:
                self._broken = e
                raise

        return self._submit(guarded)

    def persist(self, record: PersistRecord) -> None:
        if not self._open:
            raise StorageError("storage is not open")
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
            frame = encode_frame(_dumps({"node": self.node_id, "state": state}))
            self.writes += 1
            self._state = state
            gen = self._gen + 1
            self._gen = gen
            self._size = 0
            self.checkpoint_bytes = len(frame)
            self.checkpoints += 1
            self._io(lambda: self._checkpoint(gen, frame))
        else:
            frame = encode_frame(_dumps(record))
            self._state = _fold(self._state, record)  # a ValueError, changing nothing, if it does not meet the log
            self.writes += 1
            self._size += len(frame)
            self._io(lambda: _write_all(self._log_fd, frame))

    def sync(self) -> Any:
        """Make every earlier persist() durable, then append a sync mark saying so."""
        if not self._open:
            raise StorageError("storage is not open")
        mark = encode_frame(_dumps({"synced": self._size}))
        self._size += len(mark)
        self.syncs += 1

        def op() -> None:
            Storage.sync_fd(self._log_fd, self.sync_mode)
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

    def _checkpoint(self, gen: int, frame: bytes) -> None:
        new_fd = self._new_generation(gen, frame)
        os.close(self._log_fd)
        self._log_fd = new_fd
        self._remove_older(gen)

    def _new_generation(self, gen: int, frame: bytes) -> int:
        """Create log-gen, write checkpoint-gen (frame) by atomic replace, and make both durable with
        one directory sync: two syncs in all. Returns the new log's descriptor."""
        log_fd = self._open_log(gen, create=True)
        try:
            self._replace(self._file("checkpoint", gen), frame)
        except BaseException:
            os.close(log_fd)
            raise
        return log_fd

    def _replace(self, final: str, frame: bytes) -> None:
        """Write a file holding one frame by atomic replace, and make it durable: two syncs."""
        tmp = final + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            _write_all(fd, frame)
            _full_sync(fd, self.sync_mode)
        finally:
            os.close(fd)
        os.replace(tmp, final)
        _sync_dir(self.path, self.sync_mode)

    def _open_log(self, gen: int, create: bool) -> int:
        """Open log-gen for appending; with create, a new file, made durable by the caller's directory sync."""
        flags = os.O_WRONLY | os.O_APPEND | (os.O_CREAT | os.O_EXCL if create else 0)
        return os.open(self._file("log", gen), flags, 0o644)

    def _remove_older(self, gen: int) -> None:
        """Delete every file of an older generation. Not synced: one that comes back after a crash is
        deleted again by the next open, which reads the newest checkpoint."""
        for name in os.listdir(self.path):
            m = _NAME.match(name)
            if m and int(m.group(2)) < gen:
                os.unlink(os.path.join(self.path, name))

    def _file(self, kind: str, gen: int) -> str:
        return os.path.join(self.path, f"{kind}-{gen:020d}")


def _copy_state(state: Optional[PersistentState]) -> Optional[PersistentState]:
    if state is None:
        return None
    return {"currentTerm": state["currentTerm"], "votedFor": state["votedFor"], "log": list(state["log"]), "snapshot": state["snapshot"]}


def _is_int(v: Any) -> bool:
    return type(v) is int  # not bool, a subclass: True would stand for 1


def _short(v: Any) -> str:
    t = repr(v)
    return t if len(t) <= 60 else t[:57] + "..."


def _check_term_vote(tv: Any, what: str) -> None:
    if not (type(tv) is dict and _is_int(tv.get("currentTerm")) and "votedFor" in tv
            and (tv["votedFor"] is None or _is_int(tv["votedFor"]))):
        raise ValueError(f"{what} is not {{currentTerm: int, votedFor: int or null}}: {_short(tv)}")


def _check_snapshot(snap: Any) -> None:
    if not (type(snap) is dict and _is_int(snap.get("lastIncludedIndex"))):
        raise ValueError(f"snapshot has no integer lastIncludedIndex: {_short(snap)}")


def _check_entries(entries: Any, what: str) -> None:
    if type(entries) is not list:
        raise ValueError(f"{what} is not a list: {_short(entries)}")
    for e in entries:
        if not (type(e) is dict and _is_int(e.get("term"))):
            raise ValueError(f"log entry is not {{term: int, ...}}: {_short(e)}")


def _check_record(r: PersistRecord) -> None:
    """Raise ValueError for a record not of the shape the node gives (raft_kv.types, PersistRecord).

    Checked before the fold changes anything. Before, the fold applied the term and vote, or cut the
    log, and then failed on a float `from`, entries that were None or a missing key; and it took,
    and wrote, a `from` of True as 1, entries given as a dict or a string (adding its keys or
    characters to the log as entries), entries that were not dicts or had no integer term, and a
    term or vote that was a bool, a float or a string (DECISIONS.md, "A record checked before it is
    folded").
    """
    tv = r.get("termVote")
    if tv is not None:
        _check_term_vote(tv, "termVote")
    snap = r.get("snapshot")
    if snap is not None:
        _check_snapshot(snap)
    rl = r.get("log")
    if rl is not None:
        if type(rl) is not dict:
            raise ValueError(f"log is not {{from: int, entries: [...]}}: {_short(rl)}")
        if not _is_int(rl.get("from")):
            raise ValueError(f"log from is not an integer: {_short(rl.get('from'))}")
        _check_entries(rl.get("entries"), "log entries")


def _check_state(state: Any) -> None:
    """The same check for a checkpoint's stored state, read whole on opening rather than folded."""
    if type(state) is not dict:
        raise ValueError(f"checkpoint state is not an object: {_short(state)}")
    _check_term_vote(state, "checkpoint state")
    _check_entries(state.get("log"), "checkpoint log")
    if state.get("snapshot") is not None:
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
