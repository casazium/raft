"""One server of a real-process test cluster: `python -m tests.kv_server SPEC`, from python/.

SPEC is JSON: {"id", "addresses": {id: [host, port]}, "dir", "sync_mode", "planted_bugs": [...],
"journal": path of the sync journal (see journal_syncs), "skip_sync": bool (a planted storage bug),
"sync_delay_ms": added to every log sync (a slower disk), "slow_file": path of a file with such a delay, looked at before each sync,
"max_sessions", "session_idle", "snapshot_expansion" (Server's; null for a fixed threshold), "disk_thread" (Server's), "tls" (the paths of raft_kv.tls.TLS), "admins" (Server's), "metrics" (the port of its metrics_address), "log": path of a log of everything from INFO up, as raft_kv.events.JsonLines writes it, "clock": {"offset": s, "drift": r, "epoch": t} (skewed_clock),
"trace": path of a timing trace (trace_to), and RaftConfig's "election_timeout_min_ms",
"election_timeout_max_ms", "snapshot_threshold" and "lease_reads" (the defaults if absent)}.
Prints "ready" once listening, then "role ROLE TERM" whenever either changes, and runs until
killed. The state machine is a key-value store
of strings: commands {"op": "put" | "append", "key", "value"} and {"op": "get", "key"} (a read
through the log), and the query {"get": key} (a read by ReadIndex).
"""

import asyncio
import contextlib
import json
import logging
import os
import random
import signal
import sys
import time
from typing import Any, Callable

from raft_kv import RaftConfig
from raft_kv.events import JsonLines
from raft_kv.storage import DiskFull, StorageError, init_directory
from raft_kv.server import TLS, Server


class Kv:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}

    def apply(self, c: Any) -> Any:
        op, key = c["op"], c["key"]
        if op == "put":
            self.data[key] = c["value"]
        elif op == "append":
            self.data[key] = self.data.get(key, "") + c["value"]
        elif op != "get":
            raise ValueError(f"unknown op {op!r}")
        return self.data.get(key)

    def snapshot(self) -> Any:
        return dict(self.data)

    def restore(self, data: Any) -> None:
        self.data = dict(data)

    def query(self, q: Any) -> Any:
        return self.data.get(q["get"])


def journal_syncs(path: str) -> Callable[[], None]:
    """Record what each real sync made durable, so the harness can cut the power (cluster.py,
    cut_to_journal): after a file sync, {"file": [inode, birth time], "size": n}; after a directory
    sync, {"dir": path, "names": {name: [inode, birth time]}}; before an unlink, or a rename that
    replaces a file, {"gone": [inode, birth time]} for the file it deletes. A deleted file's identity
    can come back on a new file (Linux reuses the inode at once, and its birth time is only as fine
    as a 1 ms clock tick, DECISIONS.md), so "gone" makes the cut forget it rather than relying on
    identities never repeating. Sync lines are written before the sync returns to storage, so
    anything acknowledged after a sync is in the journal; SIGKILL keeps the page cache, so the
    journal itself needs no sync. Returns a function that undoes the wrapping."""
    import fcntl
    import os
    import stat

    from .fileid import dir_path, ident_fd, ident_path  # macOS and Linux

    out = open(path, "a")
    real = (os.fsync, fcntl.fcntl, os.unlink, os.remove, os.replace, os.rename)
    real_fsync, real_fcntl, real_unlink, real_remove, real_replace, real_rename = real

    def write(line: dict[str, Any]) -> None:
        out.write(json.dumps(line) + "\n")
        out.flush()

    def record(fd: int) -> None:
        st = os.fstat(fd)
        if stat.S_ISDIR(st.st_mode):
            d = dir_path(fd)
            names = {}
            for n in os.listdir(d):
                try:
                    names[n] = ident_path(os.path.join(d, n))
                except FileNotFoundError:
                    pass  # another thread renamed or deleted it meanwhile (HEARD.tmp, say)
            write({"dir": d, "names": names})
        else:
            write({"file": ident_fd(fd), "size": st.st_size})

    def gone(p: Any, **kw: Any) -> None:
        if kw.get("dir_fd") is not None or kw.get("src_dir_fd") is not None or kw.get("dst_dir_fd") is not None:
            raise NotImplementedError("journal_syncs: dir_fd is not journaled")
        try:
            write({"gone": ident_path(os.fsdecode(p))})
        except FileNotFoundError:
            pass  # nothing to delete: the real call raises or replaces nothing

    def fsync(fd: Any) -> None:
        real_fsync(fd)
        record(fd if isinstance(fd, int) else fd.fileno())

    def fcntl_(fd: Any, cmd: int, arg: Any = 0) -> Any:
        r = real_fcntl(fd, cmd, arg)
        if cmd == getattr(fcntl, "F_FULLFSYNC", None):
            record(fd if isinstance(fd, int) else fd.fileno())
        return r

    def unlink(p: Any, **kw: Any) -> None:
        gone(p, **kw)
        real_unlink(p, **kw)

    def remove(p: Any, **kw: Any) -> None:
        gone(p, **kw)
        real_remove(p, **kw)

    def replace(src: Any, dst: Any, **kw: Any) -> None:
        gone(dst, **kw)
        real_replace(src, dst, **kw)

    def rename(src: Any, dst: Any, **kw: Any) -> None:
        gone(dst, **kw)
        real_rename(src, dst, **kw)

    targets = [(os, "fsync"), (fcntl, "fcntl"), (os, "unlink"), (os, "remove"), (os, "replace"), (os, "rename")]
    for (mod, name), fn in zip(targets, (fsync, fcntl_, unlink, remove, replace, rename)):
        setattr(mod, name, fn)

    def restore() -> None:
        for (mod, name), fn in zip(targets, real):
            setattr(mod, name, fn)
        out.close()

    return restore


def trace_to(path: str) -> Callable[[str, dict[str, Any]], None]:
    """Timing for the benchmarks (bench_cluster --trace): appends one JSON line per event to path,
    each with "t" (wall clock, s) and "k" (its kind). Wraps Storage.sync_fd ("sync": a log sync's
    wait for the disk) and Storage._checkpoint ("ckpt": the new log, the checkpoint file and its
    sync, one directory sync) with their duration in "ms", wherever they run, and returns the
    writer, for "lag" and "role" lines. A thread of its own writes the file: a write(2) can wait
    out another process's F_FULLFSYNC on the same disk, and on the event loop that would be a stall
    the trace itself caused. The wrapping is process-wide; each kv_server process runs one server."""
    import queue
    import threading

    from raft_kv.storage import Storage

    lines: "queue.SimpleQueue[str]" = queue.SimpleQueue()

    def writer() -> None:
        with open(path, "a") as out:
            while True:
                out.write(lines.get())
                out.flush()

    threading.Thread(target=writer, daemon=True, name="trace").start()

    def write(kind: str, fields: dict[str, Any]) -> None:
        lines.put(json.dumps({"t": round(time.time(), 4), "k": kind, **fields}) + "\n")

    def timed(kind: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        def wrapper(*a: Any, **kw: Any) -> Any:
            t = time.perf_counter()
            try:
                return fn(*a, **kw)
            finally:
                write(kind, {"ms": round(1000 * (time.perf_counter() - t), 2)})
        return wrapper

    Storage.sync_fd = staticmethod(timed("sync", Storage.sync_fd))  # type: ignore[method-assign]
    Storage._checkpoint = timed("ckpt", Storage._checkpoint)  # type: ignore[method-assign]
    return write


async def watch_lag(write: Callable[[str, dict[str, Any]], None], every: float = 0.01, over: float = 0.05) -> None:
    """Writes a "lag" line whenever the event loop wakes this task more than `over` seconds late:
    the loop was blocked (a sync, a checkpoint, a long batch) for about that long, ending at "t"."""
    loop = asyncio.get_running_loop()
    while True:
        t = loop.time()
        await asyncio.sleep(every)
        late = loop.time() - t - every
        if late > over:
            write("lag", {"ms": round(1000 * late, 1)})


def skewed_clock(offset: float, drift: float, epoch: float, now: Callable[[], float] = time.time) -> Callable[[], float]:
    """A wall clock `offset` seconds off the real one at `epoch`, gaining `drift` seconds per second
    since (negative: behind, losing). The harness gives a restarted server the same epoch, so its
    clock carries on where it was, as a machine's would."""
    def clock() -> float:
        t = now()
        return t + offset + (t - epoch) * drift
    return clock


async def main(spec: dict[str, Any]) -> None:
    addresses = {int(i): (a[0], a[1]) for i, a in spec["addresses"].items()}
    tuning = {k: spec[k] for k in ("election_timeout_min_ms", "election_timeout_max_ms", "heartbeat_interval_ms", "snapshot_threshold", "lease_reads")
              if spec.get(k) is not None}
    config = RaftConfig(random=random.random, batch=True, **tuning)
    limits = {k: spec[k] for k in ("max_sessions", "session_idle") if spec.get(k) is not None}
    if "snapshot_expansion" in spec:
        limits["snapshot_expansion"] = spec["snapshot_expansion"]
    if "disk_thread" in spec:
        limits["disk_thread"] = spec["disk_thread"]
    if "tls" in spec:
        limits["tls"] = TLS(**spec["tls"])
    if spec.get("metrics"):
        limits["metrics_address"] = ("127.0.0.1", spec["metrics"])
    if spec.get("admins"):
        limits["admins"] = spec["admins"]
    if spec.get("log"):
        out = logging.FileHandler(spec["log"])
        out.setFormatter(JsonLines())
        logging.getLogger().addHandler(out)
        logging.getLogger("raft_kv").setLevel(logging.INFO)
    server = Server(spec["id"], addresses, spec["dir"], Kv(), config, sync_mode=spec.get("sync_mode", "full"), **limits)
    if spec.get("clock"):
        k = spec["clock"]
        server.wall_clock = skewed_clock(k["offset"], k["drift"], k["epoch"])
    bugs = spec.get("planted_bugs") or []
    if bugs:
        # Server refuses planted bugs; this test-only process sets them after the check, to show
        # the harness catches a broken node.
        server.config = RaftConfig(random=random.random, batch=True, planted_bugs={b: True for b in bugs}, **tuning)
    if spec.get("journal"):
        journal_syncs(spec["journal"])
    # Provisioned on first start, as an operator would with python -m raft_kv init: after the
    # journal starts, so a power cut keeps IDENTITY as synced, and before any planted sync bug.
    try:
        init_directory(spec["dir"], spec["id"], spec.get("sync_mode", "full"))
    except DiskFull:
        raise
    except StorageError:
        pass  # initialized already: a restart
    if spec.get("heard_every"):
        from raft_kv import server as module

        module.HEARD_EVERY = spec["heard_every"]
    trace = trace_to(spec["trace"]) if spec.get("trace") else None
    if spec.get("sync_delay_ms") or spec.get("slow_file"):
        # A slower disk: each log sync waits this much longer, so effects released before their
        # sync is done (a host bug) have a window the power cuts can catch.
        from raft_kv.storage import Storage

        real_sync_fd, delay = Storage.sync_fd, (spec.get("sync_delay_ms") or 0) / 1000

        def slow(fd: int, mode: str) -> None:
            time.sleep(delay)
            if spec.get("slow_file"):
                with contextlib.suppress(FileNotFoundError), open(spec["slow_file"]) as f:
                    time.sleep(int(f.read() or 0) / 1000)
            real_sync_fd(fd, mode)

        Storage.sync_fd = staticmethod(slow)  # type: ignore[method-assign]
    if spec.get("skip_sync"):
        # A planted storage bug: sync() returns without reaching the disk.
        import raft_kv.storage

        raft_kv.storage._full_sync = lambda fd, mode="full": None
    await server.start()
    lag = asyncio.create_task(watch_lag(trace)) if trace is not None else None
    print("ready", flush=True)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    seen = None
    parent = os.getppid()
    while not stop.is_set() and server.failure is None:
        if os.getppid() != parent:
            break  # the test process died: do not outlive it
        if server.running:
            v = server.view()
            if (v.role, v.term) != seen:
                seen = (v.role, v.term)
                print(f"role {v.role} {v.term}", flush=True)  # the harness finds the leader from this
                if trace is not None:
                    trace("role", {"role": v.role, "term": v.term})
        try:
            async with asyncio.timeout(0.02):
                await stop.wait()
        except TimeoutError:
            pass
    if lag is not None:
        lag.cancel()
    if server.failure is not None:
        print(f"failed: {server.failure!r}", file=sys.stderr, flush=True)
    await server.stop()
    sys.exit(1 if server.failure is not None else 0)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format=f"%(asctime)s %(name)s: %(message)s")
    logging.getLogger().handlers[0].setLevel(logging.WARNING)
    asyncio.run(main(json.loads(sys.argv[1])))
