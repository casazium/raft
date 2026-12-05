"""One server of a real-process test cluster: `python -m tests.kv_server SPEC`, from python/.

SPEC is JSON: {"id", "addresses": {id: [host, port]}, "dir", "sync_mode", "planted_bugs": [...],
"journal": path of the sync journal (see journal_syncs), "skip_sync": bool (a planted storage bug)}.
Prints "ready" once listening, then "role ROLE TERM" whenever either changes, and runs until
killed. The state machine is a key-value store
of strings: commands {"op": "put" | "append", "key", "value"} and {"op": "get", "key"} (a read
through the log), and the query {"get": key} (a read by ReadIndex).
"""

import asyncio
import json
import logging
import os
import random
import signal
import sys
from typing import Any

from raft import RaftConfig
from raft.server import Server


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


def journal_syncs(path: str) -> None:
    """Record what each real sync made durable, so the harness can cut the power (cluster.py,
    power_cut): after a file sync, {"file": [inode, birth time], "size": n}; after a directory sync,
    {"dir": path, "names": {name: [inode, birth time]}}. The line is written before the sync returns
    to storage, so anything acknowledged after a sync is in the journal; SIGKILL keeps the page
    cache, so the journal itself needs no sync."""
    import fcntl
    import os
    import stat

    out = open(path, "a")
    real_fsync, real_fcntl = os.fsync, fcntl.fcntl

    def ident(st: os.stat_result) -> list[float]:
        return [st.st_ino, st.st_birthtime]  # type: ignore[attr-defined]

    def record(fd: int) -> None:
        st = os.fstat(fd)
        if stat.S_ISDIR(st.st_mode):
            d = real_fcntl(fd, fcntl.F_GETPATH, bytes(1024)).rstrip(b"\0").decode()  # type: ignore[attr-defined]
            names = {n: ident(os.stat(os.path.join(d, n))) for n in os.listdir(d)}
            out.write(json.dumps({"dir": d, "names": names}) + "\n")
        else:
            out.write(json.dumps({"file": ident(st), "size": st.st_size}) + "\n")
        out.flush()

    def fsync(fd: Any) -> None:
        real_fsync(fd)
        record(fd if isinstance(fd, int) else fd.fileno())

    def fcntl_(fd: Any, cmd: int, arg: Any = 0) -> Any:
        r = real_fcntl(fd, cmd, arg)
        if cmd == getattr(fcntl, "F_FULLFSYNC", None):
            record(fd if isinstance(fd, int) else fd.fileno())
        return r

    os.fsync = fsync  # type: ignore[assignment]
    fcntl.fcntl = fcntl_  # type: ignore[assignment]


async def main(spec: dict[str, Any]) -> None:
    addresses = {int(i): (a[0], a[1]) for i, a in spec["addresses"].items()}
    config = RaftConfig(random=random.random, batch=True)
    server = Server(spec["id"], addresses, spec["dir"], Kv(), config, sync_mode=spec.get("sync_mode", "full"))
    bugs = spec.get("planted_bugs") or []
    if bugs:
        # Server refuses planted bugs; this test-only process sets them after the check, to show
        # the harness catches a broken node.
        server.config = RaftConfig(random=random.random, batch=True, planted_bugs={b: True for b in bugs})
    if spec.get("journal"):
        journal_syncs(spec["journal"])
    if spec.get("skip_sync"):
        # A planted storage bug: sync() returns without reaching the disk.
        import raft.storage

        raft.storage._full_sync = lambda fd, mode="full": None  # type: ignore[assignment]
    await server.start()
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
        try:
            async with asyncio.timeout(0.02):
                await stop.wait()
        except TimeoutError:
            pass
    if server.failure is not None:
        print(f"failed: {server.failure!r}", file=sys.stderr, flush=True)
    await server.stop()
    sys.exit(1 if server.failure is not None else 0)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format=f"%(asctime)s %(name)s: %(message)s")
    asyncio.run(main(json.loads(sys.argv[1])))
