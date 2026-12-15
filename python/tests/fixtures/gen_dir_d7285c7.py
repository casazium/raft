"""Writes the data directories of a three-server cluster with d7285c7's code, for
tests/fixtures/dir-d7285c7: leases on (PROMISE), a small snapshot threshold (a later generation),
entries after it. Run from a checkout of that commit's python/ (git archive d7285c7 python):

    PYTHONPATH=. python /path/to/gen_dir_d7285c7.py OUT
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import shutil
import socket
import sys
from typing import Any

from raft_kv import RaftConfig
from raft_kv.server import Server

logging.basicConfig(level=logging.CRITICAL)


class KV:
    """tests/test_server.py's KV, whose snapshot this must match."""

    def __init__(self) -> None:
        self.d: dict[str, Any] = {}
        self.applied = 0

    def apply(self, c: Any) -> Any:
        self.applied += 1
        old = self.d.get(c["k"])
        self.d[c["k"]] = c["v"]
        return old

    def snapshot(self) -> Any:
        return {"d": self.d, "applied": self.applied}

    def restore(self, data: Any) -> None:
        self.d = dict(data["d"])
        self.applied = data["applied"]


def port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p: int = s.getsockname()[1]
    s.close()
    return p


async def main(out: str) -> None:
    root = out + ".work"
    shutil.rmtree(root, True)
    os.makedirs(root)
    addrs = {i: ("127.0.0.1", port()) for i in (1, 2, 3)}
    kv = {i: KV() for i in addrs}
    s = {i: Server(i, addrs, os.path.join(root, str(i)), kv[i],
                   RaftConfig(random=random.random, batch=True, lease_reads=True, snapshot_threshold=8,
                              election_timeout_min_ms=150, election_timeout_max_ms=300),
                   sync_mode="fsync", snapshot_expansion=None)
         for i in addrs}
    for x in s.values():
        await x.start()
    while not any(x.view().role == "leader" for x in s.values()):
        await asyncio.sleep(0.05)
    leader = next(x for x in s.values() if x.view().role == "leader")
    for k in range(20):
        await leader.propose({"k": f"k{k % 6}", "v": k})
    await asyncio.sleep(0.5)
    for i, x in s.items():
        v = x.view()
        print(i, "term", v.term, "commit", v.commit_index, "snapshot", v.snapshot_index, "kv", kv[i].d)
    for x in s.values():
        await x.stop()
    shutil.rmtree(out, True)
    shutil.copytree(root, out)
    shutil.rmtree(root)
    for i in addrs:
        d = os.path.join(out, str(i))
        os.unlink(os.path.join(d, "LOCK"))
        print(i, {n: os.path.getsize(os.path.join(d, n)) for n in sorted(os.listdir(d))})


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
