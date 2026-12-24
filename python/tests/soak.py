"""Faults in a real-process cluster, and what its logs and metrics say they were: `python -m tests.soak [--faults N] [--seed S]`, from python/.

Three servers (tests/cluster.py) under load meet one fault after another. Each is then named twice by those who were not told: by from_logs,
from the events the servers logged (raft_kv.events) until all was well again; and by from_pages, from the metrics pages while the fault
lasted, with the logs until then. Both give a set of findings, (what, server): "down", "stopped" (its process does nothing), "cut off", "slow disk",
"hung disk". Prints each fault and what it was taken for, and exits 1 if any was missed or anything else was found."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import random
import re
import shutil
import sys
import time
from datetime import datetime
from typing import Any, Iterable, Optional, Sequence, Union

from raft_kv.client import Client

from .cluster import ProcCluster

Finding = tuple[str, int]
Record = dict[str, Any]
#: A server's metrics; or why there are none.
Page = Union[dict[str, float], str]
KINDS = ("follower killed", "leader killed", "two killed", "follower stopped", "leader stopped", "follower cut off", "leader cut off",
         "slow disk", "leader's slow disk", "hung disk")


def from_logs(logs: dict[int, list[Record]]) -> set[Finding]:
    """What happened to each server, from what all of them logged from before the fault until after it."""
    out: set[Finding] = set()
    for i, records in logs.items():
        said = {r.get("event") for r in records}
        out |= {("hung disk", i)} if "disk_hung" in said else {("slow disk", i)} if "disk_slow" in said else set()
        if "started" in said:
            out.add(("down", i))
        elif any(r.get("event") == "loop_held" and r["seconds"] >= 1 for r in records):
            out.add(("stopped", i))
        elif {r["peer"] for r in records if r.get("event") == "peer_silent"} == set(logs) - {i}:
            out.add(("cut off", i))
    return out


def from_pages(pages: dict[int, Page], before: dict[int, Page], logs: dict[int, list[Record]]) -> set[Finding]:
    """What is wrong with each server now, from its metrics page, if it gives one, that from before the fault, and the logs since."""
    out: set[Finding] = set()
    led = any(not isinstance(p, str) and p["raft_leader_known"] for p in pages.values())
    for i, p in pages.items():
        if isinstance(p, str):
            out.add(("down" if p == "refused" else "stopped", i))
            continue
        then = before[i]
        withheld = p["raft_disk_hung_withheld_total"] - (0 if isinstance(then, str) else then["raft_disk_hung_withheld_total"])
        if p["raft_sync_running_seconds"] > 5 or withheld > 0:
            out.add(("hung disk", i))
        elif any(r.get("event") == "disk_slow" for r in logs[i]):
            out.add(("slow disk", i))
        if ("hung disk", i) not in out and led and not p["raft_leader_known"] and p["raft_leaderless_seconds"] > 1:
            out.add(("cut off", i))
    return out


def happened(r: Record) -> float:
    """When, by the wall clock: an event logged late says how long ago it was."""
    return datetime.fromisoformat(r["time"]).timestamp() - float(r.get("ago", 0))


async def page(port: int, timeout: float = 1.0) -> Page:
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                writer.write(b"GET /metrics HTTP/1.0\r\n\r\n")
                text = (await reader.read()).decode()
            finally:
                writer.close()
    except TimeoutError:
        return "no answer"
    except OSError:
        return "refused"
    return {m[1]: float(m[2]) for m in re.finditer(r"^(raft_[^ ]+) (\S+)$", text, re.M)}


async def load(c: ProcCluster, stop: asyncio.Event) -> None:
    client = Client([c.front[i] for i in c.ids])
    n = 0
    while not stop.is_set():
        n += 1
        with contextlib.suppress(Exception):
            await client.call({"op": "put", "key": f"k{n % 50}", "value": "x" * 100}, timeout=2)
        await asyncio.sleep(0.005)
    with contextlib.suppress(Exception):
        await client.close()


class Soak:
    def __init__(self, seed: int) -> None:
        self.rnd = random.Random(seed)
        self.c = ProcCluster(3)
        self.at = {i: 0 for i in self.c.ids}
        self.began = 0.0

    def read(self, keep: bool = False) -> dict[int, list[Record]]:
        """What each server has logged since the last read, of what happened since the fault began; with keep, the next read has it too."""
        out: dict[int, list[Record]] = {}
        for i in self.c.ids:
            with open(self.c.log(i), "rb") as f:
                f.seek(self.at[i])
                whole = f.read().rpartition(b"\n")[0]
            out[i] = [r for r in map(json.loads, whole.splitlines()) if happened(r) >= self.began]
            self.at[i] += 0 if keep or not whole else len(whole) + 1
        return out

    async def pages(self) -> dict[int, Page]:
        return dict(zip(self.c.ids, await asyncio.gather(*(page(self.c.metrics[i]) for i in self.c.ids))))

    async def well(self, timeout: float = 30.0) -> None:
        """Every server runs, and is ready and near the leader, and has been for as long as what is logged late or seldom may take."""
        async with asyncio.timeout(timeout):
            good = 0
            while good < 6:
                await asyncio.sleep(0.25)
                good = good + 1 if all(not isinstance(p, str) and p["raft_leader_known"] and not p["raft_sync_running_seconds"] > 0.5
                                       and p["raft_commit_index"] - p["raft_applied_index"] < 100
                                       for p in (await self.pages()).values()) else 0

    async def fault(self, kind: str, seconds: float = 4.0) -> tuple[set[Finding], set[Finding], set[Finding]]:
        """One fault, from a cluster that is well to one that is again: what it was, and what the pages and the logs say it was."""
        c = self.c
        leader = await c.wait_leader()
        followers = [i for i in c.ids if i != leader]
        i = leader if kind.startswith("leader") else self.rnd.choice(followers)
        self.read()
        self.began = time.time()
        before = await self.pages()
        if "killed" in kind:
            gone = followers if kind == "two killed" else [i]
            for k in gone:
                await c.kill(k)
            was = {("down", k) for k in gone}
        elif "stopped" in kind:
            c.pause(i)
            was = {("stopped", i)}
        elif "cut off" in kind:
            c.partition([i], [k for k in c.ids if k != i])
            was = {("cut off", i)}
        else:
            hung = kind == "hung disk"
            seconds = 6.5 if hung else seconds
            c.slow_disk(i, 7500 if hung else 400)
            was = {("hung disk" if hung else "slow disk", i)}
        await asyncio.sleep(seconds)
        pages = from_pages(await self.pages(), before, self.read(keep=True))
        for k in c.ids:
            if k not in c.procs:
                await c.start_server(k)
            elif k in c.paused:
                c.resume(k)
        c.heal()
        c.slow_disk(i, 0)
        await self.well()
        return was, pages, from_logs(self.read())


async def soak(kinds: Iterable[str], seed: int) -> list[tuple[str, set[Finding], set[Finding], set[Finding]]]:
    s = Soak(seed)
    stop = asyncio.Event()
    out = []
    loads: list[asyncio.Task[None]] = []
    try:
        await s.c.start()
        loads = [asyncio.create_task(load(s.c, stop)) for _ in range(4)]
        await s.well()
        for kind in kinds:
            out.append((kind, *await s.fault(kind)))
    finally:
        stop.set()
        await asyncio.gather(*loads, return_exceptions=True)
        await s.c.stop()
        if len(out) and all(was == a == b for _, was, a, b in out):
            shutil.rmtree(s.c.root, ignore_errors=True)
        else:
            print(f"the logs are in {s.c.root}", file=sys.stderr)
    return out


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m tests.soak")
    parser.add_argument("--faults", type=int, default=len(KINDS))
    parser.add_argument("--seed", type=int, default=int(time.time()) % 100_000)
    a = parser.parse_args(argv)
    rnd = random.Random(a.seed)
    kinds: list[str] = []
    while len(kinds) < a.faults:  # each kind as often, in an order drawn afresh each time round
        kinds += rnd.sample(KINDS, len(KINDS))
    bad = 0
    for kind, was, pages, logs in asyncio.run(soak(kinds[:a.faults], a.seed)):
        bad += was != pages or was != logs
        said = ["right" if f == was else f"WRONG: {sorted(f)}" for f in (pages, logs)]
        print(f"{kind}: {sorted(was)}; pages {said[0]}; logs {said[1]}", flush=True)
    print(f"seed {a.seed}: {a.faults - bad} of {a.faults} faults named rightly by both")
    return 1 if bad else 0


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    sys.exit(main())
