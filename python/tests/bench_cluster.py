"""Throughput and latency of a real three-server cluster on this machine.

Three `tests.kv_server` processes on localhost, each with its own directory under one temporary
root, talking to each other directly (no proxy). Clients run in separate worker processes, each with
one raft_kv.client.Client holding several calls outstanding, so the client side is not one event
loop competing with itself. Every point measures for --seconds after a --warmup that is not counted.

For each sync mode and each total concurrency it reports operations a second (calls that finished in
the window), median and 99th percentile latency of those calls, how many calls were still open when
the window closed and the oldest of them, and the CPU each server and the client workers used in the measured window, as
a percentage of one core: a server near 100% is limited by its own CPU, not the disk or the network.

Sync modes: "full" (F_FULLFSYNC on macOS, which reaches the platter or flash; fsync elsewhere),
"fsync" (plain fsync: on macOS it reaches the drive's cache only), and "none" (the servers skip the
sync entirely, kv_server's skip_sync: not a safe setting, a floor for what the disk costs).

Usage, from python/: python -m tests.bench_cluster [--sync full,fsync,none] [--clients 1,8,64,256]
    [--op put|get] [--workers 4] [--seconds 5] [--warmup 1] [--profile DIR] [--trace DIR]
    [--election MIN,MAX] [--snapshot-threshold N]
    [--snapshot-expansion X|none] [--inline-io] [--tls]
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import multiprocessing as mp
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any, Optional

from raft_kv.client import Client
from raft_kv.errors import RaftError
from raft_kv.tls import TLS

from .certs import Certs
from .cluster import PYTHON_DIR
from .test_transport import free_ports


def cpu_seconds(pid: int) -> float:
    """Cumulative CPU time of a process (user + system), from ps; ps rounds to 10 ms."""
    out = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    if not out:
        return float("nan")
    days = 0.0
    if "-" in out:
        d, out = out.split("-", 1)
        days = float(d)
    parts = [float(x) for x in out.split(":")]
    seconds = 0.0
    for x in parts:
        seconds = seconds * 60 + x
    return days * 86400 + seconds


class Servers:
    def __init__(self, sync: str, profile: Optional[str] = None, trace: Optional[str] = None,
                 tuning: Optional[dict[str, Any]] = None, tls: bool = False) -> None:
        self.ids = [1, 2, 3]
        self.root = tempfile.mkdtemp(prefix="raft-bench-")
        ports = free_ports(3)
        self.addresses = {i: ("127.0.0.1", ports[i - 1]) for i in self.ids}
        certs = Certs(os.path.join(self.root, "certs")) if tls else None
        self.tls = {i: dataclasses.asdict(certs.tls(f"server/{i}")) for i in self.ids} if certs else {}
        self.client_tls = certs.tls("client/bench") if certs else None
        self.sync = sync
        self.profile = profile  # a directory: run each server under cProfile, writing server-ID.prof there
        self.trace = trace  # a directory: each server writes a timing trace, trace-SYNC-ID.jsonl, there
        self.tuning = tuning or {}  # RaftConfig fields, and Server's snapshot_expansion, for kv_server's spec
        self.procs: dict[int, subprocess.Popen[str]] = {}
        self._last: dict[int, str] = {}
        self.term = 0  # the highest term any server has printed

    def start(self) -> None:
        for i in self.ids:
            spec = {"id": i, "addresses": self.addresses, "dir": os.path.join(self.root, str(i)),
                    "sync_mode": "fsync" if self.sync == "fsync" else "full", "skip_sync": self.sync == "none",
                    "trace": os.path.join(self.trace, f"trace-{self.sync}-{i}.jsonl") if self.trace else None,
                    **({"tls": self.tls[i]} if self.tls else {}), **self.tuning}
            err = open(os.path.join(self.root, f"stderr-{i}.log"), "ab")
            prof = ["-m", "cProfile", "-o", os.path.join(self.profile, f"server-{i}.prof")] if self.profile else []
            p = subprocess.Popen([sys.executable, *prof, "-m", "tests.kv_server", json.dumps(spec)], cwd=PYTHON_DIR,
                                 stdout=subprocess.PIPE, stderr=err, text=True)
            err.close()
            assert p.stdout is not None
            line = p.stdout.readline()
            if line.strip() != "ready":
                raise RuntimeError(f"server {i} did not start: {line!r}; see {self.root}/stderr-{i}.log")
            self.procs[i] = p

    def roles(self) -> dict[int, str]:
        """The last role each server printed ("role ROLE TERM" lines)."""
        out: dict[int, str] = {}
        for i, p in self.procs.items():
            assert p.stdout is not None
            os.set_blocking(p.stdout.fileno(), False)
            while True:
                line = p.stdout.readline()
                if not line:
                    break
                parts = line.split()
                if len(parts) == 3 and parts[0] == "role":
                    self._last[i] = parts[1]
                    self.term = max(self.term, int(parts[2]))
            if i in self._last:
                out[i] = self._last[i]
        return out

    def stop(self) -> None:
        for p in self.procs.values():
            p.terminate()
        for p in self.procs.values():
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        shutil.rmtree(self.root, ignore_errors=True)


def worker(addresses: list[tuple[str, int]], op: str, concurrency: int, start_at: float, measure_from: float,
           stop_at: float, seed: int, out: "mp.Queue[Any]", tls: Optional[TLS] = None) -> None:
    """One client process: `concurrency` loops each doing one call at a time until stop_at. Every
    call that finishes between measure_from and stop_at counts, with its whole latency, wherever it
    started; a call still open at stop_at is reported with how long it had been open, so a stall
    shows up whether or not it ends inside the window."""
    async def main() -> dict[str, Any]:
        lat: list[float] = []
        errors = 0
        open_calls: dict[int, float] = {}  # loop -> start of its call in flight
        async with Client(addresses, sessions=concurrency, tls=tls) as c:
            await c.call({"op": "put", "key": f"w{seed}", "value": "x"})  # register a session, find the leader
            await asyncio.sleep(max(0.0, start_at - time.time()))
            marks: dict[str, Any] = {}

            async def loop(k: int) -> None:
                nonlocal errors
                n = 0
                while True:
                    t0 = time.time()
                    if t0 >= stop_at:
                        return
                    key = f"k{seed}-{k}-{n % 10}"
                    open_calls[k] = t0
                    try:
                        if op == "put":
                            await c.call({"op": "put", "key": key, "value": str(n)})
                        else:
                            await c.query({"get": key})
                    except RaftError:
                        errors += 1
                        continue
                    finally:
                        del open_calls[k]
                    t1 = time.time()
                    if measure_from <= t1 <= stop_at:
                        lat.append(t1 - t0)
                    n += 1

            async def mark() -> None:
                await asyncio.sleep(max(0.0, measure_from - time.time()))
                marks["cpu0"] = time.process_time()
                await asyncio.sleep(max(0.0, stop_at - time.time()))
                marks["cpu1"] = time.process_time()
                marks["open"] = [stop_at - t for t in open_calls.values()]

            await asyncio.gather(mark(), *(loop(k) for k in range(concurrency)))
            return {"lat": lat, "errors": errors, "cpu": marks["cpu1"] - marks["cpu0"], "open": marks["open"],
                    "redirects": c.redirects}

    out.put(asyncio.run(main()))


def point(servers: Servers, op: str, clients: int, workers: int, seconds: float, warmup: float) -> dict[str, Any]:
    nw = min(workers, clients)
    per = [clients // nw + (1 if k < clients % nw else 0) for k in range(nw)]
    addrs = [servers.addresses[i] for i in servers.ids]
    start_at = time.time() + 1.5  # time for the workers to start and register
    measure_from = start_at + warmup
    stop_at = measure_from + seconds
    ctx = mp.get_context("spawn")
    q: "mp.Queue[Any]" = ctx.Queue()
    procs = [ctx.Process(target=worker, args=(addrs, op, per[k], start_at, measure_from, stop_at, k, q, servers.client_tls))
             for k in range(nw)]
    for p in procs:
        p.start()
    time.sleep(max(0.0, measure_from - time.time()))
    servers.roles()
    term0 = servers.term
    cpu0 = {i: cpu_seconds(p.pid) for i, p in servers.procs.items()}
    time.sleep(max(0.0, stop_at - time.time()))
    cpu1 = {i: cpu_seconds(p.pid) for i, p in servers.procs.items()}
    results = [q.get(timeout=60) for _ in procs]
    for p in procs:
        p.join(10)
    lat = sorted(x for r in results for x in r["lat"])
    roles = servers.roles()
    leaders = [i for i, r in roles.items() if r == "leader"]
    return {
        "ops": len(lat) / seconds,
        "p50": 1000 * statistics.median(lat) if lat else float("nan"),
        "p99": 1000 * lat[min(len(lat) - 1, int(0.99 * len(lat)))] if lat else float("nan"),
        "errors": sum(r["errors"] for r in results),
        "open": len([x for r in results for x in r["open"]]),
        "oldest_open": max([x for r in results for x in r["open"]], default=0.0),
        "server_cpu": {i: 100 * (cpu1[i] - cpu0[i]) / seconds for i in servers.ids},
        "client_cpu": [100 * r["cpu"] / seconds for r in results],
        "leaders": leaders,
        "elections": servers.term - term0,  # terms begun from the start of the window until the results were read
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--sync", default="full,fsync,none")
    p.add_argument("--clients", default="1,8,64,256")
    p.add_argument("--op", default="put", choices=["put", "get"])
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--seconds", type=float, default=5.0)
    p.add_argument("--warmup", type=float, default=1.0)
    p.add_argument("--profile", help="directory for each server's cProfile output (slows the servers)")
    p.add_argument("--trace", help="directory for each server's timing trace (kv_server trace_to)")
    p.add_argument("--election", help="election timeout range in ms, MIN,MAX (default: RaftConfig's); with MIN up to 50, heartbeats go every MIN / 3")
    p.add_argument("--snapshot-threshold", type=int, help="entries between snapshots (default: RaftConfig's)")
    p.add_argument("--snapshot-expansion", help="Server's snapshot_expansion, or none for a fixed threshold (default: Server's)")
    p.add_argument("--inline-io", action="store_true", help="Server's disk_thread off: write and sync on the event loop")
    p.add_argument("--tls", action="store_true", help="TLS between the servers and for the clients")
    a = p.parse_args()
    print(f"python {platform.python_version()} on {platform.system()} {platform.machine()}, "
          f"{os.cpu_count()} cores; op {a.op}{'; tls' if a.tls else ''}; {a.seconds:g} s per point after {a.warmup:g} s warm-up", flush=True)
    tuning: dict[str, Any] = {}
    if a.election:
        lo, hi = (int(x) for x in a.election.split(","))
        tuning.update(election_timeout_min_ms=lo, election_timeout_max_ms=hi)
        if lo <= 50:  # the default heartbeat must be shorter than the timeout
            tuning["heartbeat_interval_ms"] = lo / 3
    if a.snapshot_threshold is not None:
        tuning["snapshot_threshold"] = a.snapshot_threshold
    if a.snapshot_expansion is not None:
        tuning["snapshot_expansion"] = None if a.snapshot_expansion == "none" else float(a.snapshot_expansion)
    if a.inline_io:
        tuning["disk_thread"] = False
    if tuning:
        print(f"tuning {tuning}", flush=True)
    for d in (a.profile, a.trace):
        if d:
            os.makedirs(d, exist_ok=True)
    for sync in a.sync.split(","):
        servers = Servers(sync, a.profile, a.trace, tuning, a.tls)
        try:
            servers.start()
            for clients in [int(x) for x in a.clients.split(",")]:
                r = point(servers, a.op, clients, a.workers, a.seconds, a.warmup)
                cpu = " ".join(f"{i}:{c:.0f}%" for i, c in r["server_cpu"].items())
                ccpu = " ".join(f"{c:.0f}%" for c in r["client_cpu"])
                print(f"sync {sync:5} clients {clients:4}: {r['ops']:8.0f} ops/s  p50 {r['p50']:7.2f} ms  "
                      f"p99 {r['p99']:7.2f} ms  errors {r['errors']}  open at end {r['open']} (oldest {1000 * r['oldest_open']:.0f} ms)  "
                      f"leader {r['leaders']} new terms {r['elections']}  "
                      f"server cpu {cpu}  client cpu {ccpu}", flush=True)
        finally:
            servers.stop()


if __name__ == "__main__":
    main()
