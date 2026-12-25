"""Upgrades one server at a time (README.md, "Upgrading"): real processes of older versions, from tests/fixtures, replaced by this one and put back,
as the procedure says, under a load whose history is checked."""

import asyncio
import os
import random
import subprocess
import sys
import unittest
from typing import Any, Callable, Optional

from raft_kv import __version__
from raft_kv.admin import Admin
from raft_kv.client import Client
from raft_kv.errors import RaftError

from .cluster import PYTHON_DIR, History, ProcCluster, run_with, workload
from .earlier import packages, version_in
from .test_admin import PlainServers, run
from .test_processes import Processes
from .test_transport import free_ports, until, until_moving

OLD = {name: path for name, (path, _) in packages().items()}


@unittest.skipUnless(sys.platform in ("darwin", "linux"), "needs macOS or Linux (tests/fileid.py)")
class RollTest(Processes):
    async def well(self, c: ProcCluster) -> list[dict[str, Any]]:
        """Waits until `status` exits 0, as the procedure has it, and returns what each server says."""
        at = ",".join("%s:%d" % a for a in c.addresses())
        async with asyncio.timeout(30):
            while True:
                code, out, err = await asyncio.to_thread(run, "status", "--servers", at)
                if code == 0:
                    async with Admin(c.addresses()) as admin:
                        said = [s for _, s in await admin.status() if isinstance(s, dict)]
                    if len(said) == len(c.ids):
                        return said
                await asyncio.sleep(0.05)

    async def roll(self, c: ProcCluster, package: Optional[str], h: History) -> None:
        """README.md, "Upgrading": the ones that follow first, each once all is well, and the leader once it has handed over."""
        said = await self.well(c)
        lead = next(s["id"] for s in said if s["role"] == "leader")
        for i in [*(i for i in c.ids if i != lead), lead]:
            said = await self.well(c)
            if any(s["id"] == i and s["role"] == "leader" for s in said):
                async with Admin(c.addresses()) as admin:
                    await admin.transfer(next(k for k in c.ids if k != i), 20)
            await c.terminate(i)
            c.package[i] = package
            await c.start_server(i)
            before = len(h.ops)  # clients are at work all along, on a machine of any speed
            await until_moving(lambda: len(h.ops) >= before + 35, lambda: len(h.ops), 20, 60)
        said = await self.well(c)
        self.assertEqual({s.get("version") for s in said}, {__version__ if package is None else version_in(package)})

    async def test_from_older_versions_to_this_one_and_back(self) -> None:
        for commit, old in OLD.items():
            with self.subTest(commit):
                c = ProcCluster(snapshot_threshold=100, admins="anyone")
                self.clusters.append(c)
                c.package = {i: old for i in c.ids}
                await c.start()
                h, stop = History(), asyncio.Event()
                rnd = random.Random(1)
                clients = [self.traced(c.addresses(1 + k), attempt_timeout=0.5) for k in range(3)]
                load = [asyncio.create_task(workload(h, x, ["a", "b"], stop, random.Random(rnd.random()), pause=(0.002, 0.01))) for x in clients]
                try:
                    await self.roll(c, None, h)
                    await self.roll(c, old, h)
                    async with asyncio.timeout(60):
                        while not all(s["snapshot"] > 0 for s in await self.well(c)):
                            await asyncio.sleep(0.1)
                finally:
                    stop.set()
                    await asyncio.gather(*load)
                for k in ("a", "b"):
                    self.assertIsNotNone(await h.read(clients[0], k, timeout=20))
                self.assert_linearizable(h, c)


@unittest.skipUnless(sys.platform in ("darwin", "linux"), "needs macOS or Linux (tests/fileid.py)")
class BackTest(PlainServers):
    async def test_a_version_that_would_lose_an_address_does_not_open_the_directory(self) -> None:
        """It took it, wrote a snapshot without the address, and the server lacked it for good, back on this version too."""
        await self.cluster(3)
        at = ("127.0.0.1", free_ports(1)[0])
        self.addrs = {**self.addrs, 4: at}  # only its own to know
        four = self.server(4)
        await four.start()
        lead = await self.led()
        self.assertTrue(await lead.add_server(4, at, timeout=20))
        await until(lambda: all(s.view().last_applied >= lead.view().last_log_index for s in self.servers.values()), 20)
        s = next(s for s in self.servers.values() if s is not lead)
        await s.stop()
        path = s.storage.path

        def files() -> dict[str, bytes]:
            out = {}
            for n in sorted(os.listdir(path)):
                with open(os.path.join(path, n), "rb") as f:
                    out[n] = f.read()
            return out

        before = files()
        for commit, opens in (("86855f0", False), ("fed3025", True)):
            code = f"import sys; sys.path.insert(0, {OLD[commit]!r}); from raft_kv.storage import Storage; Storage({path!r}, {s.id}, sync_mode='fsync').open()"
            r = await asyncio.to_thread(subprocess.run, [sys.executable, "-c", code], capture_output=True, text=True, cwd=PYTHON_DIR)
            self.assertEqual(r.returncode == 0, opens, r.stderr)
            if not opens:
                self.assertIn("is in format 4, and this server opens formats 1 to 3", r.stderr)
                self.assertEqual(files(), before)


    async def test_one_put_back_while_an_address_came_is_not_given_it(self) -> None:
        """Its directory holds none yet, so it opens; it would lack the address from its next snapshot on, with every server ready."""
        c = ProcCluster(snapshot_threshold=20, admins="anyone")
        self.addAsyncCleanup(c.stop)
        await c.start()
        lead = await c.wait_leader()
        back, other = (i for i in c.ids if i != lead)
        async with Client(c.addresses(), attempt_timeout=0.5) as x, Admin(c.addresses()) as admin:
            await x.call({"op": "put", "key": "a", "value": "0"}, timeout=20)
            await until_status(admin, lambda s: all(x["ready"] for x in s) and len(s) == 3)
            await c.terminate(back)
            with self.assertRaises(RaftError):  # nobody is there, and the address stays in the log
                await admin.add(4, 1, ("127.0.0.1", free_ports(1)[0]))
            c.package[back] = OLD["86855f0"]
            await c.start_server(back)
            first = await admin.status()
            self.assertFalse(all(isinstance(s, dict) and s["ready"] for _, s in first), first)  # not for a moment
            for k in range(60):
                await x.call({"op": "put", "key": "a", "value": str(k)}, timeout=20)
            await asyncio.sleep(0.5)
            code, out, _ = await asyncio.to_thread(run, "status", "--servers", ",".join("%s:%d" % a for a in c.addresses()))
            self.assertEqual(code, 1, out)
            self.assertIn("NOT READY", out)
            with open(c.log(other)) as f, open(c.log(lead)) as g:
                self.assertIn("would lose the addresses", f.read() + g.read())
            await c.terminate(back)
            for name in os.listdir(os.path.join(c.root, str(back))):  # what waited for it while it was down, too
                with open(os.path.join(c.root, str(back), name), "rb") as b:
                    self.assertNotIn(b'"address"', b.read(), name)
            c.package[back] = None
            await c.start_server(back)
            for k in range(60):
                await x.call({"op": "put", "key": "a", "value": str(k)}, timeout=20)
            said = await until_status(admin, lambda s: all(x["ready"] for x in s) and len(s) == 3)
            self.assertEqual([sorted(x["addresses"]) for x in said], [["1", "2", "3", "4"]] * 3)


async def until_status(admin: Admin, ok: Callable[[list[dict[str, Any]]], bool]) -> list[dict[str, Any]]:
    async with asyncio.timeout(20):
        while True:
            said = [s for _, s in await admin.status() if isinstance(s, dict)]
            if ok(said):
                return said
            await asyncio.sleep(0.05)


class RunWithTest(unittest.TestCase):
    def test_the_package_in_the_zip_is_the_one_that_runs(self) -> None:
        self.assertEqual(run_with(None), ["-m", "tests.kv_server"])
        for old in OLD.values():
            r = subprocess.run([sys.executable, *run_with(old, "raft_kv.storage")], capture_output=True, text=True, cwd=PYTHON_DIR)
            self.assertEqual(r.returncode, 0, r.stderr)
            code = f"import sys; sys.path.insert(0, {old!r}); import raft_kv; print(raft_kv.__file__)"
            r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=PYTHON_DIR)
            self.assertTrue(r.stdout.startswith(old), r.stdout + r.stderr)
