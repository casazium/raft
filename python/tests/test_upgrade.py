"""Upgrades one server at a time (README.md, "Upgrading"): real processes of older versions, from tests/fixtures, replaced by this one and put back,
as the procedure says, under a load whose history is checked."""

import asyncio
import contextlib
import itertools
import os
import random
import shutil
import subprocess
import sys
import tempfile
import unittest
from typing import Any, Callable, Coroutine, Optional
from unittest import mock

from raft_kv import __version__
from raft_kv.admin import Admin
from raft_kv.client import Client
from raft_kv.errors import ChangeRefused, OutcomeUnknown, RaftError

from .certs import Certs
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
        at, ops = ",".join("%s:%d" % a for a in c.addresses()), c.certs.tls("client/ops") if c.certs else None
        async with asyncio.timeout(30):
            while True:
                code, out, err = await asyncio.to_thread(run, "status", "--servers", at, *(("--cert", ops.cert, "--key", ops.key, "--ca", ops.ca) if ops else ()))
                if code == 0:
                    async with Admin(c.addresses(), tls=ops) as admin:
                        said = [s for _, s in await admin.status() if isinstance(s, dict)]
                    if len(said) == len(c.ids):
                        return said
                await asyncio.sleep(0.05)

    async def leader(self, c: ProcCluster) -> int:
        """Who leads, once all is well. On a busy machine that can change after `status` exits 0, and then nobody may lead for a moment."""
        async with asyncio.timeout(60):
            while True:
                for s in await self.well(c):
                    if s["role"] == "leader":
                        return int(s["id"])

    async def hand_over(self, c: ProcCluster, i: int) -> None:
        """Has another lead than server i, if that does. The one asked may not take over in time, or lead already: then it is looked at anew. The third
        time it is a failure: on a machine as busy as can be, about one in a hundred fails."""
        async with Admin(c.addresses(), tls=c.certs.tls("client/ops") if c.certs else None) as admin, asyncio.timeout(60):
            for n in itertools.count(1):
                if await self.leader(c) != i:
                    return
                try:
                    await admin.transfer(next(k for k in c.ids if k != i), 20)
                except (OutcomeUnknown, ChangeRefused):
                    if n >= 3:
                        raise

    async def roll(self, c: ProcCluster, package: Optional[str], h: History) -> None:
        """README.md, "Upgrading": the ones that follow first, each once all is well, and the leader once it has handed over."""
        lead = await self.leader(c)
        for i in [*(i for i in c.ids if i != lead), lead]:
            await self.hand_over(c, i)
            await c.terminate(i)
            c.package[i] = package
            await c.start_server(i)
            before = len(h.ops)  # clients are at work all along, on a machine of any speed
            await until_moving(lambda: len(h.ops) >= before + 35, lambda: len(h.ops), 20, 60)
        said = await self.well(c)
        self.assertEqual({s.get("version") for s in said}, {__version__ if package is None else version_in(package)})

    async def test_from_older_versions_to_this_one_and_back(self) -> None:
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root, True)
        certs = Certs(root)
        for (commit, old), secure in itertools.product(OLD.items(), (False, True)):
            with self.subTest(commit, tls_and_leases=secure):
                c = ProcCluster(snapshot_threshold=100, **({"admins": ["ops"], "certs": certs, "lease_reads": True} if secure else {"admins": "anyone"}))
                self.clusters.append(c)
                c.package = {i: old for i in c.ids}
                await c.start()
                h, stop = History(), asyncio.Event()
                rnd = random.Random(1)
                clients = [self.traced(c.addresses(1 + k), attempt_timeout=0.5, tls=certs.tls("client/app") if secure else None) for k in range(3)]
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
                self.assertEqual(refusals(c), [])

    async def test_one_that_does_not_hand_over_is_asked_again(self) -> None:
        late, no = OutcomeUnknown("late"), ChangeRefused("no")
        for leads, answers, asked in (([2], [], 0), ([1, 2], [None], 1), ([1, 2], [no], 1), ([1, 1, 1, 2], [late, no, None], 3), ([1, 1, 2], [None, None], 2)):
            with mock.patch.object(self, "leader", mock.AsyncMock(side_effect=leads)) as leader, mock.patch.object(Admin, "transfer", mock.AsyncMock(side_effect=answers)) as t:
                await self.hand_over(ProcCluster(), 1)
            self.assertEqual((leader.await_count, [a.args for a in t.await_args_list]), (len(leads), [(2, 20)] * asked), (leads, answers))
        for last in (late, no):
            with mock.patch.object(self, "leader", mock.AsyncMock(return_value=1)), mock.patch.object(Admin, "transfer", mock.AsyncMock(side_effect=[late, no, last])):
                with self.assertRaises(type(last)) as e:
                    await self.hand_over(ProcCluster(), 1)
                self.assertIs(e.exception, last)  # it says why

    async def test_a_moment_without_a_leader_is_waited_out(self) -> None:
        said = [[{"id": 1, "role": "follower"}], [{"id": 1, "role": "follower"}, {"id": 2, "role": "leader"}]]
        with mock.patch.object(self, "well", mock.AsyncMock(side_effect=said)):
            self.assertEqual(await self.leader(ProcCluster()), 2)


class Elsewhere(Client):
    """A client that does not go to one server, though the others say that it leads: to wait for an answer from there takes time."""

    shunned: Optional[tuple[str, int]] = None

    async def _conn(self, target: tuple[str, int]) -> Any:
        if target == self.shunned:
            raise ConnectionError("shunned")
        return await super()._conn(target)


def refusals(c: ProcCluster) -> list[str]:
    """What a server logged of a message that it did not take, and closed the connection for. The next connection hides it from the clients."""
    said = []
    for i in c.ids:
        with open(c.log(i), encoding="utf-8") as f:
            said += [f"{i}: {line}" for line in f if "closed a connection from" in line and "left from before it restarted" not in line]
    return said


@unittest.skipUnless(sys.platform in ("darwin", "linux"), "needs macOS or Linux (tests/fileid.py)")
class LeaseTest(Processes):
    """Server 1 answers reads by its lease and is cut off, and the others, some of another version, elect one and write. It has long timeouts, so it
    thinks that it leads for a second and more after that, and only what they promised it keeps it from an answer that is out of date."""

    async def leads(self, c: ProcCluster) -> None:
        async with Admin(c.addresses()) as admin, asyncio.timeout(20):
            while c.leader() != 1:
                with contextlib.suppress(RaftError):
                    await admin.transfer(1, 2)
                await asyncio.sleep(0.05)

    async def cut_off(self, c: ProcCluster, h: History, cut: Callable[[], Coroutine[Any, Any, None]]) -> bool:
        """True if server 1 answered a read that began after the cut. No other answers it then, so that was by its lease; a slow machine may be too
        late for one, and then this has shown nothing."""
        await self.leads(c)
        await h.write(self.client(c.addresses(1), attempt_timeout=0.3), "put", "a", 20)
        # The first write is to come as soon as another leads, or a lease a little too long goes unseen.
        reader, writer = self.client([c.front[1]], attempt_timeout=0.1), Elsewhere([c.front[2], c.front[3]], attempt_timeout=0.5, retry_pause=0.01)
        self.clients.append(writer)
        writer.shunned = c.front[1]
        stop, was_cut, leased = asyncio.Event(), False, 0

        async def read() -> None:
            nonlocal leased
            while not stop.is_set():
                after, n = was_cut, len(h.ops)
                await h.read(reader, "a", timeout=0.1)
                leased += after and h.ops[n]["ret"] is not None

        reads = asyncio.create_task(read())
        await asyncio.sleep(0.2)
        cutting = asyncio.create_task(cut())
        await asyncio.sleep(0)  # as far as its first wait: the cut itself has none before it
        was_cut = True
        for _ in range(5):
            await h.write(writer, "put", "a", 20)
        await cutting
        await asyncio.sleep(0.2)
        stop.set()
        await reads
        c.heal()
        return leased > 0

    async def each_way(self, timeouts: dict[int, tuple[int, int]], cut: Callable[[ProcCluster, str], Coroutine[Any, Any, None]], rounds: int = 1) -> None:
        """With each older version, as the leader's and as the others'."""
        for (commit, old), leads_old in itertools.product(OLD.items(), (False, True)):
            with self.subTest(commit, leads_old=leads_old):
                async with asyncio.timeout(90):
                    shown = False
                    while not shown:
                        c = ProcCluster(admins="anyone", lease_reads=True, timeouts=dict(timeouts))
                        self.clusters.append(c)
                        c.package = {i: old for i in c.ids if (i == 1) == leads_old}
                        await c.start()
                        h = History()
                        for _ in range(rounds):
                            shown |= await self.cut_off(c, h, lambda: cut(c, old))
                        self.assert_linearizable(h, c)
                        await c.stop()

    @staticmethod
    async def apart(c: ProcCluster, old: str) -> None:
        c.partition([1], [2, 3])

    async def test_a_leader_counts_on_no_more_than_a_server_of_another_version_promised(self) -> None:
        await self.each_way({1: (1500, 3000)}, self.apart, 3)

    async def test_one_of_another_version_votes_for_nobody_as_long_as_it_promised(self) -> None:
        await self.each_way({1: (1500, 3000), 2: (1000, 1400)}, self.apart, 2)  # 3 asks 2 at once, and 1 counts on 2

    async def test_nor_when_it_is_upgraded_or_put_back_meanwhile(self) -> None:
        for after in ((1000, 1400), (150, 300)):  # as before, or shorter than what it promised
            async def restart(c: ProcCluster, old: str) -> None:
                c.partition([1], [2, 3])
                await c.kill(2)
                c.package[2], c.timeouts[2] = None if c.package.get(2) else old, after
                await c.start_server(2)

            with self.subTest(after=after):
                await self.each_way({1: (1800, 3000), 2: (1000, 1400)}, restart)

    async def test_a_leader_that_hands_over_to_another_version_answers_no_more(self) -> None:
        """The others vote at once then, whatever they promised. Nothing they say reaches 1."""
        async def hand_over(c: ProcCluster, old: str) -> None:
            c.cut.update({(2, 1), (3, 1)})
            for p in c.proxies.values():
                p.refresh()
            async with Admin([c.front[1]]) as admin:
                with contextlib.suppress(RaftError):
                    await admin.transfer(2, 1)

        await self.each_way({1: (1800, 3000), 2: (1200, 1500), 3: (1200, 1500)}, hand_over, 2)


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
        self.addCleanup(shutil.rmtree, c.root, True)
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
