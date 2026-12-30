"""Administering a cluster from outside (raft_kv.admin, and its commands in raft_kv.__main__), DECISIONS.md, "An admin CLI"."""

import argparse
import asyncio
import contextlib
import io
import json
import logging
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import RaftConfig, __version__, admin
from raft_kv.__main__ import _servers, _show, main
from raft_kv.admin import Admin, _sound
from raft_kv.client import Client, _Conn
from raft_kv.errors import ChangeRefused, Forbidden, NotLeader, OutcomeUnknown, RaftError, ServerStopped
from raft_kv.server import Server
from raft_kv.transport import encode, read_frame

from .dirs import ready
from .test_events import keep
from .test_tls import Store, WithServers, led
from .test_transport import free_ports, until

PY = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run(*argv: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    # The servers run in this process too, and so do their event loops: what they log is not the command's to say, and with no handler it goes to
    # whatever sys.stderr is then.
    logs = logging.StreamHandler(sys.stderr)
    logs.setLevel(logging.WARNING)
    logging.getLogger().addHandler(logs)
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = main(argv)
    except SystemExit as e:
        code = e.code if isinstance(e.code, int) else 1
    finally:
        logging.getLogger().removeHandler(logs)
    return code, out.getvalue(), err.getvalue()


#: Election timeouts (ms) for a test that has a server hand over: it has the longest of them for that, and a slow disk takes 0.3 s and more.
PATIENT = (1000, 4000)


class PlainServers(unittest.IsolatedAsyncioTestCase):
    """Servers without TLS, `n` of which are voters at first."""

    elections = (300, 600)  # ms

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.servers: dict[int, Server] = {}
        self.log = keep(self)

    def server(self, i: int, **kw: Any) -> Server:
        cfg = RaftConfig(random=random.random, batch=True, initial_voters=self.voters, election_timeout_min_ms=self.elections[0],
                         election_timeout_max_ms=self.elections[1])
        s = Server(i, self.addrs, ready(os.path.join(self.root, str(i)), i), Store(), cfg, sync_mode="fsync", **{"admins": "anyone", **kw})
        self.servers[i] = s
        self.addAsyncCleanup(s.stop)
        return s

    async def cluster(self, n: int = 3, more: int = 0, **kw: Any) -> Server:
        self.addrs = {i + 1: ("127.0.0.1", p) for i, p in enumerate(free_ports(n + more))}
        self.voters = list(range(1, n + 1))
        self.at = ",".join(f"{h}:{p}" for h, p in self.addrs.values())
        for i in self.voters:
            await self.server(i, **kw).start()
        return await self.led()

    async def led(self) -> Server:
        def lead() -> list[Server]:
            return [s for s in self.servers.values() if s.running and s.view().role == "leader"]
        await led(self.servers, {"k": "a", "v": 1})
        await until(lambda: bool(lead()) and all(s.view().leader_id == lead()[0].id for s in self.servers.values() if s.running and s.id in lead()[0].view().voters), 20)
        return lead()[0]

    async def cli(self, *argv: str, at: Optional[str] = None) -> tuple[int, str, str]:
        return await asyncio.to_thread(run, *argv, "--servers", at or self.at)

    def admin(self) -> Admin:
        a = Admin(list(self.addrs.values()))
        self.addAsyncCleanup(a.close)
        return a


class ChangesTest(PlainServers):
    async def test_a_server_is_added_leads_and_the_old_one_removed(self) -> None:
        self.elections = PATIENT
        lead = await self.cluster(3, 1)
        four = self.server(4)
        await four.start()
        self.assertEqual(await self.cli("add", "4"), (0, "server 4 is a voter\n", ""))
        self.assertEqual(lead.view().voters, (1, 2, 3, 4))
        self.assertLessEqual(lead.view().config_index, lead.view().commit_index)
        self.assertEqual(await self.cli("transfer", "4"), (0, "server 4 leads\n", ""))
        self.assertEqual(four.view().role, "leader")
        await until(lambda: four._node().committed_in_term(), 10)  # before that it refuses a change
        code, out, err = await self.cli("remove", str(lead.id))
        self.assertEqual((code, out, err), (0, f"server {lead.id} is no longer a voter, and still runs: stop it\n", ""))
        self.assertNotIn(lead.id, four.view().voters)
        said = [(r["do"], r["peer"], r["client"]) for r in self.log.all if r["event"] == "admin"]
        self.assertEqual(said, [("add", 4, None), ("transfer", 4, None), ("remove", lead.id, None)])
        self.assertEqual([(r["event"], r["peer"]) for r in self.log.all if r["event"].startswith("catch_up")], [("catch_up_started", 4), ("catch_up_ended", 4)])
        self.assertIn("a client asks to add server 4", next(r["text"] for r in self.log.all if r["event"] == "admin"))

    async def test_a_leader_can_remove_itself(self) -> None:
        lead = await self.cluster()
        self.assertEqual((await self.cli("remove", str(lead.id)))[0], 0)
        await until(lambda: any(s.view().role == "leader" for s in self.servers.values() if s is not lead), 20)
        new = next(s for s in self.servers.values() if s is not lead and s.view().role == "leader")
        self.assertEqual(set(new.view().voters), {1, 2, 3} - {lead.id})

    async def test_what_is_refused_says_why_and_changes_nothing(self) -> None:
        lead = await self.cluster(3, 1)
        for argv, why in ((("add", "2"), "server 2 is a voter already"), (("add", "9"), f"server {lead.id}, the leader, was given no address for server 9: say where it is (--at)"),
                          (("remove", "4"), "server 4 is not a voter: they are [1, 2, 3]"), (("transfer", "4"), "server 4 is not another voter"),
                          (("transfer", str(lead.id)), f"server {lead.id} is not another voter")):
            with self.subTest(argv=argv):
                self.assertEqual(await self.cli(*argv), (1, "", f"python -m raft_kv: {why}\n"))
        self.assertEqual(lead.view().voters, (1, 2, 3))
        self.assertEqual(lead.view().role, "leader")

    async def test_a_removal_that_could_stop_the_cluster_is_refused(self) -> None:
        lead = await self.cluster()
        dead, live = (s for s in self.servers.values() if s is not lead)
        await dead.stop()
        await asyncio.sleep(0.8)
        code, _, err = await self.cli("remove", str(live.id))
        self.assertEqual(code, 1)
        stay = sorted((lead.id, dead.id))
        self.assertIn(f"no majority could commit it, nor anything after it, without server {live.id}: the voters would be {stay}, and [{dead.id}] did not take", err)
        with self.assertRaises(ChangeRefused):
            await lead.remove_server(live.id)
        self.assertTrue(any(r["event"] == "change_refused" and "did not take" in r["why"] for r in self.log.all))
        await lead.propose({"k": "a", "v": 2})
        self.assertEqual((await self.cli("remove", str(dead.id)))[0], 0)  # the one that is down may go
        await lead.propose({"k": "a", "v": 3})
        code, _, err = await self.cli("remove", str(lead.id))
        self.assertEqual(code, 0, err)
        code, _, err = await self.cli("remove", str(live.id))
        self.assertIn(f"server {live.id} is the only voter", err)
        self.assertEqual(code, 1)

    async def test_one_that_is_heard_and_takes_nothing_does_not_count(self) -> None:
        lead = await self.cluster()
        one, two = (s for s in self.servers.values() if s is not lead)
        await until(lambda: set(lead._node().progress().values()) == {lead.view().last_log_index}, 10)  # nothing shows it yet
        free = threading.Event()
        assert one._disk is not None
        one._disk.submit(free.wait)  # its disk hangs
        self.addCleanup(free.set)
        with self.assertRaisesRegex(ChangeRefused, rf"and \[{one.id}\] did not take"):
            await lead.remove_server(two.id, 2)
        self.assertLess(lead.now() - lead.heard_at[one.id], 1)
        self.assertEqual((lead.view().role, lead.view().voters), ("leader", (1, 2, 3)))
        await lead.propose({"k": "a", "v": 2})
        free.set()
        real = lead.transport.send
        with mock.patch.object(lead.transport, "send", lambda to, *a, **k: None if to == one.id else real(to, *a, **k)):  # it hears nothing of the leader
            with self.assertRaises(ChangeRefused):
                await lead.remove_server(two.id, 1)
        self.assertEqual(lead.view().voters, (1, 2, 3))

    async def test_one_slow_to_take_it_is_waited_for(self) -> None:
        lead = await self.cluster(4)
        one, two, three = (s for s in self.servers.values() if s is not lead)
        free = threading.Event()
        assert one._disk is not None
        one._disk.submit(free.wait)
        self.addCleanup(free.set)
        await two.stop()
        asyncio.get_running_loop().call_later(0.5, free.set)
        await lead.remove_server(two.id, 10)  # of the three that stay, two have it at once, and that is enough
        self.assertEqual(set(lead.view().voters), {lead.id, one.id, three.id})
        await three.propose({"k": "a", "v": 1}) if three.view().role == "leader" else None
        free = threading.Event()
        one._disk.submit(free.wait)
        self.addCleanup(free.set)
        asyncio.get_running_loop().call_later(0.5, free.set)
        await lead.remove_server(three.id, 10)  # of the two that stay, both must
        self.assertEqual(set(lead.view().voters), {lead.id, one.id})

    async def test_of_four_that_stay_three_must_take_it(self) -> None:
        lead = await self.cluster(5)
        others = [s for s in self.servers.values() if s is not lead]
        await others[0].stop()
        await lead.remove_server(others[3].id, 10)  # three of four are there
        self.assertEqual(len(lead.view().voters), 4)
        await others[1].stop()
        with self.assertRaisesRegex(ChangeRefused, "nothing could be committed within 0.5 s"):
            await lead.remove_server(others[2].id, 1)

    async def test_two_of_four_are_not_enough(self) -> None:
        lead = await self.cluster(5)
        others = [s for s in self.servers.values() if s is not lead]
        for s in others[:2]:
            await s.stop()
        with self.assertRaisesRegex(ChangeRefused, "did not take"):  # three of five commit; without one more, two of four could not
            await lead.remove_server(others[2].id, 2)
        await lead.propose({"k": "a", "v": 2})

    async def test_a_server_that_never_answers_is_not_added(self) -> None:
        await self.cluster(3, 1)
        t = time.monotonic()
        code, _, err = await self.cli("add", "4")
        self.assertEqual(code, 1)
        self.assertIn("server 4 is not a voter, and is no longer being caught up", err)
        self.assertLess(time.monotonic() - t, 30)

    async def test_refusals_of_the_node_are_told(self) -> None:
        lead = await self.cluster(3, 2)
        self.assertTrue(await lead.add_server(4))  # not running: it is waited for
        self.assertEqual((await self.cli("add", "5"))[::2], (1, "python -m raft_kv: it is catching up server 4\n"))
        with mock.patch.object(type(lead._node()), "committed_in_term", return_value=False):
            self.assertIn("not committed yet", (await self.cli("remove", "1"))[2])
        lead._node()._drop_catch_up()
        other = next(i for i in lead.view().voters if i != lead.id)
        n = len([r for r in self.log.all if r["event"] == "change_refused"])
        self.assertEqual((await self.cli("transfer", "5"))[0], 1)
        self.assertEqual(len([r for r in self.log.all if r["event"] == "change_refused"]), n + 1)
        with mock.patch.object(lead._node(), "_send_timeout_now"):  # so that it goes on
            self.assertTrue(await lead.transfer_leadership(other))
            self.assertIn(f"it is handing over to server {other}", (await self.cli("remove", str(other)))[2])
        self.assertEqual(lead.view().voters, (1, 2, 3))

    async def test_asked_of_one_that_does_not_lead(self) -> None:
        self.elections = PATIENT
        lead = await self.cluster()
        other = next(s for s in self.servers.values() if s is not lead)
        for do in ("add", "remove", "transfer"):
            with self.assertRaises(NotLeader) as e:
                await other._admin(None, do, 2, 5)
            self.assertEqual(e.exception.leader_id, lead.id)
        with mock.patch.object(type(other._node()), "committed_in_term", return_value=False), self.assertRaises(NotLeader):
            await other.remove_server(2)  # whatever else is so of it
        host, port = other.addresses[other.id]
        self.assertEqual((await self.cli("transfer", str(other.id), at=f"{host}:{port}"))[0], 0)  # it names the leader

    async def test_a_removal_given_up_before_it_ran_is_not_made(self) -> None:
        lead = await self.cluster()
        other = next(i for i in lead.view().voters if i != lead.id)
        for do in ("remove", "transfer"):
            while lead._pump_scheduled or lead._inbox:  # one scheduled already would run all the same
                await asyncio.sleep(0)
            last = lead.view().last_log_index
            lead._pump_scheduled = True
            t = time.monotonic()
            with self.assertRaises(ChangeRefused if do == "remove" else OutcomeUnknown):
                await lead._admin(None, do, other, 0.02)
            self.assertLess(time.monotonic() - t, 1)
            lead._pump()
            self.assertEqual((lead.view().last_log_index, lead.view().transfer_target), (last, None))
        self.assertEqual(len(lead.view().voters), 3)

    async def test_status_says_what_is_not_committed_yet(self) -> None:
        lead = await self.cluster()
        self.assertTrue(lead.status()["voters_committed"] and lead.status()["settled"])
        for s in self.servers.values():
            if s is not lead:
                await s.stop()
        other = next(i for i in lead.view().voters if i != lead.id)
        with self.assertRaises(OutcomeUnknown):
            await lead.change_config([i for i in lead.view().voters if i != other], timeout=0.05)
        self.assertFalse(lead.status()["voters_committed"])
        with self.assertRaisesRegex(ChangeRefused, "not committed yet"):  # not that it is no voter: that is not so yet
            await lead.remove_server(other, 1)
        with mock.patch.object(type(lead._node()), "committed_in_term", return_value=False):
            self.assertFalse(lead.status()["settled"])
        lead.storage.cluster = "orders"
        self.assertEqual(lead.status()["cluster"], "orders")

    async def test_each_admin_is_logged_whatever_the_others_ask(self) -> None:
        lead = await self.cluster(1)
        lead.admins = frozenset(("a", "b"))
        for who in ["a"] * 30 + ["b"]:
            with self.assertRaises(ChangeRefused):
                await lead._admin(who, "add", 9, 1)
        said = [r["client"] for r in self.log.all if r["event"] == "admin"]
        self.assertEqual((said.count("a"), said.count("b")), (20, 1))


class StatusTest(PlainServers):
    async def test_status_shows_each_server_and_the_leaders_voters(self) -> None:
        lead = await self.cluster(3, 1)
        await until(lambda: all(s.health().ready and s.view().last_applied == lead.view().last_applied for s in self.servers.values()), 20)
        at = ",".join(self.at.split(",")[:3])
        code, out, err = await self.cli("status", at=at)
        self.assertEqual((code, err), (0, ""), out)
        lines = out.splitlines()
        self.assertEqual(lines[0].split(), ["server", "address", "role", "term", "log", "commit", "applied", "snapshot"])
        for i, line in zip((1, 2, 3), lines[1:4]):
            self.assertEqual(line.split()[:3], [str(i), "%s:%d" % self.addrs[i], self.servers[i].view().role])
            self.assertTrue(line.endswith("  ready"), line)
        self.assertEqual(lines[4:], ["data directories: format 2 on 1, 2, 3", f"voters 1, 2, 3, as server {lead.id} has them, which leads"])
        code, out, _ = await self.cli("status", "--json", at=at)
        said = json.loads(out)
        self.assertEqual([s["id"] for s in said], [1, 2, 3])
        self.assertEqual([s["address"] for s in said], [list(self.addrs[i]) for i in (1, 2, 3)])
        self.assertEqual(said[lead.id - 1]["match"].keys(), {"1", "2", "3"} - {str(lead.id)})
        self.assertEqual({s["leader"] for s in said}, {lead.id})
        # From any one address, the leader's too.
        other = next(i for i in (1, 2, 3) if i != lead.id)
        lines = (await self.cli("status", at="%s:%d" % self.addrs[other]))[1].splitlines()
        self.assertEqual([x.split()[0] for x in lines[1:3]], [str(other), str(lead.id)])

    async def test_versions_that_differ_are_shown_and_are_no_fault(self) -> None:
        def says(**versions: Any) -> tuple[list[str], bool]:
            lines, well = _show([(("h", 1), self.said(id=int(i[1:]), role="leader" if i == "s1" else "follower", **({} if v is ... else {"version": v}))) for i, v in versions.items()])
            return [x for x in lines if "version" in x], well
        self.assertEqual(says(s1="0.2.0", s2="0.2.0"), ([], True))
        self.assertEqual(says(s1=..., s2=...), ([], True))
        self.assertEqual(says(s1="0.2.0", s2="0.1.0", s3="0.2.0"), (["versions differ: 0.2.0 on 1, 3; 0.1.0 on 2"], True))
        self.assertEqual(says(s1=..., s2="0.2.0"), (["versions differ: one too old to say on 1; 0.2.0 on 2"], True))
        lines, well = _show([(("h", 1), self.said(role="follower", version="0.1.0")), (("h", 2), self.said(id=2, role="follower"))])  # and with no leader
        self.assertEqual((lines[3:], well), (["versions differ: 0.1.0 on 1; one too old to say on 2", "no server says that it leads"], False))
        lead = await self.cluster(1)
        self.assertEqual(lead.status()["version"], __version__)
        for v, ok in (("0.1.0", True), (None, True), (1, False), (["0"], False)):
            with self.subTest(v):
                s = {**lead.status(), "version": v}
                if ok:
                    self.assertEqual(_sound(s), s)
                else:
                    with self.assertRaisesRegex(RaftError, "cannot be read: version$"):
                        _sound(s)

    async def test_the_formats_of_the_directories_are_shown(self) -> None:
        def says(*formats: Any) -> list[str]:
            lines, well = _show([(("h", 1), self.said(id=i, role="leader" if i == 1 else "follower", **({} if f is ... else {"format": f}))) for i, f in enumerate(formats, 1)])
            self.assertTrue(well)
            return [x for x in lines if "data" in x]
        self.assertEqual(says(4, 2, 4), ["data directories: format 2 on 2; format 4 on 1, 3"])
        self.assertEqual(says(..., 3, None), ["data directories: format 3 on 2"])
        self.assertEqual(says(..., ...), [])
        lead = await self.cluster(1)
        self.assertEqual(lead.status()["format"], 2)
        lead.storage._format = 4
        self.assertEqual(lead.status()["format"], 4)
        for f, ok in ((3, True), (None, True), ("3", False), (True, False)):
            with self.subTest(f):
                s = {**lead.status(), "format": f}
                if ok:
                    self.assertEqual(_sound(s), s)
                else:
                    with self.assertRaisesRegex(RaftError, "cannot be read: format$"):
                        _sound(s)

    async def test_a_server_that_is_down_is_named_and_makes_it_exit_1(self) -> None:
        lead = await self.cluster()
        dead = next(s for s in self.servers.values() if s is not lead)
        await dead.stop()
        await asyncio.sleep(2.1)
        code, out, _ = await self.cli("status")
        self.assertEqual(code, 1)
        self.assertRegex(out, r"\?  +127\.0\.0\.1:%d .*no status: .*[Cc]onnect" % self.addrs[dead.id][1])
        self.assertIn(f"server {lead.id} does not hear {dead.id}: 2 of 3 voters are there, and 2 are needed", out)
        code, out, _ = await self.cli("status", "--json")
        self.assertEqual(code, 1)
        self.assertIn('"error": ', out)

    def said(self, **kw: Any) -> dict[str, Any]:
        return {**LED, "term": 3, "voters": [1], **kw}

    def test_what_is_under_way_is_shown(self) -> None:
        at = ("h", 1)
        lines, well = _show([(at, self.said(cluster="orders", catching_up=2, match={"2": 4}, voters_committed=False, transferring_to=3)),
                             (at, self.said(id=2, role="follower")), (at, self.said(id=5, role="follower", ready=False, why=["knows no leader", "x"]))])
        self.assertFalse(well)
        self.assertTrue(lines[2].endswith("ready, being caught up"))
        self.assertTrue(lines[3].endswith("NOT READY: knows no leader; x, not a voter"))
        self.assertEqual(lines[4:], ["voters 1 (not committed yet), as server 1 has them, which leads cluster orders",
                                     "server 2 is being caught up: it holds 4 of 9 entries", "server 1 is handing over to server 3"])
        self.assertTrue(_show([(at, self.said())])[1])
        lines, well = _show([(at, self.said(voters=[1, 2, 3], silent={"2": 1.9}))])  # 3 was never heard
        self.assertFalse(well)
        self.assertIn("does not hear 3:", lines[-1])
        lines, well = _show([(at, self.said()), (at, self.said(id=2, term=4, voters=[2]))])  # one that does not know yet that it is deposed
        self.assertIn("as server 2 has them", lines[-1])
        lines, well = _show([(at, self.said(role="follower")), (at, TimeoutError())])
        self.assertEqual((lines[-1], well), ("no server says that it leads", False))
        self.assertIn("no status: TimeoutError", lines[-2])

    def test_two_that_lead_are_not_well(self) -> None:
        """One was cut off, or a backup was restored for each server: three clusters of one name, and status said that all was well."""
        at = ("h", 1)
        lines, well = _show([(at, self.said(voters=[1])), (at, self.said(id=2, voters=[2]))])
        self.assertFalse(well)
        self.assertIn("servers 1, 2 each say that they lead", lines)

    async def test_what_a_server_says_moves_no_cursor(self) -> None:
        async def status(self: Admin) -> Any:
            return [(("h", 1), RaftError("a\x1b[2Jb\nserver 9 leads"))]
        with mock.patch.object(Admin, "status", status):
            _, out, _ = await self.cli("status", at="h:1")
        self.assertIn("a\\x1b[2Jb\\nserver 9 leads", out)


class RightsTest(WithServers):
    async def test_only_the_admins_named_and_whatever_authorize_says(self) -> None:
        for n in ("ops", "app"):
            self.certs.sign(n, f"raft://client/{n}")
        self.elections = PATIENT
        lead = await self.cluster(admins=["ops"], authorize=lambda *_: True)
        self.log = keep(self)
        at = ",".join("%s:%d" % a for a in self.front.values())

        def files(n: str) -> list[str]:
            t = self.certs.tls(n)
            return ["--servers", at, "--cert", t.cert, "--key", t.key, "--ca", t.ca]

        to = next(i for i in self.servers if i != lead.id)
        for argv in (("remove", str(to)), ("transfer", str(to)), ("add", str(to))):
            code, _, err = await asyncio.to_thread(run, *argv, *files("app"))
            self.assertEqual((code, err), (1, "python -m raft_kv: not one of this server's admins\n"))
        code, out, _ = await asyncio.to_thread(run, "status", *files("app"))
        self.assertEqual((code, out.count("no status: not one of this server's admins")), (1, 3))
        self.assertEqual(lead.view().voters, (1, 2, 3))
        self.assertEqual((await asyncio.to_thread(run, "transfer", str(to), *files("ops")))[:2], (0, f"server {to} leads\n"))
        self.assertEqual([r["client"] for r in self.log.all if r["event"] == "admin"], ["ops"])
        code, out, _ = await asyncio.to_thread(run, "status", "--servers", at)  # no certificate
        self.assertEqual((code, out.count("no status")), (1, 3))

    async def test_nobody_unless_the_server_says_so(self) -> None:
        await self.cluster(1, authorize=lambda *_: True)
        self.certs.sign("ops", "raft://client/ops")
        async with Admin(list(self.front.values()), tls=self.certs.tls("ops")) as a:
            with self.assertRaises(Forbidden):
                await a.remove(1)

    async def test_an_admin_finds_the_leader_on_the_clients_port(self) -> None:
        self.certs.sign("ops", "raft://client/ops")
        self.elections = PATIENT
        await self.cluster(admins=["ops"])

        def leads() -> set[Any]:
            return {s.view().leader_id for s in self.servers.values()}
        await until(lambda: len(leads()) == 1 and None not in leads(), 20)  # whoever it is: the first may have lost its office since
        lead, = leads()
        other = next(i for i in self.servers if i != lead)
        async with Admin([self.front[other]], tls=self.certs.tls("ops")) as a:
            self.assertEqual([at for at, _ in await a.status()], [self.front[other], self.front[lead]])

    def test_admins_that_make_no_sense_are_refused(self) -> None:
        def make(admins: Any, tls: Any = None) -> Server:
            return Server(1, {1: ("127.0.0.1", 1)}, "/nonexistent/x", Store(), tls=tls, admins=admins)
        with self.assertRaisesRegex(ValueError, "a list of clients' names, or 'anyone', not 'ops'"):
            make("ops")
        with self.assertRaisesRegex(ValueError, "admins needs tls"):
            make(["ops"])
        for bad in ("a b", "", 3):
            with self.assertRaisesRegex(ValueError, "is not a client's name"):
                make([bad], self.certs.tls("server/1"))


class WireTest(PlainServers):
    async def test_requests_that_make_no_sense(self) -> None:
        lead = await self.cluster(1)
        for req in ({"do": "status", "server": 1}, {"do": "add"}, {"do": "add", "server": "1"}, {"do": "add", "server": True}, {"do": "stop", "server": 1},
                    {}, {"do": ["status"]}, {"do": "status", "more": 1}):
            with self.subTest(req=req):
                resp = await lead._client_request({"id": 1, "op": "admin", **req}, lambda n: None)
                self.assertEqual(resp["error"], "BadRequest", resp)
        self.assertEqual((await lead._client_request({"id": 1, "op": "admin", "do": "status"}, lambda n: None))["ok"]["id"], 1)
        async with Client(list(self.addrs.values())) as c:  # commands and queries as before
            await c.call({"k": "a", "v": 5})
            self.assertEqual(await c.query("a"), 5)

    async def test_one_that_stopped_has_no_status(self) -> None:
        lead = await self.cluster(1)
        await lead.stop()
        with self.assertRaises(ServerStopped):
            await lead._admin(None, "status", None, 1)


LED: dict[str, Any] = {"id": 1, "role": "leader", "term": 2, "leader": 1, "leader_address": None, "last_log": 9, "commit": 9, "applied": 9, "snapshot": 0,
                       "ready": True, "why": [], "voters": [1, 2, 3], "voters_committed": True, "settled": True, "cluster": None, "catching_up": None,
                       "transferring_to": None, "silent": {}, "match": {}}
NEXT = {**LED, "id": 2, "leader": 2, "term": 3}
NONE = {**LED, "role": "follower", "leader": None}
TWO = {**LED, "voters": [1, 2]}


class FakeTest(unittest.IsolatedAsyncioTestCase):
    """The client against servers that answer as a test says."""

    async def serve(self, answer: Any) -> tuple[str, int]:
        async def on(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            with contextlib.suppress(OSError):
                await read_frame(r, 1 << 20)
                while (req := await read_frame(r, 1 << 20)) is not None:
                    got = answer(req)
                    if got is None:
                        break
                    if got != "wait":
                        w.write(encode({"id": req["id"], **got}))
            w.close()
        s = await asyncio.start_server(on, "127.0.0.1", 0)
        self.addCleanup(s.close)
        return ("127.0.0.1", s.sockets[0].getsockname()[1])

    async def change(self, statuses: list[Any], answer: Any, do: str = "remove", timeout: float = 5.0, grace: float = 0.05,
                     ) -> tuple[int, Optional[BaseException]]:
        """Run a change of server 3; statuses are given in turn, the last for good. How often it was asked for, and what came of it."""
        asked, left = 0, list(statuses)
        answers = answer if type(answer) is list else [answer]

        def on(req: Any) -> Any:
            nonlocal asked
            if req["do"] == "status":
                s = left.pop(0) if len(left) > 1 else left[0]
                return s if "error" in s else {"ok": s}
            self.assertEqual((req["do"], req["server"]), (do, 3))
            asked += 1
            return answers[min(asked, len(answers)) - 1]
        at = await self.serve(on)
        with mock.patch.multiple(admin, LOOK=0.01, ASK=0.1, GRACE=grace):
            async with Admin([at]) as a:
                try:
                    await getattr(a, do)(3, timeout)
                except RaftError as e:
                    return asked, e
        return asked, None

    async def test_a_change_whose_answer_never_came_is_looked_for_and_not_asked_for_again(self) -> None:
        for answer in (None, "wait", *({"error": k, "message": "x"} for k in ("OutcomeUnknown", "ProposalLost", "ServerStopped"))):
            with self.subTest(answer=answer):
                self.assertEqual(await self.change([LED, {**TWO, "voters_committed": False}, TWO], answer), (1, None))
                asked, e = await self.change([LED, {**TWO, "voters_committed": False}], answer, timeout=0.5)
                self.assertIsInstance(e, OutcomeUnknown)  # begun, and not committed
                asked, e = await self.change([LED], answer)
                self.assertEqual(asked, 1)
                self.assertIsInstance(e, ChangeRefused)
                self.assertIn("server 3 is still a voter", str(e))

    async def test_what_is_on_its_way_may_be_made_yet(self) -> None:
        made = 0.0

        def on(req: Any) -> Any:
            nonlocal made
            if req["do"] == "status":
                return {"ok": TWO if made and time.monotonic() > made + 0.3 else LED}  # taken by the server only then
            made = time.monotonic()
            return None
        with mock.patch.multiple(admin, LOOK=0.01, ASK=0.3, GRACE=0.3):
            async with Admin([await self.serve(on)]) as a:
                await a.remove(3)

    async def test_a_new_leader_knows_what_was_lost_once_it_has_committed(self) -> None:
        for do, answer in (("remove", None), ("add", {"ok": None}), ("transfer", {"ok": None})):
            with self.subTest(do=do):
                old, still, made = (TWO, {**NEXT, "voters": [1, 2]}, NEXT) if do == "add" else (LED, NEXT, {**NEXT, "voters": [1, 2]})
                _, e = await self.change([old, {**still, "settled": False}], answer, do, 0.5)
                self.assertIsInstance(e, OutcomeUnknown)
                _, e = await self.change([old, {**still, "settled": False}, still], answer, do, grace=9)  # with no wait for the old one's
                self.assertIsInstance(e, ChangeRefused)
                if do != "transfer":
                    self.assertEqual(await self.change([old, {**still, "settled": False}, made], answer, do), (1, None))

    async def test_a_deposed_leader_that_does_not_know_it_is_not_believed(self) -> None:
        with mock.patch.multiple(admin, LOOK=0.01, ASK=0.1, GRACE=0.0):
            _, e = await self.change([LED, {**LED, "term": 1}], None, timeout=0.5)
            self.assertIsInstance(e, OutcomeUnknown)

    async def test_no_leader_for_a_while_and_servers_that_cannot_be_asked(self) -> None:
        for no in ({"error": "Forbidden", "message": "no"}, {"error": "BadRequest", "message": "unknown or malformed request 'admin'"}):
            for do, answer in (("remove", None), ("transfer", {"ok": None})):
                with self.subTest(no=no, do=do):
                    done = TWO if do == "remove" else {**LED, "id": 3, "leader": 3, "term": 3}
                    self.assertEqual(await self.change([LED, no, NONE, no, done], answer, do), (1, None))
                    asked, e = await self.change([LED, no], answer, do, 0.4)
                    self.assertIsInstance(e, OutcomeUnknown)
            asked, e = await self.change([no], None, "add")
            self.assertEqual((asked, type(e).__name__), (0, no["error"]))
            self.assertEqual(str(e), "no" if no["message"] == "no" else "it runs a version that cannot be administered from outside")
        self.assertEqual(await self.change([NONE, NONE, LED], {"ok": None}), (1, None))
        # The new leader is an older server, which says nothing: its follower does.
        self.assertEqual(await self.change([LED, {**NONE, "leader": 3, "term": 3}], {"ok": None}, "transfer"), (1, None))
        _, e = await self.change([LED, {**NONE, "leader": 3, "term": 2}], {"ok": None}, "transfer", 0.3)
        self.assertIsInstance(e, OutcomeUnknown)

    async def test_an_answer_that_nothing_was_done_is_asked_for_again(self) -> None:
        for kind in ("NotLeader", "OverRate"):
            self.assertEqual(await self.change([LED], [{"error": kind, "message": "x"}, {"ok": None}]), (2, None))

    async def test_a_leader_that_cannot_be_reached_was_not_asked(self) -> None:
        real, tried = Admin._ask, []

        async def ask(self: Admin, at: Any, req: Any, timeout: float) -> Any:
            if req["do"] != "status":
                tried.append(timeout)
                if len(tried) == 1:
                    raise ConnectionRefusedError("refused")
            return await real(self, at, req, timeout)

        with mock.patch.object(Admin, "_ask", ask):
            self.assertEqual(await self.change([LED], {"ok": None}), (1, None))
        self.assertEqual(len(tried), 2)
        with mock.patch.object(Admin, "_ask", side_effect=[LED, ConnectionRefusedError("refused")]):
            async with Admin([("h", 1)]) as a:
                with self.assertRaisesRegex(ChangeRefused, "not asked for within 0.1 s: h:1: refused"):
                    await a.remove(3, 0.1)

    async def test_not_done_in_time(self) -> None:
        asked, e = await self.change([{**TWO, "catching_up": 3}], {"ok": None}, "add", 0.5)
        self.assertIsInstance(e, OutcomeUnknown)
        self.assertIn("it may still be: server 1 leads, with voters [1, 2]", str(e))
        asked, e = await self.change([NONE], {"ok": None}, "add", 0.3)
        self.assertEqual(asked, 0)
        self.assertIsInstance(e, ChangeRefused)
        self.assertIn("not asked for within 0.3 s: no server says that it leads", str(e))
        _, e = await self.change([{**NONE, "leader": 3}], {"ok": None}, "add", 0.3)
        self.assertIn("server 3 is said to lead, and says nothing of it (see status)", str(e))
        asked, e = await self.change([TWO], {"error": "NotLeader", "message": "x"}, "add", 0.3)
        self.assertIn("server 1: not the leader", str(e))
        async with Admin([("127.0.0.1", free_ports(1)[0])]) as a:
            with self.assertRaisesRegex(ChangeRefused, r"no server has a status to give \(127.0.0.1:\d+: .*[Cc]onnect"):
                await a.remove(3, 0.3)

    async def test_the_time_given_is_kept(self) -> None:
        silent, asked, given = await self.serve(lambda req: "wait"), [], []

        def on(req: Any) -> Any:
            given.append(req["timeout"])
            if req["do"] != "status":
                asked.append(req)
            return {"ok": LED}
        leads = await self.serve(on)
        async with Admin([silent, leads]) as a:
            t = time.monotonic()
            with self.assertRaises(ChangeRefused):
                await a.remove(3, 0.4)
            self.assertLess(time.monotonic() - t, 1.5)
        self.assertEqual(asked, [])  # not after its time
        self.assertLessEqual(max(given), 0.4)
        given.clear()
        with mock.patch.multiple(admin, ANSWER=0.1, ASK=0.3):
            async with Admin([silent, leads]) as a:
                await a.remove(3, 5)
        self.assertEqual(given, [0.1, 0.3])

    async def test_a_transfer_waits_and_one_not_taken_may_be_yet(self) -> None:
        going = {**LED, "transferring_to": 3}
        self.assertEqual(await self.change([LED, going, NONE, {**LED, "id": 3, "leader": 3, "term": 3}], {"ok": None}, "transfer"), (1, None))
        _, e = await self.change([LED, going, LED], {"ok": None}, "transfer")
        self.assertIsInstance(e, OutcomeUnknown)
        self.assertIn("server 3 did not take over in time. It still may", str(e))

    async def test_an_addition_is_done_once_committed(self) -> None:
        placed = {**LED, "voters_committed": False}
        self.assertEqual(await self.change([TWO, {**TWO, "catching_up": 3}, placed, placed, LED], {"ok": None}, "add"), (1, None))
        _, e = await self.change([TWO, placed], {"ok": None}, "add", 0.3)
        self.assertIsInstance(e, OutcomeUnknown)
        _, e = await self.change([TWO, {**TWO, "catching_up": 3}, TWO], {"ok": None}, "add")
        self.assertIsInstance(e, ChangeRefused)

    async def test_the_leader_of_the_latest_term_is_asked(self) -> None:
        asked = []

        def leads(s: Any) -> Any:
            def on(req: Any) -> Any:
                if req["do"] != "status":
                    asked.append(s["id"])
                return {"ok": s if req["do"] == "status" else None}
            return on
        old, new = await self.serve(leads(LED)), await self.serve(leads(NEXT))
        refuses = await self.serve(lambda req: {"error": "Forbidden", "message": "no"})
        async with Admin([refuses, old, new]) as a:
            await a.remove(3)
        self.assertEqual(asked, [2])
        looks = iter([NONE, NONE])
        late = await self.serve(lambda req: {"ok": None if req["do"] != "status" else next(looks, LED)})
        async with Admin([refuses, late]) as a:  # one that refuses is no reason to stop while another may have a leader to name
            await a.remove(3)
        follows = await self.serve(leads({**NONE, "id": 4, "leader": 2, "leader_address": list(new)}))
        async with Admin([follows, follows]) as a:
            self.assertEqual([at for at, _ in await a.status()], [follows, new])
        async with Admin([follows, ("localhost", new[1])]) as a:  # not twice, however its address is written
            self.assertEqual(len(await a.status()), 2)

    async def test_a_status_that_cannot_be_read_is_an_error_of_its_own(self) -> None:
        ok = await self.serve(lambda req: {"ok": {**LED, "more": 1}})
        bad: list[Any] = [None, 3, [], {}, *({k: v for k, v in LED.items() if k != gone} for gone in LED)]
        wrong: dict[str, list[Any]] = {"id": ["1", True], "term": [None, 1.5], "voters": [None, ["1"], {}], "why": [None, [1]], "silent": [None, {"2": "x"}], "match": [None, {"2": None}],
                      "role": [None], "cluster": [3], "ready": [1], "leader_address": [5, ["h"], ["h", 99999999], ["h", -1], ["h", 0], [1, 1]], "catching_up": ["x"]}
        for k, vs in wrong.items():
            bad += [{**LED, k: v} for v in vs]
        for s in bad:
            with self.subTest(status=s):
                async with Admin([await self.serve(lambda req: {"ok": s}), ok]) as a:
                    (_, one), (_, two) = await a.status()
                self.assertIsInstance(one, RaftError)
                self.assertIsInstance(two, dict)
        odd: list[Any] = [[], {}, None, 3]
        for e in odd:
            async with Admin([await self.serve(lambda req: {"error": e})]) as a:
                self.assertIs(type((await a.status())[0][1]), RaftError)

    async def test_a_server_that_says_nothing_holds_it_up_no_longer_than_a_while(self) -> None:
        silent = await self.serve(lambda req: "wait")
        with mock.patch.object(admin, "ANSWER", 0.1):
            async with Admin([silent]) as a:
                t = time.monotonic()
                self.assertIsInstance((await a.status())[0][1], OutcomeUnknown)
                self.assertLess(time.monotonic() - t, 2)
                self.assertTrue(a._conns[silent].closed)

                async def never(*_: Any) -> Any:
                    await asyncio.sleep(9)

                with mock.patch("asyncio.open_connection", never):
                    self.assertIn("no connection within 0.1 s", str((await a.status())[0][1]))
                for e in (TimeoutError(), ConnectionRefusedError("x")):
                    with mock.patch.object(_Conn, "open", side_effect=e), mock.patch.object(_Conn, "close") as close:
                        await a.status()
                        self.assertEqual(close.await_count, 2)  # the old one, and the one that could not be made

    def test_it_needs_an_address(self) -> None:
        with self.assertRaises(ValueError):
            Admin([])


class ArgumentsTest(unittest.TestCase):
    def test_addresses(self) -> None:
        self.assertEqual(_servers("a:1, [::1]:65535,b.c:7"), [("a", 1), ("::1", 65535), ("b.c", 7)])
        for bad in ("a", ":1", "a:", "a:0", "a:65536", "a:x", "a:1,", "a:\u0661", ""):
            with self.subTest(bad=bad), self.assertRaises(argparse.ArgumentTypeError):
                _servers(bad)

    def test_bad_arguments_exit_2(self) -> None:
        for argv, says in ((("status",), "--servers"), (("add", "--servers", "a:1"), "required: id"), (("add", "-1", "--servers", "a:1"), "id must be 0 or more"),
                           (("status", "--servers", "a"), "'a' is not HOST:PORT"), (("status", "--servers", "a:1", "--cert", "x"), "go together"),
                           (("remove", "1", "--servers", "a:1", "--timeout", "0"), "invalid _seconds value"), (("remove", "1", "--servers", "a:1", "--timeout", "nan"), "--timeout")):
            with self.subTest(argv=argv):
                code, out, err = run(*argv)
                self.assertEqual((code, out), (2, ""))
                self.assertIn(says, err)

    def test_exit_codes(self) -> None:
        for e, code in ((OutcomeUnknown("a\x1bb"), 3), (ChangeRefused("a\x1bb"), 1), (Forbidden("a\x1bb"), 1)):
            with mock.patch.object(Admin, "remove", side_effect=e):
                self.assertEqual(run("remove", "1", "--servers", "a:1"), (code, "", "python -m raft_kv: a\\x1bb\n"))
        with mock.patch.object(Admin, "remove", side_effect=KeyboardInterrupt):
            try:
                code, out, err = run("remove", "1", "--servers", "a:1")
            except KeyboardInterrupt:
                self.fail("not taken")
        self.assertEqual((code, out), (130, ""))
        self.assertIn("may still be made", err)
        with mock.patch.object(Admin, "add") as add:
            self.assertEqual(run("add", "4", "--servers", "a:1", "--timeout", "7")[0], 0)
            run("add", "4", "--servers", "a:1")
        self.assertEqual([c.args for c in add.await_args_list], [(4, 7.0, None, None), (4, 60.0, None, None)])
        for do in ("remove", "transfer"):
            with mock.patch.object(Admin, do) as asked:
                self.assertEqual(run(do, "4", "--servers", "a:1", "--timeout", "7")[0], 0)
            self.assertEqual([c.args for c in asked.await_args_list], [(4, 7.0)])
        code, _, err = run("status", "--servers", "a:1", "--cert", "/nonexistent", "--key", "/nonexistent", "--ca", "/nonexistent")
        self.assertEqual(code, 1)
        self.assertTrue(err.startswith("python -m raft_kv: "), err)

    def test_as_a_program(self) -> None:
        port = free_ports(1)[0]
        p = subprocess.run([sys.executable, "-m", "raft_kv", "status", "--servers", f"127.0.0.1:{port}"], cwd=PY, capture_output=True, text=True, timeout=30)
        self.assertEqual((p.returncode, p.stderr), (1, ""))
        self.assertIn("no server says that it leads", p.stdout)
