"""THREAT_MODEL.md: that each defence it claims has a test, and those tests of attacks that no other file has."""

import asyncio
import importlib
import os
import re
import shutil
import ssl
import stat
import tempfile
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv.admin import Admin
from raft_kv.client import Client
from raft_kv.errors import ChangeRefused, CommandFailed, QueryFailed, SnapshotFailed
from raft_kv.server import Server
from raft_kv.tls import TLS
from raft_kv.transport import TLS_VERSION, encode

from .cluster import PYTHON_DIR
from .dirs import ready
from .test_events import keep
from .test_tls import Store, WithServers
from .test_transport import free_ports, until

PAGE = os.path.join(PYTHON_DIR, "THREAT_MODEL.md")


class PageTest(unittest.TestCase):
    @unittest.skipUnless(os.path.exists(PAGE), "the page is not beside the tests: they run against an installed package")
    def test_each_defence_names_a_test(self) -> None:
        with open(PAGE, encoding="utf-8") as f:
            text = f.read()
        defended = text.partition("\n## Defended against\n")[2].partition("\n## ")[0]
        rows = [x for x in defended.splitlines() if x.startswith("| ") and not re.match(r"\| (They try|It tries) \|", x)]
        self.assertGreater(len(rows), 10)
        name = r"`(test_\w+)\.(\w+)\.(test_\w+)`"
        for row in rows:
            self.assertRegex(row.rsplit(" | ", 1)[1], name, row)
        named = set(re.findall(name, text))
        self.assertEqual(len(re.findall(r"`test_", text)), len(re.findall(name, text)))
        for module, cls, test in named:
            self.assertTrue(callable(getattr(getattr(importlib.import_module(f"tests.{module}"), cls), test)), test)


class Wire:
    """What stands between a client and a server, and passes all on. It keeps it, and spoils a byte of what goes one way if told to."""

    def __init__(self, to: tuple[str, int]) -> None:
        self.to = to
        self.at = ("127.0.0.1", free_ports(1)[0])
        self.passed: dict[str, list[bytearray]] = {"to": [], "from": []}
        self.spoil: Optional[str] = None
        self.spoiled = 0
        self.tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self.server = await asyncio.start_server(self._pass, *self.at)

    def close(self) -> None:
        self.server.close()
        for t in self.tasks:
            t.cancel()

    async def _pass(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)
        up_r, up_w = await asyncio.open_connection(*self.to)

        async def copy(way: str, a: asyncio.StreamReader, b: asyncio.StreamWriter) -> None:
            kept = bytearray()
            self.passed[way].append(kept)
            try:
                while data := await a.read(65536):
                    kept += data
                    if self.spoil == way:
                        self.spoil, self.spoiled = None, self.spoiled + 1
                        data = data[:-1] + bytes([data[-1] ^ 1])
                    b.write(data)
            except OSError:
                pass
            finally:
                b.close()

        try:
            await asyncio.gather(copy("to", r, up_w), copy("from", up_r, w))
        finally:
            w.close()
            up_w.close()


class NetworkTest(WithServers):
    async def test_what_passes_cannot_be_read_repeated_or_changed(self) -> None:
        lead = await self.cluster(1)
        store: Any = lead.state_machine
        applied: list[Any] = []
        real = store.apply

        def apply(command: Any) -> Any:
            applied.append(command["v"])
            return real(command)

        store.apply = apply
        wire = Wire(self.front[1])
        await wire.start()
        self.addCleanup(wire.close)
        c = Client([wire.at], tls=self.certs.tls("client/billing"))
        self.addAsyncCleanup(c.close)
        await c.call({"k": "a-secret-key", "v": "a-secret-value"}, timeout=10)
        self.assertEqual(await c.query("a-secret-key", timeout=10), "a-secret-value")

        # Read: neither what was asked, nor the answer, nor who asked.
        for way in ("to", "from"):
            seen = b"".join(map(bytes, wire.passed[way]))
            self.assertGreater(len(seen), 500)
            for said in (b"a-secret", b"billing", b"command"):
                self.assertNotIn(said, seen)

        # Repeated: all that the client sent, by somebody else.
        before = lead.view().last_log_index
        r, w = await asyncio.open_connection(*self.front[1])
        self.addCleanup(w.close)
        w.write(bytes(wire.passed["to"][0]))
        async with asyncio.timeout(10):
            while await r.read(65536):
                pass
        self.assertEqual((lead.view().last_log_index, applied), (before, ["a-secret-value"]))

        # Changed, either way: the client's call is done all the same, once.
        for n, way in enumerate(("to", "from"), 1):
            wire.spoil = way
            await c.call({"k": way, "v": n}, timeout=10)
            self.assertEqual(wire.spoiled, n)
            self.assertEqual(len(wire.passed["to"]), n + 1)  # over another connection
        self.assertEqual(applied, ["a-secret-value", 1, 2])

    async def test_no_older_tls_is_taken(self) -> None:
        await self.cluster(1)
        mine = self.certs.tls("client/billing")
        for version, taken in ((ssl.TLSVersion.TLSv1_2, False), (ssl.TLSVersion.TLSv1_3, True)):
            c = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            c.check_hostname = False
            c.load_cert_chain(mine.cert, mine.key)
            c.load_verify_locations(mine.ca)
            c.maximum_version = version
            for port in (self.front[1], self.peers[1]):
                with self.subTest(version=version, port=port):
                    if taken:
                        _, w = await asyncio.open_connection(*port, ssl=c)
                        w.transport.abort()
                    else:
                        with self.assertRaisesRegex(ssl.SSLError, "(?i)protocol.version"):  # and not for want of a common cipher
                            await asyncio.open_connection(*port, ssl=c)

    async def test_an_expired_certificate_opens_nothing(self) -> None:
        await self.cluster(1)
        for who in ("client/old", "server/1"):
            cert, key = self.certs.sign("expired-" + who.replace("/", "-"), f"raft://{who}", over=True)
            old = TLS(cert=cert, key=key, ca=self.certs.path("ca.pem"))
            for port in (self.front[1], self.peers[1]):
                self.assertEqual(await self.refused(port, old), b"")
        self.assertIn(b'"ok"', await self.refused(self.front[1], self.certs.tls("client/billing")))


class StateTest(WithServers):
    """A client's commands can bring a state machine that does not check them to what JSON has no words for. Every server
    stopped at its next snapshot, and again after each restart (DECISIONS.md, "A threat model")."""

    class Sum(Store):
        """As an application might be written that never thought of it: adds up what clients send."""

        def __init__(self) -> None:
            super().__init__()
            self.n: Any = 0
            self.asked = 0

        def apply(self, c: Any) -> Any:
            if "add" in c:
                self.n += c["add"]
            elif "set" in c:
                self.n = c["set"]
            elif "times" in c:  # checks first, and refuses by raising, as it should
                n = c["times"] * 10
                raise ValueError("too much", n)
            elif "next" in c:
                next(iter(()))
            return None

        def snapshot(self) -> Any:
            self.asked += 1
            return {"n": self.n}

        def restore(self, data: Any) -> None:
            self.n = data["n"]

        def query(self, q: Any) -> Any:
            return repr(self.n)[:20] if type(self.n) is not int else self.n.bit_length()

    def make(self, i: int, tls: Optional[TLS] = None, client_port: bool = True, **kw: Any) -> Server:
        s = super().make(i, tls, client_port, **{"snapshot_expansion": None, **kw})  # a snapshot every 32 entries
        s.sessions.app = self.Sum()
        s.state_machine = s.sessions.app
        return s

    def sums(self) -> "list[StateTest.Sum]":
        return [s.sessions.app for s in self.servers.values()]  # type: ignore[misc]

    async def many(self, c: Client, n: int = 40) -> None:
        for _ in range(n):
            await c.call({"add": 0}, timeout=10)

    async def level(self) -> None:
        await until(lambda: len({s.view().last_applied for s in self.servers.values()}) == 1)

    async def test_a_state_that_cannot_be_written_stops_nobody(self) -> None:
        for bad in (1e308, 9 * 10**4299):
            with self.subTest(kind=type(bad).__name__):
                log = keep(self)
                await self.cluster(3)
                c = self.client()
                for _ in range(2):  # each is a number that JSON can write, and their sum is not
                    await c.call({"add": bad}, timeout=10)
                await self.many(c, 80)  # past two thresholds
                await self.level()
                for i, s in self.servers.items():
                    self.assertTrue(s.failure is None and s.running and s.health().ready, s.failure)
                    self.assertEqual(s.view().snapshot_index, 0)
                    self.assertRegex(str(s.snapshot_failure), "^ValueError: ")
                    said = log.of("snapshot_failed", server=i)
                    self.assertEqual([r["level"] for r in said], ["ERROR"])  # once, not for each entry
                    self.assertEqual(said[0]["why"], s.snapshot_failure)
                    self.assertIn("raft_snapshot_failing", s.metrics_text())
                self.assertEqual([x.asked for x in self.sums()], [1, 1, 1])  # nor tried for each

                # Started again, all of them: it is in the log, and is applied anew.
                at = self.servers[1].view().last_applied
                for i in list(self.servers):
                    await self.servers.pop(i).stop()
                for i in (1, 2, 3):
                    await self.make(i).start()
                await c.call({"add": 0}, timeout=20)
                await until(lambda: all(s.view().last_applied > at and s.snapshot_failure for s in self.servers.values()), 20)
                await self.many(c)
                self.assertTrue(all(s.running for s in self.servers.values()))

                # Put right by a command, and asked for: a snapshot is taken, and it is what a restart reads.
                await c.call({"set": 5}, timeout=10)
                await self.level()
                for i, s in self.servers.items():
                    self.assertEqual(await s.take_snapshot(), s.view().last_applied)
                    self.assertEqual((s.snapshot_failure, s.view().snapshot_index), (None, s.view().last_applied))
                    self.assertRegex(s.metrics_text(), r"(?m)^raft_snapshot_failing(\{.*\})? 0$")
                    await s.stop()
                    self.assertEqual(s.storage.checkpoints, 1)
                self.servers.clear()
                shutil.rmtree(self.root)

    async def test_it_is_tried_again_after_a_while(self) -> None:
        lead = await self.cluster(1)
        app = self.sums()[0]
        await lead.propose({"set": 1e308})
        await lead.propose({"add": 1e308})
        for _ in range(40):
            await lead.propose({"add": 0})
        self.assertEqual(app.asked, 1)
        await lead.propose({"set": 1})
        self.assertIsNotNone(lead.snapshot_failure)
        lead._snapshot_again = lead.now()  # its minute is over
        await lead.propose({"add": 0})
        await until(lambda: lead.view().snapshot_index > 0)
        self.assertEqual((app.asked, lead.snapshot_failure), (2, None))
        for _ in range(40):  # and from then on as ever
            await lead.propose({"add": 0})
        self.assertEqual(app.asked, 3)

    async def test_one_that_is_asked_for_is_refused_and_says_why(self) -> None:
        lead = await self.cluster(1)
        app = self.sums()[0]

        def fails() -> Any:
            app.asked += 1
            if app.asked > 2:
                raise ValueError(10**5000)
            raise OSError("no \ud800 today" + "." * 400)

        with mock.patch.object(app, "snapshot", fails):
            for n in (1, 2):  # each time that it is asked, whenever the last was
                with self.assertRaisesRegex(ChangeRefused, r"^server 1 took no snapshot: OSError: no \\ud800 today\.+$") as e:
                    await lead.take_snapshot()
                self.assertLess(len(str(e.exception)), 350)
                self.assertEqual(app.asked, n)
            with self.assertRaisesRegex(SnapshotFailed, "^server 1 took no snapshot: ValueError, whose text cannot be made$"):
                await lead.take_snapshot()
            self.assertEqual((lead.view().snapshot_index, lead.running), (0, True))
            await lead.propose({"add": 1})  # the log is as it was, and goes on
        self.assertEqual(await lead.take_snapshot(), lead.view().last_applied)
        self.assertEqual(await lead.take_snapshot(), lead.view().last_applied)  # nothing new: no refusal

    async def test_a_refusal_that_cannot_be_shown_stops_nobody(self) -> None:
        """str() of an exception raises if there is an integer of over 4,300 digits in it. The command is in the log, so all servers
        stopped, and again after each restart."""
        await self.cluster(3)
        c = self.client()
        with self.assertRaisesRegex(CommandFailed, "^ValueError, whose text cannot be made$"):
            await c.call({"times": 10**4299}, timeout=10)
        await c.call({"add": 1}, timeout=10)
        await self.level()
        self.assertEqual([(s.failure, s.running) for s in self.servers.values()], [(None, True)] * 3)
        for i in list(self.servers):
            await self.servers.pop(i).stop()
        for i in (1, 2, 3):
            await self.make(i).start()
        await c.call({"add": 1}, timeout=20)
        await self.level()
        self.assertEqual([x.n for x in self.sums()], [2, 2, 2])

    async def test_a_query_that_fails_and_cannot_be_shown(self) -> None:
        lead = await self.cluster(1)
        with mock.patch.object(self.sums()[0], "query", side_effect=ValueError(10**5000)):
            with self.assertRaisesRegex(QueryFailed, "^ValueError, whose text cannot be made$"):
                await self.client().query("n", timeout=10)
        self.assertIsNone(lead.failure)

    async def test_a_tick_does_not_try_before_its_time(self) -> None:
        lead = await self.cluster(1)
        with mock.patch.object(self.sums()[0], "snapshot", side_effect=OSError("no")) as asked:
            with self.assertRaises(SnapshotFailed):
                await lead.take_snapshot()
            await asyncio.sleep(1.2)  # two ticks
            self.assertEqual(asked.call_count, 1)

    async def test_a_command_in_process_that_raises_stop_iteration(self) -> None:
        lead = await self.cluster(1)
        with self.assertRaisesRegex(CommandFailed, "^StopIteration: $"):
            await lead.propose({"next": 1})
        with self.assertRaisesRegex(ValueError, "too much"):  # any other is raised as it is
            await lead.propose({"times": 1})
        self.assertIsNone(lead.failure)

    async def test_it_is_tried_again_though_nothing_is_applied(self) -> None:
        with mock.patch("raft_kv.server.SNAPSHOT_AGAIN", 0.5):
            lead = await self.cluster(1)
            app = self.sums()[0]
            await lead.propose({"set": 1e308})
            await lead.propose({"add": 1e308})
            with self.assertRaises(SnapshotFailed):
                await lead.take_snapshot()
            await until(lambda: app.asked >= 3)
            self.assertEqual(lead.view().snapshot_index, 0)
            await lead.propose({"set": 1})
            await until(lambda: lead.snapshot_failure is None)
            self.assertEqual(lead.view().snapshot_index, lead.view().last_applied)
            asked = app.asked
            await asyncio.sleep(1.2)
            self.assertEqual(app.asked, asked)  # no more, now that there is one

    async def test_with_snapshots_off_it_is_not_tried_by_itself(self) -> None:
        with mock.patch("raft_kv.server.SNAPSHOT_AGAIN", 0.1):
            lead = await self.cluster(1)
            lead.min_snapshot_threshold = lead.config.snapshot_threshold = 0  # as RaftConfig(snapshot_threshold=0) has it
            app = self.sums()[0]
            with mock.patch.object(app, "restore"), mock.patch.object(app, "snapshot", side_effect=OSError("no")) as asked:
                with self.assertRaises(SnapshotFailed):
                    await lead.take_snapshot()
                await asyncio.sleep(1.2)
                self.assertEqual(asked.call_count, 1)

    async def test_an_administrator_is_told_at_once(self) -> None:
        await self.cluster(1, admins=["ops"])
        app = self.sums()[0]
        a = Admin(list(self.front.values()), tls=self.certs.tls("client/ops"))
        self.addAsyncCleanup(a.close)
        with mock.patch.object(app, "snapshot", side_effect=OSError("no")) as asked:
            async with asyncio.timeout(20):
                with self.assertRaisesRegex(SnapshotFailed, "^server 1 took no snapshot: OSError: no$"):
                    await a.snapshot(1, timeout=60)
            self.assertEqual(asked.call_count, 1)

    async def test_after_one_asked_for_it_waits_again(self) -> None:
        lead = await self.cluster(1)
        app = self.sums()[0]
        await lead.propose({"set": 1e308})
        await lead.propose({"add": 1e308})
        with self.assertRaises(ChangeRefused):
            await lead.take_snapshot()
        for _ in range(40):
            await lead.propose({"add": 0})
        self.assertEqual(app.asked, 1)


class RemovedServerTest(WithServers):
    async def test_its_certificate_is_good_until_revoked(self) -> None:
        """No defence: it is why the guide has whoever removes a server revoke it."""
        revoked = self.file("revoked-server", "")
        ports = free_ports(6)
        self.peers = {i: ("127.0.0.1", ports[i - 1]) for i in (1, 2, 3)}
        self.front = {i: ("127.0.0.1", ports[i + 2]) for i in (1, 2, 3)}
        for i in (1, 2, 3):
            await self.make(i, tls=self.certs.tls(f"server/{i}", revoked=revoked)).start()
        await until(lambda: any(s.view().role == "leader" for s in self.servers.values()), 20)
        lead = next(s for s in self.servers.values() if s.view().role == "leader")
        await lead.propose({"k": "a", "v": 1}, timeout=10)
        gone = next(i for i in self.servers if i != lead.id)
        await lead.remove_server(gone)
        await self.servers.pop(gone).stop()
        at = next(s for s in self.servers.values() if s is not lead)
        await until(lambda: gone not in at.view().voters)

        async def lead_it(boot: int) -> bytes:
            v = at.view()
            c = await self.dial(self.peers[at.id], self.certs.tls(f"server/{gone}"), encode({"raft": TLS_VERSION, "from": gone, "boot": boot}))
            c.w.write(encode({"type": "AppendEntries", "term": v.term + 50, "leaderId": gone, "prevLogIndex": v.last_log_index, "prevLogTerm": at.node._log[-1]["term"],  # type: ignore[union-attr]
                              "entries": [{"term": v.term + 50, "command": {"command": {"k": "forged", "v": boot}}}], "leaderCommit": v.last_log_index + 1, "round": 1}))
            try:
                return await asyncio.wait_for(c.r.read(1), 2)
            except (TimeoutError, OSError, ssl.SSLError):
                return b""

        term = at.view().term
        await lead_it(1)
        await until(lambda: at.state_machine.query("forged") == 1)  # type: ignore[attr-defined]
        self.assertGreaterEqual(at.view().term, term + 50)
        with open(revoked, "w") as f:
            f.write(f"raft://server/{gone}\n")
        for s in self.servers.values():
            s.reload_tls()
        term = at.view().term
        await lead_it(2)
        self.assertLess(at.view().term, term + 50)
        self.assertEqual(at.state_machine.query("forged"), 1)  # type: ignore[attr-defined]


class FilesTest(WithServers):
    async def test_a_directory_is_for_its_owner_alone(self) -> None:
        old = os.umask(0o022)
        self.addCleanup(os.umask, old)
        lead = await self.cluster(1)
        for k in range(100):  # past a snapshot, so that every kind of file was written by the server too
            await lead.propose({"k": "a", "v": k}, timeout=10)
        await until(lambda: lead.view().snapshot_index > 0)
        path = os.path.join(self.root, "1")
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o700)
        modes = {n: stat.S_IMODE(os.stat(os.path.join(path, n)).st_mode) for n in os.listdir(path)}
        self.assertGreater(len(modes), 3)
        self.assertEqual(set(modes.values()), {0o600}, modes)

    def test_one_that_is_there_already_keeps_its_own_rights(self) -> None:
        """An operator may have given a group the directory: what it is given is left as it is."""
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, True)
        os.chmod(d, 0o750)
        ready(d, 1)
        self.assertEqual(stat.S_IMODE(os.stat(d).st_mode), 0o750)


if __name__ == "__main__":
    unittest.main()
