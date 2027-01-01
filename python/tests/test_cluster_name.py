"""A cluster's name (DECISIONS.md, "A cluster's name"): a server, or a directory, of another cluster is refused."""

import errno
import logging
import os
import shutil
import tempfile
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import server, storage
from raft_kv.errors import NotLeader, OutcomeUnknown
from raft_kv.storage import DiskFull, Storage, StorageError, encode_frame, init_directory, name_directory, read_frames

from .test_server import Cluster
from .test_transport import until

BAD_NAMES: tuple[Any, ...] = ("", "-x", "..", "a b", "a/b", "é", "a\n", "x" * 65, 7, True, b"a", ["a"])


class ClusterNameStorageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.d = os.path.join(self.root, "n")

    def identity(self) -> dict[str, Any]:
        with open(os.path.join(self.d, "IDENTITY"), "rb") as f:
            doc = storage._loads(read_frames(f.read())[0][0])
        assert type(doc) is dict
        return doc

    def opened(self, cluster: Optional[str] = None) -> tuple[Optional[str], str]:
        s = Storage(self.d, 1, "fsync", cluster)
        try:
            s.open()
            return s.cluster, s.dir_id
        finally:
            s.close()

    def test_init_writes_the_name_and_opening_reads_it_whether_or_not_it_is_named_again(self) -> None:
        for name in ("orders", "A-z_0.9", "x" * 64, "0"):
            with self.subTest(name=name):
                drawn = init_directory(self.d, 1, "fsync", name)
                self.assertEqual(self.identity(), {"node": 1, "dir": drawn, "cluster": name})
                self.assertEqual(self.opened(), (name, drawn))
                self.assertEqual(self.opened(name), (name, drawn))
                shutil.rmtree(self.d)

    def test_a_directory_of_another_cluster_is_refused_unchanged(self) -> None:
        drawn = init_directory(self.d, 1, "fsync", "orders")
        for other in ("billing", "Orders", "order"):
            with self.assertRaisesRegex(StorageError, f"^{self.d} belongs to cluster orders, not {other}$"):
                self.opened(other)
        self.assertEqual(self.identity(), {"node": 1, "dir": drawn, "cluster": "orders"})
        self.assertEqual(self.opened(), ("orders", drawn))  # and let go

    def test_a_directory_without_a_name_is_refused_unchanged_when_one_is_asked_for(self) -> None:
        # It could be another cluster's. Named by opening, as it first was, a stray directory took
        # this cluster's name and was let in.
        for old in (False, True):  # old: from before IDENTITY, and not given one on the way
            with self.subTest(old=old):
                init_directory(self.d, 1, "fsync")
                if old:
                    os.unlink(os.path.join(self.d, "IDENTITY"))
                files = sorted(os.listdir(self.d))
                with self.assertRaisesRegex(StorageError, f"^{self.d} names no cluster, so it cannot be told from another "
                                            "cluster's. If it is server 1 of orders, name it once, with the server stopped: "
                                            f"python -m raft_kv name {self.d} 1 orders$"):
                    self.opened("orders")
                self.assertEqual(sorted(os.listdir(self.d)), files)
                self.assertIsNone(self.opened()[0])
                shutil.rmtree(self.d)

    def test_a_directory_is_named_durably_and_keeps_its_id(self) -> None:
        drawn = init_directory(self.d, 1, "fsync")
        with mock.patch.object(os, "replace", side_effect=OSError(errno.ENOSPC, "full")):
            with self.assertRaisesRegex(DiskFull, "is full"):
                name_directory(self.d, 1, "orders", sync_mode="fsync")
        self.assertEqual(self.opened(), (None, drawn))  # it changed nothing, and let go
        done: list[str] = []
        real = Storage._replace

        def replace(s: Storage, path: str, frame: bytes, part: Optional[int] = None) -> None:
            done.append(os.path.basename(path))
            real(s, path, frame, part)

        with mock.patch.object(Storage, "_replace", replace):
            for _ in range(2):  # again, it is named already: nothing to do
                name_directory(self.d, 1, "orders", sync_mode="fsync")
        self.assertEqual(done, ["IDENTITY"])
        self.assertEqual(self.identity(), {"node": 1, "dir": drawn, "cluster": "orders"})
        self.assertEqual(self.opened("orders"), ("orders", drawn))

    def test_a_name_is_changed_only_by_saying_what_it_was(self) -> None:
        drawn = init_directory(self.d, 1, "fsync", "ordres")
        with self.assertRaisesRegex(StorageError, "belongs to cluster ordres. If that name is wrong, and the directory is "
                                                  "not, say so with --from ordres$"):
            name_directory(self.d, 1, "orders", sync_mode="fsync")
        with self.assertRaisesRegex(StorageError, "belongs to cluster ordres, not billing$"):
            name_directory(self.d, 1, "orders", "billing", "fsync")
        self.assertEqual(self.opened(), ("ordres", drawn))
        name_directory(self.d, 1, "orders", "ordres", "fsync")
        self.assertEqual(self.opened("orders"), ("orders", drawn))
        with self.assertRaisesRegex(StorageError, "belongs to cluster orders, not ordres$"):  # done already
            name_directory(self.d, 1, "orders", "ordres", "fsync")
        shutil.rmtree(self.d)
        init_directory(self.d, 1, "fsync")
        with self.assertRaisesRegex(StorageError, "names no cluster, not ordres$"):
            name_directory(self.d, 1, "orders", "ordres", "fsync")

    def test_only_a_stopped_servers_own_directory_is_named(self) -> None:
        with self.assertRaisesRegex(StorageError, "is not initialized"):
            name_directory(self.d, 1, "orders")
        self.assertFalse(os.path.exists(self.d))
        os.mkdir(self.d)
        with self.assertRaisesRegex(StorageError, "is not initialized"):
            name_directory(self.d, 1, "orders")
        os.unlink(os.path.join(self.d, "LOCK"))
        init_directory(self.d, 1, "fsync")
        s = Storage(self.d, 1, "fsync")
        s.open()
        with self.assertRaisesRegex(StorageError, "in use by another process"):
            name_directory(self.d, 1, "orders", sync_mode="fsync")
        s.close()
        with self.assertRaisesRegex(StorageError, "belongs to node 1, not 2"):
            name_directory(self.d, 2, "orders", sync_mode="fsync")
        with self.assertRaisesRegex(ValueError, "no name given"):
            Storage(self.d, 1, "fsync").name()
        with open(s._file("checkpoint", 0), "rb") as f:
            whole = f.read()
        with open(s._file("checkpoint", 0), "wb") as f:
            f.write(encode_frame(b'{"format":5}'))
        with self.assertRaisesRegex(StorageError, "is in format 5"):
            name_directory(self.d, 1, "orders", sync_mode="fsync")
        with open(s._file("checkpoint", 0), "wb") as f:
            f.write(whole)
        self.assertNotIn("cluster", self.identity())

    def test_a_directory_from_before_identity_is_given_an_id_and_the_name_together(self) -> None:
        init_directory(self.d, 1, "fsync")
        os.unlink(os.path.join(self.d, "IDENTITY"))
        with self.assertRaisesRegex(StorageError, "belongs to node 1, not 2"):  # its checkpoint says whose it is
            name_directory(self.d, 2, "orders", sync_mode="fsync")
        name_directory(self.d, 1, "orders", sync_mode="fsync")
        name, drawn = self.opened("orders")
        self.assertRegex(drawn, "^[0-9a-f]{32}$")
        self.assertEqual((name, self.identity()), ("orders", {"node": 1, "dir": drawn, "cluster": "orders"}))

    def test_a_bad_name_is_refused_before_anything_is_made(self) -> None:
        for bad in BAD_NAMES:
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "^a cluster's name is 1 to 64 of A-Z a-z 0-9 . _ -, a letter or digit first, not "):
                init_directory(self.d, 1, "fsync", bad)
            self.assertFalse(os.path.exists(self.d))

    def test_a_name_on_disk_that_is_not_one_is_damage(self) -> None:
        drawn = init_directory(self.d, 1, "fsync", "orders")
        for bad in ("", "a b", "x" * 65, 7, True, None, ["a"]):
            with self.subTest(bad=bad):
                with open(os.path.join(self.d, "IDENTITY"), "wb") as f:
                    f.write(encode_frame(storage._dumps({"node": 1, "dir": drawn, "cluster": bad})))
                for named in (None, "orders"):
                    with self.assertRaisesRegex(StorageError, "IDENTITY is damaged"):
                        self.opened(named)


class ClusterNameServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.made: list[Cluster] = []

    async def asyncTearDown(self) -> None:
        for c in self.made:
            for i in list(c.servers):
                await c.stop(i)
        shutil.rmtree(self.root, True)

    def cluster(self, name: Optional[str], ids: list[int], at: str) -> Cluster:
        c = Cluster(ids, os.path.join(self.root, at), server={"cluster": name})
        self.made.append(c)
        for i in ids if name is not None else []:
            init_directory(os.path.join(c.root, str(i)), i, "fsync", name)
        return c

    async def up(self, c: Cluster, *ids: int) -> None:
        for i in ids:
            await c.start(i)
        c.servers[ids[0]]._set_timer("election", 0)
        await c.leader()

    async def test_a_server_of_another_cluster_is_refused_and_takes_no_part(self) -> None:
        # Before, on clusters that share one id: B's server 3, started by mistake at A's address for
        # 3, was taken. In half the runs it led, and put B's entries in A's server.
        b = self.cluster("billing", [3, 4, 5], "b")
        await self.up(b, 3, 4, 5)
        await b.propose({"k": "b", "v": 1})
        await until(lambda: all(d == {"b": 1} for d in b.states().values()))
        for i in (3, 4, 5):
            await b.stop(i)
        a = self.cluster("orders", [1, 2, 3], "a")
        await self.up(a, 1, 2)
        await a.propose({"k": "a", "v": 1})
        shutil.rmtree(os.path.join(a.root, "3"))
        shutil.copytree(os.path.join(b.root, "3"), os.path.join(a.root, "3"))
        a.server_options = {}  # not told its cluster: its directory says
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            x = await a.start(3)
            await until(lambda: all(s.transport.rejected >= 3 for s in a.servers.values()))
            await a.stop(2)
            leader = a.servers[1]
            with self.assertRaises((OutcomeUnknown, NotLeader)):  # 1 alone is no majority, and 3 is no help
                await leader.propose({"k": "a", "v": 2}, timeout=0.5)
            self.assertEqual((leader.state_machine.d, x.state_machine.d.get("a")), ({"a": 1}, None))  # type: ignore[attr-defined]
        said = sorted(r.getMessage() for r in logs.records)
        why = "One of them has the wrong data directory or was given the wrong name, or an address is wrong"
        self.assertEqual(said, [  # each once, however often it dialed
            f"server 1: refused server 3: it is in cluster 'billing', and this server is in orders. {why}",
            f"server 2: refused server 3: it is in cluster 'billing', and this server is in orders. {why}",
            f"server 3: refused server 1: it is in cluster 'orders', and this server is in billing. {why}",
            f"server 3: refused server 2: it is in cluster 'orders', and this server is in billing. {why}"])
        self.assertTrue(x.running and leader.running)
        self.assertEqual(x.transport.received, 0)
        self.assertEqual(leader.other_clusters, {3: "billing"})
        self.assertNotIn(3, leader.storage.peers)  # so the server that belongs there can still come
        await a.stop(3)
        shutil.rmtree(os.path.join(a.root, "3"))
        init_directory(os.path.join(a.root, "3"), 3, "fsync", "orders")
        a.server_options = {"cluster": "orders"}
        await a.start(3)
        await a.start(2)
        await a.propose({"k": "a", "v": 3})
        await until(lambda: all(d == {"a": 3} for d in a.states().values()))
        self.assertEqual(leader.other_clusters, {})

    async def test_a_strays_voters_do_not_stop_a_server_of_another_cluster(self) -> None:
        a = self.cluster("orders", [1, 2, 3], "a")
        await self.up(a, 1, 2, 3)
        s = a.servers[1]
        await until(lambda: set(s.storage.peers) == {2, 3})
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            for _ in range(2):
                self.assertRegex(await s._check_hello(9, {"cluster": "billing", "voters": [7, 8, 9], "dir": "a" * 32}) or "",
                                 "^refused server 9: it is in cluster 'billing'")
            self.assertRegex(await s._check_hello(9, {"cluster": "x" * 9999}) or "", "^refused server 9: .{1,250}$")
            self.assertRegex(await s._check_hello(9, {"cluster": "orders" + "x" * 99}) or "", "^refused server 9: ")
        self.assertEqual(len(logs.records), 1)
        self.assertLess(len(s.other_clusters[9] or ""), 66)  # nor is what a peer sends kept whole
        self.assertTrue(s.running)
        self.assertEqual((s.failure, s.mismatched_voters, set(s.storage.peers)), (None, {}, {2, 3}))
        # Of this cluster, its voters and its directory are checked as before.
        self.assertIsNone(await s._check_hello(9, {"cluster": "orders", "voters": [1, 2, 3], "dir": "a" * 32}))
        self.assertRegex(await s._check_hello(9, {"cluster": "orders", "dir": "b" * 32}) or "", "data directory is not the one")

    async def test_a_running_cluster_is_given_a_name_one_server_at_a_time(self) -> None:
        c = self.cluster(None, [1, 2, 3], "c")
        await self.up(c, 1, 2, 3)
        await c.propose({"k": "a", "v": 0})
        ids = {i: s.storage.dir_id for i, s in c.servers.items()}
        c.server_options = {}
        with self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            for n, i in enumerate(c.ids):
                await c.stop(i)
                name_directory(os.path.join(c.root, str(i)), i, "orders", sync_mode="fsync")
                await c.start(i)
                await c.propose({"k": "a", "v": n + 1})
                await until(lambda: all(d == {"a": n + 1} for d in c.states().values()))
            await until(lambda: all(s.other_clusters == {} for s in c.servers.values()))
        said = [r.getMessage() for r in logs.records if "names no cluster" in r.getMessage()]
        self.assertIn("server 1: server 3 names no cluster, and this server is in orders. It is taken, unchecked: "
                      "name its directory (python -m raft_kv name)", said)
        self.assertEqual(len(said), len(set(said)), said)
        self.assertEqual([r for r in logs.records if r.levelno >= logging.ERROR], [])
        self.assertEqual({i: (s.storage.cluster, s.storage.dir_id) for i, s in c.servers.items()},
                         {i: ("orders", d) for i, d in ids.items()})
        # Named, it starts without being told, and not as another cluster's.
        await c.stop(1)
        c.server_options = {"cluster": "billing"}
        with self.assertRaisesRegex(StorageError, "belongs to cluster orders, not billing"):
            await c.start(1)
        c.server_options = {}
        self.assertEqual((await c.start(1)).transport.cluster, "orders")

    async def test_a_peer_that_keeps_changing_its_name_is_logged_once_a_while(self) -> None:
        c = self.cluster("orders", [1], "c")
        await self.up(c, 1)
        s = c.servers[1]
        at = 1000.0
        with mock.patch.object(s, "_loop", mock.Mock(time=lambda: at)), self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            # Named otherwise each time, and right or nameless in between: one line.
            for k in range(50):
                for theirs in ({"cluster": f"c{k}"}, {"cluster": "orders"}, {}):
                    self.assertEqual(await s._check_hello(9, theirs) is None, theirs.get("cluster") in (None, "orders"))
            self.assertEqual([r.getMessage()[:52] for r in logs.records], ["server 1: refused server 9: it is in cluster 'c0', a"])
            at += server.PEER_LOG_EVERY - 0.1
            await s._check_hello(9, {"cluster": "billing"})
            self.assertEqual(len(logs.records), 1)
            at += 0.1  # what was not said for that is said once the time has passed
            for _ in range(3):
                await s._check_hello(9, {"cluster": "billing"})
            self.assertEqual(len(logs.records), 2)
            at += 1e6
            await s._check_hello(9, {"cluster": "billing"})
            self.assertEqual(len(logs.records), 2)  # the same all along
            await s._check_hello(9, {"cluster": "orders"})
            await s._check_hello(9, {"cluster": "billing"})
            self.assertEqual(len(logs.records), 3)  # back again after it was right
            await s._check_hello(8, {"cluster": "billing"})
            self.assertEqual(len(logs.records), 4)  # each peer for itself

    async def test_a_peer_without_a_name_is_warned_of_once(self) -> None:
        c = self.cluster("orders", [1], "c")
        await self.up(c, 1)
        s = c.servers[1]
        with self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            for _ in range(3):
                self.assertIsNone(await s._check_hello(9, {}))
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(s.other_clusters, {9: None})

    async def test_a_server_without_a_name_takes_any_and_says_nothing(self) -> None:
        c = self.cluster(None, [1], "c")
        await self.up(c, 1)
        s = c.servers[1]
        with self.assertNoLogs("raft_kv.server", logging.WARNING):
            for hello in ({}, {"cluster": "orders"}, {"cluster": "billing"}):
                self.assertIsNone(await s._check_hello(9, hello))
        self.assertEqual(s.other_clusters, {})


if __name__ == "__main__":
    unittest.main()
