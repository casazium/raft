"""Backups, and a new cluster made from one (raft_kv.backup, "snapshot now"), DECISIONS.md, "Backup and restore"."""

import asyncio
import json
import os
import random
import shutil
import stat
import tempfile
import time
import unittest
from typing import Any, Optional, cast
from unittest import mock

from raft_kv import RaftConfig
from raft_kv import admin as admin_module
from raft_kv import backup as backup_module
from raft_kv import transport
from raft_kv.admin import Admin
from raft_kv.backup import backup, read_backup, restore
from raft_kv.client import Client
from raft_kv.errors import BadRequest, ChangeRefused, Forbidden, NotLeader, OutcomeUnknown, OverRate, ReadAborted, ServerStopped, SessionExpired
from raft_kv.server import Server, VotersMismatch
from raft_kv.session import Sessions
from raft_kv.storage import DiskFull, Storage, StorageError, _dumps, _loads, encode_frame, init_directory, name_directory, read_frames

from .dirs import ready
from .test_admin import PlainServers, run
from .test_tls import Store
from .test_transport import free_ports, until


def framed(path: str, doc: Any) -> str:
    with open(path, "wb") as f:
        f.write(encode_frame(_dumps(doc)))
    return path


def raw(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def unframed(path: str) -> Any:
    return _loads(read_frames(raw(path))[0][0])


def touch(path: str) -> None:
    with open(path, "wb"):
        pass


SNAP: dict[str, Any] = {"lastIncludedIndex": 7, "lastIncludedTerm": 3, "config": [1, 2, 3],
                        "data": {"app": {"d": {"a": 1}, "applied": 1}, "issued": 5, "now": 9, "sessions": [["2", 4, {"ok": 1}, 8]]}}


def doc(**more: Any) -> dict[str, Any]:
    return {"backup": 1, "cluster": "old", "node": 2, "taken": 1_800_000_000, "snapshot": SNAP, **more}


class FilesTest(unittest.TestCase):
    """backup() and restore() on directories, without servers."""

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def at(self, *names: str) -> str:
        return os.path.join(self.root, *names)

    def directory(self, name: str = "2", node: int = 2, cluster: Optional[str] = "old", snap: Any = SNAP) -> str:
        """That of a server with a snapshot and, after it, an entry and a vote."""
        d = self.at(name)
        init_directory(d, node, "fsync", cluster)
        st = Storage(d, node, "fsync")
        st.open()
        if snap is not None:
            st.persist({"termVote": {"currentTerm": 4, "votedFor": 1}, "snapshot": snap})
        st.persist({"log": {"from": 8 if snap is not None else 1, "entries": [{"term": 4, "command": {"command": "not known to be committed"}}]}})
        st.sync()
        st.close()
        return d

    def test_the_snapshot_and_nothing_else(self) -> None:
        d, f = self.directory(), self.at("b")
        before = {n: raw(os.path.join(d, n)) for n in os.listdir(d)}
        os.utime(os.path.join(d, "checkpoint-" + "0" * 19 + "1"), (1_700_000_000, 1_700_000_000))  # it says how old the state is, not the file
        b = backup(d, f, "fsync")
        self.assertEqual((b.index, b.voters, b.cluster, b.node), (7, (1, 2, 3), "old", 2))
        self.assertEqual(b.taken, 1_700_000_000)
        self.assertEqual(read_backup(f), b)
        self.assertEqual(unframed(f), doc(taken=b.taken))
        self.assertEqual({n: raw(os.path.join(d, n)) for n in os.listdir(d)}, before)
        self.assertEqual(sorted(os.listdir(self.root)), ["2", "b"])
        self.assertEqual(stat.S_IMODE(os.stat(f).st_mode), 0o600)

    def test_a_directory_without_a_name(self) -> None:
        d = self.directory(cluster=None)
        self.assertIsNone(backup(d, self.at("b"), "fsync").cluster)
        os.unlink(os.path.join(d, "IDENTITY"))  # from before there were any
        self.assertIsNone(backup(d, self.at("c"), "fsync").cluster)

    def test_nothing_is_replaced(self) -> None:
        d, f = self.directory(), self.at("b")
        with open(f, "w") as o:
            o.write("mine")
        with self.assertRaisesRegex(StorageError, "exists: a backup does not replace"):
            backup(d, f, "fsync")
        self.assertEqual(raw(f), b"mine")
        os.symlink(self.at("nowhere"), self.at("link"))
        with self.assertRaisesRegex(StorageError, "exists"):
            backup(d, self.at("link"), "fsync")

    def test_not_into_the_directory_itself(self) -> None:
        d = self.directory()
        os.symlink(d, self.at("same"))
        for f in (os.path.join(d, "b"), self.at("same", "b")):
            with self.assertRaisesRegex(StorageError, "would be in the server's own directory"):
                backup(d, f, "fsync")
        self.assertNotIn("b", os.listdir(d))

    def test_what_cannot_be_backed_up(self) -> None:
        cases = []
        with self.assertRaisesRegex(StorageError, "is not a directory"):
            backup(self.at("none"), self.at("b"))
        os.mkdir(self.at("empty"))
        cases.append((self.at("empty"), "has no checkpoint to read"))
        cases.append((self.directory("new", snap=None), r"holds no snapshot yet.*snapshot 2 --servers"))
        fresh = self.at("fresh")
        init_directory(fresh, 5, "fsync")
        cases.append((fresh, r"holds no snapshot yet.*snapshot 5 --servers"))
        newest = "checkpoint-" + "0" * 19 + "9"
        for name, text, why in (("cut", b"\0" * 30, "is damaged"), ("two", encode_frame(b"1") * 2, "is damaged"), ("list", encode_frame(b"[1]"), "is no server's checkpoint"),
                               ("node", encode_frame(_dumps({"node": True, "state": None})), "is no server's checkpoint"),
                               ("newer", encode_frame(_dumps({"format": 99, "node": 2, "state": None})), "is in format 99"),
                               ("none", encode_frame(_dumps({"node": 2, "state": {"snapshot": None}})), "holds no snapshot yet"),
                               ("shape", encode_frame(_dumps({"format": 2, "node": 2, "state": {"snapshot": {"lastIncludedIndex": 1}}})), "does not hold a server's snapshot")):
            d = self.directory(name)
            with open(os.path.join(d, newest), "wb") as f:
                f.write(text)
            cases.append((d, why))
        with mock.patch("raft_kv.backup.time.sleep"):
            for d, why in cases:
                with self.subTest(d), self.assertRaisesRegex(StorageError, why):
                    backup(d, self.at("b"), "fsync")
                self.assertFalse(os.path.exists(self.at("b")))

    def test_a_checkpoint_replaced_while_it_is_read(self) -> None:
        """A running server deletes the one that was listed: the next is read."""
        d = self.directory()
        real, gone = os.listdir, [0]

        def listing(path: Any = ".") -> list[str]:
            names = real(path)
            if path == d and gone[0] < 3:
                gone[0] += 1
                return ["checkpoint-" + "0" * 17 + "998"] if gone[0] < 3 else []  # deleted since; and one that saw neither
            return names

        with mock.patch("raft_kv.backup.os.listdir", listing):
            self.assertEqual(backup(d, self.at("b"), "fsync").index, 7)
        self.assertEqual(gone, [3])

    def test_a_full_disk_leaves_no_file(self) -> None:
        d = self.directory()

        def full(fd: int, data: bytes) -> None:
            os.write(fd, data[:5])
            raise OSError(28, "No space left on device")

        with mock.patch.object(backup_module, "_write_all", full), self.assertRaises(DiskFull):
            backup(d, self.at("b"), "fsync")
        self.assertEqual(os.listdir(self.root), ["2"])

    def test_it_is_synced_before_it_has_its_name(self) -> None:
        d, f, did = self.directory(), self.at("b"), list[tuple[Any, ...]]()
        with mock.patch.object(backup_module, "_full_sync", lambda fd, mode: did.append(("file", mode, os.path.exists(f), os.fstat(fd).st_size))), \
                mock.patch.object(backup_module, "_sync_dir", lambda path, mode: did.append(("dir", mode, os.path.exists(f), path))):
            backup(d, f, "full")
        self.assertEqual(did, [("file", "full", False, os.path.getsize(f)), ("dir", "full", True, self.root)])

    def test_what_is_no_backup(self) -> None:
        good = raw(framed(self.at("good"), doc()))
        self.assertEqual(read_backup(self.at("good")).index, 7)
        for n in range(0, len(good), 7):  # any byte wrong, and any end missing
            for wrong in (good[:n], good + good[:n + 1], good[:n] + bytes([good[n] ^ 1]) + good[n + 1:]):
                with open(self.at("bad"), "wb") as f:
                    f.write(wrong)
                with self.assertRaisesRegex(StorageError, "is not a backup, or is damaged"):
                    read_backup(self.at("bad"))

        def snap(**m: Any) -> dict[str, Any]:
            return doc(snapshot={**SNAP, **m})

        def data(**m: Any) -> dict[str, Any]:
            return snap(data={**SNAP["data"], **m})

        for bad, why in ((([1]), "is not a backup$"), ({"format": 2, "node": 1, "state": None}, "is not a backup$"), (doc(backup=2), "of version 2, and this raft_kv reads version 1"),
                         *((d, "does not hold a server's snapshot") for d in (
                             doc(node=-1), doc(node=True), doc(taken=None), doc(taken=1 << 40), doc(cluster=3), doc(snapshot=None), snap(lastIncludedIndex="7"), snap(lastIncludedTerm=None),
                             snap(config=None), snap(config=["1"]), snap(data=[]), snap(data={"issued": 1, "sessions": []}), data(issued=None), data(sessions=None),
                             data(addresses=1), data(addresses=[{"server": 4}]),
                             *(data(sessions=[row]) for row in (1, ["2", 4], [2, 4, None, 8], ["2", "4", None, 8], ["2", 4, 1, 8], ["2", 4, {}, 8], ["2", 4, {"error": ["x"]}, 8],
                                                                ["2", 4, None, "8"], ["2", 4, None, 8, 9], ["2", 4, None, 8, "ann", 1]))))):
            with self.subTest(bad), self.assertRaisesRegex(StorageError, why):
                read_backup(framed(self.at("bad"), bad))

    def test_a_directory_made_from_one(self) -> None:
        f = framed(self.at("b"), doc(snapshot={**SNAP, "data": {**SNAP["data"], "addresses": [{"server": 4, "peer": ["h", 1], "client": None}]}}))
        d = self.at("deep", "11")
        self.assertEqual(restore(f, d, 11, "new", "fsync").index, 7)
        st = Storage(d, 11, "fsync", "new")
        state = st.open()
        assert state is not None and state["snapshot"] is not None
        st.close()
        self.assertEqual((state["currentTerm"], state["votedFor"], state["log"]), (3, None, []))
        self.assertEqual((state["snapshot"]["lastIncludedIndex"], state["snapshot"]["lastIncludedTerm"], state["snapshot"]["config"]), (7, 3, [11]))
        data = dict(state["snapshot"]["data"])
        issued = data.pop("issued")
        origin = data.pop("origin")
        self.assertRegex(origin, "^[0-9a-f]{32}$")
        self.assertEqual(data, {k: v for k, v in SNAP["data"].items() if k != "issued"})  # nor the addresses
        self.assertGreater(issued, 1 << 62)
        self.assertEqual((st.cluster, st.first_voters), ("new", [11]))
        self.assertEqual(unframed(os.path.join(d, "checkpoint-" + "0" * 20))["format"], 4)  # an older server would drop the origin: it does not open it
        restore(f, self.at("12"), 12, "other", "fsync")  # another cluster from the same one hands out other ids
        self.assertEqual(unframed(os.path.join(self.at("12"), "checkpoint-" + "0" * 20))["format"], 4)  # before it is opened, too
        again = unframed(os.path.join(self.at("12"), "checkpoint-" + "0" * 20))["state"]["snapshot"]["data"]
        self.assertGreater(abs(again["issued"] - issued), 1 << 32)
        self.assertNotEqual(again["origin"], origin)
        name_directory(d, 11, "newer", "new", "fsync")  # keeps whose first voter it is
        self.assertEqual(unframed(os.path.join(d, "IDENTITY"))["first"], [11])

    def test_a_snapshot_of_a_restored_cluster_is_kept_from_older_servers(self) -> None:
        """One added to it gets its state as a snapshot, and says so from then on."""
        d = self.directory("12", 12, "new", snap={**SNAP, "data": {**SNAP["data"], "origin": "ab", "sessions": [["2", 4, {"ok": 1}, 8, "ann"]]}})
        self.assertEqual(unframed(os.path.join(d, "checkpoint-" + "0" * 19 + "1"))["format"], 4)

    def test_what_is_not_restored(self) -> None:
        placed = {**SNAP, "data": {**SNAP["data"], "addresses": [{"server": 4, "peer": ["h", 1], "client": None}]}}
        f = framed(self.at("b"), doc(node=9, snapshot=placed))
        with self.assertRaisesRegex(StorageError, "of a cluster named old: the new one needs a name of its own"):
            restore(f, self.at("11"), 11, "old", "fsync")
        for id in (1, 4, 9):
            with self.assertRaisesRegex(StorageError, rf"server {id} was one of the cluster .* \(\[1, 2, 3, 4, 9\]\)"):
                restore(f, self.at("11"), id, "new", "fsync")
        with self.assertRaisesRegex(ValueError, "a cluster's name is"):
            restore(f, self.at("11"), 11, "a b", "fsync")
        self.assertFalse(os.path.exists(self.at("11")))
        used = self.directory()
        before = sorted(os.listdir(used))
        with self.assertRaisesRegex(StorageError, "initialized already"):
            restore(f, used, 11, "new", "fsync")
        self.assertEqual(sorted(os.listdir(used)), before)
        os.mkdir(self.at("home"))
        touch(self.at("home", "notes"))
        with self.assertRaisesRegex(StorageError, r"not empty \(notes\)"):
            restore(f, self.at("home"), 11, "new", "fsync")

    def test_cut_off_part_way_it_does_not_open(self) -> None:
        """At each write in turn: a directory without the backup's state must never start, or its cluster would begin empty."""
        f = framed(self.at("b"), doc())
        real, opened = Storage._replace, 0
        for stop in range(1, 9):
            d, n = self.at(f"cut{stop}"), 0

            def replace(st: Storage, final: str, frame: bytes, part: Optional[int] = None) -> None:
                nonlocal n
                n += 1
                if n == stop:
                    raise KeyboardInterrupt
                real(st, final, frame, part)

            with mock.patch.object(Storage, "_replace", replace):
                try:
                    restore(f, d, 11, "new", "fsync")
                    opened += 1
                    break
                except KeyboardInterrupt:
                    pass
            with self.assertRaisesRegex(StorageError, "is not initialized" if stop == 1 else "a restore that was cut off left, and holds nothing: delete it, and restore again"):
                Storage(d, 11, "fsync").open()
            if stop == 2:
                with self.assertRaisesRegex(StorageError, "a restore that was cut off left"):
                    restore(f, d, 11, "new", "fsync")
        self.assertEqual((stop, opened), (3, 1))  # IDENTITY, then the checkpoint

    def test_a_whole_one_is_not_called_cut_off(self) -> None:
        """Told to delete it, its operator would lose what was written since."""
        f = framed(self.at("b"), doc())
        restore(f, self.at("11"), 11, "new", "fsync")
        with self.assertRaisesRegex(StorageError, "is initialized already: not initializing it again"):
            restore(f, self.at("11"), 11, "new", "fsync")
        os.unlink(self.at("11", "checkpoint-" + "0" * 20))
        with open(self.at("11", "log-" + "0" * 20), "wb") as o:
            o.write(encode_frame(b"{}"))  # it had data, and lost its checkpoint: damage
        with self.assertRaisesRegex(StorageError, "has an IDENTITY but no checkpoint: the data of server 11 is gone"):
            Storage(self.at("11"), 11, "fsync").open()
        for ran in ("PEERS", "PROMISE"):  # and so it did if it ever took a peer, or promised one its vote
            restore(f, self.at(ran), 11, "new", "fsync")
            os.unlink(self.at(ran, "checkpoint-" + "0" * 20))
            touch(self.at(ran, ran))
            with self.assertRaisesRegex(StorageError, "has an IDENTITY but no checkpoint"):
                Storage(self.at(ran), 11, "fsync").open()

    def test_what_an_interrupted_one_left_is_cleared(self) -> None:
        os.mkdir(self.at("11"))
        for n in ("log-" + "0" * 20, "IDENTITY.tmp", "LOCK"):
            touch(self.at("11", n))
        restore(framed(self.at("b"), doc()), self.at("11"), 11, "new", "fsync")
        self.assertEqual(sorted(os.listdir(self.at("11"))), ["IDENTITY", "LOCK", "checkpoint-" + "0" * 20, "log-" + "0" * 20])

    def test_a_damaged_first_voters_is_refused(self) -> None:
        restore(framed(self.at("b"), doc()), self.at("11"), 11, "new", "fsync")
        ident = unframed(self.at("11", "IDENTITY"))
        for bad in (11, ["11"], None):
            framed(self.at("11", "IDENTITY"), {**ident, "first": bad})
            with self.assertRaisesRegex(StorageError, "IDENTITY is damaged"):
                Storage(self.at("11"), 11, "fsync").open()

    def test_the_commands(self) -> None:
        d, f = self.directory(), self.at("b")
        os.utime(os.path.join(d, "checkpoint-" + "0" * 19 + "1"), (1_800_000_000, 1_800_000_000))
        after = "as of 2027-01-15 08:00:00 UTC. What came after is not in it: snapshot has the server take a new one\n"
        self.assertEqual(run("backup", d, f, "--sync-mode", "fsync"), (0, f"{f} holds all up to entry 7 of cluster old, from server 2, {after}", ""))
        code, out, err = run("backup", d, f)
        self.assertEqual((code, out, err), (1, "", f"python -m raft_kv: {f} exists: a backup does not replace anything\n"))
        framed(f, doc())
        code, out, err = run("restore", f, self.at("11"), "11", "--cluster", "new", "--sync-mode", "fsync")
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(out, f"{self.at('11')} is server 11's, the one voter of cluster new, with all up to entry 7 of the old one, as of 2027-01-15 08:00:00 UTC. "
                              "Start it with RaftConfig(initial_voters=[11]). Do not restore for any other server: init their directories, start them with the same initial_voters, "
                              "and add them\n")
        self.assertEqual(run("restore", f, self.at("12"), "12")[0], 2)  # it must have a name
        self.assertEqual(run("restore", f, self.at("12"), "-1", "--cluster", "new")[0], 2)
        self.assertEqual(run("restore", f, self.at("12"), "12", "--cluster", "a b")[0], 2)
        self.assertEqual(run("restore", self.at("none"), self.at("12"), "12", "--cluster", "new")[0], 1)
        with mock.patch("raft_kv.__main__.backup", return_value=read_backup(framed(self.at("c"), doc(cluster=None)))) as made:
            self.assertEqual(run("backup", d, "x"), (0, f"x holds all up to entry 7, from server 2, {after}", ""))
        self.assertEqual(made.call_args.args, (d, "x", "full"))
        with mock.patch("raft_kv.__main__.restore", return_value=read_backup(self.at("c"))) as made:
            self.assertEqual(run("restore", f, d, "11", "--cluster", "new")[0], 0)
        self.assertEqual(made.call_args.args, (f, d, 11, "new", "full"))


class SnapshotNowTest(PlainServers):
    async def test_a_follower_snapshots_all_that_was_answered(self) -> None:
        lead = await self.cluster()
        other = next(s for s in self.servers.values() if s is not lead)
        for n in range(20):
            await lead.propose({"k": f"k{n}", "v": n})
        upto = lead.view().commit_index
        self.assertEqual(other.view().snapshot_index, 0)
        code, out, err = await self.cli("snapshot", str(other.id))
        self.assertEqual((code, out, err), (0, f"server {other.id} has a snapshot up to entry {upto} on its disk: on its machine, python -m raft_kv backup copies it\n", ""))
        self.assertEqual(other.view().snapshot_index, upto)
        self.assertEqual([s.view().snapshot_index for s in self.servers.values() if s is not other], [0, 0])
        b = backup(other.storage.path, os.path.join(self.root, "b"), "fsync")  # there as soon as it is said
        self.assertEqual((b.index, b.snapshot["data"]["app"]["d"]["k19"]), (upto, 19))
        self.assertEqual((await self.cli("snapshot", str(other.id)))[1].split()[8], str(upto))  # nothing new: the same
        self.assertEqual(other.storage.checkpoints, 1)
        said = [r["text"] for r in self.log.all if r["event"] == "admin"]
        self.assertIn(f"a client asks to snapshot server {other.id}", said[0])
        await lead.propose({"k": "after", "v": 1})
        code, out, err = await self.cli("snapshot", str(lead.id))  # the others would wait for it
        self.assertEqual((code, out), (1, ""))
        self.assertIn(f"server {lead.id} leads, and writes would wait for its snapshot", err)
        self.assertIn(f"ask one that follows, of {sorted(i for i in self.servers if i != lead.id)}, or", err)
        self.assertEqual(lead.view().snapshot_index, 0)
        self.assertEqual((await self.cli("snapshot", str(lead.id), "--leading"))[0], 0)
        self.assertEqual(lead.view().snapshot_index, upto + 1)

    async def test_one_that_is_behind_catches_up_first(self) -> None:
        lead = await self.cluster()
        other = next(s for s in self.servers.values() if s is not lead)
        await until(lambda: other.view().last_applied == lead.view().last_applied, 10)
        there = other.view().last_applied
        with self.assertRaisesRegex(ChangeRefused, rf"within 0.2 s it applied {there} entries of the {there + 3} to be in it"):
            async with asyncio.timeout(10):
                await other.take_snapshot(there + 3, 0.2)
        self.assertEqual(other.view().snapshot_index, 0)
        t = asyncio.create_task(other.take_snapshot(there + 3, 10))
        await asyncio.sleep(0.05)
        self.assertFalse(t.done())
        for n in range(3):
            await lead.propose({"k": "k", "v": n})
        self.assertGreaterEqual(await t, there + 3)

    async def test_one_that_is_stopped_or_given_up_on_while_it_waits(self) -> None:
        self.addrs, self.voters = {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", 1)}, [1, 2]  # never leads, so applies nothing
        one = self.server(1)
        await one.start()
        with self.assertRaisesRegex(ChangeRefused, "it applied 0 entries of the 1 to be in it"):
            await one.take_snapshot(timeout=0.05)
        t = asyncio.create_task(one.take_snapshot(timeout=30))
        await asyncio.sleep(0.05)
        await one.stop()
        with self.assertRaises(ServerStopped):
            async with asyncio.timeout(5):
                await t

    async def test_what_is_asked_for_is_waited_for(self) -> None:
        lead = await self.cluster()
        with self.assertRaisesRegex(ChangeRefused, "took no snapshot"):
            await lead._admin(None, "snapshot", lead.id, 0.1, None, lead.view().last_applied + 50)

    async def test_without_a_leader(self) -> None:
        lead = await self.cluster()
        await lead.propose({"k": "a", "v": 9})
        left, *gone = sorted(self.servers.values(), key=lambda s: s is lead)
        await until(lambda: left.view().last_applied == lead.view().last_applied, 10)
        for s in gone:
            await s.stop()
        await until(lambda: left.view().leader_id is None, 10)
        code, out, err = await self.cli("snapshot", str(left.id), "--timeout", "1")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("no snapshot was taken within 1 s: no server says that it leads", err)
        self.assertEqual(left.view().snapshot_index, 0)
        self.assertEqual((await self.cli("snapshot", str(left.id), "--stale"))[0], 0)
        self.assertEqual(left.view().snapshot_index, left.view().last_applied)

    async def test_a_leader_that_is_cut_off_vouches_for_nothing(self) -> None:
        """It may lack what the next one answered: it must hear a majority first."""
        lead = await self.cluster()
        for s in self.servers.values():
            if s is not lead:
                await s.stop()
        with self.assertRaises(ReadAborted):
            await lead.confirmed_index(0.2)

    async def test_the_answer_waits_for_the_disk(self) -> None:
        self.addrs, self.voters = {1: ("127.0.0.1", free_ports(1)[0])}, [1]
        one = self.server(1)
        await one.start()
        await self.led()
        real, gate = Storage._checkpoint, asyncio.Event()
        loop, slow = asyncio.get_running_loop(), []

        def checkpoint(st: Storage, gen: int, frame: bytes, in_parts: bool) -> None:
            slow.append(gen)
            asyncio.run_coroutine_threadsafe(gate.wait(), loop).result(10)
            real(st, gen, frame, in_parts)

        with mock.patch.object(Storage, "_checkpoint", checkpoint):
            t = asyncio.create_task(one.take_snapshot(timeout=10))
            await until(lambda: bool(slow), 5)
            await asyncio.sleep(0.1)
            self.assertFalse(t.done())
            with self.assertRaises(OutcomeUnknown):
                await one.take_snapshot(timeout=0.05)
            gate.set()
            index = await t
        self.assertEqual(backup(one.storage.path, os.path.join(self.root, "b"), "fsync").index, index)

    async def test_who_may_and_how_it_is_asked(self) -> None:
        lead = await self.cluster()
        for req in ({"do": "snapshot"}, {"do": "snapshot", "id": 9}, {"do": "snapshot", "id": lead.id, "upto": "1"}, {"do": "snapshot", "id": lead.id, "upto": True},
                    {"do": "commit", "id": lead.id}):
            with self.subTest(req), self.assertRaises(BadRequest):
                await lead._admin(None, req["do"], req.get("id"), 1.0, None, req.get("upto"))
        self.assertEqual(await lead._admin(None, "commit", None, 1.0), lead.view().last_applied)
        self.assertEqual(await lead._admin(None, "snapshot", lead.id, 1.0), lead.view().last_applied)
        lead.admins = frozenset()
        for do in ("commit", "snapshot"):
            with self.assertRaises(Forbidden):
                await lead._admin(None, do, lead.id if do == "snapshot" else None, 1.0)
        await lead.stop()
        with self.assertRaises(ServerStopped):
            await lead.take_snapshot()


class AskingTest(unittest.IsolatedAsyncioTestCase):
    """Admin.snapshot against servers that answer as told."""

    async def ask(self, said: dict[int, dict[str, Any]], answers: list[Any], id: int = 2, timeout: float = 1.0, stale: bool = False,
                  waits: Optional[list[float]] = None) -> tuple[Any, list[Any]]:
        a, asked = Admin([("h", i) for i in said]), list[Any]()

        async def status(wait: float) -> list[tuple[Any, Any]]:
            return [(("h", i), s) for i, s in said.items()]

        async def _ask(at: Any, req: dict[str, Any], wait: float) -> Any:
            asked.append((at[1], req))
            if waits is not None:
                waits.append(wait)
            r = answers.pop(0)
            if isinstance(r, Exception):
                raise r
            return r

        with mock.patch.object(a, "status", status), mock.patch.object(a, "_ask", _ask), mock.patch.object(admin_module, "LOOK", 0.01):
            try:
                return await a.snapshot(id, timeout, stale), asked
            except Exception as e:
                return e, asked

    LED = {1: {"id": 1, "role": "leader", "term": 3, "voters": [1, 2]}, 2: {"id": 2, "role": "follower", "term": 3, "voters": [1, 2]}}
    TAKE = (2, {"do": "snapshot", "server": 2, "upto": 40})
    COMMIT = (1, {"do": "commit"})

    async def test_the_leader_first_then_the_server(self) -> None:
        self.assertEqual(await self.ask(self.LED, [40, 41]), (41, [self.COMMIT, self.TAKE]))
        self.assertEqual(await self.ask(self.LED, [41], stale=True), (41, [(2, {"do": "snapshot", "server": 2, "upto": 0})]))

    async def test_what_did_nothing_is_asked_again(self) -> None:
        e: Exception
        for e in (NotLeader(3, None), ReadAborted("no"), OverRate("no"), ConnectionError("no"), OutcomeUnknown("no")):
            with self.subTest(e):
                self.assertEqual(await self.ask(self.LED, [e, 40, 41]), (41, [self.COMMIT, self.COMMIT, self.TAKE]))
        for e in (OverRate("no"), ConnectionError("no"), ChangeRefused("behind")):
            with self.subTest(e):
                self.assertEqual(await self.ask(self.LED, [40, e, 41]), (41, [self.COMMIT, self.TAKE, self.TAKE]))

    async def test_what_ends_it(self) -> None:
        for e in (OutcomeUnknown("no"), ServerStopped("no"), Forbidden("no")):
            self.assertEqual(await self.ask(self.LED, [40, e]), (e, [self.COMMIT, self.TAKE]))
        out, asked = await self.ask(self.LED, [], id=9, timeout=0.05)
        self.assertEqual((type(out), str(out), asked), (ChangeRefused, "no snapshot was taken within 0.05 s: server 9 is none of those that answer (see status)", []))
        no = Forbidden("not one of this server's admins")
        self.assertEqual(await self.ask({1: no, 2: ConnectionError("x")}, []), (no, []))  # type: ignore[dict-item]

    async def test_no_longer_at_once_than_a_server_takes(self) -> None:
        waits: list[float] = []
        await self.ask(self.LED, [40, 41], timeout=500.0, waits=waits)
        self.assertEqual(waits, [admin_module.ASK, admin_module.ASK_LONG])

    async def test_a_leader_alone_is_asked(self) -> None:
        alone = {1: {"id": 1, "role": "leader", "term": 3, "voters": [1]}}
        self.assertEqual((await self.ask(alone, [40, 41], id=1))[0], 41)
        self.assertIsInstance((await self.ask(self.LED, [40, 41], id=1))[0], ChangeRefused)

    async def test_which_server_is_too_old(self) -> None:
        for answers, which in (([BadRequest("old")], 1), ([40, BadRequest("old")], 2)):
            e, _ = await self.ask(self.LED, answers)
            self.assertEqual((type(e), str(e)), (BadRequest, f"server {which}: old"))

    async def test_an_older_server_says_so(self) -> None:
        a = Admin([("h", 1)])
        for do, said in (("snapshot", "unknown or malformed admin request 'snapshot'"), ("commit", "unknown or malformed request 'admin'")):
            conn = mock.Mock(closed=False)
            conn.request = mock.AsyncMock(return_value={"error": "BadRequest", "message": said})
            a._conns[("h", 1)] = conn
            with self.assertRaisesRegex(BadRequest, "takes no snapshot when asked"):
                await a._ask(("h", 1), {"do": do}, 1)


class DrillTest(PlainServers):
    """An old cluster, backed up at work and lost; a new one made of the file, under other ids."""

    def fresh(self, i: int, voters: list[int], at: dict[int, tuple[str, int]], cluster: Optional[str] = "new", **kw: Any) -> Server:
        cfg = RaftConfig(random=random.random, batch=True, initial_voters=voters, election_timeout_min_ms=300, election_timeout_max_ms=600)
        s = Server(i, at, os.path.join(self.root, str(i)), Store(), cfg, sync_mode="fsync", admins="anyone", cluster=cluster, **kw)
        self.servers[i] = s
        self.addAsyncCleanup(s.stop)
        return s

    async def test_a_new_cluster_has_all_that_was_answered_before(self) -> None:
        lead = await self.cluster()
        old = Client(list(self.addrs.values()))
        self.addAsyncCleanup(old.close)
        await old.call({"k": "x", "v": 0})
        answered = -1
        stop = False

        async def write() -> None:
            nonlocal answered
            n = 0
            while not stop:
                await lead.propose({"k": f"n{n}", "v": n}, timeout=10)
                answered = n
                n += 1

        w = asyncio.create_task(write())
        await until(lambda: answered > 50, 20)
        other = next(s for s in self.servers.values() if s is not lead)
        least = answered
        self.assertEqual((await self.cli("snapshot", str(other.id)))[0], 0)
        f = os.path.join(self.root, "b")
        b = await asyncio.to_thread(backup, other.storage.path, f, "fsync")
        stop = True
        await w
        held = b.snapshot["data"]["app"]["d"]
        has = sorted(int(k[1:]) for k in held if k[0] == "n")
        self.assertEqual(has, list(range(len(has))))  # all up to one point, and nothing without what came before
        self.assertGreaterEqual(has[-1], least)
        late = Client(list(self.addrs.values()))  # a session that the backup does not know
        self.addAsyncCleanup(late.close)
        await late.call({"k": "late", "v": 1})
        for s in self.servers.values():
            await s.stop()
        self.servers.clear()

        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12, 13), free_ports(3))}
        restore(f, os.path.join(self.root, "11"), 11, "new", "fsync")
        eleven = self.fresh(11, [11], {11: ports[11]})
        await eleven.start()
        await until(lambda: eleven.view().role == "leader", 20)
        self.assertEqual(await eleven.read(lambda sm: dict(sm.d)), held)
        self.at = "{}:{}".format(*ports[11])
        for i in (12, 13):
            init_directory(os.path.join(self.root, str(i)), i, "fsync", "new")
            await self.fresh(i, [11], {j: ports[j] for j in ports if j <= i}).start()
            self.assertEqual(await self.cli("add", str(i), "--at", "{}:{}".format(*ports[i])), (0, f"server {i} is a voter\n", ""))
        await eleven.stop()  # and is one server of three by now
        lead = await self.led()
        self.assertEqual(await lead.read(lambda sm: {k: v for k, v in sm.d.items() if k != "a"}), {k: v for k, v in held.items() if k != "a"})
        self.assertEqual(set(lead.addresses), {11, 12, 13})
        new = Client([ports[12], ports[13]])
        self.addAsyncCleanup(new.close)
        await new.call({"k": "y", "v": 1})
        self.assertGreater(max(int(c) for c in lead.sessions._table), 1 << 62)  # a session of its own

    async def test_a_session_from_after_the_backup_is_nobody_elses(self) -> None:
        """Its id would be the next to be handed out: whoever held it was told that a command was done which never was."""
        table = Sessions(Store())
        ids = [table.apply({"register": {"max": 9}}).result for _ in range(2)]
        f = framed(os.path.join(self.root, "b"), doc(cluster=None, snapshot={**SNAP, "data": table.snapshot()}))
        late = table.apply({"register": {"max": 9}}).result  # after the backup, by the old cluster
        d = os.path.join(self.root, "11")
        restore(f, d, 11, "new", "fsync")
        new = Sessions(Store())
        new.restore(unframed(os.path.join(d, "checkpoint-" + "0" * 20))["state"]["snapshot"]["data"])
        cid = new.apply({"register": {"max": 9}}).result
        self.assertNotIn(cid, (*ids, late))
        self.assertEqual(new.apply({"session": {"client": cid, "seq": 1}, "command": {"k": "a", "v": 1}}).error, None)
        out = new.apply({"session": {"client": late, "seq": 1}, "command": {"k": "b", "v": 2}})
        assert out.error is not None
        self.assertEqual(out.error[0], SessionExpired.kind)  # told so, rather than given the other's answer
        self.assertIsNone(new.apply({"session": {"client": ids[0], "seq": 1}, "command": {"k": "c", "v": 2}}).error)  # one it knows goes on

    async def test_it_starts_with_its_own_first_voter_alone(self) -> None:
        d = os.path.join(self.root, "11")
        restore(framed(os.path.join(self.root, "b"), doc()), d, 11, "new", "fsync")
        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12, 13), free_ports(3))}
        s = self.fresh(11, [11, 12, 13], ports)
        with self.assertRaisesRegex(ValueError, r"whose first voter is \[11\]: .*initial_voters=\[11\]\), not \[11, 12, 13\]"):
            await s.start()
        await self.fresh(11, [11], ports).start()  # the directory was let go

    async def test_servers_that_could_lead_without_it_are_stopped(self) -> None:
        """Two new servers told that all three vote can elect one of themselves, with nothing in its log."""
        restore(framed(os.path.join(self.root, "b"), doc()), os.path.join(self.root, "11"), 11, "new", "fsync")
        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12, 13), free_ports(3))}
        for i in (12, 13):
            init_directory(os.path.join(self.root, str(i)), i, "fsync", "new")
            await self.fresh(i, [11, 12, 13], ports).start()
        two = [self.servers[i] for i in (12, 13)]
        await until(lambda: any(s.view().role == "leader" for s in two), 20)  # the worst case: they led before it came
        eleven = self.fresh(11, [11], ports)
        await eleven.start()
        await until(lambda: all(isinstance(s.failure, VotersMismatch) for s in two), 20)
        await until(lambda: eleven.view().role == "leader", 20)
        self.assertIsNone(eleven.failure)
        self.assertEqual(await eleven.read(lambda sm: dict(sm.d)), SNAP["data"]["app"]["d"])
        why = await eleven._check_hello(12, {"cluster": "new", "voters": [12, 11, 13], "dir": "0" * 32, "takes": ["origin"]})
        self.assertIn("refused server 12: its initial voters are [11, 12, 13], and it could elect a leader of its own", why or "")
        self.assertTrue(any(r["event"] == "peer_refused" and r["why"] == "voters" and r["server"] == 11 for r in self.log.all))
        self.assertIsNone(await eleven._check_hello(13, {"cluster": "new", "voters": [11], "dir": "0" * 32, "takes": ["origin"]}))

    async def strays(self, writes: int) -> tuple[dict[int, tuple[str, int]], Server]:
        """12 and 13, told that all three vote, led and wrote before 11 came; put right, and started again on the same directories."""
        restore(framed(os.path.join(self.root, "b"), doc()), os.path.join(self.root, "11"), 11, "new", "fsync")
        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12, 13), free_ports(3))}
        for i in (12, 13):
            init_directory(os.path.join(self.root, str(i)), i, "fsync", "new")
            await self.fresh(i, [11, 12, 13], ports).start()
        two = [self.servers[i] for i in (12, 13)]
        await until(lambda: any(s.view().role == "leader" for s in two), 20)
        lead = next(s for s in two if s.view().role == "leader")
        for n in range(writes):
            await lead.propose({"k": f"bad{n}", "v": n}, timeout=10)
        if writes > 20:
            for s in two:
                await s.take_snapshot()
        for s in two:
            await s.stop()
        eleven = self.fresh(11, [11], ports)
        for i in (12, 13):
            await self.fresh(i, [11], ports).start()
        await eleven.start()
        return ports, eleven

    async def test_a_server_with_entries_of_its_own_is_not_added(self) -> None:
        """Its log could match the restored one's index and term, and pass for the same: it became a voter, and led with its own."""
        _, eleven = await self.strays(12)
        await until(lambda: eleven.view().role == "leader", 20)
        with self.assertRaisesRegex(ChangeRefused, "this cluster was made from a backup, and it holds entries of another. Whichever .* starts on a directory made afresh"):
            await eleven.add_server(12, eleven.addresses[12], timeout=5)
        self.assertEqual(eleven.view().voters, (11,))
        self.assertTrue(any(r["event"] == "peer_refused" and r["why"] == "origin" and r["server"] == 11 for r in self.log.all))
        await self.servers[12].stop()
        shutil.rmtree(os.path.join(self.root, "12"))  # as it was told
        init_directory(os.path.join(self.root, "12"), 12, "fsync", "new")
        twelve = self.fresh(12, [11], eleven.addresses)
        await twelve.start()
        await eleven.add_server(12, eleven.addresses[12], timeout=20)
        await until(lambda: twelve.view().voters == (11, 12), 20)
        self.assertEqual(cast(Store, twelve.state_machine).d, SNAP["data"]["app"]["d"])
        self.assertEqual(twelve._holds_of(), eleven._holds_of())

    async def test_servers_that_lead_each_other_do_not_overwrite_it(self) -> None:
        """They have a snapshot that says all three vote, and so elect one of themselves however they are started: it sent 11 its state."""
        _, eleven = await self.strays(30)
        two = [self.servers[i] for i in (12, 13)]
        await until(lambda: any(s.view().role == "leader" for s in two) and eleven.view().role == "leader", 20)
        await asyncio.sleep(1.5)
        self.assertEqual((eleven.view().voters, cast(Store, eleven.state_machine).d), ((11,), SNAP["data"]["app"]["d"]))
        self.assertIsNone(eleven.failure)

    async def test_whose_entries_a_peer_holds(self) -> None:
        d = os.path.join(self.root, "11")
        restore(framed(os.path.join(self.root, "b"), doc()), d, 11, "new", "fsync")
        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12, 13), free_ports(3))}
        eleven = self.fresh(11, [11], ports)
        await eleven.start()
        init_directory(os.path.join(self.root, "12"), 12, "fsync", "new")
        empty = self.fresh(12, [11], ports)
        await empty.start()
        mine, new = eleven._holds_of(), ["addresses", "origin"]
        assert mine
        self.assertIsNone(empty._holds_of())
        for hello, why in (({"origin": mine, "takes": new}, None), ({"takes": new}, None), ({"takes": ["addresses"]}, "runs an older version"), ({"takes": 1}, "runs an older version"),
                           ({}, "runs an older version"), ({"origin": "", "takes": new}, "holds entries of another. Whichever"), ({"origin": "ab" * 16, "takes": new}, "restored for one server alone")):
            with self.subTest(hello):
                said = eleven._check_origin(13, hello)
                self.assertIsNone(said) if why is None else self.assertIn(why, said or "")
                self.assertIsNone(empty._check_origin(13, hello))  # it may join any
        with mock.patch.object(empty, "_holds_of", lambda: ""):
            self.assertIn("this server holds entries of another", empty._check_origin(11, {"origin": mine, "takes": new}) or "")
            self.assertIsNone(empty._check_origin(13, {"origin": "", "takes": new}))
            self.assertIsNone(empty._check_origin(13, {}))

    async def test_the_origin_outlives_snapshots(self) -> None:
        """Of the first server and of one added, which has it from the first one's snapshot, over more snapshots and a restart."""
        restore(framed(os.path.join(self.root, "b"), doc()), os.path.join(self.root, "11"), 11, "new", "fsync")
        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12), free_ports(2))}
        init_directory(os.path.join(self.root, "12"), 12, "fsync", "new")
        eleven, twelve = self.fresh(11, [11], ports), self.fresh(12, [11], ports)
        await eleven.start()
        await twelve.start()
        origin = eleven._holds_of()
        self.assertRegex(origin or "", "^[0-9a-f]{32}$")
        await until(lambda: eleven.view().role == "leader", 20)
        await eleven.add_server(12, timeout=20)
        await until(lambda: twelve.view().voters == (11, 12) == eleven.view().voters, 20)
        await eleven.propose({"k": "c", "v": 1}, timeout=10)
        upto = eleven.view().last_applied
        for i in (12, 11):
            s = self.servers[i]
            await until(lambda: s.view().last_applied >= upto, 10)
            await s.take_snapshot()
            await s.stop()
            again = self.fresh(i, [11], ports)
            await again.start()
            self.assertEqual(again._holds_of(), origin)
        lead = await self.led()
        await lead.propose({"k": "d", "v": 1}, timeout=20)  # they take each other

    async def test_a_hello_is_made_again_once_there_are_entries(self) -> None:
        """At once, and without a word: nothing sent after the first entry goes out under a hello that said there were none."""
        two, seen = free_ports(2), list[tuple[Any, list[str]]]()

        async def peer(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            kinds: list[str] = []
            try:
                hello = await transport.read_frame(r, transport.HELLO_MAX)
                assert hello is not None
                seen.append((hello.get("origin"), kinds))
                while (msg := await transport.read_frame(r, 1 << 20)) is not None:
                    kinds.append(msg["type"])
            except (asyncio.IncompleteReadError, ConnectionError):
                pass
            finally:
                w.close()

        srv = await asyncio.start_server(peer, "127.0.0.1", two[1])
        self.addCleanup(srv.close)
        self.addrs, self.voters = {1: ("127.0.0.1", two[0]), 2: ("127.0.0.1", two[1])}, [1, 2]
        one = self.server(1)
        gone: list[Any] = []
        one.transport.backoff_min = one.transport.backoff_max = 30.0  # so that a wait would show
        await one.start()
        one.transport.on_gone = lambda *a: gone.append(a)
        await until(lambda: bool(seen and seen[0][1]), 10)
        self.assertEqual((seen[0][0], set(seen[0][1]) <= {"RequestVote", "PreVote"}), (None, True))
        term = one.view().term + 5
        one._on_message(2, {"type": "AppendEntries", "term": term, "leaderId": 2, "prevLogIndex": 0, "prevLogTerm": 0, "leaderCommit": 0, "round": 1,
                            "entries": [{"term": term, "command": {"command": {"k": "a", "v": 1}}}]})
        await until(lambda: len(seen) > 1 and "AppendEntriesReply" in seen[1][1], 10)
        self.assertEqual((seen[1][0], "AppendEntriesReply" in seen[0][1], gone), ("", False, []))
        await asyncio.sleep(0.1)
        self.assertEqual(len(seen), 2)  # once

    async def test_a_peer_taken_while_empty_is_judged_again(self) -> None:
        """One that came when this server held nothing sends on over the same connection once it holds some."""
        ports = {i: ("127.0.0.1", p) for i, p in zip((11, 12, 13), free_ports(3))}
        init_directory(os.path.join(self.root, "12"), 12, "fsync", "new")
        s = self.fresh(12, [11], ports)
        await s.start()
        for i, origin in ((11, "ab"), (13, "")):
            self.assertIsNone(await s._check_hello(i, {"cluster": "new", "voters": [11], "dir": str(i) * 16, "takes": ["origin"], "origin": origin}))
        with mock.patch.object(s._node(), "on_message") as took:
            async def heard(i: int) -> list[Any]:
                took.reset_mock()
                s._on_message(i, {"type": "TimeoutNow", "term": 9, "leaderId": i})
                await asyncio.sleep(0.05)
                return [c.args[0] for c in took.call_args_list]

            self.assertEqual((await heard(11), await heard(13)), ([11], [13]))
            s._enqueue(lambda: setattr(s, "_origin", "ab"))  # as 11's snapshot makes it
            self.assertEqual((await heard(13), await heard(11), await heard(13)), ([], [11], []))
            self.assertEqual((list(s._unjudged), s.heard_at[13] < s.heard_at[11]), ([13], True))


if __name__ == "__main__":
    unittest.main()
