"""An older copy of a data directory (DECISIONS.md, "An older copy of a directory"): a server started on a
restored backup stops once a peer that heard it hold more says so."""

import asyncio
import errno
import logging
import os
import random
import shutil
import tempfile
import threading
import time
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import server, storage, transport
from raft_kv.errors import OutcomeUnknown
from raft_kv.heard import Heard, heard_in, lost, most
from raft_kv.server import OldDirectory, Server
from raft_kv.storage import Storage, StorageError, encode_frame, init_directory
from raft_kv.transport import Transport, encode

from .test_server import Cluster, Gate
from .test_transport import free_ports, until


class HeardTest(unittest.TestCase):
    def test_what_each_message_shows_its_sender_holds(self) -> None:
        cases: list[tuple[dict[str, Any], Optional[Heard]]] = [
            ({"type": "RequestVote", "candidateId": 2, "lastLogIndex": 9, "lastLogTerm": 3}, Heard(5, 0, 2)),
            ({"type": "RequestVote", "candidateId": 2, "lastLogIndex": 9, "lastLogTerm": 3, "preVote": True}, None),
            ({"type": "RequestVoteReply", "voteGranted": True}, Heard(5, 0, 1)),
            ({"type": "RequestVoteReply", "voteGranted": False}, Heard(5)),
            ({"type": "RequestVoteReply", "voteGranted": True, "preVote": True}, None),
            # A leader's entries may not be on its own disk yet (prevLogIndex, entries): only its commits are.
            ({"type": "AppendEntries", "leaderId": 2, "prevLogIndex": 9, "prevLogTerm": 1,
              "entries": [{"term": 5, "command": 1}], "leaderCommit": 7, "round": 1}, Heard(5, 7, 2)),
            ({"type": "AppendEntriesReply", "success": True, "matchIndex": 8, "round": 1}, Heard(5, 8)),
            ({"type": "AppendEntriesReply", "success": False, "matchIndex": 8, "round": 1}, Heard(5)),
            ({"type": "InstallSnapshot", "leaderId": 2, "lastIncludedIndex": 6}, Heard(5, 6, 2)),
            ({"type": "InstallSnapshotReply", "matchIndex": 4, "lastIncludedIndex": 6, "offset": 0}, Heard(5, 4)),
            ({"type": "TimeoutNow", "leaderId": 2}, Heard(5, 0, 2)),
            ({"type": "ReadIndex", "id": 1}, Heard(5)),
            ({"type": "ReadIndexReply", "id": 1, "index": 12}, Heard(5)),
        ]
        for msg, want in cases:
            with self.subTest(**msg):
                self.assertEqual(heard_in(1, 2, {"term": 5, **msg}), want)

    def test_two_things_heard_make_the_most_of_both_in_either_order(self) -> None:
        for a, b, want in ((Heard(2, 9, 1), Heard(3), Heard(3)), (Heard(3, 4), Heard(3, 7), Heard(3, 7)),
                           (Heard(3, 4), Heard(3, 0, 2), Heard(3, 4, 2)), (Heard(3, 4, 2), Heard(3, 7), Heard(3, 7, 2)),
                           (Heard(3, 4, 0), Heard(3, 5), Heard(3, 5, 0)), (Heard(3, 4), Heard(3, 4), Heard(3, 4))):
            with self.subTest(a=a, b=b):
                self.assertEqual((most(a, b), most(b, a)), (want, want))
        self.assertEqual(most(None, Heard(1)), Heard(1))

    def test_what_a_directory_has_lost(self) -> None:
        opened = Heard(5, 10, 2)
        # As much as it held when opened, less, or an earlier term, of which it cannot say.
        for h in (opened, Heard(5, 10), Heard(5, 9, 2), Heard(5), Heard(4, 99, 3), Heard(4)):
            for said in (None, Heard(h.term, 3)):
                with self.subTest(h=h, said=said):
                    self.assertIsNone(lost(h, opened, said))
        # What it has said since counts, in the term it was opened in and in later ones.
        self.assertIsNone(lost(Heard(5, 12, 2), opened, Heard(5, 12)))
        self.assertIsNone(lost(Heard(5, 10, 3), Heard(5, 10), Heard(5, 0, 3)))
        self.assertIsNone(lost(Heard(7, 12, 0), opened, Heard(7, 12, 0)))
        self.assertIsNone(lost(Heard(7), opened, Heard(7, 12, 0)))
        self.assertIsNone(lost(Heard(0), Heard(0), None))
        self.assertEqual(lost(Heard(6), opened, None),
                         "it had reached term 6, and this directory, in term 5 when it was opened, has not told it so")
        self.assertEqual(lost(Heard(5, 11, 2), opened, None), "in term 5 it held the log up to index 11, and this directory held it up to 10")
        self.assertEqual(lost(Heard(5, 13), opened, Heard(5, 12)), "in term 5 it held the log up to index 13, and this directory held it up to 12")
        self.assertEqual(lost(Heard(7, 1), opened, Heard(7)), "in term 7 it held the log up to index 1, and this directory held it up to 0")
        self.assertEqual(lost(Heard(5, 10, 0), opened, None), "in term 5 it voted for server 0, and this directory had a vote for 2")
        self.assertEqual(lost(Heard(5, 0, 0), Heard(5), None), "in term 5 it voted for server 0, and this directory had no vote")


class HeardStorageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.d = os.path.join(self.root, "n")
        self.dir_id = init_directory(self.d, 1, "fsync")

    def opened(self) -> Storage:
        s = Storage(self.d, 1, "fsync")
        self.addCleanup(s.close)
        s.open()
        return s

    def test_what_was_heard_is_kept_and_replaced(self) -> None:
        s = self.opened()
        kept = {2: ("a" * 32, Heard(3, 9, None)), 0: ("b" * 32, Heard(4, 0, 2))}
        self.assertEqual(s.heard, {})
        self.assertFalse(os.path.exists(os.path.join(self.d, "HEARD")))
        with mock.patch.object(storage, "_full_sync", wraps=storage._full_sync) as full, \
                mock.patch.object(storage, "_sync_dir", wraps=storage._sync_dir) as entry:
            s.remember_heard(kept)
        self.assertEqual((full.call_count, entry.call_count), (2, 1))  # durable: the file, then its name
        s.close()
        s = self.opened()
        self.assertEqual(s.heard, kept)
        self.assertIsInstance(s.heard[2][1], Heard)
        s.remember_heard({2: ("a" * 32, Heard(5, 1, 2))})
        s.close()
        self.assertEqual(self.opened().heard, {2: ("a" * 32, Heard(5, 1, 2))})

    def test_a_closed_directory_takes_neither(self) -> None:
        s = self.opened()
        s.close()
        with self.assertRaisesRegex(StorageError, "storage is not open"):
            s.remember_heard({2: ("a" * 32, Heard(1))})
        with self.assertRaisesRegex(StorageError, "storage is not open"):
            s.mark_old("x")
        self.assertEqual({"HEARD", "OLD"} & set(os.listdir(self.d)), set())

    def test_a_damaged_heard_is_refused(self) -> None:
        def doc(entry: str, key: str = "2") -> bytes:
            return ('{"heard":{"%s":%s}}' % (key, entry.replace("D", '"' + "a" * 32 + '"'))).encode()

        good = encode_frame(doc('[D,3,9,null],"0":[D,4,0,2]'))
        docs = [b"null", b"[]", b"{}", b'{"heard":[]}', b"{", doc("[D,1,1,null]", "02"), doc("[D,1,1]"), doc("[D,1,1,null,1]"), doc("{}"),
                doc("[D,-1,1,null]"), doc("[D,1,true,null]"), doc('[D,1,1,"3"]'), doc("[D,1,1,-1]"), doc("[D,1.5,1,null]"),
                doc("[3,1,1,null]"), doc('["a",1,1,null]')]
        for raw in [encode_frame(d) for d in docs] + [b"", good[:-1], good + b"x", good + good]:
            with self.subTest(raw=raw):
                with open(os.path.join(self.d, "HEARD"), "wb") as f:
                    f.write(raw)
                with self.assertRaisesRegex(StorageError, f"^{self.d}: HEARD is damaged. .* deleting it forgets that$"):
                    self.opened()
        with open(os.path.join(self.d, "HEARD"), "wb") as f:
            f.write(good)
        self.assertEqual(self.opened().heard, {2: ("a" * 32, Heard(3, 9, None)), 0: ("a" * 32, Heard(4, 0, 2))})  # and was let go each time

    def test_a_directory_marked_old_does_not_open_or_take_a_name_even_with_the_mark_damaged(self) -> None:
        s = self.opened()
        s.mark_old("server 2 heard more")
        s.close()
        with self.assertRaisesRegex(StorageError, f"^{self.d} was found to be an older copy of server 1's directory: server 2 heard "
                                    "more. If the directory it was copied from is still there, start the server on that one. If "
                                    "not, remove the server from the cluster and add the machine under a new id"):
            self.opened()
        with self.assertRaisesRegex(StorageError, "older copy"):
            storage.name_directory(self.d, 1, "orders", sync_mode="fsync")
        with self.assertRaisesRegex(StorageError, "initialized already"):
            init_directory(self.d, 1, "fsync")
        for raw in (b"", encode_frame(b"null"), encode_frame(b'{"why":7}')):
            with open(os.path.join(self.d, "OLD"), "wb") as f:
                f.write(raw)
            with self.assertRaisesRegex(StorageError, f"^{self.d} was found to be an older copy of server 1's directory. If "):
                self.opened()


class HeardHelloTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_hello_says_what_was_heard_of_the_server_it_dials_and_a_bad_one_is_refused(self) -> None:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2, 3), free_ports(3))}
        hellos: list[dict[str, Any]] = []
        errors: list[str] = []

        async def check(peer: int, hello: dict[str, Any]) -> Optional[str]:
            hellos.append(hello)
            return None

        a = Transport(1, addrs, lambda *_: None, on_error=errors.append)
        a.check_peer = check
        await a.start()
        self.addAsyncCleanup(a.stop)
        one: dict[str, Any] = {"dir": "ab", "term": 1, "last": 0, "vote": 3}
        for heard in ([one, {**one, "term": 2}], [one], []):
            b = Transport(2, addrs, lambda *_: None)
            asked: list[int] = []

            def heard_of(p: int, heard: list[dict[str, Any]] = heard) -> list[dict[str, Any]]:
                asked.append(p)
                return heard

            b.heard_of = heard_of
            await b.start()
            n = len(hellos)
            await until(lambda: len(hellos) > n and 1 in asked)
            await b.stop()
            self.assertEqual([hellos[-1][k] for k in ("heard", "since") if k in hellos[-1]], heard)
            self.assertEqual("heard" in hellos[-1], bool(heard))
        good = {"dir": "ab", "term": 1, "last": 0, "vote": None}
        n = len(hellos)
        bad: list[Any] = [None, 1, [], {}, {**good, "dir": 1}, {**good, "term": -1}, {**good, "term": True}, {**good, "last": None},
                          {**good, "last": 1.0}, {**good, "vote": "2"}, {**good, "vote": -1}, {**good, "vote": False}]
        for key, v, refused in [("heard", v, True) for v in bad] + [("since", v, True) for v in bad[:3]] + [
                ("heard", good, False), ("since", good, False), ("heard", {k: x for k, x in good.items() if k != "vote"}, False)]:
            with self.subTest(key=key, heard=v):
                del errors[:]
                r, w = await asyncio.open_connection(*addrs[1])
                w.write(encode({"raft": a.version, "from": 3, key: v}))
                await w.drain()
                if refused:
                    w.write_eof()
                    self.assertIn(b"this server cannot read its hello", await asyncio.wait_for(r.read(), 5))
                    self.assertRegex(errors[0], "^rejected a connection with hello ")
                    self.assertEqual(len(hellos), n)
                else:
                    await until(lambda: len(hellos) > n)
                    n = len(hellos)
                w.close()


    async def test_what_was_heard_while_it_connected_is_told(self) -> None:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        hellos: list[dict[str, Any]] = []

        async def check(peer: int, hello: dict[str, Any]) -> Optional[str]:
            hellos.append(hello)
            return None

        a, b = Transport(1, addrs, lambda *_: None), Transport(2, addrs, lambda *_: None)
        a.check_peer = check
        heard: list[dict[str, Any]] = []
        b.heard_of = lambda p: list(heard)
        real = asyncio.open_connection

        async def connect(host: str, port: int) -> Any:
            conn = await real(host, port)
            if port == addrs[1][1]:
                heard[:] = [{"dir": "ab", "term": 1, "last": 0, "vote": None}]
            return conn

        await a.start()
        self.addAsyncCleanup(a.stop)
        with mock.patch.object(asyncio, "open_connection", connect):
            await b.start()
            self.addAsyncCleanup(b.stop)
            await until(lambda: len(hellos) > 0)
        self.assertEqual(hellos[0].get("heard"), heard[0])

    async def test_the_wait_to_dial_again_ends_only_once_the_peer_has_started(self) -> None:
        addrs = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        a = Transport(1, addrs, lambda *_: None, backoff_min=30, backoff_max=30)
        await a.start()
        self.addAsyncCleanup(a.stop)
        peer = a._peers[2]
        await asyncio.sleep(0.1)  # nobody there: it waits
        with mock.patch.object(asyncio, "open_connection", wraps=asyncio.open_connection) as dial:
            for _ in range(5):
                a.send(2, {"type": "ReadIndex", "term": 1, "id": 1})
                await asyncio.sleep(0.02)
            self.assertEqual(dial.call_count, 0)
        b = Transport(2, addrs, lambda *_: None)
        await b.start()
        self.addAsyncCleanup(b.stop)
        await until(lambda: peer.connects == 1)


class OldDirectoryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.c = Cluster([1, 2, 3], self.root)

        async def stop() -> None:
            for i in list(self.c.servers):
                await self.c.stop(i)

        self.addAsyncCleanup(stop)

    def dir(self, i: int) -> str:
        return os.path.join(self.root, str(i))

    def copy(self, i: int, to: str = "backup") -> None:
        shutil.copytree(self.dir(i), os.path.join(self.root, to))

    def restore(self, i: int, frm: str = "backup") -> None:
        shutil.rmtree(self.dir(i))
        shutil.copytree(os.path.join(self.root, frm), self.dir(i))

    async def lead(self, i: int) -> Server:
        s = self.c.servers[i]

        async def push() -> None:
            while s.view().role != "leader":
                now = [x for x in self.c.servers.values() if x.view().role == "leader"]
                if now:
                    await now[0].transfer_leadership(i)
                else:
                    s._set_timer("election", 0)
                await asyncio.sleep(0.1)

        await asyncio.wait_for(push(), 10)
        await until(lambda: all(x.view().leader_id == i for x in self.c.servers.values()))
        return s

    async def all_at(self, n: int) -> None:
        await until(lambda: all(s.view().commit_index == n and s.view().last_log_index == n for s in self.c.servers.values()))
        # And the leader has heard it from each. Two of three commit an entry, so a server whose disk is slow could be stopped
        # before it had said that it holds it, and then nobody could tell its copy from before.
        lead = next(s for s in self.c.servers.values() if s.view().role == "leader")
        await until(lambda: all(i in lead._heard and lead._heard[i][1].last >= n for i in self.c.servers if i != lead.id))

    async def running(self) -> Server:
        """Three servers, 2 leading, z=0 on every disk."""
        for i in self.c.ids:
            await self.c.start(i)
        s = await self.lead(2)
        await s.propose({"k": "z", "v": 0})
        await self.all_at(s.view().last_log_index)
        return s

    async def stops(self, i: int, why: str) -> None:
        """Server i, started on an older copy, stops with `why`, votes for no one meanwhile, and stays stopped."""
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            s = await self.c.start(i)
            await until(lambda: s.failure is not None and s._stopped is not None)
            assert s._stopped is not None
            await s._stopped
        self.assertIsInstance(s.failure, OldDirectory)
        self.assertRegex(str(s.failure), rf"^this data directory \({self.dir(i)}\) is an older copy of server {i}'s, a restored backup say\. "
                         rf"Server \d heard from it since: {why}.*\. .* This server stops, and does not start on this directory again\. If the")
        self.assertEqual([(r.getMessage(), r.exc_info) for r in logs.records], [(f"server {i}: {s.failure}", None)])
        del self.c.servers[i]
        with self.assertRaisesRegex(StorageError, rf"older copy of server {i}'s directory: server \d heard from it since: {why}.*\. If"):
            await self.c.start(i)

    async def test_a_confirmed_write_is_not_lost_to_a_server_on_a_backup_without_it(self) -> None:
        # Before: a=1, confirmed by servers 1 and 2 with 3 down, was gone once 1 came back without
        # it and it and 3 made a majority with 2 down.
        two = await self.running()
        await self.c.stop(3)
        self.copy(1)  # while it runs, as a filesystem's snapshot is taken: same run, same term
        await two.propose({"k": "a", "v": 1})
        n = two.view().last_log_index
        await until(lambda: self.c.servers[1].view().commit_index == n)
        await self.c.stop(1)
        self.restore(1)
        await self.stops(1, f"in term {two.view().term} it held the log up to index {n}, and this directory held it up to {n - 1}")
        await self.c.stop(2)
        with self.assertRaisesRegex(StorageError, "older copy"):
            await self.c.start(1)  # with nobody up to tell it: it knows
        await self.c.start(3)
        await self.c.start(2)
        self.assertEqual(await self.c.read(lambda sm: dict(sm.d)), {"z": 0, "a": 1})

    async def test_a_backup_from_an_earlier_term_is_found_by_either_peer(self) -> None:
        for knows in (2, 3):  # the leader, and a follower the other has only voted with
            with self.subTest(knows=knows):
                self.root = os.path.join(self.root, str(knows))
                self.c = Cluster([1, 2, 3], self.root)
                two = await self.running()
                self.copy(1)
                await self.lead(1)
                two = await self.lead(2)
                t = two.view().term
                # Stopped before 2 had heard it in this term, 1 would be told of the term before (CI, and 6 of 32 runs with slow syncs).
                await until(lambda: two._heard[1][1].term == t)
                for i in (1, 5 - knows):
                    await self.c.stop(i)
                self.restore(1)
                await self.stops(1, f"it had reached term {t}, and this directory, in term \\d when it was opened" if knows == 2 else "it had reached term")
                await self.c.stop(knows)

    async def test_a_copy_whose_own_hello_does_not_come_is_told_before_it_answers(self) -> None:
        # Server 2 dials it knowing only of the run before. It said what it had heard before that run
        # began: nothing, or too little. The copy was taken, and answered 2, until its own hello came
        # (CI, macOS: it stopped for the index it had just told 2, not for the term it had lost).
        real = transport._Peer.run

        async def cut_off(peer: Any) -> None:
            if peer.t.id != 1:
                await real(peer)

        for restarted in (False, True):  # 1's run before: the first 2 heard of, or one 2 has a claim about
            with self.subTest(restarted=restarted):
                self.root = os.path.join(self.root, str(restarted))
                self.c = Cluster([1, 2, 3], self.root)
                two = await self.running()
                if restarted:
                    await self.c.stop(1)
                    await self.c.start(1)
                    await until(lambda: two._claims.get(1) is not None)
                self.copy(1)
                await two.propose({"k": "a", "v": 1})
                n = two.view().last_log_index
                await self.all_at(n)
                await until(lambda: two._heard[1][1].last == n)
                await self.c.stop(1)
                self.restore(1)
                with mock.patch.object(transport._Peer, "run", cut_off), \
                        mock.patch.object(Server, "_tell", autospec=True, side_effect=Server._tell) as tell:
                    await self.stops(1, f"in term {two.view().term} it held the log up to index {n}, and this directory held it up to {n - 1}")
                self.assertEqual([c.args[1:] for c in tell.call_args_list if c.args[0].id == 1], [])
                for i in (2, 3):
                    await self.c.stop(i)

    async def test_a_running_server_is_not_stopped_by_its_own_words(self) -> None:
        two = await self.running()
        await self.c.stop(1)
        one = await self.c.start(1)
        await until(lambda: two._claims.get(1) is not None)  # so what this run says is told apart, as "since"
        hellos: list[dict[str, Any]] = []
        check = one._check_hello

        async def seen(peer: int, hello: dict[str, Any]) -> Optional[str]:
            hellos.append(hello)
            return await check(peer, hello)

        one.transport.check_peer = seen
        await self.c.stop(3)

        def told() -> list[int]:
            return [h["since"]["last"] for h in hellos if "since" in h]

        for v in range(5):  # dialed again as it runs, each time after it has said more
            await two.propose({"k": "a", "v": v})
            n = two.view().last_log_index  # which 1 has confirmed, with 3 down
            self.assertGreater(n, one._opened.last)
            two.transport._peers[1].redial()
            await until(lambda: n in told())  # 2 may also have dialed again by itself, having heard 1 start
        await two.propose({"k": "a", "v": 9})
        self.assertIsNone(one.failure)

    async def test_either_of_the_two_things_told_can_find_a_copy(self) -> None:
        await self.running()
        one = self.c.servers[1]
        fine = {"dir": one.storage.dir_id, "term": one.view().term, "last": 0, "vote": None}
        lost_it = {**fine, "last": 99}
        with mock.patch.object(one, "_fail") as fail, mock.patch.object(one.storage, "mark_old"):
            for hello, found in (({"heard": fine, "since": fine}, False), ({"heard": lost_it, "since": fine}, True),
                                 ({"heard": fine, "since": lost_it}, True), ({"since": lost_it}, True)):
                with self.subTest(hello=hello):
                    fail.reset_mock()
                    why = await one._check_hello(2, {"dir": self.c.servers[2].storage.dir_id, **hello})
                    self.assertEqual((why is not None, fail.call_count), (found, int(found)))

    async def test_a_forgotten_vote_alone_is_found(self) -> None:
        two = await self.running()
        term = two.view().term
        await self.c.stop(1)
        s = Storage(self.dir(1), 1, "fsync")
        s.open()
        s.persist({"termVote": {"currentTerm": term + 1, "votedFor": None}})  # in the next term, its vote not cast yet
        s.sync()
        s.close()
        # Server 2 has its vote for that term.
        two._heard[1] = (two._heard[1][0], Heard(term + 1, 0, 2))
        await self.stops(1, f"in term {term + 1} it voted for server 2, and this directory had no vote")

    async def test_what_a_peer_heard_outlives_the_peers_own_restart(self) -> None:
        two = await self.running()
        self.copy(1)
        await two.propose({"k": "a", "v": 1})
        await self.all_at(two.view().last_log_index)
        for i in (1, 2, 3):  # the whole cluster goes down, and 1 comes back on its backup
            await self.c.stop(i)
        self.restore(1)
        await self.c.start(2)
        await self.stops(1, "in term")

    async def test_a_peer_waiting_to_dial_again_does_so_once_the_copy_is_up(self) -> None:
        # Slept out, that wait (up to 1 s by default) let the copy vote first: a=1 was lost in 17 of 30 runs
        # with server 2, which knows, up all the while.
        self.c.transport.update(backoff_min=30, backoff_max=30)
        two = await self.running()
        await self.c.stop(3)
        self.copy(1)
        await two.propose({"k": "a", "v": 1})
        await self.c.stop(1)
        self.restore(1)
        await asyncio.sleep(0.2)  # server 2 has tried to dial, and waits
        await self.stops(1, "in term")

    async def test_a_copy_that_reached_a_later_term_first_is_still_found(self) -> None:
        # The one that knows comes back only after the copy has voted: the write may be gone, and it is said.
        two = await self.running()
        await self.c.stop(3)
        self.copy(1)
        await two.propose({"k": "a", "v": 1})
        n, t = two.view().last_log_index, two.view().term
        for i in (1, 2):
            await self.c.stop(i)
        self.restore(1)
        one = await self.c.start(1)
        await self.c.start(3)
        three = await self.lead(3)
        for v in range(3):  # its log is as long again, and longer
            await three.propose({"k": "b", "v": v})
        self.assertGreater(one.view().term, t)
        await self.c.start(2)
        await until(lambda: one.failure is not None)
        self.assertRegex(str(one.failure), f"Server 2 heard from it since: in term {t} it held the log up to index {n}, and this directory held it up to {n - 1}")

    async def test_what_a_new_run_is_told_is_what_its_runs_before_said(self) -> None:
        # A copy that leads sends its own messages, of a later term, as soon as its hello is taken: heard first,
        # they replaced what it was about to be told (half the copies that led, in the review's runs).
        two = await self.running()
        one = self.c.servers[1]
        d, h = two._heard[1]
        before: dict[str, Any] = {"dir": d, **h._asdict()}
        self.assertEqual(two._heard_of(1), [before])  # its run began before anything was heard of it
        self.assertEqual(before["vote"], 2)
        hello: dict[str, Any] = {"dir": one.storage.dir_id, "boot": one.transport.boot + 1}
        self.assertIsNone(await two._check_hello(1, hello))
        two._on_message(1, {"type": "RequestVoteReply", "term": before["term"] + 2, "voteGranted": False})
        self.assertEqual(two._heard[1][1], Heard(before["term"] + 2))
        said = {**before, "term": before["term"] + 2, "last": 0, "vote": None}
        self.assertEqual(two._heard_of(1), [before, said])  # and what this run said, should another be up by now
        self.assertIsNone(await two._check_hello(1, hello))  # the same run again: still
        self.assertEqual(two._heard_of(1), [before, said])
        self.assertIsNone(await two._check_hello(1, {**hello, "boot": hello["boot"] + 1}))  # the next one is told of this one
        self.assertEqual(two._heard_of(1), [said])
        self.assertIsNotNone(await two._check_hello(1, {"dir": "f" * 32, "boot": 7}))  # refused: told nothing new
        self.assertEqual(two._boots[1], hello["boot"] + 1)
        self.assertIsNone(await two._check_hello(1, {"dir": one.storage.dir_id}))  # no boot, from an older server
        self.assertEqual(two._boots[1], hello["boot"] + 1)

    async def test_what_was_heard_of_one_directory_is_not_held_against_another(self) -> None:
        two = await self.running()
        one = self.c.servers[1]
        self.assertEqual(two._heard[1][0], one.storage.dir_id)
        two._heard[1] = ("f" * 32, Heard(99, 99, 3))  # heard of the one before, its id since forgotten
        await two.propose({"k": "a", "v": 1})
        await until(lambda: two._heard[1] == (one.storage.dir_id, Heard(one.view().term, one.view().last_log_index)))
        del two.storage.peers[3]  # nor is anything heard of a directory not on record
        del two._heard[3]
        await two.propose({"k": "a", "v": 2})
        await until(lambda: two._node()._match_index[3] == two.view().last_log_index)  # it has answered
        self.assertNotIn(3, two._heard)
        self.assertEqual(two._heard_of(3), [])

    async def test_what_was_told_in_terms_long_past_is_dropped_and_not_judged(self) -> None:
        await self.running()
        s = self.c.servers[3]
        t0 = s.view().term
        with mock.patch.object(server, "TOLD_TERMS", 3), mock.patch.object(s.transport, "send"):
            for t in range(t0 + 1, t0 + 6):
                s._tell(1, {"type": "ReadIndex", "term": t, "id": 1})
            s._tell(1, {"type": "ReadIndex", "term": t0, "id": 1})  # one held back since then
        self.assertEqual(sorted(s._told[1]), [t0 + 3, t0 + 4, t0 + 5])
        d = {"dir": s.storage.dir_id, "last": 0, "vote": None}
        for t in range(t0 + 6):
            self.assertIsNone(s._check_heard(1, {**d, "term": t}))
        self.assertIsNone(s._check_heard(1, {**d, "term": t0 + 2, "last": 99}))
        self.assertIn("term", s._check_heard(1, {**d, "term": t0 + 3, "last": 1}) or "")

    async def test_the_stop_waits_for_the_mark_but_not_for_a_hung_write_of_what_was_heard(self) -> None:
        await self.running()
        one, two = self.c.servers[1], self.c.servers[2]
        real = one.storage.mark_old

        def slow(why: str) -> None:
            time.sleep(0.3)
            real(why)

        with mock.patch.object(one.storage, "mark_old", slow):
            one._heard = dict(one.storage.heard)  # nothing else to write, whose wait would cover for the mark's
            one._check_heard(2, {"dir": one.storage.dir_id, "term": 99, "last": 0, "vote": None})
            await self.c.stop(1)
        self.assertTrue(os.path.exists(os.path.join(self.dir(1), "OLD")))
        assert one._heard_timer is not None
        self.assertTrue(one._heard_timer.cancelled())
        hung = threading.Event()
        with mock.patch.object(server, "HEARD_WAIT", 0.2), \
                mock.patch.object(two.storage, "remember_heard", side_effect=lambda _: hung.wait(20)) as write:
            two._write_heard()
            first = two._heard_write
            two._write_heard()
            self.assertIs(two._heard_write, first)  # still at it: no second one queues behind
            try:
                await until(lambda: write.call_count == 1)
                await asyncio.wait_for(self.c.stop(2), 3)
            finally:
                hung.set()

    async def test_the_same_directory_moved_or_copied_whole_is_taken_back(self) -> None:
        two = await self.running()
        await self.c.stop(1)
        self.copy(1)
        await two.propose({"k": "a", "v": 1})  # what it misses while down, it never held
        self.restore(1)
        with self.assertNoLogs("raft_kv.server", logging.WARNING):
            one = await self.c.start(1)
            await until(lambda: one.state_machine.d == {"z": 0, "a": 1})  # type: ignore[attr-defined]
            for i in (3, 2, 1):
                await self.c.stop(i)
                await self.c.start(i)
                await self.c.propose({"k": "b", "v": i})
        self.assertTrue(all(s.failure is None for s in self.c.servers.values()))

    async def test_only_what_was_heard_from_this_directory_counts(self) -> None:
        two = await self.running()
        one = self.c.servers[1]
        more = {"dir": one.storage.dir_id, "term": one.view().term + 1, "last": 0, "vote": None}
        now = {**more, "term": one.view().term, "last": one.view().last_log_index}
        for heard in (None, {**more, "dir": "f" * 32}, now, {**now, "vote": 2}):
            self.assertIsNone(one._check_heard(2, heard))
        # Of another cluster, or with voters that stop this server, a peer is refused before.
        one.transport.cluster = "orders"
        self.assertRegex(await one._check_hello(2, {"cluster": "billing", "heard": more}) or "", "it is in cluster 'billing'")
        one.transport.cluster = None
        self.assertTrue(one.running)
        holds = [{"dir": one.storage.dir_id, "term": one.view().term, "last": one.view().last_log_index, "vote": 2}]
        self.assertEqual(two._heard_of(1), holds)
        await two._check_hello(1, {"dir": one.storage.dir_id, "boot": 1})
        self.assertEqual(two._heard_of(1), holds)  # not twice
        self.assertEqual(two._heard_of(9), [])
        # Found twice, it fails once, and the peer is refused each time.
        whys = [await one._check_hello(p, {"dir": "e" * 32, "heard": more}) for p in (2, 9)]
        self.assertTrue(all("older copy" in (w or "") for w in whys))
        self.assertRegex(str(one.failure), "Server 2 heard from it")
        self.assertNotIn(9, one.storage.peers)

    async def test_what_was_heard_is_written_when_it_changes_and_a_failure_is_said_once(self) -> None:
        with mock.patch.object(server, "HEARD_EVERY", 0.02):
            two = await self.running()
            await until(lambda: two.storage.heard == two._heard and set(two._heard) == {1, 3})
            with mock.patch.object(two.storage, "remember_heard", wraps=two.storage.remember_heard) as write:
                await asyncio.sleep(0.2)
                self.assertEqual(write.call_count, 0)  # idle, nothing is written
            full = OSError(errno.EIO, "no")
            with self.assertLogs("raft_kv.server", logging.WARNING) as logs, \
                    mock.patch.object(two.storage, "remember_heard", side_effect=full) as write:
                await two.propose({"k": "a", "v": 1})
                await until(lambda: write.call_count >= 4)
            self.assertEqual(len(logs.records), 1)
            self.assertRegex(logs.records[0].getMessage(), "^server 2: could not record what its peers hold, .*: .*no. Tried again every 0.02 s$")
            self.assertTrue(two.running)
            await until(lambda: two.storage.heard == two._heard and not two._heard_failing)
            with self.assertLogs("raft_kv.server", logging.WARNING) as logs, \
                    mock.patch.object(two.storage, "remember_heard", side_effect=full) as write:
                await two.propose({"k": "a", "v": 2})
                await until(lambda: write.call_count >= 2)
            self.assertEqual(len(logs.records), 1)  # after it worked, said again
        s = Storage(self.dir(2), 2, "fsync")
        await self.c.stop(2)
        s.open()
        self.addCleanup(s.close)
        self.assertEqual(s.heard, two._heard)  # written by the stop

    async def test_a_directory_that_cannot_be_marked_is_said(self) -> None:
        await self.running()
        one = self.c.servers[1]
        more = {"dir": one.storage.dir_id, "term": 99, "last": 0, "vote": None}
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs, \
                mock.patch.object(one.storage, "mark_old", side_effect=OSError(errno.EIO, "no")):
            one._check_heard(2, more)
            assert one._stopped is None
            await self.c.stop(1)
        self.assertRegex(logs.records[-1].getMessage(), f"^server 1: could not mark {self.dir(1)} as an older copy, so it would start again: ")

    async def test_servers_stopped_and_moved_at_random_are_never_taken_for_older_copies(self) -> None:
        # Stopped at any point, a server starts again on all it wrote. That what it says is on its disk
        # when a power cut takes the rest: the next test, and the process tests' power cuts.
        self.c.config.update(election_timeout_min_ms=100, election_timeout_max_ms=200, heartbeat_interval_ms=20, snapshot_threshold=15)
        for i in self.c.ids:
            await self.c.start(i)
        rng = random.Random(7)
        done = 0

        async def write() -> None:
            nonlocal done
            while True:
                try:
                    await self.c.propose({"k": "a", "v": done}, attempts=1000, timeout=0.5)
                    done += 1
                except OutcomeUnknown:
                    done += 1

        w = asyncio.ensure_future(write())
        try:
            for _ in range(25):
                await asyncio.sleep(rng.uniform(0, 0.12))
                i = rng.choice(self.c.ids)
                await self.c.stop(i)
                await self.c.start(i)
                self.assertEqual([s.failure for s in self.c.servers.values()], [None] * 3)
        finally:
            w.cancel()
        self.assertGreater(done, 20)

    async def test_what_a_leader_says_waits_for_its_own_disk(self) -> None:
        # The other two commit an entry the leader's disk does not have yet. Were it heard to hold that entry, it
        # would be taken for an older copy after a power cut.
        gate = Gate(Storage.sync_fd)
        with mock.patch.object(Storage, "sync_fd", staticmethod(gate.sync_fd)):
            two = await self.running()
            before = two.view().last_log_index
            others = [self.c.servers[1], self.c.servers[3]]
            gate.set({2})
            try:
                p = asyncio.ensure_future(two.propose({"k": "a", "v": 1}, timeout=10))
                await until(lambda: two.view().commit_index == before + 1)
                await asyncio.sleep(0.3)  # heartbeats go meanwhile
                self.assertEqual([s._heard[2][1].last for s in others], [before, before])
            finally:
                gate.set(set())
            await p
            await until(lambda: all(s._heard[2][1].last == before + 1 for s in others))


if __name__ == "__main__":
    unittest.main()
