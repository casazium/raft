"""Servers added by address, which the log tells the others (DECISIONS.md, "Addresses in the log")."""

import asyncio
import json
import os
import random
import unittest
from typing import Any, Optional
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.admin import Admin
from raft_kv.errors import ChangeRefused, NotLeader, OutcomeUnknown, RaftError
from raft_kv.server import Server
from raft_kv.types import is_address_entry

from .dirs import ready
from .test_admin import PlainServers, run
from .test_tls import Store
from .test_transport import free_ports, until


class AddressesTest(PlainServers):
    """Servers 1 to n are given each other's addresses; a new one, of its own and theirs."""

    ports: dict[int, tuple[str, int]]
    clients: Optional[dict[int, tuple[str, int]]] = None

    def make(self, i: int, given: Optional[dict[int, Any]] = None, voters: Optional[list[int]] = None, **kw: Any) -> Server:
        at = given or {j: self.ports[j] for j in {*self.voters, i}}
        cfg = RaftConfig(random=random.random, batch=True, initial_voters=voters or self.voters, election_timeout_min_ms=300, election_timeout_max_ms=600)
        if self.clients is not None:
            kw["client_addresses"] = {j: self.clients[j] for j in at}
        s = Server(i, at, ready(os.path.join(self.root, str(i)), i), Store(), cfg, sync_mode="fsync", **{"admins": "anyone", **kw})
        self.servers[i] = s
        self.addAsyncCleanup(s.stop)
        return s

    async def some(self, n: int = 3, more: int = 2, **kw: Any) -> Server:
        ports = free_ports(2 * (n + more))
        self.ports = {i + 1: ("127.0.0.1", p) for i, p in enumerate(ports[:n + more])}
        if kw.pop("client_ports", False):
            self.clients = {i + 1: ("127.0.0.1", p) for i, p in enumerate(ports[n + more:])}
        self.voters = list(range(1, n + 1))
        self.at = ",".join(f"{h}:{p}" for h, p in [(self.clients or self.ports)[i] for i in self.voters])
        for i in self.voters:
            await self.make(i, **kw).start()
        return await self.led()

    async def joined(self, i: int) -> None:
        await until(lambda: all(i in s.view().voters and s.view().config_index <= s.view().commit_index for s in self.servers.values() if s.running), 20)

    def place(self, i: int) -> str:
        return "{}:{}".format(*self.ports[i])

    async def refused(self, lead: Server, why: str, id: int = 4, **kw: Any) -> None:
        with self.assertRaises(ChangeRefused) as e:
            await lead.add_server(id, **{"address": self.ports[id], **kw})
        self.assertIn(why, str(e.exception))
        self.assertNotIn(id, lead.view().voters)

    async def test_a_server_nobody_was_told_of_is_added(self) -> None:
        lead = await self.some()
        await self.make(4).start()
        code, _, err = await self.cli("add", "4")
        self.assertEqual((code, "say where it is (--at)" in err), (1, True))
        self.assertEqual(await self.cli("add", "4", "--at", self.place(4)), (0, "server 4 is a voter\n", ""))
        await self.joined(4)
        for i in (1, 2, 3):
            self.assertEqual(self.servers[i].addresses[4], self.ports[4])
            self.assertEqual(self.servers[i].status()["addresses"]["4"], list(self.ports[4]))
            self.assertIn("4", self.servers[i].status()["silent"])
            self.assertIn('raft_peer_connected{peer="4"', self.servers[i].metrics_text())
        said = [r for r in self.log.all if r["event"] == "address"]
        self.assertEqual({(r["server"], r["peer"], tuple(r["address"])) for r in said if r["peer"] == 4}, {(i, 4, self.ports[4]) for i in (1, 2, 3)})
        # It is as good a voter as another: with the leader gone, three of the four are needed.
        await lead.stop()
        await self.led()
        five = self.make(5, {i: self.ports[i] for i in (1, 2, 3, 4, 5)})  # and one more, by whoever leads now
        await five.start()
        left = [s for s in self.servers.values() if s.running and s.id != 5]
        async with Admin([s.addresses[s.id] for s in left]) as a:
            await a.add(5, address=self.ports[5])
        await self.joined(5)
        self.assertTrue(all(s.addresses[5] == self.ports[5] for s in left))

    async def test_known_again_after_a_restart(self) -> None:
        """From the log, before anyone can know what of it was committed: without 1, the vote of 4 is needed."""
        lead = await self.some()
        await self.make(4).start()
        await lead.add_server(4, self.ports[4])
        await self.joined(4)
        for s in self.servers.values():
            await s.stop()
        for i in (2, 3, 4):
            s = self.make(i)
            await s.start()
            self.assertEqual(s.addresses[4], self.ports[4])
        await self.led()

    async def test_known_from_a_snapshot(self) -> None:
        lead = await self.some()
        await self.make(4).start()
        await lead.add_server(4, self.ports[4])
        await self.joined(4)
        for s in self.servers.values():
            s.snapshot_expansion, s.config.snapshot_threshold = None, 5
        for n in range(20):
            await lead.propose({"k": "k", "v": n})
        await until(lambda: all(s.view().snapshot_index >= 15 for s in self.servers.values()), 10)
        five = self.make(5)  # told of neither 4 nor the others' news of it
        await five.start()
        await lead.add_server(5, self.ports[5])
        self.assertEqual([r["peer"] for r in self.log.of("catch_up_started")], [4, 5])
        await self.joined(5)
        self.assertEqual(five.addresses[4], self.ports[4])
        for s in self.servers.values():
            await s.stop()
        for i in (2, 3, 4, 5):
            s = self.make(i)
            await s.start()
            self.assertEqual((s.addresses[4], s.addresses[5]), (self.ports[4], self.ports[5]))
        await self.led()

    async def test_one_that_comes_back_elsewhere(self) -> None:
        lead = await self.some()
        four = self.make(4)
        await four.start()
        await lead.add_server(4, self.ports[4])
        await self.joined(4)
        await lead.remove_server(4)
        await four.stop()
        self.ports[4] = self.ports[5]
        await self.make(4).start()
        await lead.add_server(4, self.ports[5])
        await self.joined(4)
        await until(lambda: all(s.transport.peer(4).connected for s in self.servers.values() if s.id != 4), 5)
        other = next(i for i in (1, 2, 3) if i != lead.id)
        await self.servers[other].stop()
        await self.make(other, {**{i: self.ports[i] for i in (1, 2, 3)}, 4: ("127.0.0.1", 9)}).start()  # it was given another
        self.assertEqual(self.servers[other].addresses[4], self.ports[5])
        self.assertEqual([(r["peer"], r["address"], r["given"]) for r in self.log.all if r["event"] == "address_differs"],
                         [(4, list(self.ports[5]), ["127.0.0.1", 9])])

    async def test_what_is_refused(self) -> None:
        lead = await self.some()
        other = next(s for s in self.servers.values() if s is not lead)
        with self.assertRaises(NotLeader):
            await other.add_server(4, self.ports[4])
        with self.assertRaises(NotLeader):  # whatever else is wrong with it
            await other.add_server(4, self.ports[lead.id])
        await self.refused(lead, "server 4 has not said", timeout=0.6)  # not up
        self.assertEqual(lead.addresses[4], self.ports[4])
        with self.assertRaises(ChangeRefused) as e:
            await lead.add_server(other.id, self.ports[4])
        self.assertIn(f"server {other.id} is a voter already", str(e.exception))
        await self.refused(lead, f"server {other.id} has it", address=self.ports[other.id])
        await self.refused(lead, "a new server has no other address for them", client_address=self.ports[5])
        for bad in (("", 1), ("h", 0), ("h", 65536), ("h",), ("h", "1"), ("h\n", 1), ("h" * 256, 1), ("é", 1), ("a..b", 1), ("0.0.0.0", 1), ("::", 1)):
            with self.subTest(at=bad), self.assertRaisesRegex(ValueError, "not where a server can be"):
                await lead.add_server(4, bad)  # type: ignore[arg-type]
        with self.assertRaisesRegex(ValueError, "client_address needs address"):
            await lead.add_server(4, client_address=self.ports[5])
        with self.assertRaisesRegex(ValueError, "no address for 5"):
            await lead.add_server(5)
        self.assertEqual([len(lead._addressed()), lead.view().catch_up], [1, None])

    async def test_nothing_is_said_to_servers_that_would_lose_it(self) -> None:
        lead = await self.some()
        old = max((s for s in self.servers.values() if s is not lead), key=lambda s: s.id)
        await old.stop()
        await until(lambda: not lead.transport.peer(old.id).connected, 5)
        back = self.make(old.id)
        back.transport.takes = []
        await back.start()
        await until(lambda: old.id not in lead.takes_addresses, 10)
        last = lead.view().last_log_index
        await self.refused(lead, f"servers [{old.id}] have not said that they take addresses")
        self.assertEqual((lead.view().last_log_index, 4 in lead.addresses), (last, False))
        await back.stop()
        await self.make(old.id).start()
        await until(lambda: old.id in lead.takes_addresses, 10)
        four = self.make(4)
        four.transport.takes = []  # nor is one added that would
        await four.start()
        await self.refused(lead, "runs an older version", timeout=1)
        await four.stop()
        await self.make(4).start()
        await lead.add_server(4, self.ports[4], timeout=10)
        await self.joined(4)

    async def test_asked_again_and_for_another_place_meanwhile(self) -> None:
        lead = await self.some()
        first = asyncio.ensure_future(lead.add_server(4, self.ports[4], timeout=10))
        await until(lambda: 4 in lead._placed_at, 5)
        last = lead.view().last_log_index
        await self.refused(lead, "has not said", timeout=0.6)
        self.assertEqual(lead.view().last_log_index, last)  # the log had it
        await self.refused(lead, "has not said", address=self.ports[5], timeout=0.6)
        self.assertEqual(lead.addresses[4], self.ports[5])
        self.ports[4] = self.ports[5]
        await self.make(4).start()
        with self.assertRaises(ChangeRefused) as e:
            await first
        self.assertIn("another address meanwhile", str(e.exception))
        self.assertNotIn(4, lead.view().voters)
        called = asyncio.ensure_future(lead.add_server(4, self.ports[4]))
        await asyncio.sleep(0)
        called.cancel()  # before its turn in the inbox
        await asyncio.gather(called, return_exceptions=True)
        with mock.patch.object(type(lead._node()), "add_server", return_value=False):
            await self.refused(lead, "", timeout=5)

    async def test_one_at_a_time(self) -> None:
        lead = await self.some()
        with mock.patch.object(type(lead._node()), "_catch_up_progress"):  # never caught up
            await self.make(4).start()
            await lead.add_server(4, self.ports[4])
            await self.refused(lead, "it is catching up server 4", 5)
            self.assertNotIn(5, lead.addresses)

    async def test_out_of_time_while_the_address_commits(self) -> None:
        lead = await self.some()
        for s in self.servers.values():
            if s is not lead:
                await s.stop()
        with self.assertRaises(OutcomeUnknown):
            await lead.add_server(4, self.ports[4], timeout=0.05)
        self.assertEqual(lead.addresses[4], self.ports[4])  # it is in the log, committed or not

    async def test_clients_are_sent_to_the_port_for_them(self) -> None:
        lead = await self.some(client_ports=True)
        assert self.clients is not None
        await self.refused(lead, "a port of their own: the new server's is needed too")
        await self.refused(lead, "is no address for server 4 alone", client_address=self.ports[4])
        await self.refused(lead, "or the one for clients", client_address=self.clients[2])
        await self.make(4).start()
        at = "{}:{}".format(*self.clients[4])
        self.assertEqual(await self.cli("add", "4", "--at", self.place(4), "--clients-at", at), (0, "server 4 is a voter\n", ""))
        await self.joined(4)
        self.assertTrue(all(s.client_addresses is not None and s.client_addresses[4] == self.clients[4] for s in self.servers.values()))
        await lead.transfer_leadership(4)
        await until(lambda: all(s.view().leader_id == 4 for s in self.servers.values()), 10)
        with self.assertRaises(NotLeader) as e:
            await lead.propose({"k": "a", "v": 1})
        self.assertEqual(e.exception.leader_address, self.clients[4])

    async def test_one_server_becomes_two(self) -> None:
        one = await self.some(1, 1)
        with mock.patch.object(one.config, "heartbeat_interval_ms", 300):  # which a server alone may have
            await self.refused(one, "not for more than one server", 2)
        await self.make(2).start()
        await one.add_server(2, self.ports[2], timeout=10)
        await self.joined(2)

    async def test_an_entry_the_log_loses(self) -> None:
        one = await self.some(1, 3)

        def entry(i: int, port: int) -> dict[str, Any]:
            return {"term": 1, "command": {"address": {"server": i, "peer": ["127.0.0.1", port], "client": None}}}

        one._addresses_logged(100, [entry(2, 7), {"term": 1, "command": None}, entry(2, 8), entry(3, 9)])
        self.assertEqual({i: a["peer"][1] for i, a in one._addressed().items()}, {2: 8, 3: 9})
        one._addresses_logged(102, [{"term": 2, "command": {"command": 1}}])
        self.assertEqual({i: a["peer"][1] for i, a in one._addressed().items()}, {2: 7})
        self.assertEqual((one.addresses[2][1], one.addresses[3][1]), (7, 9))  # 3 stays known, though not of the log's
        one._addresses_logged(100, [])
        self.assertEqual(one._addressed(), {})
        one._addresses_logged(100, [entry(1, 9)])  # of itself: it listens where it was told to
        self.assertEqual(one.addresses[1], self.ports[1])

    async def test_applied_restored_and_logged_together(self) -> None:
        one = await self.some(1, 4)

        def where(i: int, port: int) -> dict[str, Any]:
            return {"server": i, "peer": ["127.0.0.1", port], "client": None}

        def said() -> dict[int, int]:
            return {i: a["peer"][1] for i, a in one._addressed().items()}

        def snap(index: int, *at: dict[str, Any]) -> dict[str, Any]:
            return {"lastIncludedIndex": index, "lastIncludedTerm": 1, "config": [1], "data": {**one.sessions.snapshot(), "addresses": list(at)}}

        log = [{"term": 1, "command": {"address": a}} for a in (where(3, 7), where(2, 8), where(2, 9))]
        with mock.patch.object(one, "_set_snapshot_threshold"):
            one._addresses_logged(100, log)
            one._apply(100, log[0])
            self.assertEqual((said(), [i for i, _ in one._placing_at]), ({3: 7, 2: 9}, [101, 102]))
            one._apply(101, log[1])
            self.assertEqual(said(), {3: 7, 2: 9})
            self.assertEqual([a["server"] for a in json.loads(one._snapshot().json)["addresses"]], [2, 3])  # in one order everywhere, whatever the log's
            one._addresses_logged(102, [])
            self.assertEqual(said(), {3: 7, 2: 8})
            one._addresses_logged(110, [log[0], log[2]])
            one._restore(snap(110, where(4, 6)))  # the entries after it stay, those before are in it or are gone
            self.assertEqual(said(), {4: 6, 2: 9})
            self.assertEqual(one.addresses[4], ("127.0.0.1", 6))
            one._restore(snap(111))
            self.assertEqual(said(), {})

    async def test_entries_after_a_snapshot_have_their_index_at_a_start(self) -> None:
        for expansion in (False, True):  # without a snapshot, and with
            with self.subTest(snapshot=expansion):
                one = await self.some(1, 3)
                if expansion:
                    one.snapshot_expansion, one.config.snapshot_threshold = None, 5
                    for n in range(6):
                        await one.propose({"k": "k", "v": n})
                    self.assertGreater(one.view().snapshot_index, 0)
                    one.config.snapshot_threshold = 1000
                at = one.view().last_log_index + 1
                with self.assertRaises(ChangeRefused):
                    await one.add_server(2, self.ports[2], timeout=0.6)
                await one.stop()
                seen: list[int] = []

                def logged(s: Server, first: int, entries: Any) -> None:
                    seen.extend(first + n for n, e in enumerate(entries) if is_address_entry(e["command"]))

                again = self.make(1)
                with mock.patch.object(Server, "_addresses_logged", logged):
                    await again.start()
                self.assertEqual(seen, [at])
                await again.stop()
                self.root += "x"
                os.mkdir(self.root)

    async def test_a_newcomer_of_another_cluster_stops_only_itself(self) -> None:
        """Its initial voters could elect a leader of their own. Its address is wrong, so that it cannot be told, but it can tell the others."""
        lead = await self.some()
        four = self.make(4, voters=[4])
        await four.start()
        await self.refused(lead, "its initial voters are [4], and this server's are [1, 2, 3]", address=self.ports[5])
        await asyncio.sleep(0.5)
        self.assertEqual([self.servers[i].running for i in (1, 2, 3)], [True] * 3)
        self.assertEqual({r["why"] for r in self.log.all if r["event"] == "peer_refused"}, {"voters"})
        await four.stop()
        self.root += "x"
        os.mkdir(self.root)
        self.assertIn("its initial voters are [4]", str(lead._loses_addresses(4)))
        self.assertIn("older version", await lead._check_hello(4, {"raft": 1, "from": 4}) or "")
        self.assertIn("older version", str(lead._loses_addresses(4)))
        self.assertIsNotNone(await lead._check_hello(4, {"raft": 1, "from": 4, "voters": [4]}))
        add = asyncio.ensure_future(lead.add_server(4, self.ports[4], timeout=15))
        await asyncio.sleep(0.2)  # what was wrong before is not said of it again
        await self.make(4).start()  # as it should be
        await add
        await self.joined(4)

    async def test_a_removed_server_leaves_its_place_to_another(self) -> None:
        lead = await self.some()
        gone = next(i for i in (3, 2) if i != lead.id)
        await lead.remove_server(gone)
        await self.servers[gone].stop()
        self.ports[5] = self.ports[gone]
        await self.refused(lead, "is no address for server 5 alone", 5, address=self.ports[lead.id])
        await self.make(5).start()  # which was given the old list too
        await lead.add_server(5, self.ports[5], timeout=10)
        await until(lambda: 5 in lead.view().voters and lead.view().config_index <= lead.view().commit_index, 20)

    async def test_the_servers_all_moved(self) -> None:
        one = await self.some(1, 5)
        for i in (2, 3):
            await self.make(i).start()
            await one.add_server(i, self.ports[i], timeout=10)
            await self.joined(i)
        for s in self.servers.values():
            await s.stop()
        old = dict(self.ports)
        self.ports = {1: old[4], 2: old[5], 3: old[6]}
        for i in (1, 2, 3):
            s = self.make(i, self.ports, prefer_given_addresses=True)
            await s.start()
            self.assertEqual(s.addresses, self.ports)
        await self.led()
        self.assertEqual([r for r in self.log.all if r["event"] == "address_differs"], [])
        for i in (2, 3):
            self.assertEqual(self.servers[i]._addressed()[2]["peer"], list(old[2]))

    async def test_a_lost_entry_gives_way_to_what_was_given(self) -> None:
        one = await self.some(1, 3)
        two = self.make(2, {1: self.ports[1], 2: self.ports[2]}, voters=[1])
        self.servers.pop(2)
        await two.start()
        entry = {"term": 1, "command": {"address": {"server": 1, "peer": ["127.0.0.1", 9], "client": None}}}
        two._addresses_logged(100, [entry])
        self.assertEqual(two.addresses[1], ("127.0.0.1", 9))
        two._addresses_logged(100, [])
        self.assertEqual((two.addresses[1], two.transport.peer(1).address), (self.ports[1], self.ports[1]))
        await until(lambda: two.transport.peer(1).connected or two.transport.peer(1).connects > 0, 5)
        self.assertTrue(one.running)

    async def test_a_plain_add_is_refused_to_one_that_would_lose_addresses(self) -> None:
        lead = await self.some()
        await self.make(4).start()
        await lead.add_server(4, self.ports[4], timeout=10)
        await self.joined(4)
        for s in self.servers.values():  # as if each had been given 5's
            s.addresses[5] = self.ports[5]
            s.transport.learn(5, self.ports[5])
            s._node().set_cluster([1, 2, 3, 4, 5])
        five = self.make(5, {i: self.ports[i] for i in (1, 2, 3, 4, 5)})
        five.transport.takes = []
        await five.start()
        await until(lambda: lead.transport.peer(5).connected, 5)
        await asyncio.sleep(0.2)
        for ask in (lambda: lead.add_server(5), lambda: lead.change_config([1, 2, 3, 4, 5]), lambda: lead._admin(None, "add", 5, 5.0)):
            with self.assertRaisesRegex(ChangeRefused, "refused server 5: it runs an older version, which would lose the addresses"):
                await ask()
        other = next(s for s in self.servers.values() if s is not lead and s.id != 5)
        self.assertFalse(await other.add_server(5))
        for back in (lambda: other.change_config([1, 2, 3, 4, 5]), lambda: other._admin(None, "add", 5, 5.0)):
            with self.assertRaises(NotLeader):
                await back()
        self.assertNotIn(5, lead.view().voters)
        await lead.change_config([1, 2, 3])  # to take one out, nothing is asked

    async def test_takes_of_other_forms(self) -> None:
        one = await self.some(1, 2)
        old = {"raft": 1, "from": 2}
        one._strangers[2] = "as it was before"
        with mock.patch.object(one.transport, "hears", return_value=False):  # while the log holds no address, it is a peer as ever
            self.assertIsNone(await one._check_hello(2, old))
            holds = one.transport.holds  # what the connection itself asks
            assert holds is not None
            self.assertFalse(holds(2))
        self.assertEqual(one._strangers, {})
        with self.assertRaises(ChangeRefused):
            await one.add_server(2, self.ports[2], timeout=0.6)
        with mock.patch.object(one, "_check_peer", return_value="another directory"):  # refused for something else: it has said nothing yet
            self.assertEqual(await one._check_hello(2, {**old, "takes": ["addresses"]}), "another directory")
        self.assertNotIn(2, one.takes_addresses)
        for says, up, waits in ((False, False, True), (False, True, True), (True, False, True), (True, True, False)):
            with mock.patch.object(one.transport, "hears", return_value=up):
                one.takes_addresses = {2} if says else set()
                self.assertEqual(holds(2), waits)  # until this run of it has said that it takes them
        for takes, taken in ((None, False), ("addresses", False), (["other"], False), ([], False), ({"addresses": 1}, False), (5, False), ([["addresses"]], False),
                             (["other", "addresses"], True)):
            one.takes_addresses = {2} if not taken else set()
            self.assertEqual(await one._check_hello(2, {"raft": 1, "from": 2, "takes": takes}) is None, taken, takes)
            self.assertEqual(2 in one.takes_addresses, taken, takes)

    async def test_no_longer_than_asked(self) -> None:
        lead = await self.some()
        began = lead.now()
        with self.assertRaises(ChangeRefused):
            await lead._admin(None, "add", 4, 0.6, {"peer": list(self.ports[4]), "client": None})
        await self.make(4).start()
        await until(lambda: 4 in lead.takes_addresses, 5)
        never = asyncio.get_running_loop().create_future()
        with mock.patch.object(lead, "_call", return_value=never), self.assertRaises(OutcomeUnknown):
            await lead.add_server(4, self.ports[4], timeout=0.3)
        self.assertTrue(never.cancelled())
        self.assertLess(lead.now() - began, 4)

    async def test_deposed_while_the_newcomer_is_waited_for(self) -> None:
        lead = await self.some()
        add = asyncio.ensure_future(lead.add_server(4, self.ports[4], timeout=20))
        await until(lambda: 4 in lead._placed_at, 5)
        await lead.transfer_leadership(next(i for i in (1, 2, 3) if i != lead.id))
        with self.assertRaises(NotLeader):
            await asyncio.wait_for(add, 10)

    async def test_a_peer_that_moves_while_connected_is_dialled_again(self) -> None:
        one = await self.some(1, 3)
        with self.assertRaises(ChangeRefused):
            await one.add_server(2, self.ports[2], timeout=0.6)
        came: list[int] = []

        async def listen(n: int, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            came.append(n)
            await r.read()
            w.close()

        for n in (2, 3):
            at = await asyncio.start_server(lambda r, w, n=n: listen(n, r, w), *self.ports[n])  # type: ignore[misc]
            self.addCleanup(at.close)
        await until(lambda: came == [2] and one.transport.peer(2).connected, 5)
        with self.assertRaises(ChangeRefused):
            await one.add_server(2, self.ports[3], timeout=0.6)
        await until(lambda: came == [2, 3], 5)
        one.transport.addresses[2] = ("a..b", 1)
        why: list[str] = []
        with mock.patch.object(one.transport, "on_gone", lambda i, w: why.append(w)):
            one.transport.learn(2, ("a..b", 1))  # which nothing can look up, and which ends nothing
            await until(lambda: any("label" in w for w in why), 5)
        one.transport.learn(2, self.ports[2])
        await until(lambda: came == [2, 3, 2], 5)

    async def test_nothing_is_dialled_by_one_that_stops(self) -> None:
        one = await self.some(1, 1)
        with mock.patch.object(one.transport, "_stopping", True):
            one.transport.learn(2, self.ports[2])
        self.assertIsNone(one.transport.peer(2).task)
        await one.stop()
        one.transport.learn(2, self.ports[1])
        self.assertIsNone(one.transport.peer(2).task)

    async def test_a_voter_without_an_address_stops_nobody(self) -> None:
        self.ports = {i + 1: ("127.0.0.1", p) for i, p in enumerate(free_ports(4))}
        self.voters = [1, 2, 3]
        self.at = self.place(1)
        for i in (1, 2, 3):
            await self.make(i, {j: self.ports[j] for j in ((1, 2, 3, 4) if i == 1 else (1, 2, 3))}).start()
        await self.make(4).start()
        lead = await self.led()
        if lead.id != 1:
            await until(lambda: lead.view().role == "leader" and lead.health().ready, 5)
            await lead.transfer_leadership(1)
            await until(lambda: all(self.servers[i].view().leader_id == 1 for i in (1, 2, 3)), 10)
        one = self.servers[1]
        await one.propose({"k": "a", "v": 2}, timeout=10)
        await one.change_config([1, 2, 3, 4])
        await until(lambda: all(4 in self.servers[i].view().voters for i in (2, 3)), 5)
        await one.stop()
        await until(lambda: any(r["event"] == "no_address" for r in self.log.all), 10)
        await asyncio.sleep(1)
        self.assertTrue(self.servers[2].running and self.servers[3].running)
        said = [r["server"] for r in self.log.all if r["event"] == "no_address"]
        self.assertEqual(len(said), len(set(said)))  # once each


class FormTest(unittest.TestCase):
    def test_what_is_an_address_entry(self) -> None:
        good: dict[str, Any] = {"server": 4, "peer": ["h", 1], "client": None}
        self.assertTrue(is_address_entry({"address": good}))
        self.assertTrue(is_address_entry({"address": {**good, "client": ["::1", 65535], "peer": [".".join(["h" * 63] * 3) + ".", 1]}}))
        odd: list[Any] = [None, 5, [], {}, {"address": None}, {"address": good, "at": 1}, {"address": {**good, "more": 1}}, {"address": {"server": 4, "peer": ["h", 1]}},
                    *({"address": {**good, "server": v}} for v in (-1, True, "4", None, 1.0)),
                    *({"address": {**good, k: v}} for k in ("peer", "client")
                      for v in ([], ["h"], ["h", 1, 1], ("h", 1), ["", 1], ["h", 0], ["h", 65536], ["h", True], ["h", "1"], [1, 1], ["\n", 1], ["é", 1], ["h" * 256, 1], ["h" * 64, 1], ["a..b", 1], [".", 1], ["a..", 1], [".a", 1], [".".join(["h" * 63] * 4) + ".", 1])),
                    {"address": {**good, "peer": None}}]
        for bad in odd:
            with self.subTest(entry=bad):
                self.assertFalse(is_address_entry(bad))




class AskedTest(PlainServers):
    async def test_requests_of_other_forms(self) -> None:
        lead = await self.cluster(1)
        at = {"peer": ["h", 1], "client": None}
        async with Admin([lead.addresses[1]]) as a:
            for do, id, where in (("remove", 1, at), ("status", None, at), ("add", 4, 5), ("add", 4, {"peer": ["h", 1]}), ("add", 4, {**at, "peer": 5}),
                                  ("add", 4, {**at, "peer": "h"}), ("add", 4, {**at, "client": ["h", 0]})):
                with self.subTest(do=do, where=where), self.assertRaises(RaftError) as e:
                    await a._ask(lead.addresses[1], {"do": do, "server": id, "address": where}, 2)
                self.assertEqual(e.exception.kind, "BadRequest")
        self.assertEqual(lead._addressed(), {})

    def test_arguments(self) -> None:
        for argv, why in ((("--clients-at", "h:1"), "--clients-at goes with --at"), (("--at", "h:1,h:2"), "is not one HOST:PORT"), (("--at", "h"), "is not HOST:PORT")):
            code, _, err = run("add", "4", *argv, "--servers", "a:1")
            self.assertEqual((code, why in err), (2, True))

    async def test_a_leader_too_old_for_it(self) -> None:
        async def request(self: Any, req: Any, timeout: float) -> Any:
            return {"error": "BadRequest", "message": "unknown or malformed request admin"}
        with mock.patch("raft_kv.client._Conn.request", request), mock.patch("raft_kv.client._Conn.open", mock.AsyncMock()):
            a = Admin([("h", 1)])
            with self.assertRaisesRegex(RaftError, "takes no address for a server to add"):
                await a._ask(("h", 1), {"do": "add", "server": 4, "address": {}}, 1)
            with self.assertRaisesRegex(RaftError, "cannot be administered from outside"):
                await a._ask(("h", 1), {"do": "status"}, 1)
