"""raft_kv.server: clusters of real servers on localhost, in one process, over TCP and real files."""

import asyncio
from collections import deque
import contextlib
import itertools
import json
import logging
import math
import os
import random
import shutil
import sys
import tempfile
import threading
import time
import unittest
from typing import Any, Awaitable, Callable, Iterator, Optional, cast
from unittest import mock

from raft_kv import RaftConfig, storage
from raft_kv.storage import Storage, StorageError
from raft_kv.server import (INBOX_MAX, NotLeader, OutcomeUnknown, ProposalLost, ReadAborted, Server, ServerStopped,
                            VotersMismatch, _Host, disjoint_majorities)
from raft_kv.transport import Transport, encode
from raft_kv.types import snapshot_text

from .dirs import ready
from .test_transport import free_ports, until, until_moving

logging.getLogger("raft_kv.server").setLevel(logging.CRITICAL)


class KV:
    """A test state machine: set returns the previous value; "fail" raises without changing anything."""

    def __init__(self) -> None:
        self.d: dict[str, Any] = {}
        self.applied = 0

    def apply(self, c: Any) -> Any:
        if c.get("op") == "fail":
            raise KeyError("asked to fail")
        self.applied += 1
        old = self.d.get(c["k"])
        self.d[c["k"]] = c["v"]
        return old

    def snapshot(self) -> Any:
        return {"d": self.d, "applied": self.applied}

    def restore(self, data: Any) -> None:
        self.d = dict(data["d"])
        self.applied = data["applied"]


_MISSING = object()


class Moved(Exception):
    """Leadership moved where a test needs it to stay put: start again (ServerTest.attempt). Raised
    only when the server the test took for the leader no longer leads (stale), so a server bug that
    answers NotLeader or ProposalLost while leading still fails the test."""


class Cluster:
    def __init__(self, ids: list[int], root: str, transport: Optional[dict[str, Any]] = None,
                 server: Optional[dict[str, Any]] = None, **config: Any) -> None:
        self.ids = ids
        self.server_options = server or {}  # Server's keyword arguments, beyond these tests' own
        #: called with each leader a test finds itself (not propose's or read's, which retry), before
        #: it is returned: RAFT_TEST_MOVE_LEADER's hook.
        self.on_leader: Optional[Callable[["Cluster", Server], Awaitable[None]]] = None
        self.root = root
        self.transport = {"backoff_max": 0.05, **(transport or {})}
        # Elections are not what these tests check, and in most of them a leader change part way
        # through breaks the test: they take a leader and go on using it. The servers run
        # in-process on one event loop, so a slow machine can hold up heartbeats past the default
        # 150-300 ms and start one (CI, macOS: ProposalLost in the 300-proposal test). So
        # elections here wait 1-2 s, unless a test says otherwise. Tests that stop a leader still
        # get their election, a second or two later.
        self.config = {"election_timeout_min_ms": 1000, "election_timeout_max_ms": 2000, **config}
        self.addrs = {i: ("127.0.0.1", p) for i, p in zip(ids, free_ports(len(ids)))}
        self.servers: dict[int, Server] = {}
        #: RaftConfig settings for one server only, over self.config.
        self.config_of: dict[int, dict[str, Any]] = {}

    async def start(self, i: int) -> Server:
        cfg = RaftConfig(random=random.random, **{"batch": True, **self.config, **self.config_of.get(i, {})})
        s = Server(i, self.addrs, ready(os.path.join(self.root, str(i)), i), KV(), cfg, sync_mode="fsync", transport_options=self.transport,
                   **self.server_options)
        await s.start()
        self.servers[i] = s
        return s

    async def stop(self, i: int) -> None:
        await self.servers.pop(i).stop()

    async def leader(self, timeout: float = 5.0, hook: bool = True) -> Server:
        found: list[Server] = []

        def one() -> bool:
            ls = [s for s in self.servers.values() if s.running and s.view().role == "leader"]
            # The leader of the highest term, so a deposed leader that has not heard yet is skipped.
            if ls:
                found[:] = [max(ls, key=lambda s: s.view().term)]
            return bool(ls)

        await until(one, timeout)
        if hook and self.on_leader is not None:
            await self.on_leader(self, found[0])
        return found[0]

    def leads(self, s: Server) -> bool:
        """Leads now: running, leader, and in the highest term any running server has."""
        return s.running and s.view().role == "leader" and s.view().term == max(
            x.view().term for x in self.servers.values() if x.running)

    async def read(self, query: Callable[[Any], Any], attempts: int = 50) -> Any:
        """Through whichever server leads, retrying while there is none. A read applies nothing."""
        for _ in range(attempts):
            try:
                return await (await self.leader(hook=False)).read(query)
            except (NotLeader, ReadAborted, ServerStopped):
                await asyncio.sleep(0.05)
        raise AssertionError("no leader answered the read")

    async def propose(self, cmd: Any, attempts: int = 50, timeout: float = 1.0) -> Any:
        """Through whichever server leads, retrying while there is none."""
        for _ in range(attempts):
            try:
                return await (await self.leader(hook=False)).propose(cmd, timeout=timeout)
            except ProposalLost:
                # Another entry took its index, so it was not applied, and a retry is safe. Checked
                # rather than trusted, so a server that reports applied commands as lost still
                # fails: every command sent this way sets a key to a value it has not had before,
                # and the proposals are not concurrent.
                if isinstance(cmd, dict) and "k" in cmd:
                    now = await self.read(lambda sm: sm.d.get(cmd["k"], _MISSING))
                    if now == cmd.get("v"):
                        raise AssertionError(f"ProposalLost for {cmd!r}, which was applied")
                await asyncio.sleep(0.05)
            except (NotLeader, ServerStopped):
                # NotLeader means nothing was appended. ServerStopped can follow an append, so a
                # test that stops servers relies on its commands being safe to repeat.
                await asyncio.sleep(0.05)
        raise AssertionError("no leader took the command")

    def states(self) -> dict[int, dict[str, Any]]:
        return {i: s.state_machine.d for i, s in self.servers.items()}  # type: ignore[attr-defined]


#: "n" or "n,ms": the nth time each test finds the leader itself, leadership moves to another
#: server (move_leader). With ms, the leader is returned at once and the move starts ms later, in
#: the background; without, it has finished before the leader is returned. Off by default.
_move = os.environ.get("RAFT_TEST_MOVE_LEADER", "").split(",")
MOVE_LEADER = int(_move[0] or 0)
MOVE_LATER: Optional[float] = float(_move[1]) / 1000 if len(_move) > 1 else None
#: "seconds,every": when set, each test here runs with the event loop blocked for `seconds` about
#: once every `every` seconds (the first at a random point in the first interval), as a slow
#: machine can block it: all of a test's servers share the loop. Off by default.
STALL = tuple(float(x) for x in os.environ["RAFT_TEST_STALL"].split(",")) if os.environ.get("RAFT_TEST_STALL") else None


async def stall(seconds: float, every: float) -> None:
    await asyncio.sleep(random.uniform(0, every))
    while True:
        time.sleep(seconds)
        await asyncio.sleep(every)


async def transfer_away(servers: dict[int, Server], leader: Server) -> bool:
    """Hand leadership from `leader` to another running voter and wait until it leads. False if
    `leader` refused (it no longer leads, say)."""
    to = next((i for i, s in servers.items() if i != leader.id and s.running and i in leader.view().voters), None)
    if to is None or not await leader.transfer_leadership(to):
        return False
    await until(lambda: servers[to].view().role == "leader")
    return True


async def move_leader(servers: dict[int, Server], leader: Server, background: list["asyncio.Future[Any]"]) -> None:
    """RAFT_TEST_MOVE_LEADER's move, once the count has come round: the race in which leadership
    moves after a test has found the leader, made certain (or, with ms, at a chosen moment)."""
    if MOVE_LATER is None:
        if not await transfer_away(servers, leader):
            raise AssertionError("RAFT_TEST_MOVE_LEADER: the transfer was refused")
        return

    async def later() -> None:
        await asyncio.sleep(MOVE_LATER or 0)
        await transfer_away(servers, leader)  # refused if leadership has moved already: fine

    background.append(asyncio.ensure_future(later()))


def stale(s: Server) -> bool:
    """True if `s` no longer leads, or is handing leadership on: what a leader's NotLeader or
    ProposalLost means when no fault is planted. Anything else from a leader is a bug."""
    v = s.view()
    return v.role != "leader" or not s.running or (s.node is not None and s.node._transfer_target is not None)


class ServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.cluster: Optional[Cluster] = None
        self.staller = asyncio.ensure_future(stall(*STALL)) if STALL else None
        self.leaders_found = 0
        self.clusters = 0
        self.made: list[Cluster] = []  # every cluster make() built, all stopped at the end
        self.background: list["asyncio.Future[Any]"] = []

    async def on_leader(self, c: Cluster, leader: Server) -> None:
        self.leaders_found += 1
        if self.leaders_found == MOVE_LEADER:
            await move_leader(c.servers, leader, self.background)

    def moved(self, leader: Server, e: BaseException) -> Moved:
        """Moved, if `leader` no longer leads; otherwise `e` was a server bug, and is raised."""
        if stale(leader):
            return Moved(f"{type(e).__name__}: {e}")
        raise AssertionError(f"{type(e).__name__} from a server that still leads: {e}") from e

    async def attempt(self, body: Callable[[Cluster], Awaitable[None]], attempts: int = 3, **make: Any) -> None:
        """Run body on a new cluster, again on another if it raises Moved."""
        why = ""
        for _ in range(attempts):
            c = await self.make(**make)
            try:
                return await body(c)
            except Moved as e:
                why = str(e)
                for i in list(c.servers):
                    await c.stop(i)
        self.fail(f"leadership moved {attempts} times where the test needs it to stay put; last: {why}")

    async def asyncTearDown(self) -> None:
        if self.staller is not None:
            self.staller.cancel()
        for t in self.background:
            t.cancel()
        for c in self.made + ([self.cluster] if self.cluster is not None and self.cluster not in self.made else []):
            for i in list(c.servers):
                await c.stop(i)
        shutil.rmtree(self.root, True)

    async def make(self, n: int = 3, transport: Optional[dict[str, Any]] = None, server: Optional[dict[str, Any]] = None,
                   **config: Any) -> Cluster:
        self.cluster = Cluster(list(range(1, n + 1)), os.path.join(self.root, str(self.clusters)), transport, server, **config)
        self.clusters += 1
        self.made.append(self.cluster)
        if MOVE_LEADER:
            self.cluster.on_leader = self.on_leader
        for i in self.cluster.ids:
            await self.cluster.start(i)
        # The first election would wait 1-2 s (Cluster); server 1 starts it now instead.
        self.cluster.servers[1]._set_timer("election", 0)
        return self.cluster

    async def test_a_server_that_lost_its_directory_is_refused_by_its_peers(self) -> None:
        # The double vote this prevents: a follower that voted in a term, restarted with an empty
        # directory, voted again in that term for another candidate (DECISIONS.md, "A server that
        # lost its directory"). Its peers now take nothing from it.
        c = await self.make()
        leader = await c.leader(hook=False)
        await c.propose({"k": "a", "v": 1})
        # Each server has recorded each peer's directory id, on disk.
        await until(lambda: all(s.storage.peers == {j: c.servers[j].storage.dir_id for j in c.ids if j != i}
                                for i, s in c.servers.items()))
        x = next(i for i in c.ids if i != leader.id)
        y = next(i for i in c.ids if i not in (leader.id, x))
        # Restarted with its own directory, x is taken back, and counts towards a majority.
        old = c.servers[x].storage.dir_id
        await c.stop(x)
        await c.start(x)
        self.assertEqual(c.servers[x].storage.dir_id, old)
        await c.stop(y)
        await c.propose({"k": "b", "v": 2})  # committed by the leader and x alone
        self.assertEqual({i: s.refused_peers for i, s in c.servers.items()}, {i: {} for i in c.servers})
        # Its directory lost, x does not start on an empty one (DECISIONS.md, "A directory is made,
        # not found"), and makes nothing in its place.
        await c.stop(x)
        shutil.rmtree(os.path.join(c.root, str(x)))
        bare = Server(x, c.addrs, os.path.join(c.root, str(x)), KV(), RaftConfig(random=random.random, batch=True, **c.config),
                      sync_mode="fsync")
        with self.assertRaisesRegex(StorageError, "is not initialized: it has no IDENTITY and no data. .* If it ran before "
                                                  f"and lost this directory, do not: remove {x} from the cluster"):
            await bare.start()
        self.assertFalse(bare.running)
        await bare.stop()
        self.assertFalse(os.path.exists(os.path.join(c.root, str(x))))
        # Initialized again by an operator who should not have, it is refused by the peers that
        # knew it, and counts for nothing.
        heard: list[Any] = []
        taken = leader._on_message

        def watched(frm: int, msg: Any) -> None:
            if frm == x:
                heard.append(msg)
            taken(frm, msg)

        leader._on_message = watched  # type: ignore[method-assign]
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            new = (await c.start(x)).storage.dir_id
            await until(lambda: leader.transport.rejected >= 3)  # x dials again and again
        self.assertNotEqual(new, old)
        self.assertEqual(heard, [])
        self.assertEqual(leader.refused_peers, {x: new})
        self.assertEqual(leader.storage.peers[x], old)  # the record stands
        self.assertEqual(len(logs.records), 1, logs.output)  # once, however often it dials
        self.assertRegex(logs.output[0], f"refused server {x}: its data directory is not the one it had "
                                         f"\\(id {new}, was {old}\\)")
        with self.assertRaises((OutcomeUnknown, NotLeader)):  # no majority: x does not count
            await leader.propose({"k": "c", "v": 3}, timeout=0.5)
        # y, back with its directory, makes a majority again, and refuses x as well.
        await c.start(y)
        await c.propose({"k": "d", "v": 4})
        await until(lambda: c.servers[y].refused_peers == {x: new})
        self.assertNotIn(x, [i for i, s in c.servers.items() if s.view().role == "leader"])

    async def test_servers_whose_initial_voters_can_win_apart_stop_and_only_one_side_commits(self) -> None:
        # Servers 1-3 list [1,2,3] and servers 4-5 all five: {1,2} is a majority of the one and
        # {3,4,5} of the other. Cut apart, each side elected a leader and committed (10 of 10 runs
        # before the check, DECISIONS.md, "Initial voters, compared"). Now a server that hears a
        # peer with such a list, while it still uses its own, stops.
        c = Cluster([1, 2, 3, 4, 5], self.root, initial_voters=[1, 2, 3], election_timeout_min_ms=150,
                    election_timeout_max_ms=300)
        fast = {"election_timeout_min_ms": 60, "election_timeout_max_ms": 80}
        c.config_of = {4: {"initial_voters": [5, 4, 3, 2, 1], **fast}, 5: {"initial_voters": [1, 2, 3, 4, 5]}}
        self.cluster = c
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            # 3, 4 and 5 first, 4 quick to stand: without the check 4 led them, 3's vote making a
            # majority of five. Then 1 and 2, and the cut.
            for i in (3, 4, 5):
                await c.start(i)
            await asyncio.sleep(1.0)
            # Now they stop; 1 and 2 start once they have (without the check, they never do), or
            # they would hear a list not their own and stop too.
            with contextlib.suppress(AssertionError):
                await until(lambda: not any(c.servers[i].running for i in (3, 4, 5)), 3)
            for i in (1, 2):
                await c.start(i)
            with contextlib.suppress(AssertionError):  # unless they heard a server still up, and stopped too
                await until(lambda: any(s.running and s.view().role == "leader" for s in c.servers.values()), 5)
            side = {1: 0, 2: 0, 3: 1, 4: 1, 5: 1}
            for i, s in c.servers.items():
                real = s.transport.send

                def cut(dst: int, m: Any, real: Any = real, i: int = i) -> None:
                    if side[dst] == side[i]:
                        real(dst, m)

                s.transport.send = cut  # type: ignore[method-assign, assignment]
            leaders: set[tuple[int, int]] = set()
            for _ in range(60):  # 3 s: many election timeouts
                await asyncio.sleep(0.05)
                leaders |= {(i, s.view().term) for i, s in c.servers.items() if s.view().role == "leader" and s.running}
            terms = [t for _, t in leaders]
            self.assertEqual(len(terms), len(set(terms)), leaders)  # one leader a term
            # A leader cut off from its majority still thinks it leads, but commits nothing: of the
            # servers that think they lead now, one at most can commit. Without the check, 4 did on
            # {3,4,5} and 1 or 2 on {1,2}.
            committed = []
            for i, s in c.servers.items():
                if s.running and s.view().role == "leader":
                    try:
                        await asyncio.wait_for(s.propose({"k": "a", "v": i}), 1.0)
                        committed.append(i)
                    except (asyncio.TimeoutError, NotLeader, ProposalLost, OutcomeUnknown, ServerStopped):
                        pass
            self.assertLessEqual(len(committed), 1, committed)
        # Every server that stopped stopped for this; 4 and 5 never led. Which stop depends on who
        # heard whom before stopping: commonly 3, 4 and 5, and 1 and 2, hearing only each other,
        # run on [1,2,3]; sometimes 5 outlives 3 and 4 and stops 1 and 2 as they come up.
        stopped = {i for i, s in c.servers.items() if not s.running}
        self.assertTrue(stopped)
        for i in stopped:
            self.assertIsInstance(c.servers[i].failure, VotersMismatch)
        for i in set(c.ids) - stopped:
            self.assertIsNone(c.servers[i].failure)
        self.assertEqual({i for i, _ in leaders} & {4, 5}, set())
        if {1, 2}.isdisjoint(stopped):
            self.assertEqual(committed, [next(i for i in (1, 2) if c.servers[i].view().role == "leader")])
        else:
            self.assertEqual(committed, [])
        said = "\n".join(logs.output)
        self.assertIn("its initial voters are [1, 2, 3, 4, 5], and this server's are [1, 2, 3], so a majority of each "
                      "can be found with no server in common", said)
        self.assertIn("This server stops; correct the misconfigured servers and start them again", said)
        self.assertNotIn("Traceback", said)  # an operator's error: said plainly
        # Nothing of a refused peer's is recorded.
        self.assertNotIn(4, c.servers[3].storage.peers)

    async def test_initial_voters_that_differ_by_one_are_taken_with_a_warning(self) -> None:
        # Every majority of [1,2,3] shares a server with every majority of [1,2,3,4]: Raft's own
        # one-at-a-time membership changes rest on it, and HEAD ran such a cluster. So it runs.
        c = Cluster([1, 2, 3, 4], self.root, initial_voters=[1, 2, 3], election_timeout_min_ms=150,
                    election_timeout_max_ms=300)
        c.config_of = {3: {"initial_voters": [1, 2, 3, 4]}}
        self.cluster = c
        with self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            for i in (1, 2, 3):
                await c.start(i)
            await c.propose({"k": "a", "v": 1})
            await until(lambda: 3 in c.servers[1].mismatched_voters and 1 in c.servers[3].mismatched_voters)
        self.assertTrue(all(s.failure is None and s.running for s in c.servers.values()))
        self.assertEqual(c.servers[1].mismatched_voters, {3: [1, 2, 3, 4]})
        self.assertEqual(c.servers[3].mismatched_voters, {1: [1, 2, 3], 2: [1, 2, 3]})
        warned = [r for r in logs.records if "shares a server with every majority" in r.getMessage()]
        self.assertEqual(len(warned), 4, logs.output)  # once per server and peer: 1, 2 of 3; 3 of 1, 2
        self.assertTrue(all(r.levelno == logging.WARNING for r in warned))

    def test_disjoint_majorities_agrees_with_trying_every_pair(self) -> None:
        def brute(a: list[int], b: list[int]) -> bool:
            if not a or not b:
                return True
            return any(not set(x) & set(y) for x in itertools.combinations(a, len(a) // 2 + 1)
                       for y in itertools.combinations(b, len(b) // 2 + 1))

        lists = [list(c) for n in range(0, 7) for c in itertools.combinations(range(6), n)]
        for a in lists:
            for b in lists:
                self.assertEqual(disjoint_majorities(a, b), brute(a, b), (a, b))
        # The cases the docs name.
        self.assertFalse(disjoint_majorities([1, 2, 3], [1, 2, 3, 4]))
        self.assertFalse(disjoint_majorities([1, 2], [1, 2, 3]))
        self.assertTrue(disjoint_majorities([1], [1, 2, 3, 4, 5]))
        self.assertTrue(disjoint_majorities([1, 2, 3], [1, 2, 3, 4, 5]))
        self.assertFalse(disjoint_majorities([3, 1, 2], [1, 2, 3]))  # order does not matter
        self.assertFalse(disjoint_majorities([1, 1, 2, 3], [1, 2, 3]))  # nor repeats

    async def test_check_hello_compares_voters_only_on_the_first_configuration(self) -> None:
        c = await self.make()
        s = c.servers[1]
        await until(lambda: set(s.storage.peers) == {2, 3})
        self.assertEqual(s.transport.voters, [1, 2, 3])
        a, b = "a" * 32, "b" * 32
        # The same voters in any order, or none (an older server): on to the directory check.
        self.assertIsNone(await s._check_hello(9, {"voters": [3, 1, 2], "dir": a}))
        self.assertEqual(s.storage.peers[9], a)
        self.assertIsNone(await s._check_hello(9, {"dir": a}))
        self.assertIsNotNone(await s._check_hello(9, {"voters": [1, 2, 3], "dir": b}))  # the directory still checked
        self.assertIsNone(await s._check_hello(10, {}))
        self.assertEqual(s.mismatched_voters, {})
        # Different but always overlapping: taken, the directory checked, warned once per list.
        with mock.patch("raft_kv.server.PEER_LOG_EVERY", 0), self.assertLogs("raft_kv.server", logging.WARNING) as logs:
            self.assertIsNone(await s._check_hello(11, {"voters": [1, 2], "dir": a}))
            self.assertIsNone(await s._check_hello(11, {"voters": [2, 1]}))
            self.assertIsNotNone(await s._check_hello(11, {"voters": [1, 2], "dir": b}))
            self.assertIsNone(await s._check_hello(11, {"voters": [1, 2, 3, 4]}))
        self.assertEqual([r.levelno for r in logs.records if "shares a server" in r.getMessage()], [logging.WARNING] * 2)
        self.assertEqual(len(logs.records), 3, logs.output)  # and the directory refusal's ERROR
        self.assertEqual(s.storage.peers[11], a)
        with self.assertNoLogs("raft_kv.server", logging.WARNING):  # nor does one that changes them each time fill the log
            self.assertIsNone(await s._check_hello(11, {"voters": [1, 2]}))
        self.assertEqual(s.mismatched_voters[11], [1, 2])
        # Past its first configuration, a server compares nothing: initial_voters no longer matters to it.
        with mock.patch.object(s.node, "on_initial_voters", return_value=False):
            with self.assertNoLogs("raft_kv.server", logging.WARNING):
                self.assertIsNone(await s._check_hello(12, {"voters": [7]}))
        self.assertTrue(s.running)
        # Majorities that can be disjoint: refused, nothing recorded, and the server stops.
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            why = await s._check_hello(13, {"voters": [1, 2, 3, 4, 5], "dir": a})
            await until(lambda: not s.running)
        assert why is not None
        self.assertEqual(why, "refused server 13: its initial voters are [1, 2, 3, 4, 5], and this server's are "
                              "[1, 2, 3], so a majority of each can be found with no server in common, and each could "
                              "elect a leader in the same term. initial_voters must be the same on every server. This "
                              "server stops; correct the misconfigured servers and start them again, on directories "
                              "made afresh if they had taken any entries")
        self.assertNotIn(13, s.storage.peers)
        self.assertIsInstance(s.failure, VotersMismatch)
        self.assertEqual(str(s.failure), why)
        self.assertEqual(s.mismatched_voters[13], [1, 2, 3, 4, 5])
        self.assertEqual(logs.output, [f"ERROR:raft_kv.server:server 1: {why}"])  # no traceback
        # Once stopped, a second such peer is refused without failing it again.
        first = s.failure
        self.assertEqual(await s._check_hello(14, {"voters": []}), why.replace("13", "14").replace(
            "[1, 2, 3, 4, 5], and", "[], and"))
        self.assertIs(s.failure, first)
        # A server whose voters are not all of its addresses sends and compares its own list.
        d = await self.make(3, initial_voters=[2, 1])
        self.assertEqual(d.servers[3].transport.voters, [1, 2])
        self.assertIsNone(await d.servers[3]._check_hello(9, {"voters": [1, 2, 3]}))  # overlapping: taken

    async def test_a_cluster_written_by_d7285c7_starts_keeps_its_data_and_moves_to_the_format(self) -> None:
        # tests/fixtures/dir-d7285c7: three servers' directories from that commit (format 1, no
        # IDENTITY), started with this code; PRODUCTION_PLAN.md's phase 1 is done only when one opens.
        c = Cluster([1, 2, 3], os.path.join(self.root, "old"), snapshot_threshold=4, lease_reads=True)
        self.cluster = c
        for i in c.ids:
            shutil.copytree(os.path.join(os.path.dirname(__file__), "fixtures", "dir-d7285c7", str(i)), os.path.join(c.root, str(i)))
            await c.start(i)
        old = {"k0": 18, "k1": 19, "k2": 14, "k3": 15, "k4": 16, "k5": 17}
        self.assertEqual(await c.propose({"k": "new", "v": 1}), None)
        await until(lambda: all(cast(KV, s.state_machine).d == {**old, "new": 1} for s in c.servers.values()))
        # Reads see the old data too, and enough new entries move every server to a checkpoint in
        # this format.
        leader = await c.leader()
        self.assertEqual(await leader.read(lambda m: cast(KV, m).d["k1"]), 19)
        for k in range(8):
            await c.propose({"k": "new", "v": k + 2})
        def formats() -> list[int]:
            out = []
            for i in c.ids:
                d = os.path.join(c.root, str(i))
                with open(os.path.join(d, max(f for f in os.listdir(d) if f.startswith("checkpoint-"))), "rb") as f:
                    out.append(json.loads(storage.read_frames(f.read())[0][0]).get("format", 1))
            return out
        await until(lambda: formats() == [2] * 3)
        for i in c.ids:
            self.assertTrue(os.path.exists(os.path.join(c.root, str(i), "IDENTITY")))
            self.assertIsNone(c.servers[i].failure)

    async def test_on_initial_voters_until_a_snapshot_or_a_configuration_entry(self) -> None:
        # After either, a server never reads initial_voters again (node._refresh_config), so a
        # difference in them is harmless and is not compared.
        c = await self.make(snapshot_threshold=3)
        leader = await c.leader()
        self.assertTrue(all(s.node is not None and s.node.on_initial_voters() for s in c.servers.values()))
        for k in range(8):
            await leader.propose({"k": "a", "v": k})
        await until(lambda: leader.view().snapshot_index > 0)
        self.assertEqual(leader.view().voters, (1, 2, 3))  # no configuration entry: a snapshot alone
        assert leader.node is not None
        self.assertFalse(leader.node.on_initial_voters())
        d = await self.make(snapshot_threshold=1000)
        leader = await d.leader()
        await leader.propose({"k": "a", "v": 1})
        self.assertTrue(all(s.node is not None and s.node.on_initial_voters() for s in d.servers.values()))
        other = next(i for i in (1, 2, 3) if i != leader.id)
        await leader.change_config([i for i in (1, 2, 3) if i != other])  # remove a follower
        assert leader.node is not None
        self.assertEqual(leader.view().snapshot_index, 0)  # a configuration entry alone
        self.assertFalse(leader.node.on_initial_voters())

    async def test_check_peer_records_a_first_id_once_and_refuses_another(self) -> None:
        c = await self.make()
        s = c.servers[1]
        await until(lambda: set(s.storage.peers) == {2, 3})  # its own peers recorded first
        a, b, d = "a" * 32, "b" * 32, "d" * 32
        calls: list[int] = []
        real = s.storage.remember_peer

        def slow(p: int, i: str) -> str:
            calls.append(p)
            time.sleep(0.05)
            return real(p, i)

        with mock.patch.object(s.storage, "remember_peer", side_effect=slow):
            self.assertEqual(await asyncio.gather(*[s._check_peer(9, a) for _ in range(5)]), [None] * 5)
            # Two ids racing for one peer: the first recorded is taken, the other refused.
            first, second = await asyncio.gather(s._check_peer(12, a), s._check_peer(12, b))
        self.assertEqual(calls, [9, 12])  # one write per peer, however many connections raced to it
        self.assertEqual(s.storage.peers[9], a)
        self.assertEqual(s.storage.peers[12], a)
        self.assertIsNone(first)
        self.assertRegex(second or "", f"^refused server 12: .*\\(id {b}, was {a}\\)")
        # A connection cancelled while its write runs (the peer hung up) leaves the write going; a
        # second connection with another id waits for it, and is held to the id it recorded.
        with mock.patch.object(s.storage, "remember_peer", side_effect=slow):
            cancelled = asyncio.ensure_future(s._check_peer(15, a))
            await asyncio.sleep(0.01)
            cancelled.cancel()
            later = await s._check_peer(15, b)
        self.assertRegex(later or "", f"^refused server 15: .*\\(id {b}, was {a}\\)")
        self.assertEqual(s.storage.peers[15], a)
        self.assertIsNone(await s._check_peer(10, None))  # an older server: nothing to compare
        self.assertNotIn(10, s.storage.peers)
        # One on record that sends no id, as after going back to code from before 2026-12-14, is
        # taken unchecked too (DECISIONS.md: not covered).
        self.assertIsNone(await s._check_peer(9, None))
        with self.assertRaisesRegex(ValueError, "^not a directory id"):
            await s._check_peer(11, "x")
        with mock.patch.object(s.storage, "remember_peer", side_effect=OSError("disk")):
            with self.assertLogs("raft_kv.server", logging.ERROR) as said:
                for _ in range(2):  # refused each time, and said once
                    self.assertEqual(await s._check_peer(11, b),
                                     "refused server 11: its directory id could not be recorded: disk")
            self.assertEqual(len(said.records), 1, said.output)
        self.assertNotIn(11, s.storage.peers)
        self.assertIsNone(await s._check_peer(11, b))  # checked afresh the next time
        with mock.patch.object(s.storage, "remember_peer", side_effect=StorageError("storage is not open")):
            self.assertEqual(await s._check_peer(13, a),
                             "refused server 13: its directory id could not be recorded: storage is not open")
        self.assertNotIn(13, s.storage.peers)
        with self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            why = await s._check_peer(9, b)
            self.assertEqual(await s._check_peer(9, b), why)
            self.assertIsNotNone(await s._check_peer(9, d))
        self.assertEqual(len(logs.records), 1, logs.output)  # one that comes with a new id each time fills no log
        with mock.patch("raft_kv.server.PEER_LOG_EVERY", 0), self.assertLogs("raft_kv.server", logging.ERROR) as logs:
            for _ in range(2):
                self.assertIsNotNone(await s._check_peer(9, d))
        self.assertEqual(len(logs.records), 1, logs.output)  # and in time each is said, once
        assert why is not None
        self.assertRegex(why, f"^refused server 9: its data directory is not the one it had \\(id {b}, was {a}\\)")
        self.assertEqual(s.refused_peers, {9: d, 12: b, 15: b})
        self.assertIsNone(await s._check_peer(9, a))
        # A record being written when the server stops is on the disk when stop() returns.
        def slower(p: int, i: str) -> str:
            time.sleep(0.3)
            return real(p, i)

        with mock.patch.object(s.storage, "remember_peer", side_effect=slower):
            pending = asyncio.ensure_future(s._check_peer(14, d))
            await asyncio.sleep(0.05)
            s._heard = dict(s.storage.heard)  # no write of HEARD, whose wait would cover for this one's
            await c.stop(1)
        self.assertIsNone(await pending)
        on_disk = Storage(os.path.join(c.root, "1"), 1, "fsync")
        on_disk.open()
        self.assertEqual({k: on_disk.peers[k] for k in (9, 11, 14)}, {9: a, 11: b, 14: d})
        on_disk.close()
        # Durable: after a restart the record is the same.
        s = await c.start(1)
        self.assertEqual({k: s.storage.peers[k] for k in (9, 11, 14)}, {9: a, 11: b, 14: d})
        # A write that fails while stop() waits for it does not stop the stop.
        def failing(p: int, i: str) -> str:
            time.sleep(0.2)
            raise OSError("disk")

        with mock.patch.object(s.storage, "remember_peer", side_effect=failing), \
                self.assertNoLogs("raft_kv.server", logging.ERROR):  # it is stopping: nothing to tell
            pending = asyncio.ensure_future(s._check_peer(16, d))
            await asyncio.sleep(0.05)
            await c.stop(1)
            self.assertEqual(await pending, "refused server 16: its directory id could not be recorded: disk")
        self.assertFalse(s.running)
        # A server whose storage refused to open (another node's directory) stops cleanly.
        other = os.path.join(self.root, "foreign")
        ready(other, 2)  # an IDENTITY for node 2
        bad = Server(9, {9: ("127.0.0.1", free_ports(1)[0])}, other, KV(), RaftConfig(random=random.random), sync_mode="fsync")
        with self.assertRaisesRegex(StorageError, "belongs to node 2, not 9$"):
            await bad.start()
        await bad.stop()
        self.assertIsNone(bad._peer_pool)

    async def converged(self, c: Cluster, want: dict[str, Any]) -> None:
        await until(lambda: all(d == want for d in c.states().values()))

    async def test_elects_replicates_reads_and_redirects(self) -> None:
        # Everything here assumes one leader throughout: the results' order, the batches counted
        # on it, and the followers' redirects to it. If leadership moves, it starts again.
        async def body(c: Cluster) -> None:
            leader = await c.leader()
            results = await asyncio.gather(*[leader.propose({"k": str(i % 7), "v": i}) for i in range(300)],
                                           return_exceptions=True)
            for r in results:
                if isinstance(r, (NotLeader, ProposalLost)):
                    raise self.moved(leader, r)
            # Each set returns the value before it: the previous i with the same key, in proposal order.
            self.assertEqual(results, [None if i < 7 else i - 7 for i in range(300)])
            want = {str(k): max(i for i in range(300) if i % 7 == k) for k in range(7)}
            try:
                self.assertEqual(await leader.read(lambda sm: dict(sm.d)), want)
            except (NotLeader, ReadAborted) as err:
                raise self.moved(leader, err)
            await self.converged(c, want)
            self.assertLess(leader.batches, 300)  # proposals shared batches
            self.assertLess(leader.storage.syncs, 300)
            self.assertGreater(leader.storage.checkpoints, 0)  # compaction ran (from 32 entries: snapshot_expansion)
            if stale(leader):
                raise Moved("it no longer leads, before the redirects")
            follower = next(s for s in c.servers.values() if s is not leader)
            for call in (follower.propose({"k": "x", "v": 1}), follower.read(lambda sm: 0)):
                with self.assertRaises(NotLeader) as e:
                    await call
                self.assertEqual(e.exception.leader_id, leader.id)
                self.assertEqual(e.exception.leader_address, c.addrs[leader.id])
        await self.attempt(body)

    async def test_survives_leader_loss_and_a_restarted_server_catches_up(self) -> None:
        c = await self.make()
        for i in range(100):
            await c.propose({"k": "a", "v": i})
        old = await c.leader()
        while not c.leads(old):  # leadership moved since it was found: stop whoever leads now
            await asyncio.sleep(0.02)
            old = await c.leader(hook=False)
        await c.stop(old.id)
        for i in range(100, 200):
            await c.propose({"k": "a", "v": i})
        new = await c.leader()
        self.assertNotEqual(new.id, old.id)
        # The old leader comes back from its own directory, far behind: the leader's log was
        # compacted past where it stopped, so it catches up from a snapshot.
        back = await c.start(old.id)
        await self.converged(c, {"a": 199})
        self.assertGreaterEqual(back.view().snapshot_index, 100)
        self.assertEqual(back.state_machine.applied, 200)  # type: ignore[attr-defined]

    async def test_a_snapshot_larger_than_a_frame_reaches_a_lagging_server_in_pieces(self) -> None:
        # Frames of at most 128 KiB, pieces of 16 KiB, and about 600 KiB of state: before figure 13's
        # pieces, the whole snapshot went in one InstallSnapshot, over max_frame, and was dropped.
        frame, piece = 128 << 10, 16 << 10
        # Four entries a message, so a 10 KB command fits: max_command_bytes is max_frame / (2 x 4).
        c = await self.make(transport={"max_frame": frame}, snapshot_chunk_size=piece, max_entries_per_message=4)
        old = await c.leader()
        lagging = next(i for i in c.ids if i != old.id)
        await c.stop(lagging)
        want = {str(i): "x" * 10_000 + str(i) for i in range(60)}
        for k, v in want.items():
            await c.propose({"k": k, "v": v})
        leader = await c.leader()
        size = len(snapshot_text(leader._snapshot()))
        self.assertGreater(size, 4 * frame)
        back = await c.start(lagging)
        await self.converged(c, want)
        self.assertGreater(back.view().snapshot_index, 0)  # it came in a snapshot, not as entries
        # On every server: leadership may have moved since `leader` was found.
        self.assertEqual(sum(s.transport.too_large for s in c.servers.values()), 0)

    def test_a_piece_that_cannot_fit_a_frame_is_refused_at_construction(self) -> None:
        with self.assertRaisesRegex(ValueError, "does not fit max_frame"):
            Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "x"), 1), KV(),
                   RaftConfig(random=random.random, snapshot_chunk_size=64 << 10), transport_options={"max_frame": 128 << 10})

    async def test_a_whole_cluster_restart_keeps_every_acknowledged_write(self) -> None:
        c = await self.make()
        acked = {}
        for i in range(150):
            acked[str(i % 13)] = i
            await c.propose({"k": str(i % 13), "v": i})
        for i in list(c.servers):
            await c.stop(i)
        for i in c.ids:
            await c.start(i)
        self.assertEqual(await c.read(lambda sm: dict(sm.d)), acked)
        await self.converged(c, acked)

    async def test_a_leader_without_a_majority_answers_nothing(self) -> None:
        async def body(c: Cluster) -> None:
            leader = await c.leader()
            try:
                await leader.propose({"k": "a", "v": 1})
            except NotLeader as e:
                raise self.moved(leader, e)
            for i in [i for i in c.ids if i != leader.id]:
                await c.stop(i)
            if stale(leader):
                raise Moved("it no longer led when the others stopped")
            try:
                await leader.propose({"k": "a", "v": 2}, timeout=0.5)
                self.fail("a leader without a majority applied a command")
            except OutcomeUnknown:
                pass
            except NotLeader as e:
                raise self.moved(leader, e)
            with self.assertRaises((ReadAborted, NotLeader)):
                await leader.read(lambda sm: sm.d["a"], timeout=0.5)
            # check_quorum: it steps down once it has heard from no majority for an election timeout.
            await until(lambda: leader.view().role != "leader")
        await self.attempt(body)

    async def test_a_failing_command_reaches_its_proposer_and_the_server_goes_on(self) -> None:
        # Through c.propose, which finds whichever server leads now: leadership can move between
        # finding the leader and proposing (CI, run 47671712177: NotLeader). NotLeader and
        # ProposalLost mean the command was not applied, and no server stops here, so c.propose's
        # retry of ServerStopped (which can follow an append) never comes up. Each attempt gets
        # the 5 s a direct propose() had, not c.propose's default 1 s.
        c = await self.make()
        with self.assertRaises(KeyError):
            await c.propose({"op": "fail"}, timeout=5.0)
        self.assertEqual(await c.propose({"k": "a", "v": 1}, timeout=5.0), None)
        self.assertTrue(all(s.running for s in c.servers.values()))
        with self.assertRaises(ValueError):
            await c.propose({"k": "a", "v": float("nan")}, timeout=5.0)
        # A lone surrogate: JSON with ASCII escapes holds it, the log's UTF-8 cannot, and it stopped
        # the leader. Refused before anything is proposed, as a command and as a client id.
        for k in ("\ud800", "a\udfffb"):
            with self.assertRaises(ValueError):
                await c.propose({"k": k, "v": 1}, timeout=5.0)
            with self.assertRaises(ValueError):
                await c.propose({"k": "a", "v": [k]}, timeout=5.0)
            with self.assertRaises(ValueError):
                await c.servers[1].propose_in_session(k, 1, {"k": "a", "v": 1})
            with self.assertRaises(ValueError):
                await c.servers[1].propose_in_session("x", 1, {"k": "a", "v": k})
        self.assertEqual(await c.propose({"k": "\u00e9\U0001f600", "v": 2}, timeout=5.0), None)
        self.assertTrue(all(s.running for s in c.servers.values()), [s.failure for s in c.servers.values()])

    async def test_membership_add_a_new_server_then_remove_an_old_one(self) -> None:
        # Server 4 has an address from the start but is not an initial voter. A server that lost its
        # disk must not come back under its old id (it could vote twice in a term, and the leader
        # trusts the match index it had): a replacement joins under a new id, like this.
        c = await self.make(4, initial_voters=[1, 2, 3])
        for i in range(80):
            await c.propose({"k": "a", "v": i})
        # Each step goes to whichever server leads, and starts again there if leadership moves:
        # add_server answers False, and a leader that loses leadership drops the catch-up, and
        # change_config raises NotLeader, ProposalLost or OutcomeUnknown.
        def added() -> bool:
            return any(c.leads(s) and 4 in s.view().voters and s.view().commit_index >= s.view().config_index
                       for s in c.servers.values())

        for _ in range(10):
            leader = await c.leader()
            if added():
                break
            self.assertEqual(leader.view().voters, (1, 2, 3))
            if await leader.add_server(4):
                try:
                    await until(lambda: added() or not c.leads(leader))
                except AssertionError:
                    continue
                if added():
                    break
        else:
            self.fail("server 4 was not added")
        self.assertGreater(c.servers[4].view().snapshot_index, 0)  # caught up from a snapshot
        leader = await c.leader()
        gone = next(i for i in (1, 2, 3) if i != leader.id)
        for _ in range(10):
            leader = await c.leader()
            if gone not in leader.view().voters and c.leads(leader) and leader.view().commit_index >= leader.view().config_index:
                break
            try:
                await leader.change_config([i for i in c.ids if i != gone])
                break
            except (NotLeader, ProposalLost, OutcomeUnknown) as e:
                if not stale(leader) and not isinstance(e, OutcomeUnknown):
                    raise
                await asyncio.sleep(0.05)
        else:
            self.fail(f"server {gone} was not removed")
        await c.stop(gone)
        await c.propose({"k": "a", "v": 80})
        await self.converged(c, {"a": 80})
        self.assertEqual(len(c.servers), 3)

    async def test_stop_fails_pending_calls(self) -> None:
        async def body(c: Cluster) -> None:
            leader = await c.leader()
            for i in [i for i in c.ids if i != leader.id]:
                await c.stop(i)
            if stale(leader):
                raise Moved("it no longer led when the others stopped")
            pending = asyncio.ensure_future(leader.propose({"k": "a", "v": 1}, timeout=None))
            await asyncio.sleep(0.05)
            if pending.done() and isinstance(pending.exception(), NotLeader):
                raise self.moved(leader, cast(BaseException, pending.exception()))
            await c.stop(leader.id)
            with self.assertRaises(ServerStopped):
                await pending
            with self.assertRaises(ServerStopped):
                await leader.propose({"k": "a", "v": 2})
        await self.attempt(body)

    async def test_a_malformed_peer_message_closes_its_connection_not_the_server(self) -> None:
        c = await self.make()
        leader = await c.leader()
        victim = next(s for s in c.servers.values() if s is not leader)
        other = next(i for i in c.ids if i not in (leader.id, victim.id))
        for msg in ({"type": "AppendEntries"}, {"type": "AppendEntries", "term": "x"}, {"type": "RequestVote", "term": 1, "candidateId": leader.id, "lastLogIndex": 0, "lastLogTerm": 0}):
            r, w = await asyncio.open_connection(*c.addrs[victim.id])
            w.write(encode({"raft": 1, "from": other}) + encode(msg))
            await w.drain()
            async with asyncio.timeout(5):
                self.assertEqual(await r.read(), b"")  # refused: the connection is closed
            w.close()
        self.assertTrue(victim.running, victim.failure)
        await c.propose({"k": "a", "v": 1})
        await self.converged(c, {"a": 1})

    async def test_a_call_given_up_while_queued_proposes_nothing_and_breaks_nothing(self) -> None:
        c = await self.make()
        leader = await c.leader()
        follower = next(s for s in c.servers.values() if s is not leader)
        for s in (leader, follower):
            for _ in range(3000):  # a backlog, so the calls below wait in the inbox
                s._enqueue(lambda: None)
            calls = [asyncio.ensure_future(s.propose({"k": "x", "v": 1})), asyncio.ensure_future(s.read(lambda sm: 0))]
            await asyncio.sleep(0)
            for t in calls:
                t.cancel()
            timed_out = [s.propose({"k": "x", "v": 2}, timeout=0.0001), s.read(lambda sm: 0, timeout=0.0001)]
            for co, exc in zip(timed_out, (OutcomeUnknown, ReadAborted)):
                with self.assertRaises(exc):
                    await co
        await until(lambda: not leader._inbox and not follower._inbox)
        self.assertTrue(leader.running and follower.running, (leader.failure, follower.failure))
        # Through c.propose: leadership may have moved since. Then nothing anywhere holds x.
        self.assertEqual(await c.propose({"k": "a", "v": 1}), None)
        await self.converged(c, {"a": 1})

    async def test_a_proposal_is_decided_when_its_index_applies(self) -> None:
        # Two proposals placed at one index in different terms (a leader that lost its entry and
        # led again): whichever term's entry applies decides both, and nothing earlier does.
        async def body(c: Cluster) -> None:
            leader = await c.leader()
            v = leader.view()
            index, term = v.last_log_index + 1, v.term
            loop = asyncio.get_running_loop()
            older, newer = loop.create_future(), loop.create_future()
            leader._track({"index": index, "term": term - 1}, older)
            leader._track({"index": index, "term": term}, newer)
            self.assertFalse(older.done())
            try:
                result = await leader.propose({"k": "a", "v": 1})  # takes that index, this term
            except NotLeader as e:
                raise self.moved(leader, e)
            self.assertEqual(result, None)
            self.assertEqual(newer.result(), None)
            with self.assertRaises(ProposalLost):
                older.result()
        await self.attempt(body)

    async def test_an_in_process_caller_gets_its_own_copy_of_a_result(self) -> None:
        async def body(c: Cluster) -> None:
            leader = await c.leader()
            try:
                cid = await leader.register()
                await leader.propose_in_session(cid, 1, {"k": "x", "v": {"a": 1}})
                first = await leader.propose_in_session(cid, 2, {"k": "x", "v": 2})
                self.assertEqual(first, {"a": 1})
                first["a"] = 99  # the caller's to change: not the session table's record
                again = await leader.propose_in_session(cid, 2, {"k": "x", "v": 2})  # a repeat: the record
                self.assertEqual(again, {"a": 1})
                await leader.propose({"k": "y", "v": [1]})
                got = await leader.propose({"k": "y", "v": 0})
                got.append(2)
                self.assertEqual(await leader.read(lambda sm: sm.d["y"]), 0)
            except (NotLeader, ProposalLost) as e:
                raise self.moved(leader, e)
        await self.attempt(body)

    async def test_a_call_that_times_out_or_is_cancelled_leaves_nothing_behind(self) -> None:
        c = await self.make()
        leader = await c.leader()
        for i in [i for i in c.ids if c.servers[i] is not leader]:
            await c.stop(i)  # no majority: nothing commits
        with self.assertRaises(OutcomeUnknown):
            await leader.propose({"k": "t", "v": 1}, timeout=0.05)
        task = asyncio.ensure_future(leader.propose({"k": "t", "v": 2}, timeout=5.0))
        await until(lambda: len(leader._proposals) == 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(leader._proposals, {})
        self.assertEqual(leader._waiting, set())
        with self.assertRaises(ReadAborted):
            await leader.read(lambda sm: 0, timeout=0.05)
        self.assertEqual(leader._reads, {})
        self.assertEqual(leader._waiting, set())

    async def test_an_entry_applied_after_its_caller_was_cancelled_is_skipped(self) -> None:
        # A cancelled caller's future is cancelled at once, but drop() runs only when its task
        # resumes: in between, the entry can apply. It must not try to answer it.
        c = await self.make()
        s = c.servers[3]
        loop = asyncio.get_running_loop()
        gone, waiting = loop.create_future(), loop.create_future()
        s._track({"index": 1, "term": 1}, gone)
        s._track({"index": 1, "term": 1}, waiting)
        gone.cancel()
        s._apply(1, {"term": 1, "command": {"command": {"k": "a", "v": 1}}})
        self.assertTrue(gone.cancelled())
        self.assertIsNone(waiting.result())
        self.assertIsNone(s.failure)

    async def test_a_read_ready_after_its_caller_was_cancelled_is_skipped_and_so_is_a_failure(self) -> None:
        # As for entries: a cancelled reader's future is cancelled before drop() removes it.
        from raft_kv.server import _PendingRead
        c = await self.make()
        s = c.servers[3]
        loop = asyncio.get_running_loop()
        gone, waiting = loop.create_future(), loop.create_future()
        s._reads[7] = _PendingRead(lambda sm: "read", gone, True, 1)
        s._reads[8] = _PendingRead(lambda sm: "read", waiting, True, 1)
        gone.cancel()
        s._read_ready(7)
        s._read_ready(8)
        self.assertTrue(gone.cancelled())
        self.assertEqual(await asyncio.wait_for(waiting, 5), "read")
        later = loop.create_future()
        s._waiting.update((gone, later))
        s._fail_all(ServerStopped("stopping"))  # skips the cancelled one too
        self.assertTrue(gone.cancelled())
        self.assertIsInstance(later.exception(), ServerStopped)

    async def test_proposals_inside_a_restored_snapshot_are_unknown(self) -> None:
        c = await self.make()
        s = c.servers[3]  # not server 1, which starts the first election (make): a follower, as a rule
        loop = asyncio.get_running_loop()
        inside, after = loop.create_future(), loop.create_future()
        s._track({"index": 5, "term": 1}, inside)
        s._track({"index": 9, "term": 1}, after)
        s._restore({"lastIncludedIndex": 7, "lastIncludedTerm": 1, "config": c.ids, "data": json.loads(s._snapshot().json)})
        with self.assertRaises(OutcomeUnknown):
            inside.result()
        self.assertFalse(after.done())
        after.cancel()

    async def test_a_timer_re_armed_before_its_firing_is_handled_is_dropped(self) -> None:
        c = await self.make()
        s = c.servers[3]  # not server 1, which starts the first election (make): a follower, as a rule
        fired: list[str] = []
        assert s.node is not None
        s.node.on_timer = fired.append  # type: ignore[assignment, method-assign]
        s._set_timer("transfer", 60_000)
        handle = s._timers["transfer"]
        fire = handle._callback  # type: ignore[attr-defined]
        handle.cancel()
        fire()  # it fires: the timer input waits in the inbox
        s._set_timer("transfer", 60_000)  # and is re-armed before the inbox reaches it
        await until(lambda: not s._inbox)
        self.assertEqual([k for k in fired if k == "transfer"], [])
        s._set_timer("transfer", 0)
        await until(lambda: "transfer" in fired)

    async def test_a_read_is_aborted_when_its_leader_steps_down(self) -> None:
        async def body(c: Cluster) -> None:
            leader = await c.leader()
            for i in [i for i in c.ids if i != leader.id]:
                await c.stop(i)
            if stale(leader):
                raise Moved("it no longer led when the others stopped")
            t0 = asyncio.get_running_loop().time()
            with self.assertRaises(ReadAborted):
                await leader.read(lambda sm: 0, timeout=10)
            # Aborted when check_quorum stepped it down, well before the timeout: it checks every
            # election_timeout_min_ms (1 s here), so within about 2 s, 3 s under planted stalls.
            self.assertLess(asyncio.get_running_loop().time() - t0, 5)
            self.assertNotEqual(leader.view().role, "leader")
        await self.attempt(body)

    async def test_a_backlog_stops_reading_from_peers(self) -> None:
        c = await self.make()
        s = c.servers[3]  # not server 1, which starts the first election (make): a follower, as a rule
        for _ in range(INBOX_MAX + 10):
            s._enqueue(lambda: None)
        self.assertFalse(s._room.is_set())  # type: ignore[union-attr]
        await until(lambda: len(s._inbox) < INBOX_MAX)
        await until(lambda: s._room.is_set())  # type: ignore[union-attr]
        self.assertTrue(s.running)

    async def test_a_message_over_max_frame_is_dropped_at_the_sender(self) -> None:
        addrs = dict(zip((1, 2), [("127.0.0.1", p) for p in free_ports(2)]))
        errors: list[str] = []
        t = Transport(1, addrs, lambda f, m: None, max_frame=100, on_error=errors.append)
        t.send(2, {"type": "AppendEntries", "pad": "x" * 200})
        self.assertEqual((t.too_large, t._peers[2].queue), (1, deque()))
        self.assertEqual(len(errors), 1)
        t.queue_bytes = 300
        for _ in range(10):
            t.send(2, {"type": "X", "pad": "y" * 60})
        self.assertLessEqual(t._peers[2].queued_bytes, 300)
        self.assertEqual(t._peers[2].queued_bytes, sum(len(f) for f in t._peers[2].queue))


class LeasePromiseTest(unittest.IsolatedAsyncioTestCase):
    """A server whose settings would break what it promised a leader (lease_reads) waits that out first."""

    LONG: dict[str, Any] = {"lease_reads": True, "election_timeout_min_ms": 1000, "election_timeout_max_ms": 2000}
    SHORT: dict[str, Any] = {"election_timeout_min_ms": 60, "election_timeout_max_ms": 90, "heartbeat_interval_ms": 20}

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    async def restarted_followers_leave_the_lease_alone(self, **after: Any) -> None:
        c = Cluster([1, 2, 3], self.root, **self.LONG)
        try:
            for i in c.ids:
                await c.start(i)
            c.servers[1]._set_timer("election", 0)
            old = await c.leader()
            await old.propose({"op": "set", "k": "x", "v": 1})
            node = old.node
            assert node is not None
            await until(node.holds_lease)  # its first round after the election is in
            others = [i for i in c.ids if i != old.id]
            for i in others:
                await c.stop(i)
            # Cut off: from here it hears nothing and is heard by no one.
            heard = cast(Any, old)
            heard.transport.on_message = lambda *a: None
            heard.transport.send = lambda *a: None
            c.config = {**c.config, **after}
            await asyncio.gather(*(c.start(i) for i in others))
            new: list[Server] = []

            def elected() -> bool:
                new[:] = [c.servers[i] for i in others if c.servers[i].view().role == "leader"]
                return bool(new)

            await until(elected, 10)
            await new[0].propose({"op": "set", "k": "x", "v": 2})
            with self.assertRaises((ReadAborted, NotLeader)):
                self.fail(f"read {await old.read(lambda m: m.d['x'], timeout=0.2)} after a newer leader wrote 2")
        finally:
            for i in list(c.servers):
                await c.stop(i)

    async def test_no_stale_read_after_followers_restart_with_leases_off(self) -> None:
        await self.restarted_followers_leave_the_lease_alone(**self.SHORT, lease_reads=False)

    async def test_no_stale_read_after_followers_restart_with_a_shorter_timeout(self) -> None:
        await self.restarted_followers_leave_the_lease_alone(**self.SHORT)

    def server(self, min_ms: float, leases: bool = True, drift: float = 0) -> Server:
        cfg = RaftConfig(random=random.random, batch=True, lease_reads=leases, election_timeout_min_ms=cast(int, min_ms),
                         election_timeout_max_ms=5000, heartbeat_interval_ms=20, max_clock_drift=drift)
        return Server(1, {1: ("127.0.0.1", self.port)}, ready(os.path.join(self.root, "1"), 1), KV(), cfg, sync_mode="fsync")

    async def asyncSetUp(self) -> None:
        self.port = free_ports(1)[0]

    def on_disk(self) -> float:
        st = Storage(ready(os.path.join(self.root, "1"), 1), 1, "fsync")
        try:
            st.open()
            return st.promised
        finally:
            st.close()

    async def test_only_a_start_that_would_break_the_last_promise_waits(self) -> None:
        waited: list[float] = []
        written: list[float] = []

        async def wait_out(s: float) -> None:
            waited.append(s)

        def write(ms: float) -> None:
            written.append(ms)
            real(ms)

        # (minimum timeout, leases on, clock drift) -> how long the start waits, and what is then recorded.
        # The drift does not shorten the wait: the same clock measures it.
        steps: list[tuple[tuple[float, bool, float], Optional[float], float]] = [
            ((123, False, 0), None, 0), ((123, True, 0), None, 123), ((123, True, 0), None, 123), ((456, True, 0.2), None, 456),
            ((455.5, True, 0.2), 0.456, 455.5), ((456, False, 0), 0.4555, 0), ((60, False, 0), None, 0), ((77, True, 0), None, 77),
            ((60, True, 0), 0.077, 60)]
        last = 0.0
        for (min_ms, leases, drift), wait, recorded in steps:
            with self.subTest(min_ms=min_ms, leases=leases):
                waited.clear()
                written.clear()
                s = self.server(min_ms, leases, drift)
                real = s.storage.promise
                with mock.patch.object(s, "_wait_out", wait_out), \
                        mock.patch.object(s.storage, "promise", write):
                    await s.start()
                    await s.stop()
                self.assertEqual(waited, [] if wait is None else [wait])
                self.assertEqual(self.on_disk(), recorded)
                self.assertEqual(written, [] if recorded == last else [recorded])  # two syncs, only when it changes
                last = recorded
                if min_ms == 123 and not leases:  # never had leases on: no file, and no syncs for one
                    self.assertFalse(os.path.exists(os.path.join(self.root, "1", "PROMISE")))

    async def begun(self, s: Server) -> "asyncio.Task[None]":
        """s's start(), now waiting."""
        t = asyncio.ensure_future(s.start())
        await asyncio.sleep(0.05)
        self.assertFalse(t.done())
        return t

    async def test_while_it_waits_it_takes_no_part_and_an_interrupted_wait_starts_again(self) -> None:
        s = self.server(1500)
        await s.start()
        await s.stop()
        s = self.server(60, False)
        t = await self.begun(s)
        self.assertFalse(s.running)
        self.assertIsNone(s.node)
        with self.assertRaises(OSError):
            await asyncio.open_connection("127.0.0.1", self.port)
        with self.assertRaisesRegex(RuntimeError, "starts once"):
            await s.start()
        t.cancel()  # as a crash would
        with self.assertRaises(asyncio.CancelledError):
            await t
        self.assertEqual(self.on_disk(), 1500)  # the directory was let go, and still says it
        s = self.server(60, False)
        began = time.monotonic()
        await s.start()
        self.assertGreaterEqual(time.monotonic() - began, 1.5)
        await s.stop()
        self.assertEqual(self.on_disk(), 0)

    async def test_stopped_while_it_waits_it_never_starts(self) -> None:
        s = self.server(5000)
        await s.start()
        await s.stop()
        s = self.server(60)
        t = await self.begun(s)
        await s.stop()
        with self.assertRaises(ServerStopped):
            async with asyncio.timeout(2):  # at once, not when the wait would have ended
                await t
        self.assertFalse(s.running)
        self.assertIsNone(s.node)
        self.assertEqual(self.on_disk(), 5000)
        with self.assertRaisesRegex(RuntimeError, "starts once"):
            await s.start()

    async def test_a_start_that_failed_can_be_tried_again_and_lets_the_directory_go(self) -> None:
        s = self.server(60)
        busy = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", self.port)
        with self.assertRaises(OSError):
            await s.start()
        self.assertEqual(self.on_disk(), 60)
        st = Storage(ready(os.path.join(self.root, "1"), 1), 1, "fsync")  # meanwhile another run, with a longer timeout
        st.open()
        st.promise(1500)
        st.close()
        t = await self.begun(s)
        t.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await t
        self.assertEqual(self.on_disk(), 1500)
        busy.close()
        await busy.wait_closed()
        await s.start()
        self.assertTrue(s.running)
        await s.stop()

    async def test_a_server_that_cannot_record_its_promise_does_not_start(self) -> None:
        s = self.server(300)
        with mock.patch.object(s.storage, "promise", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(OSError, "disk full"):
                await s.start()
        self.assertFalse(s.running)
        self.assertIsNone(s.node)
        self.assertEqual(self.on_disk(), 0)  # and the directory was let go


class AskAgainServerTest(unittest.IsolatedAsyncioTestCase):
    """A follower read whose request to the leader is lost (DECISIONS.md, "Follower reads asked again")."""

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.cluster: Optional[Cluster] = None

    async def asyncTearDown(self) -> None:
        if self.cluster is not None:
            for i in list(self.cluster.servers):
                await self.cluster.stop(i)
        shutil.rmtree(self.root, True)

    async def test_a_follower_read_whose_request_is_lost_is_answered_after_it_asks_again(self) -> None:
        # Before, it waited until the term changed: with timeout=None, for as long as the leader
        # held office.
        self.cluster = c = Cluster([1, 2, 3], self.root, follower_reads=True)
        for i in c.ids:
            await c.start(i)
        s1, s2 = c.servers[1], c.servers[2]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "x", "v": 1}))
        await until(lambda: s2.view().last_applied >= s1.view().commit_index)
        term = s1.view().term
        asked: list[float] = []
        real = s2.transport.send

        def send(to: int, msg: dict[str, Any]) -> None:
            if msg["type"] == "ReadIndex":
                asked.append(time.monotonic())
                if len(asked) == 1:
                    return  # lost
            real(to, msg)

        s2.transport.send = send  # type: ignore[method-assign]
        got = await asyncio.wait_for(s2.read(lambda sm: sm.d.get("x"), timeout=None), 10)
        self.assertEqual(got, 1)
        self.assertEqual(len(asked), 2, "asked once more, and answered")
        self.assertGreaterEqual(asked[1] - asked[0], c.config["election_timeout_min_ms"] / 1000 * 0.95,
                                "not asked again before the threshold")
        self.assertEqual((s1.view().role, s1.view().term, s2.view().term), ("leader", term, term))
        self.assertEqual(s2._node()._follower_reads, [])

    async def test_a_follower_read_its_caller_gave_up_on_is_forgotten_by_the_node(self) -> None:
        # Otherwise the follower would keep asking the leader for it.
        self.cluster = c = Cluster([1, 2, 3], self.root, follower_reads=True)
        for i in c.ids:
            await c.start(i)
        s1, s2 = c.servers[1], c.servers[2]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "x", "v": 1}))
        real = s2.transport.send
        s2.transport.send = lambda to, msg: None if msg["type"] == "ReadIndex" else real(to, msg)  # type: ignore[method-assign]
        with self.assertRaises(ReadAborted):
            await s2.read(lambda sm: sm.d.get("x"), timeout=0.2)
        await until(lambda: s2._node()._follower_reads == [], 2)
        self.assertEqual(s2._reads, {})


class RefusedReadServerTest(unittest.IsolatedAsyncioTestCase):
    """A follower read the leader refuses fails at once (DECISIONS.md, "Refused reads told")."""

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.cluster: Optional[Cluster] = None

    async def asyncTearDown(self) -> None:
        if self.cluster is not None:
            for i in list(self.cluster.servers):
                await self.cluster.stop(i)
        shutil.rmtree(self.root, True)

    async def test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader(self) -> None:
        # Before, it was never served: the leader answered it with an index the removed server never
        # reaches, and its term never moves, so with timeout=None it waited forever.
        self.cluster = c = Cluster([1, 2, 3], self.root, follower_reads=True)
        for i in c.ids:
            await c.start(i)
        s1, s3 = c.servers[1], c.servers[3]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "x", "v": 1}))
        await until(lambda: s3.view().last_applied >= s1.view().commit_index)
        # As a removed server usually is: the change never reaches it. Without holding it back, it
        # sometimes did, in a heartbeat already on its way (CI, GitHub Linux 3.15).
        real = s1.transport.send

        def send(to: int, msg: dict[str, Any]) -> None:
            if not (to == 3 and msg["type"] in ("AppendEntries", "InstallSnapshot")):
                real(to, msg)

        s1.transport.send = send  # type: ignore[method-assign]
        await s1.change_config([1, 2])
        self.assertEqual(s3.view().voters, (1, 2, 3), "it has not heard that it was removed")
        start = time.monotonic()
        with self.assertRaises(NotLeader) as e:
            await asyncio.wait_for(s3.read(lambda sm: sm.d.get("x"), timeout=None), 5)
        self.assertLess(time.monotonic() - start, 1.0)
        self.assertEqual((e.exception.leader_id, e.exception.leader_address), (1, s3.addresses[1]))
        self.assertEqual((s3._reads, s3._node()._follower_reads), ({}, []))
        self.assertEqual(await s1.read(lambda sm: sm.d.get("x")), 1, "the leader it names serves it")

    async def test_a_removed_server_whose_read_request_is_lost_gives_it_up_after_an_election_timeout(self) -> None:
        # It hears from no leader, so it never asks again; before, with timeout=None, it waited forever.
        self.cluster = c = Cluster([1, 2, 3], self.root, follower_reads=True)
        for i in c.ids:
            await c.start(i)
        s1, s3 = c.servers[1], c.servers[3]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "x", "v": 1}))
        await until(lambda: s3.view().last_applied >= s1.view().commit_index)
        await s1.change_config([1, 2])
        real = s3.transport.send

        def send(to: int, msg: dict[str, Any]) -> None:
            if msg["type"] != "ReadIndex":
                real(to, msg)

        s3.transport.send = send  # type: ignore[method-assign]
        start = time.monotonic()
        with self.assertRaises(NotLeader) as e:
            await asyncio.wait_for(s3.read(lambda sm: sm.d.get("x"), timeout=None), 10)
        took = time.monotonic() - start
        self.assertLess(took, 3 * c.config["election_timeout_max_ms"] / 1000)
        self.assertIsNone(e.exception.leader_id)
        self.assertEqual((s3.view().term, s3._reads, s3._node()._follower_reads), (s1.view().term, {}, []))

    async def test_a_refusal_for_a_read_its_caller_gave_up_on_or_never_made_is_skipped(self) -> None:
        from raft_kv.server import _PendingRead
        self.cluster = c = Cluster([1, 2, 3], self.root, follower_reads=True)
        s = await c.start(1)
        loop = asyncio.get_running_loop()
        gone, waiting = loop.create_future(), loop.create_future()
        s._reads[7] = _PendingRead(lambda sm: "read", gone, False, 1)
        s._reads[8] = _PendingRead(lambda sm: "read", waiting, False, 1)
        gone.cancel()
        s._read_refused(7)
        s._read_refused(8)
        s._read_refused(9)
        self.assertTrue(gone.cancelled())
        self.assertIsInstance(waiting.exception(), NotLeader)
        self.assertEqual(s._reads, {})
        self.assertIsNone(s.failure)


class SnapshotExpansionTest(unittest.IsolatedAsyncioTestCase):
    """Server's snapshot_expansion: a snapshot once the log since the last one reaches the expansion
    times the newest checkpoint, both in bytes on disk, and never sooner than the configured
    snapshot_threshold entries."""

    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)

    def server(self, threshold: int = 32, **kw: Any) -> Server:
        cfg = RaftConfig(random=random.random, snapshot_threshold=threshold)
        s = Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, f"s{len(os.listdir(self.root))}"), 1), KV(), cfg, **kw)
        s.storage.open()
        self.addCleanup(s.storage.close)
        return s

    def on_disk(self, s: Server, kind: str) -> int:
        """The newest checkpoint's or log's size, from the directory rather than from Storage."""
        names = sorted(n for n in os.listdir(s.storage.path) if n.startswith(kind + "-"))
        return os.path.getsize(os.path.join(s.storage.path, names[-1]))

    def apply(self, s: Server, n: int) -> None:
        for _ in range(n):
            s._apply(1, {"term": 1, "command": None})

    def test_the_threshold_opens_once_the_log_reaches_the_expansion_times_the_checkpoint(self) -> None:
        s = self.server()
        big = {"d": {str(i): "x" * 100 for i in range(40)}}
        s.storage.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": big}})
        s._restore({"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": json.loads(s._snapshot().json)})
        checkpoint = self.on_disk(s, "checkpoint")
        self.assertGreater(checkpoint, 4000)
        entry = {"log": {"from": 1, "entries": [{"term": 1, "command": {"command": {"k": "a", "v": "y" * 50}}}]}}
        applied = 0
        while True:
            s.storage.persist(entry)
            self.apply(s, 1)
            applied += 1
            log = self.on_disk(s, "log")
            if log >= 4 * checkpoint:
                break
            self.assertEqual(s.config.snapshot_threshold, sys.maxsize, f"log {log} of {4 * checkpoint}")
        self.assertGreater(applied, 32)
        self.assertEqual(s.config.snapshot_threshold, applied)  # the node snapshots at its next check
        data = json.loads(s._snapshot().json)  # as the node does: take it, then persist it, starting a new log
        s.storage.persist({"snapshot": {"lastIncludedIndex": applied, "lastIncludedTerm": 1, "config": [1], "data": data}})
        self.assertEqual(self.crossing(s, applied + 1), max(32, self.crossing_count))  # counted from this snapshot
        # And from a snapshot restored (InstallSnapshot): the node's count starts there too, however
        # many entries were applied before it.
        self.apply(s, 40)
        s._restore({"lastIncludedIndex": 10_000, "lastIncludedTerm": 1, "config": [1], "data": data})
        s.storage.persist({"snapshot": {"lastIncludedIndex": 10_000, "lastIncludedTerm": 1, "config": [1], "data": data}})
        self.assertEqual(self.crossing(s, 10_001), max(32, self.crossing_count))

    crossing_count = 0

    def crossing(self, s: Server, index: int) -> int:
        """Persist (at index, over and over) and apply entries until the threshold opens; returns it
        (and keeps the count)."""
        entry = {"log": {"from": index, "entries": [{"term": 1, "command": {"command": {"k": "a", "v": "y" * 50}}}]}}
        n = 0
        while True:
            s.storage.persist(entry)
            self.apply(s, 1)
            n += 1
            if s.config.snapshot_threshold != sys.maxsize:
                self.crossing_count = n
                return s.config.snapshot_threshold
            self.assertLess(n, 10_000)

    def test_the_expansion_is_the_callers(self) -> None:
        s = self.server(snapshot_expansion=0.5)
        s.storage.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": {"d": "z" * 2000}}})
        checkpoint = self.on_disk(s, "checkpoint")
        entry = {"termVote": {"currentTerm": 1, "votedFor": None}}
        while self.on_disk(s, "log") < 0.5 * checkpoint:
            self.apply(s, 1)
            self.assertEqual(s.config.snapshot_threshold, sys.maxsize)
            s.storage.persist(entry)
        self.apply(s, 1)
        self.assertNotEqual(s.config.snapshot_threshold, sys.maxsize)

    def test_never_fewer_entries_than_the_configured_threshold(self) -> None:
        s = self.server(threshold=50)
        while self.on_disk(s, "log") < 4 * self.on_disk(s, "checkpoint"):  # the first, empty one: soon past
            s.storage.persist({"termVote": {"currentTerm": 1, "votedFor": None}})
        self.apply(s, 3)
        self.assertEqual(s.config.snapshot_threshold, 50)
        self.apply(s, 60)
        self.assertEqual(s.config.snapshot_threshold, 63)

    def test_a_restart_starts_from_the_checkpoint_it_reads(self) -> None:
        s = self.server()
        s.storage.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": {"d": "q" * 3000}}})
        written = s.storage.checkpoint_bytes
        s.storage.close()
        t = Server(1, {1: ("127.0.0.1", 1)}, s.storage.path, KV(), RaftConfig(random=random.random))
        t.storage.open()
        self.addCleanup(t.storage.close)
        self.assertEqual(t.storage.checkpoint_bytes, written)
        self.assertEqual(written, self.on_disk(t, "checkpoint"))
        self.apply(t, 1)
        self.assertEqual(t.config.snapshot_threshold, sys.maxsize)  # not back to every 32 entries

    def test_none_keeps_the_threshold_fixed_and_the_callers_config_is_never_changed(self) -> None:
        s = self.server(snapshot_expansion=None)
        self.apply(s, 100)
        self.assertEqual(s.config.snapshot_threshold, 32)
        cfg = RaftConfig(random=random.random)
        t = Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "t"), 1), KV(), cfg)
        t.storage.open()
        self.addCleanup(t.storage.close)
        t.storage.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": {"d": "q" * 3000}}})
        self.apply(t, 1)
        self.assertEqual(t.config.snapshot_threshold, sys.maxsize)
        self.assertEqual(cfg.snapshot_threshold, 32)
        self.assertIsNot(t.config, cfg)

    def test_a_threshold_of_zero_still_turns_snapshots_off(self) -> None:
        s = self.server(threshold=0)
        self.apply(s, 10)
        self.assertEqual(s.config.snapshot_threshold, 0)

    def test_the_expansion_must_be_a_positive_finite_number(self) -> None:
        for bad in (0, -1, float("nan"), float("inf"), "4", True):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "snapshot_expansion"):
                self.server(snapshot_expansion=bad)
        s = self.server(snapshot_expansion=1e308)  # in effect, no more snapshots; not a crash
        s.storage.persist({"snapshot": {"lastIncludedIndex": 0, "lastIncludedTerm": 0, "config": [1], "data": {"d": 1}}})
        self.apply(s, 5)
        self.assertEqual(s.config.snapshot_threshold, sys.maxsize)

    async def test_in_a_cluster_fewer_snapshots_and_they_go_on_after_a_restart(self) -> None:
        counts = {}
        for expansion in (None, 4.0):
            c = Cluster([1, 2, 3], os.path.join(self.root, f"c{expansion}"), server={"snapshot_expansion": expansion})
            try:
                for i in c.ids:
                    await c.start(i)
                c.servers[1]._set_timer("election", 0)
                for i in range(240):
                    await c.propose({"k": str(i % 30), "v": "v" * 200})
                counts[expansion] = sum(s.storage.checkpoints for s in c.servers.values())
                if expansion is not None:
                    for i in list(c.servers):
                        await c.stop(i)
                    for i in c.ids:
                        await c.start(i)
                    c.servers[1]._set_timer("election", 0)
                    for i in range(240):
                        await c.propose({"k": str(i % 30), "v": "w" * 200})
                    self.assertGreater(sum(s.storage.checkpoints for s in c.servers.values()), 0)
            finally:
                for i in list(c.servers):
                    await c.stop(i)
        self.assertGreater(counts[None], 0)
        self.assertLess(counts[4.0], counts[None])


#: The slow-disk tests' shorter election timeout, in ms (a leader's check-quorum window): shorter than
#: each of their syncs.
SLOW_MIN_MS = 300


class Gate:
    """Storage.sync_fd, held closed for chosen servers (by the sync thread's name) or failing."""

    def __init__(self, real: Callable[[int, str], None]) -> None:
        self.real = real
        self.closed: set[int] = set()
        self.failing: set[int] = set()
        self.passes: dict[int, int] = {}
        self.delay: dict[int, float] = {}  # seconds each sync of a server takes, at least
        self.cond = threading.Condition()
        self.waiting = 0

    def sync_fd(self, fd: int, mode: str) -> None:
        name = threading.current_thread().name
        sid = int(name[len("raft-disk-"):].split("_")[0]) if name.startswith("raft-disk-") else None
        with self.cond:
            self.waiting += 1
            self.cond.wait_for(lambda: sid not in self.closed or self.passes.get(sid, 0) > 0)
            if sid in self.closed:
                self.passes[sid] -= 1
            self.waiting -= 1
        if sid is not None and sid in self.delay:
            time.sleep(self.delay[sid])
        if sid in self.failing:
            raise OSError(5, "planted EIO")
        self.real(fd, mode)

    def set(self, closed: set[int]) -> None:
        with self.cond:
            self.closed = closed
            self.cond.notify_all()

    def let_one(self, sid: int) -> None:
        """Let one sync of server sid through while it stays closed."""
        with self.cond:
            self.passes[sid] = self.passes.get(sid, 0) + 1
            self.cond.notify_all()


class BackgroundSyncTest(unittest.IsolatedAsyncioTestCase):
    """Syncs wait for the disk on a thread, and what rests on one is held until it is done."""

    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.gate = Gate(Storage.sync_fd)
        patcher = mock.patch.object(Storage, "sync_fd", staticmethod(self.gate.sync_fd))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.cluster: Optional[Cluster] = None

    async def asyncTearDown(self) -> None:
        self.gate.set(set())
        if self.cluster is not None:
            for i in list(self.cluster.servers):
                await self.cluster.stop(i)
        shutil.rmtree(self.root, True)

    async def make(self, n: int) -> Cluster:
        self.cluster = c = Cluster(list(range(1, n + 1)), self.root)
        for i in c.ids:
            await c.start(i)
        c.servers[1]._set_timer("election", 0)
        await until(lambda: c.servers[1].view().role == "leader")
        return c

    async def test_answers_wait_for_the_sync_they_rest_on_and_share_the_next_one(self) -> None:
        c = await self.make(1)
        s = c.servers[1]
        self.assertIsNone(await s.propose({"k": "a", "v": 0}))
        self.gate.set({1})
        before = s.storage.syncs
        props = []
        for i in range(20):  # one batch, and one sync asked for, each
            props.append(asyncio.ensure_future(s.propose({"k": f"b{i}", "v": i}, timeout=10)))
            await asyncio.sleep(0.01)
        read = asyncio.ensure_future(s.read(lambda sm: dict(sm.d), timeout=10))
        await asyncio.sleep(0.2)  # the event loop runs meanwhile: this sleep ends
        # Committed and applied (one voter, which counted itself), and not one answer given.
        self.assertEqual(s.state_machine.d.get("b19"), 19)  # type: ignore[attr-defined]
        self.assertFalse([p for p in props + [read] if p.done()])
        self.assertGreaterEqual(s.held_max, 21)
        self.gate.set(set())
        self.assertEqual(await asyncio.gather(*props), [None] * 20)
        self.assertEqual((await read)["b19"], 19)
        # The sync that was held up, then one for all 19 requests made meanwhile (and perhaps one
        # for the read's batch): not one each.
        self.assertLessEqual(s.storage.syncs - before, 4)

    async def test_a_follower_replies_only_once_its_sync_is_done(self) -> None:
        # The leader counts a follower's reply as the entry being on its disk.
        c = await self.make(3)
        leader = c.servers[1]
        self.assertIsNone(await leader.propose({"k": "a", "v": 0}))
        commit = leader.view().commit_index
        self.gate.set({2, 3})
        p = asyncio.ensure_future(leader.propose({"k": "a", "v": 1}, timeout=10))
        await until(lambda: all(c.servers[i].view().last_log_index > commit for i in (2, 3)))
        await asyncio.sleep(0.3)
        self.assertEqual(leader.view().commit_index, commit)  # appended by both, and not committed
        self.assertFalse(p.done())
        self.gate.set({3})
        self.assertEqual(await p, 0)  # server 2's sync done: a majority (set returns the old value)
        self.assertEqual(c.servers[3].view().commit_index, commit)

    async def test_a_leader_announces_no_commit_that_counted_its_unsynced_log(self) -> None:
        # Leader 1's sync is held up, and so is follower 2's: the leader's node counts itself and 3
        # as a majority, but its own disk may not have the entry yet, so a follower must not be
        # told it is committed (it would apply it, and a crash of 1 could lose it everywhere else).
        c = await self.make(3)
        leader = c.servers[1]
        self.assertIsNone(await leader.propose({"k": "a", "v": 0}))
        commit = leader.view().commit_index
        await until(lambda: c.servers[3].view().commit_index == commit)
        self.gate.set({1, 2})
        p = asyncio.ensure_future(leader.propose({"k": "a", "v": 1}, timeout=10))
        await until(lambda: leader.view().commit_index > commit)  # the node's own count
        # A second write asks for another sync while the first is still out: the commit index as
        # it stands then still rests on the first.
        q = asyncio.ensure_future(leader.propose({"k": "b", "v": 1}, timeout=10))
        await asyncio.sleep(0.3)  # heartbeats go meanwhile, carrying leaderCommit
        self.assertEqual(c.servers[3].view().commit_index, commit)
        self.assertGreater(c.servers[3].view().last_log_index, commit)  # it has the entry
        self.assertFalse(p.done() or q.done())
        self.gate.set({2})
        self.assertEqual(await p, 0)
        self.assertIsNone(await q)
        await until(lambda: c.servers[3].view().commit_index > commit)

    async def test_a_leader_waiting_for_its_disk_still_sends_heartbeats(self) -> None:
        # Longer than the longest election timeout (2 s here): no election, the leader stays.
        c = await self.make(3)
        leader = c.servers[1]
        self.assertIsNone(await leader.propose({"k": "a", "v": 0}))
        term = leader.view().term
        self.gate.set({1})
        p = asyncio.ensure_future(leader.propose({"k": "a", "v": 1}, timeout=10))
        await asyncio.sleep(2.5)
        self.assertEqual([s.view().term for s in c.servers.values()], [term] * 3)
        self.assertEqual(leader.view().role, "leader")
        self.assertFalse(p.done())
        self.gate.set(set())
        self.assertEqual(await p, 0)

    async def test_stopping_during_a_sync_fails_the_callers_then_waits_for_the_disk(self) -> None:
        # Callers hear at once; the files close once the disk thread has done what it was handed,
        # so the directory can be opened again when stop() returns.
        c = await self.make(1)
        s = c.servers[1]
        self.assertIsNone(await s.propose({"k": "a", "v": 0}))
        self.gate.set({1})
        p = asyncio.ensure_future(s.propose({"k": "a", "v": 1}, timeout=10))
        await until(lambda: self.gate.waiting == 1)
        stopping = asyncio.ensure_future(c.stop(1))
        with self.assertRaises(ServerStopped):
            await p
        await asyncio.sleep(0.2)
        self.assertFalse(stopping.done())
        self.gate.set(set())
        async with asyncio.timeout(2):
            await stopping
        self.assertIsNone(s.failure)
        s2 = await c.start(1)
        s2._set_timer("election", 0)
        await until(lambda: s2.view().role == "leader")
        self.assertEqual(await s2.propose({"k": "a", "v": 2}), 1)  # the write was on its way to the disk

    async def test_a_single_voter_sends_nothing_of_a_term_its_disk_could_forget(self) -> None:
        # The review's reproduction. One voter wins at once, before its term is synced. Had it sent
        # learner 2 entries of that term and lost power, it would restart in the same term, write
        # other entries at those indexes, and 2 would keep its own: two logs, one term.
        self.cluster = c = Cluster([1, 2], self.root, initial_voters=[1])
        await c.start(2)
        self.gate.set({1})  # server 1's syncs wait
        s1 = await c.start(1)
        log1 = s1.storage._file("log", 0)
        durable = os.path.getsize(log1)  # what open() synced
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        x = asyncio.ensure_future(s1.propose({"k": "a", "v": "X"}, timeout=10))
        await asyncio.sleep(0.05)
        catch_up = asyncio.ensure_future(s1.add_server(2))
        await asyncio.sleep(0.5)
        s2 = c.servers[2]
        self.assertEqual((s2.view().term, s2.view().last_log_index), (0, 0))  # nothing reached it
        # The power is cut before the sync finishes: what server 1 wrote after open() is gone.
        self.gate.failing = {1}
        self.gate.set(set())
        await until(lambda: not s1.running)
        for t in (x, catch_up):
            t.cancel()
        await c.stop(1)
        self.gate.failing = set()
        os.truncate(log1, durable)
        s1b = await c.start(1)
        s1b._set_timer("election", 0)
        await until(lambda: s1b.view().role == "leader")
        self.assertIsNone(await s1b.propose({"k": "a", "v": "Y"}))
        self.assertTrue(await s1b.add_server(2))
        await until(lambda: s2.view().commit_index == s1b.view().commit_index >= 2)
        self.assertEqual(s1b.state_machine.d, s2.state_machine.d)  # type: ignore[attr-defined]
        self.assertEqual(s2.state_machine.d, {"a": "Y"})  # type: ignore[attr-defined]

    async def test_a_follower_read_waits_for_the_snapshot_it_was_answered_from(self) -> None:
        # The review's reproduction. Installing a snapshot answers waiting follower reads in the
        # middle of a batch, before the batch has asked for the sync that puts the snapshot on the
        # disk: an answer there must wait for that sync too. (Here the read finds an earlier sync
        # still out, so the answer is held without that rule, which this test no longer fails;
        # the direct test of it is test_an_effect_asked_for_after_a_write_waits_for_the_sync_not_yet_asked_for.)
        real_ckpt = Storage._checkpoint
        blocked = threading.Event()
        release = threading.Event()

        def ckpt(st: Storage, gen: int, frame: bytes, in_parts: bool) -> None:
            if threading.current_thread().name.startswith("raft-disk-3"):
                blocked.set()
                release.wait()
            real_ckpt(st, gen, frame, in_parts)

        patcher = mock.patch.object(Storage, "_checkpoint", ckpt)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(release.set)
        self.cluster = c = Cluster([1, 2, 3], self.root, follower_reads=True, snapshot_threshold=8, snapshot_chunk_size=64,
                                   server={"snapshot_expansion": None})
        for i in c.ids:
            await c.start(i)
        c.servers[1]._set_timer("election", 0)
        await until(lambda: c.servers[1].view().role == "leader")
        leader = c.servers[1]
        await leader.propose({"k": "x", "v": 0})
        await c.stop(3)
        # Until the snapshot covers every committed entry: the read is then answered by installing
        # it, not by applying entries after it.
        i = 0
        while i < 40 or leader.view().snapshot_index != leader.view().commit_index:
            await leader.propose({"k": f"key{i}", "v": "v" * 2000})
            i += 1
        s3 = await c.start(3)
        await until(lambda: s3.view().leader_id == 1)
        # Usually entries queued while it was down bring server 3 most of the way. When they do not, it
        # takes the whole snapshot, about 1,450 pieces one after another: 1.4 s on an idle machine, 3 to 4 s
        # with 16 copies running, and 10 s was too short once (3.15, 2026-12-21).
        r = asyncio.ensure_future(s3.read(lambda sm: sm.d.get("key0"), timeout=60))
        try:
            await until(lambda: blocked.is_set(), 60)
            await asyncio.sleep(0.3)
            self.assertFalse(r.done(), "a follower read was answered from a snapshot still on its way to the disk")
        finally:
            release.set()  # before teardown, whose stop() waits for the disk
        self.assertEqual(await r, "v" * 2000)

    async def test_a_leader_sends_no_snapshot_past_what_its_disk_has(self) -> None:
        # The second review's reproduction. A leader counts its own log once it has asked for the
        # sync, so it can commit, apply and snapshot past what its disk has. Its receiver takes a
        # snapshot as committed: sent to a learner then, and the power cut, the learner kept x
        # while the restarted leader wrote y in its place.
        self.cluster = c = Cluster([1, 2], self.root, initial_voters=[1], snapshot_threshold=4,
                                   server={"snapshot_expansion": None})
        s2 = await c.start(2)
        s1 = await c.start(1)
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        for i in range(5):
            self.assertIsNone(await s1.propose({"k": f"a{i}", "v": i}))
        log1 = s1.storage._file("log", s1.storage._gen)
        durable = os.path.getsize(log1)
        self.gate.set({1})
        xs = [asyncio.ensure_future(s1.propose({"k": "x", "v": i}, timeout=10)) for i in range(4)]
        await until(lambda: s1.view().snapshot_index >= s1.view().commit_index
                    and s1.state_machine.d.get("x") == 3)  # type: ignore[attr-defined]
        self.assertGreater(s1.view().snapshot_index, s1._safe_commit)
        add = asyncio.ensure_future(s1.add_server(2))
        await asyncio.sleep(1.0)
        self.assertNotIn("x", s2.state_machine.d)  # type: ignore[attr-defined]
        self.assertFalse(any(x.done() for x in xs))
        # The power is cut before the sync finishes.
        self.gate.failing = {1}
        self.gate.set(set())
        await until(lambda: not s1.running)
        for t in xs + [add]:
            t.cancel()
        await c.stop(1)
        self.gate.failing = set()
        os.truncate(log1, durable)
        s1b = await c.start(1)
        s1b._set_timer("election", 0)
        await until(lambda: s1b.view().role == "leader")
        self.assertIsNone(await s1b.propose({"k": "y", "v": 1}))
        self.assertTrue(await s1b.add_server(2))
        await until(lambda: s2.view().commit_index == s1b.view().commit_index)
        self.assertEqual(s2.state_machine.d, s1b.state_machine.d)  # type: ignore[attr-defined]
        self.assertNotIn("x", s2.state_machine.d)  # type: ignore[attr-defined]

    async def test_a_snapshot_one_entry_past_the_synced_commit_waits_too(self) -> None:
        # The boundary: a snapshot whose last entry is the only one not yet synced is held, and
        # goes once the sync is done.
        self.cluster = c = Cluster([1, 2], self.root, initial_voters=[1], snapshot_threshold=4,
                                   server={"snapshot_expansion": None})
        s2 = await c.start(2)
        s1 = await c.start(1)
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        i = 0
        while i < 5 or s1.view().commit_index - s1.view().snapshot_index != 3:
            self.assertIsNone(await s1.propose({"k": f"a{i}", "v": i}))
            i += 1
        self.gate.set({1})
        x = asyncio.ensure_future(s1.propose({"k": "x", "v": 1}, timeout=10))
        await until(lambda: s1.view().snapshot_index == s1.view().commit_index
                    and s1.state_machine.d.get("x") == 1)  # type: ignore[attr-defined]
        self.assertEqual(s1.view().snapshot_index, s1._safe_commit + 1)
        add = asyncio.ensure_future(s1.add_server(2))
        await asyncio.sleep(0.5)
        self.assertNotIn("x", s2.state_machine.d)  # type: ignore[attr-defined]
        self.gate.set(set())
        self.assertEqual(await x, None)
        self.assertTrue(await add)
        await until(lambda: s2.state_machine.d.get("x") == 1)  # type: ignore[attr-defined]

    async def test_a_learner_catches_up_with_a_leader_restarted_after_a_power_cut(self) -> None:
        # Learner 2's connection to the old leader stayed open after it stopped, so its first
        # answers to the restarted leader went into it and were lost; the leader abandoned the
        # catch-up and 2 never got the entry after the snapshot (the transport now watches for
        # the peer's close).
        self.cluster = c = Cluster([1, 2], self.root, initial_voters=[1], snapshot_threshold=4,
                                   server={"snapshot_expansion": None})
        s2 = await c.start(2)
        s1 = await c.start(1)
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        i = 0
        while i < 5 or s1.view().commit_index - s1.view().snapshot_index != 3:
            self.assertIsNone(await s1.propose({"k": f"a{i}", "v": i}))
            i += 1
        log1 = s1.storage._file("log", s1.storage._gen)
        durable = os.path.getsize(log1)
        self.gate.set({1})
        x = asyncio.ensure_future(s1.propose({"k": "x", "v": 1}, timeout=10))
        await until(lambda: s1.view().snapshot_index == s1.view().commit_index
                    and s1.state_machine.d.get("x") == 1)  # type: ignore[attr-defined]
        add = asyncio.ensure_future(s1.add_server(2))
        await asyncio.sleep(0.5)
        self.gate.failing = {1}  # the power is cut before the sync finishes
        self.gate.set(set())
        await until(lambda: not s1.running)
        for t in (x, add):
            t.cancel()
        await c.stop(1)
        self.gate.failing = set()
        os.truncate(log1, durable)
        s1b = await c.start(1)
        s1b._set_timer("election", 0)
        await until(lambda: s1b.view().role == "leader")
        self.assertIsNone(await s1b.propose({"k": "y", "v": 1}))
        self.assertTrue(await s1b.add_server(2))
        await until(lambda: s1b.view().voters == (1, 2))
        self.assertIsNone(await s1b.propose({"k": "z", "v": 1}))
        await until(lambda: s2.view().commit_index == s1b.view().commit_index)
        self.assertEqual(s2.state_machine.d, s1b.state_machine.d)  # type: ignore[attr-defined]
        self.assertNotIn("x", s2.state_machine.d)  # type: ignore[attr-defined]

    async def test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs(self) -> None:
        # The node sent a server the newest snapshot until it answered the first piece. Held for a
        # sync, that piece's answer came back after the leader had taken a newer one, every time:
        # the learner stayed at the first piece and its catch-up was abandoned (3 of 3). It keeps
        # the one it began with now (tests/test_first_piece.py).
        #
        # What is checked is that it takes a whole snapshot, not that it is promoted: a round must
        # end within election_timeout_min for that. Under load (CI, macOS, 3.15; here with 28 busy
        # loops running) each snapshot of 195 pieces took about 1.5 s while the leader wrote about
        # 1,000 entries, so every round overran: round 6 at 10 s, still progressing. It would be
        # abandoned after ten rounds, about 15 s at that pace (inferred, not run that long).
        self.cluster = c = Cluster([1, 2], self.root, initial_voters=[1], snapshot_threshold=4,
                                   snapshot_chunk_size=100, server={"snapshot_expansion": None})
        await c.start(2)
        s1 = await c.start(1)
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        for i in range(50):
            self.assertIsNone(await s1.propose({"k": f"p{i}", "v": "z" * 100}))
        self.gate.delay[1] = 0.05
        stop = False

        async def client(j: int) -> None:
            while not stop:
                try:
                    await s1.propose({"k": f"c{j}", "v": "y" * 100}, timeout=10)
                except Exception:
                    await asyncio.sleep(0.01)

        tasks = [asyncio.ensure_future(client(j)) for j in range(128)]
        try:
            await asyncio.sleep(1.0)
            self.assertTrue(await s1.add_server(2))
            assert s1.node is not None
            n = s1.node
            st = n.stats
            # It takes 1 to 2 s on an idle machine and took 10 to 12 s with 160 busy loops running,
            # still taking pieces (a fixed 10 s failed there, 2 of 5 runs locally under other
            # load): so wait while the pieces move. Progress is the furthest offset the leader has
            # reached, so a transfer going round in circles (an offset falling back, or restarting
            # on a newer snapshot) counts as stuck. Stuck at one piece, the node gives it up itself
            # (about 11 s here), which the next line catches; stuck otherwise, this fails after 15 s
            # with no new furthest piece.
            furthest = [0]

            def reached() -> int:
                sent = n._snapshot_sent.get(2)
                furthest[0] = max(furthest[0], sent["offset"] if sent is not None else 0)
                return furthest[0]

            await until_moving(lambda: st.catch_up_promotions + st.catch_up_aborts > 0 or n._match_index.get(2, 0) > 0,
                               reached, stall=15.0, timeout=120.0)
            self.assertEqual(st.catch_up_aborts, 0)
            snap = s1.view().snapshot_index
            await until(lambda: s1.view().snapshot_index > snap)  # and it compacts again
        finally:
            stop = True
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.gate.delay.clear()

    async def test_a_new_server_on_a_slow_disk_is_caught_up_not_given_up_on(self) -> None:
        # Its first progress takes two syncs: the answer to the first AppendEntries waits for its
        # term's, then the entries'. The leader gave a catch-up up after one check (150 ms) without
        # progress, so with syncs over about 150 ms it was given up on before its answers arrived
        # (0.2, 0.5 and 1.3 s, 1 run each). Now ten checks after the first, about 1.65 s.
        # Here every figure is twice that, checks 300 ms apart and syncs of 0.8 s: at 150-300 ms an
        # event loop blocked for about 60 ms at a time cost the leader its office or the test its
        # deadline in 4 runs of 24 (DECISIONS.md, "The rest of the slow-runner tests").
        self.cluster = c = Cluster([1, 2, 3, 4], self.root, initial_voters=[1, 2, 3],
                                   election_timeout_min_ms=SLOW_MIN_MS, election_timeout_max_ms=2 * SLOW_MIN_MS)
        for i in (1, 2, 3):
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        for i in range(20):
            self.assertIsNone(await s1.propose({"k": f"p{i}", "v": i}))
        assert s1.node is not None
        st = s1.node.stats
        # One that never answers is still given up on.
        t0 = asyncio.get_running_loop().time()
        self.assertTrue(await s1.add_server(4))
        await until(lambda: st.catch_up_aborts == 1, timeout=10)
        self.assertGreaterEqual(asyncio.get_running_loop().time() - t0, 2.8)
        self.gate.delay[4] = 0.8
        try:
            await c.start(4)
            self.assertTrue(await s1.add_server(4))
            # Any ending: promoted, given up, or dropped by s1 leaving office (a later leader does
            # not carry a catch-up on). Each says which if it is not the promotion expected.
            def ended() -> bool:
                return st.catch_up_promotions + st.catch_up_aborts + st.catch_up_drops > 1

            try:
                await until(ended, timeout=20)
            except AssertionError:
                pass
            v = s1.view()
            self.assertEqual((st.catch_up_promotions, st.catch_up_aborts, st.catch_up_drops), (1, 1, 0),
                             f"promotions, aborts, drops; s1 {v.role} in term {v.term}, catching up {v.catch_up}"
                             + (f", s1 failed: {s1.failure!r}" if s1.failure is not None else "")
                             + ("" if ended() else ", no ending after 20 s"))
            await until(lambda: s1.view().voters == (1, 2, 3, 4))
        finally:
            self.gate.delay.clear()

    async def test_a_follower_whose_disk_hung_keeps_no_leader_in_office(self) -> None:
        # Five voters; 1 leads, cut off from 3 and 5, and 4's disk hangs. Copies of 4's held
        # answers kept 1 hearing from a majority (2 and 4), so it stayed while no write could
        # commit, and 2, hearing from it, refused 3's and 5's pre-votes: 0 of 9 writes in 5 s.
        # Past copy_limit 4 sends no copies, 1 steps down, and 2, 3 and 5 elect a leader.
        # Timeouts, limit, waits and deadlines are twice what they were: at 150-300 ms, a 1 s limit
        # and 0.5 s, an event loop blocked for about 60 ms at a time failed it in 2 runs of 24 (the
        # stuck write over before the limit, a deadline missed; DECISIONS.md, "The rest of the
        # slow-runner tests").
        for n in range(3):  # again if the machine was held meanwhile; if 4's copies did not keep 1 in office, each would end so
            try:
                return await self.hung_follower(os.path.join(self.root, str(n)))
            except Moved as e:
                why = str(e)
                self.gate.set(set())
                assert self.cluster is not None
                for i in list(self.cluster.servers):
                    await self.cluster.stop(i)
        self.fail(f"3 of 3 times: {why}")

    async def hung_follower(self, root: str) -> None:
        self.cluster = c = Cluster([1, 2, 3, 4, 5], root, election_timeout_min_ms=SLOW_MIN_MS,
                                   election_timeout_max_ms=2 * SLOW_MIN_MS, server={"copy_limit": 2.0})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        try:
            await until(lambda: s1.view().role == "leader")
        except AssertionError:
            if all(s.view().role != "leader" for s in c.servers.values()):
                raise
            raise Moved("another was elected first") from None
        try:
            self.assertIsNone(await s1.propose({"k": "a", "v": 0}))
        except (NotLeader, ProposalLost, OutcomeUnknown):
            if c.leads(s1):
                raise
            raise Moved("1 lost its office at once") from None
        term = s1.view().term
        await until(lambda: all(c.servers[i]._durable_term == term for i in c.ids))
        cut = {(1, 3), (3, 1), (1, 5), (5, 1)}
        for i, srv in c.servers.items():
            def send(to: int, msg: dict[str, Any], i: int = i, real: Any = srv.transport.send) -> None:
                if (i, to) not in cut:
                    real(to, msg)
            srv.transport.send = send  # type: ignore[method-assign]
        self.gate.set({4})
        # A write, so 4 has a sync that never ends. (With nothing to sync it answers heartbeats
        # at once, and 1 rightly stays.)
        stuck = asyncio.ensure_future(s1.propose({"k": "x", "v": 1}, timeout=20))
        try:
            began = time.monotonic()
            await asyncio.sleep(1.0)  # under the limit, 4's copies keep 1 in office
            if (s1.view().role, s1.view().term) != ("leader", term) or time.monotonic() - began > 1.5:
                raise Moved("1 lost its office under the limit, or the machine was held")
            self.assertFalse(stuck.done())
            self.assertEqual((s1.view().role, s1.view().term), ("leader", term))
            self.assertEqual(c.servers[4].copies_withheld, 0)

            def new_leader() -> Optional[Server]:
                return next((c.servers[i] for i in (2, 3, 5)
                             if c.servers[i].view().role == "leader" and c.servers[i].view().term > term), None)

            await until(lambda: new_leader() is not None, timeout=10)
            self.assertNotEqual(s1.view().role, "leader")
            if c.servers[4].copies_withheld == 0:
                raise Moved("1 lost its office before 4 withheld a copy")
            leader = new_leader()
            assert leader is not None
            self.assertIsNone(await leader.propose({"k": "b", "v": 1}, timeout=10))
        finally:
            self.gate.set(set())
            await asyncio.gather(stuck, return_exceptions=True)

    async def test_a_slow_disk_that_works_keeps_sending_copies_past_the_limit(self) -> None:
        # Each sync is under copy_limit, one after another for longer than it: the age is the
        # running sync's, so copies keep going and the leader, which depends on 3, keeps its term.
        # Each sync is also longer than the leader's check-quorum window (election_timeout_min_ms),
        # so the copies are what keep it in office. On CI (GitHub macOS 3.15) the leader once lost
        # its term at 150-300 ms timeouts, a 0.6 s sync and a 1 s limit; why is not known. Here, an
        # event loop blocked for about 60 ms at a time did the same, with no copy withheld. So the
        # timeouts, the sync and the limit are twice those (DECISIONS.md, "Tests that outlast a slow
        # runner").
        self.cluster = c = Cluster([1, 2, 3], self.root, election_timeout_min_ms=SLOW_MIN_MS,
                                   election_timeout_max_ms=2 * SLOW_MIN_MS, server={"copy_limit": 2.0})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "a", "v": 0}))
        term = s1.view().term
        await until(lambda: c.servers[3]._durable_term == term)
        cut = {(1, 2), (2, 1)}
        for i, srv in c.servers.items():
            def send(to: int, msg: dict[str, Any], i: int = i, real: Any = srv.transport.send) -> None:
                if (i, to) not in cut:
                    real(to, msg)
            srv.transport.send = send  # type: ignore[method-assign]
        self.gate.delay[3] = 1.2
        try:
            t0 = asyncio.get_running_loop().time()
            n = 0
            while asyncio.get_running_loop().time() - t0 < 5.0:
                await s1.propose({"k": "w", "v": n}, timeout=5)
                n += 1
            self.assertGreaterEqual(n, 3)
            self.assertEqual((s1.view().role, s1.view().term), ("leader", term))
            self.assertEqual(c.servers[3].copies_withheld, 0)
            self.assertGreater(c.servers[3].early_acks, 0)
        finally:
            self.gate.delay.clear()

    async def test_a_leader_whose_disk_hung_gives_way_to_another(self) -> None:
        # Three voters; 1 leads and its disk hangs. Its heartbeats need no sync, so they kept
        # going: 2 and 3 stayed followers, and nothing was answered for as long as it hung (the
        # review of "A follower whose disk hung": 0 of 50 writes in 10 s). Past copy_limit 1 sends
        # nothing at once, 2 or 3 is elected, and writes commit there.
        self.cluster = c = Cluster([1, 2, 3], self.root, election_timeout_min_ms=150,
                                   election_timeout_max_ms=300, server={"copy_limit": 1.0})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "a", "v": 0}))
        term = s1.view().term
        self.gate.set({1})
        # A write, so 1 has a sync that never ends.
        stuck = asyncio.ensure_future(s1.propose({"k": "x", "v": 1}, timeout=10))
        try:
            await asyncio.sleep(0.5)  # under the limit, 1 keeps sending and keeps its term
            self.assertFalse(stuck.done())
            self.assertEqual((s1.view().role, s1.view().term), ("leader", term))
            self.assertEqual([c.servers[i].view().term for i in (2, 3)], [term, term])
            self.assertEqual(s1.sends_withheld, 0)

            def new_leader() -> Optional[Server]:
                return next((c.servers[i] for i in (2, 3)
                             if c.servers[i].view().role == "leader" and c.servers[i].view().term > term), None)

            await until(lambda: new_leader() is not None, timeout=5)
            await until(lambda: s1.view().role != "leader", timeout=2)
            self.assertGreater(s1.sends_withheld, 0)
            leader = new_leader()
            assert leader is not None
            self.assertIsNone(await leader.propose({"k": "b", "v": 1}, timeout=5))
        finally:
            self.gate.set(set())
            await asyncio.gather(stuck, return_exceptions=True)
        # The disk back, 1 catches up as a follower of the new leader.
        await until(lambda: s1.view().commit_index >= leader.view().commit_index, timeout=5)
        self.assertEqual(s1.view().role, "follower")

    async def test_a_leader_on_a_slow_disk_that_works_keeps_its_term(self) -> None:
        # The leader's syncs each take 1.2 s, one after another for 5 s, under copy_limit 2:
        # the age is the running sync's, so it keeps sending and keeps its term. Each sync is
        # longer than the followers' election timeouts, so heartbeats withheld for the whole sync
        # would cost the term. Twice the timings it had, as in the test above.
        self.cluster = c = Cluster([1, 2, 3], self.root, election_timeout_min_ms=SLOW_MIN_MS,
                                   election_timeout_max_ms=2 * SLOW_MIN_MS, server={"copy_limit": 2.0})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "a", "v": 0}))
        term = s1.view().term
        self.gate.delay[1] = 1.2
        try:
            t0 = asyncio.get_running_loop().time()
            n = 0
            while asyncio.get_running_loop().time() - t0 < 5.0:
                await s1.propose({"k": "w", "v": n}, timeout=5)
                n += 1
            self.assertGreaterEqual(n, 3)
            self.assertEqual((s1.view().role, s1.view().term), ("leader", term))
            self.assertEqual([c.servers[i].view().term for i in c.ids], [term] * 3)
            self.assertEqual(s1.sends_withheld, 0)
        finally:
            self.gate.delay.clear()

    async def test_a_leader_idle_past_the_limit_after_a_sync_keeps_its_term(self) -> None:
        # Only a sync still running counts: the last one ended long ago, so heartbeats go.
        self.cluster = c = Cluster([1, 2, 3], self.root, server={"copy_limit": 0.3})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        self.assertIsNone(await s1.propose({"k": "a", "v": 0}))
        term, withheld = s1.view().term, s1.sends_withheld  # a slow disk may have run past the limit by now
        await asyncio.sleep(2.5)  # over eight limits with no sync running, and longer than an election waits
        self.assertFalse(s1._sync_running)
        self.assertEqual([c.servers[i].view().term for i in c.ids], [term] * 3)
        self.assertEqual(s1.view().role, "leader")
        self.assertEqual(s1.sends_withheld, withheld)
        self.assertIsNone(await s1.propose({"k": "b", "v": 1}, timeout=2))

    async def test_an_answer_held_for_a_sync_is_dropped_if_its_caller_gave_up_meanwhile(self) -> None:
        # A caller that timed out or was cancelled while the answer waited for its sync has a
        # future already done: settling it would raise InvalidStateError, which _synced takes
        # as a failure and stops the server. In the full suite this was reached only by timing,
        # so CI's coverage of it varied (DECISIONS.md, "Coverage that varied by timing").
        s = Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "unit"), 1), KV())
        loop = asyncio.get_running_loop()
        gone, kept, failed = loop.create_future(), loop.create_future(), loop.create_future()
        s._sync_asked = 1  # one sync asked for and not done: answers wait for it
        s._after_sync(gone, "late")
        s._after_sync(kept, "answer")
        s._after_sync(failed, exc=ProposalLost("x"))
        gone.cancel()
        self.assertEqual(len(s._held), 3)
        self.assertFalse(kept.done() or failed.done())
        s._release(1)  # the sync they rest on is done
        self.assertTrue(gone.cancelled())
        self.assertEqual(kept.result(), "answer")
        with self.assertRaises(ProposalLost):
            failed.result()
        self.assertEqual(len(s._held), 0)

    async def test_a_dropped_proposal_leaves_others_at_its_index_waiting(self) -> None:
        # Two proposals can wait at one index (a leader that lost its entry and led again placed a
        # second there). A caller that gives up drops only its own; the last one dropped takes the
        # index with it. In the full suite the index that keeps another was reached only by timing
        # (DECISIONS.md, "Coverage that varied by timing").
        from raft_kv.server import _Proposal

        s = Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "unit"), 1), KV())
        loop = asyncio.get_running_loop()
        mine, theirs = loop.create_future(), loop.create_future()
        a, b = _Proposal(1, mine, True), _Proposal(2, theirs, True)
        s._proposals = {5: [a, b]}
        s._drop_proposal(mine)
        self.assertEqual(s._proposals, {5: [b]})
        self.assertTrue(mine.cancelled())
        self.assertFalse(theirs.done())
        s._drop_proposal(theirs)
        self.assertEqual(s._proposals, {})
        self.assertTrue(theirs.cancelled())

    def test_past_the_limit_every_message_sent_at_once_is_withheld_and_not_before(self) -> None:
        # Each kind that goes at once, at the limit and just past it, with the loop's clock set.
        s = Server(1, {1: ("127.0.0.1", 1), 2: ("127.0.0.1", 2)}, ready(os.path.join(self.root, "unit"), 1), KV(),
                   copy_limit=1.0)
        clock = mock.Mock()
        s._loop = clock
        sent: list[dict[str, Any]] = []
        s.transport.send = lambda to, msg: sent.append(msg)  # type: ignore[method-assign]
        s._durable_term = 1
        s._sync_asked, s._sync_running, s._sync_started = 1, True, 100.0
        msgs: list[dict[str, Any]] = [
            {"type": "AppendEntries", "term": 1, "leaderCommit": 0},
            {"type": "InstallSnapshot", "term": 1, "lastIncludedIndex": 0},
            {"type": "TimeoutNow", "term": 1},
        ]
        host = _Host(s)
        clock.time.return_value = 101.0  # at the limit: not past it
        for m in msgs:
            host.send(2, m)
        self.assertEqual((sent, s.sends_withheld), (msgs, 0))
        clock.time.return_value = 101.001
        for m in msgs:
            host.send(2, m)
        self.assertEqual((len(sent), s.sends_withheld), (3, 3))
        s._sync_running = False  # the sync done: they go again, however long ago it started
        host.send(2, msgs[0])
        self.assertEqual((len(sent), s.sends_withheld), (4, 3))
        s.copy_limit = None
        s._sync_running = True
        host.send(2, msgs[2])
        self.assertEqual((len(sent), s.sends_withheld), (5, 3))

    def test_copy_limit_must_be_a_positive_number_or_none(self) -> None:
        self.assertEqual(Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, "default"), 1), KV()).copy_limit, 5.0)
        for n, bad in enumerate((0, -1, float("nan"), float("inf"), True, "5")):
            with self.assertRaises(ValueError, msg=repr(bad)):
                Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, f"bad{n}"), 1), KV(), copy_limit=bad)  # type: ignore[arg-type]
        for n, good in enumerate((None, 0.5, 5)):
            self.assertEqual(Server(1, {1: ("127.0.0.1", 1)}, ready(os.path.join(self.root, f"good{n}"), 1), KV(),
                                    copy_limit=good).copy_limit, good)

    async def quick(self, n: int) -> Cluster:
        """n servers whose check-quorum window (election_timeout_min) is 150 ms, as by default, led by
        server 1."""
        self.cluster = c = Cluster(list(range(1, n + 1)), self.root, election_timeout_min_ms=150,
                                   election_timeout_max_ms=300)
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        # Server 1 stands first, but another can lead before it does: on a slow runner, starting the
        # servers can outlast a 150-300 ms timeout, and one may have won term 1 already (CI, Linux
        # 3.15, 2026-12-15; inferred, not traced), or another's timeout can fire during server 1's
        # election. So whoever leads hands leadership to server 1, as the tests using this assume.
        # A transfer gives up after election_timeout_max_ms (node.py), so 1 s is enough to wait.
        for _ in range(5):
            leader = await c.leader(hook=False)
            if leader is s1:
                break
            if await leader.transfer_leadership(1):
                with contextlib.suppress(AssertionError):
                    await until(lambda: s1.view().role == "leader", 1.0)
            else:  # refused: no leader to transfer from just now
                await asyncio.sleep(0.1)
            if s1.view().role == "leader":
                break
        self.assertEqual(s1.view().role, "leader", {i: (x.view().role, x.view().term) for i, x in c.servers.items()})
        return c

    @contextlib.contextmanager
    def another_leads_first(self) -> Iterator[None]:
        """Server 2 is elected once every server is up, before quick() fires server 1's election: what
        a slow start can do. Meanwhile no other server's election timer runs: another that won first
        led on, and the wait for server 2 timed out (CI, Linux 3.15, 2026-12-21). A timer run out at
        once is let through when all follow server 2: quick()'s own push of server 1."""
        real_start, real_set_timer = Cluster.start, Server._set_timer
        led: list[bool] = []

        def set_timer(srv: Server, kind: Any, ms: int) -> None:
            if srv.id == 2 or kind != "election" or (led and ms == 0):
                real_set_timer(srv, kind, ms)

        async def start(c: Cluster, i: int) -> Server:
            s = await real_start(c, i)
            if i == c.ids[-1]:
                c.servers[2]._set_timer("election", 0)
                # Leading, and followed: a server yet to hear from it would still vote for server 1.
                await until(lambda: c.servers[2].view().role == "leader" and all(x.view().leader_id == 2 for x in c.servers.values()))
                led.append(True)
            return s

        with mock.patch.object(Cluster, "start", start), mock.patch.object(Server, "_set_timer", set_timer):
            yield

    def counting_transfers(self, refuse_first: int = 0) -> tuple[Any, list[tuple[int, int, bool]]]:
        """Patch Server.transfer_leadership to record (from, to, accepted); the first `refuse_first`
        calls are refused without reaching the node."""
        calls: list[tuple[int, int, bool]] = []
        real = Server.transfer_leadership

        async def transfer(srv: Server, target: int) -> bool:
            ok = False if len(calls) < refuse_first else await real(srv, target)
            calls.append((srv.id, target, ok))
            return ok

        return mock.patch.object(Server, "transfer_leadership", transfer), calls

    async def test_quick_hands_the_lead_to_server_1_when_another_won_during_startup(self) -> None:
        # Server 2 leads term 1 before quick() fires server 1's election, which then changes
        # nothing (the old quick() timed out waiting). Server 2 hands over.
        patch, calls = self.counting_transfers()
        with self.another_leads_first(), patch:
            c = await self.quick(5)
        self.assertEqual(calls[0], (2, 1, True))
        self.assertTrue(all(dst == 1 for _, dst, _ in calls), calls)
        s1 = c.servers[1]
        term = s1.view().term  # 2, or later if a loaded machine cost someone an election
        self.assertEqual(s1.view().role, "leader")
        self.assertGreaterEqual(term, 2)
        self.assertEqual([i for i, x in c.servers.items() if x.view().role == "leader" and x.view().term == term], [1])
        self.assertIsNone(await s1.propose({"k": "a", "v": 1}))  # and it leads: a write commits

    async def test_server_2_leads_first_though_another_would_stand_before_it(self) -> None:
        # Once all are up, every other server's timer is set to run out at once, again and again for up
        # to 1 s (a server refuses its vote for a while after it starts): left to stand, one leads.
        real_start = Cluster.start

        async def start(c: Cluster, i: int) -> Server:
            s = await real_start(c, i)
            if i == c.ids[-1]:
                for _ in range(20):
                    for other in (1, 3, 4, 5):
                        c.servers[other]._set_timer("election", 0)
                        await asyncio.sleep(0.0125)
                        if c.servers[other].view().role == "leader":
                            return s
            return s

        patch, calls = self.counting_transfers()
        with mock.patch.object(Cluster, "start", start), self.another_leads_first(), patch:
            c = await self.quick(5)
        self.assertEqual(calls[0][:2], (2, 1), calls)
        self.assertEqual(c.servers[1].view().role, "leader")

    async def test_quick_tries_again_when_a_transfer_is_refused(self) -> None:
        patch, calls = self.counting_transfers(refuse_first=2)
        with self.another_leads_first(), patch:
            c = await self.quick(5)
        oks = [ok for _, _, ok in calls]  # on a loaded machine the node may refuse one more itself
        self.assertEqual((oks[:2], oks[-1]), ([False, False], True), calls)
        self.assertEqual(c.servers[1].view().role, "leader")

    async def test_quick_fails_plainly_when_server_1_never_leads(self) -> None:
        patch, calls = self.counting_transfers(refuse_first=99)
        with self.another_leads_first(), patch:
            with self.assertRaisesRegex(AssertionError, r"'follower'") as e:
                await self.quick(3)
        self.assertEqual(len(calls), 5, calls)  # five tries, then the failure names every role
        # Every server's role and term, whatever elections during the tries did, server 1 not leading.
        self.assertRegex(str(e.exception), r"\{1: \('(follower|candidate)', \d+\), 2: \('\w+', \d+\), 3: \('\w+', \d+\)\}")

    async def test_the_silence_before_a_redial_follows_the_election_timeout(self) -> None:
        c = await self.make(1)  # election timeouts of 1-2 s here
        self.assertEqual(c.servers[1].transport.silence, 4.0)

    async def test_a_leadership_transfer_leaves_no_peer_looking_silent(self) -> None:
        # Only messages that are answered start the transport's silence clock. When every write
        # did, the follower that did not take over saw its last reply to the old leader go
        # unanswered and dialed it again, after every transfer (the review, 3 of 3 runs).
        c = await self.quick(3)
        self.assertEqual([c.servers[i].transport.silence for i in c.ids], [1.0] * 3)  # 2 x 300 ms, at least 1 s
        for i in range(3):
            self.assertIsNone(await c.servers[1].propose({"k": f"t{i}", "v": i}))
        self.assertTrue(await c.servers[1].transfer_leadership(2))
        await until(lambda: c.servers[2].view().role == "leader")
        for i in range(3):
            self.assertIsNone(await c.servers[2].propose({"k": f"u{i}", "v": i}))
        await asyncio.sleep(2.5)  # over twice `silence`
        self.assertEqual({i: c.servers[i].transport.silences for i in c.ids}, {1: 0, 2: 0, 3: 0})

    async def test_a_leader_stays_while_its_followers_disks_stall(self) -> None:
        # Both followers' answers wait for their syncs. One outlasting the leader's check-quorum
        # window had it hear from neither and step down (bench_cluster, three servers on one SSD).
        c = await self.quick(3)
        leader = c.servers[1]
        self.assertIsNone(await leader.propose({"k": "a", "v": 0}))
        term, commit = leader.view().term, leader.view().commit_index
        self.gate.set({2, 3})
        try:
            x = asyncio.ensure_future(leader.propose({"k": "x", "v": 1}, timeout=10))
            await asyncio.sleep(0.6)  # four windows
            self.assertEqual((leader.view().role, leader.view().term), ("leader", term))
            # and the copies promised nothing the disks lack: x is on neither follower's
            self.assertEqual(leader.view().commit_index, commit)
            self.assertFalse(x.done())
            self.assertGreater(c.servers[2].early_acks + c.servers[3].early_acks, 0)
        finally:
            self.gate.set(set())
        self.assertIsNone(await x)
        self.assertEqual((leader.view().role, leader.view().term), ("leader", term))

    async def test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent(self) -> None:
        # Its answers to the snapshot's pieces wait for its syncs, and it gets nothing else to
        # answer. Held whole, a sync past the transport's silence (1 s here) had the leader redial
        # it mid-snapshot (3 of 3). The leader repeats a piece whole only after snapshot_resend
        # (1 s; without its text in between since "A snapshot repeated without its text"), so the
        # copy must go with the answer to the last piece, not wait for the repeat.
        self.cluster = c = Cluster([1, 2, 3], self.root, transport={"queue_limit": 2},
                                   snapshot_threshold=4, snapshot_chunk_size=8000,
                                   server={"snapshot_expansion": None})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        # Its term on its disk first: a server that must sync a new term sends no copy (2 of 109
        # runs stopped it before that, and it was redialed; the review's runs).
        await until(lambda: c.servers[3]._durable_term == s1.view().term)
        await c.stop(3)  # what the leader queues for it meanwhile is dropped (queue_limit)
        for i in range(20):
            self.assertIsNone(await s1.propose({"k": f"p{i}", "v": "z" * 1000}))
        snap = s1.view().snapshot_index
        self.assertGreater(snap, 1)
        term, before = s1.view().term, s1.transport.silences
        sent: list[tuple[float, dict[str, Any]]] = []
        real = Transport.send

        pieces: list[tuple[int, int, bool]] = []  # what the leader sends 3: which snapshot, offset, and if it is the last

        def spy(t: Transport, to: int, msg: dict[str, Any]) -> None:
            if t.id == 3 and msg.get("type") == "InstallSnapshotReply":
                sent.append((time.monotonic(), msg))
            if t.id == 1 and to == 3 and msg.get("type") == "InstallSnapshot":
                pieces.append((msg["lastIncludedIndex"], msg["offset"], msg["done"]))
            real(t, to, msg)

        patch = mock.patch.object(Transport, "send", spy)
        patch.start()
        self.addCleanup(patch.stop)
        self.gate.delay[3] = 1.3
        t0 = time.monotonic()
        s3 = await c.start(3)
        try:
            await until(lambda: s1.node is not None and s1.node._match_index.get(3, 0) >= snap, timeout=10)
        finally:
            self.gate.delay.clear()
        self.assertEqual((s1.view().role, s1.view().term), ("leader", term))
        self.assertEqual(s1.transport.silences, before)
        copies = [(at, m) for at, m in sent if m["lastIncludedIndex"] == 0]
        self.assertGreater(len(copies), 0)
        self.assertLess(copies[0][0] - t0, 0.5)  # with the last piece, before any repeat
        # and they claim nothing the disk lacks: the snapshot is not on it until the sync is done
        self.assertTrue(all(m["matchIndex"] < snap and m["offset"] == 0 for _, m in copies), copies)
        self.assertGreater(s3.early_acks, 0)
        # and moved no piece: past its first, a transfer starts at 0 again only for a newer snapshot, once the
        # one before was sent to its end. There can be two: one begun while 3 was down can be kept
        # (DECISIONS.md, "A snapshot kept from its first piece"), and the newest follows it.
        for (index, offset, done), (after, start, _) in zip(pieces, pieces[1:]):
            if offset > 0 and start == 0:
                self.assertTrue(done and after > index, pieces)

    async def test_a_leader_keeps_a_server_taking_a_snapshot_on_a_slow_disk_in_touch(self) -> None:
        # The leader repeats the piece it waits on with every heartbeat, without its text inside
        # snapshot_resend. Dropped instead, the server heard nothing for 1 s: it asked for votes
        # (10 times in a run with 1.3 s syncs), and its answers, once a piece, were the leader's
        # only contact with it, so a leader depending on it stepped down (3 of 3, after 0.26 s).
        # The timeouts are 300-600 ms, twice what they were: an event loop blocked for about 60 ms
        # at a time failed it at 150-300 ms in 8 runs of 8, the server asking for votes or the
        # leader stepping down (DECISIONS.md, "The rest of the slow-runner tests"). Its longest is
        # still under snapshot_resend's 1 s and under each 1.3 s sync, so a dropped repeat still
        # costs a silence it notices.
        self.cluster = c = Cluster([1, 2, 3], self.root, transport={"queue_limit": 2},
                                   election_timeout_min_ms=SLOW_MIN_MS, election_timeout_max_ms=2 * SLOW_MIN_MS,
                                   snapshot_threshold=4, snapshot_chunk_size=8000,
                                   server={"snapshot_expansion": None})
        for i in c.ids:
            await c.start(i)
        s1 = c.servers[1]
        s1._set_timer("election", 0)
        await until(lambda: s1.view().role == "leader")
        await until(lambda: c.servers[3]._durable_term == s1.view().term)  # so its answers send copies
        await c.stop(3)
        for i in range(20):
            self.assertIsNone(await s1.propose({"k": f"p{i}", "v": "z" * 1000}))
        snap, term = s1.view().snapshot_index, s1.view().term
        votes: list[dict[str, Any]] = []
        pieces: list[int] = []
        real = Transport.send

        def spy(t: Transport, to: int, msg: dict[str, Any]) -> None:
            if t.id == 3 and msg.get("type") == "RequestVote":
                votes.append(msg)
            if t.id == 1 and to == 3 and msg.get("type") == "InstallSnapshot":
                pieces.append(msg["offset"])
            real(t, to, msg)

        patch = mock.patch.object(Transport, "send", spy)
        patch.start()
        self.addCleanup(patch.stop)
        self.gate.delay[3] = 1.3
        try:
            await c.start(3)
            await until(lambda: any(o > 0 for o in pieces), timeout=10)  # answering, on a slow disk
            await asyncio.sleep(1.2)  # longer than any election timeout: nothing else for it to hear
            await c.stop(2)  # the leader now has only 3 to count
            await until(lambda: s1.view().role != "leader"
                        or (s1.node is not None and s1.node._match_index.get(3, 0) >= snap), timeout=10)
        finally:
            self.gate.delay.clear()
        self.assertEqual((s1.view().role, s1.view().term), ("leader", term))
        self.assertEqual(votes, [])
        self.assertGreater(s1.transport.snapshots_suppressed, 0)

    async def test_an_effect_asked_for_after_a_write_waits_for_the_sync_not_yet_asked_for(self) -> None:
        # A write marks the disk dirty until the sync for it is asked for, and an effect held
        # meanwhile waits for that sync too. The node hands its messages over only after asking
        # for its sync, but answers to clients can be held while dirty (read answers under mixed
        # load, 80 of 4,704 holds in one probe). No other test fails without the rule: those that
        # reach it find a sync already outstanding. So it is tested here, directly.
        c = await self.quick(1)
        s = c.servers[1]
        self.assertIsNone(await s.propose({"k": "a", "v": 0}))
        await until(lambda: s._sync_asked == s._sync_done)
        done: list[int] = []
        self.gate.set({1})
        assert s.node is not None
        s.node._host.persist({"log": {"from": s.node._last_log_index() + 1, "entries": []}})  # writes nothing new
        s._hold(lambda: done.append(1))
        await asyncio.sleep(0.05)
        self.assertEqual(done, [])  # no sync asked for yet, and the effect waits for it
        s._request_sync()
        await asyncio.sleep(0.05)
        self.assertEqual(done, [])  # asked for, but held at the disk
        self.gate.set(set())
        await until(lambda: done == [1])

    async def test_a_snapshot_answers_copy_is_kept_to_its_disk(self) -> None:
        # Its copy goes only in a term on the disk, carries the read round, and the answer, once
        # released, is what later copies may claim.
        c = await self.quick(3)
        self.assertIsNone(await c.servers[1].propose({"k": "a", "v": 0}))
        f = c.servers[2]
        await until(lambda: f._durable_term == c.servers[1].view().term)
        term = f._durable_term
        self.gate.set({2})
        x = asyncio.ensure_future(c.servers[1].propose({"k": "b", "v": 1}))
        await until(lambda: f._sync_asked > f._sync_done)  # its answers are held
        await x  # committed by 1 and 3, before 3 is sent anything below
        out: list[dict[str, Any]] = []
        real = f.transport.send

        def spy(to: int, msg: dict[str, Any]) -> None:
            if msg.get("type") == "InstallSnapshotReply":
                out.append(msg)
            real(to, msg)

        f.transport.send = spy  # type: ignore[method-assign]
        # Sent to a follower, which ignores it, so the leader is not disturbed.
        answer = {"type": "InstallSnapshotReply", "term": term, "matchIndex": 1000,
                  "lastIncludedIndex": 1000, "offset": 123, "round": 77}
        assert f.node is not None
        host = f.node._host
        assert isinstance(host, _Host)
        before = f._acked[1] if f._acked[0] == term else 0
        host._send_reply(3, answer)
        self.assertEqual(out, [{**answer, "matchIndex": before, "lastIncludedIndex": 0, "offset": 0}])
        host._send_reply(3, {**answer, "term": term + 1})  # not on its disk: no copy
        self.assertEqual(len(out), 1)
        self.gate.set(set())
        await until(lambda: len(out) == 3)
        self.assertEqual(f._acked[1], 1000)

    async def test_a_follower_sends_no_copy_in_a_term_not_on_its_disk(self) -> None:
        # A copy goes only in a term on the follower's disk. Reads would be safe without that (an
        # acknowledged round needs only that no higher term had been seen), but a copy then rests
        # on nothing a power cut could take back.
        c = await self.quick(5)
        self.assertIsNone(await c.servers[1].propose({"k": "a", "v": 0}))
        f = c.servers[5]
        early: list[dict[str, Any]] = []
        real = f.transport.send

        def spy(to: int, msg: dict[str, Any]) -> None:
            if msg.get("type") == "AppendEntriesReply" and msg["term"] > old:
                early.append(msg)
            real(to, msg)

        old = f.view().term
        f.transport.send = spy  # type: ignore[method-assign]
        self.gate.set({5})
        try:
            await c.stop(1)
            await until(lambda: any(c.servers[i].view().role == "leader" for i in (2, 3, 4)), timeout=5)
            await until(lambda: f.view().term > old)  # it heard the new leader, its term unsynced
            await asyncio.sleep(0.3)
            self.assertEqual(early, [])
        finally:
            self.gate.set(set())
        await until(lambda: len(early) > 0)  # and answers once its term is on the disk

    async def test_a_copy_claims_nothing_acknowledged_in_an_earlier_term(self) -> None:
        # What a follower acknowledged to the last term's leader may be gone: the new leader can
        # have it truncated and written other entries at those indices. If its first answer in the
        # new term is a rejection, nothing is acknowledged in that term yet, so a copy claims 0.
        # And held answers in quick succession get one copy between them, not one each.
        #
        # Elections here wait 1-2 s, not 150-300 ms: it failed once in CI (ubuntu, 3.11) waiting for
        # the follower's first acknowledgement, which a term change meanwhile would explain (not
        # confirmed; 30 of 30 runs passed here). The term is read when the acknowledgement is seen.
        c = await self.make(3)
        f = c.servers[3]
        for i in range(3):
            self.assertIsNone(await c.servers[1].propose({"k": f"a{i}", "v": i}))
        try:
            await until(lambda: f._acked[0] == f.view().term and f._acked[1] > 0)
        except AssertionError:
            self.fail(f"no acknowledgement in the follower's term: {f.view()}, acked {f._acked}")
        term = f.view().term
        assert f.node is not None
        host = f.node._host
        host.persist({"termVote": {"currentTerm": term + 1, "votedFor": None}})
        host.sync()
        await until(lambda: f._durable_term == term + 1)
        sent: list[dict[str, Any]] = []
        real = f.transport.send

        def spy(to: int, msg: dict[str, Any]) -> None:
            if msg.get("type") == "AppendEntriesReply" and msg["term"] == term + 1:
                sent.append(msg)
            real(to, msg)

        f.transport.send = spy  # type: ignore[method-assign]
        self.gate.set({3})
        try:
            host.persist({"termVote": {"currentTerm": term + 1, "votedFor": None}})
            host.sync()  # held: the gate keeps this sync out
            f._reply_out = -math.inf
            for _ in range(3):
                host.send(2, {"type": "AppendEntriesReply", "term": term + 1, "success": False,
                              "matchIndex": 9, "round": 1, "prevLogIndex": 9})
            self.assertEqual([(m["success"], m["matchIndex"]) for m in sent], [(True, 0)])
        finally:
            self.gate.set(set())
        await until(lambda: len(sent) == 4)  # the three answers, once the sync is done
        self.assertEqual(f._acked[0], term)  # a rejection acknowledges nothing

    async def test_followers_hear_each_commit_once_the_sync_it_rests_on_is_done(self) -> None:
        # Under steady load a sync is always out, so the cap on leaderCommit never lifts: followers
        # must still hear what each finished sync covers, not wait for the leader's disk to go idle.
        c = await self.make(3)
        leader, f = c.servers[1], c.servers[3]
        self.assertIsNone(await leader.propose({"k": "a", "v": 0}))
        commit = leader.view().commit_index
        await until(lambda: f.view().commit_index == commit)
        self.gate.set({1})
        p = asyncio.ensure_future(leader.propose({"k": "a", "v": 1}, timeout=10))
        await until(lambda: leader.view().commit_index > commit)  # 2 and 3 are a majority
        first = leader.view().commit_index
        q = asyncio.ensure_future(leader.propose({"k": "b", "v": 1}, timeout=10))
        await until(lambda: leader.view().commit_index > first)
        await asyncio.sleep(0.2)
        self.assertEqual(f.view().commit_index, commit)
        self.gate.let_one(1)  # the first sync finishes; the second is out
        await until(lambda: f.view().commit_index == first)
        self.assertEqual(await p, 0)
        await asyncio.sleep(0.2)
        self.assertEqual(f.view().commit_index, first)
        self.assertFalse(q.done())
        self.gate.set(set())
        self.assertIsNone(await q)
        await until(lambda: f.view().commit_index == leader.view().commit_index)

    async def test_a_term_written_during_a_sync_is_durable_only_after_the_next(self) -> None:
        # A term persisted while a sync runs is not covered by that sync, which may have flushed
        # before the write. A single voter leads at once in a new term, so its messages of that
        # term must wait for the sync after.
        c = await self.make(1)
        s = c.servers[1]
        self.assertIsNone(await s.propose({"k": "a", "v": 0}))
        term = s.view().term
        self.assertEqual(s._durable_term, term)
        self.gate.set({1})
        p = asyncio.ensure_future(s.propose({"k": "a", "v": 1}, timeout=10))
        await until(lambda: self.gate.waiting == 1)  # its sync is out
        assert s.node is not None
        host = s.node._host
        host.persist({"termVote": {"currentTerm": term + 1, "votedFor": 1}})
        host.sync()
        self.gate.let_one(1)
        self.assertEqual(await p, 0)
        self.assertEqual(s._durable_term, term)
        self.gate.set(set())
        await until(lambda: s._durable_term == term + 1)

    async def test_a_sync_that_fails_stops_the_server(self) -> None:
        c = await self.make(1)
        s = c.servers[1]
        self.gate.failing = {1}
        with self.assertRaises((ServerStopped, OutcomeUnknown)):
            await s.propose({"k": "a", "v": 1}, timeout=5)
        await until(lambda: not s.running)
        self.assertIsInstance(s.failure, OSError)

    async def test_inline_syncs_still_work(self) -> None:
        self.cluster = c = Cluster([1, 2, 3], self.root, server={"disk_thread": False})
        for i in c.ids:
            await c.start(i)
        c.servers[1]._set_timer("election", 0)
        self.assertIsNone(await c.propose({"k": "a", "v": 1}))
        self.assertTrue(all(s._disk is None and s.held_max == 0 for s in c.servers.values()))


if __name__ == "__main__":
    unittest.main()

