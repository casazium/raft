"""A server that needs a snapshot of several pieces is caught up by a leader that takes a new snapshot
more often than a piece takes to be answered (DECISIONS.md, "A snapshot kept from its first piece")."""

import asyncio
import shutil
import tempfile
import threading
import time
import unittest
from typing import Any
from unittest import mock

from raft_kv import server as server_module
from raft_kv.storage import Storage

from .test_server import Cluster
from .test_transport import until

_send_reply = server_module._Host._send_reply
_sync_fd = Storage.sync_fd


def late(host: Any, to: Any, msg: Any) -> None:
    """A snapshot's pieces answered 20 ms late, as over a longer network."""
    if msg["type"] == "InstallSnapshotReply":
        asyncio.get_running_loop().call_later(0.02, _send_reply, host, to, msg)
    else:
        _send_reply(host, to, msg)


class FirstPieceTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = tempfile.mkdtemp()

    async def asyncTearDown(self) -> None:
        shutil.rmtree(self.root, True)

    async def caught_up(self, name: str, voters: int, batch: bool, writers: int, **timing: Any) -> None:
        """Add a server while `writers` write; it must take a whole snapshot."""
        new = voters + 1
        c = Cluster(list(range(1, new + 1)), f"{self.root}/{name}", initial_voters=list(range(1, new)), batch=batch,
                    snapshot_threshold=4, snapshot_chunk_size=100, server={"snapshot_expansion": None}, **timing)
        tasks: list[asyncio.Task[None]] = []
        try:
            for i in range(1, new + 1):
                await c.start(i)
            leader = await c.leader()
            for i in range(20):
                await leader.propose({"k": f"p{i}", "v": "z" * 100})

            async def write(j: int) -> None:
                while True:
                    await leader.propose({"k": f"c{j}", "v": "y" * 100}, timeout=30)

            tasks = [asyncio.ensure_future(write(j)) for j in range(writers)]
            await asyncio.sleep(0.2)
            taken = leader.view().snapshot_index
            self.assertTrue(await leader.add_server(new))
            n = leader.node
            assert n is not None
            await until(lambda: n.stats.catch_up_aborts > 0 or n._match_index.get(new, 0) > 0, timeout=30)
            self.assertEqual(n.stats.catch_up_aborts, 0)
            self.assertGreater(leader.view().snapshot_index, taken)  # it went on taking them
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for i in list(c.servers):
                await c.stop(i)

    async def test_a_server_is_caught_up_by_a_leader_that_snapshots_more_often_than_a_round_trip(self) -> None:
        for name, voters, batch, writers, slow in (
            ("alone, batching off", 1, False, 8, False),  # a snapshot every four proposals, each its own turn
            ("alone, batching on, answers late", 1, True, 32, True),
            ("three voters, answers late", 3, True, 32, True),
        ):
            with self.subTest(name), mock.patch.object(server_module._Host, "_send_reply", late if slow else _send_reply):
                await self.caught_up(name.replace(" ", "-"), voters, batch, writers)

    async def test_a_leader_whose_syncs_outlast_a_quorum_check_keeps_the_snapshot_it_began_with(self) -> None:
        # A snapshot newer than the last finished sync is held for the leader's own disk, so the new
        # server has heard nothing at the next check, or the two after. That is not its silence.
        def slow(fd: int, mode: str) -> None:
            if threading.current_thread().name.startswith("raft-disk-1"):
                time.sleep(0.35)
            _sync_fd(fd, mode)

        with mock.patch.object(Storage, "sync_fd", staticmethod(slow)):
            await self.caught_up("slow-disk", 1, True, 128, election_timeout_min_ms=150, election_timeout_max_ms=300)
