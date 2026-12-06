"""Real server processes (tests/cluster.py): killed with SIGKILL, paused with SIGSTOP, partitioned by
a proxy, with every client history checked for linearizability.

RAFT_PROC_SECONDS sets how long the fault run lasts (default 12); RAFT_PROC_SEED its seed;
RAFT_PROC_BUGS planted node bugs to run it with (it should then fail).
"""

import asyncio
import os
import random
import shutil
import sys
import unittest
from typing import Optional

from raft_kv.client import Client
from raft_kv.linearizability import check_history

from .cluster import FAULTS, History, ProcCluster, nemesis, recover, workload

SECONDS = float(os.environ.get("RAFT_PROC_SECONDS", "12"))
SEED = int(os.environ.get("RAFT_PROC_SEED", str(random.randrange(1 << 30))))
#: Planted node bugs for the fault run (comma-separated), to measure what it catches: it should fail.
BUGS = [b for b in os.environ.get("RAFT_PROC_BUGS", "").split(",") if b]


# The sync journal (kv_server.py) needs a directory's path from its fd and a file's birth time:
# tests/fileid.py has them for macOS and Linux.
@unittest.skipUnless(sys.platform in ("darwin", "linux"), "needs macOS or Linux (tests/fileid.py)")
class ProcessTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.clusters: list[ProcCluster] = []
        self.clients: list[Client] = []

    async def asyncTearDown(self) -> None:
        for c in self.clients:
            await c.close()
        for cl in self.clusters:
            await cl.stop()
            shutil.rmtree(cl.root, True)

    async def cluster(self, **kw: object) -> ProcCluster:
        c = ProcCluster(**kw)  # type: ignore[arg-type]
        self.clusters.append(c)
        await c.start()
        return c

    def client(self, addresses: list[tuple[str, int]], **kw: object) -> Client:
        c = Client(addresses, **kw)  # type: ignore[arg-type]
        self.clients.append(c)
        return c

    def assert_linearizable(self, h: History, c: ProcCluster) -> dict[str, object]:
        r = check_history(h.ops)
        self.assertEqual(h.errors, [])
        self.assertEqual(c.unexpected_exits, [], f"server logs in {c.root}")
        self.assertTrue(r["ok"], f"not linearizable on key {r.get('key')} (seed {SEED}); faults {c.faults}")
        self.assertFalse(r["inconclusive"])
        return r

    async def test_overlapping_kills_power_cuts_pauses_and_partitions_leave_the_history_linearizable(self) -> None:
        try:
            await self.fault_run()
        except BaseException as e:
            e.add_note(f"seed {SEED}: rerun with RAFT_PROC_SEED={SEED} RAFT_PROC_SECONDS={SECONDS:g}")
            raise

    async def fault_run(self) -> None:
        rnd = random.Random(SEED)
        c = await self.cluster(planted_bugs=BUGS, cut_seed=SEED ^ 0x5EED)
        await c.wait_leader()
        h = History()
        keys = ["a", "b", "c"]
        stop = asyncio.Event()
        # Three clients find the leader; three are pinned, one to each server, so some client keeps
        # talking to whichever server ends up on the minority side.
        clients = [self.client(c.addresses(1 + k), attempt_timeout=0.5) for k in range(3)]
        clients += [self.client([c.front[i]], attempt_timeout=0.5) for i in c.ids]
        tasks = [asyncio.create_task(workload(h, cl, keys, stop, random.Random(rnd.random()))) for cl in clients]
        kinds = await nemesis(c, rnd, SECONDS)
        stop.set()
        await asyncio.gather(*tasks)
        # Final reads through the log, after every fault is over.
        await recover(c)
        await c.wait_leader()
        for k in keys:
            self.assertIsNotNone(await h.read(clients[0], k, via_log=True, timeout=10), k)
        r = self.assert_linearizable(h, c)
        writes = [o for o in h.ops if o["kind"] != "get" and o["ret"] is not None]
        self.assertGreater(len(writes), 100)
        self.assertEqual(set(kinds), set(FAULTS), f"faults applied: {kinds}")
        # Every power cut damaged what it kept (cluster.damage_tail), one tail per kept file. How
        # many of them storage then had to cut varies, so it is printed rather than asserted.
        self.assertIsNotNone(c.cut_rnd)
        self.assertGreaterEqual(len(c.tails), c.cuts)
        tails = {k: c.tails.count(k) for k in sorted(set(c.tails)) if k != "synced"}
        print(f"\n  seed {SEED}: {len(kinds)} faults ({', '.join(f'{k} {kinds.count(k)}' for k in sorted(set(kinds)))}), "
              f"{r['ops']} ops, {len(writes)} acknowledged writes, {r['open']} open; "
              f"unsynced tails left by power cuts {tails}, cut on restart {len(c.truncations())}", end=" ")

    async def test_acknowledged_writes_survive_cutting_the_power_to_every_server(self) -> None:
        # A power cut loses what no sync covered (cluster.py, power_cut); SIGKILL alone does not,
        # since the page cache survives it. The negative case is a planted storage bug: sync()
        # returns without syncing, and the cut must then lose acknowledged writes.
        for skip_sync in (False, True):
            with self.subTest(skip_sync=skip_sync):
                c = await self.cluster(skip_sync=skip_sync, cut_seed=SEED)
                await c.wait_leader()
                h = History()
                cl = self.client(c.addresses())
                async def writes(k: str) -> None:
                    # One after another per key: 100 concurrent appends would be too many orders for
                    # the checker to decide (it reports inconclusive).
                    for _ in range(50):
                        await h.write(cl, "append", k)

                await asyncio.gather(writes("a"), writes("b"))
                acked = {k: {o["value"] for o in h.ops if o["key"] == k and o["ret"] is not None} for k in ("a", "b")}
                self.assertEqual(sum(map(len, acked.values())), 100)
                for i in list(c.procs):
                    await c.power_cut(i)
                for i in c.ids:
                    await c.start_server(i)
                await c.wait_leader()
                lost = 0
                for k in ("a", "b"):
                    got: Optional[str] = await h.read(cl, k, timeout=10)
                    kept = {t + "," for t in (got or "").split(",")[:-1]}
                    lost += len(acked[k] - kept)
                    self.assertLessEqual(kept, acked[k])
                if skip_sync:
                    self.assertGreater(lost, 0)
                    r = check_history(h.ops)
                    self.assertEqual((r["ok"], r["inconclusive"]), (False, False))
                else:
                    self.assertEqual(lost, 0)
                    self.assert_linearizable(h, c)
                self.clients.remove(cl)
                await cl.close()

    async def test_a_stale_read_from_an_isolated_leader_is_caught(self) -> None:
        # The harness has to be able to fail. Two planted node bugs: serve reads without a quorum
        # round (readWithoutQuorum), and never step down for lack of one (checkQuorumNeverResets).
        # An isolated leader then answers reads from its old state while the majority moves on.
        # The same steps on a correct node are the control.
        for bugs in ([], ["readWithoutQuorum", "checkQuorumNeverResets"]):
            with self.subTest(bugs=bugs):
                c = await self.cluster(planted_bugs=bugs)
                old = await c.wait_leader()
                old_term = c.roles[old][1]
                h = History()
                await h.write(self.client(c.addresses(old)), "put", "k")
                reader = self.client([c.front[old]], attempt_timeout=0.3)
                self.assertIsNotNone(await h.read(reader, "k"))
                rest = [i for i in c.ids if i != old]
                c.partition([old], rest)

                async def new_leader() -> int:
                    while True:
                        ls = [i for i in rest if c.roles.get(i, ("", 0))[0] == "leader" and c.roles[i][1] > old_term]
                        if ls:
                            return ls[0]
                        await asyncio.sleep(0.02)

                async with asyncio.timeout(10):
                    new = await new_leader()
                # Through a client that starts at the cut-off leader: with the bugs, that server never
                # steps down and answers every write OutcomeUnknown, so the write gets through only
                # because the client then tries the next address.
                await h.write(self.client(c.addresses(old), attempt_timeout=0.3), "put", "k", timeout=10)
                new_value = h.ops[-1]["value"]
                self.assertIsNotNone(h.ops[-1]["ret"])
                stale = []
                for _ in range(5):
                    stale.append(await h.read(reader, "k", timeout=1))
                r = check_history(h.ops)
                self.assertEqual(h.errors, [])
                if bugs:
                    self.assertIn(h.ops[0]["value"], stale)  # the old value, after the new one was acknowledged
                    self.assertEqual((r["ok"], r["inconclusive"]), (False, False))
                else:
                    # The isolated server refuses: no read succeeds there, stale or not...
                    self.assertEqual(stale, [None] * 5)
                    self.assertTrue(r["ok"])
                    self.assertEqual(c.unexpected_exits, [])
                    # ...and the same client reads the new value once the partition heals.
                    c.heal()
                    self.assertEqual(await h.read(reader, "k", timeout=10), new_value)
                    self.assertTrue(check_history(h.ops)["ok"])


if __name__ == "__main__":
    unittest.main()
