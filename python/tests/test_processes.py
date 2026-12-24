"""Real server processes (tests/cluster.py): killed with SIGKILL, paused with SIGSTOP, partitioned by
a proxy, with every client history checked for linearizability, and every server's wall clock off
by its own offset and drift while floods of registrations try to push sessions in use out.

RAFT_PROC_SECONDS sets how long the fault run lasts (default 12); RAFT_PROC_SEED its seed;
RAFT_PROC_BUGS planted node bugs to run it with (it should then fail).
"""

import asyncio
import os
import random
import shutil
import sys
import time
import unittest
from typing import Optional

from raft_kv.client import Client
from raft_kv.linearizability import check_history

from .cluster import (
    FAULTS, Gate, History, ProcCluster, TracedClient, eviction_violations, flood, nemesis, recover, register,
    workload,
)

SECONDS = float(os.environ.get("RAFT_PROC_SECONDS", "12"))
SEED = int(os.environ.get("RAFT_PROC_SEED", str(random.randrange(1 << 30))))
#: Planted node bugs for the fault run (comma-separated), to measure what it catches: it should fail.
BUGS = [b for b in os.environ.get("RAFT_PROC_BUGS", "").split(",") if b]

#: Session settings for the runs with floods: small enough that the table fills and evicts within
#: seconds. A session counts as in use if it was used within IDLE.
IDLE = 1.5
MAX_SESSIONS = 16
#: the clock-ahead test's idle time, and how far ahead server 3's clock is there: well past it.
AHEAD_IDLE = 5.0
AHEAD = 10.0
#: how long that test holds clients when the clock is ahead, so the expiries it forbids come late
#: in the idle time, not only early: a check at half strength passed the test without it.
HOLD = AHEAD_IDLE - 1.5
#: Clock skew in the fault run: each server's offset and drift drawn from these, so any two agree
#: to within 0.4 s plus 2 ms per second of the run, well within IDLE.
OFFSET = 0.2
DRIFT = 1e-3


class Processes(unittest.IsolatedAsyncioTestCase):
    """Clusters of real processes and their clients, ended after each test."""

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

    def traced(self, addresses: list[tuple[str, int]], **kw: object) -> TracedClient:
        c = TracedClient(addresses, **kw)
        self.clients.append(c)
        return c

    def assert_linearizable(self, h: History, c: ProcCluster) -> dict[str, object]:
        r = check_history(h.ops)
        self.assertEqual(h.errors, [])
        self.assertEqual(c.unexpected_exits, [], f"server logs in {c.root}")
        self.assertTrue(r["ok"], f"not linearizable on key {r.get('key')} (seed {SEED}); faults {c.faults}")
        self.assertFalse(r["inconclusive"])
        return r


# The sync journal (kv_server.py) needs a directory's path from its fd and a file's birth time:
# tests/fileid.py has them for macOS and Linux.
@unittest.skipUnless(sys.platform in ("darwin", "linux"), "needs macOS or Linux (tests/fileid.py)")
class ProcessTest(Processes):
    async def test_overlapping_kills_power_cuts_pauses_and_partitions_leave_the_history_linearizable(self) -> None:
        try:
            await self.fault_run()
        except BaseException as e:
            e.add_note(f"seed {SEED}: rerun with RAFT_PROC_SEED={SEED} RAFT_PROC_SECONDS={SECONDS:g}")
            raise

    async def fault_run(self) -> None:
        rnd = random.Random(SEED)
        clocks = {i: (rnd.uniform(-OFFSET, OFFSET), rnd.uniform(-DRIFT, DRIFT)) for i in (1, 2, 3)}
        c = await self.cluster(planted_bugs=BUGS, cut_seed=SEED ^ 0x5EED, clocks=clocks,
                               max_sessions=MAX_SESSIONS, session_idle=IDLE)
        await c.wait_leader()
        h = History()
        keys = ["a", "b", "c"]
        stop = asyncio.Event()
        # Three clients find the leader; three are pinned, one to each server, so some client keeps
        # talking to whichever server ends up on the minority side. Three more find the leader but
        # wait up to 0.6 s between operations: their sessions are in use, yet idle long enough
        # that a wrong clock would make them look evictable.
        clients = [self.traced(c.addresses(1 + k), attempt_timeout=0.5) for k in range(3)]
        clients += [self.traced([c.front[i]], attempt_timeout=0.5) for i in c.ids]
        slow = [self.traced(c.addresses(1 + k), attempt_timeout=0.5) for k in range(3)]
        tasks = [asyncio.create_task(workload(h, cl, keys, stop, random.Random(rnd.random()))) for cl in clients]
        tasks += [asyncio.create_task(workload(h, cl, keys, stop, random.Random(rnd.random()), pause=(0.05, 0.6)))
                  for cl in slow]
        floods: dict[str, int] = {}
        tasks.append(asyncio.create_task(flood(c.addresses(), MAX_SESSIONS, stop, random.Random(rnd.random()),
                                               (1.0, 2.5), floods)))
        kinds = await nemesis(c, rnd, SECONDS)
        stop.set()
        await asyncio.gather(*tasks)
        # Final reads through the log, after every fault is over.
        await recover(c)
        await c.wait_leader()
        # The floods must have filled the table: some registrations refused, and more through than
        # the table holds, so it evicted. Faults can starve them (a flood sent while no leader can
        # commit comes back all unknown; once in CI only 9 got through in 12 s), so top up now,
        # with the faults over: wait until the last flood is idle on every clock, and flood again.
        # Expiries during the top-up are checked like any other.
        topups = 0
        flooder = self.client(c.addresses(), attempt_timeout=0.5)
        async with asyncio.timeout(30):
            while floods.get("registered", 0) <= MAX_SESSIONS or floods.get("refused", 0) == 0:
                if floods.get("registered", 0) <= MAX_SESSIONS:
                    await asyncio.sleep(IDLE + c.clock_spread() + 0.1)
                await asyncio.gather(*(register(flooder, floods) for _ in range(MAX_SESSIONS)))
                topups += 1
        for k in keys:
            # A read through the log needs a session. If the client has none left, registering
            # can be refused (SessionLimit) until the last flood's sessions go idle, so retry
            # while it comes back empty for any reason; a RaftError is still in h.errors.
            got = None
            async with asyncio.timeout(20):
                while got is None:
                    got = await h.read(clients[0], k, via_log=True, timeout=10)
        r = self.assert_linearizable(h, c)
        writes = [o for o in h.ops if o["kind"] != "get" and o["ret"] is not None]
        self.assertGreater(len(writes), 100)
        self.assertEqual(set(kinds), set(FAULTS), f"faults applied: {kinds}")
        # Every power cut damaged what it kept (cluster.damage_tail), one tail per kept file. How
        # many of them storage then had to cut varies, so it is printed rather than asserted.
        self.assertIsNotNone(c.cut_rnd)
        self.assertGreaterEqual(len(c.tails), c.cuts)
        # No session in use was evicted, by the bound the skew allows (cluster.eviction_violations).
        # This check does not see whether the skew reaches the log at all: a server stamping
        # time.time() instead of its wall_clock passes it. The clock-ahead test below does.
        spread = c.clock_spread()
        self.assertEqual(eviction_violations(clients + slow, IDLE, spread, c.max_drift()), [])
        gaps = sorted(came - used for cl in clients + slow for _, came, used in cl.expiries)
        tails = {k: c.tails.count(k) for k in sorted(set(c.tails)) if k != "synced"}
        print(f"\n  seed {SEED}: {len(kinds)} faults ({', '.join(f'{k} {kinds.count(k)}' for k in sorted(set(kinds)))}), "
              f"{r['ops']} ops, {len(writes)} acknowledged writes, {r['open']} open; "
              f"unsynced tails left by power cuts {tails}, cut on restart {len(c.truncations())}; "
              f"clocks {spread * 1000:.0f} ms apart, floods {floods} ({topups} after the faults), {h.refused} calls refused, "
              f"{len(gaps)} sessions expired" + (f", the soonest {gaps[0]:.2f} s after use began "
              f"(the bound: {(IDLE - spread - 0.001) / (1 + c.max_drift()):.2f})" if gaps else ""), end=" ")

    async def make_leader(self, c: ProcCluster, want: int) -> int:
        """Make `want` the leader by cutting off whoever leads, at most twice; return how many cuts.
        With three servers, if the first cut's winner is not `want`, it is cut off too, after 0.3 s
        for its entries to reach `want`. Once they have, `want` is the only one left with them, and
        the old leader cannot win its vote. (If they have not, the two race; not seen in 80 runs.)"""
        for cuts in (1, 2):
            was = c.leader()
            if was is None or was == want:
                self.fail(f"before cut {cuts}, the leader was {was}, not another server")
            if cuts == 2:
                await asyncio.sleep(0.3)
            c.partition([was], [i for i in c.ids if i != was])
            async with asyncio.timeout(10):
                while (now := c.leader()) in (None, was):
                    await asyncio.sleep(0.02)
            if now == want:
                return cuts
        self.fail(f"server {want} did not take over after two cuts")

    async def test_a_leader_clock_ahead_lets_a_flood_evict_sessions_in_use_and_is_caught(self) -> None:
        # The fault run's eviction check has to be able to fail. Server 3's clock is AHEAD (10 s)
        # ahead, past the AHEAD_IDLE (5 s) the rule needs clocks to agree within. Clients use
        # their sessions under another leader; then they are held between calls, server 3 is made
        # leader, and 8 registrations are sent before they go on. The table's clock jumps to
        # server 3's time, every session looks idle, the flood evicts them, and each client's
        # next call gets SessionExpired sooner than the rule allows.
        #
        # The earlier version killed a leader every 1.2 s or so and flooded each time server 3 took
        # over, 3 takeovers at least and up to 6; whether it got in before the clients' next calls was a race. On
        # CI (macOS) it once found nothing, and why is not known: it printed nothing on failure.
        # This one leaves less to timing:
        # - clients are held between calls, not inside one. A call held past its timeout (0.3 s
        #   or 3 s) gives up and its session is dropped, and evicting a dropped session is no
        #   expiry. Holding them inside a call lost the control's expiries in 1 of 2 runs;
        # - server 3 takes over by partitions, at most two, not kills, so it leads within about a
        #   second. The clients are then held until HOLD, so the forbidden expiries come at about
        #   HOLD to AHEAD_IDLE after use: a check whose threshold is short of HOLD would miss them;
        # - it takes over once per cluster. After it has led, the table's clock stays ahead of the
        #   others' until they catch up, and sessions do not age meanwhile (session.py), so a
        #   second takeover can find nothing idle.
        #
        # The control runs the same steps with every clock right: the flood can evict no one, and
        # a second flood after AHEAD_IDLE evicts the clients' sessions, which the check must allow.
        # This is also the only test that sees whether a server's skewed clock reaches the log.
        for ahead in (0.0, AHEAD):
            with self.subTest(ahead=ahead):
                for attempt in range(5):
                    c = await self.cluster(clocks={3: (ahead, 0.0)}, max_sessions=8, session_idle=AHEAD_IDLE)
                    if await c.wait_leader() != 3:
                        break
                    await c.stop()  # server 3 must not have led yet
                else:
                    self.fail("server 3 won the first election five times")
                h = History()
                stop = asyncio.Event()
                gate = Gate()
                clients = [self.traced(c.addresses(1 + k), attempt_timeout=0.5) for k in range(3)]
                tasks = [asyncio.create_task(workload(h, cl, ["a", "b"], stop, random.Random(SEED + k),
                                                      pause=(0.05, 0.2), gate=gate))
                         for k, cl in enumerate(clients)]
                flooder = self.client(c.addresses(3), attempt_timeout=0.5)
                first: dict[str, int] = {}
                second: dict[str, int] = {}
                await asyncio.sleep(1.0)  # the clients open and use their sessions
                await gate.close(len(clients))
                held = time.time()
                cuts = await self.make_leader(c, 3)
                await asyncio.gather(*(register(flooder, first) for _ in range(8)))
                if ahead:
                    await asyncio.sleep(max(0.0, HOLD - (time.time() - held)))
                else:
                    await asyncio.sleep(AHEAD_IDLE + 0.3)
                    await asyncio.gather(*(register(flooder, second) for _ in range(8)))
                c.heal()
                held = time.time() - held
                gate.open.set()
                await asyncio.sleep(1.0)  # each client's next call finds its session gone
                stop.set()
                await asyncio.gather(*tasks)
                # Checked as the fault run checks clocks it knows agree: with no spread. (With the
                # true spread, 10 s, the bound allows any expiry, which is the point: past the idle
                # time the rule promises nothing.)
                found = eviction_violations(clients, AHEAD_IDLE, 0.0)
                gaps = sorted(came - used for cl in clients for _, came, used in cl.expiries)
                # Printed before the assertions, so a failing run still shows what happened.
                print(f"\n  ahead {ahead:g} s: server 3 led after {cuts} cuts, clients held {held:.2f} s, "
                      f"floods {first}" + (f" then {second}" if not ahead else "") +
                      f", {len(found)} evictions the rule forbids, expiries after "
                      f"{[round(g, 2) for g in gaps]} s", end=" ")
                self.assertEqual(h.errors, [])
                if ahead:
                    self.assertEqual(first.get("registered", 0), 8, first)  # every session looked idle
                    self.assertNotEqual(found, [])
                else:
                    self.assertGreater(first.get("refused", 0), 0, first)  # sessions in use: not evicted
                    self.assertGreater(second.get("registered", 0), 0, second)
                    self.assertNotEqual(gaps, [])  # the second flood evicted sessions the clients held
                    self.assertEqual(found, [])
                    self.assertTrue(check_history(h.ops)["ok"])

    async def test_acknowledged_writes_survive_cutting_the_power_to_every_server(self) -> None:
        # A power cut loses what no sync covered (cluster.py, power_cut); SIGKILL alone does not,
        # since the page cache survives it. The negative case is a planted storage bug: sync()
        # returns without syncing, and the cut must then lose acknowledged writes. The servers do
        # their disk I/O on a thread and hold what rests on a sync until it is done; with fsync at
        # about 0.02 ms (macOS) a host that answered early would almost never be caught, so the
        # syncs here take 30 ms more. With effects never held (a mutant), the cut then lost 6, 22 and
        # 38 acknowledged writes in three runs, and this version kept them all in three.
        for skip_sync in (False, True):
            with self.subTest(skip_sync=skip_sync):
                c = await self.cluster(skip_sync=skip_sync, cut_seed=SEED, sync_delay_ms=0 if skip_sync else 30)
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
                refused = 0
                for i in c.ids:
                    try:
                        await c.start_server(i)
                    except RuntimeError:
                        # With syncs planted away, a cut after a checkpoint leaves IDENTITY and no
                        # checkpoint, and the server refuses to start rather than start empty
                        # (DECISIONS.md, "A directory is made, not found"): the bug caught there.
                        self.assertTrue(skip_sync)
                        with open(os.path.join(c.root, f"stderr-{i}.log")) as f:
                            self.assertIn(f"has an IDENTITY but no checkpoint: the data of server {i} is gone", f.read())
                        refused += 1
                if refused:
                    await cl.close()
                    self.clients.remove(cl)
                    continue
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

    async def test_a_follower_that_lost_power_hears_the_leader_once_it_restarts(self) -> None:
        # A machine that loses power closes no connection, so the leader's connection to it stays
        # open and silent (cluster.py, lose_power) and writes into it raise nothing. The restarted
        # follower dials the leader anew, but heard nothing back on the old connection: with the
        # other follower stopped, the leader then had no majority it could hear from (3 of 3 runs
        # before the leader redialed on the follower's new boot number; on real TCP the old
        # connection ends once a retransmission is refused, which can take long).
        #
        # Until g is stopped the leader has g, so leadership moving before then is not the fault
        # under test: it starts again on a new cluster. It did move, once, on CI (GitHub macOS
        # 3.15: the leader was a follower when its role was noted, and led again in a later term;
        # why is not known; DECISIONS.md, "Tests that outlast a slow runner"). Before, a move then
        # made the test vacuous, comparing a follower's role line with itself.
        for _ in range(3):
            c = await self.cluster()
            leader = await c.wait_leader()
            term = c.roles[leader]
            f, g = [i for i in c.ids if i != leader]
            cl = self.client(c.addresses())
            await cl.call({"op": "put", "key": "a", "value": "1"}, timeout=5)
            await c.lose_power(f)
            await asyncio.sleep(0.5)
            await c.start_server(f)
            await asyncio.sleep(1.0)  # its log is short: caught up long before, if it hears the leader
            if c.roles[leader] == term:
                break
            print(f"\n  leadership moved from {leader} {term} before {g} was stopped: new cluster", end=" ")
            await c.stop()
        else:
            self.fail("leadership moved before the follower was stopped on 3 clusters in a row")
        await c.kill(g)
        await cl.call({"op": "put", "key": "b", "value": "2"}, timeout=3)
        self.assertEqual(c.roles[leader], term)

    async def test_a_stale_read_from_an_isolated_leader_is_caught(self) -> None:
        # The harness has to be able to fail. Two planted node bugs: serve reads without a quorum
        # round (readWithoutQuorum), and never step down for lack of one (checkQuorumNeverResets).
        # An isolated leader then answers reads from its old state while the majority moves on.
        # The same steps on a correct node are the control.
        #
        # The setup can fail to take, and then both halves fail ('1,' not in five '2,', CI run
        # 47672702440). The cut-off server must still lead at old_term once the cut is in force.
        # If it took a newer term before the cut, from a leader elected meanwhile (it then names
        # that leader until its election timer runs pre-vote, and the reader, given only its
        # address, follows "not the leader, try X": Client.redirects) or from a vote request (it
        # then names no one, and the bugged half reads None), the reads say nothing about
        # stale reads. Each of these was reproduced by the review by pausing the old leader. So:
        # start again on a new cluster if the reader was redirected before the cut, or if the
        # cut-off server reports a newer term once the cut has settled (0.3 s: role lines are
        # polled every 20 ms, and messages sent before the cut may still arrive). After that its
        # term cannot move and the reader cannot be redirected unless a message crosses the cut:
        # pre-vote keeps an isolated correct server's term, and the bugged one never steps down.
        for bugs in ([], ["readWithoutQuorum", "checkQuorumNeverResets"]):
            with self.subTest(bugs=bugs):
                for _ in range(3):
                    c = await self.cluster(planted_bugs=bugs)
                    old = await c.wait_leader()
                    old_term = c.roles[old][1]
                    h = History()
                    await h.write(self.client(c.addresses(old)), "put", "k")
                    reader = self.client([c.front[old]], attempt_timeout=0.3)
                    self.assertIsNotNone(await h.read(reader, "k"))
                    rest = [i for i in c.ids if i != old]
                    c.partition([old], rest)
                    await asyncio.sleep(0.3)
                    if reader.redirects == 0 and c.roles.get(old, ("", 0))[1] == old_term:
                        break
                    print(f"\n  leadership moved from {old} (term {old_term}) around the cut: new cluster", end=" ")
                    await c.stop()
                else:
                    self.fail("leadership moved around the cut on 3 clusters in a row")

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
                self.assertEqual((reader.redirects, c.roles.get(old, ("", 0))[1]), (0, old_term),
                                 "the cut-off server named a leader or took a newer term: a message crossed the cut")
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
