"""A cluster of real server processes on localhost, a proxy that partitions it, and a workload that
records a client history for raft_kv.linearizability.

Each server is `python -m tests.kv_server` in its own process, listening on its own port. Every
other server, and every client, reaches it through its proxy: the proxy reads the connection's
hello to learn who is calling (a server's hello names it; a client's says "client"), then forwards
the bytes, unless that ordered pair is cut. A cut connection is not refused: it is accepted and
its bytes are read and discarded (a blackhole), so the sender learns of it only by timing out, as
across a real partition. Cutting or healing a pair closes its open connections, so no stream is
left half-forwarded. Clients are never cut.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import signal
import sys
import tempfile
import time
from typing import Any, Callable, Optional, cast

from raft_kv.client import Client
from raft_kv.errors import OutcomeUnknown, QueryFailed, RaftError, ReadAborted, SessionExpired, SessionLimit
from raft_kv.transport import encode, read_frame

from .certs import Certs
from .fileid import ident_path
from .test_transport import free_ports

PYTHON_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CLIENT = 0  # the "sender" of a client connection


class Proxy:
    """Stands in front of one server."""

    def __init__(self, to: int, upstream: tuple[str, int], port: int, cut: set[tuple[int, int]],
                 silent: Optional[set[int]] = None, sealed: bool = False) -> None:
        self.to = to
        #: TLS: what comes is forwarded unread, as a client's, whoever it is from. Nothing can be cut.
        self.sealed = sealed
        self.upstream = upstream
        self.port = port
        self.cut = cut  # shared: (from, to) pairs whose traffic is discarded
        # shared: servers that lost power. A machine that does closes nothing, so when such a
        # server's side ends, the dialer's connection is kept open, and what comes on it discarded.
        # Unlike a dead machine, the proxy still acknowledges what it reads, so the dialer's
        # writes never back up and TCP never finds the connection broken: the worst case of a
        # retransmission backoff that has grown long while the machine was down.
        self.silent: set[int] = silent if silent is not None else set()
        self.conns: list[tuple[int, bool, list[asyncio.StreamWriter], set[asyncio.Task[None]]]] = []
        self._server: Optional[asyncio.base_events.Server] = None
        self.blackholed = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", self.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        for c in list(self.conns):
            self._close(c)
        tasks = [t for c in self.conns for t in c[3]]
        await asyncio.gather(*tasks, return_exceptions=True)
        self.conns.clear()

    def refresh(self) -> None:
        """Close every connection whose cut state no longer matches, so it is made again."""
        for c in list(self.conns):
            frm, held, _, _ = c
            if held != ((frm, self.to) in self.cut):
                self._close(c)

    def _close(self, c: Any) -> None:
        for w in c[2]:
            w.close()
        for t in c[3]:
            t.cancel()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.sealed:
            return await self._forward(CLIENT, b"", reader, writer)
        try:
            async with asyncio.timeout(2):
                hello = await read_frame(reader, 1024)
        except (OSError, ValueError, TimeoutError):
            writer.close()
            return
        if not isinstance(hello, dict):
            writer.close()
            return
        frm = CLIENT if hello.get("client") is True else hello.get("from")
        if type(frm) is not int:
            writer.close()
            return
        await self._forward(frm, encode(hello), reader, writer)

    async def _forward(self, frm: int, first: bytes, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        tasks: set[asyncio.Task[None]] = set()
        if (frm, self.to) in self.cut:
            c = (frm, True, [writer], tasks)
            self.blackholed += 1
            tasks.add(asyncio.current_task())  # type: ignore[arg-type]
            self.conns.append(c)
            try:
                while await reader.read(65536):
                    pass
            except (OSError, asyncio.CancelledError):
                pass
            finally:
                writer.close()
                if c in self.conns:
                    self.conns.remove(c)
            return
        try:
            async with asyncio.timeout(2):
                ur, uw = await asyncio.open_connection(*self.upstream)
        except (OSError, TimeoutError):
            writer.close()
            return
        if (frm, self.to) in self.cut:  # cut while this was connecting
            uw.close()
            writer.close()
            return
        uw.write(first)
        c = (frm, False, [writer, uw], tasks)
        self.conns.append(c)
        a = asyncio.create_task(self._pump(reader, uw))
        b = asyncio.create_task(self._pump(ur, writer, keep=lambda: self.to in self.silent))
        tasks.update((a, b))
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if b in done and self.to in self.silent:
                a.cancel()
                await asyncio.gather(a, return_exceptions=True)
                uw.close()
                try:
                    while await reader.read(65536):
                        pass
                except OSError:
                    pass
        finally:
            self._close(c)
            await asyncio.gather(*tasks, return_exceptions=True)
            if c in self.conns:
                self.conns.remove(c)

    @staticmethod
    async def _pump(r: asyncio.StreamReader, w: asyncio.StreamWriter,
                    keep: Callable[[], bool] = lambda: False) -> None:
        try:
            while True:
                data = await r.read(65536)
                if not data:
                    break
                w.write(data)
                await w.drain()
        except OSError:
            pass
        finally:
            if not keep():
                w.close()


#: What a power cut can leave of a file's unsynced tail (cut_to_journal with a Random).
#: clean: none of it. torn: a prefix of it, cut anywhere, mid-frame included. hole: all of it, with
#: a stretch zeroed (later writes landed, an earlier one did not: writes reach the disk out of
#: order). torn_hole: both. garbage: all of it, with a stretch of random bytes.
TAIL_KINDS = ("clean", "torn", "hole", "torn_hole", "garbage")


def damage_tail(path: str, synced: int, rnd: random.Random) -> str:
    """Leave what a power cut might of the bytes of `path` past `synced`; returns which TAIL_KINDS,
    or "synced" when there are none. Bytes before `synced` are never touched, and the file never grows."""
    size = os.path.getsize(path)
    if size <= synced:
        return "synced"  # nothing unsynced to lose
    kind = rnd.choice(TAIL_KINDS)
    end = size
    if kind in ("clean", "torn", "torn_hole"):
        end = synced if kind == "clean" else rnd.randint(synced + 1, size)
        os.truncate(path, end)
    if kind in ("hole", "torn_hole", "garbage") and end > synced:
        a = rnd.randrange(synced, end)
        b = rnd.randint(a + 1, min(end, a + rnd.choice((1, 12, 64, 512, 4096))))
        fill = b"\0" * (b - a) if kind != "garbage" else bytes(rnd.getrandbits(8) for _ in range(b - a))
        with open(path, "r+b") as f:
            f.seek(a)
            f.write(fill)
    return kind


def cut_to_journal(data: str, journal: str, rnd: Optional[random.Random] = None) -> list[str]:
    """What a power cut leaves of directory `data`, from its server's sync journal (kv_server.py,
    journal_syncs): delete each file that the last directory sync did not list, and cut each listed
    file back to the size it had at its last sync. That is the most it may lose. With `rnd`, each
    listed file's unsynced tail is instead left as a real disk might (damage_tail): cut anywhere,
    holed, or garbled. A "gone" line removes a deleted file's identity from both, so a new file
    that gets the same inode and birth time does not inherit the old one's entry. Returns the
    TAIL_KINDS applied (or "synced"), one per file kept, in name order."""
    data = os.path.realpath(data)
    sizes: dict[tuple[float, ...], int] = {}
    names: Optional[dict[str, tuple[float, ...]]] = None
    with open(journal) as f:
        for line in f:
            r = json.loads(line)
            if "file" in r:
                sizes[tuple(r["file"])] = r["size"]
            elif "gone" in r:
                g = tuple(r["gone"])
                sizes.pop(g, None)
                if names is not None:
                    names = {n: v for n, v in names.items() if v != g}
            elif os.path.realpath(r["dir"]) == data:
                names = {n: tuple(v) for n, v in r["names"].items()}
    kinds = []
    for name in sorted(os.listdir(data)):
        path = os.path.join(data, name)
        ident = tuple(ident_path(path))
        if names is None or names.get(name) != ident:
            os.unlink(path)  # its directory entry was never synced
        elif rnd is None:
            size, synced = os.stat(path).st_size, sizes.get(ident, 0)
            os.truncate(path, min(size, synced))
            kinds.append("clean" if size > synced else "synced")
        else:
            kinds.append(damage_tail(path, sizes.get(ident, 0), rnd))
    return kinds


def run_with(package: Optional[str], module: str = "tests.kv_server") -> list[str]:
    """Python's arguments to run a module with the raft_kv in a zip, or without one with this one."""
    if package is None:
        return ["-m", module]
    return ["-c", f"import runpy, sys; sys.path.insert(0, {package!r}); runpy.run_module({module!r}, run_name='__main__', alter_sys=True)"]


class ProcCluster:
    def __init__(self, n: int = 3, *, sync_mode: str = "fsync", planted_bugs: Optional[list[str]] = None,
                 skip_sync: bool = False, torn: bool = True, cut_seed: Optional[int] = None, sync_delay_ms: int = 0,
                 clocks: Optional[dict[int, tuple[float, float]]] = None, max_sessions: Optional[int] = None,
                 session_idle: Optional[float] = None, snapshot_threshold: Optional[int] = None, admins: Optional[str | list[str]] = None,
                 lease_reads: Optional[bool] = None, certs: Optional[Certs] = None,
                 timeouts: Optional[dict[int, tuple[int, int]]] = None) -> None:
        self.ids = list(range(1, n + 1))
        self.root = tempfile.mkdtemp(prefix="raft-proc-")
        ports = free_ports(3 * n)
        #: Where each server serves its metrics and health.
        self.metrics = {i: ports[2 * n + k] for k, i in enumerate(self.ids)}
        self.real = {i: ("127.0.0.1", ports[k]) for k, i in enumerate(self.ids)}
        self.front = {i: ("127.0.0.1", ports[n + k]) for k, i in enumerate(self.ids)}
        self.cut: set[tuple[int, int]] = set()
        self.silent: set[int] = set()  # Proxy.silent
        self.proxies = {i: Proxy(i, self.real[i], self.front[i][1], self.cut, self.silent, sealed=certs is not None) for i in self.ids}
        self.sync_mode = sync_mode
        self.planted_bugs = planted_bugs or []
        self.skip_sync = skip_sync
        self.sync_delay_ms = sync_delay_ms  # kv_server's: a slower disk
        self.procs: dict[int, asyncio.subprocess.Process] = {}
        self.paused: set[int] = set()
        self.roles: dict[int, tuple[str, int]] = {}
        self.unexpected_exits: list[tuple[int, Optional[int]]] = []
        self.faults: list[str] = []
        self._watchers: dict[int, asyncio.Task[None]] = {}
        self._killing: set[int] = set()
        self.cuts = 0
        #: Power cuts leave torn, holed or garbled unsynced tails (damage_tail), unless torn is off.
        self.cut_rnd = random.Random(cut_seed) if torn else None
        #: What each power cut left of each kept file's tail (TAIL_KINDS), in order.
        self.tails: list[str] = []
        #: Each server's wall clock (kv_server.skewed_clock): id -> (offset s, drift s/s) from epoch.
        self.clocks = clocks or {}
        self.epoch = time.time()
        self.max_sessions = max_sessions
        self.session_idle = session_idle
        self.snapshot_threshold = snapshot_threshold
        self.admins = admins
        self.lease_reads = lease_reads
        self.timeouts = timeouts or {}  # a server's election timeouts, the least and the most, in ms
        #: With them every server has TLS, and its proxy cannot tell who connects: no partitions.
        self.certs = certs
        #: The raft_kv that a server is started with next: id -> a zip of an older one (tests/fixtures), or None or absent for this one.
        self.package: dict[int, Optional[str]] = {}

    def clock_spread(self) -> float:
        """The most any two servers' wall clocks have disagreed so far, in seconds. Each clock is
        offset + drift x (time since epoch) off the real one, a straight line, so the widest gap
        on an interval is at one of its ends."""
        def spread(t: float) -> float:
            off = [self.clocks.get(i, (0.0, 0.0)) for i in self.ids]
            at = [o + d * t for o, d in off]
            return max(at) - min(at)
        return max(spread(0.0), spread(time.time() - self.epoch))

    def max_drift(self) -> float:
        """The fastest any server's clock gains on the real one, in seconds per second (0 if none)."""
        return max([0.0] + [d for _, d in self.clocks.values()])

    async def start(self) -> None:
        for p in self.proxies.values():
            await p.start()
        for i in self.ids:
            await self.start_server(i)

    async def start_server(self, i: int) -> None:
        self.silent.discard(i)  # its new connections are answered; those it left stay silent
        addresses = {k: self.real[k] if k == i else self.front[k] for k in self.ids}
        spec = {"id": i, "addresses": addresses, "dir": os.path.join(self.root, str(i)),
                "sync_mode": self.sync_mode, "planted_bugs": self.planted_bugs,
                "journal": self.journal(i), "skip_sync": self.skip_sync, "sync_delay_ms": self.sync_delay_ms,
                "slow_file": self._slow_file(i),
                # Often, so a server restarted here knows what its peers held, and one that a power cut left
                # with less than it ever said, or that said more than it held, stops (OldDirectory).
                "heard_every": 0.2, "metrics": self.metrics[i], "log": self.log(i),
                "max_sessions": self.max_sessions, "session_idle": self.session_idle,
                "snapshot_threshold": self.snapshot_threshold, "admins": self.admins, "lease_reads": self.lease_reads}
        if i in self.timeouts:
            spec["election_timeout_min_ms"], spec["election_timeout_max_ms"] = self.timeouts[i]
        if self.certs is not None:
            t = self.certs.tls(f"server/{i}")
            spec["tls"] = {"cert": t.cert, "key": t.key, "ca": t.ca}
        if i in self.clocks:
            spec["clock"] = {"offset": self.clocks[i][0], "drift": self.clocks[i][1], "epoch": self.epoch}
        err = open(os.path.join(self.root, f"stderr-{i}.log"), "ab")
        p = await asyncio.create_subprocess_exec(
            sys.executable, *run_with(self.package.get(i)), json.dumps(spec), cwd=PYTHON_DIR,
            stdout=asyncio.subprocess.PIPE, stderr=err,
        )
        err.close()
        assert p.stdout is not None
        try:
            async with asyncio.timeout(10):
                line = await p.stdout.readline()
        except BaseException:
            line = b""
        if line.strip() != b"ready":
            if p.returncode is None:
                p.kill()
            await p.wait()
            raise RuntimeError(f"server {i} did not start: {line!r}; see {self.root}/stderr-{i}.log")
        self.procs[i] = p
        self.roles.pop(i, None)
        self._watchers[i] = asyncio.create_task(self._watch(i, p))

    async def _watch(self, i: int, p: asyncio.subprocess.Process) -> None:
        assert p.stdout is not None
        while True:
            line = await p.stdout.readline()
            if not line:
                break
            parts = line.decode().split()
            if len(parts) == 3 and parts[0] == "role":
                self.roles[i] = (parts[1], int(parts[2]))
        code = await p.wait()
        if i not in self._killing:
            self.unexpected_exits.append((i, code))

    async def terminate(self, i: int) -> None:
        """Stop server i as an operator does: SIGTERM, and wait until it is gone."""
        await self.kill(i, signal.SIGTERM)

    async def kill(self, i: int, how: signal.Signals = signal.SIGKILL) -> None:
        p = self.procs.pop(i)
        self._killing.add(i)
        if p.returncode is None:
            try:
                p.send_signal(how)
            except ProcessLookupError:
                pass  # exited on its own just now: _watch records it
        await p.wait()
        await self._watchers.pop(i)
        self._killing.discard(i)
        self.paused.discard(i)
        self.roles.pop(i, None)
        self.faults.append(f"{'kill' if how == signal.SIGKILL else 'stop'} {i}")

    def truncations(self) -> list[str]:
        """Every log tail a server cut on opening, from its warning (raft_kv.server), by server id."""
        out: list[str] = []
        for i in self.ids:
            p = os.path.join(self.root, f"stderr-{i}.log")
            if os.path.exists(p):
                with open(p, errors="replace") as f:
                    out += [line.split("log's tail ", 1)[1].strip() for line in f if "bytes off the log's tail" in line]
        return out

    def log(self, i: int) -> str:
        """What server i logged from INFO up, a JSON object a line, over all its runs."""
        return os.path.join(self.root, f"log-{i}.jsonl")

    def _slow_file(self, i: int) -> str:
        return os.path.join(self.root, f"slow-{i}")

    def slow_disk(self, i: int, ms: int) -> None:
        """Each sync of server i's log takes this much longer from the next on; 0: no longer."""
        tmp = self._slow_file(i) + ".tmp"
        with open(tmp, "w") as f:
            f.write(str(ms))
        os.replace(tmp, self._slow_file(i))
        self.faults.append(f"slow disk {i} by {ms} ms")

    def journal(self, i: int) -> str:
        return os.path.join(self.root, f"synced-{i}.jsonl")

    async def power_cut(self, i: int) -> None:
        """Kill server i and then lose everything its syncs did not make durable (cut_to_journal)."""
        await self.kill(i)
        self.faults[-1] = f"power cut {i}"
        self.tails += cut_to_journal(os.path.join(self.root, str(i)), self.journal(i), self.cut_rnd)
        self.cuts += 1

    async def lose_power(self, i: int) -> None:
        """A power cut whose machine also closes no connection: its peers' connections to it stay
        open and silent (Proxy.silent) until they close them themselves."""
        self.silent.add(i)
        await self.power_cut(i)
        self.faults[-1] = f"power lost {i}"

    def reap(self) -> None:
        """Forget servers that exited on their own (they are in unexpected_exits), so they restart."""
        for i, p in list(self.procs.items()):
            if p.returncode is not None:
                del self.procs[i]
                self.paused.discard(i)
                self.roles.pop(i, None)

    def pause(self, i: int) -> None:
        self.procs[i].send_signal(signal.SIGSTOP)
        self.paused.add(i)
        self.faults.append(f"pause {i}")

    def resume(self, i: int) -> None:
        if i in self.paused and i in self.procs and self.procs[i].returncode is None:
            self.procs[i].send_signal(signal.SIGCONT)
        self.paused.discard(i)

    def partition(self, *groups: list[int]) -> None:
        """Cut every pair of servers in different groups, both ways."""
        assert self.certs is None, "with TLS the proxies cannot tell who connects"
        side = {i: g for g, members in enumerate(groups) for i in members}
        self.cut.clear()
        self.cut.update((a, b) for a in self.ids for b in self.ids if a != b and side.get(a) != side.get(b))
        for p in self.proxies.values():
            p.refresh()
        self.faults.append(f"partition {groups}")

    def heal(self) -> None:
        self.cut.clear()
        for p in self.proxies.values():
            p.refresh()

    def leader(self) -> Optional[int]:
        """The live, unpaused server that last said it leads, in the highest term."""
        ls = [(t, i) for i, (r, t) in self.roles.items() if r == "leader" and i in self.procs and i not in self.paused]
        return max(ls)[1] if ls else None

    async def wait_leader(self, timeout: float = 10.0) -> int:
        async with asyncio.timeout(timeout):
            while True:
                l = self.leader()
                if l is not None:
                    return l
                await asyncio.sleep(0.02)

    async def stop(self) -> None:
        try:
            for i in list(self.procs):
                self.resume(i)
                await self.kill(i)
        finally:
            for p in self.proxies.values():
                await p.stop()

    def addresses(self, first: Optional[int] = None) -> list[tuple[str, int]]:
        ids = sorted(self.ids, key=lambda i: (i != first, i))
        return [self.front[i] for i in ids]


class TracedClient(Client):
    """A Client that keeps, for each of its sessions, a lower bound on when the servers last saw it
    used, and the expiries it hit. A session's last use, in the servers' table, is the table's clock
    when its register or latest command was applied: at least that entry's `at`, which is the
    proposing server's wall clock, read after the request was sent. So `used[id]` is when this
    client began sending the session's latest call that came back answered: the last use is at
    least some server's clock at that moment or later. An expiry is (id, when SessionExpired came
    back, used[id] then)."""

    def __init__(self, *a: Any, **kw: Any) -> None:
        super().__init__(*a, **kw)
        self.used: dict[str, float] = {}
        self.expiries: list[tuple[str, float, float]] = []

    async def _send(self, req: dict[str, Any]) -> Any:
        t = time.time()  # the clock the servers' wall clocks are skewed from
        sid = req.get("client") if req.get("op") == "command" else None
        try:
            r = await super()._send(req)
        except SessionExpired:
            assert sid is not None
            self.expiries.append((sid, time.time(), self.used[sid]))
            raise
        if sid is not None:
            self.used[sid] = max(self.used.get(sid, t), t)
        elif req.get("op") == "register" and isinstance(r, str):
            self.used[r] = t
        return r


def eviction_violations(clients: list[TracedClient], idle: float, spread: float, drift: float = 0.0) -> list[str]:
    """Expiries that the session table's rule forbids, for clocks never more than `spread` apart
    and none gaining more than `drift` s/s. The table evicts a session only once its clock is `idle`
    past the session's last use. Its clock is the largest `at` applied (or less, by the hour step
    cap): server i's clock at some moment no later than the expiry came back. The last use is at
    least server j's clock at `used` (TracedClient). Clocks only go forward, so eviction needs
    clock_i(came) - clock_j(used) >= idle. That difference is (came - used) plus the gap between
    the two clocks at `came` (at most `spread`) plus what clock j gained between (at most
    drift x (came - used)). So an expiry sooner than (idle - spread) / (1 + drift) after `used`
    is one the rule forbids. Times are the real time.time() that kv_server.skewed_clock skews, on
    the same machine, assumed not to be stepped during a run; 1 ms is for the servers' rounding
    down to whole milliseconds."""
    out = []
    for c in clients:
        for sid, came, used in c.expiries:
            if came - used < (idle - spread - 0.001) / (1 + drift):
                out.append(f"session {sid}: expired {came - used:.3f} s after its last use began")
    return out


async def flood(addresses: list[tuple[str, int]], n: int, stop: asyncio.Event, rnd: random.Random,
                every: tuple[float, float], counts: dict[str, int]) -> None:
    """Every `every` seconds (uniform), register `n` sessions at once and never use them: a client
    trying to push others out of the session table. Counts each registration's fate in `counts`."""
    async with Client(addresses, attempt_timeout=0.5) as c:
        while not stop.is_set():
            try:
                async with asyncio.timeout(rnd.uniform(*every)):
                    await stop.wait()
            except TimeoutError:
                await asyncio.gather(*(register(c, counts) for _ in range(n)))


async def register(c: Client, counts: dict[str, int]) -> None:
    """Register one session and never use it; count "registered", "refused" or "unknown"."""
    try:
        async with asyncio.timeout(3):
            await c._send({"op": "register"})
        counts["registered"] = counts.get("registered", 0) + 1
    except SessionLimit:
        counts["refused"] = counts.get("refused", 0) + 1
    except (TimeoutError, RaftError):
        counts["unknown"] = counts.get("unknown", 0) + 1


class History:
    """Client operations in the order the test process saw their calls and returns."""

    def __init__(self) -> None:
        self.ops: list[dict[str, Any]] = []
        self.t = 0
        self.errors: list[str] = []
        self._n = 0
        #: Writes and reads through the log refused with SessionLimit. That comes only from
        #: registering, before the command is sent, so nothing was applied: they are dropped from ops.
        self.refused = 0

    def tick(self) -> int:
        self.t += 1
        return self.t

    def value(self) -> str:
        self._n += 1
        return f"{self._n},"

    async def write(self, c: Client, kind: str, key: str, timeout: float = 3.0) -> None:
        v = self.value()
        op = {"id": v, "key": key, "kind": kind, "value": v, "call": self.tick(), "ret": None, "result": None}
        self.ops.append(op)
        try:
            await c.call({"op": kind, "key": key, "value": v}, timeout=timeout)
            op["ret"] = self.tick()
        except OutcomeUnknown:
            pass  # stays open (SessionExpired too): may or may not have taken effect
        except SessionLimit:
            self.ops.remove(op)  # raised only from registering, before the command went out
            self.refused += 1
            await asyncio.sleep(0.1)  # back off, as a real client would: the table is full of sessions in use
        except RaftError as e:
            self.errors.append(f"{kind} {key}: {e.kind} {e}")

    async def read(self, c: Client, key: str, via_log: bool = False, timeout: float = 3.0) -> Optional[str]:
        op = {"id": f"r{self.t}", "key": key, "kind": "get", "value": "", "call": self.tick(), "ret": None, "result": None}
        self.ops.append(op)
        try:
            if via_log:
                r = await c.call({"op": "get", "key": key}, timeout=timeout)
            else:
                r = await c.query({"get": key}, timeout=timeout)
        except (OutcomeUnknown, ReadAborted):
            return None
        except SessionLimit:  # a read through the log is a command: the same as write()
            self.ops.remove(op)
            self.refused += 1
            await asyncio.sleep(0.1)
            return None
        except (RaftError, QueryFailed) as e:
            self.errors.append(f"get {key}: {e.kind} {e}")
            return None
        op["ret"] = self.tick()
        op["result"] = r
        return cast(Optional[str], r)


class Gate:
    """Holds workloads between operations, never inside one. A call held past its timeout gives up
    and its client drops the session (Client.call), and evicting a dropped session is no expiry."""

    def __init__(self) -> None:
        self.open = asyncio.Event()
        self.open.set()
        self.waiting = 0

    async def through(self) -> None:
        if not self.open.is_set():
            self.waiting += 1
            try:
                await self.open.wait()
            finally:
                self.waiting -= 1

    async def close(self, workloads: int, timeout: float = 10.0) -> None:
        """Close, and return once `workloads` workloads are held at it."""
        self.open.clear()
        async with asyncio.timeout(timeout):
            while self.waiting < workloads:
                await asyncio.sleep(0.01)


async def workload(h: History, c: Client, keys: list[str], stop: asyncio.Event, rnd: random.Random,
                   pause: Optional[tuple[float, float]] = None, gate: Optional[Gate] = None) -> None:
    """Operations one after another until `stop`; with `pause`, a uniform wait between them; with
    `gate`, held there while it is closed."""
    while not stop.is_set():
        if pause is not None:
            await asyncio.sleep(rnd.uniform(*pause))
        if gate is not None:
            await gate.through()
            if stop.is_set():
                break
        key = rnd.choice(keys)
        x = rnd.random()
        # Some calls give up quickly, so faults leave operations whose outcome is unknown.
        timeout = 0.3 if rnd.random() < 0.3 else 3.0
        if x < 0.45:
            await h.write(c, "append", key, timeout)
        elif x < 0.5:
            await h.write(c, "put", key, timeout)
        else:
            await h.read(c, key, via_log=x > 0.9, timeout=timeout)


FAULTS = ("kill", "kill_leader", "power_cut", "power_cut_leader", "pause", "pause_leader", "partition",
          "isolate_leader", "restart", "power_cut_all")


async def recover(c: ProcCluster) -> None:
    """Heal, resume, and restart every server that is down."""
    c.reap()
    c.heal()
    for i in list(c.paused):
        c.resume(i)
    for i in c.ids:
        if i not in c.procs:
            await c.start_server(i)


async def nemesis(c: ProcCluster, rnd: random.Random, seconds: float, every_kind: bool = True) -> list[str]:
    """Faults for `seconds`, one every 0.2-0.8 s. Faults pile up: each step either applies one more
    on top of those in force or, with probability 0.3 (and always after three in a row), ends them
    all. So a server can be killed during a partition, restarted onto the minority side, or paused
    while another is down. Every fault kind comes once per round, in a shuffled order; a kind that
    has nothing to act on (no leader; no running server to kill, cut or pause; none live for
    power_cut_all) goes to the back of the round, and holds up the next round if it is the last,
    until it acts. A restart with no server down kills one instead, counted as a kill, and comes
    next. With every_kind, it runs past `seconds` until each kind has been applied once (at most
    3 x seconds). Returns the faults applied, in order."""
    loop = asyncio.get_running_loop()
    end = loop.time() + seconds
    applied: list[str] = []
    order: list[str] = []
    piled = 0
    cap = loop.time() + 3 * seconds

    def more() -> bool:
        now = loop.time()
        return now < end or (every_kind and now < cap and not set(FAULTS) <= set(applied))

    while more():
        await asyncio.sleep(rnd.uniform(0.2, 0.8))
        if piled >= 3 or (piled and rnd.random() < 0.3):
            await recover(c)
            piled = 0
            continue
        if not order:
            order = list(FAULTS)
            rnd.shuffle(order)
        kind = order.pop()
        c.reap()
        live = [i for i in c.ids if i in c.procs]
        running = [i for i in live if i not in c.paused]
        leader = c.leader()
        if kind in ("kill", "power_cut", "pause"):
            target = rnd.choice(running) if running else None
        elif kind in ("kill_leader", "power_cut_leader", "pause_leader", "isolate_leader"):
            target = leader
        else:
            target = None
        if kind in ("kill", "kill_leader") and target is not None:
            c.resume(target)
            await c.kill(target)
        elif kind in ("power_cut", "power_cut_leader") and target is not None:
            c.resume(target)
            await c.power_cut(target)
        elif kind in ("pause", "pause_leader") and target is not None:
            c.pause(target)
        elif kind == "partition":
            ids = c.ids[:]
            rnd.shuffle(ids)
            k = rnd.randint(1, len(ids) - 1)
            c.partition(ids[:k], ids[k:])
        elif kind == "isolate_leader" and target is not None:
            c.partition([target], [i for i in c.ids if i != target])
        elif kind == "restart" and len(live) < len(c.ids):
            await c.start_server(rnd.choice([i for i in c.ids if i not in c.procs]))  # cut or not
        elif kind == "restart" and running:
            # Nothing is down, which recover() makes common, and waiting for a kill let restart miss
            # the whole run (about 1 seed in 100 at 12 s). So kill one now, as a kill, and restart
            # next: the restart still finds a server that has been down, maybe under other faults.
            victim = rnd.choice(running)
            await c.kill(victim)
            applied.append("kill")
            piled += 1
            order.append("restart")
            continue
        elif kind == "power_cut_all" and live:
            for i in live:
                c.resume(i)
                await c.power_cut(i)
        else:
            order.insert(0, kind)  # nothing to act on now: try it again later in this round
            continue
        applied.append(kind)
        piled += 1
    return applied
