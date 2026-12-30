"""raft_kv.transport: frames, the hello, delivery between two transports, and reconnecting."""

import asyncio
import contextlib
import errno
import fcntl
import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from typing import Optional, Any
from unittest import mock

from raft_kv import transport
from raft_kv.transport import Transport, encode, read_frame


#: Where free_ports looks: below what the system gives to outgoing connections, and to who asks for any port (from 32768 on Linux, 49152 on macOS).
#: A port from there, let go so that a server can take it, was at times taken by something else first.
PORTS = range(10000, 30000)


def _start(pid: int) -> int:
    """Where a process begins to look. Those that run side by side mostly have pids less than 200 apart, and then begin 99 ports or more apart;
    99, which shares no factor with their number, so that any two others seldom begin at one place."""
    return PORTS[pid * 99 % len(PORTS)]


_next = _start(os.getpid())

#: Every port that a process looks at stays its own for as long as that runs, by a lock on the byte of this file that has its number: else
#: another could pick it before a server has taken it, or while one that had it is down. The system lets go of the locks of a process that
#: ends, however it does. They would all go if any descriptor of the file were closed here, so it is opened once, and at the import: a test
#: that counts the open files before and after would find it otherwise.
CLAIMS = os.path.join(tempfile.gettempdir(), f"raft_kv-test-ports-{os.getuid()}")
_claims = os.open(CLAIMS, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)


def _claim(port: int) -> bool:
    """Whether this process has the port, as no other that runs has."""
    try:
        fcntl.lockf(_claims, fcntl.LOCK_EX | fcntl.LOCK_NB, 1, port)
    except (BlockingIOError, PermissionError):  # either says that another has it
        return False
    return True


def free_ports(n: int) -> list[int]:
    """Ports that nothing has now, nor any other process that picks them so, each another one than those before, until all have had their turn."""
    global _next
    ports: list[int] = []
    for _ in PORTS:
        port, _next = _next, _next + 1 if _next + 1 in PORTS else PORTS[0]
        if not _claim(port):
            continue
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
        ports.append(port)
        if len(ports) == n:
            return ports
    raise AssertionError(f"not {n} free ports in {PORTS}")


async def until(cond: Any, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


async def until_moving(cond: Any, progress: Any, stall: float, timeout: float) -> None:
    """Wait for cond while progress() keeps changing: fail if it stays the same for stall seconds,
    or if cond is not met within timeout. For work whose pace is the machine's (a snapshot sent a
    piece at a time), where a fixed deadline fails on a busy machine but a stall is a real failure."""
    loop = asyncio.get_running_loop()
    start = last_change = loop.time()
    last = progress()
    while not cond():
        now = loop.time()
        p = progress()
        if p != last:
            last, last_change = p, now
        elif now - last_change > stall:
            raise AssertionError(f"no progress in {stall} s (stuck at {last!r})")
        if now - start > timeout:
            raise AssertionError(f"condition not met in {timeout} s, though still progressing")
        await asyncio.sleep(0.01)


class UntilMovingTest(unittest.IsolatedAsyncioTestCase):
    async def test_it_returns_when_the_condition_holds_and_waits_past_the_stall_while_moving(self) -> None:
        loop = asyncio.get_running_loop()
        start = loop.time()
        await until_moving(lambda: True, lambda: 0, stall=0.0, timeout=0.0)  # met at once: no wait
        ticks = [0]

        async def tick() -> None:
            while True:
                ticks[0] += 1
                await asyncio.sleep(0.02)

        t = asyncio.ensure_future(tick())
        try:
            await until_moving(lambda: loop.time() - start > 0.3, lambda: ticks[0], stall=0.1, timeout=5.0)
        finally:
            t.cancel()
        self.assertGreater(loop.time() - start, 0.3)  # three stall windows, all moving

    async def test_it_fails_when_progress_stops(self) -> None:
        loop = asyncio.get_running_loop()
        start = loop.time()
        with self.assertRaisesRegex(AssertionError, r"no progress in 0.1 s \(stuck at 7\)"):
            await until_moving(lambda: False, lambda: 7, stall=0.1, timeout=5.0)
        self.assertLess(loop.time() - start, 1.0)

    async def test_it_fails_one_stall_window_after_progress_stops(self) -> None:
        loop = asyncio.get_running_loop()
        start = loop.time()
        n = [0]

        def moving_then_stuck() -> int:
            if loop.time() - start < 0.3:
                n[0] += 1
            return n[0]

        with self.assertRaisesRegex(AssertionError, "no progress in 0.2 s"):
            await asyncio.wait_for(until_moving(lambda: False, moving_then_stuck, stall=0.2, timeout=5.0), 3.0)
        # Not before 0.3 s, while every look still finds it moving (the last change seen may be a
        # look before 0.3 s, so the failure can come a little before 0.5 s).
        self.assertGreater(loop.time() - start, 0.3)
        self.assertLess(loop.time() - start, 1.5)

    async def test_it_fails_at_the_timeout_even_while_progressing(self) -> None:
        loop = asyncio.get_running_loop()
        start = loop.time()
        n = [0]

        def moving() -> int:
            n[0] += 1
            return n[0]

        with self.assertRaisesRegex(AssertionError, "not met in 0.2 s, though still progressing"):
            # Bounded from outside, so that without its own timeout it fails rather than hangs.
            await asyncio.wait_for(until_moving(lambda: False, moving, stall=0.1, timeout=0.2), 2.0)
        self.assertGreater(loop.time() - start, 0.2)
        self.assertLess(loop.time() - start, 0.6)


def msg(n: int, frm: int) -> dict[str, Any]:
    """A well-formed message (raft_kv.wire), numbered by its term."""
    return {"type": "TimeoutNow", "term": n, "leaderId": frm}


def ask(n: int, frm: int) -> dict[str, Any]:
    """A message a Raft peer answers (a vote request), numbered by its term: it starts the silence
    clock, where msg's TimeoutNow does not."""
    return {"type": "RequestVote", "term": n, "candidateId": frm, "lastLogIndex": 0, "lastLogTerm": 0}


def reader_of(data: bytes) -> asyncio.StreamReader:
    r = asyncio.StreamReader()
    r.feed_data(data)
    r.feed_eof()
    return r


class DropProxy:
    """Forwards connections to `upstream`. drop_existing() makes every connection open now discard
    what it is sent, kept open, as a path that drops packets would: neither side is told. A close
    from upstream still reaches the dialer (the way back works); later connections pass."""

    def __init__(self, upstream: tuple[str, int]) -> None:
        self.upstream = upstream
        self.dropping: set[int] = set()
        self.conns: list[int] = []
        self.server: Any = None

    async def start(self, port: int) -> None:
        self.server = await asyncio.start_server(self.accept, "127.0.0.1", port)

    def drop_existing(self) -> None:
        self.dropping.update(self.conns)

    async def accept(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        try:
            ur, uw = await asyncio.open_connection(*self.upstream)
        except OSError:
            w.close()
            return
        me = len(self.conns)
        self.conns.append(me)

        async def back() -> None:  # upstream's close, passed on
            try:
                await ur.read()
            except OSError:
                pass
            w.close()

        b = asyncio.ensure_future(back())
        try:
            while data := await r.read(65536):
                if me not in self.dropping and not uw.is_closing():
                    uw.write(data)
        except OSError:
            pass
        finally:
            b.cancel()
            uw.close()
            w.close()

    def close(self) -> None:
        self.server.close()


class PortsTest(unittest.TestCase):
    def from_(self, port: int) -> None:
        """Has free_ports look from this one on, in this test."""
        p = mock.patch(f"{__name__}._next", port)
        p.start()
        self.addCleanup(p.stop)

    def taken(self) -> int:
        """A port among those it looks at that something listens on."""
        port = free_ports(1)[0]
        s = socket.create_server(("127.0.0.1", port))
        self.addCleanup(s.close)
        return port

    def test_the_system_gives_none_of_them_to_anyone(self) -> None:
        with contextlib.ExitStack() as held:
            given = [held.enter_context(socket.create_server(("127.0.0.1", 0))).getsockname()[1] for _ in range(100)]
        self.assertFalse(set(given) & set(PORTS))
        if sys.platform == "linux":  # which says where it begins, and gives them out at random
            with open("/proc/sys/net/ipv4/ip_local_port_range", encoding="ascii") as f:
                self.assertLess(PORTS[-1], int(f.read().split()[0]))
        self.assertTrue(set(free_ports(5)) <= set(PORTS))

    def test_no_port_comes_twice(self) -> None:
        ports = [p for _ in range(100) for p in free_ports(3)]
        self.assertEqual(len(set(ports)), 300)

    def test_one_that_is_taken_is_passed_over(self) -> None:
        port = self.taken()
        self.from_(port)
        self.assertNotEqual(free_ports(1)[0], port)

    def other(self, code: str) -> "subprocess.Popen[str]":
        """Another process that picks ports, with those that this one looks at next before it; it says which it has, and waits for a line."""
        p = subprocess.Popen([sys.executable, "-c", f"import os, tests.test_transport as t\nt._next = {_next}\n{code}\nprint(got, flush=True)\ninput()"],
                             cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.addCleanup(p.communicate)
        self.addCleanup(p.kill)
        return p

    def some(self, n: int) -> range:
        """So many ports in a row that nothing has, and that no other suite looks at, as they are this process's; free_ports looks at them alone."""
        while True:
            first = free_ports(1)[0]
            ports = range(first, first + n)
            if ports[-1] in PORTS and free_ports(n - 1) == list(ports[1:]):
                break
        p = mock.patch(f"{__name__}.PORTS", ports)
        p.start()
        self.addCleanup(p.stop)
        self.from_(first)
        return ports

    def test_a_lock_that_fails_otherwise_is_no_port_that_is_taken(self) -> None:
        with mock.patch("fcntl.lockf", side_effect=OSError(errno.ENOLCK, "no locks")), self.assertRaisesRegex(OSError, "no locks"):
            free_ports(1)

    def test_one_that_another_process_picked_is_passed_over_until_that_ends(self) -> None:
        first = free_ports(1)[0]
        p = self.other("got = t.free_ports(30)\nt.free_ports(3)")  # it listens on none of them, and goes on
        assert p.stdout is not None
        got = json.loads(p.stdout.readline())
        self.assertEqual(len(got), 30)
        self.assertTrue(first < got[0] or got[-1] < first)
        self.from_(got[0])
        mine = free_ports(30)
        self.assertFalse(set(mine) & set(got))
        p.kill()  # with no time to let go of anything
        p.wait()
        self.assertTrue(any(_claim(port) for port in got))  # another suite may be quicker, but not for all

    def test_what_a_process_picked_stays_its_own_when_its_server_and_those_it_started_end(self) -> None:
        port = self.taken()
        self.doCleanups()  # the listener
        subprocess.run([sys.executable, "-c", "pass"], check=True)
        pid = os.fork()
        if not pid:  # it has the file open too, and closes it
            os._exit(0)
        os.waitpid(pid, 0)
        p = self.other(f"t._next = {port}\ngot = t.free_ports(1)")
        assert p.stdout is not None
        self.assertNotEqual(json.loads(p.stdout.readline()), [port])

    def test_after_the_last_comes_the_first(self) -> None:
        ports = self.some(5)
        self.from_(ports[-1])
        self.assertEqual(free_ports(3), [ports[-1], ports[0], ports[1]])

    def test_it_ends_if_there_are_not_so_many(self) -> None:
        ports = self.some(5)
        with self.assertRaisesRegex(AssertionError, "not 6 free ports"):
            free_ports(6)
        self.assertEqual(free_ports(5), list(ports))  # the last that it looks at will do

    def test_processes_side_by_side_begin_apart(self) -> None:
        starts = sorted(_start(pid) for pid in range(70000, 70200))
        self.assertGreaterEqual(min(b - a for a, b in zip(starts, starts[1:])), 99)
        self.assertTrue(set(starts) <= set(PORTS))
        self.assertEqual(len({_start(pid) for pid in range(len(PORTS))}), len(PORTS))

    def test_a_process_begins_where_its_pid_says(self) -> None:
        for _ in range(2):
            out = subprocess.run([sys.executable, "-c", "import os, tests.test_transport as t; print(t._next == t._start(os.getpid()), t._next)"],
                                 cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))), capture_output=True, text=True, timeout=60)
            self.assertRegex(out.stdout, r"^True \d+$", out.stderr)


class FrameTest(unittest.IsolatedAsyncioTestCase):
    async def test_frames_round_trip_and_bad_frames_raise(self) -> None:
        msgs = [{"type": "AppendEntries", "entries": [{"term": 1, "command": {"k": "é", "n": 2**53}}]}, [1.5, None, True]]
        r = reader_of(b"".join(encode(m) for m in msgs))
        self.assertEqual(await read_frame(r, 1 << 20), msgs[0])
        self.assertEqual(await read_frame(r, 1 << 20), msgs[1])
        self.assertIsNone(await read_frame(r, 1 << 20))
        whole = encode({"a": 1})
        for bad in (whole[:2], whole[:-1], b"\0\0\0\0", encode({"a": "x" * 100}), b"\0\0\0\x03abc"):
            with self.assertRaises(ValueError, msg=bad):
                await read_frame(reader_of(bad), 64)
        with self.assertRaises(ValueError):
            encode({"x": float("inf")})


class DeepFrameTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_frame_nested_too_deeply_to_parse_is_a_bad_frame(self) -> None:
        r = asyncio.StreamReader()
        r.feed_data(encode([]))
        # Raised, not provoked: how deep json reads differs between versions.
        with mock.patch("json.loads", side_effect=RecursionError), self.assertRaisesRegex(ValueError, "^a frame nested too deeply to parse$"):
            await read_frame(r, 100)


class SnapshotResendTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_same_piece_goes_whole_once_per_interval_and_anything_new_at_once(self) -> None:
        addrs = {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", 1)}
        t = Transport(1, addrs, lambda f, m: None, snapshot_resend=1.0)
        q = t._peers[2].queue

        def snap(term: int, index: int, rnd: int, offset: int = 0) -> dict[str, Any]:
            return {
                "type": "InstallSnapshot", "term": term, "leaderId": 1, "lastIncludedIndex": index, "lastIncludedTerm": 1,
                "config": [1, 2], "offset": offset, "data": "x", "done": True, "round": rnd,
            }

        def sent() -> list[tuple[int, int, int, str, bool]]:
            out = []
            while q:
                m = json.loads(t._peers[2].pop()[4:])
                out.append((m["term"], m["lastIncludedIndex"], m["offset"], m["data"], m["done"]))
            return out

        for rnd in range(5):
            t.send(2, snap(1, 10, rnd))  # every heartbeat: the piece once, then without its text
        self.assertEqual(sent(), [(1, 10, 0, "x", True)] + [(1, 10, 0, "", False)] * 4)
        self.assertEqual(t.snapshots_suppressed, 4)
        t.send(2, snap(1, 10, 5, offset=1))  # the next piece
        t.send(2, snap(1, 20, 9))  # a newer snapshot
        t.send(2, snap(2, 20, 9))  # a new term
        self.assertEqual(sent(), [(1, 10, 1, "x", True), (1, 20, 0, "x", True), (2, 20, 0, "x", True)])
        for rnd in range(10, 13):  # 0.1, 0.2 and 0.3 s later: without the text
            await asyncio.sleep(0.1)
            t.send(2, snap(2, 20, rnd))
        await asyncio.sleep(0.75)
        t.send(2, snap(2, 20, 13))  # past the interval: whole, the repeats meanwhile not counting
        self.assertEqual(sent(), [(2, 20, 0, "", False)] * 3 + [(2, 20, 0, "x", True)])
        t._peers[2].connects += 1
        t.send(2, snap(2, 20, 15))  # a new connection: the last copy may have died with the old one
        self.assertEqual(sent(), [(2, 20, 0, "x", True)])


class TransportTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        p1, p2 = free_ports(2)
        self.addrs = {1: ("127.0.0.1", p1), 2: ("127.0.0.1", p2)}
        self.got: dict[int, list[tuple[int, Any]]] = {1: [], 2: []}
        self.errors: list[str] = []
        self.t = {i: self.make(i) for i in (1, 2)}
        for t in self.t.values():
            await t.start()

    async def asyncTearDown(self) -> None:
        for t in self.t.values():
            await t.stop()

    async def test_what_is_held_goes_out_once_it_may(self) -> None:
        one = self.t[1]
        await self.t[2].stop()
        hold, asked = True, 0

        def holds(peer: int) -> bool:
            nonlocal asked
            self.assertEqual(peer, 2)
            asked += 1
            if asked > 1000:
                raise AssertionError("asked without end")  # a loop that never waits would hang this test
            return hold

        one.holds = holds
        await until(lambda: not one.hears(2))
        ask = {"type": "AppendEntries", "term": 1, "leaderId": 1, "prevLogIndex": 0, "prevLogTerm": 0, "entries": [], "leaderCommit": 0, "round": 1}
        one.send(2, ask)  # one that waited while the other was down
        self.t[2] = self.make(2)
        await self.t[2].start()
        await until(lambda: one.hears(2) and one.peer(2).connected)
        one.send(2, ask)
        await asyncio.sleep(0.2)
        self.assertEqual((self.got[2], one.peer(2).unanswered), ([], None))  # nor is it silent, that was asked nothing
        self.assertLess(asked, 20)
        hold = False
        one.peer(2).wake.set()
        await until(lambda: len(self.got[2]) == 2)
        self.assertIsNotNone(one.peer(2).unanswered)

    def make(self, i: int) -> Transport:
        def deliver(frm: int, m: Any) -> None:
            self.got[i].append((frm, m))

        return Transport(i, self.addrs, deliver, on_error=self.errors.append, backoff_max=0.05)

    async def test_messages_arrive_in_order_from_the_right_sender(self) -> None:
        for n in range(500):
            self.t[1].send(2, msg(n, 1))
            self.t[2].send(1, msg(n, 2))
        await until(lambda: len(self.got[1]) == 500 and len(self.got[2]) == 500)
        self.assertEqual(self.got[2], [(1, msg(n, 1)) for n in range(500)])
        self.assertEqual(self.got[1], [(2, msg(n, 2)) for n in range(500)])
        with self.assertRaises(ValueError):
            self.t[1].send(3, msg(0, 1))

    async def test_a_restarted_peer_is_reconnected_and_a_bounded_queue_drops_the_oldest(self) -> None:
        self.t[1].send(2, msg(0, 1))
        await until(lambda: len(self.got[2]) == 1)
        await self.t[2].stop()
        self.t[1].queue_limit = 10
        for n in range(1, 40):
            self.t[1].send(2, msg(n, 1))
            await asyncio.sleep(0.002)
        self.t[2] = self.make(2)
        await self.t[2].start()
        await until(lambda: any(m["term"] == 39 for _, m in self.got[2]))
        got = [m["term"] for _, m in self.got[2]]
        self.assertEqual(got, sorted(got))  # in order, with gaps where messages were lost
        self.assertLessEqual(len(got), 1 + 10 + 2)  # what the queue held, and at most a write or two to a dead socket
        self.assertGreater(self.t[1].dropped, 0)

    async def test_a_peer_that_restarted_while_this_one_was_idle_gets_every_message(self) -> None:
        # The dialer watches its connection for the peer's close: a peer that went away and came
        # back while nothing was sent is dialed again before the next write, so nothing is lost.
        # Without the watch the five went into the old connection and none arrived (5 of 5 runs).
        self.t[1].send(2, msg(0, 1))
        await until(lambda: len(self.got[2]) == 1)
        await self.t[2].stop()
        self.t[2] = self.make(2)
        await self.t[2].start()
        await asyncio.sleep(0.3)  # nothing is sent meanwhile
        for n in range(1, 6):
            self.t[1].send(2, msg(n, 1))
        await until(lambda: len(self.got[2]) == 6)
        self.assertEqual([m["term"] for _, m in self.got[2]], list(range(6)))

    async def test_peers_that_did_not_restart_dial_each_other_once(self) -> None:
        # A hello with a boot number this server has not heard from that peer before means it
        # restarted, and the connection to it is dialed again. Hellos from the same boot, as when
        # both start, must not: each redial would bring the other's hello, and so on.
        self.t[1].send(2, msg(0, 1))
        self.t[2].send(1, msg(0, 2))
        await until(lambda: len(self.got[1]) == 1 and len(self.got[2]) == 1)
        await asyncio.sleep(0.5)
        self.assertEqual((self.t[1]._peers[2].connects, self.t[2]._peers[1].connects), (1, 1))

    async def test_a_peer_restarted_behind_a_connection_that_never_closed_gets_every_message(self) -> None:
        # A machine that loses power closes nothing: here a proxy in front of server 2 never
        # closes server 1's connection, and discards what comes on it once 2 is gone. Server 2
        # restarts and dials 1 with a new boot number, so 1 drops its connection and dials again.
        # Without that the five went into the old connection and none arrived.
        p1, pp, p2a, p2b = free_ports(4)
        upstream = [("127.0.0.1", p2a)]

        async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            try:
                _, uw = await asyncio.open_connection(*upstream[0])
            except OSError:
                w.close()
                return
            try:
                while data := await r.read(65536):
                    if not uw.is_closing():
                        uw.write(data)
            except OSError:
                pass

        proxy = await asyncio.start_server(accept, "127.0.0.1", pp)
        got: list[int] = []
        t1 = Transport(1, {1: ("127.0.0.1", p1), 2: ("127.0.0.1", pp)}, lambda f, m: None, backoff_max=0.05)
        t2 = Transport(2, {1: ("127.0.0.1", p1), 2: ("127.0.0.1", p2a)}, lambda f, m: got.append(m["term"]),
                       backoff_max=0.05)
        await t1.start()
        await t2.start()
        try:
            t1.send(2, msg(0, 1))
            await until(lambda: got == [0])
            await t2.stop()
            upstream[0] = ("127.0.0.1", p2b)
            t2 = Transport(2, {1: ("127.0.0.1", p1), 2: ("127.0.0.1", p2b)}, lambda f, m: got.append(m["term"]),
                           backoff_max=0.05)
            await t2.start()
            # 1 redials as soon as it hears 2's hello, while it has nothing to send
            await until(lambda: t1._peers[2].connects == 2, timeout=1)
            for n in range(1, 6):
                t1.send(2, msg(n, 1))
            await until(lambda: len(got) == 6, timeout=2)
            self.assertEqual(got, list(range(6)))
        finally:
            await t1.stop()
            await t2.stop()
            proxy.close()

    async def test_a_redial_cuts_off_a_write_that_cannot_drain(self) -> None:
        # A dead host acknowledges nothing, so once the socket's buffer is full a write waits for
        # TCP to give up. A redial must not wait with it. Here the listener never reads.
        held: list[asyncio.StreamWriter] = []

        async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            held.append(w)

        port = free_ports(1)[0]
        server = await asyncio.start_server(accept, "127.0.0.1", port)
        t = Transport(1, {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", port)}, lambda f, m: None,
                      backoff_max=0.05)
        await t.start()
        try:
            p = t._peers[2]
            big = {"type": "TimeoutNow", "term": 1, "leaderId": 1, "pad": "x" * 100_000}
            for _ in range(400):
                p.push(encode(big))
            await until(lambda: p.draining is not None)
            await asyncio.sleep(0.1)
            self.assertIsNotNone(p.draining)  # stuck: 40 MB, and nothing reads
            p.redial()
            await until(lambda: p.connects == 2, timeout=1)
        finally:
            await t.stop()
            for w in held:
                w.close()
            server.close()

    async def test_connections_left_by_a_peer_before_it_restarted_are_closed(self) -> None:
        # A machine that loses power never closes its connections, so the listener's would wait on
        # them for good. A hello with a new boot number closes those that came with another; those
        # with the same number, and any without one, are left alone.
        # Its own transport: peer 2 is only these hand-made connections, and dials nowhere.
        port = free_ports(1)[0]
        got: list[Any] = []
        errors: list[str] = []
        t = Transport(1, {1: ("127.0.0.1", port), 2: ("127.0.0.1", 1)}, lambda f, m: got.append(m),
                      on_error=errors.append)
        await t.start()
        conns: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []

        async def connect(hello: dict[str, Any]) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
            r, w = await asyncio.open_connection("127.0.0.1", port)
            w.write(encode(hello) + encode(msg(len(conns), 2)))
            conns.append((r, w))
            await until(lambda: len(got) == len(conns))
            return r, w

        async def closed(r: asyncio.StreamReader) -> bool:
            try:
                async with asyncio.timeout(0.3):
                    return await r.read(1) == b""
            except TimeoutError:
                return False
            except OSError:
                return True

        try:
            old, _ = await connect({"raft": 1, "from": 2, "boot": 111})
            plain, _ = await connect({"raft": 1, "from": 2})
            self.assertFalse(await closed(old))  # a hello without a number closes nothing
            new, _ = await connect({"raft": 1, "from": 2, "boot": 222})
            self.assertTrue(await closed(old))
            again, _ = await connect({"raft": 1, "from": 2, "boot": 222})
            self.assertFalse(await closed(new))
            self.assertFalse(await closed(plain))
            self.assertFalse(await closed(again))
            self.assertEqual(len(t._inbound), 3)
            self.assertEqual(len(t._inbound_from[2]), 3)  # the closed one is forgotten
            conns[-1][1].close()  # and so is one its peer closes
            await until(lambda: len(t._inbound_from[2]) == 2)
            self.assertEqual(errors, ["closed a connection from 2 left from before it restarted"])
        finally:
            for _, w in conns:
                w.close()
            await t.stop()

    async def silent_path(self, cut_to_2: bool, healthy: bool = False) -> None:
        # Server 2 answers everything 1 sends, as a Raft peer does. A proxy on one direction's path
        # then drops what the open connection carries without closing it, and a new connection
        # gets through, as when a path that dropped packets comes back while TCP is still waiting
        # out its retransmission backoff. Server 1 sends every 50 ms throughout.
        p1, p2, pp = free_ports(3)
        proxy = DropProxy(("127.0.0.1", p2 if cut_to_2 else p1))
        await proxy.start(pp)
        got1: list[int] = []
        got2: list[int] = []
        t1: Transport
        t2: Transport

        def at2(f: int, m: Any) -> None:
            got2.append(m["term"])
            t2.send(1, {"type": "RequestVoteReply", "term": m["term"], "voteGranted": True})

        to2 = ("127.0.0.1", pp if cut_to_2 else p2)
        to1 = ("127.0.0.1", p1 if cut_to_2 else pp)
        t1 = Transport(1, {1: ("127.0.0.1", p1), 2: to2}, lambda f, m: got1.append(m["term"]), backoff_max=0.05)
        # With 1's path to 2 cut, 2's own watch would also notice (it answered, then heard
        # nothing) and close 1's connection, which reaches 1: off here, so 1's redial is tested.
        t2 = Transport(2, {1: to1, 2: ("127.0.0.1", p2)}, at2, backoff_max=0.05,
                       silence=None if cut_to_2 and not healthy else 1.0)
        await t1.start()
        await t2.start()
        try:
            t1.send(2, ask(0, 1))
            await until(lambda: got1 == [0])
            if healthy:
                for n in range(1, 50):  # 2.5 s, longer than `silence`, with answers throughout
                    t1.send(2, ask(n, 1))
                    await asyncio.sleep(0.05)
                await until(lambda: got1[-1] == 49)
                self.assertEqual((t1.silences, t2.silences, t1._peers[2].connects), (0, 0, 1))
                return
            proxy.drop_existing()
            n = 0
            loop = asyncio.get_running_loop()
            end = loop.time() + 3
            while loop.time() < end and not (got1 and got1[-1] > 1 and got1[-1] >= n - 5):
                n += 1
                t1.send(2, ask(n, 1))
                await asyncio.sleep(0.05)
            self.assertGreater(got1[-1], 1, f"answers after the cut: {got1[1:]}")
            self.assertGreaterEqual(t1.silences, 1)
        finally:
            await t1.stop()
            await t2.stop()
            proxy.close()

    async def test_a_peer_that_answers_is_not_dialed_again(self) -> None:
        await self.silent_path(cut_to_2=True, healthy=True)

    async def test_a_peer_that_answered_or_went_away_is_not_reported_silent(self) -> None:
        # 2 answers vote requests only. After one, 1 sends it only replies, which nothing answers.
        # Then 2 stops just after a request it never answered, and 1 goes on sending to it.
        p1, p2 = free_ports(2)
        got1: list[int] = []
        t2: Transport

        def at2(f: int, m: Any) -> None:
            if m["type"] == "RequestVote" and m["term"] == 0:
                t2.send(1, {"type": "RequestVoteReply", "term": 0, "voteGranted": True})

        t1 = Transport(1, {1: ("127.0.0.1", p1), 2: ("127.0.0.1", p2)}, lambda f, m: got1.append(m["term"]),
                       backoff_max=0.05)
        t2 = Transport(2, {1: ("127.0.0.1", p1), 2: ("127.0.0.1", p2)}, at2, backoff_max=0.05)
        await t1.start()
        await t2.start()
        try:
            t1.send(2, ask(0, 1))
            await until(lambda: got1 == [0])
            for n in range(1, 30):  # 1.5 s of replies
                t1.send(2, {"type": "RequestVoteReply", "term": n, "voteGranted": False})
                await asyncio.sleep(0.05)
            self.assertEqual(t1.silences, 0)
            t1.send(2, ask(1, 1))  # not answered
            await asyncio.sleep(0.1)
            await t2.stop()
            for n in range(2, 30):  # 1.4 s: refused throughout
                t1.send(2, ask(n, 1))
                await asyncio.sleep(0.05)
            self.assertEqual(t1.silences, 0)
        finally:
            await t1.stop()
            await t2.stop()

    async def test_a_peer_that_never_answers_is_dialed_again_once_a_silence(self) -> None:
        # Cut off for good: each redial gets a connection that drops everything again. It is
        # dialed once each `silence` (1 s), not on every check of the watch (each 0.25 s).
        async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            while await r.read(65536):
                pass
            w.close()

        port = free_ports(1)[0]
        server = await asyncio.start_server(accept, "127.0.0.1", port)
        t = Transport(1, {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", port)}, lambda f, m: None,
                      backoff_max=0.05)
        await t.start()
        began = asyncio.get_running_loop().time()
        try:
            for n in range(50):  # 2.5 s, or longer where the processor is busy
                t.send(2, ask(n, 1))
                await asyncio.sleep(0.05)
            silences, passed = t.silences, asyncio.get_running_loop().time() - began
            self.assertGreaterEqual(silences, 1)
            self.assertLessEqual(silences, passed)  # one for each `silence` of 1 s that passed
            await until(lambda: t._peers[2].connects == t.silences + 1)
        finally:
            await t.stop()
            server.close()
        assert t._watcher is not None
        self.assertTrue(t._watcher.done())  # stop() ends the watch

    async def test_what_nothing_answers_and_a_peer_that_is_down_start_no_silence(self) -> None:
        # Replies and TimeoutNow are answered by nothing: a follower's last reply to a leader that
        # stepped down must not look like a dead path (the review saw one after every leadership
        # transfer while every write counted). And a peer that refuses connections is never
        # written to, so it is not reported silent either, however much waits for it.
        async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            while await r.read(65536):
                pass
            w.close()

        port = free_ports(1)[0]
        server = await asyncio.start_server(accept, "127.0.0.1", port)
        down = free_ports(1)[0]
        t = Transport(1, {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", port), 3: ("127.0.0.1", down)},
                      lambda f, m: None, backoff_max=0.05)
        await t.start()
        try:
            for n in range(30):  # 1.5 s
                t.send(2, {"type": "AppendEntriesReply", "term": n, "success": True, "matchIndex": n, "round": 0})
                t.send(2, msg(n, 1))
                t.send(3, ask(n, 1))
                await asyncio.sleep(0.05)
            self.assertEqual(t.silences, 0)
            self.assertEqual(t._peers[3].connects, 0)
        finally:
            await t.stop()
            server.close()

    async def test_a_peer_that_is_down_between_slow_redials_is_not_silent(self) -> None:
        # The clock starts when a request is written, and a peer refusing connections is never
        # written to. With requests queued for it and the redials up to backoff_max (1 s by
        # default) apart, a clock started when a request is queued outlived a 0.3 s silence; at
        # backoff_max 0.05 s each failed connect reset it first, and nothing caught that mutant.
        down = free_ports(1)[0]
        t = Transport(1, {1: ("127.0.0.1", free_ports(1)[0]), 3: ("127.0.0.1", down)},
                      lambda f, m: None, silence=0.3)
        await t.start()
        try:
            for n in range(40):  # 2 s: the redials are 0.64 s and then 1 s apart
                t.send(3, ask(n, 1))
                await asyncio.sleep(0.05)
            self.assertEqual(t.silences, 0)
            self.assertEqual(t._peers[3].connects, 0)
        finally:
            await t.stop()

    async def test_a_peer_cut_off_by_a_silent_path_is_dialed_again(self) -> None:
        await self.silent_path(cut_to_2=True)

    async def test_a_peer_whose_way_back_went_silent_is_told_to_dial_again(self) -> None:
        # Here 1's messages arrive and 2's answers do not: 1 closes 2's connections to it, which
        # 2's dialer sees, so it dials again.
        await self.silent_path(cut_to_2=False)

    async def test_a_listener_that_closes_at_once_is_dialed_ever_less_often(self) -> None:
        # Its close wakes the dialer, so a listener that accepts and closes would be dialed in a
        # tight loop if every connect reset the backoff (83 and 89 connects in 2 s in two runs,
        # against 1 before the dialer watched for closes). Now the wait grows: 20, 40, 80 ms ...
        # then backoff_max.
        connects = 0

        async def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            nonlocal connects
            connects += 1
            w.close()

        port = free_ports(1)[0]
        server = await asyncio.start_server(accept, "127.0.0.1", port)
        t = Transport(1, {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", port)}, lambda f, m: None,
                      backoff_max=0.32)
        await t.start()
        try:
            await asyncio.sleep(2.0)
        finally:
            await t.stop()
            server.close()
            await server.wait_closed()
        self.assertGreaterEqual(connects, 4)  # it keeps trying
        self.assertLessEqual(connects, 12)  # 0.02 + ... + 0.32, then a dial every 0.32 s: about 9

    async def test_a_server_must_have_its_own_address(self) -> None:
        with self.assertRaisesRegex(ValueError, "no address for this server, 3"):
            Transport(3, self.addrs, lambda f, m: None)

    async def test_a_connection_whose_handler_runs_after_stop_is_closed_unread(self) -> None:
        # stop() cannot cancel a handler task that has not run yet; when it runs it closes at once.
        t = self.t[1]
        await t.stop()

        class Writer:
            closed = False

            def close(self) -> None:
                self.closed = True

        w = Writer()
        reader = asyncio.StreamReader()
        reader.feed_data(b"anything at all")
        reader.feed_eof()
        await t._accept(reader, w)  # type: ignore[arg-type]
        self.assertTrue(w.closed)
        self.assertEqual(t._inbound, set())
        self.assertEqual(await reader.read(), b"anything at all")  # nothing was read from it
        self.t[1] = self.make(1)  # tearDown stops a fresh one
        await self.t[1].start()

    async def test_a_bad_hello_or_message_closes_the_connection(self) -> None:
        for hello, then in (
            ({"raft": 1, "from": 7}, None),  # not a peer
            ({"raft": 2, "from": 1}, None),  # another version
            ({"raft": True, "from": 1}, None),  # versions that are not numbers, though equal to one
            ({"raft": 1.0, "from": 1}, None),
            ({"raft": "1", "from": 1}, None),
            ({"from": 1}, None),
            ({"raft": 1, "from": "1"}, None),
            ({"raft": 1, "from": 1, "dir": 7}, None),  # a directory id that is not a string
            ({"raft": 1, "from": 1, "dir": None}, None),
            ({"raft": 1, "from": 1, "cluster": 7}, None),  # a cluster's name that is not a string
            ({"raft": 1, "from": 1, "cluster": None}, None),
            ({"raft": 1, "from": 1, "voters": None}, None),  # voters that are not a list of naturals
            ({"raft": 1, "from": 1, "voters": "1,2"}, None),
            ({"raft": 1, "from": 1, "voters": {"1": 2}}, None),
            ({"raft": 1, "from": 1, "voters": [1, "2"]}, None),
            ({"raft": 1, "from": 1, "voters": [1, -2]}, None),
            ({"raft": 1, "from": 1, "voters": [1, True]}, None),
            ({"raft": 1, "from": 1, "voters": [1, 2.0]}, None),
            ({"raft": 1, "from": 1, "voters": [[1]]}, None),
            ({"raft": 1, "from": 1, "voters": [1, 2]}, ["not", "a", "message"]),  # good voters, then a bad message
            ({"raft": 1, "from": 1}, ["not", "a", "message"]),
        ):
            r, w = await asyncio.open_connection(*self.addrs[2])
            w.write(encode(hello) + (encode(then) if then is not None else b""))
            w.write_eof()
            async with asyncio.timeout(5):
                got = await r.read()  # the listener hung up; a server it says why first (test_refused)
            self.assertEqual(b'"refused"' in got, then is None and type(hello.get("from")) is int, hello)
            w.close()
        self.assertEqual(self.got[2], [])
        self.assertEqual(len(self.errors), 21)
        self.assertEqual(self.t[2].rejected, 19)  # the bad hellos; the two bad messages are not refusals

    async def fresh(self, identity: dict[int, Any], check: dict[int, Any], voters: Optional[dict[int, Any]] = None) -> None:
        """Both transports made again with these identities, voters and check_peer, set before start."""
        for t in self.t.values():
            await t.stop()
        self.got = {1: [], 2: []}
        self.t = {i: self.make(i) for i in (1, 2)}
        for i, t in self.t.items():
            t.identity = identity.get(i)
            t.voters = (voters or {}).get(i)
            t.check_peer = check.get(i)
            await t.start()

    async def test_the_hello_carries_the_directory_id_and_voters_only_when_there_are_some(self) -> None:
        for identity, voters, want in (("a" * 32, None, {"dir": "a" * 32}), (None, None, {}),
                                       (None, [0, 1, 2], {"voters": [0, 1, 2]}), ("b" * 32, [], {"dir": "b" * 32, "voters": []})):
            with self.subTest(identity=identity, voters=voters):
                await self.t[2].stop()
                hellos: list[Any] = []

                async def listen(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
                    hellos.append(await read_frame(r, 1024))
                    w.close()

                server = await asyncio.start_server(listen, *self.addrs[2])
                self.t[1].identity = identity
                self.t[1].voters = voters
                self.t[1].send(2, msg(0, 1))
                await until(lambda: hellos)
                server.close()
                await server.wait_closed()
                self.assertEqual(hellos[0], {"raft": 1, "from": 1, "boot": self.t[1].boot, **want})
                self.t[2] = self.make(2)
                await self.t[2].start()

    async def test_a_hello_past_the_old_limit_is_taken_and_one_past_hello_max_is_not(self) -> None:
        many = list(range(10_000, 10_400))  # 400 voters: about 2,800 bytes, past the 1,024 servers took before
        self.assertGreater(len(encode({"raft": 1, "from": 1, "voters": many})), 1024)
        await self.fresh({}, {}, {1: many})
        self.t[1].send(2, msg(0, 1))
        await until(lambda: self.got[2] == [(1, msg(0, 1))])
        self.assertEqual(self.t[2].rejected, 0)
        huge = list(range(10**12, 10**12 + 5000))  # past HELLO_MAX
        frame = encode({"raft": 1, "from": 1, "voters": huge})
        self.assertGreater(len(frame), transport.HELLO_MAX)
        r, w = await asyncio.open_connection(*self.addrs[2])
        w.write(frame)
        await w.drain()
        async with asyncio.timeout(5):
            try:
                self.assertEqual(await r.read(), b"")  # the listener hung up
            except ConnectionError:
                pass  # so it did, with some of the frame unread: a reset
        w.close()
        said = f"bytes (limit {transport.HELLO_MAX})"
        await until(lambda: any(e.startswith("inbound connection: frame of ") and e.endswith(said) for e in self.errors))
        self.assertEqual(self.got[2], [(1, msg(0, 1))])

    async def test_the_hello_carries_the_cluster_only_when_there_is_one(self) -> None:
        for name in (None, "orders"):
            seen: list[Any] = []

            async def check(frm: int, hello: Any) -> Any:
                seen.append(hello)
                return None

            await self.fresh({}, {2: check})
            self.t[1].cluster = name
            self.t[1]._peers[2].redial()
            self.t[1].send(2, msg(0, 1))
            await until(lambda: any(h.get("cluster") == name for h in seen))
            self.assertEqual(seen[-1], {"raft": 1, "from": 1, "boot": self.t[1].boot, **({} if name is None else {"cluster": name})})

    async def test_check_peer_is_awaited_before_any_message_and_can_refuse(self) -> None:
        seen: list[tuple[int, Any]] = []
        gate = asyncio.Event()

        async def held(frm: int, hello: Any) -> Any:
            seen.append((frm, hello))
            await gate.wait()
            return None

        await self.fresh({1: "a" * 32}, {2: held}, {1: [0, 1, 2]})  # 0 is a node id like any other
        self.t[1].send(2, msg(0, 1))
        await until(lambda: seen)
        self.assertEqual(seen[0], (1, {"raft": 1, "from": 1, "boot": self.t[1].boot, "dir": "a" * 32, "voters": [0, 1, 2]}))
        await asyncio.sleep(0.2)
        self.assertEqual(self.got[2], [])  # nothing taken while the check is open
        gate.set()
        await until(lambda: self.got[2] == [(1, msg(0, 1))])

        # A reason refuses the connection, every time the peer dials again; nothing is taken.
        async def refuse(frm: int, hello: Any) -> Any:
            seen.append((frm, hello.get("dir")))
            return f"refused {frm} with {hello.get('dir')}"

        await self.fresh({}, {2: refuse})  # no identity: the hello has no "dir"
        seen.clear()
        self.t[1].send(2, msg(1, 1))
        await until(lambda: self.t[2].rejected >= 3)
        self.assertEqual(self.got[2], [])
        self.assertEqual(set(seen), {(1, None)})
        self.assertIn("refused 1 with None", self.errors)

        # A check that fails refuses the connection too, and the next dial is checked afresh.
        fails = [OSError("disk"), ValueError("not a directory id")]

        async def flaky(frm: int, hello: Any) -> Any:
            if fails:
                raise fails.pop(0)
            return None

        await self.fresh({1: "b" * 32}, {2: flaky})
        self.errors.clear()
        # What was written into a refused connection is lost with it (best effort), so send until one
        # arrives, through the connection after the two that failed.
        def sent_and_arrived() -> bool:
            self.t[1].send(2, msg(2, 1))
            return (1, msg(2, 1)) in self.got[2]

        await until(sent_and_arrived)
        self.assertEqual(self.t[2].rejected, 0)  # failures are errors, not counted as refusals
        self.assertEqual(self.errors[:2], ["inbound connection: disk", "inbound connection: not a directory id"])


if __name__ == "__main__":
    unittest.main()
