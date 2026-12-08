"""raft_kv.transport: frames, the hello, delivery between two transports, and reconnecting."""

import asyncio
import socket
import unittest
from typing import Any

from raft_kv.transport import Transport, encode, read_frame


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


async def until(cond: Any, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


def msg(n: int, frm: int) -> dict[str, Any]:
    """A well-formed message (raft_kv.wire), numbered by its term."""
    return {"type": "TimeoutNow", "term": n, "leaderId": frm}


def reader_of(data: bytes) -> asyncio.StreamReader:
    r = asyncio.StreamReader()
    r.feed_data(data)
    r.feed_eof()
    return r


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


class SnapshotResendTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_same_piece_goes_once_per_interval_and_anything_new_at_once(self) -> None:
        addrs = {1: ("127.0.0.1", free_ports(1)[0]), 2: ("127.0.0.1", 1)}
        t = Transport(1, addrs, lambda f, m: None, snapshot_resend=0.2)
        q = t._peers[2].queue

        def snap(term: int, index: int, rnd: int, offset: int = 0) -> dict[str, Any]:
            return {
                "type": "InstallSnapshot", "term": term, "leaderId": 1, "lastIncludedIndex": index, "lastIncludedTerm": 1,
                "config": [1, 2], "offset": offset, "data": "x", "done": False, "round": rnd,
            }

        for rnd in range(5):
            t.send(2, snap(1, 10, rnd))  # every heartbeat: one copy goes
        self.assertEqual((len(q), t.snapshots_suppressed), (1, 4))
        t.send(2, snap(1, 10, 5, offset=1))  # the next piece
        t.send(2, snap(1, 20, 9))  # a newer snapshot
        t.send(2, snap(2, 20, 9))  # a new term
        self.assertEqual(len(q), 4)
        await asyncio.sleep(0.25)
        t.send(2, snap(2, 20, 10))  # the interval has passed: a lost copy is replaced
        self.assertEqual(len(q), 5)
        t._peers[2].connects += 1
        t.send(2, snap(2, 20, 11))  # a new connection: the last copy may have died with the old one
        self.assertEqual(len(q), 6)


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

    async def test_a_bad_hello_or_message_closes_the_connection(self) -> None:
        for hello, then in (
            ({"raft": 1, "from": 7}, None),  # not a peer
            ({"raft": 2, "from": 1}, None),  # another version
            ({"raft": 1, "from": "1"}, None),
            ({"raft": 1, "from": 1}, ["not", "a", "message"]),
        ):
            r, w = await asyncio.open_connection(*self.addrs[2])
            w.write(encode(hello) + (encode(then) if then is not None else b""))
            await w.drain()
            async with asyncio.timeout(5):
                self.assertEqual(await r.read(), b"")  # the listener hung up
            w.close()
        self.assertEqual(self.got[2], [])
        self.assertEqual(len(self.errors), 4)


if __name__ == "__main__":
    unittest.main()
