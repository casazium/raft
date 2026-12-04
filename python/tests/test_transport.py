"""raft.transport: frames, the hello, delivery between two transports, and reconnecting."""

import asyncio
import socket
import unittest
from typing import Any

from raft.transport import Transport, encode, read_frame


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
    """A well-formed message (raft.wire), numbered by its term."""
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
        return Transport(i, self.addrs, lambda frm, m, i=i: self.got[i].append((frm, m)), on_error=self.errors.append, backoff_max=0.05)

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
