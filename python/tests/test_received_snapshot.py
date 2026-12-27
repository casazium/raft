"""A snapshot that a leader sent is read once and not encoded again (DECISIONS.md, "A snapshot received is read once")."""

import json
import os
import random
import shutil
import tempfile
import unittest
from typing import Any, Callable
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.server import Server
from raft_kv.storage import MAX_STORED_DEPTH, Storage, StorageError, encode_snapshot, received_snapshot
from raft_kv.types import Encoded, snapshot_text

from .dirs import ready
from .test_snapshot_pieces import Recorder, follower, pieces
from .test_transport import free_ports, until

PLAIN: list[Any] = [{"a": [1, 2.5, -3, None, True], "b": {"c": "x\"y\n"}}, {}, None, "x", 7, {"addresses": [{"server": 4}]}, {"origin": "o"},
                    {"sessions": [["c", 1, None, 0, "owner"]]}]
ODD: list[Any] = [{"a": "é"}, {"a": "\U0001f600"}, {"a": "\x7f"}, {"a": "\x01"}, {"a": "\\u0041"}, {"NaN": "Infinity"}]


def nested(n: int, around: Callable[[Any], Any] = lambda v: [v]) -> Any:
    v: Any = []
    for _ in range(n - 1):
        v = around(v)
    return v


class KeptTest(unittest.TestCase):
    def test_what_is_kept_is_what_encoding_the_data_would_give(self) -> None:
        for data in PLAIN + ODD:
            with self.subTest(data=data):
                e = encode_snapshot(data)
                text = snapshot_text(e)
                read, got = received_snapshot(text)
                self.assertEqual((read, got.json, got.format), (data, e.json, e.format))

    def test_text_that_can_be_written_as_it_is_is_not_encoded(self) -> None:
        with mock.patch("raft_kv.storage.encode_snapshot") as encode:
            for data in PLAIN:
                text = json.dumps(data)  # with its spaces
                self.assertEqual(received_snapshot(text)[1].json, text.encode())
            encode.assert_not_called()

    def test_what_could_not_be_written_is_refused_as_before(self) -> None:
        for text in ('{"a":NaN}', '[Infinity]', '[-Infinity]', '{"a":1e999}', "-1e999", "1" + "0" * 400 + ".0", '"\\ud800"', '"\\uD800"', '"\ud800"', json.dumps(nested(MAX_STORED_DEPTH - 2)),
                     json.dumps(nested(MAX_STORED_DEPTH - 2, lambda v: {"a": v}))):
            with self.subTest(text=text[:20]), self.assertRaisesRegex(StorageError, "a snapshot from the leader that cannot be written"):
                received_snapshot(text)
        deep = nested(MAX_STORED_DEPTH - 3)
        self.assertEqual(received_snapshot(json.dumps(deep))[1].json, encode_snapshot(deep).json)

    def test_one_larger_than_is_written_now_is_taken_as_before(self) -> None:
        with mock.patch("raft_kv.storage.SNAPSHOT_MAX", 9):  # a leader of an older version may send one
            for text in ('"xxxxxxxx"', '"\\u0009xxxxxxxx"'):
                self.assertEqual(received_snapshot(text)[1].json, json.dumps(json.loads(text)).encode())
            with self.assertRaisesRegex(ValueError, "a snapshot of 10 bytes, over the most"):
                encode_snapshot("x" * 8)

    def test_what_is_out_of_range_and_goes_unread_is_not_written(self) -> None:
        got = received_snapshot('{"a":1e999,"a":7}')
        self.assertEqual((got[0], got[1].json), ({"a": 7}, b'{"a":7}'))

    def test_what_cannot_be_read_says_so(self) -> None:
        for text in ("{", "", "[1,]", "1" * 5000):
            with self.subTest(text=text[:9]), self.assertRaises(ValueError):
                received_snapshot(text)
        with self.assertRaises((RecursionError, StorageError)):
            received_snapshot("[" * 100_000 + "]" * 100_000)

    def test_a_character_that_is_not_ascii_is_written_as_itself(self) -> None:
        for text in ('"\\u00e9"', '"é"'):
            self.assertEqual(received_snapshot(text)[1].json, '"é"'.encode())

    def test_text_to_be_sent_that_is_plain_is_sent_as_it_is(self) -> None:
        with mock.patch("raft_kv.types._NOT_PRINTABLE_ASCII") as rewrite:
            self.assertEqual(snapshot_text(encode_snapshot({"a": "b"})), '{"a":"b"}')
            rewrite.sub.assert_not_called()
        self.assertEqual([snapshot_text(encode_snapshot(x)) for x in ("\x7f", "é", "a\x7f")], ['"\\u007f"', '"\\u00e9"', '"a\\u007f"'])


class NodeTest(unittest.TestCase):
    def test_a_host_may_say_what_the_node_keeps_and_the_state_machine_has_the_data(self) -> None:
        class Keeps(Recorder):
            def __init__(self) -> None:
                super().__init__()
                self.kept: list[Any] = []

            def persist(self, record: Any) -> None:
                super().persist(record)
                self.kept += [record["snapshot"]["data"]] if "snapshot" in record else []

            def received(self, text: str) -> Any:
                self.got = json.loads(text), text
                return self.got[0], "kept"

            def restore(self, snapshot: dict[str, Any]) -> None:
                super().restore(snapshot)
                self.kept.append("restored")

        h = Keeps()
        n = follower(h)
        for m in pieces(4, 3, {"a": [1]}, 4):
            n.on_message(0, m)
        self.assertEqual(h.got, ({"a": [1]}, '{"a":[1]}'))
        kept = n.snapshot_info()
        assert kept is not None
        self.assertEqual((kept["data"], kept["lastIncludedIndex"], kept["config"]), ("kept", 4, [0, 1, 2]))
        self.assertEqual(h.kept, ["kept", "restored"])  # in that order
        self.assertEqual([e["command"] for e in n.log_entries()], ["e5"])
        self.assertEqual(h.restored, [{**kept, "data": {"a": [1]}}])
        self.assertIs(h.restored[0]["data"], h.got[0])

    def test_one_that_cannot_be_read_is_asked_for_again_and_not_kept(self) -> None:
        h = Recorder()
        h.received = mock.Mock(side_effect=ValueError)  # type: ignore[attr-defined]
        n = follower(h)
        n.on_message(0, {**pieces(4, 3, {}, 99)[0], "data": "{"})
        h.received.assert_called_once_with("{")  # type: ignore[attr-defined]
        self.assertEqual((h.last_reply()["matchIndex"], h.last_reply()["offset"], n.snapshot_info()), (0, 0, None))


class Plain:
    """A state machine that takes the data it is given for its own."""

    def __init__(self) -> None:
        self.d: dict[str, Any] = {}

    def apply(self, c: Any) -> Any:
        return None

    def snapshot(self) -> Any:
        return self.d

    def restore(self, data: Any) -> None:
        self.d = data


class ServerTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root, True)
        self.peers = {i: ("127.0.0.1", p) for i, p in zip((1, 2), free_ports(2))}
        self.dir = ready(os.path.join(self.root, "1"), 1)

    async def server(self) -> tuple[Server, Plain]:
        app = Plain()
        s = Server(1, self.peers, self.dir, app, RaftConfig(random=random.random, batch=True, election_timeout_min_ms=60_000, election_timeout_max_ms=60_001), sync_mode="fsync")
        self.addAsyncCleanup(s.stop)
        await s.start()
        return s, app

    def sent(self, app: Any, at: int = 9) -> list[dict[str, Any]]:
        data = {"app": app, "issued": 0, "now": 0, "sessions": [["c", 3, {"result": [1], "error": None}, 5]]}
        return [{**m, "leaderId": 2, "config": [1, 2]} for m in pieces(at, 1, data, 20, 1)]

    async def install(self, s: Server, app: Any, at: int = 9) -> None:
        for m in self.sent(app, at):
            s._on_message(2, m)
        await until(lambda: s.view().last_applied == at)

    async def test_one_that_arrives_is_read_once_and_the_state_is_apart_from_what_is_kept(self) -> None:
        s, app = await self.server()
        with mock.patch("raft_kv.server._json_copy") as copy, mock.patch("raft_kv.storage.encode_snapshot") as encode:
            await self.install(s, {"a": [1]})
            copy.assert_not_called()
            encode.assert_not_called()
        self.assertEqual(s._applied_term, 1)
        kept = s._node().snapshot_info()
        assert kept is not None and type(kept["data"]) is Encoded
        before = kept["data"].json
        app.d["a"].append(2)  # as the state machine may
        app.d["b"] = 1
        self.assertEqual((kept["data"].json, json.loads(before)["app"]), (before, {"a": [1]}))
        await self.install(s, {"é": 2}, 12)  # one more, which is encoded, and replaces the first
        self.assertEqual((app.d, len(s.sessions)), ({"é": 2}, 1))
        await s.stop()
        stored = Storage(self.dir, 1, "fsync")
        self.addCleanup(stored.close)
        state = stored.open()
        assert state is not None and state["snapshot"] is not None
        self.assertEqual((state["snapshot"]["lastIncludedIndex"], state["snapshot"]["data"]["app"]), (12, {"é": 2}))

    async def test_a_server_started_on_one_keeps_its_text_and_encodes_it_once(self) -> None:
        s, _ = await self.server()
        await self.install(s, {"a": [1e-07]})
        await s.stop()
        with mock.patch("raft_kv.server.encode_snapshot", side_effect=encode_snapshot) as encode, mock.patch("raft_kv.server._json_copy") as copy:
            s, app = await self.server()
            await until(lambda: app.d == {"a": [1e-07]})
            encode.assert_called_once()
            copy.assert_not_called()
        self.assertIsNone(s._started_with)
        app.d["a"].append(2)
        kept, stored = s._node().snapshot_info(), s.storage._state
        assert kept is not None and stored is not None and stored["snapshot"] is not None
        self.assertIs(kept["data"], stored["snapshot"]["data"])
        self.assertEqual(json.loads(snapshot_text(kept["data"]))["app"], {"a": [1e-07]})
        await self.install(s, {"b": 1}, 12)
        self.assertEqual(app.d, {"b": 1})

    async def test_a_server_starts_on_one_that_is_larger_than_is_written_now(self) -> None:
        s, _ = await self.server()
        await self.install(s, {"a": "x" * 50})
        await s.stop()
        with mock.patch("raft_kv.storage.SNAPSHOT_MAX", 9):
            _, app = await self.server()
            await until(lambda: app.d == {"a": "x" * 50})

    async def test_one_that_could_not_be_written_stops_the_server_with_nothing_changed(self) -> None:
        s, app = await self.server()
        m, = [{**m, "data": m["data"].replace("7", "1e999")} for m in [{**self.sent({"a": 7})[0], "data": "".join(x["data"] for x in self.sent({"a": 7})), "done": True}]]
        with self.assertLogs("raft_kv.server"):
            s._on_message(2, m)
            await until(lambda: s.failure is not None)
        self.assertEqual((app.d, s.view().last_applied, s._node().snapshot_info()), ({}, 0, None))
        self.assertIsNone(s.storage._state and s.storage._state["snapshot"])


if __name__ == "__main__":
    unittest.main()
