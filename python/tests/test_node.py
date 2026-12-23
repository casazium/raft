"""The Python API used directly, with no recording: what an application would do."""

import unittest
from typing import Any, Optional

from raft_kv import RaftConfig, RaftNode


class Host:
    """Records every call, as the TypeScript unit tests' hosts do."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.sent: list[tuple[int, dict[str, Any]]] = []
        self.records: list[dict[str, Any]] = []
        self.applied: list[tuple[int, Any]] = []
        self.ready: list[int] = []
        self.refused: list[int] = []
        self.timers: dict[str, int] = {}

    def send(self, to: int, msg: dict[str, Any]) -> None:
        self.calls.append(f"send {to} {msg['type']}")
        self.sent.append((to, msg))

    def now(self) -> float:
        return 0

    def set_timer(self, kind: str, ms: int) -> None:
        self.timers[kind] = ms

    def persist(self, record: dict[str, Any]) -> None:
        self.records.append(record)

    def sync(self) -> None:
        self.calls.append("sync")

    def apply(self, index: int, entry: Optional[dict[str, Any]]) -> None:
        assert entry is not None  # a correct node never commits past its log
        self.calls.append("apply")
        self.applied.append((index, entry["command"]))

    def apply_pause(self) -> bool:
        return False

    def snapshot(self) -> Any:
        return None

    def restore(self, snapshot: dict[str, Any]) -> None:
        pass

    def read_ready(self, token: int) -> None:
        self.ready.append(token)

    def read_refused(self, token: int) -> None:
        self.refused.append(token)


def config(**kw: Any) -> RaftConfig:
    return RaftConfig(random=lambda: 0.5, pre_vote=False, **kw)


def leader(ids: list[int], **kw: Any) -> tuple[RaftNode, Host]:
    h = Host()
    n = RaftNode(0, ids, h, config(**kw), {"currentTerm": 1, "votedFor": None, "log": [], "snapshot": None})
    n.start()
    n.on_timer("election")
    n.end_batch()
    if len(ids) > 1:
        n.on_message(1, {"type": "RequestVoteReply", "term": 2, "voteGranted": True})
    n.end_batch()
    assert n.view().role == "leader"
    h.calls.clear()
    h.sent.clear()
    return n, h


class NodeTest(unittest.TestCase):
    def test_election_timer_draws_from_random(self) -> None:
        h = Host()
        RaftNode(0, [0, 1, 2], h, config()).start()
        self.assertEqual(h.timers["election"], 150 + 75)  # 150 + floor(0.5 * 151)

    def test_single_server_commits_and_applies_a_write(self) -> None:
        n, h = leader([0])
        self.assertEqual(n.propose("x"), {"index": 2, "term": 2})
        self.assertEqual(n.view().commit_index, 2)
        self.assertEqual(h.applied[-1], (2, "x"))
        self.assertEqual(h.records[-1], {"log": {"from": 2, "entries": [{"term": 2, "command": "x"}]}})

    def test_writes_in_one_batch_go_out_in_one_append_entries_per_peer_after_one_sync(self) -> None:
        n, h = leader([0, 1, 2], batch=True)
        for c in "xyz":
            n.propose(c)
        self.assertEqual(h.calls, [])
        n.end_batch()
        self.assertEqual(h.calls, ["sync", "send 1 AppendEntries", "send 2 AppendEntries"])
        self.assertEqual([e["command"] for e in h.sent[0][1]["entries"]], ["x", "y", "z"])

    def test_a_read_waits_for_a_round_and_is_served(self) -> None:
        n, h = leader([0, 1, 2])
        self.assertTrue(n.read(7))
        rounds = [m["round"] for to, m in h.sent if to == 1 and m["type"] == "AppendEntries"]
        self.assertEqual(rounds, [1])
        n.on_message(1, {"type": "AppendEntriesReply", "term": 2, "success": True, "matchIndex": 1, "round": 1, "prevLogIndex": 0})
        self.assertEqual(h.ready, [7])

    def test_a_follower_refuses_reads_by_default(self) -> None:
        h = Host()
        n = RaftNode(1, [0, 1, 2], h, config())
        n.start()
        self.assertFalse(n.read(1))
        self.assertIsNone(n.propose("x"))

    def test_config_from_typescript_form(self) -> None:
        c = RaftConfig.from_json({"electionTimeoutMinMs": 100, "batch": True, "plantedBugs": {"lazySync": True}}, random=lambda: 0.0)
        self.assertEqual((c.election_timeout_min_ms, c.batch, c.planted_bugs), (100, True, {"lazySync": True}))
        with self.assertRaisesRegex(ValueError, "unknown config key"):
            RaftConfig.from_json({"electionTimeout": 1}, random=lambda: 0.0)
        with self.assertRaisesRegex(ValueError, "unknown planted bug"):
            RaftConfig.from_json({"plantedBugs": {"nope": True}}, random=lambda: 0.0)


if __name__ == "__main__":
    unittest.main()
