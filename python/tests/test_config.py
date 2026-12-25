"""Settings a node and a server refuse (DECISIONS.md, "Settings that cannot work"), and the nearest
ones they take."""
import dataclasses
import os
import random
import re
import tempfile
import unittest
from typing import Any

from raft_kv.node import RaftConfig, RaftNode, check_config
from raft_kv.server import Server
from raft_kv.transport import MAX_FRAME

INF, NAN = float("inf"), float("nan")
MOST = 2**53 - 1
#: What no setting takes where a number is asked for.
NOT_NUMBERS = [NAN, "100", "200", None, True, 5j]

CASES: list[tuple[str, list[Any], list[Any], str]] = [
    ("election_timeout_min_ms", [51, 150.5, 300], [0, -150, INF, MOST + 1, 10**400, *NOT_NUMBERS], "positive and finite"),
    ("election_timeout_max_ms", [150, 150.5, MOST], [149, 0, -300, INF, MOST + 1, *NOT_NUMBERS], "finite and at least election_timeout_min_ms, 150"),
    ("heartbeat_interval_ms", [0.5, 1, 149, 149.5], [150, 300, 0, -50, INF, *NOT_NUMBERS],
     "positive and less than election_timeout_min_ms, 150"),
    ("max_entries_per_message", [1, MOST], [0, -1, 1.5, 2.0, INF, MOST + 1, *NOT_NUMBERS], "a positive integer"),
    ("snapshot_threshold", [0, -1, 1, 2.5, INF, 10**400], NOT_NUMBERS, "a number (0: no snapshots)"),
    ("max_clock_drift", [0, 0.01, 0.999], [-0.01, -1, 1, 20, INF, *NOT_NUMBERS], "a fraction from 0 up to, not including, 1"),
    ("snapshot_chunk_size", [1, MOST], [0, -1, 1.5, 2.0, INF, MOST + 1, *NOT_NUMBERS], "a positive integer"),
    ("trailing_entries", [0, 1, 1 << 60], [-1, 1.5, 2.0, INF, *NOT_NUMBERS], "a whole number, 0 or more"),
    ("initial_voters", [[0], [3, 1], (0, 1, 2, 3), None], [[], [0, 0], [0, 1, 2, 1], ["a", "a"]],
     "distinct servers, at least one"),
]


def config(**kw: Any) -> RaftConfig:
    return dataclasses.replace(RaftConfig(random=random.random), **kw)


class CheckConfigTest(unittest.TestCase):
    def test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value(self) -> None:
        for name, _, bad, rule in CASES:
            for v in bad:
                with self.subTest(name=name, value=str(v)[:20]), self.assertRaises(ValueError) as e:
                    RaftNode(0, [0, 1, 2, 3], None, config(**{name: v}))  # type: ignore[arg-type]
                self.assertEqual(str(e.exception), f"{name} must be {rule}, not {v!r}")

    def test_a_node_takes_each_setting_up_to_its_limits_and_the_defaults(self) -> None:
        RaftNode(0, [0, 1, 2, 3], None, config())  # type: ignore[arg-type]
        for name, good, _, _ in CASES:
            for v in good:
                with self.subTest(name=name, value=str(v)[:20]):
                    RaftNode(0, [0, 1, 2, 3], None, config(**{name: v}))  # type: ignore[arg-type]

    def test_with_no_initial_voters_given_the_cluster_must_be_distinct_servers(self) -> None:
        for bad in ([], [0, 1, 1]):
            with self.assertRaisesRegex(ValueError, "^initial_voters must be distinct"):
                check_config(config(), bad)
        check_config(config(), [7])
        check_config(config(initial_voters=[1]), [0, 1, 1])  # voters given: only they count votes

    def test_a_server_with_no_others_may_have_any_heartbeat_interval(self) -> None:
        check_config(config(heartbeat_interval_ms=5000), [0])  # it sends none
        for interval, cluster in ((5000, [0, 1]), (0, [0])):
            with self.assertRaisesRegex(ValueError, "^heartbeat_interval_ms must be"):
                check_config(config(heartbeat_interval_ms=interval), cluster)

    def test_a_first_voter_outside_the_cluster_is_refused_only_where_this_server_may_lead_by_that_list(self) -> None:
        def make(id: int, cluster: list[int], stored: Any = None) -> RaftNode:
            return RaftNode(id, cluster, None, config(initial_voters=[1, 2, 3]), stored)  # type: ignore[arg-type]

        with self.assertRaisesRegex(ValueError, r"^initial_voters names servers outside the cluster: \[1\]$"):
            make(2, [2, 3, 4])
        make(2, [1, 2, 3, 4])
        # Server 1 has been removed since, and 4 added. Restarted from what it stored, server 2 has the
        # later configuration; a new server 4 is no voter by the first list, and learns it from a leader.
        snap = {"lastIncludedIndex": 9, "lastIncludedTerm": 3, "config": [2, 3, 4], "data": {}}
        n = make(2, [2, 3, 4], {"currentTerm": 3, "votedFor": None, "log": [], "snapshot": snap})
        self.assertEqual(n.view().voters, (2, 3, 4))
        make(4, [2, 3, 4])

    def test_initial_voters_may_be_any_iterable_and_is_copied(self) -> None:
        c = config(initial_voters=iter([1, 2]))
        self.assertEqual(RaftNode(1, [1, 2, 3], None, c).view().voters, (1, 2))  # type: ignore[arg-type]
        self.assertEqual(RaftNode(2, [1, 2, 3], None, c).view().voters, (1, 2))  # type: ignore[arg-type]
        given = [1, 2]
        c = config(initial_voters=given)
        given.append(2)
        self.assertEqual(c.initial_voters, [1, 2])

    def test_a_server_whose_frames_hold_no_command_is_refused(self) -> None:
        # max_command_bytes is max_frame / (2 x max_entries_per_message), rounded down.
        with tempfile.TemporaryDirectory() as root:
            def make(entries: int) -> Server:
                return Server(1, {1: ("127.0.0.1", 0)}, os.path.join(root, "s1"), None, config(max_entries_per_message=entries))  # type: ignore[arg-type]

            self.assertEqual(make(MAX_FRAME // 2).max_command_bytes, 1)
            with self.assertRaisesRegex(ValueError, "leaves no room for a command in max_frame"):
                make(MAX_FRAME // 2 + 1)

    def test_a_server_refuses_them_when_made_before_it_touches_its_directory(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            data = os.path.join(root, "s1")
            addresses = {i: ("127.0.0.1", 0) for i in (0, 1, 2, 3)}
            for name, _, bad, rule in CASES:
                for v in bad:
                    with self.subTest(name=name, value=str(v)[:20]), self.assertRaisesRegex(ValueError, f"^{name} must be {re.escape(rule)}"):
                        Server(1, addresses, data, None, config(**{name: v}))  # type: ignore[arg-type]
            self.assertEqual(os.listdir(root), [])


if __name__ == "__main__":
    unittest.main()
