"""The node alone, with no I/O: scripts/bench-node.ts, line for line, for the Python node.

Three nodes in one process, messages handed over in memory, storage and syncs counted but not done.
Prints the messages delivered and the records persisted, which must match the TypeScript run's,
since the Python node replays the TypeScript one exactly.

Usage, from python/: python -m tests.bench_node [--entries N] [--window W,...] [--runs R]
"""

from __future__ import annotations

import argparse
import platform
import time
from typing import Any

from raft_kv.node import RaftConfig, RaftNode
from raft_kv.types import LogEntry, Message, NodeId, PersistRecord, Snapshot, TimerKind


class Counts:
    def __init__(self) -> None:
        self.messages = 0
        self.records = 0
        self.syncs = 0


class _Host:
    def __init__(self, id: NodeId, queue: list[tuple[NodeId, NodeId, Message]], counts: Counts,
                 applied: dict[NodeId, int]) -> None:
        self.id = id
        self.queue = queue
        self.counts = counts
        self.applied = applied
        self.kv: dict[str, str] = {}

    def send(self, to: NodeId, msg: Message) -> None:
        self.queue.append((self.id, to, msg))

    def now(self) -> float:
        return 0

    def set_timer(self, kind: TimerKind, ms: int) -> None:
        pass

    def persist(self, record: PersistRecord) -> None:
        self.counts.records += 1

    def sync(self) -> None:
        self.counts.syncs += 1

    def apply(self, index: int, entry: LogEntry | None) -> None:
        c: Any = entry["command"] if entry is not None else None
        if isinstance(c, dict) and c.get("op") == "put":
            self.kv[c["key"]] = c["value"]
        self.applied[self.id] += 1

    def snapshot(self) -> Any:
        return dict(self.kv)

    def restore(self, snapshot: Snapshot) -> None:
        self.kv = dict(snapshot["data"])

    def read_ready(self, token: int) -> None:
        pass

    def apply_pause(self) -> bool:
        return False

    def read_refused(self, token: int) -> None:
        pass


def run(entries: int, window: int) -> tuple[float, Counts]:
    ids: list[NodeId] = [1, 2, 3]
    queue: list[tuple[NodeId, NodeId, Message]] = []
    counts = Counts()
    applied: dict[NodeId, int] = {}
    nodes: dict[NodeId, RaftNode] = {}
    for id in ids:
        applied[id] = 0
        config = RaftConfig(random=lambda: 0.5, election_timeout_min_ms=150, election_timeout_max_ms=300,
                            heartbeat_interval_ms=50, max_entries_per_message=64, snapshot_threshold=32, batch=True)
        nodes[id] = RaftNode(id, ids, _Host(id, queue, counts, applied), config)
    for node in nodes.values():
        node.start()

    # One round: deliver everything queued, then end each node's batch (the host does that when its
    # inbox is empty). Messages sent while ending a batch go in the next round.
    def settle() -> None:
        for node in nodes.values():
            if node.batch_pending():
                node.end_batch()
        while queue:
            round = queue[:]
            del queue[:]
            for frm, to, msg in round:
                counts.messages += 1
                nodes[to].on_message(frm, msg)
            for node in nodes.values():
                if node.batch_pending():
                    node.end_batch()

    leader = nodes[1]
    leader.on_timer("election")
    settle()
    if leader.view().role != "leader":
        raise RuntimeError("node 1 did not win")
    base = applied[1]

    start = time.perf_counter()
    proposed = 0
    while proposed < entries:
        n = min(window, entries - proposed)
        for k in range(n):
            i = proposed + k
            if leader.propose({"op": "put", "key": f"k{i % 100}", "value": f"v{i}"}) is None:
                raise RuntimeError("refused")
        proposed += n
        settle()
        if applied[1] - base < proposed:
            raise RuntimeError(f"only {applied[1] - base} of {proposed} applied")
    seconds = time.perf_counter() - start
    for id in ids:
        if applied[id] - base < entries - window:
            raise RuntimeError(f"node {id} applied {applied[id] - base}")
    return seconds, counts


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--entries", type=int, default=20000)
    p.add_argument("--window", default="1,10,100")
    p.add_argument("--runs", type=int, default=3)
    a = p.parse_args()
    print(f"python {platform.python_version()}, {a.entries} entries, {a.runs} runs per window")
    for w in [int(x) for x in a.window.split(",")]:
        run(a.entries, w)  # untimed, as in the TypeScript (where it lets the JIT compile)
        results = [run(a.entries, w) for _ in range(a.runs)]
        c = results[0][1]
        if any((x.messages, x.records, x.syncs) != (c.messages, c.records, c.syncs) for _, x in results):
            raise RuntimeError("run counts differ")
        rates = " ".join(str(round(a.entries / s)) for s, _ in results)
        us = " ".join(f"{s * 1e6 / a.entries:.1f}" for s, _ in results)
        print(f"window {w}: entries/s {rates}; us/entry {us}; "
              f"messages {c.messages} records {c.records} syncs {c.syncs}")


if __name__ == "__main__":
    main()
