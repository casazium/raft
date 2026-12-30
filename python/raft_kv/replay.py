"""Replay recordings of the TypeScript node (sim/recording.ts) into the Python node.

Each incarnation's inputs are fed to a fresh RaftNode, its questions to the host are answered from
the recording, and every call it makes on the host, and every return value, must be the recorded
line byte for byte. A file holds one or more incarnations, each starting at its "new" line; it may
be gzipped, in one member or several.

    python -m raft_kv.replay [-j N] PATH...     # files, or directories searched for *.jsonl[.gz]
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Iterable, Iterator, Optional, cast

from . import jsjson
from .node import RaftConfig, RaftNode

THROW = '["throw"]'

#: Recorded input names (TypeScript) to Python methods.
INPUTS = {
    "start": "start",
    "onMessage": "on_message",
    "onTimer": "on_timer",
    "propose": "propose",
    "read": "read",
    "changeConfig": "change_config",
    "addServer": "add_server",
    "transferLeadership": "transfer_leadership",
    "endBatch": "end_batch",
    "holdsLease": "holds_lease",
    "cancelRead": "cancel_read",
    "applyMore": "apply_more",
    "takeSnapshot": "take_snapshot",
    "offerSnapshot": "offer_snapshot",
    "withdrawOffer": "withdraw_offer",
}


class ReplayMismatch(Exception):
    pass


class _Ended(Exception):
    """The recorded host threw here (an invariant broke); the run ended."""


class _Replay:
    def __init__(self, lines: list[str]) -> None:
        self.lines = lines
        self.i = 0

    def _where(self) -> str:
        return f"line {self.i + 1}"

    def _end_if_throw(self) -> None:
        if self.i < len(self.lines) and self.lines[self.i] == THROW:
            if self.i != len(self.lines) - 1:
                raise ReplayMismatch(f"{self._where()}: a throw that is not the last line")
            self.i += 1
            raise _Ended()

    def out(self, event: list[Any]) -> None:
        self._end_if_throw()
        want = self.lines[self.i] if self.i < len(self.lines) else None
        got = jsjson.fast_dumps(event)
        if got != want:
            got = jsjson.dumps(event)
            if got != want:
                raise ReplayMismatch(f"{self._where()}: expected {_clip(want)}, node did {_clip(got)}")
        self.i += 1
        self._end_if_throw()

    def answer(self, kind: str) -> Any:
        self._end_if_throw()
        if self.i >= len(self.lines):
            raise ReplayMismatch(f"{self._where()}: node asked for {kind} past the end of the recording")
        ev = json.loads(self.lines[self.i])
        if ev[0] != kind:
            raise ReplayMismatch(f"{self._where()}: node asked for {kind}, recording has {_clip(self.lines[self.i])}")
        self.i += 1
        return ev[1]


class _Host:
    def __init__(self, r: _Replay) -> None:
        self._r = r

    def send(self, to: int, msg: Any) -> None:
        self._r.out(["send", to, msg])

    def now(self) -> float:
        return cast(float, self._r.answer("now"))

    def set_timer(self, kind: str, ms: int) -> None:
        self._r.out(["timer", kind, ms])

    def persist(self, record: Any) -> None:
        self._r.out(["persist", record])

    def sync(self) -> None:
        self._r.out(["sync"])

    def apply(self, index: int, entry: Any) -> None:
        self._r.out(["apply", index, entry])

    def apply_pause(self) -> bool:
        return cast(bool, self._r.answer("pause"))

    def snapshot(self) -> Any:
        return self._r.answer("snap")

    def restore(self, snapshot: Any) -> None:
        self._r.out(["restore", snapshot])

    def read_ready(self, token: int) -> None:
        self._r.out(["ready", token])

    def read_refused(self, token: int) -> None:
        self._r.out(["refused", token])


def replay(lines: list[str]) -> int:
    """Replay one incarnation; raises ReplayMismatch at the first line not reproduced. Returns lines replayed."""
    r = _Replay(lines)
    head = json.loads(lines[0])
    if head[0] != "new":
        raise ReplayMismatch("line 1: not a recording header")
    r.i = 1
    h = head[1]
    host = _Host(r)
    config = RaftConfig.from_json(h["config"], random=lambda: r.answer("rand"))
    try:
        node = RaftNode(h["id"], h["cluster"], host, config, h["persisted"])
    except _Ended:
        return r.i
    while r.i < len(lines):
        ev = json.loads(lines[r.i])
        if ev[0] != "call":
            raise ReplayMismatch(f"line {r.i + 1}: expected an input, recording has {_clip(lines[r.i])}, which the node did not do")
        _, name, args = ev
        method = INPUTS.get(name)
        if method is None:
            raise ReplayMismatch(f"line {r.i + 1}: unknown input {name}")
        r.i += 1
        try:
            ret = getattr(node, method)(*args)
        except _Ended:
            return r.i
        r.out(["ret", ret])
    return r.i


def incarnations(path: str) -> Iterator[list[str]]:
    """The incarnations in a recording file, each as its lines."""
    opener = gzip.open if path.endswith(".gz") else open
    cur: list[str] = []
    with opener(path, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            if line.startswith('["new"') and cur:
                yield cur
                cur = []
            cur.append(line)
    if cur:
        yield cur


def replay_file(path: str) -> tuple[str, int, int, int, Optional[str]]:
    """(path, incarnations, lines, ending in a throw, first mismatch or None)."""
    n = lines = thrown = 0
    for inc in incarnations(path):
        try:
            lines += replay(inc)
        except ReplayMismatch as e:
            return path, n, lines, thrown, f"incarnation {n + 1}: {e}"
        n += 1
        if inc[-1] == THROW:
            thrown += 1
    return path, n, lines, thrown, None


def find(paths: Iterable[str]) -> list[str]:
    out: list[str] = []
    for p in paths:
        if os.path.isdir(p):
            for root, _, files in os.walk(p):
                out.extend(os.path.join(root, f) for f in sorted(files) if f.endswith((".jsonl", ".jsonl.gz")))
        else:
            out.append(p)
    return sorted(out)


def _clip(s: Optional[str]) -> str:
    if s is None:
        return "the end of the recording"
    return s if len(s) <= 200 else s[:200] + "..."


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m raft_kv.replay", description=__doc__.split("\n\n")[0])
    ap.add_argument("paths", nargs="+")
    ap.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 1)
    ap.add_argument("--max-failures", type=int, default=10)
    a = ap.parse_args(argv)
    files = find(a.paths)
    totals = [0, 0, 0]
    failed: list[tuple[str, str]] = []
    with ProcessPoolExecutor(max_workers=a.jobs) as ex:
        for path, n, lines, thrown, err in ex.map(replay_file, files, chunksize=8):
            totals[0] += n
            totals[1] += lines
            totals[2] += thrown
            if err is not None:
                failed.append((path, err))
                if len(failed) <= a.max_failures:
                    print(f"MISMATCH {path}: {err}", file=sys.stderr)
    print(
        f"{len(files)} files, {len(files) - len(failed)} replayed exactly; "
        f"{totals[0]} incarnations, {totals[1]} lines, {totals[2]} ending at a host call that threw"
    )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
