"""Check that the tests still catch the planted bugs DECISIONS.md says they catch (tests/mutants.py).

    python3 -m tests.mutate                    # every mutant
    python3 -m tests.mutate snap_copy_reverted no_watch
    python3 -m tests.mutate --find tests.test_transport new_mutant   # which tests catch it
                                       (--find again for more test ids)
    python3 -m tests.mutate --part 2/4         # the second of four parts, as the workflow runs them
    python3 -m tests.mutate --list

from python/. Each mutant is applied to a fresh copy of python/ (the working tree is never touched)
and its tests run there; it is caught only if one of the tests named for it fails, so a failure
elsewhere does not count. Those tests are first run once on an unmutated copy: if they fail
there, the mutant's result means nothing and is reported as such. One unmutated run does not
rule out a named test that fails only sometimes, which would look like a catch: give a mutant
caught by a timing test `--runs` and check the test with tests/flake.py. A run that times out is
reported as such, neither caught nor passed. A mutant whose text
is no longer in the code, or is there more than once, is reported stale: the code moved and the
mutant must be rewritten, not dropped. So is one that does not compile once planted: no test
would run, and it would be reported as surviving. (Only a syntax error is found this way; an
edit that fails on import is still reported as surviving.)

The tests that catch a mutant are mostly timing tests, so `--runs` runs each mutant more than
once and reports how many runs caught it: a mutant caught 2 of 3 times is caught by luck. Load
from other work changes timing too (tests/flake.py).

Exit status 1 if any mutant survived, timed out, was stale, or its tests failed unmutated; 2 if
a mutant names no test or one that does not exist.
"""

import argparse
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from typing import Optional

from .flake import collected
from .mutants import MUTANTS, Mutant

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # python/
_IGNORE = shutil.ignore_patterns(".venv", "__pycache__", ".mypy_cache", "dist", "build", "*.egg-info")
TIMED_OUT = "(timed out)"
_FAILED = re.compile(r"^(?:FAIL|ERROR): (\w+) \(([\w.]+)\)")


def copy_tree(into: str) -> str:
    d = os.path.join(into, "python")
    shutil.copytree(HERE, d, ignore=_IGNORE)
    return d


def apply(root: str, m: Mutant) -> Optional[str]:
    """Plant m in the copy at root; the reason it cannot be, if it cannot."""
    p = os.path.join(root, m.path)
    with open(p, encoding="utf-8") as f:
        text = f.read()
    for old, new in m.edits:
        n = text.count(old)
        if n != 1:
            return f"{m.path}: found {n} times: {old.strip()[:60]!r}"
        text = text.replace(old, new)
    try:
        if p.endswith(".py"):  # OPERATIONS.md has mutants too
            compile(text, p, "exec")
    except SyntaxError as e:  # no test would run, and it would be reported as surviving
        return f"{m.path}: does not compile once planted: {e}"
    with open(p, "w", encoding="utf-8") as f:
        f.write(text)
    return None


def run(root: str, tests: tuple[str, ...], timeout: float) -> set[str]:
    """The tests that failed, as module.Class.test ids; TIMED_OUT if the run took too long."""
    try:
        r = subprocess.run([sys.executable, "-m", "unittest", *tests], cwd=root, capture_output=True,
                           text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {TIMED_OUT}
    failed = set()
    for ln in r.stderr.splitlines():
        hit = _FAILED.match(ln)
        if hit:  # "FAIL: test_x (module.Class.test_x)" on 3.11+, "(module.Class)" before
            where, test = hit.group(2), hit.group(1)
            failed.add(where if where.endswith("." + test) else f"{where}.{test}")
    if r.returncode != 0 and not failed:
        failed.add("(no test ran)")
    return failed


def names(tests: tuple[str, ...], failed: set[str]) -> set[str]:
    """Which of the named tests (ids may name a class or module) are among the failures."""
    return {f for f in failed if any(f == t or f.startswith(t + ".") for t in tests)}


def part(text: str) -> tuple[int, int]:
    k, slash, n = text.partition("/")
    if not (slash and k.isdecimal() and n.isdecimal() and 1 <= int(k) <= int(n)):
        raise argparse.ArgumentTypeError(f"{text!r} is not K/N, with K from 1 to N")
    return int(k), int(n)


def main(argv: Optional[list[str]] = None) -> int:
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))  # so the copies are removed
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("mutants", nargs="*", help="names from tests/mutants.py (default: all)")
    ap.add_argument("--runs", type=int, default=1, help="runs of each mutant (default 1)")
    ap.add_argument("--timeout", type=float, default=900, help="seconds a run may take (default 900)")
    ap.add_argument("--find", action="append", metavar="TEST",
                    help="run this test id (repeatable) against each named mutant instead, and print what fails")
    ap.add_argument("--part", type=part, default=(1, 1), metavar="K/N", help="every Nth of them, from the Kth")
    ap.add_argument("--list", action="store_true", help="list the mutants and exit")
    a = ap.parse_args(argv)
    by_name = {m.name: m for m in MUTANTS}
    if len(by_name) != len(MUTANTS):
        print("two mutants share a name", file=sys.stderr)
        return 2
    if a.list:
        for m in MUTANTS:
            print(f"{m.name}: {m.path}; caught by {', '.join(m.tests)}")
        return 0
    unknown = [n for n in a.mutants if n not in by_name]
    if unknown or a.runs < 1:
        ap.error(f"no such mutant: {', '.join(unknown)}" if unknown else "--runs must be at least 1")
    chosen = ([by_name[n] for n in a.mutants] if a.mutants else list(MUTANTS))[a.part[0] - 1::a.part[1]]
    for t in a.find or sorted({t for m in chosen for t in m.tests}):
        if collected(t) == 0:
            print(f"{t}: names no test (or does not import)", file=sys.stderr)
            return 2
    if not a.find and any(not m.tests for m in chosen):
        ap.error("a mutant names no tests: " + ", ".join(m.name for m in chosen if not m.tests))
    bad = 0
    with tempfile.TemporaryDirectory(prefix="raft-mutate-") as tmp:
        clean = copy_tree(os.path.join(tmp, "clean"))
        if a.find:
            base = run(clean, tuple(a.find), a.timeout)
            print(f"unmutated: {sorted(base) or 'all pass'}", flush=True)
        baseline: dict[tuple[str, ...], set[str]] = {}
        for m in chosen:
            tests = tuple(a.find) if a.find else m.tests
            if not a.find and tests not in baseline:
                got = run(clean, tests, a.timeout)
                baseline[tests] = names(tests, got) | (got & {TIMED_OUT})
            if not a.find and baseline[tests]:
                print(f"{m.name}: NOT CHECKED, its tests fail unmutated: {sorted(baseline[tests])}", flush=True)
                bad += 1
                continue
            caught = timeouts = 0
            stale = None
            seen: set[str] = set()
            for i in range(a.runs):
                root = copy_tree(os.path.join(tmp, f"{m.name}-{i}"))
                stale = apply(root, m)
                if stale:
                    break
                failed = run(root, tests, a.timeout)
                shutil.rmtree(os.path.dirname(root))
                if a.find:
                    seen |= failed
                    continue
                if names(tests, failed):
                    caught += 1
                elif TIMED_OUT in failed:
                    timeouts += 1
            if stale:
                print(f"{m.name}: STALE, {stale}", flush=True)
                bad += 1
            elif a.find:
                print(f"{m.name}: failed {sorted(seen) or 'nothing'}", flush=True)
            elif caught == a.runs:
                print(f"{m.name}: caught" + (f", {caught} of {a.runs}" if a.runs > 1 else ""), flush=True)
            elif timeouts:
                print(f"{m.name}: TIMED OUT {timeouts} of {a.runs} runs, caught {caught}", flush=True)
                bad += 1
            else:
                print(f"{m.name}: SURVIVED {a.runs - caught} of {a.runs} runs", flush=True)
                bad += 1
    if not a.find:
        print(f"{len(chosen) - bad} of {len(chosen)} caught")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
