"""Run tests again and again under CPU load, to find the ones that fail only sometimes.

    python3 -m tests.flake tests.test_server.BackgroundSyncTest.test_x [more test ids] [-n 20] [--load 16]

from python/. Each run is a fresh `python -m unittest <id>` process, so one run's state cannot
help or hurt the next. While they run, `--load` processes spin on the CPU (default: one per CPU;
0 for none): a test that waits on real time, as the in-process cluster tests do, can pass every
time on an idle machine and fail on a loaded CI runner. The learner test that failed in CI
(DECISIONS.md, "A learner test that needed a promotion") failed, in runs by hand before this tool,
3 of 15 with the load average at 29 and none of 6 with it at 14. A test that passes 20 runs under load is not proven
sound, only less likely to be the next one.

It prints each failing run's error lines and, per test, how many runs failed, with the load
average before and after. It exits 1 if any run failed, 2 if the ids name no test.
"""

import argparse
import os
import signal
import subprocess
import sys
import time
from typing import Optional

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # python/


def spin(n: int) -> list["subprocess.Popen[bytes]"]:
    return [subprocess.Popen([sys.executable, "-c", "while True: pass"]) for _ in range(n)]


def stop(procs: list["subprocess.Popen[bytes]"]) -> None:
    for p in procs:
        p.kill()
    for p in procs:
        p.wait()


def run_once(test: str, timeout: float) -> tuple[bool, str]:
    """(passed, what to show if not). A run that times out has failed."""
    try:
        r = subprocess.run([sys.executable, "-m", "unittest", test], cwd=HERE, capture_output=True,
                           text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, f"timed out after {timeout:g} s"
    if r.returncode == 0:
        return True, ""
    lines = r.stderr.splitlines()
    keep = [ln for ln in lines if ln.startswith(("FAIL:", "ERROR:")) or "Error" in ln]
    return False, "\n".join(keep or lines[-5:])


def collected(test: str) -> int:
    """How many tests an id names: 0 for a typo, which unittest loads as a test that fails, so it
    would look like a test failing every run."""
    code = ("import sys, unittest\n"
            "def flat(s):\n"
            "    for t in s:\n"
            "        yield from flat(t) if isinstance(t, unittest.TestSuite) else [t]\n"
            "ts = list(flat(unittest.defaultTestLoader.loadTestsFromName(sys.argv[1])))\n"
            "print(0 if any(type(t).__name__ == '_FailedTest' for t in ts) else len(ts))")
    r = subprocess.run([sys.executable, "-c", code, test], cwd=HERE, capture_output=True, text=True)
    return int(r.stdout.strip()) if r.returncode == 0 and r.stdout.strip().isdigit() else 0


def main(argv: Optional[list[str]] = None) -> int:
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))  # so the spinners are stopped
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("tests", nargs="+", help="unittest ids, as for python -m unittest")
    ap.add_argument("-n", "--runs", type=int, default=10, help="runs of each test (default 10)")
    ap.add_argument("--load", type=int, default=os.cpu_count() or 1,
                    help="processes spinning on the CPU meanwhile (default: one per CPU; 0 for none)")
    ap.add_argument("--timeout", type=float, default=600, help="seconds a run may take (default 600)")
    a = ap.parse_args(argv)
    if a.runs < 1 or a.load < 0:
        ap.error("--runs must be at least 1 and --load at least 0")
    for t in a.tests:
        if collected(t) == 0:
            print(f"{t}: names no test (or does not import)", file=sys.stderr)
            return 2
    print(f"load average {os.getloadavg()[0]:.1f}; {a.load} spinning", flush=True)
    load = spin(a.load)
    failed: dict[str, int] = {}
    try:
        time.sleep(1 if a.load else 0)  # let the spinners start before the first run
        for t in a.tests:
            failed[t] = 0
            for i in range(1, a.runs + 1):
                ok, why = run_once(t, a.timeout)
                if not ok:
                    failed[t] += 1
                    print(f"{t}: run {i} failed\n  " + why.replace("\n", "\n  "), flush=True)
    finally:
        stop(load)
    print(f"load average {os.getloadavg()[0]:.1f}")
    for t, f in failed.items():
        print(f"{f} of {a.runs} failed: {t}")
    return 1 if any(failed.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
