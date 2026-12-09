"""Run CI's python job on this machine, for a commit whose hosted job did not run.

    python3 -m tests.local_ci                       # HEAD, with .venv's Python and python3.15
    python3 -m tests.local_ci --commit b0dfa1b --python /opt/homebrew/bin/python3.15
    python3 -m tests.local_ci --commit b0dfa1b --post   # and post the result as a commit status

from python/ in a checkout. GitHub's hosted macOS runners are sometimes not acquired at all ("The
job was not acquired by Runner of type hosted even after multiple attempts"), which leaves a
commit's CI red for want of a machine (DECISIONS.md, "Local CI runs"). This runs the steps of the
workflow's python job on a clean export of the commit (`git archive`), never on the working tree:
the suite under each Python; a wheel built with the pinned setuptools; the suite again from that
wheel, installed into a fresh venv per Python and run from outside the source tree; and mypy.

What differs from CI, and is said in the status it posts:
  - mypy runs once, under .venv's 3.11 with its pinned tools, as in CI's 3.11 cells. CI's 3.15
    cells run the same check (pyproject.toml targets 3.11) under 3.15; that would need the tools
    installed under 3.15, which means downloading them.
  - the wheel is built once, under .venv, where CI builds one per cell; and the 3.11 suite runs
    under .venv's Python, which has the dev tools installed, where CI's bare 3.11 runs the suite.
  - the wheel is installed with --no-index --no-deps, which installs what CI's pip does, because
    raft_kv has no dependencies.

With --post, and only if every step passed, it posts a commit status ("local / <os> (<versions>)")
to the repository origin points at, with gh; the commit must already be on GitHub, which is
checked before the run starts. A failure posts nothing: a red local run is a thing to fix, not to
record. Each step's output is kept if a step fails, and removed if all pass.

Exit 0 if every step passed, 1 if one failed or the post was refused, 2 for a usage error.
"""

import argparse
import math
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from typing import Callable, Optional, Sequence

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # python/
REPO = os.path.dirname(HERE)
VENV_PYTHON = os.path.join(HERE, ".venv", "bin", "python")
# GitHub cuts a status description at 140 characters; one cut short says less than it seems to.
DESCRIPTION_MAX = 140
# One step's limit. A suite takes about 2.5 minutes here; CI gives the whole job 20.
DEFAULT_TIMEOUT = 600

_RAN = re.compile(r"^Ran (\d+) tests? in ", re.M)
_VERDICT = re.compile(r"^(OK|FAILED)(?: \((.*)\))?$", re.M)
_VERSION = re.compile(r"^\d+\.\d+\.\d+$")


class Usage(Exception):
    pass


@dataclass
class Suite:
    """One unittest run: how many tests ran, and its final verdict line."""
    ran: int
    ok: bool
    detail: str  # the verdict's parenthesis, e.g. "skipped=1" or "failures=2"


def read_suite(output: str, returncode: int) -> Optional[Suite]:
    """The result of `python -m unittest` from its output, or None if it never got to the end.

    OK only if unittest said OK and exited 0: either alone can mislead (a crash after "OK", or an
    exit 0 from something that ran no tests)."""
    ran = _RAN.findall(output)
    verdicts = _VERDICT.findall(output)
    if not ran or not verdicts:
        return None
    word, detail = verdicts[-1]
    return Suite(int(ran[-1]), word == "OK" and returncode == 0 and int(ran[-1]) > 0, detail)


@dataclass
class Step:
    name: str
    ok: bool
    note: str = ""


@dataclass
class Report:
    commit: str
    versions: list[str]
    steps: list[Step] = field(default_factory=list)
    suites: dict[str, Suite] = field(default_factory=dict)  # by step name

    @property
    def ok(self) -> bool:
        return bool(self.steps) and all(s.ok for s in self.steps)


def describe(r: Report) -> str:
    """The status description: what ran, how it differs from CI, and the verdict, which is never cut."""
    counts = sorted({s.ran for s in r.suites.values()})
    tests = f"{counts[0]} tests each" if len(counts) == 1 else "tests " + "/".join(map(str, counts))
    skipped = sorted({s.detail for s in r.suites.values() if s.detail})
    verdict = "OK" + (f" ({'; '.join(skipped)})" if skipped else "")
    versions = " + ".join(r.versions)
    for text in (
        f"Local {os_name()} run of CI's python job: {versions}, {tests}, the same from one wheel, mypy on 3.11; {verdict}",
        f"Local {os_name()} run of CI's python job: {versions}; {tests}; {verdict}",
    ):
        if len(text) <= DESCRIPTION_MAX:
            return text
    head = f"Local {os_name()} run, "
    room = DESCRIPTION_MAX - len(head) - len(f"; {verdict}")
    return f"{head}{versions[:max(room, 0)]}; {verdict}"[:DESCRIPTION_MAX]


def context(versions: Sequence[str]) -> str:
    minors = ", ".join(".".join(v.split(".")[:2]) for v in versions)
    return f"local / {os_name()} ({minors})"


def os_name() -> str:
    return {"Darwin": "macOS", "Linux": "Linux", "Windows": "Windows"}.get(platform.system(), platform.system())


def sh(args: Sequence[str], cwd: str, log: str, timeout: float) -> tuple[int, str]:
    """Run a command in a process group of its own, saving its output to log; (status, output).

    127 if it cannot be started; 124 on a timeout, when the whole group is killed, so a server a
    test started does not outlive it."""
    try:
        p = subprocess.Popen(list(args), cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             text=True, start_new_session=True)
    except OSError as e:
        out = f"{args[0]}: {e}\n"
        code = 127
    else:
        try:
            out, _ = p.communicate(timeout=timeout)
            code = p.returncode
        except subprocess.TimeoutExpired:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            out, _ = p.communicate()
            out += f"\n(timed out after {timeout:.0f} s)\n"
            code = 124
    with open(log, "w") as f:
        f.write(out)
    return code, out


def version_of(python: str) -> str:
    try:
        r = subprocess.run([python, "-c", "import sys; print('%d.%d.%d' % sys.version_info[:3])"],
                           capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        raise Usage(f"{python}: not found, or not a Python that answers")
    v = r.stdout.strip()
    if r.returncode != 0 or not _VERSION.match(v):
        raise Usage(f"{python}: not a Python (asked its version, got {v[:40]!r})")
    return v


def resolve_commit(ref: str) -> str:
    r = subprocess.run(["git", "rev-parse", "--verify", "--quiet", ref + "^{commit}"], cwd=REPO,
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise Usage(f"{ref}: not a commit in {REPO}")
    return r.stdout.strip()


def origin_repo() -> str:
    """owner/name of the GitHub repository origin points at."""
    url = subprocess.run(["git", "remote", "get-url", "origin"], cwd=REPO, capture_output=True,
                         text=True).stdout.strip()
    m = re.search(r"github\.com[:/]([^/]+/[^/]+?)(?:\.git)?/?$", url)
    if not m:
        raise Usage(f"origin ({url or 'none'}) is not a GitHub repository")
    return m.group(1)


def on_github(repo: str, commit: str) -> bool:
    """Whether GitHub has the commit: a status can only be posted to one it has (a read, no write)."""
    r = subprocess.run(["gh", "api", f"repos/{repo}/commits/{commit}", "--jq", ".sha"],
                       capture_output=True, text=True)
    return r.returncode == 0 and r.stdout.strip() == commit


def export(commit: str, into: str) -> Optional[str]:
    """Write the commit's python/ under into; the reason it could not be, if it could not."""
    archive = subprocess.run(["git", "archive", commit, "python"], cwd=REPO, capture_output=True)
    if archive.returncode != 0 or not archive.stdout:
        return archive.stderr.decode().strip() or "git archive gave nothing"
    untar = subprocess.run(["tar", "-x", "-C", into], input=archive.stdout, capture_output=True)
    return None if untar.returncode == 0 else untar.stderr.decode().strip() or "tar failed"


def run_all(commit: str, pythons: Sequence[str], versions: Sequence[str], work: str, logs: str,
            timeout: float, say: Callable[[str], None] = print) -> Report:
    report = Report(commit, list(versions))

    def step(name: str, ok: bool, note: str = "") -> bool:
        report.steps.append(Step(name, ok, note))
        say(f"{name}: {'ok' if ok else 'FAILED'}{' - ' + note if note else ''}")
        return ok

    def suite(name: str, python: str, cwd: str, log: str, isolated: bool) -> None:
        code, out = sh([python, *(["-I"] if isolated else []), "-m", "unittest", "discover", "-s", "tests", "-t", "."],
                       cwd, log, timeout)
        s = read_suite(out, code)
        if s:
            report.suites[name] = s
        note = (f"{s.ran} tests, {'OK' if s.ok else 'FAILED'}{' (' + s.detail + ')' if s.detail else ''}"
                if s else f"exit {code}, no unittest verdict")
        step(name, s is not None and s.ok, note)

    src = os.path.join(work, "src")
    os.makedirs(src)
    why = export(commit, src)
    if not step("export", why is None, why or f"{commit[:7]} into a temporary directory"):
        return report
    py = os.path.join(src, "python")

    code, out = sh([VENV_PYTHON, "-m", "mypy", "--cache-dir", os.path.join(work, "mypy")], py,
                   os.path.join(logs, "mypy.log"), timeout)
    step("mypy", code == 0, out.strip().splitlines()[-1] if out.strip() else f"exit {code}")

    for python, v in zip(pythons, versions):
        suite(f"tests, Python {v}", python, py, os.path.join(logs, f"tests-{v}.log"), False)

    code, out = sh([VENV_PYTHON, "-m", "build", "--no-isolation", "--outdir", "dist", "."], py,
                   os.path.join(logs, "build.log"), timeout)
    dist = os.path.join(py, "dist")
    wheels = sorted(f for f in os.listdir(dist) if f.endswith(".whl")) if os.path.isdir(dist) else []
    if not step("build", code == 0 and len(wheels) == 1, ", ".join(wheels) or f"exit {code}, no wheel"):
        return report

    for python, v in zip(pythons, versions):
        name = f"tests from the wheel, Python {v}"
        env_dir = os.path.join(work, f"wheel-{v}")
        code, _ = sh([python, "-m", "venv", env_dir], work, os.path.join(logs, f"venv-{v}.log"), timeout)
        wpy = os.path.join(env_dir, "bin", "python")
        if code == 0:
            code, _ = sh([wpy, "-m", "pip", "install", "--disable-pip-version-check", "--no-index",
                          "--no-deps", os.path.join(dist, wheels[0])], work,
                         os.path.join(logs, f"install-{v}.log"), timeout)
        if code != 0:
            step(name, False, "could not make the venv or install the wheel")
            continue
        outside = os.path.join(work, f"t-{v}")
        shutil.copytree(os.path.join(py, "tests"), os.path.join(outside, "tests"))
        suite(name, wpy, outside, os.path.join(logs, f"wheel-tests-{v}.log"), True)
    return report


def post(report: Report, repo: str) -> str:
    """Post the passing report as a commit status; refuses a failing one."""
    if not report.ok:
        raise ValueError("a failing run is not posted")
    r = subprocess.run(["gh", "api", "-X", "POST", f"repos/{repo}/statuses/{report.commit}",
                        "-f", "state=success", "-f", f"context={context(report.versions)}",
                        "-f", f"description={describe(report)}", "--jq", ".state"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"gh api failed: {r.stderr.strip()}")
    return r.stdout.strip()


def default_pythons() -> list[str]:
    found = [VENV_PYTHON]
    other = shutil.which("python3.15")
    if other:
        found.append(other)
    return found


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    ap.add_argument("--commit", default="HEAD", help="commit to check (default HEAD)")
    ap.add_argument("--python", action="append", metavar="PATH",
                    help="a Python to test under (repeatable; default .venv's and python3.15 if found)")
    ap.add_argument("--post", action="store_true", help="post a success status if every step passes")
    ap.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT,
                    help=f"seconds any one step may take (default {DEFAULT_TIMEOUT})")
    ap.add_argument("--logs", metavar="DIR", help="keep each step's output here (default: a temporary directory)")
    a = ap.parse_args(argv)
    try:
        if not os.path.exists(VENV_PYTHON):
            raise Usage(f"{VENV_PYTHON} not found: run `npm run setup:python` first")
        if not (math.isfinite(a.timeout) and a.timeout > 0):
            raise Usage("--timeout must be a positive number of seconds")
        # Absolute, since each step runs in its own directory.
        pythons = [os.path.abspath(p) if os.sep in p else (shutil.which(p) or p) for p in (a.python or default_pythons())]
        versions = [version_of(p) for p in pythons]
        if len(set(versions)) != len(versions):
            raise Usage(f"two of the Pythons are the same version: {versions}")
        commit = resolve_commit(a.commit)
        repo = ""
        if a.post:
            repo = origin_repo()
            if not on_github(repo, commit):
                raise Usage(f"{commit[:7]} is not on GitHub ({repo}), so no status could be posted: push it first")
    except Usage as e:
        print(e, file=sys.stderr)
        return 2
    if len(pythons) < 2:
        print(f"note: only {versions[0]}; CI runs two Pythons (--python adds one)", flush=True)
    # Logs outlive the run when a step fails, so the failure can be read.
    logs = a.logs or tempfile.mkdtemp(prefix="raft-local-ci-logs-")
    os.makedirs(logs, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="raft-local-ci-") as work:
        print(f"{commit} with {', '.join(versions)}", flush=True)
        report = run_all(commit, pythons, versions, os.path.join(work, "w"), logs, a.timeout,
                         lambda s: print(s, flush=True))
    if not report.ok:
        print(f"FAILED{': nothing posted' if a.post else ''}; each step's output is in {logs}")
        return 1
    if not a.logs:
        shutil.rmtree(logs, ignore_errors=True)
    print(f"passed: {describe(report)}")
    if a.post:
        try:
            print(f"posted {context(report.versions)}: {post(report, repo)}")
        except RuntimeError as e:
            print(f"passed, but not posted: {e}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
