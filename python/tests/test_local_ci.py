"""tests/local_ci.py: reading unittest's verdict, what a status says, and never posting a failure.

These pass wherever the suite runs, as CI's wheel step runs it from a copy of tests/ alone: .venv,
git and GitHub are replaced here, never relied on."""

import os
import subprocess
import sys
import tempfile
import time
import unittest
from typing import Any, Optional
from unittest import mock

from tests import local_ci
from tests.local_ci import Report, Step, Suite, context, describe, read_suite

SHA = "a" * 40


class ReadSuiteTest(unittest.TestCase):
    def test_ok_and_failed(self) -> None:
        ok = "....\n---\nRan 239 tests in 140.6s\n\nOK (skipped=1)\n"
        self.assertEqual(read_suite(ok, 0), Suite(239, True, "skipped=1"))
        self.assertEqual(read_suite("Ran 3 tests in 0.1s\n\nOK\n", 0), Suite(3, True, ""))
        self.assertEqual(read_suite("Ran 1 test in 0.1s\n\nOK\n", 0), Suite(1, True, ""))
        bad = "Ran 239 tests in 1s\n\nFAILED (failures=2, errors=1)\n"
        self.assertEqual(read_suite(bad, 1), Suite(239, False, "failures=2, errors=1"))

    def test_ok_needs_a_zero_exit_and_at_least_one_test(self) -> None:
        # Something crashed after unittest said OK: not a pass.
        self.assertEqual(read_suite("Ran 5 tests in 1s\n\nOK\n", 1), Suite(5, False, ""))
        self.assertEqual(read_suite("Ran 0 tests in 0s\n\nOK\n", 0), Suite(0, False, ""))

    def test_no_verdict_is_no_result(self) -> None:
        self.assertIsNone(read_suite("", 0))
        self.assertIsNone(read_suite("Traceback (most recent call last):\nImportError: x\n", 1))
        self.assertIsNone(read_suite("Ran 5 tests in 1s\n", 0))  # killed before the verdict
        self.assertIsNone(read_suite("OK\n", 0))

    def test_the_last_verdict_counts(self) -> None:
        # A test that prints "OK" itself does not hide the real verdict after it.
        out = "OK\nRan 9 tests in 1s\n\nFAILED (failures=1)\n"
        self.assertEqual(read_suite(out, 1), Suite(9, False, "failures=1"))


def passing(versions: Optional[list[str]] = None, ran: int = 239) -> Report:
    versions = versions or ["3.11.14", "3.15.2"]
    r = Report(SHA, versions, [Step("export", True)])
    for v in versions:
        r.suites[f"tests, Python {v}"] = Suite(ran, True, "skipped=1")
        r.suites[f"tests from the wheel, Python {v}"] = Suite(ran, True, "skipped=1")
    return r


class DescribeTest(unittest.TestCase):
    def test_says_what_ran_how_it_differs_and_the_verdict(self) -> None:
        with mock.patch.object(local_ci, "os_name", return_value="macOS"):
            self.assertEqual(describe(passing()),
                             "Local macOS run of CI's python job: 3.11.14 + 3.15.2, 239 tests each, "
                             "the same from one wheel, mypy on 3.11; OK (skipped=1)")
            self.assertEqual(context(["3.11.14", "3.15.2"]), "local / macOS (3.11, 3.15)")

    def test_different_counts_and_skips_are_shown_apart(self) -> None:
        r = passing()
        r.suites["tests, Python 3.15.2"] = Suite(240, True, "skipped=2")
        d = describe(r)
        self.assertIn("tests 239/240", d)
        self.assertTrue(d.endswith("OK (skipped=1; skipped=2)"), d)

    def test_never_longer_than_github_keeps_and_the_verdict_is_never_cut(self) -> None:
        for n in (3, 8, 19, 60):
            d = describe(passing([f"3.{k}.0" for k in range(11, 11 + n)]))
            self.assertLessEqual(len(d), local_ci.DESCRIPTION_MAX, n)
            self.assertTrue(d.endswith("; OK (skipped=1)"), d)


class PostTest(unittest.TestCase):
    def test_a_failing_run_is_never_posted(self) -> None:
        r = passing()
        r.steps.append(Step("build", False))
        done = subprocess.CompletedProcess([], 0, "success\n", "")
        with mock.patch.object(subprocess, "run", return_value=done) as run:
            with self.assertRaisesRegex(ValueError, "not posted"):
                local_ci.post(r, "o/r")
            empty = Report(SHA, ["3.11.14"])  # no steps at all is not a pass either
            self.assertFalse(empty.ok)
            with self.assertRaises(ValueError):
                local_ci.post(empty, "o/r")
            run.assert_not_called()

    def test_a_passing_run_posts_success_to_the_commit(self) -> None:
        done = subprocess.CompletedProcess([], 0, "success\n", "")
        with mock.patch.object(subprocess, "run", return_value=done) as run:
            self.assertEqual(local_ci.post(passing(), "casazium/raft"), "success")
        args = run.call_args.args[0]
        self.assertEqual(args[:4], ["gh", "api", "-X", "POST"])
        self.assertEqual(args[4], "repos/casazium/raft/statuses/" + SHA)
        self.assertIn("state=success", args)
        self.assertTrue(any(a.startswith("context=local / ") for a in args))

    def test_a_refused_post_is_an_error(self) -> None:
        refused = subprocess.CompletedProcess([], 1, "", "HTTP 422: No commit found")
        with mock.patch.object(subprocess, "run", return_value=refused):
            with self.assertRaisesRegex(RuntimeError, "No commit found"):
                local_ci.post(passing(), "o/r")


class FakeSteps:
    """Stands in for every command run_all runs: each answers as told, so each can be made to fail."""

    def __init__(self, fail: str = "", wheels: int = 1) -> None:
        self.fail = fail  # which step fails: "mypy", "tests-3.15.2", "wheel-3.11.14", "venv", "pip", "build", "crash"...
        self.wheels = wheels
        self.commands: list[list[str]] = []
        self.cwds: list[str] = []
        self.exported: list[str] = []

    def export(self, commit: str, into: str) -> Optional[str]:
        self.exported.append(commit)
        if self.fail == "export":
            return "fatal: not a tree object"
        os.makedirs(os.path.join(into, "python", "tests"))
        return None

    def sh(self, args: list[str], cwd: str, log: str, timeout: float) -> tuple[int, str]:
        self.commands.append(list(args))
        self.cwds.append(cwd)
        if "mypy" in args:
            return (1, "error: x\nFound 1 error") if self.fail == "mypy" else (0, "Success: no issues found")
        if "build" in args:
            os.makedirs(os.path.join(cwd, "dist"), exist_ok=True)
            for n in range(self.wheels):  # a failed build can still leave a wheel behind
                open(os.path.join(cwd, "dist", f"raft_kv-0.1.{n}-py3-none-any.whl"), "w").close()
            return (1, "error") if self.fail == "build" else (0, "")
        if "venv" in args:
            return (1, "") if self.fail == "venv" else (0, "")
        if "pip" in args:
            return (1, "") if self.fail == "pip" else (0, "")
        if "unittest" in args:
            where = "wheel" if "-I" in args else "tests"
            version = args[0].split("@")[-1].split(os.sep)[0] if "@" in args[0] else ""
            if where == "wheel":  # the venv's python: .../wheel-<version>/bin/python
                version = os.path.basename(os.path.dirname(os.path.dirname(args[0])))[len("wheel-"):]
            if self.fail == "crash":
                return 1, "Traceback (most recent call last):\nImportError: x\n"
            if self.fail == f"{where}-{version}":
                return 1, "Ran 239 tests in 1s\n\nFAILED (failures=1)\n"
            return 0, "Ran 239 tests in 1s\n\nOK (skipped=1)\n"
        raise AssertionError(f"unexpected command {args}")


class RunAllTest(unittest.TestCase):
    PYTHONS = ["/py@3.11.14", "/py@3.15.2"]
    VERSIONS = ["3.11.14", "3.15.2"]

    def run_with(self, fake: FakeSteps) -> Report:
        with tempfile.TemporaryDirectory() as work, \
                mock.patch.object(local_ci, "export", side_effect=fake.export), \
                mock.patch.object(local_ci, "sh", side_effect=fake.sh), \
                mock.patch.object(local_ci, "VENV_PYTHON", "/venv/python"):
            r = local_ci.run_all(SHA, self.PYTHONS, self.VERSIONS, os.path.join(work, "w"),
                                 work, 10, lambda s: None)
            # Everything runs in the export of SHA, never in this checkout.
            self.assertEqual(fake.exported, [SHA])
            w = os.path.realpath(os.path.join(work, "w"))
            for cwd in fake.cwds:
                self.assertTrue(os.path.realpath(cwd) == w or os.path.realpath(cwd).startswith(w + os.sep), cwd)
            return r

    def failed(self, r: Report) -> list[str]:
        return [s.name for s in r.steps if not s.ok]

    def test_every_step_passing_is_a_pass(self) -> None:
        fake = FakeSteps()
        r = self.run_with(fake)
        self.assertTrue(r.ok)
        self.assertEqual([s.name for s in r.steps], [
            "export", "mypy", "tests, Python 3.11.14", "tests, Python 3.15.2", "build",
            "tests from the wheel, Python 3.11.14", "tests from the wheel, Python 3.15.2"])
        self.assertEqual(len(r.suites), 4)
        # mypy and the build under .venv; the source suites not isolated, the wheel suites with -I.
        self.assertEqual(sum(c[0] == "/venv/python" for c in fake.commands), 2)
        self.assertEqual(sum("-I" in c for c in fake.commands), 2)

    def test_each_failing_step_fails_the_run(self) -> None:
        for fail, step in [("mypy", "mypy"), ("tests-3.15.2", "tests, Python 3.15.2"),
                           ("wheel-3.11.14", "tests from the wheel, Python 3.11.14")]:
            r = self.run_with(FakeSteps(fail))
            self.assertFalse(r.ok, fail)
            self.assertEqual(self.failed(r), [step], fail)

    def test_a_suite_with_no_verdict_fails_it(self) -> None:
        r = self.run_with(FakeSteps("crash"))
        self.assertFalse(r.ok)
        self.assertEqual(len(self.failed(r)), 4)
        self.assertIn("no unittest verdict", r.steps[2].note)

    def test_a_build_without_exactly_one_wheel_stops_before_the_wheel_suites(self) -> None:
        for fake in (FakeSteps(wheels=0), FakeSteps(wheels=2), FakeSteps("build")):
            r = self.run_with(fake)
            self.assertFalse(r.ok)
            self.assertEqual(r.steps[-1].name, "build")
            self.assertEqual(self.failed(r), ["build"])

    def test_a_wheel_that_will_not_install_fails_its_suite(self) -> None:
        r = self.run_with(FakeSteps("pip"))
        self.assertEqual(self.failed(r), ["tests from the wheel, Python 3.11.14", "tests from the wheel, Python 3.15.2"])

    def test_a_failed_export_runs_nothing(self) -> None:
        fake = FakeSteps("export")
        with mock.patch("shutil.copytree", side_effect=AssertionError("ran past a failed export")):
            r = self.run_with(fake)
        self.assertEqual([(s.name, s.ok) for s in r.steps], [("export", False)])
        self.assertEqual(fake.commands, [])

    def test_a_venv_that_cannot_be_made_fails_its_wheel_suite(self) -> None:
        r = self.run_with(FakeSteps("venv"))
        self.assertFalse(r.ok)
        self.assertEqual(self.failed(r), ["tests from the wheel, Python 3.11.14", "tests from the wheel, Python 3.15.2"])


class MainTest(unittest.TestCase):
    """main() with .venv, git and GitHub replaced, and run_all replaced unless a test says otherwise:
    a test here must never start the real pipeline, whose suite holds this test."""

    def run_main(self, argv: list[str], report: Optional[Report] = None, **patches: Any) -> int:
        defaults: dict[str, Any] = {
            "VENV_PYTHON": sys.executable,
            "resolve_commit": mock.Mock(return_value=SHA),
            "origin_repo": mock.Mock(return_value="o/r"),
            "on_github": mock.Mock(return_value=True),
            "post": mock.Mock(return_value="success"),
            "run_all": mock.Mock(side_effect=AssertionError("the real pipeline must not start"))
            if report is None else mock.Mock(return_value=report),
        }
        defaults.update(patches)
        self.mocks = defaults
        with tempfile.TemporaryDirectory() as logs, mock.patch("sys.stdout"), mock.patch("sys.stderr"), \
                mock.patch.multiple(local_ci, **defaults):
            return local_ci.main([*argv, "--logs", logs])

    def test_usage_errors_exit_2(self) -> None:
        bad = mock.Mock(side_effect=local_ci.Usage("not a commit"))
        self.assertEqual(self.run_main(["--commit", "nope"], resolve_commit=bad), 2)
        self.assertEqual(self.run_main(["--python", sys.executable, "--python", sys.executable]), 2)
        self.assertEqual(self.run_main(["--python", "/nonexistent/python"]), 2)
        self.assertEqual(self.run_main(["--python", "/bin/echo"]), 2)  # answers, but not with a version
        for t in ("0", "-5", "nan", "inf"):
            self.assertEqual(self.run_main(["--python", sys.executable, "--timeout", t]), 2, t)
        self.assertEqual(self.run_main([], VENV_PYTHON="/nonexistent/.venv/bin/python"), 2)

    def test_posting_needs_the_commit_on_github_before_the_run(self) -> None:
        self.assertEqual(self.run_main(["--python", sys.executable, "--post"], report=passing(),
                                       on_github=mock.Mock(return_value=False)), 2)
        self.mocks["run_all"].assert_not_called()
        self.mocks["post"].assert_not_called()

    def test_a_failing_run_exits_1_and_posts_nothing(self) -> None:
        failing = passing()
        failing.steps.append(Step("tests, Python 3.11.14", False))
        self.assertEqual(self.run_main(["--python", sys.executable, "--post"], report=failing), 1)
        self.mocks["post"].assert_not_called()

    def test_a_passing_run_posts_only_when_asked(self) -> None:
        self.assertEqual(self.run_main(["--python", sys.executable], report=passing()), 0)
        self.mocks["post"].assert_not_called()
        self.assertEqual(self.run_main(["--python", sys.executable, "--post"], report=passing()), 0)
        self.mocks["post"].assert_called_once()

    def test_a_post_github_refuses_exits_1(self) -> None:
        self.assertEqual(self.run_main(["--python", sys.executable, "--post"], report=passing(),
                                       post=mock.Mock(side_effect=RuntimeError("HTTP 422"))), 1)

    def test_a_relative_python_is_made_absolute(self) -> None:
        rel = os.path.relpath(sys.executable)
        self.assertEqual(self.run_main(["--python", rel], report=passing()), 0)
        self.assertEqual(self.mocks["run_all"].call_args.args[1], [os.path.abspath(rel)])

    def test_logs_are_kept_on_failure_and_removed_on_success(self) -> None:
        failing = passing()
        failing.steps.append(Step("build", False))
        for report, kept in ((passing(), False), (failing, True)):
            with tempfile.TemporaryDirectory() as parent:
                logs = os.path.join(parent, "logs")
                real = tempfile.mkdtemp

                def mkdtemp(suffix: Optional[str] = None, prefix: Optional[str] = None,
                            dir: Optional[str] = None) -> str:  # only the logs' call
                    return logs if prefix == "raft-local-ci-logs-" else real(suffix, prefix, dir)
                with mock.patch.object(tempfile, "mkdtemp", side_effect=mkdtemp), \
                        mock.patch("sys.stdout"), \
                        mock.patch.multiple(local_ci, VENV_PYTHON=sys.executable,
                                            resolve_commit=mock.Mock(return_value=SHA),
                                            run_all=mock.Mock(return_value=report)):
                    local_ci.main(["--python", sys.executable])
                self.assertEqual(os.path.isdir(logs), kept)


class ShTest(unittest.TestCase):
    def test_output_and_status_are_kept_and_logged(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            code, out = local_ci.sh([sys.executable, "-c", "import sys; print('out'); print('err', file=sys.stderr); sys.exit(3)"],
                                    d, os.path.join(d, "log"), 30)
            self.assertEqual(code, 3)
            self.assertIn("out", out)
            self.assertIn("err", out)
            with open(os.path.join(d, "log")) as f:
                self.assertEqual(f.read(), out)

    def test_a_missing_program_is_a_failed_step_not_a_crash(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            code, out = local_ci.sh(["/nonexistent/prog"], d, os.path.join(d, "log"), 10)
            self.assertEqual(code, 127)
            self.assertIn("/nonexistent/prog", out)

    def test_a_timeout_kills_the_group_and_keeps_what_was_written(self) -> None:
        script = ("import subprocess, sys, time\n"
                  "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
                  "print('child', c.pid, flush=True); print('to stderr', file=sys.stderr, flush=True)\n"
                  "time.sleep(60)\n")
        with tempfile.TemporaryDirectory() as d:
            started = time.monotonic()
            code, out = local_ci.sh([sys.executable, "-c", script], d, os.path.join(d, "log"), 2)
            took = time.monotonic() - started
        self.assertEqual(code, 124)
        # Killing only the direct child would leave its child holding the output pipe, and sh would
        # wait out that child's 60 seconds.
        self.assertLess(took, 20)
        self.assertIn("timed out", out)
        self.assertIn("to stderr", out)
        child = int(out.split("child ")[1].split()[0])
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                os.kill(child, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        else:
            os.kill(child, 9)
            self.fail("the test's child outlived the timeout")


class ExportTest(unittest.TestCase):
    def export(self, archive: "subprocess.CompletedProcess[bytes]",
               untar: "Optional[subprocess.CompletedProcess[bytes]]" = None) -> tuple[Optional[str], list[list[str]]]:
        answers = [archive] + ([untar] if untar else [])
        with mock.patch.object(subprocess, "run", side_effect=answers) as run:
            why = local_ci.export(SHA, "/into")
        return why, [c.args[0] for c in run.call_args_list]

    def test_the_commit_asked_for_is_the_one_exported(self) -> None:
        why, calls = self.export(subprocess.CompletedProcess([], 0, b"tar bytes", b""),
                                 subprocess.CompletedProcess([], 0, b"", b""))
        self.assertIsNone(why)
        self.assertEqual(calls, [["git", "archive", SHA, "python"], ["tar", "-x", "-C", "/into"]])

    def test_each_failure_is_named(self) -> None:
        why, calls = self.export(subprocess.CompletedProcess([], 128, b"", b"fatal: not a tree object"))
        self.assertEqual((why, len(calls)), ("fatal: not a tree object", 1))
        # tar would accept nothing and extract nothing; it must not be asked.
        why, calls = self.export(subprocess.CompletedProcess([], 0, b"", b""),
                                 subprocess.CompletedProcess([], 0, b"", b""))
        self.assertEqual((why, len(calls)), ("git archive gave nothing", 1))
        why, _ = self.export(subprocess.CompletedProcess([], 0, b"tar bytes", b""),
                             subprocess.CompletedProcess([], 2, b"", b"tar: disk full"))
        self.assertEqual(why, "tar: disk full")


class OriginTest(unittest.TestCase):
    def remote(self, url: str) -> str:
        done = subprocess.CompletedProcess([], 0, url + "\n", "")
        with mock.patch.object(subprocess, "run", return_value=done):
            return local_ci.origin_repo()

    def test_https_and_ssh_urls(self) -> None:
        self.assertEqual(self.remote("https://github.com/casazium/raft.git"), "casazium/raft")
        self.assertEqual(self.remote("https://github.com/casazium/raft"), "casazium/raft")
        self.assertEqual(self.remote("git@github.com:casazium/raft.git"), "casazium/raft")

    def test_not_github_is_refused(self) -> None:
        with self.assertRaises(local_ci.Usage):
            self.remote("https://gitlab.com/x/y.git")
        with self.assertRaises(local_ci.Usage):
            self.remote("")

    def test_on_github_asks_for_the_commit_and_wants_it_back(self) -> None:
        with mock.patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0, SHA + "\n", "")) as run:
            self.assertTrue(local_ci.on_github("o/r", SHA))
        self.assertEqual(run.call_args.args[0][:3], ["gh", "api", "repos/o/r/commits/" + SHA])
        self.assertNotIn("POST", run.call_args.args[0])
        with mock.patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 1, "", "404")):
            self.assertFalse(local_ci.on_github("o/r", SHA))
        # GitHub resolves a prefix or a branch to some commit; only the very one counts.
        with mock.patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "b" * 40 + "\n", "")):
            self.assertFalse(local_ci.on_github("o/r", SHA))


if __name__ == "__main__":
    unittest.main()
