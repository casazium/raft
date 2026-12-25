"""The mutants' runner in parts (tests/mutate.py), as .github/workflows/mutants.yml runs them."""

import contextlib
import io
import os
import re
import tempfile
import unittest
from unittest import mock

from . import mutate
from .mutants import MUTANTS, Mutant

WORKFLOW = os.path.join(os.path.dirname(mutate.HERE), ".github", "workflows", "mutants.yml")


class PartTest(unittest.TestCase):
    def ran(self, *argv: str) -> list[str]:
        out = io.StringIO()
        with (mock.patch.object(mutate, "collected", return_value=1), mock.patch.object(mutate, "copy_tree", return_value="x/y"), mock.patch.object(mutate, "apply", return_value=None),
              mock.patch.object(mutate, "run", return_value=set()), mock.patch("shutil.rmtree"), mock.patch("signal.signal"), contextlib.redirect_stdout(out)):
            mutate.main(list(argv))
        return re.findall(r"^(\w+): SURVIVED", out.getvalue(), re.M)

    def test_the_parts_hold_each_mutant_once(self) -> None:
        every = [m.name for m in MUTANTS]
        self.assertEqual(self.ran(), every)
        parts = [self.ran("--part", f"{k}/4") for k in (1, 2, 3, 4)]
        self.assertEqual(sorted(sum(parts, [])), sorted(every))
        self.assertLessEqual(max(map(len, parts)) - min(map(len, parts)), 1)
        self.assertEqual(self.ran("--part", "2/2", *every[:3]), every[1:2])

    def test_a_part_that_makes_no_sense_is_refused(self) -> None:
        for bad in ("", "1", "0/4", "5/4", "1/0", "a/4", "1/", "-1/4"):
            with self.subTest(part=bad), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as e:
                mutate.main([f"--part={bad}"])
            self.assertEqual(e.exception.code, 2)

    @unittest.skipUnless(os.path.exists(WORKFLOW), "a copy of python/ alone")
    def test_the_workflow_runs_every_part(self) -> None:
        with open(WORKFLOW) as f:
            text = f.read()
        parts = re.findall(r"^ +part: \[([\d, ]+)\]$", text, re.M)
        of = re.findall(r"--part \$\{\{ matrix\.part \}\}/(\d+)$", text, re.M)
        self.assertEqual((len(parts), len(of)), (1, 1))
        self.assertEqual([int(x) for x in parts[0].split(",")], list(range(1, int(of[0]) + 1)))


class PlantTest(unittest.TestCase):
    def test_a_page_is_no_program(self) -> None:
        """A bug can be planted in a page, which no compiler takes; one in a program that no longer compiles is still refused."""
        with tempfile.TemporaryDirectory() as root:
            for name in ("page.md", "program.py"):
                with open(os.path.join(root, name), "w") as f:
                    f.write("x = 1\n")
            why = {name: mutate.apply(root, Mutant("m", name, (("x = 1", "Do not do it."),), (), "")) for name in ("page.md", "program.py")}
            self.assertIsNone(why["page.md"])
            self.assertIn("does not compile", why["program.py"] or "")
            with open(os.path.join(root, "page.md")) as f:
                self.assertEqual(f.read(), "Do not do it.\n")
