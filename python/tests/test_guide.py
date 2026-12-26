"""The first program of README.md does what it says there."""

import os
import re
import subprocess
import sys
import tempfile
import unittest

from .test_transport import free_ports

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # python/
GUIDE = os.path.join(HERE, "README.md")


@unittest.skipUnless(os.path.exists(GUIDE), "the guide is not beside the tests: they run against an installed package")
class GuideTest(unittest.TestCase):
    def test_the_program_to_try_runs_and_goes_on_from_where_it_was(self) -> None:
        with open(GUIDE, encoding="utf-8") as f:
            m = re.search(r"^## Try it\n.*?^```python\n(.*?)^```$", f.read(), re.M | re.S)
        assert m is not None
        ports = "(\"127.0.0.1\", 7000 + i)"
        self.assertEqual(m[1].count(ports), 1)
        program = m[1].replace(ports, f"(\"127.0.0.1\", {free_ports(3)}[i - 1])")  # others may use the guide's
        with tempfile.TemporaryDirectory() as d:
            for want in ((2, 5, 5), (7, 10, 10)):
                ran = subprocess.run([sys.executable, "-c", program], cwd=d, env={**os.environ, "PYTHONPATH": HERE}, capture_output=True, text=True, timeout=60)
                self.assertEqual((ran.returncode, ran.stdout.splitlines()), (0, [f"after a write: {want[0]}", f"with one server stopped: {want[1]}", f"read back: {want[2]}"]), ran.stderr)


if __name__ == "__main__":
    unittest.main()
