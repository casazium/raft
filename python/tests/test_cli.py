"""python -m raft_kv init: the one step that makes a data directory (DECISIONS.md, "A directory is
made, not found")."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from raft_kv.__main__ import main
from raft_kv.storage import Storage, StorageError, read_frames


class CliTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp()

    def tearDown(self) -> None:
        shutil.rmtree(self.root, True)

    def run_main(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = main(list(argv))
            except SystemExit as e:  # argparse
                code = int(e.code or 0)
        return code, out.getvalue(), err.getvalue()

    def identity(self, d: str) -> dict[str, object]:
        with open(os.path.join(d, "IDENTITY"), "rb") as f:
            doc = json.loads(read_frames(f.read())[0][0])
        assert isinstance(doc, dict)
        return doc

    def test_init_makes_a_directory_a_server_opens_and_says_so(self) -> None:
        d = os.path.join(self.root, "n", "3")
        code, out, err = self.run_main("init", d, "3", "--sync-mode", "fsync")
        self.assertEqual((code, err), (0, ""))
        doc = self.identity(d)
        self.assertEqual(out, f"initialized {d} for server 3 (directory id {doc['dir']})\n")
        self.assertEqual(doc["node"], 3)
        st = Storage(d, 3, "fsync")
        self.assertIsNone(st.open())
        self.assertEqual(st.dir_id, doc["dir"])
        st.close()
        # Node 0 is a node id like any other.
        self.assertEqual(self.run_main("init", os.path.join(self.root, "zero"), "0", "--sync-mode", "fsync")[0], 0)

    def test_init_twice_or_on_a_full_directory_fails_and_changes_nothing(self) -> None:
        d = os.path.join(self.root, "1")
        self.assertEqual(self.run_main("init", d, "1", "--sync-mode", "fsync")[0], 0)
        before = self.identity(d)
        code, out, err = self.run_main("init", d, "1", "--sync-mode", "fsync")
        self.assertEqual((code, out), (1, ""))
        self.assertEqual(err, f"python -m raft_kv: {d} is initialized already: not initializing it again\n")
        self.assertEqual(self.identity(d), before)
        # Under another id too: it is the directory that is taken, not the id.
        self.assertEqual(self.run_main("init", d, "2", "--sync-mode", "fsync")[0], 1)
        self.assertEqual(self.identity(d), before)
        home = os.path.join(self.root, "home")
        os.makedirs(home)
        open(os.path.join(home, "notes.txt"), "w").close()
        code, out, err = self.run_main("init", home, "1")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("is not empty (notes.txt): not initializing it", err)
        self.assertEqual(sorted(os.listdir(home)), ["LOCK", "notes.txt"])  # no IDENTITY put among them

    def test_the_sync_mode_is_passed_on_and_full_by_default(self) -> None:
        d = os.path.join(self.root, "m")
        with mock.patch("raft_kv.__main__.init_directory", return_value="0" * 32) as made:
            self.assertEqual(self.run_main("init", d, "4")[0], 0)
            self.assertEqual(self.run_main("init", d, "4", "--sync-mode", "fsync")[0], 0)
            self.assertEqual(self.run_main("init", d, "4", "--sync-mode", "full")[0], 0)
        self.assertEqual([c.args for c in made.call_args_list], [(d, 4, "full", None), (d, 4, "fsync", None), (d, 4, "full", None)])

    def test_a_cluster_name_is_written_and_said_and_a_bad_one_refused_before_anything_is_made(self) -> None:
        d = os.path.join(self.root, "c")
        for bad in ("", "a b", "x" * 65, ".."):
            code, out, err = self.run_main("init", d, "2", "--sync-mode", "fsync", "--cluster", bad)
            self.assertEqual((code, out), (2, ""))
            self.assertIn(f"error: a cluster's name is 1 to 64 of A-Z a-z 0-9 . _ -, a letter or digit first, not {bad!r}"[:90], err)
            self.assertFalse(os.path.exists(d))
        code, out, err = self.run_main("init", d, "2", "--sync-mode", "fsync", "--cluster", "orders")
        doc = self.identity(d)
        self.assertEqual((code, err, doc["cluster"]), (0, "", "orders"))
        self.assertEqual(out, f"initialized {d} for server 2 of cluster orders (directory id {doc['dir']})\n")

    def test_name_names_a_directory_and_changes_a_name_given_by_mistake(self) -> None:
        d = os.path.join(self.root, "c")
        sync = ("--sync-mode", "fsync")
        code, out, err = self.run_main("name", d, "2", "ordres", *sync)
        self.assertEqual((code, out), (1, ""))
        self.assertIn("is not initialized", err)
        self.assertEqual(self.run_main("init", d, "2", *sync)[0], 0)
        said = f"{d} belongs to cluster"
        self.assertEqual(self.run_main("name", d, "2", "ordres", *sync), (0, f"{said} ordres\n", ""))
        code, out, err = self.run_main("name", d, "2", "orders", *sync)
        self.assertEqual((code, out), (1, ""))
        self.assertTrue(err.startswith(f"python -m raft_kv: {said} ordres. "), err)
        self.assertEqual(self.run_main("name", d, "2", "orders", "--from", "ordres", *sync), (0, f"{said} orders\n", ""))
        self.assertEqual(self.identity(d)["cluster"], "orders")
        self.assertEqual(self.run_main("name", d, "2", "a b", *sync)[0], 2)
        self.assertEqual(self.run_main("name", d, "-2", "a", *sync)[0], 2)
        with mock.patch("raft_kv.__main__.name_directory") as named:
            self.assertEqual(self.run_main("name", d, "2", "orders")[0], 0)
        named.assert_called_once_with(d, 2, "orders", None, "full")

    def test_an_os_error_is_reported_not_raised(self) -> None:
        blocker = os.path.join(self.root, "file")
        open(blocker, "w").close()
        code, out, err = self.run_main("init", os.path.join(blocker, "under"), "1")  # a file in the way
        self.assertEqual((code, out), (1, ""))
        self.assertTrue(err.startswith("python -m raft_kv: "), err)
        self.assertIn("Not a directory", err)

    def test_bad_arguments_are_refused_before_anything_is_made(self) -> None:
        d = os.path.join(self.root, "x")
        for argv, says in [
            ((), "the following arguments are required: command"),
            (("init",), "the following arguments are required: dir, id"),
            (("init", d), "the following arguments are required: id"),
            (("init", d, "one"), "argument id: invalid int value: 'one'"),
            (("init", d, "1.5"), "argument id: invalid int value: '1.5'"),
            (("init", d, "-1"), "id must be 0 or more, not -1"),
            (("init", d, "1", "--sync-mode", "never"), "argument --sync-mode: invalid choice: 'never'"),
            (("start", d, "1"), "argument command: invalid choice: 'start'"),
            (("init", d, "1", "extra"), "unrecognized arguments: extra"),
        ]:
            with self.subTest(argv=argv):
                code, out, err = self.run_main(*argv)
                self.assertEqual((code, out), (2, ""))
                self.assertIn(says, err)
                self.assertFalse(os.path.exists(d))

    def test_python_dash_m_runs_it(self) -> None:
        d = os.path.join(self.root, "proc")
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        env = {**os.environ, "PYTHONPATH": here}
        done = subprocess.run([sys.executable, "-m", "raft_kv", "init", d, "5", "--sync-mode", "fsync"],
                              capture_output=True, text=True, env=env, cwd=self.root, timeout=60)
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        self.assertTrue(done.stdout.startswith(f"initialized {d} for server 5 (directory id "))
        again = subprocess.run([sys.executable, "-m", "raft_kv", "init", d, "5"],
                               capture_output=True, text=True, env=env, cwd=self.root, timeout=60)
        self.assertEqual(again.returncode, 1)
        self.assertIn("initialized already", again.stderr)
        with self.assertRaises(StorageError):  # and a server under another id refuses it
            Storage(d, 6, "fsync").open()


if __name__ == "__main__":
    unittest.main()
