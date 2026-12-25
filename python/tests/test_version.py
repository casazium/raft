"""What a version says of itself, and that the changelog says the same (README.md, "Versions and support"); and that this one opens what earlier ones wrote."""

import copy
import json
import os
import re
import subprocess
import sys
import tempfile
import tomllib
import unittest
import zipfile
from datetime import date
from typing import Collection, Optional

from raft_kv import __version__, storage, transport
from raft_kv.backup import VERSION, read_backup, restore
from raft_kv.storage import Storage

from .cluster import PYTHON_DIR
from .earlier import FIX, RELEASE, packages
from .test_admin import run

CHANGELOG = os.path.join(PYTHON_DIR, "CHANGELOG.md")
_VERSION = re.compile(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(\.dev0)?")
_HEADING = re.compile(r"(\d+\.\d+\.\d+) \((not released|\d{4}-\d\d-\d\d)\)")


def wrong(changelog: str, version: str, says: str, have: Collection[str]) -> Optional[str]:
    """What the changelog has wrong, if anything: for a package of this version that says this of itself, with the packages of those versions to test upgrades from."""
    m = _VERSION.fullmatch(version)
    if m is None:
        return f"{version} is not X.Y.Z or X.Y.Z.dev0"
    sections = [s.partition("\n") for s in changelog.split("\n## ")[1:]]
    heads = [_HEADING.fullmatch(h) for h, _, _ in sections]
    if not heads or None in heads:
        return "a heading is not X.Y.Z (YYYY-MM-DD) or X.Y.Z (not released)"
    found = [(h[1], h[2]) for h in heads if h is not None]
    if found[0][0] != version.removesuffix(".dev0"):
        return f"it begins with {found[0][0]}, not {version}"
    if (found[0][1] == "not released") != (m[4] is not None):
        return f"{version} is {found[0][1]}"
    if any(when == "not released" for _, when in found[1:]):
        return "an earlier version is not released"
    numbers = [tuple(map(int, v.split("."))) for v, _ in found]
    if numbers != sorted(set(numbers), reverse=True):
        return "the versions are not newest first"
    try:
        days = [date.fromisoformat(when) for _, when in found if when != "not released"]
    except ValueError as e:
        return f"a date: {e}"
    if days != sorted(days, reverse=True):
        return "a version is dated before the one before it"
    if not sections[0][2].startswith(f"\n{says}\n"):
        return f"{found[0][0]} does not begin with: {says}"
    if len(sections) > 1 and numbers[0][:2] == numbers[1][:2] and not sections[1][2].startswith(f"\n{says}\n"):
        return f"{found[0][0]} is a patch, and opens or speaks something else than {found[1][0]}"
    for (v, _), (_, _, text) in zip(found, sections):
        if "\n**Upgrading" not in text:
            return f"{v} does not say what upgrading to it needs"
    earlier = {v for v, _ in found[1:]}
    if missing := earlier - set(have):
        return f"no package of {', '.join(sorted(missing))} in tests/fixtures"
    if more := {v for v in have if RELEASE.fullmatch(v)} - earlier:
        return f"it lacks {', '.join(sorted(more))}, which has a package"
    return None


class VersionTest(unittest.TestCase):
    def says(self) -> str:
        code, out, err = run("--version")
        self.assertEqual((code, err), (0, ""))
        name, _, rest = out.strip().partition(": ")
        self.assertEqual(name, f"raft_kv {__version__}")
        return rest[0].upper() + rest[1:] + "."

    def test_it_says_what_it_opens_and_speaks(self) -> None:
        self.assertEqual(self.says(), f"Opens data directories in formats 1 to {storage.FORMAT} and backups of kind {VERSION}; "
                         f"speaks protocol {transport.HELLO_VERSION}, or {transport.TLS_VERSION} with TLS.")

    @unittest.skipUnless(os.path.exists(CHANGELOG), "the changelog is not beside the tests: they run against an installed package")
    def test_the_changelog_says_the_same(self) -> None:
        with open(CHANGELOG, encoding="utf-8") as f:
            self.assertIsNone(wrong(f.read(), __version__, self.says(), packages()))

    @unittest.skipUnless(os.path.exists(CHANGELOG), "the package's own files are not beside the tests")
    def test_the_package_is_built_with_them(self) -> None:
        with open(os.path.join(PYTHON_DIR, "pyproject.toml"), "rb") as f:
            project = tomllib.load(f)
        self.assertEqual((project["project"]["dynamic"], project["tool"]["setuptools"]["dynamic"]["version"]), (["version"], {"attr": "raft_kv.version.__version__"}))
        with open(os.path.join(PYTHON_DIR, "MANIFEST.in"), encoding="utf-8") as g:
            self.assertIn("include CHANGELOG.md OPERATIONS.md THREAT_MODEL.md\n", g.readlines())

    def test_what_is_wrong_with_a_changelog_is_found(self) -> None:
        def log(*heads: str, says: str = "Opens 1.", before: str = "Opens 1.", more: str = "**Upgrading**: nothing.") -> str:
            return "# Changelog\n" + "".join(f"\n## {h}\n\n{before if k else says}\n\n- text\n\n{more}\n" for k, h in enumerate(heads))

        old, both = ("0.2.0 (2027-02-01)", "0.1.0 (2027-01-01)"), ("0.1.0", "0.2.0", "fed3025")
        first, new = "0.1.0 (not released)", "0.3.0 (not released)"
        for ok, version, have in (
                (log(first), "0.1.0.dev0", ("fed3025",)), (log("0.1.0 (2027-01-01)"), "0.1.0", ()), (log("0.10.0 (not released)", *old), "0.10.0.dev0", both),
                (log("0.2.1 (2027-02-01)", *old), "0.2.1", both), (log(new, *old, before="Opens 0."), "0.3.0.dev0", both)):
            self.assertIsNone(wrong(ok, version, "Opens 1.", have))
        for changelog, version, have, why in (
                (log(first), "0.1", (), "is not X.Y.Z"),
                (log(first), "0.01.0.dev0", (), "is not X.Y.Z"),
                (log(first), "0.1.0.dev1", (), "is not X.Y.Z"),
                ("# Changelog\n", "0.1.0", (), "a heading"),
                (log("0.1.0"), "0.1.0", (), "a heading"),
                (log(new, "older"), "0.3.0.dev0", (), "a heading"),
                (log("0.2.0 (not released)"), "0.3.0.dev0", (), "begins with 0.2.0"),
                (log(first), "0.1.0", (), "0.1.0 is not released"),
                (log("0.1.0 (2027-01-01)"), "0.1.0.dev0", (), "0.1.0.dev0 is 2027-01-01"),
                (log(new, "0.2.0 (not released)"), "0.3.0.dev0", both, "an earlier"),
                (log(new, *reversed(old)), "0.3.0.dev0", both, "newest first"),
                (log("0.2.0 (2027-02-01)", "0.2.0 (2027-01-01)"), "0.2.0", both, "newest first"),
                (log("0.1.0 (2027-13-01)"), "0.1.0", (), "a date"),
                (log("0.3.0 (2027-01-31)", *old), "0.3.0", both, "dated before"),
                (log(first, says="Opens 2."), "0.1.0.dev0", (), "does not begin with: Opens 1."),
                (log("0.2.1 (not released)", *old, before="Opens 0."), "0.2.1.dev0", both, "0.2.1 is a patch"),
                (log(first, more=""), "0.1.0.dev0", (), "what upgrading"),
                (log(new, *old), "0.3.0.dev0", ("0.2.0",), "no package of 0.1.0 in"),
                (log(new, old[0]), "0.3.0.dev0", both, "lacks 0.1.0")):
            with self.subTest(why=why, version=version):
                self.assertIn(why, wrong(changelog, version, "Opens 1.", have) or "nothing")

    def test_a_package_is_what_its_name_says(self) -> None:
        self.assertEqual({k: v for k, (_, v) in packages().items() if not RELEASE.fullmatch(k)}, {"86855f0": None, "fed3025": None})
        with tempfile.TemporaryDirectory() as d:
            def put(name: str, **files: str) -> None:
                with zipfile.ZipFile(os.path.join(d, name), "w") as z:
                    for f, text in files.items():
                        z.writestr(f"raft_kv/{f}.py", text)

            put("raft_kv-0.1.0.zip", server="", version='"""Text."""\n\n__version__ = "0.1.0"\n')
            put("raft_kv-abc1234.zip", server="", version='__version__ = "0.2.0.dev0"\n')
            put("other.zip")
            self.assertEqual({k: v for k, (_, v) in packages(d).items()}, {"0.1.0": "0.1.0", "abc1234": "0.2.0.dev0"})
            for files, why in (({"server": "", "version": '__version__ = "0.2.0.dev0"\n'}, "says that it is 0.2.0.dev0"), ({"server": ""}, "says that it is None"),
                               ({}, "does not hold raft_kv"), ({"version": '__version__ = "0.2.0"\n'}, "does not hold raft_kv")):
                put("raft_kv-0.2.0.zip", **files)
                with self.assertRaisesRegex(ValueError, f"raft_kv-0.2.0.zip {why}"):
                    packages(d)
            with open(os.path.join(d, "raft_kv-0.2.0.zip"), "wb"):  # what `git archive` leaves where it finds no such path
                pass
            with self.assertRaisesRegex(ValueError, "does not hold raft_kv"):
                packages(d)


#: What an earlier package is run with: it writes the directories it can (argv: where), and prints for each its server, its cluster and the state it says it has.
WRITER = """
import json, os, sys
from raft_kv import storage
from raft_kv.storage import Storage, init_directory
assert ".zip" in storage.__file__, storage.__file__
root, said = sys.argv[1], {}
owned, address = {"register": {"max": 5, "owner": "ann", "each": 1}}, {"address": {"server": 4, "peer": ["h", 1], "client": None}}
def entries(at, *commands):
    return {"log": {"from": at, "entries": [{"term": 3, "command": c} for c in commands]}}
def write(name, sessions, last, **data):
    path = os.path.join(root, name)
    init_directory(path, 1, "fsync", "old")
    s = Storage(path, 1, "fsync", "old")
    s.open()
    s.promise(700)
    s.persist({"termVote": {"currentTerm": 3, "votedFor": 2}, **entries(1, None, {"command": "a"})})
    s.persist({"snapshot": {"lastIncludedIndex": 2, "lastIncludedTerm": 3, "config": [1, 2], "data": {"app": "held", "issued": 4, "now": 9, "sessions": sessions, **data}}})
    s.persist(entries(3, last))
    s.sync()
    s.close()
    again(name, 1, "old")
def again(name, id, cluster):
    s = Storage(os.path.join(root, name), id, "fsync", cluster)
    said[name] = [id, cluster, s.open(), s.promised, s.dir_id]
    s.close()
write("plain", [["4", 1, {"ok": 1}, 8]], {"command": "b"})
write("owned", [["4", 1, {"ok": 1}, 8, "ann"]], owned)
if storage.FORMAT >= 4:
    from raft_kv.backup import backup, restore
    write("address", [], address)
    write("address held", [], {"command": "b"}, addresses=[address["address"]])
    for name in ("plain", "owned", "address held"):
        file = os.path.join(root, name + " file")
        backup(os.path.join(root, name), file, "fsync")
        restore(file, os.path.join(root, name + " restored"), 9, "new", "fsync")
        again(name + " restored", 9, "new")
print(json.dumps(said))
"""
#: The format each is in once this version has opened it.
FORMATS = {"plain": 2, "owned": 3, "address": 4, "address held": 4, "plain restored": 4, "owned restored": 4, "address held restored": 4}


class EarlierFilesTest(unittest.TestCase):
    """README.md: a version opens the data directories and backups of every earlier one. Format 1 is in test_storage.py, from d7285c7."""

    def format(self, path: str) -> int:
        newest = max((f for f in os.listdir(path) if f.startswith("checkpoint-")), key=lambda f: int(f.rpartition("-")[2]))
        with open(os.path.join(path, newest), "rb") as f:
            return int(json.loads(f.read()[12:])["format"])

    def opened(self, path: str, id: int, cluster: str) -> list[object]:
        s = Storage(path, id, "fsync", cluster)
        try:
            state = s.open()
            self.assertEqual(s.format, self.format(path))
            return [id, cluster, state, s.promised, s.dir_id]
        finally:
            s.close()

    def test_directories_and_backups_of_earlier_versions_open(self) -> None:
        for version, (package, _) in packages().items():
            with tempfile.TemporaryDirectory() as root:
                code = f"import sys; sys.path.insert(0, {package!r})\n{WRITER}"
                r = subprocess.run([sys.executable, "-c", code, root], capture_output=True, text=True, cwd=root, timeout=60)
                self.assertEqual((r.returncode, r.stderr), (0, ""))
                said = json.loads(r.stdout)
                self.assertEqual(set(said), {"plain", "owned"} if version == "86855f0" else set(FORMATS))
                for name, was in said.items():
                    with self.subTest(version=version, directory=name):
                        path = os.path.join(root, name)
                        # Opening raises no format, so the earlier version can have it back; but fed3025 did not say that it held an address.
                        self.assertEqual(self.format(path), 2 if version == "fed3025" and name in ("address", "address held") else FORMATS[name])
                        self.assertEqual(self.opened(path, was[0], was[1]), was)
                        self.assertEqual(self.format(path), FORMATS[name])
                    if os.path.exists(file := os.path.join(root, f"{name} file")):
                        with self.subTest(version=version, backup=name):
                            self.assertEqual((read_backup(file).index, read_backup(file).cluster), (2, "old"))
                            restore(file, os.path.join(root, f"{name} again"), 9, "new", "fsync")
                            state, theirs = self.opened(os.path.join(root, f"{name} again"), 9, "new")[2], copy.deepcopy(said[f"{name} restored"][2])
                            assert isinstance(state, dict)
                            for drawn in ("origin", "issued"):  # by lot, as each is a cluster of its own
                                self.assertNotEqual(state["snapshot"]["data"].pop(drawn), theirs["snapshot"]["data"].pop(drawn))
                            self.assertEqual(state, theirs)
