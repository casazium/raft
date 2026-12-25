"""The earlier versions of the package that the tests run: every raft_kv-NAME.zip in tests/fixtures, where NAME is a release's X.Y.Z or a commit's hash."""

import os
import re
import zipfile
from typing import Optional

from .cluster import PYTHON_DIR

FIX = os.path.join(PYTHON_DIR, "tests", "fixtures")
RELEASE = re.compile(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)")


def version_in(package: str) -> Optional[str]:
    """The version that a package says it is; None if it says none, as before 2026-12-24."""
    with zipfile.ZipFile(package) as z:
        z.getinfo("raft_kv/server.py")
        if "raft_kv/version.py" not in z.namelist():
            return None
        m = re.search(rb'^__version__ = "(.*)"$', z.read("raft_kv/version.py"), re.M)
        return m[1].decode() if m is not None else None


def packages(where: str = FIX) -> dict[str, tuple[str, Optional[str]]]:
    """Each one's file and the version it says it is. Raises ValueError for one that is empty, or is not the release it is named after."""
    out = {}
    for f in sorted(os.listdir(where)):
        if f.startswith("raft_kv-") and f.endswith(".zip"):
            name, path = f[len("raft_kv-"):-len(".zip")], os.path.join(where, f)
            try:
                says = version_in(path)
            except (zipfile.BadZipFile, KeyError) as e:
                raise ValueError(f"{f} does not hold raft_kv") from e
            if RELEASE.fullmatch(name) and says != name:
                raise ValueError(f"{f} says that it is {says}")
            out[name] = (path, says)
    return out
