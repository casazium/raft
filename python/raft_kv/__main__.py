"""python -m raft_kv init DIR ID: make DIR the data directory of server ID, which must never have run.

Run it once, when the server is provisioned, never on every start: a server refuses a directory
that was not made this way and holds no data, since it cannot tell it from one whose data was lost
(DECISIONS.md, "A directory is made, not found").
"""

from __future__ import annotations

import argparse
import sys
from typing import Optional, Sequence

from .storage import SYNC_MODES, StorageError, init_directory


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m raft_kv")
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init", help="make the data directory of a server that has never run")
    init.add_argument("dir")
    init.add_argument("id", type=int)
    init.add_argument("--sync-mode", choices=SYNC_MODES, default="full")
    a = parser.parse_args(argv)
    if a.id < 0:  # ids go on the wire as natural numbers (raft_kv.wire)
        parser.error(f"id must be 0 or more, not {a.id}")
    try:
        dir_id = init_directory(a.dir, a.id, a.sync_mode)
    except (StorageError, OSError) as e:
        print(f"python -m raft_kv: {e}", file=sys.stderr)
        return 1
    print(f"initialized {a.dir} for server {a.id} (directory id {dir_id})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
