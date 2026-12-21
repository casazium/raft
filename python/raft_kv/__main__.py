"""python -m raft_kv init DIR ID [--cluster NAME]: make DIR the data directory of server ID, which must
never have run.

Run it once, when the server is provisioned, never on every start: a server refuses a directory
that was not made this way and holds no data, since it cannot tell it from one whose data was lost
(DECISIONS.md, "A directory is made, not found"). NAME is the cluster's, the same for every server in
it: servers that have one refuse those of another (DECISIONS.md, "A cluster's name").

python -m raft_kv name DIR ID NAME [--from OLD]: give the directory of server ID, stopped, its cluster's
name, or change one given by mistake.
"""

from __future__ import annotations

import argparse
import sys
from typing import Optional, Sequence

from .storage import SYNC_MODES, StorageError, init_directory, name_directory


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m raft_kv")
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init", help="make the data directory of a server that has never run")
    init.add_argument("dir")
    init.add_argument("id", type=int)
    init.add_argument("--cluster", metavar="NAME", help="the cluster's name, the same for each of its servers "
                      "and for no other cluster's (1 to 64 of A-Z a-z 0-9 . _ -)")
    name = sub.add_parser("name", help="give a stopped server's data directory its cluster's name")
    name.add_argument("dir")
    name.add_argument("id", type=int)
    name.add_argument("cluster", metavar="name")
    name.add_argument("--from", dest="old", metavar="OLD", help="the name it has, to change one given by mistake")
    for p in (init, name):
        p.add_argument("--sync-mode", choices=SYNC_MODES, default="full")
    a = parser.parse_args(argv)
    if a.id < 0:  # ids go on the wire as natural numbers (raft_kv.wire)
        parser.error(f"id must be 0 or more, not {a.id}")
    try:
        if a.command == "name":
            name_directory(a.dir, a.id, a.cluster, a.old, a.sync_mode)
            print(f"{a.dir} belongs to cluster {a.cluster}")
            return 0
        dir_id = init_directory(a.dir, a.id, a.sync_mode, a.cluster)
    except ValueError as e:
        parser.error(str(e))
    except (StorageError, OSError) as e:
        print(f"python -m raft_kv: {e}", file=sys.stderr)
        return 1
    of = f" of cluster {a.cluster}" if a.cluster is not None else ""
    print(f"initialized {a.dir} for server {a.id}{of} (directory id {dir_id})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
