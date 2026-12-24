"""python -m raft_kv init DIR ID [--cluster NAME]: make DIR the data directory of server ID, which must
never have run.

Run it once, when the server is provisioned, never on every start: a server refuses a directory
that was not made this way and holds no data, since it cannot tell it from one whose data was lost
(DECISIONS.md, "A directory is made, not found"). NAME is the cluster's, the same for every server in
it: servers that have one refuse those of another (DECISIONS.md, "A cluster's name").

python -m raft_kv name DIR ID NAME [--from OLD]: give the directory of server ID, stopped, its cluster's
name, or change one given by mistake.

python -m raft_kv status|add|remove|transfer [ID] --servers HOST:PORT,... [--cert F --key F --ca F]: ask the running servers how
they are; or have their leader catch a new server up and make it a voter, take a voter out, or hand over to another. Only for
those the servers take as `admins` (raft_kv.admin). Exits 0 once it is done, 1 if it was refused, was lost or (status) something
is wrong, 2 for bad arguments, and 3 if it is not known to be done.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from typing import Any, Optional, Sequence, Union

from .admin import Admin, leading
from .errors import OutcomeUnknown, RaftError
from .storage import SYNC_MODES, StorageError, init_directory, name_directory
from .tls import TLS


def _servers(text: str) -> list[tuple[str, int]]:
    out = []
    for one in text.split(","):
        host, _, port = one.strip().rpartition(":")
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]  # IPv6
        if not host or not (port.isascii() and port.isdigit() and 0 < int(port) < 65536):
            raise argparse.ArgumentTypeError(f"{one!r} is not HOST:PORT")
        out.append((host, int(port)))
    return out


def _one(text: str) -> tuple[str, int]:
    at = _servers(text)
    if len(at) != 1:
        raise argparse.ArgumentTypeError(f"{text!r} is not one HOST:PORT")
    return at[0]


def _plain(text: str) -> str:
    """What came from a server, with nothing in it that moves a terminal's cursor."""
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in text)


def _ids(ids: Sequence[Any]) -> str:
    return ", ".join(map(str, ids))


def _show(said: Sequence[tuple[tuple[str, int], Union[dict[str, Any], Exception]]]) -> tuple[list[str], bool]:
    """A line for each server and what the leader says of the cluster, and whether all is well."""
    rows: list[tuple[str, ...]] = [("server", "address", "role", "term", "log", "commit", "applied", "snapshot", "")]
    well = True
    led = leading(s for _, s in said if isinstance(s, dict))
    for (host, port), s in said:
        at = f"{host}:{port}"
        if not isinstance(s, dict):
            well = False
            rows.append(("?", at, "-", "-", "-", "-", "-", "-", f"no status: {str(s) or type(s).__name__}"))
            continue
        well = well and s["ready"]
        note = "ready" if s["ready"] else "NOT READY: " + "; ".join(s["why"])
        if led is not None and s["id"] not in led["voters"]:
            note += ", being caught up" if s["id"] == led["catching_up"] else ", not a voter"
        rows.append((*(str(x) for x in (s["id"], at, s["role"], s["term"], s["last_log"], s["commit"], s["applied"], s["snapshot"])), note))
    wide = [max(len(r[i]) for r in rows) for i in range(8)]
    out = ["  ".join([*(r[i].ljust(wide[i]) for i in range(8)), r[8]]).rstrip() for r in rows]
    if led is None:
        return [*out, "no server says that it leads"], False
    out.append(f"voters {_ids(led['voters'])}{'' if led['voters_committed'] else ' (not committed yet)'}, as server {led['id']} has them, which leads"
               + (f" cluster {led['cluster']}" if led["cluster"] else ""))
    quiet = [i for i in led["voters"] if i != led["id"] and (led["silent"].get(str(i)) is None or led["silent"][str(i)] > 2)]
    if quiet:
        out.append(f"server {led['id']} does not hear {_ids(quiet)}: {len(led['voters']) - len(quiet)} of {len(led['voters'])} voters are there, "
                   f"and {len(led['voters']) // 2 + 1} are needed")
    if led["catching_up"] is not None:
        i = led["catching_up"]
        out.append(f"server {i} is being caught up: it holds {led['match'].get(str(i), 0)} of {led['last_log']} entries")
    if led["transferring_to"] is not None:
        out.append(f"server {led['id']} is handing over to server {led['transferring_to']}")
    return out, well and not quiet


async def _administer(a: argparse.Namespace, tls: Optional[TLS]) -> int:
    async with Admin(a.servers, tls=tls) as admin:
        if a.command == "status":
            said = await admin.status()
            lines, well = _show(said)
            if a.json:
                print(json.dumps([{"address": list(at), **(s if isinstance(s, dict) else {"error": str(s) or type(s).__name__})} for at, s in said]))
            else:
                print("\n".join(map(_plain, lines)))
            return 0 if well else 1
        if a.command == "add":
            await admin.add(a.id, a.timeout, a.at, a.clients_at)
        else:
            await getattr(admin, a.command)(a.id, a.timeout)
        print({"add": f"server {a.id} is a voter", "remove": f"server {a.id} is no longer a voter, and still runs: stop it",
               "transfer": f"server {a.id} leads"}[a.command])
        return 0


def _seconds(text: str) -> float:
    v = float(text)
    if not 0 < v < 1e6:
        raise ValueError(text)
    return v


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
    for command, does in (("status", "ask the servers how they are"), ("add", "catch a new, running server up and make it a voter"),
                          ("remove", "take a voter out"), ("transfer", "have another voter lead")):
        p = sub.add_parser(command, help=does)
        if command == "status":
            p.add_argument("--json", action="store_true", help="all that they say, as JSON")
        else:
            p.add_argument("id", type=int)
            p.add_argument("--timeout", type=_seconds, default=60.0, metavar="S", help="seconds to wait until it is done (60)")
        if command == "add":
            p.add_argument("--at", type=_one, metavar="HOST:PORT", help="where the new server's peers reach it, if the others were not started with that")
            p.add_argument("--clients-at", type=_one, metavar="HOST:PORT", help="and its clients, if those have a port of their own")
        p.add_argument("--servers", type=_servers, required=True, metavar="HOST:PORT,...", help="where the servers take clients")
        for f, what in (("cert", "this client's certificate"), ("key", "its key"), ("ca", "the CA of the servers' certificates")):
            p.add_argument(f"--{f}", metavar="FILE", help=f"{what}, for servers with TLS")
    a = parser.parse_args(argv)
    if a.command != "status" and a.id < 0:  # ids go on the wire as natural numbers (raft_kv.wire)
        parser.error(f"id must be 0 or more, not {a.id}")
    if a.command == "add" and a.clients_at is not None and a.at is None:
        parser.error("--clients-at goes with --at")
    try:
        if a.command not in ("init", "name"):
            files = [f for f in (a.cert, a.key, a.ca) if f is not None]
            if len(files) not in (0, 3):
                parser.error("--cert, --key and --ca go together")
            return asyncio.run(_administer(a, TLS(*files) if files else None))
        if a.command == "name":
            name_directory(a.dir, a.id, a.cluster, a.old, a.sync_mode)
            print(f"{a.dir} belongs to cluster {a.cluster}")
            return 0
        dir_id = init_directory(a.dir, a.id, a.sync_mode, a.cluster)
    except ValueError as e:
        parser.error(str(e))
    except KeyboardInterrupt:
        print("python -m raft_kv: stopped waiting. A change that was asked for may still be made: see status", file=sys.stderr)
        return 130
    except RaftError as e:
        print(_plain(f"python -m raft_kv: {e}"), file=sys.stderr)
        return 3 if isinstance(e, OutcomeUnknown) else 1
    except (StorageError, OSError) as e:
        print(f"python -m raft_kv: {e}", file=sys.stderr)
        return 1
    of = f" of cluster {a.cluster}" if a.cluster is not None else ""
    print(f"initialized {a.dir} for server {a.id}{of} (directory id {dir_id})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
