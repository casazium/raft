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

python -m raft_kv snapshot ID --servers ... [--stale] [--leading]: have server ID write a snapshot of all that was answered so far to its disk.
python -m raft_kv backup DIR FILE: copy the newest snapshot in a server's directory, running or not, to FILE. On its machine.
python -m raft_kv restore FILE DIR ID --cluster NAME: make DIR the directory of server ID, the one voter of a new cluster that
begins with what FILE holds (raft_kv.backup).

python -m raft_kv --version: this version, the data directories and backups it opens, and the protocol it speaks.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from typing import Any, Optional, Sequence, Union

from .admin import Admin, leading
from .backup import VERSION, backup, restore
from .errors import OutcomeUnknown, RaftError
from .events import about, amount, when
from .storage import FORMAT, SYNC_MODES, StorageError, init_directory, name_directory
from .tls import TLS
from .transport import HELLO_VERSION, TLS_VERSION
from .version import __version__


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
    runs: dict[Optional[str], list[int]] = {}
    for _, s in said:
        if isinstance(s, dict):
            runs.setdefault(s.get("version"), []).append(s["id"])
    if len(runs) > 1:  # as in the middle of an upgrade, which is no fault
        out.append("versions differ: " + "; ".join(f"{v or 'one too old to say'} on {_ids(ids)}" for v, ids in runs.items()))
    formats: dict[int, list[int]] = {}
    for _, s in said:
        if isinstance(s, dict) and s.get("format") is not None:
            formats.setdefault(s["format"], []).append(s["id"])
    if formats:  # what a version must open to be put back
        out.append("data directories: " + "; ".join(f"format {n} on {_ids(formats[n])}" for n in sorted(formats)))
    for s in [s for _, s in said if isinstance(s, dict)]:
        for file, c in (s.get("certificates") or {}).items():
            if c["due"]:  # which is no fault yet, and does not count against `well`: what waits for that must not wait for days
                what = {"cert": "certificate", "ca": "CA", "client_ca": "CA for clients"}.get(file, file)
                out.append(f"server {s['id']}: its {what} " + (f"ended {about(-c['left'])} ago" if c["left"] < 0 else f"ends in {about(c['left'])}")
                           + f" ({when(c['ends'])}): renew it")
        disk = s.get("disk")
        if disk is not None and disk["free"] < disk["wanted"]:  # no fault yet either
            out.append(f"server {s['id']}: its disk has {amount(disk['free'])} free of {amount(disk['size'])}, and should have {amount(disk['wanted'])}: make room")
    theirs: dict[tuple[int, str], dict[int, int]] = {}  # when it ends, and whose: how long each server that saw it says is left
    for s in [s for _, s in said if isinstance(s, dict)]:
        for c in s.get("client_certificates") or ():
            theirs.setdefault((c["ends"], c["client"]), {})[s["id"]] = c["left"]
    for (ends, client), by in sorted(theirs.items()):  # no fault of the servers
        least = min(by.values())
        out.append(f"client {client}: its certificate " + (f"ended {about(-least)} ago" if least < 0 else f"ends in {about(least)}") + f" ({when(ends)}), as seen by {_ids(sorted(by))}: renew it")
    if led is None:
        return [*out, "no server says that it leads"], False
    leads = [s["id"] for _, s in said if isinstance(s, dict) and s["role"] == "leader"]
    if len(leads) > 1:  # one was cut off and does not know it yet, or they are not one cluster
        well = False
        out.append(f"servers {_ids(leads)} each say that they lead")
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
        if a.command == "snapshot":
            index = await admin.snapshot(a.id, a.timeout, a.stale, a.leading)
            print(f"server {a.id} has a snapshot up to entry {index} on its disk: on its machine, python -m raft_kv backup copies it")
            return 0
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
    parser = argparse.ArgumentParser(prog="python -m raft_kv", formatter_class=argparse.RawDescriptionHelpFormatter)  # or --version is wrapped to the terminal
    # Before a server is put back to a version, it says whether that one opens its directory. CHANGELOG.md has the same words.
    parser.add_argument("--version", action="version", version=f"raft_kv {__version__}: opens data directories in formats 1 to {FORMAT} and backups of kind {VERSION}; "
                        f"speaks protocol {HELLO_VERSION}, or {TLS_VERSION} with TLS")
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
    back = sub.add_parser("backup", help="copy the newest snapshot in a server's data directory, running or not, to a file")
    back.add_argument("dir")
    back.add_argument("file")
    rest = sub.add_parser("restore", help="make the data directory of the first server of a new cluster from a backup")
    rest.add_argument("file")
    rest.add_argument("dir")
    rest.add_argument("id", type=int, help="an id that the old cluster did not use")
    rest.add_argument("--cluster", metavar="NAME", required=True, help="the new cluster's name, which is not the old one's")
    for p in (init, name, back, rest):
        p.add_argument("--sync-mode", choices=SYNC_MODES, default="full")
    for command, does in (("status", "ask the servers how they are"), ("add", "catch a new, running server up and make it a voter"),
                          ("remove", "take a voter out"), ("transfer", "have another voter lead"),
                          ("snapshot", "have a server write a snapshot to its disk, for a backup")):
        p = sub.add_parser(command, help=does)
        if command == "status":
            p.add_argument("--json", action="store_true", help="all that they say, as JSON")
        else:
            p.add_argument("id", type=int)
            p.add_argument("--timeout", type=_seconds, default=60.0, metavar="S", help="seconds to wait until it is done (60)")
        if command == "snapshot":
            p.add_argument("--stale", action="store_true", help="what that server has applied, without asking a leader if it lacks something: for when there is none")
            p.add_argument("--leading", action="store_true", help="even if it leads, though writes then wait for it")
        if command == "add":
            p.add_argument("--at", type=_one, metavar="HOST:PORT", help="where the new server's peers reach it, if the others were not started with that")
            p.add_argument("--clients-at", type=_one, metavar="HOST:PORT", help="and its clients, if those have a port of their own")
        p.add_argument("--servers", type=_servers, required=True, metavar="HOST:PORT,...", help="where the servers take clients")
        for f, what in (("cert", "this client's certificate"), ("key", "its key"), ("ca", "the CA of the servers' certificates")):
            p.add_argument(f"--{f}", metavar="FILE", help=f"{what}, for servers with TLS")
    a = parser.parse_args(argv)
    if a.command not in ("status", "backup") and a.id < 0:  # ids go on the wire as natural numbers (raft_kv.wire)
        parser.error(f"id must be 0 or more, not {a.id}")
    if a.command == "add" and a.clients_at is not None and a.at is None:
        parser.error("--clients-at goes with --at")
    try:
        if a.command == "backup":
            b = backup(a.dir, a.file, a.sync_mode)
            print(f"{a.file} holds all up to entry {b.index}" + (f" of cluster {b.cluster}" if b.cluster is not None else "") + f", from server {b.node}, as of {when(b.taken)}. "
                  "What came after is not in it: snapshot has the server take a new one")
            return 0
        if a.command == "restore":
            b = restore(a.file, a.dir, a.id, a.cluster, a.sync_mode)
            print(f"{a.dir} is server {a.id}'s, the one voter of cluster {a.cluster}, with all up to entry {b.index} of the old one, as of {when(b.taken)}. Start it with "
                  f"RaftConfig(initial_voters=[{a.id}]). Do not restore for any other server: init their directories, start them with the same initial_voters, and add them")
            return 0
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
