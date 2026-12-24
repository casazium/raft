"""Backups: a copy of what one server's state machine held at one index, and a new cluster made from it.

    python -m raft_kv snapshot 2 --servers ...               # server 2 snapshots all that was answered before
    python -m raft_kv backup DIR FILE                        # on its machine: DIR's newest snapshot, in one file
    python -m raft_kv restore FILE DIR 11 --cluster NAME     # DIR is server 11's, the only voter of a new cluster

backup() reads a data directory whether its server runs or not, takes no lock and changes nothing in it. It copies the snapshot in the
newest checkpoint alone: that is committed, and whole, as a checkpoint is replaced atomically. The vote and the log stay behind. They are this
server's word to its peers, and which of the log's entries were committed only the cluster can tell.

restore() makes the directory of a server that has never run, under an id that the backed-up cluster did not use, in a cluster of another name.
It is that cluster's only voter: the others are added to it, as to any cluster (`add`). So there is one copy to begin with, and no two
servers can begin from different backups. The new cluster has a random id, "origin", in its state, which each of its servers says to its peers: one that
holds entries of any other cluster is refused (Server._check_origin). What it does not take over: the voters, and the addresses the log held, which are the old cluster's; and
the count of sessions handed out, which goes far past what the old cluster can have reached. It may have handed out more after the backup, and an id
given out again would have one client answered for another (raft_kv.session).

The file is one frame (raft_kv.storage): {"backup": 1, "cluster": name or null, "node": id, "taken": seconds, "snapshot": Snapshot}.
"""

from __future__ import annotations

import dataclasses
import os
import secrets
import time
from typing import Any, Optional

from .storage import _NAME, _dumps, _full_sync, _loads, _sync_dir, _write_all, _writing, Storage, StorageError, encode_frame, read_frames
from .types import NodeId, PersistentState, Snapshot, _short, is_address_entry

#: The newest kind of backup file this code reads, and what it writes.
VERSION = 1
#: Times a running server may replace the checkpoint that is about to be read, before backup() gives up.
TRIES = 20


@dataclasses.dataclass(frozen=True)
class Backup:
    """What a backup file holds."""

    #: The index of the last entry in it: everything the cluster did up to there, and nothing after.
    index: int
    #: The voters, at that index, of the cluster it was taken from.
    voters: tuple[NodeId, ...]
    #: That cluster's name, if it has one, and the server whose directory was read.
    cluster: Optional[str]
    node: NodeId
    #: When that server took the snapshot, by its machine's clock, in seconds since 1970.
    taken: int
    snapshot: Snapshot = dataclasses.field(repr=False)


def _newest(directory: str) -> tuple[str, bytes, int]:
    """The newest checkpoint, its bytes, and when it was written. A running server deletes one as soon as the next is in place: then that is read."""
    if not os.path.isdir(directory):
        raise StorageError(f"{directory} is not a directory")
    for n in range(TRIES):
        if n:
            time.sleep(0.01)
        gens = [int(m.group(2)) for name in os.listdir(directory) if (m := _NAME.match(name)) and m.group(1) == "checkpoint"]
        if gens:
            path = os.path.join(directory, f"checkpoint-{max(gens):020d}")
            try:
                with open(path, "rb") as f:
                    return path, f.read(), max(0, int(os.fstat(f.fileno()).st_mtime))
            except FileNotFoundError:
                pass
    raise StorageError(f"{directory} has no checkpoint to read: it is no server's data directory, or its data is gone")


def backup(directory: str, file: str, sync_mode: str = "full") -> Backup:
    """Write the newest snapshot in a server's data directory to `file`, which must not exist, durably. The server may be running."""
    where = os.path.dirname(os.path.abspath(file))
    if os.path.realpath(where) == os.path.realpath(directory):
        raise StorageError(f"{file} would be in the server's own directory: put a backup somewhere else, best on another machine")
    if os.path.lexists(file):
        raise StorageError(f"{file} exists: a backup does not replace anything")
    path, raw, taken = _newest(directory)
    payloads, _, bad = read_frames(raw)
    if len(payloads) != 1 or bad is not None:
        raise StorageError(f"{path} is damaged: it is not one valid frame")
    doc = _loads(payloads[0])
    if type(doc) is not dict or type(doc.get("node")) is not int:
        raise StorageError(f"{path} is no server's checkpoint")
    st = Storage(directory, doc["node"])
    st._format_ok(path, doc)
    state = doc.get("state")
    if type(state) is not dict or state.get("snapshot") is None:
        raise StorageError(f"{directory} holds no snapshot yet. If its server is running, have it take one: python -m raft_kv snapshot {doc['node']} --servers ...")
    ident = st._identity()
    out = {"backup": VERSION, "cluster": None if ident is None else ident.get("cluster"), "node": doc["node"], "taken": taken,
           "snapshot": state["snapshot"]}
    made = _sound(path, out)
    tmp = f"{file}.{os.getpid()}.tmp"
    with _writing(where):
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)  # it holds all that the state machine does
        try:
            try:
                _write_all(fd, encode_frame(_dumps(out)))
                _full_sync(fd, sync_mode)
            finally:
                os.close(fd)
            os.rename(tmp, file)
        except BaseException:
            os.unlink(tmp)
            raise
        _sync_dir(where, sync_mode)
    return made


def _sound(path: str, doc: Any) -> Backup:
    def whole(v: Any) -> bool:
        return type(v) is int and v >= 0

    if type(doc) is not dict or not whole(doc.get("backup")):
        raise StorageError(f"{path} is not a backup")
    if doc["backup"] != VERSION:
        raise StorageError(f"{path} is a backup of version {doc['backup']}, and this raft_kv reads version {VERSION}")
    s = doc.get("snapshot")
    if not (whole(doc.get("node")) and whole(doc.get("taken")) and doc["taken"] < 1 << 40 and (doc.get("cluster") is None or type(doc["cluster"]) is str)
            and type(s) is dict and whole(s.get("lastIncludedIndex")) and whole(s.get("lastIncludedTerm")) and type(s.get("config")) is list and all(map(whole, s["config"]))
            and type(s.get("data")) is dict and "app" in s["data"] and whole(s["data"].get("issued")) and type(s["data"].get("sessions")) is list
            and all(map(_is_session, s["data"]["sessions"])) and type(s["data"].get("addresses", [])) is list
            and all(is_address_entry({"address": a}) for a in s["data"].get("addresses", []))):
        raise StorageError(f"{path} does not hold a server's snapshot: {_short(doc)}")
    return Backup(s["lastIncludedIndex"], tuple(s["config"]), doc.get("cluster"), doc["node"], doc["taken"], s)


def _is_session(row: Any) -> bool:
    """Whether a row of a snapshot's session table is one that Sessions.restore() and apply() can use."""
    return (type(row) is list and 3 <= len(row) <= 5 and type(row[0]) is str and type(row[1]) is int
            and (row[2] is None or type(row[2]) is dict and ("ok" in row[2] or type(row[2].get("error")) is list and len(row[2]["error"]) == 2))
            and all(type(at) is int for at in row[3:4]) and all(type(owner) is str for owner in row[4:]))


def read_backup(file: str) -> Backup:
    """What is in a backup file, all of it read and its checksum compared. It is not known here whether the state machine takes it: restore it to see."""
    with open(file, "rb") as f:
        payloads, _, bad = read_frames(f.read())
    if len(payloads) != 1 or bad is not None:
        raise StorageError(f"{file} is not a backup, or is damaged ({bad or 'more than one frame'})")
    return _sound(file, _loads(payloads[0]))


def restore(file: str, directory: str, id: NodeId, cluster: str, sync_mode: str = "full") -> Backup:
    """Make `directory`, which must be empty or not exist, that of server `id`, the only voter of a new cluster of the name `cluster`, with
    what `file` holds as its state. Start it with RaftConfig(initial_voters=[id])."""
    b = read_backup(file)
    data = b.snapshot["data"]
    if cluster == b.cluster:
        raise StorageError(f"{file} is of a cluster named {cluster}: the new one needs a name of its own, or a server of the old one could be taken into it")
    used = {b.node, *b.voters, *(a["server"] for a in data.get("addresses", []))}
    if id in used:
        raise StorageError(f"server {id} was one of the cluster {file} was taken from ({sorted(used)}): a new cluster needs new ids")
    fresh = {k: v for k, v in data.items() if k != "addresses"}
    fresh["issued"] = data["issued"] + (1 << 62) + secrets.randbits(62)
    fresh["origin"] = secrets.token_hex(16)
    term = b.snapshot["lastIncludedTerm"]
    state: PersistentState = {"currentTerm": term, "votedFor": None, "log": [],
                              "snapshot": {"lastIncludedIndex": b.index, "lastIncludedTerm": term, "config": [id], "data": fresh}}
    Storage(directory, id, sync_mode, cluster).init(state)
    return b


__all__ = ["Backup", "backup", "read_backup", "restore"]
