# raft-kv

[![CI](https://github.com/casazium/raft/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/casazium/raft/actions/workflows/ci.yml?query=branch%3Amain)

`raft_kv` is Raft consensus in Python: it keeps one state, held in memory by your own class, the same on several servers. A write is answered once a majority of the servers have it on disk, so with three servers one can fail and
nothing that was answered is lost. It has a server, which talks TCP and keeps a log on disk, and a client, which finds the leader and applies each call once. Standard library only, no dependencies.

It is an alpha: tested hard, but never yet run in production, and with no release so far.

- **Python 3.11 or newer.** The server relies on `asyncio.timeout()`, new in 3.11. Tested on 3.11
  and 3.15.
- **macOS and Linux.** CI runs mypy and every test on both, on 3.11 and 3.15, the real-process
  crash and power-cut tests included ("How it is tested", below). On Linux `sync()` uses `fsync` where macOS uses
  `F_FULLFSYNC`. It needs `fcntl`, so not Windows.
- **Typed** (`py.typed`), and checked with `mypy --strict`.

Files named below (`DECISIONS.md`, `src/`, `tests/`, `npm` scripts) are in the source repository,
not in the wheel; the sdist carries `tests/`.

## Installing it

Build the wheel from a checkout, in `python/`, and install that file, in the environment that is to use it:

```bash
python3 -m pip install build                     # once: the tool that builds it
python3 -m build                                 # writes dist/raft_kv-<version>-py3-none-any.whl
python3 -m pip install dist/raft_kv-*.whl
python3 -m raft_kv --version                     # it is there
```

Not by its name (`pip install raft-kv`): it is not on PyPI, and one there would be another's. This installs the package alone, and starts nothing: for a cluster, follow `OPERATIONS.md`.

## Try it

Three servers and a client in one program, on one machine. Save it as `try.py` and run it with `python3 try.py`:

```python
import asyncio, os
from raft_kv.client import Client
from raft_kv.server import Server
from raft_kv.storage import init_directory

class Counter:
    def __init__(self): self.n = 0
    def apply(self, command):                    # a write, on every server
        self.n += command["add"]
        return self.n
    def query(self, q): return self.n            # a read
    def snapshot(self): return {"n": self.n}     # the whole state, as JSON
    def restore(self, data): self.n = data["n"]

async def main():
    addresses = {i: ("127.0.0.1", 7000 + i) for i in (1, 2, 3)}
    servers = []
    for i in addresses:
        if not os.path.exists(f"data-{i}"):      # once in a server's life
            init_directory(f"data-{i}", i)
        servers.append(Server(i, addresses, f"data-{i}", Counter()))
    await asyncio.gather(*(s.start() for s in servers))
    async with Client(list(addresses.values())) as c:
        print("after a write:", await c.call({"add": 2}))
        await servers[0].stop()
        print("with one server stopped:", await c.call({"add": 3}))
        print("read back:", await c.query(None))
    await asyncio.gather(*(s.stop() for s in servers[1:]))

asyncio.run(main())
```

It prints 2, 5 and 5, among lines of the log that say server 1 is gone. Run it again and it goes on from there, from `data-1`, `data-2` and `data-3`. In earnest each server is a process of its own, on a machine of its own.

## Server

`raft_kv.server.Server` is one server of a cluster, on asyncio, with your state machine in it. This is how its parts go together. To run a cluster in earnest, from the first certificate to a lost machine, follow `OPERATIONS.md`: it has a whole server program, and every step in order.

```python
from raft_kv.server import Server
from raft_kv.client import Client

class Counter:                                   # deterministic; JSON-ready snapshots and results
    def __init__(self): self.n = 0
    def apply(self, command):
        add = command["add"]                     # from a client: checked before anything changes
        if type(add) is not int or not 0 <= add <= 1_000_000:
            raise ValueError("add takes a whole number from 0 to a million")   # raising must change nothing
        self.n += add; return self.n
    def snapshot(self): return {"n": self.n}
    def restore(self, data): self.n = data["n"]
    def query(self, q): return self.n            # optional: answers remote clients' reads

addresses = {1: ("10.0.0.1", 7001), 2: ("10.0.0.2", 7001), 3: ("10.0.0.3", 7001)}
# Once, when server 1 is provisioned, never on every start:
#   python -m raft_kv init /var/lib/raft/1 1 --cluster counter
server = Server(1, addresses, "/var/lib/raft/1", Counter(), cluster="counter")
await server.start()

# From any process: finds the leader, retries, and applies each call once.
async with Client(list(addresses.values())) as c:
    await c.call({"add": 2})                     # apply()'s result
    await c.query("n")                           # linearizable, answered by query()

# In the server's own process (no session, so a retry would apply again):
await server.propose({"add": 2})
await server.read(lambda sm: sm.n)
```

### Ports for clients

Clients use the servers' own port, unless the servers are given ports for clients:
`Server(..., client_addresses={1: ("203.0.113.1", 7101), ...})`, the same map on every server, with an
address for each server apart from its peer address. Then clients connect there alone, and the peer
port refuses them, so the peer addresses can be on a network only the servers reach; a client is
given these addresses (`Client(list(client_addresses.values()))`), and a server that does not lead
names the leader's. Without them, and without TLS (below), anyone who reaches the port can claim to be a peer: one forged
message deposed a leader (DECISIONS.md, "A port for clients").

### What a call does, and what it can raise

A `call` goes out in a session (dissertation 6.3): the client
registers one, the cluster hands out its id from a counter in the log, and the client numbers its
commands and resends each with the same number until a server answers. The session table is part
of the replicated state, so a command that reaches the log twice is applied once and the repeat
gets the first answer. What `call` can raise:

- `CommandFailed`: `apply()` raised. It changed nothing, on every replica, and a retry gets the
  same error.
- `BadResult`: the command took effect but its result was not JSON-ready (not JSON, a string
  with a lone surrogate, or nested deeper than 505 levels), so it is lost.
- `OutcomeUnknown`: the timeout ran out, or the `Client` was closed meanwhile; the command may or may not take effect. Its subclass
  `SessionExpired`: the session was evicted before this command arrived, so whether an earlier
  copy applied cannot be known. Sessions are evicted only when the table is full (`max_sessions`,
  10,000 by default), least recently used first, and only once idle for `session_idle` (60 s by
  default), as measured by the leaders' wall clocks: keep them in step (NTP). A leader whose clock
  is ahead by `session_idle` or more can let sessions in use be evicted, and after a jump either
  way sessions stop ageing until the clocks agree again (at most an hour per log entry is taken
  from a jump; `raft_kv.session` has the detail).
- `SessionLimit`: no session could be opened, because the table is full, or with TLS this client has all the sessions it
  may ("Quotas and rights", below), and every session in question was used within `session_idle`. Nothing was applied; calling again later is safe. A session
  whose registration was answered too late to be used, or whose `Client` was closed, holds a place until it has been idle that
  long, and can be the reason. A `Client` uses at most `sessions` (16), however many of its calls give up.
- `Forbidden`: the servers' `authorize` does not let this client ("Quotas and rights", below), or their `admins` do not name it ("Administering a cluster"); nothing was applied. Its subclass
  `WrongSession`: the session is another client's, which a `Client` meets only if `reload_tls()` gave it another name.
- `BadRequest`: refused as malformed: nested deeper than 64, a command over
  `server.max_command_bytes` in UTF-8 (`max_frame` / (2 x `max_entries_per_message`), 512 KiB
  by default, so a full AppendEntries always fits a frame), NaN or an infinity, or a string with
  a lone surrogate (`"\ud800"`) in the command or the client id, which the log's UTF-8 cannot
  hold; or a request over the server's `frame_bytes`, below.

`query` raises `QueryFailed` (no `query()`, or it raised), `Forbidden` or `ReadAborted` (timeout, or closed meanwhile). In process,
`propose`, `register`, `propose_in_session` and `read` raise `NotLeader` (with the leader's id and
address when known), `ProposalLost`, `OutcomeUnknown`, `ReadAborted` or `ServerStopped`;
`raft_kv.client` retries those itself. `propose` also raises what `apply()` raised, and `read` what its
query did: as `CommandFailed` and `QueryFailed` if that is a `StopIteration`, or no `Exception`, such as a
`CancelledError`. `propose` raises `BadResult` too, and, before sending anything, `ValueError` for a command a remote call would get
`BadRequest` for and `TypeError` for one that is not JSON.

`close()`, or the end of `async with`, ends a `Client` for good: calls under way end at once, and later ones raise `RuntimeError`.
Wait for the calls whose results you need first.

### Its data directory

- **Never restart a server under its id with an empty or older data directory.** Raft assumes
  persisted state survives: such a server can vote twice in a term, and the leader will not catch
  it up. A replaced machine joins under a new id (`add_server`), and the old id is removed.
  - A server does not start on a directory that holds no data unless `python -m raft_kv init DIR
    ID` made it: an empty directory cannot be told from one whose data was lost. Run `init` once,
    when the server is provisioned, and never again under that id. It refuses, changing nothing, a
    directory holding anything but what an interrupted `init` leaves. A server also refuses a
    directory that kept its `IDENTITY` but lost its checkpoints, or kept `PEERS` but lost
    `IDENTITY`. Directories with data from before 2026-12-14 keep opening.
  - As a second layer, each directory has a random id (`IDENTITY`), each server sends its id when
    it connects, and each peer keeps the first one it hears (`PEERS`). A peer refuses a server
    whose id has changed, logging why once, and takes nothing from it, its votes included. The
    refusal lasts: rejoining needs a new id.
  - A server started on an older copy of its directory, a restored backup, has forgotten votes or
    entries it confirmed. Each server tells a peer it connects to the most it has heard that peer's
    directory hold (its term, log and vote), and one that never held that much stops, says why at ERROR
    (`Server.failure` is an `OldDirectory`) and does not start on that directory again. Use the
    directory it last ran on, or remove the server and add the machine under a new id. This needs one
    peer that knows to be up: if every one is down or cut off, the old copy is taken, and a
    confirmed write can be lost (DECISIONS.md, "An older copy of a directory"). Peers keep what they
    heard in `HEARD`, written once a minute and when they stop, so after a crash one can have
    forgotten the last minute. Restoring every server from backups made at different moments can stop
    some of them for the same reason.
  - Give each cluster a name of its own, the same on all its servers (`init --cluster NAME`).
    Servers of two clusters then refuse each other, logging why at ERROR; neither stops. With
    `Server(cluster=NAME)`, a server also refuses to start on a directory that has another name, or
    none. Without names, a server started with another cluster's directory, or at an address of
    another's, can be taken in, vote, even lead, and put its own cluster's data in this one's
    servers (DECISIONS.md, "A cluster's name"). If either of two servers has no name, or is from
    before 2026-12-21, they take each other unchecked; the one with a name logs a warning. Clients do
    not check the name.
  - To name a running cluster, for each server in turn: stop it, `python -m raft_kv name DIR ID NAME`,
    start it. Check each name as you go: a server given a wrong one is cut off from those with the
    right one. Correct it the same way, with `name DIR ID RIGHT --from WRONG`. Pass
    `Server(cluster=NAME)` once its directory has the name.
  - Not caught: a directory initialized again under an id that ran before is refused only by
    peers that heard the old id. One that was down, or cut off from that server, until after
    takes the new id as its first and counts its votes, which is enough for two leaders in one
    term and a committed write lost (DECISIONS.md, "A server that lost its directory", reproduced
    with three servers). Nor is a copy of an initialized directory that never ran (an image built after
    `init`: every copy is the same server), nor a server from before 2026-12-14, or one on record
    that sends no id, which is taken unchecked.

### The disk

- `sync_mode="full"` (default) uses `F_FULLFSYNC` where the OS has it (macOS); `"fsync"` is much
  faster there and does not survive the drive losing power with data in its cache.
- The disk's writes and syncs run in order on a thread of their own (`disk_thread=True`, the
  default), so a slow sync does not stop the event loop; what rests on a sync (replies,
  answers, a leader's snapshot past what its disk has) waits for it. A held reply to the leader
  sends a copy at once that promises only what is on the disk, so the leader still hears from
  it, until the sync has run for `copy_limit` seconds (5.0 by default; None for no limit): past
  that the disk may have hung, and the leader hears nothing, so a majority without it
  can elect another (DECISIONS.md, "A follower whose disk hung"). A leader whose own sync has
  run past `copy_limit` sends nothing at once (heartbeats included), so its followers elect
  another (DECISIONS.md, "A leader whose disk hung"). `disk_thread=False` does them on the event loop, which is about 10% faster with `fsync`
  on macOS and about half as fast with `F_FULLFSYNC` (DECISIONS.md, "Disk I/O off the event
  loop").
- A server whose disk fills stops: `Server.failure` is a `raft_kv.storage.DiskFull`, and one line at
  ERROR names the directory. It answers for nothing that is not on the disk, so nothing it answered
  is lost; the others go on without it if they are a majority. Make room and start it again; on
  a disk still full it may open, and stops at its next write. One case does not stop it:
  with no room to record a peer's directory id it refuses that peer, says so once at ERROR, and
  tries again each time the peer connects (DECISIONS.md, "A full disk").
- It warns before that: `disk_filling` in the log, a line in `python -m raft_kv status`, which does not change what it exits with, and three metrics ("Metrics and health"). A snapshot is written beside the last one, so the server
  can stop with the disk not full yet; the warning allows for that. It asks the file system once a second: not every one tells of a user's quota, or that it has no more names to give (inodes).

### Snapshots

- When to snapshot: by default (`snapshot_expansion=4.0`) a server snapshots once its log file
  since the last snapshot is 4 times the size of that snapshot's checkpoint file (dissertation
  section 5.1.2). `RaftConfig.snapshot_threshold` (32 by default) is the fewest entries between
  snapshots, and 0 still turns them off; `snapshot_expansion=None` snapshots every
  `snapshot_threshold` entries instead. The log on disk, its entries in memory, and the replay
  after a restart grow to at most about 4 times the snapshot. (A snapshot that is put off, below, lets
  them grow longer, with a slow disk to about twice that.) To do this the server changes
  `snapshot_threshold` in `server.config`, its own copy of the `RaftConfig` it was given, which
  reads `sys.maxsize` while the log is short of the limit.
- A server answers nothing while it takes a snapshot: about 0.4 s for 100 MB in a million keys. When one is
  due that would take over half of what a leader can be silent for (`election_timeout_min_ms` less a
  heartbeat), a leader first asks another server to lead (`handing_over` in the log), and takes it as a
  follower, so writes wait for a change of leader rather than for the snapshot. So it does if its disk took
  longer to write the last one than `election_timeout_min_ms`, and than four syncs of its log, as a leader answers
  no write until its own disk has the snapshot; but not if the others that answer are no majority without it. If none takes over it
  takes it all the same. Such servers take turns: from 75% of `snapshot_expansion` on each asks the
  leader, which says yes while the others that keep up are a majority, and at 100% it goes without. With `snapshot_expansion=None` there are
  no turns, and all may do so at once; with a leader of before 2027 each goes at 75 to 100%, at random. So with a large state, or a slow disk, the leader
  changes now and then, and `propose()` on one server ends in `NotLeader`: use the client, or ask who leads.
- A server that is sent a snapshot, as one that was down for long or is new, answers nothing while it takes it in: about 0.5 s for 100 MB in
  a million keys, and 1.2 to 1.3 s for a million small objects. The others go on. The state machine's `restore(data)` may keep `data` as its own.
- Snapshots go in pieces of `RaftConfig.snapshot_chunk_size` characters (1 MiB by default; figure
  13), one in flight per follower, so a snapshot of any size reaches a lagging follower; `Server`
  refuses a piece size whose message could exceed `max_frame`. The state machine's snapshot must be
  JSON-ready. A follower holds the pieces in memory until the last, and starts over after a
  restart. The same piece goes whole to a follower at most once a second per connection; the
  heartbeats in between repeat it without its text, so the follower still hears from the leader.
- A state that `snapshot()` cannot give as JSON (infinity, a number of over 4,300 digits, a lone surrogate, over 508 levels deep, over 1 GiB) or that makes it raise: no snapshot is taken, the server goes on and says so (`snapshot_failed`, at ERROR, and
  `raft_snapshot_failing`), and tries again after a minute. Until it can, its log grows. So let `apply()` check what clients send before the state takes any of it.
- A server keeps in memory the last entries that its snapshot cut from the log, about as many bytes as the
  snapshot, and sends those to a follower that lacks no more, rather than the whole state. It sets
  `trailing_entries` in `server.config` for that, whatever it was given.

### Settings

- `Server` batches its disk syncs and messages when given no `RaftConfig`; one you pass has `batch` off
  unless you set `batch=True`.
- A `RaftConfig` that cannot work, or is not safe, raises `ValueError` when the `Server` is made, or
  when it starts if a first voter has no address. The heartbeat must be shorter than the minimum
  election timeout; on slow links leave more room than that. `initial_voters` must be the
  same on every server (in any order); left out, it is every address, so the addresses must
  agree too. Servers compare their lists when they connect, while they still use them (before a
  snapshot or a membership change). If a majority of one list and a majority of the other can be
  found with no server in common, both could lead in the same term: each server that sees it
  refuses the peer, logs why at ERROR and stops (`Server.failure` is a `VotersMismatch`); correct
  the lists and start again those that had it right. One that had it wrong and has taken any entry is not to come back on its
  directory, or what it took can replace what the others confirmed: replace it (`OPERATIONS.md`). Lists that differ but always overlap, such as one server added
  to the addresses to replace a machine, are taken with a warning. What this cannot undo: writes
  either side committed before the two met (cut off from the start, or started apart). What it
  cannot see: servers from before 2026-12-15, which send no list, and two sides that have both
  taken a snapshot by the time they meet (DECISIONS.md, "Initial voters, compared"). A hello may be up to 64 KiB; servers before 2026-12-15 take 1 KiB, enough for voters
  numbered 1 to about 190, or 35 sixteen-digit ids, beside the longest cluster name, and drop a longer one, logging it only
  at debug level. With `lease_reads`, servers may differ in that, in
  their timeouts and in `max_clock_drift`. A server restarted with leases newly off, or with a
  shorter minimum timeout, waits out its old one before it starts, since a leader may still count
  on it: `start()` takes that much longer, once. It knows the old one from its data directory
  (`PROMISE`), which earlier versions neither write nor update: if the last run
  was one of those with leases on, keep the server down for that run's timeout first.

### What can be stored

- Snapshots, commands and results go through JSON: dict keys become strings, tuples become lists.
  JSON-ready also means UTF-8 (no lone surrogate) and a depth the disk takes: nothing stored nests
  deeper than 512 levels (`raft_kv.storage.MAX_STORED_DEPTH`), which leaves 505 for a result,
  past which it is `BadResult`, and 508 for what `snapshot()` returns. A deeper `snapshot()` is not
  taken ("Snapshots", above).

### Limits, and who may connect

- What it defends against and what it does not, with TLS and without, is in `THREAT_MODEL.md`.
- Without `tls` ("TLS", below) there is no authentication or encryption, between servers or from clients: run them on
  a network only they and trusted clients can reach. A client cannot evict a session that is in use, but without `tls` it can
  fill the session table and keep it full, and then nobody else can open one (`SessionLimit`), and it can use another's
  session, whose id is easily guessed. With it, neither.
- What remote clients can take of a server is limited: `Server(..., client_limits=ClientLimits(...))`
  (`raft_kv.server`). For all of them together: 1,024 connections (or half the files the process may
  open, if that is less), 64 MiB held for requests and answers, and 512 requests at once. For each: 128
  requests at once; a request of about 1.6 MiB (`frame_bytes`); an answer of a third of the 64 MiB (a
  larger one is `QueryFailed`, or `BadResult` for a command, which took effect); 10 s to send a request it
  began, or to read some of an answer (`frame_timeout`); and 300 s with nothing asked (`idle_timeout`).
  At a limit the server makes a connection wait, or closes one; `Client` dials again by itself. Each limit
  that closes or refuses something is logged (at most once a minute) and counted in
  `server.clients.refused`. The limits keep a server up; a hostile client still slows the others
  (DECISIONS.md, "Limits on clients").

### Connections and versions

- A server that restarts after losing power, which closes none of its connections, is redialed
  by its peers as soon as it dials them: its hello carries a number new with each start, and
  the connections it left from before are closed (DECISIONS.md, "A peer that lost power"). A
  peer that answers nothing for twice the longest election timeout (at least 1 s), as across a
  path that drops packets, is dialed again (DECISIONS.md, "A path that drops packets").
- Servers and clients say which version of the protocol they speak (`raft_kv.transport.HELLO_VERSION`,
  1, and with `tls` 2, `TLS_VERSION`), and a server takes only its own. It refuses a peer of another before reading anything else
  from it, and logs both versions at ERROR; neither stops. It refuses such a client too, with a
  warning at most once a minute; the client sees closed connections until its timeout. Changes
  before 2026-12-21 did not raise the version, so some mixtures that do not work together are not refused ("Versions from before the first release", below) (DECISIONS.md, "The protocol's version").
- A data directory says which format it is in: a number in each checkpoint
  (`raft_kv.storage.FORMAT`: 2 since 2026-12-15, since 2026-12-22 3 once a client with a name has written, and since 2026-12-24 4 in a cluster made from a backup, or once a server was added with `--at`). A server refuses a directory in a newer format,
  naming both, first: before it takes the lock or changes anything there. A directory written by d7285c7
  (2026-12-14) or later carries no number and is format 1: it opens as it is, and takes format 2
  at its next snapshot, which every version opens. A directory goes to format 3 just before the first session of a client with a name (`tls`) is written to it, for good: a version from before
  2026-12-22 then refuses it, as it would lose what such clients wrote. Servers from before 2026-12-15 do not read the number, so they open a
  directory in any later format
  (DECISIONS.md, "A format version").

Design, tests and measurements: `DECISIONS.md`, "Python host".

## TLS

Optional. With it every connection, between servers and from clients, is TLS 1.3 with a certificate from
both ends, and a server or client is who its certificate says: server 2's can claim to be server 2 and no other.
Whoever has none is closed before anything they ask is read.

```python
from raft_kv.server import Server, TLS
from raft_kv.client import Client

server = Server(1, ..., tls=TLS(cert="server-1.pem", key="server-1.key", ca="ca.pem", revoked="revoked"))
client = Client([...], tls=TLS(cert="billing.pem", key="billing.key", ca="ca.pem"))
```

A certificate names its holder by one URI in its subjectAltName: `raft://server/1`, the server's id, or
`raft://client/billing`, a name of 1 to 64 letters, digits, dots, dashes or underscores. Host names are not checked, so
**give each cluster a CA of its own, used for nothing else**: a server of one could stand in for the server with its id in
another with the same CA. With `openssl` (LibreSSL's too), once for the CA, whose key belongs on no server:

```bash
umask 077   # keys that only you can read: LibreSSL, macOS's, would let everyone
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -sha256 -key ca.key -subj "/CN=counter cluster" -days 3650 -out ca.pem
```

and for each server and client, here server 1:

```bash
openssl ecparam -name prime256v1 -genkey -noout -out server-1.key
openssl req -new -sha256 -key server-1.key -subj "/CN=server-1" -out server-1.csr
echo "subjectAltName=URI:raft://server/1" > server-1.ext
openssl x509 -req -sha256 -in server-1.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -extfile server-1.ext -out server-1.pem
```

- **A server checks its own files when it starts** and raises `ValueError` if its peers would refuse them (another
  server's certificate, one that expired or is in its own `revoked` file, another CA's). An encrypted key is refused: nothing can ask for its password.
- **New certificates, without a restart:** replace the files and call `server.reload_tls()`, on its event loop (for example from
  `loop.add_signal_handler(signal.SIGHUP, server.reload_tls)`), and `client.reload_tls()`. Files that would not work raise, and
  the old ones stay in use. Connections already open go on. **Renew before they expire:** an expired certificate ends
  no open connection, but no new one can be made, so the cluster would fail bit by bit.
- **A server warns before its own files end:** its certificate, its CA and its `client_ca`, the first to end in each file. From 30 days before, or the last third of
  a life of under 90 days, `certificate_ends` is in its log once a day, and at each start and reload, and `python -m raft_kv status` has a line for it, which does not change what it exits with; then `certificate_ended`, an ERROR.
  `raft_certificate_left_seconds` says how long is left. Where the server cannot tell, its log says so once (`certificate_untold`). The server stays ready all the while, as open connections go on. New files and `reload_tls()` end it.
- **And before a client's or an administrator's ends,** of those that connected to it: `client_certificate_ends` in the log, once a day, by name and serial, then `client_certificate_ended` (both warnings); a line in `python -m raft_kv status`, for the first 20 of each server to end; and
  `raft_client_certificate_left_seconds`, of the first to end, without a name. A server knows only the certificates it was shown, 1,000 at most, and since it started. It forgets one 25 hours after its last connection, or after as long as that certificate lives if that is less, or once it is revoked.
  So of a client that has a new one the old is told of for another day, unless you revoke it by its serial; and one that seldom connects may not be told of at all: watch that one where it is.
- **To revoke a client** (or a server), add its line to the `revoked` file on every server, and call `reload_tls()` on each:
  `raft://client/billing` for the name, whatever its certificate, or `serial 0A1B` for one certificate (`openssl x509 -noout -serial
  -in billing.pem` prints it). Its open connections are closed at once. A line that is neither is an error, not skipped. A command it
  sent just before may still be applied. A client's own `revoked` file, if given one, does the same for servers.
- **Another CA:** put both in every `ca` file and reload everywhere; give everyone certificates of the new one, and reload; take the
  old one out, and reload. Each change of a `ca` file closes the connections made with the old one, and they are made again.
- **`client_ca`**, with a client port only: another CA, for clients alone, so that whoever issues clients' certificates
  cannot make a server. Clients' own `ca` is still the servers'.
- **It is all or nothing.** A server with TLS and one without cannot talk, so moving a running cluster to it means stopping every server. So
  does an upgrade across 2026-12-22 with TLS on (`TLS_VERSION`). And before turning TLS off again, bring every server up to that date's version or later:
  an older one would skip, in silence, what clients with names wrote.
- A refused connection is logged at most once a minute, with why. A client's timeout says what went wrong last (`Client.last_error`): for a
  certificate TLS refuses, why; for one that is revoked or has the wrong name, only that the server closed.
- What it costs, and
  what it does not cover (a flood of new connections, above all: keep the peer ports on a network only the servers reach): DECISIONS.md, "TLS and who is who".

## Quotas and rights

With TLS a client has a name, the one in its certificate, and the servers go by it. **Programs that share a certificate are one
client here**, and share all of the below.

- **A session belongs to the client that opened it.** Another's command in it is refused (`WrongSession`).
- **`client_quota=ClientQuota(...)`** (`raft_kv.server`) is the most one client may take:
  - `sessions` in the table, the whole cluster's: half of `max_sessions` by default. One more takes the place of its own
    least recently used, if idle for `session_idle`, or is refused (`SessionLimit`). A `Client` needs one for each command it has in flight.
  - `connections` to each server: half of those for all. One too many closes the client's own idle one, or is refused if all are at work.
  - `requests` at once, of each server: as many as for all. One too many waits. Reaching any such limit costs a client with
    hundreds of connections more than half its writes.
  - `rate`, requests a second to each server: **no limit unless you give one.** A second's worth may come at once; what is over it waits
    up to a second, and is then answered `OverRate`, undone: `Client` asks again by itself until its caller's timeout. A session's
    registration counts too. Give one if you do not trust every client to be reasonable: without it, one
    that asks as fast as it can still slows the others a great deal.
- **`authorize=may`** decides what a client may do:

```python
def may(client: str | None, op: str, what) -> bool:   # op is "command" or "query", what the command or query
    return client == "admin" or op == "query" and what in CHEAP

server = Server(1, ..., tls=..., authorize=may, client_quota=ClientQuota(rate=500))
```

  Only `True` lets it: anything else is `Forbidden` to the client, and so is an exception, which is logged; raise
  `raft_kv.errors.Forbidden("why")` to tell the client why. It runs on the server's event loop, so it must be quick; it may be asked more than once about one request, and
  must not change what it is given. It may go by the state machine, which then holds everything answered before the request was sent; but it
  is asked before the command is in the log, and another may be applied in between: a rule that must
  hold exactly belongs in `apply()`. Give every server the same one. Without TLS `client` is `None`. Calls in the server's own process are not asked about.

DECISIONS.md, "Sessions, quotas and rights by name", has the design and what it does not cover.

## Administering a cluster

From any machine that reaches the clients' port, and with TLS and a client's certificate:

```
python -m raft_kv status   --servers 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001 --cert ops.pem --key ops.key --ca ca.pem
python -m raft_kv add 4      --servers ...   # a new server, running: caught up, then made a voter
python -m raft_kv remove 1   --servers ...   # then stop it
python -m raft_kv transfer 2 --servers ...   # server 2 leads
python -m raft_kv snapshot 3 --servers ...   # server 3 writes a snapshot to its disk, for a backup (below)
```

**Nobody may unless the servers say so:** `Server(..., admins=["ops"])` names the clients that may, by their certificates. Without TLS there are no names, and
`admins="anyone"` lets in whoever reaches the port: only for a network that is yours alone. `authorize` is not asked. Give every server the same.

- They find the leader from the servers given, one of which is enough if it knows who leads. `--timeout` (60 s) is how long they wait until a change is committed.
- They exit 0 once it is done; 1 if it was refused or lost, and say why; 2 for bad arguments; 3 if it is not known to be done, and may be yet: ask for the `status`; and 130 if stopped with Ctrl-C, as little known. `status`
  exits 1 if a server given does not answer or is not ready, a voter is not heard, or none leads; `--json` has all that they say.
- `add 4 --at 10.0.0.4:7000` adds a server that the others were not told of: the leader tells them, in the log, and they still know after a restart. Add `--clients-at HOST:PORT` if clients have a
  port of their own. Start the new server first, with everyone's addresses, its own too, and the same `initial_voters` as the others. All voters must be of a version that takes this, and have been
  heard since the leader started; it says if one is not. If the add is refused after that, the address may stay in the log: it does no harm, and the next one given for that server replaces it. To move a server added like this, remove it and add it at its new address. If all moved while they were stopped,
  start each with the new list and `Server(..., prefer_given_addresses=True)`.
- `remove` is refused unless a majority of the voters that stay take an entry to their disks first. With one of three servers down, or its disk hung, taking out one that is
  well would leave the cluster without a leader until the other is back. `Server.remove_server` does the same; `Server.change_config` does as it is told.
- Without `--at`, a new server must be in the `addresses` of every server.
- A new server may have a slow disk: it is waited for while each write to it, or each part of a snapshot that takes long, with the syncs that belong to it, takes no longer than its `copy_limit` (5 s), and its log grows at least once in 200 election timeouts (30 s), if it and the leader are of 2026-12-31 or later. While others write, it must also keep up: once it has all, what is written meanwhile has to be on its disk within an election timeout.
- Changes asked for are in the log, with who asked (`admin`), within the limits below: for each client that `admins` names, or for all with `"anyone"`.

In a program, `raft_kv.admin.Admin` does the same.

## Upgrading

One server at a time, with clients at work throughout. It takes three servers or more: with one or two, writes wait while a server is down.
`status` and `transfer` need servers of 2026-12-23 or later (`86855f0`), started with `admins` (above).

1. **Read the notes on versions** ("Versions from before the first release", below, and "TLS" if you use it) for all between the old version and the new: a few changes need every server stopped at once. Take a backup (below); `snapshot` needs `7d58768` or later.
2. **Take a server that does not lead** (`status` shows the roles). Ask for the `status` of all of them, and go on only if it exits 0: with another server down or behind, stopping this one can stop the cluster.
3. **Stop it** (SIGTERM, if your program then calls `Server.stop()`), install the new version, and start it with the same directory and arguments.
4. **Wait until `status` exits 0 again.** Then the next. In between it says `versions differ`, which is no fault.
5. **The leader last:** `transfer` to another first, so writes do not wait for an election (measured: 0.06 s or less without a write, and 0.2 to 0.5 s if it is just stopped).
   If it says that the other did not take over in time, or does not lead, as can be on a busy machine, nothing is lost: see with `status` who leads, and ask again if need be.
   A server that has seconds more to apply than the leader, as one can after a start, is refused as the target, saying for about how long: wait, or name the other.

Until all have the new version, add and remove no server and use nothing new.

**From a version before `86855f0`,** `status` exits 1 until the last server is done, as the old ones cannot answer it. Go by what the new ones say (`ready`, and which voters the leader hears) and by the old ones' own
`view()`, and simply stop the leader when its turn comes.

**If a server does not come up well,** stop there: the others go on. Put the old version back on it, the same way. That works for as long as its directory's format is one that the old version opens. If not, the
old version says so and changes nothing: go forward, with the new version or a later one. Three things raise the format, for good: a client with a name writing for the first time (3), `add --at` (4), even if the add was then refused, and
a cluster made from a backup (4). An upgrade by itself does not, with one exception: `ed87625`, `7d58768` and `fed3025` did not raise it for `add --at`, so if that was used with one of them, the new version raises it as it starts, and
`ed87625` cannot be put back. A version from before 2026-12-15 does not look at the format: do not put one back once any of the three was done.

A server put back to a version that would lose addresses, while its directory holds none yet, is refused by the others: `status` shows it as not ready, and exits 1.

`status` says each server's `version`, unless it is older than this section. Commits between two releases share one, which ends in `.dev0` (`fcd25bc`, `b87b8c0` and `671fa38` say `0.1.0`, as that release does): going from one to another, note which servers you have done.

## Versions and support

`CHANGELOG.md` lists the releases, with what each one changes; a version it calls "not released" is not one.

**The number** is `MAJOR.MINOR.PATCH`, as in semantic versioning. A patch only mends: no format, protocol or call changes. Until `1.0.0`, a minor release may
change calls, and the changelog says which; after it, only a major one may. What the number covers is what this README and the docstrings describe: the
Python calls, the commands of `python -m raft_kv` with their exit codes and `--json`, and the names of metrics and log events. Not covered: names
that begin with `_`, `PLANTED_BUGS`, the wording of messages, and `tests/`. A version that ends in `.dev0` is a commit on the way to that release, and nothing here is promised of it.

**What a version opens and speaks** it says itself, and `status` says which format each server's directory is in. Compare the two *before* you put a version back:

```bash
python -m raft_kv --version
```

Commits before `0.1.0` have no `--version`: "Upgrading" says what they open.

| | Promised of a release |
|---|---|
| Data directories | It opens those of every earlier release. One in a newer format than it knows it refuses, and changes nothing in it. |
| Backups | It restores those of every earlier release. |
| Upgrading in place | From an earlier patch of the same minor release, or the last patch of the one before, one server at a time, unless the changelog says under "Upgrading" that every server must stop. Skipping a minor release is not tested: go through each. |
| Going back | To the release upgraded from, until something raises the directory's format ("Upgrading"). A patch never does. |
| Protocol | Servers and clients of the same protocol number work together; another number is refused, and logged. In an upgrade, use nothing new until all have it: a server that would lose what the others hold is refused too. |
| Python and systems | CPython 3.11 and 3.15, on macOS and Linux: what CI runs. Those between are not tested. |
| Fixes | In the next release. There are no patches to a release that is not the newest. |

**To make a release**, from a clean checkout:

1. Take `.dev0` off `raft_kv/version.py` and put the date in place of "not released" in `CHANGELOG.md`. Run everything, commit, and push.
2. Once CI and Mutants are green on that commit, tag it `vX.Y.Z`, and build from the tag.
3. In the next commit, add the release's package to `tests/fixtures` (its `README.md` has the command). From then on the tests roll from it and back, and open what it writes. Begin the next version in both files, as a
   patch: `X.Y.Z+1.dev0`, "not released".
4. The first change that is more than a mend makes that the next minor version, in both files.

`tests/test_version.py` fails if the version, the changelog, the packages and the code disagree, if a patch opens or speaks anything else than the version before it, or if a package is not the release it is named after.

## Versions from before the first release

Only for a cluster that has run a commit from before `0.1.0`:

- Upgrade every server together across the change that added session clocks (2026-12-06):
  register and session entries now carry `at` and `idle`, which an older server rejects as a bad
  entry while a newer one applies them, so a mixed cluster's replicas diverge. Older logs and
  snapshots open, and replay as they did.
- The log format changed on 2026-12-04 ("phase 6" in DECISIONS.md): entries are envelopes (`{"command": c}` and the session
  forms) and snapshots carry the session table. Data directories from before that do not open as
  intended; there is no migration.
- Data directories written before 2026-12-14 that hold anything nested deeper than 512 levels do
  not open: a result of 506 to about 960 levels recorded on Python 3.11, a snapshot of 509 or
  more, or anything Python 3.15 wrote deeper. Don't run old and new servers together if a result
  can nest past 505, since the old record it and the new record `BadResult`, so their tables
  differ; or if `snapshot()` can nest past 508, since a new follower stops on such a snapshot
  from an old leader. None of this can happen while results and snapshots stay shallow (DECISIONS.md, "A depth every
  version reads").
- Do not mix versions from before and after 2026-12-12 while `lease_reads` is on: the older closes
  the connection at the newer's answers, which carry a new field, and the cluster can stop
  committing. Turn leases off first, or stop every server.

## Backup and restore

A backup is one file with what the cluster held at one index. Take one from a server that does not lead:

```
python -m raft_kv snapshot 3 --servers ...        # from anywhere: server 3 writes all that was answered so far to its disk
python -m raft_kv backup /var/lib/raft/3 FILE     # on server 3's machine, while it runs: copies that to FILE, which must not exist
```

- **Do not copy the directory of a running server.** A third of such copies did not open (DECISIONS.md, "Backup and restore").
- A leader that others follow is refused, unless with `--leading`: it does nothing else while it makes the snapshot. With 96 MB of state in a million keys and election
  timeouts of 300 to 600 ms, writes stopped for 0.45 s, and it can lose its office. On a follower they go on.
- `backup` alone copies the newest snapshot there is, which can be old: a server makes one by itself only when its log has grown. It says when that one was made. It changes nothing in the directory, and works on that of a stopped server too.
- With no leader, `snapshot --stale` has a server write what it has applied, and says nothing of what it may lack.
- FILE holds all of the application's data, in the clear, and only its owner may read it. Copy it to another machine.

**To restore,** make a new cluster. Its servers have new ids, and it has a name of its own, so that nothing left of the old one can mix with it:

```
python -m raft_kv restore FILE /var/lib/raft/11 11 --cluster counter-2     # server 11, alone, has what FILE holds
python -m raft_kv init /var/lib/raft/12 12 --cluster counter-2             # the others begin empty
python -m raft_kv init /var/lib/raft/13 13 --cluster counter-2
```

**Restore for one server alone:** the same file restored for three makes three clusters. If `restore` is cut off, the directory does not open: delete it and restore again.

Start each with `RaftConfig(initial_voters=[11])` (server 11 does not start with any other), server 11 first; then `add 12 --at HOST:PORT` and `add 13 --at HOST:PORT`. Until both are added a
write is on one disk alone, or needs both servers there are: keep clients away until then if you can. Then point the clients at the new addresses.

- The new cluster has an id of its own in its state, and a server that holds entries of any other is refused, whatever its name says. If 12 or 13 was started with other `initial_voters` and
  has led or written, correct them, delete its directory and `init` it again before it is added.
- Every server of it must be of 2026-12-24 or later: older ones are refused, and do not open its directories (format 4).
- What was answered after the backup is gone. Stop what is left of the old cluster first: clients that still reach it write there.
- A client's session goes on, and a command it repeats is still done once. One whose session is from after the backup is told `SessionExpired`.
- **Try it before you need it:** `restore` checks that the file is whole, and only your state machine's `restore()` can say that it takes what is in it. A restore under another name and other ids disturbs nobody.
- Never put a backup in place of the directory of a server of a cluster that goes on: a server that is lost is replaced by a new one (`add`).

In a program: `Server.take_snapshot`, `Admin.snapshot`, `raft_kv.backup.backup` and `restore`.

## Metrics and health

`Server(..., metrics_address=("10.0.0.1", 9100))` serves three pages over HTTP, on a port of its own; it is off unless given:

- **`/metrics`**: the server's numbers in Prometheus's text format: role, term and who leads; log, commit and applied index; how far each
  peer is behind (on the leader) and how long ago it was heard; the size of the log and checkpoint; how long syncs, checkpoints and
  answers take, and how late the event loop runs; sessions; clients, and each limit that closed one; answers by outcome.
- **`/healthz`**: 200 while the server runs. One that stopped or failed closes the port, so take no answer for a no, once it was asked three times.
- **`/readyz`**: 200 while it is of use to clients: it knows a leader, has applied all but `ready_lag` (1,000) of the entries it has heard to
  be committed, and its disk answers (which is not looked at with `copy_limit=None`). Otherwise 503, and why. Do not restart a server for this: one that is alone, or whose disk
  hangs, is no better after it.

There is no TLS or password on that port, and whoever reaches it can read all of it: keep it on a network of your own. Nothing a client sent
is in it. It takes 100 connections a second, after 16 at once. The next 100 wait, for a second at most, and the system turns away the others or has them try again. So whoever floods that port slows the server little, but can keep your monitoring from an answer. `server.metrics()`, `metrics_text()` and `health()` give the same to your own code, on the server's event loop, without a port.

| to see | look at |
| --- | --- |
| no majority | `raft_leader_known` 0 on all that answer, `raft_leaderless_seconds` rising |
| elections that should not be | `raft_election_timeouts_total` and `raft_leader_changes_total` rising; then `raft_loop_late_seconds` and `raft_sync_seconds` for why |
| a server that is down | its own page does not answer, and `raft_peer_connected` is 0 on the others |
| one that hangs, or is cut off | `raft_peer_silent_seconds` rising on the leader; if its own page answers, it is the network |
| a slow disk | `raft_sync_seconds` on that server; `raft_disk_silent_seconds` rising if it hangs |
| a disk that fills | `raft_disk_free_bytes` under `raft_disk_wanted_bytes`: room for two snapshots of all that the last one and the log hold once that is at its longest, and 1 GiB, or a tenth of a disk under 10 GiB, at the least |
| a certificate to renew | `raft_certificate_left_seconds` under 30 days (2,592,000), or less for certificates that live for less than 90, by `file`: `cert`, `ca` or `client_ca`; and `raft_client_certificate_left_seconds`, of the clients that connect |
| a follower that is behind | `raft_peer_lag_entries` on the leader |
| a server that applies more slowly than the others | `raft_apply_behind_seconds` on its own page: about how long it has to apply what is committed |

## Logs

A server logs through Python's `logging`, with nothing set up for you. What the operator must act on goes to `raft_kv.server` at WARNING and ERROR. What
happened goes to `raft_kv.events`, some of it at INFO: elections, changes of members and leader, snapshots, peers that go and come, a disk or a process that is
slow, and who was refused. As lines of JSON, to a file:

```python
import logging
from raft_kv.events import JsonLines

handler = logging.FileHandler("raft.jsonl")
handler.setFormatter(JsonLines())
logging.getLogger("raft_kv").addHandler(handler)
logging.getLogger("raft_kv").setLevel(logging.INFO)
```

Each line has `time` (UTC), `level`, `logger` and `message`, and for an event `event`, `server` and what it is about (`peer`, `term`, `why`, `seconds`, ...).
Without `JsonLines` the message says the same, and a record's `raft` attribute holds the fields.

| event | says |
| --- | --- |
| `address`, `address_differs`, `no_address` | where the log says a server is; that this one was told otherwise; that it does not know where a voter is, and sends it nothing |
| `started`, `stopped`, `failed` | with what it began, and why it ended |
| `elected`, `stepped_down`, `leader_known`, `leader_lost`, `no_leader` | who leads, why one no longer does, and for how long nobody has (after 2 s, then ever more seldom) |
| `voters_changed`, `voters_committed`, `catch_up_started`, `catch_up_ended`, `transfer_started`, `transfer_failed`, `change_refused` | changes of members and of leader |
| `snapshot_taken`, `snapshot_failed`, `snapshot_sending`, `snapshot_sent`, `snapshot_received`, `snapshot_offered` | snapshots, the last one sent to a server that holds the entries and is slow to apply them; and one that could not be taken, for what the state machine holds |
| `handing_over` | a leader whose own snapshot is due, and slow, asks another to lead first |
| `gives_way` | a server that was elected with seconds more to apply than another asks that one to lead: it could answer nothing before that |
| `peer_gone`, `peer_silent`, `peer_back` | no connection to a peer; one on which nothing comes; and the end of either |
| `disk_slow`, `disk_hung`, `disk_answers`, `loop_held` | a sync as long as an election timeout; one past `copy_limit` with nothing done by the disk meanwhile, or on a leader; and this process itself doing nothing for that long |
| `disk_filling`, `disk_untold` | the disk has less free than `raft_disk_wanted_bytes`: at once, with each half of the rest gone, and once a day; or how much it has cannot be told, once |
| `admin` | who asked from outside for a change of members or leader, or for a snapshot |
| `peer_refused`, `client_refused`, `client_limited`, `connection_refused`, `tls_refused`, `authorize_failed` | who was not let in, or not allowed, and why |
| `refused_by` | another server takes no connection from this one, and what it gave as the reason, such as another cluster, another version, a data directory that is not the one it had, or a server that it does not know |
| `certificate_ends`, `certificate_ended`, `certificate_untold` | the server's certificate or a CA is to be renewed, or is over: once a day; or the server cannot tell when |
| `client_certificate_ends`, `client_certificate_ended` | a certificate that a client connected with is to be renewed, or is over: once a day |
| `voters_differ`, `cluster_unnamed` | a peer that is taken, though its settings are not as they should be |
| `log_cut`, `start_waits`, `heard_unrecorded`, `directory_unmarked` | what a server found or could not write of its own directory |

A server at work logs nothing for its requests. In `raft_kv.events`, of what repeats about one thing (a peer, the leader, the disk) 20 are logged at once and then one each 10 s, the last
always, with how many were left out (`unlogged`) and how long ago it was (`ago`); `no_leader` comes after 2 s, 4 s, 8 s and so on, and then once a minute. In `raft_kv.server`, who is refused is logged at most once a
minute for each peer and reason. A client's name, address and refused text can be in the log, cut short. The handler runs on the server's event loop: one that can
block belongs behind a `logging.handlers.QueueHandler` (which puts a traceback into `message`, so that `JsonLines` behind it writes no `error`).

## The node alone

`RaftNode` is one Raft server as a pure state machine, with no I/O, clock or randomness of its own, for whoever wants another transport or storage than `Server`'s. It is a port of a TypeScript core (`src/types.ts`, `rng.ts` and `node.ts` in the repository).

```python
import random
from raft_kv import RaftConfig, RaftNode, apply_record

node = RaftNode(my_id, cluster, host, RaftConfig(random=random.random), stored_state)
node.start()
# then: node.on_message(frm, msg), node.on_timer(kind), node.propose(cmd), node.read(token),
# node.change_config(voters), node.add_server(id), node.transfer_leadership(id),
# and node.end_batch() after each batch of inputs when RaftConfig.batch is on,
# and node.apply_more() while node.apply_pending() when RaftConfig.apply_pauses is on.
```

`host` implements `raft_kv.Host`: `send`, `now`, `set_timer`, `persist`, `sync`, `apply`,
`apply_pause`, `snapshot`, `restore`, `read_ready`, `read_refused`. Messages, log entries, snapshots and storage records are plain dicts in the
TypeScript wire format (camelCase keys, JSON-ready), so a recording's bytes are the same in both
languages; `apply_record` folds storage records into the state a restarting node is built from. `Server` is such a host: TCP between servers (`raft_kv.transport`, messages
checked against their shapes by `raft_kv.wire`), a log and checkpoints on disk (`raft_kv.storage`), and timers on the event loop's monotonic clock.

## Working on it

From a checkout, in `python/`:

```bash
python3 -m unittest discover -s tests -t .      # or: npm run test:python, from the root
python3 -m raft_kv.replay ../recordings         # replay recordings made by `npm run record`
npm run setup:python                            # once: .venv with the pinned tools in requirements-dev.txt
npm run typecheck:python                        # mypy --strict over the package and tests
npm run coverage:python                         # the suite under coverage.py; fails below fail_under (pyproject.toml), as CI does
npm run build:python                            # sdist (tests included) and wheel in dist/, pinned setuptools
python3 -m tests.flake <test ids> -n 20         # each test 20 times under CPU load, to find flaky ones
python3 -m tests.fuzz --seconds 600             # hostile clients against live servers; a finding names its seed
python3 -m tests.mutate                         # the planted bugs in tests/mutants.py are still caught (also .github/workflows/mutants.yml)
python3 -m tests.local_ci --commit <sha> --post  # CI's python job on this machine, posting a status if it passes
```

## How it is tested

Not by its own simulator. The TypeScript simulator records each node at its boundary, and
`raft_kv.replay` feeds a recording's inputs into this node, answers its questions from the recording,
and requires every call it makes, and every return value, to be the recorded line byte for byte.
`tests/fixtures` holds one recording per fault profile and one per planted bug; larger runs are
replayed from `npm run record` and `RECORD_DIR=... npm run test:replay` output. Results are in
`DECISIONS.md`, "Python core".

The server, client and storage are tested with real processes as well (`tests/test_processes.py`,
`tests/cluster.py`): three `tests/kv_server.py` processes behind a proxy that cuts connections
between chosen servers, with servers killed, paused, restarted and power-cut (unsynced data
dropped, or left torn, holed or garbled; or with their connections left open and silent,
`lose_power`) while clients run, and every client history checked by `raft_kv/linearizability.py`, a port
of the simulator's checker. `RAFT_PROC_SECONDS`, `RAFT_PROC_SEED` and `RAFT_PROC_BUGS` lengthen,
repeat or sabotage the fault run. They run on macOS and Linux (`tests/fileid.py`: the sync journal
needs each file's birth time, through `statx(2)` on Linux). Results are in `DECISIONS.md`,
"Real-process tests".

`raft_kv/jsjson.py` writes JSON as JavaScript does (`150`, not `150.0`; JavaScript's exponent
thresholds), so the comparison is on bytes rather than on parsed values.
