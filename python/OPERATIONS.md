# Operating a cluster

How to run a `raft_kv` cluster: set it up, watch it, back it up, upgrade it, replace a machine, and what to do when something is wrong. It uses one example throughout:
a cluster named `counter`, of three servers, with TLS. `README.md` says what each part does and why; this says what to do, in order. `tests/test_operations.py` takes the files and
commands below from this page and runs them against real servers. **What it cannot run, as all its "machines" are directories of one:** systemd, `sudo` and other users (it checks what they are asked for, not what they do), Prometheus (it works
the rules out by itself, without their `for`), and the installing of Python. Try those on machines of your own first.

| | |
|---|---|
| Machines | `10.0.0.1`, `10.0.0.2` and `10.0.0.3`, one server on each. Three go on without any one of them, five without any two. Put them where one fault does not take two |
| Port 7000 | the servers', between themselves: let only the servers' machines reach it |
| Port 7001 | the clients', and the administrator's |
| The administrator's machine | none of the three: it has the cluster's CA, and the certificate of `ops`, who may add and remove servers |
| Port 9100 | metrics, with no password: let only your monitoring reach it |
| `/opt/counter` | the program, the scripts, and a virtual environment `venv` with `raft_kv` in it |
| `/etc/counter` | this machine's settings and certificate |
| `/var/lib/counter/raft` | this server's data. A local disk: a server's word to the others rests on what it holds |
| `/var/backups/counter` | backups, on the machine that makes them |
| user `counter` | runs the server, and owns `/var/lib/counter` and `/var/backups/counter` |

Keep the machines' clocks in step (NTP): sessions age by them.

## The files

The program, the same on every machine. Put your own state machine in place of `Counter`, and see `README.md`, "Server", for what it must be. Every client may do everything in it: to change that, and to limit how fast one may ask, see `README.md`, "Quotas and rights". **`/opt/counter/serve.py`**

```python
"""One server of the cluster: serve.py SETTINGS. SIGTERM stops it, SIGHUP has it read its certificates again.

Exits 0 if told to stop, 1 if it could not start, which is worth trying again, and 3 if it ran and stopped for a fault, which somebody is to look at first."""
import asyncio
import json
import logging
import random
import signal
import sys

from raft_kv import RaftConfig
from raft_kv.events import JsonLines
from raft_kv.server import TLS, Server

log = logging.getLogger("raft_kv.program")


class Counter:
    def __init__(self):
        self.n = 0

    def apply(self, command):  # what a client sent: all of it is checked before anything changes, and refused by raising
        add = command["add"]
        if type(add) is not int or abs(add) > 1_000_000:
            raise ValueError("add takes a whole number, of a million at most")
        self.n += add
        return self.n

    def snapshot(self):
        return {"n": self.n}

    def restore(self, data):
        self.n = data["n"]

    def query(self, what):
        return self.n


async def main(settings):
    stop, reload, loop = asyncio.Event(), asyncio.Event(), asyncio.get_running_loop()
    for sig, event in ((signal.SIGTERM, stop), (signal.SIGINT, stop), (signal.SIGHUP, reload)):
        loop.add_signal_handler(sig, event.set)
    try:
        with open(settings) as f:
            s = json.load(f)
        peers, clients = ({int(i): (host, port) for i, (host, port) in s[k].items()} for k in ("peers", "clients"))
        least, most = s["election_timeout_ms"]
        config = RaftConfig(random=random.random, batch=True, initial_voters=s["initial_voters"], election_timeout_min_ms=least, election_timeout_max_ms=most)
        server = Server(s["id"], peers, s["data"], Counter(), config,
                        cluster=s["cluster"], client_addresses=clients, tls=TLS(**s["tls"]), admins=s["admins"],
                        metrics_address=(peers[s["id"]][0], s["metrics_port"]))
        await server.start()
    except Exception as e:
        log.error("not started: %s: %s", type(e).__name__, e)
        return 1
    while not stop.is_set() and server.failure is None:
        if reload.is_set():
            reload.clear()
            try:
                server.reload_tls()
                log.info("the certificates were read again")
            except Exception as e:  # the old ones stay in use
                log.error("the certificates were not changed: %s: %s", type(e).__name__, e)
        try:
            async with asyncio.timeout(0.2):
                await stop.wait()
        except TimeoutError:
            pass
    await server.stop()
    return 0 if server.failure is None else 3


handler = logging.StreamHandler()
handler.setFormatter(JsonLines())
logging.getLogger("raft_kv").addHandler(handler)
logging.getLogger("raft_kv").setLevel(logging.INFO)
sys.exit(asyncio.run(main(sys.argv[1])))
```

Its settings, of which only `id` differs from machine to machine. **`/etc/counter/server.json`**

```json
{
  "id": 1,
  "cluster": "counter",
  "data": "/var/lib/counter/raft",
  "peers": {"1": ["10.0.0.1", 7000], "2": ["10.0.0.2", 7000], "3": ["10.0.0.3", 7000]},
  "clients": {"1": ["10.0.0.1", 7001], "2": ["10.0.0.2", 7001], "3": ["10.0.0.3", 7001]},
  "initial_voters": [1, 2, 3],
  "election_timeout_ms": [500, 1000],
  "metrics_port": 9100,
  "admins": ["ops"],
  "tls": {"cert": "/etc/counter/server.pem", "key": "/etc/counter/server.key", "ca": "/etc/counter/ca.pem", "revoked": "/etc/counter/revoked"}
}
```

**`initial_voters` is never changed**, whoever joins or leaves later: it says who was there at the very beginning.

`election_timeout_ms` is how long the others wait for a leader that has gone silent before they elect another, so about how long writes stop when one is lost. The library's own, 150 to 300 ms, is for machines with nothing else to do: on a busy one, leaders then change for no
reason. Give every server the same.

The service. A machine that restarts starts its server. One that could not start is tried again every 5 seconds, so it comes up by itself once what kept it from it is put right; one that ran and stopped for a fault stays down until you have looked at it ("When something is wrong"). **`/etc/systemd/system/counter.service`**

```ini
[Unit]
Description=counter cluster server
After=network-online.target
Wants=network-online.target
RequiresMountsFor=/var/lib/counter

[Service]
User=counter
ExecStart=/opt/counter/venv/bin/python /opt/counter/serve.py /etc/counter/server.json
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=5
RestartPreventExitStatus=3
RestartForceExitStatus=SIGHUP
LimitNOFILE=8192

[Install]
WantedBy=multi-user.target
```

(`RestartForceExitStatus` is for a reload that comes in the first moments of a start, before the program listens for it: that ends it, and systemd would take it for a wish.)

What the administrator types, on the administrator's machine. **`/opt/counter/admin`**

```sh
#!/bin/sh
# admin status, admin add 4 ..., admin remove 1, admin transfer 2, admin snapshot 3
exec /opt/counter/venv/bin/python -m raft_kv "$@" --servers 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001 \
  --cert /etc/counter/ops.pem --key /etc/counter/ops.key --ca /etc/counter/ca.pem
```

A certificate from the cluster's own CA, for a server or a client. **`/opt/counter/certificate`**

```sh
#!/bin/sh
# certificate server 1, or certificate client ops: writes server-1.pem and server-1.key here, where ca.pem and ca.key are
set -eu
umask 077
name=$1-$2
openssl ecparam -name prime256v1 -genkey -noout -out "$name.key"
openssl req -new -sha256 -key "$name.key" -subj "/CN=$name" -out "$name.csr"
echo "subjectAltName=URI:raft://$1/$2" > "$name.ext"
openssl x509 -req -sha256 -in "$name.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -extfile "$name.ext" -out "$name.pem"
rm "$name.csr" "$name.ext"
```

## Setting it up

**1. The CA and the certificates,** on the administrator's machine, with `admin` and `certificate` in `/opt/counter`, and the virtual environment of step 2: whoever has `ca.key` can be any server and any client. Keep a copy of `ca.key` where a fire does not take both: without it no server can be added.

```bash
sudo chmod 755 /opt/counter/admin /opt/counter/certificate
mkdir -m 700 counter-ca && cd counter-ca
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -sha256 -key ca.key -subj "/CN=counter cluster" -days 3650 -out ca.pem
for i in 1 2 3; do /opt/counter/certificate server $i; done
/opt/counter/certificate client ops
```

On this machine put `ca.pem`, `client-ops.pem` as `ops.pem` and `client-ops.key` as `ops.key` in `/etc/counter`, for the administrators alone to read. Each program that is a client gets a certificate with a name of its own.

**2. Each server's machine.** Put the files above in their places, and make the virtual environment: `sudo python3 -m venv /opt/counter/venv` (3.11 or newer), and `raft_kv`'s wheel, which you built, into it with its `pip install`: by its file, as nobody has published `raft-kv` on PyPI, and one that is there would be another's. Then the user and the directories:

```bash
sudo useradd --system --shell /usr/sbin/nologin counter
sudo install -d -o root -g counter -m 750 /etc/counter
sudo install -d -o counter -g counter -m 700 /var/lib/counter /var/backups/counter
sudo chmod 755 /opt/counter/admin /opt/counter/certificate /opt/counter/backup
sudo chmod 644 /opt/counter/serve.py /etc/counter/server.json
```

Then its certificate, from where you copied `ca.pem` and its own `server-N` files to, here server 1's. The server must be able to read the key, and nobody else:

```bash
sudo install -o root -g counter -m 644 ca.pem /etc/counter/ca.pem
sudo install -o root -g counter -m 644 server-1.pem /etc/counter/server.pem
sudo install -o root -g counter -m 640 server-1.key /etc/counter/server.key
sudo touch /etc/counter/revoked && sudo chmod 644 /etc/counter/revoked
```

Delete the copies that you installed from.

**3. The data directory,** on each server's machine, with its own number. **Once in a server's life:** never again under that number, whatever happened to the disk.

```bash
sudo -u counter /opt/counter/venv/bin/python -m raft_kv init /var/lib/counter/raft 1 --cluster counter
```

**4. Start them,** on each server's machine:

```bash
sudo systemctl enable --now counter
```

**5. See that all is well,** on the administrator's machine, where every `admin` command below is typed too. It exits 0 once it is: all three `ready`, one of them the leader, and `voters 1, 2, 3`.

```bash
/opt/counter/admin status
```

**6. Then, before any data that matters is in it:** set up the alerts and the backup below, restore a backup once, and stop one server to see an alert come and the clients go on.

## Watching it

Scrape `http://10.0.0.1:9100/metrics` and the same of the others, as a job named `counter`. These, as Prometheus rules, are worth waking someone for, or a look the next day (`severity`):

```yaml
groups:
- name: counter
  rules:
  - {alert: NoLeader, expr: 'max(raft_leader_known) == 0', for: 30s, labels: {severity: page}}
  - {alert: ServerDown, expr: 'up{job="counter"} == 0', for: 1m, labels: {severity: page}}
  - {alert: ServerNotHeard, expr: 'raft_peer_lag_entries unless on (instance, peer) raft_peer_silent_seconds <= 10', for: 1m, labels: {severity: page}}
  - {alert: DiskHangs, expr: 'raft_disk_silent_seconds > 5', labels: {severity: page}}
  - {alert: DiskFilling, expr: 'raft_disk_free_bytes < raft_disk_wanted_bytes', labels: {severity: page}}
  - {alert: SnapshotFails, expr: 'raft_snapshot_failing == 1', for: 5m, labels: {severity: page}}
  - {alert: FollowerBehind, expr: 'raft_peer_lag_entries > 10000', for: 5m, labels: {severity: look}}
  - {alert: AppliesTooSlowly, expr: 'raft_apply_behind_seconds > 10', for: 5m, labels: {severity: look}}
  - {alert: CertificateEndsSoon, expr: 'raft_certificate_left_seconds < 3 * 86400', for: 1h, labels: {severity: page}}
  - {alert: CertificateEnds, expr: 'raft_certificate_left_seconds < 30 * 86400', labels: {severity: look}}
  - {alert: ClientCertificateEnds, expr: 'raft_client_certificate_left_seconds < 30 * 86400', labels: {severity: look}}
  - {alert: LeaderChanges, expr: 'increase(raft_leader_changes_total[1h]) > 3', labels: {severity: look}}
  - {alert: SessionsRefused, expr: 'increase(raft_sessions_refused_total[10m]) > 0', labels: {severity: look}}
```

`DiskHangs` needs servers of 2026-12-31 or later: older ones have no `raft_disk_silent_seconds`. Until all are upgraded, have `raft_sync_running_seconds > 5` beside it, which also fires for a snapshot that takes that long on a disk that works.

(`ServerNotHeard` goes by the leader alone, which is who has `raft_peer_lag_entries`, of each other member: servers that follow do not talk to each other, so between them silence is no fault. A full table of sessions is none either: the oldest make room. With
several clusters in one Prometheus, name the job in every rule. An upgrade may set off `LeaderChanges`, and `ServerDown` if it keeps a server down for over a minute.)

The three rules for certificates are for those made as above, for a year. For certificates that live for less than 90 days, put lower numbers, or they come too early, and for some never fall silent.

`ClientCertificateEnds` is of a client or of `ops`; `/opt/counter/admin status` says whose. It goes by what clients showed the servers as they connected, so once a client has a new one it goes on for a day after the last use of the old. To have it silent at once, and be sure that the old one is out of use, revoke the old one by its serial, which the log says ("Certificates").

`DiskFilling` comes while there is still room for two snapshots of all that the server holds, and at the latest with 1 GiB left (a tenth of a disk of under 10 GiB). A snapshot is written beside the one before it and the log, which grows to four times that, so a disk that
has room left can still be too full for the next. For the rule to stay silent, give the data a disk of sixteen times the largest that `raft_checkpoint_bytes` will be, or 20 GB: no snapshot is taken of a state over 1 GiB. A server that cannot tell how much room there is says so once in its log
(`disk_untold`), and has none of these metrics, so the rule never comes: watch that disk yourself.

With one of three servers down nothing has stopped yet, but the next fault stops everything: that is why `ServerDown` is worth waking someone for. Two things the servers do not say, so watch them yourself:

- **The last day of a certificate that is not used every day.** The servers tell of their own, of the CA, and of those that clients and administrators connected with in the last 25 hours. If no backup or other program uses `ops` daily, run this every day on the administrator's machine, for `ops.pem`, without which you are locked out, and the same for a client that seldom connects; it exits 1 when less than 30 days are left:

```bash
openssl x509 -checkend 2592000 -noout -in /etc/counter/ops.pem
```

- **The newest backup's age,** where the backups are kept.

The program's log is lines of JSON, in the journal (`journalctl -u counter -o cat`); lines that are not are Python's own, of an error nobody foresaw. Whatever is at `ERROR` needs a look. `README.md`, "Metrics and health" and "Logs", lists all that is measured and said.

## Backing it up

On one server's machine, here server 3's, as the user `counter`, from a timer, as often as the writes you can afford to lose. **`/opt/counter/backup`**

```sh
#!/bin/sh
# Writes a new file in /var/backups/counter, and says its name last.
set -eu
file=/var/backups/counter/$(date -u +%Y%m%dT%H%M%SZ)
if /opt/counter/admin status | grep -q '^3 .* leader '; then  # its writes would wait for the snapshot: another leads first
  /opt/counter/admin transfer 2 || /opt/counter/admin transfer 1
fi
/opt/counter/admin snapshot 3
/opt/counter/venv/bin/python -m raft_kv backup /var/lib/counter/raft "$file"
echo "$file"
```

It needs the certificate of `ops` on that machine (so whoever has that machine can do what an administrator can):

```bash
sudo install -o root -g counter -m 644 client-ops.pem /etc/counter/ops.pem
sudo install -o root -g counter -m 640 client-ops.key /etc/counter/ops.key
```

It exits with another number than 0 if there is no new file: have the timer tell you. It says up to which entry the file holds all: keep that with it. Then copy the file to another place, encrypted if the data is private: it holds all of it, in the clear. Delete old ones there as you see fit. Never copy the data directory of a running server instead.

## Restoring

For when a majority of the servers is gone for good, or the data itself was ruined by a client. What was written after the backup is lost. The restored cluster is a **new** one: new numbers, a new name, and the old one's servers must not run.

**First, if a server of the old cluster still runs, do not restart it.** What it has is most often newer than any backup; but one that was restarted since the others went knows only its last snapshot to be confirmed, which can be older. Have it write what it knows, here server 3:

```bash
/opt/counter/admin snapshot 3 --stale
```

If it says that server 3 leads, that is from before the others went: ask again after a few seconds. Then, on its machine:

```bash
sudo -u counter /opt/counter/venv/bin/python -m raft_kv backup /var/lib/counter/raft /var/backups/counter/last-$(date -u +%Y%m%dT%H%M%SZ)
```

It says up to which entry the file holds all. **Restore the file with the highest entry,** be it this one, one of another server that is left, or your newest backup. None can say what it lacks: the last writes may have been on the others alone. (If the data was ruined, use a backup from
before that.)

Now stop every server that is left, for good (`sudo systemctl disable --now counter`), and see that those you cannot reach do not start if their machines come back: two of three would be the old cluster again. **Delete no data directory** until the new cluster runs and you have seen that nothing is missing.

**1. Settings.** On three machines, which may be the old ones: `id` 11, 12 and 13, `"cluster": "counter-2"`, `"initial_voters": [11]`, and `peers`, `clients` and the list in `admin` with the new numbers. Certificates for `server 11`, `12` and
`13`, installed as in "Setting it up". From a new CA, no client or server of the old cluster is taken by this one, and every client needs a new certificate; from the same, copy the old `revoked`. The timer of the backup, and the numbers in `backup`, go with them. On each machine that
was one of the old cluster's, move its data out of the way:

```bash
sudo mv /var/lib/counter/raft /var/lib/counter/raft-$(date -u +%Y%m%dT%H%M%SZ)
```

**2. The data.** Copy the file to server 11's machine, and there alone, with its own name in place of `last-20261224T120000Z`:

```bash
sudo install -o counter -g counter -m 600 last-20261224T120000Z /var/backups/counter/restored
sudo -u counter /opt/counter/venv/bin/python -m raft_kv restore /var/backups/counter/restored /var/lib/counter/raft 11 --cluster counter-2
```

Then an empty directory on each of the others, with its own number:

```bash
sudo -u counter /opt/counter/venv/bin/python -m raft_kv init /var/lib/counter/raft 12 --cluster counter-2
```

**3. Start** all three, and once server 11 leads, add the others. Keep clients away until both are in: until then a write can be on one disk alone.

```bash
/opt/counter/admin add 12 && /opt/counter/admin add 13 && /opt/counter/admin status
```

If that stops halfway, type only what is left of it: a server that is a voter already is not added twice.

**Practise this** on other machines, with a real backup, before you need it: only your own `restore()` can say that it takes what is in the file.

## Upgrading

`README.md`, "Upgrading", has the whole procedure and its exceptions; read `CHANGELOG.md` first. One server at a time, those that follow first. For each, see that all is well:

```bash
/opt/counter/admin status
```

On its machine stop it, install the new version into `/opt/counter/venv`, and start it:

```bash
sudo systemctl stop counter
```

```bash
sudo systemctl start counter
```

And wait until all is well again before the next:

```bash
until /opt/counter/admin status; do sleep 1; done
```

The leader last, once it has handed over, here to server 2 (which is refused if server 2 leads already):

```bash
/opt/counter/admin transfer 2
```

A restart for any other reason, such as the system's own updates or a change in `server.json`, goes the same way.

## Replacing a machine

For one that is lost, or to be retired. The new machine's server has a **new number**, here 4, on `10.0.0.4`, whatever the old one's was: a server that comes back without its data under its old number can lose what was confirmed.

**1.** On the new machine: the files above, with `"id": 4`, server 4 added to `peers` and `clients`, and `initial_voters` as it was; a certificate for `server 4`; and `/etc/counter/revoked` as a server that runs has it, or those who were shut out are let in here. All as in "Setting it up", then:

```bash
sudo -u counter /opt/counter/venv/bin/python -m raft_kv init /var/lib/counter/raft 4 --cluster counter
sudo systemctl enable --now counter
```

**2.** Two commands, and which comes first depends on the old server. **If it is down, `remove`, then `add`:** the two that are left are needed until then as they were before, and while a dead one is a voter the others may refuse the new one. **If it still runs, `add`, then `remove`:** so there are always three.
Mind the number that you remove. The others need no restart: they are told where the new one is.

```bash
/opt/counter/admin remove 1
```

```bash
/opt/counter/admin add 4 --at 10.0.0.4:7000 --clients-at 10.0.0.4:7001
```

Type the second only once the first has said that it is done. If one says that something is not committed yet, a leader was elected just now: run it again. If `add` says that server 4 is no longer being caught up, look at its log and the leader's, then run it again. If it says that server 4 is a voter
already, it is done.

**3.** Take the old one out of your monitoring, stop it if it still runs (`sudo systemctl disable --now counter`), delete its data, so nobody starts it again, and revoke its certificate ("Certificates", below; here the line is `raft://server/1`), **always:** taken out or not, whoever has its key can write to the cluster as a leader would, until then. Its number is never used again, so the line stays.

**4.** Put server 4 in place of server 1 in `admin`, in `backup` if it is named there (and see that a server that is left makes the backups), in your clients' lists and in your monitoring, and in the `peers` and `clients` of the others' `server.json`, for their next restart.

## Certificates

**New ones,** well before the old expire (`CertificateEnds` says 30 days before), one machine at a time: make it (`/opt/counter/certificate server 1`), install it as in "Setting it up", then:

```bash
sudo systemctl reload counter
```

The log says `the certificates were read again`, or why not (`the certificates were not changed`). Then the old ones stay in use, but the next start fails: put it right now. `ops` and the clients need new ones too (`ClientCertificateEnds`): replace the program's files and start it again, as it may keep the connection that it made with the old. Then revoke the old one by its serial, or the servers warn of it for another day.

**To shut one out,** a client or a server, add its name to `/etc/counter/revoked` on every server, and reload each. A later certificate of that name is shut out too: `README.md`, "TLS", says how to name one certificate alone.

```bash
echo raft://client/billing | sudo tee -a /etc/counter/revoked
sudo systemctl reload counter
```

**See in each server's log that the certificates were read again:** with a line in `revoked` that it does not understand, nobody is shut out, and its next start fails.

## When something is wrong

Begin with `/opt/counter/admin status`, and the last `ERROR` in the log of the server concerned.

| What you see | What to do |
|---|---|
| One server is down, the others well | Start it (`sudo systemctl start counter`). It catches up by itself. If its machine or disk is lost, replace it |
| `no server says that it leads` | A majority is needed: 2 of 3. Bring back the servers that are down, or the network between them. Never edit `initial_voters` or `init` anything to get a leader: that loses data |
| A majority is lost for good | "Restoring" |
| `DiskFilling`, or `disk_filling` in the log | Make room on that machine, or give it a larger disk, on every server that says so: they hold the same, and may all fill at once. The data itself is not to be deleted: what can go is whatever else is on that disk |
| It stopped, and says the disk is full (`DiskFull`) | Make room, then start it. Nothing that it answered is lost |
| It stopped with `OldDirectory` | Its data is an older copy, such as a restored disk image. Its directory does not open again: start it on the newest there is, or replace it |
| It stopped with `VotersMismatch` | `initial_voters` is not the same everywhere. The wrong one may be another, which may still run: compare them all. **Stop the wrong one, and never start it on its data again, not even with the setting corrected:** it may have led by itself, and what it took then would replace what the others confirmed. Start those that are right, then replace the wrong one, under a new number |
| `not started: ...` in the log, every few seconds | It says why, and comes up by itself once that is put right: a file that `counter` cannot read, a mistake in the settings, a port in use, a certificate that expired, another server's directory. If the data is gone, replace the server; do not `init` its number again |
| `ServerNotHeard`, though its own page answers | The network between the servers, port 7000, or a certificate: see `tls_refused` in both logs |
| `refused_by` in the log | The other server, `peer`, takes nothing from that one: its vote and its answers do not count there, though it may still follow the leader. `why` is the reason, and mostly what to do; the log of the other has more. A new server says it until it is added |
| `DiskHangs`, or `disk_slow` in the log | The disk. The cluster goes on without that server; look at the machine, and replace it if it does not get better |
| `SnapshotFails`, or `snapshot_failed` in the log | Your state machine holds something that cannot be written, and the log says what. All goes on, but the log grows, and no backup can be made. Have a command put the state right, or install a program whose `snapshot()` can write it; then `admin snapshot` of each server |
| `CertificateEnds`, or `certificate_ends` in the log | `file` says which: for `cert`, a new one ("Certificates"). For `ca`, the CA itself: `README.md`, "TLS", "Another CA", and begin at once, as everyone needs a new certificate |
| `ClientCertificateEnds`, or `client_certificate_ends` in the log | `admin status` names the client: a new one for it, or for `ops` ("Certificates"). If it has one already, the old one was used in the last day, perhaps by another program of that name: once that has the new one too, revoke the old by the serial in the log. If the client is gone for good, revoke its name |
| `AppliesTooSlowly`, or `gives_way` in the log | If the others have little to apply, that server is slower than they are, and falls behind for as long as commands come at this rate. Its log grows, on disk and in memory, until the leader's next snapshot covers half of what it has to apply: it takes that in its place (`snapshot_offered` in the leader's log), and falls behind again. Not while the leader needs it for a majority, as with another of three servers down: then the log grows until that one is back. Until it has caught up it is no use as the leader: if the others stop, writes wait for it. Look for what slows that machine; else replace it, or have the clients send less |
| Leaders change often | With `handing_over` in the log before each: a leader whose snapshot would take long, to make or to write to its disk, has another lead first, which is as it should be. With `gives_way`: one that was elected far behind, see above. Else `raft_loop_late_seconds` and `raft_sync_seconds` on the leader: an overloaded machine or a slow disk |
| Clients get `SessionLimit` or `OverRate` | One of them asks too much: `raft_client_limits_total`, and `README.md`, "Quotas and rights" |

**Never,** whatever the hurry: start a server on an empty or restored directory under a number that has run; run two servers with one directory's copy; or restart all servers at once because one is slow.
