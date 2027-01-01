"""OPERATIONS.md, done as it says: its files and commands are taken from the page and run, with each "machine" a directory and a port range of this one.

What stands in for a machine: /opt, /etc and /var are looked for under a directory of its own, and 10.0.0.N:PORT is a free port here. `sudo` runs the command
and `install` installs, and both write down for whom; `systemctl` starts, stops and signals what the unit file's ExecStart names, as systemd would, without
starting it again when it ends. Machine DESK is the administrator's."""

import asyncio
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import unittest
import urllib.request
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Callable, Optional

from raft_kv.client import Client
from raft_kv.errors import CommandFailed
from raft_kv.tls import TLS

from .cluster import PYTHON_DIR
from .test_transport import free_ports

GUIDE = os.path.join(PYTHON_DIR, "OPERATIONS.md")
DESK = 9
SYSTEMCTL = """#!/bin/sh
set -eu
pid=$MACHINE/pid
case "$*" in
"enable --now counter"|"start counter")
  cd "$MACHINE"; {exec} >> "$MACHINE/journal" 2>&1 & echo $! > "$pid" ;;
"stop counter"|"disable --now counter")
  kill -TERM "$(cat "$pid")"; while kill -0 "$(cat "$pid")" 2> /dev/null; do sleep 0.05; done ;;
"reload counter") {reload} ;;
*) echo "systemctl $*: not known here" >&2; exit 1 ;;
esac
"""
SUDO = """#!/bin/sh
as=root
if [ "$1" = -u ]; then as=$2; shift 2; fi
echo "$as $*" >> "$MACHINE/ran"
exec "$@"
"""
#: Installs without the owner and the group, which only root can give, and writes down: owner group mode path.
INSTALL = """#!/bin/sh
set -eu
owner=- group=- mode=- dir=
while :; do case "$1" in
-o) owner=$2; shift 2 ;; -g) group=$2; shift 2 ;; -m) mode=$2; shift 2 ;; -d) dir=-d; shift ;; *) break ;; esac; done
if [ -n "$dir" ]; then for x in "$@"; do echo "$owner $group $mode $x" >> "$MACHINE/owned"; done
else for x in "$@"; do :; done; echo "$owner $group $mode $x" >> "$MACHINE/owned"; fi
exec {install} $dir -m "$mode" "$@"
"""

Pages = list[dict[str, float]]


def unheard(p: dict[str, float]) -> bool:
    silent = {k.partition("{")[2]: v for k, v in p.items() if k.startswith("raft_peer_silent_seconds")}
    return any(k.startswith("raft_peer_lag_entries") and not silent.get(k.partition("{")[2], 11) <= 10 for k in p)


#: The guide's rules: what each says, for how long, and what it comes to for the pages of those servers that answer. None: not of one page.
ALERTS: dict[str, tuple[str, str, Optional[Callable[[Pages], bool]]]] = {
    "NoLeader": ("max(raft_leader_known) == 0", "30s", lambda ps: max(p["raft_leader_known"] for p in ps) == 0),
    "ServerDown": ('up{job="counter"} == 0', "1m", None),
    "ServerNotHeard": ("raft_peer_lag_entries unless on (instance, peer) raft_peer_silent_seconds <= 10", "1m", lambda ps: any(map(unheard, ps))),
    "DiskHangs": ("raft_disk_silent_seconds > 5", "", lambda ps: any(p["raft_disk_silent_seconds"] > 5 for p in ps)),
    "DiskFilling": ("raft_disk_free_bytes < raft_disk_wanted_bytes", "", lambda ps: any(p["raft_disk_free_bytes"] < p["raft_disk_wanted_bytes"] for p in ps)),
    "SnapshotFails": ("raft_snapshot_failing == 1", "5m", lambda ps: any(p["raft_snapshot_failing"] == 1 for p in ps)),
    "FollowerBehind": ("raft_peer_lag_entries > 10000", "5m", lambda ps: any(k.startswith("raft_peer_lag_entries") and v > 10000 for p in ps for k, v in p.items())),
    "AppliesTooSlowly": ("raft_apply_behind_seconds > 10", "5m", lambda ps: any(p["raft_apply_behind_seconds"] > 10 for p in ps)),
    "CertificateEnds": ("raft_certificate_left_seconds < 30 * 86400", "", lambda ps: any(k.startswith("raft_certificate") and v < 30 * 86400 for p in ps for k, v in p.items())),
    "ClientCertificateEnds": ("raft_client_certificate_left_seconds < 30 * 86400", "", lambda ps: any(p.get("raft_client_certificate_left_seconds", 1e9) < 30 * 86400 for p in ps)),
    "CertificateEndsSoon": ("raft_certificate_left_seconds < 3 * 86400", "1h", lambda ps: any(k.startswith("raft_certificate") and v < 3 * 86400 for p in ps for k, v in p.items())),
    "LeaderChanges": ("increase(raft_leader_changes_total[1h]) > 3", "", None),
    "SessionsRefused": ("increase(raft_sessions_refused_total[10m]) > 0", "", lambda ps: any(p["raft_sessions_refused_total"] > 0 for p in ps)),
}


def read_guide() -> tuple[dict[str, str], dict[str, list[str]]]:
    """The files that the guide gives, by path, and its commands, by heading."""
    with open(GUIDE, encoding="utf-8") as f:
        text = f.read()
    files = dict(re.findall(r"\*\*`(/[^`]+)`\*\*\n\n```\w+\n(.*?)```\n", text, re.S))
    commands = {}
    for section in re.split(r"^## ", text, flags=re.M)[1:]:
        commands[section.partition("\n")[0]] = re.findall(r"^```bash\n(.*?)^```$", section, re.S | re.M)
    return files, commands


@unittest.skipUnless(os.path.exists(GUIDE), "the guide is not beside the tests: they run against an installed package")
@unittest.skipUnless(sys.platform in ("darwin", "linux") and shutil.which("openssl"), "needs macOS or Linux, and openssl")
class GuideTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.root = os.path.realpath(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.files, self.commands = read_guide()
        self.done: set[tuple[str, str]] = set()
        ports = [(host, port) for host in (1, 2, 3, 4) for port in (7000, 7001, 9100)]
        self.ports = dict(zip(ports, free_ports(len(ports))))
        self.addCleanup(self.kill_all)
        self.machines: list[int] = []

    def kill_all(self) -> None:
        for m in self.machines:
            try:
                with open(os.path.join(self.root, str(m), "pid")) as f:
                    os.kill(int(f.read()), signal.SIGKILL)
            except (FileNotFoundError, ProcessLookupError):
                pass

    def here(self, text: str, m: int) -> str:
        """What the guide says, on what stands in for machine m."""
        text = re.sub(r"(?<![\w.])/(opt|etc|var)/", rf"{self.root}/{m}/\1/", text)
        text = text.replace(f"{self.root}/{m}/opt/counter/venv/bin/python", sys.executable)  # last, as it may be in /opt itself
        text = re.sub(r"10\.0\.0\.(\d)(:|\", )(\d+)", lambda x: f"127.0.0.1{x[2]}{self.ports[int(x[1]), int(x[3])]}", text)
        return re.sub(r'("metrics_port": )(\d+)', lambda x: x[1] + str(self.ports[m, int(x[2])]), text)

    def machine(self, m: int) -> None:
        """A machine with the guide's files in their places, and nothing done yet."""
        root = os.path.join(self.root, str(m))
        for d in ("opt/counter", "etc/counter", "etc/systemd/system", "var/lib", "var/backups", "bin"):
            os.makedirs(os.path.join(root, d))
        for path, text in self.files.items():
            if m != DESK or path in ("/opt/counter/admin", "/opt/counter/certificate"):
                with open(root + path, "w") as f:
                    f.write(self.here(text, m))
        unit = self.here(self.files["/etc/systemd/system/counter.service"], m)
        does = dict(re.findall(r"^(Exec\w+)=(.*)$", unit, re.M))
        for name, text in (("sudo", SUDO), ("useradd", "#!/bin/sh\n"), ("install", INSTALL.replace("{install}", str(shutil.which("install")))),
                           ("systemctl", SYSTEMCTL.replace("{exec}", does["ExecStart"]).replace("{reload}", does["ExecReload"].replace("$MAINPID", '"$(cat "$pid")"')))):
            with open(os.path.join(root, "bin", name), "w") as f:
                f.write(text)
            os.chmod(os.path.join(root, "bin", name), 0o755)
        self.machines.append(m)

    async def sh(self, m: int, command: str, code: int = 0, cwd: str = ".", within: float = 60) -> str:
        """Runs a command on a machine, and returns what it said. If it fails, or takes longer, the test does, and says what the command and every
        server said last: one that waits for the cluster, at the desk, does not show which of them is why."""
        root = os.path.join(self.root, str(m))
        env = {**os.environ, "PATH": f"{root}/bin:{os.environ['PATH']}", "MACHINE": root}
        if PYTHON_DIR in map(os.path.abspath, sys.path):  # these tests' raft_kv, unless it is an installed one
            env["PYTHONPATH"] = PYTHON_DIR
        with tempfile.TemporaryFile("w+", encoding="utf-8", errors="replace") as out:  # not a pipe, which the servers that it starts would keep open
            p = await asyncio.create_subprocess_exec("sh", "-euc", self.here(command, m), stdout=out, stderr=out, env=env, cwd=os.path.join(root, cwd), start_new_session=True)
            try:
                async with asyncio.timeout(within):
                    got: Optional[int] = await p.wait()
            except TimeoutError:
                got = None
            finally:
                if p.returncode is None:  # and what it runs in the foreground
                    os.killpg(p.pid, signal.SIGKILL)
                    await p.wait()
            out.seek(0)
            said = out.read()
        if got != code:
            if got is None:
                said += f"\nstopped after {within} s"
            self.give_up(f"{got} != {code}: on machine {m}: {command}\n{said[-10000:]}")
        return said

    def give_up(self, why: str) -> None:
        """Fails, and says what each server said last."""
        self.fail("\n".join([why, *(f"--- machine {m}:\n{self.journal(m)[-3000:]}" for m in self.machines)]))

    @asynccontextmanager
    async def in_time(self, seconds: float) -> AsyncIterator[None]:
        """Fails if what is done in it takes longer, as above."""
        try:
            async with asyncio.timeout(seconds):
                yield
        except TimeoutError:
            self.give_up(f"not so within {seconds} s")

    async def do(self, m: int, section: str, what: str, *change: tuple[str, str], cwd: str = ".") -> str:
        """Runs the commands of a section that have `what` in them, changed as the text beside them says."""
        command, = [c for c in self.commands[section] if c == what] or [c for c in self.commands[section] if what in c]
        self.done.add((section, command))
        for a, b in change:
            self.assertIn(a, command)
            command = command.replace(a, b)
        return await self.sh(m, command, cwd=cwd)

    def journal(self, m: int) -> str:
        return self.read(os.path.join(self.root, str(m), "journal"))

    def read(self, path: str) -> str:
        """What a file holds: nothing, if there is none."""
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                return f.read()
        except FileNotFoundError:
            return ""

    @property
    def ca(self) -> str:
        return os.path.join(self.root, str(DESK), "counter-ca")

    async def certificate(self, m: int, number: int) -> None:
        await self.do(m, "Setting it up", "/etc/counter/server.key", *([("server-1.", f"server-{number}.")] if number != 1 else []), cwd=self.ca)

    def settings(self, m: int, **settings: Any) -> None:
        path = os.path.join(self.root, str(m), "etc/counter/server.json")
        with open(path) as f:
            s = json.load(f)
        with open(path, "w") as f:
            json.dump({**s, **settings}, f)

    def places(self, *numbers: int, of: tuple[int, ...] = (1, 2, 3, 4)) -> dict[str, Any]:
        """`peers` and `clients`, of servers with these numbers on these machines."""
        return {k: {str(i): ["127.0.0.1", self.ports[m, port]] for i, m in zip(numbers, of)} for k, port in (("peers", 7000), ("clients", 7001))}

    async def prepare(self, m: int, number: int, **settings: Any) -> None:
        """A server's machine, up to its data directory."""
        self.machine(m)
        self.settings(m, id=number, **settings)
        await self.do(m, "Setting it up", "useradd")
        await self.certificate(m, number)

    def edit(self, m: int, path: str, *change: tuple[str, str]) -> None:
        name = os.path.join(self.root, str(m), path)
        with open(name) as f:
            text = f.read()
        for a, b in change:
            a, b = self.here(a, m), self.here(b, m)
            self.assertIn(a, text)
            text = text.replace(a, b)
        with open(name, "w") as f:
            f.write(text)

    async def well(self, m: int = DESK, command: str = "/opt/counter/admin status", within: float = 60) -> str:
        """Waits until a command succeeds, and returns what it said then. If it does not, what it said last is in the message, and not that of
        a try which was cut short."""
        try:
            return await self.sh(m, f"rm -f said; until {command} > said.now; do mv said.now said; sleep 0.1; done; cat said.now", within=within)
        except AssertionError as e:
            last = self.read(os.path.join(self.root, str(m), "said"))[-3000:]
            raise AssertionError(f"{e}\n--- it was told last:\n{last}") from None

    async def told(self, is_so: Callable[[list[dict[str, Any]]], bool]) -> None:
        """Waits until what the servers that answer say is so."""
        async with self.in_time(30):
            while not is_so([s for s in json.loads(await self.sh(DESK, "/opt/counter/admin status --json || true")) if "role" in s]):
                await asyncio.sleep(0.1)

    def leader(self, status: str) -> int:
        return next(int(x.split()[0]) for x in status.splitlines() if " leader " in x)

    async def lead(self, m: int) -> None:
        """Has server m lead, which is refused if it does already."""
        if self.leader(await self.well()) != m:
            await self.sh(DESK, f"/opt/counter/admin transfer {m}")
        await self.well()

    def client(self, name: str, *machines: int) -> Client:
        return Client([("127.0.0.1", self.ports[m, 7001]) for m in machines], tls=TLS(os.path.join(self.ca, f"client-{name}.pem"), os.path.join(self.ca, f"client-{name}.key"), os.path.join(self.ca, "ca.pem")))

    def page(self, m: int) -> dict[str, float]:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.ports[m, 9100]}/metrics", timeout=5) as r:
            text = r.read().decode()
        return {k: float(v) for k, v in re.findall(r"^(raft_\S+) (\S+)$", text, re.M)}

    async def desk(self) -> None:
        """The administrator's machine, with the CA."""
        self.machine(DESK)
        await self.do(DESK, "Setting it up", "ca.key")
        for a, b in (("client-ops.pem", "ops.pem"), ("client-ops.key", "ops.key"), ("ca.pem", "ca.pem")):
            shutil.copy(os.path.join(self.ca, a), os.path.join(self.root, str(DESK), "etc/counter", b))

    async def init(self, m: int, *change: tuple[str, str]) -> None:
        await self.do(m, "Setting it up", " init ", *([("raft 1 ", f"raft {m} ")] if m > 1 else []))

    async def set_up(self) -> None:
        await self.desk()
        for m in (1, 2, 3):
            await self.prepare(m, m)
            await self.init(m)
        for m in (1, 2, 3):
            await self.do(m, "Setting it up", "enable --now")
        await self.well()
        self.assertIn("voters 1, 2, 3", await self.do(DESK, "Setting it up", "status"))

    async def new_client(self, name: str) -> None:
        await self.sh(DESK, f"/opt/counter/certificate client {name}", cwd="counter-ca")

    async def replace(self, old: int, *left: int, down: bool) -> None:
        """Puts server 4, on a machine of its own, in the place of server `old`."""
        await self.sh(DESK, "/opt/counter/certificate server 4", cwd="counter-ca")
        await self.prepare(4, 4, **self.places(1, 2, 3, 4))
        shutil.copy(os.path.join(self.root, str(left[0]), "etc/counter/revoked"), os.path.join(self.root, "4/etc/counter/revoked"))
        await self.told(lambda said: any(s["role"] == "leader" and s["settled"] for s in said))  # or `add` says to run it again
        await self.do(4, "Replacing a machine", " init ")
        for what in ("admin remove", "admin add") if down else ("admin add", "admin remove"):
            await self.do(DESK, "Replacing a machine", what, *([("remove 1", f"remove {old}")] if old != 1 and "remove" in what else []))
        for m in (*left, 4, DESK):
            self.edit(m, "opt/counter/admin", (f"10.0.0.{old}:7001", "10.0.0.4:7001"))
        self.assertIn("voters " + ", ".join(map(str, sorted((*left, 4)))), await self.well())

    async def test_the_cluster_is_set_up_kept_and_restored(self) -> None:
        await self.set_up()
        self.check_owners()
        await self.do(3, "Backing it up", "ops.key", cwd=self.ca)
        for name in ("web", "billing"):
            await self.new_client(name)
        async with self.client("web", 1, 2, 3) as c:
            async with self.client("billing", 1, 2, 3) as billing:
                self.assertEqual(await billing.call({"add": 5}, timeout=20), 5)
                for bad in (1e308, float(1), True, 10**6 + 1, -10**4000, "1", None):  # the program refuses them, and nothing changed
                    with self.assertRaises(CommandFailed):
                        await billing.call({"add": bad}, timeout=20)

            # Certificates: new ones are read, and bad ones refused with the server going on.
            await self.do(DESK, "Watching it", "checkend")
            await self.sh(DESK, "/opt/counter/certificate server 1", cwd="counter-ca")
            await self.certificate(1, 1)
            await self.do(1, "Certificates", "sudo systemctl reload counter\n")
            await self.logged(1, "the certificates were read again")
            await self.sh(1, "echo client/other > /etc/counter/revoked; sudo systemctl reload counter")
            await self.logged(1, "the certificates were not changed")
            await self.sh(1, "echo > /etc/counter/revoked")

            # A client is shut out.
            for m in (1, 2, 3):
                await self.do(m, "Certificates", "tee")
            await self.logged(1, "the certificates were read again", times=2)
            for m in (2, 3):
                await self.logged(m, "the certificates were read again")

            # An upgrade: each stopped and started, the leader last.
            lead = self.leader(await self.do(DESK, "Upgrading", "status\n"))
            for m in [*(m for m in (1, 2, 3) if m != lead), lead]:
                if m == self.leader(await self.well()):
                    await self.do(DESK, "Upgrading", "transfer", *([("transfer 2", "transfer 1")] if m == 2 else []))
                await self.do(m, "Upgrading", "stop")
                self.assertIn('"event": "stopped"', self.journal(m))
                await self.do(m, "Upgrading", "start")
                await self.do(DESK, "Upgrading", "until")
            self.assertEqual(await c.call({"add": 1}, timeout=20), 6)

            # A backup, whether server 3 leads or not; and one that cannot be made says so.
            for lead in (3, 1):
                await self.lead(lead)
                file = (await self.sh(3, "sudo -u counter /opt/counter/backup")).splitlines()[-1]
                self.assertTrue(os.path.getsize(file) > 0)
                await asyncio.sleep(1.1)  # a name for each second
            self.assertEqual(self.leader(await self.well()), 1)  # nothing moved for a backup that had no need of it
            await self.sh(3, "mv /etc/counter/ops.key k; if /opt/counter/backup; then exit 1; fi; mv k /etc/counter/ops.key")

            # Machine 1 is retired, and machine 4 takes its place, where the client shut out is too.
            await self.replace(1, 2, 3, down=False)
            await self.sh(1, "sudo systemctl disable --now counter")
            self.assertEqual(await c.call({"add": 1}, timeout=20), 7)
            async with self.client("billing", 4) as billing:
                with self.assertRaises(Exception):
                    await billing.call({"add": 100}, timeout=2)
            self.assertIn("client/billing", "".join(x for x in self.journal(4).splitlines() if "revoked" in x))
            await self.sh(3, "sudo systemctl stop counter; sudo systemctl start counter")  # its settings do not name server 4 yet
            await self.well()

        # Two of three are lost: what server 3 has is saved, and a new cluster made of it.
        for m in (2, 4):
            await self.sh(m, "sudo systemctl disable --now counter")
        await self.told(lambda said: [s["role"] for s in said] not in ([], ["leader"]))  # or it says that server 3 leads
        await self.do(DESK, "Restoring", "--stale")
        self.assertIn("holds all up to entry", await self.do(3, "Restoring", " backup "))
        await self.sh(3, "sudo systemctl disable --now counter")
        last, = (x for x in os.listdir(os.path.join(self.root, "3/var/backups/counter")) if x.startswith("last-"))
        for m, number in ((2, 11), (3, 12), (4, 13)):
            await self.sh(DESK, f"/opt/counter/certificate server {number}", cwd="counter-ca")
            await self.certificate(m, number)
            self.settings(m, id=number, cluster="counter-2", initial_voters=[11], **self.places(11, 12, 13, of=(2, 3, 4)))
            await self.do(m, "Restoring", "sudo mv")
        await self.do(2, "Restoring", " restore ", ("last-20261224T120000Z", last), cwd=os.path.join(self.root, "3/var/backups/counter"))
        await self.do(3, "Restoring", " init ")
        await self.do(4, "Restoring", " init ", ("raft 12", "raft 13"))
        for m in (2, 3, 4):
            await self.sh(m, "sudo systemctl enable --now counter")
        await self.sh(DESK, "until /opt/counter/admin status | grep ' leader '; do sleep 0.1; done")
        self.assertIn("voters 11, 12, 13", (await self.do(DESK, "Restoring", "add 12")).splitlines()[-1])
        async with self.client("web", 2, 3, 4) as c:
            self.assertEqual(await c.call({"add": 1}, timeout=20), 8)

        # All that the guide has the reader type was typed, and what touches the data by its owner.
        self.assertEqual({(s, c) for s, blocks in self.commands.items() for c in blocks}, self.done)
        for m in (1, 2, 3, 4):
            with open(os.path.join(self.root, str(m), "ran")) as f:
                self.assertEqual({x.split()[0] for x in f if "-m raft_kv" in x}, {"counter"})

    def check_owners(self) -> None:
        """What the server alone may read is so, and it may read all it needs."""
        with open(os.path.join(self.root, "2/owned")) as f:
            owned = {x.split()[3].partition("/2/")[2]: x.split()[:3] for x in f}
        self.assertEqual(owned, {"etc/counter": ["root", "counter", "750"], "var/lib/counter": ["counter", "counter", "700"], "var/backups/counter": ["counter", "counter", "700"],
                                 "etc/counter/ca.pem": ["root", "counter", "644"], "etc/counter/server.pem": ["root", "counter", "644"], "etc/counter/server.key": ["root", "counter", "640"]})
        self.assertEqual(os.stat(os.path.join(self.root, "2/etc/counter/revoked")).st_mode & 0o777, 0o644)
        for name in ("ca.key", "server-1.key", "client-ops.key"):
            self.assertEqual(os.stat(os.path.join(self.ca, name)).st_mode & 0o077, 0, name)
        unit = dict(re.findall(r"^(\w+)=(.*)$", self.files["/etc/systemd/system/counter.service"], re.M))
        self.assertEqual({k: unit[k] for k in ("User", "Restart", "RestartPreventExitStatus", "RestartForceExitStatus", "RequiresMountsFor")},
                         {"User": "counter", "Restart": "on-failure", "RestartPreventExitStatus": "3", "RestartForceExitStatus": "SIGHUP", "RequiresMountsFor": "/var/lib/counter"})

    async def logged(self, m: int, text: str, times: int = 1, within: float = 20) -> None:
        async with self.in_time(within):
            while self.journal(m).count(text) < times:
                await asyncio.sleep(0.05)

    async def code(self, m: int) -> int:
        """Runs the program on machine m until it ends by itself, and returns what it exits with."""
        unit = dict(re.findall(r"^(\w+)=(.*)$", self.files["/etc/systemd/system/counter.service"], re.M))
        return int((await self.sh(m, f"set +e; {unit['ExecStart']} >> journal 2>&1; echo $?")).split()[-1])

    async def test_a_cluster_that_is_not_up_in_time_says_why(self) -> None:
        for m in (1, DESK):
            self.machine(m)
        await self.sh(1, "printf 'its port is taken\\377\\n' > $MACHINE/journal")  # and a byte that is no text
        with self.assertRaises(AssertionError) as e:  # as `admin status`, it says that only after a while, and is mostly cut short
            await self.well(command="(sleep 0.3; echo server 1 is down; exit 1)", within=2)
        for part in ("None != 0: on machine 9: rm", "stopped after 2 s", "told last:\nserver 1 is down", "machine 1:\nits port is taken", "machine 9:\n"):
            self.assertIn(part, str(e.exception))
        self.assertEqual(await self.well(command="(test -e tried || { touch tried; echo no; exit 1; }; echo yes)"), "yes\n")
        with self.assertRaisesRegex(AssertionError, "not so within 0.1 s\n--- machine 1:\nits port is taken"):
            await self.logged(1, "its port is free", within=0.1)
        with self.assertRaisesRegex(AssertionError, "3 != 0: on machine 1(.|\n)*machine 1:\nits port is taken"):
            await self.sh(1, "exit 3")
        self.assertEqual(await self.sh(1, "echo no; exit 3", code=3), "no\n")

    async def test_what_a_server_ends_with(self) -> None:
        """1 if it could not start, which systemd tries again, and 3 if it ran and stopped for a fault, which it does not."""
        await self.desk()
        for m in (1, 2, 3):
            await self.prepare(m, m)
        etc = os.path.join(self.root, "1/etc/counter")
        async def refused(why: str) -> None:
            before = len(self.journal(1))
            self.assertEqual(await self.code(1), 1)
            said = self.journal(1)[before:]
            self.assertIn(why, json.loads(said)["message"])  # one line, and no traceback
            self.assertIn("not started: ", said)
        await refused("is not initialized")
        for m in (1, 2, 3):
            await self.init(m)
        for name, why in (("server.json", "FileNotFoundError"), ("revoked", "FileNotFoundError"), ("server.key", "FileNotFoundError")):
            os.rename(os.path.join(etc, name), os.path.join(etc, "x"))
            await refused(why)
            os.rename(os.path.join(etc, "x"), os.path.join(etc, name))
        await self.certificate(1, 2)
        await refused("ValueError")
        await self.certificate(1, 1)
        with open(os.path.join(etc, "server.json")) as f:
            right = f.read()
        for text, why in ((right[:50], "JSONDecodeError"), (right.replace('"admins"', '"admin"'), "KeyError")):
            with open(os.path.join(etc, "server.json"), "w") as f:
                f.write(text)
            await refused(why)
        with open(os.path.join(etc, "server.json"), "w") as f:
            f.write(right)

        # Server 2, with the wrong initial voters, leads by itself and takes writes, while the others confirm one of theirs.
        self.settings(2, initial_voters=[2])
        await self.new_client("web")
        await self.sh(2, "sudo systemctl start counter")
        async with self.client("web", 2) as c:
            for _ in range(5):
                await c.call({"add": 1000}, timeout=20)
        await self.sh(2, "sudo systemctl stop counter")
        ends = [asyncio.create_task(self.code(m)) for m in (1, 3)]
        async with self.client("web", 1, 3) as c:
            self.assertEqual(await c.call({"add": 1}, timeout=20), 1)
        await self.sh(2, "sudo systemctl start counter")
        done, others = await asyncio.wait(ends, return_when=asyncio.FIRST_COMPLETED)
        self.assertEqual({t.result() for t in done}, {3})
        self.assertIn("VotersMismatch", self.journal(1) + self.journal(3))
        # As the guide says: the wrong one is stopped for good, the right ones started, and it is replaced.
        for t in others:
            t.cancel()
        await asyncio.gather(*others, return_exceptions=True)
        await self.sh(2, "sudo systemctl disable --now counter")
        for m in (1, 3):
            await self.sh(m, "sudo systemctl start counter")
        await self.replace(2, 1, 3, down=True)
        async with self.client("web", 1, 3, 4) as c:
            self.assertEqual(await c.call({"add": 1}, timeout=20), 2)  # what was confirmed is there, and nothing of server 2's

    async def test_the_alerts_are_of_what_there_is_and_come_when_they_should(self) -> None:
        with open(GUIDE, encoding="utf-8") as f:
            text = f.read()
        rules = {name: (expr, wait or "") for name, expr, wait in re.findall(r"\{alert: (\w+), expr: '([^']+)'(?:, for: (\w+))?, labels: \{severity: (?:page|look)\}\}", text)}
        self.assertEqual(rules, {name: (expr, wait) for name, (expr, wait, _) in ALERTS.items()})
        await self.set_up()
        names = {k.partition("{")[0] for m in (1, 2, 3) for k in self.page(m)}
        for name in set(re.findall(r"\braft_[a-z_]+\b", text)) - {"raft_kv"}:
            self.assertTrue(name in names or f"{name}_count" in names, name)
        for to in (2, 3, 1):  # so that each has heard each, and those that follow fall silent to each other
            await self.lead(to)
        await asyncio.sleep(11)
        self.assertGreater(self.page(2)['raft_peer_silent_seconds{peer="3"}'], 10)
        self.assertEqual(self.alerts(1, 2, 3), set())
        for old, new, want in (("365", "20", {"CertificateEnds"}), ("20", "2", {"CertificateEnds", "CertificateEndsSoon"}), ("2", "365", set[str]())):
            self.edit(DESK, "opt/counter/certificate", (f"-days {old} ", f"-days {new} "))
            await self.sh(DESK, "/opt/counter/certificate server 1", cwd="counter-ca")
            await self.certificate(1, 1)
            await self.do(1, "Certificates", "sudo systemctl reload counter\n")
            async with self.in_time(10):
                while self.alerts(1, 2, 3) != want:
                    await asyncio.sleep(0.1)
        for old, new in (("365", "20"), ("20", "365")):
            self.edit(DESK, "opt/counter/certificate", (f"-days {old} ", f"-days {new} "))
            await self.new_client("web")
            for m in (1, 2, 3):
                async with self.client("web", m) as c:
                    await c.query(None, timeout=20)
            self.assertEqual(self.alerts(1, 2, 3), {"ClientCertificateEnds"})  # after the second too: the old one was used today
            if new == "20":
                serial = (await self.sh(DESK, "openssl x509 -noout -serial -in client-web.pem", cwd="counter-ca")).strip().partition("=")[2]
        for m in (1, 2, 3):
            await self.sh(m, f"echo serial {serial} >> /etc/counter/revoked; sudo systemctl reload counter")
        async with self.in_time(10):
            while self.alerts(1, 2, 3):
                await asyncio.sleep(0.1)
        async with self.client("web", 1, 2, 3) as c:
            await c.query(None, timeout=20)
        await self.sh(3, "sudo systemctl stop counter")
        await asyncio.sleep(11)
        self.assertEqual(self.alerts(1, 2), {"ServerNotHeard"})
        for m in (1, 2):  # a leader that never heard it misses it too
            await self.sh(m, "sudo systemctl stop counter")
        for m in (1, 2):
            await self.sh(m, "sudo systemctl start counter")
        await self.told(lambda said: any(s["role"] == "leader" and s["settled"] for s in said))
        self.assertFalse([k for m in (1, 2) for k in self.page(m) if k.startswith("raft_peer_silent_seconds") and '"3"' in k])
        self.assertEqual(self.alerts(1, 2), {"ServerNotHeard"})
        await self.sh(DESK, "/opt/counter/admin remove 3")  # its silence is no fault any more
        self.assertEqual(self.alerts(1, 2), set())
        lead = self.leader(await self.sh(DESK, "/opt/counter/admin status || true"))
        await self.sh(lead, "sudo systemctl stop counter")
        async with self.in_time(20):
            while "NoLeader" not in self.alerts(3 - lead):
                await asyncio.sleep(0.1)

    def alerts(self, *machines: int) -> set[str]:
        pages = [self.page(m) for m in machines]
        return {name for name, (_, _, fires) in ALERTS.items() if fires is not None and fires(pages)}


if __name__ == "__main__":
    unittest.main()
