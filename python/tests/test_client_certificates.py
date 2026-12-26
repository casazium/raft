"""A client's certificate that ends is told of by the servers it connects to (DECISIONS.md, "A client's certificate that ends is told of")."""

import asyncio
import re
import time
import types
import unittest
from typing import Any
from unittest import mock

from raft_kv.__main__ import _show
from raft_kv.admin import LAST, Admin, _sound
from raft_kv.client import Client
from raft_kv.clients import ClientQuota
from raft_kv.errors import RaftError
from raft_kv.events import AGAIN, BURST, CLIENTS_AT_ONCE, CLIENTS_EVERY, EVERY
from raft_kv.server import STATUS_CLIENTS
from raft_kv.tls import SHOWN_FOR, SHOWN_MOST, TLS, Certificates, Ending

from .test_admin import LED
from .test_events import Record, Stand, keep
from .test_metrics import parse
from .test_tls import WithServers
from .test_transport import until

DAY = 86400.0


def end(days: float) -> Ending:
    return Ending("", 0, int(days * DAY))


class CertificatesTest(unittest.TestCase):
    """What a server remembers of those it was shown."""

    def setUp(self) -> None:
        self.c = Certificates()

    def seen(self, now: float = 0.0) -> list[tuple[str, int, int]]:
        return [(s.client, s.serial, s.open) for s in self.c.seen(now)]

    def test_the_first_to_end_comes_first_with_its_connections(self) -> None:
        for name, serial, days in (("b", 1, 9), ("a", 2, 5), ("c", 3, 7), ("a", 2, 5)):
            s = self.c.came(name, serial, end(days))
        self.assertEqual(self.seen(), [("a", 2, 2), ("c", 3, 1), ("b", 1, 1)])
        s.went(10.0)
        self.assertEqual(self.seen()[0], ("a", 2, 1))
        self.assertEqual([s.ending for s in self.c.seen(0)], [end(5), end(7), end(9)])

    def test_it_is_remembered_for_a_day_after_the_last_connection(self) -> None:
        s = self.c.came("a", 1, end(5))
        self.assertEqual(self.seen(1e9), [("a", 1, 1)])  # for as long as one is open
        s.went(1000.0)
        self.assertEqual(self.seen(1000 + SHOWN_FOR - 1), [("a", 1, 0)])
        self.assertIs(self.c.came("a", 1, end(5)), s)
        s.went(5000.0)
        self.assertEqual(self.seen(5000 + SHOWN_FOR - 1), [("a", 1, 0)])
        self.assertEqual(self.seen(5000 + SHOWN_FOR), [])
        self.assertEqual(SHOWN_FOR, AGAIN + 3600)  # or a daily program would be forgotten just before it comes

    def test_one_that_lives_for_less_is_remembered_for_that_long(self) -> None:
        self.c.came("job", 1, Ending("", 5000, 5000 + 3600)).went(100.0)
        self.assertEqual(self.seen(100 + 3599), [("job", 1, 0)])
        self.assertEqual(self.seen(100 + 3600), [])

    def test_each_of_a_client_s_is_one_and_one_serial_may_be_of_two(self) -> None:
        self.c.came("a", 1, end(5)).went(0.0)
        self.c.came("a", 2, end(400))
        self.c.came("a", 2, end(6))  # another CA's
        self.c.came("a", 3, end(6))
        self.assertEqual([(s.serial, s.ending, s.open) for s in self.c.seen(0)], [(1, end(5), 0), (2, end(6), 1), (3, end(6), 1), (2, end(400), 1)])

    def test_of_too_many_those_that_end_first_stay(self) -> None:
        self.assertEqual(SHOWN_MOST, 1000)
        for i in range(SHOWN_MOST):
            s = self.c.came(f"c{i}", i, end(100 + i))
        late = self.c.came("late", 5000, end(99 + SHOWN_MOST))  # as late as the last
        self.assertEqual((len(self.seen()), self.seen()[-1]), (SHOWN_MOST, (f"c{SHOWN_MOST - 1}", SHOWN_MOST - 1, 1)))
        late.went(0.0)
        self.c.came("soon", 5001, end(1))
        got = self.seen()
        self.assertEqual((len(got), got[0], got[-1][0]), (SHOWN_MOST, ("soon", 5001, 1), f"c{SHOWN_MOST - 2}"))
        s.went(0.0)  # of one pushed out
        self.c.came("soon", 5001, end(1))  # one that is known pushes out none
        self.assertEqual((len(self.seen()), self.seen()[0]), (SHOWN_MOST, ("soon", 5001, 2)))

    def test_the_revoked_are_forgotten(self) -> None:
        a = self.c.came("a", 1, end(5))
        for name, serial in (("a", 2), ("b", 3), ("c", 4)):
            self.c.came(name, serial, end(5))
        self.c.forget(types.SimpleNamespace(names={("client", "a"), ("server", 3)}, serials={3}))  # type: ignore[arg-type]
        self.assertEqual(self.seen(), [("c", 4, 1)])
        a.went(0.0)  # its connection ends after that
        self.assertEqual(self.seen(), [("c", 4, 1)])


class ToldTest(unittest.TestCase):
    """What the log says, and when."""

    def setUp(self) -> None:
        self.s = Stand(self)
        self.c: Certificates = self.s.clients.certificates
        self.s.wall = 1000 * DAY

    def pass_(self, seconds: float) -> list[Record]:
        self.s.wall += seconds
        return [r for r in self.s.tick(seconds) if r["event"].startswith("client")]

    def test_it_is_said_when_it_is_due_each_day_and_once_it_ended(self) -> None:
        c = self.c.came("billing", 0xAB, Ending("", 0, int(1030 * DAY) + 15))
        self.assertEqual(self.pass_(CLIENTS_EVERY), [])
        (r,) = self.pass_(CLIENTS_EVERY)
        self.assertEqual({k: r[k] for k in ("event", "level", "client", "serial", "ends", "days", "open", "logger")},
                         {"event": "client_certificate_ends", "level": "WARNING", "client": "billing", "serial": "AB", "ends": int(1030 * DAY) + 15, "days": 30.0, "open": 1, "logger": "raft_kv.events"})
        self.assertEqual(r["text"], "server 1: the certificate that client billing connected with ends on 1972-10-27 00:00:15 UTC, in 30 days: from then on no new connection can be made with it. "
                                    "Renew it. If that is done, revoke this one (its serial is AB), or it is told of until a day after its last use")
        self.assertEqual(self.pass_(AGAIN - 1), [])
        self.assertEqual([r["days"] for r in self.pass_(CLIENTS_EVERY)], [29.0])
        self.s.wall = 1030 * DAY + 15 - CLIENTS_EVERY
        self.assertEqual(self.pass_(CLIENTS_EVERY), [])  # its last second is still its own
        (r,) = self.pass_(CLIENTS_EVERY)
        self.assertEqual((r["event"], r["level"], r["days"]), ("client_certificate_ended", "WARNING", 0.0))
        self.assertEqual(r["text"], "server 1: the certificate that client billing connected with ended on 1972-10-27 00:00:15 UTC, 0 minutes ago: no new connection can be made with it. "
                                    "Its open connections go on. Renew it. If that is done, revoke this one (its serial is AB), or it is told of until a day after its last use")
        c.went(self.s.t)
        self.assertEqual(self.pass_(CLIENTS_EVERY), [])
        (r,) = self.pass_(AGAIN)
        self.assertEqual((r["open"], "Its open" in r["text"], r["days"]), (0, False, -1.0))
        self.assertEqual(self.pass_(AGAIN), [])  # not seen for over a day

    def test_a_name_with_an_old_and_a_new_one_in_turn_is_told_of_once_a_day(self) -> None:
        said = []
        for _ in range(100):  # two programs, one of which was forgotten
            for serial, days in ((1, 1005), (2, 1400)):
                self.c.came("a", serial, end(days)).went(self.s.t)
                said += self.pass_(CLIENTS_EVERY)
        self.assertEqual([r["serial"] for r in said], ["1"])
        self.c.came("a", 3, end(1002))
        self.c.came("a", 4, end(1003))
        self.assertEqual([r["serial"] for r in self.pass_(CLIENTS_EVERY)], ["3", "4"])

    def test_of_many_none_is_left_out_and_they_are_paced(self) -> None:
        n = 3 * CLIENTS_AT_ONCE - 1
        for i in range(n):
            self.c.came(f"c{i}", i, end(1001 + i / 100))
        first = self.pass_(CLIENTS_EVERY)
        self.assertEqual([r["client"] for r in first], [f"c{i}" for i in range(CLIENTS_AT_ONCE)])
        self.assertEqual(self.pass_(CLIENTS_EVERY - 1), [])
        rest = self.pass_(1) + self.pass_(CLIENTS_EVERY) + self.pass_(CLIENTS_EVERY)
        self.assertEqual([r["client"] for r in first + rest], [f"c{i}" for i in range(n)])
        self.assertGreater(n, BURST)

    def test_a_clock_put_right_takes_it_back(self) -> None:
        self.c.came("a", 1, end(1005))
        self.assertEqual(len(self.pass_(CLIENTS_EVERY)), 1)
        self.s.wall -= 500 * DAY
        self.assertEqual(self.pass_(CLIENTS_EVERY), [])
        self.s.wall += 500 * DAY
        self.assertEqual(len(self.pass_(CLIENTS_EVERY)), 1)

    def test_a_fault_in_it_holds_back_no_other_event(self) -> None:
        self.s.clients.certificates = None
        for _ in range(BURST + 1):
            self.s.e.say(20, "x", "y")
        self.s.log.all.clear()
        self.assertEqual([r["event"] for r in self.s.tick(EVERY) if r.get("event") == "x"], ["x"])


class ServerTest(WithServers):
    """On servers that run."""

    def short(self, name: str, days: float, file: str = "") -> TLS:
        now = time.time()
        return TLS(*self.certs.sign(file or name, f"raft://client/{name}", dates=(now - 365 * DAY, now + days * DAY)), self.certs.path("ca.pem"))

    async def test_a_server_tells_of_it_everywhere_and_a_new_one_and_revoking_the_old_end_it(self) -> None:
        log = keep(self)
        lead = await self.cluster(admins=["ops"])
        address = [self.front[lead.id]]
        name = "raft_client_certificate_left_seconds"

        def left() -> Any:
            return parse(lead.metrics_text())[0].get(name)

        self.assertIsNone(left())
        self.assertEqual(lead.status()["client_certificates"], [])
        old = self.short("billing", 5)
        c = Client(address, tls=old)
        self.addAsyncCleanup(c.close)
        await c.call({"k": "a", "v": 1})
        async with Client(address, tls=self.certs.tls("client/fine")) as fine:
            await fine.query("a")
        self.assertAlmostEqual(left() / DAY, 5, delta=0.01)
        self.assertNotIn("billing", lead.metrics_text())
        (one,) = lead.status()["client_certificates"]
        self.assertEqual((one["client"], one["left"] // 86400), ("billing", 4))

        def told(event: str) -> list[Record]:
            return [r for r in log.all if r["event"] == event and r["server"] == lead.id]

        with mock.patch("raft_kv.events.CLIENTS_EVERY", 0.05):
            lead._events._clients_due = 0.0
            await until(lambda: bool(told("client_certificate_ends")))
            self.assertEqual([(r["client"], r["open"]) for r in told("client_certificate_ends")], [("billing", 1)])
            async with Admin(address, tls=self.short("ops", 3)) as a:  # the administrator's own, at once
                lines, well = _show(await a.status())
            self.assertTrue(well, lines)
            self.assertEqual([re.sub(r"\(.*\)", "()", x) for x in lines if "renew it" in x],
                             [f"client ops: its certificate ends in 3 days (), as seen by {lead.id}: renew it", f"client billing: its certificate ends in 5 days (), as seen by {lead.id}: renew it"])

            lead.wall_clock = lambda: time.time() + 6 * DAY
            await until(lambda: any(r["client"] == "billing" for r in told("client_certificate_ended")))
            self.assertLess(left(), 0)
            self.assertTrue(lead.health().ready)
            self.assertEqual([x["left"] < 0 for x in lead.status()["client_certificates"]], [True, True])
            lead.wall_clock = lambda: 0.0
            self.assertEqual(lead.status()["client_certificates"], [])  # by this server's clock none is due
            lead.wall_clock = time.time

        # Renewed, and the old one revoked by the number that the log says: it connects again by itself.
        c.reload_tls(self.short("billing", 400, "billing-new"))
        await c.call({"k": "a", "v": 2})
        self.assertEqual([x["client"] for x in lead.status()["client_certificates"]], ["ops", "billing"])
        serial = told("client_certificate_ends")[0]["serial"]
        lead.reload_tls(self.certs.tls(f"server/{lead.id}", revoked=self.file("revoked", f"raft://client/ops\nserial {serial}\n")))
        self.assertEqual(lead.status()["client_certificates"], [])
        await c.call({"k": "a", "v": 3})
        self.assertEqual(await c.query("a"), 3)
        self.assertEqual(lead.status()["client_certificates"], [])
        self.assertGreater(left(), 29 * DAY)  # the first to end now is another's
        now = lead.now()
        with mock.patch.object(lead, "now", lambda: now + SHOWN_FOR + 60), mock.patch.object(lead.clients.certificates, "seen", wraps=lead.clients.certificates.seen) as seen:
            lead.status()
            lead.metrics_text()
        self.assertEqual([x.args[0] for x in seen.mock_calls], [now + SHOWN_FOR + 60] * 2)

    async def test_one_refused_is_not_remembered_and_each_connection_counts_once(self) -> None:
        lead = await self.cluster(n=1, client_quota=ClientQuota(connections=1))
        tls, other = self.short("a", 5), self.short("a", 4, "a2")
        real, go = lead.clients.answer, asyncio.Event()

        async def slow(*a: Any) -> Any:
            await go.wait()
            return await real(*a)

        async with Client([self.front[1]], tls=tls) as c, Client([self.front[1]], tls=tls) as d:
            await c.query("a")
            await d.query("a")  # closes the first
            (s,) = lead.clients.certificates.seen(0)
            self.assertEqual(s.open, 1)
            with mock.patch.object(lead.clients, "answer", slow):
                waits = asyncio.create_task(d.query("a"))
                await until(lambda: any(x.working for x in lead.clients._open.values()))
                async with Client([self.front[1]], tls=other) as e:  # its name has a connection that is at work: refused
                    with self.assertRaises(RaftError):
                        await e.query("a", timeout=0.5)
                self.assertGreater(lead.clients.refused["each_connections"], 1)
                go.set()
                await waits
        await until(lambda: s.open == 0)
        self.assertEqual(lead.clients.certificates.seen(0), [s])

    async def test_a_date_that_cannot_be_read_refuses_nobody(self) -> None:
        lead = await self.cluster(n=1)
        tls = self.short("a", 5)
        with mock.patch("raft_kv.tls.ending_of", side_effect=ValueError):
            async with Client([self.front[1]], tls=tls) as c:
                await c.query("a")
        self.assertEqual(lead.clients.certificates.seen(0), [])

    async def test_a_status_has_the_first_to_end_and_not_more_than_so_many(self) -> None:
        lead = await self.cluster(n=1)
        now = time.time() / DAY
        for i in range(STATUS_CLIENTS + 5):
            lead.clients.certificates.came(f"c{i}", i, end(now + 9 - i / 10))
        self.assertEqual(STATUS_CLIENTS, 20)
        got = [x["client"] for x in lead.status()["client_certificates"]]
        self.assertEqual(got, [f"c{i}" for i in range(STATUS_CLIENTS + 4, 4, -1)])


class ShownTest(unittest.TestCase):
    """What `status` prints of it."""

    ONE = {"client": "billing", "ends": 1_800_000_000, "left": 10 * 86400}

    def lines(self, *of: Any) -> list[str]:
        said = [(("h", i), _sound({**LED, "id": i, "voters": [1], "role": "leader" if i == 1 else "follower", **({} if x is None else {"client_certificates": x})})) for i, x in enumerate(of, 1)]
        out, well = _show(said)
        self.assertTrue(well, out)
        return [x for x in out if x.startswith("client ")]

    def test_each_once_with_the_servers_that_saw_it(self) -> None:
        self.assertEqual(self.lines(None), [])  # a server too old to say
        self.assertEqual(self.lines([]), [])
        said = [(("h", i), _sound({**LED, "id": i, "client_certificates": [self.ONE]})) for i in (2, 1)]
        self.assertTrue(any(x.endswith("as seen by 1, 2: renew it") for x in _show(said)[0]))
        late = {**self.ONE, "left": -7200}
        soon = {"client": "a", "ends": 1_700_000_000, "left": 7200}
        self.assertEqual(self.lines([self.ONE], [soon], [late, soon]),
                         ["client a: its certificate ends in 2 hours (2023-11-14 22:13:20 UTC), as seen by 2, 3: renew it",
                          "client billing: its certificate ended 2 hours ago (2027-01-15 08:00:00 UTC), as seen by 1, 3: renew it"])
        two = [self.ONE, {**self.ONE, "ends": 1_800_000_001}]  # of one client, two
        self.assertEqual(len(self.lines(two)), 2)
        self.assertEqual(self.lines([{**self.ONE, "left": 0}]), ["client billing: its certificate ends in 0 minutes (2027-01-15 08:00:00 UTC), as seen by 1: renew it"])

    def test_with_no_leader_too(self) -> None:
        out, _ = _show([(("h", 1), _sound({**LED, "role": "follower", "client_certificates": [self.ONE]}))])
        self.assertTrue(any(x.startswith("client billing") for x in out), out)

    def test_one_that_makes_no_sense_is_no_status(self) -> None:
        ok = {**self.ONE, "ends": LAST, "left": -LAST}
        self.lines([ok])
        bad: list[Any] = [3, {}, [None], *([{k: v for k, v in ok.items() if k != gone}] for gone in ok),
                          *([{**ok, k: v}] for k, v in (("client", 5), ("client", "a\nb"), ("client", ""), ("client", "x" * 65), ("ends", LAST + 1), ("ends", -1), ("ends", 1.5),
                                                       ("left", LAST + 1), ("left", -LAST - 1), ("left", "x")))]
        for b in bad:
            with self.subTest(b), self.assertRaisesRegex(RaftError, "cannot be read: client_certificates"):
                self.lines(b)


if __name__ == "__main__":
    unittest.main()
