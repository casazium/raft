"""A certificate that ends is told of before it does (DECISIONS.md, "A certificate that ends is told of"): in the log, the metrics and the status."""

import os
import random
import re
import ssl
import subprocess
import time
import types
import unittest
from typing import Any
from unittest import mock

from raft_kv import RaftConfig
from raft_kv.__main__ import _show
from raft_kv.admin import LAST, Admin, _sound
from raft_kv.errors import RaftError
from raft_kv.events import AGAIN, BURST, EVERY, about
from raft_kv.server import Server
from raft_kv.tls import RENEW, TLS, Ending, Keys

from .dirs import ready
from .test_admin import LED
from .test_events import Record, Stand, keep
from .test_metrics import parse
from .test_server import KV
from .test_tls import WithCerts, WithServers
from .test_transport import free_ports, until

DAY = 86400.0
YEAR = 365 * DAY


class EndingsTest(WithCerts):
    """What a server's files say of when they end."""

    def ends(self, path: str) -> int:
        """When the first certificate in a file ends, as openssl has it."""
        said = subprocess.run(["openssl", "x509", "-noout", "-enddate", "-in", path], check=True, capture_output=True, text=True).stdout
        return int(ssl.cert_time_to_seconds(said.strip().partition("=")[2]))

    def joined(self, name: str, *paths: str) -> str:
        text = ""
        for p in paths:
            with open(p) as f:
                text += f.read()
        return self.file(name, text)

    def test_of_each_file_of_a_server_and_of_none_of_a_client(self) -> None:
        c, now = self.certs, int(time.time())
        cert, key = c.sign("dated", "raft://server/1", dates=(now - DAY, now + 5 * DAY))
        files = TLS(cert, key, c.path("ca.pem"))
        got = Keys(files, 1).endings
        self.assertEqual(got, {"cert": Ending(cert, now - 86400, now + 5 * 86400), "ca": Ending(files.ca, got["ca"].begins, self.ends(files.ca))})
        self.assertEqual(got["ca"].ends - got["ca"].begins, 30 * 86400)
        other = c.dated_ca("clients", now - DAY, now + 50 * DAY)
        three = Keys(TLS(cert, key, files.ca, client_ca=other), 1).endings
        self.assertEqual((sorted(three), three["client_ca"].path, three["client_ca"].ends), (["ca", "cert", "client_ca"], other, self.ends(other)))
        self.assertEqual(three["ca"], got["ca"])
        self.assertEqual(Keys(c.tls("client/a"), None).endings, {})

    def test_the_first_to_end_in_a_file_counts_a_chain_s_too(self) -> None:
        c, now = self.certs, int(time.time())
        c.dated_ca("between", now - DAY, now + 3 * DAY, ca="ca")
        for leaf, want in ((9 * DAY, 3 * DAY), (2 * DAY, 2 * DAY)):
            cert, key = c.sign("chained", "raft://server/1", ca="between", dates=(now - DAY, now + leaf))
            whole = self.joined("whole.pem", key, cert, c.path("between.pem"))  # its key may be in it as well
            self.assertEqual(Keys(TLS(whole, whole, c.path("ca.pem")), 1).endings["cert"], Ending(whole, now - 86400, now + int(want)))

    def test_a_ca_that_is_over_counts_only_where_all_are(self) -> None:
        c, now = self.certs, int(time.time())
        soon, long, older, old = (c.dated_ca(n, now - 9 * DAY, now + d * DAY) for n, d in (("soon", 4), ("long", 40), ("older", -3), ("old", -2)))
        own = c.tls("server/1")
        for these, want in (((long, soon), 4), ((soon, long), 4), ((old, long), 40), ((older, old), -2), ((old, older), -2)):
            with self.subTest(want=want, these=these):
                ca = self.joined("cas.pem", *these)
                self.assertEqual(Keys(TLS(own.cert, own.key, own.ca, client_ca=ca), 1).endings["client_ca"].ends, now + want * 86400)
        self.assertEqual(Keys(TLS(own.cert, own.key, self.joined("cas.pem", older, own.ca)), 1).endings["ca"].ends, self.ends(own.ca))

    def test_a_ca_of_long_ago_ends_when_time_began(self) -> None:
        own, day = self.certs.tls("server/1"), DAY
        ca = self.certs.dated_ca("ancient", -7000 * day, -5000 * day)
        self.assertEqual(Keys(TLS(own.cert, own.key, own.ca, client_ca=ca), 1).endings["client_ca"], Ending(ca, -7000 * 86400, 0))

    def odd(self, name: str) -> str:
        """A CA that OpenSSL takes and Python cannot read: a byte in it is no UTF-8."""
        c = self.certs
        f = c._config(f"{name}.cnf", "basicConstraints=critical,CA:TRUE", "crlDistributionPoints=URI:http://x/\udce9")
        c._openssl("req", "-x509", "-new", "-sha256", "-key", c._key(name), "-subj", f"/CN={name}", "-days", "3", "-config", f, "-extensions", "ext", "-out", f"{name}.pem")
        return c.path(f"{name}.pem")

    def test_what_cannot_be_read_stops_no_server_and_hides_no_other(self) -> None:
        c, now = self.certs, int(time.time())
        own, odd, good = c.tls("server/1"), self.odd("odd"), c.dated_ca("good", now - DAY, now + 9 * DAY)
        for file, both, want in (("client_ca", self.joined("odds.pem", odd, good), now + 9 * 86400), ("client_ca", odd, None),
                                 ("cert", self.joined("chain.pem", own.cert, odd, good), now + 9 * 86400), ("ca", self.joined("oddca.pem", odd, own.ca, good), now + 9 * 86400)):
            with self.subTest(file=file, want=want):
                keys = Keys(TLS(**{"cert": own.cert, "key": own.key, "ca": own.ca, file: both}), 1)
                self.assertEqual((keys.endings[file].ends if file in keys.endings else None, keys.untold), (want, {file: both}))
        self.assertEqual(Keys(own, 1).untold, {})

    def test_a_date_that_cannot_be_read_and_a_file_that_goes_on_otherwise(self) -> None:
        c = self.certs
        own = c.tls("server/1")
        real = ssl.cert_time_to_seconds
        ends = self.ends(own.cert)
        with mock.patch("ssl.cert_time_to_seconds", lambda text: real("Bad time value")):
            keys = Keys(own, 1)
        self.assertEqual((keys.endings, keys.untold), ({}, {"cert": own.cert, "ca": own.ca}))
        broken = self.joined("broken.pem", own.cert, self.file("crl", "-----BEGIN X509 CRL-----\nAAAA\n-----END X509 CRL-----\n"))
        keys = Keys(TLS(broken, own.key, own.ca), 1)
        self.assertEqual((keys.endings["cert"].ends, keys.untold), (ends, {"cert": broken}))

    def test_one_that_is_no_ca_is_not_passed_over_in_silence(self) -> None:
        own = self.certs.tls("server/1")
        keys = Keys(TLS(own.cert, own.key, own.ca, client_ca=self.certs.tls("client/a").cert), 1)
        self.assertEqual((sorted(keys.endings), list(keys.untold)), (["ca", "cert"], ["client_ca"]))

    def test_when_it_is_due(self) -> None:
        year, day = Ending("p", 0, int(YEAR)), Ending("p", 0, 86400)
        self.assertEqual((year.left(YEAR - 5), year.left(YEAR + 5)), (5, -5))
        self.assertEqual([year.due(YEAR - RENEW + s) for s in (-1, 0, 1, RENEW + 1)], [False, False, True, True])
        self.assertEqual([day.due(DAY - 8 * 3600 + s) for s in (-1, 0, 1)], [False, False, True])  # one that lives a day is not due all its life
        self.assertEqual(RENEW, 30 * DAY)

    def test_a_time_in_words(self) -> None:
        self.assertEqual([about(s) for s in (12.4 * DAY, 2 * DAY, 2 * DAY - 1, 7200, 7199, 0)], ["12 days", "2 days", "48 hours", "2 hours", "120 minutes", "0 minutes"])


class ToldTest(unittest.TestCase):
    """What the log says, and when."""

    def stand(self, wall: float, **endings: Ending) -> Stand:
        s = Stand(self)
        s.wall = wall
        s.transport.tls = types.SimpleNamespace(endings=endings, untold={})
        return s

    def pass_(self, s: Stand, seconds: float) -> list[Record]:
        s.wall += seconds
        return [r for r in s.tick(seconds) if r["event"].startswith("certificate")]

    def test_it_is_said_when_it_is_due_each_day_and_once_it_ended(self) -> None:
        s = self.stand(YEAR - RENEW - 10, cert=Ending("/etc/server.pem", 0, int(YEAR)))
        self.assertEqual(self.pass_(s, 9), [])
        (r,) = self.pass_(s, 2)
        self.assertEqual({k: r[k] for k in ("event", "level", "file", "path", "ends", "days")},
                         {"event": "certificate_ends", "level": "WARNING", "file": "cert", "path": "/etc/server.pem", "ends": int(YEAR), "days": 30.0})
        self.assertEqual(r["text"], "server 1: its certificate ends on 1971-01-01 00:00:00 UTC, in 30 days: from then on no new connection can be made with it. "
                                    "Replace /etc/server.pem, and call reload_tls()")
        self.assertEqual(self.pass_(s, AGAIN - 1), [])
        self.assertEqual([r["days"] for r in self.pass_(s, 1)], [29.0])
        self.assertEqual(self.pass_(s, 5), [])
        s.wall = YEAR - 1
        self.assertEqual(self.pass_(s, 1), [])  # its last second is still its own
        (r,) = self.pass_(s, 3600)
        self.assertEqual((r["event"], r["level"], r["days"]), ("certificate_ended", "ERROR", 0.0))
        self.assertEqual(r["text"], "server 1: its certificate ended on 1971-01-01 00:00:00 UTC, 60 minutes ago: no new connection can be made with it. "
                                    "Those open go on. Replace /etc/server.pem, and call reload_tls()")
        self.assertEqual(self.pass_(s, 3600), [])
        self.assertEqual([(r["event"], r["days"]) for r in self.pass_(s, AGAIN)], [("certificate_ended", -1.1)])
        self.assertEqual(AGAIN, DAY)

    def test_each_file_is_told_of_by_itself(self) -> None:
        s = self.stand(1000 * DAY, cert=Ending("a", 0, int(1005 * DAY)), ca=Ending("b", 0, int(999 * DAY)), client_ca=Ending("c", 0, int(1002 * DAY)))
        got = self.pass_(s, 0.1)
        self.assertEqual([(r["file"], r["event"]) for r in got], [("cert", "certificate_ends"), ("ca", "certificate_ended"), ("client_ca", "certificate_ends")])
        self.assertIn("its CA ended on 1972-09-26 00:00:00 UTC, 24 hours ago: whoever has a certificate of it can make no new connection, unless its file has a newer one with the same name and key. Those open go on. "
                      "To change it, see \"TLS\" in README.md: the new one goes into b beside it first", got[1]["text"])
        self.assertIn("the CA of its clients ends on 1972-09-29 00:00:00 UTC, in 48 hours: from then on whoever has a certificate of it", got[2]["text"])

    def test_new_files_end_it_or_are_told_of_at_once(self) -> None:
        soon = Ending("a", 0, int(1005 * DAY))
        s = self.stand(1000 * DAY, cert=soon)
        self.assertEqual(len(self.pass_(s, 0.1)), 1)
        s.transport.tls = types.SimpleNamespace(endings={"cert": soon}, untold={})  # read again, and not replaced
        self.assertEqual(len(self.pass_(s, 0.1)), 1)
        s.transport.tls = types.SimpleNamespace(endings={"cert": Ending("a", 0, int(2000 * DAY))}, untold={})
        self.assertEqual(self.pass_(s, 0.1) + self.pass_(s, AGAIN), [])

    def test_a_clock_put_right_takes_it_back(self) -> None:
        s = self.stand(1000 * DAY, cert=Ending("a", 0, int(1005 * DAY)))
        self.assertEqual(len(self.pass_(s, 0.1)), 1)
        s.wall -= 500 * DAY
        self.assertEqual(self.pass_(s, 0.1), [])
        s.wall += 500 * DAY
        self.assertEqual(len(self.pass_(s, 0.1)), 1)

    def test_what_cannot_be_told_is_said_once_for_each_reading(self) -> None:
        s = self.stand(1000 * DAY)
        for _ in range(2):
            s.transport.tls = types.SimpleNamespace(endings={}, untold={"ca": "/etc/ca.pem"})
            (r,) = self.pass_(s, 0.1)
            self.assertEqual((r["event"], r["level"], r["file"], r["path"]), ("certificate_untold", "WARNING", "ca", "/etc/ca.pem"))
            self.assertEqual(self.pass_(s, AGAIN), [])

    def test_a_fault_in_it_holds_back_no_other_event(self) -> None:
        s = self.stand(1000 * DAY, cert=Ending("a", 0, 5))
        s.transport.tls.endings["cert"] = None
        for _ in range(BURST + 1):
            s.e.say(20, "x", "y")
        s.log.all.clear()
        self.assertEqual([r["event"] for r in s.tick(EVERY) if r.get("event") == "x"], ["x"])

    def test_without_tls_nothing_is_said(self) -> None:
        self.assertEqual(self.pass_(Stand(self), AGAIN), [])


class ServerTest(WithServers):
    """On servers that run."""

    def short(self, i: int, days: float) -> TLS:
        now = time.time()
        return TLS(*self.certs.sign(f"short{i}", f"raft://server/{i}", dates=(now - YEAR, now + days * DAY)), self.certs.path("ca.pem"))

    async def test_a_server_tells_of_it_everywhere_and_new_files_end_it(self) -> None:
        log = keep(self)
        real = self.certs.tls
        short = self.short(1, 5)

        def tls(who: str, ca: str = "ca", **kw: Any) -> TLS:
            return short if who == "server/1" else real(who, ca, **kw)

        self.certs.tls = tls  # type: ignore[method-assign]
        self.addCleanup(setattr, self.certs, "tls", real)
        await self.cluster(admins="anyone")
        one, two = self.servers[1], self.servers[2]

        def told() -> list[Record]:
            return [r for r in log.all if r["event"] == "certificate_ends" and r["file"] == "cert"]

        await until(lambda: bool(told()))
        self.assertEqual([(r["server"], r["path"]) for r in told()], [(1, short.cert)])  # the others' live for 30 days, and have just begun
        page = parse(one.metrics_text())[0]
        left = {k: v / DAY for k, v in page.items() if k.startswith("raft_certificate")}
        self.assertEqual(sorted(left), ['raft_certificate_left_seconds{file="ca"}', 'raft_certificate_left_seconds{file="cert"}'])
        self.assertAlmostEqual(left['raft_certificate_left_seconds{file="cert"}'], 5, delta=0.01)
        self.assertGreater(left['raft_certificate_left_seconds{file="ca"}'], 29)
        async with Admin(list(self.front.values()), tls=real("client/ops")) as a:
            said = await a.status()
            lines, well = _show(said)
            self.assertTrue(well, lines)
            self.assertEqual(len([x for x in lines if re.fullmatch(r"server 1: its certificate ends in 5 days \(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC\): renew it", x)]), 1, lines)
            self.assertEqual(len([x for x in lines if "renew it" in x]), 1, lines)

            one.wall_clock = lambda: time.time() + 6 * DAY
            await until(lambda: any(r["event"] == "certificate_ended" for r in log.all))
            self.assertLess(parse(one.metrics_text())[0]['raft_certificate_left_seconds{file="cert"}'], 0)
            self.assertEqual(one.health().ready, True)  # what is open goes on, and clients sent away by every server at once would have none
            said_of = one.status()["certificates"]["cert"]
            self.assertTrue(said_of["due"])
            self.assertAlmostEqual(said_of["left"], -DAY, delta=60)
            one.wall_clock = lambda: one.transport.tls.endings["cert"].ends + 0.5  # type: ignore[union-attr]
            self.assertEqual(one.status()["certificates"]["cert"]["left"], -1)  # over, not 0
            one.wall_clock = lambda: 0.0
            self.assertFalse(one.status()["certificates"]["cert"]["due"])
            one.wall_clock = lambda: time.time() + 6 * DAY
            self.assertIn("server 1: its certificate ended 24 hours ago", "\n".join(_show(await a.status())[0]))

            one.wall_clock = time.time
            one.reload_tls(real("server/1"))
            status = dict(one.status()["certificates"])
            self.assertEqual({k: v["due"] for k, v in status.items()}, {"cert": False, "ca": False})
            self.assertNotIn("renew it", "\n".join(_show(await a.status())[0]))
        self.assertEqual(two.status()["certificates"]["ca"]["ends"], two.transport.tls.endings["ca"].ends)  # type: ignore[union-attr]

    async def test_a_server_without_tls_has_none(self) -> None:
        s = Server(1, {1: ("127.0.0.1", free_ports(1)[0])}, ready(os.path.join(self.root, "plain"), 1), KV(), RaftConfig(random=random.random, batch=True), sync_mode="fsync")
        self.addAsyncCleanup(s.stop)
        await s.start()
        self.assertEqual(s.status()["certificates"], {})
        self.assertNotIn("raft_certificate", s.metrics_text())


class ShownTest(unittest.TestCase):
    """What `status` prints of it."""

    def lines(self, certificates: Any = None, **more: Any) -> tuple[list[str], bool]:
        s = {**LED, "voters": [1], **more}
        if certificates is not None:
            s["certificates"] = certificates
        return _show([(("h", 1), _sound(s))])

    def test_each_that_is_due_and_no_other(self) -> None:
        plain = self.lines()
        self.assertEqual(self.lines({}), plain)  # and one too old to say is as before
        ends = {"ends": 1_800_000_000, "left": 10 * 86400, "due": True}
        self.assertEqual(self.lines({"cert": {**ends, "due": False}}), plain)
        more, well = self.lines({"cert": ends, "ca": {**ends, "left": -86400}, "client_ca": {**ends, "left": 7200}, "later": {**ends, "left": 0}})
        self.assertTrue(well)
        at = "(2027-01-15 08:00:00 UTC): renew it"
        self.assertEqual([x for x in more if x not in plain[0]], [f"server 1: its certificate ends in 10 days {at}", f"server 1: its CA ended 24 hours ago {at}",
                                                                 f"server 1: its CA for clients ends in 2 hours {at}", f"server 1: its later ends in 0 minutes {at}"])
        both, _ = _show([(("h", i), {**LED, "id": i, "certificates": {"cert": ends}}) for i in (1, 2)])
        self.assertEqual(len([x for x in both if "its certificate ends in 10 days" in x]), 2)
        more, _ = self.lines({"cert": ends}, role="follower")
        self.assertTrue(any("its certificate ends" in x for x in more))  # with no leader too

    def test_one_that_makes_no_sense_is_no_status(self) -> None:
        ok = {"ends": LAST, "left": -LAST, "due": True}
        self.lines({"cert": ok})
        bad: list[Any] = [3, [], {"cert": None}, {"cert": 5}, *({"cert": {k: v for k, v in ok.items() if k != gone}} for gone in ok),
                          *({"cert": {**ok, k: v}} for k, v in (("ends", LAST + 1), ("ends", -1), ("ends", 1.5), ("left", LAST + 1), ("left", -LAST - 1), ("left", "x"), ("left", 1.5), ("due", 1)))]
        for b in bad:
            with self.subTest(b), self.assertRaisesRegex(RaftError, "cannot be read: certificates"):
                self.lines(b)


if __name__ == "__main__":
    unittest.main()
