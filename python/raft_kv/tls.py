"""TLS between servers and for clients: who may connect, and as whom.

Every connection is TLS 1.3 with a certificate from both ends. A certificate says who holds it by one URI in its
subjectAltName, and that is all that is read of it:

    raft://server/2          server 2: it may claim to be that server and no other, and answers clients
    raft://client/billing    a client, by a name of 1 to 64 letters, digits, dots, dashes or underscores

Host names are not checked: a server is known by its id, wherever it runs. So the CA must be the cluster's own: whatever
it signs with such a name is taken at its word. A CA shared by two clusters lets server 2 of one stand in for the other's.

The TLS is ssl.SSLObject over asyncio's plain streams, not asyncio's own (Secure). With asyncio's, a connection is not
handed over until its handshake is done, so one that never finishes it is counted nowhere; and what waits to be read is
in the socket's transport, where the limit on unread answers (raft_kv.clients) does not see it.
"""

from __future__ import annotations

import asyncio
import re
import ssl
import time
from dataclasses import dataclass
from typing import Any, Iterable, Optional, Union

#: ("server", id) or ("client", name).
Name = tuple[str, Union[int, str]]

_NAME = re.compile(r"raft://(?:server/(0|[1-9][0-9]{0,18})|client/([A-Za-z0-9._-]{1,64}))")
_SERIAL = re.compile(r"serial ((?:[0-9A-Fa-f]{2}:)*[0-9A-Fa-f]{1,64})")
_PIECE = 64 << 10  # encrypted at a time
#: A certificate is to be renewed once so many seconds are left, or a third of its life if that is less: some live for a day.
RENEW = 30 * 86400.0
#: How long a client's certificate is remembered after its last connection: until the next, for a program that runs once a day.
SHOWN_FOR = 90000.0
SHOWN_MOST = 1000  # those that end first
_RECORD = (16 << 10) + 256  # the largest TLS 1.3 has
_CHANGE_CIPHER_SPEC, _ENCRYPTED = 20, 23
_STEPS = 32  # records in a handshake: a client sends about 5, a server 6
_LATE = 4  # turns before others for one handshake, whose end is 3 records
_LONG = 128  # waiting for a turn
_SPELL = 64  # records taken in before others have the event loop
_EMPTY = 16  # records without data a connection may send, and one more for each 1,024 it sent


@dataclass(frozen=True)
class TLS:
    """The files of one server or client, all PEM. They are read when it is made, and again by reload_tls()."""

    cert: str
    key: str
    #: The CA, or several while one replaces another, whose certificates servers have (and clients, without client_ca).
    ca: str
    #: The CA whose certificates clients have, if not the servers': one that signs clients then cannot make a server. A
    #: server's only, and only with a client port (client_addresses).
    client_ca: Optional[str] = None
    #: Who is refused though the CA signed them, one a line: a name, "raft://client/billing", or one certificate, "serial
    #: 0A1B" (hex, as openssl prints it). Blank lines and those starting with # are skipped.
    revoked: Optional[str] = None


class Refused(ConnectionError):
    """The other end is not who it must be."""


@dataclass(frozen=True)
class Side:
    """How one kind of connection is made: its context, and the certificates of the CAs it trusts."""

    kind: str
    context: ssl.SSLContext
    trust: str


def name_of(uri: str) -> Optional[Name]:
    m = _NAME.fullmatch(uri)
    if m is None:
        return None
    return ("server", int(m[1])) if m[1] is not None else ("client", m[2])


def shown(name: Optional[Name]) -> str:
    return "nobody" if name is None else f"raft://{name[0]}/{name[1]}"


def _named(cert: Any) -> Optional[Name]:
    """Who a certificate (getpeercert's) is of: None unless it has exactly one raft:// name, well formed."""
    uris = [v for k, v in (cert or {}).get("subjectAltName", ()) if k == "URI" and v.lower().startswith("raft:")]
    return name_of(uris[0]) if len(uris) == 1 else None


def _no_password() -> str:
    raise ValueError("the key is encrypted: a server or client cannot ask for its password")


def _groups(c: ssl.SSLContext) -> None:
    """Only quick key exchanges: a caller picks among those offered, and with ffdhe3072 cost the server six times an X25519."""
    set_groups = getattr(c, "set_groups", None)  # 3.15
    ways = ([(set_groups, "X25519MLKEM768:X25519:prime256v1"), (set_groups, "X25519:prime256v1")] if set_groups is not None
            else [(c.set_ecdh_curve, "X25519"), (c.set_ecdh_curve, "prime256v1")])  # which takes one
    for way, names in ways:
        try:
            way(names)
            return
        except (ValueError, ssl.SSLError):
            pass  # this OpenSSL has not got it
    raise ValueError("this Python's OpenSSL has neither X25519 nor P-256")


def _context(files: TLS, server_side: bool, ca: str) -> ssl.SSLContext:
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server_side else ssl.PROTOCOL_TLS_CLIENT)
    c.minimum_version = ssl.TLSVersion.TLSv1_3
    c.check_hostname = False  # the name in the certificate is (Keys.refusal)
    c.verify_mode = ssl.CERT_REQUIRED
    if server_side:
        c.num_tickets = 0  # nobody resumes a connection, so each shows its certificate
        _groups(c)
    c.load_cert_chain(files.cert, files.key, _no_password)
    c.load_verify_locations(cafile=ca)
    return c


def _revoked(path: Optional[str]) -> tuple[frozenset[Name], frozenset[int]]:
    names: set[Name] = set()
    serials: set[int] = set()
    if path is not None:
        with open(path, encoding="utf-8") as f:
            for n, line in enumerate(f, 1):
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                name, serial = name_of(line), _SERIAL.fullmatch(line)
                if name is not None:
                    names.add(name)
                elif serial is not None:
                    serials.add(int(serial[1].replace(":", ""), 16))
                else:  # not skipped: whoever it meant would still be let in
                    raise ValueError(f"{path}, line {n}: neither a raft:// name nor \"serial\" and a certificate's serial number in hex")
    return frozenset(names), frozenset(serials)


def _read(path: str) -> str:
    with open(path, encoding="ascii", errors="replace") as f:
        return f.read()


@dataclass(frozen=True)
class Ending:
    """The certificate of one file that ends first."""

    path: str
    #: When it begins and ends, in seconds since 1970.
    begins: int
    ends: int

    def left(self, now: float) -> float:
        """Seconds until it ends; less than 0: since it ended."""
        return self.ends - now

    def due(self, now: float) -> bool:
        """Whether it is to be renewed by now, or ended."""
        return self.left(now) < min(RENEW, (self.ends - self.begins) / 3)


def ending_of(cert: Any, path: str = "") -> Ending:
    """Of getpeercert's. Raises ValueError for a date that Python cannot read."""
    return Ending(path, int(ssl.cert_time_to_seconds(cert["notBefore"])), max(0, int(ssl.cert_time_to_seconds(cert["notAfter"]))))


def _first(path: str, own: Iterable[Any], c: ssl.SSLContext) -> tuple[Optional[Ending], bool]:
    """Which ends first of `own` (getpeercert's) and the CAs that c was given from this file, and whether all of them could be read. Those over already
    do not count while another is not: a CA that was replaced may still be in its file. It never raises: OpenSSL takes certificates that Python cannot
    read, or whose dates it cannot, and to tell of them is no reason to refuse them."""
    certs, whole = list(own), True
    for der in c.get_ca_certs(binary_form=True):
        one = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)  # by itself, or one that cannot be read would hide the others
        try:
            one.load_verify_locations(cadata=der)
            certs += one.get_ca_certs()
        except (ValueError, ssl.SSLError):
            whole = False
    all = []
    for cert in certs:
        try:
            all.append(ending_of(cert, path))
        except ValueError:
            whole = False
    now = time.time()
    return min((e for e in all if e.left(now) >= 0), key=lambda e: e.ends, default=max(all, key=lambda e: e.ends, default=None)), whole


class Keys:
    """A TLS's files, read and checked: what a server or client uses until it reads them again."""

    def __init__(self, files: TLS, server: Optional[int]) -> None:
        """For server `server`, or for a client (None). Raises OSError (ssl.SSLError is one) or ValueError for files that cannot work."""
        if server is None and files.client_ca is not None:
            raise ValueError("client_ca is a server's: a client has none")
        self.names, self.serials = _revoked(files.revoked)
        trust = _read(files.ca)
        #: To dial a server; to take a peer; to take a client on a client port.
        self.dial = Side("dial", _context(files, False, files.ca), trust)
        self.peers = Side("peers", _context(files, True, files.ca), trust)
        client_ca = files.client_ca or files.ca
        self.clients = Side("clients", _context(files, True, client_ca), _read(client_ca))
        #: Of a server's files, by TLS's name for each, what ends first in it; and those with a certificate of which that cannot be told. A client's are not looked at.
        self.endings: dict[str, Ending] = {}
        self.untold: dict[str, str] = {}
        if server is not None:
            own = self._check_own(server, files.cert)
            chain, sound = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT), True
            try:
                chain.load_verify_locations(cafile=files.cert)
            except ssl.SSLError:  # load_cert_chain read no further than the last certificate
                sound = False
            self._note("cert", files.cert, chain, sound, own)
            self._note("ca", files.ca, self.dial.context)
            if files.client_ca is not None:
                self._note("client_ca", files.client_ca, self.clients.context)

    def _note(self, file: str, path: str, c: ssl.SSLContext, sound: bool = True, *own: Any) -> None:
        first, whole = _first(path, own, c)
        if first is not None:
            self.endings[file] = first
        n = c.cert_store_stats()
        if not (whole and sound and (own or n["x509"] == n["x509_ca"])):  # one that is no CA, but its own, is not among get_ca_certs()
            self.untold[file] = path

    def _check_own(self, server: int, path: str) -> Any:
        """Its certificate (getpeercert's). Shake hands with itself, or a certificate its peers refuse (another server's, one expired, or one that may not
        be used for both ends) would show only as a server that hears nobody."""
        a_in, b_in = ssl.MemoryBIO(), ssl.MemoryBIO()
        ends = [self.dial.context.wrap_bio(a_in, b_in), self.peers.context.wrap_bio(b_in, a_in, server_side=True)]
        try:
            for i in (0, 1, 0, 1):
                try:
                    ends[i].do_handshake()
                except ssl.SSLWantReadError:
                    pass
        except ssl.SSLError as e:
            raise ValueError(f"the certificate {path} does not work with its own CA: {e}") from None
        for end in ends:
            name = _named(end.getpeercert())
            if name != ("server", server):
                raise ValueError(f"the certificate {path} is of {shown(name)}: "
                                 f"server {server} needs the one name {shown(('server', server))}")
            if name in self.names or int(end.getpeercert()["serialNumber"], 16) in self.serials:  # type: ignore[index,arg-type]
                raise ValueError(f"the certificate {path}, of {shown(name)}, is revoked")
        return ends[0].getpeercert()

    def refusal(self, c: "Secure") -> Optional[str]:
        """Why a connection, its handshake done, is not taken, or no longer is once these keys replaced those it was made with."""
        side: Side = getattr(self, c.side.kind)
        if c.side.trust != side.trust:
            return f"the CAs changed since {shown(c.name)} connected"
        if c.name is None:
            return "its certificate has no raft:// name, or more than one"
        if c.name in self.names:
            return f"{shown(c.name)} is revoked"
        if c.serial in self.serials:
            return f"the certificate of {shown(c.name)} with serial {c.serial:X} is revoked"
        return None


@dataclass(eq=False)
class Shown:
    """A certificate that a client connected with."""

    client: str
    serial: int
    ending: Ending
    #: Its connections now, and when the last that ended did (the event loop's time).
    open: int = 0
    last: float = 0.0

    def went(self, now: float) -> None:
        """A connection with it has ended."""
        self.open, self.last = self.open - 1, now

    def over(self, now: float) -> bool:
        """Whether it was used so long ago that it is not to be told of: none that live for an hour are kept for a day."""
        return not self.open and now - self.last >= min(SHOWN_FOR, self.ending.ends - self.ending.begins)


class Certificates:
    """The certificates clients connected with, and still do or did not long ago, to tell of those that end. A server sees one only on a connection to itself.
    That the client has another as well says nothing of this one: several programs may share a name."""

    def __init__(self) -> None:
        self._all: dict[tuple[str, int, int], Shown] = {}  # by when it ends too: two CAs may give the same serial

    def came(self, client: str, serial: int, ending: Ending) -> Shown:
        """A connection with it was taken; went() is to be called as it ends."""
        key = client, serial, ending.ends
        s = self._all.get(key)
        if s is None:
            s = Shown(client, serial, ending)
            if len(self._all) >= SHOWN_MOST:
                last = max(self._all, key=lambda k: k[2])
                if last[2] > ending.ends:
                    del self._all[last]
            if len(self._all) < SHOWN_MOST:
                self._all[key] = s
        s.open += 1
        return s

    def forget(self, keys: Keys) -> None:
        """Those that these keys refuse by name or number: whoever revoked them need not be told."""
        self._all = {k: s for k, s in self._all.items() if ("client", s.client) not in keys.names and s.serial not in keys.serials}

    def seen(self, now: float) -> list[Shown]:
        """The first to end first."""
        self._all = {k: s for k, s in self._all.items() if not s.over(now)}
        return sorted(self._all.values(), key=lambda s: (s.ending.ends, s.client, s.serial))


class Turns:
    """One step of a handshake in each pass of the event loop, for all who share it: a step takes 0.3 ms or so of computing, and
    all of a flood's at once would keep everyone else waiting. Those near the end of theirs go first; then the oldest. In a
    long line every other turn is the newest's: in a flood the oldest have mostly given up, and with the newest alone, honest
    clients who are only many would wait until they gave up."""

    def __init__(self) -> None:
        self._first: list[asyncio.Future[None]] = []
        self._later: list[asyncio.Future[None]] = []
        self._going = self._newest = False

    async def wait(self, late: bool) -> None:
        loop = asyncio.get_running_loop()
        if not self._going:
            self._going = True
            loop.call_soon(self._next)
            return
        line = self._later if late else self._first
        f = loop.create_future()
        line.append(f)
        try:
            await f
        except asyncio.CancelledError:
            if f in line:
                line.remove(f)
            raise

    def _next(self) -> None:
        for line in (self._later, self._first):
            while line:
                self._newest = len(line) > _LONG and not self._newest
                f = line.pop(-1 if self._newest else 0)
                if not f.done():  # given up, but not yet out of the line
                    f.set_result(None)
                    asyncio.get_running_loop().call_soon(self._next)
                    return
        self._going = False


class Secure:
    """One connection under TLS: both the reader and the writer of what is inside it."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, side: Side) -> None:
        self._reader, self._writer = reader, writer
        self.side = side
        self._in, self._out = ssl.MemoryBIO(), ssl.MemoryBIO()
        self._tls = side.context.wrap_bio(self._in, self._out, server_side=side.kind != "dial")
        #: Who is at the other end, and by which certificate, once the handshake is done.
        self.name: Optional[Name] = None
        self.serial = -1
        self.ending: Optional[Ending] = None  # None too if its dates cannot be read
        self._records = self._empty = 0  # taken in, and those without data
        self._unread = False  # the last one taken in has given no data yet

    @property
    def transport(self) -> Any:
        """The socket's: what it holds is what is not yet sent, and aborting it ends this."""
        return self._writer.transport

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        return self._writer.get_extra_info(name, default)

    async def _flush(self) -> None:
        """Send what the TLS itself has to say. Waited for: someone who asks for new keys again and again, and reads none of
        the answers, would otherwise have them all kept here."""
        if self._out.pending:
            self._writer.write(self._out.read())
            await self._writer.drain()

    async def _record(self) -> int:
        """Take in one TLS record, whole: its type, or 0 at the end. One at a time, as all that had come would be worked through in one
        go: 64 KiB of requests for new keys kept the event loop for 25 ms, and a few connections of that deposed a leader."""
        try:
            head = await self._reader.readexactly(5)
            size = int.from_bytes(head[3:], "big")
            if not 20 <= head[0] <= 23 or size > _RECORD:
                raise Refused("what it sent is not TLS")
            self._in.write(head + await self._reader.readexactly(size))
        except asyncio.IncompleteReadError:
            return 0
        return head[0]

    async def handshake(self, turns: Optional["Turns"] = None) -> None:
        """Raises ssl.SSLError or Refused if it fails; close() then tells the other end. With `turns`, it waits for one before each step
        that takes computing."""
        kind = late = 0
        for _ in range(_STEPS):
            if turns is not None and kind not in (0, _CHANGE_CIPHER_SPEC):  # which TLS 1.3 sends for show
                # Encrypted: the end of a handshake, which nobody gets to by sending again what another sent.
                late += kind == _ENCRYPTED
                await turns.wait(kind == _ENCRYPTED and late <= _LATE)
            try:
                self._tls.do_handshake()
                break
            except ssl.SSLWantReadError:
                await self._flush()
                kind = await self._record()
                if not kind:
                    raise Refused("closed during the TLS handshake") from None
        else:
            raise Refused(f"its TLS handshake was not done after {_STEPS} records")
        await self._flush()
        try:
            cert: Any = self._tls.getpeercert()
        except ValueError as e:  # a name that is not UTF-8
            raise Refused(f"its certificate cannot be read: {e}") from None
        self.name = _named(cert)
        self.serial = int(cert["serialNumber"], 16)
        try:
            self.ending = ending_of(cert)
        except ValueError:
            pass  # OpenSSL could, and has taken it

    async def read(self, n: int) -> bytes:
        """Up to n bytes, or none at the end. The end may be a bare close, without TLS's own: a frame says how long it is."""
        while True:
            try:
                data = self._tls.read(n)
            except ssl.SSLWantReadError:
                await self._flush()
                if self._unread:  # the last record held no data: a request for new keys, say, which costs more to do than to ask
                    self._empty += 1
                    if self._empty > _EMPTY + self._records // 1024:
                        raise Refused(f"{shown(self.name)} sent {self._empty} TLS records without data") from None
                if not await self._record():
                    return b""
                self._unread = True
                self._records += 1
                if self._records % _SPELL == 0:  # or 130 KB of records of one byte, all there, would be 5,600 in one go
                    await asyncio.sleep(0)
                continue
            self._unread = False
            await self._flush()
            return data

    async def readexactly(self, n: int) -> bytes:
        parts: list[bytes] = []
        left = n
        while left:
            piece = await self.read(left)
            if not piece:
                raise asyncio.IncompleteReadError(b"".join(parts), n)
            parts.append(piece)
            left -= len(piece)
        return b"".join(parts)

    def write(self, data: bytes) -> None:
        view = memoryview(data)
        while view:  # in pieces: a MemoryBIO keeps for good the room of the most it ever held
            view = view[self._tls.write(view[:_PIECE]):]
            self._writer.write(self._out.read())

    async def drain(self) -> None:
        await self._writer.drain()

    def close(self) -> None:
        """After a handshake that failed, this sends the alert that tells the other end why. What the socket does not take now is
        dropped: a socket closed with bytes to send stays open until the other end reads them, or for good, where nothing counts it."""
        if self.transport.is_closing():
            return
        try:
            self._tls.unwrap()
        except ssl.SSLError:
            pass  # it has said it is closing, and does not wait to hear the same
        self._writer.write(self._out.read())
        self._writer.close()
        if self.transport.get_write_buffer_size():
            self.transport.abort()


Reader = Union[asyncio.StreamReader, Secure]
Writer = Union[asyncio.StreamWriter, Secure]
