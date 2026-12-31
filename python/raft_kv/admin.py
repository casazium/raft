"""Administer a cluster from outside: what each server says of itself, and changes of its members and leader.

    async with Admin([("10.0.0.1", 7001), ("10.0.0.2", 7001), ("10.0.0.3", 7001)], tls=...) as a:
        await a.status()        # [(address, its status, or why there is none)]
        await a.add(4)          # catches server 4 up, makes it a voter, and returns once that is committed
        await a.remove(1)
        await a.transfer(2)     # has server 2 lead
        await a.snapshot(3)     # has server 3 snapshot all that was answered before, for a backup (raft_kv.backup)

`python -m raft_kv status | add | remove | transfer | snapshot` does the same from a shell. The servers take this only from their `admins`
(raft_kv.server.Server). The addresses are where they take clients.

A change is asked for once, and never again after an attempt that may have been taken: asking twice for one change can make two (server 3
removed, added by somebody else, and removed again). Whether it was made is then read from the leader, and it is called refused only
where it can no longer be made: by the leader that was asked once that has given up, or by a later one that has committed an entry of its own.
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Iterable, Optional, Sequence, Union

from .client import Address, _Conn
from .errors import BY_KIND, BadRequest, ChangeRefused, Forbidden, NotLeader, OutcomeUnknown, OverRate, ProposalLost, RaftError, ReadAborted, ServerStopped, SnapshotFailed
from .tls import TLS, Keys, name_of
from .transport import MAX_FRAME
from .types import NodeId

Status = dict[str, Any]

#: Seconds between looks at the leader while a change is under way.
LOOK = 0.2
#: The longest one server is waited for before it is taken not to answer.
ANSWER = 2.0
#: The longest a leader has to begin a change, or make a removal.
ASK = 10.0
#: The longest a server has to take a snapshot, which is as long as one may be asked to work on a request.
ASK_LONG = 60.0
#: Seconds past that before a request without an answer is taken to be gone.
GRACE = 1.0
#: The last second of the year 9999, which is as late as a certificate can end.
LAST = 253402300799
#: The most bytes a disk may say it has.
MOST = 1 << 80


class Admin:
    """Use it from one event loop; close() (or `async with`) when done."""

    def __init__(self, addresses: Sequence[Address], *, tls: Optional[TLS] = None) -> None:
        if not addresses:
            raise ValueError("no server addresses")
        self.addresses: list[Address] = list(dict.fromkeys((str(h), int(p)) for h, p in addresses))
        self._keys = Keys(tls, None) if tls is not None else None
        self._conns: dict[Address, _Conn] = {}

    async def __aenter__(self) -> "Admin":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def close(self) -> None:
        conns, self._conns = list(self._conns.values()), {}
        for c in conns:
            c.cut()  # all before the first wait, as whoever closes it may be cancelled there
        for c in conns:
            await c.close()

    async def _ask(self, at: Address, req: dict[str, Any], timeout: float) -> Any:
        """One request to one server, once. OSError or TimeoutError before it was sent is a ConnectionError; after, OutcomeUnknown."""
        c = self._conns.get(at)
        if c is None or c.closed:
            if c is not None:
                await c.close()
            c = _Conn(at, MAX_FRAME, self._keys)
            try:
                await c.open(min(timeout, ANSWER))
            except TimeoutError:
                await c.close()
                raise ConnectionError(f"no connection within {min(timeout, ANSWER):g} s") from None
            except BaseException:
                await c.close()
                raise
            self._conns[at] = c
        try:
            resp = await c.request({**req, "op": "admin", "timeout": timeout}, timeout + 0.5)
        except (OSError, TimeoutError) as e:
            await c.close()  # what still comes on it is no answer to the next request
            raise OutcomeUnknown(str(e) or f"no answer within {timeout:g} s") from None
        if "error" not in resp:
            return resp.get("ok")
        kind, said = str(resp["error"]), str(resp.get("message", ""))
        if kind == NotLeader.kind:
            raise NotLeader(resp.get("leader"), None)
        if kind == BadRequest.kind and req["do"] in ("commit", "snapshot") and "unknown or malformed" in said:
            said = "it runs a version that takes no snapshot when asked"
        elif kind == BadRequest.kind and "unknown or malformed request" in said:
            said = "it runs a version that " + ("takes no address for a server to add" if "address" in req else "cannot be administered from outside")
        raise BY_KIND.get(kind, RaftError)(said)

    async def _status(self, at: Address, wait: float) -> Union[Status, Exception]:
        try:
            return _sound(await self._ask(at, {"do": "status"}, wait))
        except (RaftError, OSError, ValueError, OverflowError) as e:
            return e

    async def status(self, wait: Optional[float] = None) -> list[tuple[Address, Union[Status, Exception]]]:
        """What each server says, in the order of the addresses, and the leader too if they name one that is not among them."""
        wait = ANSWER if wait is None else min(wait, ANSWER)
        out = list(zip(self.addresses, await asyncio.gather(*[self._status(a, wait) for a in self.addresses])))
        ids = {s["id"] for _, s in out if isinstance(s, dict)}  # by id: an address can be spelt in more ways than one
        named = {(s["leader_address"][0], s["leader_address"][1]) for _, s in out
                 if isinstance(s, dict) and s["leader_address"] is not None and s["leader"] not in ids}
        more = sorted(named - set(self.addresses))
        return out + list(zip(more, await asyncio.gather(*[self._status(a, wait) for a in more])))

    async def add(self, id: NodeId, timeout: float = 60.0, address: Optional[Address] = None, client_address: Optional[Address] = None) -> None:
        """Have the leader catch server `id` up and make it a voter. It must be running, and either in every server's `addresses`, or be
        given its address here, and its client_address if the others have one: the leader then tells the others."""

        def look(s: Status) -> Optional[bool]:
            if id in s["voters"]:
                return True if s["voters_committed"] else None
            return None if s["catching_up"] == id else False

        extra = {} if address is None else {"address": {"peer": list(address), "client": None if client_address is None else list(client_address)}}
        await self._change("add", id, look, timeout, f"server {id} is not a voter, and is no longer being caught up: it did not answer, or another "
                           "server leads now. The log of the server that led says which", extra)

    async def remove(self, id: NodeId, timeout: float = 60.0) -> None:
        """Take server `id` out of the voters. It goes on running: stop it afterwards."""

        def look(s: Status) -> Optional[bool]:
            return False if id in s["voters"] else True if s["voters_committed"] else None

        await self._change("remove", id, look, timeout, f"server {id} is still a voter: the change was not made")

    async def transfer(self, id: NodeId, timeout: float = 60.0) -> None:
        """Have server `id`, a voter, lead."""

        def look(s: Status) -> Optional[bool]:
            return None if s["transferring_to"] == id else False

        await self._change("transfer", id, look, timeout, f"server {id} does not lead: another was elected")

    async def snapshot(self, id: NodeId, timeout: float = 60.0, stale: bool = False, even_leader: bool = False) -> int:
        """Have server `id` snapshot what it has applied, and return the last index in it once it is on that server's disk. Everything answered before the
        call is in it, for which a leader is needed; with `stale` none is, and what the server lacks is left out. Not of a leader that others
        follow, unless `even_leader`: it does nothing else meanwhile, and with a large state it can lose its office, and the next leader too, as the log
        no longer has what the others lack. ChangeRefused: none was taken."""
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        upto = 0 if stale else None
        last = "no server says that it leads"
        while (left := end - loop.time()) > 0:
            said = await self.status(left)
            at = next((a for a, s in said if isinstance(s, dict) and s["id"] == id), None)
            led = leading(s for _, s in said if isinstance(s, dict))
            left = max(0.001, min(end - loop.time(), ASK_LONG))
            try:
                if at is None:
                    no = [s for _, s in said if isinstance(s, (Forbidden, BadRequest))]
                    if no:
                        raise no[0]
                    last = f"server {id} is none of those that answer (see status)"
                elif led is not None and led["id"] == id and led["voters"] != [id] and not even_leader:
                    raise ChangeRefused(f"server {id} leads, and writes would wait for its snapshot, for long if there is much in it: ask one that follows, of "
                                        f"{[i for i in led['voters'] if i != id]}, or say that it may though it leads (--leading)")
                elif upto is None and led is not None:
                    upto = int(await self._ask(next(a for a, s in said if s is led), {"do": "commit"}, min(left, ASK)))
                    continue
                elif upto is not None:
                    try:
                        return int(await self._ask(at, {"do": "snapshot", "server": id, "upto": upto}, left))
                    except SnapshotFailed:  # nor would it the next time
                        raise
                    except ChangeRefused as e:  # it has not applied that far yet
                        last = str(e)
                else:
                    last = "no server says that it leads"
            except (NotLeader, ReadAborted, OverRate, OSError) as e:  # nothing was done
                last = str(e) or type(e).__name__
            except BadRequest as e:
                raise BadRequest(f"server {id if upto is not None or led is None else led['id']}: {e}") from None
            except OutcomeUnknown as e:
                if upto is not None:
                    raise
                last = str(e)
            await asyncio.sleep(LOOK)
        raise ChangeRefused(f"no snapshot was taken within {timeout:g} s: {last}")

    async def _change(self, do: str, id: NodeId, look: Callable[[Status], Optional[bool]], timeout: float, lost: str,
                      extra: Optional[dict[str, Any]] = None) -> None:
        """Ask the leader once, then look at the leader until it is done (True) or not to be (False). ChangeRefused: nothing was, or will
        be, changed, but that an address given for a server to add may be in the log, until another is given for it. OutcomeUnknown: that cannot be told."""
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        asked: Optional[int] = None  # the term of the leader that was asked
        sure = 0.0  # when a request that got no answer can no longer be on its way, or be taken up by that leader
        last = "no server says that it leads"
        while (left := end - loop.time()) > 0:
            said = [(a, s) for a, s in await self.status(left)]
            led = leading([s for _, s in said if isinstance(s, dict) and s["term"] >= (asked or 0)])  # one deposed since may not know it
            now = loop.time()
            if now >= end:
                break
            if asked is None and led is not None:
                at = next(a for a, s in said if s is led)
                wait = min(end - now, ASK)
                try:
                    await self._ask(at, {"do": do, "server": id, **(extra or {})}, wait)
                    if do == "remove":
                        return  # answered once it was committed; the others, once begun
                    asked = led["term"]
                except (OutcomeUnknown, ServerStopped, ProposalLost) as e:
                    asked, sure, last = led["term"], now + wait + GRACE, str(e)
                except (NotLeader, OverRate) as e:  # nothing was done
                    last = f"server {led['id']}: {e}"
                except OSError as e:
                    last = f"{at[0]}:{at[1]}: {e}"
            elif asked is None:
                named = {s["leader"] for _, s in said if isinstance(s, dict)} - {None}
                last = f"server {min(named)} is said to lead, and says nothing of it (see status)" if named else "no server says that it leads"
                no = [s for _, s in said if isinstance(s, (Forbidden, BadRequest))]
                if not any(isinstance(s, dict) for _, s in said):
                    if no:
                        raise no[0]  # of no use to ask again
                    last = f"no server has a status to give ({said[0][0][0]}:{said[0][0][1]}: {str(said[0][1]) or type(said[0][1]).__name__})"
            elif do == "transfer" and any(isinstance(s, dict) and s["leader"] == id and s["term"] > asked for _, s in said):
                return  # as its followers say too: it may be one that takes no admin requests
            elif led is not None:
                done = look(led)
                if done:
                    return
                if done is False:
                    if led["term"] > asked:
                        if led["settled"]:  # before that, what the leader before it began could still be committed
                            raise ChangeRefused(lost)
                    elif now >= sure:
                        if do == "transfer":
                            raise OutcomeUnknown(f"server {id} did not take over in time. It still may, if the word to do so is only late")
                        raise ChangeRefused(lost)
                last = f"server {led['id']} leads, with voters {led['voters']}"
            await asyncio.sleep(LOOK)
        if asked is None:
            raise ChangeRefused(f"not asked for within {timeout:g} s: {last}")
        raise OutcomeUnknown(f"not seen done within {timeout:g} s, and it may still be: {last}")


def leading(said: Iterable[Status]) -> Optional[Status]:
    """The leader of the latest term, of those that say they lead."""
    return max((s for s in said if s["role"] == "leader"), key=lambda s: int(s["term"]), default=None)


def _sound(s: Any) -> Status:
    """A server's status, if it has all that is read here, each of its kind. More is let be: a later version may say more."""
    def whole(v: Any) -> bool:
        return type(v) is int

    def maybe(is_: Callable[[Any], bool]) -> Callable[[Any], bool]:
        return lambda v: v is None or is_(v)

    def each(is_: Callable[[Any], bool]) -> Callable[[Any], bool]:
        return lambda v: type(v) is list and all(map(is_, v))

    def text(v: Any) -> bool:
        return type(v) is str

    def yes_no(v: Any) -> bool:
        return type(v) is bool

    def address(v: Any) -> bool:
        return type(v) is list and len(v) == 2 and type(v[0]) is str and type(v[1]) is int and 0 < v[1] < 65536

    def by_server(is_: Callable[[Any], bool]) -> Callable[[Any], bool]:
        return lambda v: type(v) is dict and all(map(is_, v.values()))

    shape = {**dict.fromkeys(("id", "term", "last_log", "commit", "applied", "snapshot"), whole), **dict.fromkeys(("ready", "settled", "voters_committed"), yes_no),
             **dict.fromkeys(("leader", "catching_up", "transferring_to"), maybe(whole)), "role": text, "voters": each(whole), "why": each(text),
             "leader_address": maybe(address), "cluster": maybe(text), "match": by_server(whole),
             "silent": by_server(maybe(lambda v: type(v) in (int, float)))}
    if type(s) is not dict:
        raise RaftError("its answer is no status")
    bad = [k for k, is_ in shape.items() if k not in s or not is_(s[k])]
    if not maybe(text)(s.get("version")):  # servers from before "A rolling upgrade" (DECISIONS.md) say none
        bad.append("version")
    if not maybe(whole)(s.get("format")):  # nor this, before "Versions and support"
        bad.append("format")
    if not maybe(by_server(lambda v: type(v) is dict and whole(v.get("ends")) and 0 <= v["ends"] <= LAST and whole(v.get("left")) and abs(v["left"]) <= LAST
                           and yes_no(v.get("due"))))(s.get("certificates")):  # nor this, before "A certificate that ends is told of"
        bad.append("certificates")
    if not maybe(each(lambda v: type(v) is dict and text(v.get("client")) and name_of(f"raft://client/{v['client']}") is not None and whole(v.get("ends")) and 0 <= v["ends"] <= LAST
                      and whole(v.get("left")) and abs(v["left"]) <= LAST))(s.get("client_certificates")):  # nor this, before "A client's certificate that ends is told of"
        bad.append("client_certificates")
    if not maybe(lambda v: type(v) is dict and all(whole(v.get(k)) and 0 <= v[k] <= MOST for k in ("free", "size", "wanted")))(s.get("disk")):  # nor this, before "A disk that fills is told of"
        bad.append("disk")
    if bad:
        raise RaftError(f"its status cannot be read: {', '.join(bad)}")
    return s


__all__ = ["Admin"]
