"""Errors a call on a Server, or on a Client, can raise. Each has a `kind`, its name on the wire."""

from __future__ import annotations

from typing import Optional

from .types import NodeId

Address = tuple[str, int]


class RaftError(Exception):
    """Base of the errors a call can raise."""

    kind = "RaftError"


class NotLeader(RaftError):
    """This server cannot take the request. leader_id and leader_address: who can, if known."""

    kind = "NotLeader"

    def __init__(self, leader_id: Optional[NodeId], leader_address: Optional[Address]) -> None:
        super().__init__(f"not the leader; leader is {leader_id}")
        self.leader_id = leader_id
        self.leader_address = leader_address


class ProposalLost(RaftError):
    """An entry of another term committed at the proposal's index, so the command never takes effect."""

    kind = "ProposalLost"


class OutcomeUnknown(RaftError):
    """The command may or may not take effect: a timeout, a client closed meanwhile, or the index arrived inside a snapshot."""

    kind = "OutcomeUnknown"


class SessionExpired(OutcomeUnknown):
    """The command's session is not in the session table (never registered, or evicted), so it was
    not applied now, and whether an earlier copy of it was cannot be known."""

    kind = "SessionExpired"


class SessionLimit(RaftError):
    """No session was opened: the table is full and every session in it was used within the
    servers' idle time, so none could be evicted. Nothing was applied; retrying later is safe."""

    kind = "SessionLimit"


class StaleCommand(RaftError):
    """A command older than its session's latest: its client already heard back about it, or gave up on it."""

    kind = "StaleCommand"


class CommandFailed(RaftError):
    """The state machine raised while applying the command, so it changed nothing. Every replica
    raised the same way, and a retry of it gets this same error."""

    kind = "CommandFailed"


class BadResult(RaftError):
    """The command took effect, but the state machine's result was not JSON-ready, so it is lost."""

    kind = "BadResult"


class ReadAborted(RaftError):
    """The read cannot complete here (leadership or term changed, a timeout, or a client closed meanwhile). Retrying it is safe."""

    kind = "ReadAborted"


class ServerStopped(RaftError):
    """The server stopped, or had failed, before the call completed."""

    kind = "ServerStopped"


class BadRequest(RaftError):
    """The server could not make sense of a client's request."""

    kind = "BadRequest"


class QueryFailed(RaftError):
    """The state machine raised while answering a query, or has no query()."""

    kind = "QueryFailed"


class Forbidden(RaftError):
    """This client may not do that: the servers' `authorize` refused it, or it is not one of their `admins`. Nothing was applied for this request."""

    kind = "Forbidden"


class WrongSession(Forbidden):
    """The session is another client's. Nothing was applied. A kind of its own, so a client knows whether its session is
    still of use: after Forbidden it is."""

    kind = "WrongSession"


class ChangeRefused(RaftError):
    """A change of members or of the leader that the leader did not begin; the message says why. Nothing was changed."""

    kind = "ChangeRefused"


class SnapshotFailed(ChangeRefused):
    """No snapshot was taken, as the state machine's snapshot() raised, or gave what cannot be written; the message says what. Asking again changes nothing until that is put right."""

    kind = "SnapshotFailed"


class OverRate(RaftError):
    """This client asks more than its rate allows (ClientQuota.rate). Nothing was done; it may ask again, as Client does by itself."""

    kind = "OverRate"


#: Wire name -> class, for a client turning an error response back into an exception.
BY_KIND: dict[str, type[RaftError]] = {
    c.kind: c
    for c in (
        NotLeader, ProposalLost, OutcomeUnknown, SessionExpired, SessionLimit, StaleCommand, CommandFailed, BadResult,
        ReadAborted, ServerStopped, BadRequest, QueryFailed, Forbidden, WrongSession, ChangeRefused, SnapshotFailed, OverRate,
    )
}
