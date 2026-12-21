"""What a server has heard each peer hold, so that a peer started on an older copy of its data
directory (a backup restored) can be told so (DECISIONS.md, "An older copy of a directory").

A server sends nothing that says what it holds before that is on its disk, and what its disk holds
never goes back:

- its term only grows;
- in one term it votes for one candidate;
- in one term its log only grows past what it has confirmed: every entry it takes in that term comes
  from the term's one leader, whose own log only grows, and a leader deletes nothing of its own.

So the messages a peer sends (heard_in) each give a floor under what its directory holds: a term, and
in that term a last log index and a vote. A server told of a floor it neither held when it opened its
directory nor has said since is on an older copy (lost)."""

from __future__ import annotations

from typing import NamedTuple, Optional

from .types import Message, NodeId


class Heard(NamedTuple):
    """The most a peer has said it holds: it reached this term, and in it held the log up to index last,
    and voted for vote (None: not heard)."""

    term: int
    last: int = 0
    vote: Optional[NodeId] = None


def heard_in(me: NodeId, frm: NodeId, msg: Message) -> Optional[Heard]:
    """What a message to server `me` shows server `frm` holds on its disk, or None. A pre-vote and its
    answer name a term nobody is in yet."""
    if msg.get("preVote"):
        return None
    t = msg["type"]
    if t == "AppendEntries":  # a leader voted for itself, and announces only commits its own disk covers
        return Heard(msg["term"], msg["leaderCommit"], frm)
    if t == "AppendEntriesReply":
        return Heard(msg["term"], msg["matchIndex"] if msg["success"] else 0)
    if t == "InstallSnapshotReply":
        return Heard(msg["term"], msg["matchIndex"])
    if t == "InstallSnapshot":
        return Heard(msg["term"], msg["lastIncludedIndex"], frm)
    if t in ("RequestVote", "TimeoutNow"):  # a candidate, a leader
        return Heard(msg["term"], 0, frm)
    if t == "RequestVoteReply" and msg["voteGranted"]:
        return Heard(msg["term"], 0, me)
    return Heard(msg["term"])


def most(a: Optional[Heard], b: Heard) -> Heard:
    """The two together. A message can come after one sent later, on another connection."""
    if a is None or b.term > a.term:
        return b
    if b.term < a.term:
        return a
    if b.last <= a.last and (b.vote is None or a.vote is not None):
        return a
    return Heard(a.term, max(a.last, b.last), b.vote if a.vote is None else a.vote)


def lost(h: Heard, opened: Heard, said: Optional[Heard]) -> Optional[str]:
    """What this server's directory has lost of what a peer heard from it, or None. `opened` is what the
    directory held when this server opened it, and `said` the most the server has told that peer since,
    in h's term (None: nothing). Heard in a later term than opened, h came from what was said since; in
    that term, from what it held then too; and of an earlier one the directory cannot say. Compared with what
    the server holds now, a copy that has since moved to a later term, or been filled up by a leader,
    would pass."""
    if h.term < opened.term:
        return None
    if h.term == opened.term:
        held = opened if said is None else most(opened, said)
    elif said is None:
        return f"it had reached term {h.term}, and this directory, in term {opened.term} when it was opened, has not told it so"
    else:
        held = said
    if held.last < h.last:
        return f"in term {h.term} it held the log up to index {h.last}, and this directory held it up to {held.last}"
    if h.vote is not None and held.vote != h.vote:
        return f"in term {h.term} it voted for server {h.vote}, and this directory had {'no vote' if held.vote is None else f'a vote for {held.vote}'}"
    return None
