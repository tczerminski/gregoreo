"""The second look: what a follower's failed poll means (docs/adr/0045).

Both followers (audit_follower.py, series_follower.py) read a file that
`ingest` appends to, and judge each poll by this one machine:

    FOLLOWING --unreadable, damaged--> DOUBTING --clean--> FOLLOWING
    DOUBTING --unreadable (anywhere), damaged (elsewhere)--> DOUBTING
    DOUBTING --damaged at the same place, same verdict--> STOPPED
    FOLLOWING, DOUBTING --changed--> STOPPED

Why damage waits for a second look: a writer's restart cuts a torn write and
appends again inside the old size, so one poll can read bytes that are gone
a moment later. Real damage stays where it is.

Why an OSError is never believed: too many open files under a burst of
streams, a permission during a deploy, a network file system's EIO say
nothing about the bytes, and each can outlast two polls. Believed, it
stopped the reader until a restart; doubted, the poll retries and the reader
state says so. The cost: a file made unreadable for good (its permissions
taken away) is a doubt for ever, named and retried, not a stop.

Why a change is believed at once: another log id, a shrink, bytes changed
where the follower read; the writer never does that to what it wrote.

Options were two `| None` values per follower, a doubt and a problem (as before:
the copies drifted, one could hold both at once) or this: states as an Enum, every
edge in `TRANSITIONS`, a judge from STOPPED refused.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum


class Look(Enum):
    FOLLOWING = "following"
    DOUBTING = "doubting"
    STOPPED = "stopped"


class Outcome(Enum):
    CLEAN = "clean"
    UNREADABLE = "unreadable"
    """An OSError: the environment, not the bytes."""
    DAMAGED = "damaged"
    """A WALCorrupted: the bytes."""
    CHANGED = "changed"
    """Another file than the one followed."""


F, D, S = Look.FOLLOWING, Look.DOUBTING, Look.STOPPED

TRANSITIONS: Mapping[tuple[Look, Outcome, bool], Look] = {
    # (state, outcome, at the doubt's place with its verdict) -> state
    (F, Outcome.CLEAN, False): F,
    (F, Outcome.UNREADABLE, False): D,
    (F, Outcome.DAMAGED, False): D,
    (F, Outcome.CHANGED, False): S,
    (D, Outcome.CLEAN, False): F,
    (D, Outcome.UNREADABLE, False): D,
    (D, Outcome.UNREADABLE, True): D,
    (D, Outcome.DAMAGED, False): D,
    (D, Outcome.DAMAGED, True): S,
    (D, Outcome.CHANGED, False): S,
}
"""Every edge of the machine. None leaves STOPPED."""


class IllegalLook(Exception):
    """A judge from STOPPED: a stopped follower never polls again."""


@dataclass(frozen=True)
class SecondLook:
    """A follower's state: DOUBTING holds the place and verdict of the poll that
    doubted; STOPPED holds the problem as its verdict; FOLLOWING holds neither."""

    look: Look = Look.FOLLOWING
    where: object = None
    verdict: str | None = None


def judge(
    state: SecondLook, outcome: Outcome, where: object = None, verdict: str | None = None
) -> SecondLook:
    """The state after a poll that ended in `outcome` at `where` with `verdict`."""
    if state.look is S:
        raise IllegalLook(f"judged after it stopped: {state.verdict}")
    again = (
        state.look is D
        and outcome in (Outcome.UNREADABLE, Outcome.DAMAGED)
        and (state.where, state.verdict) == (where, verdict)
    )
    look = TRANSITIONS[(state.look, outcome, again)]
    if look is F:
        return SecondLook()
    if look is D:
        return SecondLook(D, where, verdict)
    return SecondLook(S, None, verdict)
