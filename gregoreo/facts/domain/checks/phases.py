"""The series lifecycle of a check: its phases, and the one table
of the moves between them.

              above         held >= debounce           below       held >= resolve_debounce
       OK ──────────▶ PENDING ─────────────▶ FIRING ──────────▶ RESOLVING ─────────────────▶ OK
        ▲  PENDING_      │ ⟲ WINDOW_     FIRED   ▲  RESOLVING_       │ ⟲ WINDOW_         RESOLVED
        │  ENTERED       │   RESTARTED           │  ENTERED          │   RESTARTED
        └──── below ─────┘                       └────── above ──────┘
          PENDING_CANCELLED                        RESOLVING_CANCELLED

       OK ──▶ FIRING (FIRED) and FIRING ──▶ OK (RESOLVED) when there is no wait
       PENDING | FIRING | RESOLVING ──▶ OK (DROPPED), caused by a dropped series

`TRANSITIONS` is that diagram as data, and the only place the rule lives:
whoever needs to know whether a move is allowed, or what it is called, asks
`edge_of`. Anything not in the table is refused with `IllegalTransition`,
never ignored: OK -> RESOLVING, PENDING -> RESOLVING, FIRING -> PENDING,
RESOLVING -> PENDING, staying in OK or FIRING, and any move a definition causes.
The machine that moves a series along it is `SeriesPhaseMachine`
(series_phase_machine.py).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Literal, overload

from gregoreo.facts.domain.checks.kinds import Cause


class SeriesPhase(Enum):
    """Where a series is in the series phase machine (series_phase_machine.py).

    Two phases run a clock: PENDING waits to fire, RESOLVING waits to
    resolve. From the outside RESOLVING is still FIRING.
    """

    OK = "ok"
    PENDING = "pending"
    FIRING = "firing"
    RESOLVING = "resolving"


class PhaseEdge(Enum):
    """The name of one allowed move of a series between phases.

    An edge is named for what happened, not for the pair of phases: OK ->
    FIRING and PENDING -> FIRING are both FIRED, because a reader asking
    "when did it fire" must not care whether the check had a debounce.
    WINDOW_RESTARTED is the one edge that keeps the phase: a sample after a
    silence longer than `max_gap` opens the running window again.
    """

    PENDING_ENTERED = "pending_entered"
    PENDING_CANCELLED = "pending_cancelled"
    FIRED = "fired"
    RESOLVING_ENTERED = "resolving_entered"
    RESOLVING_CANCELLED = "resolving_cancelled"
    RESOLVED = "resolved"
    WINDOW_RESTARTED = "window_restarted"
    DROPPED = "dropped"


class IllegalTransition(ValueError):
    """A move of a series the transition table does not allow.

    A ValueError, so whatever already turns a check's failure into a
    quarantine handles it with no new case.
    """


# Bound by name, never unpacked from the enum by position: reordering the
# members must not relabel the table or the codes below.
_OK = SeriesPhase.OK
_PENDING = SeriesPhase.PENDING
_FIRING = SeriesPhase.FIRING
_RESOLVING = SeriesPhase.RESOLVING
_E = PhaseEdge

# Keyed by (before, after, cause) rather than (before, after): DROPPED and
# PENDING_CANCELLED share PENDING -> OK and only the cause tells them apart.
# Options were one table per cause, or a table of functions that compute the
# edge. One flat table was chosen: it reads as the diagram, row for row, and
# a test compares it with a hand-written copy. Typed as a read-only Mapping;
# a read-only proxy (types.MappingProxyType) would also stop a caller at run
# time, but `types` is not on the check purity allowlist and a plain dict
# that nothing writes is enough.
TRANSITIONS: Mapping[tuple[SeriesPhase, SeriesPhase, Cause], PhaseEdge] = {
    (_OK, _PENDING, Cause.SAMPLE): _E.PENDING_ENTERED,
    (_PENDING, _OK, Cause.SAMPLE): _E.PENDING_CANCELLED,
    (_PENDING, _FIRING, Cause.SAMPLE): _E.FIRED,
    (_OK, _FIRING, Cause.SAMPLE): _E.FIRED,
    (_FIRING, _RESOLVING, Cause.SAMPLE): _E.RESOLVING_ENTERED,
    (_RESOLVING, _FIRING, Cause.SAMPLE): _E.RESOLVING_CANCELLED,
    (_RESOLVING, _OK, Cause.SAMPLE): _E.RESOLVED,
    (_FIRING, _OK, Cause.SAMPLE): _E.RESOLVED,
    (_PENDING, _PENDING, Cause.SAMPLE): _E.WINDOW_RESTARTED,
    (_RESOLVING, _RESOLVING, Cause.SAMPLE): _E.WINDOW_RESTARTED,
    (_PENDING, _OK, Cause.SERIES_DROPPED): _E.DROPPED,
    (_FIRING, _OK, Cause.SERIES_DROPPED): _E.DROPPED,
    (_RESOLVING, _OK, Cause.SERIES_DROPPED): _E.DROPPED,
}


# The edges a sample takes: those of the table's SAMPLE rows, every edge but
# DROPPED. Why a type and not only a fact of the table: the series phase
# machine's `window` matches on a sample's edge, and with no wildcard
# (docs/adr/0068) a match over every PhaseEdge needs a DROPPED arm no input
# reaches. Options were one table per cause, each with its own value type
# (but the table is one flat table on purpose, above, and docs/adr/0067 puts
# the cause on the row), an arm for DROPPED that raises under a pinned
# pragma (one more pragma), or this alias with `edge_of` overloaded so that
# the default cause returns it (chosen): the type checker is told, and a
# test holds the telling, that these are exactly the SAMPLE rows' edges.
# Cost if it ever lied: a SAMPLE row naming DROPPED would fall through
# `window`, record no window, and SeriesPhaseChanged would refuse it with a
# ValueError, quarantining the check loudly.
type SampleEdge = Literal[
    PhaseEdge.PENDING_ENTERED,
    PhaseEdge.PENDING_CANCELLED,
    PhaseEdge.FIRED,
    PhaseEdge.RESOLVING_ENTERED,
    PhaseEdge.RESOLVING_CANCELLED,
    PhaseEdge.RESOLVED,
    PhaseEdge.WINDOW_RESTARTED,
]


@overload
def edge_of(
    before: SeriesPhase, after: SeriesPhase, cause: Literal[Cause.SAMPLE] = Cause.SAMPLE
) -> SampleEdge: ...
@overload
def edge_of(before: SeriesPhase, after: SeriesPhase, cause: Cause) -> PhaseEdge: ...
def edge_of(before: SeriesPhase, after: SeriesPhase, cause: Cause = Cause.SAMPLE) -> PhaseEdge:
    """The edge `cause` takes from `before` to `after`, or IllegalTransition."""
    try:
        return TRANSITIONS[before, after, cause]
    except KeyError:
        raise IllegalTransition(
            f"{before.name} -> {after.name} caused by {cause.name} is not a series transition"
        ) from None


@dataclass(frozen=True, slots=True)
class Window:
    """A running debounce window: the data time of its first sample, and
    how many samples it holds. A window opens with its first sample, so an
    empty one does not exist and is refused.
    """

    since: int
    count: int

    def __post_init__(self) -> None:
        if self.count < 1:
            raise ValueError("a window holds at least one sample")


# The edges that open a window at their sample: it holds that sample only.
_OPENED = frozenset({_E.PENDING_ENTERED, _E.RESOLVING_ENTERED, _E.WINDOW_RESTARTED})


def check_window(edge: PhaseEdge, before: SeriesPhase, window: Window | None) -> None:
    """The window rule: which window an edge out of `before` records.
    ValueError for any other.

    An opened one (PENDING_ENTERED, RESOLVING_ENTERED, WINDOW_RESTARTED)
    holds its sample only, a count of 1; every edge has a window but a
    DROPPED out of FIRING, which has none (no window runs in FIRING).

    Next to `edge_of`, as the second half of what makes a phase change
    one that can happen. Both SeriesPhaseChanged and the audit's PhaseEntry
    call it, so the rule lives in one place. Options were PhaseEntry
    building a SeriesPhaseChanged with a placeholder series to borrow its
    checks (a value that means nothing, made only to be thrown away) or a
    copy of the rule in each (two to keep in step).
    """
    out_of_firing = edge is PhaseEdge.DROPPED and before is SeriesPhase.FIRING
    if (window is None) is not out_of_firing:
        raise ValueError(f"{edge.name} out of {before.name} has the wrong window")
    # Only a drop out of firing has no window, and no opened edge is one.
    if edge in _OPENED and window is not None and window.count != 1:
        raise ValueError(f"{edge.name} opens a window with its first sample only")


# Explicit codes, as for Alert.State (checks/base.py): not the enum's order,
# so renaming or reordering a member keeps the meaning of stored bytes. One
# table for every format that writes a phase (the state codec today), so two
# formats can never disagree on what a byte means.
PHASE_CODE: Mapping[SeriesPhase, int] = {_OK: 0, _PENDING: 1, _FIRING: 2, _RESOLVING: 3}
CODE_PHASE: Mapping[int, SeriesPhase] = {code: phase for phase, code in PHASE_CODE.items()}
