"""A check's decisions as domain events: what one sample (or one drop) made
a check decide, complete before its place in the log is known.

Two kinds. `SeriesPhaseChanged` is one edge of a series' lifecycle (the
diagram and the table are in phases.py). `AlertChanged` is the alert-level
decision, OK <-> FIRING for one group, as the log records it; it is
defined in base.py beside `AlertTransition`, the same decision as the
notifier gets it, and re-exported here so both decisions are named in one
place.

Why one class for every edge, not one per edge: options were the four
window facts only (then a FIRED of a series that is not its group's first
has no fact, and its PENDING could not be closed from facts), one class
per edge (eight codecs, eight audit kinds, eight fuzz targets), or one
class carrying `from_phase` and `to_phase` whose edge is looked up in the
transition table (chosen). Every edge being a fact means the phase between
two facts is constant, so a reader infers nothing. The cost if wrong:
consumers match on `.edge` instead of a class; splitting later is
mechanical.

Neither holds an LSN: a decision is a value, so the one a check decides
again on replay compares equal (`==`) to the one recorded. Its place in the
log is `Recorded.lsn`, and the sample that caused it `Recorded.cause`.
"""

from dataclasses import dataclass

from gregoreo.domain.checks.base import AlertChanged, Cause
from gregoreo.domain.checks.phases import (
    PhaseEdge,
    ThresholdPhase,
    Window,
    edge_of,
)
from gregoreo.domain.series import SeriesId

__all__ = ["AlertChanged", "Decision", "SeriesPhaseChanged"]

# The edges that open a window at their sample: it holds that sample only.
_OPENED = frozenset(
    {PhaseEdge.PENDING_ENTERED, PhaseEdge.RESOLVING_ENTERED, PhaseEdge.WINDOW_RESTARTED}
)


@dataclass(frozen=True, slots=True)
class SeriesPhaseChanged:
    """One series of `check@version` took one edge of its lifecycle.

    `window` by edge: an opened one (PENDING_ENTERED, RESOLVING_ENTERED,
    WINDOW_RESTARTED) is the sample's time with a count of 1; a cancelled
    one (PENDING_CANCELLED, RESOLVING_CANCELLED) is the window as it stood
    before the cancelling sample; a FIRED or RESOLVED one is the window that
    held, the sample included, or the sample's time and 1 when there was no
    wait; a DROPPED one is the window open at the drop, None out of FIRING.

    `cause` is SAMPLE (recorded in the WAL) or SERIES_DROPPED (derived at
    the drop, audit only). Checked, not trusted: a decoder reading anything
    else is reading bytes nobody wrote, so the pair and then the window are
    refused here, one encoding per fact.
    """

    check: str
    version: str
    series_id: SeriesId
    from_phase: ThresholdPhase
    to_phase: ThresholdPhase
    window: Window | None
    cause: Cause = Cause.SAMPLE

    def __post_init__(self) -> None:
        # The pair first, so an illegal move is an IllegalTransition whatever
        # its window: the table's refusal is the one that matters.
        edge = self.edge
        out_of_firing = edge is PhaseEdge.DROPPED and self.from_phase is ThresholdPhase.FIRING
        if (self.window is None) is not out_of_firing:
            raise ValueError(f"{edge.name} out of {self.from_phase.name} has the wrong window")
        if edge in _OPENED and self.window.count != 1:
            raise ValueError(f"{edge.name} opens a window with its first sample only")

    @property
    def edge(self) -> PhaseEdge:
        return edge_of(self.from_phase, self.to_phase, self.cause)


# What a check decides, in the order it decides it: per sample, the phase
# change, then the AlertChanged if the group's firing count crossed 0.
type Decision = SeriesPhaseChanged | AlertChanged
