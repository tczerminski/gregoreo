"""A check's decisions as domain events: what one sample (or one drop) made
a check decide, complete before its place in the log is known.

Two kinds. `SeriesPhaseChanged` is one edge of a series' lifecycle (the
diagram and the table are in phases.py). `AlertChanged` is the alert-level
decision, OK <-> FIRING for one group, as the log records it;
`AlertTransition` (base.py) is the same decision as a receiver is told it.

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
from typing import TYPE_CHECKING

from gregoreo.facts.domain.checks.kinds import Cause
from gregoreo.facts.domain.checks.phases import (
    PhaseEdge,
    SeriesPhase,
    Window,
    check_window,
    edge_of,
)
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import SeriesId

if TYPE_CHECKING:
    # Only for AlertChanged's annotations, which Python 3.14 evaluates
    # lazily: Alert.State lives in base.py, nested in Alert, and base.py
    # imports this module, so a run-time import here is a cycle.
    from gregoreo.facts.domain.checks.base import Alert

__all__ = ["AlertChanged", "Decision", "SeriesPhaseChanged"]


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
    from_phase: SeriesPhase
    to_phase: SeriesPhase
    window: Window | None
    cause: Cause = Cause.SAMPLE

    def __post_init__(self) -> None:
        # The pair first, so an illegal move is an IllegalTransition whatever
        # its window: the table's refusal is the one that matters.
        check_window(self.edge, self.from_phase, self.window)

    @property
    def edge(self) -> PhaseEdge:
        return edge_of(self.from_phase, self.to_phase, self.cause)


@dataclass(frozen=True, slots=True)
class AlertChanged:
    """The alert of one group of `check@version` went OK -> FIRING or back,
    as the log records it: the decision, with no LSN and no sample.

    The same decision as `AlertTransition`, which is what a receiver is told
    and is built from this one plus the entry and its sample. Two types,
    not one: the recorded decision must compare equal when a replay decides
    it again, so it holds only what the check decided; the delivered one is
    self-contained for a receiver (labels, value, the LSN as identity).
    `series_id` is the series whose sample moved the alert.
    """

    check: str
    version: str
    group: Labels
    series_id: SeriesId
    from_state: Alert.State
    to_state: Alert.State

    def __post_init__(self) -> None:
        # Imported here, not at the top: base.py imports this module (see
        # TYPE_CHECKING above). By the time a decision is built, base.py is
        # loaded, so no module is loaded here. The cost is still real, though:
        # measured at about 110 ns per call (IMPORT_NAME with a fromlist),
        # roughly 12% of this constructor's ~940 ns. It is paid once per
        # alert change (a fire or a resolve), never per sample.
        # Rejected options: validating where Alert lives (then an
        # AlertChanged a decoder builds goes unchecked); a copy of the
        # two states here (two types for one concept); moving AlertChanged
        # into base.py (this module would stop breaking the cycle).
        from gregoreo.facts.domain.checks.base import Alert

        if {self.from_state, self.to_state} != {Alert.State.OK, Alert.State.FIRING}:
            raise ValueError("an alert goes from OK to FIRING or back")


# What a check decides, in the order it decides it: per sample, the phase
# change, then the AlertChanged if the group's firing count crossed 0.
type Decision = SeriesPhaseChanged | AlertChanged
