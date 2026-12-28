"""A check folded over a chart's samples: the columns of a marble diagram
(marbles.py draws them).

The rows are the check's own machine, not a picture of it: `fold` runs the
check's `evaluate` (the series phase machine,
facts/domain/checks/series_phase_machine.py), built from the definition
that the alert opened under, over the chart's samples, exactly as the check folded them
(a NaN is no sample: Check.apply drops it). A test holds them equal
to the docs' marble engine over the series' every sample. The fold starts
where the machine's state is known without its history: at the last
sample at or below the threshold before an opening (between two episodes
the phase is OK or PENDING, and such a sample leaves it OK: no window, its
own time the last seen), or at the last one above it before a resolving
(inside an episode the phase is FIRING or RESOLVING, and such a sample
leaves it FIRING). With no such sample before an opening the fold starts at
the first one that the check judged of the series, in OK, and only when the
caller knows that it is that one: started inside a wait, it would count too
few, and may still reach the edge. Options were a replay from the series' first sample (a
read of its whole history for every page) or seeding the fold from the
facts (they record the edges, not the window's count in between).
"""

import math
from collections.abc import Sequence
from typing import NotRequired, TypedDict

from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.checks.debounce import Debounce, Duration, Samples
from gregoreo.facts.domain.checks.phases import SeriesPhase
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.series import Sample
from gregoreo.query.application.chart import Point
from gregoreo.query.application.facts import Number

PHASES = {
    SeriesPhase.OK: "OK",
    SeriesPhase.PENDING: "PEND",
    SeriesPhase.FIRING: "FIRE",
    SeriesPhase.RESOLVING: "RESOLV",
}
"""Each phase by its code in the docs' notation (tests/marble.py)."""


class Column(TypedDict):
    """One sample's column of a diagram (`fold`): `lsn` and `href`, the
    decision it links to, added once the decisions are known (`diagrams`)."""

    t: int
    value: str
    above: bool
    count: str
    phase: str
    notify: str
    lsn: NotRequired[int | None]
    href: NotRequired[str | None]


def known_from(
    definition: Check.Definition, points: Sequence[Point], at: int, phase: SeriesPhase
) -> int | None:
    """The index of the last sample before the edge at `at` with a finite value on the side
    of the threshold that `phase` is on: where the series' state is known without its history
    (the module docstring). None when there is none."""
    above = phase is SeriesPhase.FIRING
    found = [
        i
        for i, (t, raw) in enumerate(points)
        if t < at and not math.isnan(float(raw)) and (float(raw) > definition["threshold"]) == above
    ]
    return found[-1] if found else None


def fold(
    definition: Check.Definition,
    points: Sequence[Point],
    at: int,
    phase: SeriesPhase,
    *,
    whole: bool,
) -> list[Column]:
    """The check of a recorded definition folded over the points (the chart's
    [t, value]) around its edge at data time `at`, from a state in `phase` with
    no window: a column per sample, as `Check.apply` and the docs' engine make
    them. `phase` is the one the edge left: OK before an opening, FIRING before
    a resolving. `whole`: the first point is the first that the check judged of the series.
    Empty when no point's state is known. A value is a number, or "NaN", "+Inf" or "-Inf",
    which `float` reads."""

    def _machine() -> Check:
        """The check that the definition describes."""

        def _debounce(
            described: Check.DurationObject | Check.SamplesObject | None,
        ) -> Debounce | None:
            if described is None:
                return None
            if "ms" in described:
                return Duration(described["ms"])
            return Samples(described["samples"])

        return Check(
            definition["name"],
            definition["matcher"],
            definition["threshold"],
            _debounce(definition["debounce"]),
            _debounce(definition["resolve_debounce"]),
            definition["max_gap"],
        )

    def _column(
        before: SeriesState.Variant, state: SeriesState.Variant, t: int, raw: Number
    ) -> Column:
        """One sample's column: the state after it and the decision it made, sent or not."""
        value = float(raw)
        was, now = before.firing, state.firing
        return {
            "t": t,
            "value": raw if isinstance(raw, str) else repr(value),
            "above": value > check.threshold,
            "count": (
                str(state.window.count)
                if isinstance(state, SeriesState.Pending | SeriesState.Resolving)
                else "."
            ),
            "phase": PHASES[state.phase],
            "notify": "●" if now and not was else "○" if was and not now else ".",
        }

    first = known_from(definition, points, at, phase)
    if first is None:
        # Only before an opening: a resolving has the opening's own sample before it.
        if not whole:
            return []
        first = 0
    check = _machine()
    # FIRING is entered by a sample, so its state names one: the fold's first
    # point stands in. Its value is never read: the gap rule measures only a
    # running window, and out of OK or FIRING a sample opens a new one.
    state: SeriesState.Variant = (
        SeriesState.OK() if phase is SeriesPhase.OK else SeriesState.Firing(points[first][0])
    )
    out: list[Column] = []
    for t, raw in points[first:]:
        value = float(raw)
        before = state
        if not math.isnan(value):
            state = check.evaluate(state, Sample(t, value))
        out.append(_column(before, state, t, raw))
    return out
