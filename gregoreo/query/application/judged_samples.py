"""Which samples an alert's check has judged: the one place that says it, for every picture of
what the check did (marbles.py).

A diagram folds samples again, by the definition that the alert opened under. A sample which that
definition never judged would be shown with a count and a phase that nobody had. The log holds
such samples, and the chart rightly shows them. What the check judged of the series drawn is:

- **from the alert's definition on**: a check begins at its definition (docs/adr/0089);
- **until the first fact that ended its judging**: another definition of the check, its removal,
  or the fact it raised on. A quarantine names that one (`failed_lsn`) and is written later:
  nothing between the two was judged either. But a check may raise on a fact when a later start
  replays it, and not have raised on it live. So the judging never ends before a decision that the
  alert has: it proves that its sample was judged, and so were those of its series before it. What
  came after that decision nothing proves, and it is left out;
- **of the series' own life**: one dropped and written again is another series, whose clock may be
  behind the first one's (docs/adr/0030). The life is the one that opened the alert. A
  decision by another life is another series' (`JudgedSamples.lsns`).

Before and after are told by the log's order, not by time: a sample has its sender's clock and
these facts the store's. So each of the two ends is a read of one segment (`last_sample`), kept
for the next page. Options were a rule for each case where a diagram drew too much (the cases are
many, and one is met only after it misled somebody) or this.

The cost: the evidence is as of the audit's last poll and the samples as of the log's, which may
be a moment ahead. So a page may show a sample that a definition not read yet judged, and a page of
a closed alert keeps it until it is loaded again. Accepted: a sample does not say how far the
audit was read, so there is nothing to bound it by.
"""

import math
import sys
from typing import NamedTuple, Protocol

from gregoreo.facts.domain.checks.phases import SeriesPhase
from gregoreo.query.application.chart import (
    DEFAULT_SPAN_MS,
    ChartAnswer,
    LogMoved,
    LogRefused,
    Point,
    Selector,
    SeriesLog,
    chart_series,
    episode_chart,
)
from gregoreo.query.application.evidence import CheckAnswer, EvidenceAnswer, judged_by
from gregoreo.query.application.marble_fold import known_from


class PlacingLog(SeriesLog, Protocol):
    """A series log that also tells what is where by the log's order: the time of the last
    sample before a fact, and the LSNs that a series lived at."""

    def last_sample(
        self,
        selector: Selector,
        lsn: int,
        since: int | None = None,
        *,
        as_of: int | None = None,
    ) -> int | None: ...

    def life(self, selector: Selector, as_of: int) -> range: ...


class JudgedSamples(NamedTuple):
    """Samples of the series drawn, [t, value], that the alert's definition judged."""

    points: list[Point]
    """Those of the chart and before it. When there is none, later ones, if any is retained: they
    decide no diagram, and the page says that they are not in its chart (alert_page.py)."""
    whole: bool
    """Whether the first is known to be the first it judged. Else a wait may have begun before."""
    lsns: range
    """Where the life of the series lies in the log. A decision at another LSN is by none of
    these samples, even with the same labels and time. Not cut to where the check judged: in one
    life no two samples have the same time, so `points` alone leave the other decisions out."""


_NONE = JudgedSamples([], whole=False, lsns=range(0))


def judged_samples(
    log: PlacingLog, evidence: EvidenceAnswer, check: CheckAnswer, chart: ChartAnswer
) -> JudgedSamples:
    """Those in the chart's window, and before it as far back as the wait of the opening
    began, where the log still has that. `check`: the check's answer as of the same moment,
    whose facts say what ended the judging, also after the alert closed. None when the log
    can't say: a diagram of samples that may not belong there could be wrong."""
    entry, definition = evidence["definition"], judged_by(evidence)
    if entry is None or definition is None:
        return _NONE  # and nothing to fold them by
    begun = entry["lsn"]
    ends = [
        row["failed_lsn"] if row["kind"] == "check_quarantined" else row["lsn"]
        for row in check["facts"]
        if row["kind"] in ("check_defined", "check_removed", "check_quarantined")
        and row["lsn"] > begun
    ]
    ended = min(ends, default=None)
    selector, opening = chart_series(evidence)
    last: int | None = None
    try:
        before = log.last_sample(selector, begun, as_of=opening)
        lsns = log.life(selector, opening)
        if ended is not None and ended > begun:
            # Not past the drop of the series: a later segment knows nothing of it, and would
            # say that it had no sample.
            last = log.last_sample(selector, min(ended, lsns.stop), as_of=opening)
    except LogMoved, LogRefused:
        return _NONE
    until: float = math.inf
    if ended is not None:
        # The alert's own decisions, each of which proves that what came before it was judged.
        # A closing by another series, whose clock may be ahead, needs no exception: this one
        # fell before it, and the diagram ends there, as no decision was recorded at the fall.
        proved = [
            decision["at"]
            for decision in (evidence["opened"], evidence["closed"])
            if decision is not None and decision["clock"] == "data"
        ]
        until = max([-1 if last is None else last, *proved])
    first = 0 if before is None else before + 1

    def _within(found: ChartAnswer) -> list[Point]:
        return [point for point in found["points"] if first <= point[0] <= until]

    # Back from the chart until the beginning of the wait is there: the last sample at or below
    # the threshold, or else the first that the check judged. The first window reaches as far back
    # as the chart does before the opening, and each next one twice as far. So a wait costs about
    # twice its own length, however long the series was above the threshold before it. The dear
    # case is a series above it ever since the definition: all of that is read, each sample once,
    # as only the first sample judged tells where such a wait began. Its last windows are empty,
    # about 23 of them from today's time to 0 when 5 minutes is the first. Options were one
    # more window alone (a series scraped each 11 minutes never had a diagram), windows of one
    # length (900 reads for three days in steps of 5 minutes) or all that is older at once (the
    # whole history for a wait that began just before the window).
    opened = evidence["opened"]["at"]
    points = _within(chart)
    start = chart["start"]
    span = opened - start
    whole = False
    while known_from(definition, points, opened, SeriesPhase.OK) is None:
        since = max(first, start - span)
        older = episode_chart(log, evidence, None, (since, start), places={})
        points = _within(older) + points
        if older["note"] is not None or older["beyond_retention"]:
            break  # some of it could not be read, or is deleted
        if since == first:
            whole = True
            break
        start, span = since, 2 * span
    # Retention deletes the oldest first, so with none left up to the chart's end there may be
    # later ones. Only whether there is one matters, so the windows double here too: a series that
    # is still written has one soon after what was deleted, and is not read to its end. One
    # with nothing left costs about 45 empty windows, and the first visit reads whole every
    # closed `.seg` the windows reach: it grows with the log that is not compacted yet. Later
    # ones find them in the cache, if they fit it. The option was a sentence that is true
    # either way, which would not tell what retention took.
    start, span, note = chart["end"], DEFAULT_SPAN_MS, None
    while not points and note is None and start <= min(until, sys.maxsize):
        later = episode_chart(log, evidence, None, (start, start + span), places={})
        points, note = _within(later), later["note"]
        start, span = start + span, 2 * span
    return JudgedSamples(points, whole, lsns)
