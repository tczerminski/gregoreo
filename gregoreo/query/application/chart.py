"""An alert's chart: the samples of the series its facts name, over a window its
facts place, read read-only beside the `ingest` that writes the log.

Three steps, each a function here, so `query`, `explain` and later the MCP
server draw the same chart:

- `chart_window(evidence, newest_ms)`: where the chart starts and ends, from
  the evidence (evidence.py's shape), the newest data time the log
  holds, and the places of the facts in wall time (placing.py).
- `chart_series(evidence)`: which series, named by the episode's facts,
  never free-form: the labels of a decision's inputs, else the series a
  drop's closing names, else the check's matcher within the group (a
  `Selector`), else none.
- `series_window(log, series, start, end)`: that series' samples, read by
  the rule below, as a JSON-ready answer.

`episode_chart` does the three. An answer:

    {
      "series": {
        "__name__": "temp",
        "host": "a"
      },
      "start": -298000,
      "end": 304000,
      "points": [
        [1000, 0.5],
        [2000, 0.95],
        [3000, 0.97],
        [4000, 0.1]
      ],
      "beyond_retention": false,
      "note": null
    }

(the points, each `[timestamp, value]`, shown one per line). `series` is
the series charted, null when the facts name none or a group's selection
is not one series; `points` time-ordered, a value a JSON number
or, for NaN and the infinities, "NaN", "+Inf", "-Inf" (facts.py's rule);
`beyond_retention` true when the window starts where this series' samples
were deleted by retention; `note` says why the points are empty or partial,
null when nothing needs saying. Every key is always there.

The read beside a writer. `ingest` keeps appending, rolling, compacting and
deleting segments by retention while a chart reads. The rule is
`gregoreo verify`'s (gregoreo/verify/__init__.py, `verify_log`), over a local read
(the hot tail, every older segment checked by name, form and size, read
only if the window reaches it):

- A pass that fails with a file gone (`LogMoved`) or a refusal
  (`LogRefused`) is read again when the log, as a local start reads it now
  (`SeriesLog.layout`), differs from what it was before the pass, a file
  went while it was read, or the pass missed a file and the log as it is
  now is whole: the writer moved it. On a log that stood still, a refusal
  is damage: a `note` naming it.
- A pass that succeeds, but some file it opened is gone at its end (a file
  opened stays readable, so what was read is whole): accepted when the
  log as it is now explains it (`went`): the segment lies below every one
  retained now (a RetentionForced), or the pass read its `.seg` and it is
  compacted now (a SegmentCompacted). Otherwise a `note`: no fact says why
  it went (an operator's `rm`).
- After RETRIES passes the log moved under, a `note` saying so, with the
  last pass's refusal.

Never an exception for anything the log does: a chart is a display, and a
reader beside a busy `ingest` meets all of these. Options were raising as
`verify` does (the page's handler would turn each into a 500, for a log
that is fine) or answering with what is known and saying why (this).

Why the log is a protocol here and not a LogReader: the application layer
imports nothing from infrastructure. The adapter (infrastructure/
series_log.py, `LogSeries`) does each pass over a LogReader and
translates its errors into the two below; the rule that judges them is
one copy, which `verify_log` shares (`Layout`, `went`, in
gregoreo/facts/domain/layout.py).

Two logs implement it: `LogSeries`, a fresh local start per pass (the
oracle), and `SeriesCache` (query/application/series_cache.py), the log kept in
memory and followed by `query`, whose passes answer as the oracle's do.
`episode_chart` and `series_window` take either.
"""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Protocol, TypedDict

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.layout import Layout, went
from gregoreo.facts.domain.status_json import number
from gregoreo.query.application.definitions import (
    ParsedDefinition,
    interpreted,
    why_not_interpreted,
)
from gregoreo.query.application.evidence import EvidenceAnswer
from gregoreo.query.application.facts import LabelsObject, Number, labels_object

DEFAULT_SPAN_MS = 5 * 60 * 1000
"""How far a chart reaches before an opening whose debounce has no span in
time, and past a closing: 5 minutes, enough to see the series cross."""

RETRIES = 3
"""Passes before a read the log keeps moving under is answered with a note,
as `verify_log`'s default."""


type Point = tuple[int, Number]
"""A sample on a chart, `[timestamp, value]` in JSON. A tuple in Python: the
type checker then knows the timestamp is an int and the value a `Number`,
which a list of either could not say; json.dumps writes it as the list."""


class ChartAnswer(TypedDict):
    """A chart: the module docstring's answer, every key always there
    (facts.py says why an answer part is a TypedDict)."""

    series: LabelsObject | None
    start: int
    end: int
    points: list[Point]
    beyond_retention: bool
    note: str | None


class SeriesAnswer(ChartAnswer):
    """`GET /api/series`: a chart with the `lsn` of the evidence that placed it
    (LiveShard.series), `lsn` first."""

    lsn: int


class LogMoved(Exception):
    """A file the read listed was gone when it was opened: the log moved under it."""


class LogRefused(Exception):
    """The log refused the read: damage, a log not created yet, a disk error."""


class LogInDoubt(LogRefused):
    """The last poll of the log stopped short on a failure not believed yet, so
    a selection that finds nothing may be wrong: its text is the whole note,
    shown as it is.

    Why a refusal of its own: "the log refused the read" is what a chart says
    once the log is refused for good, and a doubt is not that: the next poll
    may read past it. Options were a prefix shared with every refusal (a
    chart that says "refused" and "unreadable" for one failed read, which
    the next poll may clear) or this, a subclass `series_window` renders
    without the prefix. A subclass, not a new exception: every reader that
    handles a refusal (the retry rule, single flight) handles a doubt the
    same way, with no change.
    """


@dataclass(frozen=True)
class Selector:
    """Which series a chart is of: exactly `labels` (a fact names them), or, with
    `group`, every series a check would put in that group: `labels` is then
    the check's matcher, a subset of the series' labels, and the group's
    labels are equal, a label the series lacks reading as "" (Check.group).

    Why a check's selection and not equality with matcher plus group: a
    check matches by subset (Check.observes), so the series a
    definition-opened alert is about usually carries labels neither names (job,
    instance). Options were exact labels (a "no series" note for a series
    that exists) or this, the check's own rule.
    """

    labels: Labels
    group: Labels | None = None

    def selects(self, labels: Labels) -> bool:
        if self.group is None:
            return labels == self.labels
        values = dict(labels.pairs)
        return set(self.labels.pairs) <= set(labels.pairs) and all(
            values.get(name, "") == value for name, value in self.group.pairs
        )


@dataclass(frozen=True)
class SeriesPass:
    """One read of a series, whole.

    `matches`: the labels of every series the selector selected (one: it is
    read; none or several: no points). `points`: the one's samples in the
    window, (timestamp, value), time-ordered. `lost_up_to`: the newest
    sample time of it that retention deleted (None: none was). `gone`: the
    segments the pass opened whose file went by its end, start to whether
    it read the segment's `.col`. `note`: why the points may be short though
    the series was read (the log could not be read on the last poll).
    """

    matches: tuple[Labels, ...]
    points: tuple[tuple[int, float], ...]
    lost_up_to: int | None
    gone: Mapping[int, bool]
    note: str | None = None


class SeriesLog(Protocol):
    """Segments and series, read: what `series_window` reads through."""

    def layout(self) -> Layout:
        """The log as a local start reads it now; LogMoved if a file went while
        it read, LogRefused if it refuses the log."""
        ...

    def read(self, selector: Selector, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        """One pass: the series `selector` selects at `as_of_lsn`
        (`series_selected`), and, when there is one, its samples with
        start <= timestamp < end; LogMoved or LogRefused."""
        ...


def series_selected(
    definitions: Iterable[tuple[int, int, Labels]],
    drops: Iterable[tuple[int, Iterable[int]]],
    selector: Selector,
    as_of_lsn: int | None,
) -> list[tuple[int, Labels]]:
    """The series `selector` selects at `as_of_lsn`, (series ID, labels), by ID:
    those defined at or before it (LSN, ID, labels in `definitions`) and not
    dropped at or before it (LSN, IDs in `drops`); with None, those alive now.
    Exact labels that select no live series name their last life before
    the LSN, dropped or not: its samples are still in the segments.

    Why at an LSN: a series dropped and written again is a new series, with
    a new ID (docs/adr/0030), and the same labels. An episode of the first
    life names its labels at its own LSNs, so its chart must show the first
    series, not the one that came after. The facts name labels, never IDs
    (an ID means nothing once the catalog is compacted, docs/adr/0031), so
    the LSN is what tells the two apart. Options were the newest series
    with those labels (an old episode's chart would show the next life's
    samples, or none) or this.
    """
    known = [
        (lsn, series_id, labels)
        for lsn, series_id, labels in definitions
        if selector.selects(labels) and (as_of_lsn is None or lsn <= as_of_lsn)
    ]
    dropped = {
        series_id
        for lsn, ids in drops
        if as_of_lsn is None or lsn <= as_of_lsn
        for series_id in ids
    }
    alive = sorted({(i, labels) for _, i, labels in known if i not in dropped})
    if alive or selector.group is not None or not known:
        return alive
    _, series_id, labels = max(known)
    return [(series_id, labels)]


# A layout read that met a file listed and then gone: a deletion in progress,
# never equal to any layout.
_MOVING = object()
# No layout read yet: the first failure has nothing to be compared with.
_UNREAD = object()


def series_window(
    log: SeriesLog,
    series: Labels | Selector,
    start: int,
    end: int,
    *,
    as_of_lsn: int | None = None,
) -> ChartAnswer:
    """The samples of the series `series` names (exact labels, or a `Selector`),
    at `as_of_lsn` (`series_selected`), with start <= timestamp < end, read
    by the module's rule; never raises for what the log does. See the module
    docstring for the answer.

    Why the layout is read only after a pass fails or a file went, not before
    every pass as `verify_log` does: a chart is read often, and a layout is
    a local start (the hot tail read whole); before every pass it doubles
    the cost of every chart for the rare pass that fails. The price: a
    first failure has nothing to compare with, so it is always read again,
    once, against the log as it is then; damage is named on the second
    pass instead of the first. Options were verify's order (two local reads
    per chart) or this (one, and three per failure).
    """

    def _layout_now() -> Layout | object | None:
        try:
            return log.layout()
        except LogMoved:
            return _MOVING
        except LogRefused:
            return None

    # `found` and `note` passed: they vary per answer, and the loop rebinds
    # `found`; the selector, window and LSN are read from series_window's scope.
    def _answer(*, found: SeriesPass | None = None, note: str | None = None) -> ChartAnswer:
        """The answer's one shape: every key, always. `series` is the series charted:
        the one a selector selected, else exact labels as asked, else null. A
        chart of no selector at all is `episode_chart`'s own (no read)."""

        def _unselected(count: int) -> str:
            """Why a selection charts nothing: no series, or several in one group."""
            named = json.dumps(labels_object(selector.labels))
            if selector.group is not None and count:
                group = json.dumps(labels_object(selector.group))
                return (
                    f"the group {group} has {count} series of the check's matcher {named}, "
                    "and no fact says which one decided"
                )
            at = "" if as_of_lsn is None else f" is defined at LSN {as_of_lsn}"
            if selector.group is None:
                return f"no series {named}{at} in the retained log"
            group = json.dumps(labels_object(selector.group))
            return (
                f"no series of the check's matcher {named} in the group {group}{at}"
                " in the retained log"
            )

        points: list[Point] = []
        beyond = False
        series: LabelsObject | None = None
        if selector.group is None:
            series = labels_object(selector.labels)
        if found is not None:
            if len(found.matches) == 1:
                series = labels_object(found.matches[0])
                points = [(t, number(value)) for t, value in found.points]
                beyond = found.lost_up_to is not None and start <= found.lost_up_to
                note = found.note
            else:
                note = _unselected(len(found.matches))
        return {
            "series": series,
            "start": start,
            "end": end,
            "points": points,
            "beyond_retention": beyond,
            "note": note,
        }

    selector = series if isinstance(series, Selector) else Selector(series)
    before: Layout | object | None = _UNREAD
    failure: Exception | None = None
    for _ in range(RETRIES):
        try:
            found = log.read(selector, as_of_lsn, start, end)
        except (LogMoved, LogRefused) as error:
            failure = error
            after = _layout_now()
            missed = isinstance(error, LogMoved)
            # Read again, as verify does, when: there was no layout before this
            # pass; a file went while the layout was read; or the layout
            # accepts the log and it changed, or the pass missed a file the
            # writer deleted by its own rules (an aborted `.col`, a stale
            # catalog generation). A layout that refuses is no evidence: the
            # pass's refusal stands.
            if (
                before is _UNREAD
                or after is _MOVING
                or (after is not None and (after != before or missed))
            ):
                before = after
                continue
            note = (
                str(error)
                if isinstance(error, LogInDoubt)
                else f"the log refused the read: {error}"
            )
            return _answer(note=note)
        if not found.gone:
            return _answer(found=found)
        after = _layout_now()
        first = min(found.gone)
        if after is _MOVING:
            # A deletion in progress as the log was read again: no answer yet.
            failure = LogMoved(f"segment {first}: read, then gone while the log moved")
            before = after
            continue
        if isinstance(after, Layout) and went(found.gone, after):
            return _answer(found=found)
        note = f"segment {first}: read, then gone, and no fact says it went"
        return _answer(note=note)
    note = f"the log changed under the read {RETRIES} times; ask again (the last pass: {failure})"
    return _answer(note=note)


# The window and the series, from the evidence.


def chart_window(
    evidence: EvidenceAnswer, newest_ms: int | None, places: Mapping[int, int] = {}
) -> tuple[int, int]:
    """[start, end) of an episode's chart, ms, in data time.

    Start: the opening's time, or the earliest input's when older (the
    samples that decided, which a slow scrape under `Samples(n)` places
    before any fixed lead), less its debounce's span, which is the time
    the series had to stay over the threshold before it opened; 5 minutes
    (DEFAULT_SPAN_MS) when there is none in time. A `Duration(ms)` is one; a
    `Samples(n)` is not (n samples are n scrape intervals, which no fact
    records), nor is no debounce, nor a definition not recorded or not interpreted. Options for
    `Samples(n)` were estimating the interval from the series' samples (a
    read before the window is known, and a guess from samples is a claim no
    fact backs) or the default (this).

    End: an axis in data time never takes its end from the wall clock.
    Times come in two clocks: `"data"`, sample time, what a chart's axis
    is, and `"wall"`, the writer's clock, which a definition, a removal, a
    drop's closing and a delivery carry. Data time can lie far from
    wall time (a backfill, a producer's skewed clock): a chart of
    year-old data ending at today's wall clock draws every sample in its
    first pixel. So:

    - an open episode ends at `newest_ms`, the newest sample time the log
      holds (the shard's data-time "now"; `SeriesCache.newest`), and no
      earlier than 5 minutes past the newest data time its facts reach;
    - one closed by a sample, 5 minutes past that sample's time;
    - one closed in wall time (a definition, a drop, a removal), 5 minutes past
      the newest data time its facts reach or are placed at (`places`:
      placing.py, `sample_places`), so the closing is on the chart, where the
      strip under it has it.

    Options for an open episode's end were the wall clock (the squeeze
    above), the series' own newest sample (a read of the series before the
    window is known, and a series that went quiet would end the chart where
    the alert is still open), or the log's newest sample (this: one number
    the cache keeps as it folds). The cost of the last rule: once retention
    deleted the group's last samples the chart ends at the facts again.

    `newest_ms` None (a log that holds no sample yet): the facts alone.
    """
    opened = evidence["opened"]
    # An opening is a firing, decided by a sample or announced by a definition,
    # both in data time: a drop only ever closes.
    data_times = [opened["at"]]
    inputs: list[int] = []
    for row in evidence["facts"]:
        # A row in data time has a time (facts.py); `at` is typed for all rows.
        if row["clock"] == "data" and row["at"] is not None:
            data_times.append(row["at"])
        if row["kind"] == "transition":
            inputs += [sample["timestamp"] for sample in row["inputs"]]
    data_times += [*inputs, *places.values()]
    # Back to the earliest input when it is older than the opening: the
    # samples that decided are the chart's reason to exist (a slow scrape
    # under Samples(n) reaches further back than any fixed lead).
    start = min([opened["at"], *inputs]) - _lead(evidence)
    newest = max(data_times) + DEFAULT_SPAN_MS
    closed = evidence["closed"]
    if closed is None:
        # +1: the window is half-open, and the newest sample is drawn.
        return start, newest if newest_ms is None else max(newest, newest_ms + 1)
    # A closing in data time has a time (a sample's); `at` is typed for all.
    if closed["clock"] == "data" and closed["at"] is not None:
        return start, closed["at"] + DEFAULT_SPAN_MS
    return start, newest


def _stored(evidence: EvidenceAnswer) -> ParsedDefinition | None:
    """The definition of the identity that opened the episode, None if not recorded."""
    entry = evidence["definitions"].get(evidence["opened"]["identity"])
    return None if entry is None else entry["definition"]


def _lead(evidence: EvidenceAnswer) -> int:
    definition = interpreted(_stored(evidence))
    debounce = None if definition is None else definition.get("debounce")
    if isinstance(debounce, dict) and isinstance(ms := debounce.get("ms"), int):
        return ms
    return DEFAULT_SPAN_MS


def chart_series(evidence: EvidenceAnswer) -> tuple[Selector, int] | None:
    """The series an episode's chart shows, and the LSN to select it at; None if
    its facts name none.

    In order, a series a fact names before any selection:

    1. the first decision with inputs (the opening's when a sample decided
       it): its first input's labels, at that decision's LSN;
    2. a drop's closing: the series it dropped (`drop.series`), at the
       closing's LSN, the drop's own: that series was alive until it, and
       exact labels dropped at the LSN name the life just dropped
       (`series_selected`). Not at the opening's: transitions are per
       group, so a series that joined an alert already firing wrote none,
       and may be defined after the opening (at the opening its labels name
       nothing, or an older life of them). Options were the opening's LSN
       (what this did: a "no series" note, or another life's samples) or
       this;
    3. when the opening identity's definition is recorded and interpreted
       (definitions.py): its matcher
       within the group (`Selector`, a check's own selection), at the
       opening's LSN. One series selected is charted; none or several
       answer with a note, never a guess.

    A definition-opened episode has no inputs until a sample decides again.
    Never free-form: a series is what a fact says decided, or what the
    check's own definition selects for that group. The first input only: a
    decision has one today; an aggregate's chart per input comes with
    aggregates. Options were taking the labels the page asks for (any
    series could be shown as an alert's) or this.
    """
    opening = evidence["opened"]["lsn"]
    for row in evidence["facts"]:
        if row["kind"] == "transition" and row["inputs"]:
            return Selector(Labels.of(row["inputs"][0]["labels"])), row["lsn"]
    for row in evidence["facts"]:
        if row["kind"] == "transition" and (drop := row.get("drop")) is not None:
            return Selector(Labels.of(drop["series"])), row["lsn"]
    definition = interpreted(_stored(evidence))
    matcher = None if definition is None else definition.get("matcher")
    if not isinstance(matcher, Mapping):
        return None
    return Selector(Labels.of(matcher), Labels.of(evidence["group"])), opening


def lead_window(evidence: EvidenceAnswer, chart: ChartAnswer) -> tuple[int, int]:
    """[start, end) of the samples just before a chart's window, as far back
    again as its lead: where a marble diagram's wait may begin.

    Why: the chart reaches back one debounce's span before the opening, so a
    `Duration` debounce's window starts one sample into the wait, and the
    diagram must start at the sample before it (marble_fold.py, `_start`).
    Options were widening the chart's own window (its answer, an API, would
    change for the diagram's sake) or reading this one more window for the
    page (this): one more read of the same size, and a diagram whose wait
    began earlier still is not drawn (marbles.py, the honesty guard)."""
    return chart["start"] - _lead(evidence), chart["start"]


def episode_chart(
    log: SeriesLog,
    evidence: EvidenceAnswer,
    newest_ms: int | None,
    window: tuple[int, int] | None = None,
    places: Mapping[int, int] = {},
) -> ChartAnswer:
    """The chart of the episode `evidence` explains: its window (`newest_ms` the
    newest sample time the log holds, and `places`: `chart_window`; or `window`), its
    series' points in it; with `series` null and a note when its facts name
    none."""
    start, end = window or chart_window(evidence, newest_ms, places)
    named = chart_series(evidence)
    if named is None:
        stored = _stored(evidence)
        why = None if stored is None else why_not_interpreted(stored)
        note = (
            "the episode's facts name no series: no decision has inputs, "
            f"and {why or "no definition records the check's matcher"}"
        )
        return {
            "series": None,
            "start": start,
            "end": end,
            "points": [],
            "beyond_retention": False,
            "note": note,
        }
    selector, lsn = named
    return series_window(log, selector, start, end, as_of_lsn=lsn)
