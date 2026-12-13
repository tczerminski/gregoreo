"""An alert's chart: the samples of the series its facts name, over a window its
facts place, read read-only beside the `ingest` that writes the log.

Three steps, each a function here, so `query`, `explain` and later the MCP
server draw the same chart:

- `chart_window(evidence, now_ms)`: where the chart starts and ends, from
  the evidence alone (evidence.py's shape).
- `chart_series(evidence)`: which series, named by the episode's facts,
  never free-form: the labels of a decision's inputs, else the check's
  matcher and the group, else none.
- `series_window(log, labels, start, end)`: that series' samples, read by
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
null when the facts name none; `points` time-ordered, a value a JSON number
or, for NaN and the infinities, "NaN", "+Inf", "-Inf" (facts.py's rule);
`beyond_retention` true when the window starts where this series' samples
were deleted by retention; `note` says why the points are empty or partial,
null when nothing needs saying. Every key is always there.

The read beside a writer. `ingest` keeps appending, rolling, compacting and
deleting segments by retention while a chart reads. The rule is
`gregoreo verify`'s (gregoreo/__init__.py, `verify_log`), over a local read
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

Why the log is a protocol here and not a TenantLog: the application layer
imports nothing from infrastructure. The adapter (infrastructure/
series_log.py, `LogSeries`) does each pass over a read-only TenantLog and
translates its errors into the two below; the rule that judges them is
here, one copy, which `verify_log` shares (`Layout`, `went`).
"""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Protocol

from gregoreo.application.facts import Json, labels_object
from gregoreo.application.status_json import number
from gregoreo.domain.labels import Labels

DEFAULT_SPAN_MS = 5 * 60 * 1000
"""How far a chart reaches before an opening whose debounce has no span in
time, and past a closing: 5 minutes, enough to see the series cross."""

RETRIES = 3
"""Passes before a read the log keeps moving under is answered with a note,
as `verify_log`'s default."""


@dataclass(frozen=True)
class Layout:
    """The log as a local start reads it now: its manifest, each closed segment
    retained as (start, compacted), oldest first, and where the active
    segment starts (what "below every retained segment" is measured
    against; a roll changes both, by the entry it adds)."""

    entries: tuple[tuple[int, bool], ...]
    active: int


class LogMoved(Exception):
    """A file the read listed was gone when it was opened: the log moved under it."""


class LogRefused(Exception):
    """The log refused the read: damage, a log not created yet, a disk error."""


@dataclass(frozen=True)
class SeriesPass:
    """One read of a series, whole.

    `series_id`: the series the labels named (None: no such series, and then
    no points). `points`: its samples in the window, (timestamp, value),
    time-ordered. `lost_up_to`: the newest sample time of it that retention
    deleted (None: none was). `gone`: the segments the pass opened whose
    file went by its end, start to whether it read the segment's `.col`.
    """

    series_id: int | None
    points: tuple[tuple[int, float], ...]
    lost_up_to: int | None
    gone: Mapping[int, bool]


class SeriesLog(Protocol):
    """Segments and series, read: what `series_window` reads through."""

    def layout(self) -> Layout:
        """The log as a local start reads it now; LogMoved if a file went while
        it read, LogRefused if it refuses the log."""
        ...

    def read(self, labels: Labels, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        """One pass: the series `labels` name at `as_of_lsn` (`series_named`),
        its samples with start <= timestamp < end; LogMoved or LogRefused."""
        ...


def went(gone: Mapping[int, bool], layout: Layout) -> bool:
    """Whether the log as it is now (`layout`) explains every segment a pass
    read and then found gone (start to whether it read the `.col`): it lies
    below every segment retained now (retention deletes the oldest, by a
    RetentionForced), or the pass read its `.seg` and it is listed compacted
    now (a SegmentCompacted, then the retire).

    Below, not merely unlisted: the active segment is in no manifest, and
    one removed by hand leaves a log that ends before it, whose manifest
    doesn't list it either. Options were "not listed" (such a loss would
    pass as retention) or this. `verify_log` holds its passes to it too.
    """
    listed = dict(layout.entries)
    oldest = min([*listed, layout.active])
    return all(
        start < oldest or (listed.get(start, False) and not read_col)
        for start, read_col in gone.items()
    )


def series_named(
    definitions: Iterable[tuple[int, int, Labels]], labels: Labels, as_of_lsn: int | None
) -> int | None:
    """The series `labels` named at `as_of_lsn`: of the definitions (LSN, series
    ID, labels) with these labels at or before it, the latest; the latest of
    all with None; None when there is none.

    Why at an LSN: a series dropped and written again is a new series, with
    a new ID (docs/adr/0030), and the same labels. An episode of the first
    life names its labels at its own LSNs, so its chart must show the first
    series, not the one that came after. The facts name labels, never IDs
    (an ID means nothing once the catalog is compacted, docs/adr/0031), so
    the LSN is what tells the two apart. Options were the newest series
    with those labels (an old episode's chart would show the next life's
    samples, or none) or this.
    """
    found = [
        (lsn, series_id)
        for lsn, series_id, defined in definitions
        if defined == labels and (as_of_lsn is None or lsn <= as_of_lsn)
    ]
    return max(found)[1] if found else None


# A layout read that met a file listed and then gone: a deletion in progress,
# never equal to any layout.
_MOVING = object()
# No layout read yet: the first failure has nothing to be compared with.
_UNREAD = object()


def _layout_now(log: SeriesLog) -> Layout | object | None:
    try:
        return log.layout()
    except LogMoved:
        return _MOVING
    except LogRefused:
        return None


def series_window(
    log: SeriesLog, labels: Labels, start: int, end: int, *, as_of_lsn: int | None = None
) -> Json:
    """The samples of the series `labels` name (at `as_of_lsn`, `series_named`)
    with start <= timestamp < end, read by the module's rule; never raises
    for what the log does. See the module docstring for the answer.

    Why the layout is read only after a pass fails or a file went, not before
    every pass as `verify_log` does: a chart is read often, and a layout is
    a local start (the hot tail read whole); before every pass it doubles
    the cost of every chart for the rare pass that fails. The price: a
    first failure has nothing to compare with, so it is always read again,
    once, against the log as it is then; damage is named on the second
    pass instead of the first. Options were verify's order (two local reads
    per chart) or this (one, and three per failure).
    """
    before: Layout | object | None = _UNREAD
    failure: Exception | None = None
    for _ in range(RETRIES):
        try:
            found = log.read(labels, as_of_lsn, start, end)
        except (LogMoved, LogRefused) as error:
            failure = error
            after = _layout_now(log)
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
            return _answer(labels, start, end, note=f"the log refused the read: {error}")
        if not found.gone:
            return _answer(labels, start, end, found=found, as_of_lsn=as_of_lsn)
        after = _layout_now(log)
        first = min(found.gone)
        if after is _MOVING:
            # A deletion in progress as the log was read again: no answer yet.
            failure = LogMoved(f"segment {first}: read, then gone while the log moved")
            before = after
            continue
        if isinstance(after, Layout) and went(found.gone, after):
            return _answer(labels, start, end, found=found, as_of_lsn=as_of_lsn)
        note = f"segment {first}: read, then gone, and no fact says it went"
        return _answer(labels, start, end, note=note)
    note = f"the log changed under the read {RETRIES} times; ask again (the last pass: {failure})"
    return _answer(labels, start, end, note=note)


def _answer(
    labels: Labels | None,
    start: int,
    end: int,
    *,
    found: SeriesPass | None = None,
    as_of_lsn: int | None = None,
    note: str | None = None,
) -> Json:
    """The answer's one shape: every key, always."""
    points: list[list[object]] = []
    beyond = False
    if found is not None:
        points = [[t, number(value)] for t, value in found.points]
        beyond = found.lost_up_to is not None and start <= found.lost_up_to
        if found.series_id is None:
            assert labels is not None
            named = json.dumps(labels_object(labels))
            at = "" if as_of_lsn is None else f" is defined at LSN {as_of_lsn}"
            note = f"no series {named}{at} in the retained log"
    return {
        "series": None if labels is None else labels_object(labels),
        "start": start,
        "end": end,
        "points": points,
        "beyond_retention": beyond,
        "note": note,
    }


# The window and the series, from the evidence.


def chart_window(evidence: Json, now_ms: int) -> tuple[int, int]:
    """[start, end) of an episode's chart, ms, in data time.

    Start: the opening's time less its debounce's span, which is the time
    the series had to stay over the threshold before it opened; 5 minutes
    (DEFAULT_SPAN_MS) when there is none in time. A `Duration(ms)` is one; a
    `Samples(n)` is not (n samples are n scrape intervals, which no fact
    records), nor is no debounce, nor a definition not recorded. Options for
    `Samples(n)` were estimating the interval from the series' samples (a
    read before the window is known, and a guess from samples is a claim no
    fact backs) or the default (this).

    End: 5 minutes past the closing when it is in data time. Times in two
    clocks: `"data"`, sample time, what a chart's axis is, and `"wall"`, the
    writer's clock, which a drop's closing and `now` are (a removal has
    none; its config, at its LSN, has the wall time). Data time can lie far
    from wall time (a backfill, a producer's skewed clock), so a wall time
    is used only as an upper bound, never as the start, and never below the
    newest data time the facts reach: the end is the later of the two, plus
    5 minutes past a closing. Past it the series has no samples anyway (a
    dropped series' ID ends at its drop), so a late end costs empty space,
    where an early one would hide samples. Options were the wall time as
    is (a chart cut where the data runs ahead of the writer's clock) or
    ignoring it (an alert open for hours ends 5 minutes after its last
    decision).

    `now_ms` is the caller's wall clock, for an open episode's end only:
    a display bound, never a decision; nothing here reads a clock.
    """
    opened = evidence["opened"]
    # An opening is a FIRING, decided by a sample or announced by a config,
    # both in data time: a drop only ever closes.
    start = opened["at"] - _lead(evidence)
    data_times = [opened["at"]]
    for row in evidence["facts"]:
        if row["clock"] == "data":
            data_times.append(row["at"])
        data_times += [sample["timestamp"] for sample in row.get("inputs", ())]
    newest = max(data_times) + DEFAULT_SPAN_MS
    closed = evidence["closed"]
    if closed is None:
        return start, max(now_ms, newest)
    if closed["clock"] == "data":
        return start, closed["at"] + DEFAULT_SPAN_MS
    wall = closed["at"]
    if wall is None:
        wall = next(
            (
                row["at"]
                for row in evidence["facts"]
                if row["kind"] == "config_applied" and row["lsn"] == closed["lsn"]
            ),
            None,
        )
    return start, newest if wall is None else max(newest, wall + DEFAULT_SPAN_MS)


def _definition(evidence: Json) -> Mapping[str, object] | None:
    """The definition of the identity that opened the episode, None if not recorded."""
    entry = evidence["definitions"].get(evidence["opened"]["identity"])
    return None if entry is None else entry["definition"]


def _lead(evidence: Json) -> int:
    definition = _definition(evidence)
    debounce = None if definition is None else definition.get("debounce")
    if isinstance(debounce, dict) and "ms" in debounce:
        return debounce["ms"]
    return DEFAULT_SPAN_MS


def chart_series(evidence: Json) -> tuple[Labels, int] | None:
    """The series an episode's chart shows, and the LSN to resolve it at; None if
    its facts name none.

    In order: the first decision with inputs (the opening's when a sample
    decided it), its first input's labels, at that decision's LSN; else,
    when the opening identity's definition is recorded, its matcher and the
    group's labels (a group's missing label is "", which Prometheus reads
    as absent: left out), at the opening's LSN. A config-opened episode has
    no inputs until a sample decides again.

    Never free-form: a series is what a fact says decided, or what the
    check's own definition selects for that group. The first input only:
    a decision has one today; an aggregate's chart per input comes with
    aggregates. Options were taking the labels the page asks for (any
    series could be shown as an alert's) or this.
    """
    for row in evidence["facts"]:
        if row["kind"] == "transition" and row["inputs"]:
            return Labels.of(row["inputs"][0]["labels"]), row["lsn"]
    definition = _definition(evidence)
    if definition is None or "matcher" not in definition:
        return None
    group = {name: value for name, value in evidence["group"].items() if value}
    labels = {**definition["matcher"], **group}  # type: ignore[dict-item]
    return Labels.of(labels), evidence["opened"]["lsn"]


def episode_chart(log: SeriesLog, evidence: Json, now_ms: int) -> Json:
    """The chart of the episode `evidence` explains: its window, its series'
    points in it; with `series` null and a note when its facts name none."""
    start, end = chart_window(evidence, now_ms)
    named = chart_series(evidence)
    if named is None:
        note = (
            "the episode's facts name no series: no decision has inputs, "
            "and no definition records the check's matcher"
        )
        return _answer(None, start, end, note=note)
    labels, lsn = named
    return series_window(log, labels, start, end, as_of_lsn=lsn)
