"""An alert's chart, the pure part (gregoreo/query/application/chart.py): the window and
the series from the evidence alone, labels to a series ID at an LSN, and the
read rule against a scripted log.

- The window (`chart_window`) and the series (`chart_series`) come from the
  evidence alone: every bound is a fact's time, in data time, and the series
  is one the facts name, never free-form.
- The read rule (`series_window`): a read beside a writer is accepted only
  when the facts, read again at the end, explain a segment that went; one
  the log moved under is read again, up to RETRIES times; then a `note`,
  never an exception.

The reads on real stores are in tests/test_chart_reads.py.
"""

import math
from collections.abc import Iterable, Mapping
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check, Debounce
from gregoreo.facts.domain.checks.debounce import Duration, Samples
from gregoreo.facts.domain.layout import Layout, went
from gregoreo.query.application.chart import (
    DEFAULT_SPAN_MS,
    RETRIES,
    ChartAnswer,
    LogMoved,
    LogRefused,
    Selector,
    SeriesLog,
    SeriesPass,
    chart_series,
    chart_window,
    series_selected,
    series_window,
)

CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}

WALL = 1_765_000_000_000

# --- the window, from the evidence alone ------------------------------------------


def _row(
    lsn: int,
    at: int | None,
    clock: str = "data",
    kind: str = "transition",
    inputs: Iterable[dict[str, Any]] = (),
) -> dict[str, Any]:
    return {"kind": kind, "lsn": lsn, "at": at, "clock": clock, "inputs": list(inputs)}


def _evidence(
    *,
    opened_at: int = 10_000,
    closed: dict[str, Any] | None = None,
    facts: list[dict[str, Any]] | None = None,
    definition: Mapping[str, object] | None = None,
    recorded: bool = True,
    group: dict[str, str] | None = None,
) -> Any:
    """An evidence answer cut to what the window and the series read: opened,
    closed, facts, definitions, group. `definition` the opening identity's
    (None: recorded as unknown when `recorded`, absent from the map if not).
    Typed Any: a part of an EvidenceAnswer, which the reads take whole."""
    identity = "hot@1"
    opened = {"lsn": 5, "at": opened_at, "clock": "data", "identity": identity}
    definitions: dict[str, dict[str, Mapping[str, object] | None]] = {}
    if recorded:
        definitions[identity] = {"definition": definition}
    rows = facts if facts is not None else [_row(5, opened_at)]
    return {
        "opened": opened,
        "closed": closed,
        "facts": rows,
        "definitions": definitions,
        "group": group or {},
    }


def _threshold(debounce: Debounce | None) -> Check.Definition:
    return Check("hot", CPU, 0.9, debounce=debounce).definition()


def test_a_duration_debounce_opens_the_window_that_long_before_the_opening() -> None:
    found = _evidence(
        definition=_threshold(Duration(30_000)), closed={"at": 20_000, "clock": "data", "lsn": 9}
    )
    assert chart_window(found, newest_ms=99_999_999, places={}) == (
        10_000 - 30_000,
        20_000 + DEFAULT_SPAN_MS,
    )


@pytest.mark.parametrize(
    "definition",
    [
        _threshold(Samples(3)),  # a count of samples is no span of time
        _threshold(None),  # no debounce: nothing says how far back
        {"type": "threshold"},  # a definition without the key
        None,  # not recorded: the evidence has the identity, with no definition
    ],
)
def test_without_a_recorded_span_the_window_opens_five_minutes_before(
    definition: dict[str, str] | Any | None,
) -> None:
    found = _evidence(definition=definition, closed={"at": 20_000, "clock": "data", "lsn": 9})
    assert DEFAULT_SPAN_MS == 5 * 60 * 1000
    assert chart_window(found, newest_ms=0, places={})[0] == 10_000 - DEFAULT_SPAN_MS


def test_an_identity_missing_from_the_definitions_opens_five_minutes_before() -> None:
    found = _evidence(recorded=False, closed={"at": 20_000, "clock": "data", "lsn": 9})
    assert chart_window(found, newest_ms=0, places={})[0] == 10_000 - DEFAULT_SPAN_MS


def test_an_open_alert_ends_at_the_newest_sample_the_log_holds() -> None:
    # The shard's data-time "now": never the wall clock (a backfill a year
    # old would draw every sample in the chart's first pixel).
    found = _evidence()
    assert chart_window(found, newest_ms=50_000_000, places={}) == (
        10_000 - DEFAULT_SPAN_MS,
        50_000_001,
    )


def test_an_open_alert_ends_no_earlier_than_five_minutes_after_its_newest_data_time() -> None:
    facts = [_row(5, 10_000), _row(7, 40_000, inputs=[{"timestamp": 41_000}])]
    found = _evidence(facts=facts)
    expected = (10_000 - DEFAULT_SPAN_MS, 41_000 + DEFAULT_SPAN_MS)
    assert chart_window(found, newest_ms=0, places={}) == expected
    assert chart_window(found, newest_ms=None, places={}) == expected  # a log with no sample yet


def test_an_open_alert_on_a_backfilled_shard_never_ends_at_the_wall_clock() -> None:
    """Data a year older than the writer's clock: the window is the data's."""
    year = 365 * 86_400_000
    found = _evidence(opened_at=WALL - year)
    start, end = chart_window(found, newest_ms=WALL - year + 600_000, places={})
    assert end - start < 20 * 60_000
    assert end == WALL - year + 600_000 + 1


def test_a_drop_closing_in_wall_time_ends_after_the_newest_data_time() -> None:
    # A drop's closing is stamped with the drop's wall time: a wall time is
    # never an end on a data-time axis, whichever way it lies.
    closed = {"at": 1_000, "clock": "wall", "lsn": 9}
    facts = [_row(5, 10_000), _row(9, 1_000, clock="wall")]
    found = _evidence(closed=closed, facts=facts)
    assert chart_window(found, newest_ms=99_999_999, places={})[1] == 10_000 + DEFAULT_SPAN_MS
    closed["at"] = 900_000
    assert chart_window(found, newest_ms=0, places={})[1] == 10_000 + DEFAULT_SPAN_MS


def test_a_closing_in_wall_time_ends_after_the_newest_data_time() -> None:
    # A removal and a definition have a wall time, which places nothing on a data-time axis.
    closed = {"at": 700_000, "clock": "wall", "lsn": 9}
    facts = [
        _row(5, 10_000),
        _row(6, 12_000),
        _row(9, 700_000, clock="wall", kind="check_removed"),
    ]
    found = _evidence(closed=closed, facts=facts)
    assert chart_window(found, newest_ms=0, places={})[1] == 12_000 + DEFAULT_SPAN_MS


def test_a_wall_clock_row_never_moves_the_start() -> None:
    # Only the opening (data time) and the debounce place the start.
    facts = [_row(5, 10_000), _row(6, -5_000_000, clock="wall", kind="delivered")]
    found = _evidence(facts=facts)
    assert chart_window(found, newest_ms=0, places={})[0] == 10_000 - DEFAULT_SPAN_MS


def test_an_input_older_than_the_lead_takes_the_start_back_to_it() -> None:
    # A slow scrape with Samples(n): the deciding samples reach further back
    # than 5 minutes. The start goes back to the earliest input, less the
    # same lead.
    early = 10_000 - 2 * DEFAULT_SPAN_MS
    facts = [_row(5, 10_000, inputs=[{"labels": A, "timestamp": early}])]
    found = _evidence(facts=facts, definition=_threshold(Samples(3)))
    assert chart_window(found, newest_ms=0, places={})[0] == early - DEFAULT_SPAN_MS
    found = _evidence(facts=facts, definition=_threshold(Duration(1_000)))
    assert chart_window(found, newest_ms=0, places={})[0] == early - 1_000


def test_only_an_input_older_than_the_opening_moves_the_start() -> None:
    # Inputs at or after the opening (a closing's) leave the start where the
    # lead puts it; one just before the opening moves it by that much.
    later = [_row(5, 10_000), _row(7, 20_000, inputs=[{"labels": A, "timestamp": 20_000}])]
    assert (
        chart_window(_evidence(facts=later), newest_ms=0, places={})[0] == 10_000 - DEFAULT_SPAN_MS
    )
    just = [_row(5, 10_000, inputs=[{"labels": A, "timestamp": 9_000}])]
    assert chart_window(_evidence(facts=just), newest_ms=0, places={})[0] == 9_000 - DEFAULT_SPAN_MS


# --- the series, named by the facts ------------------------------------------------


def test_the_series_is_the_opening_input_at_the_opening_lsn() -> None:
    facts = [_row(5, 10_000, inputs=[{"labels": A, "timestamp": 10_000}])]
    assert chart_series(_evidence(facts=facts)) == (Selector(Labels.of(A)), 5)


def test_a_config_opened_episode_is_named_by_the_first_decision_with_inputs() -> None:
    facts = [_row(5, 10_000), _row(8, 12_000, inputs=[{"labels": B, "timestamp": 12_000}])]
    assert chart_series(_evidence(facts=facts)) == (Selector(Labels.of(B)), 8)


def test_a_drop_closing_names_its_series_at_the_closing_lsn() -> None:
    # Transitions are per group: a series that joined an alert already firing
    # wrote none, so the series a drop closes it with may be defined after the
    # opening. At the closing's LSN it was alive until that very drop.
    drop = {"reason": "operator", "note": "", "series": B}
    facts = [_row(5, 10_000), {**_row(9, 1, clock="wall"), "drop": drop}]
    found = _evidence(facts=facts, definition=_threshold(None), group={"host": "b"})
    assert chart_series(found) == (Selector(Labels.of(B)), 9)


def test_without_inputs_the_matcher_selects_within_the_group() -> None:
    # As a check selects: the matcher a subset of the labels, the group's
    # labels equal (a missing one is "", Check.group).
    found = _evidence(
        definition=_threshold(None), group={"host": "a", "rack": ""}, facts=[_row(5, 10_000)]
    )
    selector = Selector(Labels.of(CPU), Labels.of({"host": "a", "rack": ""}))
    assert chart_series(found) == (selector, 5)


@pytest.mark.parametrize("definition", [None, {"type": "threshold"}])
def test_without_inputs_or_a_matcher_no_series_is_named(definition: dict[str, str] | None) -> None:
    assert chart_series(_evidence(definition=definition, group={"host": "a"})) is None


def test_an_unrecorded_identity_names_no_series_without_inputs() -> None:
    assert chart_series(_evidence(recorded=False)) is None


def test_a_non_transition_row_with_inputs_does_not_name_the_series() -> None:
    # Only a decision's inputs are the samples that decided.
    facts = [
        _row(5, 10_000),
        _row(6, 10_000, kind="scraping_leader_changed", inputs=[{"labels": B}]),
    ]
    assert chart_series(_evidence(facts=facts)) is None


# --- labels to series, as of an LSN --------------------------------------------------


def test_a_selector_selects_as_a_check_does() -> None:
    exact = Selector(Labels.of(A))
    assert exact.selects(Labels.of(A))
    assert not exact.selects(Labels.of({**A, "job": "x"}))
    grouped = Selector(Labels.of(CPU), Labels.of({"host": "a", "rack": ""}))
    assert grouped.selects(Labels.of({**A, "job": "node", "instance": "x:9100"}))
    assert not grouped.selects(Labels.of({**A, "rack": "r1"}))  # rack must be absent or ""
    assert grouped.selects(Labels.of({**A, "rack": ""}))
    assert not grouped.selects(Labels.of(B))  # another group
    assert not grouped.selects(Labels.of({"__name__": "mem", "host": "a"}))  # not the matcher


def test_labels_resolve_to_the_series_alive_at_the_lsn() -> None:
    a, b = Labels.of(A), Labels.of(B)
    exact = Selector(a)
    # A defined at 10 (ID 1), dropped at 40, written again at 50 (ID 3).
    defined = [(10, 1, a), (20, 2, b), (50, 3, a)]
    drops = [(40, (1,))]
    assert series_selected(defined, drops, exact, 10) == [(1, a)]
    assert series_selected(defined, drops, exact, 39) == [(1, a)]
    assert series_selected(defined, drops, exact, 50) == [(3, a)]
    assert series_selected(defined, drops, exact, None) == [(3, a)]
    assert series_selected(defined, drops, exact, 9) == []
    assert series_selected(defined, drops, Selector(Labels.of(CPU)), None) == []
    # In any order: the catalog and the hot tail are merged by the caller.
    assert series_selected(list(reversed(defined)), drops, exact, 49) == [(1, a)]


def test_a_dropped_series_named_exactly_is_still_its_last_life() -> None:
    # Between its drop and nothing written again, the exact labels still name
    # the series whose samples the segments hold: it exists, so no "no series".
    a = Labels.of(A)
    assert series_selected([(10, 1, a)], [(40, (1,))], Selector(a), 45) == [(1, a)]
    assert series_selected([(10, 1, a)], [(40, (1,))], Selector(a), None) == [(1, a)]


def test_a_group_selects_every_live_series_of_it_and_no_dropped_one() -> None:
    one = Labels.of({**A, "instance": "x:1"})
    two = Labels.of({**A, "instance": "x:2"})
    other = Labels.of({**B, "instance": "x:1"})
    grouped = Selector(Labels.of(CPU), Labels.of({"host": "a"}))
    defined = [(10, 1, one), (11, 2, two), (12, 3, other)]
    assert series_selected(defined, [], grouped, 20) == [(1, one), (2, two)]
    assert series_selected(defined, [(15, (2,))], grouped, 20) == [(1, one)]
    assert series_selected(defined, [(15, (1, 2))], grouped, 20) == []


# --- the read rule, against a scripted log ----------------------------------------


L1 = Layout(((0, False), (100, False)), 200)
L2 = Layout(((100, False),), 300)


class Scripted:
    """A SeriesLog whose reads and layouts give, in turn, what the test lists: a
    SeriesPass, or an exception to raise. Counts both."""

    def __init__(
        self,
        reads: Iterable[SeriesPass | BaseException],
        layouts: Iterable[Layout | BaseException] = (),
    ) -> None:
        self._reads, self._layouts = list(reads), list(layouts)
        self.read_calls = self.layout_calls = 0

    def read(self, selector: Selector, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        self.read_calls += 1
        self.asked = (selector, as_of_lsn, start, end)
        return _give(self._reads.pop(0))

    def layout(self) -> Layout:
        self.layout_calls += 1
        return _give(self._layouts.pop(0))


def _give[T](outcome: T | BaseException) -> T:
    if isinstance(outcome, BaseException):
        raise outcome
    return outcome


def _found(
    points: Iterable[tuple[int, float]] = ((1, 1.0),),
    *,
    lost: int | None = None,
    gone: Mapping[int, bool] | None = None,
    matches: Iterable[dict[str, str]] = (A,),
) -> SeriesPass:
    return SeriesPass(tuple(Labels.of(m) for m in matches), tuple(points), lost, gone or {})


def _window(
    log: SeriesLog,
    start: int = 0,
    end: int = 100,
    as_of: int | None = None,
    series: Labels | Selector | None = None,
) -> ChartAnswer:
    return series_window(log, series or Labels.of(A), start, end, as_of_lsn=as_of)


def test_a_pass_nothing_moved_under_is_the_answer() -> None:
    log = Scripted([_found(((1, 1.5), (2, -3.0)))])
    answer = _window(log, as_of=42)
    assert answer == {
        "series": A,
        "start": 0,
        "end": 100,
        "points": [(1, 1.5), (2, -3.0)],
        "beyond_retention": False,
        "note": None,
    }
    assert (log.read_calls, log.layout_calls) == (1, 0)
    assert log.asked == (Selector(Labels.of(A)), 42, 0, 100)


def test_nan_and_the_infinities_are_strings() -> None:
    log = Scripted([_found(((1, math.nan), (2, math.inf), (3, -math.inf)))])
    assert _window(log)["points"] == [(1, "NaN"), (2, "+Inf"), (3, "-Inf")]


def test_an_unknown_series_has_no_points_and_says_so() -> None:
    answer = _window(Scripted([_found((), matches=())]), as_of=42)
    assert answer["points"] == []
    assert answer["beyond_retention"] is False
    assert answer["series"] == A
    assert answer["note"] == (
        'no series {"__name__": "cpu", "host": "a"} is defined at LSN 42 in the retained log'
    )
    answer = _window(Scripted([_found((), matches=())]))
    assert answer["note"] == 'no series {"__name__": "cpu", "host": "a"} in the retained log'


GROUPED = Selector(Labels.of(CPU), Labels.of({"host": "a"}))


def test_a_group_with_one_series_charts_it() -> None:
    full = {**A, "job": "node"}
    answer = _window(Scripted([_found(matches=(full,))]), series=GROUPED)
    assert answer["series"] == full
    assert answer["note"] is None
    assert answer["points"]


def test_a_group_with_no_series_says_so() -> None:
    answer = _window(Scripted([_found((), matches=())]), series=GROUPED, as_of=42)
    assert answer["series"] is None
    assert answer["points"] == []
    assert answer["note"] == (
        'no series of the check\'s matcher {"__name__": "cpu"} in the group {"host": "a"} '
        "is defined at LSN 42 in the retained log"
    )


def test_a_group_with_several_series_names_none_of_them() -> None:
    many = ({**A, "instance": "x:1"}, {**A, "instance": "x:2"})
    answer = _window(Scripted([_found((), matches=many)]), series=GROUPED)
    assert answer["series"] is None
    assert answer["points"] == []
    assert answer["note"] == (
        'the group {"host": "a"} has 2 series of the check\'s matcher {"__name__": "cpu"}, '
        "and no fact says which one decided"
    )


def test_a_refusal_of_a_group_names_no_series() -> None:
    log = Scripted([LogRefused("bad")] * 2, [LogRefused("bad")] * 2)
    assert _window(log, series=GROUPED)["series"] is None


@pytest.mark.parametrize(
    ("lost", "start", "beyond"),
    [
        (None, 0, False),  # nothing of the series was deleted
        (50, 0, True),  # its samples up to 50 were: a window from 0 starts among them
        (50, 50, True),  # at 50 too: the sample at 50 is gone
        (50, 51, False),  # after the newest one deleted: all of it is retained
    ],
)
def test_beyond_retention_is_a_window_starting_where_samples_were_deleted(
    lost: int | None, start: int, *, beyond: bool
) -> None:
    answer = _window(Scripted([_found(lost=lost)]), start=start, end=start + 10)
    assert answer["beyond_retention"] is beyond


def test_a_file_gone_when_the_pass_opened_it_is_read_again() -> None:
    # The first failure has no layout from before it to compare with: the
    # log as it is now becomes that, and the pass is read again.
    log = Scripted([LogMoved("wal/0.seg"), _found()], [L2])
    answer = _window(log)
    assert answer["note"] is None
    assert answer["points"] == [(1, 1.0)]
    assert (log.read_calls, log.layout_calls) == (2, 1)


def test_a_refusal_on_a_log_standing_still_is_a_note_not_an_exception() -> None:
    log = Scripted([LogRefused("segment 0: WAL corrupted at LSN 9")] * 2, [LogRefused("bad")] * 2)
    answer = _window(log)
    assert answer["points"] == []
    assert answer["beyond_retention"] is False
    assert answer["note"] == "the log refused the read: segment 0: WAL corrupted at LSN 9"
    assert (log.read_calls, log.layout_calls) == (2, 2)


def test_a_refusal_the_layout_accepts_unchanged_is_damage_too() -> None:
    log = Scripted([LogRefused("bad")] * 2, [L1, L1])
    assert _window(log)["note"] == "the log refused the read: bad"


def test_a_refusal_while_the_log_moves_is_read_again() -> None:
    log = Scripted([LogRefused("bad"), LogRefused("bad"), _found()], [L1, L2])
    assert _window(log)["note"] is None
    assert (log.read_calls, log.layout_calls) == (3, 2)


def test_a_missing_file_the_unchanged_layout_accepts_is_read_again() -> None:
    # A file listed then missing, while the log as it is now is whole: a
    # writer deleting by its own rules (an aborted `.col`, a stale catalog
    # generation), as verify's rule has it.
    log = Scripted([LogMoved("x"), LogMoved("x"), _found()], [L1, L1])
    assert _window(log)["note"] is None


def test_a_layout_caught_mid_deletion_is_read_again() -> None:
    log = Scripted([LogRefused("bad"), LogRefused("bad"), _found()], [L1, LogMoved("y")])
    assert _window(log)["note"] is None


def test_after_three_passes_the_log_moved_under_the_answer_is_a_note() -> None:
    log = Scripted([LogMoved("a"), LogMoved("b"), LogMoved("c")], [L1, L2, L1])
    answer = _window(log)
    assert RETRIES == 3
    assert log.read_calls == RETRIES
    assert answer["points"] == []
    assert answer["note"] == (
        "the log changed under the read 3 times; ask again (the last pass: c)"
    )


def test_a_segment_retention_deleted_under_the_pass_is_accepted() -> None:
    # Read, then gone, and the log as it is now has every retained segment
    # above it: a RetentionForced deleted it.
    log = Scripted([_found(gone={0: False})], [L2])
    answer = _window(log)
    assert answer["note"] is None
    assert answer["points"] == [(1, 1.0)]
    assert (log.read_calls, log.layout_calls) == (1, 1)


def test_a_seg_retired_by_its_compaction_under_the_pass_is_accepted() -> None:
    log = Scripted([_found(gone={100: False})], [Layout(((0, False), (100, True)), 200)])
    assert _window(log)["note"] is None


def test_a_col_read_and_then_gone_is_not_explained_by_its_compaction() -> None:
    log = Scripted([_found(gone={100: True})], [Layout(((0, False), (100, True)), 200)])
    answer = _window(log)
    assert answer["points"] == []
    assert answer["note"] == "segment 100: read, then gone, and no fact says it went"


def test_a_segment_gone_with_no_fact_is_a_note() -> None:
    log = Scripted([_found(gone={200: False, 100: False})], [L1])
    assert _window(log)["note"] == "segment 100: read, then gone, and no fact says it went"


def test_a_segment_gone_and_a_layout_that_refuses_is_a_note() -> None:
    log = Scripted([_found(gone={0: False})], [LogRefused("bad")])
    assert _window(log)["note"] == "segment 0: read, then gone, and no fact says it went"


def test_a_segment_gone_while_the_layout_moves_is_read_again() -> None:
    log = Scripted([_found(gone={0: False}), _found(((2, 2.0),))], [LogMoved("z")])
    answer = _window(log)
    assert answer["points"] == [(2, 2.0)]
    assert answer["note"] is None


def test_segments_gone_under_every_pass_end_in_a_note() -> None:
    log = Scripted([_found(gone={0: False})] * 3, [LogMoved("z")] * 3)
    answer = _window(log)
    assert answer["note"] == (
        "the log changed under the read 3 times; ask again "
        "(the last pass: segment 0: read, then gone while the log moved)"
    )


def test_went_is_below_every_retained_segment_or_a_seg_compacted_since() -> None:
    layout = Layout(((100, False), (200, True)), 300)
    assert went({0: False, 50: True}, layout)  # below the oldest: retention
    assert went({200: False}, layout)  # its `.seg` read, compacted since
    assert not went({200: True}, layout)  # its `.col` read: no fact retires a `.col`
    assert not went({100: False}, layout)  # listed, not compacted
    assert not went({300: False}, layout)  # the active segment: no fact deletes it
    assert not went({400: False}, layout)  # above it: a log cut short
    assert went({50: False}, Layout((), 100))  # nothing closed: below the active one
