"""An alert's chart, the pure part (gregoreo/application/chart.py): the window and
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

import pytest

from gregoreo.application.chart import (
    DEFAULT_SPAN_MS,
    RETRIES,
    Layout,
    LogMoved,
    LogRefused,
    SeriesPass,
    chart_series,
    chart_window,
    series_named,
    series_window,
    went,
)
from gregoreo.domain import Labels
from gregoreo.domain.checks import ThresholdCheck
from gregoreo.domain.checks.debounce import Duration, Samples

CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}

# --- the window, from the evidence alone ------------------------------------------


def _row(lsn, at, clock="data", kind="transition", inputs=()):
    return {"kind": kind, "lsn": lsn, "at": at, "clock": clock, "inputs": list(inputs)}


def _evidence(
    *,
    opened_at=10_000,
    closed=None,
    facts=None,
    definition=None,
    recorded=True,
    group=None,
):
    """An evidence answer cut to what the window and the series read: opened,
    closed, facts, definitions, group. `definition` the opening identity's
    (None: recorded as unknown when `recorded`, absent from the map if not)."""
    identity = "hot@1"
    opened = {"lsn": 5, "at": opened_at, "clock": "data", "identity": identity}
    definitions = {}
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


def _threshold(debounce):
    return ThresholdCheck("hot", CPU, 0.9, debounce=debounce).definition()


def test_a_duration_debounce_opens_the_window_that_long_before_the_opening():
    found = _evidence(
        definition=_threshold(Duration(30_000)), closed={"at": 20_000, "clock": "data", "lsn": 9}
    )
    assert chart_window(found, now_ms=99_999_999) == (10_000 - 30_000, 20_000 + DEFAULT_SPAN_MS)


@pytest.mark.parametrize(
    "definition",
    [
        _threshold(Samples(3)),  # a count of samples is no span of time
        _threshold(None),  # no debounce: nothing says how far back
        {"type": "threshold"},  # a definition without the key
        None,  # not recorded: the evidence has the identity, with no definition
    ],
)
def test_without_a_recorded_span_the_window_opens_five_minutes_before(definition):
    found = _evidence(definition=definition, closed={"at": 20_000, "clock": "data", "lsn": 9})
    assert DEFAULT_SPAN_MS == 5 * 60 * 1000
    assert chart_window(found, now_ms=0)[0] == 10_000 - DEFAULT_SPAN_MS


def test_an_identity_missing_from_the_definitions_opens_five_minutes_before():
    found = _evidence(recorded=False, closed={"at": 20_000, "clock": "data", "lsn": 9})
    assert chart_window(found, now_ms=0)[0] == 10_000 - DEFAULT_SPAN_MS


def test_an_open_alert_ends_now():
    found = _evidence()
    assert chart_window(found, now_ms=50_000_000) == (10_000 - DEFAULT_SPAN_MS, 50_000_000)


def test_an_open_alert_ends_no_earlier_than_five_minutes_after_its_newest_data_time():
    # `now` is the wall clock; data time can run ahead of it (a backfill, a
    # producer with a fast clock). The wall time is an upper bound only:
    # never one that cuts samples the facts themselves reach.
    facts = [_row(5, 10_000), _row(7, 40_000, inputs=[{"timestamp": 41_000}])]
    found = _evidence(facts=facts)
    assert chart_window(found, now_ms=0) == (10_000 - DEFAULT_SPAN_MS, 41_000 + DEFAULT_SPAN_MS)


def test_a_drop_closing_in_wall_time_never_ends_before_the_data():
    # A drop's closing is stamped with the drop's wall time: taken as an upper
    # bound beside the newest data time, the later of the two plus 5 minutes.
    closed = {"at": 1_000, "clock": "wall", "lsn": 9}
    facts = [_row(5, 10_000), _row(9, 1_000, clock="wall")]
    found = _evidence(closed=closed, facts=facts)
    assert chart_window(found, now_ms=0)[1] == 10_000 + DEFAULT_SPAN_MS
    closed["at"] = 900_000
    assert chart_window(found, now_ms=0)[1] == 900_000 + DEFAULT_SPAN_MS


def test_a_removal_closing_ends_at_its_configs_wall_time():
    # A removal carries no time; its config, at the same LSN, does (wall).
    closed = {"at": None, "clock": None, "lsn": 9}
    facts = [_row(5, 10_000), _row(9, 700_000, clock="wall", kind="config_applied")]
    found = _evidence(closed=closed, facts=facts)
    assert chart_window(found, now_ms=0)[1] == 700_000 + DEFAULT_SPAN_MS


def test_a_removal_without_its_config_row_ends_after_the_newest_data_time():
    closed = {"at": None, "clock": None, "lsn": 9}
    facts = [_row(5, 10_000), _row(6, 12_000), _row(8, 3, clock="wall", kind="config_applied")]
    found = _evidence(closed=closed, facts=facts)
    assert chart_window(found, now_ms=0)[1] == 12_000 + DEFAULT_SPAN_MS


def test_a_wall_clock_row_never_moves_the_start():
    # Only the opening (data time) and the debounce place the start.
    facts = [_row(5, 10_000), _row(6, -5_000_000, clock="wall", kind="delivered")]
    found = _evidence(facts=facts)
    assert chart_window(found, now_ms=0)[0] == 10_000 - DEFAULT_SPAN_MS


# --- the series, named by the facts ------------------------------------------------


def test_the_series_is_the_opening_input_at_the_opening_lsn():
    facts = [_row(5, 10_000, inputs=[{"labels": A, "timestamp": 10_000}])]
    assert chart_series(_evidence(facts=facts)) == (Labels.of(A), 5)


def test_a_config_opened_episode_is_named_by_the_first_decision_with_inputs():
    facts = [_row(5, 10_000), _row(8, 12_000, inputs=[{"labels": B, "timestamp": 12_000}])]
    assert chart_series(_evidence(facts=facts)) == (Labels.of(B), 8)


def test_without_inputs_the_matcher_and_the_group_name_the_series():
    # A missing grouping label is "" in the group (Check.group): Prometheus
    # reads an empty label as absent, so it names no label of the series.
    found = _evidence(
        definition=_threshold(None), group={"host": "a", "rack": ""}, facts=[_row(5, 10_000)]
    )
    assert chart_series(found) == (Labels.of(A), 5)


@pytest.mark.parametrize("definition", [None, {"type": "threshold"}])
def test_without_inputs_or_a_matcher_no_series_is_named(definition):
    assert chart_series(_evidence(definition=definition, group={"host": "a"})) is None


def test_an_unrecorded_identity_names_no_series_without_inputs():
    assert chart_series(_evidence(recorded=False)) is None


def test_a_non_transition_row_with_inputs_does_not_name_the_series():
    # Only a decision's inputs are the samples that decided.
    facts = [_row(5, 10_000), _row(6, 10_000, kind="ha_leader", inputs=[{"labels": B}])]
    assert chart_series(_evidence(facts=facts)) is None


# --- labels to a series ID, as of an LSN ---------------------------------------------


def test_labels_resolve_to_the_series_defined_last_at_or_before_the_lsn():
    a, b = Labels.of(A), Labels.of(B)
    # A dropped and written again: IDs 1 then 3, defined at LSNs 10 and 50.
    defined = [(10, 1, a), (20, 2, b), (50, 3, a)]
    assert series_named(defined, a, 10) == 1
    assert series_named(defined, a, 49) == 1
    assert series_named(defined, a, 50) == 3
    assert series_named(defined, a, None) == 3
    assert series_named(defined, a, 9) is None
    assert series_named(defined, Labels.of(CPU), None) is None
    # In any order: the catalog and the hot tail are merged by the caller.
    assert series_named(list(reversed(defined)), a, 49) == 1


# --- the read rule, against a scripted log ----------------------------------------


L1 = Layout(((0, False), (100, False)), 200)
L2 = Layout(((100, False),), 300)


class Scripted:
    """A SeriesLog whose reads and layouts give, in turn, what the test lists: a
    SeriesPass, or an exception to raise. Counts both."""

    def __init__(self, reads, layouts=()) -> None:
        self._reads, self._layouts = list(reads), list(layouts)
        self.read_calls = self.layout_calls = 0

    def read(self, labels, as_of_lsn, start, end):
        self.read_calls += 1
        self.asked = (labels, as_of_lsn, start, end)
        return _give(self._reads.pop(0))

    def layout(self):
        self.layout_calls += 1
        return _give(self._layouts.pop(0))


def _give(outcome):
    if isinstance(outcome, BaseException):
        raise outcome
    return outcome


def _found(points=((1, 1.0),), *, lost=None, gone=None, series_id=7):
    return SeriesPass(series_id, tuple(points), lost, gone or {})


def _window(log, start=0, end=100, as_of=None):
    return series_window(log, Labels.of(A), start, end, as_of_lsn=as_of)


def test_a_pass_nothing_moved_under_is_the_answer():
    log = Scripted([_found(((1, 1.5), (2, -3.0)))])
    answer = _window(log, as_of=42)
    assert answer == {
        "series": A,
        "start": 0,
        "end": 100,
        "points": [[1, 1.5], [2, -3.0]],
        "beyond_retention": False,
        "note": None,
    }
    assert (log.read_calls, log.layout_calls) == (1, 0)
    assert log.asked == (Labels.of(A), 42, 0, 100)


def test_nan_and_the_infinities_are_strings():
    log = Scripted([_found(((1, math.nan), (2, math.inf), (3, -math.inf)))])
    assert _window(log)["points"] == [[1, "NaN"], [2, "+Inf"], [3, "-Inf"]]


def test_an_unknown_series_has_no_points_and_says_so():
    answer = _window(Scripted([SeriesPass(None, (), None, {})]), as_of=42)
    assert answer["points"] == [] and answer["beyond_retention"] is False
    assert answer["note"] == (
        'no series {"__name__": "cpu", "host": "a"} is defined at LSN 42 in the retained log'
    )
    answer = _window(Scripted([SeriesPass(None, (), None, {})]))
    assert answer["note"] == 'no series {"__name__": "cpu", "host": "a"} in the retained log'


@pytest.mark.parametrize(
    ("lost", "start", "beyond"),
    [
        (None, 0, False),  # nothing of the series was deleted
        (50, 0, True),  # its samples up to 50 were: a window from 0 starts among them
        (50, 50, True),  # at 50 too: the sample at 50 is gone
        (50, 51, False),  # after the newest one deleted: all of it is retained
    ],
)
def test_beyond_retention_is_a_window_starting_where_samples_were_deleted(lost, start, beyond):
    answer = _window(Scripted([_found(lost=lost)]), start=start, end=start + 10)
    assert answer["beyond_retention"] is beyond


def test_a_file_gone_when_the_pass_opened_it_is_read_again():
    # The first failure has no layout from before it to compare with: the
    # log as it is now becomes that, and the pass is read again.
    log = Scripted([LogMoved("wal/0.seg"), _found()], [L2])
    answer = _window(log)
    assert answer["note"] is None and answer["points"] == [[1, 1.0]]
    assert (log.read_calls, log.layout_calls) == (2, 1)


def test_a_refusal_on_a_log_standing_still_is_a_note_not_an_exception():
    log = Scripted([LogRefused("segment 0: WAL corrupted at LSN 9")] * 2, [None, None])
    answer = _window(log)
    assert answer["points"] == [] and answer["beyond_retention"] is False
    assert answer["note"] == "the log refused the read: segment 0: WAL corrupted at LSN 9"
    assert (log.read_calls, log.layout_calls) == (2, 2)


def test_a_refusal_the_layout_accepts_unchanged_is_damage_too():
    log = Scripted([LogRefused("bad")] * 2, [L1, L1])
    assert _window(log)["note"] == "the log refused the read: bad"


def test_a_refusal_while_the_log_moves_is_read_again():
    log = Scripted([LogRefused("bad"), LogRefused("bad"), _found()], [L1, L2])
    assert _window(log)["note"] is None
    assert (log.read_calls, log.layout_calls) == (3, 2)


def test_a_missing_file_the_unchanged_layout_accepts_is_read_again():
    # A file listed then missing, while the log as it is now is whole: a
    # writer deleting by its own rules (an aborted `.col`, a stale catalog
    # generation), as verify's rule has it.
    log = Scripted([LogMoved("x"), LogMoved("x"), _found()], [L1, L1])
    assert _window(log)["note"] is None


def test_a_layout_caught_mid_deletion_is_read_again():
    log = Scripted([LogRefused("bad"), LogRefused("bad"), _found()], [L1, LogMoved("y")])
    assert _window(log)["note"] is None


def test_after_three_passes_the_log_moved_under_the_answer_is_a_note():
    log = Scripted([LogMoved("a"), LogMoved("b"), LogMoved("c")], [L1, L2, L1])
    answer = _window(log)
    assert RETRIES == 3 and log.read_calls == RETRIES
    assert answer["points"] == []
    assert answer["note"] == (
        "the log changed under the read 3 times; ask again (the last pass: c)"
    )


def test_a_segment_retention_deleted_under_the_pass_is_accepted():
    # Read, then gone, and the log as it is now has every retained segment
    # above it: a RetentionForced deleted it.
    log = Scripted([_found(gone={0: False})], [L2])
    answer = _window(log)
    assert answer["note"] is None and answer["points"] == [[1, 1.0]]
    assert (log.read_calls, log.layout_calls) == (1, 1)


def test_a_seg_retired_by_its_compaction_under_the_pass_is_accepted():
    log = Scripted([_found(gone={100: False})], [Layout(((0, False), (100, True)), 200)])
    assert _window(log)["note"] is None


def test_a_col_read_and_then_gone_is_not_explained_by_its_compaction():
    log = Scripted([_found(gone={100: True})], [Layout(((0, False), (100, True)), 200)])
    answer = _window(log)
    assert answer["points"] == []
    assert answer["note"] == "segment 100: read, then gone, and no fact says it went"


def test_a_segment_gone_with_no_fact_is_a_note():
    log = Scripted([_found(gone={200: False, 100: False})], [L1])
    assert _window(log)["note"] == "segment 100: read, then gone, and no fact says it went"


def test_a_segment_gone_and_a_layout_that_refuses_is_a_note():
    log = Scripted([_found(gone={0: False})], [None])
    assert _window(log)["note"] == "segment 0: read, then gone, and no fact says it went"


def test_a_segment_gone_while_the_layout_moves_is_read_again():
    log = Scripted([_found(gone={0: False}), _found(((2, 2.0),))], [LogMoved("z")])
    answer = _window(log)
    assert answer["points"] == [[2, 2.0]] and answer["note"] is None


def test_segments_gone_under_every_pass_end_in_a_note():
    log = Scripted([_found(gone={0: False})] * 3, [LogMoved("z")] * 3)
    answer = _window(log)
    assert answer["note"] == (
        "the log changed under the read 3 times; ask again "
        "(the last pass: segment 0: read, then gone while the log moved)"
    )


def test_went_is_below_every_retained_segment_or_a_seg_compacted_since():
    layout = Layout(((100, False), (200, True)), 300)
    assert went({0: False, 50: True}, layout)  # below the oldest: retention
    assert went({200: False}, layout)  # its `.seg` read, compacted since
    assert not went({200: True}, layout)  # its `.col` read: no fact retires a `.col`
    assert not went({100: False}, layout)  # listed, not compacted
    assert not went({300: False}, layout)  # the active segment: no fact deletes it
    assert not went({400: False}, layout)  # above it: a log cut short
    assert went({50: False}, Layout((), 100))  # nothing closed: below the active one
