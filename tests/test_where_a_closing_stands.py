"""Where a definition or a removal that closes an alert stands on the alert's page.

The page is drawn over the time of the samples. A definition and a removal have wall time, which
is no place on it: samples may be years older than the clock. What is known is the order of the
log. So such a fact stands at the last sample of the alert's group that the log has before it,
and never before the last fact in data time (the opening, or an announcement).

An alert that fired steadily for an hour has no fact in that hour. Placed by the facts alone its
closing stood at its opening: the strip had no firing at all, and the chart was red to its end.

A quarantine on no sample is such a fact too: nothing in it says when the check stopped.

Everything that says where the alert ended says one place: the red region of the chart, the
strip's firing segment, the version's band and its threshold, and the marks of the fact and of
the notification it caused. The minutes are the test's own. The page's coordinates are read back
to minutes by the axis that the chart itself says (`data-start`, `data-end`) and its grid.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.query import open_series_cache
from gregoreo.query.application.chart import Selector
from gregoreo.query.application.evidence import EpisodeFact, EvidenceAnswer
from gregoreo.query.application.placing import placed
from gregoreo.query.application.strips import state_spans
from tests.board_tools import Node, charts, one, placement, plotted, series_lines, tree
from tests.check_lives import MINUTE, Form, Shard, forms, unrecorded
from tests.explain_store import WALL, Receipts
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store

SAMPLE = "placed in audit order, at the group's last sample before it"
"""What a mark says that stands at a sample later than any fact in data time."""
FACT = "placed in audit order, at the data time of the data-time fact before it"
"""The same, of one with no such sample."""

OWN = "placed at the data time of its own decision"
"""What the mark of a definition says that opened the alert or left it on."""

type Span = tuple[int, int]
"""From a minute to a minute."""


@dataclass
class Drawn:
    """One layout of an alert's page, in minutes."""

    region: Span
    firing: list[Span]
    after: list[str]
    """The states that the strip has after the firing ones."""
    ended: list[str]
    """What the title of each of those says of its place."""
    bands: list[Span]
    thresholds: list[tuple[float, int, int]]
    marks: dict[str, tuple[int, str]] = field(default_factory=dict)
    """The mark of each fact in wall time and of each delivery, by how its title begins: its
    minute, and what the title says of its place."""
    quarantined: list[Span] = field(default_factory=list)
    changes: list[int] = field(default_factory=list)
    """Where the labels of the version lane stand, `▲ old→new`: those that have room."""
    points: list[int] = field(default_factory=list)


def page_drawn(html: str) -> list[Drawn]:
    """An alert's page: the wide layout and the phone's."""
    page = tree(html)
    strips = [svg for svg in page.by_id("strip").tagged("svg") if "strip" in svg.classes()]
    found = [_layout(*pair) for pair in zip(charts(page), strips, strict=True)]
    assert len(found) == 2
    return found


def _layout(chart: Node, strip: Node) -> Drawn:
    grid = chart.having("class", "grid")[0]
    left, right = float(grid.attrs["x1"]), float(grid.attrs["x2"])
    start, end = int(chart.attrs["data-start"]), int(chart.attrs["data-end"])

    def _minute(x: float) -> int:
        exact = (start + (x - left) * (end - start) / (right - left)) / MINUTE
        # Coordinates are rounded to a tenth of a unit, and a span is a unit wide at least.
        assert abs(exact - round(exact)) < 0.09, exact
        return round(exact)

    def _span(node: Node) -> Span:
        rect = one(node.tagged("rect"), "a rect")
        x, width = placement(rect, "x")[0], rect.attrs["width"]
        wide = (
            float(width.rstrip("%")) * float(chart.attrs["data-layout-width"]) / 100
            if width.endswith("%")
            else float(width)
        )
        return _minute(x), _minute(x + (wide if wide > 1 else 0))

    def _title(node: Node) -> str:
        return "".join(node.tagged("title")[0].children)

    def _lines() -> list[tuple[float, int, int]]:
        lines = []
        for group in chart.having("class", "threshold"):
            line = one(group.tagged("line"), "a line")
            value = float(_title(group).split()[-1])
            lines.append(
                (value, _minute(float(line.attrs["x1"])), _minute(float(line.attrs["x2"])))
            )
        return lines

    def _marks() -> dict[str, tuple[int, str]]:
        marks = {}
        for mark in strip.all(lambda n: "mark" in n.classes() and "change" not in n.classes()):
            said = _title(mark)
            if "(wall clock) · " not in said:
                continue
            what, _, place = said.partition(" · ")
            share, _ = placement(one(mark.tagged("use"), "an icon"), "x")
            assert what not in marks
            marks[what] = (_minute(share), place.partition("(wall clock) · ")[2])
        return marks

    segments = strip.all(lambda n: "seg" in n.classes())
    segments = [n for n in segments if n.tag == "g"]
    states = [re.findall(r"\bs-(\w+)", n.attrs["class"])[0] for n in segments]
    last = max((i for i, state in enumerate(states) if state == "firing"), default=-1)
    return Drawn(
        _span_of(one(chart.having("class", "firing-span"), "the region"), _minute),
        [_span(n) for n, state in zip(segments, states, strict=True) if state == "firing"],
        states[last + 1 :],
        [_title(n).rpartition(" · ")[2] for n in segments[last + 1 :]],
        [_span(n) for n in strip.having("class", "band")],
        _lines(),
        _marks(),
        [_span(n) for n, state in zip(segments, states, strict=True) if state == "quarantined"],
        [
            _minute(placement(one(mark.tagged("text"), "a label"), "x")[0])
            for mark in strip.all(lambda n: "change" in n.classes())
        ],
        [t // MINUTE for line in series_lines(chart) for _, _, t, _ in plotted(line)],
    )


def _span_of(rect: Node, minute: Callable[[float], int]) -> Span:
    x, width = float(rect.attrs["x"]), float(rect.attrs["width"])
    return minute(x), minute(x + (width if width > 1 else 0))


def _page(data: Path) -> tuple[list[Drawn], dict[str, Any]]:
    """The page and the answer of the newest alert of host a."""
    with query_of(data) as live:
        answer = answer_of(caught_up(live), "/api/checks/hot")
        episode = next(e for e in answer["episodes"] if e["group"].get("host", "a") == "a")
        where = f"alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"
        return page_drawn(page_of(live, f"/{where}")), answer_of(live, f"/api/{where}")


def _mark(drawn: Drawn, begins: str) -> tuple[int, str]:
    return one([found for what, found in drawn.marks.items() if what.startswith(begins)], begins)


def _grouped_by_nothing(threshold: float) -> Check:
    return Check("hot", {"__name__": "temp"}, threshold)


def _together(data: Path, threshold: float | None, *samples: tuple[str, int, float]) -> None:
    """A start with a check that groups by nothing (None: no check), and its samples: the host,
    the minute by the host's own clock, and the value."""
    checks = [] if threshold is None else [_grouped_by_nothing(threshold)]
    with open_disk_store(data, checks, Receipts(), lambda: WALL) as store:
        for host, minute, value in samples:
            store.append({"__name__": "temp", "host": host}, minute * MINUTE, value)


ENDS = ["defined", "removed"]


def _end(shard: Shard, ends: str) -> str:
    """Closes the alert that fires over 0.55; how the mark of what closed it begins."""
    if ends == "defined":
        shard.define("hot", 0.85)
        return "check defined"
    shard.remove("hot")
    return "check removed"


def _ends_at(data: Path, opened: int, place: int, ends: str, note: str) -> None:
    """Every part of the page has the alert from minute `opened` to minute `place`."""
    pages, answer = _page(data)
    begins = f"check {ends}"
    assert answer["opened"]["at"] == opened * MINUTE
    assert answer["closed"]["cause"] == f"{ends} check"
    # The answer says the fact's own time, which is the wall's.
    assert (answer["closed"]["clock"], answer["closed"]["at"] >= WALL) == ("wall", True)
    for drawn in pages:
        assert drawn.region == (opened, place)
        if place > opened:
            assert drawn.firing == [(opened, place)]
        else:
            assert all(span == (opened, opened) for span in drawn.firing)
        assert drawn.after == (["ok"] if ends == "defined" else [])
        assert drawn.ended == ([note] if ends == "defined" else [])
        assert drawn.thresholds == [(0.55, opened, place)]
        # One version ran until a removal: there is no lane of versions.
        assert drawn.bands == ([(opened, place)] if ends == "defined" else [])
        assert _mark(drawn, begins) == (place, note)
        assert drawn.changes in ([], [place])
        minute, _ = _mark(drawn, "delivered ok")
        assert minute == place
        assert _mark(drawn, "delivered firing")[0] == opened
    # The wide layout has room for the label.
    assert pages[0].changes == ([place] if ends == "defined" else [])


# --- the place ---------------------------------------------------------------------------


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_an_alert_that_fired_steadily_ends_at_the_last_sample_before_what_closed_it(
    tmp_path: Path, form: Form, ends: str
) -> None:
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.minute = 31
    shard.samples(0.1, 0.6, 0.62)  # minutes 32, 33 and 34
    _end(shard, ends)
    shard.samples(0.7, 0.71)  # 35 and 36: above 0.55 and not above 0.85
    _ends_at(shard.data, 33, 34, ends, SAMPLE)
    for drawn in _page(shard.data)[0]:
        # They are on the chart, outside the red.
        assert drawn.points[-3:] == [34, 35, 36]


@pytest.mark.parametrize("ends", ENDS)
def test_a_closing_that_is_the_last_record_of_the_log_has_its_place(
    tmp_path: Path, ends: str
) -> None:
    """Nobody was told yet, and no sample came after it: the log ends with the fact itself."""
    shard = Shard(tmp_path / "data", "alone")
    shard.delivers = False
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62)
    begins = _end(shard, ends)
    for drawn in _page(shard.data)[0]:
        assert drawn.region == (2, 3)
        assert drawn.firing == [(2, 3)]
        assert _mark(drawn, begins) == (3, SAMPLE)


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_a_chart_reaches_the_place_of_a_closing_long_after_the_opening(
    tmp_path: Path, form: Form, ends: str
) -> None:
    """An hour with no fact in data time: the chart ended five minutes after the opening."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, *[0.6] * 60)
    _end(shard, ends)
    _ends_at(shard.data, 2, 61, ends, SAMPLE)


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_with_no_sample_after_the_opening_the_alert_ends_where_it_opened(
    tmp_path: Path, form: Form, ends: str
) -> None:
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6)
    _end(shard, ends)
    shard.samples(0.7, 0.71)
    _ends_at(shard.data, 2, 2, ends, FACT)


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_a_later_sample_of_another_group_moves_nothing(
    tmp_path: Path, form: Form, ends: str
) -> None:
    """The samples of host b come after those of host a, in time and in the log."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62)
    shard.samples(0.1, 0.2, 0.3, host="b")
    _end(shard, ends)
    _ends_at(shard.data, 2, 3, ends, SAMPLE)


@pytest.mark.parametrize("ends", ENDS)
def test_a_later_sample_of_another_metric_of_the_host_moves_nothing(
    tmp_path: Path, ends: str
) -> None:
    """The check never saw it: the group is of the series that its matcher takes."""
    data = tmp_path / "data"
    _together(data, 0.55, ("a", 1, 0.1), ("a", 2, 0.6), ("a", 3, 0.62))
    with open_disk_store(data, [_grouped_by_nothing(0.55)], Receipts(), lambda: WALL) as store:
        store.append({"__name__": "load", "host": "a"}, 5 * MINUTE, 0.9)
    _together(data, 0.85 if ends == "defined" else None)
    _ends_at(data, 2, 3, ends, SAMPLE)


@pytest.mark.parametrize("ends", ENDS)
def test_the_last_of_several_samples_in_one_record_is_the_place(tmp_path: Path, ends: str) -> None:
    """The record holds the opening too: its first sample is the one that fired."""
    shard = Shard(tmp_path / "data", "with a config")
    shard.define("hot", 0.55)
    shard.samples(0.1)
    shard.batch(0.6, 0.62, 0.64)  # minutes 2, 3 and 4
    _end(shard, ends)
    shard.batch(0.7, 0.71)
    _ends_at(shard.data, 2, 4, ends, SAMPLE)


@pytest.mark.parametrize("ends", ENDS)
def test_every_series_of_the_group_keeps_the_alert_on(tmp_path: Path, ends: str) -> None:
    """A check that groups by nothing has one alert for both hosts. Host a fired it, and host b
    was the last seen above the threshold: the alert was on until then."""
    data = tmp_path / "data"
    _together(data, 0.55, ("a", 1, 0.1), ("b", 2, 0.1), ("a", 3, 0.6), ("b", 4, 0.62))
    _together(data, 0.85 if ends == "defined" else None)
    _ends_at(data, 3, 4, ends, SAMPLE)


@pytest.mark.parametrize("ends", ENDS)
def test_an_alert_never_ends_before_it_opened(tmp_path: Path, ends: str) -> None:
    """The clock of host b is three minutes behind, so that the group's last sample in the log is
    older than the one that opened the alert."""
    data = tmp_path / "data"
    _together(data, 0.55, ("a", 4, 0.1), ("b", 1, 0.1), ("a", 5, 0.6), ("b", 2, 0.62))
    _together(data, 0.85 if ends == "defined" else None)
    _ends_at(data, 5, 5, ends, FACT)


@pytest.mark.parametrize("ends", ENDS)
def test_the_newest_sample_of_the_group_counts_and_not_the_last_written(
    tmp_path: Path, ends: str
) -> None:
    """The clock of host b is four minutes behind. Host a kept the alert on until minute 7, and a
    sample of host b that the log has after it takes none of that time back."""
    data = tmp_path / "data"
    _together(
        data, 0.55, ("a", 4, 0.1), ("b", 1, 0.1), ("a", 5, 0.6), ("a", 7, 0.61), ("b", 3, 0.62)
    )
    _together(data, 0.85 if ends == "defined" else None)
    _ends_at(data, 5, 7, ends, SAMPLE)


def test_a_closing_by_a_definition_that_is_not_recorded_has_the_same_place(tmp_path: Path) -> None:
    """No mark of the definition can be drawn. The alert ends where it would with one."""
    shard = Shard(tmp_path / "data", "with a config")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62, 0.63)
    unrecorded(shard.data, shard.define("hot", 0.85))
    shard.samples(0.7, 0.71)
    pages, answer = _page(shard.data)
    assert answer["closed"]["cause"] == "defined check"
    for drawn in pages:
        assert drawn.region == (2, 4)
        assert drawn.firing == [(2, 4)]
        assert drawn.after == ["ok"]
        assert drawn.thresholds == [(0.55, 2, 4)]
        assert _mark(drawn, "delivered ok")[0] == 4


# --- an alert that outlived a definition ---------------------------------------------------


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_a_definition_that_the_alert_outlives_keeps_the_place_of_its_own_decision(
    tmp_path: Path, form: Form, ends: str
) -> None:
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62)
    shard.define("hot", 0.5)
    shard.samples(0.63, 0.64)
    _end(shard, ends)
    pages, _ = _page(shard.data)
    for drawn in pages:
        assert drawn.region == (2, 5)
        assert drawn.firing == [(2, 5)]
        assert drawn.bands == [(2, 3), (3, 5)]
        assert drawn.thresholds == [(0.55, 2, 3), (0.5, 3, 5)]
        said = {what: at for what, at in drawn.marks.items() if what.startswith("check ")}
        own, last = said.values()
        assert own == (3, OWN)
        assert last == (5, SAMPLE)


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_the_notification_of_a_closing_stands_where_the_closing_does(
    tmp_path: Path, form: Form, ends: str
) -> None:
    """Two changes with no sample between them: the first one's decision is at the last sample,
    and so is the closing. The alert opened a minute before."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62)
    shard.define("hot", 0.5)
    _end(shard, ends)
    for drawn in _page(shard.data)[0]:
        ends_told = {what: at for what, at in drawn.marks.items() if "delivered ok" in what}
        assert len(ends_told) == 2  # that the first version ended, and the closing
        assert set(ends_told.values()) == {(3, "placed at its decision's data time")}


def test_a_threshold_is_not_drawn_over_the_time_of_a_version_that_is_not_recorded(
    tmp_path: Path,
) -> None:
    """The alert goes on from minute 3 under a rule that nobody can say: a line of the first
    one's threshold there would say that it judged those samples."""
    shard = Shard(tmp_path / "data", "with a config")
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95, 0.96)
    unrecorded(shard.data, shard.define("hot", 0.8))
    shard.samples(0.85, 0.86, 0.1)
    for drawn in _page(shard.data)[0]:
        assert drawn.thresholds == [(0.9, 2, 3)]
        assert drawn.bands == [(2, 3), (3, 6)]
        assert drawn.region == (2, 6)


def test_a_version_that_is_not_recorded_takes_nothing_of_the_one_before_it(
    tmp_path: Path,
) -> None:
    """The definition before has a decision of its own, at minute 3. The decision at minute 5 is
    of the version that nobody can say, and moves neither the mark of the one before nor where
    its band and its threshold begin."""
    shard = Shard(tmp_path / "data", "with a config")
    shard.define("hot", 0.8)
    shard.samples(0.1, 0.85, 0.86)
    shard.define("hot", 0.75)
    shard.samples(0.87, 0.87)
    missing = shard.define("hot", 0.7)
    shard.samples(0.88, 0.89, 0.1)
    unrecorded(shard.data, missing)
    for drawn in _page(shard.data)[0]:
        assert drawn.region == (2, 8)
        assert drawn.firing == [(2, 8)]
        assert drawn.bands == [(2, 3), (3, 5), (5, 8)]
        assert drawn.thresholds == [(0.8, 2, 3), (0.75, 3, 5)]
        assert _mark(drawn, "check defined") == (3, OWN)
        assert drawn.changes in ([], [3])


@forms
@pytest.mark.parametrize("opened_by", ["sample", "defined"])
def test_a_decision_is_no_place_of_a_definition_before_the_last_one(
    tmp_path: Path, form: Form, opened_by: str
) -> None:
    """The same by the facts alone, with each decision at the LSN of its definition too (ALONE):
    the row of the last definition is taken out of the answer."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.8 if opened_by == "sample" else 0.9)
    shard.samples(0.1, 0.85)
    if opened_by == "sample":
        shard.samples(0.86)
    before = shard.minute
    shard.define("hot", 0.75)
    shard.samples(0.87, 0.87)
    missing = shard.define("hot", 0.7)
    shard.samples(0.88, 0.1)
    with query_of(shard.data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        assert episode["opened"]["cause"].startswith(opened_by)
        found = live.alert("hot", episode["group_key"], episode["opened"]["lsn"])
    assert found is not None

    def _defined_at(facts: list[EpisodeFact]) -> list[int]:
        known: EvidenceAnswer = {**found, "facts": facts}
        return [
            at // MINUTE for at, row in placed(known, places={}) if row["kind"] == "check_defined"
        ]

    assert _defined_at(found["facts"]) == [before, before + 2]
    kept = [
        row
        for row in found["facts"]
        if row["kind"] != "check_defined" or row["identity"] != missing
    ]
    assert _defined_at(kept) == [before]


def test_the_definition_that_opened_an_alert_keeps_its_place_before_one_not_recorded(
    tmp_path: Path,
) -> None:
    shard = Shard(tmp_path / "data", "with a config")
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.85)
    shard.define("hot", 0.8)
    shard.samples(0.86, 0.87)
    missing = shard.define("hot", 0.7)
    shard.samples(0.88, 0.1)
    unrecorded(shard.data, missing)
    for drawn in _page(shard.data)[0]:
        assert drawn.region == (2, 6)
        assert drawn.bands == [(2, 4), (4, 6)]
        assert drawn.thresholds == [(0.8, 2, 4)]
        assert _mark(drawn, "check defined") == (2, OWN)


def test_the_place_of_a_decision_is_not_the_one_of_the_group_s_last_sample(tmp_path: Path) -> None:
    """Host a fires at minute 3 and host b is well at minute 4. A definition that leaves the
    alert on judges host a's last sample, and stands there."""
    data = tmp_path / "data"
    _together(data, 0.55, ("a", 1, 0.1), ("b", 2, 0.1), ("a", 3, 0.6), ("b", 4, 0.2))
    _together(data, 0.5, ("a", 5, 0.61), ("b", 6, 0.2))
    _together(data, 0.85)
    for drawn in _page(data)[0]:
        assert drawn.bands == [(3, 3), (3, 6)]
        assert drawn.region == (3, 6)


# --- a quarantine ---------------------------------------------------------------------------


def test_a_quarantine_on_no_sample_begins_at_the_last_sample_before_it(tmp_path: Path) -> None:
    """The check decided until then. A quarantine on a sample has that sample's time, and says
    so; this one has none to name. It ends with the version, at the last sample before that."""
    shard = Shard(tmp_path / "data", "alone")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62, 0.63)
    shard.quarantine("hot")
    shard.samples(0.64, 0.65)
    shard.define("hot", 0.85)
    shard.samples(0.7)
    pages, answer = _page(shard.data)
    [fact] = [row for row in answer["facts"] if row["kind"] == "check_quarantined"]
    assert (fact["failure"], fact["clock"]) == (None, "wall")
    for drawn in pages:
        assert _mark(drawn, "quarantined hot@") == (4, SAMPLE)
        assert drawn.firing == [(2, 4)]
        assert drawn.quarantined == [(4, 6)]
        assert drawn.after == ["quarantined", "ok"]
        assert _mark(drawn, "check defined") == (6, SAMPLE)


def test_a_closing_right_after_a_quarantine_names_the_sample_they_both_stand_at(
    tmp_path: Path,
) -> None:
    """The quarantine is no fact in data time: that one is the opening, two minutes before."""
    shard = Shard(tmp_path / "data", "alone")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62, 0.63)
    shard.quarantine("hot")
    shard.define("hot", 0.85)
    for drawn in _page(shard.data)[0]:
        assert drawn.region == (2, 4)
        assert _mark(drawn, "quarantined hot@") == (4, SAMPLE)
        assert _mark(drawn, "check defined") == (4, SAMPLE)


def test_a_quarantine_ends_where_the_closing_stands_also_when_no_row_says_what_closed(
    tmp_path: Path,
) -> None:
    """By the answer with the row of the definition taken out: no fact left has the closing's
    place, which only its sample says."""
    shard = Shard(tmp_path / "data", "alone")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62, 0.63)
    shard.quarantine("hot")
    shard.samples(0.64, 0.65)
    shard.define("hot", 0.85)
    with query_of(shard.data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        found = live.alert("hot", episode["group_key"], episode["opened"]["lsn"])
        assert found is not None
        kept: list[EpisodeFact] = [row for row in found["facts"] if row["kind"] != "check_defined"]
        assert len(kept) == len(found["facts"]) - 1
        known: EvidenceAnswer = {**found, "facts": kept}
        places = live.places(known)
    spans = state_spans(known, placed(known, places), 0, 9 * MINUTE, places)
    assert [(s.kind, s.start // MINUTE, s.end // MINUTE) for s in spans] == [
        ("ok", 0, 2),
        ("firing", 2, 4),
        ("quarantined", 4, 6),
        ("ok", 6, 9),
    ]


def test_a_quarantine_on_a_sample_begins_at_that_one(tmp_path: Path) -> None:
    """Also when the group has a later one before it: the check judged that one no more, and the
    title names the sample it raised on."""
    shard = Shard(tmp_path / "data", "alone")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6)
    shard.samples(0.3, host="b")  # minute 3
    shard.samples(0.62, 0.63)
    shard.quarantine("hot", on="b")
    shard.define("hot", 0.85)
    for drawn in _page(shard.data)[0]:
        minute, note = _mark(drawn, "quarantined hot@")
        assert minute == 3
        assert note.startswith("placed at its failing sample's data time")
        assert drawn.firing == [(2, 3)]
        assert drawn.quarantined == [(3, 5)]


def test_a_quarantine_on_no_sample_with_none_after_the_opening_begins_there(
    tmp_path: Path,
) -> None:
    shard = Shard(tmp_path / "data", "alone")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6)
    shard.quarantine("hot")
    shard.samples(0.64)
    shard.define("hot", 0.85)
    for drawn in _page(shard.data)[0]:
        assert _mark(drawn, "quarantined hot@") == (2, FACT)
        assert drawn.quarantined == [(2, 3)]


# --- where the samples are ------------------------------------------------------------------


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_the_place_is_the_same_wherever_the_samples_are_and_for_whoever_reads(
    tmp_path: Path, form: Form, ends: str
) -> None:
    """The alert's samples lie in a segment that ends before the definition or the removal, is
    compacted, and leaves the two that a start reads. A reader that followed and one that starts
    then say one place, until retention deletes the samples. Then a page has none of the group
    before the closing, and says so: it stands at the data-time fact before it."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62)
    shard.roll()
    _end(shard, ends)

    def _roll() -> None:
        # Of a host that never fires, so that a segment has something in it.
        shard.samples(0.1, host="b")
        shard.roll()

    with query_of(shard.data) as live:
        answer = answer_of(caught_up(live), "/api/checks/hot")
        [episode] = answer["episodes"]
        where = f"/alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"

        def _followed() -> list[Drawn]:
            page = page_of(caught_up(live), where)
            with query_of(shard.data) as fresh:
                again = page_of(caught_up(fresh), where)
            drawn = page_drawn(page)
            assert drawn == page_drawn(again)
            return drawn

        for step in (None, _roll, shard.compact, _roll, shard.compact):
            if step is not None:
                step()
            for drawn in _followed():
                assert drawn.region == (2, 3)
                assert drawn.firing == [(2, 3)]
                assert _mark(drawn, f"check {ends}") == (3, SAMPLE)
        shard.forget()  # the segment of the alert's samples
        for _ in range(2):
            for drawn in _followed():
                assert drawn.region == (2, 2)
                assert drawn.thresholds == [(0.55, 2, 2)]
                assert _mark(drawn, f"check {ends}") == (2, FACT)
            shard.forget()  # and that of the closing itself


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_the_samples_may_be_in_the_oldest_segment_left_and_that_one_compacted(
    tmp_path: Path, form: Form, ends: str
) -> None:
    """Retention took an older one. The head of the oldest left says what went with it, and that
    is nothing of the alert's."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, host="b")
    shard.roll()
    shard.samples(0.1, 0.6, 0.62)
    _end(shard, ends)
    shard.roll()
    for _ in range(2):
        shard.samples(0.1, host="b")
        shard.roll()
        shard.compact()
    shard.forget()
    left = sorted((shard.data / "wal").iterdir())
    assert [path.suffix for path in left] == [".col", ".seg", ".seg", ".seg"]
    # Asked of a cache that has drawn nothing, too: a page's chart reads the same head before.
    host_a = Selector(Labels.of({"__name__": "temp"}), Labels.of({"host": "a"}))
    with open_series_cache(shard.data) as cache:
        assert cache.last_sample(host_a, int(left[1].stem)) == 4 * MINUTE
    _ends_at(shard.data, 3, 4, ends, SAMPLE)


@forms
@pytest.mark.parametrize("ends", ENDS)
def test_the_samples_before_a_closing_may_be_in_two_segments(
    tmp_path: Path, form: Form, ends: str
) -> None:
    """The last of them counts, and it is not in the segment that the closing is in."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6)
    shard.roll()
    shard.samples(0.62, 0.63)
    shard.roll()
    shard.samples(0.1, host="b")
    _end(shard, ends)
    shard.samples(0.7)
    _ends_at(shard.data, 2, 4, ends, SAMPLE)
