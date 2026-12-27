"""A change of a check is drawn where it happened, on an alert that stays open across it.

An alert's page draws a band for each version that ran while the alert was open, and that
version's threshold as a line over the chart. Both are in data time, and a definition is not:
its place is the time of the last sample there was when it was applied, which its own transition
holds. Drawn a decision too early, a line lies over samples that another version judged, and
shows an alert that stays open for an hour under its own threshold.

A change that closes the alert makes no transition with a data time. It stands at the last sample
before it, the last that its version judged (tests/test_where_a_closing_stands.py).
"""

import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query.domain.episodes import group_key
from tests.announcing import open_announcing_store
from tests.board_tools import Node, tree
from tests.explain_store import GROUP_A, WALL, A, Receipts, hot
from tests.readers import answer_of, caught_up, page_of, query_of

MINUTE = 60_000

type Lines = list[tuple[float, int, int]]
"""Each threshold line of a chart: its value, and the minutes it is drawn from and to."""


def _alert(
    data: Path, runs: Sequence[tuple[float | None, Sequence[float]]]
) -> tuple[Node, dict[str, Any]]:
    """The page and the answer of the one alert: a start of the store per run, `hot` at its
    threshold (None: no check), and its samples a minute apart from minute 1."""
    now = 0
    for threshold, values in runs:
        checks = [] if threshold is None else [hot(threshold)]
        with open_announcing_store(data, checks, Receipts(), lambda: WALL) as store:
            for value in values:
                now += MINUTE
                store.append(A, now, value)
    return _page(data)


def _page(data: Path) -> tuple[Node, dict[str, Any]]:
    with query_of(data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        where = f"alerts/hot/{group_key(GROUP_A)}/{episode['opened']['lsn']}"
        return tree(page_of(live, f"/{where}")), answer_of(live, f"/api/{where}")


def _titles(node: Node, of: str) -> list[str]:
    return [
        "".join(title.children)
        for group in node.having("class", of)
        for title in group.tagged("title")
    ]


def _lines(page: Node, layout: str) -> Lines:
    """The lines of one layout of the chart, in order. The scale is that of the dots of the
    opening and the closing."""
    [chart] = [node for node in page.by_id("chart").walk() if layout in node.classes()]
    [plot] = [svg for svg in chart.tagged("svg") if svg.attrs.get("preserveaspectratio") == "none"]
    width = float(plot.attrs["viewbox"].split()[2])
    dots = {
        int(marker.attrs["data-t"]): float(circle.attrs["cx"].rstrip("%")) * width / 100
        for marker in chart.having("class", "marker")
        for circle in marker.tagged("circle")
    }
    (t0, x0), (t1, x1) = min(dots.items()), max(dots.items())

    def _minute(x: str) -> int:
        exact = (t0 + (float(x) - x0) * (t1 - t0) / (x1 - x0)) / MINUTE
        # A tenth of a pixel is what a coordinate is rounded to.
        assert abs(exact - round(exact)) < 0.02, exact
        return round(exact)

    lines = []
    for group in chart.having("class", "threshold"):
        [line] = group.tagged("line")
        [title] = _titles(group, "threshold")
        found = re.search(r"threshold (\S+)$", title)
        assert found is not None
        lines.append((float(found[1]), _minute(line.attrs["x1"]), _minute(line.attrs["x2"])))
    return lines


def _values(page: Node) -> list[float]:
    """The value of each threshold line of both layouts of the chart."""
    return [float(title.split()[-1]) for title in _titles(page.by_id("chart"), "threshold")]


# The runs, then each line of the chart. The opening is at minute 2, and the closing is a sample.
STORIES: dict[str, tuple[list[tuple[float | None, list[float]]], Lines]] = {
    "0.9, 0.8 and 0.9 again": (
        [(0.9, [0.1, 0.95, 0.96]), (0.8, [0.97, 0.98]), (0.9, [0.99, 0.1])],
        [(0.9, 2, 3), (0.8, 3, 5), (0.9, 5, 7)],
    ),
    "raised after an hour between the two": (
        [(0.8, [0.1, 0.95, *[0.85] * 60, 0.95]), (0.9, [0.96, 0.1])],
        [(0.8, 2, 63), (0.9, 63, 65)],
    ),
    "right after the opening": (
        [(0.9, [0.1, 0.95]), (0.8, [0.96, 0.1])],
        [(0.9, 2, 2), (0.8, 2, 4)],
    ),
    "two changes with no sample between them": (
        [(0.9, [0.1, 0.95, 0.96]), (0.8, []), (0.85, [0.97, 0.1])],
        [(0.9, 2, 3), (0.8, 3, 3), (0.85, 3, 5)],
    ),
}


@pytest.mark.parametrize("story", STORIES)
def test_a_threshold_is_drawn_from_the_last_sample_before_its_change(
    tmp_path: Path, story: str
) -> None:
    runs, lines = STORIES[story]
    page, _ = _alert(tmp_path / "data", runs)
    assert _lines(page, "wide") == lines
    assert _lines(page, "narrow") == lines


@pytest.mark.parametrize("story", STORIES)
def test_a_versions_band_says_the_time_of_its_change(tmp_path: Path, story: str) -> None:
    runs, lines = STORIES[story]
    page, answer = _alert(tmp_path / "data", runs)
    changes = [fact["lsn"] for fact in answer["facts"] if fact["kind"] == "check_defined"]
    lsns = [answer["opened"]["lsn"], *changes, answer["closed"]["lsn"]]
    assert len(lsns) == len(lines) + 1

    def _at(minute: int) -> str:
        return f"1970-01-01T{minute // 60:02}:{minute % 60:02}:00Z"

    expected = [
        f"LSN {since} to {until} · data clock, {_at(start)} to {_at(end)}"
        for since, until, (_, start, end) in zip(lsns[:-1], lsns[1:], lines, strict=True)
    ]
    bands = [title.split(" · ", 1)[1] for title in _titles(page.by_id("strip"), "band")]
    assert bands == expected * 2  # the wide strip's and the phone's


@pytest.mark.parametrize(
    ("last", "cause", "bands"),
    [(0.99, "defined check", 1), (None, "removed check", 0)],
    ids=["raised above the last sample", "removed"],
)
def test_a_change_that_closed_the_alert_stands_at_the_last_sample_before_it(
    tmp_path: Path, last: float | None, cause: str, bands: int
) -> None:
    page, answer = _alert(tmp_path / "data", [(0.9, [0.1, 0.95, 0.96, 0.97]), (last, [])])
    closed = answer["closed"]
    assert (closed["cause"], closed["clock"], closed["at"]) == (cause, "wall", WALL)
    said = [title.split("data clock, ")[1] for title in _titles(page.by_id("strip"), "band")]
    # In the wide strip and in the phone's.
    assert said == ["1970-01-01T00:02:00Z to 1970-01-01T00:04:00Z"] * (2 * bands)
    # The version that closed it ran for none of the alert's time: no line of its own.
    assert _values(page) == [0.9] * 2


UNTRUE = "fact before it"
"""What a mark says that stands at the decision before its own."""
LAST_SAMPLE = "placed in audit order, at the group's last sample before it"


def _marks_of(page: Node, lsn: int) -> list[str]:
    """The titles of the strip's marks of a definition or a removal: what its record says, not a delivery."""
    marks = [
        "".join(title.children)
        for mark in page.by_id("strip").all(lambda node: node.classes() >= {"mark", "wall"})
        for title in mark.tagged("title")
    ]
    return [said for said in marks if f" · LSN {lsn} · " in said and "delivered" not in said]


@pytest.mark.parametrize("story", STORIES)
def test_the_mark_of_a_change_says_that_it_stands_at_its_own_decision(
    tmp_path: Path, story: str
) -> None:
    page, answer = _alert(tmp_path / "data", STORIES[story][0])
    changes = [fact["lsn"] for fact in answer["facts"] if fact["kind"] == "check_defined"]
    assert changes
    for lsn in changes:
        marks = _marks_of(page, lsn)
        assert all("check defined" in said for said in marks)
        for said in marks:
            place = said[said.index("placed") :]
            assert UNTRUE not in place
            assert re.search("own (decision|transition)", place)


@pytest.mark.parametrize("last", [0.99, None], ids=["raised above the last sample", "removed"])
def test_the_mark_of_a_change_that_closed_the_alert_says_what_it_stands_after(
    tmp_path: Path, last: float | None
) -> None:
    page, answer = _alert(tmp_path / "data", [(0.9, [0.1, 0.95, 0.96, 0.97]), (last, [])])
    marks = _marks_of(page, answer["facts"][-1]["lsn"])
    assert marks
    for said in marks:
        assert said.endswith(LAST_SAMPLE)


def test_a_closing_by_a_drop_stands_at_the_last_sample_before_it(tmp_path: Path) -> None:
    """The drop is in wall time, 55 years after the samples. The series was seen until minute 4,
    and the second version ran from minute 3."""
    data, now = tmp_path / "data", 0
    for threshold, values in ((0.9, [0.1, 0.95, 0.96]), (0.8, [0.97])):
        with open_announcing_store(data, [hot(threshold)], Receipts(), lambda: WALL) as store:
            for value in values:
                now += MINUTE
                store.append(A, now, value)
            if threshold == 0.8:
                store.drop_series(dict(A), "the host is gone")
    page, answer = _page(data)
    closed = answer["closed"]
    assert (closed["cause"], closed["clock"], closed["at"]) == ("dropped series", "wall", WALL)

    ends = [title.split("data clock, ")[1] for title in _titles(page.by_id("strip"), "band")]
    assert (
        ends
        == [
            "1970-01-01T00:02:00Z to 1970-01-01T00:03:00Z",
            "1970-01-01T00:03:00Z to 1970-01-01T00:04:00Z",
        ]
        * 2
    )
    marks = _marks_of(page, closed["lsn"])
    assert len(marks) == 2  # in the wide strip and in the phone's
    for said in marks:
        assert "(dropped series)" in said
        assert said.endswith(LAST_SAMPLE)
