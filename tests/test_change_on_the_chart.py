"""A change of a check ends the alert that it finds open, and is drawn where it ended it.

An alert's page draws the threshold of the alert's definition as a line over the chart, for as
long as that definition judged it. The line is in data time, and a definition is not: it stands
at the last sample before it, the last that the version before judged
(tests/test_where_a_closing_stands.py). Drawn a decision too early, the line would end before
samples that it was the threshold of; drawn on, it would lie over samples that another judged.
"""

import re
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query.domain.episodes import group_key
from tests.board_tools import Node, charts, one, tree, view_box
from tests.explain_store import GROUP_A, WALL, A, Receipts, hot
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store
from tests.test_chart_words import WIDTHS, extent

MINUTE = 60_000

type Lines = list[tuple[float, int, int]]
"""Each threshold line of a chart: its value, and the minutes it is drawn from and to."""


def _alerts(
    data: Path, runs: Sequence[tuple[float | None, Sequence[float]]]
) -> list[tuple[Node, dict[str, Any]]]:
    """The page and the answer of each alert, the oldest first: a start of the store per run,
    `hot` at its threshold (None: no check), and its samples a minute apart from minute 1."""
    now = 0
    for threshold, values in runs:
        checks = [] if threshold is None else [hot(threshold)]
        with closing(open_disk_store(data, checks, Receipts(), lambda: WALL)) as store:
            for value in values:
                now += MINUTE
                store.append(A, now, value)
    return _pages(data)


def _pages(data: Path) -> list[tuple[Node, dict[str, Any]]]:
    with query_of(data) as live:
        opened = sorted(
            episode["opened"]["lsn"]
            for episode in answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        )
        alerts = [f"alerts/hot/{group_key(GROUP_A)}/{lsn}" for lsn in opened]
        return [(tree(page_of(live, f"/{at}")), answer_of(live, f"/api/{at}")) for at in alerts]


def _titles(node: Node, of: str) -> list[str]:
    return [
        "".join(title.children)
        for group in node.having("class", of)
        for title in group.tagged("title")
    ]


def _lines(page: Node) -> list[Lines]:
    """The threshold lines of the wide chart and of the phone's, by the axis that each says."""

    def _layout(chart: Node) -> Lines:
        grid = chart.having("class", "grid")[0]
        left, right = float(grid.attrs["x1"]), float(grid.attrs["x2"])
        start, end = int(chart.attrs["data-start"]), int(chart.attrs["data-end"])

        def _minute(x: str) -> int:
            exact = (start + (float(x) - left) * (end - start) / (right - left)) / MINUTE
            # A tenth of a unit is what a coordinate is rounded to.
            assert abs(exact - round(exact)) < 0.09, exact
            return round(exact)

        lines = []
        for group in chart.having("class", "threshold"):
            [line] = group.tagged("line")
            [title] = _titles(group, "threshold")
            found = re.search(r"threshold (\S+)$", title)
            assert found is not None
            lines.append((float(found[1]), _minute(line.attrs["x1"]), _minute(line.attrs["x2"])))
        return lines

    return [_layout(chart) for chart in charts(page)]


# The runs, then the one line of each alert's chart, the oldest alert first.
STORIES: dict[str, tuple[list[tuple[float | None, list[float]]], Lines]] = {
    "0.9, 0.8 and 0.9 again": (
        [(0.9, [0.1, 0.95, 0.96]), (0.8, [0.97, 0.98]), (0.9, [0.99, 0.1])],
        [(0.9, 2, 3), (0.8, 4, 5), (0.9, 6, 7)],
    ),
    "raised after an hour": (
        [(0.8, [0.1, 0.95, *[0.85] * 60, 0.95]), (0.9, [0.96, 0.1])],
        [(0.8, 2, 63), (0.9, 64, 65)],
    ),
    "two changes with no sample between them": (
        [(0.9, [0.1, 0.95, 0.96]), (0.8, []), (0.85, [0.97, 0.98, 0.1])],
        [(0.9, 2, 3), (0.85, 4, 6)],
    ),
    "removed, and defined again with no sample between": (
        [(0.9, [0.1, 0.95, 0.96]), (None, []), (0.9, [0.97, 0.1])],
        [(0.9, 2, 3), (0.9, 4, 5)],
    ),
}


@pytest.mark.parametrize("story", STORIES)
def test_an_alert_has_the_one_threshold_it_was_judged_by_until_its_end(
    tmp_path: Path, story: str
) -> None:
    runs, lines = STORIES[story]
    alerts = _alerts(tmp_path / "data", runs)
    assert len(alerts) == len(lines)
    for (page, answer), line in zip(alerts, lines, strict=True):
        assert _lines(page) == [[line]] * 2
        assert answer["definition"]["definition"]["threshold"] == line[0]


@pytest.mark.parametrize("story", STORIES)
def test_the_label_of_a_threshold_stands_on_its_line(tmp_path: Path, story: str) -> None:
    """And just above its value."""
    drawn = 0
    for page, answer in _alerts(tmp_path / "data", STORIES[story][0]):
        for svg in charts(page):
            [line] = [one(g.tagged("line"), "line") for g in svg.having("class", "threshold")]
            for group in svg.having("class", "threshold-label"):
                label = one(group.tagged("text"), "text of a threshold")
                drawn += 1
                assert label.text() == f"> {answer['definition']['definition']['threshold']}"
                above = float(line.attrs["y1"]) - float(label.attrs["y"])
                assert 0 < above <= 8, above
                for scale in WIDTHS[view_box(svg)[2]]:
                    left, right = extent(label, scale)
                    # Over some of its line, also where the line is shorter than the words.
                    assert left <= float(line.attrs["x2"]) * scale, scale
                    assert float(line.attrs["x1"]) * scale <= right, scale
                    assert 0 <= left <= right <= view_box(svg)[2] * scale, scale
    assert drawn > 0


@pytest.mark.parametrize(
    ("last", "cause"),
    [(0.99, "defined check"), (0.5, "defined check"), (None, "removed check")],
    ids=["raised above the last sample", "lowered below it", "removed"],
)
def test_a_change_that_closed_the_alert_stands_at_the_last_sample_before_it(
    tmp_path: Path, last: float | None, cause: str
) -> None:
    [(page, answer)] = _alerts(tmp_path / "data", [(0.9, [0.1, 0.95, 0.96, 0.97]), (last, [])])
    closed = answer["closed"]
    assert (closed["cause"], closed["clock"], closed["at"]) == (cause, "wall", WALL)
    # The version that closed it judged none of the alert's samples: no line of its own.
    assert _lines(page) == [[(0.9, 2, 4)]] * 2


LAST_SAMPLE = "placed in audit order, at the group's last sample before it"


def _marks_of(page: Node, lsn: int) -> list[str]:
    """The titles of the strip's marks of a definition or a removal: what its record says, not a delivery."""
    marks = [
        "".join(title.children)
        for mark in page.by_id("strip").all(lambda node: node.classes() >= {"mark", "wall"})
        for title in mark.tagged("title")
    ]
    return [said for said in marks if f" · LSN {lsn} · " in said and "delivered" not in said]


@pytest.mark.parametrize("last", [0.99, None], ids=["raised above the last sample", "removed"])
def test_the_mark_of_a_change_that_closed_the_alert_says_what_it_stands_after(
    tmp_path: Path, last: float | None
) -> None:
    [(page, answer)] = _alerts(tmp_path / "data", [(0.9, [0.1, 0.95, 0.96, 0.97]), (last, [])])
    marks = _marks_of(page, answer["facts"][-1]["lsn"])
    assert marks
    for said in marks:
        assert said.endswith(LAST_SAMPLE)


def test_a_closing_by_a_drop_stands_at_the_last_sample_before_it(tmp_path: Path) -> None:
    """The drop is in wall time, 55 years after the samples. The series was seen until minute 4."""
    data = tmp_path / "data"
    with closing(open_disk_store(data, [hot()], Receipts(), lambda: WALL)) as store:
        for minute, value in enumerate([0.1, 0.95, 0.96, 0.97], 1):
            store.append(A, minute * MINUTE, value)
        store.drop_series(dict(A), "the host is gone")
    [(page, answer)] = _pages(data)
    closed = answer["closed"]
    assert (closed["cause"], closed["clock"], closed["at"]) == ("dropped series", "wall", WALL)
    assert _lines(page) == [[(0.9, 2, 4)]] * 2
    marks = _marks_of(page, closed["lsn"])
    assert len(marks) == 2  # in the wide strip and in the phone's
    for said in marks:
        assert "(dropped series)" in said
        assert said.endswith(LAST_SAMPLE)
