"""A change of a check is drawn where it happened, on an alert that stays open across it.

An alert's page draws a band for each version that ran while the alert was open, and that
version's threshold as a line over the chart. Both are in data time, and a config is not: its
place is the time of the last sample there was when it was applied, which its own transition
holds. Drawn a decision too early, a line lies over samples that another version judged, and
shows an alert that stays open for an hour under its own threshold.

A change that closes the alert makes no transition with a data time. It keeps the place of the
last decision before it.
"""

import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query.domain.episodes import group_key
from tests.board_tools import Node, tree
from tests.explain_store import GROUP_A, WALL, A, Receipts, hot
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store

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
        with open_disk_store(data, checks, Receipts(), lambda: WALL) as store:
            for value in values:
                now += MINUTE
                store.append(A, now, value)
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
    changes = [
        fact["lsn"]
        for fact in answer["facts"]
        if fact["kind"] == "transition" and fact["cause"] == "config"
    ]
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
    ("last", "bands"),
    [(0.99, 2), (None, 1)],
    ids=["raised above the last sample", "removed"],
)
def test_a_change_that_closed_the_alert_keeps_the_place_of_the_last_decision(
    tmp_path: Path, last: float | None, bands: int
) -> None:
    page, answer = _alert(tmp_path / "data", [(0.9, [0.1, 0.95, 0.96, 0.97]), (last, [])])
    assert (answer["closed"]["cause"], answer["closed"]["at"]) == ("removed", None)
    said = [title.split("data clock, ")[1] for title in _titles(page.by_id("strip"), "band")]
    # In the wide strip and in the phone's.
    assert said == ["1970-01-01T00:02:00Z to 1970-01-01T00:02:00Z"] * (2 * bands)
    assert _values(page) == [0.9, 0.99][:bands] * 2
