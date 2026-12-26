"""The labels of a check's changes, and of its versions' thresholds, on an alert's page.

An alert that stays open through several definitions has a `▲ from→to` label for each on its
strip and a `> threshold` label for each on its chart. Two changes may stand close, or at one
place (two definitions with no sample between them), and a phone has room for few letters. So
each label is drawn where it is clear of the others and inside the picture, or is left out: its
words are whole in the title of the change's mark and of the version's line.

Read from the markup at each width a picture is shown at (tests/test_chart_words.py), no
browser. The widest screens stretch the pictures: a label keeps its letters' size and its
place moves.
"""

import itertools
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.board_tools import Node, charts, one, placement, tree, view_box
from tests.check_lives import Form, Shard, forms
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.test_chart_words import EPS, WIDTHS, extent, text_boxes

# What happens to one alert: (threshold, the samples under it). It opens at the second sample.
type Runs = list[tuple[float, list[float]]]
STORIES: dict[str, Runs] = {
    "three versions apart": [
        (0.9, [0.1, *[0.95] * 9]),
        (0.8, [0.96] * 9),
        (0.85, [*[0.97] * 9, 0.1]),
    ],
    "two at one place": [(0.9, [0.1, 0.95, 0.96]), (0.8, []), (0.85, [0.97, 0.1])],
    "a sample apart, after an hour": [
        (0.9, [0.1, *[0.95] * 60]),
        (0.8, [0.96]),
        (0.85, [0.97]),
        (0.7, [0.1]),
    ],
    "at the opening": [(0.9, [0.1, 0.95]), (0.8, [*[0.96] * 9, 0.1])],
    "at the last sample": [(0.9, [0.1, *[0.95] * 9]), (0.8, [])],
    "nine in a row": [
        (0.9, [0.1, 0.95]),
        *((round(0.8 - n / 100, 2), [0.96]) for n in range(8)),
        (0.5, [0.1]),
    ],
}


@pytest.fixture
def alert(tmp_path: Path, form: Form, story: str) -> Node:
    """The page of the story's one alert."""
    shard = Shard(tmp_path / "data", form)
    for threshold, values in STORIES[story]:
        shard.define("hot", threshold)
        if values:
            shard.samples(*values)
    with query_of(shard.data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        where = f"/alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"
        return tree(page_of(live, where))


def _pictures(page: Node) -> Iterator[tuple[Node, float]]:
    """Each layout of the strip, at each scale it is shown at."""
    for svg in page.by_id("strip").tagged("svg"):
        if "strip" in svg.classes():
            for scale in WIDTHS[view_box(svg)[2]]:
                yield svg, scale


def _changes(svg: Node) -> list[Node]:
    return [
        one(mark.tagged("text"), "text of a change")
        for mark in svg.all(lambda node: "change" in node.classes())
        if mark.tagged("text")
    ]


@forms
@pytest.mark.parametrize("story", STORIES)
def test_no_two_labels_of_changes_overlap_and_none_leaves_the_picture(alert: Node) -> None:
    seen = 0
    for svg, scale in _pictures(alert):
        texts = text_boxes(svg, scale)  # the versions' bands and the states among them
        for i, (a, al, ar, at, ab) in enumerate(texts):
            for b, bl, br, bt, bb in texts[i + 1 :]:
                apart = ar <= bl + EPS or br <= al + EPS or ab <= bt + EPS or bb <= at + EPS
                assert apart, (scale, f"{a!r} over {b!r}")
        width = view_box(svg)[2] * scale
        boxes = sorted(extent(text, scale) for text in _changes(svg))
        # The label takes half of a phone: in the middle there is room on neither side.
        assert boxes or view_box(svg)[2] != max(WIDTHS), scale
        assert all(left >= 0 and right <= width for left, right in boxes), (scale, boxes)
        for (_, right), (left, _) in itertools.pairwise(boxes):
            assert right <= left, (scale, boxes)
        seen += 1
    assert seen == 4  # the wide layout on a laptop and on two larger screens, and the phone's


@forms
@pytest.mark.parametrize("story", ["three versions apart"])
def test_changes_that_stand_apart_are_all_labelled(alert: Node) -> None:
    """On the wide strip. A phone has room for one of the two."""
    for svg, _ in _pictures(alert):
        if view_box(svg)[2] != max(WIDTHS):
            continue
        texts = [text.text() for text in _changes(svg)]
        assert len(texts) == 2
        # From the version that ran to the one that runs, eight digits of each.
        found = [re.fullmatch(r"▲ @([0-9a-f]{8})→@([0-9a-f]{8})", text) for text in texts]
        assert found[0] is not None
        assert found[1] is not None
        assert found[0][2] == found[1][1]


@forms
@pytest.mark.parametrize("story", STORIES)
def test_a_change_says_its_words_whole_whether_its_label_has_room_or_not(
    alert: Node, story: str
) -> None:
    changes = [
        f"threshold {before} → {after}"
        for (before, _), (after, _) in zip(STORIES[story], STORIES[story][1:], strict=False)
    ]
    for svg, _ in _pictures(alert):
        marks = svg.all(lambda node: node.classes() >= {"mark", "wall"})
        titles = ["".join(t.children) for mark in marks for t in mark.tagged("title")]
        for change in changes:
            assert any(change in title for title in titles), (change, titles)


@forms
@pytest.mark.parametrize("closed_by", ["sample", "nothing"])
def test_the_definition_that_opened_an_alert_is_no_change_of_it(
    tmp_path: Path, form: Form, closed_by: str
) -> None:
    """One version ran while it was open: no bands of versions, and no label of a change."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.85)
    shard.define("hot", 0.8)
    if closed_by == "sample":
        shard.samples(0.86, 0.1)
    with query_of(shard.data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        assert episode["opened"]["cause"] == "defined check"
        page = tree(page_of(live, f"/alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"))
    for svg, _ in _pictures(page):
        assert svg.having("class", "band") == []
        assert _changes(svg) == []


def _threshold_marks(svg: Node) -> dict[str, tuple[Node, Node | None]]:
    """The line of each version, and its label if one is drawn, by their title."""

    def _title(group: Node) -> str:
        [title] = group.tagged("title")
        return "".join(title.children)

    labels = {
        _title(group): one(group.tagged("text"), "text of a threshold")
        for group in svg.having("class", "threshold-label")
    }
    lines = {
        _title(group): one(group.tagged("line"), "line of a threshold")
        for group in svg.having("class", "threshold")
    }
    assert labels.keys() <= lines.keys()
    return {title: (line, labels.get(title)) for title, line in lines.items()}


@forms
@pytest.mark.parametrize("story", STORIES)
def test_the_label_of_a_threshold_stands_on_its_own_line(alert: Node, story: str) -> None:
    """Over the time its version ran, and just above its value: at the end of another's line it
    would name the wrong one."""
    drawn = 0
    for svg in charts(alert):
        for title, (line, label) in _threshold_marks(svg).items():
            if label is None:
                continue
            drawn += 1
            assert title.endswith(f"threshold {label.text().removeprefix('> ')}"), title
            above = float(line.attrs["y1"]) - float(label.attrs["y"])
            assert 0 < above <= 8, (title, above)
            for scale in WIDTHS[view_box(svg)[2]]:
                left, right = extent(label, scale)
                assert float(line.attrs["x1"]) * scale <= left, (title, scale)
                assert right <= float(line.attrs["x2"]) * scale, (title, scale)
    # Of nine versions a minute apart none ran long enough for its label.
    assert (drawn > 0) is (story != "nine in a row")


@forms
@pytest.mark.parametrize("story", ["three versions apart"])
def test_versions_that_ran_for_long_are_all_labelled_on_the_wide_chart(alert: Node) -> None:
    [wide] = [svg for svg in charts(alert) if view_box(svg)[2] == max(WIDTHS)]
    texts = [label.text() for _, label in _threshold_marks(wide).values() if label is not None]
    assert texts == ["> 0.9", "> 0.8", "> 0.85"]
    # In the order of time, from left to right.
    ends = [placement(line, "x2")[1] for line, _ in _threshold_marks(wide).values()]
    assert ends == sorted(ends)
