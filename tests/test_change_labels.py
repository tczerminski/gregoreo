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

from gregoreo.query.application.alert_page import CHART_WIDTH
from gregoreo.query.application.strips import episode_strip
from gregoreo.query.application.svg import plot_edges
from tests.board_tools import Node, charts, one, placement, tree, view_box
from tests.check_lives import MINUTE, Form, Shard, announced
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.test_chart_words import EPS, WIDTHS, extent, text_boxes
from tests.test_status_board import SCALES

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


def _told(data: Path, form: Form, story: str) -> Shard:
    shard = Shard(data, form)
    for threshold, values in STORIES[story]:
        shard.define("hot", threshold)
        if values:
            shard.samples(*values)
    return shard


@pytest.fixture
def alert(tmp_path: Path, form: Form, story: str) -> Node:
    """The page of the story's one alert."""
    shard = _told(tmp_path / "data", form, story)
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


def _change_places(svg: Node, scale: float) -> dict[str, float]:
    """Where each version of the lane begins, by the digits its label says, CSS px: a change
    stands where the band of its version does."""
    places = {}
    for band in svg.having("class", "band"):
        version = "".join(band.tagged("title")[0].children).split(" ")[0].rpartition("@")[2]
        share, offset = placement(one(band.tagged("rect"), "a band"), "x")
        places[version[:8]] = share * scale + offset
    return places


def _changes(svg: Node) -> list[Node]:
    return [
        one(mark.tagged("text"), "text of a change")
        for mark in svg.all(lambda node: "change" in node.classes())
        if mark.tagged("text")
    ]


@announced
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


@announced
@pytest.mark.parametrize(
    ("story", "minutes", "first", "second"),
    [
        # Both changes at one place, 172 before the edge: one label, left of it.
        pytest.param("two at one place", (3, 3), 800 - 172, 800 - 172, id="right edge"),
        # The first label right of its place, and no room for the second right of its own...
        pytest.param("three versions apart", (10, 19), 50, 222, id="right of a neighbour"),
        # ...or left of its own, by the right edge, where the two need twice the room.
        pytest.param("three versions apart", (10, 19), 407, 750, id="left, to a neighbour"),
    ],
)
def test_a_label_with_no_room_for_its_arrow_is_left_out(
    tmp_path: Path, form: Form, story: str, minutes: tuple[int, int], first: int, second: int
) -> None:
    """A label is 21 letters, `▲ ` among them: 151 px at most. On the narrowest screen of the
    wide layout, 672 px for 800 units, 172 units are 144 px: room for the versions, 137 px, and
    not for the arrow too. Each case has that room on one side of a change at least, so a label
    measured without its arrow would be drawn there, over the edge or the other label. One of
    the two has room. The left edge is no case: a label turns left only by the right edge, too
    far from it. `first` and `second` are where the changes stand, in units."""
    data = _told(tmp_path / "data", form, story).data
    with query_of(data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        found = live.alert("hot", episode["group_key"], episode["opened"]["lsn"])
    assert found is not None
    # The window that puts the two changes there.
    left, right = plot_edges(CHART_WIDTH)
    a, b = (minute * MINUTE for minute in minutes)
    unit = (b - a) / (second - first) if b > a else MINUTE / 60
    start = round(a - (first - left) * unit)
    end = round(start + (right - left) * unit)
    svg = tree(episode_strip(found, start, end, CHART_WIDTH, places={})).tagged("svg")[0]
    for scale in SCALES:
        boxes = sorted(extent(text, scale) for text in _changes(svg))
        assert all(low >= 0 and high <= CHART_WIDTH * scale for low, high in boxes), boxes
        assert all(high <= low for (_, high), (low, _) in itertools.pairwise(boxes)), boxes
    assert len(_changes(svg)) == 1


@announced
@pytest.mark.parametrize("story", STORIES)
def test_the_arrow_of_a_change_points_at_its_place_on_either_side(alert: Node, story: str) -> None:
    """A label stands right of its place, or left of it where the right has no room. The arrow is
    at the end that touches the place: at the other one it pointed as far before the change as the
    label is long, on a phone before the alert had fired."""
    turned = drawn = 0
    for svg, scale in _pictures(alert):
        places = _change_places(svg, scale)
        for label in _changes(svg):
            words = label.text()
            left, right = extent(label, scale)
            letter = (right - left) / len(words)
            place = places[words.replace("▲", "").strip().rpartition("@")[2]]
            drawn += 1
            if words.startswith("▲ @"):
                arrow = left, left + letter
            else:
                assert re.fullmatch(r"@[0-9a-f]{8}→@[0-9a-f]{8} ▲", words), words
                arrow = right - letter, right
                turned += 1
            near = min(abs(edge - place) for edge in arrow)
            assert near <= 1, (scale, words, arrow, place)
            # And the words are on the side of the arrow that has room for them.
            assert (left >= place - 1) is words.startswith("▲"), (scale, words)
    assert drawn > 0
    if story == "at the last sample":
        # Of the wide layout at three widths and of the phone's.
        assert turned == drawn == 4


@announced
@pytest.mark.parametrize("story", STORIES)
def test_no_label_of_a_change_stands_on_a_band_or_a_state(alert: Node) -> None:
    for svg, scale in _pictures(alert):
        lanes = []
        for group in svg.all(lambda node: bool(node.classes() & {"band", "seg"})):
            for rect in group.tagged("rect"):
                top = float(rect.attrs["y"])
                lanes.append((top, top + float(rect.attrs["height"])))
        assert lanes
        words = {label.text() for label in _changes(svg)}
        boxes = [box for box in text_boxes(svg, scale) if box[0] in words]
        assert len(boxes) == len(_changes(svg))
        for said, _, _, top, bottom in boxes:
            for above, below in lanes:
                assert bottom <= above + EPS or below <= top + EPS, (said, top, bottom)


@announced
@pytest.mark.parametrize("story", ["three versions apart"])
def test_changes_that_stand_apart_are_all_labelled(alert: Node) -> None:
    """On the wide strip. A phone has room for one of the two."""
    for svg, _ in _pictures(alert):
        if view_box(svg)[2] != max(WIDTHS):
            continue
        texts = [text.text() for text in _changes(svg)]
        assert len(texts) == 2
        # From the version that ran to the one that runs, eight digits of each.
        found = [re.search(r"@([0-9a-f]{8})→@([0-9a-f]{8})", text) for text in texts]
        assert found[0] is not None
        assert found[1] is not None
        assert found[0][2] == found[1][1]


@announced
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


@announced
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


@announced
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


@announced
@pytest.mark.parametrize("story", ["three versions apart"])
def test_versions_that_ran_for_long_are_all_labelled_on_the_wide_chart(alert: Node) -> None:
    [wide] = [svg for svg in charts(alert) if view_box(svg)[2] == max(WIDTHS)]
    texts = [label.text() for _, label in _threshold_marks(wide).values() if label is not None]
    assert texts == ["> 0.9", "> 0.8", "> 0.85"]
    # In the order of time, from left to right.
    ends = [placement(line, "x2")[1] for line, _ in _threshold_marks(wide).values()]
    assert ends == sorted(ends)
