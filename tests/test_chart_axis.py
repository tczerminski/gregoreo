"""The chart's time axis has a tick at each event's time. The axis said only
where the chart starts and ends: a reader who saw FIRED at a dot had to
read its time off the hover readout or the dot's tooltip. Each event (a
decision with a dot, today; later kinds such as acked, escalated or a mute
window by the same rule) gets a tick on the axis, its time at the chart's
clock, beside the chart's start and end.

- **A tick per event.** Each x axis label is a `<g class="x-tick">` with one
  `<text>` and a `<title>`. Its `data-times` lists, ascending, the times
  (ms) it stands for: the chart's start (the first tick), its end (the
  last) and the events' times, each in exactly one tick.
- **A label says a decision's time, at its x.** A tick holding a decision
  is labelled with the earliest decision it holds: its HH:MM:SS, the label
  placed at that decision's x. Only a tick holding no decision says the
  start's time (at the start) or the end's (at the end). An event's time
  is what the axis is for; the start and end are bounded by the chart's
  edges already. A merge that labelled the start hid FIRED, the alert's
  own time (3 s after the start on the demo's cpu_high), at every width,
  and on a phone both of its decisions. The tooltip holds every time the
  tick stands for, whole (ISO 8601).
- **The date once, and again where the day changes.** The first label holds
  the date (YYYY-MM-DD) of the time it says. A later one holds a date only
  where the day of the time it says is not the one before it's. No other
  text of the chart holds a date.
- **Ticks that collide merge.** Two labels that would overprint each other
  are one tick, its times all in its `data-times` and its tooltip.
- **No overlap.** No text overprints another (tests/test_chart_words.py,
  `assert_no_text_overprints_another`): at 375 px and at the 1440, 1920
  and 2560 px screens (1368, 1824 and 2400 px of content).

The expected values are written by hand, from the stores' own data times.
"""

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.query.application.alert_page import (
    CHART_HEIGHT,
    CHART_WIDTH,
    PHONE_HEIGHT,
    PHONE_WIDTH,
)
from gregoreo.query.application.chart import ChartAnswer, Point
from gregoreo.query.application.svg import chart_svg
from tests.board_tools import Node, charts, placement, tree, view_box
from tests.hypothesis_profiles import examples
from tests.test_chart_words import THRESHOLD, assert_no_text_overprints_another, episode_points
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

DATE = re.compile(r"\d{4}-\d{2}-\d{2}(?!T)")
"""A date on screen: YYYY-MM-DD, not the start of an ISO time (those stay in
tooltips, tests/test_svg.py)."""


def _iso(t: int) -> str:
    return datetime.fromtimestamp(t // 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _day(t: int) -> str:
    return _iso(t)[:10]


def _clock(t: int) -> str:
    return _iso(t)[11:19]


def x_ticks(svg: Node) -> list[Node]:
    return [g for g in svg.tagged("g") if "x-tick" in g.classes()]


def tick_times(tick: Node) -> list[int]:
    return [int(t) for t in tick.attrs["data-times"].split()]


def _label(tick: Node) -> str:
    [text] = tick.tagged("text")
    return text.text()


def _tooltip(tick: Node) -> str:
    titles = [c for c in tick.children if isinstance(c, Node) and c.tag == "title"]
    assert len(titles) == 1, tick.attrs
    return "".join(c for c in titles[0].children if isinstance(c, str))


def shown_at(tick: Node, events: set[int], start: int, end: int) -> int:
    """The time a tick's label says: its earliest decision's, else the
    start's, else the end's."""
    held = [t for t in tick_times(tick) if t in events]
    if held:
        return min(held)
    return start if start in tick_times(tick) else end


GUTTER, MARGIN = 40.0, 4.0
"""The chart's plot runs from GUTTER to its width less MARGIN, units (room
for the y ticks' numbers on the left; query/application/svg.py)."""
AT = 0.5
"""How far a label's x may stand from its time's, CSS px."""


def plot_x(t: int, start: int, end: int, width: float) -> float:
    """Where data time `t` stands on a chart `width` units wide over
    [start, end), units."""
    return GUTTER + (t - start) * (width - GUTTER - MARGIN) / (end - start)


def assert_the_axis_ticks(svg: Node, events: list[int], said: object) -> None:
    """`svg`'s x axis: a tick per event, its start and its end, each time in
    one tick, each label its time and the date where the day changes, each
    tooltip its times whole; no date in any other text."""
    start, end = int(svg.attrs["data-start"]), int(svg.attrs["data-end"])
    ticks = x_ticks(svg)
    assert ticks, (said, "no tick on the axis")
    times = [t for tick in ticks for t in tick_times(tick)]
    assert times == sorted({start, end, *events}), (said, times, sorted({start, end, *events}))
    assert start in tick_times(ticks[0]), (said, times)
    assert end in tick_times(ticks[-1]), (said, times)
    day = None
    width = view_box(svg)[2]
    scales = (1.0,) if width == PHONE_WIDTH else (1368 / 800, 1824 / 800, 2400 / 800)
    for i, tick in enumerate(ticks):
        label, tooltip = _label(tick), _tooltip(tick)
        for t in tick_times(tick):
            assert _iso(t) in tooltip, (said, label, _iso(t), tooltip)
        shown = shown_at(tick, set(events), start, end)
        assert _clock(shown) in label, (said, i, label, _clock(shown))
        [text] = tick.tagged("text")
        anchor, offset = placement(text, "x")
        due = plot_x(shown, start, end, width)
        for scale in scales:
            gap = abs(anchor * scale + offset - due * scale)
            assert gap <= AT, (said, i, label, scale, "not at its time's x", gap)
        dates = DATE.findall(label)
        if _day(shown) == day:
            assert dates == [], (said, i, label, "the day has not changed")
        else:
            assert dates == [_day(shown)], (said, i, label, _day(shown))
        day = _day(shown)
    on_ticks = {id(t) for tick in ticks for t in tick.tagged("text")}
    for text in svg.tagged("text"):
        if id(text) not in on_ticks:
            assert not DATE.search(text.text()), (said, text.text())


def event_times(evidence: Mapping[str, Any]) -> list[int]:
    """An episode's events on its chart: each decision with a finite input,
    a dot (query/application/pages.py)."""
    return [
        s["timestamp"]
        for row in evidence["facts"]
        if row["kind"] == "transition"
        for s in row["inputs"]
        if isinstance(s["value"], int | float)
    ]


def test_an_alert_pages_axis_has_a_tick_at_each_decision(board: Board) -> None:  # noqa: F811
    """Every alert page of the board, wide and phone: a tick at each decision
    with a dot, beside the start and the end; merged where labels would
    collide; nothing overprints another."""
    merged = 0
    for i, alert in enumerate(board.alerts):
        events = event_times(alert["evidence"])
        assert events, (i, alert["check"])
        for svg in charts(tree(alert["html"])):
            said = (i, alert["check"], view_box(svg)[2])
            assert_the_axis_ticks(svg, events, said)
            assert_no_text_overprints_another(svg, said)
            merged += any(len(tick_times(t)) > 1 for t in x_ticks(svg))
    assert merged, "a tick on the board stands for more than one time"


def test_a_one_day_chart_says_its_date_once(board: Board) -> None:  # noqa: F811
    """The board's episodes each lie within one day (2024-12-12): the date is
    on the first tick, and nowhere else on the chart."""
    for i, alert in enumerate(board.alerts):
        for svg in charts(tree(alert["html"])):
            start, end = int(svg.attrs["data-start"]), int(svg.attrs["data-end"])
            assert _day(start) == _day(end) == "2024-12-12", (i, _iso(start), _iso(end))
            found = [d for t in svg.tagged("text") for d in DATE.findall(t.text())]
            assert found == ["2024-12-12"], (i, alert["check"], found)
            assert DATE.search(_label(x_ticks(svg)[0])), (i, _label(x_ticks(svg)[0]))


def _labelled_at(svg: Node, t: int) -> Node:
    """The one tick whose label says `t`'s time, standing at `t`'s x."""
    start, end = int(svg.attrs["data-start"]), int(svg.attrs["data-end"])
    found = [tick for tick in x_ticks(svg) if t in tick_times(tick)]
    assert len(found) == 1, [tick_times(tick) for tick in x_ticks(svg)]
    [tick] = found
    assert _clock(t) in _label(tick), (_label(tick), _clock(t))
    [text] = tick.tagged("text")
    anchor, offset = placement(text, "x")
    width = view_box(svg)[2]
    assert abs(anchor + offset - plot_x(t, start, end, width)) <= AT, (anchor, offset)
    return tick


def test_every_alert_pages_axis_says_when_it_fired(board: Board) -> None:  # noqa: F811
    """The opening is the episode's own time, the one its page is headed
    by: on every alert page of the board, wide and phone, a tick's label
    says it, at the opening's x. The opening is its episode's first
    decision, so whatever it merged with, its tick says it."""
    for alert in board.alerts:
        opened = alert["evidence"]["opened"]["at"]
        for svg in charts(tree(alert["html"])):
            _labelled_at(svg, opened)


THREE_SECONDS = 1_734_000_003_000
"""2024-12-12T10:40:03Z: the opening, 3 s after the chart's start."""


@pytest.fixture(scope="module")
def three_seconds_in(tmp_path_factory: pytest.TempPathFactory) -> Board.Alert:
    """The alert page of an episode that fired 3 s after its chart starts, as
    `query` serves it (the demo's cpu_high fired 2.5 s after its start):
    `hot` (0.9) on host a, below the threshold at 10:40:00 (the chart's
    start, 3 s before the opening), above it from 10:40:03, back below at
    10:40:09. The chart ends half the episode after it, at 10:40:12. The
    start's label and the opening's would cross at the least width (672
    px), so the two are one tick, on the wide chart and on the phone."""
    from gregoreo.query import open_live_shard
    from tests.explain_store import WALL, A, Receipts, hot, shard_config
    from tests.stores import open_disk_store
    from tests.test_status_board import Board

    data = tmp_path_factory.mktemp("three-seconds") / "data"
    clock = iter(range(WALL, WALL + 1_000_000, 1_000))
    samples = [(-3, 0.3), (0, 0.95), (2, 0.95), (4, 0.95), (6, 0.2), (9, 0.3), (12, 0.3)]
    written = {"a": [(THREE_SECONDS + s * SECOND, v) for s, v in samples]}
    with open_disk_store(data, [hot()], Receipts(), lambda: next(clock)) as store:
        for at, value in written["a"]:
            store.append(A, at, value)
    with open_live_shard(data, shard_config(hot())) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        assert live.shard()["reader"]["caught_up"]
        [alert] = Board(written, live).alerts
    return alert


def test_a_decision_3_s_after_the_start_is_labelled_at_its_dot(
    three_seconds_in: Mapping[str, Any],
) -> None:
    """FIRED at 10:40:03, 3 s after the start: the label says 10:40:03,
    dated (the first label), at FIRED's x: 229 of 800 units on the wide
    chart (40 + 3/12 of its 756-unit plot), 114.75 of 343 on the phone's
    (40 + 3/12 of 299). The start, 10:40:00, is said only in the tick's
    tooltip. Both decisions are labelled on the phone too."""
    resolved = THREE_SECONDS + 6 * SECOND
    events = [THREE_SECONDS, resolved]
    assert sorted(set(event_times(three_seconds_in["evidence"]))) == events
    wide, narrow = charts(tree(three_seconds_in["html"]))
    for svg, x in ((wide, 229.0), (narrow, 114.75)):
        said = view_box(svg)[2]
        assert int(svg.attrs["data-start"]) == THREE_SECONDS - 3 * SECOND, svg.attrs
        assert int(svg.attrs["data-end"]) == THREE_SECONDS + 9 * SECOND, svg.attrs
        assert_the_axis_ticks(svg, events, said)
        assert_no_text_overprints_another(svg, said)
        tick = _labelled_at(svg, THREE_SECONDS)
        assert DATE.findall(_label(tick)) == ["2024-12-12"], _label(tick)
        assert "10:40:03" in _label(tick), _label(tick)
        assert "2024-12-12T10:40:00Z" in _tooltip(tick), _tooltip(tick)
        assert "10:40:00" not in _label(tick), _label(tick)
        [text] = tick.tagged("text")
        anchor, offset = placement(text, "x")
        assert abs(anchor + offset - x) <= AT, (said, anchor, offset, x)
        assert "10:40:09" in " ".join(_label(t) for t in x_ticks(svg)), said


MIDNIGHT = 1_734_048_000_000
"""2024-12-13T00:00:00Z."""
SECOND = 1_000


@pytest.fixture(scope="module")
def over_midnight(tmp_path_factory: pytest.TempPathFactory) -> Board.Alert:
    """The alert page of an episode that fired at 00:00:20 and resolved at
    00:03:40, 200 s later (data time), as `query` serves it: `hot` (0.9) on
    host a, a sample below the threshold at 23:57:20 the day before (the
    chart's start, 180 s before the opening), above it from 00:00:20, back
    below at 00:03:40. The chart ends half the episode after it, at
    00:05:20. The spacing leaves each label room at the least width (672 px
    of a 720 px screen): the start's and the opening's, dated, 33 px apart,
    the resolve's and the end's 9 px or more, with a clock word on the end's."""
    from gregoreo.query import open_live_shard
    from tests.explain_store import WALL, A, Receipts, hot, shard_config
    from tests.stores import open_disk_store
    from tests.test_status_board import Board

    data = tmp_path_factory.mktemp("midnight") / "data"
    clock = iter(range(WALL, WALL + 1_000_000, 1_000))
    samples = [(-160, 0.3), (20, 0.95), (80, 0.95), (140, 0.95), (200, 0.95), (220, 0.2)]
    samples += [(320, 0.3), (400, 0.3)]
    written = {"a": [(MIDNIGHT + s * SECOND, v) for s, v in samples]}
    with open_disk_store(data, [hot()], Receipts(), lambda: next(clock)) as store:
        for at, value in written["a"]:
            store.append(A, at, value)
    with open_live_shard(data, shard_config(hot())) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        assert live.shard()["reader"]["caught_up"]
        [alert] = Board(written, live).alerts
    return alert


def test_a_tick_where_the_day_changes_says_its_date(over_midnight: Mapping[str, Any]) -> None:
    """At every width, the tick rules: a tick's label says its date where its
    day is not the one before it's. On the wide chart the ticks are by
    hand: the start (2024-12-12), the opening (2024-12-13: the day
    changed), the resolve and the end. On the phone, whose labels collide
    at its least width, they merge, and the rules still hold."""
    events = [MIDNIGHT + 20 * SECOND, MIDNIGHT + 220 * SECOND]
    assert sorted(set(event_times(over_midnight["evidence"]))) == events
    wide, narrow = charts(tree(over_midnight["html"]))
    for svg in (wide, narrow):
        said = view_box(svg)[2]
        assert_the_axis_ticks(svg, events, said)
        assert_no_text_overprints_another(svg, said)
    found = [d for t in wide.tagged("text") for d in DATE.findall(t.text())]
    assert found == ["2024-12-12", "2024-12-13"], found
    got = [(tick_times(t), DATE.findall(_label(t)), _label(t)) for t in x_ticks(wide)]
    expected = [
        ([1_734_047_840_000], ["2024-12-12"], "23:57:20"),
        ([1_734_048_020_000], ["2024-12-13"], "00:00:20"),
        ([1_734_048_220_000], [], "00:03:40"),
        ([1_734_048_320_000], [], "00:05:20"),
    ]
    assert [(times, dates) for times, dates, _ in got] == [(t, d) for t, d, _ in expected], got
    for (_, _, label), (_, _, clock) in zip(got, expected, strict=True):
        assert clock in label, (label, clock)
    tooltips = [_tooltip(t) for t in x_ticks(wide)]
    for tooltip, whole in zip(
        tooltips,
        [
            "2024-12-12T23:57:20Z",
            "2024-12-13T00:00:20Z",
            "2024-12-13T00:03:40Z",
            "2024-12-13T00:05:20Z",
        ],
        strict=True,
    ):
        assert whole in tooltip, (tooltip, whole)


T = 1_734_000_000_000
"""2024-12-12T10:40:00Z."""


def test_ticks_that_would_collide_merge_into_one_with_every_time_in_its_tooltip() -> None:
    """A FIRED and a RESOLVED a second apart in a 1000 s window: their labels
    would overprint each other at every width, so they are one tick, which
    stands for both times, says the earlier, and lists both, whole, in its
    tooltip. A third decision 200 s later keeps its own tick."""
    window: ChartAnswer = {
        "series": None,
        "start": T,
        "end": T + 1_000 * SECOND,
        "points": [(T + i * 10 * SECOND, 0.5 + 0.5 * (i % 2)) for i in range(100)],
        "beyond_retention": False,
        "note": None,
    }
    markers = [
        (T + 500 * SECOND, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
        (T + 501 * SECOND, 0.95, "ok", "LSN 2 · decision FIRING -> OK"),
        (T + 700 * SECOND, 0.95, "firing", "LSN 3 · decision OK -> FIRING"),
    ]
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
        svg = tree(chart_svg(window, width, height, markers=markers)).tagged("svg")[0]
        events = [t for t, *_ in markers]
        assert_the_axis_ticks(svg, events, width)
        assert_no_text_overprints_another(svg, width)
        [pair] = [t for t in x_ticks(svg) if T + 500 * SECOND in tick_times(t)]
        assert T + 501 * SECOND in tick_times(pair), (width, tick_times(pair))
        tooltip = _tooltip(pair)
        assert "2024-12-12T10:48:20Z" in tooltip, tooltip
        assert "2024-12-12T10:48:21Z" in tooltip, tooltip
        if width == CHART_WIDTH:
            assert tick_times(pair) == [T + 500 * SECOND, T + 501 * SECOND], tick_times(pair)
            assert "10:48:20" in _label(pair), _label(pair)
            [alone] = [t for t in x_ticks(svg) if T + 700 * SECOND in tick_times(t)]
            assert tick_times(alone) == [T + 700 * SECOND], tick_times(alone)
            assert "10:51:40" in _label(alone), _label(alone)


# The generated episodes of tests/test_chart_words.py, their window placed
# either on a day of its own or across a midnight (its 1000 ms from 500 ms
# before 2024-12-13T00:00:00Z): every tick rule and no overlap, at both
# layouts.


@settings(deadline=None, max_examples=examples(60))
@given(episode_points(), st.sampled_from([0, MIDNIGHT - 500]))
def test_a_generated_episodes_axis_ticks_each_event_and_no_label_overprints_another(
    episode: tuple[list[Any], bool, int], offset: int
) -> None:
    markers, open_end, last = episode
    markers = [(t + offset, v, s, title) for t, v, s, title in markers]
    crosses = offset and any(t >= MIDNIGHT for t, *_ in markers)
    event("decisions across a midnight" if crosses else "decisions on one day")
    drawn = [
        (t + offset, 0.95 if any(m[0] <= t + offset for m in markers) else 0.5)
        for t in range(0, last + 1, 7)
    ]
    drawn += [(m[0], m[1]) for m in markers]
    points: list[Point] = sorted({t: (t, v) for t, v in drawn}.values())
    window: ChartAnswer = {
        "series": None,
        "start": offset,
        "end": offset + 1000,
        "points": points,
        "beyond_retention": False,
        "note": None,
    }
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
        html = chart_svg(
            window,
            width,
            height,
            thresholds=[(offset, offset + 1000, THRESHOLD, "threshold 0.9")],
            markers=markers,
            shade=(markers[0][0], markers[-1][0]),
            open_end=open_end,
        )
        svg = tree(html).tagged("svg")[0]
        said = (width, offset, markers)
        assert_the_axis_ticks(svg, [t for t, *_ in markers], said)
        assert_no_text_overprints_another(svg, said)
        event(f"{len(x_ticks(svg))} ticks at {width}")
