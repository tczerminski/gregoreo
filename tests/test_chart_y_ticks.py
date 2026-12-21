"""A chart's y ticks' numbers stay in the gutter left of the plot.

The phone's chart drew `0.8985` from x −5.9 to 37: a generated episode (one
FIRED at 0.8984375 under the threshold 0.9, nothing else) gave a range so
narrow that its round step, 0.0005, needed four decimals, and the number
ran out of the picture. Any label longer than the gutter holds does: a
series near 1.5e9 (bytes) ticks `1500000000`, one near 0.0012 (seconds)
ticks `0.0012`.

- **In the gutter, at both scales.** Every y tick's text lies inside the
  picture and inside the gutter (its right edge no further than the plot's
  left edge, `GUTTER` units), with the picture at the least scale it is
  shown at (672 / 800: a 720 px screen's wide chart, a 320 px phone's
  288 / 343) and the most (3), and at the widths the pages show it at.
  The tick's text is drawn 3 units left of the plot, 11 px at an advance
  of 0.65 em: at the least scale the gutter holds four characters.
- **A tick says its value, exactly.** Each tick's text is its value
  (`data-tick-y`, a decimal): written whole (`0.95`, `2500`) or with an SI
  prefix, k, M, G, T, P or E above, m, µ, n or p below (`1.5G`, `250m`), so
  `1500000000` fits as `1.5G`. A tick's text never rounds its value: a
  label that cannot say its tick's value in the room is a coarser step.
- **At least two ticks, a round step apart** (tests/test_status_board.py,
  `test_the_charts_y_ticks_are_round_numbers`), for every chart whose
  values are 0 or between 1e-12 and 1e18 in size: the step is the
  smallest round one (1, 2, 2.5 or 5 times a power of ten) whose ticks'
  texts all fit, and the y range grows to two such ticks where fewer fall
  in it. Beyond that range a chart may draw fewer, but no text leaves the
  gutter.

Why a coarser step, and not a wider gutter or fewer digits: the gutter is
the strip's too (query/application/svg.py, `plot_edges`): a chart and the strip
under it start their time at one x, on every chart of a page, and a gutter
sized per chart breaks that and still holds no 1e300. Fewer digits would
round a tick away from its gridline (`0.8985` said `0.899`, 0.0005 off its
line): the number on a line is the line's value. A coarser step keeps both,
at the cost of fewer ticks on a very narrow range (the FIRED at 0.8984375
reads against ticks 0.8 and 0.9, its dot and its title saying its value).
"""

import itertools
import math
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st

from gregoreo.query.application.alert_page import (
    CHART_HEIGHT,
    CHART_WIDTH,
    PHONE_HEIGHT,
    PHONE_WIDTH,
)
from gregoreo.query.application.chart import Point
from gregoreo.query.application.svg import chart_svg
from tests.board_tools import Node, charts, tree, view_box
from tests.hypothesis_profiles import examples
from tests.test_chart_words import (
    THRESHOLD,
    WIDTHS,
    assert_no_text_overprints_another,
    chart_window,
    episode_points,
    extent,
)
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

GUTTER = 40.0
"""The plot's left edge, units (query/application/svg.py): the y ticks' room."""
CONTRACT_SCALES = (672 / 800, 3.0)
"""The least and the most a picture is stretched (chart_text.py)."""
EPS = 0.01

PREFIXES = {
    "E": 18,
    "P": 15,
    "T": 12,
    "G": 9,
    "M": 6,
    "k": 3,
    "m": -3,
    "µ": -6,
    "n": -9,
    "p": -12,
}
"""The SI prefixes a tick may end in, and the power of ten each stands for."""


def tick_value(text: str) -> Decimal:
    """The value a tick's text says: a decimal, whole or SI-prefixed."""
    power = PREFIXES.get(text[-1:])
    number = text[:-1] if power is not None else text
    assert number, f"not a number: {text!r}"
    assert number[-1:].isdigit(), f"not a number: {text!r}"
    return Decimal(number).scaleb(power or 0)


def y_ticks(svg: Node) -> list[Node]:
    return [t for t in svg.tagged("text") if "tick" in t.classes() and "data-tick-y" in t.attrs]


def assert_y_ticks_in_the_gutter(svg: Node, said: object) -> None:
    """Every y tick inside the picture (across, and from top to bottom: a
    tick off the y range drew past it) and the gutter, at the contract's
    scales and those the pages show the picture at."""
    width = view_box(svg)[2]
    height = float(svg.attrs["height"])
    for tick in y_ticks(svg):
        y = float(tick.attrs["y"])
        assert y - 0.8 * 11 >= -EPS, (said, tick.text(), y)
        assert y + 0.2 * 11 <= height + EPS, (said, tick.text(), y)
        for scale in (*CONTRACT_SCALES, *WIDTHS[width]):
            left, right = extent(tick, scale)
            assert left >= -EPS, (said, scale, tick.text(), "past the picture's edge", left)
            assert right <= GUTTER * scale + EPS, (said, scale, tick.text(), "over the plot", right)


def form(text: str) -> str:
    """A tick text's form: its SI prefix, or "" for a number written whole."""
    return text[-1] if text[-1:] in PREFIXES else ""


def assert_y_ticks_say_their_values(svg: Node, said: object) -> list[Decimal]:
    """Each tick's text is its value, exactly, and every tick of the axis is
    written in one form: all whole, or all with one SI prefix (0 is 0 in
    any: `-1k 0 1k`)."""
    forms = {form(t.text()) for t in y_ticks(svg) if t.text() != "0"}
    assert len(forms) <= 1, (said, [t.text() for t in y_ticks(svg)], "two forms on one axis")
    values = []
    for tick in y_ticks(svg):
        value = Decimal(tick.attrs["data-tick-y"])
        assert tick_value(tick.text()) == value, (said, tick.text(), value)
        values.append(value)
    return values


def assert_two_round_ticks(values: list[Decimal], said: object) -> None:
    from tests.test_status_board import is_round_step

    assert len(values) >= 2, (said, values)
    ordered = sorted(values)
    steps = {b - a for a, b in itertools.pairwise(ordered)}
    assert len(steps) == 1, (said, steps)
    [step] = steps
    assert is_round_step(step), (said, step)


def _chart(values: list[float], width: int, height: int, threshold: float | None = None) -> Node:
    points: list[Point] = [(i * 10, v) for i, v in enumerate(values)]
    window = chart_window(0, max(len(values), 1) * 10, points)
    thresholds = [] if threshold is None else [(0, window["end"], threshold, "threshold")]
    return tree(chart_svg(window, width, height, thresholds=thresholds)).tagged("svg")[0]


LAYOUTS = ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT))


# The generated episode that ran out of the phone's picture, whole.


def test_the_fired_at_0_8984375_episodes_y_ticks_stay_in_the_gutter() -> None:
    markers = [(0, 0.8984375, "firing", "LSN 1 · decision to firing")]
    window = chart_window(0, 1000, [(0, 0.8984375)])
    for width, height in LAYOUTS:
        html = chart_svg(
            window,
            width,
            height,
            thresholds=[(0, 1000, THRESHOLD, "threshold 0.9")],
            markers=markers,
            shade=(0, 0),
            open_end=True,
        )
        svg = tree(html).tagged("svg")[0]
        assert_y_ticks_in_the_gutter(svg, width)
        assert_two_round_ticks(assert_y_ticks_say_their_values(svg, width), width)
        assert_no_text_overprints_another(svg, width)


# The widest numbers a round step makes: a narrow range near a long value,
# a large value, a small one, a negative one.

WIDE = {
    "a FIRED just under 0.9": ([0.8984375, 0.9], 0.9),
    "0.9 and a hair above": ([0.9, 0.9000001], None),
    "bytes near 1.5e9": ([1.5e9, 1.52e9, 1.61e9], None),
    "bytes near 1e15": ([1e15, 1.0003e15], None),
    "a negative five-digit": ([-12345.6, -12345.5], None),
    "seconds near 0.0012": ([0.00012, 0.00013], None),
    "a six-digit value, a hundredth apart": ([123456.7, 123456.71], None),
    "both sides of 0, a nano each": ([-1e-9, 1e-9], None),
    "0 to 1": ([0.0, 1.0], 0.9),
    "minus a quarter to 0.125": ([-0.25, 0.125], None),
    "one value": ([0.925], None),
}


@pytest.mark.parametrize("name", list(WIDE))
def test_the_widest_numbers_a_round_step_makes_stay_in_the_gutter(name: str) -> None:
    values, threshold = WIDE[name]
    for width, height in LAYOUTS:
        svg = _chart(values, width, height, threshold)
        assert_y_ticks_in_the_gutter(svg, (name, width))
        assert_two_round_ticks(assert_y_ticks_say_their_values(svg, (name, width)), (name, width))


@pytest.mark.parametrize("values", [[1e300, 1.1e300], [-1e300, -1.1e300], [5e-324, 1e-323]])
def test_values_beyond_the_contracts_range_still_keep_every_tick_in_the_gutter(
    values: list[float],
) -> None:
    for width, height in LAYOUTS:
        svg = _chart(values, width, height)
        assert_y_ticks_in_the_gutter(svg, (values, width))
        assert_y_ticks_say_their_values(svg, (values, width))


# Every range: a value of any size in the contract's range, any sign, and a
# span from a billionth of it to ten times it.


@st.composite
def _ranges(draw: st.DrawFn) -> list[float]:
    power = draw(st.integers(-12, 17))
    base = draw(st.floats(1.0, 9.999)) * 10.0**power * draw(st.sampled_from([1, -1]))
    span = abs(base) * 10.0 ** draw(st.integers(-9, 1)) * draw(st.floats(0.1, 1.0))
    extra = draw(st.lists(st.floats(0.0, 1.0), min_size=0, max_size=4))
    return [base, base + span, *(base + span * f for f in extra)]


@settings(deadline=None, max_examples=examples(200))
@given(_ranges())
@example([0.8984375, 0.9])
@example([-0.0025, -0.0015])
@example([123456.7, 123456.71])
def test_every_ranges_y_ticks_stay_in_the_gutter_and_say_their_values(values: list[float]) -> None:
    assert all(math.isfinite(v) for v in values), values
    for width, height in LAYOUTS:
        svg = _chart(values, width, height)
        said = (values, width)
        assert_y_ticks_in_the_gutter(svg, said)
        ticks = assert_y_ticks_say_their_values(svg, said)
        assert_two_round_ticks(ticks, said)
        widest = max(len(t.text()) for t in y_ticks(svg))
        event(f"widest tick text {widest} characters")
        event("an SI prefix" if any(t.text()[-1] in PREFIXES for t in y_ticks(svg)) else "plain")


@settings(deadline=None, max_examples=examples(60))
@given(episode_points())
@example(([(0, 0.8984375, "firing", "LSN 1 · decision to firing")], True, 0))
def test_every_generated_episodes_y_ticks_stay_in_the_gutter(
    episode: tuple[list[Any], bool, int],
) -> None:
    """The generated episodes of tests/test_chart_words.py, at the contract's
    scales (that test measures the pages' widths)."""
    markers, open_end, last = episode
    points: list[Point] = [
        (t, 0.95 if any(m[0] <= t for m in markers) else 0.5) for t in range(0, last + 1, 7)
    ]
    points += [(m[0], m[1]) for m in markers]
    points = sorted({t: (t, v) for t, v in points}.values())
    window = chart_window(0, 1000, points)
    for width, height in LAYOUTS:
        html = chart_svg(
            window,
            width,
            height,
            thresholds=[(0, 1000, THRESHOLD, "threshold 0.9")],
            markers=markers,
            shade=(markers[0][0], markers[-1][0]),
            open_end=open_end,
        )
        svg = tree(html).tagged("svg")[0]
        assert_y_ticks_in_the_gutter(svg, (width, markers))
        assert_two_round_ticks(assert_y_ticks_say_their_values(svg, width), width)
        event(f"widest tick text {max(len(t.text()) for t in y_ticks(svg))} characters")


def test_every_alert_pages_y_ticks_stay_in_the_gutter(board: Board) -> None:  # noqa: F811
    for alert in board.alerts:
        for svg in charts(tree(alert["html"])):
            said = (alert["check"], view_box(svg)[2])
            assert_y_ticks_in_the_gutter(svg, said)
            assert_two_round_ticks(assert_y_ticks_say_their_values(svg, said), said)


# One axis, one form.

ONE_FORM = {
    "the FIRED at 0.8984375 under 0.9": ([0.8984375], 0.9, ["899m", "900m"]),
    "0 to 1": ([0.0, 1.0], 0.9, ["0", "0.5", "1"]),
    "bytes near 1.5e9": ([1.5e9, 1.52e9, 1.61e9], None, ["1.5G", "1.6G"]),
    "9000 to 11000": ([9000.0, 11000.0], None, ["9k", "10k", "11k"]),
    "900 to 1100": ([900.0, 1100.0], None, ["900", "1000", "1100"]),
}
"""Ranges whose finest fitting step had texts in two forms (`899m` beside
`0.9`, `9000` beside `10k`), and two that are whole throughout, with the
ticks the rule gives, worked out by hand: the finest round step whose
ticks all fit four characters in one form, whole tried first."""


@pytest.mark.parametrize("name", list(ONE_FORM))
def test_one_axis_writes_its_ticks_in_one_form(name: str) -> None:
    values, threshold, texts = ONE_FORM[name]
    for width, height in LAYOUTS:
        svg = _chart(values, width, height, threshold)
        assert [t.text() for t in y_ticks(svg)] == texts, (name, width)
        assert_y_ticks_in_the_gutter(svg, (name, width))
        assert_two_round_ticks(assert_y_ticks_say_their_values(svg, name), name)


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("0.95", "0.95"),
        ("2500", "2500"),
        ("1.5G", "1500000000"),
        ("250m", "0.25"),
        ("-2k", "-2000"),
        ("1µ", "0.000001"),
    ],
)
def test_the_oracle_reads_a_ticks_text(text: str, value: str) -> None:
    assert tick_value(text) == Decimal(value)
