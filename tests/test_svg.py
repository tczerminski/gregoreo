"""The page's pictures: the palette and its contrast, the decimation that keeps
a chart the size of its pixels, and the chart itself (svg.py)."""

import math
import random
import re

from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo.query.adapters.http.static_files import DIRECTORY
from gregoreo.query.application import svg
from gregoreo.query.application.chart import ChartAnswer, Point
from gregoreo.query.application.facts import LabelsObject
from gregoreo.query.application.svg import (
    BACKGROUND,
    GREEN,
    HATCHED,
    INFO,
    MUTED,
    NEUTRAL_HUES,
    PANEL,
    PROBLEM,
    RED,
    STATE_COLOURS,
    TEXT,
    YELLOW,
    chart_svg,
    decimate,
    esc,
    finite_runs,
    segment,
)
from tests.board_tools import css_blocks, tree
from tests.page_tools import segments, structure
from tests.test_status_board import contrast

AA = 4.5

# Contrast: every text colour on the backgrounds it sits on, and the dark
# background as text on every fill that carries words.


def _link() -> str:
    """The links' colour: the token the stylesheet's `a` rule names."""
    css = (DIRECTORY / "shard.css").read_text()
    [body] = [b for head, b in css_blocks(css) if head == ["a"]]
    [name] = re.findall(r"(?<![-\w])color:\s*var\(--([\w-]+)\)", body)
    [value] = re.findall(rf"--{name}:\s*(#[0-9a-fA-F]{{6}})", css)
    assert isinstance(value, str)
    return value


def test_every_text_colour_meets_wcag_aa_on_the_dark_backgrounds() -> None:
    texts = [TEXT, MUTED, *STATE_COLOURS.values(), PROBLEM, INFO, _link(), *NEUTRAL_HUES]
    for colour in texts:
        for background in (BACKGROUND, PANEL):
            assert contrast(colour, background) >= AA, (colour, background)


def test_dark_text_meets_wcag_aa_on_every_filled_colour() -> None:
    for fill in [*STATE_COLOURS.values(), *NEUTRAL_HUES, PROBLEM, MUTED]:
        assert contrast(BACKGROUND, fill) >= AA, fill


def test_contrast_is_the_wcag_formula() -> None:
    assert contrast("#000000", "#ffffff") == 21.0
    assert contrast("#ffffff", "#000000") == 21.0
    assert contrast("#777777", "#777777") == 1.0
    assert round(contrast("#ff6b8b", "#0b1020"), 2) == 6.97
    # The lightest grey that meets AA on white, 4.54:1 in WCAG's own
    # examples: it pins the exponent, 2.4 (2.2, a gamma, gives 4.06).
    assert round(contrast("#767676", "#ffffff"), 2) == 4.54
    # A channel of 10/255 lies on the formula's linear segment (at or under
    # 0.03928), which the pairs above never reach. Four decimals, because the
    # two segments nearly meet there: they pin the 12.92 (12.9 gives
    # 19.7964) and the threshold (0.039 or 0.03 gives 19.7984). 0.04045, the
    # sRGB standard's own threshold, is the same on 8-bit channels.
    assert round(contrast("#ffffff", "#0a0a0a"), 4) == 19.7981


def test_the_stylesheet_uses_the_palette() -> None:
    """One palette: a badge and a strip segment of one state are one colour.
    That every token is the Python palette's is tests/test_palette.py's."""
    css = (DIRECTORY / "shard.css").read_text()
    variables = dict(re.findall(r"--([a-z]+):\s*(#[0-9a-f]{6})", css))
    assert variables["red"] == RED == STATE_COLOURS["firing"]
    assert variables["green"] == GREEN == STATE_COLOURS["ok"]
    assert variables["yellow"] == YELLOW == STATE_COLOURS["quarantined"]
    assert "url(" not in css
    assert "@import" not in css


def test_each_state_has_its_decided_colour() -> None:
    """ok green, firing red, quarantined yellow, pending hatched red (on its
    way to firing), resolving hatched green (on its way to ok). The values
    themselves are the palette's (tests/test_palette.py: derived in OKLCH),
    not pinned here."""
    assert {
        k: STATE_COLOURS[k] for k in ("ok", "firing", "quarantined", "pending", "resolving")
    } == {
        "ok": GREEN,
        "firing": RED,
        "quarantined": YELLOW,
        "pending": RED,
        "resolving": GREEN,
    }
    assert "frozen" not in STATE_COLOURS
    assert {"pending", "resolving"} == HATCHED


def test_yellow_means_quarantine_only() -> None:
    """Information that is no state (catching up, a derived note, a chart's
    note) has its own hue, never yellow and never a state's."""
    assert INFO not in {*STATE_COLOURS.values(), PROBLEM}
    css = (DIRECTORY / "shard.css").read_text()
    # Every rule in yellow is about a quarantine.
    for head, body in css_blocks(css):
        if "var(--yellow)" in body:
            assert "quarantin" in head[-1], head[-1]
    note = chart_svg(window([], note="n") | {"end": 10, "series": None}, 100, 50)
    notes = [t for t in tree(note).tagged("text") if "note" in t.classes()]
    assert notes
    assert all(t.attrs.get("fill") == INFO for t in notes)


def test_no_rule_styles_a_hatched_badge_no_page_draws() -> None:
    """Only the alert page's legend drew a PENDING or RESOLVING badge, striped
    like the strip's segments. The legend is gone, and with it every page's
    hatched badge: its rules would style nothing."""
    css = (DIRECTORY / "shard.css").read_text()
    selectors = [s.strip() for head, _ in css_blocks(css) for s in head[-1].split(",")]
    assert [s for s in selectors if ".badge.hatched" in s] == []


def test_links_are_underlined_not_told_by_colour_alone() -> None:
    """A link's colour is 1.15:1 against the text around it: too close to tell
    apart (WCAG 1.4.1), so links are underlined; the logo's home link aside."""
    css = (DIRECTORY / "shard.css").read_text()
    assert "a { color: var(--link); text-decoration: underline;" in css
    assert [line for line in css.splitlines() if "text-decoration: none" in line] == [
        line for line in css.splitlines() if line.startswith("a.home ")
    ]


def test_versions_are_never_drawn_in_a_state_colour() -> None:
    states = {*STATE_COLOURS.values(), PROBLEM}
    assert not states & set(NEUTRAL_HUES)


# Decimation.


def test_a_million_points_decimate_to_four_per_column_keeping_min_and_max() -> None:
    rng = random.Random(7)
    points = []
    value = 0.0
    for t in range(1_000_000):
        value += rng.uniform(-1, 1)
        points.append((t * 15, value))
    points[123_457] = (points[123_457][0], 10_000.0)  # one sample's spike
    points[876_543] = (points[876_543][0], -10_000.0)
    kept = decimate(points, 800)
    assert len(kept) <= 4 * 800
    assert max(v for _, v in kept) == 10_000.0
    assert min(v for _, v in kept) == -10_000.0
    assert kept[0] == points[0]
    assert kept[-1] == points[-1]
    assert [t for t, _ in kept] == sorted({t for t, _ in kept})  # in order, no repeats
    assert set(kept) <= set(points)


@settings(deadline=None)
@given(
    st.lists(st.floats(-1e6, 1e6), min_size=1, max_size=300),
    st.integers(1, 40),
    st.integers(1, 1_000),
)
def test_decimation_keeps_extremes_order_and_at_most_four_per_column(
    values: list[float], columns: int, step: int
) -> None:
    points = [(i * step, v) for i, v in enumerate(values)]
    kept = decimate(points, columns)
    assert len(kept) <= 4 * columns
    assert min(v for _, v in kept) == min(values)
    assert max(v for _, v in kept) == max(values)
    assert kept[0] == points[0]
    assert kept[-1] == points[-1]
    assert set(kept) <= set(points)
    assert kept == sorted(kept, key=lambda p: p[0])


def test_decimation_of_nothing_or_into_no_columns_is_nothing() -> None:
    assert decimate([], 10) == []
    assert decimate([(0, 1.0)], 0) == []


def test_few_points_are_kept_whole_and_a_window_places_their_columns() -> None:
    points = [(0, 1.0), (10, 2.0), (20, 3.0)]
    assert decimate(points, 100) == points
    # All in the first column of a wide window: still at most 4, ends kept.
    many = [(t, float(t % 7)) for t in range(50)]
    kept = decimate(many, 10, 0, 10_000)
    assert len(kept) <= 4
    assert kept[0] == many[0]
    assert kept[-1] == many[-1]


def test_a_series_splits_at_values_that_are_not_finite() -> None:
    runs, skipped = finite_runs(
        [(0, 1), (1, "NaN"), (2, 2.5), (3, 3), (4, "+Inf"), (5, "-Inf"), (6, 4)]
    )
    assert runs == [[(0, 1.0)], [(2, 2.5), (3, 3.0)], [(6, 4.0)]]
    assert skipped == 3
    assert finite_runs([]) == ([], 0)
    assert finite_runs([(0, "NaN")]) == ([], 1)


# The chart.


def window(
    points: list[Point], note: str | None = None, series: LabelsObject | None = None
) -> ChartAnswer:
    return {
        "series": {"__name__": "temp", "host": "a"} if series is None else series,
        "start": 0,
        "end": 1000,
        "points": points,
        "beyond_retention": False,
        "note": note,
    }


def test_the_chart_draws_runs_thresholds_markers_and_the_firing_span() -> None:
    drawn = chart_svg(
        window([(0, 0.1), (100, 0.5), (200, "NaN"), (300, 0.95), (400, 0.97)]),
        800,
        200,
        thresholds=[(0, 1000, 0.9, "hot@v1: threshold 0.9")],
        markers=[(300, 0.95, "firing", "LSN 7 · decision")],
        shade=(300, 2000),
    )
    assert drawn.count("<polyline") == 2  # the NaN is a gap
    assert 'class="threshold"' in drawn
    assert "threshold 0.9" in drawn
    # A marker may carry what the readout says of its decision (attributes).
    assert re.search(r'<g class="marker"[^>]*><title>LSN 7 · decision</title>', drawn), drawn
    assert f'fill="{RED}"' in drawn
    assert 'class="firing-span"' in drawn
    assert "1 not finite (gaps)" in drawn
    assert drawn.startswith("<svg")
    assert drawn.endswith("</svg>")


def test_a_chart_of_one_value_or_none_still_has_a_scale() -> None:
    flat = chart_svg(window([(0, 5.0), (10, 5.0)]), 100, 50)
    assert "<polyline" in flat
    empty = chart_svg(window([], note="no series temp{} in the retained log"), 100, 50)
    assert "<polyline" not in empty
    assert "no series temp{} in the retained log" in empty
    nothing = chart_svg(window([]) | {"series": None}, 100, 50)
    assert "no series: 0 samples" in nothing


def test_a_chart_of_ten_thousand_points_is_bounded_by_its_width() -> None:
    points: list[Point] = [(t, math.sin(t / 50)) for t in range(10_000)]
    drawn = chart_svg(window(points) | {"end": 10_000}, 200, 100)
    [line] = re.findall(r'points="([^"]*)"', drawn)
    assert len(line.split()) <= 4 * 200


def test_the_chart_labels_its_time_axis_in_data_time() -> None:
    """The axis says its clock on screen (`data`); its times are short on
    screen and whole (ISO) in its tooltip."""
    drawn = tree(chart_svg(window([(0, 1.0)]) | {"start": 0, "end": 86_400_000}, 800, 200))
    shown = [t.text() for t in drawn.tagged("text")]
    assert any(re.search(r"\bdata\b", t) for t in shown), shown
    assert not any(re.search(r"\d{4}-\d\d-\d\dT", t) for t in shown), shown
    titles = " ".join(
        "".join(c for c in t.children if isinstance(c, str)) for t in drawn.tagged("title")
    )
    assert "1970-01-01T00:00:00Z" in titles, titles
    assert "1970-01-02T00:00:00Z" in titles, titles


def _segment(state: str, x: float, width: float, title: str) -> str:
    """A segment on an 800-unit picture, its two parts as a picture holds them:
    what is drawn (in the stretched plot) and what is said (its word, at the
    page's size), joined."""
    drawn, said = segment(state, x, 0, width, 18, title, key="k", of=800)
    assert "<text" not in drawn, drawn  # a word never stretches with the plot
    return f'<svg viewBox="0 0 800 18">{drawn}</svg>{said}'


def test_a_segment_carries_its_word_or_its_glyph() -> None:
    wide = segments(_segment("firing", 0, 200, "LSN 3"))
    glyph = svg.STATE_GLYPHS["firing"]
    room = len(glyph) * svg.GLYPH_WIDTH + 4  # its glyph fits; "firing" does not
    short = segments(_segment("firing", 0, room, "LSN 3"))
    narrow = segments(_segment("firing", 0, 10, "LSN 3"))
    assert [(s["text"], s["title"]) for s in wide] == [("firing", "LSN 3")]
    assert [(s["text"], s["title"]) for s in short] == [(glyph, "LSN 3")]
    # Too narrow for its glyph (svg.GLYPH_WIDTH and its margins): no text, a title.
    assert [(s["text"], s["title"]) for s in narrow] == [("", "LSN 3")]
    hatched = _segment("pending", 0, 200, "LSN 4")
    assert 'fill="url(#hatch-pending)"' in hatched
    assert segments(hatched)[0]["text"] == "pending"
    assert f'fill="{BACKGROUND}"' in hatched  # the word's chip: no text on stripes
    plain = segments(_segment("removed", 0, 200, "LSN 5"))
    assert plain[0]["text"] == "removed"
    unknown = segments(_segment("someday", 0, 2, "LSN 6"))
    assert (unknown[0]["text"], unknown[0]["title"]) == ("", "LSN 6")
    assert segments(_segment("someday", 0, 200, "LSN 6"))[0]["text"] == "someday"
    assert 'width="1"' in _segment("ok", 5, 0, "an instant")  # never invisible


def test_every_hatched_state_has_its_pattern() -> None:
    defs = svg.defs()
    for state in svg.HATCHED:
        assert f'id="hatch-{state}"' in defs
    assert 'id="hatch-unknown"' in defs


@settings(deadline=None)
@given(st.text(min_size=1))
def test_any_text_in_a_chart_stays_text(text: str) -> None:
    """Labels, a note and titles of any text: the chart's structure is the same
    as with plain text, and the text comes back whole, decoded."""
    hostile = chart_svg(
        window([(0, 1.0)], note=text, series={"__name__": text, text: text}),
        100,
        50,
        thresholds=[(0, 10, 1.0, text)],
        markers=[(0, 1.0, "firing", text)],
    )
    plain = chart_svg(
        window([(0, 1.0)], note="x", series={"__name__": "x", "y": "x"}),
        100,
        50,
        thresholds=[(0, 10, 1.0, "x")],
        markers=[(0, 1.0, "firing", "x")],
    )
    assert structure(hostile).tags == structure(plain).tags
    found = structure(hostile)
    assert text in "".join(found.texts)


def test_esc_escapes_markup_and_both_quotes() -> None:
    assert esc("<script>\"a\" & 'b'</script>") == (
        "&lt;script&gt;&quot;a&quot; &amp; &#x27;b&#x27;&lt;/script&gt;"
    )
    assert esc(5) == "5"
