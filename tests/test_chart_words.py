"""Every decision point on an alert's chart carries its word. The chart
labelled the opening ("FIRING" beside its dot) but not the resolving
decision: its green dot stood unexplained. Each decision's dot carries one
word, in one style (`text.label`).

A dot is a fact, an event, so its word is its edge's name, in the past
tense and in lowercase, as every state word on the page: `fired` for a
decision to firing, `closed` for one back to ok (the episode's own word
for its end: "resolved" was the page's alone), `pending entered` and
`resolving entered` for a debounce's wait. `firing` beside a dot read as
the state the check is in; the state words (firing, ok, pending,
resolving) stay with what lasts, the strip's segments.

A word sits at its dot: its x is the dot's, within NEAR px, at every width
the chart is shown at. Placed by a share of the plot plus a px offset (as
the strip's icons are, tests/test_page_layout.py), it stays beside its dot
however far the plot is stretched; an offset in layout units drifts (6
units right of the dot is 18 px at 2400 px). Near the right edge a word is
anchored at its end, so it never runs past the picture at any width.

Read from the markup, with the placement helper (tests/board_tools.py) and
a monospace advance per character; no browser.
"""

from typing import Any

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
from tests.board_tools import (
    Node,
    charts,
    picture,
    placement,
    plotted,
    series_lines,
    tree,
    view_box,
)
from tests.hypothesis_profiles import examples
from tests.test_status_board import SCALES, Board, board  # noqa: F401  (the module's fixture)

WORDS = {
    "firing": "fired",
    "ok": "closed",
    "pending": "pending entered",
    "resolving": "resolving entered",
}
"""A decision's word on the chart, by the state it moves to: its edge's
name, in the past tense."""
NEAR = 8.0
"""How far a word's x may stand from its dot's centre, CSS px."""
ADVANCE = 0.65
"""A monospace character's advance, em: Menlo's and SF Mono's are 0.6, so
a word is no wider than this says."""
WIDE_SCALES = tuple(sorted({*SCALES, 1368 / 800, 1824 / 800}))
"""How far the wide chart is stretched: SCALES, and the 1440 px and 1920 px
screens' content (1368 and 1824 px, after the gutters); 2560 px is the
2400 px cap, SCALES' 3."""
PHONE_SCALES = (1.0,)
"""The phone's chart at 375 px: its 343 units at 343 px."""


def _scales(svg: Node) -> tuple[float, ...]:
    return WIDE_SCALES if view_box(svg)[2] == CHART_WIDTH else PHONE_SCALES


def _inherited(node: Node, name: str, default: str | None = None) -> str | None:
    """An SVG presentation attribute of `node` or its nearest ancestor within
    its picture."""
    top = picture(node)
    for at in (node, *node.ancestors()):
        if name in at.attrs:
            return at.attrs[name]
        if at is top:
            break
    return default


def _size(text: Node) -> float:
    """A text's font size, which every chart text inherits."""
    size = _inherited(text, "font-size")
    assert size is not None
    return float(size)


def chart_window(start: int, end: int, points: list[Point]) -> ChartAnswer:
    """A chart of no series, as the pictures here need: its points only."""
    return {
        "series": None,
        "start": start,
        "end": end,
        "points": points,
        "beyond_retention": False,
        "note": None,
    }


def _markers(svg: Node) -> list[Node]:
    return [g for g in svg.tagged("g") if "marker" in g.classes()]


def _word(marker: Node) -> Node:
    """A decision dot's one word."""
    texts = marker.tagged("text")
    assert len(texts) == 1, [t.text() for t in texts]
    return texts[0]


def extent(text: Node, scale: float) -> tuple[float, float]:
    """A word's left and right edges, CSS px, on its picture shown `scale`
    times its own width."""
    anchor, offset = placement(text, "x")
    x = anchor * scale + offset
    size = _size(text)
    width = len(text.text()) * ADVANCE * size
    anchored = _inherited(text, "text-anchor", "start")
    assert anchored is not None
    shift = {"start": 0.0, "middle": width / 2, "end": width}[anchored]
    return x - shift, x - shift + width


def assert_each_dot_carries_its_word(svg: Node, words: list[str], said: object) -> None:
    """The chart's decision dots carry `words`, in order, one each, each at its
    dot and inside the picture at every scale it is shown at."""
    markers = _markers(svg)
    assert [_word(m).text() for m in markers] == words, (said, [_word(m).text() for m in markers])
    width = view_box(svg)[2]
    for marker in markers:
        text = _word(marker)
        assert "label" in text.classes(), (said, text.attrs)
        [dot] = marker.tagged("circle")
        anchor, offset = placement(dot, "cx")
        for scale in _scales(svg):
            centre = anchor * scale + offset
            x_anchor, x_offset = placement(text, "x")
            x = x_anchor * scale + x_offset
            assert abs(x - centre) <= NEAR, (said, text.text(), scale, x, centre)
            left, right = extent(text, scale)
            assert left >= 0, (said, text.text(), scale, left, right)
            assert right <= width * scale, (said, text.text(), scale, left, right)


def test_every_decision_on_an_alert_pages_chart_carries_its_word(board: Board) -> None:  # noqa: F811
    """On every alert page, wide and phone: one word per decision dot, FIRED
    for the opening, RESOLVED for a closing by a sample, in the evidence's
    order, at its dot at every width and never clipped."""
    for i, alert in enumerate(board.alerts):
        e = alert["evidence"]
        words = [
            WORDS[row["to"]]
            for row in e["facts"]
            if row["kind"] == "transition"
            for s in row["inputs"]
            if isinstance(s["value"], int | float)
        ]
        assert words, (i, e["check"])
        svgs = charts(tree(alert["html"]))
        assert len(svgs) == 2, i
        for svg in svgs:
            assert_each_dot_carries_its_word(svg, words, (i, e["check"], view_box(svg)[2]))
    resolved = [
        a
        for a in board.alerts
        if a["evidence"]["closed"] and a["evidence"]["closed"]["cause"] == "sample"
    ]
    assert resolved, "the board has an episode a sample resolved"


def test_each_decisions_word_is_its_edges_name_in_the_past_tense() -> None:
    """One decision of each kind, far apart on a 1000-unit window, wide and
    phone: a dot to FIRING reads FIRED, back to OK RESOLVED, into a
    debounce's wait PENDING ENTERED and RESOLVING ENTERED. Never the state
    word FIRING, which a dot carried. On the phone a word that would
    overprint another may be left out; any word drawn is its dot's."""
    window = chart_window(0, 1000, [(t, 0.5 + 0.5 * ((t // 10) % 2)) for t in range(0, 1000, 10)])
    markers = [
        (100, 0.95, "pending", "LSN 1 · decision OK -> PENDING"),
        (300, 0.95, "firing", "LSN 2 · decision PENDING -> FIRING"),
        (550, 0.5, "resolving", "LSN 3 · decision FIRING -> RESOLVING"),
        (750, 0.5, "ok", "LSN 4 · decision RESOLVING -> OK"),
    ]
    words = [WORDS["pending"], WORDS["firing"], WORDS["resolving"], WORDS["ok"]]
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
        svg = tree(chart_svg(window, width, height, markers=markers)).tagged("svg")[0]
        said = [t.text() for m in _markers(svg) for t in m.tagged("text")]
        assert set(said) <= set(words), (width, said)
        assert_drawn_words_sit_at_their_dots(svg, width)
        if width == CHART_WIDTH:  # room for all four; the phone may leave one out
            assert_each_dot_carries_its_word(svg, words, width)


STATE_WORDS = {
    "ok": "ok",
    "firing": "firing",
    "pending": "pending",
    "resolving": "resolving",
    "quarantined": "quarantined",
}
"""A strip segment's word, by its state: the state's name, which lasts,
spelled as the domain spells it."""


def test_a_strips_segments_keep_the_state_words(board: Board) -> None:  # noqa: F811
    """The strip under each alert page's chart says states, not events: a
    segment's word is its state's name (FIRING, OK, PENDING, RESOLVING), or
    its glyph where the word does not fit; never a dot's past-tense word."""
    from tests.board_tools import strips

    seen = set()
    for i, alert in enumerate(board.alerts):
        for strip in strips(tree(alert["html"]).by_id("strip")):
            states = {
                g.attrs["data-seg"]: next(c[2:] for c in g.classes() if c.startswith("s-"))
                for g in strip.tagged("g")
                if "seg" in g.classes()
            }
            for text in strip.tagged("text"):
                key = text.attrs.get("data-seg")
                if key is None or key not in states:
                    continue
                word = text.text()
                assert word not in (WORDS["firing"], WORDS["ok"]), (i, word)
                assert "entered" not in word, (i, word)
                if word.isalpha():  # else its glyph (○, ●, ◐, ◔, ◕)
                    assert word == STATE_WORDS[states[key]], (i, states[key], word)
                    seen.add(word)
    assert {"firing", "ok"} <= seen, seen


def _edge_chart(width: int, height: int, markers: list[tuple[int, float, str, str]]) -> Node:
    window = chart_window(
        0, 1000, [(t, 0.95 if 300 <= t < 990 else 0.5) for t in range(0, 1000, 10)]
    )
    return tree(chart_svg(window, width, height, markers=markers, shade=(300, 990))).tagged("svg")[
        0
    ]


def test_a_word_near_the_right_edge_is_anchored_at_its_end_and_never_clipped() -> None:
    """An episode resolved at the chart's last sample, and one opened there
    (an open episode whose chart ends at its newest sample): the word stands
    at the dot's left, ending at it (`text-anchor="end"`), inside the picture
    at every width. One at the left edge stays inside it too."""
    resolved_late = [
        (300, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
        (995, 0.5, "ok", "LSN 2 · decision FIRING -> OK"),
    ]
    opened_late = [(995, 0.95, "firing", "LSN 1 · decision OK -> FIRING")]
    opened_early = [(0, 0.95, "firing", "LSN 1 · decision OK -> FIRING")]
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
        for markers in (resolved_late, opened_late, opened_early):
            svg = _edge_chart(width, height, markers)
            words = [WORDS[state] for _, _, state, _ in markers]
            assert_each_dot_carries_its_word(svg, words, (width, words))
        late = _markers(_edge_chart(width, height, resolved_late))[-1]
        assert _inherited(_word(late), "text-anchor", "start") == "end", (width, _word(late).attrs)


# No word over another: every text a chart draws, its decision
# words, the threshold's label, the y ticks, the axis' times and the last
# sample's label, stands clear of every other and inside the picture, at the
# widths the explorer is checked at. A word that would collide may be left
# out (its dot's title still says it) or moved; the rule is only that none
# overprints another.

WIDTHS: dict[float, tuple[float, ...]] = {
    CHART_WIDTH: (1368 / 800, 1824 / 800, 2400 / 800),
    PHONE_WIDTH: (1.0,),
}
"""Each picture at the screens it is shown on: the wide one at 1440, 1920 and
2560 px (the 2400 px cap), the phone's at 375 px."""
ASCENT = 0.8
DESCENT = 0.2
"""A line of text's extent above and below its baseline, em: a box one em
tall, as a monospace face's glyphs fill it."""
EPS = 0.01
"""Boxes that touch are apart: a hundredth of a px absorbs the rounding of
coordinates written to a tenth of a px and read back as floats."""


def text_boxes(svg: Node, scale: float) -> list[tuple[str, float, float, float, float]]:
    """Each drawn text of a chart with words in it: its words and its box,
    left, right, top and bottom, CSS px, the picture shown `scale` times
    its own width (its height stays)."""
    boxes = []
    for text in svg.tagged("text"):
        if not text.text().strip():
            continue  # the readout, empty until a pointer picks a point
        left, right = extent(text, scale)
        size = _size(text)
        y = float(text.attrs.get("y", "0")) + float(text.attrs.get("dy", "0"))
        boxes.append((text.text(), left, right, y - ASCENT * size, y + DESCENT * size))
    return boxes


def assert_no_text_overprints_another(svg: Node, said: object) -> None:
    """No two texts of `svg` intersect, and none runs past the picture, at
    each width it is shown at."""
    width = view_box(svg)[2]
    height = float(svg.attrs["height"])
    for scale in WIDTHS[width]:
        boxes = text_boxes(svg, scale)
        for words, left, right, top, bottom in boxes:
            inside = (
                left >= -EPS
                and right <= width * scale + EPS
                and top >= -EPS
                and bottom <= height + EPS
            )
            assert inside, (said, scale, words, (left, right, top, bottom))
        for i, (a, al, ar, at, ab) in enumerate(boxes):
            for b, bl, br, bt, bb in boxes[i + 1 :]:
                apart = ar <= bl + EPS or br <= al + EPS or ab <= bt + EPS or bb <= at + EPS
                assert apart, (said, scale, f"{a!r} over {b!r}")


def assert_drawn_words_sit_at_their_dots(svg: Node, said: object) -> None:
    """A decision dot carries at most one word, a `text.label`, at its dot."""
    for marker in _markers(svg):
        texts = marker.tagged("text")
        assert len(texts) <= 1, (said, [t.text() for t in texts])
        [dot] = marker.tagged("circle")
        anchor, offset = placement(dot, "cx")
        for text in texts:
            assert "label" in text.classes(), (said, text.attrs)
            for scale in _scales(svg):
                x_anchor, x_offset = placement(text, "x")
                gap = abs(x_anchor * scale + x_offset - (anchor * scale + offset))
                assert gap <= NEAR, (said, text.text(), scale, gap)


def test_no_text_on_an_alert_pages_chart_overprints_another(board: Board) -> None:  # noqa: F811
    """On the board's alert pages, wide and phone: on the phone, "last sample
    10:47:30 data" (an open episode's quiet series) ran left over the y
    ticks' numbers."""
    for i, alert in enumerate(board.alerts):
        for svg in charts(tree(alert["html"])):
            assert_no_text_overprints_another(svg, (i, alert["check"], view_box(svg)[2]))


T = 1_734_000_000_000
PROBE_POINTS: list[Point] = [
    (T + i * 1000, v)
    for i, v in enumerate(
        [0.5, 0.7, 0.95, 0.96, 0.97, 0.95, 0.93, 0.91, 0.92, 0.95, 0.96, 0.89, 0.88]
    )
]
PROBES = {
    "resolved at the window's last sample, just under the threshold": [
        (T + 2000, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
        (T + 12000, 0.88, "ok", "LSN 2 · decision FIRING -> OK"),
    ],
    "a flap: resolving, firing again, resolving, resolved, a second apart": [
        (T + 2000, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
        (T + 6000, 0.93, "resolving", "LSN 2 · decision FIRING -> RESOLVING"),
        (T + 7000, 0.91, "firing", "LSN 3 · decision RESOLVING -> FIRING"),
        (T + 11000, 0.89, "resolving", "LSN 4 · decision FIRING -> RESOLVING"),
        (T + 12000, 0.88, "ok", "LSN 5 · decision RESOLVING -> OK"),
    ],
}
"""The layout review's probes: RESOLVED, anchored at its end at the right
edge, lay on `> 0.9` at every width; the flap's words overlapped pairwise on
the phone."""


def _probe_chart(width: int, height: int, markers: list[tuple[int, float, str, str]]) -> Node:
    window = chart_window(T, T + 12001, PROBE_POINTS)
    html = chart_svg(
        window,
        width,
        height,
        thresholds=[(T, T + 12001, 0.9, "threshold 0.9")],
        markers=markers,
        shade=(T + 2000, T + 12000),
    )
    return tree(html).tagged("svg")[0]


def test_no_decision_word_overprints_the_threshold_label_or_another_word() -> None:
    for name, markers in PROBES.items():
        for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
            svg = _probe_chart(width, height, markers)
            assert_drawn_words_sit_at_their_dots(svg, (name, width))
            assert_no_text_overprints_another(svg, (name, width))


def test_a_word_where_the_least_scale_decides_its_side_is_never_clipped() -> None:
    """A FIRED dot at t = 935 of [0, 1000) on the wide chart: started right
    of its dot, the word fits at 800 px but runs past the edge at the least
    width (672 px, a 720 px screen). Which side it takes is decided at
    that least scale, so it holds at every width."""
    opened = [(935, 0.95, "firing", "LSN 1 · decision OK -> FIRING")]
    svg = _edge_chart(CHART_WIDTH, CHART_HEIGHT, opened)
    assert_each_dot_carries_its_word(svg, [WORDS["firing"]], ("t = 935", CHART_WIDTH))


JUST_UNDER = 0.9 - 1e-6
"""A resolve's value just under the threshold, the most common closing: the
value crossed back, and its dot sits on the threshold's line."""


def _just_resolved(width: int, height: int, markers: list[tuple[int, float, str, str]]) -> Node:
    """`markers`' chart, its series ending at the last of them, on the window's
    last sample, under a threshold of THRESHOLD over the whole window."""
    points: list[Point] = [(t, 0.95) for t, *_ in PROBE_POINTS[:-1]]
    points.append((markers[-1][0], markers[-1][1]))
    window = chart_window(T, T + 12001, points)
    html = chart_svg(
        window,
        width,
        height,
        thresholds=[(T, T + 12001, THRESHOLD, f"threshold {THRESHOLD:g}")],
        markers=markers,
        shade=(markers[0][0], markers[-1][0]),
    )
    return tree(html).tagged("svg")[0]


def _threshold_said(svg: Node) -> None:
    """The threshold's value is said: by its label, or, the label left out,
    by its line's title."""
    lines = [g for g in svg.tagged("g") if "threshold" in g.classes()]
    labels = [g for g in svg.tagged("g") if "threshold-label" in g.classes()]
    said = f"{THRESHOLD:g}"
    titles = [
        "".join(c for c in g.tagged("title")[0].children if isinstance(c, str)) for g in lines
    ]
    assert titles, titles
    assert all(said in title for title in titles), titles
    for label in labels:
        assert said in label.tagged("text")[0].text(), label.text()


def test_a_just_resolved_episodes_resolved_word_is_drawn_and_the_threshold_label_gives_way() -> (
    None
):
    """I-3b: a resolve on the window's last sample, at threshold - epsilon.
    Both of RESOLVED's sides were blocked, the right by the picture's edge,
    the left by `> 0.9` (placed before the decisions' words), so the word
    was left out at every width, in the most common closing there is.
    A decision is the fact; the threshold is still drawn as its line. So the
    decisions' words are placed before the threshold's labels: RESOLVED is
    drawn at its dot at every width, no text overprints another, and a
    threshold label that would collide is the one left out, its value still
    in its line's title. The same holds for a flap's last RESOLVED."""
    opened = (T + 2000, 0.95, "firing", "LSN 1 · decision OK -> FIRING")
    episodes = {
        "resolved": [opened, (T + 12000, JUST_UNDER, "ok", "LSN 2 · decision FIRING -> OK")],
        "a flap, then resolved": [
            opened,
            (T + 6000, 0.93, "resolving", "LSN 2 · decision FIRING -> RESOLVING"),
            (T + 7000, 0.95, "firing", "LSN 3 · decision RESOLVING -> FIRING"),
            (T + 12000, JUST_UNDER, "ok", "LSN 4 · decision FIRING -> OK"),
        ],
    }
    for name, markers in episodes.items():
        for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
            svg = _just_resolved(width, height, markers)
            said = (name, width)
            assert_drawn_words_sit_at_their_dots(svg, said)
            assert_no_text_overprints_another(svg, said)
            last = _markers(svg)[-1]
            assert [t.text() for t in last.tagged("text")] == [WORDS["ok"]], said
            first = _markers(svg)[0]
            assert [t.text() for t in first.tagged("text")] == [WORDS["firing"]], said
            _threshold_said(svg)
    # The probe's own case, a closing that left the threshold's label no room.
    svg = _just_resolved(CHART_WIDTH, CHART_HEIGHT, episodes["resolved"])
    labels = [g for g in svg.tagged("g") if "threshold-label" in g.classes()]
    assert labels == [], "the threshold's label is the one left out"


def test_a_threshold_label_that_would_overprint_the_last_samples_label_is_left_out() -> None:
    """The threshold's label is placed after the last sample's label of an
    open episode whose series went quiet, and is left out where it would
    overprint it: a threshold below every sample (so its line runs along
    the plot's foot, where the last sample's label stands) whose version
    ended at that last sample (so its label ends there too). The threshold
    still says its value in its line's title.

    On the phone's picture (180 px high): on the wide one (220 px) the
    lowest a threshold's label stands, on a threshold at the foot of the
    value axis, still clears the last sample's label by 0.4 px."""
    last = 600
    points: list[Point] = [(t, 0.95 + 0.04 * ((t // 10) % 2)) for t in range(0, last + 1, 10)]
    window = chart_window(0, 1000, points)
    html = chart_svg(
        window,
        PHONE_WIDTH,
        PHONE_HEIGHT,
        thresholds=[(0, last, THRESHOLD, f"threshold {THRESHOLD:g}")],
        markers=[(100, 0.95, "firing", "LSN 1 · decision OK -> FIRING")],
        shade=(100, 1000),
        open_end=True,
    )
    svg = tree(html).tagged("svg")[0]
    assert svg.having("data-last-sample"), "the series went quiet before the window's end"
    assert_no_text_overprints_another(svg, "the last sample's label")
    _threshold_said(svg)
    labels = [g for g in svg.tagged("g") if "threshold-label" in g.classes()]
    assert labels == [], "the label is left out, not moved"


DAY_LINE = 1.2
"""Where static/zone.js puts a last sample's day, em above its label's
baseline (its first line's `dy`): a line the server never writes, and
so one no box read from the markup holds."""


def test_no_threshold_label_stands_on_the_last_samples_day_line() -> None:
    """A last sample off the page's day says its day on a line above its
    label, written by the browser after the chart is placed. The server
    places every text without that line in its markup, so it keeps the
    line's room: a threshold's label 1.2em above the label's foot is left
    out as one on the label itself is. Swept: thresholds from the plot's
    foot up past that line (a sample at 0 holds the axis down), ending at
    the last sample, on both pictures at every width they are shown at."""
    last = 600
    points: list[Point] = [(0, 0.0)]
    points += [(t, 0.95 + 0.04 * ((t // 10) % 2)) for t in range(10, last + 1, 10)]
    window = chart_window(0, 1000, points)
    checked = 0
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
        for step in range(1, 41):
            threshold = step / 100
            html = chart_svg(
                window,
                width,
                height,
                thresholds=[(0, last, threshold, f"threshold {threshold:g}")],
                markers=[(100, 0.95, "firing", "LSN 1 · decision OK -> FIRING")],
                shade=(100, 1000),
                open_end=True,
            )
            svg = tree(html).tagged("svg")[0]
            for scale in WIDTHS[width]:
                boxes = text_boxes(svg, scale)
                [(words, left, right, top, bottom)] = [
                    b for b in boxes if b[0].startswith("last sample")
                ]
                # The day's line: "last sample YYYY-MM-DD", centred where
                # the label is, one line height times DAY_LINE above it.
                half = (right - left) / 2 * len("last sample 2024-12-12") / len(words)
                centre, up = (left + right) / 2, DAY_LINE * (bottom - top)
                day = (centre - half, centre + half, top - up, bottom - up)
                for said, bl, br, bt, bb in boxes:
                    if not said.startswith(">"):
                        continue
                    checked += 1
                    apart = (
                        day[1] <= bl + EPS
                        or br <= day[0] + EPS
                        or day[3] <= bt + EPS
                        or bb <= day[2] + EPS
                    )
                    assert apart, (width, scale, threshold, said, (bl, br, bt, bb), day)
    assert checked, "no threshold label drawn in the sweep"


LEAST = 672 / 800
"""The wide picture at its narrowest: 800 units on a 720 px screen less its
24 px gutters."""


def test_two_words_clear_at_one_width_and_crossing_at_another_are_never_both_drawn() -> None:
    """A word's box is a share of the picture plus a px offset, so a pair of
    words may stand apart at one width and cross at another: placing a word
    is decided at the least and the most width the picture is shown at,
    and the pair is apart at every width between.

    - FIRED right of its dot, then RESOLVED 13 data units (9.8 layout
      units) later, its right side taken by FIRED: ending at its dot, it
      clears FIRED's start by 12 - 9.8 s px, apart at the least width
      (s = 0.84), crossing from s = 1.22 (a 1440 px screen is 1.71);
    - FIRED ending at its dot near the right edge, then RESOLVED 39 data
      units (29.4 layout units) earlier, ending at its dot: apart from
      s = 1.23, crossing at the least width and at the picture's own.

    Checked at the least width, the picture's own and the screens'."""
    episodes = {
        "crossing as the picture widens": [
            (500, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
            (513, 0.95, "ok", "LSN 2 · decision FIRING -> OK"),
        ],
        "crossing as the picture narrows": [
            (940, 0.95, "ok", "LSN 2 · decision FIRING -> OK"),
            (979, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
        ],
    }
    window = chart_window(0, 1000, [(t, 0.5 + 0.5 * ((t // 10) % 2)) for t in range(0, 1000, 10)])
    for name, markers in episodes.items():
        svg = tree(chart_svg(window, CHART_WIDTH, CHART_HEIGHT, markers=markers)).tagged("svg")[0]
        assert_drawn_words_sit_at_their_dots(svg, name)
        for scale in (LEAST, 1.0, *WIDTHS[CHART_WIDTH]):
            boxes = [b for b in text_boxes(svg, scale) if b[0] in (WORDS["firing"], WORDS["ok"])]
            for i, (a, al, ar, at, ab) in enumerate(boxes):
                for b, bl, br, bt, bb in boxes[i + 1 :]:
                    apart = ar <= bl + EPS or br <= al + EPS or ab <= bt + EPS or bb <= at + EPS
                    assert apart, (name, scale, f"{a!r} over {b!r}")


BAND_NEAR = 1.0
"""How far the no-samples band's left edge may stand from the last sample's
point, CSS px."""


def test_the_no_samples_band_starts_at_the_last_sample_at_every_width(board: Board) -> None:  # noqa: F811
    """An open episode's quiet series: the hatched band says where its samples
    stop. Its left edge is a share of the picture, as the last sample's
    point on the stretched plot is, so the two meet at every width; in
    layout units it stood at the last sample only at the picture's own
    width (800 px), and drifted at every other."""
    bands = 0
    for i, alert in enumerate(board.alerts):
        for svg in charts(tree(alert["html"])):
            found = svg.having("data-no-samples")
            if not found:
                continue
            [band] = found
            last = max((p for line in series_lines(svg) for p in plotted(line)), key=lambda p: p[2])
            anchor, offset = placement(band, "x")
            for scale in WIDTHS[view_box(svg)[2]]:
                edge, point = anchor * scale + offset, last[0] * scale
                assert abs(edge - point) <= BAND_NEAR, (i, alert["check"], scale, edge, point)
            bands += 1
    assert bands, "the board has an open episode whose series went quiet"


# The generated episodes: flaps, resolvings at the right edge, values near the
# threshold, open episodes whose series went quiet before the window's end.

THRESHOLD = 0.9
_NEAR_THRESHOLD = st.sampled_from([0.85, 0.88, 0.89, 0.9, 0.91, 0.92, 0.95, 0.97]) | st.floats(
    0.5, 1.2
)
_EDGE_TIMES = st.sampled_from([0, 1, 935, 990, 995, 998, 999]) | st.integers(0, 999)


@st.composite
def episode_points(draw: st.DrawFn) -> tuple[list[Any], bool, int]:
    """An episode's decisions, whether it is open, and its series' last
    sample: FIRING, then any number of flaps (RESOLVING, FIRING again), then,
    closed, RESOLVING or not and RESOLVED; times biased to the edges."""
    flaps = draw(st.integers(0, 3))
    closed = draw(st.booleans())
    states = ["firing", *(["resolving", "firing"] * flaps)]
    if closed:
        states += [*draw(st.sampled_from([[], ["resolving"]])), "ok"]
    times = sorted(
        draw(st.lists(_EDGE_TIMES, min_size=len(states), max_size=len(states), unique=True))
    )
    values = [draw(_NEAR_THRESHOLD) for _ in states]
    markers = [
        (t, v, s, f"LSN {i + 1} · decision to {s}")
        for i, (t, v, s) in enumerate(zip(times, values, states, strict=True))
    ]
    last = times[-1] if closed else draw(st.integers(times[-1], 999))
    return markers, not closed, last


@settings(deadline=None, max_examples=examples(60))
@given(episode_points())
def test_no_text_of_a_generated_episodes_chart_overprints_another(
    episode: tuple[list[Any], bool, int],
) -> None:
    markers, open_end, last = episode
    event("open, quiet before the end" if open_end and last < 999 else "closed or not quiet")
    event(f"{len(markers)} decisions")
    points: list[Point] = [
        (t, 0.95 if any(m[0] <= t for m in markers) else 0.5) for t in range(0, last + 1, 7)
    ]
    points += [(m[0], m[1]) for m in markers]
    points = sorted({t: (t, v) for t, v in points}.values())
    window = chart_window(0, 1000, points)
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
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
        assert_drawn_words_sit_at_their_dots(svg, (width, markers))
        assert_no_text_overprints_another(svg, (width, markers))
