"""Every decision point on an alert's chart carries its word. The chart
labelled the opening ("FIRING" beside its dot) but not the resolving
decision: its green dot stood unexplained. Each decision's dot carries one
word, in one style (`text.label`): FIRING for a decision to FIRING, and
RESOLVED for the decision back to OK (the edge's name in docs/glossary.md:
`○` it resolved).

A word sits at its dot: its x is the dot's, within NEAR px, at every width
the chart is shown at. Placed by a share of the plot plus a px offset (as
the strip's icons are, tests/test_page_layout.py), it stays beside its dot
however far the plot is stretched; an offset in layout units drifts (6
units right of the dot is 18 px at 2400 px). Near the right edge a word is
anchored at its end, so it never runs past the picture at any width.

Read from the markup, with the placement helper (tests/board_tools.py) and
a monospace advance per character; no browser.
"""

from gregoreo.application.pages import CHART_HEIGHT, CHART_WIDTH, PHONE_HEIGHT, PHONE_WIDTH
from gregoreo.application.svg import chart_svg
from tests.board_tools import Node, charts, picture, placement, tree, view_box
from tests.test_status_board import SCALES, board  # noqa: F401  (the module's fixture)

WORDS = {"firing": "FIRING", "ok": "RESOLVED"}
"""A decision's word on the chart, by the state it moves to."""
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


def _markers(svg: Node) -> list[Node]:
    return [g for g in svg.tagged("g") if "marker" in g.classes()]


def _word(marker: Node) -> Node:
    """A decision dot's one word."""
    texts = marker.tagged("text")
    assert len(texts) == 1, [t.text() for t in texts]
    return texts[0]


def _extent(text: Node, scale: float) -> tuple[float, float]:
    """A word's left and right edges, CSS px, on its picture shown `scale`
    times its own width."""
    anchor, offset = placement(text, "x")
    x = anchor * scale + offset
    size = float(_inherited(text, "font-size"))
    width = len(text.text()) * ADVANCE * size
    shift = {"start": 0.0, "middle": width / 2, "end": width}[
        _inherited(text, "text-anchor", "start")
    ]
    return x - shift, x - shift + width


def assert_each_dot_carries_its_word(svg: Node, words: list[str], said) -> None:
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
            left, right = _extent(text, scale)
            assert left >= 0 and right <= width * scale, (said, text.text(), scale, left, right)


def test_every_decision_on_an_alert_pages_chart_carries_its_word(board):  # noqa: F811
    """On every alert page, wide and phone: one word per decision dot, FIRING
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


def _edge_chart(width: int, height: int, markers) -> Node:
    window = {
        "start": 0,
        "end": 1000,
        "points": [[t, 0.95 if 300 <= t < 990 else 0.5] for t in range(0, 1000, 10)],
        "note": None,
    }
    return tree(chart_svg(window, width, height, markers=markers, shade=(300, 990))).tagged("svg")[
        0
    ]


def test_a_word_near_the_right_edge_is_anchored_at_its_end_and_never_clipped():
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
