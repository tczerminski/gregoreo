"""What the chart's SVG must keep, whatever the series and the texts given
to `chart_svg` (gregoreo/query/application/svg.py), at both layouts the alert page
draws (pages.py: wide and phone).

- **Every decision is a point of the line.** The line is thinned to a few
  points per pixel column, and a decision's marker is drawn from its fact,
  not from the line: where its sample was thinned away, pointing at the
  FIRED dot showed the neighbouring sample, with no decision, 6 px off. A
  decision's sample in the middle of its column, between a higher and a
  lower neighbour, is the one thinning drops; at a 15 s scrape that is an
  episode of about 8 hours on a phone. Every marker whose sample is finite
  and in the window is a vertex with its time, at the marker's height.
- **Hostile text stays text.** Every text `chart_svg` takes (a decision's
  words, a marker's and a threshold's title, the note, the series' label
  values) is written escaped: with `"`, `<`, `&`, `]]>`, NUL or a
  right-to-left mark in it, the SVG parses to the same elements and
  attribute names as with plain text of the same length.

Expected values come from the samples and texts the test makes, never
from gregoreo's output.
"""

from hypothesis import example, given, settings
from hypothesis import strategies as st

from gregoreo.query.application.alert_page import (
    CHART_HEIGHT,
    CHART_WIDTH,
    PHONE_HEIGHT,
    PHONE_WIDTH,
)
from gregoreo.query.application.chart import ChartAnswer, Point
from gregoreo.query.application.svg import chart_svg
from tests.board_tools import tree
from tests.hypothesis_profiles import examples

LAYOUTS = ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT))
SERIES = {"__name__": "temp", "host": "a"}


def window(
    points: list[Point],
    start: int,
    end: int,
    note: str | None = None,
    series: dict[str, str] | None = None,
) -> ChartAnswer:
    return {
        "series": SERIES if series is None else series,
        "start": start,
        "end": end,
        "points": points,
        "beyond_retention": False,
        "note": note,
    }


def drawn(svg: str) -> tuple[dict[int, float], dict[int, float]]:
    """The chart's vertices by time (their y) and its markers by time (their y)."""
    [chart] = [n for n in tree(svg).walk() if n.tag == "svg"][:1]
    vertices: dict[int, float] = {}
    markers: dict[int, float] = {}
    for node in chart.walk():
        if node.tag == "polyline" and "series" in node.classes():
            ys = [float(p.split(",")[1]) for p in node.attrs["points"].split()]
            for t, y in zip(node.attrs["data-t"].split(), ys, strict=True):
                vertices.setdefault(int(t), y)
        if node.tag == "g" and "marker" in node.classes():
            [dot] = [c for c in node.walk() if c.tag == "circle"]
            markers[int(node.attrs["data-t"])] = float(dot.attrs["cy"])
    return vertices, markers


# Every decision is a point of the line.


@st.composite
def episodes(draw: st.DrawFn) -> tuple[int, int, int, list[float]]:
    """A series of `n` samples `step` ms apart and a decision at sample `at`,
    its value between a higher and a lower neighbour (so neither its
    column's lowest nor highest), biased towards the lengths that thin it."""
    n = draw(st.one_of(st.sampled_from([2000, 5760, 20000, 50000]), st.integers(1, 50000)))
    step = draw(st.sampled_from([1000, 15000]))
    at = draw(st.one_of(st.just(n // 2), st.integers(0, n - 1)))
    seed = draw(st.integers(0, 2**16))
    values = [0.5 + 0.4 * ((k * 7919 + seed) % 101 - 50) / 50 for k in range(n)]
    if 0 < at < n - 1:
        values[at - 1], values[at], values[at + 1] = 0.95, 0.5, 0.05
    return n, step, at, values


@settings(max_examples=examples(15), deadline=None)
@given(episodes())
@example((2000, 15000, 1000, [0.5 + 0.4 * ((k * 7919) % 101 - 50) / 50 for k in range(2000)]))
def test_every_decision_is_a_point_of_the_line_at_both_layouts(
    episode: tuple[int, int, int, list[float]],
) -> None:
    n, step, at, values = episode
    points: list[Point] = [(k * step, v) for k, v in enumerate(values)]
    t = at * step
    marked = [(t, values[at], "firing", "LSN 1 · decision OK → FIRING")]
    decisions = {t: "OK → FIRING (sample) · LSN 1"}
    for width, height in LAYOUTS:
        svg = chart_svg(
            window(points, 0, n * step), width, height, markers=marked, decisions=decisions
        )
        vertices, markers = drawn(svg)
        assert t in markers, (n, step, at, width)
        assert t in vertices, f"{n} samples, {step} ms apart: decision {at} is no vertex at {width}"
        assert abs(vertices[t] - markers[t]) < 0.01, (vertices[t], markers[t], width)


# Hostile text stays text.

HOSTILE = ['"', "<", "&", "]]>", "\x00", "‮", "'", ">", "</svg>", "<script>x</script>"]


def structure(svg: str) -> list[tuple[str, tuple[str, ...]]]:
    return [(n.tag, tuple(sorted(n.attrs))) for n in tree(svg).walk() if hasattr(n, "tag")]


@settings(max_examples=examples(40), deadline=None)
@given(
    st.lists(st.one_of(st.sampled_from(HOSTILE), st.text(max_size=6)), min_size=1, max_size=4).map(
        "".join
    ),
    st.sampled_from(["decision", "marker", "threshold", "note", "label"]),
)
@example('"><x y="', "decision")
@example("</svg><script>x</script>", "note")
def test_hostile_text_in_any_argument_parses_as_the_same_elements(text: str, where: str) -> None:
    """Hostile text in one argument, against plain text of the same length
    there (so nothing is laid out differently): the same elements, with the
    same attribute names."""

    def chart(said: str) -> str:
        t = 300
        decision = said if where == "decision" else "OK → FIRING (sample) · LSN 1"
        title = said if where == "marker" else "LSN 1 · decision"
        threshold = said if where == "threshold" else "hot@v1: threshold 0.9"
        note = said if where == "note" else None
        series = {**SERIES, "host": said} if where == "label" else SERIES
        points: list[Point] = [(0, 0.1), (100, 0.5), (t, 0.95), (400, 0.97)]
        return chart_svg(
            window(points, 0, 1000, note=note, series=series),
            CHART_WIDTH,
            CHART_HEIGHT,
            thresholds=[(0, 1000, 0.9, threshold)],
            markers=[(t, 0.95, "firing", title)],
            decisions={t: decision},
        )

    plain = "a" * len(text)
    assert structure(chart(text)) == structure(chart(plain)), (where, text)
