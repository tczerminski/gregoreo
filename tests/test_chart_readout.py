"""What the chart's point readout reads from the page, and how the page says a
moment.

The alert page's chart answers a pointer or the keyboard with a dot on the
point and a label beside it: the series, the value and the moment in the
zone chosen, and a decision's transition, LSN and cause on a decision's
point (static/chart.js; laid out in a browser by tests/test_page_boxes.py,
`-m js`). The script computes nothing the SVG does not say, so the SVG says,
for every vertex of every series line:

- **its place**: x and y, in the line's `points`, one pair per vertex, the
  y on the chart's own value scale (the y ticks' gridlines);
- **its series**: the line's `data-series`, the series' selector as the page
  writes one (`temp{host="e"}`), escaped in the markup, read back whole.

And no text the page shows, tooltips (`<title>`, `title=`) included, says a
moment as milliseconds since the epoch: a decision's marker said "data
clock, 1734000480000 ms", which no reader can read. Every moment is said
as the page's other moments are (ISO UTC from the server, re-said in the
chosen zone by static/zone.js where it re-says moments). A number of 12 to
14 digits standing alone (not part of a word: a version hash may hold such
a run of digits) between the years 2000 and 2100 is taken for one.

Expected values come from the board's own samples and labels
(tests/board_store.py), never from the page.
"""

import re
from collections.abc import Mapping
from decimal import Decimal
from html.parser import HTMLParser
from typing import Any, override

from tests.board_tools import Node, tree
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

EPOCH_MS = re.compile(r"(?<!\w)\d{12,14}(?!\w)")
YEAR_2000, YEAR_2100 = 946_684_800_000, 4_102_444_800_000


class _Shown(HTMLParser):
    """Every text a page shows: its texts (tooltips' `<title>` included, not
    scripts' or styles') and its tooltip and label attributes."""

    SAID = ("title", "aria-label", "alt", "placeholder")

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.texts: list[str] = []
        self._code = 0

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.texts += [v for k, v in attrs if k in self.SAID and v]
        self._code += tag in ("script", "style")

    @override
    def handle_endtag(self, tag: str) -> None:
        self._code -= tag in ("script", "style")

    @override
    def handle_data(self, data: str) -> None:
        if not self._code and data.strip():
            self.texts.append(data)


def epoch_ms_said(html: str) -> list[str]:
    """The texts of `html` that say a moment as epoch milliseconds."""
    shown = _Shown()
    shown.feed(html)
    shown.close()
    return [
        text
        for text in shown.texts
        if any(YEAR_2000 <= int(n) < YEAR_2100 for n in EPOCH_MS.findall(text))
    ]


def test_no_page_says_a_moment_as_epoch_milliseconds(board: Board) -> None:  # noqa: F811
    found = [
        (path, text[:120]) for path, html in board.by_path.items() for text in epoch_ms_said(html)
    ]
    assert not found, "\n".join(map(str, found[:30]))


def test_a_decisions_marker_says_its_moment_as_a_moment(board: Board) -> None:  # noqa: F811
    """The regression: host e's FIRED marker on hot's alert page said
    "data clock, 1734000480000 ms" in its title."""
    alert = board.alert("hot", "e", open_=False)
    fired = next(t for t, v in board.written["e"] if v > 0.9)
    assert f"{fired} ms" not in alert["html"]
    assert str(fired) not in " ".join(epoch_ms_said(alert["html"]))


def selector(labels: Mapping[str, Any]) -> str:
    """A series' selector as the page writes one: `temp{host="e"}`."""
    rest = ",".join(f'{k}="{v}"' for k, v in labels.items())
    return f"temp{{{rest}}}"


def charts(html: str) -> list[Node]:
    return [n for n in tree(html).walk() if n.tag == "svg" and "chart" in n.classes()]


def test_every_series_line_names_its_series(board: Board) -> None:  # noqa: F811
    """Each line of each chart carries its series' selector, the hostile
    labels (`c<script>…`, 200 characters) included, read back whole."""
    found, lines = [], 0
    for alert in board.alerts:
        want = selector(alert["evidence"]["group"])
        for svg in charts(alert["html"]):
            for line in svg.walk():
                if line.tag != "polyline" or "series" not in line.classes():
                    continue
                if line.attrs.get("data-series") != want:
                    found.append((alert["check"], want[:40], line.attrs.get("data-series")))
                lines += 1
    assert not found, "\n".join(map(str, found[:20]))
    assert lines


def test_every_vertex_has_its_place_on_the_value_scale(board: Board) -> None:  # noqa: F811
    """Each vertex has an (x, y) in its line's `points`, one per time in
    `data-t`, and its y is where the chart's y ticks put the board's sample
    value: the readout's dot is drawn where the script reads it, and the
    script computes nothing."""
    vertices = 0
    for alert in board.alerts:
        samples = dict(board.written[alert["evidence"]["group"]["host"]])
        for svg in charts(alert["html"]):
            ticks = [n for n in svg.walk() if n.tag == "text" and "tick" in n.classes()]
            grid = [n for n in svg.walk() if n.tag == "line" and "grid" in n.classes()]
            scale = sorted(
                (float(Decimal(t.attrs["data-tick-y"])), float(g.attrs["y1"]))
                for t, g in zip(ticks, grid, strict=True)
            )
            (v0, y0), (v1, y1) = scale[0], scale[-1]
            for line in svg.walk():
                if line.tag != "polyline" or "series" not in line.classes():
                    continue
                times = [int(t) for t in line.attrs["data-t"].split()]
                points = [tuple(map(float, p.split(","))) for p in line.attrs["points"].split()]
                assert len(points) == len(times), (alert["check"], len(points), len(times))
                for t, (_, y) in zip(times, points, strict=True):
                    want = y0 + (samples[t] - v0) * (y1 - y0) / (v1 - v0)
                    assert abs(y - want) <= 0.1, (alert["check"], t, samples[t], y, want)
                    vertices += 1
    assert vertices


# One way to say a transition.


def shown_texts(html: str) -> list[str]:
    shown = _Shown()
    shown.feed(html)
    shown.close()
    return shown.texts


TRANSITION = re.compile(
    r"\b(ok|pending|firing|resolving)\s*(->|→)\s*(ok|pending|firing|resolving)\b"
)


def test_a_transition_is_said_with_one_arrow_everywhere(board: Board) -> None:  # noqa: F811
    """The readout's label says `ok → firing`; a marker's title, a fact row
    and every other text say a transition the same way, never `ok ->
    firing`: one name for one thing, its arrow included. Every alert page
    says at least one transition (its opening)."""
    found, said = [], set()
    for path, html in board.by_path.items():
        for text in shown_texts(html):
            if "->" in text:
                found.append((path, text[:120]))
            if path.startswith("/alerts/") and TRANSITION.search(text):
                said.add(path)
    assert not found, "\n".join(map(str, found[:30]))
    assert said == {p for p in board.by_path if p.startswith("/alerts/")}, (
        "an alert page says no transition"
    )
