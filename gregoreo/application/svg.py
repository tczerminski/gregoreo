"""The page's pictures as SVG text: the palette, a chart of an episode's series,
and the decimation that keeps it the size of its pixels, not of its samples.

Pure functions, strings in and out: every value written is escaped (`esc`),
labels and titles included, so a label like `<script>` is text wherever it
lands. Nothing here reads a clock or a file; the evidence and the chart
answer (evidence.py, chart.py) are the only inputs.

Why SVG written by hand on the server, not a charting library in the
browser: the core is standard library only, and the page must say what the
evidence says, nothing a client could compute differently. Options were a
JS chart library (a second dependency to vendor and pin, and the chart's
logic in another language, untested by these tests), a canvas drawn by our
own JS (no text in the DOM: titles, tests and screen readers see nothing),
or SVG built here (this): the picture is a string a test can read, and
every mark carries its `<title>`.

Colour carries state, the same everywhere (strips, badges, sections), and
is never the only carrier: every state mark also has a word or a glyph, so
the page reads in greyscale and with red-green colour blindness. The
colours (decided 2026-12-13): OK green, FIRING red, quarantine and frozen
yellow, PENDING hatched red (on its way to FIRING), RESOLVING hatched green
(on its way to OK). Each text colour on the dark background, and the dark
background as text on each fill, meets WCAG AA (4.5:1 for normal text):
`contrast` computes it, and a test holds every pair used to it.

A picture at the page's size (the chart, the episode's strip). A picture
drawn in a viewBox and set to its box's width scales everything in it by
the box's width over the viewBox's: at 2560 px a chart laid out 800 wide
was 650 px tall and its 11-unit text 32 px. So a picture is two SVGs. The
outer one has no viewBox: it is its box's width and a fixed height in px,
so its units are the page's pixels, and every word, icon and dot is drawn
in it, at the page's size, its x a share of the width (`share`) and its
y in px (the outer height is the layout's height, so a layout unit of y
is a px). Inside it, a stretched SVG (`stretched`: the layout's viewBox,
`preserveAspectRatio="none"`, 100 % × 100 %) draws what lies on the data's
axes: rects, lines, the series. A wider screen draws the picture wider,
never taller, and its text never grows. Stretched, a line's stroke would
widen with the x scale (1.5 px at 800 units, 4.5 at 2400); shard.css
gives every stroke in a stretched SVG `vector-effect: non-scaling-stroke`,
so it stays the width it says. Options were an HTML overlay for the text
(positioned by `style`, which the CSP forbids), a script re-laying the
picture out at its real width (the server's markup itself wrong without
it), or several layouts picked by the screen's width (their text still
scaling between the breakpoints). A word or an icon that must sit beside
its point is placed by the point's share plus an offset in px (`dx`), so
it stays there however far the plot is stretched: a decision's word on
the chart (`chart_svg`), an event icon on the strip (strips.py,
`episode_strip`; docs/gotchas.md).

A hatch keeps its angle. A pattern on the stretched plot stretches too: its
45° stripes lean flat and spread at 3x. So whatever is filled with a hatch
(a PENDING or RESOLVING segment, a version band whose definition was not
recorded, a chart's no-samples band) is drawn in the outer SVG, its x and
width shares of the picture's, and its pattern's tile in user space: the
page's pixels.
"""

import html
import math
from collections.abc import Iterable, Sequence
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from gregoreo.application.status_json import iso_time

BACKGROUND = "#0b1020"
PANEL = "#131a33"
TEXT = "#c8d3f5"
MUTED = "#7a88b8"
LINE = "#7dcfff"
RED = "#ff6b8b"
GREEN = "#9ece6a"
YELLOW = "#e0af68"
ORANGE = "#ff9e64"
INFO = "#7aa2f7"
"""Neutral information that is no state: "catching up", a derived note, a
chart's note. Yellow means quarantine and frozen only."""
GRID = "#1f2a48"
"""The chart's grid lines: the page's line colour, no state."""

STATE_COLOURS: dict[str, str] = {
    "ok": GREEN,
    "firing": RED,
    "frozen": YELLOW,
    "pending": RED,
    "resolving": GREEN,
}
"""A state's colour. PENDING and RESOLVING share their destination's colour,
hatched (`HATCHED`): the hatch says "on its way", the hue says where to."""

HATCHED = frozenset({"pending", "resolving"})

STATE_LABELS: dict[str, str] = {
    "ok": "OK",
    "firing": "FIRING",
    "frozen": "FROZEN",
    "pending": "PENDING",
    "resolving": "RESOLVING",
    "removed": "removed",
    "dead": "dead",
}
"""The word each state segment carries, when it fits."""

STATE_GLYPHS: dict[str, str] = {
    "ok": "○",
    "firing": "●",
    "frozen": "◐",
    "pending": "◔",
    "resolving": "◕",
    "removed": "×",
    "dead": "–",
}
"""The glyph a segment too narrow for its word carries instead: the state is
never told by colour alone."""

NEUTRAL_HUES = ("#7aa2f7", "#bb9af7", "#7dcfff", "#c0caf5")
"""Definition versions' bands: blue, purple, cyan, lavender, cycled. Never a
state colour (no red, green, yellow or orange), so a version is never read
as a state; the band's text says which version it is."""

PROBLEM = ORANGE
"""An open problem that is not a state (a failing delivery): its own colour,
apart from FIRING's red."""

GLYPH_WIDTH = 7.0
"""Width of one character of the 11 px monospace the strips use, in px: what
decides whether a segment's word fits or it carries its glyph."""


def esc(value: object) -> str:
    """Any value as text safe inside an element or a quoted attribute: `&`, `<`,
    `>`, `"` and `'` escaped. The one escape the page uses; nothing is written
    without it."""
    return html.escape(str(value), quote=True)


def contrast(foreground: str, background: str) -> float:
    """The WCAG 2 contrast ratio of two `#rrggbb` colours, from 1 to 21."""

    def luminance(colour: str) -> float:
        channels = [int(colour[i : i + 2], 16) / 255 for i in (1, 3, 5)]
        linear = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in channels]
        return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]

    high, low = sorted((luminance(foreground), luminance(background)), reverse=True)
    return (high + 0.05) / (low + 0.05)


def defs() -> str:
    """The hatches: one per hatched state, and a neutral one for a definition
    not recorded. Each page that draws a strip writes them once."""
    patterns = [_hatch(f"hatch-{state}", STATE_COLOURS[state]) for state in sorted(HATCHED)] + [
        _hatch("hatch-unknown", MUTED)
    ]
    return f"<defs>{''.join(patterns)}</defs>"


def _hatch(name: str, colour: str) -> str:
    return (
        f'<pattern id="{name}" width="6" height="6" patternUnits="userSpaceOnUse"'
        ' patternTransform="rotate(45)">'
        f'<rect width="6" height="6" fill="{BACKGROUND}"/>'
        f'<rect width="3" height="6" fill="{colour}"/></pattern>'
    )


def state_fill(state: str) -> str:
    """A state's fill: its colour, or its hatch."""
    if state in HATCHED:
        return f"url(#hatch-{state})"
    return STATE_COLOURS.get(state, PANEL)


def label_fits(label: str, width: float) -> bool:
    return len(label) * GLYPH_WIDTH + 4 <= width


def segment(
    state: str,
    x: float,
    y: float,
    width: float,
    height: float,
    title: str,
    label: str = "",
    *,
    key: str,
    of: int,
) -> tuple[str, str]:
    """One state segment, on a picture `of` units wide: its rect and its
    `<title>` (`<g class="seg …" data-seg="key">`, for the stretched plot),
    and its word, or its glyph when the word doesn't fit (`<text
    data-seg="key">`, at the page's size: module docstring). A hatched
    state's text sits on a dark chip (text on stripes has no contrast to
    speak of); a solid state's is dark on its colour.

    A hatched segment is drawn whole at the page's size, its x and width
    shares of the picture's (`share`), and nothing of it on the plot
    (module docstring, "A hatch keeps its angle")."""
    word = label or STATE_LABELS.get(state, state)
    glyph = STATE_GLYPHS.get(state, "?")
    # A segment too narrow for its glyph carries none: glyphs of neighbouring
    # slivers would pile on each other into an unreadable smear. Its title
    # still says it, and its colour.
    text = word if label_fits(word, width) else glyph if label_fits(glyph, width) else ""
    middle = y + height / 2 + 4
    colour = STATE_COLOURS.get(state)
    if colour is None or not text:
        ink, chip = TEXT, ""
    elif state in HATCHED:
        chip_width = len(text) * GLYPH_WIDTH + 4
        chip = (
            f'<rect x="{share(x + 1, of)}" y="{px(y + 2)}" width="{px(chip_width)}"'
            f' height="{px(height - 4)}" fill="{BACKGROUND}"/>'
        )
        ink = colour
    else:
        ink, chip = BACKGROUND, ""
    hatched = state in HATCHED
    place = (lambda value: share(value, of)) if hatched else px
    drawn = (
        f'<g class="seg s-{esc(state)}" data-seg="{esc(key)}" role="img">'
        f"<title>{esc(title)}</title>"
        f'<rect x="{place(x)}" y="{px(y)}" width="{place(max(width, 1.0))}"'
        f' height="{px(height)}" fill="{state_fill(state)}"/></g>'
    )
    said = chip + (
        f'<text data-seg="{esc(key)}" x="{share(x + 3, of)}" y="{px(middle)}" fill="{ink}">'
        f"{esc(text)}</text>"
        if text
        else ""
    )
    return ("", drawn + said) if hatched else (drawn, said)


def px(value: float) -> str:
    """A coordinate, to a tenth of a pixel: shorter text, the same picture."""
    rounded = round(value, 1)
    return str(int(rounded)) if rounded == int(rounded) else str(rounded)


def share(value: float, width: float) -> str:
    """A coordinate on a picture `width` units wide as a share of its width, in
    %, to a thousandth of a percent (2.4 hundredths of a px at 2400 px): where
    a word or a dot drawn at the page's size lands on a stretched plot."""
    return f"{round(value * 100 / width, 3):g}%"


def stretched(width: int, height: int, body: str) -> str:
    """`body`, in units of a `width` × `height` layout, stretched across its
    picture's whole box, whatever its aspect (module docstring, "A picture
    at the page's size")."""
    return (
        f'<svg viewBox="0 0 {width} {height}" preserveAspectRatio="none"'
        f' width="100%" height="100%">{body}</svg>'
    )


# Decimation.


def decimate(
    points: Sequence[tuple[int, float]],
    columns: int,
    start: int | None = None,
    end: int | None = None,
) -> list[tuple[int, float]]:
    """At most 4 points per pixel column (M4): in each column of [start, end)
    (the points' own span by default), the first, the lowest, the highest and
    the last, in time order.

    Why M4 and not one point per column or an average: the peak is usually
    why the alert fired, and an average or every n-th point would draw a
    line that never crossed the threshold it crossed. The first and last
    keep the line joining its neighbours where it really does; the min and
    max keep every excursion. So the global min and max always survive, and
    a million points draw as at most 4 × columns. Options were LTTB (a
    shape-preserving pick of one point per bucket, which may still drop a
    one-sample spike), min-max alone (the joins between columns jump), or
    this.

    `points` are time-ordered and finite (the chart splits a series at NaN
    and the infinities before it decimates, chart_svg).
    """
    if columns <= 0 or not points:
        return []
    lo = points[0][0] if start is None else start
    hi = points[-1][0] if end is None else end
    span = max(hi - lo, 1)
    kept: list[tuple[int, float]] = []
    bucket: list[tuple[int, float]] = []
    current = None
    for point in points:
        column = min(max((point[0] - lo) * columns // span, 0), columns - 1)
        if column != current:
            kept += _m4(bucket)
            bucket, current = [], column
        bucket.append(point)
    kept += _m4(bucket)
    return kept


def _m4(bucket: list[tuple[int, float]]) -> list[tuple[int, float]]:
    if len(bucket) <= 4:
        return bucket
    low = min(range(len(bucket)), key=lambda i: bucket[i][1])
    high = max(range(len(bucket)), key=lambda i: bucket[i][1])
    return [bucket[i] for i in sorted({0, low, high, len(bucket) - 1})]


# The chart.


def finite_runs(points: Iterable[Sequence[object]]) -> tuple[list[list[tuple[int, float]]], int]:
    """The chart answer's points split into runs of finite values, and how many
    were not (NaN or an infinity, as "NaN", "+Inf", "-Inf": facts.py's rule):
    a staleness marker is a gap in the line, not a point on it."""
    runs: list[list[tuple[int, float]]] = []
    run: list[tuple[int, float]] = []
    skipped = 0
    for timestamp, value in points:
        if isinstance(value, int | float) and math.isfinite(value):
            run.append((int(timestamp), float(value)))  # type: ignore[arg-type]
            continue
        skipped += 1
        if run:
            runs.append(run)
            run = []
    if run:
        runs.append(run)
    return runs, skipped


def chart_svg(
    window: dict,
    width: int,
    height: int,
    *,
    thresholds: Sequence[tuple[int, int, float, str]] = (),
    markers: Sequence[tuple[int, float, str, str]] = (),
    shade: tuple[int, int] | None = None,
    ident: str = "chart",
    open_end: bool = False,
) -> str:
    """An episode's chart (chart.py's answer: `start`, `end`, `points`, `note`)
    as an SVG `width` × `height`.

    `thresholds`: (from, to, value, title) dashed lines, one per definition
    version that has a recorded threshold, over the time it held, each
    labelled `> value`. `markers`: (timestamp, value, state, title)
    decisions, a dot each in its state's colour and its word
    (`DECISION_WORDS`) beside it. `shade`: (from, to), the time the alert fired.
    Every point is placed by data time on [start, end), the axis the strip
    under it shares (strips.py, `plot_x`). `ident` names the chart's title
    element and its hatch (a page with two layouts of one chart gives each
    its own). `open_end`: the episode is open, so its window runs to the
    log's newest sample, and a series whose own samples stop before it
    says where (`_no_samples`).

    For the hover readout (static/chart.js), the SVG says its window
    (`data-start`, `data-end`, data time, ms) and its width
    (`data-layout-width`), and each series line the time and the value of
    every vertex it draws (`data-t`, `data-v`, in the order of its
    `points`): the script shows what the server wrote, and computes
    nothing. It is focusable (`tabindex`), so the keyboard reaches it.
    """
    start, end = window["start"], window["end"]
    runs, skipped = finite_runs(window["points"])
    values = [v for run in runs for _, v in run]
    values += [value for _, _, value, _ in thresholds]
    values += [value for _, value, _, _ in markers]
    low, high = (min(values), max(values)) if values else (0.0, 1.0)
    if high == low:
        low, high = low - 1.0, high + 1.0
    pad = (high - low) * 0.08
    low, high = low - pad, high + pad
    top, bottom = 8.0, height - 18.0
    left, right = plot_edges(width)

    def x(t: int) -> float:
        return plot_x(t, start, end, width)

    def y(v: float) -> float:
        return bottom - (v - low) * (bottom - top) / (high - low)

    def at(value: float) -> str:
        return share(value, width)

    # Two pictures in one (module docstring, "A picture at the page's size"):
    # `plot`, stretched across the box, holds what is drawn on the data's
    # axes; `marks`, in the page's pixels, holds every word and dot.
    plot = [f'<rect width="{width}" height="{height}" fill="{PANEL}"/>']
    marks = []
    if shade is not None:
        x0, x1 = x(max(shade[0], start)), x(min(shade[1], end))
        plot.append(
            f'<rect class="firing-span" x="{px(x0)}" y="0" width="{px(max(x1 - x0, 1))}"'
            f' height="{height}" fill="{RED}" fill-opacity="0.1"/>'
        )
    for tick in round_ticks(low, high):
        y_at = y(float(tick))
        plot.append(
            f'<line class="grid" x1="{px(left)}" y1="{px(y_at)}" x2="{px(right)}" y2="{px(y_at)}"'
            f' stroke="{GRID}"/>'
        )
        marks.append(
            f'<text class="tick" data-tick-y="{tick}" x="{at(left - 3)}" y="{px(y_at + 4)}"'
            f' fill="{MUTED}" text-anchor="end">{tick}</text>'
        )
    last = runs[-1][-1][0] if runs else None
    if open_end and last is not None and last < end - 1:
        marks.append(_no_samples(ident, last, x(last), right, top, bottom, width))
    for t0, t1, value, title in thresholds:
        x1 = x(min(t1, end))
        plot.append(
            f'<g class="threshold"><title>{esc(title)}</title>'
            f'<line x1="{px(x(max(t0, start)))}" y1="{px(y(value))}"'
            f' x2="{px(x1)}" y2="{px(y(value))}"'
            f' stroke="{RED}" stroke-dasharray="4 3"/></g>'
        )
        # Its label apart, with the same title: a word is never on the plot.
        marks.append(
            f'<g class="threshold-label"><title>{esc(title)}</title>'
            f'<text x="{at(x1 - 2)}" y="{px(y(value) - 4)}" fill="{RED}" text-anchor="end">'
            f"&gt; {value:g}</text></g>"
        )
    for run in runs:
        kept = decimate(run, max(int(right - left), 1), start, end)
        line = " ".join(f"{px(x(t))},{px(y(v))}" for t, v in kept)
        times = " ".join(str(t) for t, _ in kept)
        said = " ".join(repr(v) for _, v in kept)
        plot.append(
            f'<polyline class="series" fill="none" stroke="{LINE}" stroke-width="1.5"'
            f' points="{line}" data-t="{times}" data-v="{said}"/>'
        )
    for t, value, state, title in markers:
        colour = STATE_COLOURS.get(state, TEXT)
        word = DECISION_WORDS[state]
        # Every decision carries its word, at its dot: x is the dot's share and
        # `dx` 6 px, so the word stays beside its dot however far the plot is
        # stretched (6 layout units were 18 px at 2400 px). Near the right
        # edge it ends at the dot instead, so it never runs past the picture:
        # decided at the least scale, where a word starting right of its dot
        # reaches furthest past the edge relative to the width.
        late = x(t) * LEAST_SCALE + 6 + len(word) * WORD_ADVANCE > width * LEAST_SCALE
        side = ' dx="-6" text-anchor="end"' if late else ' dx="6"'
        label = (
            f'<text class="label" x="{at(x(t))}"{side} y="{px(y(value) - 6)}" fill="{TEXT}">'
            f"{esc(word)}</text>"
        )
        marks.append(
            f'<g class="marker"><title>{esc(title)}</title>'
            f'<circle cx="{at(x(t))}" cy="{px(y(value))}" r="3.5" fill="{colour}"'
            f' stroke="{BACKGROUND}"/>{label}</g>'
        )
    # The time axis: where it starts and ends, in data time (the axis' clock),
    # short on screen; whole, in ISO, in its title.
    marks.append(
        f'<g class="axis"><title>data time, the samples\' own clock: {esc(iso_time(start))}'
        f" to {esc(iso_time(end))}</title>"
        f'<text x="{at(left)}" y="{height - 3}" fill="{MUTED}">{esc(_clock(start))}</text>'
        f'<text x="{at((left + right) / 2)}" y="{height - 3}" fill="{MUTED}"'
        ' text-anchor="middle">data</text>'
        f'<text x="{at(right)}" y="{height - 3}" fill="{MUTED}" text-anchor="end">'
        f"{esc(_clock(end))}</text></g>"
    )
    if window.get("note"):
        marks.append(
            f'<text class="note" x="{at(left + 4)}" y="{px(height / 2)}" fill="{INFO}">'
            f"{esc(window['note'])}</text>"
        )
    # The readout's marks, empty and out of sight until a pointer or the
    # keyboard picks a point (static/chart.js fills them). The crosshair is
    # on the plot, in its units, where chart.js moves it to a vertex's x.
    plot.append(
        f'<g class="readout"><line data-crosshair="" x1="{px(left)}" y1="{px(top)}"'
        f' x2="{px(left)}" y2="{px(bottom)}" stroke="{TEXT}" stroke-dasharray="2 2"/></g>'
    )
    marks.append(
        f'<g class="readout"><text data-readout="" x="{at(right)}" y="{px(top + 10)}"'
        f' fill="{TEXT}" text-anchor="end"></text></g>'
    )
    return (
        f'<svg class="chart" width="100%" height="{height}" data-start="{start}"'
        f' data-end="{end}" data-layout-width="{width}" tabindex="0" role="img"'
        f' aria-labelledby="{esc(ident)}-title" font-size="11">'
        f'<title id="{esc(ident)}-title">{esc(_chart_title(window, skipped))}</title>'
        + stretched(width, height, "".join(plot))
        + "".join(marks)
        + "</svg>"
    )


LEAST_SCALE = 672 / 800
"""The least a picture is stretched, its width shown over its own: a wide one's
800 units on a 720 px screen less its 24 px gutters (shard.css), and a
phone's 343 on a 320 px screen less its 16 px ones (288 / 343, about the
same). A strip's event icons' nudges and a chart's decision words' anchors
are worked out at this scale, so they hold at every wider one."""
WORD_ADVANCE = 7.2
"""One character of the chart's 11 px monospace, px, rounded up (an advance
of 0.65 em; Menlo's is 0.6): how wide a decision's word is drawn at most."""
DECISION_WORDS = {**STATE_LABELS, "ok": "RESOLVED"}
"""A decision dot's word, by the state it moves to: its state's label
(FIRING for the opening, PENDING or RESOLVING for a debounce's wait),
except a move back to OK, which reads RESOLVED, the edge's name
(docs/glossary.md): "OK" beside an alert's last dot would read as the
check's state, not as the alert ending."""


GUTTER = 40.0
"""The chart's left margin, px: room for the y ticks' numbers."""
MARGIN = 4.0
"""The chart's right margin, px."""


def plot_edges(width: int) -> tuple[float, float]:
    """The plot's left and right edges in a chart `width` wide: where data time
    starts and ends. The strip under a chart draws on the same edges, so a
    state's segment starts under the chart's span of it."""
    return GUTTER, width - MARGIN


def plot_x(t: int, start: int, end: int, width: int) -> float:
    """Where data time `t` falls on a chart (or its strip) `width` wide, over
    [start, end)."""
    left, right = plot_edges(width)
    return left + (t - start) * (right - left) / max(end - start, 1)


def _no_samples(
    ident: str, last: int, at: float, right: float, top: float, bottom: float, width: int
) -> str:
    """Where an open episode's series has no more samples: a muted label at its
    last one, and a hatched band from there to the plot's right edge.

    Why: an open episode's chart runs to the log's newest sample (chart.py,
    `chart_window`), and a series that went quiet before it ends mid-chart.
    A bare line that stops reads as "the value dropped off" or as a
    drawing bug; a flat line carried to the edge would invent samples.
    Options were cutting the window at the series' own last sample (the
    alert is still open after it: the window would hide how long) or this.

    Both at the page's size (`chart_svg`): the label, a word, and the band,
    a hatch (module docstring, "A hatch keeps its angle"), its x and width
    shares of the chart's.
    """
    hatch = f"{esc(ident)}-gap"
    return (
        f"<defs>{_hatch(hatch, MUTED)}</defs>"
        f'<rect data-no-samples="" x="{share(at, width)}" y="{px(top)}"'
        f' width="{share(right - at, width)}" height="{px(bottom - top)}" fill="url(#{hatch})"'
        f' fill-opacity="0.25">'
        f"<title>no samples after {esc(iso_time(last))} (data clock)</title></rect>"
        f'<text data-last-sample="" x="{share(at - 4, width)}" y="{px(bottom - 6)}" fill="{MUTED}"'
        f' text-anchor="end">last sample {esc(_clock(last))} data</text>'
    )


def round_ticks(low: float, high: float, wanted: int = 4) -> list[str]:
    """The y axis' ticks on [low, high]: every multiple of a round step (1, 2,
    2.5 or 5 times a power of ten), the step the smallest of those that cuts
    the range into at most `wanted` parts. As decimal text, exactly: 0.3,
    not 0.30000000000000004.

    Why decimals and not floats: a tick is read as a number (0.9, the
    threshold, sits on one), and 3 × 0.1 in binary is not 0.3. Options were
    formatting floats with a fixed precision (a step of 0.0025 needs four
    places, a step of 500 none) or computing in Decimal (this): each tick
    is k × step, exactly, and its text is its value. At least two ticks
    always fall inside: the step is under half the range.
    """
    raw = Decimal(repr((high - low) / wanted))
    power = Decimal(1).scaleb(raw.adjusted())
    step = min(power * m for m in _ROUND if power * m >= raw)
    lo = (Decimal(repr(low)) / step).to_integral_value(rounding=ROUND_CEILING)
    hi = (Decimal(repr(high)) / step).to_integral_value(rounding=ROUND_FLOOR)
    return [format((k * step).normalize(), "f") for k in range(int(lo), int(hi) + 1)]


_ROUND = (Decimal(1), Decimal(2), Decimal("2.5"), Decimal(5), Decimal(10))


def _clock(at: int) -> str:
    """HH:MM:SS of a time (UTC), from its ISO form."""
    return iso_time(at)[11:19]


def _chart_title(window: dict, skipped: int) -> str:
    series = window.get("series")
    named = "no series" if series is None else _labels_text(series)
    count = len(window["points"])
    gaps = f", {skipped} not finite (gaps)" if skipped else ""
    return f"{named}: {count} samples in data time [{window['start']}, {window['end']}){gaps}"


def _labels_text(labels: dict) -> str:
    name = labels.get("__name__", "")
    rest = ",".join(f'{k}="{v}"' for k, v in labels.items() if k != "__name__")
    return f"{name}{{{rest}}}"
