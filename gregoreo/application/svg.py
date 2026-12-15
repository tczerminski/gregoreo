"""The chart of an episode's series as SVG text, and the decimation that keeps
it the size of its pixels, not of its samples.

Drawn with svg_parts.py's palette, escape and coordinates, by its "picture
at the page's size" technique: a stretched plot for what lies on the data's
axes, every word and dot at the page's pixels. svg.py is also the one
import of the pictures' parts (`__all__`), as the page's modules and tests
know them.
"""

import math
from collections.abc import Iterable, Sequence
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from gregoreo.application.status_json import iso_time
from gregoreo.application.svg_parts import (
    BACKGROUND,
    GLYPH_WIDTH,
    GREEN,
    GRID,
    HATCHED,
    INFO,
    LINE,
    MUTED,
    NEUTRAL_HUES,
    ORANGE,
    PANEL,
    PROBLEM,
    RED,
    STATE_COLOURS,
    STATE_GLYPHS,
    STATE_LABELS,
    TEXT,
    YELLOW,
    contrast,
    defs,
    esc,
    hatch,
    label_fits,
    px,
    segment,
    share,
    state_fill,
    stretched,
)

# The pictures' one import: the parts, as the page's modules know them, and the
# chart's own.
__all__ = [
    "BACKGROUND",
    "DECISION_WORDS",
    "GLYPH_WIDTH",
    "GREEN",
    "GUTTER",
    "HATCHED",
    "INFO",
    "LEAST_SCALE",
    "LINE",
    "MARGIN",
    "MUTED",
    "NEUTRAL_HUES",
    "ORANGE",
    "PANEL",
    "PROBLEM",
    "RED",
    "STATE_COLOURS",
    "STATE_GLYPHS",
    "STATE_LABELS",
    "TEXT",
    "WORD_ADVANCE",
    "YELLOW",
    "chart_svg",
    "contrast",
    "decimate",
    "defs",
    "esc",
    "finite_runs",
    "label_fits",
    "plot_edges",
    "plot_x",
    "px",
    "round_ticks",
    "segment",
    "share",
    "state_fill",
    "stretched",
]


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
    gap = f"{esc(ident)}-gap"
    return (
        f"<defs>{hatch(gap, MUTED)}</defs>"
        f'<rect data-no-samples="" x="{share(at, width)}" y="{px(top)}"'
        f' width="{share(right - at, width)}" height="{px(bottom - top)}" fill="url(#{gap})"'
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
