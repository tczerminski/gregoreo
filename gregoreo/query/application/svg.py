"""The chart of an episode's series as SVG text, and the decimation that keeps
it the size of its pixels, not of its samples.

Drawn with svg_parts.py's palette, escape and coordinates, by its "picture
at the page's size" technique: a stretched plot for what lies on the data's
axes, every word and dot at the page's pixels, each text placed by
chart_text.py's rule (none over another). svg.py is also the one
import of the pictures' parts (`__all__`), as the page's modules and tests
know them.
"""

import math
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.chart import ChartAnswer, Point
from gregoreo.query.application.chart_text import (
    LEAST_SCALE,
    WORD_ADVANCE,
    axis_ticks,
    beside,
    stands_clear,
    text_box,
)
from gregoreo.query.application.facts import LabelsObject
from gregoreo.query.application.svg_parts import (
    BACKGROUND,
    GLYPH_WIDTH,
    GREEN,
    GRID,
    HATCHED,
    INFO,
    MUTED,
    NEUTRAL_HUES,
    PANEL,
    PROBLEM,
    RED,
    STATE_COLOURS,
    STATE_GLYPHS,
    TEXT,
    YELLOW,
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
    "MARGIN",
    "MUTED",
    "NEUTRAL_HUES",
    "PANEL",
    "PROBLEM",
    "RED",
    "STATE_COLOURS",
    "STATE_GLYPHS",
    "TEXT",
    "WORD_ADVANCE",
    "YELLOW",
    "chart_svg",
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
    keep: Collection[int] = (),
) -> list[tuple[int, float]]:
    """At most 4 points per pixel column (M4): in each column of [start, end)
    (the points' own span by default), the first, the lowest, the highest and
    the last, in time order; and besides them every point whose time is in
    `keep` (the decisions' samples).

    Why `keep`: a decision's marker is drawn from its fact, not from the
    line, and the readout reads the line's vertices. Thinned away (a
    sample between a higher and a lower one in its column: at a 15 s
    scrape, an episode of about 8 hours on a phone), pointing at the `fired`
    dot showed the neighbouring sample, 6 px off, with no decision. A
    decision is one point per fact, so the line stays at most
    4 × columns plus the decisions.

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

    def _m4(bucket: list[tuple[int, float]]) -> list[tuple[int, float]]:
        if len(bucket) <= 4:
            return bucket
        low = min(range(len(bucket)), key=lambda i: bucket[i][1])
        high = max(range(len(bucket)), key=lambda i: bucket[i][1])
        kept = {0, low, high, len(bucket) - 1}
        kept |= {i for i, (t, _) in enumerate(bucket) if t in keep}
        return [bucket[i] for i in sorted(kept)]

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


# The chart.


def finite_runs(points: Iterable[Point]) -> tuple[list[list[tuple[int, float]]], int]:
    """The chart answer's points split into runs of finite values, and how many
    were not (NaN or an infinity, as "NaN", "+Inf", "-Inf": facts.py's rule):
    a staleness marker is a gap in the line, not a point on it."""
    runs: list[list[tuple[int, float]]] = []
    run: list[tuple[int, float]] = []
    skipped = 0
    for timestamp, value in points:
        if isinstance(value, int | float) and math.isfinite(value):
            run.append((int(timestamp), float(value)))
            continue
        skipped += 1
        if run:
            runs.append(run)
            run = []
    if run:
        runs.append(run)
    return runs, skipped


def chart_svg(
    window: ChartAnswer,
    width: int,
    height: int,
    *,
    thresholds: Sequence[tuple[int, int, float, str]] = (),
    markers: Sequence[tuple[int, float, str, str]] = (),
    decisions: Mapping[int, str] | None = None,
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
    (`DECISION_WORDS`) beside it. `decisions`: by a marker's timestamp, what
    the readout's label says of its decision (its transition, LSN and
    cause). `shade`: (from, to), the time the alert fired.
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
    `points`) and its series (`data-series`), and each decision's marker
    its time and its words (`data-t`, `data-decision`): the script shows
    what the server wrote, and computes nothing but where to put it. It is
    focusable (`tabindex`), so the keyboard reaches it.
    """

    # The phases: these closures, then the scale (the range and its ticks),
    # then the picture, the plot's shapes and the marks' words in the order
    # they are placed. The closures read what the scale and the picture set
    # (`last`, `placed`, `skipped`, the edges); each is called only after it
    # is set.

    def _clock(at: int) -> str:
        """HH:MM:SS of a time (UTC), from its ISO form."""
        return iso_time(at)[11:19]

    def _labels_text(labels: LabelsObject) -> str:
        name = labels.get("__name__", "")
        rest = ",".join(f'{k}="{v}"' for k, v in labels.items() if k != "__name__")
        return f"{name}{{{rest}}}"

    # `last` is passed: the outer binds it after this def, so its narrowing
    # (not None) would not reach here as an outer read.
    def _no_samples(last: int) -> str:
        """Where an open episode's series has no more samples: a muted label at its
        last one, and a hatched band from there to the plot's right edge.

        Why: an open episode's chart runs to the log's newest sample (chart.py,
        `chart_window`), and a series that went quiet before it ends mid-chart.
        A bare line that stops reads as "the value dropped off" or as a
        drawing bug; a flat line carried to the edge would invent samples.
        Options were cutting the window at the series' own last sample (the
        alert is still open after it: the window would hide how long) or this.

        Both at the page's size (`chart_svg`): the label, a word, and the band,
        a hatch (svg_parts.py, "A hatch keeps its angle"), its x and width
        shares of the chart's. The label is centred on the last sample at the
        plot's foot, slid along (`dx`, px) as far as it must to stand over the
        plot at the least scale; at a wider one the plot widens about it, so it
        stays over it. So it is clear of the y ticks (left of the plot) and the
        axis' times (under it), the only texts placed before it, and is added
        to `placed`. Ending at the last sample, near the left edge of a phone's
        chart, it ran over the y ticks; a phone's chart at 288 px holds its
        180 px at the last sample no other way.
        """
        # x(last); the enclosing `at` is the function that places a word.
        at = x(last)
        gap = f"{esc(ident)}-gap"
        # Said in UTC here, and again in the reader's zone by static/zone.js
        # (`data-said`, as an axis tick): a time of day with no zone is read in
        # whatever zone the reader assumes, and this one said UTC on a page in
        # local time. The room is its widest form, a zone's label of 9
        # characters (`UTC+14:00`). Where its day is not the page's, the script
        # says the day too, on a line above (`last sample 2024-12-12` over
        # `10:47:30 UTC+14:00 data`): on one line, 46 characters, it is 304 px,
        # wider than a 320 px phone's plot (251 px); each of the two lines is
        # within this room, and the line above is reserved too. Options were
        # dropping the time from the label (it is the one place the chart says
        # where its series stopped) or this.
        said = f"last sample {_clock(last)} data"
        room = f"last sample {_clock(last)} UTC+00:00 data"
        half = len(room) * WORD_ADVANCE / 2
        least, most = (GUTTER - at) * LEAST_SCALE + half, (right - at) * LEAST_SCALE - half
        dx = round(max(least, min(0.0, most)), 1)
        y = bottom - 6
        placed.append(text_box(at, dx, "middle", room, y))
        # The day's line, 1.2em of the chart's 11 px above (static/zone.js).
        placed.append(text_box(at, dx, "middle", f"last sample {iso_time(last)[:10]}", y - 13.2))
        return (
            f"<defs>{hatch(gap, MUTED)}</defs>"
            f'<rect data-no-samples="" x="{share(at, width)}" y="{px(top)}"'
            f' width="{share(right - at, width)}" height="{px(bottom - top)}" fill="url(#{gap})"'
            f' fill-opacity="0.25">'
            f"<title>no samples after {esc(iso_time(last))} (data clock)</title></rect>"
            f'<text data-last-sample="" data-said="{last}" x="{share(at, width)}" dx="{px(dx)}"'
            f' y="{px(y)}"'
            f' fill="{MUTED}" text-anchor="middle">{esc(said)}</text>'
        )

    def _chart_title() -> str:
        series = window.get("series")
        named = "no series" if series is None else _labels_text(series)
        count = len(window["points"])
        gaps = f", {skipped} not finite (gaps)" if skipped else ""
        span = f"[{iso_time(window['start'])}, {iso_time(window['end'])})"
        return f"{named}: {count} samples in data time {span}{gaps}"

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
    # The y range reaches its outer ticks: a step coarse enough for its
    # numbers to fit the gutter may put a tick past the padded range
    # (`round_ticks`), and a tick is never drawn off the plot.
    ticks = round_ticks(low, high)
    if ticks:
        low, high = min(low, float(ticks[0][0])), max(high, float(ticks[-1][0]))
    top, bottom = 8.0, height - 18.0
    left, right = plot_edges(width)

    def x(t: int) -> float:
        return plot_x(t, start, end, width)

    def y(v: float) -> float:
        return bottom - (v - low) * (bottom - top) / (high - low)

    def at(value: float) -> str:
        return share(value, width)

    # Two pictures in one (svg_parts.py, "A picture at the page's size"):
    # `plot`, stretched across the box, holds what is drawn on the data's
    # axes; `marks`, in the page's pixels, holds every word and dot.
    plot = [f'<rect width="{width}" height="{height}" fill="{PANEL}"/>']
    marks: list[str] = []
    # No text over another (`stands_clear`): each text is placed in order, the
    # axis' ticks, the note, the y ticks, the last sample's label, the
    # decisions' words, then the threshold's labels, each kept only where it
    # stands clear of those placed before it, at every width the chart is
    # shown at. What must be read to read the chart (its axes) comes first,
    # then the facts: a decision is one, and its word gives way to nothing
    # but the axes, while a threshold is seen as its line, whose title says
    # its value. Placed before the words, `> 0.9` took `closed`'s left at a
    # resolve at the right edge, the commonest resolve. Whatever is left out
    # still says itself in its mark's title.
    axis_y = height - 3
    events = [t for t, _, _, _ in markers]
    axis, placed = axis_ticks(events, start, end, x, axis_y, width)
    if note := window["note"]:
        placed.append(text_box(left + 4, 0, "start", note, height / 2))
    if shade is not None:
        x0, x1 = x(max(shade[0], start)), x(min(shade[1], end))
        plot.append(
            f'<rect class="firing-span" x="{px(x0)}" y="0" width="{px(max(x1 - x0, 1))}"'
            f' height="{height}" fill="{RED}" fill-opacity="0.1"/>'
        )
    for tick_value, tick in ticks:
        y_at = y(float(tick_value))
        plot.append(
            f'<line class="grid" x1="{px(left)}" y1="{px(y_at)}" x2="{px(right)}" y2="{px(y_at)}"'
            f' stroke="{GRID}"/>'
        )
        marks.append(
            f'<text class="tick" data-tick-y="{_plain(tick_value)}" x="{at(left - 3)}"'
            f' y="{px(y_at + 4)}" fill="{MUTED}" text-anchor="end">{esc(tick)}</text>'
        )
        placed.append(text_box(left - 3, 0, "end", tick, y_at + 4))
    last = runs[-1][-1][0] if runs else None
    if open_end and last is not None and last < end - 1:
        marks.append(_no_samples(last))
    for t0, t1, value, title in thresholds:
        x1 = x(min(t1, end))
        plot.append(
            f'<g class="threshold"><title>{esc(title)}</title>'
            f'<line x1="{px(x(max(t0, start)))}" y1="{px(y(value))}"'
            f' x2="{px(x1)}" y2="{px(y(value))}"'
            f' stroke="{RED}" stroke-dasharray="4 3"/></g>'
        )
    # The series' selector on each of its lines, for the readout's label (a
    # chart with no series named, as in a bare window, says `{}`).
    named = esc(_labels_text(window.get("series") or {}))
    for run in runs:
        kept = decimate(run, max(int(right - left), 1), start, end, set(events))
        line = " ".join(f"{px(x(t))},{px(y(v))}" for t, v in kept)
        times = " ".join(str(t) for t, _ in kept)
        said = " ".join(repr(v) for _, v in kept)
        plot.append(
            f'<polyline class="series" fill="none" stroke="{INFO}" stroke-width="1.5"'
            f' points="{line}" data-t="{times}" data-v="{said}" data-series="{named}"/>'
        )
    # The readout's dot (static/chart.js places it), drawn before the
    # decisions' dots: on a decision's sample the marker, in its state's
    # colour, stays on top and covers it whole (the marker reaches 4 px with
    # its stroke, the dot's blue 3.5 px inside its own), so pointing at
    # `fired` does not turn its red dot blue; elsewhere the dot is the line's.
    marks.append(
        f'<g class="readout"><circle data-readout-dot="" cx="{at(left)}" cy="{px(top)}" r="4"'
        f' fill="{INFO}" stroke="{BACKGROUND}"/></g>'
    )
    said_of = decisions or {}
    for t, value, state, title in markers:
        colour = STATE_COLOURS.get(state, TEXT)
        word = DECISION_WORDS[state]
        # Every decision carries its word, at its dot: x is the dot's share and
        # `dx` 6 px, so the word stays beside its dot however far the plot is
        # stretched (6 layout units were 18 px at 2400 px). Right of the dot,
        # else ending at it (near the right edge, or where the right side is
        # taken), else left out: a flap's words a second apart overprinted
        # each other on a phone. A resolve at the right edge lay on the
        # threshold's label at every width: the label gives way (below).
        label = ""
        if (place := beside(x(t), 6, word, y(value) - 6, placed, width)) is not None:
            dx, anchor = place
            side = f' dx="{dx}"' + (' text-anchor="end"' if anchor == "end" else "")
            label = (
                f'<text class="label" x="{at(x(t))}"{side} y="{px(y(value) - 6)}"'
                f' fill="{TEXT}">{esc(word)}</text>'
            )
        marks.append(
            f'<g class="marker" data-t="{t}" data-decision="{esc(said_of.get(t, ""))}">'
            f"<title>{esc(title)}</title>"
            f'<circle cx="{at(x(t))}" cy="{px(y(value))}" r="3.5" fill="{colour}"'
            f' stroke="{BACKGROUND}"/>{label}</g>'
        )
    for t0, t1, value, title in thresholds:
        x0, x1 = x(max(t0, start)), x(min(t1, end))
        # Its label apart, with the same title: a word is never on the plot.
        # A label that would overprint an earlier text (a decision's word,
        # the last sample's label, another version's label) is left out: its
        # line's title still says the value. So is one longer than its line at
        # the least scale (a wider picture only gives the line more room), when
        # there are other versions: past its line it would stand on another's.
        # Rounded to six digits, unlike the threshold in the page's text
        # (page_parts.py, `threshold_text`): the label has little room beside
        # the line, 17 digits would overprint or be left out, and the title has
        # the whole value.
        said = f"> {value:g}"
        box = text_box(x1 - 2, 0, "end", said, y(value) - 4)
        its_own = len(thresholds) == 1 or (x1 - 2 - x0) * LEAST_SCALE >= len(said) * WORD_ADVANCE
        if its_own and stands_clear(box, placed, width):
            placed.append(box)
            marks.append(
                f'<g class="threshold-label"><title>{esc(title)}</title>'
                f'<text x="{at(x1 - 2)}" y="{px(y(value) - 4)}" fill="{RED}" text-anchor="end">'
                f"{esc(said)}</text></g>"
            )
    # The time axis (chart_text.py, `axis_ticks`): a tick at its start, at
    # each decision's dot and at its end, the clock on screen, ISO in its title.
    marks.append(axis)
    if window.get("note"):
        marks.append(
            f'<text class="note" x="{at(left + 4)}" y="{px(height / 2)}" fill="{INFO}">'
            f"{esc(window['note'])}</text>"
        )
    # The readout's marks, empty and out of sight until a pointer or the
    # keyboard picks a point (static/chart.js places and fills them). The
    # crosshair is on the plot, in its units, where chart.js moves it to a
    # vertex's x; the label is at the page's size (a share of the width, as
    # every dot and word here), on a backing in the panel's colour, so what
    # it lies over is hidden, not smeared (a halo per glyph read as one
    # smear with a tick or a word beneath).
    plot.append(
        f'<g class="readout"><line data-crosshair="" x1="{px(left)}" y1="{px(top)}"'
        f' x2="{px(left)}" y2="{px(bottom)}" stroke="{TEXT}" stroke-dasharray="2 2"/></g>'
    )
    # The backing is the panel's colour at an opacity of 0.85: what lies
    # under the label stays a hint of where it is, too faint to read into
    # the label's text (with none, the two texts read as one).
    marks.append(
        f'<g class="readout"><rect data-readout-backing="" x="{at(left)}"'
        f' y="{px(top)}" width="0" height="0" fill="{PANEL}" fill-opacity="0.85"'
        f' stroke="{GRID}"/>'
        f'<text data-readout-label="" x="{at(left)}" y="{px(top)}" fill="{TEXT}"></text></g>'
    )
    return (
        f'<svg class="chart" width="100%" height="{height}" data-start="{start}"'
        f' data-end="{end}" data-layout-width="{width}" tabindex="0" role="img"'
        f' aria-labelledby="{esc(ident)}-title" font-size="11">'
        f'<title id="{esc(ident)}-title">{esc(_chart_title())}</title>'
        + stretched(width, height, "".join(plot))
        + "".join(marks)
        + "</svg>"
    )


DECISION_WORDS = {
    "firing": "fired",
    "ok": "closed",
    "pending": "pending entered",
    "resolving": "resolving entered",
}
"""A decision dot's word, by the state it moves to: its edge's name, in the
past tense, in lowercase as every state word on the page (docs/adr/0061).
A dot is a fact, an event that happened at one time, so it says what
happened; `firing` beside the opening's dot read as the state the check is
in. A decision back to ok says `closed`, the episode's own word for its end
("resolved" was the page's alone). The state words (firing, ok, pending,
resolving) stay with what lasts: the strip's segments and the chart's red
band."""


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


def round_ticks(low: float, high: float, wanted: int = 4) -> list[tuple[Decimal, str]]:
    """The y axis' ticks on [low, high], each its value and its text: every
    multiple of a round step (1, 2, 2.5 or 5 times a power of ten), the
    step the smallest of those that cuts the range into at most `wanted`
    parts and whose texts all fit the gutter (`TICK_CHARACTERS`) in one form
    (`_forms`): every tick written whole, or every one with one SI prefix.
    Where fewer than two multiples of that step fall in the range, the
    ticks are the two that enclose it, and the chart's y range grows to them. Values
    no prefix can shorten enough (beyond about 1e-12 to 1e18 in size) get
    no ticks.

    Why decimals and not floats: a tick is read as a number (0.9, the
    threshold, sits on one), and 3 × 0.1 in binary is not 0.3. Options were
    formatting floats with a fixed precision (a step of 0.0025 needs four
    places, a step of 500 none) or computing in Decimal (this): each tick
    is k × step, exactly, and its text is its value.

    Why a coarser step where the texts do not fit, and not a wider gutter
    or fewer digits: a narrow range near a long value (a `fired` at
    0.8984375 under 0.9 stepped by 0.0005, `0.8985`) ran past the phone's
    picture. The gutter is the strip's too (`plot_edges`): a chart and the
    strip under it start their time at one x on every chart of a page, so
    a gutter sized per chart breaks that, and still holds no `1500000000`
    on a phone. Fewer digits would put a number off its gridline (`0.8985`
    said `0.899`). The cost: a very narrow range gets coarse ticks (`899m`
    and `900m` around that `fired`, a step of 0.001), the exact value still
    in its dot's title and the readout.
    """

    def _forms(values: list[Decimal]) -> Iterator[list[str]]:
        """The ticks' texts in each form one axis may use, in the order they are
        tried: all whole, then all with one SI prefix (`0` stands as it is in
        any form: `-1k 0 1k`). Every text is exact.

        Why one form per axis: `899m` beside `0.9`, or `9000` beside `10k`,
        reads as two units on one axis. Whole first, so `0 0.5 1` is never
        `0 500m 1`. The cost: on a very narrow range the threshold's tick may
        read `900m`, its own label still `> 0.9`."""
        yield [_plain(v) for v in values]
        for power, prefix in _PREFIXES.items():
            yield [_plain(v.scaleb(-power)) + prefix if v else "0" for v in values]

    raw = Decimal(repr((high - low) / wanted))
    lo, hi = Decimal(repr(low)), Decimal(repr(high))
    most = max(abs(lo), abs(hi), raw).adjusted() + 2
    for power in range(raw.adjusted(), most + 1):
        for step in (m.scaleb(power) for m in _ROUND):
            if step < raw:
                continue
            first = (lo / step).to_integral_value(rounding=ROUND_CEILING)
            last = (hi / step).to_integral_value(rounding=ROUND_FLOOR)
            if last <= first:
                first = (lo / step).to_integral_value(rounding=ROUND_FLOOR)
                last = max((hi / step).to_integral_value(rounding=ROUND_CEILING), first + 1)
            values = [k * step for k in range(int(first), int(last) + 1)]
            for texts in _forms(values):
                if all(len(t) <= TICK_CHARACTERS for t in texts):
                    return list(zip(values, texts, strict=True))
    return []


TICK_CHARACTERS = 4
"""The longest y tick text, characters: the gutter's 40 units less the 3
before the plot, at the least scale (`LEAST_SCALE`), hold four of the
chart's 11 px monospace."""
_ROUND = (Decimal(1), Decimal(2), Decimal("2.5"), Decimal(5))
_PREFIXES = {18: "E", 15: "P", 12: "T", 9: "G", 6: "M", 3: "k", -3: "m", -6: "µ", -9: "n", -12: "p"}
"""The SI prefixes a y tick may end in, by the power of ten each stands for:
Grafana's and Prometheus' convention for a unitless axis (`1.5G`, `250m`)."""


def _plain(value: Decimal) -> str:
    """A decimal written whole: 2500, 0.95, never 2.5E+3."""
    return "0" if value == 0 else format(value.normalize(), "f")
