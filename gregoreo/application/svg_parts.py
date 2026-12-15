"""The parts the page's pictures are drawn with: the palette, the one escape,
coordinates at the page's size, hatches and state segments. The chart
(svg.py) and the strips (strips.py, row_strips.py, marbles.py) are built
from them. Split from svg.py by responsibility, as it reached the modules'
size limit: the parts here, the chart and its decimation there.

Pure functions, strings in and out: every value written is escaped (`esc`),
labels and titles included, so a label like `<script>` is text wherever it
lands. Nothing here reads a clock or a file; the evidence and the chart
answer (evidence.py, chart.py) are the only inputs of the pictures.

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
the chart (svg.py, `chart_svg`), an event icon on the strip (strips.py,
`episode_strip`; docs/gotchas.md).

A hatch keeps its angle. A pattern on the stretched plot stretches too: its
45° stripes lean flat and spread at 3x. So whatever is filled with a hatch
(a PENDING or RESOLVING segment, a version band whose definition was not
recorded, a chart's no-samples band) is drawn in the outer SVG, its x and
width shares of the picture's, and its pattern's tile in user space: the
page's pixels.
"""

import html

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
    patterns = [hatch(f"hatch-{state}", STATE_COLOURS[state]) for state in sorted(HATCHED)] + [
        hatch("hatch-unknown", MUTED)
    ]
    return f"<defs>{''.join(patterns)}</defs>"


def hatch(name: str, colour: str) -> str:
    """A pattern of 45° stripes, `colour` on the background, its tile in the
    page's pixels (module docstring, "A hatch keeps its angle")."""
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
    at the page's size"). `role="none"`: a container, not an image of its
    own. Unnamed, it read as an image wrapping the strip's segments, whose
    own names an image's presentational children may lose."""
    return (
        f'<svg viewBox="0 0 {width} {height}" preserveAspectRatio="none"'
        f' width="100%" height="100%" role="none">{body}</svg>'
    )
