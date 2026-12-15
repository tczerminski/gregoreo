"""Where a chart's texts go: each text's box, and the rule that none stands
over another or past the picture's edge, at every width the chart is shown
at. Split from svg.py by responsibility, as it neared the modules' size
limit: the chart draws, this places its words.
"""

from collections.abc import Sequence

LEAST_SCALE = 672 / 800
"""The least a picture is stretched, its width shown over its own: a wide one's
800 units on a 720 px screen less its 24 px gutters (shard.css), and a
phone's 343 on a 320 px screen less its 16 px ones (288 / 343, about the
same). A strip's event icons' nudges and a chart's texts' places are
worked out at this scale and at MOST_SCALE, so they hold at every width
between."""
MOST_SCALE = 2400 / 800
"""The most a picture is stretched: a wide one's 800 units at the page's cap,
2400 px. A phone's is shown up to about twice its width (to a 720 px
screen), well inside it."""
WORD_ADVANCE = 7.2
"""One character of the chart's 11 px monospace, px, rounded up (an advance
of 0.65 em; Menlo's is 0.6): how wide a chart's text is drawn at most."""
ASCENT = 0.8 * 11
DESCENT = 0.2 * 11
"""How far a line of the chart's 11 px text reaches above and below its
baseline, px: a box one em tall, as a monospace face's glyphs fill it."""
APART = 0.1
"""The least room between two texts, and between a text and the picture's
edge, px: more than the rounding of a coordinate written as a share (2.4
hundredths of a px at 2400 px) plus one written to a tenth of a px."""

Box = tuple[float, float, float, float, float]
"""A text's box on a chart: its left edge as a place on the layout (units, it
moves with the picture's width) plus an offset (px, it does not), its
width, its top and its bottom (px)."""


def text_box(at: float, dx: float, anchor: str, text: str, y: float) -> Box:
    """The box of `text` written at `at` (layout units) and `dx` (px), anchored
    by `anchor` (`text-anchor`), its baseline at `y`."""
    width = len(text) * WORD_ADVANCE
    shift = {"start": 0.0, "middle": width / 2, "end": width}[anchor]
    return at, dx - shift, width, y - ASCENT, y + DESCENT


def stands_clear(box: Box, placed: Sequence[Box], width: int) -> bool:
    """Whether `box` stands inside its chart's width, `width` units, and apart
    from every box in `placed`, at every width the chart is shown at. Its
    height needs no check: every text's baseline is inside the plot or on
    the axis' line, with room above for its ascent.

    Why two scales are enough: a text's edges move with the picture's scale
    as a share plus a px offset, a straight line in the scale; so does the
    distance between two edges. A distance that is positive at LEAST_SCALE
    and at MOST_SCALE is positive at every scale between. Two boxes are
    apart when one stands left of the other at both ends (a pair may swap
    sides as the scale grows, and would cross between), or when they are
    apart in height, which no scale changes."""
    at, dx, w, top, bottom = box
    scales = (LEAST_SCALE, MOST_SCALE)
    if any(at * s + dx < APART or at * s + dx + w > width * s - APART for s in scales):
        return False
    for o_at, o_dx, o_w, o_top, o_bottom in placed:
        if bottom + APART <= o_top or o_bottom + APART <= top:
            continue
        left_of = all(at * s + dx + w + APART <= o_at * s + o_dx for s in scales)
        right_of = all(o_at * s + o_dx + o_w + APART <= at * s + dx for s in scales)
        if not (left_of or right_of):
            return False
    return True
