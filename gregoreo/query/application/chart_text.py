"""Where a chart's texts go: each text's box, and the rule that none stands
over another or past the picture's edge, at every width the chart is shown
at. Split from svg.py by responsibility, as it neared the modules' size
limit: the chart draws, this places its words.
"""

from collections.abc import Callable, Sequence

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.svg_parts import MUTED, esc, share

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


def beside(
    at: float, dx: float, text: str, y: float, placed: list[Box], width: int
) -> tuple[float, str] | None:
    """The offset (px) and the anchor of `text` beside its mark at `at`: `dx` to the
    right of it, else ending as far to its left (near the right edge, or where the
    right side is taken), else None: it is left out, and its mark's title keeps the
    words. Its box joins `placed`."""
    for offset, anchor in ((dx, "start"), (-dx, "end")):
        box = text_box(at, offset, anchor, text, y)
        if stands_clear(box, placed, width):
            placed.append(box)
            return offset, anchor
    return None


def axis_ticks(
    events: Sequence[int],
    start: int,
    end: int,
    x: Callable[[int], float],
    y: float,
    width: int,
) -> tuple[str, list[Box]]:
    """The time axis of a chart `width` wide over [start, end), its labels'
    baseline at `y`, `x` placing a data time on it: a tick at its start, at
    each event (a decision's dot) and at its end, as `g.x-tick` groups,
    and their labels' boxes, for the chart's other texts to keep clear of.

    A tick stands for its times (`data-times`, ms, ascending) and says them
    whole in its title (ISO). Its label says one of them, at that time's
    place: the earliest decision it holds, else the start, else the end.
    The last label ends in "data", the clock the axis runs on. A label
    holds its date where the day of the time it says is not the one before
    it's, so the first always does: the date said once a day, not on every
    tick, whose labels it would make three times as wide.

    Why a decision outranks the window's ends: the decisions are what the
    axis is for, and the chart's edges already bound its start and end. A
    merged tick that said the start hid `fired`, the alert's own time, 3 s
    after a chart's start, at every width, and on a phone both of its
    decisions. The cost: an end merged with a decision is said only in its
    tick's title.

    Why ticks that collide merge: a decision's tick sits under its dot, and
    a flap puts dots a second apart, whose labels would overprint each other
    at any width. Options were dropping the later label (the time it stands
    for said nowhere on the axis), staggering labels on two lines (a phone's
    chart has no height to spare, and a third collision needs a third
    line), or merging (this): a merged tick says one time and lists every
    time in its title, so no time is lost, only shown in a
    tooltip. Adjacent labels are enough to compare: each label holds the
    place of the time it says, and those are in time order, so of two
    labels that cross, at least one crosses the label between them.
    Merging may change which label holds a date, so the labels are worked
    out again after each merge.
    On a phone, a start and an end on two days with no event between are
    one tick, the start's, the end said only in its title.
    """

    # `groups` is passed: the loop below rebinds it.
    def _labels(groups: list[list[int]]) -> list[tuple[float, str, str, str, int]]:
        """Each tick's label: where it stands, its anchor, its words, the room it
        takes, and the time it says. It stands at that time. The start's is
        anchored at its start and the end's at its end; a decision's is centred
        on it, else, near an edge, starts or ends at it, whichever keeps it
        inside the picture.

        The room is the label's widest form in any zone: static/zone.js says
        each label again in the reader's zone, by the same rule, and a label
        gains a date where that zone's day changes though UTC's does not
        (23:30 UTC is the next day in Warsaw). So the room holds a date where
        some zone's midnight (`_ZONES`) falls between this label's time and
        the one before it. Options were placing the labels in the browser
        (the script would merge ticks itself, a second copy of this rule in
        another language) or reserving the room here (this). The cost: ticks
        merge a little more often, every time still in its tooltip."""
        labels, day, before = [], None, None
        for i, times in enumerate(groups):
            decisions = [t for t in times if t in event_times]
            shown = min(decisions) if decisions else start if start in times else end
            iso = iso_time(shown)
            dated = f"{iso[:10]} {iso[11:19]}"
            said = iso[11:19] if iso[:10] == day else dated
            some_zone = before is None or any(
                (before + o) // _DAY != (shown + o) // _DAY for o in _ZONES
            )
            room = dated if some_zone else said
            last = " data" if i == len(groups) - 1 else ""
            said, room = said + last, room + last
            day, before = iso[:10], shown
            anchors = ("start",) if shown == start else ("end",) if shown == end else _ANCHORS
            anchor = next(
                (a for a in anchors if stands_clear(text_box(x(shown), 0, a, room, y), [], width)),
                anchors[-1],
            )
            labels.append((x(shown), anchor, said, room, shown))
        return labels

    event_times = set(events)
    groups = [[t] for t in sorted({start, end, *events})]
    while True:
        labels = _labels(groups)
        boxes = [text_box(at, 0, anchor, room, y) for at, anchor, _, room, _ in labels]
        crossing = (
            i for i in range(1, len(boxes)) if not stands_clear(boxes[i], [boxes[i - 1]], width)
        )
        i = next(crossing, None)
        if i is None:
            break
        groups[i - 1 : i + 1] = [groups[i - 1] + groups[i]]
    drawn = "".join(
        f'<g class="x-tick" data-times="{" ".join(str(t) for t in times)}" data-said="{shown}">'
        f"<title>data time, the samples' own clock: {', '.join(iso_time(t) for t in times)}</title>"
        f'<text x="{share(at, width)}" y="{y}" fill="{MUTED}" text-anchor="{anchor}">'
        f"{esc(label)}</text></g>"
        for times, (at, anchor, label, _, shown) in zip(groups, labels, strict=True)
    )
    return drawn, boxes


_DAY = 86_400_000
_ZONES = range(-12 * 3_600_000, 14 * 3_600_000 + 1, 15 * 60_000)
"""Every offset a zone has from UTC, ms: −12:00 to +14:00, by quarter hours
(a superset of the real ones, such as +05:45 and +12:45)."""


_ANCHORS = ("middle", "start", "end")
"""A decision's label: centred on its time where it fits, else beginning
there (near the left edge), else ending there (near the right)."""
