"""The marble diagram on an alert's page: why it opened (and why it resolved),
sample by sample, in the notation docs/checks.md draws its diagrams in
(tests/marble.py runs those), and in the RxJS marble style: an input stream
of samples, the check as an operator, and the streams it makes.

- **value**: the series' samples on a line, by data time, each a marble
  labelled with its value: warm above the threshold, grey at or below it.
- **the operator**: the check in the words of a check file
  (`threshold 0.9 · debounce 3 · resolve_debounce 2`), the docs' `check:`
  row.
- **count**: the debounce window's samples (`.` without a window).
- **phase**: the automaton's phase after the sample (OK, PEND, FIRE,
  RESOLV), the edge marked.
- **notify**: ● the alert went FIRING, ○ it went OK, ✗ a decision not sent
  (it waits behind a failing delivery), `.` nothing.

One diagram per edge of the episode: its opening, and its resolving when a
sample closed it. Each shows the samples from where the wait before the
edge began (the last OK before an opening, the last FIRE before a
resolving) through the edge and a few after, at most MAX_COLUMNS, the
middle elided as one marble that says how many it skips.

The rows are the check's own machine, not a picture of it: `fold` runs the
check's `evaluate` (domain/checks/threshold.py), built from the recorded
definition, over the chart's samples, exactly as the check folded them
(a NaN is no sample: SeriesCheck.apply drops it). A test holds them equal
to the docs' marble engine over the series' every sample. The fold starts
where the machine's state is known without its history: at the last
sample at or below the threshold before an opening (between two episodes
the phase is OK or PENDING, and such a sample leaves it OK: no window, its
own time the last seen), or at the last one above it before a resolving
(inside an episode the phase is FIRING or RESOLVING, and such a sample
leaves it FIRING). That first sample's own notification is the one
decision the fold can't see the cause of; it is the decision recorded at
its time, if any (above: ● an opening; at or below: ○ a resolving).
Options were a replay from the series' first sample (a read of its whole
history for every page) or seeding the fold from the facts (they record
the edges, not the window's count in between).

Decisions link to their facts (`#d-LSN` on the page) and every marble has a
tooltip with its time, clock and LSN. The replay (static/chart.js) only
reveals what is written here, step by step (`data-step`).
"""

import bisect
import math
from collections.abc import Mapping

from gregoreo.application.facts import Json
from gregoreo.application.page_parts import icon
from gregoreo.application.status_json import iso_time
from gregoreo.application.svg import BACKGROUND, GREEN, MUTED, ORANGE, PANEL, RED, TEXT, _n, esc
from gregoreo.domain.checks.base import CheckState
from gregoreo.domain.checks.debounce import Duration, Samples
from gregoreo.domain.checks.threshold import ThresholdCheck, ThresholdPhase, ThresholdState
from gregoreo.domain.series import Sample

MAX_COLUMNS = 5
"""Value columns a diagram shows at most, the elided marble aside: the edge, the
wait before it and what followed, as the docs' diagrams draw a behaviour
(a handful of samples, not a series). Five fit the phone's width at 11 px
with room to spare (WIDTH, FONT); a longer wait is cut after HEAD, its
count on the elided marble."""
HEAD = 2
"""Columns kept from the start of the wait when the middle is elided."""
AFTER = 2
"""Columns after the edge: what the machine did next."""

WIDTH = 560
"""The diagram's own width. Shown at most at 480 px (shard.css) and at the
phone's content width (343 px) at least: FONT × 343 / WIDTH is 11 px."""
FONT = 18
LABELS = 80
"""The row names' column."""
SLOT = 52
"""One column's width: a value's text, four or five characters at FONT."""

PHASES = {
    ThresholdPhase.OK: "OK",
    ThresholdPhase.PENDING: "PEND",
    ThresholdPhase.FIRING: "FIRE",
    ThresholdPhase.RESOLVING: "RESOLV",
}
"""Each phase in the docs' words (tests/marble.py)."""

PHASE_LOOK = {
    "OK": (GREEN, GREEN, "○"),
    "PEND": (BACKGROUND, RED, "◔"),
    "FIRE": (RED, RED, "●"),
    "RESOLV": (BACKGROUND, GREEN, "◕"),
}
"""A phase's marble: fill, ring and glyph. On its way (PEND, RESOLV) is a ring
in the destination's colour, as the strips hatch it; the glyph says it
without colour."""

NOTIFY_COLOURS = {"●": RED, "○": GREEN, "✗": ORANGE, ".": MUTED}

_DEBOUNCES = {"samples": Samples, "ms": Duration}


def machine(definition: dict | None) -> ThresholdCheck | None:
    """The check a recorded threshold definition describes, None for anything
    else (no definition, another type)."""
    if definition is None or definition.get("type") != "threshold":
        return None
    return ThresholdCheck(
        str(definition["name"]),
        definition["matcher"],
        float(definition["threshold"]),
        _debounce(definition.get("debounce")),
        _debounce(definition.get("resolve_debounce")),
        definition.get("max_gap"),
    )


def _debounce(described: dict | None):
    if described is None:
        return None
    [(key, value)] = described.items()
    return _DEBOUNCES[key](value)


def _words(described: dict) -> str:
    [(key, value)] = described.items()
    # A duration in milliseconds, as recorded: `30000ms` is a check file's
    # words too, and exact (a unit chosen by divisibility would be one more
    # rule to get wrong).
    return str(value) if key == "samples" else f"{value}ms"


def spec_parts(definition: dict) -> list[str]:
    """The check in a check file's words, a part per setting: the docs'
    `check:` row (`threshold 0.9`, `debounce 3`, `resolve_debounce 2`,
    `max_gap 30000ms`)."""
    parts = [f"threshold {float(definition['threshold'])!r}"]
    parts += [
        f"{key} {_words(definition[key])}"
        for key in ("debounce", "resolve_debounce")
        if definition.get(key) is not None
    ]
    parts += [f"max_gap {gap}ms" for gap in [definition.get("max_gap")] if gap]
    return parts


def _value(raw: object) -> float:
    """A chart point's value as a float: a number, or "NaN", "+Inf", "-Inf"."""
    return float(raw)  # type: ignore[arg-type]


def _column(check: ThresholdCheck, before, state, t: int, raw: object) -> Json:
    """One sample's column: the state after it and what it notified."""
    value = _value(raw)
    was, now = before.state is CheckState.FIRING, state.state is CheckState.FIRING
    return {
        "t": t,
        "value": raw if isinstance(raw, str) else repr(value),
        "above": value > check.threshold,
        "count": str(state.count) if state.count else ".",
        "phase": PHASES[state.phase],
        "notify": "●" if now and not was else "○" if was and not now else ".",
    }


def fold(check: ThresholdCheck, points: list, first: int, phase: ThresholdPhase) -> list[Json]:
    """The check folded over `points[first:]` (the chart's [t, value]), from a
    state in `phase` with no window: a column per sample, as
    `SeriesCheck.apply` and the docs' engine make them."""
    state = ThresholdState(phase)
    out = []
    for t, raw in points[first:]:
        value = _value(raw)
        before = state
        if not math.isnan(value):
            state = check.evaluate(state, Sample(t, value))
        out.append(_column(check, before, state, t, raw))
    return out


def _start(check: ThresholdCheck, points: list, at: int, above: bool) -> int:
    """The index of the last sample before data time `at` with a finite value on
    the `above` side of the threshold: where the fold's state is known (the
    module docstring). 0 when there is none: the chart's first sample, in
    the phase the series had when its data began (OK)."""
    found = [
        i
        for i, (t, raw) in enumerate(points)
        if t < at and not math.isnan(_value(raw)) and (_value(raw) > check.threshold) == above
    ]
    return found[-1] if found else 0


def window(columns: list[Json], edge: int) -> tuple[list[int], int]:
    """The columns a diagram shows: from the fold's first (where the wait before
    the edge began) through the edge and AFTER more, at most MAX_COLUMNS, the
    middle cut after HEAD; and how many samples the cut skips (0: none)."""
    middle = list(range(edge + 1))
    after = list(range(edge + 1, min(edge + 1 + AFTER, len(columns))))
    cut = max(len(middle) + len(after) - MAX_COLUMNS, 0)
    return middle[:HEAD] + middle[HEAD + cut :] + after, cut


def decisions_of(check_answer: Json, group_key: str) -> dict[int, int]:
    """Each decision of one group of a check, by the data time of the sample
    that decided it: its LSN (evidence.py's `check` answer). What a diagram
    links a decision of the episode before or after to."""
    found = {}
    for e in check_answer["episodes"]:
        ends = [e["opened"], e["closed"]] if e["group_key"] == group_key else []
        found |= {end["at"]: end["lsn"] for end in ends if end and end["clock"] == "data"}
    return found


def diagrams(evidence: Json, chart: Json, page: str, known: Mapping[int, int]) -> str:
    """The episode's marble diagrams, one per edge, each with its replay button;
    an empty state when the check is not a threshold check whose definition
    is recorded, or the chart has no samples. `known`: the decisions of the
    episode's group (`decisions_of`), the episode's own added here."""
    opened, closed = evidence["opened"], evidence["closed"]
    definition = evidence["definitions"].get(opened["identity"], {}).get("definition")
    check = machine(definition)
    points = chart["points"]
    if check is None or not points:
        return (
            '<p class="none" data-empty="">no diagram: no threshold definition recorded,'
            " or no samples</p>"
        )
    decisions = dict(known) | {
        sample["timestamp"]: row["lsn"]
        for row in evidence["facts"]
        if row["kind"] == "transition"
        for sample in row["inputs"][:1]
    }
    owed = set((evidence["blocked_by"] or {}).get("decisions", ()))
    edges = [("open", opened["at"], False, ThresholdPhase.OK, "FIRING")]
    if closed is not None and closed["clock"] == "data":
        edges.append(("resolve", closed["at"], True, ThresholdPhase.FIRING, "OK"))
    spec = spec_parts(definition)  # type: ignore[arg-type]
    out = []
    for name, at, side, phase, after in edges:
        columns = fold(check, points, _start(check, points, at, side), phase)
        # The first sample's own decision (the module docstring).
        first = columns[0]
        first["notify"] = ("●" if first["above"] else "○") if first["t"] in decisions else "."
        for column in columns:
            lsn = decisions.get(column["t"]) if column["notify"] != "." else None
            column["lsn"] = lsn
            column["notify"] = "✗" if lsn in owed else column["notify"]
        edge = min(bisect.bisect_left([c["t"] for c in columns], at), len(columns) - 1)
        shown, cut = window(columns, edge)
        ident = f"marbles-{name}"
        said = "opening" if name == "open" else "resolving"
        out.append(
            f'<figure class="marble"><figcaption><span>{said}</span>'
            f'<button type="button" data-replay="" aria-controls="{ident}">'
            f"{icon('play')}replay</button></figcaption>"
            f"{_svg(ident, name, columns, shown, cut, edge, after, spec, page)}</figure>"
        )
    return "".join(out)


ROWS_Y = {
    "value": 44,
    "stream": 64,
    "box": 88,
    "count": 150,
    "phase": 184,
    "edge": 216,
    "notify": 244,
}
HEIGHT = 258


def _svg(ident, name, folded, shown, cut, edge, after, spec, page) -> str:
    """One diagram: the stream of `shown` columns of `folded` (an elided marble
    after the HEAD-th when `cut`), the operator, the three rows."""
    slots = len(shown) + (1 if cut else 0)
    width = LABELS + slots * SLOT + 8
    x_of = {}
    slot = 0
    for k, i in enumerate(shown):
        slot += 1 if cut and k == HEAD else 0
        x_of[i] = LABELS + slot * SLOT + SLOT / 2
        slot += 1
    parts = [
        f'<svg class="marbles" id="{ident}" data-edge="{name}" data-check="{esc(", ".join(spec))}"'
        f' viewBox="0 0 {max(width, WIDTH)} {HEIGHT}" width="100%" role="img"'
        f' aria-labelledby="{ident}-title" font-size="{FONT}">',
        f'<title id="{ident}-title">{"opening" if name == "open" else "resolving"},'
        f" sample by sample: {esc(' · '.join(spec))}</title>",
        f'<rect width="{max(width, WIDTH)}" height="{HEIGHT}" fill="{PANEL}"/>',
        f'<rect class="edge" x="{_n(x_of[edge] - SLOT / 2)}" y="24" width="{SLOT}"'
        f' height="{HEIGHT - 24}" fill="{BACKGROUND}"/>',
    ]
    for row in ("value", "count", "phase", "notify"):
        parts.append(f'<text class="row" x="4" y="{ROWS_Y[row] + 6}" fill="{MUTED}">{row}</text>')
    parts.append(
        f'<line x1="{LABELS}" y1="{ROWS_Y["stream"]}" x2="{max(width, WIDTH) - 8}"'
        f' y2="{ROWS_Y["stream"]}" stroke="{MUTED}"/>'
        f'<rect class="operator" x="8" y="{ROWS_Y["box"]}" width="{max(width, WIDTH) - 16}"'
        f' height="34" fill="{BACKGROUND}" stroke="{MUTED}"/>'
        f'<text x="16" y="{ROWS_Y["box"] + 23}" fill="{TEXT}">{esc(" · ".join(spec))}</text>'
        f'<text class="edge-label" x="{_n(x_of[edge])}" y="{ROWS_Y["edge"] + 6}"'
        f' fill="{TEXT}" text-anchor="middle">{after}</text>'
    )
    for k, i in enumerate(shown):
        parts += _elided(cut, x_of[i] - SLOT, k) if cut and k == HEAD else []
        parts.append(_marks(folded[i], k, x_of[i], page))
    parts.append("</svg>")
    return "".join(parts)


def _elided(cut: int, x: float, step: int) -> list[str]:
    """The marble that stands for the `cut` samples the diagram skips: revealed
    with the column after it."""
    return [
        f'<g class="elided" data-elided="{cut}" data-step="{step}"><title>{cut} samples'
        " not shown</title>"
        f'<circle cx="{_n(x)}" cy="{ROWS_Y["stream"]}" r="9" fill="{PANEL}" stroke="{MUTED}"/>'
        f'<text x="{_n(x)}" y="{ROWS_Y["value"]}" fill="{MUTED}" text-anchor="middle">'
        f"…{cut}</text></g>"
    ]


def _marks(column: Json, step: int, x: float, page: str) -> str:
    """One sample's column: its value marble, its count, its phase marble and its
    notification; a decision's links to its fact."""
    lsn = column["lsn"]
    fill = RED if column["above"] else MUTED
    # On the marble, four significant digits; the whole value is in its tooltip.
    shown = f"{_value(column['value']):.4g}"
    tip = f"{iso_time(column['t'])} data · value {column['value']} · {column['phase']}"
    tip += f" · count {column['count']}" if column["count"] != "." else ""
    tip += f" · LSN {lsn} decision {column['notify']}" if lsn is not None else ""
    ring, edge_colour, glyph = PHASE_LOOK[column["phase"]]
    marks = (
        f'<text x="{_n(x)}" y="{ROWS_Y["value"]}" fill="{TEXT}" text-anchor="middle">'
        f"{esc(shown)}</text>"
        f'<circle cx="{_n(x)}" cy="{ROWS_Y["stream"]}" r="9" fill="{fill}" stroke="{BACKGROUND}"/>'
        f'<text x="{_n(x)}" y="{ROWS_Y["count"] + 6}" fill="{TEXT}" text-anchor="middle">'
        f"{esc(column['count'])}</text>"
        f'<circle cx="{_n(x)}" cy="{ROWS_Y["phase"]}" r="11" fill="{ring}" stroke="{edge_colour}"'
        ' stroke-width="2"/>'
        f'<text x="{_n(x)}" y="{ROWS_Y["notify"] + 6}" fill="{NOTIFY_COLOURS[column["notify"]]}"'
        f' text-anchor="middle">{esc(column["notify"])}</text>'
    )
    linked = f'<a href="{esc(page)}#d-{lsn}">{marks}</a>' if lsn is not None else marks
    data = "".join(
        f' data-{key}="{esc(column[key])}"' for key in ("t", "value", "count", "phase", "notify")
    )
    lsn_attr = f' data-lsn="{lsn}"' if lsn is not None else ""
    return (
        f'<g class="col" data-step="{step}"{data}{lsn_attr}><title>{esc(tip)}</title>'
        f'{linked}<text class="glyph" x="{_n(x)}" y="{ROWS_Y["phase"] + 6}" fill="{TEXT}"'
        f' text-anchor="middle">{glyph}</text></g>'
    )
