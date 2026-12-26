"""The marble diagram on an alert's page: why it opened (and why it resolved),
sample by sample, in the notation gregoreo/facts/docs/checks.md draws its diagrams in
(tests/marble.py runs those), and in the RxJS marble style: an input stream
of samples, the check as an operator, and the streams it makes.

- **value**: the series' samples on a line, by data time, each a marble
  labelled with its value: warm above the threshold, grey at or below it.
- **the operator**: the check in the words of a check file
  (`threshold 0.9 · debounce 3 · resolve_debounce 2`), the docs' `check:`
  row.
- **count**: the debounce window's samples (`.` without a window).
- **phase**: the series phase machine's phase after the sample, by its code in the
  docs' notation (OK, PEND, FIRE, RESOLV), the edge marked.
- **notify**: ● the alert went firing, ○ it went ok, ✗ a decision not sent
  (`ShardView.unsent`, whether delivery fails or not), `.` nothing.

The phase codes are the docs' notation, shared with gregoreo/facts/docs/checks.md, whose
diagrams run as tests; they are the one place a phase is not spelled as
the domain spells it (`SeriesPhase`'s values, docs/adr/0061). So every
diagram carries a legend that says each code it uses and its domain word
(`legend`), and every other word in it meant for a reader (the edge's
label, a column's tooltip) is the domain's. Options were the domain's
words in the rows too (a diagram that no longer reads as the docs', and
`resolving` four slots wide in a column of one) or codes left unexplained
(a second vocabulary a reader must guess).

One diagram per edge of the episode: its opening, and its resolving when a
sample closed it. Each shows the samples from where the wait before the
edge began (the last OK before an opening, the last FIRE before a
resolving) through the edge and a few after, at most MAX_COLUMNS, the
middle elided as one marble that says how many it skips; a gap past the
check's `max_gap` breaks the input line (`_stream`).

The rows are the check's own machine, not a picture of it (marble_fold.py).
The notify row is the audit's, not the fold's: the decision recorded at the
sample's time, if any. So a diagram can't show a notification that nobody
got, and the fold's first sample, whose own decision the fold can't see the
cause of, needs no rule of its own. The samples after the edge are drawn
only while the edge's version decided them, for the fold is that version's
(`diagrams`): past an edit of the check it would tell what did not happen.

Decisions link to their facts (`#d-LSN`, on the episode's page, or on the
neighbour episode's for a decision before or after it) and every marble
has a tooltip with its time, clock and LSN. Each diagram comes in two
layouts, the wide one (MAX_COLUMNS) and the phone's (PHONE_COLUMNS). The
replay (static/chart.js) only reveals what is written here, step by step
(`data-step`).
"""

import itertools
import math
from collections.abc import Collection, Mapping, Sequence
from typing import NamedTuple

from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.checks.phases import SeriesPhase
from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.chart import Point
from gregoreo.query.application.definitions import interpreted, why_not_interpreted
from gregoreo.query.application.evidence import CheckAnswer, Closed, EvidenceAnswer, Opened
from gregoreo.query.application.marble_fold import PHASES, Column, fold
from gregoreo.query.application.page_parts import alert_href, icon
from gregoreo.query.application.svg import (
    BACKGROUND,
    GREEN,
    MUTED,
    PANEL,
    PROBLEM,
    RED,
    TEXT,
    esc,
    px,
)

MAX_COLUMNS = 12
"""Value columns a wide diagram shows at most, the elided marble aside: the
edge, the wait before it and what followed, as the docs' diagrams draw a
behaviour (a dozen samples, not a series). Twelve show a debounce of up to
nine samples whole, its count rising to the edge; a longer wait is cut
after HEAD, its count on the elided marble."""
PHONE_COLUMNS = 5
"""Value columns a phone's layout shows at most: twelve columns of FONT drawn
into a phone's 343 px would be 8 px text. Options were one diagram that
scrolls sideways (the edge off screen, a gesture to find it) or a layout of
its own (this): the edge and what is next to it, its text 11 px."""
HEAD = 2
"""Columns kept from the start of the wait when the middle is elided."""
AFTER = 2
"""Columns after the edge: what the machine did next."""

WIDTH = 560
"""A diagram's least own width, drawn at its own size (shard.css): a phone's
layout is never wider, so on the phone's content width (343 px) its text
is FONT × 343 / WIDTH, 11 px."""
FONT = 18
PAGE_TEXT = 13
"""The page's text size, px (shard.css): a wide diagram's FONT is drawn at it."""
LABELS = 80
"""The row names' column."""
SLOT = 52
"""One column's width: a value's text, four or five characters at FONT."""

WORDS = {code: phase.value for phase, code in PHASES.items()}
"""Each phase code's domain word: `SeriesPhase`'s value (`PEND`: pending)."""

PHASE_LOOK = {
    "OK": (GREEN, GREEN, "○"),
    "PEND": (BACKGROUND, RED, "◔"),
    "FIRE": (RED, RED, "●"),
    "RESOLV": (BACKGROUND, GREEN, "◕"),
}
"""A phase's marble: fill, ring and glyph. On its way (PEND, RESOLV) is a ring
in the destination's colour, as the strips hatch it; the glyph says it
without colour."""

NOTIFY_COLOURS = {"●": RED, "○": GREEN, "✗": PROBLEM, ".": MUTED}


def spec_parts(definition: Check.Definition) -> list[str]:
    """The check in a check file's words, a part per setting: the docs'
    `check:` row (`threshold 0.9`, `debounce 3`, `resolve_debounce 2`,
    `max_gap 30000ms`)."""

    def _words(described: Check.DurationObject | Check.SamplesObject) -> str:
        # A duration in milliseconds, as recorded: `30000ms` is a check file's
        # words too, and exact (a unit chosen by divisibility would be one more
        # rule to get wrong).
        if "ms" in described:
            return f"{described['ms']}ms"
        return str(described["samples"])

    parts = [f"threshold {float(definition['threshold'])!r}"]
    parts += [
        f"{key} {_words(described)}"
        for key, described in (
            ("debounce", definition["debounce"]),
            ("resolve_debounce", definition["resolve_debounce"]),
        )
        if described is not None
    ]
    parts += [f"max_gap {gap}ms" for gap in [definition["max_gap"]] if gap]
    return parts


def window(columns: list[Column], edge: int, most: int) -> tuple[list[int], int]:
    """The columns a diagram shows: from the fold's first (where the wait before
    the edge began) through the edge and AFTER more, at most `most`, the
    middle cut after HEAD; and how many samples the cut skips (0: none)."""
    middle = list(range(edge + 1))
    after = list(range(edge + 1, min(edge + 1 + AFTER, len(columns))))
    cut = max(len(middle) + len(after) - most, 0)
    return middle[:HEAD] + middle[HEAD + cut :] + after, cut


class Decision(NamedTuple):
    """What one decision of a group says to its diagrams (`decisions_of`)."""

    at: int
    """The data time of the last sample folded when it was made."""
    mark: str
    """● it opened an alert, ○ it closed one, "." nothing to draw: a removal."""
    opening: int
    """Its alert's opening LSN: the page its fact is on."""
    changed: bool
    """Whether a config made it: the samples after `at` are another version's."""


def _decisions(opened: Opened, closed: Closed | None) -> dict[int, Decision]:
    """One alert's opening and closing, by LSN. A removal has no data time: the
    opening's stands in, the last one known to be the removed version's (cost:
    samples between the two are not drawn). A drop's closing is in wall time,
    which no sample has, so it is left out."""
    lsn = opened["lsn"]
    found = {lsn: Decision(opened["at"], "●", lsn, changed=opened["cause"] == "config")}
    if closed is not None and closed["at"] is None:
        found[closed["lsn"]] = Decision(opened["at"], ".", lsn, changed=True)
    elif closed is not None and closed["at"] is not None and closed["clock"] == "data":
        found[closed["lsn"]] = Decision(closed["at"], "○", lsn, changed=False)
    return found


def decisions_of(check_answer: CheckAnswer, group_key: str) -> dict[int, Decision]:
    """Each decision of one group of a check, by LSN (evidence.py's `check`
    answer): what a diagram shows of the alerts before and after its own. By
    LSN, not by data time: a config may open an alert at the time of the
    sample that closed the one before."""
    found: dict[int, Decision] = {}
    for e in check_answer["episodes"]:
        if e["group_key"] == group_key:
            found |= _decisions(e["opened"], e["closed"])
    return found


EXPECTED = {"open": "FIRE", "resolve": "OK"}
"""The phase a diagram's edge column must reach, as the audit recorded the
edge: else the diagram is not drawn (`diagrams`, which also takes RESOLV at an
opening that a config made)."""


def diagrams(
    evidence: EvidenceAnswer,
    points: Sequence[Point],
    known: Mapping[int, Decision],
    unsent: Collection[int],
) -> str:
    """The episode's marble diagrams, one per edge, each in a wide and a phone
    layout with its replay button; an empty state, with the reason, for an edge
    that can't be drawn (`_rule`, and the honesty guard below).
    `points`: the series' samples ([t, value]) from before the edge's wait
    (the chart's, read further back when its window starts inside the wait);
    `known`: the decisions of the episode's group (`decisions_of`), the
    episode's own added here; `unsent`: the LSNs of those not sent.

    The honesty guard: a fold that starts inside the wait (the samples given
    begin after it) puts the edge where the machine had not yet decided it,
    PEND where the audit says FIRING. Such a diagram would contradict the
    page's own facts, so it is not drawn, and the section says why. Options
    were drawing it anyway (a picture that disagrees with the audit) or
    seeding the fold from the facts (marble_fold.py: they hold the
    edges, not the count in between).

    One rule for what follows the edge: no sample is drawn that another version
    decided. A sample is another version's when it is later than the last one
    folded before a config changed the check (the audit has that time where the
    change left, opened or ended an alert), or when the fold notifies and the
    audit does not, or the other way round (a change while no alert was open
    leaves no time). Such a disagreement has two more causes: another series of
    the group, which keeps the alert on when the one drawn falls, and a damaged
    log, which `verify` tells and a page can't tell from an edit. Cost: a
    change that leaves neither, whose samples decide the same under both
    versions, is not seen. Options were no samples after the edge (what the
    machine did next is half of the explanation) or the new version's fold from
    there on (two rules in one diagram).
    """

    opened, closed = evidence["opened"], evidence["closed"]

    def _rule(decision: Opened | Closed) -> Check.Definition | str:
        """The definition a decision's diagram is drawn by, or why it can't be
        drawn. Never by another version's: it would tell a threshold that did
        not decide the edge. Never at another sample: the samples that decided
        may be past retention (the audit is kept, they are not), and in a group
        of several series the one drawn, the opening's (chart.py,
        `chart_series`), need not be the one that closed the alert."""
        entry = evidence["definitions"].get(decision["identity"])
        stored = None if entry is None else entry["definition"]
        if stored is not None and (why := why_not_interpreted(stored)) is not None:
            return why
        definition = interpreted(stored)
        if definition is None or not points:
            return "no threshold definition recorded, or no samples"
        first, own = opened["inputs"][:1], decision["inputs"][:1]
        if first and own and first[0]["labels"] != own[0]["labels"]:
            return "another series of the group decided it"
        if all(t != decision["at"] for t, _ in points):
            return "the series drawn has no retained sample at the time of the decision"
        return definition

    # The edge's values, its version's definition among them, and the layout's
    # are passed: the loops below rebind them per diagram.
    def _svg(
        ident: str,
        name: str,
        definition: Check.Definition,
        folded: list[Column],
        shown: list[int],
        cut: int,
        edge: int,
        after: str,
        *,
        phone: bool,
    ) -> str:
        """One diagram: the stream of `shown` columns of `folded` (an elided marble
        after the HEAD-th when `cut`), the operator, the three rows."""
        spec = spec_parts(definition)
        slots = len(shown) + (1 if cut else 0)
        operator = " · ".join(spec)
        # The wide one as wide as its columns, or its operator's text (16 + its
        # characters at 0.6 em, the page's monospace, + 8), drawn so FONT is the
        # page's 13 px: stretched to its container, it drew 26 to 30 px text. A
        # phone's at least WIDTH, stretched to 343 px: its text 11 px.
        stream_width = LABELS + slots * SLOT + 8
        text = math.ceil(24 + len(operator) * FONT * 0.6)
        width = max(stream_width, WIDTH) if phone else max(stream_width, text)
        size = "100%" if phone else px(width * PAGE_TEXT / FONT)
        x_of: dict[int, float] = {}
        slot = 0
        for k, i in enumerate(shown):
            slot += 1 if cut and k == HEAD else 0
            x_of[i] = LABELS + slot * SLOT + SLOT / 2
            slot += 1
        phone_attr = ' data-phone=""' if phone else ""
        parts = [
            f'<svg class="marbles" id="{ident}" data-edge="{name}"{phone_attr}'
            f' data-check="{esc(", ".join(spec))}" viewBox="0 0 {width} {HEIGHT}"'
            f' width="{size}" role="img" aria-labelledby="{ident}-title" font-size="{FONT}">',
            f'<title id="{ident}-title">{"opening" if name == "open" else "resolving"},'
            f" sample by sample: {esc(' · '.join(spec))}</title>",
            f'<rect width="{width}" height="{HEIGHT}" fill="{PANEL}"/>',
            f'<rect class="edge" x="{px(x_of[edge] - SLOT / 2)}" y="24" width="{SLOT}"'
            f' height="{HEIGHT - 24}" fill="{BACKGROUND}"/>',
        ]
        parts += [
            f'<text class="row" x="4" y="{ROWS_Y[row] + 6}" fill="{MUTED}">{row}</text>'
            for row in ("value", "count", "phase", "notify")
        ]
        parts += _stream(folded, shown, x_of, width, definition["max_gap"])
        parts.append(
            f'<rect class="operator" x="8" y="{ROWS_Y["box"]}" width="{width - 16}"'
            f' height="34" fill="{BACKGROUND}" stroke="{MUTED}"/>'
            f'<text x="16" y="{ROWS_Y["box"] + 23}" fill="{TEXT}">{esc(operator)}</text>'
            f'<text class="edge-label" x="{px(x_of[edge])}" y="{ROWS_Y["edge"] + 6}"'
            f' fill="{TEXT}" text-anchor="middle">{after}</text>'
        )
        for k, i in enumerate(shown):
            parts += _elided(cut, x_of[i] - SLOT, k) if cut and k == HEAD else []
            parts.append(_marks(folded[i], k, x_of[i]))
        parts.append("</svg>")
        return "".join(parts)

    def _stream(
        folded: list[Column],
        shown: list[int],
        x_of: dict[int, float],
        width: int,
        gap: int | None,
    ) -> list[str]:
        """The input stream's line, broken between two neighbouring samples further
        apart than the check's `max_gap` (`gap`): there the machine forgot its window
        (facts/domain/checks/series_phase_machine.py), and a line drawn through would say the
        samples ran on. Neighbours with an elided stretch between them are not
        a gap: the elided marble says what lies there."""
        breaks = [
            k
            for k, (i, j) in enumerate(itertools.pairwise(shown))
            if gap is not None and j == i + 1 and folded[j]["t"] - folded[i]["t"] > gap
        ]
        starts = [LABELS] + [x_of[shown[k + 1]] - SLOT * 0.35 for k in breaks]
        ends = [x_of[shown[k]] + SLOT * 0.35 for k in breaks] + [width - 8]
        y = ROWS_Y["stream"]
        return [
            f'<line class="stream" x1="{px(a)}" y1="{y}" x2="{px(b)}" y2="{y}" stroke="{MUTED}"/>'
            for a, b in zip(starts, ends, strict=True)
        ]

    def _elided(cut: int, x: float, step: int) -> list[str]:
        """The marble that stands for the `cut` samples the diagram skips: revealed
        with the column after it."""
        return [
            f'<g class="elided" data-elided="{cut}" data-step="{step}"><title>{cut} samples'
            " not shown</title>"
            f'<circle cx="{px(x)}" cy="{ROWS_Y["stream"]}" r="9" fill="{PANEL}" stroke="{MUTED}"/>'
            f'<text x="{px(x)}" y="{ROWS_Y["value"]}" fill="{MUTED}" text-anchor="middle">'
            f"…{cut}</text></g>"
        ]

    def _marks(column: Column, step: int, x: float) -> str:
        """One sample's column: its value marble, its count, its phase marble and its
        notification; a decision's links to its fact."""
        lsn = column["lsn"]
        fill = RED if column["above"] else MUTED
        # On the marble, four significant digits; the whole value is in its tooltip.
        shown = f"{float(column['value']):.4g}"
        tip = f"{iso_time(column['t'])} data · value {column['value']} · {WORDS[column['phase']]}"
        tip += f" · count {column['count']}" if column["count"] != "." else ""
        tip += f" · LSN {lsn} decision {column['notify']}" if lsn is not None else ""
        ring, edge_colour, glyph = PHASE_LOOK[column["phase"]]
        marks = (
            f'<text x="{px(x)}" y="{ROWS_Y["value"]}" fill="{TEXT}" text-anchor="middle">'
            f"{esc(shown)}</text>"
            f'<circle cx="{px(x)}" cy="{ROWS_Y["stream"]}" r="9" fill="{fill}"'
            f' stroke="{BACKGROUND}"/>'
            f'<text x="{px(x)}" y="{ROWS_Y["count"] + 6}" fill="{TEXT}" text-anchor="middle">'
            f"{esc(column['count'])}</text>"
            f'<circle cx="{px(x)}" cy="{ROWS_Y["phase"]}" r="11" fill="{ring}"'
            f' stroke="{edge_colour}" stroke-width="2"/>'
            f'<text x="{px(x)}" y="{ROWS_Y["notify"] + 6}"'
            f' fill="{NOTIFY_COLOURS[column["notify"]]}"'
            f' text-anchor="middle">{esc(column["notify"])}</text>'
        )
        # A decision links to its fact: on this page, or on its neighbour
        # episode's, where that fact is (`decisions_of`).
        linked = (
            f'<a href="{esc(column["href"])}#d-{lsn}">{marks}</a>' if lsn is not None else marks
        )
        data = "".join(
            f' data-{key}="{esc(column[key])}"'
            for key in ("t", "value", "count", "phase", "notify")
        )
        lsn_attr = f' data-lsn="{lsn}"' if lsn is not None else ""
        return (
            f'<g class="col" data-step="{step}"{data}{lsn_attr}><title>{esc(tip)}</title>'
            f'{linked}<text class="glyph" x="{px(x)}" y="{ROWS_Y["phase"] + 6}" fill="{TEXT}"'
            f' text-anchor="middle">{glyph}</text></g>'
        )

    group = (evidence["check"], evidence["group_key"])
    own = _decisions(opened, closed)
    # The episode's own last: at one data time its decision is the one drawn.
    told: dict[int, tuple[int | None, str, str | None]] = {
        d.at: (lsn, d.mark, alert_href(*group, d.opening))
        for lsn, d in [*known.items(), *own.items()]
        if d.mark != "."
    }
    # Where a config changed the check, by LSN: a change that left the alert on
    # is a transition among its facts, and no decision of its own.
    changes = sorted(
        {(lsn, d.at) for lsn, d in [*known.items(), *own.items()] if d.changed}
        | {
            (row["lsn"], row["at"])
            for row in evidence["facts"]
            if row["kind"] == "transition" and row["cause"] == "config" and row["at"] is not None
        }
    )
    edges: list[tuple[str, Opened | Closed, int, SeriesPhase, str]] = [
        ("open", opened, opened["at"], SeriesPhase.OK, "firing")
    ]
    if closed is not None and closed["clock"] == "data" and closed["at"] is not None:
        edges.append(("resolve", closed, closed["at"], SeriesPhase.FIRING, "ok"))
    rules = [_rule(decision) for _, decision, *_ in edges]
    # A reason that holds for every edge is said once, for the section.
    if isinstance(rules[0], str) and all(rule == rules[0] for rule in rules):
        return f'<p class="none" data-empty="">no diagram: {esc(rules[0])}</p>'
    # An empty state per edge not drawn, then a column per diagram drawn: side
    # by side where the screen holds both (shard.css, `.columns`).
    out: list[str] = []
    drawn: list[str] = []
    for (name, decision, at, phase, after), rule in zip(edges, rules, strict=True):
        said = "opening" if name == "open" else "resolving"
        if isinstance(rule, str):
            out.append(f'<p class="none" data-empty="">no {said} diagram: {esc(rule)}</p>')
            continue
        last = next((t for lsn, t in changes if lsn > decision["lsn"]), math.inf)
        columns: list[Column] = []
        for column in fold(rule, points, at, phase):
            lsn, mark, href = told.get(column["t"], (None, ".", None))
            if column["t"] > at and (column["t"] > last or column["notify"] != mark):
                break
            column["lsn"], column["href"] = lsn, href
            column["notify"] = "✗" if lsn in unsent else mark
            columns.append(column)
        edge = [c["t"] for c in columns].index(at)
        # The phase alone: the edge's own sample is in the points (`_rule`), no
        # column up to it is left out above, and a fold that reaches the
        # edge's phase there decided what the audit has, sent or not. A fold started inside
        # the wait reaches it later, or not at all; so does one of a series that
        # was not firing when a config opened the alert for another (such an
        # opening names no series).
        # A config opens an alert for a series that is on by its version, and one
        # that waits to resolve is on too: RESOLVING is then the audit's phase.
        reached = columns[edge]["phase"]
        resolving = decision["cause"] == "config" and reached == "RESOLV"
        if reached != EXPECTED[name] and not resolving:
            out.append(
                f'<p class="none" data-empty="">no {said} diagram: the samples folded do not'
                " reach it (they may start after its wait began, or another series of the"
                " group may have decided it)</p>"
            )
            continue
        figures: list[str] = []
        for phone, most in ((False, MAX_COLUMNS), (True, PHONE_COLUMNS)):
            ident = f"marbles-{name}" + ("-phone" if phone else "")
            shown, cut = window(columns, edge, most)
            figures.append(
                f'<figure class="marble {"narrow" if phone else "wide"}"><figcaption>'
                f'<span>{said}</span><button type="button" data-replay=""'
                f' aria-controls="{ident}">{icon("play")}replay</button></figcaption>'
                f"{_svg(ident, name, rule, columns, shown, cut, edge, after, phone=phone)}"
                f"{legend([columns[i]['phase'] for i in shown])}</figure>"
            )
        drawn.append(f'<div class="column">{"".join(figures)}</div>')
    if drawn:
        out.append(f'<div class="columns">{"".join(drawn)}</div>')
    return "".join(out)


def legend(codes: list[str]) -> str:
    """The diagram's legend: each phase code its columns use, in the machine's
    order, with its domain word (`PEND pending`)."""
    used = [code for code in PHASES.values() if code in codes]
    entries = "".join(
        f'<li data-code="{code}"><code>{code}</code> {WORDS[code]}</li>' for code in used
    )
    return f'<ul class="legend" data-legend="" aria-label="phase codes">{entries}</ul>'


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
