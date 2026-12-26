"""The time strips: an episode's lanes under its chart, and a check's history
spans.

**An episode's strip** shares the chart's axis, data time over the chart's
[start, end), in three lanes:

- version: one band per identity (name@version) the episode was held
  under, in neutral hues (svg.NEUTRAL_HUES), never a state colour; a
  marker at each change of version, labelled old→new where there is room
  for it (chart_text.py, `beside`); a definition not recorded is hatched
  and says so;
- state: what the decisions made it (ok, firing, and pending and
  resolving once facts of them exist), quarantined where a quarantine
  held it; nothing after a removal closed it: nothing evaluates it;
- events: the decisions (with their inputs), the check's definitions and
  its removal, the deliveries (with how
  often each went out), delivery failed and restored, quarantines, and
  scraping leader changes (muted: context, not cause).

A fact without data time has a place on this axis: placing.py.

States come from the transitions' `to`, not from a list of states known
here: a fact of PENDING or RESOLVING (a later branch) draws its segment
with no change to this module, in its hatched colour. The first segment
is the opening transition's `from`.

**A check's history**, by LSN, is `history_spans`: the states a row
strip draws (row_strips.py). By LSN, not by time: it holds definitions and
quarantines (wall time) beside decisions (data time), and the LSN orders
them all truly. Options were a time axis (two clocks on one axis, or a
guess between them) or the LSN (this); every mark's title has its times.

Every segment and marker has a `<title>` with its LSN and its clock.
"""

import itertools
from collections.abc import Iterator, Mapping
from dataclasses import dataclass

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.chart_text import Box, beside
from gregoreo.query.application.evidence import (
    CheckAnswer,
    DeliveryRow,
    EpisodeFact,
    EpisodeSummary,
    EvidenceAnswer,
    QuarantinedSince,
)
from gregoreo.query.application.fact_text import Row, receiver_words, words
from gregoreo.query.application.facts import (
    DEFINED_CHECK,
    REMOVED_CHECK,
    LabelsObject,
)
from gregoreo.query.application.page_parts import ICONS, KIND_ICONS, STATE_ICONS
from gregoreo.query.application.placing import (
    WALL_NOTE,
    closing_lsn,
    input_text,
    place_at,
    place_notes,
    placed,
    placed_title,
    version_changes,
    when,
)
from gregoreo.query.application.svg import (
    BACKGROUND,
    LEAST_SCALE,
    MUTED,
    NEUTRAL_HUES,
    PROBLEM,
    STATE_COLOURS,
    TEXT,
    YELLOW,
    defs,
    esc,
    label_fits,
    plot_x,
    px,
    segment,
    share,
    stretched,
)

# The strips' one import: the places of the facts (placing.py) with what is drawn at them.
__all__ = [
    "Span",
    "episode_strip",
    "events",
    "groups",
    "history_spans",
    "placed",
    "state_spans",
    "version_spans",
    "when",
]

LANE = 18
FONT = 11
"""The strip's text size, and its event icons' width and height."""
GAP = 4


@dataclass(frozen=True)
class Span:
    """A lane's segment: [start, end) on the strip's axis, what it is, and its title."""

    start: int
    end: int
    kind: str
    title: str
    label: str = ""


def episode_strip(
    evidence: EvidenceAnswer,
    start: int,
    end: int,
    width: int,
    *,
    versions: bool = True,
    ident: str = "strip",
    hatches: bool = True,
    places: Mapping[int, int] = {},
) -> str:
    """The episode's three lanes on [start, end) of data time, on the plot of a
    chart `width` wide (its gutter left blank); without the version lane
    when `versions` is false (the page draws it only when the version
    changed inside the window: one band that says the one version the
    header names is noise). `ident` names its title (a page with two
    layouts gives each its own). `places`: `sample_places` (placing.py)."""
    facts, notes = placed(evidence, places), place_notes(evidence, places)
    decisions = {
        row["lsn"]: t for t, row in facts if row["kind"] in ("transition", "check_removed")
    }
    if (closed := evidence["closed"]) is not None:
        decisions[closed["lsn"]] = place_at(closed["lsn"], facts, places)

    def x(t: int) -> float:
        # The chart's own edges (svg.py, `plot_x`): a segment starts under the
        # chart's span of it.
        return plot_x(min(max(t, start), end), start, end, width)

    def at(value: float) -> str:
        return share(value, width)

    def _short(identity: str) -> str:
        """name@version as @version, cut to 8: the band's text; the title has it whole."""
        _, _, version = identity.rpartition("@")
        return f"@{version[:8]}"

    # Reads the strip's `y` when called: the bands are drawn while it is the
    # version lane's, before the strip moves it down lane by lane.
    def _version_band(band: Span) -> tuple[str, str]:
        """A version's band, for the stretched plot, and its word (and its chip),
        at the page's size (`episode_strip`). A band whose definition was not
        recorded is hatched, so it is drawn whole at the page's size (svg_parts.py,
        "A hatch keeps its angle")."""
        identity = band.kind
        entry = evidence["definitions"].get(identity)
        known = entry is not None and entry["definition"] is not None
        index = (
            list(evidence["definitions"]).index(identity)
            if identity in evidence["definitions"]
            else 0
        )
        x0, x1 = x(band.start), x(band.end)
        band_width = max(x1 - x0, 1.0)
        word = _short(identity) if known else f"{_short(identity)} definition not recorded"
        # A word that does not fit its band at the least scale would stand on the next
        # band's. It is cut to a sign, and a sign with no room is left out, the band's title
        # having the word whole. "?" is always drawn: that a definition is missing is news.
        room = band_width * LEAST_SCALE
        text = word if label_fits(word, room) else ("@" if known else "?")
        if known and not label_fits(text, room):
            text = ""
        fill = NEUTRAL_HUES[index % len(NEUTRAL_HUES)] if known else "url(#hatch-unknown)"
        note = "" if known else " · definition not recorded"
        title = (
            f"{identity}{note} · {band.title} · data clock,"
            f" {iso_time(band.start)} to {iso_time(band.end)}"
        )
        chip = ""
        ink = BACKGROUND
        if not known:
            ink = TEXT
            chip = (
                f'<rect x="{share(x0 + 1, width)}" y="{px(y + 2)}" width="{px(len(text) * 7 + 4)}"'
                f' height="{LANE - 4}" fill="{BACKGROUND}"/>'
            )
        place = px if known else (lambda value: share(value, width))
        drawn = (
            f'<g class="band"><title>{esc(title)}</title>'
            f'<rect x="{place(x0)}" y="{px(y)}" width="{place(band_width)}" height="{LANE}"'
            f' fill="{fill}"/></g>'
        )
        said = (
            f'{chip}<text x="{share(x0 + 3, width)}" y="{px(y + LANE / 2 + 4)}" fill="{ink}">'
            f"{esc(text)}</text>"
        )
        return (drawn, said) if known else ("", drawn + said)

    lane = (LANE + GAP + 12) if versions else 0
    height = 2 * LANE + 3 * GAP + lane
    # As the chart (svg_parts.py, "A picture at the page's size"): the bands and
    # the segments on a stretched plot, every word and icon at the page's
    # size over it.
    plot = [f'<rect width="{width}" height="{height}" fill="{BACKGROUND}"/>']
    # A group, not one image: each segment and each event mark is an image of
    # its own (`role="img"`, its `<title>` its name), which is what replaced
    # the legend. Inside an image they would be presentational, their names
    # lost to assistive technology.
    parts = [
        f'<svg class="strip" width="100%" height="{height}" role="group"'
        f' aria-labelledby="{ident}-title" font-size="{FONT}">',
        f'<title id="{ident}-title">The episode by data time: versions, states, events</title>',
        # The hatches, for what is hatched: drawn at the page's size, never on
        # the plot (svg_parts.py, "A hatch keeps its angle").
        defs() if hatches else "",
    ]
    y = GAP
    for band in version_spans(evidence, facts, end, places) if versions else ():
        drawn, said = _version_band(band)
        plot.append(drawn)
        parts.append(said)
    # A change's words are in its event mark's title too, so one with no room is left out.
    labelled: list[Box] = []
    for t, row in version_changes(evidence, facts) if versions else ():
        if row["kind"] != "check_defined" or (change := row["change"]) is None:
            continue
        label = f"{_short(change['from'])}→{_short(change['to'])}"
        if (place := beside(x(t), 0, f"▲ {label}", y + LANE + 10, labelled, width)) is not None:
            # The arrow is at the end that touches the change's place.
            said = f"▲ {label}" if place[1] == "start" else f"{label} ▲"
            parts.append(
                f'<g class="mark change wall"><title>{esc(placed_title(row, words(row), notes))}'
                f'</title><text x="{at(x(t))}" y="{px(y + LANE + 10)}" fill="{TEXT}"'
                f' text-anchor="{place[1]}">{esc(said)}</text></g>'
            )
    y += lane
    for i, span in enumerate(state_spans(evidence, facts, start, end, places)):
        drawn, said = segment(
            span.kind,
            x(span.start),
            y,
            x(span.end) - x(span.start),
            LANE,
            span.title,
            key=f"{ident}-{i}",
            of=width,
        )
        plot.append(drawn)
        parts.append(said)
    y += LANE + GAP
    # An event is its kind's icon, the facts list's (page_parts.py), centred on
    # its time, as wide as the strip's text. Icons that would overprint (a
    # decision and its delivery share a time) are nudged right, each an
    # icon's width past the one before, in time order, then audit order; a
    # run that would pass the strip's right edge is nudged left from it, its
    # last icon ending at the edge. Merging them into one mark instead would
    # give a timed fact and a placed one a single title and a single tick.
    # The cost: a nudged icon stands a few px off its time; its title still
    # says the time. Text glyphs were options too, and ⚠ and ✉ fell back to
    # a symbol font at half the height of ◆.
    #
    # An icon is drawn at the page's size on a picture that stretches, so it
    # is placed in two parts: its fact's x, a share of the width (it moves
    # with the stretch), and its offset from there, in px (it does not): an
    # `<svg x="P%">` with no viewBox places, the `<use>` in it is offset. The
    # offset is half an icon left, so the icon's centre is on its fact at
    # every width, plus its nudge. The nudges are worked out in px at the
    # least scale the strip is shown at (LEAST_SCALE): wider, facts at
    # different times only move apart and an icon only moves away from the
    # right edge, so what neither overprints nor clips there holds at every
    # width. Options were placing an icon by its left edge as a share (its
    # centre drifts by half an icon times the stretch: 11 px at 2400 px) or
    # nudges as shares (two icons at one time drawn 3 icons apart at 3x).
    marks = sorted(events(evidence, facts, decisions, places), key=lambda mark: mark[0])
    lefts: list[float] = []
    for t, *_ in marks:
        least = x(t) * LEAST_SCALE - FONT / 2
        lefts.append(max(least, lefts[-1] + FONT if lefts else float("-inf")))
    limit = width * LEAST_SCALE - FONT
    for i in reversed(range(len(lefts))):
        lefts[i] = limit = min(lefts[i], limit)
        limit -= FONT
    for left, (t, symbol, colour, title, wall) in zip(lefts, marks, strict=True):
        # From the fact's x to the icon's left edge, in px; to a thousandth of
        # a px, so two icons a nudge apart never round into each other.
        offset = f"{round(left - x(t) * LEAST_SCALE, 3):g}"
        centre = f"{round(left - x(t) * LEAST_SCALE + FONT / 2, 3):g}"
        # A wall-clock fact: a dashed tick under its icon says "placed, not timed".
        tick = (
            f'<line x1="{centre}" y1="{px(y + 15)}" x2="{centre}" y2="{px(y + LANE)}"'
            f' stroke="{MUTED}" stroke-dasharray="2 2"/>'
        )
        parts.append(
            f'<g class="mark{" wall" if wall else ""}" role="img"><title>{esc(title)}</title>'
            f'<svg x="{at(x(t))}" overflow="visible">'
            f'{tick if wall else ""}<use href="{ICONS}#{esc(symbol)}" x="{offset}"'
            f' y="{px(y + 2)}" width="{FONT}" height="{FONT}" color="{colour}"/></svg></g>'
        )
    parts.insert(3, stretched(width, height, "".join(plot)))
    parts.append("</svg>")
    return "".join(parts)


def version_spans(
    evidence: EvidenceAnswer,
    facts: list[tuple[int, EpisodeFact]],
    end: int,
    places: Mapping[int, int] = {},
) -> list[Span]:
    """One band per identity held, from the opening (or the change to it) to
    the next change (or the closing, or the end)."""
    opened, closed = evidence["opened"], evidence["closed"]
    current, since, since_lsn = opened["identity"], opened["at"], opened["lsn"]
    spans: list[Span] = []
    for t, row in version_changes(evidence, facts):
        spans.append(Span(since, t, current, f"LSN {since_lsn} to {row['lsn']}"))
        current, since, since_lsn = row["identity"], t, row["lsn"]
    if closed is None:
        until, until_lsn = end, f"now (LSN {evidence['lsn']})"
    elif current != closed["identity"]:
        # The version that closed it ran for none of the alert's time.
        return spans
    else:
        until, until_lsn = place_at(closed["lsn"], facts, places), str(closed["lsn"])
    spans.append(Span(since, until, current, f"LSN {since_lsn} to {until_lsn}"))
    return spans


def state_spans(
    evidence: EvidenceAnswer,
    facts: list[tuple[int, EpisodeFact]],
    start: int,
    end: int,
    places: Mapping[int, int] = {},
) -> list[Span]:
    """What the decisions made the alert, segment by segment, quarantined laid
    over the time a quarantine held it."""

    # `held` a parameter, not read from the outer scope: the outer binds it
    # after this def, so mypy would not carry its narrowing (not None) here.
    def _quarantined_span(held: QuarantinedSince) -> Span:
        since, row = next((t, row) for t, row in facts if row["lsn"] == held["fact"])
        until = end if held["until"] is None else place_at(held["until"], facts, places)
        title = (
            f"quarantined (LSN {held['fact']}, {when(row['at'], row['clock'])}),"
            f" nothing decides from LSN {held['failed_lsn']}"
            + ("" if held["until"] is None else f" until LSN {held['until']}")
            + " (derived)"
        )
        return Span(since, max(until, since), "quarantined", title)

    def _overlay(over: Span) -> list[Span]:
        """`spans` with `over` laid on top: cut where it covers them."""
        out: list[Span] = []
        for span in spans:
            if span.end <= over.start or span.start >= over.end:
                out.append(span)
                continue
            if span.start < over.start:
                out.append(Span(span.start, over.start, span.kind, span.title))
            if span.end > over.end:
                out.append(Span(over.end, span.end, span.kind, span.title))
        out.append(over)
        return sorted(out, key=lambda s: (s.start, s.end))

    notes = place_notes(evidence, places)
    marks: list[tuple[int, str, str]] = []  # (time, state, title)
    transitions = [(t, row) for t, row in facts if row["kind"] == "transition"]
    closed = evidence["closed"]
    first = transitions[0][1]["from"] if transitions else "ok"
    opened = evidence["opened"]
    marks.append(
        (
            start,
            first,
            f"{first} before LSN {opened['lsn']} · before {when(opened['at'], opened['clock'])}",
        )
    )
    for t, row in facts:
        if row["kind"] == "transition":
            title = placed_title(row, f"{row['from']} → {row['to']} ({row['cause']})", notes)
            marks.append((t, row["to"], title))
    if closed is not None and closed["cause"] == DEFINED_CHECK:
        title = f"closed ({closed['cause']}) · LSN {closed['lsn']} · {when(closed['at'], 'wall')}"
        note = notes.get(closing_lsn(evidence, closed), WALL_NOTE)
        marks.append((place_at(closed["lsn"], facts, places), "ok", f"{title} · {note}"))
    elif closed is not None and closed["cause"] == REMOVED_CHECK:
        end = place_at(closed["lsn"], facts, places)
    spans: list[Span] = []
    for (t, state, title), (next_t, _, _) in zip(marks, [*marks[1:], (end, "", "")], strict=True):
        if spans and spans[-1].kind == state:
            # The same state again (a version change's announcement keeps the
            # alert FIRING): one segment, titled by the decision that began it.
            last = spans.pop()
            spans.append(Span(last.start, next_t, state, last.title))
        else:
            spans.append(Span(t, next_t, state, title))
    held = evidence["quarantined_since"]
    if held is None:
        return spans
    return _overlay(_quarantined_span(held))


def events(
    evidence: EvidenceAnswer,
    facts: list[tuple[int, EpisodeFact]],
    decisions: dict[int, int],
    places: Mapping[int, int] = {},
) -> list[tuple[int, str, str, str, bool]]:
    """(time, symbol, colour, title, wall) of each event marker: `symbol` the
    sprite's, the facts list's for its kind; `wall` when its fact has no
    data time of its own (placed, not timed: the module docstring)."""
    notes = place_notes(evidence, places)

    def _marks() -> list[tuple[int, str, str, str, Row]]:
        out: list[tuple[int, str, str, str, Row]] = []
        for t, row in facts:
            if row["kind"] == "transition":
                inputs = "; ".join(input_text(sample) for sample in row["inputs"]) or "no inputs"
                what = f"decision {row['from']} → {row['to']} ({row['cause']}): {inputs}"
                colour = STATE_COLOURS.get(row["to"], TEXT)
                out.append((t, STATE_ICONS[row["to"]], colour, placed_title(row, what, notes), row))
            elif row["kind"] == "check_quarantined":
                what = f"quarantined {row['identity']}: {row['error']}"
                out.append(
                    (t, KIND_ICONS[row["kind"]], YELLOW, placed_title(row, what, notes), row)
                )
            elif row["kind"] == "delivery_failed":
                what = f"delivery failed: {row['error']}"
                out.append(
                    (t, KIND_ICONS[row["kind"]], PROBLEM, placed_title(row, what, notes), row)
                )
            elif row["kind"] == "scraping_leader_changed":
                what = f"scraping leader {row['previous']} → {row['leader']} (context)"
                out.append((t, KIND_ICONS[row["kind"]], MUTED, placed_title(row, what, notes), row))
            else:  # A definition, a removal, a delivery restored: as the timeline says them.
                said = placed_title(row, words(row), notes)
                out.append((t, KIND_ICONS[row["kind"]], TEXT, said, row))
        for delivery in evidence["deliveries"]:
            t = decisions.get(delivery["decision_lsn"], evidence["opened"]["at"])
            times = 1 + len(delivery["also_at"])
            receiver = receiver_words(delivery)
            if delivery["reference"]:
                receiver.append(f"(ref {delivery['reference']})")
            what = (
                f"delivered {delivery['state']} {' '.join(receiver)},"
                f" decision LSN {delivery['decision_lsn']}"
                + (f", sent {times} times" if times > 1 else "")
            )
            shown: DeliveryRow = {**delivery, "kind": "delivery"}
            out.append((t, KIND_ICONS["delivery"], TEXT, placed_title(shown, what, notes), shown))
        return out

    out: list[tuple[int, str, str, str, bool]] = []
    for t, symbol, colour, title, row in _marks():
        out.append((t, symbol, colour, title, row["clock"] != "data"))
    return out


# A check's history, by LSN.


def history_spans(
    check: CheckAnswer, episodes: list[EpisodeSummary] | None = None
) -> tuple[list[Span], int, int]:
    """The check's state from its first fact to the view's LSN, by LSN:
    quarantined where a quarantine held an identity, else firing where one of
    `episodes` (all the check's, by default; one group's for its lane) was
    open, else ok where a version of it ran, else removed. And the axis' [lo, hi),
    the same for every lane."""

    def _quarantines() -> Iterator[tuple[int, int, str]]:
        """(from, to, title) of each quarantine of the check: to the first later
        definition of another version, or removal of this one, to now while the
        check is quarantined, or (no fact of the check says its end) an instant
        at its fact."""
        for row in check["facts"]:
            if row["kind"] != "check_quarantined":
                continue
            ended = next(
                (
                    fact["lsn"]
                    for fact in check["facts"]
                    if fact["lsn"] > row["lsn"]
                    and (
                        (fact["kind"] == "check_defined" and fact["identity"] != row["identity"])
                        or (fact["kind"] == "check_removed" and fact["identity"] == row["identity"])
                    )
                ),
                None,
            )
            if ended is None:
                ended = hi if check["section"] == "quarantined" else row["lsn"] + 1
            title = (
                f"quarantined: {row['identity']} at LSN {row['lsn']}"
                f" ({when(row['at'], row['clock'])}): {row['error']}"
            )
            yield row["lsn"], ended, title

    def _group_text(group: LabelsObject) -> str:
        return ",".join(f"{k}={v}" for k, v in group.items()) or "(no group)"

    chosen = check["episodes"] if episodes is None else episodes
    hi = check["lsn"] + 1
    lsns = [p["from"] for p in check["periods"]]
    lsns += [e["opened"]["lsn"] for e in check["episodes"]]
    lsns += [row["lsn"] for row in check["facts"]]
    lo = min(lsns, default=hi - 1)
    firing = [
        (e["opened"]["lsn"], hi if e["closed"] is None else e["closed"]["lsn"], e["group"])
        for e in chosen
    ]
    held_by = list(_quarantines())
    live = [(p["from"], hi if p["to"] is None else p["to"]) for p in check["periods"]]
    edges = {lo, hi}
    for a, b, _ in firing + held_by:
        edges |= {a, b}
    for a, b in live:
        edges |= {a, b}
    cuts = sorted(c for c in edges if lo <= c <= hi)
    spans: list[Span] = []
    for a, b in itertools.pairwise(cuts):
        held = [title for q0, q1, title in held_by if q0 <= a < q1]
        burning = [_group_text(group) for f0, f1, group in firing if f0 <= a < f1]
        if held:
            kind, what = "quarantined", "; ".join(held)
        elif burning:
            kind, what = "firing", f"firing: {', '.join(burning)}"
        elif any(p0 <= a < p1 for p0, p1 in live):
            kind, what = "ok", "ok: live, nothing firing"
        else:
            kind, what = "removed", "removed: no version runs"
        start = a
        if spans and (spans[-1].kind, spans[-1].label) == (kind, what):
            start = spans.pop().start
        title = f"{what} · LSN {start} to {b - 1} · audit order (an LSN axis has no clock)"
        spans.append(Span(start, b, kind, title, what))
    return spans, lo, hi


def groups(check: CheckAnswer) -> list[tuple[LabelsObject, list[EpisodeSummary]]]:
    """Each group the check fired for, with its episodes, by first opening."""
    found: dict[str, tuple[LabelsObject, list[EpisodeSummary]]] = {}
    for episode in sorted(check["episodes"], key=lambda e: e["opened"]["lsn"]):
        found.setdefault(episode["group_key"], (episode["group"], []))[1].append(episode)
    return list(found.values())
