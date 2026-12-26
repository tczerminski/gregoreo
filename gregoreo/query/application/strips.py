"""The time strips: an episode's lanes under its chart, and a check's history
spans.

**An episode's strip** shares the chart's axis, data time over the chart's
[start, end), in three lanes:

- version: one band per identity (name@version) the episode was held
  under, in neutral hues (svg.NEUTRAL_HUES), never a state colour; a
  marker at each config change, labelled old→new; a definition not
  recorded is hatched and says so;
- state: what the decisions made it (ok, firing, and pending and
  resolving once facts of them exist), quarantined where a quarantine
  held it,
  "removed" after a removal closed it;
- events: the decisions (with their inputs), the deliveries (with how
  often each went out), delivery failed and restored, quarantines, and
  scraping leader changes (muted: context, not cause).

Where a fact lands on a data-time axis. A transition carries data time; a
config, a quarantine, a delivery or a removal carries wall time or none,
and data time can lie far from wall time (a backfill, a skewed producer:
chart.py, `chart_window`). So a fact without data time is placed at the
data time of the last data-clocked fact before it in audit order, which
is the truth about its order; its own time and clock are in its title.
A config that left the alert on has a transition of its own, at its LSN, in
data time: the config is placed there, where its version took over. At the
fact before it, the version's band and threshold would start a decision too
early, over samples that it did not judge.
Options were plotting wall times on the data axis (a config hours away
from the decisions it changed) or this. A delivery is placed at its
decision. Such a mark is drawn apart from the data-time ones (class
`wall`, a dashed tick under its glyph), and its title says where it was
placed and why; the chart's end follows the same rule (chart.py,
`chart_window`).

States come from the transitions' `to`, not from a list of states known
here: a fact of PENDING or RESOLVING (a later branch) draws its segment
with no change to this module, in its hatched colour. The first segment
is the opening transition's `from`.

**A check's history**, by LSN, is `history_spans`: the states a row
strip draws (row_strips.py). By LSN, not by time: it holds configs and
quarantines (wall time) beside decisions (data time), and the LSN orders
them all truly. Options were a time axis (two clocks on one axis, or a
guess between them) or the LSN (this); every mark's title has its times.

Every segment and marker has a `<title>` with its LSN and its clock.
"""

import itertools
from collections.abc import Collection, Iterator
from dataclasses import dataclass

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.evidence import (
    CheckAnswer,
    DeliveryRow,
    EpisodeFact,
    EpisodeSummary,
    EvidenceAnswer,
    QuarantinedSince,
)
from gregoreo.query.application.fact_text import Row, receiver_words
from gregoreo.query.application.facts import FailureObject, InputSample, LabelsObject
from gregoreo.query.application.page_parts import ICONS, KIND_ICONS, STATE_ICONS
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

LANE = 18
FONT = 11
"""The strip's text size, and its event icons' width and height."""
GAP = 4
WALL_NOTE = "placed in audit order, at the data time of the data-time fact before it"
"""What a wall-clock mark's title says of its place on a data-time axis."""
OWN_NOTE = "placed at the data time of its config's own decision"
"""The same, of a config that left the alert on (`_took_over`)."""
_PLACES = {
    "check_quarantined": (
        "placed at its failing sample's data time, or at the data-time fact before it"
        " when that is later"
    ),
    "delivery": "placed at its decision's data time",
}


@dataclass(frozen=True)
class Span:
    """A lane's segment: [start, end) on the strip's axis, what it is, and its title."""

    start: int
    end: int
    kind: str
    title: str
    label: str = ""


def when(at: int | None, clock: str | None) -> str:
    """A time as its title says it: ISO time and its clock, or that it has none."""
    if at is None:
        return "no time of its own (no clock)"
    return f"{iso_time(at)} ({clock} clock)"


def _took_over(evidence: EvidenceAnswer) -> dict[int, int]:
    """Where each config that left the alert on is placed, by its LSN: the data
    time of its own transition, which follows it in the audit's order."""
    return {
        row["lsn"]: row["at"]
        for row in evidence["facts"]
        if row["kind"] == "transition" and row["cause"] == "config" and row["at"] is not None
    }


def _fact_title(row: Row, what: str, took_over: Collection[int] = ()) -> str:
    """A mark's title: what it is, its LSN, its own time and clock, and, for a
    fact without data time, where the data-time axis placed it. `took_over`:
    the LSNs of `_took_over`, for a mark of a config or of its removal."""
    text = f"{what} · LSN {row['lsn']} · {when(row['at'], row['clock'])}"
    if row["clock"] == "data":
        return text
    place = OWN_NOTE if row["lsn"] in took_over else WALL_NOTE
    if row["kind"] == "check_quarantined" and row["failure"] is not None:
        # The place names the sample it comes from, as a decision's inputs
        # say theirs: its labels name the group (maybe not this episode's)
        # and its own data time, which the place may not be (`placed`). A
        # quarantine on no sample is placed like any wall fact, and says so.
        place = f"{_PLACES['check_quarantined']}; failing sample {_input_text(row['failure'])}"
    elif row["kind"] == "delivery":
        place = _PLACES["delivery"]
    return f"{text} · {place}"


def placed(evidence: EvidenceAnswer) -> list[tuple[int, EpisodeFact]]:
    """Each fact row with its place on the data-time axis (module docstring).

    A quarantine is placed at its failing sample's time when it has one: that
    sample is in data time, and is where the check stopped deciding. But the
    failing sample may be another group's, and another group's producer may
    lag (or lead) this one's by any amount: placed at that time alone, a
    quarantine a day behind would start quarantined where this episode was not
    even firing yet, and every wall fact after it would inherit that place.
    So a quarantine is placed at the later of its failing sample's time and
    the place before it: the audit order is the truth about which came
    first, and the axis must not contradict it. Options were the failing
    sample's time alone (the jump back above), the place before it alone
    (drops the failing sample's time, which is where the check stopped when
    it is later), or the later of the two (this); the sample and its own
    time are in the mark's title either way.

    A data-time fact keeps its own time, even when it is earlier than the
    place before it: a PENDING decided before the FIRING that opened the
    episode is drawn before the opening, where it happened. Within one
    episode those facts are one group's, in order; what can still go back
    is a fact after a quarantine placed ahead of it (a leading producer,
    then a re-arm), gregoreo/query/docs/gotchas.md.
    """
    took_over = _took_over(evidence)
    last = evidence["opened"]["at"]
    out: list[tuple[int, EpisodeFact]] = []
    for row in evidence["facts"]:
        if row["clock"] == "data" and row["at"] is not None:
            last = row["at"]
        elif row["lsn"] in took_over:
            last = took_over[row["lsn"]]
        elif row["kind"] == "check_quarantined" and row["failure"] is not None:
            last = max(last, row["failure"]["timestamp"])
        out.append((last, row))
    return out


def episode_strip(
    evidence: EvidenceAnswer,
    start: int,
    end: int,
    width: int,
    *,
    versions: bool = True,
    ident: str = "strip",
    hatches: bool = True,
) -> str:
    """The episode's three lanes on [start, end) of data time, on the plot of a
    chart `width` wide (its gutter left blank); without the version lane
    when `versions` is false (the page draws it only when the version
    changed inside the window: one band that says the one version the
    header names is noise). `ident` names its title (a page with two
    layouts gives each its own)."""
    facts, took_over = placed(evidence), _took_over(evidence)
    decisions = {
        row["lsn"]: t for t, row in facts if row["kind"] in ("transition", "check_removed")
    }

    def x(t: int) -> float:
        # The chart's own edges (svg.py, `plot_x`): a segment starts under the
        # chart's span of it.
        return plot_x(min(max(t, start), end), start, end, width)

    def at(value: float) -> str:
        return share(value, width)

    def _short(identity: str | None) -> str:
        """name@version as @version, cut to 8: the band's text; the title has it whole."""
        if identity is None:
            return "none"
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
        text = word if label_fits(word, band_width) else ("@" if known else "?")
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
    for band in version_spans(evidence, facts, end) if versions else ():
        drawn, said = _version_band(band)
        plot.append(drawn)
        parts.append(said)
    for t, row in facts if versions else ():
        if "change" in row:
            change = row["change"]
            label = f"{_short(change['from'])}→{_short(change['to'])}"
            title = _fact_title(row, "config change " + label, took_over)
            parts.append(
                f'<g class="mark change wall"><title>{esc(title)}</title>'
                f'<text x="{at(x(t))}" y="{px(y + LANE + 10)}" fill="{TEXT}">▲ {esc(label)}</text>'
                "</g>"
            )
    y += lane
    for i, span in enumerate(state_spans(evidence, facts, start, end)):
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
    marks = sorted(events(evidence, facts, decisions), key=lambda mark: mark[0])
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
    evidence: EvidenceAnswer, facts: list[tuple[int, EpisodeFact]], end: int
) -> list[Span]:
    """One band per identity held, from the opening (or the change to it) to
    the next change (or the closing, or the end)."""
    opened = evidence["opened"]
    current, since, since_lsn = opened["identity"], opened["at"], opened["lsn"]
    spans: list[Span] = []
    for t, row in facts:
        if "change" not in row or row["change"]["from"] == row["change"]["to"]:
            continue
        change = row["change"]
        spans.append(Span(since, t, current, f"LSN {since_lsn} to {row['lsn']}"))
        if change["to"] is None:
            # A change to none is the removal that closes the episode: the
            # episode holds no config after it, and no band follows.
            return spans
        current, since, since_lsn = change["to"], t, row["lsn"]
    closed = evidence["closed"]
    until, until_lsn = end, f"now (LSN {evidence['lsn']})"
    if closed is not None:
        until = next((t for t, row in facts if row["lsn"] == closed["lsn"]), end)
        until_lsn = str(closed["lsn"])
    spans.append(Span(since, until, current, f"LSN {since_lsn} to {until_lsn}"))
    return spans


def state_spans(
    evidence: EvidenceAnswer, facts: list[tuple[int, EpisodeFact]], start: int, end: int
) -> list[Span]:
    """What the decisions made the alert, segment by segment, quarantined laid
    over the time a quarantine held it."""

    # `held` a parameter, not read from the outer scope: the outer binds it
    # after this def, so mypy would not carry its narrowing (not None) here.
    def _quarantined_span(held: QuarantinedSince) -> Span:
        since, row = next((t, row) for t, row in facts if row["lsn"] == held["fact"])
        until = end
        if held["until"] is not None:
            until = next((t for t, r in facts if r["lsn"] == held["until"]), end)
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
            title = _fact_title(row, f"{row['from']} → {row['to']} ({row['cause']})")
            marks.append((t, row["to"], title))
        elif (
            row["kind"] == "check_removed"
            and closed is not None
            and closed["cause"] == "removed"
            and row["lsn"] == closed["lsn"]
        ):
            marks.append((t, "removed", _fact_title(row, f"removed: {row['identity']}")))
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
    evidence: EvidenceAnswer, facts: list[tuple[int, EpisodeFact]], decisions: dict[int, int]
) -> list[tuple[int, str, str, str, bool]]:
    """(time, symbol, colour, title, wall) of each event marker: `symbol` the
    sprite's, the facts list's for its kind; `wall` when its fact has no
    data time of its own (placed, not timed: the module docstring)."""
    took_over = _took_over(evidence)

    def _marks() -> list[tuple[int, str, str, str, Row]]:
        out: list[tuple[int, str, str, str, Row]] = []
        for t, row in facts:
            if row["kind"] == "transition":
                inputs = "; ".join(_input_text(sample) for sample in row["inputs"]) or "no inputs"
                what = f"decision {row['from']} → {row['to']} ({row['cause']}): {inputs}"
                colour = STATE_COLOURS.get(row["to"], TEXT)
                out.append((t, STATE_ICONS[row["to"]], colour, _fact_title(row, what), row))
            elif row["kind"] == "check_removed":
                said = _fact_title(row, f"removed: {row['identity']}", took_over)
                out.append((t, KIND_ICONS[row["kind"]], TEXT, said, row))
            elif row["kind"] == "check_quarantined":
                what = f"quarantined {row['identity']}: {row['error']}"
                out.append((t, KIND_ICONS[row["kind"]], YELLOW, _fact_title(row, what), row))
            elif row["kind"] == "delivery_failed":
                what = f"delivery failed: {row['error']}"
                out.append((t, KIND_ICONS[row["kind"]], PROBLEM, _fact_title(row, what), row))
            elif row["kind"] == "delivery_restored":
                said = _fact_title(row, "delivery restored")
                out.append((t, KIND_ICONS[row["kind"]], TEXT, said, row))
            elif row["kind"] == "scraping_leader_changed":
                what = f"scraping leader {row['previous']} → {row['leader']} (context)"
                out.append((t, KIND_ICONS[row["kind"]], MUTED, _fact_title(row, what), row))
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
            out.append((t, KIND_ICONS["delivery"], TEXT, _fact_title(shown, what), shown))
        return out

    out: list[tuple[int, str, str, str, bool]] = []
    for t, symbol, colour, title, row in _marks():
        out.append((t, symbol, colour, title, row["clock"] != "data"))
    return out


def _input_text(sample: InputSample | FailureObject) -> str:
    labels = ",".join(f'{k}="{v}"' for k, v in sample["labels"].items())
    return f"{{{labels}}} = {sample['value']} at {iso_time(sample['timestamp'])}"


# A check's history, by LSN.


def history_spans(
    check: CheckAnswer, episodes: list[EpisodeSummary] | None = None
) -> tuple[list[Span], int, int]:
    """The check's state from its first fact to the view's LSN, by LSN:
    quarantined where a quarantine held an identity, else firing where one of
    `episodes` (all the check's, by default; one group's for its lane) was
    open, else ok where a config ran it, else dead. And the axis' [lo, hi),
    the same for every lane."""

    def _quarantines() -> Iterator[tuple[int, int, str]]:
        """(from, to, title) of each quarantine of the check: to the first later
        config of the check that no longer runs its identity, to now while the
        check is quarantined, or (closed by a config naming other checks only)
        an instant at its fact."""
        configs = [row for row in check["facts"] if row["kind"] == "config_applied"]
        for row in check["facts"]:
            if row["kind"] != "check_quarantined":
                continue
            ended = next(
                (
                    c["lsn"]
                    for c in configs
                    if c["lsn"] > row["lsn"] and row["identity"] not in c["identities"]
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
            kind, what = "dead", "dead: no config runs it"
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
