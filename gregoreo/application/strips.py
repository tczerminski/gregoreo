"""The time strips: an episode's lanes under its chart, and a check's history.

**An episode's strip** shares the chart's axis, data time over the chart's
[start, end), in three lanes:

- version: one band per identity (name@version) the episode was held
  under, in neutral hues (svg.NEUTRAL_HUES), never a state colour; a
  marker at each config change, labelled old->new; a definition not
  recorded is hatched and says so;
- state: what the decisions made it (OK, FIRING, and PENDING and
  RESOLVING once facts of them exist), FROZEN where a quarantine left it,
  "removed" after a removal closed it;
- events: the decisions (with their inputs), the deliveries (with how
  often each went out), delivery failing and restored, quarantines, and
  HA leader changes (muted: context, not cause).

Where a fact lands on a data-time axis. A transition carries data time; a
config, a quarantine, a delivery or a removal carries wall time or none,
and data time can lie far from wall time (a backfill, a skewed producer:
chart.py, `chart_window`). So a fact without data time is placed at the
data time of the last data-clocked fact before it in audit order, which
is the truth about its order; its own time and clock are in its title.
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

**A check's history strip** is by LSN, not by time: it holds configs and
quarantines (wall time) beside decisions (data time), and the LSN orders
them all truly. Options were a time axis (two clocks on one axis, or a
guess between them) or the LSN (this): its title says so, and every mark's
title has its times. Its first lane is the whole check (FIRING while any
group fires); one lane per group follows, the first `GROUP_LANES` groups
by first opening, so two groups taking turns never read as one series
flapping. Options were one lane with each segment labelled by its group
(unreadable once segments are narrow) or a lane per group (this), bounded
so a check with a thousand groups stays a strip; the rest are named by
count, and listed under it as episodes.

Every segment and marker has a `<title>` with its LSN and its clock.
"""

from dataclasses import dataclass

from gregoreo.application.status_json import iso_time
from gregoreo.application.svg import (
    BACKGROUND,
    MUTED,
    NEUTRAL_HUES,
    PROBLEM,
    STATE_COLOURS,
    TEXT,
    YELLOW,
    _n,
    defs,
    esc,
    label_fits,
    segment,
)

LANE = 18
GAP = 4
CAPTION = 12
GROUP_LANES = 6
"""Group lanes a check's history strip draws at most."""
WALL_NOTE = "placed in audit order, at the data time of the data-time fact before it"
"""What a wall-clock mark's title says of its place on a data-time axis."""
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
    return f"{iso_time(at)} ({clock} clock, {at} ms)"


def _fact_title(row: dict, what: str) -> str:
    """A mark's title: what it is, its LSN, its own time and clock, and, for a
    fact without data time, where the data-time axis placed it."""
    text = f"{what} · LSN {row['lsn']} · {when(row['at'], row['clock'])}"
    if row["clock"] == "data":
        return text
    place = WALL_NOTE
    if row["kind"] == "check_quarantined" and row.get("failure") is not None:
        # The place names the sample it comes from, as a decision's inputs
        # say theirs: its labels name the group (maybe not this episode's)
        # and its own data time, which the place may not be (`placed`). A
        # quarantine on no sample is placed like any wall fact, and says so.
        place = f"{_PLACES['check_quarantined']}; failing sample {_input_text(row['failure'])}"
    elif row["kind"] == "delivery":
        place = _PLACES["delivery"]
    return f"{text} · {place}"


def placed(evidence: dict) -> list[tuple[int, dict]]:
    """Each fact row with its place on the data-time axis (module docstring).

    A quarantine is placed at its failing sample's time when it has one: that
    sample is in data time, and is where the check stopped deciding. But the
    failing sample may be another group's, and another group's producer may
    lag (or lead) this one's by any amount: placed at that time alone, a
    quarantine a day behind would start FROZEN where this episode was not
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
    then a re-arm), docs/gotchas.md.
    """
    last = evidence["opened"]["at"]
    out = []
    for row in evidence["facts"]:
        if row["clock"] == "data" and row["at"] is not None:
            last = row["at"]
        elif row["kind"] == "check_quarantined" and row["failure"] is not None:
            last = max(last, row["failure"]["timestamp"])
        out.append((last, row))
    return out


def episode_strip(
    evidence: dict, start: int, end: int, width: int, *, versions: bool = True
) -> str:
    """The episode's three lanes on [start, end) of data time, `width` px wide;
    without the version lane when `versions` is false (the page draws it only
    when the version changed inside the episode: one band that says the one
    version the header names is noise)."""
    facts = placed(evidence)
    decisions = {
        row["lsn"]: t for t, row in facts if row["kind"] in ("transition", "check_removed")
    }

    def x(t: int) -> float:
        return (min(max(t, start), end) - start) * width / max(end - start, 1)

    lane = (LANE + GAP + 12) if versions else 0
    height = 2 * LANE + 3 * GAP + lane
    parts = [
        f'<svg class="strip" viewBox="0 0 {width} {height}" width="100%" role="img"'
        f' aria-labelledby="strip-title" font-size="11">',
        '<title id="strip-title">The episode by data time: versions, states, events</title>',
        defs(),
        f'<rect width="{width}" height="{height}" fill="{BACKGROUND}"/>',
    ]
    y = GAP
    for band in version_spans(evidence, facts, end) if versions else ():
        parts.append(_version_band(band, x, y, evidence))
    for t, row in facts if versions else ():
        change = row.get("change")
        if row["kind"] == "config_applied" and change is not None:
            label = f"{_short(change['from'])}->{_short(change['to'])}"
            title = _fact_title(row, "config change " + label)
            parts.append(
                f'<g class="mark change wall"><title>{esc(title)}</title>'
                f'<text x="{_n(x(t))}" y="{_n(y + LANE + 10)}" fill="{TEXT}">▲ {esc(label)}</text>'
                "</g>"
            )
    y += lane
    for span in state_spans(evidence, facts, start, end):
        parts.append(
            segment(span.kind, x(span.start), y, x(span.end) - x(span.start), LANE, span.title)
        )
    y += LANE + GAP
    for t, glyph, colour, title, wall in events(evidence, facts, decisions):
        if not wall:
            parts.append(
                f'<g class="mark"><title>{esc(title)}</title>'
                f'<text x="{_n(x(t) - 3)}" y="{_n(y + 13)}" fill="{colour}">{esc(glyph)}</text></g>'
            )
            continue
        # A wall-clock fact: a dashed tick under its glyph says "placed, not timed".
        parts.append(
            f'<g class="mark wall"><title>{esc(title)}</title>'
            f'<line x1="{_n(x(t))}" y1="{_n(y + 15)}" x2="{_n(x(t))}" y2="{_n(y + LANE)}"'
            f' stroke="{MUTED}" stroke-dasharray="2 2"/>'
            f'<text x="{_n(x(t) - 3)}" y="{_n(y + 13)}" fill="{colour}">{esc(glyph)}</text></g>'
        )
    parts.append("</svg>")
    return "".join(parts)


def _short(identity: str | None) -> str:
    """name@version as @version, cut to 8: the band's text; the title has it whole."""
    if identity is None:
        return "none"
    _, _, version = identity.rpartition("@")
    return f"@{version[:8]}"


def version_spans(evidence: dict, facts: list[tuple[int, dict]], end: int) -> list[Span]:
    """One band per identity held, from the opening (or the change to it) to
    the next change (or the closing, or the end)."""
    opened = evidence["opened"]
    current, since, since_lsn = opened["identity"], opened["at"], opened["lsn"]
    spans = []
    for t, row in facts:
        change = row.get("change") if row["kind"] == "config_applied" else None
        if change is None or change["from"] == change["to"]:
            continue
        spans.append(Span(since, t, current, f"LSN {since_lsn} to {row['lsn']}"))
        current, since, since_lsn = change["to"], t, row["lsn"]
    closed = evidence["closed"]
    until, until_lsn = end, f"now (LSN {evidence['lsn']})"
    if closed is not None:
        until = next((t for t, row in facts if row["lsn"] == closed["lsn"]), end)
        until_lsn = str(closed["lsn"])
    if current is not None:
        spans.append(Span(since, until, current, f"LSN {since_lsn} to {until_lsn}"))
    return spans


def _version_band(band: Span, x, y: float, evidence: dict) -> str:
    identity = band.kind
    known = evidence["definitions"].get(identity, {}).get("definition") is not None
    index = (
        list(evidence["definitions"]).index(identity) if identity in evidence["definitions"] else 0
    )
    x0, x1 = x(band.start), x(band.end)
    width = max(x1 - x0, 1.0)
    word = _short(identity) if known else f"{_short(identity)} definition not recorded"
    text = word if label_fits(word, width) else ("@" if known else "?")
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
            f'<rect x="{_n(x0 + 1)}" y="{_n(y + 2)}" width="{_n(len(text) * 7 + 4)}"'
            f' height="{LANE - 4}" fill="{BACKGROUND}"/>'
        )
    return (
        f'<g class="band"><title>{esc(title)}</title>'
        f'<rect x="{_n(x0)}" y="{_n(y)}" width="{_n(width)}" height="{LANE}" fill="{fill}"/>'
        f'{chip}<text x="{_n(x0 + 3)}" y="{_n(y + LANE / 2 + 4)}" fill="{ink}">{esc(text)}</text>'
        "</g>"
    )


def state_spans(evidence: dict, facts: list[tuple[int, dict]], start: int, end: int) -> list[Span]:
    """What the decisions made the alert, segment by segment, FROZEN laid over
    the time a quarantine held it."""
    marks: list[tuple[int, str, str]] = []  # (time, state, title)
    transitions = [(t, row) for t, row in facts if row["kind"] == "transition"]
    closed = evidence["closed"]
    first = transitions[0][1]["from"] if transitions else "ok"
    opened = evidence["opened"]
    marks.append(
        (
            start,
            first,
            f"{first.upper()} before LSN {opened['lsn']} · before"
            f" {when(opened['at'], opened['clock'])}",
        )
    )
    for t, row in facts:
        if row["kind"] == "transition":
            title = _fact_title(row, f"{row['from']} -> {row['to']} ({row['cause']})")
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
            t, title = last.start, last.title
        spans.append(Span(t, next_t, state, title))
    frozen = evidence["frozen_since"]
    if frozen is None:
        return spans
    return _overlay(spans, _frozen_span(evidence, facts, frozen, end))


def _frozen_span(evidence: dict, facts: list[tuple[int, dict]], frozen: dict, end: int) -> Span:
    since, row = next((t, row) for t, row in facts if row["lsn"] == frozen["fact"])
    until = end
    if frozen["until"] is not None:
        until = next((t for t, r in facts if r["lsn"] == frozen["until"]), end)
    title = (
        f"FROZEN: quarantined (LSN {frozen['fact']}, {when(row['at'], row['clock'])}),"
        f" nothing decides from LSN {frozen['failed_lsn']}"
        + ("" if frozen["until"] is None else f" until LSN {frozen['until']}")
        + " (derived)"
    )
    return Span(since, max(until, since), "frozen", title)


def _overlay(spans: list[Span], over: Span) -> list[Span]:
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


def events(
    evidence: dict, facts: list[tuple[int, dict]], decisions: dict[int, int]
) -> list[tuple[int, str, str, str, bool]]:
    """(time, glyph, colour, title, wall) of each event marker: `wall` when its
    fact has no data time of its own (placed, not timed: the module docstring)."""
    out = []
    for t, glyph, colour, title, row in _marks(evidence, facts, decisions):
        out.append((t, glyph, colour, title, row["clock"] != "data"))
    return out


def _marks(evidence: dict, facts: list[tuple[int, dict]], decisions: dict[int, int]):
    out = []
    for t, row in facts:
        kind = row["kind"]
        if kind == "transition":
            inputs = "; ".join(_input_text(sample) for sample in row["inputs"]) or "no inputs"
            glyph = "◆" if row["inputs"] else "◇"
            what = f"decision {row['from']} -> {row['to']} ({row['cause']}): {inputs}"
            colour = STATE_COLOURS.get(row["to"], TEXT)
            out.append((t, glyph, colour, _fact_title(row, what), row))
        elif kind == "check_removed":
            out.append((t, "×", TEXT, _fact_title(row, f"removed: {row['identity']}"), row))
        elif kind == "check_quarantined":
            what = f"quarantined {row['identity']}: {row['error']}"
            out.append((t, "◐", YELLOW, _fact_title(row, what), row))
        elif kind == "delivery_failing":
            what = f"delivery failing: {row['error']}"
            out.append((t, "⚠", PROBLEM, _fact_title(row, what), row))
        elif kind == "delivery_restored":
            out.append((t, "↺", TEXT, _fact_title(row, "delivery restored"), row))
        elif kind == "ha_leader_changed":
            what = f"HA leader {row['previous']} -> {row['leader']} (context)"
            out.append((t, "⇄", MUTED, _fact_title(row, what), row))
    for delivery in evidence["deliveries"]:
        t = decisions.get(delivery["decision_lsn"], evidence["opened"]["at"])
        times = 1 + len(delivery["also_at"])
        what = (
            f"delivered {delivery['state']} to {delivery['recipient']} via {delivery['channel']}"
            f" {delivery['target']} (ref {delivery['reference']}), decision LSN"
            f" {delivery['decision_lsn']}" + (f", sent {times} times" if times > 1 else "")
        )
        row = {**delivery, "kind": "delivery"}
        out.append((t, "✉", TEXT, _fact_title(row, what), row))
    return out


def _input_text(sample: dict) -> str:
    labels = ",".join(f'{k}="{v}"' for k, v in sample["labels"].items())
    return f"{{{labels}}} = {sample['value']} at {sample['timestamp']}"


# A check's history, by LSN.


def history_spans(check: dict, episodes: list[dict] | None = None) -> tuple[list[Span], int, int]:
    """The check's state from its first fact to the view's LSN, by LSN: FROZEN
    where a quarantine held an identity, else FIRING where one of `episodes`
    (all the check's, by default; one group's for its lane) was open, else
    OK where a config ran it, else dead. And the axis' [lo, hi), the same
    for every lane."""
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
    frozen = list(_quarantines(check, hi))
    live = [(p["from"], hi if p["to"] is None else p["to"]) for p in check["periods"]]
    edges = {lo, hi}
    for a, b, _ in firing + frozen:
        edges |= {a, b}
    for a, b in live:
        edges |= {a, b}
    cuts = sorted(c for c in edges if lo <= c <= hi)
    spans: list[Span] = []
    for a, b in zip(cuts, cuts[1:], strict=False):
        held = [title for q0, q1, title in frozen if q0 <= a < q1]
        burning = [_group_text(group) for f0, f1, group in firing if f0 <= a < f1]
        if held:
            kind, what = "frozen", "; ".join(held)
        elif burning:
            kind, what = "firing", f"FIRING: {', '.join(burning)}"
        elif any(p0 <= a < p1 for p0, p1 in live):
            kind, what = "ok", "OK: live, nothing firing"
        else:
            kind, what = "dead", "dead: no config runs it"
        if spans and (spans[-1].kind, spans[-1].label) == (kind, what):
            a = spans.pop().start
        title = f"{what} · LSN {a} to {b - 1} · audit order (an LSN axis has no clock)"
        spans.append(Span(a, b, kind, title, what))
    return spans, lo, hi


def _quarantines(check: dict, hi: int):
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
            f"FROZEN: {row['identity']} quarantined at LSN {row['lsn']}"
            f" ({when(row['at'], row['clock'])}): {row['error']}"
        )
        yield row["lsn"], ended, title


def _group_text(group: dict) -> str:
    return ",".join(f"{k}={v}" for k, v in group.items()) or "(no group)"


def groups(check: dict) -> list[tuple[dict, list[dict]]]:
    """Each group the check fired for, with its episodes, by first opening."""
    found: dict[str, tuple[dict, list[dict]]] = {}
    for episode in sorted(check["episodes"], key=lambda e: e["opened"]["lsn"]):
        found.setdefault(episode["group_key"], (episode["group"], []))[1].append(episode)
    return list(found.values())


def history_strip(check: dict, width: int) -> str:
    """The check's history strip by LSN: a lane for the whole check, one per group
    (at most GROUP_LANES), its config changes as markers above them."""
    spans, lo, hi = history_spans(check)
    fired = groups(check)
    lanes = [("all groups", spans)] + [
        (_group_text(group), history_spans(check, episodes)[0])
        for group, episodes in fired[:GROUP_LANES]
    ]
    hidden = len(fired) - GROUP_LANES

    def x(lsn: int) -> float:
        return (lsn - lo) * width / max(hi - lo, 1)

    height = 14 + len(lanes) * (CAPTION + LANE + GAP) + (CAPTION if hidden > 0 else 0)
    parts = [
        f'<svg class="strip history" viewBox="0 0 {width} {height}" width="100%" role="img"'
        f' aria-labelledby="history-title" font-size="11">',
        f'<title id="history-title">{esc(check["name"])} by LSN {lo} to {hi - 1}'
        " (audit order: configs and quarantines in wall time, decisions in data time)</title>",
        defs(),
        f'<rect width="{width}" height="{height}" fill="{BACKGROUND}"/>',
    ]
    y = 14
    for caption, lane in lanes:
        parts.append(
            f'<text class="lane" x="2" y="{y + CAPTION - 2}" fill="{MUTED}">{esc(caption)}</text>'
        )
        y += CAPTION
        for span in lane:
            x0 = x(span.start)
            parts.append(segment(span.kind, x0, y, x(span.end) - x0, LANE, span.title))
        y += LANE + GAP
    if hidden > 0:
        parts.append(
            f'<text class="lane" x="2" y="{y + CAPTION - 2}" fill="{MUTED}">'
            f"+{hidden} more groups (their episodes are listed below)</text>"
        )
    for row in check["facts"]:
        if row["kind"] == "config_applied":
            runs = ", ".join(row["identities"]) or "nothing"
            title = f"config: runs {runs} · LSN {row['lsn']} · {when(row['at'], row['clock'])}"
            parts.append(
                f'<g class="mark change"><title>{esc(title)}</title>'
                f'<text x="{_n(x(row["lsn"]) - 3)}" y="12" fill="{TEXT}">▲</text></g>'
            )
    parts.append("</svg>")
    return "".join(parts)


def own_axis(check: dict) -> dict:
    """`check` with its `lsn` at the last LSN its own facts reach: a strip drawn
    from it ends where the check's own history does, not at the shard's
    newest entry.

    Why: the shard page's strips are re-sent only when an entry touches their
    check (fragments.py, `delta_fragments`), and a live page must read as a
    fresh render after every delta. An axis to the shard's LSN would move on
    every entry of every other check (a leader change, a delivery). Options
    were re-sending every strip on every entry (each delta as large as the
    checks table) or this: the last segment runs to the check's last fact,
    and its state is the state now, since nothing of the check happened
    after it.
    """
    lsns = [p["from"] for p in check["periods"]] + [
        p["to"] for p in check["periods"] if p["to"] is not None
    ]
    lsns += [e["opened"]["lsn"] for e in check["episodes"]]
    lsns += [e["closed"]["lsn"] for e in check["episodes"] if e["closed"] is not None]
    lsns += [row["lsn"] for row in check["facts"]]
    return {**check, "lsn": max(lsns, default=check["lsn"])}


ROW_HEIGHT = 16


def row_strip(check: dict, width: int, episodes: list[dict] | None = None) -> str:
    """A row's history strip: one lane, the check's (or, with `episodes`, one
    group's) state by LSN from its first fact to its last, `width` wide. Its
    last segment is the state now (`history_spans`); its title says the axis
    is audit order."""
    spans, lo, hi = history_spans(check, episodes)

    def x(lsn: int) -> float:
        return (lsn - lo) * width / max(hi - lo, 1)

    parts = [
        # Drawn at most at its own size (shard.css): scaled to a wide cell,
        # a 16-unit band became a block a third of the row's height tall.
        f'<svg class="strip row" viewBox="0 0 {width} {ROW_HEIGHT}" width="100%" role="img"'
        f' font-size="11"><title>by LSN {lo} to {hi - 1}: audit order, no clock</title>',
        defs(),
    ]
    for span in spans:
        x0 = x(span.start)
        parts.append(segment(span.kind, x0, 0, x(span.end) - x0, ROW_HEIGHT, span.title))
    parts.append("</svg>")
    return "".join(parts)
