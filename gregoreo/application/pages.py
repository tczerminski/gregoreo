"""The shard explorer's static pages: an alert's episode and a check, each as of
the LSN it was rendered at (the status page, live, is fragments.py's). Each
answers one question (docs/adr/0045, the status board):

- an alert (`episode_page`): why did it happen, and who knows? Its state
  as badges, a card (why, since, who knows, which check), a chart fitted to
  the episode (`fitted`) in a wide and a phone layout, its time strip, the
  check's machine around each edge as a marble diagram (marbles.py), and
  its facts in audit order;
- a check (`check_page`): how is it behaving? Its state as a badge with its
  open alerts' count, a row per series it fired for (state, history strip),
  its episodes (open ones first, runs of resolved ones of one series
  collapsed), its definitions collapsed, its own facts newest first.

Pure functions, dicts in and HTML out, every value through `esc`, built
from page_parts.py's parts so a fact, a badge and a link read the same on
every page.

Why these pages are not live: each is the evidence as of one LSN, and its
header says which; a reader reloads for a newer one. Options were a stream
per page (a second kind of delta, for pages read once) or this.
"""

import json
from collections.abc import Collection, Mapping, Sequence

from gregoreo.application.fact_text import title, words
from gregoreo.application.facts import Json
from gregoreo.application.marbles import diagrams
from gregoreo.application.page_parts import (
    BARE,
    Assets,
    age_html,
    alert_href,
    badge,
    check_href,
    document,
    duration_text,
    fact_row,
    firing_html,
    group_text,
    header,
    icon,
    screen_text,
    time_html,
)
from gregoreo.application.row_strips import reach, row_strip
from gregoreo.application.status_json import series_text
from gregoreo.application.strips import (
    EVENT_WORDS,
    episode_strip,
    events,
    groups,
    history_spans,
    placed,
    state_spans,
    version_spans,
)
from gregoreo.application.svg import chart_svg, esc
from gregoreo.domain.labels import Labels

CHART_WIDTH = 800
CHART_HEIGHT = 220
PHONE_WIDTH = 343
"""The phone layout's chart width: a 375 px screen less the body's padding.
Drawn at its own width, its 11-unit text is 11 px on that screen; the wide
chart scaled down to it would be 5 px."""
PHONE_HEIGHT = 180
ROW_STRIP = 240
"""A series row's history strip, in its own units: stretched to its cell's width."""
EPISODE_RUN = 3
"""Resolved episodes of one series shown as one collapsed line from this many:
two read as two lines; past that, a flapping series fills the page."""
STATES = ("ok", "pending", "firing", "resolving", "frozen", "removed", "dead")
"""The legend's order: the automaton's, then what holds or ends it."""


def _definitions(definitions: Json) -> str:
    """Each definition, collapsed: its identity on the line that opens it (the
    version cut, whole in the title), the JSON inside."""
    items = []
    for identity, entry in definitions.items():
        if entry["definition"] is None:
            body = f'<p class="note" data-empty="">{esc(entry["note"])}</p>'
        else:
            text = json.dumps(entry["definition"], indent=2, ensure_ascii=False)
            body = f'<pre>{esc(text)}</pre><div class="sub">{esc(entry["source"])}</div>'
        items.append(
            f'<li><details><summary title="{esc(identity)}">{icon("settings")}'
            f"{esc(screen_text(identity))}</summary>{body}</details></li>"
        )
    return (
        f'<section id="definitions"><h2>definitions · {len(items)}</h2>'
        f'<ul class="defs">{"".join(items)}</ul></section>'
    )


def _as_of(assets: Assets, lsn: int) -> str:
    return header(assets, f'<span class="sub">as of LSN {esc(lsn)}</span>')


def _breadcrumb(*crumbs: str) -> str:
    """The way back, above the page's heading: "Status", then each page above
    this one, each a link (HTML), then this page, `aria-current`. Why: the
    header's "← shard" was small, muted and one level only; a trail says
    where the page sits and leads to each level above it."""
    *above, here = crumbs
    items = "".join(f"<li>{crumb}</li>" for crumb in above)
    return (
        f'<nav aria-label="breadcrumb"><ol class="crumbs"><li><a href="/">Status</a></li>'
        f'{items}<li aria-current="page">{here}</li></ol></nav>'
    )


# The alert page.


def episode_state(evidence: Json) -> list[str]:
    """The episode's badges: FIRING while open (FROZEN beside it while a
    quarantine holds it now), or how it closed: resolved, or removed. Never
    OK: OK is a check's state, and a closed alert is not a check."""
    closed = evidence["closed"]
    frozen = evidence["frozen_since"]
    if closed is None:
        held = frozen is not None and frozen["until"] is None
        return ["firing"] + (["frozen"] if held else [])
    return ["removed" if closed["cause"] == "removed" else "resolved"]


def _threshold(evidence: Json) -> float | None:
    definition = evidence["definitions"].get(evidence["opened"]["identity"], {}).get("definition")
    value = None if definition is None else definition.get("threshold")
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def fitted(evidence: Json, chart: Json, newest: int | None = None) -> tuple[int, int]:
    """The chart's window, fitted to the episode: [start, end) of data time.

    The chart answer (chart.py) reaches minutes back and to the newest
    sample, so a five-second episode would be a sliver of a ten-minute
    picture. Fitted: the episode's length D (to its closing, or to the
    newest sample while open), a lead-in back to where the wait began (the
    last sample at or below the threshold) and at least D/2 and a second,
    and a tail of D/2 (a second at least) past the closing; an open
    episode's ends at the newest sample the log holds (`newest`; the
    answer's end, which may reach past it, when not given). Never past the
    answer's own window. An episode closed by a removal (no data time) keeps the
    answer's window: there is no closing to fit to.
    """
    opened, closed = evidence["opened"]["at"], evidence["closed"]
    if closed is not None and closed["clock"] != "data":
        return chart["start"], chart["end"]
    now = chart["end"] - 1 if newest is None else newest
    until = now if closed is None else closed["at"]
    lasted = until - opened
    threshold = _threshold(evidence)
    waits = [
        t
        for t, v in chart["points"]
        if t < opened and isinstance(v, int | float) and threshold is not None and v <= threshold
    ]
    lead = max([lasted // 2, 1_000] + [opened - t for t in waits[-1:]])
    end = now + 1 if closed is None else min(until + max(lasted // 2, 1_000), chart["end"])
    return max(opened - lead, chart["start"]), end


def _chart_marks(evidence: Json, end: int):
    """The chart's threshold lines (per version band, when its definition
    records one) and its decision dots (inputs with a finite value)."""
    facts = placed(evidence)
    thresholds = []
    for band in version_spans(evidence, facts, end):
        definition = evidence["definitions"].get(band.kind, {}).get("definition")
        value = None if definition is None else definition.get("threshold")
        if isinstance(value, int | float) and not isinstance(value, bool):
            thresholds.append(
                (band.start, band.end, float(value), f"{band.kind}: threshold {value}")
            )
    markers = [
        (s["timestamp"], float(s["value"]), row["to"], f"{title(row)} · {words(row)}")
        for _, row in facts
        if row["kind"] == "transition"
        for s in row["inputs"]
        if isinstance(s["value"], int | float)
    ]
    closed = evidence["closed"]
    until = end if closed is None or closed["clock"] != "data" else closed["at"]
    return thresholds, markers, (evidence["opened"]["at"], until)


def _charts(evidence: Json, chart: Json, start: int, end: int) -> str:
    """The chart twice, laid out for a wide screen and for a phone (shard.css
    shows one): one picture scaled to a phone has unreadable text."""
    window = {**chart, "start": start, "end": end}
    window["points"] = [p for p in chart["points"] if start <= p[0] < end]
    thresholds, markers, shade = _chart_marks(evidence, end)
    marks = {"thresholds": thresholds, "markers": markers, "shade": shade}
    marks["open_end"] = evidence["closed"] is None
    wide = chart_svg(window, CHART_WIDTH, CHART_HEIGHT, ident="chart-wide", **marks)
    narrow = chart_svg(window, PHONE_WIDTH, PHONE_HEIGHT, ident="chart-narrow", **marks)
    return (
        f'<section id="chart"><div class="wide">{wide}</div>'
        f'<div class="narrow">{narrow}</div></section>'
    )


def _changed_inside(evidence: Json, start: int, end: int) -> bool:
    """Whether a config changed the episode's version inside [start, end): the
    only case its strip draws a version lane. Two definitions known is not
    enough (one may be the identity before the window)."""
    return any(
        start <= t < end
        for t, row in placed(evidence)
        if row["kind"] == "config_applied"
        and row.get("change") is not None
        and row["change"]["from"] != row["change"]["to"]
    )


def _strips(evidence: Json, start: int, end: int) -> str:
    """The time strip under each layout of the chart, on its plot's edges: the
    wide one under the wide chart, the phone's (its text 11 px on a phone)
    under the phone's."""
    versions = _changed_inside(evidence, start, end)
    wide = episode_strip(evidence, start, end, CHART_WIDTH, versions=versions, ident="strip-wide")
    narrow = episode_strip(
        evidence, start, end, PHONE_WIDTH, versions=versions, ident="strip-narrow"
    )
    return (
        f'<section id="strip"><div class="wide">{wide}</div><div class="narrow">{narrow}</div>'
        f"{_legend(evidence, start, end)}</section>"
    )


def _legend(evidence: Json, start: int, end: int) -> str:
    """The badges of exactly the states the strip draws, and the icons of
    exactly the events it draws, each with its word: two groups, states then
    events, so a reader sees which kind each item is, and each item whole
    (shard.css). Never an empty group: a strip draws at least one state, and
    the transition that opened the episode is an event."""
    facts = placed(evidence)
    drawn = {span.kind for span in state_spans(evidence, facts, start, end)}
    shown = "".join(badge(state) for state in STATES if state in drawn)
    marked = dict.fromkeys(symbol for _, symbol, _, _, _ in events(evidence, facts, {}))
    items = "".join(
        f'<span data-icon="{esc(symbol)}">{icon(symbol)}'
        f"{esc(EVENT_WORDS.get(symbol, 'decision'))}</span>"
        for symbol in marked
    )
    return (
        f'<div class="legend" data-legend=""><div data-legend-group="states">{shown}</div>'
        f'<div data-legend-group="events">{items}</div></div>'
    )


def _why(evidence: Json, page: str) -> str:
    """Why it opened: its decision's LSN, and each deciding value against the
    threshold."""
    opened = evidence["opened"]
    threshold = _threshold(evidence)
    values = [
        f"{sample['value']} > {threshold:g}" if threshold is not None else str(sample["value"])
        for sample in opened["inputs"]
    ]
    said = "".join(f'<div class="v">{esc(v)}</div>' for v in values) or (
        f'<div class="v">{esc(opened["cause"])}</div>'
    )
    return (
        f'<div class="card" data-card="why"><h2>why</h2>{said}'
        f'<a href="{esc(page)}#d-{esc(opened["lsn"])}">LSN {esc(opened["lsn"])}</a></div>'
    )


def _since(evidence: Json, newest: int | None) -> str:
    opened, closed = evidence["opened"], evidence["closed"]
    until = (
        ""
        if closed is None
        else f'<div class="v">until {time_html(closed["at"], closed["clock"])}</div>'
    )
    return (
        f'<div class="card" data-card="since"><h2>since</h2>'
        f'<div class="v">{time_html(opened["at"], opened["clock"])}'
        f" {firing_html(opened, closed, newest)}</div>{until}</div>"
    )


def _who_knows(evidence: Json, page: str) -> str:
    """Who was told, and when (each delivery, its wall time); or that its
    decisions were not sent, since the first that waits, and the failing
    delivery's fact."""
    told = [
        f'<div class="v" title="{esc(words({**d, "kind": "delivery"}))}">{icon("mail")}'
        f"{esc(d['recipient'])} · {esc(d['channel'])} {time_html(d['at'], d['clock'])}</div>"
        for d in evidence["deliveries"]
    ]
    blocked = evidence["blocked_by"]
    if blocked is not None:
        first = next(row for row in evidence["facts"] if row["lsn"] in blocked["decisions"])
        told.append(
            f'<div class="v no">not sent ✗ {time_html(first["at"], first["clock"])}'
            f' · <a href="{esc(page)}#d-{esc(first["lsn"])}">LSN {esc(blocked["fact"])}</a></div>'
        )
    body = "".join(told) or f'<div class="v">{icon("bell-off")}nobody</div>'
    return f'<div class="card" data-card="who-knows"><h2>who knows</h2>{body}</div>'


def _check_card(evidence: Json) -> str:
    return (
        f'<div class="card" data-card="check"><h2>check</h2>'
        f'<a href="{esc(check_href(evidence["check"]))}" title="{esc(evidence["identity"])}">'
        f"{esc(evidence['check'])}</a></div>"
    )


def _fact(row: Json) -> str:
    # A decision's row is where the marble diagram's decisions link to.
    return fact_row(row, f"d-{row['lsn']}" if row["kind"] == "transition" else None)


def episode_page(
    evidence: Json,
    chart: Json,
    assets: Assets = BARE,
    *,
    decisions: Mapping[int, tuple[int, int]] = {},
    newest: int | None = None,
    lead: Sequence[Sequence[object]] = (),
) -> str:
    """An alert's episode: why it fired, who knows, what happened to it.

    By keyword, as `query` gives them: `decisions`, its series' other
    decisions by data time (marbles.py's `decisions_of`), for the diagram's
    neighbours; `newest`, the newest sample time the log holds, where an
    open episode's chart ends (left out: the chart answer's own end, which
    may reach past the log's newest sample, `fitted`); `lead`, the series'
    samples before the chart's window (chart.py's `lead_window`), where a
    diagram's wait may begin. Left out, a diagram that needs them is not
    drawn (marbles.py, the honesty guard)."""
    href = alert_href(evidence["check"], evidence["group_key"], evidence["opened"]["lsn"])
    heading = (
        f'<h1><span class="name" title="{esc(evidence["identity"])}">{esc(evidence["check"])}'
        f" · {esc(screen_text(group_text(evidence['group'])))}</span>"
        + "".join(badge(state) for state in episode_state(evidence))
        + "</h1>"
    )
    start, end = fitted(evidence, chart, newest)
    body = (
        _as_of(assets, evidence["lsn"])
        + '<main class="alert">'
        + _breadcrumb(
            f'<a href="{esc(check_href(evidence["check"]))}">{esc(evidence["check"])}</a>',
            time_html(evidence["opened"]["at"], evidence["opened"]["clock"]),
        )
        + f'{heading}<div class="cards">'
        f"{_why(evidence, href)}{_since(evidence, newest)}"
        f"{_who_knows(evidence, href)}{_check_card(evidence)}</div>"
        f"{_charts(evidence, chart, start, end)}"
        f"{_strips(evidence, start, end)}"
        f'<section id="marbles"><h2>the check, sample by sample</h2>'
        f"{diagrams(evidence, [*lead, *chart['points']], decisions)}</section>"
        f'<section id="facts"><h2>facts · {len(evidence["facts"])}</h2><ol class="facts">'
        + "".join(_fact(row) for row in evidence["facts"])
        + f"</ol></section>{_definitions(evidence['definitions'])}</main>"
    )
    return document(f"{evidence['check']} · gregoreo", body, assets, scripts=(assets.chart,))


# The check page.


def check_state(check: Json) -> tuple[str, int]:
    """The check's state and its open alerts: FROZEN while quarantined, dead
    when no config runs it, else FIRING with any open, else OK."""
    count = sum(1 for e in check["episodes"] if e["closed"] is None)
    section = check["section"]
    state = {"quarantined": "frozen", "dead": "dead"}.get(section, "firing" if count else "ok")
    return state, count


FLAP_WINDOW = 600_000
"""A series flaps when it opened FLAP_MIN episodes or more within this much
data time (ten minutes) up to its last opening."""
FLAP_MIN = 3


def _flapping(episodes: list[Json]) -> str:
    """`×N / 10 min` when the series opened FLAP_MIN or more episodes in the ten
    minutes of data time up to its last opening; an empty cell otherwise. Data
    time: openings are decided by samples (a config's announcement carries
    one too), and a backfill's ten minutes are its samples' own."""
    opened = [e["opened"]["at"] for e in episodes if e["opened"]["clock"] == "data"]
    recent = [t for t in opened if t >= max(opened, default=0) - FLAP_WINDOW]
    # The cell is there either way: the row's columns stay aligned.
    flaps = len(recent) >= FLAP_MIN
    said = f"×{len(recent)} / 10 min" if flaps else ""
    title = f' title="opened {len(recent)} times in 10 minutes of data time"' if flaps else ""
    return f'<div class="flap"{title}>{said}</div>'


def _last_change(episodes: list[Json]) -> int:
    """The data time of the series' last edge: its last opening, or its last
    closing by a sample."""
    ends = [e["opened"]["at"] for e in episodes]
    ends += [e["closed"]["at"] for e in episodes if e["closed"] and e["closed"]["clock"] == "data"]
    return max(ends)


def _series_rows(check: Json, newest: int) -> str:
    """A row per series the check fired for: its state (its strip's last
    segment) and for how long (its age: from its last edge to `newest`, in
    data time), whether it flaps, and its history strip, on the axis every
    row shares (from the check's first fact to the answer's LSN)."""
    rows = []
    axis = (reach(check)[0], check["lsn"] + 1)
    for group, episodes in groups(check):
        spans, _, _ = history_spans(check, episodes)
        state = spans[-1].kind
        key = episodes[0]["group_key"]
        rows.append(
            f'<li class="row" data-group="{esc(key)}" data-state="{esc(state)}"'
            f' title="{esc(group_text(group))}">'
            f'<div class="name">{esc(screen_text(group_text(group)))}</div>'
            f'<div class="state">{badge(state)}</div>'
            f'<div class="age">{age_html(_last_change(episodes), newest)}</div>'
            f"{_flapping(episodes)}"
            f'<div class="history">{row_strip(check, ROW_STRIP, axis, episodes)}</div></li>'
        )
    body = (
        f'<ul class="rows series">{"".join(rows)}</ul>'
        if rows
        else '<p class="none" data-empty="">no series fired</p>'
    )
    return f'<section id="series"><h2>series · {len(rows)}</h2>{body}</section>'


def _episode(check: Json, e: Json, frozen: bool, owed: bool, newest: int | None) -> str:
    """One episode: its state, its series, when it opened, how long it fired
    (else, on the wall clock, its LSNs), and ✗ while a decision of it is owed
    (`owed`: the view's count, open and closed episodes alike)."""
    opened, closed = e["opened"], e["closed"]
    href = alert_href(check["name"], e["group_key"], opened["lsn"])
    if closed is None:
        state = "frozen" if frozen else "firing"
    else:
        state = "removed" if closed["cause"] == "removed" else "resolved"
    lasted = firing_html(opened, closed, newest) or (
        "" if closed is None else esc(f"LSN {opened['lsn']} to {closed['lsn']}")
    )
    return (
        f'<li class="row" data-episode="{esc(opened["lsn"])}"'
        f'{' data-notified="no"' if owed else ""} title="{esc(title(opened))}'
        f' · {esc(e["identity"])}"><div class="state">{badge(state)}</div>'
        f'<div class="name"><a href="{esc(href)}">{esc(screen_text(group_text(e["group"])))}</a>'
        f'</div><div class="when">{time_html(opened["at"], opened["clock"])}</div>'
        f'<div class="lasted">{lasted}'
        f"{' <span class="told no">not sent ✗</span>' if owed else ''}</div></li>"
    )


def _each(closed: list[Json]) -> str:
    """How long each episode of a run lasted (`each 15s`, or its range), by
    data time: those closed by a sample only."""
    lasted = sorted(
        e["closed"]["at"] - e["opened"]["at"]
        for e in closed
        if e["opened"]["clock"] == e["closed"]["clock"] == "data"
    )
    said = " to ".join(dict.fromkeys(duration_text(ms) for ms in lasted[:1] + lasted[-1:]))
    return f'<div class="lasted">each {esc(said)}</div>' if said else ""


def _episodes(check: Json, owed: Collection[tuple[str, int]], newest: int | None) -> str:
    """Open episodes first, then each series' closed ones, newest first; a run
    of EPISODE_RUN or more of one series is one line that opens to them all."""
    frozen = check["section"] == "quarantined"

    def row(e: Json) -> str:
        return _episode(check, e, frozen, (e["group_key"], e["opened"]["lsn"]) in owed, newest)

    items = [row(e) for e in check["episodes"] if e["closed"] is None]
    for group, episodes in groups(check):
        closed = [e for e in reversed(episodes) if e["closed"] is not None]
        lines = [row(e) for e in closed]
        if len(closed) >= EPISODE_RUN:
            first, last = closed[-1]["opened"], closed[0]["opened"]
            lines = [
                f'<li class="run"><details><summary>{badge("resolved")}'
                f'<div class="name">{esc(screen_text(group_text(group)))}'
                f" <b>×{len(closed)}</b></div>"
                f'<div class="when">{time_html(first["at"], first["clock"])} –'
                f" {time_html(last['at'], last['clock'])}</div>{_each(closed)}</summary>"
                f'<ol class="rows">{"".join(lines)}</ol></details></li>'
            ]
        items += lines
    body = (
        f'<ol class="rows episodes">{"".join(items)}</ol>'
        if items
        else '<p class="none" data-empty="">no episodes</p>'
    )
    return f'<section id="episodes"><h2>episodes · {len(check["episodes"])}</h2>{body}</section>'


def summary(check: Json) -> str:
    """What the check watches, in a check file's terms: `> 0.9 on temp, per
    host`, from its newest recorded threshold definition; nothing for
    another type or none recorded."""
    found = [
        entry["definition"]
        for entry in check["definitions"].values()
        if (entry["definition"] or {}).get("type") == "threshold"
    ]
    if not found:
        return ""
    definition = found[-1]
    selector = series_text(Labels.of(definition["matcher"]))
    per = ", ".join(definition.get("independent_by") or ())
    said = f"> {float(definition['threshold']):g} on {selector}" + (f", per {per}" if per else "")
    return f'<span class="sub">{esc(said)}</span>'


def check_page(
    check: Json,
    assets: Assets = BARE,
    *,
    newest: int | None = None,
    owed: Collection[tuple[str, int]] = frozenset(),
) -> str:
    """A check: its state, its series, its episodes, its definitions and its own
    facts, newest first (each with its id, `f-LSN`, which the status page's
    quarantine banner links to). `newest`: the newest sample time the log
    holds, where the series' ages and open episodes' FIRING end (left out:
    the check's own last data-time edge, and no FIRING for an open one).
    `owed`: (group key, opening LSN) of its episodes with a decision owed (the
    view's `owed_episodes`), each marked not sent."""
    state, count = check_state(check)
    runs = check["live_identity"] or "no config runs it"
    episodes = check["episodes"]
    now = max((_last_change([e]) for e in episodes), default=0)
    now = max(newest or 0, now)
    body = (
        _as_of(assets, check["lsn"])
        + '<main class="check">'
        + _breadcrumb(esc(check["name"]))
        + f'<h1><span class="name" title="{esc(runs)}">'
        f"{esc(check['name'])}</span>{badge(state, count if state == 'firing' else None)}"
        f"{summary(check)}</h1>"
        # Two columns where the screen holds both (shard.css, `.columns`):
        # what the check is doing, then what it is and what it did.
        f'<div class="columns"><div class="column">{_series_rows(check, now)}'
        f"{_episodes(check, owed, newest)}</div>"
        f'<div class="column">{_definitions(check["definitions"])}'
        f'<section id="audit"><h2>facts · {len(check["facts"])}</h2><ol class="facts">'
        + "".join(fact_row(row, f"f-{row['lsn']}") for row in reversed(check["facts"]))
        + "</ol></section></div></div></main>"
    )
    return document(f"{check['name']} · gregoreo", body, assets)
