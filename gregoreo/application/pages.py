"""The shard explorer's static pages: an alert's episode and a check, each as of
the LSN it was rendered at (the status page, live, is fragments.py's). Each
answers one question (docs/adr/0045, the status board):

- an alert (`episode_page`): why did it happen, and who knows? Its state
  as badges, its cards (why, status, who knows: alert_cards.py), a
  chart fitted to the episode (`fitted`) in a wide and a phone layout, its
  time strip, the check's machine around each edge as a marble diagram
  (marbles.py), and its episode timeline beside its versions' definitions;
- a check (`check_page`): how is it behaving? Its state as a badge with its
  open alerts' count, a row per series it fired for (state, history strip),
  its episodes (open ones first, runs of resolved ones of one series
  collapsed), its definitions collapsed, its own facts newest first.

Pure functions, dicts in and HTML out, every value through `esc`, built
from page_parts.py's parts so a fact, a badge and a link read the same on
every page.

Why these pages are not live: each is the evidence as of one LSN, and its
header says which; a reader reloads for a newer one. Options were a stream
per page (a second kind of delta, for pages read once) or this. An open
episode's page only says when a newer fact of its check has landed (its
newer facts indicator, `episode_page`).
"""

import itertools
from collections.abc import Collection, Mapping, Sequence

from gregoreo.application.alert_cards import (
    definition_html,
    episode_state,
    episode_timeline,
    identity_title,
    opening_threshold,
    status,
    versions,
    who_knows,
    why,
)
from gregoreo.application.fact_text import title, words
from gregoreo.application.facts import Json
from gregoreo.application.fragments import stream_url
from gregoreo.application.marbles import diagrams
from gregoreo.application.page_parts import (
    BARE,
    PAGE_ROWS,
    Assets,
    age_html,
    alert_href,
    badge,
    check_href,
    document,
    duration_text,
    fact_id,
    fact_row,
    firing_html,
    group_text,
    header,
    icon,
    page_count,
    pager,
    path,
    screen_text,
    time_html,
)
from gregoreo.application.row_strips import reach, row_strip
from gregoreo.application.status_json import series_text
from gregoreo.application.strips import (
    episode_strip,
    groups,
    history_spans,
    placed,
    version_spans,
)
from gregoreo.application.svg import chart_svg, defs, esc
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


def _definitions(definitions: Json) -> str:
    """Each definition, collapsed: its identity on the line that opens it (the
    version cut, whole in the title), the JSON inside."""
    items = []
    for identity, entry in definitions.items():
        items.append(
            f'<li><details><summary title="{esc(identity_title(identity, entry))}">'
            f"{icon('settings')}"
            f"{esc(screen_text(identity))}</summary>{definition_html(entry)}</details></li>"
        )
    return (
        f'<section id="definitions"><h2>definitions · {len(items)}</h2>'
        f'<ul class="defs">{"".join(items)}</ul></section>'
    )


def _as_of(assets: Assets, lsn: int, newer: str = "") -> str:
    return header(assets, f'<span class="sub">as of LSN {esc(lsn)}</span>{newer}')


# The alert page.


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
    threshold = opening_threshold(evidence)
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
    records one), its decision dots (inputs with a finite value) and, by
    each dot's time, what the readout's label says of its decision."""
    facts = placed(evidence)
    thresholds = []
    for band in version_spans(evidence, facts, end):
        definition = evidence["definitions"].get(band.kind, {}).get("definition")
        value = None if definition is None else definition.get("threshold")
        if isinstance(value, int | float) and not isinstance(value, bool):
            thresholds.append(
                (band.start, band.end, float(value), f"{band.kind}: threshold {value}")
            )
    decided = [
        (s, row)
        for _, row in facts
        if row["kind"] == "transition"
        for s in row["inputs"]
        if isinstance(s["value"], int | float)
    ]
    markers = [
        (s["timestamp"], float(s["value"]), row["to"], f"{title(row)} · {words(row)}")
        for s, row in decided
    ]
    # The label's decision line: the transition, its fact and its cause, as
    # the fact's own row says them (an arrow drawn, not typed).
    decisions = {
        s["timestamp"]: f"{row['from'].upper()} → {row['to'].upper()} ({row['cause']})"
        f" · LSN {row['lsn']}"
        for s, row in decided
    }
    closed = evidence["closed"]
    until = end if closed is None or closed["clock"] != "data" else closed["at"]
    return thresholds, markers, decisions, (evidence["opened"]["at"], until)


def _charts(evidence: Json, chart: Json, start: int, end: int) -> str:
    """The chart twice, laid out for a wide screen and for a phone (shard.css
    shows one): one picture scaled to a phone has unreadable text."""
    window = {**chart, "start": start, "end": end}
    window["points"] = [p for p in chart["points"] if start <= p[0] < end]
    thresholds, markers, decisions, shade = _chart_marks(evidence, end)
    marks = {"thresholds": thresholds, "markers": markers, "decisions": decisions, "shade": shade}
    marks["open_end"] = evidence["closed"] is None
    wide = chart_svg(window, CHART_WIDTH, CHART_HEIGHT, ident="chart-wide", **marks)
    narrow = chart_svg(window, PHONE_WIDTH, PHONE_HEIGHT, ident="chart-narrow", **marks)
    # The axis' zone, once, under both layouts: on the last tick's label a
    # phone's axis has no room for " UTC+01:00" (static/zone.js says it in
    # the zone chosen, at the chart's start: a chart spans minutes).
    return (
        f'<section id="chart"><div class="wide">{wide}</div>'
        f'<div class="narrow">{narrow}</div>'
        f'<p class="sub">time axis in <span data-zone-at="{start}">UTC</span></p></section>'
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
    # The hatches once, in an SVG of their own that both layouts use: each
    # strip writing its own gave the page every hatch's id twice, and one
    # layout's is `display: none`, where a browser may not resolve a pattern.
    wide, narrow = (
        episode_strip(evidence, start, end, w, versions=versions, ident=ident, hatches=False)
        for w, ident in ((CHART_WIDTH, "strip-wide"), (PHONE_WIDTH, "strip-narrow"))
    )
    # No legend: each segment and each event icon names itself, in its own
    # title (its tooltip and its accessible name). A legend under the strip
    # said again what those titles say, and pushed the page down by two
    # rows; the cost: an icon's meaning is read by pointing at it.
    return (
        f'<section id="strip"><svg class="hatches" width="0" height="0" aria-hidden="true">'
        f'{defs()}</svg><div class="wide">{wide}</div><div class="narrow">{narrow}</div></section>'
    )


def episode_page(
    evidence: Json,
    chart: Json,
    assets: Assets = BARE,
    *,
    decisions: Mapping[int, tuple[int, int]] = {},
    newest: int | None = None,
    lead: Sequence[Sequence[object]] = (),
    stream: str | None = None,
) -> str:
    """An alert's episode: why it fired, who knows, what happened to it.

    By keyword, as `query` gives them: `decisions`, its series' other
    decisions by data time (marbles.py's `decisions_of`), for the diagram's
    neighbours; `newest`, the newest sample time the log holds, where an
    open episode's chart ends (left out: the chart answer's own end, which
    may reach past the log's newest sample, `fitted`); `lead`, the series'
    samples before the chart's window (chart.py's `lead_window`), where a
    diagram's wait may begin. Left out, a diagram that needs them is not
    drawn (marbles.py, the honesty guard). `stream`: the stream position
    (an event id) as of the evidence, from which an open episode's page
    listens for newer facts; left out, it opens no stream.

    The newer facts indicator: the page is the evidence as of one LSN, and
    an open episode goes on. Its page listens to the status page's stream
    (`/events`) from where it was rendered, and the script (static/shard.js)
    shows "newer facts · reload", a link to the page itself, once a delta
    names a fact of its episode (`data-fact-check` its check, and
    `data-fact-group` its group key, or none for a fact of every episode
    of the check). Nothing on the page is swapped live: every card stays
    as of the LSN the header names, and a reader reloads for a newer one.
    Options were patching the page's cards live (a second kind of delta,
    rendered per page and per follower) or no sign at all (an open page
    goes stale without a word). A closed episode's facts are all in: its
    page opens no stream."""
    href = alert_href(evidence["check"], evidence["group_key"], evidence["opened"]["lsn"])
    # The path is the heading: status, the check, the group, then the h1,
    # which names the episode by its opening and its state. The check is
    # named once above the chart, as a crumb, and the opening's time once,
    # in the h1 (there is no since card to say it again). A check that
    # groups nothing has one group, no labels: its crumb, "(one group)",
    # took a phone's whole line to say nothing, so there is none.
    opened = evidence["opened"]
    group = (
        [
            f'<span class="group" title="{esc(evidence["identity"])}">'
            f"{esc(screen_text(group_text(evidence['group'])))}</span>"
        ]
        if evidence["group"]
        else []
    )
    heading = path(
        f'<a href="{esc(check_href(evidence["check"]))}">{esc(evidence["check"])}</a>',
        *group,
        current=time_html(opened["at"], opened["clock"])
        + "".join(badge(state) for state in episode_state(evidence)),
    )
    live = stream is not None and evidence["closed"] is None
    # A polite live region: shown, it is announced when a screen reader is
    # idle, never interrupting; hidden, it is silent.
    newer = (
        f'<span id="newer-facts" hidden role="status" aria-live="polite"'
        f' data-check="{esc(evidence["check"])}" data-group="{esc(evidence["group_key"])}">'
        f'<a href="{esc(href)}">newer facts · reload</a></span>'
        if live
        else ""
    )
    # The stream's one listener hands its deltas to no swap. An `sse-swap`
    # element's message goes to htmx's swap, and `hx-swap="none"` stops only
    # the main swap, not the message's out-of-band ones: a delta is the
    # status page's, its trim deletes `<li id="f-<lsn>-<index>">` rows, and this
    # page's episode timeline uses those ids, so an open page lost a fact
    # row. An `hx-trigger="sse:delta"` element with no request attribute
    # gets the message as events only (`htmx:sseMessage`, which the script
    # reads) and swaps nothing. Options were the script cancelling
    # htmx:sseBeforeMessage here (the page then one script error from the
    # swap), a second event name for alert pages (a second renderer per
    # follower) or this.
    listener = '<div hx-trigger="sse:delta" hidden></div>' if live else ""
    start, end = fitted(evidence, chart, newest)
    body = (
        _as_of(assets, evidence["lsn"], newer)
        + '<main class="alert">'
        + heading
        + '<div class="cards">'
        f"{why(evidence, href)}"
        f"{status(evidence, href, newest)}{who_knows(evidence, href)}</div>"
        f"{_charts(evidence, chart, start, end)}"
        f"{_strips(evidence, start, end)}"
        # The marble diagrams stay full width, between the chart and the two
        # columns; under them, what happened beside what it was checked by.
        f'<section id="marbles"><h2>the check, sample by sample</h2>'
        f"{diagrams(evidence, [*lead, *chart['points']], decisions)}</section>"
        f'<div class="columns"><div class="column">{episode_timeline(evidence)}</div>'
        f'<div class="column">{versions(evidence)}</div></div></main>{listener}'
    )
    attrs = f' hx-ext="sse" sse-connect="{esc(stream_url(stream))}"' if live else ""
    return document(
        f"{evidence['check']} · gregoreo",
        body,
        assets,
        live=attrs,
        scripts=(assets.chart,),
        newest=newest,
    )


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


def _series(check: Json) -> list[tuple[Json, list[Json]]]:
    """The series the check fired for, with their episodes: those with an
    open episode first, then by their last change, newest first, ties by
    group key. By first opening (the order `groups` gives), a series firing
    now sat below every quiet one that fired before it."""
    return sorted(
        groups(check),
        key=lambda found: (
            all(e["closed"] is not None for e in found[1]),
            -_last_change(found[1]),
            found[1][0]["group_key"],
        ),
    )


def _series_rows(check: Json, newest: int, number: int, href: str) -> str:
    """A row per series the check fired for, page `number` of them: its
    state (its strip's last segment) and for how long (its age: from its
    last edge to `newest`, in data time), whether it flaps, and its history
    strip, on the axis every row shares (from the check's first fact to the
    answer's LSN). Only the page's rows are drawn: a strip each."""
    rows = []
    axis = (reach(check)[0], check["lsn"] + 1)
    every = _series(check)
    for group, episodes in every[(number - 1) * PAGE_ROWS : number * PAGE_ROWS]:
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
    return (
        f'<section id="series"><h2>series · {len(every)}</h2>{body}'
        f"{pager('series', len(every), number, href)}</section>"
    )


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


def _episodes(
    check: Json, owed: Collection[tuple[str, int]], newest: int | None, number: int, href: str
) -> str:
    """Page `number` of the episodes: open ones first, then closed ones by
    their closing, newest first, across every series; a run of EPISODE_RUN
    or more closed ones of one series, next to each other on the page, is
    one line that opens to them all.

    Closed by their closing's LSN, not its time: a closing by a sample is
    on the data clock and one by a config's removal on the wall clock, two
    times that do not compare; the log's order is the order they were
    decided in. Why one order across series and not each series' run: the
    list then reads as time, newest first, and a page boundary falls at one
    place; a series' run gives way where another's closing falls between."""
    frozen = check["section"] == "quarantined"

    def row(e: Json) -> str:
        return _episode(check, e, frozen, (e["group_key"], e["opened"]["lsn"]) in owed, newest)

    every = [e for e in check["episodes"] if e["closed"] is None] + sorted(
        (e for e in check["episodes"] if e["closed"] is not None),
        key=lambda e: e["closed"]["lsn"],
        reverse=True,
    )
    items = []
    shown = every[(number - 1) * PAGE_ROWS : number * PAGE_ROWS]
    for (_, done), run in itertools.groupby(
        shown, key=lambda e: (e["group_key"], e["closed"] is not None)
    ):
        closed = list(run)
        lines = [row(e) for e in closed]
        if done and len(closed) >= EPISODE_RUN:
            first, last = closed[-1]["opened"], closed[0]["opened"]
            lines = [
                f'<li class="run"><details><summary>{badge("resolved")}'
                f'<div class="name">{esc(screen_text(group_text(closed[0]["group"])))}'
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
    return (
        f'<section id="episodes"><h2>episodes · {len(every)}</h2>{body}'
        f"{pager('episodes', len(every), number, href)}</section>"
    )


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
    return f'<p class="sub">{esc(said)}</p>'


def check_page(
    check: Json,
    assets: Assets = BARE,
    *,
    newest: int | None = None,
    owed: Collection[tuple[str, int]] = frozenset(),
    pages: Mapping[str, int] = {},
) -> str | None:
    """A check: its state, its series, its episodes, its definitions and its own
    facts, newest first (each with its id, `f-LSN`, which the status page's
    quarantine banner links to). `newest`: the newest sample time the log
    holds, where the series' ages and open episodes' FIRING end (left out:
    the check's own last data-time edge, and no FIRING for an open one).
    `owed`: (group key, opening LSN) of its episodes with a decision owed (the
    view's `owed_episodes`), each marked not sent. `pages`: the page shown
    of each list that grows with history, by its parameter (`series_page`,
    `episodes_page`, `facts_page`), from 1 (PAGE_ROWS rows a page; 1 when
    left out); None where one is past its list's last page.

    The definitions are not paged: they grow only with this check's own
    config versions (a changed definition is a new check, ADR 0026, so a
    version per edit of its file), not with its history."""
    rows = {
        "series_page": len(groups(check)),
        "episodes_page": len(check["episodes"]),
        "facts_page": len(check["facts"]),
    }
    shown = {name: pages.get(name, 1) for name in rows}
    if any(shown[name] > page_count(count) for name, count in rows.items()):
        return None
    base = check_href(check["name"])
    base += "&" if "?" in base else "?"

    def href(name: str) -> str:
        # Each pager's links keep the other lists' pages: a link is the page.
        kept = "".join(f"{other}={n}&" for other, n in shown.items() if other != name)
        return f"{base}{kept}{name}="

    first = (shown["facts_page"] - 1) * PAGE_ROWS
    facts = list(reversed(check["facts"]))[first : first + PAGE_ROWS]
    state, count = check_state(check)
    runs = check["live_identity"] or "no config runs it"
    episodes = check["episodes"]
    now = max((_last_change([e]) for e in episodes), default=0)
    now = max(newest or 0, now)
    body = (
        _as_of(assets, check["lsn"])
        + '<main class="check">'
        + path(
            current=f'<span class="name" title="{esc(runs)}">{esc(check["name"])}</span>'
            f"{badge(state, count if state == 'firing' else None)}"
        )
        # The summary under the path, not in its last crumb: a crumb is never
        # broken (shard.css), and with the summary in it no phone held it.
        + summary(check)
        # Two columns where the screen holds both (shard.css, `.columns`):
        # what the check is doing, then what it is and what it did.
        + f'<div class="columns"><div class="column">'
        f"{_series_rows(check, now, shown['series_page'], href('series_page'))}"
        f"{_episodes(check, owed, newest, shown['episodes_page'], href('episodes_page'))}</div>"
        f'<div class="column">{_definitions(check["definitions"])}'
        f'<section id="audit"><h2>facts · {rows["facts_page"]}</h2><ol class="facts">'
        + "".join(fact_row(row, fact_id(row["lsn"], row["position"]["index"])) for row in facts)
        + f"</ol>{pager('facts', rows['facts_page'], shown['facts_page'], href('facts_page'))}"
        "</section></div></div></main>"
    )
    return document(f"{check['name']} · gregoreo", body, assets, newest=newest)


# A page's wrong address.


def wrong_address_page(heading: str, said: str, assets: Assets = BARE) -> str:
    """A page route's answer to an address it has no page for: `heading`
    ("not found", "bad address") and `said`, what is wrong, its path
    leading back to the status page.

    Why a page and not the API's JSON: a stale link from a chat lands here,
    in a browser, and `{"error": ...}` is a dead end there. The API routes
    stay JSON; the status is the same either way."""
    body = header(assets, "") + (
        f'<main>{path(current=esc(heading))}<p class="none">{esc(said)}</p></main>'
    )
    return document(f"{heading} · gregoreo", body, assets)
