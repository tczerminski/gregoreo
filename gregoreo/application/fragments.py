"""The shard explorer's page: HTML built on the server from the evidence answers
(evidence.py), in fragments a live stream swaps in place (docs/adr/0031).

Pure functions, dicts in and HTML out, every value through `esc`: a label,
a check name or an error text is text wherever it lands, in an element, an
attribute or an SVG `<title>`. The pictures are svg.py's and strips.py's;
a fact's words are fact_text.py's.

The pages:

- the shard (`shard_page`): who reads it and how far (`#reader`, `#lsn`),
  the open alerts, the open problems, the checks in their sections (live,
  quarantined, dead), the shard's timeline newest first, older pages on
  demand (`/fragments/timeline?before=LSN`);
- an alert's episode (`episode_page`): its chart, its time strip, its
  facts in audit order, its deliveries and its definitions;
- a check (`check_page`): its history strip, definitions, episodes and
  its own facts newest first.

Why server-rendered fragments swapped by htmx over SSE, not a client app
rendering JSON: the page then says exactly what the evidence functions
say, built by the same code the tests read, and the browser runs two small
vendored files (htmx and its SSE extension) and none of ours. Options were
a JS app over the JSON API (a second renderer of the evidence, in another
language, with its own escaping), full-page reloads on a timer (every
client re-renders everything, every few seconds, whether anything changed
or not), or this: the stream sends only the sections a change touched
(`delta_fragments`), each replacing its old self by id (`hx-swap-oob`),
and new timeline rows prepended.

The shard page carries its position (`sse-connect="/events?after=..."`),
the audit position its sections were rendered at, so the stream starts
exactly there: nothing that lands between the render and the connect is
lost or sent twice. It also carries a token of the reader state it shows
(`reader=`), so a change of only that state (a follower that stopped, the
poller failing) is pushed too.
"""

import json
import urllib.parse
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

from gregoreo.application.evidence import shard, timeline
from gregoreo.application.fact_text import glyph, time_text, title, words
from gregoreo.application.facts import Json, fact
from gregoreo.application.strips import episode_strip, history_strip, placed, version_spans
from gregoreo.application.svg import HATCHED, STATE_GLYPHS, STATE_LABELS, chart_svg, esc
from gregoreo.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    TransitionEntry,
)
from gregoreo.domain.episodes import Position
from gregoreo.domain.shard_view import ShardView

PAGE_ROWS = 100
"""Timeline rows per page: the first render's, and each older page's."""

CHART_WIDTH = 800
CHART_HEIGHT = 220


@dataclass(frozen=True)
class Assets:
    """The URLs of the page's static files. `query` gives them with their
    versions (infrastructure/static_files.py), which this layer doesn't
    know; the defaults are the bare paths."""

    htmx: str = "/static/htmx.min.js"
    sse: str = "/static/sse.js"
    css: str = "/static/shard.css"


# Which sections an entry of each kind can change. A kind not listed changes
# none of them (drops, retention, compaction, HA, deliveries: the timeline
# and the episodes only, which the shard page lists as rows and cards).
# Options were re-sending every section on every delta (a burst of samples
# re-renders the check list for each client, for nothing), comparing each
# section's HTML before and after (a render of every section per delta, and
# a "before" each follower would need for its own position), or this table:
# a superset of what changed, held to it by a test that replays a store
# and compares the page each delta patches with a fresh render.
_TOUCHES: dict[type, frozenset[str]] = {
    TransitionEntry: frozenset({"alerts", "checks"}),
    CheckRemovedEntry: frozenset({"alerts", "checks"}),
    ConfigEntry: frozenset({"alerts", "checks", "problems"}),
    CheckQuarantinedEntry: frozenset({"alerts", "checks", "problems"}),
    DeliveryFailingEntry: frozenset({"problems"}),
    DeliveryRestoredEntry: frozenset({"problems"}),
}


# The model: the shard answer and what the page adds to it, from a view.


def check_rows(view: ShardView, answer: Json) -> list[Json]:
    """Every check as a row: its section, the identity it runs, how many of its
    alerts are open, its open quarantine (as the problem says it), and the LSN
    its last live period ended at."""
    firing = Counter(alert["check"] for alert in answer["open_alerts"])
    quarantines = {p["subject"]: p for p in answer["problems"] if p["kind"] == "check_quarantined"}
    rows = []
    for name, summary in view.checks().items():
        held = [quarantines[i] for i in summary.identities if i in quarantines]
        ended = summary.periods[-1][1] if summary.periods else None
        rows.append(
            {
                "name": name,
                "section": summary.section,
                "live_identity": summary.live_identity,
                "firing": firing[name],
                "quarantine": held[0] if held else None,
                "ended": ended,
            }
        )
    return rows


def page_model(view: ShardView) -> Json:
    """What the shard page shows, as of the view's LSN."""
    answer = shard(view)
    return {
        "lsn": view.lsn,
        "shard": answer,
        "checks": check_rows(view, answer),
        "timeline": timeline(view, None, PAGE_ROWS),
    }


# The shard page's sections, each with a stable id: what a delta replaces.


def lsn_fragment(lsn: int) -> str:
    return f'<span id="lsn" title="the last audit entry folded">LSN {esc(lsn)}</span>'


def reader_fragment(reader: Json) -> str:
    """How this process follows the shard: caught up or catching up, and why it
    stopped following, when it did."""
    trouble = [
        f"{what}: {reader[key]}"
        for key, what in (
            ("audit_problem", "audit"),
            ("series_problem", "series log"),
            ("poller_failure", "poller stopped"),
        )
        if reader[key] is not None
    ]
    if trouble:
        body = "".join(f'<span class="problem">⚠ {esc(t)}</span>' for t in trouble)
        return f'<span id="reader" class="reader degraded">{body}</span>'
    if reader["caught_up"]:
        return '<span id="reader" class="reader ok">✓ caught up</span>'
    return '<span id="reader" class="reader behind">◌ catching up</span>'


def _alert_href(check: str, group_key: str, opening_lsn: int) -> str:
    return f"/alerts/{urllib.parse.quote(check, safe='')}/{group_key}/{opening_lsn}"


def _check_href(name: str) -> str:
    return f"/checks/{urllib.parse.quote(name, safe='')}"


def _group(labels: Json) -> str:
    return ", ".join(f"{k}={v}" for k, v in labels.items()) or "(one group)"


def _badge(state: str) -> str:
    """A state badge: its glyph and its word, coloured by its class."""
    label = STATE_LABELS.get(state, state)
    hatched = " hatched" if state in HATCHED else ""
    return (
        f'<span class="badge st-{esc(state)}{hatched}">'
        f"{esc(STATE_GLYPHS.get(state, '•'))} {esc(label)}</span>"
    )


def open_alerts(answer: Json) -> str:
    """The open alerts, oldest first (the first is often the cause): FIRING red,
    FROZEN beside it when its check's quarantine holds it."""
    frozen = {p["subject"] for p in answer["problems"] if p["kind"] == "check_quarantined"}
    cards = []
    for alert in answer["open_alerts"]:
        opened = alert["opened"]
        inputs = "; ".join(f"{s['value']}" for s in opened["inputs"]) or opened["cause"]
        badges = _badge("firing") + (_badge("frozen") if alert["identity"] in frozen else "")
        href = _alert_href(alert["check"], alert["group_key"], opened["lsn"])
        cards.append(
            f'<li class="alert" title="{esc(title(opened))}">'
            f'<a href="{esc(href)}"><b>{esc(alert["check"])}</b>'
            f" · {esc(_group(alert['group']))}</a> {badges}"
            f'<div class="sub">since {esc(time_text(opened["at"], opened["clock"]))}'
            f" · {esc(inputs)} · {esc(alert['identity'])}</div></li>"
        )
    count = len(cards)
    body = f'<ul class="cards">{"".join(cards)}</ul>' if cards else '<p class="none">none</p>'
    return f'<section id="open-alerts"><h2>Open alerts · {count}</h2>{body}</section>'


def problems(answer: Json) -> str:
    """The open problems, oldest first, as `/status` has them (without what
    `/status` computes from the store now)."""
    rows = []
    for problem in answer["problems"]:
        quarantine = problem["kind"] == "check_quarantined"
        mark = _badge("frozen") if quarantine else '<span class="badge problem">⚠ failing</span>'
        cause = problem["cause"]
        on = "" if cause is None else f" · on {cause['series']} = {cause['value']}"
        rows.append(
            f'<li class="problem-row" title="LSN {esc(problem["since"]["lsn"])} · wall clock">'
            f"{mark} <b>{esc(problem['kind'])}</b> · {esc(problem['subject'])}"
            f' <div class="sub">since {esc(problem["since"]["at"])} · {esc(problem["error"])}'
            f"{esc(on)}</div></li>"
        )
    body = f'<ul class="cards">{"".join(rows)}</ul>' if rows else '<p class="none">none</p>'
    return f'<section id="problems"><h2>Problems · {len(rows)}</h2>{body}</section>'


def check_row(row: Json) -> str:
    """One check: its name (a link), its state as a badge, what it runs."""
    section = row["section"]
    if section == "quarantined":
        q = row["quarantine"]
        state = _badge("frozen")
        sub = "quarantined" if q is None else f"since LSN {q['since']['lsn']} · {q['error']}"
    elif section == "dead":
        state = _badge("dead")
        sub = "no config runs it" if row["ended"] is None else f"removed at LSN {row['ended']}"
    elif row["firing"]:
        state = _badge("firing")
        sub = f"{row['firing']} firing · {row['live_identity']}"
    else:
        state = _badge("ok")
        sub = row["live_identity"]
    return (
        f'<li class="check c-{esc(section)}">{state} '
        f'<a href="{esc(_check_href(row["name"]))}">{esc(row["name"])}</a>'
        f' <span class="sub">{esc(sub)}</span></li>'
    )


def checks_section(rows: Sequence[Json]) -> str:
    """The checks in three sections: live, quarantined, dead."""
    parts = []
    for section, heading in (("live", "Live"), ("quarantined", "Quarantined"), ("dead", "Dead")):
        mine = [check_row(row) for row in rows if row["section"] == section]
        parts.append(
            f'<h3 class="c-{section}">{heading} · {len(mine)}</h3>'
            f'<ul class="checks">{"".join(mine)}</ul>'
        )
    return f'<section id="checks"><h2>Checks</h2>{"".join(parts)}</section>'


def fact_row(row: Json) -> str:
    """One fact as a list item, its LSN and clock in its `title`."""
    mark, tone = glyph(row)
    role = row.get("role")
    context = " context" if role == "context" else ""
    return (
        f'<li class="fact k-{esc(row["kind"])}{context}" title="{esc(title(row))}">'
        f"<time>{esc(time_text(row['at'], row['clock']))}</time> "
        f'<span class="g {esc(tone)}">{esc(mark)}</span> {esc(words(row))}'
        + (" <i>(context)</i>" if context else "")
        + "</li>"
    )


def timeline_rows(page: Json) -> str:
    """A timeline page's rows, newest first."""
    return "".join(fact_row(row) for row in page["facts"])


def timeline_more(page: Json) -> str:
    """The button that fetches the next older page in its own place; empty
    (and still there, by id) when this page is the last."""
    if page["next"] is None:
        return '<div id="timeline-more"></div>'
    href = f"/fragments/timeline?before={page['next']}"
    return (
        f'<div id="timeline-more"><button hx-get="{esc(href)}" hx-target="#timeline-more"'
        ' hx-swap="outerHTML">older facts</button></div>'
    )


def timeline_section(page: Json) -> str:
    return (
        '<section id="timeline"><h2>Timeline</h2>'
        f'<ol id="timeline-rows" class="facts">{timeline_rows(page)}</ol>'
        f"{timeline_more(page)}</section>"
    )


def timeline_page(page: Json) -> str:
    """`/fragments/timeline`: an older page's rows, appended out of band, and the
    next page's button in place of the one that asked."""
    return (
        f'<ol hx-swap-oob="beforeend:#timeline-rows">{timeline_rows(page)}</ol>'
        f"{timeline_more(page)}"
    )


def _document(title_text: str, body: str, assets: Assets, *, live: str = "") -> str:
    scripts = ""
    if live:
        scripts = (
            f'<script src="{esc(assets.htmx)}" defer></script>'
            f'<script src="{esc(assets.sse)}" defer></script>'
        )
    return (
        '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        # htmx would add a <style> of its own; the CSP allows none (query_http).
        '<meta name="htmx-config" content=\'{"includeIndicatorStyles":false}\'>'
        f"<title>{esc(title_text)}</title>"
        f'<link rel="stylesheet" href="{esc(assets.css)}">{scripts}</head>'
        f"<body{live}>{body}</body></html>"
    )


def stream_url(position: str, token: str) -> str:
    """Where the page's stream starts: its position and its reader state."""
    return f"/events?after={position}&reader={token}"


# After any message the stream's own URL moves to the last event's id, so a
# stream the extension opens again (it does, after the browser gave one up)
# starts where the page is, not where it was first rendered: the browser's
# own reconnects send Last-Event-ID, which wins, but a new EventSource has
# none. `reader=0` names no state: the new stream sends the current one.
_FOLLOW = (
    "if (event.detail.lastEventId) this.setAttribute('sse-connect',"
    " '/events?reader=0&after=' + event.detail.lastEventId)"
)


def shard_page(
    model: Json, reader: Json, position: str, token: str, assets: Assets = Assets()
) -> str:
    """The shard page, whole, rendered at `position` (an event id) with the
    reader state `token` names."""
    answer = model["shard"]
    body = (
        '<header class="top"><b>gregoreo</b> · shard explorer '
        f"{lsn_fragment(model['lsn'])} {reader_fragment(reader)}</header>"
        '<main class="shard"><div class="burning">'
        f"{open_alerts(answer)}{problems(answer)}</div>"
        f"{checks_section(model['checks'])}{timeline_section(model['timeline'])}</main>"
        '<div id="stream" sse-swap="delta,reset,reader" hx-swap="none" hidden></div>'
    )
    live = (
        f' hx-ext="sse" sse-connect="{esc(stream_url(position, token))}"'
        f' hx-on:htmx:sse-message="{esc(_FOLLOW)}"'
    )
    return _document("gregoreo · shard", body, assets, live=live)


# The stream's events: what changed, as fragments swapped by id.


def _oob(fragment: str) -> str:
    """A section marked to replace its namesake (by id) out of band: the
    attribute goes right after its tag's name."""
    name, _, rest = fragment.partition(" ")
    return f'{name} hx-swap-oob="true" {rest}'


def _on_timeline(view: ShardView, entry: AuditEntry, position: tuple[int, int]) -> bool:
    # The timeline holds at most one entry per LSN (ShardView._page): the one
    # just below LSN + 1 is this entry exactly when it is on it.
    return view.timeline_positions(entry.lsn + 1, 1) == [position]


def delta_fragments(view: ShardView, rows: Sequence[tuple[tuple[int, int], AuditEntry]]) -> str:
    """The `delta` event: the sections `rows` (the entries folded since the
    client's position) can have changed, rendered from `view` as it is, and
    the new timeline rows, newest first, prepended. Only those: see `_TOUCHES`.
    """
    touched: set[str] = set()
    for _, entry in rows:
        touched |= _TOUCHES.get(type(entry), frozenset())
    parts = [_oob(lsn_fragment(view.lsn))]
    if touched:
        answer = shard(view)
        if "alerts" in touched:
            parts.append(_oob(open_alerts(answer)))
        if "problems" in touched:
            parts.append(_oob(problems(answer)))
        if "checks" in touched:
            parts.append(_oob(checks_section(check_rows(view, answer))))
    new = [
        fact_row(fact(entry, Position(*position)))
        for position, entry in reversed(rows)
        if _on_timeline(view, entry, position)
    ]
    if new:
        parts.append(f'<ol hx-swap-oob="afterbegin:#timeline-rows">{"".join(new)}</ol>')
    return "".join(parts)


def reset_fragments(view: ShardView) -> str:
    """The `reset` event: every section the stream keeps, whole."""
    model = page_model(view)
    answer = model["shard"]
    return "".join(
        _oob(fragment)
        for fragment in (
            lsn_fragment(model["lsn"]),
            open_alerts(answer),
            problems(answer),
            checks_section(model["checks"]),
            timeline_section(model["timeline"]),
        )
    )


def reader_event(reader: Json) -> str:
    """The `reader` event: the reader state, alone."""
    return _oob(reader_fragment(reader))


# An alert's episode.


def _definitions(definitions: Json) -> str:
    items = []
    for identity, entry in definitions.items():
        if entry["definition"] is None:
            body = f'<p class="note">{esc(entry["note"])}</p>'
        else:
            text = json.dumps(entry["definition"], indent=2, ensure_ascii=False)
            body = f'<pre>{esc(text)}</pre><p class="sub">from the {esc(entry["source"])}</p>'
        items.append(f"<li><b>{esc(identity)}</b>{body}</li>")
    return f'<section id="definitions"><h2>Definitions</h2><ul>{"".join(items)}</ul></section>'


def _chart_marks(evidence: Json, start: int, end: int):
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


def episode_state(evidence: Json) -> list[str]:
    """The episode's badges: FIRING while open (FROZEN beside it while a
    quarantine holds it), or how it closed."""
    closed = evidence["closed"]
    frozen = evidence["frozen_since"]
    if closed is None:
        return ["firing"] + (["frozen"] if frozen is not None else [])
    return ["removed" if closed["cause"] == "removed" else "ok"]


def _legend(evidence: Json) -> str:
    states = ["ok", "firing", "frozen"]
    seen = {row.get("to") for row in evidence["facts"]}
    states += [state for state in ("pending", "resolving") if state in seen]
    return '<p class="legend">' + " ".join(_badge(state) for state in states) + "</p>"


def episode_page(evidence: Json, chart: Json, assets: Assets = Assets()) -> str:
    """An alert's episode: why it fired, what it did, what happened to it."""
    opened, closed = evidence["opened"], evidence["closed"]
    heading = (
        f'<h1><a href="{esc(_check_href(evidence["check"]))}">{esc(evidence["check"])}</a>'
        f" · {esc(_group(evidence['group']))} "
        + "".join(_badge(state) for state in episode_state(evidence))
        + "</h1>"
    )
    when = [
        ("opened", f"LSN {opened['lsn']} · {time_text(opened['at'], opened['clock'])}"),
        ("by", f"{opened['cause']} · {opened['identity']}"),
    ]
    if closed is not None:
        when.append(("closed", f"LSN {closed['lsn']} · {time_text(closed['at'], closed['clock'])}"))
        when.append(("by", f"{closed['cause']} · {closed['identity']}"))
    derived = []
    if evidence["frozen_since"] is not None:
        f = evidence["frozen_since"]
        derived.append(
            f"frozen from LSN {f['failed_lsn']}"
            + ("" if f["until"] is None else f" until LSN {f['until']}")
            + f" (derived from the quarantine at LSN {f['fact']})"
        )
    if evidence["blocked_by"] is not None:
        b = evidence["blocked_by"]
        lsns = ", ".join(str(lsn) for lsn in b["decisions"])
        derived.append(f"decisions {lsns} wait behind the failing delivery at LSN {b['fact']}")
    thresholds, markers, shade = _chart_marks(evidence, chart["start"], chart["end"])
    picture = chart_svg(
        chart, CHART_WIDTH, CHART_HEIGHT, thresholds=thresholds, markers=markers, shade=shade
    )
    strip = episode_strip(evidence, chart["start"], chart["end"], CHART_WIDTH)
    deliveries = [fact_row({**d, "kind": "delivery"}) for d in evidence["deliveries"]]
    body = (
        '<header class="top"><a href="/">← shard</a>'
        f' <span class="sub">as of LSN {esc(evidence["lsn"])}</span></header><main>'
        f'{heading}<dl class="when">'
        + "".join(f"<dt>{esc(k)}</dt><dd>{esc(v)}</dd>" for k, v in when)
        + "</dl>"
        + "".join(f'<p class="derived">{esc(d)}</p>' for d in derived)
        + f'<section id="chart">{picture}</section>'
        f'<section id="strip">{strip}{_legend(evidence)}</section>'
        f'<section id="facts"><h2>Facts</h2><ol class="facts">'
        + "".join(fact_row(row) for row in evidence["facts"])
        + f'</ol></section><section id="deliveries"><h2>Deliveries · {len(deliveries)}</h2>'
        f'<ol class="facts">{"".join(deliveries)}</ol></section>'
        f"{_definitions(evidence['definitions'])}"
        f'<p class="pending">PENDING: {esc(evidence["pending"])}</p></main>'
    )
    return _document(f"{evidence['check']} · gregoreo", body, assets)


# A check.


def check_page(check: Json, assets: Assets = Assets()) -> str:
    """A check: its history by LSN, its definitions, its episodes (newest
    first, each a link) and its own facts, newest first."""
    episodes = []
    for e in check["episodes"]:
        opened = e["opened"]
        state = "firing" if e["closed"] is None else "ok"
        href = _alert_href(check["name"], e["group_key"], opened["lsn"])
        episodes.append(
            f'<li title="{esc(title(opened))}">{_badge(state)} '
            f'<a href="{esc(href)}">{esc(_group(e["group"]))}</a> <span class="sub">opened'
            f" {esc(time_text(opened['at'], opened['clock']))} · {esc(e['identity'])}</span></li>"
        )
    section = check["section"]
    badge = {"live": "ok", "quarantined": "frozen", "dead": "dead"}[section]
    body = (
        '<header class="top"><a href="/">← shard</a>'
        f' <span class="sub">as of LSN {esc(check["lsn"])}</span></header><main>'
        f'<h1>{esc(check["name"])} {_badge(badge)} <span class="sub">{esc(section)}'
        f" · runs {esc(check['live_identity'] or 'nothing')}</span></h1>"
        f'<section id="history">{history_strip(check, CHART_WIDTH)}</section>'
        f"{_definitions(check['definitions'])}"
        f'<section id="episodes"><h2>Episodes · {len(episodes)}</h2>'
        f'<ul class="cards">{"".join(episodes)}</ul></section>'
        '<section id="audit"><h2>Its facts, newest first</h2><ol class="facts">'
        + "".join(fact_row(row) for row in reversed(check["facts"]))
        + f'</ol></section><p class="pending">PENDING: {esc(check["pending"])}</p></main>'
    )
    return _document(f"{check['name']} · gregoreo", body, assets)


PAGE_RENDERERS = {
    "render_delta": delta_fragments,
    "render_reset": reset_fragments,
    "render_reader": reader_event,
}
"""What `query`'s stream sends, as the page swaps it (LiveShard's renderers)."""
