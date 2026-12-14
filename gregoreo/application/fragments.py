"""The shard explorer's shard page: HTML built on the server from the evidence
answers (evidence.py), in fragments a live stream swaps in place (docs/adr/0031).
An alert's and a check's pages are pages.py's, built from the parts here.

Pure functions, dicts in and HTML out, every value through `esc`: a label,
a check name or an error text is text wherever it lands, in an element, an
attribute or an SVG `<title>`. The pictures are svg.py's and strips.py's;
a fact's words are fact_text.py's.

The shard page (`shard_page`): who reads it and how far (`#reader`,
`#lsn`, the problem count), the open alerts, the open problems, the checks
in their sections (live, quarantined, dead), and the shard's timeline:
the facts that belong to no one check or alert (ShardView), newest first,
`PAGE_ROWS` of them, older pages on demand (`/fragments/timeline?before=LSN`).

Why server-rendered fragments swapped by htmx over SSE, not a client app
rendering JSON: the page then says exactly what the evidence functions
say, built by the same code the tests read, and the browser runs two small
vendored files (htmx and its SSE extension) and one of ours, a few lines
(static/shard.js). Options were a JS app over the JSON API (a second
renderer of the evidence, in another language, with its own escaping),
full-page reloads on a timer (every client re-renders everything, every
few seconds, whether anything changed or not), or this: the stream sends
only the sections a change touched (`delta_fragments`), each replacing its
old self by id (`hx-swap-oob`), and new timeline rows prepended.

The shard page carries its position (`sse-connect="/events?after=..."`),
the audit position its sections were rendered at, so the stream starts
exactly there: nothing that lands between the render and the connect is
lost or sent twice. Every stream starts with the reader state (a `reader`
event), so a page never shows one older than its stream's.
"""

import urllib.parse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

from gregoreo.application.evidence import shard, timeline
from gregoreo.application.fact_text import CLOCKS, glyph, title, words
from gregoreo.application.facts import Json, fact
from gregoreo.application.status_json import iso_time
from gregoreo.application.svg import HATCHED, STATE_GLYPHS, STATE_LABELS, esc
from gregoreo.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    TransitionEntry,
)
from gregoreo.domain.episodes import Position
from gregoreo.domain.shard_view import ShardView

PAGE_ROWS = 50
"""Timeline rows per page: the first render's, each older page's, and the most
the live list keeps (`delta_fragments` trims past it)."""

type Definition = Callable[[str], Mapping[str, object] | None]
"""An identity's definition, None when not recorded (Explorer.definition)."""


def unknown(identity: str) -> None:
    """No definition recorded for any identity: a page without a config."""
    return None


@dataclass(frozen=True)
class Assets:
    """The URLs of the page's static files. `query` gives them with their
    versions (infrastructure/static_files.py), which this layer doesn't
    know; the defaults are the bare paths."""

    htmx: str = "/static/htmx.min.js"
    sse: str = "/static/sse.js"
    js: str = "/static/shard.js"
    css: str = "/static/shard.css"
    icon: str = "/static/favicon.svg"
    icon_ico: str = "/static/favicon.ico"
    mark: str = "/static/mark-dark.svg"


BARE = Assets()
"""The bare paths: what a page links to when no versions are given."""


# Which sections an entry of each kind can change. A kind not listed changes
# none of them (drops, retention, compaction, HA: the timeline only). Options
# were re-sending every section on every delta (a burst of samples
# re-renders the check list for each client, for nothing), comparing each
# section's HTML before and after (a render of every section per delta, and
# a "before" each follower would need for its own position), or this table:
# a superset of what changed, held to it by a test per row and by a test
# that replays a store and compares the page each delta patches with a
# fresh render. "problems" carries the header's problem count with it; a
# Delivered moves an open alert's delivery count.
_TOUCHES: dict[type, frozenset[str]] = {
    TransitionEntry: frozenset({"alerts", "checks"}),
    CheckRemovedEntry: frozenset({"alerts", "checks"}),
    ConfigEntry: frozenset({"alerts", "checks", "problems"}),
    CheckQuarantinedEntry: frozenset({"alerts", "checks", "problems"}),
    DeliveryFailingEntry: frozenset({"problems"}),
    DeliveryRestoredEntry: frozenset({"problems"}),
    DeliveredEntry: frozenset({"alerts"}),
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


def threshold_of(definition: Mapping[str, object] | None) -> float | None:
    """A threshold check's threshold, None for anything else or not recorded."""
    if definition is None or definition.get("type") != "threshold":
        return None
    value = definition.get("threshold")
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def with_cards(view: ShardView, answer: Json, definition: Definition) -> Json:
    """`answer` with what each open alert's card adds: its identity's threshold
    (None when not recorded) and how many deliveries its decisions had."""
    sent = {(e.check, e.group_key, e.opening_lsn): len(e.deliveries) for e in view.open_alerts()}
    for alert in answer["open_alerts"]:
        alert["threshold"] = threshold_of(definition(alert["identity"]))
        alert["deliveries"] = sent[(alert["check"], alert["group_key"], alert["opened"]["lsn"])]
    return answer


def page_model(view: ShardView, definition: Definition = unknown) -> Json:
    """What the shard page shows, as of the view's LSN."""
    answer = with_cards(view, shard(view), definition)
    return {
        "lsn": view.lsn,
        "shard": answer,
        "checks": check_rows(view, answer),
        "timeline": timeline(view, None, PAGE_ROWS),
    }


# Parts every page uses.


def alert_href(check: str, group_key: str, opening_lsn: int) -> str:
    if check in (".", ".."):
        return _dotted("alerts", check=check, group_key=group_key, opening_lsn=opening_lsn)
    key = urllib.parse.quote(group_key, safe="")
    return f"/alerts/{urllib.parse.quote(check, safe='')}/{key}/{opening_lsn}"


def check_href(name: str) -> str:
    if name in (".", ".."):
        return _dotted("checks", name=name)
    return f"/checks/{urllib.parse.quote(name, safe='')}"


def _dotted(route: str, **params: object) -> str:
    """A check named "." or "..": as a path segment, a browser would resolve it
    away (a dot segment, even percent-encoded: the URL standard), so its
    page is asked by query instead (query_http routes both forms)."""
    return f"/{route}?{urllib.parse.urlencode(params)}"


def group_text(labels: Json) -> str:
    return ", ".join(f"{k}={v}" for k, v in labels.items()) or "(one group)"


def badge(state: str) -> str:
    """A state badge: its glyph and its word, coloured by its class. A hatched
    state (on its way) is striped, its words on a solid chip (shard.css)."""
    label = STATE_LABELS.get(state, state)
    text = f"{esc(STATE_GLYPHS.get(state, '•'))} {esc(label)}"
    if state in HATCHED:
        return (
            f'<span class="badge st-{esc(state)} hatched"><span class="chip">{text}</span></span>'
        )
    return f'<span class="badge st-{esc(state)}">{text}</span>'


_badge = badge


def time_html(at: int | None, clock: str | None) -> str:
    """A time: ISO, and its clock's initial, which says which clock it is."""
    if at is None:
        return "—"
    initial = (clock or "?")[0]
    meaning = CLOCKS.get(clock or "", "no clock")
    return f'{esc(iso_time(at))} <abbr title="{esc(meaning)}">{esc(initial)}</abbr>'


def fact_row(row: Json, ident: str | None = None) -> str:
    """One fact as a list item, its LSN and clock in its `title`."""
    mark, tone = glyph(row)
    role = row.get("role")
    context = " context" if role == "context" else ""
    wall = " wall" if row.get("clock") == "wall" else ""
    named = "" if ident is None else f' id="{esc(ident)}"'
    return (
        f'<li{named} class="fact k-{esc(row["kind"])}{context}{wall}" title="{esc(title(row))}">'
        f"<time>{time_html(row['at'], row['clock'])}</time> "
        f'<span class="g {esc(tone)}">{esc(mark)}</span> {esc(words(row))}'
        + (" <i>(context)</i>" if context else "")
        + "</li>"
    )


def document(title_text: str, body: str, assets: Assets, *, live: str = "") -> str:
    """A whole page: its head (icons, stylesheet, and the scripts for a live
    one) and `body`, `live` the body's stream attributes."""
    scripts = ""
    if live:
        scripts = (
            f'<script src="{esc(assets.htmx)}" defer></script>'
            f'<script src="{esc(assets.sse)}" defer></script>'
            f'<script src="{esc(assets.js)}" defer></script>'
        )
    return (
        '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<meta name="description" content="gregoreo shard explorer: what burns, what is'
        ' broken, and why, as the audit tells it">'
        # htmx would add a <style> of its own and evaluate hx-on and js: code;
        # the CSP allows neither (query_http), and the page uses neither.
        '<meta name="htmx-config" content=\'{"includeIndicatorStyles":false,"allowEval":false}\'>'
        f"<title>{esc(title_text)}</title>"
        f'<link rel="icon" href="{esc(assets.icon)}" type="image/svg+xml">'
        f'<link rel="icon" href="{esc(assets.icon_ico)}" sizes="32x32">'
        f'<link rel="stylesheet" href="{esc(assets.css)}">{scripts}</head>'
        f"<body{live}>{body}</body></html>"
    )


def header(assets: Assets, rest: str) -> str:
    return (
        f'<header class="top"><a class="home" href="/"><img src="{esc(assets.mark)}" alt=""'
        f' width="22" height="20"><b>gregoreo</b></a>{rest}</header>'
    )


# The shard page's sections, each with a stable id: what a delta replaces.


def lsn_fragment(lsn: int) -> str:
    return f'<span id="lsn" title="the last audit entry folded">LSN {esc(lsn)}</span>'


def problem_count(answer: Json) -> str:
    """The header's count of open problems, a link to them."""
    count = len(answer["problems"])
    said = "no problems" if count == 0 else f"⚠ {count} problem{'s' if count > 1 else ''}"
    tone = "none" if count == 0 else "problem"
    return f'<a id="problem-count" class="{tone}" href="#problems">{said}</a>'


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


def _comparison(opened: Json, threshold: float | None) -> str:
    """Why it opened: each deciding value against its threshold when recorded."""
    values = [str(sample["value"]) for sample in opened["inputs"]]
    if threshold is not None:
        values = [f"{value} > {threshold:g}" for value in values]
    return "; ".join(values) or opened["cause"]


def open_alerts(answer: Json) -> str:
    """The open alerts, oldest first (the first is often the cause): FIRING red,
    FROZEN beside it when its check's quarantine holds it."""
    frozen = {p["subject"] for p in answer["problems"] if p["kind"] == "check_quarantined"}
    cards = []
    for alert in answer["open_alerts"]:
        opened = alert["opened"]
        inputs = _comparison(opened, alert.get("threshold"))
        sent = alert.get("deliveries")
        delivered = "" if sent is None else f" · ✉ {sent} sent"
        badges = _badge("firing") + (_badge("frozen") if alert["identity"] in frozen else "")
        href = alert_href(alert["check"], alert["group_key"], opened["lsn"])
        cards.append(
            f'<li class="alert" title="{esc(title(opened))}">'
            f'<a href="{esc(href)}"><b>{esc(alert["check"])}</b>'
            f" · {esc(group_text(alert['group']))}</a> {badges}"
            f'<div class="sub">since {time_html(opened["at"], opened["clock"])}'
            f" · {esc(inputs)}{esc(delivered)} · {esc(alert['identity'])}</div></li>"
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
        f'<a href="{esc(check_href(row["name"]))}">{esc(row["name"])}</a>'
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


# The timeline: the newest PAGE_ROWS rows in #timeline-rows, the older pages a
# reader asks for in #timeline-older, and the button for the next one.


def _row_id(row: Json) -> str:
    # The timeline holds at most one fact per LSN (ShardView._page): a row's id.
    return f"f-{row['lsn']}"


def timeline_rows(page: Json) -> str:
    """A timeline page's rows, newest first, each with its id."""
    return "".join(fact_row(row, _row_id(row)) for row in page["facts"])


def _more(before: int | None) -> str:
    if before is None:
        return '<div id="timeline-more"></div>'
    href = f"/fragments/timeline?before={before}"
    return (
        f'<div id="timeline-more"><button hx-get="{esc(href)}" hx-target="#timeline-more"'
        ' hx-swap="outerHTML">older facts</button></div>'
    )


def timeline_more(page: Json) -> str:
    """The button that fetches the next older page in its own place; empty
    (and still there, by id) when this page is the last."""
    return _more(page["next"])


def timeline_section(page: Json) -> str:
    return (
        '<section id="timeline"><h2>Shard timeline</h2>'
        '<p class="sub">the facts of no one check or alert: drops, retention, compaction,'
        " HA, delivery trouble, configs that change no check. A check's and an alert's"
        " facts are on their pages.</p>"
        f'<ol id="timeline-rows" class="facts">{timeline_rows(page)}</ol>'
        f'<ol id="timeline-older" class="facts"></ol>{timeline_more(page)}</section>'
    )


def timeline_page(page: Json, before: int | None = None) -> str:
    """`/fragments/timeline`: an older page's rows, appended out of band, and the
    next page's button in place of the one that asked.

    `before` is the position the page was asked for, carried as
    `data-before` so the page can tell a stale answer: a delta that trims
    the live list while the request is in flight resets #timeline-older and
    the button (`_timeline_delta`), and the answer, appended anyway, would
    sit below a gap (the rows trimmed in between) or repeat ids. The page's
    script (static/shard.js) drops an answer whose `before` is no longer the
    one its button asks for; a reader asks again. Options were the server
    answering by a client's position (an older page is a plain GET, so the
    server knows nothing of what the page holds), or no live trimming at all
    (the list grows for as long as the page is open). Without `before` (a
    caller that renders a page for itself), nothing is carried.
    """
    carried = "" if before is None else f' data-before="{before}"'
    return (
        f'<ol hx-swap-oob="beforeend:#timeline-older"{carried}>{timeline_rows(page)}</ol>'
        f"{timeline_more(page)}"
    )


def stream_url(position: str) -> str:
    """Where the page's stream starts: its position."""
    return f"/events?after={position}"


def shard_page(model: Json, reader: Json, position: str, assets: Assets = BARE) -> str:
    """The shard page, whole, rendered at `position` (an event id)."""
    answer = model["shard"]
    body = (
        header(
            assets,
            f" · shard explorer {lsn_fragment(model['lsn'])} {problem_count(answer)}"
            f" {reader_fragment(reader)}",
        )
        + '<main class="shard"><div class="burning">'
        f"{open_alerts(answer)}{problems(answer)}</div>"
        f"{checks_section(model['checks'])}{timeline_section(model['timeline'])}</main>"
        '<div id="stream" sse-swap="delta,reset,reader" hx-swap="none" hidden></div>'
    )
    live = f' hx-ext="sse" sse-connect="{esc(stream_url(position))}"'
    return document("gregoreo · shard", body, assets, live=live)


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


def _timeline_delta(view: ShardView, new: list[str]) -> list[str]:
    """The new rows prepended, and the rows they push past PAGE_ROWS deleted, so
    the live list stays the newest PAGE_ROWS: the client holds exactly those
    (the page's first render, each delta since), so which rows fall out is
    known here, by id. Pages a reader loaded (#timeline-older) go with them:
    once rows fall out between them and the list, they no longer join it,
    and the button starts again below the list. Options were letting the
    list grow (a page left open for a week holds every fact of the week) or
    a client script trimming it (our own JS, for a count the server knows).
    """
    if len(new) >= PAGE_ROWS:
        return [_oob(timeline_section(timeline(view, None, PAGE_ROWS)))]
    parts = [f'<ol hx-swap-oob="afterbegin:#timeline-rows">{"".join(new)}</ol>']
    entries = view.timeline(None, PAGE_ROWS + len(new))
    gone = entries[PAGE_ROWS:]
    if gone:
        parts += [f'<li hx-swap-oob="delete" id="f-{entry.lsn}"></li>' for entry in gone]
        parts.append('<ol hx-swap-oob="true" id="timeline-older" class="facts"></ol>')
        parts.append(_oob(_more(entries[PAGE_ROWS - 1].lsn)))
    return parts


def delta_fragments(
    view: ShardView,
    rows: Sequence[tuple[tuple[int, int], AuditEntry]],
    definition: Definition = unknown,
) -> str:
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
            parts.append(_oob(open_alerts(with_cards(view, answer, definition))))
        if "problems" in touched:
            parts.append(_oob(problems(answer)))
            parts.append(_oob(problem_count(answer)))
        if "checks" in touched:
            parts.append(_oob(checks_section(check_rows(view, answer))))
    new = [
        fact_row(fact(entry, Position(*position)), f"f-{entry.lsn}")
        for position, entry in reversed(rows)
        if _on_timeline(view, entry, position)
    ]
    if new:
        parts += _timeline_delta(view, new)
    return "".join(parts)


def reset_fragments(view: ShardView, definition: Definition = unknown) -> str:
    """The `reset` event: every section the stream keeps, whole."""
    model = page_model(view, definition)
    answer = model["shard"]
    return "".join(
        _oob(fragment)
        for fragment in (
            lsn_fragment(model["lsn"]),
            problem_count(answer),
            open_alerts(answer),
            problems(answer),
            checks_section(model["checks"]),
            timeline_section(model["timeline"]),
        )
    )


def reader_event(reader: Json) -> str:
    """The `reader` event: the reader state, alone."""
    return _oob(reader_fragment(reader))


def page_renderers(definition: Definition = unknown) -> dict[str, Callable]:
    """What `query`'s stream sends, as the page swaps it (LiveShard's renderers),
    with `definition` for the alert cards' thresholds."""
    return {
        "render_delta": lambda view, rows: delta_fragments(view, rows, definition),
        "render_reset": lambda view: reset_fragments(view, definition),
        "render_reader": reader_event,
    }


PAGE_RENDERERS = page_renderers()
"""The renderers without definitions (no config)."""
