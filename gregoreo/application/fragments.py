"""The shard explorer's shard page, a status board: HTML built on the server from
the evidence answers (evidence.py), in fragments a live stream swaps in
place (docs/adr/0031). An alert's and a check's pages are pages.py's; the
parts all of them share are page_parts.py's; the timeline's rows are
timeline_html.py's.

The page answers one question: is anything wrong, and does anyone know? Top
to bottom (docs/adr/0045, the status board):

- `#problems`: a banner per open problem, with its impact counted from the
  same rows the page lists below it (how many open alerts were not
  notified, how many a quarantine froze), its age, its error, and a link
  to its fact;
- `#reader-problem`: a banner when this process can't read the shard's
  logs (`log_banner`), carried by the `reader` event;
- `#checks`: a row per check, its state as a badge (with the count of its
  open alerts), its history strip (bucketed, on one axis for every row),
  and how many of its open alerts were notified;
- `#open-alerts`: a row per open alert, its state, its value against its
  threshold, since when, and whether anyone was told (✓ or ✗);
- `#timeline`: the facts that belong to no one check or alert (ShardView),
  newest first, `PAGE_ROWS` of them, older pages on demand
  (`/fragments/timeline?before=LSN`); a run of a delivery failing and
  being restored, again and again, collapsed into one line that opens to
  every one of its facts.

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

from collections.abc import Callable, Mapping, Sequence

from gregoreo.application.evidence import blocked_by, check, frozen_since, shard, timeline
from gregoreo.application.facts import Json, fact
from gregoreo.application.page_parts import (
    BARE,
    Assets,
    alert_href,
    badge,
    check_href,
    check_name,
    document,
    fact_row,
    firing_html,
    group_text,
    header,
    icon,
    screen_text,
    time_html,
)
from gregoreo.application.row_strips import row_strip, shared_axis
from gregoreo.application.strips import history_spans
from gregoreo.application.svg import esc
from gregoreo.application.timeline_html import (
    blocks,
    more_button,
    timeline_page,
    timeline_section,
)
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

__all__ = [
    "PAGE_ROWS",
    "Assets",
    "delta_fragments",
    "page_model",
    "page_renderers",
    "problem_count",
    "reader_event",
    "reset_fragments",
    "shard_page",
    "timeline_page",
    "unknown",
]

PAGE_ROWS = 50
"""Timeline rows per page: the first render's, each older page's, and the most
the live list keeps (`delta_fragments` trims past it)."""

STRIP_WIDTH = 240
"""A check row's history strip, in its own units: stretched to its cell's width."""

type Definition = Callable[[str], Mapping[str, object] | None]
"""An identity's definition, None when not recorded (Explorer.definition)."""


def unknown(identity: str) -> None:
    """No definition recorded for any identity: a page without a config."""
    return None


# Which entries move the board. On a status board an alert's row says whether
# anyone was told, its check's row how many were, and the banners count the
# rows: a decision, a removal, a config, a quarantine, a delivery and a
# delivery problem's start and end each can move all of them (a decision
# taken while a delivery fails is one more not notified). An entry of any
# other kind (drops, retention, compaction, HA) changes the timeline only.
# Options were a table of the exact sections per kind (it no longer narrows
# anything: each of these kinds can move each section), comparing each
# section's HTML before and after (a render of every section per delta, and
# a "before" each follower would need for its own position), or this set:
# held to it by the test that replays a store and compares the page each
# delta patches with a fresh render.
_BOARD = (
    TransitionEntry,
    CheckRemovedEntry,
    ConfigEntry,
    CheckQuarantinedEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    DeliveredEntry,
)


# The model: the shard answer and what the board adds to it, from a view.


def threshold_of(definition: Mapping[str, object] | None) -> float | None:
    """A threshold check's threshold, None for anything else or not recorded."""
    if definition is None or definition.get("type") != "threshold":
        return None
    value = definition.get("threshold")
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def board_alerts(view: ShardView, answer: Json, definition: Definition) -> list[Json]:
    """Each open alert, as the answer has it, with what its row shows: its
    identity's threshold (None when not recorded), whether its decisions
    were delivered (`notified`: no decision waits behind a delivery problem,
    evidence.py's `blocked_by`), and whether a quarantine holds it
    (`frozen`, evidence.py's `frozen_since`). The same derivations as its
    alert page's, so a row and its page never disagree.

    The cost: both are derived per open alert on every board delta (a walk of
    the episode's facts and deliveries, and one timeline lookup for the
    failing delivery), not kept per LSN. Options were caching them by the
    view's LSN (one more cache to invalidate exactly when a decision, a
    delivery or a problem moves them, and an equivalence test of its own)
    or deriving them (this): the board shows its open alerts, a few dozen
    at most on a healthy shard, each walk the length of one episode. What
    would change it: a shard with thousands of open alerts, measured.
    """
    out = []
    for alert, episode in zip(answer["open_alerts"], view.open_alerts(), strict=True):
        out.append(
            {
                **alert,
                "threshold": threshold_of(definition(alert["identity"])),
                "notified": blocked_by(view, episode) is None,
                "frozen": frozen_since(episode) is not None,
            }
        )
    return out


def check_rows(view: ShardView, alerts: Sequence[Json], definition: Definition) -> list[Json]:
    """Every check as a row: its section, its answer (evidence.py's `check`,
    drawn as its strip on the axis every row shares, row_strips.py's
    `shared_axis`), its state (the strip's last segment: FROZEN while
    quarantined, dead when no config runs it, FIRING with an open alert,
    else OK), its open alerts and how many of them were notified."""
    summaries = view.checks()
    answers = {name: check(view, name, definition) for name in summaries}
    axis = shared_axis(list(answers.values()))
    rows = []
    for name, summary in summaries.items():
        answer = answers[name]
        mine = [a for a in alerts if a["check"] == name]
        rows.append(
            {
                "name": name,
                "section": summary.section,
                "answer": answer,
                "axis": axis,
                "state": history_spans(answer)[0][-1].kind,
                "open": len(mine),
                "notified": sum(1 for a in mine if a["notified"]),
            }
        )
    return rows


def board_model(
    view: ShardView, definition: Definition = unknown, newest: int | None = None
) -> Json:
    """What the board's sections show (all but the timeline), as of the view's
    LSN: the shard answer, the open alerts' rows, each open problem with its
    answer and its fact (for its wall time), the notifications owed, the
    checks' rows, and `newest`, the newest sample time the log holds (where
    an open alert's FIRING ends; None: not said)."""
    answer = shard(view)
    alerts = board_alerts(view, answer, definition)
    return {
        "lsn": view.lsn,
        "shard": answer,
        "alerts": alerts,
        "problems": list(zip(answer["problems"], view.problems(), strict=True)),
        "owed": view.owed(),
        "newest": newest,
        "checks": check_rows(view, alerts, definition),
    }


def page_model(
    view: ShardView, definition: Definition = unknown, newest: int | None = None
) -> Json:
    """What the shard page shows, as of the view's LSN."""
    model = board_model(view, definition, newest)
    return {**model, "timeline": timeline(view, None, PAGE_ROWS)}


# The header.


def lsn_fragment(lsn: int) -> str:
    return f'<span id="lsn" title="the last audit entry folded">LSN {esc(lsn)}</span>'


def problem_count(answer: Json) -> str:
    """The header's count of open problems, a link to them."""
    count = len(answer["problems"])
    said = "no problems" if count == 0 else f"{count} problem{'s' if count > 1 else ''}"
    tone = "none" if count == 0 else "problem"
    return (
        f'<a id="problem-count" class="{tone}" href="#problems">'
        f"{icon('triangle-alert' if count else 'circle-check')}{said}</a>"
    )


def _troubles(reader: Json) -> list[str]:
    return [
        f"{what}: {reader[key]}"
        for key, what in (
            ("audit_problem", "audit"),
            ("series_problem", "series log"),
            ("poller_failure", "poller stopped"),
        )
        if reader[key] is not None
    ]


def _doubts(reader: Json) -> list[str]:
    return [
        f"{what} could not be read ({reader[key]}); retrying"
        for key, what in (("audit_doubt", "audit.log"), ("series_doubt", "the series log"))
        if reader[key] is not None
    ]


def reader_status(reader: Json) -> str:
    """The header's word on how this process follows the shard: caught up,
    catching up, retrying a read that failed, or stopped (the why of either
    is the banner, `log_banner`)."""
    if _troubles(reader):
        return f'<span id="reader" class="reader degraded">{icon("file-warning")}stopped</span>'
    if _doubts(reader):
        return f'<span id="reader" class="reader behind">{icon("hourglass")}retrying</span>'
    if reader["caught_up"]:
        return f'<span id="reader" class="reader ok">{icon("check")}caught up</span>'
    return f'<span id="reader" class="reader behind">{icon("hourglass")}catching up</span>'


def log_banner(reader: Json) -> str:
    """Why this process stopped following the shard, as a banner beside the
    others (`#reader-problem`, after `#problems`): a log it can't read is a
    problem of the board's, not a word in its header. Empty while it reads.

    Why not inside `#problems`: the reader's state comes in its own event
    (`reader`), every few seconds while catching up, and `#problems` comes
    with the board's deltas; one section swapped by two events would be
    rendered from two states. Options were the header line (what it was:
    the one problem that said nothing above the checks) or this."""
    lines = "".join(f'<div class="err">{esc(t)}</div>' for t in _troubles(reader))
    banner = (
        f'<div class="banner unreadable" data-problem="log_unreadable">'
        f'<div class="what">{icon("file-warning")}log unreadable</div>{lines}</div>'
        if lines
        else ""
    )
    # A read retried each poll (an OSError, never believed: second_look.py) is
    # no problem of the board's, but its why is said while it lasts.
    retried = "".join(f'<div class="err">{esc(t)}</div>' for t in _doubts(reader))
    banner += (
        f'<div class="banner retrying" data-doubt="">'
        f'<div class="what">{icon("hourglass")}reading again</div>{retried}</div>'
        if retried
        else ""
    )
    return f'<div id="reader-problem">{banner}</div>'


# The banners: one per open problem, its impact counted from the rows.


def problems_section(model: Json) -> str:
    """The open problems, oldest first, as banners, each with its impact: the
    notifications a failing delivery owes (the view's count, over open and
    closed episodes alike: an alert that resolved with nobody told is owed
    too), or the open alerts a quarantine froze, counted from the same rows
    `#open-alerts` lists."""
    alerts = model["alerts"]
    banners = []
    for answer, problem in model["problems"]:
        since = time_html(problem.since_at, "wall")
        key = f' data-key="p-{esc(answer["id"])}"'
        error = f'<div class="err">{esc(answer["error"])}</div>'
        if answer["kind"] == "delivery_failing":
            owed = model["owed"]
            banners.append(
                f'<div class="banner failing" data-problem="delivery_failing"{key}'
                f' data-owed="{owed}">'
                f'<div class="what">{icon("bell-off")}delivery failing</div>'
                f'<div class="impact"><b>{owed}</b> notification{"" if owed == 1 else "s"}'
                " owed</div>"
                f'<div class="since">since {since}</div>{error}'
                f'<a class="act" href="#f-{esc(answer["since"]["lsn"])}">'
                f"LSN {esc(answer['since']['lsn'])}</a></div>"
            )
            continue
        held = sum(1 for a in alerts if a["frozen"] and a["identity"] == answer["subject"])
        name = check_name(answer["subject"])
        cause = answer["cause"]
        on = (
            ""
            if cause is None
            else f'<div class="err">on {esc(cause["series"])} = {cause["value"]}</div>'
        )
        banners.append(
            f'<div class="banner frozen" data-problem="check_quarantined"{key}'
            f' data-frozen="{held}" title="{esc(answer["subject"])}">'
            f'<div class="what">{icon("snowflake")}{esc(name)} quarantined</div>'
            f'<div class="impact"><b>{held}</b> frozen</div>'
            f'<div class="since">since {since}</div>{error}{on}'
            # The fact itself, on its check's page (its facts have ids there):
            # the quarantine, its error and its failing sample.
            f'<a class="act" href="{esc(check_href(name))}#f-{esc(answer["since"]["lsn"])}">'
            f"LSN {esc(answer['since']['lsn'])}</a></div>"
        )
    body = "".join(banners) or '<p class="none" data-empty="">no open problems</p>'
    return f'<section id="problems" aria-label="problems">{body}</section>'


# The checks table.


def checks_section(rows: Sequence[Json]) -> str:
    """A row per check: its name, its state badge (FIRING with its count), its
    history strip, and how many of its open alerts were notified."""
    items = []
    for row in rows:
        state, name = row["state"], row["name"]
        count = row["open"] if state == "firing" else None
        told = ""
        if row["open"]:
            told = f"{row['notified']} of {row['open']} notified"
        identity = row["answer"]["live_identity"] or "no config runs it"
        items.append(
            f'<li class="row" data-check="{esc(name)}" data-state="{esc(state)}"'
            f' data-key="c-{esc(name)}">'
            f'<div class="name" title="{esc(identity)}"><a href="{esc(check_href(name))}">'
            f"{esc(name)}</a></div>"
            f'<div class="state">{badge(state, count)}</div>'
            f'<div class="history">{row_strip(row["answer"], STRIP_WIDTH, row["axis"])}</div>'
            f'<div class="told">{esc(told)}</div></li>'
        )
    body = (
        f'<ul class="rows checks">{"".join(items)}</ul>'
        if items
        else '<p class="none" data-empty="">no checks yet</p>'
    )
    return f'<section id="checks"><h2>checks · {len(items)}</h2>{body}</section>'


# The open alerts.


def _value_text(opened: Json, threshold: float | None) -> str:
    """Why it opened: each deciding value against its threshold when recorded."""
    values = [str(sample["value"]) for sample in opened["inputs"]]
    if threshold is not None:
        values = [f"{value} > {threshold:g}" for value in values]
    return "; ".join(values) or opened["cause"]


def told_html(notified: bool) -> str:
    """Whether anyone was told: sent ✓, or not sent ✗. The mark once: a check
    icon beside the ✓ read as "✓ ✓"."""
    return (
        '<div class="told yes">sent ✓</div>'
        if notified
        else '<div class="told no">not sent ✗</div>'
    )


def open_alerts(alerts: Sequence[Json], newest: int | None = None) -> str:
    """The open alerts, oldest first (the first is often the cause): FIRING, or
    FROZEN while its check's quarantine holds it; its value against its
    threshold; since when, and how long it has fired up to `newest`; and
    whether anyone was told."""
    rows = []
    for alert in alerts:
        opened = alert["opened"]
        state = "frozen" if alert["frozen"] else "firing"
        href = alert_href(alert["check"], alert["group_key"], opened["lsn"])
        rows.append(
            f'<li class="row" data-notified="{"yes" if alert["notified"] else "no"}"'
            f' data-state="{state}" data-key="a-{esc(href)}" title="{esc(alert["identity"])}">'
            f'<div class="name"><a href="{esc(href)}">{esc(alert["check"])}'
            f" · {esc(screen_text(group_text(alert['group'])))}</a></div>"
            f'<div class="state">{badge(state)}</div>'
            f'<div class="value">{esc(_value_text(opened, alert["threshold"]))}</div>'
            f'<div class="since">{time_html(opened["at"], opened["clock"])}'
            f" {firing_html(opened, None, newest)}</div>"
            f"{told_html(alert['notified'])}</li>"
        )
    body = (
        f'<ul class="rows alerts">{"".join(rows)}</ul>'
        if rows
        else '<p class="none" data-empty="">no open alerts</p>'
    )
    return f'<section id="open-alerts"><h2>open alerts · {len(rows)}</h2>{body}</section>'


def stream_url(position: str) -> str:
    """Where the page's stream starts: its position."""
    return f"/events?after={position}"


def shard_page(model: Json, reader: Json, position: str, assets: Assets = BARE) -> str:
    """The shard page, whole, rendered at `position` (an event id)."""
    answer = model["shard"]
    body = (
        header(
            assets,
            f'<span class="where">shard explorer</span> {lsn_fragment(model["lsn"])}'
            f" {problem_count(answer)} {reader_status(reader)}",
        )
        + f'<main class="board">{problems_section(model)}{log_banner(reader)}'
        f"{checks_section(model['checks'])}"
        f"{open_alerts(model['alerts'], model['newest'])}"
        f"{timeline_section(model['timeline'])}</main>"
        # Two swappers: the board's deltas run as a view transition (a row
        # that moves is seen moving, shard.css); the reader's state, every few
        # seconds while catching up, swaps without one: nothing on the board
        # moved, and a transition would freeze the page for its length.
        '<div id="stream" sse-swap="delta,reset" hx-swap="none" hidden></div>'
        '<div id="reader-stream" sse-swap="reader" hx-swap="none transition:false" hidden></div>'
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


_RUN_KIND = {DeliveryFailingEntry: "delivery_failing", DeliveryRestoredEntry: "delivery_restored"}


def _shape(entries: Sequence[AuditEntry]) -> list[tuple[bool, tuple[int, ...]]]:
    """The blocks a list of timeline entries renders as: (collapsed, LSNs)."""
    kinds = [_RUN_KIND.get(type(entry), "other") for entry in entries]
    return [
        (end - start > 1, tuple(entry.lsn for entry in entries[start:end]))
        for start, end in blocks(kinds)
    ]


def _timeline_delta(view: ShardView, new: list[str]) -> list[str]:
    """The new rows prepended, and the rows they push past PAGE_ROWS deleted, so
    the live list stays the newest PAGE_ROWS: the client holds exactly those
    (the page's first render, each delta since), so which rows fall out is
    known here, by id. Pages a reader loaded (#timeline-older) go with them:
    once rows fall out between them and the list, they no longer join it,
    and the button starts again below the list. Options were letting the
    list grow (a page left open for a week holds every fact of the week) or
    a client script trimming it (our own JS, for a count the server knows).

    A collapsed run is one block of rows, so a prepend that joins a run, or a
    trim that cuts one, would leave the page grouped otherwise than a fresh
    render groups it. When the blocks the patch would give differ from a
    fresh render's (compared by LSN, no HTML rendered), the whole list is
    sent instead. Options were a run's rows kept flat in the live list
    (the run collapsed only on a reload: the live page and the reloaded one
    tell a flapping notifier differently) or this: the common delta stays a
    prepend, and the rare one is a list of PAGE_ROWS rows.
    """
    entries = view.timeline(None, PAGE_ROWS + len(new))
    kept = {entry.lsn for entry in entries[:PAGE_ROWS]}
    patched = _shape(entries[: len(new)]) + [
        block for block in _shape(entries[len(new) :]) if block[0] or block[1][0] in kept
    ]
    if len(new) >= PAGE_ROWS or patched != _shape(entries[:PAGE_ROWS]):
        return [_oob(timeline_section(timeline(view, None, PAGE_ROWS)))]
    parts = [f'<ol hx-swap-oob="afterbegin:#timeline-rows">{"".join(new)}</ol>']
    gone = entries[PAGE_ROWS:]
    if gone:
        parts += [f'<li hx-swap-oob="delete" id="f-{entry.lsn}"></li>' for entry in gone]
        parts.append('<ol hx-swap-oob="true" id="timeline-older" class="facts"></ol>')
        parts.append(_oob(more_button(entries[PAGE_ROWS - 1].lsn)))
    return parts


def _board(view: ShardView, definition: Definition, newest: int | None) -> list[str]:
    """The board's sections, rendered from the view as it is: the banners and
    their count, the checks, the open alerts."""
    model = board_model(view, definition, newest)
    return [
        _oob(problems_section(model)),
        _oob(problem_count(model["shard"])),
        _oob(checks_section(model["checks"])),
        _oob(open_alerts(model["alerts"], model["newest"])),
    ]


def delta_fragments(
    view: ShardView,
    rows: Sequence[tuple[tuple[int, int], AuditEntry]],
    definition: Definition = unknown,
    newest: int | None = None,
) -> str:
    """The `delta` event: the board's sections when `rows` (the entries folded
    since the client's position) can have moved them (`_BOARD`), rendered
    from `view` as it is, and the new timeline rows, newest first,
    prepended."""
    parts = [_oob(lsn_fragment(view.lsn))]
    if any(isinstance(entry, _BOARD) for _, entry in rows):
        parts += _board(view, definition, newest)
    new = [
        fact_row(fact(entry, Position(*position)), f"f-{entry.lsn}")
        for position, entry in reversed(rows)
        if _on_timeline(view, entry, position)
    ]
    if new:
        parts += _timeline_delta(view, new)
    return "".join(parts)


def reset_fragments(
    view: ShardView, definition: Definition = unknown, newest: int | None = None
) -> str:
    """The `reset` event: every section the stream keeps, whole."""
    model = page_model(view, definition, newest)
    return "".join(
        _oob(fragment)
        for fragment in (
            lsn_fragment(model["lsn"]),
            problem_count(model["shard"]),
            problems_section(model),
            checks_section(model["checks"]),
            open_alerts(model["alerts"], model["newest"]),
            timeline_section(model["timeline"]),
        )
    )


def reader_event(reader: Json) -> str:
    """The `reader` event: the reader state, alone (its header word and its
    banner)."""
    return _oob(reader_status(reader)) + _oob(log_banner(reader))


def page_renderers(
    definition: Definition = unknown, newest: Callable[[], int | None] = lambda: None
) -> dict[str, Callable]:
    """What `query`'s stream sends, as the page swaps it (LiveShard's renderers),
    with `definition` for the alert rows' thresholds and `newest` for how
    long they have fired (the series log's newest sample time, asked at
    each render, as a fresh page asks it)."""
    return {
        "render_delta": lambda view, rows: delta_fragments(view, rows, definition, newest()),
        "render_reset": lambda view: reset_fragments(view, definition, newest()),
        "render_reader": reader_event,
    }


"""The renderers without definitions (no config)."""
