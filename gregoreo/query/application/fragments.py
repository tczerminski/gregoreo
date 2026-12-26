"""The shard explorer's status page, a status board: HTML built on the server from
the evidence answers (evidence.py), in fragments a live stream swaps in
place (docs/adr/0031). What the board's sections show, as data, is
board.py's; an alert's page is alert_page.py's and a check's pages.py's; the parts all
of them share are page_parts.py's; the timeline's rows are
timeline_html.py's.

The page answers one question: is anything wrong, and does anyone know? Top
to bottom (docs/adr/0045, the status board):

- `#problems` (banners.py): a banner per open problem, with its impact counted
  from the same rows the page lists below it (how many notifications are
  owed, how many open alerts a quarantine holds), its age, its error, and a link
  to its fact; with no delivery problem open, what is owed: a quiet line
  while it waits, a banner once it is overdue;
- `#reader-problem`: a banner when this process can't read the shard's
  logs (`log_banner`), carried by the `reader` event;
- `#checks`: a row per check, its state as a badge (with the count of its
  open alerts), its history strip (bucketed, on one axis for every row),
  and how many of its open alerts were sent;
- `#open-alerts`: a row per open alert, its state, its value against its
  threshold, since when, and whether anyone was told (✓, owed, or ✗);
- `#timeline`: the facts that belong to no one check or alert (ShardView),
  newest first, `PAGE_ROWS` of them, older pages on demand
  (`/fragments/timeline?before=LSN`); a run of delivery failed and
  restored, again and again, collapsed into one line that opens to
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

The status page carries its position (`sse-connect="/events?after=..."`),
the audit position its sections were rendered at, so the stream starts
exactly there: nothing that lands between the render and the connect is
lost or sent twice. Every stream starts with the reader state (a `reader`
event), so a page never shows one older than its stream's.
"""

from collections.abc import Callable, Sequence
from typing import Literal

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.labels import Labels
from gregoreo.query.application.banners import problems_section
from gregoreo.query.application.board import (
    BoardAlert,
    BoardModel,
    CheckRow,
    Definition,
    board_model,
    unknown,
)
from gregoreo.query.application.board_watch import BoardWatch
from gregoreo.query.application.evidence import Opened, ShardAnswer, TimelineAnswer, timeline
from gregoreo.query.application.facts import fact
from gregoreo.query.application.live_shard import LiveShard, Reader
from gregoreo.query.application.page_parts import (
    BARE,
    PAGE_ROWS,
    Assets,
    alert_href,
    badge,
    check_href,
    check_name,
    document,
    fact_id,
    fact_row,
    firing_html,
    group_text,
    header,
    icon,
    path,
    screen_text,
    threshold_text,
    time_html,
)
from gregoreo.query.application.row_strips import row_strip
from gregoreo.query.application.svg import esc
from gregoreo.query.application.timeline_html import (
    blocks,
    more_button,
    timeline_from,
    timeline_page,
    timeline_section,
)
from gregoreo.query.domain.episodes import Position, group_key
from gregoreo.query.domain.shard_view import ShardView

__all__ = [
    "PAGE_ROWS",
    "Assets",
    "checks_section",
    "delta_fragments",
    "overdue_fragments",
    "page_model",
    "page_renderers",
    "problem_count",
    "reader_event",
    "reset_fragments",
    "status_page",
    "stream_url",
    "timeline_from",
    "timeline_page",
    "unknown",
]

STRIP_WIDTH = 240
"""A check row's history strip, in its own units: stretched to its cell's width."""

# Which entries move the board. On a status board an alert's row says whether
# anyone was told, its check's row how many were, and the banners count the
# rows: a decision, a definition, a removal, a quarantine, a delivery and a
# delivery problem's start and end each can move all of them (a decision
# is one more not sent until its delivery is recorded). An entry of any
# other kind (drops, retention, compaction, scraping facts) changes the timeline only.
# Options were a table of the exact sections per kind (it no longer narrows
# anything: each of these kinds can move each section), comparing each
# section's HTML before and after (a render of every section per delta, and
# a "before" each follower would need for its own position), or this set:
# held to it by the test that replays a store and compares the page each
# delta patches with a fresh render.
_BOARD = (
    TransitionEntry,
    CheckDefinedEntry,
    CheckRemovedEntry,
    CheckQuarantinedEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    DeliveredEntry,
)


# The model: the shard answer and what the board adds to it, from a view.


class PageModel(BoardModel):
    """What the status page shows (`page_model`): the board's model and the
    timeline's newest page. Read by the renderers as the answers are, so
    typed as they are (facts.py)."""

    timeline: TimelineAnswer


def page_model(
    view: ShardView,
    definition: Definition = unknown,
    newest: int | None = None,
    overdue: BoardWatch.Overdue | None = None,
) -> PageModel:
    """What the status page shows, as of the view's LSN."""
    model = board_model(view, definition, newest, overdue)
    return {**model, "timeline": timeline(view, None, PAGE_ROWS)}


# The header.


def lsn_fragment(lsn: int) -> str:
    return f'<span id="lsn" title="the last audit entry folded">LSN {esc(lsn)}</span>'


def problem_count(answer: ShardAnswer, *, overdue: bool) -> str:
    """The header's count of open problems, a link to them. An overdue delivery
    counts as one, though no fact opened it: the header counts what the board
    shows as wrong, and "no problems" over its banner would deny it."""
    count = len(answer["problems"]) + overdue
    said = "no problems" if count == 0 else f"{count} problem{'s' if count > 1 else ''}"
    tone = "none" if count == 0 else "problem"
    return (
        f'<a id="problem-count" class="{tone}" href="#problems">'
        f"{icon('triangle-alert' if count else 'circle-check')}{said}</a>"
    )


def _troubles(reader: Reader) -> list[str]:
    # Each key read by its literal name, so the type checker knows its value.
    return [
        f"{what}: {said}"
        for what, said in (
            ("audit", reader["audit_problem"]),
            ("series log", reader["series_problem"]),
            ("poller stopped", reader["poller_failure"]),
        )
        if said is not None
    ]


def _doubts(reader: Reader) -> list[str]:
    return [
        f"{what} could not be read ({said}); retrying"
        for what, said in (
            ("audit.log", reader["audit_doubt"]),
            ("the series log", reader["series_doubt"]),
        )
        if said is not None
    ]


def reader_status(reader: Reader) -> str:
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


def log_banner(reader: Reader) -> str:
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


# The checks table.


def checks_section(rows: Sequence[CheckRow]) -> str:
    """A row per check: its name, its state badge (firing with its count), its
    history strip, and how many of its open alerts were sent."""
    items: list[str] = []
    for row in rows:
        state, name = row["state"], row["name"]
        count = row["open"] if state == "firing" else None
        told = ""
        if row["open"]:
            told = f"{row['sent']} of {row['open']} sent"
        identity = row["answer"]["live_identity"] or "no version runs"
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


def told_html(told: Literal["sent", "owed", "not sent"]) -> str:
    """Whether anyone was told: sent ✓, owed, or not sent ✗. The mark once: a check
    icon beside the ✓ read as "✓ ✓". None on "owed": nothing is wrong yet."""
    if told == "owed":
        return '<div class="told sub">owed</div>'
    if told == "sent":
        return '<div class="told yes">sent ✓</div>'
    return '<div class="told no">not sent ✗</div>'


def open_alerts(alerts: Sequence[BoardAlert], newest: int | None = None) -> str:
    """The open alerts, oldest first (the first is often the cause): each
    firing (an alert is ok or firing, never anything else), with
    quarantined beside its check's name while its check's quarantine holds
    it (the quarantine is the check's state, on the check axis, so it
    stands by the check, not in the alert's state cell); its value against
    its threshold; since when, and how long it has fired up to `newest`;
    and whether anyone was told."""

    def _value_text(opened: Opened, threshold: float | None) -> str:
        """Why it opened: each deciding value against its threshold when recorded, or the
        definition that no sample had to follow."""
        values = [str(sample["value"]) for sample in opened["inputs"]]
        if threshold is not None:
            values = [f"{value} > {threshold_text(threshold)}" for value in values]
        return "; ".join(values) or "check defined"

    rows: list[str] = []
    for alert in alerts:
        opened = alert["opened"]
        href = alert_href(alert["check"], alert["group_key"], opened["lsn"])
        rows.append(
            f'<li class="row" data-sent="{"yes" if alert["sent"] else "no"}"'
            f' data-state="firing" data-key="a-{esc(href)}" title="{esc(alert["identity"])}">'
            f'<div class="name"><a href="{esc(href)}">{esc(alert["check"])}'
            f" · {esc(screen_text(group_text(alert['group'])))}</a>"
            f"{badge('quarantined') if alert['quarantined'] else ''}</div>"
            f'<div class="state">{badge("firing")}</div>'
            f'<div class="value">{esc(_value_text(opened, alert["threshold"]))}</div>'
            f'<div class="since">{time_html(opened["at"], opened["clock"])}'
            f" {firing_html(opened, None, newest)}</div>"
            f"{told_html(alert['told'])}</li>"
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


def status_page(model: PageModel, reader: Reader, position: str, assets: Assets = BARE) -> str:
    """The status page, whole, rendered at `position` (an event id)."""
    count = problem_count(model["shard"], overdue=model["owed_case"] == "overdue")
    body = (
        header(
            assets,
            f'<span class="where">shard explorer</span> {lsn_fragment(model["lsn"])}'
            f" {count} {reader_status(reader)}",
        )
        # The path, the page's heading, as on every page: here its one crumb.
        + f'<main class="board">{path()}{problems_section(model)}{log_banner(reader)}'
        # The open alerts under the banners, the whole width: impact first,
        # problems, then what fires. In the left column beside the timeline,
        # a row had half a 1440 px screen, and a since said with its day
        # ("2024-12-12 10:46:45 UTC+01:00 data", then how long it fired)
        # took three lines of it, a short alert five lines tall, while the
        # right half held the timeline's short rows. Options were narrowing
        # the other cells (the value and "sent" have no room to give) or
        # this: across the width, a row is a line, its since a second.
        + open_alerts(model["alerts"], model["newest"])
        # Side by side where the screen holds both (shard.css, `.columns`):
        # the checks, then the timeline.
        + f'<div class="columns"><div class="column">{checks_section(model["checks"])}</div>'
        f'<div class="column">{timeline_section(model["timeline"])}</div></div></main>'
        # Two swappers: the board's deltas run as a view transition (a row
        # that moves is seen moving, shard.css); the reader's state, every few
        # seconds while catching up, swaps without one: nothing on the board
        # moved, and a transition would freeze the page for its length. `overdue`
        # goes with the deltas: it changes the board as they do.
        '<div id="stream" sse-swap="delta,reset,overdue" hx-swap="none" hidden></div>'
        '<div id="reader-stream" sse-swap="reader" hx-swap="none transition:false" hidden></div>'
    )
    live = f' hx-ext="sse" sse-connect="{esc(stream_url(position))}"'
    return document("gregoreo · status", body, assets, live=live, newest=model["newest"])


# The stream's events: what changed, as fragments swapped by id.


def _oob(fragment: str) -> str:
    """A section marked to replace its namesake (by id) out of band: the
    attribute goes right after its tag's name."""
    name, _, rest = fragment.partition(" ")
    return f'{name} hx-swap-oob="true" {rest}'


_RUN_KIND = {DeliveryFailedEntry: "delivery_failed", DeliveryRestoredEntry: "delivery_restored"}


def board_fragments(
    view: ShardView,
    definition: Definition,
    newest: int | None,
    overdue: BoardWatch.Overdue | None,
) -> list[str]:
    """The board's sections, rendered from the view as it is: the banners and
    their count, the checks, the open alerts."""
    model = board_model(view, definition, newest, overdue)
    return [
        _oob(problems_section(model)),
        _oob(problem_count(model["shard"], overdue=model["owed_case"] == "overdue")),
        _oob(checks_section(model["checks"])),
        _oob(open_alerts(model["alerts"], model["newest"])),
    ]


def delta_fragments(
    view: ShardView,
    rows: Sequence[tuple[tuple[int, int], AuditEntry]],
    definition: Definition = unknown,
    newest: int | None = None,
    overdue: BoardWatch.Overdue | None = None,
) -> str:
    """The `delta` event: the board's sections when `rows` (the entries folded
    since the client's position) can have moved them (`_BOARD`), rendered
    from `view` as it is, the new timeline rows, newest first, prepended,
    and the episode of each fact in `rows` that has one (`data-fact-check`,
    `data-fact-group`: `_fact_marker`)."""

    def _on_timeline(entry: AuditEntry, position: tuple[int, int]) -> bool:
        # The timeline holds at most one entry per LSN (ShardView._page): the one
        # just below LSN + 1 is this entry exactly when it is on it.
        return view.timeline_positions(entry.lsn + 1, 1) == [position]

    def _timeline_delta() -> list[str]:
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
        tell a flapping delivery differently) or this: the common delta stays a
        prepend, and the rare one is a list of PAGE_ROWS rows. So it is when the
        new rows hold a run of their own: prepended, each is a flat row, and the
        page would show four of them where a fresh one shows a run "×2".

        The first facts bring the whole section too, which takes "no facts" away. Options
        were a style that hides it beside a row (every page would carry the words) or this.
        """
        entries = view.timeline(None, PAGE_ROWS + len(new))
        kept = {entry.lsn for entry in entries[:PAGE_ROWS]}
        added = _shape(entries[: len(new)])
        holds_run = any(collapsed for collapsed, _ in added)
        patched = added + [
            block for block in _shape(entries[len(new) :]) if block[0] or block[1][0] in kept
        ]
        if (
            len(entries) == len(new)
            or len(new) >= PAGE_ROWS
            or holds_run
            or patched != _shape(entries[:PAGE_ROWS])
        ):
            return [_oob(timeline_section(timeline(view, None, PAGE_ROWS)))]
        patch = [f'<ol hx-swap-oob="afterbegin:#timeline-rows">{"".join(new)}</ol>']
        gone = entries[PAGE_ROWS:]
        if gone:
            # Each by the id it was drawn with (`fact_id`): its LSN and its place.
            places = view.timeline_positions(None, PAGE_ROWS + len(new))[PAGE_ROWS:]
            patch += [
                f'<li hx-swap-oob="delete" id="{fact_id(entry.lsn, index)}"></li>'
                for entry, (_, index) in zip(gone, places, strict=True)
            ]
            patch.append('<ol hx-swap-oob="true" id="timeline-older" class="facts"></ol>')
            patch.append(_oob(more_button(entries[PAGE_ROWS - 1].lsn)))
        return patch

    def _shape(entries: Sequence[AuditEntry]) -> list[tuple[bool, tuple[int, ...]]]:
        """The blocks a list of timeline entries renders as: (collapsed, LSNs)."""
        kinds = [_RUN_KIND.get(type(entry), "other") for entry in entries]
        return [
            (end - start > 1, tuple(entry.lsn for entry in entries[start:end]))
            for start, end in blocks(kinds)
        ]

    def _fact_episodes(entry: AuditEntry) -> list[tuple[str, Labels | None]]:
        """The episodes a fact is of, each as its check and its group: a
        decision's, a failing delivery's, each (check, group) a `Delivered`
        names, once, in its order. A fact of every episode of a check has
        no group (None): a definition, which changes them all, a removal, which
        closes them all, a quarantine, which freezes them all, and a delivery of a
        check's closing. None for a fact of no check (drops, scraping
        facts, compaction)."""
        match entry:
            case TransitionEntry():
                return [(entry.check, entry.group)]
            case CheckDefinedEntry():
                return [(entry.defined.check, None)]
            case CheckRemovedEntry():
                return [(entry.check, None)]
            case CheckQuarantinedEntry():
                return [(check_name(entry.fact.identity), None)]
            case DeliveryFailedEntry():
                return [(entry.fact.check, entry.fact.group)]
            case DeliveredEntry():
                names = [delivery.name for delivery in entry.delivered.deliveries]
                return list(dict.fromkeys((name.check, name.group) for name in names))
            case (  # pragma: no branch (every entry kind is a case)
                DeliveryRestoredEntry()
                | OperatorDropEntry()
                | TTLDropEntry()
                | RetentionEntry()
                | SegmentCompactedEntry()
                | ScrapingLeaderEntry()
                | ScrapersConfigEntry()
                | PhaseEntry()
            ):
                return []

    def _fact_marker(check: str, group: Labels | None) -> str:
        """A fact's marker in a delta: its check, and its episode's group key when
        it is one episode's (`data-fact-group`)."""
        key = "" if group is None else f' data-fact-group="{esc(group_key(group))}"'
        return f'<i hidden data-fact-check="{esc(check)}"{key}></i>'

    parts = [_oob(lsn_fragment(view.lsn))]
    new = [
        fact_row(fact(entry, Position(*position)), fact_id(entry.lsn, position[1]))
        for position, entry in reversed(rows)
        if _on_timeline(entry, position)
    ]
    # New timeline rows while a problem is open re-render the banners too:
    # they can push a failing delivery's row off the live list, and its
    # banner then links to the timeline's own page (board.py, `board_model`'s
    # `_fact_place`). Options were the trim telling when it cuts that very
    # row (the trim would have to know the problems) or this: a board render
    # per timeline fact during a problem, a rare pair.
    if any(isinstance(entry, _BOARD) for _, entry in rows) or (new and view.problems()):
        parts += board_fragments(view, definition, newest, overdue)
    if new:
        parts += _timeline_delta()
    # Each fact's episode (its check, and its group key when it is one
    # episode's), named for an open episode's page (alert_page.py, its newer facts
    # indicator), which listens to this stream with no board to patch. A
    # hidden element, not out of band: the status page's swapper takes the
    # delta with `hx-swap="none"`, so it lands nowhere there. Options were a
    # second event for alert pages (a second renderer per follower, for a
    # word) or the page's script reading the board's rows (an alert page has
    # none, and a fact of no row, a delivery, would go unseen). Matched on
    # the check alone, a per-host check's page lit for every host's fact.
    parts += [
        _fact_marker(check, group) for _, entry in rows for check, group in _fact_episodes(entry)
    ]
    return "".join(parts)


def overdue_fragments(
    view: ShardView,
    overdue: BoardWatch.Overdue,
    definition: Definition = unknown,
    newest: int | None = None,
) -> str:
    """The `overdue` event: the board's sections alone. A wait that turns overdue is
    no entry, so there is no LSN to move to and no row to add."""
    return "".join(board_fragments(view, definition, newest, overdue))


def reset_fragments(
    view: ShardView,
    definition: Definition = unknown,
    newest: int | None = None,
    overdue: BoardWatch.Overdue | None = None,
) -> str:
    """The `reset` event: every section the stream keeps, whole."""
    model = page_model(view, definition, newest, overdue)
    return "".join(
        _oob(fragment)
        for fragment in (
            lsn_fragment(model["lsn"]),
            problem_count(model["shard"], overdue=model["owed_case"] == "overdue"),
            problems_section(model),
            checks_section(model["checks"]),
            open_alerts(model["alerts"], model["newest"]),
            timeline_section(model["timeline"]),
        )
    )


def reader_event(reader: Reader) -> str:
    """The `reader` event: the reader state, alone (its header word and its
    banner)."""
    return _oob(reader_status(reader)) + _oob(log_banner(reader))


def page_renderers(
    definition: Definition = unknown,
    newest: Callable[[], int | None] = lambda: None,
    overdue: Callable[[], BoardWatch.Overdue | None] = lambda: None,
) -> LiveShard.Options:
    """What `query`'s stream sends, as the page swaps it (LiveShard's renderers),
    with `definition` for the alert rows' thresholds and `newest` for how
    long they have fired (the series log's newest sample time, asked at
    each render, as a fresh page asks it).

    `overdue` gives the overdue word, asked at each render too. The other option was a
    parameter of each renderer: the JSON ones would take a word they ignore. Cost: without
    it, a delta or a reset says "waiting" of what is overdue."""
    return {
        "render_delta": lambda view, rows: delta_fragments(
            view, rows, definition, newest(), overdue()
        ),
        "render_reset": lambda view: reset_fragments(view, definition, newest(), overdue()),
        "render_reader": reader_event,
        "render_overdue": lambda view, word: overdue_fragments(view, word, definition, newest()),
    }
