"""The status page's timeline, as HTML: the facts that belong to no one check or
alert (ShardView), newest first, a page of them at a time, and a run of a
flapping delivery collapsed into one line that opens to every one of its
facts. fragments.py renders the page and its stream around it; the stream's
delta keeps the live list as a fresh render groups it
(fragments.py, `_timeline_delta`).
"""

from collections.abc import Sequence

from gregoreo.query.application.evidence import TimelineAnswer
from gregoreo.query.application.facts import FactRow
from gregoreo.query.application.page_parts import (
    BARE,
    Assets,
    as_of_header,
    document,
    fact_id,
    fact_row,
    icon,
    path,
    time_html,
)
from gregoreo.query.application.svg import esc

# The newest page of rows in #timeline-rows, the older pages a
# reader asks for in #timeline-older, and the button for the next one.

RUN_KINDS = frozenset({"delivery_failed", "delivery_restored"})
TIMELINE_RUN = 4
"""Rows of a failed/restored run collapsed into one: two pairs or more. One
pair reads as two plain rows; past that, a flapping delivery fills the
timeline with the same two lines."""


def blocks(kinds: Sequence[str]) -> list[tuple[int, int]]:
    """[start, end) of each block of a list of rows, by their kinds: a run of
    TIMELINE_RUN or more rows alternating delivery failed and restored is one
    block (collapsed); any other row is a block of its own."""
    out: list[tuple[int, int]] = []
    i = 0
    while i < len(kinds):
        j = i + 1
        while (
            j < len(kinds)
            and kinds[j] in RUN_KINDS
            and kinds[j - 1] in RUN_KINDS
            and kinds[j] != kinds[j - 1]
        ):
            j += 1
        if j - i < TIMELINE_RUN:
            j = i + 1
        out.append((i, j))
        i = j
    return out


def timeline_rows(page: TimelineAnswer) -> str:
    """A timeline page's rows, newest first, each with its id; runs of a
    flapping delivery collapsed (`blocks`), every row still there by id."""

    def _row_id(row: FactRow) -> str:
        # The timeline holds at most one fact per LSN (ShardView._page); its id is
        # still the full one (`fact_id`), so the trim deletes what was drawn.
        return fact_id(row["lsn"], row["position"]["index"])

    def _run(rows: Sequence[FactRow]) -> str:
        """A collapsed run, newest first: one line saying how many times delivery
        failed and was restored, from when to when, opening to every row."""
        failing = sum(1 for row in rows if row["kind"] == "delivery_failed")
        first, last = rows[-1], rows[0]
        return (
            '<li class="run"><details><summary>'
            f'<div class="what">{icon("bell-off", "problem")}delivery failed ↔ restored'
            f" <b>×{failing}</b></div>"
            f'<div class="span">{time_html(first["at"], first["clock"])}'
            f" – {time_html(last['at'], last['clock'])}</div></summary>"
            f'<ol class="facts">{"".join(fact_row(row, _row_id(row)) for row in rows)}</ol>'
            "</details></li>"
        )

    rows = page["facts"]
    out: list[str] = []
    for start, end in blocks([row["kind"] for row in rows]):
        if end - start == 1:
            out.append(fact_row(rows[start], _row_id(rows[start])))
        else:
            out.append(_run(rows[start:end]))
    return "".join(out)


def more_button(before: int | None) -> str:
    if before is None:
        return '<div id="timeline-more"></div>'
    href = f"/fragments/timeline?before={before}"
    return (
        f'<div id="timeline-more"><button hx-get="{esc(href)}" hx-target="#timeline-more"'
        ' hx-swap="outerHTML">older facts</button></div>'
    )


def timeline_more(page: TimelineAnswer) -> str:
    """The button that fetches the next older page in its own place; empty
    (and still there, by id) when this page is the last."""
    return more_button(page["next"])


def timeline_section(page: TimelineAnswer, note: str = "") -> str:
    """The timeline's section: its newest page of rows, the list older pages
    are appended to, the button for the next one, then `note` (HTML; "no facts" for a page
    with none and no note of its own)."""
    if not page["facts"]:
        note = note or '<p class="none" data-empty="">no facts</p>'
    return (
        '<section id="timeline"><h2 title="the facts of no one check or alert: drops,'
        " retention, compaction, scraping leaders, delivery trouble;"
        " a check's and an alert's facts are on their pages\">shard timeline</h2>"
        f'<ol id="timeline-rows" class="facts">{timeline_rows(page)}</ol>'
        f'<ol id="timeline-older" class="facts"></ol>{timeline_more(page)}{note}</section>'
    )


def timeline_page(page: TimelineAnswer, before: int | None = None) -> str:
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


def timeline_from(
    page: TimelineAnswer, before: int, assets: Assets = BARE, newest: int | None = None
) -> str:
    """`/timeline?before=LSN`: the timeline's own page, from the newest fact
    below `before` down, with the button for each older page (htmx, as on
    the status page; no stream: the page is as of its LSN, and nothing
    trims it). A banner whose fact has left the status page's newest
    PAGE_ROWS links here (board.py, `_fact_place`), and an alert's who knows
    card always does (alert_cards.py, `_evidence`). `newest`, the newest
    sample time the log holds, is the day its moments are said against, as
    on the status page (page_parts.document). With no fact below `before`,
    it says so."""
    none = "" if page["facts"] else f'<p class="none">no facts below LSN {esc(before)}</p>'
    body = as_of_header(assets, page["lsn"]) + (
        f"<main>{path(current=f'timeline below LSN {esc(before)}')}"
        f"{timeline_section(page, none)}</main>"
    )
    return document(
        f"gregoreo · timeline below LSN {before}",
        body,
        assets,
        scripts=(assets.htmx,),
        newest=newest,
    )
