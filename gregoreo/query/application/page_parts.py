"""The parts every page of the shard explorer is built from: the document and
its header, links, state badges, icons, times with their clocks, and a
fact's row. fragments.py (the status page and its stream), alert_page.py
(an alert's page) and pages.py (a check's) compose them, so a badge, a time or a fact
reads the same on every page.

Pure functions, dicts in and HTML out, every value through `esc`.

The rules every part keeps (docs/adr/0045, the status board):

- **A state is colour plus an icon plus a word** (`badge`): firing red with
  a flame, quarantined yellow with a paused circle (`circle-pause`: a check
  taken out of dispatch), and so on; the word is the state as the domain
  spells it (docs/adr/0061). The icon is never
  alone: it is `aria-hidden`, and the word beside it is what a screen
  reader and a reader with the sprite blocked get.
- **Every time says its zone and its clock** (`time_html`): `10:42:00 UTC
  data` or `10:42:05 UTC wall`, in a `<time>` whose title holds the whole
  ISO time and the clock. The server says UTC; the page's script
  (static/zone.js) says it again in the zone the reader chose. Data time
  (a sample's own) and wall time (the writer's) can lie a year apart on a
  backfilled shard; a list that showed both without their labels would
  read as one timeline (gregoreo/query/docs/gotchas.md).
- **No full hash on screen** (`screen_text`): an identity's version or a
  group key is cut to four digits (`hot@7f64…`); the whole one is in the
  row's title.
"""

import re
import urllib.parse
from dataclasses import dataclass

from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query.application.evidence import Closed, Opened
from gregoreo.query.application.fact_text import CLOCKS, Row, glyph, parts, title, words
from gregoreo.query.application.facts import LabelsObject
from gregoreo.query.application.svg import esc

ICONS = "/static/icons.svg?v=1.91.0-80e6eba4"
"""The icon sprite's URL (static/icons.svg, Lucide 1.91.0).

One constant, not the page's `Assets`: an icon sits inside fragments the
stream sends (fragments.py, `delta_fragments`), and a delta must equal the
page's own render byte for byte (the page is patched, never reloaded). The
stream's renderers are made without the page's assets (`page_renderers`),
so an icon whose URL came from the assets would differ between the two.
Options were passing the assets to every renderer (the renderers are built
where the application layer can't import infrastructure's versions) or
this constant. The version is the vendored release's with the start of the
file's sha256, which is what `query` serves the sprite under
(query/adapters/http/static_files.py pins it and says why);
were the two ever to differ, the sprite is served `no-store` at this URL:
the right bytes, only not cached.
"""


@dataclass(frozen=True)
class Assets:
    """The URLs of the page's static files. `query` gives them with their
    versions (query/adapters/http/static_files.py), which this layer doesn't
    know; the defaults are the bare paths."""

    htmx: str = "/static/htmx.min.js"
    sse: str = "/static/sse.js"
    js: str = "/static/shard.js"
    css: str = "/static/shard.css"
    icon: str = "/static/favicon.svg"
    icon_ico: str = "/static/favicon.ico"
    mark: str = "/static/mark-dark.svg"
    chart: str = "/static/chart.js"
    zone: str = "/static/zone.js"


BARE = Assets()
"""The bare paths: what a page links to when no versions are given."""


# Links.


def alert_href(check: str, group_key: str, opening_lsn: int) -> str:
    if check in (".", ".."):
        return _dotted("alerts", check=check, group_key=group_key, opening_lsn=opening_lsn)
    key = urllib.parse.quote(group_key, safe="")
    return f"/alerts/{urllib.parse.quote(check, safe='')}/{key}/{opening_lsn}"


def check_href(name: str) -> str:
    if name in (".", ".."):
        return _dotted("checks", name=name)
    return f"/checks/{urllib.parse.quote(name, safe='')}"


def timeline_href(before: int) -> str:
    """The timeline's own page, from the newest fact below LSN `before` down."""
    return f"/timeline?before={before}"


def timeline_place(lsn: int, listed_from: int, status: str) -> str:
    """The page that holds the shard timeline's fact at `lsn`, where a link to
    it goes: `status` (the status page, as the linking page names it) while
    the status page lists it (its newest PAGE_ROWS facts, from LSN
    `listed_from` up), else the timeline's own page from it down, which
    holds it however long the timeline grows. The status page's banners
    only: its deltas re-render them, so the link moves when the row is
    trimmed. A page rendered once (an alert's) links by the permalink
    alone (`timeline_href`), which never moves."""
    return status if lsn >= listed_from else timeline_href(lsn + 1)


def _dotted(route: str, **params: object) -> str:
    """A check named "." or "..": as a path segment, a browser would resolve it
    away (a dot segment, even percent-encoded: the URL standard), so its
    page is asked by query instead (query_http routes both forms)."""
    return f"/{route}?{urllib.parse.urlencode(params)}"


PAGE_ROWS = 50
"""Rows per page of a long list: the timeline's (the first render's, each
older page's, and the most the live list keeps: `delta_fragments` trims
past it) and each of the check page's three lists (`pager`)."""


def page_count(rows: int) -> int:
    """A list's pages: never none, so an empty list is `page 1 of 1`."""
    return max(1, -(-rows // PAGE_ROWS))


def pager(name: str, rows: int, number: int, href: str, section: str) -> str:
    """A list's pager: a link to the previous page, `page P of Q`, the rows
    this page shows (`1–50 of 51`, or `0 rows`) and a link to the next one.
    `href` is the page's own URL with `{name}=` last, the number appended,
    then `#section`, the list's section: a link lands on the list it pages,
    not on the page's top (a check's episodes sit below its series).

    Why always shown, `page 1 of 1` included: a pager that comes and goes
    with the list's length tells a reader nothing about where the list ends;
    one that is always there says it holds every row. An end with nowhere to
    go stays in its place as a `<span aria-disabled="true">`, so the pager's
    parts never move and a keyboard skips it; an `<a>` with no `href` was a
    link a crawler could not follow (Lighthouse's crawlable anchors). Links
    and no script: a page is a URL, so a link to it (from a chat) shows the
    same rows."""
    last = page_count(rows)
    first = (number - 1) * PAGE_ROWS + 1
    shows = f"{first}–{min(number * PAGE_ROWS, rows)} of {rows}" if rows else "0 rows"

    def link(rel: str, to: int, words: str) -> str:
        if 1 <= to <= last:
            return f'<a rel="{rel}" href="{esc(href)}{to}#{section}">{words}</a>'
        return f'<span aria-disabled="true">{words}</span>'

    return (
        f'<nav class="pager" aria-label="{esc(name)} pages">'
        f"{link('prev', number - 1, '← previous')}<span>page {number} of {last}</span>"
        f'<span class="sub">{shows}</span>{link("next", number + 1, "next →")}</nav>'
    )


def fact_id(lsn: int, index: int = 0) -> str:
    """A fact row's id: `f-<lsn>-<index>`, its record's LSN and its place in
    that record (the audit's `position.index`). A problem banner links to its
    fact's real index (`board.board_model`'s `_fact_place`). Only an alert card's link to "the
    fact at an LSN" takes the default index 0, its record's first entry; a
    sample write's index 0 may be a lifecycle edge (PhaseEntry), which has no
    row.

    Why the index: one record may hold several facts (a config change
    writes the new version's `config_applied` and the old one's
    `check_removed` at one LSN), and by LSN alone a page held two equal
    ids: invalid HTML, a link reaching the first only."""
    return f"f-{lsn}-{index}"


def group_text(labels: LabelsObject) -> str:
    return ", ".join(f"{k}={v}" for k, v in labels.items()) or "(one group)"


def threshold_text(threshold: float) -> str:
    """A threshold as it is stored, every digit, a whole number without its `.0`.
    `:g` rounds to six digits: "0.1234567 > 0.123457" is false, and names a rule
    that nobody wrote."""
    return repr(float(threshold)).removesuffix(".0")


def check_name(identity: str) -> str:
    """The check an identity (name@version) is a version of."""
    return identity.rpartition("@")[0]


# Text on screen.

_HASH = re.compile(r"\b([0-9a-f]{4})[0-9a-f]{12,}\b")


def screen_text(text: str) -> str:
    """`text` as the screen shows it: every identity version and group key (16
    hex digits) cut to its first four and an ellipsis. The whole text goes
    in a title beside it."""
    return _HASH.sub(r"\1…", text)


def screen_parts(said: list[str]) -> str:
    """A fact's words (fact_text.py's `parts`), each part its own block, so a
    line of a fact reads as short labels, not one long line.

    Why blocks and not one span: a decision's words carry the series' labels
    (`temp{host="a"}`), and labels are data, any word at all. Cut at the
    fact's own separators, a label stays in a part of its own, beside the
    page's words, not run into them (the page's words audit,
    tests/board_tools.py `sentences`, reads runs between blocks). Cut by the
    formatter, not by searching the text for `: `: a value holding one would
    give its row another shape than its neighbours'.
    """
    return "".join(f'<div class="p">{esc(screen_text(part))}</div>' for part in said)


# Icons and badges.

STATE_ICONS: dict[str, str] = {
    "ok": "circle-check",
    "firing": "flame",
    "quarantined": "circle-pause",
    "pending": "hourglass",
    "resolving": "timer",
    "closed": "check-check",
    "removed": "circle-x",
    "dead": "circle-off",
}
"""Each state's Lucide symbol in static/icons.svg."""

KIND_ICONS: dict[str, str] = {
    "check_removed": "circle-x",
    "config_applied": "settings",
    "operator_drop": "scissors",
    "ttl_drop": "scissors",
    "retention_forced": "trash-2",
    "segment_compacted": "archive",
    "delivered": "mail",
    "delivery": "mail",
    "scraping_leader_changed": "server",
    "scrapers_config_applied": "server",
    "check_quarantined": "circle-pause",
    "delivery_failed": "bell-off",
    "delivery_restored": "rotate-ccw",
}
"""Each fact kind's symbol; a transition's is its `to` state's (STATE_ICONS),
and a kind not known here gets none (its words still say it)."""

CLOCK_ICONS = {"data": "activity", "wall": "clock"}


def icon(symbol: str, tone: str = "") -> str:
    """An icon of the sprite, hidden from assistive technology: its parent
    always holds the words it stands beside."""
    toned = f" {esc(tone)}" if tone else ""
    return (
        f'<svg class="i{toned}" aria-hidden="true" focusable="false">'
        f'<use href="{ICONS}#{esc(symbol)}"/></svg>'
    )


def badge(state: str, count: int | None = None, cause: str | None = None) -> str:
    """A state badge: its icon and its word, the state itself (with `count`
    before a firing, `· cause` after a closed episode's: `closed · sample`),
    coloured by its class, its words again in its `title` (its tooltip, as
    an event icon's). `data-badge` is the state, for the page's tests and
    its readers alike."""
    said = f"{count} {state}" if count else state
    said += f" · {cause}" if cause else ""
    return (
        f'<span class="badge st-{esc(state)}" data-badge="{esc(state)}" title="{esc(said)}">'
        f"{icon(STATE_ICONS.get(state, 'circle-x'))}{esc(said)}</span>"
    )


# Times.


def clock_text(at: int) -> str:
    """A time as HH:MM:SS (UTC), from its ISO form."""
    return iso_time(at)[11:19]


def time_html(at: int | None, clock: str | None, meaning: str | None = None) -> str:
    """A time on screen: HH:MM:SS, its zone (UTC) and its clock's word, the
    whole ISO time and the clock's meaning in its title (`meaning`, for a time
    that is not a fact's); "—" for a fact with no time.

    Why UTC, labelled, and not the reader's zone: a stream's delta is the
    same markup whoever reads it (`delta_fragments` renders it once, for
    every page that follows the stream), and a page with no script must
    read right. So the server says UTC and says so; static/zone.js says
    each time again in the reader's zone (local by default) from its
    `datetime`. Options were a zone per request (a cookie or a query
    parameter, so the stream's one render no longer fits every reader) or
    this. The cost: a reader with no script sees UTC, labelled."""
    if at is None or clock is None:
        return '<span class="sub" title="no time of its own">—</span>'
    iso = iso_time(at)
    said = CLOCKS.get(clock, clock) if meaning is None else meaning
    return (
        f'<time data-clock="{esc(clock)}" datetime="{esc(iso)}"'
        f' title="{esc(iso)} · {esc(said)}">'
        f"{icon(CLOCK_ICONS.get(clock, 'clock'))}{esc(clock_text(at))} UTC {esc(clock)}</time>"
    )


def duration_text(ms: int) -> str:
    """A span of time, coarsest two units: 3d 4h, 2h 5m, 4m 30s, 12s, 250 ms."""
    if ms < 1_000:
        return f"{ms} ms"
    seconds = ms // 1_000
    units = (("d", 86_400), ("h", 3_600), ("m", 60), ("s", 1))
    parts: list[str] = []
    for name, size in units:
        if seconds >= size or parts:
            parts.append(f"{seconds // size}{name}")
            seconds %= size
        if len(parts) == 2:
            break
    return " ".join(parts)


def age_html(since: int, now: int) -> str:
    """How long something has been as it is, in data time: from `since` to
    `now` (`3m 10s data`), the whole start time and its clock in its title."""
    ms = max(now - since, 0)
    iso = iso_time(since)
    return (
        f'<time data-clock="data" datetime="PT{ms / 1000:g}S"'
        f' title="since {esc(iso)} · {esc(CLOCKS["data"])}">'
        f"{icon(CLOCK_ICONS['data'])}{esc(duration_text(ms))} data</time>"
    )


def firing_html(opened: Opened, closed: Closed | None, newest: int | None) -> str:
    """How long an episode was FIRING, by data time, from its facts: closed at
    − opened at, or `newest` (the newest sample the log holds) − opened at
    while it runs (`data-running`, "so far"). Nothing when an end is on the
    wall clock (a wall time and a data time can't be subtracted) or, while
    it runs, no sample time is known.

    Why FIRING only: when a debounce's wait began is in no fact (the audit
    holds the opening, not the first sample over the threshold), so a
    PENDING duration would be a guess; it waits for a fact of its own.
    """
    running = closed is None
    end, clock = (newest, "data") if closed is None else (closed["at"], closed["clock"])
    if end is None or {opened["clock"], clock} != {"data"}:
        return ""
    return (
        f'<span data-span="firing"{' data-running=""' if running else ""}>firing '
        f"{age_html(opened['at'], end)}{' so far' if running else ''}</span>"
    )


# A fact's row.


def fact_row(row: Row, ident: str | None = None) -> str:
    """One fact as a list item: its time and clock, its kind's icon and its
    words, cut short on screen; the whole words, its LSN and its clock in
    its `title`."""
    mark_text, tone = glyph(row)
    kind = row["kind"]
    symbol = STATE_ICONS.get(row["to"], "") if row["kind"] == "transition" else ""
    symbol = symbol or KIND_ICONS.get(kind, "")
    # A kind with no icon (one this page does not know yet) keeps its glyph.
    mark = icon(symbol, tone) if symbol else f'<span class="g">{esc(mark_text)}</span>'
    role = row.get("role")
    context = " context" if role == "context" else ""
    wall = " wall" if row["clock"] == "wall" else ""
    named = "" if ident is None else f' id="{esc(ident)}"'
    said = words(row)
    return (
        f'<li{named} class="fact k-{esc(kind)}{context}{wall}"'
        f' title="{esc(title(row))} · {esc(said)}">'
        f"{time_html(row['at'], row['clock'])}"
        f'<div class="w">{mark}{screen_parts(parts(row))}'
        + ('<div class="p">(context)</div>' if context else "")
        + "</div></li>"
    )


# The document.


def document(
    title_text: str,
    body: str,
    assets: Assets,
    *,
    live: str = "",
    scripts: tuple[str, ...] = (),
    newest: int | None = None,
) -> str:
    """A whole page: its head (icons, stylesheet, `scripts`, htmx's for a live
    one, and the zones' on every page: each says a time) and `body`, `live`
    the body's stream attributes. `newest`, the newest sample time the log
    holds, is the body's `data-newest`: the day static/zone.js reads the
    page's data moments against (a moment off it says its day)."""
    if live:
        scripts = (assets.htmx, assets.sse, assets.js, *scripts)
    scripts = (*scripts, assets.zone)
    tags = "".join(f'<script src="{esc(src)}" defer></script>' for src in scripts)
    return (
        '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<meta name="description" content="gregoreo shard explorer: what burns, what is'
        ' broken, and why, as the audit tells it">'
        # htmx would add a <style> of its own and evaluate hx-on and js: code;
        # the CSP allows neither (query_http), and the page uses neither. A
        # swap runs as a view transition, so a row that moves is seen moving
        # (shard.css animates it; reduced motion turns it off).
        '<meta name="htmx-config" content=\'{"includeIndicatorStyles":false,"allowEval":false,'
        '"globalViewTransitions":true}\'>'
        f"<title>{esc(title_text)}</title>"
        f'<link rel="icon" href="{esc(assets.icon)}" type="image/svg+xml">'
        f'<link rel="icon" href="{esc(assets.icon_ico)}" sizes="32x32">'
        f'<link rel="stylesheet" href="{esc(assets.css)}">{tags}</head>'
        f"<body{live}{'' if newest is None else f' data-newest="{newest}"'}>{body}</body></html>"
    )


def as_of_header(assets: Assets, lsn: int, newer: str = "") -> str:
    """A static page's header: the LSN it is as of, then `newer` (an open
    episode's newer facts indicator)."""
    return header(assets, f'<span class="sub">as of LSN {esc(lsn)}</span>{newer}')


def header(assets: Assets, rest: str) -> str:
    """The header bar: the logo and the wordmark, then `rest`. The logo is
    31 × 28, the mark's own shape (its viewBox, 98 × 88) at about 28 px high:
    sized by its attributes, so its box is known before the file loads and
    nothing below it moves. At 22 × 20 it was the size of the text under it,
    and the top of the page had no first thing to look at.

    Last, the zone toggle: two buttons, local and UTC, `aria-pressed` the
    zone the page says (UTC, as served). It is `hidden`: with no script
    there is nothing to switch, and static/zone.js shows it."""
    return (
        f'<header class="top"><a class="home" href="/"><img src="{esc(assets.mark)}" alt=""'
        f' width="31" height="28"><b>gregoreo</b></a>{rest}{ZONE_TOGGLE}</header>'
    )


ZONE_TOGGLE = (
    '<div class="zone" role="group" aria-label="time zone" hidden>'
    '<button type="button" value="local" aria-pressed="false">local</button>'
    '<button type="button" value="utc" aria-pressed="true">UTC</button></div>'
)
"""The zone toggle: which zone the page's times are said in, local or UTC.
Real buttons, so the keyboard and touch reach them with no script of their
own; `aria-pressed` says which is chosen."""


FIRST_CRUMB = "status"
"""The path's first crumb, the status page's own name: lowercase, as every
other step of the path is (check names, groups, the wordmark), so the path
reads in one case."""


def path(*crumbs: str, current: str | None = None) -> str:
    """The page's path, which is its heading: "status", then each page above
    this one (HTML, a link where there is a page to go to), then this page's
    own crumb, the page's one h1 (`current`, its inner HTML), `aria-current`
    and no link. Without `current`, the status page's: its one crumb,
    "status", the h1.

    Why one line and not a breadcrumb over an h1: the two lines said the
    page's place twice (an alert's opening time stood in both), and the top
    of the page read as a stack of small lines. Options were the breadcrumb
    above an h1 (two lines, a repeat), the h1 alone with a link back (one
    level only) or this: the path is the heading, its last crumb the h1."""
    above = () if current is None else (f'<a href="/">{FIRST_CRUMB}</a>', *crumbs)
    items = "".join(f"<li>{crumb}</li>" for crumb in above)
    return (
        f'<nav aria-label="breadcrumb"><ol class="crumbs">{items}'
        f'<li aria-current="page"><h1>{FIRST_CRUMB if current is None else current}</h1></li>'
        "</ol></nav>"
    )
