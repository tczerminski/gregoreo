"""The shard explorer's static pages: an alert's episode and a check, each as of
the LSN it was rendered at (the status page, live, is fragments.py's). Each
answers one question (docs/adr/0045, the status board):

- an alert (`episode_page`): why did it happen, and who knows? Drawn in
  alert_page.py, re-exported here: the two pages together outgrew the
  module limit (about 600 lines), and the alert page, the one with charts
  and strips, is the cohesive part to cut off;
- a check (`check_page`): how is it behaving? Its state as a badge with its
  open alerts' count, a row per series it fired for (state, history strip),
  its episodes (open ones first, runs of closed ones of one series
  collapsed), its definitions collapsed, its own facts newest first; and a
  page route's wrong address (`wrong_address_page`).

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
from collections.abc import Collection, Mapping

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import series_text
from gregoreo.query.application.alert_cards import definition_html, identity_title

# The alert page, its own module (alert_page.py: why the cut is there), and
# its names still importable from here, where the callers have found them:
# `__all__` (below the imports) marks the re-export to the type checker, as
# the `X as X` form ruff refuses (PLC0414, ADR 0069) did.
from gregoreo.query.application.alert_page import (
    CHART_HEIGHT,
    CHART_WIDTH,
    PHONE_HEIGHT,
    PHONE_WIDTH,
    episode_page,
)
from gregoreo.query.application.evidence import CheckAnswer, EpisodeSummary
from gregoreo.query.application.fact_text import title
from gregoreo.query.application.facts import LabelsObject
from gregoreo.query.application.page_parts import (
    BARE,
    PAGE_ROWS,
    Assets,
    age_html,
    alert_href,
    as_of_header,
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
from gregoreo.query.application.row_strips import reach, row_strip
from gregoreo.query.application.strips import groups
from gregoreo.query.application.svg import esc

# Only the re-exports from alert_page.py: every name defined here is this
# module's anyway, and listing them all would be a second list to keep.
__all__ = ["CHART_HEIGHT", "CHART_WIDTH", "PHONE_HEIGHT", "PHONE_WIDTH", "episode_page"]

ROW_STRIP = 240
"""A series row's history strip, in its own units: stretched to its cell's width."""
EPISODE_RUN = 3
"""Closed episodes of one series shown as one collapsed line from this many:
two read as two lines; past that, a flapping series fills the page."""


# The check page.


def check_state(check: CheckAnswer) -> tuple[str, int]:
    """The check's state and its open alerts: quarantined while quarantined,
    dead when no config runs it, else firing with any open, else ok."""
    count = sum(1 for e in check["episodes"] if e["closed"] is None)
    section = check["section"]
    state = section if section in ("quarantined", "dead") else "firing" if count else "ok"
    return state, count


FLAP_WINDOW = 600_000
"""A series flaps when it opened FLAP_MIN episodes or more within this much
data time (ten minutes) up to its last opening."""
FLAP_MIN = 3


def summary(check: CheckAnswer) -> str:
    """What the check watches, in a check file's terms: `> 0.9 on temp, per
    host`, from its newest recorded threshold definition; nothing for
    another type or none recorded."""
    found = [
        entry["definition"]
        for entry in check["definitions"].values()
        if entry["definition"] is not None
    ]
    if not found:
        return ""
    definition = found[-1]
    selector = series_text(Labels.of(definition["matcher"]))
    per = ", ".join(definition.get("independent_by", ()))
    said = f"> {definition['threshold']:g} on {selector}" + (f", per {per}" if per else "")
    return f'<p class="sub">{esc(said)}</p>'


def check_page(
    check: CheckAnswer,
    assets: Assets = BARE,
    *,
    newest: int | None = None,
    owed: Collection[tuple[str, int]] = frozenset(),
    pages: Mapping[str, int] = {},
) -> str | None:
    """A check: its state, its series, its episodes, its definitions and its own
    facts, newest first (each with its id, `f-<lsn>-<index>`: `fact_id`,
    which the status page's quarantine banner links to). `newest`: the newest sample time the log
    holds, where the series' ages and open episodes' firing end (left out:
    the check's own last data-time edge, and no firing for an open one).
    `owed`: (group key, opening LSN) of its episodes with a decision owed (the
    view's `owed_episodes`), each marked not sent. `pages`: the page shown
    of each list that grows with history, by its parameter (`series_page`,
    `episodes_page`, `facts_page`), from 1 (PAGE_ROWS rows a page; 1 when
    left out); None where one is past its list's last page.

    The definitions are not paged: they grow only with this check's own
    config versions (a changed definition is a new check, ADR 0026, so a
    version per edit of its file), not with its history."""

    # The phases: the series and definitions' closures; the pages asked for,
    # checked (None past a list's end); the lists' closures, which read them;
    # then the page, its facts, state and sections in the order drawn.
    def _last_change(episodes: list[EpisodeSummary]) -> int:
        """The data time of the series' last edge: its last opening, or its last
        closing by a sample."""
        ends = [e["opened"]["at"] for e in episodes]
        ends += [
            closed["at"]
            for e in episodes
            if (closed := e["closed"]) is not None
            and closed["clock"] == "data"
            and closed["at"] is not None
        ]
        return max(ends)

    def _series() -> list[tuple[LabelsObject, list[EpisodeSummary]]]:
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

    def _definitions() -> str:
        """Each definition, collapsed: its identity on the line that opens it (the
        version cut, whole in the title), the JSON inside."""
        items: list[str] = []
        for identity, entry in check["definitions"].items():
            items.append(
                f'<li><details><summary title="{esc(identity_title(identity, entry))}">'
                f"{icon('settings')}"
                f"{esc(screen_text(identity))}</summary>{definition_html(entry)}</details></li>"
            )
        return (
            f'<section id="definitions"><h2>definitions · {len(items)}</h2>'
            f'<ul class="defs">{"".join(items)}</ul></section>'
        )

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

    def _series_rows(number: int, link: str) -> str:
        """A row per series the check fired for, page `number` of them: its
        own state (firing while it has an open episode, else ok; a quarantined
        or dead check says so on the check axis, its h1, while its strip's
        overlay ends the row's strip) and for how long (its age: from its
        last edge to `now`, in data time), whether it flaps, and its history
        strip, on the axis every row shares (from the check's first fact to the
        answer's LSN). Only the page's rows are drawn: a strip each."""
        rows: list[str] = []
        axis = (reach(check)[0], check["lsn"] + 1)
        every = _series()
        for group, episodes in every[(number - 1) * PAGE_ROWS : number * PAGE_ROWS]:
            state = "firing" if any(e["closed"] is None for e in episodes) else "ok"
            key = episodes[0]["group_key"]
            rows.append(
                f'<li class="row" data-group="{esc(key)}" data-state="{esc(state)}"'
                f' title="{esc(group_text(group))}">'
                f'<div class="name">{esc(screen_text(group_text(group)))}</div>'
                f'<div class="state">{badge(state)}</div>'
                f'<div class="age">{age_html(_last_change(episodes), now)}</div>'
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
            f"{pager('series', len(every), number, link, 'series')}</section>"
        )

    def _flapping(episodes: list[EpisodeSummary]) -> str:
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

    def _episodes(number: int, link: str) -> str:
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

        closings = [(c["lsn"], e) for e in check["episodes"] if (c := e["closed"]) is not None]
        every = [e for e in check["episodes"] if e["closed"] is None] + [
            e for _, e in sorted(closings, key=lambda closing: closing[0], reverse=True)
        ]
        items: list[str] = []
        shown = every[(number - 1) * PAGE_ROWS : number * PAGE_ROWS]
        for (_, done), run in itertools.groupby(
            shown, key=lambda e: (e["group_key"], e["closed"] is not None)
        ):
            closed = list(run)
            lines = [_episode(e) for e in closed]
            if done and len(closed) >= EPISODE_RUN:
                first, last = closed[-1]["opened"], closed[0]["opened"]
                lines = [
                    f'<li class="run"><details><summary>{badge("closed")}'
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
            f"{pager('episodes', len(every), number, link, 'episodes')}</section>"
        )

    def _episode(e: EpisodeSummary) -> str:
        """One episode: its state (firing, or closed with its cause; a
        quarantine is the check's state, said by the page's h1), its series, when it
        opened, how long it fired (else, on the wall clock, its LSNs), and ✗
        while a decision of it is owed (`owed`: the view's count, open and
        closed episodes alike)."""
        opened, closed = e["opened"], e["closed"]
        owing = (e["group_key"], opened["lsn"]) in owed
        to = alert_href(check["name"], e["group_key"], opened["lsn"])
        state = badge("firing") if closed is None else badge("closed", cause=closed["cause"])
        lasted = firing_html(opened, closed, newest) or (
            "" if closed is None else esc(f"LSN {opened['lsn']} to {closed['lsn']}")
        )
        return (
            f'<li class="row" data-episode="{esc(opened["lsn"])}"'
            f'{' data-notified="no"' if owing else ""} title="{esc(title(opened))}'
            f' · {esc(e["identity"])}"><div class="state">{state}</div>'
            f'<div class="name"><a href="{esc(to)}">'
            f"{esc(screen_text(group_text(e['group'])))}</a>"
            f'</div><div class="when">{time_html(opened["at"], opened["clock"])}</div>'
            f'<div class="lasted">{lasted}'
            f"{' <span class="told no">not sent ✗</span>' if owing else ''}</div></li>"
        )

    def _each(closed: list[EpisodeSummary]) -> str:
        """How long each episode of a run lasted (`each 15s`, or its range), by
        data time: those closed by a sample only."""
        lasted = sorted(
            end["at"] - e["opened"]["at"]
            for e in closed
            if (end := e["closed"]) is not None
            and e["opened"]["clock"] == end["clock"] == "data"
            and end["at"] is not None
        )
        said = " to ".join(dict.fromkeys(duration_text(ms) for ms in lasted[:1] + lasted[-1:]))
        return f'<div class="lasted">each {esc(said)}</div>' if said else ""

    first = (shown["facts_page"] - 1) * PAGE_ROWS
    facts = list(reversed(check["facts"]))[first : first + PAGE_ROWS]
    state, count = check_state(check)
    runs = check["live_identity"] or "no config runs it"
    episodes = check["episodes"]
    now = max((_last_change([e]) for e in episodes), default=0)
    now = max(newest or 0, now)
    body = (
        as_of_header(assets, check["lsn"])
        + '<main class="check">'
        + path(
            current=f'<span class="name" title="{esc(runs)}">{esc(check["name"])}</span>'
            f"{badge(state, count if state == 'firing' else None)}"
        )
        # The summary under the path, not in its last crumb: a crumb is never
        # broken (shard.css), and with the summary in it no phone held it.
        + summary(check)
        # One column at every width (shard.css, after `.column`): what the
        # check is doing, then what it is and what it did.
        + f"{_series_rows(shown['series_page'], href('series_page'))}"
        f"{_episodes(shown['episodes_page'], href('episodes_page'))}"
        f"{_definitions()}"
        f'<section id="audit"><h2>facts · {rows["facts_page"]}</h2><ol class="facts">'
        + "".join(fact_row(row, fact_id(row["lsn"], row["position"]["index"])) for row in facts)
        + "</ol>"
        + pager("facts", rows["facts_page"], shown["facts_page"], href("facts_page"), "audit")
        + "</section></main>"
    )
    return document(f"{check['name']} · gregoreo", body, assets, newest=newest)


# A page's wrong address.


def wrong_address_page(heading: str, said: str, assets: Assets = BARE) -> str:
    """A page route's answer to an address it has no page for: `heading`
    ("not found", "bad address") and `said`, what is wrong, its path
    leading back to the status page.

    Why a page and not the API's JSON: a stale link from a chat lands here,
    in a browser, and `{"error": ...}` is a dead end there. The API routes
    stay JSON; the status is the same either way. What is wrong echoes the
    address's value whole, which may be one unbroken word longer than a
    phone's width (a 120-digit position): it wraps anywhere (`.said`,
    shard.css). Options were cutting the echo with an ellipsis (the value
    no longer read in full) or this."""
    body = header(assets, "") + (
        f'<main>{path(current=esc(heading))}<p class="none said">{esc(said)}</p></main>'
    )
    return document(f"{heading} · gregoreo", body, assets)
