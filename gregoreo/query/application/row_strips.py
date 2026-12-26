"""A row's history strip: a check's (or one series') state by LSN in one band,
on an axis every row of a page shares, bucketed so its size is bounded
whatever the history (docs/adr/0045, the status board). The states and
their spans are strips.py's (`history_spans`); this is how a table row
draws them.
"""

from bisect import bisect_left

from gregoreo.query.application.evidence import CheckAnswer, EpisodeSummary
from gregoreo.query.application.facts import DEFINED_CHECK, REMOVED_CHECK
from gregoreo.query.application.strips import Span, history_spans
from gregoreo.query.application.svg import esc, px, state_fill


def reach(check: CheckAnswer) -> tuple[int, int]:
    """The first and the last LSN of the check's own history: its lives'
    periods, its episodes' ends, its facts. Its answer's LSN when it has none."""
    lsns = [p["from"] for p in check["periods"]] + [
        p["to"] for p in check["periods"] if p["to"] is not None
    ]
    lsns += [e["opened"]["lsn"] for e in check["episodes"]]
    lsns += [e["closed"]["lsn"] for e in check["episodes"] if e["closed"] is not None]
    lsns += [row["lsn"] for row in check["facts"]]
    return min(lsns, default=check["lsn"]), max(lsns, default=check["lsn"])


def shared_axis(checks: list[CheckAnswer]) -> tuple[int, int]:
    """One [lo, hi) of LSNs for the row strips of several checks: from the
    first LSN any of them reaches to just past the last.

    Why one axis, and why it ends at the checks' own last fact rather than at
    the shard's newest entry: rows side by side compare only on one axis (a
    row on its own axis stretched three facts over the width its neighbour
    gave three hundred). And the status page's strips are re-sent only when an
    entry can move the board (fragments.py, `_BOARD`), while a live page must
    read as a fresh render after every delta: an axis to the shard's LSN
    would move on every entry of any kind (a leader change, a compaction),
    each delta then as large as the checks table. Options were an axis per
    row (what the rows had: incomparable), the shard's LSN (the cost above)
    or this: the axis moves exactly when a check's history does, and every
    strip's last column is the state now, since nothing of any check
    happened after it.
    """
    reached = [reach(check) for check in checks]
    return min((lo for lo, _ in reached), default=0), max((hi for _, hi in reached), default=0) + 1


ROW_HEIGHT = 16
NOW_CAP = 12
"""A row strip's last segment, the state now, at least this wide (its own
units): visible however long the history before it."""
COLUMNS = 63
"""A row strip's history columns at most, the now cap aside: 64 segments at
most, whatever the length of the history."""
SEVERITY = ("quarantined", "firing", "ok", "removed")
"""Which state a column of many LSNs shows, first first: the order
`history_spans` lays them over each other (a quarantine holds whatever
fires; firing is what an ok check was doing at the time)."""
_HEIGHTS = {"quarantined": 16, "firing": 12, "ok": 7, "removed": 3}
"""A row strip's segment height by state: the state in its shape as well as
its colour (a strip stretched to its cell carries no glyph, `row_strip`)."""


def columns(spans: list[Span], lo: int, hi: int, count: int) -> list[tuple[int, int, str]]:
    """[lo, hi) cut into at most `count` columns of whole LSNs, each with the
    worst state (SEVERITY) of the spans it touches, removed where none does
    (before the check's first fact, no version of it ran); neighbours of one
    state joined."""
    n = min(count, hi - lo)
    out: list[tuple[int, int, str]] = []
    for i in range(n):
        a, b = lo + (hi - lo) * i // n, lo + (hi - lo) * (i + 1) // n
        held = [s.kind for s in spans if s.start < b and s.end > a]
        state = min(held, key=SEVERITY.index, default="removed")
        if out and out[-1][2] == state:
            a = out.pop()[0]
        out.append((a, b, state))
    return out


def transitions(check: CheckAnswer, episodes: list[EpisodeSummary] | None = None) -> list[int]:
    """The LSNs of the row's decisions (its TransitionEntries), sorted: each
    episode's opening, and its closing by a sample or a drop (one by a
    definition or a removal is no transition); for a whole check, also its own transitions outside
    any episode. What a column's title counts: a column of one state may
    hide a hundred flaps, and the count says so.

    What it misses: a version change's FIRING announced again at the
    definition's LSN is held inside the episode it continues, which the answer
    summarises by its two ends only.
    """
    rows = check["episodes"] if episodes is None else episodes
    found = [e["opened"]["lsn"] for e in rows]
    found += [
        closed["lsn"]
        for e in rows
        if (closed := e["closed"]) is not None
        and closed["cause"] not in (DEFINED_CHECK, REMOVED_CHECK)
    ]
    if episodes is None:
        found += [row["lsn"] for row in check["facts"] if row["kind"] == "transition"]
    return sorted(found)


def row_strip(
    check: CheckAnswer,
    width: int,
    axis: tuple[int, int],
    episodes: list[EpisodeSummary] | None = None,
) -> str:
    """A row's history strip: one lane, the check's (or, with `episodes`, one
    group's) state by LSN over `axis` ([lo, hi), shared by every row of the
    page: `shared_axis`), `width` units wide, filling its cell.

    Bucketed: the axis cut into at most COLUMNS columns, each the worst state
    of its LSNs, and a cap NOW_CAP wide at the end in the state now. Why: a
    segment per span made a flapping check's row grow without bound (21 KB
    at 6 flaps, 342 KB at 240, re-sent with every decision), its spans one
    unit wide or less, and the state now a sliver at the end, clipped or
    invisible. Bucketed, a row is at most 64 segments whatever its history,
    a delta's size stays bounded (the board's sections are re-sent whole),
    and the state now is always seen. The cost: a column of many LSNs shows
    only its worst state (a flap inside it reads as FIRING throughout);
    its title says so, and the check's page lists every episode. Options
    were a fixed recent window (the long view lost) or sampling one state
    per column (a short outage between samples vanishes, the opposite of
    what a status board is for).

    Stretched to the cell's width (preserveAspectRatio none), a glyph would
    be stretched with it, so the strip carries none: the state is in the
    segment's colour, its height (`_HEIGHTS`) and its title, and the state
    now also in the badge beside it.

    Before the check's first fact the strip is drawn as a removed check's is, since no
    version runs in either. Its title says only that: nobody had removed the check.
    """
    lo, hi = axis
    spans, _, _ = history_spans({**check, "lsn": hi - 1}, episodes)
    history = width - NOW_CAP
    span = max(hi - lo, 1)
    decided = transitions(check, episodes)
    begins = min(s.start for s in spans)
    drawn: list[tuple[float, float, str, str, str]] = []
    for a, b, state in columns(spans, lo, hi, COLUMNS):
        n = bisect_left(decided, b) - bisect_left(decided, a)
        counted = f" · {n} transition{'' if n == 1 else 's'}" if n else ""
        where = f"LSN {a} to {b - 1}{counted}"
        said = "no version runs" if b <= begins else state
        drawn.append((history * (a - lo) / span, history * (b - lo) / span, where, state, said))
    now = spans[-1].kind
    drawn.append((history, width, f"LSN {hi - 1} · the state now", now, now))
    parts = [
        f'<svg class="strip lane" viewBox="0 0 {width} {ROW_HEIGHT}" width="100%"'
        f' height="{ROW_HEIGHT}" preserveAspectRatio="none" role="img"'
        f' data-from="{lo}" data-to="{hi}">'
        f"<title>by LSN {lo} to {hi - 1}: audit order, no clock; each column its worst"
        " state, the last the state now</title>",
    ]
    for x0, x1, where, state, said in drawn:
        tall = _HEIGHTS[state]
        parts.append(
            f'<g class="seg s-{esc(state)}"><title>{esc(said)} · {where}</title>'
            f'<rect x="{px(x0)}" y="{px((ROW_HEIGHT - tall) / 2)}" width="{px(x1 - x0)}"'
            f' height="{tall}" fill="{state_fill(state)}"/></g>'
        )
    parts.append("</svg>")
    return "".join(parts)
