"""The status board's pictures, held to their geometry: what lines up with what,
what is wide enough to read, and what stays the same size however long the
history grows. Each rule is a picture that told something untrue, or could
not be read, before it was pinned:

- the strip under an alert's chart mapped time over the whole width while
  the chart left a gutter for its ticks: the FIRING segment started 25
  units left of the chart's red span;
- a row's history strip ended in a 1-unit segment (the state now), clipped
  or invisible: nanny read FROZEN and its strip ended red; segments too
  narrow for a glyph piled glyphs on each other; each row had its own axis,
  so two rows side by side did not compare;
- the checks section held a segment per flap: 21 KB at 6 flaps, 342 KB at
  240, re-sent with every decision;
- a y tick could fall outside the plot;
- an open alert's line ended halfway across its chart with nothing to say
  that the series has no samples past there.

The board (tests/board_store.py) serves every page as `query` does; the small
stores of the size rule are folded from audit entries (tests/audit_entries.py).
"""

import re

import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.query.application.fragments import checks_section, delta_fragments, page_model
from gregoreo.query.application.page_parts import clock_text
from gregoreo.query.application.svg import GLYPH_WIDTH
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import (
    DB,
    firing,
    resolved,
    running,
)
from tests.board_tools import (
    Node,
    charts,
    coordinate,
    font_sizes,
    one,
    plotted,
    series_lines,
    strips,
    tree,
)
from tests.board_tools import view_box as box
from tests.hypothesis_profiles import examples
from tests.test_fragments import folded
from tests.test_status_board import (
    MIN_TEXT,
    PHONE_CONTENT,
    Board,
    attr,
    board,  # noqa: F401  (the module's fixture)
)

NOW_CAP = 12
"""The least width, in a row strip's own units, of its last segment: the state
now, drawn wide enough to see and to carry its glyph."""
GLYPH_ROOM = GLYPH_WIDTH + 4
"""A segment narrower than this carries no glyph: one character and its margins."""
STRIP_SEGMENTS = 64
"""At most this many segments in a row strip, however long its history: a
fixed number of columns, each its worst state, and the now cap."""
TOLERANCE = 0.5
"""Coordinates are written to a tenth of a unit (svg.py, `_n`): two marks of
one time agree to half a unit."""


def segments(svg: Node) -> list[tuple[str, float, float, Node]]:
    """Each state segment of a strip: its state, its rect's x and width, and the
    segment (`<g class="seg s-STATE">`)."""
    out = []
    for g in svg.tagged("g"):
        if "seg" not in g.classes():
            continue
        [state] = [c[2:] for c in g.classes() if c.startswith("s-")]
        rect = g.tagged("rect")[0]
        out.append((state, coordinate(rect, "x"), coordinate(rect, "width"), g))
    return out


def row_strips(page: Node) -> list[tuple[Node, Node]]:
    """Each row with a history strip, and its strip: the status page's checks,
    a check page's series."""
    rows = page.having("data-check") + page.having("data-group")
    return [(row, one(strips(row), f"strips in {row.attrs}")) for row in rows]


def episode_strips(page: Node) -> list[Node]:
    return strips(page.by_id("strip"))


def plot_edges(chart: Node) -> tuple[float, float]:
    """The chart's plot, left to right: where its crosshair rests (left) and
    where its gridlines end (right)."""
    [line] = chart.having("data-crosshair")
    ends = {coordinate(g, "x2") for g in chart.tagged("line") if "grid" in g.classes()}
    assert len(ends) == 1, ends
    return coordinate(line, "x1"), ends.pop()


# The alert page: the strip is the chart's axis.


def test_the_strip_under_each_chart_shares_its_axis(board: Board) -> None:  # noqa: F811
    """For each layout of the chart (wide, phone) a strip of the same width
    sits under it, and the strip's segments run from the chart's left edge
    to its right: the FIRING segment starts where the chart's red span does."""
    for alert in board.alerts:
        page = tree(alert["html"])
        drawn = {box(s)[2]: s for s in episode_strips(page)}
        for chart in charts(page):
            width = box(chart)[2]
            assert width in drawn, f"no strip {width} wide under the {width}-wide chart"
            strip = drawn[width]
            left, right = plot_edges(chart)
            segs = segments(strip)
            assert abs(segs[0][1] - left) <= TOLERANCE, (alert["check"], segs[0][1], left)
            end = max(x + w for _, x, w, _ in segs)
            assert abs(end - right) <= TOLERANCE, (alert["check"], end, right)
            [span] = [r for r in chart.tagged("rect") if "firing-span" in r.classes()]
            fired = next(x for state, x, _, _ in segs if state == "firing")
            assert abs(fired - float(span.attrs["x"])) <= TOLERANCE, (
                alert["check"],
                fired,
                span.attrs["x"],
            )


def test_a_phone_gets_a_strip_laid_out_for_its_width(board: Board) -> None:  # noqa: F811
    for alert in board.alerts:
        narrow = [s for s in episode_strips(tree(alert["html"])) if box(s)[2] <= PHONE_CONTENT]
        assert narrow, "no phone-sized strip"
        for strip in narrow:
            scale = PHONE_CONTENT / box(strip)[2]
            assert min(font_sizes(strip)) * scale >= MIN_TEXT, font_sizes(strip)


# Row strips: the state now, readable, on one axis.


def all_row_strips(served: Board) -> list[tuple[str, Node, Node]]:
    pages = [("/", tree(served.status_html))]
    pages += [(name, tree(html)) for name, (_, html) in served.checks.items()]
    return [(where, row, strip) for where, page in pages for row, strip in row_strips(page)]


OVERLAYS = ("quarantined", "removed")
"""A check's states that lie over its series' strips: nothing decides for
them, so a strip ends in the check's state, its row's badge in the
series' own."""


def test_a_row_strip_ends_in_its_state_now_wide_enough_to_see(board: Board) -> None:  # noqa: F811
    """A row's strip ends in its row's state, but a check page's series row
    under a check that overlays it (quarantined, removed): there it ends in the
    overlay, and the row says the series' own state (firing or ok)."""
    seen = 0
    for where, row, strip in all_row_strips(board):
        state, x, width, _ = segments(strip)[-1]
        section = None if where == "/" else board.checks[where][0]["section"]
        if section in OVERLAYS:
            assert state == section, (where, row.attrs, state)
            assert row.attrs["data-state"] in ("firing", "ok"), (where, row.attrs)
        else:
            assert state == row.attrs["data-state"], (where, row.attrs, state)
        assert width >= NOW_CAP, (where, row.attrs.get("data-check", row.attrs.get("data-group")))
        assert x + width >= box(strip)[2] - TOLERANCE, (where, x, width, box(strip)[2])
        seen += 1
    assert seen >= 10


def test_no_glyph_sits_in_a_segment_narrower_than_the_glyph(board: Board) -> None:  # noqa: F811
    for html in board.pages():
        for svg in tree(html).tagged("svg"):
            for state, _, width, g in segments(svg):
                said = "".join(t.text() for t in g.tagged("text")).strip()
                if said:
                    assert width >= GLYPH_ROOM, (state, width, said)


def test_every_row_strip_of_a_page_shares_one_axis_to_its_newest_entry(board: Board) -> None:  # noqa: F811
    """One fixed window per page, so rows compare: the same `data-from` and
    `data-to` (LSNs, half-open) on every row strip; the status page's ends
    after its newest entry (`#lsn`), a check page's after its answer's LSN."""
    page = tree(board.status_html)
    shown = re.search(r"\d+", page.by_id("lsn").text())
    assert shown is not None
    lsn = int(shown[0])
    axes = {(attr(s, "data-from"), attr(s, "data-to")) for _, s in row_strips(page)}
    assert len(axes) == 1, axes
    [(_, to)] = axes
    assert int(to) == lsn + 1
    for name, (answer, html) in board.checks.items():
        rows = row_strips(tree(html))
        axes = {(attr(s, "data-from"), attr(s, "data-to")) for _, s in rows}
        assert len(axes) == 1, (name, axes)
        [(_, to)] = axes
        assert int(to) == answer["lsn"] + 1, name


# Size: the checks section and a decision's delta stay bounded.


def flapping(flaps: int) -> tuple[ShardView, list[tuple[tuple[int, int], AuditEntry]]]:
    """A view of two checks: cpu fired and resolved `flaps` times on one
    series, then mem fires (the decision whose delta is measured)."""
    entries: list[AuditEntry] = [running(0), running(1, "mem")]
    lsn = 2
    for _ in range(flaps):
        entries += [firing(lsn), resolved(lsn + 1)]
        lsn += 2
    entries.append(firing(lsn, "mem", group=DB))
    return folded(*entries)


CHECKS_BYTES = 16_384
"""The checks section of two checks, at most, at any length of history."""
DELTA_BYTES = 24_576
"""A decision's delta (the board's sections and its LSN), at most."""
GROWTH = 512
"""What 180 more flaps may add, at most: LSNs and times with more digits."""


@pytest.mark.parametrize("flaps", [6, 60, 240])
def test_the_checks_section_and_a_decisions_delta_stay_bounded(flaps: int) -> None:
    """Measured before bucketing: 21 KB at 6 flaps, 96 KB at 60, 342 KB at 240,
    re-sent with every decision. Bytes and segments are what a client
    receives and draws, the same on any machine."""
    view, rows = flapping(flaps)
    section = checks_section(page_model(view)["checks"])
    delta = delta_fragments(view, rows)
    assert len(section.encode()) <= CHECKS_BYTES, len(section.encode())
    assert len(delta.encode()) <= DELTA_BYTES, len(delta.encode())
    for _, strip in row_strips(tree(section)):
        assert len(segments(strip)) <= STRIP_SEGMENTS, len(segments(strip))


def test_a_longer_history_adds_no_bytes_to_the_checks_section() -> None:
    sizes = {}
    for flaps in (60, 240):
        view, rows = flapping(flaps)
        sizes[flaps] = (
            len(checks_section(page_model(view)["checks"]).encode()),
            len(delta_fragments(view, rows).encode()),
        )
    assert sizes[240][0] <= sizes[60][0] + GROWTH, sizes
    assert sizes[240][1] <= sizes[60][1] + GROWTH, sizes


# A column of many LSNs: its worst state.


def test_a_row_strip_column_shows_the_worst_state_it_holds() -> None:
    """A column shows the worst state among the spans it touches (quarantined,
    then firing, then ok), removed where none does: a flap shorter than a column
    still reads in it, a status board's whole point."""
    from gregoreo.query.application.row_strips import columns
    from gregoreo.query.application.strips import Span

    ok, firing_, quarantined = (
        Span(0, 10, "ok", ""),
        Span(4, 5, "firing", ""),
        Span(4, 5, "quarantined", ""),
    )
    assert columns([ok, firing_], 0, 10, 1) == [(0, 10, "firing")]
    assert columns([firing_, ok], 0, 10, 1) == [(0, 10, "firing")]
    assert columns([ok, firing_, quarantined], 0, 10, 1) == [(0, 10, "quarantined")]
    assert columns([quarantined, firing_], 0, 10, 1) == [(0, 10, "quarantined")]
    assert columns([], 0, 10, 1) == [(0, 10, "removed")]


def test_a_flapping_rows_every_history_column_reads_firing() -> None:
    """cpu fired and resolved 240 times, one LSN apart: each of its history
    columns holds a firing span, so each reads FIRING (the state now, the
    cap, is its own)."""
    view, _ = flapping(240)
    section = tree(checks_section(page_model(view)["checks"]))
    [(_, strip)] = [(row, s) for row, s in row_strips(section) if row.attrs["data-check"] == "cpu"]
    history = segments(strip)[:-1]
    assert history, history
    assert {state for state, _, _, _ in history} == {"firing"}, history


# A column's title: its state, its LSNs, and how many transitions fall in them.

COLUMN_TITLE = re.compile(
    r"(?P<state>\S+) · LSN (?P<a>\d+) to (?P<b>\d+)(?: · (?P<n>\d+) (?P<word>transitions?))?"
)
"""A history column's `<title>`: `FIRING · LSN 4310 to 4402 · 6 transitions`,
`… · 1 transition`; a column with none says no count. The now cap keeps its
own title (`LSN N · the state now`) and no count: its LSN is the last
column's too, so a count there would count one decision twice."""


def title_of(g: Node) -> str:
    """A `<g>`'s own `<title>` words (`Node.text` leaves titles out)."""
    [title] = [c for c in g.children if isinstance(c, Node) and c.tag == "title"]
    return "".join(c for c in title.children if isinstance(c, str))


def column_counts(strip: Node) -> list[tuple[int, int, int]]:
    """Each history column's (first LSN, last LSN, transitions it claims)."""
    out = []
    for _, _, _, g in segments(strip)[:-1]:
        found = COLUMN_TITLE.fullmatch(title_of(g))
        assert found, title_of(g)
        n = int(found["n"] or 0)
        if found["n"] is not None:
            assert n > 0, found[0]
            assert found["word"] == ("transition" if n == 1 else "transitions"), found[0]
        out.append((int(found["a"]), int(found["b"]), n))
    cap = title_of(segments(strip)[-1][3])
    assert "transition" not in cap, cap
    return out


def strip_of(view: ShardView, check: str) -> Node:
    section = tree(checks_section(page_model(view)["checks"]))
    [strip] = [s for row, s in row_strips(section) if row.attrs["data-check"] == check]
    return strip


def test_a_flapping_rows_columns_count_every_transition_once() -> None:
    """flapping(240) by its own entries: cpu decides at LSNs 2 to 481 (a
    firing and a resolve per flap), mem once at 482. Each column claims
    exactly the decisions of its check inside its LSNs; together, every one
    of the row's decisions, once; and a strip carries at most 64 counts."""
    flaps = 240
    view, _ = flapping(flaps)
    decided = {"cpu": set(range(2, 2 + 2 * flaps)), "mem": {2 + 2 * flaps}}
    for check, lsns in decided.items():
        counts = column_counts(strip_of(view, check))
        assert len(counts) <= STRIP_SEGMENTS - 1
        for a, b, n in counts:
            assert n == sum(1 for lsn in lsns if a <= lsn <= b), (check, a, b, n)
        assert sum(n for _, _, n in counts) == len(lsns), check


def test_one_long_incident_reads_one_transition_and_the_quiet_after_none() -> None:
    """cpu fires at LSN 2 and stays open while mem flaps 100 times: cpu's
    columns join into one FIRING segment, which counts its one transition.
    Then cpu resolved at once and mem's flaps after: the FIRING column counts
    two, and the OK stretch after it none (no count in its title)."""
    entries: list[AuditEntry] = [running(1), firing(2), running(3, "mem")]
    lsn = 4
    for _ in range(100):
        entries += [firing(lsn, "mem", group=DB), resolved(lsn + 1, "mem", group=DB)]
        lsn += 2
    view, _ = folded(*entries)
    counts = column_counts(strip_of(view, "cpu"))
    assert [n for _, _, n in counts] == [1], counts

    entries = [running(1), firing(2), resolved(3), running(4, "mem")]
    lsn = 5
    for _ in range(100):
        entries += [firing(lsn, "mem", group=DB), resolved(lsn + 1, "mem", group=DB)]
        lsn += 2
    view, _ = folded(*entries)
    strip = strip_of(view, "cpu")
    states = [state for state, _, _, _ in segments(strip)[:-1]]
    counts = column_counts(strip)
    assert states == ["firing", "ok"], (states, counts)
    assert [n for _, _, n in counts] == [2, 0], (states, counts)


# The chart: ticks inside the plot; an open series' end, said.


def test_every_y_tick_lies_inside_the_plot(board: Board) -> None:  # noqa: F811
    """The plot's top and bottom are where the crosshair runs (`data-crosshair`,
    y1 to y2); each tick's grid line (`line.grid`, one per tick, in order)
    lies between them."""
    for alert in board.alerts:
        for chart in charts(tree(alert["html"])):
            [cross] = chart.having("data-crosshair")
            top, bottom = float(cross.attrs["y1"]), float(cross.attrs["y2"])
            ticks = chart.having("data-tick-y")
            grid = [n for n in chart.tagged("line") if "grid" in n.classes()]
            assert len(grid) == len(ticks) >= 2
            for line, tick in zip(grid, ticks, strict=True):
                y = float(line.attrs["y1"])
                assert top - TOLERANCE <= y <= bottom + TOLERANCE, (tick.attrs["data-tick-y"], y)


def test_an_open_alerts_line_that_ends_early_says_its_last_sample(board: Board) -> None:  # noqa: F811
    """An open alert's chart runs to the log's newest sample; a series whose
    own last sample is older ends mid-chart. Where it ends, a muted label
    `last sample HH:MM:SS data` (`data-last-sample`), and from there to the
    plot's right edge a hatched band (`data-no-samples`): no samples, not a
    flat line. A line that reaches the end has neither."""
    ended = 0
    for alert in board.alerts:
        if alert["evidence"]["closed"] is not None:
            continue
        for chart in charts(tree(alert["html"])):
            points = [p for line in series_lines(chart) for p in plotted(line)]
            x, _, t, _ = max(points, key=lambda p: p[2])
            end = int(attr(chart, "data-end"))
            labels = chart.having("data-last-sample")
            bands = chart.having("data-no-samples")
            if t >= end - 1:
                assert labels == [], alert["check"]
                assert bands == [], alert["check"]
                continue
            ended += 1
            label = one(labels, f"last-sample labels on {alert['check']}'s open chart")
            assert re.search(rf"last sample {clock_text(t)} data", label.text()), label.text()
            band = one(bands, f"no-samples bands on {alert['check']}'s open chart")
            _, right = plot_edges(chart)
            x0, width = coordinate(band, "x"), coordinate(band, "width")
            assert abs(x0 - x) <= TOLERANCE, (x0, x)
            assert abs(x0 + width - right) <= TOLERANCE, (x0 + width, right)
            assert band.attrs.get("fill", "").startswith("url(#"), band.attrs
    assert ended >= 2


def test_a_closed_episodes_chart_has_no_no_samples_band(board: Board) -> None:  # noqa: F811
    """A closed episode's chart ends where its window does, not at the log's
    newest sample: a line that stops before the right edge is the series
    after the episode, not a series gone quiet. No band says otherwise."""
    closed = [a for a in board.alerts if a["evidence"]["closed"] is not None]
    assert closed
    for alert in closed:
        for chart in charts(tree(alert["html"])):
            assert chart.having("data-no-samples") == [], alert["check"]


@settings(deadline=None, max_examples=examples(40))
@given(steps=st.lists(st.booleans(), min_size=5, max_size=150))
@example(steps=[False] * 4 + [True])  # one decision on the LSN just past a column
def test_each_column_counts_its_own_transitions_in_any_history(steps: list[bool]) -> None:
    """Random histories of many columns: each step is cpu's next decision
    (True: it fires or resolves, alternating) or one flap of mem, which
    stretches the axis. Each column claims exactly cpu's decisions in its
    LSNs, a decision on the first LSN past a column's end included in the
    next column only; together, every decision once. The decisions are the
    fixture's own, never read back from the page."""
    entries: list[AuditEntry] = [running(0), running(1, "mem")]
    lsn, cpu, up = 2, [], False
    for decides in steps:
        if decides:
            entries.append((resolved if up else firing)(lsn))
            cpu.append(lsn)
            up = not up
        else:
            entries += [firing(lsn, "mem", group=DB), resolved(lsn + 1, "mem", group=DB)]
            lsn += 1
        lsn += 1
    view, _ = folded(*entries)
    counts = column_counts(strip_of(view, "cpu"))
    for a, b, n in counts:
        assert n == sum(1 for x in cpu if a <= x <= b), (a, b, n, cpu)
        event(f"a decision just past a column: {any(x == b + 1 for x in cpu)}")
    assert sum(n for _, _, n in counts) == len(cpu)
