"""The shard explorer as a status board: each page answers its question at first
glance, and every picture tells the truth about the model.

- the shard page: is anything wrong, and does anyone know? Problem banners
  first, with their impact counted from the same rows the page lists; a
  checks table whose badges are the checks' states; open alerts with
  notified ✓ or ✗;
- a check page: how is this check behaving? Its header badge is its state,
  one row per series, closed episodes resolved (never a green OK), runs of
  them collapsed with every one still reachable;
- an alert page: why did it happen, and who knows? A chart fitted to the
  episode with round ticks, a why / since / who-knows card each with its
  clock, and a marble diagram whose rows are the check's own phase machine;
- everywhere: every time labelled with its clock, no sentences on screen
  outside tooltips and empty states, no full hashes, the page's font in
  the SVGs, icons from the vendored sprite with a text beside them, no
  motion on load and none under reduced motion, a phone-sized chart.

The pages are served from one real store (tests/board_store.py) by `query`'s
own handler; the seams (`data-*` attributes and elements) are in the task's
contract and read by tests/board_tools.py.
"""

import hashlib
import json
import math
import re
from decimal import Decimal
from pathlib import Path

import pytest

from gregoreo import open_live_shard
from gregoreo.application.fragments import alert_href, check_href, delta_fragments
from gregoreo.domain import DeliveryFailing, DeliveryRestored
from gregoreo.domain.audit import DeliveryFailingEntry, DeliveryRestoredEntry
from gregoreo.infrastructure.query_http import ASSETS, respond
from gregoreo.infrastructure.static_files import COPIED, DIRECTORY, VENDORED
from tests.audit_entries import DOWN, WEB, config, firing, quarantined
from tests.board_store import (
    FLAPS,
    SLOW_SPEC,
    board_config,
    board_store,
)
from tests.board_tools import (
    AGE,
    CLOCK_TIME,
    HASH,
    ISO,
    PLACEHOLDER,
    Node,
    badges,
    charts,
    css_blocks,
    first_badge,
    font_sizes,
    icons,
    one,
    plotted,
    runs,
    segment_states,
    sentences,
    series_lines,
    strips,
    time_parts,
    tree,
    use_targets,
    view_box,
)
from tests.marble import Marble, _check_spec, run
from tests.page_tools import apply_swaps, shown
from tests.test_fragments import folded, page_of

ROOT = Path(__file__).resolve().parent.parent
ADR = ROOT / "docs" / "adr" / "0045-query-process-and-explain.md"
CSS = DIRECTORY / "shard.css"
PHONE = 375
"""The phone's layout width, CSS px."""
PHONE_CONTENT = 343
"""What a phone leaves for the page's content at 375 px, after the body's
padding (16 px a side): the width a phone-sized chart is shown at."""
MIN_TEXT = 11
"""The smallest chart text a phone shows, CSS px."""


# The board: one store, every page served.


class Board:
    """The board's pages as `query` serves them, and the answers they show."""

    def __init__(self, data: Path, written, live) -> None:
        self.written = written
        self.newest = max(t for samples in written.values() for t, _ in samples)
        self.shard = live.shard()
        self.shard_html = _get(live, "/")
        self.checks = {}
        for name in self.shard["checks"]["live"] + self.shard["checks"]["quarantined"]:
            answer = live.check(name)
            self.checks[name] = (answer, _get(live, check_href(name)))
        self.alerts = []
        for name, (answer, _) in self.checks.items():
            for episode in answer["episodes"]:
                lsn = episode["opened"]["lsn"]
                evidence, chart = live.alert_chart(name, episode["group_key"], lsn)
                html = _get(live, alert_href(name, episode["group_key"], lsn))
                self.alerts.append(
                    {"evidence": evidence, "chart": chart, "html": html, "check": name}
                )

    def pages(self) -> list[str]:
        return [self.shard_html, *(html for _, html in self.checks.values())] + [
            a["html"] for a in self.alerts
        ]

    def alert(self, check: str, host: str, *, open_: bool | None = None) -> dict:
        found = [
            a
            for a in self.alerts
            if a["check"] == check
            and a["evidence"]["group"].get("host") == host
            and (open_ is None or (a["evidence"]["closed"] is None) == open_)
        ]
        return found[0]


def _get(live, path: str) -> str:
    reply = respond(live, "GET", path)
    assert reply.status == 200, (path, reply.status)
    return reply.body.decode()


@pytest.fixture(scope="module")
def board(tmp_path_factory) -> Board:
    data = tmp_path_factory.mktemp("board") / "data"
    written = board_store(data)
    with open_live_shard(data, board_config()) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        assert live.shard()["reader"]["caught_up"]
        return Board(data, written, live)


def blocked(alert_evidence: dict) -> bool:
    return alert_evidence["blocked_by"] is not None


def frozen(alert_evidence: dict) -> bool:
    held = alert_evidence["frozen_since"]
    return held is not None and held["until"] is None


def evidence_of(board: Board, alert: dict) -> dict:
    """The open alert's evidence, as its alert page was built from."""
    for a in board.alerts:
        e = a["evidence"]
        if (e["check"], e["group_key"], e["opened"]["lsn"]) == (
            alert["check"],
            alert["group_key"],
            alert["opened"]["lsn"],
        ):
            return e
    raise AssertionError(alert)


def check_state(board: Board, name: str) -> tuple[str, int]:
    """A check's state as the view has it, and its open alerts: FROZEN while
    quarantined, dead when no config runs it, else FIRING with any open, else OK."""
    section = next(s for s, names in board.shard["checks"].items() if name in names)
    count = sum(1 for a in board.shard["open_alerts"] if a["check"] == name)
    if section == "quarantined":
        return "frozen", count
    if section == "dead":
        return "dead", count
    return ("firing" if count else "ok"), count


def attr(node: Node, name: str) -> str:
    assert name in node.attrs, f"<{node.tag}> has no {name}: {node.attrs}"
    return node.attrs[name]


def main_of(page: Node) -> Node:
    return one(page.tagged("main"), "main")


# The shard page: is anything wrong, and does anyone know?


def test_the_first_section_after_the_header_is_the_problem_banners(board):
    page = tree(board.shard_html)
    first = next(c for c in main_of(page).children if isinstance(c, Node))
    assert first.attrs.get("id") == "problems", first.attrs
    banners = first.having("data-problem")
    assert [b.attrs["data-problem"] for b in banners] == [
        p["kind"] for p in board.shard["problems"]
    ]
    for banner, problem in zip(banners, board.shard["problems"], strict=True):
        # A link to the fact that opened it.
        links = [a for a in banner.tagged("a") if f"LSN {problem['since']['lsn']}" in a.text()]
        assert links, banner.text()


def test_the_delivery_banner_counts_the_alerts_not_notified_as_the_rows_do(board):
    page = tree(board.shard_html)
    rows = page.by_id("open-alerts").having("data-notified")
    assert len(rows) == len(board.shard["open_alerts"])
    expected = [
        "no" if blocked(evidence_of(board, a)) else "yes" for a in board.shard["open_alerts"]
    ]
    assert sorted(r.attrs["data-notified"] for r in rows) == sorted(expected)
    crosses = [r for r in rows if r.attrs["data-notified"] == "no"]
    assert len(crosses) == expected.count("no") == 9
    for row in rows:
        shown_text = row.text()
        if row.attrs["data-notified"] == "no":
            assert "✗" in shown_text and "✓" not in shown_text, shown_text
        else:
            assert "✓" in shown_text and "✗" not in shown_text, shown_text
    banner = one(page.having("data-problem", "delivery_failing"), "delivery banners")
    assert int(attr(banner, "data-not-notified")) == len(crosses)
    assert re.search(rf"\b{len(crosses)}\b\D*not notified", banner.text()), banner.text()


def test_the_quarantine_banner_counts_the_alerts_it_froze_as_the_rows_do(board):
    page = tree(board.shard_html)
    rows = page.by_id("open-alerts").having("data-notified")
    frozen_rows = [r for r in rows if attr(r, "data-state") == "frozen"]
    expected = [a for a in board.shard["open_alerts"] if frozen(evidence_of(board, a))]
    assert len(frozen_rows) == len(expected) == 1
    assert {r.attrs["data-state"] for r in rows} <= {"firing", "frozen"}
    banner = one(page.having("data-problem", "check_quarantined"), "quarantine banners")
    assert int(attr(banner, "data-frozen")) == len(frozen_rows)
    assert re.search(r"\b1\b\D*frozen", banner.text()), banner.text()


def test_each_check_row_shows_its_state_its_count_and_who_was_notified(board):
    page = tree(board.shard_html)
    rows = page.by_id("checks").having("data-check")
    assert sorted(r.attrs["data-check"] for r in rows) == sorted(board.checks)
    for row in rows:
        name = row.attrs["data-check"]
        state, count = check_state(board, name)
        assert attr(row, "data-state") == state, name
        badge = first_badge(row)
        assert badge.attrs["data-badge"] == state, name
        if state == "firing":
            assert re.search(rf"\b{count}\b FIRING", badge.text()), badge.text()
        mine = [a for a in board.shard["open_alerts"] if a["check"] == name]
        if mine:
            told = sum(1 for a in mine if not blocked(evidence_of(board, a)))
            assert f"{told} of {len(mine)} notified" in row.text(), row.text()
        strip = one(strips(row), f"strips in {name}'s row")
        assert segment_states(strip)[-1] == state, (name, segment_states(strip))


def test_each_open_alert_row_says_its_value_against_its_threshold(board):
    page = tree(board.shard_html)
    rows = page.by_id("open-alerts").having("data-notified")
    for alert in board.shard["open_alerts"]:
        href = alert_href(alert["check"], alert["group_key"], alert["opened"]["lsn"])
        row = one(
            [r for r in rows if any(a.attrs.get("href") == href for a in r.tagged("a"))],
            f"rows linking {href}",
        )
        value = alert["opened"]["inputs"][0]["value"]
        assert f"{value} > 0.9" in row.text() or f"{value} > 0.5" in row.text(), row.text()
        assert first_badge(row).attrs["data-badge"] == row.attrs["data-state"]


def test_a_dead_and_a_quiet_check_read_dead_and_ok(tmp_path):
    from gregoreo.application.fragments import page_model, shard_page
    from tests.explain_store import WALL, A, Receipts, hot, warm
    from tests.stores import open_disk_store
    from tests.test_evidence import explored

    data = tmp_path / "data"
    with open_disk_store(data, [hot(), warm()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    with open_disk_store(data, [warm()], Receipts(), lambda: WALL):
        pass
    with explored(data) as explorer:
        html = shard_page(page_model(explorer.view), _READER, "1-0")
    rows = {r.attrs["data-check"]: r for r in tree(html).having("data-check")}
    assert set(rows) == {"hot", "warm"}, set(rows)
    assert rows["hot"].attrs["data-state"] == "dead"
    assert rows["warm"].attrs["data-state"] == "ok"
    assert first_badge(rows["hot"]).attrs["data-badge"] == "dead"
    assert "dead" in first_badge(rows["hot"]).text()
    assert "OK" in first_badge(rows["warm"]).text()
    for row in rows.values():
        assert segment_states(strips(row)[0])[-1] == row.attrs["data-state"]


_READER = {"caught_up": True, "audit_problem": None, "series_problem": None, "poller_failure": None}


# The check page: how is this check behaving?


def test_a_check_headers_badge_is_its_state_with_its_count(board):
    for name, (answer, html) in board.checks.items():
        page = tree(html)
        h1 = one(page.tagged("h1"), "h1")
        state, count = check_state(board, name)
        badge = first_badge(h1)
        assert badge.attrs["data-badge"] == state, name
        if state == "firing":
            assert re.search(rf"\b{count}\b FIRING", badge.text()), badge.text()
        # The identity it runs: in a tooltip, not on screen.
        if answer["live_identity"] is not None:
            titles = [n.attrs["title"] for n in page.having("title")]
            assert any(answer["live_identity"] in t for t in titles), name


def test_a_check_page_has_a_row_per_series_whose_badge_and_strip_end_agree(board):
    for name, (answer, html) in board.checks.items():
        page = tree(html)
        rows = page.having("data-group")
        groups = {e["group_key"] for e in answer["episodes"]}
        assert {r.attrs["data-group"] for r in rows} == groups, name
        for row in rows:
            key = row.attrs["data-group"]
            open_ = [e for e in answer["episodes"] if e["group_key"] == key and e["closed"] is None]
            if answer["section"] == "quarantined":
                state = "frozen"  # nothing decides for any of its series
            elif open_:
                address = (name, key, open_[0]["opened"]["lsn"])
                held = [
                    a
                    for a in board.alerts
                    if (a["check"], a["evidence"]["group_key"], a["evidence"]["opened"]["lsn"])
                    == address
                ]
                state = "frozen" if frozen(held[0]["evidence"]) else "firing"
            else:
                state = "ok"
            assert attr(row, "data-state") == state, (name, key)
            assert first_badge(row).attrs["data-badge"] == state
            strip = one(strips(row), f"strips in {name}'s row of {key}")
            assert segment_states(strip)[-1] == state, (name, key, segment_states(strip))


def test_a_closed_episode_is_never_badged_ok_and_open_ones_come_first(board):
    for name, (answer, html) in board.checks.items():
        section = tree(html).by_id("episodes")
        assert not section.having("data-badge", "ok"), name
        hrefs = [a.attrs["href"] for a in section.tagged("a") if "href" in a.attrs]
        expected = {
            alert_href(name, e["group_key"], e["opened"]["lsn"]): e for e in answer["episodes"]
        }
        # Every episode reachable, once, collapsed or not.
        assert sorted(h for h in hrefs if h in expected) == sorted(expected), name
        order = [expected[h]["closed"] is None for h in hrefs if h in expected]
        assert order == sorted(order, reverse=True), name  # open ones first
        for item in section.having("data-episode"):
            e = next(
                e
                for e in answer["episodes"]
                if str(e["opened"]["lsn"]) == item.attrs["data-episode"]
            )
            badge = first_badge(item).attrs["data-badge"]
            if e["closed"] is None:
                assert badge in ("firing", "frozen"), badge
            else:
                assert badge == ("removed" if e["closed"]["cause"] == "removed" else "resolved")
                assert "resolved" in first_badge(item).text() or badge == "removed"


def test_a_run_of_resolved_episodes_of_one_series_is_collapsed_and_whole(board):
    answer, html = board.checks["hot"]
    d = [e for e in answer["episodes"] if e["group"].get("host") == "d"]
    assert len(d) == FLAPS and all(e["closed"] is not None for e in d)
    hrefs = {alert_href("hot", e["group_key"], e["opened"]["lsn"]) for e in d}
    runs_ = [
        details
        for details in tree(html).by_id("episodes").tagged("details")
        if {a.attrs.get("href") for a in details.tagged("a")} >= hrefs
    ]
    assert len(runs_) == 1, "the six are not one collapsed run"
    summary = one(runs_[0].tagged("summary"), "summaries")
    assert f"×{FLAPS}" in summary.text(), summary.text()
    assert "open" not in runs_[0].attrs


def test_a_definition_is_collapsed(board):
    for name, (_, html) in board.checks.items():
        pres = tree(html).tagged("pre")
        assert pres, name
        for pre in pres:
            holders = [a for a in pre.ancestors() if a.tag == "details"]
            assert holders and "open" not in holders[0].attrs, name


# The alert page: why did it happen, and who knows?


def test_an_alert_headers_badge_is_its_state_never_ok_once_closed(board):
    for alert in board.alerts:
        h1 = one(tree(alert["html"]).tagged("h1"), "h1")
        states = [b.attrs["data-badge"] for b in badges(h1)]
        e = alert["evidence"]
        if e["closed"] is None:
            assert states == (["firing", "frozen"] if frozen(e) else ["firing"]), states
        else:
            want = "removed" if e["closed"]["cause"] == "removed" else "resolved"
            assert states == [want], states


def test_the_card_says_why_since_and_who_knows_each_with_its_clock(board):
    for alert in board.alerts:
        page = tree(alert["html"])
        e = alert["evidence"]
        cards = {n.attrs["data-card"]: n for n in page.having("data-card")}
        assert set(cards) >= {"why", "since", "who-knows", "check"}, set(cards)
        why = cards["why"].text()
        opened = e["opened"]
        assert f"LSN {opened['lsn']}" in why, why
        if opened["inputs"]:
            assert f"{opened['inputs'][0]['value']} > " in why, why
        since = cards["since"].tagged("time")
        assert since and since[0].attrs.get("data-clock") == opened["clock"]
        knows = cards["who-knows"]
        if blocked(e):
            assert "not sent" in knows.text() and "✗" in knows.text(), knows.text()
            assert knows.tagged("time"), "since when it waits"
        else:
            for delivery in e["deliveries"]:
                assert delivery["recipient"] in knows.text()
            stamps = [t.attrs.get("data-clock") for t in knows.tagged("time")]
            assert len(stamps) >= len(e["deliveries"]) and set(stamps) <= {"wall"}
        links = [a.attrs.get("href") for a in cards["check"].tagged("a")]
        assert check_href(alert["check"]) in links


def drawn_window(svg: Node) -> tuple[int, int]:
    return int(attr(svg, "data-start")), int(attr(svg, "data-end"))


def last_ok_before(samples, at: int, threshold: float) -> int:
    """The data time of the last sample at or below the threshold before `at`:
    where the wait that ended in the opening began."""
    before = [t for t, v in samples if t < at and not (v > threshold)]
    return max(before) if before else min(t for t, _ in samples)


def test_the_chart_is_fitted_to_the_episode_with_a_bounded_lead_in(board):
    """Lead-in: more than nothing, and at most half the episode or back to the
    last OK sample before the opening (where its wait began), whichever is
    longer. Tail: past the closing by at most half the episode (1 s at
    least); an open episode's chart ends at the newest sample (+1, half-open).
    The 10-minute window around a 5-second episode is what this forbids."""
    for alert in board.alerts:
        e = alert["evidence"]
        threshold = 0.5 if alert["check"] == "warm" else 0.9
        samples = board.written[e["group"]["host"]]
        opened = e["opened"]["at"]
        closed = e["closed"]
        if closed is not None and closed["clock"] != "data":
            continue
        until = board.newest if closed is None else closed["at"]
        lasted = until - opened
        lead = max(lasted // 2, opened - last_ok_before(samples, opened, threshold), 1_000)
        svgs = charts(tree(alert["html"]))
        assert svgs, "no chart"
        for svg in svgs:
            start, end = drawn_window(svg)
            assert 0 < opened - start <= lead, (alert["check"], opened - start, lead)
            if closed is None:
                assert end == board.newest + 1
            else:
                assert 0 < end - closed["at"] <= max(lasted // 2, 1_000) + 1, (
                    end - closed["at"],
                    lasted,
                )


def is_round_step(step: Decimal) -> bool:
    exponent = step.adjusted()
    mantissa = step.scaleb(-exponent).normalize()
    return mantissa in (Decimal(1), Decimal(2), Decimal("2.5"), Decimal(5))


def test_the_charts_y_ticks_are_round_numbers(board):
    for alert in board.alerts:
        for svg in charts(tree(alert["html"])):
            ticks = svg.having("data-tick-y")
            assert len(ticks) >= 2, "fewer than two y ticks"
            values = [Decimal(t.attrs["data-tick-y"]) for t in ticks]
            steps = {b - a for a, b in zip(sorted(values), sorted(values)[1:], strict=False)}
            assert len(steps) == 1, steps
            [step] = steps
            assert is_round_step(step), step
            for value, tick in zip(values, ticks, strict=True):
                assert value % step == 0, (value, step)
                assert Decimal(tick.text()) == value, tick.text()


def test_the_threshold_and_the_opening_are_labelled_on_the_chart(board):
    for alert in board.alerts:
        threshold = "0.5" if alert["check"] == "warm" else "0.9"
        for svg in charts(tree(alert["html"])):
            text = " ".join(t.text() for t in svg.tagged("text"))
            assert f"> {threshold}" in text, text
            assert "FIRING" in text, text


def test_no_version_lane_unless_the_version_changed(board):
    for alert in board.alerts:
        assert len(alert["evidence"]["definitions"]) == 1  # no change on the board
        bands = [g for g in tree(alert["html"]).tagged("g") if "band" in g.classes()]
        assert bands == [], alert["check"]


def test_the_legend_shows_only_the_states_drawn(board):
    for alert in board.alerts:
        page = tree(alert["html"])
        drawn = {s for strip in strips(page) for s in segment_states(strip)}
        legend = one(page.having("data-legend"), "legends")
        assert {b.attrs["data-badge"] for b in badges(legend)} == drawn, alert["check"]


def test_the_server_writes_every_plotted_points_time_and_value(board):
    """For the hover readout: each series line carries `data-t` and `data-v`,
    one per vertex, and each pair is a sample of the chart's answer."""
    for alert in board.alerts:
        answer = {(t, v) for t, v in alert["chart"]["points"] if isinstance(v, int | float)}
        for svg in charts(tree(alert["html"])):
            lines = series_lines(svg)
            assert lines, alert["check"]
            for line in lines:
                for _, _, t, v in plotted(line):
                    assert (t, float(v)) in answer, (t, v)
            assert "tabindex" in svg.attrs, "the readout is keyboard-reachable"


def test_the_alert_page_runs_only_the_chart_script_and_the_check_page_none(board):
    script = re.compile(r"<script\b[^>]*>")
    chart = getattr(ASSETS, "chart", None)
    assert chart is not None, "Assets has no `chart` (static/chart.js)"
    for alert in board.alerts:
        assert script.findall(alert["html"]) == [f'<script src="{chart}" defer>']
    for _, html in board.checks.values():
        assert "<script" not in html


# The marble diagram: the check's phase machine around each edge.


def edges_of(evidence: dict) -> list[str]:
    """The FSM edges an episode's page draws a diagram of: its opening, and its
    resolving when a sample closed it."""
    closed = evidence["closed"]
    return ["open"] + ([] if closed is None or closed["clock"] != "data" else ["resolve"])


def marble_diagrams(alert: dict) -> list[Node]:
    found = [n for n in tree(alert["html"]).tagged("svg") if "marbles" in n.classes()]
    assert [n.attrs.get("data-edge") for n in found] == edges_of(alert["evidence"]), alert["check"]
    return found


def marble_columns(svg: Node) -> list[Node]:
    columns = svg.having("data-value")
    steps = [int(attr(c, "data-step")) for c in columns]
    assert steps == sorted(steps)
    return columns


def engine(samples, spec_text: str) -> dict[int, dict[str, str]]:
    """The docs' marble engine (tests/marble.py) over every sample of one
    series, from its first: each data time to its column's rows."""
    values = tuple("NaN" if math.isnan(v) else repr(v) for _, v in samples)
    times = tuple(str(t // 1000) for t, _ in samples)
    assert all(t % 1000 == 0 for t, _ in samples)
    spec = _check_spec(spec_text, "page")
    done = run(Marble(spec_text, {"t": times, "value": values}, spec))
    return {
        t: {row: done.rows[row][i] for row in ("value", "count", "phase", "notify")}
        for i, (t, _) in enumerate(samples)
    }


def test_the_marble_rows_are_what_the_check_does(board):
    """Differential: the rendered value, count, phase and notify rows equal
    the docs' marble engine over the same samples and definition; a decision
    not sent is ✗ where the engine says ● or ○."""
    seen = 0
    for alert in board.alerts:
        e = alert["evidence"]
        diagrams = marble_diagrams(alert)
        owed = set((e["blocked_by"] or {}).get("decisions", ()))
        samples = board.written[e["group"]["host"]]
        for diagram in diagrams:
            spec = attr(diagram, "data-check")
            if alert["check"] == "slow":
                assert _check_spec(spec, "page") == _check_spec(SLOW_SPEC, "docs")
            expected = engine(samples, spec)
            columns = marble_columns(diagram)
            assert 0 < len(columns) <= 12, len(columns)
            for column in columns:
                t = int(attr(column, "data-t"))
                want = expected[t]
                got = {row: attr(column, f"data-{row}") for row in ("count", "phase", "notify")}
                assert float(attr(column, "data-value")) == float(want["value"]) or (
                    column.attrs["data-value"] == want["value"] == "NaN"
                )
                assert (got["count"], got["phase"]) == (want["count"], want["phase"]), (t, got)
                if want["notify"] == ".":
                    assert got["notify"] == "."
                else:
                    sent = int(attr(column, "data-lsn")) not in owed
                    assert got["notify"] == (want["notify"] if sent else "✗"), (t, got)
                seen += 1
    assert seen >= 20


def test_each_marble_diagram_holds_its_edge_and_counts_what_it_elides(board):
    for alert in board.alerts:
        e = alert["evidence"]
        samples = board.written[e["group"]["host"]]
        times = [t for t, _ in samples]
        for diagram in marble_diagrams(alert):
            edge = diagram.attrs["data-edge"]
            columns = marble_columns(diagram)
            lsns = {c.attrs.get("data-lsn") for c in columns}
            fact = e["opened"] if edge == "open" else e["closed"]
            assert str(fact["lsn"]) in lsns, (edge, lsns)
            shown_t = [int(c.attrs["data-t"]) for c in columns]
            # Between two neighbours shown: nothing, or one `…` marble counting it.
            elided = [int(attr(n, "data-elided")) for n in diagram.having("data-elided")]
            gaps = [
                sum(1 for t in times if a < t < b)
                for a, b in zip(shown_t, shown_t[1:], strict=False)
            ]
            assert sorted(g for g in gaps if g) == sorted(elided), (gaps, elided)
            # The window starts where the wait began (the last OK sample) or at the
            # series' first sample.
            first = engine(samples, diagram.attrs["data-check"])[shown_t[0]]
            if edge == "open":
                assert first["phase"] == "OK" or shown_t[0] == times[0], first


def test_each_marble_has_a_tooltip_and_each_decision_a_link(board):
    for alert in board.alerts:
        for diagram in marble_diagrams(alert):
            text = " ".join(t.text() for t in diagram.tagged("text"))
            spec = diagram.attrs["data-check"]
            assert spec in text.replace(" · ", ", "), (spec, text)
            for row in ("count", "phase", "notify"):
                assert row in text, row
            steps = sorted({int(n.attrs["data-step"]) for n in diagram.having("data-step")})
            assert steps == list(range(len(steps)))
            for column in marble_columns(diagram):
                [title] = [n for n in column.walk() if n.tag == "title"][:1] or [None]
                assert title is not None, "no tooltip"
                tip = "".join(c for c in title.children if isinstance(c, str))
                assert ISO.search(tip) and "data" in tip, tip
                if column.attrs["data-notify"] != ".":
                    assert f"LSN {column.attrs['data-lsn']}" in tip, tip
                    assert column.tagged("a") or column.inside(lambda n: n.tag == "a")
            ident = attr(diagram, "id")
            buttons = [
                b
                for b in tree(alert["html"]).having("data-replay")
                if b.attrs.get("aria-controls") == ident
            ]
            assert len(buttons) == 1 and buttons[0].tag == "button", ident
            assert "replay" in buttons[0].text()


# Everywhere.


def test_no_page_has_a_sentence_or_a_placeholder(board):
    for html in board.pages():
        assert PLACEHOLDER not in html
        assert "PENDING:" not in html
        assert sentences(tree(html)) == [], sentences(tree(html))[:5]


def test_the_empty_shard_says_so_without_sentences(tmp_path):
    from gregoreo.application.fragments import page_model, shard_page
    from gregoreo.domain.shard_view import ShardView

    page = tree(shard_page(page_model(ShardView()), _READER, ""))
    assert sentences(page) == []
    assert page.by_id("problems").having("data-problem") == []
    assert page.by_id("open-alerts").having("data-notified") == []
    assert page.having("data-empty"), "an empty state is marked as one"


def test_every_time_carries_its_clock(board):
    for html in board.pages():
        page = tree(html)
        for time in page.tagged("time"):
            clock = attr(time, "data-clock")
            assert clock in ("data", "wall"), clock
            value, word = time_parts(time)
            assert word == clock, time.text()
            assert CLOCK_TIME.fullmatch(value) or AGE.match(value), value
            title = attr(time, "title")
            assert ISO.search(title) and clock in title, title
        for run_ in runs(page):
            if ISO.search(run_):
                raise AssertionError(f"an ISO time on screen: {run_!r}")
        for node in page.walk():
            if node.tag in ("time", "svg") or node.inside(lambda n: n.tag in ("time", "svg")):
                continue
            own = " ".join(c for c in node.children if isinstance(c, str))
            assert not CLOCK_TIME.search(own), (node.tag, own)
        for svg in charts(page):
            text = [t.text() for t in svg.tagged("text")]
            assert any(re.search(r"\bdata\b", t) for t in text), "the axis says its clock"


def test_no_full_hash_is_on_screen(board):
    for html in board.pages():
        for run_ in runs(tree(html)):
            assert not HASH.search(run_), run_


def test_svg_text_uses_the_pages_font(board):
    for html in board.pages():
        for node in tree(html).walk():
            if node.inside(lambda n: n.tag == "svg") or node.tag == "svg":
                assert node.attrs.get("font-family", "inherit") == "inherit", node.attrs


def sprite_symbols() -> set[str]:
    path = DIRECTORY / "icons.svg"
    assert path.is_file(), "no vendored sprite static/icons.svg"
    sprite = path.read_text()
    return set(re.findall(r'<symbol\b[^>]*\bid="([^"]+)"', sprite))


def test_every_icon_is_a_symbol_of_the_sprite_and_has_words_beside_it(board):
    symbols = sprite_symbols()
    assert symbols
    prefix = re.compile(r"^/static/icons\.svg(?:\?v=[^#]*)?#([\w-]+)$")
    used = 0
    for html in board.pages():
        page = tree(html)
        for target in use_targets(page):
            found = prefix.match(target.replace("&amp;", "&"))
            assert found and found[1] in symbols, target
            used += 1
        for icon in icons(page):
            assert icon.attrs.get("aria-hidden") == "true", icon.attrs
            holder = icon.parent
            assert holder is not None
            words = holder.text().strip()
            assert words or holder.attrs.get("title"), f"an icon alone in <{holder.tag}>"
    assert used


def test_states_problems_deliveries_clocks_and_facts_carry_icons(board):
    page = tree(board.shard_html)
    holders = (
        page.having("data-problem")
        + badges(page)
        + page.having("data-notified")
        + page.tagged("time")
        + [li for li in page.tagged("li") if li.attrs.get("id", "").startswith("f-")]
    )
    assert holders
    for holder in holders:
        assert icons(holder), f"no icon in <{holder.tag} {holder.attrs}>"


def adr_rows() -> dict[str, str]:
    """The vendored files' table in ADR 0045: file name to its row."""
    rows = {}
    for line in ADR.read_text().splitlines():
        found = re.match(r"^\| `([^`]+)` \|", line)
        if found:
            rows[found[1]] = line
    return rows


PERMISSIVE = ("MIT", "ISC", "BSD-2-Clause", "BSD-3-Clause", "0BSD", "Apache-2.0")


def test_every_static_file_is_ours_copied_or_vendored_and_pinned_in_the_adr():
    """A file under static/ is the project's own (the stylesheet and the two
    scripts), a copy of the logo, or vendored: each vendored one is in ADR
    0045's table with its sha256 and licence, and the sha256 is the file's."""
    own = {"shard.css", "shard.js", "chart.js"}
    names = {p.name for p in DIRECTORY.iterdir() if p.is_file()}
    vendored = {v.name for v in VENDORED}
    copied = {c.name for c in COPIED}
    assert names == own | vendored | copied, names ^ (own | vendored | copied)
    assert {"htmx.min.js", "sse.js", "icons.svg"} <= vendored
    rows = adr_rows()
    for v in VENDORED:
        body = (DIRECTORY / v.name).read_bytes()
        assert hashlib.sha256(body).hexdigest() == v.sha256, v.name
        assert v.license.split()[0] in PERMISSIVE, v.license
        assert v.url.startswith("https://")
        row = rows.get(v.name)
        assert row is not None, f"{v.name} is not in ADR 0045's table"
        assert v.sha256 in row and v.license.split()[0] in row and v.version in row, row


def test_the_sprite_is_lucides_and_has_a_versioned_url():
    lucide = one([v for v in VENDORED if v.name == "icons.svg"], "vendored sprites")
    assert lucide.license.split()[0] == "ISC"
    assert getattr(ASSETS, "icons", "").startswith("/static/icons.svg?v=")
    assert getattr(ASSETS, "chart", "").startswith("/static/chart.js?v=")


def test_the_csp_still_allows_only_this_servers_scripts(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        csp = dict(respond(live, "GET", "/").headers)["Content-Security-Policy"]
    assert "script-src 'self';" in csp and "unsafe-" not in csp
    for name in ("chart.js",):
        assert (DIRECTORY / name).is_file(), f"no static/{name}"
        code = "\n".join(
            line
            for line in (DIRECTORY / name).read_text().splitlines()
            if not line.lstrip().startswith("//")
        )
        for forbidden in ("eval", "innerHTML", "Function(", "fetch(", "XMLHttpRequest"):
            assert forbidden not in code, forbidden


def test_motion_is_off_under_reduced_motion_and_never_loops():
    rules = css_blocks(CSS.read_text())
    reduced = [
        (head, body)
        for head, body in rules
        if any("prefers-reduced-motion" in h and "reduce" in h for h in head[:-1])
    ]
    assert reduced, "no prefers-reduced-motion: reduce block"
    joined = " ".join(f"{head[-1]} {{{body}}}" for head, body in reduced)
    assert "*" in joined
    assert re.search(r"animation(?:-name)?\s*:\s*none", joined), joined
    assert re.search(r"transition(?:-property)?\s*:\s*none", joined), joined
    assert "infinite" not in CSS.read_text()


def test_nothing_animates_on_first_load(board):
    """A rule that animates applies to something a fresh page doesn't hold
    (a class htmx adds on a swap, a pseudo-class of the pointer or focus, a
    view transition): numbers are final on load."""
    fresh = set()
    for html in board.pages():
        for node in tree(html).walk():
            fresh |= node.classes()
            fresh |= {f"[{name}]" for name in node.attrs}
    interaction = (":hover", ":focus", ":active", "::view-transition", ":target")
    for head, body in css_blocks(CSS.read_text()):
        if any("prefers-reduced-motion" in h for h in head[:-1]):
            continue
        if not re.search(r"animation(?:-name)?\s*:\s*(?!none)", body):
            continue
        for selector in head[-1].split(","):
            if any(mark in selector for mark in interaction):
                continue
            hooks = set(re.findall(r"\.([\w-]+)", selector)) | {
                f"[{a}]" for a in re.findall(r"\[([\w-]+)", selector)
            }
            assert hooks - fresh, f"{selector.strip()} animates on a fresh page"


def test_swaps_use_view_transitions(board):
    meta = re.search(r'<meta name="htmx-config" content=\'([^\']*)\'>', board.shard_html)
    assert meta is not None
    settings = json.loads(meta[1])
    assert settings["allowEval"] is False
    assert settings.get("globalViewTransitions") is True


# Phones.


def test_a_phone_gets_a_chart_laid_out_for_its_width(board):
    """Re-laid out, not scaled down: a chart variant whose own width is a
    phone's content width or less, its text at 11 px or more when shown at
    that width."""
    for alert in board.alerts:
        svgs = charts(tree(alert["html"]))
        for svg in svgs:
            assert float(attr(svg, "data-layout-width")) == view_box(svg)[2]
        narrow = [s for s in svgs if view_box(s)[2] <= PHONE_CONTENT]
        assert narrow, "no phone-sized chart"
        for svg in narrow:
            scale = PHONE_CONTENT / view_box(svg)[2]
            assert min(font_sizes(svg)) * scale >= MIN_TEXT, font_sizes(svg)


def test_nothing_is_fixed_wider_than_a_phone(board):
    for html in board.pages():
        for node in tree(html).walk():
            if node.inside(lambda n: n.tag == "svg"):
                continue
            width = node.attrs.get("width")
            if width is not None and not width.endswith("%"):
                assert float(width) <= PHONE, (node.tag, width)
    for head, body in css_blocks(CSS.read_text()):
        if any("min-width" in h for h in head[:-1]):
            continue  # a wide screen's own layout
        for prop, px in re.findall(r"(?<![-\w])((?:min-)?width|flex-basis)\s*:\s*(\d+)px", body):
            assert int(px) <= PHONE, (head, prop, px)
        for columns in re.findall(r"grid-template-columns\s*:\s*([^;]+)", body):
            assert sum(int(n) for n in re.findall(r"(\d+)px", columns)) <= PHONE, (head, columns)


# Live updates: the row, the banner and the counts move together.


FAILING = DeliveryFailingEntry(3, DeliveryFailing("cpu", "v1", WEB, 2, DOWN, 30))
RESTORED = DeliveryRestoredEntry(4, DeliveryRestored(40))


def board_numbers(html: str) -> dict:
    """What the page says of cpu: its row's state and notified line, the open
    alert's state and ✓/✗, and each banner's count."""
    page = tree(html)
    row = one(page.having("data-check", "cpu"), "rows of cpu")
    alerts = page.by_id("open-alerts").having("data-notified")
    banners = {
        b.attrs["data-problem"]: b.attrs.get("data-not-notified", b.attrs.get("data-frozen"))
        for b in page.having("data-problem")
    }
    notified = re.search(r"(\d+) of (\d+) notified", row.text())
    return {
        "check": row.attrs["data-state"],
        "notified": notified[0] if notified else None,
        "alerts": [(a.attrs["data-state"], a.attrs["data-notified"]) for a in alerts],
        "banners": banners,
    }


@pytest.mark.parametrize(
    ("entries", "expected"),
    [
        pytest.param(
            (config(1, "cpu@v1"), firing(2), FAILING),
            {
                "check": "firing",
                "notified": "0 of 1 notified",
                "alerts": [("firing", "no")],
                "banners": {"delivery_failing": "1"},
            },
            id="a-failing-delivery",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), FAILING, RESTORED),
            {
                "check": "firing",
                "notified": "1 of 1 notified",
                "alerts": [("firing", "yes")],
                "banners": {},
            },
            id="restored",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=3)),
            {
                "check": "frozen",
                "notified": "1 of 1 notified",
                "alerts": [("frozen", "yes")],
                "banners": {"check_quarantined": "1"},
            },
            id="quarantined",
        ),
    ],
)
def test_a_delta_moves_the_row_the_banner_and_the_counts_together(entries, expected):
    before = page_of(folded(*entries[:-1])[0])
    view, rows = folded(*entries)
    patched = apply_swaps(before, delta_fragments(view, rows))
    assert shown(patched) == shown(page_of(view))
    assert board_numbers(patched) == expected


def test_a_run_of_failing_and_restored_is_collapsed_with_every_fact_reachable():
    pairs = 10
    entries = [config(1, "cpu@v1"), firing(2)]
    lsn = 3
    for _ in range(pairs):
        entries.append(DeliveryFailingEntry(lsn, DeliveryFailing("cpu", "v1", WEB, 2, DOWN, lsn)))
        entries.append(DeliveryRestoredEntry(lsn + 1, DeliveryRestored(lsn + 1)))
        lsn += 2
    view, _ = folded(*entries)
    page = tree(page_of(view))
    section = page.by_id("timeline")
    ids = [li.attrs["id"] for li in section.tagged("li") if li.attrs.get("id", "").startswith("f-")]
    assert ids == [f"f-{n}" for n in range(lsn - 1, 2, -1)]  # every fact, newest first, once
    collapsed = [
        d
        for d in section.tagged("details")
        if len([li for li in d.tagged("li") if li.attrs.get("id", "").startswith("f-")])
        == 2 * pairs
    ]
    assert len(collapsed) == 1
    summary = one(collapsed[0].tagged("summary"), "summaries")
    text = summary.text()
    assert f"×{pairs}" in text and "failing" in text and "restored" in text, text
