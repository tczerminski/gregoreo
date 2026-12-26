"""The shard explorer as a status board: each page answers its question at first
glance, and every picture tells the truth about the model.

- the status page: is anything wrong, and does anyone know? Problem banners
  first, with their impact counted from the same rows the page lists; a
  checks table whose badges are the checks' states; open alerts with
  sent ✓ or not sent ✗;
- a check page: how is this check behaving? Its header badge is its state,
  one row per series, closed episodes resolved (never a green OK), runs of
  them collapsed with every one still reachable;
- an alert page: why did it happen, and who knows? A chart fitted to the
  episode with round ticks, a why / since / who-knows card each with its
  clock, and a marble diagram whose rows are the check's own series phase machine;
- everywhere: every time labelled with its clock, no sentences on screen
  outside tooltips and empty states, no full hashes, the page's font in
  the SVGs, icons from the vendored sprite with a text beside them, no
  motion on load and none under reduced motion, a phone-sized chart.

The pages are served from one real store (tests/board_store.py) by `query`'s
own handler; the seams (`data-*` attributes and elements) are in the task's
contract and read by tests/board_tools.py.
"""

import functools
import hashlib
import itertools
import json
import math
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, TypedDict, override

import pytest

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored
from gregoreo.facts.domain.audit import AuditEntry, DeliveryFailedEntry, DeliveryRestoredEntry
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.problems import StatusView
from gregoreo.ingest.application.config import Config
from gregoreo.query.adapters.http.query_http import ASSETS
from gregoreo.query.adapters.http.static_files import COPIED, DIRECTORY, VENDORED
from gregoreo.query.application.chart import ChartAnswer, SeriesAnswer
from gregoreo.query.application.definitions import interpreted
from gregoreo.query.application.evidence import CheckAnswer, EvidenceAnswer
from gregoreo.query.application.fragments import delta_fragments
from gregoreo.query.application.live_shard import LiveShard, Reader
from gregoreo.query.application.page_parts import alert_href, check_href
from tests.audit_entries import (
    DOWN,
    WEB,
    config,
    delivered,
    delivery,
    firing,
    quarantined,
    resolved,
)
from tests.board_store import (
    FLAPS,
    MINUTE_SPEC,
    PATIENT_SPEC,
    SLOW_SPEC,
    STEP,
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
    placement,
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
from tests.delivering import Unreachable
from tests.explain_store import A, B, Receipts, hot, shard_config, warm
from tests.marble import Marble, check_spec, run
from tests.page_tools import answered, apply_swaps, shown
from tests.readers import open_live_shard
from tests.stores import open_disk_store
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

    class Alert(TypedDict):
        """An alert's page and the answers it was drawn from."""

        evidence: EvidenceAnswer
        chart: SeriesAnswer
        html: str
        check: str

    def __init__(self, written: dict[str, list[tuple[int, float]]], live: LiveShard) -> None:
        self.written = written
        self.status: StatusView | None = None
        """ingest's own status view as its store closed (`/status`'s numbers)."""
        self.newest = max(t for samples in written.values() for t, _ in samples)
        self.shard = live.shard()
        self.status_html = _get(live, "/")
        self.by_path = {"/": self.status_html}
        """Every page served, by its path: where a link lands."""
        self.checks: dict[str, tuple[CheckAnswer, str]] = {}
        for name in self.shard["checks"]["live"] + self.shard["checks"]["quarantined"]:
            answer = live.check(name)
            assert answer is not None, name  # the shard lists it
            self.checks[name] = (answer, _get(live, check_href(name)))
            self.by_path[check_href(name)] = self.checks[name][1]
        self.alerts: list[Board.Alert] = []
        for name, (answer, _) in self.checks.items():
            for episode in answer["episodes"]:
                lsn = episode["opened"]["lsn"]
                evidence = live.alert(name, episode["group_key"], lsn)
                assert evidence is not None, (name, lsn)  # the check's own episode
                chart = live.chart(evidence)
                href = alert_href(name, episode["group_key"], lsn)
                html = _get(live, href)
                self.by_path[href] = html
                self.alerts.append(
                    {"evidence": evidence, "chart": chart, "html": html, "check": name}
                )
        # The timeline's own pages its pages link to (an alert card's
        # permalink to a fact older than its episode): fetched too, so a
        # link there is checked where it lands, not refused as a page the
        # board does not serve.
        for html in list(self.by_path.values()):
            for a in tree(html).tagged("a"):
                target = a.attrs.get("href", "").replace("&amp;", "&").partition("#")[0]
                if target.startswith("/timeline?") and target not in self.by_path:
                    self.by_path[target] = _get(live, target)

    def pages(self) -> list[str]:
        return [self.status_html, *(html for _, html in self.checks.values())] + [
            a["html"] for a in self.alerts
        ]

    def alert(self, check: str, host: str, *, open_: bool | None = None) -> Board.Alert:
        found = [
            a
            for a in self.alerts
            if a["check"] == check
            and a["evidence"]["group"].get("host") == host
            and (open_ is None or (a["evidence"]["closed"] is None) == open_)
        ]
        return found[0]


def _get(live: LiveShard, path: str) -> str:
    reply = answered(live, "GET", path)
    assert reply.status == 200, (path, reply.status)
    return reply.body.decode()


@pytest.fixture(scope="module")
def board(tmp_path_factory: pytest.TempPathFactory) -> Board:
    data = tmp_path_factory.mktemp("board") / "data"
    status: list[StatusView] = []
    written = board_store(data, status)
    with open_live_shard(data, board_config()) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        assert live.shard()["reader"]["caught_up"]
        board = Board(written, live)
        [board.status] = status
        return board


def blocked(alert_evidence: EvidenceAnswer) -> bool:
    return alert_evidence["blocked_by"] is not None


def under_quarantine(alert_evidence: EvidenceAnswer) -> bool:
    held = alert_evidence["quarantined_since"]
    return held is not None and held["until"] is None


def evidence_of(board: Board, alert: Mapping[str, Any]) -> EvidenceAnswer:
    """The open alert's evidence, as its alert page was built from."""
    for a in board.alerts:
        e = a["evidence"]
        if (e["check"], e["group_key"], e["opened"]["lsn"]) == (
            alert["check"],
            alert["group_key"],
            alert["opened"]["lsn"],
        ):
            found: EvidenceAnswer = e
            return found
    raise AssertionError(alert)


def check_state(board: Board, name: str) -> tuple[str, int]:
    """A check's state as the view has it, and its open alerts: quarantined
    while quarantined, removed when no version runs, else firing with any
    open, else ok."""
    sections = board.shard["checks"]
    by_section = {s: sections[s] for s in ("live", "quarantined", "removed")}
    section = next(s for s, names in by_section.items() if name in names)
    count = sum(1 for a in board.shard["open_alerts"] if a["check"] == name)
    if section == "quarantined":
        return "quarantined", count
    if section == "removed":
        return "removed", count
    return ("firing" if count else "ok"), count


def attr(node: Node, name: str) -> str:
    assert name in node.attrs, f"<{node.tag}> has no {name}: {node.attrs}"
    return node.attrs[name]


def main_of(page: Node) -> Node:
    main: Node = one(page.tagged("main"), "main")
    return main


# The status page: is anything wrong, and does anyone know?


def test_the_first_section_after_the_path_is_the_problem_banners(board: Board) -> None:
    """Under the page's path (its heading, "status"), impact first: the
    problem banners."""
    page = tree(board.status_html)
    path, first = [c for c in main_of(page).children if isinstance(c, Node)][:2]
    assert path.attrs.get("aria-label") == "breadcrumb", path.attrs
    assert first.attrs.get("id") == "problems", first.attrs
    banners = first.having("data-problem")
    assert [b.attrs["data-problem"] for b in banners] == [
        p["kind"] for p in board.shard["problems"]
    ]
    for banner, problem in zip(banners, board.shard["problems"], strict=True):
        # A link to the fact that opened it.
        links = [a for a in banner.tagged("a") if f"LSN {problem['since']['lsn']}" in a.text()]
        assert links, banner.text()


AA_TEXT = 4.5
"""WCAG 2 AA's least contrast for text under 18 px (the page's is 13 px)."""


@functools.cache
def _compound(text: str) -> tuple[str | None, tuple[str, ...]] | None:
    """One compound selector (tag, `.class`, `#id`, `[attr]`, `[attr="v"]`) as
    its tag, if it names one, and its other parts; None for any other text.
    Read once per text: a page's geometry tries the same few hundred
    selectors on its elements millions of times, and reading them again
    each time was most of those tests' time."""
    found = re.fullmatch(r"([a-zA-Z][\w-]*|\*)?((?:[.#][\w-]+|\[[^\]]+\])*)", text)
    if found is None:
        return None
    return found[1], tuple(re.findall(r"[.#][\w-]+|\[[^\]]+\]", found[2]))


def _compound_matches(compound: str, node: Node) -> bool:
    """Whether one compound selector picks `node`."""
    found = _compound(compound)
    if found is None or node.tag in ("#root", None):
        return False
    tag, parts = found
    if tag not in (None, "*", node.tag):
        return False
    for part in parts:
        if part[0] == "." and part[1:] not in node.classes():
            return False
        if part[0] == "#" and node.attrs.get("id") != part[1:]:
            return False
        if part[0] == "[":
            name, _, value = part[1:-1].partition("=")
            if name not in node.attrs or (value and node.attrs[name] != value.strip("\"'")):
                return False
    return True


class UnsupportedSelector(Exception):
    """A rule for an element through a combinator the tests' cascade does not
    model (`>`, `~`). Skipped, it would leave every geometry and colour test
    blind to a rule the browser applies, and they would pass while the page
    differs: refused loudly instead, so the reader is extended first."""


def _previous_element(node: Node) -> Node | None:
    before = None
    assert node.parent is not None
    for sibling in node.parent.children:
        if sibling is node:
            return before
        before = sibling if isinstance(sibling, Node) else before
    raise AssertionError("not among its parent's children")


def _steps_match(steps: tuple[str, ...], node: Node) -> bool:
    """`steps` (compounds, each after its combinator: " " or "+") picks `node`."""
    before, last = steps[:-1], steps[-1]
    if not _compound_matches(last.lstrip("+ "), node):
        return False
    if not before:
        return True
    if last.startswith("+"):
        previous = _previous_element(node)
        return previous is not None and _steps_match(before, previous)
    return any(_steps_match(before, at) for at in node.ancestors())


@functools.cache
def selector_steps(selector: str) -> tuple[str, ...] | None:
    """`selector` as its compounds, each after its combinator, read once per
    selector: descendant (` `) and adjacent sibling (`+`) ones. None for a
    selector with a pseudo-class or pseudo-element, which is not read (none
    of them colours a banner's text or sizes a box at rest; `::before` has
    its own reader, tests/test_page_layout.py `before_width`); one with `>`
    or `~` raises `UnsupportedSelector`."""
    if ":" in selector:
        return None
    if re.search(r"[>~]", re.sub(r"\[[^\]]*\]", "", selector)):
        raise UnsupportedSelector(selector)
    return tuple(re.findall(r"(?:\+\s*)?[^\s+]+", selector.strip()))


def selector_matches(selector: str, node: Node) -> bool:
    """Whether `selector` picks `node`; never, when `selector_steps` does not
    read it."""
    steps = selector_steps(selector)
    return steps is not None and _steps_match(steps, node)


def _cascaded(
    node: Node, names: tuple[str, ...], rules: list[tuple[str, str]], tokens: Mapping[str, str]
) -> str | None:
    """The colour `node`'s own rules give one of `names` (by specificity, then
    order), a `var(--x)` resolved from `:root`; None when no rule sets it."""
    best = None
    for order, (selector, body) in enumerate(rules):
        if not selector_matches(selector, node):
            continue
        rank = (
            len(re.findall(r"#[\w-]+", selector)),
            len(re.findall(r"\.[\w-]+|\[[^\]]*\]", selector)),
            len(re.findall(r"(?:^|\s)[a-zA-Z]", selector)),
            order,
        )
        for name, value in re.findall(r"(?<![-\w])([\w-]+)\s*:\s*([^;]+)", body):
            colour = re.search(r"var\((--[\w-]+)\)|#[0-9a-fA-F]{3,6}\b", value)
            if name in names and colour is not None and (best is None or rank >= best[0]):
                best = (rank, tokens[colour[1]] if colour[1] else colour[0])
    return None if best is None else best[1]


def _luminance(hex_colour: str) -> float:
    digits = hex_colour.lstrip("#")
    digits = "".join(c * 2 for c in digits) if len(digits) == 3 else digits
    channels = [int(digits[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    r, g, b = (c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in channels)
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def contrast(a: str, b: str) -> float:
    """WCAG 2's contrast ratio of two colours."""
    hi, lo = sorted((_luminance(a), _luminance(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def test_every_banner_text_meets_aa_contrast(board: Board) -> None:
    """Lighthouse: the muted text (`time`, `.err`) on the frozen banner's
    background was 4.34:1. Every text inside a `[data-problem]` banner, in
    the colour its rules give it (or its parent's), against the nearest
    background at or above it, is at least 4.5:1; the colours read from
    shard.css's tokens, so a token's change is checked too."""
    css = re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.DOTALL)
    tokens = dict(re.findall(r"(--[\w-]+)\s*:\s*(#[0-9a-fA-F]{3,6})\b", css))
    rules = [
        (selector.strip(), body)
        for head, body in css_blocks(css)
        if len(head) == 1
        for selector in head[-1].split(",")
    ]

    def first(node: Node | None, names: tuple[str, ...]) -> str:
        while node is not None:
            found = _cascaded(node, names, rules, tokens)
            if found is not None:
                return found
            node = node.parent
        raise AssertionError(f"no rule gives {names}")

    banners = tree(board.status_html).having("data-problem")
    assert {b.attrs["data-problem"] for b in banners} >= {"delivery_failed", "check_quarantined"}
    checked = 0
    for banner in banners:
        for node in [banner, *banner.walk()]:
            if node.inside(lambda n: n.tag == "svg") or not any(
                isinstance(c, str) and c.strip() for c in node.children
            ):
                continue
            ink = first(node, ("color",))
            ground = first(node, ("background", "background-color"))
            ratio = contrast(ink, ground)
            checked += 1
            assert ratio >= AA_TEXT, (
                banner.attrs["data-problem"],
                node.tag,
                node.classes(),
                ink,
                ground,
                round(ratio, 2),
            )
    assert checked


def test_each_open_alert_row_says_sent_or_not_sent_as_its_evidence_does(board: Board) -> None:
    page = tree(board.status_html)
    rows = page.by_id("open-alerts").having("data-sent")
    assert len(rows) == len(board.shard["open_alerts"])
    expected = [
        "no" if blocked(evidence_of(board, a)) else "yes" for a in board.shard["open_alerts"]
    ]
    assert sorted(r.attrs["data-sent"] for r in rows) == sorted(expected)
    crosses = [r for r in rows if r.attrs["data-sent"] == "no"]
    # hot, warm, slow and nanny on b, on the script label and on the long
    # label: nanny's three are FROZEN as well, and still not sent.
    assert len(crosses) == expected.count("no") == 12
    for row in rows:
        shown_text = row.text()
        if row.attrs["data-sent"] == "no":
            assert "✗" in shown_text, shown_text
            assert "✓" not in shown_text, shown_text
        else:
            assert "✓" in shown_text, shown_text
            assert "✗" not in shown_text, shown_text


OWED = re.compile(r"\b(\d+) notifications? owed\b")
"""The delivery banner's impact: the notifications owed (decisions no one was
told of), as ingest's `/status` counts them."""


TARGET = 24
"""WCAG 2.2's least target size, CSS px (Lighthouse's `target-size`)."""


def test_every_summary_is_a_target_at_least_24_px_high(board: Board, tmp_path: Path) -> None:
    """A version-change episode's two `<summary>` rows were 19.5 px high: under
    the 24 px a pointer target needs. Every `<summary>` on every page is
    picked by a rule that sets `min-height` to 24 px or more."""
    rules = [
        (selector.strip(), body)
        for head, body in css_blocks(re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.DOTALL))
        if len(head) == 1
        for selector in head[-1].split(",")
    ]
    pages = [*board.pages(), _version_change_page(tmp_path)]
    found = 0
    for html in pages:
        for summary in tree(html).tagged("summary"):
            found += 1
            heights = [
                int(px)
                for selector, body in rules
                if selector_matches(selector, summary)
                for px in re.findall(r"(?<![-\w])min-height\s*:\s*(\d+)px", body)
            ]
            assert heights, (summary.parent, heights)
            assert max(heights) >= TARGET, (summary.parent, heights)
    assert found


def _version_change_page(tmp_path: Path) -> str:
    """An alert page with two definitions (a version change): its definitions
    section is two `<summary>` rows."""
    from gregoreo.query.application.alert_page import episode_page

    found = two_versions(tmp_path)
    chart: ChartAnswer = {
        "series": None,
        "start": 0,
        "end": 400_000,
        "note": None,
        "points": [(1_000, 0.95), (2_000, 0.5)],
        "beyond_retention": False,
    }
    return episode_page(found, chart, unsent=(), places={})


def test_the_delivery_banner_counts_the_notifications_owed_as_ingest_does(board: Board) -> None:
    """The banner counted the open alerts not notified: an alert that fired and
    resolved with nobody told dropped out of the count, and the board said
    "0 not notified" while ingest owed two. It counts
    what is owed (`data-owed`, "N notifications owed"), equal to ingest's
    own count, and to the decisions that wait in every episode's
    evidence, open or closed."""
    assert board.status is not None
    owed = board.status.owed.count
    waiting = sum(
        len(a["evidence"]["blocked_by"]["decisions"])
        for a in board.alerts
        if a["evidence"]["blocked_by"] is not None
    )
    assert waiting == owed > 12, (waiting, owed)
    banner = one(tree(board.status_html).having("data-problem", "delivery_failed"), "banners")
    assert int(attr(banner, "data-owed")) == owed
    said = OWED.search(banner.text())
    assert said, banner.text()
    assert int(said[1]) == owed, banner.text()


KNOWN_TOTALS = {
    # The README's quick start: fires at 0.95, resolves at 0.88, nobody told.
    "quick-start": (0, (0.42, 0.95, 0.88)),
    # Told of the opening; the pager goes down before the resolve.
    "down-after-firing": (2, (0.42, 0.95, 0.88)),
    # Three flaps with the pager down from the second sample.
    "flapping": (1, (0.2, 0.95, 0.2, 0.95, 0.2, 0.95, 0.2)),
}
"""(samples sent while the pager is up, then every sample in order): small
stores whose owed count ingest knows."""


@pytest.mark.parametrize("name", list(KNOWN_TOTALS))
def test_the_owed_count_is_ingests_owed_count(tmp_path: Path, name: str) -> None:
    """Known totals: the board's owed count, from the audit alone, equals what
    ingest's own status view holds owed for the same writes."""
    from tests.board_store import Pager
    from tests.explain_store import A, hot, shard_config
    from tests.stores import open_disk_store

    up, values = KNOWN_TOTALS[name]
    data = tmp_path / "data"
    pager = Pager()
    clock = iter(range(1_765_000_000_000, 1_765_000_000_000 + 100_000, 1_000))
    with open_disk_store(data, [hot()], pager, lambda: next(clock)) as store:
        for i, value in enumerate(values):
            pager.up = i < up
            store.append(A, 1_000 * (i + 1), value)
        owed = store.status_view().owed.count
    assert owed >= 1
    with open_live_shard(data, shard_config(hot())) as live:
        for _ in range(100):
            live.tick()
        html = _get(live, "/")
    banner = one(tree(html).having("data-problem", "delivery_failed"), "delivery banners")
    assert int(attr(banner, "data-owed")) == owed, (name, banner.text())
    said = OWED.search(banner.text())
    assert said, banner.text()
    assert int(said[1]) == owed, banner.text()


class _Calls(Receipts):
    """Tells the notifications whose call numbers are in `ok`; every other
    call fails (the pager down)."""

    def __init__(self, ok: Iterable[int]) -> None:
        self.ok, self.calls = set(ok), 0
        self.told: list[str] = []
        """The check of each notification told, in order: ingest's side."""

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        self.calls += 1
        if self.calls not in self.ok:
            raise Unreachable("pager down")
        self.told.append(notification.check)
        return super().notify(notification)


def _wall() -> Callable[[], int]:
    clock = iter(range(1_765_000_000_000, 1_765_000_000_000 + 100_000, 1_000))
    return lambda: next(clock)


def _banner_owed(data: Path, config: Config) -> int:
    """The status page's owed count, as served: `data-owed` and its words agree."""
    with open_live_shard(data, config) as live:
        for _ in range(100):
            live.tick()
        html = _get(live, "/")
    banner = one(tree(html).having("data-problem", "delivery_failed"), "delivery banners")
    said = OWED.search(banner.text())
    assert said, banner.text()
    assert int(said[1]) == int(attr(banner, "data-owed")), banner.text()
    return int(attr(banner, "data-owed"))


REMOVALS = {
    # (samples of host a and b before the restart, the config it restarts with)
    "one-open-version-change": ([("a", 0.95)], "hot@0.99"),
    "two-open-version-change": ([("a", 0.95), ("b", 0.95)], "hot@0.99"),
    "fired-and-resolved-version-change": ([("a", 0.95), ("a", 0.5)], "hot@0.99"),
    "one-open-removed": ([("a", 0.95)], "warm"),
    "two-open-removed": ([("a", 0.95), ("b", 0.95)], "warm"),
}
"""A check's identity removed by a restart while the pager is down: ingest
drops the identity's earlier owed decisions and owes one closing notice
for it, whatever was open."""


@pytest.mark.parametrize("name", list(REMOVALS))
def test_a_check_removed_during_an_outage_owes_what_ingest_owes(tmp_path: Path, name: str) -> None:
    """The owed count after a removal is ingest's own count: the closing
    notice supersedes every earlier decision of its identity, owed or not.
    The expected number is ingest's own status view, never the board's."""
    samples, then = REMOVALS[name]
    hosts = {"a": A, "b": B}
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], _Calls(()), _wall()) as store:
        for i, (host, value) in enumerate(samples):
            store.append(hosts[host], 1_000 * (i + 1), value)
    checks = [hot(0.99)] if then == "hot@0.99" else [warm()]
    with open_disk_store(data, checks, _Calls(()), _wall()) as store:
        store.append(A, 10_000, 0.1)
        owed = store.status_view().owed.count
    assert owed >= 1
    assert _banner_owed(data, shard_config(hot(), *checks)) == owed, name


def test_two_decisions_at_one_lsn_owe_only_the_one_not_told(tmp_path: Path) -> None:
    """hot and warm fire on one sample: two decisions at one LSN. The first
    is told and the second fails, and the Delivered is written before the
    DeliveryFailed; the owing that starts at that LSN must leave out the
    decision already told. Ingest owes one."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot(), warm()], _Calls({1}), _wall()) as store:
        store.append(A, 1_000, 0.95)
        owed = store.status_view().owed.count
    assert owed == 1
    assert _banner_owed(data, shard_config(hot(), warm())) == owed


def test_a_version_back_and_forth_in_one_outage_owes_what_ingest_owes(tmp_path: Path) -> None:
    """hot v1, then v2, then v1 again, the pager down throughout. Each change
    closes the identity it removes. v2's closing supersedes v2's earlier
    decisions only: the v1 closing written before it stays owed, so a rule
    that drops every owed notice of the check's name under-counts."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], _Calls(()), _wall()) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [hot(0.8)], _Calls(()), _wall()) as store:
        store.append(A, 2_000, 0.5)
    with open_disk_store(data, [hot()], _Calls(()), _wall()) as store:
        store.append(A, 3_000, 0.95)
        owed = store.status_view().owed.count
    assert owed >= 2
    assert _banner_owed(data, shard_config(hot(), hot(0.8))) == owed


def test_of_two_checks_firing_on_one_sample_only_the_untold_ones_row_reads_not_sent(
    tmp_path: Path,
) -> None:
    """hot and warm fire on one sample; the first is told and the second
    fails. Which check was told is the receiver's record (ingest's
    side), not the view's: on that check's page its episode carries no ✗,
    on the other's it does. A check page that marks the owed episodes of
    every check would mark both."""
    data = tmp_path / "data"
    receiver = _Calls({1})
    with open_disk_store(data, [hot(), warm()], receiver, _wall()) as store:
        store.append(A, 1_000, 0.95)
        assert store.status_view().owed.count == 1
    [told] = receiver.told
    with open_live_shard(data, shard_config(hot(), warm())) as live:
        for _ in range(100):
            live.tick()
        pages = {name: tree(_get(live, check_href(name))) for name in ("hot", "warm")}
    for name, page in pages.items():
        [row] = page.having("data-episode")
        if name == told:
            assert row.attrs.get("data-sent") != "no", name
            assert "✗" not in row.text(), name
        else:
            assert row.attrs.get("data-sent") == "no", name
            assert "✗" in row.text(), name


def test_of_two_episodes_opened_at_one_lsn_only_the_untold_one_reads_not_sent(
    tmp_path: Path,
) -> None:
    """warm arrives with a config while hosts a and b are over its threshold:
    both its episodes open at the config's LSN. The first announcement is
    told, the second fails. On warm's page the told episode carries no ✗;
    the other one does (each as its evidence says)."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot(0.99)], _Calls(range(1, 100)), _wall()) as store:
        store.append(A, 1_000, 0.7)
        store.append(B, 1_000, 0.7)
    with open_disk_store(data, [hot(0.99), warm()], _Calls({1}), _wall()) as store:
        assert store.status_view().owed.count == 1
    config = shard_config(hot(0.99), warm())
    with open_live_shard(data, config) as live:
        for _ in range(100):
            live.tick()
        answer = live.check("warm")
        assert answer is not None
        page = tree(_get(live, check_href("warm")))
        told = {}
        for e in answer["episodes"]:
            evidence = live.alert("warm", e["group_key"], e["opened"]["lsn"])
            assert evidence is not None
            told[alert_href("warm", e["group_key"], e["opened"]["lsn"])] = (
                evidence["blocked_by"] is None
            )
    assert len(told) == 2, told
    assert sorted(told.values()) == [False, True], told
    rows = page.having("data-episode")
    assert len(rows) == 2
    for row in rows:
        [href] = [a.attrs["href"] for a in row.tagged("a")]
        if told[href]:
            assert row.attrs.get("data-sent") != "no", href
            assert "✗" not in row.text(), href
        else:
            assert row.attrs.get("data-sent") == "no", href
            assert "✗" in row.text(), href


def test_a_check_pages_episode_row_says_not_sent_while_its_decisions_are_owed(board: Board) -> None:
    """A resolved episode whose decisions no one was told of carries ✗ on its
    check's page, as an open one does; a told one carries no ✗."""
    owed_closed = 0
    for alert in board.alerts:
        e = alert["evidence"]
        page = tree(board.checks[alert["check"]][1])
        [row] = page.having("data-episode", str(e["opened"]["lsn"]))
        if e["blocked_by"] is not None:
            assert row.attrs.get("data-sent") == "no", row.text()
            assert "✗" in row.text(), row.text()
            owed_closed += e["closed"] is not None
        else:
            assert row.attrs.get("data-sent") != "no", row.text()
            assert "✗" not in row.text(), row.text()
    assert owed_closed >= 4  # host e's episodes, resolved with the pager down


def test_the_quarantine_banner_counts_the_alerts_it_holds_as_the_rows_do(board: Board) -> None:
    """An alert a quarantine holds is firing, with a quarantined marker
    beside it; the banner counts the rows with the marker."""
    page = tree(board.status_html)
    rows = page.by_id("open-alerts").having("data-sent")
    held_rows = [r for r in rows if r.having("data-badge", "quarantined")]
    expected = [a for a in board.shard["open_alerts"] if under_quarantine(evidence_of(board, a))]
    # nanny's on a (sent before the pager went down) and on b, the script
    # label and the long label (not sent).
    assert len(held_rows) == len(expected) == 4
    assert {r.attrs["data-state"] for r in rows} == {"firing"}
    banner = one(page.having("data-problem", "check_quarantined"), "quarantine banners")
    assert int(attr(banner, "data-quarantined")) == len(held_rows)
    assert re.search(r"\b4\b\D*quarantined", banner.text()), banner.text()


def test_each_check_row_shows_its_state_its_count_and_how_many_were_sent(board: Board) -> None:
    page = tree(board.status_html)
    rows = page.by_id("checks").having("data-check")
    assert sorted(r.attrs["data-check"] for r in rows) == sorted(board.checks)
    for row in rows:
        name = row.attrs["data-check"]
        state, count = check_state(board, name)
        assert attr(row, "data-state") == state, name
        badge = first_badge(row)
        assert badge.attrs["data-badge"] == state, name
        if state == "firing":
            assert re.search(rf"\b{count}\b firing", badge.text()), badge.text()
        mine = [a for a in board.shard["open_alerts"] if a["check"] == name]
        if mine:
            told = sum(1 for a in mine if not blocked(evidence_of(board, a)))
            assert f"{told} of {len(mine)} sent" in row.text(), row.text()
        strip = one(strips(row), f"strips in {name}'s row")
        assert segment_states(strip)[-1] == state, (name, segment_states(strip))


def test_each_open_alert_row_says_its_value_against_its_threshold(board: Board) -> None:
    page = tree(board.status_html)
    rows = page.by_id("open-alerts").having("data-sent")
    for alert in board.shard["open_alerts"]:
        href = alert_href(alert["check"], alert["group_key"], alert["opened"]["lsn"])
        row = one(
            [r for r in rows if any(a.attrs.get("href") == href for a in r.tagged("a"))],
            f"rows linking {href}",
        )
        value = alert["opened"]["inputs"][0]["value"]
        assert f"{value} > 0.9" in row.text() or f"{value} > 0.5" in row.text(), row.text()
        state = one([n for n in row.walk() if "state" in n.classes()], "state cells")
        assert first_badge(state).attrs["data-badge"] == row.attrs["data-state"]


def test_a_removed_and_a_quiet_check_read_removed_and_ok(tmp_path: Path) -> None:
    from gregoreo.query.application.fragments import page_model, status_page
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
        html = status_page(page_model(explorer.view), _READER, "1-0")
    rows = {r.attrs["data-check"]: r for r in tree(html).having("data-check")}
    assert set(rows) == {"hot", "warm"}, set(rows)
    assert rows["hot"].attrs["data-state"] == "removed"
    assert rows["warm"].attrs["data-state"] == "ok"
    assert first_badge(rows["hot"]).attrs["data-badge"] == "removed"
    assert "removed" in first_badge(rows["hot"]).text()
    assert "ok" in first_badge(rows["warm"]).text()
    for row in rows.values():
        assert segment_states(strips(row)[0])[-1] == row.attrs["data-state"]


_READER: Reader = {
    "caught_up": True,
    "audit_problem": None,
    "series_problem": None,
    "poller_failure": None,
    "audit_doubt": None,
    "series_doubt": None,
}


# The check page: how is this check behaving?


def test_a_check_headers_badge_is_its_state_with_its_count(board: Board) -> None:
    for name, (answer, html) in board.checks.items():
        page = tree(html)
        h1 = one(page.tagged("h1"), "h1")
        state, count = check_state(board, name)
        badge = first_badge(h1)
        assert badge.attrs["data-badge"] == state, name
        if state == "firing":
            assert re.search(rf"\b{count}\b firing", badge.text()), badge.text()
        # The identity it runs: in a tooltip, not on screen.
        if answer["live_identity"] is not None:
            titles = [n.attrs["title"] for n in page.having("title")]
            assert any(answer["live_identity"] in t for t in titles), name


def test_a_check_page_has_a_row_per_series_whose_badge_and_strip_end_agree(board: Board) -> None:
    """A row's badge is the series' own state: firing while it has an open
    episode, else ok. On a quarantined check too: quarantined is the check's
    state (its h1), not a series'; there the strip ends in the quarantine's
    overlay, since nothing decides for any of its series."""
    seen = set()
    for name, (answer, html) in board.checks.items():
        page = tree(html)
        rows = page.having("data-group")
        groups = {e["group_key"] for e in answer["episodes"]}
        assert {r.attrs["data-group"] for r in rows} == groups, name
        for row in rows:
            key = row.attrs["data-group"]
            open_ = [e for e in answer["episodes"] if e["group_key"] == key and e["closed"] is None]
            state = "firing" if open_ else "ok"
            assert attr(row, "data-state") == state, (name, key)
            assert first_badge(row).attrs["data-badge"] == state, (name, key)
            strip = one(strips(row), f"strips in {name}'s row of {key}")
            end = "quarantined" if answer["section"] == "quarantined" else state
            assert segment_states(strip)[-1] == end, (name, key, segment_states(strip))
            if answer["section"] == "quarantined":
                seen.add(state)
    assert seen == {"firing", "ok"}, seen  # nanny: a, b and c firing, d closed


def test_a_closed_episode_is_never_badged_ok_and_open_ones_come_first(board: Board) -> None:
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
                assert badge == "firing", badge
            else:
                assert badge == "closed", badge
                assert first_badge(item).text().startswith("closed · "), item.text()


def test_a_run_of_resolved_episodes_of_one_series_is_collapsed_and_whole(board: Board) -> None:
    answer, html = board.checks["hot"]
    d = [e for e in answer["episodes"] if e["group"].get("host") == "d"]
    assert len(d) == FLAPS
    assert all(e["closed"] is not None for e in d)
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


def test_a_definition_is_collapsed(board: Board) -> None:
    for name, (_, html) in board.checks.items():
        pres = tree(html).tagged("pre")
        assert pres, name
        for pre in pres:
            holders = [a for a in pre.ancestors() if a.tag == "details"]
            assert holders, name
            assert "open" not in holders[0].attrs, name


# The alert page: why did it happen, and who knows?


def test_an_alert_headers_badge_is_its_state_never_ok_once_closed(board: Board) -> None:
    for alert in board.alerts:
        h1 = one(tree(alert["html"]).tagged("h1"), "h1")
        states = [b.attrs["data-badge"] for b in badges(h1)]
        e = alert["evidence"]
        assert states == (["firing"] if e["closed"] is None else ["closed"]), states


def test_the_card_says_why_status_and_who_knows_each_with_its_clock(board: Board) -> None:
    """Three cards: why, status and who knows. The check's card is gone (the
    check is in the breadcrumb, its definition beside the episode
    timeline), and so is the since card: its one line was the opening's
    time, which the h1 already says. The opening's LSN stays one click
    away, as why's evidence line (the deciding sample's decision)."""
    for alert in board.alerts:
        page = tree(alert["html"])
        e = alert["evidence"]
        cards = {n.attrs["data-card"]: n for n in page.having("data-card")}
        assert set(cards) == {"why", "status", "who-knows"}, set(cards)
        why = cards["why"].text()
        opened = e["opened"]
        assert f"LSN {opened['lsn']}" in why, why
        if opened["inputs"]:
            assert f"{opened['inputs'][0]['value']} > " in why, why
        knows = cards["who-knows"]
        if blocked(e):
            assert "not sent" in knows.text(), knows.text()
            assert "✗" in knows.text(), knows.text()
            assert knows.tagged("time"), "since when it waits"
        else:
            for delivery in e["deliveries"]:
                assert delivery["recipient"] in knows.text()
            stamps = [t.attrs.get("data-clock") for t in knows.tagged("time")]
            assert len(stamps) >= len(e["deliveries"])
            assert set(stamps) <= {"wall"}


def drawn_window(svg: Node) -> tuple[int, int]:
    return int(attr(svg, "data-start")), int(attr(svg, "data-end"))


def last_ok_before(samples: Sequence[tuple[int, float]], at: int, threshold: float) -> int:
    """The data time of the last sample at or below the threshold before `at`:
    where the wait that ended in the opening began."""
    # A NaN is no sample (Check.apply drops it): no wait begins there.
    before = [t for t, v in samples if t < at and not math.isnan(v) and not (v > threshold)]
    return max(before) if before else min(int(t) for t, _ in samples)


def test_the_chart_is_fitted_to_the_episode_with_a_bounded_lead_in(board: Board) -> None:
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
        assert until is not None  # a data clock's closing has its data time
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
                assert 0 < end - until <= max(lasted // 2, 1_000) + 1, (
                    end - until,
                    lasted,
                )


def is_round_step(step: Decimal) -> bool:
    exponent = step.adjusted()
    mantissa = step.scaleb(-exponent).normalize()
    return mantissa in (Decimal(1), Decimal(2), Decimal("2.5"), Decimal(5))


def test_the_charts_y_ticks_are_round_numbers(board: Board) -> None:
    from tests.test_chart_y_ticks import tick_value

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
                # Whole or SI-prefixed (tests/test_chart_y_ticks.py).
                assert tick_value(tick.text()) == value, tick.text()


def test_the_threshold_and_the_opening_are_labelled_on_the_chart(board: Board) -> None:
    """The opening's word (FIRED) is drawn; the threshold's value is said by its
    label, or, where the label would overprint a text placed before it (a
    decision's word: a decision is the fact), by its line's title."""
    for alert in board.alerts:
        threshold = "0.5" if alert["check"] == "warm" else "0.9"
        for svg in charts(tree(alert["html"])):
            text = " ".join(t.text() for t in svg.tagged("text"))
            lines = [own_title(g) for g in svg.tagged("g") if "threshold" in g.classes()]
            assert lines, lines
            assert all(threshold in title for title in lines), lines
            labels = [g for g in svg.tagged("g") if "threshold-label" in g.classes()]
            assert all(f"> {threshold}" in g.text() for g in labels), text
            assert "fired" in text, text


def test_no_version_lane_unless_the_version_changed(board: Board) -> None:
    for alert in board.alerts:
        assert len(alert["evidence"]["definitions"]) == 1  # no change on the board
        bands = [g for g in tree(alert["html"]).tagged("g") if "band" in g.classes()]
        assert bands == [], alert["check"]


def own_title(node: Node) -> str:
    """The text of `node`'s own `<title>`, its first element child (the
    tooltip, and its name to assistive technology); "" when it has none."""
    first = next((c for c in node.children if isinstance(c, Node)), None)
    if first is None or first.tag != "title":
        return ""
    return "".join(c for c in first.children if isinstance(c, str)).strip()


def described(node: Node, what: object) -> str:
    """`node` describes itself: an image of its own (`role="img"`) with a
    non-empty `<title>` as its first child, and nothing above it hides it
    from assistive technology (an ancestor `role="img"` makes its children
    presentational; `aria-hidden` removes them). Its title."""
    said = own_title(node)
    assert said, (what, node.tag, node.attrs, "no title")
    assert node.attrs.get("role") == "img", (what, node.attrs)
    hidden = [
        (a.tag, a.attrs.get("class"))
        for a in node.ancestors()
        if a.attrs.get("role") == "img" or a.attrs.get("aria-hidden") == "true"
    ]
    assert hidden == [], (what, hidden)
    return said


def test_every_segment_of_the_strip_says_its_state_without_a_legend(board: Board) -> None:
    """The legend under the strip went: each state segment describes itself,
    its title naming its state (FIRING, OK, …) and read by assistive
    technology as its name; its word, or its glyph, is on it
    (tests/test_svg.py pins those)."""
    seen = set()
    for alert in board.alerts:
        for strip in strips(tree(alert["html"]).by_id("strip")):
            for g in strip.tagged("g"):
                if "seg" not in g.classes():
                    continue
                [state] = [c[2:] for c in g.classes() if c.startswith("s-")]
                said = described(g, alert["check"])
                assert state in said.lower(), (alert["check"], state, said)
                seen.add(state)
    assert {"ok", "firing"} <= seen, seen


def event_marks(strip: Node) -> list[Node]:
    """The event lane's marks of an alert's strip (`<g class="mark">`): a
    config change (`change`) is the version lane's."""
    return [g for g in strip.tagged("g") if "mark" in g.classes() and "change" not in g.classes()]


def title_text(node: Node) -> str:
    """What a mark's own `<title>` says."""
    [title] = [n for n in node.walk() if n.tag == "title"][:1]
    return "".join(c for c in title.children if isinstance(c, str))


def symbol_of(use: Node) -> str:
    """The sprite symbol a `<use>` draws."""
    found = re.fullmatch(r"/static/icons\.svg(?:\?v=[^#]*)?#([\w-]+)", use.attrs["href"])
    assert found, use.attrs
    return found[1]


SCALES = (672 / 800, 1.0, 2.0, 3.0)
"""How far a wide strip is stretched: its 800 units shown from 672 px (a
720 px screen less its gutters) to 2400 px (the page's cap). A phone's
343 units are shown at 343 px or less."""


def mark_box(mark: Node, scale: float = 1.0) -> tuple[str, float, float, float]:
    """An event mark's icon: its symbol, its left edge in CSS px on its strip
    shown `scale` times its own width (its share of the width scaled, its
    offset in px not), its width and height. One `<use>` of the sprite, no
    text glyph (⚠ and ✉ fell back to a symbol font at half the height of
    ◆). At scale 1, px are the strip's own units."""
    [use] = mark.tagged("use")
    assert mark.tagged("text") == [], "an event mark is an icon, not a glyph"
    anchor, offset = placement(use, "x")
    box = (anchor * scale + offset, float(use.attrs["width"]), float(use.attrs["height"]))
    return (symbol_of(use), *box)


EVENT_KINDS = {
    "transition",
    "check_defined",
    "check_removed",
    "check_quarantined",
    "delivery_failed",
    "delivery_restored",
    "scraping_leader_changed",
}
"""The fact kinds the event lane draws (with each delivery). A definition is drawn in the
version lane too, where the version changes."""


def fact_symbol(row: Mapping[str, object]) -> str:
    """The symbol the facts list draws for a fact (a decision's: its state's)."""
    from gregoreo.query.application.page_parts import KIND_ICONS, STATE_ICONS

    kind, to = str(row["kind"]), row.get("to")
    symbol = STATE_ICONS.get(to, "") if kind == "transition" and isinstance(to, str) else ""
    return symbol or KIND_ICONS[kind]


def test_every_event_mark_is_an_icon_at_the_strips_type_size(board: Board) -> None:
    """Each event mark is the sprite's icon, as tall and as wide as the strip's
    text (what ◆ drew at), its symbol the one the facts list and the banners
    draw for its kind: one mark per thing ("delivery failed" was a
    bell-off in the banner and the facts, and ⚠ under the strip)."""
    seen = set()
    for alert in board.alerts:
        e = alert["evidence"]
        expected = {fact_symbol(row) for row in e["facts"] if row["kind"] in EVENT_KINDS}
        expected |= {"mail"} if e["deliveries"] else set()
        for strip in strips(tree(alert["html"]).by_id("strip")):
            size = float(strip.attrs["font-size"])
            drawn = set()
            for mark in event_marks(strip):
                symbol, _, width, height = mark_box(mark)
                assert width == height == size, (alert["check"], width, height, size)
                drawn.add(symbol)
            assert drawn == expected, (alert["check"], drawn, expected)
            seen |= drawn
    assert {"bell-off", "mail", "circle-pause"} <= seen, seen
    banner = one(tree(board.status_html).having("data-problem", "delivery_failed"), "banners")
    assert [symbol_of(u) for u in banner.tagged("use")][:1] == ["bell-off"]


KIND_WORDS = {
    "transition": "decision",
    "check_defined": "check defined",
    "check_removed": "removed",
    "check_quarantined": "quarantined",
    "delivery_failed": "delivery failed",
    "delivery_restored": "delivery restored",
    "scraping_leader_changed": "scraping leader",
    "delivery": "delivered",
}
"""What an event icon's title calls its fact: the words the legend gave it."""


def assert_marks_name_their_facts(strip: Node, e: Mapping[str, Any], what: object) -> int:
    """Each event mark of `strip` describes itself (`described`): its title
    names its fact, by its kind's word (KIND_WORDS) and its `LSN n`, and for
    a decision the state it moved to. One mark per fact the lane draws (each
    event kind, and each delivery). The number of marks."""
    drawn = [r for r in e["facts"] if r["kind"] in EVENT_KINDS]
    drawn += [{**d, "kind": "delivery"} for d in e["deliveries"]]
    by_lsn = {r["lsn"]: r for r in drawn}
    named = []
    for mark in event_marks(strip):
        said = described(mark, what)
        # Its own LSN, after a separator: a delivery's words name its
        # decision's LSN first.
        lsn = re.search(r"· LSN (\d+)\b", said)
        assert lsn is not None, (what, said)
        row = by_lsn.get(int(lsn[1]))
        assert row is not None, (what, said, sorted(by_lsn))
        assert KIND_WORDS[row["kind"]].lower() in said.lower(), (what, said)
        if row["kind"] == "transition":
            assert row["to"] in said.lower(), (what, said)
        named.append(row["lsn"])
    assert sorted(named) == sorted(by_lsn), (what, named, sorted(by_lsn))
    return len(named)


def test_every_event_icon_on_the_strip_names_its_fact_without_a_legend(board: Board) -> None:
    """A ◆ and an ✉ drew under the strip with nothing to say what they are,
    and then a legend said it once for all of them. The legend went: each
    icon says which fact it is, as its tooltip and its accessible name."""
    marks = 0
    for alert in board.alerts:
        for strip in strips(tree(alert["html"]).by_id("strip")):
            marks += assert_marks_name_their_facts(strip, alert["evidence"], alert["check"])
    assert marks


def test_no_two_event_marks_overprint(board: Board) -> None:
    """A decision's mark and its delivery's share a time, and drew one over the
    other. In each strip, each mark's icon starts at or past the end of the
    one before it, and every event is a mark of its own (its title in it)."""
    from gregoreo.query.application.strips import events, placed

    for alert in board.alerts:
        e = alert["evidence"]
        said = [title for _, _, _, title, _ in events(e, placed(e, places={}), {}, places={})]
        for strip in strips(tree(alert["html"]).by_id("strip")):
            marks = event_marks(strip)
            for scale in SCALES:
                boxes = sorted(mark_box(m, scale)[1:3] for m in marks)
                for (x, w), (x_next, _) in itertools.pairwise(boxes):
                    assert x_next >= x + w - 0.05, (alert["check"], scale, boxes)
            titles = [title_text(m) for m in marks]
            assert len(titles) == len(said)
            for title in said:
                assert any(title in t for t in titles), (alert["check"], title, titles)


def assert_no_event_mark_clipped(strip: Node, said: str) -> None:
    """Each event mark's icon lies inside its strip, at every scale it is shown at."""
    width = view_box(strip)[2]
    for mark in event_marks(strip):
        for scale in SCALES:
            _, x, w, _ = mark_box(mark, scale)
            assert x >= -0.05, (said, scale, x, w, width)
            assert x + w <= width * scale + 0.05, (said, scale, x, w, width)


def a_decision_its_delivery_and_a_quarantine(board: Board) -> tuple[EvidenceAnswer, int, int]:
    """hot's open episode on host a (one decision at t1, its delivery placed
    at t1) with nanny's quarantine added, its failing sample at t2 = t1 +
    30 s: three marks, two of them at one time."""
    e = board.alert("hot", "a", open_=True)["evidence"]
    [decision] = [r for r in e["facts"] if r["kind"] == "transition"]
    assert len(e["deliveries"]) == 1
    [quarantine] = board.alert("nanny", "b")["evidence"]["facts"][-1:]
    assert quarantine["kind"] == "check_quarantined"
    assert quarantine["failure"] is not None
    t1 = decision["at"]
    assert t1 is not None
    t2 = t1 + 30_000
    later = quarantine.copy()
    later["lsn"] = decision["lsn"] + 1
    later["failure"] = {**quarantine["failure"], "timestamp": t2}
    both: EvidenceAnswer = e.copy()
    both["facts"] = [decision, later]
    return both, t1, t2


def test_overprinting_event_marks_stand_an_icon_apart_in_audit_order(board: Board) -> None:
    """Away from the edges: each icon is centred on its time; of two at one
    time, the later in audit order (a delivery after its decision) is nudged
    right by an icon's width (gregoreo/query/docs/gotchas.md). So the decision's icon at
    x(t1) − w/2, its delivery's at x(t1) + w/2, and the quarantine's at
    x(t2) − w/2, untouched."""
    from gregoreo.query.application.alert_page import CHART_WIDTH
    from gregoreo.query.application.strips import episode_strip
    from gregoreo.query.application.svg import plot_x

    e, t1, t2 = a_decision_its_delivery_and_a_quarantine(board)
    start, end = t1 - 60_000, t2 + 60_000
    strip = tree(episode_strip(e, start, end, CHART_WIDTH, places={})).tagged("svg")[0]
    at = {mark_box(m)[0]: mark_box(m)[1:3] for m in event_marks(strip)}
    x1, x2 = (plot_x(t, start, end, CHART_WIDTH) for t in (t1, t2))
    decision = fact_symbol(e["facts"][0])
    w = float(strip.attrs["font-size"])
    expected = {decision: x1 - w / 2, "mail": x1 + w / 2, "circle-pause": x2 - w / 2}
    assert at.keys() == expected.keys(), at
    for symbol, x in expected.items():
        assert abs(at[symbol][0] - x) <= 0.05, (symbol, at[symbol], x)
        assert at[symbol][1] == w, (symbol, at[symbol], x)


def test_a_wall_marks_dashed_tick_stands_under_its_icons_centre(board: Board) -> None:
    """A wall-clock fact's dashed tick is drawn at its icon's centre, x + w/2,
    at every scale the strip is shown at."""
    from gregoreo.query.application.alert_page import CHART_WIDTH
    from gregoreo.query.application.strips import episode_strip

    e, t1, t2 = a_decision_its_delivery_and_a_quarantine(board)
    strip = tree(episode_strip(e, t1 - 60_000, t2 + 60_000, CHART_WIDTH, places={})).tagged("svg")[
        0
    ]
    walls = [m for m in event_marks(strip) if "wall" in m.classes()]
    assert len(walls) == 2  # the delivery and the quarantine
    for mark in walls:
        [line] = mark.tagged("line")
        anchor, offset = placement(line, "x1")
        for scale in SCALES:
            _, x, w, _ = mark_box(mark, scale)
            tick = anchor * scale + offset
            assert abs(tick - (x + w / 2)) <= 0.05, (scale, line.attrs, x, w)
        assert line.attrs["x1"] == line.attrs["x2"]


def test_every_kind_of_event_has_an_icon_that_names_its_fact(board: Board) -> None:
    """Every kind `strips.events` draws (a decision with and without inputs,
    a removal, a quarantine, a failing and a restored delivery, a
    scraping leader change, a delivery) gets the facts list's symbol for it, and its
    icon's title names its fact."""
    from gregoreo.query.application.alert_page import CHART_WIDTH
    from gregoreo.query.application.strips import episode_strip, events, placed

    e = board.alert("hot", "a", open_=True)["evidence"]
    [decision] = [r for r in e["facts"] if r["kind"] == "transition"]
    t = decision["at"]
    assert t is not None
    wall = {"clock": "wall", "at": 1_765_000_000_000}
    rows: list[Any] = [  # every kind, hand-made: only what the strip reads
        decision,
        {**decision, "lsn": decision["lsn"] + 1, "inputs": []},
        {**wall, "kind": "check_removed", "lsn": decision["lsn"] + 2, "identity": "hot@x"},
        {**wall, "kind": "check_defined", "lsn": decision["lsn"] + 7, "identity": "hot@x"}
        | {"change": None, "again": True},
        {**wall, "kind": "check_quarantined", "lsn": decision["lsn"] + 3, "identity": "hot@x"}
        | {"error": "E: x", "failure": None},
        {**wall, "kind": "delivery_failed", "lsn": decision["lsn"] + 4, "error": "down"},
        {**wall, "kind": "delivery_restored", "lsn": decision["lsn"] + 5},
        {**wall, "kind": "scraping_leader_changed", "lsn": decision["lsn"] + 6}
        | {"previous": "n1", "leader": "n2"},
    ]
    every = e | {"facts": rows}
    drawn = {
        symbol for _, symbol, _, _, _ in events(every, placed(every, places={}), {}, places={})
    }
    expected = {fact_symbol(row) for row in rows} | {"mail"}
    assert drawn == expected, drawn ^ expected
    assert drawn <= sprite_symbols()
    strip = tree(episode_strip(every, t - 60_000, t + 60_000, CHART_WIDTH, places={})).tagged(
        "svg"
    )[0]
    assert assert_marks_name_their_facts(strip, every, "every kind") == len(rows) + 1


def test_no_event_mark_is_clipped(board: Board) -> None:
    """Marks that would overprint are nudged right, an icon's width each: a
    run of them at the window's right edge must not be pushed past the
    strip's edge, where the SVG cuts it off. On the board's strips, and on
    the alert with most events drawn with every event at its right edge
    (a window that ends at its first event: each is clamped there)."""
    from gregoreo.query.application.alert_page import CHART_WIDTH, PHONE_WIDTH
    from gregoreo.query.application.strips import episode_strip, events, placed

    for alert in board.alerts:
        for strip in strips(tree(alert["html"]).by_id("strip")):
            assert_no_event_mark_clipped(strip, alert["check"])
    e = max(
        (a["evidence"] for a in board.alerts),
        key=lambda e: len(events(e, placed(e, places={}), {}, places={})),
    )
    times = [t for t, _, _, _, _ in events(e, placed(e, places={}), {}, places={})]
    assert len(times) >= 3, times
    end = min(times)
    for width in (CHART_WIDTH, PHONE_WIDTH):
        strip = tree(episode_strip(e, end - 60_000, end, width, places={})).tagged("svg")[0]
        assert len(event_marks(strip)) == len(times)
        assert_no_event_mark_clipped(strip, f"right edge at {width}")


def test_the_server_writes_every_plotted_points_time_and_value(board: Board) -> None:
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


def test_the_alert_page_runs_only_the_chart_script_and_the_check_page_none(board: Board) -> None:
    """A closed episode's page runs the chart's script and the zones' (every
    page does, tests/test_time_zones.py). An open one's also runs the
    stream's (htmx, its SSE extension, shard.js), for its newer facts
    indicator (tests/test_newer_facts.py); every one from this server. A
    check's page runs the zones' alone."""
    script = re.compile(r"<script\b[^>]*>")
    chart = getattr(ASSETS, "chart", None)
    assert chart is not None, "Assets has no `chart` (static/chart.js)"
    stream = {ASSETS.htmx, ASSETS.sse, ASSETS.js}
    for alert in board.alerts:
        found = script.findall(alert["html"])
        assert f'<script src="{chart}" defer>' in found
        srcs = {re.findall(r'src="([^"]*)"', tag)[0] for tag in found}
        zone = getattr(ASSETS, "zone", None)
        want = {chart, zone} | (stream if alert["evidence"]["closed"] is None else set())
        assert srcs == want, (alert["check"], found)
        assert len(found) == len(want), (alert["check"], found)
    for _, html in board.checks.values():
        found = script.findall(html)
        assert found == [f'<script src="{getattr(ASSETS, "zone", None)}" defer>'], found


# The marble diagram: the check's series phase machine around each edge.


def edges_of(evidence: Mapping[str, Any]) -> list[str]:
    """The FSM edges an episode's page draws a diagram of: its opening, and its
    resolving when a sample closed it."""
    closed = evidence["closed"]
    return ["open"] + ([] if closed is None or closed["clock"] != "data" else ["resolve"])


def all_marble_diagrams(alert: Mapping[str, Any]) -> list[Node]:
    """Every marble diagram of an alert page, a phone's layouts (`data-phone`)
    included."""
    return [n for n in tree(alert["html"]).tagged("svg") if "marbles" in n.classes()]


def marble_diagrams(alert: Mapping[str, Any]) -> list[Node]:
    """An alert page's wide marble diagrams, one per edge, in order (a phone's
    layout of each, `data-phone`, aside)."""
    found = [n for n in all_marble_diagrams(alert) if "data-phone" not in n.attrs]
    assert [n.attrs.get("data-edge") for n in found] == edges_of(alert["evidence"]), alert["check"]
    return found


def marble_columns(svg: Node) -> list[Node]:
    columns = svg.having("data-value")
    steps = [int(attr(c, "data-step")) for c in columns]
    assert steps == sorted(steps)
    return columns


WRITTEN_SPECS = {
    "hot": "threshold 0.9",
    "warm": "threshold 0.5",
    "nanny": "threshold 0.9",
    "slow": SLOW_SPEC,
    "patient": PATIENT_SPEC,
    "minute": MINUTE_SPEC,
}
"""Each check the board's store ran (tests/board_store.py), in the docs' words:
the differential's expected values come from what was written, never from
the page under test."""


def engine(samples: Sequence[tuple[int, float]], spec_text: str) -> dict[int, dict[str, str]]:
    """The docs' marble engine (tests/marble.py) over every sample of one
    series, from its first: each data time to its column's rows."""
    values = tuple("NaN" if math.isnan(v) else repr(v) for _, v in samples)
    times = tuple(str(t // 1000) for t, _ in samples)
    assert all(t % 1000 == 0 for t, _ in samples)
    spec = check_spec(spec_text, "store")
    done = run(Marble(spec_text, {"t": times, "value": values}, spec))
    return {
        t: {row: done.rows[row][i] for row in ("value", "count", "phase", "notify")}
        for i, (t, _) in enumerate(samples)
    }


def test_the_marble_rows_are_what_the_check_does(board: Board) -> None:
    """Differential: the rendered value, count, phase and notify rows equal
    the docs' marble engine over the same samples and definition; a decision
    not sent is ✗ where the engine says ● or ○."""
    seen = 0
    for alert in board.alerts:
        e = alert["evidence"]
        marble_diagrams(alert)  # one per edge, in order
        diagrams = all_marble_diagrams(alert)
        # A diagram shows the decisions of the episodes before and after too.
        owed = {
            lsn
            for near in (other["evidence"] for other in board.alerts)
            if (near["check"], near["group_key"]) == (e["check"], e["group_key"])
            and near["blocked_by"] is not None
            for lsn in near["blocked_by"]["decisions"]
        }
        samples = board.written[e["group"]["host"]]
        spec = WRITTEN_SPECS[alert["check"]]
        for diagram in diagrams:
            # The page says the definition it folded: the one the store ran.
            assert check_spec(attr(diagram, "data-check"), "page") == check_spec(spec, "store")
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


def test_each_marble_diagram_holds_its_edge_and_counts_what_it_elides(board: Board) -> None:
    for alert in board.alerts:
        e = alert["evidence"]
        samples = board.written[e["group"]["host"]]
        times = [t for t, _ in samples]
        marble_diagrams(alert)  # one per edge, in order
        for diagram in all_marble_diagrams(alert):
            edge = diagram.attrs["data-edge"]
            columns = marble_columns(diagram)
            lsns = {c.attrs.get("data-lsn") for c in columns}
            fact = e["opened"] if edge == "open" else e["closed"]
            assert fact is not None, edge
            assert str(fact["lsn"]) in lsns, (edge, lsns)
            shown_t = [int(c.attrs["data-t"]) for c in columns]
            # Between two neighbours shown: nothing, or one `…` marble counting it.
            elided = [int(attr(n, "data-elided")) for n in diagram.having("data-elided")]
            gaps = [sum(1 for t in times if a < t < b) for a, b in itertools.pairwise(shown_t)]
            assert sorted(g for g in gaps if g) == sorted(elided), (gaps, elided)
            # The window starts where the wait began (the last OK sample) or at the
            # series' first sample.
            first = engine(samples, diagram.attrs["data-check"])[shown_t[0]]
            if edge == "open":
                assert first["phase"] == "OK" or shown_t[0] == times[0], first


def test_each_marble_has_a_tooltip_and_each_decision_a_link(board: Board) -> None:
    for alert in board.alerts:
        marble_diagrams(alert)  # one per edge, in order
        for diagram in all_marble_diagrams(alert):
            text = " ".join(t.text() for t in diagram.tagged("text"))
            spec = diagram.attrs["data-check"]
            assert spec in text.replace(" · ", ", "), (spec, text)
            for row in ("count", "phase", "notify"):
                assert row in text, row
            steps = sorted({int(n.attrs["data-step"]) for n in diagram.having("data-step")})
            assert steps == list(range(len(steps)))
            for column in marble_columns(diagram):
                titles = [n for n in column.walk() if n.tag == "title"]
                title = titles[0] if titles else None
                assert title is not None, "no tooltip"
                tip = "".join(c for c in title.children if isinstance(c, str))
                assert ISO.search(tip), tip
                assert "data" in tip, tip
                if column.attrs["data-notify"] != ".":
                    assert f"LSN {column.attrs['data-lsn']}" in tip, tip
                    assert column.tagged("a") or column.inside(lambda n: n.tag == "a")
            ident = attr(diagram, "id")
            buttons = [
                b
                for b in tree(alert["html"]).having("data-replay")
                if b.attrs.get("aria-controls") == ident
            ]
            assert len(buttons) == 1, ident
            assert buttons[0].tag == "button", ident
            assert "replay" in buttons[0].text()


# Everywhere.


def test_no_page_has_a_sentence_or_a_placeholder(board: Board) -> None:
    for html in board.pages():
        assert PLACEHOLDER not in html
        assert "PENDING:" not in html
        assert sentences(tree(html)) == [], sentences(tree(html))[:5]


def test_the_empty_shard_says_so_without_sentences() -> None:
    from gregoreo.query.application.fragments import page_model, status_page
    from gregoreo.query.domain.shard_view import ShardView

    page = tree(status_page(page_model(ShardView()), _READER, ""))
    assert sentences(page) == []
    assert page.by_id("problems").having("data-problem") == []
    assert page.by_id("open-alerts").having("data-sent") == []
    assert page.having("data-empty"), "an empty state is marked as one"


def test_every_time_carries_its_clock(board: Board) -> None:
    for html in board.pages():
        page = tree(html)
        for time in page.tagged("time"):
            clock = attr(time, "data-clock")
            assert clock in ("data", "wall"), clock
            value, word = time_parts(time)
            assert word == clock, time.text()
            # A moment says its zone (UTC, as served: tests/test_time_zones.py).
            assert re.fullmatch(r"\d\d:\d\d:\d\d UTC", value) or AGE.match(value), value
            title = attr(time, "title")
            assert ISO.search(title), title
            assert clock in title, title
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


def test_no_full_hash_is_on_screen(board: Board) -> None:
    for html in board.pages():
        for run_ in runs(tree(html)):
            assert not HASH.search(run_), run_


def test_svg_text_uses_the_pages_font(board: Board) -> None:
    for html in board.pages():
        for node in tree(html).walk():
            if node.inside(lambda n: n.tag == "svg") or node.tag == "svg":
                assert node.attrs.get("font-family", "inherit") == "inherit", node.attrs


def sprite_symbols() -> set[str]:
    path = DIRECTORY / "icons.svg"
    assert path.is_file(), "no vendored sprite static/icons.svg"
    sprite = path.read_text()
    return set(re.findall(r'<symbol\b[^>]*\bid="([^"]+)"', sprite))


def test_every_icon_is_a_symbol_of_the_sprite_and_has_words_beside_it(board: Board) -> None:
    symbols = sprite_symbols()
    assert symbols
    prefix = re.compile(r"^/static/icons\.svg(?:\?v=[^#]*)?#([\w-]+)$")
    used = 0
    for html in board.pages():
        page = tree(html)
        for target in use_targets(page):
            found = prefix.match(target.replace("&amp;", "&"))
            assert found, target
            assert found[1] in symbols, target
            used += 1
        for icon in icons(page):
            assert icon.attrs.get("aria-hidden") == "true", icon.attrs
            holder = icon.parent
            assert holder is not None
            words = holder.text().strip()
            assert words or holder.attrs.get("title"), f"an icon alone in <{holder.tag}>"
    assert used


def test_states_problems_deliveries_clocks_and_facts_carry_icons(board: Board) -> None:
    page = tree(board.status_html)
    holders = (
        page.having("data-problem")
        + badges(page)
        + page.having("data-sent")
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


def test_every_static_file_is_ours_copied_or_vendored_and_pinned_in_the_adr() -> None:
    """A file under static/ is the project's own (the stylesheet and the three
    scripts), a copy of the logo, or vendored: each vendored one is in ADR
    0045's table with its sha256 and licence, and the sha256 is the file's."""
    own = {"shard.css", "shard.js", "chart.js", "zone.js"}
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
        assert v.sha256 in row, row
        assert v.license.split()[0] in row, row
        assert v.version in row, row


def test_the_sprite_is_lucides_and_has_a_versioned_url() -> None:
    lucide = one([v for v in VENDORED if v.name == "icons.svg"], "vendored sprites")
    from gregoreo.query.application.page_parts import ICONS

    assert lucide.license.split()[0] == "ISC"
    assert ICONS.startswith("/static/icons.svg?v=")
    assert getattr(ASSETS, "chart", "").startswith("/static/chart.js?v=")


def test_the_csp_still_allows_only_this_servers_scripts(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        csp = dict(answered(live, "GET", "/").headers)["Content-Security-Policy"]
    assert "script-src 'self';" in csp
    assert "unsafe-" not in csp
    for name in ("chart.js", "zone.js"):
        assert (DIRECTORY / name).is_file(), f"no static/{name}"
        code = "\n".join(
            line
            for line in (DIRECTORY / name).read_text().splitlines()
            if not line.lstrip().startswith("//")
        )
        for forbidden in ("eval", "innerHTML", "Function(", "fetch(", "XMLHttpRequest"):
            assert forbidden not in code, forbidden


def test_motion_is_off_under_reduced_motion_and_never_loops() -> None:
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


def test_nothing_animates_on_first_load(board: Board) -> None:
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


def test_swaps_use_view_transitions(board: Board) -> None:
    meta = re.search(r'<meta name="htmx-config" content=\'([^\']*)\'>', board.status_html)
    assert meta is not None
    settings = json.loads(meta[1])
    assert settings["allowEval"] is False
    assert settings.get("globalViewTransitions") is True


# Phones.


def test_a_phone_gets_a_chart_laid_out_for_its_width(board: Board) -> None:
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


def wide_marble(node: Node) -> bool:
    """A wide marble diagram: `svg.marbles` in a `figure.marble.wide`."""
    return (
        node.tag == "svg"
        and "marbles" in node.classes()
        and node.parent is not None
        and {"marble", "wide"} <= set(node.parent.classes())
    )


def test_nothing_is_fixed_wider_than_a_phone(board: Board) -> None:
    """No fixed width past a phone's, but a wide marble diagram's: its `width`
    draws its FONT at the page's 13 px (552 px at twelve columns). It is
    never wider than its box (`max-width: 100%`), and a phone never shows
    it: a phone shows `.narrow`, the `data-phone` layout, only."""
    for html in board.pages():
        for node in tree(html).walk():
            if node.inside(lambda n: n.tag == "svg"):
                continue
            if wide_marble(node):
                assert "data-phone" not in node.attrs, node.attrs
                continue
            if node.tag == "svg" and "data-phone" in node.attrs:
                assert "narrow" in node.up().classes(), node.up().classes()
            width = node.attrs.get("width")
            if width is not None and not width.endswith("%"):
                assert float(width) <= PHONE, (node.tag, width)
    for head, body in css_blocks(CSS.read_text()):
        floors = [int(n) for h in head[:-1] for n in re.findall(r"min-width\s*:\s*(\d+)px", h)]
        if floors:
            # A wide screen's own layout: its fixed tracks (px, and em at
            # the page's 13 px) fit the narrowest screen it applies to.
            for columns in re.findall(r"grid-template-columns\s*:\s*([^;]+)", body):
                fixed = sum(float(n) for n in re.findall(r"([\d.]+)px", columns))
                fixed += PAGE_TEXT * sum(float(n) for n in re.findall(r"([\d.]+)em", columns))
                assert fixed <= max(floors), (head, columns, fixed)
            continue
        for prop, px in re.findall(r"(?<![-\w])((?:min-)?width|flex-basis)\s*:\s*(\d+)px", body):
            assert int(px) <= PHONE, (head, prop, px)
        for columns in re.findall(r"grid-template-columns\s*:\s*([^;]+)", body):
            # `min(100%, Npx)` is never wider than its box, whatever N.
            bare = re.sub(r"min\(\s*100%\s*,[^()]*\)", "", columns)
            assert sum(int(n) for n in re.findall(r"(\d+)px", bare)) <= PHONE, (head, bare)
    rules = [(head, body) for head, body in css_blocks(CSS.read_text())]
    phone = [
        (head[-1], body) for head, body in rules if not any("min-width" in h for h in head[:-1])
    ]
    wide = [(head[-1], body) for head, body in rules if any("min-width" in h for h in head[:-1])]
    hidden = r"display\s*:\s*none"
    assert any(sel == ".wide" and re.search(hidden, body) for sel, body in phone), (
        "a phone shows .wide"
    )
    assert any(sel == ".narrow" and re.search(hidden, body) for sel, body in wide), (
        ".narrow on wide"
    )
    capped = [body for sel, body in phone if sel == ".marble.wide svg.marbles"]
    assert any(re.search(r"(?<![-\w])max-width\s*:\s*100%", body) for body in capped), capped


# Live updates: the row, the banner and the counts move together.


FAILED = DeliveryFailedEntry(3, DeliveryFailed("cpu", "v1", WEB, 2, DOWN, 30))
RESTORED = DeliveryRestoredEntry(4, DeliveryRestored(40))


def board_numbers(html: str) -> dict[str, Any]:
    """What the page says of cpu: its row's state and its count of alerts sent, the open
    alert's state and ✓/✗, and each banner's count."""
    page = tree(html)
    row = one(page.having("data-check", "cpu"), "rows of cpu")
    alerts = page.by_id("open-alerts").having("data-sent")
    banners = {
        b.attrs["data-problem"]: b.attrs.get("data-owed", b.attrs.get("data-quarantined"))
        for b in page.having("data-problem")
    }
    sent = re.search(r"(\d+) of (\d+) sent", row.text())
    return {
        "check": row.attrs["data-state"],
        "sent": sent[0] if sent else None,
        "alerts": [(a.attrs["data-state"], a.attrs["data-sent"]) for a in alerts],
        "banners": banners,
    }


@pytest.mark.parametrize(
    ("entries", "expected"),
    [
        pytest.param(
            (config(1, "cpu@v1"), firing(2), FAILED),
            {
                "check": "firing",
                "sent": "0 of 1 sent",
                "alerts": [("firing", "no")],
                "banners": {"delivery_failed": "1"},
            },
            id="a-failing-delivery",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), FAILED, RESTORED),
            {
                "check": "firing",
                "sent": "0 of 1 sent",
                "alerts": [("firing", "no")],
                "banners": {},
            },
            id="restored",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=3)),
            {
                "check": "quarantined",
                "sent": "0 of 1 sent",
                "alerts": [("firing", "no")],
                "banners": {"check_quarantined": "1"},
            },
            id="quarantined",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2)),
            {
                "check": "firing",
                "sent": "0 of 1 sent",
                "alerts": [("firing", "no")],
                "banners": {},
            },
            id="decided",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), delivered(3, delivery(2))),
            {
                "check": "firing",
                "sent": "1 of 1 sent",
                "alerts": [("firing", "yes")],
                "banners": {},
            },
            id="delivered",
        ),
    ],
)
def test_a_delta_moves_the_row_the_banner_and_the_counts_together(
    entries: tuple[AuditEntry, ...], expected: dict[str, Any]
) -> None:
    before = page_of(folded(*entries[:-1])[0])
    view, rows = folded(*entries)
    patched = apply_swaps(before, delta_fragments(view, rows))
    assert shown(patched) == shown(page_of(view))
    assert board_numbers(patched) == expected


def test_a_run_of_failed_and_restored_is_collapsed_with_every_fact_reachable() -> None:
    pairs = 10
    entries: list[AuditEntry] = [config(1, "cpu@v1"), firing(2)]
    lsn = 3
    for _ in range(pairs):
        entries.append(DeliveryFailedEntry(lsn, DeliveryFailed("cpu", "v1", WEB, 2, DOWN, lsn)))
        entries.append(DeliveryRestoredEntry(lsn + 1, DeliveryRestored(lsn + 1)))
        lsn += 2
    view, _ = folded(*entries)
    page = tree(page_of(view))
    section = page.by_id("timeline")
    ids = [li.attrs["id"] for li in section.tagged("li") if li.attrs.get("id", "").startswith("f-")]
    assert ids == [f"f-{n}-0" for n in range(lsn - 1, 2, -1)]  # every fact, newest first, once
    collapsed = [
        d
        for d in section.tagged("details")
        if len([li for li in d.tagged("li") if li.attrs.get("id", "").startswith("f-")])
        == 2 * pairs
    ]
    assert len(collapsed) == 1
    summary = one(collapsed[0].tagged("summary"), "summaries")
    text = summary.text()
    assert f"×{pairs}" in text, text
    assert "failed" in text, text
    assert "restored" in text, text


# Links land on what they name.


def resolve(board: Board, here: str, href: str) -> tuple[Node, Node | None]:
    """Where a link lands: the page it names (`here` for `#…` alone), and the
    element its fragment names there (None when there is none). A path the
    board doesn't serve fails: a link to a page nobody can open."""
    href = href.replace("&amp;", "&")
    path, _, fragment = href.partition("#")
    path = path or here
    assert path in board.by_path, f"{href} names a page the board does not serve"
    page = tree(board.by_path[path])
    found = page.having("id", fragment) if fragment else []
    assert len(found) <= 1, (href, len(found))
    return page, found[0] if found else None


def lands_on_fact(board: Board, here: str, href: str, lsn: int) -> None:
    """The link names an element on its page that is the fact of LSN `lsn`:
    its title starts with `LSN <lsn>` (fact_text.py's `title`)."""
    _, target = resolve(board, here, href)
    assert target is not None, f"{href} (from {here}) names no element there"
    title_ = target.attrs.get("title", "")
    assert re.match(rf"LSN {lsn}\b", title_), (href, title_)


def test_every_decision_a_diagram_links_lands_on_its_fact(board: Board) -> None:
    """A marble of a neighbouring episode's decision links to that episode's
    page, where its fact is; the episode's own to this page. 69 of 174 links
    pointed to `#d-LSN` on a page that has no such row."""
    links = 0
    for alert in board.alerts:
        e = alert["evidence"]
        here = alert_href(alert["check"], e["group_key"], e["opened"]["lsn"])
        for diagram in all_marble_diagrams(alert):
            for column in diagram.having("data-lsn"):
                lsn = int(column.attrs["data-lsn"])
                anchors = [n for n in column.walk() if n.tag == "a"] + [
                    n for n in column.ancestors() if n.tag == "a"
                ]
                for a in anchors:
                    lands_on_fact(board, here, a.attrs["href"], lsn)
                    links += 1
    assert links >= 40, links


def test_each_banners_lsn_link_lands_on_the_fact_that_opened_it(board: Board) -> None:
    """The quarantine banner's `LSN N` linked to the check page's top, not to
    the quarantine; each banner's link lands on its fact."""
    page = tree(board.status_html)
    for banner, problem in zip(page.having("data-problem"), board.shard["problems"], strict=True):
        lsn = problem["since"]["lsn"]
        [link] = [a for a in banner.tagged("a") if f"LSN {lsn}" in a.text()]
        lands_on_fact(board, "/", link.attrs["href"], lsn)


# The banners' counts: every row counted, none clamped.


def test_a_failing_delivery_with_no_alert_open_still_counts_what_it_owes() -> None:
    """A resolving decision whose delivery failed: the problem is open, its
    alert is closed, and no open alert waits behind it. What is owed is that
    decision: "1 notification owed" (the banner said 0, while ingest held
    it owed)."""
    view, _ = folded(
        config(1, "cpu@v1"),
        firing(2),
        delivered(3, delivery(2)),
        resolved(4),
        DeliveryFailedEntry(5, DeliveryFailed("cpu", "v1", WEB, 4, DOWN, 40)),
    )
    page = tree(page_of(view))
    banner = one(page.having("data-problem", "delivery_failed"), "delivery banners")
    assert page.by_id("open-alerts").having("data-sent") == []
    assert attr(banner, "data-owed") == "1"
    assert re.search(r"\b1 notification owed\b", banner.text()), banner.text()


# Clocks.


CLOCK_SYMBOLS = {"data": "activity", "wall": "clock"}
"""Each clock's icon: the samples' own (a trace) and the writer's (a clock
face). A swapped pair would label every data time with the wall clock's
face: the words say it right and the icon says it wrong."""


def test_each_times_icon_is_its_clocks(board: Board) -> None:
    seen = set()
    for html in board.pages():
        for time in tree(html).tagged("time"):
            clock = time.attrs["data-clock"]
            targets = use_targets(time)
            assert len(targets) == 1, (time.text(), targets)
            assert targets[0].endswith(f"#{CLOCK_SYMBOLS[clock]}"), (clock, targets)
            seen.add(clock)
    assert seen == {"data", "wall"}


# The open alerts: one mark for "told", not two.


def test_a_row_says_sent_or_not_sent_with_one_mark(board: Board) -> None:
    """`sent ✓` beside a check icon read as "✓ ✓": the glyph or the icon, once."""
    for row in tree(board.status_html).by_id("open-alerts").having("data-sent"):
        told = row.attrs["data-sent"] == "yes"
        glyph, symbol = ("✓", "#check") if told else ("✗", "#x")
        marks = row.text().count(glyph) + sum(t.endswith(symbol) for t in use_targets(row))
        assert marks == 1, (row.text(), use_targets(row))


# The marble diagram: the cap, the elision, the words of each debounce.


def wide_diagram(board: Board, check: str, host: str, edge: str) -> tuple[Board.Alert, Node]:
    alert = board.alert(check, host)
    [diagram] = [d for d in marble_diagrams(alert) if d.attrs["data-edge"] == edge]
    return alert, diagram


def test_a_long_wait_is_cut_to_twelve_columns_its_counts_rising_to_the_edge(board: Board) -> None:
    """`patient` (debounce 10) on host e: the wait from its last OK sample to
    its opening is 12 samples and a NaN, then two after: 14 columns, cut to
    12 with one marble counting the rest. The counts shown rise to the edge,
    and the edge's column is FIRE, its decision's LSN the opening's."""
    alert, diagram = wide_diagram(board, "patient", "e", "open")
    columns = marble_columns(diagram)
    assert len(columns) == 12, len(columns)
    [elided] = diagram.having("data-elided")
    times = [t for t, _ in board.written["e"]]
    first, last = int(columns[0].attrs["data-t"]), int(columns[-1].attrs["data-t"])
    window = [t for t in times if first <= t <= last]
    assert int(elided.attrs["data-elided"]) == len(window) - len(columns) == 2
    counts = [int(c.attrs["data-count"]) for c in columns if c.attrs["data-count"] != "."]
    assert counts == sorted(set(counts)), counts
    assert counts[-1] == 9, counts
    [edge] = [
        c for c in columns if c.attrs.get("data-lsn") == str(alert["evidence"]["opened"]["lsn"])
    ]
    assert (edge.attrs["data-phase"], edge.attrs["data-notify"]) == ("FIRE", "✗")
    assert columns[0].attrs["data-phase"] == "OK"


def test_a_nan_inside_the_elided_middle_is_counted_with_it(board: Board) -> None:
    """The NaN of host e is a sample the series holds (and no sample to the
    check): skipped, it is one of the elided marble's count; shown, it is a
    column of its own whose value is NaN."""
    _, diagram = wide_diagram(board, "patient", "e", "open")
    nan_at = next(t for t, v in board.written["e"] if math.isnan(v))
    shown_t = [int(c.attrs["data-t"]) for c in marble_columns(diagram)]
    assert nan_at not in shown_t, "the fixture's NaN is meant to fall in the elided middle"
    before = max(t for t in shown_t if t < nan_at)
    after = min(t for t in shown_t if t > nan_at)
    skipped = [t for t, _ in board.written["e"] if before < t < after]
    [elided] = diagram.having("data-elided")
    assert int(elided.attrs["data-elided"]) == len(skipped)
    assert nan_at in skipped


def test_a_duration_debounce_reads_in_ms_and_starts_where_its_wait_began(board: Board) -> None:
    """`minute` (debounce 60000ms, samples 15 s apart): its words are the check
    file's, and its opening's diagram starts at the last sample at or below
    the threshold, as a samples debounce's does. The chart answer reaches
    back only the debounce's span, which starts one sample into the wait."""
    _, diagram = wide_diagram(board, "minute", "e", "open")
    assert diagram.attrs["data-check"] == MINUTE_SPEC
    text = " ".join(t.text() for t in diagram.tagged("text")).replace(" · ", ", ")
    assert MINUTE_SPEC in text, text
    columns = marble_columns(diagram)
    assert columns[0].attrs["data-phase"] == "OK", columns[0].attrs
    assert float(columns[0].attrs["data-value"]) == board.written["e"][0][1]


def stream_lines(diagram: Node) -> list[tuple[float, float]]:
    """The input stream's line, as (x1, x2) of each piece: one piece per run of
    samples no further apart than the check's max_gap."""
    return sorted(
        (float(n.attrs["x1"]), float(n.attrs["x2"]))
        for n in diagram.tagged("line")
        if "stream" in n.classes()
    )


def column_x(column: Node) -> float:
    """A column's x: its value marble's centre (the stream's circle)."""
    [cx] = {float(c.attrs["cx"]) for c in column.tagged("circle")}
    return cx


def test_a_gap_past_max_gap_breaks_the_input_line(board: Board) -> None:
    """`patient`'s resolving on host e: its last sample comes 75 s after the one
    before (max_gap 30 s). The stream is two lines, the break between those
    two columns; every other diagram's stream is one line."""
    for alert in board.alerts:
        e = alert["evidence"]
        for diagram in all_marble_diagrams(alert):
            columns = marble_columns(diagram)
            spec = check_spec(WRITTEN_SPECS[alert["check"]], "store")
            ts = [int(c.attrs["data-t"]) for c in columns]
            gaps = [
                i
                for i, (a, b) in enumerate(itertools.pairwise(ts))
                if spec.max_gap is not None
                and b - a > spec.max_gap
                # an elided stretch between them is not one gap
                and not any(a < t < b for t, _ in board.written[e["group"]["host"]])
            ]
            pieces = stream_lines(diagram)
            assert len(pieces) == len(gaps) + 1, (alert["check"], ts, pieces)
            # Piece k ends and piece k + 1 starts between the columns of gap k.
            for (_, end), (start, _), i in zip(pieces[:-1], pieces[1:], gaps, strict=True):
                left, right = column_x(columns[i]), column_x(columns[i + 1])
                assert left <= end < start <= right, (left, end, start, right)
    _, broken = wide_diagram(board, "patient", "e", "resolve")
    assert len(stream_lines(broken)) == 2


def test_a_gap_right_after_the_first_column_breaks_the_input_line_there(board: Board) -> None:
    """`patient`'s resolving on host e, the last sample above moved 75 s back:
    the first gap a diagram can have, between its first two columns."""
    from gregoreo.query.application.marbles import decisions_of, diagrams

    alert = board.alert("patient", "e")
    known = decisions_of(board.checks["patient"][0], alert["evidence"]["group_key"])
    # The last above, the four below that resolve it; not the one after the gap.
    (t, above), *below = alert["chart"]["points"][-6:-1]
    found = tree(diagrams(alert["evidence"], [(t - 75_000, above), *below], known, unsent=()))
    [resolve] = [
        d
        for d in found.tagged("svg")
        if d.attrs.get("data-edge") == "resolve" and "data-phone" not in d.attrs
    ]
    first, second, *_ = map(column_x, marble_columns(resolve))
    (_, end), (start, _) = stream_lines(resolve)
    assert first <= end < start <= second


def test_a_gap_of_exactly_max_gap_keeps_the_input_line_whole(board: Board) -> None:
    """The machine forgets its window only past max_gap (`>`, facts/domain/checks/
    check.py): with max_gap exactly host e's 75 s gap, `patient`'s
    resolving stream is one line."""
    from gregoreo.query.application.marbles import decisions_of, diagrams

    alert = board.alert("patient", "e")
    e = alert["evidence"]
    ts = [t for t, _ in board.written["e"]]
    gap = ts[-1] - ts[-2]
    identity = e["opened"]["identity"]
    entry = e["definitions"][identity]
    exact = entry.copy()
    definition = interpreted(entry["definition"])
    assert definition is not None
    exact["definition"] = definition | {"max_gap": gap}
    evidence: EvidenceAnswer = e.copy()
    evidence["definitions"] = {**e["definitions"], identity: exact}
    known = decisions_of(board.checks["patient"][0], e["group_key"])
    found = tree(diagrams(evidence, alert["chart"]["points"], known, unsent=()))
    [resolve] = [
        d
        for d in found.tagged("svg")
        if d.attrs.get("data-edge") == "resolve" and "data-phone" not in d.attrs
    ]
    assert len(stream_lines(resolve)) == 1, stream_lines(resolve)


def test_a_phone_gets_each_diagram_at_five_columns_its_text_11px(board: Board) -> None:
    """Twelve columns at 18 units drawn into a phone's 343 px is 8 px text: a
    phone gets its own layout of each diagram (`data-phone`), of at most 5
    value columns, its text 11 px or more at 343 px."""
    for alert in board.alerts:
        wide = marble_diagrams(alert)
        phone = [d for d in all_marble_diagrams(alert) if "data-phone" in d.attrs]
        assert [d.attrs["data-edge"] for d in phone] == [d.attrs["data-edge"] for d in wide]
        for diagram in phone:
            assert 0 < len(marble_columns(diagram)) <= 5
            scale = PHONE_CONTENT / view_box(diagram)[2]
            assert min(font_sizes(diagram)) * scale >= MIN_TEXT, font_sizes(diagram)


PAGE_TEXT = 13
"""The page's own text, CSS px (shard.css): what a wide diagram's text is drawn at."""
SLOT = 52
"""A marble column's width in the diagram's own units (marbles.py)."""
EM = 0.6
"""A character of the page's monospace, in em: the operator text's room."""


def test_a_wide_marble_diagram_is_drawn_at_the_page_type_size(board: Board) -> None:
    """A wide diagram stretched to its container drew its 18-unit text at 26 to
    30 px beside the page's 13, its line mostly empty after four columns.
    Its viewBox is as wide as its columns (or its operator's text), and
    its `width` draws its FONT at the page's size; the phone's layout keeps
    its own floor (`test_a_phone_gets_each_diagram_at_five_columns_its_text_11px`)."""
    for alert in board.alerts:
        for diagram in marble_diagrams(alert):
            font = float(diagram.attrs["font-size"])
            width = view_box(diagram)[2]
            drawn = font * float(diagram.attrs["width"]) / width
            assert abs(drawn - PAGE_TEXT) <= 1, (alert["check"], drawn)
            [operator] = [r for r in diagram.tagged("rect") if "operator" in r.classes()]
            assert operator.parent is not None
            said = operator.parent.tagged("text")
            [spec] = [t for t in said if t.text() == " · ".join(_check_spec_words(diagram))]
            room = float(spec.attrs["x"]) + len(spec.text()) * font * EM + 8
            last_cx = max(float(c.attrs["cx"]) for c in diagram.tagged("circle"))
            bound = max(last_cx + SLOT / 2 + 8, room) + 0.5
            right = float(operator.attrs["x"]) + float(operator.attrs["width"])
            line_end = max(x2 for _, x2 in stream_lines(diagram))
            assert right <= bound, (alert["check"], right, line_end, bound)
            assert line_end <= bound, (alert["check"], right, line_end, bound)


def test_a_short_diagram_with_a_long_spec_is_as_wide_as_its_operator_text(board: Board) -> None:
    """`slow` on host a, given a max_gap too: a few columns, and an operator
    of about fifty characters. The operator's box holds its text (its x
    plus its length at 0.6 em of FONT), and the viewBox holds the box."""
    from gregoreo.query.application.marbles import decisions_of, diagrams

    alert = board.alert("slow", "a", open_=False)
    e = alert["evidence"]
    identity = e["opened"]["identity"]
    entry = e["definitions"][identity]
    longer = entry.copy()
    definition = interpreted(entry["definition"])
    assert definition is not None
    longer["definition"] = definition | {"max_gap": 75_000}
    evidence: EvidenceAnswer = e.copy()
    evidence["definitions"] = {**e["definitions"], identity: longer}
    known = decisions_of(board.checks["slow"][0], e["group_key"])
    found = tree(diagrams(evidence, alert["chart"]["points"], known, unsent=()))
    wide = [
        d for d in found.tagged("svg") if "marbles" in d.classes() and "data-phone" not in d.attrs
    ]
    assert wide
    for diagram in wide:
        font = float(diagram.attrs["font-size"])
        [operator] = [r for r in diagram.tagged("rect") if "operator" in r.classes()]
        [spec] = [t for t in diagram.tagged("text") if "max_gap 75000ms" in t.text()]
        columns = max(float(c.attrs["cx"]) for c in diagram.tagged("circle")) + SLOT / 2 + 8
        text_end = float(spec.attrs["x"]) + len(spec.text()) * font * EM
        assert text_end > columns, (text_end, columns)  # the text, not the columns, decides
        right = float(operator.attrs["x"]) + float(operator.attrs["width"])
        assert right >= text_end, (right, text_end)
        assert view_box(diagram)[2] >= right, (view_box(diagram), right)


def _check_spec_words(diagram: Node) -> list[str]:
    """The operator's text as the diagram's `data-check` lists it."""
    return diagram.attrs["data-check"].split(", ")


def test_a_held_series_read_in_doubt_says_on_its_chart_that_it_may_end_short(board: Board) -> None:
    """A page is a snapshot: a chart built while the series log could not be
    read stays on screen until a reload. Its points come with the cache's
    note, and each layout of the chart shows it."""
    from gregoreo.query.application.alert_page import episode_page

    alert = board.alert("hot", "a", open_=True)
    note = "the series log could not be read on the last poll (EIO); the chart may end short"
    chart = alert["chart"] | {"note": note}
    page = tree(episode_page(alert["evidence"], chart, ASSETS, unsent=(), places={}))
    drawn = charts(page)
    assert len(drawn) == 2
    for svg in drawn:
        assert any(note in t.text() for t in svg.tagged("text")), [
            t.text() for t in svg.tagged("text")
        ]
        assert plotted(series_lines(svg)[0]), "the points are drawn as well"


def test_a_diagram_that_would_contradict_the_opening_is_not_drawn(board: Board) -> None:
    """The fold starts where its state is known without history; when the
    samples it is given can't reach the edge (a chart that holds the opening
    sample only), its edge column would say PEND where the audit says
    FIRING. Such a diagram is not drawn: the section is an empty state."""
    from gregoreo.query.application.alert_page import episode_page

    alert = board.alert("slow", "a", open_=False)
    e = alert["evidence"]
    opening = e["opened"]["inputs"][0]
    chart = alert["chart"] | {"points": [(opening["timestamp"], opening["value"])]}
    page = tree(episode_page(e, chart, ASSETS, unsent=(), places={}))
    assert [n for n in page.tagged("svg") if "marbles" in n.classes()] == []
    assert page.by_id("marbles").having("data-empty")


# Motion: none on load, none for the reader, banners in and out.


def test_the_page_itself_never_cross_fades() -> None:
    """htmx's view transitions cross-fade the whole page (the root) unless told
    not to: on every delta, and on the first load. Only keyed rows move."""
    rules = css_blocks(CSS.read_text())
    for pseudo in ("::view-transition-old(root)", "::view-transition-new(root)"):
        pinned = [
            (head, body)
            for head, body in rules
            if pseudo in head[-1].replace(" ", "")
            and not any("prefers-reduced-motion" in h for h in head[:-1])
            and re.search(r"animation(?:-name)?\s*:\s*none", body)
        ]
        assert pinned, f"no rule sets {pseudo} to animation: none"


def test_a_reader_event_swaps_without_a_view_transition(board: Board) -> None:
    """The reader's state comes every few seconds while catching up: swapped by
    an element of its own whose swap says `transition:false`, never by the
    one that swaps the board's deltas with a transition."""
    page = tree(board.status_html)
    swappers = page.having("sse-swap")
    by_event = {
        event.strip(): node for node in swappers for event in node.attrs["sse-swap"].split(",")
    }
    assert set(by_event) == {"delta", "reset", "overdue", "reader"}, set(by_event)
    assert "transition:false" in by_event["reader"].attrs.get("hx-swap", "")
    assert by_event["reader"].attrs["sse-swap"].strip() == "reader"
    for event in ("delta", "reset", "overdue"):
        assert "transition:false" not in by_event[event].attrs.get("hx-swap", "")


def test_a_new_banner_slides_in_and_a_closed_one_collapses_out() -> None:
    """A banner arriving and a banner leaving each have an animation, on a hook
    a fresh page doesn't hold: an inserted element (`htmx-added`, a view
    transition's new image, `@starting-style`), and a leaving one
    (`htmx-swapping`, a view transition's old image)."""
    arriving = ("htmx-added", "::view-transition-new", "@starting-style")
    leaving = ("htmx-swapping", "::view-transition-old")
    found = {"in": False, "out": False}
    for head, body in css_blocks(CSS.read_text()):
        if any("prefers-reduced-motion" in h for h in head[:-1]):
            continue
        selector = head[-1]
        if not re.search(r"banner|problem", selector):
            continue
        animates = re.search(r"animation(?:-name)?\s*:\s*(?!none)|transition\s*:", body)
        if not animates:
            continue
        context = " ".join(head)
        found["in"] |= any(hook in context for hook in arriving)
        found["out"] |= any(hook in context for hook in leaving)
    assert found == {"in": True, "out": True}, found


# The status page: an unreadable log is a problem like the others.


def test_an_unreadable_log_is_a_banner_that_the_reader_event_carries() -> None:
    """The reader's trouble was a line in the header. It is a banner
    (`data-problem="log_unreadable"`) with its words and an icon, above the
    checks, and it comes in the reader's own fragment, so the `reader` event
    that reports it shows it."""
    from gregoreo.query.application.fragments import page_model, reader_event, status_page
    from gregoreo.query.domain.shard_view import ShardView

    trouble: Reader = {**_READER, "audit_problem": "crc mismatch at offset 42"}
    page = tree(status_page(page_model(ShardView()), trouble, ""))
    banner = one(page.having("data-problem", "log_unreadable"), "unreadable-log banners")
    assert "crc mismatch at offset 42" in banner.text()
    assert icons(banner)
    order = [n for n in page.walk() if n is banner or n.attrs.get("id") == "checks"]
    assert order[0] is banner, "the banner comes before the checks"
    assert tree(reader_event(trouble)).having("data-problem", "log_unreadable")
    assert sentences(page) == [], sentences(page)
    fine = tree(status_page(page_model(ShardView()), _READER, ""))
    assert fine.having("data-problem", "log_unreadable") == []


# The check page: the threshold, each series' age and flapping, a run's length.


def test_a_check_page_says_its_threshold_metric_and_grouping_under_its_path(board: Board) -> None:
    """The check's summary sits right under the path, the page's heading
    (the h1 is the path's last crumb, the check's name; the summary is
    in it or in `main`'s next element)."""
    for name, (_, html) in board.checks.items():
        page = tree(html)
        path, after = [c for c in main_of(page).children if isinstance(c, Node)][:2]
        assert path.attrs.get("aria-label") == "breadcrumb", path.attrs
        threshold = "0.5" if name == "warm" else "0.9"
        said = f"> {threshold} on temp, per host"
        assert said in path.text() or said in after.text(), (path.text(), after.text())


FLAP_WINDOW = 600_000
"""A series flaps when it opened FLAP_MIN or more episodes within the ten
minutes of data time up to its last opening."""
FLAP_MIN = 3


def test_each_series_row_says_its_age_and_marks_flapping(board: Board) -> None:
    flapped = 0
    for answer, html in board.checks.values():
        for row in tree(html).having("data-group"):
            key = row.attrs["data-group"]
            ages = [t for t in row.tagged("time") if AGE.match(time_parts(t)[0])]
            assert ages, f"no age in the row of {key}: {row.text()}"
            opened = [
                e["opened"]["at"]
                for e in answer["episodes"]
                if e["group_key"] == key and e["opened"]["clock"] == "data"
            ]
            recent = [t for t in opened if t >= max(opened) - FLAP_WINDOW]
            if len(recent) >= FLAP_MIN:
                assert f"×{len(recent)} / 10 min" in row.text(), (key, row.text())
                flapped += 1
            else:
                assert "×" not in row.text(), (key, row.text())
    assert flapped >= 2  # host d of hot and of warm


def test_a_series_age_runs_to_the_newest_sample_the_log_holds(board: Board) -> None:
    """Given `newest` past the check's last edge, each series' age is
    measured to it, not to the check's own last edge."""
    from gregoreo.query.application.pages import check_page

    answer, _ = board.checks["hot"]
    edges = [e["opened"]["at"] for e in answer["episodes"]]
    edges += [
        e["closed"]["at"]
        for e in answer["episodes"]
        if e["closed"] and e["closed"]["at"] is not None
    ]
    newest = max(edges) + 7_200_000
    html = check_page(answer, unsent=(), newest=newest)
    assert html is not None
    page = tree(html)
    rows = page.having("data-group")
    assert rows
    for row in rows:
        key = row.attrs["data-group"]
        mine = [e for e in answer["episodes"] if e["group_key"] == key]
        last = max(
            [e["opened"]["at"] for e in mine]
            + [
                e["closed"]["at"]
                for e in mine
                if e["closed"] and e["closed"]["clock"] == "data" and e["closed"]["at"] is not None
            ]
        )
        [age] = [t for t in row.tagged("time") if AGE.match(time_parts(t)[0])]
        assert age.attrs["datetime"] == f"PT{(newest - last) / 1000:g}S", (key, age.attrs)


def test_three_openings_in_eleven_minutes_are_not_flapping(board: Board) -> None:
    """Flapping is FLAP_MIN openings within ten minutes of data time: three
    spread over eleven are not; the same three within nine are."""
    from gregoreo.query.application.pages import check_page

    answer, _ = board.checks["hot"]
    key = next(e["group_key"] for e in answer["episodes"] if e["group"].get("host") == "d")
    three = [e for e in answer["episodes"] if e["group_key"] == key][:3]
    for minutes, said in ((11, ""), (9, "×3 / 10 min")):
        last = three[0]["opened"]["at"]
        spread: list[Any] = [
            {**e, "opened": {**e["opened"], "at": last - k * minutes * 30_000}}
            for k, e in enumerate(three)
        ]
        html = check_page(answer | {"episodes": spread}, unsent=())
        assert html is not None
        row = one(tree(html).having("data-group", key), "rows of host d")
        assert said in row.text(), (minutes, row.text())
        assert ("×" in row.text()) == bool(said), (minutes, row.text())


def test_a_collapsed_run_says_how_long_each_lasted(board: Board) -> None:
    """Host d's six episodes of hot each lasted one step: `each 15s`."""
    _, html = board.checks["hot"]
    for details in tree(html).by_id("episodes").tagged("details"):
        summary = one(details.tagged("summary"), "summaries")
        if f"×{FLAPS}" in summary.text():
            assert re.search(r"each 15 ?s\b", summary.text()), summary.text()
            return
    raise AssertionError("no run of host d")


# The alert page: the version lane when the version changed in the window only.


def test_no_version_lane_when_no_change_falls_inside_the_window(board: Board) -> None:
    """Two definitions known (an identity before this one, say) but no
    change of the check among the episode's facts: one version held the whole window,
    and the header names it. The lane was drawn whenever two were known."""
    from gregoreo.query.application.alert_page import episode_page

    alert = board.alert("slow", "a", open_=False)
    e = alert["evidence"]
    [(identity, entry)] = e["definitions"].items()
    other = identity.rpartition("@")[0] + "@" + "0" * 16
    two = e | {"definitions": {other: entry, identity: entry}}
    assert not any(row["kind"] == "check_defined" for row in e["facts"])
    page = tree(episode_page(two, alert["chart"], ASSETS, unsent=(), places={}))
    assert [g for g in page.tagged("g") if "band" in g.classes()] == []


def two_versions(tmp_path: Path) -> EvidenceAnswer:
    """An episode of hot whose version changed after its opening: hot at 0.9
    opens it at 1 s, hot at 0.8 takes over with a sample at 2 s."""
    from gregoreo.query.application.evidence import evidence
    from tests.explain_store import WALL, A, Receipts, hot
    from tests.explain_store import shard_config as shard_of
    from tests.stores import open_disk_store
    from tests.test_evidence import explored

    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    assert opened is not None
    with open_disk_store(data, [hot(0.8)], Receipts(), lambda: WALL) as store:
        store.append(A, 2_000, 0.5)
    with explored(data, shard_of(hot(), hot(0.8))) as explorer:
        [episode] = explorer.view.episodes("hot")
        found = evidence(explorer.view, "hot", episode.group_key, opened, explorer.definition)
    assert found is not None
    return found


def test_a_version_change_inside_the_window_draws_the_lane(tmp_path: Path) -> None:
    from gregoreo.query.application.alert_page import episode_page

    found = two_versions(tmp_path)
    chart: ChartAnswer = {
        "series": None,
        "start": 0,
        "end": 400_000,
        "note": None,
        "points": [(1_000, 0.95), (2_000, 0.5)],
        "beyond_retention": False,
    }
    page = tree(episode_page(found, chart, unsent=(), places={}))
    assert [g for g in page.tagged("g") if "band" in g.classes()]


def test_a_version_change_at_the_windows_end_is_outside_it(tmp_path: Path) -> None:
    """The window is [start, end): a change placed exactly at its end falls
    after it, and draws no lane; one unit later, the window holds it. The
    page's window ends at the chart's end, which the test places."""
    from gregoreo.query.application.alert_page import episode_page
    from gregoreo.query.application.strips import placed

    found = two_versions(tmp_path)
    [t] = [
        t
        for t, row in placed(found, places={})
        if row["kind"] == "check_defined" and row["change"] is not None
    ]

    def lane(end: int) -> bool:
        chart: ChartAnswer = {
            "series": None,
            "start": 0,
            "end": end,
            "note": None,
            "points": [(1_000, 0.95), (2_000, 0.5)],
            "beyond_retention": False,
        }
        return any(
            "band" in g.classes()
            for g in tree(episode_page(found, chart, unsent=(), places={})).tagged("g")
        )

    assert not lane(t)
    assert lane(t + 1)


# The page's code: names and signatures the fixes settle.


def test_episode_page_takes_its_neighbours_and_newest_by_keyword_only() -> None:
    """`(evidence, chart, assets)` stays the contract; `decisions` and `newest`
    are named at every call, so a caller can't pass one for the other."""
    import inspect

    from gregoreo.query.application.alert_page import episode_page

    parameters = list(inspect.signature(episode_page).parameters.values())
    assert [p.name for p in parameters[:3]] == ["evidence", "chart", "assets"]
    for p in parameters[3:]:
        assert p.kind is inspect.Parameter.KEYWORD_ONLY, p
    assert {p.name for p in parameters[3:]} >= {"decisions", "newest"}


def test_each_collapsed_run_has_its_own_name() -> None:
    """Two constants named MIN_RUN (3 episodes, 4 timeline rows) read as one."""
    from gregoreo.query.application import pages, timeline_html

    assert pages.EPISODE_RUN == 3
    assert not hasattr(pages, "MIN_RUN")
    assert timeline_html.TIMELINE_RUN == 4
    assert not hasattr(timeline_html, "MIN_RUN")


def test_the_icons_url_is_the_one_query_serves(board: Board) -> None:
    """One source for the sprite's version: the constant the fragments use is
    the URL `query` serves the vendored file under."""
    from gregoreo.query.adapters.http.static_files import url
    from gregoreo.query.application.page_parts import ICONS

    assert url("icons.svg") == ICONS
    for html in board.pages():
        for target in use_targets(tree(html)):
            assert target.replace("&amp;", "&").startswith(f"{ICONS}#"), target


def _main_rule_matches(selector: str, page_class: str) -> bool:
    """A selector that picks a page's `<main class=page_class>`: `main`,
    `main.<class>` or `.<class>`, alone or after ancestors."""
    last = re.split(r"\s+|>", selector.strip())[-1]
    found = re.fullmatch(r"(main)?((?:\.[\w-]+)*)", last)
    if found is None or not (found[1] or found[2]):
        return False
    classes = set(found[2].split(".")) - {""}
    return classes <= {page_class}


def test_the_three_pages_share_one_max_width_at_most_and_row_strips_fill_their_cell(
    board: Board,
) -> None:
    """No page has a max-width of its own: one rule covers all three, or none
    does (the pages are fluid; tests/test_page_layout.py)."""
    pages_ = {"board": board.status_html}
    pages_["check"] = board.checks["hot"][1]
    pages_["alert"] = board.alerts[0]["html"]
    for kind, html in pages_.items():
        assert kind in main_of(tree(html)).classes(), kind
    rules = [
        (head, body)
        for head, body in css_blocks(CSS.read_text())
        if re.search(r"(?<![-\w])max-width\s*:", body)
    ]
    covering = [
        head
        for head, _ in rules
        if all(any(_main_rule_matches(s, kind) for s in head[-1].split(",")) for kind in pages_)
    ]
    assert len(covering) <= 1, covering
    for head, _ in rules:
        if head in covering:
            continue
        for kind in pages_:
            assert not any(_main_rule_matches(s, kind) for s in head[-1].split(",")), head
    for head, body in css_blocks(CSS.read_text()):
        if "strip" in head[-1]:
            assert not re.search(r"(?<![-\w])max-width\s*:\s*\d+px", body), (head, body)


def test_no_rows_rule_reaches_a_row_strip(board: Board) -> None:
    """`.rows .row` (a row's padding and its bottom border) matched the strip's
    own class `row` too: padded and bordered, the strip's 16 px drew its
    picture 3 px tall. The strip's class is not `row`, and no rule whose
    last compound asks for `.row` can pick an `svg` of the strip's classes."""
    found = [
        strip
        for html in (board.status_html, board.checks["hot"][1])
        for row in tree(html).having("data-check") + tree(html).having("data-group")
        for strip in strips(row)
    ]
    assert found
    classes = set().union(*(strip.classes() for strip in found))
    assert "strip" in classes, classes
    assert "row" not in classes, classes
    for head, _ in css_blocks(CSS.read_text()):
        for selector in head[-1].split(","):
            last = re.split(r"\s+|>", selector.strip())[-1]
            compound = re.fullmatch(r"([a-zA-Z][\w-]*|\*)?((?:\.[\w-]+)+)", last)
            if compound is None or "row" not in compound[2].split("."):
                continue
            asked = set(compound[2].split(".")) - {""}
            assert compound[1] not in (None, "*", "svg") or not asked <= classes, selector


def test_a_diagrams_width_in_view_box_units_is_not_called_columns() -> None:
    """In marbles.py "columns" are folded samples; the diagram's width that its
    columns take, in view-box units, is `stream_width` in `_svg`."""
    import ast
    import inspect

    from gregoreo.query.application import marbles

    # `_svg` wherever it is defined: a module function, or a closure.
    [tree_] = [
        node
        for node in ast.walk(ast.parse(inspect.getsource(marbles)))
        if isinstance(node, ast.FunctionDef) and node.name == "_svg"
    ]
    assigned = {
        target.id
        for node in ast.walk(tree_)
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    assert "stream_width" in assigned, assigned
    assert "columns" not in assigned, assigned


# How long an alert was (or is) FIRING: data time, from the recorded facts
# only. It runs from the opening decision's `at` to the closing one's, or,
# while open, to the newest sample the log holds (the chart's `newest`), and
# then says it still runs. Never the wall clock.


def span(root: Node, name: str) -> tuple[Node, int] | None:
    """The `[data-span=name]` under `root` and its length in ms (its one data
    `<time>`'s `datetime`), or None when there is none."""
    found = [n for n in root.having("data-span") if n.attrs["data-span"] == name]
    if not found:
        return None
    [node] = found
    [time] = node.tagged("time")
    assert time.attrs["data-clock"] == "data", time.attrs
    match = re.fullmatch(r"PT(\d+(?:\.\d+)?)S", time.attrs["datetime"])
    assert match, time.attrs
    return node, round(float(match[1]) * 1000)


def firing_of(board: Board, e: Mapping[str, Any]) -> int:
    """The reference FIRING, from the fixture's timestamps: opened to closed,
    or to the newest sample written."""
    closed = e["closed"]
    end: int = board.newest if closed is None else closed["at"]
    opened: int = e["opened"]["at"]
    return end - opened


def data_clocked(e: Mapping[str, Any]) -> bool:
    closed = e["closed"]
    return e["opened"]["clock"] == "data" and (closed is None or closed["clock"] == "data")


def status_card(alert: Mapping[str, Any]) -> Node:
    card: Node = one(tree(alert["html"]).having("data-card", "status"), "status cards")
    return card


def test_the_status_card_says_how_long_the_alert_fired_or_has_fired_so_far(board: Board) -> None:
    """A resolved episode: resolved − opened, no "so far". An open one:
    newest − opened, and its span says it still runs (`data-running`, the
    words "so far")."""
    seen = {True: 0, False: 0}
    for alert in board.alerts:
        e = alert["evidence"]
        if not data_clocked(e):
            continue
        found = span(status_card(alert), "firing")
        assert found is not None, (alert["check"], e["group"])
        node, ms = found
        assert ms == firing_of(board, e), (alert["check"], ms)
        running = e["closed"] is None
        assert ("data-running" in node.attrs) == running, node.attrs
        assert ("so far" in node.text()) == running, node.text()
        seen[running] += 1
    assert all(seen.values()), seen


def test_firing_is_what_the_fixtures_timestamps_say(board: Board) -> None:
    """Values from tests/board_store.py's steps, not from gregoreo: host d's
    outages each fire for one step; `minute` on host e fires from its opening
    to its resolving sample; an open `hot` on host b runs to the newest sample."""

    def firing(check: str, host: str) -> list[int]:
        found = [
            a
            for a in board.alerts
            if a["check"] == check and a["evidence"]["group"]["host"] == host
        ]
        found.sort(key=lambda a: a["evidence"]["opened"]["lsn"])
        spans = [span(status_card(a), "firing") for a in found]
        lengths: list[int] = []
        for spanned in spans:
            assert spanned is not None, (check, host)
            lengths.append(spanned[1])
        return lengths

    assert firing("hot", "d") == [STEP] * FLAPS
    e = board.written["e"]
    first_above = next(i for i, (_, v) in enumerate(e) if v > 0.9)
    opened = e[first_above + 4][0]  # 60 s of data time at 15 s steps
    resolved = next(t for t, v in e if t > opened and v <= 0.9)
    assert firing("minute", "e") == [resolved - opened]
    b = board.written["b"]
    assert firing("hot", "b") == [board.newest - next(t for t, v in b if v > 0.9)]


def test_a_firing_span_says_its_phase_its_length_and_its_clock(board: Board) -> None:
    """`firing 9m 45s data`, `firing 6m 30s data so far`: the phase word, then
    a data `<time>` as every age is (its icon, its length, `data`)."""
    pages = [tree(a["html"]) for a in board.alerts if data_clocked(a["evidence"])]
    pages += [tree(board.status_html)] + [tree(html) for _, html in board.checks.values()]
    seen = 0
    for page in pages:
        for node in [n for n in page.having("data-span") if n.attrs["data-span"] == "firing"]:
            [time] = node.tagged("time")
            value, clock = time_parts(time)
            assert clock == "data", time.text()
            words = " ".join(node.text().split())
            expected = {f"firing {value} data", f"firing {value} data so far"}
            # An alert page's status card says how long a closed one lasted.
            if "data-running" not in node.attrs and node.inside(
                lambda n: n.attrs.get("data-card") == "status"
            ):
                expected = {f"lasted {value} data"}
            assert words in expected, (words, expected)
            assert use_targets(time)[0].endswith("#activity")
            seen += 1
    assert seen > 0


def test_an_open_alert_row_says_how_long_it_has_been_firing(board: Board) -> None:
    page = tree(board.status_html)
    rows = page.by_id("open-alerts").having("data-key")
    assert len(rows) == len(board.shard["open_alerts"]) > 0
    for row, alert in zip(rows, board.shard["open_alerts"], strict=True):
        opened = alert["opened"]
        if opened["clock"] != "data":
            continue
        found = span(row, "firing")
        assert found is not None, alert["check"]
        node, ms = found
        assert ms == board.newest - opened["at"], (alert["check"], ms)
        assert "data-running" in node.attrs
        assert "so far" in node.text()


def test_every_episode_row_of_a_check_page_says_how_long_it_fired(board: Board) -> None:
    """The "lasted" of a closed episode, generalised: an open one's runs to
    the newest sample, and says so."""
    seen = {True: 0, False: 0}
    for name, (answer, html) in board.checks.items():
        rows = {r.attrs["data-episode"]: r for r in tree(html).having("data-episode")}
        for e in answer["episodes"]:
            if not data_clocked(e):
                continue
            found = span(rows[str(e["opened"]["lsn"])], "firing")
            assert found is not None, (name, e["opened"]["lsn"])
            node, ms = found
            assert ms == firing_of(board, e), (name, e["opened"]["lsn"], ms)
            running = e["closed"] is None
            assert ("data-running" in node.attrs) == running
            seen[running] += 1
    assert all(seen.values()), seen


def declared_values(node: Node, prop: str) -> set[str]:
    """Every value the stylesheet's top-level rules that pick `node` give `prop`."""
    rules = [
        (selector.strip(), body)
        for head, body in css_blocks(re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.DOTALL))
        if len(head) == 1
        for selector in head[-1].split(",")
    ]
    return {
        value.strip()
        for selector, body in rules
        if selector_matches(selector, node)
        for value in re.findall(rf"(?<![-\w]){prop}\s*:\s*([^;]+)", body)
    }


def test_a_firing_duration_is_one_line_of_its_own(board: Board) -> None:
    """At 1440 px an open alert's since cell wrapped into four lines: its time,
    "firing", the duration, "so far". The firing span is a line of its own
    (`display: block`) that never wraps (`white-space: nowrap`), as is each
    `<time>`: the cell is two lines at most, the time and the duration. Read
    from the markup and the parsed stylesheet; no rule picking them says
    otherwise."""
    pages = [board.status_html, *(a["html"] for a in board.alerts)]
    pages += [html for _, html in board.checks.values()]
    spans = times = 0
    for html in pages:
        page = tree(html)
        for node in page.having("data-span"):
            if node.attrs["data-span"] != "firing":
                continue
            spans += 1
            assert declared_values(node, "display") == {"block"}, (node.parent, node.attrs)
            assert declared_values(node, "white-space") == {"nowrap"}, node.attrs
            for time in node.tagged("time"):
                times += 1
                assert declared_values(time, "white-space") == {"nowrap"}, time.attrs
    assert spans
    assert times


def _resolved(node: Node, prop: str) -> str | None:
    """`prop` as the cascade gives it to `node`, for an inherited property
    (fill, stroke, color): the nearest of `node` and its ancestors that sets
    it, a stylesheet rule before a presentation attribute (CSS wins over SVG
    attributes); None when nothing sets it (the initial value: fill black,
    stroke none). Rules with `>`, `+`, `~` or a pseudo-class are not read."""
    for at in (node, *node.ancestors()):
        if at.tag in ("#root", None):
            break
        declared = declared_values(at, prop)
        if declared:
            assert len(declared) == 1, (at.tag, at.attrs, prop, declared)
            return declared.pop()
        if prop in at.attrs:
            return at.attrs[prop]
    return None


def _token_values() -> dict[str, str]:
    """The page's colour tokens (`:root`'s custom properties): name to value."""
    css = re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.DOTALL)
    root = next(body for head, body in css_blocks(css) if head == [":root"])
    return dict(re.findall(r"(--[\w-]+)\s*:\s*([^;]+);", root))


def test_every_event_mark_is_stroked_in_a_page_colour_not_filled_black(board: Board) -> None:
    """The sprite's symbols are bare paths: drawn as the page's icons are
    (`svg.i`: no fill, a stroke in currentColor) or not at all. In the
    event strip they inherited nothing, so each mark was a black shape on the
    dark ground ("decision: OK" a filled black disc). Each mark's `<use>`
    resolves to `fill: none`, `stroke: currentColor`, and a `color` that is
    one of the page's colour tokens (as `var(--x)` or its value), never
    black."""
    tokens = _token_values()
    allowed = set(tokens.values()) | {f"var({name})" for name in tokens}
    marks = 0
    for alert in board.alerts:
        for g in tree(alert["html"]).tagged("g"):
            if "mark" not in g.classes() or "change" in g.classes():
                continue
            for use in g.tagged("use"):
                marks += 1
                where = (alert["check"], use.attrs.get("href"))
                assert _resolved(use, "fill") == "none", where
                assert _resolved(use, "stroke") == "currentColor", where
                colour = _resolved(use, "color")
                assert colour in allowed, (where, colour)
                assert colour not in ("black", "#000", "#000000"), where
    assert marks


CROSS_GLYPHS = "✗✕✖×"
CROSS_ICONS = ("#x", "#circle-x", "#square-x", "#x-circle")


def test_each_not_sent_says_its_cross_once(board: Board) -> None:
    """The alert page's "who knows" card read "✕ not sent ✗": the x icon and
    the ✗ glyph, two crosses for one fact. Every element whose own words say
    "not sent" (the who-knows card, a check page's episode row, an open
    alert's row) holds exactly one cross: a glyph or an icon, not both."""
    seen = {"alert": 0, "check": 0, "status": 0}
    pages = [("status", board.status_html)]
    pages += [("check", html) for _, html in board.checks.values()]
    pages += [("alert", a["html"]) for a in board.alerts]
    for kind, html in pages:
        for node in tree(html).walk():
            own = " ".join(c for c in node.children if isinstance(c, str))
            if "not sent" not in own:
                continue
            glyphs = sum(node.text().count(c) for c in CROSS_GLYPHS)
            icons_ = sum(1 for t in use_targets(node) if t.endswith(CROSS_ICONS))
            assert glyphs + icons_ == 1, (kind, node.attrs, node.text(), glyphs, icons_)
            seen[kind] += 1
    assert all(seen.values()), seen


# The alert page's cards: its state now, and each fact's evidence line.


def expected_badges(e: Mapping[str, Any]) -> list[str]:
    """The episode's state now, as its title chip says it (by the evidence):
    firing, or closed. A quarantine holding it is its check's state, said
    beside the check's name, not here."""
    return ["firing"] if e["closed"] is None else ["closed"]


def test_the_status_card_says_the_episodes_state_now_and_says_the_end_once(board: Board) -> None:
    """The check's card went; in its place a status card says the episode's
    state now (its badges, as the title chip), while FIRING how long so far,
    and once closed when it closed and how long it lasted (`lasted 5s
    data`). Said once: the opening's time appears once above the chart, in
    the h1, the path's last crumb (there is no since card;
    who knows' time of the first unsent decision is a fact of its own);
    the page holds one firing span, in the status card; and of the cards
    that state the episode (all but who knows) only the status card holds
    the closing's time."""
    from gregoreo.facts.domain.status_json import iso_time

    seen = {"open": 0, "closed": 0}
    for alert in board.alerts:
        e = alert["evidence"]
        what = (alert["check"], e["group"], e["opened"]["lsn"])
        page = tree(alert["html"])
        cards = {c.attrs["data-card"]: c for c in page.having("data-card")}
        status = cards["status"]
        assert [b.attrs["data-badge"] for b in badges(status)] == expected_badges(e), what
        h1 = one(page.tagged("h1"), "h1")
        assert [b.attrs["data-badge"] for b in badges(h1)] == expected_badges(e), what

        firing = [n for n in page.having("data-span") if n.attrs["data-span"] == "firing"]
        assert len(firing) == (1 if data_clocked(e) else 0), (what, len(firing))
        for node in firing:
            assert node.inside(lambda n: n.attrs.get("data-card") == "status"), what

        assert "since" not in cards, what
        opening = iso_time(e["opened"]["at"])
        order = list(page.walk())
        above = order[: order.index(page.by_id("chart"))]
        # Who knows says when its first unsent decision waits from, a fact of
        # its own that may be the opening: it is not the episode's opening said again.
        said = [
            n
            for n in above
            if n.tag == "time"
            and n.attrs.get("datetime") == opening
            and not n.inside(lambda c: c.attrs.get("data-card") == "who-knows")
        ]
        assert len(said) == 1, (what, len(said))
        assert h1 in said[0].ancestors(), (what, len(said))

        closed = e["closed"]
        if closed is None:
            seen["open"] += 1
            continue
        seen["closed"] += 1
        end = iso_time(closed["at"])
        holders = [
            (name, t.attrs.get("data-clock"))
            for name, card in cards.items()
            if name != "who-knows"
            for t in card.tagged("time")
            if t.attrs.get("datetime") == end
        ]
        assert holders == [("status", closed["clock"])], (what, holders)
    assert all(seen.values()), seen


EVIDENCE_LINE = "evidence"
"""The class of a card's last line: the LSN of the fact the card states."""


def evidence_lsns(e: Mapping[str, Any]) -> dict[str, int | None]:
    """The fact each card states, by its LSN (None: it states none). Why: the
    deciding sample's decision, the opening. Status: the
    closing, once closed (while open, the state now is no fact yet). Who
    knows: the failing delivery it waits behind, else the newest delivery,
    else none ("nobody" is no fact)."""
    closed, blocked = e["closed"], e["blocked_by"]
    told = max((d["lsn"] for d in e["deliveries"]), default=None)
    return {
        "why": e["opened"]["lsn"],
        "status": None if closed is None else closed["lsn"],
        "who-knows": blocked["fact"] if blocked is not None else told,
    }


def test_every_card_that_states_a_fact_ends_with_its_lsn_on_a_line_of_its_own(board: Board) -> None:
    """Why put "LSN 485" on a line of its own under the data, who knows put it
    inline ("… · LSN 510"), and its link led to the decision, LSN 485. Each
    card that states a fact ends with that fact's evidence line, the same
    in every card: its last element is a `div.evidence` holding one link
    and nothing else, reading `LSN n`; no other link in the card says LSN.
    A card that states no fact has no LSN link. Where the fact is in the
    episode timeline, the link lands on it."""
    seen = {name: 0 for name in ("why", "status", "who-knows")}
    for alert in board.alerts:
        e = alert["evidence"]
        here = alert_href(alert["check"], e["group_key"], e["opened"]["lsn"])
        page = tree(alert["html"])
        cards = {c.attrs["data-card"]: c for c in page.having("data-card")}
        in_timeline = {f["lsn"] for f in e["facts"]}
        for name, lsn in evidence_lsns(e).items():
            card = cards[name]
            what = (alert["check"], e["group"], e["opened"]["lsn"], name)
            links = [a for a in card.tagged("a") if "LSN" in a.text()]
            if lsn is None:
                assert links == [], (what, [a.text() for a in links])
                continue
            [link] = links
            assert link.text() == f"LSN {lsn}", (what, link.text())
            last = [c for c in card.children if isinstance(c, Node)][-1]
            assert last.tag == "div", (what, last.attrs)
            assert EVIDENCE_LINE in last.classes(), (what, last.attrs)
            assert last.tagged("a") == [link], (what, last.text())
            assert last.text() == f"LSN {lsn}", (what, last.text())
            if lsn in in_timeline:
                lands_on_fact(board, here, link.attrs["href"], lsn)
            seen[name] += 1
    assert all(seen.values()), seen


def test_every_badge_says_its_state_in_its_title(board: Board) -> None:
    """A badge describes itself as an icon does: its word on screen (its
    accessible name; its icon is hidden), and a `title` (its tooltip)
    naming its state, on every page."""
    seen = set()
    for html in board.pages():
        for badge in badges(tree(html)):
            state = badge.attrs["data-badge"]
            assert state in badge.attrs.get("title", "").lower(), badge.attrs
            assert badge.text(), badge.attrs
            seen.add(state)
    assert {"firing", "ok", "closed", "quarantined"} <= seen, seen


def test_the_status_page_is_titled_status(board: Board) -> None:
    """The landing page is the status page (glossary): its `<title>` says
    so, as the tab and a bookmark show it. Its word, not its separator."""
    head = one(tree(board.status_html).tagged("head"), "head")
    title = one(head.tagged("title"), "titles in the head")
    words = re.findall(r"\w+", "".join(c for c in title.children if isinstance(c, str)))
    assert "status" in words, words
    assert "gregoreo" in words, words
    assert "shard" not in words, words
