"""The page's fragments (fragments.py): each renders from a fixture view and from
a real store's; every value is escaped wherever it lands; a delta holds only
the sections its entries can change, and a page patched by the deltas reads
as a fresh render of the same view."""

import math
import re
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, Literal, override

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored, SampleAppended
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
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
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.events import DomainEvent, Recorded
from gregoreo.ingest.application.delivery import NotifierUnavailable
from gregoreo.query import open_explorer, open_live_shard
from gregoreo.query.application import fragments
from gregoreo.query.application.alert_page import episode_page
from gregoreo.query.application.chart import ChartAnswer
from gregoreo.query.application.evidence import Definitions, check, evidence, shard, timeline
from gregoreo.query.application.fact_text import GLYPHS, Row, glyph, words
from gregoreo.query.application.facts import DeliveryFailedRow, fact
from gregoreo.query.application.fragments import (
    PAGE_ROWS,
    delta_fragments,
    page_model,
    page_renderers,
    reader_event,
    reset_fragments,
    status_page,
)
from gregoreo.query.application.live_shard import LiveShard, Reader
from gregoreo.query.application.page_parts import fact_row
from gregoreo.query.application.pages import check_page
from gregoreo.query.application.timeline_html import timeline_page, timeline_rows
from gregoreo.query.domain.episodes import Position
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import DOWN, WEB, config, firing, fold, leader, quarantined, writes
from tests.board_tools import one, segment_states, strips, tree
from tests.explain_store import (
    TEMP,
    WALL,
    A,
    B,
    NanBuggy,
    Receipts,
    Switch,
    hot,
    nanny,
    shard_config,
)
from tests.hypothesis_profiles import examples
from tests.page_tools import apply_swaps, every_kind, real_store, shown, structure
from tests.stores import open_disk_store, spy
from tests.test_evidence import explored
from tests.test_strips import fixture_evidence

READER: Reader = {
    "caught_up": True,
    "audit_problem": None,
    "series_problem": None,
    "poller_failure": None,
    "audit_doubt": None,
    "series_doubt": None,
}
CHART: ChartAnswer = {
    "series": None,
    "start": 0,
    "end": 1000,
    "points": [],
    "beyond_retention": False,
    "note": "n",
}


def page_of(
    view: ShardView, reader: Reader = READER, definition: Definitions = fragments.unknown
) -> str:
    return status_page(page_model(view, definition), reader, "1-0")


def assert_html_whole(text: str) -> None:
    """Every element that opens closes, in order: nothing broke out of it."""
    stack: list[str] = []
    for tag, _ in structure(text).tags:
        if tag.startswith("/"):
            assert stack, (tag, stack[-3:])
            assert stack[-1] == tag[1:], (tag, stack[-3:])
            stack.pop()
        elif tag not in ("meta", "link", "img"):
            stack.append(tag)
    assert stack == [], stack


# Each fragment, from a fixture view holding every kind of fact.


def test_the_status_page_renders_every_section_from_a_fixture_view() -> None:
    view = every_kind()
    page = page_of(view)
    assert page.startswith("<!DOCTYPE html>")
    for ident in (
        *("lsn", "reader", "problem-count", "open-alerts", "problems", "checks"),
        *("timeline", "timeline-rows", "timeline-older", "timeline-more", "stream"),
    ):
        assert f'id="{ident}"' in page, ident
    found = tree(page)
    assert len(found.by_id("open-alerts").having("data-notified")) == 2
    assert [b.attrs["data-problem"] for b in found.by_id("problems").having("data-problem")] == [
        "check_quarantined"
    ]
    assert 'sse-connect="/events?after=1-0"' in page
    # The board's events on one element; the reader's on its own, swapped
    # without a view transition (tests/test_status_board.py).
    swaps = {n.attrs["sse-swap"]: n.attrs.get("hx-swap", "") for n in found.having("sse-swap")}
    assert set(swaps) == {"delta,reset", "reader"}, swaps
    assert "transition:false" in swaps["reader"]
    assert "transition:false" not in swaps["delta,reset"]
    # Every timeline fact has its row, by id, newest first (a collapsed run's
    # rows included).
    rows = re.findall(r'<li id="f-(\d+)-\d+"', page)
    assert rows == [str(e.lsn) for e in view.timeline(None, PAGE_ROWS)]
    assert_html_whole(page)


def test_every_fact_kind_has_its_words_glyph_and_title() -> None:
    view = every_kind()
    rows = [fact(e, Position(i, 0)) for i, e in enumerate(view.timeline(None, 100))]
    for name in ("cpu", "mem"):
        rows += [fact(e, Position(0, 0)) for e in view.check_facts(name)]
        for episode in view.episodes(name):
            rows += [fact(e, p) for e, p in zip(episode.facts, episode.positions, strict=True)]
    kinds = {row["kind"] for row in rows}
    assert kinds == set(GLYPHS) - {"delivery"}  # every kind the audit has
    for row in rows:
        html = fact_row(row)
        assert words(row) != row["kind"], row  # worded, not just named
        assert f"LSN {row['lsn']}" in html
        # Its glyph, or its icon from the sprite beside its words.
        assert glyph(row)[0] in html or "<use " in html


def test_sections_say_none_when_empty_and_render_from_an_empty_view() -> None:
    page = page_of(ShardView())
    found = tree(page)
    assert found.by_id("open-alerts").having("data-notified") == []
    assert found.by_id("problems").having("data-problem") == []
    assert found.by_id("timeline-rows").tagged("li") == []
    assert found.by_id("timeline-older").tagged("li") == []
    assert found.by_id("timeline-more").children == []
    assert "LSN -1" in found.by_id("lsn").text()
    assert found.having("data-empty"), "an empty section says so, marked as an empty state"


def test_the_reader_says_caught_up_catching_up_or_why_it_stopped() -> None:
    assert "caught up" in tree(reader_event(READER)).text()
    assert "catching up" in tree(reader_event({**READER, "caught_up": False})).text()
    degraded = reader_event({**READER, "audit_problem": "torn", "poller_failure": "E: x"})
    assert "torn" in tree(degraded).text()
    assert "E: x" in tree(degraded).text()
    assert "degraded" in degraded
    event = reader_event(READER)
    assert 'hx-swap-oob="true"' in event
    assert 'id="reader"' in event


@pytest.mark.parametrize(
    ("key", "file"), [("audit_doubt", "audit.log"), ("series_doubt", "the series log")]
)
def test_a_doubt_says_retrying_and_why_never_stopped(
    key: Literal["audit_doubt", "series_doubt"], file: str
) -> None:
    """A read that failed and is retried every poll (an OSError is never
    believed) is no stop: the header says "retrying", and the reader's banner
    names the file and the error while it lasts; nothing once it clears."""
    doubting = READER.copy()
    doubting[key] = "[Errno 24] Too many open files"
    found = tree(reader_event(doubting))
    text = found.text()
    assert "retrying" in text, text
    assert "stopped" not in text, text
    assert f"{file} could not be read ([Errno 24] Too many open files); retrying" in text, text
    assert "retrying" not in tree(reader_event(READER)).text()


def test_a_subscribed_check_is_dead(tmp_path: Path) -> None:
    """A check added with `subscribe` (test-only): no config runs it."""
    data = tmp_path / "data"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        store.subscribe(hot())
        store.append(A, 1_000, 0.95)
    with explored(data) as explorer:
        model = page_model(explorer.view)
    [row] = model["checks"]
    assert (row["name"], row["section"]) == ("hot", "dead")
    [shown_row] = tree(status_page(model, READER, "1-0")).having("data-check", "hot")
    assert shown_row.attrs["data-state"] == "dead"


# From a real store's audit.


def test_every_page_renders_from_a_real_store(tmp_path: Path) -> None:
    data = tmp_path / "data"
    real_store(data)
    with explored(data, shard_config(hot(), nanny())) as explorer:
        view = explorer.view
        page = page_of(view)
        episodes = [
            (e.check, e.group_key, e.opening_lsn)
            for n in ("hot", "nanny")
            for e in view.episodes(n)
        ]
        pages: list[str] = []
        for address in episodes:
            found = evidence(view, *address, explorer.definition)
            episode = view.episode(*address)
            assert found is not None
            assert episode is not None
            pages.append(episode_page(found, CHART, unsent=view.unsent(episode)))
        checks: list[str] = []
        for name in ("hot", "nanny"):
            answer = check(view, name, explorer.definition)
            assert answer is not None
            html = check_page(answer, unsent=not_sent(view, name))
            assert html is not None
            checks.append(html)
    banners = tree(page).by_id("problems").having("data-problem")
    assert sorted(b.attrs["data-problem"] for b in banners) == [
        "check_quarantined",
        "delivery_failed",
    ]
    for html in [page, *pages, *checks]:
        assert_html_whole(html)
    # A quarantine is the check's state: its marker stands in the path, by
    # the check's crumb, not in the h1, which says the alert's state.
    above = [
        li
        for p in pages
        for li in one(tree(p).having("aria-label", "breadcrumb"), "paths").tagged("li")
        if "aria-current" not in li.attrs
    ]
    assert any(
        b.attrs["data-badge"] == "quarantined" for li in above for b in li.having("data-badge")
    )
    assert all('class="chart' in p and re.search(r'class="strip\b', p) for p in pages)
    assert all(re.search(r'class="strip\b', c) for c in checks)


def test_an_episode_page_draws_the_threshold_of_each_recorded_version(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    assert opened is not None
    with open_disk_store(data, [hot(0.8)], Receipts(), lambda: WALL) as store:
        store.append(A, 2_000, 0.5)
    with explored(data, shard_config(hot(), hot(0.8))) as explorer:
        [episode] = explorer.view.episodes("hot")
        found = evidence(explorer.view, "hot", episode.group_key, opened, explorer.definition)
    assert found is not None
    chart: ChartAnswer = {
        **CHART,
        "points": [(1_000, 0.95), (2_000, 0.5)],
        "end": 400_000,
        "note": None,
    }
    html = episode_page(found, chart, unsent=())
    for svg in [n for n in tree(html).tagged("svg") if "chart" in n.classes()]:
        groups = [g.classes() for g in svg.tagged("g")]
        assert sum("threshold" in c for c in groups) == 2
        assert sum("marker" in c for c in groups) == 2  # the opening and the closing decisions
    assert "threshold 0.9" in html
    assert "threshold 0.8" in html
    # Closed by a sample: closed, with its cause, never the green ok of a state.
    [h1] = tree(html).tagged("h1")
    assert [b.attrs["data-badge"] for b in h1.having("data-badge")] == ["closed"]
    assert h1.having("data-badge")[0].text() == "closed · sample"
    assert "recorded from the next release" not in html


def test_an_episode_closed_by_removal_reads_closed_removed_and_its_strip_draws_no_pending(
    tmp_path: Path,
) -> None:
    """Closed by a removal (no time of its own): the title chip and the status
    card say `closed · removed`, the status card (headed "status", not "current
    status") ends with the removal's LSN and says no duration; the page
    opens no stream; the strip draws no PENDING (no fact says it waited)."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    assert opened is not None
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    with explored(data) as explorer:
        [episode] = explorer.view.episodes("hot")
        found = evidence(explorer.view, "hot", episode.group_key, opened, explorer.definition)
    assert found is not None
    assert found["closed"] is not None
    html = episode_page(found, CHART, unsent=())
    page = tree(html)
    [h1] = page.tagged("h1")
    assert [b.attrs["data-badge"] for b in h1.having("data-badge")] == ["closed"]
    assert h1.having("data-badge")[0].text() == "closed · removed"
    status = one(page.having("data-card", "status"), "status cards")
    assert [b.attrs["data-badge"] for b in status.having("data-badge")] == ["closed"]
    assert status.having("data-badge")[0].text() == "closed · removed"
    # Closed: its state will not change again, so no "current", and no stream.
    assert one(status.tagged("h2"), "headings").text() == "status"
    assert page.having("sse-connect") == []
    assert page.having("id", "newer-facts") == []
    assert page.having("data-span") == []
    [link] = [a for a in status.tagged("a") if "LSN" in a.text()]
    assert link.text() == f"LSN {found['closed']['lsn']}"
    assert page.by_id("strip").having("data-legend") == []  # a marble's own is required
    states = {s for strip in strips(page.by_id("strip")) for s in segment_states(strip)}
    assert "pending" not in states, states
    assert states, states


def test_a_strip_draws_pending_and_resolving_only_when_their_facts_exist_and_names_them() -> None:
    """Without a legend, a PENDING segment says what it is itself: its title
    names its state."""
    found = fixture_evidence(("ok", "pending", 100), ("pending", "firing", 200))
    page = tree(episode_page(found, CHART, unsent=[found["opened"]["lsn"]]))
    assert page.having("data-legend") == []
    pending = 0
    for strip in strips(page.by_id("strip")):
        states = segment_states(strip)
        assert "pending" in states, states
        assert "resolving" not in states, states
        for g in strip.tagged("g"):
            if "s-pending" in g.classes():
                [title] = [c for c in g.children if getattr(c, "tag", None) == "title"]
                assert "pending" in "".join(title.children).lower(), title.children
                pending += 1
    assert pending


def test_the_timeline_page_appends_rows_and_brings_its_own_next_button() -> None:
    # The first config makes cpu live (the check's fact); each one after it,
    # the same set again, is the shard's: on the timeline, LSN 2 to 6.
    view = fold(*[config(lsn, "cpu@v1") for lsn in range(1, 7)])
    page = timeline(view, 5, 2)
    html = timeline_page(page)
    # Its rows' element appends to the older list (its other attributes, such
    # as the `before` it answers, in any order).
    assert re.match(r'<ol\b[^>]*\bhx-swap-oob="beforeend:#timeline-older"[^>]*>', html)
    assert 'hx-get="/fragments/timeline?before=3"' in html
    assert timeline_page(timeline(view, 3, 2)).endswith('<div id="timeline-more"></div>')
    assert timeline_rows(page).count("<li") == 2


# Escaping: a label, a check name, an error is text wherever it lands.

HOSTILE = '<script>alert("x")</script>&\'"><img src=x onerror=alert(1)>'

PAYLOADS = [
    "<script>alert(1)</script>",
    '"><img src=x onerror=alert(1)>',
    "' onmouseover='alert(1)",
    "</title><script>x</script>",
    "<svg onload=alert(1)>",
    "]]><x>",
    "<!--",
    '<b hx-on:click="alert(1)">',
    '<div hx-vals="js:{a: alert(1)}">',
    "</textarea><b>",
    "&lt;script&gt;",
]
"""Markup that breaks out of an element, an attribute, a `<title>`, a comment
or a CDATA section, and htmx's own eval hooks (the reviewer's corpus)."""

TEXTS = st.one_of(st.sampled_from(PAYLOADS), st.text(min_size=1, max_size=40))


class Hostile(Check):
    """A check named `text` that raises `text` on a NaN: its quarantine's
    subject and error both carry it."""

    def __init__(self, text: str) -> None:
        super().__init__(text, TEMP, 0.9, independent_by=["host"])
        self._text = text

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        event = entry.event
        if isinstance(event, SampleAppended) and math.isnan(event.sample.value):
            raise ValueError(self._text)
        super().apply(entry)


class Down(Receipts):
    """A notifier that fails with `text` while down."""

    def __init__(self, text: str) -> None:
        self.text, self.up = text, True

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        if not self.up:
            raise NotifierUnavailable(self.text)
        return super().notify(notification)


def hostile_store(data: Path, text: str) -> None:
    """A store where `text` is a label value and name, a check's name, its
    quarantine's error, and a failing delivery's error."""
    labels = {"__name__": "temp", "host": text, text or "k": "v"}
    notifier = Down(text)
    with open_disk_store(data, [hot(), Hostile(text)], notifier, lambda: WALL) as store:
        store.append(labels, 1_000, 0.95)
        store.append(labels, 2_000, math.nan)
        notifier.up = False
        store.append(B, 3_000, 0.97)


def not_sent(view: ShardView, check: str) -> set[tuple[str, int]]:
    """`check`'s episodes not sent, as its page is given them."""
    return {(e.group_key, e.opening_lsn) for e in view.episodes(check) if view.unsent(e)}


def all_pages(data: Path) -> list[str]:
    with explored(data, shard_config(hot())) as explorer:
        view = explorer.view
        out = [page_of(view, definition=explorer.definition)]
        for name in view.checks():
            answer = check(view, name, explorer.definition)
            assert answer is not None
            html = check_page(answer, unsent=not_sent(view, name))
            assert html is not None
            out.append(html)
            for e in view.episodes(name):
                found = evidence(view, name, e.group_key, e.opening_lsn, explorer.definition)
                assert found is not None
                chart: ChartAnswer = {**CHART, "series": found["group"], "note": HOSTILE}
                out.append(episode_page(found, chart, unsent=view.unsent(e)))
    return out


def test_a_script_label_renders_inert_everywhere(tmp_path: Path) -> None:
    data = tmp_path / "data"
    hostile_store(data, HOSTILE)
    pages = all_pages(data)
    assert len(pages) == 1 + 2 + 3  # the shard; hot's and the hostile check's; 3 episodes
    for html in pages:
        assert "<script>alert" not in html
        assert "<img src=x" not in html
        assert "onerror=alert(1)>" not in html.replace("onerror=alert(1)&gt;", "")
        assert_html_whole(html)
        assert "&lt;script&gt;" in html
    status_html = pages[0]
    # The check's name on its row, its quarantine's subject and error, and the
    # failing delivery's error: each escaped where it lands.
    assert status_html.count("&lt;script&gt;alert(&quot;x&quot;)") >= 1
    assert len(tree(status_html).by_id("problems").having("data-problem")) == 2


COLLIDING = frozenset({"hot", "b", "host", "__name__"})
"""Texts that would change the hostile store's shape, not only its text: the
other check's name, the other series' group (host="b"), and the label names
the series already has (the text is a label name too)."""


@settings(deadline=None, max_examples=40)
@given(TEXTS.filter(lambda t: "\x00" not in t and t not in COLLIDING))
@example(PAYLOADS[0])
@example("bb")  # beside the other series' group, not in it
@example("</title><script>x</script>")
@example("..")
def test_any_text_never_breaks_out_of_its_element_or_attribute(
    tmp_path_factory: pytest.TempPathFactory, text: str
) -> None:
    """Fuzzed, the corpus first: any text as label, check name and errors gives
    pages of the same structure (tags and attribute names, in order) as a
    plain one, and comes back whole as text."""
    hostile = tmp_path_factory.mktemp("h") / "data"
    plain = tmp_path_factory.mktemp("p") / "data"
    hostile_store(hostile, text)
    # Named to sort where `text` does beside "hot": cards and rows are ordered
    # by name, and the structures are compared in order.
    hostile_store(plain, "a-plain" if text < "hot" else "z-plain")
    for a, b in zip(all_pages(hostile), all_pages(plain), strict=True):
        found = structure(a)
        assert found.tags == structure(b).tags
        assert any(text in t for t in found.texts + found.values)


# The fixture's own keys and words: a text equal to one of them would change
# what the fixture says, not only how it is written.
_FIXED = {
    *("check", "group_key", "group", "identity", "opened", "closed", "lsn", "at", "clock"),
    *("cause", "inputs", "labels", "value", "timestamp", "id", "kind", "subject", "since"),
    *("series", "error", "open_alerts", "problems", "name", "section", "live_identity"),
    *("firing", "quarantine", "ended", "caught_up", "audit_problem", "series_problem"),
    *("poller_failure", "data", "sample", "check_quarantined", "quarantined", "x"),
    *("audit_doubt", "series_doubt"),
    *("delivery_failed", "wall", "notification", "position", "offset", "index"),
}


def test_every_key_of_the_reader_fixture_is_a_fixed_text() -> None:
    """The draw that once failed, pinned: `text="audit_doubt"` renamed the
    reader's key in `_plain` (a KeyError, not an escaping fault). An
    `@example` would bypass the filter below, so the pin is this: every key
    of the fixture the fuzz feeds `reader_event` is excluded from its texts."""
    assert set(READER) <= _FIXED, set(READER) - _FIXED


def test_every_fixed_text_of_the_failing_fixture_is_a_fixed_text() -> None:
    """The draws that once failed, pinned: `text="delivery_failed"` was the
    fixture's own kind, so the fragment's shape changed with the text (a
    delivery_failed row is drawn as one, with its icon), not an escaping
    fault; `text="index"` renamed a key of its `position` in `_plain` (a
    KeyError in the title). As with `audit_doubt`, an `@example` would
    bypass the filter, so the pin is this: the failing fixture's kind, its
    clock and its keys are excluded from the texts."""
    assert {"delivery_failed", "wall", "notification"} <= _FIXED
    assert {"position", "offset", "index"} <= _FIXED


@settings(deadline=None)
@given(TEXTS.filter(lambda t: t not in _FIXED))
@example(PAYLOADS[0])
@example(PAYLOADS[3])
@example(PAYLOADS[7])
def test_any_text_in_a_fragment_stays_in_its_place(text: str) -> None:
    """Every dict-to-HTML fragment, fed `text` in every string it shows."""
    alert = {
        "check": text,
        "group_key": "0" * 16,
        "group": {text: text},
        "identity": text,
        "opened": {
            "lsn": 1,
            "at": 1,
            "clock": "data",
            "cause": "sample",
            "identity": text,
            "inputs": [{"labels": {text: text}, "value": text, "timestamp": 1}],
        },
        "closed": None,
        "threshold": 0.9,
        "deliveries": 2,
    }
    problem = {
        "id": 2,
        "kind": "check_quarantined",
        "subject": text,
        "since": {"lsn": 2, "at": text},
        "cause": {"lsn": 1, "series": text, "timestamp": 1, "value": text},
        "error": text,
    }
    answer = {"open_alerts": [alert], "problems": [problem]}
    row = {
        "name": text,
        "section": "quarantined",
        "live_identity": text,
        "firing": 1,
        "quarantine": problem,
        "ended": None,
    }
    reader: Reader = {**READER, "audit_problem": text}
    failing: DeliveryFailedRow = {
        "kind": "delivery_failed",
        "lsn": 3,
        "at": 4,
        "clock": "wall",
        "position": {"offset": 3, "index": 0},
        "notification": {"identity": text, "group": None, "lsn": 2},
        "error": text,
    }
    # The alerts, the problems and the checks are rendered from a view, not a
    # dict, on the status board: their text is held by the store-driven fuzz
    # above (`test_any_text_never_breaks_out_of_its_element_or_attribute`).
    del answer, row
    for html, plain in (
        (reader_event(reader), reader_event(_plain(reader, text))),
        (fact_row(failing), fact_row(_plain(failing, text))),
    ):
        assert structure(html).tags == structure(plain).tags
        assert any(text in t for t in structure(html).texts + structure(html).values)


def _plain(value: Any, text: str) -> Any:
    """`value` with `text` replaced by "x" wherever it is a whole string."""
    if isinstance(value, dict):
        return {_plain(k, text): _plain(v, text) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v, text) for v in value]
    return "x" if value == text else value


# Deltas: only the sections that changed; a patched page equals a fresh one.


def sections_in(delta: str) -> set[str]:
    return set(re.findall(r'hx-swap-oob="true" id="([a-z-]+)"', delta)) | {
        f"+{target}" for target in re.findall(r'hx-swap-oob="afterbegin:#([a-z-]+)"', delta)
    }


def folded(*entries: AuditEntry) -> tuple[ShardView, list[tuple[tuple[int, int], AuditEntry]]]:
    """A view and the rows of its last write, as the poller hands them over."""
    view = fold(*entries)
    last = entries[-1].lsn
    rows = [(position, entry) for entry, position in _placed(entries) if entry.lsn == last]
    return view, rows


def _placed(
    entries: Sequence[AuditEntry],
) -> list[
    tuple[
        TransitionEntry
        | PhaseEntry
        | CheckRemovedEntry
        | ConfigEntry
        | OperatorDropEntry
        | TTLDropEntry
        | RetentionEntry
        | SegmentCompactedEntry
        | DeliveredEntry
        | ScrapingLeaderEntry
        | ScrapersConfigEntry
        | CheckQuarantinedEntry
        | DeliveryFailedEntry
        | DeliveryRestoredEntry,
        tuple[int, int],
    ]
]:
    seen: dict[int, int] = {}
    out = []
    for offset, entry in writes(entries):
        index = seen[offset] = seen.get(offset, -1) + 1
        out.append((entry, (offset, index)))
    return out


def test_a_restored_delivery_changes_only_the_problems_and_the_timeline() -> None:
    view, rows = folded(
        config(1, "cpu@v1"),
        firing(2),
        DeliveryFailedEntry(3, DeliveryFailed("cpu", "v1", WEB, 2, DOWN, 30)),
        DeliveryRestoredEntry(4, DeliveryRestored(40)),
    )
    # The alert it blocked is notified now: its row (✓) and its check's count
    # (1 of 1 notified) change with the banner.
    sent = sections_in(delta_fragments(view, rows))
    assert {"lsn", "problems", "problem-count", "+timeline-rows", "open-alerts", "checks"} <= sent


def test_a_decision_changes_the_alerts_and_checks_and_no_timeline_row() -> None:
    view, rows = folded(config(1, "cpu@v1"), firing(2))
    sent = sections_in(delta_fragments(view, rows))
    # The banners may come with it (a decision while a delivery fails is one
    # more not notified); no timeline row does.
    assert (
        {"lsn", "open-alerts", "checks"}
        <= sent
        <= {*("lsn", "open-alerts", "checks", "problems", "problem-count")}
    )


def test_a_leader_change_changes_only_the_lsn_and_the_timeline() -> None:
    view, rows = folded(config(1, "cpu@v1"), firing(2), leader(3))
    assert sections_in(delta_fragments(view, rows)) == {"lsn", "+timeline-rows"}


def test_a_quarantine_changes_alerts_checks_and_problems() -> None:
    view, rows = folded(config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=3))
    assert sections_in(delta_fragments(view, rows)) == {
        *("lsn", "open-alerts", "checks", "problems", "problem-count")
    }


def test_an_empty_delta_moves_only_the_lsn() -> None:
    assert sections_in(delta_fragments(fold(config(1, "a@1")), [])) == {"lsn"}


def test_a_reset_patches_any_page_into_the_current_one() -> None:
    old = page_of(fold(config(1, "cpu@v1")))
    view = every_kind()
    patched = apply_swaps(old, reset_fragments(view))
    assert shown(patched) == shown(page_of(view))


STEPS = st.lists(
    st.sampled_from(
        [
            "a_hot",
            "a_cold",
            "b_hot",
            "b_cold",
            "nan",
            "pager_down",
            "pager_up",
            "config_moves",
            "config_drops",
            "nothing",
        ]
    ),
    min_size=1,
    max_size=8,
)


@pytest.mark.parametrize("rows", [PAGE_ROWS, 2])
@settings(deadline=None, max_examples=examples(15))
@given(steps=STEPS)
@example(steps=["b_hot", "pager_down"])
@example(steps=["nan", "config_drops"])
@example(steps=["pager_down", "b_hot", "pager_up", "b_cold", "pager_down", "b_hot", "pager_up"])
def test_a_page_patched_by_every_delta_reads_as_a_fresh_render(
    tmp_path_factory: pytest.TempPathFactory, rows: int, steps: list[str]
) -> None:
    """The equivalence machine: a real store driven by random steps; after each,
    the page rendered before, patched by the delta of what the step wrote,
    equals a fresh render. So `_TOUCHES` misses no section a kind can change.
    With 2 rows a page, the live list's trimming is driven too."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(fragments, "PAGE_ROWS", rows)
        _drive(tmp_path_factory, steps)


@settings(deadline=None, max_examples=examples(15))
@given(steps=STEPS)
@example(steps=["pager_down", "b_hot", "pager_up", "b_cold"])
@example(steps=["a_cold", "config_moves"])  # a random run's: the board ignoring deliveries fails it
def test_a_page_patched_write_by_write_reads_as_a_fresh_render(
    tmp_path_factory: pytest.TempPathFactory, steps: list[str]
) -> None:
    """The same machine, a delta per write (`refresh(1)`), as a live page gets
    them when its polls fall between writes: a delivery then comes alone,
    after the write of its decision, and must move the alert's row from not
    sent to sent. Per step, a decision and its delivery always came in one
    delta, and a delta of a delivery alone was never checked."""
    _drive(tmp_path_factory, steps, per_write=True)


def _drive(
    tmp_path_factory: pytest.TempPathFactory, steps: Iterable[str], *, per_write: bool = False
) -> None:
    data = tmp_path_factory.mktemp("m") / "data"
    data.mkdir()
    notifier = Switch(up=True)
    threshold, with_nanny = 0.9, True
    t = 1_000
    with open_explorer(data, None) as explorer:
        explorer.refresh()
        page = page_of(explorer.view)
        for step in steps:
            if step == "config_moves":
                threshold = 0.8 if threshold == 0.9 else 0.9
            elif step == "config_drops":
                with_nanny = False
            # Fresh checks for each store: a check keeps its series' states.
            checks = [hot(threshold), *([NanBuggy()] if with_nanny else [])]
            with open_disk_store(data, checks, notifier, lambda: WALL) as store:
                t += 1_000
                if step.startswith(("a_", "b_")):
                    labels = A if step[0] == "a" else B
                    store.append(labels, t, 0.95 if step.endswith("hot") else 0.1)
                elif step == "nan":
                    store.append(A, t, math.nan)
                elif step in ("pager_down", "pager_up"):
                    notifier.up = step == "pager_up"
                    store.append(B, t, 0.99 if notifier.up else 0.2)
            if not per_write:
                rows = explorer.refresh()
                page = apply_swaps(page, delta_fragments(explorer.view, rows))
                assert shown(page) == shown(page_of(explorer.view)), step
                continue
            while rows := explorer.refresh(1):
                page = apply_swaps(page, delta_fragments(explorer.view, rows))
                assert shown(page) == shown(page_of(explorer.view)), (step, rows)


# What a delta costs does not grow with the history.


def test_a_delta_renders_its_own_rows_whatever_the_history(monkeypatch: pytest.MonkeyPatch) -> None:
    rendered: list[tuple[Row, str | None]] = []
    monkeypatch.setattr(
        fragments, "fact_row", spy(fact_row, lambda row, ident=None: rendered.append((row, ident)))
    )
    sizes = []
    for history in (PAGE_ROWS + 10, 2_000):  # both past a page: each delta trims one row
        entries = [config(1, "cpu@v1")] + [leader(lsn) for lsn in range(2, history + 2)]
        view, rows = folded(*entries)
        rendered.clear()
        delta = delta_fragments(view, rows)
        sizes.append((len(rendered), re.sub(r"\d+", "0", delta)))
    # The same rows and the same bytes but for the numbers in them (LSNs,
    # offsets, times): nothing of the history before the delta is rendered.
    assert sizes[0] == sizes[1]
    assert sizes[0][0] == 1


def test_page_rows_bound_the_first_render() -> None:
    """More facts than a page: the first render holds the newest PAGE_ROWS, and
    a button for the rest (the first config is cpu's, not the shard's)."""
    view = fold(*[config(lsn, "cpu@v1") for lsn in range(1, PAGE_ROWS + 50)])
    page = page_of(view)
    lsns = [int(lsn) for lsn in re.findall(r'<li id="f-(\d+)-\d+"', page)]
    assert lsns == list(range(PAGE_ROWS + 49, 49, -1))
    assert 'hx-get="/fragments/timeline?before=50"' in page


def test_every_open_alert_links_to_its_episode_page() -> None:
    view = every_kind()
    page = page_of(view)
    for alert in shard(view)["open_alerts"]:
        assert f"/alerts/{alert['check']}/{alert['group_key']}/{alert['opened']['lsn']}" in page


def test_the_page_modules_import_nothing_from_infrastructure() -> None:
    """Layering: the page is application code, dicts in and text out."""
    import ast

    from gregoreo.query.application import fact_text, strips, svg

    for module in (fragments, svg, strips, fact_text):
        assert module.__file__ is not None
        tree = ast.parse(Path(module.__file__).read_text())
        names = [
            node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
        ] + [
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        ]
        old_and_moved = (
            "gregoreo.facts.infrastructure",
            "gregoreo.ingest.infrastructure",
            "gregoreo.ingest.adapters",
            "gregoreo.query.infrastructure",
            "gregoreo.query.adapters",
        )
        assert not [n for n in names if n.startswith(old_and_moved)], module


RESUME_STEPS = [
    ("a", 0.95, True),
    ("b", 0.95, False),
    ("b", 0.1, True),
    ("a", 0.1, True),
    ("a", 0.95, False),
    ("b", 0.95, False),
    ("a", 0.1, True),
]
"""(host, value, pager up): decisions told and owed, a delivery that lands
in a later write than its decision, a problem opened and closed."""


@pytest.mark.parametrize("kept_deltas", [1, 3, 100])
def test_a_page_from_any_position_resumed_reads_as_a_fresh_render(
    tmp_path: Path, kept_deltas: int
) -> None:
    """Delta per write, and a resume from anywhere: `query` polls one write a
    tick; a page rendered at each position it passed, patched by what
    `changes_after` that position gives (a delta of the rows after it, or a
    reset when they are not all kept), equals a fresh render of the end."""
    data = tmp_path / "data"
    notifier = Switch(up=True)
    with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    pages = {}
    options: LiveShard.Options = {
        "writes_per_poll": 1,
        "kept_deltas": kept_deltas,
        **page_renderers(),
    }
    with open_live_shard(data, None, **options) as live:
        while live.tick():
            pass
        t = 1_000
        for host, value, up in RESUME_STEPS:
            notifier.up = up
            with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
                t += 1_000
                store.append(A if host == "a" else B, t, value)
            behind = True
            while behind:
                behind = live.tick()
                page, _, position = live.snapshot(page_of)
                pages[position] = page
        fresh = shown(live.snapshot(page_of)[0])
        assert len(pages) > len(RESUME_STEPS)
        for position, page in pages.items():
            event = live.changes_after(position)
            patched = page if event is None else apply_swaps(page, event.data)
            assert shown(patched) == fresh, (position, event and event.kind)
