"""The shard page's live parts (fragments.py): a test per `_TOUCHES` row, each
delta patching the page into a fresh render; new timeline rows newest first;
the live list held to PAGE_ROWS; the alert cards' comparison and delivery
count; the header's problem count; links for any check name."""

import re

import pytest

from gregoreo.application import fragments
from gregoreo.application.evidence import timeline
from gregoreo.application.fragments import (
    alert_href,
    check_href,
    delta_fragments,
    open_alerts,
    page_model,
    problem_count,
    timeline_page,
)
from gregoreo.domain import DeliveryFailing, DeliveryRestored
from gregoreo.domain.audit import DeliveryFailingEntry, DeliveryRestoredEntry
from tests.audit_entries import (
    DOWN,
    WEB,
    config,
    delivered,
    delivery,
    firing,
    fold,
    leader,
    quarantined,
    removed,
    writes,
)
from tests.page_tools import apply_swaps, every_kind, shown
from tests.test_fragments import folded, page_of, sections_in

FAILING = DeliveryFailingEntry(3, DeliveryFailing("cpu", "v1", WEB, 2, DOWN, 30))
DEFINITIONS = {"cpu@v1": {"type": "threshold", "threshold": 0.9}}


def patched(*entries, last: int = 1):
    """The page before the last `last` writes, patched by their delta, and a
    fresh render after them: equal when the delta re-sent what changed."""
    before = fold(*entries[: len(entries) - last])
    view, rows = folded(*entries)
    rows = rows_after(view, entries, len(entries) - last)
    delta = delta_fragments(view, rows, DEFINITIONS.get)
    page = apply_swaps(page_of(before, definition=DEFINITIONS.get), delta)
    return shown(page), shown(page_of(view, definition=DEFINITIONS.get)), delta


def rows_after(view, entries, kept: int):
    """The rows of every entry past the first `kept`, as the poller hands them."""
    seen: dict[int, int] = {}
    out = []
    for i, (offset, entry) in enumerate(writes(entries)):
        index = seen[offset] = seen.get(offset, -1) + 1
        if i >= kept:
            out.append(((offset, index), entry))
    return out


# One test per _TOUCHES row: the exact sections, and the patched page fresh.


@pytest.mark.parametrize(
    ("entries", "sections"),
    [
        pytest.param(
            (config(1, "cpu@v1"), firing(2)),
            {"lsn", "open-alerts", "checks"},
            id="transition",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), config(3), removed(3)),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="config-and-removal",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=3)),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="quarantine",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=3), config(5)),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="config-ending-a-quarantine",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), FAILING),
            {"lsn", "problems", "problem-count", "+timeline-rows"},
            id="delivery-failing",
        ),
        pytest.param(
            (
                config(1, "cpu@v1"),
                firing(2),
                FAILING,
                DeliveryRestoredEntry(4, DeliveryRestored(40)),
            ),
            {"lsn", "problems", "problem-count", "+timeline-rows"},
            id="delivery-restored",
        ),
        pytest.param(
            (config(1, "cpu@v1"), firing(2), delivered(3, delivery(2))),
            {"lsn", "open-alerts"},
            id="delivered",
        ),
    ],
)
def test_each_kind_re_sends_exactly_what_it_changes(entries, sections):
    # A config and its removal share an LSN: one write, sent as one delta.
    last = 2 if entries[-2].lsn == entries[-1].lsn else 1
    page, fresh, delta = patched(*entries, last=last)
    assert sections_in(delta) == sections
    assert page == fresh


def test_a_failing_delivery_shows_as_a_problem_and_in_the_header():
    page, _, delta = patched(config(1, "cpu@v1"), firing(2), FAILING)
    assert "⚠ failing" in delta and ">⚠ 1 problem</a>" in delta
    assert "Problems · 1" in page


def test_a_delivery_counts_on_its_alerts_card():
    _, _, delta = patched(config(1, "cpu@v1"), firing(2), delivered(3, delivery(2)))
    assert "✉ 1 sent" in delta


def test_rows_of_one_delta_are_prepended_newest_first():
    entries = (config(1, "cpu@v1"), leader(2), leader(3), leader(4))
    page, fresh, delta = patched(*entries, last=2)
    prepended = re.search(r'<ol hx-swap-oob="afterbegin:#timeline-rows">(.*?)</ol>', delta)[1]
    assert re.findall(r'<li id="f-(\d+)"', prepended) == ["4", "3"]
    assert page == fresh


def test_an_open_alert_held_by_a_quarantine_shows_frozen_on_its_card():
    html = open_alerts(page_model(every_kind())["shard"])
    cards = re.findall(r'<li class="alert".*?</li>', html)
    mem = [card for card in cards if "<b>mem</b>" in card]
    cpu = [card for card in cards if "<b>cpu</b>" in card]
    assert len(mem) == 1 and len(cpu) == 1
    assert '<span class="badge st-frozen">◐ FROZEN</span>' in mem[0]
    assert "FROZEN" not in cpu[0]


# The live list: at most PAGE_ROWS rows; what falls out is deleted by id.


@pytest.fixture
def three(monkeypatch):
    monkeypatch.setattr(fragments, "PAGE_ROWS", 3)


def leaders(first: int, last: int):
    return [leader(lsn) for lsn in range(first, last + 1)]


def test_a_full_list_drops_its_oldest_row_for_each_new_one(three):
    entries = (config(1, "cpu@v1"), *leaders(2, 6))
    page, fresh, delta = patched(*entries, last=2)
    # 4, 3, 2 on the page; 6 and 5 come: 3 and 2 fall out.
    assert re.findall(r'<li hx-swap-oob="delete" id="f-(\d+)">', delta) == ["3", "2"]
    assert page == fresh
    rows = re.search(r'<ol id="timeline-rows" class="facts">(.*?)</ol>', page)[1]
    assert re.findall(r'<li id="f-(\d+)"', rows) == ["6", "5", "4"]
    assert 'hx-get="/fragments/timeline?before=4"' in page


def test_a_list_not_yet_full_deletes_nothing(three):
    _, _, delta = patched(config(1, "cpu@v1"), *leaders(2, 3), last=1)
    assert 'hx-swap-oob="delete"' not in delta and "timeline-older" not in delta


def test_more_new_rows_than_a_page_send_the_timeline_whole(three):
    entries = (config(1, "cpu@v1"), *leaders(2, 3), *leaders(4, 9))
    page, fresh, delta = patched(*entries, last=6)
    assert 'hx-swap-oob="true" id="timeline"' in delta
    assert 'hx-swap-oob="delete"' not in delta
    assert page == fresh


def test_older_pages_a_reader_loaded_go_when_rows_fall_out(three):
    """Loaded pages would no longer join the list once rows fall out between
    them: they go, and the button starts again below the list."""
    before = fold(config(1, "cpu@v1"), *leaders(2, 8))
    page = page_of(before)
    page = apply_swaps(page, timeline_page(timeline(before, 6, 3)))
    assert re.search(r'<ol id="timeline-older" class="facts"><li id="f-5"', page)
    entries = (config(1, "cpu@v1"), *leaders(2, 9))
    view, _ = folded(*entries)
    delta = delta_fragments(view, rows_after(view, entries, len(entries) - 1))
    patched_page = apply_swaps(page, delta)
    assert shown(patched_page) == shown(page_of(view))
    assert '<ol id="timeline-older" class="facts"></ol>' in patched_page


# The cards and the header.


def test_an_alerts_card_compares_its_value_with_its_recorded_threshold():
    view, _ = folded(config(1, "cpu@v1"), firing(2), delivered(3, delivery(2)))
    known = page_of(view, definition=DEFINITIONS.get)
    assert "0.97 &gt; 0.9 · ✉ 1 sent" in known
    unknown = page_of(view)
    assert "0.97 · ✉ 1 sent" in unknown and "&gt; 0.9" not in unknown
    other = page_of(view, definition={"cpu@v1": {"type": "rate", "threshold": 1}}.get)
    assert "&gt;" not in other.split('id="open-alerts"')[1].split("</section>")[0]


def test_the_header_counts_the_open_problems():
    assert ">⚠ 1 problem</a>" in page_of(every_kind())
    assert problem_count({"problems": [{}, {}]}) == (
        '<a id="problem-count" class="problem" href="#problems">⚠ 2 problems</a>'
    )
    assert problem_count({"problems": []}) == (
        '<a id="problem-count" class="none" href="#problems">no problems</a>'
    )


# Links for any name.


def test_a_link_quotes_every_part_and_routes_dot_names_by_query():
    assert alert_href("a/b", "x/y", 3) == "/alerts/a%2Fb/x%2Fy/3"
    assert check_href("a/b") == "/checks/a%2Fb"
    for name in (".", ".."):
        assert check_href(name) == f"/checks?name={name}"
        assert alert_href(name, "0" * 16, 3) == (
            f"/alerts?check={name}&group_key={'0' * 16}&opening_lsn=3"
        )
    assert check_href("...") == "/checks/..."  # not a dot segment


# How long a closed episode lasted (the check page).


def test_a_duration_says_its_two_coarsest_units():
    from gregoreo.application.pages import duration_text

    assert duration_text(250) == "250 ms"
    assert duration_text(12_000) == "12s"
    assert duration_text(270_000) == "4m 30s"
    assert duration_text(2 * 3_600_000 + 5 * 60_000 + 7_000) == "2h 5m"
    assert duration_text(3 * 86_400_000 + 4 * 3_600_000 + 59_000) == "3d 4h"
    assert duration_text(86_400_000 + 30_000) == "1d 0h"  # the next unit, even when 0


def test_an_episode_without_two_data_times_lasted_by_lsn():
    from gregoreo.application.pages import _lasted

    data = {"clock": "data", "at": 1_000, "lsn": 3}
    assert _lasted(data, {"clock": "data", "at": 61_000, "lsn": 9}) == "lasted 1m 0s (data time)"
    wall = {"clock": "wall", "at": 5, "lsn": 12}
    assert _lasted(data, wall) == "lasted LSN 3 to 12 (no common clock)"
