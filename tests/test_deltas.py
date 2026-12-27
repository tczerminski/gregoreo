"""The status page's live parts (fragments.py): a test per `_TOUCHES` row, each
delta patching the page into a fresh render; new timeline rows newest first;
the live list held to PAGE_ROWS; the alert cards' comparison and delivery
count; the header's problem count; links for any check name."""

import re
from collections.abc import Sequence

import pytest

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored
from gregoreo.facts.domain.audit import (
    AuditEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    ScrapingLeaderEntry,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.query.application import fragments
from gregoreo.query.application.board_watch import BoardWatch
from gregoreo.query.application.evidence import shard, timeline
from gregoreo.query.application.fragments import delta_fragments, page_renderers, problem_count
from gregoreo.query.application.page_parts import alert_href, check_href
from gregoreo.query.application.timeline_html import timeline_page
from tests.audit_entries import (
    DOWN,
    V1,
    WEB,
    defined,
    delivered,
    delivery,
    firing,
    fold,
    leader,
    quarantined,
    removed,
    running,
    writes,
)
from tests.board_tools import one, tree
from tests.check_facts import UP_IDENTITY
from tests.page_tools import apply_swaps, every_kind, shown
from tests.test_fragments import folded, page_of, sections_in

UP_VERSION = UP_IDENTITY.rpartition("@")[2]
FAILED = DeliveryFailedEntry(3, DeliveryFailed("cpu", V1, WEB, 2, DOWN, 30))
DEFINITIONS = {1: Check("cpu", {"__name__": "cpu"}, 0.9).definition()}
"""By the LSN of the fact that defined it: `running(1)`, in these tests."""


def patched(*entries: AuditEntry, last: int = 1) -> tuple[str, str, str]:
    """The page before the last `last` writes, patched by their delta, and a
    fresh render after them: equal when the delta re-sent what changed."""
    before = fold(*entries[: len(entries) - last])
    view, rows = folded(*entries)
    rows = rows_after(entries, len(entries) - last)
    delta = delta_fragments(view, rows, DEFINITIONS.get)
    page = apply_swaps(page_of(before, definition=DEFINITIONS.get), delta)
    return shown(page), shown(page_of(view, definition=DEFINITIONS.get)), delta


def _group(pattern: str, html: str) -> str:
    """The first group of `pattern`'s match in `html`, which must hold one."""
    found = re.search(pattern, html)
    assert found is not None, pattern
    return found[1]


def rows_after(
    entries: Sequence[AuditEntry], kept: int
) -> list[
    tuple[
        tuple[int, int],
        AuditEntry,
    ]
]:
    """The rows of every entry past the first `kept`, as the poller hands them."""
    seen: dict[int, int] = {}
    out = []
    for i, (offset, entry) in enumerate(writes(entries)):
        index = seen[offset] = seen.get(offset, -1) + 1
        if i >= kept:
            out.append(((offset, index), entry))
    return out


# One test per _TOUCHES row: the sections it must re-send, the ones it may
# (no more), and the patched page fresh. On the status board an alert's row
# says whether it was sent, its check's row how many were, and the
# delivery banner how many were not: a delivery problem moves all three, and
# a decision taken while one is open moves the banner.

ALERTS_AND_BANNERS = frozenset({"open-alerts", "checks", "problems", "problem-count"})


@pytest.mark.parametrize(
    ("entries", "sections"),
    [
        pytest.param(
            (running(1), firing(2)),
            {"lsn", "open-alerts", "checks"},
            id="transition",
        ),
        pytest.param(
            (running(1), firing(2), removed(3)),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="removal",
        ),
        pytest.param(
            (running(1), firing(2), quarantined(4, failed_lsn=3)),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="quarantine",
        ),
        pytest.param(
            (
                running(1),
                firing(2),
                quarantined(4, failed_lsn=3),
                running(5, threshold=0.8, replaces=1),
                removed(5),
            ),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="definition-ending-a-quarantine",
        ),
        pytest.param(
            (running(1), firing(2), quarantined(4, failed_lsn=3), removed(5)),
            {"lsn", "open-alerts", "checks", "problems", "problem-count"},
            id="removal-ending-a-quarantine",
        ),
        pytest.param(
            (leader(0), running(1), firing(2), FAILED),
            {"lsn", "problems", "problem-count", "+timeline-rows", "open-alerts", "checks"},
            id="delivery-failed",
        ),
        pytest.param(
            (
                running(1),
                firing(2),
                FAILED,
                DeliveryRestoredEntry(4, DeliveryRestored(40)),
            ),
            {"lsn", "problems", "problem-count", "+timeline-rows", "open-alerts", "checks"},
            id="delivery-restored",
        ),
        pytest.param(
            (running(1), firing(2), delivered(3, delivery(2))),
            {"lsn"},
            id="delivered",
        ),
    ],
)
def test_each_kind_re_sends_what_it_changes_and_no_timeline_it_does_not(
    entries: tuple[AuditEntry, ...], sections: set[str]
) -> None:
    # A config and its removal share an LSN: one write, sent as one delta.
    last = 2 if entries[-2].lsn == entries[-1].lsn else 1
    page, fresh, delta = patched(*entries, last=last)
    sent = sections_in(delta)
    assert sections <= sent <= sections | ALERTS_AND_BANNERS, sent
    assert page == fresh


def test_a_failing_delivery_shows_as_a_banner_and_in_the_header() -> None:
    page, _, _ = patched(running(1), firing(2), FAILED)
    found = tree(page)
    [banner] = found.by_id("problems").having("data-problem")
    assert banner.attrs["data-problem"] == "delivery_failed"
    assert banner.attrs["data-owed"] == "1"
    assert "1" in found.by_id("problem-count").text()


def test_a_delivered_alert_is_sent_on_its_row() -> None:
    page, _, _ = patched(running(1), firing(2), delivered(3, delivery(2)))
    [row] = tree(page).by_id("open-alerts").having("data-sent")
    assert row.attrs["data-sent"] == "yes"
    assert "✓" in row.text()


def test_rows_of_one_delta_are_prepended_newest_first() -> None:
    entries = (running(1), leader(2), leader(3), leader(4))
    page, fresh, delta = patched(*entries, last=2)
    prepended = _group(r'<ol hx-swap-oob="afterbegin:#timeline-rows">(.*?)</ol>', delta)
    assert re.findall(r'<li id="f-(\d+)-\d+"', prepended) == ["4", "3"]
    assert page == fresh


def test_an_open_alert_held_by_a_quarantine_shows_firing_and_quarantined_on_its_row() -> None:
    rows = tree(page_of(every_kind())).by_id("open-alerts").having("data-sent")
    by_check = {
        a.attrs["href"].split("/")[2]: row
        for row in rows
        for a in row.tagged("a")
        if a.attrs.get("href", "").startswith("/alerts/")
    }
    assert set(by_check) == {"cpu", "mem"}
    assert by_check["mem"].attrs["data-state"] == "firing"
    # The alert's state in its state cell; the quarantine, its check's state,
    # beside the check's name.
    cells = {
        name: one([n for n in by_check["mem"].walk() if name in n.classes()], f"{name} cells")
        for name in ("state", "name")
    }
    assert [b.attrs["data-badge"] for b in cells["state"].having("data-badge")] == ["firing"]
    assert [b.attrs["data-badge"] for b in cells["name"].having("data-badge")] == ["quarantined"]
    assert by_check["cpu"].attrs["data-state"] == "firing"
    assert "quarantined" not in by_check["cpu"].text()


def test_a_definition_puts_its_check_on_the_open_page() -> None:
    page, fresh, delta = patched(running(1), firing(2), defined(3))
    assert {"lsn", "checks"} <= sections_in(delta) <= {"lsn"} | ALERTS_AND_BANNERS
    assert page == fresh
    # A check's own fact: on its page, never on the shard's timeline.
    assert "up" in tree(page).by_id("checks").text()
    assert "check defined" not in tree(page).by_id("timeline").text()


def test_a_removal_takes_its_check_from_those_that_run_on_the_open_page() -> None:
    page, fresh, delta = patched(defined(1), leader(2), removed(3, "up", UP_VERSION), last=1)
    assert {"lsn", "checks"} <= sections_in(delta) <= {"lsn"} | ALERTS_AND_BANNERS
    assert page == fresh
    assert "removed" in tree(page).by_id("checks").text()
    assert "check removed" not in tree(page).by_id("timeline").text()


# The live list: at most PAGE_ROWS rows; what falls out is deleted by id.


@pytest.fixture
def three(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fragments, "PAGE_ROWS", 3)


def leaders(first: int, last: int) -> list[ScrapingLeaderEntry]:
    return [leader(lsn) for lsn in range(first, last + 1)]


@pytest.mark.usefixtures("three")
def test_a_full_list_drops_its_oldest_row_for_each_new_one() -> None:
    entries: tuple[AuditEntry, ...] = (running(1), *leaders(2, 6))
    page, fresh, delta = patched(*entries, last=2)
    # 4, 3, 2 on the page; 6 and 5 come: 3 and 2 fall out.
    assert re.findall(r'<li hx-swap-oob="delete" id="f-(\d+)-\d+">', delta) == ["3", "2"]
    assert page == fresh
    rows = _group(r'<ol id="timeline-rows" class="facts">(.*?)</ol>', page)
    assert re.findall(r'<li id="f-(\d+)-\d+"', rows) == ["6", "5", "4"]
    assert 'hx-get="/fragments/timeline?before=4"' in page


@pytest.mark.usefixtures("three")
def test_a_list_not_yet_full_deletes_nothing() -> None:
    _, _, delta = patched(running(1), *leaders(2, 3), last=1)
    assert 'hx-swap-oob="delete"' not in delta
    assert "timeline-older" not in delta


@pytest.mark.usefixtures("three")
def test_more_new_rows_than_a_page_send_the_timeline_whole() -> None:
    entries: tuple[AuditEntry, ...] = (running(1), *leaders(2, 3), *leaders(4, 9))
    page, fresh, delta = patched(*entries, last=6)
    assert 'hx-swap-oob="true" id="timeline"' in delta
    assert 'hx-swap-oob="delete"' not in delta
    assert page == fresh


@pytest.mark.usefixtures("three")
def test_older_pages_a_reader_loaded_go_when_rows_fall_out() -> None:
    """Loaded pages would no longer join the list once rows fall out between
    them: they go, and the button starts again below the list."""
    before = fold(running(1), *leaders(2, 8))
    page = page_of(before)
    page = apply_swaps(page, timeline_page(timeline(before, 6, 3)))
    assert re.search(r'<ol id="timeline-older" class="facts"><li id="f-5-0"', page)
    entries: tuple[AuditEntry, ...] = (running(1), *leaders(2, 9))
    view, _ = folded(*entries)
    delta = delta_fragments(view, rows_after(entries, len(entries) - 1))
    patched_page = apply_swaps(page, delta)
    assert shown(patched_page) == shown(page_of(view))
    assert '<ol id="timeline-older" class="facts"></ol>' in patched_page


@pytest.mark.usefixtures("three")
def test_a_crossing_leaves_the_timeline_and_the_older_pages_alone() -> None:
    """What the page's stream sends when a wait turns overdue is no fact: no row is added, so
    none falls out, and what a reader loaded still joins the list."""
    view = fold(running(1), *leaders(2, 8), firing(9))
    page = apply_swaps(page_of(view), timeline_page(timeline(view, 6, 3)))
    sent = page_renderers()["render_overdue"](view, BoardWatch.Overdue(9, 1_000))
    assert sections_in(sent) == {"problems", "problem-count", "checks", "open-alerts"}
    late = apply_swaps(page, sent)
    assert "delivery overdue" in late
    for ident in ("lsn", "timeline", "timeline-older"):
        assert tree(late).by_id(ident).text() == tree(page).by_id(ident).text()
    assert re.search(r'<ol id="timeline-older" class="facts"><li id="f-5-0"', late)


# The cards and the header.


def test_an_alerts_card_compares_its_value_with_its_recorded_threshold() -> None:
    view, _ = folded(running(1), firing(2), delivered(3, delivery(2)))

    def row_text(page: str) -> str:
        [row] = tree(page).by_id("open-alerts").having("data-sent")
        return row.text()

    assert "0.97 > 0.9" in row_text(page_of(view, definition=DEFINITIONS.get))
    unknown = row_text(page_of(view))
    assert "0.97" in unknown
    assert ">" not in unknown


def test_the_header_counts_the_open_problems() -> None:
    assert "1" in tree(page_of(every_kind())).by_id("problem-count").text()
    answer = shard(every_kind())
    several = answer | {"problems": answer["problems"] * 2}
    two = tree(problem_count(several, overdue=False)).by_id("problem-count")
    assert re.search(r"\b2\b", two.text())
    assert two.attrs.get("href") == "#problems"
    nothing = answer | {"problems": []}
    none = tree(problem_count(nothing, overdue=False)).by_id("problem-count")
    assert not re.search(r"\d", none.text())
    # Overdue is no problem in the log, and one more thing that the board shows as wrong.
    assert tree(problem_count(nothing, overdue=True)).text() == "1 problem"
    assert tree(problem_count(several, overdue=True)).text() == "3 problems"


# Links for any name.


def test_a_link_quotes_every_part_and_routes_dot_names_by_query() -> None:
    assert alert_href("a/b", "x/y", 3) == "/alerts/a%2Fb/x%2Fy/3"
    assert check_href("a/b") == "/checks/a%2Fb"
    for name in (".", ".."):
        assert check_href(name) == f"/checks?name={name}"
        assert alert_href(name, "0" * 16, 3) == (
            f"/alerts?check={name}&group_key={'0' * 16}&opening_lsn=3"
        )
    assert check_href("...") == "/checks/..."  # not a dot segment


# How long a closed episode lasted (the check page).


def test_a_duration_says_its_two_coarsest_units() -> None:
    from gregoreo.query.application.page_parts import duration_text

    assert duration_text(250) == "250 ms"
    assert duration_text(12_000) == "12s"
    assert duration_text(270_000) == "4m 30s"
    assert duration_text(2 * 3_600_000 + 5 * 60_000 + 7_000) == "2h 5m"
    assert duration_text(3 * 86_400_000 + 4 * 3_600_000 + 59_000) == "3d 4h"
    assert duration_text(86_400_000 + 30_000) == "1d 0h"  # the next unit, even when 0
