"""The status page's shard timeline says so when it has no facts.

It lists the facts of no one check or alert, so a new shard, which has nothing but the
definitions of its checks, has none, and a bare heading reads as a page that is broken or
still loading.

What a reader sees is held on a fresh page and on one that was open as the first fact came by
the live stream. Whether the stream takes the text away or the stylesheet hides it is left
open: a text that stays beside facts is taken as hidden here if the stylesheet has a rule that
hides something of the timeline. What such a rule picks only a browser says
(tests/test_timeline_layout.py, `-m js`).
"""

import re
from pathlib import Path

import pytest

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored
from gregoreo.facts.domain.audit import AuditEntry, DeliveryFailedEntry, DeliveryRestoredEntry
from gregoreo.query.application.fragments import delta_fragments
from gregoreo.query.application.page_parts import PAGE_ROWS
from tests.audit_entries import DOWN, V1, WEB, fold, leader, removed, running
from tests.board_tools import Node, css_blocks, tree
from tests.check_lives import Form, Shard, forms
from tests.page_tools import apply_swaps, shown
from tests.readers import answer_of, caught_up, page_of, query_of, told_since
from tests.test_deltas import rows_after
from tests.test_fragments import page_of as page_of_view
from tests.test_status_board import CSS

NOTHING = "no facts"


def _said(page: str) -> list[Node]:
    """The innermost elements of the timeline that say there is nothing."""
    return [
        node
        for node in tree(page).by_id("timeline").walk()
        if node.text() == NOTHING and not any(isinstance(child, Node) for child in node.children)
    ]


def _words(page: str) -> str:
    return tree(page).by_id("timeline").text()


def _facts(page: str) -> int:
    return sum("id" in row.attrs for row in tree(page).by_id("timeline").tagged("li"))


def _seen(page: str) -> bool:
    """Whether a reader sees that there are no facts."""
    said = _said(page)
    if not said:
        return False
    [text] = said
    assert text.classes() == {"none"}, "said as every empty section says it"
    assert "data-empty" in text.attrs
    may_hide = any(
        "timeline" in head[-1] and re.search(r"display\s*:\s*none", body)
        for head, body in css_blocks(CSS.read_text())
    )
    return not (_facts(page) and may_hide)


@forms
def test_the_timeline_of_a_shard_with_definitions_alone_says_no_facts_until_one_comes(
    tmp_path: Path, form: Form
) -> None:
    """A page left open, patched by what `/events` sends, beside one loaded at each step."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.9)
    with query_of(shard.data) as live:
        assert _seen(page := page_of(caught_up(live), "/")), _words(page)
        # Samples are no facts of it. They come before the page that is left open is loaded:
        # the time of the newest one is on its `body`, which no delta patches.
        for _ in range(2):
            shard.samples(0.1)
            shard.roll()
        page, at = page_of(caught_up(live), "/"), live.position
        assert _seen(page), _words(page)

        def patched() -> str:
            nonlocal page, at
            told = told_since(live, at)
            page, at = apply_swaps(page, told.data), told.position
            assert shown(page) == shown(page_of(live, "/"))
            return page

        # Its checks change, and one goes: rows of the pages of checks, none here.
        shard.define("warm", 0.5)
        shard.define("hot", 0.8)
        shard.remove("warm")
        assert _seen(patched()), _words(page)
        assert answer_of(live, "/api/timeline")["facts"] == []

        shard.compact()
        assert not _seen(patched()), _words(page)
        assert _facts(page) == 1
        shard.forget()
        assert not _seen(patched()), _words(page)
        assert _facts(page) == 2


def _flapping(first: int) -> list[AuditEntry]:
    """Delivery that fails and is restored, twice: one line that opens to four facts."""
    return [
        entry
        for lsn in (first, first + 2)
        for entry in (
            DeliveryFailedEntry(lsn, DeliveryFailed("cpu", V1, WEB, 1, DOWN, lsn)),
            DeliveryRestoredEntry(lsn + 1, DeliveryRestored(lsn + 1)),
        )
    ]


@pytest.mark.parametrize(
    "first",
    [[leader(3)], _flapping(3), [leader(lsn) for lsn in range(3, 3 + PAGE_ROWS + 1)]],
    ids=["one", "a run drawn as one line", "more than a page"],
)
def test_however_many_facts_come_first_the_open_page_no_longer_says_it(
    first: list[AuditEntry],
) -> None:
    """One is put into the list, and of the others the section is sent whole."""
    before: list[AuditEntry] = [running(1), removed(2)]
    page = page_of_view(fold(*before))
    assert _seen(page), _words(page)
    entries = [*before, *first]
    after = fold(*entries)
    page = apply_swaps(page, delta_fragments(after, rows_after(entries, len(before))))
    assert shown(page) == shown(page_of_view(after))
    assert _facts(page) == min(len(first), PAGE_ROWS)
    assert not _seen(page), _words(page)


@forms
def test_the_timeline_below_a_position_says_only_that_nothing_is_below_it(
    tmp_path: Path, form: Form
) -> None:
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.9)
    with query_of(shard.data) as live:
        page = page_of(caught_up(live), "/timeline?before=1")
    assert "no facts below LSN 1" in _words(page)
    assert _said(page) == []
