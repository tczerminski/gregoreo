"""A fact's id on a page: `f-<lsn>-<index>`, its record's LSN and its place
in that record.

One record may hold several facts: a config change writes the new
definition's `config_applied` and the old one's `check_removed` at one
LSN. With ids by LSN alone the page held two `id="f-<lsn>"`: invalid HTML,
a link to that id reached the first only, and the timeline's trim, which
deletes the rows it pushes out by id, left the second behind. A link to
"the fact at an LSN" (a banner's, an alert card's) targets its first fact,
index 0.

Expected values come from the boards and entries built here.
"""

import re

import pytest

from gregoreo import open_live_shard
from gregoreo.application import fragments
from gregoreo.application.fragments import delta_fragments
from gregoreo.domain import CheckQuarantined, SampleAppended
from gregoreo.domain.checks import ThresholdCheck
from gregoreo.infrastructure.query_http import respond
from tests.audit_entries import config, fold, leader
from tests.board_tools import tree
from tests.explain_store import TEMP, WALL, A, Receipts, hot
from tests.page_tools import apply_swaps, shown
from tests.stores import open_disk_store
from tests.test_deltas import rows_after
from tests.test_fragments import folded, page_of
from tests.test_status_board import board  # noqa: F401  (the module's fixture)

FACT_ID = re.compile(r"f-(\d+)-(\d+)")


@pytest.fixture(scope="module")
def changed(tmp_path_factory):
    """hot fires on host a, then its config changes (a new threshold): the
    change's record holds two facts, the new version applied and the old
    one removed. Every page of the board: status, the check, the alert."""
    data = tmp_path_factory.mktemp("changed") / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [hot(0.8)], Receipts(), lambda: WALL + 1) as store:
        store.append(A, 2_000, 0.97)
    with open_live_shard(data, None) as live:
        while live.tick():
            pass
        status = respond(live, "GET", "/").body.decode()
        check = respond(live, "GET", "/checks/hot").body.decode()
        alerts = sorted(set(re.findall(r'href="(/alerts/hot/[^"#]+)"', status + check)))
        assert alerts, "no alert page linked"
        pages = {"/": status, "/checks/hot": check}
        for path in alerts:
            reply = respond(live, "GET", path)
            assert reply.status == 200, path
            pages[path] = reply.body.decode()
        return pages


def fact_rows(html: str) -> list:
    """Every fact row: `li.fact` with its record's LSN in its title."""
    return [
        n
        for n in tree(html).walk()
        if n.tag == "li"
        and "fact" in n.classes()
        and re.match(r"LSN \d+", n.attrs.get("title", ""))
    ]


def test_every_id_on_every_page_is_unique(changed):
    for path, html in changed.items():
        ids = [n.attrs["id"] for n in tree(html).walk() if "id" in n.attrs]
        twice = sorted({i for i in ids if ids.count(i) > 1})
        assert not twice, (path, twice)


def test_a_fact_rows_id_is_its_lsn_and_its_place_in_its_record(changed):
    """On every page, every fact row's id is `f-<lsn>-<index>`, the LSN its
    title says, the indices of one LSN's rows distinct; on the check page
    the change's two facts, at one LSN, are indices 0 and 1. An alert
    page's decision rows (`k-transition`) keep `d-<lsn>`: a record decides
    one series of a check once, so the LSN is unique on its page, and a
    marble links to a decision by its LSN (the uniqueness of every id is
    the test above)."""
    shared = 0
    for path, html in changed.items():
        by_lsn: dict[int, list[int]] = {}
        for row in fact_rows(html):
            if path.startswith("/alerts/") and "k-transition" in row.classes():
                lsn = int(re.match(r"LSN (\d+)", row.attrs["title"])[1])
                assert row.attrs.get("id") == f"d-{lsn}", (path, row.attrs.get("id"), lsn)
                continue
            lsn = int(re.match(r"LSN (\d+)", row.attrs["title"])[1])
            found = FACT_ID.fullmatch(row.attrs.get("id", ""))
            assert found and int(found[1]) == lsn, (path, row.attrs.get("id"), lsn)
            by_lsn.setdefault(lsn, []).append(int(found[2]))
        for lsn, indices in by_lsn.items():
            assert len(set(indices)) == len(indices), (path, lsn, indices)
            if path == "/checks/hot" and len(indices) == 2:
                assert sorted(indices) == [0, 1], (lsn, indices)
                shared += 1
    assert shared, "no record with two facts on the check page"


def test_the_timeline_trim_deletes_each_row_by_its_own_id(monkeypatch):
    """PAGE_ROWS of 3: two newer facts push two rows out of the status
    page's live list. The delta deletes each by the id it was drawn with,
    `f-<lsn>-<index>` (by LSN alone, a record's second fact would stay),
    and the page patched by it is the fresh render. (The shard timeline
    lists one fact per LSN, so this pins the rule, not a collision.)"""
    monkeypatch.setattr(fragments, "PAGE_ROWS", 3)
    entries = (config(1, "cpu@v1"), *(leader(lsn) for lsn in range(2, 7)))
    before = fold(*entries[:4])
    drawn = [
        n.attrs["id"]
        for n in tree(page_of(before)).walk()
        if n.attrs.get("id", "").startswith("f-")
    ]
    view, _ = folded(*entries)
    delta = delta_fragments(view, rows_after(view, entries, 4))
    deleted = re.findall(r'<li hx-swap-oob="delete" id="([^"]+)">', delta)
    assert deleted and all(FACT_ID.fullmatch(i) for i in deleted), deleted
    assert set(deleted) <= set(drawn), (deleted, drawn)
    page = apply_swaps(page_of(before), delta)
    assert shown(page) == shown(page_of(view))


def test_every_banner_link_reaches_its_fact(board):  # noqa: F811
    """A problem banner links to the fact it began with: on the status page
    (`#f-…`) or on its check's page (`/checks/<name>#f-…`); the id is there.
    Not always its record's first fact: see the test below."""
    banners = tree(board.status_html).by_id("problems")
    links = [a.attrs["href"] for a in banners.all(lambda n: n.tag == "a" and "act" in n.classes())]
    assert links, "no banner links on the board"
    for href in links:
        path, _, fragment = href.partition("#")
        target = board.by_path[path] if path else board.status_html
        assert FACT_ID.fullmatch(fragment), href
        ids = {n.attrs["id"] for n in tree(target).walk() if "id" in n.attrs}
        assert fragment in ids, href


class HalfBuggy(ThresholdCheck):
    """nanny with a bug: it raises on the value 0.5."""

    def __init__(self) -> None:
        super().__init__("nanny", TEMP, 0.9, independent_by=["host"])

    def apply(self, entry) -> None:
        event = entry.event
        if isinstance(event, SampleAppended) and event.sample.value == 0.5:
            raise ZeroDivisionError("bug in nanny")
        super().apply(entry)


def test_a_banner_links_to_its_fact_when_the_fact_is_not_its_records_first(tmp_path):
    """hot and nanny on one series: 0.95 to 0.98 fire hot, then 0.5 resolves
    hot and crashes nanny. The batch's audit entry holds two facts: hot's
    transition (at the sample's LSN) first, nanny's quarantine (at its own
    record's LSN, read here from the WAL) second, at index 1. The
    quarantine banner links to the quarantine, `/checks/nanny#f-<lsn>-1`,
    and the nanny page holds that row; a link to index 0 named an id the
    page does not hold."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot(), HalfBuggy()], Receipts(), lambda: WALL) as store:
        for i, value in enumerate((0.95, 0.96, 0.97, 0.98)):
            store.append(A, 1_000 * (i + 1), value)
        store.append(A, 5_000, 0.5)
        quarantined = next(
            r.lsn for r in store._log.replay(0) if isinstance(r.event, CheckQuarantined)
        )
    with open_live_shard(data, None) as live:
        while live.tick():
            pass
        status = respond(live, "GET", "/").body.decode()
        reply = respond(live, "GET", "/checks/nanny")
        assert reply.status == 200
        nanny_page = reply.body.decode()
    [banner] = [
        b
        for b in tree(status).by_id("problems").all(lambda n: n.attrs.get("data-problem"))
        if b.attrs["data-problem"] == "check_quarantined"
    ]
    [href] = [a.attrs["href"] for a in banner.all(lambda n: n.tag == "a" and "act" in n.classes())]
    assert href == f"/checks/nanny#f-{quarantined}-1", href
    rows = {n.attrs["id"]: n for n in tree(nanny_page).walk() if "id" in n.attrs}
    fragment = href.partition("#")[2]
    assert fragment in rows, (href, sorted(i for i in rows if i.startswith("f-")))
    assert "quarantine" in rows[fragment].text(), rows[fragment].text()


# Every reference within a page reaches its element.

URL_REF = re.compile(r"url\(\s*['\"]?#([^)'\"\s]+)")


def test_every_reference_within_a_page_reaches_an_element_on_it(board):  # noqa: F811
    """On every page of the board (status, check, alert; each holds its wide
    and its phone layout): every `url(#id)`, in an attribute or a style, and
    every `href="#id"` names an element of that page. A row strip that
    fills a state with `url(#hatch-…)` and a page that never defines the
    pattern draws that state as nothing, with no error anywhere."""
    found, seen = [], 0
    for path, html in board.by_path.items():
        nodes = list(tree(html).walk())
        ids = {n.attrs["id"] for n in nodes if "id" in n.attrs}
        wanted = set(URL_REF.findall(html))
        wanted |= {n.attrs["href"][1:] for n in nodes if n.attrs.get("href", "").startswith("#")}
        for ident in sorted(wanted - ids):
            found.append((path, ident))
        seen += len(wanted)
    assert not found, "\n".join(map(str, found[:40]))
    assert seen
