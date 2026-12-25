"""A fact's id on a page: `f-<lsn>-<index>`, its SOURCE_LSN and its place in
the audit write that holds it (its position's index).

One LSN may hold several facts: a config change writes the new
definition's `config_applied` and the old one's `check_removed` at one
LSN. With ids by LSN alone the page held two `id="f-<lsn>"`: invalid HTML,
a link to that id reached the first only, and the timeline's trim, which
deletes the rows it pushes out by id, left the second behind.

The index counts every entry of the write, a series' lifecycle edges
(PhaseEntry) included, which are no fact rows. So it is not a fact's place
among the rows a page shows, and a link to a fact (a banner's, an alert
card's) names the index its entry has in its write, read here from the file
where a test needs it.

Expected values come from the boards and entries built here.
"""

import contextlib
import re
import urllib.parse
from collections.abc import Iterator
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import CheckQuarantined, DeliveryFailed, SampleAppended
from gregoreo.facts.domain.audit import AuditEntry, CheckQuarantinedEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.events import DomainEvent, Recorded
from gregoreo.ingest.application import Notifier
from gregoreo.ingest.application.delivery import NotifierUnavailable
from gregoreo.query import open_live_shard
from gregoreo.query.application import fragments
from gregoreo.query.application.fragments import delta_fragments, page_renderers
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.page_parts import PAGE_ROWS
from tests.audit_entries import config, fold, leader
from tests.board_tools import tree
from tests.explain_store import TEMP, WALL, A, B, Receipts, Switch, hot, warm
from tests.page_tools import answered, apply_swaps, shown
from tests.stores import audit_writes, log_of, open_disk_store
from tests.test_deltas import rows_after
from tests.test_fragments import folded, page_of
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

FACT_ID = re.compile(r"f-(\d+)-(\d+)")


@pytest.fixture(scope="module")
def changed(tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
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
        status = answered(live, "GET", "/").body.decode()
        check = answered(live, "GET", "/checks/hot").body.decode()
        alerts = sorted(set(re.findall(r'href="(/alerts/hot/[^"#]+)"', status + check)))
        assert alerts, "no alert page linked"
        pages = {"/": status, "/checks/hot": check}
        for path in alerts:
            reply = answered(live, "GET", path)
            assert reply.status == 200, path
            pages[path] = reply.body.decode()
        return pages


def fact_rows(html: str) -> list[Any]:
    """Every fact row: `li.fact` with its record's LSN in its title."""
    return [
        n
        for n in tree(html).walk()
        if n.tag == "li"
        and "fact" in n.classes()
        and re.match(r"LSN \d+", n.attrs.get("title", ""))
    ]


def _lsn_titled(title: str) -> int:
    """The LSN a fact row's title starts with (fact_rows keeps only those)."""
    found = re.match(r"LSN (\d+)", title)
    assert found is not None, title
    return int(found[1])


def test_every_id_on_every_page_is_unique(changed: dict[str, str]) -> None:
    for path, html in changed.items():
        ids = [n.attrs["id"] for n in tree(html).walk() if "id" in n.attrs]
        twice = sorted({i for i in ids if ids.count(i) > 1})
        assert not twice, (path, twice)


def test_a_fact_rows_id_is_its_lsn_and_its_place_in_its_record(changed: dict[str, str]) -> None:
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
                lsn = _lsn_titled(row.attrs["title"])
                assert row.attrs.get("id") == f"d-{lsn}", (path, row.attrs.get("id"), lsn)
                continue
            lsn = _lsn_titled(row.attrs["title"])
            found = FACT_ID.fullmatch(row.attrs.get("id", ""))
            assert found, (path, row.attrs.get("id"), lsn)
            assert int(found[1]) == lsn, (path, row.attrs.get("id"), lsn)
            by_lsn.setdefault(lsn, []).append(int(found[2]))
        for lsn, indices in by_lsn.items():
            assert len(set(indices)) == len(indices), (path, lsn, indices)
            if path == "/checks/hot" and len(indices) == 2:
                assert sorted(indices) == [0, 1], (lsn, indices)
                shared += 1
    assert shared, "no record with two facts on the check page"


def test_the_timeline_trim_deletes_each_row_by_its_own_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """PAGE_ROWS of 3: two newer facts push two rows out of the status
    page's live list. The delta deletes each by the id it was drawn with,
    `f-<lsn>-<index>` (by LSN alone, a record's second fact would stay),
    and the page patched by it is the fresh render. (The shard timeline
    lists one fact per LSN, so this pins the rule, not a collision.)"""
    monkeypatch.setattr(fragments, "PAGE_ROWS", 3)
    entries: tuple[AuditEntry, ...] = (config(1, "cpu@v1"), *(leader(lsn) for lsn in range(2, 7)))
    before = fold(*entries[:4])
    drawn = [
        n.attrs["id"]
        for n in tree(page_of(before)).walk()
        if n.attrs.get("id", "").startswith("f-")
    ]
    view, _ = folded(*entries)
    delta = delta_fragments(view, rows_after(entries, 4))
    deleted = re.findall(r'<li hx-swap-oob="delete" id="([^"]+)">', delta)
    assert deleted, deleted
    assert all(FACT_ID.fullmatch(i) for i in deleted), deleted
    assert set(deleted) <= set(drawn), (deleted, drawn)
    page = apply_swaps(page_of(before), delta)
    assert shown(page) == shown(page_of(view))


def test_every_banner_link_reaches_its_fact(board: Board) -> None:  # noqa: F811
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


class HalfBuggy(Check):
    """nanny with a bug: it raises on the value 0.5."""

    def __init__(self) -> None:
        super().__init__("nanny", TEMP, 0.9, independent_by=["host"])

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        event = entry.event
        if isinstance(event, SampleAppended) and event.sample.value == 0.5:
            raise ZeroDivisionError("bug in nanny")
        super().apply(entry)


def test_a_banner_links_to_its_fact_when_the_fact_is_not_its_records_first(tmp_path: Path) -> None:
    """hot and nanny on one series: 0.95 to 0.98 fire hot, then 0.5 resolves
    hot and crashes nanny. That sample's audit write holds hot's lifecycle
    edge and then its transition (both at the sample's LSN), and nanny's
    quarantine (at its own record's LSN, read here from the WAL) last: its
    index is read back from the file, and is not 0. The quarantine banner
    links to the quarantine, `/checks/nanny#f-<lsn>-<index>`, and the nanny
    page holds that row and no row of that LSN at a smaller index: a link
    to index 0 named an id the page does not hold."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot(), HalfBuggy()], Receipts(), lambda: WALL) as store:
        for i, value in enumerate((0.95, 0.96, 0.97, 0.98)):
            store.append(A, 1_000 * (i + 1), value)
        store.append(A, 5_000, 0.5)
        quarantined = next(
            r.lsn for r in log_of(store).replay(0) if isinstance(r.event, CheckQuarantined)
        )
    [index] = [
        i
        for written in audit_writes(data).values()
        for i, entry in enumerate(written)
        if isinstance(entry, CheckQuarantinedEntry)
    ]
    assert index > 0, "the quarantine is its write's first entry: nothing to prove"
    with open_live_shard(data, None) as live:
        while live.tick():
            pass
        status = answered(live, "GET", "/").body.decode()
        reply = answered(live, "GET", "/checks/nanny")
        assert reply.status == 200
        nanny_page = reply.body.decode()
    [banner] = [
        b
        for b in tree(status).by_id("problems").all(lambda n: n.attrs.get("data-problem"))
        if b.attrs["data-problem"] == "check_quarantined"
    ]
    [href] = [a.attrs["href"] for a in banner.all(lambda n: n.tag == "a" and "act" in n.classes())]
    assert href == f"/checks/nanny#f-{quarantined}-{index}", href
    rows = {n.attrs["id"]: n for n in tree(nanny_page).walk() if "id" in n.attrs}
    fragment = href.partition("#")[2]
    assert fragment in rows, (href, sorted(i for i in rows if i.startswith("f-")))
    assert "quarantine" in rows[fragment].text(), rows[fragment].text()
    for earlier in range(index):
        assert f"f-{quarantined}-{earlier}" not in rows, earlier


@contextlib.contextmanager
def _walked(data: Path) -> Iterator[LiveShard]:
    """The live shard over `data`, caught up."""
    with open_live_shard(data, None) as live:
        while live.tick():
            pass
        yield live


def _banner_links(live: LiveShard) -> list[str]:
    status = tree(answered(live, "GET", "/").body.decode())
    return [
        a.attrs["href"]
        for a in status.by_id("problems").all(lambda n: n.tag == "a" and "act" in n.classes())
    ]


def _lands(live: LiveShard, href: str) -> bool:
    """Whether `href`, followed from the status page as a browser does (its
    path and its query asked, its fragment looked for in the answer),
    reaches an element of the page it names."""
    parts = urllib.parse.urlsplit(urllib.parse.urljoin("/", href))
    target = parts.path + (f"?{parts.query}" if parts.query else "")
    reply = answered(live, "GET", target)
    if reply.status != 200:
        return False
    ids = {n.attrs["id"] for n in tree(reply.body.decode()).walk() if "id" in n.attrs}
    return parts.fragment in ids


class Once(Receipts):
    """Tells alice once, then the pager is down: a round that delivers its
    first notification and fails at its second."""

    def __init__(self) -> None:
        self.calls = 0

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        self.calls += 1
        if self.calls > 1:
            raise NotifierUnavailable("the pager went down")
        return super().notify(notification)


def test_a_delivery_banner_links_to_the_failure_of_a_round_that_sent_some_first(
    tmp_path: Path,
) -> None:
    """hot and warm fire on one sample: two notifications in one round. The
    first is delivered, the second fails. The delivery is reported and then the
    failure, each a write of its own in the audit, so the failure is the first
    entry of its write, at its own LSN (read here from the WAL). The banner
    links there, not to the delivery, and the status page holds it."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot(), warm()], Once(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failing = next(
            r.lsn for r in log_of(store).replay(0) if isinstance(r.event, DeliveryFailed)
        )
    with _walked(data) as live:
        [href] = _banner_links(live)
        assert href == f"#f-{failing}-0", href
        assert _lands(live, href), href


def test_a_delivery_banner_still_lands_after_a_page_of_newer_timeline_facts(tmp_path: Path) -> None:
    """The notifier is down from hot's first firing on, and the operator then
    drops more than PAGE_ROWS series: each drop a timeline fact newer than
    the failing delivery. The status page lists the timeline's newest
    PAGE_ROWS; the banner's link still lands on its fact, wherever the page
    it names keeps it.

    The quarantine banner's twin, its fact pushed to its check's second
    facts page, has no board today: no fact of a check's own can follow
    its open quarantine (a frozen check decides nothing; a new version or
    a removal ends the quarantine with it). This invariant holds it the
    day one can."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        for i in range(PAGE_ROWS + 10):
            host = {"__name__": "temp", "host": f"gone{i:03}"}
            store.append(host, 2_000 + i, 0.1)
            store.drop_series({"host": f"gone{i:03}"}, "the host was retired")
    with _walked(data) as live:
        links = _banner_links(live)
        assert len(links) == 1, links
        dangling = [href for href in links if not _lands(live, href)]
        assert not dangling, f"no element at {dangling} on the page each names"


def _drop_many(data: Path, notifier: Notifier, count: int, start: int = 0) -> None:
    """`count` series written and dropped: each drop a timeline fact."""
    with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
        for i in range(start, start + count):
            host = f"gone{i:03}"
            store.append({"__name__": "temp", "host": host}, 2_000 + i, 0.1)
            store.drop_series({"host": host}, "the host was retired")


def _dead_fragments(html: str) -> list[str]:
    """Each `href="#id"` of a page that names no element of it."""
    nodes = list(tree(html).walk())
    ids = {n.attrs["id"] for n in nodes if "id" in n.attrs}
    wanted = {n.attrs["href"][1:] for n in nodes if n.attrs.get("href", "").startswith("#")}
    return sorted(wanted - ids)


def test_a_live_status_page_keeps_its_banner_landing_as_drops_stream_in(tmp_path: Path) -> None:
    """A status page open during an outage (the notifier down since hot
    fired), patched by the stream while more than PAGE_ROWS drops come, each
    read after it lands (a live delta, not a catch-up's reset): after every
    delta its links to its own rows name rows it holds (the trim never
    leaves a dead `#f-…`), and the banner's link lands on its fact, on this
    page or on the page it names. At the end the patched page is a fresh
    render."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    options: LiveShard.Options = {"writes_per_poll": 1, "kept_deltas": 10_000, **page_renderers()}
    with open_live_shard(data, None, **options) as live:
        while live.tick():
            pass
        position, page = live.position, live.snapshot(page_of)[0]
        kinds, moved = [], set()
        with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
            for i in range(PAGE_ROWS + 15):
                host = f"gone{i:03}"
                store.append({"__name__": "temp", "host": host}, 2_000 + i, 0.1)
                store.drop_series({"host": host}, "the host was retired")
                more = True
                while more:
                    more = live.tick()
                    event = live.changes_after(position)
                    if event is None:
                        continue
                    kinds.append(event.kind)
                    page = apply_swaps(page, event.data)
                    position = live.position
                    assert not _dead_fragments(page), (i, _dead_fragments(page))
                    hrefs = [
                        a.attrs["href"]
                        for a in tree(page)
                        .by_id("problems")
                        .all(lambda n: n.tag == "a" and "act" in n.classes())
                    ]
                    assert len(hrefs) == 1, hrefs
                    [href] = hrefs
                    if not href.startswith("#"):
                        assert _lands(live, href), (i, href)
                        moved.add(href.partition("#")[0])
        assert kinds.count("delta") > PAGE_ROWS, kinds
        assert "reset" not in kinds, kinds
        assert moved, "the banner's fact never left the live list"
        assert shown(page) == shown(live.snapshot(page_of)[0])


def test_every_alert_card_link_lands_after_a_page_of_newer_timeline_facts(tmp_path: Path) -> None:
    """hot fires on a with the notifier down: the delivery fails. More than
    PAGE_ROWS drops follow, then hot fires on b, its decision waiting
    behind that failing delivery, a fact older than its episode, which its
    "who knows" card names. Every link of every open alert's cards, followed
    as a browser does, lands on an element of the page it names."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    _drop_many(data, Switch(up=False), PAGE_ROWS + 10)
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(B, 100_000, 0.95)
    with _walked(data) as live:
        status = tree(answered(live, "GET", "/").body.decode())
        alerts = sorted(
            {
                a.attrs["href"]
                for a in status.by_id("open-alerts").tagged("a")
                if a.attrs.get("href", "").startswith("/alerts/")
            }
        )
        assert len(alerts) == 2, alerts
        dangling, seen = [], 0
        for alert in alerts:
            reply = answered(live, "GET", alert)
            assert reply.status == 200, alert
            cards = tree(reply.body.decode()).all(lambda n: "card" in n.classes())
            for card in cards:
                for a in card.all(lambda n: n.tag == "a" and "href" in n.attrs):
                    href = urllib.parse.urljoin(alert, a.attrs["href"])
                    seen += 1
                    if not _lands(live, href):
                        dangling.append((alert, card.attrs.get("data-card"), a.attrs["href"]))
        assert seen
        assert not dangling, dangling


def test_a_delivery_banner_links_to_its_row_on_the_status_page_while_it_is_listed(
    tmp_path: Path,
) -> None:
    """The notifier is down from hot's first firing on, then a few drops
    come: the failing delivery is no longer the timeline's newest fact,
    but still among the status page's PAGE_ROWS. Its banner links to its
    row on that page (`#f-<lsn>-0`, the LSN read from the WAL), not to the
    timeline's own page."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failing = next(
            r.lsn for r in log_of(store).replay(0) if isinstance(r.event, DeliveryFailed)
        )
    _drop_many(data, Switch(up=False), 5)
    with _walked(data) as live:
        [href] = _banner_links(live)
        assert href == f"#f-{failing}-0", href
        assert _lands(live, href), href


def _card_links(live: LiveShard, alert: str) -> list[tuple[str, str]]:
    """Each link of an alert page's cards: (its card, its href as written)."""
    reply = answered(live, "GET", alert)
    assert reply.status == 200, alert
    return [
        (card.attrs["data-card"], a.attrs["href"])
        for card in tree(reply.body.decode()).all(lambda n: "card" in n.classes())
        for a in card.all(lambda n: n.tag == "a" and "href" in n.attrs)
    ]


def test_an_alert_pages_links_still_land_after_a_page_of_newer_timeline_facts(
    tmp_path: Path,
) -> None:
    """An alert page is evidence as of one LSN, and is kept open: a closed
    episode's page opens no stream, an open one only offers a reload. hot
    fires on a with the notifier down (the delivery fails); 5 drops follow,
    then hot fires on b, its decision waiting behind that failing delivery,
    which b's "who knows" card names. The alert pages are rendered then,
    while the failing delivery is still on the status page. Then more
    than PAGE_ROWS drops push it off. Every link of the pages as first
    rendered, followed as a browser does, still lands; b's names the
    failing delivery through the timeline's own page (`/timeline?before=
    <lsn + 1>`, which holds it however long the timeline grows), and no
    card links to a fact through the status page (`/#f-…`)."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        failing = next(
            r.lsn for r in log_of(store).replay(0) if isinstance(r.event, DeliveryFailed)
        )
    _drop_many(data, Switch(up=False), 5)
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(B, 100_000, 0.95)
    with _walked(data) as live:
        status = tree(answered(live, "GET", "/").body.decode())
        alerts = sorted(
            {
                a.attrs["href"]
                for a in status.by_id("open-alerts").tagged("a")
                if a.attrs.get("href", "").startswith("/alerts/")
            }
        )
        assert len(alerts) == 2, alerts
        rendered = {alert: _card_links(live, alert) for alert in alerts}
    _drop_many(data, Switch(up=False), PAGE_ROWS + 10, start=5)
    with _walked(data) as live:
        dangling = [
            (alert, card, href)
            for alert, links in rendered.items()
            for card, href in links
            if not _lands(live, urllib.parse.urljoin(alert, href))
        ]
    hrefs = [href for links in rendered.values() for _, href in links]
    assert hrefs
    assert not dangling, dangling
    assert f"/timeline?before={failing + 1}#f-{failing}-0" in hrefs, hrefs
    assert not [h for h in hrefs if h.startswith("/#")], hrefs


# Every reference within a page reaches its element.

URL_REF = re.compile(r"url\(\s*['\"]?#([^)'\"\s]+)")


def test_every_reference_within_a_page_reaches_an_element_on_it(board: Board) -> None:  # noqa: F811
    """On every page of the board (status, check, alert; each holds its wide
    and its phone layout): every `url(#id)`, in an attribute or a style, and
    every `href="#id"` names an element of that page. A row strip that
    fills a state with `url(#hatch-…)` and a page that never defines the
    pattern draws that state as nothing, with no error anywhere."""
    found: list[tuple[str, str]] = []
    seen = 0
    for path, html in board.by_path.items():
        nodes = list(tree(html).walk())
        ids = {n.attrs["id"] for n in nodes if "id" in n.attrs}
        wanted = set(URL_REF.findall(html))
        wanted |= {n.attrs["href"][1:] for n in nodes if n.attrs.get("href", "").startswith("#")}
        found.extend((path, ident) for ident in sorted(wanted - ids))
        seen += len(wanted)
    assert not found, "\n".join(map(str, found[:40]))
    assert seen
