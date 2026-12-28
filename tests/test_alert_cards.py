"""What an alert page's cards and its definitions say, in the cases the
board does not reach: a delivery's evidence landing on the strip, an episode
closed on the wall clock or by a removal.

Each expected value is worked out from the evidence (the facts and their
LSNs), never read from the page under test.
"""

from pathlib import Path

from gregoreo.query.application.alert_page import episode_page
from gregoreo.query.application.evidence import evidence
from gregoreo.query.application.page_parts import alert_href
from tests.alert_diagrams import every
from tests.board_tools import Node, one, tree
from tests.explain_store import WALL, A, B, Receipts, hot
from tests.stores import open_disk_store
from tests.test_evidence import explored
from tests.test_fragments import CHART
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)


def _card(page: Node, name: str) -> Node:
    card: Node = one(page.having("data-card", name), f"{name} cards")
    return card


def _evidence_link(card: Node) -> Node:
    [link] = [a for a in card.tagged("a") if "LSN" in a.text()]
    return link


def test_a_delivery_the_episode_timeline_does_not_list_is_evidenced_on_the_strip(
    board: Board,  # noqa: F811
) -> None:
    """Who knows rests on the newest delivery, which has no row in the episode
    timeline: its evidence link lands on the page's own time strip, where
    the delivery's icon names its LSN, never on the status page's shard
    timeline, which pages it out once 50 newer facts arrive.
    A fact older than the episode (a failing delivery its decisions wait
    behind) is in neither, and goes to the timeline's own page from just
    above it down (`/timeline?before=<lsn + 1>#f-<lsn>-0`, its record's
    first fact), which holds it however many newer facts arrive."""
    strip = elsewhere = 0
    for alert in board.alerts:
        e = alert["evidence"]
        page = tree(alert["html"])
        here = alert_href(alert["check"], e["group_key"], e["opened"]["lsn"])
        blocked = e["blocked_by"]
        told = max((d["lsn"] for d in e["deliveries"]), default=None)
        fact = blocked["fact"] if blocked is not None else told
        if fact is None or fact in {f["lsn"] for f in e["facts"]}:
            continue
        href = _evidence_link(_card(page, "who-knows")).attrs["href"]
        if any(d["lsn"] == fact for d in e["deliveries"]):
            assert href == f"{here}#strip", (alert["check"], fact, href)
            assert page.by_id("strip") is not None
            strip += 1
        else:
            assert href == f"/timeline?before={fact + 1}#f-{fact}-0", (alert["check"], fact, href)
            elsewhere += 1
    assert strip, (strip, elsewhere)
    assert elsewhere, (strip, elsewhere)


def _status_says_no_duration(page: Node, what: str) -> None:
    status = _card(page, "status")
    assert status.having("data-span") == [], what
    assert "lasted" not in status.text(), (what, status.text())
    clocks = [t.attrs.get("data-clock") for t in status.tagged("time")]
    assert "data" not in clocks, (what, clocks)


def test_an_episode_closed_on_the_wall_clock_says_no_duration(tmp_path: Path) -> None:
    """Closed by a drop, whose closing is stamped on the wall clock: the
    status card says when, on the wall clock, and no "lasted": a data time
    and a wall time cannot be subtracted."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
        assert opened is not None
        store.append(B, 1_000, 0.1)
        store.drop_series({"host": "a"}, "decommissioned")
    with explored(data) as explorer:
        [episode] = explorer.view.episodes("hot")
        found = evidence(explorer.view, "hot", episode.group_key, opened, explorer.definition)
        assert found is not None
    assert found["closed"] is not None, found["closed"]
    assert found["closed"]["clock"] == "wall", found["closed"]
    page = tree(episode_page(found, CHART, samples=every(CHART["points"]), unsent=(), places={}))
    _status_says_no_duration(page, "a drop")
    [closing] = _card(page, "status").tagged("time")
    assert closing.attrs.get("data-clock") == "wall", closing.attrs


def test_an_episode_closed_by_a_removal_says_no_duration(tmp_path: Path) -> None:
    """Closed by a removal, whose time is the wall's, as a drop's: nothing to subtract."""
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
    assert found["closed"] is not None, found["closed"]
    assert (found["closed"]["clock"], found["closed"]["at"]) == ("wall", WALL), found["closed"]
    _status_says_no_duration(
        tree(episode_page(found, CHART, samples=every(CHART["points"]), unsent=(), places={})),
        "a removal",
    )
