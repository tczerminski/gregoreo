"""The timeline's own page, `/timeline?before=LSN`: the shard timeline from
the newest fact below an LSN down, a page of `PAGE_ROWS` at a time, with the
button for the next older page. A banner links there once its fact has left
the status page's newest rows.

- **Rows.** Strictly below `before`, newest first, at most PAGE_ROWS; each
  row's id `f-<lsn>-<index>`.
- **The page.** Its "older facts" button when older facts remain, the path
  back to the status page (`/`), and the header saying the LSN it is as of.
  The log's newest sample time as the body's `data-newest`, as the status
  page carries it: the day its moments are dated against. With no fact
  below `before`, words that say so.
- **A bad `before`.** Not a number (letters, empty, a sign, a leading zero,
  a fraction, more digits than an LSN has): the bad-address page, an HTML
  400 with a way back, as a malformed page number on a check's page. The
  page's own links write `before`, so its refusal is a page.

Expected values come from the board built here: the LSNs of its drops,
read from the WAL the store wrote.
"""

import re
import urllib.parse
from os import PathLike
from pathlib import Path

import pytest

from gregoreo.facts.domain import SeriesDropped
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.query import open_live_shard
from gregoreo.query.adapters.http.query_http import Reply
from gregoreo.query.application.page_parts import PAGE_ROWS
from tests.board_tools import Node, tree
from tests.explain_store import WALL, Receipts, hot
from tests.page_tools import answered
from tests.stores import log_of, open_disk_store

FACT_ID = re.compile(r"f-(\d+)-(\d+)")
DROPS = PAGE_ROWS + 15


@pytest.fixture(scope="module")
def dropped(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, list[int]]:
    """DROPS series written and dropped, each drop a timeline fact: the
    data directory and the drops' LSNs, oldest first."""
    data = tmp_path_factory.mktemp("timeline") / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for i in range(DROPS):
            store.append({"__name__": "temp", "host": f"gone{i:03}"}, 1_000 + i, 0.1)
            store.drop_series({"host": f"gone{i:03}"}, "the host was retired")
        lsns = [r.lsn for r in log_of(store).replay(0) if isinstance(r.event, SeriesDropped)]
    assert len(lsns) == DROPS
    return data, lsns


def get(data: str | PathLike[str], target: str) -> Reply:
    with open_live_shard(data, None) as live:
        while live.tick():
            pass
        return answered(live, "GET", target)


def page(data: Path, before: int) -> Node:
    reply = get(data, f"/timeline?before={before}")
    assert reply.status == 200, (before, reply.status, reply.body[:200])
    assert reply.content_type == "text/html; charset=utf-8", reply.content_type
    return tree(reply.body.decode())


def rows(doc: Node) -> list[tuple[int, int]]:
    """The timeline's rows, in order: (LSN, index) from each row's id."""
    found = doc.by_id("timeline-rows").all(
        lambda n: n.tag == "li" and FACT_ID.fullmatch(n.attrs.get("id", ""))
    )
    return [_fact_id(n.attrs["id"]) for n in found]


def _fact_id(text: str) -> tuple[int, int]:
    """A fact row's id, `f-<lsn>-<index>`, as (LSN, index)."""
    found = FACT_ID.fullmatch(text)
    assert found is not None, text
    return int(found[1]), int(found[2])


@pytest.mark.parametrize("where", ["past the newest", "inside", "at a drop", "near the oldest"])
def test_the_rows_are_strictly_below_before_newest_first_a_page_at_most(
    dropped: tuple[Path, list[int]], where: str
) -> None:
    data, lsns = dropped
    before = {
        "past the newest": lsns[-1] + 1,
        "inside": lsns[DROPS // 2] + 1,
        "at a drop": lsns[PAGE_ROWS + 5],
        "near the oldest": lsns[3],
    }[where]
    want = sorted((lsn for lsn in lsns if lsn < before), reverse=True)[:PAGE_ROWS]
    shown = rows(page(data, before))
    assert [lsn for lsn, _ in shown] == want, (where, before, shown[:5], want[:5])


def test_each_row_id_is_its_lsn_and_its_place_in_its_write(dropped: tuple[Path, list[int]]) -> None:
    data, lsns = dropped
    doc = page(data, lsns[-1] + 1)
    ids = [
        n.attrs["id"]
        for n in doc.by_id("timeline-rows").all(lambda n: n.tag == "li" and "id" in n.attrs)
    ]
    assert ids, ids[:5]
    assert all(FACT_ID.fullmatch(i) for i in ids), ids[:5]
    assert len(set(ids)) == len(ids)
    for row in doc.by_id("timeline-rows").all(lambda n: n.tag == "li" and "id" in n.attrs):
        said = re.match(r"LSN (\d+)", row.attrs.get("title", ""))
        assert said, row.attrs
        assert int(said[1]) == _fact_id(row.attrs["id"])[0], row.attrs


def test_the_older_facts_button_shows_while_older_facts_remain(
    dropped: tuple[Path, list[int]],
) -> None:
    """From the newest down, PAGE_ROWS rows and the button for the rest; it
    asks for the rows below the page's oldest. From near the oldest, every
    row fits, and no button is left to press."""
    data, lsns = dropped
    doc = page(data, lsns[-1] + 1)
    [button] = doc.by_id("timeline-more").tagged("button")
    assert "older facts" in button.text(), button.text()
    asked = urllib.parse.urlsplit(button.attrs["hx-get"])
    oldest_shown = rows(doc)[-1][0]
    assert urllib.parse.parse_qs(asked.query) == {"before": [str(oldest_shown)]}, asked
    assert not page(data, lsns[3]).by_id("timeline-more").tagged("button")


def test_the_page_leads_back_to_the_status_page_and_says_its_lsn(
    dropped: tuple[Path, list[int]],
) -> None:
    data, lsns = dropped
    doc = page(data, lsns[-1] + 1)
    crumbs = doc.all(lambda n: n.tag == "nav" and n.attrs.get("aria-label") == "breadcrumb")
    assert crumbs, "no path"
    assert crumbs[0].all(lambda n: n.tag == "a" and n.attrs.get("href") == "/"), "no way back"
    said = " ".join(doc.tagged("header")[0].text().split())
    assert f"as of LSN {lsns[-1]}" in said, said


def test_the_heading_names_the_facts_the_timeline_holds(
    dropped: tuple[Path, list[int]],
) -> None:
    data, lsns = dropped
    [heading] = page(data, lsns[-1] + 1).by_id("timeline").tagged("h2")
    assert heading.attrs["title"] == (
        "the facts of no one check or alert: drops, retention, compaction, scraping leaders,"
        " delivery trouble, configs that change no check; a check's and an alert's facts are"
        " on their pages"
    )


@pytest.mark.parametrize("kind", ["scrapers_config_applied", "scraping_leader_changed"])
def test_a_scraping_fact_wears_the_server_icon(tmp_path: Path, kind: str) -> None:
    data = tmp_path / "data"
    with open_disk_store(
        data, [hot()], Receipts(), lambda: WALL, scrapers=ScrapersConfig()
    ) as store:
        sent = {"__name__": "temp", "gregoreo_cluster": "eu", "__replica__": "a"}
        lsn = store.append(sent, 1_000, 0.1)
    assert lsn is not None
    [row] = page(data, lsn + 1).by_id("timeline-rows").all(lambda n: f"k-{kind}" in n.classes())
    [said] = row.all(lambda n: "w" in n.classes())  # beside its words, not its clock's icon
    icons = [use.attrs["href"].rpartition("#")[2] for use in said.tagged("use")]
    assert icons == ["server"]


@pytest.mark.parametrize("value", ["abc", "", "-1", "01", "1.5", "+2", "9" * 30])
def test_a_malformed_before_is_the_bad_address_page(
    dropped: tuple[Path, list[int]], value: str
) -> None:
    data, _ = dropped
    reply = get(data, f"/timeline?before={urllib.parse.quote(value)}")
    assert reply.status == 400, (value, reply.status)
    assert reply.content_type == "text/html; charset=utf-8", (value, reply.content_type)
    assert re.search(r'<a\s[^>]*href="/', reply.body.decode()), value


def test_the_page_carries_the_logs_newest_sample_as_its_day(
    dropped: tuple[Path, list[int]],
) -> None:
    """The status page's `data-newest` (the log's newest sample time) is the
    day zone.js dates each moment against; the timeline's own page, the
    same rows, carries the same: the drops' samples' newest time."""
    data, lsns = dropped
    [body] = page(data, lsns[-1] + 1).tagged("body")
    assert body.attrs.get("data-newest") == str(1_000 + DROPS - 1), body.attrs


@pytest.mark.parametrize("where", ["1", "the oldest drop"])
def test_an_empty_page_says_there_are_no_facts_below_its_lsn(
    dropped: tuple[Path, list[int]], where: str
) -> None:
    """No timeline fact lies below the first drop (the board's only other
    facts are hot's config and samples, which are not on it): the page
    says so, in words."""
    data, lsns = dropped
    before = {"1": 1, "the oldest drop": lsns[0]}[where]
    doc = page(data, before)
    assert rows(doc) == []
    said = " ".join(doc.by_id("timeline").text().split())
    assert f"no facts below LSN {before}" in said, said
