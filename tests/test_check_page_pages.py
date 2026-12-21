"""The check page's lists that grow with history, its series, its episodes
and its own facts: what is open comes first, and each list is served a page
of `PAGE_ROWS` rows at a time. Its definitions grow only with its config's
versions and are not paged.

- **Order.** Series: those with an open alert first, then the rest by their
  last change, newest first (ties by group key). Episodes: open ones first,
  then closed ones by their closing, newest first, across every series. A
  series that fires now sat below every quiet one that fired before it.
- **Pages.** Each list is paged on the server, `PAGE_ROWS` rows a page, the
  page in the URL (`series_page`, `episodes_page`, counted from 1), so a link
  reproduces it. The pages walk the open rows first. A page past the end
  is an HTML 404 and a malformed page an HTML 400, each with a way back.
  A list always has at least one page: `max(1, ceil(rows / PAGE_ROWS))`.
- **What the page says.** The headers count the whole list (`series · N`,
  `episodes · N`); a rows line says which rows show (`1–50 of 51`, or
  `0 rows` beside the empty list's words); a pager (`nav.pager`) is always
  there, `page P of Q`, between its two ends: a link `rel="prev"` first and
  `rel="next"` last, each to its list's own section (`#series`,
  `#episodes`, `#audit`), so the reader lands on the list they paged and
  not at the top of the page. An end with nowhere to go is a
  `<span aria-disabled="true">` in the link's place: an `<a>` without
  `href` is no link (Lighthouse's crawlable anchors), and the span keeps
  the pager's parts where they are.
- **Bad pages.** A page number past the end is a 404, whatever its length:
  a number of 20 digits is a page past the end too, not a malformed one,
  and gets the same answer.
- **Cost.** A page draws at most `PAGE_ROWS` rows, and so at most that many
  history strips, whatever the number of series.

Every expected value comes from the boards built here: their hosts, the
times their samples were written at and the LSNs the store answered.
"""

import math
import re
import urllib.parse
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query import open_live_shard
from gregoreo.query.adapters.http.query_http import Reply
from gregoreo.query.application import pages, row_strips
from gregoreo.query.application.fragments import PAGE_ROWS
from tests.board_tools import Node, tree
from tests.explain_store import WALL, Receipts, hot
from tests.page_tools import answered
from tests.stores import open_disk_store

SERIES_PAGE = "series_page"
EPISODES_PAGE = "episodes_page"
LISTS = (("series", SERIES_PAGE), ("episodes", EPISODES_PAGE))
HOST = re.compile(r"s\d{3}")


def temp(host: str) -> dict[str, Any]:
    return {"__name__": "temp", "host": host}


class Board:
    """A store with one check, hot (> 0.9 per host), and what was written:
    for each host, its episodes as (opening LSN, opened at, closed at or
    None), and each series' last change (its last edge's data time)."""

    def __init__(self, data: Path) -> None:
        self.data = data
        self.episodes: dict[str, list[tuple[int, int, int | None]]] = {}

    def last_change(self, host: str) -> int:
        return max(max(o, c or 0) for _, o, c in self.episodes[host])

    def open(self, host: str) -> bool:
        return any(c is None for _, _, c in self.episodes[host])


def build(data: Path, script: list[tuple[str, int, float]]) -> Board:
    """Writes `script` (host, data time, value), in its order; a value over
    0.9 on a quiet series opens an episode, under it on a firing one closes
    it."""
    board = Board(data)
    firing: dict[str, bool] = {}
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(temp("quiet"), 0, 0.1)  # the check is known with no series
        for host, at, value in script:
            lsn = store.append(temp(host), at, value)
            assert lsn is not None
            episodes = board.episodes.setdefault(host, [])
            if value > 0.9 and not firing.get(host):
                episodes.append((lsn, at, None))
            elif value <= 0.9 and firing.get(host):
                opened_lsn, opened_at, _ = episodes[-1]
                episodes[-1] = (opened_lsn, opened_at, at)
            firing[host] = value > 0.9
    board.episodes = {h: e for h, e in board.episodes.items() if e}
    return board


def many(data: Path, opened: int, closed: int) -> Board:
    """`closed` series that fired and resolved, then `opened` that fire and
    stay open: one episode each, every edge at its own time."""
    script = []
    for i in range(closed):
        script += [(f"s{i:03}", 1_000 * (i + 1), 0.95), (f"s{i:03}", 500_000 + 1_000 * i, 0.1)]
    for j in range(opened):
        script.append((f"s{closed + j:03}", 1_000_000 + 1_000 * j, 0.95))
    script.sort(key=lambda step: step[1])
    return build(data, script)


def get(board: Board, target: str) -> Reply:
    """The answer to `target` as a browser asks it: without its fragment,
    which never leaves the browser."""
    with open_live_shard(board.data, None) as live:
        while live.tick():
            pass
        return answered(live, "GET", target.partition("#")[0])


def page(board: Board, **query: int) -> tuple[Any, ...]:
    """The check page at `query`: its tree and its HTML."""
    target = "/checks/hot" + ("?" + urllib.parse.urlencode(query) if query else "")
    reply = get(board, target)
    assert reply.status == 200, (target, reply.status, reply.body[:200])
    html = reply.body.decode()
    return tree(html), html


def section(doc: Node, name: str) -> Node:
    return doc.by_id(name)


def series_hosts(doc: Node) -> list[str]:
    rows = section(doc, "series").all(lambda n: n.tag == "li" and "data-group" in n.attrs)
    hosts = []
    for n in rows:
        found = HOST.search(n.attrs["title"])
        assert found is not None, n.attrs
        hosts.append(found.group())
    return hosts


def episode_lsns(doc: Node) -> list[int]:
    found = section(doc, "episodes").all(lambda n: "data-episode" in n.attrs)
    return [int(n.attrs["data-episode"]) for n in found]


def pager(doc: Node, name: str) -> Node:
    found = section(doc, name).all(lambda n: n.tag == "nav" and "pager" in n.classes())
    assert len(found) == 1, f"{name}: {len(found)} pagers"
    return found[0]


def link(nav: Node, rel: str) -> Node:
    """A pager's end: its first element (previous) or its last (next)."""
    ends = [child for child in nav.children if isinstance(child, Node)]
    return ends[0] if rel == "prev" else ends[-1]


def enabled(end: Node, rel: str, name: str) -> None:
    """A link to the list's page next door, landing on the list's section."""
    assert end.tag == "a", (name, rel, end.tag, end.attrs)
    assert end.attrs.get("rel") == rel, (name, rel, end.tag, end.attrs)
    assert "aria-disabled" not in end.attrs, (name, rel, end.attrs)
    assert end.attrs.get("href", "").endswith(f"#{name}"), (name, rel, end.attrs)


def disabled(end: Node, rel: str, name: str) -> None:
    """Nowhere to go: a span in the link's place, not an `<a>` with no href."""
    assert end.tag == "span", (name, rel, end.tag, end.attrs)
    assert end.attrs.get("aria-disabled") == "true", (name, rel, end.attrs)
    assert "href" not in end.attrs, (name, rel, end.attrs)


def pages_of(rows: int) -> int:
    return max(1, math.ceil(rows / PAGE_ROWS))


def expected_series(board: Board) -> list[str]:
    """Open first, then the rest by last change, newest first. Among the
    open ones the boards here give no order to rely on but the same rule."""
    return sorted(board.episodes, key=lambda h: (not board.open(h), -board.last_change(h)))


def expected_episodes(board: Board) -> tuple[set[int], list[int]]:
    """The open episodes (any order) and then the closed ones by closing,
    newest first."""
    every = [e for episodes in board.episodes.values() for e in episodes]
    opened = {lsn for lsn, _, c in every if c is None}
    closed = [lsn for lsn, _, c in sorted(every, key=lambda e: -(e[2] or 0)) if c is not None]
    return opened, closed


# Order: what is open comes first.


@pytest.fixture(scope="module")
def ordered(tmp_path_factory: pytest.TempPathFactory) -> Board:
    """s000 to s003 fire and resolve at their own times (s003 twice); s005
    fires early and stays open; s004, the series created last, fires and
    stays open."""
    script = [
        ("s000", 1_000, 0.95),
        ("s001", 2_000, 0.95),
        ("s002", 3_000, 0.95),
        ("s003", 4_000, 0.95),
        ("s005", 5_000, 0.95),
        ("s002", 40_000, 0.1),
        ("s000", 50_000, 0.1),
        ("s003", 55_000, 0.1),
        ("s001", 60_000, 0.1),
        ("s003", 70_000, 0.95),
        ("s003", 80_000, 0.1),
        ("s004", 90_000, 0.95),
    ]
    return build(tmp_path_factory.mktemp("ordered") / "data", script)


def test_a_series_that_fires_created_last_is_the_first_row(ordered: Board) -> None:
    doc, _ = page(ordered)
    hosts = series_hosts(doc)
    assert hosts[0] == "s004", hosts
    assert set(hosts[:2]) == {"s004", "s005"}, hosts
    assert hosts[2:] == ["s003", "s001", "s000", "s002"], hosts


def test_episodes_open_first_then_closed_by_their_closing_newest_first(ordered: Board) -> None:
    doc, _ = page(ordered)
    opened, closed = expected_episodes(ordered)
    lsns = episode_lsns(doc)
    assert set(lsns[: len(opened)]) == opened, lsns
    assert lsns[len(opened) :] == closed, lsns


def test_closed_episodes_follow_their_closings_lsn_not_its_time(tmp_path: Path) -> None:
    """s000 fires, then the operator drops it: its episode closes at the
    drop, on the wall clock (WALL, far after any sample time here). Then
    s001 fires and resolves by its samples, at data times under WALL, at
    LSNs after the drop's. Newest first by the closing's LSN: s001's
    episode, then s000's. By the closing's time they would swap: clocks do
    not compare, the log's order does."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(temp("quiet"), 0, 0.1)
        dropped = store.append(temp("s000"), 1_000, 0.95)
        store.drop_series({"host": "s000"}, "the host was retired")
        resolved = store.append(temp("s001"), 2_000, 0.95)
        store.append(temp("s001"), 3_000, 0.1)
    doc, _ = page(Board(data))
    assert episode_lsns(doc) == [resolved, dropped]


def test_series_with_the_same_last_change_follow_their_group_key(tmp_path: Path) -> None:
    """Ties are broken by the group key, so a page's rows never trade places
    between two renders."""
    board = build(
        tmp_path / "data",
        [(h, 1_000, 0.95) for h in ("s002", "s000", "s001")]
        + [(h, 2_000, 0.1) for h in ("s001", "s002", "s000")],
    )
    doc, _ = page(board)
    rows = section(doc, "series").all(lambda n: n.tag == "li" and "data-group" in n.attrs)
    keys = [n.attrs["data-group"] for n in rows]
    assert keys == sorted(keys), [(n.attrs["data-group"], n.attrs["title"]) for n in rows]


# Pages, at the boundaries: 0, 1, PAGE_ROWS and PAGE_ROWS + 1 rows.

SIZES = (0, 1, PAGE_ROWS, PAGE_ROWS + 1)


@pytest.fixture(scope="module", params=SIZES, ids=lambda n: f"{n} rows")
def sized(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Board:
    """`n` series, one closed episode each (so `n` episodes)."""
    n = request.param
    return many(tmp_path_factory.mktemp(f"rows{n}") / "data", 0, n)


def rows_line(total: int, number: int) -> str:
    if total == 0:
        return "0 rows"
    first = (number - 1) * PAGE_ROWS + 1
    return f"{first}–{min(number * PAGE_ROWS, total)} of {total}"


def test_the_headers_count_the_whole_list_and_the_rows_line_the_page(sized: Board) -> None:
    total = len(sized.episodes)
    doc, _ = page(sized)
    for name, _ in LISTS:
        heading = section(doc, name).tagged("h2")[0].text()
        assert heading.split("·")[-1].strip() == str(total), heading
        said = " ".join(section(doc, name).text().split())
        assert rows_line(total, 1) in said, (name, said)


def test_the_pager_is_always_there_and_its_ends_are_disabled(sized: Board) -> None:
    """`page 1 of 1` with one page, never `0 of 0`; at the first page there
    is no previous one, and at the last no next one."""
    total = len(sized.episodes)
    last = pages_of(total)
    for number in range(1, last + 1):
        doc, _ = page(sized, **{SERIES_PAGE: number, EPISODES_PAGE: number})
        for name, _ in LISTS:
            nav = pager(doc, name)
            assert f"page {number} of {last}" in " ".join(nav.text().split()), nav.text()
            for rel, end in (("prev", 1), ("next", last)):
                (disabled if number == end else enabled)(link(nav, rel), rel, name)


def test_an_empty_list_says_no_rows_beside_its_empty_words(tmp_path: Path) -> None:
    board = many(tmp_path / "data", 0, 0)
    doc, _ = page(board)
    for name, _ in LISTS:
        said = " ".join(section(doc, name).text().split())
        assert "0 rows" in said, said
        assert section(doc, name).all(lambda n: "data-empty" in n.attrs), said
        assert "page 1 of 1" in " ".join(pager(doc, name).text().split())


def test_each_page_holds_its_rows_and_the_pages_hold_every_row_once(sized: Board) -> None:
    total = len(sized.episodes)
    seen_hosts, seen_lsns = [], []
    for number in range(1, pages_of(total) + 1):
        doc, _ = page(sized, **{SERIES_PAGE: number, EPISODES_PAGE: number})
        hosts, lsns = series_hosts(doc), episode_lsns(doc)
        want = min(PAGE_ROWS, total - (number - 1) * PAGE_ROWS)
        assert (len(hosts), len(lsns)) == (want, want), (number, len(hosts), len(lsns))
        seen_hosts += hosts
        seen_lsns += lsns
    assert seen_hosts == expected_series(sized)
    assert seen_lsns == expected_episodes(sized)[1]


def test_a_page_past_the_end_is_an_html_404_with_a_way_back(sized: Board) -> None:
    past = pages_of(len(sized.episodes)) + 1
    for _, parameter in LISTS:
        reply = get(sized, f"/checks/hot?{parameter}={past}")
        assert reply.status == 404, (parameter, past, reply.status)
        assert reply.content_type == "text/html; charset=utf-8", reply.content_type
        assert re.search(r'<a\s[^>]*href="/', reply.body.decode())
        said = tree(reply.body.decode()).text()
        assert "the lists of check 'hot'" in said, said
        assert "'hot''s" not in said, said


@pytest.mark.parametrize(
    "digits",
    ["9" * 19, "9" * 20, "1" + "0" * 19, "9" * 30, "9" * 4301],
    ids=lambda d: f"{len(d)} digits from {d[0]}",
)
def test_a_page_number_of_any_length_past_the_end_is_that_404(ordered: Board, digits: str) -> None:
    """A page number is a page or one past the end, however many digits it
    has: one rule, the same answer as the first page past the end. Not a
    400 saying "a page is a number from 1", which the number given is, and
    not an error from 4301 digits on, where Python's int() refuses a
    decimal string (its 4300-digit limit)."""
    for _, parameter in (*LISTS, ("audit", FACTS_PAGE)):
        past = get(ordered, f"/checks/hot?{parameter}=2")
        assert past.status == 404, (parameter, past.status)
        reply = get(ordered, f"/checks/hot?{parameter}={digits}")
        assert (reply.status, reply.content_type) == (past.status, past.content_type), parameter
        assert reply.body == past.body, (parameter, digits)


@pytest.mark.parametrize("value", ["0", "-1", "01", "x", "", "1.5"])
def test_a_malformed_page_is_an_html_400_with_a_way_back(ordered: Board, value: str) -> None:
    for _, parameter in LISTS:
        reply = get(ordered, f"/checks/hot?{parameter}={urllib.parse.quote(value)}")
        assert reply.status == 400, (parameter, value, reply.status)
        assert reply.content_type == "text/html; charset=utf-8", reply.content_type
        assert re.search(r'<a\s[^>]*href="/', reply.body.decode())


# Open rows walk first, across pages; a link reproduces its page.


@pytest.fixture(scope="module")
def crowded(tmp_path_factory: pytest.TempPathFactory) -> Board:
    """PAGE_ROWS + 10 series open and 10 closed: the second page starts with
    the last open ones."""
    return many(tmp_path_factory.mktemp("crowded") / "data", PAGE_ROWS + 10, 10)


def test_the_pages_walk_the_open_rows_before_the_closed_ones(crowded: Board) -> None:
    want = expected_series(crowded)
    opened, closed = expected_episodes(crowded)
    first, _ = page(crowded)
    second, _ = page(crowded, **{SERIES_PAGE: 2, EPISODES_PAGE: 2})
    hosts = series_hosts(first) + series_hosts(second)
    assert all(crowded.open(h) for h in hosts[: len(opened)]), hosts
    assert hosts[len(opened) :] == want[len(opened) :], hosts
    lsns = episode_lsns(first) + episode_lsns(second)
    assert set(lsns[: len(opened)]) == opened
    assert lsns[len(opened) :] == closed


def test_a_pagers_links_reproduce_their_page_and_keep_the_other_lists(crowded: Board) -> None:
    """Next from page 1 of the series, with the episodes at page 2: the
    link's page shows the series' second page and the episodes' second
    page still; its previous link leads back to the first."""
    doc, _ = page(crowded, **{EPISODES_PAGE: 2})
    # Each link lands on its own list, not at the top of the page.
    enabled(link(pager(doc, "series"), "next"), "next", "series")
    enabled(link(pager(doc, "episodes"), "prev"), "prev", "episodes")
    href = link(pager(doc, "series"), "next").attrs["href"]
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(href).query)
    assert query.get(SERIES_PAGE) == ["2"], href
    assert query.get(EPISODES_PAGE) == ["2"], href
    reply = get(crowded, href)
    assert reply.status == 200, href
    then = tree(reply.body.decode())
    assert "page 2 of 2" in " ".join(pager(then, "series").text().split())
    assert "page 2 of 2" in " ".join(pager(then, "episodes").text().split())
    back = link(pager(then, "series"), "prev").attrs["href"]
    again = tree(get(crowded, back).body.decode())
    assert series_hosts(again) == series_hosts(page(crowded)[0])


# Cost: a page draws at most PAGE_ROWS rows, whatever the list.


@pytest.mark.parametrize(("opened", "closed"), [(PAGE_ROWS + 10, 10), (0, PAGE_ROWS + 1)])
def test_a_page_draws_at_most_page_rows_rows_and_strips(
    opened: int,
    closed: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    board = (
        request.getfixturevalue("crowded") if opened else many(tmp_path / "data", opened, closed)
    )
    drawn = []
    strip = row_strips.row_strip

    def counted(*args: Any, **kwargs: Any) -> str:
        drawn.append(1)
        return strip(*args, **kwargs)

    monkeypatch.setattr(pages, "row_strip", counted)
    doc, _ = page(board)
    assert len(series_hosts(doc)) <= PAGE_ROWS
    assert len(episode_lsns(doc)) <= PAGE_ROWS
    assert len(drawn) <= PAGE_ROWS, f"{len(drawn)} strips drawn for {len(board.episodes)} series"


# The check's own facts: paged like the other lists (`facts_page`), newest
# first. Its definitions are not: they grow only with the check's own
# config versions, a handful.

FACTS_PAGE = "facts_page"
CHANGES = PAGE_ROWS + 10
"""Config changes of the facts board: each is at least one fact of the
check's (its config applied), so its facts fill more than a page."""


@pytest.fixture(scope="module")
def versioned(tmp_path_factory: pytest.TempPathFactory) -> Board:
    """hot opened CHANGES times, each with its own threshold, a quiet sample
    in between: CHANGES definitions and more than PAGE_ROWS facts."""
    data = tmp_path_factory.mktemp("versioned") / "data"
    for i in range(CHANGES):
        check = hot(0.9 + i / 10_000)

        def clock(i: int = i) -> int:
            return WALL + i

        with open_disk_store(data, [check], Receipts(), clock) as store:
            store.append(temp("quiet"), i, 0.1)
    return Board(data)


def fact_ids(doc: Node) -> list[str]:
    """The ids of the facts' rows, in order: `f-<lsn>-<index>`, one per fact
    (a config change writes two facts at one LSN)."""
    found = section(doc, "audit").all(
        lambda n: n.tag == "li" and n.attrs.get("id", "").startswith("f-")
    )
    return [n.attrs["id"] for n in found]


def lsn_of(ident: str) -> int:
    return int(ident.split("-")[1])


def total_of(doc: Node, name: str) -> int:
    return int(section(doc, name).tagged("h2")[0].text().split("·")[-1])


def test_the_facts_are_paged_newest_first_each_once(versioned: Board) -> None:
    doc, _ = page(versioned)
    total = total_of(doc, "audit")
    assert total >= CHANGES, total
    last = pages_of(total)
    seen = []
    for number in range(1, last + 1):
        doc, _ = page(versioned, **{FACTS_PAGE: number})
        rows = fact_ids(doc)
        assert len(rows) == min(PAGE_ROWS, total - (number - 1) * PAGE_ROWS), (number, len(rows))
        assert total_of(doc, "audit") == total
        said = " ".join(section(doc, "audit").text().split())
        assert rows_line(total, number) in said, said
        nav = pager(doc, "audit")
        assert f"page {number} of {last}" in " ".join(nav.text().split()), nav.text()
        for rel, end in (("prev", 1), ("next", last)):
            (disabled if number == end else enabled)(link(nav, rel), rel, "audit")
        seen += rows
    # Every fact once: its row counted, not its LSN, which it may share.
    assert len(seen) == total == len(set(seen)), (len(seen), total)
    lsns = [lsn_of(i) for i in seen]
    assert lsns == sorted(lsns, reverse=True), lsns[:10]


def test_a_facts_link_reproduces_its_page_and_keeps_the_other_lists(versioned: Board) -> None:
    doc, _ = page(versioned, **{SERIES_PAGE: 1, EPISODES_PAGE: 1})
    enabled(link(pager(doc, "audit"), "next"), "next", "audit")
    href = link(pager(doc, "audit"), "next").attrs["href"]
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(href).query)
    assert query.get(FACTS_PAGE) == ["2"], href
    assert query.get(SERIES_PAGE) == ["1"], href
    assert query.get(EPISODES_PAGE) == ["1"], href
    then = tree(get(versioned, href).body.decode())
    assert fact_ids(then) == fact_ids(page(versioned, **{FACTS_PAGE: 2})[0])
    # And the other lists' links keep the facts' page.
    for name in ("series", "episodes"):
        for rel in ("prev", "next"):
            a = link(pager(then, name), rel)
            if "href" in a.attrs:
                kept = urllib.parse.parse_qs(urllib.parse.urlsplit(a.attrs["href"]).query)
                assert kept.get(FACTS_PAGE) == ["2"], (name, rel, a.attrs["href"])


def test_a_facts_page_past_the_end_is_404_and_a_malformed_one_400_as_html(versioned: Board) -> None:
    doc, _ = page(versioned)
    past = pages_of(total_of(doc, "audit")) + 1
    for value, status in ((str(past), 404), ("0", 400), ("x", 400), ("01", 400), ("", 400)):
        reply = get(versioned, f"/checks/hot?{FACTS_PAGE}={value}")
        assert reply.status == status, (value, reply.status)
        assert reply.content_type == "text/html; charset=utf-8", (value, reply.content_type)
        assert re.search(r'<a\s[^>]*href="/', reply.body.decode()), value


def test_a_short_facts_list_still_has_its_pager_on_one_page(sized: Board) -> None:
    doc, _ = page(sized)
    total = total_of(doc, "audit")
    assert total == len(fact_ids(doc)) <= PAGE_ROWS
    assert rows_line(total, 1) in " ".join(section(doc, "audit").text().split())
    nav = pager(doc, "audit")
    assert "page 1 of 1" in " ".join(nav.text().split())
    for rel in ("prev", "next"):
        disabled(link(nav, rel), rel, "audit")


def test_the_definitions_have_no_pager(versioned: Board) -> None:
    """However many versions the check has had: they grow only with its
    config, and every one is listed."""
    doc, _ = page(versioned)
    definitions = section(doc, "definitions")
    assert not definitions.all(lambda n: n.tag == "nav"), "a pager on the definitions"
    assert total_of(doc, "definitions") >= CHANGES
