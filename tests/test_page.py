"""The page as `query` serves it: the HTML routes, the static files (vendored,
pinned by sha256), the page's stream starting where its render was, and the
reader state pushed when only it changes."""

import hashlib
import json
import re
import threading
import urllib.parse
from pathlib import Path
from threading import Thread
from typing import Any, NoReturn

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from gregoreo.query import open_series_cache
from gregoreo.query.adapters.http import static_files
from gregoreo.query.adapters.http.query_http import ASSETS, Stream, respond
from gregoreo.query.adapters.http.static_files import COPIED, DIRECTORY, FILES, VENDORED
from gregoreo.query.application.fragments import PAGE_ROWS, page_renderers
from gregoreo.query.application.live_shard import (
    START,
    UNKNOWN,
    Event,
    LiveShard,
    event_id,
    parse_event_id,
)
from tests.board_tools import Node, charts, series_lines, tree, view_box
from tests.explain_store import WALL, A, B, Receipts, hot
from tests.page_tools import (
    answered,
    apply_swaps,
    arrive_older,
    by_id,
    carried_before,
    older_button,
    shown,
    timeline_lsns,
)
from tests.readers import open_explorer, open_live_shard
from tests.stores import open_disk_store
from tests.test_live_shard import KEEPALIVE, audit_writer, fired, live_of, restored, wait_until
from tests.test_query_http import KEY_A, SseClient, get, serving

# The static files.


def test_the_vendored_files_are_the_pinned_releases() -> None:
    """Each vendored file is byte for byte the one pinned: the sha256 here
    (static_files.VENDORED, which docs/adr/0045 quotes), from a release
    under a permissive licence (tests/test_status_board.py holds the ADR's
    table to it)."""
    assert {"htmx.min.js", "sse.js"} <= {v.name for v in VENDORED}
    for vendored in VENDORED:
        body = (DIRECTORY / vendored.name).read_bytes()
        assert hashlib.sha256(body).hexdigest() == vendored.sha256, vendored.name
        assert vendored.url.startswith("https://")
        assert vendored.license.split()[0] in (
            "MIT",
            "ISC",
            "BSD-2-Clause",
            "BSD-3-Clause",
            "0BSD",
            "Apache-2.0",
        )
    htmx = (DIRECTORY / "htmx.min.js").read_text()
    assert 'version:"2.0.11"' in htmx
    sse = (DIRECTORY / "sse.js").read_text()
    # The attribute names the page uses are the extension's (2.2.4).
    assert "'sse-connect'" in sse
    assert "'sse-swap'" in sse


def test_the_logo_files_are_copies_of_the_projects_own() -> None:
    """Copied from docs/assets, never redrawn: both the copy and its source hash
    to the one sha256 in static_files.COPIED."""
    root = DIRECTORY.parents[4]
    assert {c.name for c in COPIED} == {"favicon.svg", "favicon.ico", "mark-dark.svg"}
    for copied in COPIED:
        for path in (DIRECTORY / copied.name, root / copied.source):
            assert hashlib.sha256(path.read_bytes()).hexdigest() == copied.sha256, path


def test_every_static_file_is_served_with_a_years_cache_and_its_type(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        for name, content_type in (
            ("htmx.min.js", "text/javascript; charset=utf-8"),
            ("sse.js", "text/javascript; charset=utf-8"),
            ("shard.js", "text/javascript; charset=utf-8"),
            ("shard.css", "text/css; charset=utf-8"),
            ("favicon.svg", "image/svg+xml"),
            ("favicon.ico", "image/x-icon"),
            ("mark-dark.svg", "image/svg+xml"),
        ):
            reply = answered(live, "GET", f"/static/{name}?v={FILES[name].version}")
            assert reply.status == 200
            assert reply.body == (DIRECTORY / name).read_bytes()
            assert reply.content_type == content_type
            assert reply.cache == "public, max-age=31536000, immutable"
            assert ("X-Content-Type-Options", "nosniff") in reply.headers
            # Without its version, or by another (a page from before an
            # upgrade): today's bytes, never cached as that version's.
            for other in (f"/static/{name}", f"/static/{name}?v=old"):
                reply = answered(live, "GET", other)
                assert (reply.status, reply.cache) == (200, "no-store"), other
        for refused, status in (
            ("/static/nope.js", 404),
            ("/static/..%2Fquery_http.py", 404),
            ("/static/static_files.py", 404),
            ("/static/htmx.min.js?x=1", 400),
            ("/static", 404),
        ):
            reply = answered(live, "GET", refused)
            assert reply.status == status, refused
            assert set(json.loads(reply.body)) == {"error"}


def test_a_static_url_carries_its_version() -> None:
    assert ASSETS.htmx == "/static/htmx.min.js?v=2.0.11"
    assert ASSETS.sse == "/static/sse.js?v=2.2.4"
    for name, url in (
        ("shard.css", ASSETS.css),
        ("shard.js", ASSETS.js),
        ("favicon.svg", ASSETS.icon),
        ("favicon.ico", ASSETS.icon_ico),
        ("mark-dark.svg", ASSETS.mark),
    ):
        version = hashlib.sha256((DIRECTORY / name).read_bytes()).hexdigest()[:12]
        assert url == f"/static/{name}?v={version}"
    assert static_files.url("sse.js") == ASSETS.sse


def test_the_pages_own_script_moves_its_stream_to_the_last_event() -> None:
    """static/shard.js: after each stream message, `sse-connect` becomes
    /events?after=<that message's id>, so a stream the extension opens again
    resumes where the page is."""
    script = (DIRECTORY / "shard.js").read_text()
    assert 'addEventListener("htmx:sseMessage"' in script
    assert "event.detail.lastEventId" in script
    assert 'setAttribute("sse-connect", "/events?after=" + encodeURIComponent(id))' in script
    code = "\n".join(line for line in script.splitlines() if not line.lstrip().startswith("//"))
    assert "eval" not in code
    assert "innerHTML" not in code
    assert "Function" not in code


# The pages.


def references(page: str) -> list[str]:
    """Every URL the page asks a browser to load or connect to."""
    return re.findall(r'(?:src|href|sse-connect|hx-get)="([^"]*)"', page)


def test_the_page_is_local_only_and_starts_its_stream_where_it_was_rendered(tmp_path: Path) -> None:
    data = tmp_path / "data"
    fired(data)
    with open_live_shard(data, None) as live:
        live.tick()
        reply = answered(live, "GET", "/")
        position, reader = live.position, live.shard()["reader"]
    page = reply.body.decode()
    assert reply.status == 200
    assert reply.content_type == "text/html; charset=utf-8"
    assert reply.cache == "no-store"
    headers = dict(reply.headers)
    csp = headers["Content-Security-Policy"]
    assert "default-src 'none'" in csp
    assert "script-src 'self';" in csp
    assert "unsafe-inline" not in csp
    assert "unsafe-eval" not in csp
    assert "hx-on" not in page
    assert "js:" not in page
    assert '"allowEval":false' in page
    assert f'<link rel="icon" href="{ASSETS.icon}" type="image/svg+xml">' in page
    assert '<meta name="description" content="' in page
    urls = references(page)
    assert urls, "no references"
    for url in urls:
        unescaped = url.replace("&amp;", "&")
        local = unescaped.startswith("/") and not unescaped.startswith("//")
        assert local or unescaped.startswith("#"), url
    assert "http://" not in page
    assert "https://" not in page
    assert "<script>" not in page  # no inline script: only src= ones
    # The stream's three in order, and the zones' (tests/test_time_zones.py).
    zone = f'<script src="{getattr(ASSETS, "zone", None)}" defer>'
    scripts = re.findall(r"<script [^>]*>", page)
    assert scripts.count(zone) == 1, scripts
    assert [tag for tag in scripts if tag != zone] == [
        f'<script src="{ASSETS.htmx}" defer>',
        f'<script src="{ASSETS.sse}" defer>',
        f'<script src="{ASSETS.js}" defer>',
    ]
    assert f'sse-connect="/events?after={event_id(position)}"' in page
    assert reader["caught_up"]
    assert 'style="' not in page  # the CSP allows no inline style


def test_the_page_of_an_empty_shard_connects_from_before_the_first_entry(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        page = answered(live, "GET", "/").body.decode()
        assert 'sse-connect="/events?after="' in page
        assert respond(live, "GET", "/events?after=") == Stream(START)


def test_the_stream_takes_no_reader_token(tmp_path: Path) -> None:
    """Every stream is sent the reader state first: there is nothing to name."""
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        reply = answered(live, "GET", "/events?reader=0123abcd0123abcd")
        assert reply.status == 400


def test_the_check_and_alert_pages_and_their_refusals(tmp_path: Path) -> None:
    data = tmp_path / "data"
    first, _, _ = fired(data)
    with open_live_shard(data, None) as live:
        live.tick()
        check = answered(live, "GET", "/checks/hot")
        alert = answered(live, "GET", f"/alerts/hot/{KEY_A}/{first}")
        for reply in (check, alert):
            assert reply.status == 200
            assert reply.content_type == "text/html; charset=utf-8"
            assert dict(reply.headers)["Content-Security-Policy"]
            for url in references(reply.body.decode()):
                assert url.startswith("/"), url
                assert not url.startswith("//"), url
        # A check page runs only the zones' script (static/zone.js); an alert
        # page its chart's too (the hover readout and the marble replay,
        # static/chart.js).
        zone = f'<script src="{getattr(ASSETS, "zone", None)}" defer>'
        assert re.findall(r"<script\b[^>]*>", check.body.decode()) == [zone]
        scripts = re.findall(r"<script\b[^>]*>", alert.body.decode())
        chart = f'<script src="{getattr(ASSETS, "chart", None)}" defer>'
        assert sorted(scripts) == sorted([chart, zone]), scripts
        assert re.search(r'class="strip\b', check.body.decode())
        assert re.search(r'class="chart\b', alert.body.decode())
        for target, status in (
            ("/checks/cold", 404),
            (f"/alerts/hot/{KEY_A}/{first + 1}", 404),
            ("/alerts/hot/nothex/1", 400),
            (f"/alerts/hot/{KEY_A}/01", 400),
            ("/checks/hot?x=1", 400),
            ("/checks", 400),  # its query form needs a name
            ("/checks?name=cold", 404),
            ("/alerts?check=hot", 400),
            (f"/alerts?check=hot&group_key={KEY_A}&opening_lsn=x", 400),
        ):
            reply = answered(live, "GET", target)
            assert reply.status == status, target
            if status == 404:
                # A page's wrong address is a page, with a way back
                # (tests/test_query_http.py holds the rule for every route).
                assert reply.content_type == "text/html; charset=utf-8", target
                assert re.search(r'<a\s[^>]*href="/"', reply.body.decode()), target
            else:
                assert set(json.loads(reply.body)) == {"error"}


def test_a_check_of_any_name_has_its_page_and_its_link(tmp_path: Path) -> None:
    data = tmp_path / "data"
    name = "a/b ?%&+ż<x>"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        from gregoreo.facts.domain.checks import Check
        from tests.explain_store import TEMP

        store.subscribe(Check(name, TEMP, 0.9))
        store.append(A, 1_000, 0.95)
    with open_live_shard(data, None) as live:
        live.tick()
        page = answered(live, "GET", "/").body.decode()
        href = f"/checks/{urllib.parse.quote(name, safe='')}"
        assert f'href="{href.replace("&", "&amp;")}"' in page
        reply = answered(live, "GET", href)
        assert reply.status == 200
        assert "&lt;x&gt;" in reply.body.decode()


def test_the_timeline_pages_lazily_and_whole(tmp_path: Path) -> None:
    """The first page holds PAGE_ROWS facts; each older page is fetched by the
    button the one before brings; together they are the timeline, once each."""
    data = tmp_path / "data"
    total = PAGE_ROWS * 2 + 5
    with audit_writer(data) as audit, open_live_shard(data, None) as live:
        audit.append(restored(*range(1, total + 1)))
        live.tick()
        page = answered(live, "GET", "/").body.decode()
        lsns = re.findall(r'<li id="f-\d+-\d+" class="fact[^"]*" title="LSN (\d+)', page)
        while (more := re.search(r'hx-get="(/fragments/timeline\?before=\d+)"', page)) is not None:
            reply = answered(live, "GET", more[1])
            assert reply.status == 200
            page = reply.body.decode()
            lsns += re.findall(r'<li id="f-\d+-\d+" class="fact[^"]*" title="LSN (\d+)', page)
        assert [int(lsn) for lsn in lsns] == list(range(total, 0, -1))
        assert answered(live, "GET", "/fragments/timeline").status == 400
        assert answered(live, "GET", "/fragments/timeline?before=x").status == 400


# The stream, as the page receives it.


def test_a_page_and_its_stream_miss_nothing_written_between_them(tmp_path: Path) -> None:
    """Rendered, then a write, then the stream connects from the page's
    position: the write comes as a delta that patches the page into a fresh one."""
    data = tmp_path / "data"
    with (
        audit_writer(data) as audit,
        serving(data, coalesce=0.01, live_options=page_renderers()) as (url, live),
    ):
        audit.append(restored(1))
        wait_until(lambda: live.shard()["lsn"] == 1 and live.shard()["reader"]["caught_up"])
        _, _, body = get(url, "/")
        page = body.decode()
        audit.append(restored(2))  # lands before the stream connects
        wait_until(lambda: live.shard()["lsn"] == 2)
        start = _found(r'sse-connect="([^"]*)"', page).replace("&amp;", "&")
        client = SseClient(url, path=start)
        try:
            event = client.event()
        finally:
            client.close()
        _, _, fresh = get(url, "/")
    assert event["event"] == "delta"
    assert event["id"] == event_id(live.position)
    assert shown(apply_swaps(page, event["data"])) == shown(fresh.decode())


def follow_events(live: LiveShard, **options: Any) -> tuple[list[Event | None], Thread]:
    events: list[Event | None] = []
    thread = threading.Thread(
        target=live.follow, args=(None, events.append), kwargs=options, daemon=True
    )
    thread.start()
    return events, thread


def test_every_stream_starts_with_the_reader_state(tmp_path: Path) -> None:
    """On every connect, once caught up: a browser's own reconnect carries only
    the last event's id, and a stale "catching up" must not stay."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        events, thread = follow_events(live, keepalive=KEEPALIVE)
        wait_until(lambda: len(events) == 1)
        late, late_thread = follow_events_after(live, (-1, -1), keepalive=KEEPALIVE)
        wait_until(lambda: len(late) == 2)
        live.stop()
        thread.join(5)
        late_thread.join(5)
    [event] = _events(events)
    assert event.kind == "reader"
    assert event.position == live.position
    assert json.loads(event.data) == live.shard()["reader"]
    assert [e and e.kind for e in late] == ["reset", "reader"]  # its catch-up, then the state


def _events(seen: list[Event | None]) -> list[Event]:
    """The events a follower was sent, where no keepalive came (the tests' is KEEPALIVE)."""
    assert None not in seen
    return [e for e in seen if e is not None]


def follow_events_after(
    live: LiveShard, after: tuple[int, int], **options: Any
) -> tuple[list[Event | None], Thread]:
    events: list[Event | None] = []
    thread = threading.Thread(
        target=live.follow, args=(after, events.append), kwargs=options, daemon=True
    )
    thread.start()
    return events, thread


def test_a_change_of_only_the_reader_state_is_pushed(tmp_path: Path) -> None:
    """The poller fails: no audit entry moves, and every follower is told."""
    data = tmp_path / "data"
    data.mkdir()
    with open_explorer(data, None) as explorer, open_series_cache(data) as cache:
        live = LiveShard(explorer, cache)
        live.tick()
        events, thread = follow_events(live, keepalive=KEEPALIVE, coalesce=0.01)
        wait_until(lambda: len(events) == 1)  # the state on connect

        def broken(_max_writes: int | None = None) -> NoReturn:
            raise RuntimeError("a bug in the fold")

        vars(explorer)["read"] = broken
        poller = threading.Thread(target=live.run, args=(0.01,), daemon=True)
        poller.start()
        poller.join(5)
        wait_until(lambda: len(events) == 2)
        live.stop()
        thread.join(5)
    assert [e.kind for e in _events(events)] == ["reader", "reader"]
    assert json.loads(_events(events)[0].data)["poller_failure"] is None
    assert (
        json.loads(_events(events)[1].data)["poller_failure"] == "RuntimeError: a bug in the fold"
    )


def test_the_first_catch_up_is_a_reader_change_too(tmp_path: Path) -> None:
    """caught_up goes from false to true with the first fold: a follower that
    connected before it is told, after the delta."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        events, thread = follow_events(live, keepalive=KEEPALIVE, coalesce=0.01)
        wait_until(lambda: live.followers == 1)
        wait_until(lambda: len(events) == 1)
        live.tick()
        wait_until(lambda: len(events) == 3)
        live.stop()
        thread.join(5)
    # The state on connect, then the catch-up (a reset: history), then the
    # state again, caught up now.
    assert [e.kind for e in _events(events)] == ["reader", "reset", "reader"]
    assert json.loads(_events(events)[0].data)["caught_up"] is False
    assert json.loads(_events(events)[2].data)["caught_up"] is True


def test_a_hot_alert_page_charts_through_the_cache(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.97)
    with live_of(data) as live:
        live.tick()
        assert opened is not None
        evidence = live.alert("hot", KEY_A, opened)
        assert evidence is not None
        chart = live.chart(evidence)
        assert chart == live.series("hot", KEY_A, opened)
        assert live.alert("hot", KEY_A, opened + 1) is None
        assert live.series("hot", KEY_A, opened + 1) is None
    assert [point[1] for point in chart["points"]] == [0.95, 0.97]


def test_a_chart_has_the_lsn_of_the_evidence_it_was_placed_by(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with (
        open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store,
        live_of(data) as live,
    ):
        opened = store.append(A, 1_000, 0.95)
        assert opened is not None
        live.tick()
        evidence = live.alert("hot", KEY_A, opened)
        assert evidence is not None
        resolved = store.append(A, 2_000, 0.1)
        assert resolved is not None
        live.tick()
        # The view moved on. The answer is still of the evidence it is asked for.
        assert live.shard()["lsn"] >= resolved > evidence["lsn"]
        assert live.chart(evidence)["lsn"] == evidence["lsn"]


def test_only_scripts_and_stylesheets_are_served_from_the_directory(tmp_path: Path) -> None:
    (tmp_path / "a.js").write_text("x")
    (tmp_path / "b.css").write_text("y")
    (tmp_path / "notes.md").write_text("not served")
    found = static_files.load(tmp_path)
    assert sorted(found) == ["a.js", "b.css"]
    assert found["a.js"].version == hashlib.sha256(b"x").hexdigest()[:12]


# The detail pages, as a browser showed them.


def widest_chart(page: str) -> Node:
    """The page's chart laid out for the widest screen (each variant is its own
    `<svg class="chart">`, its width its own `data-layout-width`)."""
    found = charts(tree(page))
    assert found, "no chart"
    return max(found, key=lambda svg: view_box(svg)[2])


def polyline_xs(page: str) -> tuple[list[float], float]:
    """The x of every plotted point of the widest chart, and its width."""
    svg = widest_chart(page)
    [line] = series_lines(svg)
    return [float(point.split(",")[0]) for point in line.attrs["points"].split()], view_box(svg)[2]


def test_an_open_alert_on_a_backfilled_shard_spreads_across_the_chart(tmp_path: Path) -> None:
    """Data a year behind the writer's clock: the chart ends at the newest data
    time, never the wall clock, so its points span the width (they once sat
    in its first pixel)."""
    data = tmp_path / "data"
    year = 365 * 86_400_000
    start = WALL - year
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for i in range(20):  # the five minutes before it opened: the chart's lead
            store.append(A, start + i * 15_000, 0.5)
        opened = store.append(A, start + 20 * 15_000, 0.95)
        for i in range(21, 60):
            store.append(A, start + i * 15_000, 0.95 + (i % 3) * 0.01)
    with live_of(data) as live:
        live.tick()
        page = answered(live, "GET", f"/alerts/hot/{KEY_A}/{opened}").body.decode()
    xs, width = polyline_xs(page)
    assert min(xs) < 0.1 * width, (min(xs), max(xs))
    assert max(xs) > 0.9 * width, (min(xs), max(xs))


def test_a_check_named_dot_dot_has_reachable_pages(tmp_path: Path) -> None:
    """A browser resolves `/checks/..` to `/`: such a name is linked by query."""
    data = tmp_path / "data"
    from gregoreo.facts.domain.checks import Check
    from tests.explain_store import TEMP

    dots = Check("..", TEMP, 0.9, independent_by=["host"])
    with open_disk_store(data, [dots], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    with open_live_shard(data, None) as live:
        live.tick()
        page = answered(live, "GET", "/").body.decode()
        assert 'href="/checks?name=.."' in page
        alert = f"/alerts?check=..&amp;group_key={KEY_A}&amp;opening_lsn={opened}"
        assert f'href="{alert}"' in page
        check = answered(live, "GET", "/checks?name=..")
        assert check.status == 200
        assert re.search(r"<h1\b[^>]*>(?:(?!</h1>).)*\.\.", check.body.decode(), re.DOTALL)
        assert f'href="{alert}"' in check.body.decode()
        reply = answered(live, "GET", alert.replace("&amp;", "&"))
        assert reply.status == 200
        assert re.search(r'class="chart\b', reply.body.decode())


def chart_window_drawn(page: str) -> tuple[int, int]:
    """[start, end) of the chart as the page draws it (`data-start`, `data-end`):
    the same for every variant of it."""
    windows = {
        (svg.attrs.get("data-start"), svg.attrs.get("data-end")) for svg in charts(tree(page))
    }
    assert len(windows) == 1, windows
    [(start, end)] = windows
    assert start is not None, "a chart without data-start and data-end"
    assert end is not None, "a chart without data-start and data-end"
    return int(start), int(end)


def test_an_open_alerts_chart_ends_at_the_logs_newest_sample_as_the_page_draws_it(
    tmp_path: Path,
) -> None:
    """Another series keeps writing long after the episode's last fact: the open
    episode's chart, as its page draws it, ends at the log's newest sample
    time + 1 (half-open, the newest sample drawn), not 5 minutes past its own
    facts. It starts inside the chart answer's window and before the opening
    (the page fits the lead-in to the episode: tests/test_status_board.py).

    The chart answer's window (b writes for an hour):

        {
          "start": -299000,
          "end": 3602001
        }
    """
    data = tmp_path / "data"
    hour = 3_600_000
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.97)
        # b never crosses the threshold: it opens nothing, and is the newest data.
        for minute in range(1, 61):
            store.append(B, 2_000 + minute * 60_000, 0.5)
    assert opened is not None
    newest = 2_000 + hour
    with live_of(data) as live:
        live.tick()
        page = answered(live, "GET", f"/alerts/hot/{KEY_A}/{opened}").body.decode()
        chart = live.series("hot", KEY_A, opened)
    assert chart is not None
    # Its own facts reach 1_000 (the opening): 5 minutes past is far short of b.
    assert newest > 1_000 + 5 * 60_000
    start, end = chart_window_drawn(page)
    assert end == newest + 1 == chart["end"]
    assert chart["start"] <= start < 1_000


# Older pages in flight while the live list moves.


def _found(pattern: str, text: str) -> str:
    """The first group of `pattern` in `text`, which the test knows holds it."""
    match = re.search(pattern, text)
    assert match is not None, pattern
    return match[1]


def _change(live: LiveShard, after: tuple[int, int]) -> Event:
    """The change after `after`, which the test knows there is."""
    event = live.changes_after(after)
    assert event is not None
    return event


def first_page(live: LiveShard) -> tuple[str, tuple[int, int]]:
    """The status page as served, and the position its stream starts at."""
    page = answered(live, "GET", "/").body.decode()
    after = _found(r'sse-connect="/events\?after=([^"]*)"', page)
    position = START if after == "" else parse_event_id(after)
    assert position is not None
    return page, position


def ask_older(live: LiveShard, page: str) -> tuple[int, str] | None:
    """What the page's "older facts" button asks, and the answer, as served."""
    before = older_button(page)
    if before is None:
        return None
    reply = answered(live, "GET", f"/fragments/timeline?before={before}")
    assert reply.status == 200
    return before, reply.body.decode()


def outside_timeline(page: str) -> str:
    s, e = by_id(page, "timeline")
    return shown(page[:s] + page[e:])


def assert_timeline_whole(page: str, live: LiveShard) -> None:
    """The page's timeline is the shard's, newest first, with no row lost or
    shown twice: the live list is the newest PAGE_ROWS exactly, the older
    pages continue it with no gap, the button asks for what comes next, and
    the rest of the page is a fresh render's."""
    expected = [row["lsn"] for row in live.timeline(None, 1 << 30)["facts"]]
    ids = re.findall(r'\bid="(f-\d+)"', page)
    assert len(ids) == len(set(ids)), "an id twice"
    rows, older = timeline_lsns(page)
    assert rows == expected[:PAGE_ROWS]
    seen = rows + older
    assert seen == expected[: len(seen)], "a row lost or out of place"
    assert older_button(page) == (seen[-1] if len(seen) < len(expected) else None)
    fresh = answered(live, "GET", "/").body.decode()
    assert outside_timeline(page) == outside_timeline(fresh)
    s, e = by_id(page, "timeline-rows")
    fs, fe = by_id(fresh, "timeline-rows")
    assert page[s:e] == fresh[fs:fe]


def test_an_older_page_carries_the_before_it_was_asked_for(tmp_path: Path) -> None:
    """So a page can tell a stale answer (one asked before the list moved) from
    the one its button asks for now."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, open_live_shard(data, None) as live:
        audit.append(restored(*range(1, PAGE_ROWS * 3 + 1)))
        live.tick()
        for before in (PAGE_ROWS * 2 + 1, PAGE_ROWS + 7, 2):
            reply = answered(live, "GET", f"/fragments/timeline?before={before}")
            assert reply.status == 200
            body = reply.body.decode()
            assert carried_before(body) == before, body[:300]
            assert all(int(lsn) < before for lsn in re.findall(r'<li id="f-(\d+)-\d+"', body))


def test_older_pages_taken_in_turn_are_the_whole_timeline_once_each(tmp_path: Path) -> None:
    """No list moves: every answer is the one the button asks for, and is taken."""
    data = tmp_path / "data"
    total = PAGE_ROWS * 3 + 4
    with audit_writer(data) as audit, open_live_shard(data, None) as live:
        audit.append(restored(*range(1, total + 1)))
        live.tick()
        page, _ = first_page(live)
        while (asked := ask_older(live, page)) is not None:
            page = arrive_older(page, asked[1])
            assert_timeline_whole(page, live)
        rows, older = timeline_lsns(page)
    assert rows + older == list(range(total, 0, -1))


def test_an_older_page_in_flight_while_a_delta_trims_the_list_loses_no_row(tmp_path: Path) -> None:
    """The list is the newest PAGE_ROWS; "older" asks for the rows below its
    oldest; two new rows push its two oldest out (and clear the older pages,
    and reset the button); then the answer arrives. Taken, the two rows
    pushed out would be on no list: it is stale, and the page drops it."""
    data = tmp_path / "data"
    with (
        audit_writer(data) as audit,
        open_live_shard(data, None, **page_renderers()) as live,
    ):
        audit.append(restored(*range(1, PAGE_ROWS * 2 + 1)))
        live.tick()
        page, position = first_page(live)
        asked = ask_older(live, page)
        assert asked is not None
        before, answer = asked
        assert before == PAGE_ROWS + 1  # the live list's oldest
        audit.append(restored(PAGE_ROWS * 2 + 1, PAGE_ROWS * 2 + 2))
        live.tick()
        event = _change(live, position)
        assert event.kind == "delta"
        page = apply_swaps(page, event.data)
        assert older_button(page) == PAGE_ROWS + 3  # the button moved
        page = arrive_older(page, answer)
        assert_timeline_whole(page, live)
        # And the button, asked again, brings the rows the stale answer would
        # have skipped.
        asked = ask_older(live, page)
        assert asked is not None
        _, again = asked
        page = arrive_older(page, again)
        assert_timeline_whole(page, live)
        _, older = timeline_lsns(page)
        assert PAGE_ROWS + 1 in older
        assert PAGE_ROWS + 2 in older


OLDER_STEPS = st.lists(
    st.one_of(
        st.tuples(
            st.just("write"), st.sampled_from([1, 2, PAGE_ROWS - 1, PAGE_ROWS, PAGE_ROWS + 1])
        ),
        st.tuples(st.just("ask")),
        st.tuples(st.just("arrive"), st.integers(0, 3)),
        st.tuples(st.just("reset")),
    ),
    min_size=1,
    max_size=10,
)


@settings(deadline=None, max_examples=25)
@given(steps=OLDER_STEPS)
@example(steps=[("ask",), ("write", 2), ("arrive", 0)])
@example(steps=[("ask",), ("ask",), ("arrive", 0), ("arrive", 0)])
@example(steps=[("ask",), ("arrive", 0), ("ask",), ("write", 1), ("arrive", 0)])
@example(steps=[("ask",), ("write", PAGE_ROWS), ("arrive", 0)])
@example(steps=[("ask",), ("reset",), ("arrive", 0)])
@example(steps=[("ask",), ("arrive", 0), ("ask",), ("reset",), ("arrive", 0), ("ask",)])
def test_a_page_with_older_pages_in_flight_never_loses_or_repeats_a_row(
    tmp_path_factory: pytest.TempPathFactory, steps: list[tuple[str, int] | tuple[str]]
) -> None:
    """The page-vs-fresh-render machine with older pages in flight: a real audit
    and LiveShard; steps write rows (each a delta the page swaps in), ask
    for an older page (answered now, taken later), take one of the answers
    in flight (in any order), or reconnect (a reset). After each, the
    page's timeline is the shard's, no row lost, no `f-N` id twice."""
    data = tmp_path_factory.mktemp("older") / "data"
    lsn = PAGE_ROWS * 2 + 5
    in_flight: list[str] = []
    with (
        audit_writer(data) as audit,
        open_live_shard(data, None, **page_renderers()) as live,
    ):
        audit.append(restored(*range(1, lsn + 1)))
        live.tick()
        page, position = first_page(live)
        for step in steps:
            match step:
                case ("write", count):
                    audit.append(restored(*range(lsn + 1, lsn + count + 1)))
                    lsn += count
                    live.tick()
                    event = _change(live, position)
                    assert event.kind == "delta"
                    page, position = apply_swaps(page, event.data), event.position
                case ("ask",):
                    asked = ask_older(live, page)
                    if asked is not None:
                        in_flight.append(asked[1])
                case ("arrive", index):
                    if in_flight:
                        page = arrive_older(page, in_flight.pop(index % len(in_flight)))
                case ("reset",):
                    event = _change(live, UNKNOWN)
                    assert event.kind == "reset"
                    page, position = apply_swaps(page, event.data), event.position
                case _:
                    raise AssertionError(step)
            assert_timeline_whole(page, live)
