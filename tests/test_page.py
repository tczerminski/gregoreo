"""The page as `query` serves it: the HTML routes, the static files (vendored,
pinned by sha256), the page's stream starting where its render was, and the
reader state pushed when only it changes."""

import hashlib
import json
import re
import threading
import urllib.parse

from gregoreo import open_live_shard
from gregoreo.application.fragments import PAGE_RENDERERS, PAGE_ROWS
from gregoreo.application.live_shard import START, Event, event_id
from gregoreo.infrastructure import static_files
from gregoreo.infrastructure.query_http import ASSETS, Stream, respond
from gregoreo.infrastructure.static_files import COPIED, DIRECTORY, FILES, VENDORED
from tests.explain_store import WALL, A, Receipts, hot
from tests.page_tools import apply_swaps, shown
from tests.stores import open_disk_store
from tests.test_live_shard import audit_writer, fired, live_of, restored, wait_until
from tests.test_query_http import KEY_A, SseClient, get, serving

# The static files.


def test_the_vendored_files_are_the_pinned_releases():
    """Each vendored file is byte for byte the one its release published: the
    sha256 here (static_files.VENDORED, which docs/adr/0045 quotes)."""
    assert {v.name for v in VENDORED} == {"htmx.min.js", "sse.js"}
    for vendored in VENDORED:
        body = (DIRECTORY / vendored.name).read_bytes()
        assert hashlib.sha256(body).hexdigest() == vendored.sha256, vendored.name
        assert vendored.url.startswith("https://registry.npmjs.org/")
        assert vendored.license.startswith("0BSD")
    htmx = (DIRECTORY / "htmx.min.js").read_text()
    assert 'version:"2.0.11"' in htmx
    sse = (DIRECTORY / "sse.js").read_text()
    # The attribute names the page uses are the extension's (2.2.4).
    assert "'sse-connect'" in sse and "'sse-swap'" in sse


def test_the_logo_files_are_copies_of_the_projects_own(tmp_path):
    """Copied from docs/assets, never redrawn: both the copy and its source hash
    to the one sha256 in static_files.COPIED."""
    root = DIRECTORY.parents[2]
    assert {c.name for c in COPIED} == {"favicon.svg", "favicon.ico", "mark-dark.svg"}
    for copied in COPIED:
        for path in (DIRECTORY / copied.name, root / copied.source):
            assert hashlib.sha256(path.read_bytes()).hexdigest() == copied.sha256, path


def test_every_static_file_is_served_with_a_years_cache_and_its_type(tmp_path):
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
            reply = respond(live, "GET", f"/static/{name}?v={FILES[name].version}")
            assert reply.status == 200
            assert reply.body == (DIRECTORY / name).read_bytes()
            assert reply.content_type == content_type
            assert reply.cache == "public, max-age=31536000, immutable"
            assert ("X-Content-Type-Options", "nosniff") in reply.headers
            # Without its version, or by another (a page from before an
            # upgrade): today's bytes, never cached as that version's.
            for other in (f"/static/{name}", f"/static/{name}?v=old"):
                reply = respond(live, "GET", other)
                assert (reply.status, reply.cache) == (200, "no-store"), other
        for refused, status in (
            ("/static/nope.js", 404),
            ("/static/..%2Fquery_http.py", 404),
            ("/static/static_files.py", 404),
            ("/static/htmx.min.js?x=1", 400),
            ("/static", 404),
        ):
            reply = respond(live, "GET", refused)
            assert reply.status == status, refused
            assert set(json.loads(reply.body)) == {"error"}


def test_a_static_url_carries_its_version():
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


def test_the_pages_own_script_moves_its_stream_to_the_last_event():
    """static/shard.js: after each stream message, `sse-connect` becomes
    /events?after=<that message's id>, so a stream the extension opens again
    resumes where the page is."""
    script = (DIRECTORY / "shard.js").read_text()
    assert 'addEventListener("htmx:sseMessage"' in script
    assert "event.detail.lastEventId" in script
    assert 'setAttribute("sse-connect", "/events?after=" + encodeURIComponent(id))' in script
    code = "\n".join(line for line in script.splitlines() if not line.lstrip().startswith("//"))
    assert "eval" not in code and "innerHTML" not in code and "Function" not in code


# The pages.


def references(page: str) -> list[str]:
    """Every URL the page asks a browser to load or connect to."""
    return re.findall(r'(?:src|href|sse-connect|hx-get)="([^"]*)"', page)


def test_the_page_is_local_only_and_starts_its_stream_where_it_was_rendered(tmp_path):
    data = tmp_path / "data"
    fired(data)
    with open_live_shard(data, None) as live:
        live.tick()
        reply = respond(live, "GET", "/")
        position, reader = live.position, live.shard()["reader"]
    page = reply.body.decode()
    assert reply.status == 200 and reply.content_type == "text/html; charset=utf-8"
    assert reply.cache == "no-store"
    headers = dict(reply.headers)
    csp = headers["Content-Security-Policy"]
    assert "default-src 'none'" in csp and "script-src 'self';" in csp
    assert "unsafe-inline" not in csp and "unsafe-eval" not in csp
    assert "hx-on" not in page and "js:" not in page  # nothing htmx would evaluate
    assert '"allowEval":false' in page
    assert f'<link rel="icon" href="{ASSETS.icon}" type="image/svg+xml">' in page
    assert '<meta name="description" content="' in page
    urls = references(page)
    assert urls, "no references"
    for url in urls:
        unescaped = url.replace("&amp;", "&")
        local = unescaped.startswith("/") and not unescaped.startswith("//")
        assert local or unescaped.startswith("#"), url
    assert "http://" not in page and "https://" not in page
    assert "<script>" not in page  # no inline script: only src= ones
    assert re.findall(r"<script [^>]*>", page) == [
        f'<script src="{ASSETS.htmx}" defer>',
        f'<script src="{ASSETS.sse}" defer>',
        f'<script src="{ASSETS.js}" defer>',
    ]
    assert f'sse-connect="/events?after={event_id(position)}"' in page
    assert reader["caught_up"]
    assert 'style="' not in page  # the CSP allows no inline style


def test_the_page_of_an_empty_shard_connects_from_before_the_first_entry(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        page = respond(live, "GET", "/").body.decode()
        assert 'sse-connect="/events?after="' in page
        assert respond(live, "GET", "/events?after=") == Stream(START)


def test_the_stream_takes_no_reader_token(tmp_path):
    """Every stream is sent the reader state first: there is nothing to name."""
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        reply = respond(live, "GET", "/events?reader=0123abcd0123abcd")
        assert reply.status == 400


def test_the_check_and_alert_pages_and_their_refusals(tmp_path):
    data = tmp_path / "data"
    first, _, _ = fired(data)
    with open_live_shard(data, None) as live:
        live.tick()
        check = respond(live, "GET", "/checks/hot")
        alert = respond(live, "GET", f"/alerts/hot/{KEY_A}/{first}")
        for reply in (check, alert):
            assert reply.status == 200 and reply.content_type == "text/html; charset=utf-8"
            assert dict(reply.headers)["Content-Security-Policy"]
            for url in references(reply.body.decode()):
                assert url.startswith("/") and not url.startswith("//"), url
            assert "<script" not in reply.body.decode()  # static pages: no script
        assert 'class="strip history"' in check.body.decode()
        assert 'class="chart"' in alert.body.decode()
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
            reply = respond(live, "GET", target)
            assert reply.status == status, target
            assert set(json.loads(reply.body)) == {"error"}


def test_a_check_of_any_name_has_its_page_and_its_link(tmp_path):
    data = tmp_path / "data"
    name = "a/b ?%&+ż<x>"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        from gregoreo.domain.checks import ThresholdCheck
        from tests.explain_store import TEMP

        store.subscribe(ThresholdCheck(name, TEMP, 0.9))
        store.append(A, 1_000, 0.95)
    with open_live_shard(data, None) as live:
        live.tick()
        page = respond(live, "GET", "/").body.decode()
        href = f"/checks/{urllib.parse.quote(name, safe='')}"
        assert f'href="{href.replace("&", "&amp;")}"' in page
        reply = respond(live, "GET", href)
        assert reply.status == 200
        assert "&lt;x&gt;" in reply.body.decode()


def test_the_timeline_pages_lazily_and_whole(tmp_path):
    """The first page holds PAGE_ROWS facts; each older page is fetched by the
    button the one before brings; together they are the timeline, once each."""
    data = tmp_path / "data"
    total = PAGE_ROWS * 2 + 5
    with audit_writer(data) as audit, open_live_shard(data, None) as live:
        audit.append(restored(*range(1, total + 1)))
        live.tick()
        page = respond(live, "GET", "/").body.decode()
        lsns = re.findall(r'<li id="f-\d+" class="fact[^"]*" title="LSN (\d+)', page)
        while (more := re.search(r'hx-get="(/fragments/timeline\?before=\d+)"', page)) is not None:
            reply = respond(live, "GET", more[1])
            assert reply.status == 200
            page = reply.body.decode()
            lsns += re.findall(r'<li id="f-\d+" class="fact[^"]*" title="LSN (\d+)', page)
        assert [int(lsn) for lsn in lsns] == list(range(total, 0, -1))
        assert respond(live, "GET", "/fragments/timeline").status == 400
        assert respond(live, "GET", "/fragments/timeline?before=x").status == 400


# The stream, as the page receives it.


def test_a_page_and_its_stream_miss_nothing_written_between_them(tmp_path):
    """Rendered, then a write, then the stream connects from the page's
    position: the write comes as a delta that patches the page into a fresh one."""
    data = tmp_path / "data"
    with (
        audit_writer(data) as audit,
        serving(data, coalesce=0.01, live_options=PAGE_RENDERERS) as (url, live),
    ):
        audit.append(restored(1))
        wait_until(lambda: live.shard()["lsn"] == 1 and live.shard()["reader"]["caught_up"])
        _, _, body = get(url, "/")
        page = body.decode()
        audit.append(restored(2))  # lands before the stream connects
        wait_until(lambda: live.shard()["lsn"] == 2)
        start = re.search(r'sse-connect="([^"]*)"', page)[1].replace("&amp;", "&")
        client = SseClient(url, path=start)
        try:
            event = client.event()
        finally:
            client.close()
        _, _, fresh = get(url, "/")
    assert event["event"] == "delta"
    assert event["id"] == event_id(live.position)
    assert shown(apply_swaps(page, event["data"])) == shown(fresh.decode())


def follow_events(live, **options):
    events: list[Event | None] = []
    thread = threading.Thread(
        target=live.follow, args=(None, events.append), kwargs=options, daemon=True
    )
    thread.start()
    return events, thread


def test_every_stream_starts_with_the_reader_state(tmp_path):
    """On every connect, once caught up: a browser's own reconnect carries only
    the last event's id, and a stale "catching up" must not stay."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        events, thread = follow_events(live, keepalive=60)
        wait_until(lambda: len(events) == 1)
        late, late_thread = follow_events_after(live, (-1, -1), keepalive=60)
        wait_until(lambda: len(late) == 2)
        live.stop()
        thread.join(5)
        late_thread.join(5)
    [event] = events
    assert event.kind == "reader" and event.position == live.position
    assert json.loads(event.data) == live.shard()["reader"]
    assert [e.kind for e in late] == ["reset", "reader"]  # its catch-up, then the state


def follow_events_after(live, after, **options):
    events: list[Event | None] = []
    thread = threading.Thread(
        target=live.follow, args=(after, events.append), kwargs=options, daemon=True
    )
    thread.start()
    return events, thread


def test_a_change_of_only_the_reader_state_is_pushed(tmp_path):
    """The poller fails: no audit entry moves, and every follower is told."""
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        events, thread = follow_events(live, keepalive=60, coalesce=0.01)
        wait_until(lambda: len(events) == 1)  # the state on connect

        def broken(max_writes=None):
            raise RuntimeError("a bug in the fold")

        live._explorer.read = broken
        poller = threading.Thread(target=live.run, args=(0.01,), daemon=True)
        poller.start()
        poller.join(5)
        wait_until(lambda: len(events) == 2)
        live.stop()
        thread.join(5)
    assert [e.kind for e in events] == ["reader", "reader"]
    assert json.loads(events[0].data)["poller_failure"] is None
    assert json.loads(events[1].data)["poller_failure"] == "RuntimeError: a bug in the fold"


def test_the_first_catch_up_is_a_reader_change_too(tmp_path):
    """caught_up goes from false to true with the first fold: a follower that
    connected before it is told, after the delta."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        events, thread = follow_events(live, keepalive=60, coalesce=0.01)
        wait_until(lambda: live.followers == 1)
        wait_until(lambda: len(events) == 1)
        live.tick()
        wait_until(lambda: len(events) == 3)
        live.stop()
        thread.join(5)
    # The state on connect, then the catch-up (a reset: history), then the
    # state again, caught up now.
    assert [e.kind for e in events] == ["reader", "reset", "reader"]
    assert json.loads(events[0].data)["caught_up"] is False
    assert json.loads(events[2].data)["caught_up"] is True


def test_a_hot_alert_page_charts_through_the_cache(tmp_path):
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.97)
    with live_of(data) as live:
        live.tick()
        evidence, chart = live.alert_chart("hot", KEY_A, opened)
        assert chart == live.series("hot", KEY_A, opened)
        assert evidence == live.alert("hot", KEY_A, opened)
        assert live.alert_chart("hot", KEY_A, opened + 1) is None
    assert [point[1] for point in chart["points"]] == [0.95, 0.97]


def test_only_scripts_and_stylesheets_are_served_from_the_directory(tmp_path):
    (tmp_path / "a.js").write_text("x")
    (tmp_path / "b.css").write_text("y")
    (tmp_path / "notes.md").write_text("not served")
    found = static_files.load(tmp_path)
    assert sorted(found) == ["a.js", "b.css"]
    assert found["a.js"].version == hashlib.sha256(b"x").hexdigest()[:12]


# The detail pages, as a browser showed them.


def polyline_xs(page: str) -> list[float]:
    [line] = re.findall(r'<polyline class="series"[^>]*points="([^"]*)"', page)
    return [float(point.split(",")[0]) for point in line.split()]


def test_an_open_alert_on_a_backfilled_shard_spreads_across_the_chart(tmp_path):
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
        page = respond(live, "GET", f"/alerts/hot/{KEY_A}/{opened}").body.decode()
    xs = polyline_xs(page)
    assert min(xs) < 0.1 * 800 and max(xs) > 0.9 * 800, (min(xs), max(xs))


def test_a_check_named_dot_dot_has_reachable_pages(tmp_path):
    """A browser resolves `/checks/..` to `/`: such a name is linked by query."""
    data = tmp_path / "data"
    from gregoreo.domain.checks import ThresholdCheck
    from tests.explain_store import TEMP

    dots = ThresholdCheck("..", TEMP, 0.9, independent_by=["host"])
    with open_disk_store(data, [dots], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    with open_live_shard(data, None) as live:
        live.tick()
        page = respond(live, "GET", "/").body.decode()
        assert 'href="/checks?name=.."' in page
        alert = f"/alerts?check=..&amp;group_key={KEY_A}&amp;opening_lsn={opened}"
        assert f'href="{alert}"' in page
        check = respond(live, "GET", "/checks?name=..")
        assert check.status == 200 and "<h1>.. " in check.body.decode()
        assert f'href="{alert}"' in check.body.decode()
        reply = respond(live, "GET", alert.replace("&amp;", "&"))
        assert reply.status == 200 and 'class="chart"' in reply.body.decode()


def test_the_detail_pages_say_which_clock_each_time_is(tmp_path):
    data = tmp_path / "data"
    first, _, _ = fired(data)
    with live_of(data) as live:
        live.tick()
        alert = respond(live, "GET", f"/alerts/hot/{KEY_A}/{first}").body.decode()
        check = respond(live, "GET", "/checks/hot").body.decode()
    for page in (alert, check):
        assert '<abbr title="data clock: the sample&#x27;s own time">d</abbr>' in page
        assert 'class="sub clocks"' in page
    assert "a wall-clock fact is placed on it in audit order" in alert
    assert re.search(r"closed [^·]+· lasted 1s \(data time\)", check)
