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
from gregoreo.application.live_shard import START, Event, event_id, reader_token
from gregoreo.infrastructure import static_files
from gregoreo.infrastructure.query_http import ASSETS, Stream, respond
from gregoreo.infrastructure.static_files import DIRECTORY, FILES, VENDORED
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


def test_every_static_file_is_served_with_a_years_cache_and_its_type(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        for name, content_type in (
            ("htmx.min.js", "text/javascript; charset=utf-8"),
            ("sse.js", "text/javascript; charset=utf-8"),
            ("shard.css", "text/css; charset=utf-8"),
        ):
            reply = respond(live, "GET", f"/static/{name}?v={FILES[name].version}")
            assert reply.status == 200
            assert reply.body == (DIRECTORY / name).read_bytes()
            assert reply.content_type == content_type
            assert reply.cache == "public, max-age=31536000, immutable"
            assert ("X-Content-Type-Options", "nosniff") in reply.headers
        assert respond(live, "GET", "/static/htmx.min.js").status == 200  # no version: still it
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
    css = hashlib.sha256((DIRECTORY / "shard.css").read_bytes()).hexdigest()[:12]
    assert ASSETS.css == f"/static/shard.css?v={css}"
    assert static_files.url("sse.js") == ASSETS.sse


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
    assert "default-src 'none'" in csp and "script-src 'self'" in csp
    assert "unsafe-inline" not in csp
    urls = references(page)
    assert urls, "no references"
    for url in urls:
        unescaped = url.replace("&amp;", "&")
        assert unescaped.startswith("/") and not unescaped.startswith("//"), url
    assert "http://" not in page and "https://" not in page
    assert "<script>" not in page  # no inline script: only src= ones
    assert re.findall(r"<script [^>]*>", page) == [
        f'<script src="{ASSETS.htmx.replace("&", "&amp;")}" defer>',
        f'<script src="{ASSETS.sse}" defer>',
    ]
    expected = f"/events?after={event_id(position)}&amp;reader={reader_token(reader)}"
    assert f'sse-connect="{expected}"' in page
    assert 'style="' not in page  # the CSP allows no inline style


def test_the_page_of_an_empty_shard_connects_from_before_the_first_entry(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        page = respond(live, "GET", "/").body.decode()
        assert 'sse-connect="/events?after=&amp;reader=' in page
        assert respond(live, "GET", "/events?after=&reader=0") == Stream(START, "0")


def test_the_stream_takes_a_reader_token_and_refuses_another_shape(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        assert respond(live, "GET", "/events?reader=0123abcd0123abcd") == Stream(
            None, "0123abcd0123abcd"
        )
        for bad in ("", "XYZ", "0123abcd0123abcd0", "-1"):
            reply = respond(live, "GET", f"/events?reader={bad}")
            assert reply.status == 400, bad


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
            ("/checks", 404),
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
        lsns = re.findall(r'<li class="fact[^"]*" title="LSN (\d+)', page)
        while (more := re.search(r'hx-get="(/fragments/timeline\?before=\d+)"', page)) is not None:
            reply = respond(live, "GET", more[1])
            assert reply.status == 200
            page = reply.body.decode()
            lsns += re.findall(r'<li class="fact[^"]*" title="LSN (\d+)', page)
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


def test_a_stream_from_another_reader_state_is_sent_the_current_one_at_once(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        current = reader_token(live.shard()["reader"])
        events, thread = follow_events(live, keepalive=60, reader="0")
        wait_until(lambda: len(events) == 1)
        quiet, quiet_thread = follow_events(live, keepalive=60, reader=current)
        wait_until(lambda: live.followers == 2)
        live.stop()
        thread.join(5)
        quiet_thread.join(5)
    [event] = events
    assert event.kind == "reader"
    assert event.position == live.position
    assert json.loads(event.data) == live.shard()["reader"]
    assert quiet == []  # it showed the current state already


def test_a_change_of_only_the_reader_state_is_pushed(tmp_path):
    """The poller fails: no audit entry moves, and every follower is told."""
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        events, thread = follow_events(live, keepalive=60, coalesce=0.01)
        wait_until(lambda: live.followers == 1)

        def broken(max_writes=None):
            raise RuntimeError("a bug in the fold")

        live._explorer.read = broken
        poller = threading.Thread(target=live.run, args=(0.01,), daemon=True)
        poller.start()
        poller.join(5)
        wait_until(lambda: len(events) == 1)
        live.stop()
        thread.join(5)
    [event] = events
    assert event.kind == "reader"
    assert json.loads(event.data)["poller_failure"] == "RuntimeError: a bug in the fold"


def test_the_first_catch_up_is_a_reader_change_too(tmp_path):
    """caught_up goes from false to true with the first fold: a follower that
    connected before it is told, after the delta."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        events, thread = follow_events(live, keepalive=60, coalesce=0.01)
        wait_until(lambda: live.followers == 1)
        live.tick()
        wait_until(lambda: len(events) == 2)
        live.stop()
        thread.join(5)
    assert [e.kind for e in events] == ["reset", "reader"]  # a catch-up chunk is history
    assert json.loads(events[1].data)["caught_up"] is True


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
