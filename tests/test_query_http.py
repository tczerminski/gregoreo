"""`gregoreo query`'s HTTP: the routes, their refusals, the live stream's framing,
and the command that serves them.

The HTTP layer routes and frames, nothing else: every JSON body is a
LiveShard answer (tests/test_live_shard.py holds those to the evidence
contract), so these tests compare bodies with the LiveShard they were served
from. Servers run in this process on port 0, over data directories a store
writes in `tmp_path`; the `-m process` test runs `python -m gregoreo ingest`
and `python -m gregoreo query` as real processes.
"""

import http.client
import json
import re
import socket
import threading
import time
import urllib.parse
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, closing, contextmanager
from http.server import HTTPServer
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.query import open_live_shard
from gregoreo.query.adapters.http.query_http import (
    Reply,
    Stream,
    respond,
    serve_query,
    sse_frame,
)
from gregoreo.query.application.explorer import ConfiguredChecks
from gregoreo.query.application.live_shard import UNKNOWN, Event, LiveShard, event_id
from gregoreo.query.domain.episodes import group_key
from tests.explain_store import WALL, A, Receipts
from tests.page_tools import answered
from tests.serving import WAIT
from tests.stores import open_disk_store
from tests.test_live_shard import KEEPALIVE, audit_writer, fired, lsns_of, restored, wait_until

KEY_A = group_key(Labels.of({"host": "a"}))


def tree(path: Path) -> list[tuple[str, int, int]]:
    return sorted(
        (str(p.relative_to(path)), s.st_size, s.st_mtime_ns)
        for p in path.rglob("*")
        for s in [p.lstat()]
    )


@contextmanager
def serving(
    data: Path,
    config: ConfiguredChecks | None = None,
    *,
    live_options: LiveShard.Options | None = None,
    **options: Any,
) -> Iterator[tuple[str, LiveShard]]:
    """`serve_query` on port 0 in a thread, over `data`: (base URL, LiveShard)."""
    bound = threading.Event()
    servers: list[HTTPServer] = []

    def ready(server: HTTPServer) -> None:
        servers.append(server)
        bound.set()

    with open_live_shard(data, config, **(live_options or {})) as live:
        thread = threading.Thread(
            target=serve_query,
            args=(live, "127.0.0.1", 0, ready),
            kwargs={"interval": 0.02, "keepalive": KEEPALIVE, **options},
            daemon=True,
        )
        thread.start()
        assert bound.wait(WAIT)
        host, port = servers[0].server_address[:2]
        assert isinstance(host, str)
        try:
            yield f"http://{host}:{port}", live
        finally:
            servers[0].shutdown()
            thread.join(WAIT)
        assert not thread.is_alive()


def get(
    url: str, path: str, method: str = "GET", headers: Mapping[str, str] | None = None
) -> tuple[int, dict[str, Any], bytes]:
    parsed = urllib.parse.urlsplit(url)
    assert parsed.hostname is not None, url
    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=WAIT)
    try:
        connection.putrequest(method, path, skip_accept_encoding=True)
        for name, value in (headers or {}).items():
            connection.putheader(name, value)
        connection.endheaders()
        answer = connection.getresponse()
        return answer.status, dict(answer.getheaders()), answer.read()
    finally:
        connection.close()


def get_json(url: str, path: str) -> tuple[int, dict[str, Any]]:
    status, headers, body = get(url, path)
    assert headers["Content-Type"] == "application/json; charset=utf-8"
    return status, json.loads(body)


def caught_up(live: LiveShard, lsn: int) -> None:
    wait_until(lambda: live.shard()["lsn"] == lsn and live.shard()["reader"]["caught_up"])


# The routes.


def test_each_route_serves_the_live_shards_answer_with_its_lsn(tmp_path: Path) -> None:
    data = tmp_path / "data"
    first, second, _ = fired(data)
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["reader"]["caught_up"] and live.shard()["lsn"] > 0)
        answers = {
            "/api/shard": live.shard(),
            "/api/checks/hot": live.check("hot"),
            f"/api/alerts/hot/{KEY_A}/{first}": live.alert("hot", KEY_A, first),
            "/api/timeline": live.timeline(None, 100),
            "/api/timeline?limit=1": live.timeline(None, 1),
            f"/api/timeline?before={second}&limit=1000": live.timeline(second, 1000),
            f"/api/series?check=hot&group_key={KEY_A}&opening_lsn={second}": live.series(
                "hot", KEY_A, second
            ),
        }
        for path, expected in answers.items():
            status, body = get_json(url, path)
            # As JSON: an answer's tuples (a chart's points) are arrays on the wire.
            assert (status, body) == (200, json.loads(json.dumps(expected))), path
            assert body["lsn"] == live.shard()["lsn"], path


def test_the_page_is_html(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with serving(data) as (url, _):
        status, headers, body = get(url, "/")
    assert status == 200
    assert headers["Content-Type"] == "text/html; charset=utf-8"
    assert body.startswith(b"<!DOCTYPE html>")


def test_a_group_of_any_labels_is_reachable_by_its_key(tmp_path: Path) -> None:
    """Review Focus 4: labels with `/`, `?`, `%`, unicode and an empty value. The
    group's key is hex, so its address is plain; the answer gives the labels
    back exactly."""
    data = tmp_path / "data"
    labels = {"__name__": "temp", "path": "/a?b=%2F&c#d", "who": "żółw ☃"}
    odd = Check("hot", {"__name__": "temp"}, 0.9, independent_by=["path", "who", "gone"])
    with open_disk_store(data, [odd], Receipts(), lambda: WALL) as store:
        opened = store.append(labels, 1_000, 0.95)
    assert opened is not None
    group = {"gone": "", "path": "/a?b=%2F&c#d", "who": "żółw ☃"}
    key = group_key(Labels.of(group))
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["lsn"] >= opened)
        status, answer = get_json(url, f"/api/alerts/hot/{key}/{opened}")
        assert status == 200
        assert answer["group"] == group
        query = urllib.parse.urlencode({"check": "hot", "group_key": key, "opening_lsn": opened})
        status, chart = get_json(url, f"/api/series?{query}")
        assert status == 200
        assert chart["series"] == labels
        assert chart["points"] == [[1_000, 0.95]]


def test_a_check_of_any_name_is_reachable_percent_encoded(tmp_path: Path) -> None:
    data = tmp_path / "data"
    name = "a/b ?%&+ż"
    odd = Check(name, {"__name__": "temp"}, 0.9, independent_by=["host"])
    with open_disk_store(data, [odd], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    assert opened is not None
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["lsn"] >= opened)
        quoted = urllib.parse.quote(name, safe="")
        status, answer = get_json(url, f"/api/checks/{quoted}")
        assert status == 200
        assert answer["name"] == name
        status, answer = get_json(url, f"/api/alerts/{quoted}/{KEY_A}/{opened}")
        assert status == 200
        assert answer["check"] == name
        series_query = urllib.parse.urlencode(
            {"check": name, "group_key": KEY_A, "opening_lsn": opened}
        )
        status, chart = get_json(url, f"/api/series?{series_query}")
        assert status == 200
        assert chart["points"] == [[1_000, 0.95]]


# Refusals: 400, 404 and 405, with nothing changed.

REFUSED = [
    # Malformed, so 400.
    ("/api/checks/%zz", 400),
    ("/api/checks/%C5", 400),  # not UTF-8
    ("/api/checks/%", 400),
    ("/api/checks/café", 400),  # not percent-encoded
    ("/api/checks/a b", 400),
    ("/api/alerts/hot/XYZ/1", 400),
    ("/api/alerts/hot/0123456789ABCDEF/1", 400),
    ("/api/alerts/hot/{key}/-1", 400),
    ("/api/alerts/hot/{key}/01", 400),
    ("/api/alerts/hot/{key}/1e3", 400),
    ("/api/alerts/hot/{key}/" + "9" * 30, 400),
    ("/api/shard?x=1", 400),
    ("/api/timeline?limit=0", 400),
    ("/api/timeline?limit=1001", 400),
    ("/api/timeline?limit=", 400),
    ("/api/timeline?before=-5", 400),
    ("/api/timeline?before=1&before=2", 400),
    ("/api/timeline?limit=1&", 400),
    ("/api/timeline?limit", 400),
    ("/api/timeline?lim%zzit=1", 400),
    ("/api/series?check=hot&group_key={key}", 400),
    ("/api/series?check=hot&group_key=zz&opening_lsn=1", 400),
    ("/api/series?check=hot&group_key={key}&opening_lsn=x", 400),
    ("/api/series?check=hot&group_key={key}&opening_lsn=1&extra=1", 400),
    ("/events?after=1", 400),
    ("/events?after=1-2&after=1-2", 400),
    ("api/shard", 400),
    # Unknown, so 404.
    ("/nothing", 404),
    ("/api", 404),
    ("/api/shard/", 404),
    ("/api/checks", 404),
    ("/api/checks/", 404),
    ("/api/checks/cold", 404),
    ("/api/checks/hot/more", 404),
    ("/api/alerts/hot/{key}", 404),
    ("/api/alerts/hot/{key}/1", 404),
    ("/api/alerts/cold/{key}/{opened}", 404),
    ("/api/alerts/hot/{key}/{opened}/more", 404),
    ("/api/series?check=hot&group_key={key}&opening_lsn=1", 404),
    ("/index.html", 404),
]


@pytest.fixture(scope="module")
def served(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[str, LiveShard, Path, int]]:
    """One server for every refusal: they change nothing, so they can share it,
    and each test checks that the state is what it was."""
    data = tmp_path_factory.mktemp("refusals") / "data"
    opened = fired(data)[0]
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["reader"]["caught_up"] and live.shard()["lsn"] > 0)
        yield url, live, data, opened


@pytest.mark.parametrize(("target", "status"), REFUSED)
def test_a_refused_request_says_why_and_changes_nothing(
    served: tuple[str, LiveShard, Path, int], target: str, status: int
) -> None:
    url, live, data, opened = served
    target = target.format(key=KEY_A, opened=opened)
    before = (live.position, live.kept, tree(data))
    answer = answered(live, "GET", target)
    assert isinstance(answer, Reply)
    assert answer.status == status
    assert answer.content_type == "application/json; charset=utf-8"
    assert set(json.loads(answer.body)) == {"error"}
    if target.isascii() and " " not in target:  # http.client refuses to send the others
        got, _, body = get(url, target)
        assert (got, json.loads(body)) == (status, json.loads(answer.body))
    assert (live.position, live.kept, tree(data)) == before


@pytest.mark.parametrize("method", ["POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
def test_anything_but_get_is_405_and_changes_nothing(
    served: tuple[str, LiveShard, Path, int], method: str
) -> None:
    url, live, data, _ = served
    before = (live.position, live.kept, tree(data))
    status, headers, body = get(url, "/api/shard", method)
    assert status == 405
    assert headers["Allow"] == "GET"
    if method != "HEAD":
        assert set(json.loads(body)) == {"error"}
    assert (live.position, live.kept, tree(data)) == before


def test_the_stream_route_parses_its_position(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        assert respond(live, "GET", "/events") == Stream(None)
        assert respond(live, "GET", "/events?after=12-3") == Stream((12, 3))
        assert respond(live, "GET", "/events", "12-3") == Stream((12, 3))
        # The header wins: it is what the browser sends on its own reconnect.
        assert respond(live, "GET", "/events?after=1-0", "12-3") == Stream((12, 3))
        # A header that is not a position: the client missed something unknown.
        assert respond(live, "GET", "/events", "garbage") == Stream(UNKNOWN)
        assert respond(live, "GET", "/events", "") == Stream(None)
        assert answered(live, "POST", "/events").status == 405


# The live stream.


def test_sse_frames_an_event_with_one_data_line_per_line() -> None:
    event = Event("delta", (10, 2), "a\nb\r\nc\rd")
    assert sse_frame(event) == b"event: delta\nid: 10-2\ndata: a\ndata: b\ndata: c\ndata: d\n\n"
    assert sse_frame(Event("delta", (1, 0), "")) == b"event: delta\nid: 1-0\ndata: \n\n"
    # A trailing newline is a last empty line: the client's join gives it back.
    assert sse_frame(Event("reset", (1, 0), "x\n")) == b"event: reset\nid: 1-0\ndata: x\ndata: \n\n"
    assert sse_frame(Event("reset", (-1, -1), "{}")) == b"event: reset\nid: \ndata: {}\n\n"
    assert sse_frame(None) == b": keepalive\n\n"
    # Line separators other than CR and LF are data, as the SSE parser reads them.
    assert (
        sse_frame(Event("delta", (1, 0), "a\u2028b"))
        == "event: delta\nid: 1-0\ndata: a\u2028b\n\n".encode()
    )


class SseClient:
    """A raw EventSource: GET /events, then the events as the SSE parser reads them."""

    def __init__(self, url: str, last_event_id: str | None = None, path: str = "/events") -> None:
        parsed = urllib.parse.urlsplit(url)
        self.socket = socket.create_connection((parsed.hostname, parsed.port), timeout=WAIT)
        request = f"GET {path} HTTP/1.1\r\nHost: test\r\nAccept: text/event-stream\r\n"
        if last_event_id is not None:
            request += f"Last-Event-ID: {last_event_id}\r\n"
        self.file = self.socket.makefile("rb")
        try:
            self.socket.sendall((request + "\r\n").encode())
            status = self.file.readline()
            assert status.startswith(b"HTTP/1.0 200"), status
            self.headers = {}
            while (line := self.file.readline()) != b"\r\n":
                name, _, value = line.decode().partition(":")
                self.headers[name] = value.strip()
        except BaseException:
            self.close()  # the caller gets no client to close
            raise

    def event(self, within: float = WAIT) -> dict[str, Any]:
        """The next event, at most `within` seconds from here: the keepalives keep the
        socket's own timeout from ever firing on a stream that is quiet."""
        fields: dict[str, list[str]] = {}
        deadline = time.monotonic() + within
        while True:
            assert time.monotonic() < deadline, f"no event in {within} s"
            raw = self.file.readline()
            assert raw, "the stream ended"
            line = raw.decode().rstrip("\n")
            if line == "":
                if fields:
                    return {
                        "event": fields["event"][0],
                        "id": fields["id"][0],
                        "data": "\n".join(fields["data"]),
                        "lines": len(fields["data"]),
                    }
                continue
            if line.startswith(":"):
                continue
            name, _, value = line.partition(": ")
            fields.setdefault(name, []).append(value)

    def close(self) -> None:
        self.file.close()
        self.socket.close()


def test_a_new_audit_write_reaches_a_connected_client_as_one_event(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, serving(data, coalesce=0.01) as (url, live):
        audit.append(restored(1))
        wait_until(lambda: live.shard()["lsn"] == 1)
        client = SseClient(url)
        try:
            assert client.headers["Content-Type"] == "text/event-stream; charset=utf-8"
            assert client.headers["Cache-Control"] == "no-store"
            assert client.event()["event"] == "reader"  # every stream starts with it
            audit.append(restored(2, 3))
            event = client.event()
        finally:
            client.close()
    assert event["event"] == "delta"
    assert event["id"] == event_id(live.position)
    assert lsns_of(event["data"].split("\n")) == [2, 3]
    assert event["lines"] == 2  # two entries, two data lines, joined back by the client


def test_a_reconnect_with_last_event_id_gets_exactly_the_missed_changes(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, serving(data, coalesce=0.01) as (url, live):
        audit.append(restored(1))
        wait_until(lambda: live.shard()["lsn"] == 1)
        seen = event_id(live.position)
        audit.append(restored(2))
        audit.append(restored(3))
        wait_until(lambda: live.shard()["lsn"] == 3)
        client = SseClient(url, seen)
        try:
            event = client.event()
        finally:
            client.close()
    assert (event["event"], event["id"]) == ("delta", event_id(live.position))
    assert lsns_of(event["data"].split("\n")) == [2, 3]


def test_a_reconnect_older_than_the_deltas_kept_gets_a_reset(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with (
        audit_writer(data) as audit,
        serving(data, live_options={"kept_deltas": 1}, coalesce=0.01) as (url, live),
    ):
        audit.append(restored(1))
        wait_until(lambda: live.shard()["lsn"] == 1)
        seen = event_id(live.position)
        for lsn in (2, 3):
            audit.append(restored(lsn))
            wait_until(lambda: live.shard()["lsn"] == lsn)  # noqa: B023 (called at once)
        client = SseClient(url, seen)
        try:
            event = client.event()
        finally:
            client.close()
    assert (event["event"], event["id"]) == ("reset", event_id(live.position))
    assert json.loads(event["data"])["lsn"] == 3


def test_a_disconnected_client_frees_its_thread(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with serving(data, keepalive=0.02) as (url, live), ExitStack() as opened:
        threads = threading.active_count()
        clients = [opened.enter_context(closing(SseClient(url))) for _ in range(3)]
        wait_until(lambda: live.followers == 3)
        assert threading.active_count() == threads + 3
        for client in clients:
            client.close()
        wait_until(lambda: live.followers == 0)
        wait_until(lambda: threading.active_count() == threads)


def test_shutdown_ends_the_streams(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    # The client outlives the server, and is closed whatever fails: a socket
    # left open is reported by its finaliser, at some later test.
    with ExitStack() as opened:
        with serving(data) as (url, live):
            # After the poller's first tick: it changes the reader state, which a
            # client connected before it is told in a second event.
            wait_until(lambda: live.shard()["reader"]["caught_up"])
            client = opened.enter_context(closing(SseClient(url)))
            # Parked, not only counted: its first event is sent by then.
            wait_until(lambda: live.parked == 1)
        # serving's exit shut the server down; the stream ended with it.
        wait_until(lambda: live.followers == 0)
        rest = client.file.read()
    assert rest.startswith(b": connected\n\nevent: reader\n")
    assert rest.endswith(b"\n\n")
    assert rest.count(b"event: ") == 1


@pytest.mark.parametrize("gone", [ConnectionResetError, TimeoutError])
def test_a_client_gone_is_one_log_line_and_a_bug_keeps_its_traceback(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    gone: type[OSError],
) -> None:
    data = tmp_path / "data"
    data.mkdir()

    class Done(Exception):
        """Ends `serve_query` once the bound server was asked what this test asks."""

    def ready(server: HTTPServer) -> None:
        # Its handler of errors, called as socketserver does: inside the except.
        with caplog.at_level("INFO", logger="gregoreo.query.adapters.http.query_http"):
            try:
                raise gone("the client went away")
            except gone:
                with socket.socket() as request:
                    server.handle_error(request, ("127.0.0.1", 1))
        assert "client ('127.0.0.1', 1) gone" in caplog.text
        assert "Traceback" not in capsys.readouterr().err
        try:
            raise ValueError("a bug")
        except ValueError:
            with socket.socket() as request:
                server.handle_error(request, ("127.0.0.1", 1))
        assert "ValueError: a bug" in capsys.readouterr().err
        raise Done

    with open_live_shard(data, None) as live, pytest.raises(Done):
        serve_query(live, "127.0.0.1", 0, ready)


# What reaches the server as bytes: every answer is JSON, whatever was sent.


def raw_request(url: str, request: bytes) -> tuple[int, dict[str, Any], bytes]:
    """Send `request` as it is, read the answer to its end: status, headers, body."""
    parsed = urllib.parse.urlsplit(url)
    with socket.create_connection((parsed.hostname, parsed.port), timeout=WAIT) as connection:
        connection.sendall(request)
        answer = b""
        while chunk := connection.recv(65536):
            answer += chunk
    head, _, body = answer.partition(b"\r\n\r\n")
    status_line, *header_lines = head.decode("latin-1").split("\r\n")
    headers = dict(line.split(": ", 1) for line in header_lines)
    return int(status_line.split()[1]), headers, body


RAW = [
    (b"FOO /api/shard HTTP/1.1\r\nHost: x\r\n\r\n", 405),
    (b"TRACE / HTTP/1.1\r\nHost: x\r\n\r\n", 405),
    (b"CONNECT x:1 HTTP/1.1\r\nHost: x\r\n\r\n", 405),
    (b"get /api/shard HTTP/1.1\r\nHost: x\r\n\r\n", 405),  # methods are case-sensitive
    (b"GET /" + b"a" * 70_000 + b" HTTP/1.1\r\nHost: x\r\n\r\n", 414),
    (b"GET / HTTP/1.1\r\n" + b"X: y\r\n" * 120 + b"\r\n", 431),
    (b"GET / HTTP/9.9\r\n\r\n", 505),
    (b"GET / HTTP/1.x\r\n\r\n", 400),
    (b"GET /a b HTTP/1.1\r\n\r\n", 400),
    (b"GET http://x/api/shard HTTP/1.1\r\nHost: x\r\n\r\n", 400),
    (b"GET //api/shard HTTP/1.1\r\nHost: x\r\n\r\n", 200),
]


@pytest.mark.parametrize(("request_bytes", "status"), RAW)
def test_any_request_is_answered_json_with_a_documented_status(
    served: tuple[str, LiveShard, Path, int], request_bytes: bytes, status: int
) -> None:
    """The standard library's own refusals (a method with no handler, a target
    too long, too many headers, a bad version) answer as the routes do: JSON
    `{"error": ...}`, never its HTML page; and nothing changes."""
    url, live, data, _ = served
    before = (live.position, live.kept, tree(data))
    got, headers, body = raw_request(url, request_bytes)
    assert got == status
    assert headers["Content-Type"] == "application/json; charset=utf-8"
    answer = json.loads(body)
    assert ("error" in answer) == (status != 200)
    if status == 405:
        assert headers["Allow"] == "GET"
    assert (live.position, live.kept, tree(data)) == before


def test_a_refused_two_word_request_gets_a_status_line(
    served: tuple[str, LiveShard, Path, int],
) -> None:
    """`POST /api/shard`: two words, so a request line of HTTP/0.9's shape,
    but HTTP/0.9 has GET alone, so it is refused, and the refusal goes out
    with a status line and headers, then JSON `{"error"}`. It had the bare
    body (HTTP/0.9's) on CPython 3.14.5 and a status line on 3.14.11,
    whose `parse_request` clears `request_version` before refusing: the
    answer followed the standard library's patch version."""
    url, _, _, _ = served
    assert_status_line_and_json(raw_answer(url, b"POST /api/shard\r\n"))


def test_a_request_line_split_by_a_no_break_space_still_gets_a_status_line(
    served: tuple[str, LiveShard, Path, int],
) -> None:
    """`0 \\xa0 HTTP/1.1`: a method, a target that is the one byte 0xA0 (NBSP
    in latin-1, as the standard library reads the line), and a version,
    split by spaces. Counted with `str.split()`, which splits on NBSP too,
    it was two words: the refusal kept HTTP/0.9 and went out as a bare body
    with no status line (found by the socket fuzz test,
    tests/test_fuzz_decoders.py). Three words separated by spaces: a status
    line, then JSON `{"error"}`."""
    url, _, _, _ = served
    parsed = urllib.parse.urlsplit(url)
    with socket.create_connection((parsed.hostname, parsed.port), timeout=WAIT) as connection:
        connection.sendall(b"0 \xa0 HTTP/1.1\r\n\r\n")
        answer = b""
        while chunk := connection.recv(65536):
            answer += chunk
    assert re.match(rb"HTTP/1\.[01] [1-5]\d\d ", answer), answer[:80]
    head, _, body = answer.partition(b"\r\n\r\n")
    assert b"Content-Type: application/json; charset=utf-8" in head, head
    assert set(json.loads(body)) == {"error"}


def raw_answer(url: str, line: bytes) -> bytes:
    """Everything a real server answers to `line`, read to the connection's end."""
    parsed = urllib.parse.urlsplit(url)
    with socket.create_connection((parsed.hostname, parsed.port), timeout=WAIT) as connection:
        connection.sendall(line)
        answer = b""
        while chunk := connection.recv(65536):
            answer += chunk
    return answer


def http_0_9(line: bytes) -> bool:
    """Whether a request line is a real HTTP/0.9 request: `GET` and a target,
    two words split on any whitespace and on SP alone alike (`GET /`). Only
    it gets the bare body HTTP/0.9 has; every refused request line, a
    two-word one with another method (`BAD /`) included, gets a status
    line, whatever the standard library's version leaves in
    `request_version`."""
    text = line.split(b"\r\n")[0].decode("latin-1")
    words = text.split(" ")
    return len(text.split()) == 2 and len(words) == 2 and words[0] == "GET"


def assert_status_line_and_json(answer: bytes) -> None:
    assert re.match(rb"HTTP/1\.[01] [1-5]\d\d ", answer), answer[:80]
    head, _, body = answer.partition(b"\r\n\r\n")
    assert b"Content-Type: application/json; charset=utf-8" in head, head
    assert set(json.loads(body)) == {"error"}, body


STATUS_LINE_CASES = {
    "nbsp-in-the-target": b"X \xa0 HTTP/1.1\r\n\r\n",
    "nbsp-before-a-version-from-2": b"GET /\xa0HTTP/2.0\r\n\r\n",
    "nbsp-before-a-junk-version": b"GET /\xa0HTTP/x\r\n\r\n",
    "tab-before-a-version-from-2": b"GET /\tHTTP/2.0\r\n\r\n",
    "an-http-0-9-refusal-split-by-a-tab": b"BAD\t/\r\n\r\n",
    "an-http-0-9-refusal-with-a-trailing-space": b"BAD / \r\n\r\n",
    "sp-before-a-version-from-2": b"GET / HTTP/2.0\r\n\r\n",
}
"""The socket probes of the request line's separators (the regression the
no-break space fix opened, and its neighbours): none is a real HTTP/0.9
GET, so its refusal goes out with a status line. `split(" ")` alone counted `GET /\tHTTP/2.0` and
`GET /\xa0HTTP/2.0` as two words, and the client that sent a version got a
bare body; `split()` alone counted `0 \xa0 HTTP/1.1` as two."""


@pytest.mark.parametrize("line", STATUS_LINE_CASES.values(), ids=STATUS_LINE_CASES.keys())
def test_a_request_line_that_is_not_http_0_9_gets_a_status_line(
    served: tuple[str, LiveShard, Path, int], line: bytes
) -> None:
    url, _, _, _ = served
    assert not http_0_9(line)
    assert_status_line_and_json(raw_answer(url, line))


BAD_SLASH = (
    b"HTTP/1.0 400 Bad HTTP/0.9 request type ('BAD')\r\n"
    b"Server: *\r\n"
    b"Date: *\r\n"
    b"Content-Type: application/json; charset=utf-8\r\n"
    b"Content-Length: 45\r\n"
    b"Connection: close\r\n"
    b"\r\n"
    b'{"error":"Bad HTTP/0.9 request type (\'BAD\')"}'
)
"""What gregoreo sends for `BAD /`, byte for byte, but for the values of
`Server` (it names the Python version) and `Date`."""


def test_a_two_word_refusal_is_the_same_bytes_whatever_the_python(
    served: tuple[str, LiveShard, Path, int],
) -> None:
    """`BAD /`: a refusal of HTTP/0.9's shape. CPython 3.14.5 left
    `request_version` at HTTP/0.9 when it refused it, and 3.14.11 clears it
    first, so the same server sent a bare body on one and a status line on
    the other. gregoreo's answer must not depend on the standard library's
    patch version: it is these bytes on both."""
    url, _, _, _ = served
    line = b"BAD /\r\n\r\n"
    assert not http_0_9(line)
    answer = raw_answer(url, line)
    masked = re.sub(rb"(?m)^(Server|Date): [^\r]*\r$", rb"\1: *\r", answer)
    assert masked == BAD_SLASH, answer


def test_a_real_http_0_9_get_keeps_its_bare_body(served: tuple[str, LiveShard, Path, int]) -> None:
    """`GET /api/shard`, two words: HTTP/0.9, answered with its body alone, no
    status line and no headers, as HTTP/0.9 reads it."""
    url, _, _, _ = served
    line = b"GET /api/shard\r\n"
    assert http_0_9(line)
    answer = raw_answer(url, line)
    assert not answer.startswith(b"HTTP/"), answer[:80]
    assert "lsn" in json.loads(answer), answer[:80]


def test_a_refused_head_request_gets_headers_only(served: tuple[str, LiveShard, Path, int]) -> None:
    url, _, _, _ = served
    parsed = urllib.parse.urlsplit(url)
    with socket.create_connection((parsed.hostname, parsed.port), timeout=WAIT) as connection:
        connection.sendall(b"HEAD / HTTP/1.1\r\n" + b"X: y\r\n" * 120 + b"\r\n")
        answer = b""
        while chunk := connection.recv(65536):
            answer += chunk
    head, _, body = answer.partition(b"\r\n\r\n")
    assert head.startswith(b"HTTP/1.0 431 ")
    assert b"Content-Type: application/json; charset=utf-8" in head
    assert body == b""


# A page's wrong address: a page, not JSON.

PAGE_NOT_FOUND = [
    "/checks/cold",
    "/checks?name=cold",
    "/alerts/cold/{key}/{opened}",
    "/alerts/hot/{key}/1",
    "/alerts?check=hot&group_key={key}&opening_lsn=1",
]
"""A page route whose check or episode the audit does not hold: a stale link
from a chat lands here, in a browser."""


@pytest.mark.parametrize("target", PAGE_NOT_FOUND)
def test_a_pages_wrong_address_is_an_html_page_with_a_way_back(
    served: tuple[str, LiveShard, Path, int], target: str
) -> None:
    """A browser shown `{"error": ...}` is at a dead end: a page route
    answers 404 with an HTML page that says what is missing and links back
    to the status page, and changes nothing. Its API twin stays JSON
    (above)."""
    url, live, data, opened = served
    target = target.format(key=KEY_A, opened=opened)
    before = (live.position, live.kept, tree(data))
    answer = answered(live, "GET", target)
    assert isinstance(answer, Reply)
    assert answer.status == 404, (target, answer.status)
    assert answer.content_type.startswith("text/html"), (target, answer.content_type)
    page = answer.body.decode()
    assert page.lstrip().lower().startswith("<!doctype html"), page[:80]
    assert re.search(r'<a\s[^>]*href="/"', page), page
    with pytest.raises(json.JSONDecodeError):
        json.loads(page)
    got, _, body = get(url, target)
    assert (got, body) == (404, answer.body)
    assert (live.position, live.kept, tree(data)) == before
