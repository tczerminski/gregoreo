"""`gregoreo query`'s HTTP: the routes, their refusals, the live stream's framing,
and the command that serves them.

The HTTP layer routes and frames, nothing else: every JSON body is a
LiveShard answer (tests/test_live_shard.py holds those to the evidence
contract), so these tests compare bodies with the LiveShard they were served
from. Servers run in this process on port 0, over data directories a store
writes in `tmp_path`; the `-m process` test runs `python -m gregoreo ingest`
and `python -m gregoreo query` as real processes.
"""

import errno
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from contextlib import contextmanager
from pathlib import Path

import pytest

from gregoreo import open_live_shard
from gregoreo.__main__ import main
from gregoreo.application.live_shard import UNKNOWN, Event, event_id
from gregoreo.domain import Labels
from gregoreo.domain.checks import ThresholdCheck
from gregoreo.domain.episodes import group_key
from gregoreo.infrastructure.query_http import (
    Reply,
    Stream,
    _Server,
    handler,
    respond,
    serve_query,
    sse_frame,
)
from tests.explain_store import WALL, A, Receipts, hot
from tests.ingest_process import ROOT, IngestProcess, series
from tests.stores import open_disk_store
from tests.test_live_shard import audit_writer, fired, lsns_of, restored, wait_until

NOW = WALL + 60_000
KEY_A = group_key(Labels.of({"host": "a"}))


def tree(path: Path) -> list[tuple[str, int, int]]:
    return sorted(
        (str(p.relative_to(path)), s.st_size, s.st_mtime_ns)
        for p in path.rglob("*")
        for s in [p.lstat()]
    )


@contextmanager
def serving(data: Path, config=None, *, live_options=None, **options):
    """`serve_query` on port 0 in a thread, over `data`: (base URL, LiveShard)."""
    bound = threading.Event()
    servers = []

    def ready(server) -> None:
        servers.append(server)
        bound.set()

    with open_live_shard(data, config, clock_ms=lambda: NOW, **(live_options or {})) as live:
        thread = threading.Thread(
            target=serve_query,
            args=(live, "127.0.0.1", 0, ready),
            kwargs={"interval": 0.02, **options},
            daemon=True,
        )
        thread.start()
        assert bound.wait(10)
        host, port = servers[0].server_address[:2]
        try:
            yield f"http://{host}:{port}", live
        finally:
            servers[0].shutdown()
            thread.join(10)
        assert not thread.is_alive()


def get(url: str, path: str, method: str = "GET", headers=None) -> tuple[int, dict, bytes]:
    parsed = urllib.parse.urlsplit(url)
    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
    try:
        connection.putrequest(method, path, skip_accept_encoding=True)
        for name, value in (headers or {}).items():
            connection.putheader(name, value)
        connection.endheaders()
        answer = connection.getresponse()
        return answer.status, dict(answer.getheaders()), answer.read()
    finally:
        connection.close()


def get_json(url: str, path: str) -> tuple[int, dict]:
    status, headers, body = get(url, path)
    assert headers["Content-Type"] == "application/json; charset=utf-8"
    return status, json.loads(body)


def caught_up(live, lsn: int) -> None:
    wait_until(lambda: live.shard()["lsn"] == lsn and live.shard()["reader"]["caught_up"])


# The routes.


def test_each_route_serves_the_live_shards_answer_with_its_lsn(tmp_path):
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
            assert (status, body) == (200, expected), path
            assert body["lsn"] == live.shard()["lsn"], path


def test_the_page_is_html(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with serving(data) as (url, _):
        status, headers, body = get(url, "/")
    assert status == 200
    assert headers["Content-Type"] == "text/html; charset=utf-8"
    assert body.startswith(b"<!DOCTYPE html>")


def test_a_group_of_any_labels_is_reachable_by_its_key(tmp_path):
    """Review Focus 4: labels with `/`, `?`, `%`, unicode and an empty value. The
    group's key is hex, so its address is plain; the answer gives the labels
    back exactly."""
    data = tmp_path / "data"
    labels = {"__name__": "temp", "path": "/a?b=%2F&c#d", "who": "żółw ☃"}
    odd = ThresholdCheck("hot", {"__name__": "temp"}, 0.9, independent_by=["path", "who", "gone"])
    with open_disk_store(data, [odd], Receipts(), lambda: WALL) as store:
        opened = store.append(labels, 1_000, 0.95)
    group = {"gone": "", "path": "/a?b=%2F&c#d", "who": "żółw ☃"}
    key = group_key(Labels.of(group))
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["lsn"] >= opened)
        status, answer = get_json(url, f"/api/alerts/hot/{key}/{opened}")
        assert status == 200 and answer["group"] == group
        query = urllib.parse.urlencode({"check": "hot", "group_key": key, "opening_lsn": opened})
        status, chart = get_json(url, f"/api/series?{query}")
        assert status == 200
        assert chart["series"] == labels and chart["points"] == [[1_000, 0.95]]


def test_a_check_of_any_name_is_reachable_percent_encoded(tmp_path):
    data = tmp_path / "data"
    name = "a/b ?%&+ż"
    odd = ThresholdCheck(name, {"__name__": "temp"}, 0.9, independent_by=["host"])
    with open_disk_store(data, [odd], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, 0.95)
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["lsn"] >= opened)
        quoted = urllib.parse.quote(name, safe="")
        status, answer = get_json(url, f"/api/checks/{quoted}")
        assert status == 200 and answer["name"] == name
        status, answer = get_json(url, f"/api/alerts/{quoted}/{KEY_A}/{opened}")
        assert status == 200 and answer["check"] == name
        series_query = urllib.parse.urlencode(
            {"check": name, "group_key": KEY_A, "opening_lsn": opened}
        )
        status, chart = get_json(url, f"/api/series?{series_query}")
        assert status == 200 and chart["points"] == [[1_000, 0.95]]


# Refusals: 400, 404 and 405, with nothing changed.

REFUSED = [
    # Malformed: 400.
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
    # Unknown: 404.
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
def served(tmp_path_factory):
    """One server for every refusal: they change nothing, so they can share it,
    and each test checks that the state is what it was."""
    data = tmp_path_factory.mktemp("refusals") / "data"
    opened = fired(data)[0]
    with serving(data) as (url, live):
        wait_until(lambda: live.shard()["reader"]["caught_up"] and live.shard()["lsn"] > 0)
        yield url, live, data, opened


@pytest.mark.parametrize(("target", "status"), REFUSED)
def test_a_refused_request_says_why_and_changes_nothing(served, target, status):
    url, live, data, opened = served
    target = target.format(key=KEY_A, opened=opened)
    before = (live.position, live.kept, tree(data))
    answer = respond(live, "GET", target)
    assert isinstance(answer, Reply)
    assert answer.status == status
    assert answer.content_type == "application/json; charset=utf-8"
    assert set(json.loads(answer.body)) == {"error"}
    if target.isascii() and " " not in target:  # http.client refuses to send the others
        got, headers, body = get(url, target)
        assert (got, json.loads(body)) == (status, json.loads(answer.body))
    assert (live.position, live.kept, tree(data)) == before


@pytest.mark.parametrize("method", ["POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"])
def test_anything_but_get_is_405_and_changes_nothing(served, method):
    url, live, data, _ = served
    before = (live.position, live.kept, tree(data))
    status, headers, body = get(url, "/api/shard", method)
    assert status == 405
    assert headers["Allow"] == "GET"
    if method != "HEAD":
        assert set(json.loads(body)) == {"error"}
    assert (live.position, live.kept, tree(data)) == before


def test_the_stream_route_parses_its_position(tmp_path):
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
        assert respond(live, "POST", "/events").status == 405


# The live stream.


def test_sse_frames_an_event_with_one_data_line_per_line():
    event = Event("delta", (10, 2), "a\nb\r\nc\rd")
    assert sse_frame(event) == b"event: delta\nid: 10-2\ndata: a\ndata: b\ndata: c\ndata: d\n\n"
    assert sse_frame(Event("delta", (1, 0), "")) == b"event: delta\nid: 1-0\ndata: \n\n"
    # A trailing newline is a last empty line: the client's join gives it back.
    assert sse_frame(Event("reset", (1, 0), "x\n")) == b"event: reset\nid: 1-0\ndata: x\ndata: \n\n"
    assert sse_frame(Event("reset", (-1, -1), "{}")) == b"event: reset\nid: \ndata: {}\n\n"
    assert sse_frame(None) == b": keepalive\n\n"
    # Line separators other than CR and LF are data, as the SSE parser reads them.
    assert (
        sse_frame(Event("delta", (1, 0), "a b")) == "event: delta\nid: 1-0\ndata: a b\n\n".encode()
    )


class SseClient:
    """A raw EventSource: GET /events, then the events as the SSE parser reads them."""

    def __init__(self, url: str, last_event_id: str | None = None, path: str = "/events") -> None:
        parsed = urllib.parse.urlsplit(url)
        self.socket = socket.create_connection((parsed.hostname, parsed.port), timeout=10)
        request = f"GET {path} HTTP/1.1\r\nHost: test\r\nAccept: text/event-stream\r\n"
        if last_event_id is not None:
            request += f"Last-Event-ID: {last_event_id}\r\n"
        self.socket.sendall((request + "\r\n").encode())
        self.file = self.socket.makefile("rb")
        status = self.file.readline()
        assert status.startswith(b"HTTP/1.0 200"), status
        self.headers = {}
        while (line := self.file.readline()) != b"\r\n":
            name, _, value = line.decode().partition(":")
            self.headers[name] = value.strip()

    def event(self) -> dict:
        fields: dict[str, list[str]] = {}
        while True:
            line = self.file.readline()
            assert line, "the stream ended"
            line = line.decode().rstrip("\n")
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


def test_a_new_audit_write_reaches_a_connected_client_as_one_event(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, serving(data, coalesce=0.01) as (url, live):
        audit.append(restored(1))
        wait_until(lambda: live.shard()["lsn"] == 1)
        client = SseClient(url)
        try:
            assert client.headers["Content-Type"] == "text/event-stream; charset=utf-8"
            assert client.headers["Cache-Control"] == "no-store"
            wait_until(lambda: live.followers == 1)
            audit.append(restored(2, 3))
            event = client.event()
        finally:
            client.close()
    assert event["event"] == "delta"
    assert event["id"] == event_id(live.position)
    assert lsns_of(event["data"].split("\n")) == [2, 3]
    assert event["lines"] == 2  # two entries, two data lines, joined back by the client


def test_a_reconnect_with_last_event_id_gets_exactly_the_missed_changes(tmp_path):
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


def test_a_reconnect_older_than_the_deltas_kept_gets_a_reset(tmp_path):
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
            wait_until(lambda lsn=lsn: live.shard()["lsn"] == lsn)
        client = SseClient(url, seen)
        try:
            event = client.event()
        finally:
            client.close()
    assert (event["event"], event["id"]) == ("reset", event_id(live.position))
    assert json.loads(event["data"])["lsn"] == 3


def test_a_disconnected_client_frees_its_thread(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with serving(data, keepalive=0.02) as (url, live):
        threads = threading.active_count()
        clients = [SseClient(url) for _ in range(3)]
        wait_until(lambda: live.followers == 3)
        assert threading.active_count() == threads + 3
        for client in clients:
            client.close()
        wait_until(lambda: live.followers == 0)
        wait_until(lambda: threading.active_count() == threads)


def test_shutdown_ends_the_streams(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with serving(data) as (url, live):
        client = SseClient(url)
        wait_until(lambda: live.followers == 1)
    # serving's exit shut the server down; the stream ended with it.
    wait_until(lambda: live.followers == 0)
    assert client.file.read() == b": connected\n\n"
    client.close()


# `python -m gregoreo query`.

CHECK = {
    "type": "threshold",
    "name": "hot",
    "matcher": {"__name__": "temp"},
    "threshold": 0.9,
    "independent_by": ["host"],
}


@pytest.fixture
def config(tmp_path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


class Signals:
    def __init__(self) -> None:
        self.handlers: dict[int, object] = {}
        self.installed = threading.Event()

    def __call__(self, number, handler):
        self.handlers[number] = handler
        if len(self.handlers) == 2:
            self.installed.set()


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_query_serves_until_a_signal_and_returns_0(capsys, tmp_path, config, number):
    data = tmp_path / "data"
    fired(data)
    tree_before = tree(data)
    signals = Signals()
    result: list[int] = []
    argv = ["query", "--data", str(data), "--config", str(config), "--port", "0"]
    thread = threading.Thread(
        target=lambda: result.append(main([*argv, "--cache-bytes", "1048576"], on_signal=signals)),
        daemon=True,
    )
    thread.start()
    assert signals.installed.wait(10)
    err = capsys.readouterr().err
    assert err.startswith("gregoreo listening on 127.0.0.1:") and err.count("\n") == 1
    url = "http://" + err.removeprefix("gregoreo listening on ").strip()
    wait_until(lambda: get_json(url, "/api/shard")[1]["reader"]["caught_up"])
    status, answer = get_json(url, "/api/checks/hot")
    assert status == 200
    assert answer["definitions"][f"hot@{hot().version}"]["source"] == "config"
    signals.handlers[number](number, None)
    thread.join(10)
    assert result == [0]
    assert tree(data) == tree_before


def refused(capsys, *argv: str) -> tuple[int, str]:
    code = main(["query", *argv], on_signal=lambda number, handler: None)
    return code, capsys.readouterr().err


def test_query_of_a_missing_data_directory_exits_2(capsys, tmp_path):
    code, err = refused(capsys, "--data", str(tmp_path / "nowhere"), "--port", "0")
    assert code == 2
    assert err.startswith(f"data directory {tmp_path / 'nowhere'}: No such file or directory")
    assert not (tmp_path / "nowhere").exists()


def test_query_with_a_bad_config_exits_2(capsys, tmp_path, config):
    (config / "checks" / "hot.json").write_text("{")
    data = tmp_path / "data"
    data.mkdir()
    code, err = refused(capsys, "--data", str(data), "--config", str(config), "--port", "0")
    assert code == 2 and err.startswith(f"config directory {config}: ")


def test_query_on_a_port_in_use_exits_2(capsys, tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        code, err = refused(capsys, "--data", str(data), "--port", str(port))
    assert code == 2 and err.startswith(f"cannot listen on 127.0.0.1:{port}: ")


@pytest.mark.parametrize("value", ["-1", "lots"])
def test_query_with_bad_cache_bytes_is_a_usage_error(capsys, tmp_path, value):
    with pytest.raises(SystemExit) as exited:
        main(["query", "--data", str(tmp_path), "--cache-bytes", value])
    assert exited.value.code == 2
    assert "--cache-bytes" in capsys.readouterr().err


def test_an_io_error_opening_the_data_exits_70(capsys, monkeypatch, tmp_path):
    def failing(*args, **options):
        raise OSError(errno.EIO, "Input/output error", str(tmp_path))

    monkeypatch.setattr("gregoreo.__main__.open_live_shard", failing)
    code, err = refused(capsys, "--data", str(tmp_path), "--port", "0")
    assert code == 70
    assert err == f"data directory {tmp_path}: Input/output error: {tmp_path}\n"


def test_an_os_error_after_binding_is_not_a_usage_error(monkeypatch, tmp_path):
    class Bound:
        server_address = ("127.0.0.1", 1)

    def serve(live, host, port, ready, **options):
        ready(Bound())
        raise OSError(errno.EBADF, "Bad file descriptor")

    monkeypatch.setattr("gregoreo.__main__.serve_query", serve)
    with pytest.raises(OSError, match="Bad file descriptor"):
        main(["query", "--data", str(tmp_path), "--port", "0"], on_signal=lambda n, h: None)


# A real process.


@pytest.mark.process
def test_query_beside_ingest_end_to_end(tmp_path, config):
    """`ingest` and `query` as real processes on one data directory: a remote
    write fires the check, and `query` shows the alert open."""
    data = tmp_path / "data"
    data.mkdir()
    ingest = IngestProcess(config, data)
    query = subprocess.Popen(
        [sys.executable, "-m", "gregoreo", "query", "--data", str(data)]
        + ["--config", str(config), "--port", "0"],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = query.stderr.readline()
        assert line.startswith("gregoreo listening on 127.0.0.1:"), line
        url = "http://" + line.removeprefix("gregoreo listening on ").strip()
        now = int(time.time() * 1000)
        assert ingest.write([series({"__name__": "temp", "host": "a"}, now, 0.95)]) == 204

        def open_alerts() -> list:
            return get_json(url, "/api/shard")[1]["open_alerts"]

        wait_until(lambda: open_alerts() != [], timeout=20)
        [alert] = open_alerts()
        assert (alert["check"], alert["group"]) == ("hot", {"host": "a"})
        status, chart = get_json(
            url,
            f"/api/series?check=hot&group_key={alert['group_key']}"
            f"&opening_lsn={alert['opened']['lsn']}",
        )
        assert status == 200 and chart["points"] == [[now, 0.95]]
    finally:
        query.send_signal(signal.SIGTERM)
        assert query.wait(20) == 0
        query.stderr.close()
        assert ingest.terminate() == 0


def test_a_client_gone_is_one_log_line_and_a_bug_keeps_its_traceback(tmp_path, capsys, caplog):
    data = tmp_path / "data"
    data.mkdir()
    with serving(data) as (url, live):
        # A second server, bound and never served: enough to call its
        # handler of errors as socketserver does, inside the except.
        server = _Server(("127.0.0.1", 0), handler(0.25, 15.0, 30.0), live)
        try:
            with caplog.at_level("INFO", logger="gregoreo.infrastructure.query_http"):
                try:
                    raise ConnectionResetError("reset by peer")
                except ConnectionResetError:
                    server.handle_error(None, ("127.0.0.1", 1))
            assert "client ('127.0.0.1', 1) gone" in caplog.text
            assert "Traceback" not in capsys.readouterr().err
            try:
                raise ValueError("a bug")
            except ValueError:
                server.handle_error(None, ("127.0.0.1", 1))
            assert "ValueError: a bug" in capsys.readouterr().err
        finally:
            server.server_close()
