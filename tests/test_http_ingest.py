import contextlib
import http.client
import random
import struct
import threading
import urllib.error
import urllib.request
from collections.abc import Iterable, Iterator, Mapping
from email.message import Message
from pathlib import Path
from typing import Any

import cramjam
import pytest
import zstandard
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.facts.domain import Labels, Sample, SampleAppended, SeriesDefined
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check, Notification
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import segment_name
from gregoreo.facts.infrastructure.wal import WriteAheadLog
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.adapters.remote_write import http_ingest
from gregoreo.ingest.adapters.remote_write.http_ingest import (
    MAX_BODY,
    MAX_DECOMPRESSED,
    PATH,
    WRITE_PATH,
    TextParser,
    answer,
    decode_write_request,
    serve,
    to_samples,
)
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.domain.label_rules import normalize_labels
from tests.background import in_background
from tests.rw_reference import encode_write_request
from tests.serving import WAIT, serving_store, woken_and_stopped
from tests.stores import log_of, open_disk_store
from tests.traced_memory import traced_peak


def test_parses_labels_value_and_timestamp() -> None:
    samples, errors = TextParser().parse('cpu{job="api",host="a"} 0.5 1000\n', now_ms=7)
    assert errors == []
    assert samples == [({"__name__": "cpu", "job": "api", "host": "a"}, 1000, 0.5)]


def test_missing_timestamp_is_the_time_of_the_request() -> None:
    samples, _ = TextParser().parse("up 1", now_ms=42)
    assert samples == [({"__name__": "up"}, 42, 1.0)]


def test_label_values_may_hold_escapes_braces_and_spaces() -> None:
    line = r'm{a="x \"q\" } y",b="back\\slash",c="new\nline"} 2 5'
    samples, errors = TextParser().parse(line, now_ms=0)
    assert errors == []
    assert samples[0][0] == {
        "__name__": "m",
        "a": 'x "q" } y',
        "b": "back\\slash",
        "c": "new\nline",
    }


def test_comments_and_blank_lines_are_skipped_bad_lines_reported() -> None:
    body = "# HELP m help\n\nm 1 5\nm{a=1} 2 5\nm notanumber 5\n"
    samples, errors = TextParser().parse(body, now_ms=0)
    assert [s[2] for s in samples] == [1.0]
    assert len(errors) == 2
    assert errors[0].startswith("line 4:")
    assert errors[1].startswith("line 5:")


# Everything `str.splitlines()` cuts at besides "\n" and "\r\n". None of them ends
# a line of the text format: each may stand, unescaped, in a label value.
_NOT_LINE_ENDS = [
    pytest.param("\u2028", id="line-separator"),
    pytest.param("\u2029", id="paragraph-separator"),
    pytest.param("\x85", id="next-line"),
    pytest.param("\v", id="vertical-tab"),
    pytest.param("\f", id="form-feed"),
    pytest.param("\x1c", id="file-separator"),
    pytest.param("\x1d", id="group-separator"),
    pytest.param("\x1e", id="record-separator"),
    pytest.param("\r", id="lone-carriage-return"),
]


@pytest.mark.parametrize("c", _NOT_LINE_ENDS)
def test_only_a_newline_ends_a_line_not_a_character_in_a_label_value(c: str) -> None:
    # Cut at `c`, the second half, `y"} 1 5`, was a sample of a series named `y"}`.
    samples, errors = TextParser().parse(f'm{{a="x{c}y"}} 1 5\n', 0)
    assert samples == [({"__name__": "m", "a": f"x{c}y"}, 5, 1.0)]
    assert errors == []


@pytest.mark.parametrize("c", _NOT_LINE_ENDS)
def test_a_comment_goes_on_to_the_newline(c: str) -> None:
    # Cut at `c`, the rest of the comment was a sample nobody sent.
    samples, errors = TextParser().parse(f"# HELP m help{c}m 2 5\nm 1 5\n", 0)
    assert samples == [({"__name__": "m"}, 5, 1.0)]
    assert errors == []


@pytest.mark.parametrize("c", _NOT_LINE_ENDS)
def test_two_samples_without_a_newline_between_them_are_one_bad_line(c: str) -> None:
    samples, errors = TextParser().parse(f"a 1 5{c}b 2 5\nc 3 5\n", 0)
    assert samples == [({"__name__": "c"}, 5, 3.0)]
    assert len(errors) == 1
    assert errors[0].startswith("line 1:")


@pytest.mark.parametrize("c", _NOT_LINE_ENDS)
def test_an_error_names_the_line_counted_in_newlines(c: str) -> None:
    # The number is what an editor or `sed -n 3p` shows the sender.
    samples, errors = TextParser().parse(f'# x{c}y\nm{{a="x{c}y"}} 1 5\nm notanumber 5\n', 0)
    assert samples == [({"__name__": "m", "a": f"x{c}y"}, 5, 1.0)]
    assert len(errors) == 1
    assert errors[0].startswith("line 3:")


@pytest.mark.parametrize("c", [*_NOT_LINE_ENDS, pytest.param(" ", id="space")])
@pytest.mark.parametrize("before", ["a 1 5", "a"], ids=["a-sample", "a-word"])
def test_a_metric_name_with_a_blank_inside_is_refused(before: str, c: str) -> None:
    # Two samples with no newline between them, of which only the last has labels:
    # everything before the brace, `a 1 5` and all, was taken as the metric name.
    # After a word alone `c` is the only blank: a check for spaces misses it.
    samples, errors = TextParser().parse(f'{before}{c}b{{x="1"}} 2 5\nc 3 5\n', 0)
    assert samples == [({"__name__": "c"}, 5, 3.0)]
    assert len(errors) == 1
    assert errors[0].startswith("line 1:")


@pytest.mark.parametrize("name", ["up ", "up\t", "up  ", " up", "\tup "])
def test_blanks_around_a_metric_name_are_not_part_of_it(name: str) -> None:
    samples, errors = TextParser().parse(f'{name}{{job="a"}} 1 5\n', 0)
    assert samples == [({"__name__": "up", "job": "a"}, 5, 1.0)]
    assert errors == []


def test_blank_lines_before_the_first_sample_are_counted() -> None:
    samples, errors = TextParser().parse("\n\nm notanumber 5\n", 0)
    assert samples == []
    assert len(errors) == 1
    assert errors[0].startswith("line 3:")


def test_a_carriage_return_before_the_newline_is_not_part_of_the_line() -> None:
    samples, errors = TextParser().parse("a 1 5\r\nb 2 5\r\n", 0)
    assert samples == [({"__name__": "a"}, 5, 1.0), ({"__name__": "b"}, 5, 2.0)]
    assert errors == []
    samples, errors = TextParser().parse("a 1 5\r\n\r\nb notanumber 5\r\n", 0)
    assert samples == [({"__name__": "a"}, 5, 1.0)]
    assert len(errors) == 1
    assert errors[0].startswith("line 3:")


def test_a_label_set_is_parsed_once() -> None:
    parser = TextParser()
    first, _ = parser.parse('m{a="1"} 1 1', now_ms=0)
    second, _ = parser.parse('m{a="1"} 2 2', now_ms=0)
    assert first[0][0] is second[0][0]


class _Recorder:
    def __init__(self) -> None:
        self.decisions: list[Notification] = []

    def notify(self, notification: Notification) -> tuple[()]:
        self.decisions.append(notification)
        return ()

    def told(self) -> list[tuple[Alert.State, str]]:
        """Each notification's new state and host: every one a transition."""
        told = []
        for t in self.decisions:
            assert isinstance(t, AlertTransition), t
            told.append((t.to_state, dict(t.labels.pairs)["host"]))
        return told


@pytest.fixture
def server(tmp_path: Path) -> Iterator[tuple[str, TimeSeriesStore, _Recorder]]:
    recorder = _Recorder()
    check = Check("hot", {"job": "api"}, threshold=0.9)
    store = open_disk_store(tmp_path / "data", [check], recorder)
    with serving_store(store) as (url, serving, _):
        yield url, store, recorder
        # Saves each test here the idle loop's half second. A stop that no
        # client follows is tests/test_serve_loop.py's.
        woken_and_stopped(serving)


def _post(url: str, body: str) -> tuple[int, str]:
    req = urllib.request.Request(url + PATH, data=body.encode(), method="POST")
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        with e:  # its body is a temporary file: closed, not left to the collector
            return e.code, e.read().decode()


def test_one_request_is_one_batch_and_checks_run_before_the_response(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, _, recorder = server
    status, _ = _post(url, 'temp{job="api",host="a"} 0.5 1000\ntemp{job="api",host="b"} 0.95 1000')
    assert status == 204
    assert recorder.told() == [(Alert.State.FIRING, "b")]


def test_rejected_samples_are_reported_and_the_rest_written(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    _post(url, 'temp{job="api"} 0.5 2000')
    status, body = _post(url, 'temp{job="api"} 0.95 1000\ntemp{job="db"} 0.5 1000\nbroken')
    assert status == 400
    assert "sample 0" in body
    assert "line 3" in body
    assert store.latest({"job": "db"})  # the valid sample was written


def test_a_label_value_with_line_separators_is_one_series_in_the_log(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    value = "x\u2028\u2029\x85\v\f\x1c\x1d\x1e\ry"
    assert _post(url, f'm{{a="{value}"}} 1 1000\n') == (204, "")
    # The log, not the store's memory: a series defined there by mistake stays.
    events = [e.event for e in log_of(store).replay(0)]  # the store has the directory
    defined = [e for e in events if isinstance(e, SeriesDefined)]
    assert [e.labels for e in defined] == [Labels.of({"__name__": "m", "a": value})]
    assert [e for e in events if isinstance(e, SampleAppended)] == [
        SampleAppended(defined[0].series_id, Sample(1000, 1.0))
    ]


def test_a_metric_name_with_a_blank_inside_defines_no_series_in_the_log(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    status, body = _post(url, 'a 1 1000\rb{x="1"} 2 1000\nc 3 1000\n')
    # The log, not the store's memory: a series defined there by mistake stays.
    events = [e.event for e in log_of(store).replay(0)]  # the store has the directory
    defined = [e for e in events if isinstance(e, SeriesDefined)]
    assert [e.labels for e in defined] == [Labels.of({"__name__": "c"})]
    assert [e for e in events if isinstance(e, SampleAppended)] == [
        SampleAppended(defined[0].series_id, Sample(1000, 3.0))
    ]
    assert status == 400
    assert "line 1:" in body


def test_health_and_unknown_paths(server: tuple[str, TimeSeriesStore, _Recorder]) -> None:
    url, _, _ = server
    with urllib.request.urlopen(url + "/health") as r:
        assert r.read() == b"OK"
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(url + "/nope")
    e.value.close()
    assert e.value.code == 404


@pytest.mark.parametrize(
    "line",
    [
        'm{a="1" 1',  # labels never closed
        '{a="1"} 1',  # no __name__
        'm{a="1",a="2"} 1',  # a label name twice
        "m 1 2 3",  # a field too many
        'm{a="1",b} 1',  # a label without a value
    ],
)
def test_an_unparsable_line_is_reported_and_the_rest_kept(line: str) -> None:
    samples, errors = TextParser().parse(f"ok 1 5\n{line}\n", now_ms=0)
    assert [s[2] for s in samples] == [1.0]
    assert len(errors) == 1
    assert errors[0].startswith("line 2:")


def test_label_sets_past_the_cache_limit_are_parsed_each_time() -> None:
    parser = TextParser(max_cached=1)
    parser.parse('m{a="1"} 1 1', now_ms=0)
    first, _ = parser.parse('m{a="2"} 1 1', now_ms=0)
    second, _ = parser.parse('m{a="2"} 2 2', now_ms=0)
    assert first[0][0] == second[0][0]
    assert first[0][0] is not second[0][0]


def test_posting_to_another_path_is_not_found(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    req = urllib.request.Request(url + "/api/v1/other", data=b"m 1", method="POST")
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(req)
    e.value.close()
    assert e.value.code == 404
    assert _wal_bytes(tmp_path) == before


def test_serve_without_a_ready_callback_just_serves(monkeypatch: pytest.MonkeyPatch) -> None:
    # Nobody is told the server, so the test takes it as it starts to listen.
    servers: list[http_ingest.IngestServer] = []
    listening = threading.Event()
    activate = http_ingest.IngestServer.server_activate

    def activated(server: http_ingest.IngestServer) -> None:
        activate(server)
        servers.append(server)
        listening.set()

    monkeypatch.setattr(http_ingest.IngestServer, "server_activate", activated)
    serving = in_background(serve, open_memory_store(MemoryMedium()), port=0)
    assert listening.wait(WAIT), "serve never listened"
    [server] = servers
    host, port = server.server_address[:2]
    assert host == "127.0.0.1"
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=WAIT) as r:
        assert r.read() == b"OK"
    server.stop()
    serving.result(WAIT)


# --- Prometheus remote write 1.0 at /api/v1/write (docs/adr/0033) ---------------

PROTOBUF = "application/x-protobuf"


def _rw(
    url: str,
    body: bytes,
    *,
    content_type: str = PROTOBUF,
    encoding: str | None = "snappy",
    query: str = "",
) -> tuple[int, str]:
    """POST `body` to the remote write path with the headers Prometheus sends."""
    headers = {"X-Prometheus-Remote-Write-Version": "0.1.0", "Content-Type": content_type}
    if encoding is not None:
        headers["Content-Encoding"] = encoding
    req = urllib.request.Request(url + WRITE_PATH + query, data=body, headers=headers)
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        with e:  # its body is a temporary file: closed, not left to the collector
            return e.code, e.read().decode()


def _series(
    labels: Mapping[str, str], *samples: tuple[int, float], histograms: int = 0
) -> TimeSeries:
    return TimeSeries(tuple(labels.items()), tuple(samples), histograms)


def _wal_bytes(tmp_path: Path) -> dict[Path, bytes]:
    """Everything on disk: a request that wrote nothing leaves it byte for byte."""
    return {f: f.read_bytes() for f in tmp_path.rglob("*") if f.is_file()}


def _stored(
    store: TimeSeriesStore, matcher: dict[str, str]
) -> list[tuple[dict[str, str], int, float]]:
    """(labels, timestamp, value) of the newest sample of each matching series, in label order."""
    rows = [(dict(labels.pairs), s.timestamp, s.value) for _, labels, s in store.latest(matcher)]
    return sorted(rows, key=lambda row: sorted(row[0].items()))


@pytest.mark.parametrize(
    "content_type",
    [
        PROTOBUF,
        f"{PROTOBUF}; proto=prometheus.WriteRequest",
        f'{PROTOBUF};proto="prometheus.WriteRequest"',
    ],
)
def test_remote_write_is_written_and_answered_204(
    server: tuple[str, TimeSeriesStore, _Recorder], content_type: str
) -> None:
    url, store, recorder = server
    body = encode_write_request(
        [
            _series({"__name__": "temp", "job": "api", "host": "a"}, (1000, 0.5)),
            _series({"__name__": "temp", "job": "api", "host": "b"}, (1000, 0.95)),
        ]
    )
    assert _rw(url, body, content_type=content_type) == (204, "")
    # Checks ran before the answer, as for the text endpoint (ADR 0015).
    assert recorder.told() == [(Alert.State.FIRING, "b")]
    assert _stored(store, {"__name__": "temp"}) == [
        ({"__name__": "temp", "job": "api", "host": "a"}, 1000, 0.5),
        ({"__name__": "temp", "job": "api", "host": "b"}, 1000, 0.95),
    ]


def test_missing_content_type_is_remote_write_1_0(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    # As Prometheus' own receiver does: no Content-Type means 1.0, not text/plain.
    # http.client, because urllib adds a form Content-Type to any POST with data.
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))])
    host, port = url.removeprefix("http://").split(":")
    with contextlib.closing(http.client.HTTPConnection(host, int(port), timeout=WAIT)) as conn:
        conn.request("POST", WRITE_PATH, body=body, headers={"Content-Encoding": "snappy"})
        response = conn.getresponse()
        assert (response.status, response.read()) == (204, b"")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_v2_proto_is_415(server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = encode_write_request([_series({"__name__": "m"}, (1, 1.0))])
    status, text = _rw(url, body, content_type=f"{PROTOBUF};proto=io.prometheus.write.v2.Request")
    assert status == 415
    assert "io.prometheus.write.v2.Request is not supported" in text
    assert _wal_bytes(tmp_path) == before


def test_another_content_type_is_415(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = encode_write_request([_series({"__name__": "m"}, (1, 1.0))])
    status, text = _rw(url, body, content_type="application/json")
    assert status == 415
    assert "Content-Type 'application/json' is not supported" in text
    assert _wal_bytes(tmp_path) == before


def test_missing_snappy_encoding_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = encode_write_request([_series({"__name__": "m"}, (1, 1.0))], snappy=False)
    status, text = _rw(url, body, encoding=None)
    assert status == 400
    assert text == "remote write needs Content-Encoding: snappy or zstd\n"
    assert _wal_bytes(tmp_path) == before


def test_bad_snappy_is_400(server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _rw(url, b"\x05\x00a")  # declares 5 bytes, holds 1
    assert status == 400
    assert "snappy block is shorter than its declared length" in text
    assert _wal_bytes(tmp_path) == before


def test_bad_protobuf_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = bytes(cramjam.snappy.compress_raw(b"\x0a\x05ab"))  # a series of 5 bytes, 2 sent
    status, text = _rw(url, body)
    assert status == 400
    assert "runs past the end of its message" in text
    assert _wal_bytes(tmp_path) == before


def test_body_over_limit_is_413(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    # Only the header claims the size: the server must refuse on it, before
    # reading (or receiving) a byte of the body.
    host, port = url.removeprefix("http://").split(":")
    with contextlib.closing(http.client.HTTPConnection(host, int(port), timeout=WAIT)) as conn:
        conn.putrequest("POST", WRITE_PATH)
        conn.putheader("Content-Type", PROTOBUF)
        conn.putheader("Content-Encoding", "snappy")
        conn.putheader("Content-Length", str(MAX_BODY + 1))
        conn.endheaders()
        response = conn.getresponse()
        assert response.status == 413
        assert f"body of {MAX_BODY + 1} bytes, limit is {MAX_BODY}" in response.read().decode()
    assert _wal_bytes(tmp_path) == before


@pytest.mark.parametrize("length", ["many", "-1"])
def test_a_content_length_that_is_not_a_size_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path, length: str
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    host, port = url.removeprefix("http://").split(":")
    with contextlib.closing(http.client.HTTPConnection(host, int(port), timeout=WAIT)) as conn:
        conn.putrequest("POST", WRITE_PATH)
        conn.putheader("Content-Length", length)
        conn.endheaders()
        response = conn.getresponse()
        assert response.status == 400
        assert f"Content-Length {length!r} is not a size" in response.read().decode()
    assert _wal_bytes(tmp_path) == before


def _raw_post(
    url: str, path: str, headers: Mapping[str, str | int], body: bytes = b""
) -> tuple[int, str]:
    """POST with exactly these headers: http.client adds no Content-Length of its own."""
    host, port = url.removeprefix("http://").split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=WAIT)
    try:
        conn.putrequest("POST", path)
        for name, value in headers.items():
            conn.putheader(name, value)
        conn.endheaders(body or None)
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()


@pytest.mark.parametrize("path", [PATH, WRITE_PATH])
def test_a_missing_content_length_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path, path: str
) -> None:
    # Without it the body's end is unknown (a chunked body, or one that runs
    # to the close): reading none and answering 204 would be a 2xx for data
    # that was never written.
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _raw_post(url, path, {"Content-Encoding": "snappy"}, b"up 1 1000\n")
    assert status == 400
    assert "Content-Length is required" in text
    assert _wal_bytes(tmp_path) == before


@pytest.mark.parametrize("length", ["many", "-1"])
def test_a_text_content_length_that_is_not_a_size_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path, length: str
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _raw_post(url, PATH, {"Content-Length": length})
    assert status == 400
    assert f"Content-Length {length!r} is not a size" in text
    assert _wal_bytes(tmp_path) == before


def test_a_text_body_over_limit_is_413_unread(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    # The same limit as remote write, on the header: one request is in memory
    # at a time, and this bounds it.
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _raw_post(url, PATH, {"Content-Length": str(MAX_BODY + 1)})
    assert status == 413
    assert f"body of {MAX_BODY + 1} bytes, limit is {MAX_BODY}" in text
    assert _wal_bytes(tmp_path) == before


def test_an_empty_text_body_is_204_and_writes_nothing(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    assert _raw_post(url, PATH, {"Content-Length": "0"}) == (204, "")
    assert _wal_bytes(tmp_path) == before


def test_an_empty_content_type_is_remote_write_1_0(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    # An empty value says no more than an absent header (ADR 0033), so it is
    # read the same way, as 1.0; email's parser would report it as text/plain.
    url, store, _ = server
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))])
    headers: dict[str, str | int] = {
        "Content-Type": "",
        "Content-Encoding": "snappy",
        "Content-Length": len(body),
    }
    assert _raw_post(url, WRITE_PATH, headers, body) == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_an_unparsable_content_type_is_named_as_sent(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    # email's parser reads a value without a "/" as text/plain; the answer
    # names what the sender sent, not that guess.
    url, _, _ = server
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))])
    status, text = _rw(url, body, content_type="protobuf")
    assert (status, text) == (
        415,
        "Content-Type 'protobuf' is not supported, only application/x-protobuf\n",
    )


def test_declared_length_over_limit_is_413(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    declared = MAX_DECOMPRESSED + 1
    preamble = bytearray()
    while declared >= 0x80:
        preamble.append(declared & 0x7F | 0x80)
        declared >>= 7
    preamble.append(declared)
    status, text = _rw(url, bytes(preamble))  # 4 bytes asking for 64 MiB + 1
    assert status == 413
    assert f"declares {MAX_DECOMPRESSED + 1} bytes, limit is {MAX_DECOMPRESSED}" in text
    assert _wal_bytes(tmp_path) == before


def test_rejected_samples_are_400_and_the_rest_written(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    api = {"__name__": "temp", "job": "api"}
    assert _rw(url, encode_write_request([_series(api, (2000, 0.5))]))[0] == 204
    body = encode_write_request(
        [
            _series(api, (1000, 0.95)),  # older than the stored one
            _series({"__name__": "temp", "job": "db"}, (1000, 0.5)),
        ]
    )
    status, text = _rw(url, body)
    assert status == 400
    assert text.startswith("sample 0: ")
    assert len(text.splitlines()) == 1
    assert _stored(store, {"__name__": "temp"}) == [
        ({"__name__": "temp", "job": "api"}, 2000, 0.5),
        ({"__name__": "temp", "job": "db"}, 1000, 0.5),
    ]


def test_native_histograms_are_rejected_and_counted(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    body = encode_write_request(
        [
            _series({"__name__": "latency"}, histograms=2),
            _series({"__name__": "up"}, (1000, 1.0)),
        ]
    )
    status, text = _rw(url, body)
    assert status == 400
    assert text == "series 0: 2 native histograms dropped, only float samples are stored\n"
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def _varint(value: int) -> bytes:
    out = bytearray()
    while value >= 0x80:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _ld(number: int, payload: bytes) -> bytes:
    """A length-delimited protobuf field."""
    return _varint(number << 3 | 2) + _varint(len(payload)) + payload


def test_exemplars_and_metadata_are_ignored(server: tuple[str, TimeSeriesStore, _Recorder]) -> None:
    url, store, _ = server
    label = _ld(1, b"__name__") + _ld(2, b"up")
    sample = b"\x09" + struct.pack("<d", 1.0) + b"\x10" + _varint(1000)
    exemplar = _ld(1, _ld(1, b"trace_id") + _ld(2, b"abc")) + sample  # labels, value, ts
    metadata = b"\x08\x01" + _ld(2, b"up") + _ld(4, b"1 if the target is up")
    request = _ld(1, _ld(1, label) + _ld(2, sample) + _ld(3, exemplar)) + _ld(3, metadata)
    assert _rw(url, bytes(cramjam.snappy.compress_raw(request))) == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_a_resent_request_is_204(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, recorder = server
    body = encode_write_request(
        [_series({"__name__": "temp", "job": "api"}, (1000, 0.5), (2000, 0.95), (3000, 0.97))]
    )
    assert _rw(url, body) == (204, "")
    written = _wal_bytes(tmp_path)
    decisions = list(recorder.decisions)
    # Prometheus resends a batch after a timeout or a 5xx: the same samples
    # are accepted as written, with no new record and no second decision.
    assert _rw(url, body) == (204, "")
    assert _wal_bytes(tmp_path) == written
    assert recorder.decisions == decisions


def test_empty_label_values_are_absent(server: tuple[str, TimeSeriesStore, _Recorder]) -> None:
    url, store, _ = server
    # Prometheus' data model: a label with an empty value is no label at all,
    # so m{a="1",b=""} and m{a="1"} are one series.
    with_empty = TimeSeries((("__name__", "m"), ("b", ""), ("a", "1")), ((1000, 1.0),), 0)
    without = _series({"__name__": "m", "a": "1"}, (2000, 2.0))
    assert _rw(url, encode_write_request([with_empty, without])) == (204, "")
    assert _stored(store, {}) == [({"__name__": "m", "a": "1"}, 2000, 2.0)]


def test_duplicate_label_name_rejects_only_that_series(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    twice = TimeSeries((("__name__", "m"), ("a", "1"), ("a", "2")), ((1000, 1.0),), 0)
    body = encode_write_request([twice, _series({"__name__": "up"}, (1000, 1.0))])
    status, text = _rw(url, body)
    assert status == 400
    assert text == "series 0: duplicate label name 'a'\n"
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


@pytest.mark.parametrize(
    "labels", [(("job", "api"),), (("__name__", ""), ("job", "api"))], ids=["absent", "empty"]
)
def test_a_series_without_a_name_rejects_only_that_series(
    server: tuple[str, TimeSeriesStore, _Recorder],
    labels: tuple[tuple[str, str]] | tuple[tuple[str, str], tuple[str, str]],
) -> None:
    url, store, _ = server
    nameless = TimeSeries(labels, ((1000, 1.0),), 0)
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0)), nameless])
    status, text = _rw(url, body)
    assert status == 400
    assert text == "series 1: no __name__ label\n"
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_empty_request_writes_nothing(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, recorder = server
    before = _wal_bytes(tmp_path)
    assert _rw(url, encode_write_request([])) == (204, "")
    assert _wal_bytes(tmp_path) == before
    assert recorder.decisions == []


def test_vmagent_protocol_probe_gets_version_1(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    """vmagent up to v1.115 asks which protocol to use, and gregoreo says "1".

    Source: VictoriaMetrics, app/vmagent/remotewrite/client.go, calling
    lib/protoparser/common/vmproto_handshake.go (checked at v1.110.0):
    before the first write, vmagent POSTs an empty body with snappy headers to
    `<url>?get_vm_proto_version=1`, and uses its own protocol (zstd) on a 200
    whose body is an integer >= 1. Any other answer is Prometheus remote write.
    """
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _rw(url, b"", query="?get_vm_proto_version=1")
    assert (status, text) == (200, "1")
    assert _wal_bytes(tmp_path) == before  # a question, not a write


@pytest.mark.parametrize("query", ["?get_vm_proto_version=1", "?get_vm_proto_version=1&x=2"])
def test_a_write_that_carries_the_probe_parameter_is_a_write(
    server: tuple[str, TimeSeriesStore, _Recorder], query: str
) -> None:
    """Only an empty body is the probe: a body is decoded and written (or
    refused) as any write, never answered 200 "1" with its samples dropped."""
    url, store, _ = server
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))])
    assert _rw(url, body, query=query) == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_a_bad_body_that_carries_the_probe_parameter_is_refused(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _rw(url, b"\x05\x00a", query="?get_vm_proto_version=1")
    assert status == 400
    assert "snappy block is shorter than its declared length" in text
    assert _wal_bytes(tmp_path) == before


def test_vmagent_protocol_probe_with_a_refusable_request_is_refused(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    # The probe is read like any request first: Content-Length is checked.
    url, _, _ = server
    host, port = url.removeprefix("http://").split(":")
    with contextlib.closing(http.client.HTTPConnection(host, int(port), timeout=WAIT)) as conn:
        conn.putrequest("POST", WRITE_PATH + "?get_vm_proto_version=1")
        conn.putheader("Content-Length", "many")
        conn.endheaders()
        assert conn.getresponse().status == 400


def test_vmagent_zstd_is_written_and_answered_204(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    """vmagent from v1.116 sends zstd first, and gregoreo takes it.

    Source: VictoriaMetrics, app/vmagent/remotewrite/client.go (checked at
    v1.116.0 and v1.158.0, the newest on 2026-12-11): there is no probe, the
    first block goes out with `Content-Encoding: zstd`. On a 415 or a 400 it
    would repack the block as snappy, resend it, and downgrade to Prometheus
    remote write for good (sendBlockHTTP, `case 415, 400`); on a 204 it keeps
    zstd, which is up to 4x fewer bytes. Any 5xx would be retried as zstd
    forever. The frame is built by `zstandard`, not by the decoder's own library.
    """
    url, store, recorder = server
    body = encode_write_request(
        [
            _series({"__name__": "temp", "job": "api", "host": "a"}, (1000, 0.5)),
            _series({"__name__": "temp", "job": "api", "host": "b"}, (1000, 0.95)),
        ],
        snappy=False,
    )
    assert _rw(url, _zstd(body), encoding="zstd") == (204, "")
    assert recorder.told() == [(Alert.State.FIRING, "b")]
    assert _stored(store, {"__name__": "temp"}) == [
        ({"__name__": "temp", "job": "api", "host": "a"}, 1000, 0.5),
        ({"__name__": "temp", "job": "api", "host": "b"}, 1000, 0.95),
    ]


def test_zstd_encoding_is_case_and_space_insensitive(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, store, _ = server
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))], snappy=False)
    assert _rw(url, _zstd(body), encoding=" ZSTD ") == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_another_encoding_is_415(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _rw(url, b"\x1f\x8b gzip", encoding="gzip")
    assert status == 415
    assert "Content-Encoding 'gzip' is not supported, only snappy and zstd" in text
    assert _wal_bytes(tmp_path) == before


def _stored_in(
    tmp_path: Path, name: str, encoding: str, body: bytes
) -> list[tuple[int, int, bytes]]:
    """Write one request into a fresh store; return its segment's records, bytes and all.

    All but the segment's header: it holds the log's id, random per log
    (LogWriter), so two logs never agree on it, whatever they store.
    """
    store = open_disk_store(tmp_path / name, [], _Recorder())
    headers = Message()
    headers["Content-Type"] = PROTOBUF
    headers["Content-Encoding"] = encoding
    try:
        samples, errors = decode_write_request(headers, body)
        assert answer(store.append_batch(samples), errors) == (204, b"")
    finally:
        store.close()
    wal = WriteAheadLog(tmp_path / name / segment_name(0))
    try:
        return [r for r in wal.recover() if r[1] != RecordType.SEGMENT_HEADER]
    finally:
        wal.close()


def test_zstd_matches_snappy_for_the_same_request(tmp_path: Path) -> None:
    # The differential test (ADR 0024): two compressions of one request must
    # leave the same WAL, byte for byte, so zstd is only a way of carrying the
    # protobuf and decides nothing about what is stored.
    request = encode_write_request(
        [
            _series({"__name__": "temp", "job": "api", "host": "a"}, (1000, 0.5), (2000, 0.7)),
            _series({"__name__": "temp", "job": "api", "host": "b"}, (1000, 0.95)),
            _series({"__name__": "up", "job": "api"}, (1000, 1.0)),
        ],
        snappy=False,
    )
    snappy_body = bytes(cramjam.snappy.compress_raw(request))
    via_snappy = _stored_in(tmp_path, "snappy", "snappy", snappy_body)
    via_zstd = _stored_in(tmp_path, "zstd", "zstd", _zstd(request))
    assert via_snappy
    assert via_snappy == via_zstd


def _zstd(raw: bytes, **options: Any) -> bytes:
    return zstandard.ZstdCompressor(**options).compress(raw)


def test_zstd_bomb_with_declared_size_is_413_before_decoding(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    # The whole content is there, a few KiB compressed: a decoder run before the
    # check would produce it. After a bare header it would have nothing to
    # produce, and the peak would not tell the two orders apart.
    compressor = zstandard.ZstdCompressor().compressobj(size=MAX_DECOMPRESSED + 1)
    parts = [compressor.compress(bytes(MAX_DECOMPRESSED // 4)) for _ in range(4)]
    body = b"".join([*parts, compressor.compress(b"\0"), compressor.flush()])
    assert len(body) < 10_000
    # A process's first request makes the client import `encodings.idna`, 3.5 MB
    # at its peak: made here, so that the peak below is the refused request's,
    # whichever test runs first.
    with urllib.request.urlopen(url + "/health") as r:
        assert r.read() == b"OK"
    (status, text), peak = traced_peak(lambda: _rw(url, body, encoding="zstd"))
    assert status == 413
    assert f"declares {MAX_DECOMPRESSED + 1} bytes, limit is {MAX_DECOMPRESSED}" in text
    assert peak < 1024 * 1024  # nothing like 64 MiB was ever allocated
    assert _wal_bytes(tmp_path) == before


def test_zstd_bomb_without_declared_size_is_413(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    # A streamed frame: the compressor did not know the size, so the header
    # declares none. 64 MiB + 1 of zeros is a few KiB compressed.
    compressor = zstandard.ZstdCompressor().compressobj()
    chunk = bytes(MAX_DECOMPRESSED // 4)
    parts = [compressor.compress(chunk) for _ in range(16)]  # 4x the limit, in all
    body = b"".join([*parts, compressor.flush()])
    assert len(body) < 10_000
    (status, text), peak = traced_peak(lambda: _rw(url, body, encoding="zstd"))
    assert status == 413
    assert f"zstd frame decodes to more than {MAX_DECOMPRESSED} bytes" in text
    # Decoding stopped at the limit + 1 (a buffer and its resized copy: under
    # 2x the limit), and did not run on to the frame's end at 4x.
    assert peak < MAX_DECOMPRESSED * 3
    assert _wal_bytes(tmp_path) == before


def test_zstd_frame_at_the_limit_without_declared_size_is_written(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    # The boundary: exactly MAX_DECOMPRESSED bytes is within the limit. The
    # request is one sample padded with an unknown field (skipped, as any
    # unknown field is) to exactly the limit, so what it wrote is checked,
    # not only that it was let through.
    url, store, _ = server
    series = _ld(
        1,
        _ld(1, _ld(1, b"__name__") + _ld(2, b"up"))
        + _ld(2, b"\x09" + struct.pack("<d", 1.0) + b"\x10" + _varint(1000)),
    )
    padding = MAX_DECOMPRESSED - len(series) - 1 - 4  # the tag byte, a 4-byte length
    request = series + _ld(15, bytes(padding))
    assert len(request) == MAX_DECOMPRESSED
    compressor = zstandard.ZstdCompressor().compressobj()
    body = compressor.compress(request) + compressor.flush()
    assert _rw(url, body, encoding="zstd") == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_a_body_of_only_a_skippable_zstd_frame_is_an_empty_request(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    # A skippable frame holds no content, so it decodes to no bytes: an empty
    # WriteRequest, as an empty snappy block is. 204, and nothing written.
    url, _, recorder = server
    before = _wal_bytes(tmp_path)
    skippable = struct.pack("<II", 0x184D2A50, 3) + b"abc"
    assert _rw(url, skippable, encoding="zstd") == (204, "")
    assert _wal_bytes(tmp_path) == before
    assert recorder.decisions == []


def test_a_zstd_frame_with_a_window_over_the_limit_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    # A window larger than the content may ever be (MAX_DECOMPRESSED) is not
    # allocated: libzstd refuses the frame before it decodes a block.
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    params = zstandard.ZstdCompressionParameters(window_log=MAX_DECOMPRESSED.bit_length())
    compressor = zstandard.ZstdCompressor(compression_params=params).compressobj()
    request = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))], snappy=False)
    status, text = _rw(url, compressor.compress(request) + compressor.flush(), encoding="zstd")
    assert status == 400
    assert "zstd frame can't be decoded: " in text
    assert "too much memory" in text
    assert _wal_bytes(tmp_path) == before


def test_a_zstd_body_that_is_not_a_frame_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    for body in (b"", b"not zstd at all", _zstd(b"hello")[:5]):
        status, text = _rw(url, body, encoding="zstd")
        assert status == 400
        assert "zstd frame header is not readable" in text
    assert _wal_bytes(tmp_path) == before


def test_damaged_zstd_frame_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    request = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))], snappy=False)
    frame = bytearray(_zstd(request, write_checksum=True))
    frame[len(frame) // 2] ^= 0xFF  # the header is whole; the block under it is not
    status, text = _rw(url, bytes(frame), encoding="zstd")
    assert status == 400
    assert "zstd frame can't be decoded: " in text
    assert _wal_bytes(tmp_path) == before


def test_truncated_zstd_frame_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    frame = _zstd(bytes(range(256)) * 40, write_checksum=True)
    status, text = _rw(url, frame[: len(frame) - 6], encoding="zstd")
    assert status == 400
    assert "zstd frame is shorter than its content" in text
    assert _wal_bytes(tmp_path) == before


def _dictionary_frame() -> tuple[zstandard.ZstdCompressionDict, bytes]:
    rng = random.Random(1)
    samples: list[bytes | bytearray | memoryview] = [
        f"sample {i} {rng.randrange(10**6)} hello world".encode() * 3 for i in range(2000)
    ]
    dictionary = zstandard.train_dictionary(2048, samples)
    return dictionary, zstandard.ZstdCompressor(dict_data=dictionary).compress(b"hello world" * 10)


def test_zstd_with_a_dictionary_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    dictionary, frame = _dictionary_frame()
    status, text = _rw(url, frame, encoding="zstd")
    assert status == 400
    assert f"zstd frame needs dictionary {dictionary.dict_id()}, gregoreo has none" in text
    assert _wal_bytes(tmp_path) == before


def test_zstd_trailing_bytes_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    request = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))], snappy=False)
    status, text = _rw(url, _zstd(request) + b"junk", encoding="zstd")
    assert status == 400
    assert "4 bytes after the zstd frame, one frame is expected" in text
    assert _wal_bytes(tmp_path) == before


def test_a_second_zstd_frame_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path
) -> None:
    # Two valid frames are not one request: they would be a protobuf message
    # split in two, which no sender sends, and the decoder of one frame does
    # not read the second. The same refusal as trailing bytes, on purpose.
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    request = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))], snappy=False)
    frame = _zstd(request)
    status, text = _rw(url, frame + frame, encoding="zstd")
    assert status == 400
    assert f"{len(frame)} bytes after the zstd frame, one frame is expected" in text
    assert _wal_bytes(tmp_path) == before


def test_zstd_content_that_is_not_protobuf_is_400(
    server: tuple[str, TimeSeriesStore, _Recorder],
) -> None:
    url, _, _ = server
    status, text = _rw(url, _zstd(b"\x0a\x05ab"), encoding="zstd")
    assert status == 400
    assert "runs past the end of its message" in text


# --- one label rule for every path (docs/adr/0037) -------------------------------


@pytest.mark.parametrize(
    ("text", "pairs"),
    [
        ('m{a="1",b=""}', (("__name__", "m"), ("a", "1"), ("b", ""))),
        ('m{a="1"}', (("__name__", "m"), ("a", "1"))),
    ],
    ids=["with-an-empty-value", "without"],
)
def test_both_paths_give_one_series_for_an_empty_value(
    server: tuple[str, TimeSeriesStore, _Recorder],
    text: str,
    pairs: tuple[tuple[str, str], tuple[str, str], tuple[str, str]]
    | tuple[tuple[str, str], tuple[str, str]],
) -> None:
    # The same series sent both ways is one series: m{a="1",b=""} is m{a="1"}
    # on the text endpoint too, as it always was on remote write.
    url, store, _ = server
    assert _post(url, f"{text} 1 1000") == (204, "")
    assert _rw(url, encode_write_request([TimeSeries(pairs, ((2000, 2.0),), 0)])) == (204, "")
    assert _stored(store, {}) == [({"__name__": "m", "a": "1"}, 2000, 2.0)]  # one series
    # And one in the log: the empty label never made a second definition.
    events = [e.event for e in log_of(store).replay(0)]  # the store has the directory
    defined = [e.labels for e in events if isinstance(e, SeriesDefined)]
    assert defined == [Labels.of({"__name__": "m", "a": "1"})]


@pytest.mark.parametrize(
    ("line", "name"),
    [('m{a="1",a="2"} 1', "a"), ('m{__name__="n"} 1', "__name__")],
    ids=["label", "metric-name-in-braces-too"],
)
def test_a_text_line_with_a_name_twice_is_refused(
    server: tuple[str, TimeSeriesStore, _Recorder], tmp_path: Path, line: str, name: str
) -> None:
    # Before, the text parser built a dict as it went and the last value won
    # in silence: a series the sender never had. Now it is a line error.
    samples, errors = TextParser().parse(line, now_ms=0)
    assert samples == []
    assert errors == [f"line 1: duplicate label name {name!r}: {line[:-2]!r}"]
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, body = _post(url, line)
    assert status == 400
    assert f"duplicate label name {name!r}" in body
    assert _wal_bytes(tmp_path) == before  # nothing written


def test_a_duplicate_with_an_empty_first_value_is_refused() -> None:
    # Duplicates are counted over the labels as sent, before empty ones are
    # dropped: a="" next to a="x" is still a name sent twice, on both paths.
    _, errors = TextParser().parse('m{a="",a="x"} 1', now_ms=0)
    assert errors == ["line 1: duplicate label name 'a': 'm{a=\"\",a=\"x\"}'"]
    pairs = (("__name__", "m"), ("a", ""), ("a", "x"))
    assert to_samples([TimeSeries(pairs, ((1, 1.0),), 0)]) == (
        [],
        ["series 0: duplicate label name 'a'"],
    )
    with pytest.raises(ValueError, match=r"^duplicate label name 'a'$"):
        normalize_labels(pairs)


def test_the_metric_name_may_be_given_in_braces_alone() -> None:
    samples, errors = TextParser().parse('{__name__="m",a="1"} 1 5', now_ms=0)
    assert errors == []
    assert samples == [({"__name__": "m", "a": "1"}, 5, 1.0)]


@pytest.mark.parametrize("line", ['{a="1"} 1', '{__name__=""} 1', " {} 1"])
def test_a_text_line_without_a_name_is_refused(line: str) -> None:
    _, errors = TextParser().parse(line, now_ms=0)
    head = line.strip()[:-2]
    assert errors == [f"line 1: no __name__ label: {head!r}"]


def test_the_cache_holds_the_normalized_labels() -> None:
    parser = TextParser()
    first, _ = parser.parse('m{b="",a="1"} 1 1', now_ms=0)
    second, _ = parser.parse('m{b="",a="1"} 2 2', now_ms=0)
    assert first[0][0] == {"__name__": "m", "a": "1"}
    assert first[0][0] is second[0][0]


def test_a_head_takes_one_place_in_the_cache() -> None:
    parser = TextParser(max_cached=2)
    heads = ('m{b="",a="1"}', 'm{a="2"}')
    first = [parser.parse(f"{head} 1 1", now_ms=0)[0][0][0] for head in heads]
    second = [parser.parse(f"{head} 2 2", now_ms=0)[0][0][0] for head in heads]
    assert first == [{"__name__": "m", "a": "1"}, {"__name__": "m", "a": "2"}]
    assert second[0] is first[0]
    assert second[1] is first[1]


def test_a_refused_head_is_never_cached() -> None:
    parser = TextParser(max_cached=1)
    for _ in range(2):  # refused each time, not served from the cache the second
        samples, errors = parser.parse('m{a="1",a="2"} 1', now_ms=0)
        assert samples == []
        assert len(errors) == 1
    # The one place is still free: the next good head takes it.
    first, _ = parser.parse('m{a="1"} 1 1', now_ms=0)
    second, _ = parser.parse('m{a="1"} 2 2', now_ms=0)
    assert first[0][0] is second[0][0]


def _rule_before_adr_0037(pairs: Iterable[tuple[str, str]]) -> str | dict[str, str]:
    """What to_samples computed per series before normalize_labels existed:
    the labels, or the refusal. The reference for the property below."""
    labels: dict[str, str] = {}
    seen: set[str] = set()
    for name, value in pairs:
        if name in seen:
            return f"duplicate label name {name!r}"
        seen.add(name)
        if value:
            labels[name] = value
    if "__name__" not in labels:
        return "no __name__ label"
    return labels


_PAIRS = st.lists(
    st.tuples(st.sampled_from(["__name__", "a", "b", "c"]), st.sampled_from(["", "x", "y"])),
    max_size=6,
)


@given(_PAIRS)
def test_normalize_labels_is_the_old_remote_write_rule(pairs: list[tuple[str, str]]) -> None:
    # Differential against the rule as to_samples held it: pulling it out
    # into one function changed nothing for remote write.
    expected = _rule_before_adr_0037(pairs)
    got: dict[str, str] | str
    try:
        got = normalize_labels(pairs)
    except ValueError as error:
        got = str(error)
    assert got == expected
    samples, errors = to_samples([TimeSeries(tuple(pairs), ((1, 1.0),), 0)])
    if isinstance(expected, str):
        assert (samples, errors) == ([], [f"series 0: {expected}"])
    else:
        assert (samples, errors) == ([(expected, 1, 1.0)], [])


def test_an_empty_label_value_from_any_path_is_a_400_naming_it() -> None:
    # No decoder sends one (they normalize), but a path that forgot to would
    # get the store's guard: the sample named in the 400, the rest written.
    store = open_memory_store(MemoryMedium())
    result = store.append_batch([({"__name__": "m"}, 1, 1.0), ({"__name__": "m", "b": ""}, 2, 1.0)])
    assert answer(result, []) == (400, b"sample 1: label 'b' has an empty value\n")
    assert result.lsns[0] is not None
    assert [dict(labels.pairs) for _, labels, _ in store.latest({})] == [{"__name__": "m"}]
