import http.client
import struct
import threading
import urllib.error
import urllib.request

import cramjam
import pytest

from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain.checks import CheckState, ThresholdCheck
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.http_ingest import (
    MAX_BODY,
    MAX_DECOMPRESSED,
    PATH,
    WRITE_PATH,
    TextParser,
    _Server,
    serve,
)
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.remote_write import TimeSeries
from tests.rw_reference import encode_write_request


def test_parses_labels_value_and_timestamp():
    samples, errors = TextParser().parse('cpu{job="api",host="a"} 0.5 1000\n', now_ms=7)
    assert errors == []
    assert samples == [({"__name__": "cpu", "job": "api", "host": "a"}, 1000, 0.5)]


def test_missing_timestamp_is_the_time_of_the_request():
    samples, _ = TextParser().parse("up 1", now_ms=42)
    assert samples == [({"__name__": "up"}, 42, 1.0)]


def test_label_values_may_hold_escapes_braces_and_spaces():
    line = r'm{a="x \"q\" } y",b="back\\slash",c="new\nline"} 2 5'
    samples, errors = TextParser().parse(line, now_ms=0)
    assert errors == []
    assert samples[0][0] == {
        "__name__": "m",
        "a": 'x "q" } y',
        "b": "back\\slash",
        "c": "new\nline",
    }


def test_comments_and_blank_lines_are_skipped_bad_lines_reported():
    body = "# HELP m help\n\nm 1 5\nm{a=1} 2 5\nm notanumber 5\n"
    samples, errors = TextParser().parse(body, now_ms=0)
    assert [s[2] for s in samples] == [1.0]
    assert len(errors) == 2 and errors[0].startswith("line 4:") and errors[1].startswith("line 5:")


def test_a_label_set_is_parsed_once():
    parser = TextParser()
    first, _ = parser.parse('m{a="1"} 1 1', now_ms=0)
    second, _ = parser.parse('m{a="1"} 2 2', now_ms=0)
    assert first[0][0] is second[0][0]


class _Recorder:
    def __init__(self):
        self.decisions = []

    def notify(self, notification):
        self.decisions.append(notification)
        return ()


@pytest.fixture
def server(tmp_path):
    recorder = _Recorder()
    check = ThresholdCheck("hot", {"job": "api"}, threshold=0.9)
    store = open_store(tmp_path / "wal.bin", [check], recorder)
    started = threading.Event()
    box = {}

    def ready(s):
        box["server"] = s
        started.set()

    # daemon: if the server never starts, a failed test must not keep pytest from exiting.
    thread = threading.Thread(
        target=serve, args=(store,), kwargs={"port": 0, "ready": ready}, daemon=True
    )
    thread.start()
    assert started.wait(5), "server did not start within 5 s"
    http = box["server"]
    yield f"http://127.0.0.1:{http.server_address[1]}", store, recorder
    http.shutdown()
    thread.join(5)
    store.close()


def _post(url, body):
    req = urllib.request.Request(url + PATH, data=body.encode(), method="POST")
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def test_one_request_is_one_batch_and_checks_run_before_the_response(server):
    url, store, recorder = server
    status, _ = _post(url, 'temp{job="api",host="a"} 0.5 1000\ntemp{job="api",host="b"} 0.95 1000')
    assert status == 204
    assert [(t.to_state, dict(t.labels.pairs)["host"]) for t in recorder.decisions] == [
        (CheckState.FIRING, "b")
    ]


def test_rejected_samples_are_reported_and_the_rest_written(server):
    url, store, recorder = server
    _post(url, 'temp{job="api"} 0.5 2000')
    status, body = _post(url, 'temp{job="api"} 0.95 1000\ntemp{job="db"} 0.5 1000\nbroken')
    assert status == 400
    assert "sample 0" in body and "line 3" in body
    assert store.latest({"job": "db"})  # the valid sample was written


def test_health_and_unknown_paths(server):
    url, _, _ = server
    with urllib.request.urlopen(url + "/health") as r:
        assert r.read() == b"OK"
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(url + "/nope")
    assert e.value.code == 404


@pytest.mark.parametrize(
    "line",
    [
        'm{a="1" 1',  # labels never closed
        '{a="1"} 1',  # no metric name
        "m 1 2 3",  # a field too many
        'm{a="1",b} 1',  # a label without a value
    ],
)
def test_an_unparsable_line_is_reported_and_the_rest_kept(line):
    samples, errors = TextParser().parse(f"ok 1 5\n{line}\n", now_ms=0)
    assert [s[2] for s in samples] == [1.0]
    assert len(errors) == 1 and errors[0].startswith("line 2:")


def test_label_sets_past_the_cache_limit_are_parsed_each_time():
    parser = TextParser(max_cached=1)
    parser.parse('m{a="1"} 1 1', now_ms=0)
    first, _ = parser.parse('m{a="2"} 1 1', now_ms=0)
    second, _ = parser.parse('m{a="2"} 2 2', now_ms=0)
    assert first[0][0] == second[0][0] and first[0][0] is not second[0][0]


def test_posting_to_another_path_is_not_found(server):
    url, store, _ = server
    req = urllib.request.Request(url + "/api/v1/other", data=b"m 1", method="POST")
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(req)
    assert e.value.code == 404
    assert store.latest({"__name__": "m"}) == []


def test_serve_without_a_ready_callback_just_serves(monkeypatch):
    served = []
    monkeypatch.setattr(_Server, "serve_forever", lambda self: served.append(self.server_address))
    serve(TimeSeriesStore(WalEventLog(MemoryMedium().open("log"))), port=0)
    [(host, port)] = served
    assert host == "127.0.0.1" and port > 0


# --- Prometheus remote write 1.0 at /api/v1/write (docs/adr/0033) ---------------

PROTOBUF = "application/x-protobuf"


def _rw(url, body, *, content_type=PROTOBUF, encoding="snappy", query=""):
    """POST `body` to the remote write path with the headers Prometheus sends."""
    headers = {"X-Prometheus-Remote-Write-Version": "0.1.0", "Content-Type": content_type}
    if encoding is not None:
        headers["Content-Encoding"] = encoding
    req = urllib.request.Request(url + WRITE_PATH + query, data=body, headers=headers)
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def _series(labels, *samples, histograms=0):
    return TimeSeries(tuple(labels.items()), tuple(samples), histograms)


def _wal_bytes(tmp_path):
    """Everything on disk: a request that wrote nothing leaves it unchanged."""
    return sum(f.stat().st_size for f in tmp_path.rglob("*") if f.is_file())


def _stored(store, matcher):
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
def test_remote_write_is_written_and_answered_204(server, content_type):
    url, store, recorder = server
    body = encode_write_request(
        [
            _series({"__name__": "temp", "job": "api", "host": "a"}, (1000, 0.5)),
            _series({"__name__": "temp", "job": "api", "host": "b"}, (1000, 0.95)),
        ]
    )
    assert _rw(url, body, content_type=content_type) == (204, "")
    # Checks ran before the answer, as for the text endpoint (ADR 0015).
    assert [(t.to_state, dict(t.labels.pairs)["host"]) for t in recorder.decisions] == [
        (CheckState.FIRING, "b")
    ]
    assert _stored(store, {"__name__": "temp"}) == [
        ({"__name__": "temp", "job": "api", "host": "a"}, 1000, 0.5),
        ({"__name__": "temp", "job": "api", "host": "b"}, 1000, 0.95),
    ]


def test_missing_content_type_is_remote_write_1_0(server):
    url, store, _ = server
    # As Prometheus' own receiver does: no Content-Type means 1.0, not text/plain.
    # http.client, because urllib adds a form Content-Type to any POST with data.
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))])
    host, port = url.removeprefix("http://").split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=5)
    conn.request("POST", WRITE_PATH, body=body, headers={"Content-Encoding": "snappy"})
    response = conn.getresponse()
    assert (response.status, response.read()) == (204, b"")
    conn.close()
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_v2_proto_is_415(server, tmp_path):
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = encode_write_request([_series({"__name__": "m"}, (1, 1.0))])
    status, text = _rw(url, body, content_type=f"{PROTOBUF};proto=io.prometheus.write.v2.Request")
    assert status == 415
    assert "io.prometheus.write.v2.Request is not supported" in text
    assert _wal_bytes(tmp_path) == before


def test_another_content_type_is_415(server, tmp_path):
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = encode_write_request([_series({"__name__": "m"}, (1, 1.0))])
    status, text = _rw(url, body, content_type="application/json")
    assert status == 415
    assert "Content-Type application/json is not supported" in text
    assert _wal_bytes(tmp_path) == before


def test_missing_snappy_encoding_is_400(server, tmp_path):
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = encode_write_request([_series({"__name__": "m"}, (1, 1.0))], snappy=False)
    status, text = _rw(url, body, encoding=None)
    assert status == 400
    assert "needs Content-Encoding: snappy" in text
    assert _wal_bytes(tmp_path) == before


def test_bad_snappy_is_400(server, tmp_path):
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    status, text = _rw(url, b"\x05\x00a")  # declares 5 bytes, holds 1
    assert status == 400
    assert "snappy block is shorter than its declared length" in text
    assert _wal_bytes(tmp_path) == before


def test_bad_protobuf_is_400(server, tmp_path):
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    body = bytes(cramjam.snappy.compress_raw(b"\x0a\x05ab"))  # a series of 5 bytes, 2 sent
    status, text = _rw(url, body)
    assert status == 400
    assert "runs past the end of its message" in text
    assert _wal_bytes(tmp_path) == before


def test_body_over_limit_is_413(server, tmp_path):
    url, _, _ = server
    before = _wal_bytes(tmp_path)
    # Only the header claims the size: the server must refuse on it, before
    # reading (or receiving) a byte of the body.
    host, port = url.removeprefix("http://").split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=5)
    conn.putrequest("POST", WRITE_PATH)
    conn.putheader("Content-Type", PROTOBUF)
    conn.putheader("Content-Encoding", "snappy")
    conn.putheader("Content-Length", str(MAX_BODY + 1))
    conn.endheaders()
    response = conn.getresponse()
    assert response.status == 413
    assert f"body of {MAX_BODY + 1} bytes, limit is {MAX_BODY}" in response.read().decode()
    conn.close()
    assert _wal_bytes(tmp_path) == before


@pytest.mark.parametrize("length", ["many", "-1"])
def test_a_content_length_that_is_not_a_size_is_400(server, length):
    url, _, _ = server
    host, port = url.removeprefix("http://").split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=5)
    conn.putrequest("POST", WRITE_PATH)
    conn.putheader("Content-Length", length)
    conn.endheaders()
    response = conn.getresponse()
    assert response.status == 400
    assert f"Content-Length {length!r} is not a size" in response.read().decode()
    conn.close()


def test_declared_length_over_limit_is_413(server, tmp_path):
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


def test_rejected_samples_are_400_and_the_rest_written(server):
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
    assert text.startswith("sample 0: ") and len(text.splitlines()) == 1
    assert _stored(store, {"__name__": "temp"}) == [
        ({"__name__": "temp", "job": "api"}, 2000, 0.5),
        ({"__name__": "temp", "job": "db"}, 1000, 0.5),
    ]


def test_native_histograms_are_rejected_and_counted(server):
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


def _varint(value):
    out = bytearray()
    while value >= 0x80:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _ld(number, payload):
    """A length-delimited protobuf field."""
    return _varint(number << 3 | 2) + _varint(len(payload)) + payload


def test_exemplars_and_metadata_are_ignored(server):
    url, store, _ = server
    label = _ld(1, b"__name__") + _ld(2, b"up")
    sample = b"\x09" + struct.pack("<d", 1.0) + b"\x10" + _varint(1000)
    exemplar = _ld(1, _ld(1, b"trace_id") + _ld(2, b"abc")) + sample  # labels, value, ts
    metadata = b"\x08\x01" + _ld(2, b"up") + _ld(4, b"1 if the target is up")
    request = _ld(1, _ld(1, label) + _ld(2, sample) + _ld(3, exemplar)) + _ld(3, metadata)
    assert _rw(url, bytes(cramjam.snappy.compress_raw(request))) == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_a_resent_request_is_204(server, tmp_path):
    url, store, recorder = server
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


def test_empty_label_values_are_absent(server):
    url, store, _ = server
    # Prometheus' data model: a label with an empty value is no label at all,
    # so m{a="1",b=""} and m{a="1"} are one series.
    with_empty = TimeSeries((("__name__", "m"), ("b", ""), ("a", "1")), ((1000, 1.0),), 0)
    without = _series({"__name__": "m", "a": "1"}, (2000, 2.0))
    assert _rw(url, encode_write_request([with_empty, without])) == (204, "")
    assert _stored(store, {}) == [({"__name__": "m", "a": "1"}, 2000, 2.0)]


def test_duplicate_label_name_rejects_only_that_series(server):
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
def test_a_series_without_a_name_rejects_only_that_series(server, labels):
    url, store, _ = server
    nameless = TimeSeries(labels, ((1000, 1.0),), 0)
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0)), nameless])
    status, text = _rw(url, body)
    assert status == 400
    assert text == "series 1: no __name__ label\n"
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]


def test_empty_request_writes_nothing(server, tmp_path):
    url, _, recorder = server
    before = _wal_bytes(tmp_path)
    assert _rw(url, encode_write_request([])) == (204, "")
    assert _wal_bytes(tmp_path) == before and recorder.decisions == []


def test_vmagent_protocol_probe_falls_back(server, tmp_path):
    """vmagent finds out gregoreo speaks plain remote write, in either generation.

    Source: VictoriaMetrics, app/vmagent/remotewrite/client.go.
    - Up to v1.115.0 (checked at v1.110.0, calling
      lib/protoparser/common/vmproto_handshake.go): before the first write,
      vmagent POSTs an empty body with snappy headers to
      `<url>?get_vm_proto_version=1`, and uses its own protocol only on a 200
      whose body is an integer >= 1. Any other answer means Prometheus remote
      write.
    - From v1.116.0 (checked at v1.116.0 and v1.158.0, the newest on
      2026-12-11) there is no probe. vmagent sends its first block as zstd
      (`Content-Encoding: zstd`), and on a 415 or a 400 it repacks that block
      as snappy, resends it, and downgrades to Prometheus remote write for
      good (sendBlockHTTP, `case 415, 400`). Any 5xx would be retried as zstd
      forever.
    """
    url, store, _ = server
    before = _wal_bytes(tmp_path)
    vmagent = {"content_type": PROTOBUF}

    status, _ = _rw(url, b"", **vmagent, query="?get_vm_proto_version=1")
    assert status == 400  # not 200 with a number: no VictoriaMetrics protocol

    status, text = _rw(url, b"\x28\xb5\x2f\xfd zstd frame", **vmagent, encoding="zstd")
    assert status == 415
    assert "Content-Encoding 'zstd' is not supported, only snappy" in text
    assert _wal_bytes(tmp_path) == before

    # The block, repacked as snappy, is then written.
    body = encode_write_request([_series({"__name__": "up"}, (1000, 1.0))])
    assert _rw(url, body, **vmagent, query="?get_vm_proto_version=1") == (204, "")
    assert _stored(store, {}) == [({"__name__": "up"}, 1000, 1.0)]
