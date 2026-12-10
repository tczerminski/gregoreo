import threading
import urllib.error
import urllib.request

import pytest

from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain.checks import CheckState, ThresholdCheck
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.http_ingest import PATH, TextParser, _Server, serve
from gregoreo.infrastructure.medium import MemoryMedium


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
        self.transitions = []

    def notify(self, transition):
        self.transitions.append(transition)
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
    assert [(t.to_state, dict(t.labels.pairs)["host"]) for t in recorder.transitions] == [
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
