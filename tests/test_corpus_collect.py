"""The corpus recorder: what it keeps of a Prometheus' remote write, and what it refuses.

No container here: the recorder is driven with bodies built by the benchmark's
encoder, the same bytes a Prometheus sends. The real thing (Prometheus and
node_exporter in containers) is the by-hand smoke collection.
"""

import ast
import json
import socket
import struct
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Self, override

import cramjam
import pytest

from bench.corpus import Corpus, CorpusError, CorpusSeries, bits_of, read_corpus, write_corpus
from bench.corpus_collect import (
    PodmanOrDockerRuntime,
    Recording,
    Runtime,
    Started,
    parse_duration,
    series_key,
    serve_recorder,
    write_corpus_atomically,
)
from bench.images import NODE_EXPORTER_IMAGE, PROMETHEUS_IMAGE, VICTORIA_METRICS_IMAGE
from bench.remote_write_client import HEADERS, encode_write_request
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from tests.unclosed_answers import left_open, server_answering

UP = (("__name__", "up"), ("job", "t"))
LOAD = (("__name__", "load"), ("job", "t"))


def body(*series: tuple[tuple[tuple[str, str], ...], list[tuple[int, float]]]) -> bytes:
    return encode_write_request(
        [TimeSeries(labels, tuple(samples), 0) for labels, samples in series]
    )


def series(labels: tuple[tuple[str, str], ...], samples: list[tuple[int, float]]) -> CorpusSeries:
    return CorpusSeries(labels, tuple(t for t, _ in samples), tuple(bits_of(v) for _, v in samples))


def test_recording_keeps_every_sample_in_order() -> None:
    recording = Recording(interval_s=1)
    # load is absent from the second request, so it steps 2.5 s (a gap at a 1 s
    # interval); the third request sends its labels in another order, and -0.0
    # must stay -0.0.
    recording.add(body((UP, [(1000, 1.0)]), (LOAD, [(1000, 0.5)])), HEADERS)
    recording.add(body((UP, [(2000, 1.0)])), HEADERS)
    recording.add(body((tuple(reversed(LOAD)), [(3500, -0.0)]), (UP, [(3000, 0.0)])), HEADERS)
    assert recording.corpus({"x": 1}).series == (
        series(LOAD, [(1000, 0.5), (3500, -0.0)]),
        series(UP, [(1000, 1.0), (2000, 1.0), (3000, 0.0)]),
    )
    assert recording.duplicates == 0
    assert recording.gaps == [(series_key(LOAD), 1000, 3500)]


def test_samples_that_arrive_late_are_sorted_into_place() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(2000, 1.0)])), HEADERS)
    recording.add(body((UP, [(1000, 2.0), (3000, 3.0)])), HEADERS)
    assert recording.corpus({}).series == (series(UP, [(1000, 2.0), (2000, 1.0), (3000, 3.0)]),)
    assert recording.gaps == []


def test_an_exact_resend_is_dropped_and_counted() -> None:
    recording = Recording(interval_s=1)
    request = body((UP, [(1000, 1.0), (2000, 1.0)]), (LOAD, [(1000, 0.5)]))
    recording.add(request, HEADERS)
    before = recording.corpus({})
    recording.add(request, HEADERS)
    assert recording.duplicates == 3
    assert recording.corpus({}) == before


def test_a_resend_inside_one_request_is_counted_too() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(1000, 1.0), (1000, 1.0)])), HEADERS)
    assert recording.duplicates == 1
    assert recording.corpus({}).series == (series(UP, [(1000, 1.0)]),)


def test_a_conflicting_resend_is_refused() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(1000, 1.0)])), HEADERS)
    with pytest.raises(CorpusError, match="conflict"):
        recording.add(body((UP, [(1000, 2.0)])), HEADERS)


def test_a_conflict_inside_one_request_is_refused() -> None:
    recording = Recording(interval_s=1)
    with pytest.raises(CorpusError, match="conflict"):
        recording.add(body((UP, [(1000, 1.0), (1000, 2.0)])), HEADERS)


def test_a_refused_request_leaves_nothing_behind() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(1000, 1.0)])), HEADERS)
    with pytest.raises(CorpusError, match="conflict"):
        # LOAD is fine, UP conflicts: the whole request is refused, LOAD too.
        recording.add(body((LOAD, [(1000, 0.5)]), (UP, [(1000, 9.0)])), HEADERS)
    assert recording.corpus({}).series == (series(UP, [(1000, 1.0)]),)


def test_the_nan_payload_of_a_stale_marker_survives() -> None:
    stale = 0x7FF0000000000002
    value = struct.unpack("<d", struct.pack("<Q", stale))[0]
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(1000, value)])), HEADERS)
    assert recording.corpus({}).series[0].bits == (stale,)


def test_a_step_over_twice_the_interval_is_recorded_as_a_gap() -> None:
    recording = Recording(interval_s=15)
    recording.add(body((UP, [(0, 1.0), (15_000, 1.0), (45_000, 1.0), (75_001, 1.0)])), HEADERS)
    # 30 s is exactly twice the interval: not a gap; 30.001 s is.
    assert recording.gaps == [(series_key(UP), 45_000, 75_001)]


def test_a_series_without_samples_is_not_kept() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [])), HEADERS)
    assert recording.corpus({}).series == ()


def test_a_series_with_a_repeated_label_name_is_refused() -> None:
    recording = Recording(interval_s=1)
    with pytest.raises(CorpusError, match="label"):
        recording.add(body(((("a", "1"), ("a", "2")), [(1000, 1.0)])), HEADERS)


@pytest.mark.parametrize(
    "headers",
    [
        {**HEADERS, "Content-Encoding": "zstd"},
        {**HEADERS, "Content-Type": "application/x-protobuf;proto=io.prometheus.write.v2.Request"},
        {k: v for k, v in HEADERS.items() if k != "Content-Encoding"},
    ],
)
def test_what_is_not_remote_write_1_snappy_is_refused(headers: dict[str, str]) -> None:
    with pytest.raises(CorpusError, match=r"remote write 1\.0"):
        Recording(interval_s=1).add(body((UP, [(1000, 1.0)])), headers)


def test_a_body_that_is_not_snappy_or_not_protobuf_is_refused() -> None:
    recording = Recording(interval_s=1)
    with pytest.raises(CorpusError, match="snappy"):
        recording.add(b"\xff\xff\xff not snappy", HEADERS)
    with pytest.raises(CorpusError, match="WriteRequest"):
        recording.add(bytes(cramjam.snappy.compress_raw(b"\x0a\x05abc")), HEADERS)


def test_header_names_are_case_insensitive() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(1000, 1.0)])), {"content-encoding": "Snappy"})
    assert recording.corpus({}).samples() == 1


def test_the_corpus_is_one_the_writer_accepts(tmp_path: Path) -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(1000, 1.0)]), (LOAD, [(1000, 0.5)])), HEADERS)
    corpus = recording.corpus({"interval_s": 1, "gaps": [[series_key(UP), 1, 2]], "n": None})
    write_corpus(tmp_path / "c.jsonl.zst", corpus)
    assert read_corpus(tmp_path / "c.jsonl.zst") == corpus
    assert isinstance(corpus, Corpus)


def test_series_key_reads_like_a_selector() -> None:
    assert series_key(UP) == '{__name__="up",job="t"}'
    assert series_key(()) == "{}"
    # JSON-safe for meta, whatever the label text holds
    assert json.loads(json.dumps(series_key((("a", '"\\\n'),)))) == series_key((("a", '"\\\n'),))


def post(url: str, data: bytes, headers: dict[str, str]) -> int:
    request = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            status: int = response.status
            return status
    except urllib.error.HTTPError as error:
        with error:  # its body is a temporary file: closed, not left to the collector
            return error.code


def test_the_recorder_answers_204_and_records() -> None:
    recording = Recording(interval_s=1)
    server, port = serve_recorder(recording)
    try:
        status = post(
            f"http://127.0.0.1:{port}/api/v1/write", body((UP, [(1000, 1.0)])), dict(HEADERS)
        )
    finally:
        server.shutdown()
        server.server_close()
    assert status == 204
    assert recording.corpus({}).series == (series(UP, [(1000, 1.0)]),)
    assert recording.refused == []


def test_the_recorder_answers_400_and_remembers_what_it_refused() -> None:
    recording = Recording(interval_s=1)
    server, port = serve_recorder(recording)
    try:
        url = f"http://127.0.0.1:{port}/api/v1/write"
        assert post(url, body((UP, [(1000, 1.0)])), dict(HEADERS)) == 204
        assert post(url, body((UP, [(1000, 2.0)])), dict(HEADERS)) == 400
    finally:
        server.shutdown()
        server.server_close()
    assert len(recording.refused) == 1
    assert "conflict" in recording.refused[0]
    # what was accepted before is still there
    assert recording.corpus({}).series == (series(UP, [(1000, 1.0)]),)


@pytest.mark.parametrize(
    ("text", "seconds"),
    [("90s", 90.0), ("3m", 180.0), ("17h", 61200.0), ("1.5h", 5400.0), ("0.5s", 0.5)],
)
def test_durations_take_s_m_and_h(text: str, seconds: float) -> None:
    assert parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["", "17", "h", "5d", "-3m", "0s", "1e3s", "nan s", "infh"])
def test_durations_without_a_known_suffix_or_not_positive_are_refused(text: str) -> None:
    with pytest.raises(ValueError, match="duration"):
        parse_duration(text)


def pins(path: Path) -> dict[str, str]:
    """The string constants of a module, read as text so no container package is imported."""
    return {
        target.id: node.value.value
        for node in ast.parse(path.read_text()).body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
        for target in node.targets
        if isinstance(target, ast.Name) and isinstance(node.value.value, str)
    }


def test_bench_image_pins_match_the_containers_tests() -> None:
    # Read as text: importing tests/containers/conftest.py needs the container
    # packages, which the default suite must not need, and bench/ never imports tests/.
    theirs = pins(Path(__file__).parent / "containers" / "conftest.py")
    assert theirs["PROMETHEUS_IMAGE"] == PROMETHEUS_IMAGE
    assert theirs["NODE_EXPORTER_IMAGE"] == NODE_EXPORTER_IMAGE
    # the pin-drift test reads the containers' pins, so the pin reader must see them
    assert "@sha256:" in PROMETHEUS_IMAGE


def test_every_image_is_pinned_by_version_and_digest() -> None:
    for image in (PROMETHEUS_IMAGE, NODE_EXPORTER_IMAGE, VICTORIA_METRICS_IMAGE):
        name, _, digest = image.partition("@sha256:")
        assert ":v" in name
        assert len(digest) == 64
        assert set(digest) <= set("0123456789abcdef")
    assert VICTORIA_METRICS_IMAGE.startswith("docker.io/victoriametrics/victoria-metrics:v1.158.0@")


def test_a_series_that_starts_late_or_ends_early_is_listed_with_its_distance() -> None:
    recording = Recording(interval_s=1)
    other = (("__name__", "other"),)
    recording.add(body((UP, [(t * 1000, 1.0) for t in range(11)])), HEADERS)
    # starts 5 s after the run began, ends with it
    recording.add(body((LOAD, [(t * 1000, 1.0) for t in range(5, 11)])), HEADERS)
    # starts with the run, ends 8 s before its end
    recording.add(body((other, [(t * 1000, 1.0) for t in range(3)])), HEADERS)
    assert recording.ragged_edges() == [
        (series_key(LOAD), "starts late", 5000),
        (series_key(other), "ends early", 8000),
    ]


def test_edges_within_twice_the_interval_are_not_ragged() -> None:
    recording = Recording(interval_s=1)
    recording.add(body((UP, [(0, 1.0), (10_000, 1.0)])), HEADERS)
    recording.add(body((LOAD, [(2000, 1.0), (8000, 1.0)])), HEADERS)
    assert recording.ragged_edges() == []
    assert Recording(interval_s=1).ragged_edges() == []


def test_threads_adding_interleaved_batches_give_the_sequential_corpus() -> None:
    batches = [
        body(
            (UP, [(t * 1000, float(t)) for t in range(start, start + 5)]),
            (LOAD, [(t * 1000, t / 2) for t in range(start, start + 5)]),
        )
        for start in range(0, 200, 5)
    ]
    sequential = Recording(interval_s=1)
    for batch in batches:
        sequential.add(batch, HEADERS)

    concurrent = Recording(interval_s=1)

    # every thread takes every 4th batch backwards (so batches arrive out of
    # order) and resends the one before it (so duplicates race too)
    def work(offset: int) -> None:
        for batch in reversed(batches[offset::4]):
            concurrent.add(batch, HEADERS)
            concurrent.add(batch, HEADERS)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert concurrent.corpus({}) == sequential.corpus({})
    assert concurrent.duplicates == len(batches) * 10
    assert concurrent.gaps == []
    assert concurrent.refused == []


def test_the_recorder_answers_500_to_a_failure_that_is_not_a_refusal_and_remembers_it() -> None:
    recording = Recording(interval_s=1)
    server, port = serve_recorder(recording)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=5) as conn:
            conn.sendall(b"POST /api/v1/write HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\n")
            answer = conn.recv(100)
    finally:
        server.shutdown()
        server.server_close()
    assert answer.startswith(b"HTTP/1.1 500")
    assert len(recording.refused) == 1
    assert "ValueError" in recording.refused[0]


def test_a_failed_write_leaves_the_file_that_was_there(tmp_path: Path) -> None:
    out = tmp_path / "c.jsonl.zst"
    good = Corpus({"n": 1}, (series(UP, [(1000, 1.0)]),))
    write_corpus_atomically(out, good)
    assert read_corpus(out) == good
    bad = Corpus({"n": object()}, good.series)  # not JSON-native: the writer refuses
    with pytest.raises(CorpusError):
        write_corpus_atomically(out, bad)
    assert read_corpus(out) == good
    assert sorted(p.name for p in tmp_path.iterdir()) == ["c.jsonl.zst"]
    # and a good re-run replaces it
    newer = Corpus({"n": 2}, good.series)
    write_corpus_atomically(out, newer)
    assert read_corpus(out) == newer


class FakeContainer(Started):
    """A container as `collect` sees it; `statuses` is what it reports on each check."""

    def __init__(
        self,
        *,
        statuses: Iterable[str] = (),
        exit_code: int = 0,
        log: list[str] | None = None,
        name: str = "",
    ) -> None:
        self.statuses = list(statuses)
        self.exit_code = exit_code
        self.log = log if log is not None else []
        self.name = name

    @override
    def mapped_port(self, exposed: int) -> int:
        return exposed

    @override
    def wait_ready(self, exposed: int, path: str, what: str) -> None:
        self.log.append(f"ready {what}")

    @override
    def status(self) -> str:
        return self.statuses.pop(0) if self.statuses else "running"

    @override
    def stop_gracefully(self, timeout_s: int) -> int:
        self.log.append(f"stop {self.name} {timeout_s}")
        return self.exit_code

    @override
    def remove(self) -> None:
        self.log.append(f"remove {self.name}")


class FakeRuntime(Runtime):
    def __init__(self, exporter: FakeContainer, prometheus: FakeContainer) -> None:
        self.started = {"node-exporter": exporter, "prometheus": prometheus}
        self.log: list[str] = []

    @override
    def host(self) -> str:
        return "host.test"

    @override
    def start(self, image: str, exposed: int, files: dict[str, bytes]) -> FakeContainer:
        return self.started["node-exporter" if "node-exporter" in image else "prometheus"]


class FakeClock:
    """Time that only `sleep` moves: a 17 hour run takes no time."""

    def __init__(self, on_sleep: Callable[[int], None] | None = None) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []
        self.on_sleep = on_sleep

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        if self.on_sleep:
            self.on_sleep(len(self.sleeps))

    def __call__(self) -> float:
        return self.now


def run_collect(
    tmp_path: Path,
    exporter: FakeContainer,
    prometheus: FakeContainer,
    clock: FakeClock,
    duration_s: float = 100.0,
) -> tuple[Path, Corpus | None, CorpusError | RuntimeError | None]:
    from bench.corpus_collect import collect

    out = tmp_path / "c.jsonl.zst"
    runtime = FakeRuntime(exporter, prometheus)
    try:
        return (
            out,
            collect(out, 1, duration_s, runtime=runtime, sleep=clock.sleep, clock=clock),
            None,
        )
    except (CorpusError, RuntimeError) as error:
        return out, None, error


def nothing_written(tmp_path: Path) -> bool:
    return list(tmp_path.iterdir()) == []


def test_collect_with_everything_healthy_stops_prometheus_first_and_writes(tmp_path: Path) -> None:
    log: list[str] = []
    exporter = FakeContainer(log=log, name="exporter")
    prometheus = FakeContainer(log=log, name="prometheus")
    clock = FakeClock()
    out, corpus, error = run_collect(tmp_path, exporter, prometheus, clock)
    assert error is None
    assert corpus is not None
    assert clock.sleeps == [30.0, 30.0, 30.0, 10.0]
    # flushed before anything is removed, Prometheus before the exporter
    assert log.index("stop prometheus 60") < log.index("remove prometheus")
    assert log.index("remove prometheus") < log.index("remove exporter")
    assert corpus.meta["duration_s"] == 100.0
    assert read_corpus(out) == corpus
    assert [p.name for p in tmp_path.iterdir()] == ["c.jsonl.zst"]


def test_collect_fails_naming_node_exporter_when_it_dies_mid_run(tmp_path: Path) -> None:
    log: list[str] = []
    exporter = FakeContainer(statuses=["running", "exited"], log=log, name="exporter")
    prometheus = FakeContainer(log=log, name="prometheus")
    clock = FakeClock()
    _, _, error = run_collect(tmp_path, exporter, prometheus, clock)
    assert isinstance(error, RuntimeError)
    assert "node_exporter" in str(error)
    assert "exited" in str(error)
    assert len(clock.sleeps) == 2  # noticed at the second check, not at the end
    assert nothing_written(tmp_path)
    assert "remove prometheus" in log
    assert "remove exporter" in log
    assert "stop prometheus 60" not in log


def test_collect_fails_naming_prometheus_when_it_dies_mid_run(tmp_path: Path) -> None:
    prometheus = FakeContainer(statuses=["exited"])
    _, _, error = run_collect(tmp_path, FakeContainer(), prometheus, FakeClock())
    assert isinstance(error, RuntimeError)
    assert "Prometheus" in str(error)
    assert nothing_written(tmp_path)


@pytest.mark.parametrize("code", [137, 1, 2])
def test_collect_fails_and_writes_nothing_when_prometheus_does_not_stop_cleanly(
    tmp_path: Path, code: int
) -> None:
    log: list[str] = []
    exporter = FakeContainer(log=log, name="exporter")
    prometheus = FakeContainer(exit_code=code, log=log, name="prometheus")
    _, _, error = run_collect(tmp_path, exporter, prometheus, FakeClock())
    assert isinstance(error, RuntimeError)
    assert f"exited with {code}" in str(error)
    assert nothing_written(tmp_path)  # no corpus, and no .part either
    assert "remove prometheus" in log
    assert "remove exporter" in log


def test_a_refusal_partway_through_aborts_at_the_next_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log: list[str] = []
    prometheus = FakeContainer(log=log, name="prometheus")
    holder: list[Recording] = []

    def refuse_on_second_sleep(n: int) -> None:
        if n == 2:
            holder[0].refused.append("conflict at 1000 in {}")

    clock = FakeClock(on_sleep=refuse_on_second_sleep)
    original = Recording

    def capture(interval_s: int) -> Recording:
        holder.append(original(interval_s))
        return holder[0]

    monkeypatch.setattr("bench.corpus_collect.Recording", capture)
    _, _, error = run_collect(tmp_path, FakeContainer(), prometheus, clock, 1000.0)
    assert isinstance(error, CorpusError)
    assert "refused" in str(error)
    assert "conflict" in str(error)
    assert len(clock.sleeps) == 2  # of 34: the run did not go on to the end
    assert "stop prometheus 60" not in log
    assert nothing_written(tmp_path)


def started_at(port: int, monkeypatch: pytest.MonkeyPatch) -> Started:
    """A container the real runtime started, its port mapped to the local `port`.

    A stand-in replaces testcontainers' class: the default suite starts no
    container, and the poll under test is the real one."""

    class StandIn:
        def __init__(self, image: str, command: str | None = None) -> None:
            pass

        def with_exposed_ports(self, *_ports: int) -> Self:
            return self

        def start(self) -> Self:
            return self

        def get_container_host_ip(self) -> str:
            return "127.0.0.1"

        def get_exposed_port(self, _port: int) -> int:
            return port

    module = ModuleType("testcontainers.core.container")
    monkeypatch.setattr(module, "DockerContainer", StandIn, raising=False)
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return PodmanOrDockerRuntime().start("image", 9090, {})


def test_waiting_for_a_container_outlasts_a_dropped_connection_and_closes_every_error_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with server_answering(None, 500, 503, 200) as server:
        started = started_at(server.server_port, monkeypatch)
        assert left_open(lambda: started.wait_ready(9090, "/-/ready", "Prometheus")) == []


def test_a_container_not_ready_by_the_deadline_is_a_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The module's clock is replaced, so the deadline of a minute takes no time.
    clock = FakeClock()
    fake_time = SimpleNamespace(monotonic=clock, sleep=clock.sleep)
    monkeypatch.setattr("bench.corpus_collect.time", fake_time)
    with server_answering(503) as server:
        started = started_at(server.server_port, monkeypatch)
        with pytest.raises(TimeoutError, match="Prometheus not ready"):
            started.wait_ready(9090, "/-/ready", "Prometheus")
