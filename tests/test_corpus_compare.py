"""The corpus replay into gregoreo: the shift, the requests, and the `.col` measurement.

No container: gregoreo runs in this process on a DiskMedium in the test's
directory, and the requests are decoded back with the recorder's protobuf
classes (bench/corpus_collect.py), not with gregoreo's decoder, so the
replay's encoding is checked by other hands than the ones that read it in
production.
"""

import threading
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import pairwise

import cramjam
import pytest

import bench.corpus_compare as corpus_compare
from bench.corpus import Corpus, CorpusSeries, bits_of
from bench.corpus_collect import _WRITE_REQUEST
from bench.corpus_compare import (
    GregoreoRow,
    VmRow,
    measure_gregoreo,
    measure_vm,
    parse_vm_metrics,
    requests,
    segment_size_for,
    shift,
)
from bench.images import VICTORIA_METRICS_IMAGE
from gregoreo.infrastructure import wal as wal_module

STALE = 0x7FF0000000000002
MINUTE = 60_000


def labels(name: str, **more: str) -> tuple[tuple[str, str], ...]:
    return tuple(sorted({"__name__": name, **more}.items()))


def synthetic(series: int, samples: int, interval_ms: int = 15_000) -> Corpus:
    """`series` series of `samples` samples each, one scrape every `interval_ms`.

    Counters and gauges of the shapes node_exporter has, so the codec sees
    something like real input; every series ends with a stale marker.
    """
    start = 1_700_000_000_000
    out = []
    for i in range(series):
        ts = tuple(start + k * interval_ms for k in range(samples))
        if i % 2:
            values = [float(k * (i + 1) * 3) for k in range(samples)]  # a counter
        else:
            values = [((k * 7 + i) % 13) / 4 for k in range(samples)]  # a gauge
        bits = (*(bits_of(v) for v in values[:-1]), STALE)
        out.append(CorpusSeries(labels(f"m{i:02d}", job="node"), ts, bits))
    return Corpus({"interval_s": interval_ms // 1000}, tuple(sorted(out, key=lambda s: s.labels)))


def month_start_ms(year: int, month: int) -> int:
    return int(datetime(year, month, 1, tzinfo=UTC).timestamp() * 1000)


def test_shift_keeps_every_delta_and_every_bit():
    corpus = synthetic(3, 50)
    now = month_start_ms(2026, 12) + 10 * 24 * 3600 * 1000  # mid-month: no boundary near
    shifted = shift(corpus, now)
    assert shifted.meta == corpus.meta
    assert [s.labels for s in shifted.series] == [s.labels for s in corpus.series]
    for before, after in zip(corpus.series, shifted.series, strict=True):
        assert after.bits == before.bits
        assert [b - a for a, b in pairwise(after.timestamps)] == [
            b - a for a, b in pairwise(before.timestamps)
        ]
    # One constant for every series, and the corpus ends 1 minute before now.
    offsets = {
        a.timestamps[0] - b.timestamps[0]
        for a, b in zip(shifted.series, corpus.series, strict=True)
    }
    assert len(offsets) == 1
    assert max(s.timestamps[-1] for s in shifted.series) == now - MINUTE


def test_shift_moves_a_window_that_would_cross_a_month_into_one_month():
    two_hours = 2 * 60 * MINUTE
    corpus = Corpus(
        {},
        (
            CorpusSeries(labels("a"), (0, two_hours // 2, two_hours), (1, 2, 3)),
            CorpusSeries(labels("b"), (MINUTE,), (4,)),
        ),
    )
    month = month_start_ms(2027, 1)
    shifted = shift(corpus, month + 30 * MINUTE)
    assert max(s.timestamps[-1] for s in shifted.series) == month - MINUTE
    assert min(s.timestamps[0] for s in shifted.series) == month - MINUTE - two_hours
    assert shifted.series[1].timestamps == (month - MINUTE - two_hours + MINUTE,)


def test_shift_refuses_a_window_longer_than_any_month_and_an_empty_corpus():
    forty_days = 40 * 24 * 60 * MINUTE
    long = Corpus({}, (CorpusSeries(labels("a"), (0, forty_days), (1, 2)),))
    with pytest.raises(ValueError, match="month"):
        shift(long, month_start_ms(2027, 1) + 30 * MINUTE)
    with pytest.raises(ValueError, match="no samples"):
        shift(Corpus({}, ()), month_start_ms(2027, 1))


def decode(body: bytes) -> list[tuple[tuple[tuple[str, str], ...], int, int]]:
    """(labels, timestamp, bits) of every sample in a snappy body, in body order."""
    request = _WRITE_REQUEST.FromString(bytes(cramjam.snappy.decompress_raw(body)))
    return [
        (tuple((label.name, label.value) for label in ts.labels), s.timestamp, s.value)
        for ts in request.timeseries
        for s in ts.samples
    ]


def test_requests_carry_every_sample_once_in_time_order():
    # b is absent from the scrape at 2000 (it went stale at 1000 and came
    # back), c starts late; two scrapes of three series and a cap of 2 split
    # a scrape over two requests.
    a, b, c = labels("a"), labels("b"), labels("c")
    corpus = Corpus(
        {},
        (
            CorpusSeries(a, (1000, 2000, 3000), (bits_of(1.0), bits_of(2.0), bits_of(-0.0))),
            CorpusSeries(b, (1000, 3000), (STALE, bits_of(5.5))),
            CorpusSeries(c, (3000,), (bits_of(float("nan")),)),
        ),
    )
    bodies = list(requests(corpus, max_samples=2))
    decoded = [decode(body) for body in bodies]
    assert decoded == [
        [(a, 1000, bits_of(1.0)), (b, 1000, STALE)],
        [(a, 2000, bits_of(2.0))],
        [(a, 3000, bits_of(-0.0)), (b, 3000, bits_of(5.5))],
        [(c, 3000, bits_of(float("nan")))],
    ]
    # Never more than one timestamp in a request: a request is one scrape (or
    # a part of one), so a segment overshoots its size by at most one scrape.
    assert all(len({t for _, t, _ in d}) == 1 for d in decoded)


def test_requests_refuse_a_cap_below_one():
    with pytest.raises(ValueError, match="max_samples"):
        list(requests(synthetic(1, 1), max_samples=0))


def test_segment_size_for_scales_with_target_and_series():
    corpus = synthetic(20, 10)
    assert segment_size_for(corpus, 128) == 2 * segment_size_for(corpus, 64)
    assert segment_size_for(synthetic(40, 10), 64) == 2 * segment_size_for(corpus, 64)
    with pytest.raises(ValueError, match="samples_per_series"):
        segment_size_for(corpus, 0)


@pytest.fixture
def no_fsync(monkeypatch):
    """Skip the fsyncs: what is measured is bytes on disk, not durability, and
    F_FULLFSYNC on macOS would make the replay seconds slower per hundred requests."""
    monkeypatch.setattr(wal_module, "sync", lambda fd: None)
    monkeypatch.setattr(wal_module, "_flush_directory", lambda fd: None)


def test_measure_gregoreo_holds_every_corpus_sample(tmp_path, no_fsync):
    corpus = synthetic(20, 600)
    row = measure_gregoreo(corpus, 64, tmp_path)
    assert isinstance(row, GregoreoRow)
    assert row.target == 64
    assert row.segment_size == segment_size_for(corpus, 64)
    assert row.samples == corpus.samples()
    assert row.segments >= 2
    assert 64 * 0.75 <= row.measured_samples_per_series <= 64 * 1.25
    assert 0 < row.block_bytes < row.col_bytes
    assert row.block_b_per_sample == row.block_bytes / row.samples
    assert row.col_b_per_sample == row.col_bytes / row.samples


def test_measure_gregoreo_fails_when_a_sample_is_missing(tmp_path, no_fsync, monkeypatch):
    real = corpus_compare.requests

    def one_request_short(corpus, max_samples=2000):
        bodies = real(corpus, max_samples)
        next(bodies)  # the first scrape never arrives
        yield from bodies

    monkeypatch.setattr(corpus_compare, "requests", one_request_short)
    corpus = synthetic(4, 40)
    with pytest.raises(AssertionError, match=f"{corpus.samples() - 4} .*{corpus.samples()}"):
        measure_gregoreo(corpus, 64, tmp_path)


# --- VictoriaMetrics' side: no container, a stub that speaks the few endpoints used ---

METRICS = """\
# HELP vm_data_size_bytes The size of the data
# TYPE vm_data_size_bytes gauge
vm_data_size_bytes{type="storage/big"} 1000
vm_data_size_bytes{type="storage/small"} 234
vm_data_size_bytes{type="indexdb/file"} 50
vm_data_size_bytes{type="indexdb/inmemory"} 7
vm_rows{type="storage/big"} 90
vm_rows{type="storage/small"} 10
vm_rows{type="indexdb/file"} 3
vm_rows{type="indexdb/inmemory"} 4
vm_http_requests_total{path="/metrics"} 99
vm_data_size_bytes_other 5
"""


def test_parse_vm_metrics_sums_storage_types_and_keeps_indexdb_apart():
    # (rows of storage, storage bytes, indexdb bytes): the index rows are
    # not samples (the sizing guide's `type!~"indexdb.*"`), and the index's
    # bytes are reported beside the storage's, not inside them.
    assert parse_vm_metrics(METRICS) == (100, 1234, 57)


def test_parse_vm_metrics_of_an_empty_scrape_is_zero():
    assert parse_vm_metrics("") == (0, 0, 0)


def test_vm_row_divides_by_the_samples_sent_not_by_the_rows_stored():
    row = VmRow(samples_sent=200, rows=190, storage_bytes=400, indexdb_bytes=100)
    assert row.b_per_sample == 2.0
    assert row.b_per_sample_with_index == 2.5


class StubVictoriaMetrics:
    """The endpoints `measure_vm` uses, over a real socket, with the numbers a test sets.

    `/metrics` shows `rows` stored so far (every sample POSTed, unless
    `drop` of them are not kept) once `/internal/force_flush` was called
    (VictoriaMetrics buffers rows in memory first), and the sizes from
    `sizes` (a list: one entry per scrape, the last repeated), so a test can
    make the size keep changing. `calls` is the order things were called in.
    """

    def __init__(self, drop: int = 0, sizes: list[int] | None = None):
        self.calls: list[str] = []
        self.received = 0
        self.flushed = False
        self.drop = drop
        self.sizes = sizes or [500]
        self.scrapes = 0
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                if self.path == "/api/v1/write":
                    stub.received += len(decode(body))
                    stub.calls.append("write")
                    stub.headers = dict(self.headers)
                else:
                    stub.calls.append(self.path)
                    stub.flushed = stub.flushed or self.path == "/internal/force_flush"
                self.send_response(204)
                self.end_headers()

            def do_GET(self):
                stub.calls.append(self.path)
                size = stub.sizes[min(stub.scrapes, len(stub.sizes) - 1)]
                stub.scrapes += 1
                rows = max(stub.received - stub.drop, 0) if stub.flushed else 0
                text = (
                    f'vm_rows{{type="storage/small"}} {rows}\n'
                    f'vm_data_size_bytes{{type="storage/small"}} {size}\n'
                    'vm_data_size_bytes{type="indexdb/file"} 40\n'
                )
                self.send_response(200)
                self.end_headers()
                self.wfile.write(text.encode())

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class StubRuntime:
    """The container runtime seam, started with a stub in place of VictoriaMetrics."""

    def __init__(self, stub: StubVictoriaMetrics):
        self.stub = stub
        self.started: list[tuple[str, int, str | None]] = []
        self.removed = False

    def host(self) -> str:
        return "localhost"

    def start(self, image, exposed, files, command=None):
        self.started.append((image, exposed, command))
        return self

    def url(self, exposed):
        return f"http://127.0.0.1:{self.stub.server.server_address[1]}"

    def wait_ready(self, exposed, path, what):
        self.started.append((path, exposed, what))

    def remove(self):
        self.removed = True


class FakeTime:
    """A clock that sleep advances, so a 5 s quiet period costs no real time."""

    def __init__(self):
        self.now = 0.0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


@pytest.fixture
def stub():
    made = []

    def make(**kwargs):
        made.append(StubVictoriaMetrics(**kwargs))
        return made[-1]

    yield make
    for s in made:
        s.close()


def run_vm(corpus, stub, **kwargs):
    runtime = StubRuntime(stub)
    time_ = FakeTime()
    row = measure_vm(corpus, runtime=runtime, clock=time_.clock, sleep=time_.sleep, **kwargs)
    return row, runtime


def test_measure_vm_sends_everything_flushes_then_merges_then_reads(stub):
    s = stub(sizes=[100, 300, 300])
    corpus = synthetic(3, 20)
    row, runtime = run_vm(corpus, s)
    assert row == VmRow(samples_sent=60, rows=60, storage_bytes=300, indexdb_bytes=40)
    assert runtime.removed
    image, exposed, command = runtime.started[0]
    assert image == VICTORIA_METRICS_IMAGE and exposed == 8428
    assert "-retentionPeriod=100y" in command
    assert s.headers["X-Prometheus-Remote-Write-Version"] == "0.1.0"
    # Every write, then the flush, then the merge, with scrapes between.
    names = [c for c in s.calls if c != "/metrics"]
    assert names == ["write"] * len(list(requests(corpus))) + [
        "/internal/force_flush",
        "/internal/force_merge",
    ]
    assert s.calls.index("/internal/force_flush") < s.calls.index("/internal/force_merge")


def test_measure_vm_reports_fewer_rows_than_sent_and_does_not_fail(stub):
    row, _ = run_vm(synthetic(3, 20), stub(drop=3))
    assert (row.samples_sent, row.rows) == (60, 57)
    assert row.b_per_sample == row.storage_bytes / 60


def test_measure_vm_waits_until_the_size_stops_changing(stub):
    s = stub(sizes=[100, 200, 300, 400, 500])
    row, _ = run_vm(synthetic(2, 5), s)
    assert row.storage_bytes == 500


def test_measure_vm_times_out_with_the_last_metrics_attached(stub):
    # A size that never settles (it grows on every scrape).
    s = stub(sizes=list(range(1, 1000)))
    with pytest.raises(TimeoutError, match=r"vm_data_size_bytes\{type=\"storage/small\"\} \d+"):
        run_vm(synthetic(2, 5), s)


def test_measure_vm_removes_its_container_when_a_write_is_refused(stub):
    s = stub()
    runtime = StubRuntime(s)
    time_ = FakeTime()
    s.close()  # nothing listens: the first POST is refused
    with pytest.raises(OSError):
        measure_vm(synthetic(2, 5), runtime=runtime, clock=time_.clock, sleep=time_.sleep)
    assert runtime.removed
