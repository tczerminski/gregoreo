"""The corpus replay into gregoreo: the shift, the requests, and the `.col` measurement.

No container: gregoreo runs in this process on a DiskMedium in the test's
directory, and the requests are decoded back with the official protobuf
package (tests/rw_reference.py), not with gregoreo's decoder, so the
replay's encoding is checked by other hands than the ones that read it in
production.
"""

import json
import math
import os
import re
import sys
import threading
import time
from collections.abc import Callable, Generator, Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import pairwise
from pathlib import Path
from typing import Any, NoReturn, override

import cramjam
import pytest

import bench.corpus_compare as corpus_compare
from bench.corpus import Corpus, CorpusSeries, bits_of, corpus_digest, value_of, write_corpus
from bench.corpus_compare import (
    CompareError,
    GregoreoRow,
    ReadBack,
    SegmentTotals,
    VMContainer,
    VmRow,
    VMRuntime,
    compare,
    gregoreo_row,
    load,
    measure_gregoreo,
    measure_vm,
    parse_vm_activity,
    parse_vm_metrics,
    parse_vm_parts,
    read_back,
    render,
    requests,
    segment_size_for,
    shift,
    write_report,
)
from bench.images import VICTORIA_METRICS_IMAGE
from bench.remote_write_client import encode_write_request
from gregoreo.facts.infrastructure import wal as wal_module
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from tests.rw_reference import decode_write_request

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


def test_shift_keeps_every_delta_and_every_bit() -> None:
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


def test_shift_moves_a_window_that_would_cross_a_month_into_one_month() -> None:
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


def test_shift_refuses_a_window_longer_than_any_month_and_an_empty_corpus() -> None:
    forty_days = 40 * 24 * 60 * MINUTE
    long = Corpus({}, (CorpusSeries(labels("a"), (0, forty_days), (1, 2)),))
    with pytest.raises(ValueError, match="month"):
        shift(long, month_start_ms(2027, 1) + 30 * MINUTE)
    with pytest.raises(ValueError, match="no samples"):
        shift(Corpus({}, ()), month_start_ms(2027, 1))


def decode(body: bytes) -> list[tuple[tuple[tuple[str, str], ...], int, int]]:
    """(labels, timestamp, bits) of every sample in a snappy body, in body order."""
    return [
        (series.labels, timestamp, bits_of(value))
        for series in decode_write_request(bytes(cramjam.snappy.decompress_raw(body)))
        for timestamp, value in series.samples
    ]


def test_requests_carry_every_sample_once_in_time_order() -> None:
    # b is absent from the scrape at 2000 (it went stale at 1000 and came
    # back), c starts late; two scrapes of three series and a cap of 2 split
    # a scrape over two requests.
    a, b, c = labels("a", job="node"), labels("b"), labels("c")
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


def test_requests_refuse_a_cap_below_one() -> None:
    with pytest.raises(ValueError, match="max_samples"):
        list(requests(synthetic(1, 1), max_samples=0))


def test_segment_size_for_scales_with_target_and_series() -> None:
    corpus = synthetic(20, 10)
    assert segment_size_for(corpus, 128) == 2 * segment_size_for(corpus, 64)
    assert segment_size_for(synthetic(40, 10), 64) == 2 * segment_size_for(corpus, 64)
    with pytest.raises(ValueError, match="samples_per_series"):
        segment_size_for(corpus, 0)


@pytest.fixture
def no_fsync(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip the syncs: what is measured is bytes on disk, not durability, and a
    sync per append would only slow the replay."""
    monkeypatch.setattr(wal_module, "sync", lambda _fd: None)
    monkeypatch.setattr(os, "fsync", lambda _fd: None)  # a directory's sync


@pytest.mark.usefixtures("no_fsync")
def test_measure_gregoreo_holds_every_corpus_sample(tmp_path: Path) -> None:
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
    # The full segments are every segment but the last, and divide by their own samples.
    assert row.full_segments == row.segments - 1
    assert 0 < row.full_samples < row.samples
    assert row.full_block_b_per_sample == row.full_block_bytes / row.full_samples
    assert row.full_col_b_per_sample == row.full_col_bytes / row.full_samples


@pytest.mark.usefixtures("no_fsync")
def test_measure_gregoreo_of_one_segment_has_no_full_segment(
    tmp_path: Path,
) -> None:
    corpus = synthetic(4, 40)
    row = measure_gregoreo(corpus, 4096, tmp_path)
    assert row.segments == 1
    assert row.samples == corpus.samples()
    assert row.full_segments == 0
    assert row.full_samples == 0
    assert row.full_measured_samples_per_series is None
    assert row.full_block_b_per_sample is None
    assert row.full_col_b_per_sample is None


def test_gregoreo_row_of_one_segment_presents_no_remainder_as_full() -> None:
    row = gregoreo_row(4096, 100, [SegmentTotals(400, 4, 300, 500)])
    assert (row.segments, row.samples, row.measured_samples_per_series) == (1, 400, 100.0)
    assert (row.block_bytes, row.col_bytes) == (300, 500)
    assert row.full_segments == 0
    assert row.full_samples == 0
    assert row.full_measured_samples_per_series is None
    assert row.full_block_b_per_sample is None
    assert row.full_col_b_per_sample is None


def test_gregoreo_row_leaves_the_last_of_several_segments_out_of_the_full_figure() -> None:
    full = [SegmentTotals(4000, 10, 1000, 1100), SegmentTotals(4000, 10, 1200, 1300)]
    remainder = SegmentTotals(100, 10, 400, 600)
    row = gregoreo_row(512, 7, [*full, remainder])
    # Every segment: the corpus check and the all-segments columns.
    assert (row.segments, row.samples) == (3, 8100)
    assert (row.block_bytes, row.col_bytes) == (2600, 3000)
    assert row.measured_samples_per_series == 8100 / 30
    # The full segments: their own bytes over their own samples.
    assert (row.full_segments, row.full_samples) == (2, 8000)
    assert (row.full_block_bytes, row.full_col_bytes) == (2200, 2400)
    assert row.full_measured_samples_per_series == 400.0
    assert row.full_block_b_per_sample == 2200 / 8000
    assert row.full_col_b_per_sample == 2400 / 8000
    assert row.full_col_b_per_sample < row.col_b_per_sample  # the remainder costs more


def test_gregoreo_row_of_an_exact_multiple_still_leaves_the_last_segment_out() -> None:
    # A corpus that ends exactly where a segment fills: the last segment is
    # as full as the others, and still left out (nothing tells it apart cheaply).
    same = SegmentTotals(40960, 10, 1000, 1100)  # 4,096 a series
    row = gregoreo_row(4096, 7, [same, same, same])
    assert (row.full_segments, row.full_samples) == (2, 81920)
    assert row.full_measured_samples_per_series == 4096.0
    assert row.full_col_b_per_sample == row.col_b_per_sample  # costs only precision
    # And an empty active segment after the last roll is the one left out.
    row = gregoreo_row(4096, 7, [same, same, SegmentTotals(0, 0, 0, 120)])
    assert (row.full_segments, row.full_samples, row.full_col_bytes) == (2, 81920, 2200)
    assert row.measured_samples_per_series == 4096.0  # the empty one holds no series


def test_gregoreo_row_of_no_segment_is_empty() -> None:
    row = gregoreo_row(26, 7, [])
    assert (row.segments, row.samples, row.measured_samples_per_series) == (0, 0, 0.0)
    assert row.full_segments == 0
    assert row.full_measured_samples_per_series is None


@pytest.mark.usefixtures("no_fsync")
def test_measure_gregoreo_fails_when_a_sample_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = corpus_compare.requests

    def one_request_short(corpus: Corpus, max_samples: int = 2000) -> Iterator[bytes]:
        bodies = real(corpus, max_samples)
        next(bodies)  # the first scrape never arrives
        yield from bodies

    monkeypatch.setattr(corpus_compare, "requests", one_request_short)
    corpus = synthetic(4, 40)
    with pytest.raises(AssertionError, match=f"{corpus.samples() - 4} .*{corpus.samples()}"):
        measure_gregoreo(corpus, 64, tmp_path)


@pytest.mark.usefixtures("no_fsync")
@pytest.mark.parametrize(
    ("samples", "histograms"),
    [(((1, 99.5),), 0), ((), 1)],
    ids=["by the store, a sample older than its series' newest", "by the decoder, a histogram"],
)
def test_measure_gregoreo_fails_on_anything_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    samples: tuple[tuple[int, float], ...],
    histograms: int,
) -> None:
    # One more than the corpus has, so the count of the samples held is right all the same:
    # nothing but the refusal can fail the run.
    corpus = synthetic(4, 40)
    real = corpus_compare.requests

    def one_refused(corpus: Corpus, max_samples: int = 2000) -> Iterator[bytes]:
        yield from real(corpus, max_samples)
        yield encode_write_request([TimeSeries(corpus.series[0].labels, samples, histograms)])

    monkeypatch.setattr(corpus_compare, "requests", one_refused)
    with pytest.raises(AssertionError, match="gregoreo refused: "):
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


def test_parse_vm_metrics_sums_storage_types_and_keeps_indexdb_apart() -> None:
    # (rows of storage, storage bytes, indexdb bytes): the index rows are
    # not samples (the sizing guide's `type!~"indexdb.*"`), and the index's
    # bytes are reported beside the storage's, not inside them.
    assert parse_vm_metrics(METRICS) == (100, 1234, 57)


def test_parse_vm_metrics_counts_the_inmemory_storage_type_as_storage() -> None:
    # `storage/inmemory` is a real type in v1.158.0: samples not yet in a
    # file part. The prefix rule is `storage/*` for bytes and `not indexdb/*`
    # for rows, so a type that is added later is not silently dropped.
    text = (
        'vm_data_size_bytes{type="storage/inmemory"} 5\n'
        'vm_data_size_bytes{type="storage/metaindex"} 2\n'
        'vm_data_size_bytes{type="indexdb/metaindex"} 3\n'
        'vm_rows{type="storage/inmemory"} 11\n'
        'vm_rows{type="indexdb/inmemory"} 99\n'
    )
    assert parse_vm_metrics(text) == (11, 7, 3)


def test_parse_vm_activity_sums_merges_and_pending_rows_over_every_type() -> None:
    text = (
        'vm_active_merges{type="storage/small"} 1\n'
        'vm_active_merges{type="indexdb/file"} 2\n'
        'vm_merges_total{type="storage/big"} 10\n'
        'vm_merges_total{type="indexdb/inmemory"} 5\n'
        'vm_pending_rows{type="storage"} 4\n'
        'vm_pending_rows{type="indexdb"} 6\n'
        'vm_merges_total_other{type="x"} 99\n'
    )
    assert parse_vm_activity(text) == (3, 15, 10)


def test_parse_vm_parts_keeps_each_type_apart() -> None:
    text = (
        'vm_parts{type="storage/small"} 3\n'
        'vm_parts{type="storage/big"} 1\n'
        'vm_parts{type="indexdb/file"} 2\n'
        'vm_parts_other{type="storage/small"} 99\n'
    )
    assert parse_vm_parts(text) == {"indexdb/file": 2, "storage/big": 1, "storage/small": 3}
    assert parse_vm_parts("") == {}


def test_parse_vm_metrics_of_an_empty_scrape_is_zero() -> None:
    assert parse_vm_metrics("") == (0, 0, 0)


def test_vm_row_divides_by_the_samples_sent_not_by_the_rows_stored() -> None:
    row = VmRow(samples_sent=200, rows=190, storage_bytes=400, indexdb_bytes=100)
    assert row.b_per_sample == 2.0
    assert row.b_per_sample_with_index == 2.5


class StubVictoriaMetrics:
    """The endpoints `measure_vm` uses, over a real socket, with the numbers a test sets.

    `/metrics` shows `rows` stored so far (every sample POSTed, less `drop`)
    once `/internal/force_flush` was called. `sizes` and `actives` are the
    storage size and the merges running, one entry per scrape since
    `/internal/force_merge` was called (the last repeated), so a test can
    make a size stay flat during a merge and drop at its end. `merges` is
    whether the merge counter rises when force_merge is called (a node with
    nothing to merge leaves it alone). `fail_write` makes a write answer
    500; `fail_scrape_after` makes every scrape from that number on answer
    500. `calls` is the order things were called in.
    """

    def __init__(
        self,
        drop: int = 0,
        sizes: list[int] | None = None,
        actives: list[int] | None = None,
        *,
        merges: bool = True,
        fail_write: bool = False,
        fail_scrape_after: int | None = None,
        exported: Callable[[float], float] = lambda value: value,
    ) -> None:
        self.calls: list[str] = []
        self.headers: dict[str, str] = {}  # the last write's
        self.samples: dict[tuple[Any, ...], dict[int, float]] = {}
        self.exported = exported
        self.export_queries: list[str] = []
        self.received = 0
        self.flushed = False
        self.merge_called = False
        self.drop = drop
        self.sizes = sizes or [500]
        self.actives = actives or [0]
        self.merges = merges
        self.fail_write = fail_write
        self.fail_scrape_after = fail_scrape_after
        self.scrapes = 0
        self.since_merge = 0
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                if self.path == "/api/v1/write":
                    samples = decode(body)
                    stub.received += len(samples)
                    for key, ts, bits in samples:  # the recorder's decoder gives raw bits
                        stub.samples.setdefault(key, {})[ts] = value_of(bits)
                    stub.calls.append("write")
                    stub.headers = dict(self.headers)
                    if stub.fail_write:
                        self.send_response(500)
                        self.end_headers()
                        return
                else:
                    stub.calls.append(self.path)
                    stub.flushed = stub.flushed or self.path == "/internal/force_flush"
                    if self.path == "/internal/force_merge":
                        stub.merge_called = True
                self.send_response(204)
                self.end_headers()

            def do_GET(self) -> None:
                if self.path.startswith("/api/v1/export?"):
                    # What VictoriaMetrics' JSON export writes: NaN as null,
                    # floats as the shortest round-trip decimal (Python's
                    # json writes repr, the same digits).
                    stub.calls.append("export")
                    stub.export_queries.append(self.path)
                    self.send_response(200)
                    self.end_headers()
                    for key, samples in sorted(stub.samples.items()):
                        values = [stub.exported(v) for v in samples.values()]
                        line = {
                            "metric": dict(key),
                            "values": [None if math.isnan(v) else v for v in values],
                            "timestamps": list(samples),
                        }
                        self.wfile.write(json.dumps(line).encode() + b"\n")
                    return
                stub.calls.append(self.path)
                stub.scrapes += 1
                if stub.fail_scrape_after is not None and stub.scrapes > stub.fail_scrape_after:
                    self.send_response(500)
                    self.end_headers()
                    return
                n = stub.since_merge if stub.merge_called else 0
                size = stub.sizes[min(n, len(stub.sizes) - 1)]
                active = stub.actives[min(n, len(stub.actives) - 1)] if stub.merge_called else 0
                total = 1 if stub.merge_called and stub.merges else 0
                if stub.merge_called:
                    stub.since_merge += 1
                rows = max(stub.received - stub.drop, 0) if stub.flushed else 0
                text = (
                    f'vm_rows{{type="storage/small"}} {rows}\n'
                    f'vm_data_size_bytes{{type="storage/small"}} {size}\n'
                    'vm_data_size_bytes{type="indexdb/file"} 40\n'
                    f'vm_active_merges{{type="storage/big"}} {active}\n'
                    f'vm_merges_total{{type="storage/big"}} {total}\n'
                    'vm_pending_rows{type="storage"} 0\n'
                    f'vm_parts{{type="storage/small"}} {1 if total else 3}\n'
                    'vm_parts{type="indexdb/file"} 1\n'
                )
                self.send_response(200)
                self.end_headers()
                self.wfile.write(text.encode())

            @override
            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # Asks for a shutdown every 10 ms, not every 500: each test waits for one.
        threading.Thread(target=self.server.serve_forever, args=(0.01,), daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class StubRuntime(VMRuntime, VMContainer):
    """The container runtime seam, started with a stub in place of VictoriaMetrics."""

    def __init__(self, stub: StubVictoriaMetrics) -> None:
        self.stub = stub
        self.started: list[tuple[str, int, str | None]] = []
        self.removed = False

    def host(self) -> str:
        return "localhost"

    @override
    def start(
        self, image: str, exposed: int, files: dict[str, bytes], command: str | None = None
    ) -> StubRuntime:
        self.started.append((image, exposed, command))
        return self

    @override
    def url(self, exposed: int) -> str:
        return f"http://127.0.0.1:{self.stub.server.server_address[1]}"

    @override
    def wait_ready(self, exposed: int, path: str, what: str) -> None:
        self.started.append((path, exposed, what))

    @override
    def remove(self) -> None:
        self.removed = True


class FakeTime:
    """A clock that sleep advances, so a 5 s quiet period costs no real time."""

    def __init__(self) -> None:
        self.now = 0.0

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def stub() -> Iterator[Callable[..., StubVictoriaMetrics]]:
    made: list[StubVictoriaMetrics] = []

    def make(**kwargs: Any) -> StubVictoriaMetrics:
        made.append(StubVictoriaMetrics(**kwargs))
        return made[-1]

    yield make
    for s in made:
        s.close()


def run_vm(corpus: Corpus, stub: StubVictoriaMetrics, **kwargs: Any) -> tuple[VmRow, StubRuntime]:
    runtime = StubRuntime(stub)
    time_ = FakeTime()
    row = measure_vm(corpus, runtime=runtime, clock=time_.clock, sleep=time_.sleep, **kwargs)
    return row, runtime


def test_measure_vm_sends_everything_flushes_then_merges_then_reads(
    stub: Callable[..., StubVictoriaMetrics], monkeypatch: pytest.MonkeyPatch
) -> None:
    at(monkeypatch, "2026-12-12T21:59:59.999+00:00")  # replayed as if at 21:00
    s = stub(sizes=[100, 300, 300])
    corpus = synthetic(3, 20)
    row, runtime = run_vm(corpus, s)
    assert (row.samples_sent, row.rows, row.storage_bytes, row.indexdb_bytes) == (60, 60, 300, 40)
    # Read back after the size was read: every sample, bit for bit; the
    # synthetic series end in a stale marker, which the export writes as null.
    back = row.read_back
    assert back is not None
    assert (back.compared, back.values_differ, back.missing, back.extra) == (60, 0, 0, 0)
    assert back.nan_payloads_unchecked == 3
    assert back.seconds >= 0
    assert runtime.removed
    image, exposed, command = runtime.started[0]
    assert image == VICTORIA_METRICS_IMAGE
    assert exposed == 8428
    assert command is not None
    assert "-retentionPeriod=100y" in command
    assert s.headers["X-Prometheus-Remote-Write-Version"] == "0.1.0"
    # Every write, then the flush, then the merge, with scrapes between.
    names = [c for c in s.calls if c != "/metrics"]
    assert names == ["write"] * len(list(requests(corpus))) + [
        "/internal/force_flush",
        "/internal/force_merge",
        "export",
    ]
    # The export asks for every series over the whole replayed window.
    (query,) = s.export_queries
    now = datetime.fromisoformat("2026-12-12T21:00:00+00:00")
    shifted = shift(corpus, int(now.timestamp() * 1000))
    first = min(x.timestamps[0] for x in shifted.series)
    last = max(x.timestamps[-1] for x in shifted.series)
    assert "match%5B%5D=%7B__name__%21%3D%22%22%7D" in query
    assert f"start={first / 1000:.3f}" in query
    assert f"end={last / 1000:.3f}" in query
    assert s.calls.index("/internal/force_flush") < s.calls.index("/internal/force_merge")


def test_measure_vm_reports_fewer_rows_than_sent_and_does_not_fail(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    row, _ = run_vm(synthetic(3, 20), stub(drop=3))
    assert (row.samples_sent, row.rows) == (60, 57)
    assert row.b_per_sample == row.storage_bytes / 60


def test_measure_vm_waits_until_the_size_stops_changing(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    s = stub(sizes=[100, 200, 300, 400, 500])
    row, _ = run_vm(synthetic(2, 5), s)
    assert row.storage_bytes == 500


def test_measure_vm_takes_the_size_after_a_merge_that_kept_it_flat(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    # force_merge returns at once and the merge writes to a temporary part:
    # the size stays at 300 for 15 s (30 polls) while a merge is active, then
    # drops to 100 when it ends. A wait on a flat size alone returns 300.
    s = stub(sizes=[300] * 30 + [100], actives=[1] * 30 + [0])
    row, _ = run_vm(synthetic(2, 5), s)
    assert row.storage_bytes == 100


def test_measure_vm_with_nothing_to_merge_takes_the_size_after_the_grace(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    # No merge ever shows (the counter does not rise, none runs): after the
    # grace the size is taken as final.
    s = stub(sizes=[300], merges=False)
    row, _ = run_vm(synthetic(2, 5), s)
    assert row.storage_bytes == 300


def test_measure_vm_records_the_merge_it_saw(stub: Callable[..., StubVictoriaMetrics]) -> None:
    # Evidence that the size is a merged one: the counter before and after
    # force_merge, which condition ended the wait, and the parts left.
    row, _ = run_vm(synthetic(2, 5), stub())
    assert (row.merges_before, row.merges_after, row.merge_wait_ended) == (0, 1, "merge seen")
    assert row.parts == {"indexdb/file": 1, "storage/small": 1}


def test_measure_vm_records_a_wait_that_ended_on_the_grace_with_no_merge(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    row, _ = run_vm(synthetic(2, 5), stub(merges=False))
    assert (row.merges_before, row.merges_after) == (0, 0)
    assert row.merge_wait_ended == "grace with none"
    assert row.parts == {"indexdb/file": 1, "storage/small": 3}


def test_measure_vm_times_out_with_the_last_metrics_attached(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    # A size that never settles (it grows on every scrape).
    s = stub(sizes=list(range(1, 1000)))
    with pytest.raises(TimeoutError, match=r"vm_data_size_bytes\{type=\"storage/small\"\} \d+"):
        run_vm(synthetic(2, 5), s)


def test_measure_vm_times_out_when_a_merge_never_ends(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    s = stub(sizes=[300], actives=[1])
    with pytest.raises(TimeoutError, match=r"(?s)the merge did not settle.*vm_active_merges"):
        run_vm(synthetic(2, 5), s)


def test_measure_vm_refuses_an_empty_corpus_before_starting_a_container(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    s = stub()
    runtime = StubRuntime(s)
    with pytest.raises(ValueError, match="no samples"):
        measure_vm(Corpus({}, ()), runtime=runtime)
    assert runtime.started == []


def test_measure_vm_carries_the_last_metrics_when_a_scrape_fails_in_a_wait(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    # The first scrapes work (the flush wait), later ones answer 500.
    s = stub(fail_scrape_after=2)
    with pytest.raises(OSError, match=r"500.*last /metrics:\nvm_rows") as error:
        run_vm(synthetic(2, 5), s)
    assert not isinstance(error.value, TimeoutError)


def test_measure_vm_says_so_when_a_write_fails_before_any_metrics_were_read(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    s = stub(fail_write=True)
    runtime = StubRuntime(s)
    time_ = FakeTime()
    with pytest.raises(OSError, match=r"500.*last /metrics:\n\(none read yet\)"):
        measure_vm(synthetic(2, 5), runtime=runtime, clock=time_.clock, sleep=time_.sleep)
    assert runtime.removed


def test_measure_vm_removes_its_container_when_a_write_is_refused(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    s = stub()
    runtime = StubRuntime(s)
    time_ = FakeTime()
    s.close()  # nothing listens: the first POST is refused
    with pytest.raises(OSError, match="Connection refused"):
        measure_vm(synthetic(2, 5), runtime=runtime, clock=time_.clock, sleep=time_.sleep)
    assert runtime.removed


def test_measure_vm_reports_values_the_export_gives_back_rounded(
    stub: Callable[..., StubVictoriaMetrics],
) -> None:
    s = stub(exported=lambda v: v if math.isnan(v) or v == int(v) else float(f"{v:.1f}"))
    corpus = synthetic(3, 20)  # gauges of quarters: 0.25 and 0.75 come back changed
    row, _ = run_vm(corpus, s)
    back = row.read_back
    assert back is not None
    assert back.compared == 60
    assert back.values_differ > 0
    assert set(back.by_metric) <= {"m00", "m02"}  # the gauges; the counter is integral
    assert sum(back.by_metric.values()) == back.values_differ
    assert back.max_abs_diff == pytest.approx(0.05)
    # One example per metric that differs, not the first five differences.
    assert sorted(e["series"].split(",")[0] for e in back.examples) == [
        f'{{__name__="{name}"' for name in sorted(back.by_metric)
    ]


def corpus_of(*series: CorpusSeries) -> Corpus:
    return Corpus({}, tuple(sorted(series, key=lambda s: s.labels)))


def lines(*objects: object) -> Generator[bytes]:
    return iter(json.dumps(o).encode() + b"\n" for o in objects)


def test_read_back_of_an_exact_export_finds_nothing() -> None:
    a = CorpusSeries(labels("a", job="node"), (1000, 2000), (bits_of(0.1), bits_of(1e300)))
    back = read_back(
        corpus_of(a),
        lines(
            {
                "metric": {"__name__": "a", "job": "node"},
                "values": [0.1, 1e300],
                "timestamps": [1000, 2000],
            }
        ),
    )
    assert back == ReadBack(compared=2)


def test_read_back_compares_bits_not_closeness() -> None:
    near = 0.1 + 2**-56  # the next float64 above 0.1: equal under any tolerance
    a = CorpusSeries(labels("a", job="node"), (1000, 2000), (bits_of(0.1), bits_of(-2.0)))
    back = read_back(
        corpus_of(a),
        lines(
            {"metric": {"__name__": "a", "job": "node"}, "values": [near], "timestamps": [1000]},
            # A series may come in several lines; they are merged.
            {"metric": {"__name__": "a", "job": "node"}, "values": [-3], "timestamps": [2000]},
        ),
        unshift_ms=500,
    )
    assert (back.compared, back.values_differ, back.by_metric) == (2, 2, {"a": 2})
    assert back.values_differ_in_shifted == 0
    assert back.max_abs_diff == 1.0
    assert back.max_rel_diff == pytest.approx(1 / 3)
    # Two differences in one metric: one example, the first.
    (first,) = back.examples
    assert first == {
        "series": '{__name__="a",job="node"}',
        "t": 500,
        "corpus_hex": f"{bits_of(0.1):016x}",
        "vm_hex": f"{bits_of(near):016x}",
        "corpus": "0.1",
        "vm": repr(near),
    }


def test_read_back_counts_missing_extra_and_moved_samples() -> None:
    a = CorpusSeries(labels("a", job="node"), (1000, 2000, 3000), (bits_of(1.0),) * 3)
    b = CorpusSeries(labels("b", job="node"), (1000,), (bits_of(1.0),))  # never exported
    back = read_back(
        corpus_of(a, b),
        lines(
            # 2000 moved to 2001; 3000 is missing.
            {
                "metric": {"__name__": "a", "job": "node"},
                "values": [1, 1],
                "timestamps": [1000, 2001],
            },
            {"metric": {"__name__": "z", "job": "node"}, "values": [5, 6], "timestamps": [1, 2]},
        ),
    )
    assert (back.compared, back.missing, back.extra, back.timestamps_differ) == (1, 3, 3, 1)
    assert back.values_differ == 0


def test_read_back_leaves_what_the_export_cannot_show_unchecked() -> None:
    values = (STALE, bits_of(-0.0), bits_of(math.inf), bits_of(-math.inf), bits_of(1.0))
    a = CorpusSeries(labels("a", job="node"), (1, 2, 3, 4, 5), values)
    exported = {
        "metric": {"__name__": "a", "job": "node"},
        "values": [None, 0, "Infinity", "-Infinity", None],
        "timestamps": [1, 2, 3, 4, 5],
    }
    back = read_back(corpus_of(a), iter([b"\n", json.dumps(exported).encode()]))  # blank skipped
    assert (back.nan_payloads_unchecked, back.negative_zeros_unchecked) == (1, 1)
    # 1.0 came back as NaN: a difference, but one with no size.
    assert (back.compared, back.values_differ, back.by_metric) == (5, 1, {"a": 1})
    assert (back.max_abs_diff, back.max_rel_diff) == (0.0, 0.0)
    assert back.examples[0]["vm"] == "nan"


def test_read_back_sizes_an_infinite_difference_and_one_between_zeros() -> None:
    a = CorpusSeries(labels("a", job="node"), (1, 2), (bits_of(1.0), bits_of(0.0)))
    exported = {"metric": {"__name__": "a", "job": "node"}, "values": ["Infinity", -0.0]}
    back = read_back(corpus_of(a), lines(exported | {"timestamps": [1, 2]}))
    assert back.values_differ == 2  # +0.0 given back as -0.0 differs in its bits
    assert (back.max_abs_diff, back.max_rel_diff) == (math.inf, math.inf)
    back = read_back(corpus_of(a), lines(exported | {"values": [1, -0.0], "timestamps": [1, 2]}))
    assert (back.values_differ, back.max_abs_diff, back.max_rel_diff) == (1, 0.0, 0.0)


def test_read_back_counts_differences_in_the_shifted_wall_clock_series_apart() -> None:
    clock = CorpusSeries(labels("process_start_time_seconds", job="node"), (1,), (bits_of(1.5),))
    other = CorpusSeries(labels("node_load1", job="node"), (1,), (bits_of(1.5),))
    back = read_back(
        corpus_of(clock, other),
        lines(
            {"metric": dict(clock.labels), "values": [1.25], "timestamps": [1]},
            {"metric": dict(other.labels), "values": [1.25], "timestamps": [1]},
        ),
    )
    assert (back.values_differ, back.values_differ_in_shifted) == (2, 1)


def differing(name: str) -> tuple[CorpusSeries, dict[str, Any]]:
    """A series of two 1.5s and an export that gives both back as 1.25."""
    series = CorpusSeries(labels(name, job="node"), (1, 2), (bits_of(1.5),) * 2)
    return series, {"metric": dict(series.labels), "values": [1.25, 1.25], "timestamps": [1, 2]}


def test_read_back_gives_one_example_per_metric_with_unshifted_metrics_first() -> None:
    # The shifted series sorts first, but a shift may have put digits in its
    # values: what the database itself does shows in the others, so they lead.
    pairs = [differing(n) for n in ("go_memstats_last_gc_time_seconds", "node_a", "node_b")]
    back = read_back(corpus_of(*(s for s, _ in pairs)), lines(*(e for _, e in pairs)))
    assert [e["series"].split(",")[0] for e in back.examples] == [
        '{__name__="node_a"',
        '{__name__="node_b"',
        '{__name__="go_memstats_last_gc_time_seconds"',
    ]
    assert all(e["t"] == 1 for e in back.examples)  # each metric's first difference


def test_read_back_examples_stop_at_twenty_metrics_and_drop_the_shifted_ones_first() -> None:
    # Twenty: 16 metrics differed on a node_exporter corpus, and the cap must
    # not hide the ones with the most differences behind the ones that sort
    # first. The 21st metric here is the shifted one, though it sorts first.
    others = [f"node_{i:02}" for i in range(20)]
    pairs = [differing(n) for n in ("go_memstats_last_gc_time_seconds", *others)]
    back = read_back(corpus_of(*(s for s, _ in pairs)), lines(*(e for _, e in pairs)))
    assert [e["series"].split(",")[0] for e in back.examples] == [
        f'{{__name__="{name}"' for name in others
    ]
    assert back.values_differ == 2 * 21  # the cap limits the examples, not the counts


def test_read_back_keeps_the_sample_with_the_largest_relative_difference() -> None:
    a = CorpusSeries(
        labels("a", job="node"), (1, 2, 3), (bits_of(1.5), bits_of(100.0), bits_of(7.0))
    )
    metric = {"__name__": "a", "job": "node"}
    back = read_back(
        corpus_of(a), lines({"metric": metric, "values": [1.25, 99.0, 7], "timestamps": [1, 2, 3]})
    )
    # 0.25 / 1.5 is larger than 1 / 100, though the second is the larger absolute difference.
    assert back.largest is not None
    assert back.largest["t"] == 1
    assert back.largest["corpus"] == "1.5"
    assert back.examples[0] == back.largest  # the first difference, here the same sample
    assert (
        read_back(
            corpus_of(a),
            lines({"metric": metric, "values": [1.5, 100, 7], "timestamps": [1, 2, 3]}),
        ).largest
        is None
    )


def test_read_back_counts_a_timestamp_the_export_repeats() -> None:
    # Two values at one timestamp of one series: the last is compared, and
    # the repeat is counted rather than silently overwritten.
    a = CorpusSeries(labels("a", job="node"), (1000,), (bits_of(1.0),))
    metric = {"__name__": "a", "job": "node"}
    back = read_back(
        corpus_of(a),
        lines(
            {"metric": metric, "values": [2, 1], "timestamps": [1000, 1000]},
            {"metric": metric, "values": [1], "timestamps": [1000]},
        ),
    )
    assert (back.compared, back.duplicate_timestamps, back.extra, back.values_differ) == (
        1,
        2,
        0,
        0,
    )


@pytest.mark.parametrize("raw", ["1.5", True, [1]])
def test_read_back_refuses_a_value_that_is_not_a_number(*, raw: bool | list[int] | str) -> None:
    a = CorpusSeries(labels("a", job="node"), (1,), (bits_of(1.5),))
    with pytest.raises(ValueError, match="not a number"):
        read_back(
            corpus_of(a),
            lines({"metric": {"__name__": "a", "job": "node"}, "values": [raw], "timestamps": [1]}),
        )


# --- compare, render and the CLI: the two measurements are stubbed ---------------------

NAN = 0x7FF8000000000000  # a plain quiet NaN, not Prometheus' stale marker


def written(tmp_path: Path, corpus: Corpus) -> Path:
    path = tmp_path / "c.jsonl.zst"
    write_corpus(path, corpus)
    return path


@pytest.fixture
def stubbed(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    """`compare` with both measurements replaced; `seen` records what each was given."""
    seen: dict[str, list[Any]] = {"gregoreo": [], "vm": []}

    def fake_gregoreo(
        corpus: Corpus, target: int, work: Path, now_ms: int | None = None
    ) -> GregoreoRow:
        seen["gregoreo"].append((target, work, now_ms))
        return GregoreoRow(target, 1000 * target, target * 0.9, 3, corpus.samples(), 2000, 5000)

    def fake_vm(corpus: Corpus, now_ms: int | None = None) -> VmRow:
        seen["vm"].append(now_ms)
        return VmRow(corpus.samples(), corpus.samples() - 2, 3000, 600)

    monkeypatch.setattr(corpus_compare, "measure_gregoreo", fake_gregoreo)
    monkeypatch.setattr(corpus_compare, "measure_vm", fake_vm)
    return seen


def test_compare_gives_both_sides_one_hour_floored_now_and_records_it(
    tmp_path: Path, stubbed: dict[str, list[Any]]
) -> None:
    path = written(tmp_path, synthetic(3, 10))
    result = compare(path, (26, 64), work=tmp_path / "w")
    now_ms = result["now_ms"]
    assert now_ms % 3_600_000 == 0
    assert abs(now_ms - time.time() * 1000) < 3_600_000 + 5_000
    assert [t for t, _, _ in stubbed["gregoreo"]] == [26, 64]
    assert {n for _, _, n in stubbed["gregoreo"]} == {now_ms}
    assert stubbed["vm"] == [
        now_ms
    ]  # VictoriaMetrics runs once: its size does not depend on a target
    assert result["now"] == datetime.fromtimestamp(now_ms / 1000, UTC).isoformat()


def test_compare_gives_each_target_its_own_work_directory(
    tmp_path: Path, stubbed: dict[str, list[Any]]
) -> None:
    compare(written(tmp_path, synthetic(3, 10)), (26, 64), work=tmp_path / "w")
    works = [w for _, w, _ in stubbed["gregoreo"]]
    assert len(set(works)) == 2
    assert all(w.parent == tmp_path / "w" for w in works)


def test_compare_without_a_work_directory_makes_a_temporary_one(
    tmp_path: Path, stubbed: dict[str, list[Any]]
) -> None:
    compare(written(tmp_path, synthetic(3, 10)), (26,))
    ((_, work, _),) = stubbed["gregoreo"]
    assert not work.exists()  # removed again: the caller kept no handle on it


@pytest.mark.usefixtures("stubbed")
def test_compare_describes_the_corpus_and_both_sides(
    tmp_path: Path,
) -> None:
    corpus = synthetic(3, 10)
    result = compare(written(tmp_path, corpus), (26, 64), work=tmp_path / "w")
    assert result["corpus"]["file"] == "c.jsonl.zst"
    assert result["corpus"]["series"] == 3
    assert result["corpus"]["samples"] == 30
    assert result["corpus"]["stale_markers"] == 3
    assert result["corpus"]["nans"] == 0
    assert result["corpus"]["digest"] == corpus_digest(corpus)
    assert result["corpus"]["interval_s"] == 15
    first = result["gregoreo"][0]
    assert first["target"] == 26
    assert first["segments"] == 3
    assert first["block_b_per_sample"] == 2000 / 30
    assert first["col_b_per_sample"] == 5000 / 30
    assert result["victoria_metrics"]["b_per_sample"] == 3000 / 30
    assert result["victoria_metrics"]["b_per_sample_with_index"] == 3600 / 30
    assert result["victoria_metrics"]["rows"] == 28
    json.dumps(result)  # the CLI writes it as JSON


@pytest.mark.usefixtures("stubbed")
def test_compare_counts_nans_apart_from_stale_markers(
    tmp_path: Path,
) -> None:
    base = synthetic(1, 4)
    series = base.series[0]
    bits = (series.bits[0], NAN, series.bits[2], STALE)
    corpus = Corpus(base.meta, (CorpusSeries(series.labels, series.timestamps, bits),))
    result = compare(written(tmp_path, corpus), (26,), work=tmp_path / "w")
    assert (result["corpus"]["nans"], result["corpus"]["stale_markers"]) == (1, 1)


def test_compare_refuses_a_target_below_one_before_measuring(
    tmp_path: Path, stubbed: dict[str, list[Any]]
) -> None:
    with pytest.raises(ValueError, match="at least 1"):
        compare(written(tmp_path, synthetic(3, 10)), (26, 0), work=tmp_path / "w")
    assert stubbed == {"gregoreo": [], "vm": []}


def result_for_render(**corpus_changes: object) -> dict[str, Any]:
    corpus = {
        "file": "node-15s.jsonl.zst",
        "digest": "ab" * 32,
        "series": 1000,
        "samples": 4_080_000,
        "nans": 12,
        "stale_markers": 345,
        "interval_s": 15,
    } | corpus_changes
    rows = [
        {
            "target": t,
            "segment_size": 1,
            "measured_samples_per_series": t * 0.9,
            "segments": 5 if t == 26 else 1,
            "samples": 4_080_000,
            "block_bytes": 1,
            "col_bytes": 2,
            "full_segments": 4 if t == 26 else 0,
            "full_measured_samples_per_series": 25.5 if t == 26 else None,
            "full_samples": 3_000_000 if t == 26 else 0,
            "full_block_bytes": 1 if t == 26 else 0,
            "full_col_bytes": 2 if t == 26 else 0,
            "block_b_per_sample": 1.1 + t / 1e4,
            "col_b_per_sample": 1.5 + t / 1e4,
            "full_block_b_per_sample": 1.05 if t == 26 else None,
            "full_col_b_per_sample": 1.25 if t == 26 else None,
        }
        for t in (26, 4096)
    ]
    vm = {
        "samples_sent": 4_080_000,
        "rows": 4_079_000,
        "storage_bytes": 1,
        "indexdb_bytes": 1,
        "b_per_sample": 0.75,
        "b_per_sample_with_index": 0.8,
        "merges_before": 4,
        "merges_after": 9,
        "merge_wait_ended": "merge seen",
        "parts": {"indexdb/file": 2, "storage/big": 1, "storage/small": 3},
        "read_back": {
            "compared": 4_079_000,
            "values_differ": 3,
            "values_differ_in_shifted": 1,
            "max_abs_diff": 1.1102230246251565e-16,
            "max_rel_diff": 1.1102230246251565e-16,
            "by_metric": {"node_load1": 2, "node_time_seconds": 1},
            "examples": [
                {
                    "series": '{__name__="node_load1"}',
                    "t": 1767225600000,
                    "corpus_hex": "3fb999999999999a",
                    "vm_hex": "3fb9999999999999",
                    "corpus": "0.1",
                    "vm": "0.09999999999999999",
                }
            ],
            "largest": {
                "series": '{__name__="node_load1"}',
                "t": 1767225600000,
                "corpus_hex": "3fb999999999999a",
                "vm_hex": "3fb9999999999999",
                "corpus": "0.1",
                "vm": "0.09999999999999999",
            },
            "missing": 1000,
            "extra": 0,
            "timestamps_differ": 0,
            "duplicate_timestamps": 2,
            "nan_payloads_unchecked": 357,
            "negative_zeros_unchecked": 0,
            "seconds": 12.34,
        },
    }
    return {
        "now_ms": 1_700_000_000_000,
        "now": "2023-11-14T22:13:20+00:00",
        "shifted_end_ms": 1_699_999_940_000,
        "shifted_end": "2023-11-14T22:12:20+00:00",
        "corpus": corpus,
        "gregoreo": rows,
        "victoria_metrics": vm,
    }


def test_render_has_one_row_per_target_and_one_for_victoria_metrics() -> None:
    text = render(result_for_render()).split("## Read back")[0]  # not the examples' table
    table = [line for line in text.splitlines() if line.startswith("|")]
    header, _, *body = table
    for column in (
        "target",
        "full segments: samples/series",
        "full segments: blocks B/sample",
        "full segments: .col B/sample",
        "all segments: samples/series",
        "all segments: blocks B/sample",
        "all segments: .col B/sample",
        "VM storage B/sample",
        "VM with indexdb B/sample",
        "VM rows vs sent",
    ):
        assert column in header
    assert len(body) == 3
    assert body[0].startswith("| 26 ")
    assert body[1].startswith("| 4096 ")
    assert body[2].startswith("| VictoriaMetrics")
    assert "0.750" in body[2]
    assert "0.800" in body[2]
    assert "4079000 of 4080000" in body[2]
    assert "1.103" in body[0]
    assert "1.503" in body[0]
    assert "25.5 (4 of 5 segments) | 1.050 | 1.250" in body[0]  # the full segments first
    assert "none: one segment, cut by the corpus' end" in body[1]  # never a remainder as full


def test_render_states_the_corpus_nan_and_stale_marker_counts() -> None:
    text = render(result_for_render())
    assert "4080000 samples" in text
    assert "1000 series" in text
    assert "12 NaN" in text
    assert "345 stale" in text
    assert "ab" * 32 in text
    assert "2023-11-14T22:13:20+00:00" in text


def test_render_says_the_whole_col_figure_carries_per_segment_overhead() -> None:
    text = render(result_for_render())
    assert "per-segment overhead" in text
    assert "headline" in text
    assert "storage bytes divided by the samples sent" in text
    assert "indexdb" in text
    assert "separately" in text
    assert "few bytes" in text
    assert "`now`" in text
    assert "does not measure" in text


def test_render_of_a_corpus_with_no_vm_rows_difference_says_all_rows_stored() -> None:
    result = result_for_render()
    result["victoria_metrics"]["rows"] = result["victoria_metrics"]["samples_sent"]
    assert "all 4080000" in render(result)


@pytest.mark.usefixtures("stubbed")
def test_the_cli_writes_corpus_md_and_json_in_a_timestamped_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import bench.__main__ as cli
    import bench.corpus_compare as cc

    path = written(tmp_path, synthetic(3, 10))
    monkeypatch.setattr(cc, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(
        sys, "argv", ["bench", "corpus", "compare", str(path), "--target", "26", "--target", "64"]
    )
    cli.main()
    (out,) = (tmp_path / "results").iterdir()
    assert re.fullmatch(r"\d{8}T\d{6}Z", out.name)
    data = json.loads((out / "corpus.json").read_text())
    assert [r["target"] for r in data["gregoreo"]] == [26, 64]
    assert (out / "CORPUS.md").read_text() == render(data)


def test_the_cli_sweeps_the_default_targets_when_none_is_given(
    tmp_path: Path, stubbed: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    import bench.__main__ as cli
    import bench.corpus_compare as cc

    monkeypatch.setattr(cc, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(
        sys, "argv", ["bench", "corpus", "compare", str(written(tmp_path, synthetic(3, 10)))]
    )
    cli.main()
    assert [t for t, _, _ in stubbed["gregoreo"]] == [26, 64, 512, 4096]


def at(monkeypatch: pytest.MonkeyPatch, iso: str) -> None:
    moment = datetime.fromisoformat(iso).timestamp()
    monkeypatch.setattr(time, "time", lambda: moment)


@pytest.mark.parametrize(
    ("iso", "floor"),
    [
        ("2026-12-12T21:00:00+00:00", "2026-12-12T21:00:00+00:00"),  # exactly on the hour
        ("2026-12-12T21:00:00.001+00:00", "2026-12-12T21:00:00+00:00"),
        ("2026-12-12T21:59:59.999+00:00", "2026-12-12T21:00:00+00:00"),  # last ms of the hour
        ("2026-12-12T22:00:00+00:00", "2026-12-12T22:00:00+00:00"),  # next hour begins
        ("2026-12-31T23:59:59.999+00:00", "2026-12-31T23:00:00+00:00"),
    ],
)
def test_the_hour_floor_at_its_boundaries(
    tmp_path: Path,
    stubbed: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    iso: str,
    floor: str,
) -> None:
    at(monkeypatch, iso)
    result = compare(written(tmp_path, synthetic(3, 10)), (26,), work=tmp_path / "w")
    now_ms = int(datetime.fromisoformat(floor).timestamp() * 1000)
    assert result["now"] == floor
    assert [now for _, _, now in stubbed["gregoreo"]] == stubbed["vm"] == [now_ms]


@pytest.mark.usefixtures("stubbed")
def test_compare_records_where_the_window_really_ends_near_a_month_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    at(monkeypatch, "2026-12-01T05:30:00+00:00")  # floor 05:00; a 16 h corpus would cross
    result = compare(written(tmp_path, synthetic(3, 4000)), (26,), work=tmp_path / "w")
    assert result["now"] == "2026-12-01T05:00:00+00:00"
    assert result["shifted_end"] == "2026-11-30T23:59:00+00:00"
    assert "lands at 2026-11-30T23:59:00+00:00" in render(result)


@pytest.mark.usefixtures("stubbed")
def test_compare_ends_a_minute_before_now_away_from_a_month_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    at(monkeypatch, "2026-12-12T21:30:00+00:00")
    result = compare(written(tmp_path, synthetic(3, 10)), (26,), work=tmp_path / "w")
    assert result["shifted_end"] == "2026-12-12T20:59:00+00:00"


def test_render_says_unknown_for_a_missing_scrape_interval() -> None:
    text = render(result_for_render(interval_s=None))
    assert "scrape interval unknown," in text
    assert "None" not in text


GOLDEN = """\
# `.col` against VictoriaMetrics: node-15s.jsonl.zst

Corpus: 1000 series, 4080000 samples, scrape interval 15 s, 12 NaN and 345 stale markers (stale markers are samples too and are in every count). Digest `ABABAB`.

Both sides were fed the same samples, shifted by one constant so the newest lands at 2023-11-14T22:12:20+00:00 (1699999940000 ms). That is a minute before `now` = 2023-11-14T22:13:20+00:00 (1700000000000 ms), or, when the window would cross the start of a UTC month, a minute before that month's start.

| target | full segments: samples/series | full segments: blocks B/sample | full segments: .col B/sample | all segments: samples/series | all segments: blocks B/sample | all segments: .col B/sample | VM storage B/sample | VM with indexdb B/sample | VM rows vs sent |
|---|---|---|---|---|---|---|---|---|---|
| 26 | 25.5 (4 of 5 segments) | 1.050 | 1.250 | 23.4 | 1.103 | 1.503 | | | |
| 4096 | none: one segment, cut by the corpus' end | | | 3686.4 | 1.510 | 1.910 | | | |
| VictoriaMetrics | | | | | | | 0.750 | 0.800 | 4079000 of 4080000 |

## What this measures

- The headline is storage bytes divided by the samples sent, on both sides. It is not divided by the rows VictoriaMetrics reports storing: a row it dropped or merged would otherwise make it look cheaper.
- gregoreo's headline is the full segments: every segment but the last, which is the only one cut by the corpus' end rather than by the segment size, and holds fewer samples per series than the target. The all-segments columns include it. Each figure divides its own bytes by its own samples; every segment together holds every corpus sample, or the run fails.
- VictoriaMetrics' indexdb (the series index) is reported separately in the `with indexdb` column; the headline column leaves it out.
- VictoriaMetrics' merge: `vm_merges_total` 4 before `/internal/force_merge`, 9 after; the wait ended on: merge seen. Parts after it (`vm_parts`): indexdb/file 2, storage/big 1, storage/small 3.
- gregoreo's two figures: `blocks` is the COL_BLOCK records' payloads, the codec's output plus each block's 12-byte head (series id and length); `.col` is the whole file, which adds the head, the streams, the index and every record's header, so it carries per-segment overhead. That overhead is why the target matters: a small target means many small segments and the overhead is paid for each. The `.col` total may also drift by a few bytes with `now`, because absolute timestamps sit in headers and varints.

## Read back from VictoriaMetrics

Every sample was exported again (`/api/v1/export`) and compared with the corpus, values as float64 bits and timestamps exactly: 4079000 compared, 3 values differ (2 in series no anonymization shifts, 1 in the shifted wall-clock series `go_memstats_last_gc_time_seconds`, `node_boot_time_seconds`, `node_time_seconds`, `process_start_time_seconds`), 1000 missing, 0 extra, 0 moved timestamps, 2 timestamps the export repeated; 357 NaN payloads and 0 negative zeros unchecked (the export writes `null` and `0`). The read-back took 12.3 s.

**VictoriaMetrics did not give back every sample bit for bit**, so its figure is lossy storage set against gregoreo's lossless `.col`: different categories, compared here by size only.

Largest difference: 1.11022e-16 absolute, 1.11022e-16 relative. Values that differ, per metric: `node_load1` 2, `node_time_seconds` 1.

| series | corpus t (ms) | corpus bits | VM bits | corpus value | VM value |
|---|---|---|---|---|---|
| `{__name__="node_load1"}` | 1767225600000 | `3fb999999999999a` | `3fb9999999999999` | 0.1 | 0.09999999999999999 |

The largest relative difference: `{__name__="node_load1"}` at 1767225600000 ms, 0.1 (`3fb999999999999a`) given back as 0.09999999999999999 (`3fb9999999999999`).

## What this does not measure

- CPU, memory, latency or query speed, on either side. The replay times are not a benchmark of either system.
- VictoriaMetrics' deduplication or retention: retention is set to 100 years so it cannot drop samples; the `VM rows vs sent` column shows any difference.
- NaN payloads and the sign of -0.0 on VictoriaMetrics' side: its JSON export writes every NaN as `null` and -0.0 as `0`, so the read-back counts them as unchecked, not as kept or lost.
- Why the two codecs differ in size: timestamp bytes and value bytes are not measured apart on either side.
- Anything but this one corpus: another workload may compress differently.
""".replace("ABABAB", "ab" * 32)


def test_render_says_plainly_when_every_sample_came_back_bit_identical() -> None:
    result = result_for_render()
    back = result["victoria_metrics"]["read_back"]
    back.update(values_differ=0, values_differ_in_shifted=0, missing=0, by_metric={}, examples=[])
    text = render(result)
    assert "**Every sample VictoriaMetrics gave back is bit-identical to the corpus**" in text
    assert "lossy" not in text
    assert "Largest difference" not in text


def test_render_does_not_call_differences_only_in_shifted_series_lossy() -> None:
    result = result_for_render()
    back = result["victoria_metrics"]["read_back"]
    back.update(values_differ=4, values_differ_in_shifted=4, missing=0)
    text = render(result)
    assert "**Values differ only in the shifted wall-clock series**" in text
    assert "did not give back every sample" not in text
    assert "(0 in series no anonymization shifts, 4 in the shifted" in text


def test_render_of_a_read_back_from_before_the_split_counts_nothing_as_shifted() -> None:
    result = result_for_render()
    del result["victoria_metrics"]["read_back"]["values_differ_in_shifted"]
    assert "3 values differ (3 in series no anonymization shifts, 0 in" in render(result)


def test_render_of_a_result_from_before_the_merge_evidence_says_it_was_not_recorded() -> None:
    result = result_for_render()
    for key in ("merges_before", "merges_after", "merge_wait_ended", "parts"):
        del result["victoria_metrics"][key]
    del result["victoria_metrics"]["read_back"]["duplicate_timestamps"]
    del result["victoria_metrics"]["read_back"]["largest"]
    text = render(result)
    assert "The largest relative difference" not in text
    assert "VictoriaMetrics' merge: not recorded" in text
    assert "0 timestamps the export repeated" in text


def test_render_says_when_victoria_metrics_reported_no_parts() -> None:
    result = result_for_render()
    result["victoria_metrics"]["parts"] = {}
    assert "Parts after it (`vm_parts`): none reported." in render(result)


def test_render_of_a_result_without_a_read_back_says_so() -> None:
    result = result_for_render()
    result["victoria_metrics"]["read_back"] = None
    assert "## Read back from VictoriaMetrics\n\nNot read back.\n" in render(result)


def test_render_matches_the_golden_report() -> None:
    assert render(result_for_render()) == GOLDEN


def test_write_report_gives_a_second_run_in_the_same_second_its_own_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    at(monkeypatch, "2026-12-12T21:30:00+00:00")
    first = write_report(result_for_render(), tmp_path)
    second = write_report(result_for_render(), tmp_path)
    third = write_report(result_for_render(), tmp_path)
    assert [d.name for d in (first, second, third)] == [
        "20261212T213000Z",
        "20261212T213000Z-2",
        "20261212T213000Z-3",
    ]
    assert all(
        (d / "CORPUS.md").exists() and (d / "corpus.json").exists() for d in (first, second, third)
    )


def test_load_refuses_bad_inputs_with_the_exception_types_the_cli_catches(tmp_path: Path) -> None:
    from bench.corpus import CorpusError

    good = written(tmp_path, synthetic(3, 10))
    with pytest.raises(CompareError, match="at least 1"):
        load(good, (0,))
    with pytest.raises(OSError, match="No such file or directory"):
        load(tmp_path / "nope.jsonl.zst", (26,))
    garbage = tmp_path / "garbage.jsonl.zst"
    garbage.write_bytes(b"this is not zstd")
    with pytest.raises(CorpusError, match="not a zstd frame"):
        load(garbage, (26,))
    long = Corpus({}, (CorpusSeries(labels("m"), (0, 40 * 86_400_000), (0, 0)),))
    with pytest.raises(CompareError, match="one month"):
        load(written(tmp_path, long), (26,))


def run_cli(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *argv: object
) -> tuple[str | int | None, str]:
    import bench.__main__ as cli

    monkeypatch.setattr(sys, "argv", ["bench", "corpus", "compare", *map(str, argv)])
    with pytest.raises(SystemExit) as exit_:
        cli.main()
    return exit_.value.code, capsys.readouterr().err


def test_the_cli_refuses_a_target_below_one_in_one_line(
    tmp_path: Path,
    stubbed: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = written(tmp_path, synthetic(3, 10))
    code, err = run_cli(monkeypatch, capsys, path, "--target", 0)
    assert code == 2
    assert "at least 1" in err
    assert "Traceback" not in err
    assert stubbed == {"gregoreo": [], "vm": []}


@pytest.mark.usefixtures("stubbed")
def test_the_cli_refuses_a_missing_file_in_one_line(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, err = run_cli(monkeypatch, capsys, tmp_path / "nope.jsonl.zst")
    assert code == 2
    assert "nope.jsonl.zst" in err
    assert "No such file" in err
    assert "Traceback" not in err


@pytest.mark.usefixtures("stubbed")
def test_the_cli_refuses_a_garbage_file_in_one_line(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    garbage = tmp_path / "garbage.jsonl.zst"
    garbage.write_bytes(b"this is not zstd")
    code, err = run_cli(monkeypatch, capsys, garbage)
    assert code == 2
    assert "not a zstd frame" in err
    assert "Traceback" not in err


def test_the_cli_does_not_report_a_value_error_from_a_replay_as_a_usage_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import bench.__main__ as cli

    def broken(*_args: object, **_kwargs: object) -> NoReturn:
        raise ValueError("deep inside the replay")

    monkeypatch.setattr(corpus_compare, "measure_gregoreo", broken)
    path = written(tmp_path, synthetic(3, 10))
    monkeypatch.setattr(sys, "argv", ["bench", "corpus", "compare", str(path)])
    with pytest.raises(ValueError, match="deep inside"):
        cli.main()
