"""The corpus replay into gregoreo: the shift, the requests, and the `.col` measurement.

No container: gregoreo runs in this process on a DiskMedium in the test's
directory, and the requests are decoded back with the recorder's protobuf
classes (bench/corpus_collect.py), not with gregoreo's decoder, so the
replay's encoding is checked by other hands than the ones that read it in
production.
"""

from datetime import UTC, datetime
from itertools import pairwise

import cramjam
import pytest

import bench.corpus_compare as corpus_compare
from bench.corpus import Corpus, CorpusSeries, bits_of
from bench.corpus_collect import _WRITE_REQUEST
from bench.corpus_compare import (
    GregoreoRow,
    measure_gregoreo,
    requests,
    segment_size_for,
    shift,
)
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
