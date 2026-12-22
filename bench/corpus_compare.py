"""Replays a corpus (bench/corpus.py) into gregoreo and measures the `.col` files it makes.

The question (docs/adr/0041-codec-corpus.md): how
many bytes a sample gregoreo's `.col` codec (ADR 0040) needs on real
samples, compared with VictoriaMetrics on exactly the same samples. This
module is gregoreo's half: the corpus goes in through the production ingest
path, and the `.col` files are built by the production builder.

The replay, per swept target of samples per series per segment:

1. `shift` moves the whole corpus by one constant, so it ends a minute
   before now (gregoreo's TTL and VictoriaMetrics' retention would drop
   samples as old as the collection).
2. `requests` turns it into remote write 1.0 bodies, one scrape (one
   timestamp) per body, in time order.
3. `measure_gregoreo` serves a fresh gregoreo in this process on a
   `DiskMedium` in a work directory, with `segment_size_for(target)` and no
   checks, POSTs every body to `/api/v1/write`, and shuts it down. Then it
   builds a `.col` with `compacted.build_from_path` for every segment on
   disk, the last (active) one included, and sums what they hold.

Why in-process and not `python -m gregoreo serve` in a subprocess: the store,
the HTTP server and the builder are the same code either way,
and in-process needs no port wait, no config directory and no process to
reap. What the process adds (signals, the exit codes, the compactor's child)
has its own end-to-end test and is not what is measured. The Compactor is
off (`compactor=None`): the hot-tail rule keeps the newest closed segment a
`.seg`, and the question here is the codec, so every segment is built here,
once, after the run, by the same function the Compactor's child calls.

Why gregoreo must hold every corpus sample (the run fails otherwise): the
denominator (ADR 0041) is the corpus' sample count on both sides. A sample
dropped on the way in (by the TTL, the future margin, strict order, a lost
request) would make the bytes per sample look better than they are, so the
`.col` indexes' sample count must equal the corpus' or the measurement is
refused rather than reported.

bench/ never imports tests/ (bench/remote_write_client.py gives the reason:
a test helper changed for a test would silently change what the benchmark
does). The serving pattern here is therefore a copy of
tests/containers/conftest.py's `Gregoreo`, cut down to what a replay needs.
"""

import json
import math
import re
import shutil
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from heapq import merge
from itertools import repeat
from pathlib import Path
from typing import Any, NoReturn, Protocol

from bench.corpus import Corpus, bits_of, corpus_digest, read_corpus, value_of
from bench.corpus_anonymize import WALL_CLOCK_SECONDS
from bench.corpus_collect import PodmanOrDockerRuntime, series_key
from bench.images import VICTORIA_METRICS_IMAGE
from bench.remote_write_client import HEADERS, encode_write_request
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, decode_segment_header
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, parse_records
from gregoreo.ingest import open_tenant_store
from gregoreo.ingest.adapters.remote_write.http_ingest import WRITE_PATH, IngestServer, serve
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.delivery import Refusing

_MINUTE_MS = 60_000
_DAY_MS = 86_400_000

# What one sample costs in a `.seg`: the WAL's sample entry is fixed width,
# a tag byte and SERIES_ID|TIMESTAMP|VALUE (event_log's `_SAMPLE`, "<QQd"),
# 25 bytes whatever the labels or the value. See `segment_size_for`.
_SEG_BYTES_PER_SAMPLE = 25


def _month_start(ms: int) -> int:
    """The first millisecond of the UTC month that `ms` falls in."""
    day = datetime.fromtimestamp(ms / 1000, UTC)
    return int(day.replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)


def shift(corpus: Corpus, now_ms: int) -> Corpus:
    """The corpus with every timestamp moved by one constant, to end 1 minute before `now_ms`.

    Why a shift at all: replayed as recorded, the samples are as old as the
    collection, and gregoreo's TTL (`clock() - ttl`) would drop them, as would
    VictoriaMetrics' retention. Why one constant: every delta, and so every
    delta-of-delta, stays exactly what Prometheus sent, and the values are
    not touched (the bits are the same objects). Options were re-stamping
    each scrape at replay time (the deltas would become the replay's jitter,
    a different input) or a constant (this).

    Why 1 minute before now and not now: a sample stamped at `now` is fine,
    but the replay's own clock keeps moving, and a margin keeps the newest
    sample clear of gregoreo's future margin on any clock.

    The month rule: VictoriaMetrics partitions by UTC month, and a window
    across a boundary would be stored as two partitions, whose parts merge
    separately; that is a different number from the one a single partition
    gives. So a window that would cross a month's start moves back to end 1
    minute before that month's start instead. A corpus longer than that
    leaves room for (a month and more) cannot be put in one month, and is
    refused rather than measured across a boundary.
    """
    if not corpus.samples():
        raise ValueError("a corpus with no samples has nothing to shift")
    first = min(s.timestamps[0] for s in corpus.series)
    last = max(s.timestamps[-1] for s in corpus.series)
    end = now_ms - _MINUTE_MS
    if _month_start(end - (last - first)) != _month_start(end):
        end = _month_start(end) - _MINUTE_MS
        if _month_start(end - (last - first)) != _month_start(end):
            raise ValueError(f"a corpus {last - first} ms long does not fit in one month")
    delta = end - last
    return replace(
        corpus,
        series=tuple(
            replace(s, timestamps=tuple(t + delta for t in s.timestamps)) for s in corpus.series
        ),
    )


def requests(corpus: Corpus, max_samples: int = 2000) -> Iterator[bytes]:
    """Snappy remote write 1.0 bodies of every corpus sample, once, in time order.

    One body per timestamp (a scrape), in the corpus' series order, split
    into bodies of at most `max_samples` if a scrape is larger (2000 is
    Prometheus' default `max_samples_per_send`). A series absent from a
    scrape is absent from its body: nothing is invented or filled in.

    Why one scrape per body, not bodies packed to `max_samples` across
    scrapes as Prometheus' queue does: gregoreo rolls a segment between
    batches, so a segment overshoots its size by up to one batch. At the
    smallest swept target (26 samples a series), a packed body of 2000
    samples is a sizeable part of a segment and would push the measured
    samples per series away from the target; a scrape is the smallest unit
    that keeps every series' samples in time order. What a request holds
    does not change what a `.col` holds: the builder groups samples by
    series, whatever batches they came in.

    Values go through `value_of` to a float and protobuf's double; the stale
    marker's NaN payload survives that (tests/test_corpus_compare.py decodes
    the bodies with the official protobuf package and compares the doubles'
    bits).
    """
    if max_samples < 1:
        raise ValueError(f"max_samples must be at least 1, not {max_samples}")
    # A k-way merge of the series by timestamp: each series is already in
    # time order, and the series index is the tie-break, so a scrape's
    # samples come in the corpus' series order. Not strict: `repeat` never
    # ends; the corpus' reader already holds `t` and `v` to equal lengths.
    samples = merge(
        *(zip(s.timestamps, repeat(i), s.bits, strict=False) for i, s in enumerate(corpus.series))
    )
    scrape: list[tuple[int, int, int]] = []

    def bodies(scrape: list[tuple[int, int, int]]) -> Iterator[bytes]:
        for at in range(0, len(scrape), max_samples):
            yield encode_write_request(
                [
                    TimeSeries(corpus.series[i].labels, ((t, value_of(b)),), 0)
                    for t, i, b in scrape[at : at + max_samples]
                ]
            )

    for sample in samples:
        if scrape and sample[0] != scrape[0][0]:
            yield from bodies(scrape)
            scrape = []
        scrape.append(sample)
    yield from bodies(scrape)


def segment_size_for(corpus: Corpus, samples_per_series: int) -> int:
    """The segment size that gives each series about `samples_per_series` samples a segment.

    target x the corpus' series x 25 bytes, the fixed size of a sample entry
    in a `.seg`. **Approximate**, and the report shows the measured average
    beside the target, never the target as if it were measured:
    - a segment's size counts its events' bytes, and those include each
      series' definition the first time it is seen, and each record's
      header; both make a segment hold slightly fewer samples than the
      target;
    - gregoreo rolls between batches, so a segment overshoots by up to one
      request (one scrape, see `requests`);
    - series that start late or go stale have fewer samples than the
      others, and the average is over the series a segment actually holds.

    Options were calibrating from one replay at the default size (measure
    the `.seg` bytes per sample, then size): one more replay per corpus, to
    correct an estimate that the report replaces with a measurement anyway.
    The sample entry is fixed width (no compression in a `.seg`), so the
    constant is the WAL format's own number, not a guess; it goes stale
    only if that format changes. A constant (this).
    """
    if samples_per_series < 1:
        raise ValueError(f"samples_per_series must be at least 1, not {samples_per_series}")
    return samples_per_series * len(corpus.series) * _SEG_BYTES_PER_SAMPLE


@dataclass(frozen=True)
class SegmentTotals:
    """What one segment's `.col` holds: samples, (series) that have any, and bytes."""

    samples: int
    series: int
    block_bytes: int
    col_bytes: int


@dataclass
class GregoreoRow:
    """One swept target's result, over every segment and over the full segments only.

    Every segment: `segments` `.col` files built (every segment on disk),
    `samples` their indexes count, which equal the corpus' (the run fails
    otherwise), `measured_samples_per_series` = `samples` over the (segment,
    series) pairs that hold any, `block_bytes` the COL_BLOCK records'
    payloads (the codec's output plus each block's 12-byte SERIES_ID|LENGTH
    head: the head is paid per block, so it belongs with the blocks' cost),
    `col_bytes` the files' sizes (blocks plus the file's head, streams,
    index and every record's header).

    The full segments (`full_*`): every segment but the last, when there is
    more than one. The last is the only segment cut by the corpus' end
    rather than by the segment size: a corpus of 4,200 samples a series at a
    target of 4,096 leaves a last segment of about a hundred a series, and
    its small blocks would pull the average toward a block length the target
    never asked for. Options were cutting the corpus to a multiple of each
    target (four corpora out of one, and the cut lands mid-scrape), dropping
    the last segment's samples from the run (then gregoreo would not hold
    every corpus sample, the check that keeps the denominator honest) or
    measuring both and heading with the full segments (this): the all-
    segments figure stays beside it, and each figure divides its own bytes
    by its own samples. The last segment is left out even when it happens to
    be as full as the others: nothing tells the cases apart cheaply, and one
    segment fewer only costs precision. With a single segment there is no
    full one, `full_segments` is 0 and the `full_*` figures are None: a
    remainder is never presented as a full segment.
    """

    target: int
    segment_size: int
    measured_samples_per_series: float
    segments: int
    samples: int
    block_bytes: int
    col_bytes: int
    full_segments: int = 0
    full_measured_samples_per_series: float | None = None
    full_samples: int = 0
    full_block_bytes: int = 0
    full_col_bytes: int = 0

    @property
    def block_b_per_sample(self) -> float:
        return self.block_bytes / self.samples

    @property
    def col_b_per_sample(self) -> float:
        return self.col_bytes / self.samples

    @property
    def full_block_b_per_sample(self) -> float | None:
        return self.full_block_bytes / self.full_samples if self.full_samples else None

    @property
    def full_col_b_per_sample(self) -> float | None:
        return self.full_col_bytes / self.full_samples if self.full_samples else None


def gregoreo_row(target: int, segment_size: int, per_segment: list[SegmentTotals]) -> GregoreoRow:
    """Sum `per_segment` (in log order) over every segment and over the full ones."""

    def summed(totals: list[SegmentTotals]) -> tuple[float | None, int, int, int]:
        samples = sum(s.samples for s in totals)
        pairs = sum(s.series for s in totals)
        per_series = samples / pairs if pairs else None
        return (
            per_series,
            samples,
            sum(s.block_bytes for s in totals),
            sum(s.col_bytes for s in totals),
        )

    full = per_segment[:-1]
    per_series, samples, blocks, col = summed(per_segment)
    full_per_series, full_samples, full_blocks, full_col = summed(full)
    return GregoreoRow(
        target=target,
        segment_size=segment_size,
        measured_samples_per_series=per_series or 0.0,
        segments=len(per_segment),
        samples=samples,
        block_bytes=blocks,
        col_bytes=col,
        full_segments=len(full),
        full_measured_samples_per_series=full_per_series,
        full_samples=full_samples,
        full_block_bytes=full_blocks,
        full_col_bytes=full_col,
    )


def _replay(corpus: Corpus, segment_size: int, data: Path) -> None:
    """Serve a fresh gregoreo on `data`, POST every request to it, and shut it down."""
    # The TTL is the corpus' span twice over plus a day: nothing in the
    # shifted window may be dropped as expired (a dropped sample fails the
    # run), and retention must delete no segment while the replay runs.
    # Options were the default 15 days (a 17 h corpus fits, but a longer one
    # would silently lose its oldest samples to retention) or a TTL derived
    # from the corpus (this). No checks: the write path's checks are not
    # what is measured, and a check's events would add to the segments.
    first = min(s.timestamps[0] for s in corpus.series)
    last = max(s.timestamps[-1] for s in corpus.series)
    config = Config(Retention(ttl_ms=2 * (last - first) + _DAY_MS), segment_size, ())
    failed = threading.Event()
    started = threading.Event()
    servers: list[IngestServer] = []

    def ready(server: IngestServer) -> None:
        servers.append(server)
        started.set()

    def fail_stop() -> NoReturn:
        failed.set()
        raise SystemExit(70)  # ends serve's thread, not the benchmark

    with DiskMedium(data, base_of) as medium:
        store = open_tenant_store(medium, config, Refusing())
        # serve owns the store from here and closes it when it returns.
        thread = threading.Thread(
            target=serve,
            args=(store,),
            kwargs={"port": 0, "ready": ready, "fail_stop": fail_stop, "compactor": None},
            daemon=True,
        )
        thread.start()
        if not started.wait(10):
            raise AssertionError("gregoreo did not start")
        server = servers[0]
        url = f"http://127.0.0.1:{server.server_address[1]}{WRITE_PATH}"
        try:
            for body in requests(corpus):
                request = urllib.request.Request(url, data=body, headers=HEADERS, method="POST")
                # A refusal (4xx) or an outage (5xx) raises HTTPError: a
                # sample gregoreo did not take is a finding, not something
                # to retry around.
                with urllib.request.urlopen(request, timeout=60) as answer:
                    if answer.status != 204:
                        raise AssertionError(f"gregoreo answered {answer.status}")
        finally:
            server.stop()
            thread.join(60)
        if thread.is_alive():
            raise AssertionError("serve did not return")
        if failed.is_set():
            raise AssertionError("gregoreo failed (fail-stop)")


def _measure(target: int, segment_size: int, wal: Path) -> GregoreoRow:
    """Build a `.col` for every segment in `wal/` and total what each holds."""
    per_segment = []
    for path in sorted(wal.glob("*.seg")):
        start = base_of(f"wal/{path.name}")
        # The log's id is in the segment's header, its first record; the
        # first record alone is read the strict way the builder reads.
        _, rtype, payload = parse_records(path.read_bytes(), start)[0]
        log_id = decode_segment_header(rtype, payload).log_id
        built = compacted.build_from_path(str(path), log_id, start)
        offsets, at = [], 0
        for _, payload in built.records:
            offsets.append(at)
            at += HEADER_SIZE + len(payload)
        index = compacted.read_index(
            (o, t, p) for o, (t, p) in zip(offsets, built.records, strict=True)
        )
        per_segment.append(
            SegmentTotals(
                samples=sum(b.count for b in index.blocks),
                # A series with more than MAX_BLOCK_SAMPLES in a segment has
                # more than one block: count series, not blocks.
                series=len({b.series_id for b in index.blocks}),
                block_bytes=sum(len(p) for t, p in built.records if t == RecordType.COL_BLOCK),
                # A `.col` is its records back to back from offset 0 (base_of
                # gives it 0), so its file size is the records' sizes, headers
                # included.
                col_bytes=at,
            )
        )
    return gregoreo_row(target, segment_size, per_segment)


def measure_gregoreo(
    corpus: Corpus, samples_per_series: int, work: Path, now_ms: int | None = None
) -> GregoreoRow:
    """Replay `corpus` (shifted to now) into a fresh gregoreo in `work/` and measure its `.col`s.

    `now_ms` is the shift's `now` (`compare` passes the same one to both
    sides; default: the wall clock floored to the hour). `work` must be
    empty or absent; it keeps the data directory, so a
    surprising number can be looked at afterwards. AssertionError if the
    `.col` indexes do not hold exactly the corpus' samples.
    """
    segment_size = segment_size_for(corpus, samples_per_series)
    data = work / "data"
    data.mkdir(parents=True)
    now_ms = _wall_clock_hour_ms() if now_ms is None else now_ms
    _replay(shift(corpus, now_ms), segment_size, data)
    row = _measure(samples_per_series, segment_size, data / "wal")
    if row.samples != corpus.samples():
        # Not `assert`: python -O would strip it, and a wrong denominator is
        # the one mistake this measurement must never make silently.
        raise AssertionError(
            f"gregoreo's .col files hold {row.samples} samples, the corpus {corpus.samples()}"
        )
    return row


# --- VictoriaMetrics' half --------------------------------------------------------------
#
# The same shifted corpus, the same bodies, POSTed to a pinned single node in a
# container; then its own storage size is read from its /metrics. The two
# questions this half must answer honestly are "have all the samples been
# written to disk and merged as far as VictoriaMetrics merges them" (the waits
# below) and "which bytes count" (`parse_vm_metrics`).

_VM_PORT = 8428

# Why 100 years: VictoriaMetrics' default retention is 1 month, and it drops
# samples older than that. The shift ends the corpus a minute before the
# hour (`_wall_clock_hour_ms`), so a corpus lies hours in the past. But
# when the corpus would cross a month's start, `shift` moves it back to end
# before that month began, which can be almost a month ago: at the edge of
# the default, where retention would drop samples and quietly change the
# denominator. Retention is not what is measured, so it is made not to apply.
_VM_FLAGS = "-retentionPeriod=100y"

# Prometheus text exposition: `name{labels} value`; `type` is the only label
# read. A value may be an integer or a float in exponent form; `float` reads both.
_VM_LINE = re.compile(
    r"^(vm_rows|vm_data_size_bytes|vm_active_merges|vm_merges_total|vm_pending_rows|vm_parts)"
    r'\{[^}]*type="([^"]*)"[^}]*\}\s+(\S+)\s*$'
)


def _vm_samples(text: str) -> Iterator[tuple[str, str, int]]:
    """(family, type, value) of every line of the families above."""
    for line in text.splitlines():
        match = _VM_LINE.match(line)
        if match is not None:
            family, kind, value = match.groups()
            # The metrics are integer counts that the exposition may print in
            # exponent form once large: read as a float, rounded.
            yield family, kind, round(float(value))


def parse_vm_metrics(text: str) -> tuple[int, int, int]:
    """(rows, storage bytes, indexdb bytes) from VictoriaMetrics' `/metrics` text.

    - rows: `vm_rows` of every type but `indexdb/*`, the sizing guide's
      `sum(vm_rows{type!~"indexdb.*"})`: index rows are series records, not
      samples.
    - storage bytes: `vm_data_size_bytes` of every `storage/*` type
      (inmemory, small, big, metaindex: the samples, wherever they are).
    - indexdb bytes: `vm_data_size_bytes` of `indexdb/*`, apart: the index
      (series names and labels) is a cost gregoreo pays inside its `.col`
      files and WAL definitions, so the report shows both and the reader
      chooses (`VmRow.b_per_sample` / `b_per_sample_with_index`). The sizing
      guide sums everything; that figure is the sum of the two.
    """
    rows = storage = index = 0
    for family, kind, number in _vm_samples(text):
        if family == "vm_rows":
            if not kind.startswith("indexdb"):
                rows += number
        elif family == "vm_data_size_bytes":
            if kind.startswith("indexdb"):
                index += number
            elif kind.startswith("storage"):
                storage += number
    return rows, storage, index


def parse_vm_activity(text: str) -> tuple[int, int, int]:
    """(merges running, merges finished so far, rows pending) from `/metrics`.

    Names checked against v1.158.0's own /metrics (a started container):
    `vm_active_merges{type=storage/inmemory|small|big, indexdb/inmemory|file}`,
    `vm_merges_total{...same types}` (a counter) and
    `vm_pending_rows{type=storage|indexdb}`. Each is summed over every type:
    a merge of the index is as much a size still moving as one of samples.
    """
    active = total = pending = 0
    for family, _, number in _vm_samples(text):
        if family == "vm_active_merges":
            active += number
        elif family == "vm_merges_total":
            total += number
        elif family == "vm_pending_rows":
            pending += number
    return active, total, pending


def parse_vm_parts(text: str) -> dict[str, int]:
    """`vm_parts` per type (storage/inmemory, small, big; indexdb/...) from `/metrics`.

    Kept per type, not summed: after a merge the question is where the
    samples ended up (one big part per partition, or still many small ones),
    and a sum hides that.
    """
    parts: dict[str, int] = {}
    for family, kind, number in _vm_samples(text):
        if family == "vm_parts":
            parts[kind] = parts.get(kind, 0) + number
    return dict(sorted(parts.items()))


@dataclass
class VmRow:
    """VictoriaMetrics' result on one corpus.

    `samples_sent`: the corpus' samples, what both sides divide by (never
    zero: `measure_vm` refuses an empty corpus). `rows`: what VictoriaMetrics
    reports storing (`vm_rows`); fewer than sent means it dropped or merged
    some (duplicates, ...), and the report shows both and hides neither.
    `storage_bytes`: the sample parts' bytes after the merge; `indexdb_bytes`:
    the series index's. `read_back`: every sample exported again and compared
    with the corpus, bit for bit (`ReadBack`).

    The evidence that the size is a merged one (`measure_vm`, step 4):
    `merges_before` and `merges_after` are `vm_merges_total` just before
    `/internal/force_merge` and at the size's last poll; `merge_wait_ended`
    says which condition let the wait end, "merge seen" (the counter rose)
    or "grace with none" (it did not, and none ran); `parts` is `vm_parts`
    per type at that last poll. Recorded because "the size was read after
    the merge" is otherwise a claim about code, not about the run.
    """

    samples_sent: int
    rows: int
    storage_bytes: int
    indexdb_bytes: int
    read_back: ReadBack | None = None
    merges_before: int = 0
    merges_after: int = 0
    merge_wait_ended: str = ""
    parts: dict[str, int] = field(default_factory=dict)

    @property
    def b_per_sample(self) -> float:
        """The headline: storage bytes per sample sent, not per row stored."""
        return self.storage_bytes / self.samples_sent

    @property
    def b_per_sample_with_index(self) -> float:
        return (self.storage_bytes + self.indexdb_bytes) / self.samples_sent


def _wait_settled(
    read: Callable[[], tuple[float | None, str]],
    what: str,
    quiet_s: float,
    timeout_s: float,
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> str:
    """Poll `read` (a value, and the /metrics text it came from) until it is quiet for `quiet_s`.

    `read` returns None while the thing waited for has not even begun or is
    still running (a merge is active); None never counts as quiet and
    restarts the quiet period. Only a number that has stayed the same for
    `quiet_s` ends the wait.

    Why a quiet period and not a fixed sleep: VictoriaMetrics has no "done"
    signal for a flush or a merge, only numbers that move and then stop. A
    fixed sleep is either too short (a number read mid-merge) or a waste.
    Why a timeout: a merge that never settles must fail the run with what it
    looked like, not hang a nightly. The last text is attached to the error:
    "it did not settle" is not diagnosable without the numbers.

    Returns the text of the last poll, the settled state.
    """
    start = changed_at = clock()
    last = None
    while True:
        value, text = read()
        now = clock()
        if value is None or value != last:
            last, changed_at = value, now
        if value is not None and now - changed_at >= quiet_s:
            return text
        if now - start >= timeout_s:
            raise TimeoutError(f"{what} did not settle in {timeout_s} s; last /metrics:\n{text}")
        sleep(0.5)


# How long after force_merge to wait for a merge to show itself (its
# `vm_merges_total` rising) before concluding there was nothing to merge.
# `/internal/force_merge` returns at once and merges in a background
# goroutine, so the counter rises within a poll or two when there is work;
# 10 s is generous for that and short against a nightly's minutes.
_MERGE_START_GRACE_S = 10


# --- Reading VictoriaMetrics' samples back --------------------------------------------
#
# gregoreo's `.col` is lossless by construction: its builder decodes what it
# wrote and refuses a block that does not give back every bit (ADR 0040).
# VictoriaMetrics stores a float as a decimal mantissa and exponent, so
# whether it gives back every bit is a question with an answer, and the size
# comparison means something different if it does not (lossless against lossy
# storage). So every sample is exported again and compared.
#
# Options for reading back:
# - `/api/v1/export` (JSON lines, this). Values are written by quicktemplate's
#   `{%f= v %}` (app/vmselect/prometheus/export.qtpl at v1.158.0): an integral
#   value as an integer, anything else as strconv.AppendFloat(f, 'f', -1, 64),
#   the shortest decimal that parses back to the same float64. So every finite
#   value round-trips, with two exceptions: -0.0 is integral and comes out as
#   `0` (its sign is lost by the export, not necessarily by the storage), and
#   every NaN comes out as `null` (its payload, which tells a stale marker from
#   a plain NaN, is lost). Both are counted apart below, never as a match or a
#   difference of the storage. The committed corpora hold neither.
# - `/api/v1/export/native`: bit-exact, but VictoriaMetrics' own block format,
#   which "may change between releases" (its docs): a second decoder to write
#   and keep in step, for the two cases above.
# - `/api/v1/query_range` or `/api/v1/export?format=promapi`: values as
#   strings, but query_range resamples to a step, which is not a read-back.
#
# Why bitwise and not with a tolerance: the question is "lossless or not", and
# any tolerance answers a different one ("close enough for what?"). The
# largest absolute and relative differences are reported so a reader can
# judge the size of a loss, if there is one.

# Examples: one per metric whose values differ, those of the series no
# anonymization shifted first, the shifted ones last, at most this many.
# Options were the first N differences (what came first: on these corpora all
# five landed in one shifted metric, which shows the shift, not the database),
# every metric with no cap (one row per metric whatever the workload), or one
# each up to a cap (this): the report shows what kinds of values change, led
# by the evidence that is the database's alone. 20 holds every metric that
# differed on a node_exporter corpus (16); a cap of 10 hid the two with the
# most differences, which sort late.
_EXAMPLES = 20


@dataclass
class ReadBack:
    """Every sample exported from VictoriaMetrics, compared with the corpus.

    `compared`: samples present on both sides at the same series and
    timestamp. `values_differ`: of those, values whose float64 bits differ;
    `values_differ_in_shifted`: the part of them in the series whose values
    an anonymization shifts (`WALL_CLOCK_SECONDS`), kept apart because a
    shift can add digits a raw capture never had (the committed corpora
    were shifted in binary float), so a difference there may be the
    corpus' doing and not the database's. `by_metric` counts the
    differences per `__name__`; `examples` shows the first difference of
    each metric, unshifted metrics first (`_EXAMPLES`), each with the
    series, the corpus' timestamp, both bit patterns in hex and both
    values. `max_abs_diff`, `max_rel_diff`: over the differing values
    (relative to the larger magnitude); `largest` is the sample with that
    largest relative difference, in the examples' shape (None if no value
    differs by a measurable amount), so the bound comes with its evidence.
    `missing`: corpus samples with no exported sample at their series and
    timestamp; `extra`: exported samples with no corpus sample there. A
    timestamp that moved shows as one missing and one extra;
    `timestamps_differ` is the smaller of the two counts per series, summed,
    the number of such pairs at most. `duplicate_timestamps`: exported
    samples at a timestamp the export already gave for that series (the
    last one is compared; a store that keeps one sample per timestamp should
    report none). `nan_payloads_unchecked`: NaNs on both sides, equal as NaN
    but their payloads unknown (the export writes `null`);
    `negative_zeros_unchecked`: corpus -0.0 exported as 0 (the export drops
    the sign). `seconds`: how long the export and the comparison took.
    """

    compared: int = 0
    values_differ: int = 0
    values_differ_in_shifted: int = 0
    max_abs_diff: float = 0.0
    max_rel_diff: float = 0.0
    largest: dict[str, Any] | None = None
    by_metric: dict[str, int] = field(default_factory=dict)
    examples: list[dict[str, Any]] = field(default_factory=list)
    missing: int = 0
    extra: int = 0
    timestamps_differ: int = 0
    duplicate_timestamps: int = 0
    nan_payloads_unchecked: int = 0
    negative_zeros_unchecked: int = 0
    seconds: float = 0.0


def _exported_value(raw: object) -> float:
    """A value as the JSON export writes it: a number, null (NaN) or "Infinity"."""
    if raw is None:
        return math.nan
    if raw == "Infinity":
        return math.inf
    if raw == "-Infinity":
        return -math.inf
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"an exported value that is not a number: {raw!r}")
    # An int is exact as a float here: the export writes an integer only for
    # a float64 that equals it.
    return float(raw)


def read_back(shifted: Corpus, lines: Iterator[bytes], unshift_ms: int = 0) -> ReadBack:
    """Compare the export's JSON lines with the corpus they should hold.

    `shifted` is the corpus as replayed; `unshift_ms` (the replay's shift)
    is subtracted from every timestamp in examples, so they read as the
    corpus file's own times. Series are matched by their full label set,
    samples by exact timestamp. A series may come in several lines; they are
    merged.
    """
    result = ReadBack()
    exported: dict[tuple[tuple[str, str], ...], dict[int, float]] = {}
    for line in lines:
        if not line.strip():
            continue
        obj = json.loads(line)
        key = tuple(sorted(obj["metric"].items()))
        samples = exported.setdefault(key, {})
        for t, raw in zip(obj["timestamps"], obj["values"], strict=True):
            # Counted, not overwritten in silence: two values at one time
            # would otherwise leave one compared and the other invisible.
            result.duplicate_timestamps += int(t) in samples
            samples[int(t)] = _exported_value(raw)
    first_by_metric: dict[str, dict[str, Any]] = {}
    for series in shifted.series:
        got = exported.pop(series.labels, {})
        name = dict(series.labels).get("__name__", "")
        missing = 0
        for t, bits in zip(series.timestamps, series.bits, strict=True):
            if t not in got:
                missing += 1
                continue
            value = got.pop(t)
            result.compared += 1
            expected = value_of(bits)
            if math.isnan(expected) and math.isnan(value):
                result.nan_payloads_unchecked += 1
                continue
            if bits == bits_of(-0.0) and bits_of(value) == bits_of(0.0):
                result.negative_zeros_unchecked += 1
                continue
            if bits_of(value) == bits:
                continue
            result.values_differ += 1
            result.values_differ_in_shifted += name in WALL_CLOCK_SECONDS
            result.by_metric[name] = result.by_metric.get(name, 0) + 1
            diff = abs(value - expected)
            scale = max(abs(value), abs(expected))
            # A NaN on one side only has no size: counted, not measured.
            example = {
                "series": series_key(series.labels),
                "t": t - unshift_ms,
                "corpus_hex": f"{bits:016x}",
                "vm_hex": f"{bits_of(value):016x}",
                "corpus": repr(expected),
                "vm": repr(value),
            }
            if not math.isnan(diff):
                relative = math.inf if math.isinf(diff) else diff / scale if scale else 0.0
                result.max_abs_diff = max(result.max_abs_diff, diff)
                if relative > result.max_rel_diff:
                    result.max_rel_diff, result.largest = relative, example
            first_by_metric.setdefault(name, example)
        result.missing += missing
        result.extra += len(got)
        result.timestamps_differ += min(missing, len(got))
    result.extra += sum(len(samples) for samples in exported.values())
    # A stable sort on "shifted or not" keeps the corpus' series order within each group.
    ordered = sorted(first_by_metric.items(), key=lambda item: item[0] in WALL_CLOCK_SECONDS)
    result.examples = [example for _, example in ordered[:_EXAMPLES]]
    return result


def _vm_export(base: str, start_ms: int, end_ms: int) -> Iterator[bytes]:
    """Every series' samples between the two times (inclusive), as JSON lines."""
    query = urllib.parse.urlencode(
        {
            "match[]": '{__name__!=""}',
            "start": f"{start_ms / 1000:.3f}",
            "end": f"{end_ms / 1000:.3f}",
        }
    )
    with urllib.request.urlopen(f"{base}/api/v1/export?{query}", timeout=600) as answer:
        yield from answer


def _vm_post(base: str, path: str) -> None:
    request = urllib.request.Request(base + path, data=b"", method="POST")
    with urllib.request.urlopen(request, timeout=60) as answer:
        answer.read()


def _vm_metrics(base: str) -> str:
    with urllib.request.urlopen(base + "/metrics", timeout=60) as answer:
        body: bytes = answer.read()
    return body.decode()


def _wall_clock_hour_ms() -> int:
    """The wall clock floored to the hour: `now` for the shift (the report records it).

    Floored, not exact: two runs inside one hour shift by the same constant,
    so the bytes a codec makes of absolute timestamps repeat. Not the
    corpus' own end: gregoreo's TTL is wall-clock, and a window pinned to a
    past end is refused as expired.
    """
    return int(time.time() // 3600) * 3_600_000


class VMContainer(Protocol):
    """A started VictoriaMetrics, as `measure_vm` uses it."""

    def url(self, exposed: int) -> str: ...
    def wait_ready(self, exposed: int, path: str, what: str) -> None: ...
    def remove(self) -> None: ...


class VMRuntime(Protocol):
    """The seam `measure_vm` starts VictoriaMetrics through: PodmanOrDockerRuntime,
    or a fake. `collect`'s Runtime has no flags and no URL; this one needs both."""

    def start(
        self, image: str, exposed: int, files: dict[str, bytes], command: str | None = None
    ) -> VMContainer: ...


def measure_vm(
    corpus: Corpus,
    runtime: VMRuntime | None = None,
    now_ms: int | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> VmRow:
    """Replay `corpus` (shifted to now) into a pinned VictoriaMetrics and read its storage size.

    An empty corpus is refused (ValueError, by `shift`) before any container
    starts: the headline divides by the samples sent.

    Steps, each with the reason it is there:
    1. POST every body to `/api/v1/write` with the headers Prometheus sends;
       a refusal raises (a sample not taken is a finding).
    2. `/internal/force_flush`: VictoriaMetrics buffers rows in memory
       before they are searchable parts; the flush moves them. Then wait
       until `vm_pending_rows` is 0, which the flush is documented to leave
       but which is checked rather than assumed.
    3. `/internal/force_merge`: a fresh node holds many small parts, a
       node that ran for days merged ones; the merge makes the size
       comparable to a steady state (ADR 0041).
    4. Wait for the merge. The endpoint returns immediately and merges in
       the background (VictoriaMetrics docs), and a merged part is written
       to a temporary directory, so a flat `vm_data_size_bytes` proves
       nothing: it can stay flat for a whole merge and drop at its end. The
       wait ends only when (a) a merge has been seen (`vm_merges_total`
       rose past its value at the call) or `_MERGE_START_GRACE_S` passed
       with none, (b) `vm_active_merges` is 0, and (c) the size has not
       changed for 5 s.
       What (a)'s fallback proves and what it does not: with no merge seen
       for 10 s and none running, there was nothing to merge (VictoriaMetrics
       skips a merge of one part per partition), and the size is final. It
       does not prove a merge could not start later without a trigger; only
       a trigger arriving after the grace could change the size, and the
       node receives none.
       What (c) adds: right after a merge ends, the old parts' deletion is
       still pending, so the size is read again until it holds.
    5. Read `/metrics` once more through the same wait's last poll.

    Any failed HTTP call carries the last `/metrics` text read, as a
    timeout does. `runtime` is the container seam of bench/corpus_collect.py
    (a test gives it a stub); `clock` and `sleep` let a test run the waits
    instantly.
    """
    runtime = runtime or PodmanOrDockerRuntime()
    now_ms = _wall_clock_hour_ms() if now_ms is None else now_ms
    shifted = shift(corpus, now_ms)  # refuses an empty corpus, before a container exists
    container = runtime.start(VICTORIA_METRICS_IMAGE, _VM_PORT, {}, _VM_FLAGS)
    last_seen = ["(none read yet)"]
    base = ""
    try:
        container.wait_ready(_VM_PORT, "/health", "VictoriaMetrics")
        base = container.url(_VM_PORT)

        def metrics() -> str:
            last_seen[0] = _vm_metrics(base)
            return last_seen[0]

        for body in requests(shifted):
            request = urllib.request.Request(
                f"{base}/api/v1/write", data=body, headers=HEADERS, method="POST"
            )
            with urllib.request.urlopen(request, timeout=60) as answer:
                answer.read()
        _vm_post(base, "/internal/force_flush")

        def flushed() -> tuple[float | None, str]:
            text = metrics()
            return (0 if parse_vm_activity(text)[2] == 0 else None), text

        _wait_settled(flushed, "vm_pending_rows", 0, 120, clock, sleep)
        merges_before = parse_vm_activity(metrics())[1]
        _vm_post(base, "/internal/force_merge")
        called_at = clock()

        def merged() -> tuple[float | None, str]:
            text = metrics()
            _, storage, index = parse_vm_metrics(text)
            active, total, _ = parse_vm_activity(text)
            seen = total > merges_before or clock() - called_at >= _MERGE_START_GRACE_S
            return (storage + index if seen and active == 0 else None), text

        text = _wait_settled(merged, "the merge", 5, 300, clock, sleep)
        rows, storage, index = parse_vm_metrics(text)
        merges_after = parse_vm_activity(text)[1]
        # After the size is read: the export reads parts, and must not be
        # able to change what was measured.
        began = time.monotonic()
        first = min(s.timestamps[0] for s in shifted.series)
        last = max(s.timestamps[-1] for s in shifted.series)
        unshift = last - max(s.timestamps[-1] for s in corpus.series)
        back = read_back(shifted, _vm_export(base, first, last), unshift)
        back.seconds = time.monotonic() - began
        return VmRow(
            corpus.samples(),
            rows,
            storage,
            index,
            back,
            merges_before=merges_before,
            merges_after=merges_after,
            # The settled poll decides: if the counter had risen by then, a
            # merge was seen, whatever the grace said earlier.
            merge_wait_ended="merge seen" if merges_after > merges_before else "grace with none",
            parts=parse_vm_parts(text),
        )
    except TimeoutError:
        raise  # a wait's own timeout already carries the last /metrics
    except OSError as error:
        # A refused write, a dead node, a failed scrape: which of them, and
        # what the node looked like when it happened.
        if isinstance(error, urllib.error.HTTPError):
            # Its body is a temporary file: the cause chain would keep it open
            # until the collector found it.
            error.close()
        raise OSError(f"{error}; last /metrics:\n{last_seen[0]}") from error
    finally:
        container.remove()


# --- The report ---------------------------------------------------------------------------

RESULTS = Path(__file__).parent / "results"
DEFAULT_TARGETS = (26, 64, 512, 4096)

# Prometheus' stale marker: a NaN with this exact payload (a plain NaN is a
# real, if odd, sample). Both are counted because the report must say what
# the codec was fed, and a corpus of mostly markers would flatter it.
_STALE_BITS = 0x7FF0000000000002


def _corpus_facts(name: str, corpus: Corpus) -> dict[str, Any]:
    stale = nans = 0
    for series in corpus.series:
        for bits in series.bits:
            if bits == _STALE_BITS:
                stale += 1
            elif math.isnan(value_of(bits)):
                nans += 1
    return {
        "file": name,
        "digest": corpus_digest(corpus),
        "series": len(corpus.series),
        "samples": corpus.samples(),
        "nans": nans,
        "stale_markers": stale,
        "interval_s": corpus.meta.get("interval_s"),
    }


class CompareError(ValueError):
    """The comparison cannot start: a bad target, or a corpus that cannot be shifted."""


def load(corpus_path: Path, targets: tuple[int, ...]) -> Corpus:
    """Read the corpus and refuse what would fail `compare`, before any replay.

    Raises OSError (unreadable file), CorpusError (not a valid corpus) or
    CompareError (a target below 1; a corpus `shift` refuses). These three are
    the ways the *inputs* can be wrong; the CLI reports exactly them as
    usage errors, and a ValueError from deep inside a replay stays a
    traceback. Split from `compare_corpus` so the CLI can guard this part only.
    """
    for target in targets:
        if target < 1:
            raise CompareError(f"samples_per_series must be at least 1, not {target}")
    corpus = read_corpus(corpus_path)
    try:
        shift(corpus, _wall_clock_hour_ms())
    except ValueError as error:
        raise CompareError(str(error)) from error
    return corpus


def compare(
    corpus_path: Path,
    targets: tuple[int, ...] = DEFAULT_TARGETS,
    work: Path | None = None,
) -> dict[str, Any]:
    """`load` then `compare_corpus`."""
    return compare_corpus(load(corpus_path, targets), corpus_path.name, targets, work)


def compare_corpus(
    corpus: Corpus,
    name: str,
    targets: tuple[int, ...] = DEFAULT_TARGETS,
    work: Path | None = None,
) -> dict[str, Any]:
    """Replay a corpus into gregoreo once per target and into VictoriaMetrics once; JSON-able.

    ONE `now_ms` goes to both sides and into the result: the wall clock
    floored to the hour. Options were the corpus' own end (byte-repeatable,
    but gregoreo's TTL runs on the wall clock and refuses samples that old),
    the exact clock at each call (the two sides would shift by different
    constants, and nothing would repeat), or this: runs inside one hour are
    repeatable, both sides see the same timestamps, and the report says
    which hour. The `.col` total can still drift by a few bytes between
    hours, since the codec writes absolute timestamps in headers and varints.

    `shifted_end_ms` is where the newest sample really lands. It is not
    always `now_ms` minus a minute: near the start of a UTC month `shift`
    moves the window back before that month. Recording it lets a reader
    reproduce the run's timestamps from the report alone.

    VictoriaMetrics runs once, not per target: its size does not depend on
    gregoreo's segment size, and a container start plus a merge wait per
    target would only repeat the same number. `work` (default: a temporary
    directory, removed afterwards) keeps one data directory per target.
    """
    now_ms = _wall_clock_hour_ms()
    shifted_end = max(s.timestamps[-1] for s in shift(corpus, now_ms).series)
    temporary = work is None
    root = Path(tempfile.mkdtemp(prefix="corpus-compare-")) if work is None else work
    try:
        rows = []
        for target in targets:
            row = measure_gregoreo(corpus, target, root / f"target-{target}", now_ms)
            rows.append(
                asdict(row)
                | {
                    "block_b_per_sample": row.block_b_per_sample,
                    "col_b_per_sample": row.col_b_per_sample,
                    "full_block_b_per_sample": row.full_block_b_per_sample,
                    "full_col_b_per_sample": row.full_col_b_per_sample,
                }
            )
        vm = measure_vm(corpus, now_ms=now_ms)
    finally:
        if temporary:
            shutil.rmtree(root, ignore_errors=True)
    return {
        "now_ms": now_ms,
        "now": datetime.fromtimestamp(now_ms / 1000, UTC).isoformat(),
        "shifted_end_ms": shifted_end,
        "shifted_end": datetime.fromtimestamp(shifted_end / 1000, UTC).isoformat(),
        "corpus": _corpus_facts(name, corpus),
        "gregoreo": rows,
        "victoria_metrics": asdict(vm)
        | {
            "b_per_sample": vm.b_per_sample,
            "b_per_sample_with_index": vm.b_per_sample_with_index,
        },
    }


def _render_read_back(back: Mapping[str, Any] | None) -> list[str]:
    """The read-back section: what VictoriaMetrics gave back, against the corpus."""
    lines = ["## Read back from VictoriaMetrics", ""]
    if back is None:
        return [*lines, "Not read back.", ""]
    shifted = back.get("values_differ_in_shifted", 0)
    elsewhere = back["values_differ"] - shifted
    lines.append(
        f"Every sample was exported again (`/api/v1/export`) and compared with the corpus, "
        f"values as float64 bits and timestamps exactly: {back['compared']} compared, "
        f"{back['values_differ']} values differ ({elsewhere} in series no anonymization "
        f"shifts, {shifted} in the shifted wall-clock series "
        + ", ".join(f"`{name}`" for name in sorted(WALL_CLOCK_SECONDS))
        + f"), {back['missing']} missing, "
        f"{back['extra']} extra, {back['timestamps_differ']} moved timestamps, "
        f"{back.get('duplicate_timestamps', 0)} timestamps the export repeated; "
        f"{back['nan_payloads_unchecked']} NaN payloads and "
        f"{back['negative_zeros_unchecked']} negative zeros unchecked (the export writes "
        f"`null` and `0`). The read-back took {back['seconds']:.1f} s."
    )
    lines.append("")
    if elsewhere or back["missing"] or back["extra"]:
        lines.append(
            "**VictoriaMetrics did not give back every sample bit for bit**, so its "
            "figure is lossy storage set against gregoreo's lossless `.col`: different "
            "categories, compared here by size only."
        )
    elif shifted:
        lines.append(
            "**Values differ only in the shifted wall-clock series**: a shift in binary "
            "float can add digits a raw capture never had, so this alone does not show "
            "VictoriaMetrics to be lossy."
        )
    else:
        lines.append(
            "**Every sample VictoriaMetrics gave back is bit-identical to the corpus**: "
            "on this corpus both sides are lossless."
        )
    lines.append("")
    if back["values_differ"]:
        lines.append(
            f"Largest difference: {back['max_abs_diff']:.6g} absolute, "
            f"{back['max_rel_diff']:.6g} relative. Values that differ, per metric: "
            + ", ".join(f"`{name}` {n}" for name, n in sorted(back["by_metric"].items()))
            + "."
        )
        lines += [
            "",
            "| series | corpus t (ms) | corpus bits | VM bits | corpus value | VM value |",
            "|---|---|---|---|---|---|",
        ]
        lines += [
            f"| `{e['series']}` | {e['t']} | `{e['corpus_hex']}` | `{e['vm_hex']}` "
            f"| {e['corpus']} | {e['vm']} |"
            for e in back["examples"]
        ]
        lines.append("")
        if largest := back.get("largest"):
            lines += [
                f"The largest relative difference: `{largest['series']}` at {largest['t']} ms, "
                f"{largest['corpus']} (`{largest['corpus_hex']}`) given back as "
                f"{largest['vm']} (`{largest['vm_hex']}`).",
                "",
            ]
    return lines


def _render_merge(vm: Mapping[str, Any]) -> str:
    """One line: the evidence that VictoriaMetrics' size was read after a merge."""
    if "merge_wait_ended" not in vm:
        return "- VictoriaMetrics' merge: not recorded (a report from before it was)."
    parts = ", ".join(f"{kind} {n}" for kind, n in vm["parts"].items()) or "none reported"
    return (
        f"- VictoriaMetrics' merge: `vm_merges_total` {vm['merges_before']} before "
        f"`/internal/force_merge`, {vm['merges_after']} after; the wait ended on: "
        f"{vm['merge_wait_ended']}. Parts after it (`vm_parts`): {parts}."
    )


def render(result: Mapping[str, Any]) -> str:
    """The Markdown report: what was measured, the table, and what it does not say."""
    c, vm = result["corpus"], result["victoria_metrics"]
    interval = f"{c['interval_s']} s" if c["interval_s"] is not None else "unknown"
    lines = [
        f"# `.col` against VictoriaMetrics: {c['file']}",
        "",
        f"Corpus: {c['series']} series, {c['samples']} samples, scrape interval "
        f"{interval}, {c['nans']} NaN and {c['stale_markers']} stale markers "
        f"(stale markers are samples too and are in every count). "
        f"Digest `{c['digest']}`.",
        "",
        f"Both sides were fed the same samples, shifted by one constant so the newest "
        f"lands at {result['shifted_end']} ({result['shifted_end_ms']} ms). That is a "
        f"minute before `now` = {result['now']} ({result['now_ms']} ms), or, when the "
        f"window would cross the start of a UTC month, a minute before that month's start.",
        "",
        "| target | full segments: samples/series | full segments: blocks B/sample "
        "| full segments: .col B/sample | all segments: samples/series "
        "| all segments: blocks B/sample | all segments: .col B/sample "
        "| VM storage B/sample | VM with indexdb B/sample | VM rows vs sent |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in result["gregoreo"]:
        if row["full_segments"]:
            full = (
                f"{row['full_measured_samples_per_series']:.1f} "
                f"({row['full_segments']} of {row['segments']} segments) "
                f"| {row['full_block_b_per_sample']:.3f} | {row['full_col_b_per_sample']:.3f}"
            )
        else:
            full = "none: one segment, cut by the corpus' end | |"
        lines.append(
            f"| {row['target']} | {full} | {row['measured_samples_per_series']:.1f} "
            f"| {row['block_b_per_sample']:.3f} | {row['col_b_per_sample']:.3f} | | | |"
        )
    rows_vs_sent = (
        f"all {vm['samples_sent']}"
        if vm["rows"] == vm["samples_sent"]
        else f"{vm['rows']} of {vm['samples_sent']}"
    )
    lines.append(
        f"| VictoriaMetrics | | | | | | | {vm['b_per_sample']:.3f} "
        f"| {vm['b_per_sample_with_index']:.3f} | {rows_vs_sent} |"
    )
    lines += [
        "",
        "## What this measures",
        "",
        "- The headline is storage bytes divided by the samples sent, on both sides. "
        "It is not divided by the rows VictoriaMetrics reports storing: a row it "
        "dropped or merged would otherwise make it look cheaper.",
        "- gregoreo's headline is the full segments: every segment but the last, which "
        "is the only one cut by the corpus' end rather than by the segment size, and "
        "holds fewer samples per series than the target. The all-segments columns "
        "include it. Each figure divides its own bytes by its own samples; every "
        "segment together holds every corpus sample, or the run fails.",
        "- VictoriaMetrics' indexdb (the series index) is reported separately in the "
        "`with indexdb` column; the headline column leaves it out.",
        _render_merge(vm),
        "- gregoreo's two figures: `blocks` is the COL_BLOCK records' payloads, the "
        "codec's output plus each block's 12-byte head (series id and length); "
        "`.col` is the whole file, which adds the head, the streams, "
        "the index and every record's header, so it carries per-segment overhead. That "
        "overhead is why the target matters: a small target means many small segments "
        "and the overhead is paid for each. The `.col` total may also drift by a few "
        "bytes with `now`, because absolute timestamps sit in headers and varints.",
        "",
        *_render_read_back(vm.get("read_back")),
        "## What this does not measure",
        "",
        "- CPU, memory, latency or query speed, on either side. The replay times are "
        "not a benchmark of either system.",
        "- VictoriaMetrics' deduplication or retention: retention is set to 100 years "
        "so it cannot drop samples; the `VM rows vs sent` column shows any difference.",
        "- NaN payloads and the sign of -0.0 on VictoriaMetrics' side: its JSON export "
        "writes every NaN as `null` and -0.0 as `0`, so the read-back counts them as "
        "unchecked, not as kept or lost.",
        "- Why the two codecs differ in size: timestamp bytes and value bytes are not "
        "measured apart on either side.",
        "- Anything but this one corpus: another workload may compress differently.",
        "",
    ]
    return "\n".join(lines)


def write_report(result: Mapping[str, Any], results: Path | None = None) -> Path:
    """Write CORPUS.md and corpus.json under `results/<UTC timestamp>/`; return that directory.

    Two runs can finish in the same second (the nightly test writes one
    report per corpus). Options were failing with FileExistsError (loses a
    finished run's numbers), waiting for the next second (slow, and still a
    race between processes) or a numeric suffix (this): `mkdir` without
    `exist_ok` is atomic, so the loser of a race moves to `-2`, `-3`, ...
    and nobody overwrites anybody.
    """
    base = (RESULTS if results is None else results) / datetime.fromtimestamp(
        time.time(), UTC
    ).strftime("%Y%m%dT%H%M%SZ")
    base.parent.mkdir(parents=True, exist_ok=True)
    out, n = base, 1
    while True:
        try:
            out.mkdir()
            break
        except FileExistsError:
            n += 1
            out = base.with_name(f"{base.name}-{n}")
    (out / "corpus.json").write_text(json.dumps(result, indent=2) + "\n")
    (out / "CORPUS.md").write_text(render(result))
    return out
