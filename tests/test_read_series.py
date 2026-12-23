"""The read API: a series over a time range, from segments in either form.

docs/adr/0040, "The read API". `TenantLog.read_series(series_ids, start_ts,
end_ts)` reads the retained segments oldest first: a `.seg` by scanning it, a
`.col` through its index, decoding only the blocks whose time range overlaps
the read's. `TimeSeriesStore.read_series(matcher, start_ts, end_ts)` resolves
the matcher through the registry (dropped series are not in it) and answers
what a store restarted now would: nothing past the TTL (live equals restart,
ADR 0029).

The claim under test is that a `.col` is no second source of truth: the form a
segment is in changes no read. So the differential below is three-way, so that
it doesn't only compare the read code with itself: the same store before and
after compacting, the store against its never-compacting twin
(tests/stores.py's KeepingLog), and both against a plain list of the samples
written.
"""

import dataclasses
import math
import struct
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any, Literal

import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import Labels, Sample, SampleAppended, SeriesId
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.column_codec import encode_block
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import compacted_name
from gregoreo.facts.infrastructure.tenant_log import TenantLog
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.store import Segment
from tests import medium_tools
from tests.stores import (
    KeepingLog,
    compact_inline,
    events_from,
    holds,
    log_of,
    medium_of,
    spy,
    tenant_log,
    whole_records,
    with_log,
)
from tests.test_compacted import seal, stream_records
from tests.test_quarantine import copy_of
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
LOG = bytes(16)


def _store(
    m: Medium,
    *,
    segment_size: int = 256,
    clock: Callable[[], int] | None = None,
    retention: Retention | None = None,
    log: type[TenantLog] = TenantLog,
) -> TimeSeriesStore:
    shard_log = log(m, segment_size, new_log_id=lambda: LOG)
    return with_log(
        TimeSeriesStore(shard_log, (), clock=clock or Clock(0), retention=retention), shard_log, m
    )


def _labels(host: str) -> dict[str, str]:
    return {**CPU, "host": host}


def _compact_all(*stores: TimeSeriesStore) -> int:
    """Compact every compactable segment, on each store alike; how many."""
    count = 0
    while (start := stores[0].compactable()) is not None:
        for store in stores:
            assert compact_inline(store, start) == start
        count += 1
    return count


def _bits(value: float) -> int:
    # Bit for bit: NaN != NaN, and a NaN's payload (a Prometheus staleness
    # marker) must come back as it went in.
    bits: int = struct.unpack("<Q", struct.pack("<d", value))[0]
    return bits


def _plain(rows: Iterable[tuple[SeriesId, Labels, Sample]]) -> list[tuple[Any, ...]]:
    """A store's answer, comparable with == whatever the values: (id, labels, t, bits)."""
    return [(sid, labels, s.timestamp, _bits(s.value)) for sid, labels, s in rows]


def _key(labels: Labels | Mapping[str, str]) -> tuple[Any, ...]:
    """Labels as a model's key: from a dict as written, or a store's Labels."""
    return labels.pairs if isinstance(labels, Labels) else tuple(sorted(labels.items()))


def _filled(m: Medium, **kwargs: Any) -> TimeSeriesStore:
    """A store of three series, a sample each per batch at t = 10, 20, ... 200,
    host c only every other batch: several segments. Series IDs: a 1, b 2,
    c 3 (the registry's first ID is 1)."""
    store = _store(m, **kwargs)
    for t in range(10, 201, 10):
        hosts = "abc" if t % 20 == 0 else "ab"
        store.append_batch([(_labels(h), t, t / 10 + i) for i, h in enumerate(hosts)])
    return store


# --- the log's read ---------------------------------------------------------------


def test_reads_a_range_from_both_forms_alike() -> None:
    m = MemoryMedium()
    store = _filled(m)
    ids = [sid for sid, _, _ in store.latest({})]
    before = list(log_of(store).read_series(ids, 0, 1000))
    assert _compact_all(store) >= 2
    assert any(s.compacted for s in log_of(store).segments())
    after = list(log_of(store).read_series(ids, 0, 1000))
    assert after == before
    # Every sample written, none twice.
    assert len(after) == 20 * 2 + 10
    store.close()


def test_order_is_segments_oldest_first_then_series_then_log_order() -> None:
    # Within a segment, the samples of all series are interleaved in the
    # log; a read gives them by series id ascending, each in log order, and
    # segment by segment. The `.col` stores them so (blocks in series order);
    # the `.seg` scan sorts them so: the same order whatever the form, which
    # the differentials below depend on.
    m = MemoryMedium()
    store = _store(m, segment_size=200)
    # Series defined in the order b, a: b gets ID 1, a ID 2.
    for t in range(1, 13):
        store.append_batch([(_labels("b"), t, float(t)), (_labels("a"), t, -float(t))])
    segments = log_of(store).segments()
    assert len(segments) >= 4
    expected = []
    for segment in segments:
        events = [
            r.event
            for r in events_from(log_of(store), segment.start)
            if r.lsn < segment.end and holds(r, SampleAppended)
        ]
        for sid in (1, 2):
            expected += [
                (sid, e.sample.timestamp, e.sample.value) for e in events if e.series_id == sid
            ]
    seg = list(log_of(store).read_series({2, 1}, 0, 100))
    assert {sid for sid, _, _ in seg} == {1, 2}
    assert seg == expected
    _compact_all(store)
    assert [s.compacted for s in log_of(store).segments()][:2] == [True, True]
    assert list(log_of(store).read_series([1, 2], 0, 100)) == expected
    store.close()


def test_start_is_inclusive_and_end_exclusive() -> None:
    m = MemoryMedium()
    store = _filled(m)
    _compact_all(store)
    log = tenant_log(store)
    # Samples at 10, 20, ...: a range from a sample's time takes it, one up
    # to a sample's time leaves it out; in a `.col` (the oldest segments)
    # and in a `.seg` (the hot tail) alike.
    for a, b in [(20, 40), (190, 200), (190, 201)]:
        times = sorted({t for _, t, _ in log.read_series({1}, a, b)})
        assert times == list(range(a, b, 10)), (a, b)
    assert [t for _, t, _ in log.read_series({1}, 20, 21)] == [20]
    assert [t for _, t, _ in log.read_series({1}, 19, 20)] == []
    store.close()


def test_an_empty_range_or_no_series_reads_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    m = medium_tools.ReadSpy(MemoryMedium())
    store = _filled(m)
    _compact_all(store)
    decoded: list[tuple[Any, ...]] = []
    real = compacted.read_block
    monkeypatch.setattr(compacted, "read_block", spy(real, lambda *a: decoded.append(a)))
    log = tenant_log(store)
    m.reads.clear()
    # start_ts >= end_ts: empty, even where a block spans the point (a block
    # of 20..60 has min < 40 and max >= 40, so an overlap test alone would
    # decode it), and without reading any file for nothing.
    assert list(log.read_series({1, 2, 3}, 40, 40)) == []
    assert list(log.read_series({1, 2, 3}, 50, 40)) == []
    assert list(log.read_series((), 0, 1000)) == []
    assert decoded == []
    assert not m.reads
    assert list(log.read_series({99}, 0, 1000)) == []  # a series no segment has
    assert decoded == []
    store.close()


def test_a_range_outside_every_segment_decodes_no_block(monkeypatch: pytest.MonkeyPatch) -> None:
    m = MemoryMedium()
    store = _filled(m)
    assert _compact_all(store) >= 2
    decoded: list[tuple[Any, ...]] = []
    real = compacted.read_block
    monkeypatch.setattr(compacted, "read_block", spy(real, lambda *a: decoded.append(a)))
    log = tenant_log(store)
    assert list(log.read_series({1, 2, 3}, 0, 10)) == []  # before the first sample
    assert list(log.read_series({1, 2, 3}, 201, 10**6)) == []  # after the last
    assert decoded == []
    # And the spy sees reads: a range in the oldest segment decodes there.
    assert list(log.read_series({1}, 10, 11)) == [(1, 10, 1.0)]
    assert len(decoded) == 1
    store.close()


def test_a_segment_whose_samples_are_all_older_than_the_range_is_not_read() -> None:
    # By the newest sample time the log keeps per segment (for retention):
    # a `.col` before the range has not even its index read, a `.seg` is not
    # scanned, and a segment without samples (the active one right after a
    # roll) neither. Seen on the medium: which files the read touched.
    m = medium_tools.ReadSpy(MemoryMedium())
    store = _filled(m)
    log = tenant_log(store)
    t = 200
    while log.segments()[-1].newest_timestamp is not None:  # until a batch rolls
        t += 10
        store.append_batch([(_labels(h), t, t / 10 + i) for i, h in enumerate("ab")])
    _compact_all(store)
    segments = log.segments()
    col = [s for s in segments if s.compacted][-1]
    newest_col = col.newest_timestamp
    *_, newest_seg, active = segments
    assert not newest_seg.compacted
    assert active.newest_timestamp is None
    assert newest_col is not None
    assert newest_seg.newest_timestamp is not None
    m.reads.clear()
    assert list(log.read_series({1, 2, 3}, newest_seg.newest_timestamp + 1, 10**6)) == []
    assert not m.reads
    # From the newest `.col`'s newest sample on: that `.col` is read, the
    # older ones are not; every `.seg` with a sample there is scanned.
    assert list(log.read_series({1}, newest_col, newest_col + 1)) == [
        (1, newest_col, newest_col / 10)
    ]
    scanned = [s.name for s in segments if not s.compacted][:-1]
    assert m.reads.keys() == {col.name, *scanned}
    assert [m.reads[name] for name in scanned] == [1] * len(scanned)
    # Its end, its index, its header, each once, and the one block in the range.
    assert m.reads[col.name] == 4
    store.close()


def test_a_range_within_one_block_decodes_that_block_only(monkeypatch: pytest.MonkeyPatch) -> None:
    # Blocks of at most four samples (the bound lowered for the test, the
    # format is the same), so one busy series spans several blocks of one
    # segment: a range inside one block decodes that block, one across a
    # boundary between two decodes those two.
    monkeypatch.setattr(compacted, "MAX_BLOCK_SAMPLES", 4)
    m = MemoryMedium()
    store = _store(m, segment_size=600)
    for t in range(1, 60):
        store.append_batch([(_labels("a"), t, t * 0.5)])
    _compact_all(store)
    first = log_of(store).segments()[0]
    assert first.compacted
    index = compacted.read_index(m.open(compacted_name(first.start)).recover(strict=True))
    assert len(index.blocks) >= 3
    second, third = index.blocks[1], index.blocks[2]
    decoded: list[tuple[Any, ...]] = []
    real = compacted.read_block
    monkeypatch.setattr(compacted, "read_block", spy(real, lambda *a: decoded.append(a)))
    times = [t for _, t, _ in log_of(store).read_series({1}, second.min_ts, second.max_ts + 1)]
    assert times == list(range(second.min_ts, second.max_ts + 1))
    assert len(decoded) == 1
    decoded.clear()
    times = [t for _, t, _ in log_of(store).read_series({1}, second.max_ts, third.min_ts + 1)]
    assert times == [second.max_ts, third.min_ts]
    assert len(decoded) == 2
    store.close()


def test_a_col_whose_index_lies_about_a_block_is_corruption() -> None:
    # A selective read trusts the index to pick blocks (it can't check the
    # ones it skips without decoding them), but every block it decodes must
    # be the one the index describes: another series, count or time range
    # is a `.col` that is not what its builder wrote.
    block = encode_block([10, 20], [1.0, 2.0])
    payload = struct.pack("<QI", 0, len(block)) + block
    good = compacted.BlockEntry(0, 0, 0, len(payload), 2, 10, 20, 1.0, 2.0)

    def read(at: int) -> Iterator[tuple[int, int, bytes]]:
        return iter([(at, RecordType.COL_BLOCK, payload)])

    assert list(compacted.select([good], read, {0, 7}, 0, 100)) == [(0, 10, 1.0), (0, 20, 2.0)]
    for field, value in [("series_id", 7), ("count", 3), ("min_ts", 11), ("max_ts", 19)]:
        lying = dataclasses.replace(good, **{field: value})
        with pytest.raises(WALCorrupted, match="index"):
            list(compacted.select([lying], read, {0, 7}, 0, 100))


def test_select_reads_a_record_once_for_the_blocks_it_holds_in_a_row() -> None:
    # Three blocks in one COL_BLOCK record, one in the next: two reads from
    # the medium, not four. And an empty range reads nothing, where a block
    # spans its point (select's own guard: it is a function of its own,
    # fuzzed apart from the log's read).
    blocks = [encode_block([10 * i, 10 * i + 5], [float(i), 0.5]) for i in range(4)]
    heads = [struct.pack("<QI", i, len(b)) + b for i, b in enumerate(blocks)]
    first, second = b"".join(heads[:3]), heads[3]
    records = {0: (0, RecordType.COL_BLOCK, first), 900: (900, RecordType.COL_BLOCK, second)}
    entries, within = [], 0
    for i, head in enumerate(heads):
        offset = 0 if i < 3 else 900
        within = 0 if i == 3 else within
        entries.append(
            compacted.BlockEntry(i, offset, within, len(head), 2, 10 * i, 10 * i + 5, 0.5, i)
        )
        within += len(head)
    reads: list[int] = []

    def read(at: int) -> Iterator[tuple[int, int, bytes]]:
        reads.append(at)
        return iter([records[at]])

    got = list(compacted.select(entries, read, {0, 1, 2, 3}, 0, 100))
    assert got == [(i, t, v) for i in range(4) for t, v in [(10 * i, float(i)), (10 * i + 5, 0.5)]]
    assert reads == [0, 900]
    reads.clear()
    assert list(compacted.select(entries, read, {0, 1, 2, 3}, 12, 12)) == []
    assert list(compacted.select(entries, read, {0, 1, 2, 3}, 13, 12)) == []
    assert reads == []


@pytest.mark.parametrize(
    "where",
    ["not a record start", "another type", "nothing there"],
)
def test_a_block_record_that_is_not_where_the_index_says_is_corruption(where: str) -> None:
    block = encode_block([10], [1.0])
    payload = struct.pack("<QI", 0, len(block)) + block
    entry = compacted.BlockEntry(0, 64, 0, len(payload), 1, 10, 10, 1.0, 1.0)
    records = {
        "not a record start": [(80, RecordType.COL_BLOCK, payload)],
        "another type": [(64, RecordType.COL_INDEX, payload)],
        "nothing there": [],
    }[where]
    with pytest.raises(WALCorrupted, match="block record"):
        list(compacted.select([entry], lambda _at: iter(records), {0}, 0, 100))


def _col_reader(col: list[tuple[int, int, bytes]]) -> compacted.ReadFrom:
    """`read(at)` over a `.col`'s records as a medium's file reads them: from the
    record at `at` on (a medium refuses a start inside a record; this one yields
    the next record, as MemoryRecordFile does until it is read to the end)."""
    return lambda at: iter([r for r in col if r[0] >= at])


def _real_col() -> list[tuple[int, int, bytes]]:
    m = MemoryMedium()
    store = _filled(m)
    _compact_all(store)
    start = log_of(store).segments()[0].start
    col = list(m.open(compacted_name(start)).recover(strict=True))
    store.close()
    return col


def test_the_tail_index_is_the_whole_files_index() -> None:
    col = _real_col()
    end = col[-1][0] + HEADER_SIZE + len(col[-1][2])
    assert compacted.read_tail(_col_reader(col), end) == compacted.read_index(col)


@pytest.mark.parametrize(
    "damage",
    ["short", "no end", "end not at the end", "index elsewhere", "index count", "not index"],
)
def test_a_damaged_tail_is_corruption(
    damage: Literal[
        "short", "no end", "end not at the end", "index elsewhere", "index count", "not index"
    ],
) -> None:
    col = _real_col()
    end = col[-1][0] + HEADER_SIZE + len(col[-1][2])
    *body, (at, rtype, payload) = col
    index_offset, count, digest = struct.unpack("<QI32s", payload)
    match damage:
        case "short":
            end = 10
        case "no end":
            col = [*body, (at, RecordType.COL_INDEX, payload)]
        case "end not at the end":
            end += 1
        case "index elsewhere":
            col = [*body, (at, rtype, struct.pack("<QI32s", index_offset + 1, count, digest))]
        case "index count":
            col = [*body, (at, rtype, struct.pack("<QI32s", index_offset, count + 1, digest))]
        case "not index":
            col = [*body, (at, rtype, struct.pack("<QI32s", body[0][0], count, digest))]
    with pytest.raises(WALCorrupted):
        compacted.read_tail(_col_reader(col), end)


def _reindexed(
    col: list[tuple[int, int, bytes]], entries: Iterable[compacted.BlockEntry]
) -> list[tuple[int, int, bytes]]:
    """`col` with its INDEX stream replaced by `entries`, resealed (a forgery the
    physical hash can't tell from the builder's, and a range read never checks it)."""
    parts = [(t, p) for _, t, p in col[:-1] if t != RecordType.COL_INDEX]
    stream = compacted.encode_index(entries)
    return seal([*parts, *stream_records(RecordType.COL_INDEX, stream)])


@pytest.mark.parametrize("lie", ["duplicate", "reordered", "overlapping"])
def test_an_index_out_of_order_is_corruption_before_any_block_is_read(
    lie: Literal["duplicate", "reordered", "overlapping"], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Every block a duplicate or reordered entry names is the one it
    # describes, so `select`'s per-block check passes them: a duplicate would
    # return its samples twice, a reordered index samples out of the read
    # API's order. The order `build` writes is checked on the entries alone.
    col = _real_col()
    entries = list(compacted.read_index(col).blocks)
    assert len({e.series_id for e in entries}) >= 2
    end = col[-1][0] + HEADER_SIZE + len(col[-1][2])
    assert compacted.read_tail(_col_reader(col), end).blocks == tuple(entries)
    match lie:
        case "duplicate":
            entries.insert(1, entries[0])
        case "reordered":
            entries[0], entries[1] = entries[1], entries[0]
        case "overlapping":  # a series' second block starting inside its first
            entries.insert(1, dataclasses.replace(entries[0], min_ts=entries[0].max_ts))
    forged = _reindexed(col, entries)
    decoded: list[tuple[Any, ...]] = []
    real = compacted.read_block
    monkeypatch.setattr(compacted, "read_block", spy(real, lambda *a: decoded.append(a)))
    end = forged[-1][0] + HEADER_SIZE + len(forged[-1][2])
    with pytest.raises(WALCorrupted, match="out of order"):
        compacted.read_tail(_col_reader(forged), end)
    assert decoded == []


def test_a_damaged_col_block_on_the_medium_is_corruption() -> None:
    # Through the log: a COL_BLOCK record whose bytes the medium returns
    # differently from what the index says (here: its block cut short) is
    # WALCorrupted, never a short answer.
    m = MemoryMedium()
    store = _filled(m)
    _compact_all(store)
    name = compacted_name(log_of(store).segments()[0].start)
    entries = m.content(name)
    whole = whole_records(m, name)
    i = next(i for i, e in enumerate(whole) if e[1] == RecordType.COL_BLOCK)
    offset, rtype, payload = whole[i]
    entries[i] = (offset, rtype, payload[:-1])
    m.replace(name, entries)
    with pytest.raises(WALCorrupted):
        list(log_of(store).read_series({1, 2, 3}, 0, 1000))
    store.close()


# --- the store's read -------------------------------------------------------------


def test_the_store_resolves_the_matcher_and_leaves_dropped_series_out() -> None:
    m = MemoryMedium()
    store = _filled(m)
    _compact_all(store)
    rows = store.read_series({"host": "b"}, 0, 1000)
    assert {labels for _, labels, _ in rows} == {Labels.of(_labels("b"))}
    assert [s.timestamp for _, _, s in rows] == list(range(10, 201, 10))
    assert {sid for sid, _, _ in store.read_series({}, 0, 1000)} == {1, 2, 3}
    assert store.read_series({"host": "nobody"}, 0, 1000) == []
    # Dropped: its samples stay in the segments until retention deletes
    # them (docs/adr/0030), and no read returns them. Written again, the
    # labels are a new series, read from its first new sample on.
    store.drop_series({"host": "b"}, "decommissioned")
    assert store.read_series({"host": "b"}, 0, 1000) == []
    store.append_batch([(_labels("b"), 210, 5.0)])
    [(sid, labels, sample)] = store.read_series({"host": "b"}, 0, 1000)
    assert (sid, labels, sample) == (4, Labels.of(_labels("b")), Sample(210, 5.0))
    store.close()


def test_the_store_answers_what_a_restart_answers_past_the_ttl() -> None:
    # Live equals restart (ADR 0029, amendment): an idle shard's
    # segments past the TTL are not deleted until a roll, but the store
    # reads none of their samples, as a store restarted now replays them and
    # evicts. The log's read is a plain read with no clock: it returns them.
    m, clock = MemoryMedium(), Clock(0)
    retention = Retention(ttl_ms=1000)
    store = _filled(m, clock=clock, retention=retention)
    _compact_all(store)
    everything = store.read_series({}, 0, 10**6)
    assert len(everything) == 50
    clock.now = 1150  # idle: no write, no roll, nothing deleted
    rows = store.read_series({}, 0, 10**6)
    # Kept from 150 on: a sample at the cutoff stays, as `latest` keeps it.
    assert min(s.timestamp for _, _, s in rows) == 150
    assert _plain(rows) == _plain(r for r in everything if r[2].timestamp >= 150)
    ids = [sid for sid, _, _ in store.latest({})]
    assert len(list(log_of(store).read_series(ids, 0, 10**6))) == 50
    # What a restart at this moment answers.
    reopened = _store(copy_of(m), clock=Clock(1150), retention=retention)
    assert _plain(reopened.read_series({}, 0, 10**6)) == _plain(rows)
    reopened.close()
    clock.now = 10**6
    assert store.read_series({}, 0, 10**7) == []
    store.close()


# --- the differential -------------------------------------------------------------
#
# Three ways. (1) The same store's read before and after
# compacting every compactable segment: what compaction is claimed not to
# change. (2) The store against its never-compacting twin (KeepingLog): the
# same records at the same LSNs, one with `.col` segments, one without.
# (3) Both against a plain model of the samples written, which reads
# nothing back: what was written, minus dropped series, minus what is past
# the TTL. (No disk limit here, so retention deletes only segments wholly
# past the TTL at a roll, whose samples the TTL bound leaves out anyway; the
# time-lapse in tests/test_compaction_store.py adds forced deletions.)

_HOSTS = "abcd"
_FLOATS = st.one_of(
    st.floats(),
    st.sampled_from([0.5, 1.0, 12.3, -0.0, math.inf, -math.inf]),
    # A NaN with a payload: Prometheus' staleness marker is one.
    st.just(struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]),
)


@st.composite
def _scripts(draw: st.DrawFn) -> list[tuple[Any, ...]]:
    """Steps: ('scrape', hosts, values), ('drop', host), ('compact',), each after
    a drawn pause in ms."""
    steps: list[tuple[Any, ...]] = []
    for _ in range(draw(st.integers(1, 40))):
        pause = draw(st.integers(1, 400))
        kind = draw(st.sampled_from(["scrape"] * 6 + ["drop", "compact"]))
        if kind == "scrape":
            hosts = draw(st.lists(st.sampled_from(_HOSTS), min_size=1, max_size=4, unique=True))
            values = [draw(_FLOATS) for _ in hosts]
            steps.append((pause, "scrape", tuple(hosts), tuple(values)))
        elif kind == "drop":
            steps.append((pause, "drop", draw(st.sampled_from(_HOSTS))))
        else:
            steps.append((pause, "compact"))
    return steps


# How far back from the script's end a read starts, and its length: mostly
# forward ranges over what is retained, some empty or reversed (a negative
# length); a whole-range read is added to every example below.
_RANGES = st.tuples(st.integers(0, 6_000), st.integers(-50, 4_000))
_MATCHERS = st.sampled_from([{}, CPU, {"host": "a"}, {"host": "c"}, {"host": "nobody"}])


@given(
    script=_scripts(),
    ttl=st.none() | st.integers(500, 5000),
    reads=st.lists(st.tuples(_MATCHERS, _RANGES), min_size=1, max_size=4),
)
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_read_series_is_the_same_in_every_form_and_as_written(
    script: list[tuple[Any, ...]],
    ttl: int | None,
    reads: list[tuple[dict[str, str], tuple[int, int]]],
) -> None:
    _differential(script, ttl, reads)


@given(
    script=_scripts(),
    ttl=st.none() | st.integers(500, 5000),
    reads=st.lists(st.tuples(_MATCHERS, _RANGES), min_size=1, max_size=4),
    block=st.integers(2, 4),
)
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_read_series_is_the_same_with_many_blocks_per_series(
    script: list[tuple[Any, ...]],
    ttl: int | None,
    reads: list[tuple[dict[str, str], tuple[int, int]]],
    block: int,
) -> None:
    # The same differential with blocks of two to four samples (the bound
    # lowered, the format the same): a series holds several blocks in one
    # `.col`, next to other series' blocks, so the exact order of the `.col`
    # read (series, then block after block) is compared with the `.seg`
    # scan's where it could go wrong. At 4096 samples a block, the scripts
    # here never fill one.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(compacted, "MAX_BLOCK_SAMPLES", block)
        _differential(script, ttl, reads, many_blocks=True)


def _differential(
    script: list[tuple[Any, ...]],
    ttl: int | None,
    reads: list[tuple[dict[str, str], tuple[int, int]]],
    *,
    many_blocks: bool = False,
) -> None:
    clock = Clock(1)
    retention = None if ttl is None else Retention(ttl_ms=ttl)
    subject_m, twin_m = MemoryMedium(), MemoryMedium()
    subject = _store(subject_m, clock=clock, retention=retention)
    twin = _store(twin_m, clock=clock, retention=retention, log=KeepingLog)
    model: dict[tuple[Any, ...], list[tuple[int, int]]] = {}
    try:
        for pause, kind, *args in script:
            clock.now += pause
            if kind == "scrape":
                hosts, values = args
                batch = [(_labels(h), clock.now, v) for h, v in zip(hosts, values, strict=True)]
                results = [store.append_batch(batch) for store in (subject, twin)]
                assert results[0].lsns == results[1].lsns
                assert not results[0].rejected
                for labels, t, v in batch:
                    model.setdefault(_key(labels), []).append((t, _bits(v)))
            elif kind == "drop":
                for store in (subject, twin):
                    store.drop_series({"host": args[0]}, "")
                model.pop(_key(_labels(args[0])), None)
            else:
                _compact_all(subject, twin)

        def modelled(matcher: dict[str, str], a: int, b: int) -> list[tuple[Any, ...]]:
            oldest = -1 if ttl is None else clock.now - ttl
            return sorted(
                (key, t, bits)
                for key, samples in model.items()
                if set(matcher.items()) <= set(key)
                for t, bits in samples
                if a <= t < b and t >= oldest
            )

        def as_model(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
            return sorted((_key(labels), t, bits) for _, labels, t, bits in rows)

        reads = [(m, (clock.now - back, clock.now - back + n)) for m, (back, n) in reads]
        reads.append(({}, (0, 2**63)))
        before = [_plain(subject.read_series(m, a, b)) for m, (a, b) in reads]
        twin_before = [_plain(twin.read_series(m, a, b)) for m, (a, b) in reads]
        _compact_all(subject, twin)
        assert not any(s.compacted for s in log_of(twin).segments())
        after = [_plain(subject.read_series(m, a, b)) for m, (a, b) in reads]
        twin_after = [_plain(twin.read_series(m, a, b)) for m, (a, b) in reads]
        if many_blocks:
            event(
                "a series of several blocks in a .col"
                if any(
                    _several_blocks(subject, s) for s in log_of(subject).segments() if s.compacted
                )
                else "no series of several blocks"
            )
        cols = sum(s.compacted for s in log_of(subject).segments())
        event(f"{min(cols, 3)}{'+' if cols >= 3 else ''} .col segments")
        event("a part read found samples" if any(after[:-1]) else "every part read empty")
        event("the whole read found samples" if after[-1] else "the whole read is empty")
        # (1) and (2): the same lists, order included.
        assert after == before == twin_before == twin_after
        # (3): what was written.
        for rows, (matcher, (a, b)) in zip(after, reads, strict=True):
            assert as_model(rows) == modelled(matcher, a, b)
    finally:
        subject.close()
        twin.close()


def _several_blocks(store: TimeSeriesStore, segment: Segment) -> bool:
    file = medium_of(store).open(compacted_name(segment.start))
    ids = [e.series_id for e in compacted.read_index(file.recover(strict=True)).blocks]
    return len(ids) > len(set(ids)) and len(set(ids)) > 1
