"""The `.col` format: a closed segment compacted, and expanded back byte for byte.

docs/adr/0040, "The `.col` is a record file, appended by the writer" and
"Lossless, proven by the builder". Segments here are real ones, written through
LogWriter on a MemoryMedium and rolled, so the builder sees exactly what a
closed segment holds.
"""

import dataclasses
import hashlib
import itertools
import random
import struct
from collections.abc import Callable, Collection, Iterable
from compression import zstd
from typing import Any, Literal, NoReturn

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    Labels,
    Receipt,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Cause,
    Check,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.checks.phases import TRANSITIONS, PhaseEdge, Window
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.events import CompactionFailed
from gregoreo.facts.infrastructure import column_codec, compacted, decision_codec
from gregoreo.facts.infrastructure.column_codec import encode_block, read_varint, varint
from gregoreo.facts.infrastructure.compacted import (
    COL_RECORD_TARGET,
    MAX_BLOCK_SAMPLES,
    MAX_COL_SPAN,
    BlockEntry,
    build,
    expand,
    is_complete,
    read_block,
    read_index,
)
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    decode_record,
    decode_segment_header,
    encode_segment_header,
    hash_record,
    pack_fact,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import SegmentReader, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.bundle_bytes import BUNDLE, definition_of, payload_of, removal_of
from tests.check_facts import AT, HOT_60, HOT_65, NEW, NEW_IDENTITY, UP
from tests.drawn_definitions import SOUND, Drawn, written
from tests.hypothesis_profiles import examples
from tests.stores import append_reported, open_test_store, spy, writer_of

LOG = bytes(range(16))
_U64 = 2**64


def _bits(b: int) -> float:
    value: float = struct.unpack("<d", struct.pack("<Q", b))[0]
    return value


def sample_events(series: int, t: int, v: float) -> list[Any]:
    return [SampleAppended(SeriesId(series), Sample(t, v))]


def defined(series: int) -> list[Any]:
    return [
        SeriesDefined(SeriesId(series), Labels.of({"__name__": f"s{series}"})),
        *sample_events(series, 1, 1.0),
    ]


def closed_segment(steps: Iterable[Any]) -> list[tuple[int, int, bytes]]:
    """The first segment's records, after `steps` were written to it.

    A step is a batch (a list of one sample's events each) or a fact.
    """
    m = MemoryMedium()
    forced: list[tuple[int, list[tuple[int, bytes]]]] = []
    log = LogWriter(m, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.finish_recovery()
    for step in steps:
        if isinstance(step, list):
            list(log.append_encoded([LogWriter.encode(events) for events in step]))
        elif isinstance(step, RetentionForced):
            # As its record, put in its place below, past the append's rule
            # (it must name the oldest closed segment, and this log has none):
            # what is built here is the record's shape in a `.col`, not a deletion.
            at = len(m.content(segment_name(0)))
            forced.append((at, [(rtype, payload) for rtype, payload, _ in pack_fact(step)]))
        elif isinstance(step, CheckDefined):
            append_reported(log, step)
        else:
            log.append(step)
    log.close()
    records = [(rtype, payload) for _, rtype, payload in m.open(segment_name(0)).recover()]
    for at, parts in reversed(forced):
        records[at:at] = parts
    return with_offsets(records)


def on_medium(records: list[tuple[int, bytes]]) -> list[tuple[int, int, bytes]]:
    """`.col` records as a medium's read() yields them: (offset, rtype, payload)."""
    file = MemoryMedium().open("wal/00000000000000000000.col")
    list(file.recover())
    for rtype, payload in records:
        file.append(rtype, payload)
    return list(file.read())


def _compacted(records: list[tuple[int, int, bytes]]) -> list[tuple[int, int, bytes]]:
    return on_medium(build(LOG, records[0][0], records).records)


def reseal(col: list[tuple[int, int, bytes]]) -> list[tuple[int, int, bytes]]:
    """`col` with offsets made contiguous again and COL_END's physical hash recomputed:
    damage that gets past the file's own integrity, to reach the checks behind it."""
    *body, (_, end_type, end) = col
    hasher = hashlib.sha256()
    out, offset = [], 0
    for _, rtype, payload in body:
        hash_record(hasher, offset, rtype, payload)
        out.append((offset, rtype, payload))
        offset += HEADER_SIZE + len(payload)
    return [*out, (offset, end_type, end[:-32] + hasher.digest())]


def _of(col: list[tuple[int, int, bytes]], rtype: int) -> list[tuple[int, int, bytes]]:
    return [r for r in col if r[1] == rtype]


def _read(
    col: list[tuple[int, int, bytes]], entry: BlockEntry
) -> tuple[int, list[int], list[float]]:
    """One block, as a selective read finds it: its record by offset, then its place in it."""
    [payload] = [p for offset, _, p in col if offset == entry.offset]
    return read_block(payload, entry.within, entry.length)


# --- lossless ---------------------------------------------------------------

_SERIES = st.integers(0, 4)
_TIMESTAMPS = st.integers(0, _U64 - 65)  # room to step up: see _in_time_order
_VALUES = st.floats() | st.integers(0, _U64 - 1).map(_bits)
_TEXT = st.text(max_size=6)
_SAMPLE_EVENTS = st.builds(sample_events, _SERIES, _TIMESTAMPS, _VALUES)
_DEFINITION_EVENTS = st.builds(
    lambda series, value, t, v: [
        SeriesDefined(SeriesId(series), Labels.of({"__name__": value})),
        *sample_events(series, t, v),
    ],
    _SERIES,
    st.text(min_size=1, max_size=6),
    _TIMESTAMPS,
    _VALUES,
)
_LEADER_EVENTS = st.builds(
    lambda leader, t, v: [ScrapingLeaderChanged("c", None, leader, t), *sample_events(0, t, v)],
    _TEXT,
    _TIMESTAMPS,
    _VALUES,
)
_FACTS = st.one_of(
    st.builds(DeliveryRestored, st.integers(0, 99)),
    st.builds(
        lambda start, at: RetentionForced(start, start + 10, "max_disk_bytes", at),
        st.integers(0, 99),
        st.integers(0, 99),
    ),
    st.builds(
        lambda at: CheckQuarantined("a@1", 0, None, ErrorValue("E", "boom"), at),
        st.integers(0, 99),
    ),
    st.builds(
        lambda lsn, state: Delivered(
            (
                Delivery(
                    NotificationName("a", "1", Labels.of({}), lsn),
                    state,
                    5,
                    (Receipt("r", "c", "t", "ref"),),
                ),
            )
        ),
        st.integers(0, 99),
        st.sampled_from([Alert.State.OK, Alert.State.FIRING]),
    ),
    st.builds(
        lambda ids: SeriesDropped(tuple(SeriesId(i) for i in sorted(ids)), DropReason.TTL, "", 7),
        st.sets(_SERIES, min_size=1),
    ),
)


def _in_time_order(steps: list[Any]) -> list[Any]:
    """`steps` with each series' sample times sorted and made strictly increasing,
    every sample where it was: what a store writes (its registry refuses a
    sample that isn't newer than its series' newest, OutOfOrderSample), and
    what a `.col` holds a block to (compacted.read_block). Times are drawn
    below 2**64 - 64, so 48 samples of one series can always step up by one."""
    times: dict[int, list[int]] = {}
    for step in steps:
        for events in step if isinstance(step, list) else ():
            for e in events:
                if isinstance(e, SampleAppended):
                    times.setdefault(e.series_id, []).append(e.sample.timestamp)
    for ts in times.values():
        ts.sort()
        for i in range(1, len(ts)):
            ts[i] = max(ts[i], ts[i - 1] + 1)
    left = {series_id: iter(ts) for series_id, ts in times.items()}

    def moved(e: DomainEvent) -> DomainEvent:
        if not isinstance(e, SampleAppended):
            return e
        return SampleAppended(e.series_id, Sample(next(left[e.series_id]), e.sample.value))

    return [
        [[moved(e) for e in events] for events in step] if isinstance(step, list) else step
        for step in steps
    ]


_STEPS = st.lists(
    st.lists(_SAMPLE_EVENTS | _DEFINITION_EVENTS | _LEADER_EVENTS, min_size=1, max_size=6) | _FACTS,
    min_size=1,
    max_size=8,
).map(_in_time_order)


@settings(deadline=None, max_examples=60)
@given(_STEPS)
def test_expand_rebuilds_every_record(steps: list[Any]) -> None:
    records = closed_segment(steps)
    col = _compacted(records)
    assert list(expand(col)) == records
    assert is_complete(col)


def test_floats_survive() -> None:
    odd = [
        _bits(0x7FF0000000000002),  # Prometheus' staleness marker: a NaN with a payload
        _bits(0x7FF8000000000001),
        _bits(0xFFF8000000000000),  # a negative NaN
        float("inf"),
        float("-inf"),
        -0.0,
        0.0,
        5e-324,  # the smallest subnormal
        2.2250738585072009e-308,  # the largest subnormal
        1.5,
    ]
    records = closed_segment([[sample_events(0, t, v) for t, v in enumerate(odd)]])
    col = _compacted(records)
    assert list(expand(col)) == records
    [entry] = read_index(col).blocks
    _, _, values = _read(col, entry)
    assert [struct.pack("<d", v) for v in values] == [struct.pack("<d", v) for v in odd]


def test_a_segment_without_samples() -> None:
    records = closed_segment([DeliveryRestored(3), RetentionForced(0, 9, "x", 4)])
    col = _compacted(records)
    assert list(expand(col)) == records
    assert _of(col, RecordType.COL_BLOCK) == []
    index = read_index(col)
    assert (index.blocks, index.min_ts, index.max_ts) == ((), None, None)
    end = records[-1][0] + HEADER_SIZE + len(records[-1][2])
    assert (index.log_id, index.start, index.end) == (LOG, 0, end)


def test_a_segment_of_only_its_head() -> None:
    # Not one a roll leaves (a roll needs events), but the builder takes it.
    m = MemoryMedium()
    log = LogWriter(m, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.finish_recovery()
    records = list(m.open(segment_name(0), 0).recover())
    col = _compacted(records)
    assert list(expand(col)) == records
    assert [r[1] for r in col] == [
        RecordType.COL_HEADER,
        *(r[1] for r in records),
        RecordType.COL_END,
    ]


def test_a_series_with_one_sample() -> None:
    records = closed_segment([[defined(3)]])
    col = _compacted(records)
    assert list(expand(col)) == records
    [entry] = read_index(col).blocks
    assert (entry.series_id, entry.count, entry.min_ts, entry.max_ts) == (3, 1, 1, 1)
    assert (entry.min_value, entry.max_value) == (1.0, 1.0)
    [(offset, _, block)] = _of(col, RecordType.COL_BLOCK)
    assert (entry.offset, entry.within, entry.length) == (offset, 0, len(block))
    assert _read(col, entry) == (3, [1], [1.0])


def test_extreme_timestamps() -> None:
    # A WAL timestamp is a u64; the column codec's are int64. Both ends of
    # both ranges, and the boundary where one wraps into the other.
    extremes = [0, 2**63 - 1, 2**63, _U64 - 1]
    records = closed_segment([[sample_events(0, t, 1.0) for t in extremes]])
    col = _compacted(records)
    assert list(expand(col)) == records
    [(offset, _, _)] = _of(col, RecordType.COL_BLOCK)
    [entry] = read_index(col).blocks
    assert _read(col, entry) == (0, extremes, [1.0] * 4)
    assert (entry.offset, entry.min_ts, entry.max_ts) == (offset, 0, _U64 - 1)
    assert (read_index(col).min_ts, read_index(col).max_ts) == (0, _U64 - 1)


def test_values_all_nan_have_a_nan_range() -> None:
    stale = _bits(0x7FF0000000000002)
    records = closed_segment(
        [[sample_events(0, 1, stale), sample_events(0, 2, 2.0), sample_events(0, 3, 0.5)]]
    )
    [entry] = read_index(_compacted(records)).blocks
    assert (entry.min_value, entry.max_value) == (0.5, 2.0)  # NaN is left out
    records = closed_segment([[sample_events(0, 1, float("nan"))]])
    [entry] = read_index(_compacted(records)).blocks
    assert entry.min_value != entry.min_value
    assert entry.max_value != entry.max_value


# --- bounds -----------------------------------------------------------------


def _busy(
    count: int, value: Callable[[int], float] = lambda t: t * 0.5
) -> list[tuple[int, int, bytes]]:
    batches = [
        [sample_events(0, 15_000 * t, value(t)) for t in range(start, min(start + 1000, count))]
        for start in range(0, count, 1000)
    ]
    return closed_segment(batches)


def test_busy_series_spans_blocks() -> None:
    records = _busy(20_000)
    col = _compacted(records)
    assert list(expand(col)) == records
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)
    entries = read_index(col).blocks
    assert len(entries) >= 5
    # Packed: a regular series' blocks are small, so they share records.
    assert len(_of(col, RecordType.COL_BLOCK)) < len(entries)
    assert all(_read(col, e)[1][0] == e.min_ts for e in entries)
    assert all(e.count <= MAX_BLOCK_SAMPLES for e in entries)
    assert sum(e.count for e in entries) == 20_000
    assert all(a.max_ts < b.min_ts for a, b in itertools.pairwise(entries))


def test_a_block_too_big_for_a_record_is_halved() -> None:
    # Random bits compress to nothing: 4096 random values (8 bytes raw each)
    # at random times (about 10 bytes of varint each) are over 64 KiB.
    rng = random.Random(7)
    count = 2 * MAX_BLOCK_SAMPLES
    # Sorted: a series' times strictly increase (read_block refuses a block
    # whose don't); random gaps of about 2**51 still cost 8 bytes each.
    times = sorted({rng.getrandbits(64) for _ in range(count)})
    assert len(times) == count
    samples = [sample_events(0, t, _bits(rng.getrandbits(64))) for t in times]
    records = closed_segment([samples[at : at + 1000] for at in range(0, count, 1000)])
    col = _compacted(records)
    assert list(expand(col)) == records
    counts = [e.count for e in read_index(col).blocks]
    assert max(counts) < MAX_BLOCK_SAMPLES
    assert sum(counts) == count
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)


def test_many_series_pack_into_few_records() -> None:
    records = closed_segment(
        [[defined(i) for i in range(5_000)]]
        + [[sample_events(i, t, t * 0.25 + i) for i in range(5_000)] for t in range(2, 11)]
    )
    col = _compacted(records)
    assert list(expand(col)) == records
    entries = read_index(col).blocks
    assert len(entries) == 5_000
    assert {e.count for e in entries} == {10}
    block_bytes = sum(e.length for e in entries)
    packed = _of(col, RecordType.COL_BLOCK)
    assert len(packed) <= -(-block_bytes // COL_RECORD_TARGET) + 1
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)


def test_reads_one_block_without_its_neighbours(monkeypatch: pytest.MonkeyPatch) -> None:
    records = closed_segment([[defined(i) for i in range(50)]])
    col = _compacted(records)
    entries = read_index(col).blocks
    assert len({e.offset for e in entries}) == 1  # all 50 in one record
    decoded: list[tuple[bytes, int | None]] = []
    real = column_codec.decode_block
    monkeypatch.setattr(
        compacted,
        "decode_block",
        spy(real, lambda payload, max_count=None: decoded.append((payload, max_count))),
    )
    assert _read(col, entries[17]) == (17, [1], [1.0])
    assert len(decoded) == 1


def test_streams_fill_their_records() -> None:
    # A stream is one zstd frame cut into records of COL_RECORD_TARGET bytes,
    # the last one shorter: as few records (and syncs) as its size allows.
    # Random values, so the index's value ranges don't compress away: its
    # stream then needs several records.
    rng = random.Random(3)
    records = closed_segment(
        [[[*defined(i)[:1], *sample_events(i, 1, rng.random())] for i in range(20_000)]]
    )
    col = _compacted(records)
    for rtype in _STREAMS:
        sizes = [len(p) for _, t, p in col if t == rtype]
        assert all(size == COL_RECORD_TARGET for size in sizes[:-1])
        assert sizes[-1] > 0
    index = [p for _, t, p in col if t == RecordType.COL_INDEX]
    assert len(index) > 1
    assert zstd.decompress(b"".join(index)) == compacted.encode_index(read_index(col).blocks)
    # An empty stream has no record at all: a segment without samples has no index.
    col = _compacted(closed_segment([DeliveryRestored(3)]))
    assert _of(col, RecordType.COL_INDEX) == []


def test_index_many_series() -> None:
    # Random values, so the index's value ranges don't compress away: its
    # stream then needs more than one record.
    rng = random.Random(5)
    records = closed_segment(
        [[[*defined(i)[:1], *sample_events(i, 1, rng.random())] for i in range(20_000)]]
    )
    col = _compacted(records)
    assert list(expand(col)) == records
    assert len(_of(col, RecordType.COL_INDEX)) > 1
    index = read_index(col)
    assert [e.series_id for e in index.blocks] == list(range(20_000))
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)


def test_snapshot_reads_through_segment_reader() -> None:
    m = MemoryMedium()
    check = Check("hot", {"__name__": "cpu"}, threshold=3)
    with open_test_store(m, [check], segment_size=64) as s:
        for t in range(1, 6):
            s.append({"__name__": "cpu"}, t, float(t))
        _, closed, following, *_ = writer_of(s).segments()
    records = list(m.open(closed.name, closed.start).recover())
    header = decode_segment_header(records[0][1], records[0][2])
    col = on_medium(build(header.log_id, closed.start, records).records)
    wal, compact = SegmentReader(records), SegmentReader(col[1:])
    assert wal.read_head()
    assert compact.read_head()
    assert compact.header == wal.header
    assert compact.snapshot == wal.snapshot
    assert wal.snapshot is not None
    assert len(wal.snapshot) >= 1
    # The chain hash in the header is what the next segment's PREV_HASH holds.
    first = next(m.open(following.name, following.start).recover())
    assert read_index(col).chain_hash == decode_segment_header(first[1], first[2]).prev_hash
    assert read_index(col).prev_hash == header.prev_hash


# --- the builder's check, and refusals --------------------------------------


def test_build_refuses_a_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    records = closed_segment([[defined(0)]])
    real = compacted.expand
    monkeypatch.setattr(compacted, "expand", lambda col: list(real(col))[:-1])
    with pytest.raises(CompactionFailed):
        build(LOG, 0, records)


def test_build_refuses_a_segment_of_another_log_or_start() -> None:
    records = closed_segment([[defined(0)]])
    with pytest.raises(ValueError, match="log"):
        build(bytes(16), 0, records)
    with pytest.raises(ValueError, match="start"):
        build(LOG, 5, records)


@pytest.mark.parametrize(
    "damage",
    ["no end", "physical hash", "block byte", "resealed block byte", "chain hash"],
)
def test_expand_refuses(
    damage: Literal["no end", "physical hash", "block byte", "resealed block byte", "chain hash"],
) -> None:
    records = closed_segment([[defined(0), defined(1), sample_events(0, 2, 2.5)]])
    col = _compacted(records)
    match damage:
        case "no end":
            col = col[:-1]
        case "physical hash":
            offset, rtype, payload = col[-1]
            col[-1] = (offset, rtype, payload[:-1] + bytes([payload[-1] ^ 1]))
        case "block byte" | "resealed block byte":
            [i] = [i for i, r in enumerate(col) if r[1] == RecordType.COL_BLOCK][:1]
            offset, rtype, payload = col[i]
            col[i] = (offset, rtype, payload[:-1] + bytes([payload[-1] ^ 1]))
            if damage.startswith("resealed"):
                col = reseal(col)
        case "chain hash":
            offset, rtype, payload = col[0]
            col[0] = (offset, rtype, payload[:-1] + bytes([payload[-1] ^ 1]))
            col = reseal(col)
    assert is_complete(col) == (damage != "no end")
    with pytest.raises(WALCorrupted):
        list(expand(col))


def test_build_refuses_what_its_own_reader_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_col: object) -> NoReturn:
        raise WALCorrupted("no")

    monkeypatch.setattr(compacted, "expand", refuse)
    with pytest.raises(CompactionFailed, match="refused: no"):
        build(LOG, 0, closed_segment([[defined(0)]]))


def test_build_refuses_a_segment_without_its_head() -> None:
    records = closed_segment([[defined(0)]])
    with pytest.raises(WALCorrupted, match="begin with a header"):
        build(LOG, 0, records[1:])
    with pytest.raises(WALCorrupted, match="no snapshot end"):
        build(LOG, 0, records[:1])


# Forging: a `.col` taken apart into its sections, changed, and put together
# with a correct COL_END, so the damage reaches the check meant for it.
_STREAMS = (RecordType.COL_RECORDS, RecordType.COL_FRAME, RecordType.COL_INDEX)


# The writer's side of the format, written here from docs/adr/0040 and not
# taken from the builder, so a forged `.col` doesn't depend on its internals.


def with_offsets(parts: Iterable[tuple[int, bytes]]) -> list[tuple[int, int, bytes]]:
    """(offset, type, payload) as a record file from 0 assigns them on append."""
    out: list[tuple[int, int, bytes]] = []
    offset = 0
    for rtype, payload in parts:
        out.append((offset, rtype, payload))
        offset += HEADER_SIZE + len(payload)
    return out


def _pack(blocks: Iterable[bytes]) -> list[bytes]:
    """Blocks (heads included) into COL_BLOCK payloads as `build` packs them:
    greedily, in order, each payload as full as COL_RECORD_TARGET allows."""
    payloads: list[bytes] = []
    for block in blocks:
        if not payloads or len(payloads[-1]) + len(block) > COL_RECORD_TARGET:
            payloads.append(b"")
        payloads[-1] += block
    return payloads


def stream_records(rtype: int, stream: bytes) -> list[tuple[int, bytes]]:
    """A stream as `build` writes it: one zstd frame, cut every COL_RECORD_TARGET
    bytes; no record for an empty stream."""
    if not stream:
        return []
    frame = zstd.compress(stream)
    return [
        (rtype, frame[at : at + COL_RECORD_TARGET])
        for at in range(0, len(frame), COL_RECORD_TARGET)
    ]


def seal(
    parts: list[tuple[int, bytes]], index: tuple[int, int] | None = None
) -> list[tuple[int, int, bytes]]:
    """`.col` records from (type, payload) parts and a COL_END with the right
    physical hash; it points at the COL_INDEX records unless `index` says where."""
    col = with_offsets(parts)
    end = sum(HEADER_SIZE + len(p) for _, p in parts)
    runs = [r for r in col if r[1] == RecordType.COL_INDEX]
    index_offset, count = index or ((runs[0][0] if runs else end), len(runs))
    hasher = hashlib.sha256()
    for record in col:
        hash_record(hasher, *record)
    return on_medium(
        [*parts, (RecordType.COL_END, struct.pack("<QI32s", index_offset, count, hasher.digest()))]
    )


def _stream(parts: list[tuple[int, bytes]], rtype: int) -> bytes:
    payloads = b"".join(p for t, p in parts if t == rtype)
    return zstd.decompress(payloads) if payloads else b""


def sections(
    col: list[tuple[int, int, bytes]],
) -> tuple[list[tuple[int, bytes]], list[bytes], dict[int, bytes]]:
    """(head records, framed blocks, streams): the blocks unpacked, one bytes each."""
    parts = [(rtype, payload) for _, rtype, payload in col[:-1]]
    head = [r for r in parts if r[0] not in (RecordType.COL_BLOCK, *_STREAMS)]
    blocks = [
        p[within : within + length]
        for t, p in parts
        if t == RecordType.COL_BLOCK
        for within, length in compacted.framed_blocks(p)
    ]
    return head, blocks, {t: _stream(parts, t) for t in _STREAMS}


def _framed(series_id: int, block: bytes) -> bytes:
    return struct.pack("<QI", series_id, len(block)) + block


def assemble(
    head: list[tuple[int, bytes]],
    blocks: list[bytes],
    streams: dict[int, bytes],
    index: tuple[int, int] | None = None,
    packed: list[bytes] | None = None,
) -> list[tuple[int, int, bytes]]:
    """A `.col` from sections; blocks packed as `build` packs them unless `packed`
    gives the COL_BLOCK payloads."""
    packed = _pack(blocks) if packed is None else packed
    parts = [*head, *((RecordType.COL_BLOCK, p) for p in packed)]
    for rtype in _STREAMS:
        parts += stream_records(rtype, streams[rtype])
    return seal(parts, index)


def _header(head: list[tuple[int, bytes]], **changes: Any) -> list[tuple[int, bytes]]:
    version, *fields = struct.unpack("<B16sQQ32s32s", head[0][1])
    named = dict(zip(["log_id", "start", "end", "prev_hash", "chain_hash"], fields, strict=True))
    named.update(changes)
    payload = struct.pack(
        "<B16sQQ32s32s", changes.get("version", version), *list(named.values())[:5]
    )
    return [(RecordType.COL_HEADER, payload), *head[1:]]


def _forged(how: str) -> tuple[list[Any], str]:
    """A forged `.col` and what expand says about it."""
    # Series 0 and 1, each defined, then one more sample of 0: two blocks,
    # two definitions in RECORDS, one EVENTS record in the frame.
    col = _compacted(closed_segment([[defined(0), defined(1), sample_events(0, 2, 2.5)]]))
    head, blocks, streams = sections(col)
    records, frame = streams[RecordType.COL_RECORDS], streams[RecordType.COL_FRAME]
    index_offset, count, _ = struct.unpack("<QI32s", col[-1][2])
    match how:
        case "short header":
            return assemble([(RecordType.COL_HEADER, b"x"), *head[1:]], blocks, streams), "begin"
        case "version":
            return assemble(_header(head, version=2), blocks, streams), "version 2"
        case "bad end":
            # Its size is checked before its hash: a hash it doesn't hold
            # whole can't be compared.
            return [
                *seal([(t, p) for _, t, p in col[:-1]])[:-1],
                (col[-1][0], RecordType.COL_END, col[-1][2] + b"x"),
            ], "bad .col end"
        case "index count":
            return assemble(head, blocks, streams, (index_offset, 10**6)), "index records of"
        case "index offset":
            return assemble(head, blocks, streams, (index_offset + 1, count)), "no index"
        case "part of the index":
            return assemble(head, blocks, streams, (col[-1][0], 0)), "part of its index"
        case "gap":
            return [col[0], (col[1][0] + 1, *col[1][1:]), *col[2:]], "expected at"
        case "end offset":
            return [*col[:-1], (col[-1][0] + 1, *col[-1][1:])], "end at"
        case "out of place":
            parts = [(t, p) for _, t, p in col[:-1]]
            return seal([*parts, (RecordType.COL_BLOCK, blocks[0])]), "out of place"
        case "empty block":
            empty = _framed(0, encode_block([], []))
            return assemble(head, [empty, *blocks], streams), "block of 0 samples"
        case "packed apart":
            # Two blocks that fit one record, each in a record of its own.
            assert len(blocks) == 2
            return assemble(head, blocks, streams, packed=blocks), "packed apart"
        case "empty block record":
            packed = [b"", *_pack(blocks)]
            return assemble(head, blocks, streams, packed=packed), "holds no block"
        case "block past its record":
            longer = blocks[0][:8] + struct.pack("<I", 10**6) + blocks[0][12:]
            return assemble(head, [longer, blocks[1]], streams), "runs past its record"
        case "block head cut":
            return assemble(head, blocks, streams, packed=[b"".join(blocks) + b"abc"]), (
                "runs past its record"
            )
        case "series order":
            return assemble(head, blocks[::-1], streams), "series order"
        case "index":
            streams[RecordType.COL_INDEX] = streams[RecordType.COL_INDEX][:-1] + b"\x01"
            return assemble(head, blocks, streams), "not its blocks'"
        case "empty stream record":
            parts = [(t, p) for _, t, p in col[:-1]]
            return seal([*parts, (RecordType.COL_INDEX, b"")]), "wrong size"
        case "short stream record":
            parts = [(t, p) for _, t, p in col[:-1] if t != RecordType.COL_FRAME]
            at = next(i for i, (t, _) in enumerate(parts) if t == RecordType.COL_INDEX)
            whole = zstd.compress(frame)
            halves = [(RecordType.COL_FRAME, whole[:1]), (RecordType.COL_FRAME, whole[1:])]
            return seal([*parts[:at], *halves, *parts[at:]]), "wrong size"
        case "item past its stream":
            streams[RecordType.COL_RECORDS] = records[:-1]  # the last item, cut
            return assemble(head, blocks, streams), "runs past its stream"
        case "item unused":
            streams[RecordType.COL_RECORDS] = records + b"\x01x"
            return assemble(head, blocks, streams), "no record holds"
        case "item is a sample":
            sample = LogWriter.encode(sample_events(0, 9, 1.0)).data
            first = records[0] + 1
            streams[RecordType.COL_RECORDS] = bytes([len(sample)]) + sample + records[first:]
            return assemble(head, blocks, streams), "not one non-sample"
        case "no entries":
            streams[RecordType.COL_FRAME] = frame + bytes([RecordType.EVENTS, 0])
            return assemble(head, blocks, streams), "no entries"
        case "no series":
            streams[RecordType.COL_FRAME] = frame + bytes([RecordType.EVENTS, 1, 9])
            return assemble(head, blocks, streams), "series 9 of 2"
        case "past a series":
            streams[RecordType.COL_FRAME] = frame + bytes([RecordType.EVENTS, 1, 2])
            return assemble(head, blocks, streams), "past series 1"
        case "samples unused":
            assert frame[-1] == 1  # the last entry: the sample of series 0
            streams[RecordType.COL_FRAME] = bytes([frame[0], frame[1] - 1]) + frame[2:-1]
            return assemble(head, blocks, streams), "samples in the .col no record holds"
        case "another prev hash":
            return assemble(
                _header(head, prev_hash=bytes([1]) * 32), blocks, streams
            ), "not its segment"
        case "another end":
            end = struct.unpack("<B16sQQ32s32s", head[0][1])[3]
            return assemble(_header(head, end=end + 1), blocks, streams), "header says"
        case "end before the records do":
            end = struct.unpack("<B16sQQ32s32s", head[0][1])[3]
            return assemble(_header(head, end=end - 1), blocks, streams), "past its header's end"
        case "start near 2**64":
            # A segment whose LSNs would pass 2**64: START near it in both
            # headers, every hash but the chain right.
            _, _, _, end, *_ = struct.unpack("<B16sQQ32s32s", head[0][1])
            start = _U64 - 1 - end + 5  # the records end 5 bytes past 2**64 - 1
            segment = decode_segment_header(head[1][0], head[1][1])
            header = encode_segment_header(dataclasses.replace(segment, start=start))
            head = [head[0], (RecordType.SEGMENT_HEADER, header), *head[2:]]
            return assemble(_header(head, start=start, end=_U64 - 1), blocks, streams), (
                "past its header's end"
            )
        case "span over MAX_COL_SPAN":
            start = struct.unpack("<B16sQQ32s32s", head[0][1])[2]
            spanning = _header(head, end=start + MAX_COL_SPAN + 1)
            return assemble(spanning, blocks, streams), f"spans {MAX_COL_SPAN + 1} bytes"
        case "end before start":
            end = struct.unpack("<B16sQQ32s32s", head[0][1])[3]
            return assemble(_header(head, start=end + 1), blocks, streams), "before it starts"
        case _:
            raise AssertionError(how)


@pytest.mark.parametrize(
    "how",
    [
        "short header",
        "version",
        "bad end",
        "index count",
        "index offset",
        "part of the index",
        "gap",
        "end offset",
        "out of place",
        "empty block",
        "series order",
        "index",
        "packed apart",
        "empty block record",
        "block past its record",
        "block head cut",
        "empty stream record",
        "short stream record",
        "item past its stream",
        "item unused",
        "item is a sample",
        "no entries",
        "no series",
        "past a series",
        "samples unused",
        "another prev hash",
        "another end",
        "end before the records do",
        "start near 2**64",
        "end before start",
        "span over MAX_COL_SPAN",
    ],
)
def test_expand_refuses_a_forged_col(how: str) -> None:
    col, says = _forged(how)
    with pytest.raises(WALCorrupted, match=says):
        list(expand(col))


@pytest.mark.parametrize("rtype", _STREAMS)
def test_expand_refuses_a_stream_record_of_an_empty_stream(rtype: RecordType) -> None:
    # A segment of only its head has no RECORDS, FRAME or INDEX: `build`
    # writes no record for them. One holding a valid frame of nothing is a
    # second encoding of that segment.
    m = MemoryMedium()
    log = LogWriter(m, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.finish_recovery()
    col = _compacted(list(m.open(segment_name(0), 0).recover()))
    head, blocks, streams = sections(col)
    assert blocks == []
    assert not any(streams.values())
    parts = [*head, (rtype, zstd.compress(b""))]
    with pytest.raises(WALCorrupted, match="for an empty stream"):
        list(expand(seal(parts)))


def test_build_refuses_a_segment_longer_than_a_col_may_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records = closed_segment([[defined(0)]])
    monkeypatch.setattr(compacted, "MAX_COL_SPAN", 100)
    with pytest.raises(CompactionFailed, match="over MAX_COL_SPAN 100"):
        build(LOG, 0, records)


def test_expand_refuses_a_record_too_big_to_be_one() -> None:
    # 3000 samples of one series, in three EVENTS records; a frame that puts
    # them all in one asks for a record of 75,000 bytes (25 per sample).
    col = _compacted(_busy(3000))
    head, blocks, streams = sections(col)
    streams[RecordType.COL_FRAME] = bytes([RecordType.EVENTS]) + varint(3000) + b"\x01" * 3000
    with pytest.raises(WALCorrupted, match="rebuilt record of 75000"):
        list(expand(assemble(head, blocks, streams)))


def test_read_index_refuses() -> None:
    col = _compacted(closed_segment([[defined(0)]]))
    with pytest.raises(WALCorrupted, match="unfinished"):
        read_index(col[:-1])
    head, blocks, streams = sections(col)
    streams[RecordType.COL_INDEX] += b"x"
    with pytest.raises(WALCorrupted, match="whole entries"):
        read_index(assemble(head, blocks, streams))
    [entry] = read_index(col).blocks
    [(_, _, payload)] = _of(col, RecordType.COL_BLOCK)
    with pytest.raises(WALCorrupted, match="not a block of its record"):
        read_block(payload, entry.within + 1, entry.length)
    with pytest.raises(WALCorrupted, match="not a block of its record"):
        read_block(payload, entry.within, entry.length + 1)
    with pytest.raises(WALCorrupted, match="not a block of its record"):
        read_block(payload[:5], 0, 5)


# --- ratio ------------------------------------------------------------------


def test_ratio() -> None:
    # A 15 s scrape of 100 gauges for 1000 scrapes: one batch per scrape.
    rng = random.Random(15)
    level = [rng.uniform(10, 90) for _ in range(100)]
    batches = []
    for scrape in range(1000):
        t = 1_700_000_000_000 + 15_000 * scrape
        batch = []
        for series in range(100):
            level[series] += rng.uniform(-0.5, 0.5)
            event = sample_events(series, t, round(level[series], 2))
            if scrape == 0:
                labels = Labels.of({"__name__": "gauge", "i": str(series)})
                event = [SeriesDefined(SeriesId(series), labels), *event]
            batch.append(event)
        batches.append(batch)
    records = closed_segment(batches)
    col = _compacted(records)
    assert list(expand(col)) == records
    wal = sum(HEADER_SIZE + len(p) for _, _, p in records) / 100_000
    compact = sum(HEADER_SIZE + len(p) for _, _, p in col) / 100_000
    blocks = len(_of(col, RecordType.COL_BLOCK))
    print(f"\nWAL {wal:.2f} B/sample, .col {compact:.3f} B/sample, {blocks} COL_BLOCK records")
    assert wal > 25
    assert compact < 3


@pytest.mark.parametrize(
    ("built_at", "read_at", "series"), [(16 << 10, None, 5_000), (None, 16 << 10, 20_000)]
)
def test_col_record_target_is_part_of_the_format(
    monkeypatch: pytest.MonkeyPatch, built_at: int | None, read_at: int | None, series: int
) -> None:
    # COL_RECORD_TARGET is not a tuning knob: a stream is one zstd frame cut
    # every COL_RECORD_TARGET bytes, and `expand` holds a file to that one cut
    # (every stream record but the last exactly that long), and to the
    # greedy packing of blocks under it. So a `.col` written under one value
    # is refused (WALCorrupted, a start that exits 65) under another, in
    # either direction, as soon as one of its streams spans two records.
    # Changing the value is a change of the on-disk format: a FORMAT_VERSION
    # bump, with readers for both, or a migration (docs/adr/0040, "Packed
    # records"). None: the format's value.
    records = closed_segment(
        [[defined(i) for i in range(series)]]
        + [[sample_events(i, t, t * 0.25 + i) for i in range(series)] for t in range(2, 4)]
    )
    if built_at is not None:
        monkeypatch.setattr(compacted, "COL_RECORD_TARGET", built_at)
    col = _compacted(records)
    monkeypatch.setattr(compacted, "COL_RECORD_TARGET", read_at or COL_RECORD_TARGET)
    with pytest.raises(WALCorrupted, match="stream record of the wrong size"):
        list(expand(col))


# --- a block's times strictly increase --------------------------------------
#
# A series' samples are in time order, strictly (the registry refuses one
# that isn't newer than its series' newest, OutOfOrderSample), so a block
# `build` writes holds strictly increasing times, and a series' blocks follow
# each other in time. A block whose first and last times and count match
# its index entry, but whose times in between repeat or go back, is a
# forgery (its CRCs and physical hash made right again): every reader of a
# block refuses it, so a range read can't return a sample twice or out of
# order, and expand says what is wrong before the chain hash would.


def _with_block_times(times: list[int]) -> list[tuple[int, int, bytes]]:
    """The one-series `.col` of samples at 1..11, its block replaced by one at
    `times` (values t / 10), its index entry and physical hash made right."""
    col = _compacted(closed_segment([[sample_events(0, t, t / 10) for t in range(1, 12)]]))
    head, _, streams = sections(col)
    values = [t / 10 for t in times]
    framed = _framed(0, encode_block(times, values))
    offset = sum(HEADER_SIZE + len(p) for _, p in head)
    entry = compacted.block_entry(0, (offset, 0, len(framed)), times, values)
    streams[RecordType.COL_INDEX] = compacted.encode_index([entry])
    return assemble(head, [framed], streams)


@pytest.mark.parametrize(
    "times",
    [
        [1, 2, 3, 4, 5, 5, 5, 5, 7, 9, 11],  # repeated: a sample twice
        [1, 9, 3, 4, 5, 6, 7, 8, 2, 10, 11],  # disordered, same first and last
    ],
)
def test_every_reader_refuses_a_block_whose_times_do_not_strictly_increase(
    times: list[int],
) -> None:
    col = _with_block_times(times)
    [entry] = read_index(col).blocks
    assert (entry.count, entry.min_ts, entry.max_ts) == (11, 1, 11)  # the entry agrees
    with pytest.raises(WALCorrupted, match="times do not increase"):
        _read(col, entry)
    with pytest.raises(WALCorrupted, match="times do not increase"):
        list(expand(col))
    file = MemoryMedium().open("wal/00000000000000000000.col")
    list(file.recover())
    for _, rtype, payload in col:
        file.append(rtype, payload)
    index = compacted.read_tail(file.read, file.end)
    with pytest.raises(WALCorrupted, match="times do not increase"):
        list(compacted.select(index.blocks, file.read, {0}, 0, 2**64))


def test_expand_refuses_a_series_whose_blocks_overlap_in_time() -> None:
    # Each block increasing on its own, the second starting at the first's
    # last time: the index derived from them is in the wrong order, which
    # read_tail refuses too (compacted._check_index_order).
    col = _compacted(closed_segment([[sample_events(0, t, t / 10) for t in range(1, 12)]]))
    head, _, streams = sections(col)
    parts = ([1, 2, 3, 4, 5, 6], [6, 7, 8, 9, 10])
    framed = [_framed(0, encode_block(ts, [t / 10 for t in ts])) for ts in parts]
    offset = sum(HEADER_SIZE + len(p) for _, p in head)
    entries = [
        compacted.block_entry(0, (offset, 0, len(framed[0])), parts[0], [t / 10 for t in parts[0]]),
        compacted.block_entry(
            0, (offset, len(framed[0]), len(framed[1])), parts[1], [t / 10 for t in parts[1]]
        ),
    ]
    streams[RecordType.COL_INDEX] = compacted.encode_index(entries)
    with pytest.raises(WALCorrupted, match="index is out of order"):
        list(expand(assemble(head, framed, streams)))


# --- a range read holds a block's record to its framing ---------------------
#
# expand reads a COL_BLOCK record as blocks that fill it, head to head
# (compacted.framed_blocks), and the index as exactly those blocks. A range
# read decodes only the blocks it picks, but holds the record it reads them
# from to the same framing, and an entry to one of its blocks: what it
# returns is correct data. It can still succeed on a file a full read
# refuses (a sibling block that doesn't decode, damage in records it never
# reads): the full read finds that. Both files below have every CRC and the
# physical hash made right.


def _range_read(
    col: list[tuple[int, int, bytes]],
    series_ids: Collection[int],
    start_ts: int = 0,
    end_ts: int = 2**64,
) -> list[tuple[int, int, float]]:
    file = MemoryMedium().open("wal/00000000000000000000.col")
    list(file.recover())
    for _, rtype, payload in col:
        file.append(rtype, payload)
    index = compacted.read_tail(file.read, file.end)
    return list(compacted.select(index.blocks, file.read, series_ids, start_ts, end_ts))


def test_a_range_read_refuses_a_block_record_with_bytes_past_its_last_block() -> None:
    # Series 0 and 1, one block each, in one record; the record cut one byte
    # into the second block, index left as written. Series 0's block is
    # whole and its entry right: a read that checked only that block would
    # return its samples from a record expand refuses. Found by the fuzz
    # (test_a_damaged_col_reads_selectively_exactly_or_is_corruption).
    col = _compacted(closed_segment([[defined(0), defined(1), sample_events(0, 2, 2.5)]]))
    head, blocks, streams = sections(col)
    cut = assemble(head, blocks, streams, packed=[blocks[0] + blocks[1][:1]])
    with pytest.raises(WALCorrupted, match="a block runs past its record"):
        list(expand(cut))
    with pytest.raises(WALCorrupted, match="a block runs past its record"):
        _range_read(cut, {0})


def test_a_range_read_refuses_an_index_entry_inside_a_block() -> None:
    # A record of one block whose bytes are a whole block of their own, and
    # an index entry naming that inner one: its head agrees with the entry
    # and it decodes, but it is no block of the record's framing.
    col = _compacted(closed_segment([[sample_events(0, t, t / 10) for t in range(1, 12)]]))
    head, _, streams = sections(col)
    times = list(range(1, 12))
    values = [t / 10 for t in times]
    inner = _framed(0, encode_block(times, values))
    offset = sum(HEADER_SIZE + len(p) for _, p in head)
    entry = compacted.block_entry(0, (offset, 12, len(inner)), times, values)
    streams[RecordType.COL_INDEX] = compacted.encode_index([entry])
    nested = assemble(head, [_framed(0, inner)], streams)
    with pytest.raises(WALCorrupted, match="zstd frame in a column block"):
        list(expand(nested))
    with pytest.raises(WALCorrupted, match="names no block of its record"):
        _range_read(nested, {0})


# --- skim: what deleting a `.col` needs, no block decoded --------------------
#
# Retention deletes whole segments, and the log's delete needs two things of
# the one it deletes: each series' newest sample time (what the store trims
# from memory) and the events that are not samples (its catalog check). A
# `.col` gives both without decoding a block: the newest times from its
# index, the rest from RECORDS and FRAME. The differential: on every segment,
# what `skim` says equals what a full `expand` says.


def expanded_answer(records: list[tuple[int, int, bytes]]) -> list[Any]:
    """The non-sample events, from the records."""
    others: list[Any] = []
    for lsn, rtype, payload in records:
        if rtype in (RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END):
            continue
        others.extend(
            entry
            for entry in decode_record(lsn, rtype, payload)
            if not isinstance(entry.event, SampleAppended)
        )
    return others


def _skims_as_it_expands(records: list[tuple[int, int, bytes]]) -> None:
    assert compacted.skim(_compacted(records)).events == expanded_answer(records)


@settings(deadline=None, max_examples=60)
@given(_STEPS)
def test_skim_says_what_expand_says(steps: list[Any]) -> None:
    _skims_as_it_expands(closed_segment(steps))


@settings(deadline=None, max_examples=40)
@given(_STEPS, st.integers(1, 3))
def test_skim_says_what_expand_says_with_many_blocks_per_series(
    steps: list[Any], block: int
) -> None:
    # Blocks of 1 to 3 samples: every busy series in several blocks, so the
    # index names a series more than once (the FRAME's codes count each once).
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(compacted, "MAX_BLOCK_SAMPLES", block)
        records = closed_segment(steps)
        _skims_as_it_expands(records)


def test_skim_of_a_busy_series_in_several_blocks() -> None:
    records = _busy(20_000)
    col = _compacted(records)
    assert len(read_index(col).blocks) >= 5
    assert compacted.skim(col).events == expanded_answer(records)


def test_skim_decodes_no_block(monkeypatch: pytest.MonkeyPatch) -> None:
    col = _compacted(_busy(5_000))

    def refuse(*_: object) -> NoReturn:
        raise AssertionError("a block was decoded")

    monkeypatch.setattr(compacted, "read_block", refuse)
    monkeypatch.setattr(compacted, "decode_block", refuse)
    assert compacted.skim(col).events == expanded_answer(_busy(5_000))


@pytest.mark.parametrize(
    ("how", "says"),
    [
        ("bad end", "bad .col end"),
        ("gap", "expected at"),
        ("out of place", "out of place"),
        ("part of the index", "part of its index"),
        ("item past its stream", "runs past its stream"),
        ("item unused", "no record holds"),
        ("item is a sample", "not one non-sample"),
        ("no entries", "no entries"),
        ("no series", "series 9 of 2"),
        ("another prev hash", "not its segment"),
        ("another end", "header says"),
        ("end before the records do", "past its header's end"),
        ("start near 2**64", "past its header's end"),
        ("version", "version 2"),
    ],
)
def test_skim_refuses_what_it_reads(how: str, says: str) -> None:
    # The checks that need no block: the file's integrity (its records in
    # place, its physical hash), its layout, the index's order, RECORDS and
    # FRAME put back together at the segment's LSNs.
    col, _ = _forged(how)
    with pytest.raises(WALCorrupted, match=says):
        compacted.skim(col)


def test_skim_refuses_a_damaged_col_by_its_physical_hash() -> None:
    col = _compacted(_busy(3000))
    at = next(i for i, r in enumerate(col) if r[1] == RecordType.COL_BLOCK)
    offset, rtype, payload = col[at]
    col[at] = (offset, rtype, payload[:-1] + bytes([payload[-1] ^ 1]))
    with pytest.raises(WALCorrupted, match="physical hash"):
        compacted.skim(col)


def test_skim_refuses_an_index_out_of_order() -> None:
    col = _compacted(closed_segment([[defined(0), defined(1)]]))
    head, blocks, streams = sections(col)
    entries = list(read_index(col).blocks)
    streams[RecordType.COL_INDEX] = compacted.encode_index(entries[::-1])
    with pytest.raises(WALCorrupted, match="index is out of order"):
        compacted.skim(assemble(head, blocks, streams))


def test_skim_does_not_see_a_forged_block_body() -> None:
    # What it doesn't check, by design: a block it doesn't decode. Its times
    # repeat here, every hash but the chain made right; expand refuses it,
    # skim answers (a segment being deleted, the forged block with it).
    col = _with_block_times([1, 2, 3, 4, 5, 5, 5, 5, 7, 9, 11])
    with pytest.raises(WALCorrupted):
        list(compacted.expand(col))
    compacted.skim(col)


def test_skim_refuses_a_record_too_big_to_be_one() -> None:
    # As expand does (test_expand_refuses_a_record_too_big_to_be_one): a
    # frame that puts 3000 samples in one record asks for 75,000 bytes.
    col = _compacted(_busy(3000))
    head, blocks, streams = sections(col)
    streams[RecordType.COL_FRAME] = bytes([RecordType.EVENTS]) + varint(3000) + b"\x01" * 3000
    with pytest.raises(WALCorrupted, match="rebuilt record of 75000"):
        compacted.skim(assemble(head, blocks, streams))


# --- decisions: entries of their sample's record, carried by RECORDS ---------------
#
# A check's decisions (SeriesPhaseChanged, AlertChanged) are entries of the
# EVENTS record of the sample that caused them, each with BACK, the bytes
# back to that sample's entry (docs/adr/0049). In a `.col` they are items of
# RECORDS like any other non-sample entry, TYPE byte included, and FRAME
# says 0 for each. Read alone (event_log.decode_entry), each still names its
# cause: its own LSN less BACK. The segments are written by the log's own
# encoder (LogWriter.encode, the WAL's), never taken from a `.col`.

_V1, _V2 = "0123456789abcdef", "fedcba9876543210"
_P_OK, _P_PENDING, _P_FIRING, _P_RESOLVING = (
    SeriesPhase.OK,
    SeriesPhase.PENDING,
    SeriesPhase.FIRING,
    SeriesPhase.RESOLVING,
)
_DECISION = (SeriesPhaseChanged, AlertChanged)


def _fired(series: int, check: str = "cpu_high", version: str = _V1) -> SeriesPhaseChanged:
    return SeriesPhaseChanged(
        check, version, SeriesId(series), _P_PENDING, _P_FIRING, Window(980, 3)
    )


def _alert_fired(series: int, check: str = "cpu_high", version: str = _V1) -> AlertChanged:
    return AlertChanged(
        check, version, Labels.of({"dc": "x"}), SeriesId(series), Alert.State.OK, Alert.State.FIRING
    )


def _entered(series: int, check: str, version: str = _V1) -> SeriesPhaseChanged:
    return SeriesPhaseChanged(check, version, SeriesId(series), _P_OK, _P_PENDING, Window(1_000, 1))


# A closed segment's steps whose records hold decisions: several on one
# sample (two identities, one of them with its alert change), one after a
# definition's sample, a fact between, and the segment's last sample decided
# too.
DECIDED_STEPS = [
    [
        [
            SeriesDefined(SeriesId(0), Labels.of({"__name__": "s0"})),
            *sample_events(0, 1_000, 97.5),
            _fired(0),
            _alert_fired(0),
            _entered(0, "disk_full"),
        ],
        sample_events(1, 1_000, 1.0),
        [*sample_events(1, 1_010, 2.0), _entered(1, "cpu_high", _V2)],
    ],
    DeliveryRestored(5),
    [sample_events(0, 1_020, 3.0), [*sample_events(0, 1_030, 4.0), _fired(0, "zz")]],
]


def _decided_segment() -> list[tuple[int, int, bytes]]:
    return closed_segment(DECIDED_STEPS)


def decided_in(records: list[tuple[int, int, bytes]]) -> list[Any]:
    """Each decision of the segment's records with the LSN of the sample
    entry before it in its record: the WAL's own decoder, not a `.col`."""
    out = []
    for lsn, rtype, payload in records:
        if rtype != RecordType.EVENTS:
            continue
        sample = None
        for entry in decode_record(lsn, rtype, payload):
            if isinstance(entry.event, SampleAppended):
                sample = entry.lsn
            elif isinstance(entry.event, _DECISION):
                out.append((entry, sample))
    return out


def test_a_segment_with_decisions_expands_byte_for_byte() -> None:
    records = _decided_segment()
    decided = decided_in(records)
    assert len(decided) == 5  # the segment holds what the steps wrote
    col = _compacted(records)
    assert list(expand(col)) == records
    assert is_complete(col)
    # Each decision is one item of RECORDS, its TYPE byte included, as the
    # log writes it: TYPE, then the codec's entry with BACK to its sample.
    written = [
        bytes([3 if isinstance(r.event, SeriesPhaseChanged) else 4])
        + decision_codec.encode(r.event, r.lsn - sample)
        for r, sample in decided
    ]
    _, _, streams = sections(col)
    entries = [item for item, entry in stream_items(streams) if entry]
    assert [i for i in entries if i[0] in (3, 4)] == written


def stream_items(streams: dict[int, bytes]) -> list[tuple[bytes, bool]]:
    """RECORDS' items, each with whether it is an entry of an EVENTS record
    (FRAME's code 0) or a whole record's payload, read by the format's
    layout (compacted.py's docstring)."""
    stream, frame = streams[RecordType.COL_RECORDS], streams[RecordType.COL_FRAME]
    items, item_at, frame_at = [], 0, 0

    def take(*, entry: bool) -> None:
        nonlocal item_at
        length, item_at = read_varint(stream, item_at)
        items.append((stream[item_at : item_at + length], entry))
        item_at += length

    while frame_at < len(frame):
        rtype, frame_at = frame[frame_at], frame_at + 1
        if rtype != RecordType.EVENTS:
            take(entry=False)
            continue
        count, frame_at = read_varint(frame, frame_at)
        for _ in range(count):
            code, frame_at = read_varint(frame, frame_at)
            if code == 0:
                take(entry=True)
    assert item_at == len(stream)
    return items


def test_skim_yields_decisions_with_their_cause() -> None:
    records = _decided_segment()
    skimmed = compacted.skim(_compacted(records)).events
    decisions = [r for r in skimmed if isinstance(r.event, _DECISION)]
    # Each at its LSN, its cause the LSN of its sample's entry.
    assert decisions == [r for r, _ in decided_in(records)]
    assert [r.cause for r in decisions] == [sample for _, sample in decided_in(records)]
    assert all(r.cause is not None and r.cause < r.lsn for r in decisions)
    # And beside them, the rest of what the segment holds, as expand says it.
    assert skimmed == expanded_answer(records)


def test_a_col_refuses_a_decision_caused_before_the_log_s_start() -> None:
    # Read alone, a decision's cause is its LSN less BACK; one before LSN 0
    # names a sample no log holds. Forged in RECORDS, every hash but the
    # chain's made right: skim, which reads entries alone and checks no
    # chain, refuses it there.
    records = _decided_segment()
    col = _compacted(records)
    head, blocks, streams = sections(col)
    stream = streams[RecordType.COL_RECORDS]
    compacted.skim(assemble(head, blocks, streams))  # the control, reassembled, reads
    first, sample = decided_in(records)[0]
    assert first.lsn < 0xFFFF  # so a BACK of 0xFFFF lands before LSN 0
    item = bytes([3]) + decision_codec.encode(first.event, first.lsn - sample)
    forged = bytes([3]) + decision_codec.encode(first.event, 0xFFFF)
    assert stream.count(item) == 1
    streams[RecordType.COL_RECORDS] = stream.replace(item, forged)
    damaged = assemble(head, blocks, streams)
    with pytest.raises(WALCorrupted, match="before the log's start"):
        compacted.skim(damaged)
    with pytest.raises(WALCorrupted):
        list(expand(damaged))


# expand reads each decision at its real LSN, as skim does. The two forgeries
# below sit on either side of the one boundary an entry alone can check: a
# cause exactly at LSN 0 (the log's first byte, accepted) and one byte before
# it (refused). Every hash is made right, the chain's included, so nothing
# but the LSN expand gives the entry decides. An LSN off by any amount fails
# one side: too low refuses the first, too high accepts the second. Which
# decision is forged picks what the LSN must have counted before it: the
# first rides after a definition and its sample in one record; the last
# comes after a whole non-EVENTS record (DeliveryRestored) and a sample.


def _back_forged(
    records: list[tuple[int, int, bytes]], which: int, back: int
) -> tuple[list[tuple[int, int, bytes]], list[tuple[int, int, bytes]], Any]:
    """The segment's records with decision `which` given BACK `back`, and their
    `.col`: RECORDS and the chain hash forged alike, so the `.col` holds
    exactly the forged records."""
    entry, sample = decided_in(records)[which]
    kind = bytes([3 if isinstance(entry.event, SeriesPhaseChanged) else 4])
    item = kind + decision_codec.encode(entry.event, entry.lsn - sample)
    forged_item = kind + decision_codec.encode(entry.event, back)
    assert sum(p.count(item) for _, _, p in records) == 1
    forged = [(lsn, rtype, p.replace(item, forged_item)) for lsn, rtype, p in records]

    col = _compacted(records)
    head, blocks, streams = sections(col)
    assert streams[RecordType.COL_RECORDS].count(item) == 1
    streams[RecordType.COL_RECORDS] = streams[RecordType.COL_RECORDS].replace(item, forged_item)
    chain = hashlib.sha256()
    for record in forged:
        hash_record(chain, *record)
    return forged, assemble(_header(head, chain_hash=chain.digest()), blocks, streams), entry


def test_the_forged_chain_hash_is_the_one_build_writes() -> None:
    # The control for the forgeries: hashed the same way, the records as
    # written give the chain hash build put in the header.
    records = _decided_segment()
    head, _, _ = sections(_compacted(records))
    chain = hashlib.sha256()
    for record in records:
        hash_record(chain, *record)
    assert struct.unpack("<B16sQQ32s32s", head[0][1])[5] == chain.digest()


@pytest.mark.parametrize("which", [0, -1], ids=["after-its-definition", "after-a-fact-record"])
def test_a_decision_caused_exactly_at_lsn_0_expands_and_skims(which: int) -> None:
    records = _decided_segment()
    lsn = decided_in(records)[which][0].lsn
    assert lsn <= 0xFFFF  # a BACK can reach LSN 0
    forged, col, entry = _back_forged(records, which, back=lsn)
    assert list(expand(col)) == forged
    [read] = [r for r in compacted.skim(col).events if r.lsn == lsn]
    assert read == dataclasses.replace(entry, cause=0)


@pytest.mark.parametrize("which", [0, -1], ids=["after-its-definition", "after-a-fact-record"])
def test_a_decision_caused_one_byte_before_lsn_0_is_refused_by_expand_as_by_skim(
    which: int,
) -> None:
    records = _decided_segment()
    lsn = decided_in(records)[which][0].lsn
    assert lsn + 1 <= 0xFFFF
    _, col, _ = _back_forged(records, which, back=lsn + 1)
    with pytest.raises(WALCorrupted) as skimmed:
        compacted.skim(col)
    with pytest.raises(WALCorrupted) as expanded:
        list(expand(col))
    said = f"a decision at LSN {lsn} caused before the log's start"
    assert str(skimmed.value) == str(expanded.value) == said


# The property: any segment of samples, definitions, facts and decisions,
# compacted, expands to its records byte for byte, and skims to what they
# say. Biased toward the cases a decision's place makes rare: several
# decisions on one sample, and a decision on the segment's last sample
# (its record the last the frame rebuilds, the decisions its last items).

_IDENTITIES = [("cpu_high", _V1), ("cpu_high", _V2), ("disk_full", _V1), ("é", "1")]
_SAMPLE_MOVES = [
    (frm, to, edge) for (frm, to, cause), edge in TRANSITIONS.items() if cause is Cause.SAMPLE
]
_OPENS = {PhaseEdge.PENDING_ENTERED, PhaseEdge.RESOLVING_ENTERED, PhaseEdge.WINDOW_RESTARTED}
_CROSSES = {
    PhaseEdge.FIRED: (Alert.State.OK, Alert.State.FIRING),
    PhaseEdge.RESOLVED: (Alert.State.FIRING, Alert.State.OK),
}
_GROUP = st.dictionaries(
    st.sampled_from(["dc", "host"]), st.text(min_size=1, max_size=3), max_size=2
).map(Labels.of)


@st.composite
def _decisions(draw: st.DrawFn, series: int) -> list[Any]:
    """A sample's decisions in their canonical order: identities ascending,
    each a phase change, then its alert change when the move crosses FIRING."""
    n = draw(st.sampled_from([1, 2, 2, 3, 4]))  # mostly several
    identities = sorted(draw(st.permutations(_IDENTITIES))[:n])
    out: list[SeriesPhaseChanged | AlertChanged] = []
    for check, version in identities:
        frm, to, edge = draw(st.sampled_from(_SAMPLE_MOVES))
        count = 1 if edge in _OPENS else draw(st.sampled_from([1, 2, 2**32 - 1]))
        window = Window(draw(st.sampled_from([0, 980, _U64 - 1])), count)
        out.append(SeriesPhaseChanged(check, version, SeriesId(series), frm, to, window))
        if edge in _CROSSES and draw(st.booleans()):
            alert_from, alert_to = _CROSSES[edge]
            group = draw(_GROUP)
            out.append(AlertChanged(check, version, group, SeriesId(series), alert_from, alert_to))
    return out


@st.composite
def _decided(draw: st.DrawFn) -> list[Any]:
    series = draw(_SERIES)
    head = []
    if draw(st.booleans()):
        head = [SeriesDefined(SeriesId(series), Labels.of({"__name__": f"s{series}"}))]
    sample = sample_events(series, draw(_TIMESTAMPS), draw(_VALUES))
    return [*head, *sample, *draw(_decisions(series))]


_UNITS = st.one_of(_decided(), _decided(), _SAMPLE_EVENTS, _DEFINITION_EVENTS, _LEADER_EVENTS)


@st.composite
def _steps_with_decisions(draw: st.DrawFn) -> list[Any]:
    steps = draw(st.lists(st.lists(_UNITS, min_size=1, max_size=5) | _FACTS, max_size=6))
    if not steps or draw(st.booleans()):
        steps.append([draw(_decided())])  # the segment's last sample decided
    units = [unit for step in steps if isinstance(step, list) for unit in step]
    per_sample = [sum(isinstance(e, _DECISION) for e in unit) for unit in units]
    last = steps[-1]
    last_decided = isinstance(last, list) and isinstance(last[-1][-1], _DECISION)
    event(f"a decision on the segment's last sample: {last_decided}")
    event(f"several decisions on one sample: {any(n > 1 for n in per_sample)}")
    event(f"an alert change: {any(isinstance(e, AlertChanged) for u in units for e in u)}")
    return _in_time_order(steps)


@settings(deadline=None, max_examples=examples(60))
@given(_steps_with_decisions())
def test_a_segment_with_decisions_expands_and_skims_as_its_records_say(steps: list[Any]) -> None:
    records = closed_segment(steps)
    col = _compacted(records)
    assert list(expand(col)) == records
    assert compacted.skim(col).events == expanded_answer(records)


def test_a_compacted_segment_keeps_a_bundle_verbatim_with_its_causes() -> None:
    # A cause is a distance back, so it holds only while every record keeps its LSN. The
    # facts of the record have LSNs inside it, and their causes are in the segment too.

    name, version = NEW_IDENTITY.split("@")
    steps = [
        [defined(0)],
        CheckDefined.of(HOT_60, AT),
        CheckDefined.of(NEW, AT),
        [sample_events(0, 2, 2.5)],
    ]
    before = closed_segment(steps)
    hot, new = (lsn + 29 for lsn, rtype, _ in before if rtype == BUNDLE)
    last, _, payload = before[-1]
    lsn = last + HEADER_SIZE + len(payload)
    first, second, third = lsn + 29, lsn + 178, lsn + 339
    bundle = payload_of(
        definition_of(UP),
        definition_of(HOT_65, second - hot),
        removal_of(third - new, check=name, version=version),
    )
    assert len(bundle) == 355
    records = with_offsets(
        [
            *((rtype, payload) for _, rtype, payload in before),
            (BUNDLE, bundle),
            *(
                (rtype, payload)
                for _, rtype, payload in closed_segment([DeliveryRestored(AT)])[-1:]
            ),
        ]
    )
    assert (lsn, BUNDLE, bundle) in records
    col = _compacted(records)
    assert list(expand(col)) == records
    _, _, streams = sections(col)
    # A whole record's payload, not an entry of an EVENTS record.
    assert stream_items(streams).count((bundle, False)) == 1
    assert compacted.skim(col).events[-4:] == [
        Recorded(first, CheckDefined.of(UP, AT)),
        Recorded(second, CheckDefined.of(HOT_65, AT), context=(hot,)),
        Recorded(third, CheckRemoved(name, version, AT), context=(new,)),
        Recorded(lsn + HEADER_SIZE + 355, DeliveryRestored(AT)),
    ]


@settings(deadline=None, max_examples=examples(60))
@given(
    st.lists(st.lists(_UNITS, min_size=1, max_size=3) | _FACTS, max_size=4),
    st.lists(
        st.tuples(SOUND, st.integers(-(2**63), 2**63 - 1), st.integers(0, 4)),
        min_size=1,
        max_size=3,
    ),
)
def test_a_segment_with_definitions_expands_and_skims_as_its_records_say(
    steps: list[Any], drawn: list[tuple[Drawn, int, int]]
) -> None:
    steps = _in_time_order(steps)
    for definition, at, place in drawn:
        steps.insert(place, CheckDefined.of(written(definition.members()), at))
    records = closed_segment(steps)
    event(f"definitions beside {'other records' if len(steps) > len(drawn) else 'nothing'}")
    col = _compacted(records)
    assert list(expand(col)) == records
    assert compacted.skim(col).events == expanded_answer(records)
