"""The `.col` format: a closed segment compacted, and expanded back byte for byte.

docs/superpowers/specs/2026-12-12-segment-compaction-design.md, "The
compacted segment" and "Lossless, proven by the builder". Segments here are
real ones, written through TenantLog on a MemoryMedium and rolled, so the
builder sees exactly what a closed segment holds.
"""

import dataclasses
import hashlib
import random
import struct
from compression import zstd

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo import open_memory_store
from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    Delivery,
    DropReason,
    ErrorValue,
    HaLeaderChanged,
    Labels,
    RetentionForced,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.checks import CheckState, ThresholdCheck
from gregoreo.infrastructure import compacted
from gregoreo.infrastructure.column_codec import encode_block, varint
from gregoreo.infrastructure.compacted import (
    COL_RECORD_TARGET,
    MAX_BLOCK_SAMPLES,
    MAX_COL_SPAN,
    CompactionFailed,
    build,
    expand,
    is_complete,
    read_block,
    read_index,
)
from gregoreo.infrastructure.event_log import (
    RecordType,
    decode_segment_header,
    encode_segment_header,
    hash_record,
)
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import (
    SegmentReader,
    TenantLog,
    empty_snapshot,
    segment_name,
)
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted

LOG = bytes(range(16))
_U64 = 2**64


def _bits(b: int) -> float:
    return struct.unpack("<d", struct.pack("<Q", b))[0]


def _sample(series: int, t: int, v: float) -> list:
    return [SampleAppended(SeriesId(series), Sample(t, v))]


def _defined(series: int) -> list:
    return [
        SeriesDefined(SeriesId(series), Labels.of({"__name__": f"s{series}"})),
        *_sample(series, 1, 1.0),
    ]


def _closed_segment(steps) -> list[tuple[int, int, bytes]]:
    """The first segment's records, after `steps` were written to it and it rolled.

    A step is a batch (a list of one sample's events each) or a fact.
    """
    m = MemoryMedium()
    log = TenantLog(m, segment_size=1, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.finish_recovery()
    for step in steps:
        if isinstance(step, list):
            list(log.append_encoded([TenantLog.encode(events) for events in step]))
        else:
            log.append(step)
    assert log.roll(empty_snapshot)
    return list(m.open(segment_name(0), 0).recover())


def _on_medium(records: list[tuple[int, bytes]]) -> list[tuple[int, int, bytes]]:
    """`.col` records as a medium's read() yields them: (offset, rtype, payload)."""
    file = MemoryMedium().open("wal/00000000000000000000.col")
    list(file.recover())
    for rtype, payload in records:
        file.append(rtype, payload)
    return list(file.read())


def _compacted(records) -> list[tuple[int, int, bytes]]:
    return _on_medium(build(LOG, records[0][0], records).records)


def _reseal(col: list[tuple[int, int, bytes]]) -> list[tuple[int, int, bytes]]:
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


def _of(col, rtype) -> list[tuple[int, int, bytes]]:
    return [r for r in col if r[1] == rtype]


def _read(col, entry):
    """One block, as a selective read finds it: its record by offset, then its place in it."""
    [payload] = [p for offset, _, p in col if offset == entry.offset]
    return read_block(payload, entry.within, entry.length)


# --- lossless ---------------------------------------------------------------

_SERIES = st.integers(0, 4)
_TIMESTAMPS = st.integers(0, _U64 - 1)
_VALUES = st.floats() | st.integers(0, _U64 - 1).map(_bits)
_TEXT = st.text(max_size=6)
_SAMPLE_EVENTS = st.builds(_sample, _SERIES, _TIMESTAMPS, _VALUES)
_DEFINITION_EVENTS = st.builds(
    lambda series, value, t, v: [
        SeriesDefined(SeriesId(series), Labels.of({"__name__": value})),
        *_sample(series, t, v),
    ],
    _SERIES,
    st.text(min_size=1, max_size=6),
    _TIMESTAMPS,
    _VALUES,
)
_HA_EVENTS = st.builds(
    lambda leader, t, v: [HaLeaderChanged("c", None, leader, t), *_sample(0, t, v)],
    _TEXT,
    _TIMESTAMPS,
    _VALUES,
)
_FACTS = st.one_of(
    st.builds(lambda sha, at: ConfigApplied(sha, ("a@1", "b@2"), at), _TEXT, st.integers(0, 99)),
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
            lsn, (Delivery("a", "1", Labels.of({}), lsn, state, "r", "c", "t", "ref", 5),)
        ),
        st.integers(0, 99),
        st.sampled_from([CheckState.OK, CheckState.FIRING]),
    ),
    st.builds(
        lambda ids: SeriesDropped(tuple(SeriesId(i) for i in sorted(ids)), DropReason.TTL, "", 7),
        st.sets(_SERIES, min_size=1),
    ),
)
_STEPS = st.lists(
    st.lists(_SAMPLE_EVENTS | _DEFINITION_EVENTS | _HA_EVENTS, min_size=1, max_size=6) | _FACTS,
    min_size=1,
    max_size=8,
)


@settings(deadline=None, max_examples=60)
@given(_STEPS)
def test_expand_rebuilds_every_record(steps):
    records = _closed_segment(steps)
    col = _compacted(records)
    assert list(expand(col)) == records
    assert is_complete(col)


def test_floats_survive():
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
    records = _closed_segment([[_sample(0, t, v) for t, v in enumerate(odd)]])
    col = _compacted(records)
    assert list(expand(col)) == records
    [entry] = read_index(col).blocks
    _, _, values = _read(col, entry)
    assert [struct.pack("<d", v) for v in values] == [struct.pack("<d", v) for v in odd]


def test_a_segment_without_samples():
    records = _closed_segment([ConfigApplied("", ("a@1",), 3), RetentionForced(0, 9, "x", 4)])
    col = _compacted(records)
    assert list(expand(col)) == records
    assert _of(col, RecordType.COL_BLOCK) == []
    index = read_index(col)
    assert (index.blocks, index.min_ts, index.max_ts) == ((), None, None)
    end = records[-1][0] + HEADER_SIZE + len(records[-1][2])
    assert (index.log_id, index.start, index.end) == (LOG, 0, end)


def test_a_segment_of_only_its_head():
    # Not one a roll leaves (a roll needs events), but the builder takes it.
    m = MemoryMedium()
    log = TenantLog(m, new_log_id=lambda: LOG)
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


def test_a_series_with_one_sample():
    records = _closed_segment([[_defined(3)]])
    col = _compacted(records)
    assert list(expand(col)) == records
    [entry] = read_index(col).blocks
    assert (entry.series_id, entry.count, entry.min_ts, entry.max_ts) == (3, 1, 1, 1)
    assert (entry.min_value, entry.max_value) == (1.0, 1.0)
    [(offset, _, block)] = _of(col, RecordType.COL_BLOCK)
    assert (entry.offset, entry.within, entry.length) == (offset, 0, len(block))
    assert _read(col, entry) == (3, [1], [1.0])


def test_extreme_timestamps():
    # A WAL timestamp is a u64; the column codec's are int64. Both ends of
    # both ranges, and the boundary where one wraps into the other.
    extremes = [0, 2**63 - 1, 2**63, _U64 - 1]
    records = _closed_segment([[_sample(0, t, 1.0) for t in extremes]])
    col = _compacted(records)
    assert list(expand(col)) == records
    [(offset, _, block)] = _of(col, RecordType.COL_BLOCK)
    [entry] = read_index(col).blocks
    assert _read(col, entry) == (0, extremes, [1.0] * 4)
    assert (entry.offset, entry.min_ts, entry.max_ts) == (offset, 0, _U64 - 1)
    assert (read_index(col).min_ts, read_index(col).max_ts) == (0, _U64 - 1)


def test_values_all_nan_have_a_nan_range():
    records = _closed_segment([[_sample(0, 1, _bits(0x7FF0000000000002)), _sample(0, 2, 2.0)]])
    [entry] = read_index(_compacted(records)).blocks
    assert (entry.min_value, entry.max_value) == (2.0, 2.0)  # NaN is left out
    records = _closed_segment([[_sample(0, 1, float("nan"))]])
    [entry] = read_index(_compacted(records)).blocks
    assert entry.min_value != entry.min_value and entry.max_value != entry.max_value


# --- bounds -----------------------------------------------------------------


def _busy(count: int, value=lambda t: t * 0.5) -> list[tuple[int, int, bytes]]:
    batches = [
        [_sample(0, 15_000 * t, value(t)) for t in range(start, min(start + 1000, count))]
        for start in range(0, count, 1000)
    ]
    return _closed_segment(batches)


def test_busy_series_spans_blocks():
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
    assert all(a.max_ts < b.min_ts for a, b in zip(entries, entries[1:], strict=False))


def test_a_block_too_big_for_a_record_is_halved():
    # Random bits compress to nothing: 4096 random values (8 bytes raw each)
    # at random times (about 10 bytes of varint each) are over 64 KiB.
    rng = random.Random(7)
    count = 2 * MAX_BLOCK_SAMPLES
    samples = [_sample(0, rng.getrandbits(64), _bits(rng.getrandbits(64))) for _ in range(count)]
    records = _closed_segment([samples[at : at + 1000] for at in range(0, count, 1000)])
    col = _compacted(records)
    assert list(expand(col)) == records
    counts = [e.count for e in read_index(col).blocks]
    assert max(counts) < MAX_BLOCK_SAMPLES and sum(counts) == count
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)


def test_many_series_pack_into_few_records():
    records = _closed_segment(
        [[_defined(i) for i in range(5_000)]]
        + [[_sample(i, t, t * 0.25 + i) for i in range(5_000)] for t in range(2, 11)]
    )
    col = _compacted(records)
    assert list(expand(col)) == records
    entries = read_index(col).blocks
    assert len(entries) == 5_000 and {e.count for e in entries} == {10}
    block_bytes = sum(e.length for e in entries)
    packed = _of(col, RecordType.COL_BLOCK)
    assert len(packed) <= -(-block_bytes // COL_RECORD_TARGET) + 1
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)


def test_reads_one_block_without_its_neighbours(monkeypatch):
    records = _closed_segment([[_defined(i) for i in range(50)]])
    col = _compacted(records)
    entries = read_index(col).blocks
    assert len({e.offset for e in entries}) == 1  # all 50 in one record
    decoded = []
    real = compacted.decode_block
    monkeypatch.setattr(compacted, "decode_block", lambda b: decoded.append(b) or real(b))
    assert _read(col, entries[17]) == (17, [1], [1.0])
    assert len(decoded) == 1


def test_streams_fill_their_records():
    # A stream is one zstd frame cut into records of COL_RECORD_TARGET bytes,
    # the last one shorter: as few records (and syncs) as its size allows.
    stream = random.Random(3).randbytes(3 * COL_RECORD_TARGET)  # incompressible
    parts = compacted._stream_records(RecordType.COL_FRAME, stream)
    sizes = [len(p) for _, p in parts]
    assert all(size == COL_RECORD_TARGET for size in sizes[:-1]) and sizes[-1] > 0
    assert compacted._unstreamed([p for _, p in parts], len(stream)) == stream
    assert compacted._stream_records(RecordType.COL_FRAME, b"") == []


def test_index_many_series():
    # Random values, so the index's value ranges don't compress away: its
    # stream then needs more than one record.
    rng = random.Random(5)
    records = _closed_segment(
        [[[*_defined(i)[:1], *_sample(i, 1, rng.random())] for i in range(20_000)]]
    )
    col = _compacted(records)
    assert list(expand(col)) == records
    assert len(_of(col, RecordType.COL_INDEX)) > 1
    index = read_index(col)
    assert [e.series_id for e in index.blocks] == list(range(20_000))
    assert all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col)


def test_snapshot_reads_through_segment_reader():
    m = MemoryMedium()
    check = ThresholdCheck("hot", {"__name__": "cpu"}, threshold=3)
    with open_memory_store(m, [check], segment_size=64) as s:
        for t in range(1, 6):
            s.append({"__name__": "cpu"}, t, float(t))
        _, closed, following, *_ = s._log.segments()
    records = list(m.open(closed.name, closed.start).recover())
    header = decode_segment_header(records[0][1], records[0][2])
    col = _on_medium(build(header.log_id, closed.start, records).records)
    wal, compact = SegmentReader(records), SegmentReader(col[1:])
    assert wal.read_head() and compact.read_head()
    assert compact.header == wal.header
    assert compact.snapshot == wal.snapshot
    assert len(wal.snapshot) >= 1
    # The chain hash in the header is what the next segment's PREV_HASH holds.
    first = next(m.open(following.name, following.start).recover())
    assert read_index(col).chain_hash == decode_segment_header(first[1], first[2]).prev_hash
    assert read_index(col).prev_hash == header.prev_hash


def test_build_takes_records_of_any_sequence_and_buffer():
    records = _closed_segment([[_defined(0)]])
    as_lists = [[lsn, rtype, bytearray(payload)] for lsn, rtype, payload in records]
    assert build(LOG, 0, as_lists).records == build(LOG, 0, records).records


# --- the builder's check, and refusals --------------------------------------


def test_build_refuses_a_mismatch(monkeypatch):
    records = _closed_segment([[_defined(0)]])
    real = compacted.expand
    monkeypatch.setattr(compacted, "expand", lambda col: list(real(col))[:-1])
    with pytest.raises(CompactionFailed):
        build(LOG, 0, records)


def test_build_refuses_a_segment_of_another_log_or_start():
    records = _closed_segment([[_defined(0)]])
    with pytest.raises(ValueError, match="log"):
        build(bytes(16), 0, records)
    with pytest.raises(ValueError, match="start"):
        build(LOG, 5, records)


@pytest.mark.parametrize(
    "damage",
    ["no end", "physical hash", "block byte", "resealed block byte", "chain hash"],
)
def test_expand_refuses(damage):
    records = _closed_segment([[_defined(0), _defined(1), _sample(0, 2, 2.5)]])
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
                col = _reseal(col)
        case "chain hash":
            offset, rtype, payload = col[0]
            col[0] = (offset, rtype, payload[:-1] + bytes([payload[-1] ^ 1]))
            col = _reseal(col)
    assert is_complete(col) == (damage != "no end")
    with pytest.raises(WalCorrupted):
        list(expand(col))


def test_build_refuses_what_its_own_reader_refuses(monkeypatch):
    def refuse(col):
        raise WalCorrupted("no")

    monkeypatch.setattr(compacted, "expand", refuse)
    with pytest.raises(CompactionFailed, match="refused: no"):
        build(LOG, 0, _closed_segment([[_defined(0)]]))


def test_build_refuses_a_segment_without_its_head():
    records = _closed_segment([[_defined(0)]])
    with pytest.raises(WalCorrupted, match="begin with a header"):
        build(LOG, 0, records[1:])
    with pytest.raises(WalCorrupted, match="no snapshot end"):
        build(LOG, 0, records[:1])


# Forging: a `.col` taken apart into its sections, changed, and put together
# with a correct COL_END, so the damage reaches the check meant for it.
_STREAMS = (RecordType.COL_RECORDS, RecordType.COL_FRAME, RecordType.COL_INDEX)


def _seal(parts, index=None):
    """`.col` records from (type, payload) parts and a COL_END with the right
    physical hash; it points at the COL_INDEX records unless `index` says where."""
    col = compacted._with_offsets(parts)
    end = sum(HEADER_SIZE + len(p) for _, p in parts)
    runs = [r for r in col if r[1] == RecordType.COL_INDEX]
    index_offset, count = index or ((runs[0][0] if runs else end), len(runs))
    hasher = hashlib.sha256()
    for record in col:
        hash_record(hasher, *record)
    return _on_medium(
        [*parts, (RecordType.COL_END, struct.pack("<QI32s", index_offset, count, hasher.digest()))]
    )


def _stream(parts, rtype) -> bytes:
    payloads = b"".join(p for t, p in parts if t == rtype)
    return zstd.decompress(payloads) if payloads else b""


def _sections(col):
    """(head records, framed blocks, streams): the blocks unpacked, one bytes each."""
    parts = [(rtype, payload) for _, rtype, payload in col[:-1]]
    head = [r for r in parts if r[0] not in (RecordType.COL_BLOCK, *_STREAMS)]
    blocks = [
        p[within : within + length]
        for t, p in parts
        if t == RecordType.COL_BLOCK
        for within, length in compacted._framed_blocks(p)
    ]
    return head, blocks, {t: _stream(parts, t) for t in _STREAMS}


def _framed(series_id: int, block: bytes) -> bytes:
    return struct.pack("<QI", series_id, len(block)) + block


def _assemble(head, blocks, streams, index=None, packed=None):
    """A `.col` from sections; blocks packed as `build` packs them unless `packed`
    gives the COL_BLOCK payloads."""
    packed = compacted._pack(blocks) if packed is None else packed
    parts = [*head, *((RecordType.COL_BLOCK, p) for p in packed)]
    for rtype in _STREAMS:
        parts += compacted._stream_records(rtype, streams[rtype])
    return _seal(parts, index)


def _header(head, **changes):
    version, *fields = struct.unpack("<B16sQQ32s32s", head[0][1])
    named = dict(zip(["log_id", "start", "end", "prev_hash", "chain_hash"], fields, strict=True))
    named.update(changes)
    payload = struct.pack(
        "<B16sQQ32s32s", changes.get("version", version), *list(named.values())[:5]
    )
    return [(RecordType.COL_HEADER, payload), *head[1:]]


def _forged(how: str) -> tuple[list, str]:
    """A forged `.col` and what expand says about it."""
    # Series 0 and 1, each defined, then one more sample of 0: two blocks,
    # two definitions in RECORDS, one EVENTS record in the frame.
    col = _compacted(_closed_segment([[_defined(0), _defined(1), _sample(0, 2, 2.5)]]))
    head, blocks, streams = _sections(col)
    records, frame = streams[RecordType.COL_RECORDS], streams[RecordType.COL_FRAME]
    index_offset, count, _ = struct.unpack("<QI32s", col[-1][2])
    match how:
        case "short header":
            return _assemble([(RecordType.COL_HEADER, b"x"), *head[1:]], blocks, streams), "begin"
        case "version":
            return _assemble(_header(head, version=2), blocks, streams), "version 2"
        case "bad end":
            # Its size is checked before its hash: a hash it doesn't hold
            # whole can't be compared.
            return _seal([(t, p) for _, t, p in col[:-1]])[:-1] + [
                (col[-1][0], RecordType.COL_END, col[-1][2] + b"x")
            ], "bad .col end"
        case "index count":
            return _assemble(head, blocks, streams, (index_offset, 10**6)), "index records of"
        case "index offset":
            return _assemble(head, blocks, streams, (index_offset + 1, count)), "no index"
        case "part of the index":
            return _assemble(head, blocks, streams, (col[-1][0], 0)), "part of its index"
        case "gap":
            return [col[0], (col[1][0] + 1, *col[1][1:]), *col[2:]], "expected at"
        case "end offset":
            return [*col[:-1], (col[-1][0] + 1, *col[-1][1:])], "end at"
        case "out of place":
            parts = [(t, p) for _, t, p in col[:-1]]
            return _seal([*parts, (RecordType.COL_BLOCK, blocks[0])]), "out of place"
        case "empty block":
            empty = _framed(0, encode_block([], []))
            return _assemble(head, [empty, *blocks], streams), "block of 0 samples"
        case "packed apart":
            # Two blocks that fit one record, each in a record of its own.
            assert len(blocks) == 2
            return _assemble(head, blocks, streams, packed=blocks), "packed apart"
        case "empty block record":
            packed = [b"", *compacted._pack(blocks)]
            return _assemble(head, blocks, streams, packed=packed), "holds no block"
        case "block past its record":
            longer = blocks[0][:8] + struct.pack("<I", 10**6) + blocks[0][12:]
            return _assemble(head, [longer, blocks[1]], streams), "runs past its record"
        case "block head cut":
            return _assemble(head, blocks, streams, packed=[b"".join(blocks) + b"abc"]), (
                "runs past its record"
            )
        case "series order":
            return _assemble(head, blocks[::-1], streams), "series order"
        case "index":
            streams[RecordType.COL_INDEX] = streams[RecordType.COL_INDEX][:-1] + b"\x01"
            return _assemble(head, blocks, streams), "not its blocks'"
        case "empty stream record":
            parts = [(t, p) for _, t, p in col[:-1]]
            return _seal([*parts, (RecordType.COL_INDEX, b"")]), "wrong size"
        case "short stream record":
            parts = [(t, p) for _, t, p in col[:-1] if t != RecordType.COL_FRAME]
            at = next(i for i, (t, _) in enumerate(parts) if t == RecordType.COL_INDEX)
            whole = zstd.compress(frame)
            halves = [(RecordType.COL_FRAME, whole[:1]), (RecordType.COL_FRAME, whole[1:])]
            return _seal([*parts[:at], *halves, *parts[at:]]), "wrong size"
        case "item past its stream":
            streams[RecordType.COL_RECORDS] = records[:-1]  # the last item, cut
            return _assemble(head, blocks, streams), "runs past its stream"
        case "item unused":
            streams[RecordType.COL_RECORDS] = records + b"\x01x"
            return _assemble(head, blocks, streams), "no record holds"
        case "item is a sample":
            sample = TenantLog.encode(_sample(0, 9, 1.0)).data
            first = records[0] + 1
            streams[RecordType.COL_RECORDS] = bytes([len(sample)]) + sample + records[first:]
            return _assemble(head, blocks, streams), "not one non-sample"
        case "no entries":
            streams[RecordType.COL_FRAME] = frame + bytes([RecordType.EVENTS, 0])
            return _assemble(head, blocks, streams), "no entries"
        case "no series":
            streams[RecordType.COL_FRAME] = frame + bytes([RecordType.EVENTS, 1, 9])
            return _assemble(head, blocks, streams), "series 9 of 2"
        case "past a series":
            streams[RecordType.COL_FRAME] = frame + bytes([RecordType.EVENTS, 1, 2])
            return _assemble(head, blocks, streams), "past series 1"
        case "samples unused":
            assert frame[-1] == 1  # the last entry: the sample of series 0
            streams[RecordType.COL_FRAME] = bytes([frame[0], frame[1] - 1]) + frame[2:-1]
            return _assemble(head, blocks, streams), "samples in the .col no record holds"
        case "another prev hash":
            return _assemble(
                _header(head, prev_hash=bytes([1]) * 32), blocks, streams
            ), "not its segment"
        case "another end":
            end = struct.unpack("<B16sQQ32s32s", head[0][1])[3]
            return _assemble(_header(head, end=end + 1), blocks, streams), "header says"
        case "end before the records do":
            end = struct.unpack("<B16sQQ32s32s", head[0][1])[3]
            return _assemble(_header(head, end=end - 1), blocks, streams), "past its header's end"
        case "start near 2**64":
            # A segment whose LSNs would pass 2**64: START near it in both
            # headers, every hash but the chain right.
            _, _, _, end, *_ = struct.unpack("<B16sQQ32s32s", head[0][1])
            start = _U64 - 1 - end + 5  # the records end 5 bytes past 2**64 - 1
            segment = decode_segment_header(head[1][0], head[1][1])
            moved = encode_segment_header(dataclasses.replace(segment, start=start))
            head = [head[0], (RecordType.SEGMENT_HEADER, moved), *head[2:]]
            moved = _header(head, start=start, end=_U64 - 1)
            return _assemble(moved, blocks, streams), "past its header's end"
        case "span over MAX_COL_SPAN":
            start = struct.unpack("<B16sQQ32s32s", head[0][1])[2]
            longer = _header(head, end=start + MAX_COL_SPAN + 1)
            return _assemble(longer, blocks, streams), f"spans {MAX_COL_SPAN + 1} bytes"
        case "end before start":
            end = struct.unpack("<B16sQQ32s32s", head[0][1])[3]
            return _assemble(_header(head, start=end + 1), blocks, streams), "before it starts"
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
def test_expand_refuses_a_forged_col(how):
    col, says = _forged(how)
    with pytest.raises(WalCorrupted, match=says):
        list(expand(col))


@pytest.mark.parametrize("rtype", _STREAMS)
def test_expand_refuses_a_stream_record_of_an_empty_stream(rtype):
    # A segment of only its head has no RECORDS, FRAME or INDEX: `build`
    # writes no record for them. One holding a valid frame of nothing is a
    # second encoding of that segment.
    m = MemoryMedium()
    log = TenantLog(m, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.finish_recovery()
    col = _compacted(list(m.open(segment_name(0), 0).recover()))
    head, blocks, streams = _sections(col)
    assert blocks == [] and not any(streams.values())
    parts = [*head, (rtype, zstd.compress(b""))]
    with pytest.raises(WalCorrupted, match="for an empty stream"):
        list(expand(_seal(parts)))


def test_build_refuses_a_segment_longer_than_a_col_may_hold(monkeypatch):
    records = _closed_segment([[_defined(0)]])
    monkeypatch.setattr(compacted, "MAX_COL_SPAN", 100)
    with pytest.raises(CompactionFailed, match="over MAX_COL_SPAN 100"):
        build(LOG, 0, records)


def test_expand_refuses_a_record_too_big_to_be_one():
    # 3000 samples of one series, in three EVENTS records; a frame that puts
    # them all in one asks for a record of 75,000 bytes (25 per sample).
    col = _compacted(_busy(3000))
    head, blocks, streams = _sections(col)
    streams[RecordType.COL_FRAME] = bytes([RecordType.EVENTS]) + varint(3000) + b"\x01" * 3000
    with pytest.raises(WalCorrupted, match="rebuilt record of 75000"):
        list(expand(_assemble(head, blocks, streams)))


def test_read_index_refuses():
    col = _compacted(_closed_segment([[_defined(0)]]))
    with pytest.raises(WalCorrupted, match="unfinished"):
        read_index(col[:-1])
    head, blocks, streams = _sections(col)
    streams[RecordType.COL_INDEX] += b"x"
    with pytest.raises(WalCorrupted, match="whole entries"):
        read_index(_assemble(head, blocks, streams))
    [entry] = read_index(col).blocks
    [(_, _, payload)] = _of(col, RecordType.COL_BLOCK)
    with pytest.raises(WalCorrupted, match="not a block of its record"):
        read_block(payload, entry.within + 1, entry.length)
    with pytest.raises(WalCorrupted, match="not a block of its record"):
        read_block(payload, entry.within, entry.length + 1)
    with pytest.raises(WalCorrupted, match="not a block of its record"):
        read_block(payload[:5], 0, 5)


# --- ratio ------------------------------------------------------------------


def test_ratio():
    # A 15 s scrape of 100 gauges for 1000 scrapes: one batch per scrape.
    rng = random.Random(15)
    level = [rng.uniform(10, 90) for _ in range(100)]
    batches = []
    for scrape in range(1000):
        t = 1_700_000_000_000 + 15_000 * scrape
        batch = []
        for series in range(100):
            level[series] += rng.uniform(-0.5, 0.5)
            event = _sample(series, t, round(level[series], 2))
            if scrape == 0:
                labels = Labels.of({"__name__": "gauge", "i": str(series)})
                event = [SeriesDefined(SeriesId(series), labels), *event]
            batch.append(event)
        batches.append(batch)
    records = _closed_segment(batches)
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
def test_col_record_target_is_part_of_the_format(monkeypatch, built_at, read_at, series):
    # COL_RECORD_TARGET is not a tuning knob: a stream is one zstd frame cut
    # every COL_RECORD_TARGET bytes, and `expand` holds a file to that one cut
    # (every stream record but the last exactly that long), and to the
    # greedy packing of blocks under it. So a `.col` written under one value
    # is refused (WalCorrupted, a start that exits 65) under another, in
    # either direction, as soon as one of its streams spans two records.
    # Changing the value is a change of the on-disk format: a FORMAT_VERSION
    # bump, with readers for both, or a migration (docs/adr/0040, "Packed
    # records"). None: the format's value.
    records = _closed_segment(
        [[_defined(i) for i in range(series)]]
        + [[_sample(i, t, t * 0.25 + i) for i in range(series)] for t in range(2, 4)]
    )
    if built_at is not None:
        monkeypatch.setattr(compacted, "COL_RECORD_TARGET", built_at)
    col = _compacted(records)
    monkeypatch.setattr(compacted, "COL_RECORD_TARGET", read_at or COL_RECORD_TARGET)
    with pytest.raises(WalCorrupted, match="stream record of the wrong size"):
        list(expand(col))
