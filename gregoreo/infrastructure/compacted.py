"""The `.col` format: a closed WAL segment as columns, and back (segment compaction).

docs/superpowers/specs/2026-12-12-segment-compaction-design.md, "The
compacted segment" and "Lossless, proven by the builder". Pure functions
over records: `build` turns a closed segment's records into a `.col` file's
records, `expand` turns those back into the segment's records, byte for
byte and at their LSNs. Writing them to a medium, and when, is the log's
business (tenant_log), not this module's: it imports nothing from tenant_log,
which will import it.

A `.col` is a record file like a segment, every record under the same CRC
and the same 64 KiB cap (MAX_PAYLOAD_SIZE). Its offsets are its own, from 0;
the segment's LSNs are stored inside it. Its records, in this order:

    COL_HEADER     VERSION u8|LOG_ID 16s|START u64|END u64|PREV_HASH 32s|CHAIN_HASH 32s
    SEGMENT_HEADER, SNAPSHOT*, SNAPSHOT_END
                   the segment's own head, verbatim and with its own record
                   types, so whatever reads a segment's snapshot reads this one
    COL_BLOCK*     SERIES_ID u64, then a column codec block (column_codec.py)
                   of at most MAX_BLOCK_SAMPLES samples; series ascending, a
                   series' blocks next to each other in sample order
    COL_RECORDS*   the RECORDS stream, cut into chunks (below)
    COL_FRAME*     the FRAME stream, likewise
    COL_INDEX*     the INDEX stream, likewise
    COL_END        INDEX_OFFSET u64|INDEX_COUNT u32|PHYSICAL_HASH 32s

    a chunked stream: the stream's bytes cut every _CHUNK bytes, each piece
                   one zstd frame in one record (none for an empty stream)
    RECORDS        ITEM*, ITEM = VARINT(length) bytes: in segment order, each
                   whole record's payload that is not EVENTS, and each entry
                   of an EVENTS record that is not a sample (its TYPE byte
                   included)
    FRAME          per record after SNAPSHOT_END, in order:
                   RTYPE u8, then for EVENTS only VARINT(n) and n x VARINT(code):
                   0 = the next ITEM; k >= 1 = the next sample of the k-th
                   series (1-based, in the blocks' series order)
    INDEX          per block, in block order: SERIES_ID u64|OFFSET u64|COUNT u32|
                   MIN_TS u64|MAX_TS u64|MIN_VALUE f64|MAX_VALUE f64

VARINT is the column codec's (LEB128, canonical). Timestamps are the WAL's
u64; a block holds them as the int64 of the same bits (column codec, int64).
The physical hash is SHA-256 over every record before COL_END as written
(hash_record over offset, type, payload); the chain hash over the segment's
records, exactly what the next segment's PREV_HASH holds (docs/adr/0027).
"""

import hashlib
import itertools
import math
import struct
from collections.abc import Iterable, Iterator, Sequence
from compression import zstd
from dataclasses import dataclass

from gregoreo.domain import Sample, SampleAppended, SeriesId
from gregoreo.infrastructure.column_codec import (
    decode_block,
    encode_block,
    read_varint,
    unzstd,
    varint,
)
from gregoreo.infrastructure.event_log import (
    RecordType,
    decode_record,
    decode_segment_header,
    encode_events,
    hash_record,
)
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted

FORMAT_VERSION = 1
# The most samples in one block. Bounded, not a series per block: a busy
# series in a 64 MiB segment doesn't fit one record, and a short query over
# it decodes only the blocks in its range (Prometheus' chunks hold 120
# samples, VictoriaMetrics' blocks 8192). 4096: a regular series' block is a
# few KiB compressed, far below a record, and its streams far below the
# codec's MAX_BLOCK_STREAMS; the per-block cost (record framing, series id,
# an index entry: about 70 bytes) is then under 0.02 bytes a sample. A block
# whose record would still be over MAX_PAYLOAD_SIZE (incompressible values)
# is halved until it fits.
MAX_BLOCK_SAMPLES = 4096

_U8 = struct.Struct("<B")
_COL_HEADER = struct.Struct("<B16sQQ32s32s")
_COL_END = struct.Struct("<QI32s")
_SERIES_ID = struct.Struct("<Q")
_INDEX_ENTRY = struct.Struct("<QQIQQdd")
# How much of a stream goes into one record, before zstd. Cut by the bytes
# before compression, not after: the cut is then a rule over the stream
# alone (the same stream gives the same chunks, whatever zstd's version or
# level), and zstd's worst case, ZSTD_COMPRESSBOUND(n) = n + n/256 + (128 KiB
# - n)/2048 = 64,796 bytes for 63 KiB, stays under MAX_PAYLOAD_SIZE.
# Options were cutting after compression (records filled to the cap, but a
# cut that depends on the compressor) or one zstd frame over the whole
# stream (no cap at all). One chunk of 63 KiB compresses to a few KiB for
# the frame and index, so a little record space is left unused; they are
# small next to the blocks.
_CHUNK = 63 * 1024
_STREAMS = (RecordType.COL_RECORDS, RecordType.COL_FRAME, RecordType.COL_INDEX)
_U64 = 2**64
_INT64_MAX = 2**63 - 1


@dataclass(frozen=True)
class BlockEntry:
    """One block in the index: where it is and what it holds.

    `offset`: the COL_BLOCK record's offset in the `.col`. Times are the
    WAL's (u64). The value range leaves NaN out (a staleness marker is no
    value), and is NaN when every value is.
    """

    series_id: int
    offset: int
    count: int
    min_ts: int
    max_ts: int
    min_value: float
    max_value: float


@dataclass(frozen=True)
class ColIndex:
    """What a reader needs to pick blocks without decoding any: the header's
    fields and every block's entry. `min_ts`/`max_ts`: the segment's sample
    time range, None without samples."""

    log_id: bytes
    start: int
    end: int
    prev_hash: bytes
    chain_hash: bytes
    min_ts: int | None
    max_ts: int | None
    blocks: tuple[BlockEntry, ...]


@dataclass(frozen=True)
class Built:
    """A `.col` file's records, (type, payload) in order, to append to an empty file."""

    records: list[tuple[int, bytes]]
    physical_hash: bytes


class CompactionFailed(Exception):
    """The builder's own check failed: the `.col` does not expand to the segment.

    A bug in the builder, never damage on the medium (that is WalCorrupted,
    when the segment is read). The segment stays as it is.
    """


@dataclass(frozen=True)
class ColHeader:
    """A `.col`'s first record: whose segment it is, and the hashes it chains by."""

    log_id: bytes
    start: int
    end: int
    prev_hash: bytes
    chain_hash: bytes


def _to_int64(t: int) -> int:
    """A WAL timestamp (u64) as the int64 of the same bits, what the codec holds.

    Options were refusing timestamps of 2**63 and over (the WAL takes them,
    so compaction would fail on a segment the log accepted) or an offset of
    2**63 (every real timestamp would then be a large negative number, nine
    bytes for each block's first one); this keeps every real timestamp as
    it is and the rest exact.
    """
    return t - _U64 if t > _INT64_MAX else t


def _head_end(records: Sequence[tuple[int, int, bytes]], at: int) -> int:
    """Where the segment head that starts at `at` ends (after its SNAPSHOT_END).

    The frame of a segment's start, as SegmentReader reads it: SEGMENT_HEADER,
    SNAPSHOT records, SNAPSHOT_END. Its content is not checked here (whatever
    reads the snapshot checks it, from the `.col` as from the segment).
    """
    if at >= len(records) or records[at][1] != RecordType.SEGMENT_HEADER:
        raise WalCorrupted("segment does not begin with a header")
    at += 1
    while at < len(records) and records[at][1] == RecordType.SNAPSHOT:
        at += 1
    if at >= len(records) or records[at][1] != RecordType.SNAPSHOT_END:
        raise WalCorrupted("segment head has no snapshot end")
    return at + 1


def _value_range(values: Sequence[float]) -> tuple[float, float]:
    # The first of equal values wins (min/max keep the first), so -0.0 and
    # 0.0 in one block give one answer for one order: the index is derived
    # again by `expand` and must come out as the same bytes.
    numbers = [v for v in values if not math.isnan(v)]
    if not numbers:
        return math.nan, math.nan
    return min(numbers), max(numbers)


def _entry(series_id: int, offset: int, ts: Sequence[int], values: Sequence[float]) -> BlockEntry:
    low, high = _value_range(values)
    return BlockEntry(series_id, offset, len(ts), min(ts), max(ts), low, high)


def _encode_index(blocks: Iterable[BlockEntry]) -> bytes:
    return b"".join(
        _INDEX_ENTRY.pack(
            e.series_id, e.offset, e.count, e.min_ts, e.max_ts, e.min_value, e.max_value
        )
        for e in blocks
    )


def _decode_index(stream: bytes) -> tuple[BlockEntry, ...]:
    if len(stream) % _INDEX_ENTRY.size:
        raise WalCorrupted(f"index of {len(stream)} bytes is not whole entries")
    return tuple(BlockEntry(*fields) for fields in _INDEX_ENTRY.iter_unpack(stream))


def _block_records(series_id: int, ts: Sequence[int], values: Sequence[float]):
    """(payload, start, stop) per block of one series' samples, in order.

    Cut every MAX_BLOCK_SAMPLES, and a block whose record would be over
    MAX_PAYLOAD_SIZE halved until it fits (one sample always does: about
    30 bytes). Options were sizing by bytes up front (a guess at what zstd
    will make of them) or this, which measures.
    """
    at = 0
    while at < len(ts):
        size = min(MAX_BLOCK_SAMPLES, len(ts) - at)
        while True:
            payload = _SERIES_ID.pack(series_id) + encode_block(
                [_to_int64(t) for t in ts[at : at + size]], values[at : at + size]
            )
            if len(payload) <= MAX_PAYLOAD_SIZE:
                break
            size //= 2
        yield payload, at, at + size
        at += size


def _chunked(rtype: int, stream: bytes) -> list[tuple[int, bytes]]:
    return [
        (rtype, zstd.compress(stream[at : at + _CHUNK])) for at in range(0, len(stream), _CHUNK)
    ]


def _unchunked(payloads: Iterable[bytes]) -> bytes:
    """A chunked stream back, in the one cut `_chunked` makes: every chunk but
    the last exactly _CHUNK bytes, none empty."""
    chunks = [unzstd(p, _CHUNK) for p in payloads]
    if any(len(c) != _CHUNK for c in chunks[:-1]) or (chunks and not chunks[-1]):
        raise WalCorrupted("stream chunk of the wrong size")
    return b"".join(chunks)


def _with_offsets(records: Iterable[tuple[int, bytes]]) -> list[tuple[int, int, bytes]]:
    """(offset, type, payload) as a record file from 0 assigns them on append."""
    out, offset = [], 0
    for rtype, payload in records:
        out.append((offset, rtype, payload))
        offset += HEADER_SIZE + len(payload)
    return out


def build(log_id: bytes, start: int, records: Sequence[tuple[int, int, bytes]]) -> Built:
    """The `.col` records of a closed segment, proven to expand back to `records`.

    `records`: the segment's (lsn, type, payload), from SEGMENT_HEADER to its
    last. ValueError if it is not the segment of `log_id` at `start`;
    WalCorrupted if its records don't decode; CompactionFailed if the
    result doesn't expand to exactly `records` (the builder's own check,
    the spec's "Lossless, proven by the builder").
    """
    # As tuples of bytes, whatever sequence and buffer type the caller read
    # them as: the check at the end compares with ==, and a list or a
    # bytearray never equals the tuple or bytes `expand` gives back.
    records = [(lsn, rtype, bytes(payload)) for lsn, rtype, payload in records]
    head_end = _head_end(records, 0)
    header = decode_segment_header(records[0][1], records[0][2])
    if header.log_id != log_id:
        raise ValueError("segment of another log")
    if header.start != start:
        raise ValueError(f"segment at {header.start}, not at the start {start} asked for")
    chain = hashlib.sha256()
    for record in records:
        hash_record(chain, *record)
    lsn, _, payload = records[-1]
    end = lsn + HEADER_SIZE + len(payload)

    # One pass over the events: samples to their series, everything else to
    # RECORDS, and per record the order to put them back in. A sample is a
    # series id in the frame until every series is known, then its rank.
    samples: dict[int, tuple[list[int], list[float]]] = {}
    items = bytearray()
    layout: list[tuple[int, list[int | None]]] = []
    for lsn, rtype, payload in records[head_end:]:
        codes: list[int | None] = []
        if rtype != RecordType.EVENTS:
            items += varint(len(payload)) + payload
        else:
            entries = list(decode_record(lsn, rtype, payload))
            # An entry's bytes run from its LSN to the next entry's (or the
            # record's end): the encoder has no other way to say where an
            # entry ends, and decode_record checked every one of them.
            bounds = [e.lsn - lsn - HEADER_SIZE for e in entries] + [len(payload)]
            for entry, (a, b) in zip(entries, itertools.pairwise(bounds), strict=True):
                if isinstance(entry.event, SampleAppended):
                    ts, values = samples.setdefault(entry.event.series_id, ([], []))
                    ts.append(entry.event.sample.timestamp)
                    values.append(entry.event.sample.value)
                    codes.append(entry.event.series_id)
                else:
                    items += varint(b - a) + payload[a:b]
                    codes.append(None)
        layout.append((rtype, codes))

    series = sorted(samples)
    rank = {series_id: number for number, series_id in enumerate(series, 1)}
    frame = bytearray()
    for rtype, codes in layout:
        frame += _U8.pack(rtype)
        if rtype == RecordType.EVENTS:
            frame += varint(len(codes))
            for code in codes:
                frame += varint(0 if code is None else rank[code])

    out: list[tuple[int, bytes]] = [
        (
            RecordType.COL_HEADER,
            _COL_HEADER.pack(FORMAT_VERSION, log_id, start, end, header.prev_hash, chain.digest()),
        ),
        *((rtype, payload) for _, rtype, payload in records[:head_end]),
    ]
    offset = sum(HEADER_SIZE + len(p) for _, p in out)
    index: list[BlockEntry] = []
    for series_id in series:
        ts, values = samples[series_id]
        for block, a, b in _block_records(series_id, ts, values):
            index.append(_entry(series_id, offset, ts[a:b], values[a:b]))
            out.append((RecordType.COL_BLOCK, block))
            offset += HEADER_SIZE + len(block)
    out += _chunked(RecordType.COL_RECORDS, bytes(items))
    out += _chunked(RecordType.COL_FRAME, bytes(frame))
    index_records = _chunked(RecordType.COL_INDEX, _encode_index(index))
    index_offset = sum(HEADER_SIZE + len(p) for _, p in out)
    out += index_records
    physical = hashlib.sha256()
    for record in _with_offsets(out):
        hash_record(physical, *record)
    out.append(
        (RecordType.COL_END, _COL_END.pack(index_offset, len(index_records), physical.digest()))
    )

    # The builder's check: what it wrote expands to exactly what it read.
    # Through `expand` itself, the reader every later read goes through, not
    # a second decoder of its own that could agree with the builder's bugs.
    try:
        rebuilt = list(expand(_with_offsets(out)))
    except WalCorrupted as error:
        raise CompactionFailed(f"the .col of segment {start} is refused: {error}") from error
    if rebuilt != records:
        raise CompactionFailed(f"the .col of segment {start} does not expand to the segment")
    return Built(out, physical.digest())


def read_header(record: tuple[int, int, bytes]) -> ColHeader:
    """A `.col`'s COL_HEADER; WalCorrupted for any other record or version.

    Alone, for what must be known of a `.col` that may be unfinished: which
    log and segment it belongs to (recovery reads only this of one it is
    about to delete).
    """
    _, rtype, payload = record
    if rtype != RecordType.COL_HEADER or len(payload) != _COL_HEADER.size:
        raise WalCorrupted("a .col does not begin with its header")
    version, *fields = _COL_HEADER.unpack(payload)
    if version != FORMAT_VERSION:
        raise WalCorrupted(f".col format version {version}, not {FORMAT_VERSION}")
    return ColHeader(*fields)


def _parse_end(record: tuple[int, int, bytes]) -> tuple[int, int, bytes]:
    """COL_END's fields; its type is the caller's to check (is_complete)."""
    _, _, payload = record
    if len(payload) != _COL_END.size:
        raise WalCorrupted("bad .col end")
    return _COL_END.unpack(payload)


def end_hash(payload: bytes) -> bytes:
    """The physical hash a COL_END payload carries; WalCorrupted if it is not one's size."""
    return _parse_end((0, RecordType.COL_END, payload))[2]


def is_complete(col: Sequence[tuple[int, int, bytes]]) -> bool:
    """Whether a `.col`'s records end with COL_END: written whole, or unfinished work."""
    return bool(col) and col[-1][1] == RecordType.COL_END


def _index_records(col: Sequence[tuple[int, int, bytes]]) -> Sequence[tuple[int, int, bytes]]:
    """The COL_INDEX records COL_END points at: the INDEX_COUNT records right before it,
    the first at INDEX_OFFSET (COL_END's own offset for an empty index)."""
    index_offset, count, _ = _parse_end(col[-1])
    first = len(col) - 1 - count
    if first < 1:
        raise WalCorrupted(f"the .col end points at {count} index records of {len(col)}")
    records = col[first:-1]
    where = records[0][0] if records else col[-1][0]
    if where != index_offset or any(r[1] != RecordType.COL_INDEX for r in records):
        raise WalCorrupted("the .col end points at no index")
    return records


def read_index(col: Iterable[tuple[int, int, bytes]]) -> ColIndex:
    """The header's fields and the block index of a whole `.col`; WalCorrupted
    if it is unfinished or its header, end or index don't decode.

    No physical hash: a selective read checks what it reads by its records'
    CRCs, and `expand` checks the whole file.
    """
    records = list(col)
    if not is_complete(records):
        raise WalCorrupted("a .col without its end: unfinished")
    header = read_header(records[0])
    blocks = _decode_index(_unchunked(p for _, _, p in _index_records(records)))
    return ColIndex(
        header.log_id,
        header.start,
        header.end,
        header.prev_hash,
        header.chain_hash,
        min((b.min_ts for b in blocks), default=None),
        max((b.max_ts for b in blocks), default=None),
        blocks,
    )


def read_block(payload: bytes) -> tuple[int, list[int], list[float]]:
    """A COL_BLOCK's series id, timestamps (the WAL's u64) and values; WalCorrupted otherwise."""
    if len(payload) < _SERIES_ID.size:
        raise WalCorrupted("truncated column block")
    (series_id,) = _SERIES_ID.unpack_from(payload)
    ts, values = decode_block(payload[_SERIES_ID.size :])
    return series_id, [t % _U64 for t in ts], values


def _run(records: Sequence[tuple[int, int, bytes]], at: int, rtype: int) -> int:
    while at < len(records) and records[at][1] == rtype:
        at += 1
    return at


def expand(col: Iterable[tuple[int, int, bytes]]) -> Iterator[tuple[int, int, bytes]]:
    """The segment's records (lsn, type, payload) a `.col` holds, byte for byte.

    `col`: the `.col`'s records as a medium reads them, (offset, type,
    payload) from offset 0. WalCorrupted for an unfinished file, a physical
    or chain hash that doesn't match, records out of place, a block or
    stream that doesn't decode, an index that isn't the blocks', a frame
    that points nowhere or leaves anything unused.

    Everything is checked before the first record is yielded. Options were
    yielding as records are rebuilt and checking the chain at the end (as
    SegmentReader does for a segment), but the frame, which says how to
    rebuild any record, comes after every block, so the whole file is read
    first either way; checking it whole costs nothing more and a caller
    never sees a record of a file that turns out bad.
    """
    yield from _expand(list(col))


def _expand(records: list[tuple[int, int, bytes]]) -> list[tuple[int, int, bytes]]:
    if not is_complete(records):
        raise WalCorrupted("a .col without its end: unfinished")
    offset, physical = 0, hashlib.sha256()
    for record in records[:-1]:
        if record[0] != offset:
            raise WalCorrupted(f".col record at {record[0]}, expected at {offset}")
        hash_record(physical, *record)
        offset += HEADER_SIZE + len(record[2])
    if records[-1][0] != offset:
        raise WalCorrupted(f".col end at {records[-1][0]}, expected at {offset}")
    _, _, physical_hash = _parse_end(records[-1])
    if physical.digest() != physical_hash:
        raise WalCorrupted("the .col's physical hash does not match")
    header = read_header(records[0])

    # The sections, each a run of one record type, in their order.
    head_end = _head_end(records, 1)
    runs, at = [], head_end
    for rtype in (RecordType.COL_BLOCK, *_STREAMS):
        stop = _run(records, at, rtype)
        runs.append(records[at:stop])
        at = stop
    if at != len(records) - 1:
        raise WalCorrupted(f"record of type {records[at][1]} out of place in a .col")
    blocks, *streams = runs
    # COL_END says where the index is; it must be the whole run, not a part.
    if list(_index_records(records)) != streams[-1]:
        raise WalCorrupted("the .col end points at part of its index")
    items, frame, index = (_unchunked(p for _, _, p in run) for run in streams)

    samples: dict[int, list[tuple[int, float]]] = {}
    derived: list[BlockEntry] = []
    for block_offset, _, payload in blocks:
        series_id, ts, values = read_block(payload)
        # What `build` writes and nothing else: no empty block, none past
        # the bound, series ascending with a series' blocks together.
        if not 0 < len(ts) <= MAX_BLOCK_SAMPLES:
            raise WalCorrupted(f"column block of {len(ts)} samples")
        # Ascending, equal allowed: a series' blocks then can't be apart.
        if derived and series_id < derived[-1].series_id:
            raise WalCorrupted("column blocks out of series order")
        samples.setdefault(series_id, []).extend(zip(ts, values, strict=True))
        derived.append(_entry(series_id, block_offset, ts, values))
    # The index is derived from the blocks; a stored one that says other
    # things would send selective reads to the wrong blocks.
    if _encode_index(derived) != index:
        raise WalCorrupted("the .col's index is not its blocks'")

    series = list(samples)
    pending = {series_id: iter(s) for series_id, s in samples.items()}
    item_at = 0

    def next_item() -> bytes:
        nonlocal item_at
        length, start = read_varint(items, item_at)
        if start + length > len(items):
            raise WalCorrupted("a .col record runs past its stream")
        item_at = start + length
        return items[start:item_at]

    out = [(0, rtype, payload) for _, rtype, payload in records[1:head_end]]
    frame_at = 0
    while frame_at < len(frame):
        rtype = frame[frame_at]
        frame_at += 1
        if rtype != RecordType.EVENTS:
            out.append((0, rtype, next_item()))
            continue
        count, frame_at = read_varint(frame, frame_at)
        if count == 0:
            raise WalCorrupted("an events record of no entries in the frame")
        parts = []
        for _ in range(count):
            code, frame_at = read_varint(frame, frame_at)
            if code == 0:
                # One entry that is not a sample, as `build` stores them: a
                # sample here, or two entries in one item, would rebuild the
                # same bytes from a file `build` never writes, so the format
                # would have two encodings of one segment.
                item = next_item()
                entries = list(decode_record(0, RecordType.EVENTS, item))
                if len(entries) != 1 or isinstance(entries[0].event, SampleAppended):
                    raise WalCorrupted("an entry in the .col's records is not one non-sample")
                parts.append(item)
                continue
            if code > len(series):
                raise WalCorrupted(f"the frame points at series {code} of {len(series)}")
            series_id = series[code - 1]
            t, value = next(pending[series_id], (None, 0.0))
            if t is None:
                raise WalCorrupted(f"the frame points past series {series_id}'s samples")
            # Through the encoder the log writes samples with, never the
            # byte layout copied here: the two can't drift apart.
            event = SampleAppended(SeriesId(series_id), Sample(t, value))
            parts.append(encode_events([event]).data)
        out.append((0, rtype, b"".join(parts)))
    if item_at != len(items):
        raise WalCorrupted("records in the .col no record holds")
    if any(next(rest, None) is not None for rest in pending.values()):
        raise WalCorrupted("samples in the .col no record holds")

    # At their LSNs: a record's LSN is where the one before it ends.
    lsn, chain, logical = header.start, hashlib.sha256(), []
    for _, rtype, payload in out:
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise WalCorrupted(f"a rebuilt record of {len(payload)} bytes")
        # Before hashing, not only after the loop: END is a u64, so every LSN
        # at or below it packs as one, and a START near 2**64 can't make an
        # LSN that doesn't (struct.error, not WalCorrupted). This one check
        # also refuses an END below START.
        if lsn + HEADER_SIZE + len(payload) > header.end:
            raise WalCorrupted(f"the .col's segment runs past its header's end {header.end}")
        hash_record(chain, lsn, rtype, payload)
        logical.append((lsn, rtype, payload))
        lsn += HEADER_SIZE + len(payload)
    segment = decode_segment_header(logical[0][1], logical[0][2])
    if (segment.log_id, segment.start, segment.prev_hash) != (
        header.log_id,
        header.start,
        header.prev_hash,
    ):
        raise WalCorrupted("the .col's header is not its segment's")
    if lsn != header.end:
        raise WalCorrupted(f"the .col's segment ends at {lsn}, its header says {header.end}")
    if chain.digest() != header.chain_hash:
        raise WalCorrupted("the .col's chain hash does not match its records")
    return logical
