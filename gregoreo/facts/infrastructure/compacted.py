"""The `.col` format: a closed WAL segment as columns, and back (segment compaction).

docs/adr/0040, "The `.col` is a record file, appended by the writer" and
"Lossless, proven by the builder". Pure functions over records: `build` turns a
closed segment's records into a `.col` file's records, `expand` turns those
back into the segment's records, byte for byte and at their LSNs. Writing them
to a medium, and when, is the log's business (tenant_log), not this module's:
it imports nothing from tenant_log, which will import it.

A `.col` is a record file like a segment, every record under the same CRC
and the same 64 KiB cap (MAX_PAYLOAD_SIZE). Its offsets are its own, from 0;
the segment's LSNs are stored inside it. Its records, in this order:

    COL_HEADER     VERSION u8|LOG_ID 16s|START u64|END u64|PREV_HASH 32s|CHAIN_HASH 32s
    SEGMENT_HEADER, SNAPSHOT*, SNAPSHOT_END
                   the segment's own head, verbatim and with its own record
                   types, so whatever reads a segment's snapshot reads this one
    COL_BLOCK*     BLOCK+, packed greedily up to COL_RECORD_TARGET bytes
                   BLOCK = SERIES_ID u64|LENGTH u32|a column codec block
                   (column_codec.py) of LENGTH bytes and at most
                   MAX_BLOCK_SAMPLES samples; series ascending, a series'
                   blocks next to each other in sample order
    COL_RECORDS*   the RECORDS stream, as a stream's records (below)
    COL_FRAME*     the FRAME stream, likewise
    COL_INDEX*     the INDEX stream, likewise
    COL_END        INDEX_OFFSET u64|INDEX_COUNT u32|PHYSICAL_HASH 32s

    a stream's records: one zstd frame of the whole stream, its bytes cut
                   every COL_RECORD_TARGET bytes, the last record shorter and
                   none empty (no record at all for an empty stream)
    RECORDS        ITEM*, ITEM = VARINT(length) bytes: in segment order, each
                   whole record's payload that is not EVENTS, and each entry
                   of an EVENTS record that is not a sample (its TYPE byte
                   included)
    FRAME          per record after SNAPSHOT_END, in order:
                   RTYPE u8, then for EVENTS only VARINT(n) and n x VARINT(code):
                   0 = the next ITEM; k >= 1 = the next sample of the k-th
                   series (1-based, in the blocks' series order)
    INDEX          per block, in block order: SERIES_ID u64|OFFSET u64|WITHIN u32|
                   LENGTH u32|COUNT u32|MIN_TS u64|MAX_TS u64|MIN_VALUE f64|
                   MAX_VALUE f64; OFFSET is the COL_BLOCK record's, WITHIN and
                   LENGTH the BLOCK's place in its payload (head included)

VARINT is the column codec's (LEB128, canonical). Timestamps are the WAL's
u64; a block holds them as the int64 of the same bits (column codec, int64).
The physical hash is SHA-256 over every record before COL_END as written
(hash_record over offset, type, payload); the chain hash over the segment's
records, exactly what the next segment's PREV_HASH holds (docs/adr/0027).
"""

import hashlib
import itertools
import math
import os
import struct
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from compression import zstd
from dataclasses import dataclass

# CompactionFailed: defined in the domain, beside SegmentCompacted, and named
# here too, where it is raised: the store cancels a compaction on it
# (TimeSeriesStore.compaction_commit), and the application layer imports
# nothing from infrastructure. See its docstring for the options.
from gregoreo.facts.domain import (
    CompactionFailed,
    DomainEvent,
    Recorded,
    Sample,
    SampleAppended,
    SeriesId,
)
from gregoreo.facts.infrastructure.column_codec import (
    decode_block,
    encode_block,
    read_varint,
    unzstd,
    varint,
)
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    decode_entry,
    decode_record,
    decode_segment_header,
    encode_events,
    hash_record,
)
from gregoreo.facts.infrastructure.wal import (
    HEADER_SIZE,
    MAX_PAYLOAD_SIZE,
    WALCorrupted,
    parse_records,
)
from gregoreo.facts.infrastructure.wire import EntryType

FORMAT_VERSION = 1
# The most samples in one block. Bounded, not a series per block: a busy
# series in a 64 MiB segment doesn't fit one record, and a short query over
# it decodes only the blocks in its range (Prometheus' chunks hold 120
# samples, VictoriaMetrics' blocks 8192). 4096: a regular series' block is a
# few KiB compressed, far below a record, and its streams far below the
# codec's MAX_BLOCK_STREAMS; the per-block cost (its 12-byte SERIES_ID|LENGTH
# head and its 60-byte index entry; record framing is per record, shared by
# the blocks packed into it) is then under 0.02 bytes a sample. A block
# that would still be over COL_RECORD_TARGET (incompressible values) is
# halved until it fits.
MAX_BLOCK_SAMPLES = 4096
# How big a `.col` record gets: blocks are packed into records, and streams
# cut into records, up to this many bytes (docs/adr/0040, "Packed records").
# Three units, three sizes: the codec's block is the unit of encoding
# (MAX_BLOCK_SAMPLES), the record the unit of integrity (its CRC) and of sync
# (every append on a medium is synced, so a `.col` costs one fsync per
# record, on the writer thread), the file the unit of the physical hash. One
# block per record made fsyncs scale with the number of series (100k series,
# 100k fsyncs); packed, they scale with the file's
# size. Options were:
# - 64 KiB, the WAL's cap (chosen): about 50 fsyncs for a 3 MiB `.col`, and a
#   selective read of one block reads at most 64 KiB around it;
# - 1 MiB: about 3 fsyncs, but up to 1 MiB read per block, and a cap of its
#   own per kind of file, where the WAL keeps MAX_PAYLOAD_SIZE as its safety
#   cap (LEN is a u32; the cap bounds what recovery allocates for one record);
# - a medium capability for unsynced appends (2 fsyncs a file): a new medium
#   capability, which the record-file form exists to avoid; deferred.
# Why 64 KiB was chosen, measured on real data (docs/adr/0040,
# "Measurements", Linux, fdatasync): an 8 MiB segment of node_exporter
# samples makes a `.col` of 13 to 15 records, so 13 to 15 syncs per roll;
# 16 KiB would double that, 4 KiB make it about eight times, for a smaller
# read per block. Counts, not milliseconds: those stay internal (ADR 0046).
#
# Part of the on-disk format, not a tuning knob: streams are cut every
# COL_RECORD_TARGET bytes and blocks packed greedily under it, and `expand`
# holds a file to exactly that cut and that packing. A `.col` written under
# one value is refused under another (WALCorrupted: a start exits 65) as
# soon as a stream spans two records (test_col_record_target_is_part_of_
# the_format). So changing it needs a FORMAT_VERSION bump, with a reader for
# each version, or a migration of every `.col`. Above MAX_PAYLOAD_SIZE it
# can't go: no record can. A lower value must also make `expand` refuse a
# block larger than it (today the record cap bounds a block, and equals it).
COL_RECORD_TARGET = MAX_PAYLOAD_SIZE
# The longest segment a `.col` holds: END - START at most 2 GiB (docs/adr/0040,
# "Format bounds"). A format bound, checked before anything is decompressed,
# because it is what bounds RECORDS and FRAME (each no bigger than the
# segment's records): the physical hash is an unkeyed sha256, so a forged
# header with any END is cheap to reseal, and a stream bound of END - START
# alone would let a few KiB of zstd ask for gigabytes. Options were:
# - the `.col`'s size times zstd's best ratio: no bound at all, zstd's
#   run-length blocks reach ratios in the tens of thousands;
# - the store's configured segment_size: compacted.py doesn't know it, and
#   it can change between runs, so a `.col` valid when written would be
#   refused after a restart with a smaller one;
# - a constant of the format (chosen): 32 times the 64 MiB default, and the
#   largest zstd window there is. A longer segment is never compacted; it
#   stays a `.seg` (TenantLog.compactable skips it).
MAX_COL_SPAN = 2**31

_U8 = struct.Struct("<B")
_COL_HEADER = struct.Struct("<B16sQQ32s32s")
_COL_END = struct.Struct("<QI32s")
_BLOCK_HEAD = struct.Struct("<QI")  # SERIES_ID|LENGTH, before each block in a record
_INDEX_ENTRY = struct.Struct("<QQIIIQQdd")
_STREAMS = (RecordType.COL_RECORDS, RecordType.COL_FRAME, RecordType.COL_INDEX)
_U64 = 2**64
_INT64_MAX = 2**63 - 1
# A sample's entry in an EVENTS record, its TYPE byte included: the same size
# for every sample, so `skim` can count a sample's bytes without its values.
# Taken from the encoder the log writes samples with, never a layout copied
# here, so the two can't drift apart.
_SAMPLE_ENTRY_SIZE = len(encode_events([SampleAppended(SeriesId(0), Sample(0, 0.0))]).data)


@dataclass(frozen=True)
class BlockEntry:
    """One block in the index: where it is and what it holds.

    `offset`: the COL_BLOCK record's offset in the `.col`; `within` and
    `length`: where the block (its SERIES_ID|LENGTH head included) is in that
    record's payload, so it is read and decoded without its neighbours.
    Times are the WAL's (u64). The value range leaves NaN out (a staleness
    marker is no value), and is NaN when every value is.
    """

    series_id: int
    offset: int
    within: int
    length: int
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


@dataclass(frozen=True)
class ColHeader:
    """A `.col`'s first record: whose segment it is, and the hashes it chains by."""

    log_id: bytes
    start: int
    end: int
    prev_hash: bytes
    chain_hash: bytes


def _head_end(records: Sequence[tuple[int, int, bytes]], at: int) -> int:
    """Where the segment head that starts at `at` ends (after its SNAPSHOT_END).

    The frame of a segment's start, as SegmentReader reads it: SEGMENT_HEADER,
    SNAPSHOT records, SNAPSHOT_END. Its content is not checked here (whatever
    reads the snapshot checks it, from the `.col` as from the segment).
    """
    if at >= len(records) or records[at][1] != RecordType.SEGMENT_HEADER:
        raise WALCorrupted("segment does not begin with a header")
    at += 1
    while at < len(records) and records[at][1] == RecordType.SNAPSHOT:
        at += 1
    if at >= len(records) or records[at][1] != RecordType.SNAPSHOT_END:
        raise WALCorrupted("segment head has no snapshot end")
    return at + 1


def block_entry(
    series_id: int, place: tuple[int, int, int], ts: Sequence[int], values: Sequence[float]
) -> BlockEntry:
    def _value_range() -> tuple[float, float]:
        # The first of equal values wins (min/max keep the first), so -0.0 and
        # 0.0 in one block give one answer for one order: the index is derived
        # again by `expand` and must come out as the same bytes.
        numbers = [v for v in values if not math.isnan(v)]
        if not numbers:
            return math.nan, math.nan
        return min(numbers), max(numbers)

    low, high = _value_range()
    return BlockEntry(series_id, *place, len(ts), min(ts), max(ts), low, high)


def encode_index(blocks: Iterable[BlockEntry]) -> bytes:
    return b"".join(
        _INDEX_ENTRY.pack(
            e.series_id,
            e.offset,
            e.within,
            e.length,
            e.count,
            e.min_ts,
            e.max_ts,
            e.min_value,
            e.max_value,
        )
        for e in blocks
    )


def _decode_index(stream: bytes) -> tuple[BlockEntry, ...]:
    if len(stream) % _INDEX_ENTRY.size:
        raise WALCorrupted(f"index of {len(stream)} bytes is not whole entries")
    return tuple(BlockEntry(*fields) for fields in _INDEX_ENTRY.iter_unpack(stream))


def framed_blocks(payload: bytes) -> list[tuple[int, int]]:
    """(within, length) of each block in a COL_BLOCK payload, which they must fill."""
    places, at = [], 0
    while at < len(payload):
        if at + _BLOCK_HEAD.size > len(payload):
            raise WALCorrupted("a block runs past its record")
        _, length = _BLOCK_HEAD.unpack_from(payload, at)
        size = _BLOCK_HEAD.size + length
        if at + size > len(payload):
            raise WALCorrupted("a block runs past its record")
        places.append((at, size))
        at += size
    if not places:
        raise WALCorrupted("a column block record holds no block")
    return places


def _unstreamed(payloads: Sequence[bytes], limit: int) -> bytes:
    """A stream back from its records, in the one cut `_stream_records` makes;
    at most `limit` bytes of it (the zstd-bomb guard)."""
    if not payloads:
        return b""
    if any(len(p) != COL_RECORD_TARGET for p in payloads[:-1]) or not payloads[-1]:
        raise WALCorrupted("stream record of the wrong size")
    stream = unzstd(b"".join(payloads), limit)
    # `_stream_records` writes no record for an empty stream, so a frame of
    # nothing is a second encoding of it.
    if not stream:
        raise WALCorrupted("a stream record for an empty stream")
    return stream


def build(log_id: bytes, start: int, records: Sequence[tuple[int, int, bytes]]) -> Built:
    """The `.col` records of a closed segment, proven to expand back to `records`.

    `records`: the segment's (lsn, type, payload), from SEGMENT_HEADER to its
    last. ValueError if it is not the segment of `log_id` at `start`;
    WALCorrupted if its records don't decode; CompactionFailed if the
    result doesn't expand to exactly `records` (the builder's own check,
    docs/adr/0040, "Lossless, proven by the builder").
    """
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
    if end - start > MAX_COL_SPAN:
        raise CompactionFailed(
            f"segment {start} spans {end - start} bytes, over MAX_COL_SPAN {MAX_COL_SPAN}"
        )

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

    # The series is passed: the loop below rebinds `series_id`, `ts` and `values`.
    def _blocks(
        series_id: int, ts: Sequence[int], values: Sequence[float]
    ) -> Iterator[tuple[bytes, int, int]]:
        """(block with its head, start, stop) per block of one series' samples, in order.

        Cut every MAX_BLOCK_SAMPLES, and a block over COL_RECORD_TARGET (head
        included) halved until it fits (one sample always does: about 40
        bytes). Options were sizing by bytes up front (a guess at what zstd
        will make of them) or this, which measures.
        """
        at = 0
        while at < len(ts):
            size = min(MAX_BLOCK_SAMPLES, len(ts) - at)
            while True:
                block = encode_block(
                    [_to_int64(t) for t in ts[at : at + size]], values[at : at + size]
                )
                if _BLOCK_HEAD.size + len(block) <= COL_RECORD_TARGET:
                    break
                size //= 2
            yield _BLOCK_HEAD.pack(series_id, len(block)) + block, at, at + size
            at += size

    def _to_int64(t: int) -> int:
        """A WAL timestamp (u64) as the int64 of the same bits, what the codec holds.

        Options were refusing timestamps of 2**63 and over (the WAL takes them,
        so compaction would fail on a segment the log accepted) or an offset of
        2**63 (every real timestamp would then be a large negative number, nine
        bytes for each block's first one); this keeps every real timestamp as
        it is and the rest exact.
        """
        return t - _U64 if t > _INT64_MAX else t

    def _pack() -> list[bytes]:
        """Blocks (heads included) into COL_BLOCK payloads: greedily, in order, each
        payload as full as COL_RECORD_TARGET allows.

        Greedy and in order, so one list of blocks has one packing, which
        `expand` can hold a file to (no record that could have taken the next
        one's first block). Options were a best-fit packing (a few percent fewer
        records, but blocks out of series order and a packing that is a search,
        not a rule) or this.
        """
        payloads: list[bytearray] = []
        for block in blocks:
            if not payloads or len(payloads[-1]) + len(block) > COL_RECORD_TARGET:
                payloads.append(bytearray())
            payloads[-1] += block
        return [bytes(p) for p in payloads]

    def _stream_records(rtype: int, stream: bytes) -> list[tuple[int, bytes]]:
        """A stream as records: one zstd frame of it, cut every COL_RECORD_TARGET bytes.

        Cut after compression, so every record but the last is full: a stream
        costs as few records (and syncs) as its compressed size allows. Options
        were a zstd frame per record, cut before compression (the earlier
        layout: a cut independent of the compressor, but 63 KiB of index
        compresses to a few KiB, so records were mostly empty) or this; the cut
        here depends only on the frame's bytes, so it is a rule too. The frame
        is read whole, which every reader of a stream does anyway.
        """
        if not stream:
            return []
        frame = zstd.compress(stream)
        return [
            (rtype, frame[at : at + COL_RECORD_TARGET])
            for at in range(0, len(frame), COL_RECORD_TARGET)
        ]

    def _with_offsets() -> list[tuple[int, int, bytes]]:
        """`out` as (offset, type, payload), as a record file from 0 assigns them on append."""
        placed, offset = [], 0
        for rtype, payload in out:
            placed.append((offset, rtype, payload))
            offset += HEADER_SIZE + len(payload)
        return placed

    blocks, spans = [], []
    for series_id in series:
        ts, values = samples[series_id]
        for block, a, b in _blocks(series_id, ts, values):
            blocks.append(block)
            spans.append((series_id, ts[a:b], values[a:b]))
    # Where each block landed: its record's offset, and its place in it.
    offset = sum(HEADER_SIZE + len(p) for _, p in out)
    index: list[BlockEntry] = []
    spans_left = iter(spans)
    for payload in _pack():
        for within, length in framed_blocks(payload):
            series_id, ts, values = next(spans_left)
            index.append(block_entry(series_id, (offset, within, length), ts, values))
        out.append((RecordType.COL_BLOCK, payload))
        offset += HEADER_SIZE + len(payload)
    out += _stream_records(RecordType.COL_RECORDS, bytes(items))
    out += _stream_records(RecordType.COL_FRAME, bytes(frame))
    index_records = _stream_records(RecordType.COL_INDEX, encode_index(index))
    index_offset = sum(HEADER_SIZE + len(p) for _, p in out)
    out += index_records
    physical = hashlib.sha256()
    for record in _with_offsets():
        hash_record(physical, *record)
    out.append(
        (RecordType.COL_END, _COL_END.pack(index_offset, len(index_records), physical.digest()))
    )

    # The builder's check: what it wrote expands to exactly what it read.
    # Through `expand` itself, the reader every later read goes through, not
    # a second decoder of its own that could agree with the builder's bugs.
    try:
        rebuilt = list(expand(_with_offsets()))
    except WALCorrupted as error:
        raise CompactionFailed(f"the .col of segment {start} is refused: {error}") from error
    if rebuilt != records:
        raise CompactionFailed(f"the .col of segment {start} does not expand to the segment")
    return Built(out, physical.digest())


def build_from_path(path: str, log_id: bytes, start: int) -> Built:
    """`build` over the closed segment file at `path`: what the compaction child runs.

    The child process of `ingest` (compactor.py) gets this function, the
    path of `wal/<start>.seg` and the log's id; it reads the file, builds,
    and sends the `Built` back. Module-level and with plain arguments, so a
    spawned child can unpickle it by name.

    Read-only, by construction: one O_RDONLY descriptor, the whole file
    read, the records parsed strictly (`parse_records`): a closed segment is
    whole, so a torn tail or any invalid byte is WALCorrupted, and nothing
    is cut. Options were `WriteAheadLog(path).recover(strict=True)`, which
    opens the file read-write (and creates it if retention deleted it in
    the meantime), and whose non-strict recover syncs (docs/adr/0039): a
    second process that may write or sync a segment is a second writer on
    the medium, which docs/adr/0040 rules out (only the writer thread
    changes the medium). Or this.

    Read whole: a segment is at most `segment_size` (64 MiB by default), in
    the child's memory, not the writer's; the records are then held once
    more as tuples. Options were reading record by record with pread (two
    reads per record, for memory the child can spare) or this.

    FileNotFoundError if the file is gone (retention deleted the segment
    after the job was handed out): the Compactor logs it as a failed build.
    """
    # O_CLOEXEC as for every fd we open (wal.py): nothing the child might
    # start inherits it.
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    try:
        # To EOF, in 1 MiB reads: a read may return less than asked, and the
        # file's end is where read returns nothing.
        chunks = []
        while chunk := os.read(fd, 1 << 20):
            chunks.append(chunk)
    finally:
        os.close(fd)
    return build(log_id, start, parse_records(b"".join(chunks), start))


def read_header(record: tuple[int, int, bytes]) -> ColHeader:
    """A `.col`'s COL_HEADER; WALCorrupted for any other record or version.

    Alone, for what must be known of a `.col` that may be unfinished: which
    log and segment it belongs to (recovery reads only this of one it is
    about to delete).
    """
    _, rtype, payload = record
    if rtype != RecordType.COL_HEADER or len(payload) != _COL_HEADER.size:
        raise WALCorrupted("a .col does not begin with its header")
    version, *fields = _COL_HEADER.unpack(payload)
    if version != FORMAT_VERSION:
        raise WALCorrupted(f".col format version {version}, not {FORMAT_VERSION}")
    header = ColHeader(*fields)
    if header.end < header.start:
        raise WALCorrupted(f"the .col's segment ends at {header.end}, before it starts")
    if header.end - header.start > MAX_COL_SPAN:
        raise WALCorrupted(
            f"the .col's segment spans {header.end - header.start} bytes, "
            f"over MAX_COL_SPAN {MAX_COL_SPAN}"
        )
    return header


def _parse_end(record: tuple[int, int, bytes]) -> tuple[int, int, bytes]:
    """COL_END's fields; its type is the caller's to check (is_complete)."""
    _, _, payload = record
    if len(payload) != _COL_END.size:
        raise WALCorrupted("bad .col end")
    return _COL_END.unpack(payload)


def end_hash(payload: bytes) -> bytes:
    """The physical hash a COL_END payload carries; WALCorrupted if it is not one's size."""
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
        raise WALCorrupted(f"the .col end points at {count} index records of {len(col)}")
    records = col[first:-1]
    where = records[0][0] if records else col[-1][0]
    if where != index_offset or any(r[1] != RecordType.COL_INDEX for r in records):
        raise WALCorrupted("the .col end points at no index")
    return records


def read_index(col: Iterable[tuple[int, int, bytes]]) -> ColIndex:
    """The header's fields and the block index of a whole `.col`; WALCorrupted
    if it is unfinished or its header, end or index don't decode.

    No physical hash: a selective read checks what it reads by its records'
    CRCs, and `expand` checks the whole file.

    A codec half fuzzed on its own: gregoreo's readers reach the index
    through their own paths, so nothing in gregoreo calls this; the `.col`
    tests, the decoder fuzz and the size benches read a whole file's index
    with it. The dead-code gate keeps it by name (vulture_whitelist.py).
    """
    records = list(col)
    if not is_complete(records):
        raise WALCorrupted("a .col without its end: unfinished")
    header = read_header(records[0])
    # The bomb guard's bound, from what the file holds: a block takes at
    # least its head in a COL_BLOCK record, so there are no more entries
    # than that allows.
    block_bytes = sum(len(p) for _, rtype, p in records if rtype == RecordType.COL_BLOCK)
    limit = block_bytes // _BLOCK_HEAD.size * _INDEX_ENTRY.size
    blocks = _decode_index(_unstreamed([p for _, _, p in _index_records(records)], limit))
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


# What a selective read reads a `.col` through: `read(at)` yields the file's
# records (offset, type, payload) from offset `at` on, as RecordFile.read
# does. Lazily: a reader takes the first record and stops, so one record is
# read from the medium, not the rest of the file after it.
type ReadFrom = Callable[[int], Iterator[tuple[int, int, bytes]]]

# COL_END's size as a record, header included: it is fixed, and the last
# record, so it is found from the file's end without reading anything else.
END_RECORD_SIZE = HEADER_SIZE + _COL_END.size


def _record_of(read: ReadFrom, at: int, rtype: int, what: str) -> tuple[int, int, bytes]:
    """The record at offset `at`, which must be of type `rtype`; WALCorrupted otherwise.

    Its offset checked, not only its type: MemoryRecordFile.read from an
    offset inside a record yields the next record (it refuses the start only
    once read to the end, which a reader taking one record never does), and
    a record further on is not the one asked for.
    """
    record = next(read(at), None)
    if record is None or record[0] != at or record[1] != rtype:
        raise WALCorrupted(f"no {what} record at {at} of the .col")
    return record


def read_tail(read: ReadFrom, end: int) -> ColIndex:
    """A complete `.col`'s header and index, read from its end: COL_END (the last
    record, of a fixed size, so at `end` minus END_RECORD_SIZE), the INDEX
    records it points at, and COL_HEADER. WALCorrupted if they aren't there
    or don't decode.

    What a selective read reads before any block: the header, the index and the
    end, never the blocks or the other streams. Options for finding the last
    record were scanning the file to its end (every record read, blocks
    included, to find the last: the whole file per query), keeping every
    `.col`'s index in memory from recovery on (a few MiB per 100k series per
    segment, and a second place the index lives), or this: COL_END is
    fixed-size, so its offset is the file's end minus its size, and the medium
    reads from an offset.

    Checked as `read_index` checks it (no physical hash: a selective read
    checks what it reads by its records' CRCs), with one bound of its own:
    the index's zstd-bomb guard counts the blocks the file can hold from
    INDEX_OFFSET (every record before the index; the blocks are among them),
    where `read_index` counts the COL_BLOCK bytes it has read. Looser by the
    head and the other streams, which are a small part of a `.col`; still
    a bound from what the file holds.
    """
    at = end - END_RECORD_SIZE
    if at < 0:
        raise WALCorrupted(f"a .col of {end} bytes has no room for its end")
    last = _record_of(read, at, RecordType.COL_END, "end")
    index_offset, count, _ = _parse_end(last)
    tail = list(itertools.islice(read(index_offset), count + 1))
    # The INDEX_COUNT records from INDEX_OFFSET on, and right after them the
    # end: a count or an offset that is off reads past it or stops short.
    if (
        len(tail) != count + 1
        or tail[0][0] != index_offset
        or tail[-1] != last
        or any(r[1] != RecordType.COL_INDEX for r in tail[:-1])
    ):
        raise WALCorrupted("the .col end points at no index")
    header = read_header(_record_of(read, 0, RecordType.COL_HEADER, "header"))
    limit = index_offset // _BLOCK_HEAD.size * _INDEX_ENTRY.size
    blocks = _decode_index(_unstreamed([p for _, _, p in tail[:-1]], limit))
    _check_index_order(blocks)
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


def _check_index_order(blocks: Sequence[BlockEntry]) -> None:
    """WALCorrupted unless the entries are in the order `build` writes them:
    strictly ascending by (series_id, min_ts), and a series' blocks apart in
    time (each one's min_ts after the previous one's max_ts).

    What a range read needs of an index it trusts to pick blocks: `select`
    holds every block it decodes to its entry, but two entries naming the
    same block (or two blocks of one series that overlap in time) would each
    pass that check and return their samples twice, and entries out of order
    would return them out of the read API's order. Checked on the entries
    alone, so it decodes nothing. Options were checking it in `select`, as
    blocks are decoded (a duplicate whose first copy was skipped by its
    range would still pass), or checking nothing (`expand` catches it, but
    only at build and in a full read, `gregoreo verify`, and a read between
    them would return the wrong data); this leaves one lie a range read
    can't see: an entry left out, or a range that sends the read past its
    block.
    """
    for before, after in itertools.pairwise(blocks):
        if (before.series_id, before.min_ts) >= (after.series_id, after.min_ts) or (
            before.series_id == after.series_id and after.min_ts <= before.max_ts
        ):
            raise WALCorrupted("the .col's index is out of order")


def select(
    blocks: Iterable[BlockEntry],
    read: ReadFrom,
    series_ids: Collection[int],
    start_ts: int,
    end_ts: int,
) -> Iterator[tuple[int, int, float]]:
    """(series_id, timestamp, value) of the samples of `series_ids` with
    `start_ts <= timestamp < end_ts`, from the blocks of an index (`blocks`,
    ColIndex.blocks) whose time range overlaps that; in block order, which in
    a `.col` is series ascending, a series' samples in log order. Only those
    blocks are read and decoded (read_block), each from its record, read
    once for the blocks it holds in a row. WALCorrupted for a block that
    isn't where, or what, the index says, and for a record it reads that
    isn't blocks filling it, as `expand` frames it. What it returns is
    correct; that it returns is no proof the file is whole (a full read,
    `expand`, checks the rest).

    The index picks the blocks, and a block's range decides by its entry:
    a block whose entry is wrong is either skipped (a read can't know
    without decoding it, which is what the index saves; `expand` checks the
    whole file against its index, and `gregoreo verify`, the full read, runs
    it: a local start reads no `.col`) or decoded, and then
    held to its entry here. Options were trusting a decoded block too (an
    index that lies would then send a read the wrong series or times
    silently) or checking every field (the value range too: no read
    depends on it yet).
    """
    if start_ts >= end_ts:
        return  # empty: a block spanning the point would overlap it, but hold nothing
    record: tuple[int, int, bytes] | None = None
    places: set[tuple[int, int]] = set()
    for entry in blocks:
        if entry.series_id not in series_ids:
            continue
        if entry.max_ts < start_ts or entry.min_ts >= end_ts:
            continue
        if record is None or record[0] != entry.offset:
            record = _record_of(read, entry.offset, RecordType.COL_BLOCK, "block")
            # The rule: the record a range read decodes from must frame
            # exactly as `expand` frames it (blocks head to head that fill
            # it), and the entry must be one of those blocks. read_block
            # alone checks only the block the entry names, so a record with
            # bytes past its last block (or an entry naming bytes inside a
            # block that happen to decode as one) gave a range read samples
            # no block of the file holds as `expand` reads it.
            #
            # What this buys: whatever a range read returns is correct data
            # (a block of the record's framing, decoded and held to its
            # entry). What it does not: a range read can still succeed on a
            # file a full read refuses. Damage elsewhere (a sibling block
            # of this record that doesn't decode, blocks out of series
            # order, a wrong value range, the packing rule, records the read
            # never touches) is found by the full read, `gregoreo verify`,
            # not here: a local start reads no `.col`.
            #
            # Options were: checking nothing more (a range read could return
            # bytes that are no block of the file); decoding every block of
            # the record (all its zstd to return one block: the cost the
            # index exists to save); or this: walking the record's block
            # heads, 12 bytes each, no zstd, once per record read. Its cost
            # grows with the blocks per record: a few microseconds for a
            # record of a few long blocks; about 0.3 ms, ~35 times one
            # block's decode, when one block is wanted from a 64 KiB record
            # of 1,722 one-sample blocks.
            places = set(framed_blocks(record[2]))
        if (entry.within, entry.length) not in places:
            raise WALCorrupted(f"the .col's index names no block of its record at {entry.offset}")
        series_id, ts, values = read_block(record[2], entry.within, entry.length)
        # `not ts` first: an empty block has no min (a builder writes none).
        if (
            not ts
            or series_id != entry.series_id
            or (len(ts), min(ts), max(ts)) != (entry.count, entry.min_ts, entry.max_ts)
        ):
            raise WALCorrupted(f"the .col's index does not describe its block at {entry.offset}")
        for t, value in zip(ts, values, strict=True):
            if start_ts <= t < end_ts:
                yield series_id, t, value


def read_block(payload: bytes, within: int, length: int) -> tuple[int, list[int], list[float]]:
    """The block at `within`, `length` bytes long, of a COL_BLOCK payload: its
    series id, timestamps (the WAL's u64) and values; WALCorrupted otherwise.

    Decodes that block only, not its neighbours: the place comes from the
    index (BlockEntry.within, .length), and the block's own head must agree.
    """
    if within < 0 or within + _BLOCK_HEAD.size > len(payload):
        raise WALCorrupted("not a block of its record")
    series_id, size = _BLOCK_HEAD.unpack_from(payload, within)
    if _BLOCK_HEAD.size + size != length or within + length > len(payload):
        raise WALCorrupted("not a block of its record")
    ts, values = decode_block(
        payload[within + _BLOCK_HEAD.size : within + length], MAX_BLOCK_SAMPLES
    )
    times = [t % _U64 for t in ts]
    # A series' samples strictly increase in time (the registry refuses one
    # that isn't newer than its series' newest, OutOfOrderSample), so a block
    # `build` writes does too, and one whose times repeat or go back is a
    # forgery: its first and last times and its count can still match its
    # index entry, which is all `select` holds a block to. Refused here, in
    # the one reader of a block that `select` and `expand` share, so a range
    # read never returns a sample twice or out of order, and `expand` says
    # what is wrong before its chain hash would. Options were:
    # - in the column codec's decode_block: it holds times as int64, and a
    #   WAL time of 2**63 or more is a negative int64 there (_to_int64), so
    #   a series crossing 2**63 would read as going back; the order is a
    #   property of the WAL's u64 times, which this function gives back;
    # - in `select` and `expand` each: two copies of one rule;
    # - not at all (the chain hash catches it in `expand`): a range read,
    #   which checks no chain, would return the forged samples.
    # The cost is one pass over a block's times as it is decoded.
    if any(a >= b for a, b in itertools.pairwise(times)):
        raise WALCorrupted("a block's times do not increase")
    return series_id, times, values


@dataclass(frozen=True)
class Skimmed:
    """What deleting a `.col`'s segment needs of it (TenantLog.delete_segment).

    `events`: every event of the segment that is not a sample, at its LSN,
    in log order: definitions, drops, facts, deliveries.
    """

    events: list[Recorded[DomainEvent]]


def skim(col: Iterable[tuple[int, int, bytes]]) -> Skimmed:
    """A whole `.col` checked and read without decoding a block: its events other
    than samples, from RECORDS and FRAME. WALCorrupted for what it checks and
    finds wrong.

    What retention needs of a segment it deletes: the log's catalog check
    looks at the definitions and drops. `expand` gave them before, at the cost of decoding every
    block on the writer thread: 1.66 s for an 8 MiB segment (640 series,
    334,720 samples), where deleting the same segment as a `.seg` takes
    0.31 s and skimming its `.col` 0.12 s (docs/adr/0040, "Measurements").
    Retention runs between batches, so that was a writer stall per deleted
    segment, and compaction must never stall the writer (docs/adr/0040).

    Checked, as `expand` checks them: the file (complete, each record at its
    offset, the physical hash, the header against the segment's), its
    layout, the index's order (read_tail's rule), RECORDS and FRAME put back
    together at the segment's LSNs, ending at its END. Not checked: the
    blocks (none is decoded) and so the chain hash, which is over the
    rebuilt records, samples included. Options were:
    - `expand`, everything checked: the stall above;
    - the index only, no RECORDS or FRAME: no catalog check, so a bug that
      left a definition or a drop out of the catalog would bring a series
      back (docs/adr/0030) once its segment went;
    - this: the physical hash still catches every flipped or torn byte, a
      block's included; what gets past it is a forgery (the hash is
      unkeyed), and a forged block in a segment being deleted is deleted
      with it.

    FRAME is walked code by code, a sample's code counting its entry's
    fixed size (_SAMPLE_ENTRY_SIZE) toward the record's: that is how a
    definition's LSN is known without the samples before it.
    """
    records = list(col)
    layout = _layout(records)
    header = layout.header
    items, frame = _records_and_frame(layout)
    # The index's bomb guard, as read_index's: a block takes at least its
    # head in a COL_BLOCK record, so there are no more entries than that.
    block_bytes = sum(len(p) for _, _, p in layout.blocks)
    limit = block_bytes // _BLOCK_HEAD.size * _INDEX_ENTRY.size
    blocks = _decode_index(_unstreamed([p for _, _, p in layout.streams[2]], limit))
    _check_index_order(blocks)
    # The series the index names: what a FRAME code may point at.
    series = len({e.series_id for e in blocks})

    lsn = header.start + sum(HEADER_SIZE + len(p) for _, _, p in records[1 : layout.head_end])
    events: list[Recorded[DomainEvent]] = []
    item_at = frame_at = 0
    while frame_at < len(frame):
        rtype = frame[frame_at]
        frame_at += 1
        if rtype != RecordType.EVENTS:
            item, item_at = _next_item(items, item_at)
            size = len(item)
            events += decode_record(lsn, rtype, item)
        else:
            count, frame_at = read_varint(frame, frame_at)
            if count == 0:
                raise WALCorrupted("an events record of no entries in the frame")
            size = 0
            for _ in range(count):
                code, frame_at = read_varint(frame, frame_at)
                if code == 0:
                    item, item_at = _next_item(items, item_at)
                    events += _non_sample(lsn + HEADER_SIZE + size, item)
                    size += len(item)
                elif code > series:
                    raise WALCorrupted(f"the frame points at series {code} of {series}")
                else:
                    size += _SAMPLE_ENTRY_SIZE
        # As `expand` holds each rebuilt record: within a record's cap, and
        # within the segment's END, checked before the LSN moves past it.
        if size > MAX_PAYLOAD_SIZE:
            raise WALCorrupted(f"a rebuilt record of {size} bytes")
        if lsn + HEADER_SIZE + size > header.end:
            raise WALCorrupted(f"the .col's segment runs past its header's end {header.end}")
        lsn += HEADER_SIZE + size
    if item_at != len(items):
        raise WALCorrupted("records in the .col no record holds")
    if lsn != header.end:
        raise WALCorrupted(f"the .col's segment ends at {lsn}, its header says {header.end}")
    return Skimmed(events)


def expand(col: Iterable[tuple[int, int, bytes]]) -> Iterator[tuple[int, int, bytes]]:
    """The segment's records (lsn, type, payload) a `.col` holds, byte for byte.

    `col`: the `.col`'s records as a medium reads them, (offset, type,
    payload) from offset 0. WALCorrupted for an unfinished file, a physical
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

    def _expand(records: list[tuple[int, int, bytes]]) -> list[tuple[int, int, bytes]]:
        layout = _layout(records)
        header, head_end, blocks, streams = (
            layout.header,
            layout.head_end,
            layout.blocks,
            layout.streams,
        )
        items, frame = _records_and_frame(layout)

        samples: dict[int, list[tuple[int, float]]] = {}
        derived: list[BlockEntry] = []
        previous = b""
        for block_offset, _, payload in blocks:
            places = framed_blocks(payload)
            # Packed as `build` packs: no record that could have taken the next
            # one's first block. One list of blocks, one packing.
            if previous and len(previous) + places[0][1] <= COL_RECORD_TARGET:
                raise WALCorrupted("column blocks packed apart that fit one record")
            previous = payload
            for within, length in places:
                series_id, ts, values = read_block(payload, within, length)
                # What `build` writes and nothing else: no empty block (one past
                # MAX_BLOCK_SAMPLES, read_block refused), series ascending with a
                # series' blocks together.
                if not ts:
                    raise WALCorrupted("column block of 0 samples")
                # Ascending, equal allowed: a series' blocks then can't be apart.
                if derived and series_id < derived[-1].series_id:
                    raise WALCorrupted("column blocks out of series order")
                samples.setdefault(series_id, []).extend(zip(ts, values, strict=True))
                derived.append(block_entry(series_id, (block_offset, within, length), ts, values))
        # A series' blocks apart in time, as each block's own times are
        # (read_block): the order read_tail holds an index to, held here to the
        # blocks themselves, so the samples put back in a series' records are in
        # time order without waiting for the chain hash to say so.
        _check_index_order(derived)
        # The index is derived from the blocks; a stored one that says other
        # things would send selective reads to the wrong blocks.
        expected = encode_index(derived)
        if _unstreamed([p for _, _, p in streams[2]], len(expected)) != expected:
            raise WALCorrupted("the .col's index is not its blocks'")

        series = list(samples)
        pending = {series_id: iter(s) for series_id, s in samples.items()}
        item_at = 0

        out = [(0, rtype, payload) for _, rtype, payload in records[1:head_end]]
        # The LSN of the record being rebuilt, as skim tracks it: each item is
        # checked at its real LSN, since a decision's BACK is refused when it
        # reaches before LSN 0, and a placeholder LSN would refuse every one.
        # The chain hash below checks the LSNs themselves.
        lsn = header.start + sum(HEADER_SIZE + len(p) for _, _, p in out)
        frame_at = 0
        while frame_at < len(frame):
            rtype = frame[frame_at]
            frame_at += 1
            if rtype != RecordType.EVENTS:
                item, item_at = _next_item(items, item_at)
                out.append((0, rtype, item))
                lsn += HEADER_SIZE + len(item)
                continue
            count, frame_at = read_varint(frame, frame_at)
            if count == 0:
                raise WALCorrupted("an events record of no entries in the frame")
            parts, size = [], 0
            for _ in range(count):
                code, frame_at = read_varint(frame, frame_at)
                if code == 0:
                    item, item_at = _next_item(items, item_at)
                    # Checked here; decoded again with the rest.
                    _non_sample(lsn + HEADER_SIZE + size, item)
                    parts.append(item)
                    size += len(item)
                    continue
                if code > len(series):
                    raise WALCorrupted(f"the frame points at series {code} of {len(series)}")
                series_id = series[code - 1]
                t, value = next(pending[series_id], (None, 0.0))
                if t is None:
                    raise WALCorrupted(f"the frame points past series {series_id}'s samples")
                # Through the encoder the log writes samples with, never the
                # byte layout copied here: the two can't drift apart.
                event = SampleAppended(SeriesId(series_id), Sample(t, value))
                parts.append(encode_events([event]).data)
                size += _SAMPLE_ENTRY_SIZE
            out.append((0, rtype, b"".join(parts)))
            lsn += HEADER_SIZE + size
        if item_at != len(items):
            raise WALCorrupted("records in the .col no record holds")
        if any(next(rest, None) is not None for rest in pending.values()):
            raise WALCorrupted("samples in the .col no record holds")

        # At their LSNs: a record's LSN is where the one before it ends.
        lsn, chain, logical = header.start, hashlib.sha256(), []
        for _, rtype, payload in out:
            if len(payload) > MAX_PAYLOAD_SIZE:
                raise WALCorrupted(f"a rebuilt record of {len(payload)} bytes")
            # Before hashing, not only after the loop: END is a u64, so every LSN
            # at or below it packs as one, and a START near 2**64 can't make an
            # LSN that doesn't (struct.error, not WALCorrupted). This one check
            # also refuses an END below START.
            if lsn + HEADER_SIZE + len(payload) > header.end:
                raise WALCorrupted(f"the .col's segment runs past its header's end {header.end}")
            hash_record(chain, lsn, rtype, payload)
            logical.append((lsn, rtype, payload))
            lsn += HEADER_SIZE + len(payload)
        if lsn != header.end:
            raise WALCorrupted(f"the .col's segment ends at {lsn}, its header says {header.end}")
        if chain.digest() != header.chain_hash:
            raise WALCorrupted("the .col's chain hash does not match its records")
        return logical

    yield from _expand(list(col))


@dataclass(frozen=True)
class _Layout:
    """A whole `.col` checked as a file, nothing decoded: its header, where its
    segment head ends, and its runs of COL_BLOCK records and of each stream's."""

    header: ColHeader
    head_end: int
    blocks: list[tuple[int, int, bytes]]
    streams: list[list[tuple[int, int, bytes]]]  # RECORDS, FRAME, INDEX


def _layout(records: list[tuple[int, int, bytes]]) -> _Layout:
    """The checks `expand` and `skim` share, none of which decodes a block or a
    stream: complete, every record at its offset, the physical hash, the
    header and the segment header agreeing, the sections in their order,
    and COL_END pointing at the whole index."""

    def _run(at: int, rtype: int) -> int:
        while at < len(records) and records[at][1] == rtype:
            at += 1
        return at

    if not is_complete(records):
        raise WALCorrupted("a .col without its end: unfinished")
    offset, physical = 0, hashlib.sha256()
    for record in records[:-1]:
        if record[0] != offset:
            raise WALCorrupted(f".col record at {record[0]}, expected at {offset}")
        hash_record(physical, *record)
        offset += HEADER_SIZE + len(record[2])
    if records[-1][0] != offset:
        raise WALCorrupted(f".col end at {records[-1][0]}, expected at {offset}")
    _, _, physical_hash = _parse_end(records[-1])
    if physical.digest() != physical_hash:
        raise WALCorrupted("the .col's physical hash does not match")
    header = read_header(records[0])

    # The sections, each a run of one record type, in their order.
    head_end = _head_end(records, 1)
    segment = decode_segment_header(records[1][1], records[1][2])
    if (segment.log_id, segment.start, segment.prev_hash) != (
        header.log_id,
        header.start,
        header.prev_hash,
    ):
        raise WALCorrupted("the .col's header is not its segment's")
    runs, at = [], head_end
    for rtype in (RecordType.COL_BLOCK, *_STREAMS):
        stop = _run(at, rtype)
        runs.append(records[at:stop])
        at = stop
    if at != len(records) - 1:
        raise WALCorrupted(f"record of type {records[at][1]} out of place in a .col")
    blocks, *streams = runs
    # COL_END says where the index is; it must be the whole run, not a part.
    if list(_index_records(records)) != streams[-1]:
        raise WALCorrupted("the .col end points at part of its index")
    return _Layout(header, head_end, blocks, streams)


def _records_and_frame(layout: _Layout) -> tuple[bytes, bytes]:
    """The RECORDS and FRAME streams, each at most the segment's span.

    Bomb guards: RECORDS and FRAME are no bigger than the segment's own
    records (an item is a payload or an entry plus a varint shorter than
    the record header it stands for; a frame entry is shorter than the
    entry). The INDEX has a bound of its own: one entry per block.
    """
    span = layout.header.end - layout.header.start  # within MAX_COL_SPAN: read_header checked
    items, frame = (_unstreamed([p for _, _, p in run], span) for run in layout.streams[:2])
    return items, frame


def _next_item(items: bytes, at: int) -> tuple[bytes, int]:
    """The RECORDS item at `at`, and where the next one starts."""
    length, start = read_varint(items, at)
    if start + length > len(items):
        raise WALCorrupted("a .col record runs past its stream")
    return items[start : start + length], start + length


def _non_sample(lsn: int, item: bytes) -> list[Recorded[DomainEvent]]:
    """An EVENTS entry from RECORDS, at `lsn` (the entry's own): one that is not
    a sample, as `build` stores them. A sample here, or two entries in one
    item, would rebuild the same bytes from a file `build` never writes, so
    the format would have two encodings of one segment.

    Read alone, through `decode_entry`, never as a record of one entry: a
    decision is an entry of its sample's record and is refused out of it (no
    sample before it), and its cause is `lsn` less its BACK, which only the
    entry's real LSN gives. Its pairing with the sample is what the entry
    alone can't show; the physical hash, and `expand`'s chain hash over the
    rebuilt records, guard it.
    """
    # Refused here, before decode_entry, to keep the one message every
    # refusal of a .col item that `build` never writes has had.
    if item[:1] == bytes([EntryType.SAMPLE]):
        raise WALCorrupted("an entry in the .col's records is not one non-sample")
    return [decode_entry(lsn, item)]
