"""The series catalog (docs/adr/0025, docs/adr/0030): its records' codec, and one
generation read whole and checked.

Bytes and records only: which generation is current, when one is written and
what the log says of its entries is the log's business (open_log.py,
log_reader.py, and the writer in `ingest`).
"""

import hashlib
import struct
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass

from gregoreo.facts.domain import (
    DomainEvent,
    Recorded,
    SeriesDefined,
    SeriesId,
    TooLargeForTheLog,
)
from gregoreo.facts.infrastructure.event_log import (
    HASH_SIZE,
    LOG_ID_SIZE,
    RecordType,
    decode_definition,
    encode_definition,
    hash_record,
)
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted

# What a generation's file name is made of (catalog_name), and read back by.
CATALOG_PREFIX, CATALOG_SUFFIX = "series.", ".catalog"
# A catalog entry: WAL_LSN, then the definition as the WAL stores it
# (SERIES_ID|LABELS_COUNT|labels, see event_log.py). The LSN says where the
# definition is in the log: recovery uses it to tell definitions whose
# segment is gone (only the catalog has them) from those it will meet in a
# segment, and to check that the two agree.
ENTRY_LSN = struct.Struct("<Q")
# A CATALOG_DROPS payload (docs/adr/0030): DROP_LSN|COUNT, then COUNT x
# SERIES_ID u64, ascending; DROP_LSN is that of the SERIES_DROPPED record.
# Only which series and where, not the reason, note or time: what keeps a
# series dropped once its record's segment is gone is the first, and the
# reason, note and time are in the audit log (docs/adr/0031). One entry per record,
# never split: its 12 bytes of head are fewer than the record's 15 (reason,
# time, note length, count), so whatever fits the record fits the entry.
_DROPS = struct.Struct("<QI")
_SERIES_ID = struct.Struct("<Q")
# CATALOG_HEADER payload: LOG_ID|NEXT_SERIES_ID u64. CATALOG_END payload:
# COUNT u32|SHA-256 of the records between the header and the end, each
# hashed as a segment's are (LSN|TYPE|LENGTH|payload, see hash_record).
_CATALOG_HEADER = struct.Struct("<16sQ")
_CATALOG_END = struct.Struct("<I32s")


def catalog_name(lsn: int) -> str:
    """A catalog generation's file: `lsn` is the log's end when it was started."""
    # Padded like a segment's, so generations sort by age (docs/adr/0030).
    return f"{CATALOG_PREFIX}{lsn:020d}{CATALOG_SUFFIX}"


@dataclass(frozen=True)
class CatalogDrop:
    """A CATALOG_DROPS entry: the series a SERIES_DROPPED record named (docs/adr/0030).

    Not a domain event, and never turned into one: see `defined_below`.
    """

    series_ids: tuple[SeriesId, ...]


@dataclass(frozen=True)
class CatalogHeader:
    """A catalog generation's first record (docs/adr/0030).

    `next_series_id`: no series defined after the generation was started
    gets a lower ID. Here, not only in the entries: once the highest ID is
    compacted away, nothing else on the medium says it was handed out.
    """

    log_id: bytes
    next_series_id: int


def encode_catalog_header(header: CatalogHeader) -> bytes:
    """A CATALOG_HEADER payload; ValueError for a log id of the wrong size."""
    if len(header.log_id) != LOG_ID_SIZE:
        raise ValueError("log id of the wrong size")
    return _CATALOG_HEADER.pack(header.log_id, header.next_series_id)


def decode_catalog_header(rtype: int, payload: bytes) -> CatalogHeader:
    """What a generation's first record holds; WALCorrupted for anything else."""
    if rtype != RecordType.CATALOG_HEADER:
        raise WALCorrupted("catalog does not begin with a header")
    if len(payload) != _CATALOG_HEADER.size:
        raise WALCorrupted("bad catalog header")
    return CatalogHeader(*_CATALOG_HEADER.unpack(payload))


def encode_catalog_end(count: int, digest: bytes) -> bytes:
    """A CATALOG_END payload: how many base records, and their SHA-256."""
    if len(digest) != HASH_SIZE:
        raise ValueError("hash of the wrong size")
    return _CATALOG_END.pack(count, digest)


def decode_catalog_end(rtype: int, payload: bytes) -> tuple[int, bytes]:
    """(COUNT, SHA-256) of a generation's base, from its CATALOG_END."""
    if rtype != RecordType.CATALOG_END:
        raise WALCorrupted(f"record of type {rtype} is not a catalog end")
    if len(payload) != _CATALOG_END.size:
        raise WALCorrupted("bad catalog end")
    count, digest = _CATALOG_END.unpack(payload)
    return count, digest


def stray_entry(lsn: int, entry: SeriesDefined | CatalogDrop) -> WALCorrupted:
    """A catalog entry no retained segment holds, though it should."""
    kind = "a drop" if isinstance(entry, CatalogDrop) else "definitions"
    return WALCorrupted(f"catalog holds {kind} the log doesn't (LSN {lsn})")


def read_generation(
    lsn: int, records: Sequence[tuple[int, int, bytes]]
) -> tuple[CatalogHeader, dict[int, SeriesDefined | CatalogDrop]]:
    """A complete generation's header and entries, checked (docs/adr/0030):
    `records` read whole from its header on, its CATALOG_END among them.

    One function for the log and for a reader beside it (series_follower.py),
    so a generation is decoded and checked alike whoever reads it.

    Its end must count and hash the base records exactly, and its header's
    next ID must be above every ID the base holds. Only the base: entries
    appended later are of series defined after the header was written, so
    above its next ID by construction (which Lineage checks against the log).
    """
    header = decode_catalog_header(*records[0][1:])
    end = next(i for i, r in enumerate(records) if i and r[1] == RecordType.CATALOG_END)
    base = records[1:end]
    count, digest = decode_catalog_end(*records[end][1:])
    if count != len(base):
        raise WALCorrupted(
            f"catalog generation {lsn}: its end counts {count} records, not {len(base)}"
        )
    hasher = hashlib.sha256()
    for record in base:
        hash_record(hasher, *record)
    if hasher.digest() != digest:
        raise WALCorrupted(f"catalog generation {lsn} does not hash to its end")
    catalog: dict[int, SeriesDefined | CatalogDrop] = {}
    highest = -1
    for index, (_, rtype, payload) in enumerate(records):
        if index in (0, end):
            continue
        for entry_lsn, entry in catalog_record_entries(rtype, payload):
            if entry_lsn in catalog:
                raise WALCorrupted(f"catalog defines LSN {entry_lsn} twice")
            catalog[entry_lsn] = entry
            if index < end and isinstance(entry, SeriesDefined):
                highest = max(highest, entry.series_id)
    if header.next_series_id <= highest:
        raise WALCorrupted(
            f"catalog generation {lsn} gives next series ID {header.next_series_id}, "
            f"yet holds series {highest}"
        )
    return header, catalog


def generation_entries(
    records: Iterable[tuple[int, int, bytes]],
) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
    """A generation's entries, base and appended, in LSN order; its header and end skipped."""
    _, *rest = records
    return sorted(
        (
            (lsn, entry)
            for _, rtype, payload in rest
            if rtype != RecordType.CATALOG_END
            for lsn, entry in catalog_record_entries(rtype, payload)
        ),
        key=lambda e: e[0],
    )


def defined_below(
    entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
) -> Iterator[Recorded[SeriesDefined]]:
    """What the catalog's entries below the first segment replay as, in LSN order:
    the definitions of series not dropped there, and nothing else.

    A drop below the first segment had its record in a deleted segment, and
    the series' definition came before it, so it was deleted too: at the
    first retained LSN the series doesn't exist. Nobody hears of it, the
    registry, the checks and the projections alike, which is the truth of
    the log from there on. Its record aged out with its segment, as a
    RetentionForced does (docs/adr/0029); the audit log keeps it past the
    TTL, with the series' labels (docs/adr/0031). The catalog keeps the definition
    and the entry to keep the series dropped and for recovery to check
    (Lineage), until the catalog is rewritten without them; and the IDs
    still count (`next_series_id` in the header), so none is handed out again.

    Options were replaying the entry as a SeriesDropped (the entry has no
    reason, note or time, so stand-ins: a made-up fact an audit projection
    would take as true), widening the entry with them (a second copy of the
    record, there only to be replayed to someone who never heard of the
    series), handing it to checks and the registry but not to plain
    projections (two views of one log), or this.
    """
    entries = list(entries)
    gone = {
        series_id
        for _, entry in entries
        if isinstance(entry, CatalogDrop)
        for series_id in entry.series_ids
    }
    for lsn, entry in entries:
        if isinstance(entry, SeriesDefined) and entry.series_id not in gone:
            yield Recorded(lsn, entry)


def catalog_records(
    entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
) -> Iterator[tuple[int, bytes]]:
    """(type, payload) of the catalog records for entries in LSN order: runs of
    definitions as DEFINITIONS records, each drop as its own CATALOG_DROPS."""
    run: list[tuple[int, bytes]] = []
    for lsn, entry in entries:
        if isinstance(entry, SeriesDefined):
            run.append((lsn, encode_definition(entry.series_id, entry.labels)))
            continue
        yield from ((RecordType.DEFINITIONS, p) for p in definition_payloads(run))
        run = []
        yield RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, entry.series_ids)
    yield from ((RecordType.DEFINITIONS, p) for p in definition_payloads(run))


def check_entries_fit(events: Iterable[DomainEvent]) -> None:
    """TooLargeForTheLog if a definition among `events` fits no catalog record.

    For the log to ask before anything is written: a definition the catalog
    can't hold, found only after its WAL record is durable, would leave
    a series recovery can never catalog. A catalog entry is 7 bytes
    longer than the WAL's (an LSN for the entry type), so a definition
    that fits a WAL record may not fit a catalog record. Through the
    store it always does (a definition comes with its sample's 25
    bytes), but the log doesn't rely on its caller for that.
    """
    for event in events:
        if isinstance(event, SeriesDefined):
            size = ENTRY_LSN.size + len(encode_definition(event.series_id, event.labels))
            if size > MAX_PAYLOAD_SIZE:
                raise TooLargeForTheLog("series definition too large for the catalog")


def definition_payloads(entries: Iterable[tuple[int, bytes]]) -> Iterator[bytes]:
    """DEFINITIONS payloads for (LSN, encoded definition) entries: as few as fit.

    One record for one WAL record's definitions, as a rule; more only when
    they don't fit, since a catalog entry is 7 bytes longer than the WAL's
    (an LSN in place of an entry type). None for no entries.
    """
    chunk: list[bytes] = []
    size = 0
    for lsn, definition in entries:
        entry = ENTRY_LSN.pack(lsn) + definition
        # `chunk` non-empty: never an empty record, which the decoder
        # refuses (check_entries_fit: any single entry fits).
        if chunk and size + len(entry) > MAX_PAYLOAD_SIZE:
            yield b"".join(chunk)
            chunk, size = [], 0
        chunk.append(entry)
        size += len(entry)
    if chunk:
        yield b"".join(chunk)


def catalog_record_entries(
    rtype: int, payload: bytes
) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
    """The (LSN, event) entries of one catalog record, definitions or a drop;
    WALCorrupted for a record of another type or one that doesn't decode.
    Public for a reader that follows the catalog by offset (series_follower.py)."""
    if rtype == RecordType.CATALOG_DROPS:
        lsn, series_ids = decode_catalog_drops(rtype, payload)
        return [(lsn, CatalogDrop(series_ids))]
    return list(decode_catalog(rtype, payload))


def encode_catalog_drops(lsn: int, series_ids: Sequence[SeriesId]) -> bytes:
    """A CATALOG_DROPS payload: the drop at `lsn` named these series."""
    return _DROPS.pack(lsn, len(series_ids)) + b"".join(_SERIES_ID.pack(i) for i in series_ids)


def decode_catalog_drops(rtype: int, payload: bytes) -> tuple[int, tuple[SeriesId, ...]]:
    """(DROP_LSN, series IDs) of a catalog drop entry; WALCorrupted for anything
    `encode_catalog_drops` doesn't write from a SeriesDropped."""
    if rtype != RecordType.CATALOG_DROPS:
        raise WALCorrupted(f"unknown catalog record type {rtype}")
    if len(payload) < _DROPS.size:
        raise WALCorrupted("truncated catalog drop")
    lsn, count = _DROPS.unpack_from(payload)
    # Checked against the bytes there before anything is built, so a corrupt
    # count of 4 billion allocates nothing.
    if len(payload) - _DROPS.size != count * _SERIES_ID.size:
        raise WALCorrupted("catalog drop of the wrong length for its count")
    series_ids = tuple(
        SeriesId(_SERIES_ID.unpack_from(payload, _DROPS.size + i * _SERIES_ID.size)[0])
        for i in range(count)
    )
    # What a SeriesDropped holds: at least one, ascending, unique.
    if not series_ids or list(series_ids) != sorted(set(series_ids)):
        raise WALCorrupted("catalog drop of no series, or not ascending and unique")
    return lsn, series_ids


def encode_catalog(entries: Iterable[tuple[int, SeriesDefined]]) -> bytes:
    """A DEFINITIONS payload, (WAL LSN, definition) per entry: tests and fuzz only."""
    return b"".join(
        ENTRY_LSN.pack(lsn) + encode_definition(d.series_id, d.labels) for lsn, d in entries
    )


def decode_catalog(rtype: int, payload: bytes) -> list[tuple[int, SeriesDefined]]:
    """The (WAL LSN, definition) entries of one catalog record."""
    if rtype != RecordType.DEFINITIONS:
        raise WALCorrupted(f"unknown catalog record type {rtype}")
    if not payload:
        raise WALCorrupted("empty catalog record")
    pos, out = 0, []
    while pos < len(payload):
        if pos + ENTRY_LSN.size > len(payload):
            raise WALCorrupted("truncated catalog entry")
        (lsn,) = ENTRY_LSN.unpack_from(payload, pos)
        definition, pos = decode_definition(payload, pos + ENTRY_LSN.size)
        out.append((lsn, definition))
    return out
