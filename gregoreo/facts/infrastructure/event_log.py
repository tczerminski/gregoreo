import hashlib
import itertools
import struct
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from enum import IntEnum

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    ConfigApplied,
    Delivered,
    Delivery,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    Labels,
    LabelTooLong,
    QuarantineCause,
    Receipt,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
    TimeOutOfRange,
    TooLargeForTheLog,
    TooManyLabels,
)
from gregoreo.facts.domain.checks.base import CODE_STATE, STATE_CODE
from gregoreo.facts.domain.checks.decisions import AlertChanged, Decision, SeriesPhaseChanged
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.series import ConfigTooLarge
from gregoreo.facts.infrastructure import decision_codec
from gregoreo.facts.infrastructure.check_fact_codec import (
    decode_check_defined,
    decode_check_removed_at,
    encode_check_defined,
    encode_check_removed_at,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import (
    EntryType,
    decode_labels,
    decode_str,
    encode_labels,
    encode_str,
)


class RecordType(IntEnum):
    # 0 and 1 were records of a single sample and a single definition, before
    # group commit; 2 was how far delivery got, before deliveries became
    # domain facts, and 4 a delivery round that ended in it, before each
    # notification was named (docs/adr/0082). No log written with them exists,
    # so they are not read. A number is never given a second meaning: an old
    # record is then refused by its type, not misread as another layout.
    #
    # Domain events, one or many: a batch of samples and the definitions of
    # their new series, under one CRC and one sync (docs/adr/0013). A single
    # append is a batch of one, so there is one write path.
    EVENTS = 3
    # Series definitions with the LSN of the WAL record each came from. Only
    # in the series catalog, never in a segment (docs/adr/0025).
    DEFINITIONS = 5
    # A segment's start (docs/adr/0027), only in segments, in this order:
    # SEGMENT_HEADER (the log it belongs to, where it starts, the hash of the
    # segment before it), then the state at its start as SNAPSHOT records
    # (one stream cut into payloads, facts/infrastructure/snapshot_codec.py)
    # closed by an empty SNAPSHOT_END. Events follow only after the end.
    SNAPSHOT = 6
    SNAPSHOT_END = 7
    SEGMENT_HEADER = 8
    # The catalog's first record: the log id, as in every segment header.
    CATALOG_HEADER = 9
    # The set of checks changed (docs/adr/0026). 10, not the next free
    # number at the time: 6 to 9 were laid out for the records above first.
    CONFIG_APPLIED = 10
    # Retention deleted a segment before its TTL had passed, because of the
    # shard's disk limit (docs/adr/0029). In a segment, like any event.
    RETENTION_FORCED = 11
    # Whole series were dropped, by TTL or by an operator (docs/adr/0030).
    # In a segment, like any event.
    SERIES_DROPPED = 12
    # The series a SERIES_DROPPED record names, with its LSN. Only in the
    # series catalog, like DEFINITIONS (docs/adr/0030): once the record's
    # segment is gone, it is what keeps the catalog's definitions of those
    # series from bringing them back.
    CATALOG_DROPS = 13
    # Closes a catalog generation's base (docs/adr/0030): the count and hash
    # of the records between the generation's header and it. Only in the
    # catalog, like SNAPSHOT_END only in segments: a generation without it
    # was never finished, and recovery uses the one before.
    CATALOG_END = 14
    # The audit log's first record: the log id, as in every segment and
    # catalog header (docs/adr/0031). Only in audit.log.
    AUDIT_HEADER = 15
    # One store write's audit entries, or a part of them: FLAG|stream
    # (facts/infrastructure/audit_log.py). Only in audit.log, after its header.
    AUDIT = 16
    # The scrapers' config changed: label names and failover timeout, or none
    # (docs/adr/0034). A record of its own, like CONFIG_APPLIED, not an
    # entry in EVENTS: it is written when the store opens, with no sample.
    SCRAPERS_CONFIG_APPLIED = 17
    # Problems as facts: a check was quarantined, delivery started failing,
    # delivery works again. Records of their own, like RETENTION_FORCED, not
    # entries in EVENTS: none is part of a sample's batch, and each is
    # written on its own, synced, when the transition happens. Options were
    # one PROBLEM record with a kind byte (one code fewer, but a second
    # dispatch inside the payload every reader repeats) or a record type
    # each (this, as every other fact has).
    CHECK_QUARANTINED = 18
    DELIVERY_FAILED = 19
    DELIVERY_RESTORED = 20
    # A closed segment now lives as a compacted `.col` file (segment
    # compaction, docs/adr/0040):
    # a fact in a later segment, like RETENTION_FORCED, so the switch of form
    # is in the log. Its payload: START u64|END u64|SIZE u64|PHYSICAL_HASH
    # 32s (encode_segment_compacted).
    SEGMENT_COMPACTED = 21
    # The records of a `.col` file (facts/infrastructure/compacted.py), only there,
    # in this order. Record types of their own, not a second record format:
    # a `.col` is a record file like a segment, every record under the same
    # 64 KiB cap and CRC, so the media and their sweeps need nothing new.
    #
    # The file's first record: format version, log id, the segment's start
    # and end LSNs, its PREV_HASH and its own chain hash.
    COL_HEADER = 22
    # Blocks of samples, packed greedily up to COL_RECORD_TARGET bytes, one
    # or many per record: each SERIES_ID|LENGTH, then a column codec block
    # (facts/infrastructure/column_codec.py) of one series' samples. A busy series
    # has many blocks, next to each other.
    COL_BLOCK = 23
    # The segment's entries and records that are not samples, verbatim: a
    # stream, as one zstd frame cut every COL_RECORD_TARGET bytes, the last
    # record shorter (`compacted.build`'s `_stream_records`).
    COL_RECORDS = 24
    # How to put the logical records back together from blocks and
    # COL_RECORDS: which entry comes next in each. A stream cut the same way.
    COL_FRAME = 25
    # Per block: series, offset, count, time and value range. A stream cut
    # the same way, read without the blocks for selective reads.
    COL_INDEX = 26
    # The file's last record: where the index starts, how many records it
    # has, and the physical hash of every record before it. A `.col` without
    # it is unfinished (as a catalog generation without CATALOG_END).
    COL_END = 27
    # Which notifications went out, each by its name: to whom, how, where and
    # when (docs/adr/0017, docs/adr/0082). In the same log, not a file of its
    # own (we had a cursor file first): one durability mechanism, and delivery
    # in the same trace as the decisions it delivers.
    DELIVERED = 28
    # A check was defined: its canonical definition, a record each
    # (docs/adr/0085, check_fact_codec.py).
    CHECK_DEFINED = 29
    # A check was removed, and which definition that ended (docs/adr/0086,
    # check_fact_codec.py).
    CHECK_REMOVED = 30


# Inside an EVENTS payload, entries follow each other: TYPE u8, then the entry.
#
# An event's LSN is the file offset of its entry, inside the record: unique,
# increasing, and pointing at exactly the bytes the event came from, like a
# record's LSN does. Options were the record's LSN for every event of the
# batch (two samples of one series in a batch would then share an LSN, and
# (check, series, lsn) would no longer identify a transition) or a record
# LSN plus an index (a second number every consumer would have to carry).
_U8 = struct.Struct("<B")
# SERIES_ID|TIMESTAMP|VALUE
_SAMPLE = struct.Struct("<QQd")
# SERIES_ID|LABELS_COUNT, then LABELS_COUNT x (NAME_LEN|NAME|VALUE_LEN|VALUE)
#
# Samples carry a numeric series ID, not their labels: labels are written
# once, in the definition, so a sample entry stays 25 bytes however many
# labels the series has. The price is that a sample can't be decoded without
# the definitions before it, which is why the registry is rebuilt first.
# u8 lengths cap names and values at 255 bytes; Prometheus has no such
# limit, so u16 may turn out to be the honest choice (an open question).
_DEFINITION = struct.Struct("<QB")
# DELIVERED payload: COUNT u32, then COUNT deliveries.
#
# One delivery: ABOUT|LAST|STATE|LSN|AT, then CHECK, VERSION, for ABOUT 0 the
# GROUP (labels), then RECEIPT_COUNT u16 and as many receipts, each RECIPIENT,
# CHANNEL, TARGET, REFERENCE. ABOUT 0: a decision about one alert
# (docs/adr/0028), STATE OK or FIRING; 1: a removed check's closing
# (docs/adr/0026), no group and STATE OK. An ABOUT byte rather than an empty
# group meaning "all": the empty group is a real one (a check without
# independent_by), and a flag says what it means where it is read. LAST: 0 on
# a leading part of a delivery cut by its receipts, else 1 (pack_delivered).
# Strings are u16 length + UTF-8: a target can be a URL, longer than the u8
# that caps label names. A delivery is written once per notification, not
# per sample, so its size matters little.
#
# No cause (docs/adr/0030): a delivered decision's cause is the record at its
# LSN, which the log has (a sample, a config, a drop), so storing it here
# would be a second copy that could disagree. Not derived anywhere yet; if a
# reader needs it, it reads the record at that LSN.
_DELIVERY = struct.Struct("<BBBQq")
# The first LSN refused in a delivery. A snapshot keeps an open alert's LSN as an
# i64: a delivery naming a higher one would be taken, and then no segment would roll.
_LSN_END = 2**63
_ALERT, _CHECK_CLOSING = 0, 1
_U16 = struct.Struct("<H")
_U32 = struct.Struct("<I")
# CONFIG_APPLIED payload: SHA, then AT|COUNT, then COUNT identities; strings
# u16 length + UTF-8, as in deliveries. One record, not split like a
# Delivered: it is written once per start, and the 64 KiB cap still
# holds some 2,000 checks of typical names (bench: 1,000 at 23 bytes each).
# A config past that is refused when the store starts; splitting would
# need a "complete" marker so a torn half never reads as the whole set.
_CONFIG = struct.Struct("<qI")
# RETENTION_FORCED payload: START|END|AT, then REASON (u16 length + UTF-8).
# START and END unsigned like every LSN; AT signed like every wall time.
_RETENTION = struct.Struct("<QQq")
# SERIES_DROPPED payload: REASON u8 | AT i64, then NOTE (u16 length + UTF-8),
# then COUNT u32, then COUNT x SERIES_ID u64, ascending. Ids come last and
# are fixed-size, so a decoder can check the count against the bytes that
# are there before it builds anything.
_DROP_HEAD = struct.Struct("<Bq")
_SERIES_ID = struct.Struct("<Q")
# SCRAPING_LEADER_CHANGED entry: AT|HAS_PREVIOUS, then CLUSTER, LEADER, and
# PREVIOUS only when HAS_PREVIOUS is 1; strings u16 length + UTF-8. AT is a
# sample's timestamp, so unsigned like a sample's. A flag rather than an
# empty string for "none": "" is a string a label value can be, and a
# decoder can refuse a flag that is neither 0 nor 1.
_SCRAPING_LEADER_CHANGE = struct.Struct("<QB")
# A scrapers' config, in SCRAPERS_CONFIG_APPLIED records and snapshots alike: ON u8, then
# for 1 CLUSTER_LABEL, REPLICA_LABEL (strings) and FAILOVER_TIMEOUT_MS u64;
# for 0 (no scrapers' config) nothing. SCRAPERS_CONFIG_APPLIED payload: AT i64 (wall clock,
# like CONFIG_APPLIED's), then the config.
_AT = struct.Struct("<q")
_U64 = struct.Struct("<Q")
# An error (ErrorValue), in every problem fact: TYPE, then MESSAGE, strings
# u16 length + UTF-8. The message is at most 512 characters (ErrorValue
# checks it), so at most 2 KiB: the u16 is never the limit for it.
#
# CHECK_QUARANTINED payload: AT i64 | FAILED_LSN u64 | HAS_CAUSE u8, then
# IDENTITY, then, only when HAS_CAUSE is 1, TIMESTAMP u64 | VALUE f64 | LSN u64
# and LABELS (encode_labels), then the error. A flag rather than an empty
# cause meaning "none", as for a leader change's previous leader: a decoder
# can refuse a flag that is neither 0 nor 1. VALUE is the IEEE bits as they
# were, NaN payload included, like a sample's. The fixed fields first, so a
# decoder knows the shape of what follows before it reads a string.
_QUARANTINE_HEAD = struct.Struct("<qQB")
_CAUSE = struct.Struct("<QdQ")
# DELIVERY_FAILED payload: AT i64 | LSN u64 | KIND u8, then CHECK, VERSION,
# for KIND 0 the GROUP (encode_labels), then the error. KIND as ABOUT in a
# delivery (_ALERT, _CHECK_CLOSING): 0 a notification about one alert, 1 a
# removed check's closing, which has no group (DeliveryFailed.group None).
# A kind byte rather than an empty group meaning "none", for the reason a
# delivery has ABOUT: the empty group is a real one (a check without
# independent_by).
_FAILED_HEAD = struct.Struct("<qQB")
# DELIVERY_RESTORED payload: AT i64, nothing else (_AT).
#
# Explicit codes, as for states, not DropReason's order or values: renaming
# or reordering a reason in code must not change what a stored record means.
REASON_CODE = {DropReason.TTL: 0, DropReason.OPERATOR: 1}
CODE_REASON = {code: reason for reason, code in REASON_CODE.items()}
# One table of state codes for log records and snapshots, owned by the
# domain next to Alert.State (checks/base.py). Options were a copy here (two
# tables that must agree, nothing making them: edit one and snapshots and
# log records silently disagree) or this. Explicit codes, not the enum's
# order or values: renaming or reordering a state in code must not change
# what old records mean.
_STATE_CODE = STATE_CODE
_CODE_STATE = CODE_STATE


# How a record goes into a SHA-256 over records: LSN u64|TYPE u8|LENGTH u32,
# then the payload. A segment's chain hash (PREV_HASH, docs/adr/0027), a
# catalog generation's CATALOG_END and a `.col` file's physical hash all hash
# records this way. Here, with the record codec: segments.py, catalog.py,
# compacted.py and the writer (`ingest`) all hash with it, and all import this
# module already. The option was a copy where each hashes (definitions of one chain
# that must agree, nothing making them).
_HASHED = struct.Struct("<QBI")


def hash_record(hasher: hashlib._Hash, lsn: int, rtype: int, payload: bytes) -> None:
    hasher.update(_HASHED.pack(lsn, rtype, len(payload)))
    hasher.update(payload)


# Which log a file belongs to (docs/adr/0027): the writer (`ingest`) makes it.
LOG_ID_SIZE = 16
HASH_SIZE = hashlib.sha256().digest_size
# SEGMENT_HEADER payload: LOG_ID|START_LSN|PREV_HASH (docs/adr/0027; segments
# explains the chain). With the record codec for the reason hash_record is:
# a `.col` file carries its segment's header verbatim, and compacted.py reads
# PREV_HASH from it without importing segments.
_SEGMENT_HEADER = struct.Struct("<16sQ32s")


@dataclass(frozen=True)
class SegmentHeader:
    log_id: bytes
    start: int
    prev_hash: bytes


def encode_segment_header(header: SegmentHeader) -> bytes:
    if len(header.log_id) != LOG_ID_SIZE or len(header.prev_hash) != HASH_SIZE:
        raise ValueError("log id or hash of the wrong size")
    return _SEGMENT_HEADER.pack(header.log_id, header.start, header.prev_hash)


def decode_segment_header(rtype: int, payload: bytes) -> SegmentHeader:
    if rtype != RecordType.SEGMENT_HEADER:
        raise WALCorrupted("segment does not begin with a header")
    if len(payload) != _SEGMENT_HEADER.size:
        raise WALCorrupted("bad segment header")
    return SegmentHeader(*_SEGMENT_HEADER.unpack(payload))


@dataclass(frozen=True, slots=True)
class Encoded:
    """The entries of one sample's events, and where each event starts in them.

    `newest`: the newest sample time among them (None without a sample), so
    a log with segments can tell each one's newest sample (docs/adr/0029)
    without decoding again what it was just given.
    """

    data: bytes
    offsets: tuple[int, ...]
    newest: int | None = None


# The payload codec of WAL records, used by the log (log_reader.py, the writer in `ingest`),
# the audit log and the snapshot codec. Functions over bytes, not a log class: what
# writes the records decides where they go (the active segment, the catalog,
# the audit), and functions only know the format. The single-file log that
# also lived here (WalEventLog) is removed, docs/adr/0039: one write path,
# `ingest`'s.


def encode_events(events: Sequence[DomainEvent | Decision]) -> Encoded:
    """Encode the events of one sample, or raise ValueError if they can't be.

    A decision follows its sample in the same list, in the canonical order
    (decision_codec.CanonicalOrder), and gets BACK, its distance in bytes
    from that sample's entry. One list may hold several units.

    With several reasons to refuse, the first in the order of the port's page
    (gregoreo/facts/docs/port.md, "How `ingest` judges a sample") is raised: the
    labels, the time, the size.
    """

    def _encode_entry(event: DomainEvent | Decision, back: int | None) -> bytes:
        match event:
            case SampleAppended(series_id, Sample(timestamp, value)):
                try:
                    packed = _SAMPLE.pack(series_id, timestamp, value)
                except struct.error as error:  # a negative or huge timestamp
                    raise TimeOutOfRange(f"sample can't be encoded: {error}") from None
                return _U8.pack(EntryType.SAMPLE) + packed
            case SeriesDefined():
                return _U8.pack(EntryType.DEFINITION) + next(definitions)
            case ScrapingLeaderChanged():
                return _U8.pack(EntryType.SCRAPING_LEADER_CHANGED) + encode_scraping_leader_changed(
                    event
                )
            case SeriesPhaseChanged():
                return _U8.pack(EntryType.SERIES_PHASE_CHANGED) + decision_codec.encode(event, back)
            case AlertChanged():
                return _U8.pack(EntryType.ALERT_CHANGED) + decision_codec.encode(event, back)
            case _:
                raise TypeError(f"unsupported event {event!r}")

    # The definitions first, though the unit of a sample that elects a leader starts
    # with the leader change, which holds the sample's time and the cluster. Encoded
    # in the unit's order, a label too long at a time below 0 was refused for its
    # time if the sample happened to elect, and for its label if not. Options were
    # that, the leader change after the definition in the record (another format), a
    # definition encoded twice for an electing sample, or this. The cost: one more
    # look at each event; the entries and their order in the record are the same.
    definitions = iter(
        [encode_definition(e.series_id, e.labels) for e in events if isinstance(e, SeriesDefined)]
    )
    parts, offsets, size = [], [], 0
    order = decision_codec.CanonicalOrder(ValueError)
    for event in events:
        entry = _encode_entry(event, order.place(event, size))
        offsets.append(size)
        parts.append(entry)
        size += len(entry)
    if size > MAX_PAYLOAD_SIZE:
        raise TooLargeForTheLog("WAL - one sample's events exceed a record")
    times = [e.sample.timestamp for e in events if isinstance(e, SampleAppended)]
    return Encoded(b"".join(parts), tuple(offsets), max(times, default=None))


def pack_events(batch: Sequence[Encoded]) -> Iterator[tuple[range, bytes]]:
    """Cut a batch into EVENTS payloads: (indexes in batch, payload) per record.

    A batch normally is one record and one sync. One that doesn't fit a
    record is cut, between samples, into several, each to be synced before
    the next is written: several unsynced records could reach the disk out
    of order and break recovery's torn-tail rule (docs/adr/0003). Lazy, so
    a caller writes each record before the next is even built.
    """
    start = 0
    while start < len(batch):
        stop, size = start, 0
        while stop < len(batch) and size + len(batch[stop].data) <= MAX_PAYLOAD_SIZE:
            size += len(batch[stop].data)
            stop += 1
        yield range(start, stop), b"".join(e.data for e in batch[start:stop])
        start = stop


def event_lsns(
    batch: Sequence[Encoded], indexes: range, record_lsn: int
) -> Iterator[tuple[int, list[int]]]:
    """(index in batch, LSN of each of its events) for a record written at `record_lsn`."""
    offset = record_lsn + HEADER_SIZE
    for index in indexes:
        encoded = batch[index]
        yield index, [offset + o for o in encoded.offsets]
        offset += len(encoded.data)


def _encode_receipt(receipt: Receipt) -> bytes:
    fields = (receipt.recipient, receipt.channel, receipt.target, receipt.reference)
    return b"".join(encode_str(field) for field in fields)


def _encode_delivery(delivery: Delivery) -> bytes:
    name = delivery.name
    if name.lsn >= _LSN_END:
        raise ValueError(f"delivery can't be encoded: LSN {name.lsn}")
    try:
        head = _DELIVERY.pack(
            _ALERT if name.group is not None else _CHECK_CLOSING,
            delivery.last,
            _STATE_CODE[delivery.state],
            name.lsn,
            delivery.at,
        )
        receipt_count = _U16.pack(len(delivery.receipts))
    except struct.error as error:
        raise ValueError(f"delivery can't be encoded: {error}") from None
    return b"".join(
        (
            head,
            encode_str(name.check),
            encode_str(name.version),
            b"" if name.group is None else encode_labels(name.group),
            receipt_count,
            *(_encode_receipt(receipt) for receipt in delivery.receipts),
        )
    )


def pack_delivered(event: Delivered) -> list[tuple[bytes, Delivered]]:
    """A `Delivered` as DELIVERED payloads, each with what it holds: one, or several if it
    doesn't fit one.

    Each record is filled with whole deliveries and is to be synced before the next, as
    with samples. A crash between them leaves the deliveries of the first records in the
    log, and those are delivered: each is named, so none depends on a later record.

    A delivery over a record is cut by its receipts, into parts that repeat its name,
    state and time. Only the final part has `last`, and only that part delivers the
    notification. Options were refusing it (a notification that went out could never be
    recorded, and would be sent again at every start), dropping receipts (the log would
    not say who was told) or this. Cost: after a crash between two parts the notification
    is sent again to those the first part names, which at least once allows.

    TooLargeForTheLog, before anything is written, for a delivery whose name leaves no room
    in a record for its largest receipt: no cut makes it fit.
    """
    limit = MAX_PAYLOAD_SIZE - _U32.size

    def _parts(whole: Delivery) -> Iterator[Delivery]:
        room = limit - len(_encode_delivery(replace(whole, receipts=())))
        sizes = [len(_encode_receipt(receipt)) for receipt in whole.receipts]
        if room < max(sizes, default=0):
            raise TooLargeForTheLog("WAL - one delivery exceeds a record, however it is cut")
        start, free = 0, room
        for index, size in enumerate(sizes):
            if size > free:
                yield replace(whole, receipts=whole.receipts[start:index], last=False)
                start, free = index, room
            free -= size
        yield replace(whole, receipts=whole.receipts[start:])

    records: list[list[tuple[bytes, Delivery]]] = [[]]
    free = limit
    for part in [part for whole in event.deliveries for part in _parts(whole)]:
        entry = _encode_delivery(part)
        if len(entry) > free:
            records.append([])
            free = limit
        records[-1].append((entry, part))
        free -= len(entry)
    return [
        (
            _U32.pack(len(record)) + b"".join(entry for entry, _ in record),
            Delivered(tuple(part for _, part in record)),
        )
        for record in records
    ]


def encode_delivered(event: Delivered) -> bytes:
    """A whole `Delivered` as one DELIVERED payload, unsplit: what the audit keeps of a
    part `pack_delivered` wrote (docs/adr/0031). No size limit: the caller cuts."""
    return _U32.pack(len(event.deliveries)) + b"".join(map(_encode_delivery, event.deliveries))


def decode_delivered(payload: bytes) -> Delivered:
    """The event `encode_delivered` (or a DELIVERED record) holds; WALCorrupted otherwise."""
    if len(payload) < _U32.size:
        raise WALCorrupted("truncated delivered record")
    (count,) = _U32.unpack_from(payload)
    pos, deliveries = _U32.size, []
    for _ in range(count):
        if pos + _DELIVERY.size > len(payload):
            raise WALCorrupted("truncated delivery")
        about, last, code, lsn, at = _DELIVERY.unpack_from(payload, pos)
        if about not in (_ALERT, _CHECK_CLOSING):
            raise WALCorrupted(f"unknown delivery ABOUT {about}")
        if last > 1:
            raise WALCorrupted(f"bad delivery flag LAST {last}")
        if lsn >= _LSN_END:
            raise WALCorrupted(f"a delivery of LSN {lsn}, which no log reaches")
        # An alert is OK or FIRING by its type: a stored 1 has no code here.
        if code not in _CODE_STATE:
            raise WALCorrupted(f"unknown check state {code}")
        check, pos = decode_str(payload, pos + _DELIVERY.size)
        version, pos = decode_str(payload, pos)
        group = None
        if about == _ALERT:
            group, pos = decode_labels(payload, pos)
        if pos + _U16.size > len(payload):
            raise WALCorrupted("truncated delivery")
        (receipt_count,) = _U16.unpack_from(payload, pos)
        pos += _U16.size
        fields = []
        for _ in range(4 * receipt_count):
            field, pos = decode_str(payload, pos)
            fields.append(field)
        try:
            deliveries.append(
                Delivery(
                    NotificationName(check, version, group, lsn),
                    _CODE_STATE[code],
                    at,
                    tuple(Receipt(*four) for four in itertools.batched(fields, 4, strict=True)),
                    last == 1,
                )
            )
        except ValueError as error:  # a closing not OK, a receipt's field over its bound
            raise WALCorrupted(f"delivery not as we write them: {error}") from None
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in delivered record")
    return Delivered(tuple(deliveries))


def decode_config(payload: bytes) -> ConfigApplied:
    """The config `encode_config` wrote; WALCorrupted otherwise."""
    return _decode_config(payload)


def decode_segment_compacted(payload: bytes) -> SegmentCompacted:
    """The compaction `encode_segment_compacted` wrote; WALCorrupted otherwise."""
    return _decode_segment_compacted(payload)


def decode_retention_forced(payload: bytes) -> RetentionForced:
    """The forced deletion `encode_retention_forced` wrote; WALCorrupted otherwise."""
    return _decode_retention_forced(payload)


def encode_scraping_leader_changed(change: ScrapingLeaderChanged) -> bytes:
    """A leader change's entry, without its TYPE byte: shared with the audit,
    whose entry is the same bytes. ValueError if it can't be stored."""
    try:
        head = _SCRAPING_LEADER_CHANGE.pack(change.at, change.previous is not None)
    except struct.error as error:  # a negative or huge timestamp
        raise TimeOutOfRange(f"leader change can't be encoded: {error}") from None
    previous = b"" if change.previous is None else encode_str(change.previous)
    return head + encode_str(change.cluster) + encode_str(change.leader) + previous


def decode_scraping_leader_changed(payload: bytes, pos: int) -> tuple[ScrapingLeaderChanged, int]:
    """The change `encode_scraping_leader_changed` wrote at `pos`, and where it ends;
    WALCorrupted otherwise."""
    if pos + _SCRAPING_LEADER_CHANGE.size > len(payload):
        raise WALCorrupted("truncated leader change")
    at, has_previous = _SCRAPING_LEADER_CHANGE.unpack_from(payload, pos)
    if has_previous > 1:
        raise WALCorrupted(f"bad previous-leader flag {has_previous}")
    cluster, pos = decode_str(payload, pos + _SCRAPING_LEADER_CHANGE.size)
    leader, pos = decode_str(payload, pos)
    previous = None
    if has_previous:
        previous, pos = decode_str(payload, pos)
    try:
        return ScrapingLeaderChanged(cluster, previous, leader, at), pos
    except ValueError as error:
        raise WALCorrupted(f"leader change not as we write them: {error}") from None


def encode_scrapers_config(config: ScrapersConfig | None) -> bytes:
    """ON, then the config's fields when on: the bytes records and snapshots share."""
    if config is None:
        return _U8.pack(0)
    return b"".join(
        (
            _U8.pack(1),
            encode_str(config.cluster_label),
            encode_str(config.replica_label),
            _U64.pack(config.failover_timeout_ms),  # below 2**64: ScrapersConfig checks it
        )
    )


def decode_scrapers_config(payload: bytes, pos: int) -> tuple[ScrapersConfig | None, int]:
    """The config `encode_scrapers_config` wrote at `pos`, and where it ends; WALCorrupted
    otherwise, also for one ScrapersConfig refuses (two equal names, a timeout of 0)."""
    if pos + _U8.size > len(payload):
        raise WALCorrupted("truncated scrapers' config")
    (on,) = _U8.unpack_from(payload, pos)
    pos += _U8.size
    if on == 0:
        return None, pos
    if on != 1:
        raise WALCorrupted(f"bad scrapers' config flag {on}")
    cluster_label, pos = decode_str(payload, pos)
    replica_label, pos = decode_str(payload, pos)
    if pos + _U64.size > len(payload):
        raise WALCorrupted("truncated scrapers' config")
    (timeout,) = _U64.unpack_from(payload, pos)
    try:
        return ScrapersConfig(cluster_label, replica_label, timeout), pos + _U64.size
    except ValueError as error:
        raise WALCorrupted(f"scrapers' config not as we write them: {error}") from None


def encode_scrapers_config_applied(event: ScrapersConfigApplied) -> bytes:
    """A SCRAPERS_CONFIG_APPLIED payload; ValueError if it can't be one. Always far
    below a record: two label names and a few numbers."""
    try:
        at = _AT.pack(event.at)
    except struct.error as error:
        raise ValueError(f"scrapers' config can't be encoded: {error}") from None
    return at + encode_scrapers_config(event.config)


def decode_scrapers_config_applied(payload: bytes) -> ScrapersConfigApplied:
    """The event `encode_scrapers_config_applied` wrote; WALCorrupted otherwise."""
    if len(payload) < _AT.size:
        raise WALCorrupted("truncated scrapers' config record")
    (at,) = _AT.unpack_from(payload)
    config, pos = decode_scrapers_config(payload, _AT.size)
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in scrapers' config record")
    return ScrapersConfigApplied(config, at)


def pack_fact[
    E: (
        Delivered,
        ConfigApplied,
        RetentionForced,
        SeriesDropped,
        ScrapersConfigApplied,
        CheckQuarantined,
        DeliveryFailed,
        DeliveryRestored,
        SegmentCompacted,
        CheckDefined,
        CheckRemoved,
    )
](event: E, lsn: int = 0, context: tuple[int, ...] = ()) -> list[tuple[int, bytes, E]]:
    """A fact the store appends on its own, as (record type, payload, event) per record.

    `context`: the LSNs of the facts it cites, a role each, and `lsn`: where its record
    goes, which each of them is a distance back from. Only a CheckRemoved cites any; for
    another fact a context is a ValueError, as its record could not say it."""
    if isinstance(event, CheckRemoved):
        return [(RecordType.CHECK_REMOVED, encode_check_removed_at(lsn, event, context), event)]
    if context:
        raise ValueError(f"a {type(event).__name__} cites no fact, so no context: {context}")
    if isinstance(event, SegmentCompacted):
        return [(RecordType.SEGMENT_COMPACTED, encode_segment_compacted(event), event)]
    if isinstance(event, CheckDefined):
        return [(RecordType.CHECK_DEFINED, encode_check_defined(event), event)]
    if isinstance(event, CheckQuarantined):
        return [(RecordType.CHECK_QUARANTINED, encode_check_quarantined(event), event)]
    if isinstance(event, DeliveryFailed):
        return [(RecordType.DELIVERY_FAILED, encode_delivery_failed(event), event)]
    if isinstance(event, DeliveryRestored):
        return [(RecordType.DELIVERY_RESTORED, encode_delivery_restored(event), event)]
    if isinstance(event, ScrapersConfigApplied):
        return [(RecordType.SCRAPERS_CONFIG_APPLIED, encode_scrapers_config_applied(event), event)]
    if isinstance(event, ConfigApplied):
        return [(RecordType.CONFIG_APPLIED, encode_config(event), event)]
    if isinstance(event, RetentionForced):
        return [(RecordType.RETENTION_FORCED, encode_retention_forced(event), event)]
    if isinstance(event, SeriesDropped):
        return [
            (RecordType.SERIES_DROPPED, _encode_drop(part), part) for part in _split_drop(event)
        ]
    return [(RecordType.DELIVERED, payload, part) for payload, part in pack_delivered(event)]


def _encode_error(error: ErrorValue) -> bytes:
    return encode_str(error.type) + encode_str(error.message)


def _decode_error(payload: bytes, pos: int) -> tuple[tuple[str, str], int]:
    """The error's TYPE and MESSAGE at `pos`, and where they end. Strings, not yet
    an ErrorValue: the caller builds it with the rest of its fact, so one
    refusal (a message past 512 characters, say) says which record it was in."""
    type_, pos = decode_str(payload, pos)
    message, pos = decode_str(payload, pos)
    return (type_, message), pos


def _whole(
    payload: bytes, what: str, refusal: type[TooLargeForTheLog] = TooLargeForTheLog
) -> bytes:
    """The payload, or `refusal`, before anything is written, if it exceeds a record.

    One record, never split: a problem fact is one transition, and half of
    one would read as a different fact. Only labels or strings far past any
    real one get here (64 KiB of them).
    """
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise refusal(
            f"WAL - the {what} exceeds a record: {len(payload)} bytes, at most {MAX_PAYLOAD_SIZE}"
        )
    return payload


def encode_check_quarantined(event: CheckQuarantined) -> bytes:
    """A CHECK_QUARANTINED payload; ValueError, before anything is written, if it
    can't be one (a negative LSN or time, a wall time past i64, a string past
    64 KiB, all of it past a record)."""
    cause = event.cause
    try:
        head = _QUARANTINE_HEAD.pack(event.at, event.failed_lsn, cause is not None)
        fixed = b"" if cause is None else _CAUSE.pack(cause.timestamp, cause.value, cause.lsn)
    except struct.error as error:
        raise ValueError(f"quarantine can't be encoded: {error}") from None
    parts = [head, encode_str(event.identity)]
    if cause is not None:
        parts += [fixed, encode_labels(cause.labels)]
    parts.append(_encode_error(event.error))
    return _whole(b"".join(parts), "quarantine")


def decode_check_quarantined(payload: bytes) -> CheckQuarantined:
    """The fact `encode_check_quarantined` wrote; WALCorrupted otherwise."""
    if len(payload) < _QUARANTINE_HEAD.size:
        raise WALCorrupted("truncated quarantine record")
    at, failed_lsn, has_cause = _QUARANTINE_HEAD.unpack_from(payload)
    if has_cause > 1:
        raise WALCorrupted(f"bad quarantine cause flag {has_cause}")
    identity, pos = decode_str(payload, _QUARANTINE_HEAD.size)
    cause = None
    if has_cause:
        if pos + _CAUSE.size > len(payload):
            raise WALCorrupted("truncated quarantine cause")
        timestamp, value, lsn = _CAUSE.unpack_from(payload, pos)
        labels, pos = decode_labels(payload, pos + _CAUSE.size)
        cause = QuarantineCause(labels, timestamp, value, lsn)
    error, pos = _decode_error(payload, pos)
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in quarantine record")
    try:
        return CheckQuarantined(identity, failed_lsn, cause, ErrorValue(*error), at)
    except ValueError as reason:
        raise WALCorrupted(f"quarantine record not as we write them: {reason}") from None


def decode_quarantine_at(lsn: int, payload: bytes) -> CheckQuarantined:
    """The fact `encode_check_quarantined` wrote, held at `lsn` (its record's, or the
    LSN a snapshot says opened the problem); WALCorrupted otherwise.

    Refused too when its failed LSN is not below `lsn`: the fact is appended
    once L is durable, so it always comes after L, and a log saying
    otherwise is inconsistent (problems as facts, "Recovery"). Checked here,
    where the log is read, not in the store's pre-pass: options were the
    store (the application layer, which can't raise WALCorrupted and would
    see it only after the log's own checks had passed and its repairs been
    made, so a refused log would be changed) or the decoder (this): a refusal
    during recovery's first read, before any repair, leaves the medium as
    found, and a snapshot's problems are held to the same rule by the same code.
    """
    event = decode_check_quarantined(payload)
    if event.failed_lsn >= lsn:
        raise WALCorrupted(f"a quarantine's failed LSN {event.failed_lsn} not below its own, {lsn}")
    return event


def encode_delivery_failed(event: DeliveryFailed) -> bytes:
    """A DELIVERY_FAILED payload; ValueError, before anything is written, if it can't be one."""
    kind = _CHECK_CLOSING if event.group is None else _ALERT
    try:
        head = _FAILED_HEAD.pack(event.at, event.lsn, kind)
    except struct.error as error:
        raise ValueError(f"delivery failed can't be encoded: {error}") from None
    payload = b"".join(
        (
            head,
            encode_str(event.check),
            encode_str(event.version),
            b"" if event.group is None else encode_labels(event.group),
            _encode_error(event.error),
        )
    )
    return _whole(payload, "delivery failed")


def decode_delivery_failed(payload: bytes) -> DeliveryFailed:
    """The fact `encode_delivery_failed` wrote; WALCorrupted otherwise."""
    if len(payload) < _FAILED_HEAD.size:
        raise WALCorrupted("truncated delivery failed record")
    at, lsn, kind = _FAILED_HEAD.unpack_from(payload)
    if kind not in (_ALERT, _CHECK_CLOSING):
        raise WALCorrupted(f"bad delivery failed kind {kind}")
    check, pos = decode_str(payload, _FAILED_HEAD.size)
    version, pos = decode_str(payload, pos)
    group = None
    if kind == _ALERT:
        group, pos = decode_labels(payload, pos)
    error, pos = _decode_error(payload, pos)
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in delivery failed record")
    try:
        return DeliveryFailed(check, version, group, lsn, ErrorValue(*error), at)
    except ValueError as reason:
        raise WALCorrupted(f"delivery failed record not as we write them: {reason}") from None


def encode_delivery_restored(event: DeliveryRestored) -> bytes:
    """A DELIVERY_RESTORED payload; ValueError for a wall time past i64."""
    try:
        return _AT.pack(event.at)
    except struct.error as error:
        raise ValueError(f"delivery restored can't be encoded: {error}") from None


def decode_delivery_restored(payload: bytes) -> DeliveryRestored:
    """The fact `encode_delivery_restored` wrote; WALCorrupted otherwise."""
    if len(payload) < _AT.size:
        raise WALCorrupted("truncated delivery restored record")
    if len(payload) > _AT.size:
        raise WALCorrupted("trailing bytes in delivery restored record")
    (at,) = _AT.unpack(payload)
    return DeliveryRestored(at)


def encode_config(event: ConfigApplied) -> bytes:
    """A CONFIG_APPLIED payload; ConfigTooLarge if it exceeds a record."""
    payload = b"".join(
        (
            encode_str(event.sha),
            _CONFIG.pack(event.at, len(event.identities)),
            *(encode_str(i) for i in event.identities),
        )
    )
    return _whole(payload, "applied config", ConfigTooLarge)


def _decode_config(payload: bytes) -> ConfigApplied:
    sha, pos = decode_str(payload, 0)
    if pos + _CONFIG.size > len(payload):
        raise WALCorrupted("truncated config record")
    at, count = _CONFIG.unpack_from(payload, pos)
    pos += _CONFIG.size
    identities = []
    for _ in range(count):
        identity, pos = decode_str(payload, pos)
        identities.append(identity)
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in config record")
    try:
        return ConfigApplied(sha, tuple(identities), at)
    except ValueError:
        raise WALCorrupted("config identities not sorted or not unique") from None


def encode_retention_forced(event: RetentionForced) -> bytes:
    """A RETENTION_FORCED payload; ValueError if the reason can't be stored."""
    return _RETENTION.pack(event.start, event.end, event.at) + encode_str(event.reason)


def _decode_retention_forced(payload: bytes) -> RetentionForced:
    if len(payload) < _RETENTION.size:
        raise WALCorrupted("truncated retention record")
    start, end, at = _RETENTION.unpack_from(payload)
    reason, pos = decode_str(payload, _RETENTION.size)
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in retention record")
    try:
        return RetentionForced(start, end, reason, at)
    except ValueError:
        raise WALCorrupted(f"retention record of an empty range [{start}, {end})") from None


# SEGMENT_COMPACTED payload: START|END|SIZE u64, then the 32 bytes of
# PHYSICAL_HASH. SIZE is the `.col` file's bytes (SegmentCompacted.size).
_COMPACTED = struct.Struct("<QQQ")


def encode_segment_compacted(event: SegmentCompacted) -> bytes:
    """A SEGMENT_COMPACTED payload."""
    return _COMPACTED.pack(event.start, event.end, event.size) + event.physical_hash


def _decode_segment_compacted(payload: bytes) -> SegmentCompacted:
    # Exactly the size, not "at least": a fixed-size payload has no reason to
    # carry more, so extra bytes are damage, not a later version's field.
    if len(payload) != _COMPACTED.size + HASH_SIZE:
        raise WALCorrupted("segment compacted record of the wrong size")
    start, end, size = _COMPACTED.unpack_from(payload)
    try:
        return SegmentCompacted(start, end, payload[_COMPACTED.size :], size)
    except ValueError as error:
        raise WALCorrupted(f"segment compacted record not as we write it: {error}") from None


def _split_drop(event: SeriesDropped) -> list[SeriesDropped]:
    """The drop as one or more that each fit a record, same reason, note and time.

    Why split and not refuse: a TTL sweep after a long outage can drop more
    series than 8 bytes each fit in 64 KiB (8,000 or so). Options were a
    limit on one drop (the caller would have to cut it, and every caller
    would), a bigger record (the WAL's payload limit is a format decision),
    or this. Each part is a whole SeriesDropped, so a crash between two
    leaves a log that is true: some of the series are gone, the rest are
    dropped by the next sweep or command. IDs stay in order across parts.
    ValueError, before anything is written, for a note too big to leave room
    for one ID.
    """

    def _drop_overhead() -> int:
        return _DROP_HEAD.size + _U16.size + len(event.note.encode("utf-8")) + _U32.size

    room = (MAX_PAYLOAD_SIZE - _drop_overhead()) // _SERIES_ID.size
    if room < 1:
        raise ValueError("WAL - the note of a drop leaves no room for a series")
    ids = event.series_ids
    return [
        SeriesDropped(ids[i : i + room], event.reason, event.note, event.at)
        for i in range(0, len(ids), room)
    ]


def _encode_drop(event: SeriesDropped) -> bytes:
    return b"".join(
        (
            _DROP_HEAD.pack(REASON_CODE[event.reason], event.at),
            encode_str(event.note),
            _U32.pack(len(event.series_ids)),
            *(_SERIES_ID.pack(series_id) for series_id in event.series_ids),
        )
    )


def encode_series_dropped(event: SeriesDropped) -> list[bytes]:
    """SERIES_DROPPED payloads for the drop: one, or several if it doesn't fit one.

    ValueError, before anything is written, for a note that can't fit even
    with one ID, or one that can't be stored (too long for a u16 length).

    A codec half fuzzed on its own, against `decode_series_dropped`: the
    event encoder packs a drop with `_encode_drop` itself, so nothing in
    gregoreo calls this; the codec's tests and the decoder fuzz do. The
    dead-code gate keeps it by name (vulture_whitelist.py).
    """
    return [_encode_drop(part) for part in _split_drop(event)]


def decode_series_dropped(payload: bytes) -> SeriesDropped:
    """The drop `encode_series_dropped` wrote; WALCorrupted for anything else."""
    if len(payload) < _DROP_HEAD.size:
        raise WALCorrupted("truncated drop record")
    code, at = _DROP_HEAD.unpack_from(payload)
    if code not in CODE_REASON:
        raise WALCorrupted(f"unknown drop reason {code}")
    note, pos = decode_str(payload, _DROP_HEAD.size)
    if pos + _U32.size > len(payload):
        raise WALCorrupted("truncated drop record")
    (count,) = _U32.unpack_from(payload, pos)
    pos += _U32.size
    # Checked against the bytes there before anything is built, so a corrupt
    # count of 4 billion allocates nothing.
    remaining = len(payload) - pos
    if remaining < count * _SERIES_ID.size:
        raise WALCorrupted("truncated drop record")
    if remaining > count * _SERIES_ID.size:
        raise WALCorrupted("trailing bytes in drop record")
    ids = tuple(
        SeriesId(_SERIES_ID.unpack_from(payload, pos + i * _SERIES_ID.size)[0])
        for i in range(count)
    )
    try:
        return SeriesDropped(ids, CODE_REASON[code], note, at)
    except ValueError as error:
        raise WALCorrupted(f"drop record not as we write them: {error}") from None


def decode_record(lsn: int, rtype: int, payload: bytes) -> Iterator[Recorded[DomainEvent]]:
    match rtype:
        case RecordType.DELIVERED:
            yield Recorded(lsn, decode_delivered(payload))
        case RecordType.CONFIG_APPLIED:
            yield Recorded(lsn, _decode_config(payload))
        case RecordType.RETENTION_FORCED:
            yield Recorded(lsn, _decode_retention_forced(payload))
        case RecordType.SEGMENT_COMPACTED:
            yield Recorded(lsn, _decode_segment_compacted(payload))
        case RecordType.SERIES_DROPPED:
            yield Recorded(lsn, decode_series_dropped(payload))
        case RecordType.SCRAPERS_CONFIG_APPLIED:
            yield Recorded(lsn, decode_scrapers_config_applied(payload))
        case RecordType.CHECK_QUARANTINED:
            yield Recorded(lsn, decode_quarantine_at(lsn, payload))
        case RecordType.CHECK_DEFINED:
            yield Recorded(lsn, decode_check_defined(payload))
        case RecordType.CHECK_REMOVED:
            yield decode_check_removed_at(lsn, payload)
        case RecordType.DELIVERY_FAILED:
            yield Recorded(lsn, decode_delivery_failed(payload))
        case RecordType.DELIVERY_RESTORED:
            yield Recorded(lsn, decode_delivery_restored(payload))
        case RecordType.EVENTS:
            base, pos = lsn + HEADER_SIZE, 0
            if not payload:
                raise WALCorrupted("empty events record")
            order = decision_codec.CanonicalOrder(WALCorrupted)
            while pos < len(payload):
                entry_lsn = base + pos
                event, back, end = _decode_entry_at(payload, pos)
                if order.place(event, pos) != back:
                    raise WALCorrupted("decision BACK not on the start of its sample")
                yield Recorded(entry_lsn, event, None if back is None else entry_lsn - back)
                pos = end
        case _:
            raise WALCorrupted(f"unknown record type {rtype}")


def _decode_entry_at(payload: bytes, pos: int) -> tuple[DomainEvent | Decision, int | None, int]:
    """The entry at `pos`: its event, its BACK (None unless a decision), and
    where it ends. Entry-level checks only; its place is the caller's."""
    (etype,) = _U8.unpack_from(payload, pos)
    pos += _U8.size
    back = None
    event: DomainEvent | Decision
    match etype:
        case EntryType.SAMPLE:
            if pos + _SAMPLE.size > len(payload):
                raise WALCorrupted("truncated sample")
            series_id, timestamp, value = _SAMPLE.unpack_from(payload, pos)
            pos += _SAMPLE.size
            event = SampleAppended(SeriesId(series_id), Sample(timestamp, value))
        case EntryType.DEFINITION:
            event, pos = decode_definition(payload, pos)
        case EntryType.SCRAPING_LEADER_CHANGED:
            event, pos = decode_scraping_leader_changed(payload, pos)
        case EntryType.SERIES_PHASE_CHANGED | EntryType.ALERT_CHANGED:
            event, back, pos = decision_codec.decode(etype, payload, pos)
        case _:
            raise WALCorrupted(f"unknown entry type {etype}")
    return event, back, pos


def decode_entry(lsn: int, item: bytes) -> Recorded[DomainEvent | Decision]:
    """One non-sample entry alone, TYPE byte included, at its own `lsn`: what
    a `.col` stores outside its sample blocks. A decision's cause is `lsn -
    BACK`. Only the entry-level checks apply: the record that placed it is
    not at hand (a `.col` guards the pairing with its hashes instead).
    WALCorrupted for no entry, a sample, more than one entry, a decision
    whose cause would lie before LSN 0, or damage."""
    if not item:
        raise WALCorrupted("empty entry")
    if item[0] == EntryType.SAMPLE:
        raise WALCorrupted("a sample entry is not read alone")
    event, back, end = _decode_entry_at(item, 0)
    if end != len(item):
        raise WALCorrupted("trailing bytes after an entry")
    # The one check of BACK an entry alone allows: its cause is in the log.
    # A cause below 0 names a sample no log holds, so no writer wrote it;
    # a cause at 0, the log's first byte, is accepted.
    if back is not None and lsn - back < 0:
        raise WALCorrupted(f"a decision at LSN {lsn} caused before the log's start")
    return Recorded(lsn, event, None if back is None else lsn - back)


def encode_definition(series_id: SeriesId, labels: Labels) -> bytes:
    if len(labels.pairs) > 0xFF:
        raise TooManyLabels("too many labels")
    parts = [_DEFINITION.pack(series_id, len(labels.pairs))]
    for name, value in labels.pairs:
        for s in (name, value):
            raw = s.encode("utf-8")
            if len(raw) > 0xFF:
                raise LabelTooLong(f"label too long: {s!r}")
            parts.append(_U8.pack(len(raw)))
            parts.append(raw)
    return b"".join(parts)


def decode_definition(payload: bytes, pos: int) -> tuple[SeriesDefined, int]:
    """Decode a definition starting at `pos`; returns it and where the next entry starts."""
    if pos + _DEFINITION.size > len(payload):
        raise WALCorrupted("truncated definition")
    series_id, count = _DEFINITION.unpack_from(payload, pos)
    pos += _DEFINITION.size
    pairs = []
    for _ in range(count):
        pair = []
        for _ in range(2):
            if pos >= len(payload):
                raise WALCorrupted("truncated definition")
            (n,) = _U8.unpack_from(payload, pos)
            pos += _U8.size
            raw = payload[pos : pos + n]
            if len(raw) != n:
                raise WALCorrupted("truncated definition")
            try:
                pair.append(raw.decode("utf-8"))
            except UnicodeDecodeError:
                raise WALCorrupted("bad label string") from None
            pos += n
        pairs.append((pair[0], pair[1]))
    # Labels checks its own invariant (sorted, unique names) with ValueError,
    # right for a caller building labels; here it means the bytes are not
    # what we wrote, so it is corruption like any other bad field. Found by
    # the fuzz test (tests/test_fuzz_decoders.py), as was the UTF-8 case.
    try:
        labels = Labels(tuple(pairs))
    except ValueError:
        raise WALCorrupted("labels not sorted or not unique") from None
    return SeriesDefined(SeriesId(series_id), labels), pos
