import hashlib
import struct
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from enum import IntEnum

from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    Delivery,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    HaConfigApplied,
    HaLeaderChanged,
    Labels,
    QuarantineCause,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.checks import CheckState
from gregoreo.domain.checks.base import CODE_STATE, STATE_CODE
from gregoreo.domain.checks.decisions import AlertChanged, Decision, SeriesPhaseChanged
from gregoreo.domain.ha import HaConfig
from gregoreo.infrastructure import decision_codec
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted


class RecordType(IntEnum):
    # 0 and 1 were records of a single sample and a single definition, before
    # group commit; 2 was a delivery position alone, before deliveries became
    # domain facts. No log written with them exists, so they are not read.
    #
    # Domain events, one or many: a batch of samples and the definitions of
    # their new series, under one CRC and one sync (docs/adr/0013). A single
    # append is a batch of one, so there is one write path.
    EVENTS = 3
    # A delivery round: what went out, to whom, how, where and when, and how
    # far delivery got (docs/adr/0017; the position alone was docs/adr/0009).
    # In the same log, not a file of its own (we had a cursor file first):
    # one durability mechanism, and delivery in the same trace as the
    # decisions it delivers.
    DELIVERED = 4
    # Series definitions with the LSN of the WAL record each came from. Only
    # in the series catalog, never in a segment (docs/adr/0025).
    DEFINITIONS = 5
    # A segment's start (docs/adr/0027), only in segments, in this order:
    # SEGMENT_HEADER (the log it belongs to, where it starts, the hash of the
    # segment before it), then the state at its start as SNAPSHOT records
    # (one stream cut into payloads, infrastructure/snapshot_codec.py)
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
    # tenant's disk limit (docs/adr/0029). In a segment, like any event.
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
    # (infrastructure/audit_log.py). Only in audit.log, after its header.
    AUDIT = 16
    # The HA policy changed: label names and failover timeout, or off
    # (docs/adr/0034). A record of its own, like CONFIG_APPLIED, not an
    # entry in EVENTS: it is written when the store opens, with no sample.
    HA_CONFIG_APPLIED = 17
    # Problems as facts: a check was quarantined, delivery started failing,
    # delivery works again. Records of their own, like RETENTION_FORCED, not
    # entries in EVENTS: none is part of a sample's batch, and each is
    # written on its own, synced, when the transition happens. Options were
    # one PROBLEM record with a kind byte (one code fewer, but a second
    # dispatch inside the payload every reader repeats) or a record type
    # each (this, as every other fact has).
    CHECK_QUARANTINED = 18
    DELIVERY_FAILING = 19
    DELIVERY_RESTORED = 20
    # A closed segment now lives as a compacted `.col` file (segment
    # compaction, docs/adr/0040):
    # a fact in a later segment, like RETENTION_FORCED, so the switch of form
    # is in the log. Its payload: START u64|END u64|SIZE u64|PHYSICAL_HASH
    # 32s (encode_segment_compacted).
    SEGMENT_COMPACTED = 21
    # The records of a `.col` file (infrastructure/compacted.py), only there,
    # in this order. Record types of their own, not a second record format:
    # a `.col` is a record file like a segment, every record under the same
    # 64 KiB cap and CRC, so the media and their sweeps need nothing new.
    #
    # The file's first record: format version, log id, the segment's start
    # and end LSNs, its PREV_HASH and its own chain hash.
    COL_HEADER = 22
    # Blocks of samples, packed greedily up to COL_RECORD_TARGET bytes, one
    # or many per record: each SERIES_ID|LENGTH, then a column codec block
    # (infrastructure/column_codec.py) of one series' samples. A busy series
    # has many blocks, next to each other.
    COL_BLOCK = 23
    # The segment's entries and records that are not samples, verbatim: a
    # stream, as one zstd frame cut every COL_RECORD_TARGET bytes, the last
    # record shorter (compacted._stream_records).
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


class EntryType(IntEnum):
    """What one entry inside an EVENTS record is."""

    SAMPLE = 0
    DEFINITION = 1
    # A new leader for an HA cluster (docs/adr/0034): an entry, not a record
    # type, so it shares the record, the CRC and the sync of the sample it
    # lets in.
    HA_LEADER_CHANGED = 2
    # A check's decisions, right after the sample that caused them, in the
    # canonical order (decision_codec.py, docs/adr/0049).
    SERIES_PHASE_CHANGED = 3
    ALERT_CHANGED = 4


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
# DELIVERED payload: UP_TO|COUNT, then COUNT deliveries.
# UP_TO: the highest LSN up to which every transition went out; -1 for none
# (nothing yet, or a leading part of a round that needed several records).
_DELIVERED = struct.Struct("<qI")
# One delivery: CHECK, VERSION, then KIND|LSN|STATE|AT, then for KIND 0 the
# GROUP (labels), then RECIPIENT, CHANNEL, TARGET, REFERENCE. KIND 0: a
# decision about one alert (docs/adr/0028), STATE OK or FIRING; 1: a removed
# check's closing (docs/adr/0026), no group and STATE OK. A kind byte rather
# than an empty group meaning "all": the empty group is a real one (a check
# without independent_by), and a flag says what it means where it is read.
# Strings are u16 length + UTF-8: a target can be a URL, longer than the u8
# that caps label names. A delivery is written once per notification, not
# per sample, so its size matters little.
#
# No cause (docs/adr/0030): a delivered decision's cause is the record at its
# LSN, which the log has (a sample, a config, a drop), so storing it here
# would be a second copy that could disagree. Not derived anywhere yet; if a
# reader needs it, it reads the record at that LSN.
_DELIVERY = struct.Struct("<BqBq")
_ALERT, _CHECK_REMOVED = 0, 1
_U16 = struct.Struct("<H")
_U32 = struct.Struct("<I")
# CONFIG_APPLIED payload: SHA, then AT|COUNT, then COUNT identities; strings
# u16 length + UTF-8, as in deliveries. One record, not split like a
# delivery round: it is written once per start, and the 64 KiB cap still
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
# HA_LEADER_CHANGED entry: AT|HAS_PREVIOUS, then CLUSTER, LEADER, and
# PREVIOUS only when HAS_PREVIOUS is 1; strings u16 length + UTF-8. AT is a
# sample's timestamp, so unsigned like a sample's. A flag rather than an
# empty string for "none": "" is a string a label value can be, and a
# decoder can refuse a flag that is neither 0 nor 1.
_HA_CHANGE = struct.Struct("<QB")
# An HA config, in HA_CONFIG_APPLIED records and snapshots alike: ON u8, then
# for 1 CLUSTER_LABEL, REPLICA_LABEL (strings) and FAILOVER_TIMEOUT_MS u64;
# for 0 (HA off) nothing. HA_CONFIG_APPLIED payload: AT i64 (wall clock,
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
# DELIVERY_FAILING payload: AT i64 | LSN u64 | KIND u8, then CHECK, VERSION,
# for KIND 0 the GROUP (encode_labels), then the error. KIND as in a
# delivery (_ALERT, _CHECK_REMOVED): 0 a notification about one alert, 1 a
# removed check's closing, which has no group (DeliveryFailing.group None).
# A kind byte rather than an empty group meaning "none", for the reason a
# delivery has one: the empty group is a real one (a check without
# independent_by).
_FAILING_HEAD = struct.Struct("<qQB")
# DELIVERY_RESTORED payload: AT i64, nothing else (_AT).
#
# Explicit codes, as for states, not DropReason's order or values: renaming
# or reordering a reason in code must not change what a stored record means.
_REASON_CODE = {DropReason.TTL: 0, DropReason.OPERATOR: 1}
_CODE_REASON = {code: reason for reason, code in _REASON_CODE.items()}
# One table of state codes for log records and snapshots, owned by the
# domain next to CheckState (checks/base.py). Options were a copy here (two
# tables that must agree, nothing making them: edit one and snapshots and
# log records silently disagree) or this. Explicit codes, not the enum's
# order or values: renaming or reordering a state in code must not change
# what old records mean.
_STATE_CODE = STATE_CODE
_CODE_STATE = CODE_STATE


# How a record goes into a SHA-256 over records: LSN u64|TYPE u8|LENGTH u32,
# then the payload. A segment's chain hash (PREV_HASH, docs/adr/0027), a
# catalog generation's CATALOG_END and a `.col` file's physical hash all hash
# records this way. Here, with the record codec, not in tenant_log where it
# was first: compacted.py hashes records too and tenant_log imports
# compacted, so the helper lives in the module both already import. Options
# were a copy in compacted.py (two definitions of the chain that must agree,
# nothing making them) or an import of tenant_log from compacted (a cycle).
_HASHED = struct.Struct("<QBI")


def hash_record(hasher: hashlib._Hash, lsn: int, rtype: int, payload: bytes) -> None:
    hasher.update(_HASHED.pack(lsn, rtype, len(payload)))
    hasher.update(payload)


# Which log a file belongs to (docs/adr/0027): see tenant_log, which makes it.
LOG_ID_SIZE = 16
HASH_SIZE = hashlib.sha256().digest_size
# SEGMENT_HEADER payload: LOG_ID|START_LSN|PREV_HASH (docs/adr/0027; tenant_log
# explains the chain). With the record codec for the reason hash_record is:
# a `.col` file carries its segment's header verbatim, and compacted.py reads
# PREV_HASH from it without importing tenant_log.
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
        raise WalCorrupted("segment does not begin with a header")
    if len(payload) != _SEGMENT_HEADER.size:
        raise WalCorrupted("bad segment header")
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


# The payload codec of WAL records, used by the log (tenant_log.py), the audit
# log and the snapshot codec. Functions over bytes, not a log class: what
# writes the records decides where they go (the active segment, the catalog,
# the audit), and functions only know the format. The single-file log that
# also lived here (WalEventLog) is removed, docs/adr/0039: one write path,
# TenantLog.


def encode_events(events: Sequence[DomainEvent | Decision]) -> Encoded:
    """Encode the events of one sample, or raise ValueError if they can't be.

    A decision follows its sample in the same list, in the canonical order
    (decision_codec.CanonicalOrder), and gets BACK, its distance in bytes
    from that sample's entry. One list may hold several units.
    """
    parts, offsets, size = [], [], 0
    order = decision_codec.CanonicalOrder(ValueError)
    for event in events:
        entry = _encode_entry(event, order.place(event, size))
        offsets.append(size)
        parts.append(entry)
        size += len(entry)
    if size > MAX_PAYLOAD_SIZE:
        raise ValueError("WAL - one sample's events exceed a record")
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


def pack_delivered(event: Delivered) -> list[tuple[bytes, Delivered]]:
    """A delivery round as DELIVERED payloads: one, or several if it doesn't fit one.

    Each record is to be synced before the next, as with samples. Only the
    last carries the position; the ones before carry -1. A crash between
    them leaves the position where it was, so the round is delivered again:
    at least once, never a position ahead of the facts. Raises ValueError,
    before anything is written, for a delivery too big for any record.
    """
    entries = [_encode_delivery(d) for d in event.deliveries]
    limit = MAX_PAYLOAD_SIZE - _DELIVERED.size
    chunks: list[list[int]] = [[]]
    size = 0
    for index, entry in enumerate(entries):
        if len(entry) > limit:
            raise ValueError("WAL - one delivery exceeds a record")
        if size + len(entry) > limit:
            chunks.append([])
            size = 0
        chunks[-1].append(index)
        size += len(entry)
    out = []
    for number, chunk in enumerate(chunks):
        up_to = event.up_to if number == len(chunks) - 1 else -1
        payload = _DELIVERED.pack(up_to, len(chunk)) + b"".join(entries[i] for i in chunk)
        out.append((payload, Delivered(up_to, tuple(event.deliveries[i] for i in chunk))))
    return out


def encode_delivered(event: Delivered) -> bytes:
    """A whole round as one DELIVERED payload, unsplit: what the audit keeps of a
    part `pack_delivered` wrote (docs/adr/0031). No size limit: the caller cuts."""
    return _DELIVERED.pack(event.up_to, len(event.deliveries)) + b"".join(
        _encode_delivery(d) for d in event.deliveries
    )


def decode_delivered(payload: bytes) -> Delivered:
    """The round `encode_delivered` (or a DELIVERED record) holds; WalCorrupted otherwise."""
    return _decode_delivered(payload)


def decode_config(payload: bytes) -> ConfigApplied:
    """The config `encode_config` wrote; WalCorrupted otherwise."""
    return _decode_config(payload)


def decode_segment_compacted(payload: bytes) -> SegmentCompacted:
    """The compaction `encode_segment_compacted` wrote; WalCorrupted otherwise."""
    return _decode_segment_compacted(payload)


def decode_retention_forced(payload: bytes) -> RetentionForced:
    """The forced deletion `encode_retention_forced` wrote; WalCorrupted otherwise."""
    return _decode_retention_forced(payload)


def encode_ha_leader_changed(change: HaLeaderChanged) -> bytes:
    """A leader change's entry, without its TYPE byte: shared with the audit,
    whose entry is the same bytes. ValueError if it can't be stored."""
    try:
        head = _HA_CHANGE.pack(change.at, change.previous is not None)
    except struct.error as error:  # a negative or huge timestamp
        raise ValueError(f"leader change can't be encoded: {error}") from None
    previous = b"" if change.previous is None else _encode_str(change.previous)
    return head + _encode_str(change.cluster) + _encode_str(change.leader) + previous


def decode_ha_leader_changed(payload: bytes, pos: int) -> tuple[HaLeaderChanged, int]:
    """The change `encode_ha_leader_changed` wrote at `pos`, and where it ends;
    WalCorrupted otherwise."""
    if pos + _HA_CHANGE.size > len(payload):
        raise WalCorrupted("truncated leader change")
    at, has_previous = _HA_CHANGE.unpack_from(payload, pos)
    if has_previous > 1:
        raise WalCorrupted(f"bad previous-leader flag {has_previous}")
    cluster, pos = _decode_str(payload, pos + _HA_CHANGE.size)
    leader, pos = _decode_str(payload, pos)
    previous = None
    if has_previous:
        previous, pos = _decode_str(payload, pos)
    try:
        return HaLeaderChanged(cluster, previous, leader, at), pos
    except ValueError as error:
        raise WalCorrupted(f"leader change not as we write them: {error}") from None


def encode_ha_config(config: HaConfig | None) -> bytes:
    """ON, then the config's fields when on: the bytes records and snapshots share."""
    if config is None:
        return _U8.pack(0)
    return b"".join(
        (
            _U8.pack(1),
            _encode_str(config.cluster_label),
            _encode_str(config.replica_label),
            _U64.pack(config.failover_timeout_ms),  # below 2**64: HaConfig checks it
        )
    )


def decode_ha_config(payload: bytes, pos: int) -> tuple[HaConfig | None, int]:
    """The config `encode_ha_config` wrote at `pos`, and where it ends; WalCorrupted
    otherwise, also for one HaConfig refuses (two equal names, a timeout of 0)."""
    if pos + _U8.size > len(payload):
        raise WalCorrupted("truncated HA config")
    (on,) = _U8.unpack_from(payload, pos)
    pos += _U8.size
    if on == 0:
        return None, pos
    if on != 1:
        raise WalCorrupted(f"bad HA config flag {on}")
    cluster_label, pos = _decode_str(payload, pos)
    replica_label, pos = _decode_str(payload, pos)
    if pos + _U64.size > len(payload):
        raise WalCorrupted("truncated HA config")
    (timeout,) = _U64.unpack_from(payload, pos)
    try:
        return HaConfig(cluster_label, replica_label, timeout), pos + _U64.size
    except ValueError as error:
        raise WalCorrupted(f"HA config not as we write them: {error}") from None


def encode_ha_config_applied(event: HaConfigApplied) -> bytes:
    """An HA_CONFIG_APPLIED payload; ValueError if it can't be one. Always far
    below a record: two label names and a few numbers."""
    try:
        at = _AT.pack(event.at)
    except struct.error as error:
        raise ValueError(f"HA config can't be encoded: {error}") from None
    return at + encode_ha_config(event.config)


def decode_ha_config_applied(payload: bytes) -> HaConfigApplied:
    """The event `encode_ha_config_applied` wrote; WalCorrupted otherwise."""
    if len(payload) < _AT.size:
        raise WalCorrupted("truncated HA config record")
    (at,) = _AT.unpack_from(payload)
    config, pos = decode_ha_config(payload, _AT.size)
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in HA config record")
    return HaConfigApplied(config, at)


def pack_fact[
    E: (
        Delivered,
        ConfigApplied,
        RetentionForced,
        SeriesDropped,
        HaConfigApplied,
        CheckQuarantined,
        DeliveryFailing,
        DeliveryRestored,
        SegmentCompacted,
    )
](event: E) -> list[tuple[int, bytes, E]]:
    """A fact the store appends on its own, as (record type, payload, event) per record."""
    if isinstance(event, SegmentCompacted):
        return [(RecordType.SEGMENT_COMPACTED, encode_segment_compacted(event), event)]
    if isinstance(event, CheckQuarantined):
        return [(RecordType.CHECK_QUARANTINED, encode_check_quarantined(event), event)]
    if isinstance(event, DeliveryFailing):
        return [(RecordType.DELIVERY_FAILING, encode_delivery_failing(event), event)]
    if isinstance(event, DeliveryRestored):
        return [(RecordType.DELIVERY_RESTORED, encode_delivery_restored(event), event)]
    if isinstance(event, HaConfigApplied):
        return [(RecordType.HA_CONFIG_APPLIED, encode_ha_config_applied(event), event)]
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
    return _encode_str(error.type) + _encode_str(error.message)


def _decode_error(payload: bytes, pos: int) -> tuple[tuple[str, str], int]:
    """The error's TYPE and MESSAGE at `pos`, and where they end. Strings, not yet
    an ErrorValue: the caller builds it with the rest of its fact, so one
    refusal (a message past 512 characters, say) says which record it was in."""
    type_, pos = _decode_str(payload, pos)
    message, pos = _decode_str(payload, pos)
    return (type_, message), pos


def _whole(payload: bytes, what: str) -> bytes:
    """The payload, or ValueError, before anything is written, if it exceeds a record.

    One record, never split: a problem fact is one transition, and half of
    one would read as a different fact. Only labels or strings far past any
    real one get here (64 KiB of them).
    """
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError(f"WAL - the {what} exceeds a record")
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
    parts = [head, _encode_str(event.identity)]
    if cause is not None:
        parts += [fixed, encode_labels(cause.labels)]
    parts.append(_encode_error(event.error))
    return _whole(b"".join(parts), "quarantine")


def decode_check_quarantined(payload: bytes) -> CheckQuarantined:
    """The fact `encode_check_quarantined` wrote; WalCorrupted otherwise."""
    if len(payload) < _QUARANTINE_HEAD.size:
        raise WalCorrupted("truncated quarantine record")
    at, failed_lsn, has_cause = _QUARANTINE_HEAD.unpack_from(payload)
    if has_cause > 1:
        raise WalCorrupted(f"bad quarantine cause flag {has_cause}")
    identity, pos = _decode_str(payload, _QUARANTINE_HEAD.size)
    cause = None
    if has_cause:
        if pos + _CAUSE.size > len(payload):
            raise WalCorrupted("truncated quarantine cause")
        timestamp, value, lsn = _CAUSE.unpack_from(payload, pos)
        labels, pos = decode_labels(payload, pos + _CAUSE.size)
        cause = QuarantineCause(labels, timestamp, value, lsn)
    error, pos = _decode_error(payload, pos)
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in quarantine record")
    try:
        return CheckQuarantined(identity, failed_lsn, cause, ErrorValue(*error), at)
    except ValueError as reason:
        raise WalCorrupted(f"quarantine record not as we write them: {reason}") from None


def decode_quarantine_at(lsn: int, payload: bytes) -> CheckQuarantined:
    """The fact `encode_check_quarantined` wrote, held at `lsn` (its record's, or the
    LSN a snapshot says opened the problem); WalCorrupted otherwise.

    Refused too when its failed LSN is not below `lsn`: the fact is appended
    once L is durable, so it always comes after L, and a log saying
    otherwise is inconsistent (problems as facts, "Recovery"). Checked here,
    where the log is read, not in the store's pre-pass: options were the
    store (the application layer, which can't raise WalCorrupted and would
    see it only after the log's own checks had passed and its repairs been
    made, so a refused log would be changed) or the decoder (this): a refusal
    during recovery's first read, before any repair, leaves the medium as
    found, and a snapshot's problems are held to the same rule by the same code.
    """
    event = decode_check_quarantined(payload)
    if event.failed_lsn >= lsn:
        raise WalCorrupted(f"a quarantine's failed LSN {event.failed_lsn} not below its own, {lsn}")
    return event


def encode_delivery_failing(event: DeliveryFailing) -> bytes:
    """A DELIVERY_FAILING payload; ValueError, before anything is written, if it can't be one."""
    kind = _CHECK_REMOVED if event.group is None else _ALERT
    try:
        head = _FAILING_HEAD.pack(event.at, event.lsn, kind)
    except struct.error as error:
        raise ValueError(f"delivery failing can't be encoded: {error}") from None
    payload = b"".join(
        (
            head,
            _encode_str(event.check),
            _encode_str(event.version),
            b"" if event.group is None else encode_labels(event.group),
            _encode_error(event.error),
        )
    )
    return _whole(payload, "delivery failing")


def decode_delivery_failing(payload: bytes) -> DeliveryFailing:
    """The fact `encode_delivery_failing` wrote; WalCorrupted otherwise."""
    if len(payload) < _FAILING_HEAD.size:
        raise WalCorrupted("truncated delivery failing record")
    at, lsn, kind = _FAILING_HEAD.unpack_from(payload)
    if kind not in (_ALERT, _CHECK_REMOVED):
        raise WalCorrupted(f"bad delivery failing kind {kind}")
    check, pos = _decode_str(payload, _FAILING_HEAD.size)
    version, pos = _decode_str(payload, pos)
    group = None
    if kind == _ALERT:
        group, pos = decode_labels(payload, pos)
    error, pos = _decode_error(payload, pos)
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in delivery failing record")
    try:
        return DeliveryFailing(check, version, group, lsn, ErrorValue(*error), at)
    except ValueError as reason:
        raise WalCorrupted(f"delivery failing record not as we write them: {reason}") from None


def encode_delivery_restored(event: DeliveryRestored) -> bytes:
    """A DELIVERY_RESTORED payload; ValueError for a wall time past i64."""
    try:
        return _AT.pack(event.at)
    except struct.error as error:
        raise ValueError(f"delivery restored can't be encoded: {error}") from None


def decode_delivery_restored(payload: bytes) -> DeliveryRestored:
    """The fact `encode_delivery_restored` wrote; WalCorrupted otherwise."""
    if len(payload) < _AT.size:
        raise WalCorrupted("truncated delivery restored record")
    if len(payload) > _AT.size:
        raise WalCorrupted("trailing bytes in delivery restored record")
    (at,) = _AT.unpack(payload)
    return DeliveryRestored(at)


def encode_config(event: ConfigApplied) -> bytes:
    """A CONFIG_APPLIED payload; ValueError, before anything is written, if it can't be one."""
    payload = b"".join(
        (
            _encode_str(event.sha),
            _CONFIG.pack(event.at, len(event.identities)),
            *(_encode_str(i) for i in event.identities),
        )
    )
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError("WAL - the applied config exceeds a record")
    return payload


def _decode_config(payload: bytes) -> ConfigApplied:
    sha, pos = _decode_str(payload, 0)
    if pos + _CONFIG.size > len(payload):
        raise WalCorrupted("truncated config record")
    at, count = _CONFIG.unpack_from(payload, pos)
    pos += _CONFIG.size
    identities = []
    for _ in range(count):
        identity, pos = _decode_str(payload, pos)
        identities.append(identity)
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in config record")
    try:
        return ConfigApplied(sha, tuple(identities), at)
    except ValueError:
        raise WalCorrupted("config identities not sorted or not unique") from None


def encode_retention_forced(event: RetentionForced) -> bytes:
    """A RETENTION_FORCED payload; ValueError if the reason can't be stored."""
    return _RETENTION.pack(event.start, event.end, event.at) + _encode_str(event.reason)


def _decode_retention_forced(payload: bytes) -> RetentionForced:
    if len(payload) < _RETENTION.size:
        raise WalCorrupted("truncated retention record")
    start, end, at = _RETENTION.unpack_from(payload)
    reason, pos = _decode_str(payload, _RETENTION.size)
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in retention record")
    try:
        return RetentionForced(start, end, reason, at)
    except ValueError:
        raise WalCorrupted(f"retention record of an empty range [{start}, {end})") from None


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
        raise WalCorrupted("segment compacted record of the wrong size")
    start, end, size = _COMPACTED.unpack_from(payload)
    try:
        return SegmentCompacted(start, end, payload[_COMPACTED.size :], size)
    except ValueError as error:
        raise WalCorrupted(f"segment compacted record not as we write it: {error}") from None


def _drop_overhead(event: SeriesDropped) -> int:
    return _DROP_HEAD.size + _U16.size + len(event.note.encode("utf-8")) + _U32.size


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
    room = (MAX_PAYLOAD_SIZE - _drop_overhead(event)) // _SERIES_ID.size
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
            _DROP_HEAD.pack(_REASON_CODE[event.reason], event.at),
            _encode_str(event.note),
            _U32.pack(len(event.series_ids)),
            *(_SERIES_ID.pack(series_id) for series_id in event.series_ids),
        )
    )


def encode_series_dropped(event: SeriesDropped) -> list[bytes]:
    """SERIES_DROPPED payloads for the drop: one, or several if it doesn't fit one.

    ValueError, before anything is written, for a note that can't fit even
    with one ID, or one that can't be stored (too long for a u16 length).
    """
    return [_encode_drop(part) for part in _split_drop(event)]


def decode_series_dropped(payload: bytes) -> SeriesDropped:
    """The drop `encode_series_dropped` wrote; WalCorrupted for anything else."""
    if len(payload) < _DROP_HEAD.size:
        raise WalCorrupted("truncated drop record")
    code, at = _DROP_HEAD.unpack_from(payload)
    if code not in _CODE_REASON:
        raise WalCorrupted(f"unknown drop reason {code}")
    note, pos = _decode_str(payload, _DROP_HEAD.size)
    if pos + _U32.size > len(payload):
        raise WalCorrupted("truncated drop record")
    (count,) = _U32.unpack_from(payload, pos)
    pos += _U32.size
    # Checked against the bytes there before anything is built, so a corrupt
    # count of 4 billion allocates nothing.
    remaining = len(payload) - pos
    if remaining < count * _SERIES_ID.size:
        raise WalCorrupted("truncated drop record")
    if remaining > count * _SERIES_ID.size:
        raise WalCorrupted("trailing bytes in drop record")
    ids = tuple(
        SeriesId(_SERIES_ID.unpack_from(payload, pos + i * _SERIES_ID.size)[0])
        for i in range(count)
    )
    try:
        return SeriesDropped(ids, _CODE_REASON[code], note, at)
    except ValueError as error:
        raise WalCorrupted(f"drop record not as we write them: {error}") from None


def _encode_entry(event: DomainEvent | Decision, back: int | None) -> bytes:
    match event:
        case SampleAppended(series_id, Sample(timestamp, value)):
            try:
                packed = _SAMPLE.pack(series_id, timestamp, value)
            except struct.error as error:  # a negative or huge timestamp
                raise ValueError(f"sample can't be encoded: {error}") from None
            return _U8.pack(EntryType.SAMPLE) + packed
        case SeriesDefined(series_id, labels):
            return _U8.pack(EntryType.DEFINITION) + encode_definition(series_id, labels)
        case HaLeaderChanged():
            return _U8.pack(EntryType.HA_LEADER_CHANGED) + encode_ha_leader_changed(event)
        case SeriesPhaseChanged():
            return _U8.pack(EntryType.SERIES_PHASE_CHANGED) + decision_codec.encode(event, back)
        case AlertChanged():
            return _U8.pack(EntryType.ALERT_CHANGED) + decision_codec.encode(event, back)
    raise TypeError(f"unsupported event {event!r}")


def _encode_str(s: str) -> bytes:
    raw = s.encode("utf-8")
    if len(raw) > 0xFFFF:
        raise ValueError(f"string too long for the log: {s[:40]!r}...")
    return _U16.pack(len(raw)) + raw


def _encode_delivery(d: Delivery) -> bytes:
    return b"".join(
        (
            _encode_str(d.check),
            _encode_str(d.version),
            _DELIVERY.pack(
                _ALERT if d.group is not None else _CHECK_REMOVED,
                d.lsn,
                _STATE_CODE[d.state],
                d.at,
            ),
            b"" if d.group is None else encode_labels(d.group),
            _encode_str(d.recipient),
            _encode_str(d.channel),
            _encode_str(d.target),
            _encode_str(d.reference),
        )
    )


def encode_labels(labels: Labels) -> bytes:
    """COUNT (u32), then NAME and VALUE per pair as u16-length strings.

    Roomier than a definition's u8 lengths (encode_definition): deliveries
    and snapshots copy labels of whatever the log accepted, and it costs
    nothing there. Shared with the snapshot codec, so labels are one format.
    """
    return b"".join(
        (_U32.pack(len(labels.pairs)), *(_encode_str(x) for pair in labels.pairs for x in pair))
    )


def decode_labels(payload: bytes, pos: int) -> tuple[Labels, int]:
    """Labels `encode_labels` wrote at `pos`, and where they end; WalCorrupted otherwise."""
    if pos + _U32.size > len(payload):
        raise WalCorrupted("truncated labels")
    (count,) = _U32.unpack_from(payload, pos)
    pos += _U32.size
    pairs = []
    # Not preallocated from the count: a corrupt count of 4 billion fails at
    # the first string that isn't there, having allocated nothing.
    for _ in range(count):
        name, pos = _decode_str(payload, pos)
        value, pos = _decode_str(payload, pos)
        pairs.append((name, value))
    try:
        return Labels(tuple(pairs)), pos
    except ValueError:
        raise WalCorrupted("labels not sorted or not unique") from None


def _decode_str(payload: bytes, pos: int) -> tuple[str, int]:
    if pos + _U16.size > len(payload):
        raise WalCorrupted("truncated string")
    (length,) = _U16.unpack_from(payload, pos)
    pos += _U16.size
    if pos + length > len(payload):
        raise WalCorrupted("truncated string")
    try:
        return payload[pos : pos + length].decode("utf-8"), pos + length
    except UnicodeDecodeError:
        raise WalCorrupted("bad string") from None


def _decode_delivered(payload: bytes) -> Delivered:
    if len(payload) < _DELIVERED.size:
        raise WalCorrupted("bad delivered record")
    up_to, count = _DELIVERED.unpack_from(payload)
    pos, deliveries = _DELIVERED.size, []
    for _ in range(count):
        check, pos = _decode_str(payload, pos)
        version, pos = _decode_str(payload, pos)
        if pos + _DELIVERY.size > len(payload):
            raise WalCorrupted("truncated delivery")
        kind, lsn, code, at = _DELIVERY.unpack_from(payload, pos)
        pos += _DELIVERY.size
        if code not in _CODE_STATE:
            raise WalCorrupted(f"unknown check state {code}")
        state = _CODE_STATE[code]
        if kind not in (_ALERT, _CHECK_REMOVED):
            raise WalCorrupted(f"unknown delivery kind {kind}")
        # What we write and nothing else: a closing is OK, an alert is OK or
        # FIRING (a pending series opens no alert).
        if state is CheckState.PENDING or (kind == _CHECK_REMOVED and state is not CheckState.OK):
            raise WalCorrupted(f"delivery of kind {kind} in state {state.name}")
        group = None
        if kind == _ALERT:
            group, pos = decode_labels(payload, pos)
        recipient, pos = _decode_str(payload, pos)
        channel, pos = _decode_str(payload, pos)
        target, pos = _decode_str(payload, pos)
        reference, pos = _decode_str(payload, pos)
        deliveries.append(
            Delivery(
                check,
                version,
                group,
                lsn,
                state,
                recipient,
                channel,
                target,
                reference,
                at,
            )
        )
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in delivered record")
    return Delivered(up_to, tuple(deliveries))


def decode_record(lsn: int, rtype: int, payload: bytes) -> Iterator[Recorded[DomainEvent]]:
    match rtype:
        case RecordType.DELIVERED:
            yield Recorded(lsn, _decode_delivered(payload))
        case RecordType.CONFIG_APPLIED:
            yield Recorded(lsn, _decode_config(payload))
        case RecordType.RETENTION_FORCED:
            yield Recorded(lsn, _decode_retention_forced(payload))
        case RecordType.SEGMENT_COMPACTED:
            yield Recorded(lsn, _decode_segment_compacted(payload))
        case RecordType.SERIES_DROPPED:
            yield Recorded(lsn, decode_series_dropped(payload))
        case RecordType.HA_CONFIG_APPLIED:
            yield Recorded(lsn, decode_ha_config_applied(payload))
        case RecordType.CHECK_QUARANTINED:
            yield Recorded(lsn, decode_quarantine_at(lsn, payload))
        case RecordType.DELIVERY_FAILING:
            yield Recorded(lsn, decode_delivery_failing(payload))
        case RecordType.DELIVERY_RESTORED:
            yield Recorded(lsn, decode_delivery_restored(payload))
        case RecordType.EVENTS:
            base, pos = lsn + HEADER_SIZE, 0
            if not payload:
                raise WalCorrupted("empty events record")
            order = decision_codec.CanonicalOrder(WalCorrupted)
            while pos < len(payload):
                entry_lsn = base + pos
                event, back, end = _decode_entry_at(payload, pos)
                if order.place(event, pos) != back:
                    raise WalCorrupted("decision BACK not on the start of its sample")
                yield Recorded(entry_lsn, event, None if back is None else entry_lsn - back)
                pos = end
        case _:
            raise WalCorrupted(f"unknown record type {rtype}")


def _decode_entry_at(payload: bytes, pos: int) -> tuple[DomainEvent | Decision, int | None, int]:
    """The entry at `pos`: its event, its BACK (None unless a decision), and
    where it ends. Entry-level checks only; its place is the caller's."""
    (etype,) = _U8.unpack_from(payload, pos)
    pos += _U8.size
    back = None
    match etype:
        case EntryType.SAMPLE:
            if pos + _SAMPLE.size > len(payload):
                raise WalCorrupted("truncated sample")
            series_id, timestamp, value = _SAMPLE.unpack_from(payload, pos)
            pos += _SAMPLE.size
            event = SampleAppended(SeriesId(series_id), Sample(timestamp, value))
        case EntryType.DEFINITION:
            event, pos = decode_definition(payload, pos)
        case EntryType.HA_LEADER_CHANGED:
            event, pos = decode_ha_leader_changed(payload, pos)
        case EntryType.SERIES_PHASE_CHANGED | EntryType.ALERT_CHANGED:
            event, back, pos = decision_codec.decode(etype, payload, pos)
        case _:
            raise WalCorrupted(f"unknown entry type {etype}")
    return event, back, pos


def decode_entry(lsn: int, item: bytes) -> Recorded[DomainEvent | Decision]:
    """One non-sample entry alone, TYPE byte included, at its own `lsn`: what
    a `.col` stores outside its sample blocks. A decision's cause is `lsn -
    BACK`. Only the entry-level checks apply: the record that placed it is
    not at hand (a `.col` guards the pairing with its hashes instead).
    WalCorrupted for no entry, a sample, more than one entry, or damage."""
    if not item:
        raise WalCorrupted("empty entry")
    if item[0] == EntryType.SAMPLE:
        raise WalCorrupted("a sample entry is not read alone")
    event, back, end = _decode_entry_at(item, 0)
    if end != len(item):
        raise WalCorrupted("trailing bytes after an entry")
    return Recorded(lsn, event, None if back is None else lsn - back)


def encode_definition(series_id: SeriesId, labels: Labels) -> bytes:
    if len(labels.pairs) > 0xFF:
        raise ValueError("too many labels")
    parts = [_DEFINITION.pack(series_id, len(labels.pairs))]
    for name, value in labels.pairs:
        for s in (name, value):
            raw = s.encode("utf-8")
            if len(raw) > 0xFF:
                raise ValueError(f"label too long: {s!r}")
            parts.append(_U8.pack(len(raw)))
            parts.append(raw)
    return b"".join(parts)


def decode_definition(payload: bytes, pos: int) -> tuple[SeriesDefined, int]:
    """Decode a definition starting at `pos`; returns it and where the next entry starts."""
    if pos + _DEFINITION.size > len(payload):
        raise WalCorrupted("truncated definition")
    series_id, count = _DEFINITION.unpack_from(payload, pos)
    pos += _DEFINITION.size
    pairs = []
    for _ in range(count):
        pair = []
        for _ in range(2):
            if pos >= len(payload):
                raise WalCorrupted("truncated definition")
            (n,) = _U8.unpack_from(payload, pos)
            pos += _U8.size
            raw = payload[pos : pos + n]
            if len(raw) != n:
                raise WalCorrupted("truncated definition")
            try:
                pair.append(raw.decode("utf-8"))
            except UnicodeDecodeError:
                raise WalCorrupted("bad label string") from None
            pos += n
        pairs.append((pair[0], pair[1]))
    # Labels checks its own invariant (sorted, unique names) with ValueError,
    # right for a caller building labels; here it means the bytes are not
    # what we wrote, so it is corruption like any other bad field. Found by
    # the fuzz test (tests/test_fuzz_decoders.py), as was the UTF-8 case.
    try:
        labels = Labels(tuple(pairs))
    except ValueError:
        raise WalCorrupted("labels not sorted or not unique") from None
    return SeriesDefined(SeriesId(series_id), labels), pos
