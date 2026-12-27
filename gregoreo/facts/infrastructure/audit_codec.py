"""The audit's format: its header, its records and each entry's body as
bytes (docs/adr/0031). Why a write is one stream cut into records, and why
the audit is written after the WAL: audit_log.py, which writes and reads
the file with this codec.
"""

import struct
from collections.abc import Sequence
from enum import IntEnum
from typing import Any

from gregoreo.facts.domain import (
    Recorded,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    DropCause,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import (
    CODE_STATE,
    STATE_CODE,
    Cause,
)
from gregoreo.facts.domain.checks.kinds import CAUSE_CODE, CODE_CAUSE
from gregoreo.facts.infrastructure.bundle_codec import decode_stored, encode_stored
from gregoreo.facts.infrastructure.event_log import (
    CODE_REASON,
    LOG_ID_SIZE,
    REASON_CODE,
    RecordType,
    decode_check_quarantined,
    decode_delivered,
    decode_delivery_failed,
    decode_delivery_restored,
    decode_retention_forced,
    decode_scrapers_config_applied,
    decode_scraping_leader_changed,
    decode_segment_compacted,
    encode_check_quarantined,
    encode_delivered,
    encode_delivery_failed,
    encode_delivery_restored,
    encode_retention_forced,
    encode_scrapers_config_applied,
    encode_scraping_leader_changed,
    encode_segment_compacted,
)
from gregoreo.facts.infrastructure.phase_entry_codec import (
    decode_phase_body,
    encode_phase_body,
)
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import (
    decode_labels,
    decode_str,
    encode_labels,
    encode_str,
)

# The audit's own format number, first in its header, as a `.col` begins
# with its own (docs/adr/0031, "Amendment: a format number"). Why the audit
# has one, not only the snapshot: `query` reads audit.log alone, and a start
# scans the audit before it reaches a snapshot, so an older audit would
# otherwise be refused as damage (an entry the newer rules forbid) rather
# than by its format. 1: the first numbered format, the one where an alert
# transition caused by a sample follows that sample's phase entries (kind
# 13). 2: a Delivered names its notifications and has no position
# (docs/adr/0082). 3: checks' definitions are entries (kind 14, docs/adr/0085).
# 4: a removed check's entry begins with its time (kind 1, docs/adr/0086).
# 5: no entry lists the checks in force (kind 2 is gone, docs/adr/0086).
# 6: a definition's entry says which one it replaced (kind 14, docs/adr/0087).
# 7: no transition has a definition for its cause (code 1 is gone, docs/adr/0089).
# Bumped with any change a reader of the previous one would misread;
# no reader of an older number is kept (docs/adr/0042).
AUDIT_FORMAT_VERSION = 7


class AuditKind(IntEnum):
    """What an audit entry is. Explicit codes, never the order of a type list:
    a stored entry must keep its meaning when code is reordered."""

    TRANSITION = 0
    CHECK_REMOVED = 1
    # 2 was the list of the checks in force. Never given to another entry: a reader
    # that knows no 2 refuses it, and would misread one with a second meaning.
    SERIES_DROPPED_OPERATOR = 3
    SERIES_DROPPED_TTL = 4
    RETENTION_FORCED = 5
    DELIVERED = 6
    SCRAPING_LEADER_CHANGED = 7
    SCRAPERS_CONFIG_APPLIED = 8
    CHECK_QUARANTINED = 9
    DELIVERY_FAILED = 10
    DELIVERY_RESTORED = 11
    SEGMENT_COMPACTED = 12
    SERIES_PHASE_CHANGED = 13
    CHECK_DEFINED = 14


_FLAG = struct.Struct("<B")  # 0: the write ends in this record; 1: it goes on
_FORMAT = struct.Struct("<B")  # the header's FORMAT_VERSION
_ENTRY = struct.Struct("<QBI")  # SOURCE_LSN|KIND|LENGTH, then LENGTH bytes of body
# The stream bytes one record holds: every record of a write but its last
# has exactly this many, so the cut is canonical and a decoder refuses any other.
CHUNK = MAX_PAYLOAD_SIZE - _FLAG.size
# TRANSITION: CHECK, VERSION, GROUP (labels), then FROM|TO|CAUSE|TIMESTAMP,
# then for CAUSE sample the series' LABELS and VALUE, for a drop its REASON,
# NOTE and the dropped series' LABELS, for a definition nothing. No series ID (it
# means nothing once the catalog is compacted) and no LSN (SOURCE_LSN is the
# decision's).
_TRANSITION = struct.Struct("<BBBQ")
_VALUE = struct.Struct("<d")
_REASON = struct.Struct("<B")
# SERIES_DROPPED_OPERATOR: AT, NOTE, COUNT u32, then COUNT labels.
# CHECK_REMOVED: AT, CHECK, VERSION. Not what the WAL holds of it: the
# closing of a version by the next one's definition has this entry too and cites nothing. Nor
# has a CheckRemoved its cause here: the definitions before it are entries of their own.
_AT = struct.Struct("<q")
_COUNT = struct.Struct("<I")
# SERIES_DROPPED_TTL: AT|COUNT|LOWEST|HIGHEST.
_TTL = struct.Struct("<qIQQ")
# SCRAPING_LEADER_CHANGED: the WAL's change payload, then the causing sample's
# LABELS and VALUE (NaN kept bit for bit). SCRAPERS_CONFIG_APPLIED: the WAL's payload.
# SERIES_PHASE_CHANGED: phase_entry_codec.py.
# CHECK_DEFINED: the stored form of the definition, as in a snapshot (bundle_codec.py).
# CHECK_QUARANTINED, DELIVERY_FAILED, DELIVERY_RESTORED: the WAL's payloads, as the
# facts' own records hold them (event_log.py).
# Why the WAL's payload and not an audit-only layout: each fact already names everything by labels
# and strings, never IDs, so it reads on its own; a second format would be a
# second codec to fuzz and to keep in step. Options were an audit layout
# (e.g. leaving the error out to save bytes: the error is the point of the
# entry) or this.


# --- entries as bytes ----------------------------------------------------------------

_KINDS: dict[type, AuditKind] = {
    TransitionEntry: AuditKind.TRANSITION,
    PhaseEntry: AuditKind.SERIES_PHASE_CHANGED,
    CheckRemovedEntry: AuditKind.CHECK_REMOVED,
    OperatorDropEntry: AuditKind.SERIES_DROPPED_OPERATOR,
    TTLDropEntry: AuditKind.SERIES_DROPPED_TTL,
    RetentionEntry: AuditKind.RETENTION_FORCED,
    SegmentCompactedEntry: AuditKind.SEGMENT_COMPACTED,
    DeliveredEntry: AuditKind.DELIVERED,
    ScrapingLeaderEntry: AuditKind.SCRAPING_LEADER_CHANGED,
    ScrapersConfigEntry: AuditKind.SCRAPERS_CONFIG_APPLIED,
    CheckQuarantinedEntry: AuditKind.CHECK_QUARANTINED,
    DeliveryFailedEntry: AuditKind.DELIVERY_FAILED,
    DeliveryRestoredEntry: AuditKind.DELIVERY_RESTORED,
    CheckDefinedEntry: AuditKind.CHECK_DEFINED,
}


def kind_of(entry: AuditEntry) -> AuditKind:
    return _KINDS[type(entry)]


def encode_body(entry: AuditEntry) -> bytes:
    """An entry's body, the bytes after SOURCE_LSN|KIND; never empty.

    Forced retention, deliveries, both scraping facts, the three
    problem facts and a check's definition as the WAL's own payloads and entries (event_log.py):
    already self-contained (a leader change names its cluster and replicas,
    not IDs), so one format, not two.
    ValueError for a number or a string the layout can't hold.
    """

    def _encode_body() -> bytes:
        match entry:
            case TransitionEntry():
                parts = [
                    encode_str(entry.check),
                    encode_str(entry.version),
                    encode_labels(entry.group),
                    _TRANSITION.pack(
                        STATE_CODE[entry.from_state],
                        STATE_CODE[entry.to_state],
                        CAUSE_CODE[entry.cause],
                        entry.timestamp,
                    ),
                ]
                if entry.sample is not None:
                    parts += [encode_labels(entry.sample.labels), _VALUE.pack(entry.sample.value)]
                if entry.drop is not None:
                    parts += [
                        _REASON.pack(REASON_CODE[entry.drop.reason]),
                        encode_str(entry.drop.note),
                        encode_labels(entry.drop.series),
                    ]
                return b"".join(parts)
            case PhaseEntry():
                return encode_phase_body(entry)
            case CheckRemovedEntry():
                return _AT.pack(entry.at) + encode_str(entry.check) + encode_str(entry.version)
            case OperatorDropEntry():
                return b"".join(
                    (
                        _AT.pack(entry.at),
                        encode_str(entry.note),
                        _COUNT.pack(len(entry.labels)),
                        *(encode_labels(labels) for labels in entry.labels),
                    )
                )
            case TTLDropEntry():
                return _TTL.pack(entry.at, entry.count, entry.lowest, entry.highest)
            case RetentionEntry():
                return encode_retention_forced(entry.forced)
            case SegmentCompactedEntry():
                return encode_segment_compacted(entry.compacted)
            case DeliveredEntry():
                return encode_delivered(entry.delivered)
            case ScrapingLeaderEntry():
                return (
                    encode_scraping_leader_changed(entry.change)
                    + encode_labels(entry.sample.labels)
                    + _VALUE.pack(entry.sample.value)
                )
            case ScrapersConfigEntry():
                return encode_scrapers_config_applied(entry.applied)
            case CheckQuarantinedEntry():
                return encode_check_quarantined(entry.fact)
            case DeliveryFailedEntry():
                return encode_delivery_failed(entry.fact)
            case DeliveryRestoredEntry():
                return encode_delivery_restored(entry.fact)
            case CheckDefinedEntry():  # pragma: no branch (the fourteen kinds are every entry)
                return encode_stored(Recorded(entry.lsn, entry.defined, context=entry.context))

    try:
        return _encode_body()
    except struct.error as error:
        raise ValueError(f"audit entry can't be encoded: {error}") from None


def decode_body(kind: int, body: bytes, lsn: int) -> AuditEntry:
    """The entry of `kind` at SOURCE_LSN `lsn` that `encode_body` wrote; WALCorrupted
    for anything else."""

    def _end(pos: int) -> None:
        if pos != len(body):
            raise WALCorrupted("trailing bytes in audit entry")

    def _decode_transition() -> TransitionEntry:
        check, pos = decode_str(body, 0)
        version, pos = decode_str(body, pos)
        group, pos = decode_labels(body, pos)
        from_code, to_code, cause_code, timestamp = _unpack(_TRANSITION, body, pos)
        pos += _TRANSITION.size
        if from_code not in CODE_STATE or to_code not in CODE_STATE:
            raise WALCorrupted("unknown state in audit entry")
        if cause_code not in CODE_CAUSE:
            raise WALCorrupted(f"unknown cause {cause_code} in audit entry")
        cause = CODE_CAUSE[cause_code]
        sample = drop = None
        if cause is Cause.SAMPLE:
            labels, pos = decode_labels(body, pos)
            (value,) = _unpack(_VALUE, body, pos)
            pos += _VALUE.size
            sample = DecidingSample(labels, value)
        else:
            (code,) = _unpack(_REASON, body, pos)
            if code not in CODE_REASON:
                raise WALCorrupted(f"unknown drop reason {code} in audit entry")
            note, pos = decode_str(body, pos + _REASON.size)
            series, pos = decode_labels(body, pos)
            drop = DropCause(CODE_REASON[code], note, series)
        _end(pos)
        return TransitionEntry(
            lsn,
            check,
            version,
            group,
            CODE_STATE[from_code],
            CODE_STATE[to_code],
            timestamp,
            cause,
            sample,
            drop,
        )

    def _decode_operator_drop() -> OperatorDropEntry:
        (at,) = _unpack(_AT, body, 0)
        note, pos = decode_str(body, _AT.size)
        (count,) = _unpack(_COUNT, body, pos)
        pos += _COUNT.size
        labels = []
        # Not preallocated from the count: a corrupt count fails at the first
        # labels that aren't there, having allocated nothing.
        for _ in range(count):
            one, pos = decode_labels(body, pos)
            labels.append(one)
        _end(pos)
        return OperatorDropEntry(lsn, at, note, tuple(labels))

    try:
        match kind:
            case AuditKind.TRANSITION:
                entry: AuditEntry = _decode_transition()
            case AuditKind.SERIES_PHASE_CHANGED:
                entry = decode_phase_body(body, lsn)
            case AuditKind.CHECK_REMOVED:
                (at,) = _unpack(_AT, body, 0)
                check, pos = decode_str(body, _AT.size)
                version, pos = decode_str(body, pos)
                _end(pos)
                entry = CheckRemovedEntry(lsn, check, version, at)
            case AuditKind.SERIES_DROPPED_OPERATOR:
                entry = _decode_operator_drop()
            case AuditKind.SERIES_DROPPED_TTL:
                if len(body) != _TTL.size:
                    raise WALCorrupted("bad TTL drop in the audit")
                at, count, lowest, highest = _TTL.unpack(body)
                entry = TTLDropEntry(lsn, at, count, SeriesId(lowest), SeriesId(highest))
            case AuditKind.RETENTION_FORCED:
                entry = RetentionEntry(lsn, decode_retention_forced(body))
            case AuditKind.SEGMENT_COMPACTED:
                entry = SegmentCompactedEntry(lsn, decode_segment_compacted(body))
            case AuditKind.DELIVERED:
                entry = DeliveredEntry(lsn, decode_delivered(body))
            case AuditKind.SCRAPING_LEADER_CHANGED:
                change, pos = decode_scraping_leader_changed(body, 0)
                labels, pos = decode_labels(body, pos)
                (value,) = _unpack(_VALUE, body, pos)
                _end(pos + _VALUE.size)
                entry = ScrapingLeaderEntry(lsn, change, DecidingSample(labels, value))
            case AuditKind.SCRAPERS_CONFIG_APPLIED:
                entry = ScrapersConfigEntry(lsn, decode_scrapers_config_applied(body))
            case AuditKind.CHECK_QUARANTINED:
                entry = CheckQuarantinedEntry(lsn, decode_check_quarantined(body))
            case AuditKind.DELIVERY_FAILED:
                entry = DeliveryFailedEntry(lsn, decode_delivery_failed(body))
            case AuditKind.DELIVERY_RESTORED:
                entry = DeliveryRestoredEntry(lsn, decode_delivery_restored(body))
            case AuditKind.CHECK_DEFINED:
                stored = decode_stored(lsn, body)
                entry = CheckDefinedEntry(lsn, stored.event, stored.context)
            case _:
                raise WALCorrupted(f"unknown audit kind {kind}")
    except ValueError as error:
        # An entry's own rules (TransitionEntry and the others check
        # themselves): bytes that break them are not what we wrote.
        raise WALCorrupted(f"audit entry at LSN {lsn} not as we write them: {error}") from None
    return entry


def _unpack(layout: struct.Struct, body: bytes, pos: int) -> tuple[Any, ...]:
    if pos + layout.size > len(body):
        raise WALCorrupted("truncated audit entry")
    return layout.unpack_from(body, pos)


# --- records ---------------------------------------------------------------------------


def encode_write(entries: Sequence[AuditEntry]) -> bytes:
    """One write's entries as a stream: SOURCE_LSN|KIND|LENGTH, then the body, each."""
    parts = []
    for entry in entries:
        body = encode_body(entry)
        parts += [_ENTRY.pack(entry.lsn, kind_of(entry), len(body)), body]
    return b"".join(parts)


def decode_write(stream: bytes) -> list[AuditEntry]:
    """The entries `encode_write` wrote; WALCorrupted for anything else."""
    entries, pos = [], 0
    while pos < len(stream):
        lsn, kind, length = _unpack(_ENTRY, stream, pos)
        pos += _ENTRY.size
        if pos + length > len(stream):
            raise WALCorrupted("truncated audit entry")
        entries.append(decode_body(kind, stream[pos : pos + length], lsn))
        pos += length
    return entries


def encode_audit_record(*, more: bool, chunk: bytes) -> bytes:
    return _FLAG.pack(more) + chunk


def write_records(entries: Sequence[AuditEntry]) -> list[bytes]:
    """The AUDIT payloads of one write: its stream cut into CHUNK-sized parts."""
    stream = encode_write(entries)
    chunks = [stream[i : i + CHUNK] for i in range(0, len(stream), CHUNK)]
    return [
        encode_audit_record(more=i < len(chunks) - 1, chunk=chunk) for i, chunk in enumerate(chunks)
    ]


def decode_audit_record(payload: bytes) -> tuple[bool, bytes]:
    """(whether the write goes on, this part of its stream); WALCorrupted for a
    record `encode_audit_record` never writes."""
    if len(payload) <= _FLAG.size:
        raise WALCorrupted("empty audit record")
    (flag,) = _FLAG.unpack_from(payload)
    if flag > 1:
        raise WALCorrupted(f"bad audit record flag {flag}")
    return bool(flag), payload[_FLAG.size :]


def encode_audit_header(log_id: bytes) -> bytes:
    if len(log_id) != LOG_ID_SIZE:
        raise ValueError("log id of the wrong size")
    return _FORMAT.pack(AUDIT_FORMAT_VERSION) + log_id


def decode_audit_header(rtype: int, payload: bytes) -> bytes:
    """The log id an AUDIT_HEADER holds; WALCorrupted for anything else, an
    audit format version other than AUDIT_FORMAT_VERSION included."""
    if rtype != RecordType.AUDIT_HEADER:
        raise WALCorrupted("audit log does not begin with a header")
    if len(payload) == LOG_ID_SIZE:
        # The log id alone: the header of an audit from before the number.
        raise WALCorrupted("audit header without an audit format version: an older format")
    if len(payload) != _FORMAT.size + LOG_ID_SIZE:
        raise WALCorrupted("bad audit header")
    (version,) = _FORMAT.unpack_from(payload)
    if version != AUDIT_FORMAT_VERSION:
        raise WALCorrupted(f"unknown audit format version {version}")
    return payload[_FORMAT.size :]
