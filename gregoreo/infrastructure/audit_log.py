"""The audit log: `audit.log`, every domain fact but raw data, kept past retention
(docs/adr/0031).

Layout: AUDIT_HEADER(log id), then AUDIT records. Each store write that
made something auditable (a batch, a delivery round, a drop, a retention
pass, recovery's catch-up) is one *write*: its entries, each
SOURCE_LSN u64 | KIND u8 | LENGTH u32 | body, one after the other, as one
byte stream. A write is one record, FLAG u8 | stream, with FLAG 0. One
that doesn't fit is cut into records of exactly MAX_PAYLOAD_SIZE, the last
shorter, each but the last with FLAG 1 ("the write goes on").

Why a write and not an entry per record: group commit (docs/adr/0013). A
batch that decides 500 alerts is one WAL record and one sync, so it is one
audit record and one sync too; the sync count is the architecture, not a
detail of the Python prototype. Options were a record per entry (a sync
per decision: a storm costs what group commit saved), several records
under one sync (a write primitive the medium doesn't have, and records
that could reach the disk out of order, docs/adr/0003) or this.

Why cut the stream, and not split entries into smaller whole ones as a
drop is (encode_series_dropped): a decision can't be split, and one closing
a drop carries the drop's note, which may be nearly a record by itself.
Cutting bytes, as the snapshot codec does its stream, is one rule for
every size. A write cut short by a crash (its last record never came) is a
torn tail, though each of its records is valid: recovery cuts it from its
first record, after every check has passed, and derives it again.

Why the audit is a projection written after the WAL, and not a second source
of truth: the WAL decides what happened; the audit is derived from it (as
the catalog's definitions are) and may lag it by the last write, after a
crash. Recovery then derives the missing entries again from the retained
log and appends those it lacks, by SOURCE_LSN (see AuditLog.append). It
never leads: an entry is written only once its source is durable, and
recovery refuses an audit that names an LSN past the log's end. Options
were writing the audit first (a crash would leave a fact the log never
had) or both under one record (the audit would then age out with it).
"""

import struct
from collections.abc import Callable, Iterator, Sequence
from enum import IntEnum

from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DropReason,
    HaConfigApplied,
    HaLeaderChanged,
    RetentionForced,
    SegmentCompacted,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.audit import (
    DATA_EVENTS,
    Audited,
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    DropCause,
    HaConfigEntry,
    HaLeaderEntry,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TtlDropEntry,
)
from gregoreo.domain.checks.base import (
    CAUSE_CODE,
    CODE_CAUSE,
    CODE_STATE,
    STATE_CODE,
    AlertTransition,
    Cause,
    CheckRemoved,
)
from gregoreo.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.domain.checks.phases import edge_of
from gregoreo.infrastructure.decision_codec import _CROSSING
from gregoreo.infrastructure.event_log import (
    _CODE_REASON,
    _REASON_CODE,
    RecordType,
    _decode_str,
    _encode_str,
    decode_check_quarantined,
    decode_config,
    decode_delivered,
    decode_delivery_failing,
    decode_delivery_restored,
    decode_ha_config_applied,
    decode_ha_leader_changed,
    decode_labels,
    decode_retention_forced,
    decode_segment_compacted,
    encode_check_quarantined,
    encode_config,
    encode_delivered,
    encode_delivery_failing,
    encode_delivery_restored,
    encode_ha_config_applied,
    encode_ha_leader_changed,
    encode_labels,
    encode_retention_forced,
    encode_segment_compacted,
)
from gregoreo.infrastructure.medium import RecordFile
from gregoreo.infrastructure.phase_entry_codec import (
    alert_entry,
    decode_phase_body,
    encode_phase_body,
    phase_entry,
)
from gregoreo.infrastructure.wal import MAX_PAYLOAD_SIZE, WalCorrupted

AUDIT = "audit.log"
LOG_ID_SIZE = 16  # as tenant_log.LOG_ID_SIZE; not imported: tenant_log imports this


class AuditKind(IntEnum):
    """What an audit entry is. Explicit codes, never the order of a type list:
    a stored entry must keep its meaning when code is reordered."""

    TRANSITION = 0
    CHECK_REMOVED = 1
    CONFIG_APPLIED = 2
    SERIES_DROPPED_OPERATOR = 3
    SERIES_DROPPED_TTL = 4
    RETENTION_FORCED = 5
    DELIVERED = 6
    HA_LEADER_CHANGED = 7
    HA_CONFIG_APPLIED = 8
    CHECK_QUARANTINED = 9
    DELIVERY_FAILING = 10
    DELIVERY_RESTORED = 11
    SEGMENT_COMPACTED = 12
    SERIES_PHASE_CHANGED = 13


_FLAG = struct.Struct("<B")  # 0: the write ends in this record; 1: it goes on
_ENTRY = struct.Struct("<QBI")  # SOURCE_LSN|KIND|LENGTH, then LENGTH bytes of body
# The stream bytes one record holds: every record of a write but its last
# has exactly this many, so the cut is canonical and a decoder refuses any other.
CHUNK = MAX_PAYLOAD_SIZE - _FLAG.size
# TRANSITION: CHECK, VERSION, GROUP (labels), then FROM|TO|CAUSE|TIMESTAMP,
# then for CAUSE sample the series' LABELS and VALUE, for a drop its REASON,
# NOTE and the dropped series' LABELS, for a config nothing. No series ID (it
# means nothing once the catalog is compacted) and no LSN (SOURCE_LSN is the
# decision's).
_TRANSITION = struct.Struct("<BBBQ")
_VALUE = struct.Struct("<d")
_REASON = struct.Struct("<B")
# SERIES_DROPPED_OPERATOR: AT, NOTE, COUNT u32, then COUNT labels.
_AT = struct.Struct("<q")
_COUNT = struct.Struct("<I")
# SERIES_DROPPED_TTL: AT|COUNT|LOWEST|HIGHEST.
_TTL = struct.Struct("<qIQQ")
# HA_LEADER_CHANGED: the WAL's change payload, then the causing sample's
# LABELS and VALUE (NaN kept bit for bit). HA_CONFIG_APPLIED: the WAL's payload.
# SERIES_PHASE_CHANGED: phase_entry_codec.py.
# CHECK_QUARANTINED, DELIVERY_FAILING, DELIVERY_RESTORED: the WAL's payloads,
# as the facts' own records hold them (event_log.py). Why the WAL's payload
# and not an audit-only layout: each fact already names everything by labels
# and strings, never IDs, so it reads on its own; a second format would be a
# second codec to fuzz and to keep in step. Options were an audit layout
# (e.g. leaving the error out to save bytes: the error is the point of the
# entry) or this.


# --- from what the store hands over to an entry -------------------------------------


def _transition(audited: Audited) -> TransitionEntry:
    t = audited.event
    assert isinstance(t, AlertTransition)
    drop = None
    if t.cause is Cause.SERIES_DROPPED:
        if audited.drop is None:
            raise ValueError(f"a drop's closing at LSN {audited.lsn} without its drop")
        drop = DropCause(audited.drop.reason, audited.drop.note, t.labels)
    sample = None if t.value is None else DecidingSample(t.labels, t.value)
    return TransitionEntry(
        audited.lsn,
        t.check,
        t.version,
        t.group,
        t.from_state,
        t.to_state,
        t.timestamp,
        t.cause,
        sample,
        drop,
    )


def _check_removed(audited: Audited) -> CheckRemovedEntry:
    removed = audited.event
    assert isinstance(removed, CheckRemoved)
    return CheckRemovedEntry(audited.lsn, removed.check, removed.version)


def _config(audited: Audited) -> ConfigEntry:
    assert isinstance(audited.event, ConfigApplied)
    return ConfigEntry(audited.lsn, audited.event)


def _dropped(audited: Audited) -> OperatorDropEntry | TtlDropEntry:
    drop = audited.event
    assert isinstance(drop, SeriesDropped)
    ids = drop.series_ids
    if drop.reason is DropReason.TTL:
        return TtlDropEntry(audited.lsn, drop.at, len(ids), ids[0], ids[-1])
    if len(audited.labels) != len(ids):
        raise ValueError(f"an operator's drop at LSN {audited.lsn} without every series' labels")
    return OperatorDropEntry(audited.lsn, drop.at, drop.note, audited.labels)


def _retention(audited: Audited) -> RetentionEntry:
    assert isinstance(audited.event, RetentionForced)
    return RetentionEntry(audited.lsn, audited.event)


def _delivered(audited: Audited) -> DeliveredEntry:
    assert isinstance(audited.event, Delivered)
    return DeliveredEntry(audited.lsn, audited.event)


def _ha_leader(audited: Audited) -> HaLeaderEntry:
    assert isinstance(audited.event, HaLeaderChanged)
    if audited.sample is None:
        raise ValueError(f"an HA leader change at LSN {audited.lsn} without its sample")
    return HaLeaderEntry(audited.lsn, audited.event, audited.sample)


def _ha_config(audited: Audited) -> HaConfigEntry:
    assert isinstance(audited.event, HaConfigApplied)
    return HaConfigEntry(audited.lsn, audited.event)


def _check_quarantined(audited: Audited) -> CheckQuarantinedEntry:
    assert isinstance(audited.event, CheckQuarantined)
    return CheckQuarantinedEntry(audited.lsn, audited.event)


def _delivery_failing(audited: Audited) -> DeliveryFailingEntry:
    assert isinstance(audited.event, DeliveryFailing)
    return DeliveryFailingEntry(audited.lsn, audited.event)


def _delivery_restored(audited: Audited) -> DeliveryRestoredEntry:
    assert isinstance(audited.event, DeliveryRestored)
    return DeliveryRestoredEntry(audited.lsn, audited.event)


def _segment_compacted(audited: Audited) -> SegmentCompactedEntry:
    assert isinstance(audited.event, SegmentCompacted)
    return SegmentCompactedEntry(audited.lsn, audited.event)


# Every type the audit keeps, to what makes its entry. With DATA_EVENTS it
# covers every DomainEvent, plus the store's decisions (a test checks it):
# a type added later without an encoder here fails that test, and the write
# (encode_entry), rather than being left out (docs/adr/0031).
AUDITED: dict[type, Callable[[Audited], AuditEntry]] = {
    AlertTransition: _transition,
    SeriesPhaseChanged: phase_entry,
    AlertChanged: alert_entry,
    CheckRemoved: _check_removed,
    ConfigApplied: _config,
    SeriesDropped: _dropped,
    RetentionForced: _retention,
    SegmentCompacted: _segment_compacted,
    Delivered: _delivered,
    HaLeaderChanged: _ha_leader,
    HaConfigApplied: _ha_config,
    CheckQuarantined: _check_quarantined,
    DeliveryFailing: _delivery_failing,
    DeliveryRestored: _delivery_restored,
}

__all__ = ["AUDIT", "AUDITED", "DATA_EVENTS", "AuditKind", "AuditLog"]


def encode_entry(audited: Audited) -> AuditEntry:
    """The entry for what the store hands over; TypeError for a type with no encoder,
    ValueError for one missing what its entry needs."""
    encoder = AUDITED.get(type(audited.event))
    if encoder is None:
        raise TypeError(f"no audit encoder for {type(audited.event).__name__}")
    return encoder(audited)


# --- entries as bytes ----------------------------------------------------------------

_KINDS: dict[type, AuditKind] = {
    TransitionEntry: AuditKind.TRANSITION,
    PhaseEntry: AuditKind.SERIES_PHASE_CHANGED,
    CheckRemovedEntry: AuditKind.CHECK_REMOVED,
    ConfigEntry: AuditKind.CONFIG_APPLIED,
    OperatorDropEntry: AuditKind.SERIES_DROPPED_OPERATOR,
    TtlDropEntry: AuditKind.SERIES_DROPPED_TTL,
    RetentionEntry: AuditKind.RETENTION_FORCED,
    SegmentCompactedEntry: AuditKind.SEGMENT_COMPACTED,
    DeliveredEntry: AuditKind.DELIVERED,
    HaLeaderEntry: AuditKind.HA_LEADER_CHANGED,
    HaConfigEntry: AuditKind.HA_CONFIG_APPLIED,
    CheckQuarantinedEntry: AuditKind.CHECK_QUARANTINED,
    DeliveryFailingEntry: AuditKind.DELIVERY_FAILING,
    DeliveryRestoredEntry: AuditKind.DELIVERY_RESTORED,
}


def kind_of(entry: AuditEntry) -> AuditKind:
    return _KINDS[type(entry)]


def encode_body(entry: AuditEntry) -> bytes:
    """An entry's body, the bytes after SOURCE_LSN|KIND; never empty.

    Config, forced retention, delivery rounds, both HA facts and the three
    problem facts as the WAL's own payloads and entries (event_log.py):
    already self-contained (a leader change names its cluster and replicas,
    not IDs), so one format, not two.
    ValueError for a number or a string the layout can't hold.
    """
    try:
        return _encode_body(entry)
    except struct.error as error:
        raise ValueError(f"audit entry can't be encoded: {error}") from None


def _encode_body(entry: AuditEntry) -> bytes:
    match entry:
        case TransitionEntry():
            parts = [
                _encode_str(entry.check),
                _encode_str(entry.version),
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
                    _REASON.pack(_REASON_CODE[entry.drop.reason]),
                    _encode_str(entry.drop.note),
                    encode_labels(entry.drop.series),
                ]
            return b"".join(parts)
        case PhaseEntry():
            return encode_phase_body(entry)
        case CheckRemovedEntry():
            return _encode_str(entry.check) + _encode_str(entry.version)
        case ConfigEntry():
            return encode_config(entry.config)
        case OperatorDropEntry():
            return b"".join(
                (
                    _AT.pack(entry.at),
                    _encode_str(entry.note),
                    _COUNT.pack(len(entry.labels)),
                    *(encode_labels(labels) for labels in entry.labels),
                )
            )
        case TtlDropEntry():
            return _TTL.pack(entry.at, entry.count, entry.lowest, entry.highest)
        case RetentionEntry():
            return encode_retention_forced(entry.forced)
        case SegmentCompactedEntry():
            return encode_segment_compacted(entry.compacted)
        case DeliveredEntry():
            return encode_delivered(entry.delivered)
        case HaLeaderEntry():
            return (
                encode_ha_leader_changed(entry.change)
                + encode_labels(entry.sample.labels)
                + _VALUE.pack(entry.sample.value)
            )
        case HaConfigEntry():
            return encode_ha_config_applied(entry.applied)
        case CheckQuarantinedEntry():
            return encode_check_quarantined(entry.fact)
        case DeliveryFailingEntry():
            return encode_delivery_failing(entry.fact)
        case DeliveryRestoredEntry():  # pragma: no branch (the fourteen kinds are every entry)
            return encode_delivery_restored(entry.fact)


def decode_body(kind: int, body: bytes, lsn: int) -> AuditEntry:
    """The entry of `kind` at SOURCE_LSN `lsn` that `encode_body` wrote; WalCorrupted
    for anything else."""
    try:
        match kind:
            case AuditKind.TRANSITION:
                entry: AuditEntry = _decode_transition(body, lsn)
            case AuditKind.SERIES_PHASE_CHANGED:
                entry = decode_phase_body(body, lsn)
            case AuditKind.CHECK_REMOVED:
                check, pos = _decode_str(body, 0)
                version, pos = _decode_str(body, pos)
                _end(body, pos)
                entry = CheckRemovedEntry(lsn, check, version)
            case AuditKind.CONFIG_APPLIED:
                entry = ConfigEntry(lsn, decode_config(body))
            case AuditKind.SERIES_DROPPED_OPERATOR:
                entry = _decode_operator_drop(body, lsn)
            case AuditKind.SERIES_DROPPED_TTL:
                if len(body) != _TTL.size:
                    raise WalCorrupted("bad TTL drop in the audit")
                at, count, lowest, highest = _TTL.unpack(body)
                entry = TtlDropEntry(lsn, at, count, SeriesId(lowest), SeriesId(highest))
            case AuditKind.RETENTION_FORCED:
                entry = RetentionEntry(lsn, decode_retention_forced(body))
            case AuditKind.SEGMENT_COMPACTED:
                entry = SegmentCompactedEntry(lsn, decode_segment_compacted(body))
            case AuditKind.DELIVERED:
                entry = DeliveredEntry(lsn, decode_delivered(body))
            case AuditKind.HA_LEADER_CHANGED:
                change, pos = decode_ha_leader_changed(body, 0)
                labels, pos = decode_labels(body, pos)
                (value,) = _unpack(_VALUE, body, pos)
                _end(body, pos + _VALUE.size)
                entry = HaLeaderEntry(lsn, change, DecidingSample(labels, value))
            case AuditKind.HA_CONFIG_APPLIED:
                entry = HaConfigEntry(lsn, decode_ha_config_applied(body))
            case AuditKind.CHECK_QUARANTINED:
                entry = CheckQuarantinedEntry(lsn, decode_check_quarantined(body))
            case AuditKind.DELIVERY_FAILING:
                entry = DeliveryFailingEntry(lsn, decode_delivery_failing(body))
            case AuditKind.DELIVERY_RESTORED:
                entry = DeliveryRestoredEntry(lsn, decode_delivery_restored(body))
            case _:
                raise WalCorrupted(f"unknown audit kind {kind}")
    except ValueError as error:
        # An entry's own rules (TransitionEntry and the others check
        # themselves): bytes that break them are not what we wrote.
        raise WalCorrupted(f"audit entry at LSN {lsn} not as we write them: {error}") from None
    return entry


def _end(body: bytes, pos: int) -> None:
    if pos != len(body):
        raise WalCorrupted("trailing bytes in audit entry")


def _unpack(layout: struct.Struct, body: bytes, pos: int) -> tuple:
    if pos + layout.size > len(body):
        raise WalCorrupted("truncated audit entry")
    return layout.unpack_from(body, pos)


def _decode_transition(body: bytes, lsn: int) -> TransitionEntry:
    check, pos = _decode_str(body, 0)
    version, pos = _decode_str(body, pos)
    group, pos = decode_labels(body, pos)
    from_code, to_code, cause_code, timestamp = _unpack(_TRANSITION, body, pos)
    pos += _TRANSITION.size
    if from_code not in CODE_STATE or to_code not in CODE_STATE:
        raise WalCorrupted("unknown state in audit entry")
    if cause_code not in CODE_CAUSE:
        raise WalCorrupted(f"unknown cause {cause_code} in audit entry")
    cause = CODE_CAUSE[cause_code]
    sample = drop = None
    if cause is Cause.SAMPLE:
        labels, pos = decode_labels(body, pos)
        (value,) = _unpack(_VALUE, body, pos)
        pos += _VALUE.size
        sample = DecidingSample(labels, value)
    elif cause is Cause.SERIES_DROPPED:
        (code,) = _unpack(_REASON, body, pos)
        if code not in _CODE_REASON:
            raise WalCorrupted(f"unknown drop reason {code} in audit entry")
        note, pos = _decode_str(body, pos + _REASON.size)
        series, pos = decode_labels(body, pos)
        drop = DropCause(_CODE_REASON[code], note, series)
    _end(body, pos)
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


def _decode_operator_drop(body: bytes, lsn: int) -> OperatorDropEntry:
    (at,) = _unpack(_AT, body, 0)
    note, pos = _decode_str(body, _AT.size)
    (count,) = _unpack(_COUNT, body, pos)
    pos += _COUNT.size
    labels = []
    # Not preallocated from the count: a corrupt count fails at the first
    # labels that aren't there, having allocated nothing.
    for _ in range(count):
        one, pos = decode_labels(body, pos)
        labels.append(one)
    _end(body, pos)
    return OperatorDropEntry(lsn, at, note, tuple(labels))


# --- records ---------------------------------------------------------------------------


def encode_write(entries: Sequence[AuditEntry]) -> bytes:
    """One write's entries as a stream: SOURCE_LSN|KIND|LENGTH, then the body, each."""
    parts = []
    for entry in entries:
        body = encode_body(entry)
        parts += [_ENTRY.pack(entry.lsn, kind_of(entry), len(body)), body]
    return b"".join(parts)


def decode_write(stream: bytes) -> list[AuditEntry]:
    """The entries `encode_write` wrote; WalCorrupted for anything else."""
    entries, pos = [], 0
    while pos < len(stream):
        lsn, kind, length = _unpack(_ENTRY, stream, pos)
        pos += _ENTRY.size
        if pos + length > len(stream):
            raise WalCorrupted("truncated audit entry")
        entries.append(decode_body(kind, stream[pos : pos + length], lsn))
        pos += length
    return entries


def encode_audit_record(more: bool, chunk: bytes) -> bytes:
    return _FLAG.pack(more) + chunk


def write_records(entries: Sequence[AuditEntry]) -> list[bytes]:
    """The AUDIT payloads of one write: its stream cut into CHUNK-sized parts."""
    stream = encode_write(entries)
    chunks = [stream[i : i + CHUNK] for i in range(0, len(stream), CHUNK)]
    return [encode_audit_record(i < len(chunks) - 1, chunk) for i, chunk in enumerate(chunks)]


def decode_audit_record(payload: bytes) -> tuple[bool, bytes]:
    """(whether the write goes on, this part of its stream); WalCorrupted for a
    record `encode_audit_record` never writes."""
    if len(payload) <= _FLAG.size:
        raise WalCorrupted("empty audit record")
    (flag,) = _FLAG.unpack_from(payload)
    if flag > 1:
        raise WalCorrupted(f"bad audit record flag {flag}")
    return bool(flag), payload[_FLAG.size :]


def encode_audit_header(log_id: bytes) -> bytes:
    if len(log_id) != LOG_ID_SIZE:
        raise ValueError("log id of the wrong size")
    return log_id


def decode_audit_header(rtype: int, payload: bytes) -> bytes:
    """The log id an AUDIT_HEADER holds; WalCorrupted for anything else."""
    if rtype != RecordType.AUDIT_HEADER:
        raise WalCorrupted("audit log does not begin with a header")
    if len(payload) != LOG_ID_SIZE:
        raise WalCorrupted("bad audit header")
    return payload


def _rank(entry: AuditEntry) -> tuple:
    """Where an entry goes among those of its SOURCE_LSN: the fact first, then the
    decisions in the store's delivery order: a removed check's closing, then
    per identity its series' phase entries (by series), then its alert's
    transitions (by group). Phase before transition because a series' edge
    is what moves its group's alert (FIRED fires it, RESOLVED resolves it),
    as the WAL records them (decision_codec.CanonicalOrder)."""
    match entry:
        case CheckRemovedEntry():
            return (1, 0, f"{entry.check}@{entry.version}", ())
        case PhaseEntry():
            return (1, 1, f"{entry.check}@{entry.version}", 0, entry.series.pairs)
        case TransitionEntry():
            return (1, 1, f"{entry.check}@{entry.version}", 1, entry.group.pairs)
    return (0,)


def _caused(decision: AuditEntry, fact: AuditEntry | None) -> bool:
    """Whether the fact at a decision's LSN (None: none, a sample's) is what decided it."""
    match decision:
        case CheckRemovedEntry() | TransitionEntry(cause=Cause.CONFIG):
            return isinstance(fact, ConfigEntry)
        case TransitionEntry(cause=Cause.SAMPLE) | PhaseEntry(cause=Cause.SAMPLE):
            return fact is None
    assert isinstance(decision, TransitionEntry | PhaseEntry) and decision.drop is not None
    if isinstance(fact, OperatorDropEntry):
        return decision.drop.reason is DropReason.OPERATOR and decision.drop.note == fact.note
    return isinstance(fact, TtlDropEntry) and decision.drop.reason is DropReason.TTL


def _phased(entry: AuditEntry, previous: AuditEntry | None) -> bool:
    """Whether a sample's alert transition comes right after its series' phase
    entry, of its identity, crossing FIRING the same way (anything else: True).

    The store audits a sample's decisions as the WAL records them (docs/adr/0049),
    where the decoder holds an alert change to the phase change before it, so a
    transition without one is damage. A drop's or a config's transition is
    derived and needs none."""
    if not (isinstance(entry, TransitionEntry) and entry.sample is not None):
        return True
    return (
        isinstance(previous, PhaseEntry)
        and (previous.lsn, previous.check, previous.version, previous.series)
        == (entry.lsn, entry.check, entry.version, entry.sample.labels)
        and _CROSSING.get(edge_of(previous.from_phase, previous.to_phase, previous.cause))
        == (entry.from_state, entry.to_state)
    )


class AuditScanner:
    """Reads AUDIT records in file order into entries, refusing what we never write.

    Order (docs/adr/0031): SOURCE_LSN never goes down. At one LSN there is
    at most one fact, first, then only the decisions it caused, each
    after the one before in delivery order: several decisions of one
    sample, a drop's closings, a config's closings and announcements. So a
    repeated entry, a fact twice, or a decision without its cause is damage.

    Public because the follower reads with it too (audit_follower.py): one
    definition of what a valid audit is, for the recovery that cuts and the
    reader that never does.
    """

    def __init__(self) -> None:
        self.last = -1  # the SOURCE_LSN of the last whole write's last entry
        # The first record of a write whose last record hasn't come, if any.
        self.unfinished_at: int | None = None
        self._parts: list[bytes] = []
        self._lsn, self._rank = -1, (0,)
        self._fact: AuditEntry | None = None
        self._previous: AuditEntry | None = None

    def feed(self, record_lsn: int, rtype: int, payload: bytes) -> list[AuditEntry]:
        """The entries of the write this record completes, if it does."""
        if rtype != RecordType.AUDIT:
            raise WalCorrupted(f"record of type {rtype} in the audit log")
        more, chunk = decode_audit_record(payload)
        if not self._parts:
            self.unfinished_at = record_lsn
        self._parts.append(chunk)
        if more:
            if len(chunk) != CHUNK:
                raise WalCorrupted(f"audit record {record_lsn} cut where the encoder never cuts")
            return []
        # A record's chunk is never empty, so the stream holds an entry at least.
        entries = decode_write(b"".join(self._parts))
        self._parts, self.unfinished_at = [], None
        for entry in entries:
            self._order(entry)
        self.last = entries[-1].lsn
        return entries

    def forget_unfinished(self) -> None:
        """Drop the parts of a write whose last record hasn't come. For a reader
        that will read that write again from its first record, once more of it is
        there; recovery never calls it (it cuts such a write)."""
        self._parts, self.unfinished_at = [], None

    def _order(self, entry: AuditEntry) -> None:
        rank = _rank(entry)
        if entry.lsn < self._lsn or (entry.lsn == self._lsn and rank <= self._rank):
            raise WalCorrupted(f"audit entries out of order at LSN {entry.lsn}")
        if entry.lsn != self._lsn:
            self._fact = None if rank[0] else entry
        self._lsn, self._rank = entry.lsn, rank
        if rank[0] and not _caused(entry, self._fact):
            raise WalCorrupted(
                f"an audit decision at LSN {entry.lsn} without the record that caused it"
            )
        if not _phased(entry, self._previous):
            raise WalCorrupted(f"an alert transition at LSN {entry.lsn} without its phase entry")
        self._previous = entry


class AuditLog:
    """audit.log over a RecordFile: recovered, appended to, read; never deleted.

    Only an unfinished write, never acknowledged to anyone, is cut at
    recovery (see `finish`); every whole write stays.

    gregoreo never deletes it (decided, docs/adr/0031): retention is
    for raw data, and this is the record of what was done with it. Moving
    it to cold storage belongs to that project.
    """

    def __init__(self, file: RecordFile) -> None:
        self._file = file
        self._last = -1
        self._unfinished: int | None = None
        self._headed = False

    def recover(self, log_id: bytes) -> None:
        """Read and check every record; torn tails stay for `finish` to cut.

        WalCorrupted for a header of another log or none, a record we never
        write, or entries out of order (see AuditScanner). A write whose last
        record is missing may end the file: a crash between its records,
        torn like a torn record, which `finish` cuts.
        """
        records = self._file.recover(cut=False)
        first = next(records, None)
        if first is None:
            return  # a crash before the header was durable: `finish` writes it
        if decode_audit_header(first[1], first[2]) != log_id:
            raise WalCorrupted("audit log belongs to another log")
        self._headed = True
        scanner = AuditScanner()
        for lsn, rtype, payload in records:
            scanner.feed(lsn, rtype, payload)
        self._last, self._unfinished = scanner.last, scanner.unfinished_at

    @property
    def headed(self) -> bool:
        """Whether the header is there (an audit created before a crash may lack it)."""
        return self._headed

    @property
    def last(self) -> int:
        """The SOURCE_LSN of the last whole write's last entry, -1 for none: where
        recovery derives again from."""
        return self._last

    @property
    def empty(self) -> bool:
        """Whether it holds no entry and no write begun: a header at most."""
        return self._last == -1 and self._unfinished is None

    def finish(self, log_id: bytes) -> None:
        """Cut the torn tail `recover` left, an unfinished write with it, and write
        the header if it isn't there.

        Why cut an unfinished write and not complete it: the rest of it may
        not be derivable again (a check that made its decisions is no longer
        configured), and a write left unfinished would make the next write
        read as its continuation. Cut, the audit holds whole writes only,
        and recovery derives again what it can of the one cut.
        """
        self._file.cut_tail(self._unfinished)
        self._unfinished = None
        if not self._headed:
            self._file.append(RecordType.AUDIT_HEADER, encode_audit_header(log_id))
            self._headed = True

    def append(self, entries: Sequence[Audited]) -> None:
        """Append the entries the audit doesn't hold yet as one write.

        One write, one record and one sync as a rule (group commit), several
        records each synced only when it doesn't fit one. Nothing at all
        when every entry is held already, or there are none.

        Idempotent by SOURCE_LSN, so live writes and recovery's catch-up are
        one path: what is at or below the audit's last SOURCE_LSN is held.
        That is exact because a write is whole (an unfinished one is cut at
        recovery) and no two writes share a SOURCE_LSN: each holds the
        entries of the WAL records one store write made, and their decisions.
        Options were a "caught up to" marker (a write per batch, only to say
        what SOURCE_LSN already says) or comparing what is skipped (a read of
        the tail at every start, for a mismatch that decoding and ordering
        already refuse at recovery).

        What is held is skipped before it is encoded: it may no longer be
        encodable. A drop's closing still owed after its drop's segment is
        gone comes back from the snapshot without its drop, which the entry
        needs, and the audit, holding it, needs nothing of it. Everything
        else is encoded before the first write: an entry that can't be is
        TypeError or ValueError with nothing written.
        """
        fresh = [encode_entry(a) for a in entries if a.lsn > self._last]
        if not fresh:
            return
        for payload in write_records(fresh):
            self._file.append(RecordType.AUDIT, payload)
        self._last = fresh[-1].lsn

    def read(self) -> Iterator[AuditEntry]:
        """Every entry, in file order."""
        records = self._file.read()
        next(records)  # the header, checked at recovery
        scanner = AuditScanner()
        for lsn, rtype, payload in records:
            yield from scanner.feed(lsn, rtype, payload)

    def close(self) -> None:
        self._file.close()
