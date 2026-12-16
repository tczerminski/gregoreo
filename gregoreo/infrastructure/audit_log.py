"""The audit log: `audit.log`, every domain fact but raw data, kept past retention
(docs/adr/0031).

Layout: AUDIT_HEADER(FORMAT_VERSION u8 | log id), then AUDIT records. Each store write that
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

from collections.abc import Callable, Iterator, Sequence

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
    RetentionEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TtlDropEntry,
)
from gregoreo.domain.checks.base import (
    AlertTransition,
    Cause,
    CheckRemoved,
)
from gregoreo.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.infrastructure.audit_codec import (
    AUDIT_FORMAT_VERSION,
    CHUNK,
    AuditKind,
    decode_audit_header,
    decode_audit_record,
    decode_body,
    decode_write,
    encode_audit_header,
    encode_audit_record,
    encode_body,
    encode_write,
    kind_of,
    write_records,
)
from gregoreo.infrastructure.audit_scanner import AuditScanner
from gregoreo.infrastructure.event_log import (
    RecordType,
)
from gregoreo.infrastructure.medium import RecordFile
from gregoreo.infrastructure.phase_entry_codec import (
    alert_entry,
    phase_entry,
)
from gregoreo.infrastructure.wal import WalCorrupted

AUDIT = "audit.log"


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

# The codec's names stay importable from here, where every importer found
# them before the codec moved to audit_codec.py (a move with no behaviour).
__all__ = [
    "AUDIT",
    "AUDITED",
    "AUDIT_FORMAT_VERSION",
    "CHUNK",
    "DATA_EVENTS",
    "AuditKind",
    "AuditLog",
    "decode_audit_header",
    "decode_audit_record",
    "decode_body",
    "decode_write",
    "encode_audit_header",
    "encode_audit_record",
    "encode_body",
    "encode_write",
    "kind_of",
    "write_records",
]


def encode_entry(audited: Audited) -> AuditEntry:
    """The entry for what the store hands over; TypeError for a type with no encoder,
    ValueError for one missing what its entry needs."""
    encoder = AUDITED.get(type(audited.event))
    if encoder is None:
        raise TypeError(f"no audit encoder for {type(audited.event).__name__}")
    return encoder(audited)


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
