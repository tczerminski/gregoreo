"""The audit log: `audit.log`, every domain fact but raw data, kept past retention
(docs/adr/0031).

Layout: AUDIT_HEADER(FORMAT_VERSION u8 | log id), then AUDIT records. Each store write that
made something auditable (a batch, a report of deliveries, a drop, a retention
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

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    ConfigApplied,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DropReason,
    RetentionForced,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import (
    DATA_EVENTS,
    Audited,
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    DropCause,
    OperatorDropEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import (
    AlertTransition,
    Cause,
    CheckClosing,
)
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.infrastructure.audit_codec import (
    decode_audit_header,
    encode_audit_header,
    write_records,
)
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
)
from gregoreo.facts.infrastructure.medium import RecordFile
from gregoreo.facts.infrastructure.phase_entry_codec import (
    alert_entry,
    phase_entry,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted

AUDIT = "audit.log"


# --- from what the store hands over to an entry -------------------------------------


def _transition(audited: Audited, t: AlertTransition) -> TransitionEntry:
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


def _check_closing(audited: Audited, closing: CheckClosing) -> CheckRemovedEntry:
    if audited.at is None:
        raise ValueError(f"a check's closing at LSN {audited.lsn} without its config's time")
    return CheckRemovedEntry(audited.lsn, closing.check, closing.version, audited.at)


def _config(audited: Audited, event: ConfigApplied) -> ConfigEntry:
    return ConfigEntry(audited.lsn, event)


def _dropped(audited: Audited, drop: SeriesDropped) -> OperatorDropEntry | TTLDropEntry:
    ids = drop.series_ids
    if drop.reason is DropReason.TTL:
        return TTLDropEntry(audited.lsn, drop.at, len(ids), ids[0], ids[-1])
    if len(audited.labels) != len(ids):
        raise ValueError(f"an operator's drop at LSN {audited.lsn} without every series' labels")
    return OperatorDropEntry(audited.lsn, drop.at, drop.note, audited.labels)


def _retention(audited: Audited, event: RetentionForced) -> RetentionEntry:
    return RetentionEntry(audited.lsn, event)


def _delivered(audited: Audited, event: Delivered) -> DeliveredEntry:
    return DeliveredEntry(audited.lsn, event)


def _scraping_leader(audited: Audited, event: ScrapingLeaderChanged) -> ScrapingLeaderEntry:
    if audited.sample is None:
        raise ValueError(f"a scraping leader change at LSN {audited.lsn} without its sample")
    return ScrapingLeaderEntry(audited.lsn, event, audited.sample)


def _scrapers_config(audited: Audited, event: ScrapersConfigApplied) -> ScrapersConfigEntry:
    return ScrapersConfigEntry(audited.lsn, event)


def _check_quarantined(audited: Audited, event: CheckQuarantined) -> CheckQuarantinedEntry:
    return CheckQuarantinedEntry(audited.lsn, event)


def _delivery_failed(audited: Audited, event: DeliveryFailed) -> DeliveryFailedEntry:
    return DeliveryFailedEntry(audited.lsn, event)


def _delivery_restored(audited: Audited, event: DeliveryRestored) -> DeliveryRestoredEntry:
    return DeliveryRestoredEntry(audited.lsn, event)


def _segment_compacted(audited: Audited, event: SegmentCompacted) -> SegmentCompactedEntry:
    return SegmentCompactedEntry(audited.lsn, event)


def _check_defined(audited: Audited, event: CheckDefined) -> CheckDefinedEntry:
    return CheckDefinedEntry(audited.lsn, event)


def _check_removed(audited: Audited, event: CheckRemoved) -> CheckRemovedEntry:
    return CheckRemovedEntry(audited.lsn, event.check, event.version, event.at)


# Every type the audit keeps, to what makes its entry. With DATA_EVENTS it
# covers every DomainEvent, plus the store's decisions (a test checks it):
# a type added later without an encoder here fails that test, and the write
# (encode_entry), rather than being left out (docs/adr/0031).
#
# The event goes to its encoder as Any, in one place: a dict can't tie a
# key's type to its value's parameter. So each row is made by `_row`, which
# ties them where the row is written: an encoder written against another
# row's event fails the type gate (tests/test_audit_table_gate.py swaps
# pairs and expects mypy to refuse each). Options were a table typed
# `Callable[[Audited, Any], ...]` per row (two swapped encoders type-check;
# only a test of the bytes could tell), an isinstance check in every encoder
# (a second statement of the same pairing, at run time), or a match in
# encode_entry (a third list of the types, beside this one and DATA_EVENTS).
type _Encoder = Callable[[Audited, Any], AuditEntry]


@dataclass(frozen=True, slots=True)
class _Row:
    """One row of AUDITED, its pairing checked by `_row`, which alone builds it:
    the type gate cannot see a `_Row(...)` written directly (its encoder is
    erased), so `tests/test_audit_table_gate.py`
    (`test_every_row_of_the_table_is_made_by_row`) holds that every row of
    the table is a `_row` call and `_Row` is built in `_row` only.

    Not a tuple: `_from_rows` takes rows only, so a row written as a plain
    `(kind, encode)` tuple, past `_row`, fails the type gate instead of
    entering the table unchecked (a `dict([...])` of pairs took both)."""

    kind: type
    encode: _Encoder


def _row[E](kind: type[E], encode: Callable[[Audited, E], AuditEntry]) -> _Row:
    """One row of AUDITED: `encode` is checked against `kind` here, then erased."""
    return _Row(kind, encode)


def _from_rows(*rows: _Row) -> dict[type, _Encoder]:
    """AUDITED from its rows, each made by `_row`."""
    return {row.kind: row.encode for row in rows}


# Mapping, not dict: read-only to the type gate, so a row set, updated or
# merged in after this line (a row `_row` never checked) fails it. Readers
# only look rows up. Options were a MappingProxyType (read-only at run time
# too, a second statement of what the gate already refuses) or a dict (any
# module could add an unchecked row).
AUDITED: Mapping[type, _Encoder] = _from_rows(
    _row(AlertTransition, _transition),
    _row(SeriesPhaseChanged, phase_entry),
    _row(AlertChanged, alert_entry),
    _row(CheckClosing, _check_closing),
    _row(ConfigApplied, _config),
    _row(SeriesDropped, _dropped),
    _row(RetentionForced, _retention),
    _row(SegmentCompacted, _segment_compacted),
    _row(Delivered, _delivered),
    _row(ScrapingLeaderChanged, _scraping_leader),
    _row(ScrapersConfigApplied, _scrapers_config),
    _row(CheckQuarantined, _check_quarantined),
    _row(DeliveryFailed, _delivery_failed),
    _row(DeliveryRestored, _delivery_restored),
    _row(CheckDefined, _check_defined),
    _row(CheckRemoved, _check_removed),
)

__all__ = ["AUDIT", "AUDITED", "DATA_EVENTS", "AuditLog", "encode_entry"]


def encode_entry(audited: Audited) -> AuditEntry:
    """The entry for what the store hands over; TypeError for a type with no encoder,
    ValueError for one missing what its entry needs."""
    encoder = AUDITED.get(type(audited.event))
    if encoder is None:
        raise TypeError(f"no audit encoder for {type(audited.event).__name__}")
    return encoder(audited, audited.event)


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

        WALCorrupted for a header of another log or none, a record we never
        write, or entries out of order (see AuditScanner). A write whose last
        record is missing may end the file: a crash between its records,
        torn like a torn record, which `finish` cuts.
        """
        records = self._file.recover(cut=False)
        first = next(records, None)
        if first is None:
            return  # a crash before the header was durable: `finish` writes it
        if decode_audit_header(first[1], first[2]) != log_id:
            raise WALCorrupted("audit log belongs to another log")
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
