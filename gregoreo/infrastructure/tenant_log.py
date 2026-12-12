"""A tenant's log: WAL segments and the series catalog over a medium (docs/adr/0025),
each segment beginning with a header and a snapshot (docs/adr/0027)."""

import hashlib
import itertools
import os
import struct
from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
from dataclasses import dataclass

from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    HaConfigApplied,
    HaLeaderChanged,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.audit import Audited, AuditEntry
from gregoreo.domain.ha import HaLeaders
from gregoreo.domain.open_alerts import OpenAlertsState
from gregoreo.domain.snapshot import Snapshot
from gregoreo.infrastructure import snapshot_codec
from gregoreo.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.infrastructure.event_log import (
    Encoded,
    EntryType,
    RecordType,
    decode_definition,
    decode_record,
    encode_definition,
    encode_events,
    event_lsns,
    pack_events,
    pack_fact,
)
from gregoreo.infrastructure.medium import Medium, RecordFile
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted

_SEGMENT_PREFIX, _SEGMENT_SUFFIX = "wal/", ".seg"
_CATALOG_PREFIX, _CATALOG_SUFFIX = "series.", ".catalog"
# A catalog entry: WAL_LSN, then the definition as the WAL stores it
# (SERIES_ID|LABELS_COUNT|labels, see event_log.py). The LSN says where the
# definition is in the log: recovery uses it to tell definitions whose
# segment is gone (only the catalog has them) from those it will meet in a
# segment, and to check that the two agree.
_LSN = struct.Struct("<Q")
# A CATALOG_DROPS payload (docs/adr/0030): DROP_LSN|COUNT, then COUNT x
# SERIES_ID u64, ascending; DROP_LSN is that of the SERIES_DROPPED record.
# Only which series and where, not the reason, note or time: what keeps a
# series dropped once its record's segment is gone is the first, and the
# reason, note and time are in the audit log (docs/adr/0031). One entry per record,
# never split: its 12 bytes of head are fewer than the record's 15 (reason,
# time, note length, count), so whatever fits the record fits the entry.
_DROPS = struct.Struct("<QI")
_SERIES_ID = struct.Struct("<Q")

# Which log a file belongs to: random, made with the log's first segment,
# in every segment header and the catalog header (docs/adr/0027). Random
# rather than the tenant's name: a tenant re-created under the same name,
# or a copy restored next to the original, shares the name but not the
# history, and mixing their files must be refused.
LOG_ID_SIZE = 16
# SEGMENT_HEADER payload: LOG_ID|START_LSN|PREV_HASH. PREV_HASH is the
# SHA-256 of the previous segment's records (32 zero bytes for the log's
# first segment), each hashed as LSN u64|TYPE u8|LENGTH u32|payload, in
# order. Over the records, not the file's bytes: the chain then means the
# same on any medium (a memory one has no bytes), and a record's own CRC
# already covers its bytes on disk.
_SEGMENT_HEADER = struct.Struct("<16sQ32s")
_HASHED = struct.Struct("<QBI")
_NO_HASH = bytes(32)
# CATALOG_HEADER payload: LOG_ID|NEXT_SERIES_ID u64. CATALOG_END payload:
# COUNT u32|SHA-256 of the records between the header and the end, each
# hashed as a segment's are (LSN|TYPE|LENGTH|payload, see _HASHED).
_CATALOG_HEADER = struct.Struct("<16sQ")
_CATALOG_END = struct.Struct("<I32s")
# Records that frame a segment; anywhere else, they are corruption.
FRAMING = frozenset({RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END})


def _random_log_id() -> bytes:
    return os.urandom(LOG_ID_SIZE)


def segment_name(start: int) -> str:
    # Zero-padded, so names sort like the LSNs they hold; 20 digits fit any u64.
    return f"{_SEGMENT_PREFIX}{start:020d}{_SEGMENT_SUFFIX}"


def base_of(name: str) -> int:
    """A file's first LSN, from its name: a segment's start, 0 for every other file.

    What a disk medium opens a file with (DiskMedium's `base_of`): the base
    lives in the name, never in the file, so a file's size is its records'
    bytes on disk as in the model. Only a name `segment_name` writes counts;
    anything else that merely looks like one ("wal/5.seg") is not a segment.
    """
    digits = name.removeprefix(_SEGMENT_PREFIX).removesuffix(_SEGMENT_SUFFIX)
    if digits.isascii() and digits.isdigit() and segment_name(int(digits)) == name:
        return int(digits)
    return 0


def catalog_name(lsn: int) -> str:
    """A catalog generation's file: `lsn` is the log's end when it was started."""
    # Padded like a segment's, so generations sort by age (docs/adr/0030).
    return f"{_CATALOG_PREFIX}{lsn:020d}{_CATALOG_SUFFIX}"


@dataclass(frozen=True)
class SegmentInfo:
    """One segment: LSNs [start, end). The active segment's end moves.

    `newest_timestamp`: the newest sample time among its events, None if it
    has none; what retention compares with the TTL (docs/adr/0029).
    """

    start: int
    end: int
    name: str
    newest_timestamp: int | None = None


@dataclass(frozen=True)
class CatalogDrop:
    """A CATALOG_DROPS entry: the series a SERIES_DROPPED record named (docs/adr/0030).

    Not a domain event, and never turned into one: see `_below`.
    """

    series_ids: tuple[SeriesId, ...]


@dataclass(frozen=True)
class SegmentHeader:
    log_id: bytes
    start: int
    prev_hash: bytes


def encode_segment_header(header: SegmentHeader) -> bytes:
    if len(header.log_id) != LOG_ID_SIZE or len(header.prev_hash) != len(_NO_HASH):
        raise ValueError("log id or hash of the wrong size")
    return _SEGMENT_HEADER.pack(header.log_id, header.start, header.prev_hash)


def decode_segment_header(rtype: int, payload: bytes) -> SegmentHeader:
    if rtype != RecordType.SEGMENT_HEADER:
        raise WalCorrupted("segment does not begin with a header")
    if len(payload) != _SEGMENT_HEADER.size:
        raise WalCorrupted("bad segment header")
    return SegmentHeader(*_SEGMENT_HEADER.unpack(payload))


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
    if len(header.log_id) != LOG_ID_SIZE:
        raise ValueError("log id of the wrong size")
    return _CATALOG_HEADER.pack(header.log_id, header.next_series_id)


def decode_catalog_header(rtype: int, payload: bytes) -> CatalogHeader:
    """What a generation's first record holds; WalCorrupted for anything else."""
    if rtype != RecordType.CATALOG_HEADER:
        raise WalCorrupted("catalog does not begin with a header")
    if len(payload) != _CATALOG_HEADER.size:
        raise WalCorrupted("bad catalog header")
    return CatalogHeader(*_CATALOG_HEADER.unpack(payload))


def encode_catalog_end(count: int, digest: bytes) -> bytes:
    if len(digest) != len(_NO_HASH):
        raise ValueError("hash of the wrong size")
    return _CATALOG_END.pack(count, digest)


def decode_catalog_end(rtype: int, payload: bytes) -> tuple[int, bytes]:
    """(COUNT, SHA-256) of a generation's base, from its CATALOG_END."""
    if rtype != RecordType.CATALOG_END:
        raise WalCorrupted(f"record of type {rtype} is not a catalog end")
    if len(payload) != _CATALOG_END.size:
        raise WalCorrupted("bad catalog end")
    count, digest = _CATALOG_END.unpack(payload)
    return count, digest


def _hash_record(hasher: hashlib._Hash, lsn: int, rtype: int, payload: bytes) -> None:
    hasher.update(_HASHED.pack(lsn, rtype, len(payload)))
    hasher.update(payload)


class SegmentReader:
    """One segment's records in the order a segment must have them, hashed as read.

    `read_head` reads SEGMENT_HEADER, the SNAPSHOT records and SNAPSHOT_END,
    and says whether they were all there; `rest` then yields the records
    after them, refusing any framing record among them. Every record read
    goes into `hash`, so the chain is checked in the same pass that replays
    the segment, never a pass of its own.
    """

    def __init__(self, records: Iterable[tuple[int, int, bytes]]) -> None:
        self._records = iter(records)
        self.hash = hashlib.sha256()
        self.header: SegmentHeader | None = None
        self.snapshot: list[bytes] | None = None  # payloads, once SNAPSHOT_END was read
        self.events_start = 0  # LSN right after SNAPSHOT_END
        self.end = 0  # LSN right after the last record read

    def _next(self) -> tuple[int, int, bytes] | None:
        record = next(self._records, None)
        if record is not None:
            _hash_record(self.hash, *record)
            self.end = record[0] + HEADER_SIZE + len(record[2])
        return record

    def read_head(self) -> bool:
        """True if the header and a whole snapshot are there; False if the records
        end first (an empty segment too); WalCorrupted for anything out of order."""
        if (record := self._next()) is None:
            return False
        self.header = decode_segment_header(record[1], record[2])
        payloads: list[bytes] = []
        while (record := self._next()) is not None:
            lsn, rtype, payload = record
            if rtype == RecordType.SNAPSHOT:
                payloads.append(payload)
                continue
            if rtype != RecordType.SNAPSHOT_END:
                raise WalCorrupted(f"record of type {rtype} inside a snapshot")
            if payload:
                raise WalCorrupted("snapshot end with a payload")
            # The codec refuses no payloads too; checked here as well so a
            # snapshot that is never decoded (an older segment's) is still
            # held to the same frame.
            if not payloads:
                raise WalCorrupted("snapshot end without a snapshot")
            self.snapshot = payloads
            self.events_start = lsn + HEADER_SIZE
            return True
        return False

    def rest(self) -> Iterator[tuple[int, int, bytes]]:
        """The records after the snapshot: events, deliveries, applied configs."""
        if self.snapshot is None:
            raise RuntimeError("read_head first")
        while (record := self._next()) is not None:
            if record[1] in FRAMING:
                raise WalCorrupted(f"framing record of type {record[1]} among events")
            yield record


def empty_snapshot(lsn: int) -> Snapshot:
    """The state of a log with nothing in it yet: what its first segment begins with."""
    return Snapshot(lsn, {}, (), -1, OpenAlertsState((), ()), {}, None)


class TenantLog:
    """The store's EventLog over a medium: WAL segments plus the series catalog.

    Segments: the WAL cut into files named by their first LSN. LSNs stay the
    global byte offset across all of them, so nothing that holds an LSN
    changes meaning. The store calls `roll` between batches; a segment whose
    events reached `segment_size` is closed and a new one started, beginning
    with a header and a snapshot of the store's state (docs/adr/0027).
    Closed segments can be deleted, oldest first.

    Catalog: every series definition, with the LSN of its WAL record, and
    every drop of series (docs/adr/0030), with the LSN of its SERIES_DROPPED
    record. The WAL record is written first, then the catalog record, both
    synced. The catalog may lag the WAL (a crash between the two), never
    lead it; recovery appends what it lacks. Once the catalog holds a
    segment's definitions and drops, the segment can go: its series stay
    defined, and its dropped series stay dropped. Once a drop's segment is
    gone too, its series leave the catalog: `compact_catalog` writes the
    next generation without them (docs/adr/0030).
    """

    def __init__(
        self,
        medium: Medium,
        segment_size: int = 64 << 20,
        new_log_id: Callable[[], bytes] = _random_log_id,
    ) -> None:
        # Positive, so a segment that reached the limit holds a record and the
        # next one starts elsewhere: with 0 an empty segment would "roll" to
        # a file of the same name.
        if segment_size <= 0:
            raise ValueError("segment_size must be positive")
        self._medium = medium
        self._segment_size = segment_size
        self._files: dict[int, RecordFile] = {}  # start -> segment, oldest first
        # start -> the newest sample time in it (None: no sample), kept as
        # samples are written and read back on recovery, which reads every
        # event anyway. Options were a field in the segment header (known
        # only once the segment is closed, and a header can't be rewritten
        # without breaking the hash chain) or rereading a segment when
        # retention asks (a decode of 64 MiB per segment per roll); this is
        # an int per segment.
        self._newest: dict[int, int | None] = {}
        self._catalog: RecordFile | None = None
        # WAL LSNs of the definitions and drops the catalog holds (one set:
        # an LSN is one record's or one entry's, never both). One int per
        # series ever defined, the same order of memory as the registry
        # itself; enough to reconcile and to check a deletion without
        # rereading the catalog file.
        self._cataloged: set[int] = set()
        # The catalog's drop entries: DROP_LSN -> the series named. What
        # compaction looks at, at every retention pass, to know without
        # reading the catalog whether any definition can leave; one entry
        # per drop record until its definitions leave with it.
        self._drops: dict[int, tuple[SeriesId, ...]] = {}
        # The current generation: (its LSN, the next series ID its header
        # gives). Other generations found by recovery, to delete once it
        # has passed (see _open_catalog).
        self._generation = (0, 0)
        self._stale: list[str] = []
        self._new_log_id = new_log_id
        self._log_id = b""
        # SHA-256 of the active segment's records so far, kept as they are
        # written: the next segment's header needs it at the roll. Options
        # were rereading the segment at the roll (64 MiB of reads per roll,
        # but a hash that is plainly of what the medium holds) or this, a
        # hash update per append over bytes just written anyway. Every write
        # to a segment goes through _write or _start_segment, which keep it.
        self._hash = hashlib.sha256()
        # Where the active segment's events begin (after its snapshot).
        self._events_start = 0
        # A newest segment without a whole snapshot, to delete once recovery
        # has checked everything else (see recover).
        self._dropped: int | None = None
        # The oldest retained segment's snapshot, read by recover: what the
        # store seeds HA leaders from, and recovery checks them from
        # (docs/adr/0034).
        self._first: Snapshot | None = None
        # Set by finish_recovery, after recover's events have all been read:
        # only then are the active segment's hash and events start known and
        # its torn tail cut, so writing or rolling before is a caller's bug,
        # refused rather than chaining a wrong hash.
        self._recovered = False
        # What finish_recovery repairs, once recover's events are all read:
        # (definitions and drops the catalog lacks, the next series ID).
        self._unrepaired: tuple[list[tuple[int, SeriesDefined | SeriesDropped]], int] | None = None
        # One above every series ID recovery met, dropped or not: the
        # catalog's definitions of series whose drop aged out are met but
        # not replayed, so the registry can't count them itself.
        self._next_series_id = 0
        # docs/adr/0031. The audit log, on the same medium, opened by
        # recover. Why here, behind the EventLog port, and not a port of its
        # own: it lives and dies with this log (same medium, same log id,
        # same recovery that must refuse before repairing anything), and
        # the one guard it needs, never deleting a segment the audit hasn't
        # reached, is this log's delete. Options were an audit port next to
        # the log, wired by the composition root (two objects every test and
        # root must pair, and the delete would need the other's position) or
        # this; a log that never deletes (the bench's) can keep none.
        self._audit: AuditLog | None = None
        # The WAL position the audit has accounted for: every auditable fact
        # and decision below it is in the audit. Moved by `audit`, which the
        # store calls after every write it makes (with nothing, if nothing
        # was auditable); at recovery the active segment's start, since a
        # roll comes only after the audit of everything before it.
        #
        # Why a position and not the audit's last SOURCE_LSN: a segment of
        # samples that decided nothing has no entry at all, so the last
        # SOURCE_LSN would stay below its end forever and the guard would
        # refuse to delete it. Only the writer knows it has audited a write
        # that had nothing to audit.
        self._audited = 0

    @staticmethod
    def encode(events: Sequence[DomainEvent]) -> Encoded:
        """Encode one sample's events; ValueError if the WAL or the catalog can't hold them."""
        encoded = encode_events(events)
        # Checked here, before anything is written: a definition the catalog
        # can't hold, found only after its WAL record is durable, would leave
        # a series recovery can never catalog. A catalog entry is 7 bytes
        # longer than the WAL's (an LSN for the entry type), so a definition
        # that fits a WAL record may not fit a catalog record. Through the
        # store it always does (a definition comes with its sample's 26
        # bytes), but the log doesn't rely on its caller for that.
        for event in events:
            if isinstance(event, SeriesDefined):
                size = _LSN.size + len(encode_definition(event.series_id, event.labels))
                if size > MAX_PAYLOAD_SIZE:
                    raise ValueError("series definition too large for the catalog")
        return encoded

    @property
    def _active(self) -> RecordFile:
        return self._files[next(reversed(self._files))]

    def _ready(self) -> None:
        if not self._recovered:
            raise RuntimeError("read every recovered event before writing to the log")

    def _write(self, rtype: int, payload: bytes) -> int:
        self._ready()
        lsn = self._active.append(rtype, payload)
        _hash_record(self._hash, lsn, rtype, payload)
        return lsn

    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
        """Write a batch to the active segment; yields (index in batch, LSN of each
        event) once its record and the record's catalog entries are durable."""
        for indexes, payload in pack_events(batch):
            lsn = self._write(RecordType.EVENTS, payload)
            # WAL first, then the catalog, then the caller hears of it.
            # Options for the order: catalog first would let the catalog
            # hold a series the WAL never got (a crash in between), and
            # recovery couldn't tell it from corruption; WAL first leaves
            # the catalog behind at worst, and recovery repairs that from
            # the WAL. Yielding only after both means a caller never acts on
            # a definition recovery would still have to repair, though a
            # crash in between still raises to a caller whose batch is
            # durable: at least once, as everywhere else.
            self._saw(next(reversed(self._files)), (batch[i].newest for i in indexes))
            entries = list(_definitions(batch, indexes, lsn))
            if entries:
                self._append_catalog(entries)
            yield from event_lsns(batch, indexes, lsn)

    def _saw(self, start: int, timestamps: Iterable[int | None]) -> None:
        """Note sample times durable in segment `start`."""
        known = [t for t in (self._newest[start], *timestamps) if t is not None]
        self._newest[start] = max(known, default=None)

    def append[
        E: (
            Delivered,
            ConfigApplied,
            RetentionForced,
            SeriesDropped,
            HaConfigApplied,
            CheckQuarantined,
            DeliveryFailing,
            DeliveryRestored,
        )
    ](self, event: E) -> list[Recorded[E]]:
        """Write a fact; a drop's record(s) each followed by its catalog entry.

        `pack_fact` splits and encodes everything first, so a fact that
        can't be written is a ValueError before anything is.
        """
        out = []
        for rtype, payload, part in pack_fact(event):
            lsn = self._write(rtype, payload)
            if isinstance(part, SeriesDropped):
                # WAL first, then the catalog, record by record, as for
                # definitions (append_encoded) and for the same reason: a
                # crash in between leaves a catalog that lags, which
                # recovery repairs, never one holding a drop the log
                # doesn't. Per record, not once after all of them: a crash
                # between the records of a split drop then leaves each
                # durable record cataloged or repairable, and nothing else.
                self._append_drop(lsn, part.series_ids)
            out.append(Recorded(lsn, part))
        return out

    def next_series_id(self) -> int:
        """No new series may get an ID below this (docs/adr/0030); once recovered.

        The larger of the current generation's header and one above every
        ID recovery met.
        """
        self._ready()
        return self._next_series_id

    def audit(self, entries: Sequence[Audited]) -> None:
        """Append what the store's last write made auditable, synced, then note that
        the audit has reached the log's end (docs/adr/0031).

        WAL first, then the audit: the store calls this after its write is
        durable and before the caller hears of it, with an empty list when
        nothing in the write is auditable. Entries the audit already holds
        are skipped (AuditLog.append), so recovery's catch-up is this call too.
        """
        self._ready()
        assert self._audit is not None
        self._audit.append(entries)
        self._audited = self._active.end

    def audited_to(self) -> int:
        """The audit's last SOURCE_LSN (-1: none): recovery re-derives from there."""
        assert self._audit is not None
        return self._audit.last

    def read_audit(self) -> Iterator[AuditEntry]:
        """Every audit entry, in file order."""
        assert self._audit is not None
        return self._audit.read()

    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        """Start a new segment at LSN L, beginning with `snapshot(L)`, if the active
        one's events reached the size limit (docs/adr/0027).

        Called by the store between batches, never inside one, so a segment
        may exceed the limit by one batch. Options were cutting inside a
        batch (a record could not span files anyway, and a batch's records
        would sit in two segments) or a hard cap (rejecting or splitting
        batches early); the limit is a target for retention's granularity,
        not a quota, so the simplest rule won.

        The limit counts the events only, not the header and snapshot: a
        snapshot bigger than the limit would otherwise roll after every
        batch, a segment per batch each carrying the whole state. A file is
        then its snapshot plus about `segment_size`.
        """
        self._ready()
        start = self._active.end
        if start - self._events_start < self._segment_size:
            return False
        self._start_segment(start, self._hash.digest(), snapshot(start))
        return True

    def _start_segment(self, start: int, prev_hash: bytes, snapshot: Snapshot) -> None:
        """Header, snapshot and its end, each synced; only then does the segment
        take events. A crash before the end leaves a newest segment without
        one, which recovery deletes (it holds no events)."""
        if snapshot.lsn != start:
            raise ValueError(f"snapshot at {snapshot.lsn} for a segment at {start}")
        payloads = snapshot_codec.encode(snapshot)  # ValueError before anything is written
        file = self._medium.open(segment_name(start), start)
        list(file.recover())  # empty; sets its end
        hasher = hashlib.sha256()
        records = [
            (
                RecordType.SEGMENT_HEADER,
                encode_segment_header(SegmentHeader(self._log_id, start, prev_hash)),
            ),
            *((RecordType.SNAPSHOT, p) for p in payloads),
            (RecordType.SNAPSHOT_END, b""),
        ]
        for rtype, payload in records:
            _hash_record(hasher, file.append(rtype, payload), rtype, payload)
        self._files[start] = file
        self._newest[start] = None
        self._hash = hasher
        self._events_start = file.end

    def segments(self) -> list[SegmentInfo]:
        """Retained segments, oldest first; the last one is active."""
        starts = list(self._files)
        ends = [*starts[1:], self._active.end]
        return [
            SegmentInfo(s, e, segment_name(s), self._newest[s])
            for s, e in zip(starts, ends, strict=True)
        ]

    def size(self) -> int:
        """Bytes on the medium, every segment and the catalog: what a disk limit counts."""
        # The catalog too: a limit that left it out would not be what the
        # disk holds. It grows with every series defined and shrinks as
        # dropped ones leave it (compact_catalog), so churn that drops its
        # series levels off; series that are never dropped still add up,
        # and past the limit every roll deletes every closed segment
        # (docs/adr/0029, docs/adr/0030).
        #
        # Not the audit (docs/adr/0031): it is never deleted, so a limit
        # counting it could only be met by deleting segments ever faster,
        # until every roll deleted every closed one. Options were counting
        # it (the limit is then "the disk", until the audit alone exceeds
        # it) or this: the limit bounds what retention can act on.
        return sum(self._medium.size(name) for name in self._medium.names() if name != AUDIT)

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment; its series live on in the catalog."""
        if start == next(reversed(self._files)):
            raise ValueError("the active segment can't be deleted")
        # Oldest only: deleting one in the middle would leave a gap, and a gap
        # is what recovery reads as lost data.
        if start != next(iter(self._files)):
            raise ValueError(f"only the oldest segment can be deleted, not {start}")
        # docs/adr/0031, "never behind across a roll": the segment's facts
        # and decisions must be in the audit before the segment goes, or
        # the audit would lose them with it. Holds by construction (the
        # store audits every write before the next roll); a raise, not an
        # assert, for the same reason as below.
        end = list(self._files)[1]
        if self._audited < end:
            raise RuntimeError(
                f"segment {start} ends at {end}, past what the audit has reached ({self._audited})"
            )
        file = self._files[start]
        # Holds by construction (WAL, then catalog; recovery reconciles
        # before anything else runs). Checked anyway, with a raise rather
        # than an assert: the delete can't be undone, so the guard must hold
        # under `python -O` too. RuntimeError, not WalCorrupted: if it fails
        # the files are fine and this code is wrong.
        # A drop too: deleting a segment whose drop the catalog lacks would
        # bring its series back from the catalog's definitions (docs/adr/0030).
        uncataloged = [
            r.lsn
            for r in _decode_all(file.read(start))
            if isinstance(r.event, SeriesDefined | SeriesDropped) and r.lsn not in self._cataloged
        ]
        if uncataloged:
            raise RuntimeError(
                f"segment {start} has definitions or drops the catalog lacks: {uncataloged}"
            )
        file.close()
        del self._files[start], self._newest[start]
        self._medium.delete(segment_name(start))

    def compact_catalog(self, next_series_id: int) -> bool:
        """Write the catalog's next generation without the series that can leave;
        False, writing nothing, if none can (docs/adr/0030).

        A series can leave once the oldest retained segment starts after
        its drop: every record of a series lies at or before its drop, so
        no retained segment holds anything of it, and nothing on the medium
        needs its definition to be read. Its drop entry leaves with it.
        Options were earlier (as soon as it is dropped: a retained segment
        would then hold samples recovery can't decode, of a series it no
        longer knows) or this.

        `next_series_id` goes in the new header, from the caller (the store
        passes its registry's counter; the log doesn't know the registry):
        once the highest ID has left, the header is all that keeps it from
        being handed out again. ValueError, before anything is written, if
        it isn't above every ID the generation holds.

        Generations rather than rewriting the file in place: a new file is
        written in full and synced, and only then is the old one deleted.
        A crash in between leaves two, and recovery takes the newest whole
        one. Options were a `Medium.replace` (write, fsync, rename, fsync
        the directory: one catalog always, but an atomic primitive every
        medium must provide, the in-memory one simulate with its crashes,
        and object storage has none) or carrying definitions in segment
        snapshots (rejected in docs/adr/0025). This needs only what Medium
        has, the pattern of SNAPSHOT_END.
        """
        self._ready()
        first = next(iter(self._files))
        leaving = {lsn for lsn in self._drops if lsn < first}
        if not leaving:
            return False
        assert self._catalog is not None
        gone = {series_id for lsn in leaving for series_id in self._drops[lsn]}
        entries = _generation_entries(self._catalog.read())
        held = [e.series_id for _, e in entries if isinstance(e, SeriesDefined)]
        if next_series_id <= max(held, default=-1):
            raise ValueError(f"next series ID {next_series_id}, yet series {max(held)} exist")
        kept = [
            (lsn, entry)
            for lsn, entry in entries
            if lsn not in leaving
            and not (isinstance(entry, SeriesDefined) and entry.series_id in gone)
        ]
        old = catalog_name(self._generation[0])
        lsn = self._active.end
        # A generation is named by the log's end when it is written, so a
        # second compaction with nothing logged since would write into the
        # file it replaces, and a crash there would leave no whole catalog.
        # The store never does that (a compaction follows a roll, which
        # logs a snapshot); a caller that does is a bug, stopped before
        # anything is written. Options were naming generations by a
        # counter (a second name to keep in step with the log's LSNs, which
        # recovery orders by) or this.
        if lsn == self._generation[0]:
            raise RuntimeError(f"a generation at LSN {lsn} is the current one")
        file = self._write_generation(lsn, next_series_id, kept)
        # Switched before the old file's delete: the new generation is the
        # catalog from the moment its end is durable, so a delete that
        # fails (an I/O error, not a crash) leaves a stale file for the next
        # recovery, never a log still appending to the file it was deleting.
        self._catalog.close()
        self._catalog, self._generation = file, (lsn, next_series_id)
        self._cataloged = {lsn for lsn, _ in kept}
        for drop in leaving:
            del self._drops[drop]
        self._next_series_id = max(self._next_series_id, next_series_id)
        self._medium.delete(old)
        return True

    def _write_generation(
        self,
        lsn: int,
        next_series_id: int,
        entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
    ) -> RecordFile:
        """A whole generation, each record synced: header, base, then its end."""
        file = self._medium.open(catalog_name(lsn))
        list(file.recover())  # a new file: no records; sets its end
        header = CatalogHeader(self._log_id, next_series_id)
        file.append(RecordType.CATALOG_HEADER, encode_catalog_header(header))
        hasher, count = hashlib.sha256(), 0
        for rtype, payload in _catalog_records(entries):
            _hash_record(hasher, file.append(rtype, payload), rtype, payload)
            count += 1
        file.append(RecordType.CATALOG_END, encode_catalog_end(count, hasher.digest()))
        return file

    def recover(self) -> tuple[Snapshot, Iterator[Recorded[DomainEvent]]]:
        """The newest segment's snapshot, and every retained event.

        Done here, before returning: the catalog's newest complete
        generation is read and checked (_open_catalog), or the first one
        created with the log id for a new log; a newest segment without a
        whole snapshot (a crash during a roll; it holds no events) is
        deleted, after making sure the segment before it has one; a log
        without segments gets its first, beginning with the empty snapshot;
        and the oldest retained segment's snapshot is read (strictly, as a
        closed segment is), kept for `first_snapshot()`: the store seeds the
        HA leaders from it before it replays (docs/adr/0034).

        Then, lazily: the catalog's definitions and drops whose segment is
        gone (LSN below the first retained segment), in LSN order, then
        every segment's events, oldest first, all held to the rules of a
        series' life (_Lineage). While the segments are read each is
        checked: its header names this log and its start, its records
        follow the frame, a closed one ends where the next begins, and its
        hash is the next one's PREV_HASH (the oldest retained segment's own
        PREV_HASH can't be checked: its predecessor is gone). The HA leader
        changes are held to the leaders replayed from the oldest snapshot
        (_Leaders), and every later segment's snapshot is decoded in full
        and its HA section compared with that replay. The repairs
        (definitions and drops the catalog lacks appended, the torn tails cut,
        the catalog's other generations deleted) wait for finish_recovery,
        after every event was read and the reader refused nothing, so a
        refused log is left exactly as it was found.
        """
        names = self._medium.names()
        starts = sorted(
            int(name[len(_SEGMENT_PREFIX) : -len(_SEGMENT_SUFFIX)])
            for name in names
            if name.startswith(_SEGMENT_PREFIX) and name.endswith(_SEGMENT_SUFFIX)
        )
        generations = sorted(
            int(name[len(_CATALOG_PREFIX) : -len(_CATALOG_SUFFIX)])
            for name in names
            if name.startswith(_CATALOG_PREFIX) and name.endswith(_CATALOG_SUFFIX)
        )
        # Before opening one, which would create it: a refused log is left as found.
        if starts and not generations:
            raise WalCorrupted("segments without a catalog")
        # The audit is written right after the first catalog generation and
        # before the first segment, and never deleted (docs/adr/0031): with
        # segments it is there, and without a catalog it can't be.
        audited = AUDIT in names
        if starts and not audited:
            raise WalCorrupted("segments without an audit log")
        if audited and not generations:
            raise WalCorrupted("an audit log without a catalog")
        catalog = self._open_catalog(generations, has_segments=bool(starts), audited=audited)
        if audited:
            self._open_audit()
            assert self._audit is not None
            if starts and not self._audit.headed:
                raise WalCorrupted("audit log without its header")
        self._cataloged = set(catalog)
        self._drops = {
            lsn: entry.series_ids
            for lsn, entry in catalog.items()
            if isinstance(entry, CatalogDrop)
        }
        self._files = {s: self._medium.open(segment_name(s), s) for s in starts}
        self._newest = dict.fromkeys(starts)

        snapshot = self._head(starts[-1], strict=False) if starts else None
        if starts and snapshot is None:
            # Checked before anything is deleted: the segment before it must
            # begin with a whole snapshot, or the only segment must be the
            # log's first with nothing cataloged (a crash creating the log).
            if len(starts) > 1:
                snapshot = self._head(starts[-2], strict=True)
                if snapshot is None:
                    raise WalCorrupted(f"segment {starts[-2]} has no complete snapshot")
            elif starts[0] != 0 or catalog:
                raise WalCorrupted(f"the only segment, {starts[0]}, has no complete snapshot")
            else:
                self._refuse_audit_of_another_log()
            dropped = starts.pop()
            self._files.pop(dropped).close()
            del self._newest[dropped]
            if starts:
                # Deleted once every older segment has passed its checks and
                # the reader its own (finish_recovery): a refused log is left
                # as found, this file too. Only events would make it matter,
                # and it has none.
                self._dropped = dropped
            else:
                # The log's first segment, about to be created again under
                # the same name; nothing older to check first.
                self._medium.delete(segment_name(dropped))
        if snapshot is None:
            if catalog:
                lsn = min(catalog)
                raise _stray(lsn, catalog[lsn])
            self._refuse_audit_of_another_log()
            if self._catalog is None:
                # A new log: nothing in it can refuse it, so its first
                # generation is written now, before its first segment.
                self._log_id = self._new_log_id()
                self._catalog = self._write_generation(0, 0, [])
            # Then the audit's header, if a crash came before it was durable.
            if self._audit is None:
                self._open_audit()
            assert self._audit is not None
            self._audit.finish(self._log_id)
            snapshot = empty_snapshot(0)
            self._start_segment(0, _NO_HASH, snapshot)
        # docs/adr/0034. The oldest segment's snapshot too, now, before any
        # event: the store seeds HA leaders from it before it replays, and
        # _replay checks every leader change from it. Strictly, as _replay
        # reads a closed segment; only its head is read here.
        oldest = next(iter(self._files))
        if oldest == next(reversed(self._files)):
            self._first = snapshot
        elif (first := self._head(oldest, strict=True)) is None:
            raise WalCorrupted(f"segment {oldest} has no complete snapshot")
        else:
            self._first = first
        return snapshot, self._replay(catalog)

    def first_snapshot(self) -> Snapshot:
        """Once recover was called: the oldest retained segment's snapshot."""
        if self._first is None:
            raise RuntimeError("recover first")
        return self._first

    def _refuse_audit_of_another_log(self) -> None:
        """WalCorrupted if the audit holds anything, when the log is about to be
        created (again): its first segment begun, the audit's header written.

        The audit's first entry comes only after the first segment's
        snapshot is durable, so an audit with an entry, or a write begun,
        beside no begun segment describes a log that is gone. Checked here,
        before the log is created, and not by _replay's "audit leads the
        log" (as first written): that came after segment 0 was created,
        and an audit whose entries happened to fall below the new
        segment's end would pass it, so a refused start changed the medium
        and a wrong audit could be accepted.
        """
        if self._audit is not None and not self._audit.empty:
            raise WalCorrupted("an audit log with entries but no segments")

    def _open_audit(self) -> None:
        self._audit = AuditLog(self._medium.open(AUDIT))
        self._audit.recover(self._log_id)

    def _open_catalog(
        self, generations: Sequence[int], *, has_segments: bool, audited: bool
    ) -> dict[int, SeriesDefined | CatalogDrop]:
        """Open the newest complete generation and return its entries, checked;
        {} with no catalog opened for a log that has none yet.

        docs/adr/0030. A generation is complete once its CATALOG_END is
        durable, as a segment's head is once its SNAPSHOT_END is. A newer
        one without it is a crash while it was written, and an older one a
        crash before the old file's delete: both are left for _replay to
        delete once every check has passed.
        """
        partial: list[tuple[int, list[tuple[int, int, bytes]]]] = []
        for lsn in reversed(generations):
            file = self._medium.open(catalog_name(lsn))
            # Not cut: the chosen one is cut at the end of _replay, the
            # others are deleted there.
            records = list(file.recover(cut=False))
            if any(rtype == RecordType.CATALOG_END for _, rtype, _ in records[1:]):
                break
            file.close()
            partial.append((lsn, records))
        else:
            # The first generation is written before the first segment and
            # the audit (docs/adr/0031), so with either, or with a later
            # generation, one was finished: without it the catalog was lost
            # or damaged. Refused here, before the delete below: the audit's
            # checks come later, and a refusal must leave the log as found.
            if has_segments or audited or list(generations) not in ([], [0]):
                raise WalCorrupted("no complete catalog generation")
            # A crash creating the log, before its first generation's end:
            # nothing refers to it yet, so the log starts again, with a new id.
            for lsn in generations:
                self._medium.delete(catalog_name(lsn))
            return {}
        header, catalog = _read_generation(lsn, records)
        self._log_id = header.log_id
        # The stale older ones too, read only for their header: those are
        # deleted at the end of _replay as well. Only the header, not to the
        # end: a non-strict recover() read whole syncs the file (a drive
        # flush on macOS), for a file about to be deleted. Options were
        # strict=True (no sync, but it still reads the whole file, and
        # refuses the start over damage in a file of which only the header
        # matters), or stopping after the first record (this). A
        # partial newer one, above, is still read to its end: only its end
        # says it has no CATALOG_END, and that sync happens once, on the
        # start after a crash in a compaction.
        stale = []
        for older in (g for g in generations if g < lsn):
            held = self._medium.open(catalog_name(older))
            records = held.recover(cut=False)
            stale.append((older, list(itertools.islice(records, 1))))
            records.close()
            held.close()
        for other, begun in (*partial, *stale):
            # As for a partial newest segment: one of another log is never
            # deleted as ours. A crash before its header leaves no records.
            if begun and decode_catalog_header(*begun[0][1:]).log_id != self._log_id:
                raise WalCorrupted(f"catalog generation {other} belongs to another log")
        self._catalog, self._generation = file, (lsn, header.next_series_id)
        self._stale = [catalog_name(g) for g in generations if g != lsn]
        return catalog

    def _head(self, start: int, *, strict: bool) -> Snapshot | None:
        """A segment's snapshot, or None if the segment ends before its end."""
        # Not cut: the newest segment is read again by _replay, or deleted.
        reader = SegmentReader(self._files[start].recover(strict=strict, cut=False))
        complete = reader.read_head()
        if reader.header is not None:
            # A partial segment too: one of another log is never deleted as ours.
            self._check_header(reader.header, start)
        if not complete:
            return None
        assert reader.snapshot is not None
        snapshot = snapshot_codec.decode(reader.snapshot)
        if snapshot.lsn != start:
            raise WalCorrupted(f"segment {start} holds a snapshot of LSN {snapshot.lsn}")
        return snapshot

    def _check_header(self, header: SegmentHeader, start: int) -> None:
        if header.log_id != self._log_id:
            raise WalCorrupted(f"segment {start} belongs to another log")
        if header.start != start:
            raise WalCorrupted(f"segment {start} says it starts at {header.start}")

    def _replay(
        self, catalog: dict[int, SeriesDefined | CatalogDrop]
    ) -> Iterator[Recorded[DomainEvent]]:
        starts = list(self._files)
        lineage = _Lineage(*self._generation)
        assert self._first is not None
        leaders = _Leaders(self._first, lineage)
        # Leading segments may be gone (retention deleted them); their series
        # are known from the catalog alone. Every entry there is held to the
        # same rules as the segments' events (lineage), in one LSN order, but
        # only definitions of series still alive are yielded (_below).
        below = sorted(lsn for lsn in catalog if lsn < starts[0])
        for lsn in below:
            match catalog[lsn]:
                case CatalogDrop(series_ids):
                    lineage.drop(lsn, series_ids)
                case definition:
                    lineage.check(Recorded(lsn, definition))
        yield from _below((lsn, catalog[lsn]) for lsn in below)

        seen: set[int] = set()
        missing: list[tuple[int, SeriesDefined | SeriesDropped]] = []
        previous: bytes | None = None
        for number, (start, file) in enumerate(self._files.items()):
            closed = number + 1 < len(starts)
            # Closed segments strictly: nobody writes to one after the roll,
            # so only the active segment can have been torn by a crash.
            # Invalid bytes in a closed one (a write to the wrong file, a bad
            # restore, disk damage) are corruption, and the file is left as
            # it is for whoever investigates.
            # The active one's torn tail is cut only after every check below.
            reader = SegmentReader(file.recover(strict=closed, cut=False))
            if not reader.read_head():
                raise WalCorrupted(f"segment {start} has no complete snapshot")
            assert reader.header is not None
            self._check_header(reader.header, start)
            # Like git's parent hashes: a segment glued in from a fork of
            # this log, or replaced, doesn't hash to what its successor
            # recorded. Detects; preventing two writers is a lease's job.
            if previous is not None and reader.header.prev_hash != previous:
                raise WalCorrupted(f"segment {start} does not follow the one before it")
            if number:
                # docs/adr/0034. Every later snapshot's HA section against
                # the replay up to it. Not for damaged bytes: the hash chain
                # and the frame CRCs catch those already. This catches a
                # writer bug: a well-formed snapshot whose leaders disagree
                # with its own log. A store restarting from it would lead
                # differently than the live store did, and once retention
                # deletes the segments before it, it becomes the first
                # snapshot, the seed of the leaders, and nothing is left to
                # contradict it. So it is caught while the log behind it
                # still exists. Options were comparing only the newest (the
                # one a store restarts from, but it misses an older one that
                # retention later makes the seed) or every one (this). The
                # cost: every snapshot is decoded at every start, not only
                # the newest.
                assert reader.snapshot is not None
                leaders.agree(start, snapshot_codec.decode(reader.snapshot))
            for lsn, rtype, payload in reader.rest():
                events = list(decode_record(lsn, rtype, payload))
                for r in events:
                    lineage.check(r)
                    leaders.check(r)
                    if not isinstance(r.event, SeriesDefined | SeriesDropped):
                        continue
                    seen.add(r.lsn)
                    known = catalog.get(r.lsn)
                    if known is None:
                        missing.append((r.lsn, r.event))
                    elif not _agree(known, r.event):
                        raise WalCorrupted(f"catalog and segment disagree at LSN {r.lsn}")
                # After each event's own checks: a change that contradicts
                # the leaders is refused for that first.
                _caused(events)
                self._saw(
                    start,
                    (
                        r.event.sample.timestamp
                        for r in events
                        if isinstance(r.event, SampleAppended)
                    ),
                )
                yield from events
            # A closed segment ends exactly where the next one starts. Less
            # means records are gone (its last ones, or a whole segment in
            # between): acknowledged data lost, so corruption.
            if closed and file.end != starts[number + 1]:
                raise WalCorrupted(f"segment {start} ends at {file.end}, not {starts[number + 1]}")
            previous = reader.hash.digest()
        # The catalog is written after the WAL, so it can't hold a definition
        # or a drop the retained log doesn't. If it does, one of them was damaged.
        for lsn, entry in catalog.items():
            if lsn >= starts[0] and lsn not in seen:
                raise _stray(lsn, entry)
        # The audit is written after the WAL, so it can't name an LSN the
        # log doesn't hold (docs/adr/0031). If it does, the WAL lost
        # acknowledged records, or the audit is another log's history.
        assert self._audit is not None
        if self._audit.last >= reader.end:
            raise WalCorrupted(
                f"audit leads the log: an entry of LSN {self._audit.last}, "
                f"the log ends at {reader.end}"
            )
        self._hash, self._events_start = reader.hash, reader.events_start
        self._audited = starts[-1]
        # Every check of the log passed; its repairs wait for the reader's
        # (finish_recovery), which may still refuse it. The next series ID is
        # the larger of two: the header's counts IDs compacted away, which no
        # entry holds any more; the lineage's counts definitions written
        # since the header, which it doesn't.
        self._unrepaired = (missing, max(lineage.next_id, self._generation[1]))

    def finish_recovery(self) -> None:
        """Make recovery's repairs, once every recovered event was read and the
        reader refused nothing; then the log takes writes.

        The repairs: the torn tails cut (catalog, active segment, audit), a
        newest segment without a whole snapshot and the catalog's other
        generations deleted, the definitions and drops the catalog lacks
        appended. Deferred to here, out of the read, so that a log refused
        by its reader (the store, for a snapshot section that is not its
        check type's, say: what only a replay up to the snapshot can tell)
        is left exactly as found too, as one refused by this log's own
        checks is (docs/adr/0024, docs/adr/0030). Options were making them
        at the end of the read (what this log did: a reader refusing after
        it, or reading the log a second time, found the medium changed),
        or the reader checking all it checks before the read ends (it
        can't: a snapshot section is restored only after the registry was
        replayed up to it), or this.
        """
        if self._unrepaired is None:
            raise RuntimeError("read every recovered event before finishing recovery")
        missing, next_series_id = self._unrepaired
        self._unrepaired = None
        # Now the torn tails go, before anything is appended after them (the
        # catalog repair below, the next batch).
        assert self._catalog is not None and self._audit is not None
        self._catalog.cut_tail()
        self._active.cut_tail()
        self._audit.finish(self._log_id)
        if self._dropped is not None:
            self._medium.delete(segment_name(self._dropped))
            self._dropped = None
        # The catalog's other generations, a partial newer one and a stale
        # older one, go with the torn tails: like them, a repair, so only
        # once nothing can refuse the log any more.
        for name in self._stale:
            self._medium.delete(name)
        self._stale = []
        # Repaired only now, every check passed: options were per record as
        # met (a refusal later in the pass would leave a catalog changed
        # by a log it then refused, perhaps with a foreign segment's
        # definitions) or this. The catalog stays in LSN order either way:
        # what it lacks is always the newest definitions and drops (WAL
        # first, then catalog), and a crash in the middle of the repair
        # leaves a catalog the next recovery continues from.
        self._repair(missing)
        self._next_series_id = next_series_id
        self._recovered = True

    def read(self, start: int = 0) -> Generator[Recorded[DomainEvent]]:
        """Events from `start`: the catalog's for deleted segments, then the segments'."""
        first = next(iter(self._files))
        if start < first:
            assert self._catalog is not None
            entries = [
                (lsn, e) for lsn, e in _generation_entries(self._catalog.read()) if lsn < first
            ]
            yield from (r for r in _below(entries) if r.lsn >= start)
        # By the next segment's start, not by segments(): the active one's end
        # is unknown while its torn tail waits for finish_recovery, and the
        # store replays through here before that.
        starts = list(self._files)
        files = list(self._files.values())
        for begin, after, file in zip(starts, [*starts[1:], None], files, strict=True):
            if after is None or after > start:
                yield from _decode_all(file.read(max(start, begin)))

    def close(self) -> None:
        for file in self._files.values():
            file.close()
        if self._catalog is not None:
            self._catalog.close()
        if self._audit is not None:
            self._audit.close()

    def _append_catalog(self, entries: Sequence[tuple[int, bytes]]) -> None:
        """Append one WAL record's definitions (LSN, encoded) to the current generation."""
        assert self._catalog is not None
        # Each record synced before the next, as with every multi-record write.
        for payload in _definition_payloads(entries):
            self._catalog.append(RecordType.DEFINITIONS, payload)
        self._cataloged.update(lsn for lsn, _ in entries)

    def _append_drop(self, lsn: int, series_ids: Sequence[SeriesId]) -> None:
        assert self._catalog is not None
        self._catalog.append(RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, series_ids))
        self._cataloged.add(lsn)
        self._drops[lsn] = tuple(series_ids)

    def _repair(self, missing: Sequence[tuple[int, SeriesDefined | SeriesDropped]]) -> None:
        """Append what the catalog lacks, in LSN order: runs of definitions as
        DEFINITIONS records, each drop as its own CATALOG_DROPS record."""
        assert self._catalog is not None
        entries = [
            (lsn, CatalogDrop(e.series_ids) if isinstance(e, SeriesDropped) else e)
            for lsn, e in missing
        ]
        for rtype, payload in _catalog_records(entries):
            self._catalog.append(rtype, payload)
        self._cataloged.update(lsn for lsn, _ in entries)
        self._drops.update((lsn, e.series_ids) for lsn, e in entries if isinstance(e, CatalogDrop))


class _Lineage:
    """Which series exist at each point of the log, to refuse one that contradicts itself.

    docs/adr/0030. Fed every event recovery yields, in LSN order, the
    catalog's below the first segment included. A log we wrote never fails
    these; one that does was damaged or mixed with another, and the store
    must not start on it:
      - a series ID below one already handed out (IDs are never reused),
        or, after the catalog generation's start, below the next ID its
        header gives (the IDs compacted away count too);
      - a definition repeating the labels of a series not dropped before it;
      - a sample of a series dropped before it, or never defined;
      - a drop of a series never defined, or of one dropped already.

    Why here and not in the registry, which raises for most of these too:
    the registry's errors reach the caller as what they are (UnknownSeries,
    DuplicateSeries), right for code that passes a bad event, while this
    knows the events came from a medium and reports WalCorrupted, before
    the store has acted on any of them. Options were translating the
    registry's errors in the store (the application would have to know the
    infrastructure's error) or in the composition root (it would also catch
    a bug elsewhere and call it corruption). The cost: a set lookup per
    replayed event, and an ID and labels per live series while recovery
    runs, freed after it.
    """

    def __init__(self, generation: int = 0, floor: int = 0) -> None:
        self._alive: dict[SeriesId, Labels] = {}
        self._by_labels: dict[Labels, SeriesId] = {}
        self._dropped: set[SeriesId] = set()
        self._next_id = 0
        # The current catalog generation's LSN and the next ID its header
        # gives: every series defined at or after that LSN has an ID at
        # least that (docs/adr/0030).
        self._generation, self._floor = generation, floor

    def check(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels):
                if series_id < self._next_id:
                    raise WalCorrupted(
                        f"series {series_id} defined again at LSN {entry.lsn}: "
                        "its ID was handed out before"
                    )
                if entry.lsn >= self._generation and series_id < self._floor:
                    raise WalCorrupted(
                        f"series {series_id} defined at LSN {entry.lsn}, after catalog "
                        f"generation {self._generation}: below {self._floor}, the next ID it gives"
                    )
                if (other := self._by_labels.get(labels)) is not None:
                    raise WalCorrupted(
                        f"series {series_id} at LSN {entry.lsn} repeats the labels of "
                        f"series {other}, not dropped"
                    )
                self._alive[series_id] = labels
                self._by_labels[labels] = series_id
                self._next_id = series_id + 1
            case SampleAppended(series_id, _):
                if series_id not in self._alive:
                    raise WalCorrupted(
                        f"sample of series {series_id}, dropped or never defined, "
                        f"at LSN {entry.lsn}"
                    )
            case SeriesDropped(series_ids):
                self.drop(entry.lsn, series_ids)
            # Deliveries, configs, forced retention and HA facts name no
            # series' life.

    def drop(self, lsn: int, series_ids: Sequence[SeriesId]) -> None:
        """A drop at `lsn`: a record's, or a catalog entry's whose record is gone."""
        for series_id in series_ids:
            if series_id in self._dropped:
                raise WalCorrupted(f"series {series_id} dropped twice, at LSN {lsn}")
            if series_id not in self._alive:
                raise WalCorrupted(f"drop of series {series_id}, never defined, at LSN {lsn}")
        for series_id in series_ids:
            del self._by_labels[self._alive.pop(series_id)]
            self._dropped.add(series_id)

    @property
    def next_id(self) -> int:
        """One above every ID met, dropped or not: what no new series may get below."""
        return self._next_id

    def labels(self, series_id: SeriesId) -> Labels:
        """The labels of a series alive at this point of the log."""
        return self._alive[series_id]


class _Leaders:
    """Each HA cluster's leader at each point of the log, to refuse a log whose
    leader changes contradict it (docs/adr/0034). Seeded from the oldest
    retained snapshot and fed every event recovery yields after it, the
    same `apply` and `observe` the store makes, so it holds what the store
    will. A log we wrote never fails these:
      - a change whose `previous` is not the cluster's leader at that point
        (None while it has one, or a replica that isn't it);
      - a change to the leader the cluster has already;
      - a later snapshot whose HA config or leaders are not the replay's.

    Why here, as _Lineage is for series, and not in HaLeaders.apply: this
    knows the events came from a medium and reports WalCorrupted before the
    store acted on any of them, and the domain keeps `apply` a plain
    function of what it is told. The cost: the leaders are replayed twice
    per start, here and in the store, a dict lookup per sample.
    """

    def __init__(self, first: Snapshot, lineage: _Lineage) -> None:
        self._leaders = HaLeaders(first.ha_config)
        self._leaders.restore(first.ha_leaders, first.ha_config)
        self._lineage = lineage

    def check(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case HaLeaderChanged(cluster, previous, leader) as change:
                held = self._leaders.table().get(cluster)
                current = held[0] if held is not None else None
                if leader == current:
                    raise WalCorrupted(
                        f"leader change of {cluster!r} at LSN {entry.lsn} to {leader!r}, "
                        "which leads it already"
                    )
                if previous != current:
                    raise WalCorrupted(
                        f"leader change of {cluster!r} at LSN {entry.lsn} replaces "
                        f"{previous!r}, but the leader is {current!r}"
                    )
                self._leaders.apply(change)
            case HaConfigApplied() as applied:
                self._leaders.apply(applied)
            case SampleAppended(series_id, sample):
                # Checked by _Lineage first: the series is alive.
                self._leaders.observe(self._lineage.labels(series_id), sample.timestamp)

    def agree(self, start: int, snapshot: Snapshot) -> None:
        """WalCorrupted if segment `start`'s snapshot disagrees with the replay to it."""
        if snapshot.ha_config != self._leaders.config:
            raise WalCorrupted(
                f"the HA config in segment {start}'s snapshot disagrees with the log "
                "replayed up to it"
            )
        if snapshot.ha_leaders != self._leaders.table():
            raise WalCorrupted(
                f"the HA leaders in segment {start}'s snapshot disagree with the log "
                "replayed up to it"
            )


def _caused(events: Sequence[Recorded[DomainEvent]]) -> None:
    """WalCorrupted for an HA leader change its record doesn't follow with its
    sample: the next event, or the one after a SeriesDefined (docs/adr/0034).

    The store writes a change just before the events of the sample that
    caused it, in that sample's record, and the audit entry of the change
    carries that sample (docs/adr/0031). Recovery's catch-up takes it from
    there, so a change without it is damage. Options were the store
    refusing it at the end of replay (but the application doesn't know
    WalCorrupted, and it doesn't see records: a change at the end of one
    record would take the first sample of the next as its cause) or the
    log, which sees each record whole (this), before the store acts on any
    of it, as _Leaders does. For every change, not only those the audit
    lacks: a log we wrote never fails it, and damage is damage wherever.
    """
    for i, r in enumerate(events):
        if not isinstance(r.event, HaLeaderChanged):
            continue
        after = [type(e.event) for e in events[i + 1 : i + 3]]
        if after[:1] != [SampleAppended] and after != [SeriesDefined, SampleAppended]:
            raise WalCorrupted(f"an HA leader change at LSN {r.lsn} without its sample")


def _stray(lsn: int, entry: SeriesDefined | CatalogDrop) -> WalCorrupted:
    """A catalog entry no retained segment holds, though it should."""
    kind = "a drop" if isinstance(entry, CatalogDrop) else "definitions"
    return WalCorrupted(f"catalog holds {kind} the log doesn't (LSN {lsn})")


def _read_generation(
    lsn: int, records: Sequence[tuple[int, int, bytes]]
) -> tuple[CatalogHeader, dict[int, SeriesDefined | CatalogDrop]]:
    """A complete generation's header and entries, checked (docs/adr/0030).

    Its end must count and hash the base records exactly, and its header's
    next ID must be above every ID the base holds. Only the base: entries
    appended later are of series defined after the header was written, so
    above its next ID by construction (which _Lineage checks against the log).
    """
    header = decode_catalog_header(*records[0][1:])
    end = next(i for i, r in enumerate(records) if i and r[1] == RecordType.CATALOG_END)
    base = records[1:end]
    count, digest = decode_catalog_end(*records[end][1:])
    if count != len(base):
        raise WalCorrupted(
            f"catalog generation {lsn}: its end counts {count} records, not {len(base)}"
        )
    hasher = hashlib.sha256()
    for record in base:
        _hash_record(hasher, *record)
    if hasher.digest() != digest:
        raise WalCorrupted(f"catalog generation {lsn} does not hash to its end")
    catalog: dict[int, SeriesDefined | CatalogDrop] = {}
    highest = -1
    for index, (_, rtype, payload) in enumerate(records):
        if index in (0, end):
            continue
        for entry_lsn, entry in _catalog_entries(rtype, payload):
            if entry_lsn in catalog:
                raise WalCorrupted(f"catalog defines LSN {entry_lsn} twice")
            catalog[entry_lsn] = entry
            if index < end and isinstance(entry, SeriesDefined):
                highest = max(highest, entry.series_id)
    if header.next_series_id <= highest:
        raise WalCorrupted(
            f"catalog generation {lsn} gives next series ID {header.next_series_id}, "
            f"yet holds series {highest}"
        )
    return header, catalog


def _generation_entries(
    records: Iterable[tuple[int, int, bytes]],
) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
    """A generation's entries, base and appended, in LSN order; its header and end skipped."""
    _, *rest = records
    return sorted(
        (
            (lsn, entry)
            for _, rtype, payload in rest
            if rtype != RecordType.CATALOG_END
            for lsn, entry in _catalog_entries(rtype, payload)
        ),
        key=lambda e: e[0],
    )


def _catalog_records(
    entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
) -> Iterator[tuple[int, bytes]]:
    """(type, payload) of the catalog records for entries in LSN order: runs of
    definitions as DEFINITIONS records, each drop as its own CATALOG_DROPS."""
    run: list[tuple[int, bytes]] = []
    for lsn, entry in entries:
        if isinstance(entry, SeriesDefined):
            run.append((lsn, encode_definition(entry.series_id, entry.labels)))
            continue
        yield from ((RecordType.DEFINITIONS, p) for p in _definition_payloads(run))
        run = []
        yield RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, entry.series_ids)
    yield from ((RecordType.DEFINITIONS, p) for p in _definition_payloads(run))


def _definition_payloads(entries: Iterable[tuple[int, bytes]]) -> Iterator[bytes]:
    """DEFINITIONS payloads for (LSN, encoded definition) entries: as few as fit.

    One record for one WAL record's definitions, as a rule; more only when
    they don't fit, since a catalog entry is 7 bytes longer than the WAL's
    (an LSN in place of an entry type). None for no entries.
    """
    chunk: list[bytes] = []
    size = 0
    for lsn, definition in entries:
        entry = _LSN.pack(lsn) + definition
        # `chunk` non-empty: never an empty record, which the decoder
        # refuses (encode guarantees any single entry fits).
        if chunk and size + len(entry) > MAX_PAYLOAD_SIZE:
            yield b"".join(chunk)
            chunk, size = [], 0
        chunk.append(entry)
        size += len(entry)
    if chunk:
        yield b"".join(chunk)


def _agree(catalog: SeriesDefined | CatalogDrop, logged: SeriesDefined | SeriesDropped) -> bool:
    """Whether a catalog entry says what the record at its LSN does.

    A drop by its series alone: the catalog keeps nothing else of it.
    """
    if isinstance(logged, SeriesDropped):
        return isinstance(catalog, CatalogDrop) and catalog.series_ids == logged.series_ids
    return catalog == logged


def _below(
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
    (_Lineage), until the catalog is rewritten without them; and the IDs
    still count (TenantLog.next_series_id), so none is handed out again.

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


def _definitions(
    batch: Sequence[Encoded], indexes: range, record_lsn: int
) -> Iterator[tuple[int, bytes]]:
    """(LSN, encoded definition) of each definition in one record of a batch.

    Sliced from the bytes just written rather than encoded again: what the
    catalog gets is then exactly what the WAL holds.
    """
    for index, lsns in event_lsns(batch, indexes, record_lsn):
        data, offsets = batch[index].data, batch[index].offsets
        ends = [*offsets[1:], len(data)]
        for start, end, lsn in zip(offsets, ends, lsns, strict=True):
            if data[start] == EntryType.DEFINITION:
                yield lsn, data[start + 1 : end]


def _decode_all(records: Iterable[tuple[int, int, bytes]]) -> Iterator[Recorded[DomainEvent]]:
    """The events of a segment's records; its header and snapshot are no events."""
    for lsn, rtype, payload in records:
        if rtype not in FRAMING:
            yield from decode_record(lsn, rtype, payload)


def _catalog_entries(rtype: int, payload: bytes) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
    """The (LSN, event) entries of one catalog record, definitions or a drop."""
    if rtype == RecordType.CATALOG_DROPS:
        lsn, series_ids = decode_catalog_drops(rtype, payload)
        return [(lsn, CatalogDrop(series_ids))]
    return list(decode_catalog(rtype, payload))


def encode_catalog_drops(lsn: int, series_ids: Sequence[SeriesId]) -> bytes:
    """A CATALOG_DROPS payload: the drop at `lsn` named these series."""
    return _DROPS.pack(lsn, len(series_ids)) + b"".join(_SERIES_ID.pack(i) for i in series_ids)


def decode_catalog_drops(rtype: int, payload: bytes) -> tuple[int, tuple[SeriesId, ...]]:
    """(DROP_LSN, series IDs) of a catalog drop entry; WalCorrupted for anything
    `encode_catalog_drops` doesn't write from a SeriesDropped."""
    if rtype != RecordType.CATALOG_DROPS:
        raise WalCorrupted(f"unknown catalog record type {rtype}")
    if len(payload) < _DROPS.size:
        raise WalCorrupted("truncated catalog drop")
    lsn, count = _DROPS.unpack_from(payload)
    # Checked against the bytes there before anything is built, so a corrupt
    # count of 4 billion allocates nothing.
    if len(payload) - _DROPS.size != count * _SERIES_ID.size:
        raise WalCorrupted("catalog drop of the wrong length for its count")
    series_ids = tuple(
        SeriesId(_SERIES_ID.unpack_from(payload, _DROPS.size + i * _SERIES_ID.size)[0])
        for i in range(count)
    )
    # What a SeriesDropped holds: at least one, ascending, unique.
    if not series_ids or list(series_ids) != sorted(set(series_ids)):
        raise WalCorrupted("catalog drop of no series, or not ascending and unique")
    return lsn, series_ids


def encode_catalog(entries: Iterable[tuple[int, SeriesDefined]]) -> bytes:
    """A DEFINITIONS payload: (WAL LSN, definition) per entry."""
    return b"".join(_LSN.pack(lsn) + encode_definition(d.series_id, d.labels) for lsn, d in entries)


def decode_catalog(rtype: int, payload: bytes) -> list[tuple[int, SeriesDefined]]:
    """The (WAL LSN, definition) entries of one catalog record."""
    if rtype != RecordType.DEFINITIONS:
        raise WalCorrupted(f"unknown catalog record type {rtype}")
    if not payload:
        raise WalCorrupted("empty catalog record")
    pos, out = 0, []
    while pos < len(payload):
        if pos + _LSN.size > len(payload):
            raise WalCorrupted("truncated catalog entry")
        (lsn,) = _LSN.unpack_from(payload, pos)
        definition, pos = decode_definition(payload, pos + _LSN.size)
        out.append((lsn, definition))
    return out
