"""A tenant's log: WAL segments and the series catalog over a medium (docs/adr/0025),
each segment beginning with a header and a snapshot (docs/adr/0027)."""

import hashlib
import os
import struct
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass

from gregoreo.domain import (
    ConfigApplied,
    Delivered,
    DomainEvent,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.open_alerts import OpenAlertsState
from gregoreo.domain.snapshot import Snapshot
from gregoreo.infrastructure import snapshot_codec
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

CATALOG = "series.catalog"
_SEGMENT_PREFIX, _SEGMENT_SUFFIX = "wal/", ".seg"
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
# record itself is the audit trail while it lasts. One entry per record,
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
# Records that frame a segment; anywhere else, they are corruption.
FRAMING = frozenset({RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END})


def _random_log_id() -> bytes:
    return os.urandom(LOG_ID_SIZE)


def segment_name(start: int) -> str:
    # Zero-padded, so names sort like the LSNs they hold; 20 digits fit any u64.
    return f"{_SEGMENT_PREFIX}{start:020d}{_SEGMENT_SUFFIX}"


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


def decode_catalog_header(rtype: int, payload: bytes) -> bytes:
    """The log id the catalog's first record holds."""
    if rtype != RecordType.CATALOG_HEADER:
        raise WalCorrupted("catalog does not begin with a header")
    if len(payload) != LOG_ID_SIZE:
        raise WalCorrupted("bad catalog header")
    return payload


def _hash_record(hasher: "hashlib._Hash", lsn: int, rtype: int, payload: bytes) -> None:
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

    def _next(self) -> tuple[int, int, bytes] | None:
        record = next(self._records, None)
        if record is not None:
            _hash_record(self.hash, *record)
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
    defined, and its dropped series stay dropped.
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
        # Set when recover's events have all been read: only then are the
        # active segment's hash and events start known, so writing or rolling
        # before is a caller's bug, refused rather than chaining a wrong hash.
        self._recovered = False
        # One above every series ID recovery met, dropped or not: the
        # catalog's definitions of series whose drop aged out are met but
        # not replayed, so the registry can't count them itself.
        self._next_series_id = 0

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

    def append[E: (Delivered, ConfigApplied, RetentionForced, SeriesDropped)](
        self, event: E
    ) -> list[Recorded[E]]:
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
        """No new series may get an ID below this (docs/adr/0030); once recovered."""
        self._ready()
        return self._next_series_id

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
        # The catalog too, though retention never shrinks it: a limit that
        # left it out would not be what the disk holds. The cost: with enough
        # series churn the catalog and the active segment alone exceed the
        # limit, and every roll deletes every closed segment (docs/adr/0029).
        return sum(self._medium.size(name) for name in self._medium.names())

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment; its series live on in the catalog."""
        if start == next(reversed(self._files)):
            raise ValueError("the active segment can't be deleted")
        # Oldest only: deleting one in the middle would leave a gap, and a gap
        # is what recovery reads as lost data.
        if start != next(iter(self._files)):
            raise ValueError(f"only the oldest segment can be deleted, not {start}")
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

    def recover(self) -> tuple[Snapshot, Iterator[Recorded[DomainEvent]]]:
        """The newest segment's snapshot, and every retained event.

        Done here, before returning: the catalog is read (and created with
        the log id for a new log); a newest segment without a whole snapshot
        (a crash during a roll; it holds no events) is deleted, after making
        sure the segment before it has one; a log without segments gets its
        first, beginning with the empty snapshot.

        Then, lazily: the catalog's definitions and drops whose segment is
        gone (LSN below the first retained segment), in LSN order, then
        every segment's events, oldest first, all held to the rules of a
        series' life (_Lineage). While the segments are read each is
        checked: its header names this log and its start, its records
        follow the frame, a closed one ends where the next begins, and its
        hash is the next one's PREV_HASH (the oldest retained segment's own
        PREV_HASH can't be checked: its predecessor is gone). Definitions
        and drops the catalog lacks are appended to it, and the torn tails of the
        catalog and the active segment cut, once every segment has passed,
        so a refused log is left exactly as it was found.
        """
        names = self._medium.names()
        starts = sorted(
            int(name[len(_SEGMENT_PREFIX) : -len(_SEGMENT_SUFFIX)])
            for name in names
            if name.startswith(_SEGMENT_PREFIX) and name.endswith(_SEGMENT_SUFFIX)
        )
        # Before opening it, which would create it: a refused log is left as found.
        if starts and CATALOG not in names:
            raise WalCorrupted("segments without a catalog")
        self._catalog = self._medium.open(CATALOG)
        # Its torn tail, if any, is cut once every segment has passed (end
        # of _replay), like the active segment's: a refused log is left as
        # found, and the catalog is read before any segment is checked.
        records = list(self._catalog.recover(cut=False))
        catalog: dict[int, SeriesDefined | CatalogDrop] = {}
        if records:
            self._log_id = decode_catalog_header(records[0][1], records[0][2])
            for _, rtype, payload in records[1:]:
                for lsn, entry in _catalog_entries(rtype, payload):
                    if lsn in catalog:
                        raise WalCorrupted(f"catalog defines LSN {lsn} twice")
                    catalog[lsn] = entry
        elif starts:
            # The catalog header is written before the first segment, so
            # segments without it mean a lost or foreign catalog.
            raise WalCorrupted("segments without a catalog header")
        self._cataloged = set(catalog)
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
            dropped = starts.pop()
            self._files.pop(dropped).close()
            del self._newest[dropped]
            if starts:
                # Deleted once every older segment has passed its checks
                # (end of _replay): a refused log is left as found, this file
                # too. Only events would make it matter, and it has none.
                self._dropped = dropped
            else:
                # The log's first segment, about to be created again under
                # the same name; nothing older to check first.
                self._medium.delete(segment_name(dropped))
        if snapshot is None:
            if catalog:
                raise WalCorrupted("catalog holds definitions the log doesn't")
            if not records:
                self._log_id = self._new_log_id()
                # A new log: nothing in it can refuse it, so the tail (a
                # crash during the header's write) goes now, before the header.
                self._catalog.cut_tail()
                self._catalog.append(RecordType.CATALOG_HEADER, self._log_id)
            snapshot = empty_snapshot(0)
            self._start_segment(0, _NO_HASH, snapshot)
        return snapshot, self._replay(catalog)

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
        lineage = _Lineage()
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
            for lsn, rtype, payload in reader.rest():
                events = list(decode_record(lsn, rtype, payload))
                for r in events:
                    lineage.check(r)
                    if not isinstance(r.event, SeriesDefined | SeriesDropped):
                        continue
                    seen.add(r.lsn)
                    known = catalog.get(r.lsn)
                    if known is None:
                        missing.append((r.lsn, r.event))
                    elif not _agree(known, r.event):
                        raise WalCorrupted(f"catalog and segment disagree at LSN {r.lsn}")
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
                kind = "a drop" if isinstance(entry, CatalogDrop) else "definitions"
                raise WalCorrupted(f"catalog holds {kind} the log doesn't (LSN {lsn})")
        self._hash, self._events_start = reader.hash, reader.events_start
        # Every check passed: now the torn tails go, before anything is
        # appended after them (the catalog repair below, the next batch).
        assert self._catalog is not None
        self._catalog.cut_tail()
        file.cut_tail()
        if self._dropped is not None:
            self._medium.delete(segment_name(self._dropped))
            self._dropped = None
        # Repaired only now, every check passed: options were per record as
        # met (a refusal later in the pass would leave a catalog changed
        # by a log it then refused, perhaps with a foreign segment's
        # definitions) or this. The catalog stays in LSN order either way:
        # what it lacks is always the newest definitions and drops (WAL
        # first, then catalog), and a crash in the middle of the repair
        # leaves a catalog the next recovery continues from.
        self._repair(missing)
        self._next_series_id = lineage.next_id
        self._recovered = True

    def read(self, start: int = 0) -> Iterator[Recorded[DomainEvent]]:
        """Events from `start`: the catalog's for deleted segments, then the segments'."""
        first = next(iter(self._files))
        if start < first:
            assert self._catalog is not None
            _, *records = self._catalog.read()  # the header first, then entries
            entries = sorted(
                (
                    (lsn, e)
                    for _, rtype, payload in records
                    for lsn, e in _catalog_entries(rtype, payload)
                    if lsn < first
                ),
                key=lambda e: e[0],
            )
            yield from (r for r in _below(entries) if r.lsn >= start)
        for info, file in zip(self.segments(), list(self._files.values()), strict=True):
            if info.end > start:
                yield from _decode_all(file.read(max(start, info.start)))

    def close(self) -> None:
        for file in self._files.values():
            file.close()
        if self._catalog is not None:
            self._catalog.close()

    def _append_catalog(self, entries: Iterable[tuple[int, bytes]]) -> None:
        # One record for one WAL record's definitions, as a rule; more only
        # when they don't fit, since a catalog entry is 7 bytes longer than
        # the WAL's (an LSN in place of an entry type). Each record is synced
        # before the next, as with every multi-record write.
        assert self._catalog is not None
        chunk: list[bytes] = []
        size = 0
        for lsn, definition in entries:
            entry = _LSN.pack(lsn) + definition
            # `chunk` non-empty: never an empty record, which the decoder
            # refuses (encode guarantees any single entry fits).
            if chunk and size + len(entry) > MAX_PAYLOAD_SIZE:
                self._catalog.append(RecordType.DEFINITIONS, b"".join(chunk))
                chunk, size = [], 0
            chunk.append(entry)
            size += len(entry)
            self._cataloged.add(lsn)
        self._catalog.append(RecordType.DEFINITIONS, b"".join(chunk))

    def _append_drop(self, lsn: int, series_ids: Sequence[SeriesId]) -> None:
        assert self._catalog is not None
        self._catalog.append(RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, series_ids))
        self._cataloged.add(lsn)

    def _repair(self, missing: Sequence[tuple[int, SeriesDefined | SeriesDropped]]) -> None:
        """Append what the catalog lacks, in LSN order: runs of definitions as
        DEFINITIONS records, each drop as its own CATALOG_DROPS record."""
        definitions: list[tuple[int, bytes]] = []
        for lsn, event in missing:
            if isinstance(event, SeriesDefined):
                definitions.append((lsn, encode_definition(event.series_id, event.labels)))
                continue
            if definitions:
                self._append_catalog(definitions)
                definitions = []
            self._append_drop(lsn, event.series_ids)
        if definitions:
            self._append_catalog(definitions)


class _Lineage:
    """Which series exist at each point of the log, to refuse one that contradicts itself.

    docs/adr/0030. Fed every event recovery yields, in LSN order, the
    catalog's below the first segment included. A log we wrote never fails
    these; one that does was damaged or mixed with another, and the store
    must not start on it:
      - a series ID below one already handed out (IDs are never reused);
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

    def __init__(self) -> None:
        self._alive: dict[SeriesId, Labels] = {}
        self._by_labels: dict[Labels, SeriesId] = {}
        self._dropped: set[SeriesId] = set()
        self._next_id = 0

    def check(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels):
                if series_id < self._next_id:
                    raise WalCorrupted(
                        f"series {series_id} defined again at LSN {entry.lsn}: "
                        "its ID was handed out before"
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
            # Deliveries, configs and forced retention name no series' life.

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
    RetentionForced does (docs/adr/0029); an audit trail past the TTL is an
    archive plugin's job (docs/adr/0019). The catalog keeps the definition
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
