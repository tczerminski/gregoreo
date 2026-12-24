"""The only class that writes a shard's log, in the only process that may
(docs/adr/0032, docs/adr/0075): `LogWriter`.

WAL segments and the series catalog over a medium (docs/adr/0025), each segment
beginning with a header and a snapshot (docs/adr/0027), a closed one kept as a
`.seg` or compacted to a `.col` (segment compaction). Its two parts, each a file
and what it holds: the open `.col` (compaction.py) and the catalog
(catalog_writer.py).
"""

import hashlib
import itertools
import os
from collections.abc import Callable, Collection, Generator, Iterator, Sequence
from dataclasses import replace
from enum import Enum, auto
from typing import ClassVar

from gregoreo.facts.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    Recorded,
    RetentionForced,
    SampleAppended,
    ScrapersConfigApplied,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.catalog import ENTRY_LSN
from gregoreo.facts.infrastructure.event_log import (
    LOG_ID_SIZE,
    Encoded,
    RecordType,
    SegmentHeader,
    encode_definition,
    encode_events,
    encode_segment_header,
    event_lsns,
    hash_record,
    pack_events,
    pack_fact,
)
from gregoreo.facts.infrastructure.log_checks import advance, manifest_refusal
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium, RecordFile, close_all, closed_on_failure
from gregoreo.facts.infrastructure.open_log import LogNotCreated, OpenLog
from gregoreo.facts.infrastructure.segments import (
    NO_HASH,
    RetainedSegments,
    SegmentInfo,
    segment_events,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE
from gregoreo.facts.infrastructure.wire import EntryType
from gregoreo.ingest.infrastructure.catalog_writer import CatalogWriter, write_generation
from gregoreo.ingest.infrastructure.compaction import Compaction


# Which log a file belongs to (LOG_ID_SIZE, event_log): random, made with
# the log's first segment, in every segment header and the catalog header
# (docs/adr/0027). Random rather than the shard's name: a shard re-created
# under the same name, or a copy restored next to the original, shares the
# name but not the history, and mixing their files must be refused.
def _random_log_id() -> bytes:
    return os.urandom(LOG_ID_SIZE)


def _locked_reader(medium: Medium, created: OpenLog | None) -> LogReader:
    return LogReader(medium, created, locked=True)


def empty_snapshot(lsn: int) -> Snapshot:
    """The state of a log with nothing in it yet: what its first segment begins with."""
    return Snapshot(lsn, {}, (), -1, OpenAlertsState((), ()), {}, None)


class LogWriter:
    """The store's EventLog over a medium: WAL segments plus the series catalog.

    Segments: the WAL cut into files named by their first LSN. LSNs stay the
    global byte offset across all of them, so nothing that holds an LSN
    changes meaning. The store calls `roll` between batches; a segment whose
    events reached `segment_size` is closed and a new one started, beginning
    with a header and a snapshot of the store's state (docs/adr/0027).
    Closed segments can be deleted, oldest first.

    Catalog: every series definition and every drop of series, kept once their
    segments are gone (CatalogWriter). The WAL record is written first, then the
    catalog record, both synced. The catalog may lag the WAL (a crash between
    the two), never lead it; recovery appends what it lacks. Once the catalog
    holds a segment's definitions and drops, the segment can go: its series stay
    defined, and its dropped series stay dropped. Once a drop's segment is
    gone too, its series leave the catalog: `compact_catalog` writes the
    next generation without them (docs/adr/0030).

    Its lifecycle, `_State` (docs/adr/0078):

        NEW -recover-> READING -last event read-> READ -finish_recovery-> REPAIRING
        REPAIRING -repairs made-> WRITABLE; -one fails-> READING, to be recovered again
        any but CLOSED -recover-> READING; any -close-> CLOSED, for good

    `first_snapshot` and `replay_starts` answer from READING on, every other read
    from READ on, a write is taken in WRITABLE alone, and CLOSED refuses all but
    `close`: a RuntimeError each time, before the arguments are looked at.
    """

    class _State(Enum):
        """In the order a log goes through them (`_needs`). Options were a flag and
        attributes that are None until then (each method asked another of them, and
        a closed log still deleted segments) or this."""

        NEW = auto()
        READING = auto()
        READ = auto()
        REPAIRING = auto()
        WRITABLE = auto()
        CLOSED = auto()

    # Every transition there is: the states each one is entered from.
    _ENTERED_FROM: ClassVar[dict[_State, set[_State]]] = {
        _State.READING: set(_State) - {_State.CLOSED},
        _State.READ: {_State.READING},
        _State.REPAIRING: {_State.READ},
        _State.WRITABLE: {_State.REPAIRING},
        _State.CLOSED: set(_State),
    }

    def __init__(
        self,
        medium: Medium,
        segment_size: int = 64 << 20,
        new_log_id: Callable[[], bytes] = _random_log_id,
        *,
        new_reader: Callable[[Medium, OpenLog | None], LogReader] = _locked_reader,
        new_compaction: Callable[[Medium, int], Compaction] = Compaction,
    ) -> None:
        """`new_reader` makes what reads and checks the log: a reader for every
        `recover`, as one reads once, and one over the files a creation has just
        made. An injected option (docs/adr/0070): gregoreo runs with the
        default; in the tests an oracle passes a reader that reads every
        retained segment (`full_read`), the reference log one that keeps every
        `.seg` (`keeps_segs`). Options were those modes as arguments here too,
        only to be handed on, or this: how a log is read is its reader's alone.

        The reader must be `locked`, as the default is. One that is not allows
        for a writer beside it, and this log is that writer: a full read then
        accepts a closed segment whose file went meanwhile, for the next start to
        refuse the log, and a `.col` that something else committed ends in a
        KeyError here, not in WALCorrupted. Not refused, only said: no process
        passes a reader, and a writable DiskMedium holds the directory's lock.

        `new_compaction` makes the job that writes a segment's `.col`. An
        injected option too: the reference log that keeps every `.seg` passes
        one that writes its `.col` elsewhere and retires nothing
        (tests/stores.py's KeepingLog), so the rest of a compaction is this
        code's for it as well.
        """
        # Positive, so a segment that reached the limit holds a record and the
        # next one starts elsewhere: with 0 an empty segment would "roll" to
        # a file of the same name.
        if segment_size <= 0:
            raise ValueError("segment_size must be positive")
        self._medium = medium
        self._segment_size = segment_size
        self._state = LogWriter._State.NEW
        # The segments retained: found by the reader, taken over from it, changed
        # by every roll, compaction and deletion. No value before READ, nor have the
        # catalog and the audit: the state alone says whether they are there.
        self._segments: RetainedSegments
        self._catalog: CatalogWriter
        # The holders of this log's open files, from the take-over until they close.
        self._held: tuple[RetainedSegments, CatalogWriter, AuditLog] | tuple[None, None, None] = (
            None,
            None,
            None,
        )
        # The files recovery found stale (other catalog generations, a
        # segment's other form, a segment without a snapshot), to delete once
        # it has passed (LogReader.Found).
        self._stale: tuple[str, ...] = ()
        self._new_log_id = new_log_id
        self._log_id = b""
        # SHA-256 of the active segment's records so far, kept as they are
        # written: the next segment's header needs it at the roll. Options
        # were rereading the segment at the roll (64 MiB of reads per roll,
        # but a hash that is plainly of what the medium holds) or this, a
        # hash update per append over bytes just written anyway. Every write
        # to a segment goes through _write, which keeps it, or _start_segment,
        # which gives the new segment's.
        self._hash = hashlib.sha256()
        # Where the active segment's events begin (after its snapshot).
        self._events_start = 0
        # What finish_recovery repairs: the definitions and drops the catalog lacks.
        self._unrepaired: list[tuple[int, SeriesDefined | SeriesDropped]] = []
        # docs/adr/0031. The audit log, on the same medium, opened by
        # recover. Why here, behind the EventLog port, and not a port of its
        # own: it lives and dies with this log (same medium, same log id,
        # same recovery that must refuse before repairing anything), and
        # the one guard it needs, never deleting a segment the audit hasn't
        # reached, is this log's delete. Options were an audit port next to
        # the log, wired by the composition root (two objects every test and
        # root must pair, and the delete would need the other's position) or
        # this; a log that never deletes (the bench's) can keep none.
        self._audit: AuditLog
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
        # Retained segments a durable SegmentCompacted names: compacted for
        # good, so never compactable again, whichever form holds them (a
        # reference log that keeps the `.seg`, tests/stores.py's KeepingLog,
        # keeps the fact too). Filled by recovery and by `append`.
        self._facts: dict[int, SegmentCompacted] = {}
        # The open compaction, one at a time.
        self._new_compaction = new_compaction
        self._compaction: Compaction | None = None
        # The closed segments retained, oldest first, each as the next roll's
        # snapshot will name it (docs/adr/0042, "The manifest: a snapshot
        # section" and "Every deletion is a fact before its file goes"): the
        # newest snapshot's manifest, advanced by every fact since. A roll
        # adds the segment it closes; a SegmentCompacted turns an entry into
        # its `.col`; a RetentionForced removes the
        # oldest entry, before its file goes (delete_segment refuses a
        # segment still listed). A dict by start, insertion-ordered, so the
        # oldest is the first key and an entry is found by its start.
        # Options were deriving it from the segments when asked (the files say
        # what is there, not what should be, which is what a start checks
        # them against) or keeping it here, the log's own record of what
        # its facts say.
        self._manifest: dict[int, ManifestEntry] = {}
        # Reads nothing: `recover` makes its own.
        self._new_reader = new_reader
        self._reader = new_reader(medium, None)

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
                size = ENTRY_LSN.size + len(encode_definition(event.series_id, event.labels))
                if size > MAX_PAYLOAD_SIZE:
                    raise ValueError("series definition too large for the catalog")
        return encoded

    @property
    def _active(self) -> RecordFile:
        return self._segments.file(self._segments.active)

    def _go(self, to: _State) -> None:
        """The one place the state changes; RuntimeError for a transition there is not."""
        if self._state not in LogWriter._ENTERED_FROM[to]:
            closed = self._state is LogWriter._State.CLOSED
            otherwise = "read every recovered event before finishing recovery"
            raise RuntimeError("the log is closed" if closed else otherwise)
        self._state = to

    def _needs(self, state: _State, otherwise: str) -> None:
        """RuntimeError unless the log is as far as `state`, and not closed."""
        if self._state is LogWriter._State.CLOSED:
            raise RuntimeError("the log is closed")
        if self._state.value < state.value:
            raise RuntimeError(otherwise)

    def _opened(self) -> None:
        """Every read asks here first, whatever it reads: before READ this log holds
        nothing yet, and an empty answer reads as a true one ("no segment to
        compact", when there is one). Options were an assert at each use (a
        check `python -O` drops, and an AssertionError for a caller's
        out-of-order call) or this: one refusal."""
        self._needs(LogWriter._State.READ, "read every recovered event first")

    def _ready(self) -> None:
        """Every write asks here first. Before WRITABLE the active segment's hash or
        its end may be unknown, its torn tail not cut: a write would chain a wrong one."""
        otherwise = "read every recovered event before writing to the log"
        self._needs(LogWriter._State.WRITABLE, otherwise)

    def _write(self, rtype: int, payload: bytes) -> int:
        self._ready()
        lsn = self._active.append(rtype, payload)
        hash_record(self._hash, lsn, rtype, payload)
        return lsn

    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
        """Write a batch to the active segment; yields (index in batch, LSN of each
        event) once its record and the record's catalog entries are durable."""
        self._ready()  # also for a batch of nothing, which gets to no `_write`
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
            self._segments.saw(self._segments.active, (batch[i].newest for i in indexes))
            # (LSN, encoded definition) of each definition in the record,
            # sliced from the bytes just written rather than encoded again:
            # what the catalog gets is then exactly what the WAL holds.
            # Inline, not a closure: this runs once per record written.
            entries = []
            for index, lsns in event_lsns(batch, indexes, lsn):
                data, offsets = batch[index].data, batch[index].offsets
                ends = [*offsets[1:], len(data)]
                for start, end, event_lsn in zip(offsets, ends, lsns, strict=True):
                    if data[start] == EntryType.DEFINITION:
                        entries.append((event_lsn, data[start + 1 : end]))
            if entries:
                self._catalog.add_definitions(entries)
            yield from event_lsns(batch, indexes, lsn)

    def append[
        E: (
            Delivered,
            ConfigApplied,
            RetentionForced,
            SeriesDropped,
            ScrapersConfigApplied,
            CheckQuarantined,
            DeliveryFailing,
            DeliveryRestored,
            SegmentCompacted,
        )
    ](self, event: E) -> list[Recorded[E]]:
        """Write a fact; a drop's record(s) each followed by its catalog entry.

        `pack_fact` splits and encodes everything first, so a fact that
        can't be written is a ValueError before anything is. So is a
        SegmentCompacted that doesn't commit the open, sealed compaction
        exactly (_check_compacted), and a RetentionForced that doesn't name
        exactly the oldest closed segment in the manifest. Once written,
        either changes the manifest (advance): a recovery derives it from
        the same facts the same way.
        """

        def _check_compacted(event: SegmentCompacted) -> None:
            """ValueError unless `event` commits the open compaction: its segment, sealed,
            with the sealed `.col`'s hash and size and the segment's end, a closed
            segment in the manifest not compacted before.

            Checked before it is written: recovery refuses a log whose fact names a
            segment twice, has another end, or names a `.col` that is missing,
            unfinished or of another hash, so writing one would turn a caller's bug
            into a log that never starts again. Options were checking only the
            segment (start, end, not named: what this did, leaving the hash to the
            store, which recovery then trusted to have got it right) or everything
            recovery will check (this).
            """
            # The manifest's rules first, the ones recovery applies to the fact
            # too (manifest_refusal): a closed segment, listed, of that end,
            # not compacted already (a retention fact may have removed it).
            if (refusal := manifest_refusal(self._manifest, event)) is not None:
                raise ValueError(refusal)
            c = self._compaction
            if c is None or c.start != event.start or c.sealed is None:
                raise ValueError(
                    f"SegmentCompacted names segment {event.start}, which has no sealed compaction"
                )
            if event.physical_hash != c.sealed:
                raise ValueError(
                    f"SegmentCompacted of segment {event.start}: not its sealed .col's hash"
                )
            if event.size != c.size:
                raise ValueError(
                    f"SegmentCompacted of segment {event.start}: {event.size} bytes, "
                    f"not its sealed .col's size ({c.size})"
                )

        self._ready()
        match event:
            case SegmentCompacted():
                # Passed: only a parameter carries the narrowed type into a closure.
                _check_compacted(event)
            # Checked before it is written, as a SegmentCompacted is: recovery
            # refuses a log whose RetentionForced doesn't name the oldest entry,
            # so writing one would make a log that never starts again.
            case RetentionForced():
                if (refusal := manifest_refusal(self._manifest, event)) is not None:
                    raise ValueError(refusal)
            case _:
                pass  # no other fact changes the manifest before it is written
        out = []
        for rtype, payload, part in pack_fact(event):
            lsn = self._write(rtype, payload)
            if isinstance(part, SegmentCompacted):
                self._facts[part.start] = part
            if isinstance(part, SegmentCompacted | RetentionForced):
                advance(self._manifest, part)
            if isinstance(part, SeriesDropped):
                # WAL first, then the catalog, record by record, as for
                # definitions (append_encoded) and for the same reason: a
                # crash in between leaves a catalog that lags, which
                # recovery repairs, never one holding a drop the log
                # doesn't. Per record, not once after all of them: a crash
                # between the records of a split drop then leaves each
                # durable record cataloged or repairable, and nothing else.
                self._catalog.add_drop(lsn, part.series_ids)
            out.append(Recorded(lsn, part))
        return out

    def next_series_id(self) -> int:
        """No new series may get an ID below this (docs/adr/0030).

        The larger of the current generation's header and one above every
        ID recovery met.
        """
        self._opened()
        return self._catalog.next_series_id

    def audit(self, entries: Sequence[Audited]) -> None:
        """Append what the store's last write made auditable, synced, then note that
        the audit has reached the log's end (docs/adr/0031).

        WAL first, then the audit: the store calls this after its write is
        durable and before the caller hears of it, with an empty list when
        nothing in the write is auditable. Entries the audit already holds
        are skipped (AuditLog.append), so recovery's catch-up is this call too.
        """
        self._ready()
        self._audit.append(entries)
        self._audited = self._active.end

    def audited_to(self) -> int:
        """The audit's last SOURCE_LSN (-1: none): recovery re-derives from there."""
        self._opened()
        return self._audit.last

    def read_audit(self) -> Iterator[AuditEntry]:
        """Every audit entry, in file order."""
        self._opened()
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

        The new segment's snapshot names every closed segment, the one this
        closes last (its manifest, see `manifest`). The log fills that
        section, not the store: only the log knows its segments, their
        hashes and sizes. Options were the store asking the log for it in
        its `snapshot` callable (two places that build one snapshot, and a
        store that could pass the wrong one) or this. The entry is added to
        the log's manifest only once the new segment's snapshot is durable:
        a roll that fails before (a crash, or a snapshot the codec refuses,
        ValueError before anything is written) leaves the manifest as the
        newest snapshot and its facts say it is.

        A writer whose roll failed must not write on: its records would lie past the
        unfinished segment, and every reader would refuse the log. `ingest` ends then.
        """
        self._ready()
        old = self._segments.active
        start = self._active.end
        if start - self._events_start < self._segment_size:
            return False
        closing = snapshot_codec.seg_manifest_entry(
            old, start, self._hash.digest(), self._segments.newest_timestamp(old)
        )
        head = replace(snapshot(start), manifest=(*self._manifest.values(), closing))
        file, self._hash = self._start_segment(self._log_id, start, closing.chain_hash, head)
        self._segments.add(start, file)
        self._events_start = file.end
        self._manifest[old] = closing
        return True

    def _start_segment(
        self, log_id: bytes, start: int, prev_hash: bytes, snapshot: Snapshot
    ) -> tuple[RecordFile, hashlib._Hash]:
        """A new segment's file, open, and the hash of its records so far: header,
        snapshot and its end, each synced; only then does the segment take
        events. A crash before the end leaves a newest segment without one, which
        recovery deletes (it holds no events)."""
        if snapshot.lsn != start:
            raise ValueError(f"snapshot at {snapshot.lsn} for a segment at {start}")
        payloads = snapshot_codec.encode(snapshot)  # ValueError before anything is written
        file = self._medium.open(segment_name(start), start)
        hasher = hashlib.sha256()
        records = [
            (
                RecordType.SEGMENT_HEADER,
                encode_segment_header(SegmentHeader(log_id, start, prev_hash)),
            ),
            *((RecordType.SNAPSHOT, p) for p in payloads),
            (RecordType.SNAPSHOT_END, b""),
        ]
        with closed_on_failure(file):
            list(file.recover())  # empty; sets its end
            for rtype, payload in records:
                hash_record(hasher, file.append(rtype, payload), rtype, payload)
        return file, hasher

    def segments(self) -> list[SegmentInfo]:
        """Retained segments, oldest first; the last one is active. RuntimeError also
        between the read and finish_recovery if a crash tore the active one's tail:
        it has no end until that is cut."""
        self._opened()
        return self._segments.infos()

    def manifest(self) -> tuple[ManifestEntry, ...]:
        """The closed segments retained now, oldest first, as the next roll writes them
        into its snapshot (docs/adr/0042, "The manifest: a snapshot section").

        Not `segments()`: a segment whose RetentionForced is durable has left
        the manifest though its file may wait for its delete (the store's
        next step, or the next start's _delete_up_to), and the active
        segment is in no manifest until a roll closes it.
        """
        self._opened()
        return tuple(self._manifest.values())

    @property
    def log_id(self) -> bytes:
        """Which log this is (LOG_ID_SIZE bytes, in every header).

        What a `.col` is built with: the builder refuses a segment of
        another log, and recovery a `.col` of one.
        """
        self._opened()
        return self._log_id

    def hot_tail_start(self) -> int:
        """Where the hot tail starts (RetainedSegments.hot_tail_start)."""
        self._opened()
        return self._segments.hot_tail_start()

    def compactable(self) -> int | None:
        """The oldest segment to compact: closed, older than the newest closed one
        (the hot tail stays a `.seg`), not compacted yet; None if there is
        none, or while a compaction is open (one at a time).

        Oldest first, so a backlog (segments written before compaction, or
        a builder slower than the rolls) drains in order, and retention,
        which deletes oldest first, meets compacted segments first.
        """
        self._opened()
        if self._compaction is not None:
            return None
        # A segment longer than a `.col` may hold (compacted.MAX_COL_SPAN)
        # stays a `.seg`: skipped, not refused, so the ones after it still
        # compact. A segment's end is the next one's start.
        starts = self._segments.starts()
        return next(
            (
                s
                for s, end in itertools.pairwise(starts[:-1])
                if not self._segments.is_compacted(s)
                and s not in self._facts
                and end - s <= compacted.MAX_COL_SPAN
            ),
            None,
        )

    def begin_compaction(self, start: int) -> None:
        """Create segment `start`'s `.col`, empty, beside its `.seg` (Compaction);
        ValueError unless `start` is the compactable one."""
        self._ready()
        if start != (compactable := self.compactable()):
            raise ValueError(f"segment {start} is not the compactable one ({compactable})")
        self._compaction = self._new_compaction(self._medium, start)

    def _open_compaction(self) -> Compaction:
        if self._compaction is None:
            raise ValueError("no compaction is open")
        return self._compaction

    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        """Append (type, payload) records, as the builder made them, to the open `.col`
        (Compaction.write)."""
        self._ready()
        self._open_compaction().write(records)

    def seal_compaction(self) -> tuple[bytes, int]:
        """The open `.col`'s physical hash and size in bytes, once it is complete and of
        the segment the manifest lists; CompactionFailed otherwise (Compaction.seal)."""
        self._ready()
        c = self._open_compaction()
        return c.seal(self._manifest.get(c.start))

    def retire_segment(self, start: int) -> None:
        """Delete segment `start`'s `.seg` once its sealed `.col` is committed by a
        durable SegmentCompacted with the `.col`'s hash; reads of the segment go
        through its `.col` (compacted.expand) from then on. ValueError, deleting
        nothing, otherwise.

        The order (docs/adr/0040), which every crash point must survive: the
        `.col` complete and synced, then the fact, then the delete. Checked here,
        not left to the caller: a `.seg` deleted before its fact is durable
        leaves a `.col` that recovery refuses (no fact says it holds).
        """
        self._ready()
        c = self._compaction
        if c is None or c.start != start or c.sealed is None:
            raise ValueError(f"no sealed compaction of segment {start}")
        fact = self._facts.get(start)
        if fact is None or fact.physical_hash != c.sealed:
            raise ValueError(f"no durable SegmentCompacted of segment {start} with its .col's hash")
        # No job any more before the `.seg`'s delete, which may fail: the
        # segment is its `.col`'s by then (Compaction.retire).
        self._compaction = None
        c.retire(self._segments)

    def abort_compaction(self) -> None:
        """Close and delete the open `.col`, if any: a failed or cancelled compaction.
        The `.seg` stays, as it is. ValueError, deleting nothing, once its
        SegmentCompacted is durable: committed, the `.col` holds the segment.

        A fact without its `.col` is a log recovery refuses, so a caller that
        aborts on any failure (a failed retire, say) must not get there.
        Options were letting the abort go ahead (a log that never starts
        again) or ignoring it silently (the caller would believe the `.col`
        gone); a raise says what happened. What remains is to retire.
        """
        self._ready()
        if (c := self._compaction) is None:
            return
        if c.start in self._facts:
            raise ValueError(f"the compaction of segment {c.start} is committed; retire it")
        self._compaction = None
        c.abort()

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
        self._opened()
        return sum(self._medium.size(name) for name in self._medium.names() if name != AUDIT)

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment, whichever form holds it (and a `.col`
        of it being written), once a durable RetentionForced has removed it from
        the manifest; its series live on in the catalog.

        A segment this process read is read once more, here, for the catalog
        check below (one it never read, it deletes unread); the store needs
        nothing of it (the fact's dispatch trimmed its memory,
        SeriesRegistry.apply). A damaged segment raises WALCorrupted before
        anything is deleted: a `.seg` as its read finds it (every record's
        CRC and decoding), a `.col` as `compacted.skim` does (its physical
        hash, its layout and index order, RECORDS and FRAME), no block
        decoded."""
        self._ready()
        if start == self._segments.active:
            raise ValueError("the active segment can't be deleted")
        # Oldest only: deleting one in the middle would leave a gap, and a gap
        # is what recovery reads as lost data.
        if start != self._segments.starts()[0]:
            raise ValueError(f"only the oldest segment can be deleted, not {start}")
        # docs/adr/0042, "Every deletion is a fact before its file goes": every deletion
        # is a durable fact before the file goes, a RetentionForced whose
        # append removed the segment from the manifest. A segment still
        # listed has no such fact, and a crash after its delete would leave a
        # log whose manifest names a file that is gone, which recovery
        # refuses. A raise, not an assert, for the reason below; RuntimeError
        # because the caller, not the files, is wrong.
        if start in self._manifest:
            raise RuntimeError(
                f"segment {start} is still in the manifest: no fact says it was deleted"
            )
        # docs/adr/0031, "never behind across a roll": the segment's facts
        # and decisions must be in the audit before the segment goes, or
        # the audit would lose them with it. Holds by construction (the
        # store audits every write before the next roll); a raise, not an
        # assert, for the same reason as below.
        end = self._segments.starts()[1]
        if self._audited < end:
            raise RuntimeError(
                f"segment {start} ends at {end}, past what the audit has reached ({self._audited})"
            )
        # Holds by construction (WAL, then catalog; recovery reconciles
        # before anything else runs). Checked anyway, with a raise rather
        # than an assert: the delete can't be undone, so the guard must hold
        # under `python -O` too. RuntimeError, not WALCorrupted: if it fails
        # the files are fine and this code is wrong.
        # A drop too: deleting a segment whose drop the catalog lacks would
        # bring its series back from the catalog's definitions (docs/adr/0030).
        #
        # A `.col` is skimmed, not expanded (compacted.skim): its definitions
        # and drops from RECORDS and FRAME, no block decoded. Retention runs on
        # `ingest`'s one thread, and deleting an 8 MiB segment's `.col` took 1.66 s
        # there expanded, 0.12 s skimmed, and 0.31 s as a `.seg`
        # (docs/adr/0040, "Measurements"). Options were expanding it (every
        # block checked, at that stall per deleted segment: a late alert, which
        # compaction must never cause) or this: the physical hash still catches
        # damage anywhere in the file, and a block that is forged past it is
        # deleted here anyway (see compacted.skim for what that leaves).
        #
        # A `.seg` is streamed, and only its events other than samples are
        # kept: a list of every decoded sample would take some 264 bytes
        # each on `ingest`'s one thread (hundreds of MB for a 64 MiB segment),
        # only for the check to look past them.
        #
        # Not for a segment this process never read (`is_unread`: a local start
        # checked it against the manifest by name, form and size only). Its
        # catalog check is the full read's, `verify`'s, as every catalog check
        # of a segment older than the hot tail is (docs/adr/0042, "The local start").
        # Options were reading it here, strictly (a segment damaged inside at
        # its right name, form and size then fails the writer at its TTL
        # deletion, and every later start too, once its fact is durable: a log
        # that can't start over a segment its own fact says is gone, and a
        # start that refuses after its repairs ran) or this. What it gives up:
        # the uncataloged-definitions guard holds only for the segments this
        # process read; the catalog, reconciled from the WAL at every start
        # since the segment was written, holds them by construction.
        events: list[Recorded[DomainEvent]] = []
        if not self._segments.is_unread(start):
            file = self._segments.file(start)
            if self._segments.is_compacted(start):
                events = compacted.skim(file.read()).events
            else:
                events = [
                    r
                    for r in segment_events(file.read(start))
                    if not isinstance(r.event, SampleAppended)
                ]
        uncataloged = [
            r.lsn
            for r in events
            if isinstance(r.event, SeriesDefined | SeriesDropped) and r.lsn not in self._catalog
        ]
        if uncataloged:
            raise RuntimeError(
                f"segment {start} has definitions or drops the catalog lacks: {uncataloged}"
            )
        # Retention wins over compaction (docs/adr/0040, "Retention cancels an
        # open job"). Both forms go, in the order recovery accepts after a
        # crash between the two deletes: the form that doesn't hold the segment
        # first. Without its fact that is the `.col` (a `.col` left alone, no
        # fact, is refused); with the fact durable but the `.seg` not yet
        # retired, the `.seg` (a fact left without its `.col` is refused), so
        # it is retired first.
        c = self._compaction
        if c is not None and c.start == start:
            if start in self._facts:
                self.retire_segment(start)
            else:
                self.abort_compaction()
        name = self._segments.name(start)
        self._facts.pop(start, None)
        self._segments.remove(start)
        self._medium.delete(name)

    def compact_catalog(self, next_series_id: int) -> bool:
        """Write the catalog's next generation without the series whose drop lies
        before the oldest retained segment; False, writing nothing, if there is
        none (CatalogWriter.compact, docs/adr/0030). `next_series_id`: no new
        series gets an ID below it from now on; ValueError, before anything is
        written, unless it is above every ID the catalog holds."""
        self._ready()
        starts, end = self._segments.starts(), self._active.end
        return self._catalog.compact(starts[0], end, next_series_id)

    def recover(self) -> tuple[Snapshot, Iterator[Recorded[DomainEvent]]]:
        """The newest segment's snapshot, and the events the store replays, checked as
        read (LogReader.recover).

        A log that is not there yet, or whose creation a crash cut short, is
        created here, before returning: its first catalog generation with the
        log id, the audit's header, segment 0 beginning with the empty
        snapshot, each only if it is missing or unfinished. Then it is read as
        any other.

        Once the last event was read, this log takes over what the reader
        found, the open files among it: every answer about the retained
        segments, the catalog and the audit is known from then on. The
        repairs wait for finish_recovery, after the store refused nothing
        either, so a refused log is left exactly as it was found.
        """

        def _create() -> OpenLog:
            """The log's first files, made on what a start cut short left of them."""
            begun = self._reader.take_begun()
            # Holds each file from the moment it is there, so all of them are
            # closed whatever fails, until the reader has them.
            log = OpenLog(
                self._medium,
                begun.log_id,
                begun.generation,
                begun.catalog,
                begun.audit,
                stale=list(begun.stale),
            )
            try:
                for name in begun.delete:
                    self._medium.delete(name)
                if log.catalog is None:
                    # A new log: nothing in it can refuse it, so its first
                    # generation is written now, before its first segment.
                    log.log_id = self._new_log_id()
                    log.catalog = write_generation(self._medium, log.log_id, 0, 0, [])
                # Then the audit's header, if a crash came before it was durable.
                if log.audit is None:
                    log.audit = AuditLog(self._medium.open(AUDIT))
                    log.audit.recover(log.log_id)
                log.audit.finish(log.log_id)
                log.snapshot = empty_snapshot(0)
                log.segments = RetainedSegments(log.log_id)
                file, _ = self._start_segment(log.log_id, 0, NO_HASH, log.snapshot)
                log.segments.add(0, file)
            except BaseException:
                log.close()
                raise
            return log

        def _taken_over(events: Iterator[Recorded[DomainEvent]]) -> Iterator[Recorded[DomainEvent]]:
            """The events, then what the reader found is this log's."""
            yield from events
            found = self._reader.take_over()
            self._segments, self._audit = found.segments, found.audit
            self._catalog = CatalogWriter(self._medium, found)
            self._held = (self._segments, self._catalog, self._audit)
            self._log_id = found.log_id
            self._hash, self._events_start = found.hash, found.events_start
            self._manifest, self._facts = found.manifest, found.compactions
            self._audited = found.segments.active
            self._stale = found.stale
            self._unrepaired = found.uncataloged
            self._go(LogWriter._State.READ)

        # From the medium each time: a log recovered before (a second store over
        # it) is read again, by a reader of its own, and the files held close. The
        # state first, so a close that fails leaves no log that takes writes over
        # closed files. An open job's `.col` is a leftover now, which this
        # recovery deletes.
        self._go(LogWriter._State.READING)
        self._close_files()
        self._reader = self._new_reader(self._medium, None)
        try:
            snapshot, events = self._reader.recover()
        except LogNotCreated:
            self._reader = self._new_reader(self._medium, _create())
            snapshot, events = self._reader.recover()
        return snapshot, _taken_over(events)

    def first_snapshot(self) -> Snapshot:
        """Once recover was called: the first replayed segment's snapshot
        (LogReader.first_snapshot)."""
        self._needs(LogWriter._State.READING, "recover first")
        return self._reader.first_snapshot()

    def replay_starts(self) -> list[int]:
        """Once recover was called: the starts of the segments the store's replay
        crosses, oldest first (LogReader.replay_starts)."""
        self._needs(LogWriter._State.READING, "recover first")
        return self._reader.replay_starts()

    def finish_recovery(self) -> None:
        """Make recovery's repairs, once every recovered event was read and the
        store refused nothing; then the log takes writes.

        The repairs: the torn tails cut (catalog, active segment, audit), an
        unfinished segment and the catalog's other generations deleted, the
        definitions and drops the catalog lacks appended. Deferred to here, out of
        the read, so that a log refused by the store (for a snapshot section that
        is not what its check writes, say: what only a replay up to the snapshot can tell)
        is left exactly as found too, as one refused by this log's own
        checks is (docs/adr/0024, docs/adr/0030). Options were making them
        at the end of the read (what this log did: a store refusing after
        it, or reading the log a second time, found the medium changed),
        or the store checking all it checks before the read ends (it
        can't: a snapshot section is restored only after the registry was
        replayed up to it), or this.

        One that fails is not tried again: the repairs made would be made
        twice (a series defined twice). The log is READING, to be recovered.
        """
        self._go(LogWriter._State.REPAIRING)
        try:
            # The torn tails first: the catalog repair below appends after them.
            self._catalog.cut_tail()
            self._active.cut_tail()
            self._audit.finish(self._log_id)
            # An unfinished segment goes first. The catalog's
            # other generations, a partial newer one and a stale older one, go with
            # the torn tails: like them, a repair, so only once nothing can refuse
            # the log any more. So does the form of a segment that doesn't hold it
            # (FilesCheck.settle_forms): a `.seg` whose `.col` was committed, a
            # `.col` that never was.
            for name in self._stale:
                self._medium.delete(name)
            # Repaired only now, every check passed: options were per record as
            # met (a refusal later in the pass would leave a catalog changed
            # by a log it then refused, perhaps with a foreign segment's
            # definitions) or this. The catalog stays in LSN order either way:
            # what it lacks is always the newest definitions and drops (WAL
            # first, then catalog), and a crash in the middle of the repair
            # leaves a catalog the next recovery continues from.
            self._catalog.repair(self._unrepaired)
        except BaseException:
            self._go(LogWriter._State.READING)
            raise
        self._go(LogWriter._State.WRITABLE)

    def replay(self, start: int) -> Generator[Recorded[DomainEvent]]:
        """What a store replays when it starts at segment `start`
        (RetainedSegments.replay)."""
        self._opened()
        yield from self._segments.replay(start, self._catalog.read())

    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """The retained samples of `series_ids` in [start_ts, end_ts)
        (RetainedSegments.read_series)."""
        self._opened()
        return self._segments.read_series(series_ids, start_ts, end_ts)

    def close(self) -> None:
        """Close every file held, also when closing one fails (close_all): the log is
        CLOSED then too. A second close is nothing."""
        self._go(LogWriter._State.CLOSED)
        self._close_files()

    def _close_files(self) -> None:
        """The open job's `.col` right after the segments. What this log holds is let go
        first, so never closed again; a file still the reader's may be, harmlessly."""
        (segments, catalog, audit), job = self._held, self._compaction
        self._held, self._compaction = (None, None, None), None
        close_all((segments, job, catalog, audit, self._reader))
