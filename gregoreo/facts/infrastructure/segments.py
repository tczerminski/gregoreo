"""A segment's file and its records, read in the order a segment must have them.

The names its two forms go by (`.seg`, and `.col` once compacted), the frame
around its events, `SegmentReader`, which reads one segment's records, and
`RetainedSegments`, the ones a log retains and the reads over them. No file is
opened here: which segments there are is the log's business (open_log.py finds
them, the writer in `ingest` changes them).
"""

import contextlib
import hashlib
import itertools
import re
from collections.abc import Collection, Generator, Iterable, Iterator
from dataclasses import dataclass

from gregoreo.facts.domain import DomainEvent, Recorded, SampleAppended
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.catalog import defined_below, generation_entries
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    SegmentHeader,
    decode_record,
    decode_segment_header,
    hash_record,
)
from gregoreo.facts.infrastructure.medium import RecordFile
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted

# What a segment's file name is made of (segment_name), and read back by.
SEGMENT_PREFIX, SEGMENT_SUFFIX = "wal/", ".seg"
# A compacted segment: the same segment in its other form, beside the `.seg`
# only while it is written and committed (docs/adr/0040: a `.col` replaces
# its `.seg`, it is not a second source of truth).
COL_SUFFIX = ".col"
# SEGMENT_HEADER payload (codec in event_log): LOG_ID|START_LSN|PREV_HASH.
# PREV_HASH is the SHA-256 of the previous segment's records (32 zero bytes
# for the log's first segment), each hashed as LSN u64|TYPE u8|LENGTH
# u32|payload, in order (event_log.hash_record). Over the records, not the
# file's bytes: the chain then means the same on any medium (a memory one
# has no bytes), and a record's own CRC already covers its bytes on disk.
NO_HASH = bytes(32)
# Records that frame a segment; anywhere else, they are corruption.
FRAMING = frozenset({RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END})


def segment_name(start: int) -> str:
    # Zero-padded, so names sort like the LSNs they hold; 20 digits fit any u64.
    return f"{SEGMENT_PREFIX}{start:020d}{SEGMENT_SUFFIX}"


def compacted_name(start: int) -> str:
    """A segment's compacted form: named by the segment's start, padded alike.

    Its offsets are its own, from 0 (`base_of` gives it 0), as a catalog
    generation's are: the segment's LSNs are stored inside it (compacted.py).
    """
    return f"{SEGMENT_PREFIX}{start:020d}{COL_SUFFIX}"


def base_of(name: str) -> int:
    """A file's first LSN, from its name: a segment's start, 0 for every other file.

    What a disk medium opens a file with (DiskMedium's `base_of`): the base
    lives in the name, never in the file, so a file's size is its records'
    bytes on disk as in the model. Only a name `segment_name` writes counts;
    anything else that merely looks like one ("wal/5.seg") is not a segment.
    """
    digits = name.removeprefix(SEGMENT_PREFIX).removesuffix(SEGMENT_SUFFIX)
    if digits.isascii() and digits.isdigit() and segment_name(int(digits)) == name:
        return int(digits)
    return 0


@dataclass(frozen=True)
class SegmentInfo:
    """One segment: LSNs [start, end). The active segment's end moves.

    `newest_timestamp`: the newest sample time among its events, None if it
    has none; what retention compares with the TTL (docs/adr/0029).
    `compacted`: held as a `.col` (`name` is then `compacted_name(start)`).
    """

    start: int
    end: int
    name: str
    newest_timestamp: int | None = None
    compacted: bool = False


class SegmentReader:
    """One segment's records in the order a segment must have them, hashed as read.

    `read_head` reads SEGMENT_HEADER, the SNAPSHOT records and SNAPSHOT_END,
    and gives them as a `Head` if they were all there; `rest` then yields the records
    after them, refusing any framing record among them. Every record read
    goes into `hash`, so the chain is checked in the same pass that replays
    the segment, never a pass of its own.
    """

    @dataclass(frozen=True)
    class Head:
        """A segment's header and its whole snapshot's payloads.

        Returned by `read_head`, so a caller holds both as known, where the
        reader's own attributes stay None until they are read: options were
        `read_head` saying only whether they were there (each caller then
        rechecking attributes the type checker can't tie to that answer)
        or this."""

        header: SegmentHeader
        snapshot: list[bytes]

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
            hash_record(self.hash, *record)
            self.end = record[0] + HEADER_SIZE + len(record[2])
        return record

    def read_head(self) -> SegmentReader.Head | None:
        """The header and a whole snapshot, if they are there; None if the records
        end first (an empty segment too); WALCorrupted for anything out of order."""
        if (record := self._next()) is None:
            return None
        self.header = header = decode_segment_header(record[1], record[2])
        payloads: list[bytes] = []
        while (record := self._next()) is not None:
            lsn, rtype, payload = record
            if rtype == RecordType.SNAPSHOT:
                payloads.append(payload)
                continue
            if rtype != RecordType.SNAPSHOT_END:
                raise WALCorrupted(f"record of type {rtype} inside a snapshot")
            if payload:
                raise WALCorrupted("snapshot end with a payload")
            # The codec refuses no payloads too; checked here as well so a
            # snapshot that is never decoded (an older segment's) is still
            # held to the same frame.
            if not payloads:
                raise WALCorrupted("snapshot end without a snapshot")
            self.snapshot = payloads
            self.events_start = lsn + HEADER_SIZE
            return SegmentReader.Head(header, payloads)
        return None

    def rest(self) -> Iterator[tuple[int, int, bytes]]:
        """The records after the snapshot: events, deliveries, applied configs."""
        if self.snapshot is None:
            raise RuntimeError("read_head first")
        while (record := self._next()) is not None:
            if record[1] in FRAMING:
                raise WALCorrupted(f"framing record of type {record[1]} among events")
            yield record


@contextlib.contextmanager
def in_segment(start: int) -> Iterator[None]:
    """WALCorrupted raised inside names segment `start`, unless it does already.

    `gregoreo verify` (and a start) must say which segment failed and which
    check: the check's message says what failed, and a frame's (the WAL's
    "corrupted at LSN"), the lineage's or the leaders' can't know the file
    they were read from. Options were each check taking the segment to name
    (a parameter through the WAL's reader, the lineage, the leaders, for one
    word in a message) or naming it where the segment is read (this).
    """
    try:
        yield
    except WALCorrupted as error:
        if re.search(rf"\bsegment {start}\b", str(error)):
            raise
        raise WALCorrupted(f"segment {start}: {error}") from error


def segment_events(records: Iterable[tuple[int, int, bytes]]) -> Iterator[Recorded[DomainEvent]]:
    """The events of a segment's records; its header and snapshot are no events."""
    for lsn, rtype, payload in records:
        if rtype not in FRAMING:
            yield from decode_record(lsn, rtype, payload)


class RetainedSegments:
    """The log's retained segments, oldest first: each one's open file, the form that
    holds it (`.seg` or `.col`), its newest sample time, and whether it was read
    yet; and the reads that go over segments alone.

    Mutable, with one owner at a time: whoever holds it closes its files and
    tells it of every change (`add`, `saw`, `leave_unread`, `hold_by_col`,
    `remove`). The recovery builds it, the live log changes the same one, so a
    read after a roll, a compaction or a deletion sees the segments as they are
    then. Options were a frozen list handed over and copied at each change (two
    states to keep in step) or this. It decides nothing: which segment may be
    added, compacted or deleted is the log's to check, before it says so here.
    """

    def __init__(self, log_id: bytes) -> None:
        self._log_id = log_id
        # start -> its file, oldest first. `_files` holds each retained
        # segment's file in whichever form holds it; `_cols`, the starts held
        # as a `.col`. Options were a second dict of `.col` files (every reader
        # would look in two places, and the order of segments would live in two
        # dicts) or one file per segment plus this set: what reads a segment
        # asks its form once (_logical).
        self._files: dict[int, RecordFile] = {}
        self._cols: set[int] = set()
        # start -> the newest sample time in it (None: no sample), kept as
        # samples are written and read back on recovery, which reads every
        # event anyway. Options were a field in the segment header (known
        # only once the segment is closed, and a header can't be rewritten
        # without breaking the hash chain) or rereading a segment when
        # retention asks (a decode of 64 MiB per segment per roll); this is
        # an int per segment.
        self._newest: dict[int, int | None] = {}
        # Retained segments opened but never read: those a local start skips.
        # Their file is recovered (strictly, as a closed segment) the first
        # time anything reads it (`file`): `replay` below the hot tail,
        # read_series. Not retention's delete, which deletes it unread. Options
        # were reading them at the start anyway (what a local start exists not
        # to do), seeding each file's end from the manifest (a second way to
        # know where a file ends, trusted where the medium's own read checks
        # every record) or this, "verified when read" (docs/adr/0042): damage
        # to its frames, CRCs or header is found by the first reader, as
        # WALCorrupted, rather than at the start; to its contents past that (a
        # `.col`'s physical hash, the chain), by `verify` alone.
        self._unread: set[int] = set()

    # --- what is there

    def __contains__(self, start: int) -> bool:
        return start in self._files

    def __len__(self) -> int:
        return len(self._files)

    def starts(self) -> list[int]:
        """Every retained segment's start, oldest first; the last one is active."""
        return list(self._files)

    @property
    def active(self) -> int:
        """The start of the active segment, the newest."""
        return next(reversed(self._files))

    def is_compacted(self, start: int) -> bool:
        """Whether segment `start` is held as its `.col`."""
        return start in self._cols

    def is_unread(self, start: int) -> bool:
        """Whether segment `start` is one a local start skipped and nothing read since."""
        return start in self._unread

    def newest_timestamp(self, start: int) -> int | None:
        """The newest sample time in segment `start`, None if it has no sample."""
        return self._newest[start]

    def infos(self) -> list[SegmentInfo]:
        """Retained segments, oldest first; the last one is active.

        A `.col`'s newest sample time is its index's (ColIndex.max_ts): the
        same samples, so the same number, kept in `_newest` as for a `.seg`.
        Options were reading the index here (a read per segment per roll)
        or once at recovery (a second read of every `.col`, whose events
        recovery decodes anyway); this is what `saw` already keeps.
        """
        starts = list(self._files)
        ends = [*starts[1:], self._files[self.active].end]
        return [
            SegmentInfo(s, e, self.name(s), self._newest[s], s in self._cols)
            for s, e in zip(starts, ends, strict=True)
        ]

    def name(self, start: int) -> str:
        """The file that holds segment `start`."""
        return compacted_name(start) if start in self._cols else segment_name(start)

    def hot_tail_start(self) -> int:
        """The start of the newest closed segment, or of the active one if none is
        closed: the hot tail, what checks warm up from (docs/adr/0040, "The hot
        tail": by position)."""
        starts = list(self._files)
        return starts[-2] if len(starts) > 1 else starts[-1]

    def file(self, start: int) -> RecordFile:
        """Segment `start`'s file, recovered: strictly, the first time a segment a
        local start skipped is read (see `_unread`), so its frames, CRCs and
        header are checked then, and damage there is WALCorrupted to that
        reader. Not its physical hash or its chain: those are `verify`'s."""

        def _recover_unread() -> None:
            """Recover a segment a local start skipped, strictly, and check its header."""
            records = file.recover(strict=True)
            first = next(records, None)
            for _ in records:
                pass
            # And its header: what a local start trusted by name alone is this
            # log's segment `start`. Options were frames and CRCs only (a
            # `.col` of another log, or of another start, read through its
            # index by `read_series` was served without a word), the whole
            # check a replay makes (the physical hash of a `.col`, the chain
            # to its neighbours: a full read of the segment, its neighbours'
            # too, which is `verify`'s, on the reader's thread) or this: the
            # header, in a record the strict read decodes anyway. A `.col`
            # whose blocks don't hash to its fact, or a segment that breaks
            # the chain, is still served until `verify` reads it.
            # Not empty: its size is the manifest's (LogReader), never 0
            # for a closed segment, and a strict read refuses bytes that hold
            # no whole record. Unless the file changed since: damage, refused.
            if first is None:
                raise WALCorrupted("no record where the manifest has a segment")
            if start in self._cols:
                self.check_col_header(first, start)
            else:
                self.check_header(decode_segment_header(*first[1:]), start)
            self._unread.discard(start)

        file = self._files[start]
        if start in self._unread:
            with in_segment(start):
                _recover_unread()
        return file

    def check_header(self, header: SegmentHeader, start: int) -> None:
        """WALCorrupted unless a `.seg`'s header names this log and segment `start`."""
        if header.log_id != self._log_id:
            raise WALCorrupted(f"segment {start} belongs to another log")
        if header.start != start:
            raise WALCorrupted(f"segment {start} says it starts at {header.start}")

    def check_col_header(self, record: tuple[int, int, bytes], start: int) -> compacted.ColHeader:
        """A `.col`'s header, its first record; WALCorrupted unless it names this log
        and segment `start`."""
        # As check_header for a segment's: one of another log is never read
        # or deleted as ours, whole or partial (unknown files are never
        # deleted, docs/adr/0039).
        header = compacted.read_header(record)
        if header.log_id != self._log_id:
            raise WALCorrupted(f"the .col of segment {start} belongs to another log")
        if header.start != start:
            raise WALCorrupted(f"the .col of segment {start} says it starts at {header.start}")
        return header

    def col_records(self, file: RecordFile, start: int) -> list[tuple[int, int, bytes]]:
        """The records of `file`, a `.col` of segment `start` that must be whole, read
        strict, its header checked. Not only a retained one's: also one found beside its
        `.seg`, which may not hold the segment.

        Strict, as a closed segment: nothing is written to a `.col` after
        its COL_END, so invalid bytes in one recovery keeps are damage, and
        a strict read is not synced (docs/adr/0039), so a start doesn't
        flush the drive once per `.col`.
        """
        records = list(file.recover(strict=True, cut=False))
        if not records:
            raise WALCorrupted(f"the .col of segment {start} is empty")
        self.check_col_header(records[0], start)
        return records

    def recover_head(self, start: int, *, strict: bool) -> Snapshot | None:
        """Retained segment `start`'s snapshot as recovery first reads it, or None if the
        segment ends before the snapshot does. Not `snapshot_of`: this recovers the file
        to read it, that one reads a file recovered already."""
        with in_segment(start):
            file = self.file(start)
            if start in self._cols:
                # The segment's head is in its `.col` verbatim, after COL_HEADER
                # (docs/adr/0040, "The `.col` is a record file"): read as a
                # `.seg`'s, without expanding the rest. A `.col` is always read
                # strict: it is whole, or refused.
                reader = SegmentReader(self.col_records(file, start)[1:])
            else:
                # Not cut: the newest segment is read again by the replay, or deleted.
                reader = SegmentReader(file.recover(strict=strict, cut=False))
            head = reader.read_head()
            if reader.header is not None:
                # A partial segment too: one of another log is never deleted as ours.
                self.check_header(reader.header, start)
            if head is None:
                return None
            snapshot = snapshot_codec.decode(head.snapshot)
            if snapshot.lsn != start:
                raise WALCorrupted(f"segment {start} holds a snapshot of LSN {snapshot.lsn}")
            return snapshot

    # --- its changes

    def add(self, start: int, file: RecordFile, *, as_col: bool = False) -> None:
        """Segment `start`, the newest so far, held by `file`: its `.col` if
        `as_col`. No sample of it is known yet (`saw`)."""
        self._files[start] = file
        self._newest[start] = None
        if as_col:
            self._cols.add(start)

    def saw(self, start: int, timestamps: Iterable[int | None]) -> None:
        """Note sample times durable in segment `start`."""
        known = [t for t in (self._newest[start], *timestamps) if t is not None]
        self._newest[start] = max(known, default=None)

    def leave_unread(self, start: int, newest_timestamp: int | None) -> None:
        """Segment `start` is not read by this start: `newest_timestamp` is what the
        manifest says of it (see `_unread`)."""
        self._newest[start] = newest_timestamp
        self._unread.add(start)

    def hold_by_col(self, start: int, col: RecordFile) -> None:
        """Segment `start` is held by its `.col` from now on, `col`, open and
        recovered; its `.seg` is closed. In place: the key keeps its position
        among the segments."""
        seg, self._files[start] = self._files[start], col
        self._cols.add(start)
        self._unread.discard(start)
        seg.close()

    def remove(self, start: int) -> None:
        """Forget segment `start` and close its file."""
        file = self._files.pop(start)
        del self._newest[start]
        self._cols.discard(start)
        self._unread.discard(start)
        file.close()

    def close(self) -> None:
        """Close every segment's file."""
        for file in self._files.values():
            file.close()

    # --- the reads over segments alone

    def replay(
        self, start: int, catalog: Iterable[tuple[int, int, bytes]]
    ) -> Generator[Recorded[DomainEvent]]:
        """What a store replays when it starts at segment `start`: the catalog's
        definitions of the series alive below it, in LSN order (defined_below),
        then every event from it on. ValueError for a `start` inside the retained
        log that no segment begins at.

        `catalog`: the records of the catalog's current generation, whose file
        is the log's; read only once `start` is known to be a segment's.

        The store's replay after recover (from `replay_starts()[0]`), and a
        projection's warm-up live (from `hot_tail_start()`, see
        TimeSeriesStore.subscribe), so the two see the same events. A start
        below the oldest retained segment replays the whole retained log,
        from the catalog below that segment.

        The log's only read of its events after recover: `replay(0)` is the
        whole retained log. Options were also keeping a read from any LSN
        (`read(start)`, which only tests and tools called: a second path to
        keep in step with this one) or this.
        """
        begin = max(start, next(iter(self._files)))
        if begin not in self._files:
            raise ValueError(f"no segment starts at {start}")
        entries = generation_entries(catalog)
        yield from defined_below((lsn, e) for lsn, e in entries if lsn < begin)
        for segment in [s for s in self._files if s >= begin]:
            yield from segment_events(self._logical(segment))

    def _logical(self, start: int) -> Iterator[tuple[int, int, bytes]]:
        """Segment `start`'s records, whichever form holds it: a `.col`'s
        expanded (compacted.expand)."""
        file = self.file(start)
        if start not in self._cols:
            return file.read(start)
        return compacted.expand(file.read())

    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """(series_id, timestamp, value) of every sample of `series_ids` in the
        retained segments with `start_ts <= timestamp < end_ts` (empty when
        `start_ts >= end_ts`): segments oldest first; within a segment by
        series id ascending, a series' samples in log order. The read API of
        docs/adr/0040, whatever form each segment is in.

        A `.col` is read through its index (compacted.read_tail): only the
        blocks of these series whose time range overlaps the read's are read
        and decoded. A `.seg` is scanned, every record decoded: it has no
        index, and the ones that stay `.seg` are the hot tail (two segments)
        and a backlog the builder hasn't reached.

        Why this order, and not time order across series or log order within
        a segment: it is the `.col`'s own (blocks are stored series
        ascending), so a `.col` is read in one pass over its index, and a
        `.seg` is put into it by a stable sort of the samples it holds (a
        segment's worth of memory, which a `.seg` read holds anyway to sort).
        One order for both forms is what makes a segment read the same
        whichever form it is in. A caller that wants time order across
        series sorts; within a series, log order is time order already (the
        registry refuses a sample older than its series' newest, OutOfOrderSample).

        A plain read of what the log holds, with no clock: samples past the
        TTL that retention hasn't deleted yet are returned (the store bounds
        its read by its clock; see TimeSeriesStore.read_series). Dropped
        series too: the log has no registry, the store asks only for live
        ones. Lazy, segment by segment: a caller reading one series over a
        day never holds more than a segment of it. So not to be held across a
        write: a roll's retention may delete a segment it has yet to reach
        (KeyError); TimeSeriesStore.read_series returns a list for that reason.
        """
        for start in list(self._files):
            yield from self.segment_series(start, series_ids, start_ts, end_ts)

    def segment_series(
        self, start: int, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """`read_series` of one retained segment, `start`: (series_id, timestamp,
        value) by series id, each series in log order; empty when the segment
        is skipped by its newest time, or the range or the IDs are empty.

        For a reader that picks which segments to read (query/application/chart.py's
        adapter: the hot tail it already decoded is not read again, and a
        segment a snapshot says the series is past is not read at all).
        """
        wanted = frozenset(series_ids)
        if not wanted or start_ts >= end_ts:
            return
        # A segment whose newest sample is older than the range, or that
        # has none, is skipped unread, whatever its form: `_newest` is
        # kept for retention anyway, and for a `.col` it is its index's
        # max_ts (see infos()), so this is the index's segment range
        # without reading the index. Only the upper end: a segment's
        # oldest sample time is kept nowhere, and a segment after the
        # range is found by its index (a `.col`, no block decoded) or
        # scanned (a `.seg`). Options were keeping each segment's oldest
        # time too (one more int per segment, kept by append and by
        # recovery, for the hot tail's two scans) or this.
        newest = self._newest[start]
        if newest is None or newest < start_ts:
            return
        if start in self._cols:
            file = self.file(start)
            index = compacted.read_tail(file.read, file.end)
            yield from compacted.select(index.blocks, file.read, wanted, start_ts, end_ts)
            return
        found: dict[int, list[tuple[int, float]]] = {}
        for r in segment_events(self._logical(start)):
            event = r.event
            if isinstance(event, SampleAppended) and event.series_id in wanted:
                t = event.sample.timestamp
                if start_ts <= t < end_ts:
                    found.setdefault(event.series_id, []).append((t, event.sample.value))
        for series_id in sorted(found):
            for t, value in found[series_id]:
                yield series_id, t, value

    def snapshot_of(self, start: int) -> Snapshot:
        """Retained segment `start`'s snapshot, its whole head decoded; WALCorrupted,
        naming the segment, if it has none.

        What a reader asks of the oldest retained segment to know what
        retention deleted: its `last_timestamps` is each series' newest
        sample time before it (query/application/chart.py, `lost_up_to`).

        Through `read`, never a second `recover`: a recover resets the file's
        end until it is read to the end, and a hot-tail segment is read
        again by `read_series`. A segment a local start skipped is recovered
        first (`file`), strictly, as any first read of it is. A `.col`'s head
        is its segment's, verbatim, after its COL_HEADER (`recover_head`), read
        without expanding the rest.
        """
        with in_segment(start):
            file = self.file(start)
            records = (
                itertools.islice(file.read(), 1, None) if start in self._cols else file.read(start)
            )
            reader = SegmentReader(records)
            if (head := reader.read_head()) is None:
                raise WALCorrupted(f"segment {start} has no complete snapshot")
            return snapshot_codec.decode(head.snapshot)
