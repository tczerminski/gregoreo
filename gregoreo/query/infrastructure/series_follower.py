"""The log followed by offset, read-only, beside `ingest`: what the series cache
folds (query/application/series_cache.py, the `LogFeed` port), and its cold reads.

Two files are followed, as the audit's follower follows audit.log
(audit_follower.py), from the last record read: the active WAL segment, and
the catalog's generation. Each poll reads what is new in them and nothing
else: the anchor record again (the last one read, compared byte for byte, so
a file replaced or rewritten below the offset is seen), then the records
after it. A roll is a segment at the active one's end, read once its head
(header, snapshot) is whole; a newer catalog generation is switched to once
its end is there, read whole (rare: a catalog compaction). So a poll costs
the new records, a listing of the directory, and two anchors.

Why no lock and no recovery: the medium is read-only (DiskMedium,
read_only=True), as for `gregoreo verify` and the audit's follower: no
lock, so it runs beside the writer holding the directory, and nothing
created, written or synced. It reads with `RecordFile.follow`, which needs
no recovery: a torn tail (a write in flight, or a crash the writer's next
start cuts) ends a read quietly, and is read again at the next poll.

The audit follower's rules, for the same reasons (see its docstring):

- Damage (a valid record after an invalid one, a record that doesn't
  decode, a header out of place) is believed on the second poll that meets
  the same verdict at the same place: a writer's restart cuts and rewrites
  a torn tail inside the old size, so one look can see bytes that are not
  there a moment later. Until then the poll gives what was whole before
  them. Then `problem`, sticky. An OSError is a doubt however long it
  lasts, retried each poll. One machine judges both followers:
  second_look.py.
- At once: another log's segment or generation, a file shorter than what
  was read, the anchor's bytes changed, or the active segment gone while no
  newer segment exists.

One case the audit has not: the active segment gone while newer ones exist.
The reader slept past a retention (or a roll and its retention came between
two polls): what it followed is deleted, and what it missed of it is either
deleted with it or in the newer segments' snapshots. So it folds the log
again, as a fresh start would (`Reset`, then the fold); live then equals
restart by construction. Options were a `problem` (a reader paused for a
TTL would need a restart by hand) or this.

The fold, the first poll and a refold alike, is a local start's read: the
catalog's newest whole generation, then the hot tail, the newest closed
segment (H) and the active one (A), each from its head; a newest segment
whose head is not whole yet (a roll under way) is not the log's yet, as for
recovery. It checks less than a local start: not the chain hash, nor older
segments' files against the manifest; a cold segment is checked as it is
read (frames, CRCs, header, whole), as a local start's first read of it is.
`gregoreo verify` reads it all.
"""

import contextlib
from array import array
from collections.abc import Collection, Generator, Iterable, Iterator, Mapping

from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.catalog import (
    CatalogDrop,
    catalog_name,
    catalog_record_entries,
    read_generation,
)
from gregoreo.facts.infrastructure.event_log import RecordType, SegmentHeader, decode_record
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.facts.infrastructure.second_look import Look, Outcome, SecondLook, judge
from gregoreo.facts.infrastructure.segments import (
    FRAMING,
    SegmentReader,
    compacted_name,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.query.application.chart import LogMoved, LogRefused
from gregoreo.query.application.series_feed import Block, Cataloged, Change, Columns, Reset, Rolled

type Record = tuple[int, int, bytes]


class _Changed(Exception):
    """The log is not what was followed: no second look needed."""


@contextlib.contextmanager
def _translated() -> Iterator[None]:
    """A cold read's failures as the chart's rule judges them (as LogSeries)."""
    try:
        yield
    except FileNotFoundError as error:
        raise LogMoved(str(error)) from error
    except (WALCorrupted, OSError) as error:
        raise LogRefused(str(error)) from error


class LogFollower:
    """The `LogFeed` port over a read-only medium: see the module docstring.

    `medium` must open without writing (DiskMedium(..., read_only=True)), and
    is the caller's to close (`gregoreo.query.open_series_cache`). Files are opened
    per poll and per read, and closed again: a file replaced is seen as it is.
    """

    def __init__(self, medium: Medium) -> None:
        self._medium = medium
        self._log_id: bytes | None = None
        # The catalog generation followed, and its last record read.
        self._generation: int | None = None
        self._catalog_anchor: Record = (0, 0, b"")
        # The active segment, and its last record read.
        self._active: int | None = None
        self._anchor: Record = (0, 0, b"")
        self.look = SecondLook()
        """The second look's state (second_look.py), judged once per poll."""

    @property
    def problem(self) -> str | None:
        """Why following stopped (damage, another log, a shrink), else None. Sticky:
        what was given before stays valid; the remedy is a restart on a repaired log."""
        return self.look.verdict if self.look.look is Look.STOPPED else None

    @property
    def doubt(self) -> str | None:
        """The verdict of the last poll, when it stopped short on a failure not
        believed (an OSError never is; damage until its second look); None
        after a poll that read to the end, and None once damage is believed
        (then it is `problem`: a failure is a doubt or a problem, never
        both). What the cache tells a chart meanwhile: the log could not be
        read on the last poll, not "no series"."""
        return self.look.verdict if self.look.look is Look.DOUBTING else None

    def poll(self) -> Iterator[Change]:
        """The changes since the last poll, in log order; never raises for what
        the log does (a verdict waits for its second look, see the module)."""

        def _starts(names: Iterable[str]) -> tuple[set[int], set[int], list[int]]:
            """The `.seg` starts, the `.col` starts and the catalog generations among
            `names`; only names the log writes (a name of another padding is not one)."""
            segs, cols, generations = set(), set(), []
            for name in names:
                digits = "".join(c for c in name if c.isdigit())
                if not digits:
                    continue
                number = int(digits)
                if name == segment_name(number):
                    segs.add(number)
                elif name == compacted_name(number):
                    cols.add(number)
                elif name == catalog_name(number):
                    generations.append(number)
            return segs, cols, sorted(generations)

        def _cataloged(entries: Iterable[tuple[int, object]], *, fresh: bool) -> Cataloged:
            entries = list(entries)
            return Cataloged(
                tuple(
                    (lsn, e.series_id, e.labels)
                    for lsn, e in entries
                    if isinstance(e, SeriesDefined)
                ),
                tuple((lsn, e.series_ids) for lsn, e in entries if isinstance(e, CatalogDrop)),
                fresh,
            )

        def _end(record: Record) -> int:
            return record[0] + HEADER_SIZE + len(record[2])

        def _after(name: str, base: int, anchor: Record, what: str) -> Iterator[Record]:
            """The records of file `name` after `anchor`, the last one read of it;
            _Changed if the file no longer holds it where it was read."""
            if base + self._medium.size(name) < _end(anchor):
                raise _Changed(f"{what} is shorter than what was read")
            file = self._medium.open(name, base)
            try:
                records = file.follow(anchor[0])
                if next(records, None) != anchor:
                    raise _Changed(f"{what} changed where it was read")
                yield from records
            finally:
                file.close()

        if self.look.look is Look.STOPPED:
            return

        # The phases a poll reads in, one closure each: the catalog, then the
        # segments, folded from the files at first (H, then A), then the active
        # one followed and each next one entered.
        def _poll() -> Iterator[Change]:
            yield from _follow_catalog()
            if self._active is None:
                yield from _fold()
                return
            try:
                yield from _follow_active(self._active)
            except FileNotFoundError:
                segs, cols, _ = _starts(self._medium.names())
                if not any(start > self._active for start in segs | cols):
                    raise _Changed(f"segment {self._active} is gone") from None
                self._generation = self._active = None
                yield Reset()
                yield from _poll()
                return
            while segment_name(next_start := _end(self._anchor)) in self._medium.names():
                if not (yield from _enter(next_start)):
                    break

        def _follow_catalog() -> Iterator[Change]:
            """A newer whole generation, read whole; else what was appended to the
            one followed. A generation without its end is being written (a
            catalog compaction), and the one before still holds the catalog."""
            _, _, generations = _starts(self._medium.names())
            for generation in reversed(generations):
                if self._generation is not None and generation <= self._generation:
                    break
                file = self._medium.open(catalog_name(generation))
                try:
                    records = list(file.follow(0))
                finally:
                    file.close()
                if not any(rtype == RecordType.CATALOG_END for _, rtype, _ in records[1:]):
                    continue
                header, entries = read_generation(generation, records)
                self._check_log_id(header.log_id, f"catalog generation {generation}")
                self._generation, self._catalog_anchor = generation, records[-1]
                yield _cataloged(sorted(entries.items()), fresh=True)
                return
            if self._generation is None:
                return
            name = catalog_name(self._generation)
            what = f"catalog generation {self._generation}"
            appended: list[tuple[int, object]] = []
            for record in _after(name, 0, self._catalog_anchor, what):
                appended += catalog_record_entries(record[1], record[2])
                self._catalog_anchor = record
            if appended:
                yield _cataloged(appended, fresh=False)

        def _fold() -> Iterator[Change]:
            """The log from its files, as a local start reads it: H, then A."""
            segs, cols, _ = _starts(self._medium.names())
            starts = sorted(segs | cols)
            if not starts:
                return  # not created yet
            if self._generation is None:
                raise WALCorrupted("segments without a complete catalog generation")
            if starts[-1] in segs and not _head_is_whole(starts[-1]):
                starts.pop()  # a roll under way: not the log's yet
            if starts and starts[-1] not in segs:
                raise WALCorrupted(f"the newest segment, {starts[-1]}, is compacted")
            for start in starts[-2:]:
                if start in segs:
                    yield from _enter(start)

        def _head_is_whole(start: int) -> bool:
            file = self._medium.open(segment_name(start), start)
            try:
                return SegmentReader(file.follow(start)).read_head() is not None
            finally:
                file.close()

        def _enter(start: int) -> Generator[Change, None, bool]:
            """Segment `start`, from its head: Rolled, then its events; False, giving
            nothing, while its head is not whole."""
            file = self._medium.open(segment_name(start), start)
            try:
                reader = SegmentReader(file.follow(start))
                if (head := reader.read_head()) is None:
                    return False
                self._check_header(head.header, start)
                yield Rolled(start, snapshot_codec.decode(head.snapshot).manifest)
                self._active = start
                self._anchor = (reader.events_start - HEADER_SIZE, RecordType.SNAPSHOT_END, b"")
                yield from _events(reader.rest())
                return True
            finally:
                file.close()

        # `active` passed: the narrowing of `self._active` in _poll doesn't reach a closure.
        def _follow_active(active: int) -> Iterator[Change]:
            name, what = segment_name(active), f"segment {active}"
            records = _after(name, active, self._anchor, what)
            for record in records:
                if record[1] in FRAMING:
                    raise WALCorrupted(f"framing record of type {record[1]} among events")
                yield from _events([record])

        def _events(records: Iterable[Record]) -> Iterator[Change]:
            # A record's events decoded whole before any is given: one that fails
            # halfway gives none, and is read again from its start next poll.
            for record in records:
                events = list(decode_record(*record))
                yield from events
                self._anchor = record

        outcome, verdict = Outcome.CLEAN, None
        try:
            yield from _poll()
        except _Changed as changed:
            outcome, verdict = Outcome.CHANGED, str(changed)
        except WALCorrupted as error:
            outcome, verdict = Outcome.DAMAGED, str(error)
        except OSError as error:
            outcome, verdict = Outcome.UNREADABLE, str(error)
        # Where the poll stopped: the same damage there next time is believed.
        where = (self._active, self._anchor[0], self._generation, self._catalog_anchor[0])
        self.look = judge(self.look, outcome, where, verdict)

    def _check_log_id(self, log_id: bytes, what: str, refusal: type[Exception] = _Changed) -> None:
        """The log id of a file read, against the one followed. Another log is
        _Changed while following (a problem at once), and WALCorrupted in a
        cold read (`refusal`): that is the read's refusal, a note for that
        chart, never an exception of this module's leaving the feed."""
        if self._log_id is None:
            self._log_id = log_id
        elif log_id != self._log_id:
            raise refusal(f"{what} belongs to another log")

    # The segments.

    def _check_header(
        self, header: SegmentHeader, start: int, refusal: type[Exception] = _Changed
    ) -> None:
        self._check_log_id(header.log_id, f"segment {start}", refusal)
        if header.start != start:
            raise WALCorrupted(f"segment {start} says it starts at {header.start}")

    # Cold reads: what the cache reads of a segment older than the hot tail.

    def columns(
        self, start: int, series_ids: Collection[int] | None = None
    ) -> Mapping[int, Columns]:
        """Closed `.seg` `start` read whole: the samples of `series_ids` in it
        (None: every series). It must be whole: invalid bytes where a torn tail
        would be are damage in a segment that rolled (the writer cut its tail
        before the roll). Every record is decoded either way: a `.seg` has no
        index; only the arrays kept are fewer."""
        found: dict[int, Columns] = {}
        name = segment_name(start)
        with _translated():
            size = self._medium.size(name)
            file = self._medium.open(name, start)
            try:
                reader, _ = self._head_of(file.follow(start), start)
                for record in reader.rest():
                    for recorded in decode_record(*record):
                        event = recorded.event
                        if isinstance(event, SampleAppended) and (
                            series_ids is None or event.series_id in series_ids
                        ):
                            columns = found.get(event.series_id)
                            if columns is None:
                                columns = found[event.series_id] = (array("Q"), array("d"))
                            columns[0].append(event.sample.timestamp)
                            columns[1].append(event.sample.value)
                if reader.end != start + size:
                    raise WALCorrupted(f"segment {start} corrupted at LSN {reader.end}")
            finally:
                file.close()
        return found

    def _head_of(
        self, records: Iterable[Record], start: int
    ) -> tuple[SegmentReader, SegmentReader.Head]:
        reader = SegmentReader(records)
        if (head := reader.read_head()) is None:
            raise WALCorrupted(f"segment {start} has no complete snapshot")
        self._check_header(head.header, start, WALCorrupted)
        return reader, head

    def _col_header(self, record: Record | None, start: int) -> None:
        if record is None:
            raise WALCorrupted(f"the .col of segment {start} is empty")
        header = compacted.read_header(record)
        if header.log_id != self._log_id:
            raise WALCorrupted(f"the .col of segment {start} belongs to another log")
        if header.start != start:
            raise WALCorrupted(f"the .col of segment {start} says it starts at {header.start}")

    def blocks(self, start: int) -> Mapping[int, tuple[Block, ...]]:
        """The index of `.col` `start`, read from its end (compacted.read_tail),
        no block decoded; by series, each series' blocks in log order."""
        name = compacted_name(start)
        with _translated():
            size = self._medium.size(name)
            file = self._medium.open(name)
            try:
                index = compacted.read_tail(file.follow, size)
                self._col_header(next(file.follow(0)), start)
            finally:
                file.close()
        found: dict[int, list[Block]] = {}
        for e in index.blocks:
            block = Block(
                e.series_id,
                e.offset,
                e.within,
                e.length,
                e.count,
                e.min_ts,
                e.max_ts,
                e.min_value,
                e.max_value,
            )
            found.setdefault(e.series_id, []).append(block)
        return {series_id: tuple(blocks) for series_id, blocks in found.items()}

    def block(self, start: int, block: Block) -> Columns:
        """One block, decoded and held to its entry by `compacted.select`, the
        read a `.col`'s range read makes; the entry is the index's, made again
        from the block's fields."""
        entry = compacted.BlockEntry(
            block.series_id,
            block.offset,
            block.within,
            block.length,
            block.count,
            block.min_ts,
            block.max_ts,
            block.min_value,
            block.max_value,
        )
        with _translated():
            file = self._medium.open(compacted_name(start))
            try:
                samples = list(
                    compacted.select(
                        [entry], file.follow, {block.series_id}, block.min_ts, block.max_ts + 1
                    )
                )
            finally:
                file.close()
        return array("Q", [t for _, t, _ in samples]), array("d", [v for _, _, v in samples])

    def last_before(self, start: int, lsn: int, series_ids: Collection[int]) -> Mapping[int, int]:
        """The segment read by the log's order, from its head to the fact at `lsn`.

        What it costs: every record of the segment before `lsn` read and decoded, so one
        segment at most (`segment_size`), whatever the length of the log; of a `.col` the
        whole file, since only its frame says the order (`compacted.expand`). Why so:
        nothing else says which samples came before a fact. A series' column has their
        times and no LSNs, and a `.col`'s index neither. Options were:
        - an LSN kept with each sample of the hot tail: 8 bytes beside 16, half as much
          memory again for every sample, for the few alerts that a fact in wall time
          closed, and none for the older segments;
        - the segment read backwards from `lsn`: the sample is near it, but a record does
          not say where the one before it begins;
        - the `.col`'s frame walked for a count of the series' samples, then one block:
          the same bytes read and less decoded, for a second reader of the format;
        - this, once per fact: the cache keeps the answer (series_cache.py).

        The `.seg` while it is there: a `.col` beside it may be unfinished, and the `.seg`
        goes only once the `.col` is whole. A segment that ends before the fact at `lsn` is
        LogRefused: its last sample would pass for the last one before the fact."""
        name = segment_name(start)
        with _translated():
            hot = name in self._medium.names()
            file = (
                self._medium.open(name, start) if hot else self._medium.open(compacted_name(start))
            )
            try:
                records = file.follow(start) if hot else compacted.expand(file.follow(0))
                reader, head = self._head_of(records, start)
                before = snapshot_codec.decode(head.snapshot).last_timestamps
                found = {int(i): t for i, t in before.items() if i in series_ids}
                for recorded in (e for record in reader.rest() for e in decode_record(*record)):
                    if recorded.lsn >= lsn:
                        return found
                    event = recorded.event
                    if isinstance(event, SampleAppended) and event.series_id in series_ids:
                        found[event.series_id] = event.sample.timestamp
                raise LogRefused(f"segment {start} ends before LSN {lsn}")
            finally:
                file.close()

    def last_timestamps(self, start: int, *, compacted: bool) -> Mapping[int, int]:
        """Segment `start`'s snapshot's newest sample time per series before it,
        from its `.col` (after its COL_HEADER, the segment's head verbatim) or
        its `.seg`."""
        with _translated():
            if compacted:
                file = self._medium.open(compacted_name(start))
            else:
                file = self._medium.open(segment_name(start), start)
            try:
                records = file.follow(0 if compacted else start)
                if compacted:
                    self._col_header(next(records, None), start)
                _, head = self._head_of(records, start)
                # Keyed by plain ints, as query's series ids are (series_feed.py):
                # a copy, once per oldest segment (the cache keeps it).
                found = snapshot_codec.decode(head.snapshot).last_timestamps
                return {int(series_id): t for series_id, t in found.items()}
            finally:
                file.close()
