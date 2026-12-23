"""A shard's log read and checked, by a class that cannot write: `LogReader`.

What a start, `query` and `verify` read a log with (docs/adr/0027, docs/adr/0042):
the files found, the newest snapshot, the replay's events, each checked as it is
read. Nothing here creates, cuts, writes or deletes a file; what a read finds to
repair, or to create, is handed to the writer (`take_over`, `take_begun`).
"""

import contextlib
import hashlib
import itertools
from collections.abc import Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass, field

from gregoreo.facts.domain import (
    DomainEvent,
    Recorded,
    RetentionForced,
    SampleAppended,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.events import holds
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.catalog import (
    CATALOG_PREFIX,
    CATALOG_SUFFIX,
    CatalogDrop,
    catalog_name,
    decode_catalog_header,
    defined_below,
    generation_entries,
    read_generation,
    stray_entry,
)
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record
from gregoreo.facts.infrastructure.log_checks import (
    Lineage,
    ScrapingSuccession,
    advance,
    manifest_refusal,
)
from gregoreo.facts.infrastructure.medium import Medium, RecordFile, closed_on_failure
from gregoreo.facts.infrastructure.segments import (
    COL_SUFFIX,
    NO_HASH,
    SEGMENT_PREFIX,
    SEGMENT_SUFFIX,
    RetainedSegments,
    SegmentInfo,
    SegmentReader,
    compacted_name,
    in_segment,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted


class LogNotCreated(Exception):
    """A reader met a log that is not there yet: no segment, or one caught
    mid-creation, which a start deletes and writes again (`LogReader.take_begun`).
    Nothing in it was ever acknowledged.

    Not WALCorrupted: no damage, and beside `ingest` it is either `ingest`
    creating the log right now or what its next start repairs. What
    `gregoreo verify` says for it is `--data`'s, as for a directory with no
    log at all (exit 2)."""


@dataclass(frozen=True)
class ColFound:
    """A segment's `.col` as recovery found it, for `_resolve_compacted` (LogReader.recover).

    `physical_hash`: the hash it was verified to (its COL_END's, recomputed
    over its records, which expand to its segment); None if it is unfinished,
    or was not read whole: one no fact names is read for its header only, as
    it is deleted either way.
    """

    physical_hash: bytes | None


@dataclass(frozen=True)
class OpenLog:
    """A log's files, open, as the replay reads them.

    Found on the medium by the reader itself, or, for a log a start has just
    created, given to it (`LogReader(medium, created)`): the log created is
    then read back and checked by the one replay, through the files the start
    wrote, like any other. Options were a second path for it in the writer
    (its own first snapshot, starts and end, kept in step with the reader's),
    a reader that opens the medium again (each file opened and read twice at
    the first start) or this.

    `entries`: what the catalog holds, by LSN. `beside`: the segments with a
    `.col` beside their `.seg`. `stale`: the files to delete once nothing can
    refuse the log any more.
    """

    log_id: bytes
    generation: tuple[int, int]
    catalog: RecordFile
    audit: AuditLog
    segments: RetainedSegments
    snapshot: Snapshot
    entries: dict[int, SeriesDefined | CatalogDrop] = field(default_factory=dict)
    beside: frozenset[int] = frozenset()
    stale: tuple[str, ...] = ()


class LogReader:
    """A log on a medium, read and checked: `recover`, then what it answers.

    One reader makes one read; a log read again gets a new one. It has no
    method that writes, so a process that holds one cannot change
    the log (docs/adr/0032: `ingest` is the only writer).

    A file has one owner. The reader closes every file it opened, also after
    a refusal at any point, until a writer takes them: all of the log's with
    `take_over`, once every event was read, or what a start cut short left
    with `take_begun`, once `recover` raised LogNotCreated. The taker closes
    them from then on.
    """

    @dataclass(frozen=True)
    class Found:
        """What a whole read leaves for the writer: everything it goes on from.

        `cataloged`: the LSNs of the definitions and drops the catalog holds;
        `drops`: its drop entries. `generation`: the current one's LSN and the
        next series ID its header gives. `hash`, `events_start`: the active
        segment's hash so far, and where its events begin. `compactions`: the
        SegmentCompacted of each retained segment one names.

        The repairs due, which wait for the store to refuse nothing either:
        `uncataloged`, the definitions and drops the catalog lacks;
        `next_series_id`, one above every ID met or given; `stale`, the files
        to delete, in order. The torn tails are the files' own to cut.
        """

        segments: RetainedSegments
        catalog: RecordFile
        cataloged: set[int]
        drops: dict[int, tuple[SeriesId, ...]]
        generation: tuple[int, int]
        audit: AuditLog
        log_id: bytes
        hash: hashlib._Hash
        events_start: int
        manifest: dict[int, ManifestEntry]
        compactions: dict[int, SegmentCompacted]
        uncataloged: list[tuple[int, SeriesDefined | SeriesDropped]]
        next_series_id: int
        stale: tuple[str, ...]

    @dataclass(frozen=True)
    class Begun:
        """What a start cut short left of a log it was creating.

        `catalog` with its `log_id` and `generation`, if a generation was
        finished; `audit`, if it is there. `delete`: the files the creation
        begins by deleting; `stale`: those that wait for the end of the start.
        """

        log_id: bytes
        generation: tuple[int, int]
        catalog: RecordFile | None
        audit: AuditLog | None
        delete: tuple[str, ...]
        stale: tuple[str, ...]

    def __init__(
        self,
        medium: Medium,
        created: OpenLog | None = None,
        /,
        *,
        full_read: bool = False,
        locked: bool = False,
        keeps_segs: bool = False,
    ) -> None:
        self._medium = medium
        # docs/adr/0042, "The local start, step by step". How a start reads the log:
        # by default from local state, the hot tail alone (the newest closed
        # segment, H, and the active one, A), every older segment checked
        # against A's manifest by name, form and size without being read;
        # with `full_read`, every retained segment, as every start did
        # before (the tests' oracle, and `verify`'s read).
        #
        # Options were one mode (local only: no oracle to hold it to, and
        # the full check option (b) defers would be a second copy of this
        # code; full only: start time and memory grow with the TTL, and
        # cold segments would be fetched at every start), a subclass for
        # the full read (two recoveries to keep in step, where they differ
        # only in where the replay starts) or a flag (this): one `_replay`,
        # over the segments `_replayed` names.
        #
        # An oracle for the log and the store's answers, not for how a plain
        # projection warms up: a full-read restart replays the whole log into
        # one, while `subscribe` warms one from the hot tail in either mode
        # (TimeSeriesStore.subscribe). Nothing in production subscribes on a
        # full read; a test holding plain projections to it must not.
        self._full_read = full_read
        # Whether the caller holds the directory's lock, so nothing else changes
        # the files under this read (a start). Without it (`query`, `verify`) a
        # writer works beside it: a file may go, or a `.col` be committed, after
        # the listing. A flag because the two ask the medium for different
        # things and refuse differently: under the lock a file gone is a file
        # lost, beside a writer it is noted (`gone`), and a `.col` that came
        # late is read (see _check_files and _settle_forms). Options were one
        # rule for both: the lenient one would start `ingest` on a log that
        # lost a file, the strict one would refuse a sound log beside it.
        self._locked = locked
        # A test seam (docs/adr/0070), set by no process: the log keeps every
        # `.seg` after the fact that compacts or deletes its segment. For the
        # reference log of the equivalence tests (tests/stores.py's
        # KeepingLog), which takes the subject's facts at the subject's LSNs
        # and never writes a `.col`, so that only the form of the older
        # segments differs. Three rules of recovery bend: a compacted segment
        # with no `.col` is held by its `.seg`, its manifest entry is checked
        # against that `.seg`, and a segment deleted by any fact replayed may
        # still be there. Options were public methods for a subclass to
        # override (three names on a class whose public names are a closed
        # list, and a way for the writer to be given that subclass) or a flag
        # only tests set (this).
        self._keeps_segs = keeps_segs
        self._created = created
        self._log_id = b"" if created is None else created.log_id
        self._catalog = None if created is None else created.catalog
        self._audit = None if created is None else created.audit
        self._segments = RetainedSegments(b"") if created is None else created.segments
        # The first replayed segment's snapshot, read by recover (the oldest
        # retained with `full_read`, H in a local start): what the store
        # seeds the scraping leaders from, and recovery checks them from (docs/adr/0034).
        self._first: Snapshot | None = None
        # The starts the replay reads, oldest first, once recover was
        # called: every retained segment with `full_read`, else [H, A]
        # ([A] with no closed segment). What `replay_starts` gives the store.
        self._replayed: list[int] = []
        # Where the replay's valid records end, once it was read whole: what
        # `verify` reports. Not the active file's `end`, which a torn tail
        # left for finish_recovery leaves unknown until the cut.
        self._replayed_to: int | None = None
        # A full read without the lock only (`verify`, beside `ingest`): the segments
        # it read whole whose file the manifest it ends with lists, yet the
        # medium no longer holds; by start, the name it expected and whether
        # what it read was a `.col`. See `gone`.
        self._gone: dict[int, tuple[str, bool]] = {}
        # The closed segments retained, by start, as the facts read say: the
        # newest snapshot's manifest advanced by every fact after it. Set once
        # every event was read.
        self._manifest: dict[int, ManifestEntry] = {}
        # What there is to take: set by the end of the read, or by a refusal of
        # a log not created yet; None before, and once taken.
        self._whole: LogReader.Found | None = None
        self._begun: LogReader.Begun | None = None

    def recover(self) -> tuple[Snapshot, Iterator[Recorded[DomainEvent]]]:
        """The newest segment's snapshot, and the events the store replays (what
        `replay` gives from the first of `replay_starts()`), checked as read.

        Done here, before returning: the catalog's newest complete
        generation is read and checked (_open_catalog); a newest segment
        without a whole snapshot (a crash during a roll; it holds no events) is
        set aside, to be deleted, after making sure the segment before it has
        one; and the first replayed segment's snapshot is read (strictly, as a
        closed segment is), kept for `first_snapshot()`: the store seeds the
        scraping leaders from it before it replays (docs/adr/0034). A log
        that is not there yet, or whose creation a crash cut short, is
        LogNotCreated, for every caller: a start then takes what is there
        (`take_begun`) and creates it, any other reader says so.

        Which segments are replayed (docs/adr/0042, "The local start, step by
        step"): by default
        the hot tail alone, H and A, and each older one is checked against
        A's manifest, advanced by the hot tail's facts, by name, form and
        size, without being read (_check_files); its file is recovered only
        when something reads it (RetainedSegments.file). With `full_read`,
        every retained segment from the oldest: the oracle a local start is
        held to.

        Then, lazily: the catalog's definitions and drops below the first
        replayed segment, in LSN order, then each replayed segment's events,
        oldest first, all held to the rules of a series' life (Lineage).
        While the segments are read each is checked: its header names this
        log and its start, its records follow the frame, a closed one ends
        where the next begins, and its hash is the next one's PREV_HASH; the
        first one's PREV_HASH is the chain hash its own snapshot's manifest
        lists last (_predecessor). The scraping leader changes are held to the
        leaders replayed from the first snapshot (ScrapingSuccession), and every later
        replayed segment's snapshot is decoded in full and its scraping section
        and manifest compared with that replay. A compacted segment is read
        through its `.col` (expanded, its hashes checked) when it is
        replayed and has no `.seg`; once every segment was read, the
        SegmentCompacted facts, and the manifest for the segments not read,
        settle which form holds a segment that has a `.col` or is named by
        one (_settle_forms). The repairs (definitions and drops the catalog
        lacks appended, the torn tails cut, the catalog's other generations
        and a segment's form that doesn't hold it deleted) are the
        writer's, which takes them over with the log (`take_over`).
        """

        # The phases, each a closure or a stretch below: the files opened and the
        # newest snapshot found (_open); the segments the replay reads, and the
        # first one's head; the replay (_replay), which runs as the caller reads.
        def _starts(names: Iterable[str], suffix: str) -> set[int]:
            """The starts of the files in wal/ with this suffix."""
            return {
                int(name[len(SEGMENT_PREFIX) : -len(suffix)])
                for name in names
                if name.startswith(SEGMENT_PREFIX) and name.endswith(suffix)
            }

        def _col_records(file: RecordFile, start: int) -> list[tuple[int, int, bytes]]:
            """A `.col` that must be whole, read strict, its header checked.

            Strict, as a closed segment: nothing is written to a `.col` after
            its COL_END, so invalid bytes in one recovery keeps are damage, and
            a strict read is not synced (docs/adr/0039), so a start doesn't
            flush the drive once per `.col`.
            """
            records = list(file.recover(strict=True, cut=False))
            if not records:
                raise WALCorrupted(f"the .col of segment {start} is empty")
            self._segments.check_col_header(records[0], start)
            return records

        def _head(start: int, *, strict: bool) -> Snapshot | None:
            """A segment's snapshot, or None if the segment ends before its end."""
            with in_segment(start):
                file = self._segments.file(start)
                if self._segments.is_compacted(start):
                    # The segment's head is in its `.col` verbatim, after COL_HEADER
                    # (docs/adr/0040, "The `.col` is a record file"): read as a
                    # `.seg`'s, without expanding the rest. A `.col` is always read
                    # strict: it is whole, or refused.
                    reader = SegmentReader(_col_records(file, start)[1:])
                else:
                    # Not cut: the newest segment is read again by _replay, or deleted.
                    reader = SegmentReader(file.recover(strict=strict, cut=False))
                head = reader.read_head()
                if reader.header is not None:
                    # A partial segment too: one of another log is never deleted as ours.
                    self._segments.check_header(reader.header, start)
                if head is None:
                    return None
                snapshot = snapshot_codec.decode(head.snapshot)
                if snapshot.lsn != start:
                    raise WALCorrupted(f"segment {start} holds a snapshot of LSN {snapshot.lsn}")
                return snapshot

        def _open() -> OpenLog:
            """The log's files as the medium holds them, open: its catalog's entries,
            its audit and its newest snapshot, checked; LogNotCreated if a start has
            yet to create it."""
            names = self._medium.names()
            # A segment is a `.seg`, a `.col`, or both (a compaction not yet
            # settled): read from the `.seg` while there is one (docs/adr/0040,
            # "Recovery": both hold the same records, and only a fact read later
            # says which holds), through its `.col` otherwise. Which one holds is
            # settled once the whole log was read (_settle_forms).
            segs, cols = _starts(names, SEGMENT_SUFFIX), _starts(names, COL_SUFFIX)
            starts = sorted(segs | cols)
            # Only a closed segment is ever compacted: a newest one without a
            # `.seg` is damage. Before anything is opened (a `.col` opened as a
            # segment would be a new, empty one beside it).
            if starts and starts[-1] not in segs:
                raise WALCorrupted(f"the newest segment, {starts[-1]}, is compacted")
            generations = sorted(
                int(name[len(CATALOG_PREFIX) : -len(CATALOG_SUFFIX)])
                for name in names
                if name.startswith(CATALOG_PREFIX) and name.endswith(CATALOG_SUFFIX)
            )
            # Before opening one, which would create it: a refused log is left as found.
            if starts and not generations:
                raise WALCorrupted("segments without a catalog")
            # The audit is written right after the first catalog generation and
            # before the first segment, and never deleted (docs/adr/0031): with
            # segments it is there, and without a catalog it can't be.
            audited = AUDIT in names
            if starts and not audited:
                raise WALCorrupted("segments without an audit log")
            if audited and not generations:
                raise WALCorrupted("an audit log without a catalog")
            generation = (0, 0)
            stale: list[str] = []

            def _not_created(why: str, delete: Sequence[str] = ()) -> LogNotCreated:
                """The refusal of a log not created yet; what is there of it is noted for
                `take_begun`."""
                self._begun = LogReader.Begun(
                    self._log_id,
                    generation,
                    self._catalog,
                    self._audit,
                    tuple(delete),
                    tuple(stale),
                )
                return LogNotCreated(f"the log is not created yet: {why}")

            def _refuse_audit_of_another_log() -> None:
                """WALCorrupted if the audit holds anything, when the log is about to be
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
                    raise WALCorrupted("an audit log with entries but no segments")

            def _open_catalog() -> dict[int, SeriesDefined | CatalogDrop]:
                """Open the newest complete generation and return its entries, checked;
                LogNotCreated for a log that has none yet.

                docs/adr/0030. A generation is complete once its CATALOG_END is
                durable, as a segment's head is once its SNAPSHOT_END is. A newer
                one without it is a crash while it was written, and an older one a
                crash before the old file's delete: both are left for the writer to
                delete once every check has passed.
                """
                nonlocal generation, stale
                partial: list[tuple[int, list[tuple[int, int, bytes]]]] = []
                for lsn in reversed(generations):
                    file = self._medium.open(catalog_name(lsn))
                    # Not cut: the chosen one is the writer's to cut, the others to
                    # delete.
                    with closed_on_failure(file):
                        records = list(file.recover(cut=False))
                    if any(rtype == RecordType.CATALOG_END for _, rtype, _ in records[1:]):
                        # The log's from here on, so `close` closes it whatever the
                        # checks below refuse.
                        self._catalog = file
                        break
                    file.close()
                    partial.append((lsn, records))
                else:
                    # The first generation is written before the first segment and
                    # the audit (docs/adr/0031), so with either, or with a later
                    # generation, one was finished: without it the catalog was lost
                    # or damaged. Refused here, before a start is told to delete
                    # anything: the audit's checks come later, and a refusal must
                    # leave the log as found.
                    if starts or audited or list(generations) not in ([], [0]):
                        raise WALCorrupted("no complete catalog generation")
                    # A crash creating the log, before its first generation's end:
                    # nothing refers to it yet, so the log starts again, with a new id.
                    raise _not_created(
                        "no complete catalog generation", [catalog_name(g) for g in generations]
                    )
                header, catalog = read_generation(lsn, records)
                self._log_id = header.log_id
                # The stale older ones too, read only for their header: those are
                # deleted by the writer as well. Only the header, not to the
                # end: a non-strict recover() read whole syncs the file (a drive
                # flush), for a file about to be deleted. Options were
                # strict=True (no sync, but it still reads the whole file, and
                # refuses the start over damage in a file of which only the header
                # matters), or stopping after the first record (this). A
                # partial newer one, above, is still read to its end: only its end
                # says it has no CATALOG_END, and that sync happens once, on the
                # start after a crash in a compaction.
                held_heads = []
                for older in (g for g in generations if g < lsn):
                    with contextlib.closing(self._medium.open(catalog_name(older))) as held:
                        head = held.recover(cut=False)
                        held_heads.append((older, list(itertools.islice(head, 1))))
                        head.close()
                for other, begun in (*partial, *held_heads):
                    # As for a partial newest segment: one of another log is never
                    # deleted as ours. A crash before its header leaves no records.
                    if begun and decode_catalog_header(*begun[0][1:]).log_id != self._log_id:
                        raise WALCorrupted(f"catalog generation {other} belongs to another log")
                generation = (lsn, header.next_series_id)
                stale = [catalog_name(g) for g in generations if g != lsn]
                return catalog

            entries = _open_catalog()
            if audited:
                self._audit = AuditLog(self._medium.open(AUDIT))
                self._audit.recover(self._log_id)
                if starts and not self._audit.headed:
                    raise WALCorrupted("audit log without its header")
            # One by one, not a dict built and then kept: an open that fails leaves
            # those before it with the log, which closes them.
            self._segments = RetainedSegments(self._log_id)
            for s in starts:
                if s in segs:
                    self._segments.add(s, self._medium.open(segment_name(s), s))
                else:
                    self._segments.add(s, self._medium.open(compacted_name(s)), as_col=True)

            snapshot = _head(starts[-1], strict=False) if starts else None
            if starts and snapshot is None:
                # Checked before anything is deleted: the segment before it must
                # begin with a whole snapshot, or the only segment must be the
                # log's first with nothing cataloged (a crash creating the log).
                if len(starts) > 1:
                    snapshot = _head(starts[-2], strict=True)
                    if snapshot is None:
                        raise WALCorrupted(f"segment {starts[-2]} has no complete snapshot")
                elif starts[0] != 0 or entries:
                    raise WALCorrupted(f"the only segment, {starts[0]}, has no complete snapshot")
                else:
                    _refuse_audit_of_another_log()
                dropped = starts.pop()
                self._segments.remove(dropped)
                if not starts:
                    # The log's first segment, to be created again under the same
                    # name; nothing older to check first.
                    raise _not_created(
                        "segment 0 has no complete snapshot, "
                        "and nothing was ever acknowledged in it",
                        [segment_name(dropped)],
                    )
                # Deleted once every older segment has passed its checks and the
                # store its own (finish_recovery), before the other stale files: a
                # refused log is left as found, this file too. Only events would
                # make it matter, and it has none.
                stale.insert(0, segment_name(dropped))
            if snapshot is None or self._catalog is None or self._audit is None:
                if entries:
                    lsn = min(entries)
                    raise stray_entry(lsn, entries[lsn])
                _refuse_audit_of_another_log()
                raise _not_created("no segment")
            return OpenLog(
                self._log_id,
                generation,
                self._catalog,
                self._audit,
                self._segments,
                snapshot,
                entries,
                frozenset(cols & segs),
                tuple(stale),
            )

        opened = _open() if self._created is None else self._created
        snapshot = opened.snapshot
        # docs/adr/0042, "The local start, step by step": what the replay reads. A
        # local start reads the hot tail, H and A, and no older segment: start
        # time and memory no longer grow with the TTL, and once older
        # segments are cold (stage 2) a start fetches none of them. Of each
        # older segment it knows what A's snapshot lists (its manifest): its
        # newest sample time (what retention deletes by), its form, and, for
        # a `.col`, the fact that committed it. The files are checked against
        # that manifest, advanced by the hot tail's facts, at the end of the
        # replay (_check_files): name, form and size.
        #
        # What a local start no longer checks, and `verify` (the full read,
        # `full_read=True`) does: an older segment's records (its frames,
        # its chain hash, a `.col`'s physical hash), so one replaced by
        # another of the same size passes the start; the catalog against
        # the older segments (docs/adr/0042, "What a local start trusts");
        # and every older snapshot's scraping section and manifest against the
        # replay (docs/adr/0034). The hot tail's are checked as before.
        retained = self._segments.starts()
        self._replayed = retained if self._full_read else retained[-2:]
        unread = set(retained) - set(self._replayed)
        listed = {e.start: e for e in snapshot.manifest}
        trusted = {s: listed[s] for s in unread if s in listed}
        for start in unread:
            # None for a file the manifest doesn't list: refused at the end
            # of the replay, unless a fact in the active segment deleted it.
            entry = trusted.get(start)
            self._segments.leave_unread(start, None if entry is None else entry.newest_timestamp)
        # docs/adr/0034. The first replayed segment's snapshot too, now, before any
        # event: the store seeds the scraping leaders and each series' newest sample
        # from it before it replays, and _replay checks every leader change from it.
        # Strictly, as _replay reads a closed segment; only its head is read here.
        # In a local start that is H's: the leaders' seed is trusted as every other
        # snapshot field is (docs/adr/0042, "What a local start trusts"), and
        # `verify` checks it against the snapshots before it.
        first = self._replayed[0]
        if first == self._segments.active:
            first_snapshot = snapshot
        elif (head := _head(first, strict=True)) is None:
            raise WALCorrupted(f"segment {first} has no complete snapshot")
        else:
            first_snapshot = head
        self._first = first_snapshot

        def _replay() -> Iterator[Recorded[DomainEvent]]:
            """The events, each checked as it is read; then the log as a whole."""
            catalog, starts = opened.entries, self._replayed
            lineage = Lineage(*opened.generation)
            # `.col` files read whole, by segment: what _settle_forms goes by.
            found: dict[int, ColFound] = {}

            # The phases: the catalog below the first replayed segment; each segment's
            # records (`for number, start in enumerate(starts)`); the catalog and the
            # audit held against what was read; the forms settled (`_settle_forms`).
            def _caused(events: Sequence[Recorded[DomainEvent]]) -> None:
                """WALCorrupted for a scraping leader change its record doesn't follow with its
                sample: the next event, or the one after a SeriesDefined (docs/adr/0034).

                The store writes a change just before the events of the sample that
                caused it, in that sample's record, and the audit entry of the change
                carries that sample (docs/adr/0031). Recovery's catch-up takes it from
                there, so a change without it is damage. Options were the store
                refusing it at the end of replay (but the application doesn't know
                WALCorrupted, and it doesn't see records: a change at the end of one
                record would take the first sample of the next as its cause) or the
                log, which sees each record whole (this), before the store acts on any
                of it, as ScrapingSuccession does. For every change, not only those the audit
                lacks: a log we wrote never fails it, and damage is damage wherever.
                """
                for i, r in enumerate(events):
                    if not isinstance(r.event, ScrapingLeaderChanged):
                        continue
                    after = [type(e.event) for e in events[i + 1 : i + 3]]
                    if after[:1] != [SampleAppended] and after != [SeriesDefined, SampleAppended]:
                        raise WALCorrupted(
                            f"a scraping leader change at LSN {r.lsn} without its sample"
                        )

            def _segment_records(start: int, *, closed: bool) -> Iterator[tuple[int, int, bytes]]:
                """A segment's records for the replay: a `.seg`'s as read, a `.col`'s expanded.

                A `.col` only holds a segment with no `.seg` (docs/adr/0040,
                "Recovery"), so it is the only copy: read strict and whole, its
                physical and chain hashes checked by `expand`, which also holds it in
                memory whole (a known cost, docs/adr/0040, "Consequences"). What it
                verified to is noted for _settle_forms.
                """
                file = self._segments.file(start)
                if not self._segments.is_compacted(start):
                    return file.recover(strict=closed, cut=False)
                records = _col_records(file, start)
                logical = list(compacted.expand(records))
                found[start] = ColFound(compacted.end_hash(records[-1][2]))
                return iter(logical)

            def _predecessor() -> bytes:
                """What the PREV_HASH of segment `starts[0]`, the first one replayed, must be:
                the chain hash of the segment its own snapshot's manifest lists last, which
                the roll that began it closed (TenantLog.roll), or no hash for the
                log's first segment. WALCorrupted if the manifest names no such segment.

                Of the segment's own records, so it says nothing of the segment before
                (gone, or not read); what it adds is that a segment's header and its
                manifest agree, the anchor a local start's file checks rest on. Options
                were leaving the first segment's PREV_HASH unchecked (what every start
                did, docs/adr/0027) or this, which a log we wrote always passes.
                """
                if starts[0] == 0:
                    return NO_HASH
                last = first_snapshot.manifest[-1] if first_snapshot.manifest else None
                if last is None or last.end != starts[0]:
                    raise WALCorrupted(
                        f"segment {starts[0]}'s snapshot does not list the segment before it "
                        "as its manifest's last"
                    )
                return last.chain_hash

            def _agree(
                catalog: SeriesDefined | CatalogDrop, logged: SeriesDefined | SeriesDropped
            ) -> bool:
                """Whether a catalog entry says what the record at its LSN does.

                A drop by its series alone: the catalog keeps nothing else of it.
                """
                if isinstance(logged, SeriesDropped):
                    return (
                        isinstance(catalog, CatalogDrop) and catalog.series_ids == logged.series_ids
                    )
                return catalog == logged

            succession = ScrapingSuccession(first_snapshot, lineage)
            # Leading segments may be gone (retention deleted them), or not read
            # (a local start's older ones); their series are known from the
            # catalog alone. Every entry there is held to the same rules as the
            # segments' events (lineage), in one LSN order, but only definitions
            # of series still alive are yielded (defined_below).
            below = sorted(lsn for lsn in catalog if lsn < starts[0])
            for lsn in below:
                match catalog[lsn]:
                    case CatalogDrop(series_ids):
                        lineage.drop(lsn, series_ids)
                    case definition:
                        lineage.check(Recorded(lsn, definition))
            yield from defined_below((lsn, catalog[lsn]) for lsn in below)

            seen: set[int] = set()
            missing: list[tuple[int, SeriesDefined | SeriesDropped]] = []
            previous = _predecessor()
            # Segment compaction: the facts, and each segment's chain hash, for
            # _settle_forms once every segment was read.
            facts: list[Recorded[SegmentCompacted]] = []
            chains: dict[int, bytes] = {}
            # docs/adr/0042, "Every deletion is a fact before its file goes": the manifest as
            # the log stood at the point being read. It starts as the oldest
            # snapshot's; each fact advances it (advance, the live append's
            # rule); each closed segment adds its own entry, as the read found it;
            # and each later snapshot must name exactly it. So every snapshot's
            # manifest is checked against the log, as its scraping section is, and what
            # is left at the end is the active segment's, advanced by the facts
            # in it: the log's manifest from here on (`manifest`). `removed`: the
            # starts a RetentionForced in the segment being read removed; those
            # of the active segment may still have their file (_check_files).
            manifest = {e.start: e for e in first_snapshot.manifest}
            removed: list[int] = []
            reader: SegmentReader | None = None  # the last segment's, once read
            for number, start in enumerate(starts):
                # Whatever refuses the log while this segment is read names it:
                # its frames, its `.col`, the lineage, the leaders, the catalog.
                with in_segment(start):
                    closed = number + 1 < len(starts)
                    # Closed segments strictly: nobody writes to one after the roll,
                    # so only the active segment can have been torn by a crash.
                    # Invalid bytes in a closed one (a write to the wrong file, a bad
                    # restore, disk damage) are corruption, and the file is left as
                    # it is for whoever investigates.
                    # The active one's torn tail is cut only after every check below.
                    # A `.col`'s records are its segment's, expanded: through every
                    # check below exactly as a `.seg`'s.
                    reader = SegmentReader(_segment_records(start, closed=closed))
                    if (segment_head := reader.read_head()) is None:
                        raise WALCorrupted(f"segment {start} has no complete snapshot")
                    self._segments.check_header(segment_head.header, start)
                    # Like git's parent hashes: a segment glued in from a fork of
                    # this log, or replaced, doesn't hash to what its successor
                    # recorded. Detects; preventing two writers is a lease's job.
                    # The first one read too, against its own snapshot's manifest
                    # (_predecessor): its predecessor may be gone, or not read.
                    if segment_head.header.prev_hash != previous:
                        raise WALCorrupted(f"segment {start} does not follow the one before it")
                    if number:
                        # docs/adr/0034. Every later snapshot's scraping section against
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
                        head = snapshot_codec.decode(segment_head.snapshot)
                        succession.agree(start, head)
                        # Like the scraping section, against the replay up to it: a
                        # snapshot whose manifest is not its log's would become, once
                        # retention deletes what is before it, the one a start checks
                        # the files against, with nothing left to contradict it.
                        if head.manifest != tuple(manifest.values()):
                            raise WALCorrupted(
                                f"the manifest in segment {start}'s snapshot disagrees with the "
                                "log replayed up to it"
                            )
                    if not self._keeps_segs:
                        removed = []
                    for lsn, rtype, payload in reader.rest():
                        events = list(decode_record(lsn, rtype, payload))
                        for r in events:
                            lineage.check(r)
                            succession.check(r)
                            if isinstance(r.event, RetentionForced | SegmentCompacted):
                                if (refusal := manifest_refusal(manifest, r.event)) is not None:
                                    raise WALCorrupted(f"{refusal}, at LSN {r.lsn}")
                                advance(manifest, r.event)
                            if isinstance(r.event, RetentionForced):
                                removed.append(r.event.start)
                            if holds(r, SegmentCompacted):
                                facts.append(r)
                            if not isinstance(r.event, SeriesDefined | SeriesDropped):
                                continue
                            seen.add(r.lsn)
                            known = catalog.get(r.lsn)
                            if known is None:
                                missing.append((r.lsn, r.event))
                            elif not _agree(known, r.event):
                                raise WALCorrupted(f"catalog and segment disagree at LSN {r.lsn}")
                        # After each event's own checks: a change that contradicts
                        # the leaders is refused for that first.
                        _caused(events)
                        self._segments.saw(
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
                    # between): acknowledged data lost, so corruption. Where its
                    # records end, not its file: a `.col`'s file is its own size.
                    if closed and reader.end != starts[number + 1]:
                        raise WALCorrupted(
                            f"segment {start} ends at {reader.end}, not {starts[number + 1]}"
                        )
                    previous = chains[start] = reader.hash.digest()
                    if closed:
                        # Its entry as the roll that closed it wrote it, from what
                        # was just read: a `.seg`'s range, chain hash, newest time
                        # and size (a `.seg` holds exactly its records' bytes).
                        manifest[start] = snapshot_codec.seg_manifest_entry(
                            start, reader.end, previous, self._segments.newest_timestamp(start)
                        )
            # The catalog is written after the WAL, so it can't hold a definition
            # or a drop the retained log doesn't. If it does, one of them was damaged.
            for lsn, entry in catalog.items():
                if lsn >= starts[0] and lsn not in seen:
                    # Named by the segment that should hold it: the last that
                    # starts at or before it.
                    holder = max(s for s in starts if s <= lsn)
                    raise WALCorrupted(f"segment {holder}: {stray_entry(lsn, entry)}")
            # The audit is written after the WAL, so it can't name an LSN the
            # log doesn't hold (docs/adr/0031). If it does, the WAL lost
            # acknowledged records, or the audit is another log's history.
            audit = opened.audit
            if reader is None:  # pragma: no cover (`starts` holds the active segment at least)
                raise RuntimeError("no segment was replayed")
            if audit.last >= reader.end:
                raise WALCorrupted(
                    f"segment {starts[-1]}: audit leads the log: an entry of LSN "
                    f"{audit.last}, the log ends at {reader.end}"
                )

            # The last phase, once every segment was read: which form holds each
            # compacted segment, and the files held against the manifest.
            def _resolve_compacted(
                start: int, *, has_seg: bool, col: ColFound | None, fact: SegmentCompacted | None
            ) -> str:
                """Which form holds segment `start`: "seg" or "col"; WALCorrupted if neither may.

                docs/adr/0040, "Recovery": a durable SegmentCompacted says the `.col`
                holds, and then it must be there, whole and the one the fact names (its
                physical hash); without one, the `.seg` holds, and a `.col` without a
                `.seg` is what no crash of ours leaves (the `.seg` goes only after the
                fact). A log that keeps every `.seg` (`_keeps_segs`) is held by it.
                """
                if fact is None:
                    if not has_seg:
                        raise WALCorrupted(
                            f"segment {start} is only a .col, yet no fact says it was compacted"
                        )
                    return "seg"
                if col is None:
                    if self._keeps_segs and has_seg:
                        return "seg"
                    raise WALCorrupted(f"segment {start} was compacted, but its .col is missing")
                if col.physical_hash is None:
                    raise WALCorrupted(f"segment {start} was compacted, but its .col is unfinished")
                if col.physical_hash != fact.physical_hash:
                    raise WALCorrupted(
                        f"the .col of segment {start} is not the one compacted: "
                        "its hash is not the fact's"
                    )
                return "col"

            def _expected_file(entry: ManifestEntry) -> tuple[str, int]:
                """The name and size the medium must hold for a manifest entry: its `.col`
                once compacted, its `.seg` otherwise, at the entry's size; always the
                `.seg`, at its own size, in a log that keeps it (`_keeps_segs`)."""
                if self._keeps_segs:
                    return segment_name(entry.start), entry.end - entry.start
                name = compacted_name(entry.start) if entry.compacted else segment_name(entry.start)
                return name, entry.size

            def _check_files() -> None:
                """WALCorrupted, naming the segment and the check, unless the files are what
                the manifest says (docs/adr/0042, "Every deletion is a fact before its
                file goes").

                Every entry's file (_expected_file) is there at its size; and every
                closed segment on the medium is listed, but for `removed`: those a
                RetentionForced in the active segment removed, whose delete a crash
                cut short and the store's _delete_up_to completes. The other crash
                leftovers were settled before this: a `.col` no fact names and a `.seg`
                beside its committed `.col` (_settle_forms), a newest segment without
                a whole snapshot (recover); none of them is in `_segments` as a segment's
                form. Anything else extra or missing is not a crash of ours: a
                segment deleted without its fact (the front cut a chain of hashes
                can't see: the oldest file's PREV_HASH names the cut segment's hash
                as it names any deleted one's), or one put back.

                Called after the replay. With `full_read`, a retained entry's range,
                chain hash and newest time are the read's by construction (each was
                built from the read, and every later snapshot had to agree), and
                what is left to the files is presence and size; without the lock
                too (`verify`), a file it read whole and that is gone now goes to `gone`
                instead (_read_whole_beside_a_writer). A local start read
                only the hot tail, so for an older segment presence, form and size
                are all it checks: a segment replaced by another of the same size
                and form passes, and `verify` (the full read) catches it.
                """

                def _read_whole_beside_a_writer(start: int) -> bool:
                    """Whether this is `verify`'s read (full, no lock) and it opened, so read
                    whole, segment `start`: a file of it gone since is no damage to what
                    was read, and goes to `gone` rather than refused here.

                    docs/adr/0042, "`gregoreo verify`". A full read
                    opens every file before it reads any (recover) and checks the files
                    against its manifest only after the last record (_check_files);
                    beside `ingest`, retention and compaction delete files in between,
                    their facts written to the active segment, often after this read
                    passed it, or to a segment it never listed. Options were refusing
                    the pass and reading everything again (what this did: a pass longer
                    than the hour between two deletions never finished, and after three
                    `verify` said "corrupted log"), trusting any file that went (an
                    operator's `rm` would pass), or this: the pass stands, and the
                    caller holds each such file to the facts read again at the end.
                    Never for a start, which holds the directory's lock: nothing else
                    deletes under it, so a file gone is a file lost.
                    """
                    return not self._locked and self._full_read and start in self._segments

                names = set(self._medium.names())
                for entry in manifest.values():
                    name, size = _expected_file(entry)
                    if name not in names and _read_whole_beside_a_writer(entry.start):
                        self._gone[entry.start] = (name, self._segments.is_compacted(entry.start))
                        continue
                    if name not in names or self._medium.size(name) != size:
                        raise WALCorrupted(
                            f"segment {entry.start}: the manifest lists {name} of {size} bytes, "
                            "which the medium doesn't hold"
                        )
                *closed, active = self._segments.starts()
                # The active segment is in no manifest, so the loop above never looks
                # for it; a start holds the lock, and nothing removes it. `verify`
                # read it whole and may find it gone: noted as any other segment it
                # read, and held to the log as it is now by the caller, which no fact
                # can satisfy while the log still ends there (_went). Options were
                # not looking (what this did: the active segment rm'ed after the
                # pass read it, its last records lost, and `verify` said all was
                # well) or this.
                name = segment_name(active)
                if _read_whole_beside_a_writer(active) and name not in names:
                    self._gone[active] = (name, False)
                for start in closed:
                    if start not in manifest and start not in removed:
                        raise WALCorrupted(
                            f"segment {start} is on the medium, yet the manifest doesn't list it "
                            "and no fact in the active segment deletes it"
                        )

            def _settle_forms() -> dict[int, SegmentCompacted]:
                """Settle which form holds each segment with a `.col` or named by a fact,
                and leave the other for finish_recovery to delete; the fact naming each
                retained segment, by start. WALCorrupted if neither form may hold it.

                After the whole log was read (docs/adr/0040, "Recovery"): a
                SegmentCompacted lives in a newer segment than the one it names, so a
                segment's form can only be settled once every fact was met. Before any
                repair: a refusal here leaves the log as found.
                """
                retained = self._segments.starts()
                # A fact naming a segment twice, or with another end, was refused as
                # it was read (manifest_refusal): each names a retained segment once.
                named: dict[int, SegmentCompacted] = {}
                # A local start's segments older than H: the fact that compacted one
                # lies in a segment it didn't read, and the manifest it trusts says
                # what that fact said (advance: start, end, physical hash, size).
                # Those of the hot tail's facts come after, and say the same or
                # more (a compaction committed since).
                for entry in trusted.values():
                    # Compacted: its hash is there (ManifestEntry's rule), said so to the types.
                    if entry.physical_hash is not None:
                        named[entry.start] = SegmentCompacted(
                            entry.start, entry.end, entry.physical_hash, entry.size
                        )
                for r in facts:
                    # Its segment deleted since, by retention: history, as the
                    # RetentionForced of a deleted segment is.
                    if r.event.start < retained[0]:
                        continue
                    named[r.event.start] = r.event
                segs = {s for s in retained if not self._segments.is_compacted(s)}
                # A `.col` alone, not read: trusted to be the one its fact names, by
                # name and form here and by size in _check_files; its records are
                # `verify`'s to check. Without a fact it is refused, as one read is.
                unread_cols = {s for s in retained if s not in segs and self._segments.is_unread(s)}
                # And a `.col` beside an unread `.seg` is compared with the chain hash
                # the manifest lists for it (_read_beside), not with one read.
                known_chains = {**{s: e.chain_hash for s, e in trusted.items()}, **chains}
                # `verify` beside `ingest`: a `.col` committed after the listing, its
                # fact read by this pass (in the active segment, read last). The
                # `.seg` was read whole through the handle opened before it went;
                # the `.col` is read now, late, as one beside its `.seg` is, so the
                # fact is held to a file and not taken on its word. A start never
                # meets it (it holds the lock, nothing commits under it). Options
                # were refusing (every compaction during a pass then failed it) or
                # trusting the fact unread (the `.col` would go unchecked until the
                # next verify), or this. Gone by now too (retention, right after):
                # refused below as missing, and the caller's retry rule sees the
                # log moved.
                late: set[int] = set()
                if not self._locked:
                    listed_now = set(self._medium.names())
                    late = {
                        start
                        for start in named
                        if start in segs
                        and start not in opened.beside
                        and start not in found
                        and compacted_name(start) in listed_now
                    }
                for start in sorted({*named, *found, *opened.beside, *unread_cols}):
                    fact = named.get(start)
                    col, file = found.get(start), None
                    if start in unread_cols and fact is not None:
                        col = ColFound(fact.physical_hash)
                    if start in opened.beside or start in late:
                        col, file = _read_beside(start, fact, known_chains.get(start))
                    with contextlib.nullcontext() if file is None else closed_on_failure(file):
                        form = _resolve_compacted(start, has_seg=start in segs, col=col, fact=fact)
                    if form == "col" and file is not None:
                        # Read whole by _read_beside, so recovered: no longer unread.
                        self._segments.hold_by_col(start, file)
                        stale.append(segment_name(start))
                    elif form == "seg" and file is not None:
                        file.close()
                        stale.append(compacted_name(start))
                return named

            def _read_beside(
                start: int, fact: SegmentCompacted | None, chain: bytes | None
            ) -> tuple[ColFound, RecordFile]:
                """What a `.col` beside its `.seg` is, and its file, open.

                With no fact naming it, it goes whatever it holds, so only its header
                is read: whose it is (another log's is refused, never deleted). Not
                to its end, as a stale catalog generation isn't (_open_catalog): a
                non-strict read to the end syncs the file, for a file about to go.
                A crash before its header leaves no record of it, and it is ours.

                With a fact, it is about to be the only copy: read whole and strict,
                expanded (its physical and chain hashes checked), and its chain hash
                compared with the `.seg`'s, just read: a `.col` hashing to its fact
                but of other records is not this segment.
                """
                file = self._medium.open(compacted_name(start))
                # Refused: the handle goes with the refusal, not left open for
                # the process (or the test) that recovers again.
                with closed_on_failure(file):
                    return _what_is_beside(file, start, fact, chain), file

            def _what_is_beside(
                file: RecordFile, start: int, fact: SegmentCompacted | None, chain: bytes | None
            ) -> ColFound:
                if fact is None:
                    records = file.recover(cut=False)
                    head = list(itertools.islice(records, 1))
                    records.close()
                    if head:
                        self._segments.check_col_header(head[0], start)
                    return ColFound(None)
                whole = _col_records(file, start)
                if not compacted.is_complete(whole):
                    return ColFound(None)
                list(compacted.expand(whole))
                if compacted.read_header(whole[0]).chain_hash != chain:
                    raise WALCorrupted(f"the .col of segment {start} is not the segment beside it")
                return ColFound(compacted.end_hash(whole[-1][2]))

            stale = list(opened.stale)
            compactions = _settle_forms()
            # What a local start knows of the segments it didn't read: the
            # manifest it started from, H's, advanced through the hot tail and
            # held equal to A's snapshot's at A (above), so the files are
            # checked against the log's own record of them.
            _check_files()
            self._manifest, self._replayed_to = manifest, reader.end
            # Every check of the log passed; its repairs wait for the store's
            # (finish_recovery), which may still refuse it. The next series ID is
            # the larger of two: the header's counts IDs compacted away, which no
            # entry holds any more; the lineage's counts definitions written
            # since the header, which it doesn't.
            self._whole = LogReader.Found(
                segments=self._segments,
                catalog=opened.catalog,
                cataloged=set(catalog),
                drops={
                    lsn: entry.series_ids
                    for lsn, entry in catalog.items()
                    if isinstance(entry, CatalogDrop)
                },
                generation=opened.generation,
                audit=audit,
                log_id=self._log_id,
                hash=reader.hash,
                events_start=reader.events_start,
                manifest=manifest,
                compactions=compactions,
                uncataloged=missing,
                next_series_id=max(lineage.next_id, opened.generation[1]),
                stale=tuple(stale),
            )

        return snapshot, _replay()

    def take_over(self) -> LogReader.Found:
        """Give the log to its writer, once every event was read: from now on the
        files are the taker's to close, and this reader answers only what it
        read (`first_snapshot`, `replay_starts`, `replayed_to`, `gone`).
        RuntimeError before the read is whole (a refused one never is), or a
        second time."""
        if (found := self._whole) is None:
            raise RuntimeError("read every recovered event before taking the log over, once")
        self._whole = None
        self._forget_files()
        return found

    def take_begun(self) -> LogReader.Begun:
        """Give what a start cut short left of a log not created yet, once `recover`
        raised LogNotCreated: the taker creates the log, and closes the files.
        RuntimeError if there was no such refusal, or a second time."""
        if (begun := self._begun) is None:
            raise RuntimeError("no log begun was found to take, or it was taken")
        self._begun = None
        self._forget_files()
        return begun

    def _forget_files(self) -> None:
        """The files have another owner, and with them the state that changes."""
        self._segments, self._catalog, self._audit = RetainedSegments(b""), None, None
        self._manifest = {}

    @property
    def log_id(self) -> bytes:
        """Which log this is (LOG_ID_SIZE bytes, in every header); once recovered."""
        return self._log_id

    def gone(self) -> dict[int, tuple[str, bool]]:
        """Once a full read without the lock was read whole: each segment it read whose
        file went after it was opened, by start: the name the manifest it ended
        with expects, and whether what it read was the segment's `.col`.

        Not refused here: the read checked every record of it (a file opened
        stays readable after its name goes), so the log lost nothing it read.
        Whether a fact explains the deletion is for the caller to ask the log
        as it is now (`verify_log`, which reads the manifest again): the facts
        that explain it may lie past what this read reached.
        """
        return dict(self._gone)

    def first_snapshot(self) -> Snapshot:
        """Once recover was called: the first replayed segment's snapshot, H's in a
        local start, the oldest retained segment's with `full_read`."""
        if self._first is None:
            raise RuntimeError("recover first")
        return self._first

    def catalog_entries(self) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
        """Once recover was called: every entry the catalog's generation holds,
        (LSN, definition or drop), in LSN order, the dropped series' included.

        For a reader that selects series by their labels at an LSN of its own
        (query/application/chart.py, `series_selected`): a series dropped and
        written again has two definitions of the same labels, and an old
        episode means the first. Not `replay`, which gives only the series
        alive below the first segment it replays (defined_below). The catalog keeps
        a dropped series' definition until its drop's segment is gone
        (docs/adr/0030), as long as any sample of it is retained. As recovery
        read it: it may lag the WAL by the last write (the WAL is written
        first), so a reader adds the replay's own definitions and drops.
        Ready before the replay is read: the catalog is opened by `recover`
        itself, so a reader can know which series it wants as it drains.
        """
        if self._catalog is None:
            raise RuntimeError("recover first")
        return generation_entries(self._catalog.read())

    def snapshot_of(self, start: int) -> Snapshot:
        """Once recover was called: retained segment `start`'s snapshot
        (RetainedSegments.snapshot_of)."""
        if self._first is None:
            raise RuntimeError("recover first")
        return self._segments.snapshot_of(start)

    def replay_starts(self) -> list[int]:
        """Once recover was called: the starts of the segments the store's replay
        crosses, oldest first: [H, A] in a local start ([A] with no closed
        segment), every retained one with `full_read`. The first is
        `first_snapshot()`'s, and where `replay` starts."""
        if self._first is None:
            raise RuntimeError("recover first")
        return list(self._replayed)

    def replayed_to(self) -> int:
        """Once recover's events were read whole: the LSN just past the last valid
        record, a torn tail not counted (finish_recovery cuts it, which a
        reader never does)."""
        if self._replayed_to is None:
            raise RuntimeError("read every recovered event first")
        return self._replayed_to

    def segments(self) -> list[SegmentInfo]:
        """Retained segments, oldest first; the last one is active."""
        return self._segments.infos()

    def manifest(self) -> tuple[ManifestEntry, ...]:
        """Once every event was read: the closed segments retained, oldest first, as
        the facts say (TenantLog.manifest)."""
        return tuple(self._manifest.values())

    def segment_series(
        self, start: int, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """The samples of `series_ids` in [start_ts, end_ts) in one retained segment
        (RetainedSegments.segment_series)."""
        return self._segments.segment_series(start, series_ids, start_ts, end_ts)

    def close(self) -> None:
        """Close every file still this reader's; a second close is nothing."""
        self._segments.close()
        if self._catalog is not None:
            self._catalog.close()
        if self._audit is not None:
            self._audit.close()
