"""A shard's log opened: the files found on the medium and held open (`OpenLog`),
or the refusal of a log that is not there yet (`LogNotCreated`).

The first phase of every read (docs/adr/0042); the replay over these files is
log_reader.py's. Nothing here cuts, writes or deletes a file, nor creates one, if
beside a writer the medium is read-only: `Medium.open` creates a file that is not
there, such as one deleted since it was listed.
"""

import contextlib
import itertools
from collections.abc import Sequence
from dataclasses import dataclass, field

from gregoreo.facts.domain import SeriesDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.catalog import (
    CATALOG_PREFIX,
    CATALOG_SUFFIX,
    CatalogDrop,
    catalog_name,
    decode_catalog_header,
    read_generation,
    stray_entry,
)
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import Medium, RecordFile, closed_on_failure
from gregoreo.facts.infrastructure.segments import (
    COL_SUFFIX,
    SEGMENT_PREFIX,
    SEGMENT_SUFFIX,
    RetainedSegments,
    compacted_name,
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


@dataclass
class OpenLog:
    """A log's files, held open: found on the medium (`open`), or those of a log a
    start has just created.

    The second is given to the reader (`LogReader(medium, created)`): the log
    created is then read back and checked by the one replay, through the
    files the start wrote, like any other. Options were a second path for it
    in the writer (its own first snapshot, starts and end, kept in step with
    the reader's), a reader that opens the medium again (each file opened and
    read twice at the first start) or this.

    Mutable, and there before its first file is: each file is held here as
    soon as it is opened, so its one owner, who closes it with `close`, closes
    every file whatever refused the log or failed half way. Options were a
    function that returns the files whole (it would close them itself on a
    failure, and LogNotCreated, whose files a start goes on from, would have
    to carry them open) or this.

    `generation`: the catalog's current one, its LSN and the next series ID its
    header gives. `snapshot`: of a log just created, else None (`open` returns
    the newest). `entries`: what the catalog holds, by LSN. `both_forms`:
    the segments with a `.col` beside their `.seg`. `delete`: of a log not created
    yet, the files its creation begins by deleting. `stale`: the files to
    delete once nothing can refuse the log any more. `unfinished`: the start of
    the newest segment, set aside for want of a whole snapshot, if there is one.
    """

    medium: Medium
    log_id: bytes = b""
    generation: tuple[int, int] = (0, 0)
    catalog: RecordFile | None = None
    audit: AuditLog | None = None
    segments: RetainedSegments = field(default_factory=lambda: RetainedSegments(b""))
    snapshot: Snapshot | None = None
    entries: dict[int, SeriesDefined | CatalogDrop] = field(default_factory=dict)
    both_forms: frozenset[int] = frozenset()
    delete: list[str] = field(default_factory=list)
    stale: list[str] = field(default_factory=list)
    unfinished: int | None = None

    def open(self) -> Snapshot:
        """Open the log's files as the medium holds them: its catalog's entries, its
        audit and its newest snapshot, returned, checked; LogNotCreated if a
        start has yet to create it."""

        names = self.medium.names()

        def _starts(suffix: str) -> set[int]:
            """The starts of the files in wal/ with this suffix."""
            return {
                int(name[len(SEGMENT_PREFIX) : -len(suffix)])
                for name in names
                if name.startswith(SEGMENT_PREFIX) and name.endswith(suffix)
            }

        # A segment is a `.seg`, a `.col`, or both (a compaction not yet
        # settled): read from the `.seg` while there is one (docs/adr/0040,
        # "Recovery": both hold the same records, and only a fact read later
        # says which holds), through its `.col` otherwise. Which one holds is
        # settled once the whole log was read (FilesCheck.settle_forms).
        segs, cols = _starts(SEGMENT_SUFFIX), _starts(COL_SUFFIX)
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

        def _not_created(why: str, delete: Sequence[str] = ()) -> LogNotCreated:
            """The refusal of a log not created yet; `delete`: what its creation deletes first.

            WALCorrupted instead, before anything is deleted, if a later catalog
            generation is there, finished or not (docs/adr/0078): a creation
            writes generation 0 only, and a later one is begun only by a log that
            has segments. So they were lost, and that file may be all that says so.
            Asked here, where every way to "not created" passes, whichever
            generation is the current one. Options were asking only for the
            current one (a later one cut short would then be deleted as a crash's
            leftover, and the loss with it) or this."""
            if generations and generations[-1] != 0:
                raise WALCorrupted(
                    f"catalog generation {generations[-1]} without a segment that has a "
                    "whole snapshot: the log it was written for lost its segments"
                )
            self.delete = list(delete)
            return LogNotCreated(f"the log is not created yet: {why}")

        def _refuse_audit_of_another_log() -> None:
            """WALCorrupted if the audit holds anything, when the log is about to be
            created (again): its first segment begun, the audit's header written.

            The audit's first entry comes only after the first segment's
            snapshot is durable, so an audit with an entry, or a write begun,
            beside no begun segment describes a log that is gone. Checked here,
            before the log is created, and not by the replay's "audit leads the
            log" (as first written): that came after segment 0 was created,
            and an audit whose entries happened to fall below the new
            segment's end would pass it, so a refused start changed the medium
            and a wrong audit could be accepted.
            """
            if self.audit is not None and not self.audit.empty:
                raise WALCorrupted("an audit log with entries but no segments")

        def _open_catalog() -> None:
            """Open the newest complete generation, its entries checked;
            LogNotCreated for a log that has none yet.

            docs/adr/0030. A generation is complete once its CATALOG_END is
            durable, as a segment's head is once its SNAPSHOT_END is. A newer
            one without it is a crash while it was written, and an older one a
            crash before the old file's delete: both are left for the writer to
            delete once every check has passed.
            """
            partial: list[tuple[int, list[tuple[int, int, bytes]]]] = []
            for lsn in reversed(generations):
                file = self.medium.open(catalog_name(lsn))
                # Not cut: the chosen one is the writer's to cut, the others to
                # delete.
                with closed_on_failure(file):
                    records = list(file.recover(cut=False))
                if any(rtype == RecordType.CATALOG_END for _, rtype, _ in records[1:]):
                    # The log's from here on, so `close` closes it whatever the
                    # checks below refuse.
                    self.catalog = file
                    break
                file.close()
                partial.append((lsn, records))
            else:
                # The first generation is written before the audit and the first
                # segment (docs/adr/0031), so with an audit (a segment without
                # one is refused above), or with a later generation, one was
                # finished: without it the catalog was lost or damaged. Refused
                # here, before a start is told to delete anything: the audit's
                # checks come later, and a refusal must leave the log as found.
                if audited or list(generations) not in ([], [0]):
                    raise WALCorrupted("no complete catalog generation")
                # A crash creating the log, before its first generation's end:
                # nothing refers to it yet, so the log starts again, with a new id.
                raise _not_created(
                    "no complete catalog generation", [catalog_name(g) for g in generations]
                )
            header, self.entries = read_generation(lsn, records)
            self.log_id = header.log_id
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
                with contextlib.closing(self.medium.open(catalog_name(older))) as held:
                    head = held.recover(cut=False)
                    held_heads.append((older, list(itertools.islice(head, 1))))
                    # The read left early ends here, before its file is closed.
                    # CPython would end it soon after anyway, when it drops the
                    # generator; an interpreter that collects later would not.
                    head.close()
            for other, begun in (*partial, *held_heads):
                # As for a partial newest segment: one of another log is never
                # deleted as ours. A crash before its header leaves no records.
                if begun and decode_catalog_header(*begun[0][1:]).log_id != self.log_id:
                    raise WALCorrupted(f"catalog generation {other} belongs to another log")
            self.generation = (lsn, header.next_series_id)
            self.stale = [catalog_name(g) for g in generations if g != lsn]

        _open_catalog()
        if audited:
            self.audit = AuditLog(self.medium.open(AUDIT))
            self.audit.recover(self.log_id)
            if starts and not self.audit.headed:
                raise WALCorrupted("audit log without its header")
        # One by one, not a dict built and then kept: an open that fails leaves
        # those before it with the log, which closes them.
        self.segments = RetainedSegments(self.log_id)
        for s in starts:
            if s in segs:
                self.segments.add(s, self.medium.open(segment_name(s), s))
            else:
                self.segments.add(s, self.medium.open(compacted_name(s)), as_col=True)

        snapshot = self.segments.recover_head(starts[-1], strict=False) if starts else None
        if starts and snapshot is None:
            # Checked before anything is deleted: the segment before it must
            # begin with a whole snapshot, or the only segment must be the
            # log's first with nothing cataloged (a crash creating the log).
            if len(starts) > 1:
                snapshot = self.segments.recover_head(starts[-2], strict=True)
                if snapshot is None:
                    raise WALCorrupted(f"segment {starts[-2]} has no complete snapshot")
            elif starts[0] != 0 or self.entries:
                raise WALCorrupted(f"the only segment, {starts[0]}, has no complete snapshot")
            else:
                _refuse_audit_of_another_log()
            dropped = starts.pop()
            self.segments.remove(dropped)
            if not starts:
                # The log's first segment, to be created again under the same
                # name; nothing older to check first.
                raise _not_created(
                    "segment 0 has no complete snapshot, and nothing was ever acknowledged in it",
                    [segment_name(dropped)],
                )
            # Deleted once every older segment has passed its checks and the
            # store its own (finish_recovery), before the other stale files: a
            # refused log is left as found, this file too. Only events would
            # make it matter, and it has none.
            # Its name still says where the one before it must end: held to that
            # once that one was read (FilesCheck.check_files).
            self.stale.insert(0, segment_name(dropped))
            self.unfinished = dropped
        if snapshot is None:
            if self.entries:
                lsn = min(self.entries)
                raise stray_entry(lsn, self.entries[lsn])
            _refuse_audit_of_another_log()
            raise _not_created("no segment")
        self.both_forms = frozenset(cols & segs)
        return snapshot

    def opened(self) -> tuple[RecordFile, AuditLog]:
        """The catalog and the audit; RuntimeError before they are open."""
        if self.catalog is None or self.audit is None:
            raise RuntimeError("recover first")
        return self.catalog, self.audit

    def close(self) -> None:
        """Close every file held; a second close is nothing."""
        self.segments.close()
        if self.catalog is not None:
            self.catalog.close()
        if self.audit is not None:
            self.audit.close()
