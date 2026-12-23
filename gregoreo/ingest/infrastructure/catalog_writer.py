"""The series catalog as `ingest` changes it (docs/adr/0025, docs/adr/0030):
`CatalogWriter`, and `write_generation`, which writes a whole one.

The catalog's file and what it holds, no more. What needs the whole log stays with
the log (`LogWriter`): the WAL written before the catalog, which segment is the
oldest retained, and when the log may be written at all.
"""

import hashlib
from collections.abc import Iterable, Iterator, Sequence

from gregoreo.facts.domain import SeriesDefined, SeriesDropped, SeriesId
from gregoreo.facts.infrastructure.catalog import (
    CatalogDrop,
    CatalogHeader,
    catalog_name,
    catalog_records,
    definition_payloads,
    encode_catalog_drops,
    encode_catalog_end,
    encode_catalog_header,
    generation_entries,
)
from gregoreo.facts.infrastructure.event_log import RecordType, hash_record
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium, RecordFile, closed_on_failure


def write_generation(
    medium: Medium,
    log_id: bytes,
    lsn: int,
    next_series_id: int,
    entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
) -> RecordFile:
    """A whole generation, each record synced: header, base, then its end."""
    file = medium.open(catalog_name(lsn))
    with closed_on_failure(file):
        list(file.recover())  # a new file: no records; sets its end
        header = CatalogHeader(log_id, next_series_id)
        file.append(RecordType.CATALOG_HEADER, encode_catalog_header(header))
        hasher, count = hashlib.sha256(), 0
        for rtype, payload in catalog_records(entries):
            hash_record(hasher, file.append(rtype, payload), rtype, payload)
            count += 1
        file.append(RecordType.CATALOG_END, encode_catalog_end(count, hasher.digest()))
    return file


class CatalogWriter:
    """The catalog's current generation, open: every series definition, with the LSN of
    its WAL record, and every drop of series (docs/adr/0030), with the LSN of its
    SERIES_DROPPED record.

    `lsn in catalog`: whether it holds the definition or drop recorded there.
    `next_series_id`: no new series may get an ID below it.
    """

    def __init__(self, medium: Medium, found: LogReader.Found) -> None:
        """The catalog a whole read `found`; its file is this object's to close."""
        self._medium = medium
        self._log_id = found.log_id
        self._file = found.catalog
        # The current generation's LSN, which names its file.
        self._lsn = found.generation[0]
        # WAL LSNs of the definitions and drops the catalog holds (one set:
        # an LSN is one record's or one entry's, never both). One int per
        # series ever defined, the same order of memory as the registry
        # itself; enough to reconcile and to check a deletion without
        # rereading the catalog file.
        self._cataloged = found.cataloged
        # The catalog's drop entries: DROP_LSN -> the series named. What
        # compaction looks at, at every retention pass, to know without
        # reading the catalog whether any definition can leave; one entry
        # per drop record until its definitions leave with it.
        self._drops = found.drops
        # One above every series ID recovery met, dropped or not: the
        # catalog's definitions of series whose drop aged out are met but
        # not replayed, so the registry can't count them itself.
        self.next_series_id = found.next_series_id

    def __contains__(self, lsn: int) -> bool:
        return lsn in self._cataloged

    def read(self) -> Iterator[tuple[int, int, bytes]]:
        """The current generation's records."""
        return self._file.read()

    def add_definitions(self, entries: Sequence[tuple[int, bytes]]) -> None:
        """Append one WAL record's definitions, (LSN, encoded definition) each."""
        # Each catalog record synced before the next, as with every
        # multi-record write.
        for definitions in definition_payloads(entries):
            self._file.append(RecordType.DEFINITIONS, definitions)
        self._cataloged.update(lsn for lsn, _ in entries)

    def add_drop(self, lsn: int, series_ids: Sequence[SeriesId]) -> None:
        """Append the drop that the SERIES_DROPPED record at `lsn` holds."""
        self._file.append(RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, series_ids))
        self._cataloged.add(lsn)
        self._drops[lsn] = tuple(series_ids)

    def cut_tail(self) -> None:
        """Cut the torn tail a crash left, before anything is appended after it."""
        self._file.cut_tail()

    def repair(self, missing: Iterable[tuple[int, SeriesDefined | SeriesDropped]]) -> None:
        """Append what the catalog lacks, in LSN order: runs of definitions as
        DEFINITIONS records, each drop as its own CATALOG_DROPS record."""
        entries = [
            (lsn, CatalogDrop(e.series_ids) if isinstance(e, SeriesDropped) else e)
            for lsn, e in missing
        ]
        for rtype, payload in catalog_records(entries):
            self._file.append(rtype, payload)
        self._cataloged.update(lsn for lsn, _ in entries)
        self._drops.update((lsn, e.series_ids) for lsn, e in entries if isinstance(e, CatalogDrop))

    def compact(self, first: int, lsn: int, next_series_id: int) -> bool:
        """Write the next generation, named by `lsn`, the log's end, without the series
        that can leave now that the oldest retained segment starts at `first`;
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
        leaving = {drop for drop in self._drops if drop < first}
        if not leaving:
            return False
        gone = {series_id for drop in leaving for series_id in self._drops[drop]}
        entries = generation_entries(self._file.read())
        held = [e.series_id for _, e in entries if isinstance(e, SeriesDefined)]
        if next_series_id <= max(held, default=-1):
            raise ValueError(f"next series ID {next_series_id}, yet series {max(held)} exist")
        kept = [
            (entry_lsn, entry)
            for entry_lsn, entry in entries
            if entry_lsn not in leaving
            and not (isinstance(entry, SeriesDefined) and entry.series_id in gone)
        ]
        # A generation is named by the log's end when it is written, so a
        # second compaction with nothing logged since would write into the
        # file it replaces, and a crash there would leave no whole catalog.
        # The store never does that (a compaction follows a roll, which
        # logs a snapshot); a caller that does is a bug, stopped before
        # anything is written. Options were naming generations by a
        # counter (a second name to keep in step with the log's LSNs, which
        # recovery orders by) or this.
        if lsn == self._lsn:
            raise RuntimeError(f"a generation at LSN {lsn} is the current one")
        file = write_generation(self._medium, self._log_id, lsn, next_series_id, kept)
        # Switched before the old file's delete: the new generation is the
        # catalog from the moment its end is durable, so a delete that
        # fails (an I/O error, not a crash) leaves a stale file for the next
        # recovery, never a log still appending to the file it was deleting.
        # The next series ID rises with it, before the delete too: it is in the
        # new generation's header already.
        old, old_name = self._file, catalog_name(self._lsn)
        self._file, self._lsn = file, lsn
        self._cataloged = {entry_lsn for entry_lsn, _ in kept}
        for drop in leaving:
            del self._drops[drop]
        self.next_series_id = max(self.next_series_id, next_series_id)
        old.close()
        self._medium.delete(old_name)
        return True

    def close(self) -> None:
        self._file.close()
