"""One segment's compaction (docs/adr/0040): its `.col` being written, `Compaction`.

Its file and what was written to it, and whether a SegmentCompacted commits exactly
that (`Compaction.commit_refusal`). What needs the whole log stays with the log (`LogWriter`):
which segment is compactable, whether the manifest allows the fact, and when the log
may be written at all.
"""

import hashlib
from collections.abc import Sequence

from gregoreo.facts.domain import CompactionFailed, SegmentCompacted
from gregoreo.facts.domain.snapshot import ManifestEntry
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.event_log import RecordType, hash_record
from gregoreo.facts.infrastructure.medium import Medium, closed_on_failure
from gregoreo.facts.infrastructure.segments import (
    RetainedSegments,
    compacted_name,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted


class Compaction:
    """The `.col` of segment `start` being written: made empty beside its `.seg`, then
    `write`, `seal`, and `retire` or `abort`. One object per job.

    `sealed`: the physical hash, once seal checked it; `size`: the bytes
    appended so far, as the medium counts them (each record's header and
    payload), what its SegmentCompacted says.
    """

    def __init__(self, medium: Medium, start: int) -> None:
        """Create the file; RuntimeError, opening nothing, if it is there already."""
        # Holds by construction: recovery deletes every `.col` no fact names,
        # one job is open at a time, and an abort or a delete removes its
        # file. Checked anyway, before the file is opened: a `.col` already
        # there would get the builder's records after whatever it holds, and
        # its seal checks only the records this job appended. RuntimeError,
        # not WALCorrupted, as for delete_segment's guards: the file is not
        # known to be damaged, this code is wrong. Options were opening it
        # and checking it holds no record (a recover, which on a disk may
        # cut a torn tail: a change to a file this code can't account for)
        # or this, a listing.
        name = compacted_name(start)
        if name in medium.names():
            raise RuntimeError(f"{name} already holds something; no job may write to it")
        self.start = start
        self.sealed: bytes | None = None
        self.size = 0
        self._medium = medium
        self._file = medium.open(name)
        with closed_on_failure(self._file):
            list(self._file.recover())  # a new file: no records; sets its end
        # The physical hash of the records appended so far, kept as they are
        # written, as the active segment's chain hash is.
        self._hash = hashlib.sha256()
        # The COL_END payload once appended.
        self._end: bytes | None = None
        # The first record appended, (offset, type, payload): its COL_HEADER if
        # the builder's records are right.
        self._first: tuple[int, int, bytes] | None = None

    def write(self, records: Sequence[tuple[int, bytes]]) -> None:
        """Append (type, payload) records, as the builder made them.

        In slices, between batches, so no batch waits behind a whole
        segment's writes (docs/adr/0040, "Who builds, who writes, who
        commits"). Nothing after
        COL_END: ValueError, before anything of the slice is written.

        Each append is synced, as every append on the medium is (one sync
        per record, docs/adr/0003): the medium has no unsynced append, and
        the `.col` is a record file so as to need no new medium capability
        (docs/adr/0040). Options were an
        unsynced append plus one sync at the seal (a capability both media,
        FileOps and the sweeps would have to model) or this, which costs a
        sync per `.col` record: 13 to 14 for an 8 MiB segment of real data
        (about 46 at the 64 MiB default, extrapolated), between batches
        (docs/adr/0040, "Measurements").
        """
        if self._end is not None or any(t == RecordType.COL_END for t, _ in records[:-1]):
            raise ValueError(f"records after the end of segment {self.start}'s .col")
        for rtype, payload in records:
            offset = self._file.append(rtype, payload)
            self.size += HEADER_SIZE + len(payload)
            if self._first is None:
                self._first = (offset, rtype, payload)
            # The physical hash over every record before COL_END, as written
            # (compacted.py): kept here, from the offsets this file gave, so
            # the seal checks the file without reading it back.
            if rtype == RecordType.COL_END:
                self._end = payload
            else:
                hash_record(self._hash, offset, rtype, payload)

    def seal(self, listed: ManifestEntry | None) -> tuple[bytes, int]:
        """The `.col`'s physical hash and size in bytes, once it is complete: its
        last record COL_END, carrying the hash of the records before it as this
        job wrote them, and its segment the one the manifest lists (`listed`, None
        if it lists none). CompactionFailed otherwise (the builder's records, not
        the medium, are wrong; the `.seg` stays, and the caller aborts).

        Durable already: each record was synced as it was appended (see
        `write`), so the seal is a check, not a sync. The size is
        what this job counted as it appended (HEADER_SIZE plus the payload,
        per record), not a read of the medium: what its SegmentCompacted
        then says, and what a start checks the file against.
        """
        # No first record means nothing appended, so no end either: one refusal.
        if self._end is None or self._first is None:
            raise CompactionFailed(f"the .col of segment {self.start} has no end")
        try:
            stored = compacted.end_hash(self._end)
        except WALCorrupted as error:
            raise CompactionFailed(
                f"the .col of segment {self.start} has a bad end: {error}"
            ) from None
        if stored != self._hash.digest():
            raise CompactionFailed(f"the .col of segment {self.start} does not hash to its end")
        # The segment the builder read is the one the manifest lists: its
        # chain hash, which the `.col`'s header carries, is the entry's. A
        # local start never read a segment older than the hot tail (it
        # checked name, form and size), and the builder's child is often its
        # first reader: a same-size replacement (another history's segment)
        # would otherwise be committed as this segment and its `.seg`
        # deleted, the damage then found only by `verify`. Refused, the job
        # is aborted and the `.seg` stays, for `verify` to name. Options
        # were checking at the fact's append (LogWriter.append, commit_refusal:
        # a caller's bug there, a ValueError, where this is the data's), leaving
        # it to `verify` (what this did) or this, with both hashes at hand.
        try:
            chain = compacted.read_header(self._first).chain_hash
        except WALCorrupted as error:
            raise CompactionFailed(f"the .col of segment {self.start}: {error}") from None
        if listed is None:
            # A RetentionForced removed it since begin: the store cancels the
            # job with the delete (TimeSeriesStore._delete_segment), so only
            # a caller driving the log alone gets here.
            raise CompactionFailed(f"segment {self.start} left the manifest: nothing to commit")
        if chain != listed.chain_hash:
            raise CompactionFailed(
                f"the .col of segment {self.start} is of another segment: "
                "its chain hash is not the one the manifest lists"
            )
        self.sealed = stored
        return stored, self.size

    def commit_refusal(self, event: SegmentCompacted) -> str | None:
        """Why `event` does not commit this job, or None if it does: its segment, sealed,
        with the sealed `.col`'s hash and size.

        Checked before it is written, after the manifest's own rules (`manifest_refusal`):
        recovery refuses a log whose fact names a `.col` that is missing, unfinished or of
        another hash, so writing one would turn a caller's bug into a log that never starts
        again. Options were checking only the segment (leaving the hash to the store, which
        recovery then trusted to have got it right) or everything recovery will check (this).
        """
        if self.start != event.start or self.sealed is None:
            return f"SegmentCompacted names segment {event.start}, which has no sealed compaction"
        if event.physical_hash != self.sealed:
            return f"SegmentCompacted of segment {event.start}: not its sealed .col's hash"
        if event.size != self.size:
            return (
                f"SegmentCompacted of segment {event.start}: {event.size} bytes, "
                f"not its sealed .col's size ({self.size})"
            )
        return None

    def retire(self, segments: RetainedSegments) -> None:
        """The segment is held by its `.col` from now on, and its `.seg` deleted. Only
        once the job is committed, which the log checks (LogWriter.retire_segment)."""
        # Switched before the delete, as a catalog generation is (see
        # CatalogWriter.compact): a delete that fails leaves a `.seg` for the
        # next recovery to delete by the fact, never a log reading a file
        # it was deleting.
        segments.hold_by_col(self.start, self._file)  # opened and recovered when made
        self._medium.delete(segment_name(self.start))

    def abort(self) -> None:
        """Close and delete the `.col`; the `.seg` stays, as it is. Never once the job is
        committed, which the log checks (LogWriter.abort_compaction)."""
        self.close()
        self._medium.delete(compacted_name(self.start))

    def close(self) -> None:
        """Close the `.col`, and leave it: for the next recovery to delete, if no fact
        names it."""
        self._file.close()
