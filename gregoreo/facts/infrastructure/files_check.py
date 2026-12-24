"""A log's files held to what the log says of them: `FilesCheck`.

The last phase of a log's reading (log_reader.py), once every record was read:
which form holds each compacted segment, and the files held against the
manifest (docs/adr/0040, docs/adr/0042). Nothing here deletes a file: what is to
go is returned, by name.
"""

import contextlib
import itertools
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass

from gregoreo.facts.domain import Recorded, SegmentCompacted
from gregoreo.facts.domain.snapshot import ManifestEntry
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.medium import Medium, RecordFile, closed_on_failure
from gregoreo.facts.infrastructure.segments import (
    RetainedSegments,
    compacted_name,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted


class FilesCheck:
    """Whether the files of a log are what its facts say: `settle_forms`, then
    `check_files`, which counts on the forms being settled.

    It holds the files and how they are read; what the log says of them is
    each question's argument. `both_forms`: the segments listed with a `.col`
    beside their `.seg`. `full_read`, `locked`, `keeps_segs`: LogReader's, which
    says why each is there.
    """

    @dataclass(frozen=True)
    class ColFound:
        """A segment's `.col` as recovery found it, for `_resolve_compacted` (settle_forms).

        `physical_hash`: the hash it was verified to (its COL_END's, recomputed
        over its records, which expand to its segment); None if it is unfinished,
        or was not read whole: one no fact names is read for its header only, as
        it is deleted either way.
        """

        physical_hash: bytes | None

    def __init__(
        self,
        medium: Medium,
        segments: RetainedSegments,
        both_forms: Collection[int],
        *,
        full_read: bool,
        locked: bool,
        keeps_segs: bool,
    ) -> None:
        self._medium = medium
        self._segments = segments
        self._both_forms = both_forms
        self._full_read = full_read
        self._locked = locked
        self._keeps_segs = keeps_segs

    def settle_forms(
        self,
        facts: Iterable[Recorded[SegmentCompacted]],
        *,
        trusted: Mapping[int, ManifestEntry],
        chains: Mapping[int, bytes],
        found: Mapping[int, ColFound],
    ) -> tuple[dict[int, SegmentCompacted], list[str]]:
        """Settle which form holds each segment with a `.col` or named by a fact,
        and leave the other for finish_recovery to delete; the fact naming each
        retained segment, by start, and the files left. WALCorrupted if
        neither form may hold it.

        After the whole log was read (docs/adr/0040, "Recovery"): a
        SegmentCompacted lives in a newer segment than the one it names, so a
        segment's form can only be settled once every fact was met. Before any
        repair: a refusal here leaves the log as found.

        `facts`: every SegmentCompacted replayed. `trusted`: the manifest's
        entries of the segments not read; `chains`: the chain hash of each one
        read; `found`: the `.col` files read whole. All by start.
        """

        def _resolve_compacted(
            start: int,
            *,
            has_seg: bool,
            col: FilesCheck.ColFound | None,
            fact: SegmentCompacted | None,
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

        def _read_col_beside(
            start: int, fact: SegmentCompacted | None, chain: bytes | None
        ) -> tuple[FilesCheck.ColFound, RecordFile]:
            """What a `.col` beside its `.seg` is, and its file, open.

            With no fact naming it, it goes whatever it holds, so only its header
            is read: whose it is (another log's is refused, never deleted). Not
            to its end, as a stale catalog generation isn't (OpenLog.open): a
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
        ) -> FilesCheck.ColFound:
            if fact is None:
                records = file.recover(cut=False)
                head = list(itertools.islice(records, 1))
                records.close()
                if head:
                    self._segments.check_col_header(head[0], start)
                return FilesCheck.ColFound(None)
            whole = self._segments.col_records(file, start)
            if not compacted.is_complete(whole):
                return FilesCheck.ColFound(None)
            list(compacted.expand(whole))
            if compacted.read_header(whole[0]).chain_hash != chain:
                raise WALCorrupted(f"the .col of segment {start} is not the segment beside it")
            return FilesCheck.ColFound(compacted.end_hash(whole[-1][2]))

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
        # name and form here and by size in check_files; its records are
        # `verify`'s to check. Without a fact it is refused, as one read is.
        unread_cols = {s for s in retained if s not in segs and self._segments.is_unread(s)}
        # And a `.col` beside an unread `.seg` is compared with the chain hash
        # the manifest lists for it (_read_col_beside), not with one read.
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
                start for start in named if start in segs and compacted_name(start) in listed_now
            }
        left: list[str] = []
        for start in sorted({*named, *found, *self._both_forms, *unread_cols}):
            fact = named.get(start)
            col, file = found.get(start), None
            if start in unread_cols and fact is not None:
                col = FilesCheck.ColFound(fact.physical_hash)
            if start in self._both_forms or start in late:
                col, file = _read_col_beside(start, fact, known_chains.get(start))
            with contextlib.nullcontext() if file is None else closed_on_failure(file):
                form = _resolve_compacted(start, has_seg=start in segs, col=col, fact=fact)
            if form == "col" and file is not None:
                # Read whole by _read_col_beside, so recovered: no longer unread.
                self._segments.hold_by_col(start, file)
                left.append(segment_name(start))
            elif form == "seg" and file is not None:
                file.close()
                left.append(compacted_name(start))
        return named, left

    def check_files(
        self,
        manifest: Mapping[int, ManifestEntry],
        removed: Collection[int],
        end: int,
        unfinished: int | None,
    ) -> dict[int, tuple[str, bool]]:
        """WALCorrupted, naming the segment and the check, unless the files are what
        the manifest says (docs/adr/0042, "Every deletion is a fact before its
        file goes"). Returned, by start: each segment of LogReader.gone, its
        file's name and whether it was compacted. `end`: where the active
        segment's valid records end; `unfinished`: the start of the segment set
        aside after it (OpenLog), if there is one.

        Every entry's file (_expected_file) is there at its size; and every
        closed segment on the medium is listed, but for `removed`: those a
        RetentionForced in the active segment removed, whose delete a crash
        cut short and the store's _delete_up_to completes. The other crash
        leftovers were settled before this: a `.col` no fact names and a `.seg`
        beside its committed `.col` (settle_forms), a newest segment without
        a whole snapshot (LogReader.recover); none of them is in the retained
        segments as a segment's form. Anything else extra or missing is not a crash of ours: a
        segment deleted without its fact (the front cut a chain of hashes
        can't see: the oldest file's PREV_HASH names the cut segment's hash
        as it names any deleted one's), or one put back.

        Called after the replay. With `full_read`, a retained entry's range,
        chain hash and newest time are the read's by construction (each was
        built from the read, and every later snapshot had to agree), and what is
        left to the files is presence and size; without the lock too (`verify`),
        a file it read whole and that is gone now is returned instead
        (_read_whole_beside_a_writer). A local start read only the hot tail, so
        for an older segment presence, form and size are all it checks: a
        segment replaced by another of the same size and form passes, and
        `verify` (the full read) catches it.
        """

        def _expected_file(entry: ManifestEntry) -> tuple[str, int]:
            """The name and size the medium must hold for a manifest entry: its `.col`
            once compacted, its `.seg` otherwise, at the entry's size; always the
            `.seg`, at its own size, in a log that keeps it (`_keeps_segs`)."""
            if self._keeps_segs:
                return segment_name(entry.start), entry.end - entry.start
            name = compacted_name(entry.start) if entry.compacted else segment_name(entry.start)
            return name, entry.size

        def _read_whole_beside_a_writer(start: int) -> bool:
            """Whether this is `verify`'s read (full, no lock) and it opened, so read
            whole, segment `start`: a file of it gone since is no damage to what
            was read, and is returned rather than refused here.

            docs/adr/0042, "`gregoreo verify`". A full read opens every file
            before it reads any (LogReader.recover) and checks the files
            against its manifest only after the last record (check_files);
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

        gone: dict[int, tuple[str, bool]] = {}
        names = set(self._medium.names())
        for entry in manifest.values():
            name, size = _expected_file(entry)
            if name not in names and _read_whole_beside_a_writer(entry.start):
                gone[entry.start] = (name, self._segments.is_compacted(entry.start))
                continue
            if name not in names or self._medium.size(name) != size:
                raise WALCorrupted(
                    f"segment {entry.start}: the manifest lists {name} of {size} bytes, "
                    "which the medium doesn't hold"
                )
        *closed, active = self._segments.starts()
        # The active segment is in no manifest, so the loop above never looks
        # for it. Under the lock nothing of ours removes it, so gone (an
        # operator's `rm`) it is refused: a start would append to a file without
        # a name, lost with its handle (docs/adr/0078). Asked here, at the end of
        # the read: one that goes later is not seen, and asking at every append
        # would list the directory for each. `verify` read it whole and may find
        # it gone: noted as any other segment it read, and held to the log as it
        # is now by the caller, which no fact can satisfy while the log still
        # ends there (`went`). A local read beside a writer (`query`) goes on, as
        # it appends nothing.
        name = segment_name(active)
        if name not in names:
            if self._locked:
                raise WALCorrupted(f"segment {active}, the active one, is gone from the medium")
            if _read_whole_beside_a_writer(active):
                gone[active] = (name, False)
        # docs/adr/0078. A roll starts a segment where the last synced record
        # ends, and one that fails ends the process, so the segment before an
        # unfinished one ends exactly at its name's LSN. Short of it, records
        # were lost. Past it, somebody wrote on, which a start does only once it
        # has deleted the unfinished file: beside a reader that had listed it
        # before, that is a sound log, told by the file being gone now (no later
        # roll makes that name again: the log is past it). Options were refusing
        # both (a sound log refused beside a restart), only the first (records
        # that are not this log's, or a file put back, accepted) or this.
        if unfinished is not None and (
            end < unfinished or (end > unfinished and segment_name(unfinished) in names)
        ):
            raise WALCorrupted(
                f"segment {active} ends at {end}, yet the unfinished segment after it "
                f"starts at {unfinished}"
            )
        for start in closed:
            if start not in manifest and start not in removed:
                raise WALCorrupted(
                    f"segment {start} is on the medium, yet the manifest doesn't list it "
                    "and no fact in the active segment deletes it"
                )
        return gone
