"""The port the store owns to its log: `ReadableLog`, `Log` and `EventLog`.

The store says here, in the domain's words, what it needs of a log. A
`LogReader` and a `LogWriter` answer it, and so do the tests' fakes and the
benchmarks' log in memory, so the store never imports how a log is kept.
"""

from collections.abc import Callable, Collection, Generator, Iterator, Sequence
from typing import Protocol, runtime_checkable

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    Recorded,
    RetentionForced,
    ScrapersConfigApplied,
    SegmentCompacted,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot


class Segment(Protocol):
    """A part of a log with segments: LSNs [start, end), its newest sample time."""

    @property
    def start(self) -> int: ...
    @property
    def end(self) -> int: ...
    @property
    def newest_timestamp(self) -> int | None: ...
    @property
    def compacted(self) -> bool: ...


class ReadableLog(Protocol):
    """What a store asks of a log to recover it and to answer from it."""

    def recover(self) -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]:
        """The newest snapshot (None if the log keeps none), and the events the
        store replays: those `replay(replay_starts()[0])` gives, checked.

        The events include those before the snapshot's LSN: the registry
        and the projections that aren't restored from it need them. A log
        with segments starts at its hot tail (local recovery): the newest
        closed segment and the active one, after the catalog's definitions
        of the series alive below it."""
        ...

    def first_snapshot(self) -> Snapshot | None:
        """Once `recover` was called: the snapshot the replayed events follow,
        None if the log keeps none (it then holds every event).

        What the scraping leaders are seeded from (docs/adr/0034): the leaders come from
        their changes and the samples after them, and only the first
        replayed snapshot is followed by every event that moved them since.
        In a local start that is the hot tail's, trusted as every snapshot
        field is (docs/adr/0042, "What a local start trusts, and `verify`
        checks")."""
        ...

    def replay_starts(self) -> list[int]:
        """Once `recover` was called: the starts of the segments the replay crosses,
        oldest first; empty for a log without segments. The store replays
        from the first (`replay`), seeds the registry there (`restore_newest`,
        from `first_snapshot()`) and rolls it at each later one, as live
        rolls it (SeriesRegistry.roll)."""
        ...

    # A generator, not just an Iterator: subscribe closes a read it leaves
    # early, before it appends (a quarantine's fact).
    def replay(self, start: int) -> Generator[Recorded[DomainEvent]]:
        """What a store starting at segment `start` replays: the definitions of the
        series alive below it, then every event from it on."""
        ...

    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """(series_id, timestamp, value) of the retained samples of `series_ids` with
        `start_ts <= timestamp < end_ts`: segments oldest first, within one by
        series id, then log order. A plain read, no clock (the store bounds it)."""
        ...

    def hot_tail_start(self) -> int:
        """The newest closed segment's start (the active one's if none is closed).

        Asked of every log, not only one with segments: a plain projection warming up
        gets no sample below it (subscribe, and recovery once every event
        `recover` gave was read). A log without segments is all hot tail: 0."""
        ...

    def audited_to(self) -> int | None:
        """Once recovered: the audit's last SOURCE_LSN, -1 if empty; None for a log
        that keeps no audit (one that deletes nothing has every fact in its
        records, so recovery then derives nothing for it)."""
        ...

    def read_audit(self) -> Iterator[AuditEntry]: ...
    def close(self) -> None: ...


class Log(ReadableLog, Protocol):
    """A log that takes writes: EventLog without its encoding (TimeSeriesStore.__init__)."""

    def append[
        E: (
            Delivered,
            RetentionForced,
            SeriesDropped,
            ScrapersConfigApplied,
            CheckQuarantined,
            DeliveryFailed,
            DeliveryRestored,
            SegmentCompacted,
        )
    ](self, event: E) -> list[Recorded[E]]:
        """Write a fact the store records on its own (`EventLog`)."""
        ...

    def fits(self, facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]]) -> int | None:
        """How many of these facts, from the first, one `append_bundle` has room for; None if
        for all. Asked by a start, whose facts may be more than one record holds, and of a
        client's bundle, which is refused if they are.

        Options were to let `append_bundle` divide them (a bundle is whole or refused, and its
        caller would not learn where one record ends), the bound in the domain (it is the
        log's layout) or this. Cost: each fact is sized once more."""
        ...

    def append_bundle(
        self, facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]], at: int
    ) -> list[Recorded[Bundle.Fact]]:
        """Write these facts together, all or none after a crash (docs/adr/0087), and return
        them as recorded, in this order. Each comes with the LSNs of the facts it cites, a
        role each (docs/adr/0067), and `at`, the time of all of them, is in each.

        ValueError, with nothing written, for no fact, more than one record holds
        (TooLargeForTheLog, naming the first fact with no room), two facts about one entity, a
        time past an i64, and LSNs that are not one per role, each before the record.
        Whether a definition begins at an LSN cited is not asked: the caller took it from the
        definitions in force."""
        ...

    def end(self) -> int:
        """The LSN where the next record will begin: what a client's bundle is judged against
        (docs/adr/0088), as it cannot have read further. Not the end of `segments()[-1]`, asked
        by the caller: a log with no segments has an end too."""
        ...

    def check_fits(self, event: Delivered | DeliveryFailed) -> None:
        """TooLargeForTheLog if `append` could not write `event`, whatever else is written.

        Asked for each reported delivery that is owed, and for a failure that is owed while no
        delivery problem is open, so that one no record can hold is refused by itself. Options
        were to let `append` refuse: it refuses the whole `Delivered`, and does not say which
        delivery is to blame. Or the bound in the domain: it is the log's layout. Cost: a fact
        is encoded twice, with no I/O."""
        ...

    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        """Start a new segment if the log has them and the active one is full.

        The new segment, starting at LSN L, begins with `snapshot(L)`; only
        once that is durable does it take events (docs/adr/0027). Called
        between batches, never inside one (docs/adr/0025); True if it rolled."""
        ...

    def finish_recovery(self) -> None:
        """Once every event `recover` gave was read, and the reader refused nothing:
        make the log's repairs (cut torn tails, complete what derived files
        lack) and take writes from then on.

        Deferred out of the read so a log the store refuses during its
        replay (a snapshot it can't restore) is left exactly as found, as one
        the log refuses itself is (docs/adr/0024)."""
        ...

    def next_series_id(self) -> int:
        """Once every recovered event is read: no new series may get an ID below
        this. A log that replays every definition it ever wrote may say 0;
        one that keeps a series it no longer replays (a drop that aged out,
        docs/adr/0030) counts that series' ID here."""
        ...

    # The audit log (docs/adr/0031): every domain fact but raw data, kept
    # past retention. A log that keeps one has it reach every write the
    # store makes: the store calls `audit` after each, with what it made
    # auditable (possibly nothing), before the caller hears of it.
    def audit(self, entries: Sequence[Audited]) -> None:
        """Append the entries, skipping those the audit already holds (by
        SOURCE_LSN: recovery's catch-up hands over some it has)."""
        ...

    # Retention (docs/adr/0029), asked only of a log that rolled, so of one
    # with segments: the retained ones, oldest first, the last active; the
    # oldest closed one deleted; the bytes the log takes on its medium.
    def segments(self) -> Sequence[Segment]: ...
    def manifest(self) -> tuple[ManifestEntry, ...]:
        """The closed segments retained now, oldest first, as the next roll's
        snapshot names them: a segment leaves it with its durable
        RetentionForced, before its file goes (local recovery)."""
        ...

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment. RuntimeError, deleting nothing, while it
        is still in `manifest()`: its RetentionForced must be durable first,
        and that fact's dispatch already trimmed the registry."""
        ...

    def size(self) -> int: ...
    def compact_catalog(self, next_series_id: int) -> bool:
        """Let the series whose drop's segment is gone leave the log's catalog,
        noting that no new series gets an ID below `next_series_id`; True if
        anything left (docs/adr/0030)."""
        ...

    # Segment compaction (docs/adr/0040), asked only of a log with segments:
    # a closed segment rewritten as a `.col` beside its `.seg` (begin, write in
    # slices, seal), committed by the store's SegmentCompacted fact, then its
    # `.seg` retired.
    @property
    def log_id(self) -> bytes:
        """Which log this is: what a `.col` is built with (and checked against)."""
        ...

    def compactable(self) -> int | None:
        """The oldest closed segment but the newest not compacted yet; None if
        none, or while a compaction is open."""
        ...

    def begin_compaction(self, start: int) -> None:
        """Create the segment's empty `.col`; ValueError unless it is `compactable()`."""
        ...

    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        """Append (type, payload) records to the open `.col`, each synced."""
        ...

    def seal_compaction(self) -> tuple[bytes, int]:
        """The `.col`'s physical hash and size in bytes once it ends in COL_END over
        what was written; CompactionFailed otherwise."""
        ...

    def retire_segment(self, start: int) -> None:
        """Once the SegmentCompacted with the sealed hash is durable: delete the
        `.seg`; the segment is read through its `.col` from then on."""
        ...

    def abort_compaction(self) -> None:
        """Close and delete the open `.col`, if any; the `.seg` stays. ValueError,
        deleting nothing, once its SegmentCompacted is durable: committed, the
        `.col` holds the segment, and what remains is to retire the `.seg`."""
        ...


@runtime_checkable
class EventLog[Encoded](Log, Protocol):
    """Durable, ordered storage of the store's events.

    Domain events are written in batches: `encode` turns one sample's events
    into whatever the log stores, or raises ValueError if they can't be
    stored; `append_encoded` writes a batch of those and yields, as each part
    becomes durable, the LSN of every event. `append` writes a fact the
    store records on its own and returns it as recorded: a Delivered as one,
    or several if it doesn't fit one record, each naming some of the
    notifications (a delivery too big for a record is cut by its receipts,
    Delivery.last), and one no cut makes fit is ValueError before anything is
    written; a
    RetentionForced as one, or ValueError before anything is written unless
    it names exactly the oldest closed segment in `manifest()` (which it
    then leaves); a SeriesDropped as one, or several if its
    series don't fit one record, one Recorded per record, each a whole
    SeriesDropped of some of the series, in ID order (docs/adr/0030), and a
    note too big to leave room for a single series in any record is
    ValueError before anything is written; a ScrapersConfigApplied as one; a
    CheckQuarantined, DeliveryFailed or DeliveryRestored as one, or
    ValueError before anything is written if it doesn't fit one record; a
    SegmentCompacted as one, or ValueError before anything is written if it
    names no closed segment of the manifest, or one compacted already, or
    not the sealed `.col`'s hash and size. A check's CheckDefined and
    CheckRemoved are written by `append_bundle` alone.

    A log that lacks one of the writes is taken for one that is only read
    (`ReadableLog`): the store refuses at the first write, not at the start.
    """

    def encode(self, events: Sequence[DomainEvent]) -> Encoded: ...
    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]: ...
