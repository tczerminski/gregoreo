from collections.abc import Callable, Collection, Generator, Iterator, Sequence
from typing import override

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
from gregoreo.facts.infrastructure.event_log import LOG_ID_SIZE
from gregoreo.ingest.application.ports import EventLog, Segment


class MemoryEventLog(EventLog[int]):
    """The store's EventLog without durability: no encoding, no I/O, no history.

    LSNs are sequence numbers, one per event. Nothing is kept, so there is
    nothing to recover or read back; the benchmark never subscribes late.
    """

    def __init__(self) -> None:
        self._lsn = -1

    @override
    def encode(self, events: Sequence[DomainEvent]) -> int:
        return len(events)  # all the memory log needs to hand out LSNs

    @override
    def append_encoded(self, batch: Sequence[int]) -> Iterator[tuple[int, list[int]]]:
        for index, count in enumerate(batch):
            yield index, [self._next() for _ in range(count)]

    @override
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
        return [Recorded(self._next(), event)]

    @override
    def fits(self, facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]]) -> int | None:
        return None  # no records, so all fit

    @override
    def append_bundle(
        self, facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]], at: int
    ) -> list[Recorded[Bundle.Fact]]:
        return [Recorded(self._next(), event, context=cited) for event, cited in facts]

    @override
    def end(self) -> int:
        return self._lsn + 1

    @override
    def check_fits(self, event: Delivered | DeliveryFailed) -> None:
        pass  # no records, so nothing is too large for one

    @override
    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        return False  # nothing is kept, so nothing to cut and no snapshot to take

    def _next(self) -> int:
        self._lsn += 1
        return self._lsn

    @override
    def recover(self) -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]:
        return None, iter(())

    @override
    def first_snapshot(self) -> None:
        return None  # nothing kept, so nothing to seed scraping leaders from

    @override
    def replay_starts(self) -> list[int]:
        return []  # no segments: the registry is never rolled

    @override
    def replay(self, start: int) -> Generator[Recorded[DomainEvent]]:
        # A plain projection's warm-up reads the log (subscribe, from the hot tail: 0 here)
        # before anything is written: then there is no history to keep, and
        # nothing is the true answer. After a write, history is what this
        # log leaves out. Recovery never calls it: no replay starts.
        if self._lsn >= 0:
            raise NotImplementedError("the memory log keeps no history")
        yield from ()

    @override
    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        return iter(())  # no samples are kept

    @override
    def hot_tail_start(self) -> int:
        return 0  # no segments: all of it is the hot tail (and none is kept)

    @override
    def finish_recovery(self) -> None:
        pass  # nothing kept, so nothing to repair

    @override
    def next_series_id(self) -> int:
        return 0  # keeps nothing, so no series it doesn't replay

    # No audit (docs/adr/0031): nothing is kept, and the audit's cost is
    # I/O, which this log leaves out on purpose.
    @override
    def audit(self, entries: Sequence[Audited]) -> None:
        pass

    @override
    def audited_to(self) -> None:
        return None

    @override
    def read_audit(self) -> Iterator[AuditEntry]:
        return iter(())

    @override
    def close(self) -> None:
        pass

    # Retention and compaction are asked only of a log that rolled, and this
    # one never rolls (roll is False): it has no segments, so no manifest and
    # no bytes, and nothing to delete or compact.
    @override
    def segments(self) -> Sequence[Segment]:
        return ()

    @override
    def manifest(self) -> tuple[ManifestEntry, ...]:
        return ()

    @override
    def size(self) -> int:
        return 0

    @override
    def compact_catalog(self, next_series_id: int) -> bool:
        return False

    @override
    def compactable(self) -> int | None:
        return None

    @property
    @override
    def log_id(self) -> bytes:
        return bytes(LOG_ID_SIZE)  # any: a bundle must name the log it is for

    @override
    def delete_segment(self, start: int) -> None:
        raise NotImplementedError("the memory log has no segments")

    @override
    def begin_compaction(self, start: int) -> None:
        raise NotImplementedError("the memory log has no segments")

    @override
    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        raise NotImplementedError("the memory log has no segments")

    @override
    def seal_compaction(self) -> tuple[bytes, int]:
        raise NotImplementedError("the memory log has no segments")

    @override
    def retire_segment(self, start: int) -> None:
        raise NotImplementedError("the memory log has no segments")

    @override
    def abort_compaction(self) -> None:
        pass  # no compaction is ever open
