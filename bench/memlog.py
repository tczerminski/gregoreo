from collections.abc import Callable, Iterator, Sequence

from gregoreo.facts.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    HAConfigApplied,
    Recorded,
)
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.snapshot import Snapshot


class MemoryEventLog:
    """The store's EventLog without durability: no encoding, no I/O, no history.

    LSNs are sequence numbers, one per event. Nothing is kept, so there is
    nothing to recover or read back; the benchmark never subscribes late.
    """

    def __init__(self) -> None:
        self._lsn = -1

    def encode(self, events: Sequence[DomainEvent]) -> int:
        return len(events)  # all the memory log needs to hand out LSNs

    def append_encoded(self, batch: Sequence[int]) -> Iterator[tuple[int, list[int]]]:
        for index, count in enumerate(batch):
            yield index, [self._next() for _ in range(count)]

    def append[
        E: (
            Delivered,
            ConfigApplied,
            HAConfigApplied,
            CheckQuarantined,
            DeliveryFailing,
            DeliveryRestored,
        )
    ](self, event: E) -> list[Recorded[E]]:
        return [Recorded(self._next(), event)]

    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        return False  # nothing is kept, so nothing to cut and no snapshot to take

    def _next(self) -> int:
        self._lsn += 1
        return self._lsn

    def recover(self) -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]:
        return None, iter(())

    def first_snapshot(self) -> None:
        return None  # nothing kept, so nothing to seed HA leaders from

    def replay_starts(self) -> list[int]:
        return []  # no segments: the registry is never rolled

    def replay(self, start: int) -> Iterator[Recorded[DomainEvent]]:
        # A warm-up reads the log (subscribe, from the hot tail: 0 here)
        # before anything is written: then there is no history to keep, and
        # nothing is the true answer. After a write, history is what this
        # log leaves out. Recovery never calls it: no replay starts.
        if self._lsn >= 0:
            raise NotImplementedError("the memory log keeps no history")
        return iter(())

    def hot_tail_start(self) -> int:
        return 0  # no segments: all of it is the hot tail (and none is kept)

    def finish_recovery(self) -> None:
        pass  # nothing kept, so nothing to repair

    def next_series_id(self) -> int:
        return 0  # keeps nothing, so no series it doesn't replay

    # No audit (docs/adr/0031): nothing is kept, and the audit's cost is
    # I/O, which this log leaves out on purpose.
    def audit(self, entries: Sequence[Audited]) -> None:
        pass

    def audited_to(self) -> None:
        return None

    def read_audit(self) -> Iterator[AuditEntry]:
        return iter(())

    def close(self) -> None:
        pass
