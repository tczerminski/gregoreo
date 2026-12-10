from collections.abc import Iterator, Sequence

from gregoreo.domain import ConfigApplied, Delivered, DomainEvent, Recorded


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

    def append[E: (Delivered, ConfigApplied)](self, event: E) -> list[Recorded[E]]:
        return [Recorded(self._next(), event)]

    def roll_if_needed(self) -> bool:
        return False  # nothing is kept, so nothing to cut

    def _next(self) -> int:
        self._lsn += 1
        return self._lsn

    def recover(self) -> Iterator[Recorded[DomainEvent]]:
        return iter(())

    def read(self, start: int = 0) -> Iterator[Recorded[DomainEvent]]:
        raise NotImplementedError("the memory log keeps no history")

    def close(self) -> None:
        pass
