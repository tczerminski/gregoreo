from collections.abc import Iterator

from gregoreo.application import LogEvent
from gregoreo.domain import Recorded


class MemoryEventLog:
    """The store's EventLog without durability: no encoding, no I/O, no history.

    LSNs are sequence numbers. Nothing is kept, so there is nothing to
    recover or read back; the benchmark never subscribes late.
    """

    def __init__(self) -> None:
        self._lsn = -1

    def append(self, event: LogEvent) -> int:
        self._lsn += 1
        return self._lsn

    def recover(self) -> Iterator[Recorded[LogEvent]]:
        return iter(())

    def read(self, start: int = 0) -> Iterator[Recorded[LogEvent]]:
        raise NotImplementedError("the memory log keeps no history")

    def close(self) -> None:
        pass
