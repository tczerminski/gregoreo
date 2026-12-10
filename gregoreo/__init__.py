import os
from collections.abc import Callable, Iterable

from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.domain import Projection
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import TenantLog
from gregoreo.infrastructure.wal import WriteAheadLog


def open_store(
    path: str | os.PathLike,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
) -> TimeSeriesStore:
    """Composition root: a store backed by a WAL file, recovered on construction."""
    log = WalEventLog(WriteAheadLog(path))
    try:
        if clock is None:
            return TimeSeriesStore(log, projections, notifier)
        return TimeSeriesStore(log, projections, notifier, clock)
    except BaseException:
        log.close()
        raise


def open_memory_store(
    medium: MemoryMedium,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
) -> TimeSeriesStore:
    """A store over a memory medium: segments and the series catalog (docs/adr/0025).

    The retention core runs in memory first (docs/adr/0023); a disk medium
    will get its own composition root. Closing the store writes nothing, so
    leaving a `with` block after a simulated crash only closes handles.
    """
    log = TenantLog(medium, segment_size)
    try:
        if clock is None:
            return TimeSeriesStore(log, projections, notifier)
        return TimeSeriesStore(log, projections, notifier, clock)
    except BaseException:
        log.close()
        raise


__all__ = ["Notifier", "TimeSeriesStore", "open_memory_store", "open_store"]
