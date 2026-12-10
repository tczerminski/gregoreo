import os
from collections.abc import Callable, Iterable

from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.domain import Projection
from gregoreo.infrastructure.event_log import WalEventLog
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


__all__ = ["Notifier", "TimeSeriesStore", "open_store"]
