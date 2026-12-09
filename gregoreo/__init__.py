import os
from collections.abc import Iterable

from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.domain import Projection
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.wal import WriteAheadLog


def open_store(
    path: str | os.PathLike,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
) -> TimeSeriesStore:
    """Composition root: a store backed by a WAL file, recovered on construction."""
    log = WalEventLog(WriteAheadLog(path))
    try:
        return TimeSeriesStore(log, projections, notifier)
    except BaseException:
        log.close()
        raise


__all__ = ["Notifier", "TimeSeriesStore", "open_store"]
