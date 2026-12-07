import os
from collections.abc import Iterable

from gregoreo.application import TimeSeriesStore
from gregoreo.domain import Projection
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.wal import WriteAheadLog


def open_store(path: str | os.PathLike, projections: Iterable[Projection] = ()) -> TimeSeriesStore:
    """Composition root: a store backed by a WAL file, recovered on construction."""
    return TimeSeriesStore(WalEventLog(WriteAheadLog(path)), projections)


__all__ = ["TimeSeriesStore", "open_store"]
