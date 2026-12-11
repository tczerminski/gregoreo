import os
from collections.abc import Callable, Iterable

from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.config import Retention
from gregoreo.domain import Projection
from gregoreo.domain.checks import MalformedState
from gregoreo.domain.ha import HaConfig
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import TenantLog
from gregoreo.infrastructure.wal import WalCorrupted, WriteAheadLog


def open_store(
    path: str | os.PathLike,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
    *,
    ha: HaConfig | None = None,
) -> TimeSeriesStore:
    """Composition root: a store backed by a WAL file, recovered on construction.

    `ha`: the tenant's HA pairs policy (`Config.ha`, docs/adr/0034); None, the
    default, is HA off."""
    log = WalEventLog(WriteAheadLog(path))
    try:
        if clock is None:
            return TimeSeriesStore(log, projections, notifier, ha=ha)
        return TimeSeriesStore(log, projections, notifier, clock, ha=ha)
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
    retention: Retention | None = None,
    ha: HaConfig | None = None,
) -> TimeSeriesStore:
    """A store over a memory medium: segments, the series catalog, and a snapshot
    at the start of each segment (docs/adr/0025, docs/adr/0027).

    The retention core runs in memory first (docs/adr/0023); a disk medium
    will get its own composition root. Closing the store writes nothing, so
    leaving a `with` block after a simulated crash only closes handles.
    `retention`: the tenant's TTL and disk limit (docs/adr/0029); None, the
    default, keeps everything. `ha`: the tenant's HA pairs policy
    (docs/adr/0034); None, the default, is HA off.
    """
    log = TenantLog(medium, segment_size)
    try:
        if clock is None:
            return TimeSeriesStore(log, projections, notifier, retention=retention, ha=ha)
        return TimeSeriesStore(log, projections, notifier, clock, retention=retention, ha=ha)
    except MalformedState as error:
        log.close()
        # A check's section in the snapshot is not what its type writes, or
        # the snapshot names a series the log never defined: the snapshot is
        # damaged, which is corruption like any bad record. The
        # check decodes its own section (the codec can't, it doesn't know
        # check types), in the application layer, which doesn't know about
        # the log's errors. Options were the store importing WalCorrupted
        # (the application depending on infrastructure) or translating here,
        # where both layers meet (this).
        raise WalCorrupted(f"snapshot: {error}") from error
    except BaseException:
        log.close()
        raise


__all__ = ["Notifier", "TimeSeriesStore", "open_memory_store", "open_store"]
