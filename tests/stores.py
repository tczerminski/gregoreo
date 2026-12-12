"""Stores on real files, for tests: the composition root over a `DiskMedium`.

The single-file log (`open_store`) is gone; every test that ran on a file
now runs on the one write path, `TenantLog` over a `DiskMedium` in the
test's directory.
"""

import fcntl
import os
import sys
from collections.abc import Callable, Iterable

from gregoreo import _open
from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.config import Retention
from gregoreo.domain import DomainEvent, Projection, Recorded
from gregoreo.domain.ha import HaConfig
from gregoreo.infrastructure.disk_medium import DiskMedium
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import TenantLog, base_of


def open_disk_store(
    directory: str | os.PathLike,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    ha: HaConfig | None = None,
) -> TimeSeriesStore:
    """A store on `directory` (made if missing), with the arguments the removed
    `open_store` took (ADR 0039).

    The root's builder (`gregoreo._open`, behind `open_tenant_store`), with
    the settings one by one, for the reason `open_memory_store` takes them
    so: a `Config` always has a retention, and these tests need none.

    The store owns its `DiskMedium` here, unlike in production: closing the
    store releases the directory, so a test reopens the same path the way a
    new process would. Options were every test opening and closing the
    medium itself (a `with` more at each of ~100 call sites) or this.
    """
    os.makedirs(directory, exist_ok=True)
    medium = DiskMedium(directory, base_of)
    try:
        store = _open(
            medium,
            projections,
            notifier,
            clock,
            segment_size=segment_size,
            retention=retention,
            ha=ha,
        )
    except BaseException:
        medium.close()
        raise
    close = store.close

    def closing() -> None:
        try:
            close()
        finally:
            medium.close()

    store.close = closing  # type: ignore[method-assign]
    return store


def disk_events(directory: str | os.PathLike) -> list[Recorded[DomainEvent]]:
    """Every event the log in `directory` recovers, read as a new process would.

    Not read only: recovery is not finished, so nothing is cut, deleted or
    repaired, but TenantLog.recover() opens every file it needs, and opening
    creates a missing one (an empty directory gets a first catalog
    generation, `audit.log` and `wal/` with a first segment), and syncs
    each writable file it read whole. Point it at a copy if the directory must stay as
    it is.
    """
    with DiskMedium(directory, base_of) as medium:
        return _events(medium)


def memory_events(medium: MemoryMedium) -> list[Recorded[DomainEvent]]:
    """Every event a restart of `medium` recovers (`medium` dies, as in a crash)."""
    return _events(medium.crash())


def _events(medium: DiskMedium | MemoryMedium) -> list[Recorded[DomainEvent]]:
    log = TenantLog(medium)
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def log_bytes(directory: str | os.PathLike) -> int:
    """The bytes of every file under `directory`: what a write that wrote nothing leaves as is."""
    return sum(
        os.path.getsize(os.path.join(root, name))
        for root, _, names in os.walk(directory)
        for name in names
    )


def fd_path(fd: int) -> str:
    """The path of an open file, as the kernel has it (macOS and Linux each their way).

    For tests that count syncs per file: the segment, the catalog and the
    audit each sync their own appends.
    """
    if sys.platform == "darwin":
        return fcntl.fcntl(fd, fcntl.F_GETPATH, bytes(1024)).rstrip(b"\0").decode()
    return os.readlink(f"/proc/self/fd/{fd}")
