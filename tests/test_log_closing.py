"""A log's files closed, whatever fails: an `open` refused for want of descriptors
(EMFILE), at each open of a start, a first start, a roll and a compaction. The error
comes out, `close` leaves nothing open, and the next start works.
"""

import errno
import itertools
import os
import shutil
from collections.abc import Callable, Iterator
from functools import cache
from pathlib import Path
from typing import Any, NamedTuple, override

import pytest

from gregoreo.facts.domain import DropReason, SampleAppended, SeriesDropped, SeriesId
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import (
    base_of,
    compacted_name,
    segment_name,
)
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests.log_tools import CPU, compact
from tests.medium_tools import PortSpy, segment_start, segments
from tests.stores import copied, disk_events, events_from, memory_events

WRITTEN = [(t, float(t)) for t in range(1, 7)]  # one series' samples: time, value
DROP = SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0)


def _read(log: LogWriter | LogReader) -> None:
    for _ in log.recover()[1]:
        pass


def _recovered(medium: MemoryMedium | DiskMedium | PortSpy) -> LogWriter:
    log = LogWriter(medium, 1)
    _read(log)
    log.finish_recovery()
    return log


@cache
def _written() -> MemoryMedium:
    """Three closed segments, the oldest one compacted, and the active one. A test
    takes a copy."""
    medium = MemoryMedium()
    with TimeSeriesStore(LogWriter(medium, 64)) as store:
        for t, value in WRITTEN:
            store.append(CPU, t, value)
    log = _recovered(medium)
    compact(log, medium, 0)
    log.close()
    assert [name.endswith(".col") for name in segments(medium)] == [True, False, False, False]
    return medium


def _samples(events: Iterator[Any]) -> list[tuple[int, float]]:
    return [
        (r.event.sample.timestamp, r.event.sample.value)
        for r in events
        if isinstance(r.event, SampleAppended)
    ]


# --- no descriptor left -------------------------------------------------------------


class _Descriptors(FileOps):
    """The system calls as they are, no sync made, the descriptors open kept. The
    `refuse`-th open from when it is set fails as at the process's limit; a
    directory's sync opens it, so it counts. The `fail_close`-th close fails, its
    descriptor freed all the same, as close(2) does."""

    def __init__(self) -> None:
        self.held: dict[int, str] = {}
        self.refuse = self.fail_close = 0

    def _opens(self, path: str | os.PathLike[str]) -> None:
        self.refuse -= 1
        if self.refuse == 0:
            raise OSError(errno.EMFILE, os.strerror(errno.EMFILE), os.fspath(path))

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        self._opens(path)
        fd = super().open(path, flags, mode)
        self.held[fd] = os.fspath(path)
        return fd

    @override
    def fsync(self, fd: int) -> None:
        pass

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        self._opens(path)

    @override
    def close(self, fd: int) -> None:
        super().close(fd)
        path = self.held.pop(fd)
        self.fail_close -= 1
        if self.fail_close == 0:
            raise OSError(errno.EIO, os.strerror(errno.EIO), path)


def _on_disk(medium: MemoryMedium, root: Path) -> None:
    """The log of a memory medium in a directory, written by the disk's own writer."""
    root.mkdir()
    with DiskMedium(root, base_of, ops=_Descriptors()) as disk:
        for name in medium.names():
            source = medium.open(name, base_of(name))
            file = disk.open(name, base_of(name))
            list(file.recover())
            for _, rtype, payload in source.recover():
                file.append(rtype, payload)
            file.close()


def _began_unfinished() -> MemoryMedium:
    """What a crash in a roll leaves: a newest segment with no snapshot, and a catalog
    generation never finished beside the one that holds."""
    medium = copied(_written())
    active = segments(medium)[-1]
    end = segment_start(active) + medium.size(active)
    medium.replace(segment_name(end), [], end)
    medium.replace(catalog_name(end), [])
    return medium


class Opening(NamedTuple):
    """A life of a log up to the call whose opens fail, and that call."""

    found: Callable[[], MemoryMedium]
    prepare: Callable[[LogWriter], object]
    act: Callable[[LogWriter], object]
    opens: int  # at least: the files it has to open


def _start(log: LogWriter) -> None:
    _read(log)
    log.finish_recovery()


def _due_to_roll(log: LogWriter) -> None:
    _start(log)
    log.append(DROP)
    log.audit([])


def _nothing(_log: LogWriter) -> None:
    pass


OPENINGS = {
    "a start": Opening(_written, _nothing, _start, 6),
    "a start after a crash in a roll": Opening(_began_unfinished, _nothing, _start, 8),
    "a first start": Opening(MemoryMedium, _nothing, _start, 3),
    "a roll": Opening(_written, _due_to_roll, lambda log: log.roll(empty_snapshot), 1),
    "a compaction": Opening(
        _written, _start, lambda log: log.begin_compaction(log.segments()[1].start), 1
    ),
}


@pytest.mark.parametrize("opening", list(OPENINGS))
def test_an_open_refused_for_want_of_descriptors_leaves_none_open(
    tmp_path: Path, opening: str
) -> None:
    found, prepare, act, opens = OPENINGS[opening]
    _on_disk(found(), tmp_path / "found")
    written = _samples(iter(memory_events(copied(found()))))

    def refused_at(n: int) -> bool:
        """Whether the call has an n-th open to refuse."""
        root = tmp_path / str(n)
        shutil.copytree(tmp_path / "found", root)
        ops = _Descriptors()
        with DiskMedium(root, base_of, ops=ops) as medium:
            log = LogWriter(medium, 1)
            prepare(log)
            ops.refuse = n
            refusal = None
            try:
                act(log)
            except OSError as error:
                refusal = error
            assert (refusal is None) == (ops.refuse > 0)
            ops.refuse = 0
            assert refusal is None or refusal.errno == errno.EMFILE
            log.close()
            assert list(ops.held.values()) == [str(root)]  # the medium's own
            # The next start, whatever the one refused left.
            log = _recovered(medium)
            assert _samples(events_from(log)) == written
            log.close()
        assert ops.held == {}
        assert _samples(iter(disk_events(root))) == written
        return refusal is not None

    refused = next(n - 1 for n in itertools.count(1) if not refused_at(n))
    assert refused >= opens


def test_a_compaction_refused_its_file_can_begin_again() -> None:
    # Nothing was made, so nothing is under way: the log goes on, this job too.
    medium = copied(_written())
    spy = PortSpy(medium)
    log = _recovered(spy)
    second = segment_start(segments(medium)[1])
    spy.fail_at(2)  # the listing, then the open
    with pytest.raises(OSError, match=f"injected at open {compacted_name(second)}"):
        log.begin_compaction(second)
    assert log.compactable() == second
    log.begin_compaction(second)
    log.close()
    assert spy.left_open == []
