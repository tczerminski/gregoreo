"""A log's files closed: all of them, whatever fails.

First an `open` refused for want of descriptors (EMFILE), at each open of a start,
a first start, a roll and a compaction: the error comes out, `close` leaves nothing
open, and the next start works. Then a `close` that fails at each file in turn, and
at two: every other file is closed all the same, and the first failure is raised.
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
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import MemoryMedium, close_all
from gregoreo.facts.infrastructure.open_log import OpenLog
from gregoreo.facts.infrastructure.segments import (
    RetainedSegments,
    base_of,
    compacted_name,
    segment_name,
)
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests.log_tools import CPU, compact
from tests.medium_tools import PortSpy, files, segment_start, segments
from tests.stores import copied, disk_events, events_from, memory_events
from tests.test_broad_handlers import Dies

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


# --- a close that fails --------------------------------------------------------------


class _FailingCloses(PortSpy):
    """The files in `failing` fail their close with the error given, once each, and
    are closed all the same."""

    def __init__(self, medium: MemoryMedium) -> None:
        super().__init__(medium)
        self.failing: dict[str, OSError] = {}

    @override
    def called(self, call: str, *, change: bool = False) -> None:
        super().called(call, change=change)
        if call.startswith("close ") and (
            error := self.failing.pop(call.removeprefix("close "), None)
        ):
            raise error


type Close = Callable[[], None]


def _held_segments(spy: PortSpy) -> Close:
    held = RetainedSegments(b"")
    for name in segments(_written()):
        held.add(segment_start(name), spy.open(name, base_of(name)), as_col=name.endswith(".col"))
    return held.close


def _open_log(spy: PortSpy) -> Close:
    log = OpenLog(spy)
    log.open()
    return log.close


def _reader(events: int | None, *, full_read: bool) -> Callable[[PortSpy], Close]:
    """A reader that read so many of its events; None: all."""

    def held(spy: PortSpy) -> Close:
        log = LogReader(spy, full_read=full_read, locked=True)
        read = log.recover()[1]
        for _ in itertools.islice(read, events):
            pass
        READS_LEFT.append(read)
        return log.close

    return held


# The reads left half way, kept: dropped, each would end before the close under test.
READS_LEFT: list[Iterator[Any]] = []


def _writer(*steps: Callable[[LogWriter], object]) -> Callable[[PortSpy], Close]:
    def held(spy: PortSpy) -> Close:
        log = LogWriter(spy, 1)
        for step in steps:
            step(log)
        return log.close

    return held


def _mid_replay(log: LogWriter) -> None:
    events = log.recover()[1]
    next(events)
    READS_LEFT.append(events)


def _compacting(log: LogWriter) -> None:
    log.begin_compaction(log.segments()[1].start)


HOLDERS: dict[str, Callable[[PortSpy], Close]] = {
    "the segments": _held_segments,
    "an open log": _open_log,
    "a reader mid-replay": _reader(1, full_read=False),
    "a full reader mid-replay": _reader(4, full_read=True),
    "a reader at the end": _reader(None, full_read=False),
    "a writer mid-replay": _writer(_mid_replay),
    "a writer at the end of the read": _writer(_read),
    "a writer": _writer(_start),
    "a writer with a compaction open": _writer(_start, _compacting),
}


# Those that hold their files themselves, and let go of them before they close one. What
# a reader still holds it closes again, which is nothing (`PortSpy.closed_again`).
LET_GO = {"a writer at the end of the read", "a writer", "a writer with a compaction open"}


def _files_of(holder: str) -> list[str]:
    """The files it has to hold, from the names on the medium."""
    names = _written().names()
    if holder == "the segments":
        return segments(_written())
    if holder == "a writer with a compaction open":
        names.append(compacted_name(segment_start(segments(_written())[1])))
    return sorted(names)


@pytest.mark.parametrize("failures", [1, 2])
@pytest.mark.parametrize("holder", list(HOLDERS))
def test_a_close_that_fails_closes_every_other_file(holder: str, failures: int) -> None:
    held = _files_of(holder)
    assert AUDIT in held or holder == "the segments"
    for failing in itertools.combinations(held, failures):
        spy = _FailingCloses(copied(_written()))
        close = HOLDERS[holder](spy)
        assert sorted(spy.left_open) == held
        errors = {name: OSError(errno.EIO, f"close {name}") for name in failing}
        spy.failing = dict(errors)
        before = len(spy.calls)
        with pytest.raises(OSError, match="close ") as raised:
            close()
        assert spy.left_open == [], failing
        assert spy.failing == {}, failing  # each was met
        closed = [c.removeprefix("close ") for c in spy.calls[before:]]
        assert raised.value is errors[min(failing, key=closed.index)]
        # Closed for good: nothing more to close, and nothing more to fail.
        before = len(spy.calls)
        close()
        assert len(spy.calls) == before
        if holder in LET_GO:
            assert spy.closed_again == []
        READS_LEFT.clear()


def test_a_writer_closes_its_files_in_one_order() -> None:
    # Which failure is raised, and which are its notes, follows from it.
    spy = PortSpy(copied(_written()))
    log = _recovered(spy)
    _compacting(log)
    before = len(spy.calls)
    log.close()
    job = compacted_name(segment_start(segments(_written())[1]))
    [catalog] = [name for name in _written().names() if name.endswith(".catalog")]
    order = [*segments(_written()), job, catalog, AUDIT]
    assert spy.calls[before:] == [f"close {name}" for name in order]


class _Held:
    """Something to close: its name goes into `closed`, then it fails, if it is to."""

    def __init__(self, name: str, closed: list[str], failure: BaseException | None) -> None:
        self._name, self._closed, self._failure = name, closed, failure

    def close(self) -> None:
        self._closed.append(self._name)
        if self._failure is not None:
            raise self._failure


def _all_closed_then_raised(
    first_kind: type[BaseException], later_kind: type[BaseException]
) -> None:
    """The first failure comes out as itself, with the later ones in its notes, once
    every file was closed, in order."""
    closed: list[str] = []
    first, later, last = first_kind("a"), later_kind("c"), ValueError("e")
    failing = {"a": first, "c": later, "e": last}
    held = [_Held(name, closed, failing.get(name)) for name in "0abcde"]
    with pytest.raises(first_kind) as raised:
        close_all([None, *held[:3], None, *held[3:]])
    assert raised.value is first
    assert closed == list("0abcde")
    assert raised.value.__notes__ == [
        f"then another close failed: {later_kind.__name__}('c')",
        "then another close failed: ValueError('e')",
    ]


def test_the_first_failed_close_is_raised_once_the_others_are_closed() -> None:
    _all_closed_then_raised(OSError, OSError)


@pytest.mark.parametrize(("first", "later"), [(Dies, OSError), (OSError, Dies), (Dies, Dies)])
def test_a_close_that_ends_the_process_ends_it_once_the_others_are_closed(
    first: type[BaseException], later: type[BaseException]
) -> None:
    # Whoever catches it, a Ctrl-C say, may go on with the process.
    _all_closed_then_raised(first, later)


def test_a_log_whose_close_failed_is_closed_and_starts_again() -> None:
    medium = copied(_written())
    spy = _FailingCloses(medium)
    log = _recovered(spy)
    spy.failing = {name: OSError(errno.EIO, name) for name in medium.names()}
    with pytest.raises(OSError, match="Errno 5"):
        log.close()
    assert spy.left_open == []
    with pytest.raises(RuntimeError, match="the log is closed"):
        log.recover()
    log = _recovered(spy)
    assert _samples(events_from(log)) == WRITTEN
    log.close()


def test_a_recovery_that_fails_to_close_a_file_closes_the_others() -> None:
    # It closes what the log held before it reads anew. The failure comes out, no
    # write goes on over files closed under the log, and it is recovered yet.
    for name in _written().names():
        medium = copied(_written())
        spy = _FailingCloses(medium)
        log = _recovered(spy)
        spy.failing = {name: OSError(errno.EIO, f"close {name}")}
        with pytest.raises(OSError, match=f"close {name}"):
            log.recover()
        assert spy.left_open == [], name
        # A call that makes a file of its own would not meet the closed ones.
        found = files(medium)
        with pytest.raises(RuntimeError):
            log.begin_compaction(segment_start(segments(medium)[1]))
        assert files(medium) == found
        _start(log)
        assert _samples(events_from(log)) == WRITTEN
        log.close()
        assert spy.left_open == []


def test_a_descriptor_the_system_fails_to_close_keeps_no_other_open(tmp_path: Path) -> None:
    _on_disk(_written(), tmp_path / "found")
    held = len(_written().names()) + 1  # the `.col` of the job too
    for n in range(1, held + 1):
        root = tmp_path / str(n)
        shutil.copytree(tmp_path / "found", root)
        ops = _Descriptors()
        with DiskMedium(root, base_of, ops=ops) as medium:
            log = LogWriter(medium, 1)
            _start(log)
            _compacting(log)
            assert len(ops.held) == held + 1  # the directory, the medium's own
            ops.fail_close = n
            with pytest.raises(OSError, match="Errno 5"):
                log.close()
            assert list(ops.held.values()) == [str(root)], n
