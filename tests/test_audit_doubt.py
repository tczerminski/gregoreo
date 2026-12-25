"""An audit that `deliver` cannot read to its end tells nothing until it can.

The follower never raises what the disk does: it gives what it had read and keeps the error as
its `doubt`. That may be the first part of the audit, with old alerts in it, while the
`Delivered`s that name them stand further on. So `deliver` tells nothing of it, keeps what it
folded and reads on at the next poll. Damage is a doubt too, at its first look.

A real store writes the audit to a disk, and the real follower reads it through `FailingReads`.
"""

import errno
import functools
import signal
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import override

import pytest

from gregoreo.__main__ import main
from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from tests.answering_port import AnsweringPort, Said, ack
from tests.deliver_fakes import MemoryReports, MemorySink, WallClock
from tests.deliver_runs import NEWS, arguments, assert_journaled, config_in, written
from tests.delivering import report_all
from tests.port_client import socket_directory
from tests.stores import open_test_store
from tests.stores import written as appended

CPU = {"__name__": "cpu"}
FOR_EVER = sys.maxsize
D = Deliverer.State


class FailingReads(FileOps):
    """EIO at each read from byte `at` of a file on, for the next `times`. The follower reads
    a record at a time, so a poll gives every write before `at`."""

    at = times = 0
    error = OSError(errno.EIO, "Input/output error")

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if self.times and offset >= self.at:
            self.times -= 1
            raise self.error
        return super().pread(fd, n, offset)


class Shard:
    """A store on a disk, and a `deliver` over its audit."""

    def __init__(self, path: Path) -> None:
        self.path = path / AUDIT
        self.medium = DiskMedium(path, base_of)
        self.store = open_test_store(self.medium, [Check("cpu", CPU, 0.9)])
        self._time = 0
        self.reads = FailingReads()
        follower = AuditFollower(DiskMedium(self.path.parent, read_only=True, ops=self.reads))
        self.sink, self.reports = MemorySink(), MemoryReports()
        self.deliverer = Deliverer(FollowedAudit(follower), self.sink, self.reports, WallClock())

    def alerts(self, count: int) -> list[int]:
        """`count` notifications, each decided by a sample and in a write of its own."""
        lsns = []
        for _ in range(count):
            self._time += 1
            lsns.append(appended(self.store, CPU, self._time, float(self._time % 2)))
        return lsns

    def writes(self) -> dict[int, int]:
        """Where each write of the audit begins, by the LSN of its last entry."""
        follower = AuditFollower(DiskMedium(self.path.parent, read_only=True))
        entries = follower.poll()
        return {entry.lsn: at for entry, at in zip(entries, follower.last_offsets, strict=True)}

    def fails_at(self, lsn: int, times: int) -> None:
        self.reads.at, self.reads.times = self.writes()[lsn], times

    def polls(self, times: int) -> list[int]:
        return [self.deliverer.poll() for _ in range(times)]

    def state(self) -> Deliverer.State:
        return self.deliverer.state

    @property
    def told(self) -> list[int]:
        return [told.lsn for _, told in self.sink.lines]

    @property
    def reported(self) -> list[list[int]]:
        return [[name.lsn for name in names] for names in self.reports.told]


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    shard = Shard(tmp_path)
    yield shard
    shard.store.close()
    shard.medium.close()


@pytest.mark.parametrize("times", [1, 3])
@pytest.mark.parametrize("read", [0, 50, 250])
def test_a_start_that_could_not_read_on_tells_only_what_is_owed(
    shard: Shard, read: int, times: int
) -> None:
    lsns = shard.alerts(300)
    report_all(shard.store)
    owed = shard.alerts(2)
    shard.fails_at(lsns[read], times)
    for _ in range(times):
        assert shard.polls(1) == [0]
        assert (shard.told, shard.reported) == ([], [])
        assert shard.state() is D.STARTING  # its audit is not read yet
    assert shard.polls(2) == [2, 0]
    assert (shard.told, shard.reported) == (owed, [owed])
    assert shard.state() is D.FOLLOWING


def test_an_error_that_lasts_tells_nothing_until_the_stop(shard: Shard) -> None:
    lsns = shard.alerts(300)
    report_all(shard.store)
    shard.fails_at(lsns[150], FOR_EVER)
    assert shard.polls(20) == [0] * 20
    assert shard.state() is D.STARTING
    shard.deliverer.stop()
    assert shard.state() is D.STOPPED
    assert (shard.told, shard.reported) == ([], [])


def test_an_error_without_a_text_is_a_doubt_too(shard: Shard) -> None:
    lsns = shard.alerts(3)
    report_all(shard.store)
    shard.reads.error = OSError()
    shard.fails_at(lsns[1], 1)
    assert shard.polls(1) == [0]
    assert shard.state() is D.STARTING
    assert shard.polls(1) == [0]
    assert (shard.told, shard.state()) == ([], D.FOLLOWING)


@pytest.mark.parametrize("times", [1, 3])
def test_an_error_while_following_holds_back_what_was_read(shard: Shard, times: int) -> None:
    first = shard.alerts(2)
    assert shard.polls(2) == [2, 0]
    report_all(shard.store)
    # Another delivers both of these, and the second one's write can't be read.
    _, second = shard.alerts(2)
    report_all(shard.store)
    [owed] = shard.alerts(1)
    shard.fails_at(second, times)
    for _ in range(times):
        assert shard.polls(1) == [0]
        assert (shard.told, shard.state()) == (first, D.FOLLOWING)
    assert shard.polls(2) == [1, 0]
    assert shard.told == [*first, owed]


def test_an_error_while_nothing_is_owed_ends_nothing(shard: Shard) -> None:
    told = shard.alerts(1)
    assert shard.polls(1) == [1]
    shard.fails_at(told[0], 2)
    assert shard.polls(3) == [0, 0, 0]
    assert (shard.told, shard.state()) == (told, D.FOLLOWING)


def test_what_is_in_flight_is_reported_all_the_same(shard: Shard) -> None:
    first = shard.alerts(2)
    shard.reports.away = True
    assert shard.polls(1) == [2]
    later = shard.alerts(2)
    shard.fails_at(later[1], 3)
    assert shard.polls(1) == [0]
    assert (shard.reported, shard.state()) == ([first] * 2, D.REPORTING)
    shard.reports.away = False
    assert shard.polls(1) == [0]
    assert (shard.reported, shard.state()) == ([first] * 3, D.FOLLOWING)
    assert shard.polls(1) == [0]  # nothing in flight, and the audit still not read
    assert (shard.told, shard.reported) == (first, [first] * 3)
    assert shard.polls(2) == [2, 0]
    assert shard.told == [*first, *later]


def test_damage_is_doubted_before_what_stands_before_it_is_told(shard: Shard) -> None:
    lsns = shard.alerts(300)
    at = shard.writes()[lsns[150]]
    shard.store.close()
    data = bytearray(shard.path.read_bytes())
    data[at] ^= 0xFF
    shard.path.write_bytes(data)
    assert shard.polls(1) == [0]
    assert (shard.told, shard.state()) == ([], D.STARTING)
    assert shard.polls(1) == [100]
    with pytest.raises(AuditDamaged):
        shard.deliverer.poll()
    assert shard.told == lsns[:150]
    assert shard.state() is D.FAILED


def test_a_write_that_is_still_arriving_is_no_doubt(shard: Shard) -> None:
    # As a killed `ingest` leaves it, until its next start: what is owed goes out meanwhile.
    owed = shard.alerts(3)
    shard.store.close()
    data = shard.path.read_bytes()
    at = shard.writes()[owed[-1]]
    shard.path.write_bytes(data[: at + (len(data) - at) // 2])
    assert shard.polls(2) == [2, 0]
    assert shard.told == owed[:2]
    assert shard.state() is D.FOLLOWING


@pytest.mark.parametrize("times", [1, FOR_EVER], ids=["once", "for ever"])
def test_the_process_waits_for_an_audit_it_cannot_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, times: int
) -> None:
    config, data, journal = config_in(tmp_path), tmp_path / "data", tmp_path / "journal.jsonl"
    data.mkdir()
    fired, resolved = written(config, data)
    reads = FailingReads()
    follower = AuditFollower(DiskMedium(data, read_only=True))
    follower.poll()
    reads.at, reads.times = follower.last_offsets[-1], times
    monkeypatch.setattr(
        "gregoreo.deliver.compose.DiskMedium", functools.partial(DiskMedium, ops=reads)
    )
    handlers: dict[int, Callable[[int, object], object]] = {}
    lines: list[int] = []

    def wait(_self: threading.Event, _timeout: float) -> None:
        lines.append(journal.read_bytes().count(b"\n"))
        if len(lines) == 3:
            handlers[signal.SIGTERM](signal.SIGTERM, None)

    monkeypatch.setattr(threading.Event, "wait", wait)
    with (
        socket_directory() as directory,
        AnsweringPort(directory / "port", Said(NEWS, ack(2))) as peer,
    ):
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        given = arguments(data, journal, directory / "port")
        assert main(given, on_signal=handlers.__setitem__) == 0
        frames = len(peer.frames)
    if times == 1:
        assert (lines, frames) == ([0, 2, 2], 1)
        assert_journaled(journal, config, fired, resolved)
    else:
        assert (lines, frames) == ([0, 0, 0], 0)
        assert journal.read_bytes() == b""
