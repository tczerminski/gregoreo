"""The NotificationSink contract, run on the fake (`MemorySink`) and on the real
adapter (`Journal` on a file in `tmp_path`), so the fake cannot drift from it.

A sink holds notifications in the order it was given them, reports the
position of the last one it holds (on start: where `Deliverer` resumes), and
after a failed notify holds nothing later than that notification: on
reopen, the position is the previous one, or the failed notification's if
it reached the sink whole (a journal line written, its sync failed), never a
later one. A write that fails partway may leave the notification held or
not (half a journal line is none), never a later one. A failed notify also
refuses the next notify until a reopen.
"""

import errno
import os
from collections.abc import Iterator
from pathlib import Path
from typing import NoReturn

import pytest

from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.ports import NotificationSink
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from tests.deliver_fakes import JOURNAL_OPEN, MemorySink, WriteFailure, removal, transition


class _Fake:
    # Sinks typed by the port both kinds share, so a test drives either alike.
    def open(self) -> NotificationSink:
        return MemorySink()

    def reopen(self, sink: NotificationSink) -> NotificationSink:
        assert isinstance(sink, MemorySink)
        return MemorySink(sink.lines)

    def fail_next(self, sink: NotificationSink) -> None:
        assert isinstance(sink, MemorySink)
        sink.fail_after = 0

    def fail_next_write(self, sink: NotificationSink) -> None:
        assert isinstance(sink, MemorySink)
        sink.fail_after, sink.fails = 0, "write"


class _Real:
    def __init__(self, path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.path = path
        self.monkeypatch = monkeypatch
        self.writes = WriteFailure()
        monkeypatch.setattr(JOURNAL_OPEN, self.writes.open, raising=False)

    def open(self) -> Journal:
        self.last = Journal(self.path)
        return self.last

    def reopen(self, sink: NotificationSink) -> Journal:
        assert isinstance(sink, Journal)
        sink.close()
        return self.open()

    def fail_next(self, sink: NotificationSink) -> None:
        assert isinstance(sink, Journal)
        real = os.fsync

        def failing(_fd: int) -> NoReturn:
            # Once: the sync after the next line's write.
            self.monkeypatch.setattr(os, "fsync", real)
            raise OSError(errno.EIO, "Input/output error")

        self.monkeypatch.setattr(os, "fsync", failing)

    def fail_next_write(self, sink: NotificationSink) -> None:
        assert isinstance(sink, Journal)
        self.writes.armed = True


@pytest.fixture(params=["fake", "real"])
def kind(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[_Fake | _Real]:
    if request.param == "fake":
        yield _Fake()
        return
    real = _Real(tmp_path / "journal", monkeypatch)
    yield real
    # The journal a test opened last is closed here, not left to the collector.
    real.last.close()


def test_a_new_sink_has_no_last_position(kind: _Fake | _Real) -> None:
    sink = kind.open()
    assert sink.last_position() is None
    assert kind.reopen(sink).last_position() is None


def test_the_last_position_is_the_last_notified(kind: _Fake | _Real) -> None:
    sink = kind.open()
    sink.notify(transition(1), (10, 0))
    assert sink.last_position() == (10, 0)
    sink.notify(removal(2), (10, 1))
    sink.notify(transition(3), (250, 0))
    assert sink.last_position() == (250, 0)


def test_a_reopened_sink_reports_the_last_position_it_holds(kind: _Fake | _Real) -> None:
    sink = kind.open()
    sink.notify(transition(1), (10, 0))
    sink.notify(removal(2), (40, 2))
    sink = kind.reopen(sink)
    assert sink.last_position() == (40, 2)
    sink.notify(transition(3), (90, 0))
    assert kind.reopen(sink).last_position() == (90, 0)


def test_a_failed_notify_holds_nothing_new(kind: _Fake | _Real) -> None:
    sink = kind.open()
    sink.notify(transition(1), (10, 0))
    kind.fail_next(sink)
    with pytest.raises(OSError, match="Input/output error") as raised:
        sink.notify(removal(2), (20, 0))
    assert raised.value.errno == errno.EIO
    # Refused until reopened, and the refusal keeps nothing.
    with pytest.raises(IllegalTransition):
        sink.notify(transition(3), (30, 0))
    sink = kind.reopen(sink)
    # The failed line reached the sink whole, so it is what the sink holds
    # last; the refused one is not there.
    assert sink.last_position() == (20, 0)
    sink.notify(transition(4), (40, 0))
    assert kind.reopen(sink).last_position() == (40, 0)


def test_a_failed_write_holds_nothing_new(kind: _Fake | _Real) -> None:
    sink = kind.open()
    sink.notify(transition(1), (10, 0))
    kind.fail_next_write(sink)
    with pytest.raises(OSError, match="No space left on device") as raised:
        sink.notify(removal(2), (20, 0))
    assert raised.value.errno == errno.ENOSPC
    # The live sink still says what it held before: half a line is no position.
    assert sink.last_position() == (10, 0)
    with pytest.raises(IllegalTransition):
        sink.notify(transition(3), (30, 0))
    sink = kind.reopen(sink)
    assert sink.last_position() in ((10, 0), (20, 0))
    sink.notify(transition(4), (40, 0))
    assert kind.reopen(sink).last_position() == (40, 0)
