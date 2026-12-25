"""The NotificationSink contract, run on the fake (`MemorySink`) and on the real
adapter (`Journal` on a file in `tmp_path`), so the fake cannot drift from it.

A sink takes notifications in the order it is given them, holds each with its position, and
gives the receipts of each that went out. A failed notify gives none: it raises, and the
sink holds nothing later than that notification. A write that fails partway may leave the
notification held or not (half a journal line is none), never a later one. A failed notify
also refuses the next one until a reopen. What a sink holds from before changes nothing of
what it takes: nobody asks it where it stands.
"""

import errno
import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import NoReturn

import pytest

from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.ports import NotificationSink
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import Receipt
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

    def held(self, sink: NotificationSink) -> list[AuditPosition]:
        assert isinstance(sink, MemorySink)
        return [position for position, _ in sink.lines]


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

    def held(self, _sink: NotificationSink) -> list[AuditPosition]:
        whole = []
        for line in self.path.read_bytes().splitlines():
            try:
                read = json.loads(line)
            except ValueError:  # half a line
                continue
            whole.append((read["audit_offset"], read["audit_index"]))
        return whole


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


def test_a_sink_holds_what_it_was_given_in_order(kind: _Fake | _Real) -> None:
    sink = kind.open()
    assert kind.held(sink) == []
    sink.notify(transition(1), (10, 0))
    sink.notify(removal(2), (10, 1))
    assert kind.held(sink) == [(10, 0), (10, 1)]
    sink = kind.reopen(sink)
    # Told again, as after a crash: taken as any other, before what it holds or not.
    for position in ((250, 0), (10, 1), (10, 0)):
        sink.notify(transition(1), position)
    assert kind.held(sink) == [(10, 0), (10, 1), (250, 0), (10, 1), (10, 0)]


def test_each_notify_gives_its_receipts(kind: _Fake | _Real) -> None:
    sink = kind.open()
    given = [sink.notify(transition(1), (10, 0)), sink.notify(removal(2), (20, 0))]
    for receipts in given:
        assert len(receipts) == 1
        assert isinstance(receipts[0], Receipt)


@pytest.mark.parametrize("fails", ["sync", "write"])
def test_a_failed_notify_holds_nothing_later(kind: _Fake | _Real, fails: str) -> None:
    sink = kind.open()
    sink.notify(transition(1), (10, 0))
    if fails == "sync":
        kind.fail_next(sink)
        code, held = errno.EIO, [(10, 0), (20, 0)]  # its line reached the sink whole
    else:
        kind.fail_next_write(sink)
        code, held = errno.ENOSPC, [(10, 0)]
    with pytest.raises(OSError, match=os.strerror(code)) as raised:
        sink.notify(removal(2), (20, 0))
    assert raised.value.errno == code
    assert kind.held(sink) == held
    # Refused until reopened, and the refusal keeps nothing.
    with pytest.raises(IllegalTransition):
        sink.notify(transition(3), (30, 0))
    assert kind.held(sink) == held
    sink = kind.reopen(sink)
    sink.notify(transition(4), (40, 0))
    assert kind.held(sink) == [*held, (40, 0)]
