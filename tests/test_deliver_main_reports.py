"""`python -m gregoreo deliver` and the `ingest` it reports to, in this process
(tests/deliver_runs.py).

`ingest` is a real one on a thread (tests/serving_port.py), or tests/answering_port.py, which
says what the test wrote, or away. The exit codes follow from how the reports went.
"""

import errno
import os
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import NoReturn, override

import pytest

from gregoreo.__main__ import main
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain import Delivered, Receipt
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config
from tests.answering_port import AnsweringPort, Said, ack, ended
from tests.deliver_runs import (
    NEWS,
    T,
    arguments,
    assert_journaled,
    config_in,
    deliver,
    final_states,
    keep,
    open_files,
    refused,
    written,
)
from tests.port_client import socket_directory
from tests.serving_port import Serving
from tests.stores import disk_events


@pytest.fixture
def config(tmp_path: Path) -> Path:
    return config_in(tmp_path)


@pytest.fixture
def data(tmp_path: Path) -> Path:
    directory = tmp_path / "data"
    directory.mkdir()
    return directory


@pytest.fixture
def port() -> Iterator[Path]:
    """Where `ingest` would listen."""
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def kept(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    return keep(monkeypatch)


def test_what_deliver_journaled_ingest_has_as_delivered_and_no_start_tells_it_again(
    tmp_path: Path, config: Path, data: Path, port: Path, kept: list[object]
) -> None:
    fired, resolved = written(config, data)
    journal, again = tmp_path / "journal.jsonl", tmp_path / "again.jsonl"
    before = time.time_ns() // 1_000_000
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config), lambda: T + 60_000) as store,
    ):
        serving = Serving(store, port)
        try:
            assert deliver(data, journal, port)[0] == 0
            assert deliver(data, again, port)[0] == 0
        finally:
            serving.end()
        assert len(store.owed) == 0
    after = time.time_ns() // 1_000_000
    assert_journaled(journal, config, fired, resolved)
    assert again.read_bytes() == b""
    [one] = [r.event for r in disk_events(data) if isinstance(r.event, Delivered)]
    assert [delivery.name.lsn for delivery in one.deliveries] == [fired, resolved]
    for delivery in one.deliveries:
        assert delivery.receipts == (Receipt("journal", "journal", "journal.jsonl"),)
        assert before <= delivery.at <= after  # the machine's clock, in milliseconds
    assert open_files(data, journal) == []
    assert final_states(kept) == [Deliverer.State.STOPPED] * 2


def test_deliver_leaves_no_stream_open(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, config: Path, data: Path, port: Path
) -> None:
    written(config, data)
    with AnsweringPort(port, Said(NEWS, ack(2))) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        assert deliver(data, tmp_path / "journal.jsonl", port)[0] == 0
        assert len(peer.frames) == 1
        assert peer.sees_the_end()


def test_with_ingest_away_a_stop_exits_0_and_the_next_start_tells_it_again(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    port: Path,
) -> None:
    fired, resolved = written(config, data)
    journal = tmp_path / "journal.jsonl"
    tries: list[Path] = []

    def connect(path: Path, _timeout: float) -> NoReturn:
        tries.append(path)
        raise ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused")

    monkeypatch.setattr("gregoreo.deliver.compose.connect", connect)
    assert deliver(data, journal, port)[0] == 0
    assert tries == [port] * 2  # the poll's, and one more at the stop
    assert capsys.readouterr() == ("", "")
    assert_journaled(journal, config, fired, resolved)
    first = journal.read_bytes()
    assert deliver(data, journal, port)[0] == 0
    assert journal.read_bytes() == first * 2


def test_a_frame_that_ingest_blames_exits_70_with_its_text(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    port: Path,
    kept: list[object],
) -> None:
    written(config, data)
    with AnsweringPort(port, Said(NEWS, ended(4, "the count is off"), ends=True)) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        err = refused(capsys, data, tmp_path / "journal.jsonl", port, 70)
        assert len(peer.frames) == 1
    assert err.startswith(f"socket {port}: ")
    assert "the count is off" in err
    assert final_states(kept) == [Deliverer.State.FAILED]


def test_a_frame_blamed_at_the_stop_exits_70_too(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    port: Path,
) -> None:
    written(config, data)
    blames = Said(NEWS, ended(4, "the count is off"), ends=True)
    with AnsweringPort(port, Said(ends=True), blames) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        err = refused(capsys, data, tmp_path / "journal.jsonl", port, 70)
    assert "the count is off" in err


def test_a_journal_that_fails_is_reported_before_the_exit(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    port: Path,
) -> None:
    written(config, data)
    journal = tmp_path / "journal.jsonl"

    def failing(_fd: int) -> None:
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(os, "fsync", failing)
    with AnsweringPort(port, Said(NEWS, ack(1))) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        err = refused(capsys, data, journal, port, 70)
        [(_, frame)] = peer.frames
    assert err == f"journal {journal}: Input/output error\n"
    assert frame[4] == 3  # KIND: DELIVERY_FAILED
    assert b"[Errno 5] Input/output error" in frame


@pytest.mark.parametrize(
    ("receipts", "why"),
    [
        (lambda: [Receipt("a", "b", "c")] * 17, "17 receipts"),
        (lambda: [Receipt("a", "b", "c" * 1_025)], "1025 bytes"),
    ],
    ids=["too many", "too long"],
)
def test_receipts_no_report_can_hold_are_a_failure_and_exit_70(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    port: Path,
    receipts: Callable[[], list[Receipt]],
    why: str,
) -> None:
    class Boasting(Journal):
        @override
        def notify(
            self, notification: AuditedNotification, position: AuditPosition
        ) -> Sequence[Receipt]:
            super().notify(notification, position)
            return receipts()

    written(config, data)
    journal = tmp_path / "journal.jsonl"
    monkeypatch.setattr("gregoreo.deliver.compose.Journal", Boasting)
    with AnsweringPort(port, Said(NEWS, ack(1))) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        err = refused(capsys, data, journal, port, 70)
        [(_, frame)] = peer.frames
    assert err.startswith(f"journal {journal}: ")
    assert why in err
    assert (frame[4], why.encode() in frame) == (3, True)  # KIND: DELIVERY_FAILED


def test_damage_exits_65_after_what_came_before_it_was_told_and_reported(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    port: Path,
) -> None:
    fired, resolved = written(config, data)
    with DiskMedium(data) as medium:
        file = medium.open(AUDIT)
        list(file.recover())
        file.append(RecordType.AUDIT, b"\x00x")
        file.close()
    journal = tmp_path / "journal.jsonl"
    with AnsweringPort(port, Said(NEWS, ack(2))) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        # The follower may look twice before it believes the damage, so a stop waits here.
        waits = iter(range(10))
        monkeypatch.setattr(threading.Event, "wait", lambda *_: next(waits) < 0)
        assert main(arguments(data, journal, port), on_signal=lambda *_: None) == 65
        err = capsys.readouterr().err
        assert len(peer.frames) == 1
    assert err.startswith(f"data directory {data}: audit.log can't be followed: ")
    assert_journaled(journal, config, fired, resolved)
