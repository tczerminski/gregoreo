"""`python -m gregoreo deliver --data DIR --journal FILE --socket PATH`: the command, in this
process (tests/deliver_runs.py).

Real adapters throughout: a data directory written by `open_store`, a journal file, and a
socket where nobody listens. What `deliver` reports to an `ingest` that is there is
tests/test_deliver_main_reports.py; the real process, beside a real `ingest` and `query`, is
tests/test_end_to_end.py (`-m process`).

Beside `main`, the same composition by hand: the crash sweep
over every cut of a journal, and `deliver` started before `ingest`.

Every refusal asserts its one line on stderr, so argparse's own
refusal of an unknown command cannot pass for it, and that `tmp_path` is
byte for byte as it was.
"""

import errno
import json
import os
import signal
import socket
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NoReturn

import pytest

from gregoreo.__main__ import main
from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from tests.answering_port import AnsweringPort, Said, ack
from tests.deliver_fakes import MemoryReports, WallClock
from tests.deliver_runs import (
    NEWS,
    AtOnce,
    T,
    appended,
    arguments,
    assert_journaled,
    config_in,
    deliver,
    final_states,
    keep,
    open_files,
    refused,
    tree,
    written,
)
from tests.port_client import socket_directory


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


def test_deliver_journals_what_a_real_log_holds_and_exits_0(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    config: Path,
    data: Path,
    kept: list[object],
    port: Path,
) -> None:
    fired, resolved = written(config, data)
    before = tree(data)
    journal = tmp_path / "journal.jsonl"
    code, signals = deliver(data, journal, port)
    assert code == 0
    assert sorted(signals.installed) == sorted([signal.SIGTERM, signal.SIGINT])
    assert capsys.readouterr().out == ""
    assert_journaled(journal, config, fired, resolved)
    assert open_files(data, journal) == []
    assert final_states(kept) == [Deliverer.State.STOPPED]
    assert tree(data) == before  # read-only (ADR 0065)


def test_a_missing_data_directory_is_refused_with_2_and_writes_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, port: Path
) -> None:
    missing = tmp_path / "nowhere"
    before = tree(tmp_path)
    err = refused(capsys, missing, tmp_path / "journal.jsonl", port, 2)
    assert err == f"data directory {missing}: No such file or directory: {missing}\n"
    assert tree(tmp_path) == before  # the data directory is checked before the journal opens


def test_a_journal_in_a_missing_directory_is_refused_with_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path, port: Path
) -> None:
    journal = tmp_path / "nowhere" / "journal.jsonl"
    before = tree(tmp_path)
    err = refused(capsys, data, journal, port, 2)
    assert err == f"journal {journal}: No such file or directory: {journal}\n"
    assert tree(tmp_path) == before


def test_a_journal_that_is_a_directory_is_refused_with_2(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path, kept: list[object], port: Path
) -> None:
    journal = tmp_path / "journal.d"
    journal.mkdir()
    before = tree(tmp_path)
    err = refused(capsys, data, journal, port, 2)
    assert err == f"journal {journal}: Is a directory: {journal}\n"
    assert tree(tmp_path) == before
    assert open_files(data) == []  # the medium, opened first, is closed again
    assert final_states(kept) == []


def test_damage_in_the_audit_exits_65(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path, kept: list[object], port: Path
) -> None:
    # A log that is not an audit (a record and no header first): damage the
    # follower believes on its first poll (tests/test_audit_follower.py).
    with DiskMedium(data) as medium:
        file = medium.open(AUDIT)
        list(file.recover())
        file.append(RecordType.AUDIT, b"\x00x")
        file.close()
    before = tree(data)
    with DiskMedium(data, read_only=True) as reader:
        follower = AuditFollower(reader)
        assert follower.poll() == []
        problem = follower.problem
    assert problem is not None
    assert open_files(data) == []  # nothing this test opened stays open
    journal = tmp_path / "journal.jsonl"
    err = refused(capsys, data, journal, port, 65)
    assert err == f"data directory {data}: audit.log can't be followed: {problem}\n"
    assert journal.read_bytes() == b""
    assert tree(data) == before
    assert open_files(data, journal) == []
    assert final_states(kept) == [Deliverer.State.FAILED]


def test_a_journal_write_failure_exits_70(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
    kept: list[object],
    port: Path,
) -> None:
    written(config, data)  # its syncs run before the failure is installed

    def failing(_fd: int) -> None:
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(os, "fsync", failing)
    journal = tmp_path / "journal.jsonl"
    err = refused(capsys, data, journal, port, 70)
    assert err == f"journal {journal}: Input/output error\n"
    # The line was written, its sync failed: fail-stop after the first one.
    assert journal.read_bytes().count(b"\n") == 1
    assert open_files(data, journal) == []
    assert final_states(kept) == [Deliverer.State.FAILED]


def test_an_io_error_opening_the_data_exits_70(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    data: Path,
    port: Path,
) -> None:
    # Patched where `deliver` opens its medium, as `query`'s EIO test patches
    # its own opening (tests/test_query_main.py): EIO is the disk failing,
    # not the arguments, so 70, which a supervisor restarts.
    def failing(*_args: object, **_options: object) -> NoReturn:
        raise OSError(errno.EIO, "Input/output error", str(data))

    monkeypatch.setattr("gregoreo.deliver.compose.DiskMedium", failing)
    journal = tmp_path / "journal.jsonl"
    before = tree(tmp_path)
    err = refused(capsys, data, journal, port, 70)
    assert err == f"data directory {data}: Input/output error: {data}\n"
    assert tree(tmp_path) == before


def test_deliver_polls_again_until_a_stop_arrives(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, config: Path, data: Path, port: Path
) -> None:
    """A sample written while `deliver` runs is journaled by its next poll, one
    200 ms wait after the first, and a stop asked during a poll ends the run
    when that poll is done, with no further wait."""
    [fired] = appended(config, data, (T, 0.95))
    handlers: dict[int, Callable[[int, object], object]] = {}
    timeouts: list[float | None] = []
    resolved: list[int] = []
    polls = 0
    poll = AuditFollower.poll

    # Never blocks: the run is deterministic.
    def wait(self: threading.Event, timeout: float | None = None) -> bool:
        timeouts.append(timeout)
        return self.is_set()

    def counted(self: AuditFollower, max_writes: int | None = None) -> list[AuditEntry]:
        nonlocal polls
        polls += 1
        if polls == 2:
            assert sorted(handlers) == sorted([signal.SIGTERM, signal.SIGINT])
            resolved.extend(appended(config, data, (T + 15_000, 0.5)))
            handlers[signal.SIGTERM](signal.SIGTERM, None)
        return poll(self, max_writes)

    monkeypatch.setattr(threading.Event, "wait", wait)
    monkeypatch.setattr(AuditFollower, "poll", counted)
    journal = tmp_path / "journal.jsonl"
    with AnsweringPort(port, Said(NEWS, ack(1)), Said(ack(2))) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        code = main(arguments(data, journal, port), on_signal=handlers.__setitem__)
    assert code == 0
    assert peer.timeouts == [10.0]  # seconds `ingest` has for a report; one stream for both
    assert polls == 2
    assert timeouts == [0.2]
    assert_journaled(journal, config, fired, *resolved)


def test_a_stop_asked_in_the_wait_is_followed_by_one_last_poll(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, config: Path, data: Path, port: Path
) -> None:
    fired = appended(config, data, (T, 0.95))
    handlers: dict[int, Callable[[int, object], object]] = {}
    resolved: list[int] = []

    def wait(self: threading.Event, _timeout: float) -> bool:
        assert not resolved, "a wait after the stop"
        resolved.extend(appended(config, data, (T + 15_000, 0.5)))
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        return self.is_set()

    monkeypatch.setattr(threading.Event, "wait", wait)
    journal = tmp_path / "journal.jsonl"
    with AnsweringPort(port, Said(NEWS, ack(1)), Said(ack(2))) as peer:
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        assert main(arguments(data, journal, port), on_signal=handlers.__setitem__) == 0
    assert_journaled(journal, config, *fired, *resolved)


def test_a_file_this_writer_did_not_write_is_appended_to(
    tmp_path: Path, config: Path, data: Path, port: Path
) -> None:
    # Nothing is read back from the journal, so nothing in it can be refused.
    fired, resolved = written(config, data)
    journal = tmp_path / "journal.jsonl"
    journal.write_bytes(b"{}\nno journal")
    assert deliver(data, journal, port)[0] == 0
    ours = tmp_path / "ours.jsonl"
    ours.write_bytes(journal.read_bytes().removeprefix(b"{}\nno journal\n"))
    assert_journaled(ours, config, fired, resolved)


def journaled(data: Path, journal: Path) -> None:
    """One `deliver` run over `journal`, its reports lost: open, one poll, close."""
    with DiskMedium(data, base_of, read_only=True) as medium:
        sink = Journal(journal)
        try:
            source = FollowedAudit(AuditFollower(medium))
            Deliverer(source, sink, MemoryReports(None), WallClock()).poll()
        finally:
            sink.close()


def test_after_every_cut_of_the_journal_all_that_is_owed_is_told_again(
    tmp_path: Path, config: Path, data: Path
) -> None:
    """A crash sweep: `deliver` killed at every byte of its journal before it reported
    anything, then started again. What the file held stays byte for byte, a torn line stands
    alone after its seal, and all that the audit owes follows, each once: the audit has no
    `Delivered`, and the journal is not asked."""
    appended(config, data, (T, 0.95), (T + 15_000, 0.5), (T + 30_000, 0.95), (T + 45_000, 0.5))
    full = tmp_path / "full.jsonl"
    journaled(data, full)
    raw = full.read_bytes()
    assert raw.count(b"\n") == 4
    journal = tmp_path / "journal.jsonl"
    for cut in range(len(raw) + 1):
        held = raw[:cut]
        sealed = held if held.endswith(b"\n") or not held else held + b"\n"
        journal.write_bytes(held)
        journaled(data, journal)
        assert journal.read_bytes() == sealed + raw, cut


def test_deliver_started_before_ingest_follows_from_the_first_write(
    tmp_path: Path, config: Path, data: Path
) -> None:
    journal = tmp_path / "journal.jsonl"
    with DiskMedium(data, base_of, read_only=True) as medium:
        sink = Journal(journal)
        try:
            source = FollowedAudit(AuditFollower(medium))
            deliverer = Deliverer(source, sink, MemoryReports(), WallClock())
            assert deliverer.poll() == 0
            assert deliverer.state is Deliverer.State.FOLLOWING
            [fired] = appended(config, data, (T, 0.95))
            assert deliverer.poll() == 1
        finally:
            sink.close()
    [line] = journal.read_bytes().splitlines()
    assert (json.loads(line)["lsn"], json.loads(line)["to"]) == (fired, "firing")


def test_deliver_on_an_empty_data_directory_exits_0(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path, kept: list[object], port: Path
) -> None:
    journal = tmp_path / "journal.jsonl"
    before = tree(data)
    assert deliver(data, journal, port)[0] == 0
    assert capsys.readouterr() == ("", "")
    assert journal.read_bytes() == b""
    assert tree(data) == before
    assert final_states(kept) == [Deliverer.State.STOPPED]


@pytest.mark.parametrize("missing", ["--data", "--journal", "--socket"])
def test_deliver_without_one_of_its_arguments_is_a_usage_error(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path, port: Path, missing: str
) -> None:
    given = arguments(data, tmp_path / "journal.jsonl", port)
    at = given.index(missing)
    del given[at : at + 2]
    with pytest.raises(SystemExit) as exited:
        main(given, on_signal=AtOnce())
    assert exited.value.code == 2
    assert f"the following arguments are required: {missing}" in capsys.readouterr().err


# --- the socket's path ----------------------------------------------------------------------


@pytest.mark.parametrize("what", ["too long", "a file", "a directory"])
def test_a_path_that_cannot_be_a_socket_s_is_refused_with_2_and_writes_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path, port: Path, what: str
) -> None:
    if what == "too long":  # the kernel holds 107 bytes, and these are not 107 characters
        port = port.with_name("ż" * ((108 - len(os.fsencode(port.parent)) - 1 + 1) // 2))
        assert len(os.fsencode(port)) in (108, 109)
        assert len(str(port)) < 107
    elif what == "a file":
        port.write_bytes(b"no socket")
    else:
        port.mkdir()
    before = tree(tmp_path)
    err = refused(capsys, data, tmp_path / "journal.jsonl", port, 2)
    assert err.startswith(f"socket {port}: ")
    assert tree(tmp_path) == before


@pytest.mark.parametrize("what", ["nothing", "no directory", "a stale socket", "107 bytes"])
def test_a_socket_that_is_not_there_yet_is_waited_for(
    tmp_path: Path, config: Path, data: Path, port: Path, what: str
) -> None:
    # `ingest` makes it when it starts, and its directory is a volume that comes when it does.
    if what == "no directory":
        port = port.parent / "later" / "port"
    elif what == "a stale socket":
        with socket.socket(socket.AF_UNIX) as gone:
            gone.bind(str(port))
    elif what == "107 bytes":
        port = port.with_name("p" * (107 - len(os.fsencode(port.parent)) - 1))
        assert len(os.fsencode(port)) == 107
    fired, resolved = written(config, data)
    journal = tmp_path / "journal.jsonl"
    assert deliver(data, journal, port)[0] == 0
    assert_journaled(journal, config, fired, resolved)
