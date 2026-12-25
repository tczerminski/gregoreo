"""`python -m gregoreo deliver --data DIR --journal FILE --socket PATH`: the command, in this
process.

`main` runs with an `on_signal` that calls the handler at once, as SIGTERM
arriving right after the handlers are installed would: one poll runs, then
`deliver` stops. Real adapters throughout: a data directory written by
`open_store`, a journal file, and a socket. Nobody listens there but where a test
says so: a real `ingest` on a thread, or tests/answering_port.py, which says what the
test wrote. The real process, beside a real
`ingest` and `query`, is tests/test_end_to_end.py (`-m process`).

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
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, NoReturn

import pytest

from gregoreo.__main__ import main
from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain import Delivered, Receipt
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config
from tests.answering_port import AnsweringPort, Said, ack, ended
from tests.deliver_fakes import MemoryReports, WallClock
from tests.port_client import socket_directory
from tests.serving_port import Serving
from tests.stores import disk_events

# The wire config tests/test_main.py uses: one check, no `independent_by`, so
# every series is in the one group {}.
CHECK = {"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}
T = 1_765_000_000_000
SERIES = {"__name__": "temp", "host": "a"}
NEWS = Owed.Summary(0, 0)  # what `ingest` says before it first acknowledges


@pytest.fixture
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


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


def tree(path: Path) -> list[tuple[str, int, int, bytes | None]]:
    """Every entry under `path`: its name, size, mode and bytes (None for a directory)."""
    return sorted(
        (
            str(p.relative_to(path)),
            p.lstat().st_size,
            p.lstat().st_mode,
            None if p.is_dir() else p.read_bytes(),
        )
        for p in path.rglob("*")
    )


def appended(config: Path, data: Path, *samples: tuple[int, float]) -> list[int]:
    """`samples` (timestamp, value) of SERIES written by a store on `data`; their LSNs."""
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config), lambda: T + 60_000) as store,
    ):
        lsns = [store.append(SERIES, timestamp, value) for timestamp, value in samples]
    admitted = [lsn for lsn in lsns if lsn is not None]
    assert len(admitted) == len(lsns), lsns
    return admitted


def written(config: Path, data: Path) -> list[int]:
    """hot fires at T on 0.95 and resolves at T + 15 s on 0.5; the samples' LSNs."""
    return appended(config, data, (T, 0.95), (T + 15_000, 0.5))


def assert_journaled(journal: Path, config: Path, fired: int, resolved: int) -> None:
    """The journal holds exactly hot's firing at T and its resolving at T + 15 s,
    every key from the inputs (the audit positions only ordered: no input
    determines them)."""
    [check] = load_config(config).checks
    raw = journal.read_bytes()
    assert raw.endswith(b"\n")
    assert raw.count(b"\n") == 2
    first, second = (json.loads(line) for line in raw.splitlines())
    common = {
        "notification": "alert_transition",
        "check": "hot",
        "version": check.version,
        "group": {},
        "cause": "sample",
        "series": SERIES,
    }
    positions = []
    for line, lsn, states, timestamp, value in (
        (first, fired, ("ok", "firing"), T, 0.95),
        (second, resolved, ("firing", "ok"), T + 15_000, 0.5),
    ):
        offset, index = line.pop("audit_offset"), line.pop("audit_index")
        assert type(offset) is int
        assert type(index) is int
        assert offset >= 0
        assert index >= 0
        positions.append((offset, index))
        assert line == common | {
            "lsn": lsn,
            "from": states[0],
            "to": states[1],
            "timestamp": timestamp,
            "value": value,
        }
    assert positions[0] < positions[1]


@pytest.fixture
def kept(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Every `Journal`, `DiskMedium` and `Deliverer` `deliver` makes, kept alive past
    `main`.

    Without it, CPython's garbage collection would close what `deliver` left
    open as `run` returns, and a missing close would go unseen by
    `open_files`; the `Deliverer` is kept for its final state. Patched where
    the composition root names them.
    """
    held: list[object] = []

    # A subclass, not a function: the patched name stays the class, so what
    # the composition root reads from it (`Journal.Refused`) is still there.
    # One mixin before each class: its __init__ keeps the instance, then
    # hands on to the class's own.
    class Kept:
        def __init__(self, *args: Any, **options: Any) -> None:
            super().__init__(*args, **options)
            held.append(self)

    class KeptJournal(Kept, Journal):
        pass

    class KeptMedium(Kept, DiskMedium):
        pass

    class KeptDeliverer(Kept, Deliverer):
        pass

    monkeypatch.setattr("gregoreo.deliver.compose.Journal", KeptJournal)
    monkeypatch.setattr("gregoreo.deliver.compose.DiskMedium", KeptMedium)
    monkeypatch.setattr("gregoreo.deliver.compose.Deliverer", KeptDeliverer)
    return held


def final_states(kept: list[object]) -> list[Deliverer.State]:
    return [made.state for made in kept if isinstance(made, Deliverer)]


def open_files(*paths: Path) -> list[str]:
    """This process's open file descriptors that name `paths` or anything under them
    (Linux: /proc/self/fd)."""
    names = [os.path.realpath(path) for path in paths]
    held = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:  # the fd listdir itself held, closed since
            continue
        if any(target == name or target.startswith(name + os.sep) for name in names):
            held.append(target)
    return held


class AtOnce:
    """An `on_signal` that keeps each handler and calls it at once: a stop is asked
    before the first poll has run."""

    def __init__(self) -> None:
        self.installed: list[int] = []

    def __call__(self, number: int, handler: Callable[[int, object], object]) -> None:
        self.installed.append(number)
        handler(number, None)


def arguments(data: Path, journal: Path, port: Path) -> list[str]:
    return ["deliver", "--data", str(data), "--journal", str(journal), "--socket", str(port)]


def deliver(data: Path, journal: Path, port: Path) -> tuple[int, AtOnce]:
    signals = AtOnce()
    return main(arguments(data, journal, port), on_signal=signals), signals


def refused(
    capsys: pytest.CaptureFixture[str], data: Path, journal: Path, port: Path, code: int
) -> str:
    """`deliver` expected to exit `code`: nothing on stdout, one line on stderr."""
    assert deliver(data, journal, port)[0] == code
    out, err = capsys.readouterr()
    assert out == ""
    assert err.count("\n") == 1, err
    assert err.endswith("\n"), err
    return err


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


# --- beside an `ingest` ---------------------------------------------------------------------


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
