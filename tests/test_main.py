"""`python -m gregoreo ingest`: the entry point (docs/adr/0039).

Two kinds of test. Those that call `main(argv)` in this process run in the
coverage gate and reach every branch of gregoreo/__main__.py; the signal
handler is captured instead of installed (pytest owns this process's
signals), and called by the test. Those marked `process` start the real
`python -m gregoreo ingest` and kill it; they are slower and run in CI's own
step (`pytest -m process`, .github/workflows/ci.yml).
"""

import errno
import json
import os
import re
import runpy
import signal
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NoReturn, override

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import Delivered, DeliveryFailed, DeliveryRestored, Recorded
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.port import LabelledSamples, LabelledSeries
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted, parse_records
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.port.port_server import PortServer
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention, load_config
from gregoreo.verify import LogKeptMoving
from tests.background import in_background
from tests.check_facts import AT, UP, UP_IDENTITY
from tests.definitions_in_force import InForce, append_fact, config_of
from tests.ingest_process import ROOT, Gateway, IngestProcess, line_said, run_ingest, series
from tests.log_tools import delete_first, recovered
from tests.port_client import NO_FACTS, PortClient, labelled, socket_directory
from tests.small_logs import without_record
from tests.stores import disk_events, log_of, open_disk_store

CHECK = {"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}


@pytest.fixture
def config(tmp_path: Path) -> Path:
    """A config directory with one check, as `load_config` reads it."""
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
def short() -> Iterator[Path]:
    """A directory for sockets, whose path leaves room for a name."""
    with socket_directory() as directory:
        yield directory


@pytest.fixture(autouse=True)
def _elsewhere(short: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Each test in a directory of its own, with room for the name of a socket."""
    monkeypatch.chdir(short)


def tree(path: Path) -> list[tuple[str, int, int]]:
    """Every entry under `path` with its size and mode: what a refusal must leave as is."""
    return sorted(
        (str(p.relative_to(path)), p.lstat().st_size, p.lstat().st_mode) for p in path.rglob("*")
    )


def refused(capsys: pytest.CaptureFixture[str], argv: list[str], code: int = 2) -> str:
    """Run `main` expecting a refusal: exit `code` and exactly one line on stderr.

    An `ingest` that starts instead is told to stop as it installs its signal
    handlers, so it fails here with its 0 rather than serve and never return.
    """
    assert main(argv, on_signal=lambda number, handler: handler(number, None)) == code
    out, err = capsys.readouterr()
    assert out == ""
    assert err.count("\n") == 1, err
    assert err.endswith("\n"), err
    return err


def ingest_argv(config: Path, data: Path, path: Path = Path("port")) -> list[str]:
    """`ingest` on `path`; by default in the directory each test is in (`_elsewhere`)."""
    return ["ingest", "--config", str(config), "--data", str(data), "--socket", str(path)]


# --- The command line: the port's socket is the only way in ----------------------


@pytest.mark.parametrize(
    ("given", "named"),
    [
        ([], "--socket"),
        (["--socket", "port", "--port", "0"], "--port"),
        (["--socket", "port", "--host", "127.0.0.1"], "--host"),
    ],
    ids=["no socket", "a port", "a host"],
)
def test_ingest_listens_on_a_socket_and_nothing_else(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    config: Path,
    data: Path,
    short: Path,
    given: list[str],
    named: str,
) -> None:
    # Not a default path, nor an option taken and ignored: a sender still pointed at the
    # HTTP `ingest` had would find nobody there, and `ingest` would not have said why.
    before = tree(tmp_path)
    argv = ["ingest", "--config", str(config), "--data", str(data), *given]
    with pytest.raises(SystemExit) as ended:
        # Told to stop as it installs its handlers, should it start all the same.
        main(argv, on_signal=lambda number, handler: handler(number, None))
    assert ended.value.code == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert [line.partition(":")[0] for line in err.splitlines()].count("usage") == 1
    assert named in err.splitlines()[-1]  # the one line that says what is wrong
    assert (tree(tmp_path), tree(short)) == (before, [])


# --- Refusals before binding: one line naming the path, exit 2, nothing created --


def test_missing_config_directory_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path
) -> None:
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(tmp_path / "nowhere", data))
    assert str(tmp_path / "nowhere") in err
    assert tree(tmp_path) == before


def test_config_that_is_a_file_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, data: Path
) -> None:
    (tmp_path / "config.json").write_text("{}")
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(tmp_path / "config.json", data))
    assert str(tmp_path / "config.json") in err
    assert tree(tmp_path) == before


def test_invalid_config_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    (config / "checks" / "typo.json").write_text(
        '{"type": "threshold", "name": "x", "treshold": 1}'
    )
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data))
    assert str(config / "checks" / "typo.json") in err
    assert tree(tmp_path) == before


def test_a_check_s_name_too_long_for_the_port_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    long = {"type": "threshold", "name": "n" * 256, "matcher": {"a": "b"}, "threshold": 1}
    (config / "checks" / "long.json").write_text(json.dumps(long))
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data))
    assert str(config / "checks" / "long.json") in err
    assert "has 256" in err
    assert tree(tmp_path) == before


def test_a_check_s_name_that_is_not_unicode_text_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    # JSON can spell half of a surrogate pair, and UTF-8 cannot. Taken, such a name got as
    # far as the first record that names the check: a traceback, with a log already made.
    half = {"type": "threshold", "name": "a\ud800", "matcher": {"a": "b"}, "threshold": 1}
    (config / "checks" / "half.json").write_text(json.dumps(half))
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data))
    assert str(config / "checks" / "half.json") in err
    assert tree(tmp_path) == before


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file")
def test_unreadable_config_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    (config / "shard.json").write_text("{}")
    (config / "shard.json").chmod(0)
    try:
        before = tree(tmp_path)
        err = refused(capsys, ingest_argv(config, data))
        assert str(config / "shard.json") in err
        assert tree(tmp_path) == before
    finally:
        (config / "shard.json").chmod(0o644)


def test_bad_data_directory_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path
) -> None:
    # Missing: never created (a typo in --data must not become an empty log).
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, tmp_path / "nowhere"))
    assert str(tmp_path / "nowhere") in err
    assert tree(tmp_path) == before


def test_data_that_is_a_file_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path
) -> None:
    (tmp_path / "data").write_text("not a directory")
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, tmp_path / "data"))
    assert str(tmp_path / "data") in err
    assert tree(tmp_path) == before


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes anywhere")
def test_unwritable_data_directory_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    # Found by trying (the first file's create), not by os.access.
    data.chmod(0o500)
    try:
        before = tree(tmp_path)
        err = refused(capsys, ingest_argv(config, data))
        assert str(data) in err
        assert tree(tmp_path) == before
    finally:
        data.chmod(0o700)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads anywhere")
def test_unreadable_data_directory_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    data.chmod(0)
    try:
        before = tree(tmp_path)
        err = refused(capsys, ingest_argv(config, data))
        assert str(data) in err
        assert tree(tmp_path) == before
    finally:
        data.chmod(0o700)


def test_data_directory_in_use_exits_2_and_changes_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)),
    ):
        before = tree(tmp_path)
        err = refused(capsys, ingest_argv(config, data))
        assert tree(tmp_path) == before
    assert err == f"data directory in use: {data}\n"


def test_usage_error_is_argparse_exit_2(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_:
        main(["ingest", "--config", "c"])  # no --data
    assert exit_.value.code == 2
    assert "--data" in capsys.readouterr().err


def test_serve_is_no_longer_a_command(capsys: pytest.CaptureFixture[str]) -> None:
    """The command was `serve` until 2026-12-13 (ADR 0032's amendment). The project
    keeps no legacy names and has no users, so there is no alias: argparse refuses it
    as it does any unknown command, with its usage error (exit 2)."""
    with pytest.raises(SystemExit) as exit_:
        main(["serve", "--config", "c", "--data", "d"])
    assert exit_.value.code == 2
    assert "invalid choice: 'serve'" in capsys.readouterr().err


def test_ingest_is_the_command_serve_was(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    """The same arguments that `serve` took reach the process, and an unusable one
    is refused as before: exit 2, one line naming the path."""
    err = refused(capsys, ingest_argv(config, data / "missing"))
    assert str(data / "missing") in err


def test_module_runs_main(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`python -m gregoreo` calls main and exits with what it returns."""
    monkeypatch.setattr("sys.argv", ["gregoreo"])
    # run_module executes the module afresh; the copy this file imported
    # would otherwise make runpy warn that it is already loaded.
    monkeypatch.delitem(sys.modules, "gregoreo.__main__")
    with pytest.raises(SystemExit) as exit_:
        runpy.run_module("gregoreo", run_name="__main__")
    assert exit_.value.code == 2  # no command given: argparse's usage error
    assert "usage" in capsys.readouterr().err


# --- Other failures before binding ---------------------------------------------


def _raises(error: BaseException) -> Callable[..., NoReturn]:
    def fail(*_args: object, **_kwargs: object) -> NoReturn:
        raise error

    return fail


@pytest.mark.parametrize(
    ("error", "line"),
    [
        (
            OSError(errno.ENOSPC, "No space left on device", "/d/audit.log"),
            "No space left on device: /d/audit.log",
        ),
        (OSError(errno.EIO, "Input/output error"), "Input/output error"),
    ],
)
def test_a_system_call_failing_while_the_store_opens_exits_70(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    config: Path,
    data: Path,
    error: OSError,
    line: str,
) -> None:
    """A log failure, as under a batch: fail-stop's code, one line, never "None"."""
    monkeypatch.setattr("gregoreo.__main__.open_store", _raises(error))
    err = refused(capsys, ingest_argv(config, data), code=70)
    assert err == f"data directory {data}: {line}\n"


def test_an_io_error_while_the_medium_opens_exits_70(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    data: Path,
) -> None:
    # The root's sync failing (EIO) is the disk failing, as it would be a
    # moment later in recovery: the same code, 70, so a supervisor treats a
    # failing disk the same whichever call met it first. 2 is for what the
    # operator must fix in the arguments.
    def failing(_self: FileOps, _path: str | os.PathLike[str]) -> NoReturn:
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr("gregoreo.facts.infrastructure.disk_medium.FileOps.sync_directory", failing)
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data), code=70)
    assert err == f"data directory {data}: Input/output error\n"
    assert tree(tmp_path) == before


@pytest.mark.parametrize("where", ["medium", "store"])
def test_a_read_only_data_directory_exits_2(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    config: Path,
    data: Path,
    where: str,
) -> None:
    # EROFS is not a PermissionError in Python, yet it is as much the
    # operator's to fix (a read-only mount for --data), and a supervisor
    # restarting on 70 would loop on it.
    error = OSError(errno.EROFS, "Read-only file system")
    target = "DiskMedium" if where == "medium" else "open_store"
    monkeypatch.setattr(f"gregoreo.__main__.{target}", _raises(error))
    err = refused(capsys, ingest_argv(config, data))
    assert err == f"data directory {data}: Read-only file system\n"


def test_a_file_named_wal_in_the_data_directory_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    # The segments' directory is a file: --data is not a data directory
    # gregoreo can use, which the operator must fix (2), not a failing disk
    # (70, which a supervisor would restart into the same refusal forever).
    # Refused before recovery creates anything (a first catalog generation).
    (data / "wal").write_bytes(b"not a directory")
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data))
    assert err.startswith(f"data directory {data}: Not a directory")
    assert tree(tmp_path) == before


@pytest.mark.parametrize("inside", ["same", "below", "via-symlink"])
def test_data_in_the_config_directory_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, inside: str
) -> None:
    # The config is the shard's reviewed repo (ADR 0026): data must never
    # land in it, so --data equal to --config or inside it is refused,
    # symlinks resolved, before anything is opened.
    if inside == "same":
        data = config
    elif inside == "below":
        data = config / "data"
        data.mkdir()
    else:
        (config / "data").mkdir()
        data = tmp_path / "link"
        data.symlink_to(config / "data")
    before = tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data))
    assert err == f"data directory {data} is inside the config directory {config}\n"
    assert tree(tmp_path) == before


def test_a_corrupted_log_exits_65_with_one_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # EX_DATAERR, not 70: a restart can't repair it, so a supervisor must
    # be able to tell it from a disk failure and stop (ADR 0039).
    monkeypatch.setattr("gregoreo.__main__.open_store", _raises(WALCorrupted("bad CRC")))
    err = refused(capsys, ingest_argv(config, data), code=65)
    assert err == f"data directory {data}: corrupted log: bad CRC\n"
    with DiskMedium(data, base_of):  # the medium was closed: the lock is free
        pass


def test_ingest_lets_an_unexpected_error_through(
    monkeypatch: pytest.MonkeyPatch, config: Path, data: Path
) -> None:
    # Not an OSError, not the log's: a bug, with its traceback, which Python
    # turns into exit 1 (the module docstring's "anything else"). The medium
    # is closed on the way out: the directory's lock is free again.
    monkeypatch.setattr("gregoreo.__main__.open_store", _raises(RuntimeError("a bug")))
    with pytest.raises(RuntimeError, match="a bug"):
        main(ingest_argv(config, data))
    with DiskMedium(data, base_of):
        pass


def test_a_real_corrupted_data_directory_exits_65(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # No mock: recovery itself meets a segment it can't trust.
    (data / "wal").mkdir()
    (data / "wal" / f"{0:020d}.seg").write_bytes(b"not a log" * 8)
    err = refused(capsys, ingest_argv(config, data), code=65)
    assert err.startswith(f"data directory {data}: corrupted log: ")


def contents(path: Path) -> dict[str, bytes]:
    """Every file under `path`, by name, with its bytes."""
    return {str(p.relative_to(path)): p.read_bytes() for p in path.rglob("*") if p.is_file()}


def test_ingest_refuses_the_settings_file_s_former_name_and_keeps_what_its_ttl_kept(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    # Samples 60 days old, written under a TTL of 90 days, and a config that
    # still says so under the file's former name. A start that ignored the
    # file would run on the default TTL, 15 days, and delete them at its
    # first roll.
    day = 24 * 3600 * 1000
    first = int(time.time() * 1000) - 60 * day
    settings = {"retention": "90d", "segment_size": 1024}
    ninety_days = Config(Retention(90 * day), 1024, ())
    sent = [(first + i, i / 100) for i in range(100)]
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, ninety_days) as store,
    ):
        for timestamp, value in sent:
            store.append({"__name__": "temp"}, timestamp, value)
    # More than the two newest segments, which no TTL deletes.
    assert len(list((data / "wal").glob("*.seg"))) > 3
    (config / "tenant.json").write_text(json.dumps(settings))
    before, listed = contents(tmp_path), tree(tmp_path)
    err = refused(capsys, ingest_argv(config, data))
    former = config / "tenant.json"
    assert err == f"config directory {config}: {former}: was renamed, use 'shard.json'\n"
    assert contents(tmp_path) == before
    assert tree(tmp_path) == listed
    # Renamed, as the refusal says: the config is read, and every sample answers.
    former.rename(config / "shard.json")
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)) as store,
    ):
        kept = store.read_series({"__name__": "temp"}, 0, first + day)
        assert [(s.timestamp, s.value) for _, _, s in kept] == sent


def test_ingest_exits_65_on_a_missing_middle_segment_and_changes_nothing(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # A start reads the hot tail alone (local recovery), yet checks every
    # older segment against the manifest without reading it: one gone from
    # the middle is refused, and the directory left as found.
    store = open_disk_store(data, segment_size=256)
    t = 1
    while len(log_of(store).segments()) < 5:
        store.append({"__name__": "temp"}, t, 0.1)
        t += 1
    *older, hot, _ = (s.start for s in log_of(store).segments())
    store.close()
    middle = older[1]
    assert middle < hot
    assert len(older) > 2
    (data / "wal" / f"{middle:020d}.seg").unlink()
    before = contents(data)
    err = refused(capsys, ingest_argv(config, data), code=65)
    assert err.startswith(f"data directory {data}: corrupted log: segment {middle}: ")
    assert contents(data) == before


def test_ingest_exits_65_on_a_catalog_that_lost_an_older_segment_s_drop(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # Started, it would exit 70 at the series' next sample, and again after each
    # restart. `verify`, which reads the segment, exits 65 too.
    with open_disk_store(data, segment_size=256) as store:
        store.append({"__name__": "temp"}, 1, 0.1)
        store.append({"__name__": "gone"}, 1, 0.1)
        store.drop_series({"__name__": "gone"}, "")
        t = 1
        while len(log_of(store).segments()) < 4:
            t += 1
            store.append({"__name__": "temp"}, t, 0.1)
    with DiskMedium(data, base_of) as medium:
        # After the header, the end and a definition of each.
        without_record(medium, catalog_name(0), 4)
    before = contents(data)
    err = refused(capsys, ingest_argv(config, data), code=65)
    assert err.startswith(f"data directory {data}: corrupted log: ")
    assert re.search(r"segment \d+\b.*\bseries 2\b", err)
    refused(capsys, ["verify", "--data", str(data)], code=65)
    assert contents(data) == before


def test_verify_refuses_the_settings_file_s_former_name_as_ingest_does(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    _written(data)
    before, listed = contents(data), tree(data)
    former = config / "tenant.json"
    former.write_text("{}")
    err = refused(capsys, ["verify", "--config", str(config), "--data", str(data)])
    assert err == f"config directory {config}: {former}: was renamed, use 'shard.json'\n"
    assert contents(data) == before
    assert tree(data) == listed


def test_ingest_refuses_a_config_directory_it_can_t_search_and_changes_nothing(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # Its settings are there or not, nobody can tell: never "no settings".
    _written(data)
    before, listed = contents(data), tree(data)
    config.chmod(0o600)
    try:
        err = refused(capsys, ingest_argv(config, data))
    finally:
        config.chmod(0o700)
    assert err.startswith(f"config directory {config}: Permission denied")
    assert contents(data) == before
    assert tree(data) == listed


# --- `verify`: the full read, read-only (docs/adr/0042, "`gregoreo verify`") ------------


def _written(data: Path, segments: int = 5) -> list[int]:
    """A closed log of `segments` segments in `data`; their starts."""
    store = open_disk_store(data, segment_size=256)
    t = 1
    while len(log_of(store).segments()) < segments:
        store.append({"__name__": "temp"}, t, 0.1)
        t += 1
    starts = [s.start for s in log_of(store).segments()]
    store.close()
    return starts


def test_verify_exits_0_and_prints_the_range(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    starts = _written(data)
    before = contents(data)
    end = starts[-1] + (data / "wal" / f"{starts[-1]:020d}.seg").stat().st_size
    assert main(["verify", "--data", str(data), "--config", str(config)]) == 0
    out, err = capsys.readouterr()
    line = f"verified {len(starts)} segments, LSN [{starts[0]}, {end})"
    assert (out, err) == (f"{line}\n", "")
    # The config is optional, and its absence said: no check decoded its
    # section, so the sections were checked by the codec alone. Still one line.
    assert main(["verify", "--data", str(data)]) == 0
    out, err = capsys.readouterr()
    note = "; check sections checked at the codec level only (no --config)"
    assert (out, err) == (f"{line}{note}\n", "")
    assert contents(data) == before


def test_verify_reports_each_quarantine_its_replay_finds(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # The log was written by a check of hot's identity that never moves at
    # 0.95, so it records nothing there; the configured hot fires there.
    # verify's read-only replay quarantines hot at that sample and says so,
    # one line per check after the range: identity, LSN, error type and
    # message. It writes nothing, and exits 0: a check that does not
    # reproduce its record is a check's problem, not damage to the log.
    from gregoreo.facts.domain import SeriesId
    from gregoreo.facts.domain.checks import Check, SeriesPhase, SeriesPhaseChanged
    from gregoreo.facts.domain.checks.phases import Window

    class Numb(Check):
        @override
        def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            return current if sample.value == 0.95 else super().evaluate(current, sample)

    [configured] = load_config(config).checks
    numb = Numb("hot", {"__name__": "temp"}, 0.9)
    assert numb.identity == configured.identity
    with open_disk_store(data, [numb]) as store:
        store.append({"__name__": "temp"}, 1, 0.1)
        fired = store.append({"__name__": "temp"}, 2, 0.95)
        store.append({"__name__": "temp"}, 3, 0.1)
    before = contents(data)
    recomputed = SeriesPhaseChanged(
        "hot", configured.version, SeriesId(1), SeriesPhase.OK, SeriesPhase.FIRING,
        Window(2, 1),
    )  # fmt: skip
    assert main(["verify", "--data", str(data), "--config", str(config)]) == 0
    out, err = capsys.readouterr()
    first, *rest = out.splitlines()
    assert first.startswith("verified 1 segments, LSN [0, ")
    assert rest == [
        f"{configured.identity} quarantined at LSN {fired}: "
        f"DecisionMismatch: recorded nothing / recomputed {recomputed}"
    ]
    assert err == ""
    assert contents(data) == before


def test_verify_reports_a_quarantine_its_facts_say_too(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # A check of hot's identity that raised live on 0.5: its CheckQuarantined
    # is in the log, the replay obeys it, and verify reports it the same way.
    from gregoreo.facts.domain import SampleAppended
    from gregoreo.facts.domain.checks import Check

    class Buggy(Check):
        @override
        def apply(self, entry: Recorded) -> None:
            if isinstance(entry.event, SampleAppended) and entry.event.sample.value == 0.5:
                raise ZeroDivisionError("bug in hot")
            super().apply(entry)

    [configured] = load_config(config).checks
    with open_disk_store(data, [Buggy("hot", {"__name__": "temp"}, 0.9)]) as store:
        store.append({"__name__": "temp"}, 1, 0.1)
        failed = store.append({"__name__": "temp"}, 2, 0.5)
    assert main(["verify", "--data", str(data), "--config", str(config)]) == 0
    out, _ = capsys.readouterr()
    assert out.splitlines()[1:] == [
        f"{configured.identity} quarantined at LSN {failed}: ZeroDivisionError: bug in hot"
    ]


def test_verify_says_which_definition_is_beyond_retention_and_exits_0(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # Retention deleted the segment of a definition whose check is removed later: the cause
    # cannot be looked up, which is no damage, and is said whether a config is given or not.
    from gregoreo.facts.domain.checks.definition import CheckRemoved

    name, version = UP_IDENTITY.split("@")
    with DiskMedium(data, base_of) as medium:
        log, live = recovered(medium, 1), InForce()
        [definition] = append_fact(log, (UP, AT))
        for at in (AT, AT + 1):
            assert log.roll(live.snapshot)
            [applied] = append_fact(log, config_of(at=at))
            live.met(applied)
        delete_first(log, 0)
        [removal] = log.append(CheckRemoved(name, version, AT + 2), context=(definition.lsn,))
        log.close()
    before = contents(data)
    for given in ([], ["--config", str(config)]):
        assert main(["verify", "--data", str(data), *given]) == 0
        out, err = capsys.readouterr()
        first, *rest = out.splitlines()
        assert first.startswith("verified 2 segments, LSN [")
        assert rest == [
            f"{UP_IDENTITY} removed at LSN {removal.lsn}: "
            f"its definition at LSN {definition.lsn} is beyond retention"
        ]
        assert err == ""
    assert contents(data) == before


def test_verify_says_what_is_beyond_retention_before_what_is_quarantined(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # What the log says of itself, then what the replay of the given checks found. Not by
    # LSN: here the quarantine is the earlier of the two.
    from gregoreo.facts.domain import SampleAppended
    from gregoreo.facts.domain.checks import Check
    from gregoreo.facts.domain.checks.definition import CheckRemoved

    class Buggy(Check):
        @override
        def apply(self, entry: Recorded) -> None:
            if isinstance(entry.event, SampleAppended) and entry.event.sample.value == 0.5:
                raise ZeroDivisionError("bug in hot")
            super().apply(entry)

    with DiskMedium(data, base_of) as medium:
        log, live = recovered(medium, 1), InForce()
        [definition] = append_fact(log, (UP, AT))
        for at in (AT, AT + 1):
            assert log.roll(live.snapshot)
            [applied] = append_fact(log, config_of(at=at))
            live.met(applied)
        delete_first(log, 0)
        log.close()
    with open_disk_store(data, [Buggy("hot", {"__name__": "temp"}, 0.9)]) as store:
        failed = store.append({"__name__": "temp"}, 1, 0.5)
    name, version = UP_IDENTITY.split("@")
    with DiskMedium(data, base_of) as medium:
        log = recovered(medium, 1 << 20)
        [removal] = log.append(CheckRemoved(name, version, AT + 2), context=(definition.lsn,))
        log.close()
    assert failed is not None
    assert failed < removal.lsn

    assert main(["verify", "--data", str(data), "--config", str(config)]) == 0
    out, _ = capsys.readouterr()
    [configured] = load_config(config).checks
    assert out.splitlines()[1:] == [
        f"{UP_IDENTITY} removed at LSN {removal.lsn}: "
        f"its definition at LSN {definition.lsn} is beyond retention",
        f"{configured.identity} quarantined at LSN {failed}: ZeroDivisionError: bug in hot",
    ]


def test_verify_exits_65_naming_the_segment(capsys: pytest.CaptureFixture[str], data: Path) -> None:
    # A byte flipped in an older segment: a start passes it (name, form and
    # size are right), verify reads it.
    starts = _written(data)
    path = data / "wal" / f"{starts[1]:020d}.seg"
    damaged = bytearray(path.read_bytes())
    damaged[len(damaged) // 2] ^= 0xFF
    path.write_bytes(damaged)
    before = contents(data)
    err = refused(capsys, ["verify", "--data", str(data)], code=65)
    assert err.startswith(f"data directory {data}: corrupted log: segment {starts[1]}: ")
    assert contents(data) == before


def test_verify_missing_data_exits_2_and_creates_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    before = tree(tmp_path)
    err = refused(capsys, ["verify", "--data", str(tmp_path / "nowhere")])
    nowhere = tmp_path / "nowhere"
    assert err == f"data directory {nowhere}: No such file or directory: {nowhere}\n"
    assert tree(tmp_path) == before


@pytest.mark.parametrize("what", ["file", "empty"])
def test_verify_of_data_with_no_log_exits_2(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, what: str
) -> None:
    data = tmp_path / "data"
    data.write_text("x") if what == "file" else data.mkdir()
    before = tree(tmp_path)
    err = refused(capsys, ["verify", "--data", str(data)])
    assert err.startswith(f"data directory {data}: ")
    assert tree(tmp_path) == before


def test_verify_of_a_log_caught_mid_creation_exits_2_and_changes_nothing(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
    # Segment 0 cut to its header, as a crash before the first snapshot was
    # whole leaves it: no acknowledged record, which the next start rewrites.
    open_disk_store(data).close()
    path = data / "wal" / f"{0:020d}.seg"
    header = parse_records(path.read_bytes(), 0)[0]
    path.write_bytes(path.read_bytes()[: HEADER_SIZE + len(header[2])])
    before = contents(data)
    err = refused(capsys, ["verify", "--data", str(data)])
    assert err.startswith(f"data directory {data}: the log is not created yet: ")
    assert contents(data) == before


def test_verify_of_a_log_that_lost_every_segment_exits_65_as_ingest_does(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # wal/ emptied (or not mounted), the catalog and the audit log still
    # there: everything acknowledged is gone. Not "no log" (2), which a
    # wrapper may tolerate for a shard not created yet: corruption, in the
    # words a start uses, and the directory left as found.
    _written(data)
    for segment in (data / "wal").iterdir():
        segment.unlink()
    before = contents(data)
    err = refused(capsys, ["verify", "--data", str(data)], code=65)
    corrupted = f"data directory {data}: corrupted log: catalog holds definitions the log doesn't"
    assert err.startswith(corrupted)
    assert refused(capsys, ingest_argv(config, data), code=65).startswith(corrupted)
    assert contents(data) == before


def test_a_data_directory_of_an_older_snapshot_format_exits_65_and_is_left_as_found(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # A directory written by an older gregoreo: its newest snapshot of
    # codec version 3 (no reader of an older version is kept). Both commands
    # refuse it as corrupted, and neither changes a byte of it.
    starts = _written(data)
    name = f"wal/{starts[-1]:020d}.seg"
    with DiskMedium(data, base_of) as medium:
        file = medium.open(name, starts[-1])
        records = list(file.recover())
        file.close()
        medium.delete(name)
        file = medium.open(name, starts[-1])
        list(file.recover())
        first = True
        for _, rtype, payload in records:
            if rtype == RecordType.SNAPSHOT and first:
                file.append(rtype, bytes([3]) + payload[1:])
                first = False
            else:
                file.append(rtype, payload)
        file.close()
    before = contents(data)
    older = f"data directory {data}: corrupted log: "
    err = refused(capsys, ingest_argv(config, data), code=65)
    assert err.startswith(older)
    assert "unknown snapshot version 3" in err
    assert contents(data) == before
    err = refused(capsys, ["verify", "--data", str(data)], code=65)
    assert err.startswith(older)
    assert "unknown snapshot version 3" in err
    assert contents(data) == before


def test_verify_lets_an_unexpected_error_through(
    monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    # Not an OSError, not the log's: a bug, with its traceback (Python's 1),
    # as for ingest.
    _written(data)
    monkeypatch.setattr("gregoreo.__main__.verify_log", _raises(RuntimeError("a bug")))
    with pytest.raises(RuntimeError, match="a bug"):
        main(["verify", "--data", str(data)])


def test_verify_with_a_bad_config_exits_2(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, data: Path
) -> None:
    _written(data)
    (config / "checks" / "bad.json").write_text("{")
    before = tree(tmp_path)
    err = refused(capsys, ["verify", "--data", str(data), "--config", str(config)])
    assert err.startswith(f"config directory {config}: ")
    err = refused(capsys, ["verify", "--data", str(data), "--config", str(tmp_path / "nowhere")])
    assert str(tmp_path / "nowhere") in err
    assert tree(tmp_path) == before


def test_verify_runs_beside_ingest(capsys: pytest.CaptureFixture[str], data: Path) -> None:
    _written(data)
    with DiskMedium(data, base_of):  # ingest's lock
        assert main(["verify", "--data", str(data)]) == 0
    assert capsys.readouterr().out.startswith("verified 5 segments")


def test_verify_exits_75_when_the_log_kept_changing_under_it(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    # EX_TEMPFAIL: nothing found damaged, the log moved under every pass; a
    # supervisor runs it again later, and pages for 65 only.
    _written(data)
    moving = LogKeptMoving("the log changed under verify 3 times; run it again (the last pass: x)")
    monkeypatch.setattr("gregoreo.__main__.verify_log", _raises(moving))
    before = contents(data)
    err = refused(capsys, ["verify", "--data", str(data)], code=75)
    assert err == (
        f"data directory {data}: the log changed under verify 3 times; "
        "run it again (the last pass: x)\n"
    )
    assert contents(data) == before


def test_an_io_error_while_verify_reads_exits_70(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    _written(data)
    monkeypatch.setattr("gregoreo.__main__.verify_log", _raises(OSError(errno.EIO, "I/O error")))
    err = refused(capsys, ["verify", "--data", str(data)], code=70)
    assert err == f"data directory {data}: I/O error\n"


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads anywhere")
def test_verify_of_an_unreadable_segment_exits_2(
    capsys: pytest.CaptureFixture[str], data: Path
) -> None:
    starts = _written(data)
    path = data / "wal" / f"{starts[0]:020d}.seg"
    path.chmod(0o000)
    try:
        err = refused(capsys, ["verify", "--data", str(data)])
    finally:
        path.chmod(0o644)
    assert str(path) in err


def test_an_os_error_after_binding_is_not_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, config: Path, data: Path
) -> None:
    """Only a socket that cannot be had is "cannot listen"; once served, an OSError is a bug."""

    def serve(
        store: TimeSeriesStore,
        port_server: PortServer,
        ready: Callable[[Callable[[], None]], object],
        **_options: object,  # the compactor, say
    ) -> NoReturn:
        port_server.close()
        store.close()
        ready(lambda: None)
        raise OSError(errno.EBADF, "Bad file descriptor")

    monkeypatch.setattr("gregoreo.__main__.serve", serve)
    with pytest.raises(OSError, match="Bad file descriptor"):
        main(ingest_argv(config, data), on_signal=lambda _number, _handler: None)


# --- The port's socket ----------------------------------------------------------


def _cannot_listen(capsys: pytest.CaptureFixture[str], config: Path, data: Path, path: Path) -> str:
    """Why `ingest` refuses to listen at `path`. Nothing is written, not to the log either:
    the medium's lock file, which any opened data directory has, is all there may be."""
    before = tree(data)
    err = refused(capsys, ingest_argv(config, data, path))
    start = f"cannot listen on {path}: "
    assert start in err
    assert [entry for entry in tree(data) if entry not in before and "wal/" in entry[0]] == []
    return err.partition(start)[2].strip()


def _started(config: Path, data: Path, path: Path, then: Callable[[], None]) -> int:
    """`main` with a socket at `path`: `then` runs once the socket is served, and it is
    told to stop. Its exit code."""

    def on_signal(number: int, handler: Callable[[int, object], object]) -> None:
        if number == signal.SIGTERM:
            then()
            handler(number, None)

    return main(ingest_argv(config, data, path), on_signal=on_signal)


def _file(path: Path) -> None:
    path.write_text("not a socket")


def _link(path: Path) -> None:
    path.with_name("target").write_text("not a socket")
    path.symlink_to("target")


@pytest.mark.parametrize("make", [_file, Path.mkdir, os.mkfifo, _link])
def test_a_path_that_holds_something_else_is_refused_and_left(
    capsys: pytest.CaptureFixture[str],
    config: Path,
    data: Path,
    short: Path,
    make: Callable[[Path], None],
) -> None:
    # A connect to a plain file is refused just as one to a stale socket is, so that
    # alone must not be what a file is removed on.
    path = short / "port"
    make(path)
    before = tree(short)
    assert "socket" in _cannot_listen(capsys, config, data, path)
    assert tree(short) == before


@pytest.mark.parametrize("live", [False, True])
def test_a_link_to_a_socket_is_refused_and_left(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path, *, live: bool
) -> None:
    # A link is no socket, whatever it points at. Followed, a stale one would have the
    # link replaced, or a file removed that `--socket` does not name.
    path = short / "port"
    path.symlink_to("target")
    with socket.socket(socket.AF_UNIX) as target:
        target.bind(str(short / "target"))
        if live:
            target.listen(1)
        before = tree(short)
        assert "socket" in _cannot_listen(capsys, config, data, path)
        assert tree(short) == before
        assert path.is_symlink()


def test_a_socket_of_another_kind_is_refused_and_left(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path
) -> None:
    path = short / "port"
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as other:
        other.bind(str(path))
        before = tree(short)
        assert _cannot_listen(capsys, config, data, path)
        assert tree(short) == before


def test_a_socket_in_a_missing_directory_is_refused(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path
) -> None:
    assert "No such file" in _cannot_listen(capsys, config, data, short / "none" / "port")
    assert tree(short) == []


@pytest.mark.skipif(os.geteuid() == 0, reason="root may write anywhere")
def test_a_socket_in_a_directory_that_cannot_be_written_is_refused(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path
) -> None:
    short.chmod(0o500)
    try:
        assert "ermission" in _cannot_listen(capsys, config, data, short / "port")
    finally:
        short.chmod(0o700)


def _of_length(directory: Path, count: int, letter: str) -> Path:
    """A path in `directory` of `count` bytes, its name made of `letter`."""
    room = count - len(os.fsencode(directory)) - 1
    size = len(letter.encode())
    return directory / (letter * (room // size) + "x" * (room % size))


@pytest.mark.parametrize("letter", ["a", "\u017c"])
def test_a_socket_s_path_is_107_bytes_at_most(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path, letter: str
) -> None:
    # Bytes, not characters: what sockaddr_un has room for, with the zero that ends it.
    reason = _cannot_listen(capsys, config, data, _of_length(short, 108, letter))
    assert "107 bytes" in reason
    assert tree(short) == []
    path = _of_length(short, 107, letter)
    assert _started(config, data, path, lambda: PortClient.connected(path).close()) == 0


def test_a_live_socket_is_refused_and_goes_on(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path
) -> None:
    path = short / "port"
    with socket.socket(socket.AF_UNIX) as live:
        live.bind(str(path))
        live.listen(1)
        inode = path.stat().st_ino
        assert "in use" in _cannot_listen(capsys, config, data, path)
        assert path.stat().st_ino == inode


def test_a_stale_socket_is_replaced(config: Path, data: Path, short: Path) -> None:
    path = short / "port"
    with socket.socket(socket.AF_UNIX) as stale:
        stale.bind(str(path))
    modes: list[int] = []

    def then() -> None:
        PortClient.connected(path).close()
        modes.append(path.stat().st_mode & 0o777)

    assert _started(config, data, path, then) == 0
    assert modes == [0o600]


@pytest.mark.skipif(os.geteuid() == 0, reason="root may write anywhere")
def test_a_stale_socket_that_cannot_be_replaced_is_refused_with_the_reason(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path
) -> None:
    # Not "in use": nobody uses it, and who looks for that process finds none.
    path = short / "port"
    with socket.socket(socket.AF_UNIX) as stale:
        stale.bind(str(path))
    short.chmod(0o500)
    try:
        assert "ermission" in _cannot_listen(capsys, config, data, path)
    finally:
        short.chmod(0o700)
    assert path.is_socket()


def test_an_empty_socket_path_is_refused(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # `--socket "$PORT"` with PORT not set: it must not start as if none were asked for.
    err = refused(capsys, [*ingest_argv(config, data)[:-1], ""])
    assert err.startswith("cannot listen on ")


def test_a_data_directory_in_use_is_refused_before_the_socket_is_touched(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path, short: Path
) -> None:
    path = short / "port"
    with socket.socket(socket.AF_UNIX) as stale:
        stale.bind(str(path))
    inode = path.stat().st_ino
    with DiskMedium(data, base_of):
        refused(capsys, ingest_argv(config, data, path))
    assert path.stat().st_ino == inode


def test_a_log_that_is_refused_leaves_no_open_socket(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    config: Path,
    data: Path,
    short: Path,
) -> None:
    monkeypatch.setattr("gregoreo.__main__.open_store", _raises(WALCorrupted("bad CRC")))
    path = short / "port"
    refused(capsys, ingest_argv(config, data, path), 65)
    if path.exists():
        with socket.socket(socket.AF_UNIX) as late, pytest.raises(ConnectionRefusedError):
            late.connect(str(path))


def test_a_client_of_the_socket_is_answered_and_its_sample_is_in_the_log(
    config: Path, data: Path, short: Path
) -> None:
    # An answer, not a connection: the kernel completes one for a socket nobody serves.
    signals, now = Signals(), int(time.time() * 1000)
    serving = in_background(main, ingest_argv(config, data), on_signal=signals)
    assert signals.installed.wait(10), "ingest did not bind within 10 s"
    try:
        with PortClient.connected(short / "port", timeout=10) as client:
            assert client.report(labelled(now, "a")).refused == ()
    finally:
        signals.handlers[signal.SIGTERM](signal.SIGTERM, None)
        assert serving.result(10) == 0
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)) as store,
    ):
        [(_, _, sample)] = store.read_series({}, now, now + 1)
        assert (sample.timestamp, sample.value) == (now, 1.0)


# --- Ingest, in this process --------------------------------------------------


class Signals:
    """What main installs for SIGTERM and SIGINT, kept instead of installed."""

    def __init__(self) -> None:
        self.handlers: dict[int, Callable[[int, object], object]] = {}
        self.installed = threading.Event()

    def __call__(self, number: int, handler: Callable[[int, object], object]) -> None:
        self.handlers[number] = handler
        if len(self.handlers) == 2:
            self.installed.set()


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_sigterm_closes_store_and_medium_and_returns_0(
    capsys: pytest.CaptureFixture[str],
    config: Path,
    data: Path,
    short: Path,
    number: signal.Signals,
) -> None:
    signals, path = Signals(), short / "port"
    argv = ingest_argv(config, data, path)
    serving = in_background(main, argv, on_signal=signals)
    assert signals.installed.wait(10), "ingest did not bind within 10 s"
    assert set(signals.handlers) == {signal.SIGTERM, signal.SIGINT}
    err = line_said(lambda: capsys.readouterr().err)
    assert err == f"gregoreo listening on {path}\n"

    now = int(time.time() * 1000)
    with PortClient.connected(path, timeout=10) as client:
        labels = (("__name__", "temp"), ("host", "a"))
        hot = LabelledSamples((LabelledSeries(labels, ((now, 0.95),)),))
        assert client.report(hot).refused == ()
        # Nobody delivers yet: the alert is owed, which is told before the next
        # acknowledgement at the latest. That is no problem until somebody reports one.
        client.report(NO_FACTS)
        assert client.owed is not None
        assert client.owed.count == 1
        assert client.problems == {}

    signals.handlers[number](number, None)
    assert serving.result(10) == 0
    # The store and the medium are closed: the directory is free, and holds the sample.
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)) as store,
    ):
        assert [
            (dict(labels.pairs), sample.timestamp) for _, labels, sample in store.latest({})
        ] == [({"__name__": "temp", "host": "a"}, now)]
        assert [NotificationName.of(owed).check for owed in store.owed] == ["hot"]


def test_ingest_says_it_listens_once_its_signal_handlers_are_there(
    capsys: pytest.CaptureFixture[str], config: Path, data: Path
) -> None:
    # Whoever reads the line may send a SIGTERM at once: before the handlers,
    # it would kill the process, its store not closed.
    said_before: list[str] = []

    def on_signal(number: int, handler: Callable[[int, object], object]) -> None:
        said_before.append(capsys.readouterr().err)
        handler(number, None)

    serving = in_background(main, ingest_argv(config, data), on_signal=on_signal)
    assert serving.result(10) == 0
    assert said_before == ["", ""]
    assert capsys.readouterr().err == "gregoreo listening on port\n"


def test_ingest_compacts_what_the_last_run_left(
    config: Path, data: Path, short: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Where a child finds gregoreo, as this process did: the build is one.
    monkeypatch.chdir(ROOT)
    # No request comes: the closed segments of the run before are enough.
    (config / "shard.json").write_text(json.dumps({"segment_size": 1024}))
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)) as store,
    ):
        now = int(time.time() * 1000)
        for t in range(100):
            store.append_batch([({"__name__": "temp", "host": "a"}, now + t, 0.5)])
        assert store.compactable() is not None
    signals = Signals()
    argv = ingest_argv(config, data, short / "port")
    serving = in_background(main, argv, on_signal=signals)
    assert signals.installed.wait(10), "ingest did not bind within 10 s"
    deadline = time.monotonic() + 30  # only ever reached when the test fails
    while not list((data / "wal").glob("*.col")):
        assert time.monotonic() < deadline, "no segment was compacted"
        time.sleep(0.01)
    signals.handlers[signal.SIGTERM](signal.SIGTERM, None)
    assert serving.result(10) == 0


# --- A real process -------------------------------------------------------------


@pytest.mark.process
def test_ingest_end_to_end(config: Path, data: Path, gateway: Gateway) -> None:
    """Write, kill -9, restart: /status agrees with what it was and with the log, and every
    204'd sample is in the log."""
    now = int(time.time() * 1000)
    sent = [({"__name__": "temp", "host": f"h{i}"}, now + i, 0.5 + i / 10) for i in range(6)]
    first = IngestProcess(config, data, gateway.path)
    try:
        for labels, timestamp, value in sent:
            assert gateway.write([series(labels, timestamp, value)]) == 204
        code, before = gateway.status()
    finally:
        first.kill9()
    # h4 (0.9) is not above the threshold, h5 (1.0) is: one alert, which nobody
    # delivers. That is no problem until somebody reports that it failed, or for 60 s.
    owed = before.pop("owed")
    assert (code, before) == (200, {"status": "ok", "problems": []})
    assert owed["count"] == 1

    second = IngestProcess(config, data, gateway.path)
    try:
        code, after = gateway.status()
        still = after.pop("owed")
        assert (code, after) == (200, before)
        # The same alert, and its wait went on: it is the gateway's, which did not restart.
        assert still.pop("waited_seconds") >= owed.pop("waited_seconds")
        assert still == owed
    finally:
        exit_code = second.terminate()
    assert exit_code == 0
    assert sum("gregoreo listening on" in line for line in second.lines) == 1

    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)) as store,
    ):
        found = {
            (dict(labels.pairs)["host"], s.timestamp, s.value) for _, labels, s in store.latest({})
        }
        assert found == {(labels["host"], timestamp, value) for labels, timestamp, value in sent}
        assert [told.lsn for told in store.owed] == [owed["oldest_lsn"]]
    kinds = (Delivered, DeliveryFailed, DeliveryRestored)
    assert [r for r in disk_events(data) if isinstance(r.event, kinds)] == []


@pytest.mark.process
def test_second_ingest_on_the_same_data_exits_2(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    first = IngestProcess(config, data, gateway.path)
    try:
        before = tree(tmp_path)
        second = run_ingest(config, data, gateway.path)
        assert tree(tmp_path) == before
        assert gateway.status()[0] == 200  # the first one serves on
    finally:
        exit_code = first.terminate()
    assert (second.returncode, second.stdout, second.stderr) == (
        2,
        "",
        f"data directory in use: {data}\n",
    )
    assert exit_code == 0


@pytest.mark.process
def test_bad_data_directory_exits_2_in_a_real_process(tmp_path: Path, config: Path) -> None:
    before = tree(tmp_path)
    result = run_ingest(config, tmp_path / "nowhere", tmp_path / "port")
    assert result.returncode == 2
    assert result.stderr.count("\n") == 1
    assert str(tmp_path / "nowhere") in result.stderr
    assert tree(tmp_path) == before
