"""`python -m gregoreo serve`: the entry point (spec 2026-12-12-disk-medium-design.md).

Two kinds of test. Those that call `main(argv)` in this process run in the
coverage gate and reach every branch of gregoreo/__main__.py; the signal
handler is captured instead of installed (pytest owns this process's
signals), and called by the test. Those marked `process` start the real
`python -m gregoreo serve` and kill it; they are slower and run in CI's own
step (`pytest -m process`, .github/workflows/ci.yml).
"""

import json
import os
import runpy
import signal
import sys
import threading
import time
from pathlib import Path

import pytest

from gregoreo import open_tenant_store
from gregoreo.__main__ import main
from gregoreo.application.delivery import Refusing
from gregoreo.config import load_config
from gregoreo.infrastructure.disk_medium import DiskMedium
from gregoreo.infrastructure.tenant_log import base_of
from tests.serve_process import ServeProcess, run_serve, series

CHECK = {"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}


@pytest.fixture
def config(tmp_path) -> Path:
    """A config directory with one check, as `load_config` reads it."""
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


@pytest.fixture
def data(tmp_path) -> Path:
    directory = tmp_path / "data"
    directory.mkdir()
    return directory


def tree(path: Path) -> list[tuple[str, int, int]]:
    """Every entry under `path` with its size and mode: what a refusal must leave as is."""
    return sorted(
        (str(p.relative_to(path)), p.lstat().st_size, p.lstat().st_mode) for p in path.rglob("*")
    )


def refused(capsys, argv: list[str]) -> str:
    """Run `main` expecting a refusal: exit 2 and exactly one line on stderr."""
    assert main(argv) == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert err.count("\n") == 1 and err.endswith("\n"), err
    return err


def serve_argv(config: Path, data: Path) -> list[str]:
    return ["serve", "--config", str(config), "--data", str(data), "--port", "0"]


# --- Refusals before binding: one line naming the path, exit 2, nothing created --


def test_missing_config_directory_exits_2_and_creates_nothing(capsys, tmp_path, data):
    before = tree(tmp_path)
    err = refused(capsys, serve_argv(tmp_path / "nowhere", data))
    assert str(tmp_path / "nowhere") in err
    assert tree(tmp_path) == before


def test_config_that_is_a_file_exits_2_and_creates_nothing(capsys, tmp_path, data):
    (tmp_path / "config.json").write_text("{}")
    before = tree(tmp_path)
    err = refused(capsys, serve_argv(tmp_path / "config.json", data))
    assert str(tmp_path / "config.json") in err
    assert tree(tmp_path) == before


def test_invalid_config_exits_2_and_creates_nothing(capsys, tmp_path, config, data):
    (config / "checks" / "typo.json").write_text(
        '{"type": "threshold", "name": "x", "treshold": 1}'
    )
    before = tree(tmp_path)
    err = refused(capsys, serve_argv(config, data))
    assert str(config / "checks" / "typo.json") in err
    assert tree(tmp_path) == before


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file")
def test_unreadable_config_exits_2_and_creates_nothing(capsys, tmp_path, config, data):
    (config / "tenant.json").write_text("{}")
    (config / "tenant.json").chmod(0)
    try:
        before = tree(tmp_path)
        err = refused(capsys, serve_argv(config, data))
        assert str(config / "tenant.json") in err
        assert tree(tmp_path) == before
    finally:
        (config / "tenant.json").chmod(0o644)


def test_bad_data_directory_exits_2_and_creates_nothing(capsys, tmp_path, config):
    # Missing: never created (a typo in --data must not become an empty log).
    before = tree(tmp_path)
    err = refused(capsys, serve_argv(config, tmp_path / "nowhere"))
    assert str(tmp_path / "nowhere") in err
    assert tree(tmp_path) == before


def test_data_that_is_a_file_exits_2_and_creates_nothing(capsys, tmp_path, config):
    (tmp_path / "data").write_text("not a directory")
    before = tree(tmp_path)
    err = refused(capsys, serve_argv(config, tmp_path / "data"))
    assert str(tmp_path / "data") in err
    assert tree(tmp_path) == before


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes anywhere")
def test_unwritable_data_directory_exits_2_and_creates_nothing(capsys, tmp_path, config, data):
    # Found by trying (the first file's create), not by os.access.
    data.chmod(0o500)
    try:
        before = tree(tmp_path)
        err = refused(capsys, serve_argv(config, data))
        assert str(data) in err
        assert tree(tmp_path) == before
    finally:
        data.chmod(0o700)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads anywhere")
def test_unreadable_data_directory_exits_2_and_creates_nothing(capsys, tmp_path, config, data):
    data.chmod(0)
    try:
        before = tree(tmp_path)
        err = refused(capsys, serve_argv(config, data))
        assert str(data) in err
        assert tree(tmp_path) == before
    finally:
        data.chmod(0o700)


def test_data_directory_in_use_exits_2_and_changes_nothing(capsys, tmp_path, config, data):
    with (
        DiskMedium(data, base_of) as medium,
        open_tenant_store(medium, load_config(config), Refusing()),
    ):
        before = tree(tmp_path)
        err = refused(capsys, serve_argv(config, data))
        assert tree(tmp_path) == before
    assert err == f"data directory in use: {data}\n"


def test_usage_error_is_argparse_exit_2(capsys):
    with pytest.raises(SystemExit) as exit_:
        main(["serve", "--config", "c"])  # no --data
    assert exit_.value.code == 2
    assert "--data" in capsys.readouterr().err


def test_module_runs_main(monkeypatch, capsys):
    """`python -m gregoreo` calls main and exits with what it returns."""
    monkeypatch.setattr("sys.argv", ["gregoreo"])
    # run_module executes the module afresh; the copy this file imported
    # would otherwise make runpy warn that it is already loaded.
    monkeypatch.delitem(sys.modules, "gregoreo.__main__")
    with pytest.raises(SystemExit) as exit_:
        runpy.run_module("gregoreo", run_name="__main__")
    assert exit_.value.code == 2  # no command given: argparse's usage error
    assert "usage" in capsys.readouterr().err


# --- Serving, in this process ---------------------------------------------------


class Signals:
    """What main installs for SIGTERM and SIGINT, kept instead of installed."""

    def __init__(self) -> None:
        self.handlers: dict[int, object] = {}
        self.installed = threading.Event()

    def __call__(self, number, handler):
        self.handlers[number] = handler
        if len(self.handlers) == 2:
            self.installed.set()


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_sigterm_closes_store_and_medium_and_returns_0(capsys, config, data, number):
    signals = Signals()
    result: list[int] = []
    thread = threading.Thread(
        target=lambda: result.append(main(serve_argv(config, data), on_signal=signals)),
        daemon=True,
    )
    thread.start()
    assert signals.installed.wait(10), "serve did not bind within 10 s"
    assert set(signals.handlers) == {signal.SIGTERM, signal.SIGINT}
    err = capsys.readouterr().err
    assert err.startswith("gregoreo listening on 127.0.0.1:") and err.count("\n") == 1
    url = "http://" + err.removeprefix("gregoreo listening on ").strip()

    process = ServeProcess.__new__(ServeProcess)  # only its HTTP helpers
    process.url = url
    now = int(time.time() * 1000)
    assert process.write([series({"__name__": "temp", "host": "a"}, now, 0.95)]) == 204
    assert process.status()[0] == 503  # the alert can't go out: Refusing

    signals.handlers[number](number, None)
    thread.join(10)
    assert result == [0]
    # The store and the medium are closed: the directory is free, and holds the sample.
    with (
        DiskMedium(data, base_of) as medium,
        open_tenant_store(medium, load_config(config), Refusing()) as store,
    ):
        assert [
            (dict(labels.pairs), sample.timestamp) for _, labels, sample in store.latest({})
        ] == [({"__name__": "temp", "host": "a"}, now)]


# --- A real process -------------------------------------------------------------


@pytest.mark.process
def test_serve_end_to_end(config, data):
    """Write, kill -9, restart: /status agrees, and every 204'd sample is in the log."""
    now = int(time.time() * 1000)
    sent = [({"__name__": "temp", "host": f"h{i}"}, now + i, 0.5 + i / 10) for i in range(6)]
    first = ServeProcess(config, data)
    try:
        for labels, timestamp, value in sent:
            assert first.write([series(labels, timestamp, value)]) == 204
        code, before = first.status()
    finally:
        first.kill9()
    # h4 (0.9) is not above the threshold, h5 (1.0) is: one alert, which
    # Refusing never delivers.
    assert code == 503
    assert [p["kind"] for p in before["problems"]] == ["delivery_failing"]

    second = ServeProcess(config, data)
    try:
        code, after = second.status()
        assert code == 503
        assert after == before
    finally:
        exit_code = second.terminate()
    assert exit_code == 0
    assert sum("gregoreo listening on" in line for line in second.lines) == 1

    with (
        DiskMedium(data, base_of) as medium,
        open_tenant_store(medium, load_config(config), Refusing()) as store,
    ):
        found = {
            (dict(labels.pairs)["host"], s.timestamp, s.value) for _, labels, s in store.latest({})
        }
        assert found == {(labels["host"], timestamp, value) for labels, timestamp, value in sent}
        assert len(store.pending) == 1
        assert store.status_view().durable_lsn == after["durable_lsn"]


@pytest.mark.process
def test_second_serve_on_the_same_data_exits_2(tmp_path, config, data):
    first = ServeProcess(config, data)
    try:
        before = tree(tmp_path)
        second = run_serve(config, data)
        assert tree(tmp_path) == before
        assert first.status()[0] == 200  # the first one serves on
    finally:
        exit_code = first.terminate()
    assert (second.returncode, second.stdout, second.stderr) == (
        2,
        "",
        f"data directory in use: {data}\n",
    )
    assert exit_code == 0


@pytest.mark.process
def test_bad_data_directory_exits_2_in_a_real_process(tmp_path, config):
    before = tree(tmp_path)
    result = run_serve(config, tmp_path / "nowhere")
    assert result.returncode == 2
    assert result.stderr.count("\n") == 1 and str(tmp_path / "nowhere") in result.stderr
    assert tree(tmp_path) == before
