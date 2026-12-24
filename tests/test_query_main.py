"""`python -m gregoreo query`: the command, in this process (`main`, with the
signal handlers kept rather than installed) and, with `-m process`, as a
real process beside a real `ingest`.
"""

import errno
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, NoReturn

import pytest

from gregoreo.__main__ import main
from tests.background import in_background
from tests.explain_store import hot
from tests.ingest_process import ROOT, Gateway, IngestProcess, line_said, series
from tests.test_live_shard import fired, wait_until
from tests.test_query_http import get_json, tree

# `python -m gregoreo query`.

CHECK = {
    "type": "threshold",
    "name": "hot",
    "matcher": {"__name__": "temp"},
    "threshold": 0.9,
    "independent_by": ["host"],
}


@pytest.fixture
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


class Signals:
    def __init__(self) -> None:
        self.handlers: dict[int, Callable[[int, object], object]] = {}
        self.installed = threading.Event()

    def __call__(self, number: int, handler: Callable[[int, object], object]) -> None:
        self.handlers[number] = handler
        if len(self.handlers) == 2:
            self.installed.set()


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_query_serves_until_a_signal_and_returns_0(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path, number: signal.Signals
) -> None:
    data = tmp_path / "data"
    fired(data)
    tree_before = tree(data)
    signals = Signals()
    result: list[int] = []
    argv = ["query", "--data", str(data), "--config", str(config), "--port", "0"]
    thread = threading.Thread(
        target=lambda: result.append(main([*argv, "--cache-bytes", "1048576"], on_signal=signals)),
        daemon=True,
    )
    thread.start()
    assert signals.installed.wait(10)
    err = line_said(lambda: capsys.readouterr().err)
    assert err.startswith("gregoreo listening on 127.0.0.1:")
    assert err.count("\n") == 1
    url = "http://" + err.removeprefix("gregoreo listening on ").strip()
    wait_until(lambda: get_json(url, "/api/shard")[1]["reader"]["caught_up"])
    status, answer = get_json(url, "/api/checks/hot")
    assert status == 200
    assert answer["definitions"][f"hot@{hot().version}"]["source"] == "config"
    signals.handlers[number](number, None)
    thread.join(10)
    assert result == [0]
    assert tree(data) == tree_before


def test_query_stops_on_a_signal_its_own_thread_handles(tmp_path: Path) -> None:
    # As Python runs a handler: on the main thread, which is the one that
    # serves. `shutdown` waits for that thread, so called from it, it would
    # wait for itself. Here the signal comes as soon as its handler is there.
    data = tmp_path / "data"
    fired(data)
    argv = ["query", "--data", str(data), "--port", "0"]
    serving = in_background(main, argv, on_signal=lambda number, handler: handler(number, None))
    assert serving.result(10) == 0


def test_query_says_it_listens_once_its_signal_handlers_are_there(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    # As for `ingest` (tests/test_main.py): a SIGTERM sent on reading the line stops it.
    data = tmp_path / "data"
    fired(data)
    said_before: list[str] = []

    def on_signal(number: int, handler: Callable[[int, object], object]) -> None:
        said_before.append(capsys.readouterr().err)
        handler(number, None)

    argv = ["query", "--data", str(data), "--port", "0"]
    assert in_background(main, argv, on_signal=on_signal).result(10) == 0
    assert said_before == ["", ""]
    assert capsys.readouterr().err.startswith("gregoreo listening on 127.0.0.1:")


def refused(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str]:
    code = main(["query", *argv], on_signal=lambda _number, _handler: None)
    return code, capsys.readouterr().err


def test_query_of_a_missing_data_directory_exits_2(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    code, err = refused(capsys, "--data", str(tmp_path / "nowhere"), "--port", "0")
    assert code == 2
    assert err.startswith(f"data directory {tmp_path / 'nowhere'}: No such file or directory")
    assert not (tmp_path / "nowhere").exists()


def test_query_with_a_bad_config_exits_2(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path
) -> None:
    (config / "checks" / "hot.json").write_text("{")
    data = tmp_path / "data"
    data.mkdir()
    code, err = refused(capsys, "--data", str(data), "--config", str(config), "--port", "0")
    assert code == 2
    assert err.startswith(f"config directory {config}: ")


def test_query_on_a_port_in_use_exits_2(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        code, err = refused(capsys, "--data", str(data), "--port", str(port))
    assert code == 2
    assert err.startswith(f"cannot listen on 127.0.0.1:{port}: ")


@pytest.mark.parametrize("value", ["-1", "lots"])
def test_query_with_bad_cache_bytes_is_a_usage_error(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, value: str
) -> None:
    with pytest.raises(SystemExit) as exited:
        main(["query", "--data", str(tmp_path), "--cache-bytes", value])
    assert exited.value.code == 2
    assert "--cache-bytes" in capsys.readouterr().err


def test_an_io_error_opening_the_data_exits_70(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def failing(*_args: object, **_options: object) -> NoReturn:
        raise OSError(errno.EIO, "Input/output error", str(tmp_path))

    monkeypatch.setattr("gregoreo.__main__.open_live_shard", failing)
    code, err = refused(capsys, "--data", str(tmp_path), "--port", "0")
    assert code == 70
    assert err == f"data directory {tmp_path}: Input/output error: {tmp_path}\n"


def test_an_os_error_after_binding_is_not_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class Bound:
        server_address = ("127.0.0.1", 1)

    def serve(
        _live: object, _host: str, _port: int, ready: Callable[[Bound], None], **_options: object
    ) -> NoReturn:
        ready(Bound())
        raise OSError(errno.EBADF, "Bad file descriptor")

    monkeypatch.setattr("gregoreo.__main__.serve_query", serve)
    with pytest.raises(OSError, match="Bad file descriptor"):
        main(["query", "--data", str(tmp_path), "--port", "0"], on_signal=lambda _n, _h: None)


# A real process.


@pytest.mark.process
def test_query_beside_ingest_end_to_end(tmp_path: Path, config: Path, gateway: Gateway) -> None:
    """`ingest` and `query` as real processes on one data directory: a remote
    write to the gateway fires the check, and `query` shows the alert open."""
    data = tmp_path / "data"
    data.mkdir()
    ingest = IngestProcess(config, data, gateway.path)
    query = subprocess.Popen(
        [
            *(sys.executable, "-m", "gregoreo", "query", "--data", str(data)),
            *("--config", str(config), "--port", "0"),
        ],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert query.stderr is not None  # piped
    try:
        line = query.stderr.readline()
        assert line.startswith("gregoreo listening on 127.0.0.1:"), line
        url = "http://" + line.removeprefix("gregoreo listening on ").strip()
        now = int(time.time() * 1000)
        assert gateway.write([series({"__name__": "temp", "host": "a"}, now, 0.95)]) == 204

        def open_alerts() -> list[Any]:
            alerts: list[Any] = get_json(url, "/api/shard")[1]["open_alerts"]
            return alerts

        wait_until(lambda: open_alerts() != [], timeout=20)
        [alert] = open_alerts()
        assert (alert["check"], alert["group"]) == ("hot", {"host": "a"})
        status, chart = get_json(
            url,
            f"/api/series?check=hot&group_key={alert['group_key']}"
            f"&opening_lsn={alert['opened']['lsn']}",
        )
        assert status == 200
        assert chart["points"] == [[now, 0.95]]
    finally:
        query.send_signal(signal.SIGTERM)
        assert query.wait(20) == 0
        query.stderr.close()
        assert ingest.terminate() == 0
