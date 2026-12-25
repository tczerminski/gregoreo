"""`python -m gregoreo gateway --socket PATH [--host HOST] [--port PORT]`: the command, in
this process. The real process is tests/test_gateway_process.py's (`-m process`).

Its line, `gregoreo listening on HOST:PORT`, and its exit codes are those of `ingest` and
`query`: 0 after a signal, 2 for an address it cannot have. No `ingest` is needed to
start: until there is one, a sender is told 503.
"""

import re
import signal
import socket
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from gregoreo.gateway import compose
from gregoreo.gateway.application.ingest_stream import IngestStream
from gregoreo.gateway.application.ports import Connect
from tests.background import in_background
from tests.gateway_serving import TEXT, WAIT, Reply, message
from tests.ingest_process import line_said
from tests.port_client import socket_directory
from tests.port_serving import Loop, port_store, written

type Handler = Callable[[int, object], object]


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


class Signals:
    """What the command installs for its signals, kept and not installed."""

    def __init__(self) -> None:
        self.handlers: dict[int, Handler] = {}

    def __call__(self, number: int, handler: Handler) -> None:
        self.handlers[number] = handler


def _argv(path: Path, port: int = 0) -> list[str]:
    return ["gateway", "--socket", str(path), "--port", str(port)]


def _listening(capsys: pytest.CaptureFixture[str]) -> tuple[str, int]:
    said = line_said(lambda: capsys.readouterr().err)
    match = re.fullmatch(r"gregoreo listening on (\S+):(\d+)\n", said)
    assert match, said
    return match[1], int(match[2])


def _asked(address: tuple[str, int], sent: bytes) -> Reply:
    with socket.create_connection(address, timeout=WAIT) as client:
        client.sendall(sent)
        return Reply.read(b"".join(iter(lambda: client.recv(1 << 16), b"")))


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_it_serves_without_an_ingest_until_a_signal_and_exits_0(
    capsys: pytest.CaptureFixture[str], path: Path, number: signal.Signals
) -> None:
    signals = Signals()
    serving = in_background(main, _argv(path), on_signal=signals)
    address = _listening(capsys)
    assert address[0] == "127.0.0.1"
    assert _asked(address, message("GET", "/health")).status == 503
    assert _asked(address, message("POST", TEXT, b"up 1\n")).status == 503
    assert set(signals.handlers) == {signal.SIGTERM, signal.SIGINT}
    signals.handlers[number](number, None)
    assert serving.result(WAIT) == 0
    assert capsys.readouterr() == ("", "")
    assert not path.exists()  # the socket is `ingest`'s to make


def test_it_reports_to_the_ingest_at_its_socket_and_leaves_no_stream(
    capsys: pytest.CaptureFixture[str], path: Path
) -> None:
    signals = Signals()
    with port_store() as store, Loop(store, path) as ingest:
        serving = in_background(main, _argv(path), on_signal=signals)
        address = _listening(capsys)
        for sent, status in (
            (message("POST", TEXT, b'cpu{host="a"} 1 10\n'), 204),
            (message("GET", "/status"), 200),
        ):
            asking = in_background(_asked, address, sent)
            deadline = time.monotonic() + WAIT
            while not asking.done():
                assert time.monotonic() < deadline, "never answered"
                ingest.round()
            assert asking.result(0).status == status
        assert ingest.connections == 1
        signals.handlers[signal.SIGTERM](signal.SIGTERM, None)
        assert serving.result(WAIT) == 0
        ingest.settle()
        assert ingest.connections == 0
        assert written(store) == [("a", 10, 1.0)]


def test_it_says_that_it_listens_once_its_signal_handlers_are_there(
    capsys: pytest.CaptureFixture[str], path: Path
) -> None:
    # Whoever reads the line may send a signal at once. The one here comes even sooner.
    said_before: list[str] = []

    def on_signal(number: int, handler: Handler) -> None:
        said_before.append(capsys.readouterr().err)
        handler(number, None)

    assert in_background(main, _argv(path), on_signal=on_signal).result(WAIT) == 0
    assert said_before == ["", ""]
    assert capsys.readouterr().err.startswith("gregoreo listening on 127.0.0.1:")


def test_a_port_in_use_exits_2(capsys: pytest.CaptureFixture[str], path: Path) -> None:
    signals = Signals()
    with socket.create_server(("127.0.0.1", 0)) as taken:
        port = taken.getsockname()[1]
        assert main(_argv(path, port), on_signal=signals) == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"cannot listen on 127.0.0.1:{port}: Address already in use\n"
    assert signals.handlers == {}


def test_a_host_that_is_not_this_machine_s_exits_2(
    capsys: pytest.CaptureFixture[str], path: Path
) -> None:
    # 192.0.2.1 is kept for documentation (RFC 5737): no machine has it.
    assert main([*_argv(path), "--host", "192.0.2.1"], on_signal=Signals()) == 2
    assert capsys.readouterr().err.startswith("cannot listen on 192.0.2.1:0: ")


@pytest.mark.parametrize("port", [70000, -1])
def test_a_port_nobody_can_have_exits_2(
    capsys: pytest.CaptureFixture[str], path: Path, port: int
) -> None:
    # Python refuses it itself, with an OverflowError, which is no OSError.
    signals = Signals()
    assert main(_argv(path, port), on_signal=signals) == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert re.fullmatch(rf"cannot listen on 127\.0\.0\.1:{port}: .*0-65535.*\n", err)
    assert signals.handlers == {}


def test_a_bug_before_binding_is_not_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, path: Path
) -> None:
    def serve(*_: object) -> None:
        raise RuntimeError("a bug")

    monkeypatch.setattr(compose, "serve", serve)
    with pytest.raises(RuntimeError, match="a bug"):
        main(_argv(path), on_signal=Signals())


@pytest.mark.parametrize("bug", [OSError, OverflowError])
def test_an_error_after_binding_is_not_a_usage_error(path: Path, bug: type[Exception]) -> None:
    def on_signal(_number: int, _handler: Handler) -> None:
        raise bug("a bug")

    with pytest.raises(bug, match="a bug"):
        main(_argv(path), on_signal=on_signal)


def test_it_is_on_loopback_port_8428_unless_told_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Not bound here: another program may hold the port.
    given: list[object] = []

    def run(socket: Path, host: str, port: int, on_signal: object) -> int:
        given.append((socket, host, port, on_signal))
        return 7

    monkeypatch.setattr(compose, "run", run)
    signals = Signals()
    assert main(["gateway", "--socket", "s"], on_signal=signals) == 7
    assert main(["gateway", "--socket", "s", "--host", "h", "--port", "1"], on_signal=signals) == 7
    assert given == [(Path("s"), "127.0.0.1", 8428, signals), (Path("s"), "h", 1, signals)]


def test_it_does_not_start_without_a_socket(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(compose, "run", lambda *_: 0)  # started, it would serve for ever
    with pytest.raises(SystemExit) as ended:
        main(["gateway"], on_signal=Signals())
    assert ended.value.code == 2
    assert "--socket" in capsys.readouterr().err


def test_the_stream_keeps_its_own_clock(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    # The monotonic one, which is its default (tests/test_gateway_owed.py): given or left out,
    # it is that one. To see it by a wait would take a minute.
    given: list[object] = []

    def stream(
        connect: Connect, clock: Callable[[], float] = time.monotonic, **named: Any
    ) -> IngestStream:
        given.append(clock)
        return IngestStream(connect, clock, **named)

    monkeypatch.setattr(compose, "IngestStream", stream)
    monkeypatch.setattr(compose, "serve", lambda *_: None)
    assert main(_argv(path), on_signal=Signals()) == 0
    assert given == [time.monotonic]


def test_ingest_has_ten_seconds_for_a_frame(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], path: Path
) -> None:
    given: list[object] = []

    def connect(at: Path, timeout: float) -> object:
        given.append((at, timeout))
        raise ConnectionRefusedError("nobody")

    monkeypatch.setattr(compose, "connect", connect)
    signals = Signals()
    serving = in_background(main, _argv(path), on_signal=signals)
    assert _asked(_listening(capsys), message("GET", "/health")).status == 503
    signals.handlers[signal.SIGTERM](signal.SIGTERM, None)
    assert serving.result(WAIT) == 0
    assert given == [(path, 10.0)]
    assert compose.ACKNOWLEDGEMENT_TIMEOUT == 10.0
