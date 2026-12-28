"""`python -m gregoreo ingest` and `gateway` as real child processes, for the tests that kill one.

Samples go the way a Prometheus' do: remote write to the gateway, which reports them to
`ingest` over a Unix socket. The two are started apart, as they are in production:

    with Gateway() as gateway:
        ingest = IngestProcess(config, data, gateway.path)
        assert gateway.write([series({"__name__": "up"}, now, 1.0)]) == 204
        ingest.kill9()

A kill or a stop of `ingest` leaves the gateway running. It answers 503 while nobody listens
at its path, and finds the next `ingest` that does, so a test that kills many needs one
gateway. The gateway holds nothing a kill could lose: what it had not settled gets a 503.

Imports nothing from pytest: tests/lazyfs/driver.py uses it too. Remote write requests are
built with the reference encoder (tests/rw_reference.py), as a Prometheus would send them.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Self

from gregoreo.__main__ import ready
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.gateway.adapters.http.http_gateway import WRITE_PATH
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.port.port_server import PortServer, listen
from gregoreo.ingest.adapters.port.serving import serve
from gregoreo.ingest.application.config import load_config
from gregoreo.ingest.infrastructure.compactor import disk_compactor
from tests.proc import ran_for
from tests.rw_reference import Series, encode_write_request

ROOT = Path(__file__).resolve().parent.parent
GREGOREO = (sys.executable, "-m", "gregoreo")
_LISTENING = "gregoreo listening on "


def line_said(read: Callable[[], str], timeout: float = 10.0) -> str:
    """What `read` gives, call after call, up to the end of a line: for a `main` on
    a thread of the test's process, whose line may come after its signal handlers."""
    said, deadline = read(), time.monotonic() + timeout
    while not said.endswith("\n"):
        assert time.monotonic() < deadline, f"no line, only {said!r}"
        time.sleep(0.005)
        said += read()
    return said


class ServerProcess:
    """A child that says on stderr where it listens, once it does."""

    address: str | None = None  # what it said, set by the drain thread

    def __init__(self, command: Sequence[str]) -> None:
        # stdout to DEVNULL: nothing is written there, and an unread pipe
        # could fill and block the child. stderr is drained by a thread for
        # the same reason: besides the listening line, the store logs there.
        self.proc = subprocess.Popen(
            command,
            cwd=ROOT,
            env={**os.environ, "PYTHONPATH": str(ROOT)},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.lines: list[str] = []
        self._listening = threading.Event()
        self._drain = threading.Thread(target=self._read, daemon=True)
        self._drain.start()

    def _read(self) -> None:
        assert self.proc.stderr is not None
        # The drain owns the pipe: it reads to EOF, then closes it, so no
        # unclosed file is left to the collector (warnings are errors).
        with self.proc.stderr:
            for line in self.proc.stderr:
                self.lines.append(line)
                if line.startswith(_LISTENING) and self.address is None:
                    self.address = line.removeprefix(_LISTENING).rstrip("\n")
                    self._listening.set()
        self._listening.set()  # the process ended: stop waiting

    def bound_or_ended(self, timeout: float = 20.0) -> bool:
        """Wait until it is bound or has ended; False if it stands still instead.

        A start reads the whole audit: 18 s of a processor for 34.5 MB, and 42 to 53 s by the
        clock where 23 processes wanted 10 of them. No fixed time tells a slow start from one
        that hangs, so one that had a processor since it was last looked at is waited for again,
        ten times at most."""
        ran = 0
        for _ in range(10):
            if self._listening.wait(timeout):
                return True
            before, ran = ran, ran_for(self.proc.pid)
            if ran == before:
                return False
        return False

    def listening(self, timeout: float = 20.0) -> str:
        """Its address, once it is bound (an AssertionError if it never is)."""
        if not self.bound_or_ended(timeout) or self.address is None:
            self.proc.kill()
            self._drain.join(10)
            raise AssertionError(f"it did not start: {''.join(self.lines)}")
        return self.address

    def terminate(self, number: signal.Signals = signal.SIGTERM) -> int:
        """SIGTERM (or `number`), then the exit code (what it wrote to stderr is in `lines`)."""
        self.proc.send_signal(number)
        code = self.proc.wait(20)
        self._drain.join(10)
        return code


class IngestProcess(ServerProcess):
    """One `ingest` child that listens at `socket`."""

    killed = False  # from just before the test kills it, or stops it for good

    def __init__(
        self,
        config: Path,
        data: Path,
        socket: Path | None = None,
        *,
        wait: bool = True,
        command: Sequence[str] = (*GREGOREO, "ingest"),
    ) -> None:
        """Start it; with `wait`, until it is bound.

        `wait=False` returns at once, for a kill that should land in startup
        or recovery. `command` replaces `python -m gregoreo ingest` (the
        arguments are appended either way), for an ingest over a deliberately
        broken medium (`ingest_over`); one that names its socket itself needs
        no `socket`.
        """
        super().__init__([*command, *_arguments(config, data, socket)])
        if wait:
            self.listening()

    def kill9(self) -> None:
        """SIGKILL it; it must have been running, and die of the signal, not on its own."""
        assert self.proc.poll() is None, (
            f"ingest exited by itself with {self.proc.returncode}: {''.join(self.lines)}"
        )
        self.killed = True
        self.proc.send_signal(signal.SIGKILL)
        assert self.proc.wait(10) == -signal.SIGKILL
        self._drain.join(10)


class Gateway(ServerProcess):
    """A `gateway` child on a free port, for whichever `ingest` listens at `path`.

    It need not wait for one, so it starts beside the first: only `url`, and what uses it,
    waits until it is bound."""

    def __init__(self) -> None:
        # In /tmp: a socket's path is 107 bytes at most, and pytest's directories are long.
        self._directory = tempfile.TemporaryDirectory(prefix="port", dir="/tmp")
        self.path = Path(self._directory.name) / "port"
        super().__init__([*GREGOREO, "gateway", "--socket", str(self.path), "--port", "0"])

    def __enter__(self) -> Self:
        return self

    def __exit__(self, failed: type[BaseException] | None, *_: object) -> None:
        """End it: with 0 and nothing said but its one line, unless the `with` block raised.

        A pytest fixture never sees the error of its test, so there both are checked."""
        try:
            if failed is None:
                self.listening()  # a signal before it is bound is no graceful stop
                assert (self.terminate(), len(self.lines)) == (0, 1), "".join(self.lines)
        finally:
            self.proc.kill()
            self.proc.wait(10)
            self._drain.join(10)
            self._directory.cleanup()

    @property
    def url(self) -> str:
        return f"http://{self.listening()}"

    def write(self, series: Sequence[Series], timeout: float = 10.0) -> int:
        return write(self.url, series, timeout)

    def status(self) -> tuple[int, dict[str, Any]]:
        return status(self.url)


def write(url: str, series: Sequence[Series], timeout: float = 10.0) -> int:
    """POST remote write to `url`; the HTTP status (an OSError if no answer came)."""
    return answered(url, series, timeout)[0]


def answered(url: str, series: Sequence[Series], timeout: float = 10.0) -> tuple[int, str]:
    """As `write`: the HTTP status, and the body."""
    request = urllib.request.Request(
        url + WRITE_PATH,
        data=encode_write_request(series),
        headers={
            "Content-Type": "application/x-protobuf",
            "Content-Encoding": "snappy",
            "X-Prometheus-Remote-Write-Version": "0.1.0",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as error:
        with error:  # its body is a temporary file: closed, not left to the collector
            return error.code, error.read().decode()


def status(url: str) -> tuple[int, dict[str, Any]]:
    """GET `url`/status: the HTTP status and the JSON body."""
    try:
        with urllib.request.urlopen(url + "/status", timeout=10) as answer:
            return answer.status, json.loads(answer.read())
    except urllib.error.HTTPError as error:
        with error:
            return error.code, json.loads(error.read())


def _arguments(config: Path, data: Path, socket: Path | None) -> list[str]:
    named = [] if socket is None else ["--socket", str(socket)]
    return ["--config", str(config), "--data", str(data), *named]


def run_ingest(config: Path, data: Path, socket: Path) -> subprocess.CompletedProcess[Any]:
    """An `ingest` expected to refuse before it is bound: its exit code and output."""
    return subprocess.run(
        [*GREGOREO, "ingest", *_arguments(config, data, socket)],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )


def ingest_over(ops: FileOps, argv: Sequence[str]) -> None:
    """`python -m gregoreo ingest`'s composition over `ops`, for the disks that tests break.

    Not `gregoreo.__main__.main`: its DiskMedium takes no FileOps, and patching it would be
    patching production code. Its refusals and their exit codes are left out; its `ready`
    (the listening line, and a stop on SIGTERM) and its compactor are here.
    """
    parser = argparse.ArgumentParser()
    for name in ("--config", "--data", "--socket"):
        parser.add_argument(name, required=True)
    args = parser.parse_args(argv)
    with DiskMedium(args.data, base_of, ops=ops) as medium, listen(Path(args.socket)) as listener:
        store = open_store(medium, load_config(args.config))
        serve(
            store,
            PortServer(store, listener),
            lambda stop: ready(args.socket, signal.signal, stop),
            compactor=disk_compactor(store, args.data),
        )


def series(labels: dict[str, str], timestamp: int, value: float) -> TimeSeries:
    return TimeSeries(tuple(labels.items()), ((timestamp, value),), 0)
