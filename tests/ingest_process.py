"""`python -m gregoreo ingest` as a real child process, for the tests that kill one.

Imports nothing from pytest. A process is started on port 0 and the port is
read from the one line `ingest` prints once it is bound ("gregoreo listening
on HOST:PORT"). Remote write requests are built with the reference encoder
(tests/rw_reference.py), as a Prometheus would send them.
"""

import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from gregoreo.ingest.adapters.remote_write.http_ingest import WRITE_PATH
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from tests.rw_reference import encode_write_request

ROOT = Path(__file__).resolve().parent.parent
_LISTENING = re.compile(r"gregoreo listening on (\S+):(\d+)\n")


def line_said(read: Callable[[], str], timeout: float = 10.0) -> str:
    """What `read` gives, call after call, up to the end of a line: for a `main` on
    a thread of the test's process, whose line may come after its signal handlers."""
    said, deadline = read(), time.monotonic() + timeout
    while not said.endswith("\n"):
        assert time.monotonic() < deadline, f"no line, only {said!r}"
        time.sleep(0.005)
        said += read()
    return said


class IngestProcess:
    """One `ingest` child: its process, its URL once bound, and the lines it wrote to stderr."""

    url: str | None = None  # set by the drain thread from the listening line

    def __init__(
        self,
        config: Path,
        data: Path,
        *,
        timeout: float = 20.0,
        wait: bool = True,
        command: list[str] | None = None,
    ) -> None:
        """Start it; with `wait`, until it is bound (an AssertionError if it never is).

        `wait=False` returns at once, for a kill that should land in startup
        or recovery. `command` replaces `python -m gregoreo ingest` (the
        arguments `--config`, `--data` and `--port 0` are appended either
        way): tests/lazyfs/driver.py starts an ingest over a deliberately
        broken medium with it, which must print the same listening line.
        """
        if command is None:
            command = [sys.executable, "-m", "gregoreo", "ingest"]
        # stdout to DEVNULL: ingest writes nothing there, and an unread pipe
        # could fill and block the child. stderr is drained by a thread for
        # the same reason: besides the listening line, the store logs there.
        self.proc = subprocess.Popen(
            [*command, "--config", str(config), "--data", str(data), "--port", "0"],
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
        if wait and (not self._listening.wait(timeout) or self.url is None):
            self.proc.kill()
            self._drain.join(10)
            raise AssertionError(f"ingest did not start: {''.join(self.lines)}")

    def _read(self) -> None:
        assert self.proc.stderr is not None
        # The drain owns the pipe: it reads to EOF, then closes it, so no
        # unclosed file is left to the collector (warnings are errors).
        with self.proc.stderr:
            for line in self.proc.stderr:
                self.lines.append(line)
                match = _LISTENING.fullmatch(line)
                if match is not None and self.url is None:
                    self.url = f"http://{match[1]}:{match[2]}"
                    self._listening.set()
        self._listening.set()  # the process ended: stop waiting

    def kill9(self) -> None:
        """SIGKILL it; it must have been running, and die of the signal, not on its own."""
        assert self.proc.poll() is None, (
            f"ingest exited by itself with {self.proc.returncode}: {''.join(self.lines)}"
        )
        self.proc.send_signal(signal.SIGKILL)
        assert self.proc.wait(10) == -signal.SIGKILL
        self._drain.join(10)

    def terminate(self, number: signal.Signals = signal.SIGTERM) -> int:
        """SIGTERM (or `number`), then the exit code (what it wrote to stderr is in `lines`)."""
        self.proc.send_signal(number)
        code = self.proc.wait(20)
        self._drain.join(10)
        return code

    def write(self, series: list[TimeSeries], timeout: float = 10.0) -> int:
        assert self.url is not None
        return write(self.url, series, timeout)

    def status(self) -> tuple[int, dict[str, Any]]:
        assert self.url is not None
        return status(self.url)


def write(url: str, series: list[TimeSeries], timeout: float = 10.0) -> int:
    """POST remote write to `url`; the HTTP status (an OSError if no answer came)."""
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
            code: int = answer.status
            return code
    except urllib.error.HTTPError as error:
        with error:  # its body is a temporary file: closed, not left to the collector
            return error.code


def status(url: str) -> tuple[int, dict[str, Any]]:
    """GET `url`/status: the HTTP status and the JSON body."""
    try:
        with urllib.request.urlopen(url + "/status", timeout=10) as answer:
            return answer.status, json.loads(answer.read())
    except urllib.error.HTTPError as error:
        with error:
            return error.code, json.loads(error.read())


def run_ingest(config: Path, data: Path, timeout: float = 20.0) -> subprocess.CompletedProcess[Any]:
    """An `ingest` expected to refuse before binding: its exit code and output."""
    return subprocess.run(
        [
            *(sys.executable, "-m", "gregoreo", "ingest", "--config", str(config)),
            *("--data", str(data), "--port", "0"),
        ],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def series(labels: dict[str, str], timestamp: int, value: float) -> TimeSeries:
    return TimeSeries(tuple(labels.items()), ((timestamp, value),), 0)
