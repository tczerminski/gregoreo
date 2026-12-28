"""`gregoreo checks` run by a test, and the `ingest` it meets.

The tool waits by the clock and the pause that `main` is given, and by nothing else. `Port` is
both, and the `ingest` beside them: whenever the tool reads the clock, which a client of the
port does before each wait, `ingest` does all that it can. So there is no thread here, no test
waits, and what somebody else does falls between two steps of the tool each time.

The answers of an `ingest` that keeps to the page come from a real store, over a real socket.
Those of one that does not are `tests/answering_port.py`'s.
"""

import json
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.facts.domain.port import Frame
from gregoreo.ingest.application import TimeSeriesStore
from tests.answering_port import AnsweringPort, Said
from tests.port_client import socket_directory
from tests.port_serving import AT, Loop
from tests.shard_starts import Shard

LOOK = "look with `gregoreo checks list` before running the command again"


@dataclass(frozen=True)
class Ran:
    """What one run of the tool gave: its exit code, and the lines of both streams."""

    code: int | str | None
    out: list[str]
    err: list[str]


class _Seen:
    """A store whose bundles go through `report_bundle`, and that is the store in all else."""

    def __init__(
        self,
        store: TimeSeriesStore,
        report_bundle: Callable[[Bundle], Sequence[int | BundleRefusal]],
    ) -> None:
        self.report_bundle = report_bundle
        self._store = store

    def __getattr__(self, name: str) -> Any:
        return getattr(self._store, name)


class Port:
    """An `ingest` over the log in `data`, on a socket, with the clock and the pause of the tool.

    `bundles` are those it was given to judge. What a test hands it to do is done once each:

    - `meanwhile`: before a bundle is judged, so after the tool has read the audit;
    - `pauses`: at a pause of the tool;
    - `unread`: so many connections end before a byte of them is read;
    - `unanswered`: so many bundles are judged, and written if they pass, and the connection
      ends before the answer: what a kill between the sync and the send leaves.
    """

    def __init__(self, data: Path, directory: Path, check_of: Callable[[bytes], Check]) -> None:
        self.data, self.path = data, directory / "port"
        self.now = 0.0
        self.paused: list[float] = []
        self.bundles: list[Bundle] = []
        self.meanwhile: deque[Callable[[], object]] = deque()
        self.pauses: deque[Callable[[], object]] = deque()
        self.unread = self.unanswered = 0
        self._check_of = check_of
        self._shard = Shard(data)
        self._shard.now = AT
        self._running: tuple[TimeSeriesStore, Loop] | None = None

    @property
    def store(self) -> TimeSeriesStore:
        assert self._running is not None
        return self._running[0]

    @property
    def connections(self) -> int:
        """How many there have been since the last start."""
        assert self._running is not None
        return len(self._running[1].listener.accepted)

    def start(self) -> None:
        self.data.mkdir(exist_ok=True)
        store = self._shard.start(check_of=self._check_of)
        # The store as the port sees it, so that what a test does to it is not taken for the
        # tool's.
        seen: Any = _Seen(store, self._judge)
        self._running = store, Loop(seen, self.path)

    def _judge(self, bundle: Bundle) -> Sequence[int | BundleRefusal]:
        assert self._running is not None
        store, loop = self._running
        self.bundles.append(bundle)
        if self.meanwhile:
            self.meanwhile.popleft()()
        answer = store.report_bundle(bundle)
        if self.unanswered:
            self.unanswered -= 1
            loop.listener.accepted[-1].fails = ConnectionResetError()
        return answer

    def stop(self) -> None:
        """Its end leaves the files as a kill does, the socket's too."""
        if self._running is not None:
            _, loop = self._running
            self._running = None
            loop.__exit__()
            self._shard.stop()

    def clock(self) -> float:
        if self._running is not None:
            _, loop = self._running
            accepted = len(loop.listener.accepted)
            while loop.round():
                if self.unread and len(loop.listener.accepted) > accepted:
                    self.unread -= 1
                    accepted = len(loop.listener.accepted)
                    loop.listener.accepted[-1].fails = ConnectionResetError()
        return self.now

    def sleep(self, seconds: float) -> None:
        self.paused.append(seconds)
        self.now += seconds
        if self.pauses:
            self.pauses.popleft()()


class Tool:
    """The command line. Its files are in `directory`."""

    def __init__(self, directory: Path, data: Path, capsys: pytest.CaptureFixture[str]) -> None:
        self.directory, self.data = directory, data
        self._capsys = capsys

    def file(self, name: str, content: object) -> Path:
        path = self.directory / name
        path.write_text(content if isinstance(content, str) else json.dumps(content))
        return path

    def run(
        self,
        *arguments: object,
        clock: Callable[[], float],
        sleep: Callable[[float], object],
    ) -> Ran:
        """`gregoreo checks` with these arguments and no others."""
        self._capsys.readouterr()
        code: int | str | None
        try:
            code = main(["checks", *map(str, arguments)], clock=clock, sleep=sleep)
        except SystemExit as stopped:  # argparse's own refusals
            code = stopped.code
        except KeyboardInterrupt:  # left alone, it would end the run of the tests
            code = "a traceback"
        out, err = self._capsys.readouterr()
        assert all(not text or text.endswith("\n") for text in (out, err))
        return Ran(code, out.splitlines(), err.splitlines())

    def at(self, port: Port | AnsweringPort, *arguments: object) -> Ran:
        """The same with the data directory and the socket of `port`, by its time."""

        def pass_by(seconds: float) -> None:
            port.now += seconds

        return self.run(
            *arguments,
            *("--data", self.data, "--socket", port.path),
            clock=port.clock,
            sleep=port.sleep if isinstance(port, Port) else pass_by,
        )

    def list(self, *options: object) -> Ran:
        """`checks list`, which has nobody to wait for."""
        return self.run("list", "--data", self.data, *options, clock=never, sleep=never)


def never(*_: object) -> Any:
    raise AssertionError("it looks at the time, and has nothing to wait for")


@contextmanager
def port_over(data: Path, check_of: Callable[[bytes], Check] = check_of) -> Iterator[Port]:
    """A `Port` that runs."""
    with socket_directory() as directory:
        port = Port(data, directory, check_of)
        port.start()
        try:
            yield port
        finally:
            port.stop()


@contextmanager
def answering(*answers: Said | Frame | bytes) -> Iterator[AnsweringPort]:
    """An `ingest` that says just this to one frame after another."""
    said = [one if isinstance(one, Said) else Said(one) for one in answers]
    with socket_directory() as directory, AnsweringPort(directory / "port", *said) as port:
        yield port
