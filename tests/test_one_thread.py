"""`ingest` as a real process: one thread at every moment, and how it ends.

tests/test_architecture.py holds that nothing under `gregoreo/ingest/`
imports threads; this counts those the running process has, whoever started
them (`Threads:` in /proc/<pid>/status). The loop itself is
tests/test_serve_loop.py's; here are its ends that only a process has: the
exit codes, signals, a disk that fails.

A compaction is held by stopping its child (SIGSTOP), so what is asserted
during one is not a matter of timing.
"""

import argparse
import contextlib
import errno
import functools
import os
import signal
import socket
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import override

import pytest

from gregoreo.__main__ import ready
from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.remote_write.http_ingest import PATH, serve
from gregoreo.ingest.application.config import load_config
from gregoreo.ingest.application.delivery import Refusing
from gregoreo.ingest.infrastructure.compactor import disk_compactor
from tests.background import in_background
from tests.ingest_process import IngestProcess, series
from tests.stores import disk_events

pytestmark = pytest.mark.process

WAIT = 30  # seconds: only ever reached when a test is already failing
BROKEN = "GREGOREO_TEST_BROKEN"  # names a file: once it exists, the disk has failed
START_MS = int(time.time() * 1000)  # read once: see _send


@pytest.fixture
def config(tmp_path: Path) -> Path:
    """Segments so small that a few requests make one to compact; no check."""
    directory = tmp_path / "config"
    directory.mkdir()
    (directory / "shard.json").write_text('{"segment_size": 1024}')
    return directory


@pytest.fixture
def ingest(config: Path, tmp_path: Path) -> Iterator[IngestProcess]:
    (tmp_path / "data").mkdir()
    process = IngestProcess(config, tmp_path / "data")
    try:
        yield process
    finally:
        process.proc.kill()
        process.proc.wait(WAIT)


def _until[T](found: Callable[[], T], what: str) -> T:
    """What `found` answers, once it is something."""
    deadline = time.monotonic() + WAIT
    while not (answer := found()):
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.01)
    return answer


def _status(pid: int, field: str) -> str:
    """A field of /proc/<pid>/status, or "" if the process is gone."""
    try:
        text = Path(f"/proc/{pid}/status").read_text()
    except FileNotFoundError, ProcessLookupError:
        return ""
    return next(line.split()[1] for line in text.splitlines() if line.startswith(field + ":"))


def _threads(process: IngestProcess) -> int:
    return int(_status(process.proc.pid, "Threads"))


def _sockets(process: IngestProcess) -> int:
    directory = f"/proc/{process.proc.pid}/fd"
    links = []
    for fd in os.listdir(directory):
        try:
            links.append(os.readlink(f"{directory}/{fd}"))
        except FileNotFoundError:
            continue  # closed since it was listed
    return sum(link.startswith("socket:") for link in links)


def _send(process: IngestProcess, sender: int, n: int) -> None:
    """One request of one sample, value `n`, which must be answered 204. A sender's
    `n` rises from each request to its next."""
    labels = {"__name__": "load", "sender": str(sender)}
    # Not the time now: a request takes a fifth of a millisecond, and a series'
    # second sample with the timestamp of its first is refused (400).
    assert process.write([series(labels, START_MS + n, n)]) == 204


def _builds(pid: int) -> bool:
    """Whether the process runs a compaction's build: False too if it is gone."""
    try:
        return b"build_child" in Path(f"/proc/{pid}/cmdline").read_bytes()
    except FileNotFoundError, ProcessLookupError:
        return False


def _settled(child: int) -> str | None:
    """The state of a process sent a SIGSTOP, once it is one it stays in."""
    state = _status(child, "State") or "gone"
    return state if state in ("T", "Z", "gone") else None


def _held_compaction(process: IngestProcess) -> tuple[int, int]:
    """Write, as a sender no test uses, until a compaction builds, and stop its child:
    the child's pid, and how many requests it took. That build now never ends by itself."""
    sent = 0

    def held() -> int | None:
        nonlocal sent
        _send(process, -1, sent)
        sent += 1
        for child in map(int, filter(str.isdigit, os.listdir("/proc"))):
            # Only once it runs its own program: subprocess starts it with vfork, which
            # holds ingest in the kernel until the child's exec, so a child stopped
            # before that stops ingest too. Until then its command line is ingest's.
            if _status(child, "PPid") == str(process.proc.pid) and _builds(child):
                # One that ended first is a zombie (Z) or gone (""): the next one, then.
                with contextlib.suppress(ProcessLookupError):
                    os.kill(child, signal.SIGSTOP)
                if _until(functools.partial(_settled, child), "the child stopped") == "T":
                    return child
        return None

    child = _until(held, "a compaction's child")
    assert child is not None
    return child, sent


def _values(data: Path) -> set[float]:
    """The values of the samples in the log, read back as a restart reads it."""
    return {r.event.sample.value for r in disk_events(data) if isinstance(r.event, SampleAppended)}


def test_ingest_has_one_thread_at_every_moment(ingest: IngestProcess) -> None:
    assert _threads(ingest) == 1  # bound, nothing served yet

    def sender(number: int) -> set[int]:
        seen = set()
        for n in range(number, 200, 16):
            _send(ingest, number, n)
            seen.add(_threads(ingest))
        return seen

    sending = [in_background(sender, number) for number in range(16)]
    assert set().union(*(future.result(2 * WAIT) for future in sending)) == {1}
    _held_compaction(ingest)
    assert _threads(ingest) == 1


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_while_idle_exits_0(
    ingest: IngestProcess, tmp_path: Path, number: signal.Signals
) -> None:
    _send(ingest, 0, 1)
    assert ingest.terminate(number) == 0, "".join(ingest.lines)
    assert _values(tmp_path / "data") == {1.0}


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_in_the_middle_of_a_body_lets_the_request_finish_and_exits_0(
    ingest: IngestProcess, tmp_path: Path, number: signal.Signals
) -> None:
    assert ingest.url is not None
    host, port = ingest.url.removeprefix("http://").split(":")
    pid, idle = ingest.proc.pid, _sockets(ingest)
    body = b'load{i="1"} 1\nload{i="2"} 2\n'  # stamped by ingest: now
    with socket.create_connection((host, int(port)), timeout=WAIT) as client:
        client.sendall(
            f"POST {PATH} HTTP/1.0\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body[:20]
        )
        _until(lambda: _sockets(ingest) > idle, "the request accepted")
        _until(lambda: _status(pid, "State") == "S", "ingest waiting for the rest")
        waits = int(_status(pid, "voluntary_ctxt_switches"))
        ingest.proc.send_signal(number)
        # It waits again: the signal's handler has run, and the request holds the stop.
        _until(lambda: int(_status(pid, "voluntary_ctxt_switches")) > waits, "the signal handled")
        assert _threads(ingest) == 1  # a stop starts no thread either
        client.sendall(body[20:])
        assert b" 204 " in b"".join(iter(lambda: client.recv(4096), b""))
    assert ingest.proc.wait(WAIT) == 0
    assert _values(tmp_path / "data") == {1.0, 2.0}


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_during_a_compaction_exits_0_and_leaves_no_child(
    ingest: IngestProcess, tmp_path: Path, number: signal.Signals
) -> None:
    child, sent = _held_compaction(ingest)
    assert ingest.terminate(number) == 0, "".join(ingest.lines)
    # Killed, not waited for. Reaped by ingest, or by the init of the container.
    _until(lambda: _status(child, "State") == "", "the child gone")
    assert _values(tmp_path / "data") == {float(n) for n in range(sent)}


class BrokenDisk(FileOps):
    """A disk that fails for good once the file BROKEN names exists: a sync is an
    EIO, and from then on a close never returns."""

    def __init__(self) -> None:
        self._failed = False

    @override
    def fsync(self, fd: int) -> None:
        if os.path.exists(os.environ[BROKEN]):
            self._failed = True
            raise OSError(errno.EIO, "Input/output error")
        super().fsync(fd)

    @override
    def close(self, fd: int) -> None:
        while self._failed:
            signal.pause()
        super().close(fd)


def broken_ingest(argv: list[str]) -> None:
    """`python -m gregoreo ingest`'s composition over a BrokenDisk, its own `ready` and
    compactor included (`main`'s DiskMedium takes no FileOps)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--data", required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args(argv)
    with DiskMedium(args.data, base_of, ops=BrokenDisk()) as medium:
        store = open_store(medium, load_config(args.config), Refusing())
        serve(
            store,
            port=args.port,
            ready=lambda server: ready(server, signal.signal, server.stop),
            compactor=disk_compactor(store, args.data),
        )


def test_an_append_that_fails_exits_70_even_when_closing_would_hang(
    config: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken, data = tmp_path / "broken", tmp_path / "data"
    monkeypatch.setenv(BROKEN, str(broken))
    data.mkdir()
    script = "import sys; from tests.test_one_thread import broken_ingest as b; b(sys.argv[1:])"
    process = IngestProcess(config, data, command=[sys.executable, "-c", script])
    try:
        _send(process, 0, 1)
        broken.touch()
        with pytest.raises(OSError, match=r"closed connection|reset by peer"):
            _send(process, 0, 2)  # no answer: its sender resends
        assert process.proc.wait(WAIT) == 70
    finally:
        process.proc.kill()
        process.proc.wait(WAIT)
    assert "Input/output error" in "".join(process.lines)
    assert 1.0 in _values(data)
