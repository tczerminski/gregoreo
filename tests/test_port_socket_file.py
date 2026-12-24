"""The file of the port's socket: its mode, and what is there before and after.

What `port_server.listen` does with it. What an operator is told when it refuses is
tests/test_main.py's, which goes through `--socket`.
"""

import contextlib
import os
import signal
import socket
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import NoReturn

import pytest

from gregoreo.ingest.adapters.port import port_server
from tests.port_client import (
    labelled,
    socket_directory,
)
from tests.port_serving import (
    Loop,
    port_store,
)


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


# --- the socket's file ------------------------------------------------------------------


@pytest.mark.parametrize("umask", [0, 0o022, 0o777])
def test_the_socket_is_the_owner_s_alone_before_anyone_can_connect(
    path: Path, monkeypatch: pytest.MonkeyPatch, umask: int
) -> None:
    # A socket can be connected to once it listens, not before: its mode is looked at
    # then. The umask is the whole process's, and the log's files follow it.
    modes = []
    listen = socket.socket.listen

    def looked_at(listener: socket.socket, *backlog: int) -> None:
        modes.append(stat.S_IMODE(path.stat().st_mode))
        listen(listener, *backlog)

    monkeypatch.setattr(socket.socket, "listen", looked_at)
    before = os.umask(umask)
    try:
        with port_server.listen(path):
            assert stat.S_IMODE(path.stat().st_mode) == 0o600
    finally:
        left = os.umask(before)
    assert modes == [0o600]
    assert left == umask


def test_a_busy_ingest_is_an_ingest_that_listens(path: Path) -> None:
    # Its queue of connections is full: a connect that waits for room would hang the
    # start, and one that does not is no sign of a stale file.
    with socket.socket(socket.AF_UNIX) as listener, socket.socket(socket.AF_UNIX) as waiting:
        listener.bind(str(path))
        listener.listen(0)
        waiting.connect(str(path))
        with _no_wait(), pytest.raises(OSError, match="in use"):
            port_server.listen(path)
        assert path.is_socket()


@contextlib.contextmanager
def _no_wait() -> Iterator[None]:
    """Turns a call that never returns into a failure. The seconds are only ever spent by
    a test that fails."""

    def late(_number: int, _frame: object) -> NoReturn:
        raise AssertionError("it waits")

    before = signal.signal(signal.SIGALRM, late)
    signal.alarm(10)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, before)


def test_an_accept_never_waits(path: Path) -> None:
    # `ingest` has one thread: a client the selector saw and that is not there any more
    # would stop everyone.
    with port_server.listen(path) as listener:
        assert listener.gettimeout() == 0


def test_what_a_stop_leaves_is_what_a_crash_leaves_and_the_next_start_replaces_it(
    path: Path,
) -> None:
    # The file stays: a stop that removed it by its name could remove the one of an
    # `ingest` started there since, and there is one state fewer to start from.
    with port_store() as store:
        for time in (1, 2):
            with Loop(store, path) as loop:
                assert loop.client().report(labelled(time, "a")).up_to == 1
            assert path.is_socket()
            with socket.socket(socket.AF_UNIX) as late, pytest.raises(ConnectionRefusedError):
                late.connect(str(path))
