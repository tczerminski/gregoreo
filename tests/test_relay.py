"""The relay of the container tests (tests/containers/relay.py), in the fast gate: a gateway
that the test plays, and no container.

What it must not do is hide a gateway that fails: a sender repeats what got no answer, so
the test would go on and pass.
"""

import contextlib
import socket
import struct
from collections.abc import Callable, Iterator
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from tests.background import in_background
from tests.containers.conftest import Gregoreo
from tests.gateway_serving import TEXT, WAIT, message

ANSWER = b"HTTP/1.0 204 No Content\r\nX-Odd:  two  blanks\r\n\r\n"
TOO_LARGE = b"HTTP/1.0 413 Too Large\r\nContent-Length: 4\r\n\r\nbig\n"
REQUEST = message("POST", TEXT, b"m 1 1\n", {"Content-Length": "6", "X-Odd": "  two  blanks"})


@contextlib.contextmanager
def _relayed(
    directory: Path, play: Callable[[socket.socket], object]
) -> Iterator[tuple[Gregoreo, Future[None]]]:
    """A `Gregoreo` whose gateway takes one connection and does `play` with it."""

    def gateway() -> None:
        client, _ = listener.accept()
        with client:
            client.settimeout(WAIT)
            play(client)

    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(WAIT)
        address = f"127.0.0.1:{listener.getsockname()[1]}"
        stand_in: Any = SimpleNamespace(listening=lambda: address)
        played = in_background(gateway)
        with Gregoreo(directory, "127.0.0.1", stand_in) as gregoreo:
            yield gregoreo, played


def _heard(gregoreo: Gregoreo, sent: bytes, *, finish: bool = False) -> bytes:
    with socket.create_connection(("127.0.0.1", gregoreo.port), timeout=WAIT) as sender:
        sender.sendall(sent)
        if finish:
            sender.shutdown(socket.SHUT_WR)
        return b"".join(iter(lambda: sender.recv(1 << 16), b""))


def _read(client: socket.socket) -> bytes:
    got = b""
    while len(got) < len(REQUEST):
        got += client.recv(1 << 16)
    return got


def test_the_bytes_go_both_ways_as_they_are(tmp_path: Path) -> None:
    got: list[bytes] = []

    def play(client: socket.socket) -> None:
        got.append(_read(client))
        client.sendall(ANSWER)

    with _relayed(tmp_path, play) as (gregoreo, played):
        assert _heard(gregoreo, REQUEST) == ANSWER
        played.result(WAIT)
    assert got == [REQUEST]
    assert [(r.path, r.status, r.body_size) for r in gregoreo.requests] == [(TEXT, 204, 6)]


def _resets(client: socket.socket) -> None:
    _read(client)
    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))


def _resets_in_its_answer(client: socket.socket) -> None:
    _read(client)
    client.sendall(TOO_LARGE[:-2])


@pytest.mark.parametrize(
    ("play", "fault"),
    [
        (_resets, "ConnectionResetError"),
        (_read, "no whole answer: b''"),
        (_resets_in_its_answer, "no whole answer: b'HTTP/1.0 413"),
    ],
    ids=["reset", "silence", "half-an-answer"],
)
def test_a_gateway_that_drops_a_request_fails_the_test(
    tmp_path: Path, play: Callable[[socket.socket], object], fault: str
) -> None:
    def a_test() -> None:
        with _relayed(tmp_path, play) as (gregoreo, played):
            heard.append(_heard(gregoreo, REQUEST))
            played.result(WAIT)

    heard: list[bytes] = []
    with pytest.raises(AssertionError, match=fault):
        a_test()
    assert heard == [b""]


def test_a_gateway_that_refuses_the_connection_fails_the_test(tmp_path: Path) -> None:
    with socket.create_server(("127.0.0.1", 0)) as gone:
        address = f"127.0.0.1:{gone.getsockname()[1]}"
    stand_in: Any = SimpleNamespace(listening=lambda: address)
    gregoreo = Gregoreo(tmp_path, "127.0.0.1", stand_in)
    assert _heard(gregoreo, REQUEST) == b""
    with pytest.raises(AssertionError, match="ConnectionRefusedError"):
        gregoreo.__exit__()


def test_an_answer_before_the_body_is_read_is_passed_on(tmp_path: Path) -> None:
    # As the gateway's 413: it closes with the body unread, which resets the connection
    # under the relay's send. More bytes than the sockets between them hold.
    def play(client: socket.socket) -> None:
        client.recv(64)
        client.sendall(TOO_LARGE)

    with _relayed(tmp_path, play) as (gregoreo, _):
        assert _heard(gregoreo, message("POST", TEXT, bytes(40 << 20))) == TOO_LARGE
    assert [(r.status, r.body_size) for r in gregoreo.requests] == [(413, 40 << 20)]


@pytest.mark.parametrize("sent", [REQUEST[:20], REQUEST[:-1]], ids=["headers", "body"])
def test_a_sender_that_leaves_in_its_request_is_no_fault_of_the_gateway(
    tmp_path: Path, sent: bytes
) -> None:
    # The gateway is not asked: to it the connection would stay open, and only its own
    # timeout would end the wait.
    with socket.create_server(("127.0.0.1", 0)) as gateway:
        gateway.settimeout(0)
        address = f"127.0.0.1:{gateway.getsockname()[1]}"
        stand_in: Any = SimpleNamespace(listening=lambda: address)
        with Gregoreo(tmp_path, "127.0.0.1", stand_in) as gregoreo:
            assert _heard(gregoreo, sent, finish=True) == b""
        assert gregoreo.requests == []
        with pytest.raises(BlockingIOError):  # nobody came
            gateway.accept()
