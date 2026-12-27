"""An `ingest` that a client reaches over a real socket, and that says what a test wrote.

It has no thread. A client of the port reads its clock before each wait
(`connect(path, timeout, clock=...)`), and that is when this one acts: it reads what came
and answers each whole frame with the next of its `answers`. So nothing here waits, and a
deadline passes when the test says so.
"""

import socket
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import Self

from gregoreo.facts.domain.port import Acknowledged, Frame, Refusal, StreamEnded
from gregoreo.facts.infrastructure.port_codec import OPENING, encode
from gregoreo.facts.infrastructure.port_connection import PortConnection, connect

SILENCE = 1_000.0  # seconds that pass at once while nothing is said: past any deadline


class Said:
    """What becomes of one frame: these bytes, and then the end of the stream or a silence."""

    def __init__(
        self, *frames: Frame | bytes, ends: bool = False, silent: bool = False, reset: bool = False
    ) -> None:
        self.data = b"".join(f if isinstance(f, bytes) else encode(f) for f in frames)
        self.ends = ends or reset
        self.silent = silent
        self.reset = reset  # it ends with the frame unread, which the kernel calls a reset


def ack(up_to: int, *refused: Refusal, series: tuple[tuple[int, int], ...] = ()) -> Acknowledged:
    return Acknowledged(up_to, series, refused)


def ended(code: int, text: str) -> StreamEnded:
    return StreamEnded(code, text)


class AnsweringPort:
    def __init__(self, path: Path, *answers: Said) -> None:
        self.path = path
        self.answers = deque(answers)
        self.now = 0.0
        self.frames: list[tuple[int, bytes]] = []  # (which connection, from 1; the bytes)
        self.connections = 0
        self.timeouts: list[float] = []
        self._current: socket.socket | None = None
        self._received = b""
        self._opened = False
        self._listener = socket.socket(socket.AF_UNIX)
        self._listener.settimeout(0)
        self._listener.bind(str(path))
        self._listener.listen()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.hang_up()
        self._listener.close()

    def connect(self, path: Path, timeout: float) -> PortConnection:
        """`connect` of port_connection.py, with this one's clock."""
        self.timeouts.append(timeout)
        return connect(path, timeout, clock=self.clock)

    @property
    def dial(self) -> Callable[[], PortConnection]:
        return lambda: self.connect(self.path, 10.0)

    def clock(self) -> float:
        self._act()
        return self.now

    def hang_up(self, *words: StreamEnded) -> None:
        """The connection there is ends, with a last word or none."""
        if self._current is not None:
            if words:
                self._current.sendall(b"".join(map(encode, words)))
            self._current.close()
            self._current = None

    def sees_the_end(self) -> bool:
        """Whether the client closed the connection there is, with everything read or not: the
        kernel calls the latter a reset."""
        assert self._current is not None
        try:
            return self._current.recv(1) == b""
        except ConnectionResetError:
            return True

    def _act(self) -> None:
        try:
            accepted, _ = self._listener.accept()
        except BlockingIOError:
            pass
        else:
            self.hang_up()
            accepted.settimeout(0)
            self._current, self._received, self._opened = accepted, b"", False
            self.connections += 1
        while self._current is not None and self._step(self._current):
            pass

    def _step(self, its: socket.socket) -> bool:
        """Read and answer; False when there is nothing more to do."""
        try:
            if not self._opened:
                assert its.recv(8) == OPENING
                self._opened = True
            if self.answers and self.answers[0].reset:
                its.recv(1, socket.MSG_PEEK)
                self._say(its, self.answers.popleft())
                return False
            got = its.recv(1 << 16)
        except BlockingIOError:
            return False
        if not got:
            return False
        self._received += got
        while len(self._received) >= 8:
            length = int.from_bytes(self._received[:4], "little")
            whole = 8 + length + -length % 8
            if len(self._received) < whole:
                break
            self.frames.append((self.connections, self._received[:whole]))
            self._received = self._received[whole:]
            assert self.answers, "a frame nobody expects"
            self._say(its, self.answers.popleft())
        return True

    def _say(self, its: socket.socket, answer: Said) -> None:
        its.sendall(answer.data)
        if answer.ends:
            self.hang_up()
        if answer.silent:
            self.now += SILENCE
