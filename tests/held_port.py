"""A port between `deliver` and a real `ingest` that passes on nothing until a test says so.

`deliver` is a process as it is in production, only its `--socket` is this one's path. The
moments between a report and its acknowledgement are then the test's:

    with HeldPort(directory / "held", ingest_path) as held:
        held.reported()     # a whole frame of `deliver`'s is here, and `ingest` has not seen it
        held.settle()       # `ingest` has settled it, and `deliver` has not heard so
        held.answer()       # `deliver` has the acknowledgement

A kill between two of them is a kill at that point, on any machine. It has no thread and no
pause: each call waits for one thing, and never longer than `WAIT`.
"""

import socket
import time
from pathlib import Path
from typing import Self

from gregoreo.facts.domain.port import Acknowledged, ReportedDelivered, ReportedDeliveryFailed
from gregoreo.facts.infrastructure.port_codec import OPENING, decode, decode_reported, head
from tests.deliver_fakes import Report

WAIT = 20.0  # seconds: only ever reached when a test is already failing


class HeldPort:
    def __init__(self, path: Path, ingest: Path) -> None:
        self.path = path
        self._ingest = ingest
        self.frames: list[Report] = []  # every one `deliver` sent, repeats included
        self._held = b""
        self._answer = b""
        self._deliver: socket.socket | None = None
        self._upstream: socket.socket | None = None
        self.listen()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.cut()

    def listen(self) -> None:
        """Somebody listens at `path`, as after a start of `ingest`."""
        self.path.unlink(missing_ok=True)  # its own, from before a `cut`
        self._listener = socket.socket(socket.AF_UNIX)
        self._listener.settimeout(WAIT)
        self._listener.bind(str(self.path))
        self._listener.listen()

    def cut(self) -> None:
        """The streams end and nobody listens any more, as when `ingest` is killed."""
        self._listener.close()
        self._hang_up()

    def reported(self) -> Report:
        """The next frame `deliver` sends, whole, on the stream there is or on a new one."""
        deadline = time.monotonic() + WAIT
        while time.monotonic() < deadline:
            if self._deliver is None:
                self._deliver, _ = self._listener.accept()
                self._deliver.settimeout(WAIT)
                assert _read(self._deliver, len(OPENING)) == OPENING
            first = _read(self._deliver, 8)
            if first is not None:
                its = head(first)
                rest = _read(self._deliver, its.length + its.padding)
                assert rest is not None, "a frame cut short"
                frame = decode_reported(its, rest)
                assert isinstance(frame, ReportedDelivered | ReportedDeliveryFailed)
                self._held = first + rest
                self.frames.append(frame)
                return frame
            self._hang_up()  # `deliver` ended that stream, or was killed
        raise AssertionError("deliver reported nothing")

    def settle(self) -> Acknowledged:
        """Have `ingest` settle the frame held, whether or not who sent it is still there.
        Its answer is kept for `answer`."""
        if self._upstream is None:
            self._upstream = socket.socket(socket.AF_UNIX)
            self._upstream.settimeout(WAIT)
            self._upstream.connect(str(self._ingest))
            self._upstream.sendall(OPENING)
        assert self._held, "no frame is held"
        self._upstream.sendall(self._held)
        self._held = self._answer = b""
        while True:
            first = _read(self._upstream, 8)
            assert first is not None, "ingest ended the stream"
            its = head(first, from_ingest=True)
            rest = _read(self._upstream, its.length + its.padding)
            assert rest is not None, "ingest ended the stream"
            self._answer += first + rest
            told = decode(its, rest)
            if isinstance(told, Acknowledged):
                return told

    def answer(self) -> None:
        """Give `deliver` what `ingest` said."""
        assert self._deliver is not None
        assert self._answer, "ingest has said nothing"
        self._deliver.sendall(self._answer)
        self._answer = b""

    def pass_on(self) -> Report:
        """The next frame, there and back."""
        frame = self.reported()
        self.settle()
        self.answer()
        return frame

    def _hang_up(self) -> None:
        for end in (self._deliver, self._upstream):
            if end is not None:
                end.close()
        self._deliver = self._upstream = None


def _read(its: socket.socket, size: int) -> bytes | None:
    """The next `size` bytes, or None if the stream ends first."""
    taken = b""
    while len(taken) < size:
        try:
            got = its.recv(size - len(taken))
        except ConnectionError:
            return None
        if not got:
            return None
        taken += got
    return taken
