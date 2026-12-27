"""A client's connection to `ingest`: a Unix domain socket that carries whole frames.

gregoreo/facts/docs/port.md, "Connection" and "Frames", is what it follows; the bytes of a
frame are port_codec.py's.

It is here because two processes are clients, the gateway and `deliver`, and a process
imports nothing of another. Options were a copy in each (two readings of one page), a client
here that also counts reports and checks acknowledgements (the gateway's exchange is about ids
and `deliver`'s about names, so it would serve each with the other's half) or the socket
alone (this). Cost: the few lines of an exchange are alike in two places.
"""

import select
import socket
import time
from collections.abc import Callable
from pathlib import Path

from gregoreo.facts.domain.port import (
    FromIngest,
    LabelledSamples,
    ReportedDelivered,
    ReportedDeliveryFailed,
    Samples,
)
from gregoreo.facts.infrastructure.port_codec import OPENING, decode_told, encode, head

_HEAD_SIZE = 8


class PortConnection:
    """A connected socket, which it owns; `connect` makes both.

    Each frame has one deadline, from the start of its send to its acknowledgement.
    Options were a timeout for each call on the socket (an `ingest` that sends a byte now
    and then is waited for without end), a deadline for a request (one with more frames
    than fit into it would fail each time it is sent, for ever) or one for each frame
    (this). Cost: a request of n frames can take n times as long.
    """

    def __init__(
        self, connected: socket.socket, timeout: float, clock: Callable[[], float]
    ) -> None:
        self._socket = connected
        self._timeout = timeout
        self._clock = clock
        self._deadline = clock() + timeout

    def send(
        self, frame: Samples | LabelledSamples | ReportedDelivered | ReportedDeliveryFailed
    ) -> bool:
        """Send the whole frame, and start its deadline; False if `ingest` is gone.

        A send at a time and not `sendall`, which reads the machine's clock and not this one.
        The page has a client read while it sends, as `ingest` stops reading from one whose
        answer does not fit the socket. With one frame in flight there is no such answer:
        the last one was read whole before this frame.
        """
        self._deadline = self._clock() + self._timeout
        rest = memoryview(encode(frame))
        try:
            while rest:
                self._wait_no_longer_than_the_deadline()
                rest = rest[self._socket.send(rest) :]
        except ConnectionError:
            return False
        return True

    def receive(self) -> FromIngest | None:
        """The next frame `ingest` sent; None at the end of the stream, inside a frame
        too, and after a reset, which means the same."""

        def take(size: int) -> bytes | None:
            """The next `size` bytes; None if the stream ends before them."""
            taken = bytearray()
            while len(taken) < size:
                self._wait_no_longer_than_the_deadline()
                try:
                    part = self._socket.recv(size - len(taken))
                except ConnectionError:
                    return None
                if not part:
                    return None
                taken += part
            return bytes(taken)

        while True:
            first = take(_HEAD_SIZE)
            if first is None:
                return None
            its = head(first, from_ingest=True)
            rest = take(its.length + its.padding)
            if rest is None:
                return None
            told = decode_told(its, rest)
            if told is not None:  # None: a kind to skip
                return told

    def over(self) -> bool:
        """Whether there is anything to read, the end of the stream included. Nothing is
        read, and it does not wait."""
        poll = select.poll()
        poll.register(self._socket, select.POLLIN)
        return bool(poll.poll(0))

    def close(self) -> None:
        self._socket.close()

    def _wait_no_longer_than_the_deadline(self) -> None:
        """Give the next call on the socket the time that is left; TimeoutError if none is."""
        left = self._deadline - self._clock()
        if left <= 0:
            raise TimeoutError(f"ingest did not answer within {self._timeout} s")
        self._socket.settimeout(left)


def connect(
    path: Path, timeout: float, *, clock: Callable[[], float] = time.monotonic
) -> PortConnection:
    """A connection to the `ingest` that listens at `path`, the stream opened; OSError when
    there is none. `timeout` is each frame's.

    On Linux a connect to a Unix socket does not wait: it succeeds, although nobody may
    have accepted it yet, or fails at once, also when too many already wait to be accepted
    (EAGAIN). The opening is 8 bytes into an empty buffer. The socket's timeout is
    set all the same, as without one a full backlog would be waited for without end.

    `clock` is what the deadlines are read from, so that a test can let one pass.
    """
    connected = socket.socket(socket.AF_UNIX)
    try:
        connected.settimeout(timeout)
        connected.connect(str(path))
        connected.sendall(OPENING)
    except BaseException:
        connected.close()
        raise
    return PortConnection(connected, timeout, clock)
