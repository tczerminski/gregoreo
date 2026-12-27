"""The connection of a client of the port, the gateway or `deliver`, against a test's peer.

The peer is the other end of a real Unix socket, and the test writes its bytes. What it says
is there before the client asks, so nothing waits; only a frame larger than a socket's buffer
needs a peer that acts at the same time, on a thread of tests/background.py.

Time is the test's: `connect(path, timeout, clock=...)` takes the clock its deadlines are
read from, `time.monotonic` by default. The one hook these tests need: without it a passed
deadline could only be waited for.
"""

import fcntl
import resource
import socket
from collections.abc import Callable, Iterator
from pathlib import Path, PosixPath
from typing import override

import pytest

from gregoreo.facts.domain import bundle
from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    EndCode,
    Frame,
    ProblemClosed,
    ProblemOpen,
    StreamEnded,
)
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.port_codec import encode
from gregoreo.facts.infrastructure.port_connection import PortConnection, connect
from tests.background import in_background
from tests.port_client import NO_REPORTS, by_id, labelled, socket_directory
from tests.port_serving import LIMIT

WAIT = 30.0  # for a peer on another thread; reached only by a test that fails
TIMEOUT = 0.02  # by the test's clock; a wrong wait for it costs no more than this
OPENING = bytes.fromhex("47 52 45 47 01 00 00 00")
ACK = Acknowledged(1, ((7, 0),), ())


class Port:
    """A socket that listens where `ingest` would, and the connections made to it."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.now = 0.0
        self.listener = socket.socket(socket.AF_UNIX)
        self.listener.settimeout(WAIT)
        self.listener.bind(str(path))
        self.listener.listen()
        self._ends: list[PortConnection | socket.socket] = [self.listener]

    def connected(
        self, timeout: float = WAIT, clock: Callable[[], float] | None = None
    ) -> tuple[PortConnection, socket.socket]:
        """The client's side and `ingest`'s, the opening read."""
        ours = connect(self.path, timeout, clock=clock or (lambda: self.now))
        its, _ = self.listener.accept()
        self._ends += [ours, its]
        # Sent before `connect` returned, so it is here or never.
        its.settimeout(0)
        assert its.recv(100) == OPENING
        its.settimeout(WAIT)
        return ours, its

    def close(self) -> None:
        for end in self._ends:
            end.close()


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def port(path: Path) -> Iterator[Port]:
    port = Port(path)
    yield port
    port.close()


def _says(its: socket.socket, *frames: Frame | bytes) -> None:
    its.sendall(b"".join(f if isinstance(f, bytes) else encode(f) for f in frames))


def _read(its: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        got = its.recv(size - len(data))
        assert got, f"the stream ended after {len(data)} bytes of {size}"
        data += got
    return data


# --- frames there and back ---------------------------------------------------------------


def test_a_frame_goes_out_whole_and_the_answers_come_in_turn(port: Port) -> None:
    ours, its = port.connected()
    _says(its, Owed.Summary(0, 0), ACK)
    frame = labelled(1, "a")
    assert ours.send(frame) is True
    assert _read(its, len(encode(frame))) == encode(frame)
    assert [ours.receive(), ours.receive()] == [Owed.Summary(0, 0), ACK]


def test_the_clock_is_the_machine_s_unless_told_otherwise(port: Port) -> None:
    ours = connect(port.path, WAIT)
    try:
        its, _ = port.listener.accept()
        with its:
            _says(its, ACK)
            assert ours.send(NO_REPORTS) is True
            assert ours.receive() == ACK
    finally:
        ours.close()


def test_frames_larger_than_a_socket_holds_go_both_ways(port: Port) -> None:
    ours, its = port.connected()
    # 16 + 12 * 21,844: a BODY of the limit, which no socket's buffer takes at once.
    frame = by_id(1, *range(1, 21_845))
    sent = encode(frame)
    assert len(sent) == 8 + LIMIT
    reading = in_background(_read, its, len(sent))
    assert ours.send(frame) is True
    assert reading.result(WAIT) == sent
    # And an acknowledgement of nearly as much, which comes in pieces.
    answer = Acknowledged(1, ((7, 0),) * 32_766, ())
    writing = in_background(_says, its, answer)
    assert ours.receive() == answer
    writing.result(WAIT)


def test_every_kind_ingest_sends_is_given(port: Port) -> None:
    ours, its = port.connected()
    problem = Problem(3, "delivery_failed", "deliver", 3, 1_000, ErrorValue("E", "down"), None)
    ended = StreamEnded(1, "bye")
    frames: list[Frame] = [
        ProblemOpen(problem, 1),
        ProblemClosed(2),
        Owed.Summary(1, 3),
        ACK,
        bundle.Accepted(1, (900,)),
        bundle.Refused(2, (bundle.BundleRefusal(1, 15, 1_200, "old"),)),
        ended,
    ]
    _says(its, *frames)
    assert [ours.receive() for _ in frames] == frames


def test_an_answer_in_parts_is_read_to_its_end_and_no_further(port: Port) -> None:
    # The peer writes when the clock is read, which is before each wait: no thread needed.
    parts: list[bytes] = []

    def clock() -> float:
        if parts:
            its.sendall(parts.pop(0))
        return 0.0

    ours, its = port.connected(WAIT, clock)
    ours.send(NO_REPORTS)
    data = encode(ACK)
    parts += [data[:3], data[3:12], data[12:] + encode(Owed.Summary(0, 0))]
    assert [ours.receive(), ours.receive()] == [ACK, Owed.Summary(0, 0)]


@pytest.mark.parametrize("kind", [1, 2, 4, 5, 127, 135, 255])
def test_a_kind_ingest_has_no_name_for_is_skipped_with_its_body(port: Port, kind: int) -> None:
    ours, its = port.connected()
    # LENGTH 5, so 3 bytes of padding, and a BODY that is no frame of any kind. A client's
    # own kinds are no answer either. However many come, the answer is after them.
    _says(its, *[bytes([5, 0, 0, 0, kind, 0, 0, 0]) + b"\xff" * 5 + bytes(3)] * 100, ACK)
    ours.send(NO_REPORTS)
    assert ours.receive() == ACK


@pytest.mark.parametrize(
    ("data", "code"),
    [
        # Its head alone: a BODY over the limit is never waited for.
        ((LIMIT + 1).to_bytes(4, "little") + b"\x80\0\0\0", EndCode.TOO_LONG),
        (bytes([0, 0, 0, 0, 128, 0, 1, 0]), EndCode.BAD_BODY),
        (bytes([8, 0, 0, 0, 128, 0, 0, 0]) + bytes(8), EndCode.BAD_BODY),
        (bytes([4, 0, 0, 0, 129, 0, 0, 0, 1, 0, 0, 0]) + b"\0\0\0\1", EndCode.BAD_BODY),
    ],
    ids=["too long", "zeros", "a body cut short", "padding"],
)
def test_bytes_off_the_page_are_a_bad_frame(port: Port, data: bytes, code: EndCode) -> None:
    ours, its = port.connected()
    _says(its, data)
    ours.send(NO_REPORTS)
    with pytest.raises(BadFrame) as raised:
        ours.receive()
    assert raised.value.code == code


# --- the end of a stream -----------------------------------------------------------------


@pytest.mark.parametrize("size", [0, 3, 8, 12])
def test_the_end_is_none_also_inside_a_frame(port: Port, size: int) -> None:
    ours, its = port.connected()
    _says(its, Owed.Summary(0, 0), encode(ACK)[:size])
    its.close()
    assert ours.receive() == Owed.Summary(0, 0)
    assert ours.receive() is None


def test_after_a_send_that_failed_the_last_word_is_still_read(port: Port) -> None:
    ours, its = port.connected()
    _says(its, Owed.Summary(0, 0), StreamEnded(4, "a bug"))
    its.close()
    assert ours.send(NO_REPORTS) is False
    assert [ours.receive(), ours.receive(), ours.receive()] == [
        Owed.Summary(0, 0),
        StreamEnded(4, "a bug"),
        None,
    ]


def test_a_reset_is_an_end(port: Port) -> None:
    # Closed with a frame of the gateway's unread: the kernel says so with a reset, after
    # what the peer had sent.
    ours, its = port.connected()
    assert ours.send(NO_REPORTS) is True
    _says(its, StreamEnded(4, "a bug"))
    its.close()
    assert ours.receive() == StreamEnded(4, "a bug")
    assert ours.receive() is None


def test_a_send_that_meets_a_reset_is_a_failed_send() -> None:
    # The kernel says so only to a send that waits at the moment of the close, which no
    # test can time. A socket that says it stands in.
    class Reset(socket.socket):
        @override
        def send(self, *_: object) -> int:
            raise ConnectionResetError

    ours = PortConnection(Reset(socket.AF_UNIX), WAIT, lambda: 0.0)
    try:
        assert ours.send(NO_REPORTS) is False
    finally:
        ours.close()


def test_a_send_cut_in_the_middle_is_a_failed_send(port: Port) -> None:
    ours, its = port.connected()
    # It holds more than fits the buffer, so the send is still going on at the close.
    sending = in_background(ours.send, by_id(1, *range(1, 21_845)))
    _read(its, 8)
    _says(its, StreamEnded(3, "too long"))
    its.close()
    assert sending.result(WAIT) is False
    assert ours.receive() == StreamEnded(3, "too long")


def test_over_says_whether_anything_came_unasked(port: Port) -> None:
    ours, its = port.connected()
    assert ours.over() is False
    _says(its, ACK)
    ours.send(NO_REPORTS)
    assert ours.receive() == ACK
    assert ours.over() is False
    its.close()
    assert ours.over() is True


def test_a_last_word_between_requests_is_over_too(port: Port) -> None:
    ours, its = port.connected()
    _says(its, StreamEnded(1, "another leader"))
    assert ours.over() is True


def test_over_does_not_wait(port: Port) -> None:
    """A thread that waits gives the processor up, and Linux counts that (`ru_nvcsw`): once
    a call or more, however short the wait. A time would depend on the machine.

    Load does not hide or fake it. A thread the kernel puts aside for another process is
    counted apart (`ru_nivcsw`), and the count is this thread's alone, so other workers
    are not in it. What can add to it is a block inside this process: another
    thread that holds the interpreter's lock, or a page that has to be read. So one round
    of ten without a wait is enough, where an `over` that waits has none.
    """
    ours, _ = port.connected()

    def waits() -> int:
        before = resource.getrusage(resource.RUSAGE_THREAD).ru_nvcsw
        for _ in range(10):
            assert ours.over() is False
        return resource.getrusage(resource.RUSAGE_THREAD).ru_nvcsw - before

    assert min(waits() for _ in range(10)) == 0


def test_over_works_for_a_descriptor_past_1023(port: Port) -> None:
    # A gateway with many senders has such ones, and `select` cannot take them.
    limits = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (2_048, limits[1]))
    try:
        with socket.socket(socket.AF_UNIX) as low:
            low.connect(str(port.path))
            high = socket.socket(fileno=fcntl.fcntl(low, fcntl.F_DUPFD_CLOEXEC, 1_024))
        ours = PortConnection(high, WAIT, lambda: 0.0)
        try:
            its, _ = port.listener.accept()
            with its:
                assert ours.over() is False
            assert ours.over() is True
        finally:
            ours.close()
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, limits)


def test_close_ends_the_stream_for_the_peer(port: Port) -> None:
    ours, its = port.connected()
    ours.close()
    assert its.recv(1) == b""


# --- one deadline a frame ----------------------------------------------------------------


def test_the_deadline_of_a_frame_is_not_moved_by_what_comes(port: Port) -> None:
    # What is there after the deadline is refused all the same, so a wrong deadline shows
    # as an answer and not as a wait.
    ours, its = port.connected(TIMEOUT)
    _says(its, Owed.Summary(0, 0), Owed.Summary(1, 1), ACK)
    port.now = 100.0
    ours.send(NO_REPORTS)
    port.now += TIMEOUT / 2
    assert [ours.receive(), ours.receive()] == [Owed.Summary(0, 0), Owed.Summary(1, 1)]
    port.now += TIMEOUT / 2
    with pytest.raises(TimeoutError):
        ours.receive()


def test_each_frame_has_a_deadline_of_its_own(port: Port) -> None:
    ours, its = port.connected(TIMEOUT)
    for number in range(3):
        port.now += TIMEOUT  # an idle connection has none
        _says(its, Acknowledged(number, (), ()))
        ours.send(NO_REPORTS)
        port.now += TIMEOUT / 2
        assert ours.receive() == Acknowledged(number, (), ())


def test_a_silent_ingest_is_not_waited_for_past_the_deadline(port: Port) -> None:
    ours, _ = port.connected(TIMEOUT)
    ours.send(NO_REPORTS)
    port.now = TIMEOUT
    with pytest.raises(TimeoutError):
        ours.receive()


def test_what_comes_before_any_frame_has_the_connection_s_deadline(port: Port) -> None:
    ours, its = port.connected(TIMEOUT)
    _says(its, ACK)
    port.now = TIMEOUT
    with pytest.raises(TimeoutError):
        ours.receive()


def test_a_wait_lasts_no_longer_than_what_is_left(port: Port) -> None:
    # On a thread, as one that waits the whole timeout would take 30 s.
    ours, _ = port.connected(WAIT)
    ours.send(NO_REPORTS)
    port.now = WAIT - TIMEOUT
    assert isinstance(in_background(ours.receive).exception(WAIT / 3), TimeoutError)


def test_a_frame_that_drips_does_not_move_its_deadline(port: Port) -> None:
    # The clock runs on with each reading. The deadline is set at the start of the send, so
    # it passes after 3 bytes of a head. A receive that asks once for each part of a
    # frame would wait for the other 5.
    ours, its = port.connected(WAIT, _running(0.35 * WAIT))
    _says(its, encode(ACK)[:3])
    ours.send(NO_REPORTS)
    assert isinstance(in_background(ours.receive).exception(WAIT / 6), TimeoutError)


def _running(step: float) -> Callable[[], float]:
    """A clock that is `step` later each time it is read."""
    now = [0.0]

    def clock() -> float:
        now[0] += step
        return now[0]

    return clock


def test_a_peer_that_takes_no_more_bytes_is_not_waited_for_past_the_deadline(port: Port) -> None:
    # The clock runs ahead of the machine's, so the send ends at once if it asks this one
    # after each part it sent. One with a new timeout for each part, or the machine's
    # time, is still waiting when the test gives up.
    ours, _ = port.connected(WAIT, _running(WAIT / 2))
    sending = in_background(ours.send, by_id(1, *range(1, 21_845)))
    assert isinstance(sending.exception(WAIT / 3), TimeoutError)


# --- connecting --------------------------------------------------------------------------


def test_where_nobody_listens_a_connect_is_refused(path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        connect(path, WAIT)
    with socket.socket(socket.AF_UNIX) as gone:
        gone.bind(str(path))
    # The file stays when `ingest` stops.
    with pytest.raises(ConnectionRefusedError):
        connect(path, WAIT)


def test_an_interrupted_connect_leaves_no_socket(path: Path) -> None:
    # One left open is a ResourceWarning, which fails the run.
    class Interrupts(PosixPath):
        @override
        def __str__(self) -> str:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        connect(Interrupts(path), WAIT)


def test_a_connect_to_a_full_backlog_fails_at_once(path: Path) -> None:
    # `ingest` that hangs accepts nobody. Linux answers EAGAIN to a socket with a timeout,
    # and does not wait for room: a wait would end in a TimeoutError.
    with socket.socket(socket.AF_UNIX) as listener, socket.socket(socket.AF_UNIX) as waiting:
        listener.bind(str(path))
        listener.listen(0)
        waiting.connect(str(path))
        # On a thread, as one that waits for ever would hang the run.
        connecting = in_background(connect, path, WAIT)
        assert isinstance(connecting.exception(WAIT / 3), BlockingIOError)
