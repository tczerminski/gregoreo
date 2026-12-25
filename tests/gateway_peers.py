"""The `ingest` a test gives the gateway's `IngestStream`: one that says what the test
wrote, or a real one on the test's own thread.

`IngestStream.settle` waits for an answer. So whatever answers has to act inside the
gateway's own `send` and `receive`: each class here is behind a `Connection` of the
gateway's port (gregoreo/gateway/application/ports.py), and no test needs a thread, a
pause or a real timeout.

Last, what the tests of the stream write their requests and answers with.
"""

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    Block,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    Refusal,
    Samples,
    StreamEnded,
)
from gregoreo.facts.domain.problems import Problem, ProblemKind
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import decode, encode, head
from gregoreo.gateway.application.ingest_stream import (
    Accepted,
    IngestStream,
    SomeRefused,
    Unsettled,
)
from gregoreo.gateway.application.ports import FromIngest
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.port_client import PortClient
from tests.port_serving import Loop, port_store

type Heard = FromIngest | BaseException | None


@dataclass(frozen=True)
class Answer:
    """What becomes of one frame: whether the send succeeds (or what it raises), then what
    each `receive` gives, or raises."""

    heard: tuple[Heard, ...]
    sent: bool | BaseException = True


def says(*heard: Heard, sent: bool | BaseException = True) -> Answer:
    return Answer(heard, sent)


def ack(up_to: int, *series: tuple[int, int], refused: tuple[Refusal, ...] = ()) -> Acknowledged:
    """An acknowledgement as a connection reads it: a code is a `RefusalCode` if it has
    a name."""
    data = encode(Acknowledged(up_to, series, refused))
    read = decode(head(data[:8], from_ingest=True), data[8:])
    assert isinstance(read, Acknowledged)
    return read


class Scripted:
    """A connection whose `ingest` gives the answers in turn, one a frame.

    It holds the gateway to one frame in flight, to a closed connection being left alone,
    and to never waiting for what cannot come: each fails the test at the call."""

    def __init__(self, *answers: Answer) -> None:
        self._answers = deque(answers)
        self._unheard: deque[Heard] = deque()
        self._ended = False
        self.sent: list[Samples | LabelledSamples] = []
        self.gone = False  # what `over` says: the test ends the stream between requests
        self.closed = False

    def send(self, frame: Samples | LabelledSamples) -> bool:
        assert not self.closed, "a frame sent on a closed connection"
        assert not self._unheard, "a frame sent before the last one was acknowledged"
        assert self._answers, f"a frame nobody expects: {frame}"
        self.sent.append(frame)
        answer = self._answers.popleft()
        self._unheard.extend(answer.heard)
        if isinstance(answer.sent, BaseException):
            raise answer.sent
        return answer.sent

    def receive(self) -> FromIngest | None:
        assert not self.closed, "a closed connection is read"
        if self._ended and not self._unheard:
            return None  # the end stays the end, however often it is asked for
        assert self._unheard, "it waits, and nothing more comes"
        heard = self._unheard.popleft()
        if isinstance(heard, BaseException):
            raise heard
        self._ended = heard is None or isinstance(heard, StreamEnded)
        return heard

    def over(self) -> bool:
        assert not self.closed, "a closed connection is asked whether it is over"
        return self.gone

    def close(self) -> None:
        self.closed = True


class Connects:
    """The gateway's `Connect`: the connections given, in turn, or the errors."""

    def __init__(self, *ends: Scripted | OSError) -> None:
        self._ends = deque(ends)
        self.made = 0

    def __call__(self) -> Scripted:
        assert self._ends, "one connect too many"
        self.made += 1
        end = self._ends.popleft()
        if isinstance(end, OSError):
            raise end
        return end


class Clock:
    """The gateway's clock, which stands where the test puts it."""

    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class Served:
    """A real store behind a real `PortServer` at `path`, which a test stops and starts.

    It takes its rounds whenever the gateway waits for it: `meanwhile` is what happens
    then, by default all that `ingest` can do. A test puts in a hang or a crash."""

    class Reached:
        """A `Connection` over the tests' own client of the port."""

        def __init__(self, served: Served) -> None:
            self._client = PortClient.connected(served.path, lambda: served.meanwhile())
            self._frames = served.frames

        def send(self, frame: Samples | LabelledSamples) -> bool:
            self._frames.append(frame)
            return self._client.send_bytes(encode(frame))

        def receive(self) -> FromIngest | None:
            frame = self._client.read()
            told = Acknowledged | StreamEnded | ProblemOpen | ProblemClosed | Owed.Summary
            assert frame is None or isinstance(frame, told), "a client's frame"
            return frame

        def over(self) -> bool:
            return self._client.over()

        def close(self) -> None:
            self._client.close()

    def __init__(self, path: Path, **settings: Any) -> None:
        self.path = path
        self.medium = MemoryMedium()
        self.connects = 0
        self.frames: list[Samples | LabelledSamples] = []  # every one the gateway sent
        self.gateway = IngestStream(self.connect)
        self.start(**settings)

    def connect(self) -> Served.Reached:
        """The `Connect` of `gateway`, and of any other a test makes."""
        self.connects += 1
        return self.Reached(self)

    def start(self, **settings: Any) -> None:
        self.store: TimeSeriesStore = port_store(self.medium, **settings)
        self.loop = Loop(self.store, self.path)
        self.meanwhile: Callable[[], object] = self.loop.settle
        self.stopped = False

    def stop(self) -> None:
        """`ingest` is gone: its connections end, and nobody listens at the path."""
        self.meanwhile = lambda: None
        self.loop.__exit__()
        self.store.close()
        self.medium = self.medium.crash()
        self.stopped = True

    def dies_before_it_acknowledges(self) -> None:
        """Whatever it is sent next, it writes, and stops with the answer unsent."""

        its = self.loop.listener.accepted[-1]

        def written_and_gone() -> None:
            while not its.unsent:
                assert self.loop.round(), "nothing was sent to it"
            self.stop()

        its.takes = lambda _offered: 0
        self.meanwhile = written_and_gone

    def lives_on(self) -> None:
        """Take back what was to happen `meanwhile`, if it has not."""
        self.loop.listener.accepted[-1].takes = None
        self.meanwhile = self.loop.settle

    def __enter__(self) -> Served:
        return self

    def __exit__(self, *_: object) -> None:
        self.gateway.close()
        self.loop.__exit__()
        self.store.close()


# --- a request and what became of it, as the tests of the stream write them ---------------

type Pairs = tuple[tuple[str, str], ...]

A: Pairs = (("__name__", "cpu"), ("host", "a"))
A2: Pairs = (("host", "a"), ("__name__", "cpu"))  # the same series, spelled another way
B: Pairs = (("__name__", "cpu"), ("host", "b"))
C: Pairs = (("__name__", "cpu"), ("host", "c"))
FRAMEFUL = 21_844  # samples of one time that fill a frame of ids


def labelled(time: int, *series: Pairs) -> LabelledSamples:
    return LabelledSamples(tuple(LabelledSeries(one, ((time, 1.0),)) for one in series))


def by_id(time: int, *series: int, replica: int = 0) -> Samples:
    return Samples((Block(time, replica, (1.0,) * len(series), series),))


def plain(frame: Samples | LabelledSamples) -> Samples | LabelledSamples:
    """`frame` with tuples for its columns, whatever sequences they were made as."""
    if isinstance(frame, LabelledSamples):
        return frame
    return Samples(
        tuple(Block(b.time, b.replica, tuple(b.values), tuple(b.series)) for b in frame.blocks)
    )


def sent(connection: Scripted) -> list[Samples | LabelledSamples]:
    return [plain(frame) for frame in connection.sent]


def at(time: int, *series: Pairs) -> list[tuple[Pairs, int, float]]:
    """One sample of each series, as a request has them."""
    return [(one, time, 1.0) for one in series]


def learnt(*ends: Scripted | OSError) -> tuple[IngestStream, Connects]:
    """A stream that has settled its first request, of A and B."""
    connects = Connects(*ends)
    stream = IngestStream(connects)
    assert stream.settle(at(1, A, B)) == Accepted()
    return stream, connects


def reason(outcome: object) -> str:
    """Why a request is unsettled; it must be, and must say why."""
    assert isinstance(outcome, Unsettled)
    assert outcome.reason
    return outcome.reason


def refusals(outcome: object) -> list[tuple[int, str]]:
    assert isinstance(outcome, SomeRefused)
    return list(outcome.reasons)


def delivery(
    fact: int, message: str = "down", kind: ProblemKind = "delivery_failed", alerts: int = 0
) -> ProblemOpen:
    problem = Problem(fact, kind, "notifier", fact, 1_000, ErrorValue("E", message), None)
    return ProblemOpen(problem, alerts)
