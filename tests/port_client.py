"""A client of the port, written from its page (gregoreo/facts/docs/port.md).

It knows the page and the codec, and nothing of `ingest`: the tests of the server,
of the real process and of what will report through the port all use this one, so
a server that agrees only with itself does not pass.

- `PortClient` is one stream: it opens it, sends frames, counts the facts, checks
  each acknowledgement as the page asks a client to, and keeps the state it is told.
- `Reporter` is what a client of samples does on top: labels until it is told the
  id, ids from then on, and labels again for a series that was dropped.

The last part is what the tests of the port share: frames of a few hosts, and a
directory for a socket.

It imports nothing from pytest, and has no thread. A test that serves the port on
its own thread gives `drive`, which has `ingest` do what it can; without it
the client waits for a real process, never longer than `timeout`.
"""

import contextlib
import os
import select
import shutil
import socket
import tempfile
from collections.abc import Buffer, Callable, Iterable, Iterator, Mapping
from pathlib import Path
from typing import Self

from gregoreo.facts.domain import bundle, port
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    Block,
    Frame,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    Refusal,
    RefusalCode,
    Samples,
    StreamEnded,
)
from gregoreo.facts.infrastructure.port_codec import OPENING, decode, encode, head

# The kinds of `ingest`'s frames the page describes; a client skips any other.
_KNOWN = range(128, 135)

type Reported = Samples | LabelledSamples | port.ReportedDelivered | port.ReportedDeliveryFailed
type Answer = bundle.Accepted | bundle.Refused
"""What a BUNDLE gets, where any other frame gets ACKNOWLEDGED."""


class StreamOver(Exception):
    """The stream ended before a frame was acknowledged. `ended` is `ingest`'s last
    word, None if it gave none: it crashed or stopped, and the page has a client
    report again, on a new stream, what was not acknowledged."""

    def __init__(self, ended: StreamEnded | None) -> None:
        super().__init__("no word" if ended is None else f"code {ended.code}: {ended.text}")
        self.ended = ended


class PortClient:
    """One stream over a connected socket, which it owns; `connected` makes both."""

    def __init__(
        self,
        connection: socket.socket,
        drive: Callable[[], object] | None = None,
        *,
        timeout: float = 30.0,
        opening: bytes = OPENING,
    ) -> None:
        self._socket = connection
        self._drive = drive
        self._timeout = timeout
        self._received = bytearray()
        self._over = False  # nothing more comes
        self._reported = 0  # the number of the last report sent
        # Each frame's reports, last number and series; None for a BUNDLE, which has none.
        self._waiting: list[tuple[int, int, int | None]] = []
        self.problems: dict[int, ProblemOpen] = {}
        self.owed: Owed.Summary | None = None
        self.settled = 0
        connection.settimeout(0)
        self.send_bytes(opening)

    @classmethod
    def connected(
        cls,
        path: str | os.PathLike[str],
        drive: Callable[[], object] | None = None,
        *,
        timeout: float = 30.0,
    ) -> Self:
        """A stream to the `ingest` that listens at `path`."""
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            if drive is not None:
                # Nobody would make room in a full backlog meanwhile: fail, do not hang.
                connection.settimeout(0)
            connection.connect(os.fspath(path))
            return cls(connection, drive, timeout=timeout)
        except BaseException:
            connection.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._socket.close()

    def finish(self) -> None:
        """Close the sending side: `ingest` settles what it has whole, then ends."""
        self._socket.shutdown(socket.SHUT_WR)

    # Sending ----------------------------------------------------------------------

    def send(self, frame: Reported | bundle.Bundle) -> None:
        """Send `frame` without waiting for its acknowledgement."""
        series: int | None = 0
        if isinstance(frame, Samples):
            reports = sum(len(block.values) for block in frame.blocks)
        elif isinstance(frame, LabelledSamples):
            reports, series = sum(len(one.samples) for one in frame.series), len(frame.series)
        elif isinstance(frame, port.ReportedDelivered):
            reports = len(frame.deliveries)
        elif isinstance(frame, port.ReportedDeliveryFailed):
            reports = len(frame.failures)
        else:
            reports, series = len(frame.reports), None
        self._reported += reports
        self._waiting.append((reports, self._reported, series))
        self.send_bytes(encode(frame))

    def send_bytes(self, data: Buffer) -> bool:
        """Send bytes as they are. It reads while it sends, as a client must: `ingest`
        reads nothing more from one whose acknowledgement does not fit the socket.

        A stream that has ended takes no bytes: its last frames are still to be read,
        so that is not an error here. Returns False then, and True once all are sent."""
        rest = memoryview(data)
        while rest:
            try:
                rest = rest[self._socket.send(rest) :]
            except BlockingIOError:
                if not self._receive():
                    self._wait(sending=True)
            except ConnectionError:
                return False
        return True

    # Receiving --------------------------------------------------------------------

    def over(self) -> bool:
        """Whether anything has come, asked when no frame waits for its acknowledgement:
        then it can only be the end of the stream, or `ingest`'s last word before it."""
        return self._receive()

    def read(self) -> Frame | None:
        """The next frame of a kind the page has; None once the stream has ended,
        inside a frame too. On one that does not follow the page the client closes the
        connection, forgets the problems it was told of, and raises BadFrame."""
        while True:
            try:
                first = self._take(8)
                if first is None:
                    return None
                its = head(first, from_ingest=True)
                rest = self._take(its.length + its.padding)
                if rest is None:
                    return None
                if its.kind in _KNOWN:
                    return decode(its, rest)
            except BadFrame:
                self.problems.clear()
                self.close()
                raise

    def acknowledged(self) -> Acknowledged:
        """The acknowledgement of the oldest frame that waits for one, the state told
        before it taken in. StreamOver if the stream ends first."""
        ack = self._settled()
        assert isinstance(ack, Acknowledged)  # `_check` has said so
        return ack

    def answered(self) -> Answer:
        """The same for a BUNDLE."""
        answer = self._settled()
        assert not isinstance(answer, Acknowledged)
        return answer

    def _settled(self) -> Acknowledged | Answer:
        while True:
            match self.read():
                case ProblemOpen() as opened:
                    self.problems[opened.problem.id] = opened
                case ProblemClosed(fact):
                    del self.problems[fact]
                case Acknowledged() as ack:
                    self._check(ack)
                    self.settled = ack.up_to
                    return ack
                case StreamEnded() as ended:
                    raise StreamOver(ended)
                case None:
                    raise StreamOver(None)
                case Owed.Summary() as owed:
                    self.owed = owed
                case (bundle.Accepted() | bundle.Refused()) as answer:
                    self._check(answer)
                    self.settled = answer.up_to
                    return answer
                case other:
                    raise AssertionError(f"a client's own frame from ingest: {other}")

    def report(self, frame: Reported) -> Acknowledged:
        """Send `frame` and wait until every report of it is settled."""
        assert not self._waiting, "an earlier frame still waits for its acknowledgement"
        self.send(frame)
        return self.acknowledged()

    def report_bundle(self, frame: bundle.Bundle) -> Answer:
        """Send `frame` and wait for its answer."""
        assert not self._waiting, "an earlier frame still waits for its acknowledgement"
        self.send(frame)
        return self.answered()

    def rest(self) -> list[Frame]:
        """Every frame up to the end of the stream."""
        return list(iter(self.read, None))

    def _check(self, ack: Acknowledged | Answer) -> None:
        """The client counts too: both sides must mean the same reports."""
        assert self._waiting, f"an acknowledgement of nothing: {ack}"
        reports, last, series = self._waiting.pop(0)
        assert ack.up_to == last, f"settled up to {ack.up_to}, not {last}"
        assert isinstance(ack, Acknowledged) == (series is not None), f"the wrong answer: {ack}"
        if isinstance(ack, Acknowledged):
            assert len(ack.series) == series, f"{len(ack.series)} series named, not {series}"
            places = [refusal.place for refusal in ack.refused]
        elif isinstance(ack, bundle.Refused):
            places = [refusal.place for refusal in ack.refusals]
        else:
            assert len(ack.lsns) == reports, f"{len(ack.lsns)} LSNs of {reports} reports"
            places = []
        assert places == sorted(set(places)), f"places out of order: {places}"
        assert all(1 <= place <= reports for place in places), f"{places} in a frame of {reports}"
        assert self.owed is not None, "acknowledged before the state was told"

    def _take(self, size: int) -> bytes | None:
        """The next `size` bytes, or None if the stream ends before the last of them."""
        while len(self._received) < size:
            if self._over:
                return None
            if not self._receive():
                self._wait()
        taken = bytes(self._received[:size])
        del self._received[:size]
        return taken

    def _receive(self) -> bool:
        """Take in what has come; False if nothing has. A reset is an end like any
        other, and what came before it was read before it."""
        try:
            got = self._socket.recv(1 << 16)
        except BlockingIOError:
            return False
        except ConnectionError:
            got = b""
        self._received += got
        self._over = self._over or not got
        return True

    def _wait(self, *, sending: bool = False) -> None:
        """Until the socket has something, or room if `sending`."""
        if self._drive is not None:
            self._drive()
        writing = [self._socket] if sending else []
        wait = self._timeout if self._drive is None else 0
        if not any(select.select([self._socket], writing, [], wait)):
            raise TimeoutError("ingest neither sends nor takes anything")


type Labels = Mapping[str, str]


class Reporter:
    """Reports samples on one stream, each series by its id once it is told."""

    def __init__(self, client: PortClient) -> None:
        self._client = client
        self.series: dict[tuple[tuple[str, str], ...], tuple[int, int]] = {}
        self.dropped = 0  # samples refused with code 14, and reported again

    def report(self, time: int, samples: Iterable[tuple[Labels, float]]) -> list[Refusal]:
        """Settle `samples`, all of one time and each of another series: those with an id
        first, a block per replica, then the others with their labels. Returns the
        refusals, code 14 left out: those series go again with their labels."""
        waiting = [(tuple(labels.items()), value) for labels, value in samples]
        refused: list[Refusal] = []
        blocks: dict[int, list[tuple[tuple[tuple[str, str], ...], float]]] = {}
        for labels, value in waiting:
            if labels in self.series:
                blocks.setdefault(self.series[labels][1], []).append((labels, value))
        if blocks:
            sent = [sample for block in blocks.values() for sample in block]
            ack = self._client.report(
                Samples(
                    tuple(
                        Block(
                            time,
                            replica,
                            tuple(value for _, value in block),
                            tuple(self.series[labels][0] for labels, _ in block),
                        )
                        for replica, block in blocks.items()
                    )
                )
            )
            for refusal in ack.refused:
                if refusal.code == RefusalCode.SERIES_DROPPED:
                    del self.series[sent[refusal.place - 1][0]]
                    self.dropped += 1
                else:
                    refused.append(refusal)
            by_id = {labels for labels, _ in sent}
            waiting = [
                sample
                for sample in waiting
                if sample[0] not in by_id or sample[0] not in self.series
            ]
        if waiting:
            ack = self._client.report(
                LabelledSamples(
                    tuple(LabelledSeries(labels, ((time, value),)) for labels, value in waiting)
                )
            )
            for (labels, _), (series_id, replica) in zip(waiting, ack.series, strict=True):
                if series_id:
                    self.series[labels] = series_id, replica
            refused += ack.refused
        return refused


# --- what a test sends, and where ------------------------------------------------------

NO_REPORTS = Samples(())


def host_labels(name: str) -> dict[str, str]:
    return {"__name__": "cpu", "host": name}


def labelled(time: int, *hosts: str, value: float = 1.0) -> LabelledSamples:
    """One sample of each host's series at `time`, with its labels."""
    return LabelledSamples(
        tuple(LabelledSeries(tuple(host_labels(h).items()), ((time, value),)) for h in hosts)
    )


def by_id(time: int, *series: int, value: float = 1.0) -> Samples:
    return Samples((Block(time, 0, (value,) * len(series), series),))


@contextlib.contextmanager
def socket_directory() -> Iterator[Path]:
    """A directory with a short path: a socket's is 107 bytes at most, and pytest's own
    directories are longer than some of them leave room for."""
    path = Path(tempfile.mkdtemp(prefix="port", dir="/tmp"))
    try:
        yield path
    finally:
        shutil.rmtree(path)
