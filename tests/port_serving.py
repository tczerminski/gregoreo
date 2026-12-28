"""The port's server driven by a test, a round at a time, over real sockets.

`Loop` is `ingest`'s loop as far as the port is concerned: what the selector finds
ready is served, and nothing waits. So no test needs a thread or a pause, and what
happens in one round can be counted. The server's side of each connection is a
`Spied` socket, given to it by the listener it is handed: a test counts its reads and
sends, and makes the kernel take as little of a send as it wants.
"""

import json
import selectors
import socket
from collections.abc import Buffer, Callable, Sequence
from pathlib import Path
from typing import Any, override

from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.facts.domain.port import Acknowledged, Frame, LabelledSamples, LabelledSeries
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import OPENING, decode, head
from gregoreo.gateway.adapters.http.status import render_status
from gregoreo.gateway.application.ingest_stream import Known
from gregoreo.ingest.adapters.port import port_server
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.medium_tools import PortSpy
from tests.port_client import NO_REPORTS, PortClient, host_labels, labelled, socket_directory
from tests.stores import events_from, log_of, open_test_store

# More rounds than any test needs: a loop still busy after these is spinning on a
# connection that has nothing for it.
ROUNDS = 5_000


class Spied(socket.socket):
    """The server's side of one connection.

    `reads` is what each receive asked for and got (None: nothing was there), `sends`
    what each send offered and how much was taken. `takes(offered)`, when a test sets
    it, says how much of a send the kernel takes: 0 is a full socket. `fails`, when
    set, is raised by the next receive or send in place of it.

    In every test that uses it, a receive or a send that could wait fails, and so does
    a receive while part of an answer is unsent: the page's rule on a client that does
    not read, held at each call and not only where a test is about it."""

    def __init__(self, connection: socket.socket, calls: list[str]) -> None:
        super().__init__(
            connection.family, connection.type, connection.proto, fileno=connection.detach()
        )
        self._calls = calls
        self.reads: list[tuple[int, int | None]] = []
        self.sends: list[tuple[int, int]] = []
        self.takes: Callable[[int], int] | None = None
        self.fails: BaseException | None = None

    @property
    def received(self) -> int:
        return sum(got or 0 for _, got in self.reads)

    @property
    def unsent(self) -> int:
        """How much of the last send the socket did not take."""
        offered, taken = self.sends[-1] if self.sends else (0, 0)
        return offered - taken

    def _before(self, flags: int) -> None:
        # With one thread, a call that waits for one client holds up every other.
        assert self.gettimeout() == 0 or flags & socket.MSG_DONTWAIT, "a call that may wait"
        if self.fails is not None:
            error, self.fails = self.fails, None
            raise error

    @override
    def recv(self, bufsize: int, flags: int = 0, /) -> bytes:
        self._before(flags)
        assert not self.unsent, "a frame read from a client whose acknowledgement is unsent"
        self.reads.append((bufsize, None))
        got = super().recv(bufsize, flags)
        self.reads[-1] = bufsize, len(got)
        return got

    @override
    def recv_into(self, buffer: Any, nbytes: int = 0, flags: int = 0) -> int:
        self._before(flags)
        assert not self.unsent, "a frame read from a client whose acknowledgement is unsent"
        asked = nbytes or memoryview(buffer).nbytes
        self.reads.append((asked, None))
        got = super().recv_into(buffer, nbytes, flags)
        self.reads[-1] = asked, got
        return got

    @override
    def send(self, data: Buffer, flags: int = 0, /) -> int:
        self._before(flags)
        view = memoryview(data)
        self.sends.append((view.nbytes, 0))
        room = view.nbytes if self.takes is None else self.takes(view.nbytes)
        if room == 0:
            raise BlockingIOError
        taken = super().send(view[:room], flags)
        self.sends[-1] = view.nbytes, taken
        self._calls.append("send")
        return taken

    @override
    def sendall(self, data: Buffer, flags: int = 0, /) -> None:
        raise AssertionError("sendall does not say how much of it a full socket took")


class SpiedListener(socket.socket):
    """`port_server.listen`'s socket, whose connections are `Spied`, in the order they
    were accepted. `fails`, when set, is raised by the next accept."""

    def __init__(self, listener: socket.socket, calls: list[str]) -> None:
        timeout = listener.gettimeout()
        super().__init__(listener.family, listener.type, listener.proto, fileno=listener.detach())
        self.settimeout(timeout)
        self._calls = calls
        self.accepted: list[Spied] = []
        self.fails: BaseException | None = None

    @override
    def accept(self) -> tuple[socket.socket, Any]:
        if self.fails is not None:
            error, self.fails = self.fails, None
            raise error
        connection, address = super().accept()
        self.accepted.append(Spied(connection, self._calls))
        return self.accepted[-1], address


class Loop:
    """A `PortServer` over `store` that listens at `path`, and the rounds a test takes."""

    def __init__(self, store: TimeSeriesStore, path: Path, calls: list[str] | None = None) -> None:
        self.path = path
        self.listener = SpiedListener(port_server.listen(path), [] if calls is None else calls)
        self.server = port_server.PortServer(store, self.listener)
        self.selector = selectors.DefaultSelector()
        self.server.register(self.selector)
        self._clients: list[PortClient | socket.socket] = []

    def __enter__(self) -> Loop:
        return self

    def __exit__(self, *_: object) -> None:
        for client in self._clients:
            client.close()
        self.server.close()
        self.selector.close()

    def round(self) -> int:
        """One round of the loop: how many sockets were ready."""
        ready = self.selector.select(0)
        for key, mask in ready:
            self.server.serve(key, mask)
        return len(ready)

    def settle(self) -> int:
        """Rounds until nothing is ready, when a real loop would sleep: how many."""
        for rounds in range(ROUNDS):
            if not self.round():
                return rounds
        raise AssertionError(f"still busy after {ROUNDS} rounds")

    @property
    def connections(self) -> int:
        """How many connections the loop still watches."""
        return len(self.selector.get_map()) - 1

    def client(self) -> PortClient:
        """A client whose waits drive this loop, closed with it."""
        client = PortClient.connected(self.path, self.settle)
        self._clients.append(client)
        return client

    def raw(self, sent: bytes = b"") -> socket.socket:
        """A connection that has sent `sent` and reads only when a test does. Accepted,
        so `listener.accepted[-1]` is its other side."""
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._clients.append(client)
        client.settimeout(0)  # before the connect: a full backlog fails, and does not hang
        client.connect(str(self.path))
        accepted = len(self.listener.accepted)
        for _ in range(ROUNDS):
            if len(self.listener.accepted) > accepted:
                break
            self.round()
        else:
            raise AssertionError("never accepted")
        if sent:  # one over the limit is closed by now
            client.sendall(sent)
        return client


def received(client: socket.socket) -> tuple[bytes, bool]:
    """All there is to read, and whether the stream ended: a reset is an end too."""
    data = b""
    while True:
        try:
            got = client.recv(1 << 16)
        except BlockingIOError:
            return data, False
        except ConnectionResetError:
            return data, True
        if not got:
            return data, True
        data += got


# --- what the tests of the server share ------------------------------------------------

AT = 1_796_997_731_000  # the wall clock of every store here, ms
LIMIT = 262_144  # the most bytes of a BODY, the page's number


def port_store(medium: MemoryMedium | PortSpy | None = None, **settings: Any) -> TimeSeriesStore:
    return open_test_store(
        MemoryMedium() if medium is None else medium, clock=lambda: AT, **settings
    )


def written(store: TimeSeriesStore) -> list[tuple[str, int, float]]:
    """The samples in the log, (host, time, value), in the order they were written."""
    hosts, found = {}, []
    for entry in events_from(log_of(store)):
        match entry.event:
            case SeriesDefined(series_id, labels):
                hosts[series_id] = dict(labels.pairs).get("host", "")
            case SampleAppended(series_id, sample):
                found.append((hosts[series_id], sample.timestamp, sample.value))
            case _:
                pass
    return found


def gateway_status(store: TimeSeriesStore) -> tuple[int, dict[str, Any]]:
    """What a gateway answers to `GET /status` when an `ingest` over `store` tells it how
    it is: the HTTP status, and the body. It is told so for the first time."""
    with socket_directory() as directory, Loop(store, directory / "port") as loop:
        client = loop.client()
        client.report(NO_REPORTS)
        assert client.owed is not None
        waited = 0.0 if client.owed.count else None
        known = Known(tuple(client.problems.values()), client.owed, waited, overdue=False)
        status, body = render_status(known)
    return status, json.loads(body)


def frames_of(data: bytes) -> list[Frame]:
    """The frames `ingest` sent, all of them whole."""
    found = []
    while data:
        its = head(data[:8], from_ingest=True)
        end = 8 + its.length + its.padding
        assert len(data) >= end, "a frame cut short"
        found.append(decode(its, data[8:end]))
        data = data[end:]
    return found


def up_to(frames: Sequence[Frame]) -> list[int]:
    return [frame.up_to for frame in frames if isinstance(frame, Acknowledged)]


def seeded() -> tuple[MemoryMedium, int, int]:
    """A log that knows hosts a and b, and their ids."""
    medium = MemoryMedium()
    with port_store(medium) as store:
        ids = store.append_batch(
            [(host_labels("a"), 1, 1.0), (host_labels("b"), 1, 1.0)]
        ).series_ids
    a, b = ids
    assert a is not None
    assert b is not None
    return medium, a, b


def wide(time: int, host: str) -> LabelledSamples:
    """One good sample, and refusals enough for an acknowledgement of some 20 KiB."""
    bad = LabelledSeries((("job", "x"),), tuple((n, 1.0) for n in range(2_500)))
    return LabelledSamples((*labelled(time, host).series, bad))


def stuck(loop: Loop, frames: Sequence[bytes]) -> tuple[socket.socket, Spied]:
    """A client that sent `frames` and reads nothing, on a socket that holds little."""
    client = loop.raw()
    other_side = loop.listener.accepted[-1]
    other_side.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1)  # the kernel's least
    client.sendall(OPENING + b"".join(frames))
    return client, other_side


def heard(loop: Loop, client: socket.socket) -> tuple[bytes, bool]:
    """All `client` is told as it reads and the loop goes on, and whether the stream
    ended. Many small sends fill a socket long before their bytes would."""
    answer = b""
    for _ in range(1_000):
        loop.settle()
        got, ended = received(client)
        answer, more = answer + got, bool(got)
        if ended or not more:
            return answer, ended
    raise AssertionError("an answer without an end")


def a_byte_at_a_time() -> Callable[[int], int]:
    """A socket with room for one byte, every other time."""
    room = [0]

    def takes(_offered: int) -> int:
        room[0] = 1 - room[0]
        return room[0]

    return takes
