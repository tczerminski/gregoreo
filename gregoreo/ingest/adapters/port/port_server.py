"""The ingest port on a Unix domain socket: from bytes on connections to frames for `Stream`.

gregoreo/facts/docs/port.md, "Connection", says whose turn it is, when a client is not
read and how a connection ends. Two parts: `listen` makes the socket before the log is
opened, and `PortServer` serves it from `ingest`'s one loop, which hands it the sockets
that are ready (`serve` in http_ingest.py).

A call on a connection never waits, as one thread serves everyone. What a client does
wrong (bad bytes, silence, a reset, not reading) costs its own connection only. What the
store raises is not caught here: it ends the process.
"""

import contextlib
import errno
import os
import selectors
import socket
import stat
from enum import Enum, auto
from pathlib import Path
from types import MappingProxyType

from gregoreo.facts.domain.port import BadFrame, Frame, StreamEnded
from gregoreo.facts.infrastructure.port_codec import (
    OPENING,
    Head,
    check_opening,
    decode_reported,
    encode,
    head,
)
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream

# What sockaddr_un has room for, less the zero that ends the path. In bytes.
_MAX_PATH = 107
_HEAD_SIZE = 8

# The most connections at once; one more is accepted and closed without a word.
#
# Without a limit, a client that leaks connections takes every descriptor, and the log
# cannot open its next segment, which ends the process. The log holds a descriptor per
# retained segment, so under the usual limit of 1,024 these 64 leave it some 950; more
# segments need a higher limit, with the port or without. 64 parts of frames are 16 MiB
# at most.
# `ingest` has one thread, so more streams would write no faster: a gateway needs one
# for each thread of its own, and `deliver` one.
#
# Closed, not left in the backlog: a client that leaks must see it, not wait. Cost: a
# client that leaks keeps the others out too, until it ends. More clients than this on
# one host would change the number.
MAX_CONNECTIONS = 64


def listen(path: Path) -> socket.socket:
    """A socket that listens at `path`, mode 0600; OSError, with the reason, when it cannot.

    Apart from `PortServer`, which needs a store: a path that cannot be used must be
    refused before the log is opened, since opening it writes.

    Only a stale socket is replaced: one whose `ingest` is gone. Its file outlives the
    process, after a stop as after a crash. Options were removing it at a stop (by its
    name, so perhaps the file of another `ingest` started there since, and a start must
    cope with a crash's file all the same) or this. Cost: a file that nobody serves,
    whose clients get "connection refused".

    To tell a stale one, connect to it. Options were a file with the owner's process id
    (which may be another process's by now), a lock file beside the socket (one more file,
    kept for ever) or this. Cost: two `ingest`s that start on one stale file at the same
    moment may both find it stale, and the later one takes the name. It takes a wrong
    config, as each has a data directory of its own. If that came to matter, the lock
    file would be the answer.
    """
    size = len(os.fsencode(path))
    if size > _MAX_PATH:
        raise OSError(
            errno.ENAMETOOLONG, f"a socket's path is {_MAX_PATH} bytes at most, this one is {size}"
        )
    # lstat, and before the connect: a connect to a plain file is refused as one to a
    # stale socket is, and a connect follows a symlink. A link is somebody's
    # arrangement and no socket, whatever it points at, so it is never replaced.
    # Nothing there, or no directory: `bind` finds out.
    with contextlib.suppress(FileNotFoundError):
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise OSError(errno.ENOTSOCK, "what is there is not a socket")
        with socket.socket(socket.AF_UNIX) as probe:
            # Without it, a connect to an `ingest` whose backlog is full would wait.
            probe.settimeout(0)
            try:
                with contextlib.suppress(BlockingIOError):  # a full backlog: it listens
                    probe.connect(str(path))
            except ConnectionRefusedError:
                path.unlink()
            else:
                raise OSError(errno.EADDRINUSE, "the socket is in use, another process listens")
    listener = socket.socket(socket.AF_UNIX)
    try:
        listener.settimeout(0)
        listener.bind(str(path))
        # Between `bind` and `listen`, as nobody can connect before `listen`. Options were
        # a umask around `bind` (the whole process's, and left changed by an error in
        # between), fchmod before it (the umask is still taken off) or this.
        path.chmod(0o600)
        listener.listen()
    except BaseException:
        listener.close()
        raise
    return listener


class PortServer:
    """The connections of `listener` (`listen`'s), each a `Stream` of `store`.

    It takes the listener over. The loop owns the selector: `register` adds the listener
    to it, connections come and go as they are served, and `serve` is called for each
    one that is ready. `store` stays the loop's.
    """

    class Connection:
        """One client: its socket, its stream, and how far the frame in hand has got.

        What it buffers is bounded: a part of one frame (262,144 bytes at most) or the
        answer to one, which is an acknowledgement, no longer than a frame, and the news
        of `ingest`'s state, a frame for each problem that opened or closed. The rest
        waits in the kernel's buffers, which fill up and hold the client back.

        What its stream remembers is not: with scrapers configured, a number for each
        replica name the client reports, until the connection ends. The client is
        trusted with that, as only the socket's owner can connect.
        """

        class State(Enum):
            """What the connection waits for:

            - OPENING -> HEAD -> BODY -> ANSWERING -> HEAD, for the next frame;
            - OPENING, HEAD, BODY -> ENDING -> CLOSED: bytes that do not follow the page;
            - any but CLOSED -> CLOSED: the client is gone.
            """

            OPENING = auto()  # the stream's first 8 bytes
            HEAD = auto()  # a frame's first 8 bytes
            BODY = auto()  # the BODY of that frame and its padding
            ANSWERING = auto()  # room to send the rest of an answer
            ENDING = auto()  # room to send the rest of STREAM_ENDED
            CLOSED = auto()  # nothing

        class Event(Enum):
            OPENED = auto()  # the opening is as the page says
            FRAME_BEGUN = auto()  # its head is as the page says
            FRAME_TAKEN = auto()  # it is whole, and its facts are settled
            REFUSED = auto()  # bytes that do not follow the page
            ANSWER_SENT = auto()  # all of it; to refused bytes the answer is STREAM_ENDED
            GONE = auto()  # the client closed its side, or the connection broke

        # The drawing in `State`. An event a state has no row for is a bug, refused by
        # the lookup itself (KeyError, which names both).
        TRANSITIONS = MappingProxyType(
            {
                (State.OPENING, Event.OPENED): State.HEAD,
                (State.OPENING, Event.REFUSED): State.ENDING,
                (State.OPENING, Event.GONE): State.CLOSED,
                (State.HEAD, Event.FRAME_BEGUN): State.BODY,
                (State.HEAD, Event.REFUSED): State.ENDING,
                (State.HEAD, Event.GONE): State.CLOSED,
                (State.BODY, Event.FRAME_TAKEN): State.ANSWERING,
                (State.BODY, Event.REFUSED): State.ENDING,
                (State.BODY, Event.GONE): State.CLOSED,
                (State.ANSWERING, Event.ANSWER_SENT): State.HEAD,
                (State.ANSWERING, Event.GONE): State.CLOSED,
                (State.ENDING, Event.ANSWER_SENT): State.CLOSED,
                (State.ENDING, Event.GONE): State.CLOSED,
            }
        )

        def __init__(self, client: socket.socket, stream: Stream) -> None:
            self.client = client
            self._state = self.State.OPENING
            self._stream = stream
            self._received = bytearray()
            self._head: Head
            self._unsent = b""

        @property
        def state(self) -> PortServer.Connection.State:
            return self._state

        def _after(self, event: PortServer.Connection.Event) -> PortServer.Connection.State:
            """The state `event` leads to. Every move goes through here. `read` and `send`
            ask before they act, so one out of turn is refused with nothing done."""
            return self.TRANSITIONS[self._state, event]

        def waits_for(self) -> int:
            """The selector's event. Never both: a client is not read while it has an
            answer to read, or one that only sends would fill the memory with answers."""
            sending = self._state in (self.State.ANSWERING, self.State.ENDING)
            return selectors.EVENT_WRITE if sending else selectors.EVENT_READ

        def read(self) -> None:
            """Receive what is still missing of the frame in hand; once it is whole, settle
            it and answer. At most one frame, and one receive for each of its parts.

            One frame, so that a client with many waiting takes turns with the others,
            with HTTP and with the compaction. Options were all that has arrived (one busy
            client then holds up everyone) or one frame (this). Cost: a round of the
            loop per frame. Frames that share a sync would change it.
            """

            def receive(size: int) -> bytes | None:
                """The next `size` bytes of the stream once all are here, None until then.

                It asks for exactly what is missing. The codec needs that: a BODY cut
                at a block's end decodes as another frame. Options were a large receive
                and a buffer cut into frames (one call for many small frames, but bytes
                past the frame in hand to keep, and to bound) or this. Cost: two
                receives per frame. Many small frames under load would change it.
                """
                missing = size - len(self._received)
                if missing:
                    try:
                        got = self.client.recv(missing)
                    except BlockingIOError:
                        return None
                    except OSError:
                        got = b""  # a reset: gone, as one that closed is
                    if not got:
                        # Part of a frame is dropped. Every whole one was answered,
                        # and its answer sent, before this was read.
                        self._state = self._after(self.Event.GONE)
                        return None
                    self._received += got
                    if len(got) < missing:
                        return None
                whole = bytes(self._received)
                self._received.clear()
                return whole

            answer: list[Frame]
            try:
                if self._state is self.State.OPENING:
                    opening = receive(len(OPENING))
                    if opening is None:
                        return
                    check_opening(opening)
                    self._state = self._after(self.Event.OPENED)
                if self._state is self.State.HEAD:
                    first = receive(_HEAD_SIZE)
                    if first is None:
                        return
                    self._head = head(first)
                    self._state = self._after(self.Event.FRAME_BEGUN)
                taken = self._after(self.Event.FRAME_TAKEN)
                rest = receive(self._head.length + self._head.padding)
                if rest is None:
                    return
                answer = self._stream.take(decode_reported(self._head, rest))
            except BadFrame as bad:
                # The one error that is the client's. Any other one leaves the loop and
                # ends the process: the store's memory may be half applied, and this
                # stream would go on to acknowledge with a wrong UP_TO.
                answer = [StreamEnded(bad.code, str(bad))]
                self._state = self._after(self.Event.REFUSED)
            else:
                self._state = taken
            # One send for the news and the acknowledgement.
            self._unsent = b"".join(map(encode, answer))
            self.send()

        def send(self) -> None:
            """Send what the socket takes of the answer; the rest waits for room."""
            all_sent = self._after(self.Event.ANSWER_SENT)
            try:
                sent = self.client.send(self._unsent)
            except BlockingIOError:
                return
            except OSError:
                # A broken pipe or a reset. The facts stay settled.
                self._state = self._after(self.Event.GONE)
                return
            self._unsent = self._unsent[sent:]
            if not self._unsent:
                # After STREAM_ENDED the socket is closed with the client's later frames
                # unread. On a Unix socket the client still reads what was sent, then the
                # end or a reset; TCP could lose it.
                self._state = all_sent

    def __init__(self, store: TimeSeriesStore, listener: socket.socket) -> None:
        self._store = store
        self._listener = listener
        self._connections: set[PortServer.Connection] = set()
        self._selector: selectors.BaseSelector

    def register(self, selector: selectors.BaseSelector) -> None:
        """Have `selector` watch the port, from now until `close`."""
        self._selector = selector
        selector.register(self._listener, selectors.EVENT_READ)

    def serve(self, key: selectors.SelectorKey, mask: int) -> None:
        """Serve one socket that `selector` found ready: a new client, or one step of a
        connection, which takes one frame at most.

        What the store raises comes out of here, and the caller must then serve nobody
        again: the log failed, or there is a bug.
        """

        def accept() -> None:
            try:
                client, _ = self._listener.accept()
            except OSError:
                # Mostly no descriptor left, which MAX_CONNECTIONS keeps away unless the
                # process may open very few, or the whole machine is out of them. The
                # client waits in the backlog, which stays ready, so the loop spins until
                # a descriptor is free, and the others are still served. That lasts only
                # until the log needs its next file: it cannot open one either, and the
                # process ends (70). Options were not to watch the listener for a while
                # (a timer, and a state to leave again), a line in the log (one each time
                # round) or this. Cost: a busy processor meanwhile.
                return
            if len(self._connections) == MAX_CONNECTIONS:
                client.close()
                return
            client.settimeout(0)
            connection = self.Connection(client, Stream(self._store))
            self._connections.add(connection)
            self._selector.register(client, connection.waits_for(), connection)

        if key.fileobj is self._listener:
            accept()
            return
        connection: PortServer.Connection = key.data
        if mask & selectors.EVENT_WRITE:
            connection.send()
        else:
            connection.read()
        if connection.state is self.Connection.State.CLOSED:
            self._selector.unregister(connection.client)
            connection.client.close()
            self._connections.remove(connection)
        elif connection.waits_for() != key.events:
            self._selector.modify(connection.client, connection.waits_for(), connection)

    def close(self) -> None:
        """End every stream without a word, and stop listening. The socket's file stays
        (`listen`). An unsent answer is dropped: its client reports the frame again."""
        for connection in self._connections:
            connection.client.close()
        self._listener.close()
