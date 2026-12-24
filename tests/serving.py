"""`serve` on a thread of a test's own, and a client's side of its connections.

The adapter is imported as a module, so a member it lacks fails the tests that
use it, by name, and every file that imports this one still collects.
"""

import contextlib
import socket
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import Future
from typing import Any, NoReturn

from gregoreo.ingest.adapters.port.port_server import PortServer, listen
from gregoreo.ingest.adapters.remote_write import http_ingest
from gregoreo.ingest.adapters.remote_write.http_ingest import PATH
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.background import in_background
from tests.port_client import PortClient, socket_directory

# Seconds: only ever reached when a test is already failing, so long enough for
# a machine running a test on every CPU.
WAIT = 60

type Samples = Iterable[tuple[Mapping[str, str], int, float]]


class Exited(BaseException):
    """A test's `fail_stop` in place of the end of the process: it unwinds `serve`."""


def exited() -> NoReturn:
    """The `fail_stop` that raises it."""
    raise Exited


def start_serving(
    store: TimeSeriesStore, **options: Any
) -> tuple[http_ingest.IngestServer, Future[None]]:
    """`serve` on a free port, on a thread: its server once bound, and the future
    of its return, which raises what `serve` raised."""
    started = threading.Event()
    servers: list[http_ingest.IngestServer] = []

    def ready(server: http_ingest.IngestServer) -> None:
        servers.append(server)
        started.set()

    options = {"port": 0, "ready": ready, "fail_stop": exited, **options}
    serving = in_background(http_ingest.serve, store, **options)
    serving.add_done_callback(lambda _: started.set())
    assert started.wait(WAIT), "serve never bound"
    if not servers:
        serving.result(0)  # raises what stopped it
        raise AssertionError("serve returned before it was bound")
    return servers[0], serving


@contextlib.contextmanager
def serving_store(
    store: TimeSeriesStore, **options: Any
) -> Iterator[tuple[str, http_ingest.IngestServer, Future[None]]]:
    """`start_serving`, with the URL; stopped on exit, which must return cleanly."""
    server, serving = start_serving(store, **options)
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", server, serving
    finally:
        server.stop()
        serving.result(WAIT)


@contextlib.contextmanager
def serving_port(
    store: TimeSeriesStore, **options: Any
) -> Iterator[tuple[PortClient, Future[None]]]:
    """`start_serving`, with a client of its port; stopped on exit, which must return
    cleanly unless the log failed."""

    def gone() -> NoReturn:
        port.close()  # as the end of the process would: its clients hear the end
        raise Exited

    with socket_directory() as directory:
        port = PortServer(store, listen(directory / "port"))
        server, serving = start_serving(store, port_server=port, fail_stop=gone, **options)
        try:
            with PortClient.connected(directory / "port", timeout=WAIT) as client:
                try:
                    yield client, serving
                finally:
                    server.stop()  # and the client's end wakes an idle loop to see it
        finally:
            ended = serving.exception(WAIT)
            server.server_close()
        if not isinstance(ended, Exited):
            serving.result()


def woken_and_stopped(server: http_ingest.IngestServer) -> None:
    """Stop `server`, and wake its loop to see it: an idle loop looks for a stop
    every half second, and at once when a client comes. The client only connects
    and closes: a loop that ended with its socket open would never answer one
    that waits. Refused if the loop saw the stop first, at the end of a round."""
    server.stop()
    with contextlib.suppress(ConnectionError):
        socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=WAIT).close()


def post_body(url: str, body: str) -> tuple[int, str]:
    req = urllib.request.Request(url + PATH, data=body.encode(), method="POST")
    try:
        with urllib.request.urlopen(req, timeout=WAIT) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        with e:  # its body is a temporary file: closed, not left to the collector
            return e.code, e.read().decode()


def request(body: str, declared: int | None = None) -> bytes:
    """A POST of `body` as bytes; `declared`: a Content-Length other than its own."""
    length = len(body) if declared is None else declared
    return f"POST {PATH} HTTP/1.0\r\nContent-Length: {length}\r\n\r\n{body}".encode()


connected: list[socket.socket] = []
"""`connect`'s clients since a test last closed and forgot them."""


def connect(server: http_ingest.IngestServer, sent: bytes) -> socket.socket:
    """A client that has sent `sent` and reads nothing yet. Connections are taken
    in the order they were made, whether or not the loop is busy."""
    client = socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=WAIT)
    connected.append(client)
    client.sendall(sent)
    return client


def answer_to(client: socket.socket) -> bytes:
    """All the client is sent before its connection ends; empty if it is dropped."""
    with client:
        try:
            return b"".join(iter(lambda: client.recv(4096), b""))
        except ConnectionResetError:
            return b""


class Gate:
    """Holds the first `append_batch` of `store` until `release`, and keeps every
    batch's result. `then`: called in place of the held batch's write."""

    def __init__(self, store: TimeSeriesStore, then: Callable[[], None] | None = None) -> None:
        self.entered, self.release = threading.Event(), threading.Event()
        self.calls = 0
        self.results: list[BatchResult] = []
        append_batch = store.append_batch

        def held(samples: Samples) -> BatchResult:
            self.calls += 1
            if self.calls == 1:
                self.entered.set()
                assert self.release.wait(WAIT), "the test never released the loop"
                if then is not None:
                    then()
            result = append_batch(samples)
            self.results.append(result)
            return result

        vars(store)["append_batch"] = held


def closes_of(store: TimeSeriesStore) -> list[int]:
    """One entry per `close()` of `store` from now on, numbered from 0."""
    closes: list[int] = []
    close = store.close

    def closing() -> None:
        closes.append(len(closes))
        close()

    vars(store)["close"] = closing
    return closes


def raising(error: BaseException) -> Callable[[], None]:
    def fail() -> None:
        raise error

    return fail
