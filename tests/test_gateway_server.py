"""The gateway's server: which status each outcome of a request has, what becomes of a
request while `ingest` stops or hangs, and the loop that takes one connection at a time.

An `ingest` that says what the test wrote, or a real one, as tests/gateway_peers.py has
them. The table of answers to a request by itself is tests/test_gateway_http.py's.
"""

import logging
import socket
import struct
from collections.abc import Callable, Iterator
from pathlib import Path
from queue import Queue
from typing import override

import pytest

from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import Refusal, RefusalCode, StreamEnded
from gregoreo.gateway.adapters.http import http_gateway
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from gregoreo.gateway.application.ingest_stream import IngestStream
from gregoreo.gateway.application.ports import FromIngest
from tests.background import in_background
from tests.gateway_peers import Answer, Connects, Scripted, Served, ack, says
from tests.gateway_serving import (
    SNAPPY,
    TEXT,
    WAIT,
    WRITE,
    Front,
    Reply,
    connected,
    message,
    scripted,
)
from tests.port_client import socket_directory
from tests.port_serving import written
from tests.rw_reference import encode_write_request

NONE_OWED = Owed.Summary(0, 0)


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def served(path: Path) -> Iterator[Served]:
    with Served(path) as ingest:
        yield ingest


@pytest.fixture
def front(served: Served) -> Iterator[Front]:
    with Front(served.gateway) as gateway:
        yield gateway


# --- an outcome, and an error of decoding beside it -------------------------------------------

SETTLED = says(NONE_OWED, ack(1, (7, 0)))
LATE = says(NONE_OWED, ack(1, (7, 0), refused=(Refusal(1, RefusalCode.OUT_OF_ORDER, "late"),)))
SILENT = says(TimeoutError("ingest did not answer"))
GONE = says(None)
STOPS = says(StreamEnded(9, "it stops"))
BLAMES = says(StreamEnded(4, "a bad body"))

# One sample, and the same with something the gateway cannot read beside it.
TEXTS = b'cpu{host="a"} 1 10\n'
SERIES = (("__name__", "cpu"), ("host", "a"))
REQUESTS = [
    pytest.param(TEXT, TEXTS, b"cpu x\n" + TEXTS, "line 1: ", id="text"),
    pytest.param(
        WRITE,
        encode_write_request([TimeSeries(SERIES, ((10, 1.0),), 0)]),
        encode_write_request([TimeSeries(SERIES, ((10, 1.0),), 3)]),
        "series 0: 3 native histograms dropped, only float samples are stored\n",
        id="remote-write",
    ),
]


@pytest.mark.parametrize(("target", "good", "bad", "error"), REQUESTS)
def test_settled_samples_are_204_and_beside_an_error_400(
    target: str, good: bytes, bad: bytes, error: str
) -> None:
    with scripted(Scripted(SETTLED)) as front:
        assert front.ask("POST", target, good, SNAPPY).said == (204, "")
    with scripted(Scripted(SETTLED)) as front:
        status, said = front.ask("POST", target, bad, SNAPPY).said
    assert status == 400
    assert said.startswith(error)
    assert said.count("\n") == 1


@pytest.mark.parametrize(("target", "good", "bad", "error"), REQUESTS)
def test_a_refusal_and_an_error_are_both_in_the_400(
    target: str, good: bytes, bad: bytes, error: str
) -> None:
    with scripted(Scripted(LATE)) as front:
        assert front.ask("POST", target, good, SNAPPY).said == (400, "sample 0: late\n")
    with scripted(Scripted(LATE)) as front:
        status, said = front.ask("POST", target, bad, SNAPPY).said
    assert status == 400
    assert said.startswith(error)
    assert said.endswith("\nsample 0: late\n")
    assert said.count("\n") == 2


@pytest.mark.parametrize(
    ("answer", "reason"),
    [(SILENT, "ingest did not answer"), (GONE, "the stream to ingest ended"), (STOPS, "it stops")],
    ids=["silent", "gone", "stops"],
)
@pytest.mark.parametrize(("target", "good", "bad", "error"), REQUESTS)
def test_an_unsettled_request_is_503_whatever_else_is_known(
    target: str, good: bytes, bad: bytes, error: str, answer: Answer, reason: str
) -> None:
    # With a 400 for the error the sender would drop the sample that nobody wrote.
    for body in (good, bad):
        with scripted(Scripted(answer)) as front:
            status, said = front.ask("POST", target, body, SNAPPY).said
        assert status == 503, error
        assert reason in said
        assert said.endswith("\n")


def test_a_refusal_known_before_the_end_does_not_make_it_a_400() -> None:
    # Two frames: the first is acknowledged with a refusal, the second never.
    many = encode_write_request([TimeSeries(SERIES, tuple((at, 1.0) for at in range(17_000)), 0)])
    refused = (Refusal(1, RefusalCode.OUT_OF_ORDER, "late"),)
    ingest = Scripted(says(NONE_OWED, ack(16_382, (7, 0), refused=refused)), GONE)
    with scripted(ingest) as front:
        assert front.write(many)[0] == 503
    assert len(ingest.sent) == 2


@pytest.mark.parametrize(("target", "good", "bad", "error"), REQUESTS)
def test_a_blamed_request_is_400_and_says_that_its_rest_was_not_sent(
    target: str, good: bytes, bad: bytes, error: str
) -> None:
    # A 503 would have the sender end every stream with it, for ever.
    for body, before in ((good, ""), (bad, error)):
        with scripted(Scripted(BLAMES)) as front:
            status, said = front.ask("POST", target, body, SNAPPY).said
        assert status == 400
        assert said.startswith(before)
        assert "ingest ended the stream (code 4): a bad body" in said
        assert "not sent" in said
        assert said.endswith("\n")


# --- `ingest` stops, dies, hangs, drops a series ------------------------------------------------

FIRST, SECOND = 'cpu{host="a"} 1 10\n', 'cpu{host="a"} 2 20\ncpu{host="b"} 2 20\n'
BOTH_WRITTEN = [("a", 10, 1.0), ("a", 20, 2.0), ("b", 20, 2.0)]


def test_without_an_ingest_a_write_is_503_until_there_is_one(served: Served, front: Front) -> None:
    served.stop()
    status, said = front.text(FIRST)
    assert status == 503
    assert said.strip()
    served.start()
    assert front.text(FIRST) == (204, "")
    assert written(served.store) == BOTH_WRITTEN[:1]


def test_a_restart_between_two_requests_is_not_seen_by_a_sender(
    served: Served, front: Front
) -> None:
    assert front.text(FIRST) == (204, "")
    served.stop()
    served.start()
    assert front.text(SECOND) == (204, "")
    assert written(served.store) == BOTH_WRITTEN


def test_a_request_written_but_not_acknowledged_is_503_and_its_repeat_204(
    served: Served, front: Front
) -> None:
    assert front.text(FIRST) == (204, "")
    served.dies_before_it_acknowledges()
    assert front.text(SECOND)[0] == 503
    served.start()
    assert front.text(SECOND) == (204, "")
    assert written(served.store) == BOTH_WRITTEN


def test_a_client_gone_while_its_request_is_settled_resends_it_and_it_is_written_once(
    served: Served, front: Front, caplog: pytest.LogCaptureFixture
) -> None:
    client = connected(front.server)
    client.sendall(message("POST", TEXT, FIRST.encode()))

    def reset() -> None:
        # Gone without reading the answer: a reset (linger 0), not a polite close.
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.close()
        served.meanwhile = served.loop.settle
        served.loop.settle()

    served.meanwhile = reset
    with caplog.at_level(logging.INFO, logger=http_gateway.__name__):
        front.server.handle_request()
    [gone] = caplog.records  # and no traceback
    assert (gone.levelno, gone.exc_info) == (logging.INFO, None)
    once = written(served.store)
    assert len(once) == 1
    assert front.text(FIRST) == (204, "")
    assert written(served.store) == once


def test_while_ingest_hangs_every_request_is_503_and_none_after(
    served: Served, front: Front
) -> None:
    assert front.text(FIRST) == (204, "")
    served.meanwhile = lambda: None
    assert front.text(SECOND)[0] == 503
    assert front.ask("GET", "/health").status == 503
    assert front.ask("GET", "/status").status == 503
    served.meanwhile = served.loop.settle
    assert front.ask("GET", "/health").status == 200
    assert front.text(SECOND) == (204, "")
    assert written(served.store) == BOTH_WRITTEN


def test_a_series_dropped_while_its_id_is_in_use_costs_one_503(
    served: Served, front: Front
) -> None:
    assert front.text(FIRST) == (204, "")
    served.store.drop_series({"host": "a"}, "a test")
    third = 'cpu{host="a"} 3 30\n'
    assert front.text(third)[0] == 503
    assert front.text(third) == (204, "")
    assert written(served.store)[-1] == ("a", 30, 3.0)


# --- one connection at a time -----------------------------------------------------------------


def test_the_limits_and_the_paths() -> None:
    # A silent client holds up every other one, so five seconds. 128 senders may wait: one
    # Prometheus alone opens more connections at once than socketserver's default of 5.
    assert (http_gateway.PATH, http_gateway.WRITE_PATH) == (TEXT, WRITE)
    assert http_gateway.REQUEST_TIMEOUT == 5.0
    assert http_gateway.GatewayServer.request_queue_size == 128
    # How long the loop waits for a connection: how late it may see a stop, and how often
    # it wakes with nothing to do.
    assert http_gateway.GatewayServer.timeout == 0.5


@pytest.mark.parametrize(
    "sent",
    [
        b"",
        b"POST /api",
        message("POST", TEXT)[:-10],
        message("POST", TEXT, TEXTS, {"Content-Length": "100"}),
    ],
    ids=["nothing", "half-a-line", "half-the-head", "half-the-body"],
)
def test_a_client_that_goes_silent_is_dropped_and_the_next_is_served(
    served: Served, sent: bytes
) -> None:
    with Front(served.gateway, request_timeout=0.05) as front:
        assert front.exchange(sent) == b""
    assert served.connects == 0
    with Front(served.gateway) as front:
        assert front.text(TEXTS) == (204, "")


def test_a_client_gone_is_one_log_line_and_a_bug_a_traceback(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    cut = message("POST", TEXT, TEXTS, {"Content-Length": "100"})
    ingest = Scripted(says(RuntimeError("a bug")))
    with scripted(ingest, Scripted(SETTLED)) as front:
        with caplog.at_level(logging.INFO, logger=http_gateway.__name__):
            assert front.exchange(cut, finish=True) == b""
        [gone] = caplog.records
        assert gone.levelno == logging.INFO  # it happens every day
        assert "127.0.0.1" in gone.getMessage()
        assert "19 of 100 bytes" in gone.getMessage()
        assert gone.exc_info is None
        assert capsys.readouterr().err == ""
        assert front.exchange(message("POST", TEXT, TEXTS)) == b""
        assert "RuntimeError: a bug" in capsys.readouterr().err
        # An acknowledgement may still come on that stream, so it is over; and the server
        # goes on.
        assert ingest.closed
        assert front.text(TEXTS) == (204, "")


@pytest.mark.parametrize(("error", "a_bug"), [(BrokenPipeError, False), (OSError, True)])
def test_only_an_error_that_is_not_the_client_s_is_a_traceback(
    capsys: pytest.CaptureFixture[str], error: type[OSError], *, a_bug: bool
) -> None:
    with scripted() as front, socket.socket() as request:
        try:
            raise error("it failed")
        except OSError:
            front.server.handle_error(request, ("127.0.0.1", 1))
    assert (f"{error.__name__}: it failed" in capsys.readouterr().err) == a_bug


def test_a_connection_has_one_request(front: Front) -> None:
    # Kept open, it would hold up every other sender until its timeout.
    sent = message("POST", TEXT, FIRST.encode()).replace(b"HTTP/1.0", b"HTTP/1.1")
    heard = front.exchange(sent * 2)
    assert Reply.read(heard).said == (204, "")
    assert heard.count(b"HTTP/1.") == 1


def test_the_length_of_an_answer_is_in_bytes(front: Front) -> None:
    reply = front.ask("POST", TEXT, "é 1\n".encode())
    assert "é" in reply.said[1]
    assert reply.headers["Content-Length"] == str(len(reply.body))


def test_the_server_does_not_look_its_own_name_up(monkeypatch: pytest.MonkeyPatch) -> None:
    # http.server asks the DNS for it, which takes seconds where the DNS is slow.
    def lookup(_name: str = "") -> str:
        raise AssertionError("looked up")

    monkeypatch.setattr(socket, "getfqdn", lookup)
    with scripted():
        pass


# --- `serve` ------------------------------------------------------------------------------


def _serves(stream: IngestStream, then: Callable[[http_gateway.GatewayServer], object]) -> None:
    """`serve` on a thread of its own, and `then` with its server, which it stops after."""
    bound: Queue[http_gateway.GatewayServer] = Queue()
    serving = in_background(http_gateway.serve, stream, "127.0.0.1", 0, bound.put)
    server = bound.get(timeout=WAIT)
    try:
        then(server)
    finally:
        server.stop()
        serving.result(WAIT)
    assert bound.empty()
    with pytest.raises(ConnectionRefusedError):  # it listens no more
        connected(server)


def _talk(server: http_gateway.GatewayServer, sent: bytes) -> bytes:
    with connected(server) as client:
        client.sendall(sent)
        return b"".join(iter(lambda: client.recv(1 << 16), b""))


def test_serve_answers_request_after_request_until_it_is_stopped(served: Served) -> None:
    said: list[int] = []

    def then(server: http_gateway.GatewayServer) -> None:
        for body in (FIRST, SECOND, "x\n"):
            sent = message("POST", TEXT, body.encode())
            said.append(Reply.read(_talk(server, sent)).status)

    _serves(served.gateway, then)
    assert said == [204, 204, 400]
    assert written(served.store) == BOTH_WRITTEN


def test_a_stop_lets_the_request_in_hand_finish() -> None:
    heard: list[bytes] = []

    class Stops(Scripted):
        """The stop comes while the gateway waits for the acknowledgement."""

        stop: Callable[[], None]

        @override
        def receive(self) -> FromIngest | None:
            self.stop()
            return super().receive()

    ingest = Stops(SETTLED)

    def then(server: http_gateway.GatewayServer) -> None:
        ingest.stop = server.stop
        heard.append(_talk(server, message("POST", TEXT, TEXTS)))

    _serves(IngestStream(Connects(ingest)), then)
    assert Reply.read(heard[0]).status == 204


def test_a_stop_before_the_loop_starts_ends_it() -> None:
    # A signal may come as soon as its handler is there, in `ready`.
    stream = IngestStream(Connects())
    in_background(http_gateway.serve, stream, "127.0.0.1", 0, lambda server: server.stop()).result(
        WAIT
    )


def test_serve_gives_each_connection_five_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    given: list[float] = []
    made = http_gateway.handler

    def handler(stream: IngestStream, request_timeout: float) -> object:
        given.append(request_timeout)
        return made(stream, request_timeout)

    monkeypatch.setattr(http_gateway, "handler", handler)
    _serves(IngestStream(Connects()), lambda _server: None)
    assert given == [5.0]
    assert made(IngestStream(Connects()), 1.5).timeout == 1.5  # each read and write


def test_a_port_in_use_is_an_error_before_ready() -> None:
    ready: list[object] = []
    with socket.create_server(("127.0.0.1", 0)) as taken:
        port = taken.getsockname()[1]
        with pytest.raises(OSError, match="in use"):
            in_background(
                http_gateway.serve, IngestStream(Connects()), "127.0.0.1", port, ready.append
            ).result(WAIT)
    assert ready == []
