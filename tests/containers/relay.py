"""What stands between a real sender and the gateway under test (tests/containers/conftest.py)."""

from __future__ import annotations

import contextlib
import http.client
import io
import socket
import socketserver
import time
import traceback
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, override

from gregoreo.gateway.adapters.http.http_gateway import WRITE_PATH, decode_write_request
from tests.gateway_serving import WAIT

if TYPE_CHECKING:
    from tests.containers.conftest import Gregoreo


@dataclass
class LoggedRequest:
    """One request gregoreo answered: what the relay saw."""

    path: str
    query: str
    content_encoding: str | None
    status: int
    body_size: int
    samples: list[tuple[dict[str, str], int, float]] = field(default_factory=list)
    # From the results of the request's batches, when it reached the store: how
    # many of its samples were already written (a resend), and whether the
    # answer was a 503 dropped by the test after the write.
    duplicates: int = 0
    written: bool = False


def _headers(head: bytes) -> http.client.HTTPMessage:
    """The headers of a request or an answer, whose first line is something else."""
    return http.client.parse_headers(io.BytesIO(head.partition(b"\n")[2]))


def relay(gregoreo: Gregoreo) -> socketserver.TCPServer:
    """What the senders connect to: it passes the bytes of each request to the gateway, and
    the bytes of its answer back, and logs both.

    So a sender hears the gateway's own HTTP, and a test sees each request with nothing of
    the gateway patched. Options were a subclass of the gateway's handler (its methods for a
    body and a reply are private), a proxy of HTTP requests (which would send its own
    headers, not the sender's or the gateway's), or this. In the gateway's place it answers
    only what a test asks for: `answer`, `unavailable_for`, `drop_answers_for`. A request
    the gateway does not answer whole is a fault, kept in `Gregoreo.faults`.

    One connection at a time, as the gateway takes them, so the batches the store wrote
    while a request was passed on are that request's."""

    def passed_on(request: bytes) -> bytes:
        host, port = gregoreo.gateway.listening().split(":")
        with socket.create_connection((host, int(port)), timeout=WAIT) as gateway:
            # It may answer before it has read all, a 413, and close: the send fails then,
            # and the answer is there to read.
            with contextlib.suppress(ConnectionError):
                gateway.sendall(request)
            answer = b"".join(iter(lambda: gateway.recv(1 << 16), b""))
        head, end, said = answer.partition(b"\r\n\r\n")
        if not end or len(said) != int(_headers(head + end).get("Content-Length") or 0):
            raise ConnectionError(f"no whole answer: {answer!r}")
        return answer

    class Relayed(socketserver.StreamRequestHandler):
        # A sender that connects and says nothing would hold up the others.
        timeout: ClassVar[float | None] = 10.0

        @override
        def handle(self) -> None:
            # A sender may go away at any moment, and only that is suppressed. What goes
            # wrong between the relay and the gateway is `handle_error`'s.
            request = None
            with contextlib.suppress(ConnectionError, TimeoutError):
                request = self._request()
            if request is None:
                return  # gone before its end: the gateway would wait for the rest
            reply = self._exchange(*request)
            with contextlib.suppress(ConnectionError, TimeoutError):
                self.wfile.write(reply)

        def _request(self) -> tuple[bytes, bytes] | None:
            """The head, its blank line included, and the body; None when cut short."""
            head = b""
            while (line := self.rfile.readline()).strip():
                head += line
            if not line:
                return None
            head += line
            length = int(_headers(head).get("Content-Length") or 0)
            body = self.rfile.read(length)
            return (head, body) if len(body) == length else None

        def _exchange(self, head: bytes, body: bytes) -> bytes:
            headers = _headers(head)
            path, _, query = head.split()[1].decode().partition("?")

            gregoreo.batches.clear()
            instead = gregoreo.answer(headers, path) if gregoreo.answer else None
            # An empty body is vmagent's question, not a write.
            if instead is None and body and time.monotonic() < gregoreo.unavailable_until:
                instead = 503, b"unavailable, held by a test\n"
            reply = b""
            if instead is None:
                reply = passed_on(head + body)
                if gregoreo.batches and time.monotonic() < gregoreo.drop_answers_until:
                    instead = 503, b"written, but the answer is dropped by a test\n"
            if instead is not None:
                status, said = instead
                reply = f"HTTP/1.0 {status} \r\nContent-Length: {len(said)}\r\n\r\n".encode() + said

            logged = LoggedRequest(
                path, query, headers.get("Content-Encoding"), int(reply.split()[1]), len(body)
            )
            logged.written = bool(gregoreo.batches)
            logged.duplicates = sum(len(batch.duplicates) for batch in gregoreo.batches)
            if path == WRITE_PATH and logged.status == 204 and body:
                # Decoded once already, by the gateway, or it would not be a 204.
                samples, _ = decode_write_request(headers, body)
                logged.samples = [(dict(labels), at, value) for labels, at, value in samples]
            gregoreo.requests.append(logged)
            return reply

    class Server(socketserver.TCPServer):
        request_queue_size = 128  # the gateway's: a sender opens a connection per shard

        @override
        def handle_error(self, request: object, client_address: object) -> None:
            # The sender hears nothing and repeats its request, so the test may go on and
            # pass: `Gregoreo` fails it at its end.
            gregoreo.faults.append(traceback.format_exc())

    return Server(("0.0.0.0", 0), Relayed)  # noqa: S104 (the sender's container reaches it through the host gateway)
