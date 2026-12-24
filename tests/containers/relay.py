"""What stands between a real sender and the gateway under test (tests/containers/conftest.py)."""

from __future__ import annotations

import contextlib
import http.client
import io
import socket
import socketserver
import time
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


def relay(gregoreo: Gregoreo) -> socketserver.TCPServer:
    """What the senders connect to: it passes the bytes of each request to the gateway, and
    the bytes of its answer back, and logs both.

    So a sender hears the gateway's own HTTP, and a test sees each request with nothing of
    the gateway patched. Options were a subclass of the gateway's handler (its methods for a
    body and a reply are private), a proxy of HTTP requests (which would send its own
    headers, not the sender's or the gateway's), or this. In the gateway's place it answers
    only what a test asks for: `answer`, `unavailable_for`, `drop_answers_for`.

    One connection at a time, as the gateway takes them, so the batches the store wrote
    while a request was passed on are that request's."""

    def passed_on(request: bytes) -> bytes:
        host, port = gregoreo.gateway.listening().split(":")
        with socket.create_connection((host, int(port)), timeout=WAIT) as gateway:
            gateway.sendall(request)
            return b"".join(iter(lambda: gateway.recv(1 << 16), b""))

    class Relayed(socketserver.StreamRequestHandler):
        # A sender that connects and says nothing would hold up the others.
        timeout: ClassVar[float | None] = 10.0

        @override
        def handle(self) -> None:
            with contextlib.suppress(ConnectionError, TimeoutError):  # the sender's own
                self._exchange()

        def _exchange(self) -> None:
            head = []
            while (line := self.rfile.readline()).strip():
                head.append(line)
            if not line:
                return  # gone before the end of its headers
            headers = http.client.parse_headers(io.BytesIO(b"".join([*head[1:], line])))
            body = self.rfile.read(int(headers.get("Content-Length") or 0))
            path, _, query = head[0].split()[1].decode().partition("?")

            gregoreo.batches.clear()
            instead = gregoreo.answer(headers, path) if gregoreo.answer else None
            # An empty body is vmagent's question, not a write.
            if instead is None and body and time.monotonic() < gregoreo.unavailable_until:
                instead = 503, b"unavailable, held by a test\n"
            reply = b""
            if instead is None:
                reply = passed_on(b"".join([*head, line, body]))
                if gregoreo.batches and time.monotonic() < gregoreo.drop_answers_until:
                    instead = 503, b"written, but the answer is dropped by a test\n"
            if instead is not None:
                status, said = instead
                reply = f"HTTP/1.0 {status} \r\nContent-Length: {len(said)}\r\n\r\n".encode() + said
            if not reply:
                return  # dropped by the gateway, so the sender's connection is too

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
            self.wfile.write(reply)

    class Server(socketserver.TCPServer):
        request_queue_size = 128  # the gateway's: a sender opens a connection per shard

    return Server(("0.0.0.0", 0), Relayed)  # noqa: S104 (the sender's container reaches it through the host gateway)
