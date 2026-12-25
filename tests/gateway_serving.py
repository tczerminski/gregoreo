"""The gateway's HTTP server, one request at a time and on the test's own thread.

A client puts its request on a connection and waits for the answer on a thread of its
own; the server takes the request when it is there. So the gateway, and the `ingest` of
tests/gateway_peers.py that acts inside the gateway's waits, run on the one thread of the
test, in an order that no machine changes.

The adapter is imported as a module, so a member it lacks fails the tests that use it,
by name.
"""

import select
import socket
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Self

from gregoreo.gateway.adapters.http import http_gateway
from gregoreo.gateway.application.ingest_stream import IngestStream
from tests.background import in_background
from tests.gateway_peers import Connects, Scripted

# Seconds: only ever reached when a test is already failing.
WAIT = 60

TEXT = "/api/v1/import/prometheus"
WRITE = "/api/v1/write"
SNAPPY = {"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy"}
ZSTD = {"Content-Type": "application/x-protobuf", "Content-Encoding": "zstd"}


def connected(server: http_gateway.GatewayServer) -> socket.socket:
    return socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=WAIT)


@dataclass(frozen=True)
class Reply:
    status: int
    body: bytes
    headers: Mapping[str, str]

    @classmethod
    def read(cls, data: bytes) -> Self:
        head, end, body = data.partition(b"\r\n\r\n")
        assert end, f"no answer: {data!r}"
        first, *fields = head.decode("latin-1").split("\r\n")
        return cls(int(first.split()[1]), body, dict(field.split(": ", 1) for field in fields))

    @property
    def said(self) -> tuple[int, str]:
        return self.status, self.body.decode()


def message(
    method: str, target: str, body: bytes = b"", headers: Mapping[str, str] | None = None
) -> bytes:
    """A request as a client sends it, with its body's length unless `headers` has one."""
    fields = {"Content-Length": str(len(body))} if method == "POST" else {}
    fields |= headers or {}
    lines = [f"{method} {target} HTTP/1.0", *(f"{name}: {value}" for name, value in fields.items())]
    return "\r\n".join([*lines, "", ""]).encode() + body


class Front:
    """A `GatewayServer` over `stream` on a free port. It serves only when a test asks."""

    def __init__(self, stream: IngestStream, request_timeout: float = WAIT) -> None:
        self.server = http_gateway.GatewayServer(
            ("127.0.0.1", 0), http_gateway.handler(stream, request_timeout)
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.server.server_close()

    def exchange(self, sent: bytes, *, finish: bool = False) -> bytes:
        """All a client that sends `sent` hears before its connection ends, nothing if it
        is dropped. `finish`: it closes its sending side then."""

        def talk() -> bytes:
            with client:
                try:
                    client.sendall(sent)
                    if finish:
                        client.shutdown(socket.SHUT_WR)
                    return b"".join(iter(lambda: client.recv(1 << 16), b""))
                except ConnectionError:
                    return b""

        client = connected(self.server)
        heard = in_background(talk)
        ready, _, _ = select.select([self.server], [], [], WAIT)
        assert ready, "no connection came"
        self.server.handle_request()
        return heard.result(WAIT)

    def ask(
        self,
        method: str,
        target: str,
        body: bytes = b"",
        headers: Mapping[str, str] | None = None,
    ) -> Reply:
        return Reply.read(self.exchange(message(method, target, body, headers)))

    def text(self, body: str | bytes) -> tuple[int, str]:
        """The answer to a request in the text format: status and body."""
        raw = body.encode() if isinstance(body, str) else body
        return self.ask("POST", TEXT, raw).said

    def write(self, body: bytes, headers: Mapping[str, str] = SNAPPY) -> tuple[int, str]:
        """The answer to a remote write request."""
        return self.ask("POST", WRITE, body, headers).said


def scripted(*ends: Scripted | OSError, **settings: Any) -> Front:
    """A gateway whose connections to `ingest` are those given, in turn; `settings` are its
    `IngestStream`'s."""
    return Front(IngestStream(Connects(*ends), **settings))
