"""A request with a `Transfer-Encoding` is refused, whatever its `Content-Length` says.

`Transfer-Encoding` says that the body is not as long as `Content-Length` has it, or is
not the bytes of the request alone, and the gateway decodes none. HTTP has it win over a
length (RFC 9112, section 6.3), and lets a server refuse a request with both: whoever
stands between may have taken either, and where one request ends and the next begins is
then anyone's guess. A length taken all the same reads the frames of a chunked body as
text, whose lines may parse.

Real requests to a real server over a real store, as tests/test_gateway_lengths.py has them.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from tests.gateway_peers import Served
from tests.gateway_serving import TEXT, WRITE, Front, Reply, message
from tests.port_client import socket_directory
from tests.port_serving import written
from tests.rw_reference import encode_write_request

LINE = b'cpu{host="a"} 1 10\n'
CHUNKED = b"13\r\n" + LINE + b"\r\n0\r\n\r\n"  # 0x13 bytes, then the end
BLOCK = encode_write_request([TimeSeries((("__name__", "cpu"), ("host", "a")), ((10, 1.0),), 0)])
MAX_BODY = 33_554_432  # 32 MiB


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


def _refused(served: Served, front: Front, target: str, body: bytes, *fields: str) -> None:
    """A request of these header fields and `body` is a 400 that names the header, and
    neither it nor the sound request after it on the connection writes anything."""
    head = "\r\n".join([f"POST {target} HTTP/1.1", "Content-Encoding: snappy", *fields, "", ""])
    # The client sends no more after these: a gateway that waited for a body would drop it.
    heard = front.exchange(head.encode() + body + message("POST", TEXT, LINE), finish=True)
    reply = Reply.read(heard)
    assert reply.status == 400
    assert "Transfer-Encoding" in reply.body.decode()
    assert "Content-Length" in reply.body.decode()  # what its sender can do instead
    assert reply.body.endswith(b"\n")
    assert heard.count(b"HTTP/1.") == 1
    assert served.connects == 0
    assert written(served.store) == []


LENGTHS = {
    "no-length": [],
    "of-the-body": [f"Content-Length: {len(CHUNKED)}"],
    "of-its-first-lines": [f"Content-Length: {4 + len(LINE)}"],
    "none": ["Content-Length: 0"],
    "past-the-end": ["Content-Length: 5000"],
    "over-the-limit": [f"Content-Length: {MAX_BODY + 1}"],
    "no-size": ["Content-Length: many"],
    "two-that-differ": ["Content-Length: 4", f"Content-Length: {len(CHUNKED)}"],
}


@pytest.mark.parametrize("target", [TEXT, WRITE])
@pytest.mark.parametrize("length", LENGTHS.values(), ids=LENGTHS)
def test_a_chunked_body_is_400_whatever_its_length(
    served: Served, front: Front, target: str, length: list[str]
) -> None:
    _refused(served, front, target, CHUNKED, "Transfer-Encoding: chunked", *length)
    # The gateway goes on.
    assert front.text(LINE) == (204, "")


@pytest.mark.parametrize(("target", "body"), [(TEXT, LINE), (WRITE, BLOCK)], ids=["text", "write"])
@pytest.mark.parametrize(
    "field",
    [
        "Transfer-Encoding: chunked",
        "transfer-encoding: Chunked",
        "Transfer-Encoding: gzip, chunked",
        "Transfer-Encoding: gzip",
        "Transfer-Encoding: identity",
        "Transfer-Encoding: xchunked",
        "Transfer-Encoding:",
        "Transfer-Encoding: identity\r\nTransfer-Encoding: chunked",
    ],
    ids=["chunked", "small-letters", "two", "gzip", "identity", "unknown", "empty", "twice"],
)
def test_any_coding_is_400_though_the_body_is_sound(
    served: Served, front: Front, target: str, body: bytes, field: str
) -> None:
    # The body is what the length says, plain, and would be written.
    _refused(served, front, target, body, field, f"Content-Length: {len(body)}")


@pytest.mark.parametrize("target", [f"{WRITE}?get_vm_proto_version=1", "/other"])
def test_it_is_refused_before_the_path_is_looked_at(
    served: Served, front: Front, target: str
) -> None:
    # As a length that is none: not the probe's 200, nor a 404.
    _refused(served, front, target, b"", "Transfer-Encoding: chunked", "Content-Length: 0")
