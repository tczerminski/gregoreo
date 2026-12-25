"""How much of a request's body the gateway reads: its `Content-Length`, the limit on it, and
a body that ends before it.

Real requests to a real server over a real store, as tests/test_gateway_http.py, which holds
the rest of the table of answers.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from tests.gateway_peers import Served
from tests.gateway_serving import SNAPPY, TEXT, WRITE, Front, Reply, message
from tests.port_client import socket_directory
from tests.port_serving import written
from tests.rw_reference import encode_write_request

MAX_BODY = 33_554_432  # 32 MiB
LINE = b'cpu{host="a"} 1 10\n'
A = TimeSeries((("__name__", "cpu"), ("host", "a")), ((10, 0.5),), 0)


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


@pytest.mark.parametrize("target", [TEXT, WRITE])
@pytest.mark.parametrize(
    "length",
    ["many ", "-1", "1.5", "", "1_0", "+8", "1 0", "0xa", "9" * 20, "0" * 19 + "5"],
    ids=lambda length: length or "empty",
)
def test_a_length_that_is_not_a_size_is_400(
    served: Served, front: Front, target: str, length: str
) -> None:
    # 1 to 19 ASCII digits. Python's `int` also takes `1_0` and `+8`, and refuses more than
    # 4,300 digits; no body needs 20. The body is of a length that a server which takes one of them reads.
    reply = front.ask("POST", target, b"#" * 10, SNAPPY | {"Content-Length": length})
    assert reply.said == (400, f"Content-Length {length!r} is not a size\n")
    assert served.connects == 0


@pytest.mark.parametrize("target", [TEXT, WRITE])
def test_a_length_in_other_digits_is_400(served: Served, front: Front, target: str) -> None:
    # The byte B2 is a superscript two as http.server reads a header: a digit to
    # `str.isdigit`, and no number to `int`.
    sent = message("POST", target, b"", SNAPPY | {"Content-Length": "two"}).replace(b"two", b"\xb2")
    assert Reply.read(front.exchange(sent)).status == 400
    assert served.connects == 0


@pytest.mark.parametrize(
    ("before", "after", "status"),
    [(b" \t", b"", 204), (b"", b"\t ", 204), (b"", b"\xa0", 400), (b"", b"\x0b", 400)],
    ids=["before", "after", "no-break-space", "vertical-tab"],
)
def test_blanks_may_stand_around_a_length(
    served: Served, front: Front, before: bytes, after: bytes, status: int
) -> None:
    # HTTP allows a space and a tab there, and nothing else that Python takes for a blank.
    sent = message("POST", TEXT, b'cpu{host="a"} 1 10\n')
    padded = sent.replace(b"Length: 19", b"Length: " + before + b"19" + after)
    assert padded != sent
    assert Reply.read(front.exchange(padded)).status == status
    assert written(served.store) == ([("a", 10, 1.0)] if status == 204 else [])


# Another path too: every body is read before the path is looked at.
@pytest.mark.parametrize("target", [TEXT, WRITE, "/other"])
def test_a_missing_length_is_400(served: Served, front: Front, target: str) -> None:
    sent = f"POST {target} HTTP/1.0\r\nContent-Encoding: snappy\r\n\r\n".encode()
    assert Reply.read(front.exchange(sent)).said == (400, "Content-Length is required\n")
    assert served.connects == 0


def with_lengths(*lengths: str) -> bytes:
    """A POST of LINE and a second line, b's, under a `Content-Length` header for each of
    `lengths`: 19 is the first line alone, 38 both."""
    one = message("POST", TEXT, LINE + LINE.replace(b"a", b"b"))
    fields = "\r\n".join(f"Content-Length: {length}" for length in lengths)
    return one.replace(b"Content-Length: 38", fields.encode())


@pytest.mark.parametrize(
    "lengths", [("19", "38"), ("38", "19"), ("38", "38", "19"), ("38", "many")], ids="-".join
)
def test_two_lengths_that_differ_are_400_and_the_connection_ends(
    served: Served, front: Front, lengths: tuple[str, ...]
) -> None:
    # Whoever stands between may have taken the other one: which bytes are the body is then
    # anyone's guess, and a body cut short may parse as a sample nobody sent. What follows
    # it is no request either, though here it is a sound one.
    heard = front.exchange(with_lengths(*lengths) + message("POST", TEXT, LINE))
    assert Reply.read(heard).status == 400
    assert heard.count(b"HTTP/1.0 ") == 1
    assert served.connects == 0
    assert written(served.store) == []


def test_two_equal_lengths_are_one(served: Served, front: Front) -> None:
    # HTTP lets a server take them or refuse them.
    assert Reply.read(front.exchange(with_lengths("38", "38"))).said == (204, "")
    assert written(served.store) == [("a", 10, 1.0), ("b", 10, 1.0)]


def test_equal_lengths_in_one_header_are_400(served: Served, front: Front) -> None:
    # As above, HTTP allows either; such a value is not a size here.
    reply = Reply.read(front.exchange(with_lengths("38, 38")))
    assert reply.said == (400, "Content-Length '38, 38' is not a size\n")
    assert served.connects == 0


@pytest.mark.parametrize("length", [MAX_BODY + 1, 10**19 - 1])
@pytest.mark.parametrize("target", [TEXT, WRITE, f"{WRITE}?get_vm_proto_version=1", "/other"])
def test_a_body_over_the_limit_is_413_and_not_read(
    served: Served, front: Front, target: str, length: int
) -> None:
    # None of it is sent: a server that read it would wait.
    reply = front.ask("POST", target, b"", SNAPPY | {"Content-Length": str(length)})
    assert reply.said == (413, f"body of {length} bytes, limit is {MAX_BODY}\n")
    assert served.connects == 0


def test_a_body_at_the_limit_is_read(served: Served, front: Front) -> None:
    assert front.text(LINE + b"#" * (MAX_BODY - len(LINE))) == (204, "")
    assert written(served.store) == [("a", 10, 1.0)]


@pytest.mark.parametrize(
    ("target", "came"),
    [
        pytest.param(TEXT, LINE, id="text"),
        pytest.param(WRITE, encode_write_request([A]), id="remote-write"),
        pytest.param(TEXT, b"", id="text-to-nothing"),
        pytest.param(WRITE, b"", id="remote-write-to-nothing"),
        pytest.param(f"{WRITE}?get_vm_proto_version=1", b"", id="to-vmagent-s-probe"),
    ],
)
def test_a_body_cut_short_is_a_dropped_connection_and_nothing_is_written(
    served: Served, front: Front, target: str, came: bytes
) -> None:
    # What came of the text is whole lines: a server that made do with them would write
    # them. Of nothing it would make an empty request, a 204, or the probe, a 200: a 2xx
    # for samples that never came. A 400 would have a sender drop the batch, and a dropped
    # connection resend it.
    sent = message("POST", target, came, SNAPPY | {"Content-Length": "100"})
    assert front.exchange(sent, finish=True) == b""
    assert served.connects == 0
    assert front.text(LINE) == (204, "")
