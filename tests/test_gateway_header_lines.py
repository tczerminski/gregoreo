"""A request with a header line that is no header line is refused, whichever line it is.

A header line is a name, a colon with nothing before it, and a value. Python's parser,
which http.server reads with, is for mail and forgives what is not: it drops one line, or
that line and every one after it, or takes a bare CR for the end of a line. A
`Content-Length` or a `Transfer-Encoding` may be in what it drops, and whoever stands
between may have read it, so where the body ends is then anyone's guess, as in
tests/test_gateway_transfer_encoding.py. HTTP asks for a 400 to a blank before the colon
(RFC 9112, section 5.1), and allows one for the others.

The rule is one for every request, a GET too: what a request says is not to be read from a
part of it.

Real requests to a real server over a real store, as tests/test_gateway_lengths.py has them.
"""

from collections.abc import Iterator
from compression import zstd
from pathlib import Path

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from tests.gateway_peers import Served
from tests.gateway_serving import TEXT, WRITE, Front, Reply, message
from tests.hypothesis_profiles import examples
from tests.port_client import socket_directory
from tests.port_serving import written
from tests.rw_reference import encode_write_request

LINE = b'cpu{host="a"} 1 10\n'
SERIES = TimeSeries((("__name__", "cpu"), ("host", "a")), ((10, 1.0),), 0)
BLOCK = encode_write_request([SERIES])
FRAME = zstd.compress(encode_write_request([SERIES], snappy=False))
BODIES = {TEXT: LINE, WRITE: BLOCK}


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


def _request(first: str, *lines: bytes, body: bytes = b"") -> bytes:
    """A request of these header lines, each with its own end if it is not CR LF."""
    ended = (line if line.endswith(b"\n") else line + b"\r\n" for line in lines)
    return b"".join([first.encode(), b" HTTP/1.1\r\n", *ended, b"\r\n", body])


def _write(target: str, *lines: bytes) -> bytes:
    """A sound write, with the header lines given in the place of its `Content-Length`."""
    return _request(f"POST {target}", b"Content-Encoding: snappy", *lines, body=BODIES[target])


def _length(target: str) -> bytes:
    return b"Content-Length: %d" % len(BODIES[target])


def _refused(front: Front, sent: bytes) -> None:
    """`sent` is a 400 of one line about the header, and the sound request after it on the
    connection is not answered."""
    heard = front.exchange(sent + message("POST", TEXT, LINE), finish=True)
    reply = Reply.read(heard)
    assert reply.status == 400
    if not sent.startswith(b"HEAD"):
        assert "header" in reply.body.decode()
        assert reply.body.endswith(b"\n")
        assert reply.body.count(b"\n") == 1
    assert heard.count(b"HTTP/1.") == 1


BAD = {
    "blank-before-the-colon": b"X-A : 1",
    "tab-before-the-colon": b"X-A\t: 1",
    "blank-in-the-name": b"X A: 1",
    "no-colon": b"junk",
    "blanks-alone": b"  ",
    "no-name": b": 1",
    "a-colon-alone": b":",
    "not-ascii-in-the-name": b"X-\xc3\xa9: 1",
    "a-control-in-the-name": b"X-\x01: 1",
    # Forbidden in a value by HTTP (RFC 9110, section 5.5): to some readers it ends a text.
    "nul-in-a-value": b"X-A: 1\x002",
    # The first line of a mailbox. The parser keeps it, and says nothing.
    "from-of-a-mailbox": b"From a@b.example Fri Dec 25 10:00:00 2026",
    # Folded: HTTP allows a 400, or one blank for the line's end. The parser takes the
    # second line for a part of the value, which it is, but a server that cuts the blanks
    # off reads a header there. Nobody sends one; refused, there are no two readings.
    "folded": b"X-A: 1\r\n 2",
    "folded-with-a-tab": b"X-A: 1\r\n\t2",
    "folded-over-a-name": b"X-A: 1\r\n Content-Length: 1",
    "folded-over-a-coding": b"X-A: 1\r\n Transfer-Encoding: chunked",
    # A bare CR ends a line to the parser, and to nobody else (RFC 9112, section 2.2).
    "bare-cr-in-a-value": b"X-A: 1\r2",
    "bare-cr-before-a-header": b"X-A: 1\rX-B: 2",
    "bare-cr-before-the-end": b"X-A: 1\r\r\n",  # an empty line to the parser: all is over
    "bare-cr-alone": b"\r\r\n",
    "bare-cr-first": b"\rX-A: 1",
}


@pytest.mark.parametrize("target", BODIES)
@pytest.mark.parametrize("place", ["first", "before-the-length", "last"])
@pytest.mark.parametrize("bad", BAD.values(), ids=BAD)
def test_a_line_that_is_no_header_line_is_400_wherever_it_stands(
    served: Served, front: Front, bad: bytes, place: str, target: str
) -> None:
    lines = [b"Content-Encoding: snappy", _length(target)]
    lines.insert({"first": 0, "before-the-length": 1, "last": 2}[place], bad)
    _refused(front, _request(f"POST {target}", *lines, body=BODIES[target]))
    assert served.connects == 0
    assert written(served.store) == []
    # The gateway goes on.
    assert front.text(LINE) == (204, "")


@pytest.mark.parametrize("mark", '"(),/;<=>?@[\\]{}')
@pytest.mark.parametrize("name", ["{}X-A", "X{}A", "X-A{}"], ids=["before", "inside", "after"])
def test_a_name_has_only_the_marks_http_allows(
    served: Served, front: Front, name: str, mark: str
) -> None:
    # RFC 9110, section 5.6.2: these separate. A reader that takes one for the end of a name
    # reads another header than one that does not.
    line = f"{name.format(mark)}: 1".encode()
    _refused(front, _request(f"POST {TEXT}", line, _length(TEXT), body=LINE))
    assert served.connects == 0


@pytest.mark.parametrize(
    ("lines", "number"),
    [
        ([b"junk", b"X-A: 1"], 1),
        ([b"X-A: 1", b": 1", b"X-B: 1"], 2),
        ([b"X-A: 1", b"X-B: 1", b"X-C : 1"], 3),
        ([b"X-A: 1", b"junk", b"X-B: 1", b": 1"], 2),  # the first of two
        ([b"X-A: 1\r\n 2"], 2),  # a folded one: the line that starts with a blank
    ],
)
def test_the_answer_says_which_line(front: Front, lines: list[bytes], number: int) -> None:
    # Counted from 1, after the request line.
    said = Reply.read(front.exchange(_request("GET /health", *lines))).body.decode()
    assert f"header line {number} " in said


@pytest.mark.parametrize("line", [b" X-A: 1", b"\tX-A: 1", b" Content-Length: 19"])
def test_a_first_line_that_continues_nothing_is_400(
    served: Served, front: Front, line: bytes
) -> None:
    _refused(front, _request(f"POST {TEXT}", line, _length(TEXT), body=LINE))
    assert served.connects == 0


# What a bad line hides today, or is: each beside a length that would do.
HIDDEN = {
    "a-coding-with-a-blank-before-its-colon": [b"Transfer-Encoding : chunked"],
    "a-coding-with-a-tab-before-its-colon": [b"Transfer-Encoding\t: chunked"],
    "a-coding-after-junk": [b"junk", b"Transfer-Encoding: chunked"],
    "a-coding-after-a-bare-cr": [b"X-A: 1\r\r\n", b"Transfer-Encoding: chunked"],
    "a-coding-behind-a-bare-cr": [b"X-A: 1\rTransfer-Encoding: chunked"],
    "another-length-with-a-blank-before-its-colon": [b"Content-Length : 5"],
    "another-length-after-junk": [b"junk", b"Content-Length: 5"],
    "another-length-after-a-bare-cr": [b"X-A: 1\r\r\n", b"Content-Length: 5"],
}


@pytest.mark.parametrize("target", BODIES)
@pytest.mark.parametrize("lines", HIDDEN.values(), ids=HIDDEN)
def test_a_line_that_hides_a_length_or_a_coding_is_400(
    served: Served, front: Front, lines: list[bytes], target: str
) -> None:
    _refused(front, _write(target, _length(target), *lines))
    _refused(front, _write(target, *lines, _length(target)))
    assert served.connects == 0


@pytest.mark.parametrize("line", [b"junk", b"Content-Length : 19", b"X-A: 1\r\r\n"])
def test_the_only_length_behind_a_bad_line_is_not_said_to_be_missing(
    served: Served, front: Front, line: bytes
) -> None:
    # "Content-Length is required" would send its sender looking for what it did send.
    heard = front.exchange(_write(TEXT, line, _length(TEXT)))
    assert "required" not in Reply.read(heard).body.decode()
    _refused(front, _write(TEXT, line, _length(TEXT)))
    assert served.connects == 0


@pytest.mark.parametrize("line", [b"junk", b"X-A : 1", b": 1", b"X-A: 1\r2"])
def test_the_length_of_such_a_request_is_not_believed(
    served: Served, front: Front, line: bytes
) -> None:
    # No 413 for its size, and nobody waits for the rest of the body.
    for length in (b"Content-Length: 5000", b"Content-Length: 33554433"):
        _refused(front, _write(TEXT, length, line))
    assert served.connects == 0


@pytest.mark.parametrize("line", [b"junk", b"X-A : 1", b": 1", b" X-A: 1", b"X-A: 1\r2"])
@pytest.mark.parametrize(
    "first",
    [
        *("GET /health", "GET /status", "GET /other", "HEAD /health", "HEAD /status"),
        *(f"POST {WRITE}?get_vm_proto_version=1", "POST /other"),
    ],
)
def test_the_rule_is_one_for_every_request(
    served: Served, front: Front, first: str, line: bytes
) -> None:
    _refused(front, _request(first, line, b"Content-Length: 0"))
    assert served.connects == 0


# --- what has to pass ----------------------------------------------------------------------

SENDERS = {
    "prometheus": (
        WRITE,
        BLOCK,
        [
            b"Host: gateway:8428",
            b"User-Agent: Prometheus/3.8.1",
            _length(WRITE),
            b"Content-Encoding: snappy",
            b"Content-Type: application/x-protobuf",
            b"X-Prometheus-Remote-Write-Version: 0.1.0",
            b"Retry-Attempt: 1",
            b"Accept-Encoding: gzip",
        ],
    ),
    "vmagent": (
        WRITE,
        FRAME,
        [
            b"Host: gateway:8428",
            b"User-Agent: vmagent",
            b"Content-Length: %d" % len(FRAME),
            b"Content-Encoding: zstd",
            b"Content-Type: application/x-protobuf",
            b"X-VictoriaMetrics-Remote-Write-Version: 1",
            b"Accept-Encoding: gzip",
        ],
    ),
    "curl": (
        TEXT,
        LINE,
        [
            b"Host: 127.0.0.1:8428",
            b"User-Agent: curl/8.17.0",
            b"Accept: */*",
            _length(TEXT),
            b"Content-Type: application/x-www-form-urlencoded",
        ],
    ),
}


@pytest.mark.parametrize(("target", "body", "lines"), SENDERS.values(), ids=SENDERS)
def test_the_headers_of_a_real_sender_pass(
    served: Served, front: Front, target: str, body: bytes, lines: list[bytes]
) -> None:
    # The senders themselves are the container tests'.
    sent = _request(f"POST {target}", *lines, body=body)
    assert Reply.read(front.exchange(sent)).said == (204, "")
    assert written(served.store) == [("a", 10, 1.0)]


ODD = {
    "empty": b"X-A:",
    "blanks-for-a-value": b"X-A: \t ",
    "no-blank": b"X-A:1",
    "tabs-and-blanks-around": b"X-A:\t 1 \t",
    "blanks-and-tabs-inside": b"X-A: 1 \t 2",
    "colons": b"X-A: a: b:: http://c:1/",
    # Bytes from 80 on. To Python 85 ends a line of text, and a0 is a blank.
    "not-ascii": b"X-A: caf\xc3\xa9 \xff\x80",
    "a-line-end-of-unicode": b"X-A: 1\x85Transfer-Encoding: chunked",
    "a-blank-of-latin-1": b"X-A: \xa0",
    # The same section lets a reader keep the control characters that are not CR, LF or NUL.
    "other-controls": b"X-A: 1\x01\x0b\x0c\x1c\x7f2",
    "every-mark-a-name-may-have": b"!#$%&'*+-.^_`|~09Az: 1",
    "one-letter": b"a: 1",
    # HTTP has a header of this name; a mailbox has the word and a blank.
    "from": b"From: a@b.example",
    "from-as-a-value": b"X-A: From a@b.example",
    "a-coding-as-a-value": b"X-A: Transfer-Encoding: chunked",
    "twice": b"X-A: 1\r\nX-A: 2",
}


@pytest.mark.parametrize("place", [0, 1])
@pytest.mark.parametrize("line", ODD.values(), ids=ODD)
def test_an_odd_line_that_http_allows_passes(
    served: Served, front: Front, line: bytes, place: int
) -> None:
    lines = [_length(TEXT)]
    lines.insert(place, line)
    assert Reply.read(front.exchange(_write(TEXT, *lines))).said == (204, "")
    assert written(served.store) == [("a", 10, 1.0)]
    assert Reply.read(front.exchange(_request("GET /health", *lines))).said == (200, "OK")


def test_a_line_may_end_with_lf_alone(served: Served, front: Front) -> None:
    # HTTP lets a server take it (RFC 9112, section 2.2). It hides nothing: what follows is
    # a line of its own, and is read as one.
    sent = _write(TEXT, b"X-A: 1\n", _length(TEXT) + b"\n").replace(b"\r\n", b"\n")
    assert b"\r" not in sent
    assert Reply.read(front.exchange(sent)).said == (204, "")
    assert written(served.store) == [("a", 10, 1.0)]
    behind = _write(TEXT, _length(TEXT), b"X-A: 1\nTransfer-Encoding: chunked")
    reply = Reply.read(front.exchange(behind))
    assert reply.status == 400
    assert "Transfer-Encoding" in reply.body.decode()
    assert written(served.store) == [("a", 10, 1.0)]


def test_a_request_without_header_lines_is_answered(front: Front) -> None:
    assert Reply.read(front.exchange(_request("GET /health"))).said == (200, "OK")
    # Two words are HTTP/0.9: it has no header at all, and an answer of the body alone.
    assert front.exchange(b"GET /health\r\n") == b"OK"


def test_the_header_is_bounded_as_before(served: Served, front: Front) -> None:
    # http.server's own limits: 100 lines, the empty one included, of 65,536 bytes each.
    most = [b"X-A: 1"] * 98
    assert Reply.read(front.exchange(_write(TEXT, *most[1:], _length(TEXT)))).status == 204
    assert Reply.read(front.exchange(_write(TEXT, *most, _length(TEXT)))).status == 431
    # One answer, also when a line that is none is among too many.
    heard = front.exchange(_write(TEXT, b"junk", *most, _length(TEXT)))
    assert Reply.read(heard).status == 431
    assert heard.count(b"HTTP/1.") == 1
    # No end of a line within the limit: answered at once, though the client may send more.
    # Not a byte more is sent, as one left unread would be answered with a reset.
    endless = b"GET /health HTTP/1.1\r\nX-A: " + b"1" * (65_537 - 5)
    assert Reply.read(front.exchange(endless)).status == 431
    assert served.connects == 1


def test_a_line_cut_short_is_none(served: Served, front: Front) -> None:
    # The client's end came inside it: `0` may be the start of any length.
    sent = f"POST {TEXT} HTTP/1.1\r\nContent-Length: 0".encode()
    assert Reply.read(front.exchange(sent, finish=True)).status == 400
    assert served.connects == 0


# --- any mix of lines ----------------------------------------------------------------------

_GOOD_LINES = st.sampled_from([*ODD.values(), b"Accept: */*\n"])
_BAD_LINES = st.sampled_from([*BAD.values(), b" X-A: 1", b"Transfer-Encoding : chunked"])
# Mostly good, so that a lone bad line in a long header is common.
_LINES = st.lists(
    st.tuples(st.just(value=True), _GOOD_LINES)
    | st.tuples(st.just(value=True), _GOOD_LINES)
    | st.tuples(st.just(value=True), _GOOD_LINES)
    | st.tuples(st.just(value=False), _BAD_LINES),
    max_size=8,
)


def test_a_request_is_taken_exactly_when_each_of_its_lines_is_one() -> None:
    with (
        socket_directory() as directory,
        Served(directory / "port") as served,
        Front(served.gateway) as front,
    ):

        @settings(max_examples=examples(150), deadline=None)
        @given(lines=_LINES, at=st.integers(0, 8))
        def taken(lines: list[tuple[bool, bytes]], at: int) -> None:
            sound = all(good for good, _ in lines)
            event("sound" if sound else "a bad line")
            header = [line for _, line in lines]
            header.insert(at, _length(TEXT))
            asked = len(served.frames)
            if sound:
                assert Reply.read(front.exchange(_write(TEXT, *header))).said == (204, "")
            else:
                _refused(front, _write(TEXT, *header))
            assert len(served.frames) == asked + sound

        taken()
