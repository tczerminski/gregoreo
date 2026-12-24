"""What the gateway answers a sender: each row of docs/adr/0033's table, and what became
of the samples.

Real requests to a real server, which reports to a real store behind a `PortServer`, all on
the test's own thread (tests/gateway_serving.py). What was written is read back from the
log. The words of a refusal of `ingest`'s own are those tests/test_refusal_answers.py
holds for the same samples; the words about a body are written out here.
"""

import random
import struct
import time
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path

import cramjam
import pytest
import zstandard

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.domain.checks import Alert, AlertChanged, Check
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from tests.gateway_peers import Served
from tests.gateway_serving import SNAPPY, TEXT, WRITE, ZSTD, Front, Reply, message
from tests.port_client import socket_directory
from tests.port_serving import written
from tests.rw_reference import encode_write_request
from tests.stores import events_from, log_of
from tests.traced_memory import traced_peak

MAX_BODY = 33_554_432  # 32 MiB
MAX_DECOMPRESSED = 67_108_864  # 64 MiB
PROTOBUF = "application/x-protobuf"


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


def _host(name: str, *samples: tuple[int, float], histograms: int = 0) -> TimeSeries:
    return TimeSeries((("__name__", "cpu"), ("host", name)), samples, histograms)


def _raw(*series: TimeSeries) -> bytes:
    return encode_write_request([*series], snappy=False)


def _zstd(raw: bytes) -> bytes:
    return zstandard.ZstdCompressor(write_checksum=True).compress(raw)


def _streamed(*parts: bytes) -> bytes:
    """A zstd frame whose header does not say how much it holds."""
    compressor = zstandard.ZstdCompressor().compressobj()
    return b"".join([*map(compressor.compress, parts), compressor.flush()])


TWO = _raw(_host("a", (10, 0.5), (20, 0.7)), _host("b", (10, 0.95)))
TWO_WRITTEN = [("a", 10, 0.5), ("a", 20, 0.7), ("b", 10, 0.95)]


# --- 204: every sample is written --------------------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [
        SNAPPY,
        {"Content-Encoding": "snappy"},
        {"Content-Encoding": " Snappy ", "Content-Type": ""},
        SNAPPY | {"Content-Type": f"{PROTOBUF}; proto=prometheus.WriteRequest"},
        SNAPPY | {"Content-Type": f'{PROTOBUF};proto="prometheus.WriteRequest"'},
        SNAPPY | {"Content-Type": "Application/X-Protobuf"},
        ZSTD,
        {"Content-Encoding": " ZSTD "},
    ],
    ids=[
        *("snappy", "no-type", "empty-type", "proto", "proto-quoted", "type-in-capitals"),
        *("zstd", "zstd-no-type"),
    ],
)
def test_a_remote_write_is_written_and_answered_204(
    served: Served, front: Front, headers: Mapping[str, str]
) -> None:
    zstd = "zstd" in headers["Content-Encoding"].lower()
    body = _zstd(TWO) if zstd else bytes(cramjam.snappy.compress_raw(TWO))
    assert front.write(body, headers) == (204, "")
    assert written(served.store) == TWO_WRITTEN


def test_a_text_request_is_written_and_answered_204(served: Served, front: Front) -> None:
    body = 'cpu{host="a"} 0.5 10\ncpu{host="a"} 0.7 20\ncpu{host="b"} 0.95 10\n'
    assert front.text(body) == (204, "")
    assert written(served.store) == TWO_WRITTEN


def test_the_checks_have_decided_when_the_204_is_said(path: Path) -> None:
    check = Check("hot", {"__name__": "cpu"}, threshold=0.9, independent_by=["host"])
    with Served(path, projections=[check]) as served, Front(served.gateway) as front:
        assert front.text('cpu{host="a"} 0.5 10\ncpu{host="b"} 0.95 10\n') == (204, "")
        alerts = [e.event for e in events_from(log_of(served.store))]
    [fired] = [e for e in alerts if isinstance(e, AlertChanged)]
    assert (fired.check, fired.to_state) == ("hot", Alert.State.FIRING)
    assert dict(fired.group.pairs)["host"] == "b"


def test_a_series_is_one_whichever_way_it_comes(served: Served, front: Front) -> None:
    # The order of the labels and an empty value do not make another series.
    assert front.write(encode_write_request([_host("a", (10, 0.5))])) == (204, "")
    assert front.text('cpu{host="a",job=""} 0.6 20\n{host="a",__name__="cpu"} 0.7 30\n') == (
        204,
        "",
    )
    samples = [e.event for e in events_from(log_of(served.store))]
    assert len({s.series_id for s in samples if isinstance(s, SampleAppended)}) == 1
    assert written(served.store) == [("a", 10, 0.5), ("a", 20, 0.6), ("a", 30, 0.7)]


def test_a_text_sample_without_a_timestamp_has_the_time_of_the_request(
    served: Served, front: Front
) -> None:
    before = time.time_ns() // 1_000_000
    assert front.text('cpu{host="a"} 1\n') == (204, "")
    [(_, at, _)] = written(served.store)
    assert before <= at <= time.time_ns() // 1_000_000


def test_a_request_sent_again_is_204_and_written_once(served: Served, front: Front) -> None:
    body = encode_write_request([_host("a", (10, 0.5), (20, 0.7)), _host("b", (10, 0.95))])
    assert [front.write(body) for _ in range(3)] == [(204, "")] * 3
    assert written(served.store) == TWO_WRITTEN


def test_exemplars_and_metadata_are_skipped(served: Served, front: Front) -> None:
    # Field 3 of a series is an exemplar, and of the request metadata.
    raw = _raw(_host("a", (10, 0.5)))
    assert raw[0] == 0x0A  # one series, its length in one byte
    one = b"\x0a" + bytes([raw[1] + 5]) + raw[2:] + b"\x1a\x03exe" + b"\x1a\x04meta"
    assert front.write(_zstd(one), ZSTD) == (204, "")
    assert written(served.store) == [("a", 10, 0.5)]


NOTHING = [
    pytest.param(TEXT, b"", {}, id="empty-text"),
    pytest.param(TEXT, b"# a comment\n\n", {}, id="a-comment"),
    # The probe is remote write's: here the query says nothing.
    pytest.param(f"{TEXT}?get_vm_proto_version=1", b"", {}, id="a-probe-of-the-text"),
    pytest.param(WRITE, b"\x00", SNAPPY, id="empty-snappy-block"),
    pytest.param(WRITE, _zstd(b""), ZSTD, id="empty-zstd-frame"),
    pytest.param(WRITE, struct.pack("<II", 0x184D2A50, 3) + b"abc", ZSTD, id="skippable-frame"),
    pytest.param(WRITE, encode_write_request([_host("a")]), SNAPPY, id="no-samples"),
    # No sample, so no fact to refuse: labels are judged with their first one.
    pytest.param(
        WRITE, encode_write_request([TimeSeries((("a", "1"),), (), 0)]), SNAPPY, id="bad-labels"
    ),
]


@pytest.mark.parametrize(("target", "body", "headers"), NOTHING)
def test_a_request_without_a_sample_is_204_and_does_not_ask_ingest(
    served: Served, front: Front, target: str, body: bytes, headers: dict[str, str]
) -> None:
    assert front.ask("POST", target, body, headers).said == (204, "")
    assert served.connects == 0


# --- vmagent's probe -----------------------------------------------------------------------


@pytest.mark.parametrize("query", ["?get_vm_proto_version=1", "?x=2&get_vm_proto_version=3"])
def test_vmagent_s_probe_is_answered_1(served: Served, front: Front, query: str) -> None:
    assert front.ask("POST", WRITE + query).said == (200, "1")
    assert served.connects == 0


def test_a_body_is_a_write_whatever_the_query_says(served: Served, front: Front) -> None:
    # A 200 for it would be a 2xx for samples nobody wrote.
    target = f"{WRITE}?get_vm_proto_version=1"
    body = encode_write_request([_host("a", (10, 0.5))])
    assert front.ask("POST", target, body, SNAPPY).said == (204, "")
    assert written(served.store) == [("a", 10, 0.5)]
    assert front.ask("POST", target, b"\x05\x00a", SNAPPY).status == 400
    for query in ("x=1", "x=get_vm_proto_version"):  # no probe, and no encoding
        assert front.ask("POST", f"{WRITE}?{query}").status == 400


# --- 400: some samples are refused, the others written -----------------------------------------


NAME = ("__name__", "cpu")
A = (NAME, ("host", "a"))
REFUSED = [
    pytest.param(A, 400, "series 1: sample at 400 is not after 500", id="out-of-order"),
    pytest.param(
        A,
        500,
        "series 1: sample at 500 is 2.0, but 1.0 is already written there",
        id="another-value",
    ),
    pytest.param((*A, ("host", "b")), 600, "duplicate label name 'host'", id="name-twice"),
    pytest.param((("host", "a"),), 600, "no __name__ label", id="no-metric-name"),
    pytest.param((("__name__", ""),), 600, "no __name__ label", id="empty-metric-name"),
    pytest.param(
        (NAME, ("a", "v" * 200 + "w" * 56)),
        600,
        # `ingest` cuts a text to 256 bytes.
        ("label too long: '" + "v" * 200 + "w" * 56 + "'")[:256],
        id="label-too-long",
    ),
    pytest.param(
        (NAME, *((f"l{i}", "v") for i in range(255))), 600, "too many labels", id="too-many-labels"
    ),
    # What no frame can carry, the gateway refuses itself.
    pytest.param(
        (NAME, ("a", "v" * 65_536)),
        600,
        "a label name or value of 65536 bytes, over 65535",
        id="over-a-string",
    ),
    pytest.param(
        (NAME, *((f"l{i}", "v" * 65_535) for i in range(4))),
        600,
        "the labels leave no room for a sample in a frame of 262144 bytes",
        id="over-a-frame",
    ),
]


@pytest.mark.parametrize("way", ["text", "remote-write"])
@pytest.mark.parametrize(("labels", "at", "reason"), REFUSED)
def test_a_refused_sample_is_told_by_its_index_and_the_others_are_written(
    served: Served,
    front: Front,
    labels: tuple[tuple[str, str], ...],
    at: int,
    reason: str,
    way: str,
) -> None:
    samples = [(A, 500, 1.0), (labels, at, 2.0), ((NAME, ("host", "z")), 500, 3.0)]
    if way == "text":
        lines = [
            "{" + ",".join(f'{name}="{value}"' for name, value in pairs) + f"}} {value} {at}"
            for pairs, at, value in samples
        ]
        said = front.text("\n".join(lines))
    else:
        said = front.write(
            encode_write_request([TimeSeries(pairs, ((at, v),), 0) for pairs, at, v in samples])
        )
    assert said == (400, f"sample 1: {reason}\n")
    assert written(served.store) == [("a", 500, 1.0), ("z", 500, 3.0)]


def test_native_histograms_are_counted_by_their_series(served: Served, front: Front) -> None:
    body = encode_write_request(
        [
            _host("a", (10, 0.5)),
            _host("b", histograms=2),
            _host("c", (10, 0.7), (5, 0.6), histograms=1),
        ]
    )
    # `series` counts the series as sent, `sample` the samples: c's second is the third.
    assert front.write(body) == (
        400,
        "series 1: 2 native histograms dropped, only float samples are stored\n"
        "series 2: 1 native histograms dropped, only float samples are stored\n"
        "sample 2: series 2: sample at 5 is not after 10\n",
    )
    assert written(served.store) == [("a", 10, 0.5), ("c", 10, 0.7)]


def test_bad_lines_and_refused_samples_are_in_one_answer(served: Served, front: Front) -> None:
    status, said = front.text(
        b'cpu{host="a"} 1 10\n'  # sample 0
        b"cpu{host} 1 10\n"
        b'cpu{host="b\xff"} 1 10\n'
        b"\n"
        b'cpu{host="a"} 1 5\n'  # sample 1
        b'cpu{host="c"} 1_0 10\n'
        b'cpu{host="c"} 3 10\n'  # sample 2
        b'cpu{host="c"} 4 9\n'  # sample 3
    )
    assert status == 400
    assert [line.partition(": ")[0] for line in said.splitlines()] == [
        *("line 2", "line 3", "line 6"),
        *("sample 1", "sample 3"),
    ]
    assert said.endswith("sample 3: series 2: sample at 9 is not after 10\n")
    assert written(served.store) == [("a", 10, 1.0), ("c", 10, 3.0)]


def test_an_index_counts_the_request_s_samples_whichever_frame_they_are_in(
    served: Served, front: Front
) -> None:
    # 16 bytes a sample, so the first frame of 262,144 is full before the last sample,
    # which is late.
    body = encode_write_request(
        [_host("a", *((at, 1.0) for at in (*range(16_384), 5_000)), (7, 2.0))]
    )
    assert front.write(body) == (
        400,
        "sample 16385: series 1: sample at 7 is 2.0, but 1.0 is already written there\n",
    )
    assert len(served.frames) == 2
    assert [at for _, at, _ in written(served.store)] == list(range(16_384))


def test_from_the_101st_refusal_on_the_code_s_name_stands_for_its_text(
    served: Served, front: Front
) -> None:
    # `ingest` sends no more than 100 texts a frame.
    late = [(at, 1.0) for at in range(102)]
    status, said = front.write(encode_write_request([_host("a", (500, 1.0), *late)]))
    assert status == 400
    assert said.splitlines() == [
        *(f"sample {n + 1}: series 1: sample at {n} is not after 500" for n in range(100)),
        "sample 101: OUT_OF_ORDER",
        "sample 102: OUT_OF_ORDER",
    ]
    assert written(served.store) == [("a", 500, 1.0)]


# --- 400, 413, 415: the request as a whole is refused ---------------------------------------


def _dictionary_frame() -> tuple[int, bytes]:
    rng = random.Random(1)
    samples: list[bytes | bytearray | memoryview] = [
        f"sample {i} {rng.randrange(10**6)} hello world".encode() * 3 for i in range(2000)
    ]
    dictionary = zstandard.train_dictionary(2048, samples)
    frame = zstandard.ZstdCompressor(dict_data=dictionary).compress(b"hello world" * 10)
    return dictionary.dict_id(), frame


def _window(log: int) -> bytes:
    """A frame that asks its decoder for a window of 2**log bytes."""
    params = zstandard.ZstdCompressionParameters(window_log=log)
    compressor = zstandard.ZstdCompressor(compression_params=params).compressobj()
    return compressor.compress(TWO) + compressor.flush()


def _declares(size: int) -> bytes:
    """The start of a snappy block of `size` bytes: its length as a varint."""
    out = bytearray()
    while size >= 0x80:
        out.append(size & 0x7F | 0x80)
        size >>= 7
    return bytes([*out, size])


DICTIONARY, DICTIONARY_FRAME = _dictionary_frame()
NOT_READABLE = "zstd frame header is not readable (not a zstd frame, or cut short)"
UNREADABLE = [
    pytest.param(b"\x05\x00a", SNAPPY, "snappy block is shorter than its declared length", id="snappy"),
    pytest.param(b"", SNAPPY, "snappy preamble varint is truncated or too long", id="no-block"),
    pytest.param(
        bytes(cramjam.snappy.compress_raw(b"\x0a\x05ab")),
        SNAPPY,
        "runs past the end of its message",
        id="protobuf-in-snappy",
    ),
    pytest.param(_zstd(b"\x0a\x05ab"), ZSTD, "runs past the end of its message", id="protobuf-in-zstd"),
    pytest.param(b"", ZSTD, NOT_READABLE, id="no-frame"),
    pytest.param(b"not zstd at all", ZSTD, NOT_READABLE, id="another-magic"),
    pytest.param(_zstd(TWO)[:5], ZSTD, NOT_READABLE, id="header-cut"),
    pytest.param(
        _zstd(bytes(range(256)) * 40)[:-6], ZSTD, "zstd frame is shorter than its content", id="frame-cut"
    ),
    pytest.param(_zstd(TWO)[:-1] + b"\xff", ZSTD, "zstd frame can't be decoded: ", id="checksum"),
    pytest.param(
        DICTIONARY_FRAME, ZSTD, f"zstd frame needs dictionary {DICTIONARY}, gregoreo has none", id="dictionary"
    ),
    pytest.param(  # the header alone: flags, dictionary 5, a size over the limit
        b"\x28\xb5\x2f\xfd\xe1\x05" + struct.pack("<Q", MAX_DECOMPRESSED + 1), ZSTD,
        "zstd frame needs dictionary 5, gregoreo has none", id="dictionary-and-too-large"
    ),
    pytest.param(_window(27), ZSTD, "too much memory", id="window"),
    pytest.param(
        _zstd(TWO) + b"junk", ZSTD, "4 bytes after the zstd frame, one frame is expected", id="bytes-after"
    ),
    pytest.param(
        _zstd(TWO) * 2, ZSTD, f"{len(_zstd(TWO))} bytes after the zstd frame, one frame is expected", id="two-frames"
    ),
    pytest.param(
        TWO,
        {"Content-Type": PROTOBUF},
        "remote write needs Content-Encoding: snappy or zstd",
        id="no-encoding",
    ),
]  # fmt: skip


@pytest.mark.parametrize(("body", "headers", "reason"), UNREADABLE)
def test_a_body_that_never_decodes_is_400(
    served: Served, front: Front, body: bytes, headers: dict[str, str], reason: str
) -> None:
    # Never a 5xx: the sender would repeat it for ever.
    status, said = front.write(body, headers)
    assert status == 400
    assert reason in said
    assert said.count("\n") == 1
    assert served.connects == 0


@pytest.mark.parametrize(
    ("headers", "reason"),
    [
        (
            {"Content-Type": f"{PROTOBUF};proto=io.prometheus.write.v2.Request"},
            "proto=io.prometheus.write.v2.Request is not supported,"
            " only prometheus.WriteRequest (remote write 1.0)",
        ),
        (
            {"Content-Type": "application/json"},
            f"Content-Type 'application/json' is not supported, only {PROTOBUF}",
        ),
        (
            {"Content-Type": "text/plain ", "Content-Encoding": "gzip"},
            f"Content-Type 'text/plain' is not supported, only {PROTOBUF}",
        ),
        (
            {"Content-Type": "protobuf"},
            f"Content-Type 'protobuf' is not supported, only {PROTOBUF}",
        ),
        (
            {"Content-Encoding": "gzip"},
            "Content-Encoding 'gzip' is not supported, only snappy and zstd",
        ),
    ],
    ids=["remote-write-2", "json", "type-before-encoding", "no-type-at-all", "gzip"],
)
def test_a_form_the_gateway_does_not_read_is_415(
    served: Served, front: Front, headers: dict[str, str], reason: str
) -> None:
    body = encode_write_request([_host("a", (10, 0.5))])
    assert front.write(body, SNAPPY | headers) == (415, f"{reason}\n")
    assert served.connects == 0


def test_another_form_is_told_before_a_missing_encoding(front: Front) -> None:
    # Another form may have no encoding, and a 415 has its sender change the form.
    assert front.write(TWO, {"Content-Type": "application/json"})[0] == 415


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
    line = b'cpu{host="a"} 1 10\n'
    assert front.text(line + b"#" * (MAX_BODY - len(line))) == (204, "")
    assert written(served.store) == [("a", 10, 1.0)]


def _bomb() -> bytes:
    """64 MiB and a byte of zeros in a few KiB, as the frame's header says."""
    compressor = zstandard.ZstdCompressor().compressobj(size=MAX_DECOMPRESSED + 1)
    parts = [compressor.compress(bytes(MAX_DECOMPRESSED // 4)) for _ in range(4)]
    return b"".join([*parts, compressor.compress(b"\0"), compressor.flush()])


@pytest.mark.parametrize(
    ("body", "headers"),
    [(lambda: _declares(MAX_DECOMPRESSED + 1), SNAPPY), (_bomb, ZSTD)],
    ids=["snappy", "zstd"],
)
def test_a_body_that_declares_too_much_is_413_and_nothing_is_allocated(
    served: Served, front: Front, body: Callable[[], bytes], headers: dict[str, str]
) -> None:
    sent = body()
    assert len(sent) < 10_000
    (status, said), peak = traced_peak(lambda: front.write(sent, headers))
    assert status == 413
    assert f"declares {MAX_DECOMPRESSED + 1} bytes, limit is {MAX_DECOMPRESSED}" in said
    assert peak < 1 << 20
    assert served.connects == 0


def test_a_body_that_turns_out_too_large_is_413_and_not_decoded_to_its_end(
    served: Served, front: Front
) -> None:
    sent = _streamed(*[bytes(MAX_DECOMPRESSED // 4)] * 16)  # four times the limit
    (status, said), peak = traced_peak(lambda: front.write(sent, ZSTD))
    assert (status, said) == (413, f"zstd frame decodes to more than {MAX_DECOMPRESSED} bytes\n")
    assert peak < 3 * MAX_DECOMPRESSED
    assert served.connects == 0


def test_a_window_as_large_as_the_limit_is_read(served: Served, front: Front) -> None:
    # The window of a body sent as one frame may be as large as the body.
    assert front.write(_window(26), ZSTD) == (204, "")
    assert written(served.store) == TWO_WRITTEN


@pytest.mark.parametrize("frame", [_streamed, _zstd], ids=["streamed", "declared"])
def test_a_body_that_decodes_to_the_limit_is_written(
    served: Served, front: Front, frame: Callable[[bytes], bytes]
) -> None:
    raw = _raw(_host("a", (10, 0.5)))
    # An unknown field, which a reader skips, up to the limit: a tag and 4 bytes of length.
    size = MAX_DECOMPRESSED - len(raw) - 5
    padded = raw + b"\x7a" + _declares(size) + bytes(size)
    assert len(padded) == MAX_DECOMPRESSED
    assert front.write(frame(padded), ZSTD) == (204, "")
    assert written(served.store) == [("a", 10, 0.5)]


# --- a body cut short, and other paths -------------------------------------------------------


LINE = b'cpu{host="a"} 1 10\n'


@pytest.mark.parametrize(
    ("target", "came"),
    [
        pytest.param(TEXT, LINE, id="text"),
        pytest.param(WRITE, encode_write_request([_host("a", (10, 0.5))]), id="remote-write"),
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


@pytest.mark.parametrize(
    ("method", "target"),
    [
        *(("GET", "/"), ("GET", TEXT), ("GET", WRITE), ("GET", "/healthz"), ("GET", "/status/x")),
        *(("POST", "/health"), ("POST", f"{TEXT}/x")),
    ],
)
def test_another_path_is_404(served: Served, front: Front, method: str, target: str) -> None:
    assert front.ask(method, target).said == (404, "not found\n")
    assert served.connects == 0


def test_the_body_of_a_request_to_another_path_is_read(served: Served, front: Front) -> None:
    # More than the sockets hold, so the sender gets to the end of it only if it is read.
    # Unread, it would see a broken pipe, send all of it again, and never learn why.
    assert front.ask("POST", "/other", b"#" * MAX_BODY).said == (404, "not found\n")
    assert served.connects == 0
