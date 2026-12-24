"""The remote write 1.0 protobuf decoder against the official one and against damage.

`protobuf` is a dev-only dependency: tests/rw_reference.py builds the messages
with it, and the decoder here must read back exactly what was put in
(docs/adr/0033). Every refusal has a hand-written input with its own `match=`
text, so the branch coverage does not lean on the fuzz test (docs/adr/0024).

Each test runs on `ingest`'s decoder and on the gateway's, which is a copy: a process
imports no other's modules (docs/adr/0065), so nothing else holds the two together. The
reference gives `ingest`'s `TimeSeries`, and two classes are never equal, so where the
two meet they are compared as tuples.
"""

import math
import struct
from dataclasses import astuple
from types import ModuleType

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.gateway.adapters.http import remote_write as gateway_codec
from gregoreo.ingest.adapters.remote_write import remote_write as ingest_codec
from gregoreo.ingest.adapters.remote_write import snappy
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from tests.rw_reference import decode_write_request, encode_write_request

_LABELS = st.lists(st.tuples(st.text(max_size=20), st.text(max_size=20)), max_size=5)
_SAMPLES = st.lists(
    st.tuples(
        st.integers(-(2**63), 2**63 - 1),  # negative timestamps are two's complement
        st.floats(allow_nan=False),  # NaN != NaN; its bits are tested on their own below
    ),
    max_size=5,
)
_SERIES = st.builds(
    TimeSeries,
    labels=_LABELS.map(tuple),
    samples=_SAMPLES.map(tuple),
    histograms=st.integers(0, 3),
)

pytestmark = pytest.mark.parametrize(
    "codec", [ingest_codec, gateway_codec], ids=["ingest", "gateway"]
)


def _varint(value: int) -> bytes:
    out = bytearray()
    while value >= 0x80:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _field(number: int, wire_type: int, payload: bytes) -> bytes:
    return _varint(number << 3 | wire_type) + payload


def _ld(number: int, body: bytes) -> bytes:
    return _field(number, 2, _varint(len(body)) + body)


def _double(value: float) -> bytes:
    return struct.pack("<d", value)


# One unknown field of each wire type the format has and we must be able to skip.
_UNKNOWN = (
    _field(15, 0, _varint(300))
    + _field(16, 1, b"12345678")
    + _field(17, 2, _varint(3) + b"xyz")
    + _field(18, 5, b"1234")
)


@given(st.lists(_SERIES, max_size=4))
def test_matches_the_official_protobuf_decoder(codec: ModuleType, series: list[TimeSeries]) -> None:
    decoded = codec.decode(encode_write_request(series, snappy=False))
    assert [*map(astuple, decoded)] == [*map(astuple, series)]


def test_reference_encoder_snappy_body_decodes_after_decompress(codec: ModuleType) -> None:
    series = [TimeSeries((("__name__", "up"),), ((1_700_000_000_000, 1.0),), 0)]
    body = encode_write_request(series)
    [decoded] = codec.decode(snappy.decompress(body, limit=1024))
    assert astuple(decoded) == astuple(series[0])


def test_an_empty_request_has_no_series(codec: ModuleType) -> None:
    assert codec.decode(b"") == []


def test_an_absent_field_reads_as_its_default(codec: ModuleType) -> None:
    # proto3 leaves out zero values on the wire: timestamp 0, value 0.0, "" labels
    assert codec.decode(_ld(1, _ld(1, b""))) == [codec.TimeSeries((("", ""),), (), 0)]
    sample = _ld(1, _ld(2, b""))
    assert codec.decode(sample) == [codec.TimeSeries((), ((0, 0.0),), 0)]


def test_keeps_the_stale_marker_nan_bits_and_infinities(codec: ModuleType) -> None:
    # Prometheus marks a stale series with one particular NaN; the bits matter.
    stale = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]
    data = _ld(1, b"".join(_ld(2, _field(1, 1, _double(v))) for v in (stale, math.inf, -math.inf)))
    (series,) = codec.decode(data)
    assert struct.pack("<d", series.samples[0][1]) == struct.pack("<Q", 0x7FF0000000000002)
    assert series.samples[1][1] == math.inf
    assert series.samples[2][1] == -math.inf


def test_skips_unknown_fields_of_every_wire_type(codec: ModuleType) -> None:
    label = _ld(1, b"a") + _ld(2, b"b")
    sample = _field(1, 1, _double(2.5)) + _field(2, 0, _varint(7))
    series = _ld(1, label) + _ld(2, sample) + _ld(4, b"")
    plain = _ld(1, series)
    # an unknown field in front of and behind each message, at every level
    wrapped = _ld(
        1,
        _UNKNOWN
        + _ld(1, _UNKNOWN + _ld(1, b"a") + _UNKNOWN + _ld(2, b"b") + _UNKNOWN)
        + _ld(
            2,
            _UNKNOWN + _field(1, 1, _double(2.5)) + _UNKNOWN + _field(2, 0, _varint(7)) + _UNKNOWN,
        )
        + _ld(4, b"")
        + _ld(3, b"an exemplar, skipped")
        + _UNKNOWN,
    )
    # metadata = 3 on the request itself is skipped like any other unknown field
    expected = [codec.TimeSeries((("a", "b"),), ((7, 2.5),), 1)]
    assert codec.decode(plain) == expected
    assert codec.decode(_UNKNOWN + wrapped + _ld(3, b"metadata") + _UNKNOWN) == expected


def test_accepts_fields_in_any_order(codec: ModuleType) -> None:
    sample = _field(2, 0, _varint(7)) + _field(1, 1, _double(2.5))  # timestamp before value
    label = _ld(2, b"b") + _ld(1, b"a")  # value before name
    data = _ld(1, _ld(2, sample) + _ld(1, label))  # samples before labels
    assert codec.decode(data) == [codec.TimeSeries((("a", "b"),), ((7, 2.5),), 0)]


_LABEL = _ld(1, b"a") + _ld(2, b"b")
_SAMPLE = _field(1, 1, _double(2.5)) + _field(2, 0, _varint(7))


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(_ld(1, _ld(1, _LABEL) + _ld(2, _SAMPLE)), id="plain"),
        pytest.param(
            _UNKNOWN
            + _ld(1, _UNKNOWN + _ld(1, _UNKNOWN + _LABEL) + _ld(2, _SAMPLE + _UNKNOWN))
            + _ld(3, _UNKNOWN),  # metadata, a message the official parser reads
            id="unknown fields at every level",
        ),
        pytest.param(
            _ld(
                1,
                _ld(2, _field(2, 0, _varint(7)) + _field(1, 1, _double(2.5)))
                + _ld(1, _ld(2, b"b") + _ld(1, b"a")),
            ),
            id="fields in any order",
        ),
        pytest.param(
            _ld(1, _ld(1, _ld(1, b"x") + _ld(2, b"y") + _ld(1, b"a") + _ld(2, b"b"))),
            id="a label's name and value twice",
        ),
        pytest.param(
            _ld(1, _ld(2, _field(1, 1, _double(1.0)) + _field(2, 0, _varint(3)) + _SAMPLE)),
            id="a sample's value and timestamp twice",
        ),
        pytest.param(
            _ld(1, _ld(1, _LABEL)) + _ld(1, _ld(2, _SAMPLE) + _ld(4, b"") + _ld(4, _UNKNOWN)),
            id="two series, histograms",
        ),
    ],
)
def test_matches_the_official_parser_on_hand_built_bytes(codec: ModuleType, data: bytes) -> None:
    # The generated test above only feeds what the official encoder writes:
    # canonical order, no unknown fields, no repeats. These are bytes it
    # never writes but any parser must read, given to both.
    assert [*map(astuple, codec.decode(data))] == [*map(astuple, decode_write_request(data))]


def test_a_singular_field_sent_twice_is_the_last_one(codec: ModuleType) -> None:
    # protobuf's rule for a non-repeated scalar seen twice: the last wins.
    label = _ld(1, b"x") + _ld(2, b"y") + _ld(1, b"a") + _ld(2, b"b")
    sample = _field(1, 1, _double(1.0)) + _field(2, 0, _varint(3)) + _SAMPLE
    assert codec.decode(_ld(1, _ld(1, label) + _ld(2, sample))) == [
        codec.TimeSeries((("a", "b"),), ((7, 2.5),), 0)
    ]


def test_a_varint_may_carry_bits_past_64_which_are_dropped(codec: ModuleType) -> None:
    # the 10th byte holds one useful bit; protobuf's uint64 drops the rest
    all_ones = b"\xff" * 9 + b"\x7f"
    assert codec.decode(_ld(1, _ld(2, _field(2, 0, all_ones)))) == [
        codec.TimeSeries((), ((-1, 0.0),), 0)
    ]


@pytest.mark.parametrize(
    ("data", "text"),
    [
        (_field(1, 0, b"\x00"), "timeseries has wire type 0"),
        (_ld(1, _field(1, 0, b"\x00")), "labels has wire type 0"),
        (_ld(1, _field(2, 0, b"\x00")), "samples has wire type 0"),
        (_ld(1, _field(4, 0, b"\x00")), "histograms has wire type 0"),
        (_ld(1, _ld(1, _field(1, 0, b"\x00"))), "label name has wire type 0"),
        (_ld(1, _ld(1, _field(2, 0, b"\x00"))), "label value has wire type 0"),
        (_ld(1, _ld(2, _field(1, 0, b"\x00"))), "sample value has wire type 0"),
        (_ld(1, _ld(2, _field(2, 1, b"12345678"))), "sample timestamp has wire type 1"),
    ],
)
def test_refuses_the_wrong_wire_type_for_a_known_field(
    codec: ModuleType, data: bytes, text: str
) -> None:
    with pytest.raises(codec.ProtobufError, match=text):
        codec.decode(data)


def test_refuses_a_truncated_varint(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="varint is truncated"):
        codec.decode(b"\x80")  # the tag itself
    with pytest.raises(codec.ProtobufError, match="varint is truncated"):
        codec.decode(_ld(1, _ld(2, _field(2, 0, b"\x80"))))  # a value, deep inside


def test_refuses_a_varint_over_10_bytes(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="varint is longer than 10 bytes"):
        codec.decode(_field(15, 0, b"\x80" * 10 + b"\x01"))


def test_refuses_a_length_past_the_end(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="runs past the end of its message"):
        codec.decode(_field(1, 2, _varint(5) + b"ab"))
    # and a nested one, past the end of its own message though not of the request
    with pytest.raises(codec.ProtobufError, match="runs past the end of its message"):
        codec.decode(_ld(1, _field(1, 2, _varint(9))) + b"123456789")


def test_refuses_a_huge_length_without_allocating(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="runs past the end of its message"):
        codec.decode(_field(1, 2, _varint(2**63)))


@pytest.mark.parametrize("wire_type", [1, 5])
def test_refuses_a_truncated_fixed_width_unknown_field(codec: ModuleType, wire_type: int) -> None:
    with pytest.raises(codec.ProtobufError, match="runs past the end of its message"):
        codec.decode(_field(15, wire_type, b"123"))


def test_refuses_a_truncated_double(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="runs past the end of its message"):
        codec.decode(_ld(1, _ld(2, _field(1, 1, b"1234567"))))


def test_refuses_a_non_utf8_label(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="label is not valid UTF-8"):
        codec.decode(_ld(1, _ld(1, _ld(1, b"\xff\xfe"))))
    with pytest.raises(codec.ProtobufError, match="label is not valid UTF-8"):
        codec.decode(_ld(1, _ld(1, _ld(2, b"\xc3\x28"))))


@pytest.mark.parametrize("wire_type", [3, 4])
def test_refuses_the_group_wire_types(codec: ModuleType, wire_type: int) -> None:
    with pytest.raises(codec.ProtobufError, match="group wire types are not supported"):
        codec.decode(_field(15, wire_type, b""))


@pytest.mark.parametrize("wire_type", [6, 7])
def test_refuses_wire_types_that_do_not_exist(codec: ModuleType, wire_type: int) -> None:
    with pytest.raises(codec.ProtobufError, match=f"wire type {wire_type} does not exist"):
        codec.decode(_field(15, wire_type, b""))


@pytest.mark.parametrize(
    "data",
    [
        _field(0, 0, b"\x00"),  # in the request
        _ld(1, _field(0, 0, b"\x00")),  # in a series
        _ld(1, _ld(1, _field(0, 0, b"\x00"))),  # in a label
        _ld(1, _ld(2, _field(0, 0, b"\x00"))),  # in a sample
    ],
)
def test_refuses_field_number_0_at_every_level(codec: ModuleType, data: bytes) -> None:
    with pytest.raises(codec.ProtobufError, match="field number 0 is invalid"):
        codec.decode(data)


def test_refuses_zero_padding_instead_of_reading_it_as_an_empty_request(codec: ModuleType) -> None:
    with pytest.raises(codec.ProtobufError, match="field number 0 is invalid"):
        codec.decode(b"\x00")
