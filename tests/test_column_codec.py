"""The column codec: time and value streams of one series' block (segment compaction).

Floats are compared by their bits, never with `==`: NaN != NaN, and
0.0 == -0.0, so `==` would pass a codec that changes a staleness marker's
payload or a zero's sign.
"""

import struct
from collections.abc import Callable, Iterable
from compression import zstd

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.facts.infrastructure import column_codec
from gregoreo.facts.infrastructure.column_codec import (
    decode_block,
    decode_timestamps,
    decode_values,
    encode_block,
    encode_timestamps,
    encode_values,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted

_INT64 = st.integers(-(2**63), 2**63 - 1)
# Every float: Hypothesis' own (it favours edge cases: ±0.0, ±Inf, subnormals,
# the largest finite), and any 64 bits read as a double (every NaN payload).
_FLOATS = st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True) | st.integers(
    0, 2**64 - 1
).map(lambda bits: struct.unpack("<d", struct.pack("<Q", bits))[0])


def _bits(values: Iterable[float]) -> list[bytes]:
    return [struct.pack("<d", v) for v in values]


@given(st.lists(_FLOATS, max_size=50))
def test_values_round_trip_bit_for_bit(values: list[float]) -> None:
    data = encode_values(values)
    assert _bits(decode_values(data, len(values))) == _bits(values)


def test_special_values_round_trip_bit_for_bit() -> None:
    staleness = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]
    values = [-0.0, 0.0, float("inf"), float("-inf"), staleness, 5e-324, 1.7976931348623157e308]
    assert _bits(decode_values(encode_values(values), len(values))) == _bits(values)


@pytest.mark.parametrize(
    "values",
    [[0.1 * i for i in range(1000)], [float(i) for i in range(1000)]],
    ids=["tenths", "integers"],
)
def test_decimal_values_are_smaller(values: list[float]) -> None:
    # Raw, a value is 8 bytes: under 3 proves the decimal path was taken.
    assert len(encode_values(values)) < 3 * len(values)


def test_a_value_too_large_for_the_common_exponent_is_kept_raw() -> None:
    # 1e-300 sets the exponent to -300; 1.5 as a mantissa at 10**-300 does
    # not fit in 64 bits, so it goes raw and still comes back exactly.
    values = [1e-300, 1.5, 2.5]
    assert _bits(decode_values(encode_values(values), 3)) == _bits(values)


@given(st.lists(_INT64, max_size=50))
def test_timestamps_round_trip(timestamps: list[int]) -> None:
    assert decode_timestamps(encode_timestamps(timestamps), len(timestamps)) == timestamps


def test_timestamps_round_trip_at_the_int64_edges() -> None:
    edges = [-(2**63), 2**63 - 1, -(2**63), 0, 2**63 - 1]
    assert decode_timestamps(encode_timestamps(edges), len(edges)) == edges


def test_a_regular_scrape_takes_one_byte_per_timestamp() -> None:
    start = 1_765_500_000_000
    timestamps = [start + 15_000 * i for i in range(1000)]
    head = len(encode_timestamps(timestamps[:2]))
    assert len(encode_timestamps(timestamps)) - head <= 998


@given(
    st.lists(st.tuples(_INT64, _FLOATS), max_size=50).map(
        lambda pairs: ([t for t, _ in pairs], [v for _, v in pairs])
    )
)
def test_block_round_trip(columns: tuple[list[int], list[float]]) -> None:
    timestamps, values = columns
    decoded_timestamps, decoded_values = decode_block(encode_block(timestamps, values))
    assert decoded_timestamps == timestamps
    assert _bits(decoded_values) == _bits(values)


def test_a_block_needs_columns_of_one_length() -> None:
    with pytest.raises(ValueError, match="2 timestamps, 1 values"):
        encode_block([1, 2], [1.0])


def test_a_block_over_the_limit_is_refused_both_ways(monkeypatch: pytest.MonkeyPatch) -> None:
    # Decoding: a frame whose content is one byte over, refused while it is
    # decoded (a zstd bomb stops there, whatever its frame declares).
    with pytest.raises(WALCorrupted, match="more than"):
        decode_block(zstd.compress(bytes(column_codec.MAX_BLOCK_STREAMS + 1)))
    # Encoding: never writes what decoding refuses (a smaller limit, so the
    # test needn't build 16 MiB of samples).
    monkeypatch.setattr(column_codec, "MAX_BLOCK_STREAMS", 8)
    with pytest.raises(ValueError, match="over 8"):
        encode_block([1, 2, 3], [1.0, 2.0, 3.0])


def test_a_block_over_its_sample_bound_is_refused_before_it_is_inflated() -> None:
    # A caller that bounds a block's samples (the `.col` format's
    # MAX_BLOCK_SAMPLES) bounds what its frame may inflate to as well: the
    # most bytes that many samples can take (a 10-byte varint per timestamp
    # and per value, 8 for a raw one, the bitmap, the count and exponent),
    # not the 16 MiB a block of any count may. A count over the bound is
    # refused as soon as it is read, before a timestamp is decoded.
    bound = column_codec.max_block_streams(4)
    assert bound == 10 + 4 * 10 + 10 + 1 + 4 * 10
    with pytest.raises(WALCorrupted, match=f"more than {bound} bytes"):
        decode_block(zstd.compress(bytes(bound + 1)), 4)
    with pytest.raises(WALCorrupted, match="5 samples, over 4"):
        decode_block(encode_block([1, 2, 3, 4, 5], [1.0] * 5), 4)
    # At the bound it decodes, the largest block of 4 samples included.
    widest = [-(2**63), 2**63 - 1, -(2**63), 2**63 - 1]
    raw = [float("nan"), 1e-300, 1.5, float("inf")]
    payload = encode_block(widest, raw)
    timestamps, values = decode_block(payload, 4)
    assert timestamps == widest
    assert [struct.pack("<d", v) for v in values] == [struct.pack("<d", v) for v in raw]
    assert len(zstd.decompress(payload)) <= bound


def test_a_timestamp_outside_int64_is_refused_on_encode() -> None:
    with pytest.raises(ValueError, match="int64"):
        encode_timestamps([2**63])


_TIMESTAMPS = encode_timestamps([1000, 2000, 3000])
_VALUES = encode_values([1.5, float("nan"), 2.5])


@pytest.mark.parametrize(
    "decode",
    [
        # Truncated streams.
        lambda: decode_timestamps(_TIMESTAMPS[:-1], 3),
        lambda: decode_values(_VALUES[:-1], 3),
        lambda: decode_values(_VALUES[:1], 3),
        # A count larger than the data holds.
        lambda: decode_timestamps(_TIMESTAMPS, 4),
        lambda: decode_values(_VALUES, 4),
        lambda: decode_timestamps(b"", 1),
        lambda: decode_values(b"", 1),
        # Trailing bytes.
        lambda: decode_timestamps(_TIMESTAMPS + b"\x00", 3),
        lambda: decode_values(_VALUES + b"\x00", 3),
        lambda: decode_timestamps(b"\x00", 0),
        lambda: decode_values(b"\x00", 0),
        # A negative count.
        lambda: decode_timestamps(b"", -1),
        lambda: decode_values(b"", -1),
        # Varints that are not the one encoding of their number.
        lambda: decode_timestamps(b"\x80\x00", 1),  # overlong 0
        lambda: decode_timestamps(b"\xff" * 9 + b"\x02", 1),  # 2**64 and over
        lambda: decode_timestamps(b"\xff" * 10 + b"\x01", 1),  # eleven bytes
        # Values the encoder would have written another way.
        lambda: decode_values(b"\x02\x00\x00", 1),  # exponent 1, mantissa 0: (0, 0) is canonical
        lambda: decode_values(b"\x00\x01" + struct.pack("<d", 1.0), 1),  # 1.0 raw, not decimal
        lambda: decode_values(b"\x00\x02\x00", 1),  # a padding bit set in the raw bitmap
        # 10.0 as mantissa 10 at 10**0: its own exponent is 1 (mantissa 1), the smallest
        lambda: decode_values(b"\x00\x00\x14", 1),
        # Blocks: not zstd, cut short, two frames, bytes after the frame.
        lambda: decode_block(b"not a zstd frame"),
        lambda: decode_block(encode_block([1], [1.0])[:-1]),
        lambda: decode_block(encode_block([1], [1.0]) * 2),
        lambda: decode_block(zstd.compress(b"\x01\x02\x00\x00\x02\xff")),
        lambda: decode_block(zstd.compress(b"")),
        lambda: decode_block(zstd.compress(b"\x05\x02")),
    ],
)
def test_malformed_raises_walcorrupted(decode: Callable[[], object]) -> None:
    with pytest.raises(WALCorrupted):
        decode()
