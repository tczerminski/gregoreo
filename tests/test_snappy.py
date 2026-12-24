"""The snappy block decoder against cramjam (the reference) and against damage.

cramjam is a dev-only dependency: it is the oracle here, never a runtime
import (docs/adr/0033). Every refusal has a hand-written input, so the
branch coverage does not lean on the fuzz test (docs/adr/0024).

Each test runs on `ingest`'s decoder and on the gateway's, which is a copy: a process
imports no other's modules (docs/adr/0065), so nothing else holds the two together.
"""

from types import ModuleType
from typing import Any

import cramjam
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo.gateway.adapters.http import snappy as gateway_snappy
from gregoreo.ingest.adapters.remote_write import snappy as ingest_snappy
from tests.traced_memory import traced_peak

pytestmark = pytest.mark.parametrize(
    "snappy", [ingest_snappy, gateway_snappy], ids=["ingest", "gateway"]
)


def _varint(value: int) -> bytes:
    out = bytearray()
    while value >= 0x80:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _literal(data: bytes) -> bytes:
    # tag 00 with the length - 1 in the top six bits (short form, up to 60 bytes)
    assert 1 <= len(data) <= 60
    return bytes([(len(data) - 1) << 2]) + data


@settings(deadline=None)
@given(st.binary(max_size=200_000))
def test_round_trips_against_cramjam(snappy: ModuleType, raw: bytes) -> None:
    assert snappy.decompress(bytes(cramjam.snappy.compress_raw(raw)), limit=len(raw)) == raw


def test_round_trips_repetitive_input(snappy: ModuleType) -> None:
    # Short period: copies overlap (offset < length). Long input with a far
    # repeat: offsets past 2 KiB and past 64 KiB need the 2- and 4-byte forms.
    overlapping = b"ab" * 5000
    far = bytes(range(256)) * 400 + b"x" * 70_000 + bytes(range(256)) * 400
    for raw in (overlapping, far, b"a" * 100_000):
        assert snappy.decompress(bytes(cramjam.snappy.compress_raw(raw)), limit=len(raw)) == raw


@pytest.mark.parametrize("tag_bytes", [1, 2, 3, 4])
def test_reads_long_literals(snappy: ModuleType, tag_bytes: int) -> None:
    # tags 60..63: the length - 1 follows in 1..4 bytes, little-endian
    body = b"z" * 200
    tag = bytes([(59 + tag_bytes) << 2]) + (len(body) - 1).to_bytes(tag_bytes, "little")
    assert snappy.decompress(_varint(200) + tag + body, limit=200) == body


def test_reads_every_copy_form_by_hand(snappy: ModuleType) -> None:
    head = _varint(4 + 4 + 4 + 4) + _literal(b"abcd")
    copy1 = bytes([0b001 | (0 << 2) | (0 << 5), 4])  # length 4, offset 4
    copy2 = bytes([0b10 | (3 << 2)]) + (8).to_bytes(2, "little")  # length 4, offset 8
    copy4 = bytes([0b11 | (3 << 2)]) + (12).to_bytes(4, "little")  # length 4, offset 12
    assert snappy.decompress(head + copy1 + copy2 + copy4, limit=16) == b"abcd" * 4


def test_copy1_offset_uses_the_top_three_tag_bits(snappy: ModuleType) -> None:
    # offset = (tag >> 5) << 8 | next byte, so 3 << 8 | 0 = 768
    raw = bytes(range(256)) * 3
    body = b""
    for start in range(0, 768, 60):
        body += _literal(raw[start : min(start + 60, 768)])
    copy = bytes([0b01 | (0 << 2) | (3 << 5), 0])
    assert snappy.decompress(_varint(768 + 4) + body + copy, limit=772) == raw[:768] + raw[:4]


def test_refuses_a_declared_length_over_the_limit_before_allocating(snappy: ModuleType) -> None:
    def refused() -> Any:
        with pytest.raises(snappy.TooLarge) as caught:
            snappy.decompress(_varint(2**40) + b"\x00", limit=1024)
        return caught.value

    refusal, peak = traced_peak(refused)
    assert refusal.declared == 2**40
    assert peak < 1024 * 1024


def test_accepts_a_declared_length_exactly_at_the_limit(snappy: ModuleType) -> None:
    assert snappy.decompress(_varint(3) + _literal(b"abc"), limit=3) == b"abc"


def test_copy4_reaches_an_offset_past_65535(snappy: ModuleType) -> None:
    # Only copy4 can say an offset that needs more than 16 bits: one long
    # literal (tag 62: the length - 1 in 3 bytes), then a copy of its first
    # bytes from 70,000 back, the exact start of the output.
    raw = bytes(range(256)) * 273 + bytes(112)  # 70,000 bytes, no short repeat at the start
    literal = bytes([62 << 2]) + (len(raw) - 1).to_bytes(3, "little") + raw
    copy4 = bytes([0b11 | (7 << 2)]) + len(raw).to_bytes(4, "little")  # length 8
    assert len(raw) > 65535
    assert (
        snappy.decompress(_varint(len(raw) + 8) + literal + copy4, limit=len(raw) + 8)
        == raw + raw[:8]
    )


def test_a_copy1_offset_equal_to_the_bytes_written_is_the_boundary(snappy: ModuleType) -> None:
    # offset == written reaches back to the first byte: allowed. One more is
    # before the start of the output: refused.
    head = _literal(b"abcdef")
    at_start = bytes([0b01 | (0 << 2), 6])  # length 4, offset 6
    assert snappy.decompress(_varint(10) + head + at_start, limit=10) == b"abcdefabcd"
    before_start = bytes([0b01 | (0 << 2), 7])
    with pytest.raises(
        snappy.SnappyError, match="copy offset is zero or before the start of the output"
    ):
        snappy.decompress(_varint(10) + head + before_start, limit=10)


def test_refuses_zero_offset(snappy: ModuleType) -> None:
    data = _varint(8) + _literal(b"abcd") + bytes([0b10 | (3 << 2), 0, 0])
    with pytest.raises(
        snappy.SnappyError, match="copy offset is zero or before the start of the output"
    ):
        snappy.decompress(data, limit=8)


def test_refuses_offset_before_start(snappy: ModuleType) -> None:
    data = _varint(8) + _literal(b"abcd") + bytes([0b10 | (3 << 2), 5, 0])
    with pytest.raises(
        snappy.SnappyError, match="copy offset is zero or before the start of the output"
    ):
        snappy.decompress(data, limit=8)


def test_refuses_copy_past_end(snappy: ModuleType) -> None:
    data = _varint(6) + _literal(b"abcd") + bytes([0b10 | (3 << 2), 4, 0])
    with pytest.raises(snappy.SnappyError, match="copy runs past the declared length"):
        snappy.decompress(data, limit=6)


def test_refuses_literal_past_declared_length(snappy: ModuleType) -> None:
    with pytest.raises(snappy.SnappyError, match="literal runs past the declared length"):
        snappy.decompress(_varint(2) + _literal(b"abcd"), limit=4)


def test_refuses_literal_past_input(snappy: ModuleType) -> None:
    with pytest.raises(snappy.SnappyError, match="literal runs past the input"):
        snappy.decompress(_varint(10) + bytes([9 << 2]) + b"abc", limit=10)


def test_refuses_a_literal_length_cut_short(snappy: ModuleType) -> None:
    with pytest.raises(snappy.SnappyError, match="literal length runs past the input"):
        snappy.decompress(_varint(10) + bytes([60 << 2]), limit=10)


@pytest.mark.parametrize(
    "tag",
    [bytes([0b01]), bytes([0b10 | (3 << 2), 1]), bytes([0b11 | (3 << 2), 1, 0, 0])],
)
def test_refuses_a_copy_offset_cut_short(snappy: ModuleType, tag: bytes) -> None:
    with pytest.raises(snappy.SnappyError, match="copy offset runs past the input"):
        snappy.decompress(_varint(8) + _literal(b"abcd") + tag, limit=8)


def test_refuses_a_truncated_varint(snappy: ModuleType) -> None:
    with pytest.raises(snappy.SnappyError, match="preamble varint is truncated or too long"):
        snappy.decompress(b"\x80\x80", limit=100)
    with pytest.raises(snappy.SnappyError, match="preamble varint is truncated or too long"):
        snappy.decompress(b"", limit=100)


def test_refuses_a_varint_over_32_bits(snappy: ModuleType) -> None:
    # within a generous limit: 2**33 is no TooLarge, but snappy lengths are 32-bit
    with pytest.raises(snappy.SnappyError, match="32 bits") as caught:
        snappy.decompress(_varint(2**33) + b"\x00", limit=2**40)
    assert not isinstance(caught.value, snappy.TooLarge)


def test_refuses_a_varint_that_never_ends(snappy: ModuleType) -> None:
    with pytest.raises(snappy.SnappyError, match="preamble varint is truncated or too long"):
        snappy.decompress(b"\xff" * 11 + b"\x01", limit=2**40)


def test_refuses_trailing_bytes(snappy: ModuleType) -> None:
    # declared 3, the literal fills it, one more tag byte follows: that is a
    # copy or literal with nothing left to write, refused as trailing bytes
    with pytest.raises(snappy.SnappyError, match="trailing bytes after the declared length"):
        snappy.decompress(_varint(3) + _literal(b"abc") + b"\x00", limit=3)


def test_refuses_output_shorter_than_declared(snappy: ModuleType) -> None:
    with pytest.raises(snappy.SnappyError, match="block is shorter than its declared length"):
        snappy.decompress(_varint(10) + _literal(b"abc"), limit=10)
