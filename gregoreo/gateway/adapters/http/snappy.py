"""Snappy's block format, decoded by hand (docs/adr/0033).

Prometheus remote write sends its protobuf body as one snappy block, not as
the framed stream format. That block is the only thing this module reads.

`ingest` has the same decoder until HTTP leaves it: for that time both
take remote write, and a process imports no other's modules (docs/adr/0065).

Why hand-written, and not a library:
- A library is a runtime dependency, and gregoreo has none. Both candidates
  are compiled extensions with wheels to build or ship: `python-snappy` wraps
  the C++ library, `cramjam` is Rust. The format is small enough (three
  element types) to read in a page.
- Here the size check comes first, by construction: the declared length is
  checked against `limit` before a byte of output is allocated, so a 5-byte
  "bomb" cannot ask for gigabytes. With a library, that guarantee would rest
  on its API and version (whether it takes a limit, and checks it before it
  allocates), and gregoreo would have to read the preamble itself anyway to
  be sure.
- cramjam stays as a dev-only reference: the tests round-trip against it.

Why only the block format: the framed format adds chunk headers and CRCs for
streams; remote write has one body with a known length, so framing would be
code nobody sends.

Layout of a block, and of each element after the preamble:

    VARINT(uncompressed length) ELEMENT*
    ELEMENT = LITERAL | COPY1 | COPY2 | COPY4
    tag byte: LENGTH(6)|TYPE(2), except copy1 (below)
      TYPE 00 literal: length - 1 in LENGTH, or LENGTH 60..63 = length - 1
                       follows in 1..4 bytes, little-endian
      TYPE 01 copy1:   tag = OFFSET_HIGH(3)|LEN-4(3)|01, then OFFSET_LOW(8);
                       length 4..11, offset 1..2047
      TYPE 10 copy2:   tag = LEN-1(6)|10, then OFFSET(16, little-endian);
                       length 1..64
      TYPE 11 copy4:   tag = LEN-1(6)|11, then OFFSET(32, little-endian);
                       length 1..64

Copies may overlap: offset < length repeats the bytes just written, so they
are copied one at a time. Copies with offset >= length are one slice.

Every damage is a SnappyError (a ValueError), never an IndexError or a
wrong result: the body comes from the network.
"""

_MAX_VARINT_BYTES = 10  # a 64-bit varint; longer is not a number, whatever the limit
_UINT32 = 2**32  # snappy block lengths are 32-bit; the format cannot say more


class SnappyError(ValueError):
    """The block is not valid snappy."""


class TooLarge(SnappyError):
    """The declared uncompressed length is over the limit; nothing was allocated."""

    def __init__(self, declared: int, limit: int) -> None:
        super().__init__(f"snappy block declares {declared} bytes, limit is {limit}")
        self.declared = declared
        self.limit = limit


def decompress(data: bytes, limit: int) -> bytes:
    """Decode one snappy block of at most `limit` bytes uncompressed."""

    def _read_varint() -> tuple[int, int]:
        """The preamble: (value, bytes used). 7 bits per byte, low first, high bit = more."""
        value = 0
        for index in range(min(len(data), _MAX_VARINT_BYTES)):
            byte = data[index]
            value |= (byte & 0x7F) << (7 * index)
            if not byte & 0x80:
                return value, index + 1
        # Either the input ended mid-number, or ten bytes all said "more".
        raise SnappyError("snappy preamble varint is truncated or too long")

    declared, at = _read_varint()
    # Checked before the bytearray below: the whole point of the limit.
    # Order matters too: over the limit is TooLarge even when it is also over
    # 32 bits, so a client sees the one answer ("too big") either way.
    if declared > limit:
        raise TooLarge(declared, limit)
    if declared >= _UINT32:
        raise SnappyError("snappy declared length does not fit in 32 bits")

    out = bytearray(declared)
    written = 0
    size = len(data)
    while written < declared and at < size:
        tag = data[at]
        at += 1
        kind = tag & 0b11
        if kind == 0:
            length = tag >> 2
            if length >= 60:
                width = length - 59  # 60..63 -> 1..4 length bytes
                if at + width > size:
                    raise SnappyError("snappy literal length runs past the input")
                length = int.from_bytes(data[at : at + width], "little")
                at += width
            length += 1
            if at + length > size:
                raise SnappyError("snappy literal runs past the input")
            if written + length > declared:
                raise SnappyError("snappy literal runs past the declared length")
            out[written : written + length] = data[at : at + length]
            at += length
            written += length
            continue

        if kind == 1:
            length = 4 + ((tag >> 2) & 0b111)
            width = 1
            high = (tag >> 5) << 8
        elif kind == 2:
            length = 1 + (tag >> 2)
            width = 2
            high = 0
        else:
            length = 1 + (tag >> 2)
            width = 4
            high = 0
        if at + width > size:
            raise SnappyError("snappy copy offset runs past the input")
        offset = high | int.from_bytes(data[at : at + width], "little")
        at += width
        if offset == 0 or offset > written:
            raise SnappyError("snappy copy offset is zero or before the start of the output")
        if written + length > declared:
            raise SnappyError("snappy copy runs past the declared length")
        start = written - offset
        if offset >= length:
            out[written : written + length] = out[start : start + length]
        else:
            for index in range(length):
                out[written + index] = out[start + index]
        written += length

    if written < declared:
        raise SnappyError("snappy block is shorter than its declared length")
    if at < size:
        raise SnappyError("snappy block has trailing bytes after the declared length")
    return bytes(out)
