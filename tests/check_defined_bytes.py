"""The bytes of a CHECK_DEFINED record, written and read by hand, and damaged everywhere.

The layout is written here a second time, with nothing taken from gregoreo, so an encoder
and a decoder that agree on another one fail. A record's payload:

    SIGNATURE u8 (0, reported) | AT i64 | DEFINITION (u16 length, bytes)

in a record of the log: CRC u32 | LENGTH u32 | LSN u64 | TYPE u8 | payload, the CRC over
the LSN, the type and the payload; and in an entry of the audit: SOURCE_LSN u64 | KIND u8 |
LENGTH u32 | payload. Every number is little-endian.
"""

import struct
import zlib
from collections.abc import Iterator

from tests.check_facts import AT
from tests.definition_reference import is_stored

CHECK_DEFINED = 29
"""The record's type in the log."""
CHECK_DEFINED_KIND = 14
"""The entry's kind in the audit."""


def payload_of(
    definition: bytes, at: int = AT, *, signature: int = 0, length: int | None = None
) -> bytes:
    """The payload; `signature` and `length` say something else than the truth if given."""
    said = len(definition) if length is None else length
    return struct.pack("<BqH", signature, at, said) + definition


def told_by(payload: bytes) -> tuple[int, bytes] | None:
    """The AT and the definition a payload holds; None if it is no CHECK_DEFINED payload.

    `Undecided` as `is_stored` raises it."""
    if len(payload) < 11 or payload[0] != 0:
        return None
    definition = payload[11:]
    if int.from_bytes(payload[9:11], "little") != len(definition):
        return None
    if not is_stored(definition):
        return None
    return int.from_bytes(payload[1:9], "little", signed=True), definition


def record_of(lsn: int, payload: bytes, rtype: int = CHECK_DEFINED) -> bytes:
    """The whole record as it lies in a file, with the CRC of what it says."""
    covered = lsn.to_bytes(8, "little") + bytes([rtype])
    crc = zlib.crc32(covered + payload)
    return struct.pack("<II", crc, len(payload)) + covered + payload


def entry_of(lsn: int, payload: bytes, kind: int = CHECK_DEFINED_KIND) -> bytes:
    """An entry of the audit's stream."""
    return struct.pack("<QBI", lsn, kind, len(payload)) + payload


def cuts(data: bytes) -> Iterator[bytes]:
    """`data` cut at every byte: each leading part of it, the empty one included."""
    return (data[:end] for end in range(len(data)))


def bits_flipped(data: bytes) -> Iterator[bytes]:
    """`data` with each one of its bits flipped."""
    for at, byte in enumerate(data):
        for bit in range(8):
            yield data[:at] + bytes([byte ^ 1 << bit]) + data[at + 1 :]


def bytes_inserted(data: bytes) -> Iterator[bytes]:
    """`data` with one byte more: each of the 256, at each place, the end included."""
    for at in range(len(data) + 1):
        for byte in range(256):
            yield data[:at] + bytes([byte]) + data[at:]
