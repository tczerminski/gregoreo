"""The bytes of a CHECK_REMOVED record and of its audit entry, written and read by hand.

The layout is written here a second time, with nothing taken from gregoreo, so an encoder
and a decoder that agree on another one fail. A record's payload:

    SIGNATURE u8 (0, reported) | DEFINED u64 | AT i64 | CHECK str | VERSION str

where DEFINED is the distance back to the record of the definition removed, never 0, and a
str is its length as a u16 and its UTF-8 bytes. The body of the audit's entry, whose cause
is not repeated there:

    AT i64 | CHECK str | VERSION str

Every number is little-endian. The record and the entry around them are those of
tests/check_defined_bytes.py.
"""

import struct
from typing import NamedTuple

from tests.check_facts import AT

CHECK_REMOVED = 30
"""The record's type in the log."""
CHECK_REMOVED_KIND = 1
"""The entry's kind in the audit."""
VERSION = "e1b2d5cd41b197ca"


class Told(NamedTuple):
    check: str
    version: str
    at: int
    back: int


def _str(value: str | bytes) -> bytes:
    raw = value.encode() if isinstance(value, str) else value
    return struct.pack("<H", len(raw)) + raw


def body_of(check: str | bytes = "up", version: str | bytes = VERSION, at: int = AT) -> bytes:
    """The audit entry's body. Bytes for a string that is no UTF-8."""
    return struct.pack("<q", at) + _str(check) + _str(version)


def payload_of(
    back: int,
    check: str | bytes = "up",
    version: str | bytes = VERSION,
    at: int = AT,
    *,
    signature: int = 0,
) -> bytes:
    """The record's payload; what no writer may write included."""
    return struct.pack("<BQ", signature, back) + body_of(check, version, at)


def _strings(data: bytes) -> tuple[str, str] | None:
    """The two strings `data` is, and nothing after them."""
    found = []
    for _ in range(2):
        size = int.from_bytes(data[:2], "little")
        if len(data) < 2 + size or len(data) < 2:
            return None
        try:
            found.append(data[2 : 2 + size].decode())
        except UnicodeDecodeError:
            return None
        data = data[2 + size :]
    return None if data else (found[0], found[1])


def told_by(payload: bytes) -> Told | None:
    """What a payload says; None if it is no CHECK_REMOVED payload."""
    if len(payload) < 17 or payload[0] != 0 or payload[1:9] == bytes(8):
        return None
    if (strings := _strings(payload[17:])) is None:
        return None
    at = int.from_bytes(payload[9:17], "little", signed=True)
    return Told(*strings, at, int.from_bytes(payload[1:9], "little"))


def told_by_body(body: bytes) -> tuple[str, str, int] | None:
    """What the body of an audit entry says: CHECK, VERSION, AT; None if it is none."""
    if len(body) < 8 or (strings := _strings(body[8:])) is None:
        return None
    return *strings, int.from_bytes(body[:8], "little", signed=True)
