"""The bytes of a BUNDLE record, and of a check's facts in the audit and in a snapshot,
written and read by hand, and damaged everywhere.

The layouts are written here a second time, with nothing taken from gregoreo, so an encoder
and a decoder that agree on another one fail. A record's payload:

    AT i64 | COUNT u32, at least 1 | COUNT facts, each:
    KIND u8 | SIGNATURE u8 | a distance u64 for each role of the signature | the content

    KIND 1, a definition: SIGNATURE 0 (reported, no role) or 1 (replacing: `replaced`);
        the content is DEFINITION (u16 length, bytes)
    KIND 2, a removal: SIGNATURE 0 (reported: `defined`); the content is CHECK, VERSION (str)

A record has at most one fact about an entity: about a check, by its name.

A fact's LSN is that of its first byte. A distance counts back from it to the LSN cited,
which lies before the fact's own record and never before the log's first byte. A str is its length as a u16 and its UTF-8
bytes. In a record of the log: CRC u32 | LENGTH u32 | LSN u64 | TYPE u8 | payload, the CRC
over the LSN, the type and the payload.

Outside the log a definition is stored as SIGNATURE u8 | AT i64 | the LSN cited u64 for each
role | DEFINITION: its own LSN stands beside it there, so what it cites is an LSN too and no
distance, below its own. The audit's entry of a removal is AT i64 | CHECK str | VERSION str; an
entry of the audit is SOURCE_LSN u64 | KIND u8 | LENGTH u32 | body. Every number is little-endian.
"""

import json
import struct
import zlib
from collections.abc import Iterator
from typing import NamedTuple

from tests.check_facts import AT
from tests.definition_reference import is_stored

BUNDLE = 31
"""The record's type in the log."""
CHECK_DEFINED_KIND = 14
CHECK_REMOVED_KIND = 1
"""The entries' kinds in the audit."""
UP_VERSION = "e1b2d5cd41b197ca"
FIRST = 17 + 12
"""How far into its record the first fact begins: the header, AT and COUNT."""


# --- a record of the log ------------------------------------------------------------------


def _str(value: str | bytes) -> bytes:
    raw = value.encode() if isinstance(value, str) else value
    return struct.pack("<H", len(raw)) + raw


def definition_of(
    definition: bytes, *back: int, signature: int | None = None, length: int | None = None
) -> bytes:
    """A definition in a record, replacing the one `back` bytes before it if given. The
    `signature` and the `length` say something else than the truth if given."""
    code = len(back) if signature is None else signature
    said = len(definition) if length is None else length
    cited = b"".join(struct.pack("<Q", one) for one in back)
    return struct.pack("<BB", 1, code) + cited + struct.pack("<H", said) + definition


def removal_of(
    *back: int,
    check: str | bytes = "up",
    version: str | bytes = UP_VERSION,
    signature: int = 0,
) -> bytes:
    """A removal in a record, of the definition `back` bytes before it; bytes for a string
    that is no UTF-8."""
    cited = b"".join(struct.pack("<Q", one) for one in back)
    return struct.pack("<BB", 2, signature) + cited + _str(check) + _str(version)


def payload_of(*facts: bytes, at: int = AT, count: int | None = None) -> bytes:
    """The payload of a record; `count` says something else than the truth if given."""
    return struct.pack("<qI", at, len(facts) if count is None else count) + b"".join(facts)


def record_of(lsn: int, payload: bytes, rtype: int = BUNDLE) -> bytes:
    """The whole record as it lies in a file, with the CRC of what it says."""
    covered = lsn.to_bytes(8, "little") + bytes([rtype])
    crc = zlib.crc32(covered + payload)
    return struct.pack("<II", crc, len(payload)) + covered + payload


class Told(NamedTuple):
    """A fact as a record says it."""

    lsn: int
    content: bytes | tuple[str, str]  # a definition, or what check in which version is removed
    cited: tuple[int, ...]


def _string(data: bytes, at: int) -> tuple[bytes, int] | None:
    """The bytes of the string at `at`, and where it ends."""
    end = at + 2 + int.from_bytes(data[at : at + 2], "little")
    return None if len(data) < at + 2 or len(data) < end else (data[at + 2 : end], end)


def _text(data: bytes, at: int) -> tuple[str, int] | None:
    if (found := _string(data, at)) is None:
        return None
    try:
        return found[0].decode(), found[1]
    except UnicodeDecodeError:
        return None


def name_of(content: bytes | tuple[str, str]) -> str:
    """The check that a definition or a removal is about."""
    name: str = json.loads(content)["name"] if isinstance(content, bytes) else content[0]
    return name


def told_by(lsn: int, payload: bytes) -> tuple[int, list[Told]] | None:
    """The AT and the facts of a record at `lsn`; None if it is no BUNDLE record."""
    count = int.from_bytes(payload[8:12], "little")
    if len(payload) < 12 or count == 0:
        return None
    facts: list[Told] = []
    at = 12
    while at < len(payload) and len(facts) < count:
        own, head = lsn + 17 + at, payload[at : at + 2]
        roles = {b"\1\0": 0, b"\1\1": 1, b"\2\0": 1}.get(head)
        if roles is None or len(payload) < at + 2 + 8 * roles:
            return None
        cited = tuple(
            own - int.from_bytes(payload[at + 2 : at + 10], "little") for _ in range(roles)
        )
        if any(not 0 <= one < lsn for one in cited):
            return None
        at += 2 + 8 * roles
        content: bytes | tuple[str, str]
        if head[0] == 1:
            if (found := _string(payload, at)) is None or not is_stored(found[0]):
                return None
            content, at = found
        else:
            if (name := _text(payload, at)) is None or (of := _text(payload, name[1])) is None:
                return None
            content, at = (name[0], of[0]), of[1]
        facts.append(Told(own, content, cited))
    if at != len(payload) or len(facts) != count:
        return None
    if len({name_of(fact.content) for fact in facts}) != count:
        return None
    return int.from_bytes(payload[:8], "little", signed=True), facts


# --- outside the log ----------------------------------------------------------------------


def stored_of(
    definition: bytes,
    at: int = AT,
    *cited: int,
    signature: int | None = None,
    length: int | None = None,
) -> bytes:
    """A stored definition, replacing the one at the LSN `cited` if given; `signature` and
    `length` say something else than the truth if given."""
    code = len(cited) if signature is None else signature
    said = len(definition) if length is None else length
    lsns = b"".join(struct.pack("<Q", one) for one in cited)
    return struct.pack("<Bq", code, at) + lsns + struct.pack("<H", said) + definition


def told_by_stored(lsn: int, stored: bytes) -> tuple[int, bytes, tuple[int, ...]] | None:
    """The AT, the definition and the LSNs cited that the stored bytes of a fact at `lsn`
    hold; None if they are no stored definition."""
    if stored[:1] not in (b"\0", b"\1"):
        return None
    start = 9 + 8 * stored[0]
    cited = (int.from_bytes(stored[9:17], "little"),) if stored[0] else ()
    if len(stored) < start + 2 or any(one >= lsn for one in cited):
        return None
    length, definition = int.from_bytes(stored[start : start + 2], "little"), stored[start + 2 :]
    if length != len(definition) or not is_stored(definition):
        return None
    return int.from_bytes(stored[1:9], "little", signed=True), definition, cited


def removal_body(
    check: str | bytes = "up", version: str | bytes = UP_VERSION, at: int = AT
) -> bytes:
    """The body of a removal's entry in the audit. Bytes for a string that is no UTF-8."""
    return struct.pack("<q", at) + _str(check) + _str(version)


def told_by_body(body: bytes) -> tuple[str, str, int] | None:
    """What the body of a removal's entry says: CHECK, VERSION, AT; None if it is none."""
    if len(body) < 8 or (name := _text(body, 8)) is None or (of := _text(body, name[1])) is None:
        return None
    if of[1] != len(body):
        return None
    return name[0], of[0], int.from_bytes(body[:8], "little", signed=True)


def entry_of(lsn: int, body: bytes, kind: int = CHECK_DEFINED_KIND) -> bytes:
    """An entry of the audit's stream."""
    return struct.pack("<QBI", lsn, kind, len(body)) + body


# --- damage -------------------------------------------------------------------------------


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
