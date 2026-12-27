"""The bytes of a snapshot's definitions section, written and read by hand.

The layout is written here a second time, with nothing taken from gregoreo, so an encoder
and a decoder that agree on another one fail. The section is the last of the body:

    NEWEST_END u64, the LSN of the newest removal, 0 before the first
    COUNT u32, then per definition in force, ascending by the check's name:
    LSN u64 (of its CheckDefined) | LENGTH u32 | the stored definition (bundle_bytes.py)

One definition a name, written before the snapshot, no two at one LSN. The newest end is
before the snapshot too, and at the LSN of no definition. What a definition replaced is no
longer in force, was ended by it and not by a removal, and by it alone: so the LSN it cites is
of no definition here, not the newest end, and cited by no other. Around it:
VERSION u8 | BODY_LENGTH u64 | BODY_CRC32 u32, then the body, the whole cut into payloads of
65,536 bytes. Every number is little-endian.
"""

import hashlib
import itertools
import json
import struct
import zlib
from typing import NamedTuple

from tests import bundle_bytes

VERSION = 11
PAYLOAD_SIZE = 65_536
LSN = 4096
"""The snapshot's, unless a test says another."""


def identity_of(definition: bytes) -> str:
    """The name in a sound definition, and the version its bytes have."""
    name: str = json.loads(definition)["name"]
    return f"{name}@{hashlib.sha256(definition).hexdigest()[:16]}"


def item(lsn: int, payload: bytes, *, length: int | None = None) -> bytes:
    """One definition; `length` says something else than the truth if given."""
    return struct.pack("<QI", lsn, len(payload) if length is None else length) + payload


def section(*items: bytes, count: int | None = None, newest_end: int = 0) -> bytes:
    """The section; `count` says something else than the truth if given."""
    said = len(items) if count is None else count
    return struct.pack("<QI", newest_end, said) + b"".join(items)


def body(definitions: bytes, lsn: int = LSN) -> bytes:
    """A snapshot's body that holds its LSN and `definitions`, the section's bytes; every
    section between is empty."""
    # Checks, times, decided, closed and owed; no scrapers' config; leaders, problems and
    # the manifest.
    return struct.pack("<q", lsn) + bytes(4 * 5 + 1 + 4 * 3) + definitions


def sealed(whole: bytes, version: int = VERSION) -> list[bytes]:
    """The snapshot's payloads with this body, its length and its CRC right."""
    stream = struct.pack("<BQI", version, len(whole), zlib.crc32(whole)) + whole
    return [stream[at : at + PAYLOAD_SIZE] for at in range(0, len(stream), PAYLOAD_SIZE)]


class Told(NamedTuple):
    """What a section says. A definition in force is its LSN, AT, its bytes, and the LSNs it
    cites."""

    newest_end: int
    definitions: dict[str, tuple[int, int, bytes, tuple[int, ...]]]


def told_by(data: bytes, lsn: int = LSN) -> Told | None:
    """What a section of these bytes says in a snapshot at `lsn`; None if it is none."""
    if len(data) < 12:
        return None
    newest_end, count = struct.unpack_from("<QI", data)
    found: list[tuple[str, tuple[int, int, bytes, tuple[int, ...]]]] = []
    at = 12
    for _ in range(count):
        if len(data) < at + 12:
            return None
        written, length = struct.unpack_from("<QI", data, at)
        payload = data[at + 12 : at + 12 + length]
        told = bundle_bytes.told_by_stored(written, payload)
        if len(payload) < length or told is None or written >= lsn:
            return None
        found.append((json.loads(told[1])["name"], (written, *told)))
        at += 12 + length
    names = [name for name, _ in found]
    if at != len(data) or any(a >= b for a, b in itertools.pairwise(names)):
        return None
    lsns = {written for _, (written, *_) in found}
    if len(lsns) != len(found) or (newest_end and (newest_end >= lsn or newest_end in lsns)):
        return None
    cited = [one for _, (*_, cites) in found for one in cites]
    if len(set(cited)) != len(cited) or lsns & set(cited) or (newest_end and newest_end in cited):
        return None
    return Told(newest_end, dict(found))
