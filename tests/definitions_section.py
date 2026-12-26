"""The bytes of a snapshot's definitions section, written and read by hand.

The layout is written here a second time, with nothing taken from gregoreo, so an encoder
and a decoder that agree on another one fail. The section is the last of the body:

    COUNT u32, then per definition in force, ascending by identity:
    LSN u64 (of its CHECK_DEFINED record) | LENGTH u32 | the record's payload

A definition is in force if the snapshot's config lists its identity, and its record was
written before the snapshot, no two at one LSN. Around it: VERSION u8 | BODY_LENGTH u64 | BODY_CRC32 u32, then
the body, the whole cut into payloads of 65,536 bytes. Every number is little-endian.
"""

import hashlib
import itertools
import json
import struct
import zlib
from collections.abc import Collection

from tests import check_defined_bytes
from tests.check_facts import AT

VERSION = 8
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


def section(*items: bytes, count: int | None = None) -> bytes:
    """The section; `count` says something else than the truth if given."""
    return struct.pack("<I", len(items) if count is None else count) + b"".join(items)


def body(listed: Collection[str] | None, definitions: bytes, lsn: int = LSN) -> bytes:
    """A snapshot's body that holds its LSN, a config that lists `listed` (None: there is no
    config) and `definitions`, the section's bytes; every section between is empty."""
    config = b"\0"
    if listed is not None:
        names = [identity.encode() for identity in sorted(listed)]
        config = b"\1" + bytes(2) + struct.pack("<qI", AT, len(names))
        config += b"".join(struct.pack("<H", len(name)) + name for name in names)
    # Checks, times, decided, closed and owed; no scrapers' config; leaders, problems and
    # the manifest.
    return struct.pack("<q", lsn) + config + bytes(4 * 5 + 1 + 4 * 3) + definitions


def sealed(whole: bytes, version: int = VERSION) -> list[bytes]:
    """The snapshot's payloads with this body, its length and its CRC right."""
    stream = struct.pack("<BQI", version, len(whole), zlib.crc32(whole)) + whole
    return [stream[at : at + PAYLOAD_SIZE] for at in range(0, len(stream), PAYLOAD_SIZE)]


def told_by(
    data: bytes, listed: Collection[str], lsn: int = LSN
) -> dict[str, tuple[int, int, bytes]] | None:
    """Identity -> (LSN, AT, definition), as a section of these bytes says in a snapshot at
    `lsn` whose config lists `listed`; None if it is no such section."""
    if len(data) < 4:
        return None
    found: list[tuple[str, tuple[int, int, bytes]]] = []
    at = 4
    for _ in range(int.from_bytes(data[:4], "little")):
        if len(data) < at + 12:
            return None
        written, length = struct.unpack_from("<QI", data, at)
        payload = data[at + 12 : at + 12 + length]
        told = check_defined_bytes.told_by(payload)
        if len(payload) < length or told is None or written >= lsn:
            return None
        found.append((identity_of(told[1]), (written, *told)))
        at += 12 + length
    identities = [identity for identity, _ in found]
    if at != len(data) or any(a >= b for a, b in itertools.pairwise(identities)):
        return None
    if len({written for _, (written, *_) in found}) < len(found):
        return None
    return dict(found) if set(identities) <= set(listed) else None
