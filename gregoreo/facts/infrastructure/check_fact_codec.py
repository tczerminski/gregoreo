"""A stored definition: a CheckDefined as the audit and a snapshot hold it (docs/adr/0085).

    SIGNATURE u8 (0, reported) | AT i64 | DEFINITION (LENGTH u16, bytes)

Little-endian, and exactly that: a byte more or less is damage, not a later version's field.
The log holds the same fact in the record of a bundle (bundle_codec.py), which has one AT for
all its facts.

The definition is its canonical bytes, those hashed into the check's identity, so the name
and the version are not stored: a second copy could disagree with the first.

What the definitions in a snapshot may be is asked here too (`check_definitions`).
"""

import struct

from gregoreo.facts.domain.checks.definition import (
    CheckDefined,
    InvalidDefinition,
)
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.wal import WALCorrupted

# The one signature a stored definition has. A definition that replaced another is stored with
# it too: what it cites is in the log alone, and this form has no place for it (docs/adr/0087).
REPORTED = 0

_HEAD = struct.Struct("<BqH")  # SIGNATURE|AT|LENGTH, then LENGTH bytes


def encode_check_defined(event: CheckDefined) -> bytes:
    """A stored definition; ValueError, before anything is written, for an AT past an i64.
    A definition always fits: MAX_DEFINITION_BYTES is under both LENGTH's limit and a record's."""
    try:
        head = _HEAD.pack(REPORTED, event.at, len(event.definition))
    except struct.error as error:
        raise ValueError(f"check defined can't be encoded: {error}") from None
    return head + event.definition


def decode_check_defined(payload: bytes) -> CheckDefined:
    """The fact `encode_check_defined` wrote; WALCorrupted for anything else."""
    if len(payload) < _HEAD.size:
        raise WALCorrupted("truncated check defined record")
    signature, at, length = _HEAD.unpack_from(payload)
    if signature != REPORTED:
        raise WALCorrupted(f"check defined record with an unknown signature {signature}")
    definition = payload[_HEAD.size :]
    if len(definition) != length:
        raise WALCorrupted("check defined record of the wrong size")
    try:
        return CheckDefined.of(definition, at)
    except InvalidDefinition as error:
        raise WALCorrupted(f"check defined record with no definition: {error}") from None


def check_definitions(snapshot: Snapshot) -> None:
    """ValueError unless the snapshot's definitions are what it can hold: each under its
    check's name, from a record of its own before it; and one of every check that has a
    section, in the version that has it.

    That last rule is all that holds the oldest snapshot retained, which nothing in the log
    contradicts. A deciding projection that is no `Check` has no section, and needs no
    definition. The encoder and the decoder both ask, so that what encodes decodes."""
    at: set[int] = set()
    for name, defined in snapshot.definitions.items():
        if name != defined.event.check:
            raise ValueError(f"a definition as {name}, not its own name")
        if defined.lsn >= snapshot.lsn:
            raise ValueError(f"a definition written after its snapshot, at LSN {defined.lsn}")
        if defined.lsn in at:
            raise ValueError(f"two definitions at LSN {defined.lsn}")
        at.add(defined.lsn)
    in_force = {defined.event.identity for defined in snapshot.definitions.values()}
    if undefined := snapshot.checks.keys() - in_force:
        raise ValueError(f"no definition of {min(undefined)}, a check with a section")
