"""The CHECK_DEFINED payload: a check's definition as the log and the audit hold it
(docs/adr/0085).

    SIGNATURE u8 (0, reported) | AT i64 | DEFINITION (LENGTH u16, bytes)

Little-endian. The definition is its canonical bytes, those hashed into the check's
identity, so the name and the version are not stored: a second copy could disagree with
the first. What follows LENGTH must be exactly that long: the record is one definition, and
a byte more or less is damage, not a later version's field.

A module of its own, not a part of event_log.py: the audit's codec writes the same payload,
and event_log.py is past the size a module may have. A snapshot holds it too, and what its
definitions may be is asked here (`check_definitions`).
"""

import struct

from gregoreo.facts.domain.checks.definition import CheckDefined, InvalidDefinition
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.wal import WALCorrupted

# The one signature a definition's cause may have (docs/adr/0067): somebody defined the
# check, and no earlier fact made them. Stored though there is one, so that a second one is
# a code an older reader refuses, never a cause it does not see.
REPORTED = 0

_HEAD = struct.Struct("<BqH")  # SIGNATURE|AT|LENGTH, then LENGTH bytes


def encode_check_defined(event: CheckDefined) -> bytes:
    """A CHECK_DEFINED payload; ValueError, before anything is written, for an AT past an i64.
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
    """ValueError unless the snapshot's definitions are what it can hold: each under its own
    identity, of a check its config lists, from a record of its own before it; and one of
    every check the config lists that has a section.

    That last rule is all that holds the oldest snapshot retained, which nothing in the log
    contradicts. A deciding projection that is no `Check` has no section, and needs no
    definition. The encoder and the decoder both ask, so that what encodes decodes."""
    listed = frozenset(() if snapshot.config is None else snapshot.config.identities)
    at: set[int] = set()
    for identity, defined in snapshot.definitions.items():
        if identity != defined.event.identity or identity not in listed:
            raise ValueError(f"a definition as {identity}, not its own or not in the config")
        if defined.lsn >= snapshot.lsn:
            raise ValueError(f"a definition written after its snapshot, at LSN {defined.lsn}")
        if defined.lsn in at:
            raise ValueError(f"two definitions at LSN {defined.lsn}")
        at.add(defined.lsn)
    if undefined := listed & snapshot.checks.keys() - snapshot.definitions.keys():
        raise ValueError(f"no definition of {min(undefined)}, a check the config lists")
