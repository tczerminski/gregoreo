"""The payloads of the two facts of a check's life: its definition, as the log and the audit
hold it (docs/adr/0085), and its removal, as the log does (docs/adr/0086).

    CHECK_DEFINED: SIGNATURE u8 (0, reported) | AT i64 | DEFINITION (LENGTH u16, bytes)
    CHECK_REMOVED: SIGNATURE u8 (0, reported) | DEFINED u64 | AT i64 | CHECK str | VERSION str

Little-endian. A str is its LENGTH as a u16 and its UTF-8 bytes. What a payload holds is
exactly that: a byte more or less is damage, not a later version's field.

The definition is its canonical bytes, those hashed into the check's identity, so the name
and the version are not stored: a second copy could disagree with the first.

DEFINED is the one role of a removal's cause, `defined`: how many bytes back the record of
the definition it ends begins, never 0 (docs/adr/0067). So a removal that causes itself, or
is caused by what comes after it, has no bytes.

A module of its own, not a part of event_log.py: the audit's codec writes a definition's
payload, and event_log.py is past the size a module may have. A snapshot holds it too, and
what its definitions may be is asked here (`check_definitions`).
"""

import struct

from gregoreo.facts.domain.checks.definition import (
    CHECK_REMOVED_SIGNATURE,
    DEFINED,
    CheckDefined,
    CheckRemoved,
    InvalidDefinition,
)
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.facts.infrastructure.wire import decode_str, encode_str

# The code of the tag `reported`, the one signature either fact's cause may have
# (CHECK_DEFINED_SIGNATURE, CHECK_REMOVED_SIGNATURE; docs/adr/0067): somebody defined the
# check, or removed it, and no earlier fact made them. Stored though there is one, so that a
# second one is a code an older reader refuses, never a cause it does not see.
REPORTED = 0

_HEAD = struct.Struct("<BqH")  # SIGNATURE|AT|LENGTH, then LENGTH bytes
_REMOVED_HEAD = struct.Struct("<BQq")  # SIGNATURE|DEFINED|AT, then CHECK and VERSION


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


def encode_check_removed(event: CheckRemoved, defined_back: int) -> bytes:
    """A CHECK_REMOVED payload whose definition begins `defined_back` bytes before it;
    ValueError, before anything is written, for a distance or a time no field holds, and for
    a string too long for its LENGTH."""
    if defined_back < 1:
        raise ValueError(f"check removed can't be encoded: a distance of {defined_back}")
    try:
        head = _REMOVED_HEAD.pack(REPORTED, defined_back, event.at)
    except struct.error as error:
        raise ValueError(f"check removed can't be encoded: {error}") from None
    return head + encode_str(event.check) + encode_str(event.version)


def decode_check_removed(payload: bytes) -> tuple[CheckRemoved, int]:
    """The fact and the distance `encode_check_removed` wrote; WALCorrupted for anything else."""
    if len(payload) < _REMOVED_HEAD.size:
        raise WALCorrupted("truncated check removed record")
    signature, defined_back, at = _REMOVED_HEAD.unpack_from(payload)
    if signature != REPORTED:
        raise WALCorrupted(f"check removed record with an unknown signature {signature}")
    if defined_back == 0:
        raise WALCorrupted(
            f"check removed record that cites itself: a distance of 0 to `{DEFINED.name}`"
        )
    check, pos = decode_str(payload, _REMOVED_HEAD.size)
    version, pos = decode_str(payload, pos)
    if pos != len(payload):
        raise WALCorrupted("trailing bytes in check removed record")
    return CheckRemoved(check, version, at), defined_back


def encode_check_removed_at(lsn: int, event: CheckRemoved, context: tuple[int, ...]) -> bytes:
    """The payload of a removal written at `lsn` that cites the facts at `context`;
    ValueError unless that is one LSN of the log, before `lsn`."""
    roles = CHECK_REMOVED_SIGNATURE.role_names
    if len(context) != len(roles) or min(context) < 0:
        raise ValueError(f"check removed can't be encoded: it cites {roles}, not {context}")
    [defined] = context
    return encode_check_removed(event, lsn - defined)


def decode_check_removed_at(lsn: int, payload: bytes) -> Recorded[CheckRemoved]:
    """The removal recorded at `lsn`, its definition cited by LSN. WALCorrupted for a distance
    that reaches past the log's first byte too: no log ever held that definition, so it is
    damage, and must not pass for one that retention deleted."""
    event, defined_back = decode_check_removed(payload)
    if defined_back > lsn:
        raise WALCorrupted(
            f"check removed record at LSN {lsn} with a distance of {defined_back}, "
            "past the log's start"
        )
    return Recorded(lsn, event, context=(lsn - defined_back,))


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
