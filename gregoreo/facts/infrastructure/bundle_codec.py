"""The payload of a BUNDLE record: the facts of a bundle, in one record (docs/adr/0087).

    AT i64 | COUNT u32, from 1 | COUNT facts, each:
    KIND u8 | SIGNATURE u8 | a distance u64 for each role of the signature | the content

    CHECK_DEFINED (1): SIGNATURE 0 (reported) or 1 (replacing: `replaced`);
        the content is DEFINITION (LENGTH u16, bytes)
    CHECK_REMOVED (2): SIGNATURE 0 (reported: `defined`); the content is CHECK str, VERSION str

Little-endian. A str is its LENGTH as a u16 and its UTF-8 bytes. A payload holds exactly that:
a byte more or less is damage, not a later version's field.

One record because a bundle must be whole after a crash too, and a record is: it has one CRC,
and a torn one is cut. Options were a record per fact and one that closes them, which knows no
limit of size, but each reader of the log must then know what an unfinished bundle is. Cost:
a bundle is at most a record, MAX_PAYLOAD_SIZE bytes.

A fact's LSN is that of its first byte, as an entry's in an EVENTS record. A distance counts
back from it to the LSN cited, which lies before this record: whoever reports a fact learns its
LSN from the answer to its bundle, so a fact that cites one of the same bundle is damage or a
mistake (docs/adr/0067). Options were this, or to accept an earlier fact of the record. This may
be loosened later and every log written still reads; the other could not be tightened. No count
of the distances is stored, the signature says it.
"""

import struct
from collections.abc import Iterator, Mapping, Sequence
from itertools import accumulate

from gregoreo.facts.domain.bundle import REPORTED_KINDS, FactKind, ReportedEvent
from gregoreo.facts.domain.checks.definition import (
    CHECK_DEFINED_REPLACING,
    CHECK_DEFINED_SIGNATURE,
    CHECK_REMOVED_SIGNATURE,
    CheckDefined,
    CheckRemoved,
    InvalidDefinition,
    Signature,
)
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.series import TooLargeForTheLog
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import decode_str, encode_str

# The codes of the signatures' tags. Stored, so by hand and never by the order of a list.
REPORTED, REPLACING = 0, 1
_SIGNATURES: Mapping[tuple[FactKind, int], Signature] = {
    (FactKind.CHECK_DEFINED, REPORTED): CHECK_DEFINED_SIGNATURE,
    (FactKind.CHECK_DEFINED, REPLACING): CHECK_DEFINED_REPLACING,
    (FactKind.CHECK_REMOVED, REPORTED): CHECK_REMOVED_SIGNATURE,
}

_HEAD = struct.Struct("<qI")  # AT|COUNT
_FACT = struct.Struct("<BB")  # KIND|SIGNATURE
_DISTANCE = struct.Struct("<Q")
_LENGTH = struct.Struct("<H")  # of a definition


def encode_bundle(
    lsn: int, at: int, facts: Sequence[tuple[ReportedEvent, tuple[int, ...]]]
) -> bytes:
    """The payload of the record at `lsn` with these facts, each with the LSNs it cites.

    ValueError for what no record can say: no fact, a fact of another time than `at` (the
    record has one), LSNs that are no signature's roles, or one that is not an LSN of the log
    before `lsn`. TooLargeForTheLog, naming the first fact that does not fit."""

    def _fact(own: int, event: ReportedEvent, cited: tuple[int, ...]) -> bytes:
        if isinstance(event, CheckDefined):
            kind = FactKind.CHECK_DEFINED
            # Always fits its LENGTH: MAX_DEFINITION_BYTES is far below.
            body = _LENGTH.pack(len(event.definition)) + event.definition
        else:
            kind = FactKind.CHECK_REMOVED
            body = encode_str(event.check) + encode_str(event.version)
        # A kind's signatures differ in how many roles they have, so the LSNs say which it is.
        code = next(
            (c for (k, c), s in _SIGNATURES.items() if k is kind and len(s.roles) == len(cited)),
            None,
        )
        if code is None or event.at != at or any(not 0 <= one < lsn for one in cited):
            raise ValueError(
                f"{event.identity} can't be encoded at LSN {own}, in a record of {at}: "
                f"written at {event.at}, citing {cited}"
            )
        return _FACT.pack(kind, code) + b"".join(_DISTANCE.pack(own - c) for c in cited) + body

    if not facts:
        raise ValueError("a bundle can't be encoded: it has no fact")
    if (over := fits(facts)) is not None:
        raise TooLargeForTheLog(
            f"WAL - fact {over + 1} of a bundle does not fit its record of {MAX_PAYLOAD_SIZE} bytes"
        )
    try:
        return _HEAD.pack(at, len(facts)) + b"".join(
            _fact(own, event, cited)
            for own, (event, cited) in zip(fact_lsns(lsn, facts), facts, strict=False)
        )
    except struct.error as error:  # a time past an i64, a distance past a u64
        raise ValueError(f"a bundle can't be encoded: {error}") from None


def decode_bundle(lsn: int, payload: bytes) -> list[Recorded[ReportedEvent]]:
    """The facts of the record at `lsn`, each at its own LSN; WALCorrupted for anything
    `encode_bundle` does not write. That includes a distance into the record itself, and one
    past the log's first byte: no log ever held what that cites, so it must not pass for a
    fact that retention deleted."""
    pos = 0

    def _take(layout: struct.Struct) -> tuple[int, ...]:
        nonlocal pos
        if pos + layout.size > len(payload):
            raise WALCorrupted("truncated bundle record")
        values = layout.unpack_from(payload, pos)
        pos += layout.size
        return values

    def _event(kind: int) -> ReportedEvent:
        nonlocal pos
        if kind == FactKind.CHECK_REMOVED:
            check, pos = decode_str(payload, pos)
            version, pos = decode_str(payload, pos)
            return CheckRemoved(check, version, at)
        [length] = _take(_LENGTH)
        start, pos = pos, pos + length
        # Not asked whether `length` bytes are there: `pos` is then past the end, which the
        # next field, or the end of the record, refuses.
        try:
            return CheckDefined.of(payload[start:pos], at)
        except InvalidDefinition as error:
            raise WALCorrupted(f"bundle record with no definition: {error}") from None

    at, count = _take(_HEAD)
    if count == 0:
        raise WALCorrupted("bundle record of no fact")
    facts: list[Recorded[ReportedEvent]] = []
    # Nothing is made from COUNT: one of 4 billion fails at the first fact that isn't there.
    for _ in range(count):
        own = lsn + HEADER_SIZE + pos
        kind, code = _take(_FACT)
        if kind not in REPORTED_KINDS:
            raise WALCorrupted(f"bundle record with an unknown kind of fact {kind}")
        if (signature := _SIGNATURES.get((FactKind(kind), code))) is None:
            raise WALCorrupted(
                f"bundle record with an unknown signature {code} of {FactKind(kind).name}"
            )
        cited: list[int] = []
        for role in signature.roles:
            [back] = _take(_DISTANCE)
            if not 0 <= own - back < lsn:
                raise WALCorrupted(
                    f"bundle record whose fact at LSN {own} has a distance of {back} to "
                    f"`{role.name}`, which is no LSN of the log before this record"
                )
            cited.append(own - back)
        facts.append(Recorded(own, _event(kind), context=tuple(cited)))
    if pos != len(payload):
        raise WALCorrupted("bundle record that does not end where its last fact does")
    return facts


def fact_lsns(lsn: int, facts: Sequence[tuple[ReportedEvent, tuple[int, ...]]]) -> Iterator[int]:
    """The LSN of each of these facts in the record at `lsn`, then the LSN where it ends.

    By the sizes, so that the writer can answer with them. Options were decoding the payload
    it wrote (each definition parsed again, about a third of a start's time with 8,000
    checks) or this. Cost: the layout of a fact is said here a second time."""
    sizes = (
        _FACT.size
        + _DISTANCE.size * len(cited)
        + (
            _LENGTH.size + len(event.definition)
            if isinstance(event, CheckDefined)
            else len(encode_str(event.check) + encode_str(event.version))
        )
        for event, cited in facts
    )
    return accumulate(sizes, initial=lsn + HEADER_SIZE + _HEAD.size)


def fits(facts: Sequence[tuple[ReportedEvent, tuple[int, ...]]]) -> int | None:
    """The index of the first fact that has no room in one record after those before it; None
    if all have."""
    _, *ends = fact_lsns(-HEADER_SIZE, facts)  # as places in the payload
    return next((index for index, end in enumerate(ends) if end > MAX_PAYLOAD_SIZE), None)
