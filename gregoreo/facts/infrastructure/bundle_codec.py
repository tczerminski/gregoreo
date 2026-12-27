"""The bytes of the facts of a bundle (docs/adr/0087): the payload of their BUNDLE record, and
the stored form of a definition, as the audit and a snapshot hold it.

The record:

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
back from it to the LSN cited, which lies before this record: a client learns a fact's LSN
from the answer to its bundle, so a fact that cites one of the same bundle is damage or a
mistake (docs/adr/0067). Options were this, or to accept an earlier fact of the record. This may
be loosened later and every log written still reads; the other could not be tightened. No count
of the distances is stored, the signature says it.

A record has one fact about an entity at most: about a check, by its name. Options were this, or
two that the lifecycle allows in their order. Then a removal and a definition of one check are a
redefinition that says it replaced nothing, and moves the newest end. And a bundle is judged as a
whole: two facts of one entity need an order among them, and an LSN not given yet to cite. This
too may be loosened later, and not tightened once logs hold such records. Cost: whoever wants
both writes two bundles.

The stored form of a definition (docs/adr/0085):

    SIGNATURE u8 | AT i64 | the LSN cited u64 for each role | DEFINITION (LENGTH u16, bytes)

It cites by LSN and not by a distance: its own LSN stands beside it there, and nobody who reads
it knows a record it lies in. Options were the record's fact as it is, whose distance each reader
would turn back into an LSN, or this. Cost: a definition has two layouts. A removal has no stored
form: a snapshot holds what is in force, and the audit's entry of a removal is its own.

In either form a definition is its canonical bytes, those hashed into the check's identity, so
the name and the version are not stored: a second copy could disagree with the first.
"""

import struct
from collections.abc import Iterator, Mapping, Sequence
from itertools import accumulate, islice

from gregoreo.facts.domain.bundle import BUNDLE_FACTS, Bundle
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
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import decode_str, encode_str

# The codes of the signatures' tags. Stored, so by hand and never by the order of a list.
REPORTED, REPLACING = 0, 1
_SIGNATURES: Mapping[tuple[Bundle.FactKind, int], Signature] = {
    (Bundle.FactKind.CHECK_DEFINED, REPORTED): CHECK_DEFINED_SIGNATURE,
    (Bundle.FactKind.CHECK_DEFINED, REPLACING): CHECK_DEFINED_REPLACING,
    (Bundle.FactKind.CHECK_REMOVED, REPORTED): CHECK_REMOVED_SIGNATURE,
}

_HEAD = struct.Struct("<qI")  # AT|COUNT
_FACT = struct.Struct("<BB")  # KIND|SIGNATURE
_U64 = struct.Struct("<Q")  # a distance, or an LSN cited
_LENGTH = struct.Struct("<H")  # of a definition
_STORED = struct.Struct("<Bq")  # SIGNATURE|AT, of the stored form


def encode_bundle(lsn: int, at: int, facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]]) -> bytes:
    """The payload of the record at `lsn` with these facts, each with the LSNs it cites.

    ValueError for what no record can say: no fact, a fact of another time than `at` (the
    record has one), LSNs that are no signature's roles, one that is not an LSN of the log
    before `lsn`, or two facts about one entity. TooLargeForTheLog, naming the first
    fact that does not fit."""

    about: set[tuple[str, str]] = set()  # the entities so far: kind and name

    def _fact(own: int, event: Bundle.Fact, cited: tuple[int, ...]) -> bytes:
        if isinstance(event, CheckDefined):
            kind = Bundle.FactKind.CHECK_DEFINED
            # Always fits its LENGTH: MAX_DEFINITION_BYTES is far below.
            body = _LENGTH.pack(len(event.definition)) + event.definition
        else:
            kind = Bundle.FactKind.CHECK_REMOVED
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
        entity = BUNDLE_FACTS[kind].entity, event.check
        if entity in about:
            raise ValueError(f"a bundle can't be encoded: two facts about {' '.join(entity)}")
        about.add(entity)
        return _FACT.pack(kind, code) + b"".join(_U64.pack(own - c) for c in cited) + body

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


def decode_bundle(lsn: int, payload: bytes) -> list[Recorded[Bundle.Fact]]:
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

    def _event(kind: int) -> Bundle.Fact:
        nonlocal pos
        if kind == Bundle.FactKind.CHECK_REMOVED:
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
    facts: list[Recorded[Bundle.Fact]] = []
    about: set[tuple[str, str]] = set()  # the entities so far: kind and name
    # Nothing is made from COUNT: one of 4 billion fails at the first fact that isn't there.
    for _ in range(count):
        own = lsn + HEADER_SIZE + pos
        kind, code = _take(_FACT)
        if kind not in BUNDLE_FACTS:
            raise WALCorrupted(f"bundle record with an unknown kind of fact {kind}")
        if (signature := _SIGNATURES.get((Bundle.FactKind(kind), code))) is None:
            raise WALCorrupted(
                f"bundle record with an unknown signature {code} of {Bundle.FactKind(kind).name}"
            )
        cited: list[int] = []
        for role in signature.roles:
            [back] = _take(_U64)
            if not 0 <= own - back < lsn:
                raise WALCorrupted(
                    f"bundle record whose fact at LSN {own} has a distance of {back} to "
                    f"`{role.name}`, which is no LSN of the log before this record"
                )
            cited.append(own - back)
        event = _event(kind)
        entity = BUNDLE_FACTS[Bundle.FactKind(kind)].entity, event.check
        if entity in about:
            raise WALCorrupted(f"bundle record with two facts about {' '.join(entity)}")
        about.add(entity)
        facts.append(Recorded(own, event, context=tuple(cited)))
    if pos != len(payload):
        raise WALCorrupted("bundle record that does not end where its last fact does")
    return facts


def fact_lsns(lsn: int, facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]]) -> Iterator[int]:
    """The LSN of each of these facts in the record at `lsn`, then the LSN where it ends.

    By the sizes, so that the writer can answer with them. Options were decoding the payload
    it wrote (each definition parsed again, about a third of a start's time with 8,000
    checks) or this. Cost: the layout of a fact is said here a second time."""
    sizes = (
        _FACT.size
        + _U64.size * len(cited)
        + (
            _LENGTH.size + len(event.definition)
            if isinstance(event, CheckDefined)
            else len(encode_str(event.check) + encode_str(event.version))
        )
        for event, cited in facts
    )
    return accumulate(sizes, initial=lsn + HEADER_SIZE + _HEAD.size)


def fits(facts: Sequence[tuple[Bundle.Fact, tuple[int, ...]]]) -> int | None:
    """The index of the first fact that has no room in one record after those before it; None
    if all have.

    Stops there: a start asks it of all it has left, for each record it fills, and sizing the
    rest each time would cost the square of their number."""
    ends = islice(fact_lsns(-HEADER_SIZE, facts), 1, None)  # as places in the payload
    return next((index for index, end in enumerate(ends) if end > MAX_PAYLOAD_SIZE), None)


def encode_stored(entry: Recorded[CheckDefined]) -> bytes:
    """The stored form of a definition. ValueError, before anything is written, for an AT past
    an i64, more than one LSN cited, and one that is not an earlier LSN of the log."""
    event, cited = entry.event, entry.context
    if len(cited) > 1 or any(not 0 <= one < entry.lsn for one in cited):
        raise ValueError(f"check defined can't be encoded: at LSN {entry.lsn}, citing {cited}")
    try:
        head = _STORED.pack(REPLACING if cited else REPORTED, event.at)
    except struct.error as error:
        raise ValueError(f"check defined can't be encoded: {error}") from None
    lsns = b"".join(map(_U64.pack, cited))
    return head + lsns + _LENGTH.pack(len(event.definition)) + event.definition


def decode_stored(lsn: int, stored: bytes) -> Recorded[CheckDefined]:
    """The definition at `lsn` that `encode_stored` wrote; ValueError for anything else."""
    if len(stored) < _STORED.size:
        raise ValueError("truncated check defined")
    code, at = _STORED.unpack_from(stored)
    if (signature := _SIGNATURES.get((Bundle.FactKind.CHECK_DEFINED, code))) is None:
        raise ValueError(f"check defined with an unknown signature {code}")
    rest = struct.Struct(f"<{len(signature.roles)}QH")  # the LSNs cited|LENGTH
    if len(stored) < _STORED.size + rest.size:
        raise ValueError("truncated check defined")
    *cited, length = rest.unpack_from(stored, _STORED.size)
    if any(one >= lsn for one in cited):
        raise ValueError(f"check defined at LSN {lsn} that cites {cited}, no earlier LSN")
    definition = stored[_STORED.size + rest.size :]
    if len(definition) != length:
        raise ValueError("check defined of the wrong size")
    try:
        return Recorded(lsn, CheckDefined.of(definition, at), context=tuple(cited))
    except InvalidDefinition as error:
        raise ValueError(f"check defined with no definition: {error}") from None


def check_definitions(snapshot: Snapshot) -> None:
    """ValueError unless the snapshot's definitions, its newest end and its alerts are what it
    can hold: each definition under its check's name, from a fact of its own before the snapshot;
    one of every check that has a section, in the version that has it; and the newest end before
    the snapshot too. The LSNs of the definitions, the newest end and the LSNs cited as replaced
    all differ: what was replaced is in force no more, and one fact ended it, no removal. Each
    alert is of a definition in force, decided at its LSN or later, and before the snapshot.

    The rule of the sections is all that holds the oldest snapshot retained, which nothing in
    the log contradicts. A deciding projection that is no `Check` has no section, and needs no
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
    # 0 is none: a log begins with its first segment's header, so nothing ended there.
    if (end := snapshot.newest_end) and (end >= snapshot.lsn or end in at):
        raise ValueError(f"a newest end at LSN {end}, after its snapshot or a definition's LSN")
    taken = at | {end} if end else at
    for defined in snapshot.definitions.values():
        for cited in defined.context:
            if cited in taken:
                raise ValueError(
                    f"{defined.event.identity} replaced a definition at LSN {cited}, which is "
                    "in force, was removed or was replaced by another"
                )
            taken.add(cited)
    since = {defined.event.identity: defined.lsn for defined in snapshot.definitions.values()}
    if undefined := snapshot.checks.keys() - since.keys():
        raise ValueError(f"no definition of {min(undefined)}, a check with a section")
    for identity, _, lsn, _ in snapshot.open_alerts.decided:
        if identity not in since:
            raise ValueError(f"an alert of {identity}, which is not in force")
        if not since[identity] <= lsn < snapshot.lsn:
            raise ValueError(
                f"an alert of {identity} decided at LSN {lsn}, not from its definition's "
                f"{since[identity]} up to its snapshot's {snapshot.lsn}"
            )
