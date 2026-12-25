"""The CHECK_DEFINED record: a check's definition as a fact of the log, and in the audit.

What it holds is written once and trusted for good, so the bytes are pinned by hand
(tests/check_facts.py, tests/check_defined_bytes.py) and the damage is swept, not drawn:
every cut, every bit and every byte inserted, at the level of the payload, of the whole
record with its CRC, of the audit's entry and of the files on a disk. A payload is read
back exactly or refused with WALCorrupted, and which of the two is told by a judge that
shares no code with the decoder (`told_by`).
"""

import dataclasses
import hashlib
import os
import shutil
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from gregoreo.facts.domain import ConfigApplied, DomainEvent, Recorded
from gregoreo.facts.infrastructure.audit_codec import (
    AuditKind,
    decode_body,
    decode_write,
    encode_write,
)
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted, encode_record, parse_records
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import audit_entries as ae
from tests.check_defined_bytes import (
    CHECK_DEFINED,
    CHECK_DEFINED_KIND,
    bits_flipped,
    bytes_inserted,
    cuts,
    entry_of,
    payload_of,
    record_of,
    told_by,
)
from tests.check_facts import (
    AT,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    ESCAPED_IDENTITY,
    EVERY_KEY,
    EVERY_KEY_IDENTITY,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_DEFINED,
    UP_IDENTITY,
)
from tests.definition_reference import is_stored
from tests.deliver_runs import tree
from tests.drawn_definitions import KEYS, SECOND_SPELLINGS, STRUCTURE, TOKENS, up_of_size, up_with
from tests.log_tools import segment_file
from tests.medium_tools import files

if TYPE_CHECKING:
    from gregoreo.facts.domain.checks.definition import CheckDefined

LSN = 4096
RECORD_SIZE = 173  # 17 of the header, 156 of the payload


def defined(definition: bytes = UP, at: int = AT) -> CheckDefined:
    from gregoreo.facts.domain.checks.definition import CheckDefined

    return CheckDefined.of(definition, at)


def encoded(fact: CheckDefined) -> bytes:
    from gregoreo.facts.infrastructure.check_fact_codec import encode_check_defined

    return encode_check_defined(fact)


# --- the fact --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("definition", "identity"),
    [
        (UP, UP_IDENTITY),
        (CPU_90, CPU_90_IDENTITY),
        (EVERY_KEY, EVERY_KEY_IDENTITY),
        (ESCAPED, ESCAPED_IDENTITY),
        (OTHER_SEMANTICS, OTHER_SEMANTICS_IDENTITY),
    ],
    ids=["up", "cpu_90", "every key", "escaped", "other semantics"],
)
def test_a_fact_is_named_by_its_definition(definition: bytes, identity: str) -> None:
    fact = defined(definition)
    assert fact.identity == identity
    assert (fact.check, fact.version) == tuple(identity.rsplit("@", 1))
    assert (fact.definition, fact.at) == (definition, AT)


@pytest.mark.parametrize(
    ("check", "version"),
    [
        ("down", "e1b2d5cd41b197ca"),
        ("up", "0" * 16),
        ("", "e1b2d5cd41b197ca"),
        ("up", ""),
        ("up", "E1B2D5CD41B197CA"),
        ("up", "e1b2d5cd41b197ca" + "0" * 48),
    ],
)
def test_a_fact_whose_name_is_not_its_definition_s_is_refused(check: str, version: str) -> None:
    from gregoreo.facts.domain.checks.definition import CheckDefined

    with pytest.raises(ValueError, match="up@e1b2d5cd41b197ca"):
        CheckDefined(check, version, UP, AT)
    with pytest.raises(ValueError, match="up@e1b2d5cd41b197ca"):
        dataclasses.replace(defined(), check=check, version=version)


def test_a_fact_of_other_semantics_whose_name_is_not_its_definition_s_is_refused() -> None:
    from gregoreo.facts.domain.checks.definition import CheckDefined

    for check, version in (("down", "f9d3c1cecf6ccd32"), ("up", "e1b2d5cd41b197ca")):
        with pytest.raises(ValueError, match="up@f9d3c1cecf6ccd32"):
            CheckDefined(check, version, OTHER_SEMANTICS, AT)


def test_a_fact_of_bytes_that_are_no_definition_is_refused() -> None:
    from gregoreo.facts.domain.checks.definition import CheckDefined, InvalidDefinition

    for bad in (up_with(semantics=b"0"), up_of_size(16_385), b"", *SECOND_SPELLINGS.values()):
        with pytest.raises(InvalidDefinition):
            CheckDefined.of(bad, AT)
        with pytest.raises(InvalidDefinition):
            CheckDefined("up", "e1b2d5cd41b197ca", bad, AT)


def test_a_fact_does_not_change() -> None:
    fact = defined()
    for field in dataclasses.fields(fact):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(fact, field.name, None)
    assert fact == defined()
    assert hash(fact) == hash(defined())
    assert fact != defined(at=AT + 1)


# --- the bytes -------------------------------------------------------------------------


def test_the_numbers_of_the_record_and_of_its_audit_entry() -> None:
    # Stored numbers: another one would change what a log already written means.
    assert RecordType(29) is RecordType.CHECK_DEFINED
    assert AuditKind(14) is AuditKind.CHECK_DEFINED
    assert (CHECK_DEFINED, CHECK_DEFINED_KIND) == (29, 14)


def test_the_record_of_a_definition_is_its_bytes() -> None:
    from gregoreo.facts.infrastructure.check_fact_codec import REPORTED, decode_check_defined

    fact = defined()
    assert len(UP_DEFINED) == 156
    assert REPORTED == UP_DEFINED[0] == 0
    assert encoded(fact) == UP_DEFINED
    back = decode_check_defined(UP_DEFINED)
    assert back == fact
    assert (back.check, back.version) == ("up", "e1b2d5cd41b197ca")
    assert (back.definition, back.at) == (UP, AT)
    assert list(decode_record(LSN, 29, UP_DEFINED)) == [Recorded(LSN, fact)]
    assert payload_of(UP) == UP_DEFINED  # and so does the writer of the other tests


def test_the_whole_record_is_its_bytes() -> None:
    # The CRC, 0xf01d96d2, was worked out with `crc32` over LSN, TYPE and the payload.
    header = bytes.fromhex("d2961df0 9c000000 0010000000000000 1d")
    record = encode_record(LSN, RecordType.CHECK_DEFINED, encoded(defined()))
    assert record == header + UP_DEFINED
    assert len(record) == RECORD_SIZE
    assert record_of(LSN, UP_DEFINED) == record


@pytest.mark.parametrize("at", [-(2**63), -1, 0, 1, 2**32, 2**63 - 1])
def test_every_time_an_i64_holds_is_kept(at: int) -> None:
    payload = payload_of(UP, at)
    assert encoded(defined(at=at)) == payload
    assert _held(payload)


@pytest.mark.parametrize("at", [-(2**63) - 1, 2**63])
def test_a_time_past_an_i64_is_refused_before_anything_is_written(at: int) -> None:
    fact = defined(at=at)
    with pytest.raises(ValueError, match="check defined can't be encoded"):
        encoded(fact)
    m = MemoryMedium()
    log = LogWriter(m)
    list(log.recover()[1])
    log.finish_recovery()
    before = files(m)
    with pytest.raises(ValueError, match="check defined can't be encoded"):
        log.append(fact)
    assert files(m) == before
    log.close()


@pytest.mark.parametrize(
    "definition",
    [
        CPU_90,
        EVERY_KEY,
        ESCAPED,
        OTHER_SEMANTICS,
        up_of_size(255),
        up_of_size(256),
        up_of_size(16_384),
        up_of_size(16_384).replace(b'"semantics":1', b'"semantics":2'),
    ],
)
def test_a_definition_of_any_size_is_kept(definition: bytes) -> None:
    # 255 and 256 are on either side of LENGTH's second byte, 16,384 is the most there is.
    payload = payload_of(definition)
    assert encoded(defined(definition)) == payload
    assert _held(payload)


# --- the payload, damaged --------------------------------------------------------------


def _held(payload: bytes) -> bool:
    """Whether the payload is read, which has to be what the judge says; WALCorrupted is
    the only refusal, and what is read encodes back to these bytes. Through each way in:
    the codec, a record of the log, an entry of the audit."""
    from gregoreo.facts.domain.audit import CheckDefinedEntry
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_defined

    def _in_the_log() -> DomainEvent:
        [recorded] = decode_record(LSN, CHECK_DEFINED, payload)
        assert recorded.lsn == LSN
        return recorded.event

    def _in_the_audit() -> DomainEvent:
        entry = decode_body(CHECK_DEFINED_KIND, payload, LSN)
        assert isinstance(entry, CheckDefinedEntry)
        assert entry.lsn == LSN
        return entry.defined

    ways: list[Callable[[], DomainEvent]] = [
        lambda: decode_check_defined(payload),
        _in_the_log,
        _in_the_audit,
    ]
    told = told_by(payload)
    for read in ways:
        try:
            fact = read()
        except WALCorrupted:
            assert told is None, payload
            continue
        assert told is not None, payload
        at, definition = told
        assert fact == defined(definition, at)
        assert encoded(defined(definition, at)) == payload
    return told is not None


def test_the_record_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _held(UP_DEFINED)
    assert not any([_held(cut) for cut in cuts(UP_DEFINED)])

    held = [_held(flipped) for flipped in bits_flipped(UP_DEFINED)]
    assert len(held) == 1_248
    assert not any(held[:8])  # SIGNATURE
    assert all(held[8:72])  # AT: every number is a time
    assert not any(held[72:88])  # LENGTH
    # In the definition a flip is mostly no JSON; the rest is another definition, whose
    # identity is another one ("up" is "uq" or "u0").
    assert any(held[88:])
    assert not all(held[88:])
    # The number of its semantics, 1, becomes 0, which is none, or 3, 5 or 9 (one bit each,
    # as the digits are 0x30 to 0x39), which is another number and still read.
    digit = 8 * (UP_DEFINED.index(b'"semantics":1') + len(b'"semantics":'))
    assert held[digit : digit + 8] == [False, True, True, True, False, False, False, False]


def test_a_record_of_other_semantics_cut_flipped_or_with_a_byte_inserted() -> None:
    payload = payload_of(OTHER_SEMANTICS)
    assert _held(payload)
    assert not any([_held(cut) for cut in cuts(payload)])
    flips = [_held(flipped) for flipped in bits_flipped(payload)]
    assert any(flips[88:])
    assert not all(flips[88:])
    longer = [
        _held(payload_of(OTHER_SEMANTICS[:at] + bytes([byte]) + OTHER_SEMANTICS[at:]))
        for at in range(len(OTHER_SEMANTICS) + 1)
        for byte in b"a1" + STRUCTURE
    ]
    assert any(longer)
    assert not all(longer)


def test_the_record_with_any_byte_inserted_anywhere() -> None:
    # Wherever the byte goes, LENGTH disagrees with what is there: behind LENGTH a byte too
    # many, in front of it another number moved into its place.
    assert not any([_held(longer) for longer in bytes_inserted(UP_DEFINED)])


def test_a_definition_with_a_byte_inserted_and_its_length_put_right() -> None:
    longer = [
        UP[:at] + bytes([byte]) + UP[at:] for at in range(len(UP) + 1) for byte in b"a1" + STRUCTURE
    ]
    held = [_held(payload_of(definition)) for definition in longer]
    assert held == [is_stored(definition) for definition in longer]
    assert any(held)  # "aup"
    assert not all(held)


def test_two_records_payloads_in_one_are_refused() -> None:
    assert not _held(UP_DEFINED + UP_DEFINED)


GREATEST = 2**1024 - 2**970 - 1
"""The greatest whole number a float holds, rounded: one more rounds to an infinity."""

NO_NUMBERS = (b"0", b"-1", b"true", b"1.0", b"2.0", b"1e+16", b'"2"', b"null", b"[2]")
"""What is no number of any semantics: they are whole and begin at 1."""

SPOILT = {
    **{
        f"semantics {token.decode()}": (payload_of(up_with(semantics=token)), "semantics")
        for token in NO_NUMBERS
    },
    "no semantics": (payload_of(up_with(semantics=None)), "semantics"),
    # Of the semantics implemented: exactly what `check_of` accepts.
    "a second spelling": (payload_of(up_with(threshold=b"5e-1")), "canonical"),
    "another type": (payload_of(up_with(type=b'"n_of_m"')), "type"),
    "an unknown key": (payload_of(up_with(zone=b"1")), "zone"),
    "16,385 bytes": (payload_of(up_of_size(16_385)), "16[,_]?384"),
    "no definition": (payload_of(b""), "definition"),
    # Of others: the name, the spelling and the limits.
    "semantics 2, no name": (payload_of(up_with(semantics=b"2", name=None)), "name"),
    "semantics 2, an empty name": (payload_of(up_with(semantics=b"2", name=b'""')), "name"),
    "semantics 2, a name of 256 bytes": (
        payload_of(up_with(semantics=b"2", name=b'"' + b"n" * 256 + b'"')),
        "name",
    ),
    "semantics 2, a name of 128 characters of 2 bytes": (
        payload_of(up_with(semantics=b"2", name=b'"' + rb"\u00e9" * 128 + b'"')),
        "name",
    ),
    **{
        f"semantics 2, the name {token.decode()}": (
            payload_of(up_with(semantics=b"2", name=token)),
            "name",
        )
        for token in (b"null", b"7", b'["up"]', b'{"up":1}')
    },
    "semantics 2, a space": (payload_of(up_with(semantics=b"2", max_gap=b" null")), "canonical"),
    "semantics 2, a newline after": (payload_of(up_with(semantics=b"2") + b"\n"), "canonical"),
    "semantics 2, 5e-1": (payload_of(up_with(semantics=b"2", threshold=b"5e-1")), "canonical"),
    "semantics 2, an escaped letter": (
        payload_of(up_with(semantics=b"2", name=rb'"\u0075p"')),
        "canonical",
    ),
    "semantics 2, a slash escaped": (
        payload_of(up_with(semantics=b"2", type=rb'"a\/b"')),
        "canonical",
    ),
    "semantics 2, keys out of order": (
        payload_of(b'{"semantics":2,"name":"up"}'),
        "canonical",
    ),
    "semantics 2, inner keys out of order": (
        payload_of(up_with(semantics=b"2", matcher=b'{"b":"","a":""}')),
        "canonical",
    ),
    "semantics 2, a key twice": (payload_of(b'{"name":"up","name":"up","semantics":2}'), "twice"),
    "semantics 2, the number twice": (
        payload_of(b'{"name":"up","semantics":2,"semantics":2}'),
        "twice",
    ),
    "semantics 2, a lone surrogate": (
        payload_of(up_with(semantics=b"2", type=rb'"\ud800"')),
        "surrogate",
    ),
    "semantics 2, NaN": (payload_of(up_with(semantics=b"2", threshold=b"NaN")), "NaN"),
    "semantics 2, 1e999": (payload_of(up_with(semantics=b"2", threshold=b"1e999")), "too large"),
    "semantics 2, 33 deep": (
        payload_of(up_with(semantics=b"2", matcher=b"[" * 32 + b"]" * 32)),
        "nested",
    ),
    "semantics 2, 5,000 deep": (
        payload_of(up_with(semantics=b"2", matcher=b"[" * 4_999 + b"]" * 4_999)),
        "nested",
    ),
    "semantics 2, 16,385 bytes": (
        payload_of(up_of_size(16_385).replace(b'"semantics":1', b'"semantics":2')),
        "16[,_]?384",
    ),
    "semantics 2, a whole number past the floats": (
        payload_of(up_with(semantics=b"2", threshold=b"%d" % (GREATEST + 1))),
        "too large",
    ),
    "semantics 2, a negative one": (
        payload_of(up_with(semantics=b"2", threshold=b"-%d" % (GREATEST + 1))),
        "too large",
    ),
    "semantics 2, 5,000 digits": (
        payload_of(up_with(semantics=b"2", matcher=b"[" + b"9" * 5_000 + b"]")),
        "too large",
    ),
    "semantics past the floats": (payload_of(up_with(semantics=b"1" + b"0" * 400)), "too large"),
    "semantics 2 in a list": (payload_of(b'[{"name":"up","semantics":2}]'), "object"),
    # A signature is a closed list, and 0 is the whole of it.
    "signature 1": (payload_of(UP, signature=1), "signature"),
    "signature 255": (payload_of(UP, signature=255), "signature"),
    "length 146": (payload_of(UP, length=146), "check defined"),
    "length 144": (payload_of(UP, length=144), "check defined"),
    "length 0": (payload_of(UP, length=0), "check defined"),
    "length 65,535": (payload_of(UP, length=65_535), "check defined"),
    "a byte after": (UP_DEFINED + b"\0", "check defined"),
    "empty": (b"", "check defined"),
}
"""Payloads that are no CHECK_DEFINED's, and what the refusal says."""


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_payload_is_refused_by_what_is_wrong(case: str) -> None:
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_defined

    payload, says = SPOILT[case]
    assert not _held(payload)
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        decode_check_defined(payload)


# --- of other semantics -----------------------------------------------------------------

LATER = {
    "the least there is": b'{"name":"up","semantics":2}',
    "unknown keys": OTHER_SEMANTICS,
    "the keys of semantics 1, another type": up_with(semantics=b"3", type=b'"n_of_m"'),
    "a name of 255 bytes": up_with(semantics=b"2", name=b'"' + b"n" * 255 + b'"'),
    "a name of 127 characters of 2 bytes": up_with(
        semantics=b"2", name=b'"' + rb"\u00e9" * 127 + b'"'
    ),
    "semantics past an i64": up_with(semantics=b"18446744073709551616"),
    "32 deep": up_with(semantics=b"2", matcher=b"[" * 31 + b"]" * 31),
    "what check_of refuses under 1": up_with(
        semantics=b"2", independent_by=b"[]", max_gap=b"0", name=b'"up"', threshold=b"90"
    ),
    # Read as they stand: what they mean is that semantics' to say.
    "booleans": up_with(semantics=b"2", debounce=b"true", matcher=b"[false,true]"),
    "a negative zero": up_with(semantics=b"2", threshold=b"-0.0"),
    "the greatest whole number a float holds": up_with(semantics=b"2", threshold=b"%d" % GREATEST),
    "the least": up_with(semantics=b"2", threshold=b"-%d" % GREATEST),
}
"""Definitions of semantics nobody here implements, each canonical."""


@pytest.mark.parametrize("case", LATER)
def test_a_definition_of_other_semantics_is_read_back(case: str) -> None:
    from gregoreo.facts.domain.checks.definition import InvalidDefinition, check_of

    definition = LATER[case]
    assert _held(payload_of(definition))
    fact = defined(definition)
    assert encoded(fact) == payload_of(definition)
    # Named by its bytes, as every definition is, and still no way in for it.
    assert fact.version == hashlib.sha256(definition).hexdigest()[:16]
    with pytest.raises(InvalidDefinition):
        check_of(definition)


@pytest.mark.parametrize("semantics", [b"1", b"2"])
def test_any_token_at_any_key_is_read_or_refused_as_the_judge_says(semantics: bytes) -> None:
    held = [
        _held(payload_of(up_with(**{"semantics": semantics, key: token})))
        for key in KEYS
        for token in TOKENS
    ]
    assert len(KEYS) < held.count(True) < len(held)


def test_what_was_written_under_1_is_read_when_2_is_implemented(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # A release that raises the number starts on the log of the one before it.
    from gregoreo.facts.domain.checks import check
    from gregoreo.facts.domain.checks.definition import InvalidDefinition, check_of
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_defined

    _written(tmp_path / "log", AFTER)
    before = defined()
    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", 2)
    with pytest.raises(InvalidDefinition, match="semantics"):
        check_of(UP)
    assert decode_check_defined(UP_DEFINED) == before == defined()
    assert (before.identity, encoded(defined())) == (UP_IDENTITY, UP_DEFINED)
    assert decode_write(entry_of(LSN, UP_DEFINED)) == [ae.defined(LSN)]
    assert _recovered(tmp_path / "log") == [before, AFTER]
    # The rules have changed sides: 2 is what `check_of` accepts, 1 is any canonical object.
    decode_check_defined(payload_of(up_with(semantics=b"2")))
    decode_check_defined(payload_of(up_with(zone=b"1")))
    with pytest.raises(WALCorrupted, match="unknown key"):
        decode_check_defined(payload_of(up_with(semantics=b"2", zone=b"1")))
    # What is no number is none of either: to Python, `true` is 1.
    for token in NO_NUMBERS:
        with pytest.raises(WALCorrupted, match="semantics"):
            decode_check_defined(payload_of(up_with(semantics=token)))
    with pytest.raises(WALCorrupted, match="canonical"):
        decode_check_defined(payload_of(up_with(threshold=b"5e-1")))


# --- the whole record, damaged ---------------------------------------------------------


@pytest.mark.parametrize("next_one", [b"", record_of(LSN + RECORD_SIZE, UP_DEFINED)])
def test_a_whole_record_with_any_damage_is_refused(next_one: bytes) -> None:
    # Alone, and with a record after it: what a file closed for writing holds. There the
    # CRC and the LSN leave no damage that is read as a fact, not even one in AT.
    record = encode_record(LSN, RecordType.CHECK_DEFINED, encoded(defined()))
    whole = parse_records(record + next_one, LSN)
    assert whole[0] == (LSN, 29, UP_DEFINED)
    assert len(whole) == 1 + bool(next_one)

    def _damaged() -> Iterator[bytes]:
        yield from (cut for cut in cuts(record) if cut + next_one)
        yield from bits_flipped(record)
        yield from bytes_inserted(record)

    count = 0
    for damaged in _damaged():
        with pytest.raises(WALCorrupted):
            parse_records(damaged + next_one, LSN)
        count += 1
    assert count == 172 + bool(next_one) + 1_384 + 174 * 256


# --- the entry of the audit, damaged ---------------------------------------------------


def _audited(payload: bytes) -> bool:
    """Whether an AUDIT record's payload (FLAG, then the stream) is read by the audit's
    scanner: WALCorrupted is its only refusal, and what is read encodes back."""
    try:
        entries = AuditScanner().feed(0, RecordType.AUDIT, payload)
    except WALCorrupted:
        return False
    assert payload[:1] == b"\0", "a write that goes on, of less than a full record"
    assert encode_write(entries) == payload[1:]
    return True


def test_an_audit_entry_is_its_bytes() -> None:
    from gregoreo.facts.domain.audit import CheckDefinedEntry

    literal = bytes.fromhex("0010000000000000 0e 9c000000") + UP_DEFINED
    assert encode_write([CheckDefinedEntry(LSN, defined())]) == literal
    assert decode_write(literal) == [CheckDefinedEntry(LSN, defined())]
    assert entry_of(LSN, UP_DEFINED) == literal


def test_an_audit_entry_cut_anywhere_or_with_any_bit_flipped() -> None:
    defined()
    record = b"\0" + entry_of(LSN, UP_DEFINED)
    assert len(record) == 170
    assert _audited(record)
    assert not any([_audited(cut) for cut in cuts(record)])

    held = [_audited(flipped) for flipped in bits_flipped(record)]
    assert len(held) == 1_360
    assert not any(held[:8])  # FLAG
    assert all(held[8:72])  # SOURCE_LSN: every number is one
    assert not any(held[72:112])  # KIND: no other kind's body; LENGTH
    body = [told_by(flipped) is not None for flipped in bits_flipped(UP_DEFINED)]
    assert held[112:] == body


def test_an_audit_entry_with_any_byte_inserted_anywhere() -> None:
    defined()
    assert not any(
        [_audited(longer) for longer in bytes_inserted(b"\0" + entry_of(LSN, UP_DEFINED))]
    )


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_payload_in_a_sound_audit_entry_is_refused(case: str) -> None:
    defined()
    payload, says = SPOILT[case]
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        decode_write(entry_of(LSN, payload))


# --- a log on a disk, damaged ----------------------------------------------------------

AFTER = ConfigApplied("", (UP_IDENTITY,), AT)


def _written(directory: Path, *after: ConfigApplied) -> list[int]:
    """A log with `UP`'s definition and what comes after it, whole on the disk; their LSNs."""
    fact = defined()
    directory.mkdir()
    medium = DiskMedium(directory, base_of)
    log = LogWriter(medium)
    list(log.recover()[1])
    log.finish_recovery()
    lsns = [recorded.lsn for recorded in log.append(fact)]
    lsns += [recorded.lsn for each in after for recorded in log.append(each)]
    log.close()
    medium.close()
    return lsns


def _recovered(directory: Path) -> list[DomainEvent]:
    """The facts a start finds, its repairs made."""
    medium = DiskMedium(directory, base_of)
    log = LogWriter(medium)
    try:
        facts = [recorded.event for recorded in log.recover()[1]]
        log.finish_recovery()
    finally:
        log.close()
        medium.close()
    return facts


def _active(directory: Path) -> Path:
    return directory / segment_file(0)


def test_a_definition_on_the_disk_is_its_record(tmp_path: Path) -> None:
    [at] = _written(tmp_path / "log")
    held = _active(tmp_path / "log").read_bytes()
    assert held[at:] == record_of(at, UP_DEFINED)
    assert _recovered(tmp_path / "log") == [defined()]


def test_a_log_with_a_definition_of_other_semantics_starts(tmp_path: Path) -> None:
    [at] = _written(tmp_path / "log")
    active = _active(tmp_path / "log")
    active.write_bytes(active.read_bytes()[:at] + record_of(at, payload_of(OTHER_SEMANTICS)))
    before = tree(tmp_path / "log")
    assert _recovered(tmp_path / "log") == [defined(OTHER_SEMANTICS)]
    assert tree(tmp_path / "log") == before


def test_a_definition_cut_at_any_byte_of_its_write_is_whole_or_not_there(tmp_path: Path) -> None:
    [at] = _written(tmp_path / "log")
    for end in range(RECORD_SIZE + 1):
        copy = tmp_path / f"{end}"
        shutil.copytree(tmp_path / "log", copy)
        os.truncate(_active(copy), at + end)
        whole = end == RECORD_SIZE
        assert _recovered(copy) == ([defined()] if whole else []), end
        # The torn tail is gone, and a start after the repair finds what this one did.
        assert _active(copy).stat().st_size == at + RECORD_SIZE * whole
        assert _recovered(copy) == ([defined()] if whole else []), end
        shutil.rmtree(copy)


def test_a_definition_damaged_at_any_byte_with_a_fact_after_it_refuses_the_log(
    tmp_path: Path,
) -> None:
    # No torn tail: a whole record comes after it, so something that was durable is gone.
    [at, after] = _written(tmp_path / "log", AFTER)
    assert after == at + RECORD_SIZE
    assert _recovered(tmp_path / "log") == [defined(), AFTER]
    active = _active(tmp_path / "log")
    sound = active.read_bytes()
    for place in range(RECORD_SIZE):
        damaged = bytearray(sound)
        damaged[at + place] ^= 1 << place % 8
        active.write_bytes(damaged)
        before = tree(tmp_path / "log")
        with pytest.raises(WALCorrupted):
            _recovered(tmp_path / "log")
        assert tree(tmp_path / "log") == before, place


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_payload_under_a_right_crc_refuses_the_log(tmp_path: Path, case: str) -> None:
    # The last record of the log, where a wrong CRC would be a torn tail and be cut. This
    # one was written whole, by something that writes another format: never cut, never read.
    [at] = _written(tmp_path / "log")
    payload, says = SPOILT[case]
    active = _active(tmp_path / "log")
    active.write_bytes(active.read_bytes()[:at] + record_of(at, payload))
    before = tree(tmp_path / "log")
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        _recovered(tmp_path / "log")
    assert tree(tmp_path / "log") == before
