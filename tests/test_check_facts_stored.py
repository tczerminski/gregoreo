"""A check's two facts, and what is stored of them outside the log: a definition in the audit
and in a snapshot, and a removal's entry in the audit.

What they hold is written once and trusted for good, so the bytes are pinned by hand
(tests/check_facts.py, tests/bundle_bytes.py) and the damage is swept, not drawn: every cut,
every bit and every byte inserted, at the level of the stored bytes and of the audit's entry.
They are read back exactly or refused with WALCorrupted, and which of the two is told by a
judge that shares no code with the decoder. The facts in the log are in
tests/test_bundle_record.py.
"""

import dataclasses
import hashlib
from collections.abc import Callable
from typing import TYPE_CHECKING

import pytest

from gregoreo.facts.domain import DomainEvent
from gregoreo.facts.infrastructure.audit_codec import (
    AuditKind,
    decode_body,
    decode_write,
    encode_write,
)
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.wal import WALCorrupted
from tests import audit_entries as ae
from tests.bundle_bytes import (
    CHECK_DEFINED_KIND,
    CHECK_REMOVED_KIND,
    UP_VERSION,
    bits_flipped,
    bytes_inserted,
    cuts,
    entry_of,
    removal_body,
    stored_of,
    told_by_body,
    told_by_stored,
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
    UP_REMOVED_ENTRY,
)
from tests.definition_faults import LATER, NO_DEFINITIONS, NO_NUMBERS
from tests.definition_reference import is_stored
from tests.drawn_definitions import KEYS, SECOND_SPELLINGS, STRUCTURE, TOKENS, up_of_size, up_with

if TYPE_CHECKING:
    from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

LSN = 4096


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


def test_the_numbers_of_the_audit_entries() -> None:
    # Stored numbers: another one would change what a log already written means.
    assert AuditKind(14) is AuditKind.CHECK_DEFINED
    assert AuditKind(1) is AuditKind.CHECK_REMOVED
    assert (CHECK_DEFINED_KIND, CHECK_REMOVED_KIND) == (14, 1)


def test_a_stored_definition_is_its_bytes() -> None:
    from gregoreo.facts.infrastructure.check_fact_codec import REPORTED, decode_check_defined

    fact = defined()
    assert len(UP_DEFINED) == 156
    assert REPORTED == UP_DEFINED[0] == 0
    assert encoded(fact) == UP_DEFINED
    back = decode_check_defined(UP_DEFINED)
    assert back == fact
    assert (back.check, back.version) == ("up", "e1b2d5cd41b197ca")
    assert (back.definition, back.at) == (UP, AT)
    assert stored_of(UP) == UP_DEFINED  # and so does the writer of the other tests


@pytest.mark.parametrize("at", [-(2**63), -1, 0, 1, 2**32, 2**63 - 1])
def test_every_time_an_i64_holds_is_kept(at: int) -> None:
    payload = stored_of(UP, at)
    assert encoded(defined(at=at)) == payload
    assert _held(payload)


@pytest.mark.parametrize("at", [-(2**63) - 1, 2**63])
def test_the_encoder_refuses_a_time_past_an_i64(at: int) -> None:
    fact = defined(at=at)
    with pytest.raises(ValueError, match="check defined can't be encoded"):
        encoded(fact)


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
    payload = stored_of(definition)
    assert encoded(defined(definition)) == payload
    assert _held(payload)


# --- the stored bytes, damaged -----------------------------------------------------------


def _held(payload: bytes) -> bool:
    """Whether the payload is read, which has to be what the judge says; WALCorrupted is
    the only refusal, and what is read encodes back to these bytes. Through each way in:
    the codec and an entry of the audit."""
    from gregoreo.facts.domain.audit import CheckDefinedEntry
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_defined

    def _in_the_audit() -> DomainEvent:
        entry = decode_body(CHECK_DEFINED_KIND, payload, LSN)
        assert isinstance(entry, CheckDefinedEntry)
        assert entry.lsn == LSN
        return entry.defined

    ways: list[Callable[[], DomainEvent]] = [
        lambda: decode_check_defined(payload),
        _in_the_audit,
    ]
    told = told_by_stored(payload)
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


def test_a_stored_definition_cut_anywhere_or_with_any_bit_flipped() -> None:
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


def test_one_of_other_semantics_cut_flipped_or_with_a_byte_inserted() -> None:
    payload = stored_of(OTHER_SEMANTICS)
    assert _held(payload)
    assert not any([_held(cut) for cut in cuts(payload)])
    flips = [_held(flipped) for flipped in bits_flipped(payload)]
    assert any(flips[88:])
    assert not all(flips[88:])
    longer = [
        _held(stored_of(OTHER_SEMANTICS[:at] + bytes([byte]) + OTHER_SEMANTICS[at:]))
        for at in range(len(OTHER_SEMANTICS) + 1)
        for byte in b"a1" + STRUCTURE
    ]
    assert any(longer)
    assert not all(longer)


def test_a_stored_definition_with_any_byte_inserted_anywhere() -> None:
    # Wherever the byte goes, LENGTH disagrees with what is there: behind LENGTH a byte too
    # many, in front of it another number moved into its place.
    assert not any([_held(longer) for longer in bytes_inserted(UP_DEFINED)])


def test_a_definition_with_a_byte_inserted_and_its_length_put_right() -> None:
    longer = [
        UP[:at] + bytes([byte]) + UP[at:] for at in range(len(UP) + 1) for byte in b"a1" + STRUCTURE
    ]
    held = [_held(stored_of(definition)) for definition in longer]
    assert held == [is_stored(definition) for definition in longer]
    assert any(held)  # "aup"
    assert not all(held)


def test_two_stored_definitions_in_one_are_refused() -> None:
    assert not _held(UP_DEFINED + UP_DEFINED)


SPOILT = {
    **{case: (stored_of(bad), says) for case, (bad, says) in NO_DEFINITIONS.items()},
    # A signature is a closed list, and 0 is the whole of it.
    "signature 1": (stored_of(UP, signature=1), "signature"),
    "signature 255": (stored_of(UP, signature=255), "signature"),
    "length 146": (stored_of(UP, length=146), "check defined"),
    "length 144": (stored_of(UP, length=144), "check defined"),
    "length 0": (stored_of(UP, length=0), "check defined"),
    "length 65,535": (stored_of(UP, length=65_535), "check defined"),
    "a byte after": (UP_DEFINED + b"\0", "check defined"),
    "empty": (b"", "check defined"),
}
"""What is no stored definition, and what the refusal says."""


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_payload_is_refused_by_what_is_wrong(case: str) -> None:
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_defined

    payload, says = SPOILT[case]
    assert not _held(payload)
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        decode_check_defined(payload)


# --- of other semantics -----------------------------------------------------------------


@pytest.mark.parametrize("case", LATER)
def test_a_definition_of_other_semantics_is_read_back(case: str) -> None:
    from gregoreo.facts.domain.checks.definition import InvalidDefinition, check_of

    definition = LATER[case]
    assert _held(stored_of(definition))
    fact = defined(definition)
    assert encoded(fact) == stored_of(definition)
    # Named by its bytes, as every definition is, and still no way in for it.
    assert fact.version == hashlib.sha256(definition).hexdigest()[:16]
    with pytest.raises(InvalidDefinition):
        check_of(definition)


@pytest.mark.parametrize("semantics", [b"1", b"2"])
def test_any_token_at_any_key_is_read_or_refused_as_the_judge_says(semantics: bytes) -> None:
    held = [
        _held(stored_of(up_with(**{"semantics": semantics, key: token})))
        for key in KEYS
        for token in TOKENS
    ]
    assert len(KEYS) < held.count(True) < len(held)


def test_what_was_written_under_1_is_read_when_2_is_implemented(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A release that raises the number starts on the log of the one before it.
    from gregoreo.facts.domain.checks import check
    from gregoreo.facts.domain.checks.definition import InvalidDefinition, check_of
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_defined

    before = defined()
    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", 2)
    with pytest.raises(InvalidDefinition, match="semantics"):
        check_of(UP)
    assert decode_check_defined(UP_DEFINED) == before == defined()
    assert (before.identity, encoded(defined())) == (UP_IDENTITY, UP_DEFINED)
    assert decode_write(entry_of(LSN, UP_DEFINED)) == [ae.defined(LSN)]
    # The rules have changed sides: 2 is what `check_of` accepts, 1 is any canonical object.
    decode_check_defined(stored_of(up_with(semantics=b"2")))
    decode_check_defined(stored_of(up_with(zone=b"1")))
    with pytest.raises(WALCorrupted, match="unknown key"):
        decode_check_defined(stored_of(up_with(semantics=b"2", zone=b"1")))
    # What is no number is none of either: to Python, `true` is 1.
    for token in NO_NUMBERS:
        with pytest.raises(WALCorrupted, match="semantics"):
            decode_check_defined(stored_of(up_with(semantics=token)))
    with pytest.raises(WALCorrupted, match="canonical"):
        decode_check_defined(stored_of(up_with(threshold=b"5e-1")))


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
    body = [told_by_stored(flipped) is not None for flipped in bits_flipped(UP_DEFINED)]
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


# --- a removal -------------------------------------------------------------------------


def removed(at: int = AT) -> CheckRemoved:
    from gregoreo.facts.domain.checks.definition import CheckRemoved

    return CheckRemoved("up", UP_VERSION, at)


def test_a_removal_does_not_change() -> None:
    fact = removed()
    for field in dataclasses.fields(fact):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(fact, field.name, None)
    assert fact == removed()
    assert hash(fact) == hash(removed())
    assert fact != removed(at=AT + 1)


def _removal_held(body: bytes) -> bool:
    """Whether a body is read as a removal's, which has to be what the judge says."""
    from gregoreo.facts.domain.audit import CheckRemovedEntry

    told = told_by_body(body)
    try:
        entry = decode_body(CHECK_REMOVED_KIND, body, LSN)
    except WALCorrupted:
        assert told is None, body
        return False
    assert told is not None, body
    assert entry == CheckRemovedEntry(LSN, *told)
    assert encode_write([entry]) == entry_of(LSN, body, CHECK_REMOVED_KIND)
    return True


def test_a_removal_s_audit_entry_is_its_bytes() -> None:
    from gregoreo.facts.domain.audit import CheckRemovedEntry

    entry = CheckRemovedEntry(LSN, "up", UP_VERSION, AT)
    assert (entry.check, entry.version, entry.at) == ("up", UP_VERSION, AT)
    literal = bytes.fromhex("0010000000000000 01 1e000000") + UP_REMOVED_ENTRY
    assert len(UP_REMOVED_ENTRY) == 30
    assert encode_write([entry]) == literal
    assert decode_write(literal) == [entry]
    assert removal_body() == UP_REMOVED_ENTRY


def test_a_removal_s_body_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _removal_held(UP_REMOVED_ENTRY)
    assert not any([_removal_held(cut) for cut in cuts(UP_REMOVED_ENTRY)])
    held = [_removal_held(flipped) for flipped in bits_flipped(UP_REMOVED_ENTRY)]
    assert all(held[:64])  # AT: every number is a time
    # In a string a flip is another name, and no UTF-8 where it sets the highest bit.
    in_a_byte = [True] * 7 + [False]
    assert not any(held[64:80])  # CHECK's LENGTH
    assert held[80:96] == in_a_byte * 2
    assert not any(held[96:112])  # VERSION's LENGTH
    assert held[112:] == in_a_byte * 16


def test_a_removal_s_body_with_any_byte_inserted_anywhere() -> None:
    held = [_removal_held(longer) for longer in bytes_inserted(UP_REMOVED_ENTRY)]
    assert not any(held[-256:])


def test_an_entry_of_the_format_before_is_not_read_as_this_one() -> None:
    # CHECK and VERSION with no time: what a reader that skipped the format's number meets.
    assert not _removal_held(UP_REMOVED_ENTRY[8:])
