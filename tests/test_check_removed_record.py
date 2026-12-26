"""The CHECK_REMOVED record: a check's removal as a fact of the log, and in the audit.

It is the first fact with a cause that lies in another record: the definition it removes,
named by a distance back (docs/adr/0067). So the bytes are pinned by hand and their damage
is swept as a definition's is (tests/test_check_defined_record.py), and the reference has
refusals of its own, at three levels: the payload alone (a distance of 0, a signature
nobody knows, a role too few or too many), the write (a cause that is not earlier), and the
log (a reference that lands on anything but the start of a definition of that identity).

What a reading has not read it cannot look up. There a removal is no error: a start reads
the newest segments alone, and `verify`, which reads every one retained, says that a
definition is beyond retention (tests/test_verify.py).
"""

import dataclasses
import os
import shutil
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest

from gregoreo.facts.domain import Delivered, DeliveryRestored, DomainEvent, Recorded
from gregoreo.facts.infrastructure.audit_codec import (
    AuditKind,
    decode_body,
    decode_write,
    encode_write,
)
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted, encode_record, parse_records
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import audit_entries as ae
from tests.check_defined_bytes import bits_flipped, bytes_inserted, cuts, entry_of, record_of
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_90,
    CPU_90_IDENTITY,
    UP,
    UP_IDENTITY,
    UP_REMOVED,
    UP_REMOVED_ENTRY,
)
from tests.check_removed_bytes import (
    CHECK_REMOVED,
    CHECK_REMOVED_KIND,
    VERSION,
    body_of,
    payload_of,
    told_by,
    told_by_body,
)
from tests.definitions_in_force import defined
from tests.deliver_runs import tree
from tests.log_tools import recovered, refused_as_found, segment_file, verify_refuses
from tests.medium_tools import append_record, files

if TYPE_CHECKING:
    from gregoreo.facts.domain.checks.definition import CheckRemoved

LSN = 4096
RECORD_SIZE = 56  # 17 of the header, 39 of the payload
DEFINITION_SIZE = 173  # the record of `UP`'s definition: 17 and 156


def removed(check: str = "up", version: str = VERSION, at: int = AT) -> CheckRemoved:
    from gregoreo.facts.domain.checks.definition import CheckRemoved

    return CheckRemoved(check, version, at)


def encoded(fact: CheckRemoved, back: int) -> bytes:
    from gregoreo.facts.infrastructure.check_fact_codec import encode_check_removed

    return encode_check_removed(fact, back)


# --- the fact and its bytes ------------------------------------------------------------


def test_a_removal_does_not_change() -> None:
    fact = removed()
    for field in dataclasses.fields(fact):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(fact, field.name, None)
    assert fact == removed()
    assert hash(fact) == hash(removed())
    assert fact != removed(at=AT + 1)


def test_the_numbers_of_the_record_and_of_its_audit_entry() -> None:
    # Stored numbers: another one would change what a log already written means.
    assert RecordType(30) is RecordType.CHECK_REMOVED
    assert AuditKind(1) is AuditKind.CHECK_REMOVED
    assert (CHECK_REMOVED, CHECK_REMOVED_KIND) == (30, 1)


def test_the_record_of_a_removal_is_its_bytes() -> None:
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_removed

    assert len(UP_REMOVED) == 39
    assert encoded(removed(), 300) == UP_REMOVED
    assert decode_check_removed(UP_REMOVED) == (removed(), 300)
    assert payload_of(300) == UP_REMOVED  # and so does the writer of the other tests
    # In the log the distance is an LSN, and it is context: no fact in this record caused it.
    [recorded] = decode_record(LSN, 30, UP_REMOVED)
    assert recorded == Recorded(LSN, removed(), context=(LSN - 300,))
    assert recorded.cause is None


def test_the_whole_record_is_its_bytes() -> None:
    # The CRC, 0x78c9322a, was worked out with `crc32` over LSN, TYPE and the payload.
    header = bytes.fromhex("2a32c978 27000000 0010000000000000 1e")
    record = encode_record(LSN, RecordType.CHECK_REMOVED, encoded(removed(), 300))
    assert record == header + UP_REMOVED
    assert len(record) == RECORD_SIZE
    assert record_of(LSN, UP_REMOVED, CHECK_REMOVED) == record


@pytest.mark.parametrize("back", [1, 255, 256, 2**32 - 1, 2**32, 2**63, 2**64 - 1])
def test_every_distance_a_u64_holds_is_kept(back: int) -> None:
    # Past 4 GiB too: a check lives longer than that much of the log.
    assert encoded(removed(), back) == payload_of(back)
    assert _held(payload_of(back))


@pytest.mark.parametrize("at", [-(2**63), -1, 0, 1, 2**32, 2**63 - 1])
def test_every_time_an_i64_holds_is_kept(at: int) -> None:
    assert encoded(removed(at=at), 300) == payload_of(300, at=at)
    assert _held(payload_of(300, at=at))


def test_a_name_and_a_version_of_any_length_are_kept_whole() -> None:
    # 255 and 256 are on either side of a LENGTH's second byte; a name may have 255 bytes
    # and a version as many in a check that no `Check` made.
    for check in ("a", "\u00e9" * 127, "n" * 255, "n" * 256):
        for version in ("v", VERSION, "0" * 64, "v" * 256):
            payload = payload_of(300, check, version)
            assert encoded(removed(check, version), 300) == payload
            assert _held(payload)


@pytest.mark.parametrize("back", [0, -1, -(2**64), 2**64])
def test_the_encoder_refuses_a_distance_that_is_none(back: int) -> None:
    # 0 would be a removal that caused itself, less would name what comes after it.
    fact = removed()
    with pytest.raises(ValueError, match="check removed can't be encoded"):
        encoded(fact, back)


@pytest.mark.parametrize("at", [-(2**63) - 1, 2**63])
def test_the_encoder_refuses_a_time_past_an_i64(at: int) -> None:
    fact = removed(at=at)
    with pytest.raises(ValueError, match="check removed can't be encoded"):
        encoded(fact, 300)


@pytest.mark.parametrize("fact", [("n" * 65_536, VERSION), ("up", "v" * 65_536)])
def test_the_encoder_refuses_a_string_no_length_can_say(fact: tuple[str, str]) -> None:
    too_long = removed(*fact)
    with pytest.raises(ValueError, match="too long"):
        encoded(too_long, 300)


# --- the payload, damaged --------------------------------------------------------------


def _held(payload: bytes) -> bool:
    """Whether the payload is read, which has to be what the judge says; WALCorrupted is
    the only refusal, and what is read encodes back to these bytes. Through the codec, and
    as a record far enough into a log for any distance."""
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_removed

    def _in_the_log() -> tuple[DomainEvent, int]:
        [recorded] = decode_record(2**64, CHECK_REMOVED, payload)
        assert (recorded.lsn, recorded.cause) == (2**64, None)
        [definition] = recorded.context
        return recorded.event, 2**64 - definition

    ways: list[Callable[[], tuple[DomainEvent, int]]] = [
        lambda: decode_check_removed(payload),
        _in_the_log,
    ]
    told = told_by(payload)
    for read in ways:
        try:
            found = read()
        except WALCorrupted:
            assert told is None, payload
            continue
        assert told is not None, payload
        fact = removed(told.check, told.version, told.at)
        assert found == (fact, told.back)
        assert encoded(fact, told.back) == payload
    return told is not None


def test_the_record_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _held(UP_REMOVED)
    assert not any([_held(cut) for cut in cuts(UP_REMOVED)])

    held = [_held(flipped) for flipped in bits_flipped(UP_REMOVED)]
    assert len(held) == 312
    assert not any(held[:8])  # SIGNATURE
    # DEFINED: 300 has four bits, so no single flip makes it 0. AT: every number is a time.
    assert all(held[8:136])
    assert not any(held[136:152])  # CHECK's LENGTH
    # In a string a flip is another name, and no UTF-8 where it sets the highest bit. That it
    # is not the name of what was defined is for the log to say.
    in_a_byte = [True] * 7 + [False]
    assert held[152:168] == in_a_byte * 2
    assert not any(held[168:184])  # VERSION's LENGTH
    assert held[184:] == in_a_byte * 16


def test_a_distance_of_one_bit_flipped_to_none_is_refused() -> None:
    assert _held(payload_of(4))
    held = [_held(flipped) for flipped in bits_flipped(payload_of(4))]
    assert [at for at in range(8, 72) if not held[at]] == [8 + 2]


def test_the_record_with_any_byte_inserted_anywhere() -> None:
    # Nearly everywhere a LENGTH then disagrees with what is there; the judge says where
    # not, and there it is another fact, read exactly.
    held = [_held(longer) for longer in bytes_inserted(UP_REMOVED)]
    assert len(held) == 40 * 256
    assert not any(held[:256])  # before SIGNATURE: 0 moves into DEFINED, what follows is off
    assert not any(held[-256:])  # after the end


SPOILT = {
    "a distance of 0": (payload_of(0), "distance"),
    # A signature is a closed list, and 0 is the whole of it.
    "signature 1": (payload_of(300, signature=1), "signature"),
    "signature 255": (payload_of(300, signature=255), "signature"),
    # The signature fixes how many roles there are, with no count to disagree: a role less
    # or more moves every field after it.
    "a role too few": (UP_REMOVED[:1] + UP_REMOVED[9:], ""),
    "a role too many": (UP_REMOVED[:9] + UP_REMOVED[1:], ""),
    "a byte after": (UP_REMOVED + b"\0", ""),
    "a removal twice": (UP_REMOVED + UP_REMOVED, ""),
    "a name longer than the payload": (UP_REMOVED[:17] + b"\xff\xff" + UP_REMOVED[19:], ""),
    "a name of no UTF-8": (payload_of(300, b"\xff\xfe"), ""),
    "a lone surrogate": (payload_of(300, b"\xed\xa0\x80"), ""),
    "a version of no UTF-8": (payload_of(300, version=b"\xff" * 16), ""),
    "empty": (b"", ""),
}
"""Payloads that are no CHECK_REMOVED's, and what the refusal says."""


def test_a_role_too_few_is_31_bytes_and_one_too_many_47() -> None:
    assert len(SPOILT["a role too few"][0]) == 31
    assert len(SPOILT["a role too many"][0]) == 47


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_payload_is_refused_by_what_is_wrong(case: str) -> None:
    from gregoreo.facts.infrastructure.check_fact_codec import decode_check_removed

    payload, says = SPOILT[case]
    assert not _held(payload)
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        decode_check_removed(payload)


def test_a_definition_before_the_log_begins_is_refused() -> None:
    # No log holds an LSN below 0, so this is damage, whatever retention deleted: called
    # beyond retention, it would pass `verify`.
    fact = removed()
    assert list(decode_record(300, CHECK_REMOVED, UP_REMOVED)) == [
        Recorded(300, fact, context=(0,))
    ]
    for lsn in (299, 0):
        with pytest.raises(WALCorrupted, match="distance"):
            list(decode_record(lsn, CHECK_REMOVED, UP_REMOVED))


# --- the whole record, damaged ---------------------------------------------------------


@pytest.mark.parametrize("next_one", [b"", record_of(LSN + RECORD_SIZE, UP_REMOVED, CHECK_REMOVED)])
def test_a_whole_record_with_any_damage_is_refused(next_one: bytes) -> None:
    # Alone, and with a record after it. The CRC and the LSN leave no damage that is read as
    # a fact: not in AT, and not in DEFINED, where any number would do.
    record = encode_record(LSN, RecordType.CHECK_REMOVED, encoded(removed(), 300))
    whole = parse_records(record + next_one, LSN)
    assert whole[0] == (LSN, 30, UP_REMOVED)

    def _damaged() -> Iterator[bytes]:
        yield from (cut for cut in cuts(record) if cut + next_one)
        yield from bits_flipped(record)
        yield from bytes_inserted(record)

    count = 0
    for damaged in _damaged():
        with pytest.raises(WALCorrupted):
            parse_records(damaged + next_one, LSN)
        count += 1
    assert count == 55 + bool(next_one) + 448 + 57 * 256


# --- the entry of the audit ------------------------------------------------------------


def _audited(body: bytes) -> bool:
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


def test_an_audit_entry_is_its_bytes() -> None:
    from gregoreo.facts.domain.audit import CheckRemovedEntry

    entry = CheckRemovedEntry(LSN, "up", VERSION, AT)
    assert (entry.check, entry.version, entry.at) == ("up", VERSION, AT)
    literal = bytes.fromhex("0010000000000000 01 1e000000") + UP_REMOVED_ENTRY
    assert len(UP_REMOVED_ENTRY) == 30
    assert encode_write([entry]) == literal
    assert decode_write(literal) == [entry]
    assert body_of() == UP_REMOVED_ENTRY


def test_an_audit_entry_s_body_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _audited(UP_REMOVED_ENTRY)
    assert not any([_audited(cut) for cut in cuts(UP_REMOVED_ENTRY)])
    held = [_audited(flipped) for flipped in bits_flipped(UP_REMOVED_ENTRY)]
    assert all(held[:64])  # AT: every number is a time
    assert held[64:] == [_held(flipped) for flipped in bits_flipped(UP_REMOVED)][136:]


def test_an_audit_entry_s_body_with_any_byte_inserted_anywhere() -> None:
    held = [_audited(longer) for longer in bytes_inserted(UP_REMOVED_ENTRY)]
    assert not any(held[-256:])


def test_an_entry_of_the_format_before_is_not_read_as_this_one() -> None:
    # CHECK and VERSION with no time: what a reader that skipped the format's number meets.
    assert not _audited(UP_REMOVED_ENTRY[8:])


# --- the log: written ------------------------------------------------------------------


class Facts(NamedTuple):
    """The LSNs of the facts in `_log`, and where it ends."""

    cpu: int
    delivered: int
    up: int
    restored: int
    end: int


def _log() -> tuple[MemoryMedium, Facts]:
    """A log of one segment: two definitions with a delivery between them, and a fact that is
    no check's."""
    m = MemoryMedium()
    log = recovered(m)
    told = Delivered((ae.delivery(1),))
    [cpu] = log.append(defined(CPU_90))
    [delivered] = log.append(told)
    [up] = log.append(defined(UP))
    [restored] = log.append(DeliveryRestored(AT))
    end = m.size(segment_file(0))
    log.close()
    return m, Facts(cpu.lsn, delivered.lsn, up.lsn, restored.lsn, end)


def _read(m: MemoryMedium, *, full_read: bool = False) -> list[Recorded[Any]]:
    from tests.stores import locked_reader

    log = LogWriter(m, new_reader=locked_reader(full_read=full_read))
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def test_a_removal_is_written_with_the_distance_to_its_definition() -> None:
    m, at = _log()
    log = recovered(m)
    fact = removed()
    [recorded] = log.append(fact, context=(at.up,))
    log.close()
    assert recorded == Recorded(at.end, fact, context=(at.up,))
    assert m.content(segment_file(0))[-1] == (at.end, 30, payload_of(at.end - at.up))
    for full_read in (False, True):
        assert _read(m, full_read=full_read)[-1] == recorded


WRONG_CAUSES: dict[str, Callable[[Facts], tuple[int, ...]]] = {
    "none": lambda _: (),
    "two": lambda at: (at.up, at.up),
    "a definition and a fact that is no check's": lambda at: (at.up, at.restored),
    "itself": lambda at: (at.end,),
    "a later fact": lambda at: (at.end + 1,),
    "before the log": lambda _: (-1,),
}


@pytest.mark.parametrize("case", WRONG_CAUSES)
def test_a_removal_whose_cause_no_record_can_say_is_not_written(case: str) -> None:
    m, at = _log()
    log = recovered(m)
    before = files(m)
    fact, context = removed(), WRONG_CAUSES[case](at)
    with pytest.raises(ValueError, match="check removed can't be encoded"):
        log.append(fact, context=context)
    assert files(m) == before
    # Refused, not broken: the next fact is written where this one would have been.
    [recorded] = log.append(fact, context=(at.up,))
    assert recorded.lsn == at.end
    log.close()


def test_a_fact_that_cites_nothing_is_not_written_with_a_cause() -> None:
    # A definition has no role to hold it. Written without a word, the cause would be lost.
    m, at = _log()
    log = recovered(m)
    before = files(m)
    removed()
    with pytest.raises(ValueError, match="context"):
        log.append(defined(CPU_80), context=(at.cpu,))
    assert files(m) == before
    log.close()


# --- the log: a reference that lands on anything else -----------------------------------

ELSEWHERE: dict[str, Callable[[Facts], int]] = {
    "a byte into the definition": lambda at: at.up + 1,
    "the definition's payload": lambda at: at.up + 17,
    "the last byte of the definition": lambda at: at.up + DEFINITION_SIZE - 1,
    "a byte before the definition": lambda at: at.up - 1,
    "a delivery": lambda at: at.delivered,
    "a fact that is no check's": lambda at: at.restored,
    "another check's definition": lambda at: at.cpu,
    "the segment's header": lambda _: 0,
    "the byte before the removal": lambda at: at.end - 1,
}


@pytest.mark.parametrize("case", ELSEWHERE)
def test_a_removal_that_cites_anything_but_its_definition_refuses_the_log(case: str) -> None:
    m, at = _log()
    cited = ELSEWHERE[case](at)
    removed()
    assert append_record(m, segment_file(0), 30, payload_of(at.end - cited)) == at.end
    says = rf"{UP_IDENTITY}.*\b{cited}\b"
    refused_as_found(m, says)
    refused_as_found(m, says, full_read=True)
    verify_refuses(m, says)


def test_a_removal_that_cites_another_removal_refuses_the_log() -> None:
    # Of the same identity, and a fact that begins at the LSN cited: only its kind is wrong.
    m, at = _log()
    removed()
    second = at.end + RECORD_SIZE
    assert append_record(m, segment_file(0), 30, payload_of(at.end - at.up)) == at.end
    assert append_record(m, segment_file(0), 30, payload_of(second - at.end)) == second
    says = rf"{UP_IDENTITY}.*\b{second}\b.*\b{at.end}\b"
    refused_as_found(m, says)
    refused_as_found(m, says, full_read=True)
    verify_refuses(m, says)


@pytest.mark.parametrize(
    ("check", "version"),
    [
        ("cpu_high", "090f20e6dd22216f"),  # the name's other version
        ("up", "f28eb6c4bca665e9"),  # the version of the definition cited, another name
        ("cpu_high", "f28eb6c4bca665e8"),
        ("cpu_high@f28eb6c4bca665e9", ""),
    ],
)
def test_a_removal_of_another_identity_than_it_cites_refuses_the_log(
    check: str, version: str
) -> None:
    m, at = _log()
    removed()
    append_record(m, segment_file(0), 30, payload_of(at.end - at.cpu, check, version))
    refused_as_found(m, rf"\b{at.cpu}\b")
    verify_refuses(m, rf"\b{at.cpu}\b")


def test_a_removal_of_what_it_cites_is_read() -> None:
    # What the refusals above are held against: the same hand, and the right LSN.
    m, at = _log()
    append_record(m, segment_file(0), 30, payload_of(at.end - at.up))
    name, version = CPU_90_IDENTITY.split("@")
    second = at.end + RECORD_SIZE
    append_record(m, segment_file(0), 30, payload_of(second - at.cpu, name, version))
    assert _read(m)[-2:] == [
        Recorded(at.end, removed(), context=(at.up,)),
        Recorded(second, removed(name, version), context=(at.cpu,)),
    ]


# --- a log on a disk, damaged ----------------------------------------------------------

AFTER = DeliveryRestored(AT)


def _written(directory: Path, *after: DeliveryRestored) -> list[int]:
    """A log with `UP` defined, removed, and what comes after; their LSNs."""
    fact = removed()
    directory.mkdir()
    with DiskMedium(directory, base_of) as medium:
        log = LogWriter(medium)
        list(log.recover()[1])
        log.finish_recovery()
        [definition] = log.append(defined())
        [removal] = log.append(fact, context=(definition.lsn,))
        lsns = [definition.lsn, removal.lsn]
        lsns += [recorded.lsn for each in after for recorded in log.append(each)]
        log.close()
    return lsns


def _recovered(directory: Path) -> list[Recorded[DomainEvent]]:
    """The facts a start finds, its repairs made."""
    with DiskMedium(directory, base_of) as medium:
        log = LogWriter(medium)
        try:
            facts = list(log.recover()[1])
            log.finish_recovery()
        finally:
            log.close()
    return facts


def _active(directory: Path) -> Path:
    return directory / segment_file(0)


def test_a_removal_cut_at_any_byte_of_its_write_is_whole_or_not_there(tmp_path: Path) -> None:
    [definition, at] = _written(tmp_path / "log")
    assert at == definition + DEFINITION_SIZE
    held = _active(tmp_path / "log").read_bytes()
    assert held[at:] == record_of(at, payload_of(DEFINITION_SIZE), CHECK_REMOVED)
    kept: list[Recorded[Any]] = [Recorded(definition, defined())]
    both = [*kept, Recorded(at, removed(), context=(definition,))]
    for end in range(RECORD_SIZE + 1):
        copy = tmp_path / f"{end}"
        shutil.copytree(tmp_path / "log", copy)
        os.truncate(_active(copy), at + end)
        whole = end == RECORD_SIZE
        for _ in range(2):  # a start after the repair finds what this one did
            assert _recovered(copy) == (both if whole else kept), end
            assert _active(copy).stat().st_size == at + RECORD_SIZE * whole
        shutil.rmtree(copy)


def test_a_removal_damaged_at_any_byte_with_a_fact_after_it_refuses_the_log(
    tmp_path: Path,
) -> None:
    # No torn tail: a whole record comes after it, so something that was durable is gone.
    [_, at, after] = _written(tmp_path / "log", AFTER)
    assert after == at + RECORD_SIZE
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
    [_, at] = _written(tmp_path / "log")
    payload, says = SPOILT[case]
    active = _active(tmp_path / "log")
    active.write_bytes(active.read_bytes()[:at] + record_of(at, payload, CHECK_REMOVED))
    before = tree(tmp_path / "log")
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        _recovered(tmp_path / "log")
    assert tree(tmp_path / "log") == before
