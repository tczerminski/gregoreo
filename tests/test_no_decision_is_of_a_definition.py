"""No decision has a definition as its cause: a check judges from its definition on, and a
definition closes what is open.

A decision's cause is a code of one byte in the audit and in a snapshot. A definition had the
code 1. No cause has it now, and none may get it: an older file would then be read, and say
something else. So every reader refuses it, as it does any code that it does not know. The
formats have new numbers, so a file from before is refused before its codes are met.
"""

import struct
from collections.abc import Callable

import pytest

from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks import AlertTransition, Cause
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.audit_codec import (
    decode_audit_header,
    decode_body,
    encode_body,
    kind_of,
    write_records,
)
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.wal import WALCorrupted
from tests.audit_entries import V1, V2, defined, firing, phase, removed, resolved, rule
from tests.definitions_section import body, sealed

LOG_ID = bytes(range(16))
CAUSE = 2
"""How far the cause is past the state before, in every layout: FROM u8 | TO u8 | CAUSE u8."""


def _str(text: str) -> bytes:
    return struct.pack("<H", len(text)) + text.encode()


NAMED = _str("cpu") + _str(V1)
WEB_BYTES = struct.pack("<I", 1) + _str("instance") + _str("web-1")


def _coded(whole: bytes, before: bytes, code: int) -> bytes:
    """`whole` with this code as its cause; `before` is all there is before its FROM."""
    at = len(before) + CAUSE
    assert whole.startswith(before)
    return whole[:at] + bytes([code]) + whole[at + 1 :]


def _owed(cause: int, *, has_value: bool) -> bytes:
    """A snapshot that owes one alert with this cause: OK to FIRING at LSN 5."""
    fixed = struct.pack("<BBBqQQBd", 0, 2, cause, 5, 50, 1, has_value, 0.97 if has_value else 0.0)
    alert = b"\x00" + NAMED + WEB_BYTES + fixed + WEB_BYTES
    # No checks, times, decided or closed alerts before what is owed; nothing after it.
    whole = struct.pack("<q", 9) + bytes(4 * 4) + struct.pack("<I", 1) + alert
    [payload] = sealed(whole + bytes(1 + 4 * 3 + 8 + 4))
    return payload


def test_cause_code_1_is_refused_by_every_decoder() -> None:
    fired, moved = firing(5), phase(5)
    alert, edge = encode_body(fired), encode_body(moved)
    # The controls: the bytes are what a decoder reads, but for the code.
    assert _coded(alert, NAMED + WEB_BYTES, 0) == alert
    assert _coded(edge, NAMED, 0) == edge
    assert decode_body(kind_of(fired), alert, 5) == fired
    assert decode_body(kind_of(moved), edge, 5) == moved
    [owed] = snapshot_codec.decode([_owed(0, has_value=True)]).owed
    assert isinstance(owed, AlertTransition)
    assert owed.cause is Cause.SAMPLE

    announced = _coded(alert, NAMED + WEB_BYTES, 1)
    # An alert that a definition decided had nothing after its time, u64: no sample, no drop.
    bare = announced[: len(NAMED + WEB_BYTES) + 3 + 8]
    for kind, refused in (
        (kind_of(fired), announced),
        (kind_of(fired), bare),
        (kind_of(moved), _coded(edge, NAMED, 1)),
    ):
        with pytest.raises(WALCorrupted, match=r"unknown (cause|code) 1\b"):
            decode_body(kind, refused, 5)
    for has_value in (True, False):
        with pytest.raises(WALCorrupted, match=r"unknown (cause|code) 1\b"):
            snapshot_codec.decode([_owed(1, has_value=has_value)])


BEFORE = rule(threshold=0.9)
AFTER = rule(threshold=0.8)


@pytest.mark.parametrize("version", [V1, V2], ids=["of the one before", "of its own"])
@pytest.mark.parametrize(
    ("decide", "cause"),
    [
        (firing, Cause.SAMPLE),
        (firing, None),
        (resolved, Cause.SAMPLE),
        (resolved, Cause.SERIES_DROPPED),
        (resolved, None),
    ],
)
def test_a_transition_at_a_definition_s_lsn_fails_the_scan(
    decide: Callable[..., AuditEntry], version: str, cause: Cause | None
) -> None:
    """Of any cause, and of the code that a definition had (None)."""
    change: list[AuditEntry] = [defined(5, AFTER, replaces=3), removed(5)]
    [sound] = write_records(change)
    assert AuditScanner().feed(100, RecordType.AUDIT, sound) == change

    decision = decide(5, version=version, cause=cause or Cause.SAMPLE)
    [payload] = write_records([*change, decision])
    if cause is None:
        # As it was written: nothing after the time. An entry has its length, u32, before it.
        whole, before = encode_body(decision), _str("cpu") + _str(version) + WEB_BYTES
        bare = _coded(whole, before, 1)[: len(before) + 3 + 8]
        entry = struct.pack("<I", len(whole)) + whole
        assert payload.count(entry) == 1
        payload = payload.replace(entry, struct.pack("<I", len(bare)) + bare)
    with pytest.raises(WALCorrupted, match="audit"):
        AuditScanner().feed(100, RecordType.AUDIT, payload)


def test_an_audit_of_format_6_and_a_snapshot_of_version_10_are_refused_by_number() -> None:
    assert decode_audit_header(RecordType.AUDIT_HEADER, b"\x07" + LOG_ID) == LOG_ID
    with pytest.raises(WALCorrupted, match=r"unknown audit format version 6$"):
        decode_audit_header(RecordType.AUDIT_HEADER, b"\x06" + LOG_ID)
    empty = body(bytes(12))
    assert snapshot_codec.decode(sealed(empty, version=11)).definitions == {}
    with pytest.raises(WALCorrupted, match=r"unknown snapshot version 10$"):
        snapshot_codec.decode(sealed(empty, version=10))
