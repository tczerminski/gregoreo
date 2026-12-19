"""The audit's entries for a check's recorded decisions: a series' lifecycle
edge as a `PhaseEntry` (audit kind 13), and a recorded alert change as the
`TransitionEntry` (kind 0) its delivered AlertTransition makes.

Its own module, apart from decision_codec.py (the WAL's entries for the same
decisions): the audit's format is not the log's, and the WAL's codec then
needs none of the audit's types. audit_codec.py keeps only its table and
dispatch. Options were one module for how a decision is written, in the log
and in the audit (one place to look, but the log's codec importing the
audit's domain types) or this split. Decided: this split.

    PhaseEntry body (audit kind 13):
        CHECK str | VERSION str | FROM u8 | TO u8 | CAUSE u8 | HAS_WINDOW u8
        | TIMESTAMP u64 | SINCE u64 | COUNT u32
        then, cause SAMPLE:         LABELS | VALUE f64
              cause SERIES_DROPPED: REASON u8 | NOTE str | LABELS

65 + n + L bytes for a sample's entry with its 13-byte audit head (n the
check name's bytes, a 16-digit version, L the series' encoded labels).
The fields are fixed, the window's present or not, so one layout reads
for every edge: no window is HAS_WINDOW 0 with SINCE and COUNT 0, and
anything else there is refused (one encoding per fact).
Options were a window-less layout for a drop out of FIRING (a second
layout to fuzz, for 12 bytes on a rare entry) or this. TIMESTAMP is u64:
a sample's time or a drop's `at`, never before the epoch. The series'
labels are written once, in its cause (PhaseEntry checks they are its
`series`). `str` and `labels` are the log's own (wire.py).
"""

import struct
from typing import Any

from gregoreo.facts.domain.audit import (
    Audited,
    DecidingSample,
    DropCause,
    PhaseEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import AlertChanged, Cause, SeriesPhaseChanged
from gregoreo.facts.domain.checks.base import CAUSE_CODE, CODE_CAUSE
from gregoreo.facts.domain.checks.phases import CODE_PHASE, PHASE_CODE, Window
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.infrastructure.decision_codec import _code
from gregoreo.facts.infrastructure.event_log import _CODE_REASON, _REASON_CODE
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.facts.infrastructure.wire import (
    _decode_str,
    _encode_str,
    decode_labels,
    encode_labels,
)

# FROM|TO|CAUSE|HAS_WINDOW|TIMESTAMP|SINCE|COUNT after CHECK and VERSION.
_PHASE_ENTRY = struct.Struct("<BBBBQQI")
_VALUE = struct.Struct("<d")
_REASON = struct.Struct("<B")


def phase_entry(audited: Audited) -> PhaseEntry:
    """A series' lifecycle edge as the audit keeps it. A sample's needs that
    sample (labels, value) and its time; a drop's needs the drop (reason,
    note, `at`) and the dropped series' labels, exactly one. ValueError
    for one missing what its entry needs."""
    change = audited.event
    assert isinstance(change, SeriesPhaseChanged)
    if change.cause is Cause.SAMPLE:
        if audited.sample is None or audited.timestamp is None:
            raise ValueError(f"a phase change at LSN {audited.lsn} without its sample and time")
        series, timestamp, drop = audited.sample.labels, audited.timestamp, None
    else:
        if audited.drop is None or len(audited.labels) != 1:
            raise ValueError(f"a drop's phase change at LSN {audited.lsn} without its drop")
        (series,), timestamp = audited.labels, audited.drop.at
        drop = DropCause(audited.drop.reason, audited.drop.note, series)
    return PhaseEntry(
        audited.lsn,
        change.check,
        change.version,
        series,
        change.from_phase,
        change.to_phase,
        timestamp,
        change.window,
        change.cause,
        audited.sample if drop is None else None,
        drop,
    )


def alert_entry(audited: Audited) -> TransitionEntry:
    """A recorded alert change as the same TransitionEntry (kind 0) its
    delivered AlertTransition makes, byte for byte: the audit says what was
    recorded, in the entry a reader already knows. Options were a kind of
    its own (two entries for one decision, and every reader of kind 0
    changed) or this. Only a sample's decisions are recorded, so the cause
    is SAMPLE and the sample and its time are needed."""
    alert = audited.event
    assert isinstance(alert, AlertChanged)
    if audited.sample is None or audited.timestamp is None:
        raise ValueError(f"an alert change at LSN {audited.lsn} without its sample and time")
    return TransitionEntry(
        audited.lsn,
        alert.check,
        alert.version,
        alert.group,
        alert.from_state,
        alert.to_state,
        audited.timestamp,
        Cause.SAMPLE,
        audited.sample,
        None,
    )


def encode_phase_body(entry: PhaseEntry) -> bytes:
    """A PhaseEntry's audit body. struct.error for a number the layout can't
    hold (a negative time, a COUNT past u32): the audit's encode_body turns
    it into ValueError, as for its other kinds."""
    window = entry.window
    since, count = (window.since, window.count) if window is not None else (0, 0)
    parts = [
        _encode_str(entry.check),
        _encode_str(entry.version),
        _PHASE_ENTRY.pack(
            PHASE_CODE[entry.from_phase],
            PHASE_CODE[entry.to_phase],
            CAUSE_CODE[entry.cause],
            entry.window is not None,
            entry.timestamp,
            since,
            count,
        ),
    ]
    if entry.sample is not None:
        parts += [encode_labels(entry.sample.labels), _VALUE.pack(entry.sample.value)]
    if entry.drop is not None:
        parts += [
            _REASON.pack(_REASON_CODE[entry.drop.reason]),
            _encode_str(entry.drop.note),
            encode_labels(entry.drop.series),
        ]
    return b"".join(parts)


def decode_phase_body(body: bytes, lsn: int) -> PhaseEntry:
    """The PhaseEntry `encode_phase_body` wrote; WALCorrupted for a layout
    it never writes, ValueError for an entry that breaks its own rules (the
    audit's decode_body turns that into WALCorrupted, as for its other kinds)."""

    def _unpack(layout: struct.Struct, pos: int) -> tuple[Any, ...]:
        if pos + layout.size > len(body):
            raise WALCorrupted("truncated phase entry")
        return layout.unpack_from(body, pos)

    check, pos = _decode_str(body, 0)
    version, pos = _decode_str(body, pos)
    frm, to, cause_code, has_window, timestamp, since, count = _unpack(_PHASE_ENTRY, pos)
    pos += _PHASE_ENTRY.size
    if has_window > 1 or (not has_window and (since or count)):
        raise WALCorrupted("a phase entry's window not as we write it")
    cause = _code(CODE_CAUSE, cause_code)
    sample = drop = None
    if cause is Cause.SAMPLE:
        labels, pos = decode_labels(body, pos)
        (value,) = _unpack(_VALUE, pos)
        pos += _VALUE.size
        sample = DecidingSample(labels, value)
    elif cause is Cause.SERIES_DROPPED:
        (reason,) = _unpack(_REASON, pos)
        note, pos = _decode_str(body, pos + _REASON.size)
        series, pos = decode_labels(body, pos)
        drop = DropCause(_code(_CODE_REASON, reason), note, series)
    if pos != len(body):
        raise WALCorrupted("trailing bytes in a phase entry")
    return PhaseEntry(
        lsn,
        check,
        version,
        # The body holds the series once, in its cause; a CONFIG cause has
        # none, and PhaseEntry refuses it (no table row) whatever is here.
        sample.labels if sample else drop.series if drop else Labels(()),
        _code(CODE_PHASE, frm),
        _code(CODE_PHASE, to),
        timestamp,
        Window(since, count) if has_window else None,
        cause,
        sample,
        drop,
    )
