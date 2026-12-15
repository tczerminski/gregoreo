"""A check's decisions as entries of their sample's EVENTS record.

A sample and the decisions it caused are one unit, `[HaLeaderChanged?,
SeriesDefined?, SampleAppended, decisions...]`, written in one record under
one CRC and one sync, so they are durable together or not at all. Options
were a DECISIONS record after the batch's records (one more sync per batch
that decided something, and a crash between the two leaves samples whose
decisions are not recorded) or the audit alone (then the WAL, the one
source of truth, could not say what a check decided). Decided: the same
record (docs/adr/0049).

    SERIES_PHASE_CHANGED: TYPE u8 | BACK u16 | SERIES_ID u64 | FROM u8 | TO u8
                          | SINCE u64 | COUNT u32 | CHECK str | VERSION str
    ALERT_CHANGED:        TYPE u8 | BACK u16 | SERIES_ID u64 | FROM u8 | TO u8
                          | CHECK str | VERSION str | GROUP labels

Little-endian; `str` and `labels` are the log's own (event_log._encode_str,
event_log.encode_labels), so the log has one string and one labels format.
45 + n and 33 + n + G bytes, with n the check name's bytes, a 16-digit
version, and G the group's labels (4 for the empty group).

- **BACK**: the bytes from the sample's entry to this one. An entry's LSN is
  its file offset, so the decision's cause is `lsn - BACK`, and an entry cut
  out of its record (as a `.col` stores it) still names its sample. Options
  were the cause's LSN in full (8 bytes, and a second copy of a position the
  record already fixes) or nothing (the cause implied by the record, lost
  when the entry is read alone). u16: a unit is one sample's decisions, far
  below 64 KiB; a unit that would need more is refused at the write.
- **The check by name and version**, not an index into the config in force:
  about 30 bytes more per entry, but an entry decodes without the config
  before it, which a `.col` read entry by entry needs.
- **SERIES_ID** although the sample one hop back holds it: 8 bytes, and it
  lets the record decoder check that the pair agrees, and an entry read
  alone says which series it moved. The sample's time is not repeated.
- **Explicit codes** for phases and alert states (phases.PHASE_CODE,
  kinds.STATE_CODE), never an enum's order.

The decoders refuse anything the encoder never writes, so a decoded record
encodes back to the same bytes (one encoding per fact). Two levels:
`decode` checks one entry alone (the transition table, the window, the
alert pair, the strings, the group); `CanonicalOrder` checks each
decision's place in its record. Only decisions a sample caused are entries:
a config's announcements and a drop's closings are derived at their own
record's LSN, never written here.

The audit's entries for the same decisions live here too
(`phase_entry`, `alert_entry`, `encode_phase_body`, `decode_phase_body`):
one module for how a decision is written, in the log and in the audit,
and audit_log.py keeps only its table and dispatch.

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
`series`).
"""

import struct
from collections.abc import Mapping
from typing import NoReturn

from gregoreo.domain import SampleAppended, SeriesId
from gregoreo.domain.audit import Audited, DecidingSample, DropCause, PhaseEntry, TransitionEntry
from gregoreo.domain.checks import AlertChanged, Cause, CheckState, SeriesPhaseChanged
from gregoreo.domain.checks.base import CAUSE_CODE, CODE_CAUSE, CODE_STATE, STATE_CODE
from gregoreo.domain.checks.decisions import Decision
from gregoreo.domain.checks.phases import CODE_PHASE, PHASE_CODE, PhaseEdge, Window
from gregoreo.domain.labels import Labels

# A module, not names: event_log imports this module to dispatch on the
# entry types, and this one needs the log's string and labels codecs and its
# EntryType. Bound as a module, whichever of the two is imported first finds
# the other in sys.modules and reads its names only when a function runs.
# Options were moving those codecs to a third module (a change to every
# codec that uses them, for an import order) or copies here (two string
# formats that could drift apart).
from gregoreo.infrastructure import event_log as log
from gregoreo.infrastructure.wal import WalCorrupted

# BACK|SERIES_ID|FROM|TO|SINCE|COUNT, then CHECK and VERSION.
_PHASE_HEAD = struct.Struct("<HQBBQI")
# BACK|SERIES_ID|FROM|TO, then CHECK, VERSION and GROUP.
_ALERT_HEAD = struct.Struct("<HQBB")
_MAX_BACK = 0xFFFF
# The audit's PhaseEntry: FROM|TO|CAUSE|HAS_WINDOW|TIMESTAMP|SINCE|COUNT
# after CHECK and VERSION.
_PHASE_ENTRY = struct.Struct("<BBBBQQI")
_VALUE = struct.Struct("<d")
_REASON = struct.Struct("<B")

# The phase changes an alert change may follow, and the alert move each
# carries: the group's first series in fires it, the last one out resolves
# it. RESOLVING -> FIRING moves into FIRING but crosses nothing (the alert
# never closed), so it carries none.
_CROSSING = {
    PhaseEdge.FIRED: (CheckState.OK, CheckState.FIRING),
    PhaseEdge.RESOLVED: (CheckState.FIRING, CheckState.OK),
}


def encode(event: Decision, back: int) -> bytes:
    """The decision's entry without its TYPE byte (the log writes TYPE and
    dispatches on it, as for its other entries). ValueError for what the
    log can't hold: a decision no sample caused, a BACK outside 1..0xFFFF, a
    string over 0xFFFF bytes, a SINCE or COUNT out of its field's range."""
    if not 1 <= back <= _MAX_BACK:
        raise ValueError(f"BACK {back} is outside 1..{_MAX_BACK}")
    try:
        match event:
            case SeriesPhaseChanged(cause=Cause.SAMPLE, window=Window(since, count)):
                head = _PHASE_HEAD.pack(
                    back,
                    event.series_id,
                    PHASE_CODE[event.from_phase],
                    PHASE_CODE[event.to_phase],
                    since,
                    count,
                )
                tail = b""
            case AlertChanged():
                head = _ALERT_HEAD.pack(
                    back, event.series_id, STATE_CODE[event.from_state], STATE_CODE[event.to_state]
                )
                tail = log.encode_labels(event.group)
            case _:
                # A drop's closing: derived at the drop's record, never an entry.
                raise ValueError(f"only a sample's decisions are WAL entries: {event!r}")
    except struct.error as error:  # SINCE or COUNT out of range
        raise ValueError(f"decision can't be encoded: {error}") from None
    return head + log._encode_str(event.check) + log._encode_str(event.version) + tail


def decode(etype: int, payload: bytes, pos: int) -> tuple[Decision, int, int]:
    """The decision `encode` wrote at `pos` (just past its TYPE byte): the
    event, its BACK, and where the entry ends. WalCorrupted for anything the
    encoder never writes. `etype` is one of the two decision types: the log
    dispatches on TYPE and calls this for those only."""
    phase = etype == log.EntryType.SERIES_PHASE_CHANGED
    head = _PHASE_HEAD if phase else _ALERT_HEAD
    if pos + head.size > len(payload):
        raise WalCorrupted("truncated decision")
    fields = head.unpack_from(payload, pos)
    back, series_id = fields[0], SeriesId(fields[1])
    # BACK 0 would make the entry its own cause; the encoder never writes it.
    if back == 0:
        raise WalCorrupted("decision with BACK 0")
    check, pos = log._decode_str(payload, pos + head.size)
    version, pos = log._decode_str(payload, pos)
    # The domain types check the rest, the transition table first: a pair
    # not in it, a window it does not allow, an alert move other than
    # OK <-> FIRING. Their ValueError here means bytes nobody wrote.
    try:
        if phase:
            _, _, frm, to, since, count = fields
            event = SeriesPhaseChanged(
                check,
                version,
                series_id,
                _code(CODE_PHASE, frm),
                _code(CODE_PHASE, to),
                Window(since, count),
            )
        else:
            _, _, frm, to = fields
            group, pos = log.decode_labels(payload, pos)
            event = AlertChanged(
                check, version, group, series_id, _code(CODE_STATE, frm), _code(CODE_STATE, to)
            )
    except ValueError as error:
        raise WalCorrupted(f"decision not as we write them: {error}") from None
    return event, back, pos


def _code[T](table: Mapping[int, T], code: int) -> T:
    try:
        return table[code]
    except KeyError:
        raise WalCorrupted(f"unknown code {code} in a decision") from None


class CanonicalOrder:
    """Follows one EVENTS payload, entry by entry, and refuses a decision out
    of its canonical place. The encoder and the decoder share it, so the log
    never writes what it would refuse to read.

    The canonical order inside a unit: the sample, then its decisions by
    check identity `(check, version)` strictly ascending (as Python orders
    `str`: by code point, the same as UTF-8 byte order); for one identity
    the phase change, then its alert change if the alert moved. Why fixed: a
    check decides its own order, the store visits checks in its own, and
    without one order the same decisions could be written as different
    bytes, and a replay that compares recorded with recomputed decisions
    would have to sort first. The order starts again at each sample.

    Each refusal and the record no unit holds that it stops:
    - a decision not directly after its sample or another decision of it
      (none before any sample; none after a definition or leader change,
      which would leave BACK pointing past them at a sample of an earlier
      unit);
    - a decision of another series than its sample;
    - identities not ascending, two phase changes of one identity included;
    - an alert change not directly after a phase change of its identity that
      crosses FIRING the same way (a check changes its group's alert only
      when a series fires it first or resolves it last).
    The decoder also refuses a BACK that is not the distance `place` gives.

    `refuse` is the exception it raises: ValueError for the encoder (a bug
    in the writer fails the write), WalCorrupted for the decoder.
    """

    def __init__(self, refuse: type[Exception]) -> None:
        self._refuse = refuse
        # (offset, series) of the sample the next decision may follow, or None.
        self._sample: tuple[int, SeriesId] | None = None
        self._last: Decision | None = None

    def place(self, event: object, at: int) -> int | None:
        """Take the entry at payload offset `at`; a decision's BACK, or None
        for any other entry. Raises `refuse` for a decision out of place."""
        match event:
            case SampleAppended(series_id):
                self._sample, self._last = (at, series_id), None
                return None
            case SeriesPhaseChanged() | AlertChanged():
                if self._sample is None:
                    self._fail("a decision not directly after its sample")
                sample_at, series_id = self._sample
                if event.series_id != series_id:
                    self._fail("a decision of another series than its sample")
                self._check_order(event)
                self._last = event
                return at - sample_at
            case _:
                self._sample = self._last = None
                return None

    def _check_order(self, event: Decision) -> None:
        identity, last = (event.check, event.version), self._last
        if isinstance(event, SeriesPhaseChanged):
            if last is not None and identity <= (last.check, last.version):
                self._fail("decision identities not ascending")
        elif not (
            isinstance(last, SeriesPhaseChanged)
            and (last.check, last.version) == identity
            and _CROSSING.get(last.edge) == (event.from_state, event.to_state)
        ):
            self._fail("an alert change not after its phase change crossing FIRING")

    def _fail(self, reason: str) -> NoReturn:
        raise self._refuse(reason)


# --- the audit's entries for the recorded decisions ------------------------------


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
        log._encode_str(entry.check),
        log._encode_str(entry.version),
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
        parts += [log.encode_labels(entry.sample.labels), _VALUE.pack(entry.sample.value)]
    if entry.drop is not None:
        parts += [
            _REASON.pack(log._REASON_CODE[entry.drop.reason]),
            log._encode_str(entry.drop.note),
            log.encode_labels(entry.drop.series),
        ]
    return b"".join(parts)


def decode_phase_body(body: bytes, lsn: int) -> PhaseEntry:
    """The PhaseEntry `encode_phase_body` wrote; WalCorrupted for a layout
    it never writes, ValueError for an entry that breaks its own rules (the
    audit's decode_body turns that into WalCorrupted, as for its other kinds)."""
    check, pos = log._decode_str(body, 0)
    version, pos = log._decode_str(body, pos)
    frm, to, cause_code, has_window, timestamp, since, count = _unpack(_PHASE_ENTRY, body, pos)
    pos += _PHASE_ENTRY.size
    if has_window > 1 or (not has_window and (since or count)):
        raise WalCorrupted("a phase entry's window not as we write it")
    cause = _code(CODE_CAUSE, cause_code)
    sample = drop = None
    if cause is Cause.SAMPLE:
        labels, pos = log.decode_labels(body, pos)
        (value,) = _unpack(_VALUE, body, pos)
        pos += _VALUE.size
        sample = DecidingSample(labels, value)
    elif cause is Cause.SERIES_DROPPED:
        (reason,) = _unpack(_REASON, body, pos)
        note, pos = log._decode_str(body, pos + _REASON.size)
        series, pos = log.decode_labels(body, pos)
        drop = DropCause(_code(log._CODE_REASON, reason), note, series)
    if pos != len(body):
        raise WalCorrupted("trailing bytes in a phase entry")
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


def _unpack(layout: struct.Struct, body: bytes, pos: int) -> tuple:
    if pos + layout.size > len(body):
        raise WalCorrupted("truncated phase entry")
    return layout.unpack_from(body, pos)
