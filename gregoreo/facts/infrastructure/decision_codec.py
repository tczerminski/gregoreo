"""A check's decisions as entries of their sample's EVENTS record.

A sample and the decisions it caused are one unit, `[ScrapingLeaderChanged?,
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

Little-endian; `str` and `labels` are the log's own (wire.encode_str,
wire.encode_labels), so the log has one string and one labels format.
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
  base.STATE_CODE), never an enum's order.

The decoders refuse anything the encoder never writes, so a decoded record
encodes back to the same bytes (one encoding per fact). Two levels:
`decode` checks one entry alone (the transition table, the window, the
alert pair, the strings, the group); `CanonicalOrder` checks each
decision's place in its record. Only decisions a sample caused are entries:
a config's announcements and a drop's closings are derived at their own
record's LSN, never written here.

The audit's entries for the same decisions (`PhaseEntry` and the
`TransitionEntry` of a recorded alert change) are written by
phase_entry_codec.py: the audit's format is not the log's, and this module,
the WAL's codec, then needs none of the audit's types.
"""

import struct
from collections.abc import Mapping
from typing import NoReturn

from gregoreo.facts.domain import SampleAppended, SeriesId
from gregoreo.facts.domain.checks import Alert, AlertChanged, Cause, SeriesPhaseChanged
from gregoreo.facts.domain.checks.base import CODE_STATE, STATE_CODE
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.checks.phases import CODE_PHASE, PHASE_CODE, PhaseEdge, Window
from gregoreo.facts.domain.series import TooLargeForTheLog
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.facts.infrastructure.wire import (
    EntryType,
    decode_labels,
    decode_str,
    encode_labels,
    encode_str,
)

# BACK|SERIES_ID|FROM|TO|SINCE|COUNT, then CHECK and VERSION.
_PHASE_HEAD = struct.Struct("<HQBBQI")
# BACK|SERIES_ID|FROM|TO, then CHECK, VERSION and GROUP.
_ALERT_HEAD = struct.Struct("<HQBB")
_MAX_BACK = 0xFFFF

# The phase changes an alert change may follow, and the alert move each
# carries: the group's first series in fires it, the last one out resolves
# it. RESOLVING -> FIRING moves into FIRING but crosses nothing (the alert
# never closed), so it carries none. Public: the audit's scanner holds a
# sample's alert transition to its phase entry by the same table.
CROSSING = {
    PhaseEdge.FIRED: (Alert.State.OK, Alert.State.FIRING),
    PhaseEdge.RESOLVED: (Alert.State.FIRING, Alert.State.OK),
}


def encode(event: Decision, back: int | None) -> bytes:
    """The decision's entry without its TYPE byte (the log writes TYPE and
    dispatches on it, as for its other entries). ValueError for what the
    log can't hold: a decision no sample caused, a BACK outside 1..0xFFFF, a
    string over 0xFFFF bytes, a SINCE or COUNT out of its field's range."""
    # None: no sample before it in the record (CanonicalOrder refuses that
    # first, so the log never gets here with one). So what gets here is a sample
    # whose decisions take more room than BACK can say: too large, like a unit
    # that ends past the record.
    if back is None or not 1 <= back <= _MAX_BACK:
        raise TooLargeForTheLog(f"BACK {back} is outside 1..{_MAX_BACK}")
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
                tail = encode_labels(event.group)
            case _:
                # A drop's closing: derived at the drop's record, never an entry.
                raise ValueError(f"only a sample's decisions are WAL entries: {event!r}")
    except struct.error as error:  # SINCE or COUNT out of range
        raise TooLargeForTheLog(f"decision can't be encoded: {error}") from None
    return head + encode_str(event.check) + encode_str(event.version) + tail


def decode(etype: int, payload: bytes, pos: int) -> tuple[Decision, int, int]:
    """The decision `encode` wrote at `pos` (just past its TYPE byte): the
    event, its BACK, and where the entry ends. WALCorrupted for anything the
    encoder never writes. `etype` is one of the two decision types: the log
    dispatches on TYPE and calls this for those only."""
    phase = etype == EntryType.SERIES_PHASE_CHANGED
    head = _PHASE_HEAD if phase else _ALERT_HEAD
    if pos + head.size > len(payload):
        raise WALCorrupted("truncated decision")
    fields = head.unpack_from(payload, pos)
    back, series_id = fields[0], SeriesId(fields[1])
    # BACK 0 would make the entry its own cause; the encoder never writes it.
    if back == 0:
        raise WALCorrupted("decision with BACK 0")
    check, pos = decode_str(payload, pos + head.size)
    version, pos = decode_str(payload, pos)
    # The domain types check the rest, the transition table first: a pair
    # not in it, a window it does not allow, an alert move other than
    # OK <-> FIRING. Their ValueError here means bytes nobody wrote.
    event: Decision
    try:
        if phase:
            _, _, frm, to, since, count = fields
            event = SeriesPhaseChanged(
                check,
                version,
                series_id,
                from_code(CODE_PHASE, frm),
                from_code(CODE_PHASE, to),
                Window(since, count),
            )
        else:
            _, _, frm, to = fields
            group, pos = decode_labels(payload, pos)
            event = AlertChanged(
                check,
                version,
                group,
                series_id,
                from_code(CODE_STATE, frm),
                from_code(CODE_STATE, to),
            )
    except ValueError as error:
        raise WALCorrupted(f"decision not as we write them: {error}") from None
    return event, back, pos


def from_code[T](table: Mapping[int, T], code: int) -> T:
    try:
        return table[code]
    except KeyError:
        raise WALCorrupted(f"unknown code {code} in a decision") from None


class CanonicalOrder:
    """Follows one EVENTS payload, entry by entry, and refuses a decision out
    of its canonical place. The encoder and the decoder share it, so the log
    never writes what it would refuse to read.

    The canonical order inside a unit: the sample, then its decisions by
    check identity as one string, `check@version`, strictly ascending (as
    Python orders `str`: by code point, the same as UTF-8 byte order); for
    one identity the phase change, then its alert change if the alert
    moved. Why fixed: a check decides its own order, the store visits checks
    in its own, and without one order the same decisions could be written
    as different bytes, and a replay that compares recorded with recomputed
    decisions would have to sort first. The order starts again at each
    sample. Why the string, not the tuple `(check, version)`: the audit
    orders by the string, and the two differ for names one of which extends
    the other (`"a" < "a-b"`, but `"a-b@…" < "a@…"`, since `-` sorts before
    `@`). One order is one rule and one comparator in every reader.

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
    in the writer fails the write), WALCorrupted for the decoder.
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
                # Defined here, not above the match: only a decision pays for
                # the closures, never a sample (one per sample, at sample rate).
                def _fail(reason: str) -> NoReturn:
                    raise self._refuse(reason)

                def _check_order() -> None:
                    identity, last = f"{event.check}@{event.version}", self._last
                    if isinstance(event, SeriesPhaseChanged):
                        if last is not None and identity <= f"{last.check}@{last.version}":
                            _fail("decision identities not ascending")
                    elif not (
                        isinstance(last, SeriesPhaseChanged)
                        and f"{last.check}@{last.version}" == identity
                        and CROSSING.get(last.edge) == (event.from_state, event.to_state)
                    ):
                        _fail("an alert change not after its phase change crossing FIRING")

                if self._sample is None:
                    _fail("a decision not directly after its sample")
                sample_at, series_id = self._sample
                if event.series_id != series_id:
                    _fail("a decision of another series than its sample")
                _check_order()
                self._last = event
                return at - sample_at
            case _:
                self._sample = self._last = None
                return None
