"""An alert is ok or firing, and a series fires in FIRING and RESOLVING.

Two concepts that one three-valued type used to carry: an alert's state,
which is never pending (ADR 0028), and a series' outward state, which is
only ever asked whether it fires. `Alert.State` holds the first, nested in
the class whose state it is (ADR 0066); `SeriesState.firing` answers the
second from the phase.

The stored codes stay as they were (ok 0, firing 2), so every snapshot,
WAL record and audit entry already written means what it meant. Code 1 has
no state any more: each decoder that reads an alert's state refuses it
through its unknown-code branch, and the refused recovery leaves the data
directory byte for byte as it was. The bytes are a real store's, written
to disk; only the one state byte is set to 1, the framing CRC (and a
snapshot's body CRC) made to match again, so the refusal is the state's
and nothing else's.
"""

import os
import struct
import zlib
from collections.abc import Callable
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import gregoreo.facts.domain.checks as checks_package
from gregoreo.facts.domain import Receipt
from gregoreo.facts.domain.audit import TransitionEntry
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Check,
    SeriesPhase,
    SeriesState,
    base,
    kinds,
)
from gregoreo.facts.domain.checks.base import CODE_STATE, STATE_CODE, Notification
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.audit_codec import (
    decode_audit_record,
    decode_write,
    encode_body,
)
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.decision_codec import _ALERT_HEAD
from gregoreo.facts.infrastructure.event_log import (
    _DELIVERED,
    _DELIVERY,
    RecordType,
    decode_delivered,
    decode_record,
)
from gregoreo.facts.infrastructure.tenant_log import base_of, segment_name
from gregoreo.facts.infrastructure.wal import (
    HEADER_SIZE,
    WALCorrupted,
    encode_record,
    parse_records,
)
from gregoreo.facts.infrastructure.wire import _encode_str, encode_labels
from tests.hypothesis_profiles import examples
from tests.stores import holds, open_disk_store

CPU = {"__name__": "cpu"}
HOST_A = {**CPU, "host": "a"}
ONCALL = Receipt("alice", "slack", "#oncall")
# The codes as stored, written out here, never read from gregoreo: what
# old records hold must keep its meaning.
OK_CODE, PENDING_CODE, FIRING_CODE = 0, 1, 2


# --- the types ---------------------------------------------------------------


def test_an_alert_is_ok_or_firing() -> None:
    assert [s.value for s in Alert.State] == ["ok", "firing"]
    assert [s.name for s in Alert.State] == ["OK", "FIRING"]


def test_the_state_codes_are_explicit() -> None:
    assert STATE_CODE == {Alert.State.OK: OK_CODE, Alert.State.FIRING: FIRING_CODE}
    assert CODE_STATE == {OK_CODE: Alert.State.OK, FIRING_CODE: Alert.State.FIRING}
    assert PENDING_CODE not in CODE_STATE


def test_pending_is_not_an_alert_state() -> None:
    assert not hasattr(Alert.State, "PENDING")
    with pytest.raises(ValueError):
        Alert.State("pending")
    # The three-valued type is gone, from where it was defined and from
    # every module that re-exported it; the code tables live beside Alert.
    for module in (kinds, base, checks_package):
        assert not hasattr(module, "CheckState"), module.__name__
    assert not hasattr(kinds, "STATE_CODE") and not hasattr(kinds, "CODE_STATE")


def test_a_series_fires_exactly_in_firing_and_resolving() -> None:
    expected = {
        SeriesPhase.OK: False,
        SeriesPhase.PENDING: False,
        SeriesPhase.FIRING: True,
        SeriesPhase.RESOLVING: True,
    }
    assert set(expected) == set(SeriesPhase)  # every phase, none forgotten
    window = Window(0, 1)
    states: list[SeriesState.Variant] = [
        SeriesState.OK(),
        SeriesState.Pending(window, 0),
        SeriesState.Firing(0),
        SeriesState.Resolving(window, 0),
    ]
    assert {state.phase: state.firing for state in states} == expected


# Biased: the window's and the gap rule's edge values (0, the largest u64 and
# u32) mixed with random ones. Whether a series fires is its phase's answer
# alone, whatever the window and the last sample hold.
_TIMES = st.one_of(st.sampled_from([0, 1, 2**64 - 1]), st.integers(0, 2**64 - 1))
_COUNTS = st.one_of(st.sampled_from([1, 2**32 - 1]), st.integers(1, 2**32 - 1))
_WINDOWS = st.builds(Window, _TIMES, _COUNTS)
_STATES = st.one_of(
    st.builds(SeriesState.OK, st.none() | _TIMES),
    st.builds(SeriesState.Pending, _WINDOWS, _TIMES),
    st.builds(SeriesState.Firing, _TIMES),
    st.builds(SeriesState.Resolving, _WINDOWS, _TIMES),
)


@settings(max_examples=examples(100), deadline=None)
@given(state=_STATES)
def test_whether_a_series_fires_is_its_phase_alone(state: SeriesState.Variant) -> None:
    assert state.firing is (state.phase in (SeriesPhase.FIRING, SeriesPhase.RESOLVING))


# --- a stored code 1 is refused, and the refusal changes nothing -------------


class Receiving:
    """A notifier that sends everything to one person, so a delivery is recorded."""

    def notify(self, notification: Notification) -> tuple[Receipt]:
        return (ONCALL,)


def _fired(directory: Path, segment_size: int = 64 << 20) -> Path:
    """A real store's data directory after one alert fired, was delivered
    and audited; with a small `segment_size` the log rolls after the
    batch, so the new segment opens with a snapshot of the open alert."""
    hot = Check("hot", CPU, 0.9)
    with open_disk_store(
        directory, [hot], Receiving(), lambda: 1_000, segment_size=segment_size
    ) as s:
        s.append(HOST_A, 1_000, 0.95)
    return directory


def _tree(root: Path) -> dict[str, bytes]:
    """Every file under `root` with its bytes: what "unchanged" means."""
    return {
        os.path.relpath(os.path.join(parent, name), root): Path(parent, name).read_bytes()
        for parent, _, names in os.walk(root)
        for name in names
    }


def _set_state_byte(
    path: Path,
    rtype: int,
    locate: Callable[[int, bytes], int | None],
    reseal: Callable[[bytes], bytes] = lambda payload: payload,
) -> None:
    """Set to 1 the alert-state byte `locate` finds in the one record of type
    `rtype` it finds one in; `reseal` makes the payload's own checksums
    match again, and the record's CRC is written anew. The byte must have
    been 0 or 2 (ok or firing as stored), so the test proves it hit a state."""
    base = base_of(f"wal/{path.name}") if path.suffix == ".seg" else 0
    records = parse_records(path.read_bytes(), base)
    hits = [
        (lsn, at)
        for lsn, t, payload in records
        if t == rtype and (at := locate(lsn, payload)) is not None
    ]
    [(hit, at)] = hits
    image = []
    for lsn, t, payload in records:
        if lsn == hit:
            assert payload[at] in (OK_CODE, FIRING_CODE), payload[at]
            payload = reseal(payload[:at] + bytes([PENDING_CODE]) + payload[at + 1 :])
        image.append(encode_record(lsn, t, payload))
    path.write_bytes(b"".join(image))


def _refused(directory: Path, reason: str) -> None:
    """A restart over `directory` stops with `reason` and changes no byte."""
    before = _tree(directory)
    with pytest.raises(WALCorrupted, match=reason):
        open_disk_store(directory, [Check("hot", CPU, 0.9)], Receiving(), lambda: 2_000)
    assert _tree(directory) == before


def test_event_log_refuses_a_delivery_stored_with_code_1(tmp_path: Path) -> None:
    directory = _fired(tmp_path)

    def locate(lsn: int, payload: bytes) -> int:
        # DELIVERED: UP_TO|COUNT, then per delivery CHECK, VERSION, then
        # KIND|LSN|STATE|AT (event_log._DELIVERY), ...
        [delivery] = decode_delivered(payload).deliveries
        assert delivery.state is Alert.State.FIRING
        assert _DELIVERY.format == "<BqBq"
        strings = len(_encode_str(delivery.check)) + len(_encode_str(delivery.version))
        return _DELIVERED.size + strings + struct.calcsize("<Bq")

    _set_state_byte(directory / segment_name(0), RecordType.DELIVERED, locate)
    # Recovery names the segment; the rest is the decoder's own wording.
    _refused(directory, rf"^segment 0: unknown check state {PENDING_CODE}$")


def test_decision_codec_refuses_an_alert_change_stored_with_code_1(tmp_path: Path) -> None:
    directory = _fired(tmp_path)

    def locate(lsn: int, payload: bytes) -> int | None:
        # ALERT_CHANGED: TYPE, then BACK|SERIES_ID|FROM|TO (_ALERT_HEAD), ...
        # An entry's LSN is its TYPE byte's file offset.
        changes = [
            e for e in decode_record(lsn, RecordType.EVENTS, payload) if holds(e, AlertChanged)
        ]
        if not changes:
            return None
        [change] = changes
        assert change.event.to_state is Alert.State.FIRING
        assert _ALERT_HEAD.format == "<HQBB"
        type_at = change.lsn - lsn - HEADER_SIZE
        return type_at + 1 + _ALERT_HEAD.size - 1  # TO, the head's last byte

    _set_state_byte(directory / segment_name(0), RecordType.EVENTS, locate)
    _refused(directory, rf"^segment 0: unknown code {PENDING_CODE} in a decision$")


def test_snapshot_codec_refuses_an_open_alert_stored_with_code_1(tmp_path: Path) -> None:
    directory = _fired(tmp_path, segment_size=1)
    [newest] = sorted(directory.glob("wal/*.seg"))[-1:]
    assert newest.name != segment_name(0), "the log did not roll"

    def locate(lsn: int, payload: bytes) -> int:
        # OPEN_ALERTS' decided rows: IDENTITY, GROUP, then LSN|STATE
        # (snapshot_codec._DECIDED); found by the row the codec writes.
        [(identity, group, at_lsn, state)] = snapshot_codec.decode([payload]).open_alerts.decided
        assert state is Alert.State.FIRING
        assert snapshot_codec._DECIDED.format == "<qB"
        row = (
            _encode_str(identity)
            + encode_labels(group)
            + snapshot_codec._DECIDED.pack(at_lsn, FIRING_CODE)
        )
        assert payload.count(row) == 1
        return payload.index(row) + len(row) - 1

    def reseal(payload: bytes) -> bytes:
        # VERSION|BODY_LENGTH|BODY_CRC32 (snapshot_codec._HEAD), then the body.
        head = snapshot_codec._HEAD
        version, length, _ = head.unpack_from(payload)
        body = payload[head.size :]
        return head.pack(version, length, zlib.crc32(body)) + body

    _set_state_byte(newest, RecordType.SNAPSHOT, locate, reseal)
    start = base_of(f"wal/{newest.name}")
    _refused(directory, rf"^segment {start}: unknown state {PENDING_CODE}$")


def test_audit_codec_refuses_a_transition_stored_with_code_1(tmp_path: Path) -> None:
    directory = _fired(tmp_path)

    def locate(lsn: int, payload: bytes) -> int | None:
        # TRANSITION: CHECK, VERSION, GROUP, then FROM|TO|CAUSE|TIMESTAMP
        # (audit_codec._TRANSITION), ...; found by the body the codec writes.
        _, chunk = decode_audit_record(payload)
        transitions = [e for e in decode_write(chunk) if isinstance(e, TransitionEntry)]
        if not transitions:
            return None
        [entry] = transitions
        assert entry.to_state is Alert.State.FIRING
        body = encode_body(entry)
        assert payload.count(body) == 1
        strings = len(_encode_str(entry.check)) + len(_encode_str(entry.version))
        return payload.index(body) + strings + len(encode_labels(entry.group)) + 1  # TO

    _set_state_byte(directory / AUDIT, RecordType.AUDIT, locate)
    _refused(directory, r"^unknown state in audit entry$")


def test_every_refusal_above_flips_a_byte_a_real_writer_wrote(tmp_path: Path) -> None:
    # The control: the same directories, untouched, restart.
    for directory, size in ((tmp_path / "one", 64 << 20), (tmp_path / "rolled", 1)):
        _fired(directory, size)
        with open_disk_store(directory, [Check("hot", CPU, 0.9)], Receiving(), lambda: 2_000):
            pass
