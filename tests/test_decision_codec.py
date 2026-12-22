"""A check's decisions as entries of their sample's EVENTS record.

A sample and the decisions it caused are one unit, `[SeriesDefined?,
SampleAppended, decisions...]`, in one record, so both are durable together
or not at all. Each decision entry holds `BACK`, the bytes from its sample's
entry back to its own: an entry's LSN is its file offset, so the decision's
cause is `lsn - BACK`.

    SERIES_PHASE_CHANGED (3): TYPE u8 | BACK u16 | SERIES_ID u64 | FROM u8 | TO u8
                              | SINCE u64 | COUNT u32 | CHECK str | VERSION str
    ALERT_CHANGED (4):        TYPE u8 | BACK u16 | SERIES_ID u64 | FROM u8 | TO u8
                              | CHECK str | VERSION str | GROUP labels

`str` is `u16 length | UTF-8`; `labels` is the log's `COUNT u32`, then each
name and value as a `str`. Every expected byte below is written by hand from
that layout, never taken from the encoder. The decoders refuse anything the
encoder never writes (one encoding per fact), at two levels: an entry alone
(`decode_entry`, what a `.col` reads), and a whole record (`decode_record`,
which also checks each decision's place: its sample, the identities'
order, the pairing of an alert change with its phase change).
"""

import struct
from typing import Any

import pytest
from hypothesis import event, find, given, settings
from hypothesis import strategies as st
from hypothesis.errors import NoSuchExample

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Cause,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record, encode_events
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from tests.hypothesis_profiles import examples

OK, PENDING, FIRING, RESOLVING = (
    SeriesPhase.OK,
    SeriesPhase.PENDING,
    SeriesPhase.FIRING,
    SeriesPhase.RESOLVING,
)
# A version as Check makes them: 16 hex digits, so the sizes are the
# ones the layout promises, 45 + n and 33 + n + G.
VERSION = "0123456789abcdef"
LSN = 4096
BASE = LSN + HEADER_SIZE  # the LSN of a record's first entry

# The codes, written out: a phase as phases.PHASE_CODE, an alert state as
# kinds.STATE_CODE. Changing one would change what an existing log means.
P_OK, P_PENDING, P_FIRING, P_RESOLVING = 0, 1, 2, 3
S_OK, S_PENDING, S_FIRING = 0, 1, 2
SAMPLE_SIZE = 25

# --- entries by hand ---------------------------------------------------------


def _str(raw: bytes) -> bytes:
    return struct.pack("<H", len(raw)) + raw


def group(*pairs: tuple[bytes, bytes]) -> bytes:
    """Labels as the log writes them: COUNT u32, then NAME and VALUE as u16 strings."""
    return struct.pack("<I", len(pairs)) + b"".join(_str(n) + _str(v) for n, v in pairs)


EMPTY_GROUP = group()  # 4 bytes
DC_X = group((b"dc", b"x"))


def sample_entry(series: int = 7, t: int = 1000, value: float = 1.0) -> bytes:
    return b"\x00" + struct.pack("<QQd", series, t, value)


def definition_entry(series: int = 7) -> bytes:
    """SeriesDefined(series, {"__name__": "cpu"}): u8 count, u8 lengths."""
    return b"\x01" + struct.pack("<QB", series, 1) + b"\x08__name__\x03cpu"


DEFINITION_SIZE = 1 + 9 + 1 + 8 + 1 + 3  # 23


def phase_entry(
    back: int = SAMPLE_SIZE,
    series: int = 7,
    frm: int = P_PENDING,
    to: int = P_FIRING,
    since: int = 980,
    count: int = 3,
    check: bytes = b"cpu_high",
    version: bytes = VERSION.encode(),
) -> bytes:
    return (
        b"\x03"
        + struct.pack("<HQBBQI", back, series, frm, to, since, count)
        + _str(check)
        + _str(version)
    )


def alert_entry(
    back: int = SAMPLE_SIZE + 53,
    series: int = 7,
    frm: int = S_OK,
    to: int = S_FIRING,
    check: bytes = b"cpu_high",
    version: bytes = VERSION.encode(),
    labels: bytes = DC_X,
) -> bytes:
    return (
        b"\x04" + struct.pack("<HQBB", back, series, frm, to) + _str(check) + _str(version) + labels
    )


def _fired(
    series: int = 7, check: str = "cpu_high", version: str = VERSION, window: Window | None = None
) -> SeriesPhaseChanged:
    window = Window(980, 3) if window is None else window
    return SeriesPhaseChanged(check, version, SeriesId(series), PENDING, FIRING, window)


def _alert(
    series: int = 7,
    check: str = "cpu_high",
    version: str = VERSION,
    group: Labels | None = None,
    frm: Alert.State | None = None,
    to: Alert.State | None = None,
) -> AlertChanged:
    return AlertChanged(
        check,
        version,
        Labels.of({"dc": "x"}) if group is None else group,
        SeriesId(series),
        Alert.State.OK if frm is None else frm,
        Alert.State.FIRING if to is None else to,
    )


def _sample(series: int = 7, t: int = 1000, value: float = 1.0) -> SampleAppended:
    return SampleAppended(SeriesId(series), Sample(t, value))


def _decoded(payload: bytes) -> list[Recorded]:
    return list(decode_record(LSN, RecordType.EVENTS, payload))


# --- layout ------------------------------------------------------------------


def test_entry_bytes_by_hand() -> None:
    from gregoreo.facts.infrastructure.wire import EntryType

    assert (EntryType.SERIES_PHASE_CHANGED, EntryType.ALERT_CHANGED) == (3, 4)
    n = len(b"cpu_high")
    phase = (
        b"\x03"
        + b"\x19\x00"  # BACK 25: the sample entry right before
        + b"\x07\x00\x00\x00\x00\x00\x00\x00"  # SERIES_ID 7
        + b"\x01\x02"  # PENDING -> FIRING
        + b"\xd4\x03\x00\x00\x00\x00\x00\x00"  # SINCE 980
        + b"\x03\x00\x00\x00"  # COUNT 3
        + b"\x08\x00cpu_high"
        + b"\x10\x000123456789abcdef"
    )
    alert = (
        b"\x04"
        + b"\x4e\x00"  # BACK 78: the sample (25) and the phase change (53)
        + b"\x07\x00\x00\x00\x00\x00\x00\x00"  # SERIES_ID 7
        + b"\x00\x02"  # OK -> FIRING
        + b"\x08\x00cpu_high"
        + b"\x10\x000123456789abcdef"
        + b"\x01\x00\x00\x00"  # one label
        + b"\x02\x00dc\x01\x00x"
    )
    g = 4 + 4 + 3
    assert len(phase) == 45 + n
    assert len(alert) == 33 + n + g

    unit: list[DomainEvent] = [_sample(), _fired(), _alert()]
    encoded = encode_events(unit)
    assert encoded.data == sample_entry() + phase + alert
    assert encoded.offsets == (0, 25, 78)
    assert encoded.newest == 1000

    # Read back: each decision's cause is its sample's LSN.
    assert _decoded(encoded.data) == [
        Recorded(BASE, unit[0]),
        Recorded(BASE + 25, unit[1], cause=BASE),
        Recorded(BASE + 78, unit[2], cause=BASE),
    ]


def test_an_empty_group_and_an_opened_window_by_hand() -> None:
    # An alert change of a check with no grouping: G is the empty labels, 4
    # bytes. A sample with a definition before it: BACK counts from the
    # sample, not from the start of the unit.
    entered = SeriesPhaseChanged("c", VERSION, SeriesId(9), FIRING, RESOLVING, Window(2000, 1))
    resolved = SeriesPhaseChanged("d", VERSION, SeriesId(9), FIRING, OK, Window(2000, 1))
    closed = AlertChanged(
        "d", VERSION, Labels.of({}), SeriesId(9), Alert.State.FIRING, Alert.State.OK
    )
    # Two checks move the one series, "c" then "d", ascending: "c" waits to
    # resolve, "d" resolves at once and closes its group's alert.
    unit: list[DomainEvent] = [
        SeriesDefined(SeriesId(9), Labels.of({"__name__": "cpu"})),
        _sample(9, 2000, 0.0),
        entered,
        resolved,
        closed,
    ]
    first = phase_entry(25, 9, P_FIRING, P_RESOLVING, 2000, 1, b"c")
    second = phase_entry(25 + 46, 9, P_FIRING, P_OK, 2000, 1, b"d")
    alert = alert_entry(25 + 46 + 46, 9, S_FIRING, S_OK, b"d", labels=EMPTY_GROUP)
    assert len(first) == 45 + 1
    assert len(alert) == 33 + 1 + 4
    expected = definition_entry(9) + sample_entry(9, 2000, 0.0) + first + second + alert
    assert encode_events(unit).data == expected
    sample_lsn = BASE + DEFINITION_SIZE
    assert [r.cause for r in _decoded(expected)] == [None, None, sample_lsn, sample_lsn, sample_lsn]


def test_the_codec_alone_writes_and_reads_an_entry_without_its_type() -> None:
    # decision_codec works on the bytes after TYPE, as the log's other entry
    # codecs do: the log writes the TYPE byte and dispatches on it.
    from gregoreo.facts.infrastructure import decision_codec

    phase = phase_entry()
    assert b"\x03" + decision_codec.encode(_fired(), SAMPLE_SIZE) == phase
    assert b"\x04" + decision_codec.encode(_alert(), 78) == alert_entry()
    padded = b"xx" + phase + b"yy"
    assert decision_codec.decode(3, padded, 3) == (_fired(), SAMPLE_SIZE, 2 + len(phase))
    assert decision_codec.decode(4, alert_entry(), 1) == (_alert(), 78, len(alert_entry()))


@pytest.mark.parametrize(
    ("event_", "back", "match"),
    [
        pytest.param(
            SeriesPhaseChanged(
                "c", VERSION, SeriesId(1), PENDING, OK, Window(1, 1), Cause.SERIES_DROPPED
            ),
            25,
            None,
            id="a dropped series' closing is never a WAL entry",
        ),
        pytest.param(_fired(), 0, None, id="back 0"),
        pytest.param(_fired(), 0x10000, None, id="back past u16"),
        pytest.param(_fired(check="x" * 0x10000), 25, "string too long", id="check too long"),
        pytest.param(_alert(version="v" * 0x10000), 25, "string too long", id="version too long"),
        pytest.param(_fired(window=Window(-1, 1)), 25, None, id="since below 0"),
        pytest.param(_fired(window=Window(2**64, 1)), 25, None, id="since past u64"),
        pytest.param(_fired(window=Window(1, 2**32)), 25, None, id="count past u32"),
    ],
)
def test_what_the_codec_cannot_write_is_refused(
    event_: SeriesPhaseChanged | AlertChanged, back: int, match: str | None
) -> None:
    from gregoreo.facts.infrastructure import decision_codec

    with pytest.raises(ValueError, match=match):
        decision_codec.encode(event_, back)


# --- canonical order, on the way in --------------------------------------------

_D = SeriesDefined(SeriesId(8), Labels.of({"__name__": "cpu"}))


@pytest.mark.parametrize(
    ("unit", "reason"),
    [
        pytest.param(
            [_fired()],
            "a decision not directly after its sample",
            id="a decision with no sample before it",
        ),
        pytest.param(
            [_sample(8), _fired(7)],
            "a decision of another series than its sample",
            id="a decision of another series than its sample",
        ),
        pytest.param(
            [_sample(), _D, _fired()],
            "a decision not directly after its sample",
            id="a definition between a sample and its decision",
        ),
        pytest.param(
            [_sample(), _fired(check="b"), _fired(check="a")],
            "decision identities not ascending",
            id="identities descending",
        ),
        pytest.param(
            [_sample(), _fired(version="b" * 16), _fired(version="a" * 16)],
            "decision identities not ascending",
            id="versions of one name descending",
        ),
        pytest.param(
            [_sample(), _fired(), _fired()],
            "decision identities not ascending",
            id="two phase changes of one identity",
        ),
        pytest.param(
            [_sample(), _alert()],
            "an alert change not after its phase change crossing FIRING",
            id="an alert change without its phase change",
        ),
        pytest.param(
            [_sample(), _fired(), _alert(check="other")],
            "an alert change not after its phase change crossing FIRING",
            id="an alert change after another identity's phase change",
        ),
        pytest.param(
            [
                _sample(),
                SeriesPhaseChanged(
                    "cpu_high", VERSION, SeriesId(7), RESOLVING, FIRING, Window(9, 2)
                ),
                _alert(),
            ],
            "an alert change not after its phase change crossing FIRING",
            id="an alert change after a phase change that does not cross FIRING",
        ),
        pytest.param(
            [_sample(), _fired(), _alert(frm=Alert.State.FIRING, to=Alert.State.OK)],
            "an alert change not after its phase change crossing FIRING",
            id="an alert change crossing FIRING the other way",
        ),
        pytest.param(
            [_sample(), _fired(), _alert(), _alert()],
            "an alert change not after its phase change crossing FIRING",
            id="two alert changes",
        ),
        pytest.param(
            [_sample(), _alert(), _fired()],
            "an alert change not after its phase change crossing FIRING",
            id="the alert change before its phase change",
        ),
    ],
)
def test_encode_events_refuses_a_unit_out_of_canonical_order(unit: list[Any], reason: str) -> None:
    # The encoder never writes what the decoder refuses: one encoding per
    # fact, and a bug in the writer fails the write, not the next restart.
    with pytest.raises(ValueError, match=reason):
        encode_events(unit)


def test_a_sample_s_decisions_are_ordered_by_identity_as_one_string() -> None:
    # One order for one sample's decisions, in the WAL as in the audit: by
    # `check@version` as a string. Not by the tuple (check, version): the two
    # differ for names one of which extends the other ("a" and "a-b": "-"
    # sorts before "@", "" before "-"), and two orders would be two rules
    # for every reader.
    v = VERSION.encode()
    first, second = phase_entry(check=b"a-b"), phase_entry(back=SAMPLE_SIZE + 48, check=b"a")
    assert len(first) == 45 + 3
    unit: list[DomainEvent] = [_sample(), _fired(check="a-b"), _fired(check="a")]
    assert encode_events(unit).data == sample_entry() + first + second
    assert [r.event for r in _decoded(sample_entry() + first + second)] == unit
    with pytest.raises(ValueError, match="decision identities not ascending"):
        encode_events([_sample(), _fired(check="a"), _fired(check="a-b")])
    tuple_order = (
        sample_entry()
        + phase_entry(check=b"a", version=v)
        + phase_entry(back=SAMPLE_SIZE + 46, check=b"a-b", version=v)
    )
    with pytest.raises(WALCorrupted, match="not ascending"):
        _decoded(tuple_order)


def test_identities_ascend_per_sample_not_per_record() -> None:
    # Two units in one record (as pack_events joins them): the second
    # sample's decisions start the order again.
    first: list[DomainEvent] = [_sample(7, 1000), _fired(7, check="b")]
    second: list[DomainEvent] = [_sample(8, 1001), _fired(8, check="a")]
    payload = encode_events(first).data + encode_events(second).data
    assert payload == (
        sample_entry(7, 1000)
        + phase_entry(check=b"b")
        + sample_entry(8, 1001)
        + phase_entry(series=8, check=b"a")
    )
    second_sample = BASE + 25 + 46
    assert [r.cause for r in _decoded(payload)] == [None, BASE, None, second_sample]
    # One list holding both units encodes to the same bytes: BACK is counted
    # from the nearest sample before each decision.
    assert encode_events(first + second).data == payload


# --- round trip ------------------------------------------------------------------

# The sample-caused moves of the series lifecycle, written out here rather
# than read from phases.TRANSITIONS: (from, to, opens a window).
LEGAL = [
    (OK, PENDING, True),
    (PENDING, OK, False),
    (PENDING, FIRING, False),
    (OK, FIRING, False),
    (FIRING, RESOLVING, True),
    (RESOLVING, FIRING, False),
    (RESOLVING, OK, False),
    (FIRING, OK, False),
    (PENDING, PENDING, True),
    (RESOLVING, RESOLVING, True),
]
# Which moves an alert change may follow: the group's first in and last out.
ALERT_AFTER = {
    (OK, FIRING): (Alert.State.OK, Alert.State.FIRING),
    (PENDING, FIRING): (Alert.State.OK, Alert.State.FIRING),
    (FIRING, OK): (Alert.State.FIRING, Alert.State.OK),
    (RESOLVING, OK): (Alert.State.FIRING, Alert.State.OK),
}

_TEXT = st.text(max_size=4)
_VERSION_TEXT = st.text(alphabet=st.characters(codec="utf-8", blacklist_characters="@"), max_size=4)
_LABELS = st.dictionaries(st.text(min_size=1, max_size=3), st.text(max_size=3), max_size=2).map(
    Labels.of
)


@st.composite
def decisions_of(draw: st.DrawFn, series: SeriesId) -> list[Any]:
    """A sample's decisions in canonical order: identities ascending, each a
    phase change, then its alert change when the move crosses FIRING."""
    # By `check@version` as one string; a version holds no "@" (a real one
    # is 16 hex digits), so distinct identities are distinct strings.
    identities = sorted(
        draw(st.sets(st.tuples(_TEXT, _VERSION_TEXT), max_size=3)),
        key=lambda i: f"{i[0]}@{i[1]}",
    )
    out: list[SeriesPhaseChanged | AlertChanged] = []
    for check, version in identities:
        frm, to, opens = draw(st.sampled_from(LEGAL))
        since = draw(st.sampled_from([0, 1, 2**63, 2**64 - 1]) | st.integers(0, 2**64 - 1))
        count = 1 if opens else draw(st.sampled_from([1, 2, 2**32 - 1]) | st.integers(1, 2**32 - 1))
        change = SeriesPhaseChanged(check, version, series, frm, to, Window(since, count))
        out.append(change)
        event(f"edge: {change.edge.name}")
        if (frm, to) in ALERT_AFTER and draw(st.booleans()):
            a, b = ALERT_AFTER[frm, to]
            out.append(AlertChanged(check, version, draw(_LABELS), series, a, b))
            event("an alert change")
    return out


@st.composite
def units(draw: st.DrawFn) -> list[list[Any]]:
    """One record's units: [SeriesDefined?, SampleAppended, decisions...] each."""
    out = []
    for _ in range(draw(st.integers(1, 4))):
        series = SeriesId(draw(st.integers(1, 3)))
        unit: list[SeriesDefined | SampleAppended | SeriesPhaseChanged | AlertChanged] = []
        if draw(st.booleans()):
            unit.append(SeriesDefined(series, Labels.of({"__name__": "cpu"})))
        t = draw(st.integers(0, 2**64 - 1))
        unit.append(SampleAppended(series, Sample(t, draw(st.floats(allow_nan=False)))))
        unit += draw(decisions_of(series))
        out.append(unit)
    return out


def test_a_drawn_version_is_always_encodable_text() -> None:
    # st.characters() alone draws lone surrogates (U+D800..U+DFFF), which no
    # UTF-8 encoder takes: Hypothesis found version="\ud800" and the round
    # trip failed on input a real check can never make. A search for one
    # must come up empty.
    def lone_surrogate(text: str) -> bool:
        return any(0xD800 <= ord(c) <= 0xDFFF for c in text)

    with pytest.raises(NoSuchExample):
        find(_VERSION_TEXT, lone_surrogate, settings=settings(max_examples=2_000, database=None))


@settings(max_examples=examples(200), deadline=None)
@given(units())
def test_round_trip(record_units: list[list[Any]]) -> None:
    encoded = [encode_events(unit) for unit in record_units]
    payload = b"".join(e.data for e in encoded)
    recorded = _decoded(payload)

    expected, start = [], BASE
    for unit, e in zip(record_units, encoded, strict=True):
        [sample_at] = [
            o for o, x in zip(e.offsets, unit, strict=True) if isinstance(x, SampleAppended)
        ]
        for offset, x in zip(e.offsets, unit, strict=True):
            is_decision = isinstance(x, SeriesPhaseChanged | AlertChanged)
            expected.append(Recorded(start + offset, x, start + sample_at if is_decision else None))
        start += len(e.data)
    assert recorded == expected
    # And what was read encodes back to the same bytes, in one list.
    assert encode_events([r.event for r in recorded]).data == payload


# --- refusals: a whole record --------------------------------------------------

_CONTROL = sample_entry() + phase_entry() + alert_entry()


def test_the_control_for_the_damaged_records_is_valid() -> None:
    assert [r.event for r in _decoded(_CONTROL)] == [_sample(), _fired(), _alert()]


_TWO_IDS = sample_entry() + phase_entry(check=b"a") + phase_entry(back=25 + 46, check=b"b")
_RESOLVING_CANCELLED = phase_entry(frm=P_RESOLVING, to=P_FIRING, count=2)


@pytest.mark.parametrize(
    ("control", "damaged"),
    [
        pytest.param(
            _CONTROL,
            sample_entry() + phase_entry(back=26) + alert_entry(),
            id="BACK one past its sample",
        ),
        pytest.param(
            _CONTROL,
            sample_entry() + phase_entry(back=24) + alert_entry(),
            id="BACK one short of its sample",
        ),
        pytest.param(
            definition_entry() + sample_entry() + phase_entry(),
            definition_entry() + sample_entry() + phase_entry(back=25 + DEFINITION_SIZE),
            id="BACK onto a definition",
        ),
        pytest.param(
            sample_entry(7, 1) + sample_entry(7, 2) + phase_entry(),
            sample_entry(7, 1) + sample_entry(7, 2) + phase_entry(back=50),
            id="BACK onto an earlier sample with another between",
        ),
        pytest.param(
            sample_entry(8) + phase_entry(series=8),
            sample_entry(8) + phase_entry(series=7),
            id="BACK onto another series' sample",
        ),
        pytest.param(
            sample_entry() + phase_entry(),
            phase_entry() + sample_entry(),
            id="a decision before any sample",
        ),
        pytest.param(
            sample_entry() + phase_entry() + definition_entry(8) + sample_entry(8),
            sample_entry() + definition_entry(8) + phase_entry(back=25 + DEFINITION_SIZE),
            id="a definition between a sample and its decision",
        ),
        pytest.param(
            _TWO_IDS,
            sample_entry() + phase_entry(check=b"b") + phase_entry(back=25 + 46, check=b"a"),
            id="identities descending",
        ),
        pytest.param(
            _TWO_IDS,
            sample_entry() + phase_entry(check=b"a") + phase_entry(back=25 + 46, check=b"a"),
            id="two phase changes of one identity",
        ),
        pytest.param(
            _CONTROL,
            sample_entry() + alert_entry(back=25),
            id="an alert change without its phase change",
        ),
        pytest.param(
            _CONTROL,
            sample_entry() + phase_entry() + alert_entry(check=b"other"),
            id="an alert change after another identity's phase change",
        ),
        pytest.param(
            sample_entry() + _RESOLVING_CANCELLED,
            sample_entry() + _RESOLVING_CANCELLED + alert_entry(),
            id="an alert change with a phase change that does not cross FIRING",
        ),
        pytest.param(
            _CONTROL,
            sample_entry() + phase_entry() + alert_entry(frm=S_FIRING, to=S_OK),
            id="an alert change crossing FIRING the other way",
        ),
        pytest.param(
            _CONTROL,
            _CONTROL + alert_entry(back=25 + 53 + 52),
            id="two alert changes",
        ),
    ],
)
def test_record_refusals(control: bytes, damaged: bytes) -> None:
    _decoded(control)  # the control decodes: the damage is what is refused
    with pytest.raises(WALCorrupted):
        _decoded(damaged)


# --- refusals: an entry ----------------------------------------------------------


@pytest.mark.parametrize(
    ("control", "damaged"),
    [
        pytest.param(phase_entry(), phase_entry(frm=P_OK, to=P_RESOLVING), id="OK -> RESOLVING"),
        pytest.param(
            phase_entry(), phase_entry(frm=P_FIRING, to=P_PENDING), id="FIRING -> PENDING"
        ),
        pytest.param(phase_entry(), phase_entry(frm=P_OK, to=P_OK), id="staying in OK"),
        pytest.param(phase_entry(), phase_entry(frm=P_FIRING, to=P_FIRING), id="staying in FIRING"),
        pytest.param(phase_entry(), phase_entry(frm=4), id="an unknown phase"),
        pytest.param(phase_entry(), phase_entry(count=0), id="count 0"),
        pytest.param(
            phase_entry(), phase_entry(back=0), id="BACK 0, which no entry is written with"
        ),
        pytest.param(alert_entry(), alert_entry(back=0), id="alert BACK 0"),
        pytest.param(
            phase_entry(frm=P_OK, to=P_PENDING, count=1),
            phase_entry(frm=P_OK, to=P_PENDING, count=2),
            id="count 2 on an opened window",
        ),
        pytest.param(
            phase_entry(frm=P_PENDING, to=P_PENDING, count=1),
            phase_entry(frm=P_PENDING, to=P_PENDING, count=2),
            id="count 2 on a restarted window",
        ),
        pytest.param(phase_entry(), phase_entry(check=b"\xff"), id="check not UTF-8"),
        pytest.param(phase_entry(), phase_entry(version=b"\xc3"), id="version not UTF-8"),
        pytest.param(phase_entry(), phase_entry() + b"\x00", id="trailing byte"),
        pytest.param(alert_entry(), alert_entry(frm=S_OK, to=S_OK), id="alert OK -> OK"),
        pytest.param(
            alert_entry(), alert_entry(frm=S_FIRING, to=S_FIRING), id="alert FIRING -> FIRING"
        ),
        pytest.param(alert_entry(), alert_entry(to=S_PENDING), id="alert OK -> PENDING"),
        pytest.param(alert_entry(), alert_entry(to=9), id="an unknown alert state"),
        pytest.param(
            alert_entry(),
            alert_entry(labels=group((b"b", b"1"), (b"a", b"2"))),
            id="group labels not sorted",
        ),
        pytest.param(
            alert_entry(),
            alert_entry(labels=group((b"a", b"1"), (b"a", b"2"))),
            id="group label name twice",
        ),
        pytest.param(
            alert_entry(), alert_entry(labels=group((b"\xff", b"1"))), id="group not UTF-8"
        ),
        pytest.param(alert_entry(), alert_entry() + b"\x00", id="alert trailing byte"),
    ],
)
def test_entry_refusals(control: bytes, damaged: bytes) -> None:
    from gregoreo.facts.infrastructure.event_log import decode_entry

    lsn = BASE + 100
    decode_entry(lsn, control)  # the control decodes alone
    with pytest.raises(WALCorrupted):
        decode_entry(lsn, damaged)
    # And inside a record, after the sample (and the phase change) its BACK
    # points at. A trailing byte there is the start of a next entry, cut
    # short, so it is refused all the same.
    head = _head_of(control)
    _decoded(head + control)
    with pytest.raises(WALCorrupted):
        _decoded(head + damaged)


def _head_of(entry: bytes) -> bytes:
    """What a decision entry with the default BACK follows in its record: the
    sample, and for an alert change its phase change too."""
    return sample_entry() + (phase_entry() if entry[0] == 4 else b"")


@pytest.mark.parametrize("entry", [phase_entry(), alert_entry()], ids=["phase", "alert"])
def test_an_entry_truncated_at_any_byte_is_refused(entry: bytes) -> None:
    from gregoreo.facts.infrastructure.event_log import decode_entry

    decode_entry(BASE + 100, entry)
    head = _head_of(entry)
    whole = head + entry
    _decoded(whole)
    for cut in range(1, len(entry)):
        with pytest.raises(WALCorrupted):
            decode_entry(BASE + 100, entry[:cut])
        with pytest.raises(WALCorrupted):
            _decoded(whole[: len(head) + cut])


def test_decode_entry_refuses_what_is_not_one_non_sample_entry() -> None:
    from gregoreo.facts.infrastructure.event_log import decode_entry

    for item in (b"", sample_entry(), phase_entry() + phase_entry(), b"\x09"):
        with pytest.raises(WALCorrupted):
            decode_entry(BASE + 100, item)


def test_decode_entry_reads_one_alone() -> None:
    # Cut out of a record the encoder wrote for a unit, each entry decodes
    # alone, at its own LSN, to what the whole record says, the cause
    # included: what a `.col` does with the non-sample entries it stores.
    from gregoreo.facts.infrastructure.event_log import decode_entry

    definition = SeriesDefined(SeriesId(7), Labels.of({"__name__": "cpu"}))
    unit: list[DomainEvent] = [definition, _sample(), _fired(), _alert()]
    encoded = encode_events(unit)
    assert encoded.data == definition_entry() + sample_entry() + phase_entry() + alert_entry()
    at = BASE + DEFINITION_SIZE  # the sample's LSN
    expected = {
        0: Recorded(BASE, definition),
        2: Recorded(at + 25, _fired(), cause=at),
        3: Recorded(at + 78, _alert(), cause=at),
    }
    bounds = [*encoded.offsets, len(encoded.data)]
    for i, want in expected.items():
        item = encoded.data[bounds[i] : bounds[i + 1]]
        assert decode_entry(want.lsn, item) == want


@pytest.mark.parametrize("entry", [phase_entry(), alert_entry()], ids=["phase", "alert"])
def test_decode_entry_refuses_a_cause_before_the_log_s_start(entry: bytes) -> None:
    # Read alone, a decision's cause is its LSN less BACK. A cause at LSN 0
    # is the log's first byte; one below it names a sample no log holds,
    # and no writer puts an entry there.
    from gregoreo.facts.infrastructure.event_log import decode_entry

    (back,) = struct.unpack_from("<H", entry, 1)
    assert decode_entry(back, entry).cause == 0  # the control: the cause at LSN 0
    with pytest.raises(WALCorrupted, match="before the log's start"):
        decode_entry(back - 1, entry)
