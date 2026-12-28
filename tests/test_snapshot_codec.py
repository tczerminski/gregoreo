"""Check state and snapshots as bytes (docs/adr/0026): explicit layouts, never pickle."""

import dataclasses
import itertools
import random
import struct
import zlib
from collections.abc import Callable
from typing import Any

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    DeliveryFailed,
    ErrorValue,
    Labels,
    QuarantineCause,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    CheckClosing,
    Duration,
    Samples,
    SeriesPhase,
    SeriesState,
)
from gregoreo.facts.domain.checks.base import MalformedState
from gregoreo.facts.domain.checks.definition import CheckDefined, canonical
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    encode_check_quarantined,
    encode_delivery_failed,
)
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from tests import bundle_bytes, definitions_section
from tests.check_facts import NEW, NEW_IDENTITY, UP_DEFINED, UP_IDENTITY

OK, FIRING = Alert.State.OK, Alert.State.FIRING


class AnyLabels(dict[SeriesId, Labels]):
    """Labels for every series, as a registry that knows them all would give."""

    def __missing__(self, series_id: SeriesId) -> Labels:
        return Labels.of({"__name__": "cpu", "id": str(series_id)})


# --- check state ------------------------------------------------------------


@pytest.mark.parametrize(
    "state",
    [
        SeriesState.OK(),
        SeriesState.Pending(Window(5, 1), 9),
        SeriesState.Resolving(Window(0, 3), 2**64 - 1),
        SeriesState.Firing(7),
    ],
)
def test_series_state_round_trips(state: SeriesState.Variant) -> None:
    assert SeriesState.decode(SeriesState.encode(state)) == state


@pytest.mark.parametrize("count", [1, 2, 2**32 - 1])
def test_state_codec_round_trips_count(count: int) -> None:
    # The count goes with its window's start: both of a PENDING or RESOLVING
    # window, so a restart in the middle of one carries on counting.
    for state in (
        SeriesState.Pending(Window(40, count), 50),
        SeriesState.Resolving(Window(40, count), 50),
    ):
        assert SeriesState.decode(SeriesState.encode(state)) == state


@pytest.mark.parametrize(
    ("has_since", "count"),
    [(1, 0), (0, 1), (0, 2**32 - 1)],
    ids=["since without a count", "count without since", "big count without since"],
)
def test_state_decoder_refuses_inconsistent_count(has_since: int, count: int) -> None:
    # PHASE|HAS_SINCE|SINCE|COUNT|HAS_LAST_SEEN|LAST_SEEN: a window has a
    # start and at least one sample, and no window has neither. Both other
    # mixes would decode to a state evaluate never makes.
    data = struct.pack("<BBQIBQ", 1, has_since, 0, count, 1, 5)
    with pytest.raises(MalformedState, match="count"):
        SeriesState.decode(data)


@pytest.mark.parametrize(
    ("phase", "has_since", "count"),
    [
        (SeriesPhase.PENDING, 0, 0),
        (SeriesPhase.RESOLVING, 0, 0),
        (SeriesPhase.OK, 1, 1),
        (SeriesPhase.FIRING, 1, 1),
    ],
    ids=[
        "PENDING without a window",
        "RESOLVING without a window",
        "OK with a window",
        "FIRING with a window",
    ],
)
def test_state_decoder_refuses_a_window_its_phase_does_not_have(
    phase: SeriesPhase, has_since: int, count: int
) -> None:
    # PENDING and RESOLVING wait out a debounce, so they always carry a
    # window; OK and FIRING never do. A PENDING state without a window would
    # crash the next Duration evaluate (now - None), and an OK state with one
    # would be a second encoding of OK.
    code = {
        SeriesPhase.OK: 0,
        SeriesPhase.PENDING: 1,
        SeriesPhase.FIRING: 2,
        SeriesPhase.RESOLVING: 3,
    }[phase]
    data = struct.pack("<BBQIBQ", code, has_since, 0, count, 1, 5)
    with pytest.raises(MalformedState, match="window"):
        SeriesState.decode(data)


def test_none_and_zero_are_different_states() -> None:
    # None is encoded explicitly: a sample last seen at 0 is not no sample seen.
    none = SeriesState.encode(SeriesState.OK(None))
    zero = SeriesState.encode(SeriesState.OK(0))
    assert none != zero
    for data in (none, zero):  # both are states evaluate can make, so both decode
        SeriesState.decode(data)


@pytest.mark.parametrize(
    ("phase", "has_since", "count"),
    [
        (SeriesPhase.PENDING, 1, 1),
        (SeriesPhase.FIRING, 0, 0),
        (SeriesPhase.RESOLVING, 1, 1),
    ],
    ids=["PENDING", "FIRING", "RESOLVING"],
)
def test_state_decoder_refuses_a_phase_entered_by_no_sample(
    phase: SeriesPhase, has_since: int, count: int
) -> None:
    # Only OK is a state before any sample; every other phase is entered by
    # one, so it has a last sample. Without it the gap rule would measure from
    # nothing: a state evaluate never makes, refused, not repaired.
    code = {SeriesPhase.PENDING: 1, SeriesPhase.FIRING: 2, SeriesPhase.RESOLVING: 3}[phase]
    data = struct.pack("<BBQIBQ", code, has_since, 0, count, 0, 0)
    with pytest.raises(MalformedState):
        SeriesState.decode(data)


# The state's bytes, enumerated: every phase code with each flag, the count,
# the window's start and the last sample at 0 or 1, 128 byte strings in all.
# Decoded are exactly the states' own bytes, by hand from the layout's rules:
# OK with no window, with or without a last sample (3); FIRING with no
# window and a last sample (2); PENDING and RESOLVING with a window of one
# sample and a last sample (4 each). Fields: (code, has_since, has_last,
# count, since, last_seen).
STATE_BYTES = [
    (0, 0, 0, 0, 0, 0),
    (0, 0, 1, 0, 0, 0),
    (0, 0, 1, 0, 0, 1),
    (2, 0, 1, 0, 0, 0),
    (2, 0, 1, 0, 0, 1),
    *((code, 1, 1, 1, since, last) for code in (1, 3) for since in (0, 1) for last in (0, 1)),
]


def test_exactly_the_states_own_bytes_decode_and_each_re_encodes_the_same() -> None:
    decoded = []
    for fields in itertools.product(range(4), (0, 1), (0, 1), (0, 1), (0, 1), (0, 1)):
        code, has_since, has_last, count, since, last_seen = fields
        data = struct.pack("<BBQIBQ", code, has_since, since, count, has_last, last_seen)
        try:
            state = SeriesState.decode(data)
        except MalformedState:
            continue
        assert SeriesState.encode(state) == data, fields
        decoded.append(fields)
    assert decoded == sorted(STATE_BYTES)
    assert len(decoded) == 13


@pytest.mark.parametrize(
    ("decode", "data"),
    [
        (SeriesState.decode, b""),
        (SeriesState.decode, SeriesState.encode(SeriesState.OK())[:-1]),
        (SeriesState.decode, SeriesState.encode(SeriesState.OK()) + b"x"),
        (SeriesState.decode, b"\x09" + bytes(22)),  # unknown phase
        (SeriesState.decode, b"\x00\x02" + bytes(21)),  # a flag that is neither 0 nor 1
        (SeriesState.decode, b"\x00\x00" + b"\x01" + bytes(20)),  # None with a value
    ],
)
def test_malformed_check_state_is_refused(
    decode: Callable[[bytes], SeriesState.Variant], data: bytes
) -> None:
    with pytest.raises(MalformedState):
        decode(data)


# --- a check's snapshot -----------------------------------------------------


def _events(
    rng: random.Random, series: tuple[int, int, int] = (1, 2, 3), count: int = 120
) -> list[Recorded]:
    entries: list[Recorded] = []
    lsn = 0
    for s in series:
        entries.append(Recorded(lsn, SeriesDefined(SeriesId(s), AnyLabels()[SeriesId(s)])))
        lsn += 100
    ts = dict.fromkeys(series, 0)
    for _ in range(count):
        s = rng.choice(series)
        ts[s] += rng.randint(1, 30)
        entries.append(Recorded(lsn, SampleAppended(SeriesId(s), Sample(ts[s], rng.random() * 10))))
        lsn += 100
    return entries


@pytest.mark.parametrize(
    "make",
    [
        lambda: Check(
            "hot", {"__name__": "cpu"}, 5.0, debounce=Duration(40), resolve_debounce=Duration(25)
        ),
        lambda: Check("hot", {"__name__": "cpu"}, 5.0, Duration(40), Duration(25), max_gap=20),
        lambda: Check("hot", {"__name__": "cpu"}, 5.0, Samples(3)),
        lambda: Check("hot", {"__name__": "cpu"}, 5.0, Duration(40), independent_by=["id"]),
    ],
)
@pytest.mark.parametrize("seed", range(5))
def test_check_restored_from_its_snapshot_decides_like_the_original(
    make: Callable[[], Check], seed: int
) -> None:
    entries = _events(random.Random(seed))
    k = len(entries) // 2
    original = make()
    for e in entries[:k]:
        original.apply(e)
    original.drain()

    restored = make()
    labels = AnyLabels()
    restored.restore(original.snapshot(), labels)
    assert restored.states() == original.states()
    assert restored.alerts() == original.alerts()

    for e in entries[k:]:
        original.apply(e)
        restored.apply(e)
    assert restored.drain() == original.drain()
    assert restored.states() == original.states()


def test_restore_replaces_series_and_leaves_the_outbox() -> None:
    # `drain` empties the outbox it answers, so a twin fed the same says what it held.
    check, twin = (Check("hot", {"__name__": "cpu"}, 5.0) for _ in range(2))
    for e in _events(random.Random(1)):
        check.apply(e)
        twin.apply(e)
    pending = twin.drain()
    assert pending

    other = Check("hot", {"__name__": "cpu"}, 5.0)
    other.apply(Recorded(0, SeriesDefined(SeriesId(9), AnyLabels()[SeriesId(9)])))
    snapshot = other.snapshot()
    check.restore(snapshot, AnyLabels())
    assert list(check.states()) == [9]  # the old series are gone
    assert check.drain() == pending


def test_restore_refuses_a_series_without_labels_and_changes_nothing() -> None:
    check = Check("hot", {"__name__": "cpu"}, 5.0)
    check.apply(Recorded(0, SeriesDefined(SeriesId(1), AnyLabels()[SeriesId(1)])))
    data = check.snapshot()
    target = Check("hot", {"__name__": "cpu"}, 5.0)
    with pytest.raises(MalformedState):
        target.restore(data, {})
    assert target.states() == {}


@pytest.mark.parametrize("cut", [0, 3, 5, 14])
def test_truncated_check_snapshot_is_refused(cut: int) -> None:
    check = Check("hot", {"__name__": "cpu"}, 5.0)
    check.apply(Recorded(0, SeriesDefined(SeriesId(1), AnyLabels()[SeriesId(1)])))
    with pytest.raises(MalformedState):
        Check("hot", {"__name__": "cpu"}, 5.0).restore(check.snapshot()[:cut], AnyLabels())


def test_check_snapshot_with_trailing_bytes_or_unsorted_series_is_refused() -> None:
    check = Check("hot", {"__name__": "cpu"}, 5.0)
    for s in (1, 2):
        check.apply(Recorded(0, SeriesDefined(SeriesId(s), AnyLabels()[SeriesId(s)])))
    data = check.snapshot()
    target = Check("hot", {"__name__": "cpu"}, 5.0)
    with pytest.raises(MalformedState):
        target.restore(data + b"x", AnyLabels())
    # the same two entries, swapped: not what snapshot() writes
    count, size = struct.unpack_from("<I", data)[0], (len(data) - 4) // 2
    swapped = data[:4] + data[4 + size :] + data[4 : 4 + size]
    assert count == 2
    with pytest.raises(MalformedState):
        target.restore(swapped, AnyLabels())


# --- alerts, decided or owed ------------------------------------------------


def _group(sid: int) -> Labels:
    return Labels.of({"id": str(sid)})


def _transition(
    check: str,
    version: str,
    sid: int,
    lsn: int,
    to: Alert.State,
    labels: Labels | None = None,
    value: float | None = 1.5,
    cause: Cause = Cause.SAMPLE,
) -> AlertTransition:
    return AlertTransition(
        check,
        version,
        _group(sid),
        FIRING if to is OK else OK,
        to,
        lsn,
        lsn * 2,
        SeriesId(sid),
        labels or AnyLabels()[SeriesId(sid)],
        value,
        cause,
    )


# --- the snapshot -----------------------------------------------------------


BOOM = ErrorValue("ZeroDivisionError", "float division by zero")
# A quarantine with its cause, at a failed LSN below the fact's (3000).
_QUARANTINED = CheckQuarantined(
    "a@v1",
    2900,
    QuarantineCause(Labels.of({"__name__": "cpu", "é": "ü"}), 7, float("inf"), 2900),
    BOOM,
    1_700_000_000_000,
)
# A removed check's closing failed: no group (DeliveryFailed.group None).
_FAILED = DeliveryFailed("gone", "v0", None, 50, ErrorValue("OSError", ""), 1)


# A check with a section is in force, so its definition is in the snapshot too.
_A, _B = (CheckDefined.of(canonical(Check(name, {}, 0.5)), 7) for name in ("a", "b"))


def _snapshot(**kw: Any) -> Snapshot:
    fields: dict[str, Any] = dict(
        lsn=4096,
        checks={_A.identity: b"\x01\x02", _B.identity: b""},
        definitions={"a": Recorded(90, _A), "b": Recorded(95, _B, context=(40,))},
        newest_end=70,
        owed=(
            CheckClosing("gone", "v0", 50),
            _transition("a", "v1", 1, 100, FIRING),
            _transition("a", "v1", 2, 110, OK, Labels.of({"é": "ü", "x": ""})),
        ),
        open_alerts=OpenAlertsState(
            ((_A.identity, _group(1), 100, FIRING), (_A.identity, _group(2), 110, OK))
        ),
        last_timestamps={SeriesId(1): 10, SeriesId(2): 2**64 - 1},
        scrapers_config=ScrapersConfig("gregoreo_cluster", "__replica__", 30_000),
        scraping_leaders={"prod-eu": ("prometheus-0", 1_000), "prød": ("b", 2**64 - 1)},
        problems=(Recorded(3000, _QUARANTINED), Recorded(3500, _FAILED)),
    )
    fields.update(kw)
    return Snapshot(**fields)


def _sections(**blobs: bytes) -> dict[str, Any]:
    """A section of each check named, the definition that puts it in force, and an alert of it."""
    facts = {name: CheckDefined.of(canonical(Check(name, {}, 0.5)), 7) for name in blobs}
    return {
        "checks": {facts[name].identity: blob for name, blob in blobs.items()},
        "definitions": {
            name: Recorded(200 + at, facts[name]) for at, name in enumerate(sorted(blobs))
        },
        "open_alerts": OpenAlertsState(
            tuple((facts[name].identity, _group(1), 300, FIRING) for name in sorted(blobs))
        ),
    }


def _empty() -> Snapshot:
    return Snapshot(6, {}, (), OpenAlertsState(()), {})


@pytest.mark.parametrize(
    "changed",
    [
        {},
        dict(owed=()),
        # No scrapers' config, with the leaders of the last one: kept, so
        # setting it again starts from them (docs/adr/0034).
        dict(scrapers_config=None),
        dict(scraping_leaders={}),
        # The open problems (problems as facts): none, a quarantine without a
        # cause, a failing delivery of an alert (a group, the empty one).
        dict(problems=()),
        dict(problems=(Recorded(3000, dataclasses.replace(_QUARANTINED, cause=None)),)),
        dict(problems=(Recorded(1, dataclasses.replace(_FAILED, group=Labels.of({}))),)),
        # A quarantine with a second fact failing earlier (an L' recovery wrote).
        dict(
            problems=(
                Recorded(3000, _QUARANTINED),
                Recorded(3100, dataclasses.replace(_QUARANTINED, failed_lsn=5, cause=None)),
            )
        ),
    ],
)
def test_snapshot_round_trips(changed: dict[str, Any]) -> None:
    _round_trips(_snapshot(**changed))


def test_an_empty_snapshot_round_trips() -> None:
    _round_trips(_empty())


def _round_trips(snapshot: Snapshot) -> None:
    payloads = snapshot_codec.encode(snapshot)
    assert all(0 < len(p) <= MAX_PAYLOAD_SIZE for p in payloads)
    assert snapshot_codec.decode(payloads) == snapshot


def test_snapshot_round_trips_across_many_payloads() -> None:
    series = [SeriesId(i) for i in range(5_000)]
    states = b"".join(struct.pack("<QI", s, 19) + bytes(19) for s in series)
    snapshot = _snapshot(
        **_sections(hot=states),
        last_timestamps={s: 1_000 + s for s in series},
        owed=tuple(_transition("a", "v1", s, 100 + s, FIRING) for s in series[:500]),
    )
    payloads = snapshot_codec.encode(snapshot)
    assert len(payloads) > 1
    assert all(len(p) <= MAX_PAYLOAD_SIZE for p in payloads)
    assert snapshot_codec.decode(payloads) == snapshot


def test_encoding_is_deterministic_whatever_the_dict_order() -> None:
    a = _snapshot(**_sections(a=b"1", b=b"2"))
    b = _snapshot(**_sections(b=b"2", a=b"1"))
    assert snapshot_codec.encode(a) == snapshot_codec.encode(b)
    a = _snapshot(scraping_leaders={"x": ("a", 1), "y": ("b", 2)})
    b = _snapshot(scraping_leaders={"y": ("b", 2), "x": ("a", 1)})
    assert snapshot_codec.encode(a) == snapshot_codec.encode(b)


def test_a_snapshot_has_no_scrapers_section_unless_given_one() -> None:
    # What every snapshot was before scraping clusters: no scrapers' config, no leaders.
    assert (_empty().scrapers_config, _empty().scraping_leaders) == (None, {})


def test_a_snapshot_has_no_problems_unless_given_them() -> None:
    assert _empty().problems == ()


def test_problems_are_written_in_lsn_order_whatever_the_order_given() -> None:
    # The store gives them sorted (Problems.state); the codec does not rely on it.
    a = _snapshot(problems=(Recorded(3000, _QUARANTINED), Recorded(3500, _FAILED)))
    b = _snapshot(problems=(Recorded(3500, _FAILED), Recorded(3000, _QUARANTINED)))
    assert snapshot_codec.encode(a) == snapshot_codec.encode(b)


def test_truncated_snapshot_payload_is_corruption() -> None:
    (payload,) = snapshot_codec.encode(_snapshot())
    for cut in range(len(payload)):
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode([payload[:cut]])


def test_a_missing_or_extra_or_misshapen_payload_is_corruption() -> None:
    snapshot = _snapshot(**_sections(hot=bytes(150_000)))
    payloads = snapshot_codec.encode(snapshot)
    assert len(payloads) >= 3
    for damaged in (
        payloads[:-1],  # the tail is missing
        payloads[1:],  # the head is missing
        payloads[:1] + payloads[2:],  # one from the middle
        [*payloads, b"x"],  # something extra
        [*payloads, b""],
        [payloads[0][:-1], payloads[1][:-1]],  # a split the encoder never makes
        [],
    ):
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode(damaged)


def test_unknown_format_version_is_corruption() -> None:
    (payload,) = snapshot_codec.encode(_empty())
    with pytest.raises(WALCorrupted):
        snapshot_codec.decode([bytes([payload[0] + 1]) + payload[1:]])


def test_an_unencodable_snapshot_is_a_value_error() -> None:
    with pytest.raises(ValueError, match="snapshot can't be encoded"):
        snapshot_codec.encode(_snapshot(last_timestamps={SeriesId(1): -1}))
    with pytest.raises(ValueError, match="string too long for the log"):
        snapshot_codec.encode(_snapshot(scraping_leaders={"x" * 70_000: ("a", 0)}))
    with pytest.raises(ValueError, match="not a notification: 'not a notification'"):
        snapshot_codec.encode(_snapshot(owed=("not a notification",)))
    with pytest.raises(ValueError, match="snapshot can't be encoded"):
        snapshot_codec.encode(_snapshot(scraping_leaders={"c": ("a", -1)}))


# --- bytes the encoder never writes: each is refused, none decodes to something else ---


def _str(s: str) -> bytes:
    raw = s.encode()
    return struct.pack("<H", len(raw)) + raw


_POS = struct.pack("<q", 6)  # above the LSN 5 of `_alert`
_ZERO = struct.pack("<I", 0)
_LABELS_NONE = _ZERO


_NO_SCRAPERS = b"\x00"
_NO_DEFINITIONS = bytes(8 + 4)  # no newest end and a count of none


def _stream(body: bytes, version: int = 11) -> list[bytes]:
    return [struct.pack("<BQI", version, len(body), zlib.crc32(body)) + body]


def _body(
    checks: bytes = _ZERO,
    stamps: bytes = _ZERO,
    decided: bytes = _ZERO,
    owed: bytes = _ZERO,
    scrapers: bytes = _NO_SCRAPERS,
    leaders: bytes = _ZERO,
    problems: bytes = _ZERO,
    pos: bytes = _POS,
    manifest: bytes = _ZERO,
    definitions: bytes = _NO_DEFINITIONS,
) -> bytes:
    return (
        pos
        + checks
        + stamps
        + decided
        + owed
        + scrapers
        + leaders
        + problems
        + manifest
        + definitions
    )


# `UP` in force since LSN 500, in a snapshot at 1000: what an alert has to be of.
_UP_IN_FORCE = struct.pack("<QI", 0, 1) + struct.pack("<QI", 500, len(UP_DEFINED)) + UP_DEFINED
# And `NEW` since 700.
_BOTH_IN_FORCE = definitions_section.section(
    definitions_section.item(700, bundle_bytes.stored_of(NEW)),
    definitions_section.item(500, UP_DEFINED),
)


def _row(
    identity: str = UP_IDENTITY, group: bytes = _LABELS_NONE, lsn: int = 600, state: int = 2
) -> bytes:
    """An alert: IDENTITY, GROUP, LSN of what was decided last, STATE."""
    return _str(identity) + group + struct.pack("<qB", lsn, state)


def _with_alerts(*rows: bytes, definitions: bytes = _UP_IN_FORCE) -> list[bytes]:
    return _stream(
        _body(pos=struct.pack("<q", 1000), decided=_n(len(rows), *rows), definitions=definitions)
    )


def _scrapers(cluster: bytes = b"c", replica: bytes = b"r", timeout: int = 5) -> bytes:
    raw = [struct.pack("<H", len(name)) + name for name in (cluster, replica)]
    return b"\x01" + b"".join(raw) + struct.pack("<Q", timeout)


def _leader(cluster: str, leader: str = "a", last_seen: int = 1) -> bytes:
    return _str(cluster) + _str(leader) + struct.pack("<Q", last_seen)


def test_the_crafted_scrapers_section_is_valid() -> None:
    # The control for the scrapers' cases below.
    snapshot = snapshot_codec.decode(
        _stream(_body(scrapers=_scrapers(), leaders=_n(2, _leader("x"), _leader("y", "b", 2))))
    )
    assert snapshot.scrapers_config == ScrapersConfig("c", "r", 5)
    assert snapshot.scraping_leaders == {"x": ("a", 1), "y": ("b", 2)}


def test_a_snapshot_of_the_format_before_scraping_leaders_is_refused() -> None:
    # No legacy formats (the project's rule): version 1 had no scrapers' section, and
    # is refused by its number, not misread as a body cut short.
    with pytest.raises(WALCorrupted, match="unknown snapshot version 1"):
        snapshot_codec.decode(
            _stream(_body()[: -len(_NO_SCRAPERS + _ZERO * 3 + _NO_DEFINITIONS)], version=1)
        )


def test_a_snapshot_of_the_format_before_problems_is_refused() -> None:
    # Version 2 had no problems section: refused by its number, as version 1.
    with pytest.raises(WALCorrupted, match="unknown snapshot version 2"):
        snapshot_codec.decode(_stream(_body()[: -len(_ZERO * 2 + _NO_DEFINITIONS)], version=2))


def test_the_crafted_empty_body_is_a_valid_snapshot() -> None:
    # The control for the cases below: each differs from this in one place.
    assert snapshot_codec.decode(_stream(_body())) == _empty()


def _n(count: int, *items: bytes) -> bytes:
    return struct.pack("<I", count) + b"".join(items)


def _owed_alert(
    fixed: bytes, group: bytes = _LABELS_NONE, labels: bytes = _LABELS_NONE, check: str = "a"
) -> bytes:
    """An owed alert decision: KIND 0, CHECK, VERSION, GROUP, the fixed part, LABELS."""
    return b"".join((b"\x00", _str(check), _str("v"), group, fixed, labels))


def _owed(fixed: bytes, group: bytes = _LABELS_NONE, labels: bytes = _LABELS_NONE) -> bytes:
    return _n(1, _owed_alert(fixed, group, labels))


def _owed_closing(lsn: int, check: str = "a") -> bytes:
    """An owed closing of a removed check: KIND 1, CHECK, VERSION, LSN."""
    return b"\x01" + _str(check) + _str("v") + struct.pack("<q", lsn)


def _alert(
    frm: int = 0,
    to: int = 2,
    has_value: int = 1,
    value: float = 1.0,
    cause: int = 0,
    lsn: int = 5,
) -> bytes:
    return struct.pack("<BBBqQQBd", frm, to, cause, lsn, 5, 1, has_value, value)


def test_a_crafted_owed_alert_is_valid() -> None:
    # The control for the owed cases below.
    [decided] = snapshot_codec.decode(_stream(_body(owed=_owed(_alert())))).owed
    assert isinstance(decided, AlertTransition)
    assert (decided.to_state, decided.value) == (FIRING, 1.0)


@pytest.mark.parametrize(
    "payloads",
    [
        _stream(_body() + b"x"),  # bytes after the last section
        _stream(_POS),  # a body that stops before its first section
        _stream(_body(checks=_n(1, _str("a"), struct.pack("<I", 100)))),  # state cut short
        _stream(_body(checks=_n(2, _str("b"), _ZERO, _str("a"), _ZERO))),  # unsorted
        _stream(_body(stamps=_n(2, struct.pack("<QQB", 2, 0, 0), struct.pack("<QQB", 1, 0, 0)))),
        _stream(_body(owed=_n(1, b"\x09", _str("a"), _str("v")))),  # unknown kind
        _stream(_body(owed=_owed(_alert(to=7)))),  # unknown state
        _stream(_body(owed=_owed(_alert(to=1)))),  # an alert does not go pending
        _stream(_body(owed=_owed(_alert(frm=2, to=2)))),  # not a change
        _stream(_body(owed=_owed(_alert(has_value=2)))),  # a flag that is not 0 or 1
        _stream(_body(owed=_owed(_alert(has_value=0, value=1.0)))),  # none, yet a value
        _stream(_body(owed=_owed(_alert(has_value=0, value=-0.0)))),  # not the one zero
        _stream(_body(owed=_owed(_alert(value=float("nan"))))),  # NaN decides nothing
        _stream(_body(owed=_owed(_alert(), group=_n(1, _str("x"))))),  # group cut
        _stream(_body(owed=_owed(_alert(cause=3)))),  # unknown cause
        _stream(_body(owed=_owed(_alert(has_value=0, value=0.0)))),  # a sample, no value
        _stream(_body(owed=_owed(_alert(cause=1)))),  # a definition, yet a value
        _stream(_body(owed=_owed(_alert(has_value=0, value=0.0, cause=2)))),  # a drop to FIRING
    ],
)
def test_bytes_the_encoder_never_writes_are_corruption(payloads: list[bytes]) -> None:
    with pytest.raises(WALCorrupted):
        snapshot_codec.decode(payloads)


@pytest.mark.parametrize(
    ("body", "match"),
    [
        (
            _body(scrapers=b"", leaders=b"", problems=b"", manifest=b"", definitions=b""),
            "truncated scrapers' config",
        ),  # the body ends before it
        (_body(scrapers=b"\x02"), "bad scrapers' config flag 2"),
        (
            _body(
                scrapers=_scrapers()[:-1], leaders=b"", problems=b"", manifest=b"", definitions=b""
            ),
            "truncated scrapers' config",
        ),  # timeout cut
        (
            _body(scrapers=_scrapers(replica=b"c")),
            "scrapers' config not as we write them: .*must differ",
        ),
        (
            _body(scrapers=_scrapers(timeout=0)),
            "scrapers' config not as we write them: .*failover_timeout",
        ),
        (_body(scrapers=_scrapers(cluster=b"\xff")), "bad string"),
        (_body(leaders=b""), "truncated snapshot"),
        (
            _body(leaders=_n(2, _leader("y"), _leader("x"))),
            "scraping leaders not sorted or not unique",
        ),
        (_body(leaders=_n(2, _leader("x"), _leader("x", "b"))), "scraping leaders not sorted"),
        (_body(leaders=_n(1, _leader("x")[:-1])), "truncated snapshot"),
        (
            _body(leaders=_n(1, _str("x")), problems=b"", manifest=b"", definitions=b""),
            "truncated string",
        ),
    ],
)
def test_a_damaged_scrapers_section_is_corruption(body: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        snapshot_codec.decode(_stream(body))


# --- the alerts: each of a definition in force, and decided since ---------------------


@pytest.mark.parametrize("lsn", [500, 501, 999], ids=["at the definition", "next", "newest"])
@pytest.mark.parametrize(("code", "state"), [(0, OK), (2, FIRING)])
def test_an_alert_decided_since_its_definition_is_valid(
    lsn: int, code: int, state: Alert.State
) -> None:
    # The control for the cases below, and the first LSN that is not refused.
    payloads = _with_alerts(_row(lsn=lsn, state=code))
    snapshot = snapshot_codec.decode(payloads)
    assert snapshot.open_alerts == OpenAlertsState(((UP_IDENTITY, Labels(()), lsn, state),))
    assert snapshot_codec.encode(snapshot) == payloads


def test_the_alerts_of_a_snapshot_are_a_count_and_the_rows() -> None:
    """Nothing about checks that ended lies between them and what is owed."""
    alerts = _row(group=_n(1, _str("host"), _str("a"))) + _row(group=_n(1, _str("host"), _str("b")))
    [stream] = snapshot_codec.encode(
        dataclasses.replace(
            snapshot_codec.decode(_with_alerts()),
            open_alerts=OpenAlertsState(
                tuple((UP_IDENTITY, Labels.of({"host": host}), 600, FIRING) for host in ("a", "b"))
            ),
        )
    )
    empty = _ZERO
    sections = (
        struct.pack("<q", 1000),
        empty,  # the checks' states
        empty,  # the newest times
        struct.pack("<I", 2) + alerts,
        empty,  # what is owed
        _NO_SCRAPERS,
        empty,  # the leaders
        empty,  # the problems
        empty,  # the manifest
        _UP_IN_FORCE,
    )
    assert stream[struct.calcsize("<BQI") :] == b"".join(sections)


@pytest.mark.parametrize(
    ("rows", "definitions", "said"),
    [
        ((_row(),), _NO_DEFINITIONS, UP_IDENTITY),
        ((_row(NEW_IDENTITY),), _UP_IN_FORCE, NEW_IDENTITY),
        ((_row(NEW_IDENTITY), _row()), _UP_IN_FORCE, NEW_IDENTITY),
        ((_row(), _row("up@ffffffffffffffff")), _UP_IN_FORCE, "up@ffffffffffffffff"),
        ((_row("up@0000000000000000"), _row()), _UP_IN_FORCE, "up@0000000000000000"),
        ((_row(state=0, identity=NEW_IDENTITY),), _UP_IN_FORCE, NEW_IDENTITY),
        ((_row(lsn=499),), _UP_IN_FORCE, UP_IDENTITY),
        ((_row(lsn=499, state=0),), _UP_IN_FORCE, UP_IDENTITY),
        ((_row(lsn=0),), _UP_IN_FORCE, UP_IDENTITY),
        ((_row(lsn=-(2**63)),), _UP_IN_FORCE, UP_IDENTITY),
        ((_row(), _row(group=_n(1, _str("h"), _str("a")), lsn=499)), _UP_IN_FORCE, UP_IDENTITY),
        ((_row(NEW_IDENTITY, lsn=699), _row()), _BOTH_IN_FORCE, NEW_IDENTITY),
    ],
    ids=[
        "no definition at all",
        "of another check",
        "one of another check, one sound",
        "a later version of the check",
        "an earlier version of the check",
        "of another check, and ok",
        "just before the definition",
        "just before it, and ok",
        "at 0",
        "the least there is",
        "one sound, one before it",
        "before its definition, after another check's",
    ],
)
def test_an_alert_of_no_definition_in_force_is_refused(
    rows: tuple[bytes, ...], definitions: bytes, said: str
) -> None:
    """By the decoder, which has the definitions in the same snapshot, and so by a start and by
    `verify`; and by the encoder, so that what encodes decodes."""
    with pytest.raises(WALCorrupted, match=said):
        snapshot_codec.decode(_with_alerts(*rows, definitions=definitions))


@pytest.mark.parametrize(
    ("identity", "lsn"),
    [("gone@0123456789abcdef", 300), (_A.identity, 89)],
    ids=["not in force", "before its definition"],
)
@pytest.mark.parametrize("state", [OK, FIRING])
def test_the_encoder_refuses_an_alert_of_no_definition_in_force(
    identity: str, lsn: int, state: Alert.State
) -> None:
    """`a` is in force since 90."""
    sound = OpenAlertsState(((_A.identity, _group(1), 90, state),))
    assert snapshot_codec.encode(_snapshot(open_alerts=sound))
    alerts = OpenAlertsState(((identity, _group(1), lsn, state),))
    with pytest.raises(ValueError, match=identity):
        snapshot_codec.encode(_snapshot(open_alerts=alerts))


@pytest.mark.parametrize("lsn", [1_000, 1_001, 2**63 - 1], ids=["at it", "next", "the greatest"])
@pytest.mark.parametrize(("code", "state"), [(0, OK), (2, FIRING)])
def test_an_alert_decided_after_its_snapshot_is_refused(
    lsn: int, code: int, state: Alert.State
) -> None:
    """A snapshot is of what came before its own LSN, 1000. 999 is valid, above."""
    with pytest.raises(WALCorrupted, match=UP_IDENTITY):
        snapshot_codec.decode(_with_alerts(_row(lsn=lsn, state=code)))
    alerts = OpenAlertsState(((UP_IDENTITY, Labels(()), lsn, state),))
    with pytest.raises(ValueError, match=UP_IDENTITY):
        snapshot_codec.encode(
            dataclasses.replace(snapshot_codec.decode(_with_alerts()), open_alerts=alerts)
        )


@pytest.mark.parametrize(
    ("rows", "said"),
    [
        ((_row(state=9),), "unknown state 9"),
        ((_row(state=1),), "unknown state 1"),  # pending
        ((_row(group=_n(2, _str("b"), _str(""), _str("a"), _str(""))),), "labels"),  # unsorted
        ((_row(), _row()), "open alerts not sorted or not unique"),
        (
            (_row(group=_n(1, _str("h"), _str("b"))), _row(group=_n(1, _str("h"), _str("a")))),
            "open alerts not sorted or not unique",
        ),
        ((_row(NEW_IDENTITY), _row(), _row(NEW_IDENTITY)), "open alerts not sorted"),
    ],
    ids=["no state", "pending", "a group unsorted", "twice", "groups unsorted", "checks unsorted"],
)
def test_alerts_the_encoder_never_writes_are_corruption(rows: tuple[bytes, ...], said: str) -> None:
    with pytest.raises(WALCorrupted, match=said):
        snapshot_codec.decode(_with_alerts(*rows))


def test_swapped_payloads_are_corruption() -> None:
    # Two full-size payloads swapped keep every cut canonical and the length
    # right; non-uniform bytes make the swap change what the sections hold.
    blob = bytes(i * 7 % 251 for i in range(200_000))
    payloads = snapshot_codec.encode(_snapshot(**_sections(hot=blob)))
    assert len(payloads) >= 4
    swapped = [payloads[0], payloads[2], payloads[1], *payloads[3:]]
    assert swapped != payloads
    with pytest.raises(WALCorrupted):
        snapshot_codec.decode(swapped)


def _fixed_size() -> int:
    return len(b"".join(snapshot_codec.encode(_snapshot(**_sections(hot=b"")))))


@pytest.mark.parametrize("k", [1, 2, 3])
def test_a_stream_of_exactly_whole_payloads_round_trips(k: int) -> None:
    snapshot = _snapshot(**_sections(hot=bytes(k * MAX_PAYLOAD_SIZE - _fixed_size())))
    payloads = snapshot_codec.encode(snapshot)
    assert [len(p) for p in payloads] == [MAX_PAYLOAD_SIZE] * k
    assert snapshot_codec.decode(payloads) == snapshot
    for extra in ([*payloads, b""], [*payloads, b"x"]):
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode(extra)


def test_an_owed_closing_by_a_drop_has_no_value_and_round_trips() -> None:
    # A drop's closing has no causing sample: value None, not a NaN
    # (docs/adr/0028), and it can be owed when a snapshot is taken.
    # A sample's decision keeps whatever finite or infinite value it had.
    dropped = _transition("a", "v1", 1, 100, OK, value=None, cause=Cause.SERIES_DROPPED)
    sampled = [
        dataclasses.replace(dropped, value=v, cause=Cause.SAMPLE) for v in (float("inf"), -0.0, 0.0)
    ]
    for owed in (dropped, *sampled):
        snapshot = _snapshot(owed=(owed,))
        payloads = snapshot_codec.encode(snapshot)
        assert snapshot_codec.decode(payloads) == snapshot
        assert snapshot_codec.encode(snapshot_codec.decode(payloads)) == payloads


def test_an_owed_alert_round_trips_with_each_cause() -> None:
    closed = _transition("a", "v1", 1, 100, OK, value=None, cause=Cause.SERIES_DROPPED)
    for owed in (
        _transition("a", "v1", 1, 100, FIRING),
        closed,
    ):
        snapshot = _snapshot(owed=(owed,))
        decoded = snapshot_codec.decode(snapshot_codec.encode(snapshot))
        assert decoded == snapshot
        [read] = decoded.owed
        assert isinstance(read, AlertTransition)
        assert read.cause is owed.cause


def test_check_snapshot_naming_more_state_bytes_than_it_holds_is_refused() -> None:
    # COUNT 1, then series 1 claiming 100 bytes of state that aren't there.
    # Also fuzzed; here so coverage doesn't depend on what the fuzzer draws.
    data = struct.pack("<I", 1) + struct.pack("<QI", 1, 100) + bytes(19)
    with pytest.raises(MalformedState, match="truncated"):
        Check("hot", {"__name__": "cpu"}, 5.0).restore(data, AnyLabels())


# --- the open problems (problems as facts) -----------------------------------------

# A snapshot at LSN 1000, so problems below it can be crafted.
_AT_1000 = struct.pack("<q", 1000)


def _problem(
    lsn: int,
    event: CheckQuarantined | DeliveryFailed,
    rtype: int | None = None,
    payload: bytes | None = None,
) -> bytes:
    """One open problem: LSN|RTYPE|LENGTH, then its fact's payload as its record holds it."""
    if payload is None:
        payload = (
            encode_check_quarantined(event)
            if isinstance(event, CheckQuarantined)
            else encode_delivery_failed(event)
        )
    if rtype is None:
        rtype = (
            RecordType.CHECK_QUARANTINED
            if isinstance(event, CheckQuarantined)
            else RecordType.DELIVERY_FAILED
        )
    return struct.pack("<QBI", lsn, rtype, len(payload)) + payload


def _q(identity: str = "a@v1", failed_lsn: int = 10) -> CheckQuarantined:
    return CheckQuarantined(identity, failed_lsn, None, BOOM, 5)


def test_a_crafted_problems_section_is_valid() -> None:
    # The control for the problem cases below.
    snapshot = snapshot_codec.decode(
        _stream(_body(pos=_AT_1000, problems=_n(2, _problem(20, _q()), _problem(30, _FAILED))))
    )
    assert snapshot.problems == (Recorded(20, _q()), Recorded(30, _FAILED))


def test_a_quarantine_s_second_fact_failing_earlier_is_valid() -> None:
    # What Problems holds after recovery wrote a fact for an earlier L':
    # the opening fact, and the one the check now stops at.
    snapshot = snapshot_codec.decode(
        _stream(
            _body(pos=_AT_1000, problems=_n(2, _problem(20, _q()), _problem(30, _q(failed_lsn=5))))
        )
    )
    assert snapshot.problems == (Recorded(20, _q()), Recorded(30, _q(failed_lsn=5)))


@pytest.mark.parametrize(
    ("problems", "match"),
    [
        # One more than there are: the empty sections after it are read as its first bytes.
        (_n(1), "unknown problem record type 0"),
        (_n(1, _problem(20, _q())[:-1]), "truncated snapshot"),
        # A byte past the problem: the next section, the manifest, reads it as
        # the start of its count (bytes after the last section: a case above).
        (_n(1, _problem(20, _q())) + b"x", "truncated snapshot"),
        # The fact's own decoder refuses its bytes (a bad cause flag).
        (_n(1, _problem(20, _q(), payload=b"\x00" * 16 + b"\x02")), "quarantine cause flag"),
        # A closing fact never opens a problem; nor does any other record.
        (_n(1, _problem(20, _q(), rtype=RecordType.DELIVERY_RESTORED)), "unknown problem"),
        (_n(1, _problem(20, _q(), rtype=RecordType.EVENTS)), "unknown problem"),
        (_n(2, _problem(30, _q("b@1"))), "unknown problem record type 0"),
        (_n(2, _problem(30, _q("b@1")), _problem(20, _q())), "problems not sorted"),
        (_n(2, _problem(20, _q("b@1")), _problem(20, _q())), "problems not sorted"),
        # One open problem per kind and subject, as the projection holds them.
        (_n(2, _problem(20, _q()), _problem(30, _q())), "two open problems"),
        (_n(2, _problem(20, _q()), _problem(30, _q(failed_lsn=11))), "two open problems"),
        (
            _n(
                3,
                _problem(20, _q()),
                _problem(30, _q(failed_lsn=5)),
                _problem(40, _q(failed_lsn=3)),
            ),
            "two open problems",
        ),
        (_n(2, _problem(20, _FAILED), _problem(30, _FAILED)), "two open problems"),
        # Opened after the snapshot was taken: the snapshot is at 1000.
        (_n(1, _problem(1000, _q())), "after its snapshot"),
        # The fact's failed LSN not below its own: as a record, refused.
        (_n(1, _problem(20, _q(failed_lsn=20))), "failed LSN 20 not below its own, 20"),
        (_n(1, _problem(20, _q(failed_lsn=21))), "not below its own"),
    ],
)
def test_a_damaged_problems_section_is_corruption(problems: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        snapshot_codec.decode(_stream(_body(pos=_AT_1000, problems=problems)))


def test_an_unencodable_problem_is_a_value_error() -> None:
    with pytest.raises(ValueError, match="snapshot can't be encoded"):
        snapshot_codec.encode(_snapshot(problems=(Recorded(-1, _FAILED),)))
    with pytest.raises(ValueError, match="not a fact that opens a problem: 'not a fact'"):
        snapshot_codec.encode(_snapshot(problems=(Recorded(1, "not a fact"),)))


# --- each series' newest sample and the manifest (local recovery) ------------------

_HASH = bytes(range(32))
_OTHER_HASH = bytes(range(32, 64))
# A closed `.seg` and the `.col` after it, as a snapshot at 4096 holds them:
# contiguous, oldest first, the last ending at or below the snapshot's LSN.
_SEG = ManifestEntry(
    0, 1000, _HASH, compacted=False, physical_hash=None, newest_timestamp=None, size=1000
)
_COL = ManifestEntry(
    1000,
    4096,
    _OTHER_HASH,
    compacted=True,
    physical_hash=_HASH,
    newest_timestamp=1_700_000_000_000,
    size=77,
)


def _nan(bits: int) -> float:
    value: float = struct.unpack("<d", bits.to_bytes(8, "little"))[0]
    return value


def _bits(snapshot: Snapshot) -> dict[SeriesId, tuple[int, bytes, int]]:
    """The newest samples with each value as its 8 bytes: NaN != NaN, its bits are equal."""
    return {
        series_id: (sample.timestamp, struct.pack("<d", sample.value), lsn)
        for series_id, (sample, lsn) in snapshot.newest_samples.items()
    }


def _same(decoded: Snapshot, snapshot: Snapshot) -> bool:
    """Equal snapshots, comparing the newest samples' values by their bits."""
    return _bits(decoded) == _bits(snapshot) and dataclasses.replace(
        decoded, newest_samples={}
    ) == dataclasses.replace(snapshot, newest_samples={})


@pytest.mark.parametrize(
    "value",
    [float("nan"), _nan(0x7FF0000000000002), -0.0, 0.0, float("inf"), float("-inf"), 1.5],
)
def test_newest_samples_round_trip(value: float) -> None:
    # A value is kept as its bits, whatever they are: a NaN (a staleness
    # marker's payload too), -0.0 and the infinities each come back as written.
    snapshot = _snapshot(
        last_timestamps={SeriesId(3): 100, SeriesId(9): 2**64 - 1},
        newest_samples={SeriesId(3): (Sample(100, value), 40)},
    )
    payloads = snapshot_codec.encode(snapshot)
    decoded = snapshot_codec.decode(payloads)
    assert _same(decoded, snapshot)
    assert snapshot_codec.encode(decoded) == payloads


def test_a_series_without_a_held_sample_has_no_newest() -> None:
    # A series whose samples all left with their segments keeps its newest
    # time (the out-of-order guard) and has no newest sample.
    snapshot = _snapshot(
        last_timestamps={SeriesId(3): 100, SeriesId(4): 200},
        newest_samples={SeriesId(4): (Sample(200, 2.0), 4095)},
    )
    decoded = snapshot_codec.decode(snapshot_codec.encode(snapshot))
    assert decoded == snapshot
    assert SeriesId(3) not in decoded.newest_samples


def test_a_snapshot_has_no_newest_samples_or_manifest_unless_given_them() -> None:
    assert (_empty().newest_samples, _empty().manifest) == ({}, ())


def test_manifest_round_trips() -> None:
    snapshot = _snapshot(manifest=(_SEG, _COL))
    decoded = snapshot_codec.decode(snapshot_codec.encode(snapshot))
    assert decoded == snapshot
    assert decoded.manifest == (_SEG, _COL)


def test_a_manifest_ending_at_its_snapshot_round_trips() -> None:
    # What a roll writes: the segment just closed ends where its snapshot is.
    snapshot = _snapshot(lsn=4096, manifest=(_COL,))
    assert snapshot_codec.decode(snapshot_codec.encode(snapshot)) == snapshot


@pytest.mark.parametrize(
    ("entries", "match"),
    [
        ((), None),
        ((_SEG,), None),
        ((_SEG, _COL), None),
        # A `.seg` holds exactly its records' bytes, so its size is END - START.
        ((dataclasses.replace(_SEG, size=999),), "size"),
        ((_COL, _SEG), "contiguous"),
        ((_SEG, dataclasses.replace(_COL, start=1001)), "contiguous"),
        ((_SEG, _SEG), "contiguous"),
        ((dataclasses.replace(_SEG, end=2**64, size=2**64),), "can't be encoded"),
        ((dataclasses.replace(_COL, newest_timestamp=-1),), "can't be encoded"),
    ],
)
def test_encode_manifest_writes_only_what_decode_manifest_reads(
    entries: tuple[ManifestEntry, ...], match: str | None
) -> None:
    if match is None:
        assert snapshot_codec.decode_manifest(snapshot_codec.encode_manifest(entries)) == entries
    else:
        with pytest.raises(ValueError, match=match):
            snapshot_codec.encode_manifest(entries)


@pytest.mark.parametrize(
    ("change", "match"),
    [
        (dict(start=-1), "start"),
        (dict(start=1000), "start"),
        (dict(end=0), "start"),
        (dict(chain_hash=bytes(31)), "chain hash"),
        (dict(physical_hash=_HASH), "physical hash"),  # a `.seg` has none
        (dict(compacted=True), "physical hash"),  # a `.col` has one
        (dict(compacted=True, physical_hash=bytes(33)), "physical hash"),
        (dict(size=0), "size"),
    ],
)
def test_a_manifest_entry_that_names_no_segment_is_refused(
    change: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        dataclasses.replace(_SEG, **change)


@pytest.mark.parametrize(
    ("change", "match"),
    [
        pytest.param(
            dict(newest_samples={SeriesId(3): (Sample(100, 1.0), 40)}),
            "not in",
            id="newest-sample-of-a-series-not-in-last_timestamps",
        ),
        pytest.param(
            dict(newest_samples={SeriesId(1): (Sample(11, 1.0), 40)}),
            "time",
            id="newest-sample-off-its-series-time",
        ),
        pytest.param(
            dict(newest_samples={SeriesId(1): (Sample(10, 1.0), 4096)}),
            "not below",
            id="newest-sample-at-the-snapshot-lsn",
        ),
        pytest.param(
            dict(newest_samples={SeriesId(1): (Sample(10, 1.0), -1)}),
            "can't be encoded",
            id="newest-sample-at-a-negative-lsn",
        ),
        pytest.param(
            dict(manifest=(dataclasses.replace(_COL, end=4097),)),
            "after its snapshot",
            id="manifest-ending-after-the-snapshot",
        ),
    ],
)
def test_encode_refuses_what_decode_would(change: dict[str, Any], match: str) -> None:
    # The encoder never writes what does not decode back to itself: a
    # snapshot the decoder refuses would turn the next start into exit 65,
    # so the roll that tries to write it fails instead, where the bug is.
    with pytest.raises(ValueError, match=match):
        snapshot_codec.encode(_snapshot(**change))


def _host_group(value: str) -> bytes:
    return _n(1, _str("host") + _str(value))


def test_what_is_owed_is_written_in_the_order_it_is_sent_in() -> None:
    # By LSN; at one LSN closings first, then by check@version, then by group.
    owed = [
        _owed_alert(_alert(lsn=3), check="z"),
        _owed_closing(4, "x"),
        _owed_closing(4, "y"),
        _owed_alert(_alert(lsn=4), check="a", group=_host_group("a")),
        _owed_alert(_alert(lsn=4), check="a", group=_host_group("b")),
        _owed_alert(_alert(lsn=4), check="b"),
        _owed_closing(5, "a"),
    ]
    payloads = _stream(_body(owed=_n(len(owed), *owed)))
    snapshot = snapshot_codec.decode(payloads)
    assert [(type(n), n.lsn, n.check) for n in snapshot.owed] == [
        (AlertTransition, 3, "z"),
        (CheckClosing, 4, "x"),
        (CheckClosing, 4, "y"),
        (AlertTransition, 4, "a"),
        (AlertTransition, 4, "a"),
        (AlertTransition, 4, "b"),
        (CheckClosing, 5, "a"),
    ]
    assert snapshot_codec.encode(snapshot) == payloads
    # Any two beside each other the other way round: two orders would be two encodings
    # of one state, and a start that sorted nothing would send them so.
    for at in range(len(owed) - 1):
        swapped = [*owed[:at], owed[at + 1], owed[at], *owed[at + 2 :]]
        with pytest.raises(WALCorrupted, match="owed"):
            snapshot_codec.decode(_stream(_body(owed=_n(len(swapped), *swapped))))
        given = (*snapshot.owed[:at], *snapshot.owed[at : at + 2][::-1], *snapshot.owed[at + 2 :])
        with pytest.raises(ValueError, match="owed"):
            snapshot_codec.encode(dataclasses.replace(snapshot, owed=given))


@pytest.mark.parametrize("one", [_owed_alert(_alert()), _owed_closing(5)], ids=["alert", "closing"])
def test_a_notification_owed_twice_is_refused(one: bytes) -> None:
    snapshot = snapshot_codec.decode(_stream(_body(owed=_n(1, one))))
    with pytest.raises(WALCorrupted, match="owed"):
        snapshot_codec.decode(_stream(_body(owed=_n(2, one, one))))
    with pytest.raises(ValueError, match="owed"):
        snapshot_codec.encode(dataclasses.replace(snapshot, owed=snapshot.owed * 2))


@pytest.mark.parametrize("of", ["alert", "closing"])
def test_a_notification_owed_from_the_snapshot_s_own_lsn_on_is_refused(of: str) -> None:
    # A snapshot holds what was decided before it. `_POS` is LSN 6.
    def section(lsn: int) -> bytes:
        one = _owed_alert(_alert(lsn=lsn)) if of == "alert" else _owed_closing(lsn)
        return _n(1, one)

    snapshot = snapshot_codec.decode(_stream(_body(owed=section(5))))
    assert [n.lsn for n in snapshot.owed] == [5]
    for lsn in (6, 7):
        with pytest.raises(WALCorrupted, match="owed"):
            snapshot_codec.decode(_stream(_body(owed=section(lsn))))
        late = (dataclasses.replace(snapshot.owed[0], lsn=lsn),)
        with pytest.raises(ValueError, match="owed"):
            snapshot_codec.encode(dataclasses.replace(snapshot, owed=late))


@pytest.mark.parametrize("of", ["alert", "closing"])
@pytest.mark.parametrize("lsn", [-1, -(2**63)])
def test_a_notification_owed_from_an_lsn_below_0_is_refused(of: str, lsn: int) -> None:
    # The field is an i64, so an LSN of 2^63 or more reads as one below 0. It is in order and
    # below the snapshot's own, and names no record of any log.
    one = _owed_alert(_alert(lsn=lsn)) if of == "alert" else _owed_closing(lsn)
    with pytest.raises(WALCorrupted, match="owed"):
        snapshot_codec.decode(_stream(_body(owed=_n(1, one))))
    good = _owed_alert(_alert(lsn=5)) if of == "alert" else _owed_closing(5)
    snapshot = snapshot_codec.decode(_stream(_body(owed=_n(1, good))))
    with pytest.raises(ValueError, match="owed"):
        snapshot_codec.encode(
            dataclasses.replace(snapshot, owed=(dataclasses.replace(snapshot.owed[0], lsn=lsn),))
        )


@pytest.mark.parametrize("of", ["alert", "closing"])
def test_a_notification_owed_from_lsn_0_is_taken(of: str) -> None:
    one = _owed_alert(_alert(lsn=0)) if of == "alert" else _owed_closing(0)
    payloads = _stream(_body(owed=_n(1, one)))
    snapshot = snapshot_codec.decode(payloads)
    assert [n.lsn for n in snapshot.owed] == [0]
    assert snapshot_codec.encode(snapshot) == payloads


def test_snapshot_version_6_is_refused() -> None:
    # Version 6 had a position after its LSN and what was pending in the order it was
    # decided in: refused by its number, not misread as counts.
    with pytest.raises(WALCorrupted, match="unknown snapshot version 6"):
        snapshot_codec.decode(
            _stream(_body(pos=struct.pack("<qq", 6, -1), definitions=b""), version=6)
        )
    with pytest.raises(WALCorrupted, match="unknown snapshot version 6"):
        snapshot_codec.decode(_stream(_body(definitions=b""), version=6))


def test_a_snapshot_of_version_7_is_refused_by_its_number() -> None:
    # Version 7 had no definitions section: refused by its number, not misread as a body
    # that stops short of one. As it was, and with the section it never had.
    for body in (_body(definitions=b""), _body()):
        with pytest.raises(WALCorrupted, match="unknown snapshot version 7"):
            snapshot_codec.decode(_stream(body, version=7))


def test_a_snapshot_of_version_8_is_refused_by_its_number() -> None:
    # Version 8 said which checks run by a list after its LSN, and had the definitions by
    # identity: refused by its number, not misread. As it was, and shaped as this one.
    was = struct.pack("<q", 6) + b"\x01" + _str("sha") + struct.pack("<q", 0) + _n(1, _str("a@1"))
    for body in (was + _body(pos=b""), _body()):
        with pytest.raises(WALCorrupted, match="unknown snapshot version 8"):
            snapshot_codec.decode(_stream(body, version=8))


def test_a_snapshot_of_version_9_is_refused_by_its_number() -> None:
    # Version 9 had no newest end before its definitions: refused by its number, not misread as
    # one with a definition's bytes. As it was, and shaped as this one.
    for body in (_body(definitions=_ZERO), _body()):
        with pytest.raises(WALCorrupted, match="unknown snapshot version 9"):
            snapshot_codec.decode(_stream(body, version=9))


@pytest.mark.parametrize("version", [9, 10, 12])
def test_another_version_is_told_by_its_number_whatever_follows_it(version: int) -> None:
    # What follows the number is that version's own: a length or a CRC that is wrong by this
    # one's layout is no damage. Told so, it would send an operator to look for a bad disk.
    [stream] = _stream(_body(), version=version)
    _, length, crc = struct.unpack_from("<BQI", stream)
    for head in ((version, length + 1, crc), (version, length, crc ^ 1)):
        with pytest.raises(WALCorrupted, match=f"unknown snapshot version {version}$"):
            snapshot_codec.decode([struct.pack("<BQI", *head) + _body()])


def test_decode_refuses_version_3() -> None:
    # Version 3 had no newest samples and no manifest: refused by its number.
    with pytest.raises(WALCorrupted, match="unknown snapshot version 3"):
        snapshot_codec.decode(_stream(_body()[: -len(_ZERO + _NO_DEFINITIONS)], version=3))


def test_decode_refuses_version_4() -> None:
    # Version 4's threshold states had no COUNT: refused by its number, not
    # misread as a state of the wrong size.
    with pytest.raises(WALCorrupted, match="unknown snapshot version 4"):
        snapshot_codec.decode(_stream(_body(definitions=b""), version=4))


def test_snapshot_version_5_is_refused() -> None:
    # Version 5's sections are version 6's, byte for byte: the number moved
    # because decisions became entries of their sample's EVENTS record. A log
    # from before them would replay with every decision "decided but not
    # recorded", so it is refused by its number instead.
    with pytest.raises(WALCorrupted, match="unknown snapshot version 5"):
        snapshot_codec.decode(_stream(_body(definitions=b""), version=5))
    assert snapshot_codec.decode(_stream(_body())) == _empty()


def _entry(
    start: int,
    end: int,
    form: int = 0,
    physical: bytes = bytes(32),
    has: int = 0,
    newest: int = 0,
    size: int | None = None,
    chain: bytes = _HASH,
) -> bytes:
    """One manifest entry's bytes; a `.seg` of END - START bytes unless told otherwise."""
    size = end - start if size is None else size
    return struct.pack("<QQ32sB32sBQQ", start, end, chain, form, physical, has, newest, size)


# A snapshot at LSN 4096, so a manifest ending at or below it can be crafted.
_AT_4096 = struct.pack("<q", 4096)
_VALID_MANIFEST = _n(
    2, _entry(0, 1000), _entry(1000, 4096, form=1, physical=_HASH, has=1, newest=5, size=77)
)


def test_a_crafted_manifest_is_valid() -> None:
    # The control for the manifest cases below.
    assert snapshot_codec.decode_manifest(_VALID_MANIFEST) == (
        _SEG,
        ManifestEntry(
            1000, 4096, _HASH, compacted=True, physical_hash=_HASH, newest_timestamp=5, size=77
        ),
    )
    snapshot = snapshot_codec.decode(_stream(_body(pos=_AT_4096, manifest=_VALID_MANIFEST)))
    assert snapshot.manifest == snapshot_codec.decode_manifest(_VALID_MANIFEST)


@pytest.mark.parametrize(
    ("data", "match"),
    [
        (b"", "truncated"),
        (_n(1), "truncated"),
        (_n(1, _entry(0, 1000)[:-1]), "truncated"),
        (_n(2, _entry(0, 1000), _entry(1001, 2000)), "contiguous"),  # a gap
        (_n(2, _entry(0, 1000), _entry(999, 2000)), "contiguous"),  # overlapping
        (_n(2, _entry(1000, 2000), _entry(0, 1000)), "contiguous"),  # newest first
        (_n(1, _entry(0, 1000, form=2)), "unknown segment form 2"),
        (_n(1, _entry(0, 1000, physical=_HASH)), "physical hash on a .seg"),
        (_n(1, _entry(0, 1000, size=999)), "size 999"),
        (_n(1, _entry(0, 1000, size=1001)), "size 1001"),
        (_n(1, _entry(0, 1000, has=2)), "newest flag 2"),
        (_n(1, _entry(0, 1000, newest=7)), "newest time where there is none"),
        (_n(1, _entry(1000, 1000)), "not as we write them: .*start"),  # empty
        (_n(1, _entry(1000, 0, form=1, physical=_HASH, size=1)), "not as we write them"),
        (_n(1, _entry(0, 1000, form=1, physical=_HASH, size=0)), "not as we write them: .*size"),
        (_n(1, _entry(0, 1000)) + b"x", "trailing bytes in manifest"),
    ],
)
def test_decode_manifest_refuses(data: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        snapshot_codec.decode_manifest(data)
    # The same bytes as a snapshot's last section are refused the same way
    # (the snapshot's own trailing check names the snapshot).
    with pytest.raises(WALCorrupted):
        snapshot_codec.decode(_stream(_body(pos=_AT_4096, manifest=data)))


def test_decode_refuses_a_manifest_ending_after_its_snapshot() -> None:
    # Only `decode` knows the snapshot's LSN; the section alone is valid.
    data = _n(1, _entry(0, 4097))
    assert snapshot_codec.decode_manifest(data)
    with pytest.raises(WALCorrupted, match="manifest ends after its snapshot"):
        snapshot_codec.decode(_stream(_body(pos=_AT_4096, manifest=data)))


_HELD = struct.pack("<dQ", 1.5, 40)  # VALUE_BITS|LSN


def _stamp(series_id: int = 3, timestamp: int = 100, has: int = 1, held: bytes = _HELD) -> bytes:
    return struct.pack("<QQB", series_id, timestamp, has) + (held if has else b"")


def test_a_crafted_newest_sample_is_valid() -> None:
    # The control for the newest-sample cases below.
    snapshot = snapshot_codec.decode(_stream(_body(pos=_AT_1000, stamps=_n(1, _stamp()))))
    assert snapshot.last_timestamps == {SeriesId(3): 100}
    assert snapshot.newest_samples == {SeriesId(3): (Sample(100, 1.5), 40)}


@pytest.mark.parametrize(
    ("stamps", "match"),
    [
        (_n(1, _stamp(has=2)), "newest-sample flag 2"),
        (_n(1, _stamp(held=struct.pack("<dQ", 1.5, 1000))), "newest sample written after"),
        (_n(1, _stamp(held=struct.pack("<dQ", 1.5, 2**64 - 1))), "newest sample written after"),
        (_n(1, _stamp()[:-1]), "truncated"),
    ],
)
def test_a_damaged_newest_sample_is_corruption(stamps: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        snapshot_codec.decode(_stream(_body(pos=_AT_1000, stamps=stamps)))
