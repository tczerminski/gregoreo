"""What the event log refuses to write, and what it refuses to read back.

Every record kind has its corrupted forms here, one test each: a restart
over damaged bytes must stop with WalCorrupted, never with another error
and never with an event that was not written (docs/adr/0024). The fuzz
tests (test_fuzz_decoders.py) look for the cases nobody thought of.
"""

import struct

import pytest

from gregoreo.domain import (
    Delivered,
    Delivery,
    DropReason,
    Labels,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.checks import CheckState
from gregoreo.infrastructure.event_log import (
    RecordType,
    WalEventLog,
    decode_series_dropped,
    encode_series_dropped,
)
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.wal import MAX_PAYLOAD_SIZE, WalCorrupted

SAMPLE, DEFINITION = b"\x00", b"\x01"


def _log_holding(rtype: int, payload: bytes) -> WalEventLog:
    """A restarted event log whose file holds one raw record."""
    medium = MemoryMedium()
    f = medium.open("log")
    list(f.recover())
    f.append(rtype, payload)
    return WalEventLog(medium.crash().open("log"))


def _delivery(**changes) -> Delivery:
    fields = dict(
        check="cpu_high",
        version="v1",
        group=Labels.of({"host": "a"}),
        lsn=100,
        state=CheckState.FIRING,
        recipient="alice",
        channel="slack",
        target="#oncall",
        reference="",
        at=1_000,
    )
    return Delivery(**(fields | changes))


def _str(raw: bytes) -> bytes:
    return struct.pack("<H", len(raw)) + raw


def _delivered(*entries: bytes, count: int | None = None) -> bytes:
    return struct.pack("<qI", 100, len(entries) if count is None else count) + b"".join(entries)


_FIXED = struct.pack("<BqBq", 0, 100, 2, 1_000)  # kind alert, lsn, FIRING, at
_GROUP = struct.pack("<I", 1) + _str(b"host") + _str(b"a")
_GOOD_DELIVERY = (
    _str(b"cpu_high")
    + _str(b"v1")
    + _FIXED
    + _GROUP
    + b"".join(_str(s) for s in (b"a", b"b", b"c", b""))
)


def _fixed(kind: int, state: int) -> bytes:
    return struct.pack("<BqBq", kind, 100, state, 1_000)


def test_well_formed_records_read_back_as_written():
    log = _log_holding(RecordType.DELIVERED, _delivered(_GOOD_DELIVERY))
    snapshot, entries = log.recover()
    assert snapshot is None  # one file keeps no snapshots
    [entry] = entries
    assert entry.event == Delivered(
        100, (_delivery(recipient="a", channel="b", target="c", reference=""),)
    )


@pytest.mark.parametrize(
    ("rtype", "payload"),
    [
        pytest.param(7, b"\x00", id="unknown record type"),
        pytest.param(RecordType.EVENTS, b"", id="empty events record"),
        pytest.param(RecordType.EVENTS, b"\x09", id="unknown entry type"),
        pytest.param(RecordType.EVENTS, SAMPLE + b"\x00" * 10, id="truncated sample"),
        pytest.param(RecordType.EVENTS, DEFINITION + b"\x00" * 3, id="truncated definition head"),
        pytest.param(
            RecordType.EVENTS,
            DEFINITION + struct.pack("<QB", 1, 1) + b"\x01a",
            id="definition missing its value",
        ),
        pytest.param(
            RecordType.EVENTS,
            DEFINITION + struct.pack("<QB", 1, 1) + b"\x01a\x05ab",
            id="label shorter than its length",
        ),
        pytest.param(
            RecordType.EVENTS,
            DEFINITION + struct.pack("<QB", 1, 1) + b"\x01\xff\x01a",
            id="label not utf-8",
        ),
        pytest.param(
            RecordType.EVENTS,
            DEFINITION + struct.pack("<QB", 1, 2) + b"\x01b\x011\x01a\x012",
            id="labels not sorted",
        ),
        pytest.param(
            RecordType.EVENTS,
            DEFINITION + struct.pack("<QB", 1, 2) + b"\x01a\x011\x01a\x012",
            id="label name twice",
        ),
        pytest.param(
            RecordType.CONFIG_APPLIED,
            _str(b"") + struct.pack("<qI", 0, 2) + _str(b"b@1") + _str(b"a@1"),
            id="config identities not sorted",
        ),
        pytest.param(
            RecordType.CONFIG_APPLIED, _str(b"") + b"\x00" * 5, id="config head truncated"
        ),
        pytest.param(
            RecordType.CONFIG_APPLIED,
            _str(b"") + struct.pack("<qI", 0, 1) + _str(b"a@1") + b"x",
            id="config trailing bytes",
        ),
        pytest.param(RecordType.DELIVERED, b"\x00" * 5, id="delivered head truncated"),
        pytest.param(RecordType.DELIVERED, _delivered(count=1), id="delivery missing"),
        pytest.param(RecordType.DELIVERED, _delivered(b"\x05\x00ab"), id="string truncated"),
        pytest.param(RecordType.DELIVERED, _delivered(_str(b"\xff\xfe")), id="string not utf-8"),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_str(b"cpu_high") + _str(b"v1") + _FIXED[:-1]),
            id="fixed part cut",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED, _fixed(0, 9))),
            id="unknown check state",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED, _fixed(2, 0))),
            id="unknown delivery kind",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED, _fixed(0, 1))),
            id="alert delivered as pending",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED, _fixed(1, 2))),
            id="check removed with a state other than OK",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED, _fixed(1, 0))),
            id="check removed followed by a group",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_str(b"cpu_high") + _str(b"v1") + _FIXED + b"\x01\x00"),
            id="group count cut",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(
                _GOOD_DELIVERY.replace(
                    _GROUP, struct.pack("<I", 2) + b"".join(map(_str, (b"b", b"1", b"a", b"2")))
                )
            ),
            id="group labels not sorted",
        ),
        pytest.param(
            RecordType.DELIVERED, _delivered(_GOOD_DELIVERY) + b"\x00", id="trailing bytes"
        ),
    ],
)
def test_a_corrupted_record_stops_recovery(rtype, payload):
    with pytest.raises(WalCorrupted):
        list(_log_holding(rtype, payload).recover()[1])


def _events_log() -> WalEventLog:
    f = MemoryMedium().open("log")
    list(f.recover())
    return WalEventLog(f)


def test_only_samples_and_definitions_go_into_an_events_record():
    with pytest.raises(TypeError):
        WalEventLog.encode([Delivered(-1)])


def test_events_that_cannot_be_written_are_refused_before_anything_is():
    big = Labels.of({f"label{i:03}": "v" * 255 for i in range(255)})
    with pytest.raises(ValueError, match="exceed a record"):
        WalEventLog.encode([SeriesDefined(SeriesId(1), big)])
    with pytest.raises(ValueError, match="too many labels"):
        WalEventLog.encode(
            [SeriesDefined(SeriesId(1), Labels.of({str(i): "" for i in range(256)}))]
        )
    with pytest.raises(ValueError, match="can't be encoded"):
        WalEventLog.encode([SampleAppended(SeriesId(1), Sample(-1, 0.0))])


def test_a_delivery_that_cannot_be_written_is_refused_before_anything_is():
    log = _events_log()
    with pytest.raises(ValueError, match="string too long"):
        log.append(Delivered(5, (_delivery(target="x" * 0x10000),)))
    with pytest.raises(ValueError, match="exceeds a record"):
        log.append(Delivered(5, (_delivery(target="x" * 0xFFFF),)))
    assert list(log.read()) == []


# --- SERIES_DROPPED (docs/adr/0030) -------------------------------------------


def _ids(*numbers: int) -> tuple[SeriesId, ...]:
    return tuple(SeriesId(n) for n in numbers)


def test_series_dropped_round_trips():
    for event in (
        SeriesDropped(_ids(1, 5, 2**64 - 1), DropReason.OPERATOR, "ünï — gone", -7),
        SeriesDropped(_ids(3), DropReason.TTL, "", 2**62),
    ):
        [payload] = encode_series_dropped(event)
        assert decode_series_dropped(payload) == event
        # Through the log too: written as a record, read back with its LSN.
        log = _events_log()
        [recorded] = log.append(event)
        assert [r.event for r in log.read()] == [event]
        assert recorded.event == event


def test_series_dropped_is_laid_out_as_documented():
    event = SeriesDropped(_ids(1, 2), DropReason.OPERATOR, "x", 3)
    [payload] = encode_series_dropped(event)
    assert payload == (
        b"\x01" + struct.pack("<q", 3) + b"\x01\x00x" + struct.pack("<I", 2)
        + struct.pack("<QQ", 1, 2)
    )  # fmt: skip


def test_a_drop_too_big_for_one_record_is_split_in_order():
    ids = _ids(*range(1, 20_001))
    event = SeriesDropped(ids, DropReason.OPERATOR, "cleanup", 42)
    payloads = encode_series_dropped(event)
    assert len(payloads) > 1
    assert all(len(p) <= MAX_PAYLOAD_SIZE for p in payloads)
    parts = [decode_series_dropped(p) for p in payloads]
    assert all((p.reason, p.note, p.at) == (DropReason.OPERATOR, "cleanup", 42) for p in parts)
    assert tuple(i for p in parts for i in p.series_ids) == ids
    # Written as several records, each one a whole drop, in order.
    log = _events_log()
    written = log.append(event)
    assert [r.event for r in written] == parts
    assert [r.event for r in log.read()] == parts


def test_a_note_that_cannot_fit_is_refused():
    with pytest.raises(ValueError, match="no room"):
        encode_series_dropped(SeriesDropped(_ids(1), DropReason.OPERATOR, "x" * 0xFFFF, 0))
    with pytest.raises(ValueError):  # past a u16 length: no room either
        encode_series_dropped(SeriesDropped(_ids(1), DropReason.OPERATOR, "x" * 0x10000, 0))
    log = _events_log()
    with pytest.raises(ValueError):
        log.append(SeriesDropped(_ids(1), DropReason.OPERATOR, "x" * 0xFFFF, 0))
    assert list(log.read()) == []


def _drop_payload(
    reason=1, at=0, note=b"", count=None, ids=(1, 2), tail=b"", note_len=None
) -> bytes:
    return (
        struct.pack("<Bq", reason, at)
        + struct.pack("<H", len(note) if note_len is None else note_len)
        + note
        + struct.pack("<I", len(ids) if count is None else count)
        + b"".join(struct.pack("<Q", i) for i in ids)
        + tail
    )


def test_the_control_for_the_damaged_drop_records_is_valid():
    assert decode_series_dropped(_drop_payload(note=b"ok")).note == "ok"


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        (b"\x01\x00", "truncated"),
        (_drop_payload(reason=2), "unknown drop reason"),
        (_drop_payload(reason=255), "unknown drop reason"),
        (_drop_payload(ids=()), "at least one"),
        (_drop_payload(ids=(2, 1)), "sorted"),
        (_drop_payload(ids=(1, 1)), "sorted"),
        (_drop_payload(reason=0, note=b"why"), "no note"),
        (_drop_payload(tail=b"\x00"), "trailing"),
        (_drop_payload(count=1), "trailing"),
        (_drop_payload(count=3), "truncated"),
        (_drop_payload(count=2**32 - 1), "truncated"),
        (_drop_payload(note=b"\xff"), "bad string"),
        (_drop_payload(note=b"ab", note_len=200), "truncated string"),
        (_drop_payload()[:10], "truncated string"),  # cut inside the note length
        (_drop_payload()[: 9 + 2 + 2], "truncated"),  # cut inside the count
    ],
)
def test_a_damaged_series_dropped_record_is_corruption(payload, match):
    with pytest.raises(WalCorrupted, match=match):
        decode_series_dropped(payload)
    with pytest.raises(WalCorrupted):
        list(_log_holding(RecordType.SERIES_DROPPED, payload).recover()[1])
