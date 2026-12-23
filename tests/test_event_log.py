"""What the event log refuses to write, and what it refuses to read back.

Every record kind has its corrupted forms here, one test each: a restart
over damaged bytes must stop with WALCorrupted, never with another error
and never with an event that was not written (docs/adr/0024). The fuzz
tests (test_fuzz_decoders.py) look for the cases nobody thought of.
"""

import dataclasses
import os
import struct
from collections.abc import Sequence
from typing import Any, ClassVar, override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    Labels,
    QuarantineCause,
    Recorded,
    Sample,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.events import MAX_ERROR_MESSAGE, MAX_ERROR_TYPE
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.event_log import (
    HASH_SIZE,
    RecordType,
    decode_check_quarantined,
    decode_delivery_failing,
    decode_delivery_restored,
    decode_record,
    decode_scrapers_config_applied,
    decode_segment_compacted,
    decode_series_dropped,
    encode_check_quarantined,
    encode_delivery_failing,
    encode_delivery_restored,
    encode_events,
    encode_scrapers_config_applied,
    encode_segment_compacted,
    encode_series_dropped,
    pack_fact,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import EntryType
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.test_broad_handlers import Dies

SAMPLE, DEFINITION = b"\x00", b"\x01"


def _recovered(rtype: int, payload: bytes) -> list[Recorded]:
    """The events of one raw record, read back from a restarted file as the log decodes it."""
    medium = MemoryMedium()
    f = medium.open("log")
    list(f.recover())
    f.append(rtype, payload)
    return [
        entry
        for lsn, t, p in medium.crash().open("log").recover()
        for entry in decode_record(lsn, t, p)
    ]


def _delivery(**changes: Any) -> Delivery:
    fields: dict[str, Any] = dict(
        check="cpu_high",
        version="v1",
        group=Labels.of({"host": "a"}),
        lsn=100,
        state=Alert.State.FIRING,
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


def test_well_formed_records_read_back_as_written() -> None:
    [entry] = _recovered(RecordType.DELIVERED, _delivered(_GOOD_DELIVERY))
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
            # With no group, as a closing has none: only the kind is wrong.
            _delivered(_GOOD_DELIVERY.replace(_FIXED + _GROUP, _fixed(2, 0))),
            id="unknown delivery kind",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED, _fixed(0, 1))),
            id="alert delivered as pending",
        ),
        pytest.param(
            RecordType.DELIVERED,
            _delivered(_GOOD_DELIVERY.replace(_FIXED + _GROUP, _fixed(1, 2))),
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
def test_a_corrupted_record_stops_recovery(rtype: int, payload: bytes) -> None:
    with pytest.raises(WALCorrupted):
        _recovered(rtype, payload)


def _events_log() -> LogWriter:
    """A new log, recovered and ready for writes."""
    log = LogWriter(MemoryMedium())
    list(log.recover()[1])
    log.finish_recovery()
    return log


def test_only_samples_and_definitions_go_into_an_events_record() -> None:
    with pytest.raises(TypeError):
        encode_events([Delivered(-1)])


def test_events_that_cannot_be_written_are_refused_before_anything_is() -> None:
    big = Labels.of({f"label{i:03}": "v" * 255 for i in range(255)})
    with pytest.raises(ValueError, match="exceed a record"):
        encode_events([SeriesDefined(SeriesId(1), big)])
    with pytest.raises(ValueError, match="too many labels"):
        encode_events([SeriesDefined(SeriesId(1), Labels.of({str(i): "" for i in range(256)}))])
    with pytest.raises(ValueError, match="can't be encoded"):
        encode_events([SampleAppended(SeriesId(1), Sample(-1, 0.0))])


def test_a_delivery_that_cannot_be_written_is_refused_before_anything_is() -> None:
    log = _events_log()
    with pytest.raises(ValueError, match="string too long"):
        log.append(Delivered(5, (_delivery(target="x" * 0x10000),)))
    with pytest.raises(ValueError, match="exceeds a record"):
        log.append(Delivered(5, (_delivery(target="x" * 0xFFFF),)))
    assert list(log.replay(0)) == []


# --- SERIES_DROPPED (docs/adr/0030) -------------------------------------------


def _ids(*numbers: int) -> tuple[SeriesId, ...]:
    return tuple(SeriesId(n) for n in numbers)


def test_series_dropped_round_trips() -> None:
    for event in (
        SeriesDropped(_ids(1, 5, 2**64 - 1), DropReason.OPERATOR, "ünï — gone", -7),
        SeriesDropped(_ids(3), DropReason.TTL, "", 2**62),
    ):
        [payload] = encode_series_dropped(event)
        assert decode_series_dropped(payload) == event
        # Through the log too: written as a record, read back with its LSN.
        log = _events_log()
        [recorded] = log.append(event)
        assert [r.event for r in log.replay(0)] == [event]
        assert recorded.event == event


def test_series_dropped_is_laid_out_as_documented() -> None:
    event = SeriesDropped(_ids(1, 2), DropReason.OPERATOR, "x", 3)
    [payload] = encode_series_dropped(event)
    assert payload == (
        b"\x01" + struct.pack("<q", 3) + b"\x01\x00x" + struct.pack("<I", 2)
        + struct.pack("<QQ", 1, 2)
    )  # fmt: skip


def test_a_drop_too_big_for_one_record_is_split_in_order() -> None:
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
    assert [r.event for r in log.replay(0)] == parts


def test_a_note_that_cannot_fit_is_refused() -> None:
    with pytest.raises(ValueError, match="no room"):
        encode_series_dropped(SeriesDropped(_ids(1), DropReason.OPERATOR, "x" * 0xFFFF, 0))
    with pytest.raises(ValueError, match="no room"):  # past a u16 length: no room either
        encode_series_dropped(SeriesDropped(_ids(1), DropReason.OPERATOR, "x" * 0x10000, 0))
    log = _events_log()
    with pytest.raises(ValueError, match="no room"):
        log.append(SeriesDropped(_ids(1), DropReason.OPERATOR, "x" * 0xFFFF, 0))
    assert list(log.replay(0)) == []


def _drop_payload(
    reason: int = 1,
    at: int = 0,
    note: bytes = b"",
    count: int | None = None,
    ids: Sequence[int] = (1, 2),
    tail: bytes = b"",
    note_len: int | None = None,
) -> bytes:
    return (
        struct.pack("<Bq", reason, at)
        + struct.pack("<H", len(note) if note_len is None else note_len)
        + note
        + struct.pack("<I", len(ids) if count is None else count)
        + b"".join(struct.pack("<Q", i) for i in ids)
        + tail
    )


def test_the_control_for_the_damaged_drop_records_is_valid() -> None:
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
def test_a_damaged_series_dropped_record_is_corruption(payload: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        decode_series_dropped(payload)
    with pytest.raises(WALCorrupted):
        _recovered(RecordType.SERIES_DROPPED, payload)


# --- a scraping leader change in an EVENTS record, the scrapers' config as its own
# (docs/adr/0034) ---

LEADER_CHANGE = b"\x02"


def test_scraping_codes_are_the_ones_the_spec_fixes() -> None:
    # Stored codes: changing one would change what an existing log means.
    assert (EntryType.SCRAPING_LEADER_CHANGED, RecordType.SCRAPERS_CONFIG_APPLIED) == (2, 17)


@pytest.mark.parametrize(
    "change",
    [
        ScrapingLeaderChanged("prod-eu", None, "prometheus-0", 1_000),
        ScrapingLeaderChanged("prød", "prometheus-0", "prometheus-1", 2**64 - 1),
        ScrapingLeaderChanged("", "", "b", 0),
    ],
)
def test_a_leader_change_round_trips_next_to_the_samples_it_lets_in(
    change: ScrapingLeaderChanged,
) -> None:
    # The change goes into the same EVENTS record as its sample (one CRC,
    # one sync): durable together or not at all.
    events: list[DomainEvent] = [
        SeriesDefined(SeriesId(1), Labels.of({"gregoreo_cluster": "prod-eu"})),
        change,
        SampleAppended(SeriesId(1), Sample(1_000, 0.5)),
    ]
    encoded = encode_events(events)
    recorded = list(decode_record(4096, RecordType.EVENTS, encoded.data))
    assert [r.event for r in recorded] == events
    assert [r.lsn for r in recorded] == [4096 + HEADER_SIZE + o for o in encoded.offsets]
    assert encoded.newest == 1_000  # the change's time is not a sample's


def test_a_leader_change_is_laid_out_as_documented() -> None:
    payload = encode_events([ScrapingLeaderChanged("c", "a", "b", 7)]).data
    assert payload == LEADER_CHANGE + struct.pack("<QB", 7, 1) + _str(b"c") + _str(b"b") + _str(
        b"a"
    )
    payload = encode_events([ScrapingLeaderChanged("c", None, "b", 7)]).data
    assert payload == LEADER_CHANGE + struct.pack("<QB", 7, 0) + _str(b"c") + _str(b"b")


def test_a_leader_change_that_cannot_be_written_is_refused() -> None:
    with pytest.raises(ValueError, match="can't be encoded"):
        encode_events([ScrapingLeaderChanged("c", None, "b", -1)])
    with pytest.raises(ValueError, match="string too long"):
        encode_events([ScrapingLeaderChanged("c" * 0x10000, None, "b", 1)])


def _change(
    at: int = 7,
    flag: int = 1,
    cluster: bytes = b"c",
    leader: bytes = b"b",
    previous: bytes | None = b"a",
) -> bytes:
    return (
        LEADER_CHANGE
        + struct.pack("<QB", at, flag)
        + _str(cluster)
        + _str(leader)
        + (_str(previous) if previous is not None else b"")
    )


def test_the_control_for_the_damaged_leader_changes_is_valid() -> None:
    [recorded] = decode_record(0, RecordType.EVENTS, _change())
    assert recorded.event == ScrapingLeaderChanged("c", "a", "b", 7)


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        (_change()[:5], "truncated leader change"),
        (_change(flag=2), "bad previous-leader flag 2"),
        # No previous leader, yet one follows: read as the next entry, it is
        # its length's low byte, 9, which is no entry type.
        (_change(flag=0, previous=b"x" * 9), "unknown entry type 9"),
        (_change(cluster=b"\xff"), "bad string"),
        (_change(previous=None), "truncated string"),
        (_change(leader=b"a"), "leader change not as we write them"),
    ],
)
def test_a_damaged_leader_change_is_corruption(payload: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        list(decode_record(0, RecordType.EVENTS, payload))
    with pytest.raises(WALCorrupted):
        _recovered(RecordType.EVENTS, payload)


@pytest.mark.parametrize(
    "event",
    [
        ScrapersConfigApplied(ScrapersConfig(), 1_700_000_000_000),
        ScrapersConfigApplied(ScrapersConfig("ćluster", "replica", 2**64 - 1), -5),
        ScrapersConfigApplied(None, 0),
    ],
)
def test_scrapers_config_applied_round_trips(event: ScrapersConfigApplied) -> None:
    payload = encode_scrapers_config_applied(event)
    assert decode_scrapers_config_applied(payload) == event
    assert [r.event for r in decode_record(4096, RecordType.SCRAPERS_CONFIG_APPLIED, payload)] == [
        event
    ]


def test_scrapers_config_applied_is_laid_out_as_documented() -> None:
    assert encode_scrapers_config_applied(
        ScrapersConfigApplied(ScrapersConfig("c", "r", 5), 9)
    ) == (struct.pack("<qB", 9, 1) + _str(b"c") + _str(b"r") + struct.pack("<Q", 5))
    assert encode_scrapers_config_applied(ScrapersConfigApplied(None, 9)) == struct.pack(
        "<qB", 9, 0
    )


def test_a_scrapers_config_that_cannot_be_written_is_refused() -> None:
    with pytest.raises(ValueError, match="string too long"):
        encode_scrapers_config_applied(ScrapersConfigApplied(ScrapersConfig("c" * 0x10000), 0))
    with pytest.raises(ValueError, match=r"^scrapers' config can't be encoded"):
        encode_scrapers_config_applied(ScrapersConfigApplied(None, 2**63))


def _scrapers_config(
    flag: int = 1, cluster: bytes = b"c", replica: bytes = b"r", timeout: int = 5, tail: bytes = b""
) -> bytes:
    body = struct.pack("<qB", 9, flag)
    if flag:
        body += _str(cluster) + _str(replica) + struct.pack("<Q", timeout)
    return body + tail


def test_the_control_for_the_damaged_scrapers_configs_is_valid() -> None:
    assert decode_scrapers_config_applied(_scrapers_config()) == ScrapersConfigApplied(
        ScrapersConfig("c", "r", 5), 9
    )


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        (_scrapers_config()[:7], "^truncated scrapers' config record$"),  # cut inside AT
        (_scrapers_config()[:8], "^truncated scrapers' config$"),  # no flag
        (_scrapers_config(flag=2), "bad scrapers' config flag 2"),
        (_scrapers_config()[:-1], "^truncated scrapers' config$"),  # timeout cut
        (_scrapers_config(replica=b"\xff"), "bad string"),
        (_scrapers_config(flag=0, tail=b"\x00"), "trailing bytes in scrapers' config record"),
        (_scrapers_config(tail=b"\x00"), "trailing bytes in scrapers' config record"),
        (_scrapers_config(replica=b"c"), "scrapers' config not as we write them: .*must differ"),
        (_scrapers_config(timeout=0), "scrapers' config not as we write them: .*failover_timeout"),
    ],
)
def test_a_damaged_scrapers_config_record_is_corruption(payload: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        decode_scrapers_config_applied(payload)
    with pytest.raises(WALCorrupted):
        _recovered(RecordType.SCRAPERS_CONFIG_APPLIED, payload)


# --- Problems as facts: a quarantined check, failing and restored delivery ---

# A quiet NaN with payload bits a plain float("nan") doesn't have: kept bit
# for bit, so compared as bytes (NaN != NaN, and so would events holding it).
ODD_NAN = struct.unpack("<d", struct.pack("<Q", 0x7FF8_0000_0000_0001))[0]
CPU = Labels.of({"__name__": "cpu", "host": "ą"})
ERROR = ErrorValue("ZeroDivisionError", "division by zero")


def _bits(x: float) -> bytes:
    return struct.pack("<d", x)


def test_problem_codes_are_the_ones_the_plan_fixes() -> None:
    # Stored codes: changing one would change what an existing log means.
    assert (
        RecordType.CHECK_QUARANTINED,
        RecordType.DELIVERY_FAILING,
        RecordType.DELIVERY_RESTORED,
    ) == (18, 19, 20)


def test_an_error_value_is_the_type_name_and_the_message_cut_to_512() -> None:
    assert MAX_ERROR_MESSAGE == 512
    error = ErrorValue.of(ValueError("x" * 2000))
    assert error == ErrorValue("ValueError", "x" * 512)
    assert len(error.message) == 512
    # Cut by characters, not bytes: 512 of them however long each is in UTF-8.
    assert ErrorValue.of(KeyError("ą")) == ErrorValue("KeyError", "'ą'")
    assert ErrorValue.of(RuntimeError()) == ErrorValue("RuntimeError", "")


def test_an_error_value_is_a_frozen_slotted_value() -> None:
    error = ErrorValue("T", "m")
    with pytest.raises(dataclasses.FrozenInstanceError):
        error.message = "other"  # type: ignore[misc]  # frozen: refused at run time too
    assert not hasattr(error, "__dict__")


class Unprintable(Exception):
    @override
    def __str__(self) -> str:
        raise RuntimeError("a __str__ that raises")


def test_the_error_bounds_are_the_ones_chosen() -> None:
    assert (MAX_ERROR_TYPE, MAX_ERROR_MESSAGE) == (128, 512)


def test_an_error_value_is_made_from_any_exception() -> None:
    # Never raises, whatever the exception: a quarantine must be written, not
    # stop the store (docs/adr/0007). A lone surrogate (a file name decoded
    # with os.fsdecode, say) is escaped, so the fact can be encoded.
    error = ErrorValue.of(OSError(os.fsdecode(b"bad \xff name")))
    assert error == ErrorValue("OSError", "bad \\udcff name")
    pack_fact(CheckQuarantined("c@1", 0, None, error, 0))
    assert ErrorValue.of(Unprintable()) == ErrorValue("Unprintable", "<unprintable Unprintable>")


# Hostile metaclasses: a `__name__` that raises, or is no plain str, which
# `type.__name__`'s own type rules out (the ignores); `of` must survive each.
class _RaisingName(type):
    @override
    @property
    def __name__(cls) -> str:  # type: ignore[override]
        raise RuntimeError("a __name__ that raises")


class _SurrogateName(type):
    @override
    @property
    def __name__(cls) -> str:  # type: ignore[override]
        return "Bad\udcffError"


class _Sly(str):
    """A str whose encode raises: what `of` escapes with must not be its own."""

    @override
    def encode(self, encoding: str = "utf-8", errors: str = "strict") -> bytes:
        raise RuntimeError("an encode that raises")


class _NumberName(type):
    @override
    @property
    def __name__(cls) -> int:  # type: ignore[override]
        return 42


class _SlyName(type):
    @override
    @property
    def __name__(cls) -> _Sly:  # type: ignore[override]
        return _Sly("Sly\udcffError")


class _SlyMessage(Exception):
    @override
    def __str__(self) -> str:
        return _Sly("sly \udcff message")


class _NumberMessage(Exception):
    @override
    def __str__(self) -> str:  # str() itself refuses a non-str from __str__
        return 42  # type: ignore[return-value]


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (_NumberName("E", (Exception,), {})(), ErrorValue("<unnamed>", "")),
        (_SlyName("E", (Exception,), {})(), ErrorValue("Sly\\udcffError", "")),
        (_SlyMessage(), ErrorValue("_SlyMessage", "sly \\udcff message")),
        (_NumberMessage(), ErrorValue("_NumberMessage", "<unprintable _NumberMessage>")),
    ],
)
def test_an_error_value_is_made_from_names_and_messages_that_are_not_plain_str(
    error: BaseException, expected: ErrorValue
) -> None:
    value = ErrorValue.of(error)
    assert value == expected
    assert type(value.type) is str
    assert type(value.message) is str
    [(_, payload, _)] = pack_fact(CheckQuarantined("c@1", 0, None, value, 0))
    assert decode_check_quarantined(payload).error == value


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        # A class name of any length: cut, as the message is.
        (type("A" * 70_000, (Exception,), {})(), "A" * MAX_ERROR_TYPE),
        # A metaclass can make the name anything, or nothing.
        (_RaisingName("E", (Exception,), {})(), "<unnamed>"),
        (_SurrogateName("E", (Exception,), {})(), "Bad\\udcffError"),
    ],
)
def test_an_error_value_is_made_from_any_exception_type(
    error: BaseException, expected: str
) -> None:
    value = ErrorValue.of(error)
    assert value.type == expected
    [(_, payload, _)] = pack_fact(CheckQuarantined("c@1", 0, None, value, 0))
    assert decode_check_quarantined(payload).error == value


class _EndingName(type):
    """A `__name__` that ends the process the first time it is read, and is
    "E" after: what reports a failure here reads the name too."""

    read: ClassVar[list[bool]] = []

    @override
    @property
    def __name__(cls) -> str:  # type: ignore[override]
        if not _EndingName.read:
            _EndingName.read.append(True)
            raise Dies("a __name__ that ends the process")
        return "E"


class _EndingMessage(Exception):
    @override
    def __str__(self) -> str:
        raise Dies("a __str__ that ends the process")


@pytest.mark.parametrize(
    "error", [_EndingName("E", (Exception,), {})(), _EndingMessage()], ids=["name", "message"]
)
def test_an_error_value_lets_what_is_not_an_exception_pass(error: BaseException) -> None:
    # The fallbacks stand in for an error of the exception's own, never for
    # a process that is ending.
    with pytest.raises(Dies):
        ErrorValue.of(error)


def test_an_error_value_is_cut_after_escaping() -> None:
    # Escaping lengthens: 300 surrogates are 1,800 characters once escaped,
    # cut to 512, which still encode.
    error = ErrorValue.of(ValueError("\udcff" * 300))
    assert error.message == ("\\udcff" * 300)[:512]
    pack_fact(CheckQuarantined("c@1", 0, None, error, 0))


def test_an_error_value_that_cannot_be_encoded_is_refused() -> None:
    with pytest.raises(ValueError, match="not UTF-8"):
        ErrorValue("T", "\udcff")
    with pytest.raises(ValueError, match="not UTF-8"):
        ErrorValue("\udcff", "m")


def test_an_error_value_longer_than_we_ever_cut_is_refused() -> None:
    # Checked, not cut again: only ErrorValue.of makes one from an exception,
    # so a longer message is a bug in the caller or bytes we didn't write.
    ErrorValue("T", "x" * 512)
    with pytest.raises(ValueError, match="longer than 512"):
        ErrorValue("T", "x" * 513)
    ErrorValue("T" * 128, "m")
    with pytest.raises(ValueError, match="type longer than 128"):
        ErrorValue("T" * 129, "m")


def test_a_quarantine_cause_is_the_sample_at_the_failed_lsn() -> None:
    # The cause is what was being applied at L, so its LSN is L: anything
    # else is a caller's bug, or bytes we never wrote.
    with pytest.raises(ValueError, match="cause at LSN 5, not at the failed LSN 4"):
        CheckQuarantined("c@1", 4, QuarantineCause(CPU, 1, 0.5, 5), ERROR, 0)


QUARANTINED = [
    CheckQuarantined(
        "cpu@1", 4096, QuarantineCause(CPU, 1_000, 0.5, 4096), ERROR, 1_700_000_000_000
    ),
    CheckQuarantined("cpu@1", 2**64 - 1, None, ErrorValue("", ""), -5),
    CheckQuarantined(
        "", 0, QuarantineCause(Labels(()), 2**64 - 1, float("inf"), 0), ERROR, 2**63 - 1
    ),
]
FAILING = [
    DeliveryFailing("cpu", "1", CPU, 4096, ERROR, 1_700_000_000_000),
    # A removed check's closing: no group, as Delivery.group (docs/adr/0026).
    DeliveryFailing("cpu", "1", None, 4096, ERROR, 1),
    DeliveryFailing("", "", Labels(()), 2**64 - 1, ErrorValue("OSError", "ü" * 512), -(2**63)),
]
RESTORED = [DeliveryRestored(1_700_000_000_000), DeliveryRestored(-(2**63))]


def _pack_problem(
    event: CheckQuarantined | DeliveryFailing | DeliveryRestored,
) -> Sequence[tuple[int, bytes, DomainEvent]]:
    """pack_fact of a problem fact of any kind: its type variable takes one at a time."""
    match event:
        case CheckQuarantined():
            return pack_fact(event)
        case DeliveryFailing():
            return pack_fact(event)
        case DeliveryRestored():
            return pack_fact(event)


# Labels the log accepts one by one, but not in one record: 64 KiB and more.
HUGE = Labels.of({"a": "x" * 40_000, "b": "x" * 40_000})


@pytest.mark.parametrize(
    ("rtype", "event"),
    [
        *((RecordType.CHECK_QUARANTINED, e) for e in QUARANTINED),
        *((RecordType.DELIVERY_FAILING, e) for e in FAILING),
        *((RecordType.DELIVERY_RESTORED, e) for e in RESTORED),
    ],
)
def test_a_problem_fact_round_trips(
    rtype: int, event: CheckQuarantined | DeliveryFailing | DeliveryRestored
) -> None:
    [(written_type, payload, part)] = _pack_problem(event)
    assert (written_type, part) == (rtype, event)  # one record, never split
    # A quarantine's record comes after the one it failed on.
    lsn = event.failed_lsn + 1 if isinstance(event, CheckQuarantined) else 4096
    assert [r.event for r in decode_record(lsn, rtype, payload)] == [event]


@pytest.mark.parametrize("failed_lsn", [4096, 4097, 2**64 - 1])
def test_a_quarantine_not_after_its_failed_lsn_is_corruption(failed_lsn: int) -> None:
    # The fact is appended once L is durable, so it always comes after L: a
    # record saying otherwise is an inconsistent log, refused where it is
    # read (problems as facts, "Recovery").
    payload = encode_check_quarantined(CheckQuarantined("c@1", failed_lsn, None, ERROR, 0))
    with pytest.raises(WALCorrupted, match=f"failed LSN {failed_lsn} not below its own, 4096"):
        list(decode_record(4096, RecordType.CHECK_QUARANTINED, payload))


def test_a_quarantine_cause_keeps_nan_bit_for_bit() -> None:
    event = CheckQuarantined("c@1", 7, QuarantineCause(CPU, 1, ODD_NAN, 7), ERROR, 0)
    payload = encode_check_quarantined(event)
    decoded = decode_check_quarantined(payload)
    assert decoded.cause is not None
    assert _bits(decoded.cause.value) == _bits(ODD_NAN)
    assert encode_check_quarantined(decoded) == payload


def test_problem_facts_go_into_a_segment_like_any_other_fact() -> None:
    m = MemoryMedium()
    log = LogWriter(m, 4096)
    list(log.recover()[1])
    log.finish_recovery()
    written = [*log.append(QUARANTINED[2]), *log.append(FAILING[1]), *log.append(RESTORED[1])]
    log.close()
    log = LogWriter(m.crash(), 4096)
    try:
        assert list(log.recover()[1]) == written
    finally:
        log.close()


def test_check_quarantined_is_laid_out_as_documented() -> None:
    error = _str(b"E") + _str(b"m")
    cause = QuarantineCause(Labels.of({"a": "b"}), 3, 0.5, 4)
    assert encode_check_quarantined(CheckQuarantined("c", 4, cause, ErrorValue("E", "m"), 9)) == (
        struct.pack("<qQB", 9, 4, 1)
        + _str(b"c")
        + struct.pack("<QdQ", 3, 0.5, 4)
        + struct.pack("<I", 1)
        + _str(b"a")
        + _str(b"b")
        + error
    )
    assert encode_check_quarantined(CheckQuarantined("c", 4, None, ErrorValue("E", "m"), 9)) == (
        struct.pack("<qQB", 9, 4, 0) + _str(b"c") + error
    )


def test_delivery_failing_and_restored_are_laid_out_as_documented() -> None:
    event = DeliveryFailing("c", "v", Labels.of({"a": "b"}), 4, ErrorValue("E", "m"), 9)
    assert encode_delivery_failing(event) == (
        struct.pack("<qQB", 9, 4, 0)
        + _str(b"c")
        + _str(b"v")
        + struct.pack("<I", 1)
        + _str(b"a")
        + _str(b"b")
        + _str(b"E")
        + _str(b"m")
    )
    closing = DeliveryFailing("c", "v", None, 4, ErrorValue("E", "m"), 9)
    assert encode_delivery_failing(closing) == (
        struct.pack("<qQB", 9, 4, 1) + _str(b"c") + _str(b"v") + _str(b"E") + _str(b"m")
    )
    assert encode_delivery_restored(DeliveryRestored(9)) == struct.pack("<q", 9)


@pytest.mark.parametrize(
    ("event", "match"),
    [
        (CheckQuarantined("c" * 0x10000, 0, None, ERROR, 0), "string too long"),
        (CheckQuarantined("c", -1, None, ERROR, 0), "can't be encoded"),
        (CheckQuarantined("c", 0, None, ERROR, 2**63), "can't be encoded"),
        (CheckQuarantined("c", 0, QuarantineCause(CPU, -1, 0.0, 0), ERROR, 0), "can't be encoded"),
        (CheckQuarantined("c", -1, QuarantineCause(CPU, 0, 0.0, -1), ERROR, 0), "can't be encoded"),
        (DeliveryFailing("c", "v", CPU, -1, ERROR, 0), "can't be encoded"),
        (DeliveryFailing("c", "v", CPU, 0, ERROR, 2**63), "can't be encoded"),
        (DeliveryFailing("c", "v" * 0x10000, CPU, 0, ERROR, 0), "string too long"),
        (DeliveryRestored(2**63), "can't be encoded"),
        (CheckQuarantined("c", 0, QuarantineCause(HUGE, 0, 0.0, 0), ERROR, 0), "exceeds a record"),
        (DeliveryFailing("c", "v", None, -1, ERROR, 0), "can't be encoded"),
        (DeliveryFailing("c", "v", HUGE, 0, ERROR, 0), "exceeds a record"),
    ],
)
def test_a_problem_fact_that_cannot_be_written_is_refused(
    event: CheckQuarantined | DeliveryFailing | DeliveryRestored, match: str
) -> None:
    # ValueError before anything is written, as for every other fact.
    with pytest.raises(ValueError, match=match):
        _pack_problem(event)


def _quarantined(
    flag: int = 1,
    identity: bytes = b"c",
    labels: bytes = b"",
    tail: bytes = b"",
    error: bytes | None = None,
    cause: bytes | None = None,
    count: int = 0,
) -> bytes:
    """A CHECK_QUARANTINED payload: failed LSN 4, by default with a cause at 4."""
    body = struct.pack("<qQB", 9, 4, flag) + _str(identity)
    if flag:
        body += cause if cause is not None else struct.pack("<QdQ", 3, 0.5, 4)
        body += struct.pack("<I", count) + labels
    return body + (error if error is not None else _str(b"E") + _str(b"m")) + tail


def _failing(
    labels: bytes | None = None, tail: bytes = b"", error: bytes | None = None, kind: int = 0
) -> bytes:
    return (
        struct.pack("<qQB", 9, 4, kind)
        + _str(b"c")
        + _str(b"v")
        + (labels if labels is not None else struct.pack("<I", 0) if kind == 0 else b"")
        + (error if error is not None else _str(b"E") + _str(b"m"))
        + tail
    )


def test_the_controls_for_the_damaged_problem_facts_are_valid() -> None:
    assert decode_check_quarantined(_quarantined()) == CheckQuarantined(
        "c", 4, QuarantineCause(Labels(()), 3, 0.5, 4), ErrorValue("E", "m"), 9
    )
    assert decode_check_quarantined(_quarantined(flag=0)) == CheckQuarantined(
        "c", 4, None, ErrorValue("E", "m"), 9
    )
    assert decode_delivery_failing(_failing()) == DeliveryFailing(
        "c", "v", Labels(()), 4, ErrorValue("E", "m"), 9
    )
    assert decode_delivery_failing(_failing(kind=1)) == DeliveryFailing(
        "c", "v", None, 4, ErrorValue("E", "m"), 9
    )
    assert decode_delivery_restored(struct.pack("<q", 9)) == DeliveryRestored(9)


_UNSORTED = struct.pack("<I", 2) + _str(b"b") + _str(b"1") + _str(b"a") + _str(b"1")
_TOO_LONG = _str(b"E") + _str(b"x" * 513)
_TYPE_TOO_LONG = _str(b"E" * 129) + _str(b"m")


@pytest.mark.parametrize(
    ("rtype", "payload", "match"),
    [
        (RecordType.CHECK_QUARANTINED, _quarantined()[:16], "^truncated quarantine record$"),
        (RecordType.CHECK_QUARANTINED, _quarantined(flag=2), "bad quarantine cause flag 2"),
        (RecordType.CHECK_QUARANTINED, _quarantined(identity=b"\xff"), "bad string"),
        (
            RecordType.CHECK_QUARANTINED,
            _quarantined()[: 17 + 3 + 23],  # head, identity "c", the cause cut
            "^truncated quarantine cause$",
        ),
        (
            RecordType.CHECK_QUARANTINED,
            _quarantined(count=2, labels=_UNSORTED[4:]),
            "labels not sorted",
        ),
        (RecordType.CHECK_QUARANTINED, _quarantined(error=_str(b"E")), "truncated string"),
        (RecordType.CHECK_QUARANTINED, _quarantined(tail=b"\x00"), "trailing bytes in quarantine"),
        (
            RecordType.CHECK_QUARANTINED,
            _quarantined(flag=0, tail=b"\x00"),
            "trailing bytes in quarantine",
        ),
        (
            RecordType.CHECK_QUARANTINED,
            _quarantined(error=_TOO_LONG),
            "quarantine record not as we write them: .*longer than 512",
        ),
        (
            RecordType.CHECK_QUARANTINED,
            _quarantined(error=_TYPE_TOO_LONG),
            "quarantine record not as we write them: .*type longer than 128",
        ),
        (
            RecordType.DELIVERY_FAILING,
            _failing(error=_TYPE_TOO_LONG),
            "delivery failing record not as we write them: .*type longer than 128",
        ),
        (
            RecordType.CHECK_QUARANTINED,
            _quarantined(cause=struct.pack("<QdQ", 3, 0.5, 5)),
            "quarantine record not as we write them: cause at LSN 5, not at the failed LSN 4",
        ),
        (RecordType.DELIVERY_FAILING, _failing()[:16], "^truncated delivery failing record$"),
        (RecordType.DELIVERY_FAILING, _failing(kind=2), "bad delivery failing kind 2"),
        # A closing with a group after it: read as the error, its count's
        # bytes are an empty type and a message cut short.
        (
            RecordType.DELIVERY_FAILING,
            _failing(kind=1, labels=struct.pack("<I", 0)),
            "trailing bytes in delivery failing",
        ),
        (RecordType.DELIVERY_FAILING, _failing(labels=_UNSORTED), "labels not sorted"),
        (RecordType.DELIVERY_FAILING, _failing(labels=b"\x01", error=b""), "truncated labels"),
        (RecordType.DELIVERY_FAILING, _failing(error=b""), "truncated string"),
        (RecordType.DELIVERY_FAILING, _failing(tail=b"\x00"), "trailing bytes in delivery failing"),
        (
            RecordType.DELIVERY_FAILING,
            _failing(error=_TOO_LONG),
            "delivery failing record not as we write them: .*longer than 512",
        ),
        (RecordType.DELIVERY_RESTORED, b"\x00" * 7, "^truncated delivery restored record$"),
        (RecordType.DELIVERY_RESTORED, b"\x00" * 9, "trailing bytes in delivery restored"),
    ],
)
def test_a_damaged_problem_fact_is_corruption(rtype: int, payload: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        list(decode_record(0, rtype, payload))
    with pytest.raises(WALCorrupted):
        _recovered(rtype, payload)


# --- the SEGMENT_COMPACTED record ---------------------------------------------------

_DIGEST = bytes(range(32))


def test_a_segment_compacted_record_round_trips() -> None:
    event = SegmentCompacted(4096, 8192, _DIGEST, 1234)
    payload = encode_segment_compacted(event)
    assert decode_segment_compacted(payload) == event
    assert list(decode_record(64, RecordType.SEGMENT_COMPACTED, payload)) == [Recorded(64, event)]


def test_a_segment_compacted_record_is_laid_out_as_documented() -> None:
    payload = encode_segment_compacted(SegmentCompacted(1, 2, _DIGEST, 3))
    assert payload == struct.pack("<QQQ", 1, 2, 3) + _DIGEST


def test_a_physical_hash_is_the_size_of_the_logs_chain_hashes() -> None:
    # The domain repeats the number (it can't import the infrastructure's).
    assert HASH_SIZE == 32


def test_a_segment_compacted_range_hash_and_size_are_never_malformed() -> None:
    with pytest.raises(ValueError, match=r"empty or negative LSN range \[10, 10\)"):
        SegmentCompacted(10, 10, _DIGEST, 1)
    with pytest.raises(ValueError, match=r"empty or negative LSN range \[-1, 10\)"):
        SegmentCompacted(-1, 10, _DIGEST, 1)
    with pytest.raises(ValueError, match="a physical hash is a sha256: 32 bytes"):
        SegmentCompacted(0, 10, _DIGEST[:-1], 1)
    with pytest.raises(ValueError, match="bytes"):
        SegmentCompacted(0, 10, _DIGEST, 0)
    with pytest.raises(ValueError, match="bytes"):
        SegmentCompacted(0, 10, _DIGEST, -1)


_COMPACTED = encode_segment_compacted(SegmentCompacted(0, 10, _DIGEST, 1))


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        (b"", "wrong size"),
        (_COMPACTED[:-1], "wrong size"),
        (_COMPACTED + b"\x00", "wrong size"),
        (struct.pack("<QQQ", 5, 5, 1) + _DIGEST, "empty .*range"),
        (struct.pack("<QQQ", 9, 5, 1) + _DIGEST, "empty .*range"),
        (struct.pack("<QQQ", 0, 5, 0) + _DIGEST, "0 bytes"),
    ],
)
def test_a_damaged_segment_compacted_record_is_corruption(payload: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        list(decode_record(0, RecordType.SEGMENT_COMPACTED, payload))
