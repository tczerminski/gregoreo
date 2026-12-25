"""The DELIVERED record: which notifications went out, each by its name, and who was told.

Its bytes are pinned by hand (tests/delivered_bytes.py writes the layout; one record is a
literal here), so an encoder and a decoder that agree on another layout fail. Then what is
refused, on the way in and on the way out, and the cut: a `Delivered` over a record goes
into several, filled with whole deliveries; one delivery over a record is cut by its
receipts, and only its final part has `last`.
"""

import dataclasses
import itertools
import struct
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import override

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    Delivered,
    Delivery,
    DeliveryRestored,
    Labels,
    Receipt,
    Recorded,
)
from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.audit_codec import AuditKind, decode_write
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    decode_delivered,
    decode_record,
    encode_delivered,
)
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.delivered_bytes import (
    COUNT_SIZE,
    FIXED_SIZE,
    delivered_bytes,
    delivery_bytes,
    payload_of,
    text,
)
from tests.hypothesis_profiles import examples
from tests.medium_tools import files
from tests.stores import fd_path, whole_records

OK, FIRING = Alert.State.OK, Alert.State.FIRING
A = Labels.of({"host": "a"})
MSG = Receipt("alice", "slack", "#oncall", "msg-1")


def alert(lsn: int = 100, *receipts: Receipt, group: Labels = A) -> Delivery:
    return Delivery(NotificationName("cpu", "v1", group, lsn), FIRING, 1_000, receipts)


def closing(lsn: int = 100, *receipts: Receipt) -> Delivery:
    return Delivery(NotificationName("cpu", "v1", None, lsn), OK, 1_000, receipts)


def new_log(medium: Medium) -> LogWriter:
    log = LogWriter(medium)
    list(log.recover()[1])
    log.finish_recovery()
    return log


# --- the layout ------------------------------------------------------------------------


def test_a_delivered_is_laid_out_as_documented() -> None:
    told = Delivered((alert(0x1122, MSG), closing(7)))
    literal = bytes.fromhex(
        "02000000"  # COUNT
        "00 01 02 2211000000000000 e803000000000000"  # ABOUT, LAST, STATE, LSN, AT
        "0300 637075 0200 7631"  # CHECK, VERSION
        "01000000 0400 686f7374 0100 61"  # GROUP
        "0100"  # RECEIPT_COUNT
        "0500 616c696365 0500 736c61636b 0700 236f6e63616c6c 0500 6d73672d31"
        "01 01 00 0700000000000000 e803000000000000"  # a closing: no GROUP
        "0300 637075 0200 7631"
        "0000"
    )
    assert encode_delivered(told) == literal
    assert decode_delivered(literal) == told
    assert delivered_bytes(told) == literal  # and so does the reference of the other tests


@pytest.mark.parametrize("count", [0, 1, 16])
@pytest.mark.parametrize("of", [alert, closing])
def test_a_delivery_with_its_receipts_reads_as_it_was_written(
    of: Callable[..., Delivery], count: int
) -> None:
    receipts = [
        Receipt(f"r{i}", "mail", f"{i}@example.org", "" if i % 2 else "ü") for i in range(count)
    ]
    event = Delivered((of(5, *receipts),))
    payload = delivered_bytes(event)
    assert encode_delivered(event) == payload
    assert decode_delivered(payload) == event
    assert list(decode_record(64, RecordType.DELIVERED, payload)) == [Recorded(64, event)]


@pytest.mark.parametrize("of", [alert, closing])
def test_a_delivery_of_the_last_lsn_an_i64_holds_is_taken(of: Callable[..., Delivery]) -> None:
    # One more is refused (below); a bound one too low would refuse this one.
    event = Delivered((of(2**63 - 1),))
    payload = delivered_bytes(event)
    assert struct.pack("<Q", 2**63 - 1) in payload
    assert encode_delivered(event) == payload
    assert decode_delivered(payload) == event


def test_the_type_of_the_record_is_28_and_4_is_no_type_any_more() -> None:
    # The layout changed, so the number did. An old record is refused by it, never read
    # as something else.
    assert RecordType(28) is RecordType.DELIVERED
    assert 4 not in set(RecordType)


_TEXT = st.text(max_size=6)
_INT64 = st.integers(-(2**63), 2**63 - 1)
_LSN = st.integers(0, 2**63 - 1)
_RECEIPTS = st.lists(st.builds(Receipt, _TEXT, _TEXT, _TEXT, _TEXT), max_size=3).map(tuple)
_GROUPS = st.dictionaries(st.sampled_from(["a", "b", "é"]), _TEXT, max_size=3).map(Labels.of)
_ALERTS = st.builds(
    Delivery,
    st.builds(NotificationName, _TEXT, _TEXT, _GROUPS, _LSN),
    st.sampled_from([OK, FIRING]),
    _INT64,
    _RECEIPTS,
    st.booleans(),
)
_CLOSINGS = st.builds(
    Delivery,
    st.builds(NotificationName, _TEXT, _TEXT, st.none(), _LSN),
    st.just(OK),
    _INT64,
    _RECEIPTS,
    st.booleans(),
)


@settings(max_examples=examples(300))
@given(st.lists(_ALERTS | _CLOSINGS, min_size=1, max_size=4))
def test_any_delivered_is_the_bytes_of_its_layout_both_ways(deliveries: list[Delivery]) -> None:
    told = Delivered(tuple(deliveries))
    event(f"receipts: {min(2, max(len(d.receipts) for d in deliveries))}")
    payload = delivered_bytes(told)
    assert encode_delivered(told) == payload
    assert decode_delivered(payload) == told


# --- what is refused --------------------------------------------------------------------


def _spoilt(at: int, value: int) -> bytes:
    raw = bytearray(delivered_bytes(Delivered((alert(100, MSG),))))
    raw[at] = value
    return bytes(raw)


_SORTED = delivery_bytes(alert(group=Labels.of({"a": "1", "b": "2"})))
_UNSORTED = _SORTED.replace(text("a"), text("c"))  # c before b, as `Labels` never has them
_LONG = b"x" * 1_025

DAMAGED: dict[str, tuple[bytes, str]] = {
    "no count": (b"\x00" * 3, "delivered"),
    "a delivery missing": (payload_of([], count=1), "delivery"),
    "a count far over what is there": (
        payload_of([delivery_bytes(alert(100, MSG))], count=2**32 - 1),
        "delivery",
    ),
    "a count under what is there": (
        payload_of([delivery_bytes(alert())] * 2, count=1),
        "trailing bytes",
    ),
    "the fixed part cut": (payload_of([delivery_bytes(alert())[: FIXED_SIZE - 1]]), "delivery"),
    "an unknown about": (payload_of([delivery_bytes(alert(), about=2)]), "(?i)about 2"),
    "a closing's about before a group": (
        payload_of([delivery_bytes(alert(100, MSG), about=1, state=0)]),
        "delivered|delivery|label|string|trailing",
    ),
    "an alert's about with no group": (
        payload_of([delivery_bytes(closing(), about=0)]),
        "delivered|delivery|label|string",
    ),
    "a last that is no flag": (payload_of([delivery_bytes(alert(), last=2)]), "(?i)last 2"),
    "a state with no code": (_spoilt(COUNT_SIZE + 2, 1), "unknown check state 1"),
    "an unknown state": (_spoilt(COUNT_SIZE + 2, 3), "unknown check state 3"),
    # An LSN is an offset, and wherever else the log keeps one it is an i64: a snapshot could
    # not hold what this names, and no segment would roll any more.
    "an LSN over an i64": (payload_of([delivery_bytes(alert(2**63))]), "LSN"),
    "a closing's LSN over an i64": (payload_of([delivery_bytes(closing(2**64 - 1))]), "LSN"),
    "a closing that is firing": (payload_of([delivery_bytes(closing(), state=2)]), "closing"),
    "the check cut": (payload_of([delivery_bytes(alert())[: FIXED_SIZE + 3]]), "string"),
    "a check not utf-8": (_spoilt(COUNT_SIZE + FIXED_SIZE + 2, 0xFF), "string"),
    "the group's count cut": (payload_of([delivery_bytes(alert())[: FIXED_SIZE + 9 + 2]]), "label"),
    "the group not sorted": (payload_of([_UNSORTED]), "sorted"),
    "the receipts' count cut": (payload_of([delivery_bytes(alert())[:-1]]), "delivery"),
    "one receipt fewer than counted": (
        payload_of([delivery_bytes(alert(100, MSG), receipt_count=2)]),
        "string",
    ),
    "one receipt more than counted": (
        payload_of([delivery_bytes(alert(100, MSG, MSG), receipt_count=1)]),
        "trailing bytes",
    ),
    "a reference cut": (payload_of([delivery_bytes(alert(100, MSG))[:-1]]), "string"),
    "a receipt's field cut inside a character": (
        payload_of(
            [
                delivery_bytes(
                    alert(),
                    receipt_count=1,
                    receipts=text("é".encode()[:1]) + text("") * 3,
                )
            ]
        ),
        "string",
    ),
    **{
        f"a {field} over the bound": (
            payload_of(
                [
                    delivery_bytes(
                        alert(),
                        receipt_count=1,
                        receipts=text("") * at + text(_LONG) + text("") * (3 - at),
                    )
                ]
            ),
            "1,?024",
        )
        for at, field in enumerate(("recipient", "channel", "target", "reference"))
    },
    "trailing bytes": (delivered_bytes(Delivered((alert(),))) + b"\x00", "trailing bytes"),
}


@pytest.mark.parametrize("name", DAMAGED)
def test_bytes_no_store_writes_are_corruption(name: str) -> None:
    payload, why = DAMAGED[name]
    with pytest.raises(WALCorrupted, match=why):
        decode_delivered(payload)
    with pytest.raises(WALCorrupted, match=why):
        list(decode_record(0, RecordType.DELIVERED, payload))
    # The audit's entry of it holds the same bytes, after SOURCE_LSN|KIND|LENGTH.
    with pytest.raises(WALCorrupted, match=why):
        decode_write(struct.pack("<QBI", 0, AuditKind.DELIVERED, len(payload)) + payload)


def test_a_record_of_the_old_type_is_corruption() -> None:
    # Whatever it holds: what type 4 held, or the new layout under the old number.
    for payload in (struct.pack("<qI", 100, 0), delivered_bytes(Delivered((alert(),)))):
        with pytest.raises(WALCorrupted, match="unknown record type 4"):
            list(decode_record(0, 4, payload))


def test_a_receipt_s_field_holds_1024_bytes_of_utf_8_and_no_more() -> None:
    fits = "é" * 512
    full = Receipt(fits, fits, fits, fits)
    for field in dataclasses.fields(Receipt):
        with pytest.raises(ValueError, match=r"1,?024"):
            dataclasses.replace(full, **{field.name: fits + "x"})
        with pytest.raises(ValueError, match=r"1,?024"):
            dataclasses.replace(full, **{field.name: "é" * 513})  # characters are not counted


def test_a_closing_is_ok_and_nothing_else() -> None:
    assert closing().state is OK
    with pytest.raises(ValueError, match="closing"):
        Delivery(NotificationName("cpu", "v1", None, 100), FIRING, 1_000, ())
    # The empty group is a real one: the one alert of a check without `independent_by`.
    assert alert(group=Labels(())).state is FIRING


def test_a_delivery_is_the_last_part_unless_it_says_otherwise() -> None:
    assert alert().last is True
    assert dataclasses.replace(alert(), last=False) != alert()


# --- the cut ------------------------------------------------------------------------------


def _parts_in(medium: MemoryMedium) -> list[Delivered]:
    """The DELIVERED records of the log's one segment, in order, each within a record."""
    [segment] = [name for name in medium.names() if name.startswith("wal/")]
    payloads = [p for _, rtype, p in whole_records(medium, segment) if rtype == 28]
    assert all(len(payload) <= MAX_PAYLOAD_SIZE for payload in payloads)
    return [decode_delivered(payload) for payload in payloads]


def _records_for(sizes: Sequence[int]) -> int:
    """How many records hold deliveries of `sizes`, each filled with whole ones, in order."""
    records, free = 1, MAX_PAYLOAD_SIZE - COUNT_SIZE
    for size in sizes:
        if size > free:
            records, free = records + 1, MAX_PAYLOAD_SIZE - COUNT_SIZE
        free -= size
    return records


def _many(count: int) -> tuple[Delivery, ...]:
    return tuple(
        alert(
            i, Receipt(f"person-{i}", "slack", "#" + "x" * 200), group=Labels.of({"host": f"h{i}"})
        )
        for i in range(count)
    )


def test_deliveries_over_a_record_go_into_as_many_as_their_sizes_ask() -> None:
    medium = MemoryMedium()
    log = new_log(medium)
    told = _many(500)
    written = log.append(Delivered(told))
    log.close()
    records = _records_for([len(delivery_bytes(one)) for one in told])
    assert records > 2
    parts = _parts_in(medium)
    assert len(parts) == records
    # Whole deliveries, in order, none cut; and the log hands back what it wrote.
    assert [one for part in parts for one in part.deliveries] == list(told)
    assert [entry.event for entry in written] == parts
    lsns = [entry.lsn for entry in written]
    assert lsns == sorted(set(lsns))
    again = LogWriter(medium.crash())
    assert [r for r in again.recover()[1] if isinstance(r.event, Delivered)] == written
    again.close()


def test_a_record_is_filled_to_its_last_byte() -> None:
    # Two deliveries that fill one exactly, then two that miss it by a byte.
    def filling(size: int) -> tuple[Delivery, ...]:
        first = alert(1, *[Receipt("x" * 1_024, "", "")] * 40)
        free = size - COUNT_SIZE - len(delivery_bytes(first)) - len(delivery_bytes(alert(2)))
        whole, rest = divmod(free, 8 + 1_024)
        assert rest >= 8
        receipts = [Receipt("y" * 1_024, "", "")] * whole + [Receipt("z" * (rest - 8), "", "")]
        return first, alert(2, *receipts)

    for size, records in ((MAX_PAYLOAD_SIZE, 1), (MAX_PAYLOAD_SIZE + 1, 2)):
        told = filling(size)
        assert len(delivered_bytes(Delivered(told))) == size
        medium = MemoryMedium()
        log = new_log(medium)
        log.append(Delivered(told))
        log.close()
        parts = _parts_in(medium)
        assert len(parts) == records
        assert [one for part in parts for one in part.deliveries] == list(told)


def test_each_record_is_synced_before_the_next_is_written(tmp_path: Path) -> None:
    # So a crash leaves the deliveries of a prefix of the records, never a later one alone.
    calls: list[str] = []

    class Noting(FileOps):
        def _note(self, call: str, fd: int) -> None:
            if fd_path(fd).endswith(".seg"):
                calls.append(call)

        @override
        def write(self, fd: int, data: bytes) -> int:
            self._note("write", fd)
            return super().write(fd, data)

        @override
        def fsync(self, fd: int) -> None:
            self._note("sync", fd)
            super().fsync(fd)

    told = _many(500)
    with DiskMedium(tmp_path, base_of, ops=Noting()) as medium:
        log = new_log(medium)
        calls.clear()
        written = log.append(Delivered(told))
        log.close()
    assert len(written) == _records_for([len(delivery_bytes(one)) for one in told])
    assert [call for call, _ in itertools.groupby(calls)] == ["write", "sync"] * len(written)
    assert calls.count("sync") == len(written)


def test_a_delivery_over_a_record_is_cut_by_its_receipts_and_only_its_end_is_last() -> None:
    # The most the port lets one notification have: 16 receipts of four full fields.
    receipts = [Receipt(*(f"{i:02}{field}" + "x" * 1_021 for field in "rctf")) for i in range(16)]
    whole = alert(100, *receipts)
    assert len(delivery_bytes(whole)) > MAX_PAYLOAD_SIZE
    medium = MemoryMedium()
    log = new_log(medium)
    written = log.append(Delivered((whole,)))
    log.close()
    parts = _parts_in(medium)
    assert [entry.event for entry in written] == parts
    assert len(parts) == 2
    [first], [second] = (part.deliveries for part in parts)
    assert (first.last, second.last) == (False, True)
    # Each repeats the head, and the receipts are all there, once and in order.
    assert dataclasses.replace(first, receipts=(), last=True) == alert(100)
    assert dataclasses.replace(second, receipts=()) == alert(100)
    assert (*first.receipts, *second.receipts) == tuple(receipts)
    assert first.receipts
    assert second.receipts


def test_every_part_of_a_cut_delivery_is_as_full_as_it_can_be() -> None:
    # Three records' worth, a small receipt first: no part but the end has room to spare.
    big = [Receipt(*(f"{i:02}{field}" + "x" * 1_021 for field in "rctf")) for i in range(40)]
    sizes = [len(b"".join(text(field) for field in dataclasses.astuple(r))) for r in (MSG, *big)]
    room = MAX_PAYLOAD_SIZE - COUNT_SIZE - len(delivery_bytes(alert(100)))
    counts, free = [0], room
    for size in sizes:
        if size > free:
            counts, free = [*counts, 0], room
        counts[-1] += 1
        free -= size
    assert len(counts) == 3
    medium = MemoryMedium()
    log = new_log(medium)
    log.append(Delivered((alert(100, MSG, *big),)))
    log.close()
    parts = [one for part in _parts_in(medium) for one in part.deliveries]
    assert [len(one.receipts) for one in parts] == counts


@pytest.mark.parametrize("of", [alert, closing])
def test_a_cut_delivery_among_others_keeps_every_notification_whole_and_in_order(
    of: Callable[..., Delivery],
) -> None:
    # A store's own receiver may return any number of receipts: here three records' worth.
    receipts = [Receipt(f"{i:03}" + "x" * 1_000, "mail", "t") for i in range(200)]
    told = (alert(1, MSG), of(2, *receipts), alert(3), alert(4, MSG))
    medium = MemoryMedium()
    log = new_log(medium)
    log.append(Delivered(told))
    log.close()
    parts = [one for part in _parts_in(medium) for one in part.deliveries]
    joined = {
        name: list(those) for name, those in itertools.groupby(parts, key=lambda one: one.name)
    }
    assert list(joined) == [one.name for one in told]
    for whole in told:
        those = joined[whole.name]
        assert [one.last for one in those] == [False] * (len(those) - 1) + [True]
        assert tuple(r for one in those for r in one.receipts) == whole.receipts
        assert {(one.state, one.at) for one in those} == {(whole.state, whole.at)}
    assert len(joined[told[1].name]) >= 4


def _group_of(size: int) -> Labels:
    """A group whose labels take `size` bytes."""
    value = "v" * 0xFFFF
    room = size - 4 - 2 - 1 - 2  # COUNT, the name's and the value's length, the name
    assert 0 <= room <= 0xFFFF
    return Labels.of({"a": value[:room]})


# What one delivery of `alert` holds beside its group.
_BESIDE_GROUP = FIXED_SIZE + len(text("cpu") + text("v1")) + 2
_ROOM = MAX_PAYLOAD_SIZE - COUNT_SIZE - _BESIDE_GROUP


def test_a_head_that_fills_a_record_is_written_and_one_byte_more_is_refused() -> None:
    fits = alert(100, group=_group_of(_ROOM))
    assert len(delivered_bytes(Delivered((fits,)))) == MAX_PAYLOAD_SIZE
    medium = MemoryMedium()
    log = new_log(medium)
    log.append(DeliveryRestored(1))
    before = files(medium)
    # In the middle of others, none of which is written either.
    for told in ((), (MSG,)):
        over = alert(100, *told, group=_group_of(_ROOM + 1))
        with pytest.raises(ValueError, match="record"):
            log.append(Delivered((*_many(500), over, alert(7, MSG))))
        assert files(medium) == before
    log.append(Delivered((fits,)))
    log.close()
    assert _parts_in(medium) == [Delivered((fits,))]


def test_a_head_that_leaves_no_room_for_one_receipt_is_refused() -> None:
    # Cut by its receipts, such a delivery never comes to an end: no part can take one.
    size = len(b"".join(text(field) for field in dataclasses.astuple(MSG)))
    medium = MemoryMedium()
    log = new_log(medium)
    before = files(medium)
    with pytest.raises(ValueError, match="record"):
        log.append(Delivered((alert(100, MSG, group=_group_of(_ROOM - size + 1)),)))
    assert files(medium) == before
    # Room for the first receipt is not room for each.
    larger = dataclasses.replace(MSG, reference=MSG.reference + "x")
    with pytest.raises(ValueError, match="record"):
        log.append(Delivered((alert(100, MSG, larger, group=_group_of(_ROOM - size)),)))
    assert files(medium) == before
    # With room for one, each goes in a record of its own.
    log.append(Delivered((alert(100, MSG, MSG, group=_group_of(_ROOM - size)),)))
    log.close()
    parts = [one for part in _parts_in(medium) for one in part.deliveries]
    assert [(one.receipts, one.last) for one in parts] == [((MSG,), False), ((MSG,), True)]


def test_a_delivery_that_cannot_be_encoded_is_refused_before_anything_is_written() -> None:
    medium = MemoryMedium()
    log = new_log(medium)
    before = files(medium)
    whole = alert(100, MSG)
    name = whole.name
    bad = {
        "a check over a string": dataclasses.replace(
            whole, name=dataclasses.replace(name, check="x" * 0x10000)
        ),
        "an LSN below 0": dataclasses.replace(whole, name=dataclasses.replace(name, lsn=-1)),
        "an LSN over an i64": dataclasses.replace(whole, name=dataclasses.replace(name, lsn=2**63)),
        "a time over an i64": dataclasses.replace(whole, at=2**63),
    }
    for one in bad.values():
        with pytest.raises(ValueError, match=r"can't be encoded|too long"):
            log.append(Delivered((alert(1), one)))
        assert files(medium) == before
    log.close()
