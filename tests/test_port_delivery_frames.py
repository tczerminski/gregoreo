"""DELIVERED and DELIVERY_FAILED: every bound of the page, at its limit and one past it.

The shared vectors (tests/vectors/port/, read by tests/test_port_codec.py) hold a case of
each rule. Here each bound is tried on every field it is about, and what is too large for
a vector. The bytes are put together from the page (tests/port_deliveries.py), never by
the codec under test.
"""

import dataclasses
import itertools
import struct

import pytest

from gregoreo.facts.domain import ErrorValue, Labels, Receipt, port
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.infrastructure import port_codec
from tests.port_deliveries import (
    ALERT,
    AT,
    DELIVERED,
    DELIVERY_FAILED,
    GROUP,
    REMOVED,
    body,
    delivered,
    failed,
    labels,
    notification,
    text,
)
from tests.test_port_codec import LIMIT, framed, read

ALERT_NAME = NotificationName("cpu", "0123abcd", Labels(tuple(GROUP)), 4096)
CLOSING_NAME = dataclasses.replace(ALERT_NAME, group=None)
FIELDS = ("recipient", "channel", "target", "reference")
# A text of n bytes, of characters of 1 to 4 bytes: a bound counted in characters passes
# with the first and not with the others.
FILLS = ("x", "é", "€", "😀")


def of_bytes(size: int, fill: str) -> str:
    whole, rest = divmod(size, len(fill.encode()))
    return fill * whole + "x" * rest


def refused(kind: int, *reports: bytes) -> None:
    """A frame of `reports` ends the stream with code 4."""
    with pytest.raises(port.BadFrame) as bad:
        read(framed(kind, body(*reports)))
    assert bad.value.code is port.EndCode.BAD_BODY
    assert str(bad.value)


def deliveries(*reports: bytes) -> tuple[ReportedDelivery, ...]:
    frame = read(framed(DELIVERED, body(*reports)))
    assert isinstance(frame, port.ReportedDelivered)
    return frame.deliveries


def failures(*reports: bytes) -> tuple[ReportedFailure, ...]:
    frame = read(framed(DELIVERY_FAILED, body(*reports)))
    assert isinstance(frame, port.ReportedDeliveryFailed)
    return frame.failures


# --- which notification -------------------------------------------------------------------


@pytest.mark.parametrize("fill", FILLS)
def test_a_check_and_its_version_have_255_bytes_at_most(fill: str) -> None:
    longest, over = of_bytes(255, fill), of_bytes(256, fill)
    for name, fits, past in (
        (
            dataclasses.replace(ALERT_NAME, check=longest),
            notification(check=longest),
            notification(check=over),
        ),
        (
            dataclasses.replace(ALERT_NAME, version=longest),
            notification(version=longest),
            notification(version=over),
        ),
    ):
        assert deliveries(delivered(fits)) == (ReportedDelivery(name, AT, ()),)
        assert [one.name for one in failures(failed(fits))] == [name]
        refused(DELIVERED, delivered(past))
        refused(DELIVERY_FAILED, failed(past))


def test_any_about_but_the_two_of_the_page_is_a_bad_body() -> None:
    for about in range(2, 256):
        # Whether the reader took it for an alert or for a removed check, nothing else in
        # these is wrong.
        for group in (b"", labels(GROUP)):
            name = notification(about=about, group=group)
            refused(DELIVERED, delivered(name))
            refused(DELIVERY_FAILED, failed(name))


def test_a_check_that_groups_by_nothing_is_not_a_removed_one() -> None:
    # Both have no label, and are two notifications: `Owed` would not find the one under
    # the name of the other.
    nothing = notification(group=labels(()))
    removed = notification(about=REMOVED)
    assert len(nothing) == len(removed) + 4
    assert [one.name.group for one in deliveries(delivered(nothing), delivered(removed))] == [
        Labels(()),
        None,
    ]
    assert [one.name.group for one in failures(failed(removed), failed(nothing))] == [
        None,
        Labels(()),
    ]


def test_a_removed_check_has_no_byte_of_a_group() -> None:
    for group in (labels(()), labels(GROUP)):
        name = notification(about=REMOVED, group=group)
        refused(DELIVERED, delivered(name))
        refused(DELIVERY_FAILED, failed(name))


def test_the_labels_of_a_group_are_those_of_the_audit() -> None:
    # In the order of their names' bytes, no name twice: the client copies them. A label a
    # series does not have is there with an empty value.
    good = (("", "x"), ("a", ""), ("é", "x"), ("\uffff", ""), ("😀", "é"))
    [one] = deliveries(delivered(notification(group=labels(good))))
    assert one.name.group == Labels(good)
    for bad in (good[::-1], (*good, good[-1]), (("a", "1"), ("a", "2"))):
        refused(DELIVERED, delivered(notification(group=labels(bad))))
        refused(DELIVERY_FAILED, failed(notification(group=labels(bad))))


# --- receipts -----------------------------------------------------------------------------


@pytest.mark.parametrize("fill", FILLS)
@pytest.mark.parametrize("field", range(4), ids=FIELDS)
def test_a_field_of_a_receipt_has_1024_bytes_at_most(field: int, fill: str) -> None:
    def receipt(size: int) -> list[str]:
        fields = [""] * 4
        fields[field] = of_bytes(size, fill)
        return fields

    [one] = deliveries(delivered(notification(), [receipt(1_024)]))
    assert one.receipts == (Receipt(*receipt(1_024)),)
    refused(DELIVERED, delivered(notification(), [receipt(1_025)]))
    # Also where it is not the first of its report, and its report not the first of the frame.
    refused(
        DELIVERED,
        delivered(notification()),
        delivered(notification(about=REMOVED), [["a"] * 4, receipt(1_025)]),
    )


@pytest.mark.parametrize("about", [ALERT, REMOVED])
def test_a_delivery_has_16_receipts_at_most(about: int) -> None:
    def receipts(count: int) -> list[list[str]]:
        return [[f"r{i}", "slack", "#ops", ""] for i in range(count)]

    name = notification(about=about)
    for count in (0, 1, 15, 16):
        [one] = deliveries(delivered(name, receipts(count)))
        assert one.receipts == tuple(Receipt(*fields) for fields in receipts(count))
    refused(DELIVERED, delivered(name, receipts(17)))
    # Each report has 16 of its own.
    assert len(deliveries(*(delivered(name, receipts(16)) for _ in range(3)))) == 3


def test_the_largest_delivery_there_can_be_fits_a_frame() -> None:
    # The page: "every `Delivered` fits a frame". 255 labels is the most a series has.
    group = tuple((f"{i:03}" + "n" * 252, "v" * 255) for i in range(255))
    name = notification(check="c" * 255, version="v" * 255, group=labels(group))
    largest = delivered(name, [["r" * 1_024] * 4] * 16)
    assert len(largest) == 9 + 2 * 257 + 4 + 255 * 514 + 12 + 16 * 4 * 1_026
    assert 4 + len(largest) < LIMIT
    [one] = deliveries(largest)
    assert (len(one.receipts), one.name.group) == (16, Labels(group))
    assert port_codec.encode(port.ReportedDelivered((one,))) == framed(DELIVERED, body(largest))


# --- what went wrong ------------------------------------------------------------------------


@pytest.mark.parametrize("fill", FILLS)
def test_the_texts_of_an_error_are_bounded_in_characters(fill: str) -> None:
    longest = ErrorValue(fill * 128, fill * 512)
    [one] = failures(failed(notification(), longest.type, longest.message))
    assert one == ReportedFailure(ALERT_NAME, AT, longest)
    refused(DELIVERY_FAILED, failed(notification(), fill * 129, ""))
    refused(DELIVERY_FAILED, failed(notification(), "", fill * 513))
    refused(
        DELIVERY_FAILED,
        failed(notification()),
        failed(notification(about=REMOVED), "", fill * 513),
    )


# --- the reports of a frame ---------------------------------------------------------------------


def test_the_reports_of_a_frame_keep_their_order() -> None:
    names = [notification(fact=fact, about=fact % 2) for fact in (9, 4, 7, 4)]
    told = deliveries(*(delivered(name, at=at) for at, name in enumerate(names)))
    assert [(one.name.lsn, one.at) for one in told] == [(9, 0), (4, 1), (7, 2), (4, 3)]
    lost = failures(*(failed(name, at=at) for at, name in enumerate(names)))
    assert [(one.name.lsn, one.at) for one in lost] == [(9, 0), (4, 1), (7, 2), (4, 3)]


@pytest.mark.parametrize("kind", [DELIVERED, DELIVERY_FAILED])
def test_a_full_frame_is_taken_and_one_more_report_is_too_long(kind: int) -> None:
    # The smallest reports there can be: a removed check with an empty name and version.
    # 25 bytes, so a refusal of each (8 bytes) fits the acknowledgement too.
    name = notification(about=REMOVED, check="", version="")
    report = delivered(name) if kind == DELIVERED else failed(name, "", "")
    assert len(report) == 25
    most = (LIMIT - 4) // 25
    frame = framed(kind, body(*[report] * most))
    decoded = read(frame)
    assert isinstance(decoded, port.ReportedDelivered | port.ReportedDeliveryFailed)
    assert port_codec.encode(decoded) == frame
    with pytest.raises(port.BadFrame) as bad:
        port_codec.head(framed(kind, body(*[report] * (most + 1)))[:8])
    assert bad.value.code is port.EndCode.TOO_LONG


@pytest.mark.parametrize("kind", [DELIVERED, DELIVERY_FAILED])
def test_a_body_cut_anywhere_is_a_bad_one(kind: int) -> None:
    report = (
        delivered(notification(), [["alice", "slack", "#ops", "1"]])
        if kind == DELIVERED
        else failed(notification())
    )
    whole = body(report, report)
    read(framed(kind, whole))
    for size in range(len(whole)):
        with pytest.raises(port.BadFrame) as bad:
            read(framed(kind, whole[:size]))
        assert bad.value.code is port.EndCode.BAD_BODY, size


def test_what_is_over_a_bound_is_named_before_what_follows_it_is_read() -> None:
    # Each body ends with the number that is wrong. So it is judged as it is met, not after
    # what it counts, and whoever wrote the client is told of it and not of a short body.
    head = struct.pack("<BQ", ALERT, 4096)
    wide = struct.pack("<H", 256)
    count = struct.pack("<qI", AT, 17)
    for kind, report, reason in (
        (DELIVERED, struct.pack("<BQ", 2, 4096), "a notification about 2"),
        (DELIVERY_FAILED, struct.pack("<BQ", 255, 4096), "a notification about 255"),
        (DELIVERED, head + wide, "a string of 256 bytes, over 255"),
        (DELIVERY_FAILED, head + text("cpu") + wide, "a string of 256 bytes, over 255"),
        (DELIVERED, notification() + count, "17 receipts, over 16"),
    ):
        with pytest.raises(port.BadFrame, match=f"^{reason}$") as bad:
            read(framed(kind, body(report)))
        assert bad.value.code is port.EndCode.BAD_BODY


# --- what a caller must never ask for ------------------------------------------------------------

_TOLD = Receipt("alice", "slack", "#ops")


def _delivery(name: NotificationName, *receipts: Receipt, at: int = AT) -> port.Frame:
    return port.ReportedDelivered((ReportedDelivery(name, at, receipts),))


def _failure(name: NotificationName, *, at: int = AT) -> port.Frame:
    return port.ReportedDeliveryFailed((ReportedFailure(name, at, ErrorValue("E", "")),))


@pytest.mark.parametrize(
    "name",
    [
        dataclasses.replace(ALERT_NAME, check="é" * 128),
        dataclasses.replace(ALERT_NAME, version="é" * 128),
        dataclasses.replace(ALERT_NAME, check="\ud800"),
        dataclasses.replace(ALERT_NAME, group=Labels((("a", "x" * 65_536),))),
        dataclasses.replace(ALERT_NAME, lsn=-1),
        dataclasses.replace(ALERT_NAME, lsn=2**64),
    ],
    ids=[
        "a check of 256 bytes",
        "a version of 256 bytes",
        "a check that is not Unicode text",
        "a label over 65,535 bytes",
        "a fact below 0",
        "a fact over u64",
    ],
)
def test_a_name_the_page_does_not_allow_is_never_encoded(name: NotificationName) -> None:
    # Sent, it would end the stream that the other reports share. The type of the exception
    # is `encode`'s own to say, as for any other frame (tests/test_port_codec.py).
    for good, bad in (
        (_delivery(ALERT_NAME), _delivery(name)),
        (_failure(ALERT_NAME), _failure(name)),
    ):
        assert port_codec.encode(good)
        with pytest.raises((ValueError, struct.error)):
            port_codec.encode(bad)


def test_more_than_16_receipts_a_time_over_i64_or_too_many_reports_are_never_encoded() -> None:
    assert port_codec.encode(_delivery(ALERT_NAME, *[_TOLD] * 16))
    one = ReportedDelivery(CLOSING_NAME, AT, (Receipt("r" * 1_024, "", ""),))
    # Over 1,024 bytes each, and 300 of them are over 262,144.
    for frame in (
        _delivery(ALERT_NAME, *[_TOLD] * 17),
        _delivery(ALERT_NAME, at=2**63),
        _failure(ALERT_NAME, at=-(2**63) - 1),
        port.ReportedDelivered((one,) * 300),
    ):
        with pytest.raises((ValueError, struct.error)):
            port_codec.encode(frame)


def test_a_caller_is_told_which_bound_it_broke() -> None:
    name = dataclasses.replace(ALERT_NAME, version="é" * 128)
    for frame, reason in (
        (_delivery(name), "a string of 256 bytes, over 255"),
        (_delivery(ALERT_NAME, *[_TOLD] * 17), "17 receipts, over 16"),
    ):
        with pytest.raises(ValueError, match=f"^{reason}$"):
            port_codec.encode(frame)


# --- who reads them ---------------------------------------------------------------------------------


def test_a_client_skips_a_good_frame_of_its_own_kinds() -> None:
    # `ingest` sends neither. A client that decoded one would take it for something told.
    for kind, report in itertools.product(
        (DELIVERED, DELIVERY_FAILED), (delivered(notification()), failed(notification()))
    ):
        data = framed(kind, body(report))
        head = port_codec.head(data[:8], from_ingest=True)
        assert port_codec.decode_told(head, data[8:]) is None
