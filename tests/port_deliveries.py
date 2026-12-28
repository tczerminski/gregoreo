"""DELIVERED and DELIVERY_FAILED as gregoreo/facts/docs/port.md lays them out.

The bytes are put together here field by field, from the page and never by gregoreo's
encoder, so a test can say what a report must look like, or damage one field and keep the
rest. `meant` reads what the shared vectors say of these two kinds.
"""

import struct
from collections.abc import Sequence
from typing import Any

from gregoreo.facts.domain import ErrorValue, Labels, Receipt, port
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure

DELIVERED, DELIVERY_FAILED = 2, 3  # KIND
ALERT, REMOVED = 0, 1  # ABOUT

type Pairs = Sequence[tuple[str, str]]
type Receipts = Sequence[Sequence[str | bytes]]

GROUP: Pairs = (("host", "a"),)
AT = 1_700_000_000_000


def text(value: str | bytes) -> bytes:
    raw = value.encode() if isinstance(value, str) else value
    return struct.pack("<H", len(raw)) + raw


def labels(pairs: Pairs, *, count: int | None = None) -> bytes:
    count = len(pairs) if count is None else count
    return struct.pack("<I", count) + b"".join(text(x) for pair in pairs for x in pair)


def notification(
    *,
    about: int = ALERT,
    fact: int = 4096,
    check: str | bytes = "cpu",
    version: str | bytes = "0123abcd",
    group: bytes | None = None,
) -> bytes:
    """NOTIFICATION. `group` is the bytes where GROUP stands: by default those of `GROUP`
    for an alert, and none for anything else."""
    if group is None:
        group = labels(GROUP) if about == ALERT else b""
    return struct.pack("<BQ", about, fact) + text(check) + text(version) + group


def delivered(
    name: bytes, receipts: Receipts = (), *, at: int = AT, count: int | None = None
) -> bytes:
    """One report of DELIVERED."""
    count = len(receipts) if count is None else count
    fields = b"".join(text(field) for receipt in receipts for field in receipt)
    return name + struct.pack("<qI", at, count) + fields


def failed(
    name: bytes,
    error_type: str | bytes = "OSError",
    error_message: str | bytes = "no route",
    *,
    at: int = AT,
) -> bytes:
    """One report of DELIVERY_FAILED."""
    return name + struct.pack("<q", at) + text(error_type) + text(error_message)


def body(*reports: bytes, count: int | None = None) -> bytes:
    """The BODY of either kind."""
    return struct.pack("<I", len(reports) if count is None else count) + b"".join(reports)


def named(name: NotificationName) -> bytes:
    """NOTIFICATION of `name`."""
    group = b"" if name.group is None else labels(name.group.pairs)
    about = REMOVED if name.group is None else ALERT
    return notification(
        about=about, fact=name.lsn, check=name.check, version=name.version, group=group
    )


def meant(means: dict[str, Any]) -> port.Frame:
    """The frame of either kind that a vector's `means` describes."""

    def name(told: dict[str, Any]) -> NotificationName:
        assert ("group" in told) == (told["about"] == ALERT)
        group = Labels(tuple((n, v) for n, v in told["group"])) if "group" in told else None
        return NotificationName(told["check"], told["check_version"], group, told["fact"])

    def receipt(told: dict[str, str]) -> Receipt:
        return Receipt(told["recipient"], told["channel"], told["target"], told["reference"])

    if means["kind"] == "DELIVERED":
        return port.ReportedDelivered(
            tuple(
                ReportedDelivery(
                    name(told["notification"]), told["at"], tuple(map(receipt, told["receipts"]))
                )
                for told in means["reports"]
            )
        )
    return port.ReportedDeliveryFailed(
        tuple(
            ReportedFailure(
                name(told["notification"]),
                told["at"],
                ErrorValue(told["error_type"], told["error_message"]),
            )
            for told in means["reports"]
        )
    )
