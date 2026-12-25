"""A DELIVERED payload written by hand from its layout, field by field.

The layout, little endian, is what a `Delivered` is in the WAL (record type 28) and in the
audit's entry of it. A str is a u16 length and UTF-8; labels are a u32 count, then a name
and a value each:

    COUNT u32, then COUNT deliveries:
      ABOUT u8 (0 an alert, 1 a removed check) | LAST u8 | STATE u8 | LSN u64 | AT i64
      CHECK str | VERSION str | GROUP labels (ABOUT 0 only)
      RECEIPT_COUNT u16, then RECIPIENT, CHANNEL, TARGET, REFERENCE, each a str

The reference the codec is held to, so it takes nothing from gregoreo's encoders. Every
field that says how the rest is read can be given another value: a test of a refusal
changes one.
"""

import struct
from collections.abc import Sequence

from gregoreo.facts.domain import Delivered, Delivery, Labels, Receipt
from gregoreo.facts.domain.checks import Alert

# The state's code: 1 is a series' phase, never an alert's state (docs/adr/0028).
STATE = {Alert.State.OK: 0, Alert.State.FIRING: 2}

# A payload's own head, and what one delivery holds beside its strings.
COUNT_SIZE = 4
FIXED_SIZE = 1 + 1 + 1 + 8 + 8


def text(value: str | bytes) -> bytes:
    raw = value if isinstance(value, bytes) else value.encode()
    return struct.pack("<H", len(raw)) + raw


def labels_bytes(labels: Labels) -> bytes:
    pairs = b"".join(text(name) + text(value) for name, value in labels.pairs)
    return struct.pack("<I", len(labels.pairs)) + pairs


def receipt_bytes(receipt: Receipt) -> bytes:
    fields = (receipt.recipient, receipt.channel, receipt.target, receipt.reference)
    return b"".join(text(field) for field in fields)


def delivery_bytes(
    delivery: Delivery,
    *,
    about: int | None = None,
    last: int | None = None,
    state: int | None = None,
    receipt_count: int | None = None,
    receipts: bytes | None = None,
) -> bytes:
    name = delivery.name
    fixed = (
        (1 if name.group is None else 0) if about is None else about,
        int(delivery.last) if last is None else last,
        STATE[delivery.state] if state is None else state,
    )
    told = b"".join(map(receipt_bytes, delivery.receipts)) if receipts is None else receipts
    return (
        struct.pack("<BBBQq", *fixed, name.lsn, delivery.at)
        + text(name.check)
        + text(name.version)
        + (b"" if name.group is None else labels_bytes(name.group))
        + struct.pack("<H", len(delivery.receipts) if receipt_count is None else receipt_count)
        + told
    )


def payload_of(deliveries: Sequence[bytes], *, count: int | None = None) -> bytes:
    count = len(deliveries) if count is None else count
    return struct.pack("<I", count) + b"".join(deliveries)


def delivered_bytes(delivered: Delivered) -> bytes:
    return payload_of([delivery_bytes(one) for one in delivered.deliveries])
