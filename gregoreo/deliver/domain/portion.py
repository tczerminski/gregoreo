"""What a portion may take in the one frame that reports it: the bytes of a delivery and of a
failure, and the most receipts there can be.

`Deliverer` counts them while it tells a portion, before a frame exists. How many bytes one
takes is gregoreo/facts/docs/port.md's: "DELIVERED", "DELIVERY_FAILED". Why there are
portions: docs/adr/0083.
"""

from collections.abc import Sequence

from gregoreo.facts.domain.delivery import NotificationName, Receipt, ReportedFailure

MOST_RECEIPTS = 16
# Each has four fields, a LENGTH and at most 1,024 bytes.
MOST_RECEIPTS_BYTES = MOST_RECEIPTS * 4 * (2 + 1_024)


def size_of(name: NotificationName, receipts: Sequence[Receipt] = ()) -> int:
    """Bytes of one fact in a DELIVERED frame."""

    def text(value: str) -> int:
        return 2 + len(value.encode())

    # ABOUT and FACT, then AT and RECEIPT_COUNT.
    size = 9 + text(name.check) + text(name.version) + 12
    if name.group is not None:
        size += 4 + sum(text(label) + text(value) for label, value in name.group.pairs)
    for told in receipts:
        size += sum(map(text, (told.recipient, told.channel, told.target, told.reference)))
    return size


def size_of_failure(failure: ReportedFailure) -> int:
    """Bytes of one fact in a DELIVERY_FAILED frame."""
    # As a delivery's, but the LENGTHs of two texts stand where RECEIPT_COUNT was: 4 bytes too.
    error = failure.error
    return size_of(failure.name) + len(error.type.encode()) + len(error.message.encode())
