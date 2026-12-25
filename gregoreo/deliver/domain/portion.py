"""Which notifications go out together, before `deliver` reports them in one frame.

How many bytes one takes there is gregoreo/facts/docs/port.md's: "DELIVERED". Why there are
portions: docs/adr/0083.
"""

from collections.abc import Sequence
from itertools import islice

from gregoreo.facts.domain.delivery import NotificationName, Receipt
from gregoreo.facts.domain.owed import Owed

# The most bytes the receipts of one notification take: 16 of them, of four fields, each a
# LENGTH and at most 1,024 bytes.
MOST_RECEIPTS_BYTES = 16 * 4 * (2 + 1_024)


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


def portion[Told](owed: Owed[Told], most: int, room: int) -> list[NotificationName]:
    """The names to hand on together: the oldest owed first, at most `most`, and as many as
    fit into `room` bytes with no receipts yet.

    The first that does not fit ends the portion, though a smaller one after it might fit.
    Options were filling the room with whatever fits (fewer frames, but a later alert would
    go out before an earlier one, and a receiver would hear of the end of an alert before
    its start) or this. Cost: a frame part empty.
    """
    names = []
    for name, _ in islice(owed, most):
        room -= size_of(name)
        if room < 0:
            break
        names.append(name)
    return names
