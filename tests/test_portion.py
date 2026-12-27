"""`size_of`: the bytes a notification takes in the DELIVERED frame that reports it.

`deliver` counts them before it sends, to tell no more than one frame can report. They are
held to bytes put together from the page (tests/port_deliveries.py) and to the codec. Which
notifications go out together is in tests/test_deliverer_reports.py.
"""

import pytest

from gregoreo.deliver.domain.portion import size_of
from gregoreo.facts.domain import Labels, Receipt
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.port import ReportedDelivered
from gregoreo.facts.infrastructure.port_codec import encode
from tests.port_deliveries import delivered, named


def alert(lsn: int, group: dict[str, str] | None = None, check: str = "cpu") -> NotificationName:
    return NotificationName(check, "v1", Labels.of(group or {}), lsn)


@pytest.mark.parametrize(
    "receipts",
    [(), (Receipt("żółw", "pager", "+48 600", "m-1"), Receipt("", "", "", ""))],
    ids=["no receipts", "receipts"],
)
@pytest.mark.parametrize(
    "name",
    [
        alert(1),
        alert(1, {"host": "a", "rack": "zażółć 東京 🔥"}),
        alert(1, {"host": ""}, check="zażółć"),
        NotificationName("cpu", "v1", None, 1),
        NotificationName("c" * 255, "ż" * 127, None, 2**63),
        alert(1, {"l": "é" * 30_000}),
    ],
    ids=["no labels", "labels", "an empty value", "a closing", "long names", "wide"],
)
def test_a_notification_takes_the_bytes_of_its_fact(
    name: NotificationName, receipts: tuple[Receipt, ...]
) -> None:
    fields = [(one.recipient, one.channel, one.target, one.reference) for one in receipts]
    size = len(delivered(named(name), fields))
    frame = encode(ReportedDelivered((ReportedDelivery(name, 1, receipts),)))
    assert int.from_bytes(frame[:4], "little") == 4 + size  # the page's COUNT, and the report
    assert size_of(name, receipts) == size
