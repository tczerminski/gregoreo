"""`portion`: the names `deliver` hands on together, before it reports them in one frame.

The oldest owed first, as many as `most` says and as fit into `room` bytes. A notification
counts with the size of its fact in a DELIVERED frame that has no receipts yet
(gregoreo/facts/docs/port.md): what the receipts of a send will take, nobody knows before
it. The sizes here are those of bytes put together from the page (tests/port_deliveries.py).
"""

from collections.abc import Sequence

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.deliver.domain.portion import portion
from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import ReportedDelivered
from gregoreo.facts.infrastructure.port_codec import encode
from tests.port_deliveries import delivered, named
from tests.port_serving import LIMIT


def alert(lsn: int, group: dict[str, str] | None = None, check: str = "cpu") -> NotificationName:
    return NotificationName(check, "v1", Labels.of(group or {}), lsn)


def size_of(name: NotificationName) -> int:
    return len(delivered(named(name)))


def wide(lsn: int, size: int) -> NotificationName:
    """An alert whose fact, with no receipts, is `size` bytes. Its one label is of characters
    of two bytes, so that counting characters is not enough."""
    left = size - size_of(alert(lsn, {"l": ""}))
    name = alert(lsn, {"l": "é" * (left // 2) + "x" * (left % 2)})
    assert size_of(name) == size
    return name


def owed(names: Sequence[NotificationName]) -> Owed[str]:
    held = Owed[str]()
    for name in names:
        held.decided(name, "kept")
    return held


def test_the_oldest_come_first_and_no_more_than_asked() -> None:
    names = [alert(lsn) for lsn in range(250)]
    assert portion(owed(names), 100, LIMIT) == names[:100]
    assert portion(owed(names[:99]), 100, LIMIT) == names[:99]
    assert portion(owed([]), 100, LIMIT) == []


@pytest.mark.parametrize(
    "name",
    [
        alert(1),
        alert(1, {"host": "a", "rack": "zażółć 東京 🔥"}),
        alert(1, {"host": ""}, check="zażółć"),
        NotificationName("cpu", "v1", None, 1),
        NotificationName("c" * 255, "ż" * 127, None, 2**63),
        wide(1, 60_000),
        wide(1, 60_001),
    ],
    ids=["no labels", "labels", "an empty value", "a closing", "long names", "wide", "wide, odd"],
)
def test_a_notification_takes_the_bytes_of_its_fact(name: NotificationName) -> None:
    size = size_of(name)
    frame = encode(ReportedDelivered((ReportedDelivery(name, 1, ()),)))
    assert int.from_bytes(frame[:4], "little") == 4 + size  # the page's COUNT, and the fact
    assert portion(owed([name]), 100, size) == [name]
    assert portion(owed([name]), 100, size - 1) == []


def test_the_first_that_does_not_fit_ends_the_portion() -> None:
    # The small one after it would fit. It waits: the order they were decided in is kept.
    names = [wide(1, 60_000), wide(2, 50_000), wide(3, 60_001), alert(4)]
    assert portion(owed(names), 100, 170_000) == names[:2]
    assert portion(owed(names), 100, 170_001) == names[:3]


def test_what_is_owed_is_not_changed() -> None:
    names = [alert(lsn) for lsn in range(5)]
    held = owed(names)
    portion(held, 2, LIMIT)
    assert [name for name, _ in held] == names


_GROUPS = st.one_of(
    st.none(),
    st.dictionaries(
        st.text(min_size=1, max_size=5),
        st.one_of(st.sampled_from(["", "a", "zażółć", "🔥"]), st.text(max_size=8)),
        max_size=3,
    ).map(Labels.of),
)
_NAMES = st.lists(st.tuples(st.text(min_size=1, max_size=5), _GROUPS), max_size=8).map(
    lambda drawn: [NotificationName(c, "v", g, lsn) for lsn, (c, g) in enumerate(drawn)]
)


@given(_NAMES, st.integers(0, 9), st.data())
def test_a_portion_is_the_longest_start_of_what_is_owed_that_fits(
    names: list[NotificationName], most: int, data: st.DataObject
) -> None:
    held = owed(names)
    left = [name for name, _ in held]  # a closing superseded some
    edges = [sum(map(size_of, left[:n])) for n in range(len(left) + 1)]
    room = data.draw(st.one_of(st.sampled_from(edges), st.integers(0, edges[-1] + 1)))
    longest = max(n for n, taken in enumerate(edges) if taken <= room and n <= most)
    assert portion(held, most, room) == left[:longest]
