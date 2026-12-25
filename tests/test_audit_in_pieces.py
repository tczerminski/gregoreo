"""A start reads the whole audit, which is never deleted, and holds a piece of it at a time.

`FollowedAudit` gives the entries as it reads them, and `Deliverer` folds each as it comes and
tells nothing before the last: a later entry may show that an earlier notification was
delivered. What is held is counted in entries and in writes, not in bytes.
"""

import errno
import weakref
from collections.abc import Callable, Iterator
from typing import override

import pytest

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain import DeliveryRestored
from gregoreo.facts.domain.audit import AuditEntry, DeliveryRestoredEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium
from tests.deliver_fakes import MemoryReports, MemorySink, WallClock, removal, transition
from tests.stores import open_test_store, whole_records

CPU = {"__name__": "cpu"}
WRITES = 2_500
PIECE = 1_000  # writes: the most that may be held at once
type Read = Iterator[tuple[AuditPosition, AuditEntry]]


class Watched(AuditFollower):
    """A follower that counts the writes each of its polls returned."""

    def __init__(self, medium: MemoryMedium) -> None:
        super().__init__(medium)
        self.pieces: list[int] = []

    @override
    def poll(self, max_writes: int | None = None) -> list[AuditEntry]:
        entries = super().poll(max_writes)
        self.pieces.append(len(set(self.last_offsets)))
        return entries


@pytest.fixture(scope="module")
def written() -> MemoryMedium:
    """An audit of `WRITES` writes and some: an alert that changes with each sample."""
    medium = MemoryMedium()
    with open_test_store(medium, [Check("cpu", CPU, 0.9)]) as store:
        for time in range(WRITES):
            store.append(CPU, time, float(time % 2 == 0))
    return medium


def whole(medium: MemoryMedium) -> list[tuple[AuditPosition, AuditEntry]]:
    """The audit read at once, each entry with its write and its place in that."""
    follower = AuditFollower(medium)
    entries = follower.poll()
    places: dict[int, int] = {}
    positions = []
    for offset in follower.last_offsets:
        places[offset] = places.get(offset, -1) + 1
        positions.append((offset, places[offset]))
    return list(zip(positions, entries, strict=True))


def test_the_first_entry_is_there_when_one_piece_is_read(written: MemoryMedium) -> None:
    expected = whole(written)
    follower = Watched(written)
    source = FollowedAudit(follower)
    read = iter(source.poll())
    first = next(read)
    assert len(follower.pieces) == 1
    assert [first, *read] == expected
    assert sum(follower.pieces) >= WRITES
    assert max(follower.pieces) <= PIECE
    assert (list(source.poll()), source.problem) == ([], None)


def test_damage_past_the_first_piece_is_a_problem_after_all_before_it(
    written: MemoryMedium,
) -> None:
    medium = MemoryMedium()
    medium.replace(AUDIT, written.content(AUDIT))
    entries = medium.content(AUDIT)
    at = len(entries) * 3 // 4
    damaged = whole_records(medium, AUDIT)[at][0]
    entries[at] = TORN
    medium.replace(AUDIT, entries)
    source = FollowedAudit(AuditFollower(medium))
    before = [(position, entry) for position, entry in whole(written) if position[0] < damaged]
    assert list(source.poll()) == before
    assert source.problem is None  # believed at the second look
    assert list(source.poll()) == []
    assert source.problem is not None


class Pieces:
    """An `AuditSource` whose polls give what these make, as they make it."""

    problem = None

    def __init__(self, *polls: Callable[[], Read]) -> None:
        self._polls = list(polls)

    def poll(self) -> Read:
        return self._polls.pop(0)() if self._polls else iter(())


def test_nothing_is_told_before_the_last_entry_is_read() -> None:
    sink, reports = MemorySink(), MemoryReports()

    def read() -> Read:
        for lsn in range(300):  # more than go out together
            yield (100 * lsn, 0), transition(lsn)
            assert (sink.lines, reports.frames) == ([], [])
        yield (90_000, 0), removal(300)

    deliverer = Deliverer(Pieces(read), sink, reports, WallClock())
    assert [deliverer.poll(), deliverer.poll()] == [1, 0]
    assert sink.lines == [((90_000, 0), removal(300))]


def test_an_audit_that_cannot_be_read_to_its_end_tells_nothing() -> None:
    sink, reports = MemorySink(), MemoryReports()

    def read() -> Read:
        yield (0, 0), transition(1)
        raise OSError(errno.EIO, "Input/output error")

    deliverer = Deliverer(Pieces(read), sink, reports, WallClock())
    with pytest.raises(OSError, match="Input/output error"):
        deliverer.poll()
    assert (sink.lines, reports.frames) == ([], [])
    assert deliverer.state is Deliverer.State.FAILED


class Seen(DeliveryRestoredEntry):
    """An entry that is no notification, and whose end can be seen."""

    __slots__ = ("__weakref__",)


def test_an_entry_that_was_folded_is_not_held() -> None:
    made: list[weakref.ref[Seen]] = []
    held: list[int] = []

    def read() -> Read:
        for lsn in range(500):
            entry = Seen(lsn, DeliveryRestored(lsn))
            made.append(weakref.ref(entry))
            yield (100 * lsn, 0), entry
            del entry
            held.append(sum(ref() is not None for ref in made))

    Deliverer(Pieces(read), MemorySink(), MemoryReports(), WallClock()).poll()
    assert len(held) == 500
    assert max(held) <= 2  # the one in hand, and the one before it
