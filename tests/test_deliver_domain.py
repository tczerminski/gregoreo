"""What `deliver` owes: `owed`, the domain function over the audit's entries.

An entry is owed when it is a notification (an alert's transition, a
check's removal) and its audit position is strictly after `after`, the
position of the last one already notified. Positions are pairs (the audit
LSN of the entry's write, its index in that write), compared as pairs, so a
later entry of the very write `after` is in is still owed.
"""

from gregoreo.deliver.domain.owed import owed
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks.base import Alert
from tests.deliver_fakes import removal, transition, unowed


def test_owed_keeps_only_transitions_and_removals_in_order() -> None:
    fired, removed, resolved = transition(10), removal(20), transition(30, Alert.State.OK)
    entries: list[tuple[tuple[int, int], AuditEntry]] = [
        ((34, 0), unowed(5)),
        ((101, 0), fired),
        ((101, 1), unowed(11)),
        ((200, 0), removed),
        ((300, 0), unowed(25)),
        ((300, 1), resolved),
    ]
    assert owed(entries, None) == [((101, 0), fired), ((200, 0), removed), ((300, 1), resolved)]


def test_owed_skips_entries_at_or_before_after() -> None:
    a, b, c, d = transition(1), removal(2), transition(3, Alert.State.OK), removal(4)
    entries: list[tuple[tuple[int, int], AuditEntry]] = [
        ((100, 0), a),
        ((100, 1), b),
        ((100, 2), c),
        ((250, 0), d),
    ]
    # At `after` itself: already notified. A later entry of the same write: owed.
    assert owed(entries, (100, 1)) == [((100, 2), c), ((250, 0), d)]
    # A pair, not an offset: an index past the write's end still sorts before the next write.
    assert owed(entries, (100, 7)) == [((250, 0), d)]
    assert owed(entries, (250, 0)) == []
    assert owed(entries, (99, 99)) == entries


def test_nothing_is_owed_from_an_empty_poll() -> None:
    assert owed([], None) == []
    assert owed([], (40, 3)) == []
