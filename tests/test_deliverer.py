"""`Deliverer`, `deliver`'s use case, over the in-memory fakes of its ports.

One `poll` reads the audit once (`AuditSource.poll`) and hands on, in order, what is owed
after it and lies after the sink's last position. What is owed is `Owed`'s to say, folded
from the audit: a notification that a closing or a quarantine superseded, or that a
`Delivered` names, is not handed on, if that is in the audit by the time of the poll. What
was handed on before is not taken back, and never handed on again.

Damage the source believes is raised after what came before it was notified; a sink that
fails, or a source whose poll raises, stops the poll at once (fail-stop).
"""

import errno
import sys
from dataclasses import replace

import pytest

from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import CheckQuarantined, Delivered, Delivery, ErrorValue, Labels
from gregoreo.facts.domain.audit import AuditEntry, CheckQuarantinedEntry, DeliveredEntry
from gregoreo.facts.domain.checks.base import Alert
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import AuditedNotification
from tests.deliver_fakes import (
    NO_GROUP,
    VERSION,
    MemorySink,
    ScriptedAuditSource,
    removal,
    transition,
    unowed,
)

OK = Alert.State.OK
A, B = Labels.of({"host": "a"}), Labels.of({"host": "b"})


def delivered(
    lsn: int, of: int, group: Labels | None = NO_GROUP, *, last: bool = True
) -> DeliveredEntry:
    """`hot`'s notification of LSN `of` about `group` went out."""
    name = NotificationName("hot", VERSION, group, of)
    state = OK if group is None else Alert.State.FIRING
    return DeliveredEntry(lsn, Delivered((Delivery(name, state, 5_000, (), last),)))


def quarantined(lsn: int, failed_lsn: int) -> CheckQuarantinedEntry:
    error = ErrorValue("ZeroDivisionError", "division by zero")
    return CheckQuarantinedEntry(
        lsn, CheckQuarantined(f"hot@{VERSION}", failed_lsn, None, error, 5_000)
    )


def written(*entries: AuditEntry, first: int = 0) -> list[tuple[AuditPosition, AuditEntry]]:
    """Each entry in a write of its own, at offsets 100 apart from `first` on."""
    return [((first + 100 * n, 0), entry) for n, entry in enumerate(entries)]


def handed(*polls: list[tuple[AuditPosition, AuditEntry]]) -> list[AuditEntry]:
    """What a new `deliver` with an empty sink hands on over `polls`."""
    sink = MemorySink()
    deliverer = Deliverer(ScriptedAuditSource([*polls]), sink)
    count = sum(deliverer.poll() for _ in polls)
    assert count == len(sink.lines)
    where = {id(entry): position for poll in polls for position, entry in poll}
    assert [position for position, _ in sink.lines] == [where[id(told)] for _, told in sink.lines]
    return [told for _, told in sink.lines]


def test_the_owed_notifications_reach_the_sink_in_order() -> None:
    # The removal is of another check: one of `hot` would supersede what it fired.
    fired, removed, resolved = transition(10), removal(20, "gone"), transition(30, OK)
    source = ScriptedAuditSource(
        [
            [((34, 0), unowed(5)), ((101, 0), fired), ((101, 1), removed)],
            [],
            [((300, 0), unowed(25)), ((300, 1), resolved)],
        ]
    )
    sink = MemorySink()
    deliverer = Deliverer(source, sink)
    for _ in range(3):
        deliverer.poll()
    assert sink.lines == [((101, 0), fired), ((101, 1), removed), ((300, 1), resolved)]
    assert deliverer.state is Deliverer.State.FOLLOWING


def test_poll_returns_how_many_were_notified() -> None:
    source = ScriptedAuditSource(
        [
            [((34, 0), unowed(5)), ((101, 0), transition(10)), ((101, 1), removal(11, "gone"))],
            [((200, 0), unowed(20))],
        ]
    )
    deliverer = Deliverer(source, MemorySink())
    assert [deliverer.poll() for _ in range(3)] == [2, 0, 0]


@pytest.mark.parametrize(
    ("after", "left"),
    [
        ((99, 99), [0, 1, 2, 3]),
        ((100, 0), [1, 2, 3]),
        ((100, 1), [2, 3]),  # a later entry of the very write it is in is still to go out
        ((100, 7), [3]),  # a pair, not an offset: past the write's end, before the next
        ((250, 0), []),
    ],
)
def test_a_deliverer_starts_after_the_sink_s_last_position(
    after: AuditPosition, left: list[int]
) -> None:
    held = (after, transition(0, group=B))
    entries: list[tuple[AuditPosition, AuditEntry]] = [
        ((100, 0), removal(1, "gone")),
        ((100, 1), transition(2)),
        ((100, 2), transition(3, OK)),
        ((250, 0), removal(4, "another")),
    ]
    sink = MemorySink([held])
    deliverer = Deliverer(ScriptedAuditSource([entries]), sink)
    assert deliverer.state is Deliverer.State.RESUMING
    assert deliverer.poll() == len(left)
    assert sink.lines == [held, *(entries[at] for at in left)]


# --- what is owed no more by the time it would be handed on ---------------------------------


def test_what_a_closing_superseded_before_it_was_handed_on_is_not() -> None:
    fired, resolved = transition(1, group=A), transition(2, OK, group=A)
    other, newer = transition(3, check="mem"), replace(transition(4, group=A), version="newer")
    earlier, closing = removal(5), removal(6)
    entries = written(fired, resolved, other, newer, earlier, unowed(6), closing)
    assert handed(entries) == [other, newer, closing]


def test_what_was_handed_on_before_its_closing_is_not_taken_back() -> None:
    fired, late, closing = transition(1, group=A), transition(2, group=B), removal(3)
    assert handed(written(fired), written(late, closing, first=500)) == [fired, closing]


def test_what_a_delivered_names_is_not_handed_on() -> None:
    # By name: of two alerts of one LSN, the other one still goes out.
    a, b, closing = transition(1, group=A), transition(1, group=B), removal(3, "gone")
    entries = written(a, b, delivered(2, 1, A), closing)
    assert handed(entries) == [b, closing]
    # The closing of a removed check is delivered by a name with no group.
    gone = removal(4)
    assert handed(written(gone, delivered(5, 4, None))) == []


def test_the_leading_part_of_a_delivery_leaves_its_notification_to_hand_on() -> None:
    fired = transition(1)
    assert handed(written(fired, delivered(2, 1, last=False))) == [fired]
    assert handed(written(fired, delivered(2, 1, last=False), delivered(3, 1))) == []


def test_what_a_quarantine_superseded_is_not_handed_on_and_a_closing_is() -> None:
    before, at, after = (transition(lsn, group=group) for lsn, group in ((1, A), (2, A), (3, B)))
    assert handed(written(before, at, after, quarantined(4, failed_lsn=2))) == [before]
    closing = removal(3)
    assert handed(written(at, closing, quarantined(4, failed_lsn=2))) == [closing]


def test_a_delivered_of_what_was_handed_on_is_passed_over() -> None:
    # What comes to pass once somebody reports what the sink was given.
    fired, resolved = transition(1), transition(3, OK)
    assert handed(written(fired), written(delivered(2, 1), resolved, first=500)) == [
        fired,
        resolved,
    ]


def test_what_was_handed_on_is_not_handed_on_again_while_it_is_owed() -> None:
    # No `Delivered` names it, so the audit says that it is owed for as long as it lives.
    fired, resolved = transition(1), transition(2, OK)
    polls = [written(fired), [], written(unowed(2), resolved, first=500), [], []]
    assert handed(*polls) == [fired, resolved]


def test_a_resumed_deliverer_hands_on_what_is_owed_after_its_position() -> None:
    # The sink holds the first of three alerts. The second was superseded after that, and a
    # closing from before the position is not handed on for having been read again.
    old, first, second = removal(1, "gone"), transition(2, group=A), transition(3, group=B)
    closing, third = removal(4), transition(5, check="mem")
    entries = written(old, first, second, closing, third)
    sink = MemorySink([((100, 0), first)])
    assert Deliverer(ScriptedAuditSource([entries]), sink).poll() == 2
    assert [told for _, told in sink.lines] == [first, closing, third]


def test_a_closing_after_the_position_is_handed_on_and_nothing_from_before_it() -> None:
    # The sink holds both alerts, and the audit owes them still. The closing supersedes them.
    first, second = transition(2, group=A), transition(3, group=B)
    old, closing = removal(1, "gone"), removal(4)
    told = delivered(5, 2, A)
    held: list[tuple[AuditPosition, AuditedNotification]] = [((100, 0), old), ((100, 2), second)]
    sink = MemorySink(held)
    entries: list[tuple[AuditPosition, AuditEntry]] = [
        ((100, 0), old),
        ((100, 1), first),
        ((100, 2), second),
        ((100, 3), closing),
        ((250, 0), told),
    ]
    assert Deliverer(ScriptedAuditSource([entries]), sink).poll() == 1
    assert sink.lines == [*held, ((100, 3), closing)]


def test_an_audit_out_of_the_log_s_order_fails_the_deliverer() -> None:
    # The follower refuses such an audit first. Were one to come through, no notification
    # of it is to be left out without a word.
    source = ScriptedAuditSource([written(transition(5)), written(transition(4), first=500)])
    deliverer = Deliverer(source, MemorySink())
    deliverer.poll()
    with pytest.raises(ValueError, match="below LSN 5"):
        deliverer.poll()
    assert deliverer.state is Deliverer.State.FAILED


def test_a_poll_costs_what_is_new_and_not_what_was_handed_on() -> None:
    # Nothing reports a `Delivered` yet, so the audit owes every notification there was. A
    # poll that went over them all would do so five times a second. Counted: the jumps and
    # branches the interpreter takes in a poll with one new notification.
    def taken(handed_on: int) -> int:
        old = written(*(transition(lsn) for lsn in range(1, handed_on + 1)))
        new = written(transition(handed_on + 1), first=10**9)
        deliverer = Deliverer(ScriptedAuditSource([old, new]), MemorySink())
        assert deliverer.poll() == handed_on
        monitoring, count = sys.monitoring, 0
        events = monitoring.events
        kinds = (events.JUMP, events.BRANCH_LEFT, events.BRANCH_RIGHT)

        def one_more(*_: object) -> None:
            nonlocal count
            count += 1

        tool = monitoring.PROFILER_ID
        monitoring.use_tool_id(tool, "a poll's steps")
        try:
            for kind in kinds:
                monitoring.register_callback(tool, kind, one_more)
            monitoring.set_events(tool, sum(kinds))
            assert deliverer.poll() == 1
        finally:
            monitoring.free_tool_id(tool)
        return count

    few = taken(10)
    assert few > 0
    assert taken(2_000) <= 2 * few


# --- fail-stop ------------------------------------------------------------------------------


def test_entries_before_damage_are_notified_then_damage_is_raised() -> None:
    fired, removed = transition(10), removal(11, "gone")
    source = ScriptedAuditSource([[((101, 0), fired), ((150, 0), removed)]], problem_after=1)
    sink = MemorySink()
    deliverer = Deliverer(source, sink)
    with pytest.raises(AuditDamaged) as raised:
        deliverer.poll()
    assert str(raised.value) == source.problem
    assert sink.lines == [((101, 0), fired), ((150, 0), removed)]
    assert deliverer.state is Deliverer.State.FAILED


def test_a_failing_sink_stops_the_poll_at_that_entry() -> None:
    a, b, c = transition(1), removal(2, "gone"), transition(3, OK)
    source = ScriptedAuditSource(
        [[((10, 0), a), ((20, 0), b), ((30, 0), c)], [((40, 0), removal(4, "another"))]]
    )
    sink = MemorySink()
    sink.fail_after = 1
    deliverer = Deliverer(source, sink)
    with pytest.raises(OSError, match="Input/output error") as raised:
        deliverer.poll()
    assert raised.value.errno == errno.EIO
    # The failing notify's line reached the sink whole (as a journal whose
    # sync failed); nothing after it was tried.
    assert sink.lines == [((10, 0), a), ((20, 0), b)]
    assert deliverer.state is Deliverer.State.FAILED
    assert source.polled == 1


def test_a_source_that_raises_fails_the_deliverer() -> None:
    # Fail-stop on the way in too: an error reading the audit is not a poll.
    source = ScriptedAuditSource([[((10, 0), transition(1))]])
    source.raises = OSError(errno.EIO, "Input/output error")
    sink = MemorySink()
    deliverer = Deliverer(source, sink)
    with pytest.raises(OSError, match="Input/output error") as raised:
        deliverer.poll()
    assert raised.value.errno == errno.EIO
    assert deliverer.state is Deliverer.State.FAILED
    assert (source.polled, sink.lines) == (1, [])
    with pytest.raises(IllegalTransition):
        deliverer.poll()
    assert (deliverer.state, source.polled, sink.lines) == (Deliverer.State.FAILED, 1, [])
