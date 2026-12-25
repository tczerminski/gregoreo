"""What `Deliverer` hands to its sink, over the in-memory fakes of its ports.

One `poll` reads the audit once (`AuditSource.poll`) and hands on, in order, what is owed
after it. What is owed is `Owed`'s to say, folded from the whole audit, and nothing else
decides: a notification that a closing or a quarantine superseded, or that a `Delivered`
names, is not handed on, if that is in the audit by the time of the poll. What the sink holds
from before is not asked. What was handed on is not taken back, and not handed on again in
the same run.

Here `ingest` acknowledges each report at once. What is reported, and what becomes of it
without an acknowledgement, is tests/test_deliverer_reports.py.

Damage the source believes is raised after what came before it was notified; a sink that
fails, or a source whose poll raises, stops the poll at once (fail-stop).
"""

import errno
import sys
from collections.abc import Callable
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
    MemoryReports,
    MemorySink,
    ScriptedAuditSource,
    WallClock,
    removal,
    transition,
    unowed,
)

OK = Alert.State.OK
A, B = Labels.of({"host": "a"}), Labels.of({"host": "b"})


def delivered(
    lsn: int, of: int, group: Labels | None = NO_GROUP, *, last: bool = True, check: str = "hot"
) -> DeliveredEntry:
    """`check`'s notification of LSN `of` about `group` went out."""
    name = NotificationName(check, VERSION, group, of)
    state = OK if group is None else Alert.State.FIRING
    return DeliveredEntry(lsn, Delivered((Delivery(name, state, 5_000, (), last),)))


def quarantined(lsn: int, failed_lsn: int) -> CheckQuarantinedEntry:
    error = ErrorValue("ZeroDivisionError", "division by zero")
    return CheckQuarantinedEntry(
        lsn, CheckQuarantined(f"hot@{VERSION}", failed_lsn, None, error, 5_000)
    )


def over(source: ScriptedAuditSource, sink: MemorySink) -> Deliverer:
    return Deliverer(source, sink, MemoryReports(), WallClock())


def written(*entries: AuditEntry, first: int = 0) -> list[tuple[AuditPosition, AuditEntry]]:
    """Each entry in a write of its own, at offsets 100 apart from `first` on."""
    return [((first + 100 * n, 0), entry) for n, entry in enumerate(entries)]


def handed(*polls: list[tuple[AuditPosition, AuditEntry]]) -> list[AuditEntry]:
    """What a new `deliver` with an empty sink hands on over `polls`."""
    sink = MemorySink()
    deliverer = over(ScriptedAuditSource([*polls]), sink)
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
    deliverer = over(source, sink)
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
    deliverer = over(source, MemorySink())
    assert [deliverer.poll() for _ in range(3)] == [2, 0, 0]


def test_a_start_tells_what_the_audit_owes_whatever_the_sink_holds() -> None:
    # Five notifications: three are named by a `Delivered`, one is superseded by a closing.
    a, b, c = (transition(lsn, group=group) for lsn, group in ((1, A), (2, B), (3, A)))
    closed, closing = transition(4, check="mem"), removal(5, "mem")
    past = [delivered(6, 1, A), delivered(7, 3, A), delivered(8, 5, None, check="mem")]
    entries = written(a, b, c, closed, closing, *past)
    decided: list[AuditedNotification] = [a, b, c, closed, closing]
    held = [((100 * n, 0), told) for n, told in enumerate(decided)]
    other: AuditedNotification = removal(10**9)
    for lines in ([], held, [((10**9, 7), other)]):
        sink = MemorySink(lines)
        deliverer = over(ScriptedAuditSource([entries]), sink)
        assert deliverer.state is Deliverer.State.RESUMING
        assert [deliverer.poll(), deliverer.poll()] == [1, 0]
        assert sink.lines == [*lines, ((100, 0), b)]


def history(count: int) -> list[AuditEntry]:
    """`count` alerts, and the `Delivered`s that name them, a hundred each."""
    named = [NotificationName("hot", VERSION, NO_GROUP, lsn) for lsn in range(count)]
    entries: list[AuditEntry] = [transition(lsn) for lsn in range(count)]
    for n in range(0, count, 100):
        out = tuple(Delivery(name, Alert.State.FIRING, 5, ()) for name in named[n : n + 100])
        entries.append(DeliveredEntry(count + n, Delivered(out)))
    return entries


def test_a_long_history_that_was_delivered_is_not_told_again() -> None:
    last = transition(300_000)
    assert handed(written(*history(100_000), last)) == [last]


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
    fired, resolved = transition(1), transition(3, OK)
    assert handed(written(fired), written(delivered(2, 1), resolved, first=500)) == [
        fired,
        resolved,
    ]


def test_what_was_handed_on_is_not_handed_on_again_while_the_audit_owes_it() -> None:
    # An audit behind the log: no `Delivered` is in it yet.
    fired, resolved = transition(1), transition(2, OK)
    polls = [written(fired), [], written(unowed(2), resolved, first=500), [], []]
    assert handed(*polls) == [fired, resolved]


@pytest.mark.parametrize(
    ("contradicts", "why"),
    [(transition(4), "below LSN 5"), (transition(5), "already owed")],
    ids=["an older decision after a newer one", "a decision twice"],
)
def test_an_audit_whose_facts_contradict_each_other_is_damaged(
    contradicts: AuditEntry, why: str
) -> None:
    # `FollowedAudit` finds such an audit damaged by itself (tests/test_audit_contradicts.py).
    # Were one to come through, the audit is to be blamed for it and not the sink, and
    # nothing is told of an audit that can't be believed.
    source = ScriptedAuditSource([written(transition(5), contradicts, transition(6))])
    sink = MemorySink()
    deliverer = over(source, sink)
    with pytest.raises(AuditDamaged, match=why):
        deliverer.poll()
    assert sink.lines == []
    assert deliverer.state is Deliverer.State.FAILED


def steps_of(deliverer: Deliverer) -> int:
    """The jumps and branches the interpreter takes in one poll."""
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
        deliverer.poll()
    finally:
        monitoring.free_tool_id(tool)
    return count


def _after(handed_on: int) -> Deliverer:
    """One about to hand on a new alert, after `handed_on` of which the audit shows no
    `Delivered`."""
    old = written(*(transition(lsn) for lsn in range(handed_on)))
    source = ScriptedAuditSource([old])
    deliverer = over(source, MemorySink())
    turns = [deliverer.poll() for _ in range(handed_on // 100 + 2)]
    assert turns[-1] == 0
    source.polls.append(written(transition(handed_on), first=10**9))
    return deliverer


def _before(backlog: int) -> Deliverer:
    """One with a first portion of `backlog` acknowledged, about to hand on the next."""
    source = ScriptedAuditSource([written(*(transition(lsn) for lsn in range(backlog)))])
    deliverer = over(source, MemorySink())
    assert deliverer.poll() == 100
    return deliverer


@pytest.mark.parametrize("make", [_after, _before], ids=["handed on", "still to hand on"])
def test_a_poll_costs_what_it_hands_on_and_not_what_there_is(
    make: Callable[[int], Deliverer],
) -> None:
    # A poll that went over all there is, or was, would do so five times a second.
    few = steps_of(make(200))
    assert few > 0
    assert steps_of(make(4_000)) <= 1.5 * few


def test_a_start_costs_as_much_as_the_audit_is_long() -> None:
    def steps(count: int) -> int:
        return steps_of(over(ScriptedAuditSource([written(*history(count))]), MemorySink()))

    assert steps(20_000) <= 11 * steps(2_000)


# --- fail-stop ------------------------------------------------------------------------------


def test_entries_before_damage_are_notified_then_damage_is_raised() -> None:
    fired, removed = transition(10), removal(11, "gone")
    source = ScriptedAuditSource([[((101, 0), fired), ((150, 0), removed)]], problem_after=1)
    sink = MemorySink()
    deliverer = over(source, sink)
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
    deliverer = over(source, sink)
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
    deliverer = over(source, sink)
    with pytest.raises(OSError, match="Input/output error") as raised:
        deliverer.poll()
    assert raised.value.errno == errno.EIO
    assert deliverer.state is Deliverer.State.FAILED
    assert (source.polled, sink.lines) == (1, [])
    with pytest.raises(IllegalTransition):
        deliverer.poll()
    assert (deliverer.state, source.polled, sink.lines) == (Deliverer.State.FAILED, 1, [])
