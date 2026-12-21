"""`Deliverer`, `deliver`'s use case, over the in-memory fakes of its ports.

One `poll` reads the audit once (`AuditSource.poll`) and hands each owed
notification to the sink, in order, resuming after the sink's last
position. Damage the source believes is raised after what came before it
was notified; a sink that fails, or a source whose poll raises, stops the
poll at once (fail-stop).
"""

import errno

import pytest

from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain.checks.base import Alert
from tests.deliver_fakes import MemorySink, ScriptedAuditSource, removal, transition, unowed


def test_the_owed_notifications_reach_the_sink_in_order() -> None:
    fired, removed, resolved = transition(10), removal(20), transition(30, Alert.State.OK)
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
            [((34, 0), unowed(5)), ((101, 0), transition(10)), ((101, 1), removal(11))],
            [((200, 0), unowed(20))],
        ]
    )
    deliverer = Deliverer(source, MemorySink())
    assert [deliverer.poll() for _ in range(3)] == [2, 0, 0]


def test_a_deliverer_starts_after_the_sink_s_last_position() -> None:
    held = transition(1)
    sink = MemorySink([((100, 1), held)])
    a, b, c = removal(2), transition(3, Alert.State.OK), removal(4)
    source = ScriptedAuditSource([[((100, 0), a), ((100, 1), held), ((100, 2), b), ((250, 0), c)]])
    deliverer = Deliverer(source, sink)
    assert deliverer.state is Deliverer.State.RESUMING
    assert deliverer.poll() == 2
    assert sink.lines == [((100, 1), held), ((100, 2), b), ((250, 0), c)]


def test_entries_before_damage_are_notified_then_damage_is_raised() -> None:
    fired, removed = transition(10), removal(11)
    source = ScriptedAuditSource([[((101, 0), fired), ((150, 0), removed)]], problem_after=1)
    sink = MemorySink()
    deliverer = Deliverer(source, sink)
    with pytest.raises(AuditDamaged) as raised:
        deliverer.poll()
    assert str(raised.value) == source.problem
    assert sink.lines == [((101, 0), fired), ((150, 0), removed)]
    assert deliverer.state is Deliverer.State.FAILED


def test_a_failing_sink_stops_the_poll_at_that_entry() -> None:
    a, b, c = transition(1), removal(2), transition(3, Alert.State.OK)
    source = ScriptedAuditSource(
        [[((10, 0), a), ((20, 0), b), ((30, 0), c)], [((40, 0), removal(4))]]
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
