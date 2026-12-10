import logging

import pytest

from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain import Delivered, SampleAppended
from gregoreo.domain.checks import AlertTransition, CheckState, ThresholdCheck
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.medium import MemoryMedium

OK, FIRING = CheckState.OK, CheckState.FIRING
CPU = {"__name__": "cpu"}
POISON = 666.0


class BuggyCheck(ThresholdCheck):
    """A check with a bug: it crashes on one particular value."""

    def __init__(self) -> None:
        super().__init__("buggy", CPU, threshold=0.9)
        self.seen = 0

    def apply(self, entry) -> None:
        self.seen += 1
        super().apply(entry)

    def evaluate(self, current, sample):
        if sample.value == POISON:
            raise ZeroDivisionError("bug in buggy")
        return super().evaluate(current, sample)


class BuggyProjection:
    def apply(self, entry) -> None:
        if isinstance(entry.event, SampleAppended) and entry.event.sample.value == POISON:
            raise KeyError("bug in a plain projection")


class RecordingNotifier:
    def __init__(self) -> None:
        self.sent: list[AlertTransition] = []

    def notify(self, transition: AlertTransition) -> tuple[()]:
        self.sent.append(transition)
        return ()


@pytest.fixture
def path(tmp_path):
    return tmp_path / "wal.bin"


def write(store) -> int:
    store.append(CPU, timestamp=1, value=0.5)
    poisoned = store.append(CPU, timestamp=2, value=POISON)
    store.append(CPU, timestamp=3, value=0.1)
    return poisoned


def test_failing_check_is_quarantined_and_the_others_keep_working(path, caplog):
    buggy, healthy = BuggyCheck(), ThresholdCheck("cpu_high", CPU, threshold=0.9)
    notifier = RecordingNotifier()
    with open_store(path, projections=[buggy, healthy], notifier=notifier) as store:
        with caplog.at_level(logging.ERROR):
            poisoned = write(store)  # append() never raises

        [q] = store.quarantined
        assert (q.projection, q.lsn, type(q.error)) == (buggy, poisoned, ZeroDivisionError)
        assert "quarantined" in caplog.text

    assert [(t.check, t.to_state) for t in notifier.sent] == [
        ("cpu_high", FIRING),
        ("cpu_high", OK),
    ]


def test_quarantined_check_receives_no_further_events(path):
    buggy = BuggyCheck()
    with open_store(path, projections=[buggy]) as store:
        write(store)
        seen = buggy.seen
        store.append(CPU, timestamp=4, value=1.0)
    assert buggy.seen == seen


def test_restart_quarantines_at_the_same_lsn_and_the_store_starts(path):
    healthy = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    with open_store(path, projections=[BuggyCheck(), healthy]) as store:
        poisoned = write(store)

    rebuilt = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    with open_store(path, projections=[BuggyCheck(), rebuilt]) as store:
        assert [(q.projection.name, q.lsn) for q in store.quarantined] == [("buggy", poisoned)]
        assert rebuilt.states() == healthy.states()
        store.append(CPU, timestamp=4, value=1.0)  # and it keeps working


def test_plain_projection_is_quarantined_too(path):
    with open_store(path, projections=[BuggyProjection()]) as store:
        poisoned = write(store)
        assert [(type(q.error), q.lsn) for q in store.quarantined] == [(KeyError, poisoned)]


def test_check_failing_during_warm_up_is_quarantined(path):
    with open_store(path) as store:
        poisoned = write(store)
        buggy = BuggyCheck()
        store.subscribe(buggy)
        assert [(q.projection, q.lsn) for q in store.quarantined] == [(buggy, poisoned)]
        seen = buggy.seen
        store.append(CPU, timestamp=4, value=1.0)
        assert buggy.seen == seen


def test_decisions_made_before_the_failure_are_still_owed_after_restart(path):
    class Down:
        def notify(self, transition: AlertTransition) -> tuple[()]:
            raise RuntimeError("notifier is down")

    with open_store(path, projections=[BuggyCheck()], notifier=Down()) as store:
        fired = store.append(CPU, timestamp=1, value=1.0)  # OK -> FIRING, not delivered
        poisoned = store.append(CPU, timestamp=2, value=POISON)  # buggy is quarantined
        assert [t.lsn for t in store.pending] == [fired]

    notifier = RecordingNotifier()
    with open_store(path, projections=[BuggyCheck()], notifier=notifier) as store:
        assert [q.lsn for q in store.quarantined] == [poisoned]
    # The decision at `fired` was made from a healthy state: it is still owed.
    assert [(t.check, t.lsn) for t in notifier.sent] == [("buggy", fired)]


def _memory_store(projections, notifier=None) -> TimeSeriesStore:
    return TimeSeriesStore(WalEventLog(MemoryMedium().open("log")), projections, notifier)


def test_a_projection_failing_on_a_delivery_round_is_quarantined():
    class FailsOnDelivered:
        def apply(self, entry) -> None:
            if isinstance(entry.event, Delivered):
                raise RuntimeError("bug on Delivered")

    buggy = FailsOnDelivered()
    store = _memory_store(
        [buggy, ThresholdCheck("cpu_high", CPU, threshold=0.9)], RecordingNotifier()
    )
    store.append(CPU, timestamp=1, value=1.0)  # fires, is delivered: a Delivered record
    [q] = store.quarantined
    assert (q.projection, type(q.error)) == (buggy, RuntimeError)
    store.append(CPU, timestamp=2, value=0.1)  # and the store goes on


def test_a_quarantined_check_whose_drain_fails_too_is_logged_and_dropped(caplog):
    class BrokenThrough(BuggyCheck):
        """Once its apply has failed, its drain fails too."""

        broken = False

        def evaluate(self, current, sample):
            self.broken = sample.value == POISON
            return super().evaluate(current, sample)

        def drain(self):
            if self.broken:
                raise RuntimeError("drain broken as well")
            return super().drain()

    healthy = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    notifier = RecordingNotifier()
    store = _memory_store([BrokenThrough(), healthy], notifier)
    with caplog.at_level(logging.ERROR):
        write(store)
    assert "could not drain quarantined check buggy" in caplog.text
    assert [t.check for t in notifier.sent] == ["cpu_high", "cpu_high"]
