import logging

import pytest

from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    ErrorValue,
    Labels,
    QuarantineCause,
    SampleAppended,
    SeriesDefined,
)
from gregoreo.domain.checks import AlertTransition, CheckRemoved, CheckState, ThresholdCheck
from gregoreo.domain.problems import Problem
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.medium import MemoryMedium
from tests.faults import for_each_failure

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
        assert (q.projection, q.lsn, q.error) == (
            buggy,
            poisoned,
            ErrorValue("ZeroDivisionError", "bug in buggy"),
        )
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
        assert [(q.error.type, q.lsn) for q in store.quarantined] == [("KeyError", poisoned)]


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


def _memory_store(projections, notifier=None, medium=None, clock=lambda: 1_234) -> TimeSeriesStore:
    medium = MemoryMedium() if medium is None else medium
    return TimeSeriesStore(WalEventLog(medium.open("log")), projections, notifier, clock)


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
    assert (q.projection, q.error.type) == (buggy, "RuntimeError")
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


# --- problems as facts (docs/superpowers/specs/2026-12-11-problems-as-facts-design.md) ---


def _events(medium: MemoryMedium) -> list:
    """Every event the log holds, as a restart would read it."""
    log = WalEventLog(medium.crash().open("log"))
    try:
        return [r for r in log.recover()[1]]
    finally:
        log.close()


def _facts(medium: MemoryMedium) -> list:
    return [r for r in _events(medium) if isinstance(r.event, CheckQuarantined)]


def test_a_raising_check_writes_one_fact_with_its_cause():
    medium, buggy = MemoryMedium(), BuggyCheck()
    store = _memory_store([buggy, ThresholdCheck("cpu_high", CPU, threshold=0.9)], medium=medium)
    poisoned = write(store)
    store.append(CPU, timestamp=4, value=POISON)  # the check is out: no second fact
    [fact] = _facts(medium)
    assert fact.event == CheckQuarantined(
        buggy.identity,
        poisoned,
        QuarantineCause(Labels.of(CPU), 2, POISON, poisoned),
        ErrorValue("ZeroDivisionError", "bug in buggy"),
        1_234,
    )
    # Right after the failing record: the rest of its batch has none to follow.
    assert fact.lsn > poisoned
    assert [p.kind for p in store.problems()] == ["check_quarantined"]
    [problem] = store.problems()
    assert (problem.id, problem.subject) == (fact.lsn, buggy.identity)


def test_a_check_raising_on_no_sample_has_no_cause():
    class FailsOnDefinitions(BuggyCheck):
        def apply(self, entry) -> None:
            if isinstance(entry.event, SeriesDefined):
                raise LookupError("bug on a definition")
            super().apply(entry)

    medium, buggy = MemoryMedium(), FailsOnDefinitions()
    store = _memory_store([buggy], medium=medium)
    store.append(CPU, timestamp=1, value=0.5)
    events = _events(medium)
    [defined] = [r.lsn for r in events if isinstance(r.event, SeriesDefined)]
    [fact] = [r for r in events if isinstance(r.event, CheckQuarantined)]
    assert (fact.event.failed_lsn, fact.event.cause) == (defined, None)
    assert fact.event.error == ErrorValue("LookupError", "bug on a definition")


def test_a_check_raising_in_warm_up_gets_a_fact():
    medium = MemoryMedium()
    store = _memory_store([], medium=medium)
    poisoned = write(store)
    buggy = BuggyCheck()
    store.subscribe(buggy)
    [fact] = _facts(medium)
    assert fact.event == CheckQuarantined(
        buggy.identity,
        poisoned,
        QuarantineCause(Labels.of(CPU), 2, POISON, poisoned),
        ErrorValue("ZeroDivisionError", "bug in buggy"),
        1_234,
    )
    assert [p.subject for p in store.problems()] == [buggy.identity]


def test_a_warm_up_without_a_failure_writes_nothing():
    medium = MemoryMedium()
    store = _memory_store([], medium=medium)
    sample = store.append(CPU, timestamp=1, value=0.5)
    store.subscribe(BuggyCheck())
    assert store.problems() == ()
    assert _events(medium)[-1].lsn == sample  # nothing after the sample


def test_a_plain_projection_gets_no_fact():
    # No identity: no problem it could be named by, none that could close.
    medium = MemoryMedium()
    store = _memory_store([BuggyProjection()], medium=medium)
    write(store)
    late = BuggyProjection()
    store.subscribe(late)  # warm-up quarantines it too
    assert len(store.quarantined) == 2
    assert _facts(medium) == []
    assert store.problems() == ()


def test_replay_appends_no_fact():
    # The replay loop never appends (the explicit mode): a restart that hits
    # the same bug quarantines again, and the log stays as it was.
    medium = MemoryMedium()
    write(_memory_store([BuggyCheck()], medium=medium))
    before = _events(medium)
    medium = medium.crash()
    store = _memory_store([BuggyCheck()], medium=medium)
    assert len(store.quarantined) == 1
    assert _events(medium) == before


def test_the_frozen_alerts_of_a_quarantined_check_stay_open():
    # No false resolve: the check is blind, not healthy.
    notifier, buggy = RecordingNotifier(), BuggyCheck()
    store = _memory_store([buggy], notifier)
    store.append(CPU, timestamp=1, value=1.0)  # FIRING, delivered
    store.append(CPU, timestamp=2, value=POISON)  # quarantined
    store.append(CPU, timestamp=3, value=0.1)  # would resolve it
    assert [(t.check, t.to_state) for t in notifier.sent] == [("buggy", FIRING)]
    assert store.pending == ()


def test_a_config_without_the_identity_closes_the_quarantine_problem():
    medium, notifier = MemoryMedium(), RecordingNotifier()
    store = _memory_store([BuggyCheck()], notifier, medium)
    store.append(CPU, timestamp=1, value=1.0)  # FIRING, delivered
    store.append(CPU, timestamp=2, value=POISON)
    [problem] = store.problems()
    assert problem.kind == "check_quarantined"

    # The check is fixed, so it has a new identity; the old one goes.
    medium = medium.crash()
    healthy = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    store = _memory_store([healthy], notifier, medium)
    assert store.problems() == ()
    # Its frozen alert is closed by the same config, honestly now: the check is gone.
    [config] = [r for r in _events(medium) if isinstance(r.event, ConfigApplied)][-1:]
    assert CheckRemoved("buggy", BuggyCheck().version, config.lsn) in notifier.sent


def test_a_config_keeping_the_identity_keeps_the_problem():
    medium = MemoryMedium()
    store = _memory_store([BuggyCheck()], medium=medium)
    write(store)
    medium = medium.crash()
    store = _memory_store([BuggyCheck(), ThresholdCheck("cpu_high", CPU, 0.9)], medium=medium)
    assert [p.kind for p in store.problems()] == ["check_quarantined"]


def test_problems_are_read_only():
    store = _memory_store([BuggyCheck()])
    write(store)
    problems = store.problems()
    assert isinstance(problems, tuple) and isinstance(problems[0], Problem)


def _quarantine_scenario(medium: MemoryMedium) -> None:
    store = _memory_store([BuggyCheck(), ThresholdCheck("cpu_high", CPU, 0.9)], medium=medium)
    write(store)
    store.append(CPU, timestamp=4, value=1.0)


def test_a_crash_appending_the_quarantine_fact_stops_the_store():
    # ADR 0024's sweep over every write, the fact's included: a failed append
    # raises (for_each_failure refuses a scenario that swallows it), and the
    # log holds a prefix of the uncrashed run, the fact once or not at all.
    # What a restart then makes of it is Task 4's (the pre-pass, the missing fact).
    whole = MemoryMedium()
    _quarantine_scenario(whole)
    every = _events(whole)
    assert any(isinstance(r.event, CheckQuarantined) for r in every)

    def check(medium: MemoryMedium) -> None:
        kept = _events(medium)
        assert kept == every[: len(kept)]
        assert len([r for r in kept if isinstance(r.event, CheckQuarantined)]) <= 1

    assert for_each_failure(_quarantine_scenario, check) > 5
