import contextlib
import dataclasses
import itertools
import logging
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any, override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.control import currently_in_test_context
from hypothesis.stateful import RuleBasedStateMachine, invariant

from bench.memlog import MemoryEventLog
from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    ErrorValue,
    Labels,
    Projection,
    QuarantineCause,
    Recorded,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.audit import CheckQuarantinedEntry
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Check,
    CheckClosing,
    Notification,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.definition import canonical
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.open_alerts import OpenAlerts
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.event_log import Encoded, RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import restart_tools
from tests.delivering import Receiver, delivering
from tests.drawn_types import rule
from tests.faults import for_each_failure
from tests.stores import (
    append_reported,
    events_from,
    forge_snapshots,
    locked_reader,
    log_of,
    memory_events,
    open_disk_store,
    open_test_store,
    quarantined_check,
    whole_records,
    with_log,
    writer_of,
    written,
)
from tests.test_broad_handlers import Dies

OK, FIRING = Alert.State.OK, Alert.State.FIRING
CPU = {"__name__": "cpu"}
POISON = 666.0


class BuggyCheck(Check):
    """A check with a bug: it crashes on one particular value."""

    def __init__(self) -> None:
        super().__init__("buggy", CPU, threshold=0.9)
        self.seen = 0

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        self.seen += 1
        super().apply(entry)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("bug in buggy")
        return super().evaluate(current, sample)


class BuggyProjection:
    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, SampleAppended) and entry.event.sample.value == POISON:
            raise KeyError("bug in a plain projection")


class RecordingReceiver:
    def __init__(self) -> None:
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> tuple[()]:
        self.sent.append(notification)
        return ()


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "data"


def write(store: TimeSeriesStore) -> int:
    store.append(CPU, timestamp=1, value=0.5)
    poisoned = written(store, CPU, timestamp=2, value=POISON)
    store.append(CPU, timestamp=3, value=0.1)
    assert poisoned is not None
    return poisoned


def test_failing_check_is_quarantined_and_the_others_keep_working(
    path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    buggy, healthy = BuggyCheck(), Check("cpu_high", CPU, threshold=0.9)
    receiver = RecordingReceiver()
    with open_disk_store(path, projections=[buggy, healthy], receiver=receiver) as store:
        with caplog.at_level(logging.ERROR):
            poisoned = write(store)  # append() never raises

        [q] = store.quarantined
        assert (q.projection, q.lsn, q.error) == (
            buggy,
            poisoned,
            ErrorValue("ZeroDivisionError", "bug in buggy"),
        )
        assert "quarantined" in caplog.text

    assert [
        (t.check, t.to_state if isinstance(t, AlertTransition) else t) for t in receiver.sent
    ] == [
        ("cpu_high", FIRING),
        ("cpu_high", OK),
    ]


def test_quarantined_check_receives_no_further_events(path: Path) -> None:
    buggy = BuggyCheck()
    with open_disk_store(path, projections=[buggy]) as store:
        write(store)
        seen = buggy.seen
        store.append(CPU, timestamp=4, value=1.0)
    assert buggy.seen == seen


def test_restart_quarantines_at_the_same_lsn_and_the_store_starts(path: Path) -> None:
    healthy = Check("cpu_high", CPU, threshold=0.9)
    with open_disk_store(path, projections=[BuggyCheck(), healthy]) as store:
        poisoned = write(store)

    rebuilt = Check("cpu_high", CPU, threshold=0.9)
    with open_disk_store(path, projections=[BuggyCheck(), rebuilt]) as store:
        assert [(quarantined_check(q).name, q.lsn) for q in store.quarantined] == [
            ("buggy", poisoned)
        ]
        assert rebuilt.states() == healthy.states()
        store.append(CPU, timestamp=4, value=1.0)  # and it keeps working


def test_plain_projection_is_quarantined_too(path: Path) -> None:
    with open_disk_store(path, projections=[BuggyProjection()]) as store:
        poisoned = write(store)
        assert [(q.error.type, q.lsn) for q in store.quarantined] == [("KeyError", poisoned)]


def test_check_failing_during_warm_up_is_quarantined(path: Path) -> None:
    with open_disk_store(path) as store:
        poisoned = write(store)
        buggy = BuggyCheck()
        store.subscribe(buggy)
        assert [(q.projection, q.lsn) for q in store.quarantined] == [(buggy, poisoned)]
        seen = buggy.seen
        store.append(CPU, timestamp=4, value=1.0)
        assert buggy.seen == seen


def test_decisions_made_before_the_failure_are_still_owed_after_restart(path: Path) -> None:
    class Down(Receiver):
        @override
        def notify(self, notification: Notification) -> tuple[()]:
            raise RuntimeError("receiver is down")

    with open_disk_store(path, projections=[BuggyCheck()], receiver=Down()) as store:
        fired = written(store, CPU, timestamp=1, value=1.0)  # OK -> FIRING, not delivered
        poisoned = written(store, CPU, timestamp=2, value=POISON)  # buggy is quarantined
        assert [t.lsn for t in store.owed] == [fired]

    receiver = RecordingReceiver()
    with open_disk_store(path, projections=[BuggyCheck()], receiver=receiver) as store:
        assert [q.lsn for q in store.quarantined] == [poisoned]
    # The decision at `fired` was made from a healthy state: it is still owed.
    assert [(t.check, t.lsn) for t in receiver.sent] == [("buggy", fired)]


def _memory_store(
    projections: Iterable[Projection],
    receiver: Receiver | None = None,
    medium: MemoryMedium | None = None,
    clock: Callable[[], int] = lambda: 1_234,
) -> TimeSeriesStore:
    medium = MemoryMedium() if medium is None else medium
    return open_test_store(medium, projections, receiver, clock)


def test_a_projection_failing_on_a_delivered_is_quarantined() -> None:
    class FailsOnDelivered:
        def apply(self, entry: Recorded) -> None:
            if isinstance(entry.event, Delivered):
                raise RuntimeError("bug on Delivered")

    buggy = FailsOnDelivered()
    store = _memory_store([buggy, Check("cpu_high", CPU, threshold=0.9)], RecordingReceiver())
    store.append(CPU, timestamp=1, value=1.0)  # fires, is delivered: a Delivered record
    [q] = store.quarantined
    assert (q.projection, q.error.type) == (buggy, "RuntimeError")
    store.append(CPU, timestamp=2, value=0.1)  # and the store goes on


# What is not an error of a part's own (`Dies`, as SystemExit and
# KeyboardInterrupt) passes every quarantine: the
# store's caller hears it, and nothing is quarantined for it.


def test_a_check_that_ends_the_process_is_not_quarantined() -> None:
    class Ending(Check):
        @override
        def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            if sample.value == POISON:
                raise Dies("a check that ends the process")
            return super().evaluate(current, sample)

    store = _memory_store([Ending("ending", CPU, threshold=0.9)])
    store.append(CPU, timestamp=1, value=0.5)
    with pytest.raises(Dies):
        store.append(CPU, timestamp=2, value=POISON)
    assert store.quarantined == ()


def test_a_projection_that_ends_the_process_in_warm_up_is_not_quarantined() -> None:
    store = _memory_store([])
    store.append(CPU, timestamp=1, value=POISON)
    with pytest.raises(Dies):
        store.subscribe(_EndsOn(SampleAppended))
    assert store.quarantined == ()


class _EndsOn:
    """A plain projection that ends the process at the first fact of a kind."""

    def __init__(self, kind: type) -> None:
        self.kind = kind

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, self.kind):
            raise Dies(f"a projection that ends the process on {self.kind.__name__}")


@pytest.mark.parametrize("kind", [SeriesDefined, SampleAppended, Delivered])
def test_a_projection_that_ends_the_process_is_not_quarantined(kind: type) -> None:
    store = _memory_store([_EndsOn(kind), Check("cpu_high", CPU, 0.9)], RecordingReceiver())
    with pytest.raises(Dies):
        store.append(CPU, timestamp=1, value=1.0)  # defined, appended, fired and delivered
    assert store.quarantined == ()


def test_a_quarantined_check_whose_drain_fails_too_is_logged_and_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class BrokenThrough(BuggyCheck):
        """Once its apply has failed, its drain fails too."""

        broken = False

        @override
        def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            self.broken = sample.value == POISON
            return super().evaluate(current, sample)

        @override
        def drain(self) -> list[AlertTransition]:
            if self.broken:
                raise RuntimeError("drain broken as well")
            return super().drain()

    healthy = Check("cpu_high", CPU, threshold=0.9)
    receiver = RecordingReceiver()
    store = _memory_store([BrokenThrough(), healthy], receiver)
    with caplog.at_level(logging.ERROR):
        write(store)
    assert "could not drain quarantined check buggy" in caplog.text
    assert [t.check for t in receiver.sent] == ["cpu_high", "cpu_high"]


def test_a_check_touched_before_it_raised_is_not_drained_with_the_others() -> None:
    """Its series' definition reached it, so the batch has it among those to drain; then it
    raised on the sample. Drained once more, it would raise out of the append."""

    class BrokenThrough(Check):
        broken = False

        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            if isinstance(entry.event, SampleAppended):
                self.broken = True
                raise ZeroDivisionError("apply broken")
            super().apply(entry)

        @override
        def drain(self) -> list[AlertTransition]:
            if self.broken:
                raise RuntimeError("drain broken as well")
            return super().drain()

    broken, receiver = BrokenThrough("broken", CPU, threshold=0.9), RecordingReceiver()
    store = _memory_store([broken, Check("cpu_high", CPU, threshold=0.9)], receiver)
    fired = written(store, CPU, timestamp=1, value=1.0)
    assert [(q.projection, q.lsn) for q in store.quarantined] == [(broken, fired)]
    assert [(t.check, t.lsn) for t in receiver.sent] == [("cpu_high", fired)]


# --- problems as facts (docs/adr/0038) ---


def _events(medium: MemoryMedium) -> list[Any]:
    """Every event the log holds, as a restart would read it."""
    return memory_events(medium)


def _facts(medium: MemoryMedium) -> list[Any]:
    return [r for r in _events(medium) if isinstance(r.event, CheckQuarantined)]


def test_a_raising_check_writes_one_fact_with_its_cause() -> None:
    medium, buggy = MemoryMedium(), BuggyCheck()
    store = _memory_store([buggy, Check("cpu_high", CPU, threshold=0.9)], medium=medium)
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


def test_a_check_raising_on_no_sample_has_no_cause() -> None:
    class FailsOnDefinitions(BuggyCheck):
        @override
        def apply(self, entry: Recorded) -> None:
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


def test_a_check_raising_in_warm_up_gets_a_fact() -> None:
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


def test_a_warm_up_without_a_failure_writes_nothing() -> None:
    medium = MemoryMedium()
    store = _memory_store([], medium=medium)
    sample = written(store, CPU, timestamp=1, value=0.5)
    store.subscribe(BuggyCheck())
    assert store.problems() == ()
    assert _events(medium)[-1].lsn == sample  # nothing after the sample


def test_a_plain_projection_gets_no_fact() -> None:
    # No identity: no problem it could be named by, none that could close.
    medium = MemoryMedium()
    store = _memory_store([BuggyProjection()], medium=medium)
    write(store)
    late = BuggyProjection()
    store.subscribe(late)  # warm-up quarantines it too
    assert len(store.quarantined) == 2
    assert _facts(medium) == []
    assert store.problems() == ()


def test_replay_appends_no_fact() -> None:
    # The replay loop never appends (the explicit mode): a restart that hits
    # the same bug quarantines again, and the log stays as it was.
    medium = MemoryMedium()
    write(_memory_store([BuggyCheck()], medium=medium))
    before = _events(medium)
    medium = medium.crash()
    store = _memory_store([BuggyCheck()], medium=medium)
    assert len(store.quarantined) == 1
    assert _events(medium) == before


def test_the_frozen_alerts_of_a_quarantined_check_stay_open() -> None:
    # No false resolve: the check is blind, not healthy.
    receiver, buggy = RecordingReceiver(), BuggyCheck()
    store = _memory_store([buggy], receiver)
    store.append(CPU, timestamp=1, value=1.0)  # FIRING, delivered
    store.append(CPU, timestamp=2, value=POISON)  # quarantined
    store.append(CPU, timestamp=3, value=0.1)  # would resolve it
    assert [
        (t.check, t.to_state if isinstance(t, AlertTransition) else t) for t in receiver.sent
    ] == [("buggy", FIRING)]
    assert store.owed == ()


def test_a_config_without_the_identity_closes_the_quarantine_problem() -> None:
    medium, receiver = MemoryMedium(), RecordingReceiver()
    store = _memory_store([BuggyCheck()], receiver, medium)
    store.append(CPU, timestamp=1, value=1.0)  # FIRING, delivered
    store.append(CPU, timestamp=2, value=POISON)
    [problem] = store.problems()
    assert problem.kind == "check_quarantined"

    # The check is fixed, so it has a new identity; the old one goes.
    medium = medium.crash()
    healthy = Check("cpu_high", CPU, threshold=0.9)
    store = _memory_store([healthy], receiver, medium)
    assert store.problems() == ()
    # Its frozen alert is closed by the same removal, honestly now: the check is gone.
    [removal] = [r for r in _events(medium) if isinstance(r.event, CheckRemoved)]
    assert CheckClosing("buggy", BuggyCheck().version, removal.lsn) in receiver.sent


def test_the_problem_goes_when_the_check_gets_another_definition() -> None:
    # The fix of a rule: the same name, another version. No removal says it.
    medium, receiver = MemoryMedium(), RecordingReceiver()
    write(_memory_store([BuggyCheck()], receiver, medium))
    medium = medium.crash()
    fixed = Check("buggy", CPU, threshold=0.7)
    store = _memory_store([fixed], receiver, medium)
    assert (store.quarantined, store.problems()) == ((), ())
    assert not _of(medium, CheckRemoved)
    [_, redefined] = _of(medium, CheckDefined)
    assert redefined.event.identity == fixed.identity
    assert CheckClosing("buggy", BuggyCheck().version, redefined.lsn) in receiver.sent


def test_a_config_keeping_the_identity_keeps_the_problem() -> None:
    medium = MemoryMedium()
    store = _memory_store([BuggyCheck()], medium=medium)
    write(store)
    medium = medium.crash()
    store = _memory_store([BuggyCheck(), Check("cpu_high", CPU, 0.9)], medium=medium)
    assert [p.kind for p in store.problems()] == ["check_quarantined"]


def test_problems_are_read_only() -> None:
    store = _memory_store([BuggyCheck()])
    write(store)
    problems = store.problems()
    assert isinstance(problems[0], Problem)


# --- plain projections see a fact in LSN order, live as on replay -----------------


class Seen:
    """A plain projection that keeps the LSN of every entry it is given."""

    def __init__(self) -> None:
        self.lsns: list[int] = []

    def apply(self, entry: Recorded) -> None:
        self.lsns.append(entry.lsn)


def _increasing(lsns: list[int]) -> bool:
    return all(a < b for a, b in itertools.pairwise(lsns))


def test_a_plain_projection_sees_a_quarantine_fact_after_the_rest_of_its_record() -> None:
    # The failing sample is not its record's last, and projections after the
    # check in its route have yet to see it when the check raises: the fact
    # (written then, with an LSN past the whole record) must still reach
    # them after the record, as replay hands it to them.
    medium, live, after = MemoryMedium(), Seen(), Seen()
    store = _memory_store([BuggyCheck(), live, after], medium=medium)
    store.append_batch(
        [(CPU, 1, 0.5), (CPU, 2, POISON), (CPU, 3, 0.1), ({"__name__": "mem"}, 3, 1.0)]
    )
    [fact] = _facts(medium)
    assert _increasing(live.lsns), live.lsns
    assert live.lsns[-1] == fact.lsn
    assert after.lsns == live.lsns
    medium = medium.crash()
    replayed = Seen()
    _memory_store([BuggyCheck(), replayed], medium=medium)
    assert replayed.lsns[: len(live.lsns)] == live.lsns


def test_a_fact_written_between_two_records_of_a_batch_is_seen_between_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A batch too big for one record is written record by record, and the
    # fact goes into the log as soon as the check raises: before the
    # batch's next record. Projections see it there, before that record.
    # As a batch past MAX_PAYLOAD_SIZE is cut, only sooner.
    def one_per_record(batch: Sequence[Encoded]) -> Iterator[tuple[range, bytes]]:
        for index, encoded in enumerate(batch):
            yield range(index, index + 1), encoded.data

    monkeypatch.setattr("gregoreo.ingest.infrastructure.log_writer.pack_events", one_per_record)
    medium, seen = MemoryMedium(), Seen()
    store = _memory_store([BuggyCheck(), seen], medium=medium)
    store.append_batch([(CPU, 1, 0.5), (CPU, 2, POISON), *((CPU, t, 0.1) for t in range(3, 9))])
    events = _events(medium)
    [fact] = [r.lsn for r in events if isinstance(r.event, CheckQuarantined)]
    assert fact < events[-1].lsn  # the batch went on after it
    assert seen.lsns == [r.lsn for r in events]


def test_a_check_raising_in_the_warm_up_of_a_start_has_its_fact_seen_in_order() -> None:
    # The start writes a removal for the check that goes, the definition of the one that
    # raised, and only then its quarantine: no fact speaks of a check that is not defined. A
    # plain projection, listed after the check that raised, sees each once, in the order of
    # the log, live and at the next start's replay.
    medium, seen = MemoryMedium(), Seen()
    gone = Check("gone", CPU, 0.9)
    write(_memory_store([gone], medium=medium))
    medium = medium.crash()
    _memory_store([BuggyCheck(), seen], medium=medium)
    [fact], [_, defined], [removed] = (
        _of(medium, kind) for kind in (CheckQuarantined, CheckDefined, CheckRemoved)
    )
    assert seen.lsns == [r.lsn for r in _events(medium)]
    assert seen.lsns[-3:] == [removed.lsn, defined.lsn, fact.lsn]
    medium = medium.crash()
    replayed = Seen()
    store = _memory_store([BuggyCheck(), replayed], medium=medium)
    assert replayed.lsns == seen.lsns
    assert [p.id for p in store.problems()] == [fact.lsn]  # applied once, as replay does


class FailsOnFacts:
    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, CheckQuarantined):
            raise RuntimeError("bug on a fact")


def test_a_plain_projection_raising_on_a_fact_is_quarantined_without_one() -> None:
    # A fact goes to plain projections only, so one raising on it writes no
    # second fact: the queue of facts to hand out never grows while it empties.
    medium, buggy, fails = MemoryMedium(), BuggyCheck(), FailsOnFacts()
    store = _memory_store([buggy, fails, Seen()], medium=medium)
    write(store)
    [fact] = _facts(medium)
    assert [(q.projection, q.lsn) for q in store.quarantined] == [
        (buggy, fact.event.failed_lsn),
        (fails, fact.lsn),
    ]
    assert [p.subject for p in store.problems()] == [buggy.identity]


def _quarantine_scenario(medium: MemoryMedium) -> None:
    store = _memory_store([BuggyCheck(), Check("cpu_high", CPU, 0.9)], medium=medium)
    write(store)
    store.append(CPU, timestamp=4, value=1.0)


def test_a_crash_appending_the_quarantine_fact_stops_the_store() -> None:
    # ADR 0024's sweep over every write, the fact's included: a failed append
    # raises (for_each_failure refuses a scenario that swallows it), and the
    # log holds a prefix of the uncrashed run, the fact once or not at all.
    # What a restart then makes of it: the sweep below
    # (test_a_crash_around_a_quarantine_fact_recovers_to_one_fact_audited_once).
    whole = MemoryMedium()
    _quarantine_scenario(whole)
    every = _events(whole)
    assert any(isinstance(r.event, CheckQuarantined) for r in every)

    def check(medium: MemoryMedium) -> None:
        kept = _events(medium)
        assert kept == every[: len(kept)]
        assert len([r for r in kept if isinstance(r.event, CheckQuarantined)]) <= 1

    assert for_each_failure(_quarantine_scenario, check) > 5


# --- recovery obeys the facts (problems as facts, "Recovery") ----------------------


class Flaky(Check):
    """A check that raises while its environment is bad (`Flaky.bad`), as an out
    of memory would: the same record applies cleanly on another run."""

    bad = False

    def __init__(self) -> None:
        super().__init__("flaky", CPU, threshold=0.9)
        self.applied: list[int] = []

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        self.applied.append(entry.lsn)
        super().apply(entry)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if Flaky.bad:
            raise MemoryError("out of memory")
        return super().evaluate(current, sample)


@contextlib.contextmanager
def _bad_environment() -> Iterator[None]:
    Flaky.bad = True
    try:
        yield
    finally:
        Flaky.bad = False


class Down(Receiver):
    @override
    def notify(self, notification: Notification) -> tuple[()]:
        raise RuntimeError("receiver is down")


def copy_of(medium: MemoryMedium) -> MemoryMedium:
    """What a restart would see, leaving `medium` alive (MemoryMedium.crash kills it)."""
    after = MemoryMedium()
    for name in medium.names():
        after.replace(name, medium.content(name), base_of(name))
    return after


def files_of(medium: MemoryMedium) -> dict[str, Any]:
    return {name: medium.content(name) for name in medium.names()}


_SEGMENT = 200
# Wide enough that a test's first three batches roll the log once, after the
# last of them (the start's definition and config are in it too): their samples stay in the hot tail a restart warms checks up
# from, and a check quarantined in them has no section in the snapshot.
_WIDE = 620


def _open(
    kind: str,
    medium: MemoryMedium,
    checks: Iterable[Projection],
    receiver: Receiver | None = None,
    clock: Callable[[], int] = lambda: 1_234,
    **kw: Any,
) -> TimeSeriesStore:
    """A store over one segment that never rolls ("unrolled": a restart replays
    every event, from no state), or over segments that roll and snapshot
    every few batches ("rolled": a restart starts from a snapshot)."""
    default = 64 << 20 if kind == "unrolled" else _SEGMENT
    full_read = kw.pop("full_read", False)
    log = LogWriter(
        medium, kw.pop("segment_size", default), new_reader=locked_reader(full_read=full_read)
    )
    try:
        return with_log(delivering(TimeSeriesStore(log, checks, clock, **kw), receiver, clock), log)
    except BaseException:
        log.close()
        raise


def _logged(medium: MemoryMedium) -> list[Any]:
    """Every retained event, as a restart would read it; `medium` stays alive."""
    copy = copy_of(medium)
    log = LogWriter(copy, _SEGMENT, new_reader=locked_reader(full_read=True))
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def _of(medium: MemoryMedium, event_type: type[DomainEvent]) -> list[Any]:
    return [r for r in _logged(medium) if isinstance(r.event, event_type)]


def _state(store: TimeSeriesStore) -> tuple[Any, ...]:
    """What live and recovered must agree on: quarantines, problems, decisions,
    what is owed, what is open and the definitions in force."""
    snapshot = restart_tools.snapshot_now(store)
    return (
        [(quarantined_check(q).identity, q.lsn, q.error) for q in store.quarantined],
        store.problems(),
        store.owed,
        snapshot.open_alerts,
        snapshot.definitions,
    )


KINDS = ["unrolled", "rolled"]


@pytest.mark.parametrize("kind", KINDS)
def test_an_environmental_error_stays_quarantined_at_the_same_lsn_after_restart(kind: str) -> None:
    # The reason quarantines are written down: replay does not hit the error
    # again, yet the check stays out from L on, as it was live.
    medium = MemoryMedium()

    def healthy() -> Check:
        return Check("cpu_high", CPU, 0.9)

    store = _open(kind, medium, [Flaky(), healthy()], Down())
    store.append(CPU, 1, 1.0)  # both fire, owed
    with _bad_environment():
        poisoned = written(store, CPU, 2, 0.1)  # flaky raises; cpu_high resolves
    for t in range(3, 9):  # rolls, for "rolled": the restart is from a snapshot
        store.append(CPU, t, 1.0 if t % 2 else 0.1)
    live = _state(store)
    assert live[0] == [(Flaky().identity, poisoned, ErrorValue("MemoryError", "out of memory"))]
    store.close()
    medium = medium.crash()
    flaky = Flaky()
    restarted = _open(kind, medium, [flaky, healthy()], Down())
    assert _state(restarted) == live
    assert len(_of(medium, CheckQuarantined)) == 1  # the fact was there: none appended
    # It never applied L or anything after it, also warming up behind a
    # snapshot taken after L ("rolled"): taken out at L, not at the snapshot.
    assert flaky.applied
    assert max(flaky.applied) < poisoned


def _crashed_before_the_fact(
    scenario: Callable[[MemoryMedium], object],
) -> MemoryMedium:
    """The medium of the first crash of `scenario` that left a failed sample (one
    of POISON, or of a bad environment) durable and no CheckQuarantined."""
    for n in itertools.count(1):
        medium = MemoryMedium()
        medium.fail_after(n)
        with contextlib.suppress(SimulatedCrash):
            scenario(medium)
        crashed = medium.crash()
        events = _logged(crashed)
        failed = [
            r
            for r in events
            if isinstance(r.event, SampleAppended) and r.event.sample.timestamp == 2
        ]
        if failed and not [r for r in events if isinstance(r.event, CheckQuarantined)]:
            return crashed
        assert n < 50, "the scenario never crashes between L and F"
    raise AssertionError  # pragma: no cover


def test_a_crash_between_l_and_f_gets_its_fact_from_recovery() -> None:
    # A deterministic bug: replay hits it again and quarantines at L, but
    # with no fact the problem would be silent. Recovery writes it, after
    # replay and before delivery, as it writes a definition.
    medium = _crashed_before_the_fact(lambda m: write(_memory_store([BuggyCheck()], medium=m)))
    [poisoned] = [
        r.lsn
        for r in _logged(medium)
        if isinstance(r.event, SampleAppended) and r.event.sample.value == POISON
    ]
    end = _logged(medium)[-1].lsn
    store = _memory_store([BuggyCheck()], medium=medium)
    [fact] = _of(medium, CheckQuarantined)
    assert fact.lsn > end
    assert fact.event == CheckQuarantined(
        BuggyCheck().identity,
        poisoned,
        QuarantineCause(Labels.of(CPU), 2, POISON, poisoned),
        ErrorValue("ZeroDivisionError", "bug in buggy"),
        1_234,
    )
    [problem] = store.problems()
    assert (problem.id, problem.kind) == (fact.lsn, "check_quarantined")
    assert [q.lsn for q in store.quarantined] == [poisoned]
    # The next restart finds it: no second one.
    medium = medium.crash()
    _memory_store([BuggyCheck()], medium=medium)
    assert len(_of(medium, CheckQuarantined)) == 1


def test_an_environmental_error_and_a_crash_before_f_quarantine_as_a_mismatch() -> None:
    # The check raised while deciding L, so L's record holds no decision of
    # it, and the crash came before its fact. Replay applies L cleanly and
    # decides FIRING there: the record and the replay disagree, so the start
    # quarantines the check at L as a DecisionMismatch, the sample its
    # cause, and writes the fact. A second start obeys it and writes nothing.
    def scenario(m: MemoryMedium) -> None:
        store = _memory_store([Flaky()], Down(), medium=m)
        store.append(CPU, 1, 0.5)
        with _bad_environment():
            store.append(CPU, 2, 1.0)

    medium = _crashed_before_the_fact(scenario)
    [failed] = [
        r.lsn
        for r in _logged(medium)
        if isinstance(r.event, SampleAppended) and r.event.sample.timestamp == 2
    ]
    end = _logged(medium)[-1].lsn
    fired = SeriesPhaseChanged(
        "flaky",
        Flaky().version,
        SeriesId(1),
        SeriesPhase.OK,
        SeriesPhase.FIRING,
        Window(2, 1),
    )
    error = ErrorValue("DecisionMismatch", f"recorded nothing / recomputed {fired}")
    store = _memory_store([Flaky()], Down(), medium=medium)
    assert [(q.lsn, q.error) for q in store.quarantined] == [(failed, error)]
    [fact] = _of(medium, CheckQuarantined)
    assert fact.lsn > end
    assert fact.event == CheckQuarantined(
        Flaky().identity, failed, QuarantineCause(Labels.of(CPU), 2, 1.0, failed), error, 1_234
    )
    [problem] = store.problems()
    assert (problem.id, problem.kind, problem.error) == (fact.lsn, "check_quarantined", error)
    store.close()
    before = files_of(medium)
    medium = medium.crash()
    _memory_store([Flaky()], Down(), medium=medium).close()
    assert files_of(medium) == before


@pytest.mark.parametrize("kind", KINDS)
def test_a_restart_while_delivery_fails_keeps_the_problem_open(kind: str) -> None:
    medium = MemoryMedium()
    store = _open(kind, medium, [Check("cpu_high", CPU, 0.9)], Down())
    store.append(CPU, 1, 1.0)  # fires, can't go out: DeliveryFailed
    for t in range(2, 8):
        store.append(CPU, t, 1.0)
    [failing] = _of(medium, DeliveryFailed)
    store.close()
    medium = medium.crash()
    receiver = Toggle()
    receiver.down = True
    store = _open(kind, medium, [Check("cpu_high", CPU, 0.9)], receiver)
    [problem] = store.problems()
    assert (problem.id, problem.kind) == (failing.lsn, "delivery_failed")
    assert len(_of(medium, DeliveryFailed)) == 1  # still down: no second one
    receiver.down = False
    store.roll_and_retain()
    assert store.problems() == ()
    assert len(_of(medium, DeliveryRestored)) == 1


def test_a_restart_past_the_failing_fact_s_segment_keeps_the_problem_open() -> None:
    # Retention deleted the segment of the DeliveryFailed: only the
    # snapshot's problems say it is open (snapshot v3).
    medium, now = MemoryMedium(), [1]
    retention = Retention(ttl_ms=5)

    def store_on(m: MemoryMedium) -> TimeSeriesStore:
        return _open(
            "rolled",
            m,
            [Check("cpu_high", CPU, 0.9)],
            Down(),
            lambda: now[0],
            segment_size=64,
            retention=retention,
        )

    store = store_on(medium)
    store.append(CPU, 1, 1.0)  # DeliveryFailed
    failing = store.problems()[0].id
    for t in range(2, 40):
        now[0] = t
        store.append(CPU, t, 1.0)
    assert _of(medium, DeliveryFailed) == []  # its segment is gone
    store.close()
    medium = medium.crash()
    store = store_on(medium)
    assert [(p.id, p.kind) for p in store.problems()] == [(failing, "delivery_failed")]
    assert _of(medium, DeliveryFailed) == []  # and none written again


def _flaky_on(
    medium: MemoryMedium, now: list[int], check: Projection | None = None, segment_size: int = 64
) -> TimeSeriesStore:
    return _open(
        "rolled",
        medium,
        [check or Flaky()],
        None,
        lambda: now[0],
        segment_size=segment_size,
        retention=Retention(ttl_ms=5),
    )


def test_a_quarantine_keeps_its_since_past_its_fact_s_segment() -> None:
    # Retention deleted the segment of the CheckQuarantined: the snapshot's
    # problems still say since when (id and at), and where the check stops.
    medium, now = MemoryMedium(), [1]
    store = _flaky_on(medium, now)
    with _bad_environment():
        store.append(CPU, 1, 1.0)
    [fact] = _of(medium, CheckQuarantined)
    for t in range(2, 40):
        now[0] = t
        store.append(CPU, t, 1.0)
    assert _of(medium, CheckQuarantined) == []  # its segment is gone
    store.close()
    medium = medium.crash()
    store = _flaky_on(medium, now)
    [problem] = store.problems()
    assert (problem.id, problem.since_lsn, problem.since_at) == (fact.lsn, fact.lsn, 1)
    assert [q.lsn for q in store.quarantined] == [fact.event.failed_lsn]
    assert _of(medium, CheckQuarantined) == []  # none written again


def test_an_earlier_failed_lsn_is_obeyed_past_its_fact_s_segment() -> None:
    # As above, for a quarantine with a second fact for an earlier L': the
    # snapshot holds both, or a restart after retention deleted the second
    # would obey the first's L again.
    #
    # Segments of _WIDE for the first two runs: a check warms up from the hot
    # tail only (docs/adr/0040, "The hot tail"), so replay meets L' only while
    # L' is in the last two segments. At 64, L' would be two segments back by
    # the restart and replay would never raise there. The second run's appends
    # (still _WIDE) roll often enough for retention to delete the facts'
    # segments; the third run only reopens, at 64.
    medium, now = MemoryMedium(), [1]
    store = _flaky_on(medium, now, segment_size=_WIDE)
    early = written(store, CPU, 1, 0.5)  # L'
    with _bad_environment():
        store.append(CPU, 2, 1.0)  # L
    assert log_of(store).hot_tail_start() <= early
    store.close()
    medium = medium.crash()
    with _bad_environment():
        store = _flaky_on(medium, now, segment_size=_WIDE)  # raises at L': a fact for it
    [first, second] = _of(medium, CheckQuarantined)
    assert second.event.failed_lsn == early
    for t in range(3, 40):
        now[0] = t
        store.append(CPU, t, 1.0)
    assert _of(medium, CheckQuarantined) == []
    store.close()
    store = _flaky_on(medium.crash(), now)
    assert [q.lsn for q in store.quarantined] == [early]
    [problem] = store.problems()
    assert problem.cause is not None
    assert (problem.id, problem.cause.lsn) == (first.lsn, early)


def test_a_quarantine_older_than_the_hot_tail_is_obeyed_and_not_derived_again() -> None:
    # Quarantine meets the hot tail. The check's L, and samples before it, are
    # two segments and more back by the restart; the environment is bad again.
    # A check warms up from the hot tail only (docs/adr/0040, "The hot tail"),
    # so replay feeds it no sample before L where it could raise at an L' and
    # earn a second fact (as it did when warm-up read the whole log). It is
    # taken out at L by its fact, writes nothing new, and its problem stays the
    # one F opened. The medium after the restart is what a restart in a good
    # environment leaves: nothing but what any restart writes.
    medium = MemoryMedium()
    store = _open("rolled", medium, [Flaky()], segment_size=64)
    before = [written(store, CPU, t, 0.5) for t in (1, 2)]  # where an L' could be
    with _bad_environment():
        failed = written(store, CPU, 3, 1.0)  # L
    [fact] = _of(medium, CheckQuarantined)
    for t in range(4, 20):
        store.append(CPU, t, 0.5)
    hot = log_of(store).hot_tail_start()
    assert max(*before, failed, fact.lsn) < hot
    store.close()
    problem = None
    media = []
    for bad in (False, True):
        m = medium.crash() if bad else copy_of(medium)
        with _bad_environment() if bad else contextlib.nullcontext():
            store = _open("rolled", m, [Flaky()], segment_size=64)
        assert [q.lsn for q in store.quarantined] == [failed]
        assert _of(m, CheckQuarantined) == [fact]  # no new fact
        [now] = store.problems()
        assert now.cause is not None
        assert (now.id, now.cause.lsn) == (fact.lsn, failed)
        problem = problem or now
        assert now == problem
        store.close()
        media.append(files_of(m))
    assert media[0] == media[1]


def test_a_check_held_by_the_snapshot_is_restored_then_taken_out_at_its_fact() -> None:
    # L at or after the newest snapshot S, and the check doesn't raise on
    # replay: it sits out until S (held), takes the snapshot's section
    # there, applies the records of [S, L), and is taken out at L by its
    # fact, before applying L.
    medium, t = MemoryMedium(), 0
    # Big enough that the segment after S holds the rest without rolling.
    store = _open("rolled", medium, [Flaky()], segment_size=400)
    while len(log_of(store).segments()) == 1:  # until the first roll: S
        t += 1
        store.append(CPU, t, 0.5)
    between = [written(store, CPU, t + 1, 0.5), written(store, CPU, t + 2, 0.5)]
    with _bad_environment():
        failed = written(store, CPU, t + 3, 1.0)
    store.close()
    medium = medium.crash()
    snapshot = LogWriter(copy_of(medium), 400).recover()[0]
    assert Flaky().identity in snapshot.checks
    assert snapshot.lsn <= between[0]
    check = Flaky()
    store = _open("rolled", medium, [check], segment_size=400)
    assert check.applied == between
    assert [q.lsn for q in store.quarantined] == [failed]
    assert len(_of(medium, CheckQuarantined)) == 1


def test_a_quarantine_in_a_warm_up_is_audited_when_subscribe_returns() -> None:
    # No batch follows that could end the write for it: a shard that goes quiet, or a crash,
    # would leave a reader of the audit without the quarantine.
    medium = MemoryMedium()
    store = _memory_store([], medium=medium)
    failed = store.append(CPU, 1, 0.5)
    before = list(store.audit())
    with _bad_environment():
        store.subscribe(Flaky())
    [fact] = _of(medium, CheckQuarantined)
    [entry] = list(store.audit())[len(before) :]
    assert isinstance(entry, CheckQuarantinedEntry)
    assert entry.lsn == fact.lsn
    assert (fact.event.identity, fact.event.failed_lsn) == (Flaky().identity, failed)


def test_a_fact_for_an_unconfigured_identity_is_a_no_op() -> None:
    # A check added with subscribe, quarantined, and a restart whose config
    # does not hold it: no quarantine, and no problem for a check that isn't
    # there. Nothing defined it, so there is nothing to remove, and nothing is written.
    medium = MemoryMedium()
    store = _memory_store([], medium=medium)
    store.append(CPU, 1, 0.5)
    with _bad_environment():
        store.subscribe(Flaky())  # raises in warm-up: a fact
    assert len(_of(medium, CheckQuarantined)) == 1
    before = _events(medium)
    for _ in range(2):
        medium = medium.crash()
        store = _memory_store([], medium=medium)
        assert store.quarantined == ()
        assert store.problems() == ()
        assert _events(medium) == before


@pytest.mark.parametrize("kind", KINDS)
def test_replay_opens_no_problem_for_an_unconfigured_identity(kind: str) -> None:
    # The rule holds on replay and on a restore from a snapshot.
    medium = MemoryMedium()
    store = _open(kind, medium, [])
    store.append(CPU, 1, 0.5)
    with _bad_environment():
        store.subscribe(Flaky())
    for t in range(2, 8):  # rolls, for "rolled": the fact is in a snapshot
        store.append(CPU, t, 0.5)
    store.close()
    medium = medium.crash()
    if kind == "rolled":
        snapshot = LogWriter(copy_of(medium), _SEGMENT).recover()[0]
        assert [type(p.event) for p in snapshot.problems] == [CheckQuarantined]
    store = _open(kind, medium, [])
    assert (store.quarantined, store.problems()) == ((), ())


def test_a_fact_ended_by_a_removal_does_not_quarantine_the_identity_when_it_returns() -> None:
    medium = MemoryMedium()
    store = _memory_store([Flaky()], medium=medium)
    store.append(CPU, 1, 0.5)
    with _bad_environment():
        store.append(CPU, 2, 1.0)
    assert len(store.quarantined) == 1
    medium = medium.crash()
    _memory_store([], medium=medium)  # its removal ends the problem
    store = _memory_store([Flaky()], medium=medium.crash())
    assert store.quarantined == ()
    assert store.problems() == ()


def test_a_check_raising_in_warm_up_on_recovery_gets_its_fact() -> None:
    # A new identity of the config warms up during the replay, which never
    # appends: recovery writes its fact after the replay.
    medium = MemoryMedium()
    poisoned = write(_memory_store([], medium=medium))
    medium = medium.crash()
    store = _memory_store([BuggyCheck()], medium=medium)
    [fact] = _of(medium, CheckQuarantined)
    assert (fact.event.identity, fact.event.failed_lsn) == (BuggyCheck().identity, poisoned)
    assert [p.id for p in store.problems()] == [fact.lsn]


def test_a_check_that_fired_and_raised_in_its_warm_up_announces_nothing() -> None:
    # What it holds at its definition is what it had before it raised. Told, that alert would
    # stay open: a check that is out never resolves it.
    medium, receiver = MemoryMedium(), RecordingReceiver()
    store = _memory_store([], medium=medium)
    store.append(CPU, timestamp=1, value=1.0)
    store.append(CPU, timestamp=2, value=POISON)
    medium = medium.crash()
    store = _memory_store([BuggyCheck()], receiver, medium)
    assert [quarantined_check(q).identity for q in store.quarantined] == [BuggyCheck().identity]
    assert (receiver.sent, store.owed) == ([], ())


def test_the_quarantine_of_a_subscribed_check_is_obeyed_once_it_is_defined() -> None:
    # Its fact is older than its definition, which ends the other versions of the name and not
    # this one. The environment is well at each start: only the fact says that it is out.
    medium = MemoryMedium()
    store = _memory_store([], medium=medium)
    store.subscribe(Flaky())
    with _bad_environment():
        failed = written(store, CPU, 1, 1.0)
    for _ in range(3):
        medium = medium.crash()
        store = _memory_store([Flaky()], medium=medium)
        assert [(quarantined_check(q).identity, q.lsn) for q in store.quarantined] == [
            (Flaky().identity, failed)
        ]
        assert [p.subject for p in store.problems()] == [Flaky().identity]
    assert len(_facts(medium)) == 1


def test_a_quarantined_check_is_not_held_to_the_record_before_the_snapshot() -> None:
    # Its alert was firing when it was defined, by a sample that a later start's hot tail has
    # no more. That start warms it up from less, so it does not decide the resolve of the
    # record again. No mismatch: before the snapshot no check is held to what the log has.
    medium = MemoryMedium()

    def _starts(segment_size: int, *checks: Check) -> TimeSeriesStore:
        nonlocal medium
        medium = medium.crash()
        return open_test_store(medium, checks, None, lambda: 1_234, segment_size=segment_size)

    _starts(1).append(CPU, 1, 1.0)  # and the log rolls
    store = _starts(_WIDE, Flaky())
    store.append(CPU, 2, 0.5)
    with _bad_environment():
        failed = written(store, CPU, 3, 1.0)
    defined_at = store.snapshot(1 << 40).definitions["flaky"].lsn
    _starts(1, Flaky()).roll_and_retain()
    store = _starts(_WIDE, Flaky())
    [_, middle, _] = log_of(store).segments()
    assert middle.start < defined_at < middle.end  # what the hot tail begins with
    assert [q.lsn for q in store.quarantined] == [failed]
    assert len(_facts(medium)) == 1


def test_the_removal_of_one_version_does_not_end_the_quarantine_of_another() -> None:
    # A removal names the version it ends. The log is written by hand: no store runs a check
    # beside another version of it.
    medium = MemoryMedium()
    failed = written(_memory_store([], medium=medium), CPU, 1, 1.0)
    assert failed is not None
    medium = medium.crash()
    other = CheckDefined.of(canonical(Check("flaky", CPU, 0.5)), 1)
    error = ErrorValue("MemoryError", "out of memory")

    with contextlib.closing(LogWriter(medium, _SEGMENT)) as log:
        list(log.recover()[1])
        log.finish_recovery()
        defined = append_reported(log, other)
        log.append(CheckQuarantined(Flaky().identity, failed, None, error, 2))
        append_reported(log, CheckRemoved("flaky", other.version, 3), defined.lsn)
    store = _memory_store([Flaky()], medium=medium)
    assert [q.lsn for q in store.quarantined] == [failed]
    assert [p.subject for p in store.problems()] == [Flaky().identity]


@pytest.mark.parametrize("kind", KINDS)
def test_a_check_raising_earlier_on_replay_than_its_fact_gets_a_fact_for_there(kind: str) -> None:
    # Run 1, live: the check decides at L' and after, then raises at L (fact
    # F1). Delivery is down, so its decisions in [L', L) are owed.
    #
    # Segments of _WIDE for "rolled": a check warms up from the hot tail only
    # (docs/adr/0040, "The hot tail"), so replay meets L' only while L' is in
    # the last two segments. At _SEGMENT the first batch's delivery facts roll
    # the log at once, and L' is two segments back by the restart. Still rolled
    # after L, as at _SEGMENT: the check has no section in the newest snapshot,
    # so it warms up rather than being restored.
    medium = MemoryMedium()
    wide: dict[str, Any] = {"segment_size": _WIDE} if kind == "rolled" else {}
    store = _open(kind, medium, [Flaky()], Down(), **wide)
    early = written(store, CPU, 1, 0.95)  # L': fires
    store.append(CPU, 2, 0.5)  # resolves
    with _bad_environment():
        failed = written(store, CPU, 3, 1.0)  # L
    # "rolled" still restarts from a snapshot: the log rolled.
    assert len(log_of(store).segments()) == (2 if kind == "rolled" else 1)
    assert log_of(store).hot_tail_start() <= early
    store.close()
    [first] = _of(medium, CheckQuarantined)
    assert first.event.failed_lsn == failed
    owed = [n.lsn for n in store.owed if n.check == "flaky"]
    assert owed
    assert all(early <= lsn < failed for lsn in owed)

    # Run 2, the environment bad again: replay quarantines the check at L',
    # before its fact's L. Recovery writes a fact for L', so the next start
    # obeys L' and not, by chance of the environment, L.
    medium = medium.crash()
    with _bad_environment():
        store = _open(kind, medium, [Flaky()], Down(), **wide)
    recovered = _state(store)
    store.close()
    _, second = _of(medium, CheckQuarantined)
    assert second.event.failed_lsn == early
    assert second.event.cause.lsn == early
    assert [q.lsn for q in store.quarantined] == [early]
    # One problem: opened by F1 (its id and since don't move), stopped by F2.
    [problem] = [p for p in store.problems() if p.kind == "check_quarantined"]
    assert (problem.id, problem.since_at) == (first.lsn, first.event.at)
    assert problem.cause is not None
    assert problem.cause.lsn == early
    # The check's decisions from L' on are gone with the state that made
    # them, as a live quarantine's from L on: nothing of [L', L) is owed.
    assert [n for n in store.owed if n.check == "flaky"] == []

    # Run 3, a good environment: replay obeys L', the earliest fact in force,
    # so the check applies nothing from L' on, and writes no fact.
    medium = medium.crash()
    check = Flaky()
    store = _open(kind, medium, [check], Down(), **wide)
    assert _state(store) == recovered
    store.close()
    assert all(lsn < early for lsn in check.applied)
    assert len(_of(medium, CheckQuarantined)) == 2


def test_a_snapshot_section_of_a_check_quarantined_before_it_is_not_restored() -> None:
    # The store never writes one (a quarantined check is out of _checks):
    # a section there is not to be trusted, so the check warms up and is
    # quarantined at L like any other, rather than restored and run.
    medium = MemoryMedium()
    store = _open("rolled", medium, [Flaky()])
    store.append(CPU, 1, 0.5)
    with _bad_environment():
        poisoned = written(store, CPU, 2, 1.0)
    forge_snapshots(
        writer_of(store),
        lambda taken: dataclasses.replace(
            taken, checks={**taken.checks, Flaky().identity: Flaky().snapshot()}
        ),
    )
    for t in range(3, 8):
        store.append(CPU, t, 1.0)
    store.close()
    medium = medium.crash()
    newest = max(n for n in medium.names() if n.startswith("wal/"))
    snapshot = LogWriter(copy_of(medium), _SEGMENT).recover()[0]
    assert newest.endswith(f"{snapshot.lsn:020d}.seg")
    assert Flaky().identity in snapshot.checks
    store = _open("rolled", medium, [Flaky()])
    assert [q.lsn for q in store.quarantined] == [poisoned]


class _SnapshotOnly(MemoryEventLog):
    """A log that keeps a snapshot and no record at all: what no log of the store
    leaves (retention keeps the newest closed segment), but one could. The
    rest is the memory log's: nothing kept."""

    def __init__(self, snapshot: Snapshot) -> None:
        super().__init__()
        self._snapshot = snapshot

    @override
    def recover(self) -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]:
        return self._snapshot, iter(())


def test_a_quarantine_no_retained_record_reaches_is_obeyed_still() -> None:
    identity = Flaky().identity
    fact = CheckQuarantined(identity, 10, None, ErrorValue("MemoryError", ""), 0)
    snapshot = Snapshot(
        100,
        {},
        (),
        OpenAlerts().snapshot(),
        {},
        definitions={"flaky": Recorded(5, CheckDefined.of(canonical(Flaky()), 0))},
        problems=(Recorded(50, fact),),
    )
    store = TimeSeriesStore(_SnapshotOnly(snapshot), [Flaky()])
    assert [(quarantined_check(q).identity, q.lsn) for q in store.quarantined] == [(identity, 10)]
    assert [p.id for p in store.problems()] == [50]


# --- refusals: an inconsistent log is refused, and the medium left as found ---------


@pytest.mark.parametrize("past", [0, 1])
def test_a_fact_not_after_its_failed_lsn_is_refused_and_changes_nothing(past: int) -> None:
    medium = MemoryMedium()
    _open("rolled", medium, [Check("cpu_high", CPU, 0.9)]).close()
    medium = medium.crash()
    log = LogWriter(medium, _SEGMENT)
    list(log.recover()[1])
    log.finish_recovery()
    end = log.segments()[-1].end
    log.append(CheckQuarantined("cpu_high@1", end + past, None, ErrorValue("E", ""), 0))
    log.close()
    medium = medium.crash()
    # A torn tail too: a repair recovery would make, if it got that far.
    [active] = [n for n in medium.names() if n.startswith("wal/")][-1:]
    medium.tear(active)
    before = files_of(medium)
    with pytest.raises(WALCorrupted, match="not below its own"):
        _open("rolled", medium, [Check("cpu_high", CPU, 0.9)])
    assert files_of(medium) == before


@pytest.mark.parametrize("old", [2, 3, 4, 5, 6, 7, 8, 9])
def test_a_snapshot_of_an_older_version_is_refused_and_changes_nothing(old: int) -> None:
    # No legacy formats: a snapshot written before problems were in it (2),
    # before each series' newest sample and the manifest (3), before a
    # threshold state counted its window's samples (4), before decisions were
    # entries of their sample's record (5), before it named what is owed
    # instead of a position (6), before the definitions in force were in it (7), with
    # the config beside them (8), or with no word of what they replaced and what ended (9).
    medium = MemoryMedium()
    store = _open("rolled", medium, [Check("cpu_high", CPU, 0.9)])
    for t in range(1, 6):
        store.append(CPU, t, 1.0)
    store.close()
    medium = medium.crash()
    newest = max(n for n in medium.names() if n.startswith("wal/"))
    entries = medium.content(newest)
    whole = whole_records(medium, newest)
    index = next(i for i, (_, rtype, _) in enumerate(whole) if rtype == RecordType.SNAPSHOT)
    lsn, rtype, payload = whole[index]
    assert payload[0] == 10
    entries[index] = (lsn, rtype, bytes([old]) + payload[1:])
    medium.replace(newest, entries, base_of(newest))
    before = files_of(medium)
    with pytest.raises(WALCorrupted, match=f"unknown snapshot version {old}"):
        _open("rolled", medium, [Check("cpu_high", CPU, 0.9)])
    assert files_of(medium) == before


# --- crash sweeps (docs/adr/0024): every crash recovers to "no fact" or "fact" ------


def _shard_checks() -> list[Projection]:
    return [BuggyCheck(), Check("cpu_high", CPU, 0.9)]


def _live_quarantine(medium: MemoryMedium) -> None:
    """A check quarantined live, through the segments and the audit."""
    with _open("rolled", medium, _shard_checks(), RecordingReceiver()) as store:
        write(store)
        store.append(CPU, 4, 1.0)


def _warm_up_quarantine(medium: MemoryMedium) -> None:
    """The poison written while no check ran; then a config with the buggy check,
    which raises warming up in the recovery replay: recovery's missing fact."""
    with _open("rolled", medium, [], RecordingReceiver()) as store:
        write(store)
    with _open("rolled", medium, _shard_checks(), RecordingReceiver()):
        pass


def _redefined_quarantine(medium: MemoryMedium) -> None:
    """The same, in place of a version of the check that took the poison."""
    with _open("rolled", medium, [Check("buggy", CPU, 0.5)], RecordingReceiver()) as store:
        write(store)
    with _open("rolled", medium, _shard_checks(), RecordingReceiver()):
        pass


def _audit_of_a_restart(medium: MemoryMedium) -> tuple[list[Any], list[Any], TimeSeriesStore]:
    """(audit, log, store) after a restart with the buggy check configured."""
    with _open("rolled", medium, _shard_checks(), RecordingReceiver()) as store:
        return list(store.audit()), _logged(medium), store


@pytest.mark.parametrize("scenario", [_live_quarantine, _warm_up_quarantine, _redefined_quarantine])
def test_a_crash_around_a_quarantine_fact_recovers_to_one_fact_audited_once(
    scenario: Callable[[MemoryMedium], None],
) -> None:
    # Every write of the scenario fails once, clean and torn: between the
    # failed record L and its fact F, between F and its audit entry, during
    # recovery's own append of a missing fact. Whatever the crash kept, the
    # restart ends with exactly one fact if L is durable (none if not), the
    # store quarantined at L with its problem open, and the fact in the audit
    # exactly once: caught up if the crash came before its entry. A crash that left the
    # fact of a check that is not defined would have its definition written after it.
    whole = MemoryMedium()
    scenario(whole)
    every, _, _ = _audit_of_a_restart(whole.crash())
    assert [type(e) for e in every].count(CheckQuarantinedEntry) == 1

    def check(medium: MemoryMedium) -> None:
        log = LogWriter(copy_of(medium), _SEGMENT)
        try:
            list(log.recover()[1])
            log.finish_recovery()
            end = log.segments()[-1].end
        finally:
            log.close()
        audit, logged, store = _audit_of_a_restart(medium)
        # What the crash kept is audited as in the uncrashed run, no more.
        assert [e for e in audit if e.lsn < end] == [e for e in every if e.lsn < end]
        poisoned = [
            r.lsn
            for r in logged
            if isinstance(r.event, SampleAppended) and r.event.sample.value == POISON
        ]
        facts = [r for r in logged if isinstance(r.event, CheckQuarantined)]
        entries = [e for e in audit if isinstance(e, CheckQuarantinedEntry)]
        assert len(facts) == len(poisoned) == len(entries) <= 1
        assert [e.lsn for e in entries] == [r.lsn for r in facts]
        assert [q.lsn for q in store.quarantined] == poisoned
        assert [p.id for p in store.problems()] == [r.lsn for r in facts]
        assert [r.event.failed_lsn for r in facts] == poisoned
        [defined] = [
            r.lsn
            for r in logged
            if isinstance(r.event, CheckDefined) and r.event.identity == BuggyCheck().identity
        ]
        assert all(defined < r.lsn for r in facts)

    assert for_each_failure(scenario, check) > 5


# --- the equivalence: a live store and one recovered from its log ------------------


class Toggle:
    """A receiver that is down or up, as the machine says."""

    def __init__(self) -> None:
        self.down = False
        self.sent: list[Any] = []

    def notify(self, notification: Notification) -> tuple[()]:
        if self.down:
            raise RuntimeError("receiver is down")
        self.sent.append(notification)
        return ()


class Eager05(Check):
    """hot's definition, so its identity, but 0.5 counts as above: a release
    that changed what evaluate decides without changing the definition."""

    def __init__(self) -> None:
        super().__init__("hot", CPU, 0.9)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 0.5:
            sample = dataclasses.replace(sample, value=1.0)
        return super().evaluate(current, sample)


_MACHINE_CONFIGS: list[Callable[[], list[Check]]] = [
    # Each one raising: in a bad environment (flaky), or on a value (buggy).
    lambda: [Flaky(), BuggyCheck(), Check("hot", CPU, 0.9)],
    # Both gone: their problems close, and coming back they are new checks.
    lambda: [Check("hot", CPU, 0.9)],
    # hot's evaluate changed: what hot recorded at 0.5 does not replay
    # (a DecisionMismatch), also when the series was dropped right after.
    lambda: [Eager05()],
]
_VALUES = st.lists(st.sampled_from([0.1, 0.5, 1.0, POISON]), min_size=1, max_size=2)


class LiveAndRecovered(RuleBasedStateMachine):
    """A live store, and after every step a store recovered from a copy of what
    its log holds (the live one goes on). Checks raise in apply, in a bad
    environment or on a value; the receiver fails and recovers; restarts
    change the config; a crash takes back part of a batch. The two agree on
    the problems, the quarantines, the decisions owed and the alerts open
    (problems as facts, "Testing").

    Nobody reports to the recovered store, so what it says is what its start
    found: the live store's problem of delivery, open or closed, and all it owes.
    """

    def __init__(self) -> None:
        super().__init__()
        self.medium = MemoryMedium()
        self.receiver = Toggle()
        self.config = 0
        self.t = 0
        self.seen = Seen()
        self.dropped_next: set[int] = set()  # samples their series' drop follows
        self.store = self._open(self.medium, self.receiver, self.seen)

    def _open(
        self,
        medium: MemoryMedium,
        receiver: Receiver | None,
        seen: Projection,
        *,
        full_read: bool = True,
    ) -> TimeSeriesStore:
        # A plain projection last, after every check: it must see the log in
        # LSN order, a quarantine's fact after the rest of its record. The
        # full read by default: a plain projection warms up from what the
        # start reads, and `Seen` is held to every entry live saw since its
        # own start, which a local start (the hot tail alone) doesn't replay.
        checks = [*_MACHINE_CONFIGS[self.config](), seen]
        return _open("rolled", medium, checks, receiver, full_read=full_read)

    def _batch(self, values: list[float]) -> list[Any]:
        self.t += 1
        return [({**CPU, "host": f"h{i}"}, self.t, v) for i, v in enumerate(values)]

    @rule(values=_VALUES)
    def append(self, values: list[float]) -> None:
        self.store.append_batch(self._batch(values))

    @rule(values=_VALUES)
    def raise_in_apply(self, values: list[float]) -> None:
        with _bad_environment():
            self.store.append_batch(self._batch(values))

    @rule()
    def receiver_fails(self) -> None:
        self.receiver.down = True

    @rule()
    def receiver_recovers(self) -> None:
        self.receiver.down = False

    @rule()
    def deliver(self) -> None:
        self.store.roll_and_retain()

    @rule(host=st.integers(0, 1))
    def drop(self, host: int) -> None:
        last = max(entry.lsn for entry in events_from(log_of(self.store)))
        self.store.drop_series({"host": f"h{host}"}, "gone")
        self.dropped_next.add(last)

    @rule()
    def append_then_drop(self) -> None:
        # Biased: h0's sample at 0.5 directly followed by h0's drop, the shape
        # where a mismatch at that sample must be found before the drop
        # applies, while h0's labels are still known.
        self.append([0.5])
        self.drop(0)

    @rule(config=st.integers(0, len(_MACHINE_CONFIGS) - 1))
    def restart(self, config: int) -> None:
        self.store.close()
        self.config = config
        self.medium = self.medium.crash()
        self.seen = Seen()
        self.store = self._open(self.medium, self.receiver, self.seen)
        # Counted when Hypothesis runs the machine, not when a test steps it.
        for q in self.store.quarantined if currently_in_test_context() else ():
            if q.error.type == "DecisionMismatch":
                event("restart: a DecisionMismatch quarantine")
                if q.cause is not None and q.cause.lsn in self.dropped_next:
                    event("restart: a mismatch at a sample its series' drop follows")

    @rule(values=_VALUES, n=st.integers(1, 6), torn=st.booleans())
    def crash_during_a_batch(self, values: list[float], n: int, *, torn: bool) -> None:
        self.medium.fail_after(n, torn=torn)
        with contextlib.suppress(SimulatedCrash):
            self.store.append_batch(self._batch(values))
        self.medium = self.medium.crash()
        self.seen = Seen()
        self.store = self._open(self.medium, self.receiver, self.seen)

    @invariant()
    def recovered_agrees(self) -> None:
        # A local start keeps the quarantines and problems as live does, the
        # ones older than the hot tail through the snapshot's problems.
        local = self._open(copy_of(self.medium), None, Seen(), full_read=False)
        try:
            assert _state(local) == _state(self.store)
        finally:
            local.close()
        seen = Seen()
        recovered = self._open(copy_of(self.medium), None, seen)
        try:
            assert _state(recovered) == _state(self.store)
            # The same entries, in the same order, live and replayed; the
            # recovered store's own start may write more after them.
            assert _increasing(self.seen.lsns), self.seen.lsns
            assert seen.lsns[: len(self.seen.lsns)] == self.seen.lsns
        finally:
            recovered.close()

    @override
    def teardown(self) -> None:
        self.store.close()


TestLiveAndRecovered = LiveAndRecovered.TestCase
TestLiveAndRecovered.settings = settings(max_examples=100, stateful_step_count=25, deadline=None)


def test_the_live_and_recovered_machine_reaches_quarantines_and_failing_delivery() -> None:
    # What the machine is there for: both kinds of quarantine, a failing
    # delivery, a restart that drops the checks and one that brings them back.
    machine = LiveAndRecovered()
    machine.append([1.0, 0.1])
    machine.raise_in_apply([0.1])
    machine.receiver_fails()
    machine.append([POISON, 1.0])
    machine.recovered_agrees()
    kinds = sorted(p.kind for p in machine.store.problems())
    assert kinds == ["check_quarantined", "check_quarantined", "delivery_failed"]
    machine.restart(1)
    machine.recovered_agrees()
    assert [p.kind for p in machine.store.problems()] == ["delivery_failed"]
    machine.receiver_recovers()
    machine.restart(0)
    machine.recovered_agrees()
    # Buggy warms up into the poison again: quarantined, with a new fact.
    assert [p.subject for p in machine.store.problems()] == [BuggyCheck().identity]
    machine.teardown()


def test_the_machine_reaches_a_mismatch_at_a_dropped_series_last_sample() -> None:
    # The shape a changed evaluate meets after a drop: hot records nothing at
    # 0.5, h0 is dropped, and the restart's Eager05 fires there. Live and
    # recovered alike: quarantined at h0's sample, never a failed start.
    # After a roll, so the sample and the drop sit past the newest snapshot,
    # where hot (restored there) applies the sample; before it, hot would sit
    # the sample out and compare nothing.
    machine = LiveAndRecovered()
    while len(log_of(machine.store).segments()) < 2:
        machine.append([0.1])
    machine.append([0.5])
    assert len(log_of(machine.store).segments()) == 2
    [sample] = [
        r.lsn
        for r in _logged(machine.medium)
        if isinstance(r.event, SampleAppended) and r.event.sample.value == 0.5
    ]
    machine.drop(0)
    machine.restart(2)
    assert [(q.lsn, q.error.type) for q in machine.store.quarantined] == [
        (sample, "DecisionMismatch")
    ]
    machine.recovered_agrees()
    machine.teardown()


def test_two_checks_quarantined_at_one_lsn_are_listed_live_and_recovered_alike() -> None:
    # Found by the machine at 300 examples: flaky quarantined, both checks
    # dropped and brought back, then both raise on one sample. A restart
    # from the snapshot after it met flaky's older fact again in the records
    # before the snapshot, and listed buggy first; the live store lists them
    # in the order they raised, which is the order of their facts.
    machine = LiveAndRecovered()
    machine.raise_in_apply([0.1])
    machine.restart(1)
    machine.restart(0)
    machine.raise_in_apply([POISON])
    assert [quarantined_check(q).name for q in machine.store.quarantined] == ["flaky", "buggy"]
    machine.recovered_agrees()
    machine.teardown()
