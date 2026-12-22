import logging
from collections.abc import Iterable
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    Delivered,
    Delivery,
    DeliveryFailing,
    DeliveryRestored,
    ErrorValue,
    Labels,
    Projection,
    Receipt,
    Recorded,
    SampleAppended,
)
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check, CheckRemoved, Notification
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import Notifier, TimeSeriesStore
from tests.faults import for_each_failure
from tests.stores import disk_events, memory_events, open_disk_store
from tests.test_drop_series import store_on as _tenant_store
from tests.test_retention import Clock

FIRING = Alert.State.FIRING
CPU = {"__name__": "cpu"}
ONCALL = Receipt("alice", "slack", "#oncall")


class FlakyNotifier:
    """Records deliveries; fails while `down` is set, or on the given call numbers."""

    def __init__(self, *, down: bool = False, fail_on_calls: tuple[int, ...] = ()) -> None:
        self.down = down
        self.fail_on_calls = set(fail_on_calls)
        self.calls = 0
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> list[Receipt]:
        self.calls += 1
        if self.down or self.calls in self.fail_on_calls:
            raise RuntimeError("notifier is down")
        self.sent.append(notification)
        return [ONCALL]

    @property
    def transitions(self) -> list[AlertTransition]:
        """What was sent, asserting each is an alert's transition: these tests
        remove no check, so no closing of a removed one is sent."""
        found = [n for n in self.sent if isinstance(n, AlertTransition)]
        assert len(found) == len(self.sent), self.sent
        return found


def cpu_high() -> Check:
    return Check("cpu_high", CPU, threshold=0.9)


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "data"


def records(path: Path) -> list[Any]:
    return disk_events(path)


def delivered_up_to(path: Path) -> int | None:
    """The position the Delivered records in the log give (the highest), if any."""
    marks = [r.event.up_to for r in records(path) if isinstance(r.event, Delivered)]
    return max(marks) if marks and max(marks) >= 0 else None


def deliveries(path: Path) -> list[Delivery]:
    return [d for r in records(path) if isinstance(r.event, Delivered) for d in r.event.deliveries]


def test_transition_lost_to_a_crash_is_delivered_after_restart(path: Path) -> None:
    down = FlakyNotifier(down=True)
    with open_disk_store(path, projections=[cpu_high()], notifier=down) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)  # durable, notify fails
    # ...and the process dies here without ever delivering it.
    assert down.transitions == []

    up = FlakyNotifier()
    with open_disk_store(path, projections=[cpu_high()], notifier=up):
        pass
    assert [(t.check, t.to_state, t.lsn) for t in up.transitions] == [("cpu_high", FIRING, lsn)]


def test_delivered_transition_is_not_sent_again_after_restart(path: Path) -> None:
    first = FlakyNotifier()
    with open_disk_store(path, projections=[cpu_high()], notifier=first) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
        assert lsn is not None
    assert [t.lsn for t in first.transitions] == [lsn]
    assert delivered_up_to(path) == lsn

    second = FlakyNotifier()
    with open_disk_store(path, projections=[cpu_high()], notifier=second):
        pass
    assert second.transitions == []


def test_a_failing_notifier_logs_one_warning_per_outage(caplog: pytest.LogCaptureFixture) -> None:
    """WARNING (with the traceback) when delivery starts failing, DEBUG while it stays
    down, and WARNING again for the next outage after DeliveryRestored."""
    notifier = FlakyNotifier(down=True)
    with (
        open_memory_store(MemoryMedium(), [cpu_high()], notifier) as store,
        caplog.at_level(logging.DEBUG, logger="gregoreo.ingest.application.store"),
    ):
        store.append(CPU, timestamp=1, value=1.0)  # FIRING: the outage starts
        store.append(CPU, timestamp=2, value=1.0)
        store.deliver()
        notifier.down = False
        store.deliver()  # delivered: DeliveryRestored
        notifier.down = True
        store.append(CPU, timestamp=3, value=0.1)  # RESOLVED: a new outage
        store.deliver()
    failed = [r for r in caplog.records if r.getMessage().startswith("notifier failed")]
    assert [r.levelname for r in failed] == ["WARNING", "DEBUG", "DEBUG", "WARNING", "DEBUG"]
    assert all(r.exc_info is not None for r in failed)
    assert failed[0].getMessage() == "notifier failed; 1 transition(s) stay pending"


def test_a_restart_into_an_open_outage_logs_one_warning(caplog: pytest.LogCaptureFixture) -> None:
    """The outage is open in the log, so no new DeliveryFailing: the new process
    still warns once, on its first failed round, then DEBUG."""
    medium = MemoryMedium()
    with open_memory_store(medium, [cpu_high()], FlakyNotifier(down=True)) as store:
        store.append(CPU, timestamp=1, value=1.0)
        assert store.problems()  # delivery_failing is open
    caplog.clear()
    with (
        caplog.at_level(logging.DEBUG, logger="gregoreo.ingest.application.store"),
        open_memory_store(medium.crash(), [cpu_high()], FlakyNotifier(down=True)) as store,
    ):
        store.append(CPU, timestamp=2, value=1.0)
        store.deliver()
    failed = [r for r in caplog.records if r.getMessage().startswith("notifier failed")]
    assert [r.levelname for r in failed] == ["WARNING", "DEBUG", "DEBUG"]
    assert failed[0].exc_info is not None


def test_failing_notifier_does_not_fail_append_and_delivery_is_retried(
    path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    notifier = FlakyNotifier(down=True)
    with open_disk_store(path, projections=[cpu_high()], notifier=notifier) as store:
        with caplog.at_level(logging.WARNING):
            fired = store.append(CPU, timestamp=1, value=1.0)  # must not raise
        assert notifier.transitions == []
        assert [t.lsn for t in store.pending] == [fired]
        assert "notifier is down" in caplog.text

        notifier.down = False
        store.deliver()  # explicit retry
        assert [t.lsn for t in notifier.transitions] == [fired]

        notifier.down = True
        resolved = store.append(CPU, timestamp=2, value=0.1)
        assert resolved is not None
        notifier.down = False
        store.append(CPU, timestamp=3, value=0.1)  # the next append delivers the backlog
        assert [t.lsn for t in notifier.transitions] == [fired, resolved]


def test_delivery_position_waits_until_every_transition_of_an_lsn_is_delivered(path: Path) -> None:
    def checks() -> list[Check]:
        return [
            Check("cpu_high", CPU, threshold=0.9),
            Check("cpu_very_high", CPU, threshold=0.95),
        ]

    notifier = FlakyNotifier(fail_on_calls=(2,))  # the second check's transition fails
    with open_disk_store(path, projections=checks(), notifier=notifier) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
        assert lsn is not None
    assert [t.check for t in notifier.transitions] == ["cpu_high"]
    assert delivered_up_to(path) is None  # cpu_very_high at this LSN is still owed
    # ...but cpu_high's notification did go out, and that fact is in the log.
    assert [(d.check, d.lsn) for d in deliveries(path)] == [("cpu_high", lsn)]

    retry = FlakyNotifier()
    with open_disk_store(path, projections=checks(), notifier=retry):
        pass
    # At least once: cpu_high is delivered again, cpu_very_high for the first time.
    assert [(t.check, t.lsn) for t in retry.transitions] == [
        ("cpu_high", lsn),
        ("cpu_very_high", lsn),
    ]
    assert delivered_up_to(path) == lsn


def test_a_notifier_that_never_worked_loses_nothing_across_restarts(path: Path) -> None:
    with open_disk_store(
        path, projections=[cpu_high()], notifier=FlakyNotifier(down=True)
    ) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
        assert lsn is not None
    with open_disk_store(path, projections=[cpu_high()], notifier=FlakyNotifier(down=True)):
        pass

    up = FlakyNotifier()
    with open_disk_store(path, projections=[cpu_high()], notifier=up):
        pass
    assert [t.lsn for t in up.transitions] == [lsn]


class Everything:
    """A projection that records every event it is given."""

    def __init__(self) -> None:
        self.events: list[Any] = []

    def apply(self, entry: Recorded) -> None:
        self.events.append(entry.event)


def test_projections_see_delivered_live_on_replay_and_on_warm_up(path: Path) -> None:
    live = Everything()
    with open_disk_store(path, projections=[live, cpu_high()], notifier=FlakyNotifier()) as store:
        store.append(CPU, timestamp=1, value=1.0)
        late = Everything()
        store.subscribe(late)

    replayed = Everything()
    # With the same check: without it, the restart would close its alert (docs/adr/0026).
    with open_disk_store(path, projections=[replayed, cpu_high()], notifier=FlakyNotifier()):
        pass
    for seen in (live.events, late.events, replayed.events):
        assert [e for e in seen if isinstance(e, Delivered)] == [
            e for e in live.events if isinstance(e, Delivered)
        ]
        assert any(isinstance(e, Delivered) for e in seen)


def test_delivered_records_what_to_whom_how_where_and_when(path: Path) -> None:
    class TwoWays(Notifier):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            return [
                Receipt("alice", "slack", "#oncall", reference="msg-1"),
                Receipt("bob", "pager", "+48 600 000 000"),
            ]

    with open_disk_store(path, [cpu_high()], TwoWays(), clock=lambda: 1_700_000_000_123) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
        assert lsn is not None
    series = Labels(())  # the check's one alert: no independent_by, the empty group
    version = cpu_high().version
    assert deliveries(path) == [
        Delivery(
            "cpu_high",
            version,
            series,
            lsn,
            FIRING,
            "alice",
            "slack",
            "#oncall",
            "msg-1",
            1_700_000_000_123,
        ),
        Delivery(
            "cpu_high",
            version,
            series,
            lsn,
            FIRING,
            "bob",
            "pager",
            "+48 600 000 000",
            "",
            1_700_000_000_123,
        ),
    ]
    assert delivered_up_to(path) == lsn


def test_sent_to_nobody_still_moves_the_position(path: Path) -> None:
    class Nobody(Notifier):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            return []

    with open_disk_store(path, [cpu_high()], Nobody()) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
        assert lsn is not None
    assert deliveries(path) == []
    assert delivered_up_to(path) == lsn


def test_a_round_too_big_for_one_record_is_split_and_only_the_last_part_moves_it(
    path: Path,
) -> None:
    # 2,000 alerts (one per host) fire in one batch: about 70 bytes per
    # delivery, so the round needs more than one 64 KiB record.
    def per_host() -> Check:
        return Check("cpu_high", CPU, threshold=0.9, independent_by=["host"])

    with open_disk_store(path, [per_host()], FlakyNotifier()) as store:
        result = store.append_batch(
            [({"__name__": "cpu", "host": f"h{i}"}, 1, 1.0) for i in range(2000)]
        )
    parts = [r.event for r in records(path) if isinstance(r.event, Delivered)]
    assert len(parts) > 1
    assert [p.up_to for p in parts[:-1]] == [-1] * (len(parts) - 1)
    assert parts[-1].up_to == result.lsns[-1]
    assert len(deliveries(path)) == 2000

    again = FlakyNotifier()
    with open_disk_store(path, [per_host()], again):
        pass
    assert again.transitions == []


def _memory_store(
    medium: MemoryMedium, projections: Iterable[Projection] = (), notifier: Notifier | None = None
) -> TimeSeriesStore:
    return open_memory_store(medium, projections, notifier)


def test_a_round_with_no_receipts_and_no_progress_writes_nothing() -> None:
    # Two checks fire on one sample. The first goes out to nobody (no
    # receipts), the second fails: the position can't pass their shared LSN
    # and nothing went out to anyone, so the round leaves no Delivered; its
    # failure is a fact (problems as facts), the only record it leaves.
    class SilentThenDown(Notifier):
        def __init__(self) -> None:
            self.calls = 0

        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            self.calls += 1
            if self.calls > 1:
                raise RuntimeError("notifier is down")
            return []

    medium = MemoryMedium()
    checks = [cpu_high(), Check("cpu_very_high", CPU, threshold=0.95)]
    store = _memory_store(medium, checks, SilentThenDown())
    fired = store.append(CPU, timestamp=1, value=1.0)
    assert fired is not None
    assert [t.lsn for t in store.pending] == [fired]
    medium = medium.crash()
    [segment] = [n for n in medium.names() if n.startswith("wal/")]
    # After the segment's header, snapshot and snapshot end:
    rtypes = [rtype for _, rtype, _ in medium.open(segment).recover()][3:]
    assert rtypes == [RecordType.CONFIG_APPLIED, RecordType.EVENTS, RecordType.DELIVERY_FAILING]


def test_delivery_rounds_go_to_plain_projections_not_to_observers() -> None:
    # A round is about alerts, not series (docs/adr/0028): an Observer, which
    # says which series it wants, gets none, live or warming up; a plain
    # projection gets every one.
    class Watching:
        """An observer of one metric that records every event it is given."""

        def __init__(self, metric: str) -> None:
            self.metric = metric
            self.events: list[Any] = []

        def observes(self, labels: Labels) -> bool:
            return dict(labels.pairs)["__name__"] == self.metric

        def apply(self, entry: Recorded) -> None:
            self.events.append(entry.event)

    live = Watching("cpu")
    store = _memory_store(MemoryMedium(), [live, cpu_high()], FlakyNotifier())
    store.append(CPU, timestamp=1, value=1.0)  # fires: a round
    late, plain = Watching("cpu"), Everything()
    store.subscribe(late)
    store.subscribe(plain)
    assert any(isinstance(e, Delivered) for e in plain.events)
    for observer in (live, late):
        assert not any(isinstance(e, Delivered) for e in observer.events)
        assert any(isinstance(e, SampleAppended) for e in observer.events)


# --- problems as facts: delivery's two-state machine ------------------------------


def _store_on(
    medium: MemoryMedium, projections: Iterable[Projection] = (), notifier: Notifier | None = None
) -> TimeSeriesStore:
    return open_memory_store(medium, list(projections), notifier, lambda: 7)


def _logged(medium: MemoryMedium) -> list[Any]:
    return memory_events(medium)


def _problem_facts(medium: MemoryMedium) -> list[Any]:
    kinds = (Delivered, DeliveryFailing, DeliveryRestored)
    return [r.event for r in _logged(medium) if isinstance(r.event, kinds)]


def test_failing_then_recovering_delivery_writes_one_failing_and_one_restored() -> None:
    medium, notifier = MemoryMedium(), FlakyNotifier(down=True)
    store = _store_on(medium, [cpu_high()], notifier)
    fired = store.append(CPU, timestamp=1, value=1.0)  # round 1 fails
    assert fired is not None
    store.deliver()  # round 2 fails
    store.deliver()  # round 3 fails
    assert [p.kind for p in store.problems()] == ["delivery_failing"]
    notifier.down = False
    store.deliver()  # delivers
    assert store.problems() == ()
    failing = DeliveryFailing(
        "cpu_high",
        cpu_high().version,
        Labels.of({}),
        fired,
        ErrorValue("RuntimeError", "notifier is down"),
        7,
    )
    facts = _problem_facts(medium)
    assert [type(f) for f in facts] == [DeliveryFailing, Delivered, DeliveryRestored]
    assert facts[0] == failing
    assert facts[2] == DeliveryRestored(7)


def test_a_round_that_sends_then_fails_writes_delivered_then_failing() -> None:
    medium = MemoryMedium()
    checks = [cpu_high(), Check("cpu_very_high", CPU, threshold=0.95)]
    store = _store_on(medium, checks, FlakyNotifier(fail_on_calls=(2,)))
    fired = store.append(CPU, timestamp=1, value=1.0)
    assert fired is not None
    records = [r for r in _logged(medium) if isinstance(r.event, (Delivered, DeliveryFailing))]
    assert [type(r.event) for r in records] == [Delivered, DeliveryFailing]
    assert records[0].lsn < records[1].lsn
    sent, failed = records[0].event, records[1].event
    assert [d.check for d in sent.deliveries] == ["cpu_high"]
    # Named by its full identity: check, version, group and LSN.
    assert (failed.check, failed.version, failed.group, failed.lsn) == (
        "cpu_very_high",
        checks[1].version,
        Labels.of({}),
        fired,
    )


def test_a_failing_round_while_failing_writes_nothing_more() -> None:
    medium, notifier = MemoryMedium(), FlakyNotifier(down=True)
    store = _store_on(medium, [cpu_high()], notifier)
    store.append(CPU, timestamp=1, value=1.0)
    store.append(CPU, timestamp=2, value=0.1)
    store.deliver()
    assert [type(f) for f in _problem_facts(medium)] == [DeliveryFailing]


def test_a_healthy_round_with_no_problem_writes_no_fact() -> None:
    medium = MemoryMedium()
    store = _store_on(medium, [cpu_high()], FlakyNotifier())
    store.append(CPU, timestamp=1, value=1.0)
    store.deliver()  # nothing pending, nothing open: nothing at all
    assert [type(f) for f in _problem_facts(medium)] == [Delivered]


def test_restored_is_written_by_a_round_with_nothing_pending() -> None:
    # A check added at runtime owes nothing across a restart (its decisions
    # are not replayed), so pending empties without anything being sent:
    # the problem must still close.
    medium = MemoryMedium()
    store = _store_on(medium, (), FlakyNotifier(down=True))
    store.subscribe(cpu_high())
    store.append(CPU, timestamp=1, value=1.0)  # fails: DeliveryFailing
    assert [p.kind for p in store.problems()] == ["delivery_failing"]

    medium = medium.crash()
    notifier = FlakyNotifier()
    store = _store_on(medium, (), notifier)
    assert (store.pending, notifier.calls) == ((), 0)
    assert store.problems() == ()
    assert [type(f) for f in _problem_facts(medium)] == [DeliveryFailing, DeliveryRestored]


def test_a_failing_closing_names_no_group() -> None:
    # A removed check's closing (CheckRemoved) is about every alert of it,
    # so the fact's group is None, as in Delivery.group.
    medium = MemoryMedium()
    store = _store_on(medium, [cpu_high()], FlakyNotifier())
    store.append(CPU, timestamp=1, value=1.0)  # FIRING, delivered
    medium = medium.crash()
    store = _store_on(medium, (), FlakyNotifier(down=True))  # the check goes
    [closing] = store.pending
    assert isinstance(closing, CheckRemoved)
    [failed] = [f for f in _problem_facts(medium) if isinstance(f, DeliveryFailing)]
    assert (failed.check, failed.version, failed.group, failed.lsn) == (
        "cpu_high",
        cpu_high().version,
        None,
        closing.lsn,
    )


def test_the_facts_are_audited_in_lsn_order_with_their_batch() -> None:
    # A quarantine during a batch and a failure in its round: each fact goes
    # into the audit of the write it happened in, sorted by LSN with the
    # decisions around it, never alone (ADR 0031: auditing it alone would
    # move the audit past decisions not yet in it).
    class Buggy(Check):
        @override
        def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            if sample.value == 666.0:
                raise ZeroDivisionError("bug")
            return super().evaluate(current, sample)

    def healthy() -> list[Check]:
        return [cpu_high(), Check("cpu_very_high", CPU, 0.95)]

    m = MemoryMedium()
    checks = [Buggy("buggy", CPU, 0.9), *healthy()]
    with _tenant_store(m, Clock(5), checks, FlakyNotifier(fail_on_calls=(2,))) as store:
        [_, poisoned] = store.append_batch([(CPU, 1, 0.1), (CPU, 2, 666.0)]).lsns
        assert poisoned is not None
        entries = list(store.audit())
    kinds = [type(e).__name__ for e in entries]
    assert kinds == [
        "ConfigEntry",
        "PhaseEntry",  # cpu_high's series fires at the poisoned sample
        "TransitionEntry",  # and its alert
        "PhaseEntry",  # cpu_very_high's too
        "TransitionEntry",
        "CheckQuarantinedEntry",
        "DeliveredEntry",  # cpu_high went out
        "DeliveryFailingEntry",  # cpu_very_high did not
    ]
    assert [e.lsn for e in entries] == sorted(e.lsn for e in entries)
    assert {e.lsn for e in entries[1:5]} == {poisoned}
    assert poisoned < entries[5].lsn
    # And a restart's catch-up leaves them as they are.
    with _tenant_store(m.crash(), Clock(5), healthy(), FlakyNotifier(down=True)) as store:
        assert list(store.audit())[: len(entries)] == entries


def _failing_scenario(medium: MemoryMedium) -> None:
    notifier = FlakyNotifier(down=True)
    store = _store_on(medium, [cpu_high()], notifier)
    store.append(CPU, timestamp=1, value=1.0)  # fails: DeliveryFailing
    store.append(CPU, timestamp=2, value=0.1)  # fails again: no fact
    notifier.down = False
    store.deliver()  # Delivered, then DeliveryRestored


def test_a_crash_appending_a_delivery_fact_stops_the_store() -> None:
    # ADR 0024's sweep over every write, the facts' included: a failed
    # append raises (for_each_failure refuses a scenario that swallows it),
    # and the log holds a prefix of the uncrashed run's, each fact once or
    # not at all. A restart then takes delivery's state from the last fact:
    # with its notifier down it writes a DeliveryFailing only if none is
    # open, so the facts still alternate, and its problem is open exactly
    # when the last one is a DeliveryFailing.
    whole = MemoryMedium()
    _failing_scenario(whole)
    every = _logged(whole)
    assert [
        type(r.event) for r in every if isinstance(r.event, (DeliveryFailing, DeliveryRestored))
    ] == [
        DeliveryFailing,
        DeliveryRestored,
    ]

    def check(medium: MemoryMedium) -> None:
        kept = _logged(medium)
        assert kept == every[: len(kept)]
        medium = medium.crash()  # _logged killed it, as a crash would
        store = _store_on(medium, [cpu_high()], FlakyNotifier(down=True))
        facts = [
            type(e)
            for e in _problem_facts(medium)
            if isinstance(e, (DeliveryFailing, DeliveryRestored))
        ]
        assert facts == [DeliveryFailing, DeliveryRestored, DeliveryFailing][: len(facts)]
        assert [p.kind for p in store.problems()] == (
            ["delivery_failing"] if facts[-1:] == [DeliveryFailing] else []
        )

    # A new log's catalog (header, end), audit header and segment start
    # (header, snapshot, end): 6. Then the config, two samples,
    # DeliveryFailing, Delivered, DeliveryRestored: 6, plus the series'
    # catalog entry and the audit's 5 appends, one after each write that
    # had something to audit.
    assert for_each_failure(_failing_scenario, check) == 6 + 6 + 1 + 5
