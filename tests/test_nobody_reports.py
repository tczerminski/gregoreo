"""`ingest` sends nothing: what it decides is owed until somebody reports that it went out.

Nobody stands beside the stores of this module, so nothing is reported unless a test does
it. Such a store writes no fact of a delivery, however long it runs, and what it owes only
grows. The one it may write by itself is `DeliveryRestored`: when a problem of delivery is
open and nothing is owed any more, no report will ever close it.

Expected names come from the samples: a check fires, and resolves, at the LSN its append
returned.
"""

import dataclasses
import inspect
import pkgutil
from collections.abc import Callable
from pathlib import Path

import pytest

import gregoreo.ingest
from gregoreo.facts.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    ErrorValue,
    Labels,
    Receipt,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import (
    CheckQuarantinedEntry,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
)
from gregoreo.facts.domain.checks import Alert, Check
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.delivery import NotificationName, ReportedFailure
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_memory_store, open_store, open_store_over
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests.delivering import delivering, hand_on, report_all
from tests.faults import for_each_failure
from tests.medium_tools import segments, snapshot_of
from tests.restart_tools import Receiver
from tests.stores import copied, holds, memory_events, open_test_store
from tests.test_quarantine import Flaky
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
OK, FIRING = Alert.State.OK, Alert.State.FIRING
DOWN = ErrorValue("OSError", "no route to host")
AT = 7
DELIVERY_FACTS = (Delivered, DeliveryFailed, DeliveryRestored)
DELIVERY_ENTRIES = (DeliveredEntry, DeliveryFailedEntry, DeliveryRestoredEntry)


def host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def cpu() -> Check:
    return Check("cpu", CPU, 0.9, independent_by=["host"])


def named(group: str, lsn: int | None) -> NotificationName:
    """The name of what `cpu` decided for the host `group` at `lsn`."""
    assert lsn is not None
    return NotificationName("cpu", cpu().version, Labels.of({"host": group}), lsn)


def owed(store: TimeSeriesStore) -> list[NotificationName]:
    return [NotificationName.of(notification) for notification in store.owed]


def owed_by_the_audit(store: TimeSeriesStore) -> list[NotificationName]:
    """What a reader of `store`'s audit makes of it, as `deliver` will."""
    reader = Owed[AuditedNotification]()
    for entry in store.audit():
        audited(reader, entry, lambda told: told)
    return [name for name, _ in reader]


def delivery_facts(medium: MemoryMedium) -> list[object]:
    return [r.event for r in memory_events(copied(medium)) if isinstance(r.event, DELIVERY_FACTS)]


def fails(store: TimeSeriesStore, name: NotificationName) -> None:
    """Somebody could not send `name`: the problem of delivery opens."""
    assert store.report_delivery_failed([ReportedFailure(name, AT, DOWN)]) == []
    assert [problem.kind for problem in store.problems()] == ["delivery_failed"]


@pytest.fixture
def medium() -> MemoryMedium:
    return MemoryMedium()


# --- no way to give a store somebody to tell --------------------------------------------------


@pytest.mark.parametrize(
    ("opener", "takes"),
    [
        (TimeSeriesStore, ["log", "projections", "clock", "config_sha", "retention", "scrapers"]),
        (open_store, ["medium", "config", "clock", "projections"]),
        (
            open_memory_store,
            ["medium", "projections", "clock", "segment_size", "retention", "scrapers"],
        ),
        (open_store_over, ["log", "projections", "clock", "retention", "scrapers"]),
    ],
    ids=["TimeSeriesStore", "open_store", "open_memory_store", "open_store_over"],
)
def test_a_store_is_opened_with_nobody_to_tell(
    opener: Callable[..., object], takes: list[str]
) -> None:
    assert list(inspect.signature(opener).parameters) == takes


def test_no_module_of_ingest_knows_of_a_notifier() -> None:
    [root] = gregoreo.ingest.__path__
    sources = sorted(Path(root).rglob("*.py"))
    assert len(sources) > 20  # it looked where they are
    words = ("Notifier", "Refusing", "Silent")
    assert [
        (str(path.relative_to(root)), word)
        for path in sources
        for word in words
        if word in path.read_text(encoding="utf-8")
    ] == []
    modules = {info.name for info in pkgutil.walk_packages([root], "gregoreo.ingest.")}
    assert "gregoreo.ingest.application.store" in modules
    assert "gregoreo.ingest.application.delivery" not in modules


def test_a_store_has_no_command_that_delivers() -> None:
    public = [name for name in dir(TimeSeriesStore) if not name.startswith("_")]
    commands = {name for name in public if "deliver" in name}
    assert commands == {"report_delivered", "report_delivery_failed"}


# --- nothing is written of a delivery, and nothing is lost --------------------------------------


def test_a_store_nobody_reports_to_writes_no_fact_of_a_delivery(medium: MemoryMedium) -> None:
    # Alerts that fire and resolve, rolls, retention, drops of both kinds, a check removed
    # and back, and a restart after every few batches.
    clock, limits = Clock(1_000), Retention(ttl_ms=60)
    expected: list[NotificationName] = []
    firing: dict[str, bool] = {}

    def opened(*checks: Check) -> TimeSeriesStore:
        return open_test_store(medium, checks, clock=clock, retention=limits, segment_size=512)

    store = opened(cpu())
    for step in range(120):
        clock.now += 10
        batch = [(host(name), clock.now, float((step // 3 + i) % 2)) for i, name in enumerate("ab")]
        for (labels, _, value), lsn in zip(batch, store.append_batch(batch).lsns, strict=True):
            if firing.get(labels["host"], False) != (value > 0.9):
                firing[labels["host"]] = value > 0.9
                expected.append(named(labels["host"], lsn))
        assert owed(store) == expected
        assert store.problems() == ()
        if step % 10 == 9:
            store.close()
            medium = medium.crash()
            store = opened(cpu())
            assert owed(store) == expected == owed_by_the_audit(store)
    assert len(expected) > 70
    assert segments(medium)[0] != "wal/00000000000000000000.seg", "retention deleted nothing"
    store.close()
    medium = medium.crash()
    with opened() as store:  # the check goes: its closing alone is owed
        [closing] = owed(store)
        assert (closing.check, closing.group) == ("cpu", None)
    assert delivery_facts(medium) == []


def test_what_a_drop_closes_is_owed_when_the_call_that_dropped_returns(
    medium: MemoryMedium,
) -> None:
    # The roll of the last append runs retention, which drops the series: its alert closes
    # after the snapshot of the new segment, and is owed all the same, here and after a restart.
    clock = Clock(1_000)

    def opened() -> TimeSeriesStore:
        return open_test_store(
            medium, [cpu()], clock=clock, retention=Retention(ttl_ms=100), segment_size=64
        )

    with opened() as store:
        fired = store.append(host("a"), 1_000, 1.0)
        clock.now = 1_200
        store.append(host("b"), 1_200, 0.1)
        # One pass did all of it: the segment, the drop, and nothing after it.
        [drop] = [r.lsn for r in memory_events(copied(medium)) if holds(r, SeriesDropped)]
        assert owed(store) == [named("a", fired), named("a", drop)]
        assert [notification.lsn for notification in store.owed] == [fired, drop]
        newest = snapshot_of(medium, segments(medium)[-1])
        assert newest.lsn < drop
        assert [n.lsn for n in newest.owed] == [fired]
        live = owed(store)
        store.roll_and_retain()  # and nothing is left for another pass
        assert owed(store) == live
    medium = medium.crash()
    with opened() as store:
        assert owed(store) == live == owed_by_the_audit(store)


def test_a_drop_rolls_a_segment_it_filled_and_owes_what_it_closed(medium: MemoryMedium) -> None:
    # The one command besides a batch that ends in a roll: the snapshot is taken after the
    # drop, so it holds the closing too.
    with open_test_store(medium, [cpu()], clock=lambda: AT) as store:
        fired = store.append(host("a"), 1, 1.0)
        assert len(segments(medium)) == 1
    with open_test_store(medium := medium.crash(), [cpu()], clock=lambda: AT, segment_size=1) as (
        store
    ):
        assert len(segments(medium)) == 1  # a start never rolls
        store.drop_series({"host": "a"}, "gone")
        [drop] = [r.lsn for r in memory_events(copied(medium)) if holds(r, SeriesDropped)]
        assert owed(store) == [named("a", fired), named("a", drop)]
        assert len(segments(medium)) == 2
        assert [n.lsn for n in snapshot_of(medium, segments(medium)[-1]).owed] == [fired, drop]
        store.drop_series({"host": "nobody"}, "none")
        assert len(segments(medium)) == 2  # matching nothing writes nothing


def test_a_check_added_while_running_stays_owed_and_no_reader_of_the_audit_knows(
    medium: MemoryMedium,
) -> None:
    # No config lists it, so the audit has nothing of it, and `deliver` reads the audit
    # alone: nobody will be told. The store owes it until its next start.
    with open_test_store(medium, clock=lambda: AT) as store:
        store.subscribe(cpu())
        lsns = store.append_batch([(host("a"), 1, 1.0), (host("b"), 1, 1.0)]).lsns
        expected = [named("a", lsns[0]), named("b", lsns[1])]
        store.append(host("c"), 2, 0.1)
        store.roll_and_retain()
        assert owed(store) == expected
        assert owed_by_the_audit(store) == []
        assert store.status_view().owed == Owed.Summary(2, expected[0].lsn)
        assert store.problems() == ()
    with open_test_store(medium := medium.crash(), clock=lambda: AT) as store:
        assert store.owed == ()
    assert delivery_facts(medium) == []


# --- the problem closes when nothing is owed any more ---------------------------------------------


def _quarantined_at_its_first_sample() -> MemoryMedium:
    """A log with one alert owed, whose sending failed."""
    medium = MemoryMedium()
    with open_test_store(medium, [Flaky()], clock=lambda: AT) as store:
        store.append(CPU, 1, 1.0)
        [alert] = owed(store)
        fails(store, alert)
    return medium.crash()


def _start(medium: MemoryMedium, *, bad: bool) -> TimeSeriesStore:
    """A start of that log; `bad`: the check raises on replay, at the sample that fired."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Flaky, "bad", bad)
        return open_test_store(medium, [Flaky()], clock=lambda: AT)


def test_a_start_that_quarantines_the_last_alert_owed_closes_the_problem() -> None:
    # The check raises on replay at the sample it fired at, so the alert is not owed: nobody
    # will ever deliver it, and the outage would stay open at /status for good.
    medium = _quarantined_at_its_first_sample()
    with _start(copied(medium), bad=False) as store:  # a start by itself closes nothing
        assert len(store.owed) == 1
        assert [problem.kind for problem in store.problems()] == ["delivery_failed"]
    with _start(medium, bad=True) as store:
        assert store.owed == ()
        assert [problem.kind for problem in store.problems()] == ["check_quarantined"]
        told = [e for e in store.audit() if isinstance(e, DELIVERY_ENTRIES)]
        assert [type(e) for e in told] == [DeliveryFailedEntry, DeliveryRestoredEntry]
        quarantine, restored = list(store.audit())[-2:]
        assert isinstance(quarantine, CheckQuarantinedEntry)
        assert restored == DeliveryRestoredEntry(restored.lsn, DeliveryRestored(AT))
        assert quarantine.lsn < restored.lsn
    written = [r.event for r in memory_events(copied(medium))]
    assert [type(event) for event in written[-2:]] == [CheckQuarantined, DeliveryRestored]
    for bad in (True, False):  # once: no later start writes it again
        medium = medium.crash()
        with _start(medium, bad=bad) as store:
            assert (store.owed, len(store.problems())) == ((), 1)
        assert [r.event for r in memory_events(copied(medium))] == written


def test_a_crash_anywhere_in_such_a_start_leaves_the_next_one_to_close_it() -> None:
    prepared = _quarantined_at_its_first_sample()
    closed: list[bool] = []

    def scenario(medium: MemoryMedium) -> None:
        for name in prepared.names():
            medium.replace(name, prepared.content(name), base_of(name))
        _start(medium, bad=True).close()

    def check(medium: MemoryMedium) -> None:
        facts = [type(fact) for fact in delivery_facts(medium)]
        closed.append(DeliveryRestored in facts)
        for _ in range(2):
            with _start(medium, bad=True) as store:
                assert (store.owed, [p.kind for p in store.problems()]) == (
                    (),
                    ["check_quarantined"],
                )
            medium = medium.crash()
        assert [type(fact) for fact in delivery_facts(medium)] == [DeliveryFailed, DeliveryRestored]

    assert for_each_failure(scenario, check) >= 3  # the two facts, and the audit of them
    assert closed == sorted(closed)
    assert set(closed) == {False, True}


def test_a_live_quarantine_leaves_what_was_owed_before_it_and_the_problem_open(
    medium: MemoryMedium,
) -> None:
    # Only what the check decided from its failed sample on is dropped, and none of that was
    # owed yet. The alert of an earlier write is still to be told, so the outage is not over.
    with open_test_store(medium, [Flaky()], clock=lambda: AT) as store:
        store.append(CPU, 1, 1.0)
        [alert] = owed(store)
        fails(store, alert)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(Flaky, "bad", True)
            store.append(CPU, 2, 0.1)
        assert owed(store) == [alert]
        kinds = [problem.kind for problem in store.problems()]
        assert kinds == ["delivery_failed", "check_quarantined"]
        assert report_all(store) == [alert]
        assert [problem.kind for problem in store.problems()] == ["check_quarantined"]
    assert [type(fact) for fact in delivery_facts(medium)] == [
        DeliveryFailed,
        Delivered,
        DeliveryRestored,
    ]


def test_a_crash_between_a_delivery_and_the_end_of_the_outage_is_ended_by_the_next_start(
    medium: MemoryMedium,
) -> None:
    with open_test_store(medium, [cpu()], clock=lambda: AT) as store:
        name = named("a", store.append(host("a"), 1, 1.0))
        fails(store, name)
        medium.fail_after(2)
        with pytest.raises(SimulatedCrash):
            report_all(store)
    medium = medium.crash()
    assert [type(fact) for fact in delivery_facts(medium)] == [DeliveryFailed, Delivered]
    for _ in range(2):
        with open_test_store(medium, [cpu()], clock=lambda: AT) as store:
            assert (store.owed, store.problems()) == ((), ())
        assert [type(fact) for fact in delivery_facts(medium)] == [
            DeliveryFailed,
            Delivered,
            DeliveryRestored,
        ]
        medium = medium.crash()


def test_a_removed_check_s_closing_keeps_the_problem_open(medium: MemoryMedium) -> None:
    # Its alert is superseded, but by a notification that is owed itself.
    with open_test_store(medium, [cpu()], clock=lambda: AT) as store:
        fails(store, named("a", store.append(host("a"), 1, 1.0)))
    with open_test_store(medium := medium.crash(), clock=lambda: AT) as store:
        [closing] = owed(store)
        assert closing.group is None
        assert [problem.kind for problem in store.problems()] == ["delivery_failed"]
    with open_test_store(medium := medium.crash(), clock=lambda: AT) as store:
        assert [problem.kind for problem in store.problems()] == ["delivery_failed"]
        assert report_all(store) == [closing]
        assert (store.owed, store.problems()) == ((), ())


# --- what it costs ----------------------------------------------------------------------------------


# One owed alert in a snapshot, from the layout (gregoreo/facts/docs/formats.md): KIND, CHECK,
# VERSION, the group {host}, the states and the cause, LSN, time, series, a flag and the value,
# then the labels {__name__, host} of the series. A host's name here is five bytes.
_HOST = 2 + 4 + 2 + 5
OWED_BYTES = 1 + (2 + 3) + (2 + 16) + (4 + _HOST) + (3 + 8 + 8 + 8 + 1 + 8) + (4 + 15 + _HOST)


def test_every_snapshot_holds_all_that_is_owed_and_grows_by_its_bytes(
    medium: MemoryMedium,
) -> None:
    # 1,000 alerts nobody reports, and three rolls after them. A segment begins with a snapshot,
    # so what is owed is written again at each roll until somebody says that it went out.
    size = 1 << 20

    def opened(segment_size: int = size) -> TimeSeriesStore:
        return open_test_store(medium, [cpu()], clock=lambda: AT, segment_size=segment_size)

    hosts = [f"h{i:04}" for i in range(1_000)]
    with opened() as store:
        lsns = store.append_batch([(host(name), 1, 1.0) for name in hosts]).lsns
    expected = [named(name, lsn) for name, lsn in zip(hosts, lsns, strict=True)]
    for time in (2, 3, 4):  # full at once, so each batch rolls
        medium = medium.crash()
        with opened(segment_size=1) as store:
            store.append(host("quiet"), time, 0.1)
            assert owed(store) == expected
    taken = [snapshot_of(medium, name) for name in segments(medium)[1:]]
    assert len(taken) == 3
    for snapshot in taken:
        assert [NotificationName.of(notification) for notification in snapshot.owed] == expected
        whole = sum(map(len, snapshot_codec.encode(snapshot)))
        without = sum(map(len, snapshot_codec.encode(dataclasses.replace(snapshot, owed=()))))
        assert whole - without == 1_000 * OWED_BYTES
        print(f"\n1,000 owed: {whole} B of snapshot, {whole - without} B of them for what is owed")
    # Reported, they are in no later snapshot.
    with opened(segment_size=1) as store:
        assert report_all(store) == expected
        store.append(host("quiet"), 5, 0.1)
    assert snapshot_of(medium, segments(medium)[-1]).owed == ()


def _quiet_batches(
    medium: MemoryMedium, retention: Retention | None, *, restarted: bool
) -> tuple[list[int], MemoryMedium]:
    """120 batches of ten samples that decide nothing, to segments of 8 KiB; `restarted`: with
    a restart before each. Which of the batches ended in a roll, and the log after them."""

    def opened() -> TimeSeriesStore:
        return open_test_store(
            medium, [cpu()], clock=lambda: AT, segment_size=_SEGMENT, retention=retention
        )

    rolls = []
    store = opened()
    for number in range(120):
        if restarted:
            store.close()
            medium = medium.crash()
            store = opened()
        newest = segments(medium)[-1]
        store.append_batch([(host(f"q{i}"), 10 + number, 0.1) for i in range(10)])
        if segments(medium)[-1] != newest:
            rolls.append(number)
    store.close()
    return rolls, medium


_SEGMENT = 8_192


def _owing(alerts: int) -> MemoryMedium:
    """A log whose newest segment has just begun, with `alerts` of 1,000 series owed."""
    medium = MemoryMedium()
    with open_test_store(medium, [cpu()], clock=lambda: AT, segment_size=1) as store:
        batch = [(host(f"h{i:04}"), 1, 1.0 if i < alerts else 0.1) for i in range(1_000)]
        store.append_batch(batch)
        assert len(store.owed) == alerts
        assert len(segments(medium)) == 2
    return medium.crash()


@pytest.mark.parametrize("restarted", [False, True], ids=["live", "restarted"])
def test_a_log_rolls_as_often_with_far_more_owed_than_a_segment_holds(*, restarted: bool) -> None:
    # A segment is full by its events. Were its snapshot counted, one that owes more than a
    # segment holds would be full as it begins, and every batch would write all of it again.
    rolls, _ = _quiet_batches(_owing(0), None, restarted=restarted)
    with_owed, medium = _quiet_batches(_owing(1_000), None, restarted=restarted)
    assert with_owed == rolls
    assert 3 <= len(rolls) < 20
    newest = snapshot_of(medium, segments(medium)[-1])
    assert len(newest.owed) == 1_000
    assert 1_000 * OWED_BYTES > 10 * _SEGMENT


@pytest.mark.parametrize("restarted", [False, True], ids=["live", "restarted"])
def test_a_disk_limit_counts_the_snapshots_so_what_is_owed_leaves_fewer_segments(
    *,
    restarted: bool,
) -> None:
    # The limit is on the bytes of whole files, and each begins with all that is owed. A limit
    # the log just fits in with nothing owed forces older segments out with 1,000 owed,
    # though they hold no more samples.
    _, unlimited = _quiet_batches(_owing(0), None, restarted=False)
    limit = sum(unlimited.size(name) for name in unlimited.names())
    retention = Retention(ttl_ms=1 << 40, max_disk_bytes=limit)
    rolls, light = _quiet_batches(_owing(0), retention, restarted=restarted)
    with_owed, heavy = _quiet_batches(_owing(1_000), retention, restarted=restarted)
    assert segments(light) == segments(unlimited)
    assert len(rolls) >= 3
    assert len(with_owed) == len(rolls)
    assert (len(segments(light)), len(segments(heavy))) == (5, 1)
    with open_test_store(heavy.crash(), [cpu()], clock=lambda: AT) as store:
        assert len(store.owed) == 1_000  # the segments are gone, what is owed is not


# --- whoever delivers, in the tests (tests/delivering.py) -------------------------------------------


def test_report_all_reports_everything_owed_once(medium: MemoryMedium) -> None:
    told = Receipt("alice", "slack", "#oncall")
    with open_test_store(medium, [cpu()]) as store:
        assert report_all(store) == []
        lsns = store.append_batch([(host("a"), 1, 1.0), (host("b"), 1, 1.0)]).lsns
        names = [named("a", lsns[0]), named("b", lsns[1])]
        assert report_all(store, [told], at=5) == names
        assert (store.owed, report_all(store)) == ((), [])
    [fact] = delivery_facts(medium)
    assert isinstance(fact, Delivered)
    assert [(one.name, one.state, one.at, one.receipts) for one in fact.deliveries] == [
        (name, FIRING, 5, (told,)) for name in names
    ]


def test_a_turn_reports_what_went_out_and_then_the_first_failure(medium: MemoryMedium) -> None:
    receiver = Receiver(fail_on=(2,))
    with open_test_store(medium, [cpu()]) as store:
        lsns = store.append_batch([(host(name), 1, 1.0) for name in "abc"]).lsns
        a, b, c = (named(name, lsn) for name, lsn in zip("abc", lsns, strict=True))
        hand_on(store, receiver, lambda: 9)
        assert owed(store) == [b, c]  # c would have gone out, and waits: the order is kept
        assert receiver.calls == 2
        hand_on(store, receiver, lambda: 10)
        assert (store.owed, store.problems()) == ((), ())
    first, failure, second, restored = delivery_facts(medium)
    assert isinstance(first, Delivered)
    assert isinstance(second, Delivered)
    assert [(one.name, one.at) for one in first.deliveries] == [(a, 9)]
    assert isinstance(failure, DeliveryFailed)
    assert (failure.lsn, failure.at) == (b.lsn, 9)
    assert [(one.name, one.at) for one in second.deliveries] == [(b, 10), (c, 10)]
    assert isinstance(restored, DeliveryRestored)


def test_a_store_beside_a_process_that_delivers_takes_a_turn_after_each_command_that_wrote(
    medium: MemoryMedium,
) -> None:
    receiver = Receiver()
    with open_test_store(medium, [cpu()]) as store:
        store.append(host("a"), 1, 1.0)
    with delivering(open_test_store(medium := medium.crash(), [cpu()]), receiver) as store:
        assert len(receiver.sent) == 1  # at once
        store.append(host("b"), 1, 1.0)
        assert len(receiver.sent) == 2
        store.drop_series({"host": "b"}, "gone")
        assert len(receiver.sent) == 3
        receiver.down = True
        store.append(host("a"), 2, 0.1)
        assert (len(receiver.sent), receiver.calls) == (3, 4)
        store.append(host("a"), 2, 0.1)  # a duplicate wrote nothing
        store.drop_series({"host": "nobody"}, "none")
        assert receiver.calls == 4
        receiver.down = False
        store.roll_and_retain()
        assert (len(receiver.sent), store.owed) == (4, ())


def test_a_config_is_no_fact_of_a_delivery(medium: MemoryMedium) -> None:
    # The guard of `delivery_facts` above: the log it reads is not empty.
    open_test_store(medium, [cpu()]).close()
    facts = [type(r.event) for r in memory_events(copied(medium))]
    assert facts == [CheckDefined, ConfigApplied]
