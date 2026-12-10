import logging

import pytest

from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain import Delivered, Delivery, Labels, Receipt, SampleAppended
from gregoreo.domain.checks import AlertTransition, CheckState, ThresholdCheck
from gregoreo.infrastructure.event_log import RecordType, WalEventLog
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.wal import WriteAheadLog

FIRING = CheckState.FIRING
CPU = {"__name__": "cpu"}
ONCALL = Receipt("alice", "slack", "#oncall")


class FlakyNotifier:
    """Records deliveries; fails while `down` is set, or on the given call numbers."""

    def __init__(self, down: bool = False, fail_on_calls: tuple[int, ...] = ()) -> None:
        self.down = down
        self.fail_on_calls = set(fail_on_calls)
        self.calls = 0
        self.sent: list[AlertTransition] = []

    def notify(self, transition: AlertTransition) -> list[Receipt]:
        self.calls += 1
        if self.down or self.calls in self.fail_on_calls:
            raise RuntimeError("notifier is down")
        self.sent.append(transition)
        return [ONCALL]


def cpu_high() -> ThresholdCheck:
    return ThresholdCheck("cpu_high", CPU, threshold=0.9)


@pytest.fixture
def path(tmp_path):
    return tmp_path / "wal.bin"


def records(path) -> list:
    log = WalEventLog(WriteAheadLog(path))
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def delivered_up_to(path) -> int | None:
    """The position the Delivered records in the log give (the highest), if any."""
    marks = [r.event.up_to for r in records(path) if isinstance(r.event, Delivered)]
    return max(marks) if marks and max(marks) >= 0 else None


def deliveries(path) -> list[Delivery]:
    return [d for r in records(path) if isinstance(r.event, Delivered) for d in r.event.deliveries]


def test_transition_lost_to_a_crash_is_delivered_after_restart(path):
    down = FlakyNotifier(down=True)
    with open_store(path, projections=[cpu_high()], notifier=down) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)  # durable, notify fails
    # ...and the process dies here without ever delivering it.
    assert down.sent == []

    up = FlakyNotifier()
    with open_store(path, projections=[cpu_high()], notifier=up):
        pass
    assert [(t.check, t.to_state, t.lsn) for t in up.sent] == [("cpu_high", FIRING, lsn)]


def test_delivered_transition_is_not_sent_again_after_restart(path):
    first = FlakyNotifier()
    with open_store(path, projections=[cpu_high()], notifier=first) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
    assert [t.lsn for t in first.sent] == [lsn]
    assert delivered_up_to(path) == lsn

    second = FlakyNotifier()
    with open_store(path, projections=[cpu_high()], notifier=second):
        pass
    assert second.sent == []


def test_failing_notifier_does_not_fail_append_and_delivery_is_retried(path, caplog):
    notifier = FlakyNotifier(down=True)
    with open_store(path, projections=[cpu_high()], notifier=notifier) as store:
        with caplog.at_level(logging.ERROR):
            fired = store.append(CPU, timestamp=1, value=1.0)  # must not raise
        assert notifier.sent == []
        assert [t.lsn for t in store.pending] == [fired]
        assert "notifier is down" in caplog.text

        notifier.down = False
        store.deliver()  # explicit retry
        assert [t.lsn for t in notifier.sent] == [fired]

        notifier.down = True
        resolved = store.append(CPU, timestamp=2, value=0.1)
        notifier.down = False
        store.append(CPU, timestamp=3, value=0.1)  # the next append delivers the backlog
        assert [t.lsn for t in notifier.sent] == [fired, resolved]


def test_delivery_position_waits_until_every_transition_of_an_lsn_is_delivered(path):
    def checks():
        return [
            ThresholdCheck("cpu_high", CPU, threshold=0.9),
            ThresholdCheck("cpu_very_high", CPU, threshold=0.95),
        ]

    notifier = FlakyNotifier(fail_on_calls=(2,))  # the second check's transition fails
    with open_store(path, projections=checks(), notifier=notifier) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
    assert [t.check for t in notifier.sent] == ["cpu_high"]
    assert delivered_up_to(path) is None  # cpu_very_high at this LSN is still owed
    # ...but cpu_high's notification did go out, and that fact is in the log.
    assert [(d.check, d.lsn) for d in deliveries(path)] == [("cpu_high", lsn)]

    retry = FlakyNotifier()
    with open_store(path, projections=checks(), notifier=retry):
        pass
    # At least once: cpu_high is delivered again, cpu_very_high for the first time.
    assert [(t.check, t.lsn) for t in retry.sent] == [("cpu_high", lsn), ("cpu_very_high", lsn)]
    assert delivered_up_to(path) == lsn


def test_a_notifier_that_never_worked_loses_nothing_across_restarts(path):
    with open_store(path, projections=[cpu_high()], notifier=FlakyNotifier(down=True)) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
    with open_store(path, projections=[cpu_high()], notifier=FlakyNotifier(down=True)):
        pass

    up = FlakyNotifier()
    with open_store(path, projections=[cpu_high()], notifier=up):
        pass
    assert [t.lsn for t in up.sent] == [lsn]


class Everything:
    """A projection that records every event it is given."""

    def __init__(self) -> None:
        self.events: list = []

    def apply(self, entry) -> None:
        self.events.append(entry.event)


def test_projections_see_delivered_live_on_replay_and_on_warm_up(path):
    live = Everything()
    with open_store(path, projections=[live, cpu_high()], notifier=FlakyNotifier()) as store:
        store.append(CPU, timestamp=1, value=1.0)
        late = Everything()
        store.subscribe(late)

    replayed = Everything()
    # With the same check: without it, the restart would close its alert (docs/adr/0026).
    with open_store(path, projections=[replayed, cpu_high()], notifier=FlakyNotifier()):
        pass
    for seen in (live.events, late.events, replayed.events):
        assert [e for e in seen if isinstance(e, Delivered)] == [
            e for e in live.events if isinstance(e, Delivered)
        ]
        assert any(isinstance(e, Delivered) for e in seen)


def test_delivered_records_what_to_whom_how_where_and_when(path):
    class TwoWays:
        def notify(self, transition):
            return [
                Receipt("alice", "slack", "#oncall", reference="msg-1"),
                Receipt("bob", "pager", "+48 600 000 000"),
            ]

    with open_store(path, [cpu_high()], TwoWays(), clock=lambda: 1_700_000_000_123) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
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


def test_sent_to_nobody_still_moves_the_position(path):
    class Nobody:
        def notify(self, transition):
            return []

    with open_store(path, [cpu_high()], Nobody()) as store:
        lsn = store.append(CPU, timestamp=1, value=1.0)
    assert deliveries(path) == []
    assert delivered_up_to(path) == lsn


def test_a_round_too_big_for_one_record_is_split_and_only_the_last_part_moves_it(path):
    # 2,000 alerts (one per host) fire in one batch: about 70 bytes per
    # delivery, so the round needs more than one 64 KiB record.
    def per_host():
        return ThresholdCheck("cpu_high", CPU, threshold=0.9, independent_by=["host"])

    with open_store(path, [per_host()], FlakyNotifier()) as store:
        result = store.append_batch(
            [({"__name__": "cpu", "host": f"h{i}"}, 1, 1.0) for i in range(2000)]
        )
    parts = [r.event for r in records(path) if isinstance(r.event, Delivered)]
    assert len(parts) > 1
    assert [p.up_to for p in parts[:-1]] == [-1] * (len(parts) - 1)
    assert parts[-1].up_to == result.lsns[-1]
    assert len(deliveries(path)) == 2000

    again = FlakyNotifier()
    with open_store(path, [per_host()], again):
        pass
    assert again.sent == []


def _memory_store(medium, projections=(), notifier=None) -> TimeSeriesStore:
    f = medium.open("log")
    return TimeSeriesStore(WalEventLog(f), projections, notifier)


def test_a_round_with_no_receipts_and_no_progress_writes_nothing():
    # Two checks fire on one sample. The first goes out to nobody (no
    # receipts), the second fails: the position can't pass their shared LSN
    # and there is no fact to record, so the round leaves no record.
    class SilentThenDown:
        def __init__(self) -> None:
            self.calls = 0

        def notify(self, transition):
            self.calls += 1
            if self.calls > 1:
                raise RuntimeError("notifier is down")
            return []

    medium = MemoryMedium()
    checks = [cpu_high(), ThresholdCheck("cpu_very_high", CPU, threshold=0.95)]
    store = _memory_store(medium, checks, SilentThenDown())
    fired = store.append(CPU, timestamp=1, value=1.0)
    assert [t.lsn for t in store.pending] == [fired]
    rtypes = [rtype for _, rtype, _ in medium.crash().open("log").recover()]
    assert rtypes == [RecordType.CONFIG_APPLIED, RecordType.EVENTS]  # the config, the sample


def test_delivery_rounds_go_to_plain_projections_not_to_observers():
    # A round is about alerts, not series (docs/adr/0028): an Observer, which
    # says which series it wants, gets none, live or warming up; a plain
    # projection gets every one.
    class Watching:
        """An observer of one metric that records every event it is given."""

        def __init__(self, metric: str) -> None:
            self.metric = metric
            self.events: list = []

        def observes(self, labels) -> bool:
            return dict(labels.pairs)["__name__"] == self.metric

        def apply(self, entry) -> None:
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
