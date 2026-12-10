import math

import pytest

from gregoreo import open_store
from gregoreo.domain import Labels, SeriesId
from gregoreo.domain.checks import AlertTransition, CheckState, NOfMCheck, ThresholdCheck
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.wal import WriteAheadLog

OK, PENDING, FIRING = CheckState.OK, CheckState.PENDING, CheckState.FIRING
CPU = {"__name__": "cpu"}


class RecordingNotifier:
    def __init__(self) -> None:
        self.sent: list[AlertTransition] = []

    def notify(self, transition: AlertTransition) -> tuple[()]:
        self.sent.append(transition)
        return ()


def make_checks():
    # One alert per host (docs/adr/0028), so each host's decisions are heard.
    return [
        ThresholdCheck("cpu_high", CPU, threshold=0.9, for_duration=30, independent_by=["host"]),
        NOfMCheck("cpu_flapping", CPU, threshold=0.9, n=2, m=3, independent_by=["host"]),
    ]


def write_history(store) -> None:
    values = [0.5, 0.95, 0.97, 0.99, 0.2, 0.95]
    for host in ("a", "b"):
        for i, value in enumerate(values):
            store.append({"__name__": "cpu", "host": host}, timestamp=i * 10, value=value)


@pytest.fixture
def path(tmp_path):
    return tmp_path / "wal.bin"


def test_live_append_notifies_with_the_lsn_of_the_sample(path):
    notifier = RecordingNotifier()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    with open_store(path, projections=[check], notifier=notifier) as store:
        store.append(CPU, timestamp=1, value=0.5)
        assert notifier.sent == []
        lsn = store.append(CPU, timestamp=2, value=1.0)

    [transition] = notifier.sent
    assert (transition.check, transition.to_state, transition.lsn) == ("cpu_high", FIRING, lsn)


def test_restart_reproduces_check_state_and_sends_nothing(path):
    live_checks, live_notifier = make_checks(), RecordingNotifier()
    with open_store(path, projections=live_checks, notifier=live_notifier) as store:
        write_history(store)
    assert live_notifier.sent  # the history did produce decisions

    rebuilt_checks, restart_notifier = make_checks(), RecordingNotifier()
    with open_store(path, projections=rebuilt_checks, notifier=restart_notifier) as store:
        for live, rebuilt in zip(live_checks, rebuilt_checks, strict=True):
            assert rebuilt.states() == live.states()
        # A live sample that changes nothing must not flush decisions from recovery.
        store.append({"__name__": "cpu", "host": "a"}, timestamp=60, value=0.95)

    assert restart_notifier.sent == []


def test_every_transition_can_be_replayed_from_its_lsn(path):
    notifier = RecordingNotifier()
    with open_store(path, projections=make_checks(), notifier=notifier) as store:
        write_history(store)
    assert len(notifier.sent) >= 2  # cpu_flapping, once per host

    log = WalEventLog(WriteAheadLog(path))
    try:
        list(log.recover()[1])
        for transition in notifier.sent:
            fresh = {c.name: c for c in make_checks()}[transition.check]
            for entry in log.read():
                if entry.lsn > transition.lsn:
                    break
                fresh.apply(entry)
            # The last decision made from the log up to that LSN is this one.
            assert fresh.drain()[-1] == transition
    finally:
        log.close()


def test_subscribe_warms_up_from_history_without_notifying(path):
    notifier = RecordingNotifier()
    with open_store(path, notifier=notifier) as store:
        write_history(store)  # no checks yet
        late = ThresholdCheck("cpu_high", CPU, threshold=0.9, for_duration=30)
        store.subscribe(late)
        assert notifier.sent == []
        # Warmed up: the last sample (0.95 at t=50) left both hosts pending.
        assert {s.state for s in late.states().values()} == {PENDING}

        store.append({"__name__": "cpu", "host": "a"}, timestamp=80, value=0.95)

    # Host a's series fired, opening the check's one alert.
    [transition] = notifier.sent
    assert (transition.series_id, transition.from_state, transition.to_state) == (
        SeriesId(1),
        OK,
        FIRING,
    )


def test_store_without_notifier_still_drains_checks(path):
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    with open_store(path, projections=[check]) as store:
        store.append(CPU, timestamp=1, value=1.0)
    assert check.drain() == []


def test_restart_reproduces_debounce_resolve_and_gap_state(path):
    def checks():
        return [
            ThresholdCheck(
                "cpu_high",
                CPU,
                threshold=0.9,
                for_duration=30,
                resolve_for=20,
                max_gap=60,
                independent_by=["host"],
            )
        ]

    # Breach, gap, fire, short dip, long dip with a gap in it, breach again.
    history = [
        (0, 1.0),
        (100, 1.0),
        (130, 1.0),
        (140, 0.1),
        (150, 1.0),
        (160, 0.1),
        (250, 0.1),
        (260, 0.1),
        (270, 0.1),
        (300, 1.0),
    ]
    live, notifier = checks(), RecordingNotifier()
    with open_store(path, projections=live, notifier=notifier) as store:
        for host in ("a", "b"):
            for ts, value in history:
                store.append({"__name__": "cpu", "host": host}, timestamp=ts, value=value)
    # Host a. Without the gap rule it would fire at 100 and resolve at 250.
    # (Pending at 0 and at 300 opens no alert.)
    assert [(t.from_state, t.to_state, t.timestamp) for t in notifier.sent[:2]] == [
        (OK, FIRING, 130),
        (FIRING, OK, 270),
    ]
    assert live[0].state(SeriesId(1)).state is PENDING  # at 300, kept across the restart

    rebuilt, restart_notifier = checks(), RecordingNotifier()
    with open_store(path, projections=rebuilt, notifier=restart_notifier):
        pass
    assert rebuilt[0].states() == live[0].states()
    assert restart_notifier.sent == []


def test_subscribed_check_and_plain_projection_both_work(path):
    class Counter:  # a projection without drain
        def __init__(self) -> None:
            self.samples = 0

        def apply(self, entry) -> None:
            self.samples += type(entry.event).__name__ == "SampleAppended"

    notifier = RecordingNotifier()
    with open_store(path, notifier=notifier) as store:
        store.append(CPU, timestamp=1, value=0.5)
        counter, check = Counter(), ThresholdCheck("cpu_high", CPU, threshold=0.9)
        store.subscribe(counter)
        store.subscribe(check)
        lsn = store.append(CPU, timestamp=2, value=1.0)

    assert counter.samples == 2
    assert [(t.check, t.to_state, t.lsn) for t in notifier.sent] == [("cpu_high", FIRING, lsn)]


def test_registry_still_stores_nan_samples(path):
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    with open_store(path, projections=[check]) as store:
        store.append(CPU, timestamp=1, value=math.nan)
        [sample] = store._registry.get(Labels.of(CPU)).samples
        assert math.isnan(sample.value)
    assert check.state(SeriesId(1)).last_seen is None  # the check saw no data


def test_duplicate_check_names_are_rejected(path):
    def check():
        return ThresholdCheck("cpu_high", CPU, threshold=0.9)

    with pytest.raises(ValueError, match="cpu_high"):
        open_store(path, projections=[check(), check()])

    with (
        open_store(path, projections=[check()]) as store,
        pytest.raises(ValueError, match="cpu_high"),
    ):
        store.subscribe(check())
