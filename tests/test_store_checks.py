import pytest

from gregoreo import open_store
from gregoreo.domain import SeriesId
from gregoreo.domain.checks import CheckState, NOfMCheck, ThresholdCheck, Transition
from gregoreo.infrastructure.event_log import WalEventLog
from gregoreo.infrastructure.wal import WriteAheadLog

OK, PENDING, FIRING = CheckState.OK, CheckState.PENDING, CheckState.FIRING
CPU = {"__name__": "cpu"}


class RecordingNotifier:
    def __init__(self) -> None:
        self.sent: list[Transition] = []

    def notify(self, transition: Transition) -> None:
        self.sent.append(transition)


def make_checks():
    return [
        ThresholdCheck("cpu_high", CPU, threshold=0.9, for_duration=30),
        NOfMCheck("cpu_flapping", CPU, threshold=0.9, n=2, m=3),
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
        for live, rebuilt in zip(live_checks, rebuilt_checks):
            assert rebuilt.states() == live.states()
        # A live sample that changes nothing must not flush decisions from recovery.
        store.append({"__name__": "cpu", "host": "a"}, timestamp=60, value=0.95)

    assert restart_notifier.sent == []


def test_every_transition_can_be_replayed_from_its_lsn(path):
    notifier = RecordingNotifier()
    with open_store(path, projections=make_checks(), notifier=notifier) as store:
        write_history(store)
    assert len(notifier.sent) > 2

    log = WalEventLog(WriteAheadLog(path))
    try:
        list(log.recover())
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

    [transition] = notifier.sent
    assert (transition.series_id, transition.from_state, transition.to_state) == (
        SeriesId(1), PENDING, FIRING,
    )


def test_store_without_notifier_still_drains_checks(path):
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    with open_store(path, projections=[check]) as store:
        store.append(CPU, timestamp=1, value=1.0)
    assert check.drain() == []
