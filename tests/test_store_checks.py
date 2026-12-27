import math
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import SampleAppended, SeriesId
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Check,
    Duration,
    Notification,
    Samples,
    SeriesPhase,
)
from gregoreo.facts.domain.events import DomainEvent, Recorded
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import SegmentInfo
from gregoreo.ingest import open_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.log_tools import compact
from tests.medium_tools import files
from tests.stores import disk_events, log_of, open_disk_store, open_memory_store, open_test_store
from tests.test_quarantine import copy_of

OK, FIRING = Alert.State.OK, Alert.State.FIRING
PENDING = SeriesPhase.PENDING  # a series' phase: an alert is never pending
CPU = {"__name__": "cpu"}


class RecordingReceiver:
    def __init__(self) -> None:
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> tuple[()]:
        self.sent.append(notification)
        return ()

    @property
    def transitions(self) -> list[AlertTransition]:
        """What was sent, asserting each is an alert's transition: a test that
        reads them removes no check, so no closing of a removed one is sent."""
        found = [n for n in self.sent if isinstance(n, AlertTransition)]
        assert len(found) == len(self.sent), self.sent
        return found


def make_checks() -> list[Check]:
    # One alert per host (docs/adr/0028), so each host's decisions are heard.
    return [
        Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30), independent_by=["host"]),
        Check("cpu_flapping", CPU, threshold=0.9, debounce=Samples(3), independent_by=["host"]),
    ]


def write_history(store: TimeSeriesStore) -> None:
    values = [0.5, 0.95, 0.97, 0.99, 0.2, 0.95]
    for host in ("a", "b"):
        for i, value in enumerate(values):
            store.append({"__name__": "cpu", "host": host}, timestamp=i * 10, value=value)


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "data"


def test_live_append_notifies_with_the_lsn_of_the_sample(path: Path) -> None:
    receiver = RecordingReceiver()
    check = Check("cpu_high", CPU, threshold=0.9)
    with open_disk_store(path, projections=[check], receiver=receiver) as store:
        store.append(CPU, timestamp=1, value=0.5)
        assert receiver.transitions == []
        lsn = store.append(CPU, timestamp=2, value=1.0)

    [transition] = receiver.transitions
    assert (transition.check, transition.to_state, transition.lsn) == ("cpu_high", FIRING, lsn)


def test_restart_reproduces_check_state_and_sends_nothing(path: Path) -> None:
    live_checks, live_receiver = make_checks(), RecordingReceiver()
    with open_disk_store(path, projections=live_checks, receiver=live_receiver) as store:
        write_history(store)
    assert live_receiver.transitions  # the history did produce decisions

    rebuilt_checks, restart_receiver = make_checks(), RecordingReceiver()
    with open_disk_store(path, projections=rebuilt_checks, receiver=restart_receiver) as store:
        for live, rebuilt in zip(live_checks, rebuilt_checks, strict=True):
            assert rebuilt.states() == live.states()
        # A live sample that changes nothing must not flush decisions from recovery.
        store.append({"__name__": "cpu", "host": "a"}, timestamp=60, value=0.95)

    assert restart_receiver.transitions == []


def test_every_transition_can_be_replayed_from_its_lsn(path: Path) -> None:
    receiver = RecordingReceiver()
    with open_disk_store(path, projections=make_checks(), receiver=receiver) as store:
        write_history(store)
    # cpu_flapping fires and resolves for each host; cpu_high's 30 ms is
    # never held (10 ms apart, 3 samples above), so it sends nothing.
    assert len(receiver.transitions) >= 2

    entries = disk_events(path)
    for transition in receiver.transitions:
        fresh = {c.name: c for c in make_checks()}[transition.check]
        for entry in entries:
            if entry.lsn > transition.lsn:
                break
            fresh.apply(entry)
        # The last decision made from the log up to that LSN is this one.
        assert fresh.drain()[-1] == transition


def test_a_store_nobody_reports_to_still_drains_checks(path: Path) -> None:
    check = Check("cpu_high", CPU, threshold=0.9)
    with open_disk_store(path, projections=[check]) as store:
        fired = store.append(CPU, timestamp=1, value=1.0)
        assert [(n.check, n.lsn) for n in store.owed] == [("cpu_high", fired)]
    assert check.drain() == []


def test_restart_reproduces_debounce_resolve_and_gap_state(path: Path) -> None:
    def checks() -> list[Check]:
        return [
            Check(
                "cpu_high",
                CPU,
                threshold=0.9,
                debounce=Duration(30),
                resolve_debounce=Duration(20),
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
    live, receiver = checks(), RecordingReceiver()
    with open_disk_store(path, projections=live, receiver=receiver) as store:
        for host in ("a", "b"):
            for ts, value in history:
                store.append({"__name__": "cpu", "host": host}, timestamp=ts, value=value)
    # Host a. Without the gap rule it would fire at 100 and resolve at 250.
    # (Pending at 0 and at 300 opens no alert.)
    assert [(t.from_state, t.to_state, t.timestamp) for t in receiver.transitions[:2]] == [
        (OK, FIRING, 130),
        (FIRING, OK, 270),
    ]
    state = live[0].state(SeriesId(1))
    assert state is not None
    assert state.phase is PENDING  # at 300, kept across the restart

    rebuilt, restart_receiver = checks(), RecordingReceiver()
    with open_disk_store(path, projections=rebuilt, receiver=restart_receiver):
        pass
    assert rebuilt[0].states() == live[0].states()
    assert restart_receiver.transitions == []


def test_a_check_and_a_plain_projection_added_while_running_both_work(path: Path) -> None:
    class Counter:  # a projection without drain
        def __init__(self) -> None:
            self.samples = 0

        def apply(self, entry: Recorded) -> None:
            self.samples += type(entry.event).__name__ == "SampleAppended"

    receiver = RecordingReceiver()
    with open_disk_store(path, [Check("cpu_high", CPU, 0.9)], receiver) as store:
        store.append(CPU, timestamp=1, value=0.5)
        counter = Counter()
        store.subscribe(counter)
        lsn = store.append(CPU, timestamp=2, value=1.0)

    assert counter.samples == 2
    assert [(t.check, t.to_state, t.lsn) for t in receiver.transitions] == [
        ("cpu_high", FIRING, lsn)
    ]


def test_registry_still_stores_nan_samples(path: Path) -> None:
    check = Check("cpu_high", CPU, threshold=0.9)
    with open_disk_store(path, projections=[check]) as store:
        store.append(CPU, timestamp=1, value=math.nan)
        [(_, _, sample)] = store.held(CPU)
        assert math.isnan(sample.value)
    state = check.state(SeriesId(1))
    assert state is not None
    assert state.last_seen is None


def test_a_config_with_two_checks_of_one_name_is_refused_and_writes_nothing() -> None:
    """A name is a key of what is to be in force: of two, one would be lost unsaid."""
    twice = [Check(name, CPU, at) for name in ("disk", "cpu_high") for at in (0.9, 0.8)]
    config = Config(Retention(1_000), 1 << 20, (Check("mem", CPU, 0.9), *twice))
    medium = MemoryMedium()
    with pytest.raises(ValueError, match=r"names: cpu_high, disk$"):
        open_store(medium, config)
    assert files(medium) == {}


# What a start replays is the hot tail (docs/adr/0040, "The hot tail": by position):
# the samples of the last two segments only, from `hot_tail_start()`, the newest
# closed segment's start. A plain projection warms up from it, added late or at a
# start. A check gets what was written after its definition: of what is older than
# the hot tail, by its section of a snapshot.

HOST_A = {"__name__": "cpu", "host": "a"}
_SEGMENT = 160  # bytes of events per segment: four samples each
_NO_ROLL = 64 << 20


class SeenCheck(Check):
    """A threshold check that also notes the LSN of every sample it applies."""

    def __init__(self, name: str = "cpu_long", **kwargs: Any) -> None:
        # Fires only after 600 s above 0.9: more than the hot tail holds in
        # the histories below (300 s), less than the whole log does (1100 s).
        kwargs.setdefault("debounce", Duration(600))
        super().__init__(name, CPU, threshold=0.9, **kwargs)
        self.seen: list[int] = []

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SampleAppended):
            self.seen.append(entry.lsn)
        super().apply(entry)


def _above(m: MemoryMedium, segments: int = 4) -> list[tuple[int, int]]:
    """Host a above 0.9 every 100 s until the log has `segments` segments; the
    (LSN, timestamp) of each sample. Its series is defined in segment 0."""
    written: list[tuple[int, int]] = []
    with open_test_store(m, segment_size=_SEGMENT) as store:
        while len(log_of(store).segments()) < segments:
            t = 100 * (len(written) + 1)
            lsn = store.append(HOST_A, t, 0.95)
            assert lsn is not None
            written.append((lsn, t))
    return written


def _hot_tail(m: MemoryMedium) -> int:
    log = LogWriter(copy_of(m), _SEGMENT)
    try:
        list(log.recover()[1])
        return log.hot_tail_start()
    finally:
        log.close()


def test_recovery_restores_a_check_with_a_snapshot_section_unchanged() -> None:
    # A check that ran throughout has a section in every snapshot: it is
    # restored from the newest and replays what follows, so the hot-tail
    # rule doesn't touch it. Here it holds the whole log's memory: above
    # 0.9 since t=100, which no sample of the hot tail could tell it.
    m, receiver = MemoryMedium(), RecordingReceiver()
    live = SeenCheck()
    written: list[tuple[int, int]] = []
    with open_test_store(m, [live], receiver, segment_size=_SEGMENT) as store:
        while len(log_of(store).segments()) < 4:
            t = 100 * (len(written) + 1)
            lsn = store.append(HOST_A, t, 0.95)
            assert lsn is not None
            written.append((lsn, t))
    assert written[-1][1] - written[0][1] >= 600  # long enough to fire
    [fired] = receiver.transitions
    assert fired.to_state is FIRING
    restarted, again = SeenCheck(), RecordingReceiver()
    with open_test_store(m, [restarted], again, segment_size=_SEGMENT) as store:
        snapshot = log_of(store).segments()[-1].start
    assert restarted.states() == live.states()
    [state] = restarted.states().values()
    assert state.firing  # what a hot-tail warm-up could not say
    # It replayed only what follows the newest snapshot: nothing here.
    assert [lsn for lsn in restarted.seen if lsn < snapshot] == []
    assert again.transitions == []


class SeenSamples:
    """A plain projection (no check, no `observes`): the LSN of every sample."""

    def __init__(self) -> None:
        self.seen: list[int] = []

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, SampleAppended):
            self.seen.append(entry.lsn)


def test_a_plain_projection_warms_up_from_the_hot_tail_added_late_or_at_a_start() -> None:
    # A start reads nothing older than the hot tail (local recovery,
    # "Recovery"), so a plain projection (a count, a view) warms up from the
    # hot tail on a restart, and, to answer alike, when subscribed live
    # too. Before, it got every retained sample, both ways: that needed the
    # whole log read at every start.
    m = MemoryMedium()
    written = _above(m)
    hot = _hot_tail(m)
    assert hot > written[0][0]  # some samples are before the hot tail
    subscribed, restarted = SeenSamples(), SeenSamples()
    with open_memory_store(m, segment_size=_SEGMENT) as store:
        store.subscribe(subscribed)
    with open_memory_store(m, [restarted], segment_size=_SEGMENT):
        pass
    expected = [lsn for lsn, _ in written if lsn >= hot]
    assert subscribed.seen == restarted.seen == expected
    assert expected


def _compact_old(m: MemoryMedium) -> list[int]:
    """Every compactable segment of the log on `m` compacted, through the log's
    own steps and its fact (tests/log_tools.py's `compact`); their starts."""
    log = LogWriter(m, _SEGMENT)
    try:
        list(log.recover()[1])
        log.finish_recovery()
        done = []
        while (start := log.compactable()) is not None:
            compact(log, m, start)
            done.append(start)
        return done
    finally:
        log.close()


def test_warm_up_same_with_and_without_compaction() -> None:
    plain, compacted = MemoryMedium(), MemoryMedium()
    written = _above(plain, 5)
    assert _above(compacted, 5) == written
    hot = _hot_tail(plain)
    assert _compact_old(compacted) == [s.start for s in _segments(plain)[:3]]
    seen = []
    for m in (plain, compacted):
        # The compaction facts sit in the active segment, and may fill it:
        # a start never rolls (ADR 0042), so neither twin's hot tail moves
        # here, and the two logs' segments start at the same LSNs. The rule
        # is by position, which this compares.
        subscribed = SeenSamples()
        with open_memory_store(m, segment_size=_SEGMENT) as store:
            store.subscribe(subscribed)
        recovered = SeenSamples()
        with open_memory_store(copy_of(m), [recovered], segment_size=_SEGMENT):
            pass
        seen += [subscribed.seen, recovered.seen]
    assert all(s == seen[0] for s in seen)
    assert seen[0] == [lsn for lsn, _ in written if lsn >= hot]


def _segments(m: MemoryMedium) -> list[SegmentInfo]:
    log = LogWriter(copy_of(m), _SEGMENT)
    try:
        list(log.recover()[1])
        return log.segments()
    finally:
        log.close()


# The time-lapse's scraping cluster (docs/adr/0034): a leader silent for more than
# 250 ms is taken over from; its series is a cpu one, so the checks see
# the leader's stream.
_SCRAPERS = ScrapersConfig(failover_timeout_ms=250)
_CLUSTER = {"__name__": "cpu", "gregoreo_cluster": "c1"}
