import math
import random
from collections.abc import Iterable
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import Projection, SampleAppended, ScrapingLeaderChanged, SeriesId
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    Duration,
    Notification,
    Samples,
    SeriesPhase,
    SeriesState,
)
from gregoreo.facts.domain.events import DomainEvent, Recorded
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import SegmentInfo
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import restart_tools
from tests.delivering import Receiver, delivering
from tests.log_tools import compact
from tests.stores import disk_events, log_of, open_disk_store, open_test_store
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


def test_subscribe_warms_up_from_history_without_notifying(path: Path) -> None:
    receiver = RecordingReceiver()
    with open_disk_store(path, receiver=receiver) as store:
        write_history(store)  # no checks yet
        late = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
        store.subscribe(late)
        assert receiver.transitions == []
        # Warmed up: the last sample (0.95 at t=50) left both hosts pending.
        assert {s.phase for s in late.states().values()} == {PENDING}

        store.append({"__name__": "cpu", "host": "a"}, timestamp=80, value=0.95)

    # Host a's series fired, opening the check's one alert.
    [transition] = receiver.transitions
    assert (transition.series_id, transition.from_state, transition.to_state) == (
        SeriesId(1),
        OK,
        FIRING,
    )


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


def test_subscribed_check_and_plain_projection_both_work(path: Path) -> None:
    class Counter:  # a projection without drain
        def __init__(self) -> None:
            self.samples = 0

        def apply(self, entry: Recorded) -> None:
            self.samples += type(entry.event).__name__ == "SampleAppended"

    receiver = RecordingReceiver()
    with open_disk_store(path, receiver=receiver) as store:
        store.append(CPU, timestamp=1, value=0.5)
        counter, check = Counter(), Check("cpu_high", CPU, threshold=0.9)
        store.subscribe(counter)
        store.subscribe(check)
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


def test_duplicate_check_names_are_rejected(path: Path) -> None:
    def check() -> Check:
        return Check("cpu_high", CPU, threshold=0.9)

    with pytest.raises(ValueError, match="cpu_high"):
        open_disk_store(path, projections=[check(), check()])

    with (
        open_disk_store(path, projections=[check()]) as store,
        pytest.raises(ValueError, match="cpu_high"),
    ):
        store.subscribe(check())


# Checks warm up from the hot tail (docs/adr/0040, "The hot tail": by position,
# and a restart follows the same rule). A check warming up, by subscribe or on
# a restart without a snapshot section, gets the samples of the last two
# segments only: from `hot_tail_start()`, the newest closed segment's start.
# Every definition and drop still reaches it, from wherever it is: they say
# which series exist, not what they did.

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


def test_subscribe_warms_up_from_hot_tail() -> None:
    m = MemoryMedium()
    written = _above(m)
    hot = _hot_tail(m)
    assert 0 < hot < written[-1][0]  # samples on both sides of it
    hot_samples = [(lsn, t) for lsn, t in written if lsn >= hot]
    with open_test_store(m, segment_size=_SEGMENT) as store:
        assert log_of(store).hot_tail_start() == hot
        late = SeenCheck()
        store.subscribe(late)
    assert late.seen == [lsn for lsn, _ in hot_samples]
    # Tracked although defined in segment 0, long before the hot tail; and
    # above 0.9 only since the hot tail's first sample, not since t=100.
    [state] = late.states().values()
    assert isinstance(state, SeriesState.Pending)
    assert state.window.since == hot_samples[0][1]


def test_recovery_warms_up_new_check_from_hot_tail() -> None:
    m = MemoryMedium()
    written = _above(m)
    hot = _hot_tail(m)
    hot_samples = [(lsn, t) for lsn, t in written if lsn >= hot]
    receiver = RecordingReceiver()
    late = SeenCheck()
    with delivering(open_memory_store(m, [late], segment_size=_SEGMENT), receiver):
        pass
    assert late.seen == [lsn for lsn, _ in hot_samples]
    [state] = late.states().values()
    assert isinstance(state, SeriesState.Pending)
    assert state.window.since == hot_samples[0][1]
    assert receiver.transitions == []  # PENDING announces nothing (docs/adr/0028)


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


def test_a_plain_projection_warms_up_from_the_hot_tail_like_a_check() -> None:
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


def test_a_check_removed_and_added_back_without_a_roll_warms_up_afresh() -> None:
    # docs/adr/0040, "The hot tail". A config drops X at one restart and brings
    # it back at the next, with no roll in between: the newest snapshot still
    # has a section for X, written by the object that ran before X went.
    # CheckRemoved closed that identity; the X that comes back is a new check
    # and warms up from the hot tail, as any first-time add does. Restoring the
    # old section would give it a memory reaching back past the hot tail,
    # across a time it did not exist.
    m = MemoryMedium()
    written: list[tuple[int, int]] = []
    with open_test_store(m, [SeenCheck()], segment_size=_SEGMENT) as store:
        while len(log_of(store).segments()) < 4:
            t = 100 * (len(written) + 1)
            lsn = store.append(HOST_A, t, 0.95)
            assert lsn is not None
            written.append((lsn, t))
    hot = _hot_tail(m)
    hot_samples = [(lsn, t) for lsn, t in written if lsn >= hot]
    # Segments too large to roll from here on: the snapshot before the
    # removal stays the newest.
    newest = _segments(m)[-1].start
    other = Check("other", CPU, threshold=0.9)
    with open_test_store(m, [other], RecordingReceiver(), segment_size=_NO_ROLL) as store:
        assert store.owed == ()  # a ConfigApplied without X: X's CheckRemoved, which went out
    receiver, back = RecordingReceiver(), SeenCheck()
    with open_test_store(m, [back], receiver, segment_size=_NO_ROLL):
        pass
    assert _segments(m)[-1].start == newest  # no roll: X's old section is still there
    assert back.seen == [lsn for lsn, _ in hot_samples]
    [state] = back.states().values()
    assert isinstance(state, SeriesState.Pending)
    assert state.window.since == hot_samples[0][1]
    # The old object was FIRING (above 0.9 since t=100); the new one tells
    # receivers nothing.
    assert [n for n in receiver.sent if n.check == back.name] == []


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
    states, seen = [], []
    for m in (plain, compacted):
        # The compaction facts sit in the active segment, and may fill it:
        # a start never rolls (ADR 0042), so neither twin's hot tail moves
        # here, and the two logs' segments start at the same LSNs. The rule
        # is by position, which this compares.
        subscribed = SeenCheck()
        with open_memory_store(m, segment_size=_SEGMENT) as store:
            store.subscribe(subscribed)
        recovered = SeenCheck()
        with open_memory_store(copy_of(m), [recovered], segment_size=_SEGMENT):
            pass
        states += [subscribed.states(), recovered.states()]
        seen += [subscribed.seen, recovered.seen]
    assert all(s == states[0] for s in states)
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


def _twins(checkpoint: int) -> list[Any]:
    """The checks the time-lapse warms up: a timed threshold, a counted one and
    one that waits 3 samples (once an n-of-m, ADR 0043), one alert per host,
    so each decides from more than its last sample. The counted one waits 1
    to 4 samples by checkpoint, so the warm-up meets count windows of every
    length the generators draw.

    Named by checkpoint: a check subscribed at one checkpoint gets a section
    in every snapshot after, so the same identity restarted later would be
    restored from it, not warmed up (see the test above)."""
    return [
        Check(
            f"cpu_held_{checkpoint}",
            CPU,
            threshold=0.9,
            debounce=Duration(300),
            resolve_debounce=Duration(200),
            independent_by=["host"],
        ),
        Check(
            f"cpu_counted_{checkpoint}",
            CPU,
            threshold=0.9,
            debounce=Samples(checkpoint % 4 + 1),
            resolve_debounce=Samples(4 - checkpoint % 4),
            independent_by=["host"],
        ),
        Check(
            f"cpu_often_{checkpoint}",
            CPU,
            threshold=0.9,
            debounce=Samples(3),
            independent_by=["host"],
        ),
    ]


def _model(log_events: Iterable[Recorded], hot: int, checkpoint: int) -> list[Any]:
    """The trivially simple model of a warm-up: fresh checks fed every event in
    LSN order, skipping only the samples before `hot`."""
    checks = _twins(checkpoint)
    for entry in log_events:
        if isinstance(entry.event, SampleAppended) and entry.lsn < hot:
            continue
        for check in checks:
            check.apply(entry)
    for check in checks:
        check.drain()
    return checks


def _sampled(receiver: RecordingReceiver) -> list[tuple[Any, ...]]:
    """What the samples decided, without LSNs: a recovered twin's log holds its
    own ConfigApplied, so its LSNs run ahead of the subscribing store's. A closing
    is not one: a check subscribed at the checkpoint before told of an alert, and a
    start without the check closes it."""
    return [
        (t.check, t.group, t.from_state, t.to_state, t.timestamp, t.series_id, t.value)
        for t in receiver.sent
        if isinstance(t, AlertTransition) and t.cause is Cause.SAMPLE
    ]


@pytest.mark.parametrize("compacting", [False, True], ids=["plain", "compacting"])
def test_time_lapse_subscribe_and_restart_warm_up_alike(*, compacting: bool) -> None:
    # The hot tail by position, through rolls, compaction, a series that
    # starts mid-run, one dropped, and a scraping cluster whose leader fails over
    # long before the hot tail. At every checkpoint the same checks warm up
    # twice: subscribed to the running store, and configured in a restart
    # of a copy of it. Both must hold what the simple model holds (every
    # event, but no sample before the hot tail). Then both take the same
    # next samples and must decide alike. With `compacting`, every
    # compactable segment is compacted at each checkpoint, so the hot tail
    # follows `.col` segments: the warm-up must not notice.
    rng = random.Random(6)
    m = MemoryMedium()
    t = 0

    def window(steps: int) -> list[tuple[dict[str, Any], int, float]]:
        """The next samples: hosts a and b, c too from t=1500 on (a series
        defined mid-run), values above and below 0.9 at random; and the
        cluster's replicas, a until t=800, b always (a leads, then falls
        silent, and b takes over: the scraping leader changes before the
        checks' hot tail; b's samples are refused while a leads)."""
        nonlocal t
        out: list[tuple[dict[str, str], int, float]] = []
        for _ in range(steps):
            t += 100
            for host in ["a", "b"] + (["c"] if t > 1500 else []):
                value = rng.choice([0.5, 0.95, 0.95, 0.99])
                out.append(({"__name__": "cpu", "host": host}, t, value))
            value = rng.choice([0.5, 0.95])
            out.extend(
                ({**_CLUSTER, "__replica__": replica}, t, value)
                for replica in (["a", "b"] if t <= 800 else ["b"])
            )
        return out

    def write(store: TimeSeriesStore, samples: list[tuple[dict[str, str], int, float]]) -> None:
        store.append_batch(samples)

    def opened(
        medium: MemoryMedium, checks: Iterable[Projection] = (), receiver: Receiver | None = None
    ) -> TimeSeriesStore:
        return open_test_store(medium, checks, receiver, segment_size=_SEGMENT, scrapers=_SCRAPERS)

    compacted, bit, decided, changes = [], 0, 0, []
    with opened(m) as store:
        write(store, window(6))
    for checkpoint in range(8):
        if compacting:
            compacted += _compact_old(m)
        if checkpoint == 4:  # host b goes: a drop within a warm-up's reach
            with opened(m) as dropping:
                dropping.drop_series({"__name__": "cpu", "host": "b"}, "decommissioned")
        live, restarted = RecordingReceiver(), RecordingReceiver()
        subscribed, recovered = _twins(checkpoint), _twins(checkpoint)
        # The hot tail the restart replays from, derived here from the
        # medium's file names, not asked of the log: the newest closed
        # segment's start. Taken before any start below, since the twin's
        # own start writes a ConfigApplied (its checks are new), and the
        # next batch after it may roll (a start itself never does).
        starts = sorted({int(name[4:24]) for name in m.names() if name.startswith("wal/")})
        hot = starts[-2] if len(starts) > 1 else starts[-1]
        with (
            opened(m, receiver=live) as store,
            opened(copy_of(m), recovered, restarted) as twin,
        ):
            # No checks configured, so this start wrote nothing and didn't
            # roll: subscribe warms up from the same hot tail.
            assert log_of(store).hot_tail_start() == hot
            changes += [
                r.lsn < hot
                for r in log_of(store).replay(0)
                if isinstance(r.event, ScrapingLeaderChanged)
            ]
            model = _model(log_of(store).replay(0), hot, checkpoint)
            # Whether the rule bit here: a whole-log warm-up would differ.
            whole = _model(log_of(store).replay(0), 0, checkpoint)
            bit += [c.states() for c in whole] != [c.states() for c in model]
            for check in subscribed:
                store.subscribe(check)
            for s, r, ref in zip(subscribed, recovered, model, strict=True):
                assert s.states() == r.states() == ref.states(), (checkpoint, s.name)
            # The next samples, the same to both: decided alike, and led alike.
            samples = window(4)
            write(store, samples)
            write(twin, samples)
            for s, r in zip(subscribed, recovered, strict=True):
                assert s.states() == r.states(), (checkpoint, s.name)
            assert restart_tools.leaders(store) == restart_tools.leaders(twin), checkpoint
        assert _sampled(live) == _sampled(restarted), checkpoint
        decided += len(_sampled(live))
    # The run did what it claims: many segments, compaction (or none), a
    # failover that a later hot tail left behind, a hot tail that changed
    # what a warm-up holds, and decisions to compare.
    assert len(_segments(m)) > 6
    assert bool(compacted) is compacting
    assert any(changes)
    assert bit
    assert decided
