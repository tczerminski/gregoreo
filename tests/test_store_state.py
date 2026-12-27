"""What a store holds, read from outside: `TimeSeriesStore.snapshot` and `held`.

`snapshot(lsn)` is the state the next roll would write at the head of its
segment; `held(matcher)` the samples memory holds, which no snapshot has
beyond each series' newest (docs/adr/0042, "Memory is the hot tail").
Reading either changes nothing, and what is returned reaches nothing of the
store's own. Live and a restart hold the same: the equivalence machines
compare both, and the examples here say what each one is.
"""

import dataclasses
import struct
from collections.abc import Callable, Iterator, Mapping
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    Labels,
    Sample,
    SeriesId,
)
from gregoreo.facts.domain.checks import Alert, Check, CheckClosing, Duration
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools, restart_tools
from tests.bundle_bytes import FIRST
from tests.definitions_kept import Kept, cpu, up
from tests.medium_tools import segment_start, segments
from tests.stores import copied, holds, log_of, memory_events, open_test_store, store_over, written
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
A, B = {**CPU, "host": "a"}, {**CPU, "host": "b"}
MEM = {"__name__": "mem"}
SCRAPED = {"__name__": "ha", "gregoreo_cluster": "eu", "__replica__": "r1"}
SCRAPERS = ScrapersConfig()


def _checks() -> list[Check]:
    # One alert per host. "hot" fires at once; "held" is still waiting out
    # its debounce, so its state is more than its alerts.
    return [
        Check("hot", CPU, 0.9, independent_by=["host"]),
        Check("held", CPU, 0.9, debounce=Duration(100), independent_by=["host"]),
    ]


class Raises(Check):
    """A check with a bug: the sample 666.0 quarantines it."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 666.0:
            raise ZeroDivisionError
        return super().evaluate(current, sample)


def _store(
    m: MemoryMedium,
    *,
    checks: list[Check] | None = None,
    segment_size: int = 1 << 20,
    clock: Callable[[], int] = lambda: 10,
    retention: Retention | None = None,
) -> TimeSeriesStore:
    """Checks, a scrapers' config, and a receiver that is down: something in every field."""
    return open_test_store(
        m,
        _checks() if checks is None else checks,
        restart_tools.down(),
        clock,
        segment_size=segment_size,
        retention=retention,
        scrapers=SCRAPERS,
    )


def _write(store: TimeSeriesStore, t: int) -> None:
    store.append_batch([(A, t, 0.95), (B, t, 0.5), (SCRAPED, t, float(t))])


def _rows(store: TimeSeriesStore, matcher: Mapping[str, str]) -> list[tuple[int, int, float]]:
    """`held`'s answer as (series ID, time, value)."""
    return [(sid, x.timestamp, x.value) for sid, _, x in store.held(matcher)]


@pytest.fixture
def m() -> MemoryMedium:
    return MemoryMedium()


@pytest.fixture
def store(m: MemoryMedium) -> Iterator[TimeSeriesStore]:
    """Three batches in one segment: series 1 is A, 2 is B, 3 the scraping cluster's."""
    with _store(m) as store:
        for t in (1, 2, 3):
            _write(store, t)
        yield store


# --- snapshot ------------------------------------------------------------------


def test_the_snapshot_is_the_one_the_next_roll_writes(
    m: MemoryMedium, store: TimeSeriesStore
) -> None:
    store.close()
    # Restarted with a smaller size, the active segment is full, and rolls
    # at the next `roll_and_retain`.
    with _store(m, segment_size=32) as store:
        end = log_of(store).segments()[-1].end
        taken = store.snapshot(end)
        store.roll_and_retain()
        assert log_of(store).segments()[-1].start == end
        snapshot = medium_tools.snapshot_of(m, medium_tools.segments(m)[-1])
    # The manifest is the log's own: it fills it in as it rolls.
    assert snapshot.manifest
    assert taken.manifest == ()
    assert dataclasses.replace(snapshot, manifest=()) == taken


def test_the_snapshot_holds_every_part_of_the_state(store: TimeSeriesStore) -> None:
    taken = store.snapshot(12_345)
    hot, held = _checks()
    a, b = Labels.of({"host": "a"}), Labels.of({"host": "b"})
    assert taken.lsn == 12_345
    assert sorted(taken.checks) == sorted([hot.identity, held.identity])
    assert taken.owed == store.owed
    assert len(taken.owed) == 1
    assert {(i, g, s) for i, g, _, s in taken.open_alerts.decided} == {
        (hot.identity, a, Alert.State.FIRING)
    }
    assert b not in {g for _, g, _, _ in taken.open_alerts.decided}
    times = {SeriesId(1): 3, SeriesId(2): 3, SeriesId(3): 3}
    assert taken.last_timestamps == times
    assert {entry.event.identity for entry in taken.definitions.values()} == {
        hot.identity,
        held.identity,
    }
    assert (taken.scrapers_config, taken.scraping_leaders) == (SCRAPERS, {"eu": ("r1", 3)})
    assert [p.lsn for p in taken.problems] == [p.id for p in store.problems()]
    assert len(taken.problems) == 1  # delivery is failing
    assert {sid: x for sid, (x, _) in taken.newest_samples.items()} == {
        SeriesId(1): Sample(3, 0.95),
        SeriesId(2): Sample(3, 0.5),
        SeriesId(3): Sample(3, 3.0),
    }


def test_the_snapshot_owes_nothing_once_the_last_decision_went_out(m: MemoryMedium) -> None:
    with open_test_store(m, _checks(), receiver := restart_tools.Receiver()) as store:
        fired = written(store, A, 1, 0.95)
        written(store, A, 2, 0.95)  # decides nothing, so nothing goes out
        [sent] = receiver.sent
        assert sent.lsn == fired
        taken = store.snapshot(0)
    assert taken.owed == ()
    [(_, _, lsn, state)] = taken.open_alerts.decided
    assert (lsn, state) == (fired, Alert.State.FIRING)


def test_the_snapshot_s_problems_are_in_the_order_of_their_facts(m: MemoryMedium) -> None:
    # The delivery fails first, the check breaks after: by kind they would be
    # the other way round.
    with open_test_store(m, [Raises("hot", CPU, 0.9)], restart_tools.down()) as store:
        written(store, A, 1, 0.95)
        written(store, A, 2, 666.0)
        taken = store.snapshot(0)
    kinds = (CheckQuarantined, DeliveryFailed)
    facts = [r for r in memory_events(m) if isinstance(r.event, kinds)]
    assert [type(r.event) for r in facts] == [DeliveryFailed, CheckQuarantined]
    assert list(taken.problems) == facts


def test_the_snapshot_s_definitions_are_those_in_force_by_name(m: MemoryMedium) -> None:
    hot, held = _checks()
    with store_over(LogWriter(m), [hot], clock=lambda: 41):
        pass
    with store_over(LogWriter(m), [hot, held], clock=lambda: 42) as store:
        taken = store.snapshot(0)
    assert [(name, d.event.identity, d.event.at) for name, d in taken.definitions.items()] == [
        ("held", held.identity, 42),
        ("hot", hot.identity, 41),
    ]


def test_the_snapshot_keeps_a_resolved_alert_as_ok_at_its_resolve(m: MemoryMedium) -> None:
    hot, _ = checks = _checks()
    with open_test_store(m, checks, receiver := restart_tools.Receiver()) as store:
        written(store, A, 1, 0.95)
        resolved = written(store, A, 2, 0.5)
        fire, resolve = receiver.sent
        assert (fire.to_state, resolve.to_state) == (Alert.State.FIRING, Alert.State.OK)
        assert resolve.lsn == resolved
        alerts = store.snapshot(0).open_alerts
    assert alerts.decided == ((hot.identity, Labels.of({"host": "a"}), resolved, Alert.State.OK),)
    assert alerts.closed == ()


def test_the_snapshot_keeps_the_closing_of_each_removed_check(m: MemoryMedium) -> None:
    hot, held = checks = _checks()
    with open_test_store(m, checks, restart_tools.Receiver()) as store:
        written(store, A, 1, 0.95)  # "hot" fires, and is open when it goes
    receiver = restart_tools.Receiver()
    # Full at once, so the next `roll_and_retain` rolls: the last start reads the closings
    # from a snapshot.
    with open_test_store(m, [], receiver, segment_size=32) as store:
        removed = store.snapshot(0).open_alerts
        store.roll_and_retain()
    with open_test_store(m, [], receiver) as store:
        restarted = store.snapshot(0).open_alerts
    # Each closing at the LSN of its own removal.
    [first, second] = [r.lsn for r in memory_events(m) if holds(r, CheckRemoved)]
    assert first < second
    assert [(type(n), n.check, n.lsn) for n in receiver.sent] == [
        (CheckClosing, "held", first),
        (CheckClosing, "hot", second),
    ]
    assert removed.closed == ((held.identity, first), (hot.identity, second))
    assert removed.decided == ()  # its FIRING is covered by the closing
    assert restarted == removed


def test_a_delivery_older_than_the_snapshot_s_ok_does_not_reopen_the_alert(
    m: MemoryMedium,
) -> None:
    # Fired and resolved while the receiver was down: the snapshot owes both.
    # Then only the FIRING goes out, so its Delivered comes after a snapshot
    # that knows the alert resolved. What is open shows in `/status`, as the
    # alerts a quarantined check leaves frozen.
    def check() -> Check:
        return Raises("hot", CPU, 0.9)

    with open_test_store(m, [check()], restart_tools.down()) as store:
        fired, resolved = written(store, A, 1, 0.95), written(store, A, 2, 0.5)
    with open_test_store(m, [check()], restart_tools.down(), segment_size=32) as store:
        store.roll_and_retain()  # rolls: the segment is full
        assert [n.lsn for n in store.owed] == [fired, resolved]
        start = log_of(store).segments()[-1].start
    # The first notification goes out, no later one does.
    receiver = restart_tools.Receiver(fail_on=(2, 3))
    with open_test_store(m, [check()], receiver) as store:
        written(store, A, 3, 666.0)
        assert [n.lsn for n in receiver.sent] == [fired]
        live = store.status_view().quarantined_alerts
    [delivered] = [r for r in memory_events(copied(m)) if holds(r, Delivered)]
    assert delivered.lsn > start > resolved
    assert [d.name.lsn for d in delivered.event.deliveries] == [fired]
    with open_test_store(m, [check()], restart_tools.down()) as store:
        assert [n.lsn for n in store.owed] == [resolved]
        assert store.status_view().quarantined_alerts == live == {check().identity: 0}


def test_taking_a_snapshot_changes_nothing(m: MemoryMedium, store: TimeSeriesStore) -> None:
    before = medium_tools.files(m)
    owed, status = store.owed, store.status_view()
    first, again = store.snapshot(0), store.snapshot(0)
    assert first == again
    assert (store.owed, store.status_view()) == (owed, status)
    assert medium_tools.files(m) == before


def test_a_snapshot_changed_by_its_holder_leaves_the_store_as_it_was(
    store: TimeSeriesStore,
) -> None:
    taken = store.snapshot(0)
    for part in (taken.checks, taken.last_timestamps, taken.scraping_leaders, taken.newest_samples):
        assert part
        part.clear()
    again = store.snapshot(0)
    assert again.checks
    assert again.last_timestamps
    assert again.scraping_leaders
    assert again.newest_samples
    # And the store decides as before: late, a duplicate, not the leader's.
    result = store.append_batch(
        [(A, 1, 0.5), (A, 3, 0.95), ({**SCRAPED, "__replica__": "r2"}, 4, 1.0)]
    )
    assert [type(e).__name__ for _, e in result.rejected] == ["SampleConflict"]
    assert (result.duplicates, result.not_leader) == ((1,), (2,))


def test_a_snapshot_taken_does_not_follow_the_store(store: TimeSeriesStore) -> None:
    taken = store.snapshot(0)
    times = dict(taken.last_timestamps)
    _write(store, 4)
    assert taken.last_timestamps == times
    assert store.snapshot(0).last_timestamps == {sid: 4 for sid in times}


# --- held ----------------------------------------------------------------------


def test_held_is_every_sample_in_memory_by_series_then_time(store: TimeSeriesStore) -> None:
    scraped = Labels.of({"__name__": "ha", "gregoreo_cluster": "eu"})
    assert store.held({}) == [
        *((SeriesId(1), Labels.of(A), Sample(t, 0.95)) for t in (1, 2, 3)),
        *((SeriesId(2), Labels.of(B), Sample(t, 0.5)) for t in (1, 2, 3)),
        *((SeriesId(3), scraped, Sample(t, float(t))) for t in (1, 2, 3)),
    ]


def test_held_answers_the_series_its_matcher_names(store: TimeSeriesStore) -> None:
    assert _rows(store, CPU) == _rows(store, {})[:6]
    assert _rows(store, {"host": "b"}) == [(2, t, 0.5) for t in (1, 2, 3)]
    assert _rows(store, B) == _rows(store, {"host": "b"})


@pytest.mark.parametrize(
    "matcher", [{"host": "c"}, {"region": "eu"}, {**MEM, "host": "a"}, {**A, "region": "eu"}]
)
def test_held_answers_an_unknown_matcher_with_nothing(
    store: TimeSeriesStore, matcher: dict[str, str]
) -> None:
    assert store.held(matcher) == []


def test_reading_held_changes_nothing(m: MemoryMedium, store: TimeSeriesStore) -> None:
    before, taken = medium_tools.files(m), store.snapshot(0)
    rows = store.held({})
    expected = list(rows)
    rows.clear()  # the caller's own list
    store.held(A).pop()
    assert store.held({}) == expected
    assert store.snapshot(0) == taken
    assert medium_tools.files(m) == before
    # Every sample is still there to tell a resend from a late sample.
    result = store.append_batch([(A, t, 0.95) for t in (1, 2, 3)])
    assert result.duplicates == (0, 1, 2)


def test_held_gives_a_sample_s_value_bit_for_bit(store: TimeSeriesStore) -> None:
    [stale] = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))
    store.append(MEM, 1, stale)
    [(_, _, sample)] = store.held(MEM)
    assert struct.pack("<d", sample.value) == struct.pack("<d", stale)


def test_held_leaves_a_dropped_series_out(store: TimeSeriesStore) -> None:
    store.drop_series({"host": "a"}, "")
    assert store.held(A) == []
    assert _rows(store, CPU) == [(2, t, 0.5) for t in (1, 2, 3)]


def test_held_is_the_hot_tail_and_each_series_newest(m: MemoryMedium) -> None:
    # A segment per batch: the hot tail is the newest closed segment's batch.
    with _store(m, segment_size=32) as store:
        store.append(MEM, 1, 7.0)
        for t in (1, 2, 3, 4):
            store.append(A, t, 0.5)
        assert _rows(store, MEM) == [(1, 1, 7.0)]  # its newest, long before the hot tail
        assert _rows(store, A) == [(2, 4, 0.5)]
        assert len(store.read_series(A, 0, 10)) == 4  # the log has them all


def test_held_is_memory_itself_not_what_latest_answers(m: MemoryMedium) -> None:
    # `latest` leaves out a sample past the TTL at once; memory lets it go
    # at the next roll. `held` says what memory holds, or it could not show
    # that an eviction happened.
    now = [10]
    with _store(m, clock=lambda: now[0], retention=Retention(ttl_ms=100)) as store:
        store.append(A, 10, 0.5)
        now[0] = 1_000
        assert store.latest({}) == []
        assert _rows(store, {}) == [(1, 10, 0.5)]


# --- live equals a restart -------------------------------------------------------


def test_live_and_a_restart_hold_the_same_at_every_step(m: MemoryMedium) -> None:
    def state(store: TimeSeriesStore) -> tuple[Any, ...]:
        return store.snapshot(0), store.held({}), log_of(store).hot_tail_start()

    hots = set()
    with _store(m, segment_size=256) as store:
        store.append(MEM, 1, 7.0)
        for t in range(1, 30):
            _write(store, t)
            if t == 20:
                store.drop_series({"host": "b"}, "")
            live = state(store)
            with _store(copied(m), segment_size=256) as restarted:
                assert state(restarted) == live, t
            hots.add(live[2])
    assert len(hots) > 5  # rolled, and evicted, along the way


def test_live_and_a_restart_hold_the_same_definitions_at_every_step(m: MemoryMedium) -> None:
    # Three definitions of two names, over changes of the config, rolls and retention. What
    # a restart holds comes from the snapshot, the hot tail or both; the fold of the whole
    # log (tests/definitions_kept.py) is what both are held to. The newest end is held to the
    # removals this test asks for: a name that goes, at the start whose config lacks it.
    sets: list[list[float | None]]
    sets = [[90.0], [90.0, None], [None], [80.0, None], [80.0], [], [90.0, None], [None]]
    clock, sizes = Clock(1), set[tuple[int, bool]]()
    names, newest_end, ends = set[str](), 0, set[tuple[bool, bool]]()
    for thresholds in sets:

        def opened(medium: MemoryMedium, thresholds: list[float | None] = thresholds) -> Any:
            checks = [up() if t is None else cpu(t) for t in thresholds]
            retention = Retention(ttl_ms=20)
            return _store(medium, checks=checks, clock=clock, segment_size=512, retention=retention)

        end = segment_start(segments(m)[-1]) + m.size(segments(m)[-1]) if names else 0
        gone = names - {"up" if t is None else "cpu_high" for t in thresholds}
        names = {"up" if t is None else "cpu_high" for t in thresholds}
        with opened(m) as store:
            if gone:
                # Removals are written first, and no start here has more than one.
                [ended] = gone
                newest_end = end + FIRST
                at_it = [entry.event for entry in Kept.of(m).facts if entry.lsn == newest_end]
                assert [type(event) for event in at_it] == [CheckRemoved]
                assert at_it[0].check == ended
            for _ in range(12):
                clock.now += 1
                store.append(CPU, clock.now, 0.1)
                store.roll_and_retain()
                live = store.snapshot(1 << 40)
                kept = Kept.of(m)
                assert live.definitions == kept.in_force == kept.in_force_by_audit, clock.now
                assert live.newest_end == kept.newest_end == newest_end, clock.now
                ends.add((newest_end > 0, kept.first.lsn > newest_end))
                with opened(copied(m)) as restarted:
                    assert restarted.snapshot(1 << 40) == live, clock.now
                sizes.add((len(live.definitions), kept.first.lsn > 0))
    # Nothing, one and two in force, each after the first segment is gone.
    assert {(n, True) for n in range(3)} <= sizes
    # None yet, one whose record is retained, and one whose record is gone.
    assert {(True, False), (True, True)} <= ends
    assert any(not removed for removed, _ in ends)
