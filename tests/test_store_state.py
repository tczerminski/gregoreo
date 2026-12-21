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
from typing import Any

import pytest

from gregoreo.facts.domain import Labels, Sample, SeriesId
from gregoreo.facts.domain.checks import Alert, Check, Duration
from gregoreo.facts.domain.ha import HAConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests import medium_tools, restart_tools
from tests.stores import copied, log_of, open_test_store, written

CPU = {"__name__": "cpu"}
A, B = {**CPU, "host": "a"}, {**CPU, "host": "b"}
MEM = {"__name__": "mem"}
PAIR = {"__name__": "ha", "gregoreo_cluster": "eu", "__replica__": "r1"}
HA = HAConfig()


def _checks() -> list[Check]:
    # One alert per host. "hot" fires at once; "held" is still waiting out
    # its debounce, so its state is more than its alerts.
    return [
        Check("hot", CPU, 0.9, independent_by=["host"]),
        Check("held", CPU, 0.9, debounce=Duration(100), independent_by=["host"]),
    ]


def _store(
    m: MemoryMedium,
    *,
    segment_size: int = 1 << 20,
    clock: Callable[[], int] = lambda: 10,
    retention: Retention | None = None,
) -> TimeSeriesStore:
    """Checks, HA, and a notifier that is down: something in every field."""
    return open_test_store(
        m,
        _checks(),
        restart_tools.down(),
        clock,
        segment_size=segment_size,
        retention=retention,
        ha=HA,
    )


def _write(store: TimeSeriesStore, t: int) -> None:
    store.append_batch([(A, t, 0.95), (B, t, 0.5), (PAIR, t, float(t))])


def _rows(store: TimeSeriesStore, matcher: Mapping[str, str]) -> list[tuple[int, int, float]]:
    """`held`'s answer as (series ID, time, value)."""
    return [(sid, x.timestamp, x.value) for sid, _, x in store.held(matcher)]


@pytest.fixture
def m() -> MemoryMedium:
    return MemoryMedium()


@pytest.fixture
def store(m: MemoryMedium) -> Iterator[TimeSeriesStore]:
    """Three batches in one segment: series 1 is A, 2 is B, 3 the HA pair's."""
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
    # at the next round, which writes nothing: the notifier is still down.
    with _store(m, segment_size=32) as store:
        end = log_of(store).segments()[-1].end
        taken = store.snapshot(end)
        store.deliver()
        assert log_of(store).segments()[-1].start == end
        snapshot = medium_tools.snapshot_of(m, medium_tools.segments(m)[-1])
    # The manifest is the log's own: it fills it in as it rolls.
    assert snapshot.manifest and taken.manifest == ()
    assert dataclasses.replace(snapshot, manifest=()) == taken


def test_the_snapshot_holds_every_part_of_the_state(store: TimeSeriesStore) -> None:
    taken = store.snapshot(12_345)
    hot, held = _checks()
    a, b = Labels.of({"host": "a"}), Labels.of({"host": "b"})
    assert taken.lsn == 12_345
    assert list(taken.checks) == [hot.identity, held.identity]
    assert taken.pending == store.pending and len(taken.pending) == 1
    assert taken.delivered == -1
    assert {(i, g, s) for i, g, _, s in taken.open_alerts.decided} == {
        (hot.identity, a, Alert.State.FIRING)
    }
    assert b not in {g for _, g, _, _ in taken.open_alerts.decided}
    times = {SeriesId(1): 3, SeriesId(2): 3, SeriesId(3): 3}
    assert taken.last_timestamps == times
    assert taken.config is not None
    assert set(taken.config.identities) == {hot.identity, held.identity}
    assert (taken.ha_config, taken.ha_leaders) == (HA, {"eu": ("r1", 3)})
    assert [p.lsn for p in taken.problems] == [p.id for p in store.problems()]
    assert len(taken.problems) == 1  # delivery is failing
    assert {sid: x for sid, (x, _) in taken.newest_samples.items()} == {
        SeriesId(1): Sample(3, 0.95),
        SeriesId(2): Sample(3, 0.5),
        SeriesId(3): Sample(3, 3.0),
    }


def test_the_snapshot_s_delivered_is_the_last_decision_that_went_out(m: MemoryMedium) -> None:
    with open_test_store(m, _checks(), notifier := restart_tools.Notifier()) as store:
        fired = written(store, A, 1, 0.95)
        written(store, A, 2, 0.95)  # decides nothing, so nothing goes out
        [sent] = notifier.sent
        assert sent.lsn == fired
        taken = store.snapshot(0)
    assert (taken.pending, taken.delivered) == ((), fired)
    [(_, _, lsn, state)] = taken.open_alerts.decided
    assert (lsn, state) == (fired, Alert.State.FIRING)


def test_taking_a_snapshot_changes_nothing(m: MemoryMedium, store: TimeSeriesStore) -> None:
    before = medium_tools.files(m)
    owed, status = store.pending, store.status_view()
    first, again = store.snapshot(0), store.snapshot(0)
    assert first == again
    assert (store.pending, store.status_view()) == (owed, status)
    assert medium_tools.files(m) == before


def test_a_snapshot_changed_by_its_holder_leaves_the_store_as_it_was(
    store: TimeSeriesStore,
) -> None:
    taken = store.snapshot(0)
    for part in (taken.checks, taken.last_timestamps, taken.ha_leaders, taken.newest_samples):
        assert part
        part.clear()
    again = store.snapshot(0)
    assert again.checks and again.last_timestamps and again.ha_leaders and again.newest_samples
    # And the store decides as before: late, a duplicate, not the leader's.
    result = store.append_batch(
        [(A, 1, 0.5), (A, 3, 0.95), ({**PAIR, "__replica__": "r2"}, 4, 1.0)]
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
    pair = Labels.of({"__name__": "ha", "gregoreo_cluster": "eu"})
    assert store.held({}) == [
        *((SeriesId(1), Labels.of(A), Sample(t, 0.95)) for t in (1, 2, 3)),
        *((SeriesId(2), Labels.of(B), Sample(t, 0.5)) for t in (1, 2, 3)),
        *((SeriesId(3), pair, Sample(t, float(t))) for t in (1, 2, 3)),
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
