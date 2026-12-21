"""The registry evicts by position: memory is the hot tail, plus each series' newest.

docs/adr/0042, "Memory is the hot tail: eviction by position": at each roll
every series drops the samples older than the new hot tail's start (the newest
closed segment's), keeping its newest sample; a deletion fact drops every held
sample written before the end of the segment it deletes. Both from marks kept
per series, so no segment is read on the writer thread. A restart replays from
a segment start, seeded with each series' newest sample from that segment's
snapshot, and rolls at every later start: it then holds what the live registry
holds, so the two decide every resend alike ("The behaviour that changes for
users": a resend older than the hot tail, other than a series' newest, is
late).
"""

import dataclasses
from collections.abc import Callable, Mapping
from typing import Any, Literal, override

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    Labels,
    OutOfOrderSample,
    RetentionForced,
    Sample,
    SampleAppended,
    SampleConflict,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks.base import MalformedState
from gregoreo.facts.infrastructure.event_log import encode_retention_forced
from gregoreo.facts.infrastructure.medium import MemoryMedium, MemoryRecordFile
from gregoreo.facts.infrastructure.tenant_log import TenantLog
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.domain.registry import SeriesRegistry, UnknownSeries
from tests import medium_tools
from tests.stores import forge_snapshots, log_of, open_test_store, tenant_log, with_log
from tests.test_manifest import _head

LOG = bytes(16)
CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}


def _labels(series_id: int) -> Labels:
    return Labels.of({"__name__": "s", "id": str(series_id)})


# --- the registry alone ---------------------------------------------------------------


def _define(registry: SeriesRegistry, series_id: int, lsn: int) -> None:
    registry.apply(SeriesDefined(SeriesId(series_id), _labels(series_id)), lsn)


def _sample(registry: SeriesRegistry, series_id: int, t: int, lsn: int) -> None:
    registry.apply(SampleAppended(SeriesId(series_id), Sample(t, float(t))), lsn)


def _times(registry: SeriesRegistry, series_id: int) -> list[int]:
    series = registry.get(_labels(series_id))
    assert series is not None
    return [s.timestamp for s in series.samples]


def test_roll_keeps_the_hot_tail_and_each_newest() -> None:
    # Segments start at 0, 100, 200 and 300. Series 1 has samples in the
    # first three, series 2 in the first only.
    registry = SeriesRegistry()
    _define(registry, 1, 1)
    _define(registry, 2, 2)
    for t, lsn in ((1, 3), (2, 4)):
        _sample(registry, 1, t, lsn)
        _sample(registry, 2, t, lsn + 10)
    registry.roll(100)
    _sample(registry, 1, 3, 101)
    _sample(registry, 1, 4, 102)
    # The hot tail is everything: the newest closed segment starts at 0.
    assert _times(registry, 1) == [1, 2, 3, 4]
    assert _times(registry, 2) == [1, 2]
    registry.roll(200)
    _sample(registry, 1, 5, 201)
    _sample(registry, 1, 6, 202)
    # The hot tail starts at 100: series 2 keeps its newest only.
    assert _times(registry, 1) == [3, 4, 5, 6]
    assert _times(registry, 2) == [2]
    registry.roll(300)
    # From 200 on: series 1 holds its samples of the third segment.
    assert _times(registry, 1) == [5, 6]
    assert _times(registry, 2) == [2]
    assert registry.held() == 2 + 1
    # The newest times, what the out-of-order guard checks, are untouched.
    assert registry.last_timestamps() == {SeriesId(1): 6, SeriesId(2): 2}
    assert registry.newest_samples() == {
        SeriesId(1): (Sample(6, 6.0), 202),
        SeriesId(2): (Sample(2, 2.0), 14),
    }


def _three_segments() -> SeriesRegistry:
    """Rolled at 100, 200 and 300: the hot tail is [200, 300) and the active segment.

    Series 1's newest predates the hot tail, in the first segment (LSN 3).
    Series 2's newest predates it too, in the second (LSN 150). Series 3
    has samples in the newest closed segment and in the active one."""
    registry = SeriesRegistry()
    for series_id in (1, 2, 3):
        _define(registry, series_id, series_id - 1)
    _sample(registry, 1, 1, 3)
    registry.roll(100)
    _sample(registry, 2, 2, 150)
    registry.roll(200)
    _sample(registry, 3, 3, 250)
    registry.roll(300)
    _sample(registry, 3, 4, 350)
    return registry


def test_deletion_fact_trims_by_lsn() -> None:
    # A deletion ending at or before the hot tail's start: only an old
    # newest written before its end goes.
    registry = _three_segments()
    registry.apply(RetentionForced(0, 100, "ttl", 0), 351)
    assert (_times(registry, 1), _times(registry, 2), _times(registry, 3)) == ([], [2], [3, 4])
    registry.apply(RetentionForced(100, 200, "ttl", 0), 352)
    assert (_times(registry, 2), _times(registry, 3)) == ([], [3, 4])
    # The newest closed segment itself (a disk limit with one closed
    # segment): everything before the active segment goes.
    registry.apply(RetentionForced(200, 300, "max_disk_bytes", 0), 353)
    assert _times(registry, 3) == [4]
    assert registry.held() == 1
    # The newest times stay, for the out-of-order guard.
    assert registry.last_timestamps() == {SeriesId(1): 1, SeriesId(2): 2, SeriesId(3): 4}


def test_deleting_the_newest_closed_drops_an_old_newest_too() -> None:
    # Straight to the newest closed segment (the older ones went before,
    # their facts long applied): series 1 and 2's newest go with it.
    registry = _three_segments()
    registry.apply(RetentionForced(200, 300, "max_disk_bytes", 0), 351)
    assert (_times(registry, 1), _times(registry, 2), _times(registry, 3)) == ([], [], [4])


def test_evict_before_moves_the_marks() -> None:
    # Time eviction drops samples from the front; the marks move with them,
    # or the next roll or deletion would count from the wrong sample.
    registry = SeriesRegistry()
    _define(registry, 1, 0)
    _define(registry, 2, 1)
    _sample(registry, 1, 1, 2)
    _sample(registry, 2, 2, 3)
    registry.roll(100)
    registry.roll(200)  # series 1 and 2 keep their newest, before the hot tail
    _sample(registry, 1, 3, 201)
    _sample(registry, 1, 4, 202)
    registry.evict_before(2)  # series 1's old newest: gone by time
    _sample(registry, 1, 5, 301)
    # A deletion of the first segment has nothing of series 1 left to drop.
    registry.apply(RetentionForced(0, 100, "ttl", 0), 302)
    assert _times(registry, 1) == [3, 4, 5]
    registry.roll(400)
    # The hot tail starts at 200: every sample of series 1 is in it.
    assert _times(registry, 1) == [3, 4, 5]
    registry.evict_before(4)
    registry.roll(500)  # from 400 on: none of series 1's, so its newest
    assert _times(registry, 1) == [5]
    assert _times(registry, 2) == []  # by time, at 4


def test_restore_newest_seeds_each_series_and_refuses_an_undefined_one() -> None:
    registry = SeriesRegistry()
    with pytest.raises(UnknownSeries):
        registry.restore_newest({SeriesId(1): (Sample(5, 1.0), 3)}, 100)
    _define(registry, 1, 0)
    _define(registry, 2, 1)
    registry.restore_newest({SeriesId(1): (Sample(5, 1.0), 3)}, 100)
    assert registry.newest_samples() == {SeriesId(1): (Sample(5, 1.0), 3)}
    assert registry.last_timestamps() == {SeriesId(1): 5}
    assert _times(registry, 2) == []
    # Its seed lies before the hot tail: a deletion of its segment drops it.
    registry.apply(RetentionForced(0, 100, "ttl", 0), 101)
    assert registry.held() == 0


def test_restore_newest_after_a_sample_or_a_roll_is_refused() -> None:
    # Its rule, "before any sample is applied", guarded: a seed would
    # silently replace what a series holds, and the marks would count from
    # a hot tail that already moved. A caller's bug, not damage in the log.
    registry = SeriesRegistry()
    _define(registry, 1, 0)
    _sample(registry, 1, 1, 1)
    with pytest.raises(RuntimeError, match="before any sample"):
        registry.restore_newest({SeriesId(1): (Sample(5, 1.0), 3)}, 100)
    assert _times(registry, 1) == [1]
    rolled = SeriesRegistry()
    _define(rolled, 1, 0)
    rolled.roll(100)
    with pytest.raises(RuntimeError, match="before any sample"):
        rolled.restore_newest({SeriesId(1): (Sample(5, 1.0), 3)}, 200)
    assert rolled.held() == 0


# --- live equals replay, over any interleaving ----------------------------------------


_OPS = st.lists(
    st.one_of(
        st.tuples(st.just("sample"), st.integers(1, 3), st.sampled_from([0.0, 1.0])),
        st.just(("roll",)),
        st.just(("delete",)),
    ),
    max_size=40,
)


def _decide(registry: SeriesRegistry, labels: Labels, sample: Sample) -> str:
    """A resend's answer: new, a duplicate, or why it is refused."""
    try:
        return "duplicate" if not registry.batch().record(labels, sample) else "new"
    except (OutOfOrderSample, SampleConflict) as error:
        return type(error).__name__


@given(ops=_OPS, pick=st.integers(0, 2**16))
@settings(max_examples=300)
def test_restore_newest_then_replay_equals_live(
    ops: list[
        tuple[Literal["sample"], int, float] | tuple[Literal["roll"]] | tuple[Literal["delete"]]
    ],
    pick: int,
) -> None:
    # The history: events at increasing LSNs, rolls at fresh starts (a
    # segment's snapshot takes room, so a start is always past the last
    # LSN), and deletions of the oldest closed segment, the newest closed
    # one included (a disk limit), each a fact in the active segment.
    steps: list[tuple[Any, ...]] = []
    lsn, t, retained = 0, 0, [0]
    defined: dict[int, SeriesId] = {}
    for op in ops:
        match op:
            case ("sample", host, value):
                # IDs in order of definition, as the registry hands them out.
                t, new = t + 1, host not in defined
                series_id = defined.setdefault(host, SeriesId(len(defined) + 1))
                if new:
                    steps.append(("event", lsn, SeriesDefined(series_id, _labels(series_id))))
                    lsn += 1
                steps.append(("event", lsn, SampleAppended(series_id, Sample(t, value))))
                lsn += 1
            case ("roll",):
                lsn += 1
                steps.append(("roll", lsn))
                retained.append(lsn)
            case ("delete",):
                if len(retained) > 1:
                    fact = RetentionForced(retained[0], retained[1], "max_disk_bytes", 0)
                    steps.append(("event", lsn, fact))
                    lsn += 1
                    retained.pop(0)
    live = SeriesRegistry()
    # Each segment's snapshot: the registry's newest samples and times at its roll.
    newest_at: dict[int, dict[SeriesId, tuple[Sample, int]]] = {0: {}}
    times_at: dict[int, dict[SeriesId, int]] = {0: {}}
    for step in steps:
        if step[0] == "roll":
            newest_at[step[1]] = live.newest_samples()
            times_at[step[1]] = live.last_timestamps()
            live.roll(step[1])
        else:
            live.apply(step[2], step[1])
    # A restart replays from a retained start no later than the hot tail's:
    # the oldest (a full read) or the newest closed one (a local start).
    starts = retained[:-1] or retained
    s = starts[pick % len(starts)]
    replay = SeriesRegistry()
    # The definitions older than `s`, as the catalog gives them.
    for step in steps:
        if step[0] == "event" and step[1] < s and isinstance(step[2], SeriesDefined):
            replay.apply(step[2], step[1])
    replay.restore_newest(newest_at[s], s)
    # The newest snapshot's times, which a restart restores when it reaches
    # it (the store's _restore): a series whose samples all left has its
    # newest time from there alone.
    if s == retained[-1]:
        replay.restore_last_timestamps(times_at[s])
    for step in steps:
        if step[0] == "roll" and step[1] > s:
            replay.roll(step[1])
            if step[1] == retained[-1]:
                replay.restore_last_timestamps(times_at[step[1]])
        elif step[0] == "event" and step[1] >= s:
            replay.apply(step[2], step[1])
    assert live.last_timestamps() == replay.last_timestamps()
    for series_id in defined.values():
        labels = _labels(series_id)
        live_series, replayed = live.get(labels), replay.get(labels)
        assert live_series is not None and replayed is not None
        assert live_series.samples == replayed.samples
    assert live.latest({}) == replay.latest({})
    assert live.newest_samples() == replay.newest_samples()
    assert live.held() == replay.held()
    for step in steps:
        if step[0] == "event" and isinstance(step[2], SampleAppended):
            labels, sample = _labels(step[2].series_id), step[2].sample
            for resend in (sample, dataclasses.replace(sample, value=sample.value + 0.5)):
                assert _decide(live, labels, resend) == _decide(replay, labels, resend)


# --- the store -------------------------------------------------------------------------


class Clock:
    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def _store(
    m: MemoryMedium,
    *,
    segment_size: int = 32,
    retention: Retention | None = None,
    clock: Callable[[], int] | None = None,
) -> TimeSeriesStore:
    log = TenantLog(m, segment_size, new_log_id=lambda: LOG)
    try:
        return with_log(
            TimeSeriesStore(log, (), None, clock=clock or Clock(), retention=retention), log
        )
    except BaseException:
        log.close()
        raise


def _decision(store: TimeSeriesStore, labels: Mapping[str, Any], t: int, value: float) -> str:
    """What the store answers a resend: a duplicate, or why it is refused. A resend
    of a sample once written is never new, so nothing is written here."""
    result = store.append_batch([(labels, t, value)])
    assert result.lsns == (None,), "a resend was written"
    if result.duplicates:
        return "duplicate"
    return type(result.rejected[0][1]).__name__


def _answers(
    store: TimeSeriesStore, resends: list[tuple[dict[str, Any], int, float]]
) -> tuple[Any, ...]:
    return (
        store.latest({}),
        store.read_series({}, 0, 2**62),
        [_decision(store, *r) for r in resends],
    )


def _sample_lsns(store: TimeSeriesStore) -> list[tuple[int, SampleAppended]]:
    return [
        (r.lsn, r.event) for r in log_of(store).replay(0) if isinstance(r.event, SampleAppended)
    ]


def test_resend_at_the_hot_tail_boundary_live_equals_restart() -> None:
    m = MemoryMedium()
    store = _store(m, segment_size=96)
    written: list[tuple[int, int]] = []  # (time, LSN) of cpu's samples
    store.append(MEM, 1, 1.0)  # mem's only sample: its newest, long before the hot tail
    t = 1
    while len(log_of(store).segments()) < 5:  # one series across four segments and more
        lsn = store.append(CPU, t, float(t))
        assert lsn is not None
        written.append((t, lsn))
        t += 1
    hot = log_of(store).hot_tail_start()
    before = max(time for time, lsn in written if lsn < hot)
    at = min(time for time, lsn in written if lsn >= hot)
    assert before + 1 == at
    resends = [(CPU, before, float(before)), (CPU, at, float(at)), (MEM, 1, 1.0)]
    live = _answers(store, resends)
    # Older than the hot tail: late. At its start: a duplicate. A series'
    # newest, though older than the hot tail: a duplicate.
    assert live[2] == ["OutOfOrderSample", "duplicate", "duplicate"]
    store.close()
    restarted = _store(m.crash(), segment_size=96)
    assert _answers(restarted, resends) == live
    restarted.close()


def test_forced_delete_of_the_newest_closed_live_equals_restart() -> None:
    # A disk limit below any segment: each roll deletes every closed
    # segment, so the newest closed goes too and the hot tail is the active
    # segment alone. The registry drops what the deleted segments held.
    m, clock = MemoryMedium(), Clock(10)
    retention = Retention(ttl_ms=10**9, max_disk_bytes=1)
    store = _store(m, retention=retention, clock=clock)
    for t in (1, 2, 3):
        store.append(CPU, t, float(t))  # each rolls, and its segment is deleted
    segments = log_of(store).segments()
    assert len(segments) == 1
    facts = [r.event for r in log_of(store).replay(0) if isinstance(r.event, RetentionForced)]
    assert facts[-1].end == segments[0].start  # the newest closed went
    resends = [(CPU, t, float(t)) for t in (1, 2, 3)]
    live = _answers(store, resends)
    # Every sample left with its segment, the newest too: each resend is late.
    assert live[:2] == ([], [])
    assert live[2] == ["OutOfOrderSample"] * 3
    store.close()
    restarted = _store(m.crash(), retention=retention, clock=clock)
    assert _answers(restarted, resends) == live
    restarted.close()


@pytest.mark.parametrize("deleted", [1, 2])
def test_old_newest_then_new_sample_then_delete_live_equals_restart(deleted: int) -> None:
    # cpu's newest lies in the first segment, older than the hot tail; cpu
    # gets a new sample; at the next roll a disk limit deletes the first
    # segment (1), or it and the next (2), each with its fact, cpu's new
    # sample kept in the active one. Through the store's own path: the
    # limit is the size a twin without it reaches at that roll, less the
    # segments to go, plus their facts, so its retention pass deletes
    # exactly those. A TTL would refuse cpu's old sample as TooOld, hiding
    # the answer the eviction gives (OutOfOrderSample).
    def run(store: TimeSeriesStore, log: TenantLog) -> int:
        """cpu at 1, mem until the third segment, cpu again: its timestamp."""
        store.append(CPU, 1, 1.0)
        t = 2
        while len(log.segments()) < 3:  # the hot tail starts past cpu's sample
            store.append(MEM, t, float(t))
            t += 1
        count = len(log.segments())
        store.append(CPU, t, float(t))
        assert len(log.segments()) == count  # no roll: the registry holds both
        return t

    def roll(store: TimeSeriesStore, log: TenantLog, t: int) -> None:
        active = log.segments()[-1].start
        while log.segments()[-1].start == active:
            t += 1
            store.append(MEM, t, float(t))

    twin_medium = MemoryMedium()
    twin_log = TenantLog(twin_medium, 128, new_log_id=lambda: LOG)
    twin = with_log(TimeSeriesStore(twin_log, (), None, clock=Clock(10)), twin_log)
    roll(twin, twin_log, run(twin, twin_log))
    segments = twin_log.segments()
    # A fact's bytes: fixed-width fields, so any range's are the same.
    fact = HEADER_SIZE + len(encode_retention_forced(RetentionForced(0, 1, "max_disk_bytes", 10)))
    limit = (
        twin_log.size() - sum(twin_medium.size(s.name) for s in segments[:deleted]) + deleted * fact
    )
    kept = segments[deleted].start
    twin.close()
    m, clock = MemoryMedium(), Clock(10)
    retention = Retention(ttl_ms=10**12, max_disk_bytes=limit)
    log = TenantLog(m, 128, new_log_id=lambda: LOG)
    store = with_log(TimeSeriesStore(log, (), None, clock=clock, retention=retention), log)
    t = run(store, log)
    cpu = store._registry.get(Labels.of(CPU))
    assert cpu is not None
    assert [s.timestamp for s in cpu.samples] == [1, t]
    roll(store, log, t)
    assert log.segments()[0].start == kept
    resends = [(CPU, 1, 1.0), (CPU, t, float(t)), (MEM, t - 1, float(t - 1))]
    live = _answers(store, resends)
    assert live[2][:2] == ["OutOfOrderSample", "duplicate"]
    cpu = store._registry.get(Labels.of(CPU))
    assert cpu is not None
    assert [s.timestamp for s in cpu.samples] == [t]
    store.close()
    restarted = _store(m.crash(), segment_size=128, clock=clock, retention=retention)
    assert _answers(restarted, resends) == live
    restarted.close()


def test_memory_is_the_hot_tail() -> None:
    m = MemoryMedium()
    store = _store(m, segment_size=256)
    hosts = [{**CPU, "host": str(h)} for h in range(4)]
    rolls = 0
    for t in range(1, 200):
        # Uneven: host 0 every ms, the others ever more rarely.
        batch = [(h, t, 1.0) for i, h in enumerate(hosts) if t % (i * 7 + 1) == 0]
        count = len(log_of(store).segments())
        store.append_batch(batch)
        rolls += len(log_of(store).segments()) - count
        hot = log_of(store).hot_tail_start()
        in_hot_tail = sum(1 for lsn, _ in _sample_lsns(store) if lsn >= hot)
        assert store._registry.held() <= in_hot_tail + len(hosts)
    assert rolls >= 10
    # And far below what was written.
    assert store._registry.held() < len(_sample_lsns(store)) // 3
    store.close()


class _Counting(MemoryMedium):
    """Counts each file's `read` and `recover` calls, by name."""

    def __init__(self) -> None:
        super().__init__()
        self.reads: dict[str, int] = {}

    @override
    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        file = super().open(name, base)
        for method in ("read", "recover"):
            real = getattr(file, method)

            def counted(*args: Any, real: Callable[..., Any] = real, **kwargs: Any) -> Any:
                self.reads[name] = self.reads.get(name, 0) + 1
                return real(*args, **kwargs)

            setattr(file, method, counted)
        return file


@pytest.mark.parametrize("retention", [None, Retention(ttl_ms=10**9)])
def test_a_roll_reads_no_segment(retention: Retention | None) -> None:
    # With retention too, as in production: a pass with nothing to delete
    # reads nothing either.
    m = _Counting()
    store = _store(m, segment_size=64, retention=retention, clock=Clock(10))
    for t in range(1, 4):
        store.append(CPU, t, 1.0)
    count = len(log_of(store).segments())
    existing = {s.name for s in tenant_log(store).segments()}
    m.reads.clear()
    t = 4
    while len(log_of(store).segments()) == count:
        store.append(CPU, t, 1.0)
        t += 1
    # Rolled, nothing to delete: no segment that was there before the roll
    # was read. The new one is, once: its `recover` on creation, which reads
    # an empty file to learn its end.
    assert existing and not existing & set(m.reads), m.reads
    assert len(log_of(store).segments()) == count + 1  # nothing was deleted
    assert {n: c for n, c in m.reads.items() if n.startswith("wal/")} == {
        tenant_log(store).segments()[-1].name: 1
    }
    store.close()


def test_snapshot_carries_newest_samples() -> None:
    m = MemoryMedium()
    store = _store(m, segment_size=128)
    newest: dict[SeriesId, tuple[Sample, int]] = {}
    t = 1
    count = len(log_of(store).segments())
    while len(log_of(store).segments()) == count:
        batch = [(CPU, t, 1.0)] + ([(MEM, t, 2.0)] if t < 3 else [])
        result = store.append_batch(batch)
        for (labels, ts, value), lsn in zip(batch, result.lsns, strict=True):
            series = store._registry.get(Labels.of(labels))
            assert series is not None and lsn is not None
            newest[series.id] = (Sample(ts, value), lsn)
        t += 1
    start = log_of(store).segments()[-1].start
    snapshot = _head(m, start)[1]
    assert snapshot.newest_samples == newest
    # The registry's at the roll: a roll keeps every series' newest.
    assert store._registry.newest_samples() == newest
    store.close()


def test_restart_right_after_a_roll_equals_live() -> None:
    # The last write rolled: the active segment holds no event, so the
    # replay never meets an entry at or past its start. It rolls there all
    # the same, after the replay, or it keeps the old hot tail's samples.
    m = MemoryMedium()
    store = _store(m, segment_size=96)
    t = 1
    count = len(log_of(store).segments())
    while len(log_of(store).segments()) < 4:
        count = len(log_of(store).segments())
        store.append(CPU, t, float(t))
        t += 1
    assert len(log_of(store).segments()) == count + 1  # the last append rolled
    resends = [(CPU, x, float(x)) for x in range(1, t)]
    live = (_answers(store, resends), store._registry.held())
    store.close()
    restarted = _store(m.crash(), segment_size=96)
    assert (_answers(restarted, resends), restarted._registry.held()) == live
    restarted.close()


def _undefined_newest() -> MemoryMedium:
    """A log whose oldest segment's snapshot names a newest sample of a series the
    log never defined (series 99, in its newest times too, as the codec asks).
    A disk limit deletes every closed segment, so the only segment left begins
    with that snapshot."""
    m = MemoryMedium()
    store = _store(m, retention=Retention(ttl_ms=10**9, max_disk_bytes=1), clock=Clock(10))
    newest, times = store._registry.newest_samples, store._registry.last_timestamps
    forge_snapshots(
        tenant_log(store),
        lambda taken: dataclasses.replace(
            taken,
            newest_samples={**newest(), SeriesId(99): (Sample(1, 1.0), 0)},
            last_timestamps={**times(), SeriesId(99): 1},
        ),
    )
    for t in (1, 2):
        store.append(CPU, t, 1.0)
    assert len(log_of(store).segments()) == 1
    store.close()
    return m.crash()


def test_a_newest_sample_of_an_undefined_series_is_corruption() -> None:
    m = _undefined_newest()
    # The domain says what is wrong with the section...
    with pytest.raises(MalformedState, match="newest samples: .*undefined series 99"):
        _store(m)
    # ...and opening a store reports it as a damaged log, changing nothing.
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match="newest samples: .*undefined series 99"):
        open_test_store(m, [], segment_size=32)
    assert medium_tools.files(m) == before


@pytest.mark.parametrize("full_read", [True, False])
def test_replay_starts_are_the_replayed_segments_once_recovered(full_read: bool) -> None:
    # Every retained segment with a full read; the hot tail, H and A, in a
    # local start (docs/adr/0042, "The local start, step by step").
    m = MemoryMedium()
    store = _store(m)
    for t in (1, 2, 3):
        store.append(CPU, t, 1.0)
    starts = [s.start for s in log_of(store).segments()]
    assert len(starts) > 2
    store.close()
    log = TenantLog(m.crash(), 32, full_read=full_read)
    # Before `recover` the log knows no segment: refused, not an empty list
    # a replay would take as "nothing to cross".
    with pytest.raises(RuntimeError, match="recover first"):
        log.replay_starts()
    list(log.recover()[1])
    assert log.replay_starts() == (starts if full_read else starts[-2:])
    log.close()
