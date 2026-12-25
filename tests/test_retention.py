"""Retention: a shard keeps its data for a TTL, then segments go (docs/adr/0029).

The rule in one line: retention changes no decision but one. A store that
deletes segments past its TTL notifies exactly what a store that keeps
everything does, and restarts into the same state; the exception is a TTL
drop (docs/adr/0030), which closes the alert of a series that went quiet,
with cause `series_dropped`.
"""

import dataclasses
import itertools
import math
from collections.abc import Callable, Iterable
from typing import Any, ClassVar, override

import pytest
from hypothesis import reject, settings
from hypothesis import strategies as st
from hypothesis.stateful import invariant

from gregoreo.facts.domain import (
    DropReason,
    Labels,
    Projection,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
    TooFarInFuture,
    TooOld,
)
from gregoreo.facts.domain.checks import Alert, AlertTransition, Cause, Check, SeriesPhase
from gregoreo.facts.domain.series import Series
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import CatalogDrop
from gregoreo.facts.infrastructure.event_log import (
    Encoded,
    RecordType,
    decode_record,
    encode_retention_forced,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import SegmentInfo
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.ports import EventLog
from gregoreo.ingest.domain.registry import SeriesRegistry
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools, restart_tools
from tests import test_snapshots as snap
from tests.delivering import Receiver, delivering
from tests.drawn_types import rule
from tests.faults import for_each_failure
from tests.stores import (
    FullReplay,
    KeepingLog,
    definitions,
    holds,
    log_of,
    open_test_store,
    with_log,
)
from tests.test_quarantine import copy_of

CPU = {"__name__": "cpu"}
LOG = bytes(16)


class Clock:
    """Wall time the test moves by hand, in ms."""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


class Recorder:
    """A plain projection: every event it is fed."""

    def __init__(self) -> None:
        self.events: list[Any] = []

    def apply(self, entry: Recorded) -> None:
        self.events.append(entry.event)


_LSN_FIELDS = {"lsn", "failed_lsn"}


def _placed(value: object, place: dict[int, int]) -> object:
    """`value` with every LSN in it (a field named for one, at any depth) replaced by
    its record's place in the log (`place`), or kept tagged when it names none."""
    if isinstance(value, tuple | list):
        return type(value)(_placed(v, place) for v in value)
    if not dataclasses.is_dataclass(value) or isinstance(value, type):
        return value
    changes = {}
    for f in dataclasses.fields(value):
        v = getattr(value, f.name)
        changes[f.name] = (
            ("place", place.get(v, ("lsn", v))) if f.name in _LSN_FIELDS else _placed(v, place)
        )
    return (type(value).__name__, tuple(changes.items()))


class _LSNRecorder:
    """A plain projection: every event it is fed, with its LSN."""

    def __init__(self) -> None:
        self.entries: list[Any] = []

    def apply(self, entry: Recorded) -> None:
        self.entries.append((entry.lsn, entry.event))


class Uncompacted(LogWriter):
    """A log whose catalog is never compacted (docs/adr/0030): what a crash
    between a drop's segment's delete and the compaction leaves, for as
    long as a test needs it; and the catalog before generations, that only grew."""

    @override
    def compact_catalog(self, next_series_id: int) -> bool:
        return False


def _store(
    m: MemoryMedium,
    clock: Clock,
    retention: Retention | None,
    projections: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    *,
    segment_size: int = 32,
    log: Callable[..., EventLog[Encoded]] = LogWriter,
) -> TimeSeriesStore:
    shard_log = log(m, segment_size, new_log_id=lambda: LOG)
    return with_log(
        delivering(
            TimeSeriesStore(shard_log, projections, clock=clock, retention=retention),
            receiver,
            clock,
        ),
        shard_log,
    )


def _starts(store: TimeSeriesStore) -> list[int]:
    return [i.start for i in log_of(store).segments()]


def _forced(store: TimeSeriesStore) -> list[RetentionForced]:
    return [r.event for r in log_of(store).replay(0) if isinstance(r.event, RetentionForced)]


def _size(m: MemoryMedium) -> int:
    return sum(m.size(n) for n in m.names())


# --- the central property ------------------------------------------------------


@pytest.mark.parametrize("seed", range(50))
def test_retention_does_not_change_any_decision(seed: int) -> None:
    # The workload: 100 batches of 20 series around both checks'
    # threshold, a receiver failing one call in ten. The clock follows the
    # data, and a TTL of 10 ms keeps about ten batches: most segments are
    # deleted during the run. A has no retention, B has.
    a, b = MemoryMedium(), MemoryMedium()
    sent, clocks, streams, lsns = [], [], [], []
    for m, retention in ((a, None), (b, Retention(ttl_ms=10))):
        clock = Clock()
        receiver = restart_tools.Receiver(seed, rate=0.1)
        recorder = _LSNRecorder()
        projections = [*restart_tools.per_host(), recorder]
        with _store(m, clock, retention, projections, receiver, segment_size=512) as s:
            for batch in restart_tools.workload(seed):
                clock.now = batch[0][1]
                s.append_batch(batch)
        sent.append([restart_tools.without_lsn(n) for n in receiver.sent])
        clocks.append(clock)
        # The log as the projections saw it, without the deletions' facts;
        # and each notification's LSN as its record's place in that log.
        kept = [(lsn, e) for lsn, e in recorder.entries if not isinstance(e, RetentionForced)]
        place: dict[int, int] = {}
        for i, (lsn, _) in enumerate(kept):
            place.setdefault(lsn, i)
        # Facts name LSNs too (each delivery's name, a quarantine's failed LSN):
        # as places, so they compare across the two logs.
        streams.append([_placed(e, place) for _, e in kept])
        lsns.append([place[n.lsn] for n in receiver.sent])
        if retention is not None:
            facts = [e for _, e in recorder.entries if isinstance(e, RetentionForced)]
            assert facts
            assert {f.reason for f in facts} == {"ttl"}
    # The same notifications. LSNs aside: every deletion is a fact first
    # (a RetentionForced, reason "ttl"), so B's records sit later than A's.
    # By exactly those facts and nothing else: without them B's log is A's,
    # record for record, and each notification names the same record.
    assert sent[0] == sent[1]
    assert len(sent[0]) > 100
    assert streams[0] == streams[1]
    assert lsns[0] == lsns[1]
    assert len(medium_tools.segments(b)) * 5 < len(medium_tools.segments(a))

    assert _reopened(b, clocks[1], Retention(ttl_ms=10), lsns=False) == _reopened(
        a, clocks[0], None, lsns=False
    )


def _reopened(
    m: MemoryMedium, clock: Clock, retention: Retention | None, *, lsns: bool = True
) -> tuple[Any, ...]:
    """The state a restart of the workload's store rebuilds (with a receiver that is down)."""
    checks = restart_tools.per_host()
    with _store(m, clock, retention, checks, restart_tools.down(), segment_size=512) as s:
        return restart_tools.state(s, checks, lsns=lsns)


@pytest.mark.parametrize("seed", range(20))
def test_a_disk_limit_does_not_change_any_decision(seed: int) -> None:
    # The same workload under a disk limit of about three segments, which
    # forces deletions the TTL would never make. RetentionForced records
    # shift LSNs, so notifications are compared without them.
    a, b = MemoryMedium(), MemoryMedium()
    sent, forced, clocks = [], [], []
    retention = Retention(ttl_ms=10**9, max_disk_bytes=12_000)
    for m, r in ((a, None), (b, retention)):
        clock = Clock()
        clocks.append(clock)
        receiver = restart_tools.Receiver(seed, rate=0.1)
        recorder = Recorder()
        with _store(
            m, clock, r, [*restart_tools.per_host(), recorder], receiver, segment_size=512
        ) as s:
            for batch in restart_tools.workload(seed):
                clock.now = batch[0][1]
                s.append_batch(batch)
        sent.append([restart_tools.without_lsn(n) for n in receiver.sent])
        forced.append([e for e in recorder.events if isinstance(e, RetentionForced)])
    assert sent[0] == sent[1]
    assert len(sent[0]) > 100
    assert not forced[0]
    assert len(forced[1]) > 50
    assert len(medium_tools.segments(b)) * 5 < len(medium_tools.segments(a))
    # And the same state after a restart, LSNs aside for the same reason.
    assert _reopened(b, clocks[1], retention, lsns=False) == _reopened(
        a, clocks[0], None, lsns=False
    )


# --- what is deleted, and when -------------------------------------------------


def test_segment_past_ttl_is_deleted_at_the_next_roll() -> None:
    m = MemoryMedium()
    clock = Clock(1000)
    with _store(m, clock, Retention(ttl_ms=100)) as s:
        s.append(CPU, 1000, 1.0)  # at 32 bytes every append rolls
        s.append(CPU, 1001, 1.0)
        s.append(CPU, 1002, 1.0)
        assert [i.newest_timestamp for i in log_of(s).segments()] == [1000, 1001, 1002, None]
        clock.now = 1200  # all three are past the TTL now...
        assert len(log_of(s).segments()) == 4  # ...but nothing goes before the next roll
        s.append(CPU, 1150, 1.0)
        # Every closed segment past the TTL, except the newest closed one.
        assert [i.newest_timestamp for i in log_of(s).segments()] == [1150, None]
        # Each deletion a fact first, in the active segment.
        assert [(f.reason, f.at) for f in _forced(s)] == [("ttl", 1200)] * 3
    # Recovery reads the newest times back from the segments. The facts
    # filled the active segment (32 bytes); a restart rolls nothing, as the
    # live store hasn't (docs/adr/0029): the next write rolls it.
    with _store(m.crash(), clock, Retention(ttl_ms=100)) as s:
        assert [i.newest_timestamp for i in log_of(s).segments()] == [1150, None]
        s.append(CPU, 1151, 1.0)
        assert [i.newest_timestamp for i in log_of(s).segments()][-2:] == [1151, None]


def test_segment_with_a_recent_sample_is_kept() -> None:
    m = MemoryMedium()
    clock = Clock(1000)
    with _store(m, clock, Retention(ttl_ms=100)) as s:
        # One segment holding an old and a recent sample, then one holding an
        # older sample of another series (series need not be in step).
        s.append_batch([({**CPU, "host": "a"}, 950, 1.0), ({**CPU, "host": "b"}, 1000, 1.0)])
        s.append({**CPU, "host": "c"}, 920, 1.0)
        s.append({**CPU, "host": "c"}, 921, 1.0)
        clock.now = 1080  # cutoff 980: the first segment's newest sample is within the TTL
        s.append({**CPU, "host": "c"}, 990, 1.0)
        # Kept, and so is everything after it, though the second segment is
        # past the TTL: deleting it would leave a gap in the log.
        assert [i.newest_timestamp for i in log_of(s).segments()] == [1000, 920, 921, 990, None]


def test_without_retention_nothing_is_deleted() -> None:
    m = MemoryMedium()
    clock = Clock(10**12)
    with _store(m, clock, None) as s:
        s.append(CPU, 1, 1.0)  # far older than any TTL: accepted
        s.append(CPU, 2, 1.0)
        clock.now *= 2
        s.append(CPU, 3, 1.0)
        assert len(log_of(s).segments()) == 4
        assert [x.timestamp for _, _, x in s.read_series(CPU, 0, 10)] == [1, 2, 3]
        # Memory is the hot tail all the same (docs/adr/0042, "Memory is the
        # hot tail"): the newest closed segment holds 3, the log the rest.
        assert [x.timestamp for _, _, x in s.held(CPU)] == [3]


def test_disk_limit_deletes_early_and_records_it() -> None:
    m = MemoryMedium()
    clock = Clock(1000)
    recorder = Recorder()
    # A TTL that never bites: only the disk limit deletes.
    with _store(m, clock, Retention(ttl_ms=10**9, max_disk_bytes=1), [recorder]) as s:
        for t in range(1000, 1005):
            clock.now = t
            s.append(CPU, t, 1.0)
        # Over the limit, every closed segment goes, the newest closed one too;
        # the active one can't, so the limit is a target, not a quota.
        [active] = log_of(s).segments()
        # Projections saw every record; the log keeps those not deleted since.
        forced = [e for e in recorder.events if isinstance(e, RetentionForced)]
        assert _forced(s) == forced[-1:]
    assert {f.reason for f in forced} == {"max_disk_bytes"}
    assert {f.at for f in forced} == {1000, 1001, 1002, 1003, 1004}
    # Every deleted range is recorded, and nothing else.
    assert forced[0].start == 0
    assert all(x.end == y.start for x, y in itertools.pairwise(forced))
    assert forced[-1].end == active.start
    # A restart replays what is left like any other event.
    recorder = Recorder()
    with _store(m.crash(), clock, Retention(ttl_ms=10**9), [recorder]):
        assert [e for e in recorder.events if isinstance(e, RetentionForced)] == forced[-1:]


def test_below_the_disk_limit_nothing_is_forced() -> None:
    m = MemoryMedium()
    with _store(m, Clock(1000), Retention(ttl_ms=10**9, max_disk_bytes=1 << 30)) as s:
        for t in range(1000, 1005):
            s.append(CPU, t, 1.0)
        assert len(log_of(s).segments()) == 6
        assert _forced(s) == []


def test_a_drop_that_ends_a_pass_over_the_limit_waits_for_the_next_roll() -> None:
    # One pass for a roll: the drop of a series past the TTL comes last in it, and its bytes
    # are over a limit that the log was within. Nothing goes until the next pass.
    def dropped(limit: int | None) -> tuple[TimeSeriesStore, Clock]:
        clock = Clock(1_000)
        retention = Retention(ttl_ms=100, max_disk_bytes=limit)
        store = _store(MemoryMedium(), clock, retention, segment_size=1)
        store.append({**CPU, "host": "a"}, 1_000, 1.0)
        clock.now = 1_200
        store.append({**CPU, "host": "b"}, 1_200, 1.0)
        return store, clock

    def reasons(store: TimeSeriesStore) -> list[str]:
        return [forced.reason for forced in _forced(store)]

    store, _ = dropped(None)
    with store:
        size = log_of(store).size()
        assert reasons(store) == ["ttl"]
    store, clock = dropped(size - 1)
    with store:
        assert log_of(store).size() == size
        assert reasons(store) == ["ttl"]
        clock.now = 1_201
        store.append({**CPU, "host": "b"}, 1_201, 1.0)
        assert "max_disk_bytes" in reasons(store)


def test_the_ttl_deletes_first_and_the_disk_limit_only_what_is_still_over() -> None:
    m = MemoryMedium()
    clock = Clock(1000)
    with _store(m, clock, Retention(ttl_ms=100)) as s:
        for t in range(1000, 1004):
            s.append(CPU, t, 1.0)
    clock.now = 1102  # 1000 and 1001 are past the TTL
    # The limit: what the log takes once the TTL took its two segments (their
    # facts and the new segment's snapshot included), measured on a twin
    # without one. Over it at the roll, before the TTL's deletes; at it after.
    twin = copy_of(m)
    with _store(twin, clock, Retention(ttl_ms=100)) as s:
        s.append(CPU, 1102, 1.0)
        limit = log_of(s).size()
    with _store(m.crash(), clock, Retention(ttl_ms=100, max_disk_bytes=limit)) as s:
        s.append(CPU, 1102, 1.0)
        # The TTL took two segments, which brought the medium under the limit.
        assert [i.newest_timestamp for i in log_of(s).segments()] == [1002, 1003, 1102, None]
        assert [f.reason for f in _forced(s)] == ["ttl", "ttl"]


def test_a_forced_deletion_cut_short_is_finished_at_recovery() -> None:
    # The record is written first, then the segment deleted: a crash in
    # between leaves a record naming a segment still there. Recovery finishes
    # the deletion, so a RetentionForced is always true of the log.
    m = MemoryMedium()
    clock = Clock(1000)
    with _store(m, clock, None) as s:
        for t in range(1000, 1003):
            s.append(CPU, t, 1.0)
        first, second, *_ = log_of(s).segments()
        # One fact per segment, the oldest first: the log refuses any other.
        facts = [
            RetentionForced(first.start, first.end, "max_disk_bytes", 1000),
            RetentionForced(second.start, second.end, "max_disk_bytes", 1000),
        ]
        for fact in facts:
            log_of(s).append(fact)
    with _store(m.crash(), clock, None) as s:
        assert _starts(s)[0] == second.end
        assert _forced(s) == facts


# --- ingestion bounds and RAM ---------------------------------------------------


def test_too_old_and_future_samples_are_rejected() -> None:
    m = MemoryMedium()
    clock = Clock(1_000_000)
    with _store(m, clock, Retention(ttl_ms=1000)) as s:
        result = s.append_batch(
            [
                ({**CPU, "host": "a"}, 998_999, 1.0),  # older than now - TTL
                ({**CPU, "host": "b"}, 999_000, 1.0),  # exactly now - TTL: kept
                ({**CPU, "host": "c"}, 1_600_000, 1.0),  # exactly the 10 min margin
                ({**CPU, "host": "d"}, 1_600_001, 1.0),  # past it
            ]
        )
        assert [type(e) for _, e in result.rejected] == [TooOld, TooFarInFuture]
        assert [i for i, _ in result.rejected] == [0, 3]
        assert all(isinstance(e, ValueError) for _, e in result.rejected)
        # A rejected sample leaves no trace: no series defined for it.
        assert result.lsns[0] is None
        assert result.lsns[3] is None
        assert [d.labels for d in definitions(s)] == [Labels.of(_host(h)) for h in "bc"]
        with pytest.raises(TooOld):
            s.append({**CPU, "host": "b"}, 1, 1.0)


def test_the_future_margin_is_configurable() -> None:
    with _store(MemoryMedium(), Clock(0), Retention(ttl_ms=10, future_margin_ms=5)) as s:
        s.append(CPU, 5, 1.0)
        with pytest.raises(TooFarInFuture):
            s.append(CPU, 6, 1.0)


def test_old_samples_leave_ram_but_latest_still_answers() -> None:
    m = MemoryMedium()
    clock = Clock(1000)
    with _store(m, clock, Retention(ttl_ms=100)) as s:
        s.append({**CPU, "host": "old"}, 1000, 1.0)
        s.append({**CPU, "host": "new"}, 1000, 2.0)
        s.append({**CPU, "host": "new"}, 1001, 3.0)
        clock.now = 1150  # cutoff 1050
        s.append({**CPU, "host": "new"}, 1100, 4.0)  # rolls: retention evicts
        [(new, _, sample)] = s.held({"host": "new"})
        assert sample == Sample(1100, 4.0)
        # A series with none within the TTL is not kept to say nothing: it is
        # dropped (docs/adr/0030), as the same roll's eviction empties it.
        assert set(restart_tools.snapshot_now(s).last_timestamps) == {new}
        assert [(dict(lbl.pairs)["host"], x) for _, lbl, x in s.latest(CPU)] == [
            ("new", Sample(1100, 4.0))
        ]
        # The same labels written again are a new series.
        s.append({**CPU, "host": "old"}, 1101, 5.0)
        [(again, _, sample)] = s.held({"host": "old"})
        assert again not in (new, SeriesId(1))
        assert sample == Sample(1101, 5.0)


def _restarted_latest(m: MemoryMedium, now: int, retention: Retention) -> list[Any]:
    """What a store restarted on `m` at `now` answers to `latest({})`; `m` is left as is."""
    with _store(copy_of(m), Clock(now), retention) as restarted:
        return restarted.latest({})


# The rule (ADR 0029, amendment): the live `latest` answers exactly what a restart at the
# same moment would. A restart rebuilds the newest samples by replaying the
# retained segments, then evicts by the clock (a snapshot carries newest
# times, for the out-of-order guard, but no sample).


@pytest.mark.parametrize(("now", "kept"), [(1100, True), (1101, False)])
def test_an_idle_shards_latest_is_what_a_restart_answers(now: int, *, kept: bool) -> None:
    # No write after the sample, so no roll and no eviction: the TTL passes
    # in silence. At the cutoff exactly (1100 - 100 = 1000) the sample is
    # kept, one ms later it is not, live and restarted alike: the restart's
    # evict_before keeps a sample at the cutoff, and `latest` must too.
    m, clock = MemoryMedium(), Clock(1000)
    retention = Retention(ttl_ms=100)
    with _store(m, clock, retention) as s:
        s.append(_host("a"), 1000, 1.0)
        clock.now = now
        live = s.latest({})
        assert live == _restarted_latest(m, now, retention)
        assert [x for _, _, x in live] == ([Sample(1000, 1.0)] if kept else [])


def test_latest_forgets_a_series_whose_segment_a_disk_limit_deleted() -> None:
    # Within the TTL, the disk limit deletes the oldest segment, which holds
    # host a's only sample: a restart replays no sample of a, so the live
    # `latest` must not answer with it either. Host b keeps its newest.
    retention = Retention(ttl_ms=10**9)
    dry = MemoryMedium()
    with _store(dry, Clock(1), retention) as s:
        for t in (1, 2, 3):
            s.append(_host("b" if t > 1 else "a"), t, float(t))
    m, clock = MemoryMedium(), Clock(1)
    limited = Retention(ttl_ms=10**9, max_disk_bytes=_size(dry))
    with _store(m, clock, limited) as s:
        s.append(_host("a"), 1, 1.0)
        for t in range(2, 9):
            clock.now = t
            s.append(_host("b"), t, float(t))
        assert _forced(s)  # a disk limit deleted segments within the TTL
        live = s.latest({})
        assert live == _restarted_latest(m, clock.now, limited)
        assert [dict(labels.pairs)["host"] for _, labels, _ in live] == ["b"]


def _resent(store: TimeSeriesStore, sample: tuple[dict[str, str], int, float]) -> tuple[Any, ...]:
    """What a batch of one resent sample gets: refused (and as what), a
    duplicate, or written."""
    result = store.append_batch([sample])
    return (
        [type(error).__name__ for _, error in result.rejected],
        list(result.duplicates),
        len([lsn for lsn in result.lsns if lsn is not None]),
    )


def test_a_resend_from_a_segment_a_disk_limit_deleted_is_answered_as_after_a_restart() -> None:
    # A disk limit deletes the oldest segments within the TTL; host b
    # has a sample there and newer ones after. A store restarted now has
    # only the newer ones, so a resend of the deleted one is out of order
    # (b's newest time is later); the live store must answer the same, not
    # find it in memory and take it as a duplicate.
    retention = Retention(ttl_ms=10**9)
    dry = MemoryMedium()
    with _store(dry, Clock(1), retention) as s:
        for t in (1, 2, 3):
            s.append(_host("b"), t, float(t))
    m, clock = MemoryMedium(), Clock(1)
    limited = Retention(ttl_ms=10**9, max_disk_bytes=_size(dry))
    with _store(m, clock, limited) as s:
        for t in range(1, 9):
            clock.now = t
            s.append(_host("b"), t, float(t))
        # The segment of b's sample at t=1 went, within the TTL: forced.
        assert _starts(s)[0] > 0
        assert _forced(s)
        resend = (_host("b"), 1, 1.0)
        with _store(copy_of(m), Clock(clock.now), limited) as restarted:
            expected = _resent(restarted, resend)
        assert _resent(s, resend) == expected == (["OutOfOrderSample"], [], 0)


def test_a_restart_does_not_bring_evicted_samples_back() -> None:
    A = {"__name__": "a"}
    # The newest closed segment is kept whatever its age, so it can hold
    # samples past the TTL; recovery replays it, then evicts them again.
    m = MemoryMedium()
    clock = Clock(1)
    with _store(m, clock, Retention(ttl_ms=10), segment_size=400) as s:
        for t in range(1, 30):
            clock.now = t
            s.append({"__name__": "a"}, t, 1.0)
        count, t = len(log_of(s).segments()), 95
        while len(log_of(s).segments()) == count:  # until the next roll
            clock.now = t
            s.append_batch([({"__name__": "a"}, t, 1.0), ({"__name__": "b"}, t, 1.0)])
            t += 1
        # Both go on, so neither is dropped; a's old samples are evicted.
        assert min(x.timestamp for _, _, x in s.held(A)) >= 95 - 10
        # The newest closed segment holds a's samples up to 29 (and b's at 95).
        old = [r for r in log_of(s).replay(0) if holds(r, SampleAppended)]
        assert old[0].event.sample.timestamp < 95 - 10
    with _store(m.crash(), clock, Retention(ttl_ms=10), segment_size=400) as s:
        assert min(x.timestamp for _, _, x in s.held(A)) >= 85
    with _store(m.crash(), clock, None, segment_size=400) as s:
        # without retention, nothing is evicted by time (by position it
        # still is: memory is the hot tail, which here starts before 85)
        assert min(x.timestamp for _, _, x in s.held(A)) < 85


def test_a_series_drops_only_samples_before_the_cutoff() -> None:
    series = Series(SeriesId(1), Labels.of(CPU))
    for t in (1, 2, 3, 5):
        series.append(Sample(t, 0.0), t)
    series.evict_before(3)
    assert [x.timestamp for x in series.samples] == [3, 5]
    series.evict_before(10)
    assert series.samples == []
    series.append(Sample(1, 0.0), 6)  # the series alone no longer guards; the registry does


def test_the_registry_keeps_definitions_and_newest_times() -> None:
    registry = SeriesRegistry()
    registry.apply(SeriesDefined(SeriesId(1), Labels.of(CPU)), 0)
    registry.apply(SampleAppended(SeriesId(1), Sample(5, 1.0)), 1)
    registry.evict_before(6)
    assert registry.labels() == {SeriesId(1): Labels.of(CPU)}
    assert registry.last_timestamps() == {SeriesId(1): 5}
    assert registry.latest({}) == []


def test_bounds_are_checked_before_a_series_is_defined() -> None:
    registry = SeriesRegistry()
    scratchpad = registry.scratchpad(oldest=10, newest=20)
    with pytest.raises(TooOld):
        scratchpad.record(Labels.of(CPU), Sample(9, 1.0))
    with pytest.raises(TooFarInFuture):
        scratchpad.record(Labels.of(CPU), Sample(21, 1.0))
    [definition, _] = scratchpad.record(Labels.of(CPU), Sample(10, 1.0))
    assert isinstance(definition, SeriesDefined)
    assert definition.series_id == SeriesId(1)


# --- series past the TTL are dropped at the roll (docs/adr/0030) -------------------


def _host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def _drops_seen(recorder: Recorder) -> list[SeriesDropped]:
    return [e for e in recorder.events if isinstance(e, SeriesDropped)]


def test_a_series_past_the_ttl_is_dropped_at_the_next_roll() -> None:
    clock, recorder = Clock(1000), Recorder()
    with _store(MemoryMedium(), clock, Retention(ttl_ms=100), [recorder]) as s:
        s.append(_host("a"), 1000, 1.0)
        s.append(_host("b"), 1000, 1.0)
        clock.now = 1200  # a's newest sample is past the TTL now...
        assert _drops_seen(recorder) == []  # ...but nothing goes before the next roll
        s.append(_host("b"), 1200, 1.0)
        assert _drops_seen(recorder) == [SeriesDropped((SeriesId(1),), DropReason.TTL, "", 1200)]
        assert [labels for _, labels, _ in s.latest(CPU)] == [Labels.of(_host("b"))]


def test_a_quiet_shard_s_closing_is_delivered_before_the_rolling_call_returns() -> None:
    clock, receiver = Clock(1000), restart_tools.Receiver()
    hot = [Check("hot", CPU, 50.0)]
    with _store(MemoryMedium(), clock, Retention(ttl_ms=100), hot, receiver) as s:
        s.append(_host("a"), 1000, 99.0)
        s.append(_host("b"), 1000, 1.0)
        clock.now = 1200
        s.append(_host("b"), 1200, 1.0)  # the last write: its roll drops a
        assert [(n.to_state, n.cause) for n in receiver.sent] == [
            (Alert.State.FIRING, Cause.SAMPLE),
            (Alert.State.OK, Cause.SERIES_DROPPED),
        ]
        assert s.owed == ()


def test_a_firing_series_past_the_ttl_closes_its_alert_with_the_drop_as_cause() -> None:
    clock, receiver, recorder = Clock(1000), restart_tools.Receiver(), Recorder()
    hot: list[Projection] = [Check("hot", CPU, 50.0), recorder]
    with _store(MemoryMedium(), clock, Retention(ttl_ms=100), hot, receiver) as s:
        s.append(_host("a"), 1000, 99.0)
        s.append(_host("b"), 1000, 1.0)
        clock.now = 1200
        s.append(_host("b"), 1200, 1.0)
        s.roll_and_retain()
        [drop] = _drops_seen(recorder)
    assert [(n.to_state, n.cause) for n in receiver.sent] == [
        (Alert.State.FIRING, Cause.SAMPLE),
        (Alert.State.OK, Cause.SERIES_DROPPED),
    ]
    closed = receiver.sent[1]
    assert (closed.value, closed.timestamp, closed.series_id) == (None, drop.at, SeriesId(1))


@pytest.mark.parametrize(("now", "dropped"), [(1100, False), (1101, True)])
def test_a_series_is_dropped_only_when_its_newest_sample_is_before_the_cutoff(
    now: int, *, dropped: bool
) -> None:
    # The same comparison as the registry's eviction and the segments': a
    # sample exactly at now - ttl is within the TTL.
    clock, recorder = Clock(1000), Recorder()
    with _store(MemoryMedium(), clock, Retention(ttl_ms=100), [recorder]) as s:
        s.append(_host("a"), 1000, 1.0)
        clock.now = now
        s.append(_host("b"), now, 1.0)
        assert bool(_drops_seen(recorder)) is dropped


def test_without_retention_no_series_is_dropped() -> None:
    clock, recorder = Clock(10**12), Recorder()
    with _store(MemoryMedium(), clock, None, [recorder]) as s:
        s.append(_host("a"), 1, 1.0)
        s.append(_host("b"), 2, 1.0)
        clock.now *= 2
        s.append(_host("b"), 3, 1.0)
        assert _drops_seen(recorder) == []
        assert len(s.latest(CPU)) == 2


def test_all_the_series_past_the_ttl_go_in_one_record_and_none_means_no_record() -> None:
    m = MemoryMedium()
    clock, recorder = Clock(1000), Recorder()
    with _store(m, clock, Retention(ttl_ms=100), [recorder]) as s:
        for name in "abc":
            s.append(_host(name), 1000, 1.0)
        clock.now = 1050
        s.append(_host("d"), 1050, 1.0)
        assert _drops_seen(recorder) == []  # roll after roll, nothing is past the TTL
        clock.now = 1200
        s.append(_host("d"), 1200, 1.0)
        assert [d.series_ids for d in _drops_seen(recorder)] == [
            (SeriesId(1), SeriesId(2), SeriesId(3))
        ]
        s.append(_host("d"), 1201, 1.0)  # the next roll: d is the only one, and recent
        assert len(_drops_seen(recorder)) == 1


def test_a_restart_decides_nothing_the_next_roll_does() -> None:
    # The decision uses the wall clock, so recovery never makes it: a start
    # replays the drops the log holds and no more. Retention is off in the
    # first run, so the series are old, undropped, in the log.
    m = MemoryMedium()
    with _store(m, Clock(1000), None) as s:
        s.append(_host("a"), 1000, 1.0)
        s.append(_host("b"), 1000, 1.0)
    recorder = Recorder()
    clock = Clock(5000)
    with _store(m.crash(), clock, Retention(ttl_ms=100), [recorder]) as s:
        assert _drops_seen(recorder) == []
        # (latest has nothing: the start evicted their old samples)
        assert set(restart_tools.snapshot_now(s).last_timestamps) == {SeriesId(1), SeriesId(2)}
        s.append(_host("c"), 5000, 1.0)  # the next roll
        assert [d.series_ids for d in _drops_seen(recorder)] == [(SeriesId(1), SeriesId(2))]
        assert set(restart_tools.snapshot_now(s).last_timestamps) == {SeriesId(3)}


def test_a_dropped_series_stays_dropped_after_a_restart() -> None:
    m = MemoryMedium()
    clock = Clock(1000)
    with _store(m, clock, Retention(ttl_ms=100)) as s:
        s.append(_host("a"), 1000, 1.0)
        s.append(_host("b"), 1000, 1.0)
        clock.now = 1200
        s.append(_host("b"), 1200, 1.0)
    for log in (LogWriter, FullReplay):
        with _store(m.crash(), clock, Retention(ttl_ms=100), log=log) as s:
            assert [labels for _, labels, _ in s.latest(CPU)] == [Labels.of(_host("b"))]


def test_every_failure_around_a_ttl_drop_recovers_without_losing_or_inventing() -> None:
    # a fires, then stops; b goes on past the TTL: the roll drops a. The
    # recovering store has no retention, so only a drop the log holds counts.
    # After any crash the drop is whole or not there: either a is alive (its
    # FIRING owed or delivered) or gone, its closing owed or delivered.
    def hot() -> list[Any]:
        return [Check("hot", CPU, 50.0)]

    clock = Clock()

    receiver = restart_tools.Receiver()

    def scenario(m: MemoryMedium) -> None:
        nonlocal receiver
        clock.now = 1000
        receiver = restart_tools.Receiver(fail_on=(2,))  # the closing waits a turn
        with _store(m, clock, Retention(ttl_ms=100), hot(), receiver, segment_size=64) as s:
            s.append(_host("a"), 1000, 99.0)
            s.append(_host("b"), 1000, 1.0)
            clock.now = 1200
            s.append(_host("b"), 1200, 1.0)
            s.append(_host("b"), 1201, 1.0)

    def check(m: MemoryMedium) -> None:
        with _store(m, Clock(1201), None, hot(), restart_tools.down(), segment_size=64) as s:
            records = list(log_of(s).replay(0))
            # No check is removed here: every notification owed is a transition.
            assert all(isinstance(n, AlertTransition) for n in s.owed)
            owed = {(n.to_state, n.cause, n.lsn) for n in s.owed if isinstance(n, AlertTransition)}
            sent = {(n.to_state, n.cause, n.lsn) for n in receiver.sent}
            alive = {labels for _, labels, _ in s.latest(CPU)}
        fired = [
            r.lsn
            for r in records
            if isinstance(r.event, SampleAppended) and r.event.series_id == SeriesId(1)
        ]
        drops = [r for r in records if holds(r, SeriesDropped)]
        assert {(state, cause) for state, cause, _ in owed} <= {
            (Alert.State.FIRING, Cause.SAMPLE),
            (Alert.State.OK, Cause.SERIES_DROPPED),
        }
        for lsn in fired:
            assert (Alert.State.FIRING, Cause.SAMPLE, lsn) in sent | owed
        for drop in drops:
            assert drop.event.reason is DropReason.TTL
            assert drop.event.series_ids == (SeriesId(1),)
            assert Labels.of(_host("a")) not in alive
            assert (Alert.State.OK, Cause.SERIES_DROPPED, drop.lsn) in sent | owed
        if not drops and fired:
            assert Labels.of(_host("a")) in alive

    # The scenario does drop a, once, without any crash.
    whole = MemoryMedium()
    scenario(whole)
    with _store(whole, Clock(1201), None, hot(), restart_tools.down(), segment_size=64) as s:
        assert [
            r.event.reason for r in log_of(s).replay(0) if isinstance(r.event, SeriesDropped)
        ] == [DropReason.TTL]
    assert for_each_failure(scenario, check, deletes=True) > 10


# --- alerts whose series' history is gone ----------------------------------------


def test_an_alert_resolves_after_its_series_history_is_gone() -> None:
    m = MemoryMedium()
    clock = Clock(1000)

    def hot() -> list[Check]:
        return [Check("hot", CPU, 50.0)]

    receiver = restart_tools.Receiver()
    with _store(m, clock, Retention(ttl_ms=100), hot(), receiver) as s:
        s.append(CPU, 1000, 99.0)  # FIRING, delivered
        s.append({**CPU, "host": "x"}, 1000, 1.0)
        clock.now = 2000
        # Still firing: a silent series would be dropped, closing its alert.
        s.append(CPU, 2000, 99.0)
        s.append(CPU, 2001, 99.0)
        # The segment defining the firing series is gone; the catalog keeps it.
        assert _starts(s)[0] > 0
    receiver = restart_tools.Receiver()
    with _store(m.crash(), clock, Retention(ttl_ms=100), hot(), receiver) as s:
        s.append(CPU, 2002, 1.0)
    assert [(n.check, n.to_state) for n in receiver.sent] == [("hot", Alert.State.OK)]


def test_a_subscribed_check_s_alert_is_closed_after_its_history_is_gone() -> None:
    # A check added at runtime whose FIRING went out, and whose samples
    # behind it are gone. A start that configures it restores its state
    # from the snapshot (it has a section there), so the alert stays FIRING
    # and resolves with the next sample; a start that doesn't closes it.
    # Never left open either way.

    def sub() -> Check:
        return Check("sub", CPU, 50.0)

    for configured, expected in (
        ([sub()], [("AlertTransition", Alert.State.OK)]),
        ([], [("CheckRemoved", Alert.State.OK)]),
    ):
        m = MemoryMedium()
        clock = Clock(1000)
        with _store(m, clock, Retention(ttl_ms=100), [], restart_tools.Receiver()) as s:
            s.append(CPU, 999, 1.0)
            s.subscribe(sub())
            s.append(CPU, 1000, 99.0)  # the subscribed check's FIRING goes out
            clock.now = 2000
            for t in (1950, 1951, 1952):
                s.append(CPU, t, 99.0)
            assert _starts(s)[0] > 0
        receiver = restart_tools.Receiver()
        with _store(m.crash(), clock, Retention(ttl_ms=100), configured, receiver) as s:
            s.append(CPU, 2000, 1.0)
        states = [(type(n).__name__, getattr(n, "to_state", Alert.State.OK)) for n in receiver.sent]
        assert states == expected


# --- the RETENTION_FORCED record --------------------------------------------------


def test_a_retention_forced_record_round_trips() -> None:
    event = RetentionForced(4096, 8192, "max_disk_bytes", 1_700_000_000_000)
    payload = encode_retention_forced(event)
    assert list(decode_record(64, RecordType.RETENTION_FORCED, payload)) == [Recorded(64, event)]


def test_a_retention_forced_range_is_never_empty() -> None:
    with pytest.raises(ValueError, match=r"not a range of LSNs: \[10, 10\)"):
        RetentionForced(10, 10, "max_disk_bytes", 0)
    with pytest.raises(ValueError, match=r"not a range of LSNs: \[-1, 10\)"):
        RetentionForced(-1, 10, "max_disk_bytes", 0)


_GOOD = encode_retention_forced(RetentionForced(0, 10, "x", 0))


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        (_GOOD[:10], "truncated"),
        (_GOOD[:-1], "truncated string"),
        (_GOOD + b"\x00", "trailing"),
        (
            encode_retention_forced(RetentionForced(5, 10, "x", 0)).replace(b"\x05", b"\x0b", 1),
            "range",
        ),
    ],
)
def test_a_damaged_retention_forced_record_is_corruption(payload: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        list(decode_record(0, RecordType.RETENTION_FORCED, payload))


# --- a failure at every write around a retention pass ------------------------------

_TTL = 4


def _values() -> list[float]:
    # Both checks' alerts fire, resolve and fire again.
    return [99.0, 99.0, 99.0, 10.0, 10.0, 10.0, 99.0, 99.0, 99.0, 10.0]


def _limit() -> int:
    """A disk limit that forces some deletions the TTL wouldn't make yet."""
    m = MemoryMedium()
    with _store(m, Clock(1), Retention(ttl_ms=10**9), restart_tools.default_checks()) as s:
        for t in (1, 2, 3, 4):
            s.append(CPU, t, 99.0)
    return _size(m)


def _forced_run(
    m: MemoryMedium,
    returned: list[tuple[int, int]],
    clock: Clock,
    limit: int,
    receiver: restart_tools.Receiver,
    recorder: Recorder | None = None,
) -> TimeSeriesStore:
    returned.clear()
    clock.now = 1
    checks = [*restart_tools.default_checks(), *([recorder] if recorder else [])]
    store = _store(m, clock, Retention(_TTL, max_disk_bytes=limit), checks, receiver)
    for t, value in enumerate(_values(), 1):
        clock.now = t
        lsn = store.append(CPU, t, value)
        assert lsn is not None
        returned.append((t, lsn))
    return store


def test_every_failure_around_retention_recovers_without_losing_or_inventing() -> None:
    limit = _limit()
    reference = restart_tools.Receiver(fail_on=(2,))
    appended: list[tuple[int, int]] = []
    store = _forced_run(MemoryMedium(), appended, Clock(), limit, reference)
    decided = {restart_tools.key(n) for n in (*reference.sent, *store.owed)}
    # The scenario exercises both: deletions the disk limit forced, and
    # deletions of segments past the TTL alone.
    forced = [f for f in _forced(store) if f.reason == "max_disk_bytes"]
    gone = [lsn for _, lsn in appended if lsn < _starts(store)[0]]
    assert any(f.start <= lsn < f.end for lsn in gone for f in forced)
    assert any(not any(f.start <= lsn < f.end for f in forced) for lsn in gone)
    returned: list[tuple[int, int]] = []
    clock = Clock()
    receiver = restart_tools.Receiver()
    # What the scenario's store dispatched: a RetentionForced is dispatched
    # once durable, before its delete. The log alone can't say: a record
    # goes when its own segment is deleted later.
    recorder = Recorder()

    def scenario(m: MemoryMedium) -> None:
        nonlocal receiver
        recorder.events.clear()
        receiver = restart_tools.Receiver(fail_on=(2,))
        _forced_run(m, returned, clock, limit, receiver, recorder).close()

    def check(m: MemoryMedium) -> None:
        now = Clock(clock.now)
        seen = Recorder()  # what this start replays and forces itself
        retention = Retention(_TTL, max_disk_bytes=limit)
        with _store(
            m, now, retention, [*restart_tools.default_checks(), seen], restart_tools.down()
        ) as s:
            first = _starts(s)[0]
            records = list(log_of(s).replay(0))
            samples = {
                r.lsn: r.event.sample.timestamp
                for r in records
                if isinstance(r.event, SampleAppended)
            }
            logged = [r.event for r in records if isinstance(r.event, RetentionForced)]
            owed = {restart_tools.key(n) for n in s.owed}
        forced = [e for e in (*recorder.events, *seen.events) if isinstance(e, RetentionForced)]
        assert set(logged) <= set(forced)
        # (1) every deletion's fact is true of the log: its range is gone,
        # also when the crash came between the record and the delete.
        assert all(f.end <= first and f.reason in ("ttl", "max_disk_bytes") for f in forced)
        # (2) nothing lost within retention: a returned sample is readable,
        # past the TTL, or in a range a RetentionForced records.
        for t, lsn in returned:
            assert (
                lsn in samples or t < now.now - _TTL or any(f.start <= lsn < f.end for f in forced)
            ), (t, lsn)
        # (3) nothing invented: only the scenario's samples and decisions.
        assert set(samples.values()) <= set(range(1, len(_values()) + 1))
        assert owed <= decided
        # (4) every decision of a durable sample (returned, or still in the
        # log) went out or is owed. What went out is asked of the receiver: its
        # Delivered may be gone with its segment.
        sent = {restart_tools.key(n) for n in receiver.sent}
        durable = set(samples) | {lsn for _, lsn in returned}
        for k in decided:
            if k[3] in durable:
                assert k in sent | owed, k

    assert for_each_failure(scenario, check, deletes=True) > 40


# --- the equivalence, as a state machine -------------------------------------------

_MACHINE_TTL = 3
_QUIET_LIMIT = 60


class KeepAll(snap.Reference):
    """The reference's log: replays everything and deletes nothing, though told to;
    and compacts nothing, though told to (KeepingLog, through snap.Reference).

    Which segments it lists, and which is compactable, follow from its own
    store's retention: those past every segment the store told it to delete.
    That store runs the same Retention on the same clock and log, so it
    tells the deletes the subject makes, each with its RetentionForced
    first (the retention pass of TimeSeriesStore.roll_and_retain); `gone`, which the machine keeps across
    restarts as it keeps the media, is the start of the first segment after
    the last one told. Listed from there only, so each delete is told once
    and its fact written once, at the subject's LSN: a reference that still
    listed a kept segment would be told again at every later roll, and
    write a fact the subject doesn't. Options were reading where the
    subject's log begins (the reference's answer then came from the
    subject, so equal answers proved nothing) or recomputing the TTL rule
    from the clock (it answers for now, while the subject deleted at its
    last roll: a segment past the TTL since then is still the subject's).

    Its recovery finds every segment it was told to delete still there, the
    facts that removed them from the manifest in segments long closed: the
    leftovers a full read of a log that keeps its `.seg` files tolerates
    (`keeps_segs`, which KeepingLog passes) are every one of those, not only
    the active segment's.

    A delete told of the open job's segment cancels the job, as the
    subject's delete does: the store forgets it in both.
    """

    class Log(KeepingLog):
        """The LogWriter inside (FullReplay.Log): its listing, deletes and
        compactions keep that log's files, whatever it is told."""

        def __init__(self, *args: Any, gone: list[int], **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._first_kept = gone
            self._begun: int | None = None  # the last job's segment, open or over

        @override
        def segments(self) -> list[SegmentInfo]:
            return [s for s in super().segments() if s.start >= self._first_kept[0]]

        @override
        def delete_segment(self, start: int) -> None:
            # The segment stays; its memory went with its fact's dispatch
            # (SeriesRegistry.apply), in the reference's store as in the
            # subject's, and a replay of either dispatches that fact again.
            starts = [s.start for s in self.segments()]
            self._first_kept[0] = max(self._first_kept[0], starts[starts.index(start) + 1])
            if self._begun == start:
                self.abort_compaction()  # nothing, if that job is over

        @override
        def begin_compaction(self, start: int) -> None:
            super().begin_compaction(start)
            self._begun = start

        @override
        def compactable(self) -> int | None:
            if super().compactable() is None:  # a job is open, or every segment is compacted
                return None
            starts = [s.start for s in self.segments()]
            done = {entry.start for entry in self.manifest() if entry.compacted}
            return next((s for s in starts[:-2] if s not in done), None)


class RetentionEquivalence(snap.SnapshotEquivalence):
    """The snapshot machine (tests/test_snapshots.py) with retention: the
    subject restarts from snapshots and deletes segments past a TTL at every
    roll; the reference replays the whole log and deletes none (it has the same
    retention, so it decides the same drops, but its log ignores the deletes).
    Same input, same checks: the same notifications, check states and bytes,
    but for the oldest segments the subject deleted.

    Wall time follows the data, one batch per ms and no NaN. Most batches
    have every host, so every series has a sample per ms within the TTL.
    That mattered for checks that start (a new config, a subscribe) while
    they warmed up from the retained log: their state depends on the last
    three samples at most, so a TTL of 3 ms let them reach the reference's.
    They now warm up from the hot tail, which retention never deletes, and
    the reference's checks are held to the same hot tail (restart_tools.warming_from),
    so the TTL no longer bounds what a warm-up sees; the rules keep every
    host anyway, which keeps the drops below to the `quiet` rule's. No NaN
    had the same reason (a NaN run let a starting check's memory reach past
    the TTL, see the NaN test); that reason is gone too, and NaN stays out
    only to keep the machine's input what it was.
    A `quiet` batch has h0 alone: the other hosts' series fall silent, and
    past the TTL a roll drops them (docs/adr/0030), on both stores alike.

    Scraping clusters as in the snapshot machine, with leaders that must outlive the
    segments their changes were in: only the snapshots carry them past
    retention (docs/adr/0034).

    Compaction as in the snapshot machine (its `compaction_*` rules): retention
    then deletes `.col` segments as it deletes `.seg` ones, and the segment
    of an open job, which cancels it; and the subject's kept segments
    compare with the reference's through what they expand to.
    """

    # Not cpu: a cluster's series has a sample only when its leader sends, so
    # it is often silent, and a silent series seen by checks breaks warm-up
    # (see quiet). The leaders are what is tested here, not the checks.
    SCRAPED: ClassVar[dict[str, str]] = {"__name__": "ha"}

    def __init__(self) -> None:
        # KeepAll's `gone`, kept here as the media are: a restart's new log
        # must not forget what retention deleted before it. Set before the
        # base class starts the stores.
        self.gone = [0]
        super().__init__()

    @override
    def start(self) -> None:
        checks = self._checks()  # the reference's held to their start's hot tail
        logs: tuple[EventLog[Encoded], EventLog[Encoded]] = (
            LogWriter(self.media[0], snap.SIZE, new_log_id=lambda: LOG),
            KeepAll(
                self.media[1],
                snap.SIZE,
                new_log_id=lambda: LOG,
                gone=self.gone,
            ),
        )
        self.stores = [
            with_log(
                delivering(
                    TimeSeriesStore(
                        log,
                        configured,
                        clock=lambda: self.t,
                        retention=Retention(_MACHINE_TTL),
                        scrapers=snap.SCRAPERS_CONFIGS[self.scrapers],
                    ),
                    n,
                    lambda: self.t,
                ),
                log,
                m,
            )
            for log, m, n, configured in zip(logs, self.media, self.receivers, checks, strict=True)
        ]

    @override
    @rule(values=st.lists(st.sampled_from([10.0, 60.0, 99.0]), min_size=3, max_size=3))
    def append(self, values: list[float]) -> None:
        super().append(values)

    # With every host, as append: see quiet.
    @override
    @rule(values=st.lists(st.sampled_from([10.0, 60.0, 99.0]), min_size=3, max_size=3))
    def raise_in_apply(self, values: list[float]) -> None:
        super().raise_in_apply(values)

    # With every host: a ms without them would leave the gap in their series
    # that warm-up can't see past (see quiet).
    @rule(
        cluster=st.sampled_from(["c1", "c2"]),
        replica=st.sampled_from(["a", "b"]),
        late=st.integers(0, 1),
        value=st.sampled_from([10.0, 99.0]),
    )
    @override
    def replica_sends(self, cluster: str, replica: str, late: int, value: float) -> None:
        batch = self._batch([value] * 3)
        batch.append(self._replica_sample(cluster, replica, late, value))
        for store in self.stores:
            store.append_batch(batch)

    # A batch with every host, then many series more within the same ms:
    # segments fill without time passing, so more of them are within the
    # TTL than the usual three. That is what lets retention delete an older
    # `.col` while a newer segment's job is open (the steered test below
    # makes the case; this rule lets random runs reach it). Not cpu, as the
    # pairs: the extra series fall silent until the next wide batch, and
    # checks are not what this is about.
    @rule(extra=st.integers(4, 12))
    def wide(self, extra: int) -> None:
        self.append([99.0, 10.0, 60.0])
        batch = [({"__name__": "wide", "host": f"w{i}"}, self.t, 10.0) for i in range(extra)]
        for store in self.stores:
            store.append_batch(batch)

    # The shard writes nothing for a few ms: no roll, so no eviction, while
    # the TTL's cutoff moves past samples still in memory. A restart then
    # (the inherited rule compares `latest` across it) must answer as the
    # live store did (live equals restart, ADR 0029).
    @rule(ms=st.integers(1, 2 * _MACHINE_TTL))
    def idle(self, ms: int) -> None:
        self.t += ms

    @rule(value=st.sampled_from([10.0, 99.0]))
    def quiet(self, value: float) -> None:
        # h1 and h2 fall silent, and stay so until a roll drops them, on
        # both stores: that is what makes the TTL drop happen. Formerly a
        # silent series not dropped yet would have been seen by the
        # reference's warm-up (its whole log) and not by the subject's (what
        # retention left): the limit of warm-up the NaN test shows. Now both
        # warm up from the same hot tail, which retention never deletes.
        for _ in range(_QUIET_LIMIT):
            super().append([value])
            if len(restart_tools.snapshot_now(self.stores[0]).last_timestamps) == 1:
                return
        reject()  # no roll reached in time: not a case about drops

    @rule(
        values=st.lists(st.sampled_from([10.0, 99.0]), min_size=3, max_size=3),
        n=st.integers(1, 12),
        torn=st.booleans(),
    )
    @override
    def crash_during_a_batch(self, values: list[float], n: int, *, torn: bool) -> None:
        # With every host, as append. Time stays where the lost batch took
        # it: a gap of a ms, as `idle` makes longer ones. It used to go back
        # to the newest durable sample, so the next batch took the lost
        # one's ms; but the stores had already restarted at the later time,
        # and a clock that goes back makes a later restart keep samples the
        # earlier one evicted (found by the `latest` comparison in restart,
        # ADR 0029). No real clock does that. The gap was avoided because a
        # warm-up once read the retained log; it reads the hot tail now.
        super().crash_during_a_batch(values, n, torn=torn)

    @override
    @invariant()
    def the_same(self) -> None:
        subject, reference = self.stores
        sent = [[restart_tools.plain(n) for n in receiver.sent] for receiver in self.receivers]
        assert sent[0] == sent[1]
        assert [restart_tools.plain(n) for n in subject.owed] == [
            restart_tools.plain(n) for n in reference.owed
        ]
        assert restart_tools.checked(subject, self.given[0]) == restart_tools.checked(
            reference, self.given[1]
        )
        assert restart_tools.leaders(subject) == restart_tools.leaders(reference)
        # The newest samples, exactly: the subject deleted segments and
        # restarts from snapshots, the reference replays all it keeps
        # (ADR 0029: both answer what a restart would, so the same).
        assert restart_tools.latest(subject) == restart_tools.latest(reference)
        assert restart_tools.held(subject) == restart_tools.held(reference)
        # Each `.col` of the subject as the `.seg` it holds (medium_tools.logical):
        # the reference keeps every segment as WAL under the same facts.
        kept, full = (
            medium_tools.logical(self.media[0], self._open_job()),
            medium_tools.files(self.media[1]),
        )
        # The audit outlives what retention deletes (docs/adr/0031): both
        # stores hold the same entries, in byte-identical files.
        assert list(subject.audit()) == list(reference.audit())
        assert kept[AUDIT] == full[AUDIT]
        segments = [n for n in kept if n.startswith("wal/")]
        assert all(kept[name] == full[name] for name in segments)
        gone = sorted(n for n in full if n.startswith("wal/") and n not in kept)
        assert gone == sorted(n for n in full if n.startswith("wal/"))[: len(gone)]
        # The catalog: the reference never compacts (it deletes no segment,
        # so no drop's segment is ever gone). The subject's is the same
        # bytes until its first compaction, then the same entries but those
        # that may leave: drops below its first segment, with the
        # definitions of the series they named (docs/adr/0030).
        [ours], [theirs] = (
            medium_tools.generations(self.media[0]),
            medium_tools.generations(self.media[1]),
        )
        assert theirs == snap.CATALOG
        if ours == theirs:
            assert kept[ours] == full[theirs]
            return
        first = min(medium_tools.segment_start(n) for n in segments)
        mine = medium_tools.catalog_entries(self.media[0], ours)
        every = medium_tools.catalog_entries(self.media[1], theirs)
        assert mine.items() <= every.items()
        left = {
            series_id
            for lsn, entry in every.items()
            if isinstance(entry, CatalogDrop) and lsn < first
            for series_id in entry.series_ids
        }
        for lsn in every.keys() - mine.keys():
            entry = every[lsn]
            assert lsn < first
            assert isinstance(entry, CatalogDrop) or entry.series_id in left
            # Never a drop gone while a definition of its series stays: the
            # series would come back from the catalog alone, undropped.
            if isinstance(entry, CatalogDrop):
                assert not [
                    kept
                    for kept in mine.values()
                    if isinstance(kept, SeriesDefined) and kept.series_id in entry.series_ids
                ]


TestRetentionEquivalence = RetentionEquivalence.TestCase
TestRetentionEquivalence.settings = settings(
    max_examples=100, stateful_step_count=30, deadline=None
)


def test_the_retention_machine_lets_nobody_report_what_only_one_store_lived_to_decide() -> None:
    # Found by the machine: the subject dies as its retention writes a new catalog, which the
    # reference never does. The alert is of a check added while running, so no start owes it.
    machine = RetentionEquivalence()
    try:
        machine.append([10.0, 10.0, 10.0])
        machine.subscribe()
        machine.drop(note="", number=0)
        machine.quiet(10.0)
        machine.idle(3)
        machine.crash_during_a_batch([10.0, 10.0, 99.0], 9, torn=False)
        machine.the_same()
    finally:
        machine.teardown()


def test_the_retention_machine_deletes_segments() -> None:
    machine = RetentionEquivalence()
    for _ in range(12):
        machine.append([99.0, 10.0, 60.0])
        machine.the_same()
    machine.restart(2)  # a new check warms up from what is left
    machine.the_same()
    machine.crash_during_a_batch([99.0, 99.0, 99.0], 1, torn=False)
    machine.the_same()
    assert (
        len(medium_tools.segments(machine.media[0]))
        < len(medium_tools.segments(machine.media[1])) - 3
    )
    machine.teardown()


def test_the_retention_machine_drops_series() -> None:
    machine = RetentionEquivalence()
    for _ in range(4):
        machine.append([99.0, 10.0, 60.0])
        machine.the_same()
    machine.quiet(99.0)  # h1 and h2 fall silent, then a roll drops them
    machine.the_same()
    for store in machine.stores:
        drops = [r.event for r in log_of(store).replay(0) if isinstance(r.event, SeriesDropped)]
        assert [d.reason for d in drops] == [DropReason.TTL]
        assert drops[0].series_ids == (SeriesId(2), SeriesId(3))
    machine.append([10.0, 10.0, 10.0])  # the same labels again: new series
    machine.restart(2)
    machine.the_same()
    # Every series dropped, then a crash: time must not go back to 0.
    machine.drop(0, "")
    machine.drop(1, "")
    machine.drop(2, "")
    now = machine.t
    machine.crash_during_a_batch([99.0, 99.0, 99.0], 1, torn=False)
    assert machine.t >= now
    machine.the_same()
    machine.teardown()


def test_the_retention_machine_keeps_a_drop_closing_owed_past_its_segment() -> None:
    # Found in review: a drop's closing still owed when retention deletes
    # the drop's segment, nothing audited after the drop, then a restart
    # from a snapshot: the catch-up took the owed closing without its drop.
    machine = RetentionEquivalence()
    for _ in range(3):
        machine.append([10.0, 99.0, 10.0])
    machine.deliver()
    machine.receiver_goes_down_or_up()
    machine.drop(1, "decommissioned")
    for _ in range(30):
        machine.append([10.0, 10.0, 10.0])
    assert len(medium_tools.segments(machine.media[0])) < len(
        medium_tools.segments(machine.media[1])
    )
    machine.restart(1)
    machine.the_same()
    machine.teardown()


def test_the_retention_machine_compacts_the_catalog() -> None:
    # What the quiet rule is there for, at the catalog: h1's and h2's drop
    # ages out with its segment, and the subject's next roll compacts, while
    # the reference, which deletes nothing, never does.
    machine = RetentionEquivalence()
    for _ in range(4):
        machine.append([99.0, 10.0, 60.0])
    machine.quiet(99.0)
    for _ in range(20):
        if medium_tools.generations(machine.media[0]) != [snap.CATALOG]:
            break
        machine.append([99.0, 10.0, 60.0])
        machine.the_same()
    else:
        pytest.fail("the subject never compacted its catalog")
    assert medium_tools.generations(machine.media[1]) == [snap.CATALOG]
    machine.restart(2)
    machine.the_same()
    machine.crash_during_a_batch([99.0, 99.0, 99.0], 1, torn=False)
    machine.the_same()
    machine.teardown()


def test_retention_keeps_leaders_after_their_records_age_out() -> None:
    # c1's leader was elected in a segment retention deleted since: the
    # subject knows it from its oldest snapshot alone, and leads as the
    # reference does, which still has the change in its log.
    machine = RetentionEquivalence()
    machine.replica_sends("c1", "a", 0, 10.0)
    machine.replica_sends("c1", "a", 0, 10.0)
    for _ in range(12):
        machine.append([99.0, 10.0, 60.0])
        machine.the_same()
    machine.restart(2)
    machine.the_same()
    subject, reference = machine.stores
    assert _changes(subject) == []
    assert [(c.cluster, c.leader) for c in _changes(reference)] == [("c1", "a")]
    assert restart_tools.leaders(subject) == restart_tools.leaders(reference)
    assert restart_tools.leaders(subject)[0] == {"c1": ("a", 2)}
    machine.replica_sends("c1", "b", 0, 10.0)  # long after a's last: b takes over, on both
    machine.the_same()
    assert restart_tools.leaders(subject)[0]["c1"][0] == "b"
    machine.teardown()


def _changes(store: TimeSeriesStore) -> list[ScrapingLeaderChanged]:
    return [r.event for r in log_of(store).replay(0) if isinstance(r.event, ScrapingLeaderChanged)]


def _churn(log: type[LogWriter], limit: int | None) -> tuple[int, list[Any], list[int]]:
    """A new series every ms, written once: each goes quiet and the TTL drops
    it. Returns how many segments the log kept (counted before the store
    closes: a closed log's files refuse every call), every RetentionForced
    the disk limit made that it dispatched (the log keeps only those whose
    segment is still there; the TTL's own have reason "ttl"), and the log's
    size after every append."""
    clock, recorder = Clock(1), Recorder()
    store = _store(MemoryMedium(), clock, Retention(3, max_disk_bytes=limit), [recorder], log=log)
    sizes = []
    for t in range(1, 200):
        clock.now = t
        store.append(_host(f"h{t}"), t, 1.0)
        sizes.append(log_of(store).size())
    kept = len(log_of(store).segments())
    store.close()
    forced = [
        e
        for e in recorder.events
        if isinstance(e, RetentionForced) and e.reason == "max_disk_bytes"
    ]
    return kept, forced, sizes


def test_churn_no_longer_makes_the_disk_limit_delete_every_segment() -> None:
    # docs/adr/0029's degenerate case: a catalog that only grows outgrows
    # any limit, and then every roll deletes every closed segment, within
    # its TTL or not. With generations a dropped series leaves the catalog,
    # so under churn the log's size levels off: a limit set above that
    # level forces nothing, where a catalog that only grows ends up forcing
    # every closed segment out at every roll.
    _, _, sizes = _churn(LogWriter, None)
    assert max(sizes[100:]) <= max(sizes[:100])  # levelled off
    limit = 2 * max(sizes)
    _, forced, _ = _churn(LogWriter, limit)
    assert forced == []
    grown, forced, _ = _churn(Uncompacted, limit)
    assert len(forced) > 50
    assert grown == 1  # nothing kept but the active segment


def test_a_nan_value_keeps_a_check_s_memory_past_the_ttl() -> None:
    # A threshold check ignores NaN, so a check that ran throughout keeps
    # the state the 99 decided, past the TTL and past the hot tail: its
    # snapshot section carries it. A new check's warm-up can't see that
    # sample. Not a bug, the limit of warm-up.
    #
    # Before, that limit was the TTL: without retention the new check replayed
    # the 99 and fired. Checks now warm up from the hot tail (docs/adr/0040,
    # "The hot tail"), so the limit is the last two segments, the same with or
    # without retention: retention never deletes them.
    values = [99.0, math.nan, math.nan, math.nan, math.nan, math.nan]
    states = []
    for retention in (None, Retention(ttl_ms=2)):
        m = MemoryMedium()
        clock = Clock()
        ran = Check("hot", CPU, 50.0)
        with _store(m, clock, retention, [ran]) as s:
            lsns = []
            for t, v in enumerate(values, 1):
                clock.now = t
                lsns.append(s.append(CPU, t, v))
            assert lsns[0] is not None
            assert log_of(s).hot_tail_start() > lsns[0]
        restored, fresh = Check("hot", CPU, 50.0), Check("new", CPU, 50.0)
        with _store(copy_of(m), clock, retention, [restored], restart_tools.down()):
            pass
        with _store(m.crash(), clock, retention, [fresh], restart_tools.down()):
            pass
        states.append([[x.phase for x in c.states().values()] for c in (restored, fresh)])
    # No debounce either way, so FIRING and OK are the only phases reachable.
    assert states == [[[SeriesPhase.FIRING], [SeriesPhase.OK]]] * 2


def test_the_composition_root_passes_retention_on() -> None:
    clock = Clock(1000)
    with open_test_store(MemoryMedium(), clock=clock, retention=Retention(ttl_ms=100)) as s:
        with pytest.raises(TooOld):
            s.append(CPU, 899, 1.0)
        s.append(CPU, 900, 1.0)


def test_the_retention_machine_deletes_an_older_col_under_an_open_job() -> None:
    # The case the random runs reach least: retention deletes compacted
    # segments older than the one whose job is open, and the job goes on.
    # It takes more segments than the TTL usually leaves (three), so batches
    # of extra hosts fill segments within one ms. With a store that forgot
    # its job at any delete, the next slice would answer False (the
    # machine asserts True while the segment is there) and the log's job
    # would stay open: an orphan `.col`, which _logical refuses.
    machine = RetentionEquivalence()

    def wide() -> None:
        machine.append([99.0, 10.0, 60.0])
        batch = [({**restart_tools.CPU, "host": f"w{i}"}, machine.t, 10.0) for i in range(12)]
        for store in machine.stores:
            store.append_batch(batch)

    def segments() -> list[tuple[int, bool]]:
        return [(s.start, s.compacted) for s in log_of(machine.stores[0]).segments()]

    for _ in range(3):
        wide()
    machine.compact()
    machine.compact()
    older = [start for start, compacted in segments() if compacted]
    machine.compaction_begin()
    assert machine.job is not None
    job = machine.job.start
    assert len(older) == 2
    assert job > older[-1]
    machine.compaction_write(1)
    machine.append([99.0, 10.0, 60.0])
    wide()  # a roll at t=5: the TTL's cutoff deletes the two `.col`, not the job's `.seg`
    assert segments()[0] == (job, False)
    machine.the_same()
    machine.compaction_write(None)
    machine.compaction_commit(honest=True)
    assert segments()[0] == (job, True)
    machine.the_same()
    machine.teardown()


def test_the_retention_machine_deletes_compacted_segments() -> None:
    # What the compact rule meets here: retention deleting `.col` segments,
    # and the reference, which deletes nothing, compacting only what the
    # subject still has.
    machine = RetentionEquivalence()
    for _ in range(4):
        machine.append([99.0, 10.0, 60.0])
        machine.compact()
        machine.the_same()
    assert [n for n in medium_tools.segments(machine.media[0]) if n.endswith(".col")]
    for _ in range(8):
        machine.append([99.0, 10.0, 60.0])
        machine.the_same()
    # Retention deleted the compacted ones; the next compaction takes the
    # subject's oldest, which the reference has under an older one it kept.
    assert not [n for n in medium_tools.segments(machine.media[0]) if n.endswith(".col")]
    machine.compact()
    machine.the_same()
    machine.restart(2)
    machine.compact()
    machine.the_same()
    machine.teardown()


def test_a_subscribe_then_a_roll_restores_its_section_at_the_next_start() -> None:
    # A start writes its config into the active segment and never rolls; a
    # delivery rolls it later. With a subscribe just before that delivery and
    # nothing written between, the new snapshot sits at the log end where the
    # subscribed check began, and carries that check's section: the next
    # start restores it. The shrunk case of the machine, run as written.
    machine = RetentionEquivalence()
    try:
        machine.the_same()
        for _ in range(4):
            machine.deliver()
            machine.the_same()
        machine.restart(config=0, scrapers=0)
        machine.the_same()
        machine.subscribe()
        machine.the_same()
        machine.deliver()
        machine.the_same()
        machine.restart(config=5, scrapers=0)
        machine.the_same()
    finally:
        machine.teardown()
