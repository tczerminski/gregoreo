import os
import struct
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

import gregoreo.facts.infrastructure.wal as wal_module
from gregoreo.facts.domain import (
    Delivered,
    Labels,
    LabelTooLong,
    OutOfOrderSample,
    Sample,
    SampleAppended,
    SampleConflict,
    SeriesDefined,
    SeriesId,
    TimeOutOfRange,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Check,
    Duration,
    Notification,
    Samples,
    SeriesPhase,
    SeriesState,
)
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import segment_name
from gregoreo.facts.infrastructure.wal import WriteAheadLog
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests import restart_tools
from tests.delivering import delivering
from tests.stores import (
    definitions,
    disk_events,
    fd_path,
    log_bytes,
    memory_events,
    open_disk_store,
)

FIRING = Alert.State.FIRING
CPU_A = {"__name__": "cpu", "host": "a"}
CPU_B = {"__name__": "cpu", "host": "b"}


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "data"


@pytest.fixture
def syncs(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []
    original = wal_module.sync

    # The segment's syncs only: the catalog syncs its own records, of the
    # definitions a batch brings (LogWriter), after the segment's.
    def counting(fd: int) -> None:
        if fd_path(fd).endswith(".seg"):
            calls.append(fd)
        original(fd)

    monkeypatch.setattr(wal_module, "sync", counting)
    return calls


def _samples(store: TimeSeriesStore, labels: dict[str, str]) -> list[Sample]:
    return [sample for _, _, sample in store.held(labels)]


def records(path: Path) -> list[tuple[int, int]]:
    """(lsn, record type) of every record in the log's one segment."""
    wal = WriteAheadLog(path / segment_name(0))
    try:
        return [(lsn, rtype) for lsn, rtype, _ in wal.recover()]
    finally:
        wal.close()


def events(path: Path) -> list[Any]:
    return disk_events(path)


def test_a_batch_is_one_record_and_one_sync(path: Path, syncs: list[int]) -> None:
    with open_disk_store(path) as store:
        syncs.clear()
        result = store.append_batch([(CPU_A, 1, 0.1), (CPU_B, 1, 0.2), (CPU_A, 2, 0.3)])
        assert len(syncs) == 1
    assert result.rejected == ()
    assert [rtype for _, rtype in records(path)][3:] == [RecordType.EVENTS]  # after the snapshot


@pytest.mark.parametrize("checks", [0, 2], ids=["no decisions", "decisions"])
def test_a_batch_with_decisions_is_one_record_and_one_sync(
    tmp_path: Path, syncs: list[int], checks: int
) -> None:
    # Decisions share their samples' record (docs/adr/0049): a batch whose
    # every sample decides costs the sync a batch that decides nothing costs.
    hot = [
        Check("hot", {"__name__": "cpu"}, 0.5),
        Check("held", {"__name__": "cpu"}, 0.5, debounce=Samples(2)),
    ][:checks]
    path = tmp_path / str(checks)
    # The receiver is down from the first decision on: its one DeliveryFailed
    # is written before the batch measured, and no report after it writes.
    with open_disk_store(path, projections=hot, receiver=restart_tools.down()) as store:
        store.append(CPU_A, 0, 0.9)
        syncs.clear()
        store.append_batch([(CPU_A, 1, 0.9), (CPU_B, 1, 0.9), (CPU_A, 2, 0.1), (CPU_B, 2, 0.9)])
        assert len(syncs) == 1
    kinds = {type(r.event).__name__ for r in events(path)}
    assert bool({"SeriesPhaseChanged", "AlertChanged"} & kinds) is bool(checks)


def test_every_sample_gets_its_own_lsn_and_survives_a_restart(path: Path) -> None:
    with open_disk_store(path) as store:
        result = store.append_batch([(CPU_A, 1, 0.1), (CPU_B, 1, 0.2), (CPU_A, 2, 0.3)])
    lsns = [lsn for lsn in result.lsns if lsn is not None]
    assert len(lsns) == len(result.lsns)
    assert lsns == sorted(set(lsns))

    recovered = events(path)
    assert [type(r.event) for r in recovered] == [
        SeriesDefined,
        SampleAppended,
        SeriesDefined,
        SampleAppended,
        SampleAppended,
    ]
    samples = [r.lsn for r in recovered if isinstance(r.event, SampleAppended)]
    assert samples == list(lsns)
    with open_disk_store(path) as store:
        assert _samples(store, CPU_A) == [Sample(1, 0.1), Sample(2, 0.3)]


def test_a_new_series_is_defined_once_per_batch(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append_batch([(CPU_A, 1, 0.1), (CPU_A, 2, 0.2), (CPU_A, 3, 0.3)])
    defined = [r.event for r in events(path) if isinstance(r.event, SeriesDefined)]
    assert len(defined) == 1


def test_bad_samples_are_rejected_one_by_one_and_leave_no_trace(path: Path) -> None:
    too_long = {"__name__": "x" * 256}
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=5, value=0.1)
        result = store.append_batch(
            [
                (CPU_A, 4, 0.2),  # before the stored one
                (CPU_B, 3, 0.3),
                (CPU_B, 2, 0.4),  # before the one just before it in this batch
                (too_long, 1, 0.5),  # the log can't encode its labels
                (too_long, 2, 0.6),  # and so not this one either
                ({"__name__": "mem"}, 1, 0.7),
            ]
        )
    assert [(i, type(e)) for i, e in result.rejected] == [
        (0, OutOfOrderSample),
        (2, OutOfOrderSample),
        (3, LabelTooLong),
        (4, LabelTooLong),
    ]
    assert [lsn is not None for lsn in result.lsns] == [False, True, False, False, False, True]
    defined = [r.event for r in events(path) if isinstance(r.event, SeriesDefined)]
    # The rejected definition took no ID: mem gets the one after cpu{b}.
    assert [(d.series_id, dict(d.labels.pairs)["__name__"]) for d in defined] == [
        (1, "cpu"),
        (2, "cpu"),
        (3, "mem"),
    ]


def test_an_empty_or_fully_rejected_batch_writes_nothing(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=5, value=0.1)
        size = log_bytes(path)
        assert store.append_batch([]).lsns == ()
        assert store.append_batch([(CPU_A, 4, 0.1)]).lsns == (None,)
        assert log_bytes(path) == size


def test_a_batch_larger_than_a_record_is_split_and_each_part_synced(
    path: Path, syncs: list[int]
) -> None:
    many = [({"__name__": "cpu", "i": str(i)}, 1, 0.5) for i in range(4000)]
    with open_disk_store(path) as store:
        syncs.clear()
        result = store.append_batch(many)
        parts = len(syncs)
    assert parts > 1  # one sync per record, never several records per sync
    start = [RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END]
    assert [rtype for _, rtype in records(path)] == start + [RecordType.EVENTS] * parts
    assert result.rejected == ()
    assert len(set(result.lsns)) == 4000
    with open_disk_store(path) as store:
        assert len(store.latest({"__name__": "cpu"})) == 4000


def test_a_torn_batch_is_lost_whole(path: Path) -> None:
    segment, catalog = path / segment_name(0), path / catalog_name(0)
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=1, value=0.1)
        end, cataloged = os.path.getsize(segment), os.path.getsize(catalog)
        store.append_batch([(CPU_A, 2, 0.2), (CPU_B, 1, 0.3)])
    with open(segment, "r+b") as f:
        f.truncate(os.path.getsize(segment) - 3)  # the crash tore the batch's record
    # ... before the catalog got cpu{b}'s definition: it is written after
    # the WAL record is durable (LogWriter), so a crash that tears the
    # record never leaves the catalog ahead of it.
    os.truncate(catalog, cataloged)

    with open_disk_store(path) as store:
        assert os.path.getsize(segment) == end
        assert _samples(store, CPU_A) == [Sample(1, 0.1)]
        assert [d.labels for d in definitions(store)] == [Labels.of(CPU_A)]
        assert store.latest(CPU_B) == []


def test_checks_decide_the_same_from_a_batch_as_from_single_appends(path: Path) -> None:
    def checks() -> list[Check]:
        return [
            Check("cpu", {"__name__": "cpu"}, 0.9, debounce=Duration(1)),
            Check("all", {}, 0.5),
        ]

    data = [(CPU_A, t, v) for t, v in enumerate([0.1, 1.0, 1.0, 1.0, 0.2])]
    data += [(CPU_B, t, v) for t, v in enumerate([0.6, 0.6, 0.1, 1.0, 1.0])]
    data.sort(key=lambda d: d[1])

    one_by_one = checks()
    with open_disk_store(path, projections=one_by_one) as store:
        for labels, ts, value in data:
            store.append(labels, ts, value)
    batched = checks()
    with open_disk_store(path.with_name("batched"), projections=batched) as store:
        for ts in range(5):
            store.append_batch([d for d in data if d[1] == ts])
    for single, batch in zip(one_by_one, batched, strict=True):
        assert single.states() == batch.states()
    assert not batched[0].states()[SeriesId(1)].firing  # resolved again at t=4


def test_transitions_point_at_the_sample_and_go_out_once_per_batch(path: Path) -> None:
    sent: list[Notification] = []

    class Receiver:
        def notify(self, notification: Notification) -> tuple[()]:
            sent.append(notification)
            return ()

    check = Check("cpu", {"__name__": "cpu"}, 0.9, independent_by=["host"])
    with open_disk_store(path, [check], Receiver()) as s:
        result = s.append_batch([(CPU_A, 1, 1.0), (CPU_B, 1, 0.1), (CPU_B, 2, 1.0)])
    alerts = [t for t in sent if isinstance(t, AlertTransition)]
    assert alerts == sent  # no check was removed
    assert [(t.lsn, t.to_state) for t in alerts] == [
        (result.lsns[0], FIRING),
        (result.lsns[2], FIRING),
    ]
    delivered = [r.event for r in events(path) if isinstance(r.event, Delivered)]
    # One report, so one fact: both alerts by name, told to nobody.
    [told] = delivered
    assert [(one.name.lsn, one.state, one.receipts) for one in told.deliveries] == [
        (result.lsns[0], FIRING, ()),
        (result.lsns[2], FIRING, ()),
    ]


def _memory_store() -> TimeSeriesStore:
    return open_memory_store(MemoryMedium())


def test_a_sample_the_log_cannot_encode_leaves_its_series_clock_alone() -> None:
    # A timestamp past u64 passes the order check but not the encoder; the
    # series' "last timestamp" must go back to what it was, or the batch
    # would reject later samples against a sample that was never written.
    store = _memory_store()
    store.append(CPU_A, timestamp=5, value=0.1)
    result = store.append_batch(
        [
            (CPU_A, 2**64, 0.2),  # first of the series in this batch
            (CPU_A, 6, 0.3),
            (CPU_A, 2**64, 0.4),  # after one in this batch
            (CPU_A, 7, 0.5),
        ]
    )
    assert [(i, type(e)) for i, e in result.rejected] == [
        (0, TimeOutOfRange),
        (2, TimeOutOfRange),
    ]
    assert [lsn is not None for lsn in result.lsns] == [False, True, False, True]
    [(_, _, latest)] = store.latest(CPU_A)
    assert latest == Sample(7, 0.5)


# Idempotent retries (docs/adr/0033, "Idempotent retries"): Prometheus resends
# a whole batch after a timeout or a 5xx, so a sample already written must be
# accepted again without a trace.

STALE_NAN = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]
OTHER_NAN = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000001))[0]


def _medium_store(projections: Sequence[Check] = ()) -> tuple[MemoryMedium, TimeSeriesStore]:
    medium = MemoryMedium()
    return medium, open_memory_store(medium, projections)


def _written(medium: MemoryMedium) -> dict[str, list[Any]]:
    """Everything durable on the medium, to show a call wrote nothing."""
    return {name: medium.content(name) for name in medium.names()}


def test_a_resent_batch_is_all_duplicates() -> None:
    medium, store = _medium_store()
    batch = [(labels, t, t / 10) for t in (1, 2, 3) for labels in (CPU_A, CPU_B)]
    assert store.append_batch(batch).rejected == ()
    before = _written(medium)

    result = store.append_batch(batch)

    assert result.rejected == ()
    assert result.duplicates == (0, 1, 2, 3, 4, 5)
    assert result.lsns == (None,) * 6
    assert _written(medium) == before


def test_a_duplicate_inside_one_batch_is_idempotent() -> None:
    medium, store = _medium_store()
    store.append(CPU_A, timestamp=1, value=0.1)
    result = store.append_batch(
        [
            (CPU_A, 2, 0.2),
            (CPU_A, 2, 0.2),  # the one just before it, in this batch
            (CPU_B, 1, 0.3),  # a series this batch defines
            (CPU_B, 1, 0.3),
            (CPU_A, 1, 0.1),  # the stored one, behind this batch's newest
        ]
    )
    assert result.rejected == ()
    assert result.duplicates == (1, 3, 4)
    assert [lsn is not None for lsn in result.lsns] == [True, False, True, False, False]
    assert _samples(store, CPU_A) == [Sample(1, 0.1), Sample(2, 0.2)]
    assert _samples(store, CPU_B) == [Sample(1, 0.3)]
    # Written once each: a definition for cpu{b}, and the two new samples.
    entries = memory_events(medium)
    assert [type(r.event) for r in entries] == [
        SeriesDefined,
        SampleAppended,
        SampleAppended,
        SeriesDefined,
        SampleAppended,
    ]


def test_a_single_append_of_a_duplicate_has_no_lsn() -> None:
    _, store = _medium_store()
    assert store.append(CPU_A, timestamp=1, value=0.1) is not None
    assert store.append(CPU_A, timestamp=1, value=0.1) is None


def test_same_timestamp_other_value_is_a_conflict() -> None:
    transitions: list[Notification] = []

    class Receiver:
        def notify(self, notification: Notification) -> tuple[()]:
            transitions.append(notification)
            return ()

    medium = MemoryMedium()
    check = Check("cpu", {"__name__": "cpu"}, 0.9)
    store = delivering(open_memory_store(medium, [check]), Receiver())
    store.append(CPU_A, timestamp=1, value=0.1)
    before = _written(medium)

    result = store.append_batch(
        [
            (CPU_A, 1, 1.0),  # against the stored sample, and above the threshold
            (CPU_A, 1, -0.0),
        ]
    )

    [(i0, e0), (i1, e1)] = result.rejected
    assert (i0, i1) == (0, 1)
    assert result.duplicates == ()
    assert isinstance(e0, SampleConflict)
    assert isinstance(e1, SampleConflict)
    for name in ("series 1", "at 1", "0.1", "1.0"):
        assert name in str(e0)
    assert _written(medium) == before
    assert _samples(store, CPU_A) == [Sample(1, 0.1)]
    assert check.states()[SeriesId(1)].phase is SeriesPhase.OK
    assert transitions == []


def test_a_conflict_inside_one_batch_leaves_no_trace() -> None:
    medium, store = _medium_store()
    result = store.append_batch([(CPU_A, 1, 0.0), (CPU_A, 1, -0.0)])
    [(index, error)] = result.rejected
    assert index == 1
    assert isinstance(error, SampleConflict)
    assert _samples(store, CPU_A) == [Sample(1, 0.0)]
    entries = memory_events(medium)
    assert [type(r.event) for r in entries] == [SeriesDefined, SampleAppended]


def test_a_staleness_nan_resent_after_a_restart_is_a_duplicate() -> None:
    # The case that needs the NaN's bits to survive the log: Prometheus
    # marks a series stale, the answer is lost, gregoreo restarts, and the
    # resend meets a sample rebuilt from the WAL, not the one in memory.
    medium, store = _medium_store()
    assert store.append_batch([(CPU_A, 1, STALE_NAN)]).rejected == ()
    store.close()
    medium = medium.crash()
    restarted = open_memory_store(medium)
    before = _written(medium)

    result = restarted.append_batch([(CPU_A, 1, STALE_NAN)])
    assert result.rejected == ()
    assert result.duplicates == (0,)
    assert _written(medium) == before
    # Another NaN at that time is not the same sample, after a restart too.
    [(index, error)] = restarted.append_batch([(CPU_A, 1, OTHER_NAN)]).rejected
    assert index == 0
    assert isinstance(error, SampleConflict)


def test_nan_duplicate_is_bitwise() -> None:
    _, store = _medium_store()
    store.append(CPU_A, timestamp=1, value=STALE_NAN)
    result = store.append_batch([(CPU_A, 1, STALE_NAN), (CPU_A, 1, OTHER_NAN)])
    assert result.duplicates == (0,)
    [(index, error)] = result.rejected
    assert index == 1
    assert isinstance(error, SampleConflict)


def test_a_gap_timestamp_is_still_out_of_order() -> None:
    _, store = _medium_store()
    store.append_batch([(CPU_A, 1, 0.1), (CPU_A, 3, 0.3)])
    result = store.append_batch([(CPU_A, 2, 0.2), (CPU_A, 4, 0.4), (CPU_A, 3, 0.35)])
    assert [(i, type(e)) for i, e in result.rejected] == [
        (0, OutOfOrderSample),
        (2, SampleConflict),
    ]


def test_an_evicted_timestamp_is_out_of_order() -> None:
    # A disk limit below any segment: the batch rolls, and the roll's
    # retention deletes its segment, so memory holds neither sample.
    store = open_memory_store(
        MemoryMedium(),
        clock=lambda: 10,
        segment_size=32,
        retention=Retention(ttl_ms=10**9, max_disk_bytes=1),
    )
    store.append_batch([(CPU_A, 1, 0.1), (CPU_A, 2, 0.2)])
    assert store.latest({}) == []
    result = store.append_batch([(CPU_A, 1, 0.1), (CPU_A, 2, 0.2)])
    assert [(i, type(e)) for i, e in result.rejected] == [
        (0, OutOfOrderSample),
        (1, OutOfOrderSample),
    ]
    assert result.duplicates == ()


def test_checks_do_not_see_duplicates() -> None:
    timed = Check("timed", {"__name__": "cpu"}, 0.9, debounce=Duration(30))
    counted = Check("counted", {"__name__": "cpu"}, 0.9, debounce=Samples(3))
    _, store = _medium_store([timed, counted])
    scrape = [(CPU_A, 10, 1.0)]
    assert store.append_batch(scrape).rejected == ()
    for _ in range(2):  # two resends: accepted as duplicates, not refused
        result = store.append_batch(scrape)
        assert result.rejected == ()
        assert result.duplicates == (0,)
    assert timed.states()[SeriesId(1)].phase is SeriesPhase.PENDING
    # Three samples above the threshold would fire; the check saw one.
    state = counted.states()[SeriesId(1)]
    assert isinstance(state, SeriesState.Pending)
    assert state.window.count == 1
