import os

import pytest

import gregoreo.infrastructure.wal as wal_module
from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain import (
    Delivered,
    Labels,
    OutOfOrderSample,
    Sample,
    SampleAppended,
    SeriesDefined,
)
from gregoreo.domain.checks import CheckState, ThresholdCheck
from gregoreo.infrastructure.event_log import RecordType, WalEventLog
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.wal import WriteAheadLog

FIRING = CheckState.FIRING
CPU_A = {"__name__": "cpu", "host": "a"}
CPU_B = {"__name__": "cpu", "host": "b"}


@pytest.fixture
def path(tmp_path):
    return tmp_path / "wal.bin"


@pytest.fixture
def syncs(monkeypatch):
    calls = []
    original = wal_module.sync

    def counting(fd):
        calls.append(fd)
        original(fd)

    monkeypatch.setattr(wal_module, "sync", counting)
    return calls


def records(path) -> list[tuple[int, int]]:
    """(lsn, record type) of every record in the file."""
    wal = WriteAheadLog(path)
    try:
        return [(lsn, rtype) for lsn, rtype, _ in wal.recover()]
    finally:
        wal.close()


def events(path) -> list:
    log = WalEventLog(WriteAheadLog(path))
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def test_a_batch_is_one_record_and_one_sync(path, syncs):
    with open_store(path) as store:
        syncs.clear()
        result = store.append_batch([(CPU_A, 1, 0.1), (CPU_B, 1, 0.2), (CPU_A, 2, 0.3)])
        assert len(syncs) == 1
    assert result.rejected == ()
    assert [rtype for _, rtype in records(path)] == [RecordType.EVENTS]


def test_every_sample_gets_its_own_lsn_and_survives_a_restart(path):
    with open_store(path) as store:
        result = store.append_batch([(CPU_A, 1, 0.1), (CPU_B, 1, 0.2), (CPU_A, 2, 0.3)])
    lsns = result.lsns
    assert all(lsn is not None for lsn in lsns) and list(lsns) == sorted(set(lsns))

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
    with open_store(path) as store:
        assert store._registry.get(Labels.of(CPU_A)).samples == [Sample(1, 0.1), Sample(2, 0.3)]


def test_a_new_series_is_defined_once_per_batch(path):
    with open_store(path) as store:
        store.append_batch([(CPU_A, 1, 0.1), (CPU_A, 2, 0.2), (CPU_A, 3, 0.3)])
    defined = [r.event for r in events(path) if isinstance(r.event, SeriesDefined)]
    assert len(defined) == 1


def test_bad_samples_are_rejected_one_by_one_and_leave_no_trace(path):
    too_long = {"__name__": "x" * 256}
    with open_store(path) as store:
        store.append(CPU_A, timestamp=5, value=0.1)
        result = store.append_batch(
            [
                (CPU_A, 5, 0.2),  # not after the stored one
                (CPU_B, 3, 0.3),
                (CPU_B, 3, 0.4),  # not after the one just before it in this batch
                (too_long, 1, 0.5),  # the log can't encode its labels
                (too_long, 2, 0.6),  # and so not this one either
                ({"__name__": "mem"}, 1, 0.7),
            ]
        )
    assert [(i, type(e)) for i, e in result.rejected] == [
        (0, OutOfOrderSample),
        (2, OutOfOrderSample),
        (3, ValueError),
        (4, ValueError),
    ]
    assert [lsn is not None for lsn in result.lsns] == [False, True, False, False, False, True]
    defined = [r.event for r in events(path) if isinstance(r.event, SeriesDefined)]
    # The rejected definition took no ID: mem gets the one after cpu{b}.
    assert [(d.series_id, dict(d.labels.pairs)["__name__"]) for d in defined] == [
        (1, "cpu"),
        (2, "cpu"),
        (3, "mem"),
    ]


def test_an_empty_or_fully_rejected_batch_writes_nothing(path):
    with open_store(path) as store:
        store.append(CPU_A, timestamp=5, value=0.1)
        size = os.path.getsize(path)
        assert store.append_batch([]).lsns == ()
        assert store.append_batch([(CPU_A, 4, 0.1)]).lsns == (None,)
        assert os.path.getsize(path) == size


def test_a_batch_larger_than_a_record_is_split_and_each_part_synced(path, syncs):
    many = [({"__name__": "cpu", "i": str(i)}, 1, 0.5) for i in range(4000)]
    with open_store(path) as store:
        syncs.clear()
        result = store.append_batch(many)
        parts = len(syncs)
    assert parts > 1  # one sync per record, never several records per sync
    assert [rtype for _, rtype in records(path)] == [RecordType.EVENTS] * parts
    assert result.rejected == () and len(set(result.lsns)) == 4000
    with open_store(path) as store:
        assert len(store.latest({"__name__": "cpu"})) == 4000


def test_a_torn_batch_is_lost_whole(path):
    with open_store(path) as store:
        store.append(CPU_A, timestamp=1, value=0.1)
        end = os.path.getsize(path)
        store.append_batch([(CPU_A, 2, 0.2), (CPU_B, 1, 0.3)])
    with open(path, "r+b") as f:
        f.truncate(os.path.getsize(path) - 3)  # the crash tore the batch's record

    with open_store(path) as store:
        assert os.path.getsize(path) == end
        assert store._registry.get(Labels.of(CPU_A)).samples == [Sample(1, 0.1)]
        assert store._registry.get(Labels.of(CPU_B)) is None


def test_checks_decide_the_same_from_a_batch_as_from_single_appends(path):
    def checks():
        return [
            ThresholdCheck("cpu", {"__name__": "cpu"}, 0.9, for_duration=1),
            ThresholdCheck("all", {}, 0.5),
        ]

    data = [(CPU_A, t, v) for t, v in enumerate([0.1, 1.0, 1.0, 1.0, 0.2])]
    data += [(CPU_B, t, v) for t, v in enumerate([0.6, 0.6, 0.1, 1.0, 1.0])]
    data.sort(key=lambda d: d[1])

    one_by_one = checks()
    with open_store(path, projections=one_by_one) as store:
        for labels, ts, value in data:
            store.append(labels, ts, value)
    batched = checks()
    with open_store(path.with_name("batched.bin"), projections=batched) as store:
        for ts in range(5):
            store.append_batch([d for d in data if d[1] == ts])
    for single, batch in zip(one_by_one, batched, strict=True):
        assert single.states() == batch.states()
    assert batched[0].states()[1].state is not FIRING  # resolved again at t=4


def test_transitions_point_at_the_sample_and_go_out_once_per_batch(path):
    sent = []

    class Notifier:
        def notify(self, transition) -> tuple[()]:
            sent.append(transition)
            return ()

    check = ThresholdCheck("cpu", {"__name__": "cpu"}, 0.9, independent_by=["host"])
    with open_store(path, [check], Notifier()) as s:
        result = s.append_batch([(CPU_A, 1, 1.0), (CPU_B, 1, 0.1), (CPU_B, 2, 1.0)])
    assert [(t.lsn, t.to_state) for t in sent] == [
        (result.lsns[0], FIRING),
        (result.lsns[2], FIRING),
    ]
    delivered = [r.event for r in events(path) if isinstance(r.event, Delivered)]
    assert delivered == [Delivered(result.lsns[2])]


def _memory_store() -> TimeSeriesStore:
    return TimeSeriesStore(WalEventLog(MemoryMedium().open("log")))


def test_a_sample_the_log_cannot_encode_leaves_its_series_clock_alone():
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
    assert [(i, type(e)) for i, e in result.rejected] == [(0, ValueError), (2, ValueError)]
    assert [lsn is not None for lsn in result.lsns] == [False, True, False, True]
    [(_, _, latest)] = store.latest(CPU_A)
    assert latest == Sample(7, 0.5)
