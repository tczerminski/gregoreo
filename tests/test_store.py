import os
from collections import Counter
from pathlib import Path

import pytest

from gregoreo.facts.domain import (
    Labels,
    OutOfOrderSample,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.faults import for_each_failure
from tests.stores import definitions, disk_events, log_bytes, open_disk_store


class SamplesPerSeries:
    """A stand-in for a check: a materialized view that remembers what it saw."""

    def __init__(self) -> None:
        self.counts: Counter[int] = Counter()
        self.last_lsn = -1

    def apply(self, entry: Recorded) -> None:
        assert entry.lsn > self.last_lsn, "entries must arrive in log order"
        self.last_lsn = entry.lsn
        if isinstance(entry.event, SampleAppended):
            self.counts[entry.event.series_id] += 1


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "data"


def _entries(path: Path) -> list[Recorded]:
    return disk_events(path)


def test_append_defines_series_once(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append({"__name__": "cpu", "host": "a"}, timestamp=1, value=1.0)
        store.append({"host": "a", "__name__": "cpu"}, timestamp=2, value=2.0)
        store.append({"__name__": "cpu", "host": "b"}, timestamp=1, value=3.0)

    assert [type(e.event) for e in _entries(path)] == [
        SeriesDefined,
        SampleAppended,
        SampleAppended,
        SeriesDefined,
        SampleAppended,
    ]


def test_reopening_restores_state_and_continues_at_end(path: Path) -> None:
    cpu = {"__name__": "cpu", "host": "zażółć"}
    with open_disk_store(path) as store:
        for i in range(10):
            store.append(cpu, timestamp=i, value=i * 1.5)
        store.append({"__name__": "mem"}, timestamp=1, value=42.0)
    end = os.path.getsize(path / segment_name(0))  # one segment, from LSN 0

    with open_disk_store(path) as store:
        assert [s for _, _, s in store.held(cpu)] == [Sample(i, i * 1.5) for i in range(10)]
        # The next record starts at the old end; the sample is its first entry.
        assert store.append(cpu, timestamp=10, value=0.0) == end + HEADER_SIZE

    assert [type(e.event) for e in _entries(path)].count(SeriesDefined) == 2


def test_projection_is_updated_in_the_write_path(path: Path) -> None:
    view = SamplesPerSeries()
    with open_disk_store(path, projections=[view]) as store:
        lsn = store.append({"__name__": "cpu"}, timestamp=1, value=1.0)
        assert view.counts == {1: 1}
        assert view.last_lsn == lsn


def test_projection_is_rebuilt_on_restart(path: Path) -> None:
    live = SamplesPerSeries()
    with open_disk_store(path, projections=[live]) as store:
        for i in range(5):
            store.append({"__name__": "cpu"}, timestamp=i, value=1.0)
        store.append({"__name__": "mem"}, timestamp=1, value=1.0)

    rebuilt = SamplesPerSeries()
    with open_disk_store(path, projections=[rebuilt]):
        pass
    assert rebuilt.counts == live.counts
    assert rebuilt.last_lsn == live.last_lsn


def test_new_projection_warms_up_from_history_then_stays_live(path: Path) -> None:
    with open_disk_store(path) as store:
        for i in range(3):
            store.append({"__name__": "cpu"}, timestamp=i, value=1.0)

        late = SamplesPerSeries()
        store.subscribe(late)
        assert late.counts == {1: 3}

        store.append({"__name__": "cpu"}, timestamp=3, value=1.0)
        assert late.counts == {1: 4}


def test_label_too_long_leaves_log_state_and_projections_untouched(path: Path) -> None:
    view = SamplesPerSeries()
    labels = {"__name__": "x" * 256}
    with open_disk_store(path, projections=[view]) as store:
        size = log_bytes(path)
        with pytest.raises(ValueError, match="label too long: 'xxx"):
            store.append(labels, timestamp=1, value=1.0)
        assert definitions(store) == []
        assert store.latest({}) == []
    assert view.counts == {}
    assert log_bytes(path) == size


def test_out_of_order_sample_is_rejected_before_it_reaches_the_log(path: Path) -> None:
    view = SamplesPerSeries()
    with open_disk_store(path, projections=[view]) as store:
        store.append({"__name__": "cpu"}, timestamp=10, value=1.0)
        size = log_bytes(path)
        with pytest.raises(OutOfOrderSample):
            store.append({"__name__": "cpu"}, timestamp=9, value=2.0)
    assert log_bytes(path) == size
    assert view.counts == {1: 1}


def test_latest_returns_the_newest_sample_of_each_matching_series(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append({"__name__": "cpu", "host": "a"}, timestamp=1, value=1.0)
        store.append({"__name__": "cpu", "host": "a"}, timestamp=2, value=2.0)
        store.append({"__name__": "cpu", "host": "b"}, timestamp=1, value=3.0)
        store.append({"__name__": "mem", "host": "a"}, timestamp=1, value=4.0)

        rows = store.latest({"__name__": "cpu"})
        assert [(labels.pairs, sample) for _, labels, sample in rows] == [
            ((("__name__", "cpu"), ("host", "a")), Sample(2, 2.0)),
            ((("__name__", "cpu"), ("host", "b")), Sample(1, 3.0)),
        ]
        assert len(store.latest({})) == 3  # the empty matcher matches everything
        assert store.latest({"__name__": "disk"}) == []


def test_latest_is_read_only(path: Path) -> None:
    view = SamplesPerSeries()
    with open_disk_store(path, projections=[view]) as store:
        store.append({"__name__": "cpu"}, timestamp=1, value=1.0)
        size = log_bytes(path)
        store.latest({"__name__": "cpu"})
        assert log_bytes(path) == size
        assert view.counts == {1: 1}


def test_latest_intersects_every_label_of_the_matcher(path: Path) -> None:
    with open_disk_store(path) as store:
        for job in ("api", "db"):
            for metric in ("cpu", "mem"):
                store.append({"job": job, "metric": metric}, timestamp=1, value=1.0)
        store.append({"job": "api", "metric": "cpu", "zone": "a"}, timestamp=1, value=2.0)

        def matched(matcher: dict[str, str]) -> list[dict[str, str]]:
            return [dict(labels.pairs) for _, labels, _ in store.latest(matcher)]

        assert matched({"job": "api", "metric": "cpu"}) == [
            {"job": "api", "metric": "cpu"},
            {"job": "api", "metric": "cpu", "zone": "a"},
        ]
        assert matched({"job": "api", "zone": "a"}) == [
            {"job": "api", "metric": "cpu", "zone": "a"}
        ]
        assert matched({"job": "api", "zone": "b"}) == []
        assert matched({"job": "web"}) == []


def test_latest_is_rebuilt_on_recovery(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append({"job": "api"}, timestamp=1, value=1.0)
        store.append({"job": "db"}, timestamp=1, value=2.0)
    with open_disk_store(path) as store:
        assert [s.value for _, _, s in store.latest({"job": "db"})] == [2.0]


def test_resend_after_crash_writes_each_sample_once() -> None:
    # Prometheus resends a batch it got no 2xx for: the first send may have
    # been written whole, torn, or not at all. Whatever the crash kept, the
    # resend must be accepted (no 400) and leave every sample in the WAL once.
    # The log, with segments so small that the first send's record
    # fills segment 0 past its size: the log rolls, and the next start
    # restores from the new segment's snapshot and replays segment 0
    # behind it. So the duplicates are found among samples recovery
    # rebuilt across a roll, not only in one segment's tail. (The batch
    # itself is one record, in one segment: a record never spans two.)
    batch = [({"__name__": "cpu", "host": h}, t, t / 10) for t in (1, 2, 3) for h in "ab"]

    def send(m: MemoryMedium) -> None:
        store = TimeSeriesStore(LogWriter(m, segment_size=64))
        assert store.append_batch(batch).rejected == ()
        store.close()

    def scenario(m: MemoryMedium) -> None:
        send(m)  # the first send
        send(m)  # the retry, after a restart: the response was lost

    snapshots = []

    def check(m: MemoryMedium) -> None:
        send(m)  # the retry, after the crash
        snapshot, entries = LogWriter(m.crash(), segment_size=64).recover()
        snapshots.append(snapshot.lsn)
        written = Counter(
            (r.event.series_id, r.event.sample)
            for r in entries
            if isinstance(r.event, SampleAppended)
        )
        assert len(written) == len(batch)
        assert set(written.values()) == {1}

    # The retry adds no write to the first send's: it wrote nothing at all.
    writes = for_each_failure(scenario, check)
    assert writes > 5
    assert writes == for_each_failure(send, check)
    # Restored from a rolled segment's snapshot, not segment 0's empty one:
    # the path the comment above describes was taken. Not at every crash
    # point: one after the first send's record, before its roll, restarts
    # from segment 0, as a restart rolls nothing (docs/adr/0029).
    assert snapshots
    assert any(lsn > 0 for lsn in snapshots)


# --- the guard: no empty label value reaches the log (docs/adr/0037) -------------


def test_append_batch_rejects_an_empty_label_value(path: Path) -> None:
    view = SamplesPerSeries()
    with open_disk_store(path, projections=[view]) as store:
        result = store.append_batch(
            [
                ({"__name__": "m", "a": "1"}, 1, 1.0),
                ({"__name__": "m", "a": "1", "b": ""}, 2, 2.0),
                ({"__name__": "up"}, 1, 1.0),
            ]
        )
        assert [(i, type(e), str(e)) for i, e in result.rejected] == [
            (1, ValueError, "label 'b' has an empty value")
        ]
        assert result.lsns[0] is not None
        assert result.lsns[1] is None
        assert result.lsns[2] is not None  # the rest is written
        assert view.counts == {1: 1, 2: 1}
    # The WAL holds nothing of the rejected sample: no series with b="", no sample at 2.
    events = [e.event for e in _entries(path)]
    defined = [e.labels for e in events if isinstance(e, SeriesDefined)]
    assert defined == [Labels.of({"__name__": "m", "a": "1"}), Labels.of({"__name__": "up"})]
    assert [e.sample.timestamp for e in events if isinstance(e, SampleAppended)] == [1, 1]


@pytest.mark.parametrize("labels", [{"__name__": ""}, {"__name__": "m", "b": ""}])
def test_append_rejects_an_empty_label_value_and_writes_nothing(
    path: Path, labels: dict[str, str]
) -> None:
    with open_disk_store(path) as store:
        empty = next(name for name, value in labels.items() if not value)
        with pytest.raises(ValueError, match=f"^label '{empty}' has an empty value$"):
            store.append(labels, timestamp=1, value=1.0)
        assert store.latest({}) == []
    kinds = {type(e.event) for e in _entries(path)}
    assert not kinds & {SeriesDefined, SampleAppended}
