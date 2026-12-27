"""The chart of an alert, read: its series' samples over a window, read read-only
beside `ingest`, on real stores in `tmp_path` (gregoreo/query/infrastructure/
series_log.py, through gregoreo/query/application/chart.py's rule; the rule itself,
against a scripted log, is in tests/test_chart.py).

What was written in the window comes back, from a `.seg` or a `.col` alike
(the equivalence below); the labels resolve to the series the facts mean;
files going under a read (retention, compaction, an operator's `rm`) are
read again, accepted or named in a note, never raised; and nothing is
written, beside a writer holding the directory's lock.
"""

import errno
import math
import os
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any, override

import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.layout import Layout
from gregoreo.facts.domain.status_json import number
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.disk_medium import DirectoryLocked, DiskMedium, FileOps
from gregoreo.facts.infrastructure.layout_read import read_layout
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import WALCorrupted, WriteAheadLog
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.query import open_series_log
from gregoreo.query.application.chart import (
    DEFAULT_SPAN_MS,
    RETRIES,
    ChartAnswer,
    SeriesPass,
    episode_chart,
    series_window,
)
from gregoreo.query.application.evidence import EvidenceAnswer, evidence
from gregoreo.query.infrastructure.series_log import LogSeries
from gregoreo.verify import verify_log
from tests.announcing import open_announcing_store
from tests.explain_store import WALL, Receipts, hot, shard_config, warm
from tests.explain_store import A as TEMP_A
from tests.readers import open_explorer
from tests.stores import (
    compact_inline,
    log_of,
    medium_of,
    open_disk_store,
    read_segment,
    writer_of,
)
from tests.test_retention import Clock

if TYPE_CHECKING:
    from gregoreo.facts.infrastructure.log_reader import LogReader

SIZE = 256
TTL = 1_000
CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}


# --- the read, on real stores --------------------------------------------------------


def ingest(
    data: Path, clock: Clock, *, retention: bool = True, segment_size: int = SIZE
) -> TimeSeriesStore:
    return open_disk_store(
        data,
        [],
        None,
        clock,
        segment_size=segment_size,
        retention=Retention(ttl_ms=TTL) if retention else None,
    )


def fill(
    store: TimeSeriesStore, clock: Clock, times: Sequence[int], hosts: str = "ab"
) -> list[tuple[dict[str, Any], int, float]]:
    """A batch per time, a sample of each host at it, the clock at it; what was written."""
    written = []
    for t in times:
        clock.now = t
        batch = [({**CPU, "host": h}, t, t / 10 + i) for i, h in enumerate(hosts)]
        store.append_batch(batch)
        written += batch
    return written


def _expected(
    written: Iterable[tuple[Mapping[str, str], int, float]],
    labels: Mapping[str, str],
    start: int,
    end: int,
) -> list[tuple[int, float]]:
    return [(t, v) for lab, t, v in written if lab == labels and start <= t < end]


def _read(
    data: Path, labels: Mapping[str, str], start: int, end: int, as_of: int | None = None
) -> ChartAnswer:
    with open_series_log(data) as log:
        return series_window(log, Labels.of(labels), start, end, as_of_lsn=as_of)


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


def test_points_in_the_window_come_from_the_segs(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        written = fill(store, clock, range(0, 400, 10))
        assert len(writer_of(store).segments()) > 3
        assert not any(s.compacted for s in writer_of(store).segments())
    answer = _read(data, A, 100, 300)
    assert answer == {
        "series": A,
        "start": 100,
        "end": 300,
        "points": _expected(written, A, 100, 300),
        "beyond_retention": False,
        "note": None,
    }
    assert answer["points"][0] == (100, 10.0)
    assert answer["points"][-1] == (290, 29.0)


def test_points_in_the_window_come_from_the_cols_after_compaction(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        written = fill(store, clock, range(0, 400, 10))
        before = _read(data, B, 0, 1_000)
        compacted_: list[int] = []
        for _ in range(2):
            start = compact_inline(store)
            assert start is not None
            compacted_.append(start)
    names = set(os.listdir(data / "wal"))
    for start in compacted_:
        assert compacted_name(start)[4:] in names
        assert segment_name(start)[4:] not in names
    after = _read(data, B, 0, 1_000)
    assert after == before
    assert after["points"] == _expected(written, B, 0, 1_000)


def test_a_window_before_retention_is_beyond_it(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        written = fill(store, clock, range(0, 3_000, 10))
        oldest = writer_of(store).segments()[0]
        assert oldest.start > 0  # retention deleted the first segments
    kept = [t for lab, t, _ in written if lab == A]
    answer = _read(data, A, 0, 3_000)
    retained = [t for t, _ in answer["points"]]
    assert retained == kept[-len(retained) :]
    assert retained[0] > 0
    assert answer["beyond_retention"] is True
    assert answer["note"] is None
    # From the first retained sample on, nothing of the window is gone.
    assert _read(data, A, retained[0], 3_000)["beyond_retention"] is False
    # Right before it: that sample, the newest deleted, was in the window.
    assert _read(data, A, retained[0] - 10, 3_000)["beyond_retention"] is True


def test_a_series_born_after_the_deletions_lost_nothing(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 3_000, 10))
        fill(store, clock, range(3_000, 3_100, 10), hosts="c")
    assert _read(data, {**CPU, "host": "c"}, 0, 9_000)["beyond_retention"] is False


def test_unknown_labels_have_no_points_and_a_note(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 100, 10))
    answer = _read(data, {**CPU, "host": "zz"}, 0, 1_000)
    assert answer["points"] == []
    assert answer["beyond_retention"] is False
    assert answer["note"] == 'no series {"__name__": "cpu", "host": "zz"} in the retained log'


def test_a_nan_sample_is_the_string_nan(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        store.append(A, 10, 1.0)
        store.append(A, 20, math.nan)  # a Prometheus staleness marker
    assert _read(data, A, 0, 100)["points"] == [(10, 1.0), (20, "NaN")]


def test_a_series_dropped_and_written_again_is_read_as_the_facts_name_it(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        first = store.append(A, 10, 1.0)
        store.append(A, 20, 2.0)
        store.drop_series({"host": "a"}, "moved racks")
        again = store.append(A, 30, 3.0)
        store.append(A, 40, 4.0)
    # The first life's LSN names the first series; a later one, the second.
    assert _read(data, A, 0, 100, as_of=first)["points"] == [(10, 1.0), (20, 2.0)]
    assert _read(data, A, 0, 100, as_of=again)["points"] == [(30, 3.0), (40, 4.0)]
    assert _read(data, A, 0, 100)["points"] == [(30, 3.0), (40, 4.0)]
    assert _read(data, A, 0, 100, as_of=0)["note"] is not None  # before its definition


def test_a_dropped_series_below_the_hot_tail_still_resolves(data: Path) -> None:
    # Its definition and its drop both older than the hot tail: the replay
    # leaves it out (_below), the catalog still holds it.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        first = store.append(A, 10, 1.0)
        store.drop_series({"host": "a"}, "gone")
        fill(store, clock, range(100, 600, 10), hosts="b")
        assert first is not None
        assert writer_of(store).hot_tail_start() > first
    assert _read(data, A, 0, 100, as_of=first)["points"] == [(10, 1.0)]


def test_a_col_being_written_beside_its_seg_is_not_read(data: Path) -> None:
    # A compaction under way: its `.col` partial, no fact names it. The `.seg`
    # holds the segment, and is what the read reads.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        written = fill(store, clock, range(0, 400, 10))
        start = store.compactable()
        assert start is not None
        built = compacted.build(
            writer_of(store).log_id, start, read_segment(medium_of(store), start)
        )
        assert store.compaction_begin(start)
        assert store.compaction_write(start, built.records[:2])
        assert (data / compacted_name(start)).exists()
        assert (data / segment_name(start)).exists()
        answer = _read(data, A, 0, 1_000)  # beside the writer, which holds the lock
        assert answer["note"] is None
        assert answer["points"] == _expected(written, A, 0, 1_000)


def test_a_col_its_fact_names_damaged_beside_its_seg_is_a_note(data: Path) -> None:
    # The `.seg` kept beside a committed `.col` (a crash before its retire),
    # and the `.col` damaged: the log's rule holds the `.col` to its fact,
    # and refuses it, as a start would. The `.seg` is not read in its place:
    # with a fact, the `.col` is the segment, and damage to it is a finding.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 400, 10))
        start = store.compactable()
        assert start is not None
        seg = (data / segment_name(start)).read_bytes()
        assert compact_inline(store) == start
    (data / segment_name(start)).write_bytes(seg)
    col = bytearray((data / compacted_name(start)).read_bytes())
    col[len(col) // 2] ^= 0xFF
    (data / compacted_name(start)).write_bytes(col)
    answer = _read(data, A, 0, 1_000)
    assert answer["points"] == []
    note = answer["note"]
    assert note is not None
    assert note.startswith("the log refused the read: WAL corrupted at LSN ")


def test_a_log_not_created_yet_is_a_note(data: Path) -> None:
    data.mkdir()
    answer = _read(data, A, 0, 100)
    assert answer["points"] == []
    assert answer["note"] == (
        "the log refused the read: the log is not created yet: no complete catalog generation"
    )


def test_a_missing_directory_is_refused_as_a_start_refuses_it(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError), open_series_log(tmp_path / "nope"):
        pass  # pragma: no cover (never entered)


# --- beside ingest: files going under the read ---------------------------------------


class Hooked(DiskMedium):
    """A read-only DiskMedium that runs `hook(name)` before each open."""

    def __init__(self, directory: Path, hook: Callable[[str], None]) -> None:
        super().__init__(directory, base_of, read_only=True)
        self._hook = hook

    @override
    def open(self, name: str, base: int = 0) -> WriteAheadLog:
        self._hook(name)
        return super().open(name, base)


def _retention_deletes_the_oldest(store: TimeSeriesStore, clock: Clock) -> int:
    """`ingest` rolls, and its retention deletes the oldest closed segment (its
    fact first, then the file); that segment's start."""
    log = log_of(store)
    oldest = log.segments()[0]
    assert oldest.newest_timestamp is not None  # a closed segment holds samples
    clock.now = max(clock.now, oldest.newest_timestamp + TTL + 1)
    active = log.segments()[-1].start
    while log.segments()[-1].start == active:
        store.append_batch([(A, clock.now, 1.0), (B, clock.now, 2.0)])
        clock.now += 1
    assert log.segments()[0].start != oldest.start
    return oldest.start


def _busy(data: Path) -> tuple[TimeSeriesStore, Clock]:
    clock = Clock()
    store = ingest(data, clock)
    fill(store, clock, range(0, 900, 10))
    return store, clock


class Counting(LogSeries):
    passes = 0

    @override
    def read(self, *args: Any) -> SeriesPass:
        Counting.passes += 1
        return super().read(*args)


def test_a_segment_deleted_between_list_and_read_is_read_again(data: Path) -> None:
    store, clock = _busy(data)
    try:
        victim = writer_of(store).segments()[0].name
        done: list[int] = []

        def hook(name: str) -> None:
            if name == victim and not done:
                done.append(_retention_deletes_the_oldest(store, clock))

        Counting.passes = 0
        with Hooked(data, hook) as medium:
            answer = series_window(Counting(medium), Labels.of(A), 0, 10**9)
        assert done
        assert not (data / victim).exists()
        assert answer["note"] is None
        assert Counting.passes == 2
        assert answer["points"]
        assert answer["beyond_retention"] is True
    finally:
        store.close()


def test_a_log_that_moves_under_every_pass_is_a_note_never_an_exception(data: Path) -> None:
    store, clock = _busy(data)
    try:
        # Each time the oldest segment is opened, ingest deletes it first.
        def hook(name: str) -> None:
            if name == writer_of(store).segments()[0].name:
                _retention_deletes_the_oldest(store, clock)

        Counting.passes = 0
        with Hooked(data, hook) as medium:
            answer = series_window(Counting(medium), Labels.of(A), 0, 10**9)
        assert Counting.passes == RETRIES
        assert answer["points"] == []
        note = answer["note"]
        assert note is not None
        assert note.startswith("the log changed under the read 3 times; ask again")
    finally:
        store.close()


def test_a_segment_retention_deletes_after_it_was_read_is_accepted(data: Path) -> None:
    # Opened, so read whole whatever its name does after; its fact lies in a
    # segment the pass never listed (the roll's new active one). The log as
    # it is now explains it: it is below every retained segment.
    store, clock = _busy(data)
    try:
        done: list[int] = []

        class Deleting(LogSeries):
            @override
            def _ended(self, log: LogReader) -> dict[int, bool]:
                if not done:
                    done.append(_retention_deletes_the_oldest(store, clock))
                return super()._ended(log)

        with DiskMedium(data, base_of, read_only=True) as medium:
            log = Deleting(medium)
            expected = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
            answer = series_window(log, Labels.of(A), 0, 10**9)
        assert done
        assert not (data / segment_name(done[0])).exists()
        assert answer["note"] is None
        assert answer["points"] == expected["points"]
    finally:
        store.close()


def test_a_segment_retention_deletes_as_the_active_one_is_opened_is_read_again(data: Path) -> None:
    # The roll and the deletion land between the listing and the open of the
    # active segment: the pass reads the old active segment, not the one the
    # fact went into, and misses the oldest file. Read again, it is whole.
    store, clock = _busy(data)
    try:
        active = writer_of(store).segments()[-1].name
        done: list[int] = []

        def hook(name: str) -> None:
            if name == active and not done:
                done.append(_retention_deletes_the_oldest(store, clock))

        Counting.passes = 0
        with Hooked(data, hook) as medium:
            answer = series_window(Counting(medium), Labels.of(A), 0, 10**9)
        assert done
        assert Counting.passes == 2
        assert answer["note"] is None
        assert answer["points"]
    finally:
        store.close()


def test_an_rm_of_a_middle_segment_under_the_read_is_a_note(data: Path) -> None:
    store, _ = _busy(data)
    middle = writer_of(store).segments()[2].name
    store.close()

    def hook(name: str) -> None:
        if name == middle:
            (data / middle).unlink()  # by no rule of ours: no fact

    with Hooked(data, hook) as medium:
        answer = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
    assert answer["points"] == []
    note = answer["note"]
    assert note is not None
    assert note.startswith("the log refused the read: segment ")
    assert middle in note


def test_an_rm_of_the_active_segment_after_it_was_read_is_a_note(data: Path) -> None:
    store, _ = _busy(data)
    active = writer_of(store).segments()[-1].name
    store.close()

    class Removing(LogSeries):
        @override
        def _ended(self, log: LogReader) -> dict[int, bool]:
            (data / active).unlink()
            return super()._ended(log)

    with DiskMedium(data, base_of, read_only=True) as medium:
        answer = series_window(Removing(medium), Labels.of(A), 0, 10**9)
    start = base_of(active)
    assert answer["note"] == f"segment {start}: read, then gone, and no fact says it went"


def test_a_disk_error_is_a_note(data: Path) -> None:
    store, _ = _busy(data)
    store.close()

    class Failing(FileOps):
        @override
        def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
            if os.fspath(path).endswith(".seg"):
                raise PermissionError(errno.EACCES, "denied", path)
            return super().open(path, flags, mode)

    with DiskMedium(data, base_of, ops=Failing(), read_only=True) as medium:
        answer = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
    assert answer["points"] == []
    note = answer["note"]
    assert note is not None
    assert note.startswith("the log refused the read: [Errno 13] denied")


# --- read-only ------------------------------------------------------------------------


class Spying(FileOps):
    """The real calls, each noted with its flags where it has any."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        self.calls.append(("open", flags))
        return super().open(path, flags, mode)

    @staticmethod
    def _note(name: str) -> Callable[..., Any]:
        """The FileOps method `name`, noting each call (a factory for the members below)."""

        def wrap(self: Spying, *args: object) -> object:
            self.calls.append((name, 0))
            return getattr(FileOps, name)(self, *args)

        return wrap

    write = _note("write")
    truncate = _note("truncate")
    unlink = _note("unlink")
    fsync = _note("fsync")
    sync_directory = _note("sync_directory")
    lock = _note("lock")
    mkdir = _note("mkdir")


def tree(root: Path) -> dict[str, tuple[bytes, int]]:
    return {
        str(path.relative_to(root)): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_the_read_writes_nothing_and_takes_no_lock_beside_the_writer(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 3_000, 10))
        assert compact_inline(store) is not None
        # A torn tail too, which a start would cut.
        with open(data / writer_of(store).segments()[-1].name, "ab") as tail:
            tail.write(b"\x01\x02\x03")
        with pytest.raises(DirectoryLocked):  # the writer holds the directory
            DiskMedium(data, base_of)
        before = tree(data)
        ops = Spying()
        with DiskMedium(data, base_of, ops=ops, read_only=True) as medium:
            answer = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
        assert answer["note"] is None
        assert answer["points"]
        assert tree(data) == before
        named = {name for name, _ in ops.calls}
        assert named.isdisjoint(
            {"write", "truncate", "unlink", "fsync", "sync_directory", "lock", "mkdir"}
        )
        opens = [flags for name, flags in ops.calls if name == "open"]
        assert opens
        assert all(not f & (os.O_CREAT | os.O_RDWR | os.O_WRONLY) for f in opens)


def test_the_layout_is_the_manifest_a_local_start_reads(data: Path) -> None:
    # The read verify compares before and after a pass, and the chart after one.
    from gregoreo.facts.infrastructure.log_reader import LogReader

    store, _ = _busy(data)
    entries = tuple((e.start, e.compacted) for e in writer_of(store).manifest())
    active = writer_of(store).segments()[-1].start
    store.close()
    with DiskMedium(data, base_of, read_only=True) as medium:
        assert read_layout(LogReader(medium)) == Layout(entries, active)
        assert verify_log(medium, None).start == entries[0][0]


# --- what a read does not read again or at all (cheap, exact) ------------------------


@pytest.fixture
def segment_reads(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The segments read for a series, by start, as `segment_series` is asked."""
    from gregoreo.facts.infrastructure.log_reader import LogReader

    asked: list[int] = []
    real = LogReader.segment_series

    def spy(self: LogReader, start: int, *args: Any) -> Iterator[tuple[int, int, float]]:
        asked.append(start)
        return real(self, start, *args)

    monkeypatch.setattr(LogReader, "segment_series", spy)
    return asked


def test_the_hot_tail_is_read_once_by_the_replay_not_again(
    data: Path, segment_reads: list[int]
) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        written = fill(store, clock, range(0, 400, 10))
        hot_tail = [s.start for s in writer_of(store).segments()[-2:]]
    answer = _read(data, A, 0, 1_000)
    assert answer["points"] == _expected(written, A, 0, 1_000)
    assert segment_reads
    assert not set(segment_reads) & set(hot_tail)


def test_segments_the_series_is_past_the_window_in_are_not_read(
    data: Path, segment_reads: list[int]
) -> None:
    # A segment's snapshot holds each series' newest time before it: at or
    # past the window's end, every sample of it there and after is too.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        written = fill(store, clock, range(0, 600, 10))
        segments = writer_of(store).segments()
    # The first segment holding a sample at or past the end is the last read:
    # the next one's snapshot says the series is past it.
    last = next(
        i
        for i, s in enumerate(segments)
        if s.newest_timestamp is not None and s.newest_timestamp >= 50
    )
    assert last + 1 < len(segments) - 2  # unread segments remain below the hot tail
    answer = _read(data, A, 0, 50)
    assert answer["points"] == _expected(written, A, 0, 50)
    assert segment_reads == [s.start for s in segments[: last + 1]]


def test_a_segment_retention_deleted_is_not_read_while_its_file_waits(data: Path) -> None:
    # Its RetentionForced durable, its file still there (a crash between the
    # fact and the delete, which the next start completes): deleted for the
    # chart too. Its samples are not points, and the window is beyond
    # retention: never both.
    store, clock = _busy(data)
    try:
        oldest = writer_of(store).segments()[0]
        kept = (data / oldest.name).read_bytes()
        _retention_deletes_the_oldest(store, clock)
        before = _read(data, A, 0, 10**9)
        (data / oldest.name).write_bytes(kept)  # the file back, as a crash leaves it
        after = _read(data, A, 0, 10**9)
    finally:
        store.close()
    assert after == before
    assert after["beyond_retention"] is True
    assert after["note"] is None
    assert oldest.newest_timestamp is not None
    assert after["points"][0][0] > oldest.newest_timestamp


# --- the log's new reads -----------------------------------------------------------


def _memory_log(times: range = range(0, 400, 10)) -> MemoryMedium:
    m, clock = MemoryMedium(), Clock()
    store = TimeSeriesStore(LogWriter(m, SIZE, new_log_id=lambda: bytes(16)), (), clock=clock)
    fill(store, clock, times)
    store.close()
    return m


def _starts(m: MemoryMedium) -> list[int]:
    return sorted(base_of(name) for name in m.names() if name.startswith("wal/"))


def test_the_log_refuses_its_reads_before_recovery() -> None:
    from gregoreo.facts.infrastructure.log_reader import LogReader

    log = LogReader(_memory_log())
    with pytest.raises(RuntimeError, match="recover first"):
        log.catalog_entries()
    with pytest.raises(RuntimeError, match="recover first"):
        log.snapshot_of(0)
    log.close()


def test_a_segments_snapshot_is_read_whatever_its_form_and_reading_state() -> None:
    from gregoreo.facts.infrastructure.log_reader import LogReader

    m = _memory_log()
    log = LogReader(m)
    for _ in log.recover()[1]:
        pass
    starts = log.replay_starts()
    *older, hot_, active = _starts(m)
    assert starts == [hot_, active]
    assert older
    for start in [*older, hot_, active]:
        assert log.snapshot_of(start).lsn == start
    # Read again after: the files read the same, the hot tail's included.
    series = [list(log.segment_series(start, [1], 0, 1_000)) for start in [*older, hot_]]
    assert all(series)
    assert [list(log.segment_series(s, [1], 0, 1_000)) for s in [*older, hot_]] == series
    log.close()


def test_a_segment_without_a_whole_snapshot_is_refused_when_its_snapshot_is_asked() -> None:
    from gregoreo.facts.infrastructure.log_reader import LogReader

    m = _memory_log()
    log = LogReader(m)
    for _ in log.recover()[1]:
        pass
    oldest = _starts(m)[0]
    name = segment_name(oldest)
    m.replace(name, m.content(name)[:1], oldest)  # the header only: frames fine, no snapshot
    with pytest.raises(WALCorrupted, match=f"segment {oldest} has no complete snapshot"):
        log.snapshot_of(oldest)
    log.close()


# --- equivalence: what was written in the window comes back, from either form -------


@st.composite
def _histories(
    draw: st.DrawFn,
) -> tuple[list[str], list[list[tuple[dict[str, str], int, float]]], int, int]:
    """Samples of up to three series, each series' times strictly increasing,
    values any float (NaN and the infinities included), and a window."""
    hosts = draw(st.lists(st.sampled_from("abc"), min_size=1, max_size=3, unique=True))
    rows: list[list[tuple[dict[str, str], int, float]]] = []
    t = 0
    for _ in range(draw(st.integers(1, 40))):
        t += draw(st.integers(1, 50))
        batch_hosts = draw(st.lists(st.sampled_from(hosts), min_size=1, unique=True))
        values = st.floats(allow_nan=True, allow_infinity=True, width=64)
        rows.append([({**CPU, "host": h}, t, draw(values)) for h in batch_hosts])
    start = draw(st.integers(-10, t + 10))
    end = draw(st.integers(start, t + 20))
    return hosts, rows, start, end


def _json(
    written: Iterable[tuple[Mapping[str, str], int, float]],
    labels: Mapping[str, str],
    start: int,
    end: int,
) -> list[tuple[int, float | str]]:
    """The samples written in the window, as the answer spells them (NaN and the
    infinities as strings, whatever a NaN's payload)."""
    return [(t, number(v)) for t, v in _expected(written, labels, start, end)]


def _written_hosts(rows: Iterable[Iterable[tuple[Mapping[str, str], int, float]]]) -> list[str]:
    return sorted({labels["host"] for batch in rows for labels, _, _ in batch})


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_histories())
def test_the_points_are_the_samples_written_in_the_window_from_seg_or_col(
    history: tuple[list[str], list[list[tuple[dict[str, str], int, float]]], int, int],
) -> None:
    _, rows, start, end = history
    hosts = _written_hosts(rows)
    with tempfile.TemporaryDirectory() as root:
        data = Path(root) / "data"
        clock = Clock()
        written: list[tuple[dict[str, str], int, float]] = []
        with ingest(data, clock, retention=False, segment_size=200) as store:
            for batch in rows:
                clock.now = batch[0][1]
                store.append_batch(batch)
                written += batch
            # Another series after them, until three segments: the first, which
            # holds the first batch, is then compactable, so the `.col` side
            # below always reads a `.col`, never the `.seg` again.
            t = rows[-1][0][1]
            while len(writer_of(store).segments()) < 3:
                t += 1
                store.append({**CPU, "host": "z"}, t, 0.0)
            for host in hosts:
                labels = {**CPU, "host": host}
                answer = _read(data, labels, start, end)
                assert answer["note"] is None
                assert answer["points"] == _json(written, labels, start, end)
            while compact_inline(store) is not None:
                pass
        assert (data / compacted_name(0)).exists()
        assert not (data / segment_name(0)).exists()
        for host in hosts:
            labels = {**CPU, "host": host}
            answer = _read(data, labels, start, end)
            assert answer["note"] is None
            assert answer["points"] == _json(written, labels, start, end)
            # The whole history too: every sample of it, the first batch's from
            # the `.col` of segment 0.
            whole = _read(data, labels, -1, t + 1)
            assert whole["points"] == _json(written, labels, -1, t + 1)
            event(f"window points {'some' if answer['points'] else 'none'}")


# --- an episode's chart, end to end ----------------------------------------------------


def explained(data: Path, config: Config | None, name: str = "hot") -> EvidenceAnswer:
    with open_explorer(data, config) as explorer:
        explorer.refresh()
        [episode] = explorer.view.episodes(name)
        found = evidence(
            explorer.view, name, episode.group_key, episode.opening_lsn, explorer.definition
        )
    assert found is not None
    return found


def test_an_episodes_chart_is_its_series_around_its_decisions(data: Path) -> None:
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for t, v in [(1_000, 0.5), (2_000, 0.95), (3_000, 0.97), (4_000, 0.1), (900_000, 0.2)]:
            store.append(TEMP_A, t, v)
    found = explained(data, shard_config(hot()))
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer == {
        "series": TEMP_A,
        "start": 2_000 - DEFAULT_SPAN_MS,
        "end": 4_000 + DEFAULT_SPAN_MS,
        "points": [(1_000, 0.5), (2_000, 0.95), (3_000, 0.97), (4_000, 0.1)],
        "beyond_retention": False,
        "note": None,
    }


def test_a_config_opened_episode_is_charted_by_its_matcher_and_group(data: Path) -> None:
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(TEMP_A, 1_000, 0.95)
    with open_announcing_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    found = explained(data, shard_config(hot(), warm()), "warm")
    assert found["opened"]["inputs"] == []
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer["series"] == TEMP_A
    assert answer["points"] == [(1_000, 0.95)]


NODE = {"__name__": "temp", "host": "a", "job": "node", "instance": "x:9100"}


def test_a_config_opened_episode_selects_its_series_by_subset(data: Path) -> None:
    # The matcher {__name__="temp"} is a subset of the series' labels, and the
    # group is host="a": the one series of the group is charted.
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(NODE, 1_000, 0.95)
        store.append({**NODE, "host": "b"}, 1_000, 0.1)
    with open_announcing_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    found = explained(data, shard_config(hot(), warm()), "warm")
    assert found["opened"]["inputs"] == []
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer["series"] == NODE
    assert answer["points"] == [(1_000, 0.95)]
    assert answer["note"] is None


def test_a_group_of_two_series_is_not_guessed(data: Path) -> None:
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(NODE, 1_000, 0.95)
        store.append({**NODE, "instance": "y:9100"}, 1_000, 0.97)
    with open_announcing_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    found = explained(data, shard_config(hot(), warm()), "warm")
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer["series"] is None
    assert answer["points"] == []
    assert answer["note"] == (
        'the group {"host": "a"} has 2 series of the check\'s matcher {"__name__": "temp"}, '
        "and no fact says which one decided"
    )


def test_a_drop_closing_names_the_series_without_a_config(data: Path) -> None:
    # Config-opened, then dropped: the closing names the series it dropped,
    # which is charted even with no definition recorded to select by.
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(NODE, 1_000, 0.95)
    with open_announcing_store(data, [hot(), warm()], Receipts(), lambda: WALL) as store:
        store.append(NODE, 2_000, 0.96)
        store.drop_series({"instance": "x:9100"}, "decommissioned")
    found = explained(data, None, "warm")
    closed = found["closed"]
    assert closed is not None
    assert closed["drop"] is not None
    assert closed["drop"]["series"] == NODE
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer["series"] == NODE
    assert answer["points"] == [(1_000, 0.95), (2_000, 0.96)]


SECOND = {**NODE, "instance": "y:9100"}


def _joined_then_dropped(data: Path, *, earlier_life: bool) -> list[tuple[int, float]]:
    """`warm` opened by a config with NODE firing; SECOND, of the same group,
    defined after the opening, fires (no transition: the group fires
    already); NODE returns to OK; SECOND is dropped, which closes the alert
    and names it. With `earlier_life`, SECOND's labels had a life before
    the opening, dropped then. SECOND's points in its last life."""
    with open_announcing_store(data, [], Receipts(), lambda: WALL) as store:
        if earlier_life:
            store.append(SECOND, 500, 0.7)
            store.drop_series({"instance": "y:9100"}, "first life")
        store.append(NODE, 1_000, 0.95)
    with open_announcing_store(data, [warm()], Receipts(), lambda: WALL) as store:
        store.append(SECOND, 2_000, 0.9)
        store.append(NODE, 3_000, 0.1)
        store.append(SECOND, 4_000, 0.8)
        store.drop_series({"instance": "y:9100"}, "decommissioned")
    return [(2_000, 0.9), (4_000, 0.8)]


@pytest.mark.parametrize("earlier_life", [False, True])
def test_a_drop_closing_charts_the_series_it_dropped_even_one_that_joined_later(
    data: Path, *, earlier_life: bool
) -> None:
    expected = _joined_then_dropped(data, earlier_life=earlier_life)
    found = explained(data, None, "warm")
    assert found["opened"]["inputs"] == []
    closed = found["closed"]
    assert closed is not None
    assert closed["drop"] is not None
    assert closed["drop"]["series"] == SECOND
    assert all(not row["inputs"] for row in found["facts"] if row["kind"] == "transition")
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer["series"] == SECOND
    assert answer["note"] is None
    assert answer["points"] == expected  # its last life, never the one before


def test_an_episode_whose_facts_name_no_series_has_a_note(data: Path) -> None:
    with open_announcing_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(TEMP_A, 1_000, 0.95)
    with open_announcing_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    found = explained(data, None, "warm")  # no definition: no matcher recorded
    with open_series_log(data) as log:
        answer = episode_chart(log, found, newest_ms=None, places={})
    assert answer == {
        "series": None,
        "start": 1_000 - DEFAULT_SPAN_MS,
        "end": 1_000 + DEFAULT_SPAN_MS,  # the newest data time the facts reach; never the wall
        "points": [],
        "beyond_retention": False,
        "note": (
            "the episode's facts name no series: no decision has inputs, "
            "and no definition records the check's matcher"
        ),
    }
