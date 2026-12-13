"""The chart of an alert, read: its series' samples over a window, read read-only
beside `ingest`, on real stores in `tmp_path` (gregoreo/infrastructure/
series_log.py, through gregoreo/application/chart.py's rule; the rule itself,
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
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from gregoreo import open_explorer, open_series_log, verify_log
from gregoreo.application import TimeSeriesStore
from gregoreo.application.chart import (
    DEFAULT_SPAN_MS,
    RETRIES,
    Layout,
    episode_chart,
    series_window,
)
from gregoreo.application.evidence import evidence
from gregoreo.application.facts import number
from gregoreo.config import Retention
from gregoreo.domain import Labels
from gregoreo.infrastructure import compacted
from gregoreo.infrastructure.disk_medium import DirectoryLocked, DiskMedium, FileOps
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.series_log import LogSeries, read_layout
from gregoreo.infrastructure.tenant_log import (
    TenantLog,
    base_of,
    compacted_name,
    segment_name,
)
from gregoreo.infrastructure.wal import WalCorrupted
from tests.explain_store import WALL, Receipts, hot, tenant, warm
from tests.explain_store import A as TEMP_A
from tests.stores import compact_inline, open_disk_store, read_segment
from tests.test_retention import Clock

SIZE = 256
TTL = 1_000
CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}


# --- the read, on real stores --------------------------------------------------------


def _ingest(data: Path, clock: Clock, *, retention=True, segment_size=SIZE):
    return open_disk_store(
        data,
        [],
        None,
        clock,
        segment_size=segment_size,
        retention=Retention(ttl_ms=TTL) if retention else None,
    )


def _fill(store, clock: Clock, times, hosts="ab") -> list[tuple[dict, int, float]]:
    """A batch per time, a sample of each host at it, the clock at it; what was written."""
    written = []
    for t in times:
        clock.now = t
        batch = [({**CPU, "host": h}, t, t / 10 + i) for i, h in enumerate(hosts)]
        store.append_batch(batch)
        written += batch
    return written


def _expected(written, labels, start, end):
    return [[t, v] for lab, t, v in written if lab == labels and start <= t < end]


def _read(data: Path, labels, start, end, as_of=None) -> dict:
    with open_series_log(data) as log:
        return series_window(log, Labels.of(labels), start, end, as_of_lsn=as_of)


@pytest.fixture
def data(tmp_path) -> Path:
    return tmp_path / "data"


def test_points_in_the_window_come_from_the_segs(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        written = _fill(store, clock, range(0, 400, 10))
        assert len(store._log.segments()) > 3
        assert not any(s.compacted for s in store._log.segments())
    answer = _read(data, A, 100, 300)
    assert answer == {
        "series": A,
        "start": 100,
        "end": 300,
        "points": _expected(written, A, 100, 300),
        "beyond_retention": False,
        "note": None,
    }
    assert answer["points"][0] == [100, 10.0] and answer["points"][-1] == [290, 29.0]


def test_points_in_the_window_come_from_the_cols_after_compaction(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        written = _fill(store, clock, range(0, 400, 10))
        before = _read(data, B, 0, 1_000)
        compacted_ = [compact_inline(store) for _ in range(2)]
        assert None not in compacted_
    names = set(os.listdir(data / "wal"))
    for start in compacted_:
        assert compacted_name(start)[4:] in names and segment_name(start)[4:] not in names
    after = _read(data, B, 0, 1_000)
    assert after == before
    assert after["points"] == _expected(written, B, 0, 1_000)


def test_a_window_before_retention_is_beyond_it(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        written = _fill(store, clock, range(0, 3_000, 10))
        oldest = store._log.segments()[0]
        assert oldest.start > 0  # retention deleted the first segments
    kept = [t for lab, t, _ in written if lab == A]
    answer = _read(data, A, 0, 3_000)
    retained = [t for t, _ in answer["points"]]
    assert retained == kept[-len(retained) :] and retained[0] > 0
    assert answer["beyond_retention"] is True and answer["note"] is None
    # From the first retained sample on, nothing of the window is gone.
    assert _read(data, A, retained[0], 3_000)["beyond_retention"] is False
    # Right before it: that sample, the newest deleted, was in the window.
    assert _read(data, A, retained[0] - 10, 3_000)["beyond_retention"] is True


def test_a_series_born_after_the_deletions_lost_nothing(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        _fill(store, clock, range(0, 3_000, 10))
        _fill(store, clock, range(3_000, 3_100, 10), hosts="c")
    assert _read(data, {**CPU, "host": "c"}, 0, 9_000)["beyond_retention"] is False


def test_unknown_labels_have_no_points_and_a_note(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        _fill(store, clock, range(0, 100, 10))
    answer = _read(data, {**CPU, "host": "zz"}, 0, 1_000)
    assert answer["points"] == [] and answer["beyond_retention"] is False
    assert answer["note"] == 'no series {"__name__": "cpu", "host": "zz"} in the retained log'


def test_a_nan_sample_is_the_string_nan(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        store.append(A, 10, 1.0)
        store.append(A, 20, math.nan)  # a Prometheus staleness marker
    assert _read(data, A, 0, 100)["points"] == [[10, 1.0], [20, "NaN"]]


def test_a_series_dropped_and_written_again_is_read_as_the_facts_name_it(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        first = store.append(A, 10, 1.0)
        store.append(A, 20, 2.0)
        store.drop_series({"host": "a"}, "moved racks")
        again = store.append(A, 30, 3.0)
        store.append(A, 40, 4.0)
    # The first life's LSN names the first series; a later one, the second.
    assert _read(data, A, 0, 100, as_of=first)["points"] == [[10, 1.0], [20, 2.0]]
    assert _read(data, A, 0, 100, as_of=again)["points"] == [[30, 3.0], [40, 4.0]]
    assert _read(data, A, 0, 100)["points"] == [[30, 3.0], [40, 4.0]]
    assert _read(data, A, 0, 100, as_of=0)["note"] is not None  # before its definition


def test_a_dropped_series_below_the_hot_tail_still_resolves(data):
    # Its definition and its drop both older than the hot tail: the replay
    # leaves it out (_below), the catalog still holds it.
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        first = store.append(A, 10, 1.0)
        store.drop_series({"host": "a"}, "gone")
        _fill(store, clock, range(100, 600, 10), hosts="b")
        assert store._log.hot_tail_start() > first
    assert _read(data, A, 0, 100, as_of=first)["points"] == [[10, 1.0]]


def test_a_col_being_written_beside_its_seg_is_not_read(data):
    # A compaction under way: its `.col` partial, no fact names it. The `.seg`
    # holds the segment, and is what the read reads.
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        written = _fill(store, clock, range(0, 400, 10))
        start = store.compactable()
        built = compacted.build(store._log.log_id, start, read_segment(store._log._medium, start))
        assert store.compaction_begin(start)
        assert store.compaction_write(start, built.records[:2])
        assert (data / compacted_name(start)).exists() and (data / segment_name(start)).exists()
        answer = _read(data, A, 0, 1_000)  # beside the writer, which holds the lock
        assert answer["note"] is None
        assert answer["points"] == _expected(written, A, 0, 1_000)


def test_a_col_its_fact_names_damaged_beside_its_seg_is_a_note(data):
    # The `.seg` kept beside a committed `.col` (a crash before its retire),
    # and the `.col` damaged: the log's rule holds the `.col` to its fact,
    # and refuses it, as a start would. The `.seg` is not read in its place:
    # with a fact, the `.col` is the segment, and damage to it is a finding.
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 400, 10))
        start = store.compactable()
        seg = (data / segment_name(start)).read_bytes()
        assert compact_inline(store) == start
    (data / segment_name(start)).write_bytes(seg)
    col = bytearray((data / compacted_name(start)).read_bytes())
    col[len(col) // 2] ^= 0xFF
    (data / compacted_name(start)).write_bytes(col)
    answer = _read(data, A, 0, 1_000)
    assert answer["points"] == []
    assert answer["note"].startswith("the log refused the read: WAL corrupted at LSN ")


def test_a_log_not_created_yet_is_a_note(data):
    data.mkdir()
    answer = _read(data, A, 0, 100)
    assert answer["points"] == []
    assert answer["note"] == (
        "the log refused the read: the log is not created yet: no complete catalog generation"
    )


def test_a_missing_directory_is_refused_as_a_start_refuses_it(tmp_path):
    with pytest.raises(FileNotFoundError), open_series_log(tmp_path / "nope"):
        pass  # pragma: no cover (never entered)


# --- beside ingest: files going under the read ---------------------------------------


class Hooked(DiskMedium):
    """A read-only DiskMedium that runs `hook(name)` before each open."""

    def __init__(self, directory, hook) -> None:
        super().__init__(directory, base_of, read_only=True)
        self._hook = hook

    def open(self, name, base=0):
        self._hook(name)
        return super().open(name, base)


def _retention_deletes_the_oldest(store, clock: Clock) -> int:
    """`ingest` rolls, and its retention deletes the oldest closed segment (its
    fact first, then the file); that segment's start."""
    log = store._log
    oldest = log.segments()[0]
    clock.now = max(clock.now, oldest.newest_timestamp + TTL + 1)
    active = log.segments()[-1].start
    while log.segments()[-1].start == active:
        store.append_batch([(A, clock.now, 1.0), (B, clock.now, 2.0)])
        clock.now += 1
    assert log.segments()[0].start != oldest.start
    return oldest.start


def _busy(data: Path):
    clock = Clock()
    store = _ingest(data, clock)
    _fill(store, clock, range(0, 900, 10))
    return store, clock


class Counting(LogSeries):
    passes = 0

    def read(self, *args):
        Counting.passes += 1
        return super().read(*args)


def test_a_segment_deleted_between_list_and_read_is_read_again(data):
    store, clock = _busy(data)
    try:
        victim = store._log.segments()[0].name
        done: list[int] = []

        def hook(name: str) -> None:
            if name == victim and not done:
                done.append(_retention_deletes_the_oldest(store, clock))

        Counting.passes = 0
        with Hooked(data, hook) as medium:
            answer = series_window(Counting(medium), Labels.of(A), 0, 10**9)
        assert done and not (data / victim).exists()
        assert answer["note"] is None and Counting.passes == 2
        assert answer["points"] and answer["beyond_retention"] is True
    finally:
        store.close()


def test_a_log_that_moves_under_every_pass_is_a_note_never_an_exception(data):
    store, clock = _busy(data)
    try:
        # Each time the oldest segment is opened, ingest deletes it first.
        def hook(name: str) -> None:
            if name == store._log.segments()[0].name:
                _retention_deletes_the_oldest(store, clock)

        Counting.passes = 0
        with Hooked(data, hook) as medium:
            answer = series_window(Counting(medium), Labels.of(A), 0, 10**9)
        assert Counting.passes == RETRIES
        assert answer["points"] == []
        assert answer["note"].startswith("the log changed under the read 3 times; ask again")
    finally:
        store.close()


def test_a_segment_retention_deletes_after_it_was_read_is_accepted(data):
    # Opened, so read whole whatever its name does after; its fact lies in a
    # segment the pass never listed (the roll's new active one). The log as
    # it is now explains it: it is below every retained segment.
    store, clock = _busy(data)
    try:
        done: list[int] = []

        class Deleting(LogSeries):
            def _ended(self, log):
                if not done:
                    done.append(_retention_deletes_the_oldest(store, clock))
                return super()._ended(log)

        with DiskMedium(data, base_of, read_only=True) as medium:
            log = Deleting(medium)
            expected = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
            answer = series_window(log, Labels.of(A), 0, 10**9)
        assert done and not (data / segment_name(done[0])).exists()
        assert answer["note"] is None and answer["points"] == expected["points"]
    finally:
        store.close()


def test_a_segment_retention_deletes_as_the_active_one_is_opened_is_read_again(data):
    # The roll and the deletion land between the listing and the open of the
    # active segment: the pass reads the old active segment, not the one the
    # fact went into, and misses the oldest file. Read again, it is whole.
    store, clock = _busy(data)
    try:
        active = store._log.segments()[-1].name
        done: list[int] = []

        def hook(name: str) -> None:
            if name == active and not done:
                done.append(_retention_deletes_the_oldest(store, clock))

        Counting.passes = 0
        with Hooked(data, hook) as medium:
            answer = series_window(Counting(medium), Labels.of(A), 0, 10**9)
        assert done and Counting.passes == 2
        assert answer["note"] is None and answer["points"]
    finally:
        store.close()


def test_an_rm_of_a_middle_segment_under_the_read_is_a_note(data):
    store, clock = _busy(data)
    middle = store._log.segments()[2].name
    store.close()

    def hook(name: str) -> None:
        if name == middle:
            (data / middle).unlink()  # by no rule of ours: no fact

    with Hooked(data, hook) as medium:
        answer = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
    assert answer["points"] == []
    assert answer["note"].startswith("the log refused the read: segment ")
    assert middle in answer["note"]


def test_an_rm_of_the_active_segment_after_it_was_read_is_a_note(data):
    store, clock = _busy(data)
    active = store._log.segments()[-1].name
    store.close()

    class Removing(LogSeries):
        def _ended(self, log):
            (data / active).unlink()
            return super()._ended(log)

    with DiskMedium(data, base_of, read_only=True) as medium:
        answer = series_window(Removing(medium), Labels.of(A), 0, 10**9)
    start = base_of(active)
    assert answer["note"] == f"segment {start}: read, then gone, and no fact says it went"


def test_a_disk_error_is_a_note(data):
    store, clock = _busy(data)
    store.close()

    class Failing(FileOps):
        def open(self, path, flags, mode=0o644):
            if path.endswith(".seg"):
                raise PermissionError(errno.EACCES, "denied", path)
            return super().open(path, flags, mode)

    with DiskMedium(data, base_of, ops=Failing(), read_only=True) as medium:
        answer = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
    assert answer["points"] == []
    assert answer["note"].startswith("the log refused the read: [Errno 13] denied")


# --- read-only ------------------------------------------------------------------------


class Spying(FileOps):
    """The real calls, each noted with its flags where it has any."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    def open(self, path, flags, mode=0o644):
        self.calls.append(("open", flags))
        return super().open(path, flags, mode)

    def _note(name):  # noqa: N805 (a decorator factory, not a method)
        def wrap(self, *args):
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


def _tree(root: Path) -> dict[str, tuple[bytes, int]]:
    return {
        str(path.relative_to(root)): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_the_read_writes_nothing_and_takes_no_lock_beside_the_writer(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        _fill(store, clock, range(0, 3_000, 10))
        assert compact_inline(store) is not None
        # A torn tail too, which a start would cut.
        with open(data / store._log.segments()[-1].name, "ab") as tail:
            tail.write(b"\x01\x02\x03")
        with pytest.raises(DirectoryLocked):  # the writer holds the directory
            DiskMedium(data, base_of)
        before = _tree(data)
        ops = Spying()
        with DiskMedium(data, base_of, ops=ops, read_only=True) as medium:
            answer = series_window(LogSeries(medium), Labels.of(A), 0, 10**9)
        assert answer["note"] is None and answer["points"]
        assert _tree(data) == before
        named = {name for name, _ in ops.calls}
        assert named.isdisjoint(
            {"write", "truncate", "unlink", "fsync", "sync_directory", "lock", "mkdir"}
        )
        opens = [flags for name, flags in ops.calls if name == "open"]
        assert opens and all(not f & (os.O_CREAT | os.O_RDWR | os.O_WRONLY) for f in opens)


def test_the_layout_is_the_manifest_a_local_start_reads(data):
    # The read verify compares before and after a pass, and the chart after one.
    store, clock = _busy(data)
    entries = tuple((e.start, e.compacted) for e in store._log.manifest())
    active = store._log.segments()[-1].start
    store.close()
    with DiskMedium(data, base_of, read_only=True) as medium:
        assert read_layout(TenantLog(medium, read_only=True)) == Layout(entries, active)
        assert verify_log(medium, None).start == entries[0][0]


# --- the log's new reads -----------------------------------------------------------


def _memory_log(times=range(0, 400, 10)) -> MemoryMedium:
    m, clock = MemoryMedium(), Clock()
    store = TimeSeriesStore(TenantLog(m, SIZE, new_log_id=lambda: bytes(16)), (), clock=clock)
    _fill(store, clock, times)
    store.close()
    return m


def test_the_log_refuses_its_reads_before_recovery():
    log = TenantLog(_memory_log(), SIZE)
    with pytest.raises(RuntimeError, match="recover first"):
        log.definitions()
    with pytest.raises(RuntimeError, match="recover first"):
        log.snapshot_of(0)
    log.close()


def test_a_segments_snapshot_is_read_whatever_its_form_and_reading_state():
    m = _memory_log()
    log = TenantLog(m, SIZE, read_only=True)
    for _ in log.recover()[1]:
        pass
    starts = log.replay_starts()
    *older, hot_, active = [s.start for s in log.segments()]
    assert starts == [hot_, active] and older
    for start in [*older, hot_, active]:
        assert log.snapshot_of(start).lsn == start
    # Read again after: the files read the same, the hot tail's included.
    assert list(log.read_series([1], 0, 1_000)) == list(log.read_series([1], 0, 1_000))
    log.close()


def test_a_segment_without_a_whole_snapshot_is_refused_when_its_snapshot_is_asked():
    m = _memory_log()
    log = TenantLog(m, SIZE, read_only=True)
    for _ in log.recover()[1]:
        pass
    oldest = log.segments()[0].start
    file = m._files[segment_name(oldest)]
    file.entries[:] = file.entries[:1]  # the header only: frames fine, no snapshot
    with pytest.raises(WalCorrupted, match=f"segment {oldest} has no complete snapshot"):
        log.snapshot_of(oldest)
    log.close()


# --- equivalence: what was written in the window comes back, from either form -------


@st.composite
def _histories(draw):
    """Samples of up to three series, each series' times strictly increasing,
    values any float (NaN and the infinities included), and a window."""
    hosts = draw(st.lists(st.sampled_from("abc"), min_size=1, max_size=3, unique=True))
    rows = []
    t = 0
    for _ in range(draw(st.integers(1, 40))):
        t += draw(st.integers(1, 50))
        batch_hosts = draw(st.lists(st.sampled_from(hosts), min_size=1, unique=True))
        values = st.floats(allow_nan=True, allow_infinity=True, width=64)
        rows.append([({**CPU, "host": h}, t, draw(values)) for h in batch_hosts])
    start = draw(st.integers(-10, t + 10))
    end = draw(st.integers(start, t + 20))
    return hosts, rows, start, end


def _json(written, labels, start, end) -> list[list]:
    """The samples written in the window, as the answer spells them (NaN and the
    infinities as strings, whatever a NaN's payload)."""
    return [[t, number(v)] for t, v in _expected(written, labels, start, end)]


def _written_hosts(rows) -> list[str]:
    return sorted({labels["host"] for batch in rows for labels, _, _ in batch})


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_histories())
def test_the_points_are_the_samples_written_in_the_window_from_seg_or_col(history):
    _, rows, start, end = history
    with tempfile.TemporaryDirectory() as root:
        data = Path(root) / "data"
        clock = Clock()
        written = []
        with _ingest(data, clock, retention=False, segment_size=200) as store:
            for batch in rows:
                clock.now = batch[0][1]
                store.append_batch(batch)
                written += batch
            for host in _written_hosts(rows):
                labels = {**CPU, "host": host}
                answer = _read(data, labels, start, end)
                assert answer["note"] is None
                assert answer["points"] == _json(written, labels, start, end)
            while compact_inline(store) is not None:
                pass
        for host in _written_hosts(rows):
            labels = {**CPU, "host": host}
            answer = _read(data, labels, start, end)
            assert answer["note"] is None
            assert answer["points"] == _json(written, labels, start, end)


# --- an episode's chart, end to end ----------------------------------------------------


def _explained(data: Path, config, name="hot") -> dict:
    with open_explorer(data, config) as explorer:
        explorer.refresh()
        [episode] = explorer.view.episodes(name)
        found = evidence(
            explorer.view, name, episode.group_key, episode.opening_lsn, explorer.definition
        )
    assert found is not None
    return found


def test_an_episodes_chart_is_its_series_around_its_decisions(data):
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for t, v in [(1_000, 0.5), (2_000, 0.95), (3_000, 0.97), (4_000, 0.1), (900_000, 0.2)]:
            store.append(TEMP_A, t, v)
    found = _explained(data, tenant(hot()))
    with open_series_log(data) as log:
        answer = episode_chart(log, found, now_ms=WALL)
    assert answer == {
        "series": TEMP_A,
        "start": 2_000 - DEFAULT_SPAN_MS,
        "end": 4_000 + DEFAULT_SPAN_MS,
        "points": [[1_000, 0.5], [2_000, 0.95], [3_000, 0.97], [4_000, 0.1]],
        "beyond_retention": False,
        "note": None,
    }


def test_a_config_opened_episode_is_charted_by_its_matcher_and_group(data):
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(TEMP_A, 1_000, 0.95)
    with open_disk_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    found = _explained(data, tenant(hot(), warm()), "warm")
    assert found["opened"]["inputs"] == []
    with open_series_log(data) as log:
        answer = episode_chart(log, found, now_ms=WALL)
    assert answer["series"] == TEMP_A and answer["points"] == [[1_000, 0.95]]


def test_an_episode_whose_facts_name_no_series_has_a_note(data):
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(TEMP_A, 1_000, 0.95)
    with open_disk_store(data, [hot(), warm()], Receipts(), lambda: WALL):
        pass
    found = _explained(data, None, "warm")  # no config: no matcher recorded
    with open_series_log(data) as log:
        answer = episode_chart(log, found, now_ms=WALL)
    assert answer == {
        "series": None,
        "start": 1_000 - DEFAULT_SPAN_MS,
        "end": WALL,
        "points": [],
        "beyond_retention": False,
        "note": (
            "the episode's facts name no series: no decision has inputs, "
            "and no definition records the check's matcher"
        ),
    }
