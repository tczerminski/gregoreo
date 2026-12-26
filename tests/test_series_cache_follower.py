"""The series cache's follower beside `ingest` (gregoreo/query/infrastructure/
series_follower.py): its rules for what the log does under it (damage and
its second look, a shrink, another log, a roll under way, the segment it
followed gone, the catalog's generations), and its cold reads, refused or
read again, never raised. Answers are compared with a fresh read
(tests/test_series_cache.py's helpers).
"""

import os
from contextlib import closing
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import RecordType, SegmentHeader, encode_segment_header
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import encode_record
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import empty_snapshot
from gregoreo.query import open_series_cache
from gregoreo.query.application.chart import LogMoved, LogRefused
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.application.series_feed import Block
from tests.stores import compact_inline, disk_events, writer_of
from tests.test_chart_reads import CPU, A, B, fill, ingest
from tests.test_retention import Clock
from tests.test_series_cache import cached, follower_on, same


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


# --- the follower's rules ----------------------------------------------------------------


def _problem(cache: SeriesCache) -> str | None:
    """The cache's problem, read afresh after a poll changed it."""
    return cache.problem


def _damage(path: Path, at: int) -> None:
    raw = bytearray(path.read_bytes())
    raw[at] ^= 0xFF
    path.write_bytes(raw)


def test_damage_needs_the_same_verdict_twice(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 50, 10))
        active = data / writer_of(store).segments()[-1].name
        # The segment file the cache follows, named as the medium opens it.
        cache_medium, follower = follower_on(data)
        with cache_medium:
            cache = SeriesCache(follower)
            cache.poll()
            size = active.stat().st_size
            fill(store, clock, range(50, 70, 10))  # two records more
            _damage(active, size + 20)  # the first of them, the second valid
            cache.poll()
            assert cache.problem is None  # once: a restart's rewrite, maybe
            cache.poll()
            problem = _problem(cache)
            assert problem is not None
            assert "corrupted" in problem
            answer = cached(cache, A, 0, 100)
            assert answer["points"] == []
            assert answer["note"] == f"the log refused the read: {cache.problem}"
            problem = cache.problem
            cache.poll()  # sticky: nothing more is read
            assert cache.problem == problem


def test_a_shrink_below_what_was_read_is_a_problem_at_once(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 100, 10))
        start = writer_of(store).segments()[-1].start
    active = data / segment_name(start)
    with open_series_cache(data) as cache:
        with open(active, "r+b") as raw:
            raw.truncate(active.stat().st_size - 1)
        cache.poll()
        assert cache.problem == f"segment {start} is shorter than what was read"


def _forge_segment(data: Path, start: int, log_id: bytes, says: int | None = None) -> None:
    """A whole segment head at `start` (header, empty snapshot, its end), its
    header naming `log_id` and `says` as its start."""
    records = [
        (
            RecordType.SEGMENT_HEADER,
            encode_segment_header(
                SegmentHeader(log_id, says if says is not None else start, bytes(32))
            ),
        ),
        *((RecordType.SNAPSHOT, p) for p in snapshot_codec.encode(empty_snapshot(start))),
        (RecordType.SNAPSHOT_END, b""),
    ]
    raw, lsn = b"", start
    for rtype, payload in records:
        record = encode_record(lsn, rtype, payload)
        raw, lsn = raw + record, lsn + len(record)
    (data / segment_name(start)).write_bytes(raw)


def _closed_at_its_end(data: Path) -> tuple[int, bytes]:
    """A store with a few samples, closed: where its active segment ends, its log id."""
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 50, 10))
        log_id = writer_of(store).log_id
        start = writer_of(store).segments()[-1].start
    return start + (data / segment_name(start)).stat().st_size, log_id


def test_a_segment_of_another_log_is_a_problem_at_once(data: Path) -> None:
    end, _ = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        _forge_segment(data, end, b"\x07" * 16)
        cache.poll()
        assert cache.problem == f"segment {end} belongs to another log"
        assert cached(cache, A, 0, 100)["note"] == f"the log refused the read: {cache.problem}"


def test_a_segment_that_says_another_start_is_damage(data: Path) -> None:
    end, log_id = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        _forge_segment(data, end, log_id, says=end + 1)
        cache.poll()
        assert cache.problem is None
        cache.poll()
        assert cache.problem == f"segment {end} says it starts at {end + 1}"


def test_a_roll_under_way_is_entered_once_its_head_is_whole(data: Path) -> None:
    end, log_id = _closed_at_its_end(data)
    _forge_segment(data, end, log_id)
    whole = (data / segment_name(end)).read_bytes()
    (data / segment_name(end)).write_bytes(whole[:-3])  # its snapshot's end not there yet
    with open_series_cache(data) as cache:
        assert cache.layout().active < end
        cache.poll()
        assert cache.layout().active < end
        (data / segment_name(end)).write_bytes(whole)
        cache.poll()
        assert cache.layout().active == end
        assert cache.problem is None


def test_the_active_segment_gone_with_newer_ones_is_folded_again(data: Path) -> None:
    # A reader that slept past retention: the segment it followed is gone, and
    # newer ones hold the log. It folds them as a fresh start would.
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 100, 10))
        with open_series_cache(data) as cache:
            fill(store, clock, range(100, 3_000, 10))
            assert writer_of(store).segments()[0].start > 0
            cache.poll()
            assert cache.problem is None
            same(cache, data, [(A, 0, 3_000), (B, 2_500, 2_900)])


def test_the_active_segment_gone_alone_is_a_problem(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 50, 10))
        start = writer_of(store).segments()[-1].start
    with open_series_cache(data) as cache:
        (data / segment_name(start)).unlink()
        cache.poll()
        assert cache.problem == f"segment {start} is gone"


def test_a_log_not_created_yet_is_a_note_until_it_is(data: Path) -> None:
    data.mkdir()
    clock = Clock()
    with open_series_cache(data) as cache:
        assert cached(cache, A, 0, 100)["note"] == (
            "the log refused the read: the log is not created yet"
        )
        with ingest(data, clock, retention=False) as store:
            fill(store, clock, range(0, 100, 10))
        cache.poll()
        same(cache, data, [(A, 0, 100)])


def test_a_catalog_compaction_is_followed(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store, open_series_cache(data) as cache:
        first = store.append(A, 0, 1.0)
        store.drop_series({"host": "a"}, "gone")
        generations = {n for n in os.listdir(data) if n.endswith(".catalog")}
        fill(store, clock, range(10, 4_000, 10), hosts="b")
        assert {n for n in os.listdir(data) if n.endswith(".catalog")} != generations
        cache.poll()
        same(cache, data, [(A, 0, 100, first), (B, 0, 4_000)])


def test_definitions_leave_with_their_segment_as_the_catalog_forgets_them(data: Path) -> None:
    # Followed poll by poll: a series defined and dropped in what was the hot
    # tail is named by the catalog alone once that segment rolls out of it,
    # and not at all once the catalog's compaction forgets it.
    clock = Clock()
    with ingest(data, clock) as store, open_series_cache(data) as cache:
        first = store.append(A, 0, 1.0)
        store.drop_series({"host": "a"}, "gone")
        for begin in range(10, 4_000, 50):
            fill(store, clock, range(begin, begin + 50, 10), hosts="b")
            cache.poll()
            same(cache, data, [(A, 0, 100, first)])
        assert cache.problem is None


# --- cold reads beside ingest -------------------------------------------------------------


def test_a_cold_segment_gone_before_the_poll_saw_why_is_read_again_after_it(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
        with open_series_cache(data, cache_bytes=0) as cache:
            start = compact_inline(store)  # the .seg retired; not polled yet
            answer = cached(cache, A, 0, 100)
            assert answer["points"] == []
            assert "changed under the read" in (answer["note"] or "")
            cache.poll()
            same(cache, data, [(A, 0, 100)])
            assert start == 0


def _compacted_store(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
        while compact_inline(store) is not None:
            pass


def test_a_col_must_be_this_logs_and_this_segments(tmp_path: Path) -> None:
    ours, theirs = tmp_path / "ours", tmp_path / "theirs"
    _compacted_store(ours)
    _compacted_store(theirs)  # the same history: the same LSNs, another log id
    cols = sorted(n.name for n in (ours / "wal").iterdir() if n.name.endswith(".col"))
    medium, follower = follower_on(ours)
    with medium:
        SeriesCache(follower).poll()
        first, second = (int(n[:-4]) for n in cols[:2])
        (ours / compacted_name(first)).write_bytes((theirs / compacted_name(first)).read_bytes())
        with pytest.raises(LogRefused, match="belongs to another log"):
            follower.blocks(first)
        (ours / compacted_name(first)).write_bytes((ours / compacted_name(second)).read_bytes())
        with pytest.raises(LogRefused, match=f"says it starts at {second}"):
            follower.last_timestamps(first, compacted=True)
        (ours / compacted_name(first)).write_bytes(b"")
        with pytest.raises(LogRefused, match="is empty"):
            follower.last_timestamps(first, compacted=True)
        (ours / compacted_name(first)).unlink()
        with pytest.raises(LogMoved):
            follower.block(first, Block(0, 0, 0, 0, 1, 0, 0, 0.0, 0.0))


def test_a_cold_seg_without_its_head_is_refused(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
    medium, follower = follower_on(data)
    with medium:
        SeriesCache(follower).poll()
        raw = (data / segment_name(0)).read_bytes()
        (data / segment_name(0)).write_bytes(raw[:60])  # the header record only
        with pytest.raises(LogRefused, match="segment 0 has no complete snapshot"):
            follower.columns(0)


def test_a_damaged_cold_segment_is_a_note(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
    _damage(data / segment_name(0), (data / segment_name(0)).stat().st_size - 3)
    with open_series_cache(data) as cache:
        answer = cached(cache, A, 0, 100)
        assert answer["points"] == []
        assert (answer["note"] or "").startswith("the log refused the read: ")


def test_an_anchor_rewritten_is_a_problem_at_once(data: Path) -> None:
    end, _ = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        start = cache.layout().active
        _damage(data / segment_name(start), end - start - 1)  # the last record read
        cache.poll()
        assert cache.problem == f"segment {start} changed where it was read"


def test_a_framing_record_among_events_is_damage(data: Path) -> None:
    end, _ = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        start = cache.layout().active
        with open(data / segment_name(start), "ab") as raw:
            raw.write(encode_record(end, RecordType.SNAPSHOT_END, b""))
        cache.poll()
        cache.poll()
        assert cache.problem == f"framing record of type {RecordType.SNAPSHOT_END} among events"


def test_segments_without_a_catalog_are_refused_on_the_second_look(data: Path) -> None:
    _closed_at_its_end(data)
    (data / catalog_name(0)).unlink()
    with open_series_cache(data) as cache:
        assert cache.problem is None
        cache.poll()
        assert cache.problem == "segments without a complete catalog generation"


def test_a_newest_segment_compacted_is_refused(data: Path) -> None:
    _closed_at_its_end(data)
    start = max(int(n.name[:-4]) for n in (data / "wal").iterdir())
    (data / segment_name(start)).rename(data / compacted_name(start))
    with open_series_cache(data) as cache:
        cache.poll()
        assert cache.problem == f"the newest segment, {start}, is compacted"


def test_a_fold_reads_no_compacted_segment_as_hot(data: Path) -> None:
    # The hot tail is never compacted; were H a `.col` (the active segment
    # removed by hand), the fold reads A alone, and H as a cold segment.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
        while compact_inline(store) is not None:
            pass
        starts = [s.start for s in writer_of(store).segments()]
        assert writer_of(store).segments()[-3].compacted
    (data / segment_name(starts[-1])).unlink()
    with open_series_cache(data) as cache:
        assert cache.problem is None
        assert cache.layout().active == starts[-2]


def test_the_names_read_are_only_the_logs(data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # A medium may list more than the log's names (a disk lists only those):
    # one without digits, and starts and a generation in another padding
    # than the log writes. None is read: the cache follows the log as if
    # they were not there.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 100, 10))
    medium, follower = follower_on(data)
    listed = medium.names
    monkeypatch.setattr(
        medium,
        "names",
        lambda: sorted([*listed(), "notes", "wal/5.seg", "wal/3.col", "series.9.catalog"]),
    )
    with medium:
        cache = SeriesCache(follower)
        cache.poll()
        same(cache, data, [(A, 0, 100)])
        assert cache.problem is None


def test_a_catalog_generation_being_written_is_not_read(data: Path) -> None:
    # A generation without its end yet beside the current one: the current one
    # holds the catalog (a catalog compaction under way).
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 100, 10))
    current = (data / catalog_name(0)).read_bytes()
    (data / catalog_name(10**12)).write_bytes(current[: len(current) // 2])
    with open_series_cache(data) as cache:
        same(cache, data, [(A, 0, 100)])
        assert cache.problem is None


def _plain_store(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))


def test_a_cold_seg_of_another_log_is_a_note_never_an_exception(tmp_path: Path) -> None:
    ours, theirs = tmp_path / "ours", tmp_path / "theirs"
    _plain_store(ours)
    _plain_store(theirs)  # the same history: the same LSNs, another log id
    with open_series_cache(ours) as cache:
        (ours / segment_name(0)).write_bytes((theirs / segment_name(0)).read_bytes())
        answer = cached(cache, A, 0, 100)
        assert answer["points"] == []
        assert answer["note"] == ("the log refused the read: segment 0 belongs to another log")
        assert cache.problem is None  # a cold read's refusal is the read's, not the follower's


def test_the_oldest_head_of_another_log_is_refused(tmp_path: Path) -> None:
    ours, theirs = tmp_path / "ours", tmp_path / "theirs"
    _plain_store(ours)
    _plain_store(theirs)
    medium, follower = follower_on(ours)
    with medium:
        SeriesCache(follower).poll()
        (ours / segment_name(0)).write_bytes((theirs / segment_name(0)).read_bytes())
        with pytest.raises(LogRefused, match="segment 0 belongs to another log"):
            follower.last_timestamps(0, compacted=False)
        with pytest.raises(LogRefused, match="segment 0 belongs to another log"):
            follower.columns(0)


def test_the_newest_sample_before_a_record_is_the_same_of_each_form(data: Path) -> None:
    """Before each batch of the log, by the segment that holds it: what the segment has before
    that record, and for a series with none there what its head says. The expected times are
    counted from the records themselves. A `.col` that a compaction has not finished stands
    beside its `.seg`, and is not read."""
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 300, 10))
    written = [
        (entry.lsn, entry.event.series_id, entry.event.sample.timestamp)
        for entry in disk_events(data)
        if isinstance(entry.event, SampleAppended)
    ]
    starts = sorted(int(path.stem) for path in (data / "wal").iterdir())
    records: list[int] = []
    with DiskMedium(data, base_of, read_only=True) as medium:
        for start in starts:
            with closing(medium.open(segment_name(start), start)) as file:
                records += [lsn for lsn, _, _ in file.follow(start)]
    newest: dict[int, int] = {}
    expected: list[tuple[int, dict[int, int]]] = []
    for lsn, series_id, timestamp in written:
        # A batch is one record, and its samples have places of their own in it.
        if timestamp > max(newest.values(), default=-1):
            expected.append((max(at for at in records if at <= lsn), dict(newest)))
        newest[series_id] = timestamp
    assert len(expected) == 30
    assert len(starts) > 2
    assert len(newest) > 1

    def _all_as_expected() -> None:
        medium, follower = follower_on(data)
        with medium:
            SeriesCache(follower).poll()
            for lsn, times in expected:
                start = max(start for start in starts if start <= lsn)
                assert follower.last_before(start, lsn, newest.keys()) == times
                for series_id in newest:
                    of_one = {i: t for i, t in times.items() if i == series_id}
                    assert follower.last_before(start, lsn, {series_id}) == of_one

    _all_as_expected()
    (data / compacted_name(starts[0])).write_bytes(b"not whole")
    _all_as_expected()
    (data / compacted_name(starts[0])).unlink()
    with ingest(data, clock, retention=False) as store:
        while compact_inline(store) is not None:
            pass
    assert (data / compacted_name(starts[0])).exists()
    assert not (data / segment_name(starts[0])).exists()
    _all_as_expected()


def test_a_blocks_value_range_is_the_indexs(data: Path) -> None:
    _compacted_store(data)
    medium, follower = follower_on(data)
    with medium:
        SeriesCache(follower).poll()
        blocks = [b for found in follower.blocks(0).values() for b in found]
        _, values = follower.block(0, blocks[0])
        assert (blocks[0].min_value, blocks[0].max_value) == (min(values), max(values))


# --- a failed poll: doubted at its place, believed at the same place again -----------------

C = {**CPU, "host": "c"}
EIO = "[Errno 5] Input/output error"
DOUBT_NOTE = (
    f"the series log could not be read on the last poll ({EIO}); it is read again on the next one"
)
"""What a chart that finds no series says after a poll that stopped short on a
failure not believed yet: no "refused" (the log refused nothing for good),
no "unreadable" (one read failed, the next may not), and when it is read
again."""
HELD_NOTE = f"the series log could not be read on the last poll ({EIO}); the chart may end short"
"""What a held series' chart says meanwhile: its points, and that they may stop
short of what the log holds (a page built now stays on screen until a
reload, and must not claim an absence from a read known to be incomplete)."""


class _FailingFrom(FileOps):
    """pread fails with EIO at and past a file offset, per file (`at`, by the
    file's name). The follower reads a record at a time (header, then
    payload), so a poll gives every whole record before the offset and stops
    at the first record from it."""

    def __init__(self) -> None:
        self.at: dict[str, int] = {}
        self._names: dict[int, str] = {}

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._names[fd] = os.path.basename(path)
        return fd

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        at = self.at.get(self._names.get(fd, ""))
        if at is not None and offset >= at:
            raise OSError(5, "Input/output error")
        return super().pread(fd, n, offset)


def _doubting(
    data: Path, clock: Clock, store: TimeSeriesStore
) -> tuple[DiskMedium, _FailingFrom, SeriesCache]:
    """A cache that folded A and B at 0, 10 and 20, its reads failable."""
    fill(store, clock, range(0, 30, 10))
    ops = _FailingFrom()
    medium, follower = follower_on(data, ops)
    cache = SeriesCache(follower)
    cache.poll()
    return medium, ops, cache


def file_ends(data: Path, *names: str) -> dict[str, int]:
    """Each file's size now, by its name: what fails from there on."""
    return {Path(name).name: (data / name).stat().st_size for name in names}


def test_the_same_failure_at_a_new_place_is_doubted_again(data: Path) -> None:
    # The audit follower's rule (tests/test_audit_follower.py, the same name):
    # a poll that moved on and then failed with the same text met a new
    # failure. Believed only when the next poll meets it where it stopped.
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=1 << 20) as store:
        medium, ops, cache = _doubting(data, clock, store)
        with medium:
            active = writer_of(store).segments()[-1].name
            first = file_ends(data, active)
            fill(store, clock, [30], hosts="a")
            second = file_ends(data, active)
            fill(store, clock, [40], hosts="a")
            assert writer_of(store).segments()[-1].name == active  # no roll
            ops.at = first
            cache.poll()
            assert cache.problem is None
            assert cached(cache, A, 0, 100)["points"] == [(0, 0.0), (10, 1.0), (20, 2.0)]
            ops.at = second  # the same error, one record further on
            cache.poll()
            assert cache.problem is None
            assert cached(cache, A, 0, 100)["points"][-1] == (30, 3.0)
            cache.poll()  # the same error at the same place: an I/O error is
            assert cache.problem is None  # never believed (second_look.py)
            assert cache.doubt == EIO


def _doubt_past_c(
    data: Path, clock: Clock, store: TimeSeriesStore
) -> tuple[DiskMedium, _FailingFrom, SeriesCache]:
    """A cache whose last poll failed at the catalog's and the active segment's
    ends of before C was written: C is defined past the failure."""
    medium, ops, cache = _doubting(data, clock, store)
    ops.at = file_ends(data, catalog_name(0), writer_of(store).segments()[-1].name)
    fill(store, clock, [30], hosts="abc")
    cache.poll()
    return medium, ops, cache


def test_during_a_doubt_a_held_series_answers_and_an_unheld_one_says_why_not(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=1 << 20) as store:
        medium, _, cache = _doubt_past_c(data, clock, store)
        with medium:
            assert cache.problem is None
            held = cached(cache, A, 0, 100)
            assert held["points"] == [(0, 0.0), (10, 1.0), (20, 2.0)]
            assert held["note"] == HELD_NOTE
            unheld = cached(cache, C, 0, 100)
            assert unheld["points"] == []
            assert unheld["note"] == DOUBT_NOTE
            assert "refused" not in unheld["note"]
            assert "unreadable" not in unheld["note"]


class NoOpen(_FailingFrom):
    """Also: opening any of the log's files fails with `error` while `error` is set."""

    error: OSError | None = None

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        if self.error is not None:
            raise self.error
        return super().open(path, flags, mode)


@pytest.mark.parametrize("polls", [2, 3, 4, 5])
@pytest.mark.parametrize("kind", ["pread EIO", "open EMFILE"])
def test_an_io_doubt_is_never_believed_and_reads_on_once_it_goes(
    data: Path, kind: str, polls: int
) -> None:
    """An OSError for 2 to 5 polls, then a disk that reads: every poll a doubt
    (held series answer with the note, an unheld one says it is read again),
    never a problem; then the cache reads what it missed."""
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=1 << 20) as store:
        fill(store, clock, range(0, 30, 10))
        ops = NoOpen()
        medium, follower = follower_on(data, ops)
        with medium:
            cache = SeriesCache(follower)
            cache.poll()
            # Fails from where the files end now: the new records are past it.
            ends = file_ends(data, catalog_name(0), writer_of(store).segments()[-1].name)
            fill(store, clock, [30], hosts="abc")
            if kind == "pread EIO":
                ops.at = ends
                said = EIO
            else:
                ops.error = OSError(24, "Too many open files")
                said = "[Errno 24] Too many open files"
            for _ in range(polls):
                cache.poll()
                assert cache.problem is None
                assert cache.doubt == said
                assert cached(cache, C, 0, 100)["points"] == []
            ops.at, ops.error = {}, None
            cache.poll()
            assert cache.problem is None
            assert cache.doubt is None
            answer = cached(cache, C, 0, 100)
            assert (answer["points"], answer["note"]) == ([(30, 5.0)], None)
            assert cached(cache, A, 0, 100)["note"] is None


def test_a_clean_poll_after_a_doubt_reads_what_it_missed(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=1 << 20) as store:
        medium, ops, cache = _doubt_past_c(data, clock, store)
        with medium:
            ops.at = {}
            cache.poll()
            assert cache.problem is None
            answer = cached(cache, C, 0, 100)
            assert (answer["points"], answer["note"]) == ([(30, 5.0)], None)
