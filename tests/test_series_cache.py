"""The series cache of `query`: one long-lived reader whose chart answers are
exactly a fresh read's (gregoreo/application/series_cache.py, followed by
gregoreo/infrastructure/series_follower.py).

The oracle is Task 4's read, `series_window` over `open_series_log`: a local
start per chart. Every answer here is compared with it on real stores in
`tmp_path`; the stateful machine (tests/test_series_cache_machine.py) does
the same after every step of a random history. Below: what the follower
does beside a writer (torn tails, restarts, files going, damage and its
second look), what a poll costs, that nothing is written, and the cache's
own rules (a scripted feed): the budget, eviction, and reads between polls.
"""

import os
import tracemalloc
from pathlib import Path

import pytest

from gregoreo import open_series_cache, open_series_log
from gregoreo.application.chart import (
    LogMoved,
    LogRefused,
    Selector,
    episode_chart,
    series_window,
)
from gregoreo.application.series_cache import (
    DEFAULT_CACHE_BYTES,
    Block,
    SeriesCache,
)
from gregoreo.domain import (
    Labels,
)
from gregoreo.infrastructure import snapshot_codec
from gregoreo.infrastructure.disk_medium import DirectoryLocked, DiskMedium, FileOps
from gregoreo.infrastructure.event_log import RecordType, SegmentHeader, encode_segment_header
from gregoreo.infrastructure.series_follower import LogFollower
from gregoreo.infrastructure.tenant_log import (
    base_of,
    catalog_name,
    compacted_name,
    empty_snapshot,
    segment_name,
)
from gregoreo.infrastructure.wal import encode_record
from tests.stores import compact_inline
from tests.test_chart_reads import CPU, A, B, Spying, _fill, _ingest, _tree
from tests.test_retention import Clock

C = {**CPU, "host": "c"}


@pytest.fixture
def data(tmp_path) -> Path:
    return tmp_path / "data"


def _oracle(data: Path, selector, start: int, end: int, as_of=None) -> dict:
    with open_series_log(data) as log:
        return series_window(log, _selector(selector), start, end, as_of_lsn=as_of)


def _selector(selector) -> Selector:
    return selector if isinstance(selector, Selector) else Selector(Labels.of(selector))


def _cached(cache: SeriesCache, selector, start: int, end: int, as_of=None) -> dict:
    return series_window(cache, _selector(selector), start, end, as_of_lsn=as_of)


def _same(cache: SeriesCache, data: Path, queries) -> None:
    """Every query answered by the cache as a fresh read answers it."""
    for query in queries:
        assert _cached(cache, *query) == _oracle(data, *query), query


def _follower(data: Path, ops: FileOps | None = None):
    medium = DiskMedium(data, base_of, ops=ops, read_only=True)
    return medium, LogFollower(medium)


# --- cache == a fresh read, on real stores ---------------------------------------------


def test_a_fresh_cache_answers_as_a_fresh_read(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 900, 10))
        assert len(store._log.segments()) > 4
    with open_series_cache(data) as cache:
        _same(cache, data, [(A, 0, 1_000), (B, 100, 300), (A, 880, 900), (C, 0, 10)])
        assert _cached(cache, A, 0, 1_000)["points"][0] == [0, 0.0]


def test_the_cache_follows_rolls_compaction_and_retention(data):
    clock = Clock()
    with _ingest(data, clock) as store, open_series_cache(data) as cache:
        for begin in range(0, 4_000, 200):
            _fill(store, clock, range(begin, begin + 200, 10))
            compact_inline(store)
            cache.poll()
            now = clock.now
            _same(cache, data, [(A, 0, now + 1), (B, now - 500, now - 100), (A, now - 50, now)])
        assert store._log.segments()[0].start > 0  # retention deleted some
        assert any(s.compacted for s in store._log.segments())


def test_a_window_beyond_retention_says_so(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        _fill(store, clock, range(0, 3_000, 10))
    with open_series_cache(data) as cache:
        answer = _cached(cache, A, 0, 3_000)
        assert answer["beyond_retention"] is True
        assert answer == _oracle(data, A, 0, 3_000)


def test_a_series_dropped_and_written_again_is_named_by_its_lsn(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store, open_series_cache(data) as cache:
        first = store.append(A, 10, 1.0)
        store.drop_series({"host": "a"}, "moved racks")
        again = store.append(A, 30, 3.0)
        cache.poll()
        queries = [(A, 0, 100, first), (A, 0, 100, again), (A, 0, 100), (A, 0, 100, 0)]
        _same(cache, data, queries)
        assert _cached(cache, A, 0, 100, first)["points"] == [[10, 1.0]]


def test_a_dropped_series_below_the_hot_tail_resolves_from_the_catalog(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        first = store.append(A, 10, 1.0)
        store.drop_series({"host": "a"}, "gone")
        _fill(store, clock, range(100, 900, 10), hosts="b")
        assert store._log.hot_tail_start() > first
    with open_series_cache(data) as cache:
        _same(cache, data, [(A, 0, 100, first), (A, 0, 100)])
        assert _cached(cache, A, 0, 100, first)["points"] == [[10, 1.0]]


def test_groups_select_as_a_check_does(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 300, 10))
    one = Selector(Labels.of(CPU), Labels.of({"host": "a"}))
    many = Selector(Labels.of(CPU), Labels.of({}))
    none = Selector(Labels.of(CPU), Labels.of({"host": "zz"}))
    with open_series_cache(data) as cache:
        _same(cache, data, [(one, 0, 300), (many, 0, 300), (none, 0, 300)])
        assert "has 2 series" in _cached(cache, many, 0, 300)["note"]


def test_an_episode_chart_reads_through_the_cache(data):
    # episode_chart takes the cache as its SeriesLog, as it takes the slow read.
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 300, 10))
    evidence = {
        "opened": {"at": 200, "lsn": 1, "identity": "x@1"},
        "closed": None,
        "facts": [
            {
                "kind": "transition",
                "clock": "data",
                "at": 200,
                "lsn": 10**9,
                "inputs": [{"labels": A, "timestamp": 200}],
            }
        ],
        "definitions": {},
        "group": {},
    }
    with open_series_cache(data) as cache, open_series_log(data) as log:
        assert episode_chart(cache, evidence, 300) == episode_chart(log, evidence, 300)


# --- beside the writer --------------------------------------------------------------------


def test_a_poll_folds_what_was_appended_since(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store, open_series_cache(data) as cache:
        _fill(store, clock, range(0, 100, 10))
        assert _cached(cache, A, 0, 1_000)["points"] == []  # nothing polled yet
        cache.poll()
        assert len(_cached(cache, A, 0, 1_000)["points"]) == 10
        _fill(store, clock, range(100, 600, 10))
        cache.poll()
        _same(cache, data, [(A, 0, 1_000)])


def test_a_torn_tail_is_left_and_read_once_the_restart_cuts_it(data):
    clock = Clock()
    store = _ingest(data, clock, retention=False)
    _fill(store, clock, range(0, 300, 10))
    active = data / store._log.segments()[-1].name
    store.close()
    with open(active, "ab") as tail:
        tail.write(b"\x01\x02\x03")
    with open_series_cache(data) as cache:
        _same(cache, data, [(A, 0, 1_000)])
        with _ingest(data, clock, retention=False) as store:  # the restart cuts it
            _fill(store, clock, range(300, 400, 10))
        cache.poll()
        assert cache.problem is None
        _same(cache, data, [(A, 0, 1_000), (B, 250, 350)])


def test_a_restart_while_followed_is_followed(data):
    clock = Clock()
    with open_series_cache(data.parent) as _:
        pass  # the parent exists: an empty directory is no log, and no error
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 200, 10))
    with open_series_cache(data) as cache:
        for begin in range(200, 800, 200):
            with _ingest(data, clock, retention=False) as store:
                _fill(store, clock, range(begin, begin + 200, 10))
            cache.poll()
            _same(cache, data, [(A, 0, 1_000)])
        assert cache.problem is None


def test_the_cache_writes_nothing_and_takes_no_lock_beside_the_writer(data):
    clock = Clock()
    with _ingest(data, clock) as store:
        _fill(store, clock, range(0, 3_000, 10))
        assert compact_inline(store) is not None
        with open(data / store._log.segments()[-1].name, "ab") as tail:
            tail.write(b"\x01\x02\x03")  # a torn tail, which a start would cut
        with pytest.raises(DirectoryLocked):
            DiskMedium(data, base_of)
        before = _tree(data)
        ops = Spying()
        medium, follower = _follower(data, ops)
        with medium:
            cache = SeriesCache(follower, cache_bytes=0)
            cache.poll()
            cache.poll()
            for start in (0, 1_000, 2_500):
                assert _cached(cache, A, start, start + 400)["note"] is None
        assert _tree(data) == before
        named = {name for name, _ in ops.calls}
        assert named.isdisjoint(
            {"write", "truncate", "unlink", "fsync", "sync_directory", "lock", "mkdir"}
        )
        opens = [flags for name, flags in ops.calls if name == "open"]
        assert opens and all(not f & (os.O_CREAT | os.O_RDWR | os.O_WRONLY) for f in opens)


class _Counting(FileOps):
    def __init__(self) -> None:
        self.preads = 0

    def pread(self, fd, n, offset):
        self.preads += 1
        return super().pread(fd, n, offset)


def _preads_of_one_scrape(data: Path, history: int) -> int:
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, history, 10))
        ops = _Counting()
        medium, follower = _follower(data, ops)
        with medium:
            cache = SeriesCache(follower)
            cache.poll()
            _fill(store, clock, [history])
            ops.preads = 0
            cache.poll()
            return ops.preads


def test_a_poll_costs_the_new_records_not_the_log(tmp_path):
    short = _preads_of_one_scrape(tmp_path / "short", 200)
    long = _preads_of_one_scrape(tmp_path / "long", 4_000)
    assert short == long and short < 20


# --- the follower's rules ----------------------------------------------------------------


def _damage(path: Path, at: int) -> None:
    raw = bytearray(path.read_bytes())
    raw[at] ^= 0xFF
    path.write_bytes(raw)


def test_damage_needs_the_same_verdict_twice(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 50, 10))
        active = data / store._log.segments()[-1].name
        cache_medium, follower = _follower(data)
        with cache_medium:
            cache = SeriesCache(follower)
            cache.poll()
            size = active.stat().st_size
            _fill(store, clock, range(50, 70, 10))  # two records more
            _damage(active, size + 20)  # the first of them, the second valid
            cache.poll()
            assert cache.problem is None  # once: a restart's rewrite, maybe
            cache.poll()
            assert cache.problem is not None and "corrupted" in cache.problem
            answer = _cached(cache, A, 0, 100)
            assert answer["points"] == []
            assert answer["note"] == f"the log refused the read: {cache.problem}"
            problem = cache.problem
            cache.poll()  # sticky: nothing more is read
            assert cache.problem == problem


def test_a_shrink_below_what_was_read_is_a_problem_at_once(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 100, 10))
        start = store._log.segments()[-1].start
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
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 50, 10))
        log_id = store._log.log_id
        start = store._log.segments()[-1].start
    return start + (data / segment_name(start)).stat().st_size, log_id


def test_a_segment_of_another_log_is_a_problem_at_once(data):
    end, _ = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        _forge_segment(data, end, b"\x07" * 16)
        cache.poll()
        assert cache.problem == f"segment {end} belongs to another log"
        assert _cached(cache, A, 0, 100)["note"] == f"the log refused the read: {cache.problem}"


def test_a_segment_that_says_another_start_is_damage(data):
    end, log_id = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        _forge_segment(data, end, log_id, says=end + 1)
        cache.poll()
        assert cache.problem is None
        cache.poll()
        assert cache.problem == f"segment {end} says it starts at {end + 1}"


def test_a_roll_under_way_is_entered_once_its_head_is_whole(data):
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


def test_the_active_segment_gone_with_newer_ones_is_folded_again(data):
    # A reader that slept past retention: the segment it followed is gone, and
    # newer ones hold the log. It folds them as a fresh start would.
    clock = Clock()
    with _ingest(data, clock) as store:
        _fill(store, clock, range(0, 100, 10))
        with open_series_cache(data) as cache:
            _fill(store, clock, range(100, 3_000, 10))
            assert store._log.segments()[0].start > 0
            cache.poll()
            assert cache.problem is None
            _same(cache, data, [(A, 0, 3_000), (B, 2_500, 2_900)])


def test_the_active_segment_gone_alone_is_a_problem(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 50, 10))
        start = store._log.segments()[-1].start
    with open_series_cache(data) as cache:
        (data / segment_name(start)).unlink()
        cache.poll()
        assert cache.problem == f"segment {start} is gone"


def test_a_log_not_created_yet_is_a_note_until_it_is(data):
    data.mkdir()
    clock = Clock()
    with open_series_cache(data) as cache:
        assert _cached(cache, A, 0, 100)["note"] == (
            "the log refused the read: the log is not created yet"
        )
        with _ingest(data, clock, retention=False) as store:
            _fill(store, clock, range(0, 100, 10))
        cache.poll()
        _same(cache, data, [(A, 0, 100)])


def test_a_catalog_compaction_is_followed(data):
    clock = Clock()
    with _ingest(data, clock) as store, open_series_cache(data) as cache:
        first = store.append(A, 0, 1.0)
        store.drop_series({"host": "a"}, "gone")
        generations = {n for n in os.listdir(data) if n.endswith(".catalog")}
        _fill(store, clock, range(10, 4_000, 10), hosts="b")
        assert {n for n in os.listdir(data) if n.endswith(".catalog")} != generations
        cache.poll()
        _same(cache, data, [(A, 0, 100, first), (B, 0, 4_000)])


def test_definitions_leave_with_their_segment_as_the_catalog_forgets_them(data):
    # Followed poll by poll: a series defined and dropped in what was the hot
    # tail is named by the catalog alone once that segment rolls out of it,
    # and not at all once the catalog's compaction forgets it.
    clock = Clock()
    with _ingest(data, clock) as store, open_series_cache(data) as cache:
        first = store.append(A, 0, 1.0)
        store.drop_series({"host": "a"}, "gone")
        for begin in range(10, 4_000, 50):
            _fill(store, clock, range(begin, begin + 50, 10), hosts="b")
            cache.poll()
            _same(cache, data, [(A, 0, 100, first)])
        assert cache.problem is None


# --- cold reads beside ingest -------------------------------------------------------------


def test_a_cold_segment_gone_before_the_poll_saw_why_is_read_again_after_it(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 900, 10))
        with open_series_cache(data, cache_bytes=0) as cache:
            start = compact_inline(store)  # the .seg retired; not polled yet
            answer = _cached(cache, A, 0, 100)
            assert answer["points"] == [] and "changed under the read" in answer["note"]
            cache.poll()
            _same(cache, data, [(A, 0, 100)])
            assert start == 0


def _compacted_store(data: Path) -> None:
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 900, 10))
        while compact_inline(store) is not None:
            pass


def test_a_col_must_be_this_logs_and_this_segments(tmp_path):
    ours, theirs = tmp_path / "ours", tmp_path / "theirs"
    _compacted_store(ours)
    _compacted_store(theirs)  # the same history: the same LSNs, another log id
    cols = sorted(n.name for n in (ours / "wal").iterdir() if n.name.endswith(".col"))
    medium, follower = _follower(ours)
    with medium:
        SeriesCache(follower).poll()
        first, second = (int(n[:-4]) for n in cols[:2])
        (ours / compacted_name(first)).write_bytes((theirs / compacted_name(first)).read_bytes())
        with pytest.raises(LogRefused, match="belongs to another log"):
            follower.blocks(first)
        (ours / compacted_name(first)).write_bytes((ours / compacted_name(second)).read_bytes())
        with pytest.raises(LogRefused, match=f"says it starts at {second}"):
            follower.last_timestamps(first, True)
        (ours / compacted_name(first)).write_bytes(b"")
        with pytest.raises(LogRefused, match="is empty"):
            follower.last_timestamps(first, True)
        (ours / compacted_name(first)).unlink()
        with pytest.raises(LogMoved):
            follower.block(first, Block(0, 0, 0, 0, 1, 0, 0))


def test_a_cold_seg_without_its_head_is_refused(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 900, 10))
    medium, follower = _follower(data)
    with medium:
        SeriesCache(follower).poll()
        raw = (data / segment_name(0)).read_bytes()
        (data / segment_name(0)).write_bytes(raw[:60])  # the header record only
        with pytest.raises(LogRefused, match="segment 0 has no complete snapshot"):
            follower.columns(0)


def test_a_damaged_cold_segment_is_a_note(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 900, 10))
    _damage(data / segment_name(0), (data / segment_name(0)).stat().st_size - 3)
    with open_series_cache(data) as cache:
        answer = _cached(cache, A, 0, 100)
        assert answer["points"] == []
        assert answer["note"].startswith("the log refused the read: ")


def test_an_anchor_rewritten_is_a_problem_at_once(data):
    end, _ = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        start = cache.layout().active
        _damage(data / segment_name(start), end - start - 1)  # the last record read
        cache.poll()
        assert cache.problem == f"segment {start} changed where it was read"


def test_a_framing_record_among_events_is_damage(data):
    end, _ = _closed_at_its_end(data)
    with open_series_cache(data) as cache:
        start = cache.layout().active
        with open(data / segment_name(start), "ab") as raw:
            raw.write(encode_record(end, RecordType.SNAPSHOT_END, b""))
        cache.poll()
        cache.poll()
        assert cache.problem == f"framing record of type {RecordType.SNAPSHOT_END} among events"


def test_segments_without_a_catalog_are_refused_on_the_second_look(data):
    _closed_at_its_end(data)
    (data / catalog_name(0)).unlink()
    with open_series_cache(data) as cache:
        assert cache.problem is None
        cache.poll()
        assert cache.problem == "segments without a complete catalog generation"


def test_a_newest_segment_compacted_is_refused(data):
    end, _ = _closed_at_its_end(data)
    start = max(int(n.name[:-4]) for n in (data / "wal").iterdir())
    (data / segment_name(start)).rename(data / compacted_name(start))
    with open_series_cache(data) as cache:
        cache.poll()
        assert cache.problem == f"the newest segment, {start}, is compacted"


def test_a_fold_reads_no_compacted_segment_as_hot(data):
    # The hot tail is never compacted; were H a `.col` (the active segment
    # removed by hand), the fold reads A alone, and H as a cold segment.
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 900, 10))
        while compact_inline(store) is not None:
            pass
        starts = [s.start for s in store._log.segments()]
        assert store._log.segments()[-3].compacted
    (data / segment_name(starts[-1])).unlink()
    with open_series_cache(data) as cache:
        assert cache.problem is None
        assert cache.layout().active == starts[-2]


def test_the_names_read_are_only_the_logs():
    from gregoreo.infrastructure.series_follower import _starts

    names = ["audit.log", "wal/5.seg", segment_name(7), compacted_name(3), catalog_name(9)]
    assert _starts(names) == ({7}, {3}, [9])


def test_a_catalog_generation_being_written_is_not_read(data):
    # A generation without its end yet beside the current one: the current one
    # holds the catalog (a catalog compaction under way).
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 100, 10))
    current = (data / catalog_name(0)).read_bytes()
    (data / catalog_name(10**12)).write_bytes(current[: len(current) // 2])
    with open_series_cache(data) as cache:
        _same(cache, data, [(A, 0, 100)])
        assert cache.problem is None


# --- the budget -----------------------------------------------------------------------------


def test_eviction_under_a_tiny_budget_changes_no_answer(data):
    clock = Clock()
    with _ingest(data, clock, retention=False) as store:
        _fill(store, clock, range(0, 2_000, 10))
        while compact_inline(store) is not None:
            pass
    queries = [(A, s, s + 300) for s in range(0, 2_000, 150)] + [(B, 0, 2_000)]
    with open_series_cache(data) as big, open_series_cache(data, cache_bytes=1) as tiny:
        for _ in range(2):
            for query in queries:
                assert _cached(tiny, *query) == _cached(big, *query)
                assert tiny.cold_bytes <= 1
        assert big.cold_bytes > 0


def test_the_default_budget_is_documented():
    assert DEFAULT_CACHE_BYTES == 256 << 20


def test_the_bytes_counted_are_the_bytes_held(data):
    # Honest accounting: what the cache counts is within a quarter of what
    # Python allocated for it, for the hot tail and for decoded cold segments.
    clock = Clock()
    with _ingest(data, clock, retention=False, segment_size=200_000) as store:
        _fill(store, clock, range(0, 60_000, 10), hosts="abcdefgh")
        assert len(store._log.segments()) >= 5
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        with open_series_cache(data) as cache:
            hot = tracemalloc.get_traced_memory()[0] - before
            assert 0.75 * hot <= cache.hot_bytes <= 1.25 * hot
            middle = tracemalloc.get_traced_memory()[0]
            for host in "abcdefgh":
                _cached(cache, {**CPU, "host": host}, 0, 60_000)
            cold = tracemalloc.get_traced_memory()[0] - middle
            assert cache.cold_bytes > 0
            assert 0.75 * cold <= cache.cold_bytes <= 1.25 * cold
    finally:
        tracemalloc.stop()
