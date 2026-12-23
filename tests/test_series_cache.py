"""The series cache of `query`: one long-lived reader whose chart answers are
exactly a fresh read's (gregoreo/query/application/series_cache.py, followed by
gregoreo/query/infrastructure/series_follower.py).

The oracle is a fresh read, `series_window` over `open_series_log`: a local
start per chart. Every answer here is compared with it on real stores in
`tmp_path`; the stateful machine (tests/test_series_cache_machine.py) does
the same after every step of a random history. Below: what the follower
does beside a writer (torn tails, restarts, files going, damage and its
second look), what a poll costs, that nothing is written, and the cache's
own rules (a scripted feed): the budget, eviction, and reads between polls.
"""

import os
import threading
import time
import tracemalloc
from collections.abc import Collection, Iterable, Mapping
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    Labels,
)
from gregoreo.facts.infrastructure.disk_medium import DirectoryLocked, DiskMedium, FileOps
from gregoreo.facts.infrastructure.tenant_log import (
    base_of,
)
from gregoreo.ingest.application.config import Retention
from gregoreo.query import open_series_cache, open_series_log
from gregoreo.query.application.chart import (
    ChartAnswer,
    Selector,
    episode_chart,
    series_window,
)
from gregoreo.query.application.series_cache import (
    DEFAULT_CACHE_BYTES,
    SeriesCache,
)
from gregoreo.query.application.series_feed import Columns
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.explain_store import WALL, Receipts, hot, shard_config
from tests.explain_store import A as TEMP_A
from tests.stores import after_each_roll, compact_inline, open_disk_store, tenant_log
from tests.test_chart_reads import CPU, A, B, Spying, explained, fill, ingest, tree
from tests.test_retention import Clock

C = {**CPU, "host": "c"}


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


def _oracle(
    data: Path,
    selector: Selector | Mapping[str, str],
    start: int,
    end: int,
    as_of: int | None = None,
) -> ChartAnswer:
    with open_series_log(data) as log:
        return series_window(log, _selector(selector), start, end, as_of_lsn=as_of)


def _newest(cache: SeriesCache) -> int | None:
    """The cache's newest sample time, read afresh after a poll changed it."""
    return cache.newest


def _selector(selector: Selector | Mapping[str, str]) -> Selector:
    return selector if isinstance(selector, Selector) else Selector(Labels.of(selector))


def cached(
    cache: SeriesCache,
    selector: Selector | Mapping[str, str],
    start: int,
    end: int,
    as_of: int | None = None,
) -> ChartAnswer:
    return series_window(cache, _selector(selector), start, end, as_of_lsn=as_of)


def same(cache: SeriesCache, data: Path, queries: Iterable[tuple[Any, ...]]) -> None:
    """Every query answered by the cache as a fresh read answers it."""
    for query in queries:
        assert cached(cache, *query) == _oracle(data, *query), query


def follower_on(data: Path, ops: FileOps | None = None) -> tuple[DiskMedium, LogFollower]:
    medium = DiskMedium(data, base_of, ops=ops, read_only=True)
    return medium, LogFollower(medium)


# --- cache == a fresh read, on real stores ---------------------------------------------


def test_a_fresh_cache_answers_as_a_fresh_read(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
        assert len(tenant_log(store).segments()) > 4
    with open_series_cache(data) as cache:
        same(cache, data, [(A, 0, 1_000), (B, 100, 300), (A, 880, 900), (C, 0, 10)])
        assert cached(cache, A, 0, 1_000)["points"][0] == (0, 0.0)


def test_the_cache_follows_rolls_compaction_and_retention(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store, open_series_cache(data) as cache:
        for begin in range(0, 4_000, 200):
            fill(store, clock, range(begin, begin + 200, 10))
            compact_inline(store)
            cache.poll()
            now = clock.now
            same(cache, data, [(A, 0, now + 1), (B, now - 500, now - 100), (A, now - 50, now)])
        assert tenant_log(store).segments()[0].start > 0  # retention deleted some
        assert any(s.compacted for s in tenant_log(store).segments())


def test_a_window_beyond_retention_says_so(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 3_000, 10))
    with open_series_cache(data) as cache:
        answer = cached(cache, A, 0, 3_000)
        assert answer["beyond_retention"] is True
        assert answer == _oracle(data, A, 0, 3_000)


def test_a_series_dropped_and_written_again_is_named_by_its_lsn(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store, open_series_cache(data) as cache:
        first = store.append(A, 10, 1.0)
        store.drop_series({"host": "a"}, "moved racks")
        again = store.append(A, 30, 3.0)
        cache.poll()
        queries = [(A, 0, 100, first), (A, 0, 100, again), (A, 0, 100), (A, 0, 100, 0)]
        same(cache, data, queries)
        assert cached(cache, A, 0, 100, first)["points"] == [(10, 1.0)]


def test_a_dropped_series_below_the_hot_tail_resolves_from_the_catalog(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        first = store.append(A, 10, 1.0)
        store.drop_series({"host": "a"}, "gone")
        fill(store, clock, range(100, 900, 10), hosts="b")
        assert first is not None
        assert tenant_log(store).hot_tail_start() > first
    with open_series_cache(data) as cache:
        same(cache, data, [(A, 0, 100, first), (A, 0, 100)])
        assert cached(cache, A, 0, 100, first)["points"] == [(10, 1.0)]


def test_groups_select_as_a_check_does(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 300, 10))
    one = Selector(Labels.of(CPU), Labels.of({"host": "a"}))
    many = Selector(Labels.of(CPU), Labels.of({}))
    none = Selector(Labels.of(CPU), Labels.of({"host": "zz"}))
    with open_series_cache(data) as cache:
        same(cache, data, [(one, 0, 300), (many, 0, 300), (none, 0, 300)])
        assert "has 2 series" in (cached(cache, many, 0, 300)["note"] or "")


def test_an_episode_chart_reads_through_the_cache(data: Path) -> None:
    # episode_chart takes the cache as its SeriesLog, as it takes the slow read,
    # for a real episode's evidence.
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for t, v in [(1_000, 0.5), (2_000, 0.95), (3_000, 0.97), (4_000, 0.1)]:
            store.append(TEMP_A, t, v)
    found = explained(data, shard_config(hot()))
    with open_series_cache(data) as cache, open_series_log(data) as log:
        slow = episode_chart(log, found, 5_000)
        assert slow["points"]  # the episode's series, not an empty chart
        assert episode_chart(cache, found, 5_000) == slow


def test_inverted_and_empty_windows_answer_as_a_fresh_read(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 3_000, 10))
        while compact_inline(store) is not None:
            pass
    windows = [(500, 100), (2_990, 2_000), (10**6, 0), (2_500, 2_499), (3_000, -5), (40, 40)]
    with open_series_cache(data) as cache:
        same(cache, data, [(A, s, e) for s, e in windows])


def test_h_retained_out_then_catalog_compacted(data: Path) -> None:
    # A series defined and dropped in the newest closed segment (H), which a
    # disk limit deletes right at the next roll, while the cache polls between
    # the roll and its retention: H leaves the hot tail by its RetentionForced,
    # then the catalog forgets the series. Asked at its LSN, the series is no
    # more in the retained log, as a fresh read says.
    clock = Clock()
    retention = Retention(ttl_ms=10**9, max_disk_bytes=1)
    with (
        open_disk_store(data, [], None, clock, segment_size=256, retention=retention) as store,
        open_series_cache(data) as cache,
    ):
        t = 0

        def until_roll() -> None:
            nonlocal t
            active = tenant_log(store).segments()[-1].start
            while tenant_log(store).segments()[-1].start == active:
                fill(store, clock, [t], hosts="b")
                t += 10
                cache.poll()

        until_roll()
        after_each_roll(tenant_log(store), cache.poll)  # a poll between the roll and its retention
        clock.now = t
        first = store.append(A, t, 1.0)
        t += 10
        store.drop_series({"host": "a"}, "gone")
        cache.poll()
        until_roll()
        answer = cached(cache, A, 0, 10**6, first)
        assert answer == _oracle(data, A, 0, 10**6, first)
        assert (answer["note"] or "").startswith("no series")


def test_series_cache_ignores_decisions(data: Path) -> None:
    # A check's decisions are entries of their sample's record (docs/adr/0049).
    # The cache folds samples, definitions and drops, and nothing of them:
    # followed in the active segment, read in a closed `.seg`, and read from
    # a `.col` that holds them in its RECORDS, it answers as a fresh read
    # answers, with exactly the samples written.
    from gregoreo.facts.domain import Sample, SampleAppended, SeriesDefined, SeriesId
    from gregoreo.facts.domain.checks import (
        Alert,
        AlertChanged,
        SeriesPhase,
        SeriesPhaseChanged,
    )
    from gregoreo.facts.domain.checks.phases import Window
    from gregoreo.facts.infrastructure.tenant_log import TenantLog

    series, version = SeriesId(1_000), "0123456789abcdef"

    def decided(t: int) -> list[Any]:
        """C's sample at `t`, and the decisions it caused, in its record:
        past the store's admission, which does not record decisions yet."""
        edge = (SeriesPhase.PENDING, SeriesPhase.FIRING, Window(t, 3))
        return [
            *([SeriesDefined(series, Labels.of(C))] if t == 0 else []),
            SampleAppended(series, Sample(t, t / 10)),
            SeriesPhaseChanged("cpu_high", version, series, *edge),
            AlertChanged(
                "cpu_high", version, Labels(()), series, Alert.State.OK, Alert.State.FIRING
            ),
            SeriesPhaseChanged("disk_full", version, series, *edge),
        ]

    clock = Clock()
    written = []
    with ingest(data, clock, retention=False) as store, open_series_cache(data) as cache:
        for begin in range(0, 600, 100):
            for t in range(begin, begin + 100, 10):
                # After the batch: C's ID, above A's and B's, is then defined
                # after theirs, as IDs only grow.
                fill(store, clock, [t])
                list(tenant_log(store).append_encoded([TenantLog.encode(decided(t))]))
                written.append((t, t / 10))
            cache.poll()
            now = clock.now + 1
            same(cache, data, [(C, 0, now), (A, 0, now), (C, now - 150, now - 20)])
            compact_inline(store)
        assert any(s.compacted for s in tenant_log(store).segments())
        cache.poll()
        same(cache, data, [(C, 0, 1_000), (A, 0, 1_000), (C, 120, 470)])
        assert cached(cache, C, 0, 1_000)["points"] == written
    with open_series_cache(data) as cache:  # a fresh cache reads the `.col`s cold
        same(cache, data, [(C, 0, 1_000), (B, 0, 1_000), (C, 120, 470)])
        assert cached(cache, C, 0, 1_000)["points"] == written


# --- beside the writer --------------------------------------------------------------------


def test_a_poll_folds_what_was_appended_since(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store, open_series_cache(data) as cache:
        fill(store, clock, range(0, 100, 10))
        assert cached(cache, A, 0, 1_000)["points"] == []  # nothing polled yet
        assert cache.newest is None
        cache.poll()
        assert len(cached(cache, A, 0, 1_000)["points"]) == 10
        assert _newest(cache) == 90  # the newest sample time folded: a chart's open end
        fill(store, clock, range(100, 600, 10))
        cache.poll()
        same(cache, data, [(A, 0, 1_000)])
        assert cache.newest == 590


def test_a_torn_tail_is_left_and_read_once_the_restart_cuts_it(data: Path) -> None:
    clock = Clock()
    store = ingest(data, clock, retention=False)
    fill(store, clock, range(0, 300, 10))
    active = data / tenant_log(store).segments()[-1].name
    store.close()
    with open(active, "ab") as tail:
        tail.write(b"\x01\x02\x03")
    with open_series_cache(data) as cache:
        same(cache, data, [(A, 0, 1_000)])
        with ingest(data, clock, retention=False) as store:  # the restart cuts it
            fill(store, clock, range(300, 400, 10))
        cache.poll()
        assert cache.problem is None
        same(cache, data, [(A, 0, 1_000), (B, 250, 350)])


def test_a_restart_while_followed_is_followed(data: Path) -> None:
    clock = Clock()
    with open_series_cache(data.parent) as _:
        pass  # the parent exists: an empty directory is no log, and no error
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 200, 10))
    with open_series_cache(data) as cache:
        for begin in range(200, 800, 200):
            with ingest(data, clock, retention=False) as store:
                fill(store, clock, range(begin, begin + 200, 10))
            cache.poll()
            same(cache, data, [(A, 0, 1_000)])
        assert cache.problem is None


def test_the_cache_writes_nothing_and_takes_no_lock_beside_the_writer(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock) as store:
        fill(store, clock, range(0, 3_000, 10))
        assert compact_inline(store) is not None
        with open(data / tenant_log(store).segments()[-1].name, "ab") as tail:
            tail.write(b"\x01\x02\x03")  # a torn tail, which a start would cut
        with pytest.raises(DirectoryLocked):
            DiskMedium(data, base_of)
        before = tree(data)
        ops = Spying()
        medium, follower = follower_on(data, ops)
        with medium:
            cache = SeriesCache(follower, cache_bytes=0)
            cache.poll()
            cache.poll()
            for start in (0, 1_000, 2_500):
                assert cached(cache, A, start, start + 400)["note"] is None
        assert tree(data) == before
        named = {name for name, _ in ops.calls}
        assert named.isdisjoint(
            {"write", "truncate", "unlink", "fsync", "sync_directory", "lock", "mkdir"}
        )
        opens = [flags for name, flags in ops.calls if name == "open"]
        assert opens
        assert all(not f & (os.O_CREAT | os.O_RDWR | os.O_WRONLY) for f in opens)


class _Counting(FileOps):
    def __init__(self) -> None:
        self.preads = 0

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        self.preads += 1
        return super().pread(fd, n, offset)


def _preads_of_one_scrape(data: Path, history: int) -> int:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, history, 10))
        ops = _Counting()
        medium, follower = follower_on(data, ops)
        with medium:
            cache = SeriesCache(follower)
            cache.poll()
            fill(store, clock, [history])
            ops.preads = 0
            cache.poll()
            return ops.preads


def test_a_poll_costs_the_new_records_not_the_log(tmp_path: Path) -> None:
    short = _preads_of_one_scrape(tmp_path / "short", 200)
    long = _preads_of_one_scrape(tmp_path / "long", 4_000)
    assert short == long
    assert short < 20


# --- cold loads: one at a time, and no bigger than the budget ------------------------


class _Decodes:
    """A follower's `columns`, counted, each call held long enough to overlap."""

    def __init__(self, follower: LogFollower) -> None:
        self.calls: list[Any] = []
        self._columns = follower.columns
        vars(follower)["columns"] = self

    def __call__(
        self, start: int, series_ids: Collection[int] | None = None
    ) -> Mapping[int, Columns]:
        self.calls.append((start, series_ids))
        time.sleep(0.05)
        return self._columns(start, series_ids)


def test_concurrent_first_readers_of_a_cold_seg_decode_it_once(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
    medium, follower = follower_on(data)
    with medium:
        decodes = _Decodes(follower)
        cache = SeriesCache(follower)
        cache.poll()
        start = threading.Barrier(8)
        answers: list[Any] = []

        def reader() -> None:
            start.wait(10)
            answers.append(cached(cache, A, 0, 100))

        threads = [threading.Thread(target=reader, daemon=True) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
            assert not thread.is_alive()
        # Each cold segment the window reaches, decoded once for the eight.
        assert decodes.calls
        assert len(decodes.calls) == len(set(decodes.calls))
        assert answers == [_oracle(data, A, 0, 100)] * 8


def test_a_seg_bigger_than_the_budget_is_decoded_for_the_wanted_series_only(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
    medium, follower = follower_on(data)
    with medium:
        decodes = _Decodes(follower)
        cache = SeriesCache(follower, cache_bytes=1)
        cache.poll()
        for _ in range(2):
            same(cache, data, [(A, 0, 100), (B, 0, 100)])
        assert decodes.calls
        assert all(wanted is not None for _, wanted in decodes.calls)
        assert all(len(wanted) == 1 for _, wanted in decodes.calls)
        assert cache.cold_bytes <= 1


def test_a_seg_read_in_part_then_compacted_is_read_from_its_col(data: Path) -> None:
    # A budget below a segment's bytes keeps a .seg's series one at a time;
    # once the segment is compacted and its .seg retired, a series not read
    # yet is read from the .col, not from the file that is gone.
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 900, 10))
        medium, follower = follower_on(data)
        with medium:
            decodes = _Decodes(follower)
            cache = SeriesCache(follower, cache_bytes=400)
            cache.poll()
            # A window that ends at one segment's newest sample, so no other is
            # read: more would evict the part-read entry from the budget.
            before, kept = tenant_log(store).segments()[1:3]
            older, newer = before.newest_timestamp, kept.newest_timestamp
            assert older is not None
            assert newer is not None
            window = (older + 1, newer)
            assert cached(cache, A, *window)["points"]
            same(cache, data, [(A, *window)])
            [(start, wanted)] = decodes.calls  # for one series, and kept: read once
            assert start == kept.start
            assert len(wanted) == 1
            assert cache.cold_bytes > 0
            while compact_inline(store) is not None:
                pass
            cache.poll()
            same(cache, data, [(B, *window), (A, *window), (B, 0, 10**6)])
            assert (kept.start, True) in cache.layout().entries
            assert kept.start not in [s for s, _ in decodes.calls[1:]]


# --- the budget -----------------------------------------------------------------------------


def test_eviction_under_a_tiny_budget_changes_no_answer(data: Path) -> None:
    clock = Clock()
    with ingest(data, clock, retention=False) as store:
        fill(store, clock, range(0, 2_000, 10))
        while compact_inline(store) is not None:
            pass
    queries = [(A, s, s + 300) for s in range(0, 2_000, 150)] + [(B, 0, 2_000)]
    with open_series_cache(data) as big, open_series_cache(data, cache_bytes=1) as tiny:
        for _ in range(2):
            for query in queries:
                assert cached(tiny, *query) == cached(big, *query)
                assert tiny.cold_bytes <= 1
        assert big.cold_bytes > 0


def test_the_default_budget_is_documented() -> None:
    assert DEFAULT_CACHE_BYTES == 256 << 20


def test_the_bytes_counted_are_the_bytes_held(data: Path) -> None:
    # Honest accounting: what the cache counts is within a quarter of what
    # Python allocated for it, for the hot tail and for decoded cold segments.
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=200_000) as store:
        fill(store, clock, range(0, 60_000, 10), hosts="abcdefgh")
        assert len(tenant_log(store).segments()) >= 5
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        with open_series_cache(data) as cache:
            hot = tracemalloc.get_traced_memory()[0] - before
            assert 0.75 * hot <= cache.hot_bytes <= 1.25 * hot
            middle = tracemalloc.get_traced_memory()[0]
            for host in "abcdefgh":
                cached(cache, {**CPU, "host": host}, 0, 60_000)
            cold = tracemalloc.get_traced_memory()[0] - middle
            assert cache.cold_bytes > 0
            assert 0.75 * cold <= cache.cold_bytes <= 1.25 * cold
    finally:
        tracemalloc.stop()


# --- what a chart reads, as the history grows: operation counts -----------------------


def _chart_preads(data: Path, history: int) -> tuple[int, tuple[int, int, int]]:
    """The compacted segments of a store of `history` ms of scrapes, every closed
    segment compacted; and the preads of one cold chart (a window in its
    oldest `.col`), of the same chart again, and of a chart in the hot tail,
    over a cache folded from it."""
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=2_000) as store:
        fill(store, clock, range(0, history, 10))
        while compact_inline(store) is not None:
            pass
        compacted = sum(s.compacted for s in tenant_log(store).segments())
    ops = _Counting()
    medium, follower = follower_on(data, ops)
    with medium:
        cache = SeriesCache(follower)
        cache.poll()
        ops.preads = 0
        cold = cached(cache, A, 100, 200)
        assert [t for t, _ in cold["points"]] == list(range(100, 200, 10))
        first, ops.preads = ops.preads, 0
        assert cached(cache, A, 100, 200) == cold
        again, ops.preads = ops.preads, 0
        hot = cached(cache, A, history - 50, history)
        assert hot["points"]
        return compacted, (first, again, ops.preads)


def test_a_chart_reads_its_window_not_the_history(tmp_path: Path) -> None:
    """Op counts, which carry over to another machine and to the Rust version,
    where milliseconds would not (published measures are bytes, I/O
    operations and scaling curves). One chart of a fixed window in an old
    `.col`: the same preads beside 1 000 ms of history as beside 4 000 (four
    times the segments, every one compacted), so a chart's cost is its
    window, not the log. The same chart again reads nothing (the blocks it
    decoded are kept), nor does a chart in the hot tail (in memory)."""
    few, short = _chart_preads(tmp_path / "short", 1_000)
    many, long = _chart_preads(tmp_path / "long", 4_000)
    assert few >= 2, (few, many)
    assert many >= 3 * few, (few, many)
    assert short == long, (short, long)
    first, again, hot = short
    assert first > 0
    assert (again, hot) == (0, 0)
