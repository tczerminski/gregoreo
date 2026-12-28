"""The series cache's own rules, over a scripted feed (gregoreo/query/application/
series_cache.py): which segment a read reads and stops at, what a roll, a
compaction, a retention, a catalog and a reset do to what is held, the LRU
and its byte count, and reads between polls (from another thread, or a poll
inside a read). The same answers on real stores: tests/test_series_cache.py.
"""

import copy
import threading
import time
import tracemalloc
from array import array
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import replace
from typing import Any, NoReturn, override

import pytest

from gregoreo.facts.domain import (
    Delivered,
    Labels,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.events import DropReason
from gregoreo.facts.domain.layout import Layout
from gregoreo.facts.domain.snapshot import ManifestEntry
from gregoreo.query.application import series_state
from gregoreo.query.application.chart import (
    ChartAnswer,
    LogInDoubt,
    LogMoved,
    LogRefused,
    Point,
    Selector,
    series_window,
)
from gregoreo.query.application.series_cache import (
    DEFAULT_CACHE_BYTES,
    KEPT_LAST_SAMPLES,
    SeriesCache,
)
from gregoreo.query.application.series_feed import (
    Block,
    Cataloged,
    Change,
    Columns,
    LogFeed,
    Reset,
    Rolled,
)
from gregoreo.query.application.single_flight import Flights
from tests.audit_entries import delivery
from tests.background import in_background
from tests.test_broad_handlers import Dies
from tests.traced_memory import tracing

CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}
C = {**CPU, "host": "c"}


def _cached(
    cache: SeriesCache, labels: Mapping[str, str], start: int, end: int, as_of: int | None = None
) -> ChartAnswer:
    return series_window(cache, Selector(Labels.of(labels)), start, end, as_of_lsn=as_of)


def _sample(lsn: int, series: int, t: int, value: float = 0.0) -> Recorded:
    return Recorded(lsn, SampleAppended(SeriesId(series), Sample(t, value)))


def _defined(lsn: int, series: int, host: str) -> Recorded:
    return Recorded(lsn, SeriesDefined(SeriesId(series), Labels.of({**CPU, "host": host})))


def _entry(start: int, end: int, newest: int | None, *, compacted: bool = False) -> ManifestEntry:
    return ManifestEntry(
        start, end, bytes(32), compacted, bytes(32) if compacted else None, newest, end - start
    )


class Script(LogFeed):
    """A LogFeed whose changes the test queues and whose files are dicts."""

    # In the class: the port's are properties, which an instance can't set.
    problem: str | None = None
    doubt: str | None = None

    def __init__(self) -> None:
        self.queued: list[Any] = []
        self.segs: dict[int, dict[int, list[tuple[int, float]]]] = {}
        self.cols: dict[int, dict[int, list[list[tuple[int, float]]]]] = {}
        self.heads: dict[int, dict[int, int]] = {}
        # A segment's samples in the log's order: (LSN, series, time).
        self.written: dict[int, list[tuple[int, int, int]]] = {}
        self.calls: list[tuple[str, int]] = []
        # call name -> what to do while in it: raise, or call
        self.during: dict[str, Exception | Callable[[], object] | None] = {}
        self.wanted: list[Any] = []  # the series each `columns` call asked for

    @override
    def poll(self) -> Iterator[Change]:
        queued, self.queued = self.queued, []
        yield from queued

    def _call(self, name: str, start: int) -> None:
        self.calls.append((name, start))
        action = self.during.pop(name, None)
        if isinstance(action, Exception):
            raise action
        if action is not None:
            action()

    @override
    def columns(
        self, start: int, series_ids: Collection[int] | None = None
    ) -> Mapping[int, Columns]:
        self._call("columns", start)
        self.wanted.append(series_ids)
        return {
            sid: (array("Q", [t for t, _ in rows]), array("d", [v for _, v in rows]))
            for sid, rows in self.segs[start].items()
            if series_ids is None or sid in series_ids
        }

    @override
    def blocks(self, start: int) -> Mapping[int, tuple[Block, ...]]:
        self._call("blocks", start)
        found = {}
        for sid, blocks in self.cols[start].items():
            found[sid] = tuple(
                Block(
                    sid,
                    sid,
                    i,
                    0,
                    len(rows),
                    rows[0][0],
                    rows[-1][0],
                    min(v for _, v in rows),
                    max(v for _, v in rows),
                )
                for i, rows in enumerate(blocks)
            )
        return found

    @override
    def block(self, start: int, block: Block) -> Columns:
        self._call("block", start)
        rows = self.cols[start][block.series_id][block.within]
        return array("Q", [t for t, _ in rows]), array("d", [v for _, v in rows])

    @override
    def last_timestamps(self, start: int, *, compacted: bool) -> Mapping[int, int]:
        self._call("head", start)
        return self.heads[start]

    @override
    def last_before(self, start: int, lsn: int, series_ids: Collection[int]) -> Mapping[int, int]:
        self._call("last before", start)
        found = {sid: t for sid, t in self.heads[start].items() if sid in series_ids}
        rows = self.written.get(start, ())
        return found | {sid: t for at, sid, t in rows if at < lsn and sid in series_ids}


def _scripted(cache_bytes: int = DEFAULT_CACHE_BYTES) -> tuple[Script, SeriesCache]:
    script = Script()
    return script, _over(script, cache_bytes)


def _over(script: Script, cache_bytes: int = DEFAULT_CACHE_BYTES) -> SeriesCache:
    """A cache over `script`, given segments 0 (closed, cold) and 100 (active),
    series 0 (host a) in both, series 1 (host b) in the first only."""
    script.segs[0] = {0: [(1, 1.0), (2, 2.0)], 1: [(1, 9.0)]}
    script.cols[0] = {0: [[(1, 1.0)], [(2, 2.0)]], 1: [[(1, 9.0)]]}
    script.heads = {0: {}, 100: {0: 2, 1: 1}}
    cache = SeriesCache(script, cache_bytes=cache_bytes)
    script.queued = [
        Cataloged(((5, 0, Labels.of(A)), (6, 1, Labels.of(B))), (), fresh=True),
        Rolled(100, (_entry(0, 100, 2),)),
        _sample(110, 0, 3, 3.0),
    ]
    cache.poll()
    return cache


def _points(
    cache: SeriesCache, host: str, start: int = 0, end: int = 100, as_of: int | None = None
) -> list[Point]:
    return _cached(cache, {**CPU, "host": host}, start, end, as_of)["points"]


def test_a_closed_seg_is_read_once_then_answered_from_memory() -> None:
    script, cache = _scripted()
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "b") == [(1, 9.0)]
    assert script.calls == [("columns", 0)]
    assert cache.cold_bytes > 0


def test_a_window_past_a_segments_newest_sample_skips_it() -> None:
    script, cache = _scripted()
    assert _points(cache, "a", 3, 10) == [(3, 3.0)]
    assert script.calls == []


def test_a_series_past_the_window_in_a_segment_stops_the_read() -> None:
    script, cache = _scripted()
    script.queued = [Rolled(200, (_entry(0, 100, 2), _entry(100, 200, 3))), _sample(210, 0, 4)]
    cache.poll()
    script.queued = [Rolled(300, (_entry(0, 100, 2), _entry(100, 200, 3), _entry(200, 300, 4)))]
    cache.poll()  # segment 100 leaves the hot tail for the LRU
    calls = len(script.calls)
    assert _points(cache, "a", 0, 2) == [(1, 1.0)]
    assert script.calls[calls:] == [("columns", 0)]


def test_a_window_ending_at_a_segments_newest_sample_reads_no_later_segment() -> None:
    """An op count: the window [0, 2) ends exactly at the newest sample of the
    series in segment 0 (t = 2). Samples are in time order, so no later
    segment holds one before 2: reading segment 100 too would change no
    answer, only cost a cold read."""
    script = Script()
    script.segs[0] = {0: [(1, 1.0), (2, 2.0)]}
    script.segs[100] = {0: [(3, 3.0)]}
    script.heads = {0: {}, 100: {0: 2}, 200: {0: 3}}
    cache = SeriesCache(script)
    script.queued = [
        Cataloged(((5, 0, Labels.of(A)),), (), fresh=True),
        Rolled(200, (_entry(0, 100, 2), _entry(100, 200, 3))),
    ]
    cache.poll()
    assert _points(cache, "a", 0, 2) == [(1, 1.0)]
    assert script.calls == [("columns", 0)]
    assert _points(cache, "a", 0, 3) == [(1, 1.0), (2, 2.0)]
    assert script.calls == [("columns", 0), ("columns", 100)]


def test_a_compaction_switches_the_source_and_no_answer() -> None:
    script, cache = _scripted(cache_bytes=0)
    before = _points(cache, "a")
    script.queued = [Recorded(120, SegmentCompacted(0, 100, bytes(32), 1))]
    cache.poll()
    assert _points(cache, "a") == before
    assert script.calls[-3:] == [("blocks", 0), ("block", 0), ("block", 0)]
    assert _points(cache, "a", 2, 3) == [(2, 2.0)]  # one block of the two overlaps


def test_retention_drops_a_segment_and_says_so() -> None:
    script, cache = _scripted()
    script.queued = [Recorded(120, RetentionForced(0, 100, "ttl", 0))]
    cache.poll()
    assert cache.layout() == Layout((), 100)
    answer = _cached(cache, A, 0, 100)
    assert answer["points"] == [(3, 3.0)]
    assert answer["beyond_retention"] is True
    assert _cached(cache, B, 0, 100)["beyond_retention"] is True
    assert ("head", 100) in script.calls
    calls = len(script.calls)
    _cached(cache, A, 0, 100)
    assert script.calls[calls:] == []  # the oldest's head, read once


# The newest sample before a place in the log.

ANY = Selector(Labels.of(CPU), Labels.of({}))


def _placed() -> tuple[Script, SeriesCache]:
    """`_scripted`, with its active segment's sample (minute 3 of host a, at LSN 110) where a
    read by the log's order finds it."""
    script, cache = _scripted()
    script.written[100] = [(110, 0, 3)]
    return script, cache


def test_a_place_is_read_once_from_the_segment_it_is_in() -> None:
    script, cache = _placed()
    for _ in range(2):
        assert cache.last_sample(ANY, 120) == 3
        assert cache.last_sample(ANY, 105) == 2  # before the sample: what the head says
        assert cache.last_sample(Selector(Labels.of(B)), 120) == 1
    # One segment for each, and the older one for none.
    assert script.calls == [("last before", 100)] * 3


def test_a_place_before_the_active_segment_is_read_from_its_own() -> None:
    script, cache = _placed()
    script.written[0] = [(10, 0, 1), (20, 1, 1), (30, 0, 2)]
    assert cache.last_sample(ANY, 25) == 1
    assert cache.last_sample(ANY, 99) == 2
    assert script.calls == [("last before", 0)] * 2


def test_a_place_is_read_again_after_a_retention_and_forgets_what_it_deleted() -> None:
    script, cache = _placed()
    assert (cache.last_sample(ANY, 105), cache.last_sample(ANY, 120)) == (2, 3)
    script.queued = [Recorded(130, RetentionForced(0, 100, "ttl", 0))]
    cache.poll()
    calls = len(script.calls)
    for _ in range(2):
        assert cache.last_sample(ANY, 105) is None  # it was in the segment that is gone
        assert cache.last_sample(ANY, 120) == 3
        assert cache.last_sample(ANY, 50) is None  # and so was this place itself
    # Each read again once, and once what the oldest segment's head says.
    assert sorted(script.calls[calls:]) == [("head", 100), *[("last before", 100)] * 2]


def test_a_place_is_of_the_series_there_were_before_it() -> None:
    """A drop is the last thing said of its series, and what it closed was theirs."""
    script, cache = _placed()
    script.queued = [
        Recorded(120, SeriesDropped((SeriesId(0),), DropReason.OPERATOR, "gone", 0)),
    ]
    cache.poll()
    host_a = Selector(Labels.of(CPU), Labels.of({"host": "a"}))
    assert cache.last_sample(host_a, 120) == 3
    assert cache.last_sample(host_a, 121) is None


def test_a_place_may_be_of_the_series_there_were_at_another_fact() -> None:
    """At a drop its series is gone, and before that one it was there."""
    script, cache = _placed()
    script.queued = [
        Recorded(120, SeriesDropped((SeriesId(0),), DropReason.OPERATOR, "gone", 0)),
    ]
    cache.poll()
    host_a = Selector(Labels.of(CPU), Labels.of({"host": "a"}))
    assert cache.last_sample(host_a, 125, as_of=119) == 3
    assert cache.last_sample(host_a, 125, as_of=120) is None
    # From a fact after the drop on it has no sample, whenever it is asked of.
    assert cache.last_sample(host_a, 125, 122, as_of=119) is None


def test_the_life_of_a_series_is_from_its_definition_to_its_drop() -> None:
    """Host a has three lives, the first defined in the catalog and all else in the hot tail. Host
    b has one, all of it in the catalog. Host c has none."""
    script, cache = _scripted()

    def _dropped(lsn: int, series: int) -> Recorded:
        return Recorded(lsn, SeriesDropped((SeriesId(series),), DropReason.OPERATOR, "gone", 0))

    script.queued = [
        Cataloged((), ((8, (1,)),), fresh=False),
        *[_dropped(120, 0), _defined(130, 2, "a"), _dropped(135, 2), _defined(140, 3, "a")],
    ]
    cache.poll()
    a, b, c = (Selector(Labels.of(labels)) for labels in (A, B, C))
    assert cache.life(a, 110) == range(5, 120)
    assert cache.life(a, 132) == range(130, 135)
    last = cache.life(a, 150)
    assert last.start == 140
    assert 10**12 in last  # it goes on
    assert cache.life(b, 7) == range(6, 8)
    assert cache.life(b, 110) == range(6, 8)  # gone, and still the last one of its labels
    assert not cache.life(c, 110)


def test_a_place_is_not_said_while_the_log_is_in_doubt() -> None:
    """The last poll may have stopped before it: what is held then is not all that there was."""
    script, cache = _placed()
    script.doubt = "a disk that does not read"
    cache.poll()
    with pytest.raises(LogInDoubt, match="a disk that does not read"):
        cache.last_sample(ANY, 120)
    assert script.calls == []
    script.doubt = None
    cache.poll()
    assert cache.last_sample(ANY, 120) == 3


def test_the_read_of_a_place_holds_up_no_other_place() -> None:
    """Two facts of one alert are two reads, and one answer is not the other's."""
    script, cache = _placed()
    go, inside = threading.Event(), threading.Event()

    def _stops() -> None:
        inside.set()
        assert go.wait(5)

    script.during["last before"] = _stops
    after = in_background(cache.last_sample, ANY, 120)
    try:
        assert inside.wait(5)
        assert in_background(cache.last_sample, ANY, 105).result(5) == 2
        assert in_background(cache.last_sample, Selector(Labels.of(B)), 120).result(5) == 1
        assert not after.done()
    finally:
        go.set()
    assert after.result(5) == 3


def test_a_place_that_could_not_be_read_is_read_again() -> None:
    script, cache = _placed()
    script.during["last before"] = LogMoved("wal/100.seg went")
    with pytest.raises(LogMoved):
        cache.last_sample(ANY, 120)
    assert cache.last_sample(ANY, 120) == 3


def test_a_place_from_a_fact_on_is_kept_as_one_time() -> None:
    """A group may have thousands of series, and the time of each would be kept for each fact."""
    script, cache = _placed()
    several = 2_000
    script.queued = [_defined(120 + i, 2 + i, f"h{i}") for i in range(several)]
    cache.poll()
    script.written[100] += [(120 + several + i, 2 + i, 4 + i) for i in range(several)]
    end = 120 + 2 * several

    def _asked(facts: Iterable[int]) -> None:
        for n in facts:
            assert cache.last_sample(ANY, end + n, end - 1 - n) == 3 + several

    with tracing():
        _asked([0])
        before, _ = tracemalloc.get_traced_memory()
        _asked(range(1, 11))
        after, _ = tracemalloc.get_traced_memory()
        assert after - before < 100_000  # a time for each series and fact: 1.5 MB
        # And they are kept: nothing is read again.
        calls = len(script.calls)
        _asked(range(11))
    assert len(script.calls) == calls


def test_the_places_kept_are_bounded() -> None:
    """The one asked for longest ago goes first."""
    script, cache = _placed()
    for lsn in range(120, 120 + KEPT_LAST_SAMPLES):
        assert cache.last_sample(ANY, lsn) == 3
    cache.last_sample(ANY, 120)  # asked for again: 121 is the oldest
    assert len(script.calls) == KEPT_LAST_SAMPLES
    cache.last_sample(ANY, 119)
    cache.last_sample(ANY, 120)
    assert len(script.calls) == KEPT_LAST_SAMPLES + 1
    cache.last_sample(ANY, 121)
    assert len(script.calls) == KEPT_LAST_SAMPLES + 2


def test_events_that_change_no_series_change_nothing() -> None:
    script, cache = _scripted()
    before = _points(cache, "a")
    script.queued = [Recorded(160, Delivered((delivery(5),)))]
    cache.poll()
    assert _points(cache, "a") == before


def test_the_oldest_head_read_across_a_reset_is_not_kept() -> None:
    script, cache = _scripted()
    script.queued = [Recorded(120, RetentionForced(0, 100, "ttl", 0))]
    cache.poll()

    def reset() -> None:
        script.queued = [Reset(), Rolled(100, ())]
        cache.poll()

    script.during["head"] = reset
    assert _cached(cache, A, 0, 100)["beyond_retention"] is True  # its own answer
    assert cache.hot_bytes == 0  # neither samples after the reset, nor the head
    script.queued = [Cataloged(((5, 0, Labels.of(A)),), (), fresh=True)]
    cache.poll()
    _cached(cache, A, 0, 100)
    assert cache.hot_bytes > 0  # the head, kept now: counted
    assert script.calls.count(("head", 100)) == 2


def test_drops_and_definitions_in_the_hot_tail_select_as_the_catalog_does() -> None:
    script, cache = _scripted()
    script.queued = [
        Recorded(130, SeriesDropped((SeriesId(0),), DropReason.OPERATOR, "n", 0)),
        _defined(140, 2, "a"),
        _sample(150, 2, 5, 5.0),
    ]
    cache.poll()
    assert _points(cache, "a", as_of=135) == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "a") == [(5, 5.0)]


def test_a_roll_takes_the_old_hot_segment_out_of_the_hot_tail() -> None:
    script, cache = _scripted()
    script.queued = [_defined(115, 3, "c"), Rolled(200, (_entry(0, 100, 2), _entry(100, 200, 3)))]
    cache.poll()
    hot = cache.hot_bytes
    script.queued = [Rolled(300, (_entry(0, 100, 2), _entry(100, 200, 3), _entry(200, 300, None)))]
    cache.poll()
    assert cache.hot_bytes < hot  # segment 100's samples now count as cold
    assert _points(cache, "a", 3, 4) == [(3, 3.0)]
    assert script.calls == []  # moved into the LRU as they were: not read again
    # Its definition left with it: what the catalog holds is what stays.
    note = _cached(cache, C, 0, 100)["note"]
    assert note is not None
    assert note.startswith("no series")


def test_a_fresh_catalog_replaces_and_an_appended_one_adds() -> None:
    script, cache = _scripted()
    script.queued = [Cataloged(((7, 1, Labels.of(B)),), (), fresh=True)]
    cache.poll()
    assert _cached(cache, A, 0, 100)["note"] is not None  # 0 is no more defined
    script.queued = [Cataloged(((5, 0, Labels.of(A)),), ((8, (1,)),), fresh=False)]
    cache.poll()
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "b", as_of=7) == [(1, 9.0)]


def test_a_reset_forgets_everything() -> None:
    script, cache = _scripted()
    _points(cache, "a")
    script.queued = [Reset()]
    cache.poll()
    assert cache.cold_bytes == 0
    assert cache.hot_bytes == 0
    assert _cached(cache, A, 0, 100)["note"] == (
        "the log refused the read: the log is not created yet"
    )
    with pytest.raises(LogRefused):
        cache.layout()


def test_a_problem_refuses_every_read() -> None:
    script, cache = _scripted()
    script.problem = "segment 100 is gone"
    cache.poll()
    assert cache.problem == "segment 100 is gone"
    with pytest.raises(LogRefused, match="segment 100 is gone"):
        cache.read(Selector(Labels.of(A)), None, 0, 100)
    with pytest.raises(LogRefused):
        cache.layout()


def test_a_cold_file_gone_is_a_moved_log_and_read_again() -> None:
    script, cache = _scripted()
    script.during["columns"] = LogMoved("wal/0.seg went")
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]  # the second pass
    assert script.calls == [("columns", 0), ("columns", 0)]


def test_a_segment_retention_took_during_its_read_is_not_kept() -> None:
    script, cache = _scripted()

    def retention() -> None:
        script.queued = [Recorded(120, RetentionForced(0, 100, "ttl", 0))]
        cache.poll()  # between the plan and the read: the read's own answer stands

    script.during["columns"] = retention
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert cache.cold_bytes == 0  # not kept for a segment no longer retained
    assert _points(cache, "a") == [(3, 3.0)]


def test_a_block_decoded_for_an_evicted_segment_is_not_counted() -> None:
    script, cache = _scripted(cache_bytes=0)
    script.queued = [Recorded(120, SegmentCompacted(0, 100, bytes(32), 1))]
    cache.poll()
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert cache.cold_bytes == 0


def test_blocks_decoded_stay_while_the_budget_allows() -> None:
    script, cache = _scripted()
    script.queued = [Recorded(120, SegmentCompacted(0, 100, bytes(32), 1))]
    cache.poll()
    _points(cache, "a")
    calls = len(script.calls)
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert script.calls[calls:] == []
    assert _points(cache, "b") == [(1, 9.0)]  # another series: its block, once
    assert script.calls[calls:] == [("block", 0)]


def test_reads_between_polls_from_another_thread_see_whole_polls() -> None:
    script, cache = _scripted()
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            points = _points(cache, "a", 0, 10**9)
            times = [t for t, _ in points]
            assert times == sorted(set(times))

    reading = in_background(reader)
    try:
        for i in range(2_000):
            script.queued = [_sample(200 + i, 0, 10 + i)]
            cache.poll()
    finally:
        stop.set()
    reading.result(10)  # raises what the reader raised
    assert len(_points(cache, "a", 0, 10**9)) == 2_003


def _read_meanwhile(cache: SeriesCache) -> tuple[threading.Thread, list[Any]]:
    """A read from another thread, started now; what it answered, once it did."""
    answered: list[Any] = []

    def read() -> None:
        answered.append(_points(cache, "a"))

    thread = threading.Thread(target=read)
    thread.start()
    return thread, answered


class _Slow(Script):
    """A feed whose poll lets a read of `cache` from another thread run while it
    streams, once the test gave it one."""

    def __init__(self) -> None:
        super().__init__()
        self.cache: SeriesCache | None = None
        self.meanwhile: list[Any] = []

    @override
    def poll(self) -> Iterator[Change]:
        queued, self.queued = self.queued, []
        for change in queued:
            yield change
            if self.cache is not None:
                thread, answered = _read_meanwhile(self.cache)
                thread.join(timeout=5)
                self.meanwhile.append(list(answered))


def _slow() -> tuple[_Slow, SeriesCache]:
    script = _Slow()
    script.cache = _over(script)
    return script, script.cache


def test_a_poll_streams_without_the_lock_and_applies_at_once() -> None:
    script, cache = _slow()
    script.queued = [_sample(120, 0, 4, 4.0), _sample(130, 0, 5, 5.0)]
    cache.poll()
    whole = [(1, 1.0), (2, 2.0), (3, 3.0)]
    # Answered while the poll streamed, and from before it: never half a poll.
    assert script.meanwhile == [[whole], [whole]]
    assert _points(cache, "a") == [*whole, (4, 4.0), (5, 5.0)]


def test_a_refold_is_built_aside_and_swapped_in() -> None:
    script, cache = _slow()
    script.heads[200] = {}
    script.queued = [
        Reset(),
        Cataloged(((5, 0, Labels.of(A)),), (), fresh=True),
        Rolled(200, ()),
        _sample(210, 0, 7, 7.0),
    ]
    cache.poll()
    whole = [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert script.meanwhile == [[whole]] * 4  # the old log, while the new one is built
    assert _points(cache, "a") == [(7, 7.0)]
    assert cache.layout() == Layout((), 200)


def test_concurrent_first_readers_wait_for_one_load() -> None:
    script, cache = _scripted()
    script.during["columns"] = lambda: time.sleep(0.2)
    answers: list[Any] = []
    threads = [
        threading.Thread(target=lambda: answers.append(_points(cache, "a")), daemon=True)
        for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    assert script.calls == [("columns", 0)]
    assert answers == [[(1, 1.0), (2, 2.0), (3, 3.0)]] * 8


def test_a_failed_load_is_every_waiting_readers_failure() -> None:
    script, cache = _scripted()

    def fail() -> None:
        time.sleep(0.2)
        raise LogRefused("segment 0 corrupted at LSN 3")

    script.during["columns"] = fail
    script.during["head"] = None
    answers: list[Any] = []
    threads = [
        threading.Thread(target=lambda: answers.append(_cached(cache, A, 0, 100)), daemon=True)
        for _ in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    # One load failed for all four, each read once more (the rule's second
    # pass): the second load succeeds.
    assert all(a["points"] == [(1, 1.0), (2, 2.0), (3, 3.0)] for a in answers)
    assert script.calls.count(("columns", 0)) == 2


def test_a_seg_bigger_than_the_budget_is_read_for_one_series_at_a_time() -> None:
    script, cache = _scripted(cache_bytes=50)  # below segment 0's 100 bytes
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "b") == [(1, 9.0)]
    assert script.wanted == [{0}, {1}]
    calls = len(script.calls)
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert len(script.calls) - calls <= 1  # kept, if it fits; never the whole segment


def test_a_seg_that_fits_is_read_whole_once() -> None:
    script, cache = _scripted(cache_bytes=10**6)
    _points(cache, "a")
    _points(cache, "b")
    assert script.wanted == [None]


def test_a_seg_read_in_part_grows_by_the_series_asked_for() -> None:
    # Bigger on disk than the budget, so read a series at a time, each kept
    # while it fits: a series asked for again is not read again.
    script, cache = _scripted(cache_bytes=10_000)
    big = ManifestEntry(
        0, 100, bytes(32), compacted=False, physical_hash=None, newest_timestamp=2, size=100
    )
    script.queued = [Rolled(100, (replace(big, size=10**6),)), _sample(110, 0, 3, 3.0)]
    cache.poll()
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "b") == [(1, 9.0)]
    assert _cached(cache, C, 0, 100)["note"] is not None  # no such series: not read
    calls = len(script.calls)
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "b") == [(1, 9.0)]
    assert script.calls[calls:] == []
    assert script.wanted == [{0}, {1}]
    assert 0 < cache.cold_bytes <= 10_000


def test_a_fold_is_applied_without_the_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    # Built aside: a refold's changes go into the new state as they stream,
    # the lock only taken to swap it in; a fold of 2 x 64 MiB takes seconds.
    # Seen by a read from another thread, started inside each apply: answered
    # before the apply ends, or only once the poll let go of the lock.
    script, cache = _scripted()
    before = [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert _points(cache, "a") == before  # segment 0 decoded: the reads below load nothing
    reads: list[tuple[threading.Thread, list[Any]]] = []
    during: list[Any] = []  # what each read had answered when its apply went on
    patience = 5.0
    apply = series_state.State.apply

    def watched(state: series_state.State, change: series_state.State.Applied) -> None:
        thread, answered = _read_meanwhile(cache)
        thread.join(patience)
        reads.append((thread, answered))
        during.append(list(answered))
        apply(state, change)

    monkeypatch.setattr(series_state.State, "apply", watched)
    script.heads[200] = {}
    script.queued = [
        Reset(),
        Cataloged(((5, 0, Labels.of(A)),), (), fresh=True),
        Rolled(200, ()),
        _sample(210, 0, 7, 7.0),
    ]
    cache.poll()
    assert during == [[before]] * 3  # the old log, while the new one is built
    reads.clear()
    during.clear()
    patience = 0.2  # spent whole: these reads wait for the poll
    script.queued = [_sample(220, 0, 8, 8.0), _sample(230, 0, 9, 9.0)]
    cache.poll()
    assert during == [[], []]
    for thread, _ in reads:
        thread.join(5)
    # A poll's changes, applied at once: no read saw the first without the second.
    assert [answered for _, answered in reads] == [[[(7, 7.0), (8, 8.0), (9, 9.0)]]] * 2


def _after_another(monkeypatch: pytest.MonkeyPatch, kind: type) -> list[object]:
    """Every load of columns whose key names a `kind` comes right after another
    reader's for the same key, which ended and kept what it read; the keys it
    was done for."""
    once = Flights.once
    met: list[object] = []

    def after_another(flights: Flights[Any, Any], key: Any, load: Callable[[], Any]) -> Any:
        if isinstance(key[2], kind):
            met.append(key[2])
            once(flights, key, load)
        return once(flights, key, load)

    monkeypatch.setattr(Flights, "once", after_another)
    return met


def _counts_exactly(
    script: Script, cache: SeriesCache, columns: Iterable[Columns], blocks: Iterable[Block]
) -> None:
    """`cache` counts these bytes for segment 0, alone in its LRU, and takes the
    same off when retention deletes the segment."""
    held = sum(map(series_state.columns_bytes, columns))
    held += sum(map(series_state.block_bytes, blocks))
    assert cache.cold_bytes == held > 0
    script.queued = [Recorded(130, RetentionForced(0, 100, "ttl", 0))]
    cache.poll()
    assert cache.cold_bytes == 0


def test_a_series_loaded_meanwhile_is_not_loaded_again(monkeypatch: pytest.MonkeyPatch) -> None:
    # A reader that saw the series missing from a part-read .seg leads a
    # load only after another's load for it ended and kept it: the leader
    # looks again before reading, so one read, and its bytes counted once.
    # The other reader's load is placed right before the leader's, at the
    # single-flight gate (Flights.once): the feed is not asked between the
    # look and the lead, so no hook of a scripted feed runs there.
    script, cache = _scripted(cache_bytes=10_000)
    big = ManifestEntry(
        0, 100, bytes(32), compacted=False, physical_hash=None, newest_timestamp=2, size=100
    )
    script.queued = [Rolled(100, (replace(big, size=10**6),)), _sample(110, 0, 3, 3.0)]
    cache.poll()
    _points(cache, "a")  # the .seg read in part: series a only
    calls = len(script.calls)
    met = _after_another(monkeypatch, int)  # a series of a .seg read in part
    assert _points(cache, "b") == [(1, 9.0)]
    assert met  # the other reader's load did come first
    assert script.calls[calls:] == [("columns", 0)]
    _counts_exactly(script, cache, script.columns(0).values(), [])


def test_a_block_decoded_meanwhile_is_not_decoded_again(monkeypatch: pytest.MonkeyPatch) -> None:
    # A reader that saw a block missing leads its decode only after another's
    # decode of it ended and kept it: the leader looks again before reading,
    # so one read per block, and its bytes counted once. The other reader's
    # decode is placed right before each leader's, as in the test above.
    script, cache = _scripted(cache_bytes=10**6)
    script.queued = [Recorded(120, SegmentCompacted(0, 100, bytes(32), 1))]
    cache.poll()
    met = _after_another(monkeypatch, tuple)  # a block's place: (offset, within)
    assert _points(cache, "a") == [(1, 1.0), (2, 2.0), (3, 3.0)]
    assert met  # the other reader's decode did come first
    assert script.calls.count(("block", 0)) == 2  # series a's two blocks, each read once
    index = script.blocks(0)
    _counts_exactly(
        script,
        cache,
        [script.block(0, block) for block in index[0]],
        [block for found in index.values() for block in found],
    )


class _Streaming(Script):
    """A feed whose poll yields its changes slowly and forgets them only at its
    end: two polls at once would both apply them."""

    @override
    def poll(self) -> Iterator[Change]:
        for change in self.queued:
            yield change
            time.sleep(0.01)
        self.queued = []


def test_two_pollers_at_once_apply_each_change_once() -> None:
    script = _Streaming()
    cache = _over(script)
    script.queued = [_sample(120 + i, 0, 4 + i, float(4 + i)) for i in range(10)]
    threads = [threading.Thread(target=cache.poll, daemon=True) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    assert _points(cache, "a") == [(t, float(t)) for t in range(1, 4)] + [
        (t, float(t)) for t in range(4, 14)
    ]


def _raised_by_both(error: BaseException) -> tuple[BaseException, BaseException]:
    """What the leader and a waiter raise when the load both want fails with
    `error`, the waiter surely waiting on the leader's flight by then."""
    looked = threading.Event()

    class Key:
        """A key that says when the waiter looked it up: under the lock a load's
        end needs, so the leader's flight is found, never missed."""

        @override
        def __hash__(self) -> int:
            if threading.current_thread() is not leader:
                looked.set()
            return 0

        @override
        def __eq__(self, other: object) -> bool:
            return self is other

    flights: Flights[Key, None] = Flights()  # the load never returns: it raises
    key = Key()
    started, release = threading.Event(), threading.Event()

    def load() -> NoReturn:
        started.set()
        assert release.wait(5)
        raise error

    def once(raised: list[BaseException]) -> None:
        try:
            flights.once(key, load)
        except BaseException as caught:  # noqa: BLE001 (what each raised is the test's to read)
            raised.append(caught)

    leaders: list[BaseException] = []
    leader = threading.Thread(target=once, args=(leaders,), daemon=True)
    leader.start()
    assert started.wait(5)
    waiters: list[BaseException] = []
    waiter = threading.Thread(target=once, args=(waiters,), daemon=True)
    waiter.start()
    assert looked.wait(5)
    release.set()
    leader.join(5)
    waiter.join(5)
    assert not leader.is_alive()
    assert not waiter.is_alive()
    [own], [waited] = leaders, waiters
    return own, waited


def test_a_waiter_raises_its_own_error_caused_by_the_leaders() -> None:
    leaders, own = _raised_by_both(LogMoved("segment 0 is gone"))
    assert type(leaders) is type(own) is LogMoved
    assert own is not leaders
    assert own.__cause__ is leaders
    assert own.args == leaders.args


def test_a_part_read_seg_loaded_across_its_compaction_is_not_kept() -> None:
    # The poll that applies SegmentCompacted runs while a read loads one
    # series of the .seg (the fact is durable before the .seg is deleted):
    # what the load read is answered, never kept, so the next series is read
    # from the .col, not from the .seg about to go.
    script, cache = _scripted(cache_bytes=10_000)
    big = replace(_entry(0, 100, 2), size=10**6)  # too big to decode whole
    script.queued = [Rolled(200, (big, _entry(100, 200, 3))), _sample(210, 0, 4, 4.0)]
    cache.poll()

    def compacted_meanwhile() -> None:
        script.queued = [Recorded(220, SegmentCompacted(0, 100, bytes(32), 1))]
        cache.poll()

    script.during["columns"] = compacted_meanwhile
    assert _points(cache, "a", 0, 3) == [(1, 1.0), (2, 2.0)]
    assert cache.cold_bytes == 0  # nothing kept: an entry has bytes
    calls = len(script.calls)
    assert _points(cache, "b", 0, 3) == [(1, 9.0)]
    assert ("columns", 0) not in script.calls[calls:]


class _Odd(Exception):
    """An error that can't be made again from its args."""

    def __init__(self, what: str, code: int) -> None:
        super().__init__(f"{what} ({code})")


def test_a_waiter_still_fails_when_the_leaders_error_cannot_be_copied() -> None:
    leaders, own = _raised_by_both(_Odd("segment 0", 7))
    assert type(leaders) is _Odd
    assert type(own) is LogRefused
    assert str(own) == "segment 0 (7)"
    assert own.__cause__ is leaders


class _EndsWhenCopied(Exception):
    """An error whose copy ends the process: made once by the leader's load,
    the second time by a waiter's copy."""

    made = 0

    def __init__(self, *args: object) -> None:
        type(self).made += 1
        if type(self).made > 1:
            raise Dies("a copy that ends the process")
        super().__init__(*args)


def test_a_copy_that_ends_the_process_reaches_the_waiter() -> None:
    # LogRefused stands in for an error that cannot be copied, never for a
    # process that is ending.
    leaders, own = _raised_by_both(_EndsWhenCopied("segment 0"))
    assert type(leaders) is _EndsWhenCopied
    assert type(own) is Dies


def test_a_retention_of_the_active_segment_is_refused_and_changes_nothing() -> None:
    # Retention deletes the oldest closed segment, never the active one
    # (RetentionForced, LogWriter.append refuses any other). A feed that
    # names the active segment anyway is refused, as an event before any
    # segment is: dropped, the hot tail's other segment would become the
    # active one and the next sample would fold into a closed segment.
    state = series_state.State(DEFAULT_CACHE_BYTES)
    state.apply(Rolled(0, ()))
    state.apply(Rolled(100, (_entry(0, 100, 2),)))
    before = copy.deepcopy(vars(state))
    with pytest.raises(ValueError, match="retention of the active segment 100"):
        state.apply(Recorded(120, RetentionForced(100, 200, "ttl", 0)))
    assert vars(state) == before
    assert state.active == 100


def test_an_event_before_any_segment_is_refused_and_changes_nothing() -> None:
    # A log feed rolls into a segment before any of its events (the port's
    # contract); an event with no segment to fold into is refused, not
    # guessed at, and the state is as it was.
    state = series_state.State(DEFAULT_CACHE_BYTES)
    before = copy.deepcopy(vars(state))
    with pytest.raises(ValueError, match="an event before any segment"):
        state.apply(Recorded(1, SampleAppended(SeriesId(0), Sample(1, 1.0))))
    assert vars(state) == before
