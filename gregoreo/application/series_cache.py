"""The series of the log, kept in memory by one long-lived reader, so an alert's
chart costs its window, not a read of the log (application/chart.py's
`SeriesLog`, beside `LogSeries`, the fresh read of the files).

`query` holds one `SeriesCache` per process. A poller calls `poll`, which
folds what the log appended since the last poll; request handlers call
`series_window` or `episode_chart` with the cache as their log. What a read
answers is, exactly, what a fresh read of the same files answers
(`LogSeries`, a local start per chart): the same points, the same series
for the same labels at the same LSN, the same `beyond_retention`, the same
notes. That fresh read is the cache's oracle in the tests.

Why a cache: a fresh read is a local start, the hot tail decoded whole (two
segments, up to 2 x 64 MiB): about 8 s per chart on 1000 series. Kept in
memory and followed, a chart costs a bisect in the hot tail and, further
back, a read of only the blocks its window reaches. Options were a fresh
read per chart (correct, O(log) per chart), a cache of answers by episode
and LSN (still a local start per new answer, and per poll for an open
episode), or this: O(new records) per poll, O(window) per chart. Choosing
the complexity class is design, not the micro-optimizing docs/adr/0022
leaves to the Rust version: the code stays the reference's plain Python.

What is kept, and where:

- The hot tail, the active segment and the newest closed one (H and A, what
  a local start replays): per segment, per series, its samples as two
  arrays, timestamps (u64) and values (float64), in log order, which is
  time order within a series (the gate refuses a sample older than its
  series' newest). A window is two bisects. Always in memory, and NOT
  under `cache_bytes` (`--cache-bytes`): `hot_bytes` counts it. What it
  costs: 16 bytes a sample, plus about 344 bytes per series per segment
  (the two arrays' headers and spare room, the tuple pairing them, its
  dict slot), measured; against about 33 bytes a sample on disk. With many
  samples per series that is about 0.65 x the segments' bytes (63 MiB for
  the two 64 MiB segments of 1000 scraped series); at high cardinality and
  few samples per series per segment the per-series part dominates: a
  million series cost about 690 MB for the hot tail alone, whatever the
  budget. docs/adr records this limit.
- Older segments, on demand, in an LRU bounded by `cache_bytes`: a `.seg`
  not compacted yet read once and indexed like the hot tail (every series:
  the decode is the cost, and the next chart of another series is free),
  or, when the segment's bytes don't fit the budget, only the series asked
  for (a whole decode would be evicted as soon as it was kept); a `.col`
  through its block index, the index read once and only the blocks a window
  overlaps decoded, each once. An entry is a whole segment, evicted least
  recently used first; `cold_bytes` counts it. A roll moves the old H into
  the LRU as it is: its samples are what a read of its file gives. A load
  is made once however many reads want it at the same time: the others wait
  for it (single-flight, single_flight.py), and share its answer or its
  failure. While a load decodes, its arrays are not counted yet: at most
  one decode per segment wanted is in flight, a transient beside the budget.
- The catalog, as the log's newest whole generation holds it, plus the
  definitions and drops in the hot tail (the catalog may lag the WAL by its
  last write): which series labels name at an LSN (`series_selected`).
- The manifest (each closed segment retained: its form and newest sample
  time), from the newest segment's snapshot advanced by the facts after it,
  as a local start reads it. A RetentionForced takes a segment out of it
  and out of memory; a SegmentCompacted switches its source to the `.col`
  without changing an answer: a `.seg` decoded whole stays where it is (it
  holds every series the `.col` does), and one read in part leaves the LRU
  (its next series could only come from the `.seg`, which is retired).

Eviction never changes an answer: a segment's samples are what its file
holds, in either form, so what was evicted is read again when asked for.

The threading contract. `poll` is called by one thread at a time (the
poller). It reads the feed without the cache's lock (the feed has that one
consumer, and its reads of files touch nothing a read of the cache does),
then applies what it read under the lock in one go: a read never sees half
of a poll, and waits at most for the apply, never for the disk. A fold (the
first poll, or a refold after `Reset`) is built aside, a whole new state,
and swapped in under the lock: reads answer from the old state meanwhile,
and two states are held until the swap. Reads may come from any thread:
they take the lock for what is in memory (the selection, the hot tail's
points, the LRU's entries), and read files without it, so a cold read (up
to a `.seg` decode, seconds) never holds up the poller or another read.
What a read took under the lock is a copy of the points, never the arrays
the poll appends to. Options were immutable snapshots swapped per poll (a
copy of the hot tail per poll, or persistent arrays the standard library
doesn't have), one lock held for a whole read (a cold read would stall the
poller), or this.

A cold read meets the log as the files are now, and the cache's state is
the log as of its last poll: a file gone in between (retention, or a `.seg`
retired after its compaction) is `LogMoved`, which `series_window` reads
again; the facts of the next poll say why. Decoded samples of a segment no
longer retained, or of a state swapped out, are not kept.
"""

import itertools
import sys
import threading
from array import array
from bisect import bisect_left
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace

from gregoreo.application.chart import Layout, LogRefused, Selector, SeriesPass, series_selected
from gregoreo.application.series_feed import (
    Block,
    Cataloged,
    Change,
    Columns,
    LogFeed,
    Reset,
    Rolled,
)
from gregoreo.application.single_flight import Flights
from gregoreo.domain import (
    DomainEvent,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.domain.snapshot import ManifestEntry

DEFAULT_CACHE_BYTES = 256 << 20
"""The budget for decoded cold segments when none is given (`--cache-bytes`):
256 MiB, about five decoded 64 MiB `.seg` segments of scraped samples, or the
blocks of a month of `.col` windows. Beside the hot tail's two segments."""

NOT_CREATED = "the log is not created yet"

# What a series' entry costs beside its two arrays' own (sys.getsizeof counts
# their buffers): the tuple that pairs them, and its slot and key in the
# dict of its segment. Measured, not derived: tests/test_series_cache.py holds
# the counted bytes to tracemalloc's.
_SERIES_OVERHEAD = sys.getsizeof((0, 0)) + sys.getsizeof(2**40) + 3 * 8
_NO_SAMPLES: Columns = (array("Q"), array("d"))


def _columns_bytes(columns: Columns) -> int:
    ts, values = columns
    return sys.getsizeof(ts) + sys.getsizeof(values) + _SERIES_OVERHEAD


def _block_bytes(block: Block) -> int:
    # The entry, its seven ints (most past the small-int cache) and two
    # floats, and its place in its series' tuple.
    return sys.getsizeof(block) + 7 * sys.getsizeof(2**40) + 2 * sys.getsizeof(0.5) + 8


def _window(columns: Columns | None, start: int, end: int) -> tuple[list, int | None]:
    """The samples with start <= timestamp < end, and the newest sample's time
    (None for none): two bisects, and a copy of what is between them."""
    if columns is None or not columns[0]:
        return [], None
    ts, values = columns
    i, j = bisect_left(ts, start), bisect_left(ts, end)
    return list(zip(ts[i:j], values[i:j], strict=True)), ts[-1]


@dataclass
class _Hot:
    """A segment of the hot tail: its samples by series, and the definitions and
    drops it holds (LSN first, as the catalog's)."""

    series: dict[int, Columns] = field(default_factory=dict)
    definitions: list[tuple[int, int, Labels]] = field(default_factory=list)
    drops: list[tuple[int, tuple[int, ...]]] = field(default_factory=list)
    newest: int | None = None


@dataclass
class _Cold:
    """A cold segment in the LRU: a `.seg`'s series (`series`; every one when
    `whole`, else those asked for so far), or a `.col`'s index (`blocks`) and
    the blocks decoded from it (`decoded`, by their place); `size`, the bytes
    counted for it."""

    series: dict[int, Columns] | None = None
    whole: bool = True
    blocks: Mapping[int, tuple[Block, ...]] | None = None
    decoded: dict[tuple[int, int], Columns] = field(default_factory=dict)
    size: int = 0


class _State:
    """The log as the cache holds it at one poll: catalog, manifest, hot tail,
    LRU. A fold builds a new one aside; reads hold on to the one they began
    with, and keep nothing in one that was swapped out.

    The invariant of a `.seg` read in part: its entry is in the LRU only
    while the manifest says its segment is not compacted. Such an entry grows
    by reading the `.seg` again, which compaction retires; once compacted, a
    series not read yet must come from the `.col`. Kept by `insert` (refused)
    and by SegmentCompacted (dropped): a load that began before the fact may
    end after it, its keep then racing the poll that applied it. Options
    were converting the entry into a `.col` entry (two forms in one entry,
    and its series' blocks never decoded) or reading a missing series from
    the `.col` into it (the same, per read); a drop costs one index read, a
    few KB. A `.seg` read whole holds every series the `.col` does: it stays.
    """

    def __init__(self, budget: int) -> None:
        self.budget = budget
        self.catalog_definitions: list[tuple[int, int, Labels]] = []
        self.catalog_drops: list[tuple[int, tuple[int, ...]]] = []
        self.manifest: dict[int, ManifestEntry] = {}
        # The hot tail, oldest first: at most two segments, the last active.
        self.hot: dict[int, _Hot] = {}
        self.active: int | None = None
        self.cold: OrderedDict[int, _Cold] = OrderedDict()
        self.cold_bytes = 0
        # The oldest retained segment's newest time per series before it
        # (what retention deleted of each), by that segment's start.
        self.lost: tuple[int, Mapping[int, int]] | None = None
        # The newest sample time folded into this state: the shard's data-time
        # "now", which an open alert's chart ends at (chart.py, `chart_window`).
        self.newest: int | None = None

    def with_catalog(self) -> _State:
        """A new state holding this one's catalog only: what a fold starts from
        when the follower gave the catalog before any segment."""
        state = _State(self.budget)
        state.catalog_definitions = list(self.catalog_definitions)
        state.catalog_drops = list(self.catalog_drops)
        return state

    def apply(self, change: Change) -> None:
        match change:
            case Rolled(start, manifest):
                self._roll(start, manifest)
            case Cataloged(definitions, drops, fresh):
                if fresh:
                    self.catalog_definitions, self.catalog_drops = [], []
                self.catalog_definitions += definitions
                self.catalog_drops += drops
            case _:
                assert isinstance(change, Recorded)
                self._record(change.lsn, change.event)

    def _roll(self, start: int, manifest: tuple[ManifestEntry, ...]) -> None:
        """A new active segment: the newest closed one before it leaves the hot
        tail, its samples into the LRU as they are (a read of its file would
        give the same), its definitions to the catalog, which holds them."""
        self.manifest = {entry.start: entry for entry in manifest}
        if len(self.hot) == 2:
            old = next(iter(self.hot))
            series = self.hot.pop(old).series
            if old in self.manifest:
                self.insert(old, _Cold(series, size=sum(map(_columns_bytes, series.values()))))
        self.hot[start] = _Hot()
        self.active = start

    def _record(self, lsn: int, event: DomainEvent) -> None:
        assert self.active is not None
        hot = self.hot[self.active]
        match event:
            case SampleAppended(series_id, sample):
                columns = hot.series.get(series_id)
                if columns is None:
                    columns = hot.series[series_id] = (array("Q"), array("d"))
                columns[0].append(sample.timestamp)
                columns[1].append(sample.value)
                if hot.newest is None or sample.timestamp > hot.newest:
                    hot.newest = sample.timestamp
                if self.newest is None or sample.timestamp > self.newest:
                    self.newest = sample.timestamp
            case SeriesDefined(series_id, labels):
                hot.definitions.append((lsn, series_id, labels))
            case SeriesDropped(series_ids=series_ids):
                hot.drops.append((lsn, series_ids))
            case RetentionForced(start=start):
                # Out of the manifest, the hot tail and the LRU: retention owns
                # it from its fact on, though its file may wait for the delete.
                self.manifest.pop(start, None)
                self.hot.pop(start, None)
                self.drop_cold(start)
            case SegmentCompacted(start=start, physical_hash=physical_hash, size=size):
                entry = self.manifest[start]
                self.manifest[start] = replace(
                    entry, compacted=True, physical_hash=physical_hash, size=size
                )
                # The invariant of a .seg read in part (the class docstring).
                cold = self.cold.get(start)
                if cold is not None and not cold.whole:
                    self.drop_cold(start)

    # The LRU.

    def insert(self, segment: int, entry: _Cold) -> None:
        """Hold `entry` as segment's, the newest used, and evict down to the
        budget, least recently used first. Never a `.seg` read in part into a
        compacted segment: the invariant in the class docstring."""
        if not entry.whole and self.manifest[segment].compacted:
            return
        self.drop_cold(segment)
        self.cold[segment] = entry
        self.cold_bytes += entry.size
        self.evict()

    def drop_cold(self, segment: int) -> None:
        entry = self.cold.pop(segment, None)
        if entry is not None:
            self.cold_bytes -= entry.size

    def evict(self) -> None:
        while self.cold_bytes > self.budget:
            _, entry = self.cold.popitem(last=False)
            self.cold_bytes -= entry.size

    def used(self, segment: int) -> _Cold | None:
        entry = self.cold.get(segment)
        if entry is not None:
            self.cold.move_to_end(segment)
        return entry

    def fits(self, segment: int) -> bool:
        """Whether decoding the segment whole may be kept: its bytes on disk,
        an upper bound of its decoded arrays (about 0.65 x for scraped
        samples, measured), within the budget."""
        entry = self.manifest.get(segment)
        return entry is not None and entry.size <= self.budget


class SeriesCache:
    """The `SeriesLog` port, from memory: see the module docstring.

    Nothing is read until the first `poll` (the first fold: the hot tail read
    whole, as a local start reads it); until then, and while the feed has a
    problem, every read is `LogRefused`.
    """

    def __init__(self, feed: LogFeed, cache_bytes: int = DEFAULT_CACHE_BYTES) -> None:
        self._feed = feed
        self._lock = threading.Lock()
        # Held for a whole poll, never by a read: one poller at a time (the
        # feed's position is the follower's, so two polls at once would both
        # apply what it streams). A second poll waits, then folds what came
        # since: a caller that polls and then reads sees the log as of its
        # call. Options were returning at once (cheaper, but that caller
        # could read a state older than its call) or the read lock (reads
        # would wait for the disk).
        self._poll_lock = threading.Lock()
        self._problem: str | None = None
        # The feed's `doubt` as of the last poll (series_feed.py): set with the
        # state, under the lock, so a read sees the two of one poll.
        self._doubt: str | None = None
        self._state = _State(cache_bytes)
        # Loads under way, by (state, segment, what): what is the series of a
        # `.seg` read in part, a `.col`'s block place, "head", or None for a
        # segment's own load.
        self._flights: Flights[tuple[_State, int, object]] = Flights()

    @property
    def problem(self) -> str | None:
        """Why the feed stopped following (sticky), None while it follows."""
        return self._problem

    @property
    def newest(self) -> int | None:
        """The newest sample time folded (None before any): the newest data time
        this process knows, a high-water mark kept as samples are folded. A
        refold starts it again from the hot tail, which holds the newest
        samples (retention and compaction take the oldest segments only)."""
        return self._state.newest

    @property
    def cold_bytes(self) -> int:
        """Bytes of decoded cold segments held: at most `cache_bytes` after any read."""
        return self._state.cold_bytes

    @property
    def hot_bytes(self) -> int:
        """Bytes of the hot tail's samples, and of the oldest segment's head kept
        for `beyond_retention`: outside the budget, bounded by two segments."""
        with self._lock:
            state = self._state
            held = sum(_columns_bytes(c) for hot in state.hot.values() for c in hot.series.values())
            if state.lost is not None:
                held += sys.getsizeof(state.lost[1]) + len(state.lost[1]) * 2 * 32
            return held

    # Following.

    def poll(self) -> None:
        """Fold what the log appended since the last poll. One poller at a time.

        The feed is read without the lock: the poller is its only consumer, and
        what it reads is applied once read, under the lock, all at once. A fold
        (no segment held yet, or a Reset) is applied to a new state as it
        streams, and that state swapped in: the old one answers meanwhile.
        """
        with self._poll_lock:
            aside = self._state.with_catalog() if self._state.active is None else None
            pending: list[Change] = []
            for change in self._feed.poll():
                if isinstance(change, Reset):
                    aside, pending = _State(self._state.budget), []
                elif aside is not None:
                    aside.apply(change)
                else:
                    pending.append(change)
            with self._lock:
                if aside is not None:
                    self._state = aside
                for change in pending:
                    self._state.apply(change)
                self._problem = self._feed.problem
                self._doubt = getattr(self._feed, "doubt", None)

    def _keep(self, state: _State, segment: int, keep: Callable[[], None]) -> None:
        """Hold what a read loaded, unless the log moved past it meanwhile: a
        state swapped out, or the segment's retention."""
        with self._lock:
            if self._state is state and segment in state.manifest:
                keep()

    # Reading: the SeriesLog port.

    def _check(self) -> tuple[_State, int]:
        if self._problem is not None:
            raise LogRefused(self._problem)
        if self._state.active is None:
            raise LogRefused(NOT_CREATED)
        return self._state, self._state.active

    def layout(self) -> Layout:
        """The log as of the last poll: the manifest and the active segment's start."""
        with self._lock:
            state, active = self._check()
            return Layout(tuple((e.start, e.compacted) for e in state.manifest.values()), active)

    def read(self, selector: Selector, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        """One pass, as `LogSeries.read` makes it over the log as of the last poll.

        The selection, as a fresh read selects: the catalog's definitions and
        drops and the hot tail's (`series_selected`). The points: the series'
        samples in the window from every retained segment, oldest first, none
        whose newest sample is older than the window; and none after the
        first segment holding a sample of the series at or past the window's
        end, since every later one is newer (the gate's order). A fresh read
        stops at the same segment by its snapshot; the points are the same.
        `lost_up_to`: the oldest retained segment's snapshot's newest time of
        the series, when a segment was ever deleted (its start is not 0).
        """
        with self._lock:
            state, active = self._check()
            hot = list(state.hot.values())
            matches = series_selected(
                itertools.chain(state.catalog_definitions, *(h.definitions for h in hot)),
                itertools.chain(state.catalog_drops, *(h.drops for h in hot)),
                selector,
                as_of_lsn,
            )
            if not matches and self._doubt is not None:
                # The last poll stopped short of a failure it doesn't believe
                # yet: a series defined past it is not held, so "no series"
                # could be false. Options were believing the first failure
                # (a transient read would stop the reader for good), folding
                # the audit only after a clean poll (one bad read stalls the
                # view), or this: a refusal until the next clean poll. A
                # series that is held answers what is held.
                raise LogRefused(f"the series log is unreadable: {self._doubt}; ask again")
            if len(matches) != 1:
                return SeriesPass(tuple(labels for _, labels in matches), (), None, {})
            [(series_id, labels)] = matches
            retained = [(e.start, e.compacted, e.newest_timestamp) for e in state.manifest.values()]
            retained.append((active, False, state.hot[active].newest))
            # Each segment the window may reach: the hot tail's points taken
            # now (a copy, under the lock), a cold one's read below, without it.
            plan: list[tuple[int, bool, tuple[list, int | None] | None]] = []
            for segment, compacted, newest in retained:
                if newest is None or newest < start:
                    continue
                in_hot = state.hot.get(segment)
                found = (
                    None if in_hot is None else _window(in_hot.series.get(series_id), start, end)
                )
                plan.append((segment, compacted, found))
            oldest, oldest_compacted, _ = retained[0]
        points: list[tuple[int, float]] = []
        for segment, compacted, found in plan:
            if found is None:
                found = self._cold_window(state, segment, compacted, series_id, start, end)
            points += found[0]
            if found[1] is not None and found[1] >= end:
                break
        lost_up_to = None
        if oldest > 0:
            lost_up_to = self._last_timestamps(state, oldest, oldest_compacted).get(series_id)
        return SeriesPass((labels,), tuple(points), lost_up_to, {})

    def _entry(self, state: _State, segment: int, compacted: bool, series_id: int) -> _Cold:
        """The segment's entry, from the LRU, or loaded once and kept: a `.col`'s
        index, a `.seg` whole when it fits the budget, else its one series."""

        def load() -> _Cold:
            # Looked up as the load's leader, not before: a load that ended
            # between a look and becoming leader has kept what it read.
            with self._lock:
                found = state.used(segment)
            if found is not None:
                return found
            if compacted:
                blocks = self._feed.blocks(segment)
                size = sum(_block_bytes(b) for found in blocks.values() for b in found)
                entry = _Cold(blocks=blocks, size=size)
            else:
                whole = state.fits(segment)
                series = dict(self._feed.columns(segment, None if whole else {series_id}))
                if not whole:
                    # Its absence too: a series not in the segment isn't read again.
                    series.setdefault(series_id, _NO_SAMPLES)
                entry = _Cold(series, whole, size=sum(map(_columns_bytes, series.values())))
            self._keep(state, segment, lambda: state.insert(segment, entry))
            return entry

        return self._flights.once((state, segment, None), load)

    def _cold_window(
        self, state: _State, segment: int, compacted: bool, series_id: int, start: int, end: int
    ) -> tuple[list, int | None]:
        """A cold segment's samples of the series in the window, and its newest
        time of the series: from the LRU, or read through the feed and kept.

        An entry in the LRU answers whatever form the manifest says now: a
        `.seg` decoded before its compaction holds the same samples as the
        `.col` after it. Not decoded yet, by the manifest's form."""
        entry = self._entry(state, segment, compacted, series_id)
        if entry.series is not None:
            with self._lock:
                columns = entry.series.get(series_id)
            if columns is None and not entry.whole:
                columns = self._flights.once(
                    (state, segment, series_id),
                    lambda: self._series(state, segment, entry, series_id),
                )
            return _window(columns, start, end)
        assert entry.blocks is not None
        blocks = entry.blocks.get(series_id, ())
        points: list = []
        for block in blocks:
            if block.max_ts < start or block.min_ts >= end:
                continue
            place = (block.offset, block.within)
            with self._lock:
                columns = entry.decoded.get(place)
            if columns is None:
                columns = self._flights.once(
                    (state, segment, place), lambda b=block: self._block(state, segment, entry, b)
                )
            points += _window(columns, start, end)[0]
        return points, blocks[-1].max_ts if blocks else None

    def _grow(self, state: _State, segment: int, entry: _Cold, add: Callable[[], int]) -> None:
        """Add to an entry still in the LRU (`add` returns the bytes it added)."""

        def keep() -> None:
            if state.cold.get(segment) is entry:
                size = add()
                entry.size += size
                state.cold_bytes += size
                state.cold.move_to_end(segment)
                state.evict()

        self._keep(state, segment, keep)

    def _series(self, state: _State, segment: int, entry: _Cold, series_id: int) -> Columns:
        """One more series of a `.seg` read in part (its absence kept too)."""
        assert entry.series is not None
        # Looked up again as the leader: a load for it may have ended and kept
        # it since this reader looked (read once, counted once).
        with self._lock:
            found = entry.series.get(series_id)
        if found is not None:
            return found
        columns = self._feed.columns(segment, {series_id}).get(series_id, _NO_SAMPLES)

        def add() -> int:
            assert entry.series is not None
            entry.series[series_id] = columns
            return _columns_bytes(columns)

        self._grow(state, segment, entry, add)
        return columns

    def _block(self, state: _State, segment: int, entry: _Cold, block: Block) -> Columns:
        with self._lock:  # looked up again as the leader, as `_series` does
            found = entry.decoded.get((block.offset, block.within))
        if found is not None:
            return found
        columns = self._feed.block(segment, block)

        def add() -> int:
            entry.decoded[(block.offset, block.within)] = columns
            return _columns_bytes(columns)

        self._grow(state, segment, entry, add)
        return columns

    def _last_timestamps(self, state: _State, oldest: int, compacted: bool) -> Mapping[int, int]:
        """The oldest retained segment's snapshot's newest time per series: read
        once per oldest segment (a retention changes it), then from memory."""
        with self._lock:
            if state.lost is not None and state.lost[0] == oldest:
                return state.lost[1]

        def load() -> Mapping[int, int]:
            found = self._feed.last_timestamps(oldest, compacted)
            with self._lock:
                if self._state is state:
                    state.lost = (oldest, found)
            return found

        return self._flights.once((state, oldest, "head"), load)
