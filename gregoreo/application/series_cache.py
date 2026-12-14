"""The series of the log, kept in memory by one long-lived reader, so an alert's
chart costs its window, not a read of the log (application/chart.py's
`SeriesLog`, beside Task 4's `LogSeries`).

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
  series' newest). A window is two bisects. Always in memory, outside the
  budget: it is bounded by two segments (16 bytes a sample, about 45 MB
  per 64 MiB segment of scraped samples); `hot_bytes` counts it.
- Older segments, on demand, in an LRU bounded by `cache_bytes`: a `.seg`
  not compacted yet read once and indexed like the hot tail (every series:
  the decode is the cost, and the next chart of another series is free); a
  `.col` through its block index, the index read once and only the blocks
  a window overlaps decoded, each once. An entry is a whole segment, evicted
  least recently used first; `cold_bytes` counts it. A roll moves the old H
  into the LRU as it is: its samples are what a read of its file gives.
- The catalog, as the log's newest whole generation holds it, plus the
  definitions and drops in the hot tail (the catalog may lag the WAL by its
  last write): which series labels name at an LSN (`series_selected`).
- The manifest (each closed segment retained: its form and newest sample
  time), from the newest segment's snapshot advanced by the facts after it,
  as a local start reads it. A RetentionForced takes a segment out of it
  and out of memory; a SegmentCompacted switches its source to the `.col`
  without changing an answer: the decoded samples stay where they are.

Eviction never changes an answer: a segment's samples are what its file
holds, in either form, so what was evicted is read again when asked for.

The threading contract. `poll` is called by one thread at a time (the
poller), and holds the cache's lock while it folds: a read never sees half
of a poll. Reads may come from any thread: they take the lock for what is
in memory (the selection, the hot tail's points, the LRU's entries), and
read files without it, so a cold read (up to a `.seg` decode, seconds) never
holds up the poller or another read. What a read took under the lock is a
copy of the points, never the arrays the poll appends to. Options were
immutable snapshots swapped per poll (a copy of the hot tail per poll, or
persistent arrays the standard library doesn't have), one lock held for a
whole read (a cold read would stall the poller), or this.

A cold read meets the log as the files are now, and the cache's state is
the log as of its last poll: a file gone in between (retention, or a `.seg`
retired after its compaction) is `LogMoved`, which `series_window` reads
again; the facts of the next poll say why. Decoded samples of a segment no
longer retained, or of a log the follower folded again, are not kept.
"""

import sys
import threading
from array import array
from bisect import bisect_left
from collections import OrderedDict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from typing import Protocol

from gregoreo.application.chart import Layout, LogRefused, Selector, SeriesPass, series_selected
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

type Columns = tuple[array, array]
"""A series' samples in one segment: timestamps ("Q", the WAL's u64) and values
("d"), in log order."""


@dataclass(frozen=True)
class Rolled:
    """A segment's head was read whole: it is the active one from here on, and
    `manifest` its snapshot's, the closed segments retained at its start."""

    start: int
    manifest: tuple[ManifestEntry, ...]


@dataclass(frozen=True)
class Cataloged:
    """Catalog entries read: definitions (LSN, series ID, labels) and drops
    (LSN, series IDs). `fresh`: a new generation, which replaces what was held;
    otherwise entries appended to the one held."""

    definitions: tuple[tuple[int, int, Labels], ...]
    drops: tuple[tuple[int, tuple[int, ...]], ...]
    fresh: bool


@dataclass(frozen=True)
class Reset:
    """Everything held is no longer the log: the follower folds it again from
    its files (the segment it followed went while it was not looking)."""


type Change = Rolled | Cataloged | Reset | Recorded[DomainEvent]


@dataclass(frozen=True, slots=True)
class Block:
    """One block of a `.col`'s index: its series, where it is (`offset` of its
    record, `within` and `length` in it), and its samples' count and time range.
    What the cache picks blocks by; the feed reads one by it."""

    series_id: int
    offset: int
    within: int
    length: int
    count: int
    min_ts: int
    max_ts: int


class LogFeed(Protocol):
    """The log, followed and read: what `SeriesCache` folds and reads through
    (infrastructure/series_follower.py, `LogFollower`).

    `poll` gives the changes since the last poll, in log order; `problem` is
    why following stopped (sticky), None while it follows. The reads raise
    `LogMoved` for a file gone, `LogRefused` for anything else that fails.
    """

    @property
    def problem(self) -> str | None: ...

    def poll(self) -> Iterator[Change]: ...

    def columns(self, start: int) -> Mapping[int, Columns]:
        """Closed `.seg` `start`, decoded: every series' samples in it."""
        ...

    def blocks(self, start: int) -> Mapping[int, tuple[Block, ...]]:
        """The block index of `.col` `start`, by series, each series' in log order."""
        ...

    def block(self, start: int, block: Block) -> Columns:
        """One block of `.col` `start`, decoded."""
        ...

    def last_timestamps(self, start: int, compacted: bool) -> Mapping[int, int]:
        """Segment `start`'s snapshot's newest sample time per series before it."""
        ...


# What a series' entry costs beside its two arrays' own (sys.getsizeof counts
# their buffers): the tuple that pairs them, and its slot and key in the
# dict of its segment. Measured, not derived: tests/test_series_cache.py holds
# the counted bytes to tracemalloc's.
_SERIES_OVERHEAD = sys.getsizeof((0, 0)) + sys.getsizeof(2**40) + 3 * 8


def _columns_bytes(columns: Columns) -> int:
    ts, values = columns
    return sys.getsizeof(ts) + sys.getsizeof(values) + _SERIES_OVERHEAD


def _block_bytes(block: Block) -> int:
    # The entry and its ints (most are past the small-int cache), and its
    # place in its series' tuple.
    return sys.getsizeof(block) + 7 * sys.getsizeof(2**40) + 8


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
    """A cold segment in the LRU: a `.seg`'s every series (`series`), or a
    `.col`'s index (`blocks`) and the blocks decoded from it (`decoded`, by
    their place); `size`, the bytes counted for it."""

    series: Mapping[int, Columns] | None = None
    blocks: Mapping[int, tuple[Block, ...]] | None = None
    decoded: dict[tuple[int, int], Columns] = field(default_factory=dict)
    size: int = 0


def _window(columns: Columns | None, start: int, end: int) -> tuple[list, int | None]:
    """The samples with start <= timestamp < end, and the newest sample's time
    (None for none): two bisects, and a copy of what is between them."""
    if columns is None:
        return [], None
    ts, values = columns
    i, j = bisect_left(ts, start), bisect_left(ts, end)
    return list(zip(ts[i:j], values[i:j], strict=True)), ts[-1]


class SeriesCache:
    """The `SeriesLog` port, from memory: see the module docstring.

    Nothing is read until the first `poll` (the first fold: the hot tail read
    whole, as a local start reads it); until then, and while the feed has a
    problem, every read is `LogRefused`.
    """

    def __init__(self, feed: LogFeed, cache_bytes: int = DEFAULT_CACHE_BYTES) -> None:
        self._feed = feed
        self._budget = cache_bytes
        self._lock = threading.Lock()
        self._problem: str | None = None
        # Bumped by a Reset: what a read loaded for the log as it was then is
        # not kept in the log as it is now.
        self._epoch = 0
        self._forget_all()

    def _forget_all(self) -> None:
        self._catalog_definitions: list[tuple[int, int, Labels]] = []
        self._catalog_drops: list[tuple[int, tuple[int, ...]]] = []
        self._manifest: dict[int, ManifestEntry] = {}
        # The hot tail, oldest first: at most two segments, the last active.
        self._hot: dict[int, _Hot] = {}
        self._active: int | None = None
        self._cold: OrderedDict[int, _Cold] = OrderedDict()
        self._cold_bytes = 0
        # The oldest retained segment's newest time per series before it
        # (what retention deleted of each), by that segment's start.
        self._lost: tuple[int, Mapping[int, int]] | None = None

    @property
    def problem(self) -> str | None:
        """Why the feed stopped following (sticky), None while it follows."""
        return self._problem

    @property
    def cold_bytes(self) -> int:
        """Bytes of decoded cold segments held: at most `cache_bytes` after any read."""
        return self._cold_bytes

    @property
    def hot_bytes(self) -> int:
        """Bytes of the hot tail's samples, and of the oldest segment's head kept
        for `beyond_retention`: outside the budget, bounded by two segments."""
        with self._lock:
            held = sum(_columns_bytes(c) for hot in self._hot.values() for c in hot.series.values())
            if self._lost is not None:
                held += sys.getsizeof(self._lost[1]) + len(self._lost[1]) * 2 * 32
            return held

    # Following.

    def poll(self) -> None:
        """Fold what the log appended since the last poll. One poller at a time."""
        with self._lock:
            for change in self._feed.poll():
                self._apply(change)
            self._problem = self._feed.problem

    def _apply(self, change: Change) -> None:
        match change:
            case Rolled(start, manifest):
                self._roll(start, manifest)
            case Cataloged(definitions, drops, fresh):
                if fresh:
                    self._catalog_definitions, self._catalog_drops = [], []
                self._catalog_definitions += definitions
                self._catalog_drops += drops
            case Reset():
                self._epoch += 1
                self._forget_all()
            case _:
                self._record(change.lsn, change.event)

    def _roll(self, start: int, manifest: tuple[ManifestEntry, ...]) -> None:
        """A new active segment: the newest closed one before it leaves the hot
        tail, its samples into the LRU as they are (a read of its file would
        give the same), its definitions to the catalog, which holds them."""
        self._manifest = {entry.start: entry for entry in manifest}
        if len(self._hot) == 2:
            old = next(iter(self._hot))
            series = self._hot.pop(old).series
            if old in self._manifest:
                self._insert(old, _Cold(series, size=sum(map(_columns_bytes, series.values()))))
        self._hot[start] = _Hot()
        self._active = start

    def _record(self, lsn: int, event: DomainEvent) -> None:
        assert self._active is not None
        hot = self._hot[self._active]
        match event:
            case SampleAppended(series_id, sample):
                columns = hot.series.get(series_id)
                if columns is None:
                    columns = hot.series[series_id] = (array("Q"), array("d"))
                columns[0].append(sample.timestamp)
                columns[1].append(sample.value)
                if hot.newest is None or sample.timestamp > hot.newest:
                    hot.newest = sample.timestamp
            case SeriesDefined(series_id, labels):
                hot.definitions.append((lsn, series_id, labels))
            case SeriesDropped(series_ids=series_ids):
                hot.drops.append((lsn, series_ids))
            case RetentionForced(start=start):
                # Out of the manifest, the hot tail and the LRU: retention owns
                # it from its fact on, though its file may wait for the delete.
                self._manifest.pop(start, None)
                self._hot.pop(start, None)
                self._drop_cold(start)
            case SegmentCompacted(start=start, physical_hash=physical_hash, size=size):
                entry = self._manifest[start]
                self._manifest[start] = replace(
                    entry, compacted=True, physical_hash=physical_hash, size=size
                )

    # The LRU.

    def _insert(self, segment: int, entry: _Cold) -> None:
        """Hold `entry` as segment's, the newest used, and evict down to the
        budget, least recently used first; under the lock."""
        self._drop_cold(segment)
        self._cold[segment] = entry
        self._cold_bytes += entry.size
        self._evict()

    def _drop_cold(self, segment: int) -> None:
        entry = self._cold.pop(segment, None)
        if entry is not None:
            self._cold_bytes -= entry.size

    def _evict(self) -> None:
        while self._cold_bytes > self._budget:
            _, entry = self._cold.popitem(last=False)
            self._cold_bytes -= entry.size

    def _keep(self, epoch: int, segment: int, entry: _Cold) -> None:
        """Hold what a read loaded, unless the log moved past it meanwhile (a
        Reset, or the segment's retention): never a segment no longer retained."""
        with self._lock:
            if epoch == self._epoch and segment in self._manifest:
                self._insert(segment, entry)

    def _keep_block(
        self, segment: int, entry: _Cold, place: tuple[int, int], columns: Columns
    ) -> None:
        """Hold a block decoded for `entry`, while `entry` is still in the LRU."""
        with self._lock:
            if self._cold.get(segment) is entry:
                entry.decoded[place] = columns
                size = _columns_bytes(columns)
                entry.size += size
                self._cold_bytes += size
                self._cold.move_to_end(segment)
                self._evict()

    def _used(self, segment: int) -> _Cold | None:
        with self._lock:
            entry = self._cold.get(segment)
            if entry is not None:
                self._cold.move_to_end(segment)
            return entry

    # Reading: the SeriesLog port.

    def _check(self) -> int:
        if self._problem is not None:
            raise LogRefused(self._problem)
        if self._active is None:
            raise LogRefused(NOT_CREATED)
        return self._active

    def layout(self) -> Layout:
        """The log as of the last poll: the manifest and the active segment's start."""
        with self._lock:
            active = self._check()
            return Layout(tuple((e.start, e.compacted) for e in self._manifest.values()), active)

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
            active = self._check()
            definitions: Iterable[tuple[int, int, Labels]] = self._catalog_definitions
            drops: Iterable[tuple[int, tuple[int, ...]]] = self._catalog_drops
            for hot in self._hot.values():
                definitions = [*definitions, *hot.definitions]
                drops = [*drops, *hot.drops]
            matches = series_selected(definitions, drops, selector, as_of_lsn)
            if len(matches) != 1:
                return SeriesPass(tuple(labels for _, labels in matches), (), None, {})
            [(series_id, labels)] = matches
            retained = [(e.start, e.compacted, e.newest_timestamp) for e in self._manifest.values()]
            retained.append((active, False, self._hot[active].newest))
            # Each segment the window may reach: the hot tail's points taken
            # now (a copy, under the lock), a cold one's read below, without it.
            plan: list[tuple[int, bool, tuple[list, int | None] | None]] = []
            for segment, compacted, newest in retained:
                if newest is None or newest < start:
                    continue
                hot = self._hot.get(segment)
                found = None if hot is None else _window(hot.series.get(series_id), start, end)
                plan.append((segment, compacted, found))
            oldest, oldest_compacted, _ = retained[0]
            epoch = self._epoch
        points: list[tuple[int, float]] = []
        for segment, compacted, found in plan:
            if found is None:
                found = self._cold_window(epoch, segment, compacted, series_id, start, end)
            points += found[0]
            if found[1] is not None and found[1] >= end:
                break
        lost_up_to = None
        if oldest > 0:
            lost_up_to = self._last_timestamps(epoch, oldest, oldest_compacted).get(series_id)
        return SeriesPass((labels,), tuple(points), lost_up_to, {})

    def _cold_window(
        self, epoch: int, segment: int, compacted: bool, series_id: int, start: int, end: int
    ) -> tuple[list, int | None]:
        """A cold segment's samples of the series in the window, and its newest
        time of the series: from the LRU, or read through the feed and kept.

        An entry in the LRU answers whatever form the manifest says now: a
        `.seg` decoded before its compaction holds the same samples as the
        `.col` after it. Not decoded yet, by the manifest's form."""
        entry = self._used(segment)
        if entry is None:
            if compacted:
                blocks = self._feed.blocks(segment)
                size = sum(_block_bytes(b) for found in blocks.values() for b in found)
                entry = _Cold(blocks=blocks, size=size)
            else:
                series = self._feed.columns(segment)
                entry = _Cold(series, size=sum(map(_columns_bytes, series.values())))
            self._keep(epoch, segment, entry)
        if entry.series is not None:
            return _window(entry.series.get(series_id), start, end)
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
                columns = self._feed.block(segment, block)
                self._keep_block(segment, entry, place, columns)
            points += _window(columns, start, end)[0]
        return points, blocks[-1].max_ts if blocks else None

    def _last_timestamps(self, epoch: int, oldest: int, compacted: bool) -> Mapping[int, int]:
        """The oldest retained segment's snapshot's newest time per series: read
        once per oldest segment (a retention changes it), then from memory."""
        with self._lock:
            if self._lost is not None and self._lost[0] == oldest:
                return self._lost[1]
        found = self._feed.last_timestamps(oldest, compacted)
        with self._lock:
            if epoch == self._epoch:
                self._lost = (oldest, found)
        return found
