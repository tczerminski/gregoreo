"""The series of the log, kept in memory by one long-lived reader, so an alert's
chart costs its window, not a read of the log (query/application/chart.py's
`SeriesLog`, beside `LogSeries`, the fresh read of the files).

`query` holds one `SeriesCache` per process. A poller calls `poll`, which
folds what the log appended since the last poll; request handlers call
`series_window` or `episode_chart` with the cache as their log. What a read
answers is, exactly, what a fresh read of the same files answers
(`LogSeries`, a fresh read of the files): the same points, the same series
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
- The last samples before a fact (`last_sample`), one time for each question,
  the KEPT_LAST_SAMPLES asked last: some hundred bytes each, outside the budget.
  Not a time for each series, which would let an answer from another fact on be
  told from two kept ones: a group of 10,000 series held 0.9 MB for each fact.
  The cost is a segment read again when two questions share a fact. Nothing takes
  one back: what is before an LSN changes only by retention, and the oldest
  segment is part of the question. A read that fails is not kept. Two pages
  that ask at the same time may both read: the answer is the same, and speed
  alone is no reason to make one wait for the other (docs/adr/0072).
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

import sys
import threading
from array import array
from bisect import bisect_left
from collections.abc import Callable, Mapping
from functools import lru_cache, partial

from gregoreo.facts.domain.layout import Layout
from gregoreo.query.application.chart import (
    LogInDoubt,
    LogMoved,
    LogRefused,
    Selector,
    SeriesPass,
)
from gregoreo.query.application.series_feed import Block, Columns, LogFeed, Reset
from gregoreo.query.application.series_state import Cold, State, block_bytes, columns_bytes
from gregoreo.query.application.single_flight import Flights

DEFAULT_CACHE_BYTES = 256 << 20
"""The budget for decoded cold segments when none is given (`--cache-bytes`):
256 MiB, about five decoded 64 MiB `.seg` segments of scraped samples, or the
blocks of a month of `.col` windows. Beside the hot tail's two segments."""

KEPT_LAST_SAMPLES = 1024
"""Answers of `last_sample` that are kept, the least recently asked for dropped first."""

NOT_CREATED = "the log is not created yet"

_NO_SAMPLES: Columns = (array("Q"), array("d"))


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
        self._state = State(cache_bytes)
        # Loads under way, by (state, segment, what), one map per kind of
        # value so a waiter's value is typed as its leader's: a segment's own
        # load (what: None), a series of a `.seg` read in part or a `.col`'s
        # block place (columns), and the oldest segment's newest times ("head").
        self._flights: Flights[tuple[State, int, None], Cold.Variant] = Flights()
        self._column_flights: Flights[tuple[State, int, object], Columns] = Flights()
        self._head_flights: Flights[tuple[State, int, str], Mapping[int, int]] = Flights()

        def _last_times(
            oldest: int, selector: Selector, lsn: int, as_of: int | None
        ) -> Mapping[int, int]:
            """The time of each selected series' newest sample before `lsn`, by its ID, read:
            one segment up to `lsn`. A retained one, unless `as_of` is given (`last_sample`)."""
            with self._lock:
                state, active = self._check()
                # As of just before the fact: a drop's series are the ones it is about.
                wanted = {
                    i for i, _ in state.selected(selector, lsn - 1 if as_of is None else as_of)
                }
                starts = [start for start in (*state.manifest, active) if start <= lsn]
                if not starts:
                    raise LogMoved(f"LSN {lsn} is below the oldest segment")
                compacted = oldest in state.manifest and state.manifest[oldest].compacted
            found = self._feed.last_before(max(starts), lsn, wanted)
            if as_of is not None:
                return found
            deleted = self._deleted(state, oldest, compacted=compacted)
            return {i: t for i, t in found.items() if t > deleted.get(i, -1)}

        def _last(
            oldest: int, selector: Selector, lsn: int, since: int | None, as_of: int | None
        ) -> int | None:
            times = _last_times(oldest, selector, lsn, as_of)
            before: Mapping[int, int] = {}
            if since is not None and since >= oldest:  # else nothing is left from before it
                before = _last_times(oldest, selector, since, as_of)
            return max((t for i, t in times.items() if t != before.get(i)), default=None)

        self._last = lru_cache(KEPT_LAST_SAMPLES)(_last)

    @property
    def problem(self) -> str | None:
        """Why the feed stopped following (sticky), None while it follows."""
        return self._problem

    @property
    def doubt(self) -> str | None:
        """The feed's doubt as of the last poll (series_feed.py), else None."""
        return self._doubt

    @property
    def newest(self) -> int | None:
        """The newest sample time folded (None before any): the newest data time
        this process knows, a high-water mark kept as samples are folded. A
        refold starts it again from the hot tail, which holds the last written
        samples (retention and compaction take the oldest segments only). Those
        are the newest while the senders' clocks agree. With clocks apart the
        newest time may be in an older segment, and a reader that has followed
        since then answers a later one than a reader that started now."""
        return self._state.newest

    @property
    def cold_bytes(self) -> int:
        """Bytes of decoded cold segments held: at most `cache_bytes` after any read."""
        return self._state.cold_bytes

    @property
    def hot_bytes(self) -> int:
        """Bytes of the hot tail's samples, and of the oldest segment's head kept
        for `beyond_retention`: outside the budget, bounded by two segments.

        A test seam: nothing in gregoreo reads it; the cache's tests observe
        the two-segment bound by it (ADR 0045's memory table names it). The
        dead-code gate keeps it by name (vulture_whitelist.py)."""
        with self._lock:
            state = self._state
            held = sum(columns_bytes(c) for hot in state.hot.values() for c in hot.series.values())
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
            pending: list[State.Applied] = []
            for change in self._feed.poll():
                if isinstance(change, Reset):
                    aside, pending = State(self._state.budget), []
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
                self._doubt = self._feed.doubt

    # Reading: the SeriesLog port.

    def _check(self) -> tuple[State, int]:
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

    def _deleted(self, state: State, oldest: int, *, compacted: bool) -> Mapping[int, int]:
        """The oldest retained segment's snapshot's newest time per series, so what retention
        deleted: read once per oldest segment (a retention changes it), then from memory.
        Empty while the log's first segment is there."""
        if oldest == 0:
            return {}
        with self._lock:
            if state.lost is not None and state.lost[0] == oldest:
                return state.lost[1]

        def load() -> Mapping[int, int]:
            found = self._feed.last_timestamps(oldest, compacted=compacted)
            with self._lock:
                if self._state is state:
                    state.lost = (oldest, found)
            return found

        return self._head_flights.once((state, oldest, "head"), load)

    def last_sample(
        self,
        selector: Selector,
        lsn: int,
        since: int | None = None,
        *,
        as_of: int | None = None,
    ) -> int | None:
        """The time of the newest retained sample that the log holds before LSN `lsn`, and from
        LSN `since` on if given, of the series `selector` selects there, or at LSN `as_of` if
        given; None when there is none. LogMoved or LogRefused, as `read`.

        `as_of` names one life of a series: at `lsn` the same labels may be those of an older
        one, whose clock says nothing of this one's (`series_selected`). The time is then where
        that life stood at `lsn`, also when retention has deleted the sample since: the caller
        tells what came after it, and shows no sample there.

        A series has a sample from `since` on when its last one before `lsn` is not its last
        one before `since`: its times only rise. Series by series, as the newest of them all
        may be of one whose clock is ahead, and hide the others.

        By the log's order, which the columns held here do not say: one segment read up to
        `lsn` (`LogFeed.last_before`), and the answer kept (the module docstring). A page of an
        alert asks for a few."""
        with self._lock:
            state, active = self._check()
            if self._doubt is not None:
                raise LogInDoubt(self._doubt)  # what is held may stop short of `lsn`
            oldest = next(iter(state.manifest), active)
        if lsn < oldest:
            return None
        return self._last(oldest, selector, lsn, since, as_of)

    def life(self, selector: Selector, as_of: int) -> range:
        """The LSNs that the series with the exact labels of `selector` at LSN `as_of` lived
        at, from its definition to its drop. Empty when they select none. LogRefused, as `read`."""
        with self._lock:
            state, _ = self._check()
            return state.life(selector, as_of)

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

        def _window(columns: Columns | None) -> tuple[list[tuple[int, float]], int | None]:
            """The samples in the window, start <= timestamp < end, and the newest sample's time
            (None for none): two bisects, and a copy of what is between them."""
            if columns is None or not columns[0]:
                return [], None
            ts, values = columns
            i, j = bisect_left(ts, start), bisect_left(ts, end)
            return list(zip(ts[i:j], values[i:j], strict=True)), ts[-1]

        with self._lock:
            state, active = self._check()
            doubt = self._doubt
            matches = state.selected(selector, as_of_lsn)
            if not matches and doubt is not None:
                # The last poll stopped short of a failure it doesn't believe
                # yet: a series defined past it is not held, so "no series"
                # could be false. Options were believing the first failure
                # (a transient read would stop the reader for good), folding
                # the audit only after a clean poll (one bad read stalls the
                # view), or this: a doubt until the next clean poll, its own
                # note, not a refusal's (chart.py, `LogInDoubt`). A series
                # that is held answers what is held.
                raise LogInDoubt(
                    f"the series log could not be read on the last poll ({doubt}); "
                    "it is read again on the next one"
                )
            if len(matches) != 1:
                return SeriesPass(tuple(labels for _, labels in matches), (), None, {})
            [(series_id, labels)] = matches
            retained = [(e.start, e.compacted, e.newest_timestamp) for e in state.manifest.values()]
            retained.append((active, False, state.hot[active].newest))
            # Each segment the window may reach: the hot tail's points taken
            # now (a copy, under the lock), a cold one's read below, without it.
            plan: list[tuple[int, bool, tuple[list[tuple[int, float]], int | None] | None]] = []
            for segment, compacted, newest in retained:
                if newest is None or newest < start:
                    continue
                in_hot = state.hot.get(segment)
                found = None if in_hot is None else _window(in_hot.series.get(series_id))
                plan.append((segment, compacted, found))
            oldest, oldest_compacted, _ = retained[0]

        def _keep(segment: int, keep: Callable[[], None]) -> None:
            """Hold what a read loaded, unless the segment's retention came meanwhile.
            A state swapped out meanwhile may take it too: nothing references that
            state but the read that holds it, so the keep is unobservable."""
            with self._lock:
                if segment in state.manifest:
                    keep()

        def _entry(segment: int, *, compacted: bool) -> Cold.Variant:
            """The segment's entry, from the LRU, or loaded once and kept: a `.col`'s
            index, a `.seg` whole when it fits the budget, else its one series."""

            def load() -> Cold.Variant:
                # Looked up as the load's leader, not before: a load that ended
                # between a look and becoming leader has kept what it read.
                with self._lock:
                    found = state.used(segment)
                if found is not None:
                    return found
                if compacted:
                    blocks = self._feed.blocks(segment)
                    size = sum(block_bytes(b) for found in blocks.values() for b in found)
                    entry: Cold.Variant = Cold.Col(blocks, size=size)
                else:
                    whole = state.fits(segment)
                    series = dict(self._feed.columns(segment, None if whole else {series_id}))
                    if not whole:
                        # Its absence too: a series not in the segment isn't read again.
                        series.setdefault(series_id, _NO_SAMPLES)
                    entry = Cold.Seg(series, whole, size=sum(map(columns_bytes, series.values())))
                _keep(segment, lambda: state.insert(segment, entry))
                return entry

            return self._flights.once((state, segment, None), load)

        # The segment is passed: the loop below rebinds `segment` and `compacted`.
        def _cold_window(
            segment: int, *, compacted: bool
        ) -> tuple[list[tuple[int, float]], int | None]:
            """A cold segment's samples of the series in the window, and its newest
            time of the series: from the LRU, or read through the feed and kept.

            An entry in the LRU answers whatever form the manifest says now: a
            `.seg` decoded before its compaction holds the same samples as the
            `.col` after it. Not decoded yet, by the manifest's form."""
            entry = _entry(segment, compacted=compacted)
            if isinstance(entry, Cold.Seg):
                with self._lock:
                    columns = entry.series.get(series_id)
                if columns is None and not entry.whole:
                    columns = self._column_flights.once(
                        (state, segment, series_id), partial(_series, segment, entry)
                    )
                return _window(columns)
            blocks = entry.blocks.get(series_id, ())
            window_points: list[tuple[int, float]] = []
            for block in blocks:
                if block.max_ts < start or block.min_ts >= end:
                    continue
                place = (block.offset, block.within)
                with self._lock:
                    columns = entry.decoded.get(place)
                if columns is None:
                    # The block bound now (partial), as the loop rebinds it.
                    columns = self._column_flights.once(
                        (state, segment, place), partial(_block, segment, entry, block)
                    )
                window_points += _window(columns)[0]
            return window_points, blocks[-1].max_ts if blocks else None

        def _grow(segment: int, entry: Cold.Variant, add: Callable[[], int]) -> None:
            """Add to an entry still in the LRU (`add` returns the bytes it added)."""

            def keep() -> None:
                if state.cold.get(segment) is entry:
                    size = add()
                    entry.size += size
                    state.cold_bytes += size
                    state.cold.move_to_end(segment)
                    state.evict()

            _keep(segment, keep)

        def _series(segment: int, entry: Cold.Seg) -> Columns:
            """One more series of a `.seg` read in part (its absence kept too)."""
            # Looked up again as the leader: a load for it may have ended and kept
            # it since this reader looked (read once, counted once).
            with self._lock:
                found = entry.series.get(series_id)
            if found is not None:
                return found
            columns = self._feed.columns(segment, {series_id}).get(series_id, _NO_SAMPLES)

            def add() -> int:
                entry.series[series_id] = columns
                return columns_bytes(columns)

            _grow(segment, entry, add)
            return columns

        def _block(segment: int, entry: Cold.Col, block: Block) -> Columns:
            with self._lock:  # looked up again as the leader, as `_series` does
                found = entry.decoded.get((block.offset, block.within))
            if found is not None:
                return found
            columns = self._feed.block(segment, block)

            def add() -> int:
                entry.decoded[(block.offset, block.within)] = columns
                return columns_bytes(columns)

            _grow(segment, entry, add)
            return columns

        points: list[tuple[int, float]] = []
        for segment, compacted, held in plan:
            found = _cold_window(segment, compacted=compacted) if held is None else held
            points += found[0]
            if found[1] is not None and found[1] >= end:
                break

        lost_up_to = self._deleted(state, oldest, compacted=oldest_compacted).get(series_id)
        # A held series answers what is held, with why it may end short: a page
        # is a snapshot, and a chart drawn in the doubt stays on screen.
        note = None
        if doubt is not None:
            note = (
                f"the series log could not be read on the last poll ({doubt});"
                " the chart may end short"
            )
        return SeriesPass((labels,), tuple(points), lost_up_to, {}, note)
