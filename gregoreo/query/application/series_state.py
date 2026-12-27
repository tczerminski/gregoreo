"""The fold of `Change`s: the log as `SeriesCache` holds it at one poll (its
catalog, manifest, hot tail and LRU of cold segments), and what each part
costs in bytes.

A state is applied changes by one thread, the poller, and swapped whole on
a refold; `SeriesCache` (series_cache.py) owns the locking, the reads and
the loads, and says what is kept and why.

Why a module of its own: the cache's module held both, over 600 lines, and
the two change for different reasons (a new kind of change, against a new
way to read or to lock). Options were one module, or this split along the
seam the code already had: the state and its rules (a roll, retention,
compaction, the LRU's budget) here, with no thread and no file read in it.
"""

import itertools
import sys
from array import array
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.delivery import Delivered
from gregoreo.facts.domain.events import (
    CheckQuarantined,
    DeliveryFailed,
    DeliveryRestored,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
)
from gregoreo.facts.domain.snapshot import ManifestEntry
from gregoreo.query.application.chart import Selector, series_selected
from gregoreo.query.application.series_feed import Block, Cataloged, Columns, Rolled

# What a series' entry costs beside its two arrays' own (sys.getsizeof counts
# their buffers): the tuple that pairs them, and its slot and key in the
# dict of its segment. Measured, not derived: tests/test_series_cache.py holds
# the counted bytes to tracemalloc's.
_SERIES_OVERHEAD = sys.getsizeof((0, 0)) + sys.getsizeof(2**40) + 3 * 8


def columns_bytes(columns: Columns) -> int:
    ts, values = columns
    return sys.getsizeof(ts) + sys.getsizeof(values) + _SERIES_OVERHEAD


def block_bytes(block: Block) -> int:
    # The entry, its seven ints (most past the small-int cache) and two
    # floats, and its place in its series' tuple.
    return sys.getsizeof(block) + 7 * sys.getsizeof(2**40) + 2 * sys.getsizeof(0.5) + 8


class Cold:
    """A cold segment in the LRU, in one of two forms (`Cold.Variant`): a `.seg`'s
    series (`Seg`), or a `.col`'s index and the blocks decoded from it (`Col`).

    Two variants, not one class with both forms as `x | None` fields: an entry is one form
    from its load to its eviction, so a reader matches the form and holds its
    fields as there, where `| None` fields left a "neither" no load makes."""

    @dataclass
    class Seg:
        """A `.seg`'s series: every one when `whole`, else those asked for so far;
        `size`, the bytes counted for it."""

        series: dict[int, Columns]
        whole: bool = True
        size: int = 0

    @dataclass
    class Col:
        """A `.col`'s index (`blocks`) and the blocks decoded from it (`decoded`, by
        their place); `size`, the bytes counted for it."""

        blocks: Mapping[int, tuple[Block, ...]]
        decoded: dict[tuple[int, int], Columns] = field(default_factory=dict)
        size: int = 0

    type Variant = Seg | Col


class State:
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

    @dataclass
    class Hot:
        """A segment of the hot tail: its samples by series, and the definitions and
        drops it holds (LSN first, as the catalog's)."""

        series: dict[int, Columns] = field(default_factory=dict)
        definitions: list[tuple[int, int, Labels]] = field(default_factory=list)
        drops: list[tuple[int, tuple[int, ...]]] = field(default_factory=list)
        newest: int | None = None

    def __init__(self, budget: int) -> None:
        self.budget = budget
        self.catalog_definitions: list[tuple[int, int, Labels]] = []
        self.catalog_drops: list[tuple[int, tuple[int, ...]]] = []
        self.manifest: dict[int, ManifestEntry] = {}
        # The hot tail, oldest first: at most two segments, the last active.
        self.hot: dict[int, State.Hot] = {}
        self.cold: OrderedDict[int, Cold.Variant] = OrderedDict()
        self.cold_bytes = 0
        # The oldest retained segment's newest time per series before it
        # (what retention deleted of each), by that segment's start.
        self.lost: tuple[int, Mapping[int, int]] | None = None
        # The newest sample time folded into this state: the shard's data-time
        # "now", which an open alert's chart ends at (chart.py, `chart_window`).
        self.newest: int | None = None

    @property
    def active(self) -> int | None:
        """The active segment's start: the hot tail's last (a dict keeps insertion
        order), None before the first roll. Read from `hot`, never kept beside it:
        a second field could name a segment `hot` no longer holds. `hot` never
        loses its last: a RetentionForced of the active segment is refused
        (`apply`)."""
        return next(reversed(self.hot), None)

    def with_catalog(self) -> State:
        """A new state holding this one's catalog only: what a fold starts from
        when the follower gave the catalog before any segment."""
        state = State(self.budget)
        state.catalog_definitions = list(self.catalog_definitions)
        state.catalog_drops = list(self.catalog_drops)
        return state

    def selected(self, selector: Selector, as_of_lsn: int | None) -> list[tuple[int, Labels]]:
        """The series `selector` selects as of `as_of_lsn` (`series_selected`), of the
        catalog's definitions and drops and the hot tail's."""
        hot = self.hot.values()
        return series_selected(
            itertools.chain(self.catalog_definitions, *(h.definitions for h in hot)),
            itertools.chain(self.catalog_drops, *(h.drops for h in hot)),
            selector,
            as_of_lsn,
        )

    def life(self, selector: Selector, as_of: int) -> range:
        """The LSNs from the definition to the drop of the series that exact labels select at
        `as_of`. Empty when they select none: retention may have deleted the series."""
        ids = {series_id for series_id, _ in self.selected(selector, as_of)}
        hot = self.hot.values()
        definitions = itertools.chain(self.catalog_definitions, *(h.definitions for h in hot))
        drops = itertools.chain(self.catalog_drops, *(h.drops for h in hot))
        return range(
            min((lsn for lsn, defined, _ in definitions if defined in ids), default=sys.maxsize),
            min(
                (lsn for lsn, dropped in drops if not ids.isdisjoint(dropped)), default=sys.maxsize
            ),
        )

    # What `apply` takes: every change but a Reset, which the cache answers
    # with a new state instead (SeriesCache.poll).
    type Applied = Rolled | Cataloged | Recorded[DomainEvent]

    def apply(self, change: State.Applied) -> None:
        # `start` and `manifest` are passed: the match below binds them after
        # this def, and a closure reading them would depend on that order.
        def _roll(start: int, manifest: tuple[ManifestEntry, ...]) -> None:
            """A new active segment: the newest closed one before it leaves the hot
            tail, its samples into the LRU as they are (a read of its file would
            give the same), its definitions to the catalog, which holds them."""
            self.manifest = {entry.start: entry for entry in manifest}
            if len(self.hot) == 2:
                old = next(iter(self.hot))
                series = self.hot.pop(old).series
                if old in self.manifest:
                    self.insert(
                        old, Cold.Seg(series, size=sum(map(columns_bytes, series.values())))
                    )
            self.hot[start] = State.Hot()

        match change:
            case Rolled(start, manifest):
                _roll(start, manifest)
            case Cataloged(definitions, drops, fresh):
                if fresh:
                    self.catalog_definitions, self.catalog_drops = [], []
                self.catalog_definitions += definitions
                self.catalog_drops += drops
            case Recorded():  # pragma: no branch (State.Applied's three are every case)
                lsn, event = change.lsn, change.event
                # A LogFeed rolls into a segment before any of its events (the port's
                # contract); a feed that doesn't is refused rather than guessed at.
                if (active := self.active) is None:
                    raise ValueError("an event before any segment")
                hot = self.hot[active]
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
                        # Retention never names the active segment; a feed that
                        # does is broken. Refused before any change, not folded:
                        # dropped, the hot tail's other segment would become the
                        # active one and the next sample would land in a closed
                        # segment. An illegal transition is refused, never remapped.
                        if start == active:
                            raise ValueError(f"retention of the active segment {start}")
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
                        if isinstance(cold, Cold.Seg) and not cold.whole:
                            self.drop_cold(start)
                    # Every other fact moves no series' samples: named, not a default,
                    # so a fact kind added later is a type error here until placed.
                    case (  # pragma: no branch (every event kind is a case)
                        Delivered()
                        | ScrapingLeaderChanged()
                        | ScrapersConfigApplied()
                        | CheckQuarantined()
                        | DeliveryFailed()
                        | DeliveryRestored()
                        | SeriesPhaseChanged()
                        | AlertChanged()
                        | CheckDefined()
                        | CheckRemoved()
                    ):
                        pass

    # The LRU.

    def insert(self, segment: int, entry: Cold.Variant) -> None:
        """Hold `entry` as segment's, the newest used, and evict down to the
        budget, least recently used first. Never a `.seg` read in part into a
        compacted segment: the invariant in the class docstring."""
        if isinstance(entry, Cold.Seg) and not entry.whole and self.manifest[segment].compacted:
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

    def used(self, segment: int) -> Cold.Variant | None:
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
