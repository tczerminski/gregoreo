"""The port between the series cache (series_cache.py) and the log it follows:
what a poll gives (`Change`: a segment entered, catalog entries, a reset,
the log's own events) and what the cache reads of a cold segment through
it. Implemented by query/infrastructure/series_follower.py's `LogFollower`; the
cache's tests script it.

A module of its own so the cache's rules and the port's shapes can be read
apart: the cache is what to do with the log, this is what it is told.
"""

from array import array
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass
from typing import Protocol

from gregoreo.facts.domain import DomainEvent, Labels, Recorded
from gregoreo.facts.domain.snapshot import ManifestEntry
from gregoreo.query.application.chart import LogRefused

type Columns = tuple[array[int], array[float]]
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
    """One block of a `.col`'s index, as the index says it: its series, where it
    is (`offset` of its record, `within` and `length` in it), its samples'
    count, time range and value range. What the cache picks blocks by; the
    feed reads one by it."""

    series_id: int
    offset: int
    within: int
    length: int
    count: int
    min_ts: int
    max_ts: int
    min_value: float
    max_value: float


class LogFeed(Protocol):
    """The log, followed and read: what `SeriesCache` folds and reads through
    (query/infrastructure/series_follower.py, `LogFollower`).

    `poll` gives the changes since the last poll, in log order; `problem` is
    why following stopped (sticky), None while it follows. The reads raise
    `LogMoved` for a file gone, `LogRefused` for anything else that fails, and
    may run on other threads than `poll`'s, at the same time.

    `doubt` is the verdict of the last poll that stopped short on a failure
    not believed (facts/infrastructure/second_look.py), None once a poll reads to
    the end: part of the contract, so the cache never guesses it.
    """

    @property
    def problem(self) -> str | None: ...

    @property
    def doubt(self) -> str | None: ...

    def poll(self) -> Iterator[Change]: ...

    def columns(
        self, start: int, series_ids: Collection[int] | None = None
    ) -> Mapping[int, Columns]:
        """Closed `.seg` `start`, decoded: the samples of `series_ids` in it
        (None: every series)."""
        ...

    def blocks(self, start: int) -> Mapping[int, tuple[Block, ...]]:
        """The block index of `.col` `start`, by series, each series' in log order."""
        ...

    def block(self, start: int, block: Block) -> Columns:
        """One block of `.col` `start`, decoded."""
        ...

    def last_timestamps(self, start: int, *, compacted: bool) -> Mapping[int, int]:
        """Segment `start`'s snapshot's newest sample time per series before it."""
        ...

    def last_before(self, start: int, lsn: int, series_ids: Collection[int]) -> Mapping[int, int]:
        """The time of the newest sample before record `lsn` of segment `start`, of each of
        `series_ids` that has one: in the segment, else before it (its snapshot's)."""
        raise LogRefused(  # pragma: no cover (for a fake that never reads so; the follower does)
            f"no read by the log's order: {len(series_ids)} series before LSN {lsn} of {start}"
        )
