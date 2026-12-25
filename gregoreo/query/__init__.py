import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Unpack

from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.query.application.explorer import ConfiguredChecks, Explorer
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.series_cache import DEFAULT_CACHE_BYTES, SeriesCache
from gregoreo.query.infrastructure.series_follower import LogFollower
from gregoreo.query.infrastructure.series_log import LogSeries


@contextmanager
def open_explorer(
    data: str | os.PathLike[str], config: ConfiguredChecks | None
) -> Iterator[Explorer]:
    """An `Explorer` of the shard in `data`: its audit followed read-only, beside
    the `ingest` that writes it or without one.

    A read-only `DiskMedium` (no lock, nothing created or synced, as `verify`
    opens it) under an `AuditFollower`; the medium is closed when the block
    ends. Nothing is read until the first `refresh`. `data` must be a
    directory: missing, or not one, raises the OSError a start would (the
    medium refuses to create one); a directory with no audit.log yet is an
    empty shard, which the next refresh may fill.
    """
    with DiskMedium(data, base_of, read_only=True) as medium:
        yield Explorer(AuditFollower(medium), config)


@contextmanager
def open_series_log(data: str | os.PathLike[str]) -> Iterator[LogSeries]:
    """The series of the shard in `data`, read read-only, beside the `ingest` that
    writes it or without one, each read fresh: the oracle the tests check
    `open_series_cache`'s `SeriesCache`, what charts read through, against.

    A read-only `DiskMedium`, as `open_explorer` opens it (no lock, nothing
    created, written or synced), closed when the block ends; each read is a
    fresh LogReader over it (query/infrastructure/series_log.py). `data` must
    be a directory: missing, or not one, raises the OSError a start would.

    A test seam: nothing in gregoreo calls it; the cache's tests read the
    shard fresh through it, the oracle the cache is checked against (it
    computes from the log, it holds no expected value).
    """
    with DiskMedium(data, base_of, read_only=True) as medium:
        yield LogSeries(medium)


@contextmanager
def open_series_cache(
    data: str | os.PathLike[str], cache_bytes: int = DEFAULT_CACHE_BYTES
) -> Iterator[SeriesCache]:
    """The series of the shard in `data`, kept in memory and followed: the
    `SeriesCache` a `query` process holds (query/application/series_cache.py), over
    a `LogFollower` on a read-only `DiskMedium` (no lock, nothing created,
    written or synced), closed when the block ends.

    Folded once before it is given (the hot tail read whole, as a local start
    reads it); after that, `poll` folds what was appended. `cache_bytes`
    bounds the decoded cold segments (`--cache-bytes`). `data` must be a
    directory, as for `open_series_log`; one with no log yet is an empty
    shard, which a later poll may fill.
    """
    with DiskMedium(data, base_of, read_only=True) as medium:
        cache = SeriesCache(LogFollower(medium), cache_bytes)
        cache.poll()
        yield cache


@contextmanager
def open_live_shard(
    data: str | os.PathLike[str],
    config: ConfiguredChecks | None,
    cache_bytes: int = DEFAULT_CACHE_BYTES,
    **options: Unpack[LiveShard.Options],
) -> Iterator[LiveShard]:
    """The `LiveShard` a `query` process serves (query/application/live_shard.py): an
    `open_explorer` and an `open_series_cache` of `data`, both read-only and
    without a lock, closed when the block ends.

    The series cache is folded before it is given; the audit is folded by
    the first `tick`s, a bounded chunk each (live_shard.py says why the two
    differ). `options` are LiveShard's (`writes_per_poll`, `kept_deltas`,
    `kept_rows`, the renderers, `watch`, `coalescing_wait`). An injected
    `coalescing_wait` has to end by itself: `stop` cuts short only the
    default one. `data` must be a directory, as for both.
    """
    with open_explorer(data, config) as explorer, open_series_cache(data, cache_bytes) as cache:
        yield LiveShard(explorer, cache, **options)


__all__ = [
    "open_explorer",
    "open_live_shard",
    "open_series_cache",
    "open_series_log",
]
