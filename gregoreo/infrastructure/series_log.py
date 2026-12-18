"""A series read off the log, read-only, beside `ingest`: what an alert's chart
reads through (application/chart.py, the `SeriesLog` port).

Each pass is a local read, as a start makes it, over `TenantLog(read_only=True)`
on the medium (a read-only `DiskMedium` in production: no lock, nothing
created, written or synced, as `gregoreo verify` opens it): the hot tail
read whole, every older segment checked by name, form and size, and read
only if the window reaches it (`read_series`). So a segment's form is the
log's own rule: a `.col` is read only when a fact names it and, beside its
`.seg`, it is whole and the one the fact names; one no fact names (a
compaction under way) leaves the `.seg` to be read.

This module translates; it judges nothing. A file gone when opened is
`LogMoved`; damage, a log not created yet, or a disk error is `LogRefused`;
the files a pass opened that went by its end are in its `gone`. Whether to
read again, accept or say why is chart.py's rule, the one `verify_log`
holds its passes to.

The cost of a pass is a local start's: the hot tail decoded once (two
segments, up to 2 x 64 MiB; the charted series' samples are kept as it is
drained, not read again), the catalog read whole, and, of the older
segments, only those the window reaches, each stopped at by its snapshot
(`_points`). Options were a store kept open by the reader and followed (a
second recovery path, beside the audit's follower, to keep in step with the
log) or a fresh local read per chart (this): the reader's memory is a
pass's, and each chart is the log as a start would read it now.
"""

from gregoreo.application.chart import LogMoved, LogRefused, Selector, SeriesPass, series_selected
from gregoreo.facts.domain import SampleAppended, SeriesDefined, SeriesDropped
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.layout import Layout
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.infrastructure.medium import Medium
from gregoreo.infrastructure.tenant_log import (
    CatalogDrop,
    LogNotCreated,
    TenantLog,
    compacted_name,
    segment_name,
)
from gregoreo.infrastructure.wal import WalCorrupted


def read_layout(log: TenantLog) -> Layout:
    """What `log`, a read-only TenantLog not recovered yet, reads as a local start:
    the manifest (each closed segment's start and form) and the active
    segment's start; `log` closed after. Raises what the read raises:
    FileNotFoundError for a file listed and then gone, WalCorrupted for a log
    it refuses, LogNotCreated for none.

    A local read, not a full one: it is what the facts in the hot tail say,
    and it costs what a start costs. `verify_log` reads it before and after
    each pass, the chart after a pass that failed or lost a file. The log is
    the caller's to build, so each builds it as it builds its passes.
    """
    try:
        for _ in log.recover()[1]:
            pass
        entries = tuple((e.start, e.compacted) for e in log.manifest())
        return Layout(entries, log.replay_starts()[-1])
    finally:
        log.close()


class LogSeries:
    """The `SeriesLog` port over a medium, each call a fresh read-only log.

    The medium is the caller's: opened and closed by it (`gregoreo.
    open_series_log` for a data directory).
    """

    def __init__(self, medium: Medium) -> None:
        self._medium = medium

    def layout(self) -> Layout:
        try:
            return read_layout(TenantLog(self._medium, read_only=True))
        except FileNotFoundError as error:
            raise LogMoved(str(error)) from error
        except (WalCorrupted, LogNotCreated, OSError) as error:
            raise LogRefused(str(error)) from error

    def read(self, selector: Selector, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        log = TenantLog(self._medium, read_only=True)
        try:
            return self._read(log, selector, as_of_lsn, start, end)
        except FileNotFoundError as error:
            raise LogMoved(str(error)) from error
        except (WalCorrupted, LogNotCreated, OSError) as error:
            raise LogRefused(str(error)) from error
        finally:
            log.close()

    def _read(
        self, log: TenantLog, selector: Selector, as_of_lsn: int | None, start: int, end: int
    ) -> SeriesPass:
        replay = log.recover()[1]
        # The catalog first (open as soon as `recover` returns): which series
        # the selector may mean, so the drain below keeps their samples.
        defined: list[tuple[int, int, Labels]] = []
        drops: list[tuple[int, tuple[int, ...]]] = []
        for lsn, entry in log.catalog_entries():
            if isinstance(entry, CatalogDrop):
                drops.append((lsn, entry.series_ids))
            else:
                defined.append((lsn, entry.series_id, entry.labels))
        wanted = {series_id for _, series_id, labels in defined if selector.selects(labels)}
        # The whole local read: its checks (the files against the manifest,
        # the forms settled) run as its last event is read, and the segments
        # are what they say only after them. The hot tail is decoded here
        # anyway, so its samples of the wanted series are kept as they pass,
        # and it is not read a second time. Options were `read_series` over
        # every segment after the drain (what this did: the hot tail, up to
        # 2 x 64 MiB, decoded twice per chart) or this. The replay's own
        # definitions and drops too: the catalog may lag the WAL by the last
        # write; one LSN in both is the same entry.
        hot: list[tuple[int, int, int, float]] = []
        for r in replay:
            event = r.event
            if isinstance(event, SampleAppended):
                t = event.sample.timestamp
                if event.series_id in wanted and start <= t < end:
                    hot.append((r.lsn, event.series_id, t, event.sample.value))
            elif isinstance(event, SeriesDefined):
                defined.append((r.lsn, event.series_id, event.labels))
                if selector.selects(event.labels):
                    wanted.add(event.series_id)
            elif isinstance(event, SeriesDropped):
                drops.append((r.lsn, event.series_ids))
        matches = series_selected(defined, drops, selector, as_of_lsn)
        if len(matches) != 1:
            return SeriesPass(tuple(labels for _, labels in matches), (), None, self._ended(log))
        [(series_id, labels)] = matches
        return SeriesPass(
            (labels,), *self._points(log, series_id, hot, start, end), self._ended(log)
        )

    def _points(
        self,
        log: TenantLog,
        series_id: int,
        hot: list[tuple[int, int, int, float]],
        start: int,
        end: int,
    ) -> tuple[tuple[tuple[int, float], ...], int | None]:
        """The series' points in the window, and what retention deleted of it.

        Only the segments the log retains (its manifest, then the active one):
        a segment whose RetentionForced was read is deleted for the chart too,
        though its file may wait for the delete (a crash between the two,
        which the next start completes). So the points never hold a sample
        at or before `lost_up_to`: every retained segment's samples of the
        series are newer than its newest one before the oldest retained
        segment, and the answer is never both "this was deleted" and a
        point of it. Options were reading every file there (what this did:
        such a segment's samples shown, and beyond_retention said of them)
        or the facts (this).

        Oldest first, a segment below the hot tail read through
        `segment_series` (a `.col` by its index), unless its newest sample
        is older than the window, and none after the first whose snapshot
        says the series' newest time before it is at or past the window's
        end: all its samples there and later are newer. Exact, from a fact
        each segment carries; the snapshot is read only of segments the
        window could reach.
        """
        retained = _retained(log)
        newest = {e.start: e.newest_timestamp for e in log.manifest()}
        replayed = set(log.replay_starts())
        oldest = retained[0][0]
        snapshots: dict[int, Snapshot] = {}

        def snapshot(segment: int) -> Snapshot:
            if segment not in snapshots:
                snapshots[segment] = log.snapshot_of(segment)
            return snapshots[segment]

        # What retention deleted of this series: its newest sample time before
        # the oldest retained segment, which that segment's snapshot holds
        # (last_timestamps, kept for the out-of-order guard after its samples
        # left). None when no segment was ever deleted (the oldest is the
        # log's first, at 0) or the series had no sample before. Options
        # were the oldest segment's start in time (no segment records its
        # oldest sample time) or the newest time of the deleted segments
        # (gone with them, and of every series, not this one's) or this,
        # exact for the series charted.
        lost_up_to = None
        if oldest > 0:
            lost_up_to = snapshot(oldest).last_timestamps.get(series_id)
        points: list[tuple[int, float]] = []
        for segment, _ in retained:
            if segment in replayed:
                continue
            seen = newest[segment]
            if seen is None or seen < start:
                continue
            before = snapshot(segment).last_timestamps.get(series_id)
            if before is not None and before >= end:
                break
            points += [(t, v) for _, t, v in log.segment_series(segment, [series_id], start, end)]
        points += [(t, v) for lsn, sid, t, v in hot if sid == series_id and lsn >= oldest]
        return tuple(points), lost_up_to

    def _ended(self, log: TenantLog) -> dict[int, bool]:
        """The segments this pass opened whose file is gone now: start to whether
        it was a `.col`. Read whole, or not at all: a file opened stays
        readable after its name goes, so what the pass read is whole; whether
        a fact explains it is the rule's to ask (chart.went)."""
        names = set(self._medium.names())
        return {
            start: col
            for start, col in _retained(log)
            if (compacted_name(start) if col else segment_name(start)) not in names
        }


def _retained(log: TenantLog) -> list[tuple[int, bool]]:
    """The segments a recovered log retains, (start, held as a `.col`), oldest
    first: its manifest, then the active segment.

    Not `segments()`: it asks the active file's end, which a read-only log
    leaves unknown while a torn tail (a write in progress beside it) waits
    for the cut only a writer makes. A segment whose RetentionForced the pass
    read, with its file not deleted yet, is left out: retention owns it."""
    return [(e.start, e.compacted) for e in log.manifest()] + [(log.replay_starts()[-1], False)]
