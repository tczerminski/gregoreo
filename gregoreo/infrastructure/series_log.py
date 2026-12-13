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

The cost of a pass is a local start's: the hot tail decoded (two segments,
up to 2 x 64 MiB), the catalog read whole, and the oldest segment's
snapshot decoded. Options were a store kept open by the reader and
followed (a second recovery path, beside the audit's follower, to keep in
step with the log) or a fresh local read per chart (this): the reader's
memory is a pass's, and each chart is the log as a start would read it now.
"""

from gregoreo.application.chart import Layout, LogMoved, LogRefused, SeriesPass, series_named
from gregoreo.domain import SeriesDefined
from gregoreo.domain.labels import Labels
from gregoreo.infrastructure.medium import Medium
from gregoreo.infrastructure.tenant_log import (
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

    def read(self, labels: Labels, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        log = TenantLog(self._medium, read_only=True)
        try:
            return self._read(log, labels, as_of_lsn, start, end)
        except FileNotFoundError as error:
            raise LogMoved(str(error)) from error
        except (WalCorrupted, LogNotCreated, OSError) as error:
            raise LogRefused(str(error)) from error
        finally:
            log.close()

    def _read(
        self, log: TenantLog, labels: Labels, as_of_lsn: int | None, start: int, end: int
    ) -> SeriesPass:
        # The whole local read first: its checks (the files against the
        # manifest, the forms settled) run as its last event is read, and the
        # segments are what they say only after them.
        defined = [
            (r.lsn, r.event.series_id, r.event.labels)
            for r in log.recover()[1]
            if isinstance(r.event, SeriesDefined)
        ]
        # The catalog's, dropped series' too, then the replay's own: the
        # catalog may lag the WAL by the last write. One LSN in both is the
        # same definition.
        defined += [(lsn, d.series_id, d.labels) for lsn, d in log.definitions()]
        series_id = series_named(defined, labels, as_of_lsn)
        points: tuple[tuple[int, float], ...] = ()
        lost_up_to = None
        if series_id is not None:
            points = tuple((t, value) for _, t, value in log.read_series([series_id], start, end))
            # What retention deleted of this series: its newest sample time
            # before the oldest retained segment, which that segment's
            # snapshot holds (last_timestamps, kept for the out-of-order guard
            # after its samples left). None when no segment was ever deleted
            # (the oldest is the log's first, at 0) or the series had no
            # sample before. Options were the oldest segment's start in time
            # (no segment records its oldest sample time) or the newest time
            # of the deleted segments (gone with them, and of every series,
            # not this one's) or this, exact for the series charted.
            oldest = _retained(log)[0][0]
            if oldest > 0:
                lost_up_to = log.snapshot_of(oldest).last_timestamps.get(series_id)
        return SeriesPass(series_id, points, lost_up_to, self._ended(log))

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
