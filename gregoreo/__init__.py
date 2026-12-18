import copy
import os
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.application.explorer import Explorer
from gregoreo.application.live_shard import LiveShard
from gregoreo.application.series_cache import DEFAULT_CACHE_BYTES, SeriesCache
from gregoreo.config import Config, Retention
from gregoreo.facts.domain import Projection
from gregoreo.facts.domain.checks import MalformedState
from gregoreo.facts.domain.ha import HaConfig
from gregoreo.facts.domain.layout import Layout, went
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.layout_read import read_layout
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import LogNotCreated, TenantLog, base_of
from gregoreo.facts.infrastructure.wal import WalCorrupted
from gregoreo.infrastructure.series_follower import LogFollower
from gregoreo.infrastructure.series_log import LogSeries


def open_tenant_store(
    medium: Medium,
    config: Config,
    notifier: Notifier,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """The composition root: a tenant's store over a medium, recovered on construction.

    `TenantLog` over `medium` (a `DiskMedium` in production, docs/adr/0039):
    segments of `config.segment_size`, the series catalog, a snapshot at each
    segment's start and the audit log (docs/adr/0025, 0027, 0031).
    `config.retention` is the TTL and disk limit (docs/adr/0029), `config.ha`
    the HA pairs policy (docs/adr/0034), and `config.checks` the projections
    the store runs, before `projections`.

    A config other than the one the log last applied recovers as on the
    model: the store writes a ConfigApplied for changed checks, and a new
    `segment_size` takes effect at the next roll (a segment is closed by
    the size the running log has, never resized).

    `notifier` has no default, and None is refused (TypeError). Options were
    `Silent` as the default (what `TimeSeriesStore` does for tests), None
    passed through to it, or neither (this): `Silent` marks every decision
    delivered to nobody, which is permanent, so the root makes the caller
    say what delivers (`ingest` passes `Refusing`, application/delivery.py).

    A `Config`'s checks are stateful (each check keeps its series' states,
    `SeriesCheck._states`, and its alerts): a store replays the log into
    them. Each store needs a fresh `Config` from `load_config`; one shared
    by two stores, or reused across a restart, mixes their states.

    The store does not own `medium`: closing the store closes the log's
    files, and whoever opened the medium closes it (a `DiskMedium` releases
    its directory lock then), typically `with DiskMedium(...) as medium,
    open_tenant_store(medium, ...) as store:`. Options were the store taking
    ownership, with a flag (then the `Medium` port needs a `close` that
    `MemoryMedium` doesn't have, and every caller must know which way the
    flag points), or this: one rule, the opener closes, as for any file.
    """
    if notifier is None:
        raise TypeError("open_tenant_store needs a notifier; ingest uses Refusing")
    return _open(
        medium,
        [*config.checks, *projections],
        notifier,
        clock,
        segment_size=config.segment_size,
        retention=config.retention,
        ha=config.ha,
    )


def open_memory_store(
    medium: MemoryMedium,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    ha: HaConfig | None = None,
) -> TimeSeriesStore:
    """`open_tenant_store` over a memory medium, with each setting its own argument.

    For tests and the model (docs/adr/0023): the same builder as
    `open_tenant_store`, so the two can't drift apart, but no `Config`,
    because the tests that use it need what a config can't say: no
    retention at all (`retention` None keeps everything and refuses no
    sample for its age) and no notifier (`Silent`). `projections` are
    stateful as a `Config`'s checks are (see `open_tenant_store`): give
    each store its own. Closing the store writes
    nothing, so leaving a `with` block after a simulated crash only closes
    handles. `ha`: the tenant's HA pairs policy (docs/adr/0034); None, the
    default, is HA off.
    """
    return _open(
        medium,
        projections,
        notifier,
        clock,
        segment_size=segment_size,
        retention=retention,
        ha=ha,
    )


def _open(
    medium: Medium,
    projections: Iterable[Projection],
    notifier: Notifier | None,
    clock: Callable[[], int] | None,
    *,
    segment_size: int,
    retention: Retention | None,
    ha: HaConfig | None,
) -> TimeSeriesStore:
    """The one builder behind both roots: a TenantLog and a store over it.

    Tests on real files call it directly (tests/stores.py), for the same
    reason `open_memory_store` takes its settings one by one.
    """
    log = TenantLog(medium, segment_size)
    try:
        if clock is None:
            return TimeSeriesStore(log, projections, notifier, retention=retention, ha=ha)
        return TimeSeriesStore(log, projections, notifier, clock, retention=retention, ha=ha)
    except MalformedState as error:
        log.close()
        # A check's section in the snapshot is not what its type writes, or
        # the snapshot names a series the log never defined: the snapshot is
        # damaged, which is corruption like any bad record. The
        # check decodes its own section (the codec can't, it doesn't know
        # check types), in the application layer, which doesn't know about
        # the log's errors. Options were the store importing WalCorrupted
        # (the application depending on infrastructure) or translating here,
        # where both layers meet (this).
        raise WalCorrupted(f"snapshot: {error}") from error
    except BaseException:
        log.close()
        raise


@contextmanager
def open_explorer(data: str | os.PathLike, config: Config | None) -> Iterator[Explorer]:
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
def open_series_log(data: str | os.PathLike) -> Iterator[LogSeries]:
    """The series of the shard in `data`, read read-only, beside the `ingest` that
    writes it or without one: what an alert's chart reads through
    (application/chart.py, `series_window` and `episode_chart`).

    A read-only `DiskMedium`, as `open_explorer` opens it (no lock, nothing
    created, written or synced), closed when the block ends; each read is a
    fresh read-only log over it (infrastructure/series_log.py). `data` must
    be a directory: missing, or not one, raises the OSError a start would.
    """
    with DiskMedium(data, base_of, read_only=True) as medium:
        yield LogSeries(medium)


@contextmanager
def open_series_cache(
    data: str | os.PathLike, cache_bytes: int = DEFAULT_CACHE_BYTES
) -> Iterator[SeriesCache]:
    """The series of the shard in `data`, kept in memory and followed: the
    `SeriesCache` a `query` process holds (application/series_cache.py), over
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
    data: str | os.PathLike,
    config: Config | None,
    cache_bytes: int = DEFAULT_CACHE_BYTES,
    **options,
) -> Iterator[LiveShard]:
    """The `LiveShard` a `query` process serves (application/live_shard.py): an
    `open_explorer` and an `open_series_cache` of `data`, both read-only and
    without a lock, closed when the block ends.

    The series cache is folded before it is given; the audit is folded by
    the first `tick`s, a bounded chunk each (live_shard.py says why the two
    differ). `options` are LiveShard's (`writes_per_poll`, `kept_deltas`,
    the renderers). `data` must be a directory, as for both.
    """
    with open_explorer(data, config) as explorer, open_series_cache(data, cache_bytes) as cache:
        yield LiveShard(explorer, cache, **options)


class LogKeptMoving(Exception):
    """`verify_log` gave up: the log moved under every pass it made, so none of
    them could finish, and none found damage it could pin on the log as it
    stood. The message says to run it again, and names the last pass's
    refusal (a damage hiding behind the movement is still named).

    Not a WalCorrupted: nothing is known to be damaged, and a caller that
    treats WalCorrupted as "page a human" must not page for a busy `ingest`.
    """


@dataclass(frozen=True)
class VerifyReport:
    """What `verify_log` read: `segments` retained segments, LSN [start, end).

    `end` is where the valid records end: a torn tail (a crash's, which the
    next start cuts) is accepted and not counted.

    `sections_restored`: True when a config was given, so every check it
    configures restored its section of the newest snapshot, as a start does
    (sections of checks it doesn't configure are none of its checks', at a
    start too). An older snapshot's sections no check decodes, here or at
    a start: they are held to the codec's framing and, with the rest of
    their segment, to the chain hash. False without a config: the newest
    snapshot's sections were checked at the codec level only too, their
    framing and not their contents. On the report, not
    only in the CLI's line, so every caller learns what was checked from
    what it gets back. Options were a bool (this: what the caller chose,
    which decides what a start of that tenant would check), the config
    itself (a report would then hold stateful checks) or the number of
    sections restored (it says more, but ties the report to the store's
    insides for what the caller needs as yes or no).

    `quarantined`: one line per check the read-only replay quarantined, made
    or obeyed, in the store's order: `<identity> quarantined at LSN <n>:
    <error type>: <message>`. A check that doesn't reproduce its record
    (DecisionMismatch, docs/adr/0049) is a check's problem, not damage, so
    it is reported, not refused.
    """

    segments: int
    start: int
    end: int
    sections_restored: bool
    quarantined: tuple[str, ...] = ()


def verify_log(medium: Medium, config: Config | None, *, retries: int = 3) -> VerifyReport:
    """Read the whole retained log as a full-read start does, changing nothing;
    WalCorrupted, naming the segment and the check, on any mismatch.

    `gregoreo verify` (docs/adr/0042, "`gregoreo verify`").
    A start reads the hot tail and checks every older segment by name, form
    and size only; this reads every one: its records, its chain hash, a
    `.col`'s physical hash, the catalog against them, every snapshot's HA
    section and manifest against the replay up to it, the audit not leading
    the log, and, with `config`, each check's section of the newest
    snapshot (the store restores them; an older snapshot's are framed by
    the codec and held by the chain hash). With None no check decodes its
    section: the sections are checked at the codec level only (their
    framing), and the report says so (`sections_restored`). It is the
    full read (`TenantLog(full_read=True)`, the tests' oracle) under a
    read-only store, so it accepts exactly what a full-read start accepts.

    `medium`: a read-only `DiskMedium` in production, which writes nothing
    and takes no lock, so this runs beside `ingest`. The logs it opens are
    read-only too, so no medium is written, the model's included.
    LogNotCreated when there is no log to verify: a medium that holds none
    of the log's files (no catalog, no audit log, no segment), or a log
    caught mid-creation (segment 0 without a complete snapshot, or a
    catalog and an audit log and no segment, with nothing cataloged). A
    medium that holds the log's other files but lost its segments is a log
    that lost data: WalCorrupted, as a start of it says.

    Beside `ingest`, the log moves under the read: retention deletes the
    oldest segment, a compaction retires a `.seg`, a restart of `ingest`
    deletes an aborted `.col` or a stale catalog generation. Two rules:

    - A segment the pass opened, so read whole (an open file stays readable
      after its name goes), and whose file is gone at the end (the log's
      `gone`): the pass stands if the manifest read again now (a local read
      of the directory as it is) says a fact made it go: the segment lies
      below every one the log retains now (a RetentionForced deletes the
      oldest), or it is listed compacted where the pass read its `.seg` (a
      SegmentCompacted). Not read again: every pass beside a busy `ingest`
      meets this, retention and compaction run every hour, and a full read
      of a month's log takes longer than that. If that second read meets a
      file listed and then gone (a deletion in progress, `_MOVING`), it has
      no answer yet: the pass is read again, under the rule below.
      Otherwise WalCorrupted at once: no fact explains it (an operator's
      `rm`, the active segment's included: no fact deletes one).
    - A pass that fails with WalCorrupted or FileNotFoundError is read again
      only if the manifest, read locally before the pass and again after
      it, changed in presence or form, or a file went while it was read
      again, or the pass missed a file and the second local read accepts
      the directory as it is now (see the loop). After `retries` such
      passes, LogKeptMoving saying so and to run it again, with the last
      pass's refusal (`gregoreo verify` exits 75 for it, not 65).

    Options were trusting any segment that vanished (an operator's `rm`
    would pass as retention), refusing every pass that met a deletion
    (verify could never finish beside a busy `ingest`), or these: a segment
    the manifest lists is accepted as gone only when a durable fact says it
    went, and a file no manifest entry or fact needs only when a local start
    would accept the directory without it.
    """
    if retries < 1:
        raise ValueError(f"retries must be at least 1, not {retries}")
    # Nothing of the log at all: no log, and nothing acknowledged to lose. Any
    # file of the log there (its catalog, its audit log) and read-only
    # recovery decides, as a start would: a directory that lost every
    # segment beside a catalog of definitions is corruption (65) to both.
    # Options were "no segment" (what this was: `verify` said "no log",
    # exit 2, where `ingest` refused the same directory as corrupted, so a
    # wrapper tolerating 2 for tenants not created yet passed over the
    # worst loss there is) or this.
    if not medium.names():
        raise LogNotCreated("no log: the medium holds none of the log's files")
    before = _layout(medium)
    for _ in range(retries):
        try:
            report, gone = _verify_pass(medium, config)
        except (WalCorrupted, FileNotFoundError) as error:
            failure = error
        else:
            if not gone:
                return report
            after = _layout(medium)
            first = gone[min(gone)][0]
            if after is not _MOVING:
                if isinstance(after, Layout) and went(_forms(gone), after):
                    return report
                raise WalCorrupted(f"{first}: read, then gone, and no fact says it went")
            # A deletion in progress as the manifest was read again: no
            # answer yet, so the pass is retried like one the log moved
            # under. Options were reading the manifest again alone (a loop
            # of its own, for the window of one unlink) or this.
            failure = WalCorrupted(f"{first}: read, then gone while the log moved")
            before = after
            continue
        after = _layout(medium)
        # Explained, so read again, when:
        # - a file went while the manifest was read again (a deletion in
        #   progress);
        # - both reads succeeded (or only the second did) and they differ:
        #   a fact since then deleted or retired a segment;
        # - the pass missed a file it listed and the second read accepts the
        #   directory as it is now: a local start would. That is a writer
        #   deleting by its own rules without changing the manifest (a
        #   retire whose fact was read already, an aborted compaction's
        #   `.col`, a stale catalog generation; a restart of `ingest` during
        #   verify deletes the last two). An operator's `rm` of a file the
        #   manifest lists is still refused, by that second read.
        # A second read that refuses is no evidence: the pass's refusal
        # stands. Options for the missing file were the manifest alone (what
        # this did: a false corruption beside every restart of `ingest`),
        # also comparing the catalog generation (it misses the `.col` and
        # the retire) or this, at the cost of accepting an `rm` of a file no
        # fact or manifest entry needs, which a writer would delete anyway.
        missed = isinstance(failure, FileNotFoundError)
        if after is _MOVING or (after is not None and (after != before or missed)):
            # The next pass is compared with the log as it is now, not as it
            # was before this one: a pass that then fails on a log that
            # stood still is damage, raised by its own refusal at once, not
            # read a third time and reported as a log that kept moving.
            before = after
            continue
        if isinstance(failure, FileNotFoundError):
            raise WalCorrupted(
                f"{failure.filename}: listed, then missing when read, and no fact says it went"
            ) from failure
        raise failure
    # With the last refusal: beside a busy `ingest` every pass may see the log
    # move, and a real damage must still be named.
    raise LogKeptMoving(
        f"the log changed under verify {retries} times; run it again (the last pass: {failure})"
    )


def _forms(gone: dict[int, tuple[str, bool]]) -> dict[int, bool]:
    """A pass's `gone` (start to name and form) as `went` takes it: start to
    whether the pass read the segment's `.col`. `went` (facts/domain/layout.py)
    is the one copy of the rule, which an alert's chart holds its reads to
    as well."""
    return {start: read_col for start, (_, read_col) in gone.items()}


# A local read that met a file listed and then gone: a deletion in progress,
# never equal to any manifest.
_MOVING = object()


def _layout(medium: Medium) -> Layout | object | None:
    """The log as a local start reads it now (`Layout`, read_layout); `_MOVING`
    if a file went while it read; None if it refuses the log.

    A local read (the hot tail, every older segment checked by name, form
    and size), not a full one: it is what the facts in the hot tail say, and
    it costs what a start costs, twice per pass at most.
    """
    try:
        return read_layout(TenantLog(medium, read_only=True))
    except FileNotFoundError:
        return _MOVING
    except WalCorrupted:
        return None


def _verify_pass(
    medium: Medium, config: Config | None
) -> tuple[VerifyReport, dict[int, tuple[str, bool]]]:
    """One full read under a read-only store: the report and the segments it read
    whose file went since (TenantLog.gone), or what refused it."""
    # Fresh checks for each pass: a check is stateful (see open_tenant_store),
    # and a pass that failed half way has fed them. Options were asking for a
    # config per pass (a factory in the signature, for what a copy does) or
    # copying the given one's checks, unused until here (this).
    checks = copy.deepcopy(config.checks) if config is not None else ()
    log = TenantLog(medium, full_read=True, read_only=True)
    try:
        store = TimeSeriesStore(log, checks, read_only=True)
        starts = log.replay_starts()
        quarantined = tuple(
            f"{q.projection.identity} quarantined at LSN {q.lsn}: "  # type: ignore[attr-defined]
            f"{q.error.type}: {q.error.message}"
            for q in store.quarantined
        )
        report = VerifyReport(
            len(starts),
            starts[0],
            log.replayed_to(),
            sections_restored=config is not None,
            quarantined=quarantined,
        )
        return report, log.gone()
    except MalformedState as error:
        # As the composition root reports it (_open): damage in a snapshot.
        raise WalCorrupted(f"snapshot: {error}") from error
    finally:
        log.close()


__all__ = [
    "LogKeptMoving",
    "LogNotCreated",
    "Notifier",
    "TimeSeriesStore",
    "VerifyReport",
    "open_explorer",
    "open_memory_store",
    "open_series_cache",
    "open_series_log",
    "open_tenant_store",
    "verify_log",
]
