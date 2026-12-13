import copy
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from gregoreo.application import Notifier, TimeSeriesStore
from gregoreo.config import Config, Retention
from gregoreo.domain import Projection
from gregoreo.domain.checks import MalformedState
from gregoreo.domain.ha import HaConfig
from gregoreo.infrastructure.medium import Medium, MemoryMedium
from gregoreo.infrastructure.tenant_log import LogNotCreated, TenantLog
from gregoreo.infrastructure.wal import WalCorrupted


def open_tenant_store(
    medium: Medium,
    config: Config,
    notifier: Notifier,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """The composition root: a tenant's store over a medium, recovered on construction.

    `TenantLog` over `medium` (a `DiskMedium` in production, docs/superpowers/
    specs/2026-12-12-disk-medium-design.md): segments of `config.segment_size`,
    the series catalog, a snapshot at each segment's start and the audit log
    (docs/adr/0025, 0027, 0031). `config.retention` is the TTL and disk limit
    (docs/adr/0029), `config.ha` the HA pairs policy (docs/adr/0034), and
    `config.checks` the projections the store runs, before `projections`.

    A config other than the one the log last applied recovers as on the
    model: the store writes a ConfigApplied for changed checks, and a new
    `segment_size` takes effect at the next roll (a segment is closed by
    the size the running log has, never resized).

    `notifier` has no default, and None is refused (TypeError). Options were
    `Silent` as the default (what `TimeSeriesStore` does for tests), None
    passed through to it, or neither (this): `Silent` marks every decision
    delivered to nobody, which is permanent, so the root makes the caller
    say what delivers (`serve` passes `Refusing`, application/delivery.py).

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
        raise TypeError("open_tenant_store needs a notifier; serve uses Refusing")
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


@dataclass(frozen=True)
class VerifyReport:
    """What `verify_log` read: `segments` retained segments, LSN [start, end).

    `end` is where the valid records end: a torn tail (a crash's, which the
    next start cuts) is accepted and not counted.

    `sections_restored`: True when a config was given, so every check it
    configures restored its section of the snapshots, as a start does
    (sections of checks it doesn't configure are none of its checks', at a
    start too). False without one: the sections were checked at the codec
    level only, their framing and not their contents. On the report, not
    only in the CLI's line, so every caller learns what was checked from
    what it gets back. Options were a bool (this: what the caller chose,
    which decides what a start of that tenant would check), the config
    itself (a report would then hold stateful checks) or the number of
    sections restored (it says more, but ties the report to the store's
    insides for what the caller needs as yes or no).
    """

    segments: int
    start: int
    end: int
    sections_restored: bool


def verify_log(medium: Medium, config: Config | None, *, retries: int = 3) -> VerifyReport:
    """Read the whole retained log as a full-read start does, changing nothing;
    WalCorrupted, naming the segment and the check, on any mismatch.

    `gregoreo verify` (local recovery, "Settled after the builder check" 4).
    A start reads the hot tail and checks every older segment by name, form
    and size only; this reads every one: its records, its chain hash, a
    `.col`'s physical hash, the catalog against them, every snapshot's HA
    section and manifest against the replay up to it, the audit not leading
    the log, and, with `config`, each check's snapshot section (the store
    restores them). With None no check decodes its section: the sections
    are checked at the codec level only (their framing), and the report
    says so (`sections_restored`). It is the
    full read (`TenantLog(full_read=True)`, the tests' oracle) under a
    read-only store, so it accepts exactly what a full-read start accepts.

    `medium`: a read-only `DiskMedium` in production, which writes nothing
    and takes no lock, so this runs beside `serve`. The logs it opens are
    read-only too, so no medium is written, the model's included.
    LogNotCreated for a medium with no segment, or a log caught mid-creation
    (segment 0 without a complete snapshot): there is no log to verify.

    Beside `serve`, the log moves under the read: retention deletes the
    oldest segment, a compaction retires a `.seg`, a restart of `serve`
    deletes an aborted `.col` or a stale catalog generation. A pass that
    fails with WalCorrupted or FileNotFoundError is read again only if the
    manifest, read locally before the pass and again after it, changed in
    presence or form (the log's own facts then say the segment went: a
    RetentionForced, a SegmentCompacted), or a file went while it was read
    again, or the pass missed a file and the second local read accepts the
    directory as it is now (see the loop). After `retries` such passes,
    WalCorrupted saying so, with the last pass's refusal. Options were
    trusting any segment that vanished (an operator's `rm` would pass as
    retention), refusing every pass that met a deletion (verify could never
    finish beside a busy `serve`), or this: a segment the manifest lists is
    accepted as gone only when a durable fact says it went, and a file no
    manifest entry or fact needs only when a local start would accept the
    directory without it.
    """
    if retries < 1:
        raise ValueError(f"retries must be at least 1, not {retries}")
    if not any(name.startswith("wal/") for name in medium.names()):
        raise LogNotCreated("no log: the medium holds no segment")
    before = _layout(medium)
    for _ in range(retries):
        try:
            return _verify_pass(medium, config)
        except (WalCorrupted, FileNotFoundError) as error:
            failure = error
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
        #   `.col`, a stale catalog generation; a restart of `serve` during
        #   verify deletes the last two). An operator's `rm` of a file the
        #   manifest lists is still refused, by that second read.
        # A second read that refuses is no evidence: the pass's refusal
        # stands. Options for the missing file were the manifest alone (what
        # this did: a false corruption beside every restart of `serve`),
        # also comparing the catalog generation (it misses the `.col` and
        # the retire) or this, at the cost of accepting an `rm` of a file no
        # fact or manifest entry needs, which a writer would delete anyway.
        missed = isinstance(failure, FileNotFoundError)
        if after is _MOVING or (after is not None and (after != before or missed)):
            before = after
            continue
        if isinstance(failure, FileNotFoundError):
            raise WalCorrupted(
                f"{failure.filename}: listed, then missing when read, and no fact says it went"
            ) from failure
        raise failure
    # With the last refusal: beside a busy `serve` every pass may see the log
    # move, and a real damage must still be named.
    raise WalCorrupted(
        f"the log changed under verify {retries} times; run it again (the last pass: {failure})"
    )


# A local read that met a file listed and then gone: a deletion in progress,
# never equal to any manifest.
_MOVING = object()


def _layout(medium: Medium) -> tuple[tuple[int, bool], ...] | object | None:
    """The manifest's segments (start, compacted) as a local start reads it now;
    `_MOVING` if a file went while it read; None if it refuses the log.

    A local read (the hot tail, every older segment checked by name, form
    and size), not a full one: it is what the facts in the hot tail say, and
    it costs what a start costs, twice per pass at most.
    """
    log = TenantLog(medium, read_only=True)
    try:
        for _ in log.recover()[1]:
            pass
        return tuple((e.start, e.compacted) for e in log.manifest())
    except FileNotFoundError:
        return _MOVING
    except WalCorrupted:
        return None
    finally:
        log.close()


def _verify_pass(medium: Medium, config: Config | None) -> VerifyReport:
    """One full read under a read-only store: the report, or what refused it."""
    # Fresh checks for each pass: a check is stateful (see open_tenant_store),
    # and a pass that failed half way has fed them. Options were asking for a
    # config per pass (a factory in the signature, for what a copy does) or
    # copying the given one's checks, unused until here (this).
    checks = copy.deepcopy(config.checks) if config is not None else ()
    log = TenantLog(medium, full_read=True, read_only=True)
    try:
        TimeSeriesStore(log, checks, read_only=True)
        starts = log.replay_starts()
        return VerifyReport(
            len(starts), starts[0], log.replayed_to(), sections_restored=config is not None
        )
    except MalformedState as error:
        # As the composition root reports it (_open): damage in a snapshot.
        raise WalCorrupted(f"snapshot: {error}") from error
    finally:
        log.close()


__all__ = [
    "LogNotCreated",
    "Notifier",
    "TimeSeriesStore",
    "VerifyReport",
    "open_memory_store",
    "open_tenant_store",
    "verify_log",
]
