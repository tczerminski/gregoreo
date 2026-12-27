from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from functools import partial

from gregoreo.facts.domain import Projection
from gregoreo.facts.domain.checks import Check, MalformedState, canonical, check_of
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.domain.entities import IllegalFact
from gregoreo.ingest.infrastructure.log_writer import LogWriter


def open_store(
    medium: Medium,
    config: Config,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """The composition root: a shard's store over a medium, recovered on construction.

    `LogWriter` over `medium` (a `DiskMedium` in production, docs/adr/0039):
    segments of `config.segment_size`, the series catalog, a snapshot at each
    segment's start and the audit log (docs/adr/0025, 0027, 0031).
    `config.retention` is the TTL and disk limit (docs/adr/0029), `config.scrapers`
    the scrapers' config (docs/adr/0034). `projections` are plain ones.

    Of `config.checks` the store gets the definitions, not the objects: it removes
    and defines by facts what differs from those in force as it opens
    (docs/adr/0086), and runs a check of its own for each definition in the log
    (docs/adr/0089). So a `Config` may be opened again. ValueError, with nothing
    written, for two checks of one name. A new `segment_size` takes effect at the
    next roll (a segment is closed by the size the running log has, never resized).

    The store does not own `medium`: closing the store closes the log's
    files, and whoever opened the medium closes it (a `DiskMedium` releases
    its directory lock then), typically `with DiskMedium(...) as medium,
    open_store(medium, ...) as store:`. Options were the store taking
    ownership, with a flag (then the `Medium` port needs a `close` that
    `MemoryMedium` doesn't have, and every caller must know which way the
    flag points), or this: one rule, the opener closes, as for any file.
    """
    # By name below, so a second one of a name would be lost unseen. `load_config` refuses it
    # with the file's name; a `Config` made in code comes here.
    names = Counter(check.name for check in config.checks)
    if duplicates := sorted(name for name, times in names.items() if times > 1):
        raise ValueError(f"duplicate check names: {', '.join(duplicates)}")
    return open_store_over(
        LogWriter(medium, config.segment_size),
        projections,
        clock,
        retention=config.retention,
        scrapers=config.scrapers,
        definitions={check.name: canonical(check) for check in config.checks},
        check_of=check_of,
    )


def open_memory_store(
    medium: MemoryMedium,
    projections: Iterable[Projection] = (),
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    scrapers: ScrapersConfig | None = None,
    definitions: Mapping[str, bytes] | None = None,
    check_of: Callable[[bytes], Check] = check_of,
) -> TimeSeriesStore:
    """`open_store` over a memory medium, with each setting its own argument.

    For tests and the model (docs/adr/0023): the same builder as
    `open_store` (`open_store_over`), so the two roots can't drift
    apart, but no `Config`, because the tests that use it need what a
    config can't say: no retention at all (`retention` None keeps
    everything and refuses no sample for its age), the definitions left as the
    log says (`definitions` None), a check that is a double (`check_of`). `projections`
    are stateful: give each store its own. Closing the store writes nothing, so
    leaving a `with` block after a simulated crash only closes handles.
    `scrapers`: the shard's scrapers' config (docs/adr/0034); with None, the
    default, every sample passes as it is.

    A test seam of the crash model (ADR 0023, ADR 0024): nothing in gregoreo
    calls it. Tests that need only the store open it with this, some crash
    sweeps among them; most store tests use the tests' own openers
    (tests/stores.py), which also keep the store's log for the test to read.
    """
    return open_store_over(
        LogWriter(medium, segment_size),
        projections,
        clock,
        retention=retention,
        scrapers=scrapers,
        definitions=definitions,
        check_of=check_of,
    )


def open_store_over(
    log: LogWriter,
    projections: Iterable[Projection],
    clock: Callable[[], int] | None,
    *,
    retention: Retention | None,
    scrapers: ScrapersConfig | None,
    definitions: Mapping[str, bytes] | None,
    check_of: Callable[[bytes], Check],
) -> TimeSeriesStore:
    """The builder behind both roots: a store over a log already made.

    It closes `log` when it fails; the store it returns closes it afterwards.
    `log` is the writing log's own type, not the store's port: there, a log
    that lost one of `EventLog`'s methods would still pass as a `ReadableLog`,
    and the store would silently take no writes. Here it is a type error.
    No setting has a default, so a root that forgets one is a type error,
    not a store without retention or a scrapers' config.

    Public for tests that make the log themselves, to read it beside the
    store or to open it over real files, and want the store built as the
    roots build it: `open_test_store` and `open_full_read_store`
    (tests/stores.py) and the system-call sweep (tests/test_disk_crashes.py).
    Other tests construct a `TimeSeriesStore` over their log directly.
    Options were a public `TimeSeriesStore.log` (every holder of a store
    could then append to its log), a copy of this builder in the tests (it
    can drift from this one unseen), or this (docs/adr/0070).
    """
    try:
        store = partial(
            TimeSeriesStore,
            log,
            projections,
            retention=retention,
            scrapers=scrapers,
            definitions=definitions,
            check_of=check_of,
        )
        return store() if clock is None else store(clock=clock)
    except MalformedState as error:
        log.close()
        # A check's section in the snapshot is not what a check writes, or
        # the snapshot names a series the log never defined: the snapshot is
        # damaged, which is corruption like any bad record. The
        # check decodes its own section (the codec can't, it doesn't know a
        # check's state), in the application layer, which doesn't know about
        # the log's errors. Options were the store importing WALCorrupted
        # (the application depending on infrastructure) or translating here,
        # where both layers meet (this).
        raise WALCorrupted(f"snapshot: {error}") from error
    except IllegalFact as error:
        # A definition or a removal that the log's own facts contradict, found as the
        # store replays them: translated here for the same reason.
        log.close()
        raise WALCorrupted(str(error)) from error
    except BaseException:
        log.close()
        raise


__all__ = [
    "TimeSeriesStore",
    "open_memory_store",
    "open_store",
    "open_store_over",
]
