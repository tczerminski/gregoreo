"""Stores on real files, for tests: the composition root over a `DiskMedium`.

Every test that runs on files runs on the one write path, `LogWriter` over a
`DiskMedium` in the test's directory (ADR 0039).
"""

import copy
import itertools
import os
import weakref
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, ClassVar, TypeIs, override

from gregoreo import ingest
from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    Projection,
    Recorded,
    RetentionForced,
    ScrapersConfigApplied,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.base import DecidingProjection
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_codec import decode_audit_record, decode_write
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import Encoded
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.open_log import OpenLog
from gregoreo.facts.infrastructure.segments import RetainedSegments, base_of, segment_name
from gregoreo.ingest.application import TimeSeriesStore, config
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.ports import EventLog, Log, ReadableLog, Segment
from gregoreo.ingest.application.store import Quarantine
from gregoreo.ingest.infrastructure.compaction import Compaction
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.delivering import Receiver, delivering

if TYPE_CHECKING:
    from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

# The log each store a test opened was built over. The store keeps its log
# private: it is the port the composition root injected, and a public way
# back to it would hand the writer's log (append, roll, delete) to every
# holder of a store. A test that built the log keeps it instead, here, and
# reads it with `log_of`. Weak keys, so a store a test let go takes its log
# with it.
_LOGS: weakref.WeakKeyDictionary[TimeSeriesStore, Log] = weakref.WeakKeyDictionary()
# And the medium that log is on, for a test that reads a segment's file by its
# name, as the builder's child does (`compact_inline`): the log keeps it private.
_MEDIA: weakref.WeakKeyDictionary[TimeSeriesStore, Medium] = weakref.WeakKeyDictionary()


def locked_reader(
    *, full_read: bool = False, keeps_segs: bool = False
) -> Callable[[Medium, OpenLog | None], LogReader]:
    """What a `LogWriter` makes its readers with (`new_reader`), in a mode of a
    test's: an oracle's, which reads every retained segment (`full_read`), or that
    of a reference that keeps every `.seg` (`keeps_segs`). Locked, as a writer's
    reader always is."""
    return partial(LogReader, full_read=full_read, locked=True, keeps_segs=keeps_segs)


def with_log(store: TimeSeriesStore, log: Log, medium: Medium | None = None) -> TimeSeriesStore:
    """`store`, which a test built over `log`: `log_of(store)` is `log` from now on,
    and `medium_of(store)` the `medium` the test gave that log, if it says so."""
    _LOGS[store] = log
    if medium is not None:
        _MEDIA[store] = medium
    return store


def log_of(store: TimeSeriesStore) -> Log:
    """The log `store` was built over, by a test opener of this module or a
    test that built it itself (`with_log`)."""
    assert store in _LOGS, "a store not opened by a test opener (tests/stores.py)"
    return _LOGS[store]


def medium_of(store: TimeSeriesStore) -> Medium:
    """The medium `store`'s log is on, by an opener that told `with_log`."""
    assert store in _MEDIA, "a store whose opener did not say its medium (with_log)"
    return _MEDIA[store]


@dataclass(frozen=True)
class Given:
    """What a test gives an opener. A store has no check of anybody's making: it runs those that
    its log defines, and builds a check for each life of one, through `check_of`. A test may
    still hand its checks over as objects: `leave_in_force` reports their definitions."""

    projections: tuple[Projection, ...]
    definitions: dict[str, bytes]
    check_of: Callable[[bytes], Check]

    @classmethod
    def of(
        cls, given: Iterable[Projection], check_of: Callable[[bytes], Check] = check_of
    ) -> Given:
        """`given` is checks and plain projections, in any order. A check handed over is
        the one its first life is, so the test sees what the store feeds it. A life after
        that has a copy, taken before the first began. What was not handed over is built by
        `check_of`: a double that has several lives, or that a definition in the log needs
        and the test does not give, is made there."""
        checks = [one for one in given if isinstance(one, Check)]
        names = [check.name for check in checks]
        assert len(set(names)) == len(names), f"two checks of one name: {names}"
        definitions = {check.name: canonical(check) for check in checks}
        first = {canonical(check): check for check in checks}
        # Of a plain check none: `check_of` makes its equal, and a test may hand over many.
        doubles = {
            canonical(check): copy.deepcopy(check) for check in checks if type(check) is not Check
        }

        def build(definition: bytes) -> Check:
            if (check := first.pop(definition, None)) is not None:
                return check
            if (double := doubles.get(definition)) is not None:
                return copy.deepcopy(double)
            return check_of(definition)

        plain = tuple(one for one in given if not isinstance(one, Check))
        return cls(plain, definitions, build)


@dataclass(frozen=True)
class Config:
    """A shard's settings as its config gives them, and the checks a test wants in force there,
    which no config has: `open_store` and the openers below report them (`leave_in_force`)."""

    retention: Retention
    segment_size: int
    checks: tuple[Check, ...] = ()
    scrapers: ScrapersConfig | None = None

    @property
    def settings(self) -> config.Config:
        return config.Config(self.retention, self.segment_size, self.scrapers)


def report_what_differs(
    held: Mapping[str, tuple[int, bytes]],
    wanted: Mapping[str, bytes],
    read_up_to: int,
    report: Callable[[int, Sequence[Bundle.Report]], Sequence[int | BundleRefusal]],
) -> None:
    """What leaves the definitions `wanted` in force, by name, where `held` are: the removals by
    name, then the definitions by name, in one bundle or in as many as it takes for each to fit
    a record. `held` gives of each its LSN and its bytes. Of what is so already nothing is
    reported. `report` is given READ_UP_TO and the reports of a bundle, and says what is
    answered. The client has read up to `read_up_to`, and knows what its own bundles wrote."""
    reports = [
        Bundle.Report(Bundle.FactKind.CHECK_REMOVED, held[name][0], name.encode())
        for name in sorted(held.keys() - wanted.keys())
    ]
    for name in sorted(wanted):
        lsn, definition = held.get(name, (0, None))
        if definition != wanted[name]:
            reports.append(Bundle.Report(Bundle.FactKind.CHECK_DEFINED, lsn, wanted[name]))
    while reports:
        # No more than a frame of the port holds, with room to spare.
        sizes = itertools.accumulate(len(one.content) + 32 for one in reports)
        size = sum(1 for _ in itertools.takewhile(lambda total: total <= 200_000, sizes))
        answer = report(read_up_to, reports[:size])
        match answer:
            case (BundleRefusal(place, RefusalCode.TOO_LARGE),) if place > 1:
                size = place - 1  # as many as one record holds
                answer = report(read_up_to, reports[:size])
        lsns = [one for one in answer if not isinstance(one, BundleRefusal)]
        assert len(lsns) == size, answer
        read_up_to = max(read_up_to, *lsns)
        del reports[:size]


def leave_in_force(store: TimeSeriesStore, definitions: Mapping[str, bytes]) -> TimeSeriesStore:
    """`store` with these definitions in force, by name, and no others.

    The tests' own tool: no start does this, as a start runs what its log says and writes
    nothing about a check. It is a client that has read the whole audit and reports what
    differs (`report_what_differs`). Each check judges from its bundle on, so a test that wants
    a check to see a sample gives the check first."""

    def report(read_up_to: int, reports: Sequence[Bundle.Report]) -> Sequence[int | BundleRefusal]:
        return store.report_bundle(Bundle(store.log_id, read_up_to, tuple(reports)))

    held = {one.event.check: (one.lsn, one.event.definition) for one in store.defined()}
    if held or definitions:
        read_up_to = max((entry.lsn for entry in store.audit()), default=0)
        report_what_differs(held, definitions, read_up_to, report)
    return store


def _reported(store: TimeSeriesStore, given: Given) -> TimeSeriesStore:
    """`store`, which no caller has yet, with the checks given: closed if that fails."""
    try:
        return leave_in_force(store, given.definitions)
    except BaseException:
        store.close()
        raise


def open_store(
    medium: Medium,
    config: Config,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """`ingest.open_store`, then the config's checks in force."""
    store = ingest.open_store(medium, config.settings, clock, projections=projections)
    return _reported(store, Given.of(config.checks))


def open_memory_store(
    medium: MemoryMedium,
    projections: Iterable[Projection] = (),
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    scrapers: ScrapersConfig | None = None,
    check_of: Callable[[bytes], Check] = check_of,
) -> TimeSeriesStore:
    """`ingest.open_memory_store`, with checks handed over as objects (`Given`)."""
    given = Given.of(list(projections), check_of)
    store = ingest.open_memory_store(
        medium,
        given.projections,
        clock,
        segment_size=segment_size,
        retention=retention,
        scrapers=scrapers,
        check_of=given.check_of,
    )
    return _reported(store, given)


def store_over[Encoded](
    log: EventLog[Encoded] | ReadableLog,
    projections: Iterable[Projection] = (),
    clock: Callable[[], int] | None = None,
    *,
    retention: Retention | None = None,
    scrapers: ScrapersConfig | None = None,
    check_of: Callable[[bytes], Check] = check_of,
) -> TimeSeriesStore:
    """A `TimeSeriesStore` over a log the test made, with checks handed over as objects
    (`Given`): what is raised comes as it is, and the log stays open. Over a log that takes no
    writes nothing is reported: the store runs the checks of its log."""
    given = Given.of(list(projections), check_of)
    build = TimeSeriesStore if clock is None else partial(TimeSeriesStore, clock=clock)
    store = build(
        log,
        given.projections,
        retention=retention,
        scrapers=scrapers,
        check_of=given.check_of,
    )
    return leave_in_force(store, given.definitions) if isinstance(log, EventLog) else store


def open_store_over(
    log: LogWriter,
    projections: Iterable[Projection],
    clock: Callable[[], int] | None,
    *,
    retention: Retention | None = None,
    scrapers: ScrapersConfig | None = None,
    check_of: Callable[[bytes], Check] = check_of,
) -> TimeSeriesStore:
    """`ingest.open_store_over`, with checks handed over as objects (`Given`)."""
    given = Given.of(list(projections), check_of)
    store = ingest.open_store_over(
        log,
        given.projections,
        clock,
        retention=retention,
        scrapers=scrapers,
        check_of=given.check_of,
    )
    return _reported(store, given)


def open_test_store(
    medium: Medium,
    projections: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    scrapers: ScrapersConfig | None = None,
    check_of: Callable[[bytes], Check] = check_of,
) -> TimeSeriesStore:
    """`open_memory_store`'s store, on any medium, with its log kept: `log_of`.

    Built by the composition root's own builder, over a log made here: for
    the tests that read the store's log. Options were a public
    `TimeSeriesStore.log` (one line, but every holder of a store could then
    append to, roll or delete from its log) or this.
    """
    log = LogWriter(medium, segment_size)
    store = delivering(
        open_store_over(
            log, projections, clock, retention=retention, scrapers=scrapers, check_of=check_of
        ),
        receiver,
        clock,
    )
    return with_log(store, log, medium)


def open_test_configured_store(
    medium: Medium,
    config: Config,
    receiver: Receiver,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """`open_store`'s store, built by `open_test_store` with the config's
    settings, so its log is kept: `log_of`."""
    return open_test_store(
        medium,
        [*config.checks, *projections],
        receiver,
        clock,
        segment_size=config.segment_size,
        retention=config.retention,
        scrapers=config.scrapers,
    )


def open_disk_store(
    directory: str | os.PathLike[str],
    projections: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    scrapers: ScrapersConfig | None = None,
    check_of: Callable[[bytes], Check] = check_of,
) -> TimeSeriesStore:
    """A store on `directory` (made if missing), its settings given one by one.

    The tests' opener (`open_test_store`, the root's builder as a test
    builds it). One by one, not as the `Config` that `open_store` takes, for
    the reason `open_memory_store` takes them so: a `Config` always has a
    retention, and these tests need none.

    The store owns its `DiskMedium` here, unlike in production: closing the
    store releases the directory, so a test reopens the same path the way a
    new process would. Options were every test opening and closing the
    medium itself (a `with` more at each of ~100 call sites) or this.
    """
    os.makedirs(directory, exist_ok=True)
    medium = DiskMedium(directory, base_of)
    try:
        store = open_test_store(
            medium,
            projections,
            receiver,
            clock,
            segment_size=segment_size,
            retention=retention,
            scrapers=scrapers,
            check_of=check_of,
        )
    except BaseException:
        medium.close()
        raise
    close = store.close

    def closing() -> None:
        try:
            close()
        finally:
            medium.close()

    vars(store)["close"] = closing
    return store


def disk_events(directory: str | os.PathLike[str]) -> list[Recorded[DomainEvent]]:
    """Every event the log in `directory` recovers, read as a new process would.

    Not read only: recovery is not finished, so nothing is cut, deleted or
    repaired, but LogWriter.recover() opens every file it needs, and opening
    creates a missing one (an empty directory gets a first catalog
    generation, `audit.log` and `wal/` with a first segment), and syncs
    each writable file it read whole. Point it at a copy if the directory must stay as
    it is.
    """
    with DiskMedium(directory, base_of) as medium:
        return _events(medium)


def memory_events(medium: MemoryMedium) -> list[Recorded[DomainEvent]]:
    """Every event a restart of `medium` recovers (`medium` dies, as in a crash)."""
    return _events(medium.crash())


def append_reported[E: (CheckDefined, CheckRemoved)](log: Log, fact: E, *cited: int) -> Recorded[E]:
    """Write a check's definition or removal, with the LSN it cites if any, in a record of
    its own."""
    [entry] = log.append_bundle([(fact, cited)], fact.at)
    assert holds(entry, type(fact))
    return entry


def spy[**P, R](real: Callable[P, R], note: Callable[P, object]) -> Callable[P, R]:
    """`real`, telling `note` of each call first (with the same arguments)."""

    def spied(*args: P.args, **kwargs: P.kwargs) -> R:
        note(*args, **kwargs)
        return real(*args, **kwargs)

    return spied


def whole_records(m: MemoryMedium, name: str) -> list[tuple[int, int, bytes]]:
    """A memory file's records, (lsn, type, payload), asserting none is torn."""
    entries = m.content(name)
    whole = [e for e in entries if isinstance(e, tuple)]
    assert len(whole) == len(entries), f"{name} has a torn record"
    return whole


def quarantined_check(quarantine: Quarantine) -> DecidingProjection:
    """A quarantine's projection, asserting it is a check (it has an identity)."""
    assert isinstance(quarantine.projection, DecidingProjection), quarantine.projection
    return quarantine.projection


def written(store: TimeSeriesStore, labels: Mapping[str, str], timestamp: int, value: float) -> int:
    """`store.append`'s LSN for a sample the test knows is new: None is only
    an exact duplicate's answer."""
    lsn = store.append(labels, timestamp, value)
    assert lsn is not None, "a duplicate"
    return lsn


def writer_of(store: TimeSeriesStore) -> LogWriter:
    """The store's log as the LogWriter it is, or the one inside a FullReplay,
    for what only that log has (its segments' names)."""
    log = log_of(store)
    log = log.log if isinstance(log, FullReplay) else log
    assert isinstance(log, LogWriter)
    return log


def holds[E: DomainEvent](entry: Recorded, kind: type[E]) -> TypeIs[Recorded[E]]:
    """Whether the entry's event is a `kind`: `isinstance(entry.event, kind)`,
    said of the entry, so a test keeping the entry (its LSN, its cause) knows
    its event's type too."""
    return isinstance(entry.event, kind)


def _events(medium: DiskMedium | MemoryMedium) -> list[Recorded[DomainEvent]]:
    # The full read: every retained event, not the hot tail a local start
    # replays.
    log = LogWriter(medium, new_reader=locked_reader(full_read=True))
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def events_from(log: Log, lsn: int = 0) -> Generator[Recorded[DomainEvent]]:
    """Every retained event at or after `lsn`, as the log replays its whole
    retained history (`replay(0)`): the catalog's definitions and drops of
    deleted segments, then every segment's events."""
    return (r for r in log.replay(0) if r.lsn >= lsn)


def definitions(store: TimeSeriesStore) -> list[SeriesDefined]:
    """The series the retained log defines, in order of definition, dropped ones included."""
    return [r.event for r in log_of(store).replay(0) if isinstance(r.event, SeriesDefined)]


def audit_writes(directory: str | os.PathLike[str]) -> dict[int, list[AuditEntry]]:
    """audit.log in `directory` read back write by write: each write's entries,
    in order, by the offset of its first record. Through the record framing
    and the entry codec only, not through a reader of the view's (no
    follower, no scanner), so a position the view gives can be checked
    against the file itself."""
    writes: dict[int, list[AuditEntry]] = {}
    start, parts = None, []
    with DiskMedium(directory, read_only=True) as medium:
        file = medium.open(AUDIT)
        try:
            for offset, _, payload in file.follow(0):
                if offset == 0:
                    continue  # the header
                more, part = decode_audit_record(payload)
                start = offset if start is None else start
                parts.append(part)
                if not more:
                    writes[start] = decode_write(b"".join(parts))
                    start, parts = None, []
        finally:
            file.close()
    return writes


def log_bytes(directory: str | os.PathLike[str]) -> int:
    """The bytes of every file under `directory`: what a write that wrote nothing leaves as is."""
    return sum(
        os.path.getsize(os.path.join(root, name))
        for root, _, names in os.walk(directory)
        for name in names
    )


def fd_path(fd: int) -> str:
    """The path of an open file, as the kernel has it (/proc/self/fd).

    For tests that count syncs per file: the segment, the catalog and the
    audit each sync their own appends.
    """
    return os.readlink(f"/proc/self/fd/{fd}")


# --- segment compaction: a reference log that never compacts --------------------
#
# docs/adr/0040 ("Hot tails agree across stores only where their segment
# boundaries do"): the reference store takes the same compaction calls and gets
# the same SegmentCompacted facts at the same LSNs, but its log keeps every
# segment as WAL. Why the facts too, and not a reference that simply never
# compacts: a fact takes space in the active segment, so a log without them
# rolls at other samples, its hot tail starts elsewhere, and a restart
# replays other samples (docs/gotchas.md, "Where the hot tail starts depends on
# where segments rolled"). With the facts, both logs hold the same records at
# the same LSNs, and only the form of the older segments differs: exactly what
# compaction is claimed not to change.


class KeepingLog(LogWriter):
    """A LogWriter that commits compactions without ever writing a `.col` to its medium.

    Its two seams (docs/adr/0070) make it: the job it opens is a `KeepsTheSeg`,
    so the records are checked, hashed, counted and sealed by the code that
    compacts, the fact is checked and appended by it too, and the manifest says
    `.col` and its size as the subject's does; and its reader is told
    (`keeps_segs`) that the `.seg` a fact names holds the segment when no `.col`
    is beside it.

    `size()` counts each compacted segment at the size its `.col` would
    have, as the manifest says it, so a disk limit (Retention.max_disk_bytes)
    forces the same deletions as on the log that compacts: a RetentionForced
    is a fact, and the twin must write the same ones. Options were running the
    twin without a disk limit (then it keeps segments the subject deleted, and
    their facts and audits part) or this. An open job's partial `.col` is not
    counted, though the compacting log's medium holds it: twins with a disk
    limit (the time-lapse) compact whole between batches (compact_inline), so
    retention never measures one; the machines, which leave jobs open across
    batches, set no limit.
    """

    class KeepsTheSeg(Compaction):
        """A job that builds segment `start`'s `.col` as any does, but on a medium of
        its own, which goes with the job, and that leaves the segment held by its
        `.seg`."""

        def __init__(self, _medium: Medium, start: int) -> None:
            super().__init__(MemoryMedium(), start)

        @override
        def retire(self, segments: RetainedSegments) -> None:
            self.close()

    def __init__(self, medium: Medium, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("new_reader", locked_reader(keeps_segs=True))
        super().__init__(medium, *args, **kwargs, new_compaction=KeepingLog.KeepsTheSeg)
        self._files = medium

    @override
    def size(self) -> int:
        return super().size() + sum(
            entry.size - self._files.size(segment_name(entry.start))
            for entry in self.manifest()
            if entry.compacted
        )


class FullReplay:
    """A log whose recovery ignores the snapshot: the store replays everything,
    into every check too. A LogWriter reading every retained segment
    (its reader's `full_read`) inside, behind the store's port (EventLog).

    Since a restart takes from the log only the hot tail (docs/adr/0040, "The hot
    tail"), a store that replays everything would still take a check's older samples
    from its section of a snapshot, and no longer be the reference a restart from a
    snapshot is held to: that section is what the reference has to check. So this log says its hot tail is the whole log. Options
    were that, or each equivalence test comparing only checks whose memory fits
    in the hot tail (weaker: a snapshot section that dropped old memory would
    pass). The rule itself is tested against the real log
    (tests/test_store_checks.py) and in the subject of every equivalence.

    The port, not a subclass of LogWriter: recovering with no snapshot is
    what the port allows ("None if the log keeps none") and what makes the
    store replay everything, while a LogWriter always has one. A subclass
    returning None would break its base's contract. `Log` is the LogWriter
    inside, built with this one's arguments: a subclass sets its own (the
    equivalence machines' Reference keeps compactions as `.seg`).
    """

    Log: ClassVar[type[LogWriter]] = LogWriter
    # Whether that log keeps every `.seg`, which its reader must be told.
    keeps_segs: ClassVar[bool] = False

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # The whole log, read and replayed: a local start would replay the
        # hot tail alone, from its snapshot, which this log hides.
        reader = locked_reader(full_read=True, keeps_segs=self.keeps_segs)
        self.log = self.Log(*args, **kwargs, new_reader=reader)

    def recover(self) -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]:
        _, events = self.log.recover()
        return None, events

    def hot_tail_start(self) -> int:
        return 0

    # The rest of the port: the log inside's, as they are.

    def encode(self, events: Sequence[DomainEvent]) -> Encoded:
        return self.log.encode(events)

    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
        return self.log.append_encoded(batch)

    def check_fits(self, event: Delivered | DeliveryFailed) -> None:
        self.log.check_fits(event)

    def append[
        E: (
            Delivered,
            RetentionForced,
            SeriesDropped,
            ScrapersConfigApplied,
            CheckQuarantined,
            DeliveryFailed,
            DeliveryRestored,
            SegmentCompacted,
        )
    ](self, event: E) -> list[Recorded[E]]:
        return self.log.append(event)

    def end(self) -> int:
        return self.log.end()

    def fits(
        self, facts: Sequence[tuple[CheckDefined | CheckRemoved, tuple[int, ...]]]
    ) -> int | None:
        return self.log.fits(facts)

    def append_bundle(
        self, facts: Sequence[tuple[CheckDefined | CheckRemoved, tuple[int, ...]]], at: int
    ) -> list[Recorded[CheckDefined | CheckRemoved]]:
        return self.log.append_bundle(facts, at)

    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        return self.log.roll(snapshot)

    def finish_recovery(self) -> None:
        self.log.finish_recovery()

    def first_snapshot(self) -> Snapshot | None:
        return self.log.first_snapshot()

    def replay_starts(self) -> list[int]:
        return self.log.replay_starts()

    def replay(self, start: int) -> Generator[Recorded[DomainEvent]]:
        return self.log.replay(start)

    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        return self.log.read_series(series_ids, start_ts, end_ts)

    def next_series_id(self) -> int:
        return self.log.next_series_id()

    def close(self) -> None:
        self.log.close()

    def audit(self, entries: Sequence[Audited]) -> None:
        self.log.audit(entries)

    def audited_to(self) -> int | None:
        return self.log.audited_to()

    def read_audit(self) -> Iterator[AuditEntry]:
        return self.log.read_audit()

    def segments(self) -> Sequence[Segment]:
        return self.log.segments()

    def manifest(self) -> tuple[ManifestEntry, ...]:
        return self.log.manifest()

    def delete_segment(self, start: int) -> None:
        self.log.delete_segment(start)

    def size(self) -> int:
        return self.log.size()

    def compact_catalog(self, next_series_id: int) -> bool:
        return self.log.compact_catalog(next_series_id)

    @property
    def log_id(self) -> bytes:
        return self.log.log_id

    def compactable(self) -> int | None:
        return self.log.compactable()

    def begin_compaction(self, start: int) -> None:
        self.log.begin_compaction(start)

    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        self.log.write_compaction(records)

    def seal_compaction(self) -> tuple[bytes, int]:
        return self.log.seal_compaction()

    def retire_segment(self, start: int) -> None:
        self.log.retire_segment(start)

    def abort_compaction(self) -> None:
        self.log.abort_compaction()


def forget(log: LogWriter, start: int, reason: str = "ttl") -> RetentionForced:
    """The fact retention writes before it deletes the oldest closed segment `start`
    (the retention pass of TimeSeriesStore.roll_and_retain): the log refuses the delete
    without it."""
    end = next(s.end for s in log.segments() if s.start == start)
    fact = RetentionForced(start, end, reason, 0)
    log.append(fact)
    return fact


def delete_oldest(log: LogWriter) -> None:
    """Retention's deletion of the oldest closed segment, through the log alone:
    its fact, then the delete."""
    start = log.segments()[0].start
    forget(log, start)
    log.delete_segment(start)


def read_segment(medium: Medium, start: int) -> list[tuple[int, int, bytes]]:
    """A closed `.seg`'s records, read by name as the builder's child reads them."""
    file = medium.open(segment_name(start), start)
    try:
        return list(file.recover(strict=True))
    finally:
        file.close()


def compact_inline(store: TimeSeriesStore, start: int | None = None, slices: int = 3) -> int | None:
    """Compact one segment through the store's protocol, built in this process; its
    start, or None if nothing is compactable.

    What the Compactor's child process does (compactor.py), without one: read
    the closed `.seg` by name, `compacted.build` it, then drive the store's
    begin, `slices` writes and commit, as the serve loop does between
    batches. `start`: which segment (by default the store's compactable
    one); a reference log that ignores deletes (tests/test_retention.py's
    KeepAll) is told the subject's. Each step must succeed: a test that
    wants a cancelled one drives the steps itself.
    """
    start = store.compactable() if start is None else start
    if start is None:
        return None
    log = writer_of(store)  # the one log with segments to compact
    built = compacted.build(log.log_id, start, read_segment(medium_of(store), start))
    assert store.compaction_begin(start)
    n = len(built.records)
    for i in range(slices):
        assert store.compaction_write(start, built.records[n * i // slices : n * (i + 1) // slices])
    assert store.compaction_commit(start, built.physical_hash)
    return start


def open_keeping_store(
    medium: MemoryMedium,
    config: Config,
    receiver: Receiver,
    clock: Callable[[], int],
    log_id: bytes,
) -> TimeSeriesStore:
    """`open_store`'s store, on a KeepingLog: the never-compacting twin.

    `log_id`: the subject's (`store.log_id`), for a new log. A `.col`'s
    header carries its log's id, so the physical hash in each
    SegmentCompacted does too: twins with ids of their own would write
    facts, and audits, that differ in that hash alone. Options were
    comparing the facts without their hashes (blind to a fact naming
    another file) or this.
    """
    log = KeepingLog(medium, config.segment_size, new_log_id=lambda: log_id)
    try:
        store = delivering(
            store_over(
                log,
                config.checks,
                clock,
                retention=config.retention,
                scrapers=config.scrapers,
            ),
            receiver,
            clock,
        )
    except BaseException:
        log.close()
        raise
    return with_log(store, log, medium)


# --- local recovery: the full read kept as the oracle ---------------------------------


def copied(m: MemoryMedium) -> MemoryMedium:
    """What a restart of `m` would see, as `crash()` copies it, but `m` stays alive.

    For a twin opened beside the live store at the same moment: the local
    start and its full-read oracle each on a copy of their own, since a
    start repairs its medium (finish_recovery) and the live store goes on.
    """
    after = MemoryMedium()
    for name in m.names():
        after.replace(name, m.content(name), base_of(name))
    return after


def open_full_read_store(
    medium: Medium,
    config: Config,
    receiver: Receiver,
    clock: Callable[[], int],
    log_id: bytes,
) -> TimeSeriesStore:
    """`open_store`'s store on a full-read LogWriter: the local start's oracle.

    The twin of `open_keeping_store`: the same settings, on a `LogWriter` whose
    reader has `full_read=True`, which reads every retained segment, checks the chain
    from the oldest, and replays the store from there (docs/adr/0042,
    "Two modes, one recovery: `full_read`"). Built by the root's builder, so
    the two starts are compared by exception type too. `log_id`: for a new
    log, as for `open_keeping_store`.
    """
    log = LogWriter(
        medium,
        config.segment_size,
        new_log_id=lambda: log_id,
        new_reader=locked_reader(full_read=True),
    )
    store = delivering(
        open_store_over(
            log, config.checks, clock, retention=config.retention, scrapers=config.scrapers
        ),
        receiver,
        clock,
    )
    return with_log(store, log, medium)


def forge_snapshots(log: LogWriter, change: Callable[[Snapshot], Snapshot]) -> None:
    """Every snapshot `log` takes at a roll from now on, the store's own passed
    through `change`: a segment beginning with a snapshot the store never
    makes. The log's `roll` is wrapped, since it is where the store hands
    its snapshot over."""
    roll = log.roll
    vars(log)["roll"] = lambda snapshot: roll(lambda lsn: change(snapshot(lsn)))


def after_each_roll(log: LogWriter, act: Callable[[], None]) -> None:
    """`act()` inside the writer right after each roll of `log`, before the
    store's retention pass that follows it: the log's `roll` wrapped."""
    roll = log.roll

    def rolled(snapshot: Callable[[int], Snapshot]) -> bool:
        done = roll(snapshot)
        if done:
            act()
        return done

    vars(log)["roll"] = rolled


def before_each_delete(log: LogWriter, act: Callable[[], None]) -> None:
    """`act()` right before each segment `log` deletes: after the deletion's
    fact is durable, before its file goes (`delete_segment` wrapped)."""
    delete = log.delete_segment

    def deleting(start: int) -> None:
        act()
        delete(start)

    vars(log)["delete_segment"] = deleting
