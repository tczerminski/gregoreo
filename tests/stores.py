"""Stores on real files, for tests: the composition root over a `DiskMedium`.

The single-file log (`open_store`) is gone; every test that ran on a file
now runs on the one write path, `TenantLog` over a `DiskMedium` in the
test's directory.
"""

import os
import weakref
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping, Sequence
from typing import Any, ClassVar, TypeIs, override

from gregoreo.facts.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    HAConfigApplied,
    Projection,
    Recorded,
    RetentionForced,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import DecidingProjection, MalformedState
from gregoreo.facts.domain.ha import HAConfig
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_codec import decode_audit_record, decode_write
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import Encoded, RecordType, hash_record
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import (
    ColFound,
    TenantLog,
    base_of,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application import Notifier, TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.store import Log, Quarantine, Segment

# The log each store a test opened was built over. The store keeps its log
# private: it is the port the composition root injected, and a public way
# back to it would hand the writer's log (append, roll, delete) to every
# holder of a store. A test that built the log keeps it instead, here, and
# reads it with `log_of`. Weak keys, so a store a test let go takes its log
# with it.
_LOGS: weakref.WeakKeyDictionary[TimeSeriesStore, Log] = weakref.WeakKeyDictionary()


def with_log(store: TimeSeriesStore, log: Log) -> TimeSeriesStore:
    """`store`, which a test built over `log`: `log_of(store)` is `log` from now on."""
    _LOGS[store] = log
    return store


def log_of(store: TimeSeriesStore) -> Log:
    """The log `store` was built over, by a test opener of this module or a
    test that built it itself (`with_log`)."""
    assert store in _LOGS, "a store not opened by a test opener (tests/stores.py)"
    return _LOGS[store]


def open_test_store(
    medium: Medium,
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    ha: HAConfig | None = None,
) -> TimeSeriesStore:
    """`open_memory_store`'s store, on any medium, with its log kept: `log_of`.

    The composition root's builder (`gregoreo.ingest`) as a test builds it:
    a TenantLog over `medium`, the store over it, and a snapshot section the
    store refuses reported as WALCorrupted, as the root reports it. For the
    tests that read the store's log; the others open through the root,
    which keeps it covered. Options were a public `TimeSeriesStore.log` (one
    line, but every holder of a store could then append to, roll or delete
    from its log) or this.
    """
    log = TenantLog(medium, segment_size)
    try:
        if clock is None:
            store = TimeSeriesStore(log, projections, notifier, retention=retention, ha=ha)
        else:
            store = TimeSeriesStore(log, projections, notifier, clock, retention=retention, ha=ha)
    except MalformedState as error:
        log.close()
        raise WALCorrupted(f"snapshot: {error}") from error
    except BaseException:
        log.close()
        raise
    return with_log(store, log)


def open_test_tenant_store(
    medium: Medium,
    config: Config,
    notifier: Notifier,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """`open_tenant_store`'s store, built by `open_test_store` with the config's
    settings, so its log is kept: `log_of`."""
    return open_test_store(
        medium,
        [*config.checks, *projections],
        notifier,
        clock,
        segment_size=config.segment_size,
        retention=config.retention,
        ha=config.ha,
    )


def open_disk_store(
    directory: str | os.PathLike[str],
    projections: Iterable[Projection] = (),
    notifier: Notifier | None = None,
    clock: Callable[[], int] | None = None,
    *,
    segment_size: int = 64 << 20,
    retention: Retention | None = None,
    ha: HAConfig | None = None,
) -> TimeSeriesStore:
    """A store on `directory` (made if missing), with the arguments the removed
    `open_store` took (ADR 0039).

    The tests' opener (`open_test_store`, the root's builder as a test
    builds it), with the settings one by one, for the reason
    `open_memory_store` takes them so: a `Config` always has a retention,
    and these tests need none.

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
            notifier,
            clock,
            segment_size=segment_size,
            retention=retention,
            ha=ha,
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
    repaired, but TenantLog.recover() opens every file it needs, and opening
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


def series_checks(store: TimeSeriesStore) -> list[Check]:
    """The store's active checks, asserting each is a Check (its states, its
    snapshot), as every check the tests give a store is."""
    checks = [c for c in store._checks if isinstance(c, Check)]
    assert len(checks) == len(store._checks), store._checks
    return checks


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


def tenant_log(store: TimeSeriesStore) -> TenantLog:
    """The store's log as the TenantLog it is, or the one inside a FullReplay,
    for what only that log has (its medium, its segments' names)."""
    log = log_of(store)
    log = log.log if isinstance(log, FullReplay) else log
    assert isinstance(log, TenantLog)
    return log


def holds[E: DomainEvent](entry: Recorded, kind: type[E]) -> TypeIs[Recorded[E]]:
    """Whether the entry's event is a `kind`: `isinstance(entry.event, kind)`,
    said of the entry, so a test keeping the entry (its LSN, its cause) knows
    its event's type too."""
    return isinstance(entry.event, kind)


def _events(medium: DiskMedium | MemoryMedium) -> list[Recorded[DomainEvent]]:
    # The full read: every retained event, not the hot tail a local start
    # replays.
    log = TenantLog(medium, full_read=True)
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
# rolls at other samples, its hot tail starts elsewhere, and its checks warm up
# from other samples (docs/gotchas.md, "Where the hot tail starts depends on
# where segments rolled"). With the facts, both logs hold the same records at
# the same LSNs, and only the form of the older segments differs: exactly what
# compaction is claimed not to change.


class KeepingLog(TenantLog):
    """A TenantLog that commits compactions without ever writing a `.col`.

    `begin_compaction` takes the same segments (the compactable one) and
    creates no file; `write_compaction` only feeds the physical hash, at the
    offsets the `.col` would have given, and keeps the first record (the
    header, whose chain hash the seal checks); `seal_compaction` is TenantLog's,
    so it returns that hash (and the `.col`'s size) or refuses as it would;
    the SegmentCompacted fact is checked and appended as TenantLog does, so
    the manifest says `.col` and its size as the subject's does;
    `retire_segment` keeps the `.seg`; and recovery (`_resolve_compacted`)
    keeps the `.seg` a fact names, with no `.col` beside it, and checks a
    compacted entry against that `.seg` (`_expected_file`).

    `size()` counts each compacted segment at the size its `.col` would
    have, so a disk limit (Retention.max_disk_bytes) forces the same
    deletions as on the log that compacts: a RetentionForced is a fact,
    and the twin must write the same ones. Options were running the twin
    without a disk limit (then it keeps segments the subject deleted, and
    their facts and audits part) or this. The size is what `compacted.build`
    makes of the `.seg`, built again after a restart (the reference has no
    `.col` to measure): the builder is deterministic within a process. An
    open job's partial `.col` is not counted, though the compacting log's
    medium holds it: twins with a disk limit (the time-lapse) compact whole
    between batches (compact_inline), so retention never measures one; the
    machines, which leave jobs open across batches, set no limit.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # Start -> the bytes its `.col` would take: as the medium counts a
        # record file (HEADER_SIZE plus payload, per record).
        self._col_sizes: dict[int, int] = {}

    @override
    def begin_compaction(self, start: int) -> None:
        self._ready()
        if start != (compactable := self.compactable()):
            raise ValueError(f"segment {start} is not the compactable one ({compactable})")
        # A file no one writes, on a medium of its own: TenantLog's write path
        # is replaced below, and its seal reads only the hash and the end kept
        # here; retire, abort and close, overridden, never touch it.
        unwritten = MemoryMedium().open(f"unwritten-{start}", start)
        self._compaction = TenantLog.Compaction(start, unwritten)
        self._col_sizes[start] = 0

    @override
    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        c = self._open_compaction()
        if c.end is not None or any(t == RecordType.COL_END for t, _ in records[:-1]):
            raise ValueError(f"records after the end of segment {c.start}'s .col")
        for rtype, payload in records:
            offset = self._col_sizes[c.start]
            # The size the `.col` would have, kept where TenantLog keeps it:
            # its seal returns it, and the fact carries it.
            c.size = self._col_sizes[c.start] = offset + HEADER_SIZE + len(payload)
            if c.first is None:  # the header its seal checks, as TenantLog keeps it
                c.first = (offset, rtype, payload)
            if rtype == RecordType.COL_END:
                c.end = payload
            else:
                hash_record(c.hash, offset, rtype, payload)

    @override
    def retire_segment(self, start: int) -> None:
        # TenantLog's checks, then nothing: the `.seg` stays the segment's form.
        c = self._compaction
        if c is None or c.start != start or c.sealed is None:
            raise ValueError(f"no sealed compaction of segment {start}")
        fact = self._facts.get(start)
        if fact is None or fact.physical_hash != c.sealed:
            raise ValueError(f"no durable SegmentCompacted of segment {start} with its .col's hash")
        self._compaction = None

    @override
    def abort_compaction(self) -> None:
        if (c := self._compaction) is None:
            return
        if c.start in self._facts:
            raise ValueError(f"the compaction of segment {c.start} is committed; retire it")
        self._compaction = None
        del self._col_sizes[c.start]

    @override
    def close(self) -> None:
        # An open job has no file here to close: forgotten, as a closed
        # TenantLog's is (its partial `.col` is resolved at the next start).
        self._compaction = None
        super().close()

    @override
    def _resolve_compacted(
        self, start: int, has_seg: bool, col: ColFound | None, fact: SegmentCompacted | None
    ) -> str:
        # A fact naming a `.seg` with no `.col`: what this log always leaves.
        if fact is not None and has_seg and col is None:
            return "seg"
        return super()._resolve_compacted(start, has_seg, col, fact)

    @override
    def _expected_file(self, entry: ManifestEntry) -> tuple[str, int]:
        # A compacted entry is still its `.seg` here, at the `.seg`'s size;
        # the entry keeps the `.col`'s, as the subject's does.
        if entry.compacted:
            return segment_name(entry.start), entry.end - entry.start
        return super()._expected_file(entry)

    @override
    def size(self) -> int:
        total = super().size()
        for start in self._facts:  # the retained compacted segments
            if start not in self._col_sizes:
                built = compacted.build(self.log_id, start, read_segment(self._medium, start))
                self._col_sizes[start] = sum(HEADER_SIZE + len(p) for _, p in built.records)
            total += self._col_sizes[start] - self._medium.size(segment_name(start))
        return total


class FullReplay:
    """A log whose recovery ignores the snapshot: the store replays everything,
    into every check too. A TenantLog reading every retained segment
    (`full_read`) inside, behind the store's port (EventLog).

    Since checks warm up from the hot tail (docs/adr/0040, "The hot tail"), a
    store that replays everything would still hold back from its checks every
    sample before the newest closed segment, and no longer be the reference a
    restart from a snapshot is held to: the snapshot's check states carry the
    whole log's memory. So this log says its hot tail is the whole log. Options
    were that, or each equivalence test comparing only checks whose memory fits
    in the hot tail (weaker: a snapshot section that dropped old memory would
    pass). The rule itself is tested against the real log
    (tests/test_store_checks.py) and in the subject of every equivalence.

    The port, not a subclass of TenantLog: recovering with no snapshot is
    what the port allows ("None if the log keeps none") and what makes the
    store replay everything, while a TenantLog always has one. A subclass
    returning None would break its base's contract. `Log` is the TenantLog
    inside, built with this one's arguments: a subclass sets its own (the
    equivalence machines' Reference keeps compactions as `.seg`).
    """

    Log: ClassVar[type[TenantLog]] = TenantLog

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # The whole log, read and replayed: a local start would replay the
        # hot tail alone, from its snapshot, which this log hides.
        self.log = self.Log(*args, **kwargs, full_read=True)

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

    def append[
        E: (
            Delivered,
            ConfigApplied,
            RetentionForced,
            SeriesDropped,
            HAConfigApplied,
            CheckQuarantined,
            DeliveryFailing,
            DeliveryRestored,
            SegmentCompacted,
        )
    ](self, event: E) -> list[Recorded[E]]:
        return self.log.append(event)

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


def forget(log: TenantLog, start: int, reason: str = "ttl") -> RetentionForced:
    """The fact retention writes before it deletes the oldest closed segment `start`
    (the retention pass of TimeSeriesStore.deliver): the log refuses the delete
    without it."""
    end = next(s.end for s in log.segments() if s.start == start)
    fact = RetentionForced(start, end, reason, 0)
    log.append(fact)
    return fact


def delete_oldest(log: TenantLog) -> None:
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
    begin, `slices` writes and commit, as the writer thread does between
    batches. `start`: which segment (by default the store's compactable
    one); a reference log that ignores deletes (tests/test_retention.py's
    KeepAll) is told the subject's. Each step must succeed: a test that
    wants a cancelled one drives the steps itself.
    """
    start = store.compactable() if start is None else start
    if start is None:
        return None
    log = tenant_log(store)  # the one log with segments to compact
    built = compacted.build(log.log_id, start, read_segment(log._medium, start))
    assert store.compaction_begin(start)
    n = len(built.records)
    for i in range(slices):
        assert store.compaction_write(start, built.records[n * i // slices : n * (i + 1) // slices])
    assert store.compaction_commit(start, built.physical_hash)
    return start


def open_keeping_store(
    medium: MemoryMedium,
    config: Config,
    notifier: Notifier,
    clock: Callable[[], int],
    log_id: bytes,
) -> TimeSeriesStore:
    """`open_tenant_store`'s store, on a KeepingLog: the never-compacting twin.

    `log_id`: the subject's (`store.log_id`), for a new log. A `.col`'s
    header carries its log's id, so the physical hash in each
    SegmentCompacted does too: twins with ids of their own would write
    facts, and audits, that differ in that hash alone. Options were
    comparing the facts without their hashes (blind to a fact naming
    another file) or this.
    """
    log = KeepingLog(medium, config.segment_size, new_log_id=lambda: log_id)
    try:
        store = TimeSeriesStore(
            log, config.checks, notifier, clock, retention=config.retention, ha=config.ha
        )
    except BaseException:
        log.close()
        raise
    return with_log(store, log)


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
    notifier: Notifier,
    clock: Callable[[], int],
    log_id: bytes,
) -> TimeSeriesStore:
    """`open_tenant_store`'s store on a full-read TenantLog: the local start's oracle.

    The twin of `open_keeping_store`: the same settings, on `TenantLog(...,
    full_read=True)`, which reads every retained segment, checks the chain
    from the oldest, and replays the store from there (docs/adr/0042,
    "Two modes, one recovery: `full_read`"). A snapshot section the store
    refuses is WALCorrupted, as the root reports it (`gregoreo.ingest`), so
    the two starts are compared by exception type too. `log_id`: for a new
    log, as for `open_keeping_store`.
    """
    log = TenantLog(medium, config.segment_size, new_log_id=lambda: log_id, full_read=True)
    try:
        store = TimeSeriesStore(
            log, config.checks, notifier, clock, retention=config.retention, ha=config.ha
        )
    except MalformedState as error:
        log.close()
        raise WALCorrupted(f"snapshot: {error}") from error
    except BaseException:
        log.close()
        raise
    return with_log(store, log)


def bounds(store: TimeSeriesStore) -> tuple[int | None, int | None]:
    """The sample times the store's batch accepts now, (oldest, newest), None for
    no bound, as append_batch takes them: within the TTL and the future margin
    of the store's clock."""
    retention = store._retention
    if retention is None:
        return None, None
    now = store._clock()
    return now - retention.ttl_ms, now + retention.future_margin_ms


def forge_snapshots(log: TenantLog, change: Callable[[Snapshot], Snapshot]) -> None:
    """Every snapshot `log` takes at a roll from now on, the store's own passed
    through `change`: a segment beginning with a snapshot the store never
    makes. The log's `roll` is wrapped, since it is where the store hands
    its snapshot over."""
    roll = log.roll
    vars(log)["roll"] = lambda snapshot: roll(lambda lsn: change(snapshot(lsn)))


def after_each_roll(log: TenantLog, act: Callable[[], None]) -> None:
    """`act()` inside the writer right after each roll of `log`, before the
    store's retention pass that follows it: the log's `roll` wrapped."""
    roll = log.roll

    def rolled(snapshot: Callable[[int], Snapshot]) -> bool:
        done = roll(snapshot)
        if done:
            act()
        return done

    vars(log)["roll"] = rolled


def before_each_delete(log: TenantLog, act: Callable[[], None]) -> None:
    """`act()` right before each segment `log` deletes: after the deletion's
    fact is durable, before its file goes (`delete_segment` wrapped)."""
    delete = log.delete_segment

    def deleting(start: int) -> None:
        act()
        delete(start)

    vars(log)["delete_segment"] = deleting
