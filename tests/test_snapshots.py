"""Every segment begins with a header and a snapshot; recovery starts from the newest
(docs/adr/0027).

The rule in one line: a store recovered from a snapshot behaves exactly like
one that replays the whole log with the same checks configured.
"""

import contextlib
import dataclasses
import hashlib
import math
import random
import struct
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, ClassVar, override

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from bench.memlog import MemoryEventLog
from gregoreo.facts.domain import (
    ConfigApplied,
    Delivered,
    Delivery,
    HALeaderChanged,
    Labels,
    OutOfOrderSample,
    Projection,
    Receipt,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    CheckRemoved,
    Duration,
    MalformedState,
    Notification,
    Samples,
    SeriesState,
)
from gregoreo.facts.domain.checks.batch import CheckBatch
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.ha import HAConfig
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.event_log import (
    Encoded,
    RecordType,
    SegmentHeader,
    decode_segment_header,
    encode_segment_header,
)
from gregoreo.facts.infrastructure.medium import _TORN, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.tenant_log import (
    CatalogDrop,
    SegmentReader,
    TenantLog,
    catalog_name,
    decode_catalog,
    decode_catalog_drops,
    empty_snapshot,
    encode_catalog,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.store import EventLog
from gregoreo.ingest.domain.registry import SeriesRegistry, UnknownSeries
from tests.faults import for_each_failure
from tests.stores import (
    FullReplay,
    KeepingLog,
    delete_oldest,
    quarantined_check,
    read_segment,
    series_checks,
    tenant_log,
    whole_records,
)
from tests.test_quarantine import _copy

# The first catalog generation (docs/adr/0030): every log here keeps it, since
# only retention compacts the catalog and these tests run none.
CATALOG = catalog_name(0)

CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}
LOG_A, LOG_B = bytes(16), bytes([1]) * 16


def _checks() -> list[Any]:
    return [
        Check("hot", CPU, threshold=50.0, debounce=Duration(2), resolve_debounce=Duration(2)),
        Check("flappy", CPU, threshold=50.0, debounce=Samples(2)),
    ]


class Notifier:
    """Records what it sent; fails while `down`, on the given calls, or at random."""

    def __init__(self, seed: int = 0, rate: float = 0.0, fail_on: tuple[int, ...] = ()) -> None:
        self.rng = random.Random(seed)
        self.rate = rate
        self.fail_on = set(fail_on)
        self.down = False
        self.calls = 0
        self.sent: list[Any] = []

    def notify(self, notification: Notification) -> list[Receipt]:
        self.calls += 1
        if self.down or self.calls in self.fail_on or self.rng.random() < self.rate:
            raise RuntimeError("notifier is down")
        self.sent.append(notification)
        return [Receipt("ops", "", "")]


def _down() -> Notifier:
    n = Notifier()
    n.down = True
    return n


def FullRead(*args: Any, **kwargs: Any) -> TenantLog:
    """A TenantLog that reads every retained segment at its start: the full read,
    the local start's oracle and `verify`'s read (docs/adr/0042, "The local start, step by step").

    For the refusals of damage in a closed segment older than the hot tail,
    which a local start doesn't read: they are the full read's (and so
    `verify`'s) to make. A local start checks those segments against the
    manifest by name, form and size (tests/test_local_recovery.py)."""
    return TenantLog(*args, **kwargs, full_read=True)


class Reference(FullReplay):
    """The equivalence machines' reference log: it replays everything (FullReplay)
    and takes the subject's compactions without compacting (KeepingLog), so
    it gets the same SegmentCompacted facts at the same LSNs and keeps every
    segment as WAL (docs/adr/0040, "The hot tail")."""

    Log: ClassVar[type[TenantLog]] = KeepingLog


def _open(
    m: MemoryMedium,
    checks: Iterable[Projection] | None = None,
    notifier: Notifier | None = None,
    *,
    segment_size: int = 32,
    log_id: bytes = LOG_A,
    log: Callable[..., EventLog[Encoded]] = TenantLog,
    ha: HAConfig | None = None,
) -> TimeSeriesStore:
    tenant = log(m, segment_size, new_log_id=lambda: log_id)
    try:
        return TimeSeriesStore(
            tenant, _checks() if checks is None else checks, notifier, clock=lambda: 0, ha=ha
        )
    except BaseException:
        tenant.close()
        raise


def _files(m: MemoryMedium) -> dict[str, Any]:
    """Everything the medium holds, to show a refusal changed nothing."""
    return {name: (f.base, list(f.entries)) for name, f in m._files.items()}


def _logical(m: MemoryMedium, open_job: int | None = None) -> dict[str, Any]:
    """`_files`, with each `.col` as the `.seg` it holds: its records, expanded,
    under the `.seg`'s name and base. What compaction must leave unchanged:
    a store that compacted and one that kept WAL compare equal through it,
    byte for byte, every other file as it is.

    Exactly one form per segment, checked here: a `.col` left beside its
    `.seg` (a commit that never retired) would otherwise fold into the same
    name and compare equal. One exception, `open_job`: the segment whose
    compaction is open (begun, not committed or cancelled), whose partial
    `.col` beside the `.seg` is left out. Only that one: a job the store
    forgot while its log kept it open leaves an orphan `.col`, which fails
    here. Options were no exception (then the machine could only compact
    whole between steps, and no batch, roll, retention or crash would ever
    meet an open job) or this."""
    found = _files(m)
    files = {}
    for name, (base, entries) in found.items():
        if name.startswith("wal/") and name.endswith(".col"):
            start = int(name[4:-4])
            if start == open_job:
                assert segment_name(start) in found, f"open job of segment {start} without its .seg"
                continue
            assert segment_name(start) not in found, f"both forms of segment {start}"
            files[segment_name(start)] = (start, list(compacted.expand(entries)))
        else:
            files[name] = (base, entries)
    return files


def _fork(m: MemoryMedium) -> tuple[MemoryMedium, MemoryMedium]:
    """Two restarts of one crashed process, each going its own way."""
    a = m.crash()
    b = MemoryMedium()
    for name, (base, entries) in _files(a).items():
        b.open(name, base)
        b._files[name].entries = entries
    return a, b


def _copy_file(src: MemoryMedium, dst: MemoryMedium, name: str) -> None:
    dst._files[name].entries = list(src._files[name].entries)


def _segments(m: MemoryMedium) -> list[str]:
    return [n for n in m.names() if n.startswith("wal/")]


def _generations(m: MemoryMedium) -> list[str]:
    """The catalog generation files, oldest first (docs/adr/0030)."""
    return [n for n in m.names() if n.startswith("series.") and n.endswith(".catalog")]


def _catalog_entries(m: MemoryMedium, name: str) -> dict[int, SeriesDefined | CatalogDrop]:
    """A generation's entries, its base and what was appended after its end:
    WAL LSN -> definition or drop."""
    header, *records = whole_records(m, name)
    assert header[1] == RecordType.CATALOG_HEADER
    out: dict[int, SeriesDefined | CatalogDrop] = {}
    for _, rtype, payload in records:
        if rtype == RecordType.CATALOG_END:
            continue
        if rtype == RecordType.CATALOG_DROPS:
            lsn, ids = decode_catalog_drops(rtype, payload)
            out[lsn] = CatalogDrop(ids)
        else:
            out.update(decode_catalog(rtype, payload))
    return out


def _start(name: str) -> int:
    return int(name[4:-4])


def _snapshot_of(m: MemoryMedium, name: str) -> Snapshot:
    reader = SegmentReader(m.open(name, _start(name)).recover())
    assert reader.read_head() and reader.snapshot is not None
    return snapshot_codec.decode(reader.snapshot)


def _refuses(
    m: MemoryMedium,
    match: str,
    opener: Callable[..., TimeSeriesStore] | None = None,
    **kwargs: Any,
) -> None:
    """Recovery refuses with WALCorrupted, repairing nothing.

    `opener`: how the store is opened, `_open` by default; the composition
    root for damage only it reports as corruption (a snapshot's)."""
    before = _files(m)
    with pytest.raises(WALCorrupted, match=match):
        (opener or _open)(m, **kwargs)
    assert _files(m) == before


def _rolled(log_id: bytes = LOG_A, values: Sequence[float] = (1.0, 2.0, 3.0)) -> MemoryMedium:
    """A log of several segments: at 32 bytes each append rolls."""
    m = MemoryMedium()
    with _open(m, [], log_id=log_id) as s:
        for t, value in enumerate(values, 1):
            s.append(CPU, t, value)
    m = m.crash()
    assert len(_segments(m)) == len(values) + 1
    return m


def _key(n: Notification | Delivery) -> tuple[Any, ...]:
    """(check, version, group, LSN, state) of a notification or of a Delivery of one."""
    if isinstance(n, CheckRemoved):
        return (n.check, n.version, None, n.lsn, Alert.State.OK)
    if isinstance(n, Delivery):
        return (n.check, n.version, n.group, n.lsn, n.state)
    return (n.check, n.version, n.group, n.lsn, n.to_state)


def _plain(n: Notification) -> tuple[Any, ...]:
    """A notification as a comparable value, its type's name first."""
    return (type(n).__name__, *dataclasses.astuple(n))


def _without_lsn(n: Notification) -> tuple[Any, ...]:
    return _plain(dataclasses.replace(n, lsn=0))


def _state(store: TimeSeriesStore, checks: list[Any], *, lsns: bool = True) -> tuple[Any, ...]:
    """What a restart rebuilds: check states, owed notifications, open alerts, guard."""
    alerts = store._open.snapshot()
    if lsns:
        return (
            [c.states() for c in checks],
            [_plain(n) for n in store.pending],
            alerts,
            store._registry.last_timestamps(),
        )
    return (
        [c.states() for c in checks],
        [_without_lsn(n) for n in store.pending],
        [(i, group, state) for i, group, _, state in alerts.decided],
        [i for i, _ in alerts.closed],
        store._registry.last_timestamps(),
    )


# --- the equivalence, by example ---------------------------------------------


def _per_host() -> list[Any]:
    """The checks, one alert per host: the workload's 20 series then make
    hundreds of decisions, not the two of one alert per check."""
    return [
        Check(
            "hot",
            CPU,
            threshold=50.0,
            debounce=Duration(2),
            resolve_debounce=Duration(2),
            independent_by=["host"],
        ),
        Check("flappy", CPU, threshold=50.0, debounce=Samples(2), independent_by=["host"]),
    ]


def _workload(seed: int) -> list[list[Any]]:
    """2,000 samples of 20 series around both checks' threshold, in 100 batches."""
    rng = random.Random(seed)
    return [
        [({**CPU, "host": f"h{h:02d}"}, t, rng.uniform(44.0, 56.0)) for h in range(20)]
        for t in range(1, 101)
    ]


@pytest.mark.parametrize("seed", range(50))
def test_restoring_from_snapshots_equals_replaying_everything(seed: int) -> None:
    # A never rolls, so a restart replays everything; B rolls after every
    # batch, so a restart starts from a snapshot. LSNs differ between the two
    # (B's segments hold headers and snapshots), so they are compared without.
    a, b = MemoryMedium(), MemoryMedium()
    sent = []
    for m, size in ((a, 1 << 30), (b, 512)):
        notifier = Notifier(seed, rate=0.1)
        with _open(m, _per_host(), notifier, segment_size=size) as s:
            for batch in _workload(seed):
                s.append_batch(batch)
        sent.append([_without_lsn(n) for n in notifier.sent])
    assert sent[0] == sent[1] and len(sent[0]) > 100

    def reopened(m: MemoryMedium, size: int) -> tuple[Any, ...]:
        checks = _per_host()
        with _open(m, checks, _down(), segment_size=size) as s:
            return _state(s, checks, lsns=False)

    expected = reopened(a, 1 << 30)
    assert len(_segments(b)) > 50
    assert reopened(b, 512) == expected

    # Only the newest segment left: its snapshot holds everything the
    # checks, delivery and the guard need; the catalog the series.
    log = TenantLog(b, 512)
    list(log.recover()[1])
    log.finish_recovery()
    while len(log.segments()) > 1:
        delete_oldest(log)
    log.close()
    assert reopened(b, 512) == expected


def test_restart_mid_count_window_equals_live() -> None:
    # A count of 2 of 3 in the snapshot, a restart, one more sample above:
    # it fires on exactly that sample, as the store that never stopped does.
    # Each append rolls (32-byte segments), and the MEM samples after the
    # count push both CPU samples out of the hot tail: the restart can only
    # know the count from the snapshot, not by replaying them.
    def checks() -> list[Any]:
        return [Check("hot", CPU, 50.0, debounce=Samples(3))]

    def history(s: TimeSeriesStore) -> None:
        s.append(CPU, 1, 60.0)
        s.append(CPU, 2, 60.0)
        for t in range(3, 7):
            s.append(MEM, t, 1.0)

    live_m, restarted_m = MemoryMedium(), MemoryMedium()
    live, restarted = Notifier(), Notifier()
    with _open(live_m, checks(), live) as s:
        history(s)
        s.append(CPU, 7, 60.0)
    with _open(restarted_m, checks(), restarted) as s:
        history(s)
    hot = checks()
    with _open(restarted_m, hot, restarted) as s:
        events = list(s._log.replay(0))
        [cpu] = [
            r.event.series_id
            for r in events
            if isinstance(r.event, SeriesDefined) and r.event.labels == Labels.of(CPU)
        ]
        cpu_samples = [
            r.lsn
            for r in events
            if isinstance(r.event, SampleAppended) and r.event.series_id == cpu
        ]
        assert len(cpu_samples) == 2 and max(cpu_samples) < s._log.hot_tail_start()
        [state] = hot[0].states().values()
        assert isinstance(state, SeriesState.Pending | SeriesState.Resolving)
        assert (state.window.since, state.window.count) == (1, 2)
        s.append(CPU, 7, 60.0)
    assert [_plain(n) for n in restarted.sent] == [_plain(n) for n in live.sent]
    assert [(n.check, n.to_state) for n in live.sent] == [("hot", Alert.State.FIRING)]


# --- the frame ---------------------------------------------------------------


def test_new_segment_begins_with_a_complete_snapshot() -> None:
    m = MemoryMedium()
    # Checks that fire at once, so the sample's decisions are owed in the snapshot.
    checks = [
        Check("hot", CPU, 50.0),
        Check("flappy", CPU, 50.0, debounce=Samples(1)),
    ]
    with _open(m, checks, notifier=_down()) as s:
        first = s.append(CPU, 1, 99.0)  # rolls: the record is past 64 bytes
        identities = sorted(c.identity for c in s._checks)
    # The config's record and the sample's batch filled the first segment
    # (a start rolls nothing: the config waits for the batch's roll).
    names = _segments(m)
    first_name, before, second_name = names[0], names[-2], names[-1]
    records = list(m.open(second_name, _start(second_name)).recover())
    assert [rtype for _, rtype, _ in records] == [
        RecordType.SEGMENT_HEADER,
        RecordType.SNAPSHOT,
        RecordType.SNAPSHOT_END,
    ]
    assert records[2][2] == b""
    # The header: this log, its start, and the hash of every record of the
    # segment before it, each as LSN|TYPE|LENGTH|payload.
    previous = hashlib.sha256()
    for lsn, rtype, payload in m.open(before, _start(before)).recover():
        previous.update(struct.pack("<QBI", lsn, rtype, len(payload)) + payload)
    header = decode_segment_header(records[0][1], records[0][2])
    assert header == SegmentHeader(LOG_A, _start(second_name), previous.digest())
    # The first segment's header has no predecessor to hash.
    [head, *_] = m.open(first_name).recover()
    assert decode_segment_header(head[1], head[2]).prev_hash == bytes(32)

    snapshot = _snapshot_of(m, second_name)
    assert snapshot.lsn == _start(second_name)
    assert sorted(snapshot.checks) == identities
    assert snapshot.last_timestamps == {SeriesId(1): 1}
    assert snapshot.config is not None and snapshot.config.identities == tuple(identities)
    # The notifier is down: what the sample decided is owed, and in the snapshot.
    assert [(n.check, n.lsn) for n in snapshot.pending] == [("flappy", first), ("hot", first)]


def test_a_snapshot_spans_several_records_in_order() -> None:
    m = MemoryMedium()
    with _open(m, [], segment_size=1 << 20) as s:
        s.append_batch([({**CPU, "host": str(h)}, 1, 1.0) for h in range(5_000)])
    m = m.crash()
    with _open(m, [], segment_size=1 << 20) as s:
        log = tenant_log(s)
        before = len(log.segments())
        s.deliver()  # the store's roll, after its delivery round
        assert len(log.segments()) == before
        log._segment_size = 1  # past the limit now: roll
        s.deliver()
        assert len(log.segments()) == before + 1
        newest = log.segments()[-1].name
        snapshot = _snapshot_of(m, newest)
    payloads = [r for r in m.open(newest, _start(newest)).recover()]
    assert sum(1 for _, rtype, _ in payloads if rtype == RecordType.SNAPSHOT) > 1
    assert len(snapshot.last_timestamps) == 5_000


def _big(m: MemoryMedium) -> None:
    # 5,000 series: their newest times alone take more than one 64 KiB record.
    with _open(m, [], segment_size=1 << 16) as s:
        s.append_batch([({**CPU, "host": str(h)}, 1, 1.0) for h in range(5_000)])


def test_crash_inside_a_snapshot_drops_the_new_segment() -> None:
    probe = MemoryMedium()
    _big(probe)
    writes = sum(len(f.entries) for f in probe._files.values())
    newest = _segments(probe)[-1]
    rtypes = [r[1] for r in whole_records(probe, newest)]
    payloads = rtypes.count(RecordType.SNAPSHOT)
    assert payloads > 1 and rtypes[-1] == RecordType.SNAPSHOT_END
    # The roll's writes are the last ones: header, payloads, end.
    for j in range(1, payloads + 1):
        for torn in (False, True):
            m = MemoryMedium()
            m.fail_after(writes - payloads - 1 + j, torn=torn)
            with pytest.raises(SimulatedCrash):
                _big(m)
            m = m.crash()
            assert newest in m.names()  # a header and part of the snapshot
            with _open(m, [], segment_size=1 << 16) as s:
                assert len(s.latest(CPU)) == 5_000
                # Dropped, and the segment before it active again. Still
                # full, it rolls at the next delivery (a start rolls
                # nothing), into a segment of the same name, now whole.
                assert newest not in m.names()
                s.deliver()
            assert len(_snapshot_of(m, newest).last_timestamps) == 5_000


def test_empty_newest_segment_is_dropped() -> None:
    probe = MemoryMedium()
    _big(probe)
    writes = sum(len(f.entries) for f in probe._files.values())
    header_write = writes - len(probe._files[_segments(probe)[-1]].entries) + 1
    for torn in (False, True):
        m = MemoryMedium()
        m.fail_after(header_write, torn=torn)
        with pytest.raises(SimulatedCrash):
            _big(m)
        m = m.crash()
        newest = _segments(m)[-1]
        assert m._files[newest].entries in ([], [_TORN])
        with _open(m, [], segment_size=1 << 16) as s:
            assert len(s.latest(CPU)) == 5_000
            assert newest not in m.names()
            s.deliver()  # a start rolls nothing: the next delivery does
        assert len(_snapshot_of(m, newest).last_timestamps) == 5_000


def test_a_crash_creating_the_log_starts_it_again() -> None:
    # Catalog header, catalog end, segment header, snapshot, its end.
    for n in (1, 2, 3, 4, 5):
        for torn in (False, True):
            m = MemoryMedium()
            m.fail_after(n, torn=torn)
            with pytest.raises(SimulatedCrash):
                _open(m, [])
            m = m.crash()
            with _open(m, [], log_id=LOG_B) as s:
                s.append(CPU, 1, 1.0)
            with _open(m.crash(), [], log_id=LOG_B) as s:
                assert [x.timestamp for _, _, x in s.latest(CPU)] == [1]
            # The id of the catalog generation if it was written whole, else
            # a new one: a generation without its end is no generation.
            after = m.crash()
            assert _generations(after) == [CATALOG]
            [catalog_header, *_] = after.open(CATALOG).recover()
            assert catalog_header[2][:16] == (LOG_A if n > 2 else LOG_B)


# --- what a snapshot restores ------------------------------------------------


class Buggy(Check):
    """Raises on the value 13: quarantined there, on every replay too."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 13.0:
            raise RuntimeError("bug")
        return super().evaluate(current, sample)


def test_quarantined_check_has_no_section_and_warms_up() -> None:
    m = MemoryMedium()
    with _open(m, [Buggy("buggy", CPU, 50.0), Check("hot", CPU, 50.0)]) as s:
        bad = s.append(CPU, 1, 13.0)
        s.append(CPU, 2, 99.0)
        [quarantine] = s.quarantined
        assert quarantine.lsn == bad
        hot = Check("hot", CPU, 50.0)
    snapshot = _snapshot_of(m, _segments(m)[-1])
    # A quarantined check's state is not to be trusted, so it has no section.
    assert list(snapshot.checks) == [hot.identity]

    checks = [Buggy("buggy", CPU, 50.0), Check("hot", CPU, 50.0)]
    with _open(m.crash(), checks) as s:
        # It warmed up from the log and met its bug at the same record.
        assert [(q.projection, q.lsn) for q in s.quarantined] == [(checks[0], bad)]
        state = checks[1].state(SeriesId(1))
        assert state is not None and state.firing
        s.append(CPU, 3, 10.0)  # the restored check is live again
        state = checks[1].state(SeriesId(1))
        assert state is not None and not state.firing


class _DecidesNothing(CheckBatch):
    """A check's batch (CheckBatch's three calls) for a check that decides nothing."""

    def __init__(self) -> None:
        pass  # no check, so no overlay: nothing it is asked touches one

    @override
    def define(self, series_id: SeriesId, labels: Labels) -> None:
        pass

    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        return []

    @override
    def undo(self) -> None:
        pass


def test_a_check_without_a_codec_warms_up() -> None:
    class Plain:
        """A DecidingProjection that is no Check: it has no section, so it replays everything."""

        name, version, identity = "plain", "v", "plain@v"

        def __init__(self) -> None:
            self.seen: list[int] = []

        def apply(self, entry: Recorded) -> None:
            self.seen.append(entry.lsn)

        def drain(self) -> list[AlertTransition]:
            return []

        def decided(self) -> list[Decision]:
            return []

        def batch(self) -> CheckBatch:
            return _DecidesNothing()

        def alerts(self) -> list[Alert]:
            return []

    # It replays the hot tail: a check warms up from the last two segments
    # (docs/adr/0040, "The hot tail"), and a start reads nothing older
    # (docs/adr/0042), but the definitions of the series alive below it, from
    # the catalog. Before, it saw every event the live check had seen, then
    # everything but the samples before the hot tail.
    m = MemoryMedium()
    live = Plain()
    with _open(m, [live]) as s:
        s.append(CPU, 1, 1.0)
        s.append(CPU, 2, 1.0)
        seen = list(live.seen)
        defined = {r.lsn for r in s._log.replay(0) if isinstance(r.event, SeriesDefined)}
    plain = Plain()
    with _open(m.crash(), [plain]) as s:
        hot = s._log.hot_tail_start()
        expected = [lsn for lsn in seen if lsn >= hot or lsn in defined]
        assert expected != seen  # a sample before the hot tail was held back
        assert plain.seen[: len(expected)] == expected


def test_out_of_order_guard_survives_deleted_samples() -> None:
    m = MemoryMedium()
    with _open(m, []) as s:
        s.append(CPU, 5, 1.0)
        s.append(CPU, 6, 1.0)
        s.append({"__name__": "mem"}, 1, 1.0)
    m = m.crash()
    log = TenantLog(m, 64)
    list(log.recover()[1])
    log.finish_recovery()
    while len(log.segments()) > 1:
        delete_oldest(log)
    log.close()
    with _open(m, []) as s:
        assert s.latest(CPU) == []  # every sample of the series is gone...
        with pytest.raises(OutOfOrderSample):
            s.append(CPU, 6, 2.0)  # ...and still nothing at or before 6 gets in
        s.append(CPU, 7, 2.0)


def test_a_config_announcement_pending_in_a_snapshot_survives() -> None:
    # An announcement has no value (no sample decided it); owed, it is in the snapshot.
    m = MemoryMedium()
    with _open(m, [], notifier=_down()) as s:
        s.append(CPU, 1, 99.0)
    m = m.crash()
    with _open(m, [Check("hot", CPU, 50.0)], _down()) as s:
        [announced] = s.pending
        assert isinstance(announced, AlertTransition) and announced.value is None
        s.append(CPU, 2, 99.0)  # rolls, with the announcement owed
    m = m.crash()
    assert [_plain(n) for n in _snapshot_of(m, _segments(m)[-1]).pending] == [_plain(announced)]
    with _open(m, [Check("hot", CPU, 50.0)], _down()) as s:
        assert [_plain(n) for n in s.pending] == [_plain(announced)]


def test_snapshot_holds_what_went_out_but_the_position_does_not_cover() -> None:
    # Two checks decide at one sample; the first goes out, the second fails.
    # The position can't pass that LSN, so a restart owes both again, as a
    # replay of the whole log would; the snapshot must say the same.
    m = MemoryMedium()
    notifier = Notifier(fail_on=(2,))
    checks = [Check("a", CPU, 50.0), Check("b", CPU, 50.0)]
    with _open(m, checks, notifier) as s:
        # The store's snapshot, as it hands it to the log at each roll check.
        taken: list[Callable[[int], Snapshot]] = []
        roll = s._log.roll

        def rolled(snapshot: Callable[[int], Snapshot]) -> bool:
            taken.append(snapshot)
            return roll(snapshot)

        vars(s._log)["roll"] = rolled
        lsn = s.append(CPU, 1, 99.0)
        assert [n.check for n in notifier.sent] == ["a"]
        assert [n.check for n in s.pending] == ["b"]
        snapshot = taken[-1](0)
    assert [(n.check, n.lsn) for n in snapshot.pending] == [("a", lsn), ("b", lsn)]
    checks = [Check("a", CPU, 50.0), Check("b", CPU, 50.0)]
    with _open(m.crash(), checks, _down()) as s:
        assert [(n.check, n.lsn) for n in s.pending] == [("a", lsn), ("b", lsn)]


def test_a_section_that_is_not_the_check_type_s_is_corruption() -> None:
    class BadSection(Check):
        @override
        def snapshot(self) -> bytes:
            return b"\x01"  # a count of 1 and nothing after it

    m = MemoryMedium()
    with _open(m, [BadSection("hot", CPU, 50.0)]) as s:
        s.append(CPU, 1, 1.0)
    m = m.crash()
    # The domain says what is wrong with the bytes...
    with pytest.raises(MalformedState):
        _open(m, [Check("hot", CPU, 50.0)])
    # ...and opening a store reports it as what it is: a damaged log.
    before = _files(m)
    with pytest.raises(WALCorrupted, match="snapshot"):
        open_memory_store(m, [Check("hot", CPU, 50.0)], segment_size=64)
    assert _files(m) == before


def test_a_log_with_segments_but_no_snapshot_is_refused() -> None:
    # A log that keeps segments keeps the snapshot the first of them opens
    # with; a port that names a segment to replay from and gives no snapshot
    # is damaged, refused as a damaged snapshot is, and is given nothing.
    class StartsWithoutSnapshot(MemoryEventLog):
        @override
        def replay_starts(self) -> list[int]:
            return [0]

        @override
        def append_encoded(self, batch: Sequence[int]) -> Iterator[tuple[int, list[int]]]:
            raise AssertionError("a refused start writes nothing")

    log = StartsWithoutSnapshot()
    with pytest.raises(MalformedState, match="segment 0: no snapshot to replay from"):
        TimeSeriesStore(log, _checks(), None, clock=lambda: 0)


def test_a_snapshot_naming_an_undefined_series_is_refused() -> None:
    m = MemoryMedium()
    with _open(m, []) as s:
        vars(s._registry)["last_timestamps"] = lambda: {SeriesId(99): 1}
        vars(s._registry)["newest_samples"] = dict  # none, as the codec requires of those times
        s.append(CPU, 1, 1.0)
    m = m.crash()
    # Damage in the snapshot, like a check section that isn't its type's...
    with pytest.raises(MalformedState, match="undefined series"):
        _open(m, [])
    # ...so opening a store reports it as corruption, changing nothing.
    before = _files(m)
    with pytest.raises(WALCorrupted, match="snapshot: .*undefined series"):
        open_memory_store(m, [], segment_size=32)
    assert _files(m) == before


def _section_not_its_type_s() -> MemoryMedium:
    class BadSection(Check):
        @override
        def snapshot(self) -> bytes:
            return b"\x01"  # a count of 1 and nothing after it

    m = MemoryMedium()
    with _open(m, [BadSection("hot", CPU, 50.0)]) as s:
        s.append(CPU, 1, 1.0)
    return m.crash()


def _undefined_series() -> MemoryMedium:
    m = MemoryMedium()
    with _open(m, []) as s:
        vars(s._registry)["last_timestamps"] = lambda: {SeriesId(99): 1}
        vars(s._registry)["newest_samples"] = dict  # none, as the codec requires of those times
        s.append(CPU, 1, 1.0)
    return m.crash()


_REFUSED = {
    "section": (_section_not_its_type_s, [Check("hot", CPU, 50.0)], "snapshot"),
    "undefined": (_undefined_series, [], "undefined series"),
}


def _event_after_the_snapshot(m: MemoryMedium) -> MemoryMedium:
    log = TenantLog(m, 1 << 20)
    list(log.recover()[1])
    log.finish_recovery()
    log.append(Delivered(-1, ()))  # in the active segment, after its snapshot
    log.close()
    return m.crash()


def _catalog_lagging(m: MemoryMedium) -> None:
    """The catalog without its definitions, as a crash between the WAL and it leaves."""
    m._files[CATALOG].entries[:] = [
        e for e in whole_records(m, CATALOG) if e[1] != RecordType.DEFINITIONS
    ]


@pytest.mark.parametrize("refused", list(_REFUSED))
@pytest.mark.parametrize("pending", ["torn tail", "catalog repair"])
@pytest.mark.parametrize("events_after", [False, True])
def test_a_snapshot_the_store_refuses_leaves_pending_repairs_unmade(
    refused: str, pending: str, events_after: bool
) -> None:
    # The store refuses a snapshot only while replaying (it restores the
    # snapshot once the registry is replayed up to it), after the log's own
    # checks passed. The log's repairs wait for that (finish_recovery), so
    # the medium is left exactly as found: with events after the snapshot
    # the store refuses in the middle of the replay, without them after it.
    make, checks, match = _REFUSED[refused]
    m = make()
    if events_after:
        m = _event_after_the_snapshot(m)
    if pending == "torn tail":
        m.tear(_segments(m)[-1])
    else:
        _catalog_lagging(m)
    before = _files(m)
    with pytest.raises(WALCorrupted, match=match):
        open_memory_store(m, checks, segment_size=64)
    assert _files(m) == before


def test_registry_restores_newest_times_forward_only() -> None:
    registry = SeriesRegistry()
    with pytest.raises(UnknownSeries):
        registry.restore_last_timestamps({SeriesId(1): 5})
    for event in registry.record(Labels.of(CPU), Sample(7, 1.0)):
        registry.apply(event, 0)
    registry.restore_last_timestamps({SeriesId(1): 5})
    assert registry.last_timestamps() == {SeriesId(1): 7}
    registry.restore_last_timestamps({SeriesId(1): 9})
    assert registry.last_timestamp(SeriesId(1)) == 9
    with pytest.raises(OutOfOrderSample):
        registry.record(Labels.of(CPU), Sample(9, 1.0))


# --- refusals: every recovery check, the medium left as found ---------------


def test_a_damaged_record_is_corruption() -> None:
    names: tuple[Callable[[MemoryMedium], str], ...] = (
        lambda m: _segments(m)[0],
        lambda m: _segments(m)[-1],
    )
    for name in names:
        m = _rolled()
        m._files[name(m)].entries.insert(1, _TORN)  # bad CRC, valid records after it
        _refuses(m, "corrupted", checks=[], log=FullRead)


def test_segment_from_another_log_is_corruption() -> None:
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    assert _segments(a) == _segments(b)  # same records, same boundaries
    _copy_file(b, a, _segments(a)[1])
    _refuses(a, "another log", checks=[], log=FullRead)


def test_catalog_from_another_log_is_corruption() -> None:
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    _copy_file(b, a, CATALOG)
    _refuses(a, "another log", checks=[])


def test_closed_segment_cut_short_is_corruption() -> None:
    m = _rolled()
    m._files[_segments(m)[1]].entries.pop()  # its sample record
    _refuses(m, "ends at", checks=[], log=FullRead)


def test_a_header_naming_another_start_is_corruption() -> None:
    m = _rolled()
    name = _segments(m)[1]
    lsn, rtype, payload = whole_records(m, name)[0]
    header = decode_segment_header(rtype, payload)
    wrong = dataclasses.replace(header, start=header.start + 1)
    m._files[name].entries[0] = (lsn, rtype, encode_segment_header(wrong))
    _refuses(m, "says it starts", checks=[], log=FullRead)


def test_a_replaced_segment_breaks_the_hash_chain() -> None:
    m, other = _rolled(values=(1.0, 2.0, 3.0)), _rolled(values=(1.0, 7.0, 3.0))
    # Same layout, the middle sample differs: the copied segment is whole and
    # of this log, but not the one the next segment's header hashed.
    _copy_file(other, m, _segments(m)[1])
    _refuses(m, "does not follow", checks=[], log=FullRead)


def test_segments_from_two_forks_are_corruption() -> None:
    base = MemoryMedium()
    with _open(base, []) as s:
        s.append(CPU, 1, 1.0)
    a, b = _fork(base)
    for m, value in ((a, 2.0), (b, 3.0)):
        with _open(m, []) as s:
            s.append(CPU, 2, value)
            s.append(CPU, 3, value)  # both rolled twice since the fork
    assert _segments(a) == _segments(b)
    _copy_file(b, a, _segments(a)[-2])  # B's newest closed segment into A
    _refuses(a, "does not follow", checks=[])


def test_forks_alone_each_recover() -> None:
    base = MemoryMedium()
    with _open(base, []) as s:
        s.append(CPU, 1, 1.0)
    for m, value in zip(_fork(base), (2.0, 3.0), strict=True):
        with _open(m, []) as s:
            s.append(CPU, 2, value)
            s.append(CPU, 3, value)
        with _open(m.crash(), []) as s:
            assert [x.value for _, _, x in s.latest(CPU)] == [value]


def test_catalog_disagreeing_with_a_segment_is_corruption() -> None:
    m = _rolled()
    entries = m._files[CATALOG].entries
    lsn, rtype, payload = whole_records(m, CATALOG)[
        2
    ]  # after the header and the end of an empty base
    assert rtype == RecordType.DEFINITIONS
    entries[2] = (lsn, rtype, payload.replace(b"cpu", b"mem"))
    _refuses(m, "disagree", checks=[], log=FullRead)


def test_segments_without_a_catalog_are_corruption() -> None:
    m = _rolled()
    m.delete(CATALOG)
    _refuses(m, "without a catalog", checks=[])
    m.open(CATALOG)  # there, but without its header
    _refuses(m, "no complete catalog generation", checks=[])


def test_a_catalog_whose_segments_are_gone_is_corruption() -> None:
    m = _rolled()
    for name in _segments(m):
        m.delete(name)
    _refuses(m, "catalog holds definitions", checks=[])


def test_a_closed_segment_without_a_whole_snapshot_is_corruption() -> None:
    for keep in (0, 1, 2):  # nothing, the header, the header and the snapshot
        m = _rolled()
        name = _segments(m)[1]
        m._files[name].entries[keep:] = []
        # The segment before the end no longer meets the next one, but the
        # frame is checked first.
        _refuses(m, "complete snapshot", checks=[], log=FullRead)


def test_a_snapshot_of_another_lsn_is_corruption() -> None:
    m = _rolled()
    name = _segments(m)[-1]
    entries = m._files[name].entries
    lsn, rtype, _ = whole_records(m, name)[1]
    [payload] = snapshot_codec.encode(empty_snapshot(_start(name) + 1))
    entries[1] = (lsn, rtype, payload)
    _refuses(m, "snapshot of LSN", checks=[])


def test_only_the_newest_segment_may_lack_a_whole_snapshot() -> None:
    m = _rolled()
    *_, before, newest = _segments(m)
    del m._files[newest].entries[2:]  # crash during the roll...
    del m._files[before].entries[2:]  # ...and the one before damaged too
    _refuses(m, "complete snapshot", checks=[])


def test_the_only_segment_without_a_snapshot_must_be_a_new_log() -> None:
    m = _rolled()
    *closed, newest = _segments(m)
    for name in closed:
        m.delete(name)
    del m._files[newest].entries[1:]
    _refuses(m, "only segment", checks=[])


def test_a_partial_newest_segment_of_another_log_is_not_deleted() -> None:
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    newest = _segments(a)[-1]
    _copy_file(b, a, newest)
    del a._files[newest].entries[1:]
    _refuses(a, "another log", checks=[])


def test_a_refused_log_keeps_its_torn_catalog_tail() -> None:
    # A torn catalog tail is cut only once every segment has passed: the
    # foreign segment refuses the log, so the tail stays for whoever looks.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    _copy_file(b, a, _segments(a)[1])
    a.tear(CATALOG)
    _refuses(a, "another log", checks=[], log=FullRead)


def test_a_refused_log_keeps_its_torn_newest_segment_tail() -> None:
    # The catalog names a definition no segment holds, which is checked
    # after the newest segment is read: its torn tail must survive that.
    m = _rolled()
    newest = _segments(m)[-1]
    ahead = encode_catalog([(_start(newest) + 1, SeriesDefined(SeriesId(9), Labels.of(MEM)))])
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(RecordType.DEFINITIONS, ahead)
    m.tear(newest)
    _refuses(m, "catalog holds definitions", checks=[])


def test_a_refused_log_keeps_its_torn_partial_newest_segment() -> None:
    # A crash during a roll left the newest segment partial and torn; an
    # older segment then refuses the log, and the partial one is untouched.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    *_, newest = _segments(a)
    del a._files[newest].entries[1:]
    a.tear(newest)
    _copy_file(b, a, _segments(a)[1])
    _refuses(a, "another log", checks=[])


def _stale_and_partial(m: MemoryMedium) -> tuple[str, str, str]:
    """Generation 0 written again, whole, as generation 5 (a compaction whose
    old file's delete didn't happen), and generation 9 begun but without its
    end (a crash while writing it). Returns (stale, current, partial)."""
    stale, current, partial = catalog_name(0), catalog_name(5), catalog_name(9)
    for name, count in ((current, None), (partial, 1)):
        m.open(name)
        m._files[name].entries = list(m._files[stale].entries[:count])
    return stale, current, partial


def test_recovery_keeps_the_newest_whole_generation_and_deletes_the_others() -> None:
    m = _rolled()
    _, current, _ = _stale_and_partial(m)
    with _open(m, []) as s:
        s.append(CPU, 9, 9.0)  # cataloged in the generation recovery kept
    m = m.crash()
    assert _generations(m) == [current]
    with _open(m, []) as s:
        assert [x.value for _, _, x in s.latest(CPU)] == [9.0]


def test_a_refused_log_keeps_every_catalog_generation() -> None:
    # Deleting the stale and the partial generation is a repair, so it waits
    # for every check, like a torn tail's cut: here a foreign segment refuses.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    _stale_and_partial(a)
    _copy_file(b, a, _segments(a)[1])
    _refuses(a, "another log", checks=[], log=FullRead)


def test_a_partial_generation_of_another_log_is_not_deleted() -> None:
    # As for a partial newest segment: what is deleted as ours must be ours.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    partial = catalog_name(9)
    a.open(partial)
    a._files[partial].entries = list(b._files[CATALOG].entries[:1])
    _refuses(a, "catalog generation 9 belongs to another log", checks=[])


def test_a_stale_generation_of_another_log_is_not_deleted() -> None:
    # The stale older one is held to the same rule as the partial newer.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    stale, _, _ = _stale_and_partial(a)
    a._files[stale].entries = list(b._files[CATALOG].entries)
    _refuses(a, "catalog generation 0 belongs to another log", checks=[])


def test_torn_tails_are_cut_once_recovery_passes() -> None:
    m = _rolled()
    newest = _segments(m)[-1]
    m.tear(CATALOG)
    m.tear(newest)
    with _open(m, []) as s:
        s.append(CPU, 9, 9.0)  # writes after both tails were cut
    m = m.crash()
    assert all(_TORN not in f.entries for f in m._files.values())
    with _open(m, []) as s:
        assert [x.value for _, _, x in s.latest(CPU)] == [9.0]


# --- the segment frame, record by record -------------------------------------


def _reader(*records: tuple[int, bytes]) -> SegmentReader:
    return SegmentReader((i, rtype, payload) for i, (rtype, payload) in enumerate(records))


_HEADER = (RecordType.SEGMENT_HEADER, encode_segment_header(SegmentHeader(LOG_A, 0, bytes(32))))
_SNAP = (RecordType.SNAPSHOT, b"x")
_END = (RecordType.SNAPSHOT_END, b"")


@pytest.mark.parametrize(
    "records",
    [
        [_SNAP, _END],  # no header
        [(RecordType.SEGMENT_HEADER, b"short")],
        [_HEADER, (RecordType.EVENTS, b"x"), _END],  # an event inside the snapshot
        [_HEADER, _SNAP, (RecordType.SNAPSHOT_END, b"x")],
        [_HEADER, _END],  # an end without a snapshot
    ],
)
def test_a_head_out_of_frame_is_corruption(records: list[tuple[RecordType, bytes]]) -> None:
    with pytest.raises(WALCorrupted):
        _reader(*records).read_head()


@pytest.mark.parametrize("framing", [_HEADER, _SNAP, _END])
def test_framing_among_events_is_corruption(framing: tuple[RecordType, bytes]) -> None:
    reader = _reader(_HEADER, _SNAP, _END, (RecordType.EVENTS, b"x"), framing)
    assert reader.read_head()
    with pytest.raises(WALCorrupted, match="framing"):
        list(reader.rest())


def test_a_partial_head_is_no_snapshot() -> None:
    for records in ([], [_HEADER], [_HEADER, _SNAP]):
        assert not _reader(*records).read_head()
    with pytest.raises(RuntimeError):
        list(_reader(_HEADER).rest())


def test_a_header_is_written_only_with_ids_of_the_right_size() -> None:
    with pytest.raises(ValueError):
        encode_segment_header(SegmentHeader(b"short", 0, bytes(32)))
    with pytest.raises(ValueError):
        encode_segment_header(SegmentHeader(LOG_A, 0, b"short"))


def test_a_snapshot_for_another_lsn_is_never_written() -> None:
    m = MemoryMedium()
    log = TenantLog(m, 1)
    list(log.recover()[1])
    log.finish_recovery()
    log.append(Delivered(-1, ()))
    with pytest.raises(ValueError, match="snapshot at"):
        log.roll(lambda lsn: empty_snapshot(lsn + 1))


# --- a failure at every write, rolls and snapshots included ------------------


def _scenario_values() -> list[float]:
    # Both checks' alerts fire, resolve and fire again.
    return [99.0, 99.0, 99.0, 10.0, 10.0, 10.0, 99.0, 99.0, 99.0]


def _run(m: MemoryMedium, returned: list[int], notifier: Notifier) -> TimeSeriesStore:
    returned.clear()
    store = _open(m, notifier=notifier)
    for t, value in enumerate(_scenario_values(), 1):
        store.append(CPU, t, value)
        returned.append(t)
    return store


def test_every_write_failure_during_rolls_and_snapshots_recovers() -> None:
    # The notifier fails its 2nd call: a delivery round stops halfway, the
    # rest is owed, and goes out a round later.
    reference = Notifier(fail_on=(2,))
    store = _run(MemoryMedium(), [], reference)
    decided = {_key(n) for n in (*reference.sent, *store.pending)}
    assert len(decided) > 4
    returned: list[int] = []

    def scenario(m: MemoryMedium) -> None:
        _run(m, returned, Notifier(fail_on=(2,))).close()

    def check(m: MemoryMedium) -> None:
        a, b = _fork(m)
        # (1) recovery succeeds, and (2) from the snapshot it rebuilds what
        # replaying the whole log does.
        checks, full = _checks(), _checks()
        with _open(a, checks, _down()) as subject, _open(b, full, _down(), log=FullReplay) as ref:
            assert _state(subject, checks) == _state(ref, full)
            durable = {r.lsn for r in subject._log.replay(0)}
            delivered = {
                _key(d)
                for r in subject._log.replay(0)
                if isinstance(r.event, Delivered)
                for d in r.event.deliveries
            }
            owed = {_key(n) for n in subject.pending}
            newest = {sid: x.timestamp for sid, _, x in subject.latest({})}
        # (3) nothing lost: every append that returned is there, and every
        # decision of a durable sample is delivered or owed.
        if returned:
            assert newest[SeriesId(1)] >= returned[-1]
        assert {k for k in decided if k[3] in durable} <= owed | delivered
        # (4) nothing invented: only samples the scenario made, only its decisions.
        assert set(newest.values()) <= set(range(1, len(_scenario_values()) + 1))
        assert owed <= decided

    assert for_each_failure(scenario, check) > 30


# --- owed is the same on every path ------------------------------------------


def _checked(store: TimeSeriesStore) -> list[Any]:
    return [(c.identity, c.states()) for c in series_checks(store)]


def _both(m: MemoryMedium, checks: Callable[[], Sequence[Projection]]) -> tuple[Any, ...]:
    """What a restart from snapshots owes and holds, and what a full replay does."""
    a, b = _fork(m)
    out = []
    for medium, log in ((a, TenantLog), (b, FullReplay)):
        with _open(medium, checks(), _down(), log=log) as s:
            out.append(([_plain(n) for n in s.pending], _checked(s)))
    return tuple(out)


def test_a_closing_supersedes_owed_decisions_held_in_a_snapshot() -> None:
    # The FIRING is owed and in the snapshot when the check is removed; its
    # closing supersedes it on both paths, and a re-add announces afresh.

    def hot() -> list[Check]:
        return [Check("hot", CPU, 50.0)]

    m = MemoryMedium()
    with _open(m, hot(), _down()) as s:
        fired = s.append(CPU, 1, 99.0)
        s.append(CPU, 2, 99.0)  # rolls: the snapshot holds the owed FIRING
    m = m.crash()
    assert [n.lsn for n in _snapshot_of(m, _segments(m)[-1]).pending] == [fired]
    with _open(m, [], _down()) as s:
        [closing] = s.pending
        assert isinstance(closing, CheckRemoved)
    m = m.crash()
    subject, replayed = _both(m, hot)
    assert subject == replayed
    pending = subject[0]
    assert [p[0] for p in pending] == ["CheckRemoved", "AlertTransition"]
    assert fired not in [p[6] for p in pending if p[0] == "AlertTransition"]  # its LSN


def test_a_subscribed_check_owes_nothing_across_a_restart() -> None:
    m = MemoryMedium()
    with _open(m, [], _down()) as s:
        s.append(CPU, 1, 1.0)
        s.subscribe(Check("hot", CPU, 50.0))
        s.append(CPU, 2, 99.0)  # owed live, and in the snapshot of this roll
        assert len(s.pending) == 1
    m = m.crash()
    assert len(_snapshot_of(m, _segments(m)[-1]).pending) == 1
    subject, replayed = _both(m, lambda: [Check("hot", CPU, 50.0)])
    assert subject == replayed
    # Not applied when it decided: nothing owed; configured now, it announces.
    assert [(p[0], p[5]) for p in subject[0]] == [("AlertTransition", Alert.State.FIRING)]


def test_decisions_at_one_lsn_go_out_in_the_same_order_live_and_replayed() -> None:
    # B is first in projection order but tracks only h1; A tracks both. In
    # the batch, h0 touches A first, so live drains A before B; replay
    # drains in check order, B before A. Pending is ordered by what a
    # notification is, (LSN, closings first, identity, group), so both agree.

    def checks() -> list[Check]:
        return [
            Check("b", {**CPU, "host": "h1"}, 50.0),
            Check("a", CPU, 50.0, independent_by=["host"]),
        ]

    m = MemoryMedium()
    with _open(m, checks(), _down(), segment_size=1 << 20) as s:
        s.append_batch([({**CPU, "host": "h0"}, 1, 99.0), ({**CPU, "host": "h1"}, 1, 99.0)])
        live = [_plain(n) for n in s.pending]
    assert [p[1] for p in live] == ["a", "a", "b"]
    subject, replayed = _both(m.crash(), checks)
    assert subject[0] == replayed[0] == live


def test_nothing_is_written_or_rolled_before_recovery_is_read() -> None:
    log = TenantLog(MemoryMedium(), 1)
    _, events = log.recover()
    with pytest.raises(RuntimeError, match="recovered event"):
        log.append(Delivered(-1, ()))
    with pytest.raises(RuntimeError, match="recovered event"):
        log.roll(empty_snapshot)
    with pytest.raises(RuntimeError, match="before finishing recovery"):
        log.finish_recovery()
    list(events)
    # Read, but not yet repaired: the reader may still refuse the log.
    with pytest.raises(RuntimeError, match="recovered event"):
        log.append(Delivered(-1, ()))
    log.finish_recovery()
    log.append(Delivered(-1, ()))


def test_a_refusal_keeps_the_partial_newest_segment() -> None:
    m = _rolled()
    names = _segments(m)
    # An older segment that doesn't follow its predecessor...
    entries = m._files[names[1]].entries
    lsn, rtype, payload = whole_records(m, names[1])[0]
    header = decode_segment_header(rtype, payload)
    entries[0] = (
        lsn,
        rtype,
        encode_segment_header(dataclasses.replace(header, prev_hash=bytes(32))),
    )
    # ...and a crash during a roll left a newest segment of a header only.
    active = whole_records(m, names[-1])
    end = active[-1][0] + HEADER_SIZE + len(active[-1][2])
    partial = m.open(f"wal/{end:020d}.seg", end)
    list(partial.recover())
    partial.append(rtype, encode_segment_header(SegmentHeader(LOG_A, end, bytes(32))))
    _refuses(m, "does not follow", checks=[], log=FullRead)


# --- the equivalence, as a state machine -------------------------------------

CONFIGS: list[Callable[[], list[Check]]] = [
    lambda: [Check("hot", CPU, 50.0, debounce=Duration(1))],
    lambda: [
        Check("hot", CPU, 50.0, debounce=Duration(1)),
        Check("flap", CPU, 50.0, debounce=Samples(2)),
    ],
    lambda: [
        Check("hot", CPU, 70.0),
        Check("flap", CPU, 50.0, debounce=Samples(2)),
    ],
    lambda: [
        Check("hot", CPU, 70.0),
        Check("late", CPU, 50.0, debounce=Samples(1)),
    ],
    lambda: [],
    # One alert per host (docs/adr/0028), and the subscribed check configured.
    lambda: [
        Check("hot", CPU, 50.0, debounce=Duration(1), independent_by=["host"]),
        _sub(),
    ],
    # A check that raises in a bad environment (problems as facts).
    lambda: [Check("hot", CPU, 50.0, debounce=Duration(1)), Fragile()],
    # Debounces counted in samples, 1 to 4 to fire and 4 to 1 to resolve,
    # one alert per host: a restart lands inside count windows of each length.
    *(
        lambda k=k: [
            Check(
                "hot",
                CPU,
                50.0,
                debounce=Samples(k),
                resolve_debounce=Samples(5 - k),
                independent_by=["host"],
            )
        ]
        for k in range(1, 5)
    ),
]


class Fragile(Check):
    """A check that raises while `Fragile.bad` (an out of memory, say): live, not
    on replay. Only its fact keeps it quarantined across a restart."""

    bad = False

    def __init__(self) -> None:
        super().__init__("fragile", CPU, 50.0)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if Fragile.bad:
            raise MemoryError("out of memory")
        return super().evaluate(current, sample)


def _sub() -> Check:
    """The check the machine subscribes at runtime; one config lists it too."""
    return Check("sub", CPU, 70.0, independent_by=["host"])


_SIZE = 200

# The HA configurations a restart picks from (docs/adr/0034): a timeout of
# 2 ms, so a replica silent for a few batches is taken over from (every
# batch is a ms); a longer one; HA off, which keeps the leaders; and another
# cluster label, which the pair's samples lack, so they are rejected.
HA_CONFIGS = [
    HAConfig(failover_timeout_ms=2),
    HAConfig(failover_timeout_ms=4),
    None,
    HAConfig(cluster_label="pair", failover_timeout_ms=2),
]


def _warming_from(check: Check, since: int) -> Check:
    """The reference's `check`: it ignores every sample before LSN `since`.

    Checks warm up from the hot tail (docs/adr/0040, "The hot tail"): a check
    that starts, by a config or a subscribe, sees the samples from the hot tail
    of that moment on, and a restart from a snapshot carries what it saw since.
    So the reference, which replays the whole log into every check
    (FullReplay), must hold back from each check the samples before its own
    start's hot tail: the simple model of the rule, per check. Options were one
    LSN for every check (the subject's checks started at different moments, so
    their memories begin at different LSNs) or comparing only checks whose
    memory is short (weaker: a section that lost old memory would pass).
    Wrapped on the instance, so the check keeps its type, its codec and its
    identity: the two stores' snapshots stay the same bytes.
    """
    apply = check.apply

    def apply_from(entry: Recorded) -> None:
        if isinstance(entry.event, SampleAppended) and entry.lsn < since:
            return
        apply(entry)

    vars(check)["apply"] = apply_from
    return check


def _taken_names(store: TimeSeriesStore) -> set[str]:
    """The check names `subscribe` refuses as taken: the active checks' and the
    quarantined ones' (a quarantined check's name stays taken)."""
    quarantined = (quarantined_check(q) for q in store.quarantined)
    return {c.name for c in (*store._checks, *quarantined)}


class SnapshotEquivalence(RuleBasedStateMachine):
    """Two stores in lockstep: one restarts from snapshots, the other replays the
    whole log. Same input, same checks: same notifications, the same check
    states and the same bytes. Config changes remove identities and bring
    them back; a check subscribed at runtime is closed or announced at the
    next start.

    Checks warm up from the hot tail: the reference's checks are each held to
    the hot tail of the moment they started (_warming_from, `since`), which
    the subject's checks reach by their own path (a warm-up from the hot
    tail, or a snapshot section that carries one).

    HA pairs too (docs/adr/0034): two clusters of replicas a and b send
    samples now and then, a little late or on time, so leaders are elected,
    silent ones taken over from, late samples refused (electing nothing),
    and restarts change the HA configuration. Both stores lead every
    cluster alike, and their snapshots, which carry the leaders, are the
    same bytes.

    Segment compaction too (the `compaction_*` rules: begin, slices, then
    commit or abort, with batches, rolls, restarts and crashes between
    them): the subject compacts its oldest compactable segment, the
    reference takes the same calls on a KeepingLog, which writes the same
    SegmentCompacted fact and keeps the `.seg`. "The same bytes" then means
    the same records: each `.col` expands to the reference's `.seg`
    (_logical), but for the open job's partial one. A store that compacted
    restarts, warms up, decides and audits as one that never did.
    """

    # The pair's series: cpu, so the checks see the leader's stream.
    PAIR = CPU

    def __init__(self) -> None:
        super().__init__()
        self.media = [MemoryMedium(), MemoryMedium()]
        self.notifiers = [Notifier(), Notifier()]
        self.config = 1
        self.ha = 0
        self.t = 0
        self.stores: list[TimeSeriesStore] = []
        # Identity -> the hot tail's start when its check last started: the
        # first sample the reference's check of it is to see.
        self.since: dict[str, int] = {}
        # The identities running in the stores: configured at the last
        # start, or subscribed since.
        self.running: set[str] = set()
        # Identity -> each check object of it the stores began, at a start
        # or a subscribe: (the log's end then, where its memory begins). A
        # snapshot section was written by the last one begun at or before
        # its LSN.
        self.incarnations: dict[str, list[tuple[int, int]]] = {}
        # The compaction open on both stores, begun and not yet committed,
        # aborted or cancelled: None between jobs, and after every start
        # (a closed store's job is gone; recovery resolves its `.col`).
        self.job: _Job | None = None
        self._start()

    def _checks(self) -> tuple[list[Any], list[Any]]:
        """This start's checks: the subject's, and the reference's held to the hot
        tail its state began at.

        As the subject's recovery decides, read from a copy of its log (the
        medium is left alone), before this start writes anything:
        - a check the newest snapshot has a section for, whose identity no
          ConfigApplied after the snapshot left out, is restored from it: its
          memory is that of the check object that wrote the section (the
          last one begun at or before the snapshot's LSN). That is not always the
          newest: a check subscribed, gone at a restart that wrote no
          ConfigApplied, and subscribed again, with no roll since, comes
          back to its first run's section. Subscribe writes nothing to the
          log that could tell the two apart; it is a test tool, and
          at-least-once delivery covers what the older memory may decide
          again. A check a config removed and a later one brought back,
          with no roll in between, is not restored (docs/adr/0040, "The hot
          tail"; _hold): the ConfigApplied that removed it follows the
          snapshot;
        - else one running before this start (configured at the last one,
          or subscribed since) goes on: it is quarantined, whose decisions
          before its L the subject keeps from the snapshot, or started with
          no roll since, so it warms up from the same hot tail again;
        - else it starts now, from the hot tail as it is.
        Options were keying on the sections alone (wrong for a quarantined
        check) or on running alone (wrong for one that comes back to a
        section); the incarnations are what both need.
        """
        log = TenantLog(_copy(self.media[0]), _SIZE)
        try:
            snapshot, events = log.recover()
            removed: set[str] = set()
            for entry in events:
                if isinstance(entry.event, ConfigApplied) and entry.lsn > snapshot.lsn:
                    removed |= snapshot.checks.keys() - set(entry.event.identities)
            log.finish_recovery()  # the active segment's end is known only then
            hot, end = log.hot_tail_start(), log.segments()[-1].end
        finally:
            log.close()
        subject, reference = CONFIGS[self.config](), CONFIGS[self.config]()
        froms = {}
        for check in subject:
            lives = self.incarnations.setdefault(check.identity, [])
            if check.identity in snapshot.checks and check.identity not in removed:
                # Begun at or before the snapshot's LSN: the last such
                # object wrote the section. Equality is an object begun at
                # the log's end with nothing written after it before the
                # roll that took the snapshot (a subscribe, then a delivery
                # that rolls a segment this start's own records filled: a
                # start never rolls, so the next delivery does). That
                # object was running when the snapshot was taken, so its
                # memory is the section's. An object begun after a roll is
                # past the snapshot's LSN: the log end counts the new
                # segment's header and snapshot records.
                froms[check.identity] = [h for at, h in lives if at <= snapshot.lsn][-1]
            elif check.identity in self.running:
                froms[check.identity] = lives[-1][1]
            else:
                froms[check.identity] = hot
            # This start's check object, whatever its memory: the sections
            # it writes at later rolls carry that memory.
            lives.append((end, froms[check.identity]))
        self.since = froms
        self.running = {c.identity for c in subject}
        return subject, [_warming_from(c, froms[c.identity]) for c in reference]

    def _start(self) -> None:
        checks = self._checks()
        self.stores = [
            _open(
                m,
                configured,
                n,
                segment_size=_SIZE,
                log=log,
                ha=HA_CONFIGS[self.ha],
            )
            for m, n, log, configured in zip(
                self.media, self.notifiers, (TenantLog, Reference), checks, strict=True
            )
        ]

    def _batch(self, values: list[float]) -> list[Any]:
        self.t += 1
        return [({**CPU, "host": f"h{i}"}, self.t, v) for i, v in enumerate(values)]

    # At least two hosts per batch: the independent_by=["host"] config then
    # always has several alerts to split into.
    @rule(values=st.lists(st.sampled_from([10.0, 60.0, 99.0, math.nan]), min_size=2, max_size=3))
    def append(self, values: list[float]) -> None:
        batch = self._batch(values)
        for store in self.stores:
            store.append_batch(batch)

    # Hosts h0-h2 are in batches; h3 never is, so a drop of it is a no-op,
    # which must write nothing on either path.
    @rule(number=st.integers(0, 3), note=st.sampled_from(["", "decommissioned"]))
    def drop(self, number: int, note: str) -> None:
        for store in self.stores:
            store.drop_series({"host": f"h{number}"}, note)

    # One sample of a replica: on time, or 1 ms late (out of order if the
    # leader already sent then, a duplicate if with the same value).
    @rule(
        cluster=st.sampled_from(["c1", "c2"]),
        replica=st.sampled_from(["a", "b"]),
        late=st.integers(0, 1),
        value=st.sampled_from([10.0, 99.0]),
    )
    def pair(self, cluster: str, replica: str, late: int, value: float) -> None:
        self.t += 1
        batch = [self._pair_sample(cluster, replica, late, value)]
        for store in self.stores:
            store.append_batch(batch)

    def _pair_sample(self, cluster: str, replica: str, late: int, value: float) -> tuple[Any, ...]:
        labels = {**self.PAIR, "gregoreo_cluster": cluster, "__replica__": replica}
        return labels, self.t - late, value

    @rule()
    def notifier_goes_down_or_up(self) -> None:
        for n in self.notifiers:
            n.down = not n.down

    # A batch in a bad environment: the fragile check, when configured,
    # raises in apply on both stores at the same LSN, and is quarantined
    # with a fact. Only that fact keeps it out after a restart.
    @rule(values=st.lists(st.sampled_from([10.0, 60.0, 99.0]), min_size=2, max_size=3))
    def raise_in_apply(self, values: list[float]) -> None:
        Fragile.bad = True
        try:
            self.append(values)
        finally:
            Fragile.bad = False

    @rule()
    def subscribe(self) -> None:
        # Added at runtime, in no ConfigApplied: at the next start it is
        # closed if its FIRING went out, or announced if configured then.
        subject, reference = self.stores
        if "sub" not in _taken_names(subject):
            # It starts now, from the subject's hot tail; the reference's
            # log says the whole log is its hot tail, so the check itself
            # holds back what is before (_warming_from).
            hot = subject._log.hot_tail_start()
            end = subject._log.segments()[-1].end
            self.incarnations.setdefault(_sub().identity, []).append((end, hot))
            self.since[_sub().identity] = hot
            self.running.add(_sub().identity)
        for store in self.stores:
            if "sub" not in _taken_names(store):
                since = self.since[_sub().identity]
                store.subscribe(_sub() if store is subject else _warming_from(_sub(), since))

    # Compaction, a step at a time, as the writer thread will take it between
    # batches (compactor.py): begin, slices, then commit or abort, each its own
    # rule, so batches, rolls, retention, restarts and crashes land while a
    # job is open. The subject builds a `.col`; the reference takes the same
    # calls (KeepingLog): the same answers, the same fact at the same LSN,
    # its `.seg` kept. Built in this process, as the Compactor's child will
    # build it. Options were one rule for a whole job (compact_inline: no
    # interleaving, so a store that forgot an open job at a retention delete
    # passed) or these.
    @precondition(lambda self: self.job is None)
    @rule()
    def compaction_begin(self) -> None:
        subject, reference = self.stores
        start = subject.compactable()
        assert reference.compactable() == start
        if start is None:
            return
        built = []
        for store in self.stores:
            log = tenant_log(store)
            built.append(compacted.build(log.log_id, start, read_segment(log._medium, start)))
            assert store.compaction_begin(start)
        self.job = _Job(start, built)

    # A slice of one record, or the rest: a job ends whole often enough to
    # commit, and stays open across other rules often enough to meet them.
    @precondition(lambda self: self.job is not None and not self.job.whole)
    @rule(size=st.sampled_from([1, None, None]))
    def compaction_write(self, size: int | None) -> None:
        job = self.job
        assert job is not None  # the precondition
        end = len(job.built[0].records) if size is None else job.written + size
        done = [
            store.compaction_write(job.start, b.records[job.written : end])
            for store, b in zip(self.stores, job.built, strict=True)
        ]
        assert done[0] == done[1]
        # False only when retention deleted the segment under the job.
        assert done[0] == (job.start in _starts_of(self.stores[0]))
        if done[0]:
            job.written = min(end, len(job.built[0].records))
        else:
            self.job = None

    # Commit: the slices not written yet, in one write, then the commit,
    # with the builder's hash or a wrong one. It succeeds exactly when the
    # job is still open and the hash honest. Options were a commit only
    # after compaction_write had written every slice (a job then takes
    # three rules in a row among a dozen, and most runs committed none) or
    # this. (A commit of a `.col` cut short is the unit tests'.)
    @precondition(lambda self: self.job is not None)
    @rule(honest=st.sampled_from([True, True, False]))
    def compaction_commit(self, honest: bool) -> None:
        started = self.job
        assert started is not None  # the precondition
        if not started.whole:
            self.compaction_write(None)
            if self.job is None:  # cancelled by retention: nothing to commit
                return
        job, self.job = self.job, None
        assert job is not None  # not cancelled: checked above
        open_ = job.start in _starts_of(self.stores[0])
        done = []
        for store, b in zip(self.stores, job.built, strict=True):
            hashed = b.physical_hash if honest else bytes(x ^ 0xFF for x in b.physical_hash)
            done.append(store.compaction_commit(job.start, hashed))
        assert done[0] == done[1]
        assert done[0] == (open_ and honest)

    # Abort, at any point of the job: the `.seg` kept, on both alike.
    @precondition(lambda self: self.job is not None)
    @rule()
    def compaction_abort(self) -> None:
        job, self.job = self.job, None
        assert job is not None  # the precondition
        for store in self.stores:
            store.compaction_abort(job.start)

    @rule()
    def deliver(self) -> None:
        for store in self.stores:
            store.deliver()

    @rule(config=st.integers(0, len(CONFIGS) - 1), ha=st.integers(0, len(HA_CONFIGS) - 1))
    def restart(self, config: int, ha: int = 0) -> None:
        # The live answer is what a restart at the same moment answers
        # (live equals restart, ADR 0029): the clock (self.t) doesn't move across it. Exact, on
        # each store; the retention machine inherits it, where retention
        # deleted and evicted before the restart.
        before = [_latest(store) for store in self.stores]
        for store in self.stores:
            store.close()
        self.config = config
        self.ha = ha
        self.job = None  # closed with the stores; the restart resolves its `.col`
        self._start()
        assert [_latest(store) for store in self.stores] == before

    @rule(
        values=st.lists(st.sampled_from([10.0, 99.0]), min_size=1, max_size=3),
        n=st.integers(1, 12),
        torn=st.booleans(),
    )
    def crash_during_a_batch(self, values: list[float], n: int, torn: bool) -> None:
        batch = self._batch(values)
        for m, store in zip(self.media, self.stores, strict=True):
            m.fail_after(n, torn=torn)
            with contextlib.suppress(SimulatedCrash):
                store.append_batch(batch)
            m._appends_until_failure = None  # not reached: disarm
        self.media = [m.crash() for m in self.media]
        self.job = None  # lost with the process; the restart resolves its `.col`
        self._start()

    @invariant()
    def the_same(self) -> None:
        subject, reference = self.stores
        sent = [[_plain(n) for n in notifier.sent] for notifier in self.notifiers]
        assert sent[0] == sent[1]
        assert [_plain(n) for n in subject.pending] == [_plain(n) for n in reference.pending]
        assert _checked(subject) == _checked(reference)
        # The audit too (docs/adr/0031): the same entries, and since the two
        # media must hold the same bytes, the same audit file.
        assert list(subject.audit()) == list(reference.audit())
        # Compacted or not, the same records: each `.col` expands to the
        # `.seg` the reference keeps.
        assert _logical(self.media[0], self._open_job()) == _logical(self.media[1])
        assert _leaders(subject) == _leaders(reference)
        assert subject.problems() == reference.problems()
        assert _quarantined(subject) == _quarantined(reference)

    # A whole job in one step, beside the split rules: what most later steps
    # should meet is committed `.col` segments, and a job spread over the
    # rules above is often ended by a restart first (a few commits per 100
    # runs, against about a hundred with this rule).
    @precondition(lambda self: self.job is None)
    @rule()
    def compact(self) -> None:
        self.compaction_begin()
        if self.job is not None:
            self.compaction_commit(True)

    def _open_job(self) -> int | None:
        return None if self.job is None else self.job.start

    @override
    def teardown(self) -> None:
        for store in self.stores:
            store.close()


@dataclasses.dataclass
class _Job:
    """A compaction the machine has open on both stores: what each built of the
    segment (the same records; built per store, from its own `.seg`), and how
    many records have been written so far."""

    start: int
    built: list[compacted.Built]
    written: int = 0

    @property
    def whole(self) -> bool:
        """Every record written: one more write would follow the end (a ValueError)."""
        return self.written == len(self.built[0].records)


def _latest(store: TimeSeriesStore) -> list[tuple[Any, ...]]:
    """`latest({})`, each value by its bits: a NaN (the machine writes them) is
    never == itself, and two NaN payloads are different samples."""
    return [(i, k, x.timestamp, struct.pack("<d", x.value)) for i, k, x in store.latest({})]


def _starts_of(store: TimeSeriesStore) -> set[int]:
    return {s.start for s in store._log.segments()}


def _quarantined(store: TimeSeriesStore) -> list[Any]:
    return [(quarantined_check(q).identity, q.lsn, q.error) for q in store.quarantined]


def _leaders(store: TimeSeriesStore) -> tuple[Any, ...]:
    """Who leads each HA cluster since when, and by which configuration."""
    return store._ha.table(), store._ha.config


TestSnapshotEquivalence = SnapshotEquivalence.TestCase
TestSnapshotEquivalence.settings = settings(max_examples=100, stateful_step_count=30, deadline=None)


def test_the_state_machine_sees_rolls_snapshots_and_restarts() -> None:
    # The machine is only as good as what it reaches: rolls must happen
    # within a run of a few batches at its segment size.
    machine = SnapshotEquivalence()
    for _ in range(6):
        machine.append([99.0, 10.0, 60.0])
    for store in machine.stores:
        store.close()
    machine.config = 2
    machine._start()  # a restart, from the snapshots
    machine.the_same()
    assert len(_segments(machine.media[0])) > 2
    # Config 2's "hot" is a new identity: it warmed up from a hot tail past
    # the log's first samples, on both paths alike.
    assert machine.since[CONFIGS[2]()[0].identity] > 0
    machine.teardown()


def test_the_state_machine_closes_a_subscribed_check_on_both_paths() -> None:
    # What the subscribe rule is there for: a runtime check whose FIRING went
    # out, not configured at the next start, is closed by both stores alike.
    machine = SnapshotEquivalence()
    machine.subscribe()
    machine.append([99.0, 10.0])
    machine.the_same()
    machine.restart(0)
    machine.the_same()
    for notifier in machine.notifiers:
        # flap leaves with config 0 too; sub was in no config at all.
        assert [n.check for n in notifier.sent if isinstance(n, CheckRemoved)] == ["flap", "sub"]
    machine.teardown()


def test_the_state_machine_drops_series_on_both_paths() -> None:
    # A drop closes h0's alert on both paths, and a restart from a snapshot
    # taken after it holds neither the series nor its alert.
    machine = SnapshotEquivalence()
    machine.restart(5)
    machine.append([99.0, 10.0])
    machine.append([99.0, 10.0])
    machine.drop(0, "decommissioned")
    machine.the_same()
    machine.drop(3, "")  # nothing matches
    machine.the_same()
    machine.restart(5)
    machine.the_same()
    for notifier in machine.notifiers:
        closed = [n for n in notifier.sent if getattr(n, "cause", None) is Cause.SERIES_DROPPED]
        assert {(n.check, dict(n.group.pairs)["host"]) for n in closed} == {
            ("hot", "h0"),
            ("sub", "h0"),
        }
    machine.teardown()


def test_the_state_machine_splits_alerts_by_host_on_both_paths() -> None:
    # The independent_by config: h0's and h1's alerts fire and resolve on
    # their own, and both stores tell the same, across a restart.
    machine = SnapshotEquivalence()
    machine.restart(5)
    for values in ([99.0, 10.0], [99.0, 10.0], [10.0, 99.0], [10.0, 99.0]):
        machine.append(values)
        machine.the_same()
    machine.restart(5)
    machine.the_same()
    for notifier in machine.notifiers:
        hot = [n for n in notifier.sent if not isinstance(n, CheckRemoved) and n.check == "hot"]
        assert [(dict(n.group.pairs), n.to_state) for n in hot] == [
            ({"host": "h0"}, Alert.State.FIRING),
            ({"host": "h0"}, Alert.State.OK),
            ({"host": "h1"}, Alert.State.FIRING),
        ]
    machine.teardown()


def test_snapshot_and_full_replay_agree_on_leaders() -> None:
    # What the pair rule is there for: an election, a takeover after a
    # silence, a refused late sample, across restarts that change the HA
    # configuration, on both paths alike.
    machine = SnapshotEquivalence()
    machine.pair("c1", "a", 0, 99.0)
    machine.pair("c2", "b", 0, 10.0)
    for _ in range(3):
        machine.pair("c1", "b", 0, 99.0)  # a is silent: b takes over c1
    machine.pair("c1", "a", 1, 10.0)  # late and a non-leader's: dropped
    machine.the_same()
    machine.restart(1, 1)  # from the snapshots, with a longer timeout
    machine.the_same()
    for store in machine.stores:
        assert store._ha.table() == {"c1": ("b", 5), "c2": ("b", 2)}
        changes = [r.event for r in store._log.replay(0) if isinstance(r.event, HALeaderChanged)]
        assert [(c.cluster, c.previous, c.leader) for c in changes] == [
            ("c1", None, "a"),
            ("c2", None, "b"),
            ("c1", "a", "b"),
        ]
    machine.restart(1, 2)  # HA off: the leaders stay
    machine.restart(1, 3)  # another cluster label: the pair's samples are refused
    machine.pair("c1", "b", 0, 99.0)
    machine.the_same()
    for store in machine.stores:
        assert store._ha.table() == {"c1": ("b", 5), "c2": ("b", 2)}
    assert len(_segments(machine.media[0])) > 1
    machine.teardown()


def test_the_state_machine_quarantines_alike_from_a_snapshot_and_from_the_whole_log() -> None:
    # What the raise_in_apply rule is there for: the fragile check raises
    # live only, then both stores restart from logs that roll and snapshot.
    machine = SnapshotEquivalence()
    machine.restart(6)
    machine.append([99.0, 10.0])
    machine.raise_in_apply([10.0, 10.0])
    machine.notifier_goes_down_or_up()
    for _ in range(4):
        machine.append([99.0, 10.0])
    machine.the_same()
    machine.restart(6)
    machine.the_same()
    for store in machine.stores:
        assert [i for i, *_ in _quarantined(store)] == [Fragile().identity]
        assert sorted(p.kind for p in store.problems()) == ["check_quarantined", "delivery_failing"]
    assert len(_segments(machine.media[0])) > 2
    machine.teardown()


def test_the_state_machine_compacts_on_one_path_only() -> None:
    # What the compact rule is there for: the subject's older segments
    # become `.col`, the reference's stay `.seg` under the same facts, and
    # both restart into the same state, from a snapshot and from the whole
    # log, with a check that warms up over compacted history.
    machine = SnapshotEquivalence()
    for _ in range(8):
        machine.append([99.0, 10.0, 60.0])
    machine.compact()
    machine.compact()
    machine.the_same()
    cols = [n for n in _segments(machine.media[0]) if n.endswith(".col")]
    assert len(cols) == 2
    assert not [n for n in _segments(machine.media[1]) if n.endswith(".col")]
    machine.restart(2)  # a new identity: it warms up from the hot tail
    machine.the_same()
    machine.crash_during_a_batch([99.0, 99.0], 3, True)
    machine.the_same()
    machine.compact()
    machine.restart(1)
    machine.the_same()
    machine.teardown()


class _Asked(Check):
    """A check that lists which of its methods the store called, in order."""

    def __init__(self) -> None:
        super().__init__("hot", CPU, 50.0)
        self.asked: list[str] = []

    @override
    def apply(self, entry: Recorded[Any]) -> None:
        self.asked.append("apply")
        super().apply(entry)

    @override
    def batch(self) -> CheckBatch:
        self.asked.append("batch")
        return super().batch()

    @override
    def drain(self) -> list[AlertTransition]:
        self.asked.append("drain")
        return super().drain()

    @override
    def decided(self) -> list[Decision]:
        self.asked.append("decided")
        return super().decided()

    @override
    def restore(self, data: bytes, labels: Mapping[SeriesId, Labels]) -> None:
        self.asked.append("restore")
        super().restore(data, labels)


def test_a_check_held_until_its_snapshot_is_asked_nothing_before_its_restore() -> None:
    # A check the snapshot has a section for sits out of replay until the
    # snapshot's LSN (docs/adr/0027): out of dispatch, and out of every list
    # of the store's checks, so nothing replay does before that LSN (a drain,
    # a drop's closings, a mismatch) reaches it. Its first call is `restore`.
    m = MemoryMedium()
    with _open(m, [Check("hot", CPU, 50.0)], _down()) as s:
        s.append(CPU, 1, 99.0)
        s.append({**CPU, "host": "a"}, 2, 99.0)
        s.drop_series({"host": "a"}, "gone")
        s.append(CPU, 3, 10.0)  # rolls: the newest snapshot holds a section of hot
    m = m.crash()
    assert "hot@" + Check("hot", CPU, 50.0).version in _snapshot_of(m, _segments(m)[-1]).checks
    asked = _Asked()
    with _open(m, [asked], _down()):
        pass
    assert asked.asked[0] == "restore", asked.asked


def test_a_check_back_from_its_hold_keeps_its_configured_place() -> None:
    # A check held until its snapshot comes back in configured order, before
    # a check configured after it that sat out nothing (new in the config,
    # no section). Seen where the store's order of checks is observable: a
    # series defined in a batch goes to the checks in that order, so two
    # checks raising at its first sample are quarantined in that order.
    m = MemoryMedium()
    with _open(m, [Buggy("held", CPU, 50.0)], _down()) as s:
        s.append(CPU, 1, 99.0)
        s.append(CPU, 2, 10.0)
        s.append(CPU, 3, 10.0)
    assert "held@" + Buggy("held", CPU, 50.0).version in _snapshot_of(m, _segments(m)[-1]).checks
    checks = [Buggy("held", CPU, 50.0), Buggy("new", CPU, 50.0)]
    with _open(m.crash(), checks, _down()) as s:
        s.append({**CPU, "host": "b"}, 4, 13.0)
        assert [q.projection for q in s.quarantined] == checks
