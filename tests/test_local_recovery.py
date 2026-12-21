"""A start reads only local state: the catalog, the audit and the hot tail.

docs/adr/0042, "The local start, step by step": a start replays from the hot
tail's start (the newest closed segment, H), reads only H and the active
segment (A), and checks every older segment against the manifest in A's
snapshot, advanced by the facts after it, by name, form and size, without
reading it. What it can't see without reading (a segment replaced by another of
the same size, outside the hot tail) is `verify`'s job.

The oracle is the full read (`TenantLog(full_read=True)`): today's
recovery, which reads every retained segment. A local start answers as it
does, and as the live store does (live equals restart), at every step of
the equivalence machine below.
"""

import contextlib
import dataclasses
import functools
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any, override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.control import currently_in_test_context
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from gregoreo.facts.domain import Labels, Projection, Recorded, Sample, SeriesDefined
from gregoreo.facts.domain.checks import Check, Duration
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, SegmentHeader, encode_segment_header
from gregoreo.facts.infrastructure.medium import (
    Medium,
    MemoryMedium,
    MemoryRecordFile,
    RecordFile,
    SimulatedCrash,
)
from gregoreo.facts.infrastructure.tenant_log import (
    SegmentReader,
    TenantLog,
    base_of,
    compacted_name,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import open_tenant_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.verify import verify_log
from tests import medium_tools, restart_tools
from tests.stores import (
    compact_inline,
    copied,
    holds,
    log_of,
    open_disk_store,
    open_full_read_store,
    open_test_tenant_store,
    read_segment,
    tenant_log,
    whole_records,
    with_log,
)

SIZE = 128
TTL = 1000
LOG, OTHER = bytes(16), bytes([7]) * 16
CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}


class Clock:
    def __init__(self, now: int = 10_000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def _store(
    m: Medium,
    *,
    clock: Callable[[], int] | None = None,
    retention: Retention | None = None,
    projections: Iterable[Projection] = (),
    full_read: bool = False,
    log_id: bytes = LOG,
    segment_size: int = SIZE,
) -> TimeSeriesStore:
    log = TenantLog(m, segment_size, new_log_id=lambda: log_id, full_read=full_read)
    try:
        return with_log(
            TimeSeriesStore(
                log, list(projections), None, clock=clock or Clock(), retention=retention
            ),
            log,
            m,
        )
    except BaseException:
        log.close()
        raise


def _resend(store: TimeSeriesStore, labels: Mapping[str, Any], t: int, value: float) -> str:
    """What the store answers a resend: "duplicate", why it is refused, or "new" if
    it was written. A batch like any other: it ends in a delivery round and
    may roll, so a store is asked last, after all that is read of it."""
    result = store.append_batch([(labels, t, value)])
    if result.rejected:
        return type(result.rejected[0][1]).__name__
    return "duplicate" if result.duplicates else "new"


def _answers(
    store: TimeSeriesStore, resends: Iterable[tuple[Mapping[str, Any], int, float]] = ()
) -> tuple[Any, ...]:
    return (
        store.latest({}),
        store.read_series({}, -(2**62), 2**62),
        tuple(_resend(store, *r) for r in resends),
    )


class Built:
    """A store written through rolls, two hosts per batch, one ms per batch."""

    def __init__(
        self, *, log_id: bytes = LOG, value: float = 1.0, retention: Retention | None = None
    ) -> None:
        self.m = MemoryMedium()
        self.clock = Clock()
        self.value = value
        self.store = _store(self.m, clock=self.clock, retention=retention, log_id=log_id)

    @property
    def log(self) -> TenantLog:
        return tenant_log(self.store)

    def write(self, labels: Mapping[str, Any] = CPU) -> None:
        t = self.clock.now
        self.store.append_batch([({**labels, "host": h}, t, self.value) for h in "ab"])
        self.clock.now += 1

    def roll(self) -> None:
        # By the active segment's start, not the count: a roll's retention
        # may delete as many as it adds.
        active = self.log.segments()[-1].start
        while self.log.segments()[-1].start == active:
            self.write()


@functools.cache
def _base(log_id: bytes = LOG, value: float = 1.0, fork: float | None = None) -> SimpleNamespace:
    """A log of eight closed segments after a TTL pass, two of them compacted, and
    twins of it taken along the way. The same writes whatever the arguments,
    so every twin's segments start at the same LSNs and have the same sizes:
    `log_id` makes another log of it, `value` another history of the same
    log, and `fork` a history that parts from this one inside H only.

    - `m`: the log as a restart finds it. H and A are the last two segments; A
      holds no event (the last write rolled). The TTL pass's deletion facts
      and both compactions' facts lie in segments older than H, so a local
      start learns of them from the manifest alone.
    - `before_ttl`: before the TTL pass, so with segment 0, deleted since.
    - `before_compaction`: with the `.seg` of each segment `m` holds as a `.col`.
    - `col_twin`: with a `.col` of the oldest segment `m` holds as a `.seg`.
    """
    b = Built(log_id=log_id, value=value, retention=Retention(ttl_ms=TTL))
    b.roll()
    b.roll()
    # The rest half a TTL later: the TTL pass below deletes the two oldest
    # alone, and nothing else for as long as these tests write.
    b.clock.now += TTL // 2
    while len(b.log.segments()) < 9:
        b.roll()
    before_ttl = copied(b.m)
    # Past the TTL for the two oldest segments: the next roll's pass deletes them.
    newest = b.log.segments()[1].newest_timestamp
    assert newest is not None  # the segment holds samples
    b.clock.now = newest + TTL + 1
    b.roll()
    before_compaction = copied(b.m)
    compacted_starts = [compact_inline(b.store), compact_inline(b.store)]
    b.roll()
    if fork is not None:
        b.value = fork  # what H holds from here on, the same size
    b.roll()
    m = copied(b.m)
    segments = b.log.segments()
    assert compact_inline(b.store) == segments[2].start  # a .col `m` holds as a .seg
    col_twin = copied(b.m)
    b.store.close()
    *older, hot, active = (s.start for s in segments)
    assert [s.compacted for s in segments[:3]] == [True, True, False]
    assert compacted_starts == older[:2]
    return SimpleNamespace(
        m=m,
        before_ttl=before_ttl,
        before_compaction=before_compaction,
        col_twin=col_twin,
        older=older,
        hot=hot,
        active=active,
    )


def _config(**retention: Any) -> Config:
    return Config(Retention(ttl_ms=TTL, **retention), SIZE, ())


# --- a start reads the hot tail only ----------------------------------------------------


class _Spying:
    """A medium over `medium` that records which files are read (`read` and
    `recover`) and how many records each gave."""

    def __init__(self, medium: MemoryMedium) -> None:
        self._medium = medium
        self.reads: set[str] = set()
        self.records: Counter[str] = Counter()

    def names(self) -> list[str]:
        return self._medium.names()

    def delete(self, name: str) -> None:
        self._medium.delete(name)

    def size(self, name: str) -> int:
        return self._medium.size(name)

    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        file = self._medium.open(name, base)
        for method in ("read", "recover"):
            real = getattr(file, method)

            def spied(
                *args: Any, real: Callable[..., Any] = real, name: str = name, **kwargs: Any
            ) -> Iterator[Any]:
                self.reads.add(name)
                for record in real(*args, **kwargs):
                    self.records[name] += 1
                    yield record

            setattr(file, method, spied)
        return file


def test_a_start_reads_only_the_hot_tail() -> None:
    base = _base()
    m = _Spying(copied(base.m))
    catalogs = {n for n in m.names() if n.startswith("series.")}
    store = _store(m, clock=Clock(10**6), retention=Retention(ttl_ms=10**9))
    try:
        hot, active = segment_name(base.hot), segment_name(base.active)
        assert m.reads == {*catalogs, AUDIT, hot, active}
        # Older segments were there to be read, in both forms.
        names = set(m.names())
        assert compacted_name(base.older[0]) in names and segment_name(base.older[-1]) in names
    finally:
        store.close()


def _reads_at_start(closed: int) -> int:
    """The segment records a start reads, of a log with `closed` closed segments."""
    b = Built()
    while len(b.log.segments()) <= closed:
        b.roll()
    b.write()
    b.write()
    m = _Spying(copied(b.m))
    b.store.close()
    _store(m).close()
    return sum(count for name, count in m.records.items() if name.startswith("wal/"))


def test_start_reads_constant_in_the_ttl() -> None:
    # Segment records only: the audit is read whole at every start, and it
    # grows with the log's lifetime, not with the TTL (out of scope here).
    assert _reads_at_start(4) == _reads_at_start(40)


# --- refusals: exit 65, the medium as found ---------------------------------------------


def _refused(m: MemoryMedium, match: str) -> None:
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        open_tenant_store(m, _config(), restart_tools.down(), Clock())
    assert medium_tools.files(m) == before


def test_the_base_log_starts() -> None:
    # Every refusal below is of one change to this log, which starts as it is.
    m = copied(_base().m)
    open_tenant_store(m, _config(), restart_tools.down(), Clock()).close()


def test_refuses_a_segment_missing_from_the_middle() -> None:
    base = _base()
    m = copied(base.m)
    middle = base.older[3]
    m.delete(segment_name(middle))
    _refused(m, f"segment {middle}: the manifest lists")


def test_refuses_a_segment_missing_from_the_front() -> None:
    base = _base()
    m = copied(base.m)
    m.delete(compacted_name(base.older[0]))
    _refused(m, f"segment {base.older[0]}: the manifest lists")


def test_refuses_an_extra_segment() -> None:
    # The oldest segment the TTL deleted, put back: its fact lies outside the
    # hot tail, so no crash leaves it, and the manifest doesn't list it.
    base = _base()
    m = copied(base.m)
    name = segment_name(0)
    assert name not in m.names()
    m.replace(name, base.before_ttl.content(name), base_of(name))
    _refused(m, "segment 0 is on the medium, yet the manifest doesn't list it")


def test_refuses_a_col_replaced_by_its_seg() -> None:
    base = _base()
    m = copied(base.m)
    start = base.older[0]
    m.delete(compacted_name(start))
    m.replace(segment_name(start), base.before_compaction.content(segment_name(start)), start)
    _refused(m, f"segment {start} was compacted, but its .col is missing")


@pytest.mark.parametrize("form", ["seg", "col"])
def test_refuses_an_older_segment_of_another_size(form: str) -> None:
    # Cut short by its last record, every record left valid: a local start
    # reads nothing of it, its size alone differs from the manifest's. (The
    # full read would say where it ends, or that the `.col` is unfinished.)
    base = _base()
    m = copied(base.m)
    names = {segment_name(s) if form == "seg" else compacted_name(s): s for s in base.older}
    name, start = next((n, s) for n, s in names.items() if n in m.names())
    size = m.size(name)
    m.replace(name, m.content(name)[:-1], base_of(name))
    _refused(m, f"segment {start}: the manifest lists {name} of {size} bytes")


def test_refuses_a_seg_replaced_by_its_col() -> None:
    base = _base()
    m = copied(base.m)
    start = base.older[2]
    m.delete(segment_name(start))
    m.replace(compacted_name(start), base.col_twin.content(compacted_name(start)))
    _refused(m, f"segment {start} is only a .col, yet no fact says it was compacted")


def test_refuses_a_manifest_from_another_log() -> None:
    # The active segment, so its snapshot's manifest, of another log: the
    # same writes, another id. Refused by its header.
    base, other = _base(), _base(log_id=OTHER)
    assert other.active == base.active
    m = copied(base.m)
    name = segment_name(base.active)
    m.replace(name, other.m.content(name), base_of(name))
    _refused(m, f"segment {base.active} belongs to another log")


def test_refuses_a_manifest_from_a_fork_of_this_log() -> None:
    # The same id, a history that parts from this one inside H: the active
    # segment's manifest names a hot tail this log doesn't hold.
    base, fork = _base(), _base(fork=2.0)
    assert (fork.hot, fork.active) == (base.hot, base.active)
    m = copied(base.m)
    name = segment_name(base.active)
    m.replace(name, fork.m.content(name), base_of(name))
    _refused(m, f"segment {base.active} does not follow the one before it")


def _rewrite_head(m: MemoryMedium, start: int, payloads: Sequence[bytes]) -> None:
    """Segment `start`, which holds no event, written again with these snapshot
    payloads: each record valid, the LSNs its own (as a writer would have)."""
    reader = SegmentReader(m.open(segment_name(start), start).recover(cut=False))
    assert reader.read_head()
    assert reader.header is not None
    assert reader.end == start + m.size(segment_name(start))  # no event after the head
    m.delete(segment_name(start))
    file = m.open(segment_name(start), start)
    list(file.recover())
    file.append(RecordType.SEGMENT_HEADER, encode_segment_header(reader.header))
    for payload in payloads:
        file.append(RecordType.SNAPSHOT, payload)
    file.append(RecordType.SNAPSHOT_END, b"")


def _head_payloads(m: MemoryMedium, start: int) -> list[bytes]:
    reader = SegmentReader(m.open(segment_name(start), start).recover(cut=False))
    assert reader.read_head() and reader.snapshot is not None
    return reader.snapshot


def test_refuses_a_truncated_manifest() -> None:
    # The active head without its manifest's first entry, CRC-valid: the
    # oldest file would be extra, and the manifest isn't the hot tail's.
    base = _base()
    m = copied(base.m)
    head = snapshot_codec.decode(_head_payloads(m, base.active))
    cut = dataclasses.replace(head, manifest=head.manifest[1:])
    _rewrite_head(m, base.active, snapshot_codec.encode(cut))
    _refused(m, f"the manifest in segment {base.active}'s snapshot disagrees")


def test_refuses_a_cut_snapshot() -> None:
    # The snapshot's bytes cut, every record still valid: the codec refuses them.
    base = _base()
    m = copied(base.m)
    *payloads, last = _head_payloads(m, base.active)
    _rewrite_head(m, base.active, [*payloads, last[:-8]])
    _refused(m, "snapshot")


def _in_place(
    m: MemoryMedium,
    start: int,
    header: SegmentHeader | None = None,
    snapshot: Snapshot | None = None,
) -> None:
    """Segment `start`'s head rewritten in place, each record valid and of the same
    size as before, so no LSN after it moves."""
    entries = m.content(segment_name(start))
    whole = whole_records(m, segment_name(start))
    if header is not None:
        lsn, rtype, payload = whole[0]
        new = encode_segment_header(header)
        assert len(new) == len(payload)
        entries[0] = (lsn, rtype, new)
    if snapshot is not None:
        payloads = snapshot_codec.encode(snapshot)
        old = whole[1 : 1 + len(payloads)]
        assert [(t, len(p)) for _, t, p in old] == [(RecordType.SNAPSHOT, len(p)) for p in payloads]
        entries[1 : 1 + len(payloads)] = [
            (e[0], e[1], p) for e, p in zip(old, payloads, strict=True)
        ]
    m.replace(segment_name(start), entries, start)


def test_refuses_a_hot_tail_whose_prev_hash_is_not_its_manifest_s() -> None:
    # H's PREV_HASH against the chain hash its own snapshot lists for the
    # segment before it: the one link of the chain into what a local start
    # doesn't read. (A's PREV_HASH would refuse H's new hash too, later.)
    base = _base()
    m = copied(base.m)
    reader = SegmentReader(m.open(segment_name(base.hot), base.hot).recover(cut=False))
    assert reader.read_head() and reader.header is not None
    _in_place(m, base.hot, header=dataclasses.replace(reader.header, prev_hash=bytes(32)))
    _refused(m, f"segment {base.hot} does not follow the one before it")


def test_refuses_a_hot_tail_whose_manifest_does_not_end_at_it() -> None:
    base = _base()
    m = copied(base.m)
    head = snapshot_codec.decode(_head_payloads(m, base.hot))
    last = head.manifest[-1]
    moved = dataclasses.replace(last, end=last.end - 1, size=last.size - 1)
    _in_place(
        m, base.hot, snapshot=dataclasses.replace(head, manifest=(*head.manifest[:-1], moved))
    )
    _refused(m, f"segment {base.hot}'s snapshot does not list the segment before it")


def test_replay_starts_at_a_segment_or_below_the_log() -> None:
    # What recover read and checked is what the store replays; below the
    # oldest segment, the whole retained log, as a full read recovers it; a
    # start inside a segment is no start.
    base = _base()
    full = TenantLog(copied(base.m), SIZE, full_read=True)
    try:
        every = list(full.recover()[1])
    finally:
        full.close()
    log = TenantLog(copied(base.m), SIZE)
    try:
        events = list(log.recover()[1])
        assert list(log.replay(base.hot)) == events
        assert len(every) > len(events)
        assert list(log.replay(0)) == every
        with pytest.raises(ValueError, match=f"no segment starts at {base.hot + 1}"):
            next(log.replay(base.hot + 1))
    finally:
        log.close()


def test_an_older_segment_of_another_log_is_found_by_its_first_reader() -> None:
    # Another log's segment of the same start and size, put in place of an
    # older one: a local start checks name, form and size only, so it
    # starts; the first read checks the header and refuses it. (Its records
    # and the chain through it are `verify`'s.)
    base, other = _base(), _base(log_id=OTHER)
    start = next(s for s in base.older if segment_name(s) in base.m.names())
    m = copied(base.m)
    m.replace(segment_name(start), other.m.content(segment_name(start)), start)
    assert m.size(segment_name(start)) == base.m.size(segment_name(start))
    before = medium_tools.files(m)
    store = _store(m)
    try:
        with pytest.raises(WALCorrupted, match=f"segment {start} belongs to another log"):
            list(store.read_series({}, -(2**62), 2**62))
    finally:
        store.close()
    assert medium_tools.files(m) == before


def test_an_older_segment_emptied_after_the_start_is_refused_by_its_first_reader() -> None:
    # A local start checks an older segment's size against the manifest and
    # does not read it. Emptied afterwards (no record left where the
    # manifest has a segment), its first read refuses it rather than serve
    # nothing for it, and changes nothing.
    base = _base()
    start = next(s for s in base.older if segment_name(s) in base.m.names())
    m = copied(base.m)
    store = _store(m)
    try:
        m.replace(segment_name(start), [], start)
        before = medium_tools.files(m)
        with pytest.raises(WALCorrupted, match="no record where the manifest has a segment"):
            list(store.read_series({}, -(2**62), 2**62))
        assert medium_tools.files(m) == before
    finally:
        store.close()


def test_a_damaged_older_segment_is_found_by_its_first_reader(tmp_path: Path) -> None:
    # A local start doesn't read an older segment, so a byte flipped in one
    # (its size unchanged) passes it; the first read of the segment recovers
    # it strictly, as a closed segment, and refuses it, cutting nothing.
    store = open_disk_store(tmp_path, segment_size=256)
    t = 1
    while len(log_of(store).segments()) < 5:
        store.append(CPU, t, 0.5)
        t += 1
    older = log_of(store).segments()[1].start
    store.close()
    path = tmp_path / "wal" / f"{older:020d}.seg"
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF  # the last record's: a non-strict read would cut it as torn
    path.write_bytes(data)
    store = open_disk_store(tmp_path, segment_size=256)
    try:
        with pytest.raises(WALCorrupted):
            store.read_series({}, 0, 2**62)
    finally:
        store.close()
    assert path.read_bytes() == bytes(data)


def test_a_same_size_replacement_outside_the_hot_tail_is_caught_by_verify_alone() -> None:
    # An older `.seg` swapped for another history's of the same size: a start
    # checks its name, form and size only, so it starts. `verify` reads it.
    base, other = _base(), _base(value=3.0)
    m = copied(base.m)
    name = segment_name(base.older[2])
    assert other.m.size(name) == m.size(name)
    m.replace(name, other.m.content(name), base_of(name))
    open_tenant_store(copied(m), _config(), restart_tools.down(), Clock()).close()
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=f"segment {base.older[2]} does not follow"):
        verify_log(m, None)
    assert medium_tools.files(m) == before


def test_a_same_size_replacement_inside_the_hot_tail_is_refused() -> None:
    base, other = _base(), _base(value=3.0)
    m = copied(base.m)
    name = segment_name(base.hot)
    assert other.m.size(name) == m.size(name)
    m.replace(name, other.m.content(name), base_of(name))
    _refused(m, f"segment {base.active} does not follow the one before it")


# --- the review focus cases, local ------------------------------------------------------


def _full_read_answers(
    m: MemoryMedium,
    resends: Iterable[tuple[Mapping[str, Any], int, float]] = (),
    **kwargs: Any,
) -> tuple[Any, ...]:
    store = _store(copied(m), full_read=True, **kwargs)
    try:
        return _answers(store, resends)
    finally:
        store.close()


def test_crash_inside_a_roll_starts_locally() -> None:
    # The newest segment has a header and no whole snapshot: a crash inside
    # a roll. It is set aside, the hot tail moves back one segment, the
    # manifest is the one before's, and the partial file is no "extra".
    base = _base()
    m = copied(base.m)
    end = base.active + m.size(segment_name(base.active))
    partial = m.open(segment_name(end), end)
    list(partial.recover())
    partial.append(
        RecordType.SEGMENT_HEADER, encode_segment_header(SegmentHeader(LOG, end, bytes(32)))
    )
    expected = _full_read_answers(m, clock=Clock(10**6))
    spy = _Spying(m)
    store = _store(spy, clock=Clock(10**6))
    try:
        assert log_of(store).replay_starts() == [base.hot, base.active]
        assert spy.reads & {n for n in spy.names() if n.startswith("wal/")} == {
            segment_name(s) for s in (base.hot, base.active)
        }
        assert segment_name(end) not in spy.names()  # set aside, then deleted
        assert _answers(store) == expected
    finally:
        store.close()


X = {"__name__": "x"}


def test_redefined_series_after_local_start() -> None:
    # x defined and dropped long before the hot tail (both only in the
    # catalog for a local start), then written again: a new ID, defined in
    # the hot tail. The labels map to the new ID, as on the full read.
    b = Built()
    b.store.append(X, b.clock.now, 5.0)
    [(old, _)] = b.store.drop_series(X, "")
    for _ in range(3):
        b.roll()
    b.store.append(X, b.clock.now, 6.0)
    b.roll()
    hot = b.log.hot_tail_start()
    definitions = [
        r for r in b.log.replay(0) if holds(r, SeriesDefined) and r.event.labels == Labels.of(X)
    ]
    assert [r.lsn < hot for r in definitions] == [True, False]
    m = copied(b.m)
    b.store.close()
    expected = _full_read_answers(m, clock=b.clock)
    store = _store(m, clock=b.clock)
    try:
        assert log_of(store).replay_starts()[0] == hot
        [(new, _, _)] = store.latest(X)
        assert new == definitions[1].event.series_id != old
        assert _answers(store) == expected
        assert [s.value for _, labels, s in store.latest(X)] == [6.0]
    finally:
        store.close()


def test_idle_past_the_ttl_restarts_alike() -> None:
    # Idle past the whole TTL, the hot tail included: nothing to answer, and
    # a resend is too old, live, after a local start and after a full read.
    b = Built(retention=Retention(ttl_ms=TTL))
    for _ in range(4):
        b.roll()
    resends = [({**CPU, "host": "a"}, b.clock.now - 1, b.value)]
    b.clock.now += 2 * TTL
    m = copied(b.m)
    live = _answers(b.store, resends)
    assert live == ([], [], ("TooOld",))
    b.store.close()
    kwargs: dict[str, Any] = {"clock": b.clock, "retention": Retention(ttl_ms=TTL)}
    assert _full_read_answers(m, resends, **kwargs) == live
    store = _store(m, **kwargs)
    try:
        assert _answers(store, resends) == live
    finally:
        store.close()


def test_forced_delete_of_the_newest_closed_local_start() -> None:
    # A disk limit below any segment: every roll deletes every closed one,
    # the newest closed too, so the hot tail is the active segment alone and
    # a local start replays it alone, as the full read does.
    m, clock = MemoryMedium(), Clock(10)
    retention = Retention(ttl_ms=10**9, max_disk_bytes=1)
    store = _store(m, clock=clock, retention=retention, segment_size=32)
    for t in (1, 2, 3):
        store.append(CPU, t, float(t))
    [active] = log_of(store).segments()
    assert log_of(store).manifest() == ()
    resends = [(CPU, t, float(t)) for t in (1, 2, 3)]
    crashed = copied(m)
    live = _answers(store, resends)
    assert live == ([], [], ("OutOfOrderSample",) * 3)
    store.close()
    kwargs: dict[str, Any] = {"clock": clock, "retention": retention, "segment_size": 32}
    assert _full_read_answers(crashed, resends, **kwargs) == live
    store = _store(crashed, **kwargs)
    try:
        assert log_of(store).replay_starts() == [active.start]
        first = log_of(store).first_snapshot()
        assert first is not None and first.lsn == active.start
        assert _answers(store, resends) == live
    finally:
        store.close()


def test_a_local_start_seeds_each_series_newest_from_the_hot_tail_s_snapshot() -> None:
    # mem's only sample lies in the first segment, long before the hot tail:
    # a local start never reads it, and holds it only because H's snapshot
    # seeds each series' newest (SeriesRegistry.restore_newest). Rolled
    # instead of seeded, the registry would hold nothing of mem: `latest`
    # would leave it out and its resend would be late, unlike live.
    b = Built()
    written = b.store.append(MEM, b.clock.now, 7.0)
    for _ in range(3):
        b.roll()
    hot = b.log.hot_tail_start()
    assert written is not None and written < hot
    [(_, _, sample)] = b.store.latest(MEM)
    resends = [(MEM, sample.timestamp, 7.0)]
    m = copied(b.m)
    live = _answers(b.store, resends)
    assert live[2] == ("duplicate",)
    b.store.close()
    store = _store(m, clock=b.clock)
    try:
        assert log_of(store).replay_starts()[0] == hot
        assert _answers(store, resends) == live
        assert [s for _, _, s in store.latest(MEM)] == [sample]
    finally:
        store.close()


def test_local_start_equals_full_read_in_the_log() -> None:
    # The log's own view after a start: what retention, compaction and new
    # series are decided by. A compaction committed in the active segment
    # too, so the hot tail's facts name a segment the start doesn't read.
    base = _base()
    m = copied(base.m)
    store = _store(m, clock=Clock(10**6), retention=Retention(ttl_ms=10**9))
    assert compact_inline(store) == base.older[2]
    store.close()

    def view(log: TenantLog) -> tuple[Any, ...]:
        return (
            log.manifest(),
            log.segments(),
            log.compactable(),
            log.next_series_id(),
            log.hot_tail_start(),
        )

    views = []
    for full_read in (False, True):
        store = _store(copied(m), full_read=full_read)
        try:
            views.append(view(tenant_log(store)))
        finally:
            store.close()
    local, full = views
    assert local == full
    assert [s.compacted for s in local[1][:4]] == [True, True, True, False]
    assert all(s.newest_timestamp is not None for s in local[1][:-1])


# --- live subscribe warms from the hot tail, as a restart does ------------------------


class Seen:
    """A plain projection: every entry it is given."""

    def __init__(self) -> None:
        self.entries: list[tuple[int, str]] = []

    def apply(self, entry: Recorded) -> None:
        self.entries.append((entry.lsn, type(entry.event).__name__))


def test_live_subscribe_warms_from_the_hot_tail_like_a_restart() -> None:
    b = Built()
    b.store.append(X, b.clock.now, 1.0)
    b.store.drop_series(X, "")
    for _ in range(4):
        b.roll()
    b.write()
    live = Seen()
    b.store.subscribe(live)
    m = copied(b.m)
    hot = b.log.hot_tail_start()
    b.store.close()
    restarted = Seen()
    _store(m, projections=[restarted]).close()
    assert live.entries == restarted.entries
    # From the hot tail: the definitions of the series alive below it, then
    # every event from it on. Nothing of x, defined and dropped before.
    below = [lsn for lsn, kind in live.entries if lsn < hot]
    assert below and all(kind == "SeriesDefined" for lsn, kind in live.entries if lsn < hot)
    assert len(below) == 2  # cpu's two hosts


# --- the equivalence machine: local start == full read == live --------------------------

MACHINE_SIZE = 160
HOSTS = ("a", "b", "c")
VALUES = (0.0, 0.25, 1.0)


class Poisoned(Check):
    """A check with a bug: it raises on one value, so it is quarantined there."""

    def __init__(self, poison: float) -> None:
        super().__init__(f"poisoned{VALUES.index(poison)}", CPU, threshold=0.5)
        self.poison = poison

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == self.poison:
            raise ZeroDivisionError("a bug in the check")
        return super().evaluate(current, sample)


def _hot() -> Check:
    return Check("hot", CPU, threshold=0.5, resolve_debounce=Duration(1))


# The check sets a `config` step moves between: none, one, one more.
CHECK_SETS: tuple[Callable[[], list[Check]], ...] = (
    lambda: [],
    lambda: [_hot()],
    lambda: [_hot(), Check("warm", CPU, threshold=0.2)],
)


class LocalEqualsFullRead(RuleBasedStateMachine):
    """A live store on a MemoryMedium, and at every step two starts of a copy of
    its medium: one local (the default), one full read (the oracle). The two
    starts agree with each other on everything below, and with the live store
    on every answer it gives (live equals restart); on the registry's memory
    (`held`) only with each other, since a restart evicts by the clock at
    once, and live at its next roll (its answers are bounded by the clock
    either way).

    The steps: batches with resends, rolls, compactions (inline, or left open
    across steps), the clock moved past the TTL (the next roll's pass
    deletes), a disk limit below the log's size (forced deletions), drops,
    config changes, a check quarantined on a drawn value, and restarts (a
    crash, then a local start)."""

    def __init__(self) -> None:
        super().__init__()
        self.m = MemoryMedium()
        self.clock = Clock()
        self.checks = 0
        self.poison: float | None = None
        self.limit: int | None = None
        # Every sample written: what a resend is drawn from.
        self.history: list[tuple[dict[str, Any], int, float]] = []
        self.lsns: list[int] = []  # each one's LSN, for the hot tail's boundary
        # Which sample of the history the invariant resends: drawn (`pick`).
        self.picked = 0
        # A compaction begun and not finished: (start, its records, how many
        # were written, its physical hash).
        self.job: tuple[int, list[Any], int, bytes] | None = None
        self.store = self._open(self.m)

    def _config(self) -> Config:
        checks = CHECK_SETS[self.checks]()
        if self.poison is not None:
            checks.append(Poisoned(self.poison))
        retention = Retention(ttl_ms=TTL, max_disk_bytes=self.limit)
        return Config(retention, MACHINE_SIZE, tuple(checks))

    def _open(self, m: MemoryMedium) -> TimeSeriesStore:
        return open_test_tenant_store(m, self._config(), restart_tools.down(), self.clock)

    def _reopen(self) -> None:
        self.store.close()
        self.job = None
        self.m = self.m.crash()
        self.store = self._open(self.m)

    @rule(
        hosts=st.lists(st.sampled_from(HOSTS), min_size=1, max_size=3, unique=True),
        value=st.sampled_from(VALUES),
        resend=st.data(),
    )
    def write(self, hosts: list[str], value: float, resend: st.DataObject) -> None:
        extra = None
        if self.history and bool(resend.draw(st.booleans())):
            extra = resend.draw(st.sampled_from(self.history))
        self._append(hosts, value, extra)

    def _append(
        self,
        hosts: Iterable[str],
        value: float,
        extra: tuple[dict[str, str], int, float] | None = None,
    ) -> None:
        t = self.clock.now
        batch = [({**CPU, "host": h}, t, value) for h in hosts]
        if extra is not None:
            batch.append(extra)
        result = self.store.append_batch(batch)
        written = [(s, lsn) for s, lsn in zip(batch, result.lsns, strict=True) if lsn is not None]
        self.history += [s for s, _ in written]
        self.lsns += [lsn for _, lsn in written]
        self.clock.now += 1

    @rule(value=st.sampled_from(VALUES))
    def roll(self, value: float) -> None:
        active = log_of(self.store).segments()[-1].start
        for _ in range(50):
            if log_of(self.store).segments()[-1].start != active:
                break
            self._append(["a", "b"], value)

    @precondition(lambda self: self.job is None)
    @rule(inline=st.booleans(), slices=st.integers(1, 3))
    def compact(self, inline: bool, slices: int) -> None:
        start = self.store.compactable()
        if start is None:
            return
        if inline:
            compact_inline(self.store, start)
            return
        log = tenant_log(self.store)
        built = compacted.build(log.log_id, start, read_segment(log._medium, start))
        assert self.store.compaction_begin(start)
        records = list(built.records)
        first = len(records) // (slices + 1)
        assert self.store.compaction_write(start, records[:first])
        self.job = (start, records, first, built.physical_hash)

    @precondition(lambda self: self.job is not None)
    @rule(commit=st.booleans())
    def finish(self, commit: bool) -> None:
        assert self.job is not None  # the precondition
        start, records, written, physical = self.job
        self.job = None
        if not self.store.compaction_write(start, records[written:]):
            return  # cancelled: retention deleted the segment under it
        if commit:
            assert self.store.compaction_commit(start, physical)
        else:
            self.store.compaction_abort(start)

    @rule(ms=st.sampled_from([TTL // 2, TTL, 2 * TTL]))
    def advance_clock(self, ms: int) -> None:
        self.clock.now += ms

    @rule(on=st.booleans())
    def forced(self, on: bool) -> None:
        self.limit = log_of(self.store).size() - 1 if on else None
        self._reopen()

    @rule(host=st.sampled_from(HOSTS))
    def drop(self, host: str) -> None:
        self.store.drop_series({"host": host}, "")

    @rule(checks=st.integers(0, len(CHECK_SETS) - 1))
    def config(self, checks: int) -> None:
        self.checks = checks
        self._reopen()

    @rule(poison=st.sampled_from(VALUES))
    def quarantine(self, poison: float) -> None:
        self.poison = poison
        self._reopen()

    @rule()
    def restart(self) -> None:
        self._reopen()

    @rule(index=st.integers(0, 10**6))
    def pick(self, index: int) -> None:
        self.picked = index

    def _answers(self, store: TimeSeriesStore) -> tuple[Any, ...]:
        """What the store answers: reads, check states, problems, what it owes."""
        return (
            store.latest({}),
            store.read_series({}, -(2**62), 2**62),
            restart_tools.snapshot_now(store).checks,
            store.problems(),
            store.pending,
        )

    def _live_answers(self, store: TimeSeriesStore) -> tuple[Any, ...]:
        """What live and a restart are compared on: every answer."""
        return self._answers(store)

    def _log_view(self, store: TimeSeriesStore) -> tuple[Any, ...]:
        """Where its log stands, and what decides a resend, whichever it is: each
        series' newest time, and the samples held within the TTL."""
        return (
            store.status_view().durable_lsn,
            log_of(store).manifest(),
            restart_tools.snapshot_now(store).last_timestamps,
            restart_tools.held(store, self.clock.now - TTL),
        )

    def _picks(self) -> list[tuple[dict[str, Any], int, float]]:
        """The resends the two starts are asked: a drawn sample of the history, and
        the first one at or after the live hot tail's start (the boundary a
        resend is refused as late below). Not live: a resend of a dropped
        series is written, and any batch may roll, which would change the
        run; live is held to what decides them (_log_view)."""
        picks = self.history[self.picked % len(self.history) :][:1] if self.history else []
        hot = log_of(self.store).hot_tail_start()
        picks += [s for s, lsn in zip(self.history, self.lsns, strict=True) if lsn >= hot][:1]
        return picks

    @invariant()
    def local_equals_full_read(self) -> None:
        log_id = self.store.log_id
        local = self._open(copied(self.m))
        try:
            full = open_full_read_store(
                copied(self.m), self._config(), restart_tools.down(), self.clock, log_id
            )
            try:
                # What the run reached, for --hypothesis-show-statistics.
                # (Not when run by hand, as an example: no test to record in.)
                if currently_in_test_context():
                    skipped = len(log_of(local).segments()) - len(log_of(local).replay_starts())
                    event(f"older segments a local start skipped: {min(skipped, 3)}")
                    event(f"of them compacted: {min(len(tenant_log(local)._cols), 2)}")
                assert self._answers(local) == self._answers(full)
                assert self._log_view(local) == self._log_view(full)
                assert restart_tools.held(local) == restart_tools.held(full)
                # Live equals restart, at every step: a start never rolls
                # (it would roll a segment the facts after the last roll
                # filled, which live rolls only at its next batch).
                assert self._live_answers(self.store) == self._live_answers(local)
                assert self._log_view(self.store) == self._log_view(local)
                # Last, since it writes to the two copies.
                picks = self._picks()
                answers = [[_resend(store, *r) for r in picks] for store in (local, full)]
                assert answers[0] == answers[1]
            finally:
                full.close()
        finally:
            local.close()

    @override
    def teardown(self) -> None:
        self.store.close()


TestLocalEqualsFullRead = LocalEqualsFullRead.TestCase
TestLocalEqualsFullRead.settings = settings(max_examples=100, stateful_step_count=30, deadline=None)


class LocalEqualsFullReadUnread(LocalEqualsFullRead):
    """The machine above, but the live store is never asked for `read_series`:
    that read recovers every retained segment, so above, a live store's older
    segments are all read by the next step, and a forced deletion or a
    compaction of a segment it never read is never followed by more steps.
    Here they stay unread across steps (a local start's, after a restart):
    deleted unread, compacted unread, read first by nothing, which the live
    log asserts (a first read of one fails the run, see `_open`). The two
    starts of each copy are still compared on everything, `read_series`
    included, and live with them on every other answer."""

    @override
    def _live_answers(self, store: TimeSeriesStore) -> tuple[Any, ...]:
        # Built here, not taken from _answers with its read dropped: calling
        # it would run the read anyway (what this machine first did, so the
        # live store read every segment at the first step after a restart).
        return (
            store.latest({}),
            restart_tools.snapshot_now(store).checks,
            store.problems(),
            store.pending,
        )

    @override
    def _open(self, m: MemoryMedium) -> TimeSeriesStore:
        store = super()._open(m)
        if m is self.m:
            # The live store (each copy's starts get their own medium): its
            # log may delete or compact an unread segment, never read one.
            # An assertion, not an event: a machine that read them would
            # otherwise lose its purpose without a word.
            # Every read of a segment's file goes through `_file`, which
            # recovers an unread one first.
            log = tenant_log(store)
            file_of = log._file

            def first_read(start: int) -> RecordFile:
                if start in log._unread:
                    raise AssertionError(f"the live store read unread segment {start}")
                return file_of(start)

            vars(log)["_file"] = first_read
        return store

    @invariant()
    def older_segments_stay_unread(self) -> None:
        if currently_in_test_context():
            unread = len(tenant_log(self.store)._unread)
            event(f"live segments never read: {min(unread, 3)}")


TestLocalEqualsFullReadUnread = LocalEqualsFullReadUnread.TestCase
TestLocalEqualsFullReadUnread.settings = settings(
    max_examples=100, stateful_step_count=30, deadline=None
)


def test_a_restart_after_facts_filled_the_segment_answers_as_live() -> None:
    # Retention's deletion facts, written right after a roll, fill the
    # segment that roll began; live rolls it at its next batch. A start used
    # to roll it at once: a roll ahead of live, with another durable LSN,
    # manifest and hot tail, and a forced deletion live hadn't made. The
    # machine's sequence that showed it, as an example: every step checked.
    machine = LocalEqualsFullRead()
    try:
        machine.local_equals_full_read()
        machine.roll(0.0)
        machine.local_equals_full_read()
        machine.quarantine(0.0)
        machine.local_equals_full_read()
        machine.roll(0.0)
        machine.local_equals_full_read()
        machine.forced(True)
        machine.local_equals_full_read()
        before = log_of(machine.store).segments()[-1].start
        machine.roll(0.0)
        # The facts filled it: the active segment is past its size, unrolled.
        log = tenant_log(machine.store)
        assert log.segments()[-1].start != before
        active = log.segments()[-1].start
        assert log._files[active].end - active >= MACHINE_SIZE
        machine.local_equals_full_read()
        # A restart now rolls nothing: the full segment waits for a batch.
        machine.restart()
        assert log_of(machine.store).segments()[-1].start == active
        machine.local_equals_full_read()
    finally:
        machine.teardown()


# --- a damaged older segment meets retention ----------------------------------


def _damaged_older(write_more: Callable[[int], list[int]]) -> tuple[int, int]:
    """Segments written through `write_more(t)` until five are retained; then the
    oldest one's middle byte flipped, its size unchanged. Its start, and the
    next timestamp."""
    t = 1
    while len(starts := write_more(t)) < 5:
        t += 1
    return starts[0], t + 1


def _flip_middle(data: bytearray) -> bytes:
    data[len(data) // 2] ^= 0xFF
    return bytes(data)


def test_retention_deletes_a_damaged_older_segment_without_reading_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A segment older than the hot tail, damaged inside at its name, form
    # and size: a local start passes it, unread. Retention's delete reads no
    # segment a start didn't (its catalog check is the full read's, `verify`'s),
    # so the writer deletes it by its fact instead of failing. Then, across
    # processes on disk: a crash between that fact and the delete, and a torn
    # tail in the active segment; the next start deletes the leftover, cuts
    # the tail, and starts. Before, the delete read the damaged segment: a
    # fail-stop on the writer, then exit 65 at every start, after the
    # start's repairs had cut the tail.
    clock = Clock(1)
    retention = Retention(ttl_ms=100)

    def opened() -> TimeSeriesStore:
        return open_disk_store(tmp_path, clock=clock, segment_size=256, retention=retention)

    store = opened()

    def write(t: int) -> list[int]:
        clock.now = t
        store.append(CPU, t, 0.5)
        return [s.start for s in log_of(store).segments()]

    oldest, t = _damaged_older(write)
    store.close()
    path = tmp_path / "wal" / f"{oldest:020d}.seg"
    path.write_bytes(_flip_middle(bytearray(path.read_bytes())))
    store = opened()
    assert oldest in tenant_log(store)._unread
    # The next roll's TTL pass names it; its delete "crashes" after the fact.
    real = DiskMedium.delete

    def crashing(self: DiskMedium, name: str) -> None:
        if name == f"wal/{oldest:020d}.seg":
            raise SimulatedCrash
        real(self, name)

    monkeypatch.setattr(DiskMedium, "delete", crashing)
    t = clock.now = t + 10_000
    with pytest.raises(SimulatedCrash):
        while oldest in [s.start for s in log_of(store).segments()]:
            t = clock.now = t + 1
            store.append(CPU, t, 0.5)
    with contextlib.suppress(Exception):
        store.close()
    monkeypatch.setattr(DiskMedium, "delete", real)
    assert path.exists()
    active = max((tmp_path / "wal").glob("*.seg"))
    whole = active.read_bytes()
    active.write_bytes(whole + b"\x07" * 5)  # a torn append
    store = opened()
    try:
        assert not path.exists()
        assert active.read_bytes() == whole
        clock.now = t + 1
        store.append(CPU, t + 1, 0.5)
    finally:
        store.close()
    opened().close()


def test_a_start_reads_no_segment_it_deletes_unread(monkeypatch: pytest.MonkeyPatch) -> None:
    # A start's repairs (finish_recovery) run before the deletions a fact
    # left owed (_delete_up_to): so no refusal may come after them. None
    # can: what the start deletes and didn't replay, it doesn't read. Here a
    # damaged one, its fact durable, its delete crashed.
    m = MemoryMedium()
    clock = Clock(1)
    retention = Retention(ttl_ms=100)
    store = _store(m, clock=clock, retention=retention)

    def write(t: int) -> list[int]:
        clock.now = t
        store.append(CPU, t, 0.5)
        return [s.start for s in log_of(store).segments()]

    oldest, t = _damaged_older(write)
    name = segment_name(oldest)
    entries = m.content(name)
    i = len(entries) // 2
    lsn, rtype, payload = whole_records(m, name)[i]
    entries[i] = (lsn, rtype, _flip_middle(bytearray(payload)))
    m.replace(name, entries, oldest)
    store.close()
    m = m.crash()
    store = _store(m, clock=clock, retention=retention)
    t = clock.now = t + 10_000
    real = MemoryMedium.delete

    def crashing(self: MemoryMedium, deleted: str) -> None:
        if deleted == name:
            raise SimulatedCrash
        real(self, deleted)

    monkeypatch.setattr(MemoryMedium, "delete", crashing)
    with pytest.raises(SimulatedCrash):
        while oldest in [s.start for s in log_of(store).segments()]:
            t = clock.now = t + 1
            store.append(CPU, t, 0.5)
    monkeypatch.setattr(MemoryMedium, "delete", real)
    spy = _Spying(m.crash())
    assert name in spy.names()
    store = _store(spy, clock=clock, retention=retention)
    try:
        assert name not in spy.names()
        assert name not in spy.reads
    finally:
        store.close()
