"""Every deletion is a fact first; the manifest of closed segments is derivable at every LSN.

docs/adr/0042, "The manifest: a snapshot section" and "Every deletion is a fact
before its file goes": each segment's snapshot names the closed segments
retained when it was written (the manifest), and every deletion of a segment
(TTL, a disk limit, the retire of a compacted `.seg`) is a durable fact before
the file goes. So at any LSN the manifest is the newest snapshot's, advanced by
the facts after it, and it matches the files on the medium. A start can then
check the files against it instead of reading them; recovery here still reads
everything, and refuses a log whose manifest, facts and files disagree.
"""

import contextlib
import dataclasses
import hashlib
from collections.abc import Callable
from typing import override

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant

from gregoreo.facts.domain import RetentionForced, SegmentCompacted, SeriesId
from gregoreo.facts.domain.audit import RetentionEntry
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    SegmentHeader,
    decode_record,
    encode_retention_forced,
    encode_segment_compacted,
    hash_record,
)
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, MemoryRecordFile
from gregoreo.facts.infrastructure.segments import (
    SegmentReader,
    base_of,
    compacted_name,
    segment_name,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.ports import Log
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools
from tests.drawn_types import rule
from tests.log_tools import rolled_log
from tests.stores import (
    compact_inline,
    events_from,
    forge_snapshots,
    holds,
    locked_reader,
    log_of,
    whole_records,
    with_log,
)
from tests.test_quarantine import copy_of

CPU = {"__name__": "cpu"}
LOG = bytes(16)
TTL = 100


class Clock:
    """Wall time the test moves by hand, in ms."""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def _store(
    m: MemoryMedium,
    clock: Callable[[], int] | None = None,
    retention: Retention | None = None,
    *,
    segment_size: int = 64,
) -> TimeSeriesStore:
    log = LogWriter(m, segment_size, new_log_id=lambda: LOG)
    try:
        return with_log(
            TimeSeriesStore(log, (), None, clock=clock or (lambda: 0), retention=retention), log, m
        )
    except BaseException:
        log.close()
        raise


def _recovered(m: MemoryMedium, *, full_read: bool = False) -> LogWriter:
    log = LogWriter(m, 64, new_log_id=lambda: LOG, new_reader=locked_reader(full_read=full_read))
    list(log.recover()[1])
    log.finish_recovery()
    return log


def read_head(m: Medium, start: int) -> tuple[SegmentHeader, Snapshot]:
    """A `.seg`'s header and snapshot, read by name from the medium."""
    with contextlib.closing(m.open(segment_name(start), start)) as file:
        reader = SegmentReader(file.recover(cut=False))
        assert reader.read_head()
        assert reader.header is not None
        assert reader.snapshot is not None
        return reader.header, snapshot_codec.decode(reader.snapshot)


def derive(
    manifest: tuple[ManifestEntry, ...], facts: list[RetentionForced | SegmentCompacted]
) -> tuple[ManifestEntry, ...]:
    """A manifest advanced by the facts after it: what the log's must equal.

    Written here again, apart from LogWriter's, so the two are compared:
    a RetentionForced removes the oldest entry (it must name exactly that
    one), a SegmentCompacted turns its entry into the `.col` it names.
    """
    entries = list(manifest)
    for fact in facts:
        if isinstance(fact, RetentionForced):
            assert (entries[0].start, entries[0].end) == (fact.start, fact.end), fact
            entries.pop(0)
            continue
        (i,) = [i for i, e in enumerate(entries) if e.start == fact.start]
        entries[i] = dataclasses.replace(
            entries[i], compacted=True, physical_hash=fact.physical_hash, size=fact.size
        )
    return tuple(entries)


def _chain(m: Medium, entry: ManifestEntry) -> bytes:
    """A closed segment's chain hash, recomputed over its logical records, read by
    name from the medium."""
    name = compacted_name(entry.start) if entry.compacted else segment_name(entry.start)
    file = m.open(name, base_of(name))
    records = list(file.recover(strict=True))
    file.close()
    h = hashlib.sha256()
    for record in compacted.expand(records) if entry.compacted else records:
        hash_record(h, *record)
    return h.digest()


def manifest_agrees(log: Log, m: Medium) -> None:
    """`log.manifest()` is the head's advanced by the facts, the files, and the chain."""
    assert isinstance(log, LogWriter)
    manifest = log.manifest()
    active = log.segments()[-1].start
    _, head = read_head(m, active)
    facts = [
        r.event
        for r in events_from(log, active)
        if isinstance(r.event, RetentionForced | SegmentCompacted)
    ]
    assert manifest == derive(head.manifest, facts)
    # The file each entry names: its `.col` once compacted, its `.seg` otherwise.
    expected = {
        (compacted_name(e.start) if e.compacted else segment_name(e.start), e.size)
        for e in manifest
    }
    for name, size in expected:
        assert m.size(name) == size, name
    # And nothing else: no compaction is open here, so no `.col` beside its `.seg`.
    held = {n for n in m.names() if n.startswith("wal/")}
    assert held == {name for name, _ in expected} | {segment_name(active)}
    for e in manifest:
        assert _chain(m, e) == e.chain_hash, e.start


# --- a roll writes the manifest -------------------------------------------------------


def test_a_roll_writes_the_closed_segments_into_the_snapshot() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    _, head = read_head(m, rolled.active)
    closed = (rolled.first, rolled.second, rolled.hot)
    assert [e.start for e in head.manifest] == list(closed)
    assert [e.end for e in head.manifest] == [rolled.second, rolled.hot, rolled.active]
    following = [read_head(m, s)[0].prev_hash for s in (rolled.second, rolled.hot, rolled.active)]
    assert [e.chain_hash for e in head.manifest] == following
    assert [e.size for e in head.manifest] == [m.size(segment_name(s)) for s in closed]
    assert not any(e.compacted for e in head.manifest)
    # Each closed segment's snapshot too: the manifest at its own start.
    assert read_head(m, rolled.hot)[1].manifest == head.manifest[:2]
    assert read_head(m, rolled.first)[1].manifest == ()


def test_the_log_s_manifest_is_the_head_s_after_a_restart() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    log = _recovered(m)
    assert log.manifest() == read_head(m, rolled.active)[1].manifest
    manifest_agrees(log, m)
    log.close()


# --- every deletion is a fact first ---------------------------------------------------


class Spy(MemoryMedium):
    """Notes every append (file, index of the record) and delete, in order."""

    def __init__(self) -> None:
        super().__init__()
        self.ops: list[tuple[str, str, int]] = []

    @override
    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        file = super().open(name, base)
        append = file.append

        def noted(rtype: int, payload: bytes) -> int:
            lsn = append(rtype, payload)
            self.ops.append(("append", name, len(self._files[name].entries) - 1))
            return lsn

        vars(file)["append"] = noted
        return file

    @override
    def delete(self, name: str) -> None:
        self.ops.append(("delete", name, -1))
        super().delete(name)


def test_ttl_deletion_is_a_fact_first() -> None:
    m, clock = Spy(), Clock(1000)
    with _store(m, clock, Retention(ttl_ms=TTL), segment_size=32) as s:
        s.append(CPU, 1000, 1.0)
        s.append(CPU, 1001, 1.0)
        first, second, *_ = log_of(s).segments()
        clock.now = 1200
        m.ops.clear()
        s.append(CPU, 1200, 1.0)  # rolls: the two oldest are past the TTL
        assert log_of(s).segments()[0].start == second.end
        facts: list[tuple[str, object]] = []
        for op, name, index in m.ops:
            if op == "append" and name.endswith(".seg"):
                lsn, rtype, payload = whole_records(m, name)[index]
                if rtype == RecordType.RETENTION_FORCED:
                    (r,) = decode_record(lsn, rtype, payload)
                    facts.append(("fact", r.event))
            elif op == "delete":
                facts.append(("delete", name))
        assert facts == [
            ("fact", RetentionForced(first.start, first.end, "ttl", 1200)),
            ("delete", segment_name(first.start)),
            ("fact", RetentionForced(second.start, second.end, "ttl", 1200)),
            ("delete", segment_name(second.start)),
        ]
        audited = [e.forced for e in s.audit() if isinstance(e, RetentionEntry)]
        assert audited == [f[1] for f in facts if f[0] == "fact"]
        manifest_agrees(log_of(s), m)


def test_delete_without_a_fact_is_refused() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    log = _recovered(m)
    before = medium_tools.files(m)
    with pytest.raises(RuntimeError, match="manifest"):
        log.delete_segment(rolled.first)
    assert medium_tools.files(m) == before
    log.close()


def test_retention_forced_must_name_the_oldest() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    log = _recovered(m)
    before = medium_tools.files(m)
    for start, end in (
        (rolled.second, rolled.hot),  # the second segment
        (rolled.first, rolled.second + 1),  # off by one
        (rolled.first + 1, rolled.second),
    ):
        with pytest.raises(ValueError, match="oldest"):
            log.append(RetentionForced(start, end, "ttl", 0))
    assert medium_tools.files(m) == before
    log.close()


def test_retention_forced_with_no_closed_segment_is_refused() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    before = medium_tools.files(m)
    with pytest.raises(ValueError, match="oldest"):
        log.append(RetentionForced(0, 10, "ttl", 0))
    assert medium_tools.files(m) == before
    log.close()


def test_segment_compacted_carries_the_col_size() -> None:
    m = MemoryMedium()
    rolled_log(m)
    with _store(m) as s:
        start = compact_inline(s)
        assert start is not None
        (fact,) = [r.event for r in log_of(s).replay(0) if isinstance(r.event, SegmentCompacted)]
        assert fact.size == m.size(compacted_name(start))
        (entry,) = [e for e in log_of(s).manifest() if e.start == start]
        assert entry.compacted
        assert (entry.physical_hash, entry.size) == (fact.physical_hash, fact.size)
        manifest_agrees(log_of(s), m)


def test_segment_compacted_of_another_size_is_refused() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    log = _recovered(m)
    from tests.log_tools import seal

    digest, size = seal(log, m, rolled.first)
    before = medium_tools.files(m)
    with pytest.raises(ValueError, match="size"):
        log.append(SegmentCompacted(rolled.first, rolled.second, digest, size + 1))
    assert medium_tools.files(m) == before
    log.close()


def test_segment_compacted_of_a_segment_retention_took_is_refused() -> None:
    # The fact that deletes it first, then the compaction's commit: the
    # segment is no longer in the manifest, so nothing may compact it.
    m = MemoryMedium()
    rolled = rolled_log(m)
    log = _recovered(m)
    from tests.log_tools import seal

    digest, size = seal(log, m, rolled.first)
    log.append(RetentionForced(rolled.first, rolled.second, "ttl", 0))
    before = medium_tools.files(m)
    with pytest.raises(ValueError, match="manifest"):
        log.append(SegmentCompacted(rolled.first, rolled.second, digest, size))
    assert medium_tools.files(m) == before
    log.close()


# --- recovery: the manifest against the files --------------------------------------


def _refused(m: MemoryMedium, match: str, *, full_read: bool = False) -> None:
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        _recovered(m, full_read=full_read)
    assert medium_tools.files(m) == before


def test_recovery_refuses_a_missing_segment() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    m.delete(segment_name(rolled.second))
    # The full read: the chain's check, not the manifest's: the segment
    # before ends short of the next one on the medium. A missing `.col` in
    # the middle is the same. What only the manifest sees is a missing file
    # with no segment before it to end short: the front cuts below.
    _refused(m, f"segment {rolled.first} ends at {rolled.second}", full_read=True)
    # A local start doesn't read the segment before it: the manifest alone
    # misses it.
    _refused(m, f"segment {rolled.second}: the manifest lists {segment_name(rolled.second)}")


def _fact_with_size(m: MemoryMedium, start: int, size: int) -> None:
    """The SegmentCompacted naming `start` rewritten in place with another size, the
    record's length kept: as the log would have written it had the fact said so."""
    for name in m.names():
        if not name.endswith(".seg"):
            continue
        entries = m.content(name)
        for i, (lsn, rtype, payload) in enumerate(whole_records(m, name)):
            if rtype != RecordType.SEGMENT_COMPACTED:
                continue
            (r,) = decode_record(lsn, rtype, payload)
            assert holds(r, SegmentCompacted)
            if r.event.start == start:
                forged = dataclasses.replace(r.event, size=size)
                new = encode_segment_compacted(forged)
                assert len(new) == len(payload)
                entries[i] = (lsn, rtype, new)
                m.replace(name, entries, base_of(name))
                return
    raise AssertionError(f"no SegmentCompacted of {start}")


def test_recovery_refuses_a_col_of_another_size_than_its_fact() -> None:
    # The `.col` whole and its hash right, but its fact says one byte more:
    # the files check, not the read, refuses it. The fact is in the active
    # segment, so no later snapshot's manifest disagrees first: only the
    # size half of the files check is left to catch it (a local start would
    # have that check alone).
    m = MemoryMedium()
    rolled_log(m)
    with _store(m) as s:
        start = compact_inline(s)
        active = log_of(s).segments()[-1].start
    assert start is not None
    size = m.size(compacted_name(start))
    _fact_with_size(m, start, size + 1)
    assert any(
        rtype == RecordType.SEGMENT_COMPACTED
        for _, rtype, _ in whole_records(m, segment_name(active))
    )
    _refused(
        m,
        f"segment {start}: the manifest lists {compacted_name(start)} of {size + 1} bytes",
    )


def test_recovery_refuses_a_front_cut() -> None:
    # The oldest segment deleted with no fact: every segment left still
    # chains and every snapshot still decodes, so only the manifest knows.
    m = MemoryMedium()
    rolled = rolled_log(m)
    m.delete(segment_name(rolled.first))
    _refused(m, f"segment {rolled.first}: the manifest lists {segment_name(rolled.first)} of")


def test_recovery_refuses_a_front_cut_down_to_the_active_segment() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    for start in (rolled.first, rolled.second, rolled.hot):
        m.delete(segment_name(start))
    _refused(m, f"segment {rolled.first}: the manifest lists {segment_name(rolled.first)} of")


def _ttl_log() -> tuple[MemoryMedium, MemoryMedium, int]:
    """A log whose oldest segment a TTL deleted, its fact now in a closed segment;
    and a twin of it, same id, copied just before, that still has the segment."""
    m, clock = MemoryMedium(), Clock(1000)
    with _store(m, clock, Retention(ttl_ms=TTL), segment_size=32) as s:
        s.append(CPU, 1000, 1.0)
        s.append(CPU, 1001, 1.0)
        first = log_of(s).segments()[0].start
        twin = copy_of(m)
        clock.now = 1200
        s.append(CPU, 1200, 1.0)  # deletes the first two
        s.append(CPU, 1201, 1.0)  # rolls past the facts' segment
        s.append(CPU, 1202, 1.0)
        assert segment_name(first) not in m.names()
    return m, twin, first


def test_recovery_refuses_an_extra_segment() -> None:
    # The twin's two oldest segments put back: they chain into the log (same
    # id, same records), so only the manifest knows retention deleted them.
    m, twin, first = _ttl_log()
    for name in set(twin.names()) - set(m.names()):
        if name.endswith(".seg"):
            m.replace(name, twin.content(name), base_of(name))
    _refused(m, f"segment {first} is on the medium.*manifest")


def test_recovery_refuses_a_snapshot_manifest_that_disagrees() -> None:
    # The active segment's head, rewritten with one chain hash flipped: it
    # has no successor, so no PREV_HASH tells; only the manifest's check,
    # against the one the log derives from the segment before, does.
    m = MemoryMedium()
    rolled = rolled_log(m)
    _, head = read_head(m, rolled.active)
    entry = head.manifest[0]
    flipped = bytes([entry.chain_hash[0] ^ 1]) + entry.chain_hash[1:]
    forged = dataclasses.replace(
        head, manifest=(dataclasses.replace(entry, chain_hash=flipped), *head.manifest[1:])
    )
    payloads = iter(snapshot_codec.encode(forged))
    entries = m.content(segment_name(rolled.active))
    for i, (lsn, rtype, payload) in enumerate(whole_records(m, segment_name(rolled.active))):
        if rtype == RecordType.SNAPSHOT:
            new = next(payloads)
            assert len(new) == len(payload)
            entries[i] = (lsn, rtype, new)
    m.replace(segment_name(rolled.active), entries, rolled.active)
    _refused(m, f"manifest in segment {rolled.active}'s snapshot")


def _append_raw(m: MemoryMedium, start: int, rtype: int, payload: bytes) -> None:
    """A record appended to a `.seg` behind the log's back, its guards bypassed."""
    file = m.open(segment_name(start), start)
    list(file.recover())
    file.append(rtype, payload)
    file.close()


def test_recovery_refuses_a_retention_fact_that_names_not_the_oldest() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    fact = RetentionForced(rolled.second, rolled.hot, "ttl", 0)
    _append_raw(m, rolled.active, RecordType.RETENTION_FORCED, encode_retention_forced(fact))
    _refused(m, f"RetentionForced.*{rolled.second}.*oldest")


def test_recovery_refuses_a_compaction_fact_of_a_segment_not_in_the_manifest() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    fact = SegmentCompacted(rolled.active, rolled.active + 10, bytes(32), 10)
    _append_raw(m, rolled.active, RecordType.SEGMENT_COMPACTED, encode_segment_compacted(fact))
    _refused(m, f"segment {rolled.active}.*manifest")


def test_recovery_completes_a_deletion_whose_file_remained() -> None:
    m, clock = MemoryMedium(), Clock(1000)
    with _store(m, clock, Retention(ttl_ms=TTL), segment_size=32) as s:
        s.append(CPU, 1000, 1.0)
        s.append(CPU, 1001, 1.0)
        oldest = log_of(s).segments()[0]
        # The fact durable, then a crash before the delete.
        log_of(s).append(RetentionForced(oldest.start, oldest.end, "ttl", 1000))
        log_of(s).audit([])
    m = m.crash()
    assert segment_name(oldest.start) in m.names()
    with _store(m, clock, Retention(ttl_ms=TTL), segment_size=32) as s:
        assert segment_name(oldest.start) not in m.names()
        assert oldest.start not in [e.start for e in log_of(s).manifest()]
        manifest_agrees(log_of(s), m)


# --- a roll whose snapshot can't be encoded ------------------------------------------


def test_a_roll_whose_snapshot_encode_raises_writes_nothing() -> None:
    m = MemoryMedium()
    log = LogWriter(m, 32, new_log_id=lambda: LOG)
    # A store whose snapshot the codec refuses: a newest sample of no series.
    bad = {SeriesId(999): (Sample(0, 0.0), 0)}
    forge_snapshots(log, lambda taken: dataclasses.replace(taken, newest_samples=bad))
    s = with_log(TimeSeriesStore(log, (), None, clock=lambda: 0), log)
    before = medium_tools.files(m)
    manifest = log.manifest()
    with pytest.raises(ValueError, match="newest sample of series 999, not in last_timestamps"):
        s.append(CPU, 1, 1.0)  # durable, then the roll refuses
    # The batch is durable; the roll wrote nothing: no new segment, no
    # manifest entry for a segment that never closed.
    assert set(m.names()) == set(before)
    assert log.manifest() == manifest
    assert len(log.segments()) == 1
    s.close()
    crashed = m.crash()
    with _store(crashed) as again:
        assert [x[2].timestamp for x in again.latest({})] == [1]
        manifest_agrees(log_of(again), crashed)


# --- the manifest is derivable at every LSN -------------------------------------------


class Manifests(RuleBasedStateMachine):
    """Writes, rolls, compactions, TTL and forced deletions, and restarts; after each
    batch, and after each step, the log's manifest is the head's advanced by the
    facts, the files, and the chain (manifest_agrees).

    After each batch, not only each rule: a rule writes several, and each
    can roll and delete. A batch is the store's unit of change (one append,
    then at most one roll and its retention), so checking after each one
    checks every state a live store rests in between calls."""

    def __init__(self) -> None:
        super().__init__()
        self.m = MemoryMedium()
        self.clock = Clock(1000)
        self.t = 1000
        self.store = _store(self.m, self.clock, Retention(ttl_ms=TTL))

    def _write(self, n: int) -> None:
        for _ in range(n):
            self.t += 1
            self.clock.now = self.t
            self.store.append_batch(
                [({**CPU, "host": h}, self.t, float(self.t)) for h in ("a", "b")]
            )
            manifest_agrees(log_of(self.store), self.m)

    @rule(n=st.integers(1, 4))
    def write(self, n: int) -> None:
        self._write(n)

    @rule()
    def compact(self) -> None:
        compact_inline(self.store)

    @rule()
    def expire(self) -> None:
        # Past the TTL: the next rolls delete what is older (with a fact each).
        self.t += TTL + 1
        self._write(2)

    @rule()
    def force(self) -> None:
        # A disk limit just below the log's size, from a restart on, as a
        # changed config is: each roll deletes the oldest closed segments
        # within their TTL (a fact each), until `restart` lifts the limit.
        self._restart(log_of(self.store).size() - 1)
        self._write(2)

    @rule()
    def restart(self) -> None:
        self._restart(None)

    def _restart(self, limit: int | None) -> None:
        self.store.close()
        self.m = self.m.crash()
        self.store = _store(self.m, self.clock, Retention(ttl_ms=TTL, max_disk_bytes=limit))

    @invariant()
    def agrees(self) -> None:
        manifest_agrees(log_of(self.store), self.m)

    @override
    def teardown(self) -> None:
        self.store.close()


Manifests.TestCase.settings = settings(max_examples=40, stateful_step_count=30, deadline=None)
test_the_manifest_is_derivable_at_every_lsn = Manifests.TestCase
