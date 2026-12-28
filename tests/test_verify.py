"""`gregoreo verify`: the full read, read-only, beside `ingest`.

docs/adr/0042, "`gregoreo verify`": a start reads the hot tail and checks every
older segment by name, form and size only. What that leaves unchecked (an older
segment's records, its chain hash, a `.col`'s physical hash, the catalog
against the older segments, every older snapshot's scrapers' section and manifest)
is read by `verify_log`, which is the full-read recovery
(`LogReader(full_read=True)`) under a store that can't write, on a read-only medium:
the tests' oracle, so it accepts exactly what a full-read start accepts (the
differential below), and changes no byte.
"""

import dataclasses
import errno
import functools
import itertools
import os
import pathlib
import re
from collections.abc import Callable, Generator, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, override

import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import DeliveryRestored, ErrorValue, Labels, SeriesDefined, SeriesId
from gregoreo.facts.domain.audit import Audited
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import MalformedState
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.events import DomainEvent, Recorded
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.catalog import (
    CatalogHeader,
    catalog_name,
    decode_catalog,
    encode_catalog,
    encode_catalog_header,
)
from gregoreo.facts.infrastructure.disk_medium import DirectoryLocked, DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import (
    TORN,
    Medium,
    MemoryMedium,
    MemoryRecordFile,
)
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import LogKeptMoving, VerifyReport, verify_log
from tests import log_tools, medium_tools, restart_tools
from tests.bundle_bytes import BUNDLE, FIRST, definition_of, payload_of, removal_of
from tests.check_facts import (
    AT,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    UP,
    UP_07,
    UP_07_IDENTITY,
    UP_IDENTITY,
)
from tests.definitions_in_force import InForce, append_fact
from tests.definitions_kept import Kept, cpu, up
from tests.stores import (
    Config,
    append_reported,
    compact_inline,
    copied,
    delete_oldest,
    locked_reader,
    log_of,
    memory_events,
    open_disk_store,
    open_full_read_store,
    open_test_store,
    read_segment,
    store_over,
    whole_records,
    with_log,
    writer_of,
)
from tests.test_local_recovery import Clock, head_payloads, rewrite_head

SIZE = 512
TTL = 1000
LOG, OTHER = bytes(16), bytes([7]) * 16
CPU = {"__name__": "cpu"}


def _hot() -> Check:
    return Check("hot", CPU, 50.0)


def _config() -> Config:
    """A fresh config with the check the logs below were written with: a check is
    stateful, so each store (and each verify) gets its own."""
    return Config(Retention(ttl_ms=TTL), SIZE, (_hot(),))


def _history(
    store: TimeSeriesStore, clock: Clock, value: float, mark: Callable[[str], object]
) -> None:
    """Rolls, a TTL deletion, two compactions, and a check deciding at every batch
    (the value crosses its threshold each time): snapshots with check sections,
    Delivered records and audit entries. `mark(name)` is called at the points a
    test wants a copy of: "before_ttl", "before_compaction", "quiet" (the
    active segment holds no event) and "busy" (it holds a decision)."""
    log = writer_of(store)
    batches = 0

    def write() -> None:
        nonlocal batches
        v = value if batches % 2 else value + 90.0
        batches += 1
        store.append_batch([({**CPU, "host": h}, clock.now, v) for h in "ab"])
        clock.now += 1

    def roll() -> None:
        active = log.segments()[-1].start
        while log.segments()[-1].start == active:
            write()

    roll()
    roll()
    clock.now += TTL // 2
    while len(log.segments()) < 9:
        roll()
    mark("before_ttl")
    newest = log.segments()[1].newest_timestamp
    assert newest is not None  # the segment holds samples
    clock.now = newest + TTL + 1
    roll()
    mark("before_compaction")
    assert compact_inline(store) is not None
    assert compact_inline(store) is not None
    roll()
    roll()
    mark("quiet")
    write()
    mark("busy")


def memory_store(m: MemoryMedium, clock: Clock, log_id: bytes = LOG) -> TimeSeriesStore:
    log = LogWriter(m, SIZE, new_log_id=lambda: log_id)
    try:
        return with_log(
            store_over(log, [_hot()], clock=clock, retention=Retention(ttl_ms=TTL)),
            log,
            m,
        )
    except BaseException:
        log.close()
        raise


@dataclass(frozen=True)
class _Built:
    """A history's copies at its marks (see _history), and its segments' starts:
    the closed ones but the newest, the newest closed one, the active one."""

    before_ttl: MemoryMedium
    before_compaction: MemoryMedium
    quiet: MemoryMedium
    busy: MemoryMedium
    older: list[int]
    hot: int
    active: int


@functools.cache
def built_log(value: float = 1.0, log_id: bytes = LOG) -> _Built:
    """The history on a memory medium, with a copy at each mark. The same writes
    whatever the arguments, so every twin's segments start at the same LSNs
    and have the same sizes: `value` another history of the same log."""
    m, clock = MemoryMedium(), Clock()
    marks: dict[str, MemoryMedium] = {}
    store = memory_store(m, clock, log_id)
    _history(store, clock, value, lambda name: marks.setdefault(name, copied(m)))
    segments = writer_of(store).segments()
    store.close()
    *older, hot, active = (s.start for s in segments)
    assert [s.compacted for s in segments[:3]] == [True, True, False]
    assert segment_name(0) not in marks["quiet"].names()  # the TTL deleted one
    return _Built(
        marks["before_ttl"], marks["before_compaction"], marks["quiet"], marks["busy"],
        older, hot, active,
    )  # fmt: skip


def _segment_of(name: str) -> int:
    return int(name[4:-4])


# --- the damage, one function per kind --------------------------------------------------
#
# Each takes a copy of the quiet log (the busy one for the audit) and changes
# it as an operator, a bad restore or a disk might; each returns the start of
# the segment a refusal must name.


def _rewrite(m: MemoryMedium, name: str, records: Sequence[tuple[int, bytes]]) -> None:
    """File `name` written again with these (type, payload) records, each at the
    LSN its position gives, as a writer would have written them."""
    m.delete(name)
    file = m.open(name, base_of(name))
    list(file.recover())
    for rtype, payload in records:
        file.append(rtype, payload)


def _missing_middle(m: MemoryMedium, b: _Built) -> int:
    m.delete(segment_name(b.older[3]))
    return b.older[3]


def _missing_front(m: MemoryMedium, b: _Built) -> int:
    m.delete(compacted_name(b.older[0]))
    return b.older[0]


def _extra(m: MemoryMedium, b: _Built) -> int:
    # The segment the TTL deleted, put back.
    m.replace(segment_name(0), b.before_ttl.content(segment_name(0)))
    return 0


def _swapped(m: MemoryMedium, b: _Built) -> int:
    # Another history's segment of the same start and size, outside the hot tail.
    name = segment_name(b.older[2])
    twin = copied(built_log(value=3.0).quiet)
    assert twin.size(name) == m.size(name)
    m.replace(name, twin.content(name), b.older[2])
    return b.older[2]


def _col_to_seg(m: MemoryMedium, b: _Built) -> int:
    start = b.older[0]
    m.delete(compacted_name(start))
    m.replace(segment_name(start), b.before_compaction.content(segment_name(start)), start)
    return start


def _torn_inside(m: MemoryMedium, name: str) -> None:
    # What a flipped byte is to a reader: a record whose CRC fails, with valid
    # ones after it (the model has no CRC, so the record is replaced by the
    # bytes no record is).
    entries = m.content(name)
    entries[len(entries) // 2] = TORN
    m.replace(name, entries, base_of(name))


def _flipped_seg(m: MemoryMedium, b: _Built) -> int:
    _torn_inside(m, segment_name(b.older[3]))
    return b.older[3]


def _flipped_col(m: MemoryMedium, b: _Built) -> int:
    _torn_inside(m, compacted_name(b.older[1]))
    return b.older[1]


def _catalog_cut(m: MemoryMedium, b: _Built) -> int:
    # The first series' definition, which only the catalog holds now (its
    # segment was deleted): the first retained segment samples a series never
    # defined.
    name = catalog_name(0)
    records = []
    for _, rtype, payload in whole_records(m, name):
        if rtype == RecordType.DEFINITIONS:
            kept = [(lsn, d) for lsn, d in decode_catalog(rtype, payload) if d.series_id != 1]
            records.append((rtype, encode_catalog(kept)))
        else:
            records.append((rtype, payload))
    _rewrite(m, name, records)
    return b.older[0]


def _catalog_stray(m: MemoryMedium, b: _Built) -> int:
    # A definition no segment holds, at an LSN inside a retained segment:
    # the catalog is written after the log, so it can't lead it.
    lsn = b.older[3] + 1
    labels = {**CPU, "host": "nowhere"}
    extra = encode_catalog([(lsn, SeriesDefined(SeriesId(99), Labels.of(labels)))])
    records = [(t, p) for _, t, p in whole_records(m, catalog_name(0))]
    _rewrite(m, catalog_name(0), [*records, (RecordType.DEFINITIONS, extra)])
    return b.older[3]


def _audit_leads(m: MemoryMedium, b: _Built) -> int:
    # The records the audit's newest entries are about, gone from the end of
    # the active segment: the audit names an LSN the log doesn't hold.
    audit = AuditLog(m.open(AUDIT))
    audit.recover(LOG)
    entries = [
        (lsn, t, p) for lsn, t, p in whole_records(m, segment_name(b.active))
        if lsn + HEADER_SIZE + len(p) <= audit.last
    ]  # fmt: skip
    m.replace(segment_name(b.active), entries, b.active)
    return b.active


def _scraping_leaders(m: MemoryMedium, b: _Built) -> int:
    head = snapshot_codec.decode(head_payloads(m, b.active))
    damaged = dataclasses.replace(head, scraping_leaders={"eu": ("b", 3)})
    rewrite_head(m, b.active, snapshot_codec.encode(damaged))
    return b.active


def _every_segment_gone(m: MemoryMedium, b: _Built) -> int:
    # An emptied wal/: the catalog and the audit log name what is lost. The
    # refusal names the catalog's first entry, not a segment: none is left.
    for name in [n for n in m.names() if n.startswith("wal/")]:
        m.delete(name)
    return b.older[0]


def _section(m: MemoryMedium, b: _Built) -> int:
    head = snapshot_codec.decode(head_payloads(m, b.active))
    [identity] = head.checks
    damaged = dataclasses.replace(head, checks={identity: b"\x01"})  # a count, nothing after
    rewrite_head(m, b.active, snapshot_codec.encode(damaged))
    return b.active


DAMAGE = {
    "missing_middle": _missing_middle,
    "missing_front": _missing_front,
    "extra": _extra,
    "swapped": _swapped,
    "col_to_seg": _col_to_seg,
    "flipped_seg": _flipped_seg,
    "flipped_col": _flipped_col,
    "catalog_cut": _catalog_cut,
    "catalog_stray": _catalog_stray,
    "audit_leads": _audit_leads,
    "scraping_leaders": _scraping_leaders,
    "section": _section,
    "every_segment_gone": _every_segment_gone,
}


def _damaged(kind: str) -> tuple[MemoryMedium, int]:
    b = built_log()
    m = copied(b.busy if kind == "audit_leads" else b.quiet)
    return m, DAMAGE[kind](m, b)


_REFUSALS = (WALCorrupted, MalformedState)
"""How a damaged log is refused. Any other exception is a bug of the reader that
raised it, and stays one when the other reader raises the same."""


def _full_read(m: MemoryMedium) -> type[BaseException] | None:
    """What a full-read start of a copy of `m` raises, None if it starts."""
    try:
        open_full_read_store(copied(m), _config(), restart_tools.down(), Clock(10**6), LOG).close()
    except _REFUSALS as error:
        return type(error)
    return None


def _verified(m: MemoryMedium) -> type[BaseException] | None:
    try:
        verify_log(m)
    except _REFUSALS as error:
        return type(error)
    return None


# --- the differential: verify accepts exactly what a full read accepts ------------------


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(kind=st.sampled_from([None, *DAMAGE]))
@example(kind=None)
@example(kind="section")
def test_verify_accepts_what_a_full_read_accepts(kind: str | None) -> None:
    m = copied(built_log().quiet) if kind is None else _damaged(kind)[0]
    before = medium_tools.files(m)
    expected = _full_read(m)
    assert _verified(m) is expected
    assert (expected is None) == (kind is None)
    assert medium_tools.files(m) == before


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(data=st.data())
def test_a_flip_anywhere_is_refused_as_a_full_read_refuses_it(data: st.DataObject) -> None:
    # Any record of any file a full read reads, made one no reader takes:
    # verify and the full read agree on every one, by type.
    m = copied(built_log().quiet)
    name = data.draw(st.sampled_from([n for n in m.names() if n != AUDIT]))
    entries = m.content(name)
    entries[data.draw(st.integers(0, len(entries) - 1))] = TORN
    m.replace(name, entries, base_of(name))
    before = medium_tools.files(m)
    assert _verified(m) is _full_read(m)
    assert medium_tools.files(m) == before


# --- one refusal per damage kind, naming the segment ------------------------------------


def _refuses(m: MemoryMedium, segment: int, match: str) -> None:
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match) as refused:
        verify_log(m)
    # By its start: "segment S", or where the segment before it ends.
    assert re.search(rf"\b{segment}\b", str(refused.value))
    assert medium_tools.files(m) == before


def test_verify_accepts_the_built_log() -> None:
    b = built_log()
    report = verify_log(copied(b.quiet))
    assert report == VerifyReport(len(b.older) + 2, b.older[0], report.end)
    assert report.end == b.active + b.quiet.size(segment_name(b.active))


def test_verify_reports_the_valid_end_before_a_torn_tail() -> None:
    # A torn tail is a crash's, not damage: accepted, and not counted.
    b = built_log()
    m = copied(b.busy)
    end = b.active + m.size(segment_name(b.active))
    m.tear(segment_name(b.active))
    assert verify_log(m).end == end


def test_verify_refuses_a_segment_missing_from_the_middle() -> None:
    m, start = _damaged("missing_middle")
    _refuses(m, start, f"ends at {start}, not")


def test_verify_refuses_a_segment_missing_from_the_front() -> None:
    m, start = _damaged("missing_front")
    _refuses(m, start, "the manifest lists")


def test_verify_refuses_an_extra_segment() -> None:
    # The full read starts from it, so the gap after it refuses it.
    m, start = _damaged("extra")
    _refuses(m, start, f"segment {start} ends at")


def test_verify_catches_a_same_size_replacement_outside_the_hot_tail() -> None:
    # The start checks the swapped segment's name, form and size only, so it
    # starts; verify reads it, and it doesn't follow the one before it.
    m, start = _damaged("swapped")
    store_over(LogWriter(copied(m), SIZE), [_hot()], clock=Clock(10**6)).close()
    _refuses(m, start, "does not follow the one before it")


def test_compaction_refuses_a_same_size_replacement_it_reads_first() -> None:
    # The start passes the swapped `.seg` (name, form and size). The builder
    # is its first reader: the `.col` it makes carries that history's chain
    # hash, not the one the manifest lists for the segment, so the seal
    # refuses it, the job is aborted, and the `.seg` stays for verify to name.
    b = built_log()
    m = copied(b.quiet)
    swapped = b.older[2]
    name = segment_name(swapped)
    m.replace(name, built_log(value=3.0).quiet.content(name), swapped)
    store = memory_store(m, Clock(10**6))
    try:
        assert store.compactable() == swapped
        built = compacted.build(store.log_id, swapped, read_segment(m, swapped))
        assert store.compaction_begin(swapped)
        assert store.compaction_write(swapped, built.records)
        assert not store.compaction_commit(swapped, built.physical_hash)
        assert name in m.names()
        assert compacted_name(swapped) not in m.names()
        assert not log_of(store).manifest()[2].compacted
    finally:
        store.close()


def test_verify_refuses_a_col_replaced_by_its_seg() -> None:
    m, start = _damaged("col_to_seg")
    _refuses(m, start, "its .col is missing")


def test_verify_refuses_a_flipped_record_in_a_closed_seg() -> None:
    m, start = _damaged("flipped_seg")
    _refuses(m, start, "WAL corrupted at LSN")


def test_verify_refuses_a_flipped_record_in_a_col() -> None:
    m, start = _damaged("flipped_col")
    _refuses(m, start, "WAL corrupted at LSN")


def test_verify_refuses_a_catalog_without_a_definition() -> None:
    m, start = _damaged("catalog_cut")
    _refuses(m, start, "sample of series 1, dropped or never defined")


def test_verify_refuses_a_catalog_entry_the_log_does_not_hold() -> None:
    m, start = _damaged("catalog_stray")
    _refuses(m, start, f"segment {start}: catalog holds definitions the log doesn't")


def test_verify_refuses_an_audit_leading_the_log() -> None:
    m, start = _damaged("audit_leads")
    _refuses(m, start, "audit leads the log")


def test_verify_refuses_a_snapshot_whose_scraping_leaders_disagree() -> None:
    m, start = _damaged("scraping_leaders")
    _refuses(m, start, "the scraping leaders in segment")


def test_verify_refuses_a_check_section_not_of_its_type() -> None:
    m, start = _damaged("section")
    _refuses(m, start, "snapshot")


def test_verify_refuses_a_retry_count_below_one() -> None:
    with pytest.raises(ValueError, match="retries"):
        verify_log(copied(built_log().quiet), retries=0)


# --- the files a local start passes unread, which verify reads --------------------------


def test_verify_refuses_an_older_col_of_another_log() -> None:
    # The `.col` of the same start and size from another log: a local start
    # passes it unread (its first reader refuses it); verify reads it.
    b, other = built_log(), built_log(log_id=OTHER)
    m = copied(b.quiet)
    name = compacted_name(b.older[1])
    m.replace(name, other.quiet.content(name))
    assert m.size(name) == b.quiet.size(name)
    store_over(LogWriter(copied(m), SIZE), [_hot()], clock=Clock(10**6)).close()
    _refuses(m, b.older[1], "belongs to another log")


def test_verify_refuses_an_older_col_of_another_history() -> None:
    # The same log's `.col` of another history: another chain hash and
    # another physical hash, the same size. Served unread until verify.
    b = built_log()
    m = copied(b.quiet)
    name = compacted_name(b.older[1])
    m.replace(name, built_log(value=3.0).quiet.content(name))
    assert m.size(name) == b.quiet.size(name)
    store_over(LogWriter(copied(m), SIZE), [_hot()], clock=Clock(10**6)).close()
    _refuses(m, b.older[1], f"segment {b.older[1]} does not follow the one before it")


# --- read-only: no byte changes, beside ingest -------------------------------------------


class _Spying(FileOps):
    """The real calls, each noted with its flags where it has any."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        self.calls.append(("open", flags))
        return super().open(path, flags, mode)

    @staticmethod
    def _note(name: str) -> Callable[..., Any]:
        """The FileOps method `name`, noting each call (a factory for the members below)."""

        def wrap(self: _Spying, *args: object) -> object:
            self.calls.append((name, 0))
            return getattr(FileOps, name)(self, *args)

        return wrap

    write = _note("write")
    truncate = _note("truncate")
    unlink = _note("unlink")
    fsync = _note("fsync")
    sync_directory = _note("sync_directory")
    lock = _note("lock")
    mkdir = _note("mkdir")


def _disk_log(root: Path) -> SimpleNamespace:
    """The history on disk, closed; the starts of its segments."""
    clock = Clock()
    store = open_disk_store(
        root, [_hot()], None, clock, segment_size=SIZE, retention=Retention(ttl_ms=TTL)
    )
    _history(store, clock, 1.0, lambda _name: None)
    starts = [s.start for s in writer_of(store).segments()]
    store.close()
    return SimpleNamespace(starts=starts, now=clock.now)


def _tree(root: str | os.PathLike[str]) -> dict[str, tuple[bytes, int]]:
    """Every file under `root`: its bytes and its mtime (ns)."""
    return {
        os.path.relpath(os.path.join(parent, f), root): (
            pathlib.Path(parent, f).read_bytes(),
            os.stat(os.path.join(parent, f)).st_mtime_ns,
        )
        for parent, _, files in os.walk(root)
        for f in files
    }


def test_verify_writes_nothing(tmp_path: Path) -> None:
    built = _disk_log(tmp_path)
    # A torn tail too, which a start would cut.
    with open(tmp_path / segment_name(built.starts[-1]), "ab") as tail:
        tail.write(b"\x01\x02\x03")
    before = _tree(tmp_path)
    ops = _Spying()
    with DiskMedium(tmp_path, base_of, ops=ops, read_only=True) as medium:
        report = verify_log(medium)
    assert report.segments == len(built.starts)
    assert _tree(tmp_path) == before
    named = {name for name, _ in ops.calls}
    assert named.isdisjoint(
        {"write", "truncate", "unlink", "fsync", "sync_directory", "lock", "mkdir"}
    )
    opens = [flags for name, flags in ops.calls if name == "open"]
    assert opens
    assert all(not flags & (os.O_CREAT | os.O_RDWR | os.O_WRONLY) for flags in opens)


def test_verify_refuses_a_flipped_byte_on_disk_and_changes_nothing(tmp_path: Path) -> None:
    # A real CRC: a byte flipped inside a closed `.seg` older than the hot tail.
    built = _disk_log(tmp_path)
    start = built.starts[3]
    path = tmp_path / segment_name(start)
    data = bytearray(path.read_bytes())
    data[len(data) // 2] ^= 0xFF
    path.write_bytes(data)
    before = _tree(tmp_path)
    with (
        DiskMedium(tmp_path, base_of, read_only=True) as medium,
        pytest.raises(WALCorrupted, match=f"segment {start}: WAL corrupted at LSN"),
    ):
        verify_log(medium)
    assert _tree(tmp_path) == before


def test_verify_runs_beside_ingest(tmp_path: Path) -> None:
    _disk_log(tmp_path)
    clock = Clock(10**6)
    store = open_disk_store(
        tmp_path, [_hot()], None, clock, segment_size=SIZE, retention=Retention(ttl_ms=TTL)
    )
    try:
        with pytest.raises(DirectoryLocked):  # ingest holds the directory
            DiskMedium(tmp_path, base_of)
        with DiskMedium(tmp_path, base_of, read_only=True) as medium:
            verify_log(medium)
        store.append(CPU, clock.now, 1.0)  # and ingest goes on
    finally:
        store.close()


@pytest.fixture
def beside_ingest(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """verify's full reads on disk, with `ingest`'s work done at a chosen moment of
    each pass: `act(moment)` is called with "opened" once a full read has opened
    every file and read none of their records, and with "read" once it has read
    them all, before it checks the files against its manifest. The files are
    real: what ingest deletes, verify still holds open, as on any POSIX disk.
    `passes` counts the full reads begun."""
    state = SimpleNamespace(act=lambda _moment: None, passes=0)

    class Interleaved(LogReader):
        def __init__(self, medium: Medium, *, full_read: bool = False, **kwargs: Any) -> None:
            # The active segment is read last: its last record given, every
            # record was, and nothing was checked against the files yet.
            def read(name: str) -> None:
                assert spy.listed is not None
                if name == max(n for n in spy.listed if n.startswith("wal/")):
                    state.act("read")

            spy = medium_tools.PortSpy(medium, read)
            super().__init__(spy if full_read else medium, full_read=full_read, **kwargs)
            self._interleaved = full_read
            state.passes += full_read

        @override
        def recover(self) -> tuple[Snapshot, Iterator[Recorded[DomainEvent]]]:
            snapshot, events = super().recover()

            def opened() -> Iterator[Recorded[DomainEvent]]:
                state.act("opened")
                yield from events

            return snapshot, opened() if self._interleaved else events

    monkeypatch.setattr("gregoreo.verify.LogReader", Interleaved)
    return state


def _ingest_beside(root: Path) -> tuple[TimeSeriesStore, Clock]:
    """The history on disk, then `ingest` on it again: its clock where the history
    left it, so nothing is past the TTL until a test moves it."""
    built = _disk_log(root)
    clock = Clock(built.now)
    store = open_disk_store(
        root, [_hot()], None, clock, segment_size=SIZE, retention=Retention(ttl_ms=TTL)
    )
    return store, clock


def _retention_deletes_the_oldest(store: TimeSeriesStore, clock: Clock) -> int:
    """`ingest` rolls, and its retention pass deletes the oldest closed segment:
    the fact in the new active segment, then the file. Its start."""
    log = writer_of(store)
    oldest = log.segments()[0]
    assert oldest.newest_timestamp is not None  # the segment holds samples
    clock.now = max(clock.now, oldest.newest_timestamp + TTL + 1)
    active = log.segments()[-1].start
    while log.segments()[-1].start == active:
        store.append_batch([({**CPU, "host": h}, clock.now, 1.0) for h in "ab"])
        clock.now += 1
    assert log.segments()[0].start != oldest.start
    return oldest.start


@pytest.mark.parametrize("moment", ["opened", "read"])
@pytest.mark.parametrize("work", ["retention", "compaction"])
def test_verify_on_disk_accepts_a_segment_ingest_deletes_after_it_was_opened(
    tmp_path: Path, beside_ingest: SimpleNamespace, moment: str, work: str
) -> None:
    # A full read opens every file before it reads any, and holds them open:
    # a segment `ingest` deletes (retention) or retires (a compaction commit)
    # after that is still read whole, by its open handle. Its fact is in the
    # active segment, read by the pass ("opened": the compaction's) or
    # written after the pass read it, or into a segment the pass never
    # listed (the rest). Either way the facts, read again at the end, say
    # the segment went: the pass stands, and is not read again. Every pass
    # beside a busy `ingest` meets this: retention and compaction run every
    # hour, a full read of a month's log takes longer.
    store, clock = _ingest_beside(tmp_path)
    done: list[int] = []

    def act(when: str) -> None:
        if when != moment:
            return
        if work == "retention":
            done.append(_retention_deletes_the_oldest(store, clock))
        else:
            start = compact_inline(store)
            assert start is not None
            done.append(start)

    beside_ingest.act = act
    try:
        with DiskMedium(tmp_path, base_of, read_only=True) as medium:
            report = verify_log(medium)
        gone = segment_name(done[0])
        assert not (tmp_path / gone).exists()  # read, then deleted under the pass
        assert beside_ingest.passes == 1
        assert len(done) == 1
        assert report.start <= done[0]
    finally:
        store.close()


def test_verify_on_disk_refuses_an_rm_of_a_segment_it_read(
    tmp_path: Path, beside_ingest: SimpleNamespace
) -> None:
    # The operator's `rm` of a middle segment, after verify read it: no fact
    # says it went, a local read of the directory as it is now refuses it,
    # and so does verify, at once.
    store, _ = _ingest_beside(tmp_path)
    middle = segment_name(writer_of(store).segments()[3].start)
    store.close()

    def act(when: str) -> None:
        if when == "read":
            (tmp_path / middle).unlink()

    beside_ingest.act = act
    with (
        DiskMedium(tmp_path, base_of, read_only=True) as medium,
        pytest.raises(WALCorrupted, match=f"{middle}: read, then gone, and no fact says it went"),
    ):
        verify_log(medium)
    assert beside_ingest.passes == 1


@pytest.mark.parametrize("rolled", [False, True], ids=["busy", "just rolled"])
def test_verify_on_disk_refuses_an_rm_of_the_active_segment_it_read(
    tmp_path: Path, beside_ingest: SimpleNamespace, *, rolled: bool
) -> None:
    # The active segment, removed after the pass read it: no fact deletes an
    # active segment (retention deletes the oldest closed one), and the log
    # as it is now ends before it, so its last records are lost. Refused, as
    # any segment read and then gone that no fact explains. Just rolled, the
    # log without it is one a local start accepts (nothing else names its
    # records yet), and its manifest doesn't list it: "unlisted" alone would
    # pass that loss as retention, "below every retained segment" doesn't.
    store, clock = _ingest_beside(tmp_path)
    log = log_of(store)
    before = log.segments()[-1].start
    while rolled and log.segments()[-1].start == before:
        store.append_batch([({**CPU, "host": h}, clock.now, 1.0) for h in "ab"])
        clock.now += 1
    active = segment_name(log.segments()[-1].start)
    store.close()

    def act(when: str) -> None:
        if when == "read":
            (tmp_path / active).unlink()

    beside_ingest.act = act
    with (
        DiskMedium(tmp_path, base_of, read_only=True) as medium,
        pytest.raises(WALCorrupted, match=f"{active}: read, then gone, and no fact says it went"),
    ):
        verify_log(medium)
    assert beside_ingest.passes == 1


def test_verify_on_disk_reads_a_col_committed_under_it(
    tmp_path: Path, beside_ingest: SimpleNamespace
) -> None:
    # A compaction commits while the pass reads, its fact read by the pass:
    # the `.col` is read then, late, not taken on the fact's word. Damaged
    # (a flipped byte, the same size), it is refused, by this pass and by
    # the next, which lists it.
    store, _ = _ingest_beside(tmp_path)
    done: list[int] = []

    def act(when: str) -> None:
        if when == "opened" and not done:
            start = compact_inline(store)
            assert start is not None
            done.append(start)
            path = tmp_path / compacted_name(start)
            data = bytearray(path.read_bytes())
            data[len(data) // 2] ^= 0xFF
            path.write_bytes(data)

    beside_ingest.act = act
    try:
        with (
            DiskMedium(tmp_path, base_of, read_only=True) as medium,
            pytest.raises(WALCorrupted) as refused,
        ):
            verify_log(medium)
        assert re.search(rf"\b{done[0]}\b", str(refused.value))
        assert "changed under verify" not in str(refused.value)
    finally:
        store.close()


# --- the retry rule: a segment that goes under verify -----------------------------------


class _Shared:
    """A medium over another's files, as a second process sees one directory:
    what a read-only `DiskMedium` does, it does too (a missing name is
    FileNotFoundError, never created).

    `on_open(name, medium)` runs before each open and `on_names(medium)`
    before each listing. `full` says whether the log opening it is a full read
    (verify's pass) or a local one (its read of the manifest), as the
    `full_reads` fixture marks it, `full_reads` how many full ones began, and `since_full` how many
    local ones since the last of them; `read` holds the names recovered (read)
    since it was cleared. Triggers keyed on these, not on how many times a
    file was opened: the order of opens is the log's business."""

    def __init__(
        self,
        medium: MemoryMedium,
        on_open: Callable[[str, _Shared], None] | None = None,
        on_names: Callable[[_Shared], None] | None = None,
    ) -> None:
        self._medium = medium
        self.on_open = on_open or (lambda _name, _medium: None)
        self._on_names = on_names or (lambda _medium: None)
        self.full: bool | None = None
        self.full_reads = self.since_full = 0
        self.read: set[str] = set()

    def names(self) -> list[str]:
        self._on_names(self)
        return self._medium.names()

    def open(self, name: str, base: int = 0) -> _Watched:
        self.on_open(name, self)
        if name not in self._medium.names():
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), name)
        return _Watched(self._medium.open(name, base), name, self.read)

    def delete(self, name: str) -> None:
        self._medium.delete(name)

    def size(self, name: str) -> int:
        if name not in self._medium.names():
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), name)
        return self._medium.size(name)


class _Watched:
    """A file that notes in `read` that it was read (recovered)."""

    def __init__(self, file: MemoryRecordFile, name: str, read: set[str]) -> None:
        self._file, self._name, self._read = file, name, read

    @property
    def end(self) -> int:
        return self._file.end

    def recover(
        self, *, strict: bool = False, cut: bool = True
    ) -> Generator[tuple[int, int, bytes]]:
        self._read.add(self._name)
        return self._file.recover(strict=strict, cut=cut)

    def cut_tail(self, at: int | None = None) -> None:
        self._file.cut_tail(at)

    def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
        return self._file.read(start)

    def follow(self, start: int) -> Iterator[tuple[int, int, bytes]]:
        return self._file.follow(start)

    def append(self, rtype: int, payload: bytes) -> int:
        return self._file.append(rtype, payload)

    def close(self) -> None:
        self._file.close()


@pytest.fixture
def full_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """verify's logs mark on a `_Shared` medium whether they read it whole: the
    store's a full read, its reader of the manifest a local one."""

    class MarkingReader(LogReader):
        def __init__(self, medium: Medium, *, full_read: bool = False, **kwargs: Any) -> None:
            if isinstance(medium, _Shared):
                medium.full = full_read
                medium.full_reads += full_read
                medium.since_full = 0 if full_read else medium.since_full + 1
            super().__init__(medium, full_read=full_read, **kwargs)

    monkeypatch.setattr("gregoreo.verify.LogReader", MarkingReader)


def _serving() -> tuple[MemoryMedium, TimeSeriesStore, Clock]:
    """A live store over a copy of the quiet log: `ingest`, beside verify."""
    m = copied(built_log().quiet)
    clock = Clock(10**6)
    return m, memory_store(m, clock), clock


def _goes(store: TimeSeriesStore, clock: Clock) -> None:
    """The oldest closed segment deleted by the store's own retention, its fact
    first: the wall clock set to the TTL past the next segment with samples
    (its newest is then the cutoff, so it stays; a segment between with no
    samples goes with its neighbours), and new series written at that time
    until the log rolls, after which retention runs. New series, so no
    sample is out of order whatever the history's own times; the clock
    stands still meanwhile, or the cutoff would pass the segment to keep."""
    log = writer_of(store)
    newest = next(s.newest_timestamp for s in log.segments()[1:] if s.newest_timestamp is not None)
    clock.now = newest + TTL
    active = log.segments()[-1].start
    batch = 0
    while log.segments()[-1].start == active:  # until it rolls: retention follows
        store.append_batch(
            [({**CPU, "host": f"{active}.{batch}.{h}"}, clock.now, 1.0) for h in "ab"]
        )
        batch += 1


class _Once:
    """`on_open` that runs `then()` the first time `when(name, medium)` holds;
    `fired` names the file it ran at."""

    def __init__(self, when: Callable[[str, _Shared], object], then: Callable[[], object]) -> None:
        self.when, self.then = when, then
        self.fired: list[str] = []

    def __call__(self, name: str, medium: _Shared) -> None:
        if not self.fired and self.when(name, medium):
            self.fired.append(name)
            self.then()


@pytest.mark.usefixtures("full_reads")
def test_verify_retries_when_a_segment_goes_under_it() -> None:
    m, store, clock = _serving()
    victim = writer_of(store).segments()[0].name
    under = _Once(lambda name, medium: name == victim and medium.full, lambda: _goes(store, clock))
    report = verify_log(_Shared(m, on_open=under))
    assert under.fired == [victim]
    assert report.start == writer_of(store).segments()[0].start
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_verify_refuses_a_segment_gone_under_it_without_a_fact() -> None:
    m, store, _ = _serving()
    victim = writer_of(store).segments()[0].name
    under = _Once(
        lambda name, medium: name == victim and medium.full,
        lambda: m.delete(victim),  # by no rule of ours: no fact
    )
    with pytest.raises(WALCorrupted, match=f"{victim}: listed, then missing"):
        verify_log(_Shared(m, on_open=under))
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_verify_refuses_an_operator_s_rm_of_a_listed_segment_under_it() -> None:
    # A segment in the middle, removed while verify reads, by no rule of
    # ours: the manifest read again still lists it, a local start refuses
    # the directory as it is now, and so does verify.
    m, store, _ = _serving()
    middle = writer_of(store).segments()[3].name
    under = _Once(lambda name, medium: name == middle and medium.full, lambda: m.delete(middle))
    before = {name: f for name, f in medium_tools.files(m).items() if name != middle}
    with pytest.raises(WALCorrupted, match=f"{middle}: listed, then missing"):
        verify_log(_Shared(m, on_open=under))
    assert under.fired == [middle]
    assert medium_tools.files(m) == before  # the operator's removal, and nothing else
    store.close()


def test_verify_keeps_a_pass_whose_read_segment_went_by_a_fact() -> None:
    # The full read listed and read the oldest segment, retention deleted it
    # (its fact after the active segment was read), and the read's check of
    # the files finds it gone: the manifest read again says why, so the pass
    # stands, its report naming the segment it read. Not read again.
    m, store, clock = _serving()
    victim = writer_of(store).segments()[0].name
    start = writer_of(store).segments()[0].start
    fired: list[str] = []

    def under(medium: _Shared) -> None:
        # The oldest segment was read, which only a full read does (a local
        # one passes it unread): this listing is the full read's check of
        # the files, after every segment was read.
        if victim in medium.read and not fired:
            fired.append(victim)
            _goes(store, clock)

    report = verify_log(_Shared(m, on_names=under))
    assert fired
    assert report.start == start != writer_of(store).segments()[0].start
    store.close()


def _in_each_full_read(
    m: MemoryMedium, store: TimeSeriesStore, goes: Callable[[], object]
) -> _Shared:
    """`m`, the medium of `store`, on which `goes` is done once in each full read: when that has read
    every segment, and looks which files are there."""

    done = 0  # the full reads in which it was

    def on_names(medium: _Shared) -> None:
        nonlocal done
        every = {one.name for one in writer_of(store).segments()}
        if medium.full and done < medium.full_reads and every <= medium.read:
            done += 1
            medium.read.clear()
            goes()

    return _Shared(m, on_names=on_names)


@pytest.mark.usefixtures("full_reads")
@pytest.mark.parametrize("lies", [False, True], ids=["sound", "a section missing"])
@pytest.mark.parametrize("how", ["quiet", "compaction", "retention"])
def test_verify_reads_as_a_start_does_beside_an_ingest_that_never_rests(
    how: str, *, lies: bool
) -> None:
    """A read of a long log takes longer than the hour between two compactions, so some file goes
    in every full read there is. A fact explains it, and the read stands. What only a start would
    find is to be found all the same."""
    m = MemoryMedium()
    store = memory_store(m, Clock(1))
    log = writer_of(store)
    roll = log.roll

    def forgets(lsn: int) -> Snapshot:
        return dataclasses.replace(store.snapshot(lsn), checks={})

    # Nine segments, of which a start reads the last two: the lie is in the older one of them.
    vars(log)["roll"] = lambda snapshot: roll(
        forgets if lies and len(log.segments()) == 7 else snapshot
    )
    at = itertools.count(1)
    while len(log.segments()) < 9:
        store.append(CPU, next(at), 1.0)
    first_of_a_start = log.segments()[-2].start
    went: list[str] = []

    def goes() -> None:
        before = set(m.names())
        if how == "compaction":
            assert compact_inline(store) is not None
        elif how == "retention":
            delete_oldest(log)
        went.extend(before - set(m.names()))

    shared = _in_each_full_read(m, store, goes)
    for run in (1, 2):
        if lies:
            said = rf"^as a start reads it: .*segment {first_of_a_start}'s section of hot@"
            with pytest.raises(WALCorrupted, match=said):
                verify_log(shared)
        else:
            assert verify_log(shared).quarantined == ()
        assert len(went) == (0 if how == "quiet" else run)  # one full read was enough
    assert log.segments()[-2].start == first_of_a_start
    store.close()


@pytest.mark.usefixtures("full_reads")
@pytest.mark.parametrize("busy", [False, True], ids=["after a quiet read", "after a busy one"])
def test_a_file_that_goes_under_each_read_of_a_start_makes_verify_give_up(*, busy: bool) -> None:
    """That read stands no better on a log that moves than the full one: the pass is made again,
    as often as `retries` says. After a busy full read it is the second local one, as the
    manifest is read again before it."""
    m, store, clock = _serving()
    moved = 0

    def under(_name: str, medium: _Shared) -> None:
        nonlocal moved
        if medium.since_full == 1 + busy and moved < medium.full_reads:
            moved += 1
            _goes(store, clock)

    shared = _in_each_full_read(m, store, lambda: busy and compact_inline(store))
    shared.on_open = under
    with pytest.raises(LogKeptMoving, match="the log changed under verify 2 times"):
        verify_log(shared, retries=2)
    assert shared.full_reads == moved == 2
    store.close()


@pytest.mark.usefixtures("full_reads")
@pytest.mark.parametrize("busy", [False, True], ids=["quiet", "a compaction too"])
def test_a_segment_that_retention_takes_at_any_moment_is_no_damage(*, busy: bool) -> None:
    """`verify` reads the log more than once, and each time as a file or a listing is asked for
    the log may move. Here it moves once, at each of these moments in turn: beside an `ingest`
    that did nothing else, or that compacted a segment during the first full read."""
    for moment in range(1, 1_000):
        m, store, clock = _serving()
        oldest = [one.start for one in writer_of(store).segments()[:2]]
        asked, compacts = 0, busy

        def moves(medium: _Shared) -> None:
            nonlocal asked, compacts
            asked += 1
            if compacts and medium.full and writer_of(store).segments()[-1].name in medium.read:  # noqa: B023
                compacts = False
                compact_inline(store)  # noqa: B023
            if asked == moment:  # noqa: B023 - called before the loop goes on
                _goes(store, clock)  # noqa: B023

        report = verify_log(_Shared(m, on_open=lambda _name, medium: moves(medium), on_names=moves))
        assert report.start in oldest
        assert report.quarantined == ()
        store.close()
        if asked < moment:
            break
    else:
        pytest.fail("never ran to its end")
    assert moment > 20


@pytest.mark.usefixtures("full_reads")
def test_verify_gives_up_when_the_log_changes_under_every_pass() -> None:
    m, store, clock = _serving()

    def under(name: str, medium: _Shared) -> None:
        # Each full read finds its oldest segment gone as it opens it.
        if medium.full and name == writer_of(store).segments()[0].name:
            _goes(store, clock)

    # Not WALCorrupted: nothing was found damaged, the log kept moving. The
    # last pass's refusal with it, so a damage behind the movement is still
    # named.
    with pytest.raises(
        LogKeptMoving,
        match=r"the log changed under verify 2 times; run it again \(the last pass: "
        r".*wal/\d+\.(seg|col)",
    ) as gave_up:
        verify_log(_Shared(m, on_open=under), retries=2)
    assert not isinstance(gave_up.value, WALCorrupted)
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_a_file_gone_while_the_manifest_is_read_again_is_a_change() -> None:
    # The full read meets the oldest segment gone; the manifest read again
    # meets the next one gone as well, as it opens it: a deletion in
    # progress, so the pass is retried, not refused.
    m, store, clock = _serving()
    first, second = (s.name for s in writer_of(store).segments()[:2])
    gone: list[str] = []

    def under(name: str, medium: _Shared) -> None:
        if (name == first and medium.full and not gone) or (
            name == second and not medium.full and gone == [first]
        ):
            gone.append(name)
            _goes(store, clock)

    report = verify_log(_Shared(m, on_open=under))
    assert gone == [first, second]
    assert report.start == writer_of(store).segments()[0].start
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_a_deletion_in_progress_after_a_pass_that_lost_a_file_reads_again() -> None:
    # The pass read the oldest segment, then it went with its fact; the
    # manifest read again meets the next one going as it opens it. No answer
    # yet from that read, so the pass is read again, and the second stands.
    m, store, clock = _serving()
    first, second = (s.name for s in writer_of(store).segments()[:2])
    gone: list[str] = []

    def on_names(medium: _Shared) -> None:
        if medium.full and first in medium.read and not gone:
            gone.append(first)
            _goes(store, clock)

    def on_open(name: str, medium: _Shared) -> None:
        if name == second and not medium.full and gone == [first]:
            gone.append(second)
            _goes(store, clock)

    report = verify_log(_Shared(m, on_open=on_open, on_names=on_names))
    assert gone == [first, second]
    assert report.start == writer_of(store).segments()[0].start
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_damage_found_after_the_log_moved_once_is_raised_at_once() -> None:
    # The first pass meets the oldest segment gone with its fact (the log
    # moved: read again); the second finds a segment of another history,
    # of the same size (what a local read passes), on a log that stood still
    # since. That is damage, raised by its own refusal, not read a third
    # time and reported as a log that kept moving.
    m, store, clock = _serving()
    log = writer_of(store)
    oldest = log.segments()[0].name
    swapped = next(s for s in log.segments()[1:-2] if not s.compacted)
    twin = built_log(value=3.0).quiet.content(swapped.name)
    passes: list[str] = []

    def under(name: str, medium: _Shared) -> None:
        if medium.full and name == oldest and not passes:
            passes.append(name)
            _goes(store, clock)
            m.replace(swapped.name, twin, swapped.start)

    with pytest.raises(WALCorrupted) as refused:
        verify_log(_Shared(m, on_open=under))
    assert passes == [oldest]
    assert str(refused.value) == f"segment {swapped.start} does not follow the one before it"
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_verify_refuses_a_col_it_read_that_went_and_came_back() -> None:
    # The pass read a `.col`; at its end the file is gone; by the manifest's
    # second read it is back. A retire explains a `.seg` that went, never a
    # `.col`: no writer of ours deletes a committed `.col` and writes it again.
    m, store, _ = _serving()
    col = next(s for s in writer_of(store).segments() if s.compacted).name
    away: dict[str, Any] = {}

    def on_names(medium: _Shared) -> None:
        if medium.full and col in medium.read and not away:
            away[col] = m.content(col)
            m.delete(col)
        elif not medium.full and away and col not in m.names():
            m.replace(col, away[col])

    with pytest.raises(WALCorrupted, match=f"{col}: read, then gone, and no fact says it went"):
        verify_log(_Shared(m, on_names=on_names))
    assert away
    store.close()


def test_a_full_read_start_refuses_a_file_gone_after_it_was_read() -> None:
    # A start holds the directory's lock: a file it read that is gone by the
    # end is a file lost, not one a writer deleted. Only `verify`'s read,
    # read-only, leaves it to the facts read again.
    m = copied(built_log().quiet)
    victim = next(n for n in m.names() if n.startswith("wal/"))

    def on_names(medium: _Shared) -> None:
        if victim in medium.read and victim in m.names():
            m.delete(victim)

    log = LogWriter(_Shared(m, on_names=on_names), SIZE, new_reader=locked_reader(full_read=True))
    try:
        with pytest.raises(WALCorrupted, match=f"the manifest lists {victim} of"):
            list(log.recover()[1])
    finally:
        log.close()


# Files a writer deletes with no change to the manifest, by its own rules
# (an `ingest` restart's finish_recovery deletes the last two, a failed commit
# the first): gone while verify reads, they are explained when the manifest
# read again (a local start of the directory as it is now) accepts the
# directory.


@pytest.mark.usefixtures("full_reads")
def test_verify_retries_when_an_aborted_compaction_s_col_goes() -> None:
    m, store, _ = _serving()
    start = store.compactable()
    assert start is not None
    assert store.compaction_begin(start)
    col = compacted_name(start)
    assert col in m.names()  # beside its `.seg`, no fact
    under = _Once(
        lambda name, medium: name == col and medium.full,
        lambda: store.compaction_abort(start),
    )
    report = verify_log(_Shared(m, on_open=under))
    assert under.fired == [col]
    assert col not in m.names()
    assert report.start == writer_of(store).segments()[0].start
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_verify_retries_when_a_partial_newer_catalog_generation_goes() -> None:
    # A newer generation without its end (a crash while one was written),
    # deleted by the next start: no segment changes.
    m, store, _ = _serving()
    partial = catalog_name(writer_of(store).segments()[-1].start)
    file = m.open(partial)
    list(file.recover())
    file.append(RecordType.CATALOG_HEADER, encode_catalog_header(CatalogHeader(LOG, 3)))
    under = _Once(lambda name, medium: name == partial and medium.full, lambda: m.delete(partial))
    report = verify_log(_Shared(m, on_open=under))
    assert under.fired == [partial]
    assert report.start == writer_of(store).segments()[0].start
    store.close()


@pytest.mark.usefixtures("full_reads")
def test_verify_retries_when_a_seg_is_retired_after_its_fact_was_read() -> None:
    # The SegmentCompacted is durable (in the hot tail, so in the manifest
    # verify read first), the `.seg` still beside its `.col`: the retire
    # comes while verify reads, and changes no manifest.
    m, store, _ = _serving()
    log = log_of(store)
    retire = log.retire_segment
    vars(log)["retire_segment"] = lambda _start: None
    start = compact_inline(store)
    assert start is not None
    del vars(log)["retire_segment"]  # the method again
    seg = segment_name(start)
    assert {seg, compacted_name(start)} <= set(m.names())
    under = _Once(lambda name, medium: name == seg and medium.full, lambda: retire(start))
    report = verify_log(_Shared(m, on_open=under))
    assert under.fired == [seg]
    assert seg not in m.names()
    assert report.start == log.segments()[0].start
    store.close()


# --- the read-only store ----------------------------------------------------------------


class _Plain:
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        pass


def test_read_only_store_refuses_writes() -> None:
    m = copied(built_log().quiet)
    before = medium_tools.files(m)
    store = store_over(LogReader(m, full_read=True), [_hot()], clock=Clock(10**6))
    try:
        writes: dict[str, Callable[[], object]] = {
            "append_batch": lambda: store.append_batch([(CPU, 10**6, 1.0)]),
            "append": lambda: store.append(CPU, 10**6, 1.0),
            "drop_series": lambda: store.drop_series(CPU, "no"),
            "compaction_begin": lambda: store.compaction_begin(0),
            "compaction_write": lambda: store.compaction_write(0, []),
            "compaction_commit": lambda: store.compaction_commit(0, bytes(32)),
            "compaction_abort": lambda: store.compaction_abort(0),
            "roll_and_retain": store.roll_and_retain,
            "subscribe": lambda: store.subscribe(_Plain()),
        }
        for name, write in writes.items():
            with pytest.raises(RuntimeError, match="read-only"):
                write()
            assert medium_tools.files(m) == before, name
    finally:
        store.close()
    assert medium_tools.files(m) == before


def test_a_read_only_store_never_finishes_recovery() -> None:
    # A start's repairs (the torn tail cut, the catalog caught up) wait for
    # finish_recovery, which a read-only store never calls.
    m = copied(built_log().busy)
    m.tear(segment_name(built_log().active))
    before = medium_tools.files(m)
    store_over(LogReader(m, full_read=True), [_hot()], clock=Clock(10**6)).close()
    assert medium_tools.files(m) == before


class _Still(Check):
    """hot's definition, so its identity; its evaluate never moves a series."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        return current


def test_verify_reports_a_mismatch_and_writes_nothing() -> None:
    # The active segment of "busy" holds a decision of hot. Replayed with a
    # check of hot's identity that decides nothing, verify's read-only store
    # quarantines it at that sample as a DecisionMismatch, which is how
    # verify reports it, and writes nothing: no fact, no audit, no repair.
    b = built_log()
    m = copied(b.busy)
    recorded = [e for e in memory_events(copied(m)) if e.cause is not None and e.lsn >= b.active]
    k = min(e.cause for e in recorded if e.cause is not None)
    first = next(e.event for e in recorded if e.cause == k)
    error = ErrorValue("DecisionMismatch", f"recorded {first} / recomputed nothing")
    still = _Still("hot", CPU, 50.0)
    assert still.identity == _hot().identity
    before = medium_tools.files(m)
    log = LogReader(m, full_read=True)
    with store_over(log, [still], clock=Clock(10**6)) as store:
        assert [(q.projection, q.lsn, q.error) for q in store.quarantined] == [(still, k, error)]
    assert medium_tools.files(m) == before


def test_verify_refuses_an_audit_entry_past_the_log() -> None:
    # An entry naming an LSN past the active segment's end: what an audit of
    # another log, or a log that lost its tail, holds.
    b = built_log()
    m = copied(b.busy)
    audit = AuditLog(m.open(AUDIT))
    audit.recover(LOG)
    end = b.active + m.size(segment_name(b.active))
    audit.append([Audited(end + 1, DeliveryRestored(7))])
    _refuses(m, b.active, "audit leads the log")


def test_the_replay_s_end_is_known_only_once_it_was_read() -> None:
    log = LogReader(copied(built_log().quiet), full_read=True)
    try:
        events = log.recover()[1]
        with pytest.raises(RuntimeError, match="read every recovered event first"):
            log.replayed_to()
        for _ in events:
            pass
        assert log.replayed_to() == built_log().active + built_log().quiet.size(
            segment_name(built_log().active)
        )
    finally:
        log.close()


@pytest.mark.usefixtures("full_reads")
def test_verify_gives_each_pass_checks_of_its_own() -> None:
    # A retried pass replays into fresh checks: one fed by a pass that failed half way would
    # carry its state into the next, and decide otherwise than the log says.
    m, store, clock = _serving()
    victim = writer_of(store).segments()[0].name
    under = _Once(lambda name, medium: name == victim and medium.full, lambda: _goes(store, clock))
    assert verify_log(_Shared(m, on_open=under)).quarantined == ()
    assert under.fired == [victim]
    assert verify_log(m).quarantined == ()
    store.close()


# --- a log caught mid-creation: nothing to verify, nothing written ----------------------


def _mid_creation() -> MemoryMedium:
    """A new log as a crash before its first snapshot was whole leaves it: the
    catalog's first generation, the audit's header, and segment 0's header
    alone. A start deletes segment 0 and writes it again; nothing in it was
    ever acknowledged."""
    m = MemoryMedium()
    log = LogWriter(m, SIZE, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.close()
    m.replace(segment_name(0), m.content(segment_name(0))[:1])
    return m


def test_verify_refuses_a_log_caught_mid_creation_and_writes_nothing() -> None:
    m = _mid_creation()
    before = medium_tools.files(m)
    with pytest.raises(LogNotCreated, match="segment 0 has no complete snapshot"):
        verify_log(m)
    assert medium_tools.files(m) == before


def test_a_read_only_log_refuses_to_create_one() -> None:
    m = MemoryMedium()
    log = LogReader(m)
    with pytest.raises(LogNotCreated, match="not created yet: no complete catalog generation"):
        log.recover()
    log.close()
    assert m.names() == []


def test_a_read_only_log_refuses_to_begin_a_first_segment() -> None:
    # Its catalog and audit whole, no segment: a start would write segment 0.
    m = _mid_creation()
    m.delete(segment_name(0))
    before = medium_tools.files(m)
    log = LogReader(m)
    with pytest.raises(LogNotCreated, match="not created yet: no segment"):
        log.recover()
    log.close()
    assert medium_tools.files(m) == before


def test_a_read_only_log_refuses_to_delete_a_partial_first_catalog() -> None:
    # A crash creating the log, before its first generation's end: a start
    # deletes it and begins again; a log only read says so instead.
    m = MemoryMedium()
    LogWriter(m, SIZE, new_log_id=lambda: LOG).recover()  # writes the first generation
    m.replace(catalog_name(0), m.content(catalog_name(0))[:1])
    for name in [n for n in m.names() if n != catalog_name(0)]:
        m.delete(name)
    before = medium_tools.files(m)
    log = LogReader(m)
    with pytest.raises(LogNotCreated, match="no complete catalog generation"):
        log.recover()
    log.close()
    assert medium_tools.files(m) == before


def test_a_medium_with_none_of_the_log_s_files_is_no_log() -> None:
    with pytest.raises(LogNotCreated, match="holds none of the log's files"):
        verify_log(MemoryMedium())


def test_a_log_that_lost_every_segment_is_corrupted_not_no_log() -> None:
    # Its catalog and audit log still there, every segment gone (an emptied
    # or unmounted wal/): everything acknowledged is lost, which a start
    # refuses as corruption, and so does verify, with the start's words.
    m = copied(built_log().quiet)
    for name in [n for n in m.names() if n.startswith("wal/")]:
        m.delete(name)
    before = medium_tools.files(m)
    assert _full_read(m) is WALCorrupted
    with pytest.raises(WALCorrupted, match="catalog holds definitions the log doesn't"):
        verify_log(m)
    assert medium_tools.files(m) == before


def test_a_verify_pass_alone_writes_nothing_to_a_log_mid_creation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The manifest's read comes first and refuses it; the pass must too, for
    # a directory that changed between the two (ingest creating its log):
    # whole as the manifest is read, caught mid-creation as the pass opens it
    # (segment 0 cut back to its header, as `_mid_creation` leaves it).
    m = MemoryMedium()
    log = LogWriter(m, SIZE, new_log_id=lambda: LOG)
    list(log.recover()[1])
    log.close()

    def caught(medium: Medium, *, full_read: bool = False, **kwargs: Any) -> LogReader:
        if full_read:  # the pass's log
            m.replace(segment_name(0), m.content(segment_name(0))[:1])
        return LogReader(medium, full_read=full_read, **kwargs)

    monkeypatch.setattr("gregoreo.verify.LogReader", caught)
    with pytest.raises(LogNotCreated):
        verify_log(m)
    assert medium_tools.files(m) == medium_tools.files(_mid_creation())


def test_verify_reads_a_log_with_definitions_and_writes_nothing(tmp_path: Path) -> None:
    # A definition below retention, that only the snapshots hold; one in a `.col`; and one in the
    # active segment, of a check changed at the last start.
    clock = Clock()
    config = functools.partial(
        Config, retention=Retention(ttl_ms=30), segment_size=SIZE, scrapers=None
    )

    def run(config: Config, samples: int) -> None:
        with open_disk_store(
            tmp_path,
            config.checks,
            clock=clock,
            segment_size=config.segment_size,
            retention=config.retention,
        ) as store:
            for _ in range(samples):
                clock.now += 1
                store.append({"__name__": "m"}, clock.now, 0.25)
                store.roll_and_retain()
                compact_inline(store)

    run(config(checks=(up(),)), 80)
    run(config(checks=(up(), cpu(90.0))), 12)
    last = config(checks=(up(), cpu(80.0)))
    run(last, 0)
    before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    assert any(path.suffix == ".col" for path in before)
    with DiskMedium(tmp_path, base_of, read_only=True) as medium:
        report = verify_log(medium)
    assert report.segments > 2
    assert report.quarantined == ()
    assert {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before
    with DiskMedium(tmp_path, base_of) as medium:
        kept = Kept.of(medium)
    assert [entry.event.identity for entry in kept.in_force.values()] == [
        CPU_80_IDENTITY,
        UP_IDENTITY,
    ]
    assert kept.in_force["up"].lsn < kept.first.lsn


# --- a removal, or a redefinition, and the definition it cites ------------------------------------------------


@dataclass(frozen=True)
class _Lives:
    """A log of four closed segments and the active one, a fact in each closed one: `UP`'s
    definition, a fact that is no check's, `CPU_90`'s definition, and one more like the second."""

    medium: MemoryMedium
    log: LogWriter
    lsns: list[int]

    @classmethod
    def written(cls) -> _Lives:
        m = MemoryMedium()
        log, live, lsns = log_tools.recovered(m, 1), InForce(), []
        for fact in ((UP, AT), DeliveryRestored(AT), (CPU_90, AT), DeliveryRestored(AT + 1)):
            entry = append_fact(log, live, fact)
            assert log.roll(live.snapshot)
            lsns.append(entry.lsn)
        return cls(m, log, lsns)

    @property
    def end(self) -> int:
        """Where the next record goes."""
        name = segment_name(self.log.segments()[-1].start)
        return base_of(name) + self.medium.size(name)

    def damaged_by(self, role: str, cited: int) -> None:
        """Close the log, and put a removal of `UP`, or a redefinition, that cites the LSN
        after its end."""
        end, active = self.end, segment_name(self.log.segments()[-1].start)
        self.log.close()
        back = end + FIRST - cited
        fact = removal_of(back) if role == "defined" else definition_of(UP_07, back)
        payload = payload_of(fact)
        assert medium_tools.append_record(self.medium, active, BUNDLE, payload) == end


_ENDING = {"defined": UP_IDENTITY, "replaced": UP_07_IDENTITY}
"""By the role in which it cites the definition of `UP`, the identity of the fact."""


def _up_removed(log: LogWriter, definition: int) -> int:
    return _removed(log, UP_IDENTITY, definition)


def _redefined(log: LogWriter, definition: bytes, replaced: int) -> int:
    recorded = append_reported(log, CheckDefined.of(definition, AT + 2), replaced)
    log.audit([Audited(recorded.lsn, recorded.event, context=recorded.context)])
    return recorded.lsn


@pytest.mark.parametrize("role", _ENDING)
@pytest.mark.parametrize("form", ["seg", "col"])
def test_a_fact_whose_definition_is_retained_verifies(form: str, role: str) -> None:
    # In a segment a start leaves unread, as it was written and compacted: the distance
    # counts LSNs, not the bytes of a file.
    lives = _Lives.written()
    if form == "col":
        log_tools.compact(lives.log, lives.medium, 0)
    if role == "defined":
        ending = _up_removed(lives.log, lives.lsns[0])
    else:
        ending = _redefined(lives.log, UP_07, lives.lsns[0])
    lives.log.close()
    before = medium_tools.files(lives.medium)
    report = verify_log(lives.medium)
    assert (report.segments, report.beyond_retention) == (5, ())
    assert medium_tools.files(lives.medium) == before
    log = log_tools.recovered(lives.medium, 1)  # and a start takes it unlooked up
    assert log.segments()[-1].start < ending
    log.close()


def _removed(log: LogWriter, identity: str, definition: int) -> int:
    name, version = identity.split("@")
    recorded = append_reported(log, CheckRemoved(name, version, AT + 2), definition)
    log.audit([Audited(recorded.lsn, recorded.event)])
    return recorded.lsn


def test_a_removal_whose_definition_retention_deleted_is_beyond_retention() -> None:
    lives = _Lives.written()
    for start in [segment.start for segment in lives.log.segments()[:3]]:
        log_tools.delete_first(lives.log, start)
    cited = {CPU_90_IDENTITY: lives.lsns[2], UP_IDENTITY: lives.lsns[0]}
    removals = {identity: _removed(lives.log, identity, lsn) for identity, lsn in cited.items()}
    lives.log.close()
    before = medium_tools.files(lives.medium)
    report = verify_log(lives.medium)
    assert report.start > max(cited.values())
    # One line for each: which removal, and which LSN nobody can look up any more.
    assert report.beyond_retention == tuple(
        f"{identity} removed at LSN {removals[identity]}: "
        f"its definition at LSN {lsn} is beyond retention"
        for identity, lsn in cited.items()
    )
    assert report.quarantined == ()
    assert medium_tools.files(lives.medium) == before
    with open_test_store(lives.medium, []) as store:
        assert store.snapshot(1 << 40).definitions == {}
    assert medium_tools.files(lives.medium) == before


def test_a_redefinition_whose_replaced_one_retention_deleted_is_beyond_retention() -> None:
    lives = _Lives.written()
    for start in [segment.start for segment in lives.log.segments()[:3]]:
        log_tools.delete_first(lives.log, start)
    up, cpu = lives.lsns[0], lives.lsns[2]
    again = _redefined(lives.log, UP_07, up)
    back = _redefined(lives.log, UP, again)  # what it replaced is retained: no line
    removal = _removed(lives.log, CPU_90_IDENTITY, cpu)
    lives.log.close()
    before = medium_tools.files(lives.medium)
    report = verify_log(lives.medium)
    assert report.start > cpu
    assert report.beyond_retention == (
        f"{UP_07_IDENTITY} defined at LSN {again}: "
        f"the definition it replaced at LSN {up} is beyond retention",
        f"{CPU_90_IDENTITY} removed at LSN {removal}: "
        f"its definition at LSN {cpu} is beyond retention",
    )
    assert medium_tools.files(lives.medium) == before
    with open_test_store(lives.medium, [Check("up", {"__name__": "up"}, 0.5)]) as store:
        assert store.snapshot(1 << 40).definitions["up"].lsn == back
    assert medium_tools.files(lives.medium) == before


def test_the_floor_is_the_first_segment_retained() -> None:
    # `UP`'s definition is the last fact of the segment that is gone, `CPU_90`'s the first of
    # one that is not.
    lives = _Lives.written()
    for start in [segment.start for segment in lives.log.segments()[:2]]:
        log_tools.delete_first(lives.log, start)
    assert lives.lsns[0] < lives.log.segments()[0].start < lives.lsns[2]
    _removed(lives.log, CPU_90_IDENTITY, lives.lsns[2])
    assert verify_log(copied(lives.medium)).beyond_retention == ()
    removal = _up_removed(lives.log, lives.lsns[0])
    lives.log.close()
    [line] = verify_log(lives.medium).beyond_retention
    assert line.startswith(f"{UP_IDENTITY} removed at LSN {removal}: ")


@pytest.mark.parametrize("role", _ENDING)
@pytest.mark.parametrize("back", [1, 0], ids=["below the floor", "the first byte retained"])
def test_a_wrong_cause_nobody_can_look_up_is_refused_all_the_same(back: int, role: str) -> None:
    """The oldest snapshot still says at which LSN `UP` was defined, so a fact that cites
    another is wrong wherever that LSN is: `verify` and a start refuse it."""
    lives = _Lives.written()
    log_tools.delete_first(lives.log, 0)
    floor = lives.log.segments()[0].start
    lives.damaged_by(role, floor - back)
    says = rf"{_ENDING[role]}.*\b{floor - back}\b"
    log_tools.verify_refuses(lives.medium, says)
    _start_refuses(lives.medium, says)


@pytest.mark.parametrize("role", _ENDING)
def test_the_log_looks_a_cause_up_from_the_first_segment_it_reads(role: str) -> None:
    # A byte before it, nothing was read that says what is there. At its first byte is a
    # header, and no definition.
    lives = _Lives.written()
    first = lives.log.segments()[-2].start
    lives.damaged_by(role, first - 1)
    log_tools.recovered(lives.medium, 1).close()
    lives = _Lives.written()
    lives.damaged_by(role, first)
    with pytest.raises(WALCorrupted, match=rf"{_ENDING[role]}.*\b{first}\b"):
        log_tools.recovered(lives.medium, 1)


def _start_refuses(medium: MemoryMedium, match: str) -> None:
    """With the check that is said to be removed or redefined, and without it."""
    before = medium_tools.files(medium)
    for checks in ([], [Check("up", {"__name__": "up"}, 0.5)]):
        with pytest.raises(WALCorrupted, match=match):
            open_test_store(medium, checks)
        assert medium_tools.files(medium) == before


@pytest.mark.parametrize("role", _ENDING)
@pytest.mark.parametrize("cited", [1, 2], ids=["no definition", "another check's definition"])
def test_a_wrong_cause_in_a_segment_a_start_leaves_unread_is_refused_by_the_start(
    cited: int, role: str
) -> None:
    lives = _Lives.written()
    lsn = lives.lsns[cited]
    unread = len(lives.log.segments()) - 2
    assert lsn < lives.log.segments()[unread].start
    lives.damaged_by(role, lsn)
    says = rf"{_ENDING[role]}.*\b{lsn}\b"
    # The log's own recovery looks up none that is so old: the snapshot's definitions do.
    log_tools.recovered(lives.medium, 1).close()
    _start_refuses(lives.medium, says)
    log_tools.verify_refuses(lives.medium, says)
    before = medium_tools.files(lives.medium)
    with pytest.raises(WALCorrupted, match=_ENDING[role]):
        log_tools.recovered(lives.medium, 1, full_read=True)
    assert medium_tools.files(lives.medium) == before
