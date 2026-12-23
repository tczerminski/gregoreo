from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import (
    TORN,
    Medium,
    MemoryMedium,
    RecordFile,
    SimulatedCrash,
    closed_on_failure,
)
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import (
    HEADER_SIZE,
    MAX_PAYLOAD_SIZE,
    WALCorrupted,
    WriteAheadLog,
)
from tests.medium_tools import PortSpy


@pytest.fixture(params=["memory", "wal", "disk"])
def kind(request: pytest.FixtureRequest) -> str:
    assert isinstance(request.param, str)
    return request.param


@pytest.fixture
def base(kind: str) -> int:
    """The first LSN of the file under test: nonzero on the disk medium, a segment's."""
    return 1000 if kind == "disk" else 0


@pytest.fixture
def unrecovered(kind: str, tmp_path: Path) -> Iterator[RecordFile]:
    medium = None
    f: RecordFile
    if kind == "memory":
        f = MemoryMedium().open("f")
    elif kind == "wal":
        f = WriteAheadLog(tmp_path / "f")
    else:
        medium = DiskMedium(tmp_path, base_of)
        f = medium.open(segment_name(1000), 1000)
    yield f
    f.close()
    if medium is not None:
        medium.close()


@pytest.fixture
def f(unrecovered: RecordFile) -> RecordFile:
    list(unrecovered.recover())
    return unrecovered


def test_lsn_advances_by_header_and_payload(f: RecordFile) -> None:
    a = f.append(1, b"abc")
    b = f.append(2, b"")
    assert b == a + HEADER_SIZE + 3
    assert f.end == b + HEADER_SIZE


def test_append_and_read_before_recover_are_refused(unrecovered: RecordFile) -> None:
    with pytest.raises(RuntimeError):
        unrecovered.append(0, b"x")
    with pytest.raises(RuntimeError):
        list(unrecovered.read())


def test_read_from_an_lsn(f: RecordFile, base: int) -> None:
    assert f.append(1, b"a") == base
    second = f.append(2, b"b")
    f.append(3, b"c")
    assert [(r, p) for _, r, p in f.read(second)] == [(2, b"b"), (3, b"c")]
    assert [p for _, _, p in f.read(base)] == [b"a", b"b", b"c"]


def test_read_from_the_end_is_empty(f: RecordFile) -> None:
    f.append(1, b"a")
    assert list(f.read(f.end)) == []


def test_recover_yields_what_was_appended(f: RecordFile) -> None:
    lsn = f.append(7, b"hello")
    assert list(f.recover()) == [(lsn, 7, b"hello")]
    assert f.end == lsn + HEADER_SIZE + 5


def test_crash_keeps_what_was_appended() -> None:
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    f.append(1, b"a")
    g = m.crash().open("x")
    assert [p for _, _, p in g.recover()] == [b"a"]


def test_open_files_of_a_crashed_medium_are_unusable() -> None:
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    m.crash()
    with pytest.raises(RuntimeError):
        f.append(1, b"a")


def test_torn_tail_is_cut_on_recover() -> None:
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    first = f.append(1, b"a")
    m.tear("x")
    g = m.crash().open("x")
    assert [p for _, _, p in g.recover()] == [b"a"]
    assert g.end == first + HEADER_SIZE + 1
    assert g.append(2, b"b") == first + HEADER_SIZE + 1


def test_invalid_record_followed_by_a_valid_one_is_corruption() -> None:
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    f.append(1, b"a")
    m.replace("x", [TORN, *m.content("x")])
    with pytest.raises(WALCorrupted):
        list(m.crash().open("x").recover())


def test_failed_append_stores_nothing() -> None:
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    m.fail_after(1)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"a")
    g = m.crash().open("x")
    assert list(g.recover()) == []


def test_fail_after_counts_appends_across_files() -> None:
    m = MemoryMedium()
    a, b = m.open("a"), m.open("b")
    list(a.recover())
    list(b.recover())
    m.fail_after(2)
    a.append(1, b"x")
    with pytest.raises(SimulatedCrash):
        b.append(1, b"y")
    after = m.crash()
    assert [p for _, _, p in after.open("a").recover()] == [b"x"]
    assert list(after.open("b").recover()) == []


def test_after_a_simulated_crash_the_medium_is_dead() -> None:
    # The process "died" at the failing write: nothing it does afterwards
    # (a finally, a context manager's __exit__, a handler that logs and
    # re-raises) may reach the files, or a check would see a state no real
    # crash leaves.
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    m.fail_after(1)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"a")
    for call in (
        lambda: f.append(1, b"b"),
        lambda: m.open("y"),
        lambda: m.delete("x"),
        lambda: m.tear("x"),
    ):
        with pytest.raises(RuntimeError):
            call()
    assert list(m.crash().open("x").recover()) == []


def test_a_torn_failure_after_a_cut_torn_tail_leaves_one_torn_tail() -> None:
    # The next process cuts the torn tail before it appends, and its own
    # append is torn in turn: one torn tail again, which recovery cuts.
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    f.append(1, b"a")
    m.tear("x")
    size = m.size("x")
    list(f.recover())
    m.fail_after(1, torn=True)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"b")
    after = m.crash()
    assert after.size("x") == size
    assert [p for _, _, p in after.open("x").recover()] == [b"a"]


# The medium-level contract (names, size, delete, base) over both media: a
# disk medium is a directory of WriteAheadLog files named as LogWriter names
# them, with the base taken from the name (docs/adr/0039).
SEGMENT = segment_name(1000)


@pytest.fixture(params=["memory", "disk"])
def medium(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Medium]:
    if request.param == "memory":
        yield MemoryMedium()
        return
    m = DiskMedium(tmp_path, base_of)
    yield m
    m.close()


def test_base_sets_the_first_lsn(medium: Medium) -> None:
    f = medium.open(SEGMENT, base=1000)
    list(f.recover())
    assert f.end == 1000
    assert f.append(1, b"a") == 1000
    assert f.append(1, b"b") == 1000 + HEADER_SIZE + 1
    assert [lsn for lsn, _, _ in f.read(1000)] == [1000, 1000 + HEADER_SIZE + 1]
    f.close()


def test_a_reopened_file_keeps_its_base(medium: Medium) -> None:
    f = medium.open(SEGMENT, base=1000)
    list(f.recover())
    first = f.append(1, b"a")
    f.close()
    g = medium.open(SEGMENT, base=1000)
    assert [(lsn, p) for lsn, _, p in g.recover()] == [(first, b"a")]
    assert g.end == 1000 + HEADER_SIZE + 1
    g.close()


def test_reading_from_before_the_base_is_corruption(medium: Medium) -> None:
    # Not a record: no LSN below the base is in the file, as no LSN inside a
    # record is.
    f = medium.open(SEGMENT, base=1000)
    list(f.recover())
    f.append(1, b"a")
    with pytest.raises(WALCorrupted):
        list(f.read(0))
    f.close()


def test_names_size_and_delete(medium: Medium) -> None:
    first, second = catalog_name(0), segment_name(0)
    b = medium.open(second)
    list(b.recover())
    f = medium.open(first)
    list(f.recover())
    f.append(1, b"abc")
    assert medium.names() == [first, second]
    assert medium.size(first) == HEADER_SIZE + 3
    medium.delete(first)
    assert medium.names() == [second]
    f.close()
    b.close()


def test_names_are_sorted_across_the_namespace(medium: Medium) -> None:
    # One sorted list, the wal/ subdirectory included: LogWriter finds its
    # segments, catalogs and audit in it, oldest first.
    names = [
        segment_name(64),
        AUDIT,
        catalog_name(5),
        segment_name(0),
        compacted_name(0),
        segment_name(2**64 - 1),
    ]
    for name in names:
        medium.open(name, base_of(name)).close()
    assert medium.names() == sorted(names)


def test_size_is_record_bytes(medium: Medium) -> None:
    # size() feeds max_disk_bytes: on both media it is the records' bytes,
    # headers included, so end - base (the base is in the name, not a header).
    f = medium.open(SEGMENT, base=1000)
    list(f.recover())
    assert medium.size(SEGMENT) == 0
    f.append(1, b"abc")
    f.append(2, b"")
    assert medium.size(SEGMENT) == f.end - 1000 == 2 * HEADER_SIZE + 3
    f.close()


def test_base_mismatch_is_refused_and_changes_nothing(medium: Medium) -> None:
    f = medium.open(SEGMENT, base=1000)
    list(f.recover())
    f.append(1, b"a")
    f.close()
    names, size = medium.names(), medium.size(SEGMENT)
    with pytest.raises(ValueError, match=r"\.seg starts at 1000, not 0"):
        medium.open(SEGMENT, base=0)
    assert medium.names() == names
    assert medium.size(SEGMENT) == size
    g = medium.open(SEGMENT, base=1000)
    assert [p for _, _, p in g.recover()] == [b"a"]
    assert g.end == 1000 + HEADER_SIZE + 1
    g.close()


# Damage tests need to reach behind the file: tear its tail, or break a
# record that valid ones follow. Each medium does it its own way (garbage
# bytes and a flipped byte on disk, a torn entry in memory), so a small
# harness per medium hides how; the assertions are shared.
class _MemoryHarness:
    base = 1000

    def __init__(self, _tmp_path: Path) -> None:
        self._medium = MemoryMedium()

    def open(self) -> RecordFile:
        return self._medium.open(SEGMENT, 1000)

    def tear_tail(self) -> None:
        self._medium.tear(SEGMENT)

    def reader(self) -> RecordFile:
        return self._medium.open(SEGMENT, 1000)

    def damage_first_record(self) -> None:
        # The model has no bytes to flip; a torn entry in the record's place
        # is what a damaged record is to it.
        entries = self._medium.content(SEGMENT)
        entries[0] = TORN
        self._medium.replace(SEGMENT, entries, 1000)

    def restart(self) -> RecordFile:
        self._medium = self._medium.crash()
        return self.open()

    def size(self) -> int:
        return self._medium.size(SEGMENT)

    def close(self) -> None:
        pass


class _BytesHarness:
    """Shared by the two disk harnesses: damage is done to the file's bytes."""

    _path: Path

    def tear_tail(self) -> None:
        with open(self._path, "ab") as raw:
            raw.write(b"\x07" * (HEADER_SIZE - 1))

    def damage_first_record(self) -> None:
        data = bytearray(self._path.read_bytes())
        data[HEADER_SIZE] ^= 0xFF  # the first payload byte of the first record
        self._path.write_bytes(bytes(data))

    def size(self) -> int:
        return self._path.stat().st_size


class _WALHarness(_BytesHarness):
    """A bare WriteAheadLog file, base 0 (the single-file mode is removed, ADR 0039)."""

    base = 0

    def __init__(self, tmp_path: Path) -> None:
        self._path = tmp_path / "f"
        self._open: list[RecordFile] = []

    def open(self) -> RecordFile:
        f = WriteAheadLog(self._path)
        self._open.append(f)
        return f

    def restart(self) -> RecordFile:
        self.close()
        return self.open()

    def reader(self) -> RecordFile:
        f = WriteAheadLog(self._path, read_only=True)
        self._open.append(f)
        return f

    def close(self) -> None:
        for f in self._open:
            f.close()
        self._open.clear()


class _DiskHarness(_BytesHarness):
    """A segment of a DiskMedium, base 1000 from its name; a restart is a new medium."""

    base = 1000

    def __init__(self, tmp_path: Path) -> None:
        self._dir = tmp_path
        self._path = tmp_path / SEGMENT
        self._medium = DiskMedium(tmp_path, base_of)
        self._open: list[RecordFile | DiskMedium] = []

    def open(self) -> RecordFile:
        f = self._medium.open(SEGMENT, 1000)
        self._open.append(f)
        return f

    def restart(self) -> RecordFile:
        self.close()
        self._medium = DiskMedium(self._dir, base_of)
        return self.open()

    def reader(self) -> RecordFile:
        # A second medium, read-only: no lock, as `query` is beside `ingest`.
        medium = DiskMedium(self._dir, base_of, read_only=True)
        f = medium.open(SEGMENT, 1000)
        self._open += [f, medium]  # closed with the rest
        return f

    def close(self) -> None:
        for f in self._open:
            f.close()
        self._open.clear()
        self._medium.close()


type _Harness = _MemoryHarness | _WALHarness | _DiskHarness
_HARNESSES: dict[str, type[_Harness]] = {
    "memory": _MemoryHarness,
    "wal": _WALHarness,
    "disk": _DiskHarness,
}


@pytest.fixture(params=list(_HARNESSES))
def f_factory(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[_Harness]:
    harness = _HARNESSES[request.param](tmp_path)
    yield harness
    harness.close()


def test_torn_tail_is_cut(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    f_factory.tear_tail()
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover()] == [(first, b"a")]
    assert g.end == first + HEADER_SIZE + 1
    assert g.append(2, b"b") == first + HEADER_SIZE + 1


def test_strict_recovery_refuses_a_torn_tail_and_leaves_it(f_factory: _Harness) -> None:
    # For files no longer written (closed segments): a tail can only be torn
    # by a crash during a write, so in such a file it is damage.
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    f_factory.tear_tail()
    size = f_factory.size()
    with pytest.raises(WALCorrupted):
        list(f_factory.restart().recover(strict=True))
    assert f_factory.size() == size  # nothing cut


def test_a_torn_tail_can_be_left_until_the_caller_has_checked_more(f_factory: _Harness) -> None:
    # A log of several files (segments and a catalog) refuses as a whole and
    # must then be left as found: each file is scanned first, cut only once
    # every file has passed (docs/adr/0027).
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    f_factory.tear_tail()
    size = f_factory.size()
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover(cut=False)] == [(first, b"a")]
    assert f_factory.size() == size  # nothing cut yet...
    with pytest.raises(RuntimeError):  # ...so nothing may be written after it
        g.append(2, b"b")
    # Read stops at it: a reader checks the records before the cut is made.
    assert [(lsn, p) for lsn, _, p in g.read(f_factory.base)] == [(first, b"a")]
    g.cut_tail()
    assert f_factory.base + f_factory.size() == g.end == first + HEADER_SIZE + 1
    assert g.append(2, b"b") == first + HEADER_SIZE + 1
    g.cut_tail()  # nothing left to cut: changes nothing
    assert [p for _, _, p in g.read(f_factory.base)] == [b"a", b"b"]


def test_a_tail_of_valid_records_can_be_cut_from_a_record_on(f_factory: _Harness) -> None:
    # For a log whose last write spans records (the audit, docs/adr/0031):
    # a write whose last record never came is a torn tail too, though each
    # of its records is valid, and recovery cuts it from its first record.
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    second = f.append(2, b"b")
    f.append(3, b"c")
    f_factory.tear_tail()
    g = f_factory.restart()
    assert len(list(g.recover(cut=False))) == 3
    g.cut_tail(second)
    assert f_factory.base + f_factory.size() == g.end == second
    assert g.append(4, b"d") == second
    assert [p for _, _, p in g.read(f_factory.base)] == [b"a", b"d"]


def test_a_cut_only_goes_from_a_record_within_the_file(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    g = f_factory.restart()
    list(g.recover(cut=False))
    for at in (first + 1, g.end + 1, first - 1):
        with pytest.raises(ValueError, match=f"no record starts at {at}$"):
            g.cut_tail(at)
    g.cut_tail(g.end)  # the end itself: nothing to cut
    assert [p for _, _, p in g.read(f_factory.base)] == [b"a"]


def test_an_intact_file_recovered_without_cutting_is_ready(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover(cut=False)] == [(first, b"a")]
    assert g.end == first + HEADER_SIZE + 1
    g.cut_tail()
    assert g.append(2, b"b") == first + HEADER_SIZE + 1


def test_corruption_is_refused_whether_or_not_the_tail_is_cut(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    for payload in (b"one", b"two"):
        f.append(1, payload)
    f_factory.damage_first_record()
    with pytest.raises(WALCorrupted):
        list(f_factory.restart().recover(cut=False))


def test_strict_recovery_of_an_intact_file_is_ordinary(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover(strict=True)] == [(first, b"a")]
    assert g.end == first + HEADER_SIZE + 1


def test_corruption_before_valid_records_is_fatal(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    for payload in (b"one", b"two", b"three"):
        f.append(1, payload)
    f_factory.damage_first_record()
    with pytest.raises(WALCorrupted):
        list(f_factory.restart().recover())


def test_read_from_inside_a_record_is_corruption(f: RecordFile) -> None:
    lsn = f.append(1, b"abc")
    with pytest.raises(WALCorrupted):
        list(f.read(lsn + 1))


def test_oversized_payload_is_refused(f: RecordFile, base: int) -> None:
    with pytest.raises(ValueError, match="payload too large"):
        f.append(1, b"x" * (MAX_PAYLOAD_SIZE + 1))
    assert f.append(1, b"x" * MAX_PAYLOAD_SIZE) == base


def test_disk_log_satisfies_the_protocol(tmp_path: Path) -> None:
    wal = WriteAheadLog(tmp_path / "f")
    try:
        assert isinstance(wal, RecordFile)
        assert isinstance(MemoryMedium().open("f"), RecordFile)
    finally:
        wal.close()


def test_failure_at_a_write_counts_from_one() -> None:
    with pytest.raises(ValueError, match="fail_after counts appends from 1"):
        MemoryMedium().fail_after(0)


def test_torn_failure_leaves_a_torn_tail_that_recovery_cuts() -> None:
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    first = f.append(1, b"a")
    m.fail_after(1, torn=True)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"b")
    after = m.crash()
    # The torn bytes are there, fewer than a header: some of a record, never
    # enough to read as one.
    assert HEADER_SIZE + 1 < after.size("x") < 2 * HEADER_SIZE + 1
    g = after.open("x")
    assert [lsn for lsn, _, _ in g.recover()] == [first]
    assert after.size("x") == HEADER_SIZE + 1


def test_tearing_a_torn_tail_again_changes_nothing() -> None:
    # On disk a run of garbage at the end is one torn tail, however many
    # writes left it; the model must not turn it into "corruption".
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    f.append(1, b"a")
    m.tear("x")
    size = m.size("x")
    m.tear("x")
    assert m.size("x") == size
    assert [p for _, _, p in m.crash().open("x").recover()] == [b"a"]


def test_a_crashed_medium_refuses_everything() -> None:
    m = MemoryMedium()
    list(m.open("x").recover())
    m.crash()
    for call in (m.names, lambda: m.open("x"), lambda: m.delete("x"), lambda: m.size("x")):
        with pytest.raises(RuntimeError):
            call()
    with pytest.raises(RuntimeError):
        m.tear("x")


def test_a_handle_reads_only_up_to_its_own_end(f_factory: _Harness) -> None:
    # Two handles on one file: what one appends, the other does not see
    # until it recovers again. On disk `read` stops at the handle's end.
    a, b = f_factory.open(), f_factory.open()
    list(a.recover())
    first = a.append(1, b"a")
    list(b.recover())
    a.append(1, b"b")
    assert [lsn for lsn, _, _ in b.read(f_factory.base)] == [first]
    assert [p for _, _, p in b.recover()] == [b"a", b"b"]


@pytest.mark.parametrize(
    ("change", "left"),
    [("longer", b"abc"), ("shorter", b"a"), ("emptied", b""), ("torn", b"ab")],
)
def test_an_append_where_the_file_does_not_end_at_the_handle_s_end_is_refused(
    f_factory: _Harness, change: str, left: bytes
) -> None:
    # The record's LSN would name the handle's end while its bytes land at
    # the file's: a record no reader finds where its LSN says. Refused,
    # nothing written, until the handle recovers and knows the file's end.
    held = f_factory.open()
    list(held.recover())
    first = held.append(1, b"a")
    second = held.append(1, b"b")
    if change == "torn":
        f_factory.tear_tail()
    else:
        other = f_factory.open()
        list(other.recover())
        if change == "longer":
            other.append(1, b"c")
        else:
            other.cut_tail(second if change == "shorter" else first)
    size = f_factory.size()
    for _ in range(2):  # refused again too: a refusal does not learn the file's end
        with pytest.raises(OSError, match="the file does not end at the log's end"):
            held.append(1, b"d")
    # A payload no record can hold is refused as that, wherever the file ends.
    with pytest.raises(ValueError, match="payload too large"):
        held.append(1, bytes(MAX_PAYLOAD_SIZE + 1))
    assert f_factory.size() == size
    assert b"".join(p for _, _, p in held.recover()) == left
    held.append(1, b"d")
    assert b"".join(p for _, _, p in held.read(f_factory.base)) == left + b"d"


def test_an_append_after_damage_that_left_the_file_s_end_is_accepted(f_factory: _Harness) -> None:
    # Only where the file ends is looked at, not what it holds: one check
    # per append, not a read. The damage is the next recovery's to find.
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    f.append(1, b"b")
    f_factory.damage_first_record()
    end = f.end
    assert f.append(1, b"c") == end


def test_a_closed_handle_refuses_everything_and_changes_nothing(f_factory: _Harness) -> None:
    # A closed handle refuses (docs/adr/0039). On disk a closed handle's fd
    # number is free for the next open, which may be the medium's lock or
    # another file's: a use after close would act on that file. So every
    # operation raises, and a second close is nothing (the owner and a cleanup
    # path may both close).
    f = f_factory.open()
    list(f.recover())
    lsn = f.append(1, b"a")
    size = f_factory.size()
    f.close()
    f.close()
    for call in (
        lambda: f.end,
        lambda: f.append(2, b"b"),
        lambda: list(f.read()),
        lambda: list(f.recover()),
        f.cut_tail,
        lambda: f.cut_tail(lsn),
    ):
        with pytest.raises(RuntimeError, match="closed"):
            call()
    assert f_factory.size() == size
    other = f_factory.open()
    assert list(other.recover()) == [(lsn, 1, b"a")]


# --- follow: reading from a record on, without recovering ------------------------------


def test_follow_yields_from_a_record_on_beside_a_writer(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    second = f.append(2, b"bb")
    third = f.append(3, b"c")
    reader = f_factory.reader()
    assert [(lsn, p) for lsn, _, p in reader.follow(second)] == [(second, b"bb"), (third, b"c")]
    fourth = f.append(4, b"d")  # the writer goes on; the reader sees it, never recovered
    assert [lsn for lsn, _, _ in reader.follow(third)] == [third, fourth]


def test_follow_from_the_end_yields_nothing(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    assert list(f_factory.reader().follow(f.end)) == []


def test_follow_ends_quietly_at_a_torn_tail_and_changes_nothing(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    second = f.append(2, b"b")
    f_factory.tear_tail()
    size = f_factory.size()
    assert [lsn for lsn, _, _ in f_factory.reader().follow(second)] == [second]
    assert f_factory.size() == size


def test_follow_refuses_a_valid_record_after_an_invalid_one(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    f.append(2, b"b")
    f_factory.damage_first_record()
    with pytest.raises(WALCorrupted):
        list(f_factory.reader().follow(first))


def test_follow_never_sees_damage_before_its_start(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    second = f.append(2, b"b")
    f_factory.damage_first_record()
    assert [lsn for lsn, _, _ in f_factory.reader().follow(second)] == [second]


def test_follow_from_past_the_end_or_before_the_first_record_is_corruption(
    f_factory: _Harness,
) -> None:
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    with pytest.raises(WALCorrupted):
        list(f_factory.reader().follow(f.end + 1))
    with pytest.raises(WALCorrupted):
        list(f_factory.reader().follow(f_factory.base - 1))


def test_follow_leaves_the_writers_state_alone(f_factory: _Harness) -> None:
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    list(f_factory.reader().follow(first))
    assert f.append(2, b"b") == first + HEADER_SIZE + 1  # still recovered, still appending


@pytest.mark.parametrize("failure", [WALCorrupted("damage"), KeyboardInterrupt(), GeneratorExit()])
def test_a_file_without_an_owner_yet_is_closed_whatever_stops_its_first_read(
    medium: Medium, failure: BaseException
) -> None:
    # An operator's Ctrl-C, or a read nobody finishes, leaves a descriptor as a
    # damaged file does.
    spy = PortSpy(medium)
    with pytest.raises(type(failure)), closed_on_failure(spy.open(SEGMENT, 1000)):
        raise failure
    assert spy.left_open == []
    file = spy.open(SEGMENT, 1000)
    with closed_on_failure(file) as nothing:
        assert nothing is None
    assert spy.left_open == [SEGMENT]  # its owner's to close
    file.close()
