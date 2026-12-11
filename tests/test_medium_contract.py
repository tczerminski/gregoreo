import pytest

from gregoreo.infrastructure.medium import _TORN, MemoryMedium, RecordFile, SimulatedCrash
from gregoreo.infrastructure.wal import (
    HEADER_SIZE,
    MAX_PAYLOAD_SIZE,
    WalCorrupted,
    WriteAheadLog,
)


@pytest.fixture(params=["memory", "disk"])
def unrecovered(request, tmp_path):
    f = MemoryMedium().open("f") if request.param == "memory" else WriteAheadLog(tmp_path / "f")
    yield f
    f.close()


@pytest.fixture
def f(unrecovered):
    list(unrecovered.recover())
    return unrecovered


def test_lsn_advances_by_header_and_payload(f):
    a = f.append(1, b"abc")
    b = f.append(2, b"")
    assert b == a + HEADER_SIZE + 3
    assert f.end == b + HEADER_SIZE


def test_append_and_read_before_recover_are_refused(unrecovered):
    with pytest.raises(RuntimeError):
        unrecovered.append(0, b"x")
    with pytest.raises(RuntimeError):
        list(unrecovered.read())


def test_read_from_an_lsn(f):
    f.append(1, b"a")
    second = f.append(2, b"b")
    f.append(3, b"c")
    assert [(r, p) for _, r, p in f.read(second)] == [(2, b"b"), (3, b"c")]
    assert [p for _, _, p in f.read()] == [b"a", b"b", b"c"]


def test_read_from_the_end_is_empty(f):
    f.append(1, b"a")
    assert list(f.read(f.end)) == []


def test_recover_yields_what_was_appended(f):
    lsn = f.append(7, b"hello")
    assert list(f.recover()) == [(lsn, 7, b"hello")]
    assert f.end == lsn + HEADER_SIZE + 5


def test_crash_keeps_what_was_appended():
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    f.append(1, b"a")
    g = m.crash().open("x")
    assert [p for _, _, p in g.recover()] == [b"a"]


def test_open_files_of_a_crashed_medium_are_unusable():
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    m.crash()
    with pytest.raises(RuntimeError):
        f.append(1, b"a")


def test_torn_tail_is_cut_on_recover():
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    first = f.append(1, b"a")
    m.tear("x")
    g = m.crash().open("x")
    assert [p for _, _, p in g.recover()] == [b"a"]
    assert g.end == first + HEADER_SIZE + 1
    assert g.append(2, b"b") == first + HEADER_SIZE + 1


def test_invalid_record_followed_by_a_valid_one_is_corruption():
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    m.tear("x")
    f.append(1, b"a")
    with pytest.raises(WalCorrupted):
        list(m.crash().open("x").recover())


def test_failed_append_stores_nothing():
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    m.fail_after(1)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"a")
    g = m.crash().open("x")
    assert list(g.recover()) == []


def test_fail_after_counts_appends_across_files():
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


def test_after_a_simulated_crash_the_medium_is_dead():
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


def test_a_torn_failure_on_a_torn_tail_leaves_one_torn_tail():
    # Same rule as tear(): a torn tail torn again is still one torn tail, so
    # recovery cuts it instead of calling it corruption.
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    f.append(1, b"a")
    m.tear("x")
    size = m.size("x")
    m.fail_after(1, torn=True)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"b")
    after = m.crash()
    assert after.size("x") == size
    assert [p for _, _, p in after.open("x").recover()] == [b"a"]


def test_base_sets_the_first_lsn():
    f = MemoryMedium().open("x", base=1000)
    list(f.recover())
    assert f.end == 1000
    assert f.append(1, b"a") == 1000
    assert f.append(1, b"b") == 1000 + HEADER_SIZE + 1
    assert [lsn for lsn, _, _ in f.read(1000)] == [1000, 1000 + HEADER_SIZE + 1]


def test_names_size_and_delete():
    m = MemoryMedium()
    list(m.open("b").recover())
    f = m.open("a")
    list(f.recover())
    f.append(1, b"abc")
    assert m.names() == ["a", "b"]
    assert m.size("a") == HEADER_SIZE + 3
    m.delete("a")
    assert m.names() == ["b"]


# Damage tests need to reach behind the file: tear its tail, or break a
# record that valid ones follow. Each medium does it its own way (garbage
# bytes and a flipped byte on disk, a torn entry in memory), so a small
# harness per medium hides how; the assertions are shared.
class _MemoryHarness:
    def __init__(self, tmp_path):
        self._medium = MemoryMedium()

    def open(self):
        return self._medium.open("f")

    def tear_tail(self):
        self._medium.tear("f")

    def damage_first_record(self):
        # The model has no bytes to flip; a torn entry in the record's place
        # is what a damaged record is to it.
        self._medium._files["f"].entries[0] = _TORN

    def restart(self):
        self._medium = self._medium.crash()
        return self.open()

    def size(self):
        return self._medium.size("f")


class _DiskHarness:
    def __init__(self, tmp_path):
        self._path = tmp_path / "f"
        self._open = []

    def open(self):
        f = WriteAheadLog(self._path)
        self._open.append(f)
        return f

    def tear_tail(self):
        with open(self._path, "ab") as raw:
            raw.write(b"\x07" * (HEADER_SIZE - 1))

    def damage_first_record(self):
        data = bytearray(self._path.read_bytes())
        data[HEADER_SIZE] ^= 0xFF  # the first payload byte of the first record
        self._path.write_bytes(bytes(data))

    def restart(self):
        for f in self._open:
            f.close()
        self._open.clear()
        return self.open()

    def size(self):
        return self._path.stat().st_size

    def close(self):
        for f in self._open:
            f.close()


@pytest.fixture(params=["memory", "disk"])
def f_factory(request, tmp_path):
    harness = (_MemoryHarness if request.param == "memory" else _DiskHarness)(tmp_path)
    yield harness
    if isinstance(harness, _DiskHarness):
        harness.close()


def test_torn_tail_is_cut(f_factory):
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    f_factory.tear_tail()
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover()] == [(first, b"a")]
    assert g.end == first + HEADER_SIZE + 1
    assert g.append(2, b"b") == first + HEADER_SIZE + 1


def test_strict_recovery_refuses_a_torn_tail_and_leaves_it(f_factory):
    # For files no longer written (closed segments): a tail can only be torn
    # by a crash during a write, so in such a file it is damage.
    f = f_factory.open()
    list(f.recover())
    f.append(1, b"a")
    f_factory.tear_tail()
    size = f_factory.size()
    with pytest.raises(WalCorrupted):
        list(f_factory.restart().recover(strict=True))
    assert f_factory.size() == size  # nothing cut


def test_a_torn_tail_can_be_left_until_the_caller_has_checked_more(f_factory):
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
    assert [(lsn, p) for lsn, _, p in g.read()] == [(first, b"a")]
    g.cut_tail()
    assert f_factory.size() == g.end == first + HEADER_SIZE + 1
    assert g.append(2, b"b") == first + HEADER_SIZE + 1
    g.cut_tail()  # nothing left to cut: changes nothing
    assert [p for _, _, p in g.read()] == [b"a", b"b"]


def test_a_tail_of_valid_records_can_be_cut_from_a_record_on(f_factory):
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
    assert f_factory.size() == g.end == second
    assert g.append(4, b"d") == second
    assert [p for _, _, p in g.read()] == [b"a", b"d"]


def test_a_cut_only_goes_from_a_record_within_the_file(f_factory):
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    g = f_factory.restart()
    list(g.recover(cut=False))
    for at in (first + 1, g.end + 1, first - 1):
        with pytest.raises(ValueError):
            g.cut_tail(at)
    g.cut_tail(g.end)  # the end itself: nothing to cut
    assert [p for _, _, p in g.read()] == [b"a"]


def test_an_intact_file_recovered_without_cutting_is_ready(f_factory):
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover(cut=False)] == [(first, b"a")]
    assert g.end == first + HEADER_SIZE + 1
    g.cut_tail()
    assert g.append(2, b"b") == first + HEADER_SIZE + 1


def test_corruption_is_refused_whether_or_not_the_tail_is_cut(f_factory):
    f = f_factory.open()
    list(f.recover())
    for payload in (b"one", b"two"):
        f.append(1, payload)
    f_factory.damage_first_record()
    with pytest.raises(WalCorrupted):
        list(f_factory.restart().recover(cut=False))


def test_strict_recovery_of_an_intact_file_is_ordinary(f_factory):
    f = f_factory.open()
    list(f.recover())
    first = f.append(1, b"a")
    g = f_factory.restart()
    assert [(lsn, p) for lsn, _, p in g.recover(strict=True)] == [(first, b"a")]
    assert g.end == first + HEADER_SIZE + 1


def test_corruption_before_valid_records_is_fatal(f_factory):
    f = f_factory.open()
    list(f.recover())
    for payload in (b"one", b"two", b"three"):
        f.append(1, payload)
    f_factory.damage_first_record()
    with pytest.raises(WalCorrupted):
        list(f_factory.restart().recover())


def test_read_from_inside_a_record_is_corruption(f):
    lsn = f.append(1, b"abc")
    with pytest.raises(WalCorrupted):
        list(f.read(lsn + 1))


def test_oversized_payload_is_refused(f):
    with pytest.raises(ValueError):
        f.append(1, b"x" * (MAX_PAYLOAD_SIZE + 1))
    assert f.append(1, b"x" * MAX_PAYLOAD_SIZE) == 0


def test_disk_log_satisfies_the_protocol(tmp_path):
    wal = WriteAheadLog(tmp_path / "f")
    try:
        assert isinstance(wal, RecordFile)
        assert isinstance(MemoryMedium().open("f"), RecordFile)
    finally:
        wal.close()


def test_failure_at_a_write_counts_from_one():
    with pytest.raises(ValueError):
        MemoryMedium().fail_after(0)


def test_torn_failure_leaves_a_torn_tail_that_recovery_cuts():
    m = MemoryMedium()
    f = m.open("x")
    list(f.recover())
    first = f.append(1, b"a")
    m.fail_after(1, torn=True)
    with pytest.raises(SimulatedCrash):
        f.append(1, b"b")
    after = m.crash()
    assert after.size("x") > HEADER_SIZE + 1  # the torn bytes are there
    g = after.open("x")
    assert [lsn for lsn, _, _ in g.recover()] == [first]
    assert after.size("x") == HEADER_SIZE + 1


def test_tearing_a_torn_tail_again_changes_nothing():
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


def test_a_crashed_medium_refuses_everything():
    m = MemoryMedium()
    list(m.open("x").recover())
    m.crash()
    for call in (m.names, lambda: m.open("x"), lambda: m.delete("x"), lambda: m.size("x")):
        with pytest.raises(RuntimeError):
            call()
    with pytest.raises(RuntimeError):
        m.tear("x")


def test_reopening_with_another_base_is_refused():
    m = MemoryMedium()
    list(m.open("x", base=1000).recover())
    with pytest.raises(ValueError):
        m.open("x", base=0)
    f = m.open("x", base=1000)
    list(f.recover())
    assert f.end == 1000


def test_a_handle_reads_only_up_to_its_own_end(f_factory):
    # Two handles on one file: what one appends, the other does not see
    # until it recovers again. On disk `read` stops at the handle's end.
    a, b = f_factory.open(), f_factory.open()
    list(a.recover())
    first = a.append(1, b"a")
    list(b.recover())
    a.append(1, b"b")
    assert [lsn for lsn, _, _ in b.read()] == [first]
    assert [p for _, _, p in b.recover()] == [b"a", b"b"]
