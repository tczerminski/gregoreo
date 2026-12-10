import pytest

from gregoreo.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.infrastructure.wal import HEADER_SIZE, WalCorrupted, WriteAheadLog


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
    a.append(1, b"z")  # only one append fails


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
