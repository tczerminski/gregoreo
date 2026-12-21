import contextlib

import pytest

from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from tests.faults import for_each_failure


def _three_appends(m: MemoryMedium) -> None:
    f = m.open("x")
    list(f.recover())
    for i in range(3):
        f.append(1, bytes([i]))


def test_for_each_failure_visits_every_write() -> None:
    seen = []

    def check(m: MemoryMedium) -> None:
        f = m.open("x")
        seen.append([p for _, _, p in f.recover()])

    assert for_each_failure(_three_appends, check, torn=False) == 3
    assert seen == [[], [b"\x00"], [b"\x00", b"\x01"], [b"\x00", b"\x01", b"\x02"]]


def test_torn_failures_run_after_each_clean_one() -> None:
    seen = []

    def check(m: MemoryMedium) -> None:
        seen.append((m.size("x"), [p for _, _, p in m.open("x").recover()]))

    assert for_each_failure(_three_appends, check) == 3
    # Per write: the clean failure, then the torn one (more bytes, same records).
    records = [[], [b"\x00"], [b"\x00", b"\x01"]]
    assert [r for _, r in seen] == [r for r in records for _ in range(2)] + [
        records[-1] + [b"\x02"]
    ]
    assert all(clean < torn for (clean, _), (torn, _) in zip(seen[0:6:2], seen[1:6:2], strict=True))


def test_each_run_gets_a_fresh_medium() -> None:
    media = []

    def scenario(m: MemoryMedium) -> None:
        media.append(m)
        _three_appends(m)

    for_each_failure(scenario, lambda _m: None, torn=False)
    assert len({id(m) for m in media}) == len(media) == 4


def test_failures_count_writes_across_files() -> None:
    def scenario(m: MemoryMedium) -> None:
        a, b = m.open("a"), m.open("b")
        list(a.recover())
        list(b.recover())
        a.append(1, b"a")
        b.append(1, b"b")

    assert for_each_failure(scenario, lambda _m: None, torn=False) == 2


def test_a_failing_check_names_the_write() -> None:
    def check(m: MemoryMedium) -> None:
        assert len(list(m.open("x").recover())) != 1

    with pytest.raises(AssertionError, match="write 2"):
        for_each_failure(_three_appends, check, torn=False)


def test_a_scenario_that_swallows_the_crash_is_refused() -> None:
    def scenario(m: MemoryMedium) -> None:
        f = m.open("x")
        list(f.recover())
        with contextlib.suppress(SimulatedCrash):  # the bug under test
            f.append(1, b"a")

    with pytest.raises(AssertionError, match="swallowed"):
        for_each_failure(scenario, lambda _m: None)


def test_a_scenario_without_writes_is_checked_once() -> None:
    checked: list[MemoryMedium] = []
    assert for_each_failure(lambda _m: None, checked.append) == 0
    assert len(checked) == 1
    assert isinstance(checked[0], MemoryMedium)


def test_writes_after_the_crash_are_refused() -> None:
    # A scenario that lets the crash propagate but writes on the way out
    # (here in a finally, as a store's __exit__ might) must not make that
    # write durable: the medium refuses it, so the bug surfaces.
    def scenario(m: MemoryMedium) -> None:
        f = m.open("x")
        list(f.recover())
        try:
            f.append(1, b"a")
        finally:
            f.append(1, b"cleanup")

    with pytest.raises(RuntimeError, match="medium crashed"):
        for_each_failure(scenario, lambda _m: None)


def _two_deletes(m: MemoryMedium) -> None:
    for name in ("a", "b"):
        list(m.open(name).recover())
    m.delete("a")
    m.delete("b")


def test_deletes_count_as_writes_only_when_asked() -> None:
    seen = []
    assert for_each_failure(_two_deletes, lambda m: seen.append(m.names())) == 0
    seen.clear()
    assert for_each_failure(_two_deletes, lambda m: seen.append(m.names()), deletes=True) == 2
    # A clean failure stops before the delete; a "torn" one right after it
    # (a delete has no half: the process dies before it learns it is done).
    assert seen == [["a", "b"], ["b"], ["b"], [], []]


def test_a_failing_delete_kills_the_medium() -> None:
    m = MemoryMedium()
    list(m.open("a").recover())
    m.fail_after(1, deletes=True)
    with pytest.raises(SimulatedCrash):
        m.delete("a")
    with pytest.raises(RuntimeError, match="crashed"):
        m.names()
