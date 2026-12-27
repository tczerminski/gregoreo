"""`uncollected`: what counts the steps of some work counts none of a garbage collection."""

import gc

import pytest

from tests.uncollected import uncollected


def test_nothing_is_collected_inside_however_much_is_allocated() -> None:
    def _collections() -> int:
        return sum(generation["collections"] for generation in gc.get_stats())

    def _collected() -> int:
        """In the time of fifty times the allocations that a collection waits for."""
        before = _collections()
        held: list[list[int]] = [[] for _ in range(50 * gc.get_threshold()[0])]
        after = _collections()
        del held
        return after - before

    assert _collected() > 0
    assert uncollected()(_collected)() == 0
    assert _collected() > 0


@pytest.mark.parametrize("raises", [False, True], ids=["returns", "raises"])
@pytest.mark.parametrize("on", [True, False], ids=["on", "off"])
def test_the_collector_is_as_it_was_after_the_work(*, on: bool, raises: bool) -> None:
    seen = []

    @uncollected()
    def _work() -> None:
        seen.append(gc.isenabled())
        if raises:
            raise ZeroDivisionError

    before = gc.isenabled()
    (gc.enable if on else gc.disable)()
    try:
        if raises:
            with pytest.raises(ZeroDivisionError):
                _work()
        else:
            _work()
        assert gc.isenabled() == on
    finally:
        (gc.enable if before else gc.disable)()
    assert seen == [False]
