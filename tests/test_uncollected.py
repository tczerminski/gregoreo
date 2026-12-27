"""What counts the steps of some work counts none of a garbage collection (`uncollected`), nor
of another thread (`steps_of`)."""

import gc
import sys
import threading

import pytest

from tests.uncollected import steps_of, uncollected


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


_EVENTS = sys.monitoring.events


@pytest.mark.parametrize(
    "kinds",
    [
        (_EVENTS.JUMP, _EVENTS.PY_START),
        (_EVENTS.JUMP, _EVENTS.BRANCH_LEFT, _EVENTS.BRANCH_RIGHT),
        (_EVENTS.INSTRUCTION,),
    ],
    ids=["a start's", "a poll's", "instructions"],
)
def test_another_thread_that_runs_during_the_work_adds_no_step(kinds: tuple[int, ...]) -> None:
    # Bare locks: a wait on one is a single call in C, so the work has the same steps whoever
    # comes first. The work does not end before the other thread's loop has.
    go, done = threading.Lock(), threading.Lock()
    turns = 0

    def _other() -> None:
        nonlocal turns
        go.acquire()
        for _ in range(1_000):
            turns += 1
        done.release()

    def _work() -> None:
        for _ in range(3):
            pass
        go.release()
        done.acquire()

    go.acquire()
    alone = steps_of(_work, *kinds)
    assert alone > 0

    go.acquire()  # and `done` is held since: the work now waits for the other thread
    other = threading.Thread(target=_other, daemon=True)
    other.start()
    assert steps_of(_work, *kinds) == alone
    other.join()
    assert turns == 1_000


def test_threads_that_run_all_through_the_work_take_no_step_from_it() -> None:
    """The threads are switched at nearly every call, so that some are stopped between any two
    instructions of the count itself."""
    stop = threading.Event()

    def _busy() -> None:
        while not stop.is_set():
            for _ in range(100):
                pass

    def _work() -> None:
        for _ in range(100_000):
            pass

    kinds = (_EVENTS.JUMP, _EVENTS.PY_START)
    # A jump at each turn, and the start of `_work`.
    alone = steps_of(_work, *kinds)
    assert alone == 100_001
    interval = sys.getswitchinterval()
    others = [threading.Thread(target=_busy, daemon=True) for _ in range(3)]
    sys.setswitchinterval(1e-6)
    try:
        for other in others:
            other.start()
        assert [steps_of(_work, *kinds) for _ in range(3)] == [alone] * 3
    finally:
        sys.setswitchinterval(interval)
        stop.set()
        for other in others:
            other.join()
