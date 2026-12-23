"""How much memory a piece of work held at once, for the tests that bound it."""

import tracemalloc
from collections.abc import Callable, Iterator
from contextlib import contextmanager


@contextmanager
def tracing() -> Iterator[None]:
    """`tracemalloc` on inside the block. A run that traces already (`python -X
    tracemalloc`, to find who opened a socket nobody closed) is left tracing."""
    started = not tracemalloc.is_tracing()
    if started:
        tracemalloc.start()
    try:
        yield
    finally:
        if started:
            tracemalloc.stop()


def traced_peak[T](work: Callable[[], T]) -> tuple[T, int]:
    """`work`'s answer, and the most bytes it held at once over those held before it.

    Why not `tracemalloc`'s own peak: in a run that traces already it counts
    everything the tests before this one hold, tens of MiB.
    """
    with tracing():
        tracemalloc.reset_peak()
        before, _ = tracemalloc.get_traced_memory()
        answer = work()
        _, peak = tracemalloc.get_traced_memory()
        return answer, peak - before
