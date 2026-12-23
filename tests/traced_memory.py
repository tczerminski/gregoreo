"""How much memory a piece of work held at once, for the tests that bound it."""

import tracemalloc
from collections.abc import Callable


def traced_peak[T](work: Callable[[], T]) -> tuple[T, int]:
    """`work`'s answer, and the most bytes it held at once over those held before it.

    Why not `tracemalloc`'s own peak: a run may be tracing already (`python -X
    tracemalloc`, to find who opened a socket nobody closed), and its peak then
    counts everything the tests before this one hold, tens of MiB. Such a run
    is left tracing.
    """
    tracing = tracemalloc.is_tracing()
    if not tracing:
        tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        before, _ = tracemalloc.get_traced_memory()
        answer = work()
        _, peak = tracemalloc.get_traced_memory()
        return answer, peak - before
    finally:
        if not tracing:
            tracemalloc.stop()
