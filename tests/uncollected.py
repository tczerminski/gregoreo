"""No garbage collection while the steps of some work are counted.

`sys.monitoring` counts whatever Python the interpreter runs, and a collection runs some: the
finalisers and weak references' callbacks of what it finds. What it finds is what the tests
before left in the worker, and when it comes depends on how much they allocated. The two weak
dictionaries of tests/stores.py take a step each for each dead store: what one test file left,
collected at once, took 30,000 steps. A count was off by 1,032 in one full run and in no other.

Options were wider bounds (they would hide what they are to find: a walk over all of 100
checks at each of 100 definitions is 10,000 steps), a collection before each count (the work
itself may still make one due), or none during it (this).
"""

import gc
from collections.abc import Iterator
from contextlib import contextmanager


@contextmanager
def uncollected() -> Iterator[None]:
    """The collector off inside the block, or in each call of a function it decorates, and
    then as it was."""
    collecting = gc.isenabled()
    gc.disable()
    try:
        yield
    finally:
        if collecting:
            gc.enable()
