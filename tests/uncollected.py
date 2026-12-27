"""The steps of some work, and of nothing else that runs meanwhile: `steps_of`.

`sys.monitoring` counts whatever Python the interpreter runs. A count is to be kept from two
things that are not the work.

Another thread: one that a test before left running, or the one with which pytest-xdist
receives its controller's messages. That one took 716 steps for a message, and a count was
off by 1,168 in one full run and by 2,797 in another. The events cannot be asked for one
thread only, so each is asked who ran it, and `steps_of` counts those of its caller. A thread
that the work itself starts is not counted either.

A garbage collection, which runs in the thread that made it due: the finalisers and weak
references' callbacks of what it finds. What it finds is what the tests before left in the
worker, and when it comes depends on how much they allocated. The two weak dictionaries of
tests/stores.py take a step each for each dead store: what one test file left, collected at
once, took 30,000 steps. A count was off by 1,032 in one full run and in no other.

For both, wider bounds would hide what they are to find: a walk over all of 100 checks at each
of 100 definitions is 10,000 steps. The other options for the collections were one before
each count (the work itself may still make one due), or none during it (this).
"""

import gc
import sys
import threading
from collections.abc import Callable, Iterator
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


@uncollected()
def steps_of(call: Callable[[], object], *kinds: int) -> int:
    """How many events of these `kinds` (`sys.monitoring.events`) `call` has in the thread that
    calls it."""
    monitoring, count, caller = sys.monitoring, 0, threading.get_ident()

    def _one_more(*_: object) -> None:
        nonlocal count
        # Not `count += ... == caller`, which reads `count` before it asks who runs: another
        # thread that is paused there writes the old value over the caller's steps.
        if threading.get_ident() == caller:
            count += 1

    # Not the coverage tool's id, nor a debugger's.
    tool = monitoring.PROFILER_ID
    monitoring.use_tool_id(tool, "the steps of a call")
    try:
        for kind in kinds:
            monitoring.register_callback(tool, kind, _one_more)
        monitoring.set_events(tool, sum(kinds))
        call()
    finally:
        monitoring.free_tool_id(tool)
    return count
