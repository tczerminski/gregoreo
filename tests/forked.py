"""Checks run in forked children, beside the test that goes on.

A long scenario stops every so often to compare everything it holds, and the
comparing takes longer than the scenario (`TimeLapse`,
tests/test_compaction_store.py). A fork is a frozen copy of the whole process,
stores included, so the comparing can go on in it while the scenario moves:

    with Forked(limit=4, wait_s=60) as forked:
        for hour in script:
            play(hour)
            forked.check(f"hour {hour}", compare)

Options were threads (they share the stores, which move on), a pool of
processes (the stores would have to be pickled) or this. The cost: what a body
changes is lost with its child, and so is what its reads leave behind in the
stores, what it counts, the coverage it reaches and the warnings of its
finalisers. A test that needs any of it does it again itself, after `check`.
"""

import faulthandler
import gc
import os
import signal
import threading
import traceback
from collections import deque
from collections.abc import Callable
from typing import NamedTuple, Self

# A child's status when its body returned. Not 0: a body, or what it calls, that
# ends the process in passing (`os._exit(0)`) has compared nothing.
_PASSED = 99


class Forked:
    """Runs each `check`'s body in a child, at most `limit` at a time.

    A child that fails, dies or is still running after `wait_s` seconds raises
    AssertionError with its name and what it said, at a later `check` or as the
    block ends. The children are answered for in the order they were started:
    the first of several failures is the one reported, as in one process.
    None outlives the block, however it ends.
    """

    class Child(NamedTuple):
        name: str
        pid: int
        # What it says when it fails. A file in memory and not a pipe: a pipe
        # holds 64 KiB, and a child with a longer traceback would wait for a
        # parent that reads nothing until the child has ended.
        said: int

    def __init__(self, limit: int, wait_s: float) -> None:
        self._limit = limit
        self._wait_s = wait_s
        self._children: deque[Forked.Child] = deque()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, kind: type[BaseException] | None, *_: object) -> None:
        try:
            # After a failure of the block's own too: a check started before it
            # may have failed as well, and names the earlier moment. Not after
            # an interrupt, which waits for nothing.
            if kind is None or issubclass(kind, Exception):
                while self._children:
                    self._answer()
        finally:
            for child in self._children:
                os.kill(child.pid, signal.SIGKILL)
            for child in self._children:
                os.waitpid(child.pid, 0)
                os.close(child.said)

    def check(self, name: str, body: Callable[[], None]) -> None:
        """Start `body` in a child, once fewer than `limit` run."""

        def oldest_ended() -> bool:
            # WNOWAIT: only a look, `_answer` reaps it.
            options = os.WEXITED | os.WNOHANG | os.WNOWAIT
            return os.waitid(os.P_PID, self._children[0].pid, options) is not None

        while self._children and (len(self._children) >= self._limit or oldest_ended()):
            self._answer()
        # A fork copies only the thread that calls it. A lock another thread
        # holds at that moment stays locked in the child for ever, and what the
        # thread was changing stays half changed. So a thread the test, or
        # gregoreo, started refuses the fork. `threading` lists each of those.
        # Two it does not list are the runner's, and are safe:
        # - in every run, faulthandler's watchdog (pytest's
        #   `faulthandler_timeout`), C code that waits for its time and touches
        #   no Python object;
        # - under pytest-xdist, the worker's receiver (execnet, which starts it
        #   through `_thread`): it waits in a read of the pipe from the main
        #   process, and holds locks of execnet's alone, which no body uses.
        # The interpreter's own locks are not at stake: whoever forks holds the
        # GIL, and CPython and the C library mend theirs in the child.
        others = [t.name for t in threading.enumerate() if t is not threading.current_thread()]
        if others:
            raise RuntimeError(f"{name}: not forked beside the threads {others}")
        said = os.memfd_create(name)
        # CPython counts every thread, those two included, and warns of the fork.
        # Where warnings are errors, as here, it forks and drops the error: the
        # call neither raises nor reports it (3.14), so nothing is ignored.
        #
        # The collector is off across the fork. What the parent left to collect
        # is the parent's: collected in the child too, it would run its
        # finalisers twice, a file's flush included. Options were a freeze as
        # the child's first act (too late: `threading` mends its locks inside
        # `os.fork`, and one of those allocations may start a collection) or
        # this, with the freeze in `_run` before the collector is on again.
        collecting = gc.isenabled()
        gc.disable()
        try:
            pid = os.fork()
            if pid == 0:
                self._run(body, said, collecting=collecting)
        except BaseException:  # no child: nobody would answer for its file
            os.close(said)
            raise
        finally:
            if collecting:
                gc.enable()
        self._children.append(self.Child(name, pid, said))

    def _run(self, body: Callable[[], None], said: int, *, collecting: bool) -> None:
        """The child's whole life. It ends in `os._exit`, whatever happens: the
        stack above holds pytest's and Hypothesis' teardown, and a normal exit
        would write out again what the parent's files have buffered."""
        code = 1
        try:
            # The child bounds itself: a timer of the kernel's needs no parent
            # that watches, and ends the child even when the parent was killed.
            # A killed pytest-xdist worker is reported only then: its children
            # hold its pipe open until the last of them ends.
            # On the alarm faulthandler writes where the child is, then lets
            # the signal kill it.
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            faulthandler.register(signal.SIGALRM, file=said, all_threads=False, chain=True)
            signal.setitimer(signal.ITIMER_REAL, self._wait_s)
            # The parent's garbage is out of the collector's reach from here on.
            gc.freeze()
            if collecting:
                gc.enable()
            body()
            code = _PASSED
        except BaseException:  # noqa: BLE001 - the parent raises it, by name
            os.write(said, traceback.format_exc().encode())
        finally:
            os._exit(code)

    def _answer(self) -> None:
        """Wait for the oldest child, and raise if it failed."""
        child = self._children[0]
        _, status = os.waitpid(child.pid, 0)
        self._children.popleft()
        said = os.pread(child.said, os.fstat(child.said).st_size, 0).decode()
        os.close(child.said)
        code = os.waitstatus_to_exitcode(status)
        if code == -signal.SIGALRM:
            raise AssertionError(f"{child.name}: still running after {self._wait_s} s\n{said}")
        if code < 0:
            raise AssertionError(f"{child.name}: killed by {signal.Signals(-code).name}\n{said}")
        if code != _PASSED:
            raise AssertionError(f"{child.name}: failed\n{said}")
