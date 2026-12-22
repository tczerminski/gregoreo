"""`in_background`: the thread four tests wait on, so it carries their verdicts.

A worker's answer comes back, its failure is the test's failure, its silence
is a TimeoutError, and a worker that never returns does not keep the
interpreter from exiting. No sleep: the waiting worker waits on an event the
test sets, and the exit is checked on a child interpreter under a bounded
`subprocess.run`.
"""

import subprocess
import sys
import threading
from pathlib import Path

import pytest

from tests.background import in_background

ROOT = Path(__file__).resolve().parent.parent
WAIT = 10  # seconds; each wait here ends in well under one when the helper is right


def test_the_answer_of_the_work_comes_back_with_its_arguments() -> None:
    def work(a: int, b: int, *, c: int) -> tuple[int, int, int]:
        return a, b, c

    assert in_background(work, 1, 2, c=3).result(WAIT) == (1, 2, 3)


def test_what_the_work_raises_is_what_the_result_raises() -> None:
    boom = AssertionError("boom")

    def work() -> None:
        raise boom

    with pytest.raises(AssertionError) as caught:
        in_background(work).result(WAIT)
    assert caught.value is boom


def test_a_silent_worker_is_a_timeout() -> None:
    released = threading.Event()
    future = in_background(released.wait)
    try:
        with pytest.raises(TimeoutError):
            future.result(0)
    finally:
        released.set()  # so the thread ends with the test
    assert future.result(WAIT) is True


def test_a_worker_that_never_returns_does_not_keep_the_interpreter_from_exiting() -> None:
    # The child starts a worker waiting on an event nobody sets, then ends its
    # script: with a non-daemon thread it would wait for it forever, and the
    # bounded run would raise TimeoutExpired instead of returning.
    child = (
        "import threading\n"
        "from tests.background import in_background\n"
        "in_background(threading.Event().wait)\n"
    )
    done = subprocess.run([sys.executable, "-c", child], cwd=ROOT, timeout=WAIT, check=False)
    assert done.returncode == 0
