"""`Forked` runs a check in a child and answers for it (tests/forked.py).

What a time-lapse relies on (tests/test_compaction_store.py): a check that
fails, dies or hangs in its child fails the test that started it, by name, and
no child is left behind, however the test ends.
"""

import errno
import faulthandler
import gc
import os
import signal
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from tests.forked import Forked

# Longer than any test here takes on a busy machine. Only a failing one waits
# this long; the one that tests the wait sets its own.
WAIT_S = 30


def _children(pid: int) -> list[str]:
    """The children `pid` has not reaped, ended ones among them."""
    return Path(f"/proc/{pid}/task/{pid}/children").read_text().split()


def _state(pid: int | str) -> str:
    """One letter: S sleeps, Z has ended and is not reaped (proc_pid_stat(5))."""
    return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0]


def _checked(
    *checks: tuple[str, Callable[[], None]], limit: int = 2, ends: BaseException | None = None
) -> None:
    """A block that starts `checks` and then raises `ends`, if given."""
    with Forked(limit=limit, wait_s=WAIT_S) as forked:
        for name, body in checks:
            forked.check(name, body)
        if ends is not None:
            raise ends


def _hangs() -> None:
    threading.Event().wait()


def _fails() -> None:
    raise ValueError("what went wrong")


@pytest.fixture(autouse=True)
def _no_child_left() -> Iterator[None]:
    before, start = _children(os.getpid()), time.monotonic()
    yield
    assert _children(os.getpid()) == before
    # A child that hangs also goes when its own time is up: one the block was
    # to kill must not have been waited for.
    assert time.monotonic() - start < WAIT_S


def test_a_body_runs_in_a_child_and_changes_nothing_here(tmp_path: Path) -> None:
    here = [0]

    def body() -> None:
        here[0] = os.getpid()
        (tmp_path / "ran").write_text(f"{os.getpid()} {os.getppid()}")

    _checked(("runs", body))
    child, parent = (tmp_path / "ran").read_text().split()
    assert int(child) != os.getpid() == int(parent)
    assert here == [0]


def test_a_failure_is_raised_by_name_with_its_traceback() -> None:
    with pytest.raises(AssertionError, match=r"(?s)^hour 7: failed\n.*in _fails.*what went wrong"):
        _checked(("hour 7", _fails))


def test_a_body_that_exits_has_failed() -> None:
    # A SystemExit is no Exception, and its own code may be 0.
    def exits() -> None:
        raise SystemExit(0)

    with pytest.raises(AssertionError, match=r"(?s)^exits: failed\n.*in exits.*SystemExit: 0"):
        _checked(("exits", exits))


def test_a_body_that_ends_the_process_has_failed() -> None:
    # Whatever the status says: the body did not come to its end. The status is
    # 0 in a child alone: were the body run here, pytest must not end in a pass.
    here = os.getpid()
    with pytest.raises(AssertionError, match=r"^ends: failed\n"):
        _checked(("ends", lambda: os._exit(int(os.getpid() == here))))


def test_a_failure_is_raised_at_the_next_check_which_does_not_start(tmp_path: Path) -> None:
    before = _children(os.getpid())
    with Forked(limit=2, wait_s=WAIT_S) as forked:
        forked.check("first", _fails)
        [child] = set(_children(os.getpid())) - set(before)
        while _state(child) != "Z":
            time.sleep(0.001)
        with pytest.raises(AssertionError, match=r"^first: failed\n"):
            forked.check("second", (tmp_path / "ran").touch)
    assert not (tmp_path / "ran").exists()


def test_of_several_failures_the_first_started_is_raised(tmp_path: Path) -> None:
    def fails_last() -> None:
        while not (tmp_path / "failed").exists():
            time.sleep(0.001)
        _fails()

    def fails_first() -> None:
        (tmp_path / "failed").touch()
        _fails()

    with pytest.raises(AssertionError, match=r"^hour 1: failed\n"):
        _checked(("hour 1", fails_last), ("hour 2", fails_first))


def test_a_failed_child_is_raised_over_a_later_failure_of_the_block() -> None:
    later = KeyError("hour 2, in the block")
    with pytest.raises(AssertionError, match=r"^hour 1: failed\n") as raised:
        _checked(("hour 1", _fails), ends=later)
    assert raised.value.__context__ is later


def test_the_blocks_own_failure_is_raised_when_every_child_passed() -> None:
    with pytest.raises(KeyError, match="hour 2"):
        _checked(("hour 1", lambda: None), ends=KeyError("hour 2"))


def test_a_child_killed_by_a_signal_is_named_with_it() -> None:
    with pytest.raises(AssertionError, match=r"^hour 3: killed by SIGKILL\n"):
        _checked(("hour 3", lambda: os.kill(os.getpid(), signal.SIGKILL)))


def test_a_child_past_the_wait_is_killed_and_says_where_it_was() -> None:
    with (
        pytest.raises(
            AssertionError, match=r"(?s)^hour 4: still running after 0\.2 s\n.* in _hangs"
        ),
        Forked(limit=1, wait_s=0.2) as forked,
    ):
        forked.check("hour 4", _hangs)


def test_the_wait_holds_whatever_the_parent_does_on_an_alarm() -> None:
    def rings(_signal: int, _frame: object) -> None:
        raise InterruptedError("the parent's own alarm")

    before = signal.signal(signal.SIGALRM, rings)
    try:
        with (
            pytest.raises(AssertionError, match=r"^hour 4: still running after 0\.2 s\n"),
            Forked(limit=1, wait_s=0.2) as forked,
        ):
            forked.check("hour 4", _hangs)
        assert signal.getsignal(signal.SIGALRM) is rings
    finally:
        signal.signal(signal.SIGALRM, before)


def test_as_many_as_the_limit_run_at_once_and_no_more(tmp_path: Path) -> None:
    # The second child looks at the parent. The first and the third run until
    # it has looked, so the second must run beside the first, and a third
    # started too early is there to be counted. It looks once the parent
    # sleeps, as it does when it waits for a child to end, or has all three.
    parent, before = os.getpid(), len(_children(os.getpid()))
    counted = tmp_path / "counted"

    def until_counted() -> None:
        while not counted.exists():
            time.sleep(0.001)

    def counts() -> None:
        while _state(parent) != "S" and len(_children(parent)) - before < 3:
            time.sleep(0.001)
        (tmp_path / "count").write_text(str(len(_children(parent)) - before))
        (tmp_path / "count").rename(counted)

    _checked(("first", until_counted), ("second", counts), ("third", until_counted), limit=2)
    assert counted.read_text() == "2"


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, SystemExit])
def test_an_interrupted_block_kills_its_children(interrupt: type[BaseException]) -> None:
    # Without waiting: the children hang, and the fixture finds none left.
    with pytest.raises(interrupt):
        _checked(("first", _hangs), ("second", _hangs), ends=interrupt())


def test_the_children_after_a_failed_one_are_killed() -> None:
    with pytest.raises(AssertionError, match=r"^first: failed\n"):
        _checked(("first", _fails), ("second", _hangs))


def test_a_message_longer_than_a_pipe_holds_arrives_whole() -> None:
    long = "x" * (1 << 18)

    def fails() -> None:
        raise ValueError(f"{long} the end")

    with pytest.raises(AssertionError) as raised:
        _checked(("long", fails))
    assert f"{long} the end" in str(raised.value)


def test_what_the_parent_has_buffered_is_written_once(tmp_path: Path) -> None:
    with (tmp_path / "file").open("w") as file:
        file.write("once")
        _checked(("passes", lambda: None))
        with pytest.raises(AssertionError, match=r"^fails: failed\n"):
            _checked(("fails", _fails))
    assert (tmp_path / "file").read_text() == "once"


def test_the_parents_garbage_is_not_collected_in_a_child(tmp_path: Path) -> None:
    class Ends:
        def __init__(self) -> None:
            self.itself = self

        def __del__(self) -> None:
            with (tmp_path / "ended").open("a") as file:
                file.write(f"{os.getpid()}\n")

    def collects() -> None:
        gc.collect()

    Ends()
    _checked(("collects", collects))
    gc.collect()
    assert (tmp_path / "ended").read_text() == f"{os.getpid()}\n"


def test_a_collection_due_at_the_fork_leaves_the_parents_garbage(tmp_path: Path) -> None:
    # The collector runs by itself once enough was allocated, and a child
    # allocates before the first line of its own: `threading` mends its locks
    # inside `os.fork`. So the garbage is made with the collection 0, 1, 2...
    # allocations away, and the child comes to it at every point of its start.
    class Ends:
        def __init__(self, left: int) -> None:
            self.itself, self.left = self, left

        def __del__(self) -> None:
            with (tmp_path / "ended").open("a") as file:
                file.write(f"{self.left} {os.getpid()}\n")

    due = gc.get_threshold()[0]
    for left in range(40):
        gc.collect(0)  # the count starts again
        with Forked(limit=1, wait_s=WAIT_S) as forked:
            Ends(left)
            filler = []
            while gc.get_count()[0] < due - left:
                filler.append([left])
            forked.check(f"{left} left", lambda: None)
    gc.collect()
    ended = (tmp_path / "ended").read_text().splitlines()
    assert sorted(ended) == sorted(f"{left} {os.getpid()}" for left in range(40))


@pytest.mark.parametrize("on", [True, False], ids=["on", "off"])
def test_the_collector_is_as_it_was_in_the_child_and_after_the_check(
    tmp_path: Path, *, on: bool
) -> None:
    def tells() -> None:
        (tmp_path / "child").write_text(str(gc.isenabled()))

    before = gc.isenabled()
    (gc.enable if on else gc.disable)()
    try:
        with Forked(limit=1, wait_s=WAIT_S) as forked:
            forked.check("tells", tells)
            assert gc.isenabled() == on
        assert (tmp_path / "child").read_text() == str(on)
    finally:
        (gc.enable if before else gc.disable)()


def test_a_fork_the_system_refuses_leaves_nothing_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuses() -> int:
        raise BlockingIOError(errno.EAGAIN, os.strerror(errno.EAGAIN))

    collecting = gc.isenabled()
    with Forked(limit=1, wait_s=WAIT_S) as forked:
        before = os.listdir("/proc/self/fd")
        with monkeypatch.context() as patched:
            patched.setattr(os, "fork", refuses)
            with pytest.raises(BlockingIOError):
                forked.check("refused", _fails)
        assert os.listdir("/proc/self/fd") == before
        assert gc.isenabled() == collecting
        # And the block goes on.
        forked.check("forked", (tmp_path / "ran").touch)
    assert (tmp_path / "ran").exists()


def test_a_fork_beside_a_thread_of_the_tests_is_refused(tmp_path: Path) -> None:
    ends = threading.Event()
    thread = threading.Thread(target=ends.wait, name="poller")
    thread.start()
    try:
        with pytest.raises(RuntimeError, match=r"^hour 5: not forked beside .*'poller'"):
            _checked(("hour 5", (tmp_path / "ran").touch))
    finally:
        ends.set()
        thread.join()
    assert not (tmp_path / "ran").exists()


def test_a_fork_beside_a_thread_of_the_runners_is_quiet() -> None:
    # faulthandler's watchdog, as pytest arms it for each test (and again for
    # the next one); under pytest-xdist its receiver is there as well. CPython
    # warns of the fork, which must neither fail the test nor stop the child.
    faulthandler.dump_traceback_later(10 * WAIT_S)
    try:
        assert len(os.listdir("/proc/self/task")) > 1
        _checked(("quiet", lambda: None))
    finally:
        faulthandler.cancel_dump_traceback_later()
