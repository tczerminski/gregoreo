"""The Compactor: a closed segment built in a child, written between frames.

docs/adr/0040, "Who builds, who writes, who commits". The store's steps
(begin, write, commit) are tests/test_compaction_store.py's; here the
Compactor drives them, one `step()` at a time, as the serve loop calls it.

What is pinned:
- every transition of its machine, alone and against a model of the table:

  | From | On | To |
  |---|---|---|
  | IDLE | a compactable segment, the delay over | BUILDING |
  | BUILDING | the build is complete and `compaction_begin` is True | WRITING |
  | BUILDING | failed, timed out, or `compaction_begin` is False | IDLE, a WARNING |
  | WRITING | a slice written, more left | WRITING |
  | WRITING | the commit | IDLE |
  | WRITING | cancelled | IDLE, a WARNING |
  | BUILDING | closed | IDLE, the build killed |
  | WRITING | closed | IDLE, nothing killed |

- a step takes one of them at most, so a request never waits for a whole `.col`;
- a build that fails, hangs, dies or cannot start is never fail-stop: a
  WARNING, the segment stays WAL, and it is tried again, traffic or not;
- the real child: read without blocking, killed at its timeout, trusted only
  if it exited with 0, and gone without a trace after each of these;
- `build_from_path` reads a closed segment by path, strictly, and writes
  nothing;
- the time-lapse of tests/test_compaction_store.py, its subject compacted by
  a Compactor, keeps the same invariants at every checkpoint.

A build is scripted here (`_Builds`) but where the child is the subject. No
test waits by sleeping: a FIFO holds a child where a test needs it, the clock
is the test's, and conditions are polled with a deadline only reached on
failure (docs/gotchas.md, "A sleep is a lower bound, never a margin").

The module under test is imported as a module: a member it lacks fails the
tests that use it, by name, and the rest of the file still runs.
"""

import errno
import logging
import os
import random
import re
import select
import shutil
import sys
import time
import weakref
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, NoReturn, override

import pytest
from hypothesis import HealthCheck, event, example, given, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant

from gregoreo.facts.domain import SampleAppended, SeriesDefined, SeriesId
from gregoreo.facts.domain.checks import Debounce
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.compacted import Built, build_from_path
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure import compactor
from gregoreo.ingest.infrastructure.build_child import encode
from gregoreo.verify import verify_log
from tests.background import in_background
from tests.drawn_types import rule
from tests.ingest_process import ROOT, Gateway, IngestProcess, series
from tests.port_client import labelled
from tests.serving_port import serving_port
from tests.stores import (
    compact_inline,
    disk_events,
    log_of,
    medium_of,
    open_disk_store,
    read_segment,
)
from tests.test_compaction_store import (
    DEBOUNCES,
    HOT_DEBOUNCES,
    LIMITS,
    LOG,
    SEGMENT_SIZE,
    Hour,
    TimeLapse,
    batch_at,
    drawn,
    hours_drawn,
    store_on,
    time_lapse,
)
from tests.test_retention import Clock

WAIT = 30  # seconds: only ever reached when a test is already failing
PIPE_BUFFER = 64 << 10  # what a Linux pipe holds before its writer blocks (pipe(7))
_COMPACTOR = "gregoreo.ingest.infrastructure.compactor"
# A WARNING is read by a person: under this many characters, whatever the child
# wrote. Its own words take about 200, the rest is the reason's.
WARNING_LIMIT = 1_000
# The most steps a test takes before it calls the Compactor busy for good: one
# that retries a failing build at once would otherwise spin a test for ever.
# Far above any test's own count.
STEP_LIMIT = 10_000


def _data(tmp_path: Path) -> Path:
    return tmp_path / "data"


def _disk(tmp_path: Path, **kwargs: Any) -> TimeSeriesStore:
    return open_disk_store(_data(tmp_path), segment_size=SEGMENT_SIZE, **kwargs)


def _wal(tmp_path: Path) -> list[str]:
    return sorted(os.listdir(_data(tmp_path) / "wal"))


def _compacted_fully(tmp_path: Path) -> bool:
    """Every closed segment but the newest is a `.col`, and nothing else is: the
    state the trigger converges to once no batch comes."""
    names = _wal(tmp_path)
    segs = [n for n in names if n.endswith(".seg")]
    cols = [n for n in names if n.endswith(".col")]
    return len(segs) == 2 and len(cols) + 2 == len(names) and max(cols, default="") < min(segs)


def _built(store: TimeSeriesStore, start: int) -> Built:
    """The build of segment `start`, made in this process."""
    return compacted.build(store.log_id, start, read_segment(medium_of(store), start))


class _Builds:
    """A Compactor's `start_build`: a scripted Build for each start.

    `answer(start)` is what its `poll` gives (None: not yet) or raises; a test
    replaces it between steps. The default answers at once, and right."""

    class Scripted:
        killed = 0

        def __init__(self, builds: _Builds, start: int) -> None:
            self._builds = builds
            self.start = start
            self.output = 1000 + len(builds.made)  # never read: a number to wait on

        def fileno(self) -> int:
            return self.output

        def poll(self) -> Built | None:
            assert not self.killed, "polled after its kill"
            return self._builds.answer(self.start)

        def kill(self) -> None:
            self.killed += 1

    def __init__(self, store: TimeSeriesStore) -> None:
        self.made: list[_Builds.Scripted] = []
        self.answer: Callable[[int], Built | None] = lambda start: _built(store, start)

    def __call__(self, start: int) -> Scripted:
        self.made.append(self.Scripted(self, start))
        return self.made[-1]

    def fails(self, reason: str = "the child exited with 1") -> None:
        def fail(_start: int) -> Built | None:
            raise compactor.BuildFailed(reason)

        self.answer = fail

    @property
    def starts(self) -> list[int]:
        return [build.start for build in self.made]


def _wired(store: TimeSeriesStore, **options: Any) -> tuple[compactor.Compactor, _Builds]:
    builds = _Builds(store)
    return compactor.Compactor(store, start_build=builds, **options), builds


def _roll(store: TimeSeriesStore, first: int = 1) -> int:
    """Batches until a segment is compactable; the next time."""
    t = first
    while store.compactable() is None:
        store.append_batch(batch_at(t))
        t += 1
        assert t < first + 20, "no segment became compactable"
    return t


def _compactable(store: TimeSeriesStore) -> int:
    start = store.compactable()
    assert start is not None
    return start


def _steps_until(job: compactor.Compactor, condition: Callable[[], object], what: str) -> None:
    for _ in range(STEP_LIMIT):
        if condition():
            return
        job.step()
    raise AssertionError(f"still waiting for {what} after {STEP_LIMIT} steps")


def _drain(store: TimeSeriesStore, job: compactor.Compactor) -> None:
    """Step until nothing is left to compact."""

    def drained() -> bool:
        return job.state is compactor.Compactor.State.IDLE and store.compactable() is None

    _steps_until(job, drained, "the backlog compacted")


def _until(condition: Callable[[], object], what: str) -> None:
    deadline = time.monotonic() + WAIT
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.01)


def _readable(output: compactor.Build | int) -> bool:
    """Whether `output` has data, or ended, within WAIT. By `poll`: `select`
    refuses a descriptor of 1024 or more, whoever left the others open."""
    poller = select.poll()
    poller.register(output, select.POLLIN)
    return bool(poller.poll(WAIT * 1000))


def _ready(build: compactor.Build) -> None:
    """Wait for the build's output, as the serve loop does."""
    assert _readable(build), "no output, and no end of it"


def _step_as_served(store: TimeSeriesStore, job: compactor.Compactor) -> None:
    """Step a Compactor of real children until nothing is left, waiting as the loop does."""

    def step() -> bool:
        output = job.waits_on()
        if output is not None:
            assert _readable(output), "the build says nothing"
        job.step()
        return job.state is compactor.Compactor.State.IDLE and store.compactable() is None

    _until(step, "the backlog compacted")


def _spied(store: TimeSeriesStore) -> list[tuple[int, list[int]]]:
    """Each slice written from now on: its segment, and its records' sizes."""
    slices: list[tuple[int, list[int]]] = []
    compaction_write = store.compaction_write

    def spy(start: int, records: Sequence[tuple[int, bytes]]) -> bool:
        done = compaction_write(start, records)
        if done:
            slices.append((start, [HEADER_SIZE + len(p) for _, p in records]))
        return done

    vars(store)["compaction_write"] = spy
    return slices


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == _COMPACTOR and r.levelno == logging.WARNING
    ]


def _no_children() -> bool:
    """Whether this process has no child left, not even one it has not waited for."""
    try:
        pid, _ = os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        return True
    assert pid == 0, "a child ended and was never waited for"
    return False


# --- the values ------------------------------------------------------------------


def test_the_defaults() -> None:
    # The values compactor.py argues for: ten minutes for a build, a minute before a
    # retry, 256 KiB of `.col` per gap between frames.
    values = (compactor.TIMEOUT_S, compactor.RETRY_AFTER_S, compactor.SLICE_BYTES)
    assert values == (600.0, 60.0, 256 << 10)


# --- build_from_path ----------------------------------------------------------------


def test_build_from_path_builds_what_compacted_build_builds(tmp_path: Path) -> None:
    store = _disk(tmp_path)
    for t in range(1, 4):
        store.append_batch(batch_at(t))
    start = store.compactable()
    assert start is not None
    expected = compacted.build(store.log_id, start, read_segment(medium_of(store), start))
    path = str(_data(tmp_path) / segment_name(start))
    before = (os.stat(path).st_mtime_ns, Path(path).read_bytes())
    assert build_from_path(path, store.log_id, start) == expected
    assert (os.stat(path).st_mtime_ns, Path(path).read_bytes()) == before  # never wrote
    store.close()


def test_build_from_path_refuses_a_segment_that_is_not_whole(tmp_path: Path) -> None:
    # A closed segment is whole: a torn tail there is damage, not a crash to
    # repair (WriteAheadLog.recover would cut it, and sync: a reader must not).
    store = _disk(tmp_path)
    for t in range(1, 4):
        store.append_batch(batch_at(t))
    start = store.compactable()
    assert start is not None
    store.close()
    path = _data(tmp_path) / segment_name(start)
    whole = path.read_bytes()
    path.write_bytes(whole[:-1])
    with pytest.raises(WALCorrupted):
        build_from_path(str(path), LOG, start)
    assert path.read_bytes() == whole[:-1]  # left as found: no cut


def test_build_from_path_refuses_bytes_after_the_last_record(tmp_path: Path) -> None:
    # Fewer bytes than a header after the last record: not a record, and in
    # a closed segment not a torn tail to cut either.
    store = _disk(tmp_path)
    for t in range(1, 4):
        store.append_batch(batch_at(t))
    start = store.compactable()
    assert start is not None
    store.close()
    path = _data(tmp_path) / segment_name(start)
    path.write_bytes(path.read_bytes() + b"\x00" * (HEADER_SIZE - 1))
    with pytest.raises(WALCorrupted):
        build_from_path(str(path), LOG, start)


def test_build_from_path_of_another_log_is_refused(tmp_path: Path) -> None:
    store = _disk(tmp_path)
    for t in range(1, 4):
        store.append_batch(batch_at(t))
    start = store.compactable()
    assert start is not None
    store.close()
    with pytest.raises(ValueError, match="another log"):
        build_from_path(str(_data(tmp_path) / segment_name(start)), b"\xff" * 16, start)


def test_build_from_path_of_a_missing_file_raises(tmp_path: Path) -> None:
    # Retention deleted the segment before the child opened it: a failed
    # build, which the Compactor logs and drops (see the tests below).
    with pytest.raises(FileNotFoundError):
        build_from_path(str(tmp_path / "gone.seg"), LOG, 0)


def test_compaction_backlog_counts_the_closed_segments_not_compacted_but_the_newest() -> None:
    m = MemoryMedium()
    store = store_on(m)
    assert store.compaction_backlog() == (0, 0)
    for t in range(1, 5):
        store.append_batch(batch_at(t))
    segments = log_of(store).segments()
    waiting = segments[:-2]
    assert store.compaction_backlog() == (
        len(waiting),
        sum(s.end - s.start for s in waiting),
    )
    compact_inline(store)
    assert store.compaction_backlog()[0] == len(waiting) - 1
    store.close()


# --- the machine, transition by transition --------------------------------------------


def test_a_compaction_from_start_to_commit() -> None:
    m = MemoryMedium()
    store = store_on(m)
    job, builds = _wired(store, slice_bytes=1)
    state = compactor.Compactor.State
    job.step()
    assert (job.state, job.waits_on(), builds.made) == (state.IDLE, None, [])  # nothing to do
    _roll(store)
    start = _compactable(store)
    count = len(_built(store, start).records)
    slices = _spied(store)

    builds.answer = lambda _start: None
    job.step()
    [build] = builds.made
    assert (job.state, build.start, job.waits_on()) == (state.BUILDING, start, build.output)
    job.step()  # not yet
    assert (job.state, job.waits_on(), len(builds.made)) == (state.BUILDING, build.output, 1)
    builds.answer = lambda start: _built(store, start)
    job.step()
    assert (job.state, job.waits_on(), slices) == (state.WRITING, None, [])
    for written in range(1, count + 1):
        job.step()
        assert (job.state, len(slices)) == (state.WRITING, written)
    assert segment_name(start) in m.names()
    job.step()
    assert (job.state, job.waits_on()) == (state.IDLE, None)
    assert compacted_name(start) in m.names()
    assert segment_name(start) not in m.names()
    assert build.killed == 0
    store.close()


def test_the_state_is_read_only() -> None:
    job, _ = _wired(store_on(MemoryMedium()))
    with pytest.raises(AttributeError):
        job.state = compactor.Compactor.State.WRITING  # type: ignore[misc]


def test_a_backlog_is_drained_one_job_at_a_time_without_traffic(tmp_path: Path) -> None:
    # A store opened with many `.seg`, written before a stop: every job's end
    # leads to the next, oldest first.
    store = _disk(tmp_path)
    for t in range(1, 6):
        store.append_batch(batch_at(t))
    store.close()
    store = _disk(tmp_path)
    waiting = [s.start for s in log_of(store).segments()][:-2]
    assert len(waiting) > 1
    job, builds = _wired(store)
    _drain(store, job)
    assert _compacted_fully(tmp_path)
    assert builds.starts == waiting
    store.close()


def test_a_build_that_never_answers_holds_up_no_batch(tmp_path: Path) -> None:
    store = _disk(tmp_path)
    job, builds = _wired(store)
    builds.answer = lambda _start: None
    t = _roll(store)
    for later in range(t, t + 5):
        job.step()
        assert store.append_batch(batch_at(later)).lsns[0] is not None
    assert len(builds.made) == 1  # and no second one beside it
    assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
    store.close()


# --- a build that gives nothing -------------------------------------------------------


def test_a_build_that_fails_is_a_warning_and_is_retried_after_the_delay(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m, now = MemoryMedium(), [1000.0]
    store = store_on(m)
    job, builds = _wired(store, retry_after_s=60, clock=lambda: now[0])
    builds.fails("does not expand to the segment")
    t = _roll(store)
    start = _compactable(store)
    job.step()
    job.step()
    assert (job.state, job.waits_on()) == (compactor.Compactor.State.IDLE, None)
    [warning] = _warnings(caplog)
    assert f"segment {start} " in warning
    assert "failed in its build" in warning
    assert "does not expand to the segment" in warning
    assert "retried in 60" in warning
    assert segment_name(start) in m.names()
    now[0] += 59
    store.append_batch(batch_at(t))
    job.step()
    assert builds.starts == [start]  # not yet, traffic or not
    now[0] += 1
    builds.answer = lambda start: _built(store, start)
    _drain(store, job)
    assert builds.starts[:2] == [start, start]  # the same one again, then the rest
    assert compacted_name(start) in m.names()
    assert len(_warnings(caplog)) == 1
    store.close()


def test_an_idle_store_retries_after_the_delay_without_traffic() -> None:
    m, now = MemoryMedium(), [0.0]
    store = store_on(m)
    job, builds = _wired(store, clock=lambda: now[0])
    builds.fails()
    _roll(store)
    start = _compactable(store)
    before = log_of(store).segments()
    for _ in range(5):  # as the idle loop does, twice a second
        job.step()
    assert builds.starts == [start]
    now[0] = compactor.RETRY_AFTER_S
    builds.answer = lambda start: _built(store, start)
    assert log_of(store).segments() == before  # nothing was written meanwhile
    _drain(store, job)
    assert compacted_name(start) in m.names()
    store.close()


def test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Head-of-line blocking (docs/adr/0040): oldest first, so a segment that
    # never builds blocks every newer one until retention deletes it (with no
    # TTL, for good). Accepted (skipping it would leave a `.seg` among
    # `.col`s), and made visible: one WARNING per retry delay, naming the stuck
    # segment and the backlog behind it, growing as segments roll.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    store = store_on(MemoryMedium())
    now = [0.0]
    job, builds = _wired(store, retry_after_s=60, clock=lambda: now[0])
    builds.fails()
    t = _roll(store)
    stuck = _compactable(store)
    job.step()
    job.step()
    for minute in range(1, 5):
        for _ in range(3):  # three rolls a minute, then the delay is over
            now[0] += 20
            store.append_batch(batch_at(t))
            t += 1
            job.step()
            job.step()
        assert len(_warnings(caplog)) == minute + 1
    warnings = _warnings(caplog)
    assert all(f"segment {stuck} " in w for w in warnings)
    assert set(builds.starts) == {stuck}  # never a newer one
    assert not any(s.compacted for s in log_of(store).segments())
    counts = [re.search(r"(\d+) segments? \(", w) for w in warnings]
    backlog = [int(count[1]) for count in counts if count is not None]
    assert len(backlog) == len(warnings)
    assert backlog == sorted(backlog)
    assert backlog[-1] > backlog[0] >= 1
    count, size = store.compaction_backlog()
    assert f"{count} segments ({size} bytes)" in warnings[-1]
    store.close()


def test_a_build_that_keeps_failing_with_no_delay_is_one_try_a_step() -> None:
    # Never a loop inside a step: a request waits for one try at most.
    store = store_on(MemoryMedium())
    job, builds = _wired(store, retry_after_s=0)
    builds.fails()
    _roll(store)
    for steps in range(1, 101):
        job.step()
        assert len(builds.made) <= (steps + 1) // 2  # a start, then its failure
    store.close()


def test_a_build_that_cannot_start_is_a_warning_and_is_retried(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Starting the child can fail (EAGAIN, ENOMEM, EMFILE): the build never
    # ran, the WAL is untouched, so it is a failed build, not a failed log.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m, now = MemoryMedium(), [0.0]
    store = store_on(m)
    builds = _Builds(store)
    refused: list[int] = []

    def start_build(start: int) -> _Builds.Scripted:
        if not refused:
            refused.append(start)
            raise OSError(errno.EAGAIN, "Resource temporarily unavailable")
        return builds(start)

    job = compactor.Compactor(store, start_build=start_build, clock=lambda: now[0])
    _roll(store)
    start = _compactable(store)
    job.step()
    assert (job.state, job.waits_on()) == (compactor.Compactor.State.IDLE, None)
    [warning] = _warnings(caplog)
    assert f"segment {start} " in warning
    assert "could not start its build" in warning
    assert "Resource temporarily unavailable" in warning
    job.step()
    assert builds.made == []  # the delay holds here too
    now[0] = compactor.RETRY_AFTER_S
    _drain(store, job)
    assert refused == [start]
    assert compacted_name(start) in m.names()
    store.close()


def test_a_build_past_its_timeout_is_killed(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m, now = MemoryMedium(), [1000.0]
    store = store_on(m)
    job, builds = _wired(store, clock=lambda: now[0])
    builds.answer = lambda _start: None
    _roll(store)
    start = _compactable(store)
    job.step()
    now[0] += compactor.TIMEOUT_S - 1
    job.step()
    [build] = builds.made
    assert (job.state, build.killed) == (compactor.Compactor.State.BUILDING, 0)
    now[0] += 1
    job.step()
    assert (job.state, build.killed) == (compactor.Compactor.State.IDLE, 1)
    assert job.waits_on() is None
    [warning] = _warnings(caplog)
    assert f"segment {start} " in warning
    assert "timeout of 600" in warning
    assert segment_name(start) in m.names()
    # The retry is a build of its own, with a timeout of its own.
    now[0] += compactor.RETRY_AFTER_S
    job.step()
    job.step()
    assert builds.starts == [start, start]
    assert (job.state, builds.made[1].killed) == (compactor.Compactor.State.BUILDING, 0)
    store.close()


def test_a_build_that_answered_before_a_late_step_is_taken(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The step that sees the timeout may come late (a long request, a
    # suspended machine) to a build long complete. The answer wins.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    now = [0.0]
    store = store_on(MemoryMedium())
    job, builds = _wired(store, clock=lambda: now[0])
    _roll(store)
    job.step()
    now[0] = 10 * compactor.TIMEOUT_S
    job.step()
    assert job.state is compactor.Compactor.State.WRITING
    assert builds.made[0].killed == 0
    assert _warnings(caplog) == []
    store.close()


@pytest.mark.parametrize("where", ["start", "poll"])
def test_an_error_that_is_no_failed_build_leaves_the_step(
    where: str, caplog: pytest.LogCaptureFixture
) -> None:
    # A bug, not a build that gave nothing: retried once a minute behind a
    # WARNING, it would be hidden. The loop ends the process on it.
    store = store_on(MemoryMedium())
    builds = _Builds(store)

    def broken(_start: int) -> NoReturn:
        raise ZeroDivisionError("a bug")

    builds.answer = broken
    job = compactor.Compactor(store, start_build=broken if where == "start" else builds)
    _roll(store)
    if where == "poll":
        job.step()
    with pytest.raises(ZeroDivisionError):
        job.step()
    assert _warnings(caplog) == []
    store.close()


def test_an_event_the_state_has_no_row_for_is_refused() -> None:
    # A Compactor closed from inside its own build's `poll` is IDLE when the
    # build it no longer has answers: refused, never ignored.
    store = store_on(MemoryMedium())
    job, builds = _wired(store)

    def closes(start: int) -> Built:
        job.close()
        return _built(store, start)

    _roll(store)
    job.step()
    builds.answer = closes
    with pytest.raises(KeyError, match="BUILT"):
        job.step()
    store.close()


def test_a_finished_job_keeps_nothing_of_its_build() -> None:
    # A build is a whole `.col` in memory: held on, it would stay until the next
    # job, which an idle shard may not have for days.
    store = store_on(MemoryMedium())
    job, builds = _wired(store)
    built: list[weakref.ref[Built]] = []

    def answer(start: int) -> Built:
        made = _built(store, start)
        built.append(weakref.ref(made))
        return made

    builds.answer = answer
    _roll(store)
    _drain(store, job)
    assert built
    assert [ref() for ref in built] == [None] * len(built)
    store.close()


# --- slices -------------------------------------------------------------------------


def test_a_step_does_at_most_one_slice() -> None:
    # Whatever is left to write, a step writes one slice or commits, never
    # both and never two: a batch goes between any two of them.
    store = store_on(MemoryMedium())
    t = _roll(store)
    start = _compactable(store)
    count = len(_built(store, start).records)
    assert count > 1
    slices = _spied(store)
    commits: list[int] = []
    compaction_commit = store.compaction_commit

    def commit(start: int, physical_hash: bytes) -> bool:
        commits.append(start)
        return compaction_commit(start, physical_hash)

    vars(store)["compaction_commit"] = commit
    job, _ = _wired(store, slice_bytes=1)
    while not commits:
        before = len(slices)
        job.step()
        assert len(slices) - before + len(commits) <= 1
        assert store.append_batch(batch_at(t)).lsns[0] is not None
        t += 1
        assert t < STEP_LIMIT, "the job never finished"
    assert [(s, len(sizes)) for s, sizes in slices] == [(start, 1)] * count
    store.close()


@pytest.mark.parametrize("slice_bytes", [1, 2 * (HEADER_SIZE + 64), None])
def test_a_slice_holds_what_fits_in_slice_bytes_and_at_least_one_record(
    slice_bytes: int | None,
) -> None:
    store = store_on(MemoryMedium())
    _roll(store)
    start = _compactable(store)
    expected = [HEADER_SIZE + len(p) for _, p in _built(store, start).records]
    written = _spied(store)
    job, _ = _wired(store, **({} if slice_bytes is None else {"slice_bytes": slice_bytes}))
    _drain(store, job)
    slices = [sizes for of, sizes in written if of == start]
    assert [size for sizes in slices for size in sizes] == expected  # every record, in order
    if slice_bytes is None:
        assert len(slices) == 1  # a small `.col`, one gap's worth
    else:
        for i, sizes in enumerate(slices):
            assert len(sizes) == 1 or sum(sizes) <= slice_bytes
            if i + 1 < len(slices):  # full: the next record would not have fit
                assert sum(sizes) + slices[i + 1][0] > slice_bytes
    store.close()


def test_a_slice_may_be_slice_bytes_to_the_byte() -> None:
    store = store_on(MemoryMedium())
    _roll(store)
    sizes = [HEADER_SIZE + len(p) for _, p in _built(store, _compactable(store)).records]
    assert len(sizes) > 2
    written = _spied(store)
    job, _ = _wired(store, slice_bytes=sum(sizes[:2]))
    _steps_until(job, lambda: written, "the first slice")
    assert written[0][1] == sizes[:2]
    store.close()


# --- cancellation by retention ------------------------------------------------------


@pytest.mark.parametrize("step", ["begin", "write", "commit"])
def test_retention_cancels_a_job_with_a_warning(
    caplog: pytest.LogCaptureFixture, step: str
) -> None:
    # Retention wins (the store answers False at whichever step comes next);
    # the Compactor logs it, drops the job, and the next segment is
    # compacted all the same, with no delay.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m, clock = MemoryMedium(), Clock(0)
    store = store_on(m, clock=clock, retention=Retention(ttl_ms=10))
    slices = _spied(store)
    job, builds = _wired(store, slice_bytes=1, retry_after_s=3600)
    _roll(store)
    start = _compactable(store)
    count = len(_built(store, start).records)
    answer = _built(store, start)
    builds.answer = lambda _start: answer  # built before the segment went
    job.step()
    if step != "begin":
        written = {"write": 1, "commit": count}[step]
        _steps_until(job, lambda: len(slices) == written, f"{written} slices")
    clock.now = 100  # every sample so far is past the TTL
    store.append_batch(batch_at(100))
    assert start not in [s.start for s in log_of(store).segments()]
    job.step()
    assert job.state is compactor.Compactor.State.IDLE
    [warning] = _warnings(caplog)
    assert f"segment {start} " in warning
    assert "cancelled" in warning
    assert "the segment is gone" in warning
    assert {
        "begin": "no longer compactable",
        "write": "retention deleted its segment",
        "commit": "at its commit",
    }[step] in warning
    assert compacted_name(start) not in m.names()
    assert not store.compaction_write(start, [])  # no job left open
    builds.answer = lambda start: _built(store, start)
    for t in range(101, 105):
        store.append_batch(batch_at(t))
    _drain(store, job)
    assert any(s.compacted for s in log_of(store).segments())
    store.close()


def test_a_failed_build_whose_segment_retention_deleted_does_not_delay_the_next(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Found by the LazyFS run (2 s TTL): a child's start took longer than its
    # segment lived, its build found the file gone, and the retry delay then
    # held back every other segment for a minute. The delay is for the
    # segment that failed; another one starts at once.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    clock = Clock(0)
    store = store_on(MemoryMedium(), clock=clock, retention=Retention(ttl_ms=98))
    job, builds = _wired(store, retry_after_s=3600)
    builds.fails("No such file or directory")
    t = 1
    while store.compactable() is None:
        clock.now = t
        store.append_batch(batch_at(t))
        t += 1
        assert t < 20, "no segment became compactable"
    first = _compactable(store)
    job.step()
    clock.now = 100  # cutoff 2: only the oldest segment (t=1) goes
    store.append_batch(batch_at(100))
    assert first not in [s.start for s in log_of(store).segments()]
    job.step()
    [warning] = _warnings(caplog)
    assert f"segment {first} " in warning
    assert "the segment is gone" in warning
    builds.answer = lambda start: _built(store, start)
    _drain(store, job)
    assert any(s.compacted for s in log_of(store).segments())
    store.close()


def test_a_commit_whose_hash_is_not_the_builders_is_given_up(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # What the builder sent is not what was written: the store aborts the
    # job (the `.col` deleted, the `.seg` kept); the Compactor logs it, and
    # the delay holds, as the segment is still there to fail again.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m = MemoryMedium()
    store = store_on(m)
    job, builds = _wired(store, retry_after_s=3600)
    builds.answer = lambda start: Built(_built(store, start).records, b"\x00" * 32)
    _roll(store)
    start = _compactable(store)
    _steps_until(job, lambda: _warnings(caplog), "the refused commit")
    [warning] = _warnings(caplog)
    assert "cancelled at its commit" in warning
    assert "stays WAL" in warning
    assert job.state is compactor.Compactor.State.IDLE
    assert not [n for n in m.names() if n.endswith(".col")]
    job.step()
    assert builds.starts == [start]
    store.close()


# --- a crash after each step ----------------------------------------------------------


def test_a_crash_after_any_step_of_a_compaction_loses_nothing(tmp_path: Path) -> None:
    # The directory as each step left it, recovered as the next start would:
    # every sample written is there, `verify` accepts the log, and what was
    # not compacted yet still can be. A slice holds one record, so there are as many
    # places to stop as a `.col` has records. A crash inside a step is
    # tests/test_compaction_crashes.py's sweep.
    batches = [batch_at(t) for t in range(1, 7)]
    written = [sample for batch in batches for sample in batch]

    def samples(data: Path) -> list[tuple[dict[str, str], int, float]]:
        labels: dict[SeriesId, dict[str, str]] = {}
        found = []
        for recorded in disk_events(data):
            match recorded.event:
                case SeriesDefined(series_id, defined):
                    labels[series_id] = dict(defined.pairs)
                case SampleAppended(series_id, sample):
                    found.append((labels[series_id], sample.timestamp, sample.value))
                case _:
                    pass
        return found

    store = _disk(tmp_path)
    for batch in batches:
        store.append_batch(batch)
    job, _ = _wired(store, slice_bytes=1)
    copies: list[Path] = []
    both_forms = 0  # copies with a `.col` begun beside its `.seg`

    def compacted_to_the_end() -> bool:
        nonlocal both_forms
        copies.append(tmp_path / f"crash-{len(copies)}")
        shutil.copytree(_data(tmp_path), _data(copies[-1]))
        names = _wal(copies[-1])
        both_forms += len({Path(name).stem for name in names}) < len(names)
        return job.state.name == "IDLE" and store.compactable() is None

    _steps_until(job, compacted_to_the_end, "the backlog compacted")
    store.close()
    assert both_forms > 2
    for copy in copies:
        _disk(copy).close()
        with DiskMedium(_data(copy), base_of, read_only=True) as medium:
            verify_log(medium)
        assert samples(_data(copy)) == written, copy.name
        again = _disk(copy)
        _drain(again, _wired(again)[0])
        again.close()
        assert _compacted_fully(copy), copy.name
        assert samples(_data(copy)) == written, copy.name


# --- the machine against a model of its table ------------------------------------------


# Either side of the retry delay and of the timeout. Uneven, so that no sum of
# them is exactly either: whether the limit itself is over is left open.
_SECONDS = st.sampled_from([1.01, 59.07, 61.003, 601.0003])


class CompactorFollowsItsTable(RuleBasedStateMachine):
    """A Compactor on a real store, and the table of this module's docstring as a
    model: after each step, the state, the warnings and what was started or
    written are the model's.

    The model asks the store two things, both pinned in
    tests/test_compaction_store.py: which segment is compactable, and which
    segments retention has kept.
    """

    TIMEOUT, RETRY = 600.0, 60.0

    def __init__(self) -> None:
        super().__init__()
        self.medium = MemoryMedium()
        self.clock = Clock(0)
        self.store = store_on(self.medium, clock=self.clock, retention=Retention(ttl_ms=50))
        self.slices = _spied(self.store)
        self.now = 0.0
        self.job, self.builds = _wired(self.store, slice_bytes=1, clock=lambda: self.now)
        self.builds.answer = lambda _start: None
        self.warnings: list[str] = []
        self.handler = logging.Handler()
        vars(self.handler)["emit"] = lambda record: self.warnings.append(record.getMessage())
        logging.getLogger(_COMPACTOR).addHandler(self.handler)
        # The model.
        self.state = "IDLE"
        self.start = -1
        self.began = 0.0
        self.records = 0
        self.outcome: str | None = None  # what the build in flight will say
        self.failed: tuple[int, float] | None = None  # a segment, and when it may be retried
        self.expected_warnings = 0
        self.expected_starts: list[int] = []
        self.expected_slices = 0

    @rule()
    def batch(self) -> None:
        self.clock.now += 1
        self.store.append_batch(batch_at(self.clock.now))

    @rule()
    def retention_deletes(self) -> None:
        self.clock.now += 100
        self.store.append_batch(batch_at(self.clock.now))

    @rule(seconds=_SECONDS)
    def time_passes(self, seconds: float) -> None:
        self.now += seconds

    @rule(outcome=st.sampled_from(["complete", "complete", "failed", "wrong hash"]))
    def the_build_answers(self, outcome: str) -> None:
        if self.state != "BUILDING" or self.outcome is not None or not self._kept():
            return
        self.outcome = outcome
        if outcome == "failed":
            self.builds.fails()
            return
        built = _built(self.store, self.start)
        self.records = len(built.records)
        if outcome == "wrong hash":
            built = Built(built.records, b"\x00" * 32)
        self.builds.answer = lambda _start: built

    @rule()
    def step(self) -> None:
        was = self.state
        self._model()
        self.job.step()
        event(f"{was} -> {self.state}")

    @rule()
    def close(self) -> None:
        # A `.col` closed half written stays open in the store, which gives no
        # segment to compact until retention deletes that one.
        killed = sum(build.killed for build in self.builds.made)
        self.job.close()
        event(f"{self.state} closed")
        killed = sum(build.killed for build in self.builds.made) - killed
        assert killed == (self.state == "BUILDING")
        self.state = "IDLE"

    @rule()
    def many_steps(self) -> None:
        for _ in range(8):
            self.step()

    def _kept(self) -> bool:
        return self.start in [s.start for s in log_of(self.store).segments()]

    def _model(self) -> None:
        def given_up() -> None:
            self.state = "IDLE"
            self.expected_warnings += 1
            self.failed = (self.start, self.now + self.RETRY) if self._kept() else None

        match self.state:
            case "IDLE":
                start = self.store.compactable()
                if start is None or (
                    self.failed is not None
                    and self.failed[0] == start
                    and self.now < self.failed[1]
                ):
                    return
                self.state, self.start, self.began = "BUILDING", start, self.now
                self.outcome = None
                self.builds.answer = lambda _start: None
                self.expected_starts.append(start)
            case "BUILDING" if self.outcome is None:
                if self.now - self.began > self.TIMEOUT:
                    given_up()
            case "BUILDING":
                if self.outcome == "failed" or not self._kept():
                    given_up()
                else:
                    self.state = "WRITING"
            case "WRITING":
                if not self._kept() or (self.records == 0 and self.outcome == "wrong hash"):
                    given_up()
                elif self.records == 0:
                    self.state = "IDLE"
                else:
                    self.records -= 1
                    self.expected_slices += 1
            case _:
                raise AssertionError(self.state)

    @invariant()
    def the_compactor_is_where_the_table_says(self) -> None:
        assert self.job.state.name == self.state
        assert (self.job.waits_on() is not None) == (self.state == "BUILDING")
        assert self.builds.starts == self.expected_starts
        assert len(self.slices) == self.expected_slices
        assert len(self.warnings) == self.expected_warnings, self.warnings

    @override
    def teardown(self) -> None:
        logging.getLogger(_COMPACTOR).removeHandler(self.handler)
        self.job.close()
        self.store.close()


test_the_compactor_follows_its_table = CompactorFollowsItsTable.TestCase
# As many as make a close while WRITING, the rarest move, sure to come up:
# measured in 1.7% to 3.1% of the examples over three seeds, none in one of
# them with 100 examples. 500 take about 2 s.
test_the_compactor_follows_its_table.settings = settings(
    max_examples=500, stateful_step_count=40, deadline=None
)


# --- closing --------------------------------------------------------------------------


def test_close_kills_a_build_in_flight() -> None:
    store = store_on(MemoryMedium())
    job, builds = _wired(store)
    builds.answer = lambda _start: None
    _roll(store)
    job.step()
    job.close()
    assert [build.killed for build in builds.made] == [1]
    assert job.state.name == "IDLE"
    assert job.waits_on() is None
    job.close()  # twice is once
    assert [build.killed for build in builds.made] == [1]
    store.close()


@pytest.mark.parametrize("state", ["IDLE", "WRITING"])
def test_close_with_no_build_in_flight_kills_nothing(
    caplog: pytest.LogCaptureFixture, state: str
) -> None:
    caplog.set_level(logging.WARNING, _COMPACTOR)
    store = store_on(MemoryMedium())
    job, builds = _wired(store, slice_bytes=1)
    _roll(store)
    if state == "IDLE":
        _drain(store, job)
    else:
        job.step()
        job.step()
    assert job.state.name == state
    assert len(builds.made) >= 1
    job.close()
    assert not any(build.killed for build in builds.made)
    assert job.state.name == "IDLE"
    assert _warnings(caplog) == []
    store.close()


# --- the real child ----------------------------------------------------------------------


def _segment(tmp_path: Path, *, series: int | None = None) -> tuple[str, bytes, int]:
    """A closed segment a real store wrote: its path, its log's id and its start.
    `series`: that many a batch, with values that do not compress."""
    noise = random.Random(7)
    store = _disk(tmp_path)
    try:
        for t in range(1, 20):
            if (start := store.compactable()) is not None:
                return str(_data(tmp_path) / segment_name(start)), store.log_id, start
            store.append_batch(
                batch_at(t)
                if series is None
                else [({"__name__": "m", "i": str(i)}, t, noise.random()) for i in range(series)]
            )
        raise AssertionError("no segment became compactable")
    finally:
        store.close()


def _polled(build: compactor.Build) -> Built:
    """What the build gives in the end, polled when it has something to say."""
    box: list[Built] = []

    def answered() -> bool:
        _ready(build)
        if (built := build.poll()) is not None:
            box.append(built)
        return bool(box)

    _until(answered, "the build")
    return box[0]


def _child_that(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str) -> None:
    """From now on a build's child is this shell script, not the builder: the
    command names its interpreter by `sys.executable`."""
    fake = tmp_path / "child"
    fake.write_text(f"#!/bin/sh\n{script}\n")
    fake.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(fake))


def test_a_child_builds_more_than_a_pipe_holds_and_leaves_nothing(tmp_path: Path) -> None:
    segment = _segment(tmp_path, series=6000)
    expected = build_from_path(*segment)
    assert len(encode(expected)) > 2 * PIPE_BUFFER
    descriptors = os.listdir("/proc/self/fd")
    assert _polled(compactor.child_build(*segment)) == expected
    assert _no_children()
    assert os.listdir("/proc/self/fd") == descriptors


def test_a_poll_never_blocks_and_a_kill_leaves_nothing(tmp_path: Path) -> None:
    # The child waits in its build for ever: its segment is a FIFO nobody writes.
    fifo = str(tmp_path / "held.seg")
    os.mkfifo(fifo)
    descriptors = os.listdir("/proc/self/fd")
    build = compactor.child_build(fifo, LOG, 0)
    try:
        for _ in range(3):
            assert in_background(build.poll).result(WAIT) is None
    finally:
        in_background(build.kill).result(WAIT)
    assert _no_children()
    assert os.listdir("/proc/self/fd") == descriptors


def test_a_child_that_ended_its_output_but_not_itself_blocks_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its exit status decides whether the output counts, so there is no answer
    # yet; waiting for it in `poll` would hold up every request. It ignores
    # SIGTERM, too: only a SIGKILL surely ends a child that is stuck.
    held = tmp_path / "held"
    os.mkfifo(held)
    _child_that(tmp_path, monkeypatch, f"trap '' TERM\nexec 1>&-\nread line < '{held}'")
    build = compactor.child_build("unused", LOG, 0)
    try:
        _ready(build)
        for _ in range(3):
            assert in_background(build.poll).result(WAIT) is None
    finally:
        in_background(build.kill).result(WAIT)
    assert _no_children()


@pytest.mark.parametrize(
    "end",
    ["printf 'not a frame'", "exit 0", "cat {frame}; exit 1", "cat {frame}; kill -9 $$"],
    ids=["a bad frame", "no output", "a whole frame, exit 1", "a whole frame, killed"],
)
def test_a_child_that_ends_badly_is_a_failed_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, end: str
) -> None:
    # The exit status before the bytes: with its standard error closed, a
    # failing child's error line lands on its standard output. The whole
    # frame of the last two would decode.
    segment = _segment(tmp_path)
    frame = tmp_path / "frame"
    frame.write_bytes(encode(build_from_path(*segment)))
    _child_that(tmp_path, monkeypatch, end.format(frame=frame))
    descriptors = os.listdir("/proc/self/fd")
    build = compactor.child_build(*segment)
    with pytest.raises(compactor.BuildFailed):
        _polled(build)
    assert _no_children()
    assert os.listdir("/proc/self/fd") == descriptors


def _given_up(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> str:
    """The one WARNING of a real child's build that gave nothing; the segment stays."""
    caplog.set_level(logging.WARNING, _COMPACTOR)
    store = _disk(tmp_path)
    _roll(store)
    start = _compactable(store)
    job = compactor.disk_compactor(store, _data(tmp_path))

    def step() -> bool:
        job.step()
        return bool(_warnings(caplog))

    try:
        _until(step, "the warning")
        [warning] = _warnings(caplog)
        assert f"segment {start} " in warning
        assert job.state is compactor.Compactor.State.IDLE
    finally:
        job.close()  # a child that hangs is not left to the next test
    assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
    store.close()
    return warning


def test_a_child_with_a_bad_frame_is_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _child_that(tmp_path, monkeypatch, "printf 'not a frame'")
    assert "failed in its build" in _given_up(tmp_path, caplog)


def test_the_warning_of_a_failed_child_says_its_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Whatever bytes it wrote: a name on Linux need not be UTF-8.
    _child_that(tmp_path, monkeypatch, "printf 'no \\377.seg\\n' >&2\nexit 3")
    assert "exited with 3: no \ufffd.seg)" in _given_up(tmp_path, caplog)


@pytest.mark.parametrize("written", [":", "printf '\\n \\n\\n'"], ids=["nothing", "blank lines"])
def test_a_failed_child_that_gives_no_reason_is_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, written: str
) -> None:
    _child_that(tmp_path, monkeypatch, f"{written} >&2\nexit 3")
    warning = _given_up(tmp_path, caplog)
    assert "exited with 3" in warning
    assert "\n" not in warning


@pytest.mark.parametrize(
    ("written", "reason"),
    [
        pytest.param(
            "yes 'import noise' | head -c 200000; echo; echo the reason", "the reason", id="noise"
        ),
        pytest.param("yes | tr -d '\\n' | head -c 200000", "yyy", id="one long line"),
        pytest.param(
            """printf 'Traceback (most recent call last):\\n  File "x.py", line 1\\n'
            printf 'OSError: the reason\\n \\n\\n'""",
            "exited with 1: OSError: the reason)",
            id="traceback",
        ),
        pytest.param(
            "echo the start; yes | tr -d '\\n' | head -c 2000; echo the end",
            "yyythe end)",
            id="long",
        ),
        # A line drawn over by the next one is a line of its own.
        pytest.param(
            "printf 'progress\\rthe reason\\n'", "exited with 1: the reason)", id="carriage return"
        ),
        # An error that names a long path is one line of this length, quoted whole.
        pytest.param("printf 'noise%0200000d\\nno %0300d.seg' 0 7", f"no {7:0300}.seg", id="path"),
    ],
)
def test_the_warning_of_a_failed_child_is_the_last_line_it_wrote(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    written: str,
    reason: str,
) -> None:
    # An interpreter told to be verbose (PYTHONVERBOSE, -X importtime) writes
    # more than a pipe holds before the build starts. A child blocked on a full
    # pipe would end only at its timeout, ten minutes, with its reason lost.
    # The build's own line comes last, and so does a traceback's: that line is
    # the reason, and the WARNING stays one line.
    _child_that(tmp_path, monkeypatch, f"{{ {written}; }} >&2\nexit 1")
    warning = _given_up(tmp_path, caplog)
    assert "exited with 1: " in warning
    assert reason in warning
    assert "\n" not in warning
    assert "\r" not in warning
    assert len(warning) < WARNING_LIMIT


def test_what_a_child_says_after_its_output_ended_is_its_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its standard output ends first here, and its reason comes later: standard
    # error is whole only once the child ended.
    held = tmp_path / "held"
    os.mkfifo(held)
    _child_that(
        tmp_path, monkeypatch, f"exec 1>&-\nread line < '{held}'\necho the reason >&2\nexit 1"
    )
    build = compactor.child_build("unused", LOG, 0)
    _ready(build)
    assert build.poll() is None
    held.write_text("go\n")
    with pytest.raises(compactor.BuildFailed, match="exited with 1: the reason"):
        _polled(build)
    assert _no_children()


def test_a_child_that_writes_errors_and_a_whole_frame_is_a_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A verbose interpreter's build is as good as a quiet one's: the exit
    # status says whether it failed, not what is on its standard error.
    segment = _segment(tmp_path)
    monkeypatch.setenv("PYTHONVERBOSE", "1")
    descriptors = os.listdir("/proc/self/fd")
    assert _polled(compactor.child_build(*segment)) == build_from_path(*segment)
    assert _no_children()
    assert os.listdir("/proc/self/fd") == descriptors


def test_a_child_that_cannot_start_is_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(sys, "executable", str(tmp_path / "missing"))
    descriptors = os.listdir("/proc/self/fd")
    assert "could not start its build" in _given_up(tmp_path, caplog)
    assert os.listdir("/proc/self/fd") == descriptors


def test_a_real_build_past_its_timeout_is_killed(tmp_path: Path) -> None:
    fifo = str(tmp_path / "held.seg")
    os.mkfifo(fifo)
    now = [0.0]
    store = store_on(MemoryMedium())
    job = compactor.Compactor(
        store,
        start_build=lambda start: compactor.child_build(fifo, store.log_id, start),
        clock=lambda: now[0],
    )
    _roll(store)
    job.step()
    job.step()
    assert job.state.name == "BUILDING"
    now[0] = compactor.TIMEOUT_S + 1
    job.step()
    assert job.state.name == "IDLE"
    assert _no_children()
    store.close()


# --- serve, and the real child ----------------------------------------------------------


def test_disk_compactor_reads_the_segment_files_of_its_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `ingest`'s composition: the path a start maps to is the file the
    # DiskMedium wrote, absolute (the child need not share our cwd), and a
    # real child builds the `.col` from it. The directory is given relative to
    # a cwd that is left before the job starts its child there: a path that
    # stayed relative, or was made absolute later, names no file. PYTHONPATH:
    # the child finds gregoreo from there, where an installed one would.
    monkeypatch.setenv("PYTHONPATH", str(ROOT))
    store = _disk(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(tmp_path)
    job = compactor.disk_compactor(store, _data(tmp_path).name)
    monkeypatch.chdir(elsewhere)
    _roll(store)
    _step_as_served(store, job)
    assert _compacted_fully(tmp_path)
    assert any(n.endswith(".col") for n in _wal(tmp_path))
    job.close()
    store.close()


def test_a_build_larger_than_the_pipe_completes_while_frames_are_served(tmp_path: Path) -> None:
    # Through the port, with the real child: its output, more than a pipe holds,
    # is read as it comes, between frames.
    path, log_id, start = _segment(tmp_path, series=6000)
    assert len(encode(build_from_path(path, log_id, start))) > 2 * PIPE_BUFFER
    store = _disk(tmp_path)
    job = compactor.disk_compactor(store, _data(tmp_path))
    closes: list[bool] = []
    close = job.close

    def closing() -> None:
        closes.append(True)
        close()

    vars(job)["close"] = closing
    col = compacted_name(start).removeprefix("wal/")
    served = 0
    with serving_port(store, compactor=job) as serving:
        client = serving.client()

        def compacted_after_a_frame() -> bool:
            nonlocal served
            served += 1
            during = labelled(1000 + served, "during", value=served)
            assert client.report(during).refused == ()
            names = _wal(tmp_path)
            return col in names and Path(path).name not in names

        _until(compacted_after_a_frame, "the .col")
        assert closes == []
    assert closes == [True]  # serve closed it as it returned
    assert _no_children()


# --- the time-lapse, through the Compactor ----------------------------------------------------


class _CompactorLapse(TimeLapse):
    """TimeLapse with its subject compacted by a Compactor, step by step, the twin
    still inline (compact_inline), segment for segment."""

    compactions = 0
    # Whether retention ever deleted a segment: the oldest retained one no
    # longer the first (at LSN 0), seen after every roll's retention.
    retained_deleted = False

    @override
    def _open(self) -> None:
        super()._open()
        # The default delay on a clock that stands still: a failed build would
        # never be retried, and the drain below would say so. None is expected.
        self.job, _ = _wired(self.stores[0], clock=lambda: 0.0)

    @override
    def _compact(self) -> None:
        subject, twin = self.stores
        _drain(subject, self.job)
        starts = [s.start for s in log_of(subject).segments()]
        assert not any(subject.compaction_write(start, []) for start in starts)
        while (start := twin.compactable()) is not None:
            assert compact_inline(twin, start) == start
            self.compactions += 1
        self.retained_deleted |= log_of(twin).segments()[0].start > 0


def test_time_lapse_through_the_compactor() -> None:
    # test_compaction_store.py's drawn time-lapse (eight hours, a TTL of two,
    # 16 KiB segments, drops, restarts, a check added, a disk limit when
    # drawn), every checkpoint and final assertion, with the subject's
    # compactions stepped by a Compactor. Drawn rather than a fixed day: with
    # a TTL of a day, a one-day script reaches no retention, and the drawn
    # script reaches retention, forced deletions and resends in a few
    # simulated hours. The fixed two days and the week run below, under
    # -m timelapse. Scripted builds, made in this process, so the run is
    # deterministic; the real child is the tests above.
    #
    # And it must reach what it is for: a run that never compacted through
    # the Compactor, or never deleted a segment, would pass while testing
    # neither. Asserted over the run, not per example: a drawn script may
    # scrape nothing, or so little that retention deletes each segment
    # before a newer one makes it compactable. Measured over 100 seeded runs
    # of 15 examples: 695 of 1500 examples compacted (46%), 1290 deleted
    # (86%), so a run reaches neither by luck alone with a small but real
    # chance (about 0.54^15 if the examples were independent), and the fast
    # gate once failed on "no example compacted". So one example is pinned:
    # all six hosts every hour, no gap, no drop, a check added at hour 1, no
    # disk limit; it compacts 19 times and deletes, on every run (Hypothesis
    # runs explicit examples before the drawn ones). Options were a floor on
    # what each hour scrapes (every example then reaches both, but the
    # drawing no longer reaches the idle and near-idle shards), more
    # examples (rarer, never gone, and slower) or this.
    reached: list[tuple[int, bool]] = []

    @given(hours=hours_drawn(), limit=LIMITS, debounces=DEBOUNCES)
    @example(
        hours=[Hour(tuple(range(6)), add_check=i == 1) for i in range(8)],
        limit=None,
        debounces=HOT_DEBOUNCES,
    )
    @settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
    def run(hours: list[Hour], limit: int | None, debounces: tuple[Debounce, Debounce]) -> None:
        lapse = drawn(hours, limit, _CompactorLapse, debounces)
        assert isinstance(lapse, _CompactorLapse)
        reached.append((lapse.compactions, lapse.retained_deleted))
        event("compacted" if lapse.compactions else "compacted nothing")
        event("retention deleted" if lapse.retained_deleted else "retention deleted nothing")

    run()
    assert any(compactions for compactions, _ in reached), "no example compacted"
    assert any(deleted for _, deleted in reached), "no example's retention deleted a segment"


@pytest.mark.timelapse
def test_time_lapse_through_the_compactor_fixed() -> None:
    lapse = time_lapse(2, 12, _CompactorLapse)
    assert isinstance(lapse, _CompactorLapse)
    assert lapse.compactions > 20


@pytest.mark.timelapse
def test_time_lapse_through_the_compactor_long() -> None:
    lapse = time_lapse(7, 36, _CompactorLapse)
    assert isinstance(lapse, _CompactorLapse)
    assert lapse.compactions > 100


# --- the real child, in a real process ---------------------------------------------------


@pytest.mark.process
def test_serve_writes_col_files(tmp_path: Path, gateway: Gateway) -> None:
    # `python -m gregoreo ingest` with tiny segments: `.col` files appear
    # (the real child builds them, by path) while batches flow.
    from tests.given_checks import give
    from tests.kill_rule import CHECK, write_config

    config = tmp_path / "config"
    write_config(config)
    data = tmp_path / "data"
    data.mkdir()
    give(config, data, CHECK)
    process = IngestProcess(config, data, gateway.path)
    try:
        n = timestamp = 0

        def compacted_any() -> bool:
            nonlocal n, timestamp
            n += 1
            # Later than the last by construction: two requests can fall in one
            # millisecond, and the second would be refused. Near the time now
            # all the same, since the config's TTL is two seconds.
            timestamp = max(int(time.time() * 1000), timestamp + 1)
            batch = [series({"__name__": "load", "host": "h"}, timestamp, n)]
            assert gateway.write(batch) == 204
            return any(name.endswith(".col") for name in os.listdir(data / "wal"))

        _until(compacted_any, "a .col")
    finally:
        assert process.terminate() == 0, "".join(process.lines)
