"""The Compactor: a closed segment built in a child, written by the writer between batches.

docs/adr/0040, "Who builds, who writes, who commits", with the work reaching
the writer as posted items, never a timer. The store's steps (begin, write,
commit) are tests/test_compaction_store.py's; here the Compactor drives them: a
build in an executor (a spawn process in `ingest`; here mostly a
`BlockingExecutor` or a thread, for builds that don't pickle), then one posted writer item per step.

What is pinned:
- an idle tenant finishes a compaction with no further batch;
- a build that blocks, fails, or hangs never stalls the writer and is never
  fail-stop: a WARNING, the segment stays WAL, and it is tried again;
- slices of the `.col` are written between batches, never as one block;
- `build_from_path` reads a closed segment by path, strictly, and writes
  nothing;
- the time-lapse of tests/test_compaction_store.py, driven through a real
  Writer and Compactor, keeps the same invariants at every checkpoint.

No test waits by sleeping: gates (events) hold a build where a test needs
it, and conditions are polled with a deadline only reached on failure
(docs/gotchas.md, "A sleep is a lower bound, never a margin").
"""

import functools
import itertools
import logging
import multiprocessing
import os
import re
import signal
import socketserver
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import Executor, Future, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from http.server import HTTPServer
from pathlib import Path
from typing import Any, override

import pytest
from hypothesis import HealthCheck, event, example, given, settings

from gregoreo.facts.domain.checks import Debounce
from gregoreo.facts.domain.events import CompactionFailed
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import SeriesId
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.compacted import Built, build_from_path
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure.compactor import (
    RETRY_AFTER_S,
    SLICE_BYTES,
    TIMEOUT_S,
    Compactor,
    disk_compactor,
    spawn_pool,
)
from gregoreo.ingest.infrastructure.writer import Post, Writer
from tests import builds
from tests.ingest_process import ROOT, write
from tests.stores import (
    compact_inline,
    log_of,
    medium_of,
    open_disk_store,
    read_segment,
    with_log,
)
from tests.test_broad_handlers import Dies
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
from tests.test_writer import post_body, serving_store

WAIT = 10  # seconds: only ever reached when a test is already failing
_COMPACTOR = "gregoreo.ingest.infrastructure.compactor"


class BlockingExecutor(Executor):
    """Runs a build at once: `submit` returns when it is done.

    What makes a test deterministic: the callback the Compactor then gives the
    future (which posts to the writer) runs in that call, on the writer's
    thread, so the writer's queue holds exactly what the test expects.
    `shut` says whether the Compactor discarded it.
    """

    def __init__(self) -> None:
        self.shut = False

    @override
    def submit[**P, T](self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Future[T]:
        with _threads() as pool:  # left when the build has returned or raised
            return pool.submit(fn, *args, **kwargs)

    @override
    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        self.shut = True


def _threads() -> ThreadPoolExecutor:
    return ThreadPoolExecutor(1, thread_name_prefix="test-build")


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


def _wired(
    store: TimeSeriesStore,
    path_of: Callable[[int], str],
    *,
    writer_options: dict[str, Any] | None = None,
    **options: Any,
) -> tuple[Writer, Compactor]:
    """A Writer whose `after_batch` starts the Compactor's jobs, as `ingest` wires them.

    `path_of`: a start to the path the build reads (`segment_path`). The
    defaults here are the deterministic ones: a `BlockingExecutor`; a test
    that wants the spawn pool or threads passes `executor_factory`."""
    options.setdefault("executor_factory", BlockingExecutor)
    writer_options = {"on_fatal": lambda: None, **(writer_options or {})}
    compactor: list[Compactor] = []
    writer = Writer(store, after_batch=lambda: compactor[0].maybe_start(), **writer_options)
    compactor.append(
        Compactor(store, writer.post, segment_path=path_of, log_id=store.log_id, **options)
    )
    return writer, compactor[0]


def _on_disk(tmp_path: Path) -> Callable[[int], str]:
    return lambda start: str(_data(tmp_path) / segment_name(start))


# The most items a test's pump takes before it calls the writer busy for good:
# a compactor that reposts a failing job at once (no retry delay) keeps the
# queue full forever, and an unbounded pump would hang instead of failing.
# Far above any test's own count.
PUMP_LIMIT = 10_000


def _pump(writer: Writer) -> None:
    for _ in range(PUMP_LIMIT):
        if not writer.pump_once():
            return
    raise AssertionError(f"the writer was still busy after {PUMP_LIMIT} items")


def _roll(writer: Writer, store: TimeSeriesStore, first: int = 1) -> int:
    """Batches until a segment is compactable; the next time."""
    t = first
    while store.compactable() is None:
        writer.submit(batch_at(t))
        assert writer.pump_once()
        t += 1
        assert t < first + 20, "no segment became compactable"
    return t


def _until(condition: Callable[[], object], what: str) -> None:
    deadline = time.monotonic() + WAIT
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.01)


def _started(store: TimeSeriesStore) -> int:
    """The segment whose build a trigger has just started: still the store's
    compactable one, as the job is opened only once the build answered."""
    start = store.compactable()
    assert start is not None
    return start


def _pump_until(writer: Writer, condition: Callable[[], object], what: str) -> None:
    """Pump what reaches the writer's queue (from a timer or a pool's thread)
    until `condition` holds."""
    deadline = time.monotonic() + WAIT
    pumped = 0
    while not condition():
        if writer.pump_once():
            pumped += 1
            assert pumped < PUMP_LIMIT, f"the writer was still busy waiting for {what}"
        else:
            assert time.monotonic() < deadline, f"timed out waiting for {what}"
            time.sleep(0.01)


def _gated(
    gate: threading.Event, entered: threading.Event | None = None
) -> Callable[[str, bytes, int], Built]:
    def build(path: str, log_id: bytes, start: int) -> Built:
        if entered is not None:
            entered.set()
        assert gate.wait(WAIT), "the test never opened the gate"
        return build_from_path(path, log_id, start)

    return build


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == _COMPACTOR and r.levelno == logging.WARNING
    ]


# --- the values ------------------------------------------------------------------


def test_the_defaults() -> None:
    # The values compactor.py argues for: ten minutes for a build, a minute before a
    # retry, 256 KiB of `.col` per gap between batches.
    assert (TIMEOUT_S, RETRY_AFTER_S, SLICE_BYTES) == (600.0, 60.0, 256 << 10)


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


# --- the trigger, and an idle tenant ------------------------------------------------


def test_idle_tenant_finishes_compaction(tmp_path: Path) -> None:
    # A tenant that stops writing still gets its backlog
    # compacted. Every build is held until after the last batch was
    # answered, so whatever is compacted is compacted by posted items alone.
    gate = threading.Event()
    store = _disk(tmp_path)
    writer, compactor = _wired(
        store, _on_disk(tmp_path), build=_gated(gate), executor_factory=_threads
    )
    writer.start()
    try:
        for t in range(1, 6):
            writer.submit(batch_at(t)).result(WAIT)
        assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
        gate.set()  # from here on, no more submit
        _until(lambda: _compacted_fully(tmp_path), "the backlog compacted")
    finally:
        gate.set()
        writer.stop()
        compactor.close()


def test_a_store_opened_with_a_backlog_drains_it_without_traffic(tmp_path: Path) -> None:
    # serve posts one maybe_start at start (a store opened with many `.seg`,
    # written before compaction existed); each finished job starts the next.
    store = _disk(tmp_path)
    for t in range(1, 6):
        store.append_batch(batch_at(t))
    store.close()
    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path))
    writer.post(compactor.maybe_start)
    _pump(writer)
    assert _compacted_fully(tmp_path)
    writer.stop()
    compactor.close()


def test_one_job_at_a_time(tmp_path: Path) -> None:
    starts: list[int] = []

    def counting(path: str, log_id: bytes, start: int) -> Built:
        starts.append(start)
        return build_from_path(path, log_id, start)

    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path), build=counting)
    t = _roll(writer, store)
    assert len(starts) == 1  # built at once, its steps queued
    compactor.maybe_start()  # busy: nothing new
    writer.submit(batch_at(t))
    assert writer.pump_once()  # the build's answer, alone: begin, the first slice queued
    assert len(starts) == 1
    _pump(writer)
    writer.stop()
    compactor.close()


# --- the writer never waits for a build -------------------------------------------


def test_child_blocks_writer_answers(tmp_path: Path) -> None:
    # No writer stall (docs/adr/0040): a build that never returns. Every batch
    # is answered while it still blocks (the gate is opened only at the
    # end), and the segment stays a `.seg`. No clock: the order proves it.
    gate, entered = threading.Event(), threading.Event()
    store = _disk(tmp_path)
    writer, compactor = _wired(
        store, _on_disk(tmp_path), build=_gated(gate, entered), executor_factory=_threads
    )
    writer.start()
    try:
        t = 1
        while not entered.is_set():
            writer.submit(batch_at(t)).result(WAIT)
            t += 1
            assert t < 20, "no build began"
        for later in range(t, t + 5):
            assert writer.submit(batch_at(later)).result(WAIT).lsns[0] is not None
        assert not gate.is_set()
        assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
    finally:
        gate.set()
        writer.stop()
        compactor.close()


def test_child_dies_then_retries(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    # A child that dies (BrokenProcessPool, as a pool answers when its worker
    # is killed or crashes): a WARNING, the `.seg` kept, the pool replaced,
    # and the segment compacted on the retry (the delay set to 0 here).
    caplog.set_level(logging.WARNING, _COMPACTOR)
    calls: list[int] = []
    pools: list[BlockingExecutor] = []

    def dies_once(path: str, log_id: bytes, start: int) -> Built:
        calls.append(start)
        if len(calls) == 1:
            raise BrokenProcessPool("A child process terminated abruptly")
        return build_from_path(path, log_id, start)

    def factory() -> Executor:
        pools.append(BlockingExecutor())
        return pools[-1]

    store = _disk(tmp_path)
    writer, compactor = _wired(
        store, _on_disk(tmp_path), build=dies_once, executor_factory=factory, retry_after_s=0
    )
    _roll(writer, store)
    start = calls[0]
    assert writer.pump_once()  # the failed build's answer: give up, the retry posted
    assert calls == [start]
    assert writer.pump_once()  # the retry, at once (no delay here)
    assert len(_warnings(caplog)) == 1
    assert f"segment {start}" in _warnings(caplog)[0]
    assert segment_name(start).removeprefix("wal/") in _wal(tmp_path)
    assert compacted_name(start).removeprefix("wal/") not in _wal(tmp_path)
    assert calls == [start, start]
    assert [p.shut for p in pools] == [True, False]  # the broken pool replaced
    _pump(writer)
    assert compacted_name(start).removeprefix("wal/") in _wal(tmp_path)
    assert segment_name(start).removeprefix("wal/") not in _wal(tmp_path)
    writer.stop()
    compactor.close()


def test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Head-of-line blocking (docs/adr/0040): oldest first, so a segment that
    # never builds blocks every newer one until retention deletes it (with no
    # TTL, for good). Accepted (skipping it would leave a `.seg` among
    # `.col`s), and made visible: one WARNING per retry delay, naming the stuck
    # segment and the backlog behind it, growing as segments roll.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m = MemoryMedium()
    store = store_on(m)
    now = [0.0]
    stuck: list[int] = []

    def fails_on_the_first(name: str, log_id: bytes, start: int) -> Built:
        stuck.append(start)
        if start == stuck[0]:
            raise CompactionFailed("does not expand to the segment")
        return _memory_build(m)(name, log_id, start)

    writer, compactor = _wired(
        store, segment_name, build=fails_on_the_first, retry_after_s=60, clock=lambda: now[0]
    )
    t = _roll(writer, store)
    _pump(writer)
    for minute in range(1, 5):
        for _ in range(3):  # three rolls a minute, then the delay is over
            now[0] += 20
            writer.submit(batch_at(t))
            t += 1
            _pump(writer)
        assert len(_warnings(caplog)) == minute + 1
    warnings = _warnings(caplog)
    assert all(f"segment {stuck[0]} " in w for w in warnings)
    assert set(stuck) == {stuck[0]}  # never a newer one
    assert not any(s.compacted for s in log_of(store).segments())
    counts = [re.search(r"(\d+) segments? \(", w) for w in warnings]
    backlog = [int(count[1]) for count in counts if count is not None]
    assert len(backlog) == len(warnings)
    assert backlog == sorted(backlog)
    assert backlog[-1] > backlog[0] >= 1
    count, size = store.compaction_backlog()
    assert f"{count} segments ({size} bytes)" in warnings[-1]
    writer.stop()
    compactor.close()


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


def test_a_build_that_keeps_failing_with_no_delay_never_recurses(tmp_path: Path) -> None:
    # With no retry delay, a submit that always fails retried at
    # once from inside its own failure would recurse until RecursionError,
    # which the writer would take for a log failure. Each retry is posted
    # instead: one try per writer item, the stack flat, batches between.
    fatal = []

    class Refusing(BlockingExecutor):
        @override
        def submit[**P, T](
            self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
        ) -> Future[T]:
            raise OSError(11, "Resource temporarily unavailable")

    store = _disk(tmp_path)
    writer, compactor = _wired(
        store,
        _on_disk(tmp_path),
        executor_factory=Refusing,
        retry_after_s=0,
        writer_options={"on_fatal": lambda: fatal.append(True)},
    )
    t = _roll(writer, store)
    for _ in range(3 * sys.getrecursionlimit()):
        assert writer.pump_once()
    answered = writer.submit(batch_at(t))
    for _ in range(3):
        writer.pump_once()
    assert answered.done()
    assert not fatal
    writer.stop()
    compactor.close()


class _Interrupted(BlockingExecutor):
    """A pool whose build comes back as a KeyboardInterrupt: what a Ctrl-C that
    reached the child returns through future.result()."""

    @override
    def submit[**P, T](self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Future[T]:
        future: Future[T] = Future()
        future.set_exception(KeyboardInterrupt())
        return future


def test_a_build_that_comes_back_as_a_base_exception_is_a_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # Whatever the build's future holds, the writer thread lives.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    fatal = []
    store = _disk(tmp_path)
    writer, compactor = _wired(
        store,
        _on_disk(tmp_path),
        executor_factory=_Interrupted,
        retry_after_s=3600,
        writer_options={"on_fatal": lambda: fatal.append(True)},
    )
    t = _roll(writer, store)
    _pump(writer)
    assert "KeyboardInterrupt" in _warnings(caplog)[0]
    assert not fatal
    assert writer.submit(batch_at(t)).done() is False
    _pump(writer)
    writer.stop()
    compactor.close()


@pytest.mark.parametrize(
    "raised", [RuntimeError("a bug in the build"), Dies("the child ended")], ids=type
)
def test_a_failed_build_is_given_up_whatever_it_raised(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, raised: BaseException
) -> None:
    # What a build's future holds is the child's, an Exception or not: the
    # build is given up and the writer thread lives.
    class Failed(BlockingExecutor):
        @override
        def submit[**P, T](
            self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
        ) -> Future[T]:
            future: Future[T] = Future()
            future.set_exception(raised)
            return future

    caplog.set_level(logging.WARNING, _COMPACTOR)
    fatal = []
    store = _disk(tmp_path)
    writer, compactor = _wired(
        store,
        _on_disk(tmp_path),
        executor_factory=Failed,
        retry_after_s=3600,
        writer_options={"on_fatal": lambda: fatal.append(True)},
    )
    t = _roll(writer, store)
    _pump(writer)
    [warning] = _warnings(caplog)
    assert "failed in its build" in warning
    assert type(raised).__name__ in warning
    assert not fatal
    answered = writer.submit(batch_at(t))
    _pump(writer)
    assert answered.result().lsns[0] is not None
    writer.stop()
    compactor.close()


def test_a_pool_that_ends_the_process_is_not_given_up(tmp_path: Path) -> None:
    # A pool that cannot start a build for an error of its own gives the build
    # up (OSError, above); one that ends the process passes through.
    class Ending(BlockingExecutor):
        @override
        def submit[**P, T](
            self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
        ) -> Future[T]:
            raise Dies("the pool ended the process")

    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path), executor_factory=Ending)
    t = 1
    while store.compactable() is None:  # straight to the store: no batch starts a build
        for labels, timestamp, value in batch_at(t):
            store.append(labels, timestamp, value)
        t += 1
        assert t < 20, "no segment became compactable"
    writer.submit(batch_at(t))  # its batch starts the build
    with pytest.raises(Dies):
        writer.pump_once()
    writer.stop()
    compactor.close()


def test_a_spawned_worker_ignores_sigint() -> None:
    # Ctrl-C reaches the whole foreground process group. ingest
    # stops on it (and kills its child); the child must not die of it first,
    # nor answer a build with KeyboardInterrupt.
    pool = spawn_pool()
    try:
        assert pool.submit(signal.getsignal, signal.SIGINT).result(WAIT) == signal.SIG_IGN
        pid = pool.submit(os.getpid).result(WAIT)
        os.kill(pid, signal.SIGINT)
        assert pool.submit(os.getpid).result(WAIT) == pid  # still the same worker
    finally:
        pool.kill_workers()


def test_a_spawned_worker_that_dies_mid_build_is_retried(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A real worker that dies (os._exit) mid-build: BrokenProcessPool,
    # a WARNING, the `.seg` kept, the pool replaced, and the retry compacts.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    monkeypatch.setenv(builds.DIES_ONCE, str(tmp_path / "died"))
    store = _disk(tmp_path)
    writer, compactor = _wired(
        store,
        _on_disk(tmp_path),
        build=builds.dies_once,
        executor_factory=spawn_pool,
        retry_after_s=0,
    )
    try:
        _roll(writer, store)
        start = _started(store)
        _pump_until(writer, lambda: _warnings(caplog), "the worker's death")
        assert "BrokenProcessPool" in _warnings(caplog)[0]
        assert segment_name(start).removeprefix("wal/") in _wal(tmp_path)
        col = compacted_name(start).removeprefix("wal/")
        _pump_until(writer, lambda: col in _wal(tmp_path), "the retry's .col")
        assert (tmp_path / "died").exists()
    finally:
        writer.stop()
        compactor.close()


def test_a_failed_build_keeps_its_pool(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    # A build that raises (a damaged `.seg`, a failed self-check) left its
    # pool sound: only a broken one is replaced.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    pools: list[BlockingExecutor] = []

    def factory() -> Executor:
        pools.append(BlockingExecutor())
        return pools[-1]

    def damaged(_path: str, _log_id: bytes, _start: int) -> Built:
        raise WALCorrupted("WAL corrupted at LSN 3")

    store = _disk(tmp_path)
    writer, compactor = _wired(
        store, _on_disk(tmp_path), build=damaged, executor_factory=factory, retry_after_s=3600
    )
    _roll(writer, store)
    _pump(writer)
    assert "WALCorrupted" in _warnings(caplog)[0]
    assert len(pools) == 1
    assert not pools[0].shut
    assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
    writer.stop()
    compactor.close()


def test_retry_waits_for_the_delay(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    # No timer retries a failed build: the delay is checked when something
    # triggers (a batch, a job's end), so an idle tenant retries at its next
    # batch after the delay (gregoreo/ingest/docs/gotchas.md).
    caplog.set_level(logging.WARNING, _COMPACTOR)
    now = [1000.0]
    calls: list[int] = []

    def fails_once(path: str, log_id: bytes, start: int) -> Built:
        calls.append(start)
        if len(calls) == 1:
            raise OSError("no space left for the child's pipe")
        return build_from_path(path, log_id, start)

    store = _disk(tmp_path)
    writer, compactor = _wired(
        store,
        _on_disk(tmp_path),
        build=fails_once,
        retry_after_s=60,
        clock=lambda: now[0],
    )
    t = _roll(writer, store)
    _pump(writer)
    assert len(calls) == 1
    assert len(_warnings(caplog)) == 1
    assert "retried in 60" in _warnings(caplog)[0]
    now[0] += 59
    writer.submit(batch_at(t))
    _pump(writer)
    assert len(calls) == 1  # not yet
    now[0] += 1
    writer.submit(batch_at(t + 1))
    _pump(writer)
    # The same segment again, then (each job's end) the rest of the backlog.
    assert len(calls) > 1
    assert calls[1] == calls[0]
    assert compacted_name(calls[0]).removeprefix("wal/") in _wal(tmp_path)
    writer.stop()
    compactor.close()


def test_a_pool_that_cannot_start_is_a_warning_not_a_failure(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # Spawning the child can fail (EAGAIN, ENOMEM, EMFILE): the build never
    # ran, the WAL is untouched, so it is a failed build, not a failed log.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    attempts: list[bool] = []

    def factory() -> Executor:
        attempts.append(True)
        if len(attempts) == 1:
            raise OSError(11, "Resource temporarily unavailable")
        return BlockingExecutor()

    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path), executor_factory=factory, retry_after_s=0)
    _roll(writer, store)
    _pump(writer)
    assert "could not start" in _warnings(caplog)[0]
    assert len(attempts) == 2
    assert any(n.endswith(".col") for n in _wal(tmp_path))
    writer.stop()
    compactor.close()


def test_a_submit_that_fails_discards_the_pool(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, _COMPACTOR)

    class Refusing(BlockingExecutor):
        @override
        def submit[**P, T](
            self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
        ) -> Future[T]:
            raise RuntimeError("cannot schedule new futures after shutdown")

    pools: list[BlockingExecutor] = []

    def factory() -> Executor:
        pools.append(Refusing() if not pools else BlockingExecutor())
        return pools[-1]

    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path), executor_factory=factory, retry_after_s=0)
    _roll(writer, store)
    _pump(writer)
    assert pools[0].shut
    assert "could not start" in _warnings(caplog)[0]
    assert any(n.endswith(".col") for n in _wal(tmp_path))
    writer.stop()
    compactor.close()


def test_timeout_kills_child(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    # A real spawn pool, and a build that hangs (tests/builds.py): past
    # `timeout_s` the job is dropped with a WARNING, the worker is killed
    # (and reaped: active_children joins it) and the pool replaced; the
    # segment stays a `.seg`.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    store = _disk(tmp_path)
    pools: list[Executor] = []
    now = [0.0]

    def factory() -> Executor:
        pools.append(spawn_pool())
        return pools[-1]

    writer, compactor = _wired(
        store,
        lambda _start: str(tmp_path / "pid"),
        build=builds.sleeps,
        executor_factory=factory,
        timeout_s=0.5,
        retry_after_s=3600,
        clock=lambda: now[0],
    )
    try:
        t = _roll(writer, store)
        assert multiprocessing.active_children()  # the worker, started by the submit
        _pump_until(writer, lambda: _warnings(caplog), "the timeout")
        assert "0.5" in _warnings(caplog)[0]
        _until(lambda: not multiprocessing.active_children(), "the worker gone")
        assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
        # A new pool next time (not the killed one): none until then.
        assert len(pools) == 1
        now[0] = 3600
        writer.submit(batch_at(t))
        assert writer.pump_once()  # the retry, in the batch's trigger
        assert len(pools) == 2
        assert multiprocessing.active_children()
        assert len(_warnings(caplog)) == 1  # the new pool took the build
    finally:
        writer.stop()
        compactor.close()
        # A build left hanging would hold up this process' own exit.
        for child in multiprocessing.active_children():
            child.kill()


def test_one_pool_serves_every_job(tmp_path: Path) -> None:
    # A spawned worker costs the start of an interpreter, once per pool.
    pools: list[Executor] = []

    def factory() -> Executor:
        pools.append(BlockingExecutor())
        return pools[-1]

    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path), executor_factory=factory)
    for t in range(1, 6):
        writer.submit(batch_at(t))
        _pump(writer)
    assert len([n for n in _wal(tmp_path) if n.endswith(".col")]) > 1
    assert len(pools) == 1
    writer.stop()
    compactor.close()


def test_a_late_timeout_after_the_build_answered_is_ignored(tmp_path: Path) -> None:
    # The timer fired just as the build finished: its item arrives with the
    # build's answer already in. The answer wins; nothing is killed.
    store = _disk(tmp_path)
    timers: list[tuple[Callable[..., None], tuple[Any, ...]]] = []

    class Timer:
        def __init__(
            self, _interval: float, function: Callable[..., None], args: tuple[Any, ...]
        ) -> None:
            timers.append((function, args))

        def start(self) -> None:
            pass

        def cancel(self) -> None:
            pass

    writer, compactor = _wired(store, _on_disk(tmp_path), timer=Timer)
    _roll(writer, store)
    [(post, (expired,))] = timers
    post(expired)  # as the Timer thread would, after the build was done
    _pump(writer)
    assert any(n.endswith(".col") for n in _wal(tmp_path))
    writer.stop()
    compactor.close()


# --- slices -------------------------------------------------------------------------


def test_slices_interleave_with_batches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # slice_bytes=1: one record per slice (a slice holds at least one). A
    # batch arrives before every pump: between any two slices of the `.col`
    # a batch is written, so the writer never writes a `.col` as one block
    # while requests wait.
    store = _disk(tmp_path)
    order: list[str | int] = []
    append_batch, compaction_write = store.append_batch, store.compaction_write

    def batch(samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
        order.append("batch")
        return append_batch(samples)

    def write_slice(start: int, records: Sequence[tuple[int, bytes]]) -> bool:
        order.append(len(records))
        return compaction_write(start, records)

    monkeypatch.setattr(store, "append_batch", batch)
    monkeypatch.setattr(store, "compaction_write", write_slice)
    writer, compactor = _wired(store, _on_disk(tmp_path), slice_bytes=1)
    t = _roll(writer, store)
    start = _started(store)
    seg = _data(tmp_path) / segment_name(start)
    count = len(build_from_path(str(seg), store.log_id, start).records)
    assert writer.pump_once()  # the build's answer: begin, and the first slice queued
    order.clear()
    waiting = []
    while seg.exists():  # until the commit retires it
        waiting.append(writer.submit(batch_at(t)))
        t += 1
        assert writer.pump_once()
        assert len(waiting) < PUMP_LIMIT, "the job never finished"
    first = list(order)  # the first job's; the backlog's next jobs follow in the drain
    _pump(writer)
    starts = [s.start for s in log_of(store).segments()]
    assert not any(compaction_write(start, []) for start in starts)  # no job left open
    assert all(f.done() for f in waiting)
    slices = [i for i, step in enumerate(first) if step != "batch"]
    assert [first[i] for i in slices] == [1] * count
    assert count > 1
    assert all(b - a == 2 and first[a + 1] == "batch" for a, b in itertools.pairwise(slices))
    writer.stop()
    compactor.close()


@pytest.mark.parametrize("slice_bytes", [1, 2 * (HEADER_SIZE + 64), SLICE_BYTES])
def test_a_slice_holds_what_fits_in_slice_bytes_and_at_least_one_record(
    tmp_path: Path, slice_bytes: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _disk(tmp_path)
    slices = []
    write_slice = store.compaction_write

    def spy(start: int, records: Sequence[tuple[int, bytes]]) -> bool:
        slices.append([HEADER_SIZE + len(p) for _, p in records])
        return write_slice(start, records)

    monkeypatch.setattr(store, "compaction_write", spy)
    writer, compactor = _wired(store, _on_disk(tmp_path), slice_bytes=slice_bytes)
    _roll(writer, store)
    _pump(writer)
    assert slices
    assert all(s for s in slices)
    for i, sizes in enumerate(slices):
        assert len(sizes) == 1 or sum(sizes) <= slice_bytes
        if i + 1 < len(slices):  # full: the next record would not have fit
            assert sum(sizes) + slices[i + 1][0] > slice_bytes
    if slice_bytes == SLICE_BYTES:
        assert len(slices) == 1  # a small `.col`, one gap's worth
    writer.stop()
    compactor.close()


# --- cancellation by retention ------------------------------------------------------


def _memory_build(medium: MemoryMedium) -> Callable[[str, bytes, int], Built]:
    """A build that reads the segment from a memory medium (not picklable: built in this process)."""

    def build(_name: str, log_id: bytes, start: int) -> Built:
        return compacted.build(log_id, start, read_segment(medium, start))

    return build


class _Held(BlockingExecutor):
    """Builds at once, but holds the first build's answer until `answer()`: a test
    can then run batches between the build and its first step. Later builds
    answer at once."""

    def __init__(self) -> None:
        super().__init__()
        self.held: tuple[Future[Any], Built] | None = None

    @override
    def submit[**P, T](self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Future[T]:
        if self.held is not None:
            return super().submit(fn, *args, **kwargs)
        built = fn(*args, **kwargs)
        assert isinstance(built, Built)
        future: Future[T] = Future()
        self.held = (future, built)
        return future

    def answer(self) -> None:
        assert self.held is not None
        future, built = self.held
        future.set_result(built)


@pytest.mark.parametrize("step", ["begin", "write", "commit"])
def test_retention_cancels_a_job_with_a_warning(
    caplog: pytest.LogCaptureFixture, step: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Retention wins (the store answers False at whichever step comes next);
    # the Compactor logs it, drops the job, and the next segment is
    # compacted all the same. One record per slice, so a batch can be
    # placed before any step: the begin (the build's answer held), a write
    # (after the first slice), the commit (before the last slice).
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m, clock = MemoryMedium(), Clock(0)
    store = store_on(m, clock=clock, retention=Retention(ttl_ms=10))
    written: list[int] = []  # the segment of each slice written
    write_slice = store.compaction_write

    def spy(start: int, records: Sequence[tuple[int, bytes]]) -> bool:
        done = write_slice(start, records)
        if done:
            written.append(start)
        return done

    monkeypatch.setattr(store, "compaction_write", spy)
    executor = _Held()
    writer, compactor = _wired(
        store,
        segment_name,
        build=_memory_build(m),
        executor_factory=lambda: executor,
        slice_bytes=1,
        retry_after_s=0,
    )
    _roll(writer, store)
    start = _started(store)
    if step != "begin":
        executor.answer()
        assert executor.held is not None
        _, built = executor.held
        last = {"write": 1, "commit": len(built.records) - 1}[step]
        _pump_until(writer, lambda: len(written) == last, f"{last} slices")
        assert written == [start] * last
    # Queued now: the step after the slice just written (none for "begin":
    # the answer is held). The batch goes behind it, and its roll deletes
    # the segment (every sample is past the TTL of 10 at 100).
    clock.now = 100
    writer.submit(batch_at(100))
    if step == "begin":
        assert writer.pump_once()
        executor.answer()
    _pump(writer)
    assert start not in [s.start for s in log_of(store).segments()]
    [warning] = _warnings(caplog)
    assert f"segment {start}" in warning
    assert "cancelled" in warning
    assert {
        "begin": "no longer compactable",
        "write": "retention deleted its segment",
        "commit": "at its commit",
    }[step] in warning  # the step after the batch, not a later one
    assert not store.compaction_write(start, [])
    # Retention took every segment the TTL had passed, so nothing was left
    # to retry: later rolls are compacted as ever (no delay here), so the
    # Compactor dropped the job too: with one open it starts none.
    for t in range(101, 105):
        writer.submit(batch_at(t))
        _pump(writer)
    assert any(s.compacted for s in log_of(store).segments())
    assert not [n for n in m.names() if n == compacted_name(start)]
    writer.stop()
    compactor.close()


def test_a_job_whose_segment_retention_deleted_does_not_delay_the_next(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Found by the LazyFS run (2 s TTL): a spawned child's first start took
    # longer than its segment lived, its build found the file gone, and the
    # retry delay then held back every other segment for a minute. The
    # delay is for the segment that failed; another one starts at once.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m, clock = MemoryMedium(), Clock(0)
    store = store_on(m, clock=clock, retention=Retention(ttl_ms=98))
    executor = _Held()
    writer, compactor = _wired(
        store,
        segment_name,
        build=_memory_build(m),
        executor_factory=lambda: executor,
        retry_after_s=3600,
    )
    t = 1
    while store.compactable() is None:
        clock.now = t
        writer.submit(batch_at(t))
        assert writer.pump_once()
        t += 1
        assert t < 20, "no segment became compactable"
    first = _started(store)
    clock.now = 100  # cutoff 2: only the oldest segment (t=1) goes
    writer.submit(batch_at(100))
    assert writer.pump_once()
    assert first not in [s.start for s in log_of(store).segments()]
    executor.answer()  # the build's late answer: its job is cancelled at begin
    _pump(writer)
    [warning] = _warnings(caplog)
    assert f"segment {first}" in warning
    assert "gone" in warning
    assert any(s.compacted for s in log_of(store).segments())  # the next, at once
    writer.stop()
    compactor.close()


def test_a_commit_whose_hash_is_not_the_builders_is_given_up(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # What the builder sent is not what was written: the store aborts the
    # job (the `.col` deleted, the `.seg` kept); the Compactor logs it.
    caplog.set_level(logging.WARNING, _COMPACTOR)
    m = MemoryMedium()
    store = store_on(m)

    def wrong_hash(name: str, log_id: bytes, start: int) -> Built:
        built = _memory_build(m)(name, log_id, start)
        return Built(built.records, b"\x00" * 32)

    writer, compactor = _wired(store, segment_name, build=wrong_hash, retry_after_s=3600)
    _roll(writer, store)
    _pump(writer)
    assert "cancelled" in _warnings(caplog)[0]
    assert not [n for n in m.names() if n.endswith(".col")]
    writer.stop()
    compactor.close()


# --- closing --------------------------------------------------------------------------


def test_close_mid_job_drops_its_queued_steps(tmp_path: Path) -> None:
    # serve closes the Compactor after the writer stopped; in pump mode a
    # step may still be queued: it finds its job gone and does nothing.
    store = _disk(tmp_path)
    pools: list[BlockingExecutor] = []

    def factory() -> Executor:
        pools.append(BlockingExecutor())
        return pools[-1]

    writer, compactor = _wired(store, _on_disk(tmp_path), executor_factory=factory)
    t = _roll(writer, store)
    start = _started(store)
    assert [pool.shut for pool in pools] == [False]
    compactor.close()
    assert [pool.shut for pool in pools] == [True]
    _pump(writer)  # the build's answer: dropped
    assert not store.compaction_write(start, [])  # no job was opened
    writer.submit(batch_at(t))
    _pump(writer)  # a batch's maybe_start: closed, nothing starts
    assert not [n for n in _wal(tmp_path) if n.endswith(".col")]
    assert len(pools) == 1  # nor a new pool
    compactor.close()  # twice is once
    writer.stop()


def test_close_kills_an_idle_spawn_worker(tmp_path: Path) -> None:
    # Idle: its one job is committed, and the pool keeps it for the next.
    store = _disk(tmp_path)
    writer, compactor = _wired(store, _on_disk(tmp_path), executor_factory=spawn_pool)
    _roll(writer, store)
    _pump_until(writer, lambda: _compacted_fully(tmp_path), "the compaction")
    writer.stop()
    assert multiprocessing.active_children()
    compactor.close()
    _until(lambda: not multiprocessing.active_children(), "the worker gone")
    store.close()


# --- serve, and the real child ----------------------------------------------------------


def test_disk_compactor_reads_the_segment_files_of_its_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `ingest`'s composition: the path a start maps to is the file the
    # DiskMedium wrote, absolute (the child need not share our cwd), and a
    # real spawned child builds the `.col` from it. The directory is given
    # relative to a cwd that is left before the job, and that the child never
    # had: spawn starts it in the one this process began in. So a path that
    # stayed relative, or was made absolute later, names no file.
    store = _disk(tmp_path)
    compactor: list[Compactor] = []
    writer = Writer(store, after_batch=lambda: compactor[0].maybe_start())
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(tmp_path)
    compactor.append(disk_compactor(store, _data(tmp_path).name)(writer.post))
    monkeypatch.chdir(elsewhere)
    try:
        _roll(writer, store)
        _pump_until(writer, lambda: _compacted_fully(tmp_path), "the compaction")
        assert any(n.endswith(".col") for n in _wal(tmp_path))
        starts = [s.start for s in log_of(store).segments()]
        assert not any(store.compaction_write(start, []) for start in starts)  # no job left open
    finally:
        writer.stop()
        compactor[0].close()


def test_serve_compacts_in_the_background(tmp_path: Path) -> None:
    # Through HTTP: serve wires after_batch to the Compactor and posts one
    # maybe_start at start; an idle server finishes what it began.
    store = _disk(tmp_path)
    closed: list[bool] = []

    class Closing(Compactor):
        @override
        def close(self) -> None:
            closed.append(True)
            super().close()

    def compactor(post: Post) -> Compactor:
        return Closing(
            store,
            post,
            segment_path=_on_disk(tmp_path),
            log_id=store.log_id,
            executor_factory=_threads,
        )

    with serving_store(store, compactor=compactor) as (url, _, _):
        for t in range(1, 6):
            body = "".join(f'cpu{{host="{h}"}} {t / 3 + i} {t}\n' for i, h in enumerate("abc"))
            assert post_body(url, body)[0] == 204
        _until(lambda: _compacted_fully(tmp_path), "the backlog compacted")
        assert not closed
    assert closed == [True]  # serve closed it as it returned


def test_a_posted_item_that_fails_at_start_is_fail_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # serve posts one maybe_start as it starts (a backlog the last run left).
    # If that item fails (a disk error creating the `.col`), the process
    # must stop with exit 70 like any other log failure, even when the item
    # runs before anything else: on_fatal is called, and serve returns.
    # serve binds its server before it starts the writer, so a failure on
    # the writer thread always finds a server to shut down. The hooks below
    # hold the bind until the item has failed if the writer is already
    # running when the bind starts (what serve did before: a fatal() that
    # found no server, raised on the writer thread, and left the process up
    # answering 503); a serve that binds first never waits on them.
    from gregoreo.ingest.adapters.remote_write import http_ingest

    started, failure_handled, fatal = threading.Event(), threading.Event(), threading.Event()
    real_start, real_bind = Writer.start, socketserver.TCPServer.server_bind

    def start(writer: Writer) -> None:
        started.set()
        real_start(writer)

    class Watched(Writer):
        """The Writer serve makes, its `on_fatal` (serve's failure handling,
        the last of the writer's) followed by the hook below."""

        def __init__(self, store: Writer.Store, **kwargs: Any) -> None:
            fatal = kwargs["on_fatal"]

            def on_fatal() -> None:
                try:
                    fatal()
                finally:  # whatever serve's failure handling raised
                    failure_handled.set()

            super().__init__(store, **{**kwargs, "on_fatal": on_fatal})

    def bind(server: socketserver.TCPServer) -> None:
        if started.is_set():
            assert failure_handled.wait(WAIT), "the posted item never failed"
        real_bind(server)

    monkeypatch.setattr(Writer, "start", start)
    monkeypatch.setattr(http_ingest, "Writer", Watched)
    monkeypatch.setattr(socketserver.TCPServer, "server_bind", bind)

    class Failing:
        closed = False

        def maybe_start(self) -> None:
            raise OSError(28, "No space left on device")

        def close(self) -> None:
            self.closed = True

    failing = Failing()
    box: dict[str, HTTPServer] = {}
    thread = threading.Thread(
        target=http_ingest.serve,
        args=(_disk(tmp_path),),
        kwargs={
            "port": 0,
            "ready": lambda server: box.setdefault("server", server),
            "on_fatal": fatal.set,
            "compactor": lambda _post: failing,
        },
        daemon=True,
    )
    thread.start()
    try:
        assert fatal.wait(WAIT), "a failed posted item did not stop serve"
        thread.join(WAIT)
        assert not thread.is_alive()
        assert failing.closed
    finally:
        if thread.is_alive() and "server" in box:  # the bug: serving on, failed
            box["server"].shutdown()
            thread.join(WAIT)


@pytest.mark.process
def test_a_worker_dies_with_its_parent(tmp_path: Path) -> None:
    # ingest exits by os._exit(70) on a log failure and may be killed -9: its
    # spawned worker must not live on as an orphan (a pool's worker holds its
    # own end of the call queue, so it never sees EOF). spawn_pool's
    # initializer waits on the parent's sentinel and exits with it. And
    # multiprocessing's resource tracker, which both hold a pipe to, goes
    # once neither is left.
    #
    # "Gone" is checked with kill(pid, 0), which a zombie still answers: the
    # orphans are reparented to PID 1, which must reap them. launchd and
    # systemd do; a container whose PID 1 is not an init (no --init, no
    # tini) never does, and this test would time out there, with the
    # children dead but unreaped.
    pid_file, tracker_file = tmp_path / "pid", tmp_path / "tracker"
    script = textwrap.dedent(
        f"""
        import time
        from multiprocessing import resource_tracker
        from gregoreo.ingest.infrastructure.compactor import spawn_pool
        from tests import builds
        pool = spawn_pool()
        pool.submit(builds.sleeps, {str(pid_file)!r}, b"", 0)
        # Private, test-only: the tracker's pid, started by the spawn.
        with open({str(tracker_file)!r}, "w") as file:
            file.write(str(resource_tracker._resource_tracker._pid))
        time.sleep(3600)
        """
    )
    parent = subprocess.Popen(
        [sys.executable, "-c", script], cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT)}
    )
    try:
        _until(lambda: pid_file.exists() and pid_file.read_text(), "the worker's pid")
        _until(lambda: tracker_file.exists() and tracker_file.read_text(), "the tracker's pid")
        children = [int(pid_file.read_text()), int(tracker_file.read_text())]
        for pid in children:
            os.kill(pid, 0)  # alive
    finally:
        parent.send_signal(signal.SIGKILL)
        parent.wait(WAIT)

    def gone(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False

    for pid in children:
        _until(functools.partial(gone, pid), f"orphaned child {pid} to exit")


# --- the time-lapse, through the writer ----------------------------------------------------


class _ThroughWriter:
    """The time-lapse's subject store, with every write through a Writer (pumped
    on the test's thread) and its compactions started by a Compactor.

    Reads go straight to the store (the test's thread is the writer's, as
    in pump mode). A batch is pumped only until it is answered, so the
    compaction steps it queued (after_batch, a build that blocks) stay queued
    until the lapse's `_compact`: the same moment the plain time-lapse
    compacts inline, so the twin's facts land at the same place.
    """

    def __init__(self, store: TimeSeriesStore, medium: MemoryMedium) -> None:
        self._store = store
        compactor: list[Compactor] = []
        self.writer = Writer(store, after_batch=lambda: compactor[0].maybe_start())
        self.compactor = Compactor(
            store,
            self.writer.post,
            build=_memory_build(medium),
            segment_path=segment_name,
            log_id=store.log_id,
            executor_factory=BlockingExecutor,
            # Not 0: a failed build would then be retried in the same drain
            # and hide behind its success. None is expected here.
            retry_after_s=3600,
        )
        compactor.append(self.compactor)
        self.writer.post(self.compactor.maybe_start)  # as serve does at start

    def __getattr__(self, name: str) -> Any:
        return getattr(self._store, name)

    def append_batch(self, samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
        future = self.writer.submit(list(samples))
        while not future.done():
            assert self.writer.pump_once()
        return future.result()

    def _posted[T](self, call: Callable[[], T]) -> T:
        # A write outside a batch (a delivery round, an operator's drop): a
        # posted item, then the trigger a batch's end would pull.
        box: list[T] = []

        def work() -> None:
            box.append(call())
            self.compactor.maybe_start()

        self.writer.post(work)
        while not box:
            assert self.writer.pump_once()
        return box[0]

    def deliver(self) -> None:
        return self._posted(self._store.deliver)

    def drop_series(self, matcher: Mapping[str, str], note: str) -> list[tuple[SeriesId, Labels]]:
        return self._posted(lambda: self._store.drop_series(matcher, note))

    def drain(self) -> None:
        _pump(self.writer)

    def close(self) -> None:
        self.writer.stop()
        self.compactor.close()


class _WriterLapse(TimeLapse):
    """TimeLapse with its subject behind _ThroughWriter: its compactions run as the
    writer's posted items, the twin's still inline (compact_inline), segment
    for segment."""

    compactions = 0
    # Whether retention ever deleted a segment: the oldest retained one no
    # longer the first (at LSN 0), seen after every roll's retention.
    retained_deleted = False

    @override
    def _open(self) -> None:
        super()._open()
        store = self.stores[0]
        self.through = _ThroughWriter(store, self.media[0])
        # A proxy in the store's place: it answers the writes itself and hands
        # every other attribute to the store (__getattr__), which no type says.
        # Options were a Protocol of every store member the lapse touches
        # (restated here and kept in step by hand) or a subclass of the store
        # that is no store; the proxy keeps one script for both lapses. The
        # store's log and medium are the proxy's too, for the lapse's `log_of`.
        self.stores[0] = self.through  # type: ignore[call-overload]
        with_log(self.stores[0], log_of(store), self.media[0])

    @override
    def _compact(self) -> None:
        subject, twin = self.stores
        self.through.drain()
        # The writer kept up: once its queue ran dry, nothing is left to
        # compact (no `.seg` backlog beyond the hot tail).
        assert subject.compactable() is None
        starts = [s.start for s in log_of(subject).segments()]
        assert not any(subject.compaction_write(start, []) for start in starts)
        while (start := twin.compactable()) is not None:
            assert compact_inline(twin, start) == start
            self.compactions += 1
        self.retained_deleted |= log_of(twin).segments()[0].start > 0


def test_time_lapse_through_the_writer() -> None:
    # test_compaction_store.py's drawn time-lapse (eight hours, a TTL of two,
    # 16 KiB segments, drops, restarts, a check added, a disk limit when
    # drawn), every checkpoint and final assertion, with the subject's
    # compactions queue-driven: after each batch the writer's after_batch
    # starts a job, whose steps run as posted items. The default run: some 5 s.
    # Drawn rather than a fixed day: with a TTL of a day, a one-day script
    # reaches no retention, and the drawn script reaches retention, forced
    # deletions and resends in a few simulated hours. The fixed two days and the week
    # run below, under -m timelapse. Inline builds, so the run is
    # deterministic (a thread pool would make when a build's answer reaches
    # the queue a matter of scheduling); the threaded path is the tests above.
    #
    # And it must reach what it is for: a run that never compacted through
    # the writer, or never deleted a segment, would pass while testing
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
    # drawing no longer reaches the idle and near-idle tenants), more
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
        lapse = drawn(hours, limit, _WriterLapse, debounces)
        assert isinstance(lapse, _WriterLapse)
        reached.append((lapse.compactions, lapse.retained_deleted))
        event("compacted" if lapse.compactions else "compacted nothing")
        event("retention deleted" if lapse.retained_deleted else "retention deleted nothing")

    run()
    assert any(compactions for compactions, _ in reached), "no example compacted"
    assert any(deleted for _, deleted in reached), "no example's retention deleted a segment"


@pytest.mark.timelapse
def test_time_lapse_through_the_writer_fixed() -> None:
    lapse = time_lapse(2, 12, _WriterLapse)
    assert isinstance(lapse, _WriterLapse)
    assert lapse.compactions > 20


def test_the_time_lapse_lapse_runs_compaction_through_the_writer() -> None:
    # What makes the test above about the writer: the subject is behind it,
    # a store in memory, so its builds read the medium: build_from_path would
    # find no file, and `_compact` refuse the backlog it leaves.
    lapse = _WriterLapse(ttl=3_600_000, segment_size=16 << 10)
    try:
        assert isinstance(lapse.stores[0], _ThroughWriter)
    finally:
        lapse.close()


@pytest.mark.timelapse
def test_time_lapse_through_the_writer_long() -> None:
    lapse = time_lapse(7, 36, _WriterLapse)
    assert isinstance(lapse, _WriterLapse)
    assert lapse.compactions > 100


# --- the real child, over HTTP -----------------------------------------------------------


@pytest.mark.process
def test_serve_writes_col_files(tmp_path: Path) -> None:
    # `python -m gregoreo ingest` with tiny segments: `.col` files appear
    # (the real spawn child builds them, by path) while batches flow.
    from tests.ingest_process import IngestProcess, series
    from tests.kill_rule import write_config

    config = tmp_path / "config"
    write_config(config)
    data = tmp_path / "data"
    data.mkdir()
    process = IngestProcess(config, data)
    try:
        n = 0

        def compacted_any() -> bool:
            nonlocal n
            n += 1
            batch = [series({"__name__": "load", "host": "h"}, int(time.time() * 1000), n)]
            assert process.url is not None
            assert write(process.url, batch) == 204
            return any(name.endswith(".col") for name in os.listdir(data / "wal"))

        _until(compacted_any, "a .col")
    finally:
        assert process.terminate() == 0, "".join(process.lines)
