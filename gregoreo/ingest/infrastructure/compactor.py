"""Segment compaction in the background of `ingest`: built in a child, written by the writer.

docs/adr/0040, "Who builds, who writes, who commits", including why the work
reaches the writer as posted items, never a timer.

A job, for the segment `store.compactable()` names:

1. **Build, in a child process.** `build(segment_path(start), log_id, start)`
   runs in a one-worker spawn pool: by default `compacted.build_from_path`,
   which reads the closed `.seg` by path, builds the `.col` records and
   proves them lossless. The writer thread is not involved and holds no
   lock while it runs.
2. **Write, on the writer thread, between batches.** The build's future
   posts its answer to the writer (`Writer.post`); that item opens the job
   (`compaction_begin`), and then each item appends one slice of the
   records (`compaction_write`, at most `slice_bytes`) and posts the next,
   the last posting the commit (`compaction_commit`). A batch that arrives
   meanwhile is written between two items.
3. **Next.** A job's end, committed or not, asks for the next one
   (`maybe_start`), so a backlog drains one segment after another; so does
   the end of every batch (the writer's `after_batch`), which is how a roll
   starts a job.

Every method but `close` runs on the writer thread: `maybe_start` (from
`after_batch`, or posted), and the steps (posted). The two other threads
involved, the pool's (a build's done-callback) and a timer's (the
timeout), only post. So the Compactor's state needs no lock, and every
store call is the writer's, as everywhere else (writer.py).

A failure of the build (it raises, its process dies, it hangs past
`timeout_s`, the pool can't be started) or a job cancelled (retention
deleted its segment; the store answers False) is never a fail-stop: the
`.seg` is still the segment, whole and valid. It is a WARNING, and the job
is tried again once `retry_after_s` has passed, at the next trigger. A
failure of the writer's own appends or sync, inside a step, is a log
failure like any other (fail-stop, exit 70): the step raises, and the
writer treats it as it treats a batch's (writer.py, posted items).
"""

import logging
import multiprocessing
import os
import signal
import threading
import time
from collections.abc import Callable
from concurrent.futures import BrokenExecutor, Executor, Future, ProcessPoolExecutor
from dataclasses import dataclass, field

from gregoreo.facts.infrastructure.compacted import Built, build_from_path
from gregoreo.facts.infrastructure.tenant_log import segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.writer import Post

logger = logging.getLogger(__name__)

# How long a build may run before its process is killed. A build is CPU
# work over one segment (64 MiB by default, read, encoded and expanded once
# to prove it lossless): seconds in Python, so ten minutes means stuck (a
# hung disk read, a bug), not slow. Too short, and a slow machine never
# compacts (each try killed, then retried: wasted CPU, no harm); too long,
# and a stuck child holds the next jobs back that long. It errs long: a
# stuck child costs only time, as the `.seg` stays valid.
TIMEOUT_S = 600.0

# How long after a failed job the same segment may be tried again. A build
# that failed will likely fail again at once (a damaged `.seg` fails every
# time; a child the OOM killer took needs the memory back): a delay keeps a
# hot loop of spawns and failures off the machine. A minute is several
# rolls' worth for a busy tenant and nothing for compaction's purpose
# (disk, over days). Checked at the next trigger, never by a timer of its
# own (see `maybe_start`). Only for the same segment: a job cancelled by
# retention (its segment gone) lets the next one start at once (`_given_up`).
# The cost (docs/adr/0040, head-of-line blocking): compaction goes oldest
# first, so while one segment keeps failing every newer one waits behind it,
# until retention deletes it (with no TTL, for good); each WARNING names it and
# that backlog.
RETRY_AFTER_S = 60.0

# How much of a `.col` one posted item appends: what a batch may wait behind (a
# few hundred KiB per gap between batches). Each record is synced on its own
# (ADR 0039: every append is), so 256 KiB is four 64 KiB records, four fsyncs
# between two batches (a few ms each on Linux).
# Smaller: a batch waits less, and a `.col` takes more gaps (and more queue
# round trips) to write; larger: fewer gaps, a longer wait for whoever comes
# next. A slice holds at least one record, so any value makes progress.
SLICE_BYTES = 256 << 10


# Public, not a closure in spawn_pool: spawn pickles the initializer by its
# qualified name and the child imports it from this module, so it is an entry
# point by contract, where a closure could not be pickled at all.
def exit_with_parent() -> None:  # pragma: no cover (runs in the spawned child only)
    """The pool's initializer, in the child: end it when `ingest` ends, however it ends.

    A pool's worker holds its own end of the call queue, so it never sees
    EOF when its parent dies: after a kill -9, or the fail-stop's os._exit
    (which runs no cleanup), it would wait for work forever, an orphan per
    restart (it was: tests/test_compactor.py, test_a_worker_dies_with_its_
    parent). multiprocessing gives a spawned child a sentinel of its parent,
    readable once the parent is gone: a daemon thread waits on it and exits
    the process. Options were polling os.getppid() (a timer in the child),
    PR_SET_PDEATHSIG (Linux only, not in the stdlib), or this: no polling,
    portable. os._exit: what the child was doing (a build) is unwanted
    now, and the writer it would answer is gone.

    And SIGINT ignored: a Ctrl-C at the terminal reaches the whole
    foreground process group. `ingest` stops on it, and kills this child as
    it closes; the child dying of it first would only turn a build in
    flight into a KeyboardInterrupt (or a broken pool) on the writer's side.
    """
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    def watch() -> None:
        parent = multiprocessing.parent_process()
        if parent is None:
            raise RuntimeError("runs in a spawned child only")
        parent.join()
        os._exit(0)

    threading.Thread(target=watch, name="gregoreo-compactor-watch", daemon=True).start()


def spawn_pool() -> ProcessPoolExecutor:
    """The default executor: one worker process, started by spawn.

    Why a process: the build is CPU work in Python; a thread in `ingest` would
    hold the GIL against the writer (a background thread was rejected for ADR
    0032's reason, docs/adr/0040). Why one worker: one job runs at a time (a
    store has one compaction open at most), and a second process would only
    hold memory. Why spawn, not fork (or 3.14's default on POSIX, forkserver):
    a fork copies `ingest` mid-flight (its threads' locks, the store's memory)
    into the child; spawn starts a fresh interpreter that imports only what the
    build needs. It costs a start of the interpreter (some 100 ms) once per
    pool, not per job: the worker stays for the next one. Options were
    `subprocess` with a pipe of our own framing (one interpreter start per job,
    and a protocol to write) or this.

    The start itself happens on the writer thread: the pool starts its
    worker at the first `submit`, which `maybe_start` makes there, once per
    pool (the first job, and after a timeout or a broken pool). It is a
    fork and exec of `ingest`, not the new interpreter's start-up, which
    runs in the child: some 1.5 ms measured here, more for a large `ingest`
    (a fork copies its page tables). Options were warming the pool at
    start (a process for every store that never compacts, and the respawn
    after a timeout would still be on the writer thread) or accepting this
    one short stall per pool (this).
    """
    return ProcessPoolExecutor(
        max_workers=1,
        mp_context=multiprocessing.get_context("spawn"),
        initializer=exit_with_parent,
    )


class Compactor:
    """Starts a job when a segment is compactable, and drives it on the writer thread.

    See the module docstring. Why the build's interface is (`build`,
    `segment_path`, `log_id`) and not one callable of the start:
    a spawn pool pickles what it runs, by name, so the build must be a
    module-level function with plain arguments, and the path depends on
    the start. `executor_factory` makes the pool (a fresh one after a
    timeout or a broken pool); tests pass a thread or inline executor when
    their build doesn't pickle (it reads a MemoryMedium, or waits on an
    Event). `clock` is for the retry delay, `timer` for the timeout: both
    injected by tests that need them deterministic.
    """

    @dataclass(eq=False)
    class Job:
        """One segment's compaction, from its build's submit to its commit."""

        start: int
        future: Future[Built]
        # Set once each is known, never read before (a step runs only after
        # maybe_start set the timer, a slice only after the build set `built`):
        # fields with no default rather than `x | None` ones every step rechecks.
        timer: threading.Timer = field(init=False)
        built: Built = field(init=False)
        at: int = 0  # the first record of `built` not written yet

    def __init__(
        self,
        store: TimeSeriesStore,
        writer_post: Post,
        *,
        build: Callable[[str, bytes, int], Built] = build_from_path,
        segment_path: Callable[[int], str],
        log_id: bytes,
        executor_factory: Callable[[], Executor] = spawn_pool,
        timeout_s: float = TIMEOUT_S,
        retry_after_s: float = RETRY_AFTER_S,
        slice_bytes: int = SLICE_BYTES,
        clock: Callable[[], float] = time.monotonic,
        timer: Callable[..., threading.Timer] = threading.Timer,
    ) -> None:
        self._store = store
        self._post = writer_post
        self._build = build
        self._segment_path = segment_path
        self._log_id = log_id
        self._executor_factory = executor_factory
        self._timeout_s = timeout_s
        self._retry_after_s = retry_after_s
        self._slice_bytes = slice_bytes
        self._clock = clock
        self._timer = timer
        # Made at the first job, not here: a store with nothing to compact
        # (a fresh tenant, every test without compaction) starts no process.
        self._executor: Executor | None = None
        self._job: Compactor.Job | None = None
        self._retry_at = float("-inf")
        self._closed = False

    def maybe_start(self) -> None:
        """Start a job if none runs, the retry delay is over, and a segment is
        compactable; else nothing. Writer thread: after each batch, after each
        job's end, and once at start.

        No timer calls this. Options were waiting for traffic alone (an idle
        tenant would never finish its backlog), a timer (work no event
        caused, on a second clock beside the batches), or triggers: a batch's
        end (a roll happens in one), a job's end (the next of a backlog), and
        ingest's start (a backlog left by the last run). So a failed job's
        retry waits for the first trigger after its delay: a tenant that went
        idle retries when it writes again (gregoreo/ingest/docs/gotchas.md).
        """

        if self._job is not None or self._closed or self._clock() < self._retry_at:
            return
        start = self._store.compactable()
        if start is None:
            return

        # A job's steps, each a closure posted to the writer thread in turn,
        # defined once there is a job to run (most calls return above):
        # the timeout (_expired) or the build's answer (_built), each slice,
        # the commit; any of them may give the job up (_given_up). Each is
        # posted through _step, which is passed `job`, as each step is: an
        # item compares the job it was made for with the current one.
        def _step(job: Compactor.Job, step: Callable[[Compactor.Job], None]) -> Callable[[], None]:
            """`step(job)` as a writer item, which does nothing once `job` is not the
            current job any more (given up, timed out, or closed): its late items,
            a killed build's answer for one, are dropped here, in one place."""

            def run() -> None:
                if job is self._job:
                    step(job)

            return run

        def _expired(job: Compactor.Job) -> None:
            """The timeout's item: kill the build and give up, unless it answered already."""
            if job.future.done():
                # The build finished as the timer fired: its answer is posted (or
                # about to be, the callback runs right after the result is set),
                # and wins.
                return
            # The pool is killed, not asked: a hung child answers nothing, and
            # killing it is the only way to get its worker back. A fresh pool
            # is made at the next job.
            self._discard_executor()
            _given_up(job.start, f"ran past its timeout of {self._timeout_s}s; its child killed")

        def _built(job: Compactor.Job) -> None:
            """The build's answer: open the job and queue its first slice, or give up."""
            job.timer.cancel()
            try:
                built = job.future.result()
            except BaseException as error:  # noqa: BLE001 (gives up the build)
                # BaseException, not Exception: what a build's future holds is the
                # child's to raise (a KeyboardInterrupt from a Ctrl-C that
                # reached it, a SystemExit), never the writer's, and nothing a
                # build does may end the writer thread. BrokenProcessPool (the
                # child died: killed, out of memory, a crash) leaves the pool
                # unusable, so it is replaced; any other error (WALCorrupted,
                # CompactionFailed, a file retention deleted) came from the build
                # itself, in a sound pool.
                if isinstance(error, BrokenExecutor):
                    self._discard_executor()
                _given_up(job.start, f"failed in its build ({error!r})")
                return
            if not self._store.compaction_begin(job.start):
                _given_up(job.start, "was cancelled: its segment is no longer compactable")
                return
            job.built = built
            self._post(_step(job, _slice))

        def _slice(job: Compactor.Job) -> None:
            """Append the next slice: as many records as fit in `slice_bytes`, at least one.

            At least one, so a record larger than the slice (up to 64 KiB plus
            its header) is still written, alone. Then the next slice or the
            commit, posted: a batch that waits is written first."""
            records = job.built.records
            end, size = job.at, 0
            while end < len(records):
                size += HEADER_SIZE + len(records[end][1])
                if end > job.at and size > self._slice_bytes:
                    break
                end += 1
            if not self._store.compaction_write(job.start, records[job.at : end]):
                _given_up(job.start, "was cancelled: retention deleted its segment")
                return
            job.at = end
            self._post(_step(job, _slice if end < len(records) else _commit))

        def _commit(job: Compactor.Job) -> None:
            if not self._store.compaction_commit(job.start, job.built.physical_hash):
                # Retention deleted the segment, or the `.col` did not seal: not
                # to the builder's hash, or its header's chain hash is not the
                # one the manifest lists (the `.seg` the child read is not the
                # segment). The store aborted the job then: `.col` deleted,
                # `.seg` kept.
                _given_up(job.start, "was cancelled at its commit")
                return
            self._job = None
            self.maybe_start()

        def _given_up(start: int, why: str) -> None:
            """Drop the job: a WARNING, the retry delay if the same segment is next, then
            the next trigger.

            A WARNING, never a fail-stop: the `.seg` is as it was before the job
            (the job wrote only its `.col`), and the WAL has nothing of the job
            but, maybe, a partial `.col` the store already deleted (a cancelled
            job's) or the next recovery will. As it was is not always valid: a
            `.seg` older than the hot tail that a local start never read may be
            the damage the build failed on, which then repeats at every retry
            until retention deletes the segment; `gregoreo verify` names it
            (gregoreo/ingest/docs/gotchas.md, "A damaged `.seg` older than the hot
            tail holds up compaction, not the start").
            Options were an ERROR (nothing is lost, and nobody must act unless
            it repeats; a monitor can count these lines) or silence (a segment
            that never compacts would go unnoticed: the disk it costs is the
            point of compaction).

            The delay is for the segment that failed: it keeps one that fails
            every time from a hot loop of builds. When retention deleted it
            meanwhile (a cancelled job, or a build that found its file gone),
            the next compactable segment is another one, with nothing against
            it, and starts now. Options were the delay after every job given
            up (what this did first: a LazyFS run with a 2 s TTL, where a
            spawned child's first start outlived its segment, then compacted
            nothing for a minute while retention deleted the backlog) or this.
            """
            retry = self._store.compactable() == start
            if retry:
                count, size = self._store.compaction_backlog()
                outcome = (
                    f"the segment stays WAL, retried in {self._retry_after_s}s; "
                    f"the backlog it holds up, itself included: {count} segments "
                    f"({size} bytes) not compacted"
                )
            else:
                outcome = "the segment is gone (retention), the next one starts"
            logger.warning("compaction of segment %d %s; %s", start, why, outcome)
            self._job = None
            if retry:
                self._retry_at = self._clock() + self._retry_after_s
            # Posted, not called: a retry with no delay (retry_after_s 0, which
            # tests use) of a build that fails at once would otherwise recurse
            # here until RecursionError, which the writer takes for a log
            # failure. As an item, each try is one writer step, with batches
            # between, on a flat stack.
            self._post(self.maybe_start)

        try:
            if self._executor is None:
                self._executor = self._executor_factory()
            future = self._executor.submit(
                self._build, self._segment_path(start), self._log_id, start
            )
        except Exception as error:  # noqa: BLE001 (gives up the build)
            # The child could not even start (EAGAIN, ENOMEM, EMFILE from
            # spawning it; a pool that refuses work). Nothing ran and the
            # WAL is untouched: a failed build, not a failed log, and the
            # pool is suspect, so it goes.
            self._discard_executor()
            _given_up(start, f"could not start its build ({error!r})")
            return
        job = Compactor.Job(start, future)
        self._job = job
        # The timeout's watchdog: a timer thread that, when it fires, only
        # posts; the writer then decides (see _expired). Options were a
        # thread blocked in future.result(timeout) per job (the same thread,
        # less plainly) or killing the pool from the timer's thread (state
        # touched off the writer thread, raced by the build's own answer).
        job.timer = self._timer(self._timeout_s, self._post, (_step(job, _expired),))
        job.timer.daemon = True
        job.timer.start()
        # From the pool's thread (or here, if the future is done already):
        # only a post, so the answer is handled on the writer thread.
        future.add_done_callback(lambda _: self._post(_step(job, _built)))

    def close(self) -> None:
        """Stop starting jobs, and end the child: after the writer stopped.

        A job's steps still queued are dropped (they find no job); its
        partial `.col`, if begun, is deleted by the next start's recovery
        (finish_recovery), as after a crash. A build in flight is killed with
        its process: `ingest` must not wait minutes for it to exit."""
        self._closed = True
        if self._job is not None:
            self._job.timer.cancel()
            self._job = None
        self._discard_executor()

    def _discard_executor(self) -> None:
        """Drop the pool, killing its worker if it is a process: never waits for it."""
        executor, self._executor = self._executor, None
        if isinstance(executor, ProcessPoolExecutor):
            # kill_workers (3.14): SIGKILL to every worker, then shutdown
            # without waiting. A plain shutdown would wait for the build
            # running there, which may be the hung one.
            executor.kill_workers()
        elif executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)


def disk_compactor(
    store: TimeSeriesStore, data: str | os.PathLike[str]
) -> Callable[[Post], Compactor]:
    """`ingest`'s Compactor for a store on a DiskMedium in `data`, given the writer's post.

    The builder reads `<data>/wal/<start>.seg`, the file the medium wrote,
    by an absolute path: the child is another process, and must not depend
    on sharing this one's working directory."""
    root = os.path.abspath(data)

    def _path_in(start: int) -> str:
        return os.path.join(root, segment_name(start))

    def make(post: Post) -> Compactor:
        return Compactor(store, post, segment_path=_path_in, log_id=store.log_id)

    return make
