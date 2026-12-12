"""One writer thread that owns the store and merges the requests waiting for it.

docs/adr/0033, "Writer thread". HTTP threads decode their requests and
`submit` the samples; one thread takes everything that waits, makes it one
`append_batch`, and answers each request with its own part of the result.

Why one writer that merges, and not the other two options (the user picked
this one, spec "Requests in parallel"):
- A lock around the store, each request its own `append_batch`: the simplest,
  but every request pays a sync of its own. With 16 senders that is 16 syncs
  where one would do, and a sync is most of what an append costs.
- asyncio in one thread: the sync blocks the loop, so nothing is decoded
  while it runs. Moving the sync to an executor makes it this design, with an
  event loop around it.
- This: requests that arrive while a sync runs share the next one, and
  decoding overlaps the sync, because `fsync` and socket reads release the
  GIL. The store stays single-threaded and deterministic for any batch it is
  given; only how requests are grouped depends on timing, and the tests
  prove that grouping changes nothing a check decides or a sender hears
  (tests/test_writer.py, the merged-equals-sequential machine).

Every store call is made on the writer thread, including `deliver()`,
retention and the roll, which run inside `append_batch`, the view `/status`
reads (`status`), and the final `close()`.

`/status` (docs/superpowers/specs/2026-12-11-problems-as-facts-design.md):
the writer publishes an immutable StatusView in `status` once at start and
after every batch, by swapping one reference; the HTTP handler reads that
attribute and never the store. Every delivery round runs inside a batch
(append_batch ends with deliver()), and the writer runs no store work of its
own between batches (no timer, no idle round), so "after every batch" is
after every round as well. Options were:
- asking through the writer's queue: the answer would be 503 exactly when
  the queue is full, the moment one wants it most, and it would wait behind
  a slow notify();
- a lock the handler shares with the writer: it breaks the single-writer
  rule (the store is called from one thread), and also waits behind notify();
- this: no lock, no request. Reading and swapping a reference is atomic in
  CPython (and the view is immutable, so a reader never sees half of one).
  The price: the view may be one batch old, and says so with `as_of_lsn`; a
  writer stuck in notify() publishes nothing, so `as_of_lsn` stops moving
  while /status keeps answering, which is what a monitor watches for.

How stale, against what: `durable_lsn` is not the view's but `Writer.durable_lsn`,
an int the store sets through `on_durable` as soon as a batch's records are
synced and applied, before its delivery round, and again when a roll's
snapshot record is synced (in the store's deliver, which batches and drops
end in: a restart counts that record too). So while notify() hangs,
`durable_lsn` has moved past the stuck batch and `as_of_lsn` has not: the gap
is the staleness. Options were:
- keeping the two equal (both from the view): honest but useless, the
  staleness would show in neither, and the field would say nothing;
- a wall-time `as_of` (when the view was published): a monitor would need a
  clock and a threshold, and an idle store (no writes, a view hours old) would
  look exactly like a stuck one;
- this: two LSNs, comparable with each other and with every problem's id,
  equal when the writer is idle or done, apart only while work is durable but
  not yet in a view.
No torn read: rebinding an int attribute is atomic in CPython (the reader
gets the old int or the new one). Nor a view ahead of `durable_lsn`: the
writer sets `durable_lsn` before it publishes the view built from it, and the
handler reads the view first, then `durable_lsn`, so what it reads is at least
the view's.

Fail-stop: when `append_batch` raises, the log failed (it rejects bad
samples one by one and never raises for them). A merged batch spans several
records, each synced before the next, so some of it may be durable and
applied while the rest is not: memory is half applied, and only recovery
from the WAL makes it consistent again. Any other error on the writer thread
(a bug: in splitting the result, say) is treated the same, since the store
may have applied part of the batch. So every waiting request gets 503,
nothing more is taken, and the process exits (`on_fatal`). The supervisor
restarts it (ADR 0020), recovery replays the WAL, and senders resend, which
is idempotent (a resent sample is a duplicate). The option of carrying on
was rejected: a store that answers from half-applied memory can decide
alerts on data the WAL doesn't have.
"""

import logging
import os
import queue
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any

from gregoreo.application import TimeSeriesStore
from gregoreo.application.store import BatchResult
from gregoreo.domain.problems import StatusView

logger = logging.getLogger(__name__)

# How many requests may wait for the writer; one more is answered 503 at
# once. It bounds memory: each waiting request holds its decoded samples
# (up to MAX_DECOMPRESSED of protobuf, or MAX_BODY of text, both enforced
# by http_ingest before decoding; several times that as Python objects),
# so the bound is the queue, not the number of HTTP threads. 64: Prometheus'
# default `max_shards` is 50, each shard with one request in flight, so every
# shard of one busy sender can wait at once. The trade-off: higher holds more
# memory while the log stalls, lower makes senders back off (503, then a
# resend) sooner.
MAX_QUEUE = 64

# How many samples the writer merges into one batch before it stops taking
# more. It bounds the latency of the requests in a batch: they are answered
# when all of it is durable and checked, and a batch is cut into records of at
# most 64 KiB (about 2,600 samples each), each synced before the next. 50,000
# samples is about 20 records, so 20 syncs before the first request in it
# hears back. A request is never cut, so a batch passes the cap by less than
# one request. Higher shares more syncs per answer; lower answers sooner.
MAX_BATCH_SAMPLES = 50_000

type Samples = Sequence[tuple[Any, int, float]]


class Unavailable(Exception):
    """Not written, and nothing is wrong with the request: resend it later (503)."""


class QueueFull(Unavailable):
    """`max_queue` requests already wait for the writer."""


class LogFailed(Unavailable):
    """The log failed under a batch; the process is about to exit (fail-stop)."""


class Stopped(Unavailable):
    """The writer is stopping and takes no more requests."""


def admit_every_request() -> None:
    """`before_submit`'s default: refuse nothing."""


def exit_process() -> None:  # pragma: no cover (it would end the test run, ruling R3)
    """Fail-stop's default: exit at once with EX_SOFTWARE (70), so the supervisor restarts us.

    `os._exit`, not `sys.exit`: it is called on the writer thread, where
    SystemExit would only end that thread, and it runs no cleanup that could
    touch the store, whose memory is no longer trusted."""
    os._exit(70)


@dataclass(slots=True)
class _Request:
    samples: Samples
    future: Future[BatchResult]


class Writer:
    """The one thread that calls the store. See the module docstring."""

    def __init__(
        self,
        store: TimeSeriesStore,
        max_queue: int = MAX_QUEUE,
        max_batch_samples: int = MAX_BATCH_SAMPLES,
        on_fatal: Callable[[], None] = exit_process,
        before_submit: Callable[[], None] = admit_every_request,
    ) -> None:
        """`on_fatal` is called on the writer thread after a log failure, once every
        waiting request has its LogFailed; tests inject one that doesn't exit.

        `before_submit` is a test hook, called at the start of every `submit`:
        what it raises (an `Unavailable`) is the request's answer, a 503, and
        the request is not queued. The container tests use it to make gregoreo
        answer 503 for a while, and watch a real Prometheus or vmagent retry
        (tests/containers). Why a hook in production code: the options were
        stopping the server (a refused connection, which is another path in
        the sender: a network error, not a 503), a proxy container in front
        of gregoreo (one more image to pin, and the 503 would not come from
        gregoreo's own code), or this, an injected callable that defaults to
        doing nothing. The cost on the hot path is one call of an empty
        function per request, not per sample."""
        if max_queue < 1:
            # queue.Queue(0) means no bound at all: the bound on memory would
            # silently be gone, so a queue that holds nothing is refused.
            raise ValueError(f"max_queue must be at least 1, not {max_queue}")
        self.max_queue = max_queue
        self.max_batch_samples = max_batch_samples
        self._store = store
        self._on_fatal = on_fatal
        self._before_submit = before_submit
        # Bounded, so a stalled log turns into 503s instead of unbounded memory.
        self._queue: queue.Queue[Any] = queue.Queue(max_queue)
        # Why a lock: a submit must not slip into the queue after stop() or a
        # failure drained it, or it would wait for an answer nobody gives.
        # Taken only to check the refusal and enqueue, never around a write.
        self._lock = threading.Lock()
        self._refusal: type[Unavailable] | None = None  # set: every new request gets one
        self._reason = ""
        self._thread: threading.Thread | None = None
        self._stopped = False
        # What stop() puts on the queue to wake a writer blocked waiting for
        # work: an empty request, not a marker object. Why: the writer may
        # also meet it while gathering a batch, or a failure may drain it, and
        # as a request it needs no case of its own there (it adds no samples
        # and its answer goes nowhere). A marker would need a branch in each
        # place, taken only when stop() races the writer, so untestable.
        self._wake = _Request((), Future())
        # The view /status reads, the last one published: None until start()
        # (or the first pump_once) publishes one. See the module docstring.
        self.status: StatusView | None = None
        # The newest durable LSN the store told of (on_durable), or the last
        # view's: see the module docstring. -1 until then.
        self.durable_lsn = -1
        self._watching = False
        self._started = threading.Event()
        self._start_error: Exception | None = None

    def submit(self, samples: Samples) -> Future[BatchResult]:
        """Queue one request's samples; the future gets its part of the batch result.

        Raises what `before_submit` raises, QueueFull when `max_queue` requests
        already wait, and the refusal in force once the writer stopped or the
        log failed. The future raises
        LogFailed or Stopped if the request was queued but never written.
        """
        self._before_submit()
        future: Future[BatchResult] = Future()
        with self._lock:
            if self._refusal is not None:
                raise self._refusal(self._reason)
            try:
                self._queue.put_nowait(_Request(samples, future))
            except queue.Full:
                raise QueueFull(
                    f"the writer's queue is full ({self.max_queue} requests wait)"
                ) from None
        return future

    def start(self) -> None:
        """Start the writer thread; returns once it has published the first view
        (or, if that failed, once the thread has closed the store).

        Waits for it so that a server started after this never meets a
        writer with no view yet: `status` is set from here on. The first view
        is computed on the writer thread like every other, which owns the
        store from here on. If computing it raises (a bug), the thread
        closes the store and ends, every request is refused, and so is this
        call: a process that cannot say its status does not start serving."""
        # Daemon: a process that exits without stop() (a crash in main) must not
        # hang on a writer waiting for work. Killed mid-write, the WAL recovers
        # as from any crash.
        self._thread = threading.Thread(target=self._run, name="gregoreo-writer", daemon=True)
        self._thread.start()
        self._started.wait()
        if self._start_error is not None:
            raise self._start_error

    def stop(self) -> None:
        """Answer 503 to whatever waits, let the batch being written finish, then
        close the store (on the writer thread, if it was started)."""
        if self._stopped:
            return
        self._stopped = True
        self._refuse(Stopped, "gregoreo is stopping")
        # Drained here, before the join: a request waiting behind a long batch
        # hears 503 now, not after it. The writer may take some of them first,
        # and then writes and answers them: either answer is a true one.
        self._drain()
        self._queue.put_nowait(self._wake)  # never full: just drained, and nobody may add
        if self._thread is None:
            self._store.close()
        else:
            self._thread.join()

    def pump_once(self) -> bool:
        """Write one batch of what waits, on the calling thread; False if nothing waits.

        For tests, which drive the writer step by step instead of starting
        its thread. The same code as the thread's loop, minus the wait."""
        try:
            first = self._queue.get_nowait()
        except queue.Empty:
            return False
        self._watch()
        self._write(first)
        return True

    def _watch(self) -> None:
        """Have the store tell `durable_lsn` (on_durable), once, from the thread that
        writes: the writer thread, or a test's pumping one. Not in __init__,
        which runs on the caller's thread: the store is the writer's only
        from start() on."""
        if not self._watching:
            self._watching = True
            self._store.on_durable(self._durable)

    def _durable(self, lsn: int) -> None:
        self.durable_lsn = lsn

    def _publish(self) -> None:
        view = self._store.status_view()
        # durable_lsn first, then the view: see the module docstring.
        self.durable_lsn = max(self.durable_lsn, view.durable_lsn)
        self.status = view

    def _run(self) -> None:
        try:
            self._watch()
            self._publish()
        except Exception as error:
            self._refuse(Stopped, f"the writer could not start ({error!r})")
            self._start_error = error
            # Closed before start() hears of it: it must not return while
            # this thread still holds the store.
            try:
                self._store.close()
            finally:
                self._started.set()
            return
        self._started.set()
        try:
            # Checked before each wait, so a stop() or a failure during a batch
            # ends the loop after it; a stop() while waiting wakes it up.
            while self._refusal is None:
                item = self._queue.get()
                if item is self._wake:
                    break
                # A request taken while stop() drains: written and answered as usual.
                self._write(item)
        finally:
            self._store.close()

    def _gather(self, batch: list[_Request]) -> None:
        """Add to `batch` whatever else waits, until it reaches the cap.

        In place, so that if this raises, every request already taken off the
        queue is still in `batch` and gets its 503."""
        count = sum(len(r.samples) for r in batch)
        while count < self.max_batch_samples:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                break
            batch.append(item)
            count += len(item.samples)

    def _write(self, first: _Request) -> None:
        """`first` and whatever else waits, as one batch; every request answered."""
        batch = [first]
        # Everything in here, not only append_batch: an error in gathering,
        # splitting or answering (a bug) would otherwise end the writer thread
        # with no refusal set, and every later request would wait for ever.
        # Options were to log and carry on (the store may have applied part
        # of the batch, the same half-applied memory as a failed write) or
        # to treat it as one (this): fail-stop, and recovery from the WAL.
        try:
            self._gather(batch)
            result = self._store.append_batch([s for r in batch for s in r.samples])
            # Published before any request hears back: a sender that got its
            # answer and then reads /status sees its batch in the view.
            self._publish()
            start = 0
            for request in batch:
                end = start + len(request.samples)
                request.future.set_result(_part(result, start, end))
                start = end
        except Exception as error:
            self._fail(batch, error)

    def _fail(self, batch: list[_Request], error: Exception) -> None:
        logger.critical("the writer failed under a batch; exiting", exc_info=error)
        self._refuse(LogFailed, f"the log failed ({error!r}); gregoreo exits, resend later")
        for request in batch:
            if not request.future.done():  # those answered before the error keep their answer
                request.future.set_exception(self._unavailable(error))
        self._drain(error)
        self._on_fatal()

    def _refuse(self, refusal: type[Unavailable], reason: str) -> None:
        with self._lock:
            if self._refusal is None:  # the first refusal stands: a failure, then a stop
                self._refusal, self._reason = refusal, reason

    def _unavailable(self, cause: Exception | None = None) -> Unavailable:
        # One per request: an exception raised in several threads at once
        # would have its traceback rewritten by each.
        assert self._refusal is not None
        error = self._refusal(self._reason)
        error.__cause__ = cause
        return error

    def _drain(self, cause: Exception | None = None) -> None:
        while True:
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                return
            item.future.set_exception(self._unavailable(cause))


def _part(result: BatchResult, start: int, end: int) -> BatchResult:
    """The result of samples [start, end) of a merged batch, indexed as their request."""
    return BatchResult(
        result.lsns[start:end],
        tuple((i - start, e) for i, e in result.rejected if start <= i < end),
        tuple(i - start for i in result.duplicates if start <= i < end),
        tuple(i - start for i in result.not_leader if start <= i < end),
    )
