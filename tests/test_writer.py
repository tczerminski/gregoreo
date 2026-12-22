"""One writer thread that merges requests (docs/adr/0033, "Writer thread").

What is pinned here:
- grouping changes nothing: a state machine sends the same requests to a
  store one by one and, through the writer, merged in any consecutive groups;
- with real threads, every request is answered once, and never before its
  samples are durable;
- the 503s: a full queue, a failed log (fail-stop), a stopping writer;
- the store is called from the writer thread only.

No test waits by sleeping: a gate in the store holds the writer where a test
needs it, and events, semaphores and joins say when the other side got there.
"""

import contextlib
import dataclasses
import functools
import logging
import os
import socket
import struct
import threading
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Future
from http.server import HTTPServer, ThreadingHTTPServer
from pathlib import Path
from typing import Any, override

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant

import gregoreo.facts.infrastructure.wal as wal_module
from gregoreo.facts.domain import HAConfigApplied, HALeaderChanged, SampleAppended, SeriesDefined
from gregoreo.facts.domain.checks import Check, Notification, Samples
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.ha import HAConfig
from gregoreo.facts.domain.problems import StatusView
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.adapters.remote_write.http_ingest import (
    PATH,
    TextParser,
    handler,
    serve,
)
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure.writer import (
    MAX_BATCH_SAMPLES,
    MAX_QUEUE,
    LogFailed,
    QueueFull,
    Stopped,
    Unavailable,
    Writer,
)
from tests import medium_tools
from tests.drawn_types import rule
from tests.stores import disk_events, fd_path, open_disk_store, open_test_store, tenant_log
from tests.test_broad_handlers import Dies


def published(writer: Writer) -> StatusView | None:
    """The view the writer has published now. A call, not `writer.status`
    read in place: mypy keeps an attribute narrowed (to None, after a test
    asserts nothing is published yet) across the calls that publish one."""
    return writer.status


CPU = {"__name__": "cpu"}
WAIT = 10  # seconds: only ever reached when a test is already failing


def _checks() -> list[Check]:
    return [
        Check("hot", CPU, 70.0, independent_by=["host"]),
        Check("late", CPU, 50.0, debounce=Samples(2)),
    ]


class _Recorder:
    """A notifier that records what it was given; refuses everything while `down`."""

    def __init__(self) -> None:
        self.sent: list[Notification] = []
        self.down = False

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        if self.down:
            raise RuntimeError("notifier is down")
        self.sent.append(notification)
        return ()


class _Gated:
    """A store whose first `append_batch` waits for `release`, and calls `then` after it.

    How a test holds the writer thread in the middle of a batch: requests
    sent meanwhile wait in the queue, so the next batch merges them.
    """

    def __init__(self, store: Writer.Store, then: Callable[[], None] = lambda: None) -> None:
        self.store = store
        self.entered = threading.Event()
        self.release = threading.Event()
        self._then = then
        self._first = True

    def append_batch(self, samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
        if not self._first:
            return self.store.append_batch(samples)
        self._first = False
        self.entered.set()
        assert self.release.wait(WAIT), "the test never released the writer"
        result = self.store.append_batch(samples)
        self._then()
        return result

    def status_view(self) -> StatusView:
        return self.store.status_view()

    def on_durable(self, callback: Callable[[int], None]) -> None:
        self.store.on_durable(callback)

    def close(self) -> None:
        self.store.close()


@pytest.fixture
def submitted(monkeypatch: pytest.MonkeyPatch) -> threading.Semaphore:
    """A semaphore released once per request the server has queued for the writer."""
    queued = threading.Semaphore(0)
    original = Writer.submit

    def counting(self: Writer, samples: Sequence[tuple[Any, int, float]]) -> Future[BatchResult]:
        future = original(self, samples)
        queued.release()
        return future

    monkeypatch.setattr(Writer, "submit", counting)
    return queued


def _wait_for(semaphore: threading.Semaphore, n: int) -> None:
    for _ in range(n):
        assert semaphore.acquire(timeout=WAIT), "a request never reached the writer"


@contextlib.contextmanager
def serving_store(
    store: object, **options: Any
) -> Iterator[tuple[str, HTTPServer, threading.Thread]]:
    """`ingest` on a free port in a thread; shut down and joined on exit.

    `store` is a store or a double of what the writer reads of one (a
    `Writer.Store`, or a spy that answers any member): `serve` hands it to
    its writer as it is, through the thread's arguments.

    `on_fatal` defaults to doing nothing here: a test that fails while it
    holds the writer must fail, not exit the test run (the default)."""
    options.setdefault("on_fatal", lambda: None)
    started = threading.Event()
    box: dict[str, HTTPServer] = {}

    def ready(server: HTTPServer) -> None:
        box["server"] = server
        started.set()

    thread = threading.Thread(
        target=serve, args=(store,), kwargs={"port": 0, "ready": ready, **options}, daemon=True
    )
    thread.start()
    assert started.wait(WAIT), "server did not start"
    server = box["server"]
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", server, thread
    finally:
        server.shutdown()
        thread.join(WAIT)
        assert not thread.is_alive(), "serve did not return"


def post_body(url: str, body: str) -> tuple[int, str]:
    req = urllib.request.Request(url + PATH, data=body.encode(), method="POST")
    try:
        with urllib.request.urlopen(req, timeout=WAIT) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        with e:  # its body is a temporary file: closed, not left to the collector
            return e.code, e.read().decode()


def _in_thread[T](target: Callable[..., T], *args: object) -> tuple[threading.Thread, list[T]]:
    """Run `target(*args)` in a thread; returns (thread, a box its result lands in)."""
    box: list[T] = []
    thread = threading.Thread(target=lambda: box.append(target(*args)), daemon=True)
    thread.start()
    return thread, box


def _join(thread: threading.Thread) -> None:
    thread.join(WAIT)
    assert not thread.is_alive(), "a request was never answered"


# --- grouping changes nothing (the central property) -------------------------------


def _outcome(result: BatchResult) -> tuple[Any, ...]:
    """A request's answer without LSNs: those depend on grouping by design.

    Which samples were written, which were duplicates, which a non-leader's
    (docs/adr/0034), and why each rejected one was: everything the HTTP
    answer is made of.
    """
    return (
        tuple(lsn is not None for lsn in result.lsns),
        tuple((i, type(e).__name__, str(e)) for i, e in result.rejected),
        result.duplicates,
        result.not_leader,
    )


_DATA = SeriesDefined | SampleAppended | HALeaderChanged | HAConfigApplied


def _data(store: TimeSeriesStore) -> list[Any]:
    """The data events in order, the HA leader changes and configuration included
    (an HA configuration without its wall-clock time: when each store opened)."""
    return [
        dataclasses.replace(r.event, at=0) if isinstance(r.event, HAConfigApplied) else r.event
        for r in tenant_log(store).replay(0)
        if isinstance(r.event, _DATA)
    ]


def _decided(store: TimeSeriesStore, recorder: _Recorder) -> list[Any]:
    """Every transition decided so far (sent, then owed), each with the sample that caused it."""
    caused_by = {r.lsn: r.event for r in tenant_log(store).replay(0)}
    return [
        (dataclasses.replace(n, lsn=0), caused_by[n.lsn]) for n in (*recorder.sent, *store.pending)
    ]


# Hosts h0-h2, a time a little before or after the machine's clock, a value
# on either side of both checks' thresholds: requests that define series,
# repeat samples (duplicates), go back in time and conflict (rejections).
# And who sent it (docs/adr/0034): no HA pair, replica a or b of cluster
# prod, or a sender with the cluster label alone (rejected); a replica
# silent for two sends is taken over from, so leaders change often.
_SENDERS = ["", "a", "b", "lone"]
_SAMPLE = st.tuples(
    st.integers(0, 2),
    st.integers(-2, 1),
    st.sampled_from([10.0, 60.0, 99.0]),
    st.sampled_from(_SENDERS),
)
_REQUEST = st.lists(_SAMPLE, max_size=4)
_HA = HAConfig(failover_timeout_ms=3)


def _labels(host: int, sender: str) -> dict[str, str]:
    labels = {**CPU, "host": f"h{host}"}
    if sender:
        labels["gregoreo_cluster"] = "prod"
    if sender in ("a", "b"):
        labels["__replica__"] = sender
    return labels


class MergedEqualsSequential(RuleBasedStateMachine):
    """Store A gets each request alone; store B gets the same requests through the
    writer, each group Hypothesis picks merged into one `append_batch` (or a few,
    when a group is over the writer's cap of 5 samples). Same checks, same input.

    Equal: the data events in order (HA leader changes and configuration
    included), every decided transition with the sample that caused it, each
    request's answer, and what was delivered by the end.

    Not compared, because grouping legitimately changes them: `Delivered`
    records (one per delivery round, and B has fewer rounds), record
    boundaries (a merged batch is cut into 64 KiB records at other places),
    LSNs (they follow from the boundaries), rolls and where snapshots fall
    (they happen between batches). None of these is something a check
    decides from or a sender is told.
    """

    def __init__(self) -> None:
        super().__init__()
        self.recorders = [_Recorder(), _Recorder()]
        self.a, self.b = (
            open_test_store(MemoryMedium(), _checks(), r, ha=_HA) for r in self.recorders
        )
        self.writer = Writer(self.b, max_batch_samples=5)
        self.t = 0

    @rule(group=st.lists(_REQUEST, min_size=1, max_size=4))
    def send(self, group: list[list[tuple[int, int, float, str]]]) -> None:
        self.t += 2
        requests = [
            [(_labels(h, sender), self.t + dt, value) for h, dt, value, sender in request]
            for request in group
        ]
        alone = [_outcome(self.a.append_batch(request)) for request in requests]
        futures = [self.writer.submit(request) for request in requests]
        while not all(f.done() for f in futures):
            assert self.writer.pump_once(), "requests queued, yet nothing to pump"
        assert [_outcome(f.result()) for f in futures] == alone

    @rule()
    def notifier_goes_down_or_up(self) -> None:
        for recorder in self.recorders:
            recorder.down = not recorder.down

    @invariant()
    def the_same_data_and_decisions(self) -> None:
        assert _data(self.b) == _data(self.a)
        assert _decided(self.b, self.recorders[1]) == _decided(self.a, self.recorders[0])

    @override
    def teardown(self) -> None:
        for recorder, store in zip(self.recorders, (self.a, self.b), strict=True):
            recorder.down = False
            store.deliver()
        a, b = ([dataclasses.replace(n, lsn=0) for n in r.sent] for r in self.recorders)
        assert set(b) == set(a)
        self.a.close()
        self.writer.stop()


test_merged_requests_equal_sequential_requests = MergedEqualsSequential.TestCase
test_merged_requests_equal_sequential_requests.settings = settings(
    max_examples=60, stateful_step_count=15, deadline=None
)


def test_a_request_is_answered_with_its_own_part_of_the_batch() -> None:
    store = open_memory_store(MemoryMedium())
    writer = Writer(store)
    first = writer.submit([(CPU, 5, 1.0), (CPU, 4, 1.0)])  # the second is out of order
    second = writer.submit([(CPU, 5, 1.0), (CPU, 6, 1.0), (CPU, 3, 1.0)])
    assert writer.pump_once()
    one, two = first.result(), second.result()
    assert one.lsns[0] is not None
    assert one.lsns[1] is None
    assert [i for i, _ in one.rejected] == [1]
    assert two.duplicates == (0,)
    assert two.lsns[1] is not None
    assert [i for i, _ in two.rejected] == [2]  # its own index, not the batch's
    writer.stop()


def test_a_request_hears_of_its_own_non_leader_samples() -> None:
    store = open_memory_store(MemoryMedium(), ha=_HA)
    writer = Writer(store)
    first = writer.submit([(_labels(0, "a"), 1, 1.0), (_labels(0, "b"), 2, 1.0)])
    second = writer.submit([(_labels(1, "b"), 2, 1.0), (_labels(1, "a"), 2, 1.0)])
    assert writer.pump_once()
    assert first.result().not_leader == (1,)
    assert second.result().not_leader == (0,)  # its own index, not the batch's
    writer.stop()


def test_a_batch_takes_what_waits_up_to_the_cap() -> None:
    calls = []
    store = open_memory_store(MemoryMedium())

    class Counting:
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            batch = list(samples)
            calls.append(len(batch))
            return store.append_batch(batch)

        def status_view(self) -> StatusView:
            return store.status_view()

        def on_durable(self, callback: Callable[[int], None]) -> None:
            store.on_durable(callback)

        def close(self) -> None:
            store.close()

    writer = Writer(Counting(), max_batch_samples=3)
    for t in range(4):
        writer.submit([(CPU, 2 * t, 1.0), (CPU, 2 * t + 1, 1.0)])
    while writer.pump_once():
        pass
    # 2 + 2 reaches the cap of 3: the third request waits for the next batch.
    # One request is never cut, so a batch is over the cap by less than one.
    assert calls == [4, 4]
    writer.stop()


def test_the_defaults() -> None:
    writer = Writer(open_memory_store(MemoryMedium()))
    assert (writer.max_queue, writer.max_batch_samples) == (MAX_QUEUE, MAX_BATCH_SAMPLES)
    assert (MAX_QUEUE, MAX_BATCH_SAMPLES) == (64, 50_000)  # the values writer.py argues for
    writer.stop()


def test_the_status_view_is_published_after_every_batch() -> None:
    store = open_memory_store(MemoryMedium())
    writer = Writer(store)
    assert published(writer) is None  # not started, nothing pumped: nothing published
    future = writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once()
    [lsn] = future.result().lsns
    status = published(writer)
    assert status is not None
    assert status == store.status_view()
    assert status.as_of_lsn == lsn
    published_view = status
    writer.submit([(CPU, 1, 1.0)])  # a duplicate: nothing written, a view all the same
    assert writer.pump_once()
    assert writer.status == published_view
    assert writer.status is not published_view
    assert writer.durable_lsn == lsn
    writer.stop()


def test_start_publishes_a_view_before_it_returns() -> None:
    medium = MemoryMedium()
    with open_memory_store(medium) as store:
        [lsn] = store.append_batch([(CPU, 1, 1.0)]).lsns
    assert lsn is not None
    writer = Writer(open_memory_store(medium.crash()))
    writer.start()
    try:
        # On the writer thread, and before start() returns: a server started
        # after it never finds no view to answer /status with.
        assert writer.status is not None
        assert writer.status.as_of_lsn >= lsn
    finally:
        writer.stop()


def test_a_first_view_that_fails_fails_start() -> None:
    closed = threading.Event()

    class Store(Writer.Store):
        @override
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            raise AssertionError("no batch before the writer started")

        @override
        def on_durable(self, callback: Callable[[int], None]) -> None:
            pass

        @override
        def status_view(self) -> StatusView:
            raise RuntimeError("a bug in the view")

        @override
        def close(self) -> None:
            closed.set()

    writer = Writer(Store())
    with pytest.raises(RuntimeError, match="a bug in the view"):
        writer.start()
    # Closed before start() returned, not some time after: no wait here.
    assert closed.is_set()
    with pytest.raises(Stopped):
        writer.submit([(CPU, 1, 1.0)])
    writer.stop()


# How long start() may take to hear that its writer thread is gone. Not a
# precondition: start() returns at once when it hears it; the bound only
# turns a start() that never returns into a failure instead of a hung gate.
_DEATH_HEARD_WITHIN = 30.0


def _start_failed(writer: Writer) -> tuple[list[BaseException | None], threading.Thread]:
    """What `writer.start()` raised (None if nothing), called on a thread of
    the test's own, and that thread; a start() still waiting after
    `_DEATH_HEARD_WITHIN` fails the test."""
    heard: list[BaseException | None] = []

    def call_start() -> None:
        try:
            writer.start()
        except BaseException as error:  # noqa: BLE001 (what start() raised is the test's to read)
            heard.append(error)
        else:
            heard.append(None)

    caller = threading.Thread(target=call_start, daemon=True)
    caller.start()
    caller.join(_DEATH_HEARD_WITHIN)
    assert not caller.is_alive(), "start() still waits for a writer thread that ended"
    return heard, caller


@pytest.mark.parametrize("death", [Dies("the thread is gone"), SystemExit(3)])
def test_start_hears_a_writer_thread_that_dies_of_any_kind(death: BaseException) -> None:
    # The first view's failure is one of any kind that ends the writer thread
    # before it publishes: start() raises it, never waits for ever.
    closed = threading.Event()

    class Store(Writer.Store):
        @override
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            raise AssertionError("no batch before the writer started")

        @override
        def on_durable(self, callback: Callable[[int], None]) -> None:
            pass

        @override
        def status_view(self) -> StatusView:
            raise death

        @override
        def close(self) -> None:
            closed.set()

    writer = Writer(Store())
    heard, _ = _start_failed(writer)
    assert heard == [death]
    # Closed before start() returned, and every request refused after.
    assert closed.is_set()
    with pytest.raises(Stopped):
        writer.submit([(CPU, 1, 1.0)])
    writer.stop()


def test_a_failed_start_closes_the_store_once_on_its_caller_and_keeps_a_failed_close() -> None:
    # The first view raises, and closing the store raises too. start() raises
    # the first view's error, the very object, with the close's failure kept
    # as its context rather than raised instead or dropped. The store is
    # closed once, on the thread that called start(), and a stop() after,
    # twice, closes nothing more.
    bug = RuntimeError("a bug in the view")
    close_failed = OSError("the close failed too")
    closes: list[threading.Thread] = []

    class Store(Writer.Store):
        @override
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            raise AssertionError("no batch before the writer started")

        @override
        def on_durable(self, callback: Callable[[int], None]) -> None:
            pass

        @override
        def status_view(self) -> StatusView:
            raise bug

        @override
        def close(self) -> None:
            closes.append(threading.current_thread())
            raise close_failed

    writer = Writer(Store())
    heard, caller = _start_failed(writer)
    assert heard == [bug]
    assert bug.__context__ is close_failed
    assert not bug.__suppress_context__
    assert closes == [caller]
    # Refused all the same, though the close failed.
    with pytest.raises(Stopped):
        writer.submit([(CPU, 1, 1.0)])
    writer.stop()
    writer.stop()
    assert closes == [caller]


class _Unprintable(Exception):
    """An error that cannot be put into words: its `repr` and `str` raise."""

    @override
    def __repr__(self) -> str:
        raise RuntimeError("a __repr__ that raises")

    @override
    def __str__(self) -> str:
        raise RuntimeError("a __str__ that raises")


def test_start_raises_a_first_view_error_that_cannot_be_put_into_words() -> None:
    # Whatever start() does with the first view's error to refuse the
    # requests, the error itself reaches start()'s caller, the very object,
    # and the store is closed once.
    bug = _Unprintable()
    closes: list[threading.Thread] = []

    class Store(Writer.Store):
        @override
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            raise AssertionError("no batch before the writer started")

        @override
        def on_durable(self, callback: Callable[[int], None]) -> None:
            pass

        @override
        def status_view(self) -> StatusView:
            raise bug

        @override
        def close(self) -> None:
            closes.append(threading.current_thread())

    writer = Writer(Store())
    heard, _ = _start_failed(writer)
    assert len(heard) == 1
    assert heard[0] is bug
    assert len(closes) == 1
    # The refusal names what failed by its type, which needs nothing of it.
    with pytest.raises(Stopped, match=r"\(_Unprintable\)"):
        writer.submit([(CPU, 1, 1.0)])
    writer.stop()


def test_a_view_that_fails_after_a_batch_is_fail_stop() -> None:
    store = open_memory_store(MemoryMedium())

    class Store:
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            return store.append_batch(samples)

        def on_durable(self, callback: Callable[[int], None]) -> None:
            store.on_durable(callback)

        def status_view(self) -> StatusView:
            raise RuntimeError("a bug in the view")

        def close(self) -> None:
            store.close()

    fatal = []
    writer = Writer(Store(), on_fatal=lambda: fatal.append(True))
    future = writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once()
    assert fatal == [True]
    with pytest.raises(LogFailed):
        future.result()
    writer.stop()


def test_pumping_an_empty_queue_does_nothing() -> None:
    writer = Writer(open_memory_store(MemoryMedium()))
    assert not writer.pump_once()
    writer.stop()


# --- real threads -------------------------------------------------------------------


def test_many_concurrent_clients_each_answered_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """16 clients x 50 requests. Each gets one answer, and when it does, its sample
    is in a record that was synced already.

    How "durable" is seen: the WAL's sync is wrapped to note the segment's
    size after each of its syncs (one segment from 0, and an LSN is a byte
    offset, so everything before that size is on disk; the catalog's and
    the audit's syncs are of other files). A client, once answered, reads
    the newest such point; the record holding its sample must start before
    it.
    """
    synced: list[int] = []
    sync = wal_module.sync

    def noting(fd: int) -> None:
        sync(fd)
        if fd_path(fd).endswith(".seg"):
            synced.append(os.fstat(fd).st_size)

    monkeypatch.setattr(wal_module, "sync", noting)
    path = tmp_path / "data"
    clients, requests = 16, 50
    answers: list[tuple[int, int, int, int]] = []  # client, request, status, synced then
    start = threading.Barrier(clients)

    def client(url: str, c: int) -> None:
        start.wait(WAIT)
        for r in range(requests):
            status, _ = post_body(url, f'load{{client="{c}"}} {r} {r + 1}\n')
            answers.append((c, r, status, synced[-1]))

    with serving_store(open_disk_store(path)) as (url, _, _):
        threads = [threading.Thread(target=client, args=(url, c)) for c in range(clients)]
        for t in threads:
            t.start()
        for t in threads:
            _join(t)

    assert sorted((c, r) for c, r, _, _ in answers) == [
        (c, r) for c in range(clients) for r in range(requests)
    ]
    assert {status for _, _, status, _ in answers} == {204}
    recorded = disk_events(path)
    client_of = {
        r.event.series_id: int(dict(r.event.labels.pairs)["client"])
        for r in recorded
        if isinstance(r.event, SeriesDefined)
    }
    written: dict[tuple[int, int], int] = {}  # (client, request) -> the LSN of its sample
    for r in recorded:
        if isinstance(r.event, SampleAppended):
            key = client_of[r.event.series_id], int(r.event.sample.value)
            assert key not in written, f"{key} written twice"
            written[key] = r.lsn
    assert len(written) == clients * requests
    for c, req, _, durable in answers:
        assert written[c, req] < durable, f"client {c} request {req} answered before its sync"


def test_full_queue_is_503(submitted: threading.Semaphore) -> None:
    store = open_memory_store(MemoryMedium())
    gated = _Gated(store)
    with serving_store(gated, max_queue=1) as (url, _, _):
        held, held_answer = _in_thread(post_body, url, "m 1 1")
        assert gated.entered.wait(WAIT)  # the writer holds the first request
        queued, queued_answer = _in_thread(post_body, url, "m 2 2")
        _wait_for(submitted, 2)  # the second fills the queue of one
        status, body = post_body(url, "m 3 3")
        assert status == 503
        assert "queue" in body
        gated.release.set()
        _join(held)
        _join(queued)
    assert held_answer[0][0] == queued_answer[0][0] == 204


def test_a_full_queue_refuses_at_once() -> None:
    writer = Writer(open_memory_store(MemoryMedium()), max_queue=1)
    writer.submit([(CPU, 1, 1.0)])
    with pytest.raises(QueueFull):
        writer.submit([(CPU, 2, 1.0)])
    writer.stop()


def test_before_submit_refuses_a_request_without_queueing_it() -> None:
    # The test hook the container tests use to make gregoreo answer 503 for a
    # while (tests/containers): what it raises is the request's answer, and
    # nothing of the request reaches the queue.
    refusing = True

    def before_submit() -> None:
        if refusing:
            raise Unavailable("held by a test")

    store = open_memory_store(MemoryMedium())
    writer = Writer(store, before_submit=before_submit)
    with pytest.raises(Unavailable, match="held by a test"):
        writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once() is False  # nothing was queued
    refusing = False
    future = writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once() is True
    assert future.result().lsns[0] is not None
    writer.stop()


def test_serve_answers_503_while_before_submit_refuses() -> None:
    refusing = threading.Event()
    refusing.set()

    def before_submit() -> None:
        if refusing.is_set():
            raise Unavailable("held by a test")

    with serving_store(open_memory_store(MemoryMedium()), before_submit=before_submit) as (
        url,
        _,
        _,
    ):
        status, body = post_body(url, "m 1 1")
        assert (status, body) == (503, "held by a test\n")
        refusing.clear()
        assert post_body(url, "m 1 1") == (204, "")


def test_serve_answers_503_after_the_write_while_after_write_refuses(tmp_path: Path) -> None:
    # The other test hook: the batch is durable, then the answer is a 503, so
    # the sender resends what is written already, which is a duplicate.
    refusing = threading.Event()
    refusing.set()
    results: list[BatchResult] = []

    def after_write(result: BatchResult) -> None:
        results.append(result)
        if refusing.is_set():
            raise Unavailable("answer dropped by a test")

    path = tmp_path / "data"
    with serving_store(open_disk_store(path), after_write=after_write) as (url, _, _):
        assert post_body(url, "m 1 1") == (503, "answer dropped by a test\n")
        refusing.clear()
        assert post_body(url, "m 1 1") == (204, "")  # the resend
    [written, resent] = results
    assert written.lsns[0] is not None
    assert written.duplicates == ()
    assert resent.lsns == (None,)
    assert resent.duplicates == (0,)
    entries = disk_events(path)
    assert [e.event.sample.value for e in entries if isinstance(e.event, SampleAppended)] == [1.0]


def _load(request: int, samples: int) -> str:
    return "".join(f'load{{req="{request}"}} {t} {t}\n' for t in range(1, samples + 1))


def test_log_failure_answers_503_to_all_waiting_and_exits(submitted: threading.Semaphore) -> None:
    """Fail-stop. A merged batch of four requests, 4,000 samples, needs a few
    64 KiB records. The second write fails: some of the batch is durable, and
    the store's memory is half applied. Every waiting request gets 503, the
    process "exits" (`on_fatal`), and a restart plus a resend of everything
    leaves each sample in the WAL once."""
    medium = MemoryMedium()
    store = open_memory_store(medium, _checks(), _Recorder())
    gated = _Gated(store, then=lambda: medium.fail_after(2))
    exited = threading.Event()
    bodies = [_load(r, 1000) for r in range(5)]
    with serving_store(gated, on_fatal=exited.set) as (url, _, serving):
        first, first_answer = _in_thread(post_body, url, bodies[0])
        assert gated.entered.wait(WAIT)
        waiting = [_in_thread(post_body, url, body) for body in bodies[1:]]
        _wait_for(submitted, 5)
        gated.release.set()
        _join(first)
        for thread, _ in waiting:
            _join(thread)
        assert exited.wait(WAIT)
        serving.join(WAIT)  # fail-stop: serve returned by itself
        assert not serving.is_alive()
    assert first_answer[0][0] == 204
    assert [answer[0][0] for _, answer in waiting] == [503] * 4
    assert all("log failed" in answer[0][1] for _, answer in waiting)

    after = medium.crash()
    restarted = open_test_store(after, _checks(), _Recorder())
    durable = sum(isinstance(e, SampleAppended) for e in _data(restarted))
    assert 1000 < durable < 5000, "the failure should fall inside the merged batch"
    writer = Writer(restarted)
    futures = [writer.submit(TextParser().parse(body, 0)[0]) for body in bodies]
    while writer.pump_once():
        pass
    assert all(not f.result().rejected for f in futures)
    samples = Counter(
        (e.series_id, e.sample.timestamp) for e in _data(restarted) if isinstance(e, SampleAppended)
    )
    assert len(samples) == 5000
    assert set(samples.values()) == {1}
    writer.stop()


def test_after_a_log_failure_nothing_more_is_taken() -> None:
    medium = MemoryMedium()
    fatal = []
    # A cap of one sample: the second request waits behind the first.
    writer = Writer(
        open_memory_store(medium), max_batch_samples=1, on_fatal=lambda: fatal.append(True)
    )
    medium.fail_after(1)
    failed = writer.submit([(CPU, 1, 1.0)])
    queued = writer.submit([(CPU, 2, 1.0)])
    assert writer.pump_once()
    assert fatal == [True]
    # Bounded: a request still queued that nothing answers (the queue not
    # drained) fails here, not hangs the gate.
    for future in (failed, queued):
        with pytest.raises(LogFailed) as error:
            future.result(WAIT)
        assert error.value.__cause__ is not None  # what failed, for the log line
    with pytest.raises(LogFailed):
        writer.submit([(CPU, 3, 1.0)])
    writer.stop()


def test_a_vanished_client_does_not_stop_the_writer(submitted: threading.Semaphore) -> None:
    """A client that disconnects while its request waits for the writer. The
    batch is still written, and failing to send that reply neither stops the
    writer nor fails anyone else's request."""
    store = open_memory_store(MemoryMedium())
    gated = _Gated(store)
    with serving_store(gated) as (url, server, _):
        held, held_answer = _in_thread(post_body, url, "m 1 1")
        assert gated.entered.wait(WAIT)
        body = b"gone 1 1\n"
        client = socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=WAIT)
        client.sendall(
            b"POST " + PATH.encode() + b" HTTP/1.0\r\n"
            b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
        )
        _wait_for(submitted, 2)
        # Gone without reading the answer: a reset (linger 0), not a polite close.
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.close()
        gated.release.set()
        _join(held)
        assert post_body(url, "after 1 1") == (204, "")
        assert store.latest({"__name__": "gone"})  # the vanished client's sample is written
        assert store.latest({"__name__": "after"})
    assert held_answer[0][0] == 204


def test_stop_drains_with_503() -> None:
    """What waits when the writer stops gets 503; the batch being written finishes."""
    store = open_memory_store(MemoryMedium())
    gated = _Gated(store)
    writer = Writer(gated)
    writer.start()
    writing = writer.submit([(CPU, 1, 1.0)])
    assert gated.entered.wait(WAIT)
    waiting = [writer.submit([(CPU, 2, 1.0)]), writer.submit([(CPU, 3, 1.0)])]
    stopping, _ = _in_thread(writer.stop)
    for future in waiting:
        with pytest.raises(Stopped):
            future.result(WAIT)
    with pytest.raises(Stopped):
        writer.submit([(CPU, 4, 1.0)])
    gated.release.set()
    _join(stopping)
    assert writing.result(WAIT).lsns[0] is not None
    assert [s.timestamp for _, _, s in store.latest(CPU)] == [1]


def _stalled(server: HTTPServer, declared: int = 100, sent: int = 10) -> socket.socket:
    """A connection that sends its headers and part of its body, then nothing more."""
    client = socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=WAIT)
    client.sendall(
        b"POST " + PATH.encode() + b" HTTP/1.0\r\n"
        b"Content-Length: " + str(declared).encode() + b"\r\n\r\n" + b"m" * sent
    )
    return client


def test_a_stalled_connection_does_not_hold_off_fail_stop() -> None:
    """A client that stops partway through its body (a slowloris, or a network
    partition) must not keep the process from exiting after a log failure:
    its handler gives up after the request timeout, and on_fatal follows."""
    medium = MemoryMedium()
    store = open_memory_store(medium)
    medium.fail_after(1)
    exited = threading.Event()
    with serving_store(store, timeout=0.2, on_fatal=exited.set) as (url, server, serving):
        # Accepted first, so its handler runs before the failing request reaches the writer.
        stalled = _stalled(server)
        try:
            assert post_body(url, "m 1 1")[0] == 503
            assert exited.wait(WAIT), "on_fatal never came: a stalled handler held the exit"
            serving.join(WAIT)
            assert not serving.is_alive()
        finally:
            stalled.close()


def test_closing_the_server_waits_for_handlers_only_until_the_deadline() -> None:
    """Even a handler stuck where no socket timeout reaches (here: in `after_write`,
    on its own thread, the batch written) cannot hold the close past its deadline."""
    entered, release = threading.Event(), threading.Event()

    def stuck(_result: BatchResult) -> None:
        entered.set()
        assert release.wait(2 * WAIT), "the test never released the handler"

    store = open_memory_store(MemoryMedium())
    with serving_store(store, timeout=0.2, after_write=stuck) as (url, server, serving):
        held, answer = _in_thread(post_body, url, "m 1 1")
        try:
            assert entered.wait(WAIT)
            server.shutdown()
            serving.join(WAIT)
            assert not serving.is_alive(), "the close waited past its deadline"
            assert held.is_alive()  # still waiting: the close did not wait for it
        finally:
            release.set()
        _join(held)
        assert answer[0][0] == 204


def test_status_before_the_writer_starts_is_503_and_touches_nothing() -> None:
    # serve starts the writer before it serves, so only a handler given a
    # writer never started meets this: no view to answer from yet. It says
    # so, as every request to a writer not running hears 503, and reads
    # nothing of the store.
    m = MemoryMedium()
    store = open_memory_store(m)
    before = medium_tools.files(m)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(Writer(store), 1))
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/status"
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(url, timeout=WAIT).close()
        with refused.value as answer:
            assert answer.code == 503
            assert answer.read() == b"the writer has not started\n"
    finally:
        server.shutdown()
        serving.join(WAIT)
        server.server_close()
        store.close()
    assert medium_tools.files(m) == before


def test_a_client_gone_is_one_log_line_other_errors_keep_the_traceback(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    with serving_store(open_memory_store(MemoryMedium())) as (_, server, _):
        for gone in (ConnectionResetError("reset"), BrokenPipeError("pipe"), TimeoutError("slow")):
            with caplog.at_level(
                logging.INFO, logger="gregoreo.ingest.adapters.remote_write.http_ingest"
            ):
                try:
                    raise gone
                except OSError:
                    with socket.socket() as request:
                        server.handle_error(request, ("10.0.0.1", 1234))
        assert capsys.readouterr().err == ""
        assert len(caplog.records) == 3
        assert all("10.0.0.1" in r.getMessage() and not r.exc_info for r in caplog.records)
        try:
            raise ValueError("a bug")
        except ValueError:
            with socket.socket() as request:
                server.handle_error(request, ("10.0.0.1", 1234))
        assert "Traceback" in capsys.readouterr().err


def test_an_error_outside_the_store_call_is_fail_stop_too() -> None:
    """Splitting the result, answering a request: anything the writer raises is
    fail-stop, never a writer thread that dies and leaves every later request
    waiting for ever."""
    store = open_memory_store(MemoryMedium())

    class Broken:
        """A result whose rejections can be read once: the second request's split raises."""

        def __init__(self, result: BatchResult) -> None:
            self.lsns, self.duplicates, self._rejected = result.lsns, result.duplicates, result
            self.not_leader = result.not_leader
            self.reads = 0

        @property
        def rejected(self) -> tuple[tuple[int, Exception], ...]:
            self.reads += 1
            if self.reads > 1:
                raise RuntimeError("a bug in the split")
            return self._rejected.rejected

    class Store:
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            # A duck: BatchResult is a frozen dataclass, so no subclass of it
            # can make one field raise when read a second time.
            return Broken(store.append_batch(samples))  # type: ignore[return-value]

        def status_view(self) -> StatusView:
            return store.status_view()

        def on_durable(self, callback: Callable[[int], None]) -> None:
            store.on_durable(callback)

        def close(self) -> None:
            store.close()

    exited = threading.Event()
    writer = Writer(Store(), on_fatal=exited.set)
    first = writer.submit([(CPU, 1, 1.0)])
    second = writer.submit([(CPU, 2, 1.0)])
    writer.start()
    assert exited.wait(WAIT)
    assert first.result(WAIT).lsns[0] is not None  # answered before the bug: stays answered
    with pytest.raises(LogFailed) as error:
        second.result(WAIT)
    assert isinstance(error.value.__cause__, RuntimeError)
    with pytest.raises(LogFailed):
        writer.submit([(CPU, 3, 1.0)])
    writer.stop()


@pytest.mark.parametrize("max_queue", [0, -1])
def test_a_queue_must_hold_at_least_one_request(max_queue: int) -> None:
    # queue.Queue(0) is unbounded: the bound on memory would silently be gone.
    with pytest.raises(ValueError, match="max_queue"):
        Writer(open_memory_store(MemoryMedium()), max_queue=max_queue)


def test_stop_twice_is_once() -> None:
    closed = []
    store = open_memory_store(MemoryMedium())

    class Closing(Writer.Store):
        """A store only stopped: the writer never started, so it is only closed."""

        @override
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            raise AssertionError("a writer never started writes no batch")

        @override
        def on_durable(self, callback: Callable[[int], None]) -> None:
            raise AssertionError("a writer never started registers nothing")

        @override
        def status_view(self) -> StatusView:
            raise AssertionError("a writer never started reads no view")

        @override
        def close(self) -> None:
            closed.append(True)
            store.close()

    writer = Writer(Closing())
    writer.stop()
    writer.stop()
    assert closed == [True]


def test_no_store_call_off_the_writer_thread() -> None:
    store = open_memory_store(MemoryMedium(), _checks(), _Recorder())
    calls: list[tuple[str, threading.Thread]] = []

    class Spy:
        def __getattr__(self, name: str) -> Callable[..., object]:
            method = getattr(store, name)

            def called(*args: object, **kwargs: object) -> object:
                calls.append((name, threading.current_thread()))
                return method(*args, **kwargs)

            return called

    with serving_store(Spy()) as (url, _, _):
        answers = [_in_thread(post_body, url, f'cpu{{host="h{i}"}} 99 {i + 1}') for i in range(8)]
        for thread, _ in answers:
            _join(thread)
        # The handler reads the writer's published view, never the store.
        with urllib.request.urlopen(url + "/status", timeout=WAIT) as r:
            assert r.status == 200
    assert [answer[0][0] for _, answer in answers] == [204] * 8
    # status_view and on_durable too: /status's view and durable LSN, both
    # on the writer's thread.
    assert {name for name, _ in calls} == {"append_batch", "on_durable", "status_view", "close"}
    assert {thread.name for _, thread in calls} == {"gregoreo-writer"}
    assert all(thread is not threading.main_thread() for _, thread in calls)


@pytest.mark.parametrize(
    ("ha", "line"),
    [
        (None, 'm{a="1"}'),
        # HA on, and a replica's sample: the one path that removes a label
        # (the replica label, ADR 0034) on its way into the store.
        (HAConfig(), 'm{a="1",gregoreo_cluster="c",__replica__="r1"}'),
    ],
)
def test_cached_label_sets_are_not_changed_by_writing(ha: HAConfig | None, line: str) -> None:
    """The text parser's cache is shared by every HTTP thread, and its label dicts
    go to the store as they are: nothing on the way may change them, or the
    next request with that label set would get other labels."""
    parser = TextParser()
    store = open_memory_store(MemoryMedium(), ha=ha)
    writer = Writer(store)
    samples, _ = parser.parse(f"{line} 1 1\n", now_ms=0)
    [(labels, _, _)] = samples
    sent = dict(labels)
    writer.submit(samples)
    assert writer.pump_once()
    again, _ = parser.parse(f"{line} 2 2\n", now_ms=0)
    assert again[0][0] is labels
    assert labels == sent
    # The sample was written (HA on: the replica label stripped), so the
    # path that could change the dict was taken.
    stored = [dict(found.pairs) for _, found, _ in store.latest({"__name__": "m"})]
    assert stored == [{k: v for k, v in sent.items() if k != "__replica__"}]
    writer.stop()


def test_concurrent_parses_share_the_cache_safely() -> None:
    """Threads parsing different label sets with one parser each get their own."""
    parser = TextParser(max_cached=4)
    threads = 8
    start = threading.Barrier(threads)
    results: dict[int, list[Any]] = {}

    def parse(i: int) -> None:
        start.wait(WAIT)
        results[i] = [parser.parse(f'm{{t="{i}",n="{n}"}} {n} 1', 0)[0] for n in range(50)]

    workers = [threading.Thread(target=parse, args=(i,)) for i in range(threads)]
    for w in workers:
        w.start()
    for w in workers:
        _join(w)
    for i, parsed in results.items():
        assert [s[0][0] for s in parsed] == [
            {"__name__": "m", "t": str(i), "n": str(n)} for n in range(50)
        ]


# --- posted work (segment compaction) ------------------------------------------------
#
# `Writer.post` queues an item the writer thread runs in order with batches:
# what the Compactor uses to write a `.col` between batches with no timer
# (docs/adr/0040: work reaches the writer as posted items, never a timer).


class _Calls:
    """A store that records each append_batch's size in `calls`, beside what the
    test's posted items record there."""

    def __init__(self, store: Writer.Store) -> None:
        self.store = store
        self.calls: list[Any] = []

    def append_batch(self, samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
        batch = list(samples)
        self.calls.append(len(batch))
        return self.store.append_batch(batch)

    def status_view(self) -> StatusView:
        return self.store.status_view()

    def on_durable(self, callback: Callable[[int], None]) -> None:
        self.store.on_durable(callback)

    def close(self) -> None:
        self.store.close()


def test_a_posted_item_runs_in_order_with_batches() -> None:
    # A cap high enough to merge both requests: the item between them splits
    # the batch, so what was posted runs after the first and before the second.
    store = _Calls(open_memory_store(MemoryMedium()))
    writer = Writer(store)
    first = writer.submit([(CPU, 1, 1.0)])
    writer.post(lambda: store.calls.append("work"))
    second = writer.submit([(CPU, 2, 1.0)])
    assert writer.pump_once()  # the first batch, then the item it met
    assert first.done()
    assert not second.done()
    assert store.calls == [1, "work"]
    assert writer.pump_once()
    assert second.result().lsns[0] is not None
    assert store.calls == [1, "work", 1]
    assert not writer.pump_once()
    writer.stop()


def test_a_posted_item_alone_is_one_pump() -> None:
    store = _Calls(open_memory_store(MemoryMedium()))
    writer = Writer(store)
    ran = []
    writer.post(lambda: ran.append(threading.current_thread()))
    assert writer.pump_once()
    assert ran == [threading.current_thread()]
    assert store.calls == []
    assert not writer.pump_once()
    writer.stop()


def test_posted_items_run_one_after_another() -> None:
    writer = Writer(open_memory_store(MemoryMedium()))
    ran: list[int] = []
    for i in range(3):
        writer.post(functools.partial(ran.append, i))
    while writer.pump_once():
        pass
    assert ran == [0, 1, 2]
    writer.stop()


def test_an_item_may_post_the_next_which_runs_after_what_waits() -> None:
    # How a compaction writes slice after slice: each item posts the next, so
    # a request that came meanwhile is written between them.
    store = _Calls(open_memory_store(MemoryMedium()))
    writer = Writer(store)

    def first() -> None:
        store.calls.append("slice 1")
        writer.submit([(CPU, 1, 1.0)])  # a request arrives while the slice is written
        writer.post(lambda: store.calls.append("slice 2"))

    writer.post(first)
    while writer.pump_once():
        pass
    assert store.calls == ["slice 1", 1, "slice 2"]
    writer.stop()


def test_posted_items_do_not_count_against_the_queue() -> None:
    # The bound is on requests (the memory their samples hold). An item is
    # one closure, and a compaction has one waiting at a time; refusing it
    # would drop a job's slice, and blocking would deadlock the writer
    # thread, which posts the next slice itself.
    writer = Writer(open_memory_store(MemoryMedium()), max_queue=1)
    writer.submit([(CPU, 1, 1.0)])
    for _ in range(3):
        writer.post(lambda: None)
    with pytest.raises(QueueFull):
        writer.submit([(CPU, 2, 1.0)])
    while writer.pump_once():
        pass
    writer.submit([(CPU, 2, 1.0)])  # taken off the queue: a slot again
    writer.stop()


def test_a_posted_item_that_raises_is_fail_stop() -> None:
    fatal = []
    store = open_memory_store(MemoryMedium())
    writer = Writer(store, on_fatal=lambda: fatal.append(True))

    def broken() -> None:
        raise OSError("the .col's append failed")

    writer.post(broken)
    queued = writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once()
    assert fatal == [True]
    with pytest.raises(LogFailed) as error:
        queued.result()
    assert isinstance(error.value.__cause__, OSError)
    with pytest.raises(LogFailed):
        writer.submit([(CPU, 2, 1.0)])
    assert store.latest(CPU) == []
    writer.stop()


@pytest.mark.parametrize("where", ["posted item", "batch"])
def test_what_ends_the_process_is_no_log_failure(where: str) -> None:
    # A log failure is an Exception of the write's; what is not one (Dies, as
    # SystemExit and KeyboardInterrupt) passes through the writer's step to
    # whoever runs it, and is not taken for a failed log.
    store = open_memory_store(MemoryMedium())

    class Store(Writer.Store):
        @override
        def append_batch(
            self, samples: Iterable[tuple[Mapping[str, str], int, float]]
        ) -> BatchResult:
            raise Dies("a write that ends the process")

        @override
        def on_durable(self, callback: Callable[[int], None]) -> None:
            store.on_durable(callback)

        @override
        def status_view(self) -> StatusView:
            return store.status_view()

        @override
        def close(self) -> None:
            store.close()

    def ending() -> None:
        raise Dies("an item that ends the process")

    fatal = []
    writer = Writer(Store(), on_fatal=lambda: fatal.append(True))
    if where == "posted item":
        writer.post(ending)
    else:
        writer.submit([(CPU, 1, 1.0)])
    with pytest.raises(Dies):
        writer.pump_once()
    assert fatal == []  # no log failure declared for it
    writer.stop()


def test_an_item_after_a_batch_that_raises_is_fail_stop_with_the_batch_answered() -> None:
    fatal = []
    writer = Writer(open_memory_store(MemoryMedium()), on_fatal=lambda: fatal.append(True))
    answered = writer.submit([(CPU, 1, 1.0)])

    def broken() -> None:
        raise RuntimeError("a bug in a compaction step")

    writer.post(broken)
    waiting = writer.submit([(CPU, 2, 1.0)])
    assert writer.pump_once()
    assert fatal == [True]
    assert answered.result().lsns[0] is not None  # answered before the item ran
    with pytest.raises(LogFailed):
        waiting.result()
    writer.stop()


def test_a_posted_item_publishes_a_view() -> None:
    # A compaction's commit writes a fact: /status's view moves with it, so
    # `as_of_lsn` and `durable_lsn` stay equal while the writer is idle.
    store = open_memory_store(MemoryMedium())
    writer = Writer(store)
    writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once()
    before = writer.status

    def write() -> None:
        store.append_batch([(CPU, 2, 1.0)])

    writer.post(write)
    assert writer.pump_once()
    after = writer.status
    assert before is not None
    assert after is not None
    assert after.as_of_lsn > before.as_of_lsn
    assert writer.durable_lsn == after.as_of_lsn
    writer.stop()


def test_an_item_posted_after_stop_is_dropped() -> None:
    store = _Calls(open_memory_store(MemoryMedium()))
    writer = Writer(store)
    writer.stop()
    writer.post(lambda: store.calls.append("work"))  # no exception: nobody to tell
    while writer.pump_once():  # only stop()'s empty wake-up request is left
        pass
    assert "work" not in store.calls


def test_stop_drops_a_waiting_item() -> None:
    store = _Calls(open_memory_store(MemoryMedium()))
    writer = Writer(store)
    writer.post(lambda: store.calls.append("work"))
    writer.stop()
    assert store.calls == []


def test_a_posted_item_runs_on_the_writer_thread_and_wakes_it() -> None:
    writer = Writer(open_memory_store(MemoryMedium()))
    writer.start()
    ran = threading.Event()
    names = []

    def work() -> None:
        names.append(threading.current_thread().name)
        ran.set()

    try:
        writer.post(work)
        assert ran.wait(WAIT)
        assert names == ["gregoreo-writer"]
    finally:
        writer.stop()


def test_after_batch_runs_on_the_writer_after_every_batch_once_answered() -> None:
    store = open_memory_store(MemoryMedium())
    seen = []
    futures: list[Future[BatchResult]] = []

    def after_batch() -> None:
        seen.append([f.done() for f in futures])

    writer = Writer(store, after_batch=after_batch)
    futures.append(writer.submit([(CPU, 1, 1.0)]))
    assert writer.pump_once()
    writer.post(lambda: None)  # not a batch: no after_batch
    assert writer.pump_once()
    futures.append(writer.submit([(CPU, 2, 1.0)]))
    assert writer.pump_once()
    assert seen == [[True], [True, True]]
    writer.stop()


def test_after_batch_that_raises_is_fail_stop() -> None:
    fatal = []

    def after_batch() -> None:
        raise RuntimeError("a bug in the compactor's trigger")

    writer = Writer(
        open_memory_store(MemoryMedium()),
        on_fatal=lambda: fatal.append(True),
        after_batch=after_batch,
    )
    answered = writer.submit([(CPU, 1, 1.0)])
    assert writer.pump_once()
    assert fatal == [True]
    assert answered.result().lsns[0] is not None
    writer.stop()
