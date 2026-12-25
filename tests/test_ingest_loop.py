"""`ingest`'s one loop: one frame of each client at a time, one compaction step between.

What is pinned here, on real sockets with `serve` on a thread of its own:
- a frame is written, checked, durable and acknowledged before the next is taken;
- what `append_batch` or a compaction step raises is fail-stop: one critical
  line and the exit, with no acknowledgement and no `close()`;
- a stop finishes the frame in hand and closes the store;
- what the loop waits for: the port's sockets and the build's output.

What a client does wrong costs only its own connection: tests/test_port_ends.py and its
neighbours hold that, at the server itself. tests/test_port_loop.py holds the order of the
rounds with several clients and a real compaction, one round at a time.

No test waits by sleeping: a gate in the store, or a step of the compaction, holds the
loop where a test needs it.
"""

import inspect
import logging
import os
import select
import selectors
import subprocess
import sys
import threading
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any, override

import pytest

import gregoreo.facts.infrastructure.wal as wal_module
from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.facts.domain.checks import AlertTransition, Check, Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.port import LabelledSamples, LabelledSeries
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.adapters.port import serving
from gregoreo.ingest.adapters.port.port_server import PortServer, listen
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.infrastructure import compactor
from tests.background import in_background
from tests.ingest_process import ROOT
from tests.port_client import NO_FACTS, PortClient, labelled, socket_directory
from tests.serving import WAIT, Exited, Gate, Samples, closes_of, exited, raising
from tests.serving_port import serving_port
from tests.stores import copied, disk_events, fd_path, memory_events, open_disk_store
from tests.test_broad_handlers import Dies

_LOGGER = "gregoreo.ingest.adapters.port.serving"


class _Recorder:
    """A notifier that records the host of each notification: every one a transition."""

    def __init__(self) -> None:
        self.hosts: list[str] = []

    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        assert isinstance(notification, AlertTransition), notification
        self.hosts.append(dict(notification.labels.pairs)["host"])
        return ()


class _Compaction:
    """What the loop sees of a Compactor; `on_step` is the test's."""

    def __init__(self, on_step: Callable[[], None]) -> None:
        self.state = compactor.Compactor.State.IDLE
        self.output: int | None = None
        self.step = on_step
        self.closes = 0

    def waits_on(self) -> int | None:
        return self.output

    def close(self) -> None:
        self.closes += 1


# --- the values ----------------------------------------------------------------------


def test_the_defaults() -> None:
    parameters = inspect.signature(serving.serve).parameters
    assert parameters["fail_stop"].default is serving.exit_process
    assert parameters["compactor"].default is None


def test_exit_process_ends_the_process_at_once_with_70() -> None:
    # No cleanup runs, neither `finally` nor atexit: nothing that hangs can
    # hold the exit. A process of its own, as it would end this one.
    script = (
        "import atexit\n"
        "from gregoreo.ingest.adapters.port.serving import exit_process\n"
        "atexit.register(print, 'atexit ran', flush=True)\n"
        "try:\n    exit_process()\n"
        "finally:\n    print('finally ran', flush=True)\n"
    )
    ended = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        capture_output=True,
        timeout=3 * WAIT,
        check=False,
    )
    assert (ended.returncode, ended.stdout, ended.stderr) == (70, b"", b"")


def test_serve_without_a_ready_callback_just_serves() -> None:
    # Nobody is given its stop, so a log that fails is what ends it here.
    medium = MemoryMedium()
    store = open_memory_store(medium)
    with socket_directory() as directory:
        port = PortServer(store, listen(directory / "port"))
        served = in_background(serving.serve, store, port, fail_stop=exited)
        try:
            with PortClient.connected(directory / "port", timeout=WAIT) as client:
                assert client.report(labelled(1, "a")).refused == ()
                medium.fail_after(1)
                client.send(labelled(2, "a"))
                with pytest.raises(Exited):
                    served.result(WAIT)
        finally:
            port.close()  # what the end of the process does


# --- one frame at a time -----------------------------------------------------------------


def test_a_frame_is_written_checked_and_acknowledged_before_the_next() -> None:
    recorder = _Recorder()
    store = open_memory_store(
        MemoryMedium(),
        [Check("hot", {"__name__": "cpu"}, 70.0, independent_by=["host"])],
        recorder,
    )
    append_batch = store.append_batch
    entered, queued, answered = threading.Event(), threading.Event(), threading.Event()
    steps: list[str] = []

    def one_at_a_time(samples: Samples) -> BatchResult:
        steps.append("in")
        if not entered.is_set():
            entered.set()
            assert queued.wait(WAIT), "the second frame was never sent"
        else:
            assert answered.wait(WAIT), "written before the first frame was acknowledged"
        result = append_batch(samples)
        steps.append("out")
        return result

    vars(store)["append_batch"] = one_at_a_time
    with serving_port(store) as served:
        first, second = served.client(), served.client()
        first.send(labelled(1, "a", value=99.0))
        assert entered.wait(WAIT)
        second.send(labelled(1, "b", value=99.0))
        queued.set()
        assert first.acknowledged().refused == ()
        # The second is held until `answered`: what was sent is the first's.
        assert recorder.hosts == ["a"]
        answered.set()
        assert second.acknowledged().refused == ()
        assert recorder.hosts == ["a", "b"]
    assert steps == ["in", "out"] * 2  # one batch per frame, never two at once


def test_many_concurrent_clients_are_each_acknowledged_once_synced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """16 clients x 50 frames. When a frame is acknowledged, its sample is in a record
    that was synced already.

    How "durable" is seen: the WAL's sync is wrapped to note the segment's
    size after each of its syncs (one segment from 0, and an LSN is a byte
    offset, so everything before that size is on disk; the catalog's and
    the audit's syncs are of other files). A client, once acknowledged, reads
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
    clients, frames = 16, 50
    start = threading.Barrier(clients)

    def reporting(client: PortClient, c: int) -> list[int]:
        """What was synced as each of its frames was acknowledged."""
        start.wait(WAIT)
        durable = []
        for n in range(frames):
            assert client.report(labelled(n + 1, str(c), value=float(n))).refused == ()
            durable.append(synced[-1])
        return durable

    with serving_port(open_disk_store(path)) as served:
        sending = [in_background(reporting, served.client(), c) for c in range(clients)]
        durable = [future.result(6 * WAIT) for future in sending]

    recorded = disk_events(path)
    client_of = {
        r.event.series_id: int(dict(r.event.labels.pairs)["host"])
        for r in recorded
        if isinstance(r.event, SeriesDefined)
    }
    written: dict[tuple[int, int], int] = {}  # (client, frame) -> the LSN of its sample
    for r in recorded:
        if isinstance(r.event, SampleAppended):
            key = client_of[r.event.series_id], int(r.event.sample.value)
            assert key not in written, f"{key} written twice"
            written[key] = r.lsn
    assert len(written) == clients * frames
    for c, of_one in enumerate(durable):
        for n, end in enumerate(of_one):
            assert written[c, n] < end, f"client {c} frame {n} acknowledged before its sync"


def test_every_call_of_the_store_is_on_the_thread_that_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = open_memory_store(MemoryMedium())
    calls: list[tuple[str, threading.Thread]] = []

    def noted(name: str) -> Callable[..., Any]:
        method = getattr(store, name)

        def called(*args: Any) -> Any:
            calls.append((name, threading.current_thread()))
            return method(*args)

        return called

    names = ("append_batch", "status_view", "close")
    for name in names:
        monkeypatch.setattr(store, name, noted(name))
    with serving_port(store) as served:
        sending = [
            in_background(served.client().report, labelled(1, str(host))) for host in range(8)
        ]
        assert [future.result(WAIT).refused for future in sending] == [()] * 8
    assert {name for name, _ in calls} == set(names)
    assert len({thread for _, thread in calls}) == 1


# --- fail-stop ---------------------------------------------------------------------------------


class _Unprintable(Exception):
    """An error that cannot be put into words: its `repr` and `str` raise."""

    @override
    def __repr__(self) -> str:
        raise RuntimeError("a __repr__ that raises")

    @override
    def __str__(self) -> str:
        raise RuntimeError("a __str__ that raises")


def _critical(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.levelno == logging.CRITICAL]


@pytest.mark.parametrize(
    "error", [OSError(5, "Input/output error"), _Unprintable()], ids=["error", "unprintable"]
)
def test_an_append_that_raises_is_fail_stop(
    caplog: pytest.LogCaptureFixture, error: Exception
) -> None:
    # The exit comes at once: no word to anyone, no `close()` (either could hang on
    # the disk that failed), and nobody else's frame. An error whose `repr`
    # raises must not cost the exit in the middle of reporting it.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    gate = Gate(store, then=raising(error))
    with serving_port(store) as served:
        failing, waiting = served.client(), served.client()
        failing.send(labelled(1, "a"))
        assert gate.entered.wait(WAIT)
        waiting.send(labelled(2, "a"))
        gate.release.set()
        assert isinstance(served.death(), Exited)
        assert (failing.read(), waiting.read()) == (None, None)
        assert served.fail_stops == 1
    assert closes == []
    assert gate.calls == 1
    assert len(_critical(caplog)) == 1
    if isinstance(error, OSError):
        assert "Input/output error" in caplog.text


def test_a_failed_log_ends_the_round_for_the_clients_after_it() -> None:
    # Two frames found by one wait: what the first left is half applied, and the second
    # must not be judged from it.
    held, release = threading.Event(), threading.Event()
    store = open_memory_store(MemoryMedium())
    compaction = _Compaction(lambda: None)
    with serving_port(store, compactor=compaction) as served:
        clients = [served.client(), served.client()]
        for client in clients:
            client.report(NO_FACTS)
        gate = Gate(store, then=raising(OSError(5, "Input/output error")))
        gate.release.set()

        def step() -> None:
            held.set()
            assert release.wait(WAIT), "the test never released the step"

        compaction.step = step
        compaction.state = compactor.Compactor.State.WRITING  # a step is due at once
        assert held.wait(WAIT)
        for client in clients:
            client.send(labelled(1, "a"))
        release.set()
        assert isinstance(served.death(), Exited)
    assert gate.calls == 1


def test_a_log_line_that_cannot_be_written_does_not_cost_the_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # What the handler raises in place of the exit would leave the process to end in its
    # own time, or not at all, with memory that is half applied.
    class Broken(logging.Handler):
        @override
        def emit(self, record: logging.LogRecord) -> None:
            raise RuntimeError("a log handler that raises")

    monkeypatch.setattr(logging.getLogger(_LOGGER), "handlers", [Broken()])
    store = open_memory_store(MemoryMedium())
    Gate(store, then=raising(OSError(5, "Input/output error"))).release.set()
    with serving_port(store) as served:
        failing = served.client()
        failing.send(labelled(1, "a"))
        assert isinstance(served.death(), Exited)
        assert failing.read() is None


def test_a_compaction_step_that_raises_is_fail_stop(caplog: pytest.LogCaptureFixture) -> None:
    # On an idle store, right from the start: a disk error creating the
    # `.col` of a backlog the last run left.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    compaction = _Compaction(raising(OSError(28, "No space left on device")))
    with serving_port(store, compactor=compaction) as served:
        assert isinstance(served.death(), Exited)
        assert served.fail_stops == 1
    assert closes == []
    assert compaction.closes == 0
    assert len(_critical(caplog)) == 1
    assert "No space left on device" in caplog.text


@pytest.mark.parametrize("where", ["append", "compaction step"])
def test_what_ends_the_process_is_no_log_failure(
    caplog: pytest.LogCaptureFixture, where: str
) -> None:
    # A log failure is an `Exception`; what is not one (Dies, as SystemExit is)
    # leaves the loop as it is, and is not reported as a failed log.
    store = open_memory_store(MemoryMedium())
    compaction = None
    if where == "append":
        Gate(store, then=raising(Dies("a write that ends the process"))).release.set()
    else:
        compaction = _Compaction(raising(Dies("a step that ends the process")))
    with serving_port(store, compactor=compaction) as served:
        served.client().send(labelled(1, "a"))
        assert isinstance(served.death(), Dies)
        assert served.fail_stops == 0
    assert _critical(caplog) == []


def test_a_log_that_fails_inside_a_frame_recovers_and_a_resend_completes_it() -> None:
    """A frame of 4,000 samples needs a few 64 KiB records. The second write
    fails: some of the frame is durable, the store's memory half applied.
    A restart and a resend leave each sample in the WAL once."""
    medium = MemoryMedium()
    store = open_memory_store(medium)
    load = LabelledSeries((("__name__", "load"),), tuple((t, float(t)) for t in range(1, 4001)))
    Gate(store, then=lambda: medium.fail_after(2)).release.set()
    with serving_port(store) as served:
        served.client().send(LabelledSamples((load,)))
        assert isinstance(served.death(), Exited)

    after = medium.crash()
    durable = sum(isinstance(r.event, SampleAppended) for r in memory_events(copied(after)))
    assert 0 < durable < 4000, "the failure should fall inside the frame"
    with serving_port(open_memory_store(after)) as served:
        assert served.client().report(LabelledSamples((load,))).refused == ()
    samples = Counter(
        r.event.sample.timestamp
        for r in memory_events(after)
        if isinstance(r.event, SampleAppended)
    )
    assert samples == Counter(range(1, 4001))


# --- the stop -----------------------------------------------------------------------------------


def test_stop_finishes_the_frame_in_hand_then_closes_the_store() -> None:
    medium = MemoryMedium()
    store = open_memory_store(medium)
    closes = closes_of(store)
    with serving_port(store) as served:
        in_hand, waiting = served.client(), served.client()
        # Both are taken, so that the round below finds the one frame that is there.
        for client in (in_hand, waiting):
            client.report(NO_FACTS)
        gate = Gate(store)
        in_hand.send(labelled(1, "a", value=1.0))
        assert gate.entered.wait(WAIT)
        waiting.send(labelled(2, "a", value=2.0))
        served.stop()
        served.stop()  # a second signal asks again: harmless
        assert closes == []
        gate.release.set()
        assert in_hand.acknowledged().refused == ()
        assert waiting.read() is None  # it reports the frame again, to the next process
    assert gate.calls == 1
    assert closes == [0]
    after = memory_events(medium)
    assert [r.event.sample.value for r in after if isinstance(r.event, SampleAppended)] == [1.0]


def test_a_log_failure_in_the_last_frame_is_fail_stop_all_the_same() -> None:
    # A stop asked for meanwhile does not make a tidy end of it: the store is not
    # closed from memory that is half applied, and the exit says 70, not 0.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    gate = Gate(store, then=raising(OSError(5, "Input/output error")))
    with serving_port(store) as served:
        failing = served.client()
        failing.send(labelled(1, "a"))
        assert gate.entered.wait(WAIT)
        served.stop()
        gate.release.set()
        assert isinstance(served.death(), Exited)
        assert failing.read() is None
    assert closes == []


def test_stop_before_the_loop_starts_stops_it() -> None:
    # A signal as soon as `ready` has installed the handlers.
    # Not one round is taken: it would start a build only to kill it.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    steps: list[str] = []
    compaction: Any = _Compaction(lambda: steps.append("step"))
    with socket_directory() as directory:
        port = PortServer(store, listen(directory / "port"))
        in_background(
            serving.serve,
            store,
            port,
            lambda stop: stop(),
            fail_stop=exited,
            compactor=compaction,
        ).result(WAIT)
    assert steps == []
    assert (closes, compaction.closes) == ([0], 1)


# --- the compaction, between frames --------------------------------------------------------------


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float | None]:
    """Every timeout the loop gave its selector. A wait that would end by itself
    is stretched past the test's own: only something to do wakes the loop, so
    no test here passes on the half-second tick."""
    asked: list[float | None] = []
    select = selectors.DefaultSelector.select

    def stretched(selector: selectors.DefaultSelector, timeout: float | None = None) -> Any:
        asked.append(timeout)
        return select(selector, 0 if timeout == 0 else 2 * WAIT)

    monkeypatch.setattr(selectors.DefaultSelector, "select", stretched)
    return asked


def test_one_step_is_done_between_two_frames() -> None:
    # A waiting frame goes first: a `.col` is never written as one block.
    done: list[str] = []
    store = open_memory_store(MemoryMedium())
    gate = Gate(store)
    append_batch = store.append_batch

    def noted(samples: Samples) -> BatchResult:
        done.append("frame")
        return append_batch(samples)

    vars(store)["append_batch"] = noted
    compaction = _Compaction(lambda: done.append("step"))
    compaction.state = compactor.Compactor.State.WRITING  # always more to write
    with serving_port(store, compactor=compaction) as served:
        client = served.client()
        client.send(labelled(1, "a"))
        assert gate.entered.wait(WAIT)
        for t in (2, 3):
            client.send(labelled(t, "a"))
        gate.release.set()
        assert [client.acknowledged().refused for _ in range(3)] == [()] * 3
    first = done.index("frame")
    assert done[first : first + 5] == ["frame", "step", "frame", "step", "frame"]
    assert compaction.closes == 1


def test_a_frame_that_came_during_a_step_goes_before_the_next_step() -> None:
    done: list[str] = []
    hold, entered, release = threading.Event(), threading.Event(), threading.Event()

    def step() -> None:
        if hold.is_set() and not entered.is_set():
            done.append("held step")
            entered.set()
            assert release.wait(WAIT), "the test never released the step"
        else:
            done.append("step")

    store = open_memory_store(MemoryMedium())
    compaction = _Compaction(step)
    compaction.state = compactor.Compactor.State.WRITING  # a step is due at once
    with serving_port(store, compactor=compaction) as served:
        client = served.client()
        client.report(NO_FACTS)  # its connection is taken: only the frame is new
        Gate(store, then=lambda: done.append("frame")).release.set()
        hold.set()
        assert entered.wait(WAIT)
        client.send(labelled(1, "a"))
        release.set()
        assert client.acknowledged().refused == ()
    held = done.index("held step")
    assert done[held : held + 2] == ["held step", "frame"]


def test_a_frame_that_wakes_the_loop_goes_before_a_step(waits: list[float | None]) -> None:
    # A step may be a slice of a `.col`, four syncs: whoever comes to an idle
    # loop does not wait behind one.
    done: list[str] = []
    store = open_memory_store(MemoryMedium())
    Gate(store, then=lambda: done.append("frame")).release.set()

    class Noted(_Compaction):
        @override
        def waits_on(self) -> int | None:
            done.append("wait")  # what the loop asks before each of its waits
            return super().waits_on()

    with serving_port(store, compactor=Noted(lambda: done.append("step"))) as served:
        assert served.client().report(labelled(1, "a")).refused == ()
    frame = done.index("frame")
    assert done[frame - 1 : frame + 2] == ["wait", "frame", "step"]
    assert set(waits) == {0.5}


def test_a_frame_is_served_while_a_build_says_nothing() -> None:
    output, child = os.pipe()
    compaction = _Compaction(lambda: None)
    compaction.output = output
    compaction.state = compactor.Compactor.State.BUILDING
    try:
        with serving_port(open_memory_store(MemoryMedium()), compactor=compaction) as served:
            assert served.client().report(labelled(1, "a")).refused == ()
    finally:
        os.close(output)
        os.close(child)


def test_the_loop_wakes_on_the_output_of_each_build(waits: list[float | None]) -> None:
    # Two builds, one after the other, on one descriptor: a kernel gives the
    # next pipe the number the last one freed, so a build that ended must have
    # left the selector.
    output, child = os.pipe()
    due = threading.Event()
    built = threading.Semaphore(0)

    def step() -> None:
        if compaction.output is None and due.is_set():
            due.clear()
            compaction.output = output
            compaction.state = compactor.Compactor.State.BUILDING
        elif compaction.output is not None and select.select([output], [], [], 0)[0]:
            os.read(output, 1)
            compaction.output = None
            compaction.state = compactor.Compactor.State.IDLE
            built.release()

    compaction = _Compaction(step)
    try:
        with serving_port(open_memory_store(MemoryMedium()), compactor=compaction) as served:
            client = served.client()
            for _ in range(2):
                due.set()
                client.report(NO_FACTS)  # wakes the idle loop: a build starts
                os.write(child, b"x")
                assert built.acquire(timeout=WAIT), "the build's output woke nobody"
    finally:
        os.close(output)
        os.close(child)
    # And the wait is bounded: how late a stop or a build's timeout is seen.
    assert set(waits) == {0.5}


def test_the_loop_does_not_wait_while_there_is_a_col_to_write(waits: list[float | None]) -> None:
    left = [3]
    written = threading.Event()

    def step() -> None:
        if compaction.state is compactor.Compactor.State.IDLE:
            compaction.state = compactor.Compactor.State.WRITING
            return
        left[0] -= 1
        if left[0] == 0:
            compaction.state = compactor.Compactor.State.IDLE
            vars(compaction)["step"] = lambda: None
            written.set()

    compaction = _Compaction(step)
    with serving_port(open_memory_store(MemoryMedium()), compactor=compaction) as served:
        served.client().report(NO_FACTS)  # one frame, then none
        assert written.wait(WAIT), "the loop waited with a slice to write"
    assert set(waits) == {0, 0.5}
