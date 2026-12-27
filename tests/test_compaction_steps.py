"""The compaction in `ingest`'s one loop: a step between two frames, and what the loop waits for.

On real sockets with `serve` on a thread of its own, as tests/test_ingest_loop.py, over a
compaction whose steps are the test's. What a step does is tests/test_compactor.py's.
"""

import os
import select
import selectors
import threading
from typing import Any, override

import pytest

from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.infrastructure import compactor
from tests.port_client import NO_REPORTS, labelled
from tests.serving import WAIT, Gate, Samples
from tests.serving_port import Compaction, serving_port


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
    compaction = Compaction(lambda: done.append("step"))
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
    compaction = Compaction(step)
    compaction.state = compactor.Compactor.State.WRITING  # a step is due at once
    with serving_port(store, compactor=compaction) as served:
        client = served.client()
        client.report(NO_REPORTS)  # its connection is taken: only the frame is new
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

    class Noted(Compaction):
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
    compaction = Compaction(lambda: None)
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

    compaction = Compaction(step)
    try:
        with serving_port(open_memory_store(MemoryMedium()), compactor=compaction) as served:
            client = served.client()
            for _ in range(2):
                due.set()
                client.report(NO_REPORTS)  # wakes the idle loop: a build starts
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

    compaction = Compaction(step)
    with serving_port(open_memory_store(MemoryMedium()), compactor=compaction) as served:
        served.client().report(NO_REPORTS)  # one frame, then none
        assert written.wait(WAIT), "the loop waited with a slice to write"
    assert set(waits) == {0, 0.5}
