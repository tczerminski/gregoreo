"""What the tests of a running `serve` share: a gate in the store, and an end that is told."""

import threading
from collections.abc import Callable, Iterable, Mapping
from typing import NoReturn

from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.store import TimeSeriesStore

# Seconds: only ever reached when a test is already failing, so long enough for
# a machine running a test on every CPU.
WAIT = 60

type Samples = Iterable[tuple[Mapping[str, str], int, float]]


class Exited(BaseException):
    """A test's `fail_stop` in place of the end of the process: it unwinds `serve`."""


def exited() -> NoReturn:
    """The `fail_stop` that raises it."""
    raise Exited


class Gate:
    """Holds the first `append_batch` of `store` until `release`, and keeps every
    batch's result. `then`: called in place of the held batch's write."""

    def __init__(self, store: TimeSeriesStore, then: Callable[[], None] | None = None) -> None:
        self.entered, self.release = threading.Event(), threading.Event()
        self.calls = 0
        self.results: list[BatchResult] = []
        append_batch = store.append_batch

        def held(samples: Samples) -> BatchResult:
            self.calls += 1
            if self.calls == 1:
                self.entered.set()
                assert self.release.wait(WAIT), "the test never released the loop"
                if then is not None:
                    then()
            result = append_batch(samples)
            self.results.append(result)
            return result

        vars(store)["append_batch"] = held


def closes_of(store: TimeSeriesStore) -> list[int]:
    """One entry per `close()` of `store` from now on, numbered from 0."""
    closes: list[int] = []
    close = store.close

    def closing() -> None:
        closes.append(len(closes))
        close()

    vars(store)["close"] = closing
    return closes


def raising(error: BaseException) -> Callable[[], None]:
    def fail() -> None:
        raise error

    return fail
