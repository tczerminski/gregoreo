"""Loads made once, whoever else wants them meanwhile (single-flight): the
first caller for a key loads; callers for the same key while it does wait
for it, and share its value or its failure. What series_cache.py's cold
reads go through, so eight readers of one cold segment decode it once.

Options were a lock per key held for the load (the same waiting, but a
failure is not shared: each waiter would load again, one after another),
futures from concurrent.futures (an executor for what runs on the caller's
thread anyway), or this: an Event per load under way.
"""

import threading
from collections.abc import Callable, Hashable
from dataclasses import dataclass, field


@dataclass
class _Flight:
    """A load under way: the callers that want it too wait for `done`, then
    share its `value`, or its `error`."""

    done: threading.Event = field(default_factory=threading.Event)
    value: object = None
    error: BaseException | None = None


class Flights[K: Hashable]:
    """Loads under way, by key. A key is free again once its load ended: what
    to keep of a load is the caller's (it looks again as the next leader)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._flights: dict[K, _Flight] = {}

    def once[T](self, key: K, load: Callable[[], T]) -> T:
        with self._lock:
            flight = self._flights.get(key)
            leader = flight is None
            if flight is None:
                flight = self._flights[key] = _Flight()
        if not leader:
            flight.done.wait()
            if flight.error is not None:
                # Its own error, caused by the leader's: one exception object
                # raised in many threads would share (and grow) one traceback.
                # The loads raise LogMoved or LogRefused, both made from args.
                raise type(flight.error)(*flight.error.args) from flight.error
            return flight.value  # type: ignore[return-value]
        try:
            flight.value = load()
            return flight.value  # type: ignore[return-value]
        except BaseException as error:
            flight.error = error
            raise
        finally:
            with self._lock:
                del self._flights[key]
            flight.done.set()
