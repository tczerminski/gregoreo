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

from gregoreo.query.application.chart import LogRefused


@dataclass
class _Flight[T]:
    """A load under way: the callers that want it too wait for `done`, then
    share its `value` (a list of one once loaded), or its `error`."""

    done: threading.Event = field(default_factory=threading.Event)
    # A list of one, not `T | None`: a waiter unpacks it as a T, with no
    # None to rule out (a load may itself answer None).
    value: list[T] = field(default_factory=list)
    error: BaseException | None = None


class Flights[K: Hashable, T]:
    """Loads under way, by key. A key is free again once its load ended: what
    to keep of a load is the caller's (it looks again as the next leader).

    A waiter raises its own copy of the leader's error, made from its args:
    the loads are expected to raise LogMoved or LogRefused (a feed's
    contract), which are. Any other error that can't be made again from its
    args reaches a waiter as LogRefused with its text, caused by it: never
    lost, never the leader's object."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._flights: dict[K, _Flight[T]] = {}

    def once(self, key: K, load: Callable[[], T]) -> T:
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
                try:
                    copy = type(flight.error)(*flight.error.args)
                except Exception:  # noqa: BLE001 (raises it as LogRefused, by its text)
                    copy = LogRefused(str(flight.error))
                raise copy from flight.error
            [value] = flight.value
            return value
        try:
            value = load()
            flight.value.append(value)
            return value
        except BaseException as error:
            flight.error = error
            raise
        finally:
            with self._lock:
                del self._flights[key]
            flight.done.set()
