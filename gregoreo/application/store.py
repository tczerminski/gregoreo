import logging
from collections.abc import Iterable, Iterator, Mapping
from typing import Protocol

from gregoreo.application.delivery import DeliveryCursor, MemoryCursor, Notifier, Silent
from gregoreo.domain import DomainEvent, Labels, Projection, Recorded, Sample, SeriesRegistry
from gregoreo.domain.checks import Check, Transition

logger = logging.getLogger(__name__)


class EventLog(Protocol):
    def append(self, event: DomainEvent) -> int: ...
    def recover(self) -> Iterator[Recorded]: ...
    def read(self, start: int = 0) -> Iterator[Recorded]: ...
    def close(self) -> None: ...


class TimeSeriesStore:
    """The write path: the log is the single source of truth, everything else is derived.

    Projections (check state, for instance) are fed each event right after it
    is durable, so they react to data as it arrives instead of polling for it,
    and they never see anything a crash could take back.

    Checks' decisions are delivered at least once. Every transition waits in
    `pending`, ordered by LSN, until the notifier accepts it; the delivery
    cursor remembers the LSN up to which everything was delivered. On restart
    the log rebuilds every decision, and those past the cursor are owed again.
    Warming up a new check discards its decisions: they are about the past.
    """

    def __init__(self, log: EventLog, projections: Iterable[Projection] = (),
                 notifier: Notifier | None = None,
                 cursor: DeliveryCursor | None = None) -> None:
        """Rebuilds the registry and all projections from the log, then
        delivers whatever was owed when the process stopped."""
        self._log = log
        self._registry = SeriesRegistry()
        self._projections = list(projections)
        self._checks = [p for p in self._projections if isinstance(p, Check)]
        self._notifier = notifier if notifier is not None else Silent()
        self._cursor = cursor if cursor is not None else MemoryCursor()

        last_lsn = -1
        for entry in self._log.recover():
            self._dispatch(entry)
            last_lsn = entry.lsn
        replayed = sorted(self._drain_checks(), key=_by_lsn)

        delivered = self._cursor.load()
        if delivered is None:
            # First start: the history is not news. Delivery starts after the
            # last record, so the first new one (at the old end) is still owed.
            delivered = last_lsn
            self._cursor.save(delivered)
        self._delivered = delivered
        self._pending = [t for t in replayed if t.lsn > delivered]
        self.deliver()

    def append(self, labels: Mapping[str, str], timestamp: int, value: float) -> int:
        """
        Append a sample, defining the series first if it is new.
        Returns the LSN of the sample record.
        """
        events = self._registry.record(Labels.of(labels), Sample(timestamp, value))
        lsn = -1
        for event in events:
            lsn = self._log.append(event)
            self._dispatch(Recorded(lsn, event))
        self._pending.extend(sorted(self._drain_checks(), key=_by_lsn))
        self.deliver()
        return lsn

    def deliver(self) -> None:
        """Notify pending transitions in LSN order, stopping at the first failure.

        A failure is logged, not raised: the sample is already durable, and
        whatever wasn't delivered stays pending for the next try. The cursor
        is saved once per round and only passes an LSN when every transition
        with that LSN went out; a crash in between means re-delivery, which
        at-least-once allows.
        """
        sent = 0
        for transition in self._pending:
            try:
                self._notifier.notify(transition)
            except Exception:
                logger.exception("notifier failed; %d transition(s) stay pending",
                                 len(self._pending) - sent)
                break
            sent += 1
        if not sent:
            return
        done, self._pending = self._pending[:sent], self._pending[sent:]
        owed = self._pending[0].lsn if self._pending else None
        safe = [t.lsn for t in done if owed is None or t.lsn < owed]
        if safe and safe[-1] > self._delivered:
            self._delivered = safe[-1]
            self._cursor.save(self._delivered)

    @property
    def pending(self) -> tuple[Transition, ...]:
        """Transitions not yet accepted by the notifier, in LSN order."""
        return tuple(self._pending)

    def subscribe(self, projection: Projection) -> None:
        """Attach a new projection: warm it up from history, then keep it live."""
        for entry in self._log.read():
            projection.apply(entry)
        self._projections.append(projection)
        if isinstance(projection, Check):
            projection.drain()  # decisions about the past: discard
            self._checks.append(projection)

    def _dispatch(self, entry: Recorded) -> None:
        self._registry.apply(entry.event)
        for projection in self._projections:
            projection.apply(entry)

    def _drain_checks(self) -> list[Transition]:
        return [t for check in self._checks for t in check.drain()]

    def close(self) -> None:
        self._log.close()

    def __enter__(self) -> "TimeSeriesStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def _by_lsn(transition: Transition) -> int:
    return transition.lsn
