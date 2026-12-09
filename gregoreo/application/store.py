import logging
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import Protocol

from gregoreo.application.delivery import DeliveryCursor, MemoryCursor, Notifier, Silent
from gregoreo.domain import (
    DomainEvent,
    Labels,
    Projection,
    Recorded,
    Sample,
    SeriesId,
    SeriesRegistry,
)
from gregoreo.domain.checks import Check, Transition

logger = logging.getLogger(__name__)


class EventLog(Protocol):
    def append(self, event: DomainEvent) -> int: ...
    def recover(self) -> Iterator[Recorded]: ...
    def read(self, start: int = 0) -> Iterator[Recorded]: ...
    def close(self) -> None: ...


@dataclass(frozen=True)
class Quarantine:
    """A projection taken out of dispatch because `apply` raised at `lsn`."""

    projection: Projection
    lsn: int
    error: Exception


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

    A projection whose `apply` raises is quarantined: taken out of dispatch
    and its state no longer trusted. Decisions it made from earlier records
    are still delivered; whatever the failing record produced is dropped. Replay
    hits the same record, so the projection is quarantined at the same LSN
    again and the store always starts. The registry is not a projection: an
    error there means the log itself is inconsistent, and stays fatal.
    """

    def __init__(
        self,
        log: EventLog,
        projections: Iterable[Projection] = (),
        notifier: Notifier | None = None,
        cursor: DeliveryCursor | None = None,
    ) -> None:
        """Rebuilds the registry and all projections from the log, then
        delivers whatever was owed when the process stopped."""
        self._log = log
        self._registry = SeriesRegistry()
        self._projections = list(projections)
        self._checks = [p for p in self._projections if isinstance(p, Check)]
        names = [c.name for c in self._checks]
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"duplicate check names: {', '.join(duplicates)}")
        self._notifier = notifier if notifier is not None else Silent()
        self._cursor = cursor if cursor is not None else MemoryCursor()
        self._quarantined: list[Quarantine] = []
        self._salvaged: list[Transition] = []  # from quarantined checks, not yet drained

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
                logger.exception(
                    "notifier failed; %d transition(s) stay pending", len(self._pending) - sent
                )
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

    def latest(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """Read-only: the newest sample of every series whose labels include `matcher`.

        Not part of the write path; it exists so a polling evaluator can be
        compared against checks evaluated on write.
        """
        return self._registry.latest(matcher)

    @property
    def pending(self) -> tuple[Transition, ...]:
        """Transitions not yet accepted by the notifier, in LSN order."""
        return tuple(self._pending)

    @property
    def quarantined(self) -> tuple[Quarantine, ...]:
        return tuple(self._quarantined)

    def subscribe(self, projection: Projection) -> None:
        """Attach a new projection: warm it up from history, then keep it live."""
        if isinstance(projection, Check) and projection.name in self._check_names():
            raise ValueError(f"duplicate check name: {projection.name}")
        for entry in self._log.read():
            try:
                projection.apply(entry)
            except Exception as error:
                self._quarantine(projection, entry.lsn, error)
                return
        self._projections.append(projection)
        if isinstance(projection, Check):
            projection.drain()  # decisions about the past: discard
            self._checks.append(projection)

    def _dispatch(self, entry: Recorded) -> None:
        self._registry.apply(entry.event)  # fatal on error: see the class docstring
        for projection in tuple(self._projections):
            try:
                projection.apply(entry)
            except Exception as error:
                self._quarantine(projection, entry.lsn, error)

    def _quarantine(self, projection: Projection, lsn: int, error: Exception) -> None:
        name = getattr(projection, "name", type(projection).__name__)
        logger.error("projection %s quarantined at LSN %d", name, lsn, exc_info=error)
        # By identity: two projections may well compare equal.
        self._projections = [p for p in self._projections if p is not projection]
        if any(c is projection for c in self._checks):
            self._checks = [c for c in self._checks if c is not projection]
            # Decisions from records before the failing one came from a sound
            # state and keep their place in delivery; whatever the failing
            # record produced is dropped with the half-updated state.
            try:
                self._salvaged += [t for t in projection.drain() if t.lsn < lsn]
            except Exception:
                logger.exception("could not drain quarantined check %s", name)
        self._quarantined.append(Quarantine(projection, lsn, error))

    def _check_names(self) -> set[str]:
        """Names of active and quarantined checks: a quarantined check's
        transitions may still be on their way, so its name stays taken."""
        quarantined = (q.projection for q in self._quarantined)
        return {c.name for c in (*self._checks, *quarantined) if isinstance(c, Check)}

    def _drain_checks(self) -> list[Transition]:
        salvaged, self._salvaged = self._salvaged, []
        return salvaged + [t for check in self._checks for t in check.drain()]

    def close(self) -> None:
        self._log.close()

    def __enter__(self) -> "TimeSeriesStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def _by_lsn(transition: Transition) -> int:
    return transition.lsn
