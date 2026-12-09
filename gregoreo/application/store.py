from collections.abc import Iterable, Iterator, Mapping
from typing import Protocol

from gregoreo.domain import DomainEvent, Labels, Projection, Recorded, Sample, SeriesRegistry
from gregoreo.domain.checks import Check, Transition


class EventLog(Protocol):
    def append(self, event: DomainEvent) -> int: ...
    def recover(self) -> Iterator[Recorded]: ...
    def read(self, start: int = 0) -> Iterator[Recorded]: ...
    def close(self) -> None: ...


class Notifier(Protocol):
    def notify(self, transition: Transition) -> None: ...


class _Silent:
    def notify(self, transition: Transition) -> None:
        pass


class TimeSeriesStore:
    """The write path: the log is the single source of truth, everything else is derived.

    Projections (check state, for instance) are fed each event right after it
    is durable, so they react to data as it arrives instead of polling for it,
    and they never see anything a crash could take back.

    Checks' decisions reach the notifier only on the live path. Rebuilding
    state from the log (on startup, or warming up a new check) reproduces the
    same decisions and throws them away: they were already sent, or happened
    before the check existed.
    """

    def __init__(self, log: EventLog, projections: Iterable[Projection] = (),
                 notifier: Notifier | None = None) -> None:
        """Rebuilds the registry and all projections from the log."""
        self._log = log
        self._registry = SeriesRegistry()
        self._projections = list(projections)
        self._checks = [p for p in self._projections if isinstance(p, Check)]
        self._notifier = notifier if notifier is not None else _Silent()
        for entry in self._log.recover():
            self._dispatch(entry)
        self._drain_checks()  # replayed decisions: discard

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
        for transition in self._drain_checks():
            self._notifier.notify(transition)
        return lsn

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
