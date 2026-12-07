from collections.abc import Iterable, Iterator, Mapping
from typing import Protocol

from gregoreo.domain import DomainEvent, Labels, Projection, Recorded, Sample, SeriesRegistry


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
    """

    def __init__(self, log: EventLog, projections: Iterable[Projection] = ()) -> None:
        """Rebuilds the registry and all projections from the log."""
        self._log = log
        self._registry = SeriesRegistry()
        self._projections = list(projections)
        for entry in self._log.recover():
            self._dispatch(entry)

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
        return lsn

    def subscribe(self, projection: Projection) -> None:
        """Attach a new projection: warm it up from history, then keep it live."""
        for entry in self._log.read():
            projection.apply(entry)
        self._projections.append(projection)

    def _dispatch(self, entry: Recorded) -> None:
        self._registry.apply(entry.event)
        for projection in self._projections:
            projection.apply(entry)

    def close(self) -> None:
        self._log.close()

    def __enter__(self) -> "TimeSeriesStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
