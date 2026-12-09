from dataclasses import dataclass

from gregoreo.domain.labels import Labels
from gregoreo.domain.series import Sample, SeriesId


@dataclass(frozen=True, slots=True)
class SeriesDefined:
    series_id: SeriesId
    labels: Labels


@dataclass(frozen=True, slots=True)
class SampleAppended:
    series_id: SeriesId
    sample: Sample


type DomainEvent = SeriesDefined | SampleAppended


@dataclass(frozen=True, slots=True)
class Recorded[E = DomainEvent]:
    """An event as it sits in the log.

    The LSN is the event's position in the single source of truth: it lets a
    consumer say exactly which data a decision was based on. Projections only
    ever see domain events; the log also holds records of the application
    (see gregoreo.application.delivery.Delivered).
    """

    lsn: int
    event: E
