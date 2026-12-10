from dataclasses import dataclass
from typing import TYPE_CHECKING

from gregoreo.domain.labels import Labels
from gregoreo.domain.series import Sample, SeriesId

if TYPE_CHECKING:
    # Only for the alias: Delivered refers to check states, and checks
    # import this module. A `type` alias is evaluated lazily, so this is enough.
    from gregoreo.domain.delivery import Delivered


@dataclass(frozen=True, slots=True)
class SeriesDefined:
    series_id: SeriesId
    labels: Labels


@dataclass(frozen=True, slots=True)
class SampleAppended:
    series_id: SeriesId
    sample: Sample


# Delivered joined the domain events with docs/adr/0017: who was told, how,
# where and when is part of an all-in-one alerting box, not bookkeeping.
type DomainEvent = SeriesDefined | SampleAppended | Delivered


@dataclass(frozen=True, slots=True)
class Recorded[E = DomainEvent]:
    """An event as it sits in the log.

    The LSN is the event's position in the single source of truth: it lets a
    consumer say exactly which data a decision was based on.
    """

    lsn: int
    # Generic with a default, so a projection says just `Recorded`, and code
    # that knows the event's type (a Delivered just written) can say so.
    event: E
