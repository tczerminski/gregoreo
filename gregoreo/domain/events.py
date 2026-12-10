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


@dataclass(frozen=True, slots=True)
class ConfigApplied:
    """The checks the store runs from now on: these identities.

    docs/adr/0026. `identities` are `name@version` (Check.identity), sorted
    and unique, so the same set is always the same event. `sha` is the
    commit of the config repo it came from, "" when none is known (checks
    built in code). `at` is wall clock, ms, like Delivery.at: a fact about
    when, not something a replay decides again.

    Its LSN is where the change happened: identities that went have their
    open alerts closed there, identities that came announce there. Written
    when the set changes, and also with the same set when an identity not
    in it still has an alert open (a check added with subscribe, whose
    FIRING went out): that one is closed there too (docs/adr/0028).
    """

    sha: str
    identities: tuple[str, ...]
    at: int

    def __post_init__(self) -> None:
        # Sorted and unique, checked rather than normalized: a caller passing
        # anything else has a bug, and a decoder getting anything else is
        # reading bytes we didn't write.
        if list(self.identities) != sorted(set(self.identities)):
            raise ValueError("identities must be sorted and unique")


# Delivered joined the domain events with docs/adr/0017: who was told, how,
# where and when is part of an all-in-one alerting box, not bookkeeping.
# ConfigApplied with docs/adr/0026: which checks ran when is what an audit
# of a decision needs next to the data.
type DomainEvent = SeriesDefined | SampleAppended | Delivered | ConfigApplied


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
