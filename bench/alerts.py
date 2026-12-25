"""Tells a benchmark of each alert's decision, at the moment the store has it in its log."""

from collections.abc import Callable
from typing import override

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Projection,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import AlertChanged, AlertTransition, Cause


class Alerts(Projection):
    """A projection that calls `decided` with each alert's decision a sample made.

    `ingest` sends nothing, so a benchmark has no notifier to be called. Options were
    reading `store.owed` after each append (it copies all that is owed and nobody reports a
    delivery here: quadratic in the number of alerts, inside the time measured) or this.
    Cost: one more call per sample, for a projection that is no Observer gets them all, so
    a run with no checks needs one too, or it would look cheaper than it is. And `decided` is
    called once the decision is durable in the WAL, before the audit's sync.
    """

    def __init__(self, decided: Callable[[AlertTransition], None]) -> None:
        self._decided = decided
        self._labels: dict[SeriesId, Labels] = {}
        self._sample = Sample(0, 0.0)  # the last one: what decided, if a decision follows it

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SampleAppended(_, sample):
                self._sample = sample
            case SeriesDefined(series_id, labels):
                self._labels[series_id] = labels
            case AlertChanged() as alert:
                assert entry.cause is not None  # a recorded decision names its sample
                self._decided(
                    AlertTransition(
                        alert.check,
                        alert.version,
                        alert.group,
                        alert.from_state,
                        alert.to_state,
                        entry.cause,
                        self._sample.timestamp,
                        alert.series_id,
                        self._labels[alert.series_id],
                        self._sample.value,
                        Cause.SAMPLE,
                    )
                )
            case _:
                pass  # nothing else is an alert's decision
