from collections.abc import Mapping

from gregoreo.domain.events import DomainEvent, SampleAppended, SeriesDefined
from gregoreo.domain.labels import Labels
from gregoreo.domain.series import Sample, Series, SeriesId


class UnknownSeries(Exception):
    pass


class DuplicateSeries(Exception):
    pass


class SeriesRegistry:
    """Aggregate root: all series and their samples.
    `record` decides which events a command produces without changing state;
    `apply` is the only place state changes, used both live and on recovery.
    """

    def __init__(self) -> None:
        self._by_id: dict[SeriesId, Series] = {}
        self._by_labels: dict[Labels, Series] = {}

    def get(self, labels: Labels) -> Series | None:
        return self._by_labels.get(labels)

    def latest(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """The newest sample of every series whose labels include `matcher`."""
        wanted = matcher.items()
        return [
            (series.id, series.labels, series.samples[-1])
            for series in self._by_id.values()
            if series.samples and wanted <= set(series.labels.pairs)
        ]

    def record(self, labels: Labels, sample: Sample) -> list[DomainEvent]:
        series = self._by_labels.get(labels)
        if series is not None:
            series.ensure_accepts(sample)
            return [SampleAppended(series.id, sample)]
        series_id = SeriesId(max(self._by_id, default=0) + 1)
        return [SeriesDefined(series_id, labels), SampleAppended(series_id, sample)]

    def apply(self, event: DomainEvent) -> None:
        match event:
            case SeriesDefined(series_id, labels):
                if series_id in self._by_id or labels in self._by_labels:
                    raise DuplicateSeries(f"series {series_id} {labels} already defined")
                series = Series(series_id, labels)
                self._by_id[series_id] = series
                self._by_labels[labels] = series
            case SampleAppended(series_id, sample):
                series = self._by_id.get(series_id)
                if series is None:
                    raise UnknownSeries(f"sample for undefined series {series_id}")
                series.append(sample)
