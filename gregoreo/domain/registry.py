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
        # Inverted index for reads: label pair -> series having it, in id order
        # (a dict used as an ordered set). Updated only when a series is defined.
        #
        # Why: without it, latest(matcher) scanned every series, and the
        # polling baseline was charged for work no real TSDB does, flattering
        # push. Costs memory per label pair, and nothing per sample. Not
        # used by the write path (push routes per series, see the store).
        self._postings: dict[tuple[str, str], dict[SeriesId, None]] = {}

    def get(self, labels: Labels) -> Series | None:
        return self._by_labels.get(labels)

    def latest(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """The newest sample of every series whose labels include `matcher`, in id order."""
        if not matcher:
            candidates = self._by_id.keys()
        else:
            postings = sorted((self._postings.get(pair, {}) for pair in matcher.items()), key=len)
            smallest, rest = postings[0], postings[1:]
            candidates = [sid for sid in smallest if all(sid in p for p in rest)]
        out = []
        for sid in candidates:
            series = self._by_id[sid]
            if series.samples:
                out.append((sid, series.labels, series.samples[-1]))
        return out

    def record(self, labels: Labels, sample: Sample) -> list[DomainEvent]:
        series = self._by_labels.get(labels)
        if series is not None:
            series.ensure_accepts(sample)
            return [SampleAppended(series.id, sample)]
        # max + 1 is O(N) per new series, O(N^2) for a burst of new series:
        # the benchmark's spike spends most of its time here. Kept for now on
        # purpose, measured and reported rather than fixed in passing; a
        # counter rebuilt on replay is the obvious fix. IDs are never reused
        # only because series are never deleted.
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
                for pair in labels.pairs:
                    self._postings.setdefault(pair, {})[series_id] = None
            case SampleAppended(series_id, sample):
                series = self._by_id.get(series_id)
                if series is None:
                    raise UnknownSeries(f"sample for undefined series {series_id}")
                series.append(sample)
