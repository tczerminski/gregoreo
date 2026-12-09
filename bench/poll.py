"""A Prometheus-like polling evaluator over the same check state machine."""

import time
from collections.abc import Mapping, Sequence

from gregoreo.application import TimeSeriesStore
from gregoreo.domain import Recorded, Sample, SampleAppended, SeriesDefined, SeriesId
from gregoreo.domain.checks import SeriesCheck, Transition


class PollingEvaluator:
    """Every `interval` seconds of data time, each check queries the store for
    the latest sample of every matching series and evaluates it as one sample
    stamped with the tick time.

    The checks are the ones push uses; only the evaluation model differs. The
    LSNs in their transitions are evaluation sequence numbers, not log
    positions. Like a rule group, checks run one after another on each tick.
    """

    def __init__(
        self,
        store: TimeSeriesStore,
        checks: Sequence[SeriesCheck],
        matcher: Mapping[str, str],
        interval: int,
    ) -> None:
        self.store = store
        self.checks = list(checks)
        self.matcher = dict(matcher)
        self.interval = interval
        self.query_ns = 0  # wall time spent in store.latest, the rest is evaluation
        self._known: list[set[SeriesId]] = [set() for _ in self.checks]
        self._seq = -1

    def due(self, t: int) -> bool:
        return t % self.interval == 0

    def tick(self, t: int) -> list[Transition]:
        out: list[Transition] = []
        for check, known in zip(self.checks, self._known, strict=True):
            q0 = time.perf_counter_ns()
            rows = self.store.latest(self.matcher)
            self.query_ns += time.perf_counter_ns() - q0
            for series_id, labels, sample in rows:
                if series_id not in known:
                    known.add(series_id)
                    check.apply(Recorded(self._next(), SeriesDefined(series_id, labels)))
                event = SampleAppended(series_id, Sample(t, sample.value))
                check.apply(Recorded(self._next(), event))
            out += check.drain()
        return out

    def _next(self) -> int:
        self._seq += 1
        return self._seq
