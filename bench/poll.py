"""A Prometheus-like polling evaluator over the same check state machine."""

import time
from collections.abc import Sequence

from bench.rules import Rule
from gregoreo.facts.domain import Recorded, Sample, SampleAppended, SeriesDefined, SeriesId
from gregoreo.facts.domain.checks import AlertTransition
from gregoreo.ingest.application import TimeSeriesStore


class PollingEvaluator:
    """Every `interval` seconds of data time, each check queries the store for
    the latest sample of every matching series and evaluates it as one sample
    stamped with the tick time.

    The checks are the ones push uses; only the evaluation model differs. The
    LSNs in their transitions are evaluation sequence numbers, not log
    positions. Like a rule group, checks run one after another on each tick.
    """

    def __init__(self, store: TimeSeriesStore, rules: Sequence[Rule], interval: int) -> None:
        self.store = store
        self.rules = list(rules)
        self.interval = interval
        self.query_ns = 0  # wall time spent in store.latest, the rest is evaluation
        self._known: list[set[SeriesId]] = [set() for _ in self.rules]
        self._seq = -1

    def due(self, t: int) -> bool:
        return t % self.interval == 0

    def tick(self, t: int) -> list[AlertTransition]:
        out: list[AlertTransition] = []
        for rule, known in zip(self.rules, self._known, strict=True):
            check = rule.check
            q0 = time.perf_counter_ns()
            rows = self.store.latest(rule.matcher)
            self.query_ns += time.perf_counter_ns() - q0
            for series_id, labels, sample in rows:
                if series_id not in known:
                    known.add(series_id)
                    check.apply(Recorded(self._next(), SeriesDefined(series_id, labels)))
                # Stamped with the tick time, as a rule engine evaluates "the
                # value now" and measures `for` between its evaluations, not
                # between samples. Polling at the scrape interval then gives
                # exactly push's
                # decisions (tests/test_bench.py), which is what makes every
                # other comparison fair.
                event = SampleAppended(series_id, Sample(t, sample.value))
                check.apply(Recorded(self._next(), event))
            # Each check queries on its own and there is no cache across
            # checks: that is how a rule group evaluates, and caching would
            # be an optimization of poll that push doesn't get either.
            out += check.drain()
        return out

    def _next(self) -> int:
        self._seq += 1
        return self._seq
