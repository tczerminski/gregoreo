"""The checks a configuration runs, with the matcher each one selects series by.

Every scenario but mixed runs K identical ThresholdChecks matching every
series: the worst case, N x K evaluations per scrape. mixed runs K varied
checks, most of them selecting a small part of the series, as a real rule
set does:

- a few global ones (every series): c000 plus one per 500 checks,
- 5% per metric (1/10 of the series),
- the rest per job and metric (1/200 of the series);

and of those, 60% plain thresholds (0.9, 0.95 or 1.2), 25% thresholds with
debounce and resolve_debounce of 5, 15 or 30 s, 15% thresholds with a
debounce of 3 samples (they fire on the 3rd one in a row). The first
check, c000, is always a global threshold at 0.9 with no debounce: latency
and misses are read from it, so they stay pure detection in every scenario.
"""

import random
from collections.abc import Mapping
from dataclasses import dataclass

from bench.workload import JOBS, METRICS, THRESHOLD, Workload
from gregoreo.facts.domain.checks import Duration, Samples, SeriesCheck, ThresholdCheck

MATCHER = {"job": "bench"}
REFERENCE_CHECK = "c000"
# One alert per series, as vmalert has one per label set (docs/adr/0028):
# latency and misses are read per series, and the comparison with a real
# stack needs the same alerts on both sides. Without it a check would be
# one alert for the whole workload.
PER_SERIES = ("series",)


@dataclass(frozen=True)
class Rule:
    check: SeriesCheck
    matcher: Mapping[str, str]


def make_checks(k: int) -> list[ThresholdCheck]:
    """K identical checks matching every series, no debounce."""
    return [
        ThresholdCheck(f"c{i:03d}", MATCHER, threshold=THRESHOLD, independent_by=PER_SERIES)
        for i in range(k)
    ]


def make_rules(workload: Workload, k: int) -> list[Rule]:
    if workload.scenario != "mixed":
        return [Rule(check, MATCHER) for check in make_checks(k)]
    rng = random.Random(f"{workload.seed}:rules:{k}")
    reference = ThresholdCheck(REFERENCE_CHECK, {}, threshold=THRESHOLD, independent_by=PER_SERIES)
    rules = [Rule(reference, {})]
    globals_ = 1 + k // 500
    for i in range(1, k):
        name = f"c{i:03d}"
        scope = rng.random()
        job, metric = f"j{rng.randrange(JOBS):02d}", f"m{rng.randrange(METRICS)}"
        if i < globals_:
            matcher = {}
        elif scope < 0.05:
            matcher = {"metric": metric}
        else:
            matcher = {"job": job, "metric": metric}
        kind = rng.random()
        if kind < 0.60:
            check = ThresholdCheck(
                name,
                matcher,
                threshold=rng.choice((0.9, 0.95, 1.2)),
                independent_by=PER_SERIES,
            )
        elif kind < 0.85:
            hold = rng.choice((5, 15, 30))
            check = ThresholdCheck(
                name,
                matcher,
                threshold=THRESHOLD,
                debounce=Duration(hold),
                resolve_debounce=Duration(hold),
                independent_by=PER_SERIES,
            )
        else:
            check = ThresholdCheck(
                name,
                matcher,
                threshold=THRESHOLD,
                debounce=Samples(3),
                independent_by=PER_SERIES,
            )
        rules.append(Rule(check, matcher))
    return rules


def checks_per_series(workload: Workload, rules: list[Rule]) -> float:
    """How many checks match a series, on average: what each sample really needs."""
    series = workload.labels[: workload.n]
    hits = sum(
        all(labels.get(key) == value for key, value in rule.matcher.items())
        for labels in series
        for rule in rules
    )
    return hits / len(series)
