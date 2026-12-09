"""A deterministic, seeded workload: series values and injected anomalies.

Everything here is a pure function of the parameters and the seed, so the
push and poll runs of one configuration see exactly the same data.
"""

import random
from dataclasses import dataclass, field
from functools import cached_property

SCENARIOS = ("steady", "spike", "storm", "mixed")
JOBS, METRICS = 20, 10  # mixed: series i is job i % JOBS, metric (i // JOBS) % METRICS
THRESHOLD = 0.9
DURATIONS = (2, 5, 10, 30, 120)  # anomaly lengths in seconds; some shorter than 15 s and 60 s polls
SPIKE_FACTOR = 10
SPIKE_LENGTH = 30
STORM_LENGTH = 20
# The storm starts this many seconds after the middle of the run. The middle is a
# multiple of every poll interval in the presets; starting on a tick would be
# the best case for poll, so it starts off the tick (one arbitrary phase).
STORM_OFFSET = 7


@dataclass(frozen=True, slots=True)
class Anomaly:
    """Series `series` is above the threshold for data times [start, start + duration)."""

    series: int
    start: int
    duration: int
    kind: str = "steady"

    @property
    def end(self) -> int:
        return self.start + self.duration


@dataclass(frozen=True)
class Workload:
    """N series scraped once per second of data time for `duration` seconds.

    steady: a fraction of series get anomalies of known lengths at known times.
    spike:  as steady, plus SPIKE_FACTOR x the series for SPIKE_LENGTH seconds.
    storm:  as steady, plus half of the series crossing the threshold in one scrape.
    mixed:  as steady, but series carry job, metric and instance labels, so checks
            can select a part of them (see bench.rules).
    """

    scenario: str
    n: int
    duration: int
    seed: int
    anomalies: tuple[Anomaly, ...] = field(default=(), compare=False)

    @classmethod
    def generate(
        cls, scenario: str, n: int, duration: int, seed: int, fraction: float = 0.1
    ) -> "Workload":
        if scenario not in SCENARIOS:
            raise ValueError(f"unknown scenario {scenario!r}")
        rng = random.Random(f"{seed}:anomalies:{scenario}:{n}:{duration}")
        anomalies: list[Anomaly] = []
        for series in sorted(rng.sample(range(n), max(1, round(n * fraction)))):
            t = rng.randint(5, 30)
            while True:
                length = rng.choice(DURATIONS)
                if t + length >= duration:
                    break
                anomalies.append(Anomaly(series, t, length))
                t += length + rng.randint(5, 30)
        if scenario == "storm":
            at = duration // 2 + STORM_OFFSET
            stormed = set(rng.sample(range(n), n // 2))
            # A storm series must be below the threshold just before and after
            # the storm, so each anomaly is a separate, attributable event.
            anomalies = [
                a
                for a in anomalies
                if a.series not in stormed or a.end < at - 1 or a.start > at + STORM_LENGTH + 1
            ]
            anomalies += [Anomaly(s, at, STORM_LENGTH, "storm") for s in sorted(stormed)]
        anomalies.sort(key=lambda a: (a.start, a.series))
        return cls(scenario, n, duration, seed, tuple(anomalies))

    @property
    def spike_window(self) -> range:
        if self.scenario != "spike":
            return range(0)
        start = self.duration // 3
        return range(start, start + SPIKE_LENGTH)

    @property
    def storm_start(self) -> int | None:
        return self.duration // 2 + STORM_OFFSET if self.scenario == "storm" else None

    @property
    def max_series(self) -> int:
        return self.n * SPIKE_FACTOR if self.scenario == "spike" else self.n

    def series_at(self, t: int) -> int:
        """How many series are scraped at data time t."""
        return self.n * SPIKE_FACTOR if t in self.spike_window else self.n

    @cached_property
    def labels(self) -> list[dict[str, str]]:
        if self.scenario == "mixed":
            return [mixed_labels(i) for i in range(self.max_series)]
        return [{"job": "bench", "series": str(i)} for i in range(self.max_series)]

    @cached_property
    def _active(self) -> dict[int, set[int]]:
        active: dict[int, set[int]] = {}
        for a in self.anomalies:
            for t in range(a.start, a.end):
                active.setdefault(t, set()).add(a.series)
        return active

    def scrape(self, t: int) -> list[float]:
        """Values of series 0..series_at(t)-1 at data time t."""
        rng = random.Random(f"{self.seed}:scrape:{t}")
        above = self._active.get(t, set())
        return [
            0.95 + 0.5 * rng.random() if i in above else 0.2 + 0.4 * rng.random()
            for i in range(self.series_at(t))
        ]

    @property
    def samples(self) -> int:
        return sum(self.series_at(t) for t in range(self.duration))


def mixed_labels(i: int) -> dict[str, str]:
    """Series i of the mixed scenario: every (job, metric) pair has N / 200 instances."""
    return {
        "job": f"j{i % JOBS:02d}",
        "metric": f"m{(i // JOBS) % METRICS}",
        "instance": f"i{i // (JOBS * METRICS)}",
        "series": str(i),
    }
