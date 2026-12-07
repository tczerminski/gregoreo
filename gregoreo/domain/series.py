from dataclasses import dataclass, field
from typing import NewType

from gregoreo.domain.labels import Labels

SeriesId = NewType("SeriesId", int)


class OutOfOrderSample(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Sample:
    timestamp: int
    value: float


@dataclass(slots=True)
class Series:
    """A series' samples, strictly increasing in time.

    Checks measure time (e.g. debounce durations) from sample timestamps, so a
    sample older than one already seen would move a check's clock backwards.
    """

    id: SeriesId
    labels: Labels
    samples: list[Sample] = field(default_factory=list)

    def ensure_accepts(self, sample: Sample) -> None:
        if self.samples and sample.timestamp <= self.samples[-1].timestamp:
            raise OutOfOrderSample(
                f"series {self.id}: sample at {sample.timestamp} is not after "
                f"{self.samples[-1].timestamp}"
            )

    def append(self, sample: Sample) -> None:
        self.ensure_accepts(sample)
        self.samples.append(sample)
