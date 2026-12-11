from bisect import bisect_left
from dataclasses import dataclass, field
from typing import NewType

from gregoreo.domain.labels import Labels

SeriesId = NewType("SeriesId", int)


class OutOfOrderSample(Exception):
    pass


class SampleConflict(ValueError):
    """A sample at a time its series already has, with another value.

    A ValueError like the bounds below: refused per sample, never written.
    """


# Ingestion bounds (docs/adr/0029), against the wall clock, checked before a
# sample is written. ValueError, like any other sample the store refuses
# on its own and reports per sample.
class TooOld(ValueError):
    """Older than the tenant's TTL: retention would delete it right away."""


class TooFarInFuture(ValueError):
    """Further ahead of the wall clock than the future margin allows."""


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

    def value_at(self, timestamp: int) -> float | None:
        """The value of the retained sample at exactly `timestamp`, or None.

        For telling a resent sample from a late one (RecordBatch). Samples are
        in time order, so a binary search: a resent batch holds several
        timestamps per series, not only the newest.
        """
        i = bisect_left(self.samples, timestamp, key=lambda s: s.timestamp)
        if i < len(self.samples) and self.samples[i].timestamp == timestamp:
            return self.samples[i].value
        return None

    def evict_before(self, timestamp: int) -> None:
        """Drop the samples older than `timestamp` (retention, docs/adr/0029).

        Once they are gone this series can no longer tell how far it got; the
        registry keeps every series' newest time for that (SeriesRegistry._last).
        """
        # Samples are in time order: one binary search, one slice deletion.
        del self.samples[: bisect_left(self.samples, timestamp, key=lambda s: s.timestamp)]
