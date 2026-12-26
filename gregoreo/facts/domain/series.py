from bisect import bisect_left
from dataclasses import dataclass, field
from typing import NewType

from gregoreo.facts.domain.labels import Labels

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
    """Older than the shard's TTL: retention would delete it right away."""


class TooFarInFuture(ValueError):
    """Further ahead of the wall clock than the future margin allows."""


# What the log cannot hold: raised where a sample's events are encoded, before
# anything is written. ValueError, as above. A type each, so that who answers the
# sender tells them apart without reading the message
# (`refusal_code`, ingest/application/admission.py).
class TooManyLabels(ValueError):
    """More labels than a series' definition can count (255)."""


class LabelTooLong(ValueError):
    """A label's name or value longer than a definition can hold (255 bytes of UTF-8)."""


class TimeOutOfRange(ValueError):
    """A time the log cannot hold: below 0, or 2**64 and above."""


class TooLargeForTheLog(ValueError):
    """Events, or one string of them, larger than the place the log has for them."""


class ConfigTooLarge(TooLargeForTheLog):
    """A config that lists more checks than one record holds (docs/adr/0085). Of its own type,
    as the config's directory is to blame for this one alone."""


@dataclass(frozen=True, slots=True)
class Sample:
    timestamp: int
    value: float


@dataclass(slots=True)
class Series:
    """A series' samples, strictly increasing in time.

    Checks measure time (e.g. debounce durations) from sample timestamps, so a
    sample older than one already seen would move a check's clock backwards.

    The marks (docs/adr/0042, "Memory is the hot tail") say where
    the hot tail begins in `samples`, so the registry evicts by position at
    a roll and trims by a deletion fact's LSN, from memory alone:
    - `samples[:tail]` lie before the registry's hot tail start H; at most
      one does, the series' newest, kept when nothing newer is in the hot
      tail (`tail` is 0 or 1);
    - `samples[tail:active]` lie in the newest closed segment, [H, A);
    - `samples[active:]` lie in the active segment, from A on;
    - `lsn` is the LSN `samples[-1]` was written at (what a snapshot keeps
      with the newest sample), and `old_lsn` that of `samples[0]` while
      `tail` is 1.

    Why marks: the options for knowing which segment a held sample came from
    were the LSN of every sample (eight bytes per sample, the memory this
    exists to bound), reading the segment that leaves the hot tail (I/O on
    `ingest`'s one thread at every roll, and a remote read once old segments move to
    cold storage), or these four ints per series. Two marks alone (one per
    boundary) would not do; the two LSNs make the trim by a deletion fact exact
    ("every held sample with an LSN below its end"), live and on replay alike:
    whether the one sample kept before H goes with a deleted segment is decided
    by its own LSN, which no mark says.
    """

    id: SeriesId
    labels: Labels
    samples: list[Sample] = field(default_factory=list)
    tail: int = 0
    active: int = 0
    lsn: int = -1
    old_lsn: int = -1

    def ensure_accepts(self, sample: Sample) -> None:
        if self.samples and sample.timestamp <= self.samples[-1].timestamp:
            raise OutOfOrderSample(
                f"series {self.id}: sample at {sample.timestamp} is not after "
                f"{self.samples[-1].timestamp}"
            )

    def append(self, sample: Sample, lsn: int) -> None:
        """Append a sample written at `lsn` (it lies in the active segment)."""
        self.ensure_accepts(sample)
        self.samples.append(sample)
        self.lsn = lsn

    def value_at(self, timestamp: int) -> float | None:
        """The value of the retained sample at exactly `timestamp`, or None.

        For telling a resent sample from a late one (RecordScratchpad). Samples are
        in time order, so a binary search: a resent batch holds several
        timestamps per series, not only the newest. It searches what is
        held, the hot tail and the newest sample: a resend older than that
        is late (docs/adr/0042, "The behaviour that changes for users").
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
        self._drop_front(bisect_left(self.samples, timestamp, key=lambda s: s.timestamp))

    def roll(self) -> None:
        """A segment began: the old active segment is now the newest closed one,
        where the hot tail starts (the new H), so the samples before the old
        active mark leave; the newest sample stays, as the one before H."""
        keep = self.samples[self.active :]
        if not keep and self.samples:
            # Nothing written since the old active segment began: the newest
            # stays, so `latest` and a resend of it answer as before, and the
            # snapshot holds it for a restart (newest_samples).
            keep = [self.samples[-1]]
            self.old_lsn = self.lsn
            self.tail = 1
        else:
            self.tail = 0
        self.samples = keep
        self.active = len(keep)

    def forget(self, end: int, hot: int) -> None:
        """A deletion fact: drop every held sample written below `end`; `hot` is the
        registry's H.

        Deletions go oldest first and never take the active segment, so a
        deletion ends at or before H (an older segment: only the one sample
        before H can lie in it, and its own LSN says whether it does), or at
        A (the newest closed segment, under a disk limit: every sample
        before the active mark lies below its end).
        """
        if end <= hot:
            if self.tail and self.old_lsn < end:
                self._drop_front(1)
        else:
            self._drop_front(self.active)

    def seed(self, sample: Sample, lsn: int) -> None:
        """A restart's first segment: `sample`, written at `lsn` before it, is the
        series' only one, the one sample before H."""
        self.samples = [sample]
        self.tail = self.active = 1
        self.lsn = self.old_lsn = lsn

    def _drop_front(self, count: int) -> None:
        """Drop the oldest `count` samples; the marks move with them."""
        del self.samples[:count]
        self.tail = max(0, self.tail - count)
        self.active = max(0, self.active - count)
