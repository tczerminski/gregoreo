from collections.abc import Mapping
from dataclasses import dataclass

from gregoreo.domain.checks.base import CheckState, SeriesCheck
from gregoreo.domain.series import Sample


@dataclass(frozen=True, slots=True)
class ThresholdState:
    state: CheckState = CheckState.OK
    since: int | None = None  # timestamp of the first sample of the current breach


class ThresholdCheck(SeriesCheck[ThresholdState]):
    """Fires once the value has stayed above `threshold` for `for_duration`.

    Time is data time: the duration is measured between sample timestamps,
    so replaying the log reproduces exactly the same decisions.
    """

    def __init__(self, name: str, matcher: Mapping[str, str], threshold: float,
                 for_duration: int = 0) -> None:
        if for_duration < 0:
            raise ValueError("for_duration must not be negative")
        super().__init__(name, matcher)
        self.threshold = threshold
        self.for_duration = for_duration

    def initial(self) -> ThresholdState:
        return ThresholdState()

    def evaluate(self, current: ThresholdState, sample: Sample) -> ThresholdState:
        if not sample.value > self.threshold:  # also treats NaN as not breaching
            return ThresholdState()
        since = sample.timestamp if current.since is None else current.since
        held = sample.timestamp - since
        state = CheckState.FIRING if held >= self.for_duration else CheckState.PENDING
        return ThresholdState(state, since)
