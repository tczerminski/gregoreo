from collections.abc import Mapping
from dataclasses import dataclass

from gregoreo.domain.checks.base import CheckState, SeriesCheck
from gregoreo.domain.series import Sample

OK, PENDING, FIRING = CheckState.OK, CheckState.PENDING, CheckState.FIRING


@dataclass(frozen=True, slots=True)
class ThresholdState:
    state: CheckState = OK
    since: int | None = None        # first sample of the current breach
    below_since: int | None = None  # while FIRING: first sample of the current dip


class ThresholdCheck(SeriesCheck[ThresholdState]):
    """Fires once the value has stayed above `threshold` for `for_duration`,
    and resolves once it has stayed at or below it for `resolve_for`.

    Time is data time: durations are measured between sample timestamps, so
    replaying the log reproduces exactly the same decisions.
    """

    def __init__(self, name: str, matcher: Mapping[str, str], threshold: float,
                 for_duration: int = 0, resolve_for: int = 0) -> None:
        if for_duration < 0 or resolve_for < 0:
            raise ValueError("durations must not be negative")
        super().__init__(name, matcher)
        self.threshold = threshold
        self.for_duration = for_duration
        self.resolve_for = resolve_for

    def initial(self) -> ThresholdState:
        return ThresholdState()

    def evaluate(self, current: ThresholdState, sample: Sample) -> ThresholdState:
        now = sample.timestamp
        above = sample.value > self.threshold  # NaN is not above
        match current.state, above:
            case CheckState.FIRING, True:
                return ThresholdState(FIRING, current.since)  # any dip is forgotten
            case CheckState.FIRING, False:
                below_since = now if current.below_since is None else current.below_since
                if now - below_since >= self.resolve_for:
                    return ThresholdState()
                return ThresholdState(FIRING, current.since, below_since)
            case _, True:  # OK or PENDING
                since = now if current.since is None else current.since
                return ThresholdState(FIRING if now - since >= self.for_duration else PENDING, since)
            case _, False:  # OK or PENDING: a pending breach ends right away
                return ThresholdState()
