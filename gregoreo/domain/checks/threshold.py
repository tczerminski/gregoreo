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
    last_seen: int | None = None    # previous sample of the series, for the gap rule


class ThresholdCheck(SeriesCheck[ThresholdState]):
    """Fires once the value has stayed above `threshold` for `for_duration`,
    and resolves once it has stayed at or below it for `resolve_for`.

    Time is data time: durations are measured between sample timestamps, so
    replaying the log reproduces exactly the same decisions.

    With `max_gap` set, a sample arriving more than `max_gap` after the
    previous one restarts any running clock at that sample: nobody knows what
    the value did during the silence, so it can't count towards a duration.
    A gap never changes the state by itself; noticing that data stopped
    arriving altogether is a job for a wall-clock based system alert.
    """

    def __init__(self, name: str, matcher: Mapping[str, str], threshold: float,
                 for_duration: int = 0, resolve_for: int = 0,
                 max_gap: int | None = None) -> None:
        if for_duration < 0 or resolve_for < 0:
            raise ValueError("durations must not be negative")
        if max_gap is not None and max_gap <= 0:
            raise ValueError("max_gap must be positive")
        super().__init__(name, matcher)
        self.threshold = threshold
        self.for_duration = for_duration
        self.resolve_for = resolve_for
        self.max_gap = max_gap

    def initial(self) -> ThresholdState:
        return ThresholdState()

    def evaluate(self, current: ThresholdState, sample: Sample) -> ThresholdState:
        now = sample.timestamp
        above = sample.value > self.threshold  # NaN is not above
        gap = (self.max_gap is not None and current.last_seen is not None
               and now - current.last_seen > self.max_gap)
        match current.state, above:
            case CheckState.FIRING, True:
                return ThresholdState(FIRING, current.since, last_seen=now)  # dip forgotten
            case CheckState.FIRING, False:
                below_since = now if current.below_since is None or gap else current.below_since
                if now - below_since >= self.resolve_for:
                    return ThresholdState(last_seen=now)
                return ThresholdState(FIRING, current.since, below_since, now)
            case _, True:  # OK or PENDING
                since = now if current.since is None or gap else current.since
                state = FIRING if now - since >= self.for_duration else PENDING
                return ThresholdState(state, since, last_seen=now)
            case _, False:  # OK or PENDING: a pending breach ends right away
                return ThresholdState(last_seen=now)
