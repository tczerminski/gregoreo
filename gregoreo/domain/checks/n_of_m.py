from collections.abc import Mapping
from dataclasses import dataclass

from gregoreo.domain.checks.base import CheckState, SeriesCheck
from gregoreo.domain.series import Sample


@dataclass(frozen=True, slots=True)
class NOfMState:
    state: CheckState = CheckState.OK
    recent: tuple[bool, ...] = ()  # was each of the last m samples above the threshold


class NOfMCheck(SeriesCheck[NOfMState]):
    """Fires while at least `n` of the last `m` samples are above `threshold`."""

    def __init__(
        self, name: str, matcher: Mapping[str, str], threshold: float, n: int, m: int
    ) -> None:
        if not 1 <= n <= m:
            raise ValueError("need 1 <= n <= m")
        super().__init__(name, matcher)
        self.threshold = threshold
        self.n = n
        self.m = m

    def definition(self) -> dict[str, object]:
        return {
            "type": "n_of_m",
            "name": self.name,
            "matcher": dict(self._matcher),
            "threshold": float(self.threshold),  # 1 and 1.0 are one threshold
            "n": self.n,
            "m": self.m,
        }

    def initial(self) -> NOfMState:
        return NOfMState()

    def evaluate(self, current: NOfMState, sample: Sample) -> NOfMState:
        recent = (*current.recent, sample.value > self.threshold)[-self.m :]
        state = CheckState.FIRING if sum(recent) >= self.n else CheckState.OK
        return NOfMState(state, recent)
