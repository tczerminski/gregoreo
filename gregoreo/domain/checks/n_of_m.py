import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from gregoreo.domain.checks.base import (
    CODE_STATE,
    STATE_CODE,
    CheckState,
    MalformedState,
    SeriesCheck,
    finite_threshold,
)
from gregoreo.domain.series import Sample


@dataclass(frozen=True, slots=True)
class NOfMState:
    state: CheckState = CheckState.OK
    recent: tuple[bool, ...] = ()  # was each of the last m samples above the threshold


# STATE|COUNT, then COUNT bytes, 1 for above the threshold and 0 for not,
# oldest first. A byte each rather than packed bits: m is small (a handful),
# and a snapshot is read at startup, not on a hot path.
_STATE = struct.Struct("<BI")


class NOfMCheck(SeriesCheck[NOfMState]):
    """Fires while at least `n` of the last `m` samples are above `threshold`."""

    def __init__(
        self,
        name: str,
        matcher: Mapping[str, str],
        threshold: float,
        n: int,
        m: int,
        independent_by: Sequence[str] = (),
    ) -> None:
        if not 1 <= n <= m:
            raise ValueError("need 1 <= n <= m")
        super().__init__(name, matcher, independent_by)
        self.threshold = finite_threshold(threshold)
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
            **self._grouping(),
        }

    def initial(self) -> NOfMState:
        return NOfMState()

    @staticmethod
    def encode_state(state: NOfMState) -> bytes:
        return _STATE.pack(STATE_CODE[state.state], len(state.recent)) + bytes(state.recent)

    @staticmethod
    def decode_state(data: bytes) -> NOfMState:
        if len(data) < _STATE.size:
            raise MalformedState("n-of-m state is truncated")
        code, count = _STATE.unpack_from(data)
        recent = data[_STATE.size :]
        if code not in CODE_STATE:
            raise MalformedState(f"unknown state {code}")
        if len(recent) != count:
            raise MalformedState("n-of-m state has the wrong length")
        if any(b > 1 for b in recent):
            raise MalformedState("n-of-m sample flag is not 0 or 1")
        return NOfMState(CODE_STATE[code], tuple(b == 1 for b in recent))

    def evaluate(self, current: NOfMState, sample: Sample) -> NOfMState:
        recent = (*current.recent, sample.value > self.threshold)[-self.m :]
        state = CheckState.FIRING if sum(recent) >= self.n else CheckState.OK
        return NOfMState(state, recent)
