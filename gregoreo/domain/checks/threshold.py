import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum

from gregoreo.domain.checks.base import (
    CheckState,
    MalformedState,
    SeriesCheck,
    finite_threshold,
)
from gregoreo.domain.series import Sample


class ThresholdPhase(Enum):
    """Where a series is in the threshold automaton.

    Two phases run a clock: PENDING waits to fire, RESOLVING waits to
    resolve. From the outside RESOLVING is still FIRING.
    """

    OK = "ok"
    PENDING = "pending"
    FIRING = "firing"
    RESOLVING = "resolving"


_PUBLIC = {
    ThresholdPhase.OK: CheckState.OK,
    ThresholdPhase.PENDING: CheckState.PENDING,
    ThresholdPhase.FIRING: CheckState.FIRING,
    ThresholdPhase.RESOLVING: CheckState.FIRING,
}


@dataclass(frozen=True, slots=True)
class ThresholdState:
    phase: ThresholdPhase = ThresholdPhase.OK
    since: int | None = None  # when the clock of a PENDING/RESOLVING phase started
    last_seen: int | None = None  # previous sample of the series, for the gap rule

    @property
    def state(self) -> CheckState:
        return _PUBLIC[self.phase]


# Explicit codes, as for CheckState (checks/base.py): not the enum's order.
_PHASE_CODE = {
    ThresholdPhase.OK: 0,
    ThresholdPhase.PENDING: 1,
    ThresholdPhase.FIRING: 2,
    ThresholdPhase.RESOLVING: 3,
}
_CODE_PHASE = {code: phase for phase, code in _PHASE_CODE.items()}
# PHASE|HAS_SINCE|SINCE|HAS_LAST_SEEN|LAST_SEEN. None is a flag byte with a
# zero value, not a sentinel number: every u64 is a real timestamp, 0 too.
_STATE = struct.Struct("<BBQBQ")


class ThresholdCheck(SeriesCheck[ThresholdState]):
    """Fires once the value has stayed above `threshold` for `for_duration`,
    and resolves once it has stayed at or below it for `resolve_for`.

             above            held ≥ for              below            held ≥ resolve_for
        OK ────────▶ PENDING ────────────▶ FIRING ──────────▶ RESOLVING ──────────────────▶ OK
         ▲              │                    ▲                    │
         └──── below ───┘                    └────── above ───────┘

    With a zero duration the timed phase is skipped (OK -> FIRING, FIRING -> OK).

    Time is data time: durations are measured between sample timestamps, so
    replaying the log reproduces exactly the same decisions. With `max_gap`
    set, a sample arriving more than `max_gap` after the previous one restarts
    a running clock at that sample: nobody knows what the value did during the
    silence, so it can't count towards a duration. A gap never changes the
    phase by itself; noticing that data stopped arriving altogether is a job
    for a wall-clock based system alert.
    """

    def __init__(
        self,
        name: str,
        matcher: Mapping[str, str],
        threshold: float,
        for_duration: int = 0,
        resolve_for: int = 0,
        max_gap: int | None = None,
        independent_by: Sequence[str] = (),
    ) -> None:
        if for_duration < 0 or resolve_for < 0:
            raise ValueError("durations must not be negative")
        if max_gap is not None and max_gap <= 0:
            raise ValueError("max_gap must be positive")
        super().__init__(name, matcher, independent_by)
        self.threshold = finite_threshold(threshold)
        self.for_duration = for_duration
        self.resolve_for = resolve_for
        self.max_gap = max_gap

    def definition(self) -> dict[str, object]:
        return {
            "type": "threshold",
            "name": self.name,
            "matcher": dict(self._matcher),
            # float(): 1 and 1.0 are the same threshold but different JSON.
            "threshold": float(self.threshold),
            "for_duration": self.for_duration,
            "resolve_for": self.resolve_for,
            "max_gap": self.max_gap,
            **self._grouping(),
        }

    def initial(self) -> ThresholdState:
        return ThresholdState()

    @staticmethod
    def encode_state(state: ThresholdState) -> bytes:
        since, last_seen = state.since, state.last_seen
        return _STATE.pack(
            _PHASE_CODE[state.phase],
            since is not None,
            since or 0,
            last_seen is not None,
            last_seen or 0,
        )

    @staticmethod
    def decode_state(data: bytes) -> ThresholdState:
        if len(data) != _STATE.size:
            raise MalformedState("threshold state has the wrong size")
        code, has_since, since, has_last, last_seen = _STATE.unpack(data)
        if code not in _CODE_PHASE:
            raise MalformedState(f"unknown threshold phase {code}")
        # A flag is 0 or 1, and a missing value is 0: one encoding per state.
        if (
            has_since > 1
            or has_last > 1
            or (not has_since and since)
            or (not has_last and last_seen)
        ):
            raise MalformedState("bad optional field in threshold state")
        return ThresholdState(
            _CODE_PHASE[code], since if has_since else None, last_seen if has_last else None
        )

    def evaluate(self, current: ThresholdState, sample: Sample) -> ThresholdState:
        now = sample.timestamp
        above = sample.value > self.threshold
        gap = (
            self.max_gap is not None
            and current.last_seen is not None
            and now - current.last_seen > self.max_gap
        )
        running = now if gap else current.since  # a running clock, restarted after a gap

        match current.phase, above:
            case ThresholdPhase.OK, True:
                return self._wait(
                    ThresholdPhase.PENDING, now, now, self.for_duration, then=ThresholdPhase.FIRING
                )
            case ThresholdPhase.PENDING, True:
                return self._wait(
                    ThresholdPhase.PENDING,
                    running,
                    now,
                    self.for_duration,
                    then=ThresholdPhase.FIRING,
                )
            case ThresholdPhase.FIRING, False:
                return self._wait(
                    ThresholdPhase.RESOLVING, now, now, self.resolve_for, then=ThresholdPhase.OK
                )
            case ThresholdPhase.RESOLVING, False:
                return self._wait(
                    ThresholdPhase.RESOLVING, running, now, self.resolve_for, then=ThresholdPhase.OK
                )
            case ((ThresholdPhase.OK | ThresholdPhase.PENDING), False):
                return ThresholdState(ThresholdPhase.OK, last_seen=now)
            case ((ThresholdPhase.FIRING | ThresholdPhase.RESOLVING), True):
                return ThresholdState(ThresholdPhase.FIRING, last_seen=now)
        # The cases above cover every phase with both values of `above`, so
        # this can't run; it is SQLite's assert(): a phase added later
        # without its cases fails loudly here instead of returning None.
        raise AssertionError(  # pragma: no cover (unreachable while the match is exhaustive)
            f"unhandled {current.phase} / above={above}"
        )

    @staticmethod
    def _wait(
        phase: ThresholdPhase, since: int, now: int, duration: int, then: ThresholdPhase
    ) -> ThresholdState:
        """Stay in a timed phase until `duration` has passed since `since`, then move on."""
        if now - since >= duration:
            return ThresholdState(then, last_seen=now)
        return ThresholdState(phase, since, now)
