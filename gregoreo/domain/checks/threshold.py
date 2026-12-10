from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum

from gregoreo.domain.checks.base import CheckState, SeriesCheck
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
    ) -> None:
        if for_duration < 0 or resolve_for < 0:
            raise ValueError("durations must not be negative")
        if max_gap is not None and max_gap <= 0:
            raise ValueError("max_gap must be positive")
        super().__init__(name, matcher)
        self.threshold = threshold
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
        }

    def initial(self) -> ThresholdState:
        return ThresholdState()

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
