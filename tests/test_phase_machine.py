"""The threshold check's series lifecycle against the diagram, edge by edge.

The model below is the diagram of docs/checks.md written out again by hand:
a phase and its window (`since`, `count`), and the rule for each sample. It
is not the check's `evaluate`, and it imports nothing from the transition
table: it names each edge itself. One series of one check, under debounce
forms Hypothesis draws, takes samples above and below the threshold, NaNs
(no sample at all), and samples after a silence longer than `max_gap`.

After every rule the check's phase and window equal the model's, and
`ThresholdCheck.edge(before, after)` names the edge the model took (None for
a sample that changes no phase and restarts no window).
"""

import math
from dataclasses import dataclass

from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, precondition, rule

from gregoreo.domain import Labels, Recorded, Sample, SampleAppended, SeriesDefined, SeriesId
from gregoreo.domain.checks import (
    MAX_SAMPLES,
    Duration,
    Samples,
    ThresholdCheck,
    ThresholdPhase,
    ThresholdState,
)
from tests.hypothesis_profiles import examples

P = ThresholdPhase
CPU = {"__name__": "cpu"}
SERIES = SeriesId(1)
THRESHOLD = 0.5
ABOVE, BELOW = 1.0, 0.0

debounces = st.one_of(
    st.none(),
    st.integers(1, 4).map(Samples),
    st.integers(1, 50).map(Duration),
)


@dataclass
class Model:
    """The diagram's state: a phase, its window, and the last real sample's time."""

    phase: ThresholdPhase = P.OK
    since: int | None = None
    count: int = 0
    last_seen: int | None = None


def _held(debounce, since: int, count: int, now: int) -> bool:
    if debounce is None:
        return True
    if isinstance(debounce, Samples):
        return count >= debounce.n
    return now - since >= debounce.ms


class PhaseMachine(RuleBasedStateMachine):
    @initialize(
        debounce=debounces,
        resolve_debounce=debounces,
        max_gap=st.one_of(st.none(), st.integers(5, 40)),
    )
    def start(self, debounce, resolve_debounce, max_gap) -> None:
        self.debounce, self.resolve_debounce, self.max_gap = debounce, resolve_debounce, max_gap
        self.check = ThresholdCheck(
            "cpu_high",
            CPU,
            threshold=THRESHOLD,
            debounce=debounce,
            resolve_debounce=resolve_debounce,
            max_gap=max_gap,
        )
        self.lsn = 0
        self.now = 0
        self.model = Model()
        self.check.apply(self._entry(SeriesDefined(SERIES, Labels.of({**CPU, "host": "a"}))))

    def _entry(self, event_) -> Recorded:
        self.lsn += 100
        return Recorded(self.lsn, event_)

    # --- The model: the diagram, by hand ------------------------------------

    def _expect(self, now: int, above: bool):
        """Moves the model by one real sample at `now`; returns the edge's name or None."""
        m = self.model
        gap = (
            self.max_gap is not None
            and m.last_seen is not None
            and now - m.last_seen > self.max_gap
        )
        m.last_seen = now
        # A waiting phase: the side that keeps it waiting, its debounce, where it goes once held.
        waiting = {
            P.PENDING: (True, self.debounce, P.FIRING, "FIRED"),
            P.RESOLVING: (False, self.resolve_debounce, P.OK, "RESOLVED"),
        }
        if m.phase in waiting:
            stays, debounce, then, done = waiting[m.phase]
            if above is not stays:
                # The other side: the wait is abandoned.
                cancelled = "PENDING_CANCELLED" if m.phase is P.PENDING else "RESOLVING_CANCELLED"
                m.phase = P.OK if m.phase is P.PENDING else P.FIRING
                m.since, m.count = None, 0
                return cancelled
            restarted = gap
            if gap:
                m.since, m.count = now, 1
            else:
                m.count = min(m.count + 1, MAX_SAMPLES)
            if _held(debounce, m.since, m.count, now):
                m.phase, m.since, m.count = then, None, 0
                return done
            return "WINDOW_RESTARTED" if restarted else None
        # OK or FIRING: only a sample on the other side starts a wait.
        if m.phase is P.OK and above:
            if _held(self.debounce, now, 1, now):
                m.phase = P.FIRING
                return "FIRED"
            m.phase, m.since, m.count = P.PENDING, now, 1
            return "PENDING_ENTERED"
        if m.phase is P.FIRING and not above:
            if _held(self.resolve_debounce, now, 1, now):
                m.phase = P.OK
                return "RESOLVED"
            m.phase, m.since, m.count = P.RESOLVING, now, 1
            return "RESOLVING_ENTERED"
        return None

    # --- Driving the check ----------------------------------------------------

    def _sample(self, step: int, value: float) -> None:
        self.now += step
        before = self.check.state(SERIES)
        self.check.apply(self._entry(SampleAppended(SERIES, Sample(self.now, value))))
        after = self.check.state(SERIES)
        self.check.drain()

        expected = None if math.isnan(value) else self._expect(self.now, value > THRESHOLD)
        m = self.model
        assert after == ThresholdState(m.phase, m.since, m.count, m.last_seen)
        edge = ThresholdCheck.edge(before, after)
        assert (None if edge is None else edge.name) == expected
        event(f"edge: {expected}")

    def _step(self, data) -> int:
        return data.draw(st.integers(1, self.max_gap or 60), label="step")

    @rule(data=st.data())
    def above(self, data) -> None:
        self._sample(self._step(data), ABOVE)

    @rule(data=st.data())
    def below(self, data) -> None:
        self._sample(self._step(data), BELOW)

    @rule(data=st.data())
    def nan(self, data) -> None:
        self._sample(self._step(data), math.nan)

    @precondition(lambda self: self.max_gap is not None)
    @rule(extra=st.integers(1, 30))
    def gap_then_above(self, extra) -> None:
        self._sample(self.max_gap + extra, ABOVE)

    @precondition(lambda self: self.max_gap is not None)
    @rule(extra=st.integers(1, 30))
    def gap_then_below(self, extra) -> None:
        self._sample(self.max_gap + extra, BELOW)


PhaseMachine.TestCase.settings = settings(
    max_examples=examples(60),
    stateful_step_count=40,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
test_the_series_lifecycle_takes_the_diagrams_edges = PhaseMachine.TestCase
