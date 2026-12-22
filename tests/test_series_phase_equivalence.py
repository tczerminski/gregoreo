"""The series phase machine against the diagram, edge by edge: its equivalence machine.

The model below is the diagram of gregoreo/facts/docs/checks.md written out again by hand:
a phase and its window (`since`, `count`), and the rule for each sample. It
is not the check's `evaluate`, and it imports nothing from the transition
table: it names each edge itself. One series takes samples above and below
the threshold, NaNs (no sample at all), and samples after a silence longer
than any `max_gap`.

Four checks watch that series, each with its own model, so that every row
of the table is reached in every run instead of in some. A row exists only
for one kind of form, and a waiting phase is reached only through the one
before it, so a short history reaches RESOLVING only if firing needs no wait:

- one that never waits (None or Samples(1) each way): the only kind with
  OK -> FIRING and FIRING -> OK;
- one that fires at once and waits to resolve, with a `max_gap`: RESOLVING
  is one sample away, so its rows and its window restart come up often;
- one that waits to fire and resolves at once, with a `max_gap`: the same
  for PENDING;
- one with any forms Hypothesis draws (Samples(1..4), Duration(1..50)),
  and a `max_gap` of 5..40 or none.

After every rule each check's phase and window equal its model's,
`SeriesPhaseMachine.edge(before, after)` names the edge the model took (None for
a sample that changes no phase and restarts no window), and `decided()` hands
over exactly the model's decisions: the edge's event with its window, and the
alert's change when the series crossed FIRING, or nothing.

Two more rules: a drop of the series ends its lifecycle (a closing out of
any phase but OK, with the window it held, none out of FIRING; no alert
change, the drop is the fact) and the series comes back as a new one; a
restart snapshots each check and restores it into a new one, which must
hold the model's state and go on deciding as the model does.
"""

import math
from dataclasses import dataclass, field
from typing import Any

from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine

from gregoreo.facts.domain import (
    DomainEvent,
    DropReason,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
    checks,
)
from gregoreo.facts.domain.checks import (
    MAX_SAMPLES,
    Alert,
    AlertChanged,
    Cause,
    Check,
    Debounce,
    Duration,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
    SeriesState,
)
from gregoreo.facts.domain.checks.phases import Window
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples

P = SeriesPhase
CPU = {"__name__": "cpu"}
SERIES = SeriesId(1)
THRESHOLD = 0.5
ABOVE, BELOW = 1.0, 0.0

NO_WAIT = st.sampled_from([None, Samples(1)])
# Short enough for a history of 40 steps of at most STEP to see them held.
WAITS = st.sampled_from([Samples(2), Samples(3), Duration(10), Duration(20)])
GAPS = st.sampled_from([10, 20, 40])
# The free-form check's debounce: any count or duration in a range a history
# can reach, so the steered lanes above are not the only forms ever tried.
ANY_FORM = st.one_of(
    st.none(),
    st.integers(1, 4).map(Samples),
    st.integers(1, 50).map(Duration),
)
type _Form = tuple[Debounce | None, Debounce | None, int | None]
"""A lane's (debounce, resolve_debounce, max_gap)."""
STEP = 10  # the longest plain step: never past a max_gap
SILENCE = 40  # every gap rule steps past this, so past every max_gap


@dataclass
class Model:
    """The diagram's state: a phase, its window, and the last real sample's time."""

    phase: SeriesPhase = P.OK
    since: int | None = None
    count: int = 0
    last_seen: int | None = None

    def state(self) -> SeriesState.Variant:
        """The check's state this model says it holds: the variant of its
        phase, built from the model's fields."""
        if self.phase is P.OK:
            return SeriesState.OK(self.last_seen)
        assert self.last_seen is not None  # every other phase is entered by a sample
        if self.phase is P.FIRING:
            return SeriesState.Firing(self.last_seen)
        assert self.since is not None
        window = Window(self.since, self.count)
        if self.phase is P.PENDING:
            return SeriesState.Pending(window, self.last_seen)
        return SeriesState.Resolving(window, self.last_seen)


def _held(debounce: Debounce | None, since: int, count: int, now: int) -> bool:
    if debounce is None:
        return True
    if isinstance(debounce, Samples):
        return count >= debounce.n
    return now - since >= debounce.ms


@dataclass
class Lane:
    """One check over the series, and the model it must agree with."""

    debounce: Debounce | None
    resolve_debounce: Debounce | None
    max_gap: int | None
    model: Model = field(default_factory=Model)

    def __post_init__(self) -> None:
        self.check = Check(
            "cpu_high",
            CPU,
            threshold=THRESHOLD,
            debounce=self.debounce,
            resolve_debounce=self.resolve_debounce,
            max_gap=self.max_gap,
        )

    def expect(self, now: int, *, above: bool) -> tuple[str, tuple[int, int]] | None:
        """Moves the model by one real sample at `now`; returns the edge's name
        and the window its event carries, or None for no edge.

        The window, by edge: an opened or restarted one is (now, 1); a
        cancelled one is the window before this sample; a fired or resolved
        one is the window that held, this sample included, or (now, 1) when
        there was no wait.
        """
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
            assert m.since is not None  # a waiting phase has its window open
            stays, debounce, then, done = waiting[m.phase]
            if above is not stays:
                # The other side: the wait is abandoned.
                cancelled = "PENDING_CANCELLED" if m.phase is P.PENDING else "RESOLVING_CANCELLED"
                abandoned = (m.since, m.count)
                m.phase = P.OK if m.phase is P.PENDING else P.FIRING
                m.since, m.count = None, 0
                return cancelled, abandoned
            if gap:
                m.since, m.count = now, 1
            else:
                m.count = min(m.count + 1, MAX_SAMPLES)
            if _held(debounce, m.since, m.count, now):
                held = (m.since, m.count)
                m.phase, m.since, m.count = then, None, 0
                return done, held
            return ("WINDOW_RESTARTED", (now, 1)) if gap else None
        # OK or FIRING: only a sample on the other side starts a wait.
        if m.phase is P.OK and above:
            if _held(self.debounce, now, 1, now):
                m.phase = P.FIRING
                return "FIRED", (now, 1)
            m.phase, m.since, m.count = P.PENDING, now, 1
            return "PENDING_ENTERED", (now, 1)
        if m.phase is P.FIRING and not above:
            if _held(self.resolve_debounce, now, 1, now):
                m.phase = P.OK
                return "RESOLVED", (now, 1)
            m.phase, m.since, m.count = P.RESOLVING, now, 1
            return "RESOLVING_ENTERED", (now, 1)
        return None


class PhaseMachine(RuleBasedStateMachine):
    @initialize(
        no_wait=st.tuples(NO_WAIT, NO_WAIT, st.one_of(st.none(), GAPS)),
        waits_to_resolve=st.tuples(NO_WAIT, WAITS, GAPS),
        waits_to_fire=st.tuples(WAITS, NO_WAIT, GAPS),
        drawn=st.tuples(ANY_FORM, ANY_FORM, st.one_of(st.none(), st.integers(5, 40))),
    )
    def start(
        self,
        no_wait: _Form,
        waits_to_resolve: _Form,
        waits_to_fire: _Form,
        drawn: _Form,
    ) -> None:
        self.lanes = [Lane(*f) for f in (no_wait, waits_to_resolve, waits_to_fire, drawn)]
        self.lsn = 0
        self.now = 0
        self.series = SERIES
        self._define()

    def _labels(self) -> Labels:
        return Labels.of({**CPU, "host": f"a{self.series}"})

    def _define(self) -> None:
        defined = self._entry(SeriesDefined(self.series, self._labels()))
        for lane in self.lanes:
            lane.check.apply(defined)

    def _entry(self, event_: DomainEvent) -> Recorded:
        self.lsn += 100
        return Recorded(self.lsn, event_)

    def _sample(self, step: int, value: float) -> None:
        self.now += step
        entry = self._entry(SampleAppended(self.series, Sample(self.now, value)))
        for lane in self.lanes:
            before = lane.check.state(self.series)
            lane.check.apply(entry)
            after = lane.check.state(self.series)
            lane.check.drain()
            decided = lane.check.decided()

            m = lane.model
            was = m.phase
            taken = None if math.isnan(value) else lane.expect(self.now, above=value > THRESHOLD)
            expected = None if taken is None else taken[0]
            assert after == m.state()
            assert before is not None
            assert after is not None
            edge = checks.SeriesPhaseMachine.edge(before, after)
            assert (None if edge is None else edge.name) == expected
            assert decided == self._decisions(lane, was, taken, self.series)
            # By row, not by edge name: FIRED, RESOLVED and WINDOW_RESTARTED each
            # name two rows, and a row never reached would hide behind its twin.
            event(f"row: {was.name} -> {m.phase.name} {expected or 'no fact'}")

    @staticmethod
    def _decisions(
        lane: Lane, was: SeriesPhase, taken: tuple[str, tuple[int, int]] | None, series: SeriesId
    ) -> list[Any]:
        """What the check must hand over for this sample, built by hand: the
        edge's event with its window, then the alert's change when the one
        series crossed FIRING (RESOLVING still counts as FIRING)."""
        if taken is None:
            return []
        check, now = lane.check, lane.model.phase
        out: list[Any] = [
            SeriesPhaseChanged(check.name, check.version, series, was, now, Window(*taken[1]))
        ]
        firing = {P.FIRING, P.RESOLVING}
        if (was in firing) != (now in firing):
            states = (Alert.State.FIRING, Alert.State.OK)
            from_state, to_state = states if was in firing else states[::-1]
            out.append(
                AlertChanged(check.name, check.version, Labels.of({}), series, from_state, to_state)
            )
        return out

    @rule(step=st.integers(1, STEP))
    def above(self, step: int) -> None:
        self._sample(step, ABOVE)

    @rule(step=st.integers(1, STEP))
    def below(self, step: int) -> None:
        self._sample(step, BELOW)

    @rule(step=st.integers(1, STEP))
    def nan(self, step: int) -> None:
        self._sample(step, math.nan)

    @rule(extra=st.integers(1, 30))
    def gap_then_above(self, extra: int) -> None:
        self._sample(SILENCE + extra, ABOVE)

    @rule(extra=st.integers(1, 30))
    def gap_then_below(self, extra: int) -> None:
        self._sample(SILENCE + extra, BELOW)

    @rule()
    def drop(self) -> None:
        dropped = self._entry(SeriesDropped((self.series,), DropReason.OPERATOR, "gone", self.now))
        for lane in self.lanes:
            lane.check.apply(dropped)
            lane.check.drain()
            m, check = lane.model, lane.check
            closing = []
            if m.phase is not P.OK:
                window = None if m.since is None else Window(m.since, m.count)
                closing = [
                    SeriesPhaseChanged(
                        check.name,
                        check.version,
                        self.series,
                        m.phase,
                        P.OK,
                        window,
                        Cause.SERIES_DROPPED,
                    )
                ]
            assert check.decided() == closing
            assert check.state(self.series) is None
            event(f"drop: out of {m.phase.name}")
            lane.model = Model()
        # It comes back as a new series, as a registry defines it.
        self.series = SeriesId(self.series + 1)
        self._define()

    @rule()
    def restart(self) -> None:
        for lane in self.lanes:
            data = lane.check.snapshot()
            lane.check = Check(
                "cpu_high",
                CPU,
                threshold=THRESHOLD,
                debounce=lane.debounce,
                resolve_debounce=lane.resolve_debounce,
                max_gap=lane.max_gap,
            )
            lane.check.restore(data, {self.series: self._labels()})
            m = lane.model
            assert lane.check.state(self.series) == m.state()
            assert lane.check.decided() == []
            event(f"restart: in {m.phase.name}")


PhaseMachine.TestCase.settings = settings(
    max_examples=examples(60),
    stateful_step_count=40,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
test_the_series_lifecycle_takes_the_diagrams_edges = PhaseMachine.TestCase
