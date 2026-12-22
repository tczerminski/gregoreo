"""The series phase machine on its own, with no check around it.

`SeriesPhaseMachine` is the extended finite state machine one series runs:
four guards (the threshold, the two debounces, `max_gap`), fixed when it is
built, and a pure step over `SeriesState`. A check runs one over each of its
series. Here it is stepped directly: its moves by the hand-written rows of
tests/test_checks.py, the edge of a pair of states, the window each sample
edge records, a move the table lacks refused, and the same answers as a
`Check` built with the same guards. Then the type of a sample's edge
(`SampleEdge`) against the transition table, and a check's guards, which
are read through the machine and cannot be assigned.

The new names are reached as attributes (`checks.SeriesPhaseMachine`,
`phases.SampleEdge`), not imported at the top: each test then fails on its
own when a name is missing, instead of the whole module at collection.
"""

import dataclasses
import math
import typing
from typing import Any, assert_type, override

import pytest
from hypothesis import event, given
from hypothesis import strategies as st

from gregoreo.facts.domain import Sample, SeriesId, checks
from gregoreo.facts.domain.checks import (
    MAX_SAMPLES,
    Cause,
    Check,
    Duration,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
    SeriesState,
    phases,
)
from gregoreo.facts.domain.checks.phases import IllegalTransition, PhaseEdge, Window
from tests.test_checks import CPU, EDGES, state_of

P = SeriesPhase
E = PhaseEdge


# --- a value of four guards ----------------------------------------------------


def test_a_machine_is_a_value_of_its_four_guards() -> None:
    machine = checks.SeriesPhaseMachine(0.5)
    assert (machine.threshold, machine.debounce, machine.resolve_debounce, machine.max_gap) == (
        0.5,
        None,
        None,
        None,
    )
    # In the order a check passes them: threshold, debounce, resolve debounce, max_gap.
    guarded = checks.SeriesPhaseMachine(0.5, Samples(2), Duration(10), 30)
    assert (guarded.debounce, guarded.resolve_debounce, guarded.max_gap) == (
        Samples(2),
        Duration(10),
        30,
    )
    # Equal guards, equal machines; one guard apart, two machines.
    assert guarded == checks.SeriesPhaseMachine(0.5, Samples(2), Duration(10), 30)
    assert guarded != checks.SeriesPhaseMachine(0.5, Duration(10), Samples(2), 30)
    assert guarded != checks.SeriesPhaseMachine(0.5, Samples(2), Duration(10), 31)
    with pytest.raises(dataclasses.FrozenInstanceError):
        machine.threshold = 1.0  # type: ignore[misc]  # frozen: refused at run time too
    assert machine.threshold == 0.5


# --- its moves, row by row ------------------------------------------------------


@pytest.mark.parametrize(
    (
        "from_phase",
        "since",
        "count",
        "ts",
        "value",
        "to_phase",
        "to_since",
        "to_count",
        "overrides",
    ),
    [edge[:9] for edge in EDGES],
    ids=[f"{e[0].name}->{e[5].name}: {e[9]}" for e in EDGES],
)
def test_the_machine_moves_as_each_row_says(
    from_phase: SeriesPhase,
    since: int | None,
    count: int,
    ts: int,
    value: float,
    to_phase: SeriesPhase,
    to_since: int | None,
    to_count: int,
    overrides: dict[str, Any],
) -> None:
    # The rows of tests/test_checks.py, written by hand, on the machine alone.
    params: dict[str, Any] = {
        "threshold": 0.9,
        "debounce": Duration(30),
        "resolve_debounce": Duration(20),
        "max_gap": 60,
    } | overrides
    machine = checks.SeriesPhaseMachine(**params)
    before = state_of(from_phase, since, count, last_seen=100)
    assert machine.evaluate(before, Sample(ts, value)) == state_of(to_phase, to_since, to_count, ts)


# --- the edge of a pair of states -----------------------------------------------


def test_edge_of_a_state_pair() -> None:
    edge = checks.SeriesPhaseMachine.edge
    ok, firing = SeriesState.OK(10), SeriesState.Firing(10)
    # No phase change and no window restarted: no fact.
    assert edge(ok, SeriesState.OK(20)) is None
    assert edge(firing, SeriesState.Firing(20)) is None
    pending = SeriesState.Pending(Window(10, 1), 10)
    assert edge(pending, SeriesState.Pending(Window(10, 2), 20)) is None
    assert edge(pending, SeriesState.Pending(Window(90, 1), 90)) is E.WINDOW_RESTARTED
    resolving = SeriesState.Resolving(Window(10, 2), 15)
    assert edge(resolving, SeriesState.Resolving(Window(10, 3), 20)) is None
    assert edge(resolving, SeriesState.Resolving(Window(90, 1), 90)) is E.WINDOW_RESTARTED
    # A phase change is the table's.
    assert edge(ok, pending) is E.PENDING_ENTERED
    assert edge(pending, ok) is E.PENDING_CANCELLED
    assert edge(pending, firing) is E.FIRED
    assert edge(ok, firing) is E.FIRED
    assert edge(firing, resolving) is E.RESOLVING_ENTERED
    assert edge(resolving, firing) is E.RESOLVING_CANCELLED
    assert edge(resolving, ok) is E.RESOLVED
    assert edge(firing, ok) is E.RESOLVED
    # And a pair the table lacks is refused, not ignored.
    with pytest.raises(IllegalTransition):
        edge(ok, resolving)
    with pytest.raises(IllegalTransition):
        edge(firing, pending)


# --- the window each sample edge records ------------------------------------------

# A machine whose windows run (Samples(3) each way) and whose max_gap is 10.
_GAPPED = (0.5, Samples(3), Samples(3), 10)
_PENDING = SeriesState.Pending(Window(5, 2), 7)
_RESOLVING = SeriesState.Resolving(Window(5, 2), 7)


# fmt: off
_WINDOWS: list[tuple[phases.SampleEdge, SeriesState.Variant, SeriesState.Variant, int, Window, str]] = [
    # edge                   before                               after                                  now  window             why
    (E.PENDING_CANCELLED,   _PENDING,                            SeriesState.OK(9),                     9,   Window(5, 2),      "the window before the sample"),
    (E.RESOLVING_CANCELLED, _RESOLVING,                          SeriesState.Firing(9),                 9,   Window(5, 2),      "the window before the sample"),
    (E.FIRED,               _PENDING,                            SeriesState.Firing(9),                 9,   Window(5, 3),      "the window that held, the sample in it"),
    (E.FIRED,               _PENDING,                            SeriesState.Firing(17),                17,  Window(5, 3),      "a silence of exactly max_gap is no gap"),
    (E.FIRED,               _PENDING,                            SeriesState.Firing(18),                18,  Window(18, 1),     "past max_gap: the sample alone"),
    (E.FIRED,               SeriesState.Pending(Window(5, MAX_SAMPLES), 7), SeriesState.Firing(9),      9,   Window(5, MAX_SAMPLES), "the count saturates"),
    (E.RESOLVED,            _RESOLVING,                          SeriesState.OK(9),                     9,   Window(5, 3),      "the window that held, the sample in it"),
    (E.RESOLVED,            _RESOLVING,                          SeriesState.OK(18),                    18,  Window(18, 1),     "past max_gap: the sample alone"),
    (E.FIRED,               SeriesState.OK(7),                   SeriesState.Firing(9),                 9,   Window(9, 1),      "no wait: the sample alone"),
    (E.RESOLVED,            SeriesState.Firing(7),               SeriesState.OK(9),                     9,   Window(9, 1),      "no wait: the sample alone"),
    # An opened or restarted window is the one `after` holds, never rebuilt
    # from `now`: a double whose evaluate shifts the sample makes them differ.
    (E.PENDING_ENTERED,     SeriesState.OK(),                    SeriesState.Pending(Window(5, 1), 5),  9,   Window(5, 1),      "after's window"),
    (E.RESOLVING_ENTERED,   SeriesState.Firing(3),               SeriesState.Resolving(Window(5, 1), 5), 9,  Window(5, 1),      "after's window"),
    (E.WINDOW_RESTARTED,    SeriesState.Pending(Window(1, 2), 2), SeriesState.Pending(Window(6, 1), 6), 9,   Window(6, 1),      "after's window"),
]
# fmt: on


@pytest.mark.parametrize(
    ("edge", "before", "after", "now", "window"),
    [row[:5] for row in _WINDOWS],
    ids=[f"{row[0].name} out of {row[1].phase.name} at {row[3]}: {row[5]}" for row in _WINDOWS],
)
def test_each_sample_edge_records_its_window(
    edge: phases.SampleEdge,
    before: SeriesState.Variant,
    after: SeriesState.Variant,
    now: int,
    window: Window,
) -> None:
    machine = checks.SeriesPhaseMachine(*_GAPPED)
    assert machine.window(edge, before, after, now) == window


# --- a move the table lacks -----------------------------------------------------


def test_evaluate_refuses_a_move_its_step_makes_that_the_table_lacks() -> None:
    class SkipsToResolving(checks.SeriesPhaseMachine):
        """A step with a bug: a sample above moves OK straight to RESOLVING,
        a move the table lacks."""

        @override
        def _step(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            if current.phase is P.OK and sample.value > self.threshold:
                return SeriesState.Resolving(Window(sample.timestamp, 1), sample.timestamp)
            return super()._step(current, sample)

    machine = SkipsToResolving(0.5)
    # A legal move still goes through: the table is asked, not a blanket refusal.
    assert machine.evaluate(SeriesState.OK(), Sample(1, 0.1)) == SeriesState.OK(1)
    with pytest.raises(IllegalTransition):
        machine.evaluate(SeriesState.OK(), Sample(2, 1.0))


# --- a check decides as its machine does ----------------------------------------------

_DEBOUNCES = st.one_of(
    st.none(), st.builds(Samples, st.integers(1, 4)), st.builds(Duration, st.integers(1, 50))
)


@st.composite
def _cases(draw: st.DrawFn) -> tuple[tuple[Any, ...], SeriesState.Variant, Sample]:
    """Guards, a state and a sample, biased towards the places the machine
    branches: values at and next to the threshold, a window's count at its
    ceiling, and a step of exactly max_gap, or one past it."""
    threshold = draw(st.sampled_from([0.5, 0.0, -2.5, 1e9]))
    guards = (threshold, draw(_DEBOUNCES), draw(_DEBOUNCES), draw(st.none() | st.integers(5, 40)))
    last_seen = draw(st.integers(0, 1_000))
    window = Window(
        draw(st.integers(0, last_seen)),
        draw(st.sampled_from([1, 2, 3, MAX_SAMPLES - 1, MAX_SAMPLES])),
    )
    states: list[SeriesState.Variant] = [
        SeriesState.OK(),
        SeriesState.OK(last_seen),
        SeriesState.Pending(window, last_seen),
        SeriesState.Firing(last_seen),
        SeriesState.Resolving(window, last_seen),
    ]
    state = draw(st.sampled_from(states))
    gap = guards[3] or 0
    step = draw(st.sampled_from([0, 1, gap, gap + 1]) | st.integers(0, 100))
    near = [threshold, math.nextafter(threshold, math.inf), math.nextafter(threshold, -math.inf)]
    value = draw(st.sampled_from(near) | st.floats(allow_nan=False))
    return guards, state, Sample(last_seen + step, value)


@given(_cases())
def test_a_check_decides_as_the_machine_with_its_guards(
    case: tuple[tuple[Any, ...], SeriesState.Variant, Sample],
) -> None:
    guards, before, sample = case
    check = Check("cpu_high", CPU, *guards)
    machine = checks.SeriesPhaseMachine(*guards)
    after = machine.evaluate(before, sample)
    assert check.evaluate(before, sample) == after
    edge = checks.SeriesPhaseMachine.edge(before, after)
    event(f"edge: {None if edge is None else edge.name}")
    expected = (
        None
        if edge is None
        else SeriesPhaseChanged(
            check.name,
            check.version,
            SeriesId(1),
            before.phase,
            after.phase,
            machine.window(edge, before, after, sample.timestamp),
        )
    )
    assert check.phase_change(SeriesId(1), before, after, sample) == expected


# --- the type of a sample's edge ----------------------------------------------------


def test_the_sample_edges_are_the_edges_of_the_sample_rows() -> None:
    # What holds the overload of `edge_of` to the table: the members of
    # SampleEdge are exactly the edges the SAMPLE rows name, and DROPPED is
    # the edge of every row a drop causes.
    by_cause: dict[Cause, set[PhaseEdge]] = {}
    for (_, _, cause), edge in phases.TRANSITIONS.items():
        by_cause.setdefault(cause, set()).add(edge)
    sample_edges = set(typing.get_args(phases.SampleEdge.__value__))
    assert sample_edges == by_cause[Cause.SAMPLE]
    assert sample_edges == {
        E.PENDING_ENTERED,
        E.PENDING_CANCELLED,
        E.FIRED,
        E.RESOLVING_ENTERED,
        E.RESOLVING_CANCELLED,
        E.RESOLVED,
        E.WINDOW_RESTARTED,
    }
    assert by_cause[Cause.SERIES_DROPPED] == {E.DROPPED}


def test_edge_of_tells_the_type_checker_a_sample_edge_by_default() -> None:
    # The type gate (mypy) checks the two assert_type lines; at run time
    # they return their value.
    entered = assert_type(phases.edge_of(P.OK, P.PENDING), phases.SampleEdge)
    dropped = assert_type(phases.edge_of(P.PENDING, P.OK, Cause.SERIES_DROPPED), PhaseEdge)
    assert (entered, dropped) == (E.PENDING_ENTERED, E.DROPPED)


# --- a check's guards are read through its machine --------------------------------


def test_a_checks_guards_cannot_be_assigned() -> None:
    # The version is cached at its first read. When the guards could be
    # assigned, an assignment changed what the check decided and its
    # `definition()` while the version stayed the old one: two definitions
    # under one identity (docs/adr/0026). The assignment is refused.
    check = Check("cpu_high", CPU, 2, Samples(2), Duration(10), 30)
    with pytest.raises(AttributeError):
        check.threshold = 1.0  # type: ignore[misc]  # read-only: refused at run time too
    with pytest.raises(AttributeError):
        check.debounce = None  # type: ignore[misc]  # read-only: refused at run time too
    with pytest.raises(AttributeError):
        check.resolve_debounce = None  # type: ignore[misc]  # read-only: refused at run time too
    with pytest.raises(AttributeError):
        check.max_gap = None  # type: ignore[misc]  # read-only: refused at run time too
    # As given, the threshold as a float.
    assert (check.threshold, check.debounce, check.resolve_debounce, check.max_gap) == (
        2.0,
        Samples(2),
        Duration(10),
        30,
    )
    assert type(check.threshold) is float
