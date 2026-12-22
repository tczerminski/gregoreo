"""The series lifecycle's transition table: one place that says which phase
changes a series may make, what each one is called, and what refuses the rest.

The expected table is written here by hand from the diagram in gregoreo/facts/docs/checks.md,
never imported from the code: a table compared with itself proves nothing.
"""

import itertools
from typing import override

import pytest

from gregoreo.facts.domain import CheckQuarantined, Sample
from gregoreo.facts.domain.checks import (
    Cause,
    Check,
    SeriesPhase,
    SeriesPhaseChanged,
    SeriesPhaseMachine,
    SeriesState,
    phases,
)
from gregoreo.facts.domain.checks.phases import PhaseEdge, Window
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from tests.stores import memory_events

P = SeriesPhase


def _expected() -> dict[tuple[SeriesPhase, SeriesPhase, Cause], PhaseEdge]:
    """The 13 rows of the diagram: 10 a sample makes, 3 a dropped series makes."""
    E = phases.PhaseEdge
    SAMPLE, DROPPED = Cause.SAMPLE, Cause.SERIES_DROPPED
    # fmt: off
    return {
        (P.OK,        P.PENDING,   SAMPLE):  E.PENDING_ENTERED,
        (P.PENDING,   P.OK,        SAMPLE):  E.PENDING_CANCELLED,
        (P.PENDING,   P.FIRING,    SAMPLE):  E.FIRED,
        (P.OK,        P.FIRING,    SAMPLE):  E.FIRED,
        (P.FIRING,    P.RESOLVING, SAMPLE):  E.RESOLVING_ENTERED,
        (P.RESOLVING, P.FIRING,    SAMPLE):  E.RESOLVING_CANCELLED,
        (P.RESOLVING, P.OK,        SAMPLE):  E.RESOLVED,
        (P.FIRING,    P.OK,        SAMPLE):  E.RESOLVED,
        (P.PENDING,   P.PENDING,   SAMPLE):  E.WINDOW_RESTARTED,
        (P.RESOLVING, P.RESOLVING, SAMPLE):  E.WINDOW_RESTARTED,
        (P.PENDING,   P.OK,        DROPPED): E.DROPPED,
        (P.FIRING,    P.OK,        DROPPED): E.DROPPED,
        (P.RESOLVING, P.OK,        DROPPED): E.DROPPED,
    }
    # fmt: on


def test_edges_are_named_as_the_diagram_names_them() -> None:
    E = phases.PhaseEdge
    assert {e.name: e.value for e in E} == {
        "PENDING_ENTERED": "pending_entered",
        "PENDING_CANCELLED": "pending_cancelled",
        "FIRED": "fired",
        "RESOLVING_ENTERED": "resolving_entered",
        "RESOLVING_CANCELLED": "resolving_cancelled",
        "RESOLVED": "resolved",
        "WINDOW_RESTARTED": "window_restarted",
        "DROPPED": "dropped",
    }


def test_table_is_exactly_the_diagram() -> None:
    assert dict(phases.TRANSITIONS) == _expected()


def test_edge_of_names_every_row_and_a_sample_is_the_default_cause() -> None:
    for (before, after, cause), edge in _expected().items():
        assert phases.edge_of(before, after, cause) is edge
    assert phases.edge_of(P.OK, P.PENDING) is phases.PhaseEdge.PENDING_ENTERED
    assert phases.edge_of(P.FIRING, P.OK) is phases.PhaseEdge.RESOLVED


def test_every_other_pair_is_refused() -> None:
    assert issubclass(phases.IllegalTransition, ValueError)
    expected = _expected()
    # Every cause, CONFIG too: a config never moves a series, so no row names it.
    refused = [triple for triple in itertools.product(P, P, Cause) if triple not in expected]
    assert len(refused) == 4 * 4 * len(Cause) - 13
    for before, after, cause in refused:
        with pytest.raises(phases.IllegalTransition):
            phases.edge_of(before, after, cause)


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (P.OK, P.RESOLVING),
        (P.PENDING, P.RESOLVING),
        (P.FIRING, P.PENDING),
        (P.RESOLVING, P.PENDING),
        (P.OK, P.OK),
        (P.FIRING, P.FIRING),
    ],
)
def test_the_named_illegal_moves_are_refused_for_a_sample(
    before: SeriesPhase, after: SeriesPhase
) -> None:
    with pytest.raises(phases.IllegalTransition):
        phases.edge_of(before, after)


def _skipping(threshold: float) -> SeriesPhaseMachine:
    """A series phase machine whose step has a bug: a sample above moves OK
    straight to RESOLVING, a move the table lacks."""

    class SkippingMachine(SeriesPhaseMachine):
        @override
        def _step(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            if current.phase is P.OK and sample.value > self.threshold:
                return SeriesState.Resolving(Window(sample.timestamp, 1), sample.timestamp)
            return super()._step(current, sample)

    return SkippingMachine(threshold)


class SkipsToResolving(Check):
    """A check that evaluates with that machine."""

    def __init__(self) -> None:
        super().__init__("skips", {"__name__": "cpu"}, threshold=0.5)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        return _skipping(self.threshold).evaluate(current, sample)


def test_evaluate_refuses_a_move_its_step_makes_that_the_table_lacks() -> None:
    check = SkipsToResolving()
    # A legal move still goes through: the table is asked, not a blanket refusal.
    assert check.evaluate(SeriesState.OK(), Sample(1, 0.1)) == SeriesState.OK(1)
    with pytest.raises(phases.IllegalTransition):
        check.evaluate(SeriesState.OK(), Sample(2, 1.0))


def test_a_check_making_a_move_the_table_lacks_is_quarantined_as_a_fact() -> None:
    medium, check = MemoryMedium(), SkipsToResolving()
    store = open_memory_store(medium, [check], None, lambda: 1_234)
    store.append({"__name__": "cpu"}, timestamp=1, value=0.1)
    failed = store.append({"__name__": "cpu"}, timestamp=2, value=1.0)
    [fact] = [r.event for r in memory_events(medium) if isinstance(r.event, CheckQuarantined)]
    assert (fact.identity, fact.failed_lsn) == (check.identity, failed)
    assert fact.error.type == "IllegalTransition"
    assert "OK" in fact.error.message
    assert "RESOLVING" in fact.error.message


class JumpsToResolving(Check):
    """A check whose public `evaluate` decides otherwise than its machine: a
    sample above moves OK straight to RESOLVING, a move the table lacks. No
    machine refuses it first, so only the check's own reading of the edge
    stands between it and a phase nobody drew."""

    def __init__(self) -> None:
        super().__init__("jumps", {"__name__": "cpu"}, threshold=0.5)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if current.phase is P.OK and sample.value > 0.5:
            return SeriesState.Resolving(Window(sample.timestamp, 1), sample.timestamp)
        return super().evaluate(current, sample)


def test_a_check_whose_evaluate_makes_a_move_the_table_lacks_is_quarantined() -> None:
    medium, check = MemoryMedium(), JumpsToResolving()
    store = open_memory_store(medium, [check], None, lambda: 1_234)
    store.append({"__name__": "cpu"}, timestamp=1, value=0.1)
    failed = store.append({"__name__": "cpu"}, timestamp=2, value=1.0)
    events = [r.event for r in memory_events(medium)]
    [fact] = [e for e in events if isinstance(e, CheckQuarantined)]
    assert (fact.identity, fact.failed_lsn) == (check.identity, failed)
    assert fact.error.type == "IllegalTransition"
    assert "OK" in fact.error.message
    assert "RESOLVING" in fact.error.message
    # Refused, not ignored: no phase change was recorded for the move.
    assert not [e for e in events if isinstance(e, SeriesPhaseChanged)]


def test_a_window_holds_at_least_one_sample() -> None:
    window = Window(since=0, count=1)
    assert (window.since, window.count) == (0, 1)
    assert Window(1_000, 7) == Window(1_000, 7)
    for count in (0, -1):
        with pytest.raises(ValueError, match="a window holds at least one sample"):
            Window(1_000, count)
    with pytest.raises(AttributeError):
        window.count = 2  # type: ignore[misc]  # frozen: refused at run time too


def test_phase_codes_are_pinned() -> None:
    assert phases.PHASE_CODE == {P.OK: 0, P.PENDING: 1, P.FIRING: 2, P.RESOLVING: 3}
    assert phases.CODE_PHASE == {0: P.OK, 1: P.PENDING, 2: P.FIRING, 3: P.RESOLVING}


def test_the_phase_is_one_enum_wherever_it_is_imported_from() -> None:
    from gregoreo.facts.domain.checks import check

    assert phases.SeriesPhase is P
    assert vars(check)["SeriesPhase"] is P


# PHASE u8 | HAS_SINCE u8 | SINCE u64 | COUNT u32 | HAS_LAST_SEEN u8 | LAST_SEEN u64,
# little-endian, as snapshots wrote a threshold state before the phase moved.
# fmt: off
STATES_WRITTEN_BEFORE = [
    ("01" "01" "e803000000000000" "03000000" "01" "b004000000000000",
     SeriesState.Pending(Window(1_000, 3), 1_200)),
    ("02" "00" "0000000000000000" "00000000" "01" "b004000000000000",
     SeriesState.Firing(1_200)),
    ("03" "01" "0000000000000000" "01000000" "01" "0000000000000000",
     SeriesState.Resolving(Window(0, 1), 0)),
    ("00" "00" "0000000000000000" "00000000" "00" "0000000000000000",
     SeriesState.OK()),
]
# fmt: on


@pytest.mark.parametrize(("hex_bytes", "state"), STATES_WRITTEN_BEFORE)
def test_a_state_written_before_the_move_still_decodes(
    hex_bytes: str, state: SeriesState.Variant
) -> None:
    data = bytes.fromhex(hex_bytes)
    assert SeriesState.decode(data) == state
    assert SeriesState.encode(state) == data
