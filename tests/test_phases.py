"""The series lifecycle's transition table: one place that says which phase
changes a series may make, what each one is called, and what refuses the rest.

The expected table is written here by hand from the diagram in gregoreo/facts/docs/checks.md,
never imported from the code: a table compared with itself proves nothing.
"""

import itertools
from typing import Any, override

import pytest

from gregoreo.facts.domain import CheckQuarantined, Sample
from gregoreo.facts.domain.checks import Cause, Check, SeriesPhase, SeriesState
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from tests.stores import memory_events

P = SeriesPhase


def _phases():
    """The module under test, imported here so that collection never fails on it."""
    from gregoreo.facts.domain.checks import phases

    return phases


def _expected() -> dict[str, Any]:
    """The 13 rows of the diagram: 10 a sample makes, 3 a dropped series makes."""
    E = _phases().PhaseEdge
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
    E = _phases().PhaseEdge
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
    assert dict(_phases().TRANSITIONS) == _expected()


def test_edge_of_names_every_row_and_a_sample_is_the_default_cause() -> None:
    phases = _phases()
    for (before, after, cause), edge in _expected().items():
        assert phases.edge_of(before, after, cause) is edge
    assert phases.edge_of(P.OK, P.PENDING) is phases.PhaseEdge.PENDING_ENTERED
    assert phases.edge_of(P.FIRING, P.OK) is phases.PhaseEdge.RESOLVED


def test_every_other_pair_is_refused() -> None:
    phases = _phases()
    assert issubclass(phases.IllegalTransition, ValueError)
    expected = _expected()
    # Every cause, CONFIG too: a config never moves a series, so no row names it.
    refused = [triple for triple in itertools.product(P, P, Cause) if triple not in expected]
    assert len(refused) == 4 * 4 * len(Cause) - 13
    for before, after, cause in refused:
        with pytest.raises(phases.IllegalTransition):
            phases.edge_of(before, after, cause)


@pytest.mark.parametrize(
    "before, after",
    [
        (P.OK, P.RESOLVING),
        (P.PENDING, P.RESOLVING),
        (P.FIRING, P.PENDING),
        (P.RESOLVING, P.PENDING),
        (P.OK, P.OK),
        (P.FIRING, P.FIRING),
    ],
)
def test_the_named_illegal_moves_are_refused_for_a_sample(before, after) -> None:
    phases = _phases()
    with pytest.raises(phases.IllegalTransition):
        phases.edge_of(before, after)


def test_edge_of_a_state_pair() -> None:
    E = _phases().PhaseEdge
    edge = Check.edge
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
    with pytest.raises(_phases().IllegalTransition):
        edge(ok, resolving)
    with pytest.raises(_phases().IllegalTransition):
        edge(firing, pending)


class SkipsToResolving(Check):
    """A check whose step has a bug: a sample above moves OK straight to
    RESOLVING, a move the table lacks."""

    def __init__(self) -> None:
        super().__init__("skips", {"__name__": "cpu"}, threshold=0.5)

    @override
    def _step(self, current, sample):
        if current.phase is P.OK and sample.value > self.threshold:
            return SeriesState.Resolving(Window(sample.timestamp, 1), sample.timestamp)
        return super()._step(current, sample)


def test_evaluate_refuses_a_move_its_step_makes_that_the_table_lacks() -> None:
    check = SkipsToResolving()
    # A legal move still goes through: the table is asked, not a blanket refusal.
    assert check.evaluate(SeriesState.OK(), Sample(1, 0.1)) == SeriesState.OK(1)
    with pytest.raises(_phases().IllegalTransition):
        check.evaluate(SeriesState.OK(), Sample(2, 1.0))


def test_a_check_making_a_move_the_table_lacks_is_quarantined_as_a_fact() -> None:
    medium, check = MemoryMedium(), SkipsToResolving()
    store = open_memory_store(medium, [check], None, lambda: 1_234)
    store.append({"__name__": "cpu"}, timestamp=1, value=0.1)
    failed = store.append({"__name__": "cpu"}, timestamp=2, value=1.0)
    [fact] = [r.event for r in memory_events(medium) if isinstance(r.event, CheckQuarantined)]
    assert (fact.identity, fact.failed_lsn) == (check.identity, failed)
    assert fact.error.type == "IllegalTransition"
    assert "OK" in fact.error.message and "RESOLVING" in fact.error.message


def test_a_window_holds_at_least_one_sample() -> None:
    window = Window(since=0, count=1)
    assert (window.since, window.count) == (0, 1)
    assert Window(1_000, 7) == Window(1_000, 7)
    for count in (0, -1):
        with pytest.raises(ValueError):
            Window(1_000, count)
    with pytest.raises(AttributeError):
        window.count = 2  # frozen


def test_phase_codes_are_pinned() -> None:
    phases = _phases()
    assert phases.PHASE_CODE == {P.OK: 0, P.PENDING: 1, P.FIRING: 2, P.RESOLVING: 3}
    assert phases.CODE_PHASE == {0: P.OK, 1: P.PENDING, 2: P.FIRING, 3: P.RESOLVING}


def test_the_phase_is_one_enum_wherever_it_is_imported_from() -> None:
    from gregoreo.facts.domain.checks import check

    assert _phases().SeriesPhase is P
    assert check.SeriesPhase is P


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


@pytest.mark.parametrize("hex_bytes, state", STATES_WRITTEN_BEFORE)
def test_a_state_written_before_the_move_still_decodes(hex_bytes, state) -> None:
    data = bytes.fromhex(hex_bytes)
    assert Check.decode_state(data) == state
    assert Check.encode_state(state) == data
