"""A drop decides what the transition table says, live and on replay.

Random logs of samples and drops, over checks with and without debounces,
so a drop meets a series in every phase. At each drop the decisions
`Check.apply` emits are compared with a reference written from the table
alone (`TRANSITIONS`' `(phase, OK, SERIES_DROPPED)` rows): a dropped series
the check tracks ends its lifecycle with that row's edge, from the phase it
was in, with the window it held (none out of FIRING), in series ID order; a
series in a phase with no such row (OK) and one the check doesn't track
decide nothing. Then a fresh check applies the whole log at once, as a
replay does, and decides the same list.

The phase and the window come from the check's own state before the drop:
how samples move a series is the series phase machine's to test
(tests/test_series_phase_equivalence.py); what a drop does with it is this file's.
"""

import math

from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    DropReason,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Cause,
    Check,
    Debounce,
    Decision,
    Duration,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
    SeriesState,
)
from gregoreo.facts.domain.checks.phases import TRANSITIONS
from tests.hypothesis_profiles import examples

# Two series the check tracks and one it doesn't (another metric).
HOSTS = ["a", "b", "mem"]
# Below and above the threshold (0.9), and NaN (no sample).
VALUES = [0.1, 0.95, math.nan]
DEBOUNCES: list[Debounce | None] = [None, Samples(2), Samples(3), Duration(20)]


def _labels(host: str) -> Labels:
    if host == "mem":
        return Labels.of({"__name__": "mem", "host": "m"})
    return Labels.of({"__name__": "cpu", "host": host})


def _reference(check: Check, dropped: SeriesDropped) -> list[Decision]:
    """The table's decisions for `dropped`, from `check`'s states before it."""
    expected: list[Decision] = []
    for series_id in dropped.series_ids:
        state = check.state(series_id)
        if state is None:
            event("a drop of a series the check doesn't track")
            continue
        event(f"a drop out of {state.phase.name}")
        if (state.phase, SeriesPhase.OK, Cause.SERIES_DROPPED) not in TRANSITIONS:
            continue
        expected.append(
            SeriesPhaseChanged(
                check.name,
                check.version,
                series_id,
                state.phase,
                SeriesPhase.OK,
                SeriesState.window_of(state),
                Cause.SERIES_DROPPED,
            )
        )
    return expected


SAMPLE = st.tuples(
    st.just("sample"),
    st.sampled_from(HOSTS),
    st.sampled_from(VALUES),
    st.integers(1, 15),
)
# Samples four times as often as drops, so a series lives long enough to
# wait out a debounce and reach every phase before a drop meets it.
OPS = st.lists(
    st.one_of(
        SAMPLE,
        SAMPLE,
        SAMPLE,
        SAMPLE,
        st.tuples(st.just("drop"), st.sets(st.sampled_from(HOSTS), min_size=1)),
    ),
    min_size=10,
    max_size=60,
)


@settings(max_examples=examples(300), deadline=None)
@given(
    debounce=st.sampled_from(DEBOUNCES),
    resolve_debounce=st.sampled_from(DEBOUNCES),
    by_host=st.booleans(),
    ops=OPS,
)
def test_a_drop_decides_the_table_s_edges_live_and_on_replay(
    debounce: Debounce | None,
    resolve_debounce: Debounce | None,
    *,
    by_host: bool,
    ops: list[tuple[str, str, float, int] | tuple[str, set[str]]],
) -> None:
    def _check() -> Check:
        return Check(
            "cpu",
            {"__name__": "cpu"},
            0.9,
            debounce=debounce,
            resolve_debounce=resolve_debounce,
            independent_by=("host",) if by_host else (),
        )

    live = _check()
    log: list[Recorded] = []
    decided: list[Decision] = []
    alive: dict[str, SeriesId] = {}
    clock: dict[SeriesId, int] = {}
    next_id = 1

    def _apply(event_: SeriesDefined | SampleAppended | SeriesDropped) -> list[Decision]:
        entry = Recorded(len(log) * 10, event_)
        log.append(entry)
        live.apply(entry)
        found = live.decided()
        decided.extend(found)
        return found

    for op in ops:
        match op:
            case ("sample", str(host), float(value), int(step)):
                if host not in alive:
                    alive[host] = series_id = SeriesId(next_id)
                    next_id += 1
                    _apply(SeriesDefined(series_id, _labels(host)))
                series_id = alive[host]
                clock[series_id] = clock.get(series_id, 0) + step
                _apply(SampleAppended(series_id, Sample(clock[series_id], value)))
            case ("drop", set() as hosts):
                ids = tuple(sorted(alive.pop(h) for h in hosts if h in alive))
                if not ids:
                    continue
                dropped = SeriesDropped(ids, DropReason.TTL, "", len(log))
                expected = _reference(live, dropped)
                assert _apply(dropped) == expected
            case _:
                raise AssertionError(op)
    replayed = _check()
    for entry in log:
        replayed.apply(entry)
    assert replayed.decided() == decided
    assert replayed.drain() == live.drain()
