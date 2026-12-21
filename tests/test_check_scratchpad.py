"""Tentative decisions: a check's scratchpad decides what `apply` will decide,
before the samples are durable, without changing the check.

The oracle is a twin check: the same definition, fed the same entries
through `apply`. A scratchpad's `decide` results, concatenated, must equal the
twin's `decided()` for the same samples; and the check the scratchpad came from
must be exactly as it was (snapshot bytes, alerts, both outboxes).

The generator is biased towards the places a scratchpad could disagree with
`apply`: values exactly at the threshold (not above it), NaNs, steps just
under, at and just over `max_gap`, runs of samples one short of a
`Samples(n)` debounce and runs that reach it, several series in two groups
(so firing counts are shared), unobserved series, series defined in the
middle of the batch, dips that cancel a resolving window, and silences
past `max_gap` that restart a running one. A drawn unit is sometimes
undone, as for a sample the log refuses, and the twin never sees it.
"""

import math
from collections.abc import Iterable
from typing import Any, Literal, Protocol

import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    AlertChanged,
    Check,
    Debounce,
    Duration,
    Samples,
    SeriesPhaseChanged,
)
from tests.hypothesis_profiles import examples

THRESHOLD = 0.5
GAP = 20
NAN = math.nan
# At the threshold (not above), just over and under it, far over and under, no sample.
VALUES = [THRESHOLD, 0.6, 0.4, 1.0, 0.0, NAN]
# Just under, at and just over max_gap, and short steps.
STEPS = [1, 5, GAP - 1, GAP, GAP + 1]
FORMS = [None, Samples(1), Samples(2), Samples(3), Samples(4), Duration(10), Duration(25)]


def _labels(n: int, *, observed: bool = True) -> Labels:
    return Labels.of({"__name__": "cpu" if observed else "mem", "host": f"h{n}", "dc": "xy"[n % 2]})


def _check(
    debounce: Debounce | None = None,
    resolve_debounce: Debounce | None = None,
    max_gap: int | None = None,
) -> Check:
    return Check(
        "cpu_high",
        {"__name__": "cpu"},
        threshold=THRESHOLD,
        debounce=debounce,
        resolve_debounce=resolve_debounce,
        max_gap=max_gap,
        independent_by=("dc",),
    )


class Twins:
    """A check that only makes scratchpads, and its twin that is fed every entry."""

    def __init__(self, **params: Any) -> None:
        self.check, self.twin = _check(**params), _check(**params)
        self.lsn = 0

    def entry(self, event_: DomainEvent) -> Recorded:
        self.lsn += 100
        return Recorded(self.lsn, event_)

    def history(self, event_: DomainEvent) -> None:
        """An entry both have applied: the past the scratchpad starts from."""
        entry = self.entry(event_)
        self.check.apply(entry)
        self.twin.apply(entry)

    def settle(self) -> None:
        """Empties both checks' outboxes, so what follows is only the scratchpad's."""
        for check in (self.check, self.twin):
            check.decided()
            check.drain()

    def twin_decides(self, event_: DomainEvent) -> list[Any]:
        self.twin.apply(self.entry(event_))
        return self.twin.decided()


def _seen(check: Check) -> tuple[Any, ...]:
    """Everything a scratchpad must leave untouched. `decided()` and `drain()`
    are outboxes, emptied by reading; `_seen` is taken after `settle`, so
    they must still be empty."""
    return check.snapshot(), check.alerts(), check.decided(), check.drain()


def _count(decisions: list[Any]) -> None:
    for d in decisions:
        if isinstance(d, SeriesPhaseChanged):
            event(f"edge: {d.edge.name}")
        else:
            event(f"alert: {d.from_state.name} -> {d.to_state.name}")


# --- decide equals apply -----------------------------------------------------


type _Op = tuple[Literal["define"], int] | tuple[Literal["sample"], int, int, float, bool]
type _History = tuple[dict[str, Any], int, set[int], list[_Op], list[_Op]]


@st.composite
def histories(draw: st.DrawFn) -> _History:
    """(check parameters, series before the batch, samples before it, the batch's ops)."""
    params = {
        "debounce": draw(st.sampled_from(FORMS)),
        "resolve_debounce": draw(st.sampled_from(FORMS)),
        # Mostly set: a restart needs it, and RESOLVING_CANCELLED and
        # WINDOW_RESTARTED were reached in under 3% of examples before.
        "max_gap": draw(st.sampled_from([None, GAP, GAP])),
    }
    before = draw(st.integers(1, 4))  # series defined before the batch: 1..before
    unobserved = draw(st.sets(st.integers(1, 6), max_size=2))
    # ("define", series) or ("sample", series, time step, value, undone).
    ops: list[_Op] = []
    defined = before
    for _ in range(draw(st.integers(1, 40))):
        kind = draw(st.sampled_from(["sample", "sample", "run", "dip", "gap", "define"]))
        if kind == "define" and defined < 6:
            defined += 1
            ops.append(("define", defined))
            continue
        series = draw(st.integers(1, defined))
        if kind == "dip":
            # Below once, then above: from FIRING with a resolve debounce,
            # RESOLVING_ENTERED and then RESOLVING_CANCELLED.
            ops.extend([("sample", series, 1, 0.0, _undo(draw)), ("sample", series, 1, 1.0, False)])
        elif kind == "gap":
            # Twice on one side, the second past max_gap: inside PENDING or
            # RESOLVING, WINDOW_RESTARTED.
            value = draw(st.sampled_from([0.0, 1.0]))
            ops.extend(
                [("sample", series, 1, value, False), ("sample", series, GAP + 1, value, False)]
            )
        elif kind == "run":
            # A run on one side, one short of a Samples(n) debounce for that side, or reaching it.
            above = draw(st.booleans())
            form = params["debounce" if above else "resolve_debounce"]
            n = form.n if isinstance(form, Samples) else 2
            length = max(1, n - 1) if draw(st.booleans()) else n
            value = 1.0 if above else 0.0
            ops.extend(("sample", series, 1, value, False) for _ in range(length))
        else:
            step, value = draw(st.sampled_from(STEPS)), draw(st.sampled_from(VALUES))
            ops.append(("sample", series, step, value, _undo(draw)))
    split = draw(st.integers(0, len(ops)))
    return params, before, unobserved, ops[:split], ops[split:]


def _undo(draw: st.DrawFn) -> bool:
    """Rarely: the unit is undone, as the store does for a sample the log refuses."""
    undone: bool = draw(st.sampled_from([False] * 7 + [True]))
    return undone


class _Emit(Protocol):
    def __call__(self, n: int, sample: Sample | None, *, undo: bool) -> None: ...


def _play(ops: Iterable[_Op], clock: dict[int, int], emit: _Emit) -> None:
    """Turns ops into events: a definition, or a sample at its series' next
    time, and whether its unit is undone."""
    for op in ops:
        if op[0] == "define":
            clock[op[1]] = 0
            emit(op[1], None, undo=False)
        else:
            _, series, step, value, undo = op
            clock[series] += step
            emit(series, Sample(clock[series], value), undo=undo)


@settings(
    max_examples=examples(150),
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
@given(histories())
def test_decide_equals_apply(history: _History) -> None:
    params, before, unobserved, past, batched = history
    t = Twins(**params)
    clock: dict[int, int] = {}
    for n in range(1, before + 1):
        clock[n] = 0
        t.history(SeriesDefined(SeriesId(n), _labels(n, observed=n not in unobserved)))

    def into_history(n: int, sample: Sample | None, **_: object) -> None:
        if sample is None:
            t.history(SeriesDefined(SeriesId(n), _labels(n, observed=n not in unobserved)))
        else:
            t.history(SampleAppended(SeriesId(n), sample))

    _play(past, clock, into_history)
    t.settle()
    seen = _seen(t.check)

    scratchpad = t.check.scratchpad()
    tentative, applied = [], []
    mid_batch = set()
    # A unit is a decide with the define right before it; the property
    # undoes only a decide with no define before it, since the twin has
    # already applied that definition.
    defined_last = False

    def into_scratchpad(n: int, sample: Sample | None, *, undo: bool) -> None:
        nonlocal defined_last
        series_id = SeriesId(n)
        if sample is None:
            labels = _labels(n, observed=n not in unobserved)
            scratchpad.define(series_id, labels)
            applied.extend(t.twin_decides(SeriesDefined(series_id, labels)))
            mid_batch.add(n)
            defined_last = True
            return
        decided = scratchpad.decide(series_id, sample)
        if undo and not defined_last:
            # Refused by the log: taken back, and skipped on the twin.
            scratchpad.undo()
            event("a unit undone" + (" after deciding" if decided else ""))
            return
        defined_last = False
        expected = t.twin_decides(SampleAppended(series_id, sample))
        assert decided == expected
        if decided and n in mid_batch:
            event("a series defined mid-batch decided")
        tentative.extend(decided)
        applied.extend(expected)

    _play(batched, clock, into_scratchpad)
    assert tentative == applied
    _count(applied)
    # And the check the scratchpad came from is as it was.
    assert _seen(t.check) == seen


# --- The scratchpad changes nothing -------------------------------------------


def _busy(params: dict[str, Any] | None = None) -> Twins:
    """Series in every phase: 1 PENDING, 2 FIRING, 3 RESOLVING, 4 OK, in groups x and y."""
    t = Twins(**(params or {"debounce": Samples(3), "resolve_debounce": Samples(2)}))
    for n in (1, 2, 3, 4):
        t.history(SeriesDefined(SeriesId(n), _labels(n)))
    for n, values in {
        1: [1.0],
        2: [1.0, 1.0, 1.0],
        3: [1.0, 1.0, 1.0, 0.0],
        4: [0.0],
    }.items():
        for i, value in enumerate(values):
            t.history(SampleAppended(SeriesId(n), Sample(10 * (i + 1), value)))
    t.settle()
    return t


def test_decide_changes_nothing() -> None:
    t = _busy()
    seen = _seen(t.check)
    scratchpad = t.check.scratchpad()
    decided = []
    for i, (n, value) in enumerate([(1, 1.0), (1, 1.0), (2, 0.0), (3, 0.0), (4, 1.0), (2, 0.0)]):
        decided += scratchpad.decide(SeriesId(n), Sample(100 + i, value))
    scratchpad.define(SeriesId(5), _labels(5))
    decided += scratchpad.decide(SeriesId(5), Sample(200, 1.0))
    assert decided  # the scratchpad did decide: PENDING fired, a resolve, new series
    assert _seen(t.check) == seen


def test_nothing_is_decided_for_a_nan_or_a_series_the_check_does_not_track() -> None:
    t = _busy()
    scratchpad = t.check.scratchpad()
    assert scratchpad.decide(SeriesId(1), Sample(100, NAN)) == []
    assert scratchpad.decide(SeriesId(9), Sample(100, 1.0)) == []  # never defined
    scratchpad.define(SeriesId(5), _labels(5, observed=False))
    assert scratchpad.decide(SeriesId(5), Sample(100, 1.0)) == []  # not observed


def test_decisions_come_in_order_phase_change_then_alert_change() -> None:
    t = Twins()
    t.history(SeriesDefined(SeriesId(1), _labels(1)))
    t.settle()
    [change, alert] = t.check.scratchpad().decide(SeriesId(1), Sample(10, 1.0))
    assert isinstance(change, SeriesPhaseChanged)
    assert isinstance(alert, AlertChanged)


# --- undo ---------------------------------------------------------------------


def test_undo_takes_back_one_unit() -> None:
    t = _busy()  # series 2 FIRING, waiting two samples to resolve
    scratchpad = t.check.scratchpad()
    a, b = (SeriesId(1), Sample(100, 1.0)), (SeriesId(2), Sample(100, 0.0))
    assert scratchpad.decide(*a) == t.twin_decides(SampleAppended(*a))
    assert scratchpad.decide(*b) != []  # RESOLVING_ENTERED, which the log then refuses
    scratchpad.undo()
    # c: series 2 is FIRING again in the batch, so staying above decides
    # nothing; had b stayed, it would cancel a resolving window.
    c = (SeriesId(2), Sample(101, 1.0))
    assert scratchpad.decide(*c) == t.twin_decides(SampleAppended(*c)) == []
    d = (SeriesId(2), Sample(102, 0.0))
    assert scratchpad.decide(*d) == t.twin_decides(SampleAppended(*d)) != []


def test_undo_takes_back_a_definition_with_its_sample_and_its_firing_count() -> None:
    t = Twins()  # no wait: a sample above fires at once
    t.history(SeriesDefined(SeriesId(1), _labels(1)))  # group y, OK
    t.settle()
    scratchpad = t.check.scratchpad()
    scratchpad.define(SeriesId(5), _labels(5))  # group y
    [_, alert] = scratchpad.decide(SeriesId(5), Sample(10, 1.0))
    assert isinstance(alert, AlertChanged)  # first in: the group's alert fires
    scratchpad.undo()
    # Series 5 is not tracked any more,
    assert scratchpad.decide(SeriesId(5), Sample(11, 1.0)) == []
    # and group y has no firing series again: series 1 firing is the first in.
    one = (SeriesId(1), Sample(12, 1.0))
    decided = scratchpad.decide(*one)
    assert decided == t.twin_decides(SampleAppended(*one))
    assert isinstance(decided[-1], AlertChanged)


def test_undo_restores_what_an_earlier_unit_of_the_batch_wrote() -> None:
    # The undone unit overwrote the scratchpad's own entries, not the check's: undo
    # must put back the earlier unit's values, not fall back to the check's.
    t = Twins(debounce=Samples(3))
    t.history(SeriesDefined(SeriesId(1), _labels(1)))
    t.settle()
    scratchpad = t.check.scratchpad()
    first = (SeriesId(1), Sample(10, 1.0))
    assert scratchpad.decide(*first) == t.twin_decides(SampleAppended(*first))  # PENDING (10, 1)
    scratchpad.decide(SeriesId(1), Sample(20, 1.0))  # PENDING (10, 2), which the log refuses
    scratchpad.undo()
    # Back at (10, 1), so t=30 is the second sample: no decision. From the
    # check's OK it would enter PENDING instead.
    third = (SeriesId(1), Sample(30, 1.0))
    assert scratchpad.decide(*third) == t.twin_decides(SampleAppended(*third)) == []


def test_undo_restores_a_firing_count_an_earlier_unit_of_the_batch_wrote() -> None:
    t = Twins()  # no wait: a sample above fires at once
    for n in (2, 4):  # both in group x
        t.history(SeriesDefined(SeriesId(n), _labels(n)))
    t.settle()
    scratchpad = t.check.scratchpad()
    first = (SeriesId(2), Sample(10, 1.0))
    assert len(scratchpad.decide(*first)) == 2  # FIRED, and group x's alert: count 1
    t.twin_decides(SampleAppended(*first))
    scratchpad.decide(SeriesId(4), Sample(10, 1.0))  # FIRED, count 2, which the log refuses
    scratchpad.undo()
    # Back at a count of 1, so series 2 resolving is the last one out and
    # closes the alert. From the check's count of 0 it would not.
    resolve = (SeriesId(2), Sample(20, 0.0))
    decided = scratchpad.decide(*resolve)
    assert decided == t.twin_decides(SampleAppended(*resolve))
    assert isinstance(decided[-1], AlertChanged)


def test_undo_with_nothing_to_take_back_is_refused() -> None:
    t = _busy()
    scratchpad = t.check.scratchpad()
    with pytest.raises(RuntimeError):
        scratchpad.undo()  # nothing decided yet
    scratchpad.decide(SeriesId(1), Sample(100, 1.0))
    scratchpad.undo()
    with pytest.raises(RuntimeError):
        scratchpad.undo()  # one unit only


# --- A new scratchpad starts from the check ------------------------------------


def test_a_scratchpad_after_a_restore_starts_from_what_was_restored() -> None:
    # Also on a check that made a scratchpad before: restore replaces its state.
    t = _busy()
    restored = _check(debounce=t.check.debounce, resolve_debounce=t.check.resolve_debounce)
    restored.scratchpad()
    restored.restore(t.check.snapshot(), {SeriesId(n): _labels(n) for n in (1, 2, 3, 4)})
    scratchpad = restored.scratchpad()
    decided = []
    for i, (n, value) in enumerate([(1, 1.0), (2, 0.0), (2, 0.0), (3, 0.0), (4, 1.0)]):
        unit = (SeriesId(n), Sample(100 + i, value))
        decided.append(scratchpad.decide(*unit))
        assert decided[-1] == t.twin_decides(SampleAppended(*unit))
    assert any(decided)


def test_a_scratchpad_reads_the_check_as_it_is_now() -> None:
    # Not as it was when the scratchpad was made: a copy would cost every tracked
    # series. Series 2 and 4 share a group, so its firing count is read too.
    t = Twins()  # no wait: a sample above fires at once
    scratchpad = t.check.scratchpad()
    for n in (2, 4):
        t.history(SeriesDefined(SeriesId(n), _labels(n)))
    t.history(SampleAppended(SeriesId(2), Sample(10, 1.0)))
    t.settle()
    second = (SeriesId(4), Sample(20, 1.0))
    decided = scratchpad.decide(*second)
    assert decided == t.twin_decides(SampleAppended(*second))
    assert [type(d) for d in decided] == [SeriesPhaseChanged]  # the alert fires already
    resolved = (SeriesId(2), Sample(20, 0.0))
    decided = scratchpad.decide(*resolved)
    assert decided == t.twin_decides(SampleAppended(*resolved))
    assert [type(d) for d in decided] == [SeriesPhaseChanged]  # series 4 still fires


def test_a_second_scratchpad_starts_from_the_check() -> None:
    t = _busy()
    first = t.check.scratchpad()
    first.define(SeriesId(5), _labels(5))
    for i in range(5):
        for n in (1, 2, 3, 4, 5):
            first.decide(SeriesId(n), Sample(100 + i, 1.0 if n % 2 else 0.0))
    # Discarded: the next scratchpad decides as the twin, which never saw it.
    second = t.check.scratchpad()
    for i, (n, value) in enumerate([(1, 1.0), (1, 1.0), (2, 0.0), (3, 0.0), (4, 1.0)]):
        sample = Sample(200 + i, value)
        assert second.decide(SeriesId(n), sample) == t.twin_decides(
            SampleAppended(SeriesId(n), sample)
        )
    assert second.decide(SeriesId(5), Sample(300, 1.0)) == []  # 5 was only the first's
