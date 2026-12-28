"""What a plain projection is fed while others come, go and raise: one that is no `Observer`
gets every fact, one that is gets the facts of its series, and one that raised gets nothing.

A check `hot` fires on the first sample here, and its alert is then reported delivered: so
each projection is due a `SeriesDefined`, a `SampleAppended` and a `Delivered`, the last two
of which reach it over different lists of the store.
"""

from collections.abc import Callable
from typing import override

import pytest

from gregoreo.facts.domain import (
    Delivered,
    DomainEvent,
    Labels,
    Projection,
    Recorded,
    RetentionForced,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import RetentionEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests.explain_store import Receipts
from tests.medium_tools import files
from tests.stores import open_test_store

CPU = {"__name__": "cpu"}
POISON = 666.0
OF_A_SAMPLE = ["SeriesDefined", "SampleAppended", "Delivered"]


class Plain:
    """Notes the facts of a sample and its delivery that it is fed, as (its name, the kind)."""

    def __init__(self, name: str, fed: list[tuple[str, str]]) -> None:
        self.name, self.fed = name, fed

    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SeriesDefined | SampleAppended | Delivered):
            self.fed.append((self.name, type(entry.event).__name__))


class Raising(Plain):
    """Raises on a sample of `POISON`, once it has noted it."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        super().apply(entry)
        if isinstance(entry.event, SampleAppended) and entry.event.sample.value == POISON:
            raise KeyError(self.name)


class Observing(Plain):
    """An `Observer`: it is fed the facts of its series alone."""

    def observes(self, labels: Labels) -> bool:
        return labels == Labels.of(CPU)


class EqualToAll(Plain):
    @override
    def __eq__(self, other: object) -> bool:
        return True

    @override
    def __hash__(self) -> int:
        return 0


class EqualAndRaising(EqualToAll, Raising):
    pass


def _opened(
    *projections: Projection, medium: MemoryMedium | None = None, segment_size: int = 1 << 20
) -> TimeSeriesStore:
    return open_test_store(
        medium or MemoryMedium(),
        [*projections, Check("hot", CPU, threshold=0.9)],
        None,
        lambda: 1_234,
        segment_size=segment_size,
    )


def _delivered(store: TimeSeriesStore) -> None:
    """The one alert that is owed is told, and `ingest` hears of it."""
    [alert] = store.owed
    told = ReportedDelivery(NotificationName.of(alert), 1_234, tuple(Receipts().notify(alert)))
    assert store.report_delivered([told]) == []
    assert store.owed == ()


def test_one_that_raised_on_a_sample_is_not_fed_its_delivery() -> None:
    fed: list[tuple[str, str]] = []
    raising = Raising("raising", fed)
    store = _opened(raising)
    store.append(CPU, 1, POISON)
    assert [q.projection for q in store.quarantined] == [raising]
    _delivered(store)
    assert fed == [("raising", kind) for kind in OF_A_SAMPLE[:2]]


@pytest.mark.parametrize("kind", [SeriesDefined, SampleAppended, SeriesDropped])
def test_a_fact_goes_to_the_checks_before_the_plain_projections(kind: type[DomainEvent]) -> None:
    """Both raise at it, and what is out is listed in the order it went."""

    class IllPlain(Plain):
        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            if isinstance(entry.event, kind):
                raise KeyError(self.name)

    class IllCheck(Check):
        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            super().apply(entry)
            if isinstance(entry.event, kind):
                raise KeyError(self.name)

    plain, check = IllPlain("plain", []), IllCheck("hot", CPU, 0.9)
    with open_test_store(MemoryMedium(), [plain, check], None, lambda: 1_234) as store:
        store.append(CPU, 1, 1.0)
        store.drop_series(CPU, "gone")
        [first, second] = store.quarantined
        assert isinstance(first.projection, IllCheck)
        assert second.projection is plain
        assert first.lsn == second.lsn


def test_a_deletion_goes_to_each_plain_projection_and_to_no_check() -> None:
    """To an `Observer` too, as it is about no series. And one that raises at it is taken out
    while the others are still to be told, and keeps it from none."""
    fed: list[tuple[str, int]] = []

    def told(name: str, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, RetentionForced):
            fed.append((name, entry.lsn))
            if name == "raising":
                raise KeyError(name)

    class Told(Plain):
        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            told(self.name, entry)

    class ToldObserver(Told, Observing):
        pass

    class ToldCheck(Check):
        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            super().apply(entry)
            told(self.name, entry)

    raising = Told("raising", [])
    projections = [Told("a", []), raising, ToldObserver("b", []), Told("c", [])]
    now = 1_000
    with open_test_store(
        MemoryMedium(),
        [*projections, ToldCheck("hot", CPU, 0.9)],
        None,
        lambda: now,
        segment_size=1,
        retention=Retention(500),
    ) as store:
        for now in (1_000, 2_000, 3_000):  # each rolls, and deletes what is older than 500
            store.append(CPU, now, 1.0)
        [out] = store.quarantined
        first, *later = [entry.lsn for entry in store.audit() if isinstance(entry, RetentionEntry)]
        assert (out.projection, out.lsn) == (raising, first)
        assert later
        assert fed == [
            *((name, first) for name in ("a", "raising", "b", "c")),
            *((name, lsn) for lsn in later for name in ("a", "b", "c")),
        ]


def test_one_equal_to_one_that_raised_is_still_fed() -> None:
    """Projections are told apart as objects, whatever their `__eq__` says."""
    fed: list[tuple[str, str]] = []
    raising, sound = EqualAndRaising("raising", fed), EqualToAll("sound", fed)
    store = _opened(sound, raising)
    store.append(CPU, 1, POISON)
    [quarantine] = store.quarantined
    assert quarantine.projection is raising
    _delivered(store)
    assert [kind for name, kind in fed if name == "sound"] == OF_A_SAMPLE


@pytest.mark.parametrize(("kind", "due"), [(Plain, OF_A_SAMPLE), (Observing, OF_A_SAMPLE[:2])])
def test_a_subscribed_one_is_fed_a_delivery_unless_it_observes_series(
    kind: type[Plain], due: list[str]
) -> None:
    fed: list[tuple[str, str]] = []
    store = _opened()
    store.subscribe(kind("late", fed))
    store.append(CPU, 1, 1.0)
    _delivered(store)
    assert fed == [("late", each) for each in due]


def test_one_subscribed_is_fed_after_those_that_were_there() -> None:
    fed: list[tuple[str, str]] = []
    store = _opened(Plain("a", fed))
    store.subscribe(Plain("b", fed))
    store.append(CPU, 1, 1.0)
    _delivered(store)
    assert fed == [(name, kind) for kind in OF_A_SAMPLE for name in ("a", "b")]


# --- one that is quarantined, subscribed again ------------------------------------------------


def _as_it_ran(raising: Raising, medium: MemoryMedium) -> TimeSeriesStore:
    store = _opened(raising, medium=medium)
    store.append(CPU, 1, POISON)
    return store


def _as_a_start_replayed(raising: Raising, medium: MemoryMedium) -> TimeSeriesStore:
    with _opened(medium=medium) as store:
        store.append(CPU, 1, POISON)
    return _opened(raising, medium=medium)


def _as_it_warmed_up(raising: Raising, medium: MemoryMedium) -> TimeSeriesStore:
    store = _opened(medium=medium)
    store.append(CPU, 1, POISON)
    store.subscribe(raising)
    return store


def _long_ago(raising: Raising, medium: MemoryMedium) -> TimeSeriesStore:
    """What it raised on has left the hot tail, so that it would warm up on sound samples."""
    store = _opened(raising, medium=medium, segment_size=1)
    store.append(CPU, 1, POISON)
    for timestamp in (2, 3, 4):
        store.append(CPU, timestamp, 1.0)
    return store


@pytest.mark.parametrize(
    "quarantined", [_as_it_ran, _as_a_start_replayed, _as_it_warmed_up, _long_ago]
)
def test_one_that_is_quarantined_cannot_be_subscribed_again(
    quarantined: Callable[[Raising, MemoryMedium], TimeSeriesStore],
) -> None:
    """Its state is of no sound fact any more. Nothing changes by the refusal: it is fed
    nothing, not even to warm up, and every byte of the log and the audit is as it was."""
    fed: list[tuple[str, str]] = []
    raising, medium = Raising("raising", fed), MemoryMedium()
    store = quarantined(raising, medium)
    before = [*fed], store.quarantined, store.problems(), store.owed, files(medium)
    assert [q.projection for q in store.quarantined] == [raising]
    with pytest.raises(ValueError, match="quarantined"):
        store.subscribe(raising)
    assert (fed, store.quarantined, store.problems(), store.owed, files(medium)) == before
    store.append(CPU, 5, 1.0)
    _delivered(store)
    assert fed == before[0]


def test_one_that_raises_at_a_sample_of_a_series_that_went_is_out_as_it_warms_up() -> None:
    """The log has the sample still, and the store no labels of its series to tell it by."""
    raising = Raising("raising", [])
    with _opened() as store:
        store.append(CPU, 1, POISON)
        store.drop_series(CPU, "gone")
        store.subscribe(raising)
        [out] = store.quarantined
        assert (out.projection, out.error.type, out.cause) == (raising, "KeyError", None)


def test_one_equal_to_a_quarantined_one_can_be_subscribed() -> None:
    """What is refused is the object that raised, not another that compares equal."""
    fed: list[tuple[str, str]] = []
    store = _opened(EqualAndRaising("raising", []))
    store.append(CPU, 1, POISON)
    store.subscribe(EqualToAll("late", fed))
    _delivered(store)
    assert [kind for _, kind in fed] == OF_A_SAMPLE
