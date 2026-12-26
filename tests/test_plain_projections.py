"""What a plain projection is fed while others come, go and raise: one that is no `Observer`
gets every fact, one that is gets the facts of its series, and one that raised gets nothing.

A check `hot` fires on the first sample here, and its alert is then reported delivered: so
each projection is due a `SeriesDefined`, a `SampleAppended` and a `Delivered`, the last two
of which reach it over different lists of the store.
"""

from typing import override

import pytest

from gregoreo.facts.domain import (
    Delivered,
    DomainEvent,
    Labels,
    Projection,
    Recorded,
    SampleAppended,
    SeriesDefined,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from tests.explain_store import Receipts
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


def _opened(*projections: Projection) -> TimeSeriesStore:
    checks = [Check("hot", CPU, threshold=0.9)]
    return open_test_store(MemoryMedium(), [*projections, *checks], None, lambda: 1_234)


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
