"""What the store says of its own state (`status_view`), which the port passes on to a client:
the open problems, the alerts each quarantined identity holds, the notifications that wait
and the LSN of the oldest.

How a gateway shows it is tests/test_gateway_status.py's.
"""

from collections.abc import Iterable, Sequence
from types import MappingProxyType
from typing import override

import pytest

from gregoreo.facts.domain import (
    Projection,
)
from gregoreo.facts.domain.checks import Check, Notification
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.problems import StatusView
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from tests.delivering import delivering

POISON = 666.0
# 2026-12-11T14:02:11Z, in wall ms.
AT = 1_796_997_731_000
LATENCY = {"__name__": "latency", "job": "api"}


class BuggyCheck(Check):
    """Fires above 0.9; raises on POISON."""

    def __init__(self, name: str = "high_latency") -> None:
        super().__init__(name, {"job": "api"}, threshold=0.9, independent_by=["instance"])

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("float division by zero")
        return super().evaluate(current, sample)


class Receiver:
    def __init__(self) -> None:
        self.down = False
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        if self.down:
            raise RuntimeError("receiver is down")
        self.sent.append(notification)
        return ()


def _store(
    medium: MemoryMedium, checks: Iterable[Projection], receiver: Receiver
) -> TimeSeriesStore:
    return delivering(open_memory_store(medium, checks, lambda: AT), receiver, lambda: AT)


def _sample(instance: str, timestamp: int, value: float) -> tuple[dict[str, str], int, float]:
    return ({**LATENCY, "instance": instance}, timestamp, value)


def test_an_empty_store_s_view() -> None:
    # What the port tells a client, and no more: where the log stands is not in it.
    view = _store(MemoryMedium(), [], Receiver()).status_view()
    assert view == StatusView((), MappingProxyType({}), Owed.Summary(0, 0))


def test_the_view_counts_quarantined_alerts_and_what_is_owed() -> None:
    receiver, check = Receiver(), BuggyCheck()
    store = _store(MemoryMedium(), [check], receiver)
    store.append_batch([_sample("a", 1, 1.0), _sample("b", 1, 1.0), _sample("c", 1, 0.1)])
    receiver.down = True
    result = store.append_batch([_sample("c", 2, 1.0)])  # fires, not delivered
    [owed] = result.lsns
    assert owed is not None
    store.append_batch([_sample("a", 3, POISON)])
    view = store.status_view()
    assert [p.kind for p in view.problems] == ["delivery_failed", "check_quarantined"]
    # a, b and c: a and b delivered, c owed; all three quarantined.
    assert dict(view.quarantined_alerts) == {check.identity: 3}
    assert view.owed == Owed.Summary(1, owed)
    with pytest.raises(TypeError):
        view.quarantined_alerts[check.identity] = 0  # type: ignore[index]  # read-only at run time too
