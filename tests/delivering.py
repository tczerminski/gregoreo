"""Whoever delivers, in the tests: `ingest` sends nothing, so somebody else has to report.

Three ways, from the plainest. `report_all` reports all that is owed as delivered. `hand_on`
is one turn of a process that delivers: it hands a receiver what is owed, in order, until one
fails, and reports what went out and what did not. `delivering` puts such a process beside a
store for the whole of a test, one turn after each command that can decide something.

All of it goes through the two commands the port has, `report_delivered` and
`report_delivery_failed`, between two commands of the store and never within one: a store
rolls and retains before anybody can report what its last write decided.
"""

from collections.abc import Callable, Sequence
from functools import wraps
from typing import Protocol

from gregoreo.facts.domain import ErrorValue, Receipt
from gregoreo.facts.domain.checks import Notification
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.ingest.application import TimeSeriesStore


class Receiver(Protocol):
    """Whom the notifications of a test go to."""

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        """Take `notification`: a receipt for each one told, none if it was nobody. An
        `Exception` is a failure: it stays owed."""
        ...


class Unreachable(Exception):
    """A receiver could not be told."""


def report_all(
    store: TimeSeriesStore, receipts: Sequence[Receipt] = (), *, at: int = 0
) -> list[NotificationName]:
    """Reports everything `store` owes as delivered at `at`, each with `receipts`; returns
    the names, in the order they were owed in."""
    names = [NotificationName.of(notification) for notification in store.owed]
    reports = [ReportedDelivery(name, at, tuple(receipts)) for name in names]
    assert store.report_delivered(reports) == []
    return names


def hand_on(
    store: TimeSeriesStore, receiver: Receiver, clock: Callable[[], int] | None = None
) -> None:
    """One turn: `receiver` gets what is owed, in order, up to the first it fails on. What it
    took is reported first, then the failure. `clock` says when, 0 without one."""
    now = clock or (lambda: 0)
    taken: list[ReportedDelivery] = []
    failed: list[ReportedFailure] = []
    for notification in store.owed:
        name = NotificationName.of(notification)
        try:
            receipts = tuple(receiver.notify(notification))
        except Exception as error:  # noqa: BLE001 (whatever a test's receiver raises)
            failed.append(ReportedFailure(name, now(), ErrorValue.of(error)))
            break
        taken.append(ReportedDelivery(name, now(), receipts))
    assert store.report_delivered(taken) == []
    assert store.report_delivery_failed(failed) == []


def delivering(
    store: TimeSeriesStore,
    receiver: Receiver | None,
    clock: Callable[[], int] | None = None,
) -> TimeSeriesStore:
    """`store` with a process beside it that hands on to `receiver`: now, and after each
    batch that wrote a sample, drop that dropped a series, and `roll_and_retain`. With no
    receiver nobody reports.

    The commands are wrapped on the instance, so a test drives the store as if nobody was
    there. It closes `store` if the first turn does not return: no caller has it yet.
    """
    if receiver is None:
        return store
    busy = False

    def then_hand_on[**P, R](command: Callable[P, R], wrote: Callable[[R], bool]) -> Callable[P, R]:
        @wraps(command)
        def commanded(*args: P.args, **kwargs: P.kwargs) -> R:
            # A command may call another one: the turn comes after the outermost.
            nonlocal busy
            if busy:
                return command(*args, **kwargs)
            busy = True
            try:
                result = command(*args, **kwargs)
            finally:
                busy = False
            if wrote(result):
                hand_on(store, receiver, clock)
            return result

        return commanded

    try:
        hand_on(store, receiver, clock)
    except BaseException:
        store.close()
        raise
    vars(store)["append_batch"] = then_hand_on(
        store.append_batch, lambda result: any(lsn is not None for lsn in result.lsns)
    )
    vars(store)["drop_series"] = then_hand_on(store.drop_series, bool)
    vars(store)["roll_and_retain"] = then_hand_on(store.roll_and_retain, lambda _: True)
    return store


def undelivering(store: TimeSeriesStore) -> None:
    """Takes away the process `delivering` put beside `store`: from now on nobody reports,
    unless the test does."""
    for command in ("append_batch", "drop_series", "roll_and_retain"):
        vars(store).pop(command, None)
