"""`ShardView.oldest_owed`: which notification has been owed the longest, and the alert it
is about.

The oldest is the first one decided of those still owed. Its episode is named by the LSN that
opened it, which with the check and the group is the address of the alert's page. A removed
check's closing is about every group, and a decision that the audit has no episode of is about
none it knows: neither has an opening. tests/test_shard_view_machine.py compares the answer
with `Owed` at each step of random histories.
"""

import sys
import tracemalloc
from collections.abc import Callable

import pytest

from gregoreo.facts.domain import DeliveryFailed, Labels
from gregoreo.facts.domain.audit import AuditEntry, DeliveryFailedEntry
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import (
    DB,
    DOWN,
    WEB,
    config,
    delivered,
    delivery,
    firing,
    fold,
    leader,
    quarantined,
    removed,
    resolved,
)

TWO = (config(1, "cpu@v1"), firing(2), firing(3, group=DB))


@pytest.mark.parametrize(
    "entries",
    [
        (),
        (config(1, "cpu@v1"),),
        (config(1, "cpu@v1"), firing(2), delivered(3, delivery(2))),
        # Superseded: the alert stays open, and nobody will be told of it.
        (config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=2)),
    ],
    ids=["an empty audit", "nothing decided", "all delivered", "superseded by a quarantine"],
)
def test_nothing_owed_has_no_oldest(entries: tuple[AuditEntry, ...]) -> None:
    view = fold(*entries)
    assert view.owed() == 0
    assert view.oldest_owed() is None


def test_the_oldest_is_the_first_decided_with_its_episode_s_opening() -> None:
    view = fold(*TWO)
    assert view.owed() == 2
    assert view.oldest_owed() == (NotificationName("cpu", "v1", WEB, 2), 2)


def test_once_the_oldest_went_out_the_next_one_is_the_oldest() -> None:
    view = fold(*TWO, delivered(4, delivery(2)))
    assert view.oldest_owed() == (NotificationName("cpu", "v1", DB, 3), 3)


def test_a_newer_one_that_went_out_leaves_the_oldest() -> None:
    view = fold(*TWO, delivered(4, delivery(3, group=DB)))
    assert view.owed() == 1
    assert view.oldest_owed() == (NotificationName("cpu", "v1", WEB, 2), 2)


def test_a_closing_owed_names_the_episode_it_closed() -> None:
    view = fold(config(1, "cpu@v1"), firing(2), delivered(3, delivery(2)), resolved(4))
    assert view.open_alerts() == []
    assert view.owed() == 1
    assert view.oldest_owed() == (NotificationName("cpu", "v1", WEB, 4), 2)


def test_a_removed_check_s_closing_has_no_episode() -> None:
    view = fold(config(1, "cpu@v1"), firing(2), config(3), removed(3))
    assert view.oldest_owed() == (NotificationName("cpu", "v1", None, 3), None)


def test_a_decision_with_no_episode_in_the_audit_has_none() -> None:
    view = fold(config(1, "cpu@v1"), resolved(2))
    assert view.oldest_owed() == (NotificationName("cpu", "v1", WEB, 2), None)


def test_an_alert_announced_by_another_version_has_the_opening_of_its_episode() -> None:
    # The alert never stopped firing, so its page is still the one the first version opened.
    view = fold(
        config(1, "cpu@v1"),
        firing(2),
        config(3, "cpu@v2"),
        removed(3),
        firing(3, version="v2", cause=Cause.CONFIG),
        delivered(4, delivery(3, group=None, state=Alert.State.OK)),
    )
    assert view.oldest_owed() == (NotificationName("cpu", "v2", WEB, 3), 2)


@pytest.mark.parametrize(
    "problem",
    [
        # It failed after the alert was decided, which is still to be told.
        quarantined(4, failed_lsn=3),
        DeliveryFailedEntry(3, DeliveryFailed("cpu", "v1", WEB, 2, DOWN, 30)),
    ],
    ids=["a later quarantine", "a delivery that failed"],
)
def test_a_problem_leaves_what_was_owed_before_it(problem: AuditEntry) -> None:
    view = fold(config(1, "cpu@v1"), firing(2), problem)
    assert len(view.problems()) == 1
    assert view.oldest_owed() == (NotificationName("cpu", "v1", WEB, 2), 2)


# Cost.


def _owing(count: int) -> ShardView:
    """A view with `count` alerts owed, each with an episode of its own."""
    hosts = (Labels.of({"instance": f"h{i}"}) for i in range(count))
    alerts = [firing(lsn, group=host) for lsn, host in enumerate(hosts, start=2)]
    return fold(config(1, "cpu@v1"), *alerts)


def _long(count: int) -> ShardView:
    """A view with one alert owed, whose episode holds `count` facts more."""
    changes = [leader(lsn) for lsn in range(3, 3 + count)]
    return fold(config(1, "cpu@v1"), firing(2), *changes)


def _instructions(call: Callable[[], object]) -> int:
    """The bytecode instructions the interpreter takes in `call`."""
    monitoring, count = sys.monitoring, 0

    def one_more(*_: object) -> None:
        nonlocal count
        count += 1

    tool, instruction = monitoring.PROFILER_ID, monitoring.events.INSTRUCTION
    monitoring.use_tool_id(tool, "the steps of a call")
    try:
        monitoring.register_callback(tool, instruction, one_more)
        monitoring.set_events(tool, instruction)
        call()
    finally:
        monitoring.free_tool_id(tool)
    return count


def _peak(call: Callable[[], object]) -> int:
    """The most bytes `call` holds at once."""
    tracemalloc.start()
    try:
        call()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("of", [_owing, _long], ids=["owed", "facts of the episode"])
def test_asking_for_the_oldest_costs_the_same_at_any_number(of: Callable[[int], ShardView]) -> None:
    # The board asks at each render. The instructions tell a walk in Python, over what is owed
    # or over the episodes, and the bytes a copy made in C (`list(...)`), which takes none.
    few, many = of(10), of(1_000)
    assert 0 < _instructions(many.oldest_owed) <= 1.5 * _instructions(few.oldest_owed)
    assert _peak(many.oldest_owed) <= _peak(few.oldest_owed) + 1_024
