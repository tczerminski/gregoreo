"""What a store owes of a quarantined check, and what a reader of its audit makes of it.

`ingest` drops what a check decided from its failed LSN on, live and on replay. A reader
of the audit sees those decisions, and then the quarantine. If it did not drop the same
ones, `deliver` would tell somebody of an alert that `ingest` no longer owes, at every start.

Real stores over a real log, with nobody to report a delivery, so that nothing leaves by
being delivered. The audit is the store's own, folded by `audited`.
"""

from collections.abc import Callable

import pytest

from gregoreo.facts.domain import CheckQuarantined
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from tests.stores import log_of
from tests.test_decision_mismatch import (
    CPU,
    Liar,
    Numb77,
    double,
    host,
    hot,
    logged_events,
    open_checked,
)
from tests.test_quarantine import Flaky


def _owes(store: TimeSeriesStore) -> list[NotificationName]:
    """The names of what `store` owes, which are those its audit says are owed."""
    of_the_audit = Owed[AuditedNotification]()
    for entry in store.audit():
        audited(of_the_audit, entry, lambda told: told)
    names = [NotificationName.of(notification) for notification in store.owed]
    assert [name for name, _ in of_the_audit] == names
    return names


def test_a_check_quarantined_live_for_a_mismatch_owes_nothing_from_there_on() -> None:
    # The decisions recorded at the mismatch's own sample are in the audit, as they are
    # what ran; the store owes none of them. So the failed LSN itself is included.
    m = MemoryMedium()
    liar = Liar("liar", CPU, 50.0)
    with open_checked(m, [liar, hot()]) as store:
        [a1] = store.append_batch([(host("a"), 1, 99.0)]).lsns
        assert [(q.lsn, q.error.type) for q in store.quarantined] == [(a1, "DecisionMismatch")]
        told = [e for e in store.audit() if isinstance(e, AuditedNotification.__value__)]
        assert sorted((e.check, e.lsn) for e in told) == [("hot", a1), ("liar", a1)]
        live = _owes(store)
        assert [(name.check, name.lsn) for name in live] == [("hot", a1)]
    for _ in range(2):
        m = m.crash()
        with open_checked(m, [Liar("liar", CPU, 50.0), hot()]) as store:
            assert _owes(store) == live


def test_a_check_quarantined_on_replay_for_a_mismatch_owes_what_came_before_it() -> None:
    m = MemoryMedium()
    with open_checked(m, [hot()]) as store:
        lsns = [
            store.append_batch([(host("a"), t, value)]).lsns[0]
            for t, value in enumerate([99.0, 10.0, 77.0, 10.0], start=1)
        ]
        assert [name.lsn for name in _owes(store)] == lsns
    for _ in range(2):
        m = m.crash()
        with open_checked(m, [double(Numb77)]) as store:
            assert [q.lsn for q in store.quarantined] == [lsns[2]]
            assert [name.lsn for name in _owes(store)] == lsns[:2]


# The size of a segment: one that never fills, or one that makes the log roll once in the
# store's first life. Then a restart is from a snapshot, and still reads the first samples,
# so that the check can fail at them again.
_NEVER_FILLS = 1 << 20


def _run(
    m: MemoryMedium,
    checks: list[Check],
    then: Callable[[TimeSeriesStore], object] = lambda _: None,
    *,
    segment_size: int,
    failing: bool = False,
) -> tuple[list[int], list[NotificationName]]:
    """One life of a store: the failed LSNs in force at its end, and what it owes.
    `failing`: Flaky's environment is bad at the start."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Flaky, "bad", failing)
        with open_checked(m, checks, segment_size=segment_size) as store:
            then(store)
            segments = 1 if segment_size == _NEVER_FILLS else 2
            assert len(log_of(store).segments()) == segments
            return [q.lsn for q in store.quarantined], _owes(store)


@pytest.mark.parametrize("segment_size", [_NEVER_FILLS, 620], ids=["unrolled", "rolled"])
def test_a_check_failing_earlier_on_replay_owes_less_from_then_on(
    monkeypatch: pytest.MonkeyPatch, segment_size: int
) -> None:
    def fires_resolves_and_raises(store: TimeSeriesStore) -> None:
        store.append(CPU, 1, 0.95)
        store.append(CPU, 2, 0.5)
        monkeypatch.setattr(Flaky, "bad", True)
        store.append(CPU, 3, 1.0)

    m = MemoryMedium()
    [failed], owed = _run(m, [Flaky()], fires_resolves_and_raises, segment_size=segment_size)
    fired, resolved = [name.lsn for name in owed]  # both below the failed LSN: still owed
    assert fired < resolved < failed
    # Once the log rolled, no replay runs the check over those samples again: it was out when
    # the newest snapshot was taken, and stays out. So it cannot fail earlier.
    left = ([fired], []) if segment_size == _NEVER_FILLS else ([failed], owed)
    for failing in (True, False):
        m = m.crash()
        assert _run(m, [Flaky()], segment_size=segment_size, failing=failing) == left


@pytest.mark.parametrize("segment_size", [_NEVER_FILLS, 64], ids=["unrolled", "rolled"])
def test_a_closing_stays_owed_when_the_check_comes_back(
    segment_size: int,
) -> None:
    # The check comes back after its removal, where it would raise at the old samples. It is
    # given none of them, so it is not quarantined. The receiver may hold the alert, so it must
    # be told.
    m = MemoryMedium()
    _, [alert] = _run(
        m, [Flaky()], lambda store: store.append(CPU, 1, 0.95), segment_size=segment_size
    )
    assert alert.group is not None
    m = m.crash()
    _, [closing] = _run(m, [], segment_size=segment_size)
    assert (closing.group, closing.check) == (None, "flaky")
    for failing in (True, False):
        m = m.crash()
        assert _run(m, [Flaky()], segment_size=segment_size, failing=failing) == (
            [],
            [closing],
        )
    assert not [e for e in logged_events(m) if isinstance(e.event, CheckQuarantined)]
