"""What `ingest` owes is what the audit says is owed: the cases with a story of their own.

`ingest` keeps what it owes in `Owed`, from the facts of the WAL. `query` and `deliver` fold
the same `Owed` from the audit. tests/test_owed_in_the_audit_machine.py holds the two equal
over random histories, and tests/test_owed_in_the_audit_crashes.py after every crash. Here
are the two exceptions, each with what the two sides owe, and a delivery cut in two.
"""

import pytest

from gregoreo.facts.domain import CheckDefined, Labels, Receipt
from gregoreo.facts.domain.audit import DeliveredEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from tests.owed_tools import decided_in_audit, entries_of, handed_on, in_audit, in_store, view_of
from tests.stores import copied, holds, memory_events
from tests.test_decision_mismatch import Numb77, double, hot
from tests.test_reported_deliveries import ALICE, host, opened, owing, sent


def test_a_subscribed_check_s_decision_is_owed_live_and_is_not_in_the_audit() -> None:
    # A check given while the store runs is in no config, and the audit has only what a
    # config's checks decide. `ingest` sends its alerts all the same.
    medium = MemoryMedium()
    probe = Check("probe", {"__name__": "cpu"}, 0.5, independent_by=["host"])
    with opened(medium) as store:
        store.subscribe(probe)
        [a] = owing(store, "a")
        told = NotificationName("probe", probe.version, Labels.of({"host": "a"}), a.lsn)
        assert in_store(store) == [a, told]
        assert in_audit(copied(medium)) == decided_in_audit(copied(medium)) == [a]
        # Its delivery is in the audit, as every delivery is, and names what is not owed there.
        assert store.report_delivered([sent(told, ALICE)]) == []
        assert in_store(store) == in_audit(copied(medium)) == [a]
        assert view_of(copied(medium)).owed() == 1
        assert handed_on(copied(medium)) == [a]


@pytest.mark.parametrize("numb_first", [False, True], ids=["loses-it", "finds-it"])
def test_a_check_that_replays_otherwise_without_raising_owes_two_things(
    *, numb_first: bool
) -> None:
    # A definition announces an alert that the samples before it raised. That decision is in the
    # audit but not in the WAL, where a replay decides it anew, so nothing there can say
    # that the check now decides otherwise. The contract forbids it; no quarantine sees it.
    first, then = (hot(), double(Numb77))[:: -1 if numb_first else 1]
    medium = MemoryMedium()
    with opened(medium, []) as store:
        store.append(host("a"), 1, 77.0)
    with opened(medium := medium.crash(), [first]) as store:
        [*_, at] = [r.lsn for r in memory_events(copied(medium)) if holds(r, CheckDefined)]
        fired = [NotificationName("hot", hot().version, Labels.of({"host": "a"}), at)]
        assert in_store(store) == in_audit(copied(medium)) == ([] if numb_first else fired)
    for _ in range(2):  # a start changes nothing of it, however many there are
        with opened(medium := medium.crash(), [then]) as store:
            assert store.quarantined == ()
            assert in_store(store) == (fired if numb_first else [])
            assert in_audit(copied(medium)) == ([] if numb_first else fired)


def test_a_delivery_cut_by_a_crash_between_its_two_records_leaves_it_owed() -> None:
    # Receipts for two records. The crash comes with the second one's write to the log.
    receipts = [Receipt(f"{i:02}" + "x" * 1_022, *["y" * 1_024] * 3) for i in range(16)]
    medium = MemoryMedium()
    with opened(medium) as store:
        [a] = owing(store, "a")
    crashed = 0
    for n in range(1, 9):
        cut = copied(medium)
        with opened(cut) as store:
            cut.fail_after(n)
            try:
                store.report_delivered([sent(a, *receipts)])
            except SimulatedCrash:
                pass
            else:
                break
        with opened(cut := cut.crash()) as store:
            told = [e for e in entries_of(copied(cut)) if isinstance(e, DeliveredEntry)]
            parts = [one.last for entry in told for one in entry.delivered.deliveries]
            assert in_store(store) == in_audit(copied(cut)) == ([] if True in parts else [a])
            assert view_of(copied(cut)).owed() == len(in_store(store))
            assert handed_on(copied(cut)) == in_store(store)
            crashed += parts == [False]
    assert crashed
