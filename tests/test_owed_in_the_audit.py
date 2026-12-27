"""What `ingest` owes is what the audit says is owed: the cases with a story of their own.

`ingest` keeps what it owes in `Owed`, from the facts of the WAL. `query` and `deliver` fold
the same `Owed` from the audit. tests/test_owed_in_the_audit_machine.py holds the two equal
over random histories, and tests/test_owed_in_the_audit_crashes.py after every crash. Here
are three cases that could part them: a check that replays otherwise, a definition that one
start leaves and the next audits with another config, and a delivery cut in two. None does: a
definition announces nothing, so every alert owed is a decision that the log or a drop has.
The fourth case does part them, the only one known: a check that replays a drop otherwise.
"""

from contextlib import suppress
from typing import override

import pytest

from gregoreo.facts.domain import (
    CheckDefined,
    DomainEvent,
    Labels,
    Receipt,
    Recorded,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import CheckDefinedEntry, DeliveredEntry, OperatorDropEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from tests.owed_tools import decided_in_audit, entries_of, handed_on, in_audit, in_store, view_of
from tests.stores import copied, holds, memory_events
from tests.test_decision_mismatch import Numb77, double, hot
from tests.test_reported_deliveries import host, opened, owing, sent


def test_a_check_that_replays_otherwise_owes_the_same_to_both() -> None:
    # What it decided is in the log, with its sample, so a replay that decides otherwise is
    # found. The check is out from that sample on, for the store and by the fact in the audit,
    # so neither owes what it decided there.
    medium = MemoryMedium()
    with opened(medium, [hot()]) as store:
        at = store.append(host("a"), 1, 77.0)
        assert at is not None
        fired = [NotificationName("hot", hot().version, Labels.of({"host": "a"}), at)]
        assert in_store(store) == in_audit(copied(medium)) == fired
    for _ in range(2):  # a start changes nothing of it, however many there are
        with opened(medium := medium.crash(), [double(Numb77)]) as store:
            assert [q.lsn for q in store.quarantined] == [at]
            assert in_store(store) == in_audit(copied(medium)) == []


class NumbAtDrops(Check):
    """hot's definition; it says of a drop that it closed nothing."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        super().apply(entry)
        if isinstance(entry.event, SeriesDropped):
            self.drain()
            self.decided()


@pytest.mark.parametrize(
    ("live", "replayed"), [(Check, NumbAtDrops), (NumbAtDrops, Check)], ids=["lost", "made up"]
)
def test_a_check_that_replays_a_drop_otherwise_parts_the_two(
    live: type[Check], replayed: type[Check]
) -> None:
    """What docs/gotchas.md says of this case ("What `ingest` owes is not always what its audit
    says"), so that a change of it is seen. The closing of a drop is derived and not recorded, so
    nothing finds the check out: the store owes what it replayed, the audit what ran live."""
    medium = MemoryMedium()
    with opened(medium, [double(live)]) as store:
        fired = store.append(host("a"), 1, 99.0)
        assert fired is not None
        assert store.report_delivered([sent(n) for n in in_store(store)]) == []
        store.drop_series({"host": "a"}, "gone")
        [dropped] = [e.lsn for e in entries_of(copied(medium)) if isinstance(e, OperatorDropEntry)]
        closing = NotificationName("hot", hot().version, Labels.of({"host": "a"}), dropped)
        owed: dict[type[Check], list[NotificationName]] = {Check: [closing], NumbAtDrops: []}
        assert in_store(store) == in_audit(copied(medium)) == owed[live]
    for _ in range(2):
        with opened(medium := medium.crash(), [double(replayed)]) as store:
            assert (in_store(store), in_audit(copied(medium))) == (owed[replayed], owed[live])
            assert store.quarantined == ()
            assert handed_on(copied(medium)) == owed[live]


@pytest.mark.parametrize("meanwhile", [0.7, None], ids=["redefined", "removed"])
def test_a_definition_audited_by_a_start_with_another_config_announces_to_neither(
    meanwhile: float | None,
) -> None:
    # No check raises. The first start is cut before it audits the definition of `b`, and the
    # second, whose config has another `b` or none, once it did and before its own fact. The
    # third has the first one's again. What a definition decides comes from it, never from the
    # config of the start that audits it: nothing here, as nothing was in force before it.
    def _checks(threshold: float | None) -> list[Check]:
        if threshold is None:
            return []
        return [Check("b", {"__name__": "cpu"}, threshold, independent_by=["host"])]

    def _definitions(medium: MemoryMedium) -> tuple[int, int]:
        """How many there are in the log, and in the audit."""
        return (
            sum(holds(recorded, CheckDefined) for recorded in memory_events(copied(medium))),
            sum(isinstance(entry, CheckDefinedEntry) for entry in entries_of(copied(medium))),
        )

    def _cut(medium: MemoryMedium, threshold: float | None, at: tuple[int, int]) -> MemoryMedium:
        """After a start cut at its first write that leaves so many."""
        for write in range(1, 20):
            cut = copied(medium)
            cut.fail_after(write)
            with suppress(SimulatedCrash):
                opened(cut, _checks(threshold)).close()
            if not cut.failure_pending and _definitions(cut := cut.crash()) == at:
                return cut
        raise LookupError(f"no cut leaves {at} definitions in the log and in the audit")

    medium = MemoryMedium()
    with opened(medium, []) as store:
        store.append_batch([(host("a"), 1, 1.0), (host("b"), 1, 0.1)])
    medium = _cut(medium.crash(), 0.5, (1, 0))
    medium = _cut(medium, meanwhile, (1, 1))
    opened(medium, _checks(0.5)).close()
    [check] = _checks(0.5)
    with opened(medium := medium.crash(), _checks(0.5)) as store:  # and so at every start
        assert in_store(store) == in_audit(copied(medium)) == []
        [entry] = entries_of(copied(medium))
        assert isinstance(entry, CheckDefinedEntry)
        assert entry.defined.identity == check.identity
        # The next sample opens the alert, in the log with it and in the audit.
        at = store.append(host("a"), 2, 1.0)
        assert at is not None
        told = NotificationName("b", check.version, Labels.of({"host": "a"}), at)
        assert in_store(store) == in_audit(copied(medium)) == [told]
        assert decided_in_audit(copied(medium)) == [told]
        of_it = [e.event for e in memory_events(copied(medium)) if e.cause == at]
        assert [type(event) for event in of_it] == [SeriesPhaseChanged, AlertChanged]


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
