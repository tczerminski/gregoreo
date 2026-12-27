"""Stores whose alerts were sent or not, each on disk as `query` reads it.

A builder writes the files of one case under a directory and says where they are. An alert on
its way, decided and neither delivered nor failed, is what the files hold while the receiver
has it: they are copied there. A check quarantined is one that raises when a start replays its
samples.
"""

import shutil
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import override

from gregoreo.facts.domain import Sample
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Alert, Notification
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import (
    Delivered,
    Delivery,
    Receipt,
    ReportedDelivery,
)
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.query.application.page_parts import alert_href
from gregoreo.query.domain.episodes import group_key
from tests.announcing import open_announcing_store
from tests.audit_entries import name_of, quarantined
from tests.delivering import Receiver
from tests.explain_store import TEMP, WALL, A, B, Nobody, Receipts, Switch, hot
from tests.stores import audit_writes, open_disk_store


class Copying(Receipts):
    """Tells alice, once the `at`-th notification has had the files copied to `to`: as they
    are while it is on its way, decided and neither delivered nor failed."""

    def __init__(self, data: Path, to: Path, at: int = 1) -> None:
        self.data, self.to, self.left = data, to, at

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        self.left -= 1
        if self.left == 0:
            shutil.copytree(self.data, self.to)
        return super().notify(notification)


def fire(data: Path, receiver: Receiver | Receipts, *hosts: dict[str, str]) -> None:
    with open_disk_store(data, [hot()], receiver, lambda: WALL) as store:
        for at, host in enumerate(hosts or (A,), 1):
            store.append(host, at * 1_000, 0.95)


def remove(data: Path, receiver: Receiver | Receipts) -> None:
    """A start whose config has no `hot`: it closes the alert at the receiver."""
    open_disk_store(data, [], receiver, lambda: WALL).close()


TOLD = Receipt("alice", "slack", "#ops", "ref-1")


def decisions(data: Path) -> list[AuditedNotification]:
    """The decisions the audit in `data` holds, in order."""
    kinds = TransitionEntry | CheckRemovedEntry
    return [e for write in audit_writes(data).values() for e in write if isinstance(e, kinds)]


def opening_href(data: Path) -> str:
    """The page of the first alert the audit in `data` holds."""
    opening = decisions(data)[0]
    assert isinstance(opening, TransitionEntry)
    return alert_href("hot", group_key(opening.group), opening.lsn)


# Each writes the case's files under a directory and says where they are.


def on_its_way(at: Path) -> Path:
    fire(at / "live", Copying(at / "live", at / "data"))
    return at / "data"


def failed(at: Path) -> Path:
    fire(at / "data", Switch())
    return at / "data"


def delivered(at: Path) -> Path:
    fire(at / "data", Receipts())
    return at / "data"


def to_nobody(at: Path) -> Path:
    fire(at / "data", Nobody())
    return at / "data"


def closing_on_its_way(at: Path) -> Path:
    before = on_its_way(at)
    remove(before, Copying(before, at / "after"))
    return at / "after"


def closed_by_a_definition_on_its_way(at: Path) -> Path:
    """The opening was delivered. `hot` is then defined above the last sample."""
    data = delivered(at)
    with open_disk_store(data, [hot(0.97)], Copying(data, at / "after"), lambda: WALL):
        pass
    return at / "after"


def closing_delivered(at: Path) -> Path:
    before = on_its_way(at)
    remove(before, Receipts())
    return before


def one_of_two_on_its_way(at: Path) -> Path:
    fire(at / "live", Copying(at / "live", at / "data", 2), A, B)
    return at / "data"


def resolving_on_its_way(at: Path) -> Path:
    data = at / "live"
    with open_disk_store(data, [hot()], Copying(data, at / "data", 2), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    return at / "data"


def one_of_two_of_one_lsn_failed(at: Path) -> Path:
    """A config that brings `hot` announces a's alert and b's, both at its own LSN, as the
    releases before did. The pager takes a's and is down for b's."""

    class OneThenDown(Switch):
        @override
        def notify(self, notification: Notification) -> tuple[Receipt, ...]:
            receipts = super().notify(notification)
            self.up = False
            return receipts

    data = at / "data"
    with open_announcing_store(data, [], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(B, 1_000, 0.95)
    with open_announcing_store(data, [hot()], OneThenDown(up=True), lambda: WALL):
        return data


def quarantine(data: Path) -> Path:
    """A start at which `hot` raises on its first sample: every alert it owes is superseded."""

    class Broken(Check):
        @override
        def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            raise MemoryError("out of memory")

    broken = Broken("hot", TEMP, 0.9, independent_by=["host"])
    with open_disk_store(data, [broken], Receipts(), lambda: WALL) as store:
        assert [q.projection for q in store.quarantined] == [broken]
        assert store.status_view().owed.count == 0
    return data


def superseded_by_a_quarantine(at: Path) -> Path:
    return quarantine(on_its_way(at))


def delivered_then_quarantined(at: Path) -> Path:
    # Copied before the store closes and leaves a snapshot, from which a start would
    # replay nothing.
    with open_disk_store(at / "live", [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        shutil.copytree(at / "live", at / "data")
    return quarantine(at / "data")


def resolving_superseded_by_a_quarantine(at: Path) -> Path:
    return quarantine(resolving_on_its_way(at))


def superseded_by_a_quarantine_then_closed(at: Path) -> Path:
    data = superseded_by_a_quarantine(at)
    remove(data, Receipts())
    return data


def change_version(data: Path, receiver: Receiver | Receipts) -> Path:
    """A start with another version of `hot`, in which the alert goes on, as the releases
    before wrote it."""
    with open_announcing_store(data, [hot(0.8)], receiver, lambda: WALL):
        return data


def continued_and_failed(at: Path) -> Path:
    return change_version(on_its_way(at), Switch())


def continued_and_delivered(at: Path) -> Path:
    return change_version(delivered(at), Receipts())


def delivered_then_its_change_failed(at: Path) -> Path:
    return change_version(delivered(at), Switch())


def continued_and_its_closing_owed(at: Path) -> Path:
    """The new version's alert was reported delivered, the old one's closing was not."""
    data = delivered(at)
    with open_announcing_store(data, [hot(0.8)], None, lambda: WALL) as store:
        store.deliver(decisions(data)[-1], (TOLD,))
    return data


def resolving_delivered_alone(at: Path) -> Path:
    """The later of two decisions was reported delivered, the earlier one was not."""
    with open_disk_store(at / "data", [hot()], Switch(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
        resolved = name_of(decisions(at / "data")[-1])
        assert store.report_delivered([ReportedDelivery(resolved, WALL, (TOLD,))]) == []
    return at / "data"


def two_of_one_closing(at: Path, receiver: Receiver | Receipts) -> Path:
    """a's alert and b's, neither delivered, and the one closing of both, for `receiver`."""
    data = at / "data"
    with open_disk_store(at / "live", [hot()], Switch(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(B, 2_000, 0.95)
        shutil.copytree(at / "live", data)
    remove(data, receiver)
    return data


def two_superseded_by_a_quarantine(at: Path) -> Path:
    return quarantine(failed_twice(at))


def told_in_part(at: Path, *then: Callable[[Delivery, int], AuditEntry]) -> Path:
    """The files a crash leaves between the two records of one delivery: the leading part
    says that alice was told. `then`: what the next start wrote after it, each made from that
    part and its own LSN."""
    data = on_its_way(at)
    [alert] = decisions(data)
    part = Delivery(name_of(alert), Alert.State.FIRING, WALL, (TOLD,), last=False)
    entries = [made(part, lsn) for lsn, made in enumerate((delivered_as, *then), alert.lsn + 1)]
    with DiskMedium(data) as medium:
        file = medium.open(AUDIT)
        list(file.recover())
        for entry in entries:
            for payload in write_records([entry]):
                file.append(RecordType.AUDIT, payload)
        file.close()
    return data


def delivered_as(told: Delivery, lsn: int) -> AuditEntry:
    return DeliveredEntry(lsn, Delivered((told,)))


def told_in_part_then_whole(at: Path) -> Path:
    return told_in_part(at, lambda part, lsn: delivered_as(replace(part, last=True), lsn))


def told_in_part_then_quarantined(at: Path) -> Path:
    return told_in_part(
        at, lambda part, lsn: quarantined(lsn, part.name.identity, failed_lsn=part.name.lsn)
    )


def opening_and_resolving_failed(at: Path) -> Path:
    with open_disk_store(at / "data", [hot()], Switch(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    return at / "data"


def failed_twice(at: Path) -> Path:
    """Copied before the store closes, as for a quarantine's start."""
    with open_disk_store(at / "live", [hot()], Switch(), lambda: WALL) as store:
        for time, value in ((1_000, 0.95), (2_000, 0.1), (3_000, 0.95)):
            store.append(A, time, value)
        shutil.copytree(at / "live", at / "data")
    return at / "data"
