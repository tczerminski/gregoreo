"""What is owed: the notifications decided and neither delivered nor superseded.

One rule for every process that has to know it, so that no two of them can answer
differently: `ingest` decides the notifications, `query` shows which are still to go
out, `deliver` hands them on.

A process feeds an `Owed` with the facts it sees, in the log's order: `ingest` with the
WAL's, `query` and `deliver` with the audit's, through `audited`. Of a sound log `ingest`
and `query` owe the same but in one case, which docs/gotchas.md names. So does
`deliver` at its start. While it runs it also takes out what `ingest` acknowledged, before the
audit shows it, and what `ingest` refused.

The lifecycle of one notification is drawn in gregoreo/facts/docs/owed.md.
"""

from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping
from contextlib import suppress
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import ClassVar

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.delivery import NotificationName

# An entry of the audit that is a notification.
type AuditedNotification = TransitionEntry | CheckRemovedEntry


class NotOwed(ValueError):
    """A delivery of a notification that is not owed: never decided, delivered already or
    superseded. Which of the three is not known, as `Owed` keeps nothing of the last two."""


class Owed[N]:
    """The notifications owed, by name, in the order they were decided.

    `N` is what a process keeps of a notification while it is owed: `Owed` only holds it
    and gives it back.

    The methods are named after the facts they apply: nothing is decided or sent here. A
    refusal changes nothing.
    """

    class State(Enum):
        """Where a notification stands. DELIVERED and SUPERSEDED are final."""

        OWED = "owed"
        DELIVERED = "delivered"
        SUPERSEDED = "superseded"

    class Event(Enum):
        DECIDED = "decided"
        DELIVERED = "delivered"
        SUPERSEDED = "superseded"

    # None: a name `Owed` does not hold. What has no row is refused.
    TRANSITIONS: ClassVar[Mapping[tuple[State | None, Event], State]] = MappingProxyType(
        {
            (None, Event.DECIDED): State.OWED,
            (State.OWED, Event.DELIVERED): State.DELIVERED,
            (State.OWED, Event.SUPERSEDED): State.SUPERSEDED,
        }
    )

    @dataclass(frozen=True, slots=True)
    class Summary:
        """How many notifications are owed, and the LSN of the oldest one's fact: 0 when
        none is. The count tells that 0 from the log's first fact, whose LSN is 0 too."""

        count: int
        oldest: int

    def __init__(self) -> None:
        # Only what is owed; one delivered or superseded is forgotten. Options were keeping
        # its name with its final state (a repeated delivery could then be told from one
        # of what was never owed) or this. Every notification there ever was would be
        # kept, for an answer nobody acts on: whoever delivered it is done with it either
        # way. Cost: such a name decided again is owed again, not refused. No log does
        # that, as each fact is applied once. A client that had to tell the two apart
        # would change this.
        #
        # In the order of arrival, which is the order of LSNs (`decided` refuses any
        # other), so the first is the oldest. Options were keeping them sorted by
        # `NotificationName.order` (a search per fact, for an order that only a sender
        # needs, and only among the notifications of one LSN) or this.
        #
        # An OrderedDict and not a dict, though a dict keeps the order too: a dict leaves
        # a gap where an entry was deleted, and to find its first entry walks over the
        # gaps before it. Delivering n from the oldest on, with a summary after each,
        # then takes about n²/2 steps. Cost: a linked list beside the table, 45 to 54 bytes
        # more per notification owed.
        self._owed: OrderedDict[NotificationName, N] = OrderedDict()
        # (check, version) -> its names in `_owed`, for a closing and a quarantine to find
        # what they supersede. Options were a scan of all that is owed (simpler, but a
        # start that removes many checks while delivery fails would scan it once for each)
        # or this index. Cost: each name is in two places, which only `decided` and
        # `_forget` change, and about 310 bytes for a check with one notification owed, 33
        # for each of a check with 1,000.
        self._by_identity: dict[tuple[str, str], set[NotificationName]] = {}
        self._newest = -1  # the highest LSN decided; -1 before the first

    def __len__(self) -> int:
        return len(self._owed)

    def __iter__(self) -> Iterator[tuple[NotificationName, N]]:
        """Each name owed with its notification, in the order they were decided."""
        return iter(self._owed.items())

    def get(self, name: NotificationName) -> N | None:
        """The notification called `name`, None if it is not owed."""
        return self._owed.get(name)

    def summary(self) -> Owed.Summary:
        return Owed.Summary(len(self), next(iter(self._owed)).lsn if self._owed else 0)

    def decided(self, name: NotificationName, notification: N) -> None:
        """`notification` was decided: it is owed from now on.

        A closing (no group) first supersedes all that is owed of its check in that
        version, earlier closings included: it closes every alert of the check at the
        receiver, so nothing decided before it is worth sending. "Before" is as the facts
        arrive, so also one of the closing's own LSN. No store decides both at one LSN: a
        fact that ends a version of a check decides nothing else of that version.

        ValueError for a name already owed, or for an LSN below the newest one decided.
        """
        # Both refusals before anything is superseded.
        if not self._allows(name, Owed.Event.DECIDED):
            raise ValueError(f"{name} is already owed")
        if name.lsn < self._newest:
            raise ValueError(f"{name} is below LSN {self._newest}, the newest decided")
        identity = (name.check, name.version)
        if name.group is None:
            for earlier in [*self._by_identity.get(identity, ())]:
                self._forget(earlier, Owed.Event.SUPERSEDED)
        self._newest = name.lsn
        self._owed[name] = notification
        self._by_identity.setdefault(identity, set()).add(name)

    def delivered(self, name: NotificationName) -> N:
        """The notification called `name` went out: returns it, owed no more.
        NotOwed if it was not owed."""
        return self._forget(name, Owed.Event.DELIVERED)

    def quarantined(self, check: str, version: str, failed_lsn: int) -> None:
        """`check` was quarantined in `version`: it supersedes the alerts owed of it from
        `failed_lsn` on, that LSN included. It is never refused: a check may owe nothing.

        `ingest` drops what a check decided from the LSN it failed at, as a check that
        failed there is not to be believed. The audit has those decisions all the same, if
        they were written before the quarantine. Without this rule a reader of the audit
        would owe what `ingest` does not, and `deliver` would tell it again at every start.

        A closing stays owed, whatever its LSN: the store decided it, not the check that
        failed, and a receiver that holds the alert has to hear that it is closed.

        The newest LSN decided stays too: a quarantine decides no notification.
        """
        for name in [*self._by_identity.get((check, version), ())]:
            if name.group is not None and name.lsn >= failed_lsn:
                self._forget(name, Owed.Event.SUPERSEDED)

    def _forget(self, name: NotificationName, event: Owed.Event) -> N:
        """Take `name` to the final state `event` leads to: it is held no more."""
        if not self._allows(name, event):
            raise NotOwed(f"{name} is not owed")
        identity = (name.check, name.version)
        names = self._by_identity[identity]
        names.remove(name)
        if not names:  # else every check there ever was would stay in the index
            del self._by_identity[identity]
        return self._owed.pop(name)

    def _allows(self, name: NotificationName, event: Owed.Event) -> bool:
        """Whether the table has a row for `event` where `name` stands."""
        state = Owed.State.OWED if name in self._owed else None
        return (state, event) in Owed.TRANSITIONS


def name_of(told: AuditedNotification) -> NotificationName:
    """The name of a notification as the audit has it: a removal's has no group."""
    group = told.group if isinstance(told, TransitionEntry) else None
    return NotificationName(told.check, told.version, group, told.lsn)


def audited[N](owed: Owed[N], entry: AuditEntry, of: Callable[[AuditedNotification], N]) -> None:
    """Apply one entry of the audit to `owed`; `of` makes what `owed` keeps of a notification.

    An alert's transition and a check's removal are decided, what a `Delivered` names is
    delivered (a leading part of one delivers nothing, see `Delivery.last`), a quarantine
    supersedes from the LSN its check failed at, and any other
    entry changes nothing.

    ValueError as `decided`, which goes through: the audit is in the order of LSNs and
    has each decision once, so anything else is not to be folded with an entry missing.

    A delivery of what is not owed is passed over, not refused. The audit says what
    happened, and that may name what was never decided there: an alert of a check that
    nothing defines.
    """
    match entry:
        case TransitionEntry() | CheckRemovedEntry():
            owed.decided(name_of(entry), of(entry))
        case DeliveredEntry(_, delivered):
            for one in delivered.deliveries:
                if one.last:
                    with suppress(NotOwed):
                        owed.delivered(one.name)
        case CheckQuarantinedEntry(_, fact):
            # Cut at the last "@": a check's name may hold one, a version is a hash.
            check, _, version = fact.identity.rpartition("@")
            owed.quarantined(check, version, fact.failed_lsn)
        case _:
            pass
