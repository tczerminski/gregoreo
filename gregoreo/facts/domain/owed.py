"""What is owed: the notifications decided and neither delivered nor superseded.

One rule for every process that has to know it, so that no two of them can answer
differently: `ingest` decides the notifications, `query` shows which are still to go
out, `deliver` sends them. No process uses it yet; each still has a rule of its own.

A process feeds an `Owed` with the facts it sees, in the log's order; one that reads the
audit does it through `audited`.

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

    `N` is what a process keeps of a notification until it is settled: `Owed` only
    holds it and gives it back.

    A refusal changes nothing.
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
        # Only what is owed; a settled notification is forgotten. Options were keeping
        # its name with its final state (a repeated delivery could then be told from one
        # of what was never owed) or this. Every notification there ever was would be
        # kept, for an answer nobody acts on: whoever delivered it is done with it either
        # way. Cost: a settled name that is decided again is owed again, not refused. No
        # log does that, as each fact is applied once. A client that had to tell the two
        # apart would change this.
        #
        # In the order of arrival, which is the order of LSNs (`decide` refuses any
        # other), so the first is the oldest. Options were keeping them sorted by
        # `NotificationName.order` (a search per fact, for an order that only a sender
        # needs, and only among the notifications of one LSN) or this.
        #
        # An OrderedDict and not a dict, though a dict keeps the order too: a dict leaves
        # a gap where an entry was deleted, and to find its first entry walks over the
        # gaps before it. Delivering n from the oldest on, with a summary after each,
        # then takes about n²/2 steps. Cost: a linked list beside the table, about 45 bytes
        # more per notification owed.
        self._owed: OrderedDict[NotificationName, N] = OrderedDict()
        # (check, version) -> its names in `_owed`, for a closing to find what it
        # supersedes. Options were a scan of all that is owed (simpler, but a config that
        # removes many checks while delivery fails would scan it once for each) or this
        # index. Cost: each name is in two places, which only `decide` and `_settle` change.
        self._by_identity: dict[tuple[str, str], set[NotificationName]] = {}
        self._newest = -1  # the highest LSN decided; -1 before the first

    def __len__(self) -> int:
        return len(self._owed)

    def __iter__(self) -> Iterator[tuple[NotificationName, N]]:
        """Each name owed with its notification, in the order they were decided."""
        return iter(self._owed.items())

    def summary(self) -> Owed.Summary:
        return Owed.Summary(len(self), next(iter(self._owed)).lsn if self._owed else 0)

    def decide(self, name: NotificationName, notification: N) -> None:
        """`notification` was decided: it is owed from now on.

        A closing (no group) first supersedes all that is owed of its check in that
        version, earlier closings included: it closes every alert of the check at the
        receiver, so nothing decided before it is worth sending. "Before" is as the facts
        arrive, so also one of the closing's own LSN. No store decides both at one LSN: a
        config either removes a version of a check or announces it.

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
                self._settle(earlier, Owed.Event.SUPERSEDED)
        self._newest = name.lsn
        self._owed[name] = notification
        self._by_identity.setdefault(identity, set()).add(name)

    def deliver(self, name: NotificationName) -> N:
        """The notification called `name` went out: returns it, owed no more.
        NotOwed if it was not owed."""
        return self._settle(name, Owed.Event.DELIVERED)

    def _settle(self, name: NotificationName, event: Owed.Event) -> N:
        """Take `name` to the final state `event` leads to, which is to forget it."""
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


def audited[N](owed: Owed[N], entry: AuditEntry, of: Callable[[AuditedNotification], N]) -> None:
    """Apply one entry of the audit to `owed`; `of` makes what `owed` keeps of a notification.

    An alert's transition and a check's removal are decided, what a `Delivered` names is
    delivered, and any other entry changes nothing.

    A delivery of what is not owed is passed over, not refused. The audit says what
    happened, and it may say it more than once: a notification sent again after a crash,
    or one told to several people, which has a `Delivery` for each.

    A notification that was sent to nobody has no `Delivery`: only the `Delivered`'s
    `up_to` covers it, which is not read here, so it stays owed.
    """
    match entry:
        case TransitionEntry(lsn, check, version, group):
            owed.decide(NotificationName(check, version, group, lsn), of(entry))
        case CheckRemovedEntry(lsn, check, version):
            owed.decide(NotificationName(check, version, None, lsn), of(entry))
        case DeliveredEntry(_, delivered):
            for one in delivered.deliveries:
                with suppress(NotOwed):
                    owed.deliver(NotificationName(one.check, one.version, one.group, one.lsn))
        case _:
            pass
