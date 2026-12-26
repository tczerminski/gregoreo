"""Delivery of a check's decisions: a domain fact (docs/adr/0017).

gregoreo is meant to be the whole alerting box, routing, on-call schedules
and escalations included. Who was told, how, where and when is then part of
the domain:
- an escalation asks "Alice got it over Slack at 3:02 and hasn't answered";
- an audit asks "was on-call paged?".

It is also a fact the log can't rebuild. Who is on call is wall-clock state,
and schedules change, so replaying the log tomorrow can't say who was paged
today. The log has to record it when it happens.
"""

from dataclasses import dataclass
from typing import Self

from gregoreo.facts.domain.checks.base import Alert, CheckClosing, Notification
from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.labels import Labels

# The most receipts of one delivery, and the most bytes of UTF-8 in one field of a receipt
# (gregoreo/facts/docs/port.md, DELIVERED). Here, not in the codec: a client's domain counts
# by them what a frame can report.
MAX_RECEIPTS = 16
MAX_RECEIPT_FIELD_BYTES = 1_024


@dataclass(frozen=True, slots=True)
class NotificationName:
    """What tells one notification from every other: which check, in which version,
    decided about which group, at which fact.

    A sample moves a group's alert at most once per check, a drop closes a group at most
    once, and a definition closes one version of a check and announces another. So no two
    notifications share a name. The state and the time follow from the name: they are what
    the notification says, not part of what it is called.

    `group` is None for a removed check's closing, which is about every group. It is never
    the empty `Labels`: that is the one group of a check that groups by nothing.
    """

    check: str
    version: str  # which definition of the check decided (Check.version)
    group: Labels | None
    lsn: int

    @classmethod
    def of(cls, notification: Notification) -> Self:
        group = None if isinstance(notification, CheckClosing) else notification.group
        return cls(notification.check, notification.version, group, notification.lsn)

    @property
    def identity(self) -> str:
        """The check that decided it, `check@version` (docs/adr/0026)."""
        return f"{self.check}@{self.version}"

    @property
    def order(self) -> tuple[int, bool, str, tuple[tuple[str, str], ...]]:
        """What to sort by before sending: the LSN; at one LSN closings first; then
        `check@version`, then the group.

        A total order on what a notification is, not on how it was drained: checks are
        drained in another order live than on a replay, and the notifications of one LSN
        would go out in another order too. Closings first, as a changed check's old
        version has to be closed before the new one fires: a receiver that groups by the
        check's name could close the new alert otherwise.
        """
        pairs = () if self.group is None else self.group.pairs
        return (self.lsn, self.group is not None, self.identity, pairs)


@dataclass(frozen=True, slots=True)
class Receipt:
    """What a sender reports for one message it sent.

    The sender knows how and where it sent it. Until routing and on-call
    schedules are part of gregoreo, it also decides whom; it reports all of
    it here.

    ValueError for a field over 1,024 bytes of UTF-8. The ingest port has that bound
    (gregoreo/facts/docs/port.md, DELIVERED). It is here so that a fact can hold no
    receipt the port could not have carried, whoever reported it.
    """

    recipient: str  # to whom: a person, a team, a rotation
    channel: str  # how: "slack", "webhook", "pager", ...
    target: str  # where: a channel name, a URL, a phone number
    reference: str = ""  # the receiving system's ID, if it gives one (for a later ack)

    def __post_init__(self) -> None:
        for field in (self.recipient, self.channel, self.target, self.reference):
            if (size := len(field.encode())) > MAX_RECEIPT_FIELD_BYTES:
                raise ValueError(
                    f"a receipt's field of {size} bytes, over {MAX_RECEIPT_FIELD_BYTES}"
                )


@dataclass(frozen=True, slots=True)
class Delivery:
    """One notification that went out: which one, and who was told, how and where.

    No receipts: nobody was to be told of it. It is delivered all the same, and the fact
    says so.

    `last` is False only for a leading part of a delivery whose receipts do not fit one
    record. The log cuts it into parts, each with the same name, state and time and some
    of the receipts. The notification is delivered once the last part is durable; a
    leading part alone, after a crash, only says who was told by then.
    """

    name: NotificationName
    # The state the alert reached: it follows from the name, and is kept so that the fact
    # reads on its own. OK for a closing, which closes every alert of its check.
    # Not the causing series: a delivery is about the alert, and the decision it
    # delivered is in the log (rebuilt by replay) with its cause.
    state: Alert.State
    # Wall clock, ms since the epoch: when the message went out. That is fine: this
    # records a fact, it isn't a decision a replay makes again (checks keep deciding in
    # data time, docs/adr/0005).
    at: int
    receipts: tuple[Receipt, ...]
    last: bool = True

    def __post_init__(self) -> None:
        if self.name.group is None and self.state is not Alert.State.OK:
            raise ValueError(f"a closing in state {self.state.name}, not OK")

    @classmethod
    def of(cls, notification: Notification, at: int, receipts: tuple[Receipt, ...]) -> Self:
        # A check closing is about every alert of its check, so it tells of each as OK.
        state = Alert.State.OK if isinstance(notification, CheckClosing) else notification.to_state
        return cls(NotificationName.of(notification), state, at, receipts)


@dataclass(frozen=True, slots=True)
class Delivered:
    """Notifications that went out, each by its name (docs/adr/0082).

    At least once still holds (docs/adr/0006). A crash between sending
    and this record being durable means notifying again. So a receiver may be told
    twice; it deduplicates by the notification's name. The log has the name once,
    unless a crash cut its delivery into parts: then the leading parts, and later the
    whole delivery again.
    """

    deliveries: tuple[Delivery, ...]


@dataclass(frozen=True, slots=True)
class ReportedDelivery:
    """What a sender reports to `ingest`: this notification went out. It has no state:
    `ingest` knows the state from what it owes, and no reporter can get it wrong."""

    name: NotificationName
    at: int  # wall clock, as Delivery.at
    receipts: tuple[Receipt, ...]


@dataclass(frozen=True, slots=True)
class ReportedFailure:
    """What a sender reports to `ingest`: sending this notification failed."""

    name: NotificationName
    at: int  # wall clock
    error: ErrorValue
