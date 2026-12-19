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

from gregoreo.facts.domain.checks.base import Alert, CheckRemoved, Notification
from gregoreo.facts.domain.labels import Labels


@dataclass(frozen=True, slots=True)
class Receipt:
    """What a notifier reports for one notification it sent.

    The notifier knows how and where it sent it. Until routing and on-call
    schedules are part of gregoreo, it also decides whom; it reports all of
    it here.
    """

    recipient: str  # to whom: a person, a team, a rotation
    channel: str  # how: "slack", "webhook", "pager", ...
    target: str  # where: a channel name, a URL, a phone number
    reference: str = ""  # the receiving system's ID, if it gives one (for a later ack)


@dataclass(frozen=True, slots=True)
class Delivery:
    """One notification that went out: which decision, to whom, how, where, when."""

    # What: (check, version, group, lsn) identifies the alert's decision (see
    # AlertTransition), and the state it reached is kept too, so the fact
    # reads on its own. A removed check's closing (CheckRemoved) has no
    # group: None, and OK as the state, for every alert of the identity.
    # Not the causing series: a delivery is about the alert, and the
    # decision it delivered is in the log (rebuilt by replay) with its cause.
    check: str
    version: str  # which definition of the check decided (SeriesCheck.version)
    group: Labels | None
    lsn: int
    state: Alert.State
    recipient: str
    channel: str
    target: str
    reference: str
    # Wall clock, ms since the epoch: when the notifier accepted it. The
    # only wall-clock time in a domain event so far. That is fine: this
    # records a fact, it isn't a decision a replay makes again (checks keep
    # deciding in data time, docs/adr/0005).
    at: int

    @classmethod
    def of(cls, notification: Notification, receipt: Receipt, at: int) -> Delivery:
        # A removal closes every group of its identity: it names none, and
        # tells of each as OK.
        return cls(
            notification.check,
            notification.version,
            None if isinstance(notification, CheckRemoved) else notification.group,
            notification.lsn,
            Alert.State.OK if isinstance(notification, CheckRemoved) else notification.to_state,
            receipt.recipient,
            receipt.channel,
            receipt.target,
            receipt.reference,
            at,
        )


@dataclass(frozen=True, slots=True)
class Delivered:
    """Notifications that went out in one delivery round, and how far delivery got.

    `deliveries` are the facts, possibly several per notification (one per
    recipient) or none at all (one nobody is to be told about).
    `up_to` is the position: every notification with an LSN up to it went
    out. -1 means "no position in this record", for the leading parts of a
    round too big for one record. On restart the highest position wins.

    At least once still holds (docs/adr/0006). A crash between notifying
    and this record being durable means notifying again. So one
    notification may be recorded twice; deduplicate by
    (check, version, group, lsn, recipient, channel, target).
    """

    up_to: int
    deliveries: tuple[Delivery, ...] = ()
