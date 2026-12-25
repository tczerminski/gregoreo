"""The three ports `Deliverer` owns: the audit in (`AuditSource`), the notifications
out (`NotificationSink`), and what became of them to `ingest` (`Reports`).

Why the application owns them (ports and adapters): the use case says what
it needs in its own words, and an adapter (the followed audit, the journal,
later a chat or a pager) is written against that, so the core never imports
an adapter and a new one changes nothing here. Options were the use case
calling `AuditFollower` and a file directly (the core then knows the disk,
and every new sink is a change to it), or ports defined beside the adapters
(the core imports outward to name its own needs). The cost: one indirection,
and a fake per port, held to the real adapter by a contract suite run on
both (tests/test_audit_source_contract.py,
tests/test_notification_sink_contract.py, tests/test_reports_contract.py).
"""

from collections.abc import Iterable, Sequence
from typing import Protocol

from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.domain.port import ReportedDelivered, ReportedDeliveryFailed


class AuditSource(Protocol):
    """Inbound: the audit's entries, as whole writes arrive, each with its position.

    `problem` and `doubt` are read-only properties, not plain attributes: a protocol
    attribute is read-write, which what a follower computes cannot be.
    """

    @property
    def problem(self) -> str | None:
        """Why the audit cannot be followed past a point, once believed; else None.
        Sticky: from then on a poll returns nothing."""
        ...

    @property
    def doubt(self) -> str | None:
        """Why the last poll did not read to the end, while the next one may; else None.
        What it gave is good, but more of the audit stands after it."""
        ...

    def poll(self) -> Iterable[tuple[AuditPosition, AuditEntry]]:
        """The entries of the whole writes appended since the last poll, in order.

        They are read as they are taken, so take them all: `problem`, `doubt` and the next poll
        are about what comes after the last.
        """
        ...


class NotificationSink(Protocol):
    """Outbound: where notifications go, in the order they are given."""

    def notify(
        self, notification: AuditedNotification, position: AuditPosition
    ) -> Sequence[Receipt]:
        """Hand on `notification`, read at `position`: a receipt for each message sent, at
        most 16. Raise when it could not be sent.

        More than 16 are a failed send.
        A sink cuts the fields of a receipt to their limit itself. A receipt that cannot be
        made is a failed send, although the notification went out.
        """
        ...


class Blamed(Exception):
    """`ingest` ended the stream because of this frame, and would again: a bug on one side.
    The frame must not be sent again."""


class Reports(Protocol):
    """Outbound: what became of the notifications, told to `ingest`."""

    def settle(self, frame: ReportedDelivered | ReportedDeliveryFailed) -> bool:
        """Report `frame`, in one try. True once `ingest` has settled it, whatever it refused
        of it. False when that is not known: the same frame may be reported again, as `ingest`
        refuses what it has already. `Blamed` when it must not be.
        """
        ...
