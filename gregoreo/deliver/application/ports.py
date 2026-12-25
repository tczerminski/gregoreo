"""The two ports `Deliverer` owns: the audit in (`AuditSource`), the notifications
out (`NotificationSink`).

Why the application owns them (ports and adapters): the use case says what
it needs in its own words, and an adapter (the followed audit, the journal,
later a chat or a pager) is written against that, so the core never imports
an adapter and a new one changes nothing here. Options were the use case
calling `AuditFollower` and a file directly (the core then knows the disk,
and every new sink is a change to it), or ports defined beside the adapters
(the core imports outward to name its own needs). The cost: one indirection,
and a fake per port, held to the real adapter by a contract suite run on
both (tests/test_audit_source_contract.py,
tests/test_notification_sink_contract.py).
"""

from typing import Protocol

from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.owed import AuditedNotification


class AuditSource(Protocol):
    """Inbound: the audit's entries, as whole writes arrive, each with its position.

    `problem` is a read-only property, not a plain attribute: a protocol
    attribute is read-write, which a follower's computed `problem` cannot be.
    """

    @property
    def problem(self) -> str | None:
        """Why the audit cannot be followed past a point, once believed; else None.
        Sticky: from then on a poll returns nothing."""
        ...

    def poll(self) -> list[tuple[AuditPosition, AuditEntry]]:
        """The entries of the whole writes appended since the last poll, in order."""
        ...


class NotificationSink(Protocol):
    """Outbound: where notifications go, in the order they are given."""

    def last_position(self) -> AuditPosition | None:
        """The position of the last notification held (None: none), read on start."""
        ...

    def notify(self, notification: AuditedNotification, position: AuditPosition) -> None:
        """Hand on `notification`, read at `position`; raise when it could not be sent."""
        ...
