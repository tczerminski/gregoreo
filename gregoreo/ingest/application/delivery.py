from collections.abc import Sequence
from typing import Protocol, override

from gregoreo.facts.domain.checks import AlertTransition, CheckRemoved, Notification
from gregoreo.facts.domain.delivery import Receipt


class Notifier(Protocol):
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        """Send an alert's decision (AlertTransition) or a removed check's closing
        (CheckRemoved); return a receipt per message sent.

        Raise if it couldn't be sent: the notification stays pending and is
        tried again. An empty result means "sent to nobody", which still
        counts as delivered (no one is to be told about it).
        """
        ...


class Silent(Notifier):
    @override
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        return ()


class NotifierUnavailable(Exception):
    """A notifier could not send: the notification stays pending and is tried again."""


class Refusing(Notifier):
    """A notifier that never sends: every decision stays pending until a real one exists.

    What `ingest` uses while gregoreo has no real notifier (docs/adr/0039,
    "`ingest`'s notifier is `Refusing`"). Options were `Silent` (every alert
    transition written as `Delivered` to nobody, and that is permanent: once a
    real notifier is plugged in, those alerts would never go out), refusing to
    start when there are checks (then `ingest` is useless with checks), a
    minimal webhook now (routing comes later in the vision), or this: `notify`
    raises, so alerts stay pending, `/status` shows `delivery_failing`
    (docs/adr/0038), nothing is lost, and everything owed goes out once a real
    notifier exists.
    """

    @override
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        raise NotifierUnavailable("no notifier is configured")


def delivery_order(n: Notification) -> tuple[int, int, str, tuple[tuple[str, str], ...]]:
    """Delivery order: LSN; at one LSN closings first; then identity, then group.

    A total order on what a notification is, not on how it was drained:
    checks are drained in the order they were touched since the last
    drain, which differs between a live store, a full replay and a restart
    from a snapshot, so ties at one LSN would go out in different orders.
    Closings first: they share an LSN only with announcements (a
    ConfigApplied's), and a changed check's old identity must be closed
    before its new one fires, or a receiver grouping by check name could
    close the new alert. By identity alone the content hash would decide.
    """
    if isinstance(n, CheckRemoved):
        return (n.lsn, 0, f"{n.check}@{n.version}", ())
    return (n.lsn, 1, identity_of(n), n.group.pairs)


def identity_of(decision: AlertTransition) -> str:
    """The decision's check identity, `check@version` (docs/adr/0026)."""
    return f"{decision.check}@{decision.version}"
