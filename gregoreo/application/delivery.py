from collections.abc import Sequence
from typing import Protocol

from gregoreo.domain.checks import Notification
from gregoreo.domain.delivery import Receipt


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
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        return ()


class NotifierUnavailable(Exception):
    """A notifier could not send: the notification stays pending and is tried again."""


class Refusing(Notifier):
    """A notifier that never sends: every decision stays pending until a real one exists.

    What `ingest` uses while gregoreo has no real notifier (docs/superpowers/
    specs/2026-12-12-disk-medium-design.md, "The notifier"). Options were
    `Silent` (every alert transition written as `Delivered` to nobody, and
    that is permanent: once a real notifier is plugged in, those alerts
    would never go out), refusing to start when there are checks (then
    `ingest` is useless with checks), a minimal webhook now (routing comes
    later in the vision), or this: `notify` raises, so alerts stay pending,
    `/status` shows `delivery_failing` (docs/adr/0038), nothing is lost, and
    everything owed goes out once a real notifier exists.
    """

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        raise NotifierUnavailable("no notifier is configured")
