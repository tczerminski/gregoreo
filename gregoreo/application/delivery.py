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
