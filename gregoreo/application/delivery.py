from collections.abc import Sequence
from typing import Protocol

from gregoreo.domain.checks import Transition
from gregoreo.domain.delivery import Receipt


class Notifier(Protocol):
    def notify(self, transition: Transition) -> Sequence[Receipt]:
        """Send the transition; return a receipt per notification sent.

        Raise if it couldn't be sent: the transition stays pending and is
        tried again. An empty result means "sent to nobody", which still
        counts as delivered (no one is to be told about it).
        """
        ...


class Silent(Notifier):
    def notify(self, transition: Transition) -> Sequence[Receipt]:
        return ()
