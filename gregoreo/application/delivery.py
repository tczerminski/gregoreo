from typing import Protocol

from gregoreo.domain.checks import Transition


class Notifier(Protocol):
    def notify(self, transition: Transition) -> None: ...


class DeliveryCursor(Protocol):
    """The LSN up to which every transition has been delivered.

    `load` returns None when nothing was ever recorded (a first start).
    """

    def load(self) -> int | None: ...
    def save(self, lsn: int) -> None: ...


class MemoryCursor:
    """A cursor that forgets on restart: every start is a first start."""

    def __init__(self) -> None:
        self._lsn: int | None = None

    def load(self) -> int | None:
        return self._lsn

    def save(self, lsn: int) -> None:
        self._lsn = lsn


class Silent:
    def notify(self, transition: Transition) -> None:
        pass
