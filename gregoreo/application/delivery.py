from dataclasses import dataclass
from typing import Protocol

from gregoreo.domain.checks import Transition


class Notifier(Protocol):
    def notify(self, transition: Transition) -> None: ...


@dataclass(frozen=True, slots=True)
class Delivered:
    """Every transition with an LSN up to `up_to` has been delivered.

    An application record, not a domain event: it is about the process, not
    the data, so the registry and projections never see it. The store writes
    one after each delivery round that moves the position; on restart the last
    one says where delivery resumes, and without one everything is owed.
    """

    up_to: int


class Silent:
    def notify(self, transition: Transition) -> None:
        pass
