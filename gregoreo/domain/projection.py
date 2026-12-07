from typing import Protocol

from gregoreo.domain.events import Recorded


class Projection(Protocol):
    """A materialized view over the log, e.g. the state of a check.

    Its state is derived data: feeding it the log from the start must always
    rebuild the same state. So `apply` must be deterministic and free of side
    effects; reacting to a state change (notifying) happens elsewhere.
    """

    def apply(self, entry: Recorded) -> None: ...
