from typing import Protocol

from gregoreo.domain.events import Recorded
from gregoreo.domain.labels import Labels


class Projection(Protocol):
    """A materialized view over the log, e.g. the state of a check.

    Its state is derived data: feeding it the log from the start must always
    rebuild the same state. So `apply` must be deterministic and free of side
    effects; reacting to a state change (notifying) happens elsewhere.
    """

    def apply(self, entry: Recorded) -> None: ...


class Selective(Projection, Protocol):
    """A projection that only cares about the samples of some series.

    `selects` is asked once per series, when it is defined; the store then
    hands the projection samples of that series only. Contract: a sample of a
    series for which `selects` is False must never change the projection's
    state, so routing it away changes nothing but the cost. Definitions still
    reach every projection.

    Opt-in rather than required, so a plain view (counting every sample, for
    instance) stays a one-method class and keeps getting everything.
    """

    def selects(self, labels: Labels) -> bool: ...
