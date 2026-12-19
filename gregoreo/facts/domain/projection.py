from typing import Protocol

from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.labels import Labels


class Projection(Protocol):
    """A materialized view over the log, e.g. the state of a check.

    Its state is derived data: feeding it the log from the start must always
    rebuild the same state. So `apply` must be deterministic and free of side
    effects; reacting to a state change (notifying) happens elsewhere.
    """

    def apply(self, entry: Recorded) -> None: ...


class Observer(Projection, Protocol):
    """A projection that only cares about the samples of some series.

    The observer pattern, declared rather than registered: the projection
    says which series it observes, and the store keeps the observers of each
    series. A projection that registered itself from `apply` would have a
    side effect there, and would still have to see every new series to
    decide; a declaration keeps replay deterministic and can be indexed.
    (Named `selects` / `Selective` until 2026-12-10.)

    `observes` is a question, "do you observe this series?", hence the third
    person: `observe(labels)` would read as a command to start observing.
    It is asked once per series, when it is defined; the store then
    hands the projection samples of that series only. Contract: a sample of a
    series for which `observes` is False must never change the projection's
    state, so routing it away changes nothing but the cost. Definitions still
    reach every projection.

    Opt-in rather than required, so a plain view (counting every sample, for
    instance) stays a one-method class and keeps getting everything.
    """

    def observes(self, labels: Labels) -> bool: ...
