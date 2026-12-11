"""The open problems of a store: a projection fed by the problem facts.

docs/superpowers/specs/2026-12-11-problems-as-facts-design.md. A problem is
opened by a fact in the log (CheckQuarantined, DeliveryFailing) and closed by
one (DeliveryRestored, or the ConfigApplied that drops a quarantined
identity), live and on replay alike, so a restarted store has the problems
the log says it has. Nothing here reads a clock or decides anything: `/status`
and the audit are views of what these facts say.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

from gregoreo.domain.events import (
    CheckQuarantined,
    ConfigApplied,
    DeliveryFailing,
    DeliveryRestored,
    ErrorValue,
    QuarantineCause,
    Recorded,
)

type ProblemKind = Literal["check_quarantined", "delivery_failing"]

# The subject of the delivery problem: there is one notifier per store.
NOTIFIER = "notifier"


@dataclass(frozen=True, slots=True)
class Problem:
    """An open problem, as its opening fact says it.

    `id` is the LSN of that fact, stable across restarts; `since_lsn` is the
    same LSN, `since_at` the fact's wall time (evidence only). `subject` is
    the check's identity (name@version) or "notifier". `cause` is a
    quarantine's sample, None otherwise. What the problem breaks and how to
    fix it (impact, remedy) are not here: a view computes them from the
    store's state now, so nothing stored can go stale.
    """

    id: int
    kind: ProblemKind
    subject: str
    since_lsn: int
    since_at: int
    error: ErrorValue
    cause: QuarantineCause | None


class Problems:
    """The open problems, by kind and subject.

    A plain projection (no `observes`): it wants none of the samples, and the
    store feeds it only the facts that move it. Its `apply` never raises.
    """

    def __init__(self) -> None:
        self._open: dict[tuple[ProblemKind, str], Problem] = {}

    def apply(self, entry: Recorded) -> None:
        # A fact for a problem already open keeps the first: the store never
        # writes one (a quarantined check is out of dispatch, a failing
        # delivery writes no second Failing), and the first says since when.
        # Options were replacing it (a problem whose `since` moves while it
        # is open) or refusing it (raising here stops the store: Problems is
        # built in, like the registry, so its errors are fatal); refusing a
        # log that holds one is recovery's to decide, before replay.
        match entry.event:
            case CheckQuarantined(identity, _, cause, error, at):
                key: tuple[ProblemKind, str] = ("check_quarantined", identity)
                if key not in self._open:
                    self._open[key] = Problem(
                        entry.lsn, "check_quarantined", identity, entry.lsn, at, error, cause
                    )
            case DeliveryFailing(error=error, at=at):
                key = ("delivery_failing", NOTIFIER)
                if key not in self._open:
                    self._open[key] = Problem(
                        entry.lsn, "delivery_failing", NOTIFIER, entry.lsn, at, error, None
                    )
            case DeliveryRestored():
                self._open.pop(("delivery_failing", NOTIFIER), None)
            case ConfigApplied(identities=identities):
                # The quarantine of an identity the config no longer runs is
                # over: the check is gone. Its frozen alerts are closed by
                # the same config's CheckRemoved, so no closing fact of its
                # own is needed (the spec: "no new closing fact").
                kept = set(identities)
                self._open = {
                    key: problem
                    for key, problem in self._open.items()
                    if key[0] != "check_quarantined" or key[1] in kept
                }

    def open(self) -> tuple[Problem, ...]:
        """The open problems, oldest first: the first is usually the cause of the rest."""
        return tuple(sorted(self._open.values(), key=lambda p: p.since_lsn))

    def delivery_failing(self) -> bool:
        """Whether the delivery problem is open: what decides a round's fact."""
        return ("delivery_failing", NOTIFIER) in self._open

    def state(self) -> tuple[Problem, ...]:
        """What a snapshot holds of it."""
        return self.open()

    def restore(self, problems: Iterable[Problem]) -> None:
        """Take a snapshot's state, replacing whatever was held."""
        self._open = {(p.kind, p.subject): p for p in problems}
