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


type Opening = Recorded[CheckQuarantined] | Recorded[DeliveryFailing]


class Problems:
    """The open problems, by kind and subject.

    A plain projection (no `observes`): it wants none of the samples, and the
    store feeds it only the facts that move it. Its `apply` never raises.

    It keeps each open problem's opening fact, as recorded, and derives the
    Problem from it. Options were keeping the Problem (but a snapshot must
    hold what recovery's pre-pass needs, a quarantine's failed LSN, which a
    Problem does not carry: a field added for recovery alone, in a view
    type) or the fact (this): what the log said, whole, so a snapshot of it
    is the same bytes as the record, and nothing is derived twice.
    """

    def __init__(self) -> None:
        self._open: dict[tuple[ProblemKind, str], Opening] = {}

    def apply(self, entry: Recorded) -> None:
        # A fact for a problem already open keeps the first: the store never
        # writes one (a quarantined check is out of dispatch, a failing
        # delivery writes no second Failing), and the first says since when.
        # Options were replacing it (a problem whose `since` moves while it
        # is open) or refusing it (raising here stops the store: Problems is
        # built in, like the registry, so its errors are fatal); refusing a
        # log that holds one is recovery's to decide, before replay.
        match entry.event:
            case CheckQuarantined(identity=identity):
                self._open.setdefault(("check_quarantined", identity), entry)
            case DeliveryFailing():
                self._open.setdefault(("delivery_failing", NOTIFIER), entry)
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
        return tuple(_problem(entry) for entry in self.state())

    def delivery_failing(self) -> bool:
        """Whether the delivery problem is open: what decides a round's fact."""
        return ("delivery_failing", NOTIFIER) in self._open

    def quarantined(self, identity: str) -> bool:
        """Whether a quarantine of the identity is open: recovery writes the fact of a
        quarantine replay made only if none is."""
        return ("check_quarantined", identity) in self._open

    def state(self) -> tuple[Opening, ...]:
        """What a snapshot holds of it: the opening facts, as recorded, in LSN order."""
        return tuple(sorted(self._open.values(), key=lambda entry: entry.lsn))

    def restore(self, facts: Iterable[Opening]) -> None:
        """Take a snapshot's state, replacing whatever was held."""
        self._open = {}
        for entry in facts:
            self.apply(entry)


def _problem(entry: Opening) -> Problem:
    event = entry.event
    if isinstance(event, CheckQuarantined):
        return Problem(
            entry.lsn,
            "check_quarantined",
            event.identity,
            entry.lsn,
            event.at,
            event.error,
            event.cause,
        )
    return Problem(entry.lsn, "delivery_failing", NOTIFIER, entry.lsn, event.at, event.error, None)
