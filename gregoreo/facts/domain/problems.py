"""The open problems of a store: a projection fed by the problem facts.

docs/adr/0038. A problem is opened by a fact in the log (CheckQuarantined,
DeliveryFailed) and closed by one (DeliveryRestored, or what ends a quarantined
version: its check's CheckRemoved, or the CheckDefined of another version). `ingest` feeds it
live and on replay alike, so a restarted store has the problems the log says it has, and
`query` from the audit's entries (query/domain/shard_view.py). Nothing here
reads a clock or decides anything: `/status` and the audit are views of what these facts say.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Literal

from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import (
    CheckQuarantined,
    DeliveryFailed,
    DeliveryRestored,
    ErrorValue,
    QuarantineCause,
    Recorded,
    holds,
)
from gregoreo.facts.domain.owed import Owed

# "unknown" is made by the port's decoder only, for a problem of a kind a newer
# `ingest` names and this client does not (gregoreo/facts/docs/port.md,
# PROBLEM_OPEN). `Problems` below never makes one: it knows every fact it folds.
# Options were refusing the frame or skipping it (either way an old client would
# go on saying that all is well), a type of its own for a problem read from the
# port (two shapes of one thing), or this. Cost: a third value in the type, which
# readers of a store's own problems never meet and need no case for.
type ProblemKind = Literal["check_quarantined", "delivery_failed", "unknown"]

# The subject of the delivery problem: the process that reports it. A store has one such
# problem at most, whichever delivery failed.
DELIVER = "deliver"


@dataclass(frozen=True, slots=True)
class Problem:
    """An open problem, as its opening fact says it.

    `id` is the LSN of that fact, stable across restarts; `since_lsn` is the
    same LSN, `since_at` the fact's wall time (evidence only). `subject` is
    the check's identity (name@version) or "deliver". `cause` is a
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


@dataclass(frozen=True, slots=True)
class StatusView:
    """What a client of the ingest port is told, and the gateway's `GET /status`
    shows, as the store had it at one moment: the open problems and the numbers
    their impact is computed from.

    Built by the store (TimeSeriesStore.status_view) for each frame, between
    two writes, so it is never stale and needs no word on how old it is.
    Immutable: `quarantined_alerts` is a read-only mapping.

    `quarantined_alerts`: per quarantined identity, its alerts still open
    (fired, and never closed: the check is blind). `owed`: how many notifications
    are still to go out, and the oldest one's LSN.
    """

    problems: tuple[Problem, ...]
    quarantined_alerts: Mapping[str, int]
    owed: Owed.Summary


type Opening = Recorded[CheckQuarantined] | Recorded[DeliveryFailed]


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

    A quarantine may get a second fact while open: a replay that quarantined
    the check earlier than its fact says (at L' below L; an error of the
    environment hit again sooner) writes one for L', which recovery obeys
    from then on. So of a quarantine it keeps two: the opening fact, which
    says since when, and the fact in force that failed earliest, which
    says where the check stops. Both go into a snapshot, or a restart after
    retention deleted the second's record would obey L again.
    """

    def __init__(self) -> None:
        self._open: dict[tuple[ProblemKind, str], Opening] = {}
        # Per quarantined identity, the fact that failed earliest (often the
        # opening one): what recovery obeys, and what /status explains. By name, then
        # identity: a definition ends the quarantines of its name, and at a start there is
        # one definition for each check, so a search of all the quarantines at each would
        # be the square of the checks (docs/adr/0086).
        self._earliest: dict[str, dict[str, Recorded[CheckQuarantined]]] = {}

    @staticmethod
    def _name(identity: str) -> str:
        """The check's name in `name@version`: a name may hold an "@", a version never."""
        return identity.rpartition("@")[0]

    def apply(self, entry: Recorded) -> None:
        # A fact for a problem already open keeps the first: the store never
        # writes one (a quarantined check is out of dispatch, a failing
        # delivery writes no second DeliveryFailed), and the first says since when.
        # Options were replacing it (a problem whose `since` moves while it
        # is open) or refusing it (raising here stops the store: Problems is
        # built in, like the registry, so its errors are fatal); refusing a
        # log that holds one is recovery's to decide, before replay.
        # Tested with `holds`, not a match on `entry.event`: the entry is kept
        # whole, and only `holds` tells the type checker which kind it holds.
        if holds(entry, CheckQuarantined):
            identity = entry.event.identity
            self._open.setdefault(("check_quarantined", identity), entry)
            of_name = self._earliest.setdefault(self._name(identity), {})
            earliest = of_name.get(identity)
            if earliest is None or entry.event.failed_lsn < earliest.event.failed_lsn:
                of_name[identity] = entry
        elif holds(entry, DeliveryFailed):
            self._open.setdefault(("delivery_failed", DELIVER), entry)
        elif isinstance(entry.event, DeliveryRestored):
            self._open.pop(("delivery_failed", DELIVER), None)
        elif isinstance(entry.event, CheckDefined | CheckRemoved):
            # The quarantine of a version that runs no more is over. Its
            # quarantined alerts are closed by the CheckClosing at the same LSN,
            # so no closing fact of its own is needed (docs/adr/0038).
            check, identity = entry.event.check, entry.event.identity
            of_name = self._earliest.pop(check, {})
            kept = {}
            for one, quarantined in of_name.items():
                # A definition ends every other version of the name. Which one ran is not
                # known here; of the others none does. A removal ends its own.
                if (one == identity) is isinstance(entry.event, CheckDefined):
                    kept[one] = quarantined
                else:
                    del self._open["check_quarantined", one]
            if kept:
                self._earliest[check] = kept
        # Any other fact opens or closes no problem.

    def open(self) -> tuple[Problem, ...]:
        """The open problems, oldest first: the first is usually the cause of the rest."""

        def _problem(entry: Opening) -> Problem:
            event = entry.event
            if isinstance(event, CheckQuarantined):
                # Since when: the opening fact, so the problem's id and `since`
                # don't move while it is open. Why: the fact that failed
                # earliest, the record the check now stops at. Options were
                # the opening fact for both (/status naming a sample the check
                # no longer reaches, for an error that is not what stops it) or
                # this: one fact says when, the other why.
                stop = self._earliest[self._name(event.identity)][event.identity].event
                return Problem(
                    entry.lsn,
                    "check_quarantined",
                    event.identity,
                    entry.lsn,
                    event.at,
                    stop.error,
                    stop.cause,
                )
            return Problem(
                entry.lsn, "delivery_failed", DELIVER, entry.lsn, event.at, event.error, None
            )

        openings = sorted(self._open.values(), key=lambda entry: entry.lsn)
        return tuple(_problem(entry) for entry in openings)

    def delivery_failed(self) -> bool:
        """Whether the delivery problem is open: what decides if a delivery fact is written."""
        return ("delivery_failed", DELIVER) in self._open

    def failed_lsn(self, identity: str) -> int | None:
        """The failed LSN in force for the identity's open quarantine, the earliest of
        its facts; None if none is open. Recovery writes the fact of a
        quarantine replay made unless one is in force at that LSN."""
        earliest = self._earliest.get(self._name(identity), {}).get(identity)
        return None if earliest is None else earliest.event.failed_lsn

    def state(self) -> tuple[Opening, ...]:
        """What a snapshot holds of it, in LSN order: the opening facts, and of a
        quarantine the fact that failed earliest when it is not the opening one."""
        earliest = (entry for of_name in self._earliest.values() for entry in of_name.values())
        facts = {entry.lsn: entry for entry in (*self._open.values(), *earliest)}
        return tuple(facts[lsn] for lsn in sorted(facts))

    def restore(self, facts: Iterable[Opening]) -> None:
        """Take a snapshot's state, replacing whatever was held."""
        self._open = {}
        self._earliest = {}
        for entry in facts:
            self.apply(entry)
