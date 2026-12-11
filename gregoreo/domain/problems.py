"""The open problems of a store: a projection fed by the problem facts.

docs/superpowers/specs/2026-12-11-problems-as-facts-design.md. A problem is
opened by a fact in the log (CheckQuarantined, DeliveryFailing) and closed by
one (DeliveryRestored, or the ConfigApplied that drops a quarantined
identity), live and on replay alike, so a restarted store has the problems
the log says it has. Nothing here reads a clock or decides anything: `/status`
and the audit are views of what these facts say.
"""

from collections.abc import Iterable, Mapping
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


@dataclass(frozen=True, slots=True)
class StatusView:
    """What `GET /status` shows, as the store had it at one moment: the open
    problems and the numbers their impact is computed from.

    Built by the store (TimeSeriesStore.status_view) on the writer thread and
    published whole, by swapping one reference (Writer.status); the HTTP
    handler only reads it. So it is immutable: `frozen_alerts` is a read-only
    mapping. Here, in the domain, and not in infrastructure/status.py next to
    its rendering: the store builds it, and the application layer imports
    nothing from infrastructure.

    `durable_lsn`: the LSN of the newest durable record the store has applied
    (an event, or a restored snapshot's segment start), -1 for an empty log.
    `as_of_lsn`: the LSN the view was computed at. In this design the two are
    always equal when a view is published: the store applies a record only
    once it is durable, and the view is computed between writes, when
    everything durable is applied. Both are kept, as the spec has them,
    because they mean different things to a reader: `as_of_lsn` says how old
    the view is. A writer stuck in notify() has made its batch durable but
    published no view since, so `as_of_lsn` stops moving while the log has
    moved on; a monitor that sees it stand still while writes are answered
    (or not) knows the view is stale. Were the view ever published from a
    store between applying and syncing (it is not), they would differ.

    `frozen_alerts`: per quarantined identity, its alerts still open (fired,
    and never resolved: the check is blind). `pending`: notifications not yet
    accepted by the notifier, `oldest_pending_lsn` the first one's LSN (None
    when none are pending).
    """

    durable_lsn: int
    as_of_lsn: int
    problems: tuple[Problem, ...]
    frozen_alerts: Mapping[str, int]
    pending: int
    oldest_pending_lsn: int | None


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
        # opening one): what recovery obeys, and what /status explains.
        self._earliest: dict[str, Recorded[CheckQuarantined]] = {}

    def apply(self, entry: Recorded) -> None:
        # A fact for a problem already open keeps the first: the store never
        # writes one (a quarantined check is out of dispatch, a failing
        # delivery writes no second Failing), and the first says since when.
        # Options were replacing it (a problem whose `since` moves while it
        # is open) or refusing it (raising here stops the store: Problems is
        # built in, like the registry, so its errors are fatal); refusing a
        # log that holds one is recovery's to decide, before replay.
        match entry.event:
            case CheckQuarantined(identity=identity, failed_lsn=failed_lsn):
                self._open.setdefault(("check_quarantined", identity), entry)
                earliest = self._earliest.get(identity)
                if earliest is None or failed_lsn < earliest.event.failed_lsn:
                    self._earliest[identity] = entry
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
                self._earliest = {i: f for i, f in self._earliest.items() if i in kept}

    def open(self) -> tuple[Problem, ...]:
        """The open problems, oldest first: the first is usually the cause of the rest."""
        openings = sorted(self._open.values(), key=lambda entry: entry.lsn)
        return tuple(self._problem(entry) for entry in openings)

    def _problem(self, entry: Opening) -> Problem:
        event = entry.event
        if isinstance(event, CheckQuarantined):
            # Since when: the opening fact, so the problem's id and `since`
            # don't move while it is open. Why: the fact that failed
            # earliest, the record the check now stops at. Options were
            # the opening fact for both (/status naming a sample the check
            # no longer reaches, for an error that is not what stops it) or
            # this: one fact says when, the other why.
            stop = self._earliest[event.identity].event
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
            entry.lsn, "delivery_failing", NOTIFIER, entry.lsn, event.at, event.error, None
        )

    def delivery_failing(self) -> bool:
        """Whether the delivery problem is open: what decides a round's fact."""
        return ("delivery_failing", NOTIFIER) in self._open

    def failed_lsn(self, identity: str) -> int | None:
        """The failed LSN in force for the identity's open quarantine, the earliest of
        its facts; None if none is open. Recovery writes the fact of a
        quarantine replay made unless one is in force at that LSN."""
        earliest = self._earliest.get(identity)
        return None if earliest is None else earliest.event.failed_lsn

    def state(self) -> tuple[Opening, ...]:
        """What a snapshot holds of it, in LSN order: the opening facts, and of a
        quarantine the fact that failed earliest when it is not the opening one."""
        facts = {entry.lsn: entry for entry in (*self._open.values(), *self._earliest.values())}
        return tuple(facts[lsn] for lsn in sorted(facts))

    def restore(self, facts: Iterable[Opening]) -> None:
        """Take a snapshot's state, replacing whatever was held."""
        self._open = {}
        self._earliest = {}
        for entry in facts:
            self.apply(entry)
