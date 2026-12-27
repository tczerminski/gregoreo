"""What a bundle passes, its reports and then the facts written for them: `Entities`.

A bundle that a client reports is judged here, so that no fact is accepted twice
(docs/adr/0088), and each fact written goes from here to its entity's lifecycle
(docs/adr/0087).
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from gregoreo.facts.domain.bundle import BUNDLE_FACTS, Bundle, BundleRefusal
from gregoreo.facts.domain.checks.definition import CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.port import RefusalCode


class IllegalFact(ValueError):
    """A fact of the log that the lifecycle of its entity does not allow. Of its own
    type, so that a start refuses the log that holds it as corrupted (`open_store_over`)."""


class Lifecycle(Protocol):
    """The lifecycle of one kind of entity: `DefinedChecks` is a check's. It says what only that
    kind knows; the rule that it is asked by is in `Entities.judge`, once for all kinds. Only
    `apply` changes anything."""

    def entity(self, report: Bundle.Report) -> str:
        """Which entity the report is about, from its content alone. ValueError, with what is
        wrong, for content that names none."""
        ...

    def in_force(self, entity: str) -> Recorded[Bundle.Fact] | None:
        """The fact in force; None for an entity that never was, or that ended."""
        ...

    def says(self, entity: str, report: Bundle.Report) -> bool:
        """Whether the fact in force of `entity` has the content of this report."""
        ...

    def event(self, report: Bundle.Report, at: int) -> tuple[Bundle.Fact, tuple[int, ...]]:
        """The fact to write for a report that fits what is in force, with the LSNs that it cites.
        ValueError, with what is wrong, for content that is not valid."""
        ...

    def room(self, facts: Sequence[Bundle.Fact]) -> tuple[int, str] | None:
        """Whether a shard may hold what these leave: the index of the first that there is no
        room for, and why; None if there is room for all. No two are about one entity."""
        ...

    def apply(self, entry: Recorded[Bundle.Fact]) -> None:
        """Take in a fact of the log; `IllegalFact`, with nothing changed, for one the
        lifecycle does not allow."""
        ...


@dataclass(frozen=True, slots=True)
class Judged:
    """A bundle that passes. Each of its reports is in one of the two, by its place from 1."""

    # In the order sent: the place, the event, and the LSNs that it cites.
    written: tuple[tuple[int, Bundle.Fact, tuple[int, ...]], ...]
    # What is so already and needs no write: the LSN of the fact in force, 0 for a removal of
    # nothing.
    known: Mapping[int, int]


class Entities:
    """The entities of a shard: a bundle about them is judged, and each fact of one is handed
    to the lifecycle of its own. And the newest end: the LSN of the last fact that ended one,
    0 before the first.

    An entity that ended is in no state in force, so nothing else says that it was there, nor
    when it went. Whoever reports about it may have read the log before that. Options
    were to keep each ended entity with its LSN, which grows for as long as the shard lives,
    or the newest LSN alone (this). Cost: it does not say which entity ended there.
    """

    def __init__(self, lifecycles: Mapping[str, Lifecycle]) -> None:
        """`lifecycles`: by the kind of entity, `Bundle.FactTraits.entity`."""
        self._lifecycles = lifecycles
        self._newest_end = 0

    @property
    def newest_end(self) -> int:
        return self._newest_end

    def restore(self, newest_end: int) -> None:
        """Start from a snapshot's. The lifecycles are restored on their own."""
        self._newest_end = newest_end

    def judge(
        self, bundle: Bundle, log_id: bytes, end: int, at: int
    ) -> Judged | tuple[BundleRefusal, ...]:
        """What to write for a bundle, or every refusal there is, by rising place. It changes
        nothing. `log_id` and `end` are the log's: its id, and the LSN where its next record
        will begin. `at` is the time of the facts to be written.

        The rules in the order of gregoreo/facts/docs/port.md, "How `ingest` judges a bundle";
        why they are so is in docs/adr/0088. No kind of fact is named here: what is said of one
        is its row in `BUNDLE_FACTS`, and what only it knows its `Lifecycle`. That the facts fit
        one record is not asked: how many do is the log's layout (`Log.fits`).
        """
        # First the bundle. One of no reports asks for nothing that could have been misread.
        if not bundle.reports:
            return Judged((), {})
        # An LSN is a place in one log, so nothing else that the bundle says can be judged once
        # it is of another.
        if bundle.log_id != log_id:
            text = "the bundle was decided on another log than this one"
            return (BundleRefusal(1, RefusalCode.ANOTHER_LOG, 0, text),)
        # The same id and a longer log: this one was put back from a copy.
        if bundle.read_up_to > end:
            text = f"read up to LSN {bundle.read_up_to}, but the log ends at {end}"
            return (BundleRefusal(1, RefusalCode.ENDED_SINCE_READ, self._newest_end, text),)

        written: list[tuple[int, Bundle.Fact, tuple[int, ...]]] = []
        known: dict[int, int] = {}
        about: set[tuple[str, str]] = set()  # the entities of the reports so far, each by its kind

        def _judge_report(place: int, report: Bundle.Report) -> BundleRefusal | None:
            """Judge one report, against the state before the bundle: it goes to `written` or to
            `known`, or its refusal is returned. Either way its entity goes to `about`, if
            its content names one."""

            def _refused(code: RefusalCode, lsn: int, text: str) -> BundleRefusal:
                return BundleRefusal(place, code, lsn, text)

            traits = BUNDLE_FACTS[report.kind]
            lifecycle = self._lifecycles[traits.entity]

            # By itself.
            try:
                entity = lifecycle.entity(report)
            except ValueError as error:
                return _refused(RefusalCode.INVALID_CONTENT, 0, str(error))
            named = f"{traits.entity} {entity!r}"
            twice = (traits.entity, entity) in about
            about.add((traits.entity, entity))  # refused below or not, it is about its entity
            if traits.ends and report.replaces == 0:
                return _refused(RefusalCode.INVALID_CONTENT, 0, f"names no fact of {named} to end")
            if twice:
                # Two would need an order, and the second might have to cite an LSN that the
                # first does not have yet.
                return _refused(RefusalCode.ENTITY_TWICE, 0, f"a second report about {named}")

            # By what is in force.
            held = lifecycle.in_force(entity)
            in_force = 0 if held is None else held.lsn
            # No fact stands beyond the end of the log yet, so a REPLACES there fits none of the
            # rules. Rules 3 and 4 cannot match it, and the first two have to ask: accepted now,
            # the same bundle sent again could name by accident whatever comes to stand there, and
            # undo it.
            beyond = report.replaces > end
            # Rules 1 and 2: what the report asks for is so already, the same content in force, or
            # nothing in force to end.
            if (
                held is not None
                and not traits.ends
                and not beyond
                and lifecycle.says(entity, report)
            ):
                known[place] = held.lsn
                return None
            if held is None and traits.ends and not beyond:
                known[place] = 0
                return None
            # Rules 3 and 4: it names the fact in force, or none where there is none.
            if report.replaces != in_force:
                now = f"the one at LSN {in_force} is in force" if in_force else "none is in force"
                text = f"{named}: the report replaces LSN {report.replaces}, {now}"
                return _refused(RefusalCode.ANOTHER_IN_FORCE, in_force, text)
            # Rule 4 goes on: that nothing is in force does not say that nothing was. The entity
            # may have been made by this very bundle, its answer lost, and ended by somebody
            # since. The newest end is of any entity, so this also refuses a client that missed
            # nothing about its own. Accepted: it reads again, and the state is one number.
            if held is None and bundle.read_up_to < self._newest_end:
                text = f"{named}: something ended at LSN {self._newest_end}, after what was read"
                return _refused(RefusalCode.ENDED_SINCE_READ, self._newest_end, text)

            # It fits, so its content has to be valid. Asked only now: content in force since an
            # earlier release, which this one would not take, is no news when it is sent again.
            try:
                event, cited = lifecycle.event(report, at)
            except ValueError as error:
                return _refused(RefusalCode.INVALID_CONTENT, 0, str(error))
            written.append((place, event, cited))
            return None

        def _no_room() -> list[BundleRefusal]:
            """The first report about each kind of entity that a shard has no room for."""
            refusals = []
            for entity, lifecycle in self._lifecycles.items():
                own = [
                    (place, event)
                    for place, event, _ in written
                    if BUNDLE_FACTS[bundle.reports[place - 1].kind].entity == entity
                ]
                if (over := lifecycle.room([event for _, event in own])) is not None:
                    index, why = over
                    refusals.append(BundleRefusal(own[index][0], RefusalCode.NO_ROOM, 0, why))
            return sorted(refusals, key=lambda refusal: refusal.place)

        # Then each report. All are judged, so that one answer names every fault.
        judged = [_judge_report(place, report) for place, report in enumerate(bundle.reports, 1)]
        refused = [refusal for refusal in judged if refusal is not None]
        # Last the room, of a bundle that nothing else refuses. Told of the room first, a client
        # would remove something, send the bundle again and only then hear of the rest.
        if refusals := refused or _no_room():
            return tuple(refusals)
        return Judged(tuple(written), known)

    def apply(self, entry: Recorded[Bundle.Fact]) -> None:
        """Take in a fact of the log. `IllegalFact`, with nothing changed, for one its
        lifecycle refuses, and for an end that is not after the newest one: the log hands its
        facts over in order, so either is damage."""
        removal = isinstance(entry.event, CheckRemoved)
        kind = BUNDLE_FACTS[
            Bundle.FactKind.CHECK_REMOVED if removal else Bundle.FactKind.CHECK_DEFINED
        ]
        if kind.ends and entry.lsn <= self._newest_end:
            raise IllegalFact(
                f"{entry.event.identity} ended at LSN {entry.lsn}, "
                f"not after the newest end at LSN {self._newest_end}"
            )
        self._lifecycles[kind.entity].apply(entry)
        if kind.ends:
            self._newest_end = entry.lsn
