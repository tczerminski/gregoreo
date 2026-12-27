"""The checks' definitions in force, and the lifecycle of a check's name: `DefinedChecks`
(docs/adr/0086).

A name is defined, redefined and removed by facts of the log. The aggregate is the `Lifecycle`
of a check: `Entities.judge` asks it what is in force and which event a report becomes.
It changes in `apply` alone, by the same code live and at a replay.
"""

from collections.abc import Mapping, Sequence
from enum import Enum
from types import MappingProxyType
from typing import ClassVar

from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks.definition import (
    CHECK_DEFINED_REPLACING,
    CHECK_DEFINED_SIGNATURE,
    CHECK_REMOVED_SIGNATURE,
    CheckDefined,
    CheckRemoved,
    InvalidDefinition,
    check_of,
    name_in,
)
from gregoreo.facts.domain.events import Recorded
from gregoreo.ingest.domain.entities import IllegalFact

# How many names may be defined at once. Every definition in force is in the snapshot each
# segment begins with, so this bounds that snapshot: at 250 bytes a definition 100,000 are
# 25 MB, and a segment is 64 MiB. Options were 10,000 (a tenth of that, but one shard may
# watch more than ten thousand things) and no limit (a client's loop fills every segment
# with definitions). A snapshot measured to be too slow to write would lower the number.
MAX_CHECKS = 100_000

# How many bytes all definitions in force may have together, for the same snapshot: half a
# segment. Options were the count alone (100,000 of the greatest size, 16,384 bytes, make a
# snapshot of 1.6 GB) or this beside it. Cost: of definitions of that size a shard holds
# 2,048. It is asked of a bundle that a client reports, not of a start's config (`changes`).
MAX_DEFINITIONS_BYTES = 33_554_432


class TooManyChecks(ValueError):
    """A config wants more names than MAX_CHECKS, a new one among them."""


class DefinedChecks:
    """Which definition of each check's name is in force, with the LSN of its fact.

    A definition is in force from its `CheckDefined` until another of that name replaces it
    or a `CheckRemoved` ends it. A quarantined check is defined all the same: the
    quarantine is a problem's lifecycle, not the name's.
    """

    class State(Enum):
        UNDEFINED = "undefined"
        DEFINED = "defined"

    # Every transition there is: (from, fact) to (to, the fact's signature, the roles of its
    # cause), docs/adr/0067. No row, no transition: `apply` refuses the fact.
    TRANSITIONS: ClassVar[
        Mapping[
            tuple[State, type[CheckDefined | CheckRemoved]],
            tuple[State, str, tuple[str, ...]],
        ]
    ] = MappingProxyType(
        {
            (State.UNDEFINED, CheckDefined): (
                State.DEFINED,
                CHECK_DEFINED_SIGNATURE.tag,
                CHECK_DEFINED_SIGNATURE.role_names,
            ),
            (State.DEFINED, CheckDefined): (
                State.DEFINED,
                CHECK_DEFINED_REPLACING.tag,
                CHECK_DEFINED_REPLACING.role_names,
            ),
            (State.DEFINED, CheckRemoved): (
                State.UNDEFINED,
                CHECK_REMOVED_SIGNATURE.tag,
                CHECK_REMOVED_SIGNATURE.role_names,
            ),
        }
    )

    def __init__(self) -> None:
        self._in_force: dict[str, Recorded[CheckDefined]] = {}  # by name
        # Of all of them. Kept, as a sum over 100,000 checks for each bundle would make
        # defining them one by one cost the square of their number.
        self._bytes = 0

    def state(self, check: str) -> DefinedChecks.State:
        return self.State.DEFINED if check in self._in_force else self.State.UNDEFINED

    def in_force(self, check: str) -> Recorded[CheckDefined] | None:
        """The definition of the check called `check`; None if it has none."""
        return self._in_force.get(check)

    def entity(self, report: Bundle.Report) -> str:
        """The check's name. ValueError for bytes that no log may hold as a definition, and for
        a name that is not UTF-8.

        Of a definition by the rule of the stored ones (`name_in`), so that one of semantics no
        longer implemented still has a name: what is in force may be such, and sent again it is
        no news."""
        if report.kind is Bundle.FactKind.CHECK_REMOVED:
            return report.content.decode()
        return name_in(report.content)

    def says(self, entity: str, report: Bundle.Report) -> bool:
        held = self.in_force(entity)
        return held is not None and held.event.definition == report.content

    def event(
        self, report: Bundle.Report, at: int
    ) -> tuple[CheckDefined | CheckRemoved, tuple[int, ...]]:
        """The fact to be written and then applied, and what it cites: the definition in force,
        which it replaces or ends. `InvalidDefinition` for a definition that `check_of` refuses,
        and for another one of the identity in force.

        A removal has the whole identity, though its client sends the name alone: which
        definition it means is said by the LSN that it replaces."""
        if report.kind is Bundle.FactKind.CHECK_REMOVED:
            held = self._in_force[self.entity(report)]
            return CheckRemoved(held.event.check, held.event.version, at), (held.lsn,)
        check = check_of(report.content)
        replaced = self.in_force(check.name)
        # A report of the bytes in force comes to no event, so these are others with the same
        # version: 64 bits of a hash, which two definitions share by accident once in 2^64, and
        # on purpose after less than a minute on a laptop. Written, it would make a log that never
        # opens again, as `apply` takes it for damage. Options were to compare the bytes in `apply`
        # (one fact would then end and begin the same identity, and closings go by identity), a
        # longer version (a change of every format that holds one) or to refuse it here (this).
        # Not covered: a definition that has ended is not held, so another of its identity is
        # taken, one life after the other. The log is sound, but `query` keeps definitions by
        # identity and shows the earlier alerts under the later rule. Kept there by the LSN of
        # their fact, they would be told apart.
        if replaced is not None and replaced.event.version == check.version:
            raise InvalidDefinition(f"another definition of {check.identity} is in force")
        return (
            CheckDefined(check.name, check.version, report.content, at),
            () if replaced is None else (replaced.lsn,),
        )

    def room(self, facts: Sequence[CheckDefined | CheckRemoved]) -> tuple[int, str] | None:
        """The index of the first fact past MAX_CHECKS or MAX_DEFINITIONS_BYTES, and which of
        the two; None if there is room for all.

        Asked on the way in and never in `apply`: a log written under a higher limit must still
        be read after the limit was lowered."""

        def _past(now: int, limit: int, changes: Sequence[int]) -> int | None:
            """The index of the first change that leaves too much, of what there is `now`."""
            # A log may be over the limit already. Then what leaves no more than there was
            # passes, or a definition could be made shorter only by removing its check.
            most = max(limit, now)
            # What makes room is counted first, wherever it stands: the bundle is one change, so
            # the order of its reports may not decide whether it passes. What makes room is
            # therefore never the one named.
            total = now + sum(change for change in changes if change < 0)
            for index, change in enumerate(changes):
                total += max(change, 0)
                if total > most:
                    return index
            return None

        names, sizes = [], []  # what each fact adds, below 0 for what it takes away
        for fact in facts:
            held = self.in_force(fact.check)
            before = 0 if held is None else len(held.event.definition)
            if isinstance(fact, CheckRemoved):
                names.append(-1)
                sizes.append(-before)
            else:
                names.append(1 if held is None else 0)
                sizes.append(len(fact.definition) - before)
        # Each limit by itself: a longer definition needs bytes and no name.
        limits = (
            (_past(len(self._in_force), MAX_CHECKS, names), f"{MAX_CHECKS} checks"),
            (_past(self._bytes, MAX_DEFINITIONS_BYTES, sizes), f"{MAX_DEFINITIONS_BYTES} bytes"),
        )
        over = [
            (i, f"no room: at most {most} may be defined") for i, most in limits if i is not None
        ]
        return min(over, default=None)

    def changes(
        self, wanted: Mapping[str, bytes], at: int
    ) -> list[tuple[CheckDefined | CheckRemoved, tuple[int, ...]]]:
        """The facts, each with what it cites, that leave these definitions in force and no
        other, `wanted` by name: the removals by name, then the definitions by name, in the
        order they are to be written. `InvalidDefinition` for bytes that are not in force and
        that `event` refuses, `TooManyChecks` when more than MAX_CHECKS are wanted and one of
        them is a new name.

        All are decided before the first is written, so that a refusal leaves the log as it
        was. The removals come first: the names that go make room for those that come. A name
        that gets another version has no removal, its definition ends the one before.

        A start has read the whole log, so it asks nothing that `Entities.judge` asks of what a
        client had read. Nor does it ask for MAX_DEFINITIONS_BYTES."""
        gone = [
            Bundle.Report(Bundle.FactKind.CHECK_REMOVED, held.lsn, name.encode())
            for name, held in self.snapshot().items()
            if name not in wanted
        ]
        came = []
        for name in sorted(wanted):
            held = self.in_force(name)
            replaces = 0 if held is None else held.lsn
            report = Bundle.Report(Bundle.FactKind.CHECK_DEFINED, replaces, wanted[name])
            if not self.says(name, report):
                came.append(report)
        changes = [self.event(report, at) for report in (*gone, *came)]
        # The removals are written first, so once the last new name is in, just what is wanted
        # is in force: some new name finds no place exactly if that is over the limit. With no
        # new name none is refused, as a log over the limit starts with the checks it has.
        if len(wanted) > MAX_CHECKS and any(report.replaces == 0 for report in came):
            raise TooManyChecks(f"{MAX_CHECKS} checks may be defined, {len(wanted)} are wanted")
        return changes

    def apply(self, entry: Recorded[CheckDefined | CheckRemoved]) -> None:
        """Take in a fact of the log. `IllegalFact`, with nothing changed, for one that is never
        written: no such transition, a definition of what is in force, a removal of another
        version, or a fact that cites anything but the definition in force (a first definition:
        anything at all)."""
        event, held = entry.event, self.in_force(entry.event.check)
        state = self.state(event.check)
        if (state, type(event)) not in self.TRANSITIONS:
            raise IllegalFact(
                f"no {type(event).__name__} of {event.identity} at LSN {entry.lsn}: "
                f"{event.check!r} is {state.value}"
            )
        # The LSN is asked for, not only the version: one identity may be defined, ended and
        # defined again, and whoever asks why it ended is answered from what is cited.
        if entry.context != (() if held is None else (held.lsn,)):
            now = (
                "no definition of it is in force"
                if held is None
                else f"{held.event.identity} is in force, defined at LSN {held.lsn}"
            )
            raise IllegalFact(
                f"{event.identity} at LSN {entry.lsn}, a {type(event).__name__}, cites "
                f"{entry.context}, but {now}"
            )
        same = held is not None and held.event.version == event.version
        before = 0 if held is None else len(held.event.definition)
        if isinstance(event, CheckRemoved):
            if not same:
                raise IllegalFact(f"{event.identity} removed at LSN {entry.lsn}, not in force")
            del self._in_force[event.check]
            self._bytes -= before
            return
        if same:
            raise IllegalFact(f"{event.identity} defined again at LSN {entry.lsn}, in force")
        self._in_force[event.check] = Recorded(entry.lsn, event, context=entry.context)
        self._bytes += len(event.definition) - before

    def snapshot(self) -> dict[str, Recorded[CheckDefined]]:
        """The definitions in force by name, in ascending order, so that one state has one
        snapshot."""
        return dict(sorted(self._in_force.items()))

    def restore(self, definitions: Mapping[str, Recorded[CheckDefined]]) -> None:
        """Start from a snapshot, over the limits or not (`room`)."""
        self._in_force = dict(definitions)
        self._bytes = sum(len(held.event.definition) for held in definitions.values())
