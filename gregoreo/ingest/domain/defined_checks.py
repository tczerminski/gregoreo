"""The checks' definitions in force, and the lifecycle of a check's name: `DefinedChecks`
(docs/adr/0086).

A name is defined, redefined and removed by facts of the log. The aggregate decides which
fact a request is (`define`, `remove`), or refuses it, and changes in `apply` alone, by the
same code live and at a replay.
"""

from collections.abc import Mapping
from enum import Enum
from types import MappingProxyType
from typing import ClassVar

from gregoreo.facts.domain.checks.definition import (
    CHECK_DEFINED_REPLACING,
    CHECK_DEFINED_SIGNATURE,
    CHECK_REMOVED_SIGNATURE,
    CheckDefined,
    CheckRemoved,
    check_of,
)
from gregoreo.facts.domain.events import Recorded

# How many names may be defined at once. Every definition in force is in the snapshot each
# segment begins with, so this bounds that snapshot: at 250 bytes a definition 100,000 are
# 25 MB, and a segment is 64 MiB. Options were 10,000 (a tenth of that, but one shard may
# watch more than ten thousand things) and no limit (a client's loop fills every segment
# with definitions). Cost accepted: definitions of the greatest size, 16,384 bytes, would
# make 1.6 GB of it. A snapshot measured to be too slow to write would lower the number.
MAX_CHECKS = 100_000


class NotDefined(ValueError):
    """The definition to remove is not the one in force."""


class TooManyChecks(ValueError):
    """Another name would be over MAX_CHECKS."""


class IllegalFact(ValueError):
    """A fact of the log that the lifecycle of its check's name does not allow. Of its own
    type, so that a start refuses the log that holds it as corrupted (`open_store_over`)."""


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

    def state(self, check: str) -> DefinedChecks.State:
        return self.State.DEFINED if check in self._in_force else self.State.UNDEFINED

    def in_force(self, check: str) -> Recorded[CheckDefined] | None:
        """The definition of the check called `check`; None if it has none."""
        return self._in_force.get(check)

    def define(self, definition: bytes, at: int) -> CheckDefined | None:
        """The fact that these bytes define a check, to be written and then applied; None if
        they are in force already, so that a definition sent again writes nothing.
        `InvalidDefinition` for bytes `check_of` refuses, `TooManyChecks` for a new name with
        no place left."""
        fact = self._news(definition, at)
        if fact is None or self.in_force(fact.check) is not None:
            return fact
        # Here and never in `apply`: a log written under a higher limit must still be read
        # after the limit was lowered, and each of its names could still be redefined.
        if len(self._in_force) >= MAX_CHECKS:
            raise TooManyChecks(f"{MAX_CHECKS} checks are defined, no room for {fact.check!r}")
        return fact

    def _news(self, definition: bytes, at: int) -> CheckDefined | None:
        """`define` without the limit, which is not asked in the same way of one definition
        and of a whole config (`changes`)."""
        # The name comes from the bytes, by the rule of the stored ones (canonical JSON within
        # the limits, a name, a semantics number): what is in force may be of semantics no
        # longer implemented, and sent again it is no news. Only news is held to `check_of`.
        fact = CheckDefined.of(definition, at)
        held = self.in_force(fact.check)
        if held is not None and held.event.definition == definition:
            return None
        check_of(definition)
        return fact

    def remove(self, check: str, version: str, at: int) -> tuple[CheckRemoved, int]:
        """The fact that this check is removed, to be written and then applied, and the LSN of
        the definition it ends, which it cites. `NotDefined` unless that very version is in
        force: by name alone, a removal sent twice would remove what somebody defined in
        between."""
        held = self.in_force(check)
        if held is None or held.event.version != version:
            raise NotDefined(f"{check}@{version} is not in force")
        return CheckRemoved(check, version, at), held.lsn

    def changes(
        self, wanted: Mapping[str, bytes], at: int
    ) -> list[tuple[CheckDefined | CheckRemoved, tuple[int, ...]]]:
        """The facts, each with what it cites, that leave these definitions in force and no
        other, `wanted` by name: the removals by name, then the definitions by name, in the
        order they are to be written. `InvalidDefinition` as `define`, `TooManyChecks` when
        more than MAX_CHECKS are wanted and one of them is a new name.

        All are decided before the first is written, so that a refusal leaves the log as it
        was. The removals come first: the names that go make room for those that come. A name
        that gets another version has no removal, its definition ends the one before."""
        gone = [
            self.remove(name, held.event.version, at)
            for name, held in self.snapshot().items()
            if name not in wanted
        ]
        came = [
            fact for name in sorted(wanted) if (fact := self._news(wanted[name], at)) is not None
        ]
        replaced = [self.in_force(fact.check) for fact in came]
        # The removals are written first, so once the last new name is in, just what is wanted
        # is in force: some new name finds no place exactly if that is over the limit. With no
        # new name none is refused, as a log over the limit starts with the checks it has.
        if len(wanted) > MAX_CHECKS and None in replaced:
            raise TooManyChecks(f"{MAX_CHECKS} checks may be defined, {len(wanted)} are wanted")
        return [
            *((fact, (lsn,)) for fact, lsn in gone),
            *(
                (fact, () if held is None else (held.lsn,))
                for fact, held in zip(came, replaced, strict=True)
            ),
        ]

    def apply(self, entry: Recorded[CheckDefined | CheckRemoved]) -> None:
        """Take in a fact of the log. `IllegalFact`, with nothing changed, for one `define`
        and `remove` never decide: no such transition, a definition of what is in force, a
        removal of another version, or a fact that cites anything but the definition in force
        (a first definition: anything at all)."""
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
        if isinstance(event, CheckRemoved):
            if not same:
                raise IllegalFact(f"{event.identity} removed at LSN {entry.lsn}, not in force")
            del self._in_force[event.check]
            return
        if same:
            raise IllegalFact(f"{event.identity} defined again at LSN {entry.lsn}, in force")
        # Without what it cites: a snapshot's definition has no place for it, and what is in
        # force must not depend on whether it was restored or replayed.
        self._in_force[event.check] = Recorded(entry.lsn, event)

    def snapshot(self) -> dict[str, Recorded[CheckDefined]]:
        """The definitions in force by name, in ascending order, so that one state has one
        snapshot."""
        return dict(sorted(self._in_force.items()))

    def restore(self, definitions: Mapping[str, Recorded[CheckDefined]]) -> None:
        """Start from a snapshot, over the limit or not (`define`)."""
        self._in_force = dict(definitions)
