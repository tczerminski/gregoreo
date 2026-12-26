"""The checks' definitions as `ingest` holds them, and those a start has to write
(docs/adr/0085).

A `ConfigApplied` names a check by an identity, which is a hash. So a start writes each
check's definition before the config that lists it, and only the ones not held: the
definition in force has the LSN of its own record, however often `ingest` restarts.
"""

from collections.abc import Iterable

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import canonical, check_of
from gregoreo.facts.domain.definitions_in_force import DefinitionsInForce


class HeldDefinitions(DefinitionsInForce):
    """The definitions in force, and the configured ones they are held against."""

    def __init__(self, checks: Iterable[Check]) -> None:
        """`checks`: the configured ones. `InvalidDefinition` (a ValueError) for one that
        `check_of` refuses. Asked here, before the log is opened: a definition no reader
        accepts must refuse the start while nothing is written, not at its turn, after
        others. Cost: one more parse of each definition at a start."""
        super().__init__()
        # By identity, the order of the config's list. Read here: a check that replay
        # quarantines leaves the store's checks, and is in the config all the same.
        self._configured = {
            check.identity: canonical(check) for check in sorted(checks, key=lambda c: c.identity)
        }
        for definition in self._configured.values():
            check_of(definition)

    def missing(self) -> list[bytes]:
        """The canonical definitions a start has to write, in ascending order of identity."""
        return [
            definition
            for identity, definition in self._configured.items()
            if not self.holds(identity)
        ]
