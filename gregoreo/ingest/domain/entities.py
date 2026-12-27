"""What every fact of a bundle passes on its way to its entity's lifecycle: `Entities`
(docs/adr/0087).
"""

from collections.abc import Mapping
from typing import Protocol

from gregoreo.facts.domain.bundle import BUNDLE_FACTS, BundleFact, BundleFactKind
from gregoreo.facts.domain.checks.definition import CheckRemoved
from gregoreo.facts.domain.events import Recorded


class IllegalFact(ValueError):
    """A fact of the log that the lifecycle of its entity does not allow. Of its own
    type, so that a start refuses the log that holds it as corrupted (`open_store_over`)."""


class Lifecycle(Protocol):
    """The lifecycle of one kind of entity: `DefinedChecks` is a check's."""

    def apply(self, entry: Recorded[BundleFact]) -> None:
        """Take in a fact of the log; `IllegalFact`, with nothing changed, for one the
        lifecycle does not allow."""
        ...


class Entities:
    """The entities of a shard: each fact of a bundle is handed to the lifecycle of its own.
    And the newest end: the LSN of the last fact that ended one, 0 before the first.

    An entity that ended is in no state in force, so nothing else says that it was there, nor
    when it went. Whoever reports a fact about it may have read the log before that. Options
    were to keep each ended entity with its LSN, which grows for as long as the shard lives,
    or the newest LSN alone (this). Cost: it does not say which entity ended there.
    """

    def __init__(self, lifecycles: Mapping[str, Lifecycle]) -> None:
        """`lifecycles`: by the kind of entity, `BundleFactTraits.entity`."""
        self._lifecycles = lifecycles
        self._newest_end = 0

    @property
    def newest_end(self) -> int:
        return self._newest_end

    def restore(self, newest_end: int) -> None:
        """Start from a snapshot's. The lifecycles are restored on their own."""
        self._newest_end = newest_end

    def apply(self, entry: Recorded[BundleFact]) -> None:
        """Take in a fact of the log. `IllegalFact`, with nothing changed, for one its
        lifecycle refuses, and for an end that is not after the newest one: the log hands its
        facts over in order, so either is damage."""
        removal = isinstance(entry.event, CheckRemoved)
        kind = BUNDLE_FACTS[
            BundleFactKind.CHECK_REMOVED if removal else BundleFactKind.CHECK_DEFINED
        ]
        if kind.ends and entry.lsn <= self._newest_end:
            raise IllegalFact(
                f"{entry.event.identity} ended at LSN {entry.lsn}, "
                f"not after the newest end at LSN {self._newest_end}"
            )
        self._lifecycles[kind.entity].apply(entry)
        if kind.ends:
            self._newest_end = entry.lsn
