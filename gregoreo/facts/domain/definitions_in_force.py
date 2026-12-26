"""The checks' definitions held, and those of them in force, folded from the log's facts
(docs/adr/0085)."""

from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.events import ConfigApplied, Recorded
from gregoreo.facts.domain.snapshot import Snapshot


class DefinitionsInForce:
    """Which definitions are in force (`table`), and which are held (`holds`): those, and one
    whose config is still to come.

    A definition is held from its record until a `ConfigApplied` leaves its identity out,
    or until the log rolls while no config lists it yet.

    The roll forgets it because a snapshot holds only what its config lists. A crash after
    a `CheckDefined` leaves one that no config lists; if the check then comes back only
    after a roll, its record is in no snapshot and goes with its segment, and past retention
    the config would list what nothing defines. Options were to keep it (that very loss), a
    snapshot with a place for definitions not in force, or this. Cost: the start that lists
    the check after such a roll writes its definition a second time.

    Seeded from the first snapshot a replay reads and moved by every fact after it, as
    `ScrapingLeaders` is; never from the newest snapshot as well. Those facts lead to what
    the newest says, and a definition taken from both would bring back what a config
    dropped. So live and replay follow one rule.
    """

    def __init__(self) -> None:
        self.config: ConfigApplied | None = None
        self._held: dict[str, Recorded[CheckDefined]] = {}

    def restore(self, first: Snapshot) -> None:
        """Start from the first snapshot a replay reads."""
        self.config, self._held = first.config, dict(first.definitions)

    def apply(self, event: CheckDefined | ConfigApplied, lsn: int) -> None:
        if isinstance(event, CheckDefined):
            self._held[event.identity] = Recorded(lsn, event)
        else:
            self.config = event
            self._held = self.table()

    def rolled(self) -> None:
        """A segment begins, with a snapshot that holds what is in force."""
        self._held = self.table()

    def holds(self, identity: str) -> bool:
        """Whether the check is defined, listed by the config or not yet."""
        return identity in self._held

    def table(self) -> dict[str, Recorded[CheckDefined]]:
        """Those the last `ConfigApplied` lists, for a snapshot. An identity it lists has none
        if it is of a deciding projection that is no `Check`."""
        listed = frozenset(self.config.identities if self.config else ())
        return {identity: held for identity, held in self._held.items() if identity in listed}
