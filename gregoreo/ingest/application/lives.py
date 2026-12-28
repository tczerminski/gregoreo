"""The lives of the checks a store runs (docs/adr/0089): `Lives`.

Named for what it holds. The store dispatches facts and decides what to do when a check
raises; which checks there are, since when, and which series each one follows is here.
"""

from collections.abc import Callable, Iterable, Mapping
from types import MappingProxyType

from gregoreo.facts.domain import CheckDefined, Labels, Recorded, SeriesId
from gregoreo.facts.domain.checks import Check
from gregoreo.ingest.domain.registry import SeriesRegistry


class Lives:
    """The check of each definition in force, by identity.

    A life begins at a `CheckDefined` and ends at the fact that replaces or removes that
    definition. Each has one check object, built from the bytes of the definition, so the
    same bytes defined again after a removal are a second life, which knows nothing of the
    first. At most one life of an identity goes on at a time: a definition of the identity in
    force is refused (`DefinedChecks.apply`).

    A check follows every live series its matcher takes, from its definition on. On a replay
    it may have to wait: a snapshot holds the state it had there, so nothing from before that
    snapshot is given to it, and it runs from its section on (`waiting_for`).
    """

    def __init__(
        self,
        check_of: Callable[[bytes], Check],
        registry: SeriesRegistry,
        awaited: Mapping[int, int],
    ) -> None:
        """`awaited`: the LSN of a definition to that of the snapshot whose section its check
        waits for. A definition that is not there begins its check where it stands."""
        self._check_of, self._registry, self._awaited = check_of, registry, awaited
        self._waiting: dict[str, tuple[int, Check]] = {}  # with the snapshot's LSN
        # In the order of the definitions, live and after a restart: one that begins comes
        # last, and those that wait are taken in that order.
        self._running: dict[str, Check] = {}
        # Series -> the checks its samples go to, by identity (docs/adr/0011). A dict and not
        # a tuple, as the store's routes of plain projections are: many checks may follow one
        # series, and each of them joins or leaves alone, with its definition or as it raises.
        # A tuple is made anew each time, which for n checks of one series is n^2 steps.
        # Cost: a dict for each series that a check ever followed.
        self._followers: dict[SeriesId, dict[str, Check]] = {}

    @property
    def running(self) -> Mapping[str, Check]:
        """The checks that facts are given to, by identity: neither waiting nor stopped."""
        return MappingProxyType(self._running)

    @property
    def followers(self) -> Mapping[SeriesId, Mapping[str, Check]]:
        """The checks that follow a series, by identity; a series no check ever followed is not
        there."""
        return MappingProxyType(self._followers)

    def begin(self, definition: Recorded[CheckDefined]) -> None:
        """Build the check of a definition, to wait or to run. `InvalidDefinition`, with
        nothing changed, for bytes this release cannot run."""
        check = self._check_of(definition.event.definition)
        if (snapshot := self._awaited.get(definition.lsn)) is None:
            self.run(check)
        else:
            self._waiting[check.identity] = snapshot, check

    def waiting_for(self, snapshot: int) -> list[Check]:
        """The checks that wait for the snapshot at this LSN, in the order they were defined."""
        return [check for lsn, check in self._waiting.values() if lsn == snapshot]

    def run(self, check: Check) -> None:
        """From here on the check is given facts, and the samples of the series it takes."""
        self._waiting.pop(check.identity, None)
        self._running[check.identity] = check
        for series_id, _ in self.taken(check):
            self.follow(series_id, check)

    def taken(self, check: Check) -> list[tuple[SeriesId, Labels]]:
        """The live series the check's matcher takes, in id order."""
        # The registry's postings, not every series asked for `observes`: a check costs what
        # it takes, not what the shard has.
        return self._registry.select(check.matcher)

    def follow(self, series_id: SeriesId, check: Check) -> None:
        self._followers.setdefault(series_id, {})[check.identity] = check

    def stop(self, identity: str) -> Check | None:
        """The check is given nothing more, as its life is over or it is quarantined; None if
        it was stopped already, or could not be built."""
        if (waiting := self._waiting.pop(identity, None)) is not None:
            return waiting[1]
        if (check := self._running.pop(identity, None)) is not None:
            for series_id, _ in self.taken(check):
                # Not there for a series that is being defined, if the check raised at that.
                self._followers.get(series_id, {}).pop(identity, None)
        return check

    def forget(self, series_ids: Iterable[SeriesId]) -> None:
        """These series were dropped."""
        for series_id in series_ids:
            self._followers.pop(series_id, None)
