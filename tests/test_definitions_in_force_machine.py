"""Random histories of definitions in one log, read three ways: a start's reading of the hot
tail, the reading of every segment, and the writer's own state (docs/adr/0085).

Checks of two semantics numbers are defined, listed and dropped, with rolls anywhere, also
between a definition and its config, compactions, deletions by retention, and starts, which may
be of a release with the other number. After each step the three agree. At any point the next
snapshot may be a lie (tests/definition_lies.py), told in a copy of the log: no reading takes it.
"""

from collections.abc import Collection
from functools import partial
from typing import Any, override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo.facts.domain.checks import check
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_80, CPU_90, EVERY_KEY, OTHER_SEMANTICS, UP
from tests.definition_lies import LIES
from tests.definitions_in_force import InForce, append_fact, config_of, snapshot_at, state_of
from tests.definitions_section import identity_of
from tests.drawn_definitions import up_with
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.log_tools import compact, delete_first, recovered, refused_as_found, verify_refuses
from tests.medium_tools import files
from tests.stores import copied

# Beside those of semantics 1, one a release of 2 would write, and one whose keys neither knows.
# Not one of 2 with such keys: no release that implements 2 writes it, or reads it.
FOREIGN = OTHER_SEMANTICS.replace(b'"semantics":2', b'"semantics":3')
DEFINITIONS = {
    identity_of(d): d for d in (UP, CPU_80, CPU_90, EVERY_KEY, up_with(semantics=b"2"), FOREIGN)
}


class DefinitionsMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.release = pytest.MonkeyPatch()
        self.medium = MemoryMedium()
        self.log = recovered(self.medium, 1)
        self.live = InForce()
        self.at = AT
        self.forgotten: set[str] = set()

    def _append(self, fact: Any) -> None:
        for entry in append_fact(self.log, fact):
            self.live.met(entry)

    @rule(
        identity=st.sampled_from(sorted(DEFINITIONS)), listed=st.sampled_from([True, True, False])
    )
    def define(self, identity: str, *, listed: bool) -> None:
        """A definition and the config that lists it, as a start writes them, or one that ends
        between the two."""
        if identity not in self.live.held:  # as `ingest`: what is held is not written again
            if identity in self.forgotten:
                event("a definition written again after a roll forgot it")
            self.at += 1
            self._append((DEFINITIONS[identity], self.at))
        if listed:
            self._configure({*self.live.said()[1], identity})

    def _configure(self, identities: Collection[str]) -> None:
        self.at += 1
        self._append(config_of(*(DEFINITIONS[i] for i in identities), at=self.at))

    @rule(data=st.data())
    def configure(self, data: st.DataObject) -> None:
        """A config of the definitions held, those that wait among them, but for one or two."""
        held = sorted(self.live.held)
        gone = data.draw(st.sets(st.sampled_from(held), max_size=2)) if held else set()
        self._configure(set(held) - gone)

    @rule(times=st.integers(1, 3))
    def go_on(self, times: int) -> None:
        """Segments that define nothing, so that a definition grows older than what is read."""
        for _ in range(times):
            self._configure(self.live.said()[1])
            self._roll()

    @rule()
    def roll(self) -> None:
        self._roll()

    def _roll(self) -> None:
        waiting = set(self.live.held) - set(self.live.said()[1])
        if self.log.roll(self.live.snapshot) and waiting:
            self.forgotten |= waiting
            event("a roll forgot a definition that waited for its config")

    @rule()
    def compact_one(self) -> None:
        if (start := self.log.compactable()) is not None:
            compact(self.log, self.medium, start)
            self._caught_up()
            event("a segment compacted")

    def _caught_up(self) -> None:
        """The audit has reached the end of the log, as `ingest` leaves it after every write:
        a segment past what the audit has reached is not deleted."""
        self.log.audit([])

    @rule(kept=st.integers(2, 4))
    def retain(self, kept: int) -> None:
        while len(self.log.segments()) > kept:
            delete_first(self.log, self.log.segments()[0].start)
            self._caught_up()
            event("a segment deleted")

    @rule(number=st.sampled_from([1, 2]))
    def start_again(self, number: int) -> None:
        self.log.close()
        self.release.setattr(check, "EVALUATION_SEMANTICS", number)
        self.log = recovered(self.medium, 1)
        event(f"a start of a release of semantics {number}")

    @precondition(lambda self: self.live.said()[1])
    @rule(data=st.data())
    def lie(self, data: st.DataObject) -> None:
        """In a copy, a snapshot after one more config; the log itself goes on."""
        medium, live = copied(self.medium), InForce()
        live.config, live.held = self.live.config, dict(self.live.held)
        log = recovered(medium, 1)
        config = config_of(*(DEFINITIONS[i] for i in live.said()[1]), at=self.at + 1)
        for entry in append_fact(log, config):
            live.met(entry)
        lies = {name: said for name, lie in LIES.items() if (said := lie(live.said()))}
        name = data.draw(st.sampled_from(sorted(lies)))
        assert log.roll(partial(snapshot_at, said=lies[name]))
        log.close()
        event(f"a lie: {name}")
        for full_read in (False, True):
            refused_as_found(medium, "snapshot disagree", full_read=full_read)
        verify_refuses(medium, "snapshot disagree")

    @invariant()
    def every_reading_finds_what_the_writer_holds(self) -> None:
        before = files(self.medium)
        said = self.live.said()
        assert state_of(copied(self.medium)) == said
        assert state_of(copied(self.medium), full_read=True) == said
        assert files(self.medium) == before
        oldest, *closed = [s.start for s in self.log.segments()]
        lsns = [held.lsn for held in said[1].values()]
        if len(lsns) > 1:
            event("two definitions in force or more")
        if any(held.event.definition == FOREIGN for held in said[1].values()):
            event("a definition of semantics nobody implements in force")
        if any(lsn < oldest for lsn in lsns):
            event("a definition in force is older than the log")
        if len(closed) > 1 and any(closed[-2] <= lsn < closed[-1] for lsn in lsns):
            event("a definition in force is in the newest closed segment")

    @override
    def teardown(self) -> None:
        try:
            self.log.close()
            before = files(self.medium)
            verify_log(self.medium, None)
            assert files(self.medium) == before
        finally:
            self.release.undo()


TestDefinitionsInForce = DefinitionsMachine.TestCase
TestDefinitionsInForce.settings = settings(
    max_examples=examples(80), stateful_step_count=40, deadline=None
)
