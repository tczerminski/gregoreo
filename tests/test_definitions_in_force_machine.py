"""Random histories of definitions in one log, read three ways: a start's reading of the hot
tail, the reading of every segment, and the writer's own state (docs/adr/0085, docs/adr/0086).

Checks of two semantics numbers are defined, redefined and removed, with rolls anywhere,
compactions, deletions by retention, and starts, which may be of a release with the other
number. After each step the three agree. At any point the next snapshot may be a lie
(tests/definition_lies.py), told in a copy of the log: no reading takes it.
"""

from functools import partial
from typing import override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo.facts.domain import DeliveryRestored
from gregoreo.facts.domain.checks import check
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_80, CPU_90, EVERY_KEY, OTHER_SEMANTICS, UP
from tests.definition_lies import LIES
from tests.definitions_in_force import Fact, Gone, InForce, append_fact, snapshot_at, state_of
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

    def _append(self, fact: Fact) -> None:
        append_fact(self.log, self.live, fact)

    def _now(self) -> int:
        self.at += 1
        return self.at

    @rule(identity=st.sampled_from(sorted(DEFINITIONS)))
    def define(self, identity: str) -> None:
        definition = DEFINITIONS[identity]
        held = self.live.held.get(identity.rpartition("@")[0])
        if held is None:
            event("a check defined")
        elif held.event.definition == definition:
            return  # as `ingest`: what is in force is not written again
        else:
            event("a check redefined")
        self._append((definition, self._now()))

    @precondition(lambda self: self.live.held)
    @rule(data=st.data())
    def remove(self, data: st.DataObject) -> None:
        name = data.draw(st.sampled_from(sorted(self.live.held)))
        if self.live.held[name].lsn < self.log.segments()[0].start:
            event("a check removed whose definition is older than the log")
        self._append(Gone(name, self._now()))
        event("a check removed")

    @rule(times=st.integers(1, 3))
    def go_on(self, times: int) -> None:
        """Segments that define nothing, so that a definition grows older than what is read."""
        for _ in range(times):
            self._append(DeliveryRestored(self._now()))
            self._roll()

    @rule()
    def roll(self) -> None:
        self._roll()

    def _roll(self) -> None:
        self.log.roll(self.live.snapshot)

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

    @rule(data=st.data())
    def lie(self, data: st.DataObject) -> None:
        """In a copy, a snapshot after one more fact; the log itself goes on."""
        medium, live = copied(self.medium), InForce()
        live.held, live.newest_end = dict(self.live.held), self.live.newest_end
        log = recovered(medium, 1)
        append_fact(log, live, DeliveryRestored(self.at + 1))
        truth, end = live.said(), live.newest_end
        lies = {name: (said, end) for name, lie in LIES.items() if (said := lie(truth))}
        lies |= {"a newest end one byte higher": (truth, end + 1)}
        if end:
            lies |= {"no newest end": (truth, 0)}
        name = data.draw(st.sampled_from(sorted(lies)))
        said, newest_end = lies[name]
        assert log.roll(partial(snapshot_at, said=said, newest_end=newest_end))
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
        lsns = [held.lsn for held in said.values()]
        if any(held.context for held in said.values()):
            event("a definition in force that replaced one")
        if 0 < self.live.newest_end < oldest:
            event("the last removal is older than the log")
        if len(lsns) > 1:
            event("two definitions in force or more")
        if any(held.event.definition == FOREIGN for held in said.values()):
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
