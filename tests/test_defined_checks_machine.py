"""Random histories of definitions and removals: `DefinedChecks` against a plain model.

The model is a dict, name -> (version, LSN of its definition). A definition is a fact unless
its identity is in force, and closes what the name had. A removal is one only of the
identity in force, cites that LSN, and closes it. Three names in four versions each, so that
names are redefined back and defined again after a removal. A decision may come to nothing,
as when its write fails, and the aggregate may be replaced by one restored from its snapshot.

After each step the aggregate equals the model, and so does another one fed every fact from
the first on: a replay is the same code. Each removal is also tried on the history without
the definition it cites, which refuses it (the counterfactual of its cause).
"""

import hashlib
from collections import Counter
from typing import ClassVar

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    run_state_machine_as_test,
)

from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.ingest.domain.defined_checks import DefinedChecks, NotDefined
from tests.check_facts import AT
from tests.drawn_definitions import up_with
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples

UNDEFINED, DEFINED = DefinedChecks.State.UNDEFINED, DefinedChecks.State.DEFINED
NAMES = ("cpu_high", "up", "up@e1b2d5cd41b197ca")  # a name may look like an identity
THRESHOLDS = (b"0.5", b"1.5", b"2.5", b"3.5")
DEFINITIONS = {
    name: [up_with(name=b'"%s"' % name.encode(), threshold=t) for t in THRESHOLDS] for name in NAMES
}
VERSIONS = {
    name: [hashlib.sha256(d).hexdigest()[:16] for d in definitions]
    for name, definitions in DEFINITIONS.items()
}

type Fact = Recorded[CheckDefined] | Recorded[CheckRemoved]

_NAMES = st.sampled_from(NAMES)
_NUMBERS = st.integers(0, len(THRESHOLDS) - 1)
_WRITTEN = st.sampled_from([True, True, True, False])  # False: the write of the fact failed

REACHED = {
    "UNDEFINED -CheckDefined-> DEFINED",
    "DEFINED -CheckDefined-> DEFINED",
    "DEFINED -CheckRemoved-> UNDEFINED",
    "a redefinition back to an earlier definition",
    "the same definition after a removal",
    "a removal of a definition defined more than once",
    "a definition in force",
    "a definition not written",
    "a removal not written",
    "refused: a removal of an undefined name",
    "refused: a removal of a version that was in force",
    "refused: a removal of a version never in force",
    "refused: a fact that defines what is in force",
    "refused: a removal that cites an earlier life",
    "refused: a removal that cites another fact",
    "refused: a removal that cites no one fact",
    "restored with checks defined",
    "restored with none",
}


class DefinedChecksMachine(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.checks = DefinedChecks()
        self.model: dict[str, tuple[str, int]] = {}
        self.history: list[Fact] = []
        self.lsn = 0
        self.at = AT

    def _reach(self, what: str) -> None:
        DefinedChecksMachine.reached[what] += 1
        event(what)

    def _written(self, entry: Fact, closing: str | None) -> None:
        self.lsn = entry.lsn
        before = self.checks.in_force(entry.event.check)
        assert (None if before is None else before.event.identity) == closing
        self.checks.apply(entry)
        self.history.append(entry)

    def _lives(self, name: str, version: str) -> int:
        """How many times this identity was defined."""
        facts = [entry.event for entry in self.history]
        return sum(
            isinstance(f, CheckDefined) and (f.check, f.version) == (name, version) for f in facts
        )

    @rule(name=_NAMES, number=_NUMBERS, written=_WRITTEN, gap=st.integers(1, 300))
    def define(self, name: str, number: int, gap: int, *, written: bool) -> None:
        definition, version = DEFINITIONS[name][number], VERSIONS[name][number]
        self.at += 1
        fact = self.checks.define(definition, self.at)
        before = self.model.get(name)
        if before is not None and before[0] == version:
            self._reach("a definition in force")
            assert fact is None
            return
        assert fact == CheckDefined(name, version, definition, self.at)
        if not written:
            self._reach("a definition not written")
            return
        if self._lives(name, version):
            self._reach(
                "the same definition after a removal"
                if before is None
                else "a redefinition back to an earlier definition"
            )
        self._reach(f"{'UNDEFINED' if before is None else 'DEFINED'} -CheckDefined-> DEFINED")
        closing = None if before is None else f"{name}@{before[0]}"
        self._written(Recorded(self.lsn + gap, fact), closing)
        self.model[name] = (version, self.lsn)

    @precondition(lambda self: self.model)
    @rule(data=st.data(), written=_WRITTEN, gap=st.integers(1, 300))
    def remove(self, data: st.DataObject, gap: int, *, written: bool) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        version, lsn = self.model[name]
        self.at += 1
        fact, cited = self.checks.remove(name, version, self.at)
        assert fact == CheckRemoved(name, version, self.at)
        assert cited == lsn
        if not written:
            self._reach("a removal not written")
            return
        if self._lives(name, version) > 1:
            self._reach("a removal of a definition defined more than once")
        self._reach("DEFINED -CheckRemoved-> UNDEFINED")
        without = DefinedChecks()
        for entry in self.history:
            if entry.lsn != cited:
                without.apply(entry)
        self._written(Recorded(self.lsn + gap, fact, context=(cited,)), f"{name}@{version}")
        del self.model[name]
        with pytest.raises(NotDefined):
            without.remove(name, version, self.at)

    @rule(name=_NAMES, number=_NUMBERS)
    def remove_what_is_not_in_force(self, name: str, number: int) -> None:
        version = VERSIONS[name][number]
        if name in self.model and self.model[name][0] == version:
            return
        if name not in self.model:
            self._reach("refused: a removal of an undefined name")
        elif self._lives(name, version):
            self._reach("refused: a removal of a version that was in force")
        else:
            self._reach("refused: a removal of a version never in force")
        with pytest.raises(NotDefined):
            self.checks.remove(name, version, self.at)
        # It cites what is in force, if anything is, so that only the identity is wrong.
        cited = self.model[name][1] if name in self.model else self.lsn
        removal = CheckRemoved(name, version, self.at)
        self._refused(Recorded(self.lsn + 1, removal, context=(cited,)))

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def remove_by_a_fact_of_another_cause(self, data: st.DataObject) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        version, lsn = self.model[name]
        # Drawn by what is wrong with it, not by LSN: an earlier life is rare among the facts.
        wrong: dict[str, list[tuple[int, ...]]] = {
            "no one fact": [(), (lsn, lsn), (lsn - 1,), (lsn + 1,)]
        }
        for entry in self.history:
            fact = entry.event
            if entry.lsn == lsn:
                continue
            earlier = isinstance(fact, CheckDefined) and fact.identity == f"{name}@{version}"
            wrong.setdefault("an earlier life" if earlier else "another fact", []).append(
                (entry.lsn,)
            )
        how = data.draw(st.sampled_from(sorted(wrong)))
        cited = data.draw(st.sampled_from(wrong[how]))
        self._reach(f"refused: a removal that cites {how}")
        removal = CheckRemoved(name, version, self.at)
        self._refused(Recorded(self.lsn + 1, removal, context=cited))

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def define_what_is_in_force_by_a_fact(self, data: st.DataObject) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        definition = DEFINITIONS[name][VERSIONS[name].index(self.model[name][0])]
        self._reach("refused: a fact that defines what is in force")
        self._refused(Recorded(self.lsn + 1, CheckDefined.of(definition, self.at)))

    def _refused(self, entry: Fact) -> None:
        """`apply` refuses it; that it changed nothing is the invariant's to say."""
        kind: type[Exception] = ValueError
        with pytest.raises(kind):
            self.checks.apply(entry)

    @rule()
    def restore(self) -> None:
        self._reach("restored with checks defined" if self.model else "restored with none")
        fresh = DefinedChecks()
        fresh.restore(self.checks.snapshot())
        self.checks = fresh

    @invariant()
    def equals_the_model(self) -> None:
        replayed = DefinedChecks()
        for entry in self.history:
            replayed.apply(entry)
        for checks in (self.checks, replayed):
            for name in NAMES:
                held, expected = checks.in_force(name), self.model.get(name)
                assert checks.state(name) is (UNDEFINED if expected is None else DEFINED)
                found = None if held is None else (held.event.version, held.lsn)
                assert found == expected
            in_force = [(n, (e.event.version, e.lsn)) for n, e in checks.snapshot().items()]
            assert in_force == sorted(self.model.items())
        assert self.checks.snapshot() == replayed.snapshot()


DefinedChecksMachine.TestCase.settings = settings(
    max_examples=examples(80), stateful_step_count=30, deadline=None
)
test_the_defined_checks_equal_their_model = DefinedChecksMachine.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    DefinedChecksMachine.reached.clear()
    fixed = settings(
        max_examples=150, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(DefinedChecksMachine, settings=fixed)
    assert DefinedChecksMachine.reached.keys() == REACHED
