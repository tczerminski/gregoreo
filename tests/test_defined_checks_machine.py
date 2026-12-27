"""Random histories of definitions and removals: `DefinedChecks` against a plain model.

The model is a dict, name -> (version, LSN of its definition), and beside it the LSN each
definition in force replaced. A definition is a fact unless
its identity is in force, cites the one the name had, if any, and closes it. A removal is
one only of a name in force, cites that LSN, and closes it. Three names in four versions each, so that
names are redefined back and defined again after a removal. A decision may come to nothing,
as when its write fails, and the aggregate may be replaced by one restored from its snapshot.

After each step the aggregate equals the model, and so does another one fed every fact from
the first on: a replay is the same code. Each removal and each redefinition is also tried on
the history without the definition it cites, which has no such fact (the counterfactual of
its cause).
"""

import hashlib
from collections import Counter
from typing import ClassVar, override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    run_state_machine_as_test,
)

from gregoreo.facts.domain.bundle import ReportedFact
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.ingest.domain import entities
from gregoreo.ingest.domain.defined_checks import DefinedChecks
from gregoreo.ingest.domain.entities import IllegalFact
from tests.check_facts import AT
from tests.drawn_definitions import up_with
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.reported_kinds import Shard, Verdict, define, holds_bytes, remove

UNDEFINED, DEFINED = DefinedChecks.State.UNDEFINED, DefinedChecks.State.DEFINED
NAMES = ("cpu_high", "up", "up@e1b2d5cd41b197ca")  # a name may look like an identity
THRESHOLDS = (b"0.5", b"1.5", b"22.5", b"333.5")  # of three sizes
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
    "a definition that cites the one it replaces",
    "a definition that cites nothing",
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
    "refused: a removal that cites nothing",
    "refused: a redefinition that cites an earlier life",
    "refused: a redefinition that cites another fact",
    "refused: a redefinition that cites no one fact",
    "refused: a redefinition that cites nothing",
    "refused: a first definition that cites a fact",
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
        self.replaced: dict[str, tuple[int, ...]] = {}
        self.history: list[Fact] = []
        self.lsn = 0
        self.at = AT

    def _reach(self, what: str) -> None:
        DefinedChecksMachine.reached[what] += 1
        event(what)

    def _judged(self, fact: ReportedFact) -> Verdict:
        """Of a client that had read the whole log, which ends at the next LSN."""
        end = self.lsn + 1
        return Shard(checks=self.checks).judge(fact, read_up_to=end, end=end, at=self.at)

    def _written(self, entry: Fact, closing: str | None) -> None:
        self.lsn = entry.lsn
        before = self.checks.in_force(entry.event.check)
        assert (None if before is None else before.event.identity) == closing
        self.checks.apply(entry)
        self.history.append(entry)

    def _without(self, cited: int) -> DefinedChecks:
        """The checks as the history without that definition, the newest of its name, leaves
        them."""
        without = DefinedChecks()
        for entry in self.history:
            if entry.lsn != cited:
                without.apply(entry)
        return without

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
        before = self.model.get(name)
        cited = () if before is None else (before[1],)
        verdict = self._judged(define(definition, *cited))
        if before is not None and before[0] == version:
            self._reach("a definition in force")
            assert verdict == entities.Judged((), {1: before[1]})
            return
        fact = CheckDefined(name, version, definition, self.at)
        assert verdict == entities.Judged(((1, fact, cited),), {})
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
        self._reach(f"a definition that cites {'the one it replaces' if cited else 'nothing'}")
        entry = Recorded(self.lsn + gap, fact, context=cited)
        if before is not None:
            without = self._without(before[1])
            with pytest.raises(IllegalFact):
                without.apply(entry)
        self._written(entry, closing)
        self.model[name] = (version, self.lsn)
        self.replaced[name] = cited

    @precondition(lambda self: self.model)
    @rule(data=st.data(), written=_WRITTEN, gap=st.integers(1, 300))
    def remove(self, data: st.DataObject, gap: int, *, written: bool) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        version, lsn = self.model[name]
        self.at += 1
        fact = CheckRemoved(name, version, self.at)
        assert self._judged(remove(name, lsn)) == entities.Judged(((1, fact, (lsn,)),), {})
        if not written:
            self._reach("a removal not written")
            return
        if self._lives(name, version) > 1:
            self._reach("a removal of a definition defined more than once")
        self._reach("DEFINED -CheckRemoved-> UNDEFINED")
        without, entry = self._without(lsn), Recorded(self.lsn + gap, fact, context=(lsn,))
        with pytest.raises(IllegalFact):
            without.apply(entry)
        self._written(entry, f"{name}@{version}")
        del self.model[name], self.replaced[name]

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
        # It cites what is in force, if anything is, so that only the identity is wrong.
        cited = self.model[name][1] if name in self.model else self.lsn
        removal = CheckRemoved(name, version, self.at)
        self._refused(Recorded(self.lsn + 1, removal, context=(cited,)))

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def remove_by_a_fact_of_another_cause(self, data: st.DataObject) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        version = self.model[name][0]
        removal = CheckRemoved(name, version, self.at)
        for cited, how in self._wrong_causes(name).items():
            self._reach(f"refused: a removal that cites {how}")
            self._refused(Recorded(self.lsn + 1, removal, context=cited))

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def redefine_by_a_fact_of_another_cause(self, data: st.DataObject) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        in_force = VERSIONS[name].index(self.model[name][0])
        number = data.draw(st.sampled_from([n for n in range(len(THRESHOLDS)) if n != in_force]))
        fact = CheckDefined.of(DEFINITIONS[name][number], self.at)
        for cited, how in self._wrong_causes(name).items():
            self._reach(f"refused: a redefinition that cites {how}")
            self._refused(Recorded(self.lsn + 1, fact, context=cited))

    @precondition(lambda self: self.history and len(self.model) < len(NAMES))
    @rule(data=st.data(), number=_NUMBERS)
    def define_first_by_a_fact_that_cites_one(self, data: st.DataObject, number: int) -> None:
        name = data.draw(st.sampled_from([name for name in NAMES if name not in self.model]))
        # Its own earlier life among them, which a removal ended.
        cited = data.draw(st.sampled_from([entry.lsn for entry in self.history]))
        self._reach("refused: a first definition that cites a fact")
        fact = CheckDefined.of(DEFINITIONS[name][number], self.at)
        self._refused(Recorded(self.lsn + 1, fact, context=(cited,)))

    def _wrong_causes(self, name: str) -> dict[tuple[int, ...], str]:
        """The causes that a fact ending the definition in force may not have, each with what
        is wrong with it. All are tried: drawn, an earlier life would hardly ever be met."""
        version, lsn = self.model[name]
        wrong: dict[tuple[int, ...], str] = {(): "nothing"}
        wrong |= dict.fromkeys([(lsn, lsn), (lsn - 1,), (lsn + 1,)], "no one fact")
        for entry in self.history:
            fact = entry.event
            if entry.lsn != lsn:
                earlier = isinstance(fact, CheckDefined) and fact.identity == f"{name}@{version}"
                wrong[entry.lsn,] = "an earlier life" if earlier else "another fact"
        return wrong

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def define_what_is_in_force_by_a_fact(self, data: st.DataObject) -> None:
        name = data.draw(st.sampled_from(sorted(self.model)))
        version, lsn = self.model[name]
        definition = DEFINITIONS[name][VERSIONS[name].index(version)]
        self._reach("refused: a fact that defines what is in force")
        for cited in ((), (lsn,)):
            fact = CheckDefined.of(definition, self.at)
            self._refused(Recorded(self.lsn + 1, fact, context=cited))

    def _refused(self, entry: Fact) -> None:
        """`apply` refuses it; that it changed nothing is the invariant's to say."""
        kind: type[Exception] = ValueError
        with pytest.raises(kind):
            self.checks.apply(entry)

    @rule()
    def restore(self) -> None:
        self._reach("restored with checks defined" if self.model else "restored with none")
        fresh = DefinedChecks()
        fresh.apply(Recorded(1, CheckDefined.of(up_with(name=b'"of before"'), AT)))
        fresh.restore(self.checks.snapshot())
        self._counts_its_bytes()
        self.checks = fresh

    @override
    def teardown(self) -> None:
        self._counts_its_bytes()

    def _counts_its_bytes(self) -> None:
        """They are those of a fresh sum. A wrong count stays wrong until a restore, and one
        from a restore until the next, so it is asked before each and at the end, not at every
        step."""
        size = {VERSIONS[n][i]: len(d) for n in NAMES for i, d in enumerate(DEFINITIONS[n])}
        assert holds_bytes(self.checks, sum(size[version] for version, _ in self.model.values()))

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
            # Restored or replayed, each still says which one it replaced.
            assert {n: e.context for n, e in checks.snapshot().items()} == self.replaced
        assert self.checks.snapshot() == replayed.snapshot()


DefinedChecksMachine.TestCase.settings = settings(
    max_examples=examples(80), stateful_step_count=30, deadline=None
)
test_the_defined_checks_equal_their_model = DefinedChecksMachine.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    DefinedChecksMachine.reached.clear()
    fixed = settings(
        max_examples=500, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(DefinedChecksMachine, settings=fixed)
    assert DefinedChecksMachine.reached.keys() == REACHED
