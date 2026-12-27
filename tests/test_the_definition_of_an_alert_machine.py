"""Random histories of a store, and beside them a model that keeps, for each alert, the bytes of the
definition that was in force where it opened.

The model knows nothing of identities. `up` has three definitions, and two of them are of one
identity (tests/reported_kinds.py): each has its turn, before and after the other, by way of a
removal or of the third. `load` has two, and an alert for each host. Whatever a reader is told
of an alert is by the definition the model has for it (tests/told_of_a_check.py), whether the
reader followed all of the history or starts at its end, and after retention took the
definition from the log.
"""

import shutil
import tempfile
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar, override

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    run_state_machine_as_test,
)

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined
from tests.check_facts import AT, UP
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.readers import answer_of, caught_up, query_of
from tests.reported_kinds import OF_ONE_IDENTITY
from tests.told_of_a_check import History, Told, threshold_of

UP_03, UP_06 = OF_ONE_IDENTITY
LOAD = [
    canonical(Check("load", {"__name__": "load"}, threshold, independent_by=["host"]))
    for threshold in (0.25, 0.65)
]
DEFINITIONS = {"up": [UP_03, UP_06, UP], "load": LOAD}
SERIES = [("up", "a"), ("load", "a"), ("load", "b")]
VALUES = [0.1, 0.4, 0.55, 0.7]
"""One for each side of every threshold."""

REACH = {
    "opened by a check whose identity had another definition",
    "the other of one identity after a removal",
    "the other of one identity after a third version",
    "closed by a definition",
    "closed by a removal",
    "closed by a sample",
    "defined again",
    "read past retention",
    "read after a restart",
}


def _identity(definition: bytes) -> str:
    return CheckDefined.of(definition, AT).identity


@dataclass
class Opened:
    """An alert of the model."""

    name: str
    host: str
    lsn: int
    defined_at: int
    definition: bytes
    closed: str | None = None


class DefinitionsMachine(RuleBasedStateMachine):
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.root = Path(tempfile.mkdtemp())
        self.history = History(self.root / "data")
        self.reading = query_of(self.history.data)
        self.live = self.reading.__enter__()
        self.in_force: dict[str, tuple[int, bytes]] = {}
        self.defined: dict[str, list[tuple[int, bytes]]] = {"up": [], "load": []}
        self.alerts: list[Opened] = []
        self.restarted = False

    def _reach(self, what: str) -> None:
        self.reached[what] += 1
        event(what)

    def _firing(self, name: str, host: str) -> Opened | None:
        open_ones = [a for a in self.alerts if (a.name, a.host, a.closed) == (name, host, None)]
        assert len(open_ones) <= 1
        return open_ones[0] if open_ones else None

    def _close_all(self, name: str, why: str) -> None:
        for alert in self.alerts:
            if alert.name == name and alert.closed is None:
                alert.closed = why
                self._reach(f"closed by a {why}")

    def _define(self, name: str, definition: bytes) -> None:
        before, history = self.in_force.get(name), self.defined[name]
        lsn = self.history.define(definition)
        self._close_all(name, "definition")
        if any(d != definition and _identity(d) == _identity(definition) for _, d in history):
            self._reach(
                f"the other of one identity after a {'third version' if before else 'removal'}"
            )
        if before is None and any(d == definition for _, d in history):
            self._reach("defined again")
        self.in_force[name] = lsn, definition
        history.append((lsn, definition))

    def _remove(self, name: str) -> None:
        self.history.remove(name)
        self._close_all(name, "removal")
        del self.in_force[name]

    @rule(at=st.sampled_from(SERIES), value=st.sampled_from(VALUES))
    def sample(self, at: tuple[str, str], value: float) -> None:
        name, host = at
        lsn = self.history.sample(value, name, host)
        if name not in self.in_force:
            return
        defined_at, definition = self.in_force[name]
        firing, over = self._firing(name, host), value > threshold_of(definition)
        if over and firing is None:
            self.alerts.append(Opened(name, host, lsn, defined_at, definition))
            others = [d for _, d in self.defined[name] if d != definition]
            if _identity(definition) in map(_identity, others):
                self._reach("opened by a check whose identity had another definition")
        elif not over and firing is not None and definition not in OF_ONE_IDENTITY:
            # Those two would first wait for 30 million years (`resolve_debounce`).
            firing.closed = "sample"
            self._reach("closed by a sample")

    @precondition(lambda self: self.in_force)
    @rule(values=st.tuples(*[st.sampled_from([0.7, 0.4, 0.1])] * len(SERIES)))
    def a_sample_of_each(self, values: tuple[float, ...]) -> None:
        """Alerts open and close more often than by one series at a time."""
        for at, value in zip(SERIES, values, strict=True):
            self.sample(at, value)

    @rule(data=st.data(), name=st.sampled_from(["up", "up", "load"]))
    def define(self, data: st.DataObject, name: str) -> None:
        held = self.in_force.get(name)
        choices = [d for d in DEFINITIONS[name] if held is None or d != held[1]]
        if held is not None:  # neither of the pair takes the other's place: it is refused
            choices = [d for d in choices if _identity(d) != _identity(held[1])]
        self._define(name, data.draw(st.sampled_from(choices)))

    @precondition(lambda self: self.in_force)
    @rule(data=st.data())
    def remove(self, data: st.DataObject) -> None:
        self._remove(data.draw(st.sampled_from(sorted(self.in_force))))

    @precondition(lambda self: "up" in self.in_force and self.in_force["up"][1] != UP)
    @rule(by_a_removal=st.booleans(), value=st.sampled_from(VALUES))
    def the_other_of_its_identity(self, *, by_a_removal: bool, value: float) -> None:
        """What the rules above meet only now and then, made common."""
        _, held = self.in_force["up"]
        if by_a_removal:
            self._remove("up")
        else:
            self._define("up", UP)
        self._define("up", UP_06 if held == UP_03 else UP_03)
        self.sample(("up", "a"), value)

    @rule()
    def restart(self) -> None:
        self.history.restart()
        self.restarted = True

    @precondition(lambda self: self._no_sample_would_open())
    @rule()
    def forget(self) -> None:
        self.history.forget()

    def _no_sample_would_open(self) -> bool:
        """`forget` gives each series its last value again, which must decide nothing."""
        for (name, host), value in self.history.last.items():
            if name in self.in_force:
                over = value > threshold_of(self.in_force[name][1])
                if over != (self._firing(name, host) is not None):
                    return False
        return True

    @invariant()
    def each_alert_has_its_own_definition(self) -> None:
        """By the answers, in every step. The pages are a rule's: they cost more."""
        live = caught_up(self.live)
        for name in self.defined:
            if not self.defined[name]:
                continue
            told = [
                (alert["opened"]["lsn"], alert["definition"])
                for alert in Told(live, self.history.data, name).alerts()
            ]
            assert [(lsn, d["lsn"], d["definition"]["threshold"]) for lsn, d in told] == [
                (a.lsn, a.defined_at, threshold_of(a.definition))
                for a in self.alerts
                if a.name == name
            ]
        open_ones = [a["opened"]["lsn"] for a in answer_of(live, "/api/shard")["open_alerts"]]
        assert sorted(open_ones) == [a.lsn for a in self.alerts if a.closed is None]

    @precondition(lambda self: self.alerts)
    @rule(data=st.data(), fresh=st.booleans())
    def read(self, data: st.DataObject, *, fresh: bool) -> None:
        """All that names a definition, of one alert and of its check."""
        one = data.draw(st.sampled_from(self.alerts))
        if self.history.log_begins() > one.defined_at:
            self._reach("read past retention")
        if self.restarted:
            self._reach("read after a restart")
        if not fresh:
            self._read(Told(self.live, self.history.data, one.name), one)
            return
        with query_of(self.history.data) as reader:
            self._read(Told(reader, self.history.data, one.name), one)

    def _read(self, told: Told, one: Opened) -> None:
        [alert] = [a for a in told.alerts() if a["opened"]["lsn"] == one.lsn]
        told.is_judged_by(alert, one.defined_at, one.definition, drawn=None)
        assert told.board() == {
            a.lsn: threshold_of(a.definition) for a in self.alerts if a.closed is None
        }
        newest = {definition: lsn for lsn, definition in self.defined[one.name]}
        assert told.definitions() == sorted(
            ((_identity(definition), lsn, definition) for definition, lsn in newest.items()),
            key=lambda entry: entry[1],
        )
        if one.name in self.in_force:
            assert told.rule() == threshold_of(self.in_force[one.name][1])

    @override
    def teardown(self) -> None:
        try:
            self.reading.__exit__(None, None, None)
            with closing(self.history), query_of(self.history.data) as fresh:
                self.live = fresh
                self.each_alert_has_its_own_definition()
        finally:
            shutil.rmtree(self.root)


DefinitionsMachine.TestCase.settings = settings(
    max_examples=examples(25), stateful_step_count=40, deadline=None
)
test_each_alert_is_told_by_the_definition_that_opened_it = DefinitionsMachine.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run: the reach is a fact about the rules above, and not luck.
    DefinitionsMachine.reached.clear()
    fixed = settings(
        max_examples=40, stateful_step_count=40, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(DefinitionsMachine, settings=fixed)
    assert DefinitionsMachine.reached.keys() == REACH, dict(DefinitionsMachine.reached)
